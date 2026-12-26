/**
 * A thread run that exhausts `modelSettings.timeout.totalMs` must settle the thread (#30632).
 *
 * The deadline marks the run's execution fence lost but keeps it as the run's owner: no other execution took the
 * run over. The thread runtime used to read that loss as a takeover, so it suppressed the run's terminal
 * `thread-run-status`, kept the thread lease and delivered the next message into the dead run.
 */

import type { LanguageModelV2 } from '@ai-sdk/provider-v5';
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { afterEach, describe, expect, it } from 'vitest';
import { EventEmitterPubSub } from '../../../events/event-emitter';
import { MastraTimeoutError } from '../../../loop/timeout';
import { Mastra } from '../../../mastra';
import { MockMemory } from '../../../memory/mock';
import { InMemoryStore } from '../../../storage';
import { Agent } from '../../agent';
import { createDurableAgent } from '../create-durable-agent';
import { createEventedAgent } from '../create-evented-agent';
import { getRunRegistryEntry } from '../run-registry';

const THREAD = 'total-timeout-thread';
const RESOURCE = 'total-timeout-resource';

/** Hangs on the first call (while `shouldHang()` is true), answers every later one. */
function hangThenAnswerModel(onFirstCall?: () => void, shouldHang: () => boolean = () => true) {
  let calls = 0;
  const answer = async () => ({
    rawCall: { rawPrompt: null, rawSettings: {} },
    warnings: [],
    stream: convertArrayToReadableStream<any>([
      { type: 'stream-start', warnings: [] },
      { type: 'response-metadata', id: 'resp', modelId: 'mock', timestamp: new Date(0) },
      { type: 'text-start', id: 't' },
      { type: 'text-delta', id: 't', delta: 'answered' },
      { type: 'text-end', id: 't' },
      { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
    ]),
  });
  return new MockLanguageModelV2({
    doStream: () => {
      if (++calls === 1 && shouldHang()) {
        onFirstCall?.();
        return new Promise(() => {});
      }
      return answer();
    },
  });
}

describe('DurableAgent thread run with an exhausted totalMs (#30632)', () => {
  let pubsub: EventEmitterPubSub;

  afterEach(async () => {
    await pubsub?.close();
  });

  it('publishes a failed run status and starts a new run for the next message', async () => {
    pubsub = new EventEmitterPubSub();
    let hangFirstRun = true;
    const agent = createDurableAgent({
      agent: new Agent({
        id: 'thread-timeout-agent',
        name: 'Thread Timeout Agent',
        instructions: 'You are a helpful agent.',
        model: hangThenAnswerModel(undefined, () => hangFirstRun) as LanguageModelV2,
        memory: new MockMemory(),
      }),
      pubsub,
    });
    new Mastra({
      agents: { 'thread-timeout-agent': agent as any },
      storage: new InMemoryStore(),
      pubsub,
      logger: false,
    });

    const subscription = await agent.subscribeToThread({ threadId: THREAD, resourceId: RESOURCE, withRunStatus: true });
    const statuses: Array<{ runId: string; status: string }> = [];
    void (async () => {
      for await (const part of subscription.stream as AsyncIterable<any>) {
        if (part.type === 'thread-run-status') statuses.push({ runId: part.runId, status: part.payload.status });
      }
    })();

    const timedOut = await agent.sendMessage('hello', {
      threadId: THREAD,
      resourceId: RESOURCE,
      ifIdle: { streamOptions: { modelSettings: { timeout: { totalMs: 400 } } } },
    }).accepted;
    if (timedOut.action !== 'wake') throw new Error(`Expected a wake, got ${timedOut.action}`);
    await timedOut.output.consumeStream();
    hangFirstRun = false;

    await expect.poll(() => statuses, { timeout: 5_000 }).toContainEqual({ runId: timedOut.runId, status: 'failed' });
    await expect
      .poll(() => agent.getActiveThreadRunId({ threadId: THREAD, resourceId: RESOURCE }), { timeout: 5_000 })
      .toBeUndefined();

    const next = await agent.sendMessage('again', {
      threadId: THREAD,
      resourceId: RESOURCE,
      ifActive: { behavior: 'deliver' },
      ifIdle: { behavior: 'wake' },
    }).accepted;
    expect(next.action).toBe('wake');
    if (next.action !== 'wake') return;
    expect(next.runId).not.toBe(timedOut.runId);
    expect(await next.output.text).toBe('answered');
    await expect.poll(() => statuses, { timeout: 5_000 }).toContainEqual({ runId: next.runId, status: 'success' });

    subscription.unsubscribe();
  });

  it.each(['evented', 'native-evented'] as const)(
    'closes the stored signal run when totalTimeout settles a run with tripwire set [%s]',
    async mode => {
      pubsub = new EventEmitterPubSub();
      const storage = new InMemoryStore();
      const threadId = `${THREAD}-tripwire-${mode}`;
      const resourceId = RESOURCE;
      const runId = `tripwire-timeout-${mode}-${crypto.randomUUID()}`;
      let markFirstModelCall!: () => void;
      const firstModelCallEntered = new Promise<void>(resolve => {
        markFirstModelCall = resolve;
      });
      const baseConfig = {
        id: `tripwire-timeout-agent-${mode}`,
        name: 'Tripwire Timeout Agent',
        instructions: 'You are a helpful agent.',
        model: hangThenAnswerModel(markFirstModelCall) as LanguageModelV2,
        memory: new MockMemory({ storage }),
      };
      const agent: Agent<any, any, any> =
        mode === 'evented'
          ? (createEventedAgent({ agent: new Agent(baseConfig), pubsub }) as unknown as Agent<any, any, any>)
          : new Agent({ ...baseConfig, durable: { executionEngine: 'evented' } });
      const mastra = new Mastra({
        agents: { [baseConfig.id]: agent },
        storage,
        pubsub,
        logger: false,
      });

      try {
        const stream = await agent.stream('hello', {
          runId,
          memory: { thread: threadId, resource: resourceId },
          modelSettings: { timeout: { totalMs: 500 } },
        });
        const memoryStore = (await storage.getStore('memory'))!;
        await expect.poll(() => memoryStore.getSignalRun({ threadId }), { timeout: 5_000 }).toBe(runId);
        // Wait until the hanging model call is actually executing before setting tripwire so
        // llm-execution does not short-circuit via pre-call tripwire handling instead of totalTimeout.
        await firstModelCallEntered;

        // Simulate a tripwire having fired on the active run right before totalTimeout fires.
        const entry = getRunRegistryEntry(runId, mastra);
        expect(entry).toBeDefined();
        entry!.tripwire = { reason: 'guardrail tripwire' } as any;

        let timeoutError: unknown;
        try {
          for await (const chunk of stream.fullStream as AsyncIterable<any>) {
            if (chunk?.type === 'error') {
              timeoutError = chunk.payload?.error ?? chunk.error ?? timeoutError;
            }
          }
        } catch (error) {
          timeoutError = error;
        }
        // Assert exact MastraTimeoutError name and total-timeout classification (emitErrorEvent
        // serializes { name, message } across pubsub without custom error properties).
        expect(timeoutError).toBeInstanceOf(Error);
        const typedErr = timeoutError as Error & { timeoutType?: string };
        expect(typedErr.name).toBe('MastraTimeoutError');
        expect(typedErr.message).toContain('modelSettings.timeout.totalMs');
        if (timeoutError instanceof MastraTimeoutError) {
          expect(timeoutError.timeoutType).toBe('total');
        }
        // Even with tripwire set, totalTimeout must still close the stored signal run marker.
        await expect.poll(() => memoryStore.getSignalRun({ threadId }), { timeout: 5_000 }).toBeNull();
      } finally {
        await mastra.shutdown();
      }
    },
    15_000,
  );
});
