/**
 * A finished run releases its remote abort listener. That release is best effort: when the transport
 * rejects the unsubscribe, the run has still finished, so its reader gets no second terminal event and
 * its workflow rows are still deleted (PF-1875).
 */
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { InMemoryServerCache } from '../../../cache/inmemory';
import { CachingPubSub } from '../../../events/caching-pubsub';
import { EventEmitterPubSub } from '../../../events/event-emitter';
import { Mastra } from '../../../mastra';
import { InMemoryStore } from '../../../storage';
import { Agent } from '../../agent';
import { AGENT_CONTROL_TOPIC, AGENT_STREAM_TOPIC, AgentStreamEventTypes } from '../constants';
import { createDurableAgent } from '../create-durable-agent';
import { createEventedAgent } from '../create-evented-agent';
import { globalRunRegistry } from '../run-registry';
import { DurableRunRuntime } from '../run-runtime';
import type { DurableRunRuntimeOptions } from '../run-runtime';

const TERMINAL_EVENTS: string[] = [
  AgentStreamEventTypes.FINISH,
  AgentStreamEventTypes.ERROR,
  AgentStreamEventTypes.ABORT,
];

describe.each([
  ['durable', createDurableAgent],
  ['evented', createEventedAgent],
] as const)('%s run whose abort listener cannot be released', (_engine, createAgent) => {
  let pubsub: EventEmitterPubSub;

  beforeEach(() => {
    pubsub = new EventEmitterPubSub();
  });

  afterEach(async () => {
    vi.restoreAllMocks();
    globalRunRegistry.clear();
    await pubsub.close();
  });

  it('finishes once and deletes its workflow rows', async () => {
    const storage = new InMemoryStore();
    const agent = createAgent({
      agent: new Agent({
        id: 'answerer',
        name: 'answerer',
        instructions: 'Answer.',
        model: new MockLanguageModelV2({
          doStream: async () => ({
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              { type: 'text-start', id: 't' },
              { type: 'text-delta', id: 't', delta: 'done' },
              { type: 'text-end', id: 't' },
              { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
            ]),
            rawCall: { rawPrompt: null, rawSettings: {} },
          }),
        }),
      }),
      pubsub,
    });
    new Mastra({ agents: { answerer: agent }, storage, pubsub, logger: false });
    const unsubscribe = pubsub.unsubscribe.bind(pubsub);
    let failedReleases = 0;
    vi.spyOn(pubsub, 'unsubscribe').mockImplementation(async (topic, callback) => {
      await unsubscribe(topic, callback);
      if (!topic.startsWith(AGENT_CONTROL_TOPIC(''))) return;
      failedReleases++;
      throw new Error('connection reset');
    });

    const onError = vi.fn();
    const result = await agent.stream('hello', { onError });
    const execution = globalRunRegistry.get(result.runId)?.workflowExecution;
    const chunks: string[] = [];
    for await (const chunk of result.fullStream) chunks.push(chunk.type);
    await execution;

    const workflows = (await storage.getStore('workflows'))!;
    await vi.waitFor(async () => {
      expect(failedReleases).toBeGreaterThan(0);
      expect((await workflows.listWorkflowRuns()).runs).toEqual([]);
    });
    await pubsub.flush();
    const history = await agent.pubsub.getHistory(AGENT_STREAM_TOPIC(result.runId));
    expect(history.map(event => event.type).filter(type => TERMINAL_EVENTS.includes(type))).toEqual([
      AgentStreamEventTypes.FINISH,
    ]);
    expect(chunks.at(-1)).toBe('finish');
    expect(onError).not.toHaveBeenCalled();
    result.cleanup();
  });
});

it('retains a released abort marker across failed and concurrent topic cleanup', async () => {
  let releaseFirstClear!: () => void;
  const firstClear = new Promise<void>(resolve => {
    releaseFirstClear = resolve;
  });
  class RetryableInnerPubSub extends EventEmitterPubSub {
    clearAttempts = 0;

    override async clearTopicOrThrow(topic: string): Promise<void> {
      this.clearAttempts++;
      if (this.clearAttempts === 1) {
        await firstClear;
        throw new Error('connection reset');
      }
      await super.clearTopicOrThrow(topic);
    }
  }

  const inner = new RetryableInnerPubSub();
  const pubsub = new CachingPubSub(inner, new InMemoryServerCache());
  const runId = 'released-abort-cleanup-retry';
  const runtime = new DurableRunRuntime({
    agent: { id: 'retry-agent', __usesSharedRunLog: () => false },
    registry: () => globalRunRegistry,
    getMastra: () => undefined,
    streamBus: () => ({ forRun: () => ({ pubsub }) }),
  } as unknown as DurableRunRuntimeOptions);

  await runtime.publishCanceledRunTerminal(runId, undefined, pubsub);
  const first = runtime.clearAbortOfReleasedRun(runId);
  const second = runtime.clearAbortOfReleasedRun(runId);
  await vi.waitFor(() => expect(inner.clearAttempts).toBe(1));
  releaseFirstClear();
  await Promise.all([
    expect(first).rejects.toThrow('connection reset'),
    expect(second).rejects.toThrow('connection reset'),
  ]);
  await expect(runtime.clearAbortOfReleasedRun(runId)).resolves.toBeUndefined();
  await runtime.clearAbortOfReleasedRun(runId);
  expect(inner.clearAttempts).toBe(2);
  await inner.close();
});
