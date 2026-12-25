/**
 * What a run owns between its call and its registration on a thread: the thread's reservation and lease, the name of
 * the thread's signal run in storage, and the messages that join it meanwhile. A start that fails, is aborted or finds
 * another run on the thread leaves all three to their rightful owner, and a sender only hears that a run reads its
 * message once that is true.
 */
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';
import { EventEmitterPubSub } from '../../../events/event-emitter';
import type { PubSub } from '../../../events/pubsub';
import type { Event } from '../../../events/types';
import { UnixSocketPubSub } from '../../../events/unix-socket-pubsub';
import { Mastra } from '../../../mastra';
import { sharedBroker } from '../../../mastra/test-utils/shared-broker';
import { MockMemory } from '../../../memory/mock';
import { MASTRA_RESOURCE_ID_KEY, MASTRA_THREAD_ID_KEY, RequestContext } from '../../../request-context';
import { InMemoryStore } from '../../../storage';
import { createTool } from '../../../tools';
import { Agent } from '../../agent';
import { createSignal } from '../../signals';
import { expireRowWithRun } from '../../stored-signals';
import { AgentThreadSignalAdmissionError, agentThreadStreamRuntime } from '../../thread-stream-runtime';
import { agentThreadStreamKey } from '../../thread-stream-topic';
import type { AgentConfig } from '../../types';
import { DurableStepIds } from '../constants';
import { DurableAgent } from '../durable-agent';
import { EventedAgent } from '../evented-agent';

const RUN_ID = 'caller-supplied-run';
const SCOPE = { resourceId: 'customer', threadId: 'support' };
const MEMORY = { resource: SCOPE.resourceId, thread: SCOPE.threadId };

type Engine = 'durable' | 'evented' | 'native-default' | 'native-evented';
const ENGINES: Engine[] = ['durable', 'evented', 'native-default', 'native-evented'];
/** The engines that keep a run's signals in memory storage. */
const STORES_SIGNALS: Engine[] = ['evented', 'native-evented'];
const usage = { inputTokens: 1, outputTokens: 1, totalTokens: 2 };

function gate() {
  let release!: () => void;
  const promise = new Promise<void>(resolve => (release = resolve));
  return { promise, release };
}

const isQuiet = (promise: Promise<unknown>, ms = 100) =>
  Promise.race([
    promise.then(
      () => false,
      () => false,
    ),
    new Promise<boolean>(resolve => setTimeout(() => resolve(true), ms)),
  ]);

const occurrences = (prompt: string, text: string) => prompt.split(text).length - 1;

describe.each(ENGINES)('what a starting run owns on its thread [%s]', engine => {
  const storesSignals = STORES_SIGNALS.includes(engine);
  let storage: InMemoryStore;
  let closing: Array<() => Promise<unknown>>;

  beforeEach(() => {
    storage = new InMemoryStore();
    closing = [];
  });

  afterEach(async () => {
    vi.restoreAllMocks();
    for (const close of closing.reverse()) await close();
  });

  /** An agent on its own server. It asks to pay when the last message says so, and answers everything else. */
  function createServer({
    pubsub = new EventEmitterPubSub(),
    onModel,
    cleanupTimeoutMs,
    ...overrides
  }: Partial<AgentConfig<any, any, any>> & {
    pubsub?: PubSub;
    cleanupTimeoutMs?: number;
    /** Runs before a model request is answered. */
    onModel?: (prompt: string) => Promise<void> | void;
  } = {}) {
    const prompts: string[] = [];
    const model = new MockLanguageModelV2({
      doStream: async ({ prompt }) => {
        const text = JSON.stringify(prompt);
        prompts.push(text);
        await onModel?.(text);
        const last = prompt.at(-1)!;
        const pays = last.role === 'user' && JSON.stringify(last).includes('PAY');
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            ...(pays
              ? [{ type: 'tool-call' as const, toolCallId: 'call-1', toolName: 'pay', input: '{}' }]
              : [
                  { type: 'text-start' as const, id: 'text-1' },
                  { type: 'text-delta' as const, id: 'text-1', delta: 'answered' },
                  { type: 'text-end' as const, id: 'text-1' },
                ]),
            { type: 'finish', finishReason: pays ? 'tool-calls' : 'stop', usage },
          ]),
        };
      },
    });
    const pay = createTool({
      id: 'pay',
      description: 'Pays once approved',
      inputSchema: z.object({}),
      requireApproval: true,
      execute: async () => ({ paid: true }),
    });
    const config: AgentConfig<any, any, any> = {
      id: 'clerk',
      name: 'Clerk',
      instructions: 'Help the customer.',
      model,
      tools: { pay },
      memory: new MockMemory({ storage }),
      ...overrides,
    };
    const agent: Agent<any, any, any> =
      engine === 'durable'
        ? new DurableAgent({ agent: new Agent(config), pubsub })
        : engine === 'evented'
          ? new EventedAgent({ agent: new Agent(config), pubsub, cleanupTimeoutMs })
          : new Agent({
              ...config,
              durable: { executionEngine: engine === 'native-evented' ? 'evented' : 'default', cleanupTimeoutMs },
            });
    const mastra = new Mastra({ agents: { clerk: agent }, storage, pubsub, logger: false });
    closing.push(async () => {
      await mastra.shutdown();
      await (pubsub as { close?: () => Promise<void> }).close?.();
    });
    return { agent, mastra, pubsub, prompts };
  }

  const memoryStore = async () => (await storage.getStore('memory'))!;
  const signalRun = async () => (await memoryStore()).getSignalRun(SCOPE);

  /** Starts a run and reads it up to its approval prompt. */
  async function parkOnApproval(agent: Agent<any, any, any>, options: Record<string, unknown>) {
    const run = await agent.stream('PAY', options);
    let asked = false;
    for await (const chunk of run.fullStream) {
      if (chunk.type !== 'tool-call-approval') continue;
      asked = true;
      break;
    }
    expect(asked).toBe(true);
    return run;
  }

  /** Reads a run to its end: whether it paid, and what it answered. */
  async function readToEnd(run: { fullStream: AsyncIterable<any> }) {
    let paid = false;
    let text = '';
    for await (const chunk of run.fullStream) {
      if (chunk.type === 'error') throw chunk.payload.error;
      if (chunk.type === 'tool-result') paid = chunk.payload.result.paid;
      if (chunk.type === 'text-delta') text += chunk.payload.text;
    }
    return { paid, text };
  }

  /** Approves the payment {@link RUN_ID} asked for, and reads the run to its end. */
  const approve = async (agent: Agent<any, any, any>) =>
    readToEnd(await agent.approveToolCall({ runId: RUN_ID, toolCallId: 'call-1' }));

  /** Makes the next start fail once it is prepared, as it registers on its thread. */
  function failNextRegistration() {
    vi.spyOn(agentThreadStreamRuntime, 'registerRun').mockImplementationOnce(() => {
      throw new Error('registration unavailable');
    });
  }

  /** Dynamic instructions that hold the first preparation until the test lets it fail or go on. */
  function heldPreparation() {
    const reached = gate();
    const held = gate();
    let failure: Error | undefined;
    let first = true;
    return {
      reached: reached.promise,
      fail: () => {
        failure = new Error('instructions unavailable');
        held.release();
      },
      goOn: held.release,
      instructions: async () => {
        if (!first) return 'Help the customer.';
        first = false;
        reached.release();
        await held.promise;
        if (failure) throw failure;
        return 'Help the customer.';
      },
    };
  }

  describe('a thread another call uses', () => {
    it.each(['generate', 'stream'] as const)(
      'goes to the second of two concurrent calls once the first parks on an approval [%s]',
      async method => {
        const { agent } = createServer();

        const first =
          method === 'generate'
            ? agent.generate('PAY', { memory: MEMORY }).then(output => expect(output.finishReason).toBe('suspended'))
            : parkOnApproval(agent, { memory: MEMORY });
        const second = agent.generate('What now?', { memory: MEMORY });

        await first;
        expect((await second).text).toBe('answered');
      },
      15_000,
    );

    it.each(['generate', 'stream'] as const)(
      'goes to a waiting %s() once the run it waits for parks on an approval nobody reads past',
      async method => {
        const modelReached = gate();
        const modelHeld = gate();
        const { agent } = createServer({
          onModel: prompt => {
            if (!prompt.includes('PAY')) return;
            modelReached.release();
            return modelHeld.promise;
          },
        });
        const first = parkOnApproval(agent, { runId: RUN_ID, memory: MEMORY });
        await modelReached.promise;

        const second =
          method === 'generate'
            ? agent.generate('What now?', { memory: MEMORY }).then(output => output.text)
            : agent.stream('What now?', { memory: MEMORY }).then(async run => (await readToEnd(run)).text);
        expect(await isQuiet(second)).toBe(true);
        modelHeld.release();
        await first;

        expect(await second).toBe('answered');
        // The first run stays answerable.
        expect(await approve(agent)).toEqual({ paid: true, text: 'answered' });
      },
      15_000,
    );

    it.each(['socket', 'local'] as const)(
      'keeps an approval usable during a live turn on a %s bus',
      async bus => {
        const reached = gate();
        const held = gate();
        const sharedWorker = storesSignals && bus === 'socket';
        const cleanupTimeoutMs = 100;
        const dir = await mkdtemp(join(tmpdir(), 'approval-'));
        closing.push(() => rm(dir, { recursive: true, force: true }));
        const { agent } = createServer({
          pubsub: bus === 'socket' ? new UnixSocketPubSub(join(dir, 'signals.sock')) : new EventEmitterPubSub(),
          cleanupTimeoutMs: sharedWorker ? cleanupTimeoutMs : undefined,
          onModel: prompt => {
            if (!prompt.includes('another turn') || prompt.includes('tool-result')) return;
            reached.release();
            return held.promise;
          },
        });
        await parkOnApproval(agent, { runId: RUN_ID, memory: MEMORY });
        const second = agent.generate('another turn', { memory: MEMORY, runId: 'live-turn' });
        await reached.promise;
        try {
          if (sharedWorker) {
            await expect(approve(agent)).rejects.toMatchObject({ code: 'AGENT_THREAD_LEASE_CONFLICT' });
            // The refused reader expires while the other turn still holds the thread.
            await new Promise(resolve => setTimeout(resolve, cleanupTimeoutMs * 2));
            expect(agent.getActiveThreadRunId(SCOPE)).toBe('live-turn');
            expect(await signalRun()).toBe('live-turn');
          } else {
            expect(await approve(agent)).toEqual({ paid: true, text: 'answered' });
          }
        } finally {
          held.release();
        }
        expect((await second).text).toBe('answered');
        if (sharedWorker) expect(await approve(agent)).toEqual({ paid: true, text: 'answered' });
      },
      15_000,
    );

    if (storesSignals) {
      // Only EventedAgent accepts run-scoped signals before the model starts.
      const outcomes = engine === 'evented' ? ['abort', 'finish'] : ['abort', 'fail'];
      it.each(outcomes)(
        'keeps the preparing turn and its input after refusing an approval [%s]',
        async outcome => {
          const preparation = heldPreparation();
          let holding = false;
          const { agent, prompts } = createServer({
            pubsub: sharedBroker({ leases: true }).connect(),
            instructions: () => (holding ? preparation.instructions() : 'Help the customer.'),
          });
          await parkOnApproval(agent, { runId: RUN_ID, memory: MEMORY });
          if (engine === 'native-evented') await agent.generate('Another question', { memory: MEMORY });

          holding = true;
          const live = agent.generate('Live question', { memory: MEMORY, runId: 'live-turn' });
          await preparation.reached;
          try {
            expect(agent.getActiveThreadRunId(SCOPE)).toBe('live-turn');
            await expect(approve(agent)).rejects.toMatchObject({ code: 'AGENT_THREAD_LEASE_CONFLICT' });
            if (outcome === 'fail') {
              preparation.fail();
              await expect(live).rejects.toThrow('instructions unavailable');
            } else if (outcome === 'abort') {
              expect(agent.abortThreadStream({ ...SCOPE, expectedRunId: 'live-turn' })).toBe(true);
              preparation.goOn();
              await live.catch(() => undefined);
              expect(prompts.join()).not.toContain('Live question');
            } else {
              expect(agent.getActiveThreadRunId(SCOPE)).toBe('live-turn');
              const reminder = agent.sendSignal(
                { type: 'system-reminder', contents: 'FOR_LIVE_ONLY' },
                { ...SCOPE, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
              );
              preparation.goOn();
              expect((await live).text).toBe('answered');
              expect(await reminder.accepted).toMatchObject({ action: 'deliver', runId: 'live-turn' });
              expect(prompts.join()).toContain('FOR_LIVE_ONLY');
            }
          } finally {
            preparation.goOn();
            await live.catch(() => {});
          }
          expect((await agent.generate('Fresh question', { memory: MEMORY })).text).toBe('answered');
          expect(await approve(agent)).toEqual({ paid: true, text: 'answered' });
        },
        15_000,
      );

      if (engine === 'evented') {
        it('reports an expireWithRun signal as discarded when its run closes before insertion', async () => {
          const preparation = heldPreparation();
          const { agent } = createServer({ instructions: preparation.instructions });
          const store = await memoryStore();
          const enqueue = store.enqueuePendingSignal.bind(store);
          let closed = false;
          vi.spyOn(store, 'enqueuePendingSignal').mockImplementation(async args => {
            if (!closed && args.toRunId === RUN_ID) {
              closed = true;
              await store.closeSignalRun({ threadId: SCOPE.threadId, runId: RUN_ID, consumedIds: [] });
            }
            return enqueue(args);
          });

          const live = agent.generate('Live question', { runId: RUN_ID, memory: MEMORY });
          await preparation.reached;

          const reminder = agent.sendSignal(
            { type: 'system-reminder', contents: 'ONLY_FOR_THIS_RUN' },
            { ...SCOPE, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
          );
          preparation.goOn();
          await live;

          await expect(reminder.accepted).resolves.toMatchObject({ action: 'discard' });
          expect(closed).toBe(true);
        }, 15_000);
      }
    }

    it('goes back to a parked run approved before the turn that used it since gave up its lease', async () => {
      const dir = await mkdtemp(join(tmpdir(), 'start-ownership-'));
      /** A socket pubsub that keeps the second run's lease until the approved run was refused it. */
      class KeptLeasePubSub extends UnixSocketPubSub {
        readonly refused = gate();

        override async releaseLease(key: string, owner: string) {
          if (owner.includes('second-run')) await this.refused.promise;
          return super.releaseLease(key, owner);
        }

        override async acquireLease(key: string, owner: string, ttlMs: number) {
          const lease = await super.acquireLease(key, owner, ttlMs);
          if (!lease.acquired && owner.includes(RUN_ID) && lease.owner?.includes('second-run')) this.refused.release();
          return lease;
        }
      }
      const pubsub = new KeptLeasePubSub(join(dir, 'signals.sock'));
      closing.push(
        () => rm(dir, { recursive: true, force: true }),
        async () => pubsub.refused.release(),
      );
      const { agent } = createServer({ pubsub });
      await parkOnApproval(agent, { runId: RUN_ID, memory: MEMORY });
      const second = await agent.generate('What now?', { runId: 'second-run', memory: MEMORY });
      expect(second.text).toBe('answered');

      expect(await approve(agent)).toEqual({ paid: true, text: 'answered' });
    }, 30_000);

    it('is waited for on another server before the start names itself in storage or reads the thread', async () => {
      const broker = sharedBroker({ leases: true });
      const modelReached = gate();
      const modelHeld = gate();
      const holder = createServer({
        pubsub: broker.connect(),
        onModel: () => (modelReached.release(), modelHeld.promise),
      });
      const contender = createServer({ pubsub: broker.connect() });
      const first = holder.agent.generate('First question', { runId: RUN_ID, memory: MEMORY });
      await modelReached.promise;

      const second = contender.agent.generate('Second question', { runId: 'contender', memory: MEMORY });
      const stopped = new AbortController();
      const third = contender.agent.generate('Never asked', {
        runId: 'given-up',
        memory: { ...MEMORY },
        abortSignal: stopped.signal,
      });
      const givenUp = third.then(
        output => output.finishReason,
        () => 'rejected',
      );

      expect(await isQuiet(second)).toBe(true);
      expect(contender.prompts).toEqual([]);
      if (storesSignals) expect(await signalRun()).toBe(RUN_ID);
      stopped.abort();
      expect(await givenUp).not.toBe('stop');

      modelHeld.release();
      expect((await first).text).toBe('answered');
      expect((await second).text).toBe('answered');
      // It read the thread only once the first run had written to it.
      expect(contender.prompts).toHaveLength(1);
      expect(contender.prompts[0]).toContain('First question');
      expect(contender.prompts[0]).toContain('answered');
    }, 20_000);

    it.each([true, false])(
      'refuses a parked approval while another server owns the thread (run fencing: %s)',
      async fenced => {
        const workflows = (await storage.getStore('workflows'))!;
        if (!fenced) vi.spyOn(workflows, 'supportsRunFencing').mockReturnValue(false);

        const broker = sharedBroker({ leases: true });
        const modelReached = gate();
        const modelHeld = gate();
        const connection = broker.connect();
        const holder = createServer({ pubsub: connection });
        const contender = createServer({
          pubsub: broker.connect(),
          onModel: prompt => {
            if (!prompt.includes('another turn')) return;
            modelReached.release();
            return modelHeld.promise;
          },
        });

        await parkOnApproval(holder.agent, { runId: RUN_ID, memory: MEMORY });
        const live = contender.agent.generate('another turn', { runId: 'live-turn', memory: MEMORY });
        await modelReached.promise;
        try {
          await expect(approve(holder.agent)).rejects.toMatchObject({ code: 'AGENT_THREAD_LEASE_CONFLICT' });
        } finally {
          modelHeld.release();
        }

        expect((await live).text).toBe('answered');
        // An evented worker may still be checking its fence after the caller received the answer.
        // Wait for that claim to end before checking the thread. A live worker can reclaim a released lease.
        if (fenced)
          await expect.poll(() => workflows.getRunOwnership({ runId: 'live-turn' })).toMatchObject({ live: false });
        const key = agentThreadStreamKey(SCOPE.resourceId, SCOPE.threadId);
        await expect.poll(() => connection.getLeaseOwner(key)).toBeUndefined();
        expect(await approve(holder.agent)).toEqual({ paid: true, text: 'answered' });
      },
      15_000,
    );
  });

  describe('messages that join it', () => {
    /** Whether a later turn read the message, which none of them may read twice. */
    function readsOnce(prompts: string[], text: string) {
      const read = prompts.filter(prompt => prompt.includes(text));
      expect(read.every(prompt => occurrences(prompt, text) === 1)).toBe(true);
      return read.length > 0;
    }

    it.each([
      ['generate', 'while it prepares'],
      ['generate', 'after it prepared'],
      ['stream', 'while it prepares'],
      ['stream', 'after it prepared'],
    ] as const)(
      'are only reported delivered if a turn reads them, when the %s() they joined fails %s',
      async (method, when) => {
        const preparation = heldPreparation();
        const { agent, prompts } = createServer({ instructions: preparation.instructions });
        const failing = agent[method]('First question', { runId: RUN_ID, memory: MEMORY });
        const failed = expect(failing).rejects.toThrow('unavailable');
        await preparation.reached;

        const joined = agent.sendSignal({ type: 'user', contents: 'JOINED_THE_START' }, SCOPE);
        const answer = joined.accepted.then(
          accepted => accepted.action,
          (error: unknown) => error,
        );
        expect(await isQuiet(answer)).toBe(true);
        if (when === 'while it prepares') {
          preparation.fail();
        } else {
          failNextRegistration();
          preparation.goOn();
        }
        await failed;

        const outcome = await answer;
        await agent.generate('Second question', { memory: MEMORY });
        const read = readsOnce(prompts, 'JOINED_THE_START');
        if (read) {
          expect(outcome).toBe('deliver');
        } else {
          expect(outcome).toBeInstanceOf(AgentThreadSignalAdmissionError);
          expect(outcome).toMatchObject({ reason: 'run-not-started' });
          // The refused message left nothing behind, so it can be sent again.
          const again = agent.sendSignal({ type: 'user', contents: 'JOINED_THE_START', id: joined.signal.id }, SCOPE);
          const accepted = await again.accepted;
          expect(accepted.action).toBe('wake');
          if (accepted.action === 'wake') await accepted.output.getFullOutput();
          expect(readsOnce(prompts, 'JOINED_THE_START')).toBe(true);
        }
        expect(await (await memoryStore()).listPendingSignals({ threadId: SCOPE.threadId })).toEqual([]);
      },
      15_000,
    );

    it.each(['while it prepares', 'after it prepared'] as const)(
      'are only reported delivered if a turn reads them, when the wake they joined fails %s',
      async when => {
        const preparation = heldPreparation();
        const { agent, prompts } = createServer({ instructions: preparation.instructions });
        const wake = agent.sendSignal({ type: 'user', contents: 'WAKES' }, SCOPE);
        const woken = wake.accepted.then(
          accepted => accepted.action,
          () => 'refused',
        );
        const joined = agent.sendSignal({ type: 'user', contents: 'JOINED_THE_WAKE' }, SCOPE);
        const answer = joined.accepted.then(
          accepted => accepted.action,
          () => 'refused',
        );
        await preparation.reached;
        expect(await isQuiet(answer)).toBe(true);
        if (when === 'while it prepares') {
          preparation.fail();
        } else {
          failNextRegistration();
          preparation.goOn();
        }

        expect(await woken).toBe('refused');
        const outcome = await answer;
        await agent.generate('Next question', { memory: MEMORY });
        const read = readsOnce(prompts, 'JOINED_THE_WAKE');
        expect(outcome).toBe(read ? 'deliver' : 'refused');
        expect(await (await memoryStore()).listPendingSignals({ threadId: SCOPE.threadId })).toEqual([]);
      },
      15_000,
    );

    it.each(['one message', 'another message queued before it'] as const)(
      'reach a turn when they arrive between the run end and its last broadcast [%s]',
      async queued => {
        const dir = await mkdtemp(join(tmpdir(), 'start-ownership-'));
        /** A socket pubsub that holds the run's end on its way to the thread's followers. */
        class HeldEndPubSub extends UnixSocketPubSub {
          readonly ending = gate();
          readonly held = gate();

          override async publish(
            topic: string,
            event: Omit<Event, 'id' | 'createdAt'>,
            options?: { localOnly?: boolean },
          ) {
            if (event.type === 'run-completed' && event.runId === RUN_ID) {
              this.ending.release();
              await this.held.promise;
            }
            return super.publish(topic, event, options);
          }
        }
        const pubsub = new HeldEndPubSub(join(dir, 'signals.sock'));
        closing.push(() => rm(dir, { recursive: true, force: true }));
        const modelReached = gate();
        const modelHeld = gate();
        const { agent, prompts } = createServer({
          pubsub,
          onModel: () => (modelReached.release(), modelHeld.promise),
        });
        const first = agent.generate('First question', { runId: RUN_ID, memory: MEMORY });
        await modelReached.promise;
        const waiting =
          queued === 'one message' ? undefined : agent.queueMessage('QUEUED_BEHIND_THE_RUN', SCOPE).accepted;
        modelHeld.release();
        await pubsub.ending.promise;
        await vi.waitFor(() => expect(agent.getActiveThreadRunId(SCOPE)).not.toBe(RUN_ID));

        const arriving = agent.sendSignal({ type: 'user', contents: 'ARRIVED_AS_IT_ENDED' }, SCOPE).accepted;
        await new Promise(resolve => setTimeout(resolve, 50));
        pubsub.held.release();
        await first;

        const accepted = await arriving;
        expect(accepted).not.toMatchObject({ runId: RUN_ID });
        await waiting;
        await vi.waitFor(() => expect(prompts.join()).toContain('ARRIVED_AS_IT_ENDED'), 10_000);
        if (waiting) await vi.waitFor(() => expect(prompts.join()).toContain('QUEUED_BEHIND_THE_RUN'), 10_000);
        await agent.generate('Last question', { memory: MEMORY });
        expect(occurrences(prompts.at(-1)!, 'ARRIVED_AS_IT_ENDED')).toBe(1);
        if (waiting) expect(occurrences(prompts.at(-1)!, 'QUEUED_BEHIND_THE_RUN')).toBe(1);
      },
      30_000,
    );

    it.each(['finished', 'was stopped', 'finished on a thread it took from a parked one'] as const)(
      'reach a turn when they arrive before the release of its lease is through, after the run %s',
      async ended => {
        const dir = await mkdtemp(join(tmpdir(), 'start-ownership-'));
        /** A socket pubsub on which the broker takes its time to free the run's lease. */
        class SlowReleasePubSub extends UnixSocketPubSub {
          readonly releasing = gate();
          readonly held = gate();

          override async releaseLease(key: string, owner: string) {
            if (owner.includes(RUN_ID)) {
              this.releasing.release();
              await this.held.promise;
            }
            return super.releaseLease(key, owner);
          }
        }
        const pubsub = new SlowReleasePubSub(join(dir, 'signals.sock'));
        closing.push(() => rm(dir, { recursive: true, force: true }));
        const modelReached = gate();
        const modelHeld = gate();
        const { agent, prompts } = createServer({
          pubsub,
          onModel: prompt => {
            if (!prompt.includes('First question')) return;
            modelReached.release();
            return modelHeld.promise;
          },
        });
        if (ended === 'finished on a thread it took from a parked one') {
          await parkOnApproval(agent, { runId: 'parked-run', memory: MEMORY });
        }
        const first = await agent.stream('First question', { runId: RUN_ID, memory: MEMORY });
        const read = (async () => {
          for await (const _ of first.fullStream);
        })();
        await modelReached.promise;
        if (ended === 'was stopped') agent.abortRunStream(RUN_ID);
        modelHeld.release();
        await pubsub.releasing.promise;

        const arriving = agent.sendSignal({ type: 'user', contents: 'ARRIVED_AFTER_IT' }, SCOPE).accepted;
        await vi.waitFor(() => expect(prompts.join()).toContain('ARRIVED_AFTER_IT'), 10_000);
        pubsub.held.release();
        await read;

        expect(await arriving).toMatchObject({ action: 'wake', runId: expect.not.stringMatching(RUN_ID) });
        await agent.generate('Last question', { memory: MEMORY });
        expect(occurrences(prompts.at(-1)!, 'ARRIVED_AFTER_IT')).toBe(1);
      },
      30_000,
    );

    it('start no later turn when they expire with the run', async () => {
      const ending = gate();
      const held = gate();
      let holds = true;
      const { agent, prompts } = createServer({
        outputProcessors: [
          {
            id: 'holds-the-end',
            processOutputResult: async ({ messages }) => {
              if (holds) {
                holds = false;
                ending.release();
                await held.promise;
              }
              return messages;
            },
          },
        ],
      });
      const first = agent.generate('First question', { runId: RUN_ID, memory: MEMORY });
      await ending.promise;

      const reminder = agent.sendSignal(
        { type: 'system-reminder', contents: 'ONLY_FOR_THIS_RUN' },
        { ...SCOPE, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
      );
      const kept = agent.sendSignal({ type: 'user', contents: 'FOR_ANY_RUN' }, SCOPE);
      await reminder.accepted;
      held.release();
      await first;
      await kept.accepted;
      await vi.waitFor(() => expect(prompts.join()).toContain('FOR_ANY_RUN'), 10_000);
      await agent.generate('Last question', { memory: MEMORY });

      expect(prompts.join()).not.toContain('ONLY_FOR_THIS_RUN');
      expect(await (await memoryStore()).listPendingSignals({ threadId: SCOPE.threadId })).toEqual([]);
    }, 20_000);
  });

  describe('a start that never runs', () => {
    it('gives back the name of the signal run it took in storage', async () => {
      let fails = false;
      const { agent } = createServer({
        inputProcessors: [
          {
            id: 'fails-on-demand',
            processInput: async ({ messages }) => {
              if (fails) throw new Error('processor unavailable');
              return messages;
            },
          },
        ],
      });
      await agent.generate('First question', { memory: MEMORY });
      fails = true;

      await expect(agent.generate('Second question', { runId: RUN_ID, memory: MEMORY })).rejects.toThrow();

      expect(await signalRun()).toBeNull();
    });

    it('leaves the name of the signal run to a run that took it since', async () => {
      const store = await memoryStore();
      const { agent } = createServer({
        inputProcessors: [
          {
            id: 'fails-after-a-takeover',
            processInput: async () => {
              await store.setSignalRun({ ...SCOPE, runId: 'successor' });
              throw new Error('processor unavailable');
            },
          },
        ],
      });
      await store.saveThread({
        thread: {
          id: SCOPE.threadId,
          resourceId: SCOPE.resourceId,
          title: '',
          createdAt: new Date(0),
          updatedAt: new Date(0),
        },
      });

      await expect(agent.generate('Second question', { runId: RUN_ID, memory: MEMORY })).rejects.toThrow();

      expect(await signalRun()).toBe('successor');
    });

    it.each(['while it prepares', 'after it prepared'] as const)(
      'leaves its thread to the caller that reserved it when it fails %s',
      async when => {
        const { agent } = createServer({
          instructions: () => {
            if (when === 'while it prepares') throw new Error('instructions unavailable');
            return 'Help the customer.';
          },
        });
        if (when === 'after it prepared') failNextRegistration();
        const options = { runId: RUN_ID, memory: MEMORY };
        const release = agentThreadStreamRuntime.reserveRun(options, agent.getPubSub(), agent.id);
        expect(agent.getActiveThreadRunId(SCOPE)).toBe(RUN_ID);

        const starting = agent.stream('First question', {
          ...options,
          _threadRunReservationOwner: true,
        } as typeof options);
        await expect(starting).rejects.toThrow('unavailable');

        expect(agent.getActiveThreadRunId(SCOPE)).toBe(RUN_ID);
        release!();
        expect(agent.getActiveThreadRunId(SCOPE)).toBeUndefined();
      },
    );

    it('stays off the thread when it was aborted while it prepared', async () => {
      const preparation = heldPreparation();
      const modelReached = gate();
      const modelHeld = gate();
      const { agent, prompts } = createServer({
        instructions: preparation.instructions,
        onModel: () => (modelReached.release(), modelHeld.promise),
      });
      const aborted = agent.stream('Aborted question', { runId: RUN_ID, memory: MEMORY }).then(
        async run => {
          for await (const chunk of run.fullStream) if (chunk.type === 'text-delta') return 'answered';
          return 'ended';
        },
        () => 'refused',
      );
      await preparation.reached;
      expect(agent.abortRunStream(RUN_ID)).toBe(true);
      const next = agent.generate('Next question', { runId: 'next', memory: MEMORY });
      await modelReached.promise;

      preparation.goOn();
      // It ends while the next run still executes, and takes neither the thread nor its signals from it.
      expect(await aborted).not.toBe('answered');
      expect(agent.getActiveThreadRunId(SCOPE)).toBe('next');
      if (storesSignals) expect(await signalRun()).toBe('next');

      modelHeld.release();
      expect((await next).text).toBe('answered');
      expect(prompts).toHaveLength(1);
      expect(prompts[0]).not.toContain('Aborted question');
    }, 15_000);

    it.runIf(storesSignals)(
      'keeps the successor thread when a cancelled signal-store lookup outlasts the abort cache',
      async () => {
        const lookup = gate();
        const held = gate();
        const nextReached = gate();
        const nextHeld = gate();
        const { agent, prompts } = createServer({
          onModel: prompt => {
            if (!prompt.includes('Successor question')) return;
            nextReached.release();
            return nextHeld.promise;
          },
        });
        const signals = await import('../../stored-signals');
        const getStore = signals.pendingSignalsStoreOf;
        vi.spyOn(signals, 'pendingSignalsStoreOf').mockImplementationOnce(async memory => {
          lookup.release();
          await held.promise;
          return getStore(memory);
        });
        const first = agent.stream('Aborted question', { runId: RUN_ID, memory: MEMORY }).then(
          stream => readToEnd(stream),
          () => undefined,
        );
        await lookup.promise;
        try {
          vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
          expect(agent.abortRunStream(RUN_ID)).toBe(true);
          vi.advanceTimersByTime(6 * 60_000);
        } finally {
          vi.useRealTimers();
        }
        const successor = agent.generate('Successor question', { runId: 'successor', memory: MEMORY });
        try {
          await nextReached.promise;
          expect(await signalRun()).toBe('successor');
          held.release();
          await first;
          expect(await signalRun()).toBe('successor');
          expect(prompts).toHaveLength(1);
          expect(prompts[0]).not.toContain('Aborted question');
        } finally {
          held.release();
          nextHeld.release();
          await Promise.allSettled([first, successor]);
        }
        expect((await successor).text).toBe('answered');
      },
      15_000,
    );

    it.runIf(storesSignals)(
      'keeps the reservation if an abort arrives during thread rollback',
      async () => {
        const deleting = gate();
        const held = gate();
        const store = await memoryStore();
        const deleteThread = store.deleteThread.bind(store);
        vi.spyOn(store, 'deleteThread').mockImplementationOnce(async args => {
          deleting.release();
          await held.promise;
          return deleteThread(args);
        });
        let fail = true;
        const { agent } = createServer({
          inputProcessors: [
            {
              id: 'reject-first-start',
              processInput: async ({ messages }) => {
                if (fail) throw new Error('processor unavailable');
                return messages;
              },
            },
          ],
        });
        const first = agent.stream('First question', { runId: RUN_ID, memory: MEMORY });
        const failed = expect(first).rejects.toThrow('Input processor error');
        await deleting.promise;
        try {
          expect(agent.abortRunStream(RUN_ID)).toBe(true);
          expect(agent.getActiveThreadRunId(SCOPE)).toBe(RUN_ID);
        } finally {
          held.release();
          await failed;
        }
        fail = false;
        expect((await agent.generate('Next question', { memory: MEMORY })).text).toBe('answered');
      },
      15_000,
    );

    it.runIf(storesSignals)(
      'keeps an abort while a signal-store write outlasts the abort cache',
      async () => {
        const writing = gate();
        const hold = gate();
        const store = await memoryStore();
        const setSignalRun = store.setSignalRun.bind(store);
        vi.spyOn(store, 'setSignalRun').mockImplementationOnce(async args => {
          writing.release();
          await hold.promise;
          return setSignalRun(args);
        });
        const { agent, prompts } = createServer();
        const run = agent.stream('Aborted question', { runId: RUN_ID, memory: MEMORY }).then(
          stream => readToEnd(stream),
          () => undefined,
        );
        await writing.promise;
        try {
          vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
          expect(agent.abortRunStream(RUN_ID)).toBe(true);
          vi.advanceTimersByTime(6 * 60_000);
        } finally {
          vi.useRealTimers();
          hold.release();
        }
        await run;
        expect(prompts).toEqual([]);
        expect(await signalRun()).not.toBe(RUN_ID);
        expect((await agent.generate('Next question', { memory: MEMORY })).text).toBe('answered');
      },
      15_000,
    );

    it.runIf(storesSignals)(
      'does not let a delayed marker write erase the successor after an abort',
      async () => {
        // Hold the real storage write for A after the public start has reserved the thread. Aborting A must
        // not release the thread to B until A can no longer write a stale signal-run marker.
        const aSetReached = gate();
        const aSetHeld = gate();
        const successorModelReached = gate();
        const successorModelHeld = gate();
        const store = await memoryStore();
        const setSignalRun = store.setSignalRun.bind(store);
        let heldASet = false;
        vi.spyOn(store, 'setSignalRun').mockImplementation(async args => {
          if (args.runId === RUN_ID && !heldASet) {
            heldASet = true;
            aSetReached.release();
            await aSetHeld.promise;
          }
          return setSignalRun(args);
        });
        const { agent } = createServer({
          onModel: prompt => {
            if (!prompt.includes('Successor question')) return;
            successorModelReached.release();
            return successorModelHeld.promise;
          },
        });

        const aborted = agent.stream('Aborted question', { runId: RUN_ID, memory: MEMORY }).then(
          async run => {
            for await (const chunk of run.fullStream) if (chunk.type === 'text-delta') return 'answered';
            return 'ended';
          },
          () => 'refused',
        );
        await aSetReached.promise;
        const successor = agent.generate('Successor question', { runId: 'successor', memory: MEMORY });

        try {
          expect(agent.abortRunStream(RUN_ID)).toBe(true);

          // A's abort is prompt, but its reservation stays until the real signal-store write and cleanup settle. B must
          // not acquire the thread or name itself in storage while A's write is still held.
          expect(agent.getActiveThreadRunId(SCOPE)).toBe(RUN_ID);
          expect(await isQuiet(successorModelReached.promise)).toBe(true);
          expect(await signalRun()).not.toBe('successor');

          aSetHeld.release();
          expect(await aborted).not.toBe('answered');

          await expect.poll(() => signalRun(), { timeout: 5_000 }).toBe('successor');
          await successorModelReached.promise;
          // B starts only after A's marker has been closed, and its live marker remains intact.
          expect(await signalRun()).toBe('successor');
        } finally {
          aSetHeld.release();
          successorModelHeld.release();
          await Promise.allSettled([aborted, successor]);
        }
        expect((await successor).text).toBe('answered');
      },
      20_000,
    );

    it('keeps an abort when an input processor outlasts the abort tombstone after setSignalRun', async () => {
      const processorReached = gate();
      const processorHeld = gate();
      let firstRun = true;
      const { agent, prompts } = createServer({
        inputProcessors: [
          {
            id: 'slow-after-signal-run',
            processInput: async ({ messages }) => {
              if (!firstRun) return messages;
              firstRun = false;
              processorReached.release();
              await processorHeld.promise;
              return messages;
            },
          },
        ],
      });

      const aborted = agent.stream('Aborted slow processor', { runId: RUN_ID, memory: MEMORY }).then(
        async run => {
          for await (const chunk of run.fullStream) if (chunk.type === 'text-delta') return 'answered';
          return 'ended';
        },
        () => 'refused',
      );
      await processorReached.promise;
      try {
        vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
        expect(agent.abortRunStream(RUN_ID)).toBe(true);
        // Let the immediate abort marker-cleanup microtasks settle, then advance past the 5-minute
        // abort tombstone TTL while preparation is still mid-processor.
        await vi.advanceTimersByTimeAsync(6 * 60_000);
      } finally {
        vi.useRealTimers();
      }
      expect(agentThreadStreamRuntime.isRunAborted(RUN_ID, agent.getPubSub())).toBe(false);

      processorHeld.release();
      expect(await aborted).not.toBe('answered');
      expect(prompts).toEqual([]);
      expect((await agent.generate('After slow abort', { memory: MEMORY })).text).toBe('answered');
    }, 15_000);

    it.runIf(storesSignals)(
      'serializes two concurrent starts over a parked predecessor without overwriting setSignalRun',
      async () => {
        const { agent } = createServer();
        const parked = await parkOnApproval(agent, { runId: RUN_ID, memory: MEMORY });

        const store = await memoryStore();
        const origSetSignalRun = store.setSignalRun.bind(store);
        const setOrder: string[] = [];
        const firstSetReached = gate();
        const firstSetHeld = gate();
        const secondSetReached = gate();
        vi.spyOn(store, 'setSignalRun').mockImplementation(async args => {
          setOrder.push(args.runId);
          if (args.runId === 'contender-1') {
            firstSetReached.release();
            await firstSetHeld.promise;
          } else if (args.runId === 'contender-2') {
            secondSetReached.release();
          }
          return origSetSignalRun(args);
        });

        const first = agent.generate('Contender 1', { runId: 'contender-1', memory: MEMORY });
        await firstSetReached.promise;
        const second = agent.generate('Contender 2', { runId: 'contender-2', memory: MEMORY });

        // Contender 2 must stay queued behind contender 1's reservation rather than writing setSignalRun concurrently.
        expect(await isQuiet(secondSetReached.promise)).toBe(true);
        expect(setOrder).toEqual(['contender-1']);

        firstSetHeld.release();
        expect((await first).text).toBe('answered');
        expect((await second).text).toBe('answered');
        expect(setOrder).toEqual(['contender-1', 'contender-2']);
        (parked as { cleanup?: () => void }).cleanup?.();
      },
      15_000,
    );

    it('honors abortSignal while waiting behind an active run on the same thread', async () => {
      const modelReached = gate();
      const modelHeld = gate();
      const { agent } = createServer({
        onModel: prompt => {
          if (!prompt.includes('First active')) return;
          modelReached.release();
          return modelHeld.promise;
        },
      });
      const first = agent.generate('First active', { runId: RUN_ID, memory: MEMORY });
      await modelReached.promise;

      const controller = new AbortController();
      const waiting = agent.generate('Waiting canceled', {
        runId: 'waiter-run',
        memory: MEMORY,
        abortSignal: controller.signal,
      });
      expect(await isQuiet(waiting)).toBe(true);

      controller.abort(new Error('caller cancelled wait'));
      await expect(waiting).rejects.toThrow(/caller cancelled wait|abort/i);

      modelHeld.release();
      expect((await first).text).toBe('answered');
    }, 15_000);

    it('wakes a reservation waiter when releaseThreadRunReservation releases a failed start', async () => {
      const pubsub = new EventEmitterPubSub();
      const options = { runId: 'failed-native-start', memory: MEMORY };
      const release = agentThreadStreamRuntime.reserveRun(options, pubsub, 'clerk');
      expect(release).toBeDefined();

      const waiter = agentThreadStreamRuntime.waitForThreadRunReservation(
        { runId: 'waiting-wrapper-start', memory: MEMORY },
        pubsub,
        'clerk',
      );
      expect(await isQuiet(waiter)).toBe(true);

      agentThreadStreamRuntime.releaseThreadRunReservation('failed-native-start', pubsub);
      await expect(waiter).resolves.toBeUndefined();
      await pubsub.close();
    });

    it.runIf(storesSignals)(
      'does not let Execution 1 async signal expiry cancel Execution 2 expireWithRun signal on reused runId',
      async () => {
        const store = await memoryStore();
        const workflows = (await storage.getStore('workflows'))!;
        const model2Reached = gate();
        const model2Held = gate();
        const { agent, prompts } = createServer({
          onModel: prompt => {
            if (prompt.includes('Exec 2') && !prompt.includes('EXEC2_SCOPED')) {
              model2Reached.release();
              return model2Held.promise;
            }
            return undefined;
          },
        });

        const exec1 = await parkOnApproval(agent, { runId: RUN_ID, memory: MEMORY });
        await expect
          .poll(async () => {
            const row = await workflows.getWorkflowRunById({
              workflowName: DurableStepIds.AGENTIC_LOOP,
              runId: RUN_ID,
            });
            const snap = typeof row?.snapshot === 'string' ? JSON.parse(row.snapshot) : row?.snapshot;
            const ownership = await workflows.getRunOwnership({ runId: RUN_ID });
            return snap?.status === 'suspended' && !ownership?.holder;
          })
          .toBe(true);
        const sig1 = agent.sendSignal(
          { type: 'user', contents: 'EXEC1_SCOPED' },
          { ...SCOPE, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
        );
        await expect(sig1.accepted).resolves.toEqual({ action: 'deliver', runId: RUN_ID });

        // Hold Execution 1's parked closeSignalRun so #expireStoredSignals waits until after
        // Execution 2 has reused RUN_ID and written its own expireWithRun signal.
        const closeReached = gate();
        const closeHeld = gate();
        const origClose = store.closeSignalRun.bind(store);
        let heldFirstClose = false;
        vi.spyOn(store, 'closeSignalRun').mockImplementation(async args => {
          const res = await origClose(args);
          if (!heldFirstClose) {
            heldFirstClose = true;
            closeReached.release();
            await closeHeld.promise;
          }
          return res;
        });

        const cancelReached = gate();
        const origCancel = store.cancelPendingSignals.bind(store);
        const cancelCalls: string[][] = [];
        vi.spyOn(store, 'cancelPendingSignals').mockImplementation(async args => {
          cancelCalls.push([...args.ids]);
          const res = await origCancel(args);
          if (args.ids.length > 0) cancelReached.release();
          return res;
        });

        try {
          expect(agent.abortRunStream(RUN_ID)).toBe(true);
          await closeReached.promise;
          // `closeParkedStoredSignalRun` holds an execution fence while `closeSignalRun` is in flight;
          // release that claim here to simulate a delayed close acknowledgment outliving its claim lease
          // so Execution 2 can claim `RUN_ID` while Execution 1's `#expireStoredSignals` is still pending.
          const closeOwner = await workflows.getRunOwnership({ runId: RUN_ID });
          if (closeOwner) {
            await workflows.releaseRunOwnership({
              runId: RUN_ID,
              generation: closeOwner.generation,
              ownerId: closeOwner.ownerId,
            });
          }
          // Let exec1's claim-release check observe the idle run before exec2 claims RUN_ID;
          // exec1's end-of-run check still stays parked on `closeHeld`.
          await new Promise(resolve => setTimeout(resolve, 20));
          expect(agent.getActiveThreadRunId(SCOPE)).toBeUndefined();
          (exec1 as { cleanup?: () => void }).cleanup?.();

          for (const workflowName of [DurableStepIds.AGENTIC_LOOP, DurableStepIds.AGENTIC_EXECUTION]) {
            const { runs } = await workflows.listWorkflowRuns({ workflowName });
            for (const row of runs) {
              await workflows.deleteWorkflowRunById({ workflowName, runId: row.runId });
            }
          }

          const exec2 = agent.generate('Exec 2', { runId: RUN_ID, memory: MEMORY, maxSteps: 4 });
          await model2Reached.promise;
          const sig2 = agent.sendSignal(
            { type: 'user', contents: 'EXEC2_SCOPED' },
            { ...SCOPE, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
          );
          await expect(sig2.accepted).resolves.toEqual({ action: 'deliver', runId: RUN_ID });

          // Release Execution 1's close so its end-of-run #expireStoredSignals runs while Execution 2 is active.
          closeHeld.release();
          await cancelReached.promise;
          expect(cancelCalls.flat()).toContain(sig1.signal.id);
          expect(cancelCalls.flat()).not.toContain(sig2.signal.id);

          model2Held.release();
          expect((await exec2).text).toBe('answered');
          expect(prompts.some(p => p.includes('EXEC2_SCOPED'))).toBe(true);
        } finally {
          closeHeld.release();
          model2Held.release();
          (exec1 as { cleanup?: () => void }).cleanup?.();
        }
      },
      20_000,
    );

    it.each(['stream', 'generate'] as const)(
      'rolls back cleanly when async thread registration refuses without lease [%s]',
      async method => {
        const { agent } = createServer();
        const origRegister = agentThreadStreamRuntime.registerRun.bind(agentThreadStreamRuntime);
        vi.spyOn(agentThreadStreamRuntime, 'registerRun').mockImplementationOnce((...args) => {
          void origRegister;
          return Promise.reject(new Error('refused without thread lease')) as any;
        });

        const call =
          method === 'stream'
            ? agent.stream('Refused start', { runId: RUN_ID, memory: MEMORY })
            : agent.generate('Refused start', { runId: RUN_ID, memory: MEMORY });
        await expect(call).rejects.toThrow('refused without thread lease');

        expect(agent.getActiveThreadRunId(SCOPE)).toBeUndefined();
        if (storesSignals) expect(await signalRun()).toBeFalsy();
        // A clean retry with the exact same RUN_ID must succeed immediately.
        expect((await agent.generate('Retry after refusal', { runId: RUN_ID, memory: MEMORY })).text).toBe('answered');
      },
      15_000,
    );

    it.runIf(storesSignals)(
      'skips closeUnstartedSignalRun in preparation catch after losing reservation to successor',
      async () => {
        const processorReached = gate();
        const processorHeld = gate();
        let failFirst = true;
        const successorReached = gate();
        const successorHeld = gate();
        const { agent } = createServer({
          inputProcessors: [
            {
              id: 'fail-after-abort',
              processInput: async ({ messages }) => {
                if (!failFirst) return messages;
                failFirst = false;
                processorReached.release();
                await processorHeld.promise;
                throw new Error('aborted preparation failed late');
              },
            },
          ],
          onModel: prompt => {
            if (!prompt.includes('Successor after abort')) return;
            successorReached.release();
            return successorHeld.promise;
          },
        });

        const store = await memoryStore();
        const closeCalls: string[] = [];
        const origClose = store.closeSignalRun.bind(store);
        vi.spyOn(store, 'closeSignalRun').mockImplementation(async args => {
          closeCalls.push(args.runId);
          return origClose(args);
        });

        const first = agent.stream('Aborted first', { runId: RUN_ID, memory: MEMORY });
        await processorReached.promise;
        expect(agent.abortRunStream(RUN_ID)).toBe(true);

        const successor = agent.generate('Successor after abort', { runId: 'successor-after-abort', memory: MEMORY });
        await successorReached.promise;
        expect(await signalRun()).toBe('successor-after-abort');
        const closeCallsBeforeThrow = closeCalls.length;

        // First attempt's processor now throws after losing its reservation; its catch must NOT call closeSignalRun.
        processorHeld.release();
        await expect(first).rejects.toThrow(/aborted preparation failed late|Input processor error/i);
        expect(closeCalls.slice(closeCallsBeforeThrow)).toEqual([]);
        expect(await signalRun()).toBe('successor-after-abort');

        successorHeld.release();
        expect((await successor).text).toBe('answered');
      },
      15_000,
    );

    it.runIf(storesSignals)(
      'does not prematurely release a parked auto-resume run when storage holds only expired run-scoped rows',
      async () => {
        const { agent } = createServer();
        const store = await memoryStore();
        await store.saveThread({
          thread: {
            id: SCOPE.threadId,
            resourceId: SCOPE.resourceId,
            title: '',
            createdAt: new Date(),
            updatedAt: new Date(),
          },
        });
        // Seed an expired run-scoped row from an older execution before the new run parks with autoResumeSuspendedTools.
        const stale = createSignal({ type: 'user', contents: 'STALE_SCOPED_ONLY' }).toDBMessage(SCOPE);
        expireRowWithRun(stale, 'prior-run', 'prior-binding');
        await store.enqueuePendingSignal({ message: stale });

        const parked = await parkOnApproval(agent, {
          runId: RUN_ID,
          memory: MEMORY,
          autoResumeSuspendedTools: true,
        });
        await new Promise(resolve => setTimeout(resolve, 100));

        // The parked run must remain active on the thread; the expired run-scoped row is not deliverable follow-up input.
        expect(agent.getActiveThreadRunId(SCOPE)).toBe(RUN_ID);
        (parked as { cleanup?: () => void }).cleanup?.();
      },
      15_000,
    );
  });

  describe('the thread its options name', () => {
    it.each(['thread', 'resource'] as const)(
      'combines its default memory with a call that only names the %s',
      async part => {
        const modelReached = gate();
        const modelHeld = gate();
        const { agent, prompts } = createServer({
          defaultOptions: { memory: MEMORY },
          onModel: () => (modelReached.release(), modelHeld.promise),
        });

        const running = agent.generate('First question', { memory: { [part]: MEMORY[part] } as typeof MEMORY });
        await modelReached.promise;
        const runId = agent.getActiveThreadRunId(SCOPE);
        expect(runId).toBeDefined();
        if (storesSignals) expect(await signalRun()).toBe(runId);
        const second = agent.generate('Second question', { memory: MEMORY });
        expect(await isQuiet(second)).toBe(true);
        modelHeld.release();

        expect((await running).text).toBe('answered');
        expect((await second).text).toBe('answered');
        expect(prompts[1]).toContain('First question');
      },
      15_000,
    );

    it('is the one its default request context reserves', async () => {
      const modelReached = gate();
      const modelHeld = gate();
      const { agent } = createServer({
        defaultOptions: () => {
          const requestContext = new RequestContext();
          requestContext.set(MASTRA_RESOURCE_ID_KEY, SCOPE.resourceId);
          requestContext.set(MASTRA_THREAD_ID_KEY, SCOPE.threadId);
          return { requestContext };
        },
        onModel: () => (modelReached.release(), modelHeld.promise),
      });

      const running = agent.generate('First question', { runId: RUN_ID });
      await modelReached.promise;
      expect(agent.getActiveThreadRunId(SCOPE)).toBe(RUN_ID);
      if (storesSignals) expect(await signalRun()).toBe(RUN_ID);
      modelHeld.release();
      expect((await running).text).toBe('answered');
    }, 15_000);

    it('is not taken by a run whose default memory only reads it', async () => {
      const modelReached = gate();
      const modelHeld = gate();
      const { agent } = createServer({
        defaultOptions: { memory: { ...MEMORY, options: { readOnly: true } } },
        onModel: prompt => {
          if (prompt.includes('Reads')) return;
          modelReached.release();
          return modelHeld.promise;
        },
      });
      const writing = agent.generate('Writes', {
        runId: RUN_ID,
        memory: { ...MEMORY, options: { readOnly: false } },
      });
      await modelReached.promise;

      // Neither waits for the thread nor takes it from the run that writes to it.
      expect((await agent.generate('Reads', { memory: { thread: MEMORY.thread } as typeof MEMORY })).text).toBe(
        'answered',
      );
      expect(agent.getActiveThreadRunId(SCOPE)).toBe(RUN_ID);
      if (storesSignals) expect(await signalRun()).toBe(RUN_ID);
      modelHeld.release();
      expect((await writing).text).toBe('answered');
    }, 15_000);

    // A run parked on an approval keeps the signals sent to it in storage, where another server's resume finds them.
    it.runIf(engine === 'evented')('keeps its signals in storage when prepare() made it ready first', async () => {
      const { agent } = createServer();
      const prepared = await (agent as EventedAgent).prepare('PAY', { runId: RUN_ID, memory: MEMORY });
      expect(prepared.workflowInput.signalsStored).toBeFalsy();
      expect(await signalRun()).toBeFalsy();
      expect(agent.getActiveThreadRunId(SCOPE)).toBeUndefined();

      const run = await parkOnApproval(agent, { runId: RUN_ID, memory: MEMORY });
      await expectSignalStored(agent);
      (run as { cleanup?: () => void }).cleanup?.();
    });

    it.runIf(storesSignals)('keeps its signals in storage when only its scopes name the thread', async () => {
      const { agent } = createServer();
      const scopes = [`thread:${SCOPE.threadId}`, `resource:${SCOPE.resourceId}`];
      const run = await parkOnApproval(agent, { runId: RUN_ID, scopes });
      await expectSignalStored(agent);
      (run as { cleanup?: () => void }).cleanup?.();
    });

    it.each(['stream', 'generate'] as const)(
      'rolls back cleanly on real async lease conflict during thread registration without mocking registerRun [%s]',
      async method => {
        const key = agentThreadStreamKey(SCOPE.resourceId, SCOPE.threadId);
        let conflictOnNextAcquire = false;
        let foreignOwner: string | undefined = 'foreign-run-holder';
        class ConflictAtRegistrationPubSub extends EventEmitterPubSub {
          private acquireCount = 0;
          override async acquireLease(k: string, owner: string, ttlMs: number) {
            if (k === key) {
              this.acquireCount++;
              // Let pre-preparation claimThreadLease succeed (call 1), then simulate another replica
              // taking the lease right before #registerProducedRun acquires it (call 2+).
              if (conflictOnNextAcquire && foreignOwner) {
                return { acquired: false, owner: foreignOwner };
              }
              if (this.acquireCount === 1) {
                conflictOnNextAcquire = true;
              }
            }
            return super.acquireLease(k, owner, ttlMs);
          }
          override async getLeaseOwner(k: string) {
            if (k === key && conflictOnNextAcquire && foreignOwner) return foreignOwner;
            return super.getLeaseOwner(k);
          }
        }
        const pubsub = new ConflictAtRegistrationPubSub();
        const { agent } = createServer({ pubsub });

        let waiterWoke = false;
        const waiter = agentThreadStreamRuntime
          .waitForThreadRunReservation({ runId: 'waiter-after-conflict', memory: MEMORY }, pubsub, agent.id, agent)
          .then(() => {
            waiterWoke = true;
          });

        const call =
          method === 'stream'
            ? agent.stream('Refused by lease', { runId: RUN_ID, memory: MEMORY })
            : agent.generate('Refused by lease', { runId: RUN_ID, memory: MEMORY });
        await expect(call).rejects.toThrow(/lease|occupied|conflict/i);

        // Reservation, active thread slot, and signalRunId must all be cleanly released.
        expect(agent.getActiveThreadRunId(SCOPE)).toBeUndefined();
        if (storesSignals) expect(await signalRun()).toBeFalsy();
        await expect(waiter).resolves.toBeUndefined();
        expect(waiterWoke).toBe(true);

        // Once the foreign lease clears, retrying the exact same RUN_ID succeeds cleanly.
        foreignOwner = undefined;
        conflictOnNextAcquire = false;
        expect((await agent.generate('Retry after real lease conflict', { runId: RUN_ID, memory: MEMORY })).text).toBe(
          'answered',
        );
      },
      15_000,
    );

    it.each(['stream', 'generate'] as const)(
      'rolls back cleanly when run-registered publish rejects without mocking registerRun [%s]',
      async method => {
        const pubsub = new EventEmitterPubSub();
        const { agent } = createServer({ pubsub });
        const origPublish = pubsub.publish.bind(pubsub);
        let failedOnce = false;
        const publishSpy = vi.spyOn(pubsub, 'publish').mockImplementation(async (topic, event, options) => {
          const data = event.data as { type?: string; runId?: string } | undefined;
          if (!failedOnce && data?.type === 'run-registered' && data.runId === RUN_ID) {
            failedOnce = true;
            throw new Error('run-registered publish failed');
          }
          return origPublish(topic, event, options);
        });

        try {
          const call =
            method === 'stream'
              ? agent.stream('Refused publish', { runId: RUN_ID, memory: MEMORY })
              : agent.generate('Refused publish', { runId: RUN_ID, memory: MEMORY });
          await expect(call).rejects.toThrow('run-registered publish failed');

          expect(agent.getActiveThreadRunId(SCOPE)).toBeUndefined();
          if (storesSignals) expect(await signalRun()).toBeFalsy();
          expect(await pubsub.getLeaseOwner(agentThreadStreamKey(SCOPE.resourceId, SCOPE.threadId))).toBeUndefined();
          expect((await agent.generate('Retry after publish failure', { runId: RUN_ID, memory: MEMORY })).text).toBe(
            'answered',
          );
        } finally {
          publishSpy.mockRestore();
        }
      },
      15_000,
    );

    it.each(['stream', 'generate'] as const)(
      'does not surface an unhandled rejection when stream subscription rejects while registration is blocked [%s]',
      async method => {
        const pubsub = new EventEmitterPubSub();
        const { agent } = createServer({ pubsub });
        const unhandled: unknown[] = [];
        const onUnhandled = (reason: unknown) => {
          unhandled.push(reason);
        };
        process.on('unhandledRejection', onUnhandled);

        const regReached = gate();
        const regHeld = gate();
        const origPublish = pubsub.publish.bind(pubsub);
        const origSubscribe = pubsub.subscribe.bind(pubsub);
        let rejectedSub = false;
        const subSpy = vi.spyOn(pubsub, 'subscribe').mockImplementation(async (topic, cb, opts) => {
          if (!rejectedSub && topic.includes(RUN_ID)) {
            rejectedSub = true;
            throw new Error('run topic subscribe failed');
          }
          return origSubscribe(topic, cb, opts);
        });
        const pubSpy = vi.spyOn(pubsub, 'publish').mockImplementation(async (topic, event, opts) => {
          const data = event.data as { type?: string; runId?: string } | undefined;
          if (data?.type === 'run-registered' && data.runId === RUN_ID) {
            regReached.release();
            await regHeld.promise;
            throw new Error('registration also failed');
          }
          return origPublish(topic, event, opts);
        });

        try {
          const call =
            method === 'stream'
              ? agent.stream('Sub rejects during reg', { runId: RUN_ID, memory: MEMORY })
              : agent.generate('Sub rejects during reg', { runId: RUN_ID, memory: MEMORY });
          await regReached.promise;
          // Give the rejected `ready` promise multiple turns to fire unhandledRejection if unobserved.
          await new Promise(resolve => setTimeout(resolve, 40));
          regHeld.release();
          await expect(call).rejects.toThrow('registration also failed');
          await new Promise(resolve => setTimeout(resolve, 40));
          expect(unhandled).toEqual([]);
        } finally {
          regHeld.release();
          subSpy.mockRestore();
          pubSpy.mockRestore();
          process.off('unhandledRejection', onUnhandled);
        }
      },
      15_000,
    );

    it.runIf(storesSignals)(
      'closes signalRunId immediately on preparation abort even while an input processor stays blocked and later throws without a successor',
      async () => {
        const processorReached = gate();
        const processorHeld = gate();
        let failFirst = true;
        const { agent } = createServer({
          inputProcessors: [
            {
              id: 'stalled-processor-after-marker',
              processInput: async ({ messages }) => {
                if (!failFirst) return messages;
                failFirst = false;
                processorReached.release();
                await processorHeld.promise;
                throw new Error('stalled processor failed after abort');
              },
            },
          ],
        });

        const first = agent.stream('Aborted while stalled', { runId: RUN_ID, memory: MEMORY });
        await processorReached.promise;
        expect(await signalRun()).toBe(RUN_ID);

        expect(agent.abortRunStream(RUN_ID)).toBe(true);
        // Marker must close immediately on abort WITHOUT waiting for the stalled input processor.
        await vi.waitFor(async () => expect(await signalRun()).toBeNull(), { timeout: 5_000 });

        processorHeld.release();
        await expect(first).rejects.toThrow(/stalled processor failed after abort|Input processor error|aborted/i);
        expect(await signalRun()).toBeNull();
        expect(agent.getActiveThreadRunId(SCOPE)).toBeUndefined();
        expect((await agent.generate('Fresh turn after stalled abort', { memory: MEMORY })).text).toBe('answered');
      },
      15_000,
    );

    it.runIf(storesSignals)(
      'cleans up caller-owned follow-up reservation state cleanly when follow-up startup fails',
      async () => {
        let failFollowUp = true;
        const { agent, prompts } = createServer({
          inputProcessors: [
            {
              id: 'fail-follow-up-once',
              processInput: async ({ messages }) => {
                const text = JSON.stringify(messages);
                if (failFollowUp && text.includes('LEFTOVER_FOLLOW_UP')) {
                  failFollowUp = false;
                  throw new Error('follow-up input processor failed');
                }
                return messages;
              },
            },
          ],
        });
        const store = await memoryStore();
        const first = await agent.stream('Initial run', { runId: RUN_ID, memory: MEMORY });
        for await (const _chunk of first.fullStream) {
          // drain initial run
        }
        // Enqueue a pending leftover after run 1 and trigger follow-up via a second run whose close leaves it.
        const second = await agent.stream('Run before follow-up', { runId: 'run-before-fu', memory: MEMORY });
        await store.closeSignalRun({ threadId: SCOPE.threadId, runId: 'run-before-fu', consumedIds: [] });
        const leftover = agent.sendSignal({ type: 'user', contents: 'LEFTOVER_FOLLOW_UP' }, SCOPE);
        await expect(leftover.accepted).resolves.toEqual({ action: 'deliver', runId: 'run-before-fu' });
        for await (const _chunk of second.fullStream) {
          // drain second run so #drainStoredLeftovers attempts follow-up and hits the processor failure
        }
        await vi.waitFor(() => expect(failFollowUp).toBe(false), { timeout: 5_000 });
        await vi.waitFor(() => expect(agent.getActiveThreadRunId(SCOPE)).toBeUndefined(), { timeout: 5_000 });

        // Next clean turn succeeds and consumes the preserved leftover once.
        expect((await agent.generate('Recovery turn', { memory: MEMORY })).text).toBe('answered');
        expect(prompts.some(p => p.includes('LEFTOVER_FOLLOW_UP'))).toBe(true);
      },
      15_000,
    );

    it.runIf(storesSignals)(
      'refuses provisional registration on acquired:false with undefined owner or same-runId competing token without leaking save listeners or unregisteredStreamIds',
      async () => {
        const threadSaves = await import('../../thread-saves');
        for (const refusal of [
          { acquired: false as const, owner: undefined },
          {
            acquired: false as const,
            owner: `mastra-thread-owner:${JSON.stringify([RUN_ID, 'other-source', 'other-nonce'])}`,
          },
        ]) {
          const { agent, prompts, pubsub } = createServer();
          const { resolveLeaseProvider } = await import('../../../events/pubsub');
          const provider = resolveLeaseProvider(pubsub);
          let failOnce = true;
          const acquireSpy = vi.spyOn(provider, 'acquireLease').mockImplementation(async () => {
            if (failOnce) {
              failOnce = false;
              return refusal;
            }
            return { acquired: true };
          });
          // Track every onThreadMessagesSaved listener added during the refused start and assert it unsubscribes.
          let activeSaveListeners = 0;
          const origOnSaved = threadSaves.onThreadMessagesSaved;
          const saveSpy = vi.spyOn(threadSaves, 'onThreadMessagesSaved').mockImplementation((args, listener) => {
            activeSaveListeners += 1;
            const unsub = origOnSaved(args, listener);
            let called = false;
            return () => {
              if (!called) {
                called = true;
                activeSaveListeners -= 1;
              }
              unsub();
            };
          });
          // Skip pre-registration claimThreadLease refusal so the refusal hits registerRun itself.
          const claimSpy = vi.spyOn(agentThreadStreamRuntime, 'claimThreadLease').mockResolvedValueOnce(undefined);
          try {
            await expect(agent.stream('Refused lease start', { runId: RUN_ID, memory: MEMORY })).rejects.toMatchObject({
              name: 'AgentThreadLeaseConflictError',
            });
            // Workflow must not have launched on lease refusal.
            expect(prompts).toEqual([]);
            expect(agent.getActiveThreadRunId(SCOPE)).toBeUndefined();
            // Provisional failure must cancel its broadcast and detach its save listener immediately.
            await vi.waitFor(() => expect(activeSaveListeners).toBe(0), { timeout: 5_000 });
            // Retry succeeds cleanly once lease acquisition is allowed.
            expect((await agent.generate('Recovered after lease refusal', { memory: MEMORY })).text).toBe('answered');
          } finally {
            saveSpy.mockRestore();
            claimSpy.mockRestore();
            acquireSpy.mockRestore();
          }
        }
      },
      15_000,
    );

    it.runIf(storesSignals)(
      'holds reservation and execution claim while an abort-triggered marker close is stalled even if preparation throws first',
      async () => {
        const processorReached = gate();
        const processorHeld = gate();
        const closeReached = gate();
        const closeHeld = gate();
        let failFirst = true;
        const { agent } = createServer({
          inputProcessors: [
            {
              id: 'fail-before-close-finishes',
              processInput: async ({ messages }) => {
                if (!failFirst) return messages;
                failFirst = false;
                processorReached.release();
                await processorHeld.promise;
                throw new Error('preparation threw while marker close was stalled');
              },
            },
          ],
        });

        const store = await memoryStore();
        const origClose = store.closeSignalRun.bind(store);
        let stallOnce = true;
        const closeSpy = vi.spyOn(store, 'closeSignalRun').mockImplementation(async args => {
          if (stallOnce && args.runId === RUN_ID) {
            stallOnce = false;
            closeReached.release();
            await closeHeld.promise;
          }
          return origClose(args);
        });

        try {
          const first = agent.stream('Aborted A', { runId: RUN_ID, memory: MEMORY });
          await processorReached.promise;
          expect(await signalRun()).toBe(RUN_ID);

          // Abort A: triggers immediate closeSignalRun which stalls on closeHeld.
          expect(agent.abortRunStream(RUN_ID)).toBe(true);
          await closeReached.promise;

          // Let preparation throw BEFORE closeSignalRun finishes.
          processorHeld.release();
          await expect(first).rejects.toThrow(
            /preparation threw while marker close was stalled|Input processor error|aborted/i,
          );

          // Attempting to reuse the exact same public runId while A's closeSignalRun is STILL stalled
          // must be refused (holding reservation + execution claim) rather than letting B open its marker,
          // and a fresh turn on the same thread must also wait until A's delayed close finishes.
          const setSpy = vi.spyOn(store, 'setSignalRun');
          let nextTurn: Promise<{ text: string }> | undefined;
          try {
            await expect(agent.generate('Successor B too early', { runId: RUN_ID, memory: MEMORY })).rejects.toThrow(
              /already reserved|already executing|already in use|conflict|in progress/i,
            );
            nextTurn = agent.generate('Successor B waiting on close', { memory: MEMORY });
            expect(await isQuiet(nextTurn)).toBe(true);
            expect(setSpy).not.toHaveBeenCalled();
          } finally {
            setSpy.mockRestore();
          }

          // Unblock A's delayed close: it closes A's marker cleanly, settles A's execution fence
          // and run-id reservation, releases A's thread reservation, and nextTurn completes without
          // A's delayed close clearing its marker.
          closeHeld.release();
          expect((await nextTurn!).text).toBe('answered');
          expect(await signalRun()).toBeNull();
          expect(agent.getActiveThreadRunId(SCOPE)).toBeUndefined();
        } finally {
          processorHeld.release();
          closeHeld.release();
          closeSpy.mockRestore();
        }
      },
      15_000,
    );

    async function expectSignalStored(agent: Agent<any, any, any>) {
      expect(await signalRun()).toBe(RUN_ID);
      const sent = agent.sendSignal({ type: 'user', contents: 'WHILE_IT_IS_PARKED' }, SCOPE);
      await expect(sent.accepted).resolves.toEqual({ action: 'deliver', runId: RUN_ID });
      const rows = await (await memoryStore()).listPendingSignals({ threadId: SCOPE.threadId });
      expect(rows.map(row => row.id)).toEqual([sent.signal.id]);
    }
  });
});
