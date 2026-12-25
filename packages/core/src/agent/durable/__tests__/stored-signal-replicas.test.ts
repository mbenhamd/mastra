/**
 * Signals sent from one replica to a thread whose run another replica holds,
 * when the agents keep pending signals in memory storage. Two Mastra instances
 * stand in for two replicas: each has its own pubsub client, so each has its
 * own thread runtime, while both share the pubsub's events and one lease
 * table, as two processes share Redis. The sending replica runs no workers.
 */
import { EventEmitter } from 'node:events';
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { EventEmitterPubSub } from '../../../events/event-emitter';
import type { Event } from '../../../events/types';
import { Mastra } from '../../../mastra';
import type { MastraMemory } from '../../../memory/memory';
import { MockMemory } from '../../../memory/mock';
import { RequestContext } from '../../../request-context';
import { InMemoryStore } from '../../../storage';
import { InMemoryDB } from '../../../storage/domains/inmemory-db';
import { InMemoryMemory } from '../../../storage/domains/memory/inmemory';
import { createTool } from '../../../tools';
import { Agent } from '../../agent';
import { agentThreadStreamTopic } from '../../thread-stream-topic';
import { createEventedAgent } from '../create-evented-agent';
import { allowWorkerRebuild } from '../test-utils/allow-worker-rebuild';

function gate() {
  let release!: () => void;
  const promise = new Promise<void>(resolve => (release = resolve));
  return { promise, release };
}

/** The in-memory memory storage, read and written by every replica of the test, as a shared database is. */
class SharedMemory extends InMemoryMemory {
  /** Runs before each claim reaches the store. */
  beforeClaim?: (runId: string) => Promise<void>;
  /** Runs before a run is named the thread's signal run, which preparation does right before the run registers. */
  beforeSetSignalRun?: (runId: string) => Promise<void>;

  constructor() {
    super({ db: new InMemoryDB() });
  }

  override get pendingSignalsSharedAcrossProcesses(): boolean {
    return true;
  }

  override async setSignalRun(args: { threadId: string; runId: string }) {
    await this.beforeSetSignalRun?.(args.runId);
    return super.setSignalRun(args);
  }

  override async claimPendingSignals(args: { threadId: string; runId: string; consumedIds: string[] }) {
    await this.beforeClaim?.(args.runId);
    return super.claimPendingSignals(args);
  }
}

/** The shared memory storage, recording the ids of every insert and every cancel of pending signals that reached it. */
class RecordingSharedMemory extends SharedMemory {
  readonly enqueued: string[] = [];
  readonly cancelled: string[] = [];

  override async enqueuePendingSignal(args: Parameters<InMemoryMemory['enqueuePendingSignal']>[0]) {
    this.enqueued.push(args.message.id);
    return super.enqueuePendingSignal(args);
  }

  override async cancelPendingSignals(args: { threadId: string; ids: string[] }) {
    this.cancelled.push(...args.ids);
    return super.cancelPendingSignals(args);
  }
}

/** A replica's pubsub client: its own subscribers, the replicas' shared events and lease table. */
class ReplicaPubSub extends EventEmitterPubSub {
  /** Set to hold this replica's next acquire of `key` until the test releases it. */
  held?: { key: string; requested: ReturnType<typeof gate>; release: ReturnType<typeof gate> };

  constructor(
    events: EventEmitter,
    private leases: EventEmitterPubSub,
  ) {
    super(events);
  }

  override async acquireLease(key: string, owner: string, ttlMs: number) {
    const held = this.held;
    if (held?.key === key) {
      this.held = undefined;
      held.requested.release();
      await held.release.promise;
    }
    return this.leases.acquireLease(key, owner, ttlMs);
  }
  override getLeaseOwner(key: string) {
    return this.leases.getLeaseOwner(key);
  }
  override async releaseLease(key: string, owner: string) {
    await this.leases.releaseLease(key, owner);
    if (this.releaseOf?.key === key) this.releaseOf.released.release();
  }
  override renewLease(key: string, owner: string, ttlMs: number) {
    return this.leases.renewLease(key, owner, ttlMs);
  }
  override async transferLease(key: string, fromOwner: string, toOwner: string, ttlMs: number) {
    const held = this.heldTransfer;
    if (held?.key === key) {
      this.heldTransfer = undefined;
      held.requested.release();
      await held.release.promise;
      const transferred = await this.leases.transferLease(key, fromOwner, toOwner, ttlMs);
      held.answered.release();
      return transferred;
    }
    return this.leases.transferLease(key, fromOwner, toOwner, ttlMs);
  }

  /** Set to hold this replica's next transfer of `key` until the test releases it; `answered` once it returned. */
  heldTransfer?: {
    key: string;
    requested: ReturnType<typeof gate>;
    release: ReturnType<typeof gate>;
    answered: ReturnType<typeof gate>;
  };
  /** Released once this replica released a lease of `key`. */
  releaseOf?: { key: string; released: ReturnType<typeof gate> };
  /** Signals this replica forwarded to a run: the run and the signal id. */
  readonly forwarded: Array<{ runId: string; signalId: string }> = [];
  /** Run ids this replica published a `run-failed` event for. */
  readonly failedRunIds: string[] = [];
  /** Set to hold this replica's announcement that `runId` registered until the test releases it. */
  heldRegistration?: { runId: string; reached: ReturnType<typeof gate>; release: ReturnType<typeof gate> };
  /** Released once this replica unsubscribed from `topic`. */
  unsubscribedFrom?: { topic: string; done: ReturnType<typeof gate> };

  override async publish(topic: string, event: Omit<Event, 'id' | 'createdAt'>, options?: { localOnly?: boolean }) {
    const data = event.data as { type?: string; runId?: string; signal?: { id: string } } | undefined;
    if (data?.type === 'signal-enqueued' && data.runId && data.signal) {
      this.forwarded.push({ runId: data.runId, signalId: data.signal.id });
    }
    if (data?.type === 'run-failed' && data.runId) this.failedRunIds.push(data.runId);
    const held = this.heldRegistration;
    if (data?.type === 'run-registered' && held?.runId === data.runId) {
      this.heldRegistration = undefined;
      held.reached.release();
      await held.release.promise;
    }
    return super.publish(topic, event, options);
  }

  override async unsubscribe(topic: string, cb: Parameters<EventEmitterPubSub['unsubscribe']>[1]) {
    await super.unsubscribe(topic, cb);
    if (this.unsubscribedFrom?.topic === topic) this.unsubscribedFrom.done.release();
  }
}

function textOf(prompt: unknown): string {
  return JSON.stringify(prompt);
}

/** How many times `text` occurs in a model prompt. */
function occurrences(prompt: unknown, text: string): number {
  return textOf(prompt).split(text).length - 1;
}

/** The error chunks of a run's stream, once it ended. */
async function errorsOf(stream: Promise<{ fullStream: AsyncIterable<unknown> }>) {
  const errors: unknown[] = [];
  for await (const chunk of (await stream).fullStream) {
    if ((chunk as { type?: string }).type === 'error') errors.push(chunk);
  }
  return errors;
}

/**
 * The end-of-run check of the replica whose run left `signalId` lost the thread to `winnerRunId` and did nothing with
 * the row: no forward, no follow-up reported as failed, the row neither deleted nor inserted again. Its only inserts
 * are the send's, refused for the closed run, then stored for the thread's next run.
 */
function expectLeftInStore(
  holder: { pubsub: ReplicaPubSub },
  memoryStore: RecordingSharedMemory,
  signalId: string,
  winnerRunId: string,
) {
  expect(holder.pubsub.forwarded.filter(forward => forward.runId === winnerRunId)).toEqual([]);
  expect(holder.pubsub.failedRunIds).toEqual([]);
  expect(memoryStore.cancelled).toEqual([]);
  expect(memoryStore.enqueued.filter(id => id === signalId)).toHaveLength(2);
}

const AGENT_ID = 'replicated-agent';
const BARRIER = 'BARRIER_QUEUED_AFTER_THE_RUN';

/**
 * Replicas of one deployment. `holder` runs the thread's run: its first model
 * call asks for a tool that waits for the test, later calls answer with text.
 */
function replicas(storage: InMemoryStore) {
  const events = new EventEmitter();
  const leases = new EventEmitterPubSub();
  const scope = { resourceId: `resource-${crypto.randomUUID()}`, threadId: `thread-${crypto.randomUUID()}` };
  const leaseKey = [scope.resourceId, scope.threadId].join('\u0000');
  const prompts: unknown[] = [];
  const toolReached = gate();
  const toolGate = gate();
  const barrierReached = gate();
  let heldCall: { call: number; reached: ReturnType<typeof gate>; release: ReturnType<typeof gate> } | undefined;
  /** Holds the model call numbered `call`, counted from 1, until the test releases it. */
  const holdCall = (call: number) => {
    heldCall = { call, reached: gate(), release: gate() };
    return heldCall;
  };
  const model = new MockLanguageModelV2({
    doStream: async ({ prompt }) => {
      prompts.push(prompt);
      const call = prompts.length;
      if (textOf(prompt).includes(BARRIER)) barrierReached.release();
      const held = heldCall?.call === call ? heldCall : undefined;
      if (held) {
        heldCall = undefined;
        held.reached.release();
        await held.release.promise;
      }
      return {
        warnings: [],
        stream: convertArrayToReadableStream(
          call === 1
            ? [
                { type: 'stream-start', warnings: [] },
                { type: 'tool-call', toolCallId: 'call-wait', toolName: 'wait', input: '{}' },
                {
                  type: 'finish',
                  finishReason: 'tool-calls',
                  usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                },
              ]
            : [
                { type: 'stream-start', warnings: [] },
                { type: 'text-start', id: `text-${call}` },
                { type: 'text-delta', id: `text-${call}`, delta: `answer ${call}` },
                { type: 'text-end', id: `text-${call}` },
                { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
              ],
        ),
      };
    },
  });
  const wait = createTool({
    id: 'wait',
    description: 'Waits for the test',
    inputSchema: z.object({}),
    execute: async () => {
      toolReached.release();
      await toolGate.promise;
      return 'waited';
    },
  });

  type Memory = MastraMemory | ((args: { requestContext: RequestContext }) => MastraMemory);
  const replica = ({
    memory,
    evented = true,
    workers = true,
  }: {
    memory: Memory;
    evented?: boolean;
    workers?: boolean;
  }) => {
    const pubsub = new ReplicaPubSub(events, leases);
    const base = new Agent({ id: AGENT_ID, name: AGENT_ID, instructions: 'Test', model, memory, tools: { wait } });
    const agent = evented ? allowWorkerRebuild(createEventedAgent({ agent: base, pubsub })) : base;
    const mastra = new Mastra({
      agents: { [AGENT_ID]: agent },
      storage,
      pubsub,
      logger: false,
      ...(workers ? {} : { workers: false as const }),
    });
    return { agent: mastra.getAgent(AGENT_ID), pubsub };
  };

  /** Starts the holder's run and waits until its tool holds it, past its first model request. */
  const startRun = async (holder: ReturnType<typeof replica>, requestContext?: RequestContext) => {
    const runId = `held-run-${crypto.randomUUID()}`;
    const stream = await holder.agent.stream('Start', {
      runId,
      memory: { thread: scope.threadId, resource: scope.resourceId },
      maxSteps: 4,
      ...(requestContext ? { requestContext } : {}),
    });
    const done = (async () => {
      for await (const chunk of stream.fullStream) {
        if (chunk.type === 'error') throw (chunk as { payload?: { error?: unknown } }).payload?.error;
      }
    })();
    await toolReached.promise;
    return { runId, done };
  };

  /** Resolves once the holder took each of `signalIds` for its run. */
  const admittedBy = async (holder: ReturnType<typeof replica>, signalIds: () => string[]) => {
    const admitted = new Set<string>();
    const all = gate();
    await holder.pubsub.subscribe(agentThreadStreamTopic(scope.resourceId, scope.threadId), event => {
      const data = event.data as { type?: string; signalId?: string } | undefined;
      if (data?.type !== 'user-message-admitted' || !data.signalId) return;
      admitted.add(data.signalId);
      const ids = signalIds();
      if (ids.length && ids.every(id => admitted.has(id))) all.release();
    });
    return all.promise;
  };

  /**
   * `sender` sends a wake to the thread it believes idle, so it reserves the thread for a run of its own, and a
   * second message joins that reservation before it asks for the lease. The lease belongs to the holder's run.
   */
  const sendToLosingReservation = async (sender: ReturnType<typeof replica>, holder: ReturnType<typeof replica>) => {
    sender.pubsub.held = { key: leaseKey, requested: gate(), release: gate() };
    const { requested, release } = sender.pubsub.held;
    let ids: string[] = [];
    const admitted = admittedBy(holder, () => ids);
    const wake = sender.agent.sendSignal(
      { type: 'user-message', contents: 'WAKE_TO_A_LOSING_RESERVATION' },
      { ...scope, ifIdle: { behavior: 'wake' } },
    );
    await requested.promise;
    const joined = sender.agent.sendSignal({ type: 'user-message', contents: 'JOINED_A_LOSING_RESERVATION' }, scope);
    ids = [wake.signal.id, joined.signal.id];
    release.release();
    return { wake, joined, admitted };
  };

  /**
   * Queues a message behind the holder's run and waits for its model call. Queued messages start after every
   * follow-up turn the run left, so once this returns no follow-up turn of the run is still to come.
   */
  const afterFollowUps = async (holder: ReturnType<typeof replica>) => {
    const barrier = holder.agent.queueMessage(BARRIER, scope);
    await barrier.accepted;
    return barrierReached.promise;
  };

  /** The holder's model calls, without the barrier's. */
  const runPrompts = () => prompts.filter(prompt => !textOf(prompt).includes(BARRIER));

  return {
    scope,
    leaseKey,
    prompts,
    toolGate,
    holdCall,
    replica,
    startRun,
    admittedBy,
    sendToLosingReservation,
    afterFollowUps,
    runPrompts,
  };
}

describe('a reservation that loses the thread to a run on another replica', () => {
  it.each([
    ['keeps its signals in the same memory storage', true],
    // The default engine keeps a run's signals in the process that runs it.
    ['keeps its signals in its own process', false],
  ] as const)(
    'delivers a signal that joined the reservation to the model request after the running tool when that run %s',
    async (_case, evented) => {
      const storage = new InMemoryStore();
      const memoryStore = new SharedMemory();
      storage.stores.memory = memoryStore;
      const { scope, toolGate, replica, startRun, sendToLosingReservation, afterFollowUps, runPrompts } =
        replicas(storage);
      const holder = replica({ memory: new MockMemory({ storage }), evented });
      const { runId, done } = await startRun(holder);
      // Never saw the run start, so it believes the thread idle.
      const sender = replica({ memory: new MockMemory({ storage }), workers: false });
      const { wake, joined, admitted } = await sendToLosingReservation(sender, holder);
      await expect(wake.accepted).resolves.toEqual({ action: 'deliver', runId });
      await expect(joined.accepted).resolves.toEqual({ action: 'deliver', runId });
      await admitted;
      const followUpsDone = afterFollowUps(holder);
      toolGate.release();
      await done;
      await followUpsDone;

      // The run's model request after the tool has both, once each, and no turn of their own follows.
      const prompts = runPrompts();
      expect(prompts).toHaveLength(2);
      expect(occurrences(prompts[0], 'A_LOSING_RESERVATION')).toBe(0);
      expect(occurrences(prompts[1], 'WAKE_TO_A_LOSING_RESERVATION')).toBe(1);
      expect(occurrences(prompts[1], 'JOINED_A_LOSING_RESERVATION')).toBe(1);
      const saved = (await memoryStore.listMessages({ threadId: scope.threadId, perPage: false })).messages;
      expect(saved.filter(message => message.id === wake.signal.id)).toHaveLength(1);
      expect(saved.filter(message => message.id === joined.signal.id)).toHaveLength(1);
      expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
      // Nothing is left hidden for any run: a claim by the thread's next signal run returns nothing.
      await memoryStore.setSignalRun({ threadId: scope.threadId, runId: 'next-run' });
      expect(
        await memoryStore.claimPendingSignals({ threadId: scope.threadId, runId: 'next-run', consumedIds: [] }),
      ).toEqual([]);
    },
  );
});

describe('an agent whose memory is a function of the request context', () => {
  it("forwards a signal from a replica without the run's context, which stores it in the run's memory", async () => {
    const { scope, prompts, toolGate, replica, startRun, admittedBy } = replicas(new InMemoryStore());
    const tenantStorage = new InMemoryStore();
    const tenantMemoryStore = new SharedMemory();
    tenantStorage.stores.memory = tenantMemoryStore;
    const defaultStorage = new InMemoryStore();
    const defaultMemoryStore = new SharedMemory();
    defaultStorage.stores.memory = defaultMemoryStore;
    const tenantMemory = new MockMemory({ storage: tenantStorage });
    const defaultMemory = new MockMemory({ storage: defaultStorage });
    const memoryFor = (calls: { count: number }) => {
      return ({ requestContext }: { requestContext: RequestContext }) => {
        calls.count++;
        return requestContext.get('tenant') === 'tenant-a' ? tenantMemory : defaultMemory;
      };
    };
    const holder = replica({ memory: memoryFor({ count: 0 }) });
    const senderCalls = { count: 0 };
    const sender = replica({ memory: memoryFor(senderCalls), workers: false });
    // The sender watches the thread, so it knows a run of the agent holds it.
    const observer = await sender.agent.subscribeToThread(scope);
    const observedRun = observer.stream[Symbol.asyncIterator]().next();
    const { runId, done } = await startRun(holder, new RequestContext([['tenant', 'tenant-a']]));
    await observedRun;

    const callsBeforeSend = senderCalls.count;
    let ids: string[] = [];
    const admitted = admittedBy(holder, () => ids);
    const sent = sender.agent.sendSignal({ type: 'user-message', contents: 'SENT_WITHOUT_THE_CONTEXT' }, scope);
    ids = [sent.signal.id];
    const answer = await sent.accepted.catch((error: unknown) => error);
    expect(senderCalls.count).toBe(callsBeforeSend);
    expect(answer).toEqual({ action: 'deliver', runId });
    await admitted;
    toolGate.release();
    await done;
    observer.unsubscribe();

    expect(occurrences(prompts[1], 'SENT_WITHOUT_THE_CONTEXT')).toBe(1);
    const saved = (await tenantMemoryStore.listMessages({ threadId: scope.threadId, perPage: false })).messages;
    expect(saved.filter(message => message.id === sent.signal.id)).toHaveLength(1);
    expect(await tenantMemoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
    expect(await defaultMemoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
    expect(
      (await defaultMemoryStore.listMessages({ threadId: scope.threadId, perPage: false })).messages.filter(
        message => message.id === sent.signal.id,
      ),
    ).toEqual([]);
  });
});

describe('a cancel from a replica that does not hold the run', () => {
  it('lists the cancelled id when the memory is a fixed instance, and the run never receives the signal', async () => {
    const storage = new InMemoryStore();
    const memoryStore = new SharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, prompts, toolGate, replica, startRun } = replicas(storage);
    const holder = replica({ memory: new MockMemory({ storage }) });
    const canceller = replica({ memory: new MockMemory({ storage }), workers: false });
    // The canceller watches the thread, so it knows the run keeps its signals in the shared store.
    const observer = await canceller.agent.subscribeToThread(scope);
    const observedRun = observer.stream[Symbol.asyncIterator]().next();
    const { runId, done } = await startRun(holder);
    await observedRun;
    const sent = holder.agent.sendSignal({ type: 'user-message', contents: 'CANCELLED_FROM_ANOTHER_REPLICA' }, scope);
    await expect(sent.accepted).resolves.toEqual({ action: 'deliver', runId });

    await expect(canceller.agent.cancelQueuedMessages({ ...scope, signalIds: [sent.signal.id] })).resolves.toEqual({
      cancelledSignalIds: [sent.signal.id],
    });
    expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
    toolGate.release();
    await done;
    observer.unsubscribe();

    expect(prompts).toHaveLength(2);
    expect(prompts.some(prompt => occurrences(prompt, 'CANCELLED_FROM_ANOTHER_REPLICA') > 0)).toBe(false);
    const saved = (await memoryStore.listMessages({ threadId: scope.threadId, perPage: false })).messages;
    expect(saved.some(message => message.id === sent.signal.id)).toBe(false);
  });

  it('leaves the row to the replica holding the run when the memory is a function of the request context', async () => {
    const { scope, prompts, toolGate, replica, startRun, admittedBy } = replicas(new InMemoryStore());
    const tenantStorage = new InMemoryStore();
    const tenantMemoryStore = new SharedMemory();
    tenantStorage.stores.memory = tenantMemoryStore;
    const tenantMemory = new MockMemory({ storage: tenantStorage });
    const holder = replica({ memory: () => tenantMemory });
    const cancellerCalls = { count: 0 };
    const canceller = replica({
      memory: () => {
        cancellerCalls.count++;
        return tenantMemory;
      },
      workers: false,
    });
    const { runId, done } = await startRun(holder, new RequestContext([['tenant', 'tenant-a']]));
    const sent = holder.agent.sendSignal({ type: 'user-message', contents: 'CANCELLED_WITHOUT_THE_CONTEXT' }, scope);
    await expect(sent.accepted).resolves.toEqual({ action: 'deliver', runId });

    const callsBeforeCancel = cancellerCalls.count;
    // Nothing this replica holds or can resolve has the signal.
    await expect(canceller.agent.cancelQueuedMessages({ ...scope, signalIds: [sent.signal.id] })).resolves.toEqual({
      cancelledSignalIds: [],
    });
    expect(cancellerCalls.count).toBe(callsBeforeCancel);
    // The holder handles the thread's events in order: once it admitted a signal sent after the cancel, the
    // cancel reached its store before that signal's insert.
    let ids: string[] = [];
    const admitted = admittedBy(holder, () => ids);
    const after = canceller.agent.sendSignal({ type: 'user-message', contents: 'SENT_AFTER_THE_CANCEL' }, scope);
    ids = [after.signal.id];
    await expect(after.accepted).resolves.toEqual({ action: 'deliver', runId });
    await admitted;
    expect(cancellerCalls.count).toBe(callsBeforeCancel);
    expect((await tenantMemoryStore.listPendingSignals({ threadId: scope.threadId })).map(row => row.id)).toEqual([
      after.signal.id,
    ]);
    toolGate.release();
    await done;

    expect(prompts.some(prompt => occurrences(prompt, 'CANCELLED_WITHOUT_THE_CONTEXT') > 0)).toBe(false);
    expect(occurrences(prompts[1], 'SENT_AFTER_THE_CANCEL')).toBe(1);
    const saved = (await tenantMemoryStore.listMessages({ threadId: scope.threadId, perPage: false })).messages;
    expect(saved.some(message => message.id === sent.signal.id)).toBe(false);
  });
});

describe('a signal a replica that does not hold the run stores itself', () => {
  it('is stored once and reaches the run once: the replica holding the run does not store it again', async () => {
    const storage = new InMemoryStore();
    const memoryStore = new RecordingSharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, prompts, toolGate, replica, startRun, admittedBy } = replicas(storage);
    const holder = replica({ memory: new MockMemory({ storage }) });
    const sender = replica({ memory: new MockMemory({ storage }), workers: false });
    // The sender watches the thread, so it knows the run keeps its signals in the shared store.
    const observer = await sender.agent.subscribeToThread(scope);
    const observedRun = observer.stream[Symbol.asyncIterator]().next();
    const { runId, done } = await startRun(holder);
    await observedRun;

    let ids: string[] = [];
    const admitted = admittedBy(holder, () => ids);
    const sent = sender.agent.sendSignal({ type: 'user-message', contents: 'STORED_BY_THE_SENDER' }, scope);
    ids = [sent.signal.id];
    await expect(sent.accepted).resolves.toEqual({ action: 'deliver', runId });
    // The sender's own insert committed before it answered.
    expect(memoryStore.enqueued.filter(id => id === sent.signal.id)).toHaveLength(1);
    // The holder admits the signal after handling the sender's event, and stores nothing for it.
    await admitted;
    expect(memoryStore.enqueued.filter(id => id === sent.signal.id)).toHaveLength(1);
    toolGate.release();
    await done;
    observer.unsubscribe();

    expect(occurrences(prompts[1], 'STORED_BY_THE_SENDER')).toBe(1);
    const saved = (await memoryStore.listMessages({ threadId: scope.threadId, perPage: false })).messages;
    expect(saved.filter(message => message.id === sent.signal.id)).toHaveLength(1);
    expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
  });
});

describe('the end of a run whose thread a run of another replica took', () => {
  it('leaves a signal it left pending for that run when the memory is a function of the request context, and the run receives it once', async () => {
    const storage = new InMemoryStore();
    const memoryStore = new RecordingSharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, leaseKey, prompts, toolGate, replica, startRun } = replicas(storage);
    const memory = new MockMemory({ storage });
    const holder = replica({ memory: () => memory });
    // Runs no workers: the replicas share one emitter without competing consumers, and the in-memory workflows store
    // has no step guards, so two replicas running workers would both execute each step.
    const winner = replica({ memory: () => memory, workers: false });
    // The holder watches the thread, so it learns that the winning run keeps its signals in storage.
    const observer = await holder.agent.subscribeToThread(scope);
    const observed = observer.stream[Symbol.asyncIterator]();
    const { runId, done } = await startRun(holder);
    // The executing process closed the run before this send was stored, so it is left for the thread's next run.
    await memoryStore.closeSignalRun({ threadId: scope.threadId, runId, consumedIds: [] });
    const left = holder.agent.sendSignal({ type: 'user-message', contents: 'LEFT_FOR_THE_WINNER' }, scope);
    await expect(left.accepted).resolves.toEqual({ action: 'deliver', runId });

    // The run's end-of-run check waits to take the lease over until the other replica's run holds the thread.
    const transfer = { key: leaseKey, requested: gate(), release: gate(), answered: gate() };
    const release = { key: leaseKey, released: gate() };
    holder.pubsub.heldTransfer = transfer;
    holder.pubsub.releaseOf = release;
    toolGate.release();
    await done;
    await transfer.requested.promise;
    await release.released.promise;
    // The winning run's claims wait until the holder's check ended: the holder then drops its subscription to the
    // thread, which only the check still used once the test's observer is gone.
    const topic = agentThreadStreamTopic(scope.resourceId, scope.threadId);
    const checkEnded = { topic, done: gate() };
    const winnerRunId = `winner-run-${crypto.randomUUID()}`;
    memoryStore.beforeClaim = async claiming => {
      if (claiming === winnerRunId) await checkEnded.done.promise;
    };
    const winning = winner.agent.stream('Second', {
      runId: winnerRunId,
      memory: { thread: scope.threadId, resource: scope.resourceId },
      maxSteps: 4,
    });
    // The holder saw the winning run register.
    for (let chunk = await observed.next(); !chunk.done; chunk = await observed.next()) {
      if ((chunk.value as { runId?: string }).runId === winnerRunId) break;
    }
    const observerGone = { topic, done: gate() };
    holder.pubsub.unsubscribedFrom = observerGone;
    observer.unsubscribe();
    await observerGone.done.promise;
    holder.pubsub.unsubscribedFrom = checkEnded;
    transfer.release.release();
    expect(await errorsOf(winning)).toEqual([]);

    expectLeftInStore(holder, memoryStore, left.signal.id, winnerRunId);
    expect(prompts).toHaveLength(3);
    expect(occurrences(prompts[1], 'LEFT_FOR_THE_WINNER')).toBe(0);
    expect(occurrences(prompts[2], 'LEFT_FOR_THE_WINNER')).toBe(1);
    expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
  });

  it('leaves a signal it left pending for that run when the memory is a fixed instance on the same store, and the run receives it once', async () => {
    const storage = new InMemoryStore();
    const memoryStore = new RecordingSharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, leaseKey, prompts, toolGate, replica, startRun } = replicas(storage);
    const memory = new MockMemory({ storage });
    const holder = replica({ memory });
    // Runs no workers: the replicas share one emitter without competing consumers, and the in-memory workflows store
    // has no step guards, so two replicas running workers would both execute each step.
    const winner = replica({ memory, workers: false });
    // The holder watches the thread, so it learns that the winning run keeps its signals in storage.
    const observer = await holder.agent.subscribeToThread(scope);
    const observed = observer.stream[Symbol.asyncIterator]();
    const { runId, done } = await startRun(holder);
    // The executing process closed the run before this send was stored, so it is left for the thread's next run.
    await memoryStore.closeSignalRun({ threadId: scope.threadId, runId, consumedIds: [] });
    const left = holder.agent.sendSignal({ type: 'user-message', contents: 'LEFT_FOR_THE_WINNER' }, scope);
    await expect(left.accepted).resolves.toEqual({ action: 'deliver', runId });

    // The run's end-of-run check waits to take the lease over until the other replica's run holds the thread.
    const transfer = { key: leaseKey, requested: gate(), release: gate(), answered: gate() };
    const release = { key: leaseKey, released: gate() };
    holder.pubsub.heldTransfer = transfer;
    holder.pubsub.releaseOf = release;
    toolGate.release();
    await done;
    await transfer.requested.promise;
    await release.released.promise;
    // The winning run's claims wait until the holder's check ended: the holder then drops its subscription to the
    // thread, which only the check still used once the test's observer is gone.
    const topic = agentThreadStreamTopic(scope.resourceId, scope.threadId);
    const checkEnded = { topic, done: gate() };
    const winnerRunId = `winner-run-${crypto.randomUUID()}`;
    memoryStore.beforeClaim = async claiming => {
      if (claiming === winnerRunId) await checkEnded.done.promise;
    };
    const winning = winner.agent.stream('Second', {
      runId: winnerRunId,
      memory: { thread: scope.threadId, resource: scope.resourceId },
      maxSteps: 4,
    });
    // The holder saw the winning run register.
    for (let chunk = await observed.next(); !chunk.done; chunk = await observed.next()) {
      if ((chunk.value as { runId?: string }).runId === winnerRunId) break;
    }
    const observerGone = { topic, done: gate() };
    holder.pubsub.unsubscribedFrom = observerGone;
    observer.unsubscribe();
    await observerGone.done.promise;
    holder.pubsub.unsubscribedFrom = checkEnded;
    transfer.release.release();
    expect(await errorsOf(winning)).toEqual([]);

    expectLeftInStore(holder, memoryStore, left.signal.id, winnerRunId);
    expect(prompts).toHaveLength(3);
    expect(occurrences(prompts[1], 'LEFT_FOR_THE_WINNER')).toBe(0);
    expect(occurrences(prompts[2], 'LEFT_FOR_THE_WINNER')).toBe(1);
    expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
  });

  it('leaves a signal it left pending for a run it has not seen announce itself, on the same store, and the run receives it once', async () => {
    const storage = new InMemoryStore();
    const memoryStore = new RecordingSharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, leaseKey, prompts, toolGate, replica, startRun } = replicas(storage);
    const memory = new MockMemory({ storage });
    const holder = replica({ memory });
    // Runs no workers: the replicas share one emitter without competing consumers, and the in-memory workflows store
    // has no step guards, so two replicas running workers would both execute each step.
    const winner = replica({ memory, workers: false });
    const { runId, done } = await startRun(holder);
    // The executing process closed the run before this send was stored, so it is left for the thread's next run.
    await memoryStore.closeSignalRun({ threadId: scope.threadId, runId, consumedIds: [] });
    const left = holder.agent.sendSignal({ type: 'user-message', contents: 'LEFT_FOR_THE_WINNER' }, scope);
    await expect(left.accepted).resolves.toEqual({ action: 'deliver', runId });

    // The run's end-of-run check waits to take the lease over until the other replica's run holds the thread.
    const transfer = { key: leaseKey, requested: gate(), release: gate(), answered: gate() };
    const release = { key: leaseKey, released: gate() };
    holder.pubsub.heldTransfer = transfer;
    holder.pubsub.releaseOf = release;
    toolGate.release();
    await done;
    await transfer.requested.promise;
    await release.released.promise;

    const winnerRunId = `winner-run-${crypto.randomUUID()}`;
    // The winning run claims only after the holder's check lost the lease to it.
    memoryStore.beforeClaim = async claiming => {
      if (claiming === winnerRunId) await transfer.answered.promise;
    };
    // The winning run holds the lease and the thread's marker, and its announcement waits, so the holder's check
    // decides without knowing that the run keeps its signals in this store.
    const registration = { runId: winnerRunId, reached: gate(), release: gate() };
    winner.pubsub.heldRegistration = registration;
    const winning = winner.agent.stream('Second', {
      runId: winnerRunId,
      memory: { thread: scope.threadId, resource: scope.resourceId },
      maxSteps: 4,
    });
    await registration.reached.promise;
    transfer.release.release();
    await transfer.answered.promise;
    registration.release.release();
    expect(await errorsOf(winning)).toEqual([]);

    expectLeftInStore(holder, memoryStore, left.signal.id, winnerRunId);
    expect(prompts).toHaveLength(3);
    expect(occurrences(prompts[1], 'LEFT_FOR_THE_WINNER')).toBe(0);
    expect(occurrences(prompts[2], 'LEFT_FOR_THE_WINNER')).toBe(1);
    expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
  });

  it("leaves a signal it left pending when the winning run keeps its signals in its own process, for the thread's next run that reads the store", async () => {
    const storage = new InMemoryStore();
    const memoryStore = new RecordingSharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, leaseKey, prompts, toolGate, replica, startRun, holdCall } = replicas(storage);
    const memory = new MockMemory({ storage });
    const holder = replica({ memory });
    // The default engine keeps a run's signals in the process that runs it, and never reads them from storage.
    const winner = replica({ memory, evented: false, workers: false });
    const { runId, done } = await startRun(holder);
    // The executing process closed the run before this send was stored, so it is left for the thread's next run.
    await memoryStore.closeSignalRun({ threadId: scope.threadId, runId, consumedIds: [] });
    const left = holder.agent.sendSignal({ type: 'user-message', contents: 'LEFT_FOR_THE_WINNER' }, scope);
    await expect(left.accepted).resolves.toEqual({ action: 'deliver', runId });

    // The run's end-of-run check waits to take the lease over until the other replica's run holds the thread.
    const transfer = { key: leaseKey, requested: gate(), release: gate(), answered: gate() };
    const release = { key: leaseKey, released: gate() };
    holder.pubsub.heldTransfer = transfer;
    holder.pubsub.releaseOf = release;
    toolGate.release();
    await done;
    await transfer.requested.promise;
    await release.released.promise;

    // The winning run holds the thread in its model call until the holder's check lost the lease to it.
    const winnerCall = holdCall(3);
    const winnerRunId = `winner-run-${crypto.randomUUID()}`;
    const winning = winner.agent.stream('Second', {
      runId: winnerRunId,
      memory: { thread: scope.threadId, resource: scope.resourceId },
      maxSteps: 4,
    });
    await winnerCall.reached.promise;
    transfer.release.release();
    await transfer.answered.promise;
    winnerCall.release.release();
    expect(await errorsOf(winning)).toEqual([]);

    expect((await memoryStore.listPendingSignals({ threadId: scope.threadId })).map(row => row.id)).toEqual([
      left.signal.id,
    ]);
    const next = await holder.agent.stream('Third', {
      runId: `next-run-${crypto.randomUUID()}`,
      memory: { thread: scope.threadId, resource: scope.resourceId },
      maxSteps: 4,
    });
    expect(await errorsOf(Promise.resolve(next))).toEqual([]);

    expectLeftInStore(holder, memoryStore, left.signal.id, winnerRunId);
    expect(prompts).toHaveLength(4);
    expect(prompts.slice(0, 3).some(prompt => occurrences(prompt, 'LEFT_FOR_THE_WINNER') > 0)).toBe(false);
    expect(occurrences(prompts[3], 'LEFT_FOR_THE_WINNER')).toBe(1);
    expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
  });
});

describe('two messages queued behind one run through different replicas', () => {
  // Each replica keeps the message queued through it in its own process. When the run ends, the replica that takes
  // the thread starts the next turn with its own message, and the other replica forwards its message to that turn
  // while the turn is only reserved, so it joins the turn's first model request. (COR-1723)
  it.each([
    ['first', 'holder'],
    ['second', 'peer'],
  ] as const)(
    'reach the model and the thread in the order they were sent when the replica of the %s message starts the next turn',
    async (_message, starter) => {
      const storage = new InMemoryStore();
      const memoryStore = new SharedMemory();
      storage.stores.memory = memoryStore;
      const { scope, leaseKey, prompts, toolGate, replica, startRun, admittedBy } = replicas(storage);
      const memory = new MockMemory({ storage });
      const holder = replica({ memory: () => memory });
      // Runs no workers: the replicas share one emitter without competing consumers, and the in-memory workflows store
      // has no step guards, so two replicas running workers would both execute each step.
      const peer = replica({ memory: () => memory, workers: false });
      // The peer watches the thread, as a session open on it does, so it knows a run holds the thread.
      const observer = await peer.agent.subscribeToThread(scope);
      const observed = observer.stream[Symbol.asyncIterator]();
      const observedRun = observed.next();
      const { done } = await startRun(holder);
      await observedRun;

      const first = holder.agent.queueMessage('QUEUED_FIRST_THROUGH_THE_HOLDER', scope);
      const firstAccepted = await first.accepted;
      // Send order is read from the time each message was accepted, and two accepted in one millisecond keep the
      // order they arrive in.
      await vi.waitFor(() => expect(Date.now()).toBeGreaterThan(first.signal.acceptedAt!.getTime()));
      const second = peer.agent.queueMessage('QUEUED_SECOND_THROUGH_THE_PEER', scope);
      const secondAccepted = await second.accepted;
      expect(firstAccepted).toMatchObject({ action: 'deliver' });
      expect(secondAccepted).toMatchObject({ action: 'deliver' });

      const [winner, loser] = starter === 'holder' ? [holder, peer] : [peer, holder];
      const losing = starter === 'holder' ? second : first;
      const nextRunId = (starter === 'holder' ? firstAccepted : secondAccepted).runId!;
      // The losing replica asks for the thread only after the winning turn holds it. The winning turn waits before
      // it is named the thread's signal run, so it is still only reserved when the forwarded message arrives.
      const transfer = { key: leaseKey, requested: gate(), release: gate(), answered: gate() };
      loser.pubsub.heldTransfer = transfer;
      const reserved = gate();
      const named = gate();
      memoryStore.beforeSetSignalRun = async runId => {
        if (runId !== nextRunId) return;
        memoryStore.beforeSetSignalRun = undefined;
        reserved.release();
        await named.promise;
      };
      const forwarded = admittedBy(winner, () => [losing.signal.id]);
      toolGate.release();
      await done;
      await transfer.requested.promise;
      await reserved.promise;
      transfer.release.release();
      await forwarded;
      named.release();
      for (let chunk = await observed.next(); !chunk.done; chunk = await observed.next()) {
        const value = chunk.value as { type?: string; runId?: string };
        if (value.type === 'finish' && value.runId === nextRunId) break;
      }
      observer.unsubscribe();

      // One turn answers both, and it reads them in the order they were sent.
      expect(prompts).toHaveLength(3);
      const turn = textOf(prompts[2]);
      expect(occurrences(prompts[2], 'QUEUED_FIRST_THROUGH_THE_HOLDER')).toBe(1);
      expect(occurrences(prompts[2], 'QUEUED_SECOND_THROUGH_THE_PEER')).toBe(1);
      expect(turn.indexOf('QUEUED_FIRST_THROUGH_THE_HOLDER')).toBeLessThan(
        turn.indexOf('QUEUED_SECOND_THROUGH_THE_PEER'),
      );
      const saved = (
        await memoryStore.listMessages({
          threadId: scope.threadId,
          perPage: false,
          orderBy: { field: 'createdAt', direction: 'ASC' },
        })
      ).messages.map(message => message.id);
      expect(saved.filter(id => id === first.signal.id || id === second.signal.id)).toEqual([
        first.signal.id,
        second.signal.id,
      ]);
      expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
    },
  );

  it('drops a cross-process expireWithRun signal if its target run closes before admission and never stores it unscoped', async () => {
    const storage = new InMemoryStore();
    const memoryStore = new RecordingSharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, prompts, toolGate, replica, startRun } = replicas(storage);
    const memory = new MockMemory({ storage });
    const holder = replica({ memory: () => memory });
    const sender = replica({ memory: () => memory, workers: false });

    // Start holder's run AFTER sender starts observing? No: sender never saw run-registered,
    // so sender has no remote runtimeBindingId. Sending a signal while holder holds the thread lease
    // (with ifIdle: 'wake' to discover the remote lease holder) routes through #forwardSignal(expireWithRun=true).
    const { runId, done } = await startRun(holder);
    // Ensure sender sees the thread as active via the shared lease (discovering holder's runId without runtimeBindingId).
    const origPublish = sender.pubsub.publish.bind(sender.pubsub);
    const forwardHeld = gate();
    const forwardReached = gate();
    vi.spyOn(sender.pubsub, 'publish').mockImplementation(async (topic, event, options) => {
      const data = event.data as { type?: string; expireWithRun?: boolean } | undefined;
      if (data?.type === 'signal-enqueued' && data.expireWithRun) {
        forwardReached.release();
        await forwardHeld.promise;
      }
      return origPublish(topic, event, options);
    });

    // Send a run-scoped signal via a losing-reservation wake? No: wake itself doesn't carry expireWithRun on remote forward;
    // instead, have sender observe the active run WITHOUT runtimeBindingId (by subscribing after run-registered, or sending after remote lease discovery).
    // Even cleaner: first deliver a benign probe or subscribe via thread stream where remoteStreamIdentityByThread has no binding,
    // or test BOTH: (a) losing-reservation pre-run signal with expireWithRun: true refuses with thread-blocked, and
    // (b) forwarding expireWithRun: true without remote runtimeBindingId routes over signal-enqueued and drops on run-closed.
    const observer = await sender.agent.subscribeToThread(scope);
    try {
      // Simulate sender knowing the active remote runId without knowing its runtimeBindingId (e.g. cold replica reading only lease).
      const runtime = (await import('../../thread-stream-runtime')).agentThreadStreamRuntime as any;
      const state = runtime.getThreadState(scope, sender.pubsub);
      void state;

      // Also exercise the losing-reservation pre-run expireWithRun path:
      sender.pubsub.held = {
        key: `${scope.resourceId}\u0000${scope.threadId}`,
        requested: gate(),
        release: gate(),
      };
      const held = sender.pubsub.held;
      const wake = sender.agent.sendSignal(
        { type: 'user-message', contents: 'WAKE_PROBE' },
        { ...scope, ifIdle: { behavior: 'wake' } },
      );
      await held.requested.promise;
      const scopedJoin = sender.agent.sendSignal(
        { type: 'user-message', contents: 'SCOPED_LOST_RESERVATION' },
        { ...scope, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
      );
      held.release.release();
      await expect(wake.accepted).resolves.toEqual({ action: 'deliver', runId });
      // A run-scoped signal that joined a losing reservation must refuse with thread-blocked, NOT forward to holder's run.
      await expect(scopedJoin.accepted).resolves.toMatchObject({ action: 'blocked', reason: 'thread-blocked' });
      expect(memoryStore.enqueued).not.toContain(scopedJoin.signal.id);

      // Now sender knows `runId` is active remotely, without `remoteStreamIdentityByThread` having `runtimeBindingId`
      // (sender subscribed AFTER `run-registered` already fired). Sending `expireWithRun: true` must forward via
      // `signal-enqueued` with `expireWithRun: true`, never writing an unscoped row into storage.
      const forwarded = sender.agent.sendSignal(
        { type: 'user', contents: 'EXPIRE_WITH_REMOTE_RUN' },
        { ...scope, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
      );
      await forwardReached.promise;
      expect(memoryStore.enqueued).not.toContain(forwarded.signal.id);

      // Close the target run before the forwarded event reaches the holder.
      toolGate.release();
      await done;
      forwardHeld.release();
      await forwarded.accepted;
      await new Promise(resolve => setTimeout(resolve, 60));

      // Neither run-scoped signal may remain pending or trigger a follow-up turn.
      expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
      expect(prompts.some(p => occurrences(p, 'SCOPED_LOST_RESERVATION') > 0)).toBe(false);
      expect(prompts.some(p => occurrences(p, 'EXPIRE_WITH_REMOTE_RUN') > 0)).toBe(false);
    } finally {
      observer.unsubscribe();
    }
  });

  it('propagates expireWithRun across cold idle-wake lease-loss forwarding and drops if the winner ends before draining', async () => {
    const storage = new InMemoryStore();
    const memoryStore = new RecordingSharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, prompts, toolGate, replica, startRun } = replicas(storage);
    const memory = new MockMemory({ storage });
    const holder = replica({ memory: () => memory });
    // Cold sender: never subscribed to the thread, has dynamic memory so it takes the event-only path.
    const coldSender = replica({ memory: () => memory, workers: false });
    // Cross-process mode so holder acquires an execution-unique lease token (generation/attempt).
    Object.defineProperty(holder.pubsub, 'deliversAcrossProcesses', { value: true });
    Object.defineProperty(coldSender.pubsub, 'deliversAcrossProcesses', { value: true });

    const { runId, done } = await startRun(holder);
    const forwardReached = gate();
    const forwardHeld = gate();
    const forwardedEvents: Array<Record<string, unknown>> = [];
    const origPublish = coldSender.pubsub.publish.bind(coldSender.pubsub);
    vi.spyOn(coldSender.pubsub, 'publish').mockImplementation(async (topic, event, options) => {
      const data = event.data as Record<string, unknown> | undefined;
      if (data?.type === 'signal-enqueued') {
        forwardedEvents.push(data);
        forwardReached.release();
        await forwardHeld.promise;
      }
      return origPublish(topic, event, options);
    });

    const sent = coldSender.agent.sendSignal(
      { type: 'user', contents: 'COLD_WAKE_SCOPED' },
      { ...scope, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'wake' } },
    );
    await forwardReached.promise;
    expect(forwardedEvents).toHaveLength(1);
    expect(forwardedEvents[0]?.expireWithRun).toBe(true);
    expect(forwardedEvents[0]?.targetLeaseOwner).toBeTruthy();

    // Finish the winning run BEFORE the forwarded scoped signal arrives.
    toolGate.release();
    await done;
    forwardHeld.release();
    await expect(sent.accepted).resolves.toEqual({ action: 'deliver', runId });
    await new Promise(resolve => setTimeout(resolve, 60));

    expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
    expect(prompts.some(p => occurrences(p, 'COLD_WAKE_SCOPED') > 0)).toBe(false);
  });

  it('rejects a delayed scoped signal-enqueued event after public runId reuse across both stored and in-memory paths', async () => {
    // 1. Dynamic-memory stored path: Execution A -> Execution B reusing the exact same public runId.
    const storage = new InMemoryStore();
    const memoryStore = new RecordingSharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, prompts, toolGate, replica, holdCall } = replicas(storage);
    const memory = new MockMemory({ storage });
    const holder = replica({ memory: () => memory });
    const peer = replica({ memory: () => memory, workers: false });
    const sharedRunId = `reused-scoped-${crypto.randomUUID()}`;

    const observer = await peer.agent.subscribeToThread(scope);
    const observed = observer.stream[Symbol.asyncIterator]();
    const origPublish = peer.pubsub.publish.bind(peer.pubsub);
    const forwardReached = gate();
    const forwardHeld = gate();
    const publishedScoped: Array<Record<string, unknown>> = [];
    vi.spyOn(peer.pubsub, 'publish').mockImplementation(async (topic, event, options) => {
      const data = event.data as Record<string, unknown> | undefined;
      if (data?.type === 'signal-enqueued' && data.expireWithRun) {
        publishedScoped.push(data);
        forwardReached.release();
        await forwardHeld.promise;
      }
      return origPublish(topic, event, options);
    });

    try {
      // Execution A starts with sharedRunId and parks inside its tool call.
      const runA = await holder.agent.stream('Exec A', {
        runId: sharedRunId,
        memory: { thread: scope.threadId, resource: scope.resourceId },
        maxSteps: 4,
      });
      for (let chunk = await observed.next(); !chunk.done; chunk = await observed.next()) {
        if ((chunk.value as { runId?: string }).runId === sharedRunId) break;
      }

      // Peer forwards an expireWithRun signal intended ONLY for Execution A; hold it on the wire.
      const forA = peer.agent.sendSignal(
        { type: 'user', contents: 'ONLY_FOR_EXEC_A' },
        { ...scope, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
      );
      await forwardReached.promise;
      expect(publishedScoped[0]?.targetStreamId).toBeTruthy();

      // Finish Execution A completely and release its registry + workflow rows so Execution B can reuse sharedRunId.
      toolGate.release();
      for await (const _chunk of runA.fullStream) {
        // drain A
      }
      (runA as { cleanup?: () => void }).cleanup?.();
      const workflows = (await storage.getStore('workflows'))!;
      await vi.waitFor(
        async () => expect((await workflows.getRunOwnership({ runId: sharedRunId }))?.live).toBeFalsy(),
        {
          timeout: 5_000,
        },
      );
      for (const workflowName of ['durable-agentic-loop', 'durable-agentic-execution']) {
        const { runs } = await workflows.listWorkflowRuns({ workflowName });
        for (const row of runs) await workflows.deleteWorkflowRunById({ workflowName, runId: row.runId });
      }

      // Start Execution B under the EXACT same public sharedRunId and hold its model call.
      const callB = holdCall(3);
      const runB = holder.agent.stream('Exec B', {
        runId: sharedRunId,
        memory: { thread: scope.threadId, resource: scope.resourceId },
        maxSteps: 4,
      });
      await callB.reached.promise;

      // Release A's delayed scoped event while B is live under the same public runId.
      forwardHeld.release();
      await forA.accepted;
      await new Promise(resolve => setTimeout(resolve, 60));

      // Receiver MUST NOT stamp A's signal with B's binding or enqueue it for B.
      expect(memoryStore.enqueued).not.toContain(forA.signal.id);
      callB.release.release();
      expect(await errorsOf(runB)).toEqual([]);
      expect(prompts.some(p => occurrences(p, 'ONLY_FOR_EXEC_A') > 0)).toBe(false);
      expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
    } finally {
      forwardHeld.release();
      observer.unsubscribe();
    }
  });

  it('does not let a delayed local end-of-run expiry cancel a remote successor scoped signal and clears sender bookkeeping on remote terminal', async () => {
    const storage = new InMemoryStore();
    const memoryStore = new RecordingSharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, leaseKey, prompts, toolGate, replica, startRun, holdCall } = replicas(storage);
    const memory = new MockMemory({ storage });
    const hostA = replica({ memory });
    const hostB = replica({ memory, workers: false });
    // Enable cross-process produced mode on hostA/hostB so hostA releases the lease before its
    // claim-release wait (#waitForRunClaimRelease) triggers #drainStoredLeftovers/#expireStoredSignals.
    Object.defineProperty(hostA.pubsub, 'deliversAcrossProcesses', { value: true });
    Object.defineProperty(hostB.pubsub, 'deliversAcrossProcesses', { value: true });

    const observer = await hostA.agent.subscribeToThread(scope);
    const observed = observer.stream[Symbol.asyncIterator]();

    try {
      // Run A starts on hostA. Hold hostA's end-of-run claim-release check AFTER runA releases
      // the thread lease and BEFORE #drainStoredLeftovers enters runWrite/#expireStoredSignals.
      const { runId: runAId, done: doneA } = await startRun(hostA);
      const workflows = (await storage.getStore('workflows'))!;
      const origGetOwnership = workflows.getRunOwnership.bind(workflows);
      const expiryCheckReached = gate();
      const expiryCheckHeld = gate();
      let holdRunAOwnership = false;
      const releaseA = { key: leaseKey, released: gate() };
      const origRelease = hostA.pubsub.releaseLease.bind(hostA.pubsub);
      vi.spyOn(hostA.pubsub, 'releaseLease').mockImplementation(async (k, owner) => {
        if (k === leaseKey) holdRunAOwnership = true;
        return origRelease(k, owner);
      });
      hostA.pubsub.releaseOf = releaseA;
      vi.spyOn(workflows, 'getRunOwnership').mockImplementation(async args => {
        if (holdRunAOwnership && args.runId === runAId) {
          holdRunAOwnership = false;
          expiryCheckReached.release();
          await expiryCheckHeld.promise;
        }
        return origGetOwnership(args);
      });

      // Let runA finish and release the lease while its end-of-run check is held before #expireStoredSignals.
      toolGate.release();
      await doneA;
      await releaseA.released.promise;
      await expiryCheckReached.promise;

      // Start remote successor runB on hostB while hostA's delayed end-of-run check hasn't run #expireStoredSignals yet!
      const callB = holdCall(3);
      const runBId = `remote-successor-${crypto.randomUUID()}`;
      const runB = hostB.agent.stream('Remote B', {
        runId: runBId,
        memory: { thread: scope.threadId, resource: scope.resourceId },
        maxSteps: 4,
      });
      await callB.reached.promise;
      // Wait for hostA's observer to see runB register (populating remoteStreamIdentityByThread with runB's binding).
      for (let chunk = await observed.next(); !chunk.done; chunk = await observed.next()) {
        if ((chunk.value as { runId?: string }).runId === runBId) break;
      }

      // hostA directly stores a run-scoped signal sigB for remote runB (fixed shared memory!).
      const sigB = hostA.agent.sendSignal(
        { type: 'user', contents: 'SCOPED_FOR_REMOTE_B' },
        { ...scope, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
      );
      await expect(sigB.accepted).resolves.toEqual({ action: 'deliver', runId: runBId });
      expect(memoryStore.enqueued).toContain(sigB.signal.id);

      // Now release hostA's delayed end-of-run check from runA so #expireStoredSignals executes.
      expiryCheckHeld.release();
      await new Promise(resolve => setTimeout(resolve, 60));

      // hostA's delayed expiry for runA MUST NOT cancel sigB!
      expect(memoryStore.cancelled).not.toContain(sigB.signal.id);

      // Let runB finish and assert it received sigB once.
      callB.release.release();
      expect(await errorsOf(runB)).toEqual([]);
      expect(prompts.some(p => occurrences(p, 'SCOPED_FOR_REMOTE_B') === 1)).toBe(true);
      expect(await memoryStore.listPendingSignals({ threadId: scope.threadId })).toEqual([]);
    } finally {
      observer.unsubscribe();
    }
  });

  it('rejects a delayed in-memory scoped signal-enqueued event after public runId reuse and clears remote sender runScoped bookkeeping', async () => {
    // 1. In-memory path (non-stored agent): delayed `signal-enqueued` with `expireWithRun: true`
    //    addressed to Execution A's streamId must be rejected once Execution B reuses the same public runId.
    const storage = new InMemoryStore();
    const { scope, prompts, toolGate, replica, holdCall } = replicas(storage);
    const memory = new MockMemory({ storage });
    const holder = replica({ memory, evented: false, workers: false });
    const peer = replica({ memory, evented: false, workers: false });
    const sharedRunId = `inmem-reused-${crypto.randomUUID()}`;

    const observer = await peer.agent.subscribeToThread(scope);
    const observed = observer.stream[Symbol.asyncIterator]();
    const forwardReached = gate();
    const forwardHeld = gate();
    const origPublish = peer.pubsub.publish.bind(peer.pubsub);
    vi.spyOn(peer.pubsub, 'publish').mockImplementation(async (topic, event, options) => {
      const data = event.data as Record<string, unknown> | undefined;
      if (data?.type === 'signal-enqueued' && data.expireWithRun) {
        forwardReached.release();
        await forwardHeld.promise;
      }
      return origPublish(topic, event, options);
    });

    try {
      const runA = await holder.agent.stream('InMem A', {
        runId: sharedRunId,
        memory: { thread: scope.threadId, resource: scope.resourceId },
        maxSteps: 4,
      });
      for (let chunk = await observed.next(); !chunk.done; chunk = await observed.next()) {
        if ((chunk.value as { runId?: string }).runId === sharedRunId) break;
      }

      const forA = peer.agent.sendSignal(
        { type: 'user', contents: 'INMEM_ONLY_EXEC_A' },
        { ...scope, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
      );
      await forwardReached.promise;

      toolGate.release();
      for await (const _chunk of runA.fullStream) {
        // drain A
      }
      const { agentThreadStreamRuntime } = await import('../../thread-stream-runtime');
      await vi.waitFor(
        () => {
          expect(holder.agent.getActiveThreadRunId(scope)).toBeUndefined();
          expect(agentThreadStreamRuntime.hasThreadRun(sharedRunId, holder.pubsub)).toBe(false);
        },
        { timeout: 5_000 },
      );

      const callB = holdCall(3);
      const runB = holder.agent.stream('InMem B', {
        runId: sharedRunId,
        memory: { thread: scope.threadId, resource: scope.resourceId },
        maxSteps: 4,
      });
      await callB.reached.promise;

      forwardHeld.release();
      await forA.accepted;
      await new Promise(resolve => setTimeout(resolve, 60));

      callB.release.release();
      expect(await errorsOf(runB)).toEqual([]);
      expect(prompts.some(p => occurrences(p, 'INMEM_ONLY_EXEC_A') > 0)).toBe(false);
    } finally {
      forwardHeld.release();
      observer.unsubscribe();
    }

    // 2. StoredRunSignals unit check (P1 #6 & P2 #14): remote-flagged entries survive unrelated local expiry
    //    and are explicitly cleared when the remote owner reaches terminal state.
    const { createStoredRunSignals } = await import('../../stored-run-signals');
    const tracker = createStoredRunSignals();
    tracker.noteRunScoped('t1', 'local-sig', 'local-owner-A', false);
    tracker.noteRunScoped('t1', 'remote-sig', 'remote-owner-B', true);

    const cancelled: string[][] = [];
    await tracker.cancelExpired('t1', 'local-owner-A', undefined, async ids => {
      cancelled.push([...ids]);
      return ids;
    });
    expect(cancelled).toEqual([['local-sig']]);

    // Clearing remote owner on remote terminal forgets its sender-side bookkeeping cleanly
    // and prevents an in-flight remote insert acknowledgement from resurrecting it even after
    // >1000 unrelated retirements (P2 #10), while still allowing fresh live resumes under the
    // same execution binding (P1 #3).
    const inFlightToken = tracker.beginRemoteRunScopedInsert('t1', 'remote-owner-B');
    tracker.forgetRunScopedOwner('t1', 'remote-owner-B');
    for (let i = 0; i < 1005; i++) {
      tracker.forgetRunScopedOwner('t1', `other-retired-owner-${i}`);
    }
    expect(tracker.noteRunScoped('t1', 'delayed-remote-sig', 'remote-owner-B', true, inFlightToken)).toBe(false);
    tracker.endRemoteRunScopedInsert(inFlightToken);
    const cancelledAfterForget: string[][] = [];
    await tracker.cancelExpired('t1', 'remote-owner-B', undefined, async ids => {
      cancelledAfterForget.push([...ids]);
      return ids;
    });
    expect(cancelledAfterForget).toEqual([]);

    // A fresh insert after a live resume of the same binding creates a new unretired token and succeeds.
    const resumedToken = tracker.beginRemoteRunScopedInsert('t1', 'remote-owner-B');
    expect(tracker.noteRunScoped('t1', 'resumed-remote-sig', 'remote-owner-B', true, resumedToken)).toBe(true);
    tracker.endRemoteRunScopedInsert(resumedToken);
  });

  it('stamps target identity on locally stored scoped signal-enqueued events and ignores delayed stored notifications on unattached reservations', async () => {
    const storage = new InMemoryStore();
    const { scope, prompts, toolGate, replica } = replicas(storage);
    const memory = new MockMemory({ storage });
    const holder = replica({ memory });
    const sharedRunId = `stored-notify-${crypto.randomUUID()}`;

    const publishedEvents: Array<Record<string, unknown>> = [];
    const origPublish = holder.pubsub.publish.bind(holder.pubsub);
    vi.spyOn(holder.pubsub, 'publish').mockImplementation(async (topic, event, options) => {
      if (event.data && typeof event.data === 'object') {
        publishedEvents.push(event.data as Record<string, unknown>);
      }
      return origPublish(topic, event, options);
    });

    // Run A stores a scoped signal locally via #queueForStoredRun.
    const runA = await holder.agent.stream('Run A stored', {
      runId: sharedRunId,
      memory: { thread: scope.threadId, resource: scope.resourceId },
      maxSteps: 4,
    });
    const scoped = holder.agent.sendSignal(
      { type: 'user', contents: 'LOCAL_STORED_SCOPED' },
      { ...scope, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
    );
    await expect(scoped.accepted).resolves.toEqual({ action: 'deliver', runId: sharedRunId });

    const storedEvent = publishedEvents.find(
      e => e.type === 'signal-enqueued' && e.stored === true && (e.signal as any)?.id === scoped.signal.id,
    );
    expect(storedEvent).toBeDefined();
    expect(storedEvent?.expireWithRun).toBe(true);
    expect(storedEvent?.targetRuntimeBindingId).toBeTruthy();
    expect(storedEvent?.targetStreamId).toBeTruthy();

    // Finish Run A cleanly so the shared thread lease is free before Peer B reserves sharedRunId.
    toolGate.release();
    for await (const _chunk of runA.fullStream) {
      // drain run A
    }
    await vi.waitFor(() => expect(holder.agent.getActiveThreadRunId(scope)).toBeUndefined(), { timeout: 5_000 });

    // Replay that stored:true event against peer (using a plain in-memory agent) while peer holds
    // a reservation for the same public runId (no store attached): peer must NOT enqueue A's payload into
    // its in-memory queue for execution B.
    const peerPrompts: unknown[] = [];
    const peerInMem = replica({ memory, evented: false, workers: false });
    const { agentThreadStreamRuntime } = await import('../../thread-stream-runtime');
    const { agentThreadStreamTopic } = await import('../../thread-stream-topic');
    const peerSub = await peerInMem.agent.subscribeToThread(scope);
    const releasePeerRes = agentThreadStreamRuntime.reserveRun(
      { runId: sharedRunId, memory: { thread: scope.threadId, resource: scope.resourceId } },
      peerInMem.pubsub,
      peerInMem.agent.id,
    );
    try {
      const topic = agentThreadStreamTopic(scope.resourceId, scope.threadId);
      const replayedScopedSignal = {
        ...(storedEvent!.signal as Record<string, unknown>),
        id: `replayed-scoped-${crypto.randomUUID()}`,
        contents: 'DELAYED_REPLAYED_SCOPED_STORED',
      };
      const replayedLegacySignal = {
        ...(storedEvent!.signal as Record<string, unknown>),
        id: `replayed-legacy-${crypto.randomUUID()}`,
        contents: 'DELAYED_REPLAYED_LEGACY_STORED',
      };
      const controlSignal = {
        ...(storedEvent!.signal as Record<string, unknown>),
        id: `positive-control-${crypto.randomUUID()}`,
        contents: 'POSITIVE_CONTROL_NON_STORED',
      };
      await peerInMem.pubsub.publish(topic, {
        type: 'signal-enqueued',
        runId: sharedRunId,
        data: { ...storedEvent, signal: replayedScopedSignal, sourceId: 'other-replica' },
      });
      // Also test a legacy stored:true notification without expireWithRun against an unattached reservation.
      await peerInMem.pubsub.publish(topic, {
        type: 'signal-enqueued',
        runId: sharedRunId,
        data: {
          type: 'signal-enqueued',
          runId: sharedRunId,
          signal: replayedLegacySignal,
          sourceId: 'other-replica',
          stored: true,
        },
      });
      // Positive control: an ordinary non-stored signal-enqueued on the same topic IS admitted into the peer's run.
      await peerInMem.pubsub.publish(topic, {
        type: 'signal-enqueued',
        runId: sharedRunId,
        data: {
          type: 'signal-enqueued',
          runId: sharedRunId,
          signal: controlSignal,
          sourceId: 'other-replica',
        },
      });
      await new Promise(resolve => setTimeout(resolve, 40));
      // Start Run B adopting the exact reservation that received the replayed stored:true events:
      // neither replayed stored signal may appear in Run B's prompt, while the non-stored positive control does.
      const beforeCount = prompts.length;
      const runB = await peerInMem.agent.stream('Run B on peer', {
        runId: sharedRunId,
        memory: { thread: scope.threadId, resource: scope.resourceId },
        maxSteps: 4,
        _threadRunReservationOwner: true,
      } as any);
      for await (const _chunk of runB.fullStream) {
        // drain run B
      }
      peerPrompts.push(...prompts.slice(beforeCount));
      expect(peerPrompts.length).toBeGreaterThan(0);
      expect(peerPrompts.some(p => occurrences(p, 'Run B on peer') > 0)).toBe(true);
      expect(peerPrompts.some(p => occurrences(p, 'POSITIVE_CONTROL_NON_STORED') > 0)).toBe(true);
      expect(peerPrompts.some(p => occurrences(p, 'DELAYED_REPLAYED_SCOPED_STORED') > 0)).toBe(false);
      expect(peerPrompts.some(p => occurrences(p, 'DELAYED_REPLAYED_LEGACY_STORED') > 0)).toBe(false);
      expect(runB).toBeDefined();
    } finally {
      releasePeerRes?.();
      peerSub.unsubscribe();
      await (await storage.getStore('memory'))!.listPendingSignals({ threadId: scope.threadId });
    }
  });

  it('preserves expireWithRun on remote claimed-owner reception without queueing as a future run', async () => {
    const { AgentThreadStreamRuntime, agentThreadStreamRuntime } = await import('../../thread-stream-runtime');
    const { ControlledLeasePubSub, createFakeThreadRun } = await import('../../__tests__/signals-test-utils');
    const sharedPubSub = new ControlledLeasePubSub();
    const ownerRuntime = agentThreadStreamRuntime;
    const senderRuntime = new AgentThreadStreamRuntime();
    const scope = { resourceId: `res-co-${crypto.randomUUID()}`, threadId: `thr-co-${crypto.randomUUID()}` };
    const runHeld = gate();
    const activeRunId = `active-co-${crypto.randomUUID()}`;
    let startedNewRuns = 0;

    const ownerModel = new MockLanguageModelV2({
      doStream: async () => {
        startedNewRuns += 1;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: convertArrayToReadableStream([
            { type: 'text-start', id: 't1' },
            { type: 'text-delta', id: 't1', delta: 'unexpected-new-run' },
            { type: 'text-end', id: 't1' },
            { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
          ]),
        };
      },
    });
    const ownerAgent = new Agent({
      id: 'claimed-owner-agent',
      name: 'Claimed Owner Agent',
      instructions: 'Test',
      model: ownerModel,
      pubsub: sharedPubSub,
    });
    const senderAgent = new Agent({
      id: 'claimed-owner-agent',
      name: 'Claimed Sender Agent',
      instructions: 'Test',
      model: ownerModel,
      pubsub: sharedPubSub,
    });

    let sawClaimedOwnerTransport = false;
    const origPublish = sharedPubSub.publish.bind(sharedPubSub);
    const pubSpy = vi.spyOn(sharedPubSub, 'publish').mockImplementation(async (topic, event, options) => {
      const data = event.data as Record<string, unknown> | undefined;
      if (data?.type === 'idle-signal-enqueued' && data.expireWithRun === true && data.joinActiveRun === true) {
        sawClaimedOwnerTransport = true;
      }
      return origPublish(topic, event, options);
    });

    const claim = await ownerRuntime.claimThreadOwnership(
      ownerAgent,
      { ...scope, streamOptions: { memory: { resource: scope.resourceId, thread: scope.threadId } } },
      sharedPubSub,
    );
    expect(claim.claimed).toBe(true);
    try {
      // Register an active run on the claimed owner runtime (holding runHeld).
      // registerRun returns the completion watcher promise, so keep it unsettled until runHeld releases.
      const activeOutput = createFakeThreadRun(activeRunId, runHeld.promise);
      const runDone = ownerRuntime.registerRun(
        ownerAgent,
        activeOutput,
        { runId: activeRunId, memory: { thread: scope.threadId, resource: scope.resourceId } },
        sharedPubSub,
      );
      await vi.waitFor(() => expect(ownerRuntime.getActiveThreadRunId(scope, sharedPubSub)).toBe(activeRunId));

      // Remote senderRuntime has NOT observed activeRunId and routes through claimed-owner discovery
      // with requireClaimedOwner: true and expireWithRun: true. The claimed owner must join activeRunId
      // rather than queuing as a separate future run.
      const scoped = senderRuntime.sendSignal(
        senderAgent,
        { type: 'user-message', contents: 'CLAIMED_OWNER_SCOPED' },
        {
          ...scope,
          ifActive: { behavior: 'deliver', expireWithRun: true },
          ifIdle: { behavior: 'wake', requireClaimedOwner: true },
        },
        sharedPubSub,
      );
      const accepted = await scoped.accepted;
      expect(sawClaimedOwnerTransport).toBe(true);
      expect(accepted.runId).toBe(activeRunId);

      // Verify the signal was enqueued for the active run, not as a queued idle future run.
      const drained = ownerRuntime.drainPendingSignals(activeRunId, sharedPubSub);
      expect(drained.map(s => String(s.contents))).toContain('CLAIMED_OWNER_SCOPED');

      runHeld.release();
      await runDone;
      await vi.waitFor(() => expect(ownerRuntime.getActiveThreadRunId(scope, sharedPubSub)).toBeUndefined(), {
        timeout: 5_000,
      });
      await new Promise(resolve => setTimeout(resolve, 40));
      // Zero separate future runs were started after activeRunId finished.
      expect(startedNewRuns).toBe(0);
    } finally {
      runHeld.release();
      pubSpy.mockRestore();
      claim.unsubscribe();
    }
  });

  it('does not reroute a claimed-owner scoped signal into a new execution when the pending admission loses its lease', async () => {
    const { AgentThreadStreamRuntime, agentThreadStreamRuntime } = await import('../../thread-stream-runtime');
    const { ControlledLeasePubSub } = await import('../../__tests__/signals-test-utils');
    const sharedPubSub = new ControlledLeasePubSub();
    const ownerRuntime = agentThreadStreamRuntime;
    const senderRuntime = new AgentThreadStreamRuntime();
    const scope = { resourceId: `res-p14-${crypto.randomUUID()}`, threadId: `thr-p14-${crypto.randomUUID()}` };
    const startedPrompts: unknown[] = [];

    const ownerModel = new MockLanguageModelV2({
      doStream: async call => {
        startedPrompts.push(call.prompt);
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: convertArrayToReadableStream([
            { type: 'text-start', id: 't1' },
            { type: 'text-delta', id: 't1', delta: 'done' },
            { type: 'text-end', id: 't1' },
            { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
          ]),
        };
      },
    });
    const ownerAgent = new Agent({
      id: 'claimed-owner-p14-agent',
      name: 'Claimed Owner P14',
      instructions: 'Test',
      model: ownerModel,
      pubsub: sharedPubSub,
    });
    const senderAgent = new Agent({
      id: 'claimed-owner-p14-agent',
      name: 'Claimed Sender P14',
      instructions: 'Test',
      model: ownerModel,
      pubsub: sharedPubSub,
    });

    const claim = await ownerRuntime.claimThreadOwnership(
      ownerAgent,
      { ...scope, streamOptions: { memory: { resource: scope.resourceId, thread: scope.threadId } } },
      sharedPubSub,
    );
    expect(claim.claimed).toBe(true);

    // Install acquireLease spy AFTER claimThreadOwnership acquired its claim lease so we intercept
    // the wake's execution lease (not the ownership claim lease).
    const origAcquire = sharedPubSub.acquireLease.bind(sharedPubSub);
    let firstLeaseEntered!: () => void;
    const atFirstLease = new Promise<void>(resolve => {
      firstLeaseEntered = resolve;
    });
    let releaseFirstLease!: () => void;
    const firstLeaseGate = new Promise<void>(resolve => {
      releaseFirstLease = resolve;
    });
    let firstCall = true;
    const acquireSpy = vi.spyOn(sharedPubSub, 'acquireLease').mockImplementation(async (...args) => {
      if (firstCall) {
        firstCall = false;
        firstLeaseEntered();
        await firstLeaseGate;
        // Explicit lease refusal with undefined owner for the first wake.
        return { acquired: false, owner: undefined };
      }
      return origAcquire(...args);
    });
    try {
      // First wake holds the claimed owner's pending admission inside acquireLease.
      const wakeA = senderRuntime.sendSignal(
        senderAgent,
        { type: 'user-message', contents: 'WAKE_A_LOSES_LEASE' },
        { ...scope, ifIdle: { behavior: 'wake', requireClaimedOwner: true } },
        sharedPubSub,
      );
      await atFirstLease;

      // Second scoped delivery with an explicit stable signal ID joins wakeA's pending admission.
      const scopedBStableId = `scoped-b-stable-${crypto.randomUUID()}`;
      const scopedB = senderRuntime.sendSignal(
        senderAgent,
        { id: scopedBStableId, type: 'user-message', contents: 'SCOPED_B_MUST_NOT_START_NEW_RUN' },
        {
          ...scope,
          ifActive: { behavior: 'deliver', expireWithRun: true },
          ifIdle: { behavior: 'wake', requireClaimedOwner: true },
        },
        sharedPubSub,
      );
      await new Promise(resolve => setTimeout(resolve, 40));

      // Fail wakeA's lease acquisition; subsequent acquisitions are allowed to succeed.
      releaseFirstLease();
      await expect(wakeA.accepted).rejects.toThrow();
      // Scoped B must NOT reroute and start a brand-new execution on the subsequent successful acquisition.
      const outcomeB = await scopedB.accepted;
      expect(outcomeB.action).toBe('blocked');
      await new Promise(resolve => setTimeout(resolve, 50));
      expect(startedPrompts.some(p => occurrences(p, 'SCOPED_B_MUST_NOT_START_NEW_RUN') > 0)).toBe(false);

      // Retrying scopedB with the SAME stable ID and payload while the thread is idle must NOT
      // falsely report `{ action: 'deliver' }` from a retained provisional admission.
      const discardRetry = senderRuntime.sendSignal(
        senderAgent,
        { id: scopedBStableId, type: 'user-message', contents: 'SCOPED_B_MUST_NOT_START_NEW_RUN' },
        {
          ...scope,
          ifActive: { behavior: 'deliver', expireWithRun: true },
          ifIdle: { behavior: 'discard' },
        },
        sharedPubSub,
      );
      await expect(discardRetry.accepted).resolves.toEqual({ action: 'discard' });

      // Retrying with wake contacts the owner and admits a fresh run rather than replaying a stale provisional runId.
      const wakeRetry = senderRuntime.sendSignal(
        senderAgent,
        { id: scopedBStableId, type: 'user-message', contents: 'SCOPED_B_MUST_NOT_START_NEW_RUN' },
        {
          ...scope,
          ifActive: { behavior: 'deliver', expireWithRun: true },
          ifIdle: { behavior: 'wake', requireClaimedOwner: true },
        },
        sharedPubSub,
      );
      const retryAccepted = await wakeRetry.accepted;
      expect(retryAccepted.action).toBe('deliver');
      expect(retryAccepted.runId).not.toBe(scopedB.runId);
      await vi.waitFor(() =>
        expect(startedPrompts.some(p => occurrences(p, 'SCOPED_B_MUST_NOT_START_NEW_RUN') > 0)).toBe(true),
      );
    } finally {
      releaseFirstLease();
      acquireSpy.mockRestore();
      claim.unsubscribe();
    }
  });

  it('keeps accepting run-scoped stored signals when a remote execution resumes with a new streamId under the same runtimeBindingId', async () => {
    const storage = new InMemoryStore();
    const memoryStore = new SharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, leaseKey, replica } = replicas(storage);
    const memory = new MockMemory({ storage });
    const observer = replica({ memory });
    const runId = `resumed-binding-${crypto.randomUUID()}`;
    const bindingId = `binding-${crypto.randomUUID()}`;
    await memoryStore.saveThread({
      thread: {
        id: scope.threadId,
        resourceId: scope.resourceId,
        title: '',
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    });
    await memoryStore.setSignalRun({ threadId: scope.threadId, runId });

    const { agentThreadStreamTopic } = await import('../../thread-stream-topic');
    const topic = agentThreadStreamTopic(scope.resourceId, scope.threadId);
    const sub = await observer.agent.subscribeToThread(scope);
    try {
      const { resolveLeaseProvider } = await import('../../../events/pubsub');
      const provider = resolveLeaseProvider(observer.pubsub);
      const owner1 = `mastra-thread-owner:${JSON.stringify([runId, 'remote-host', 'seg-1'])}`;
      await provider.acquireLease(leaseKey, owner1, 30_000);
      await observer.pubsub.publish(topic, {
        type: 'run-registered',
        runId,
        data: {
          type: 'run-registered',
          runId,
          streamId: 'stream-1',
          streamSeq: 1,
          sourceId: 'remote-host',
          leaseOwner: owner1,
          agentId: observer.agent.id,
          signalsStored: true,
          runtimeBindingId: bindingId,
        },
      });
      await vi.waitFor(() => expect(observer.agent.getActiveThreadRunId(scope)).toBe(runId));

      // Suspend segment 1, then register resumed segment 2 with a NEW streamId under the SAME runtimeBindingId.
      await observer.pubsub.publish(topic, {
        type: 'run-suspended',
        runId,
        data: {
          type: 'run-suspended',
          runId,
          streamId: 'stream-1',
          leaseOwner: owner1,
        },
      });
      const owner2 = `mastra-thread-owner:${JSON.stringify([runId, 'remote-host', 'seg-2'])}`;
      await provider.transferLease(leaseKey, owner1, owner2, 30_000);

      let segment2LeaseVerified!: () => void;
      const segment2Ready = new Promise<void>(resolve => {
        segment2LeaseVerified = resolve;
      });
      const origGetLeaseOwner = provider.getLeaseOwner.bind(provider);
      const leaseSpy = vi.spyOn(provider, 'getLeaseOwner').mockImplementation(async k => {
        const current = await origGetLeaseOwner(k);
        if (k === leaseKey && current === owner2) {
          segment2LeaseVerified();
        }
        return current;
      });
      const publishedEnqueued: Array<Record<string, unknown>> = [];
      const origPublish = observer.pubsub.publish.bind(observer.pubsub);
      const pubSpy = vi.spyOn(observer.pubsub, 'publish').mockImplementation(async (pubTopic, event, opts) => {
        const data = event?.data as Record<string, unknown> | undefined;
        if (data?.type === 'signal-enqueued') publishedEnqueued.push(data);
        return origPublish(pubTopic, event, opts);
      });
      try {
        await observer.pubsub.publish(topic, {
          type: 'run-registered',
          runId,
          data: {
            type: 'run-registered',
            runId,
            streamId: 'stream-2',
            streamSeq: 2,
            sourceId: 'remote-host',
            leaseOwner: owner2,
            agentId: observer.agent.id,
            signalsStored: true,
            runtimeBindingId: bindingId,
          },
        });
        await segment2Ready;
        // Let markActiveIfLive finish installing remoteStreamIdentityByThread for stream-2.
        await new Promise(resolve => setTimeout(resolve, 10));

        // Sending a fresh expireWithRun signal to the resumed segment must target segment 2 and keep the pending row intact.
        const sent = observer.agent.sendSignal(
          { type: 'user', contents: 'RESUMED_SEGMENT_SCOPED_SIGNAL' },
          { ...scope, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
        );
        await expect(sent.accepted).resolves.toEqual({ action: 'deliver', runId });
        expect(
          publishedEnqueued.some(
            data =>
              data.runId === runId &&
              data.stored === true &&
              data.expireWithRun === true &&
              data.targetRuntimeBindingId === bindingId &&
              data.targetStreamId === 'stream-2' &&
              data.targetLeaseOwner === owner2,
          ),
        ).toBe(true);
        const pending = await memoryStore.listPendingSignals({ threadId: scope.threadId });
        expect(pending.some(row => row.id === sent.signal.id)).toBe(true);
      } finally {
        leaseSpy.mockRestore();
        pubSpy.mockRestore();
      }
    } finally {
      sub.unsubscribe();
    }
  });

  it('reports delivery when a late remote scoped insert ack lands after the owner already consumed the row, and reports blocked only when cancellation removes an unconsumed row', async () => {
    const storage = new InMemoryStore();
    const memoryStore = new SharedMemory();
    storage.stores.memory = memoryStore;
    const { scope, leaseKey, replica } = replicas(storage);
    const memory = new MockMemory({ storage });
    const observer = replica({ memory });
    await memoryStore.saveThread({
      thread: {
        id: scope.threadId,
        resourceId: scope.resourceId,
        title: '',
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    });
    const { agentThreadStreamTopic } = await import('../../thread-stream-topic');
    const { resolveLeaseProvider } = await import('../../../events/pubsub');
    const topic = agentThreadStreamTopic(scope.resourceId, scope.threadId);
    const provider = resolveLeaseProvider(observer.pubsub);
    const sub = await observer.agent.subscribeToThread(scope);

    try {
      // Case A: row commits -> owner claims & consumes it -> owner emits run-completed -> delayed ack lands.
      const runA = `late-ack-consumed-${crypto.randomUUID()}`;
      const bindingA = `binding-a-${crypto.randomUUID()}`;
      const ownerA = `mastra-thread-owner:${JSON.stringify([runA, 'remote-host', 'a1'])}`;
      await memoryStore.setSignalRun({ threadId: scope.threadId, runId: runA });
      await provider.acquireLease(leaseKey, ownerA, 30_000);
      await observer.pubsub.publish(topic, {
        type: 'run-registered',
        runId: runA,
        data: {
          type: 'run-registered',
          runId: runA,
          streamId: 'stream-a1',
          streamSeq: 1,
          sourceId: 'remote-host',
          leaseOwner: ownerA,
          agentId: observer.agent.id,
          signalsStored: true,
          runtimeBindingId: bindingA,
        },
      });
      await vi.waitFor(() => expect(observer.agent.getActiveThreadRunId(scope)).toBe(runA));

      const origEnqueue = memoryStore.enqueuePendingSignal.bind(memoryStore);
      let commitDoneA!: () => void;
      const atCommitA = new Promise<void>(resolve => {
        commitDoneA = resolve;
      });
      let releaseAckA!: () => void;
      const ackGateA = new Promise<void>(resolve => {
        releaseAckA = resolve;
      });
      let holdNext = true;
      const enqueueSpy = vi.spyOn(memoryStore, 'enqueuePendingSignal').mockImplementation(async args => {
        const res = await origEnqueue(args);
        if (holdNext) {
          holdNext = false;
          commitDoneA();
          await ackGateA;
        }
        return res;
      });
      const publishedAfterComplete: Array<Record<string, unknown>> = [];
      let completedA = false;
      const origPublish = observer.pubsub.publish.bind(observer.pubsub);
      const pubSpy = vi.spyOn(observer.pubsub, 'publish').mockImplementation(async (t, ev, o) => {
        if (completedA && (ev?.data as any)?.type === 'signal-enqueued') {
          publishedAfterComplete.push(ev.data as Record<string, unknown>);
        }
        return origPublish(t, ev, o);
      });
      try {
        const sentConsumed = observer.agent.sendSignal(
          { type: 'user', contents: 'LATE_ACK_ALREADY_CONSUMED' },
          { ...scope, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
        );
        await atCommitA;

        // Owner claims & consumes the committed row, closes the run, and broadcasts run-completed.
        const claimed = await memoryStore.claimPendingSignals({
          threadId: scope.threadId,
          runId: runA,
          consumedIds: [],
        });
        expect(claimed.map(m => m.id)).toContain(sentConsumed.signal.id);
        await memoryStore.closeSignalRun({
          threadId: scope.threadId,
          runId: runA,
          consumedIds: [sentConsumed.signal.id],
        });
        await provider.releaseLease(leaseKey, ownerA);
        await observer.pubsub.publish(topic, {
          type: 'run-completed',
          runId: runA,
          data: { type: 'run-completed', runId: runA, streamId: 'stream-a1', leaseOwner: ownerA, status: 'success' },
        });
        await vi.waitFor(() => expect(observer.agent.getActiveThreadRunId(scope)).toBeUndefined());
        completedA = true;

        // Release the delayed insert ack: must report delivery (NOT blocked) and must not emit a late signal-enqueued.
        releaseAckA();
        await expect(sentConsumed.accepted).resolves.toEqual({ action: 'deliver', runId: runA });
        expect(publishedAfterComplete).toHaveLength(0);
      } finally {
        releaseAckA();
        enqueueSpy.mockRestore();
        pubSpy.mockRestore();
      }

      // Case B: row commits -> owner ends WITHOUT consuming it -> delayed ack lands -> cancels row and reports blocked.
      const runB = `late-ack-unconsumed-${crypto.randomUUID()}`;
      const bindingB = `binding-b-${crypto.randomUUID()}`;
      const ownerB = `mastra-thread-owner:${JSON.stringify([runB, 'remote-host', 'b1'])}`;
      await memoryStore.setSignalRun({ threadId: scope.threadId, runId: runB });
      await provider.acquireLease(leaseKey, ownerB, 30_000);
      await observer.pubsub.publish(topic, {
        type: 'run-registered',
        runId: runB,
        data: {
          type: 'run-registered',
          runId: runB,
          streamId: 'stream-b1',
          streamSeq: 1,
          sourceId: 'remote-host',
          leaseOwner: ownerB,
          agentId: observer.agent.id,
          signalsStored: true,
          runtimeBindingId: bindingB,
        },
      });
      await vi.waitFor(() => expect(observer.agent.getActiveThreadRunId(scope)).toBe(runB));

      let commitDoneB!: () => void;
      const atCommitB = new Promise<void>(resolve => {
        commitDoneB = resolve;
      });
      let releaseAckB!: () => void;
      const ackGateB = new Promise<void>(resolve => {
        releaseAckB = resolve;
      });
      let holdB = true;
      const enqueueSpyB = vi.spyOn(memoryStore, 'enqueuePendingSignal').mockImplementation(async args => {
        const res = await origEnqueue(args);
        if (holdB) {
          holdB = false;
          commitDoneB();
          await ackGateB;
        }
        return res;
      });
      try {
        const sentUnconsumed = observer.agent.sendSignal(
          { type: 'user', contents: 'LATE_ACK_UNCONSUMED' },
          { ...scope, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
        );
        await atCommitB;

        // Owner closes without consuming the row and broadcasts run-completed.
        await memoryStore.closeSignalRun({ threadId: scope.threadId, runId: runB, consumedIds: [] });
        await provider.releaseLease(leaseKey, ownerB);
        await observer.pubsub.publish(topic, {
          type: 'run-completed',
          runId: runB,
          data: { type: 'run-completed', runId: runB, streamId: 'stream-b1', leaseOwner: ownerB, status: 'success' },
        });
        await vi.waitFor(() => expect(observer.agent.getActiveThreadRunId(scope)).toBeUndefined());

        releaseAckB();
        await expect(sentUnconsumed.accepted).resolves.toEqual({
          action: 'blocked',
          reason: 'thread-blocked',
          runId: runB,
        });
        const remaining = await memoryStore.listPendingSignals({ threadId: scope.threadId });
        expect(remaining.some(row => row.id === sentUnconsumed.signal.id)).toBe(false);
      } finally {
        releaseAckB();
        enqueueSpyB.mockRestore();
      }

      // Case C: row commits -> owner ends -> delayed ack lands -> cancelPendingSignals rejects ->
      // must NOT falsely report delivery; propagates indeterminate storage failure.
      const runC = `late-ack-cancel-err-${crypto.randomUUID()}`;
      const bindingC = `binding-c-${crypto.randomUUID()}`;
      const ownerC = `mastra-thread-owner:${JSON.stringify([runC, 'remote-host', 'c1'])}`;
      await memoryStore.setSignalRun({ threadId: scope.threadId, runId: runC });
      await provider.acquireLease(leaseKey, ownerC, 30_000);
      await observer.pubsub.publish(topic, {
        type: 'run-registered',
        runId: runC,
        data: {
          type: 'run-registered',
          runId: runC,
          streamId: 'stream-c1',
          streamSeq: 1,
          sourceId: 'remote-host',
          leaseOwner: ownerC,
          agentId: observer.agent.id,
          signalsStored: true,
          runtimeBindingId: bindingC,
        },
      });
      await vi.waitFor(() => expect(observer.agent.getActiveThreadRunId(scope)).toBe(runC));

      let commitDoneC!: () => void;
      const atCommitC = new Promise<void>(resolve => {
        commitDoneC = resolve;
      });
      let releaseAckC!: () => void;
      const ackGateC = new Promise<void>(resolve => {
        releaseAckC = resolve;
      });
      let holdC = true;
      const enqueueSpyC = vi.spyOn(memoryStore, 'enqueuePendingSignal').mockImplementation(async args => {
        const res = await origEnqueue(args);
        if (holdC) {
          holdC = false;
          commitDoneC();
          await ackGateC;
        }
        return res;
      });
      const cancelSpyC = vi
        .spyOn(memoryStore, 'cancelPendingSignals')
        .mockRejectedValueOnce(new Error('transient cancelPendingSignals failure'));
      try {
        const sentCancelError = observer.agent.sendSignal(
          { type: 'user', contents: 'LATE_ACK_CANCEL_ERROR' },
          { ...scope, ifActive: { behavior: 'deliver', expireWithRun: true }, ifIdle: { behavior: 'discard' } },
        );
        await atCommitC;

        await memoryStore.closeSignalRun({ threadId: scope.threadId, runId: runC, consumedIds: [] });
        await provider.releaseLease(leaseKey, ownerC);
        await observer.pubsub.publish(topic, {
          type: 'run-completed',
          runId: runC,
          data: { type: 'run-completed', runId: runC, streamId: 'stream-c1', leaseOwner: ownerC, status: 'success' },
        });
        await vi.waitFor(() => expect(observer.agent.getActiveThreadRunId(scope)).toBeUndefined());

        releaseAckC();
        await expect(sentCancelError.accepted).rejects.toThrow('transient cancelPendingSignals failure');
      } finally {
        releaseAckC();
        enqueueSpyC.mockRestore();
        cancelSpyC.mockRestore();
      }
    } finally {
      sub.unsubscribe();
    }
  });
});
