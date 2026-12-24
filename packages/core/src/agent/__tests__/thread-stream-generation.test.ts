import { describe, expect, it, vi } from 'vitest';

vi.hoisted(() => {
  process.env.MASTRA_AGENT_THREAD_LEASE_TTL_MS = '300';
});

import type { Agent } from '../agent';
import { createDurableAgentStream, emitChunkEvent, emitFinishEvent } from '../durable/stream-adapter';
import { verifyRunLease } from '../run-lease-fence';
import { createSignal } from '../signals';
import { AgentThreadStreamRuntime } from '../thread-stream-runtime';
import { LeasePubSub, nextTicks } from './thread-stream-test-utils';

/** A run output whose parts and end the test drives, as an agent's stream would. */
function controlledOutput(runId: string) {
  let controller!: ReadableStreamDefaultController<any>;
  let finish!: () => void;
  const finished = new Promise<void>(resolve => (finish = resolve));
  const output = {
    runId,
    status: 'running',
    fullStream: new ReadableStream({
      start(c) {
        controller = c;
      },
    }),
    _waitUntilFinished: () => finished,
  } as any;
  return {
    output,
    push: (part: any) => controller.enqueue(part),
    end: (status: 'success' | 'suspended' | 'failed' = 'success') => {
      output.status = status;
      controller.close();
      finish();
    },
  };
}

const agent = { id: 'generation-agent', getMemory: async () => undefined } as unknown as Agent<any, any, any, any>;
const options = { memory: { thread: 'generation-thread', resource: 'generation-user' } } as any;
const text = (t: string) => ({ type: 'text-delta', payload: { id: 't', text: t } });
const start = { type: 'start', payload: {} };
const finish = { type: 'finish', payload: {} };
const summarize = (parts: any[]) =>
  parts
    .filter(part => part.type !== 'thread-run-status')
    .map(part => (part.type === 'text-delta' ? `text:${part.payload.text}` : part.type));

/**
 * Fork (PF-5928): the thread lease is held under a per-process-attempt owner token, not the raw
 * runId, so a recovery under a later claim generation cannot share the superseded execution's
 * lease. It registers once that lease lapses (the superseded process died, or stopped renewing
 * after `ownershipLost()`); model the lapse before each takeover.
 */
const lapseSupersededLease = (pubsub: LeasePubSub) => pubsub.owners.clear();
const RUN_1_LEASE_OWNER = /^mastra-thread-owner:\["run-1"/;
const runOneOwner = (generation: number | undefined) =>
  generation === undefined
    ? expect.stringMatching(RUN_1_LEASE_OWNER)
    : 'mastra:thread-lease:' + JSON.stringify(['run-1', 'generation', generation]);

/**
 * Fork: a non-strict `registerRun` resolves when the run's terminal is delivered, not at
 * registration, so wait for this registration's `run-registered` to reach the bus instead.
 */
async function registerNonStrict(
  runtime: AgentThreadStreamRuntime,
  output: any,
  pubsub: LeasePubSub,
  claim?: Parameters<AgentThreadStreamRuntime['registerRun']>[4],
) {
  const registrations = () =>
    pubsub.deliveries.filter(({ event }) => event.data?.type === 'run-registered' && event.data.runId === output.runId)
      .length;
  const before = registrations();
  void runtime.registerRun(agent, output, options, pubsub, claim)?.catch(() => {});
  for (let tick = 0; tick < 2000 && registrations() === before; tick++) await Promise.resolve();
}

/** Processes on one bus: two that drive the run in turn, and observers whose subscribers read the thread. */
async function setup({ read: startReading = true } = {}) {
  const pubsub = new LeasePubSub();
  const original = new AgentThreadStreamRuntime();
  const recovering = new AgentThreadStreamRuntime();
  const join = async ({ read: startNow = true } = {}) => {
    const subscription = await new AgentThreadStreamRuntime().subscribeToThread(
      agent,
      { threadId: 'generation-thread', resourceId: 'generation-user' },
      pubsub,
    );
    const read: any[] = [];
    const startReader = () =>
      void (async () => {
        for await (const part of subscription.stream) read.push(part);
      })();
    if (startNow) startReader();
    return { subscription, read, startReader };
  };
  return { pubsub, original, recovering, join, ...(await join({ read: startReading })) };
}

describe('thread stream: runs taken over by a later claim generation', () => {
  it.each(['held', 'absent', 'foreign', 'expired', 'unreadable'] as const)(
    'checks the exact thread lease after a renewal tick during durable shutdown (%s)',
    async disposition => {
      vi.useFakeTimers();
      const pubsub = new LeasePubSub();
      const runtime = new AgentThreadStreamRuntime();
      const owner = {};
      const durable = {
        ...agent,
        getMastraInstance: () => owner,
        __hasDurableExecution: () => true,
      } as unknown as typeof agent;
      const run = controlledOutput('run-1');
      const key = 'generation-user\u0000generation-thread';
      let abandoned = false;
      try {
        await runtime.registerRun(durable, run.output, options, pubsub, {
          strict: true,
          generation: 1,
          ownershipLost: () => abandoned,
        });
        expect(pubsub.owners.get(key)).toBe(runOneOwner(1));
        // Abandonment marks the durable claim lost before its backend release completes.
        abandoned = true;
        await vi.advanceTimersByTimeAsync(disposition === 'expired' ? 301 : 110);
        if (disposition === 'absent') pubsub.owners.delete(key);
        if (disposition === 'foreign') pubsub.owners.set(key, runOneOwner(2));
        if (disposition === 'unreadable')
          pubsub.getLeaseOwner = async () => {
            throw new Error('unavailable');
          };
        const before = pubsub.owners.get(key);
        await runtime.shutdown(pubsub, owner, { abortGraceMs: 200 });
        const terminals = pubsub.deliveries
          .map(({ event }) => event.data)
          .filter(data => data?.type === 'run-completed' || data?.type === 'run-suspended');
        if (disposition === 'held') {
          expect(terminals).toEqual([
            expect.objectContaining({
              type: 'run-completed',
              runId: 'run-1',
              status: 'interrupted',
              leaseOwner: before,
            }),
          ]);
          expect(pubsub.owners.has(key)).toBe(false);
        } else {
          expect(terminals).toEqual([]);
          expect(pubsub.owners.get(key)).toBe(before);
        }
      } finally {
        run.end('failed');
        runtime.resetForTests(pubsub);
        vi.useRealTimers();
      }
    },
  );

  it.each([
    ['before the first renewal tick', 20, 'local'],
    ['after the first renewal tick', 120, 'local'],
    ['before the first renewal tick', 20, 'remote'],
    ['after the first renewal tick', 120, 'remote'],
  ] as const)(
    'keeps queued input when shutdown precedes successor registration %s (%i ms, %s)',
    async (_when, delayMs, where) => {
      vi.useFakeTimers();
      const pubsub = new LeasePubSub();
      const runtime = new AgentThreadStreamRuntime();
      const successor = where === 'local' ? runtime : new AgentThreadStreamRuntime();
      const owner = {};
      const durable = {
        ...agent,
        getMastraInstance: () => owner,
        __hasDurableExecution: () => true,
      } as unknown as typeof agent;
      const target = { resourceId: 'generation-user', threadId: 'generation-thread' };
      const run = controlledOutput('run-1');
      const next = controlledOutput('run-1');
      let lost = false;
      let runEnded = false;
      const flush = async (count = 10) => {
        for (let tick = 0; tick < count; tick++) await vi.advanceTimersByTimeAsync(0);
      };
      try {
        await runtime.registerRun(durable, run.output, options, pubsub, {
          strict: true,
          generation: 1,
          ownershipLost: () => lost,
        });
        run.push(start);
        await flush();
        const signal = { id: `shutdown-follow-up-${delayMs}`, type: 'user-message' as const, contents: 'follow-up' };
        await runtime.sendSignal(durable, signal, target, pubsub).accepted;
        await flush();

        lost = true;
        await vi.advanceTimersByTimeAsync(delayMs);
        const stopping = runtime.shutdown(pubsub, owner, { abortGraceMs: 200 });
        await flush(5);
        run.end('failed');
        runEnded = true;
        await stopping;
        await flush(20);

        // Recovery begins only after the old runtime has completed shutdown. The input must still be delivered once.
        pubsub.owners.clear();
        await successor.registerRun(agent, next.output, options, pubsub, { strict: true, generation: 2 });
        next.push(start);
        await flush(60);
        expect(successor.drainPendingSignals('run-1', pubsub).map(item => item.contents)).toEqual(['follow-up']);
        expect(successor.drainPendingSignals('run-1', pubsub)).toEqual([]);
      } finally {
        if (!runEnded) run.end('failed');
        next.end('failed');
        runtime.resetForTests(pubsub);
        if (successor !== runtime) successor.resetForTests(pubsub);
        vi.useRealTimers();
      }
    },
  );

  it('can receive the winning owner’s handoff after discarding its competing parked copy', async () => {
    const pubsub = new LeasePubSub();
    const runtime = new AgentThreadStreamRuntime();
    const parked = controlledOutput('run-1');
    const next = controlledOutput('run-1');
    try {
      await registerNonStrict(runtime, parked.output, pubsub, { generation: 1 });
      parked.push(start);
      parked.push({ type: 'tool-call-suspended', payload: { toolCallId: 'question', toolName: 'askUser' } });
      parked.end('suspended');
      await nextTicks(20);
      const topic = pubsub.deliveries.find(({ event }) => event.data?.type === 'run-registered')!.topic;
      const signal = createSignal({ type: 'user-message', contents: 'follow-up' });
      const enqueue = (sourceId: string, handoff = false) =>
        pubsub.publish(topic, {
          data: { type: 'signal-enqueued', runId: 'run-1', signal: signal.toDataPart().data, sourceId, handoff },
        });
      await enqueue('sender');
      await nextTicks(10);
      expect(
        pubsub.deliveries.some(
          ({ event }) =>
            event.data?.type === 'user-message-admitted' && event.data.signalId === signal.id && event.data.fromParked,
        ),
      ).toBe(true);
      await pubsub.publish(topic, {
        data: { type: 'user-message-admitted', admittedRunId: 'run-1', signalId: signal.id, sourceId: 'live-owner' },
      });
      await nextTicks(10);
      expect(runtime.drainPendingSignals('run-1', pubsub)).toEqual([]);
      lapseSupersededLease(pubsub);
      await runtime.registerRun(agent, next.output, options, pubsub, { strict: true, generation: 3 });
      next.push(start);
      await enqueue('sender');
      await nextTicks(10);
      expect(runtime.drainPendingSignals('run-1', pubsub)).toEqual([]);
      await enqueue('live-owner');
      await nextTicks(10);
      expect(runtime.drainPendingSignals('run-1', pubsub)).toEqual([]);
      await enqueue('live-owner', true);
      await enqueue('live-owner', true);
      await nextTicks(10);
      expect(runtime.drainPendingSignals('run-1', pubsub).map(entry => entry.contents)).toEqual(['follow-up']);
    } finally {
      next.end();
      runtime.resetForTests(pubsub);
    }
  });

  it.each(['parked owner', 'observer'])(
    'does not answer input relayed by the %s again when the former owner retries it',
    async role => {
      const pubsub = new LeasePubSub();
      const target = { resourceId: 'generation-user', threadId: 'generation-thread' };
      const owner = new AgentThreadStreamRuntime();
      const parkedOwner = new AgentThreadStreamRuntime();
      const sender = role === 'parked owner' ? parkedOwner : new AgentThreadStreamRuntime();
      const ownerSubscription = await owner.subscribeToThread(agent, target, pubsub);
      const senderSubscription = await sender.subscribeToThread(agent, target, pubsub);
      const parked = controlledOutput('run-B');
      const running = controlledOutput('run-A');
      const resumed = controlledOutput('run-B');
      const signal = { id: 'caller-id', type: 'user-message' as const, contents: 'follow-up' };
      try {
        // B is parked on a suspension while A takes the thread for the next turn.
        await registerNonStrict(parkedOwner, parked.output, pubsub, { generation: 1 });
        parked.push(start);
        parked.push({ type: 'tool-call-suspended', payload: { toolCallId: 'question', toolName: 'askUser' } });
        parked.end('suspended');
        await nextTicks(30);
        lapseSupersededLease(pubsub);
        await owner.registerRun(agent, running.output, options, pubsub, { strict: true, generation: 1 });
        running.push(start);
        await nextTicks(30);

        // A admits and consumes the forwarded message once.
        await sender.sendSignal(agent, signal, target, pubsub).accepted;
        await nextTicks(30);
        expect(owner.drainPendingSignals('run-A', pubsub).map(item => item.contents)).toEqual(['follow-up']);

        running.end();
        await nextTicks(60);
        lapseSupersededLease(pubsub);
        await parkedOwner.registerRun(agent, resumed.output, options, pubsub, { strict: true, generation: 2 });
        resumed.push(start);
        await nextTicks(30);

        // The same ID reaches A again while B is running.
        await owner.sendSignal(agent, signal, target, pubsub).accepted;
        await nextTicks(30);
        expect(parkedOwner.drainPendingSignals('run-B', pubsub)).toEqual([]);
      } finally {
        ownerSubscription.unsubscribe();
        senderSubscription.unsubscribe();
        resumed.end();
        parkedOwner.resetForTests(pubsub);
        owner.resetForTests(pubsub);
        if (sender !== parkedOwner) sender.resetForTests(pubsub);
      }
    },
  );

  it.each([
    { firstRunId: 'run-1', sender: 'remote' },
    { firstRunId: 'prior-run', sender: 'remote' },
    { firstRunId: 'prior-run', sender: 'local' },
  ])(
    'hands a queued signal back to the earlier runtime ($firstRunId, $sender sender)',
    async ({ firstRunId, sender }) => {
      const pubsub = new LeasePubSub();
      const original = new AgentThreadStreamRuntime();
      const recovering = new AgentThreadStreamRuntime();
      const target = { resourceId: 'generation-user', threadId: 'generation-thread' };
      const first = controlledOutput(firstRunId);
      const second = controlledOutput('run-1');
      const third = controlledOutput('run-1');
      let firstLost = false;
      let secondLost = false;
      // Both workers stay subscribed while the thread changes hands twice.
      const recoveringSubscription = await recovering.subscribeToThread(agent, target, pubsub);
      const originalSubscription = await original.subscribeToThread(agent, target, pubsub);
      try {
        await original.registerRun(agent, first.output, options, pubsub, {
          strict: true,
          generation: 1,
          ownershipLost: () => firstLost,
        });
        first.push(start);
        await nextTicks(20);

        const signal = { id: 'returning-queue-id', type: 'user-message' as const, contents: 'follow-up' };
        const source = sender === 'local' ? original : recovering;
        await expect(source.sendSignal(agent, signal, target, pubsub).accepted).resolves.toMatchObject({
          action: 'deliver',
          runId: firstRunId,
        });
        await nextTicks(20);
        // Exercise both the first message and the tail of the queue.
        await source.sendSignal(agent, { ...signal, id: 'later', contents: 'later' }, target, pubsub).accepted;
        await nextTicks(20);
        const beforeHandoff = pubsub.deliveries.length;

        // The first worker either loses its claim mid-run or finishes as a different run takes the lease.
        firstLost = firstRunId === second.output.runId;
        lapseSupersededLease(pubsub);
        await recovering.registerRun(agent, second.output, options, pubsub, {
          strict: true,
          generation: 2,
          ownershipLost: () => secondLost,
        });
        second.push(start);
        first.end(firstLost ? 'failed' : 'success');
        await nextTicks(60);

        expect(
          pubsub.deliveries
            .slice(beforeHandoff)
            .some(
              ({ event }) =>
                event.data?.type === 'user-message-admitted' &&
                event.data.signalId === signal.id &&
                event.data.admittedRunId === second.output.runId,
            ),
        ).toBe(true);
        // The first execution handed its queue to the second. Leave it queued so
        // the second execution must hand the same item to the earlier runtime.
        secondLost = true;
        lapseSupersededLease(pubsub);
        await original.registerRun(agent, third.output, options, pubsub, { strict: true, generation: 3 });
        third.push(start);
        second.end('failed');
        await nextTicks(60);

        expect(original.drainPendingSignals('run-1', pubsub).map(entry => entry.contents)).toEqual([
          'follow-up',
          'later',
        ]);
        expect(original.drainPendingSignals('run-1', pubsub)).toEqual([]);
      } finally {
        recoveringSubscription.unsubscribe();
        originalSubscription.unsubscribe();
        third.end();
        original.resetForTests(pubsub);
        recovering.resetForTests(pubsub);
      }
    },
  );

  it.each(['observer', 'prior host', 'prior host (local)', 'sender', 'sender missing the admission'])(
    'keeps one forwarded input when the %s recovers the run',
    async role => {
      const pubsub = new LeasePubSub();
      const owner = new AgentThreadStreamRuntime();
      const successor = new AgentThreadStreamRuntime();
      const sentAtOwner = role === 'prior host (local)';
      const sender = sentAtOwner ? owner : role.startsWith('sender') ? successor : new AgentThreadStreamRuntime();
      let missedSource: string | undefined;
      if (role === 'sender missing the admission') {
        const publish = pubsub.publish.bind(pubsub);
        pubsub.publish = async (topic, event) => {
          if (event.data?.type === 'user-message-admitted' && !missedSource) {
            missedSource = event.data.sourceId;
            return;
          }
          return publish(topic, event);
        };
      }
      const target = { resourceId: 'generation-user', threadId: 'generation-thread' };
      const previous = controlledOutput('run-1');
      const running = controlledOutput('run-1');
      const next = controlledOutput('run-1');
      const observer = await successor.subscribeToThread(agent, target, pubsub);
      let lost = false;
      try {
        if (role.startsWith('prior host')) {
          await registerNonStrict(successor, previous.output, pubsub, { generation: 1 });
          previous.push(start);
          previous.push({ type: 'tool-call-suspended', payload: { toolCallId: 'question', toolName: 'askUser' } });
          await nextTicks(20);
          lapseSupersededLease(pubsub);
        }
        await owner.registerRun(agent, running.output, options, pubsub, {
          strict: true,
          generation: 2,
          ownershipLost: () => lost,
        });
        running.push(start);
        await nextTicks(20);
        expect(observer.activeRunId()).toBe('run-1');
        const signal = { id: 'follow-up-id', type: 'user-message' as const, contents: 'follow-up' };
        await sender.sendSignal(agent, signal, target, pubsub).accepted;
        await nextTicks(20);
        const admission = pubsub.deliveries.find(
          ({ event }) => event.data?.type === 'user-message-admitted' && event.data.signalId === signal.id,
        );
        if (sentAtOwner)
          expect(
            pubsub.deliveries.some(
              ({ event }) =>
                event.data?.type === 'signal-enqueued' && event.data.signal.id === signal.id && event.data.ownerQueued,
            ),
          ).toBe(true);
        else if (role === 'sender missing the admission') expect(missedSource).toBeDefined();
        else expect(admission?.event.data.admittedRunId).toBe('run-1');
        if (role.startsWith('sender')) {
          expect(() => sender.sendSignal(agent, { ...signal, contents: 'conflict' }, target, pubsub)).toThrow(
            'different payload',
          );
        }

        lost = true;
        lapseSupersededLease(pubsub);
        await successor.registerRun(agent, next.output, options, pubsub, { strict: true, generation: 3 });
        next.push(start);
        running.end('failed');
        await nextTicks(60);
        const forward = pubsub.deliveries.find(
          ({ event }) =>
            event.data?.type === 'signal-enqueued' &&
            event.data.signal.id === signal.id &&
            event.data.handoff &&
            (sentAtOwner || event.data.sourceId === (missedSource ?? admission?.event.data.sourceId)),
        );
        expect(forward).toBeDefined();
        await pubsub.redeliver(forward!.topic, forward!.event);
        await nextTicks(20);
        expect(successor.drainPendingSignals('run-1', pubsub).map(signal => signal.contents)).toEqual(['follow-up']);
      } finally {
        observer.unsubscribe();
        previous.end('suspended');
        next.end();
        owner.resetForTests(pubsub);
        successor.resetForTests(pubsub);
        if (sender !== successor && sender !== owner) sender.resetForTests(pubsub);
      }
    },
  );

  it.each([
    'custom\u0000retake\u000042',
    'custom\u0000retake',
    'mastra:thread-lease:{"runId":"other","generation":99}',
    'mastra:thread-lease:["other","retake","token"]',
    'mastra:thread-lease:["other","generation",99]',
    '雪["quoted",42]\\tail',
  ])('routes and fences recovered executions without restricting run ID %j', async runId => {
    const { pubsub, original, recovering, subscription, read } = await setup();
    const key = 'generation-user\u0000generation-thread';
    const a = controlledOutput(runId);
    const b = controlledOutput(runId);
    try {
      await original.registerRun(agent, a.output, options, pubsub, { strict: true, generation: 1 });
      expect(await original.isRunHoldingThreadLease(pubsub, runId, 'generation-thread', 'generation-user')).toBe(true);
      await recovering.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 2 });
      const successorOwner = await pubsub.getLeaseOwner(key);
      expect(successorOwner).toBe(`mastra:thread-lease:${JSON.stringify([runId, 'generation', 2])}`);
      await original.releaseDurableThreadLease(pubsub, runId, 'generation-thread', 'generation-user', 1);
      expect(await pubsub.getLeaseOwner(key)).toBe(successorOwner);
      expect(await recovering.renewDurableThreadLease(pubsub, runId, 'generation-thread', 'generation-user', 2)).toBe(
        true,
      );
      b.push(start);
      b.push(text('Recovered answer'));
      await vi.waitFor(() => expect(read.some(part => part.type === 'text-delta')).toBe(true));
      expect(subscription.activeRunId()).toBe(runId);
      expect(summarize(read)).toEqual(['start', 'text:Recovered answer']);
    } finally {
      a.end('failed');
      b.end();
      subscription.unsubscribe();
    }
  });

  it.each(['run', 'retake', 'generation', 'execution'] as const)(
    'routes an unqualified run whose literal ID resembles a %s token',
    async kind => {
      const runId = `mastra:thread-lease:${JSON.stringify(['other', kind, kind === 'run' ? null : kind === 'generation' ? 99 : 'token'])}`;
      const { pubsub, original, subscription, read } = await setup();
      const run = controlledOutput(runId);
      try {
        await original.registerRun(agent, run.output, options, pubsub, { strict: true });
        expect(await original.isRunHoldingThreadLease(pubsub, runId, 'generation-thread', 'generation-user')).toBe(
          true,
        );
        run.push(start);
        run.push(text('Literal run ID preserved'));
        await vi.waitFor(() => expect(read.some(part => part.type === 'text-delta')).toBe(true));
        expect(subscription.activeRunId()).toBe(runId);
        expect(summarize(read)).toEqual(['start', 'text:Literal run ID preserved']);
      } finally {
        run.end();
        subscription.unsubscribe();
      }
    },
  );

  it('ends the superseded execution for thread readers and drops what it still forwards', async () => {
    const { pubsub, original, recovering, subscription, read } = await setup();

    const a = controlledOutput('run-1');
    await registerNonStrict(original, a.output, pubsub, { generation: 1 });
    a.push(start);
    a.push(text('A-before-takeover '));
    await nextTicks(10);

    const b = controlledOutput('run-1');
    lapseSupersededLease(pubsub);
    await recovering.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 2 });
    b.push(start);
    b.push(text('B1 '));
    // The original caller's stream follows the run across the takeover, so its process re-broadcasts B's output.
    a.push(text('B1 '));
    b.push(text('B2'));
    a.push(text('B2'));
    b.push(finish);
    a.push(finish);
    b.end();
    a.end();

    await vi.waitFor(() => expect(read.some(part => part.type === 'finish')).toBe(true));
    await nextTicks(20);
    expect(summarize(read)).toEqual(['start', 'text:A-before-takeover ', 'start', 'text:B1 ', 'text:B2', 'finish']);
    subscription.unsubscribe();
  });

  it('moves thread readers on to the recovered execution when the original process died mid-run', async () => {
    const { pubsub, original, recovering, subscription, read } = await setup();

    const a = controlledOutput('run-1');
    await registerNonStrict(original, a.output, pubsub, { generation: 1 });
    a.push(start);
    a.push(text('A-partial '));
    await nextTicks(10);
    // The original process dies here: its output never ends.

    const b = controlledOutput('run-1');
    lapseSupersededLease(pubsub);
    await recovering.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 2 });
    b.push(start);
    b.push(text('B-answer'));
    b.push(finish);
    b.end();

    await vi.waitFor(() => expect(read.some(part => part.type === 'finish')).toBe(true));
    expect(summarize(read)).toEqual(['start', 'text:A-partial ', 'start', 'text:B-answer', 'finish']);
    subscription.unsubscribe();
  });

  it("keeps the recovered execution's thread lease when the superseded execution finishes", async () => {
    const { pubsub, original, recovering, subscription } = await setup();
    const key = 'generation-user\u0000generation-thread';

    const a = controlledOutput('run-1');
    await original.registerRun(agent, a.output, options, pubsub, { generation: 1 });
    const b = controlledOutput('run-1');
    await recovering.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 2 });
    const successorOwner = await pubsub.getLeaseOwner(key);

    a.end('failed');
    await nextTicks(30);

    try {
      expect(await pubsub.getLeaseOwner(key)).toBe(successorOwner);
      expect(await recovering.isRunHoldingThreadLease(pubsub, 'run-1', 'generation-thread', 'generation-user')).toBe(
        true,
      );
    } finally {
      b.end();
      subscription.unsubscribe();
    }
  });

  it.each(['after', 'before'] as const)(
    'drains a follow-up queued %s the recovery finished through an older execution that registered after it',
    async when => {
      const { pubsub, original, subscription } = await setup();
      const stream = vi.fn(async () => controlledOutput('drained').output);
      const streamingAgent = { ...agent, stream } as unknown as Agent<any, any, any, any>;
      const followUp = () =>
        original.sendSignal(
          streamingAgent,
          { type: 'user-message', contents: 'follow-up' },
          { runId: 'run-1', resourceId: 'generation-user', threadId: 'generation-thread' },
          pubsub,
        ).accepted;

      const b = controlledOutput('run-1');
      await original.registerRun(streamingAgent, b.output, options, pubsub, { strict: true, generation: 2 });
      const a = controlledOutput('run-1');
      await original.registerRun(streamingAgent, a.output, options, pubsub, { generation: 1 });
      if (when === 'before') await followUp();
      b.end();
      await nextTicks(30);
      if (when === 'after') await followUp();

      a.end('failed');
      await vi.waitFor(() => expect(stream).toHaveBeenCalledTimes(1));
      subscription.unsubscribe();
    },
  );

  it("keeps a recovery's thread lease when the superseded execution in the same process finishes", async () => {
    const { pubsub, original, subscription } = await setup();
    const key = 'generation-user\u0000generation-thread';

    const a = controlledOutput('run-1');
    await original.registerRun(agent, a.output, options, pubsub, { strict: true, generation: 1 });
    const b = controlledOutput('run-1');
    await original.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 2 });
    const successorOwner = await pubsub.getLeaseOwner(key);

    a.end('failed');
    await nextTicks(30);

    try {
      expect(await pubsub.getLeaseOwner(key)).toBe(successorOwner);
      expect(await original.isRunHoldingThreadLease(pubsub, 'run-1', 'generation-thread', 'generation-user')).toBe(
        true,
      );
    } finally {
      b.end();
      subscription.unsubscribe();
    }
  });

  it("keeps a recovery's thread lease when an older execution that registers after it in the same process finishes", async () => {
    const { pubsub, original, subscription } = await setup();
    const key = 'generation-user\u0000generation-thread';

    const b = controlledOutput('run-1');
    await original.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 2 });
    const successorOwner = await pubsub.getLeaseOwner(key);
    const a = controlledOutput('run-1');
    await original.registerRun(agent, a.output, options, pubsub, { generation: 1 });

    a.end('failed');
    await nextTicks(30);

    try {
      expect(await pubsub.getLeaseOwner(key)).toBe(successorOwner);
      expect(await original.isRunHoldingThreadLease(pubsub, 'run-1', 'generation-thread', 'generation-user')).toBe(
        true,
      );
    } finally {
      b.end();
      subscription.unsubscribe();
    }
  });

  it("keeps a recovery's thread lease when an older execution that registers after it finishes with a follow-up queued", async () => {
    const { pubsub, original, subscription } = await setup();
    const key = 'generation-user\u0000generation-thread';
    const stream = vi.fn();
    const streamingAgent = { ...agent, stream } as unknown as Agent<any, any, any, any>;

    const b = controlledOutput('run-1');
    await original.registerRun(streamingAgent, b.output, options, pubsub, { strict: true, generation: 2 });
    const successorOwner = await pubsub.getLeaseOwner(key);
    const a = controlledOutput('run-1');
    await original.registerRun(streamingAgent, a.output, options, pubsub, { generation: 1 });
    await original.sendSignal(
      streamingAgent,
      { type: 'user-message', contents: 'follow-up' },
      { runId: 'run-1', resourceId: 'generation-user', threadId: 'generation-thread' },
      pubsub,
    ).accepted;

    a.end('failed');
    await nextTicks(30);

    try {
      expect(await pubsub.getLeaseOwner(key)).toBe(successorOwner);
      expect(await original.isRunHoldingThreadLease(pubsub, 'run-1', 'generation-thread', 'generation-user')).toBe(
        true,
      );
      expect(stream).not.toHaveBeenCalled();
    } finally {
      b.end();
      subscription.unsubscribe();
    }
  });

  it('keeps a tool call in flight when the run moves its lease onto the generation it learned', async () => {
    const { pubsub, original, subscription } = await setup();
    const key = 'generation-user\u0000generation-thread';

    const a = controlledOutput('run-1');
    await original.registerRun(agent, a.output, options, pubsub, { strict: true });
    expect(await pubsub.getLeaseOwner(key)).toMatch(RUN_1_LEASE_OWNER);

    // Hold the next owner read, as a slow backend would, so the tool call's fence check spans the move.
    const read = Promise.withResolvers<void>();
    const getLeaseOwner = pubsub.getLeaseOwner.bind(pubsub);
    const held = vi.spyOn(pubsub, 'getLeaseOwner').mockImplementationOnce(async k => {
      await read.promise;
      return getLeaseOwner(k);
    });
    const toolCall = verifyRunLease('run-1');
    await vi.waitFor(() => expect(held).toHaveBeenCalled());
    held.mockRestore();

    const b = controlledOutput('run-1');
    await original.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 1 });
    expect(await pubsub.getLeaseOwner(key)).toBe(`mastra:thread-lease:${JSON.stringify(['run-1', 'generation', 1])}`);
    read.resolve();

    try {
      await expect(toolCall).resolves.toBeUndefined();
    } finally {
      a.end();
      b.end();
      subscription.unsubscribe();
    }
  });

  it("ignores a registration and parts from an older generation that arrive after a recovery's", async () => {
    const { pubsub, original, recovering, subscription, read } = await setup();

    const b = controlledOutput('run-1');
    lapseSupersededLease(pubsub);
    await recovering.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 2 });
    b.push(start);
    b.push(text('B-answer'));
    b.push(finish);
    b.end();
    await vi.waitFor(() => expect(read.some(part => part.type === 'finish')).toBe(true));

    const a = controlledOutput('run-1');
    await registerNonStrict(original, a.output, pubsub, { generation: 1 });
    a.push(start);
    a.push(text('stale'));
    a.push(finish);
    a.end();
    await nextTicks(30);

    expect(summarize(read)).toEqual(['start', 'text:B-answer', 'finish']);
    subscription.unsubscribe();
  });

  /** The thread topic and stream the superseded execution registered under generation 1. */
  const originalRegistration = (pubsub: LeasePubSub) => {
    const delivery = pubsub.deliveries.find(
      ({ event }) => event.data?.type === 'run-registered' && event.data.generation === 1,
    )!;
    return { topic: delivery.topic, streamId: delivery.event.data.streamId as string };
  };
  const publishTerminal = async (pubsub: LeasePubSub, data: (streamId: string) => Record<string, unknown>) => {
    const { topic, streamId } = originalRegistration(pubsub);
    await pubsub.publish(topic, { type: data(streamId).type, runId: 'run-1', data: data(streamId) });
  };

  it.each([
    [
      'run-aborted',
      (_a: ReturnType<typeof controlledOutput>, pubsub: LeasePubSub) =>
        publishTerminal(pubsub, streamId => ({ type: 'run-aborted', runId: 'run-1', streamId })),
    ],
    [
      'run-failed',
      (_a: ReturnType<typeof controlledOutput>, pubsub: LeasePubSub) =>
        publishTerminal(pubsub, streamId => ({
          type: 'run-failed',
          runId: 'run-1',
          streamId,
          error: 'ownership lost',
        })),
    ],
    ['run-completed', (a: ReturnType<typeof controlledOutput>) => a.end('failed')],
  ] as const)(
    'keeps the recovered stream going when the superseded execution ends with %s mid-recovery',
    async (terminal, endOriginal) => {
      const { pubsub, original, recovering, subscription, read } = await setup();

      const a = controlledOutput('run-1');
      await registerNonStrict(original, a.output, pubsub, { generation: 1 });
      a.push(start);
      a.push(text('A-partial '));
      await nextTicks(10);

      const b = controlledOutput('run-1');
      lapseSupersededLease(pubsub);
      await recovering.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 2 });
      b.push(start);
      b.push(text('B1 '));
      await vi.waitFor(() => expect(summarize(read)).toContain('text:B1 '));

      await endOriginal(a, pubsub);
      const { streamId } = originalRegistration(pubsub);
      await vi.waitFor(() =>
        expect(
          pubsub.deliveries.some(({ event }) => event.data?.type === terminal && event.data.streamId === streamId),
        ).toBe(true),
      );
      await nextTicks(30);

      b.push(text('B2'));
      b.push(finish);
      b.end();
      await vi.waitFor(() => expect(read.some(part => part.type === 'finish')).toBe(true));
      await nextTicks(20);
      expect(summarize(read)).toEqual(['start', 'text:A-partial ', 'start', 'text:B1 ', 'text:B2', 'finish']);
      subscription.unsubscribe();
    },
  );

  it('keeps a reader that joined after the recovery on the recovered stream when the superseded execution aborts', async () => {
    const { pubsub, original, recovering, join, subscription: earlyReader } = await setup();

    const a = controlledOutput('run-1');
    await registerNonStrict(original, a.output, pubsub, { generation: 1 });
    a.push(start);
    await nextTicks(10);
    const b = controlledOutput('run-1');
    lapseSupersededLease(pubsub);
    await recovering.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 2 });
    b.push(start);
    await nextTicks(10);

    // This reader never saw either registration, so it cannot know the original's stream was superseded.
    const { subscription, read } = await join();
    b.push(text('B1 '));
    await vi.waitFor(() => expect(summarize(read)).toContain('text:B1 '));

    await publishTerminal(pubsub, streamId => ({ type: 'run-aborted', runId: 'run-1', streamId }));
    await nextTicks(20);
    b.push(text('B2'));
    b.push(finish);
    b.end();
    await vi.waitFor(() => expect(read.some(part => part.type === 'finish')).toBe(true));
    await nextTicks(20);
    expect(summarize(read)).toEqual(['text:B1 ', 'text:B2', 'finish']);
    subscription.unsubscribe();
    earlyReader.unsubscribe();
  });

  it.each([
    ['nothing is queued', undefined],
    ['a follow-up was queued before the recovery', 'before'],
    ['a follow-up was queued after the recovery', 'after'],
  ] as const)('leaves the run to the recovery when the superseded execution ends and %s', async (_case, queued) => {
    const { pubsub, original, recovering, subscription } = await setup({ read: false });
    const threadKey = 'generation-user\u0000generation-thread';
    const queueFollowUp = () =>
      original.sendSignal(
        agent,
        { type: 'user-message', contents: 'follow-up' },
        { runId: 'run-1', resourceId: 'generation-user', threadId: 'generation-thread' },
        pubsub,
      ).accepted;

    let originalLost = false;
    const a = controlledOutput('run-1');
    await registerNonStrict(original, a.output, pubsub, {
      generation: 1,
      ownershipLost: () => originalLost,
    });
    a.push(start);
    await nextTicks(10);
    if (queued === 'before') await queueFollowUp();

    const b = controlledOutput('run-1');
    lapseSupersededLease(pubsub);
    await recovering.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 2 });
    b.push(start);
    if (queued === 'after') await queueFollowUp();
    await nextTicks(10);
    originalLost = true;
    a.end('failed');
    await nextTicks(40);

    // The recovery still holds the thread, and gets the follow-up exactly once.
    expect(await pubsub.getLeaseOwner(threadKey)).toEqual(runOneOwner(2));
    const other = controlledOutput('run-2');
    await expect(
      new AgentThreadStreamRuntime().registerRun(agent, other.output, options, pubsub, { strict: true }),
    ).rejects.toThrow(/run-1/);
    expect(recovering.drainPendingSignals('run-1', pubsub).map(signal => signal.contents)).toEqual(
      queued ? ['follow-up'] : [],
    );

    b.push(finish);
    b.end();
    await vi.waitFor(async () => expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined());
    subscription.unsubscribe();
  });

  describe.each<[string, (claim: number) => number | undefined]>([
    ['claim generations (storage-fenced run)', claim => claim],
    ['no claim generations (lease-fenced run)', () => undefined],
  ])('a follow-up queued before the execution lost the run, with %s', (_backend, generation) => {
    const threadKey = 'generation-user\u0000generation-thread';

    async function takeOver(successor: 'this process' | 'another process', registers: 'before' | 'after') {
      const { pubsub, original, recovering, subscription } = await setup({ read: false });
      const successorRuntime = successor === 'this process' ? original : recovering;

      let originalLost = false;
      const a = controlledOutput('run-1');
      await registerNonStrict(original, a.output, pubsub, {
        generation: generation(1),
        ownershipLost: () => originalLost,
      });
      a.push(start);
      await nextTicks(10);
      await original.sendSignal(
        agent,
        { type: 'user-message', contents: 'follow-up' },
        { runId: 'run-1', resourceId: 'generation-user', threadId: 'generation-thread' },
        pubsub,
      ).accepted;
      originalLost = true;

      const b = controlledOutput('run-1');
      const registerSuccessor = () => {
        lapseSupersededLease(pubsub);
        return successorRuntime.registerRun(agent, b.output, options, pubsub, {
          strict: true,
          generation: generation(2),
        });
      };
      if (registers === 'before') await registerSuccessor();
      a.end('failed');
      await nextTicks(40);
      if (registers === 'after') await registerSuccessor();
      b.push(start);
      await nextTicks(20);
      return { pubsub, successorRuntime, b, subscription };
    }

    it.each([
      ['this process', 'before'],
      ['this process', 'after'],
      ['another process', 'before'],
      ['another process', 'after'],
    ] as const)(
      'hands it to the execution in %s that registers the run %s the lost one ends',
      async (successor, registers) => {
        const { pubsub, successorRuntime, b, subscription } = await takeOver(successor, registers);

        expect(await pubsub.getLeaseOwner(threadKey)).toEqual(runOneOwner(generation(2)));
        expect(successorRuntime.drainPendingSignals('run-1', pubsub).map(signal => signal.contents)).toEqual([
          'follow-up',
        ]);

        b.push(finish);
        b.end();
        await vi.waitFor(async () => expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined());
        subscription.unsubscribe();
      },
    );

    it('starts an idle wake queued behind the lost execution once the execution in another process ends', async () => {
      const { pubsub, original, recovering, subscription } = await setup({ read: false });
      const woken: string[] = [];
      const other = {
        id: 'other-agent',
        getMemory: async () => undefined,
        stream: vi.fn(async (signal: any, streamOptions: any) => {
          woken.push(signal.contents);
          const c = controlledOutput(streamOptions.runId);
          c.end();
          return c.output;
        }),
      } as unknown as Agent<any, any, any, any>;

      let originalLost = false;
      const a = controlledOutput('run-1');
      await registerNonStrict(original, a.output, pubsub, {
        generation: generation(1),
        ownershipLost: () => originalLost,
      });
      a.push(start);
      await nextTicks(10);
      const queued = await original.sendSignal(
        other,
        { type: 'user-message', contents: 'wake later' },
        { resourceId: 'generation-user', threadId: 'generation-thread', ifIdle: { behavior: 'wake' } },
        pubsub,
      ).accepted;
      expect(queued.action).toBe('deliver');
      originalLost = true;

      const b = controlledOutput('run-1');
      lapseSupersededLease(pubsub);
      await recovering.registerRun(agent, b.output, options, pubsub, { strict: true, generation: generation(2) });
      a.end('failed');
      await nextTicks(40);
      b.push(start);
      await nextTicks(20);
      expect(woken).toEqual([]);

      b.push(finish);
      b.end();
      await vi.waitFor(() => expect(woken).toEqual(['wake later']));
      subscription.unsubscribe();
    });

    it.each(['before', 'after'] as const)(
      'keeps renewing the thread lease for an execution in this process that registers the run %s the lost one ends',
      async registers => {
        vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
        try {
          const { pubsub, b, subscription } = await takeOver('this process', registers);
          const renewLease = vi.spyOn(pubsub, 'renewLease');

          vi.advanceTimersByTime(15_000);
          expect(renewLease).toHaveBeenCalledWith(threadKey, runOneOwner(generation(2)), expect.any(Number));

          b.push(finish);
          b.end();
          await vi.waitFor(async () => expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined());
          subscription.unsubscribe();
        } finally {
          vi.useRealTimers();
        }
      },
    );

    it('does not mistake the registration of a process that drove the run earlier, replayed from the topic, for the one that takes it over', async () => {
      const crashed = new LeasePubSub();
      crashed.retain = true;
      const c = controlledOutput('run-1');
      await registerNonStrict(new AgentThreadStreamRuntime(), c.output, crashed, {
        generation: generation(1),
      });
      c.push(start);
      await nextTicks(10);

      // That process dies; this one recovers the run from the same stream backend and replays its registration.
      const pubsub = crashed.restart();
      const runtime = new AgentThreadStreamRuntime();
      let lost = false;
      const a = controlledOutput('run-1');
      await runtime.registerRun(agent, a.output, options, pubsub, {
        strict: true,
        generation: generation(2),
        ownershipLost: () => lost,
      });
      a.push(start);
      await nextTicks(10);
      await runtime.sendSignal(
        agent,
        { type: 'user-message', contents: 'follow-up' },
        { runId: 'run-1', resourceId: 'generation-user', threadId: 'generation-thread' },
        pubsub,
      ).accepted;
      lost = true;
      a.end('failed');
      await nextTicks(40);

      const b = controlledOutput('run-1');
      lapseSupersededLease(pubsub);
      await runtime.registerRun(agent, b.output, options, pubsub, { strict: true, generation: generation(3) });
      b.push(start);
      await nextTicks(20);
      expect(runtime.drainPendingSignals('run-1', pubsub).map(signal => signal.contents)).toEqual(['follow-up']);

      b.push(finish);
      b.end();
      await vi.waitFor(async () => expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined());
    });

    it('leaves them to the next run on the thread when the run never registers again', async () => {
      const { pubsub, original, subscription } = await setup({ read: false });
      let lost = false;
      const a = controlledOutput('run-1');
      await registerNonStrict(original, a.output, pubsub, {
        generation: generation(1),
        ownershipLost: () => lost,
      });
      a.push(start);
      await nextTicks(10);
      await original.sendSignal(
        agent,
        { type: 'user-message', contents: 'follow-up' },
        { runId: 'run-1', resourceId: 'generation-user', threadId: 'generation-thread' },
        pubsub,
      ).accepted;
      lost = true;
      a.end('failed');
      await nextTicks(40);

      // The execution that took the run over died before registering it; its thread lease lapses.
      expect(await pubsub.getLeaseOwner(threadKey)).toEqual(runOneOwner(generation(1)));
      pubsub.owners.delete(threadKey);

      const next = controlledOutput('run-2');
      await original.registerRun(agent, next.output, options, pubsub, { strict: true });
      next.push(start);
      await nextTicks(20);
      expect(original.drainPendingSignals('run-2', pubsub).map(signal => signal.contents)).toEqual(['follow-up']);

      next.push(finish);
      next.end();
      await vi.waitFor(async () => expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined());
      subscription.unsubscribe();
    });
  });

  it('keeps renewing the thread lease for a later registration of the run when an earlier renewal reports it gone', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    try {
      const { pubsub, original, subscription } = await setup({ read: false });
      const threadKey = 'generation-user\u0000generation-thread';
      let reportGone!: (renewed: boolean) => void;
      const renewLease = vi
        .spyOn(pubsub, 'renewLease')
        .mockImplementationOnce(() => new Promise<boolean>(resolve => (reportGone = resolve)));

      const a = controlledOutput('run-1');
      await registerNonStrict(original, a.output, pubsub);
      a.push(start);
      vi.advanceTimersByTime(15_000);
      expect(renewLease).toHaveBeenCalled();
      a.push(finish);
      a.end();
      await vi.waitFor(async () => expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined());

      const b = controlledOutput('run-1');
      await registerNonStrict(original, b.output, pubsub);
      b.push(start);
      reportGone(false);
      await nextTicks(10);
      renewLease.mockClear();
      vi.advanceTimersByTime(15_000);
      expect(renewLease).toHaveBeenCalledWith(threadKey, expect.stringMatching(RUN_1_LEASE_OWNER), expect.any(Number));

      b.push(finish);
      b.end();
      await vi.waitFor(async () => expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined());
      subscription.unsubscribe();
    } finally {
      vi.useRealTimers();
    }
  });

  it('stops renewing the thread lease once the execution lost its claim, so a recovery can take the thread over', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    try {
      const { pubsub, original, recovering, subscription } = await setup({ read: false });
      const renewLease = vi.spyOn(pubsub, 'renewLease');
      let lost = false;
      const a = controlledOutput('run-1');
      await registerNonStrict(original, a.output, pubsub, { generation: 1, ownershipLost: () => lost });
      a.push(start);
      vi.advanceTimersByTime(15_000);
      expect(renewLease).toHaveBeenCalled();

      // Fork (PF-5928): the superseded execution is still alive, but its claim moved on.
      lost = true;
      renewLease.mockClear();
      vi.advanceTimersByTime(30_000);
      expect(renewLease).not.toHaveBeenCalled();

      lapseSupersededLease(pubsub);
      const b = controlledOutput('run-1');
      await recovering.registerRun(agent, b.output, options, pubsub, { strict: true, generation: 2 });
      b.push(start);
      b.push(finish);
      b.end();
      a.end('failed');
      subscription.unsubscribe();
    } finally {
      vi.useRealTimers();
    }
  });

  it('keeps a suspended half readable when another process resumes the run under a later generation', async () => {
    // The reader starts only after the resume registers, so the suspended half is still unread.
    const { pubsub, original, recovering, subscription, read, startReader } = await setup({ read: false });

    const a = controlledOutput('run-1');
    await registerNonStrict(original, a.output, pubsub, { generation: 1 });
    a.push(start);
    a.push(text('A-before-suspend'));
    a.end('suspended');
    await nextTicks(10);

    const b = controlledOutput('run-1');
    await registerNonStrict(recovering, b.output, pubsub, { generation: 2 });
    b.push(start);
    b.push(text('B-resumed'));
    b.push(finish);
    b.end();
    await nextTicks(10);

    startReader();
    await vi.waitFor(() => expect(read.some(part => part.type === 'finish')).toBe(true));
    expect(summarize(read)).toEqual(['start', 'text:A-before-suspend', 'start', 'text:B-resumed', 'finish']);
    subscription.unsubscribe();
  });
});

/** Once cut, the run's renewals hang, as they do while a process stalls, so its lease lapses here. */
class StallingLeasePubSub extends LeasePubSub {
  cut = false;
  override async renewLease(key: string, owner: string): Promise<boolean> {
    if (this.cut) await new Promise(() => {});
    return super.renewLease(key, owner);
  }
}

const lateAgent = { id: 'late-generation-agent', getMemory: async () => undefined } as unknown as Agent<
  any,
  any,
  any,
  any
>;
const lateOptions = { memory: { thread: 'late-generation-thread', resource: 'late-generation-user' } } as any;
const lateKey = 'late-generation-user\u0000late-generation-thread';

describe('thread stream: a durable run whose claim generation arrives after it took the thread lease', () => {
  it('keeps the owner it took the lease with through renewal, fence and retake', async () => {
    const pubsub = new StallingLeasePubSub();
    const runtime = new AgentThreadStreamRuntime();
    const runId = 'late-generation-run';
    const makeStream = () =>
      createDurableAgentStream({
        pubsub,
        runId,
        messageId: crypto.randomUUID(),
        model: { modelId: 'mock', provider: 'mock', version: 'v3' },
      });

    const first = makeStream();
    await first.ready;
    await runtime.registerRun(lateAgent, first.output, lateOptions, pubsub, { continuation: 'across-suspension' });
    expect(await pubsub.getLeaseOwner(lateKey)).toBe(runId);

    await emitChunkEvent(pubsub, runId, {
      type: 'tool-call-approval',
      payload: { toolCallId: 'call-1', toolName: 'one', args: {} },
      runId,
      from: 'AGENT',
    } as any);
    await vi.waitFor(() => expect(first.output.status).toBe('suspended'));

    // The resume learns the claim's generation only now, after the lease was taken under the bare run id.
    const resumed = makeStream();
    await resumed.ready;
    expect(
      runtime.continueRun(lateAgent, resumed.output, { ...lateOptions, toolCallId: 'call-1' } as any, pubsub, {
        generation: 1,
      }),
    ).toBe(true);

    // The run's renewals stall past the lease deadline, so it takes the thread back. Nobody else holds it.
    pubsub.cut = true;
    await new Promise(resolve => setTimeout(resolve, 600));
    pubsub.cut = false;
    await new Promise(resolve => setTimeout(resolve, 300));

    await expect(verifyRunLease(runId)).resolves.toBeUndefined();
    expect(await pubsub.getLeaseOwner(lateKey)).toBe(runId);
    expect(
      await runtime.isRunHoldingThreadLease(pubsub, runId, lateOptions.memory.thread, lateOptions.memory.resource),
    ).toBe(true);

    await emitFinishEvent(pubsub, runId, {
      output: { text: 'answer', steps: [] },
      stepResult: { reason: 'stop' },
    } as any);
    await vi.waitFor(async () => expect(await pubsub.getLeaseOwner(lateKey)).toBeUndefined());
  });

  it("preserves a successor generation's suspended tool approval when its predecessor finishes", async () => {
    const { pubsub, original, subscription } = await setup();

    const gen1 = controlledOutput('run-1');
    await original.registerRun(agent, gen1.output, options, pubsub, { strict: true, generation: 1 });

    // Generation 2 replaces generation 1 on the same runId and parks on a tool approval before generation 1 ends.
    lapseSupersededLease(pubsub);
    const gen2 = controlledOutput('run-1');
    await original.registerRun(agent, gen2.output, options, pubsub, { strict: true, generation: 2 });
    gen2.push(start);
    gen2.push({
      type: 'tool-call-approval',
      payload: { toolCallId: 'call-gen-2', toolName: 'approveMe', args: {} },
      runId: 'run-1',
    });
    gen2.end('suspended');
    await vi.waitFor(() => expect(original.isSuspendedToolCall('run-1', 'call-gen-2', pubsub)).toBe(true));

    // Generation 1 finishing afterward must not clear generation 2's suspended tool call.
    gen1.end('failed');
    await nextTicks(30);

    try {
      expect(original.isSuspendedToolCall('run-1', 'call-gen-2', pubsub)).toBe(true);
    } finally {
      subscription.unsubscribe();
    }
  });
});
