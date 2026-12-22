/**
 * Tests for the cross-process workflow event guard in the push-subscription
 * callback inside `startWorkers()`.
 *
 * When two Mastra instances share a push-only pubsub (mimicking Unix socket
 * IPC between mc processes), events for internal workflows (execution-workflow,
 * agentic-loop) registered on one instance must NOT be processed by the other.
 * Without the guard the WEP would call errorWorkflow() → publish workflow.fail
 * → processWorkflowFail → workflows-finish, erroneously terminating the
 * correct instance's run.
 */
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';

import { Agent } from '../agent';
import { InMemoryServerCache } from '../cache/inmemory';
import { CachingPubSub } from '../events/caching-pubsub';
import { EventEmitterPubSub } from '../events/event-emitter';
import type { PubSubDeliveryMode } from '../events/pubsub';
import type { Event } from '../events/types';
import { UnixSocketPubSub } from '../events/unix-socket-pubsub';
import { Mastra } from '../mastra';
import { MockStore } from '../storage/mock';
import { createStep, createWorkflow } from '../workflows/evented';

/** Push-only wrapper — mimics mc's SignalsPubSub delivery semantics. */
class PushOnlyPubSub extends EventEmitterPubSub {
  override get supportedModes(): ReadonlyArray<PubSubDeliveryMode> {
    return ['push'];
  }
}

function makeStartEvent(workflowId: string, runId: string, internal = true): Event {
  return {
    type: 'workflow.start',
    runId,
    data: {
      workflowId,
      runId,
      executionGeneration: `cross-process-generation:${workflowId}:${runId}`,
      executionPath: [0],
      stepResults: {},
      prevResult: { status: 'success', output: {} },
      activeSteps: {},
      requestContext: {},
      ...(internal ? { __mastraInternalWorkflow: true } : {}),
    },
  } as Event;
}

function makeNoopWorkflow(id: string) {
  const wf = createWorkflow({
    id,
    inputSchema: z.object({}),
    outputSchema: z.object({}),
  });
  wf.then(
    createStep({
      id: 'noop',
      inputSchema: z.object({}),
      outputSchema: z.object({}),
      execute: async () => ({}),
    }) as any,
  ).commit();
  return wf;
}

describe('cross-process workflow event guard', () => {
  it('registers real agent execution and loop workflows without test-only ownership setup', async () => {
    const agent = new Agent({
      id: 'owned-agent',
      name: 'Owned agent',
      instructions: 'Reply briefly.',
      model: new MockLanguageModelV2({
        doGenerate: async () => ({
          content: [{ type: 'text', text: 'owned' }],
          finishReason: 'stop',
          usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
          warnings: [],
        }),
      }),
    });
    const mastra = new Mastra({
      logger: false,
      storage: new MockStore(),
      pubsub: new PushOnlyPubSub(),
      agents: { ownedAgent: agent },
    });
    const register = vi.spyOn(mastra, '__registerInternalWorkflow');
    const unregister = vi.spyOn(mastra, '__unregisterInternalWorkflow');

    await mastra.startWorkers();
    await mastra.getAgent('ownedAgent').generate('hello');

    expect(register.mock.calls.some(([workflow, runId]) => workflow.id === 'execution-workflow' && !!runId)).toBe(true);
    expect(register.mock.calls.some(([workflow, runId]) => workflow.id === 'agentic-loop' && !!runId)).toBe(true);
    expect(unregister.mock.calls.some(([workflowId]) => workflowId === 'execution-workflow')).toBe(true);
    expect(unregister.mock.calls.some(([workflowId]) => workflowId === 'agentic-loop')).toBe(true);
    await mastra.shutdown();
  });

  // Instances on a push-only pubsub consume `workflows` in one group, so each
  // event reaches one of them. These cases make the non-owning instance the
  // only consumer, so the event lands on it the way it would in a process
  // that does not own the run.
  it('skips events for internal workflows not owned by this instance', async () => {
    const sharedPubSub = new PushOnlyPubSub();

    // Instance A: owns the internal workflow but consumes no events here
    const mastraA = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: {} as any,
      pubsub: sharedPubSub,
    });

    // Instance B: does NOT own the workflow — simulates a different process
    const mastraB = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: {} as any,
      pubsub: sharedPubSub,
    });

    mastraA.__registerInternalWorkflow(makeNoopWorkflow('execution-workflow') as any, 'run-1');

    await mastraB.startWorkers();

    const spyB = vi.spyOn(mastraB, 'handleWorkflowEvent');

    await sharedPubSub.publish('workflows', makeStartEvent('execution-workflow', 'run-1'));
    // Allow async event processing to settle
    await new Promise(r => setTimeout(r, 50));
    // Instance B should NOT process any events (guard skips all of them)
    expect(spyB).not.toHaveBeenCalled();

    await mastraA.shutdown();
    await mastraB.shutdown();
  });

  it('handles each event for a public workflow on one instance only', async () => {
    const sharedPubSub = new PushOnlyPubSub();

    const publicWf = makeNoopWorkflow('my-public-workflow');

    // Both instances register the same public workflow
    const mastraA = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: { myWorkflow: publicWf } as any,
      pubsub: sharedPubSub,
    });
    const mastraB = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: { myWorkflow: publicWf } as any,
      pubsub: sharedPubSub,
    });

    await mastraA.startWorkers();
    await mastraB.startWorkers();

    const spyA = vi.spyOn(mastraA, 'handleWorkflowEvent');
    const spyB = vi.spyOn(mastraB, 'handleWorkflowEvent');
    const handled = () => [...spyA.mock.calls, ...spyB.mock.calls].map(([event]) => event as Event);

    await sharedPubSub.publish('workflows', makeStartEvent('my-public-workflow', 'run-pub', false));
    await vi.waitFor(() => expect(handled().some(e => e.type === 'workflow.end' && e.runId === 'run-pub')).toBe(true), {
      timeout: 2000,
      interval: 10,
    });

    expect(handled().filter(e => e.type === 'workflow.start')).toHaveLength(1);
    const ids = handled().map(e => e.id);
    expect(new Set(ids).size).toBe(ids.length);

    await mastraA.shutdown();
    await mastraB.shutdown();
  });

  it('still processes nested events whose public root is registered on each instance', async () => {
    const sharedPubSub = new PushOnlyPubSub();
    const mastraA = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: { publicRoot: makeNoopWorkflow('public-root') } as any,
      pubsub: sharedPubSub,
    });
    const mastraB = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: { publicRoot: makeNoopWorkflow('public-root') } as any,
      pubsub: sharedPubSub,
    });
    await mastraA.startWorkers();
    await mastraB.startWorkers();
    const spyA = vi.spyOn(mastraA, 'handleWorkflowEvent');
    const spyB = vi.spyOn(mastraB, 'handleWorkflowEvent');

    await sharedPubSub.publish('workflows', {
      ...makeStartEvent('nested-child', 'nested-run', false),
      data: {
        ...makeStartEvent('nested-child', 'nested-run', false).data,
        parentWorkflow: {
          workflowId: 'public-root',
          runId: 'public-run',
          executionPath: [0],
          stepResults: {},
          stepGraph: [],
        },
      },
    } as Event);

    await vi.waitFor(() => {
      expect(spyA).toHaveBeenCalled();
      expect(spyB).toHaveBeenCalled();
    });
    await mastraA.shutdown();
    await mastraB.shutdown();
  });

  it('does not produce workflow.fail when only one instance owns the internal workflow', async () => {
    const sharedPubSub = new PushOnlyPubSub();

    const mastraOwner = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: {} as any,
      pubsub: sharedPubSub,
    });
    const mastraOther = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: {} as any,
      pubsub: sharedPubSub,
    });

    mastraOwner.__registerInternalWorkflow(makeNoopWorkflow('execution-workflow') as any, 'run-2');

    await mastraOther.startWorkers();

    // Collect all workflow.fail events on the shared pubsub
    const failEvents: Event[] = [];
    await sharedPubSub.subscribe('workflows', async event => {
      if (event.type === 'workflow.fail') failEvents.push(event);
    });

    await sharedPubSub.publish('workflows', makeStartEvent('execution-workflow', 'run-2'));
    // Allow async event processing to settle
    await new Promise(r => setTimeout(r, 50));
    // The non-owning instance should NOT have caused a workflow.fail
    expect(failEvents).toHaveLength(0);

    await mastraOwner.shutdown();
    await mastraOther.shutdown();
  });

  it('skips nested workflow events whose root parent belongs to a different instance', async () => {
    const sharedPubSub = new PushOnlyPubSub();

    const mastraOwner = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: {} as any,
      pubsub: sharedPubSub,
    });
    const mastraOther = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: {} as any,
      pubsub: sharedPubSub,
    });

    mastraOwner.__registerInternalWorkflow(makeNoopWorkflow('execution-workflow') as any, 'run-owner');

    await mastraOther.startWorkers();

    const spyOther = vi.spyOn(mastraOther, 'handleWorkflowEvent');

    // Simulate a nested workflow event (agentic-loop inside execution-workflow)
    // whose root parentWorkflow points to owner's execution-workflow run.
    const nestedEvent: Event = {
      type: 'workflow.step.run',
      runId: 'nested-run-1',
      data: {
        workflowId: 'agentic-loop',
        runId: 'nested-run-1',
        executionPath: [0],
        stepResults: {},
        prevResult: { status: 'success', output: {} },
        activeSteps: {},
        requestContext: {},
        __mastraInternalWorkflow: true,
        parentWorkflow: {
          workflowId: 'execution-workflow',
          runId: 'run-owner',
          executionPath: [0],
          stepResults: {},
          resume: false,
          stepId: 'stream',
        },
      },
    } as Event;

    await sharedPubSub.publish('workflows', nestedEvent);
    // Allow async event processing to settle
    await new Promise(r => setTimeout(r, 50));
    // The non-owning instance must NOT process nested events
    expect(spyOther).not.toHaveBeenCalled();

    await mastraOwner.shutdown();
    await mastraOther.shutdown();
  });

  it('skips events where runId does not match any registered internal workflow', async () => {
    const sharedPubSub = new PushOnlyPubSub();

    const mastra = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: {} as any,
      pubsub: sharedPubSub,
    });

    mastra.__registerInternalWorkflow(makeNoopWorkflow('execution-workflow') as any, 'run-A');

    await mastra.startWorkers();

    const spy = vi.spyOn(mastra, 'handleWorkflowEvent');

    // Event for run-A: should be processed (owned). Wait for the terminal
    // workflow.end event so all cascading events have been delivered before
    // we clear the spy for the second assertion.
    await sharedPubSub.publish('workflows', makeStartEvent('execution-workflow', 'run-A'));
    await vi.waitFor(
      () => {
        const calls = spy.mock.calls.flat();
        expect(calls.some((c: any) => c?.type === 'workflow.end' && c?.data?.runId === 'run-A')).toBe(true);
      },
      { timeout: 2000, interval: 10 },
    );

    spy.mockClear();

    // Event for run-B: should be skipped (not owned — different runId)
    await sharedPubSub.publish('workflows', makeStartEvent('execution-workflow', 'run-B'));
    // Allow async event processing to settle
    await new Promise(r => setTimeout(r, 100));
    expect(spy).not.toHaveBeenCalled();

    await mastra.shutdown();
  });

  it('logs only structural ownership fields when a foreign event is skipped', async () => {
    const sharedPubSub = new PushOnlyPubSub();
    const debug = vi.fn();
    const mastra = new Mastra({
      logger: {
        debug,
        info: vi.fn(),
        warn: vi.fn(),
        error: vi.fn(),
        trackException: vi.fn(),
      } as any,
      storage: new MockStore(),
      workflows: {} as any,
      pubsub: sharedPubSub,
    });
    await mastra.startWorkers();
    const event = makeStartEvent('foreign-workflow', 'foreign-run');
    (event.data as Record<string, unknown>).payload = { secret: 'must-not-enter-logs' };

    await sharedPubSub.publish('workflows', event);

    await vi.waitFor(() => {
      expect(debug).toHaveBeenCalledWith('Skipping workflow event not owned by this Mastra instance', {
        workflowId: 'foreign-workflow',
        eventType: 'workflow.start',
        ownership: 'foreign',
      });
    });
    expect(JSON.stringify(debug.mock.calls)).not.toContain('must-not-enter-logs');
    await mastra.shutdown();
  });
});

/**
 * Tests for the `mastra.pubsub` proxy's `localOnly` tagging logic. The proxy
 * decides which publishes can short-circuit the broker round-trip because
 * only the publishing process consumes them. Getting this wrong causes
 * cumulative `workflow.step.end` payloads (often 9 MB+) to be serialised
 * across the unix socket on every event — manifesting as ECANCELED,
 * `condition is not a function`, or missing `getFullOutput`.
 */
describe('mastra.pubsub proxy localOnly tagging', () => {
  /**
   * Wraps an EventEmitterPubSub so we can assert which calls received
   * `localOnly: true` in their options.
   */
  class RecordingPushOnlyPubSub extends PushOnlyPubSub {
    calls: Array<{ topic: string; event: Event; localOnly: boolean }> = [];
    override async publish(
      topic: string,
      event: Omit<Event, 'id' | 'createdAt'>,
      options?: { localOnly?: boolean },
    ): Promise<void> {
      this.calls.push({ topic, event: event as Event, localOnly: Boolean(options?.localOnly) });
      await super.publish(topic, event, options);
    }
  }

  class RecordingUnixSocketPubSub extends UnixSocketPubSub {
    calls: Array<{ topic: string; event: Event; localOnly: boolean }> = [];

    override async publish(
      topic: string,
      event: Omit<Event, 'id' | 'createdAt'>,
      options?: { localOnly?: boolean },
    ): Promise<void> {
      this.calls.push({ topic, event: event as Event, localOnly: Boolean(options?.localOnly) });
      await super.publish(topic, event, options);
    }
  }

  async function waitForHandledEvent(
    spy: ReturnType<typeof vi.spyOn>,
    type: Event['type'],
    runId: string,
  ): Promise<void> {
    let result: Promise<unknown> | undefined;
    await vi.waitFor(() => {
      const index = spy.mock.calls.findIndex(
        ([event]) => (event as Event).type === type && (event as Event).runId === runId,
      );
      expect(index).toBeGreaterThanOrEqual(0);
      result = spy.mock.results[index]?.value as Promise<unknown> | undefined;
      expect(result).toBeDefined();
    });
    await result;
  }

  /**
   * Fork (PF-2007): a cancel or a failure is announced only once the run's stored row admits it, so
   * these cases store the running row a started run has.
   */
  async function storeRunningRun(mastra: Mastra, workflowId: string, runId: string): Promise<void> {
    const workflows = await mastra.getStorage()!.getStore('workflows');
    await workflows!.persistWorkflowSnapshot({
      workflowName: workflowId,
      runId,
      snapshot: {
        runId,
        status: 'running',
        executionGeneration: makeStartEvent(workflowId, runId).data.executionGeneration,
        value: {},
        context: {},
        serializedStepGraph: [],
        activePaths: [],
        activeStepsPath: {},
        suspendedPaths: {},
        resumeLabels: {},
        waitingPaths: {},
        timestamp: Date.now(),
      },
    });
  }

  function makeStepRunEvent(
    workflowId: string,
    runId: string,
    parentWorkflow?: { workflowId: string; runId: string; parentWorkflow?: unknown },
  ): Omit<Event, 'id' | 'createdAt'> {
    return {
      type: 'workflow.step.run',
      runId,
      data: {
        workflowId,
        runId,
        executionPath: [0],
        stepResults: {},
        prevResult: { status: 'success', output: {} },
        activeSteps: {},
        requestContext: {},
        ...(parentWorkflow ? { parentWorkflow } : {}),
      },
    } as Event;
  }

  it('tags internal workflow publishes as localOnly', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('execution-workflow') as any, 'run-1');

    await mastra.pubsub.publish('workflows', makeStartEvent('execution-workflow', 'run-1'));

    expect(pubsub.calls).toHaveLength(1);
    expect(pubsub.calls[0]).toMatchObject({ topic: 'workflows', localOnly: true });
    await mastra.shutdown();
  });

  it('runs internal agent workflows through explicit durable localOnly passthrough', async () => {
    const cache = new InMemoryServerCache();
    Object.defineProperty(cache, 'indexedLogScope', { value: 'durable' });
    const append = vi.spyOn(cache, 'appendIndexedLogEntry');
    const pubsub = new CachingPubSub(new EventEmitterPubSub(), cache, {
      indexedReplay: { retentionMs: 60_000, maxEvents: 100 },
      durableLocalOnly: 'passthrough',
    });
    const agent = new Agent({
      id: 'durable-local-agent',
      name: 'Durable local agent',
      instructions: 'Reply briefly.',
      model: new MockLanguageModelV2({
        doGenerate: async () => ({
          content: [{ type: 'text', text: 'durable local reply' }],
          finishReason: 'stop',
          usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
          warnings: [],
        }),
      }),
    });
    const mastra = new Mastra({
      logger: false,
      storage: new MockStore(),
      pubsub,
      agents: { durableLocalAgent: agent },
    });

    try {
      await mastra.startWorkers();
      await expect(mastra.getAgent('durableLocalAgent').generate('hello')).resolves.toMatchObject({
        text: 'durable local reply',
      });

      const retainedKeys = append.mock.calls.map(([key]) => key);
      expect(retainedKeys.some(key => key.includes('workflow.lifecycle.v1.'))).toBe(true);
      expect(
        retainedKeys.some(
          key =>
            key.includes('pubsub:workflows:indexed-log') ||
            key.includes('pubsub:workflows-finish:indexed-log') ||
            key.includes('pubsub:workflow.events.v2.'),
        ),
      ).toBe(false);
    } finally {
      await mastra.shutdown();
    }
  });

  it('does NOT tag publishes for workflows owned by no one as localOnly', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });

    await mastra.pubsub.publish('workflows', makeStartEvent('foreign-workflow', 'run-foreign'));

    expect(pubsub.calls).toHaveLength(1);
    expect(pubsub.calls[0]!.localOnly).toBe(false);
    await mastra.shutdown();
  });

  it('walks parentWorkflow chain so nested workflow events inherit the root owner', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    // Owner registers the root agentic-loop run.
    mastra.__registerInternalWorkflow(makeNoopWorkflow('agentic-loop') as any, 'root-run');

    // The nested `executionWorkflow` step is NOT registered itself, but its
    // parent chain points to the registered agentic-loop.
    const nestedEvent = makeStepRunEvent('executionWorkflow', 'nested-run', {
      workflowId: 'agentic-loop',
      runId: 'root-run',
    });
    await mastra.pubsub.publish('workflows', nestedEvent);

    expect(pubsub.calls).toHaveLength(1);
    expect(pubsub.calls[0]!.localOnly).toBe(true);

    await mastra.shutdown();
  });

  it('walks parentWorkflow chain across multiple levels of nesting', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('execution-workflow') as any, 'root-run');

    const deeplyNested = makeStepRunEvent('innerWorkflow', 'inner-run', {
      workflowId: 'agentic-loop',
      runId: 'middle-run',
      parentWorkflow: {
        workflowId: 'execution-workflow',
        runId: 'root-run',
      },
    });
    await mastra.pubsub.publish('workflows', deeplyNested);

    expect(pubsub.calls[0]!.localOnly).toBe(true);

    await mastra.shutdown();
  });

  it('tags scheduler-spawned background workflow events as localOnly', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });

    const schedRunId = 'sched___mastra_notification_dispatch_1781099940000';
    await mastra.pubsub.publish('workflows', makeStartEvent('__mastra_notification_dispatcher', schedRunId, false));

    expect(pubsub.calls[0]!.localOnly).toBe(true);
    await mastra.shutdown();
  });

  it('keeps real scheduled public workflow starts portable', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const storage = new MockStore();
    const mastra = new Mastra({
      logger: false,
      storage,
      workflows: { scheduled: makeNoopWorkflow('scheduled') } as any,
      scheduler: { enabled: true, tickIntervalMs: 600_000 },
      pubsub,
    });
    await mastra.startWorkers();
    await vi.waitFor(() => expect(mastra.scheduler).toBeDefined());
    const schedules = (await storage.getStore('schedules'))!;
    const now = Date.now();
    await schedules.createSchedule({
      id: 'real-scheduler-route',
      target: { type: 'workflow', workflowId: 'scheduled' },
      cron: '0 0 1 1 *',
      status: 'active',
      nextFireAt: now - 1,
      createdAt: now,
      updatedAt: now,
    });

    await mastra.scheduler!.tick();
    // This process runs the fire itself, so its start stays local (#19169); the run's other events are portable.
    await vi.waitFor(() =>
      expect(pubsub.calls).toContainEqual(expect.objectContaining({ topic: 'workflows', localOnly: false })),
    );
    await mastra.shutdown();
  });

  it('keeps public workflow stream events portable', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });

    await mastra.pubsub.publish('workflow.events.v2.run-xyz', {
      type: 'watch',
      runId: 'run-xyz',
      data: { chunk: 'whatever' },
    } as unknown as Event);

    expect(pubsub.calls[0]!.localOnly).toBe(false);
    await mastra.shutdown();
  });

  it('tags stream events for owned internal runs as localOnly', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('agentic-loop') as any, 'run-xyz');

    await mastra.pubsub.publish('workflow.events.v2.run-xyz', {
      type: 'watch',
      runId: 'run-xyz',
      data: { chunk: 'whatever' },
    } as unknown as Event);

    expect(pubsub.calls[0]!.localOnly).toBe(true);

    await mastra.shutdown();
  });

  it('keeps streams local for unscoped and parent-owned internal runs', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('__background-task') as any);
    mastra.__registerInternalWorkflow(makeNoopWorkflow('agentic-loop') as any, 'root-run');

    await mastra.pubsub.publish('workflows', makeStartEvent('__background-task', 'task-run'));
    await mastra.pubsub.publish(
      'workflows',
      makeStepRunEvent('nested-internal', 'nested-run', { workflowId: 'agentic-loop', runId: 'root-run' }),
    );
    await mastra.pubsub.publish('workflow.events.v2.task-run', {
      type: 'watch',
      runId: 'task-run',
      data: { chunk: 'task' },
    } as unknown as Event);
    await mastra.pubsub.publish('workflow.events.v2.nested-run', {
      type: 'watch',
      runId: 'nested-run',
      data: { chunk: 'nested' },
    } as unknown as Event);

    const streamCalls = pubsub.calls.filter(call => call.topic.startsWith('workflow.events.v2.'));
    expect(streamCalls).toHaveLength(2);
    expect(streamCalls.every(call => call.localOnly)).toBe(true);

    await mastra.shutdown();
  });

  it('tags workflows-finish events for owned runs as localOnly', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('execution-workflow') as any, 'run-finish');

    await mastra.pubsub.publish('workflows-finish', {
      type: 'workflow.end',
      runId: 'run-finish',
      data: { workflowId: 'execution-workflow', runId: 'run-finish' },
    } as Event);

    expect(pubsub.calls[0]!.localOnly).toBe(true);

    await mastra.pubsub.publish('workflow.events.v2.run-finish', {
      type: 'watch',
      runId: 'run-finish',
      data: { type: 'late-before-semantic-completion' },
    } as unknown as Event);
    expect(pubsub.calls[1]!.localOnly).toBe(true);
    await mastra.shutdown();
  });

  it.each([
    ['first', 'second'],
    ['second', 'first'],
  ])('keeps a shared run local after unregistering %s until %s also unregisters', async (firstId, secondId) => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow(firstId) as any, 'shared-run');
    mastra.__registerInternalWorkflow(makeNoopWorkflow(secondId) as any, 'shared-run');

    mastra.__unregisterInternalWorkflow(firstId, 'shared-run');
    await mastra.pubsub.publish('workflow.events.v2.shared-run', {
      type: 'watch',
      runId: 'shared-run',
      data: { type: 'still-owned' },
    } as unknown as Event);
    expect(pubsub.calls.at(-1)!.localOnly).toBe(true);

    mastra.__unregisterInternalWorkflow(secondId, 'shared-run');
    await mastra.pubsub.publish('workflow.events.v2.shared-run', {
      type: 'watch',
      runId: 'shared-run',
      data: { type: 'released' },
    } as unknown as Event);
    expect(pubsub.calls.at(-1)!.localOnly).toBe(false);
    await mastra.shutdown();
  });

  it('keeps a still-active internal run local beyond the former registration-age TTL', async () => {
    vi.useFakeTimers();
    try {
      const pubsub = new RecordingPushOnlyPubSub();
      const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
      mastra.__registerInternalWorkflow(makeNoopWorkflow('long-running') as any, 'long-run');

      vi.advanceTimersByTime(30 * 60 * 1000 + 1);
      mastra.__registerInternalWorkflow(makeNoopWorkflow('unrelated') as any, 'other-run');
      await mastra.pubsub.publish('workflow.events.v2.long-run', {
        type: 'watch',
        runId: 'long-run',
        data: { type: 'still-active' },
      } as unknown as Event);

      expect(pubsub.calls.at(-1)!.localOnly).toBe(true);
      expect(mastra.__hasInternalWorkflow('long-running', 'long-run')).toBe(true);
      await mastra.shutdown();
    } finally {
      vi.useRealTimers();
    }
  });

  it('keeps cancel output local until semantic end handling completes, then releases the run', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('cancel-workflow') as any, 'cancel-run');
    await storeRunningRun(mastra, 'cancel-workflow', 'cancel-run');
    await mastra.startWorkers();
    const handle = vi.spyOn(mastra, 'handleWorkflowEvent');

    await mastra.pubsub.publish('workflows', {
      ...makeStartEvent('cancel-workflow', 'cancel-run'),
      type: 'workflow.cancel',
    } as Event);
    await waitForHandledEvent(handle, 'workflow.end', 'cancel-run');

    const internalCalls = pubsub.calls.filter(call =>
      ['workflows', 'workflows-finish', 'workflow.events.v2.cancel-run'].includes(call.topic),
    );
    expect(internalCalls.some(call => call.topic === 'workflow.events.v2.cancel-run')).toBe(true);
    expect(internalCalls.some(call => call.topic === 'workflows-finish')).toBe(true);
    expect(internalCalls.every(call => call.localOnly)).toBe(true);

    await mastra.pubsub.publish('workflow.events.v2.cancel-run', {
      type: 'watch',
      runId: 'cancel-run',
      data: { type: 'late-after-end' },
    } as unknown as Event);
    expect(pubsub.calls.at(-1)!.localOnly).toBe(false);
    await mastra.shutdown();
  });

  it('retains ownership when a failure event is skipped after cancellation persisted', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const storage = new MockStore();
    const mastra = new Mastra({ logger: false, storage, workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('cancel-race') as any, 'cancel-race-run');
    const workflows = await storage.getStore('workflows');
    await workflows?.persistWorkflowSnapshot({
      workflowName: 'cancel-race',
      runId: 'cancel-race-run',
      snapshot: {
        runId: 'cancel-race-run',
        status: 'canceled',
        value: {},
        context: {},
        serializedStepGraph: [],
        activePaths: [],
        activeStepsPath: {},
        suspendedPaths: {},
        resumeLabels: {},
        waitingPaths: {},
        timestamp: Date.now(),
      },
    });

    const handled = await mastra.handleWorkflowEvent({
      ...makeStartEvent('cancel-race', 'cancel-race-run'),
      type: 'workflow.fail',
      data: {
        ...makeStartEvent('cancel-race', 'cancel-race-run').data,
        prevResult: { status: 'failed', error: new Error('concurrent failure') },
      },
    } as Event);
    expect(handled).toEqual({ ok: true });

    await mastra.pubsub.publish('workflow.events.v2.cancel-race-run', {
      type: 'watch',
      runId: 'cancel-race-run',
      data: { type: 'cancel-handler-still-emitting' },
    } as unknown as Event);
    expect(pubsub.calls.at(-1)!.localOnly).toBe(true);
    await mastra.shutdown();
  });

  it('keeps output local while concurrent failure and cancellation handlers drain', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('terminal-race') as any, 'terminal-race-run');
    await storeRunningRun(mastra, 'terminal-race', 'terminal-race-run');
    const cancelEvent = {
      ...makeStartEvent('terminal-race', 'terminal-race-run'),
      type: 'workflow.cancel',
    } as Event;
    const failEvent = {
      ...makeStartEvent('terminal-race', 'terminal-race-run'),
      type: 'workflow.fail',
      data: {
        ...makeStartEvent('terminal-race', 'terminal-race-run').data,
        prevResult: { status: 'failed', error: new Error('concurrent failure') },
      },
    } as Event;

    await Promise.all([mastra.handleWorkflowEvent(failEvent), mastra.handleWorkflowEvent(cancelEvent)]);

    const streamCalls = pubsub.calls.filter(call => call.topic === 'workflow.events.v2.terminal-race-run');
    expect(streamCalls.length).toBeGreaterThan(0);
    expect(streamCalls.every(call => call.localOnly)).toBe(true);

    await mastra.pubsub.publish('workflow.events.v2.terminal-race-run', {
      type: 'watch',
      runId: 'terminal-race-run',
      data: { type: 'late-after-terminal-race' },
    } as unknown as Event);
    expect(pubsub.calls.at(-1)!.localOnly).toBe(false);
    await mastra.shutdown();
  });

  it('does not let an older finalizer release a newer registration with the same run ID', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    const firstGeneration = mastra.__registerInternalWorkflow(makeNoopWorkflow('reused-run') as any, 'same-run')!;
    const activeGeneration = mastra.__beginInternalWorkflowEvent('reused-run', 'same-run')!;
    mastra.__unregisterInternalWorkflow('reused-run', 'same-run', firstGeneration);

    const secondGeneration = mastra.__registerInternalWorkflow(makeNoopWorkflow('reused-run') as any, 'same-run')!;
    mastra.__endInternalWorkflowEvent('reused-run', 'same-run', activeGeneration, true);
    await mastra.pubsub.publish('workflow.events.v2.same-run', {
      type: 'watch',
      runId: 'same-run',
      data: { type: 'new-generation-still-owned' },
    } as unknown as Event);
    expect(pubsub.calls.at(-1)!.localOnly).toBe(true);

    mastra.__unregisterInternalWorkflow('reused-run', 'same-run', secondGeneration);
    await mastra.pubsub.publish('workflow.events.v2.same-run', {
      type: 'watch',
      runId: 'same-run',
      data: { type: 'new-generation-released' },
    } as unknown as Event);
    expect(pubsub.calls.at(-1)!.localOnly).toBe(false);
    await mastra.shutdown();
  });

  it('does not let a terminal event unregister a replacement created while completion publishes', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const workflowId = 'terminal-replacement';
    const runId = 'reused-terminal-run';
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow(workflowId) as any, runId);

    let replacementGeneration: number | undefined;
    const publish = pubsub.publish.bind(pubsub);
    vi.spyOn(pubsub, 'publish').mockImplementation(async (topic, event, options) => {
      if (topic === 'workflows-finish' && event.runId === runId && replacementGeneration === undefined) {
        replacementGeneration = mastra.__registerInternalWorkflow(makeNoopWorkflow(workflowId) as any, runId);
      }
      await publish(topic, event, options);
    });

    const terminalEvent = makeStartEvent(workflowId, runId);
    terminalEvent.type = 'workflow.end';
    terminalEvent.data = {
      ...terminalEvent.data,
      activeStepsPath: {},
      resumeSteps: [],
    };

    expect(await mastra.handleWorkflowEvent(terminalEvent)).toEqual({ ok: true });
    expect(replacementGeneration).toBeDefined();
    expect(mastra.__hasInternalWorkflow(workflowId, runId)).toBe(true);

    await mastra.pubsub.publish(`workflow.events.v2.${runId}`, {
      type: 'watch',
      runId,
      data: { type: 'replacement-still-owned' },
    } as unknown as Event);
    expect(pubsub.calls.at(-1)!.localOnly).toBe(true);

    mastra.__unregisterInternalWorkflow(workflowId, runId, replacementGeneration);
    await mastra.shutdown();
  });

  it('keeps nested events local while retained root ownership drains', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    const generation = mastra.__registerInternalWorkflow(makeNoopWorkflow('draining-root') as any, 'root-run')!;
    const activeGeneration = mastra.__beginInternalWorkflowEvent('draining-root', 'root-run')!;
    mastra.__unregisterInternalWorkflow('draining-root', 'root-run', generation);

    const nestedEvent = makeStepRunEvent('nested-child', 'nested-run', {
      workflowId: 'draining-root',
      runId: 'root-run',
    });
    (nestedEvent.data as Record<string, unknown>).__mastraInternalWorkflow = true;
    expect(mastra.__shouldProcessWorkflowEvent(nestedEvent as Event)).toBe(true);

    mastra.__endInternalWorkflowEvent('draining-root', 'root-run', activeGeneration, true);
    expect(mastra.__shouldProcessWorkflowEvent(nestedEvent as Event)).toBe(false);
    await mastra.shutdown();
  });

  it.each([
    ['success', false],
    ['failed', true],
  ] as const)('releases an internal run after semantic %s handling', async (expectedStatus, shouldFail) => {
    const pubsub = new RecordingPushOnlyPubSub();
    const workflow = createWorkflow({
      id: `terminal-${expectedStatus}`,
      inputSchema: z.object({}),
      outputSchema: z.object({}),
    });
    workflow
      .then(
        createStep({
          id: 'terminal-step',
          inputSchema: z.object({}),
          outputSchema: z.object({}),
          execute: async () => {
            if (shouldFail) throw new Error('expected terminal failure');
            return {};
          },
        }) as any,
      )
      .commit();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    const runId = `terminal-${expectedStatus}-run`;
    mastra.__registerInternalWorkflow(workflow as any, runId);
    await mastra.startWorkers();

    const run = await workflow.createRun({ runId });
    const result = await run.start({ inputData: {} });
    expect(result.status).toBe(expectedStatus);

    // The user-facing result can resolve from `workflows-finish` one microtask
    // before the outer event handler drains its lifecycle barrier.
    await new Promise<void>(resolve => setImmediate(resolve));
    await mastra.pubsub.publish(`workflow.events.v2.${runId}`, {
      type: 'watch',
      runId,
      data: { type: 'late-after-terminal-result' },
    } as unknown as Event);
    expect(pubsub.calls.at(-1)!.localOnly).toBe(false);
    await mastra.shutdown();
  });

  it('retains ownership while suspended and releases it after resume completes', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const workflow = createWorkflow({
      id: 'suspend-resume-workflow',
      inputSchema: z.object({}),
      outputSchema: z.object({}),
    });
    workflow
      .then(
        createStep({
          id: 'pause',
          inputSchema: z.object({}),
          outputSchema: z.object({}),
          suspendSchema: z.object({ reason: z.string() }),
          resumeSchema: z.object({ continue: z.boolean() }),
          execute: async ({ resumeData, suspend }) => {
            if (!resumeData?.continue) {
              await suspend({ reason: 'wait' });
            }
            return {};
          },
        }) as any,
      )
      .commit();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(workflow as any, 'suspend-run');
    await mastra.startWorkers();
    const run = await workflow.createRun({ runId: 'suspend-run' });

    const suspended = await run.start({ inputData: {} });
    expect(suspended.status).toBe('suspended');
    await mastra.pubsub.publish('workflow.events.v2.suspend-run', {
      type: 'watch',
      runId: 'suspend-run',
      data: { type: 'while-suspended' },
    } as unknown as Event);
    expect(pubsub.calls.at(-1)!.localOnly).toBe(true);

    const resumed = await run.resume({
      resumeData: { continue: true },
      step: 'pause',
    });
    expect(resumed.status).toBe('success');

    // As above: the result can resolve just before the event handler drains its lifecycle barrier.
    await new Promise<void>(resolve => setImmediate(resolve));
    await mastra.pubsub.publish('workflow.events.v2.suspend-run', {
      type: 'watch',
      runId: 'suspend-run',
      data: { type: 'late-after-resume' },
    } as unknown as Event);
    expect(pubsub.calls.at(-1)!.localOnly).toBe(false);
    await mastra.shutdown();
  });

  it('keeps the same cancel lifecycle inside one Unix-socket instance', async () => {
    const tempDir = await mkdtemp(join(tmpdir(), 'mastra-owned-run-'));
    const socketPath = join(tempDir, 'events.sock');
    const ownerPubsub = new RecordingUnixSocketPubSub(socketPath);
    const remotePubsub = new UnixSocketPubSub(socketPath);
    const remoteEvents = vi.fn();
    const mastra = new Mastra({
      logger: false,
      storage: new MockStore(),
      workflows: {} as any,
      pubsub: ownerPubsub,
    });
    try {
      mastra.__registerInternalWorkflow(makeNoopWorkflow('unix-cancel') as any, 'unix-run');
      await storeRunningRun(mastra, 'unix-cancel', 'unix-run');
      await mastra.startWorkers();
      await remotePubsub.subscribe('workflows', remoteEvents);
      await remotePubsub.subscribe('workflows-finish', remoteEvents);
      await remotePubsub.subscribe('workflow.events.v2.unix-run', remoteEvents);
      const handle = vi.spyOn(mastra, 'handleWorkflowEvent');

      await mastra.pubsub.publish('workflows', {
        ...makeStartEvent('unix-cancel', 'unix-run'),
        type: 'workflow.cancel',
      } as Event);
      await waitForHandledEvent(handle, 'workflow.end', 'unix-run');
      await new Promise(resolve => setTimeout(resolve, 50));

      const lifecycleCalls = ownerPubsub.calls.filter(call =>
        ['workflows', 'workflows-finish', 'workflow.events.v2.unix-run'].includes(call.topic),
      );
      expect(lifecycleCalls.some(call => call.topic === 'workflow.events.v2.unix-run')).toBe(true);
      expect(lifecycleCalls.some(call => call.topic === 'workflows-finish')).toBe(true);
      expect(lifecycleCalls.every(call => call.localOnly)).toBe(true);
      expect(remoteEvents).not.toHaveBeenCalled();

      await mastra.pubsub.publish('workflow.events.v2.unix-run', {
        type: 'watch',
        runId: 'unix-run',
        data: { type: 'late-after-end' },
      } as unknown as Event);
      await vi.waitFor(() => expect(remoteEvents).toHaveBeenCalledTimes(1));
      expect(ownerPubsub.calls.at(-1)!.localOnly).toBe(false);
    } finally {
      await mastra.shutdown();
      await remotePubsub.close();
      await rm(tempDir, { recursive: true, force: true });
    }
  });

  it('does NOT tag events for a distributed workflow as localOnly when this process has no workers', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    expect(mastra.__hasLocalWorkflowExecution()).toBe(false);
    mastra.__registerInternalWorkflow(makeNoopWorkflow('durable-agentic-loop') as any, undefined, {
      distributed: true,
    });

    await mastra.pubsub.publish('workflows', makeStartEvent('durable-agentic-loop', 'run-1'));
    await mastra.pubsub.publish('workflows-finish', {
      type: 'workflow.end',
      runId: 'run-1',
      data: { workflowId: 'durable-agentic-loop', runId: 'run-1' },
    } as Event);
    // Nested runs under the distributed loop travel cross-process too.
    await mastra.pubsub.publish(
      'workflows',
      makeStepRunEvent('nested', 'nested-run', { workflowId: 'durable-agentic-loop', runId: 'run-1' }),
    );

    expect(pubsub.calls.map(c => c.localOnly)).toEqual([false, false, false]);
    await mastra.shutdown();
  });

  it('keeps a distributed workflow pinned while this process runs workers, but sends finish events across', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('durable-agentic-loop') as any, undefined, {
      distributed: true,
    });
    await mastra.startWorkers();
    expect(mastra.__hasLocalWorkflowExecution()).toBe(true);
    pubsub.calls.length = 0;

    await mastra.pubsub.publish('workflows', makeStartEvent('durable-agentic-loop', 'run-1'));
    await mastra.pubsub.publish(
      'workflows',
      makeStepRunEvent('nested', 'nested-run', { workflowId: 'durable-agentic-loop', runId: 'run-1' }),
    );
    // The caller waiting on the result may be another process, so finish always crosses.
    await mastra.pubsub.publish('workflows-finish', {
      type: 'workflow.end',
      runId: 'run-1',
      data: { workflowId: 'durable-agentic-loop', runId: 'run-1' },
    } as Event);

    expect(
      pubsub.calls
        .filter(
          c =>
            (c.topic === 'workflows' || c.topic === 'workflows-finish') &&
            (c.event.runId === 'run-1' || c.event.runId === 'nested-run'),
        )
        .map(c => [c.topic, c.localOnly]),
    ).toEqual([
      ['workflows', true],
      ['workflows', true],
      ['workflows-finish', false],
    ]);
    await mastra.shutdown();
  });

  it('keeps tagging unscoped non-distributed internal workflows as localOnly', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('__background-task') as any);

    await mastra.pubsub.publish('workflows', makeStartEvent('__background-task', 'run-1'));

    expect(pubsub.calls[0]!.localOnly).toBe(true);
    await mastra.shutdown();
  });

  it('keeps tagging run-scoped registrations as localOnly even when the id is also distributed', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('wf') as any, undefined, { distributed: true });
    mastra.__registerInternalWorkflow(makeNoopWorkflow('wf') as any, 'scoped-run');

    await mastra.pubsub.publish('workflows', makeStartEvent('wf', 'scoped-run'));
    await mastra.pubsub.publish('workflows', makeStartEvent('wf', 'other-run'));

    expect(pubsub.calls.map(c => c.localOnly)).toEqual([true, false]);
    await mastra.shutdown();
  });

  it('warns once when a localOnly workflow event is published by a process without workers', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ storage: new MockStore(), workflows: {} as any, pubsub, workers: false });
    const warn = vi.spyOn(mastra.getLogger(), 'warn');
    mastra.__registerInternalWorkflow(makeNoopWorkflow('execution-workflow') as any, 'run-1');

    await mastra.pubsub.publish('workflows', makeStartEvent('execution-workflow', 'run-1'));
    await mastra.pubsub.publish('workflows', makeStartEvent('execution-workflow', 'run-1'));

    const stranded = warn.mock.calls.filter(([msg]) => String(msg).includes('no running workflow workers'));
    expect(stranded).toHaveLength(1);

    // stopWorkers() resets the warn-once state, so a later stranding warns again.
    await mastra.stopWorkers();
    await mastra.pubsub.publish('workflows', makeStartEvent('execution-workflow', 'run-1'));
    expect(warn.mock.calls.filter(([msg]) => String(msg).includes('no running workflow workers'))).toHaveLength(2);
    await mastra.shutdown();
  });

  it('does NOT touch unrelated topics', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });

    await mastra.pubsub.publish('some-other-topic', { type: 'whatever', runId: 'x', data: {} } as Event);

    expect(pubsub.calls[0]!.localOnly).toBe(false);
    await mastra.shutdown();
  });

  it('preserves caller-supplied localOnly options for unrelated topics', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });

    await mastra.pubsub.publish('some-other-topic', { type: 'whatever', runId: 'x', data: {} } as Event, {
      localOnly: true,
    });

    expect(pubsub.calls[0]!.localOnly).toBe(true);
    await mastra.shutdown();
  });

  it('bounds cyclic parentWorkflow traversal', async () => {
    const pubsub = new RecordingPushOnlyPubSub();
    const mastra = new Mastra({ logger: false, storage: new MockStore(), workflows: {} as any, pubsub });
    const first: { workflowId: string; runId: string; parentWorkflow?: unknown } = {
      workflowId: 'foreign-parent-a',
      runId: 'foreign-run-a',
    };
    const second: { workflowId: string; runId: string; parentWorkflow?: unknown } = {
      workflowId: 'foreign-parent-b',
      runId: 'foreign-run-b',
      parentWorkflow: first,
    };
    first.parentWorkflow = second;

    await mastra.pubsub.publish('workflows', makeStepRunEvent('foreign-child', 'foreign-child-run', first));

    expect(pubsub.calls).toHaveLength(1);
    expect(pubsub.calls[0]!.localOnly).toBe(false);
    await mastra.shutdown();
  });
});
