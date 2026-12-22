import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';
import { EventEmitterPubSub } from '../events/event-emitter';
import { Mastra } from '../mastra';
import { MockStore } from '../storage/mock';
import { createWorkflow } from './create';
import { createStep } from './workflow';

const suspendSchema = z.object({ item: z.number() });

/**
 * Runs a foreach over [0, 1, 2] whose items run together, and records what storage held when each
 * canonical item event was published.
 */
async function runForeach(
  storageVersion: 1 | 2,
  runItem: (
    item: number,
    context: { suspend: any; cancel: () => Promise<void>; afterStepEvent: (type: string) => Promise<void> },
  ) => Promise<unknown>,
) {
  const storage = new MockStore();
  const pubsub = new EventEmitterPubSub();
  const workflow = createWorkflow({
    id: 'foreach-item-events',
    inputSchema: z.array(z.number()),
    outputSchema: z.any(),
    options: { storageVersion },
    retryConfig: { attempts: 0 },
  })
    .foreach(
      createStep({
        id: 'item',
        inputSchema: z.number(),
        outputSchema: z.any(),
        suspendSchema,
        execute: async ({ inputData, suspend }) =>
          runItem(inputData, { suspend, cancel: () => run.cancel(), afterStepEvent }),
      }),
      { concurrency: 3 },
    )
    .commit();
  const mastra = new Mastra({ logger: false, storage, pubsub, workflows: { [workflow.id]: workflow } });
  const store = (await storage.getStore('workflows'))!;
  const run = await workflow.createRun();

  const published: { type: string; error?: unknown; runStatus?: string; stored: any }[] = [];
  const waiters = new Map<string, Array<() => void>>();
  const afterStepEvent = (type: string): Promise<void> => {
    if (published.some(event => event.type === type)) return Promise.resolve();
    const deferred = Promise.withResolvers<void>();
    const list = waiters.get(type) ?? [];
    list.push(deferred.resolve);
    waiters.set(type, list);
    return deferred.promise;
  };
  const publish = pubsub.publish.bind(pubsub);
  vi.spyOn(pubsub, 'publish').mockImplementation(async (topic, event, options) => {
    const lifecycle = event.data?.event;
    if (lifecycle?.stepId === 'item' && lifecycle.type !== 'step.started') {
      const snapshot = await store.loadWorkflowSnapshot({ workflowName: workflow.id, runId: run.runId });
      published.push({ type: lifecycle.type, runStatus: snapshot?.status, stored: snapshot?.context.item });
    }
    const res = await publish(topic, event, options);
    if (lifecycle?.stepId === 'item' && lifecycle.type !== 'step.started') {
      const list = waiters.get(lifecycle.type);
      if (list) {
        waiters.delete(lifecycle.type);
        for (const resolve of list) resolve();
      }
    }
    return res;
  });

  try {
    const result = await run.start({ inputData: [0, 1, 2] });
    const snapshot = await store.loadWorkflowSnapshot({ workflowName: workflow.id, runId: run.runId });
    return { result, published, snapshot, of: (type: string) => published.filter(event => event.type === type) };
  } finally {
    await mastra.shutdown();
  }
}

const storedItems = (stored: any) => stored?.suspendPayload?.__workflow_meta?.foreachOutput ?? [];

describe.each([1, 2] as const)('canonical events of foreach items (storage v%s)', storageVersion => {
  it('publishes the failure of an item only once storage holds it', async () => {
    const item1Threw = Promise.withResolvers<void>();
    const { result, of } = await runForeach(storageVersion, async (item, { afterStepEvent }) => {
      if (item === 1) {
        item1Threw.resolve();
        throw new Error('item 1 failed');
      }
      if (item === 0) {
        await item1Threw.promise;
        return item;
      }
      // Wait until item 0's progress checkpoint has been written and published after item 1 threw.
      await afterStepEvent('step.completed');
      return item;
    });

    expect(result.status).toBe('failed');
    expect(of('step.failed')).toHaveLength(1);
    // Two items succeeded, one failed: each of them finished once.
    expect(of('step.completed')).toHaveLength(2);
    expect(of('step.finished')).toHaveLength(3);
    const [failure] = of('step.failed');
    expect(failure!.stored.status).toBe('failed');
    expect(storedItems(failure!.stored)[1]).toMatchObject({ status: 'failed', error: { message: 'item 1 failed' } });
  });

  it('publishes the successes of a foreach as its progress is stored, without waiting for the failure', async () => {
    const { published } = await runForeach(storageVersion, async (item, { afterStepEvent }) => {
      if (item === 0) return item;
      await afterStepEvent('step.completed');
      throw new Error(`item ${item} failed`);
    });

    expect(published[0]!.type).toBe('step.completed');
    expect(published[0]!.stored).toMatchObject({
      status: 'running',
      metadata: { foreachProgress: { 0: { output: 0 } } },
    });
    expect(published.slice(2).every(event => event.stored.status === 'failed')).toBe(true);
  });

  it('publishes the suspension of an item only once the run is stored as suspended', async () => {
    const item1Suspended = Promise.withResolvers<void>();
    const { result, of } = await runForeach(storageVersion, async (item, { suspend, afterStepEvent }) => {
      if (item === 1) {
        item1Suspended.resolve();
        return suspend({ item });
      }
      if (item === 0) {
        await item1Suspended.promise;
        return item;
      }
      await afterStepEvent('step.completed');
      return item;
    });

    expect(result.status).toBe('suspended');
    expect(of('step.suspended')).toHaveLength(1);
    const [suspension] = of('step.suspended');
    expect(suspension!.runStatus).toBe('suspended');
    expect(storedItems(suspension!.stored)[1]).toMatchObject({ status: 'suspended', suspendPayload: { item: 1 } });
  });

  it('never announces a failure that a cancellation kept out of storage', async () => {
    const item1Threw = Promise.withResolvers<void>();
    const { result, published, snapshot } = await runForeach(
      storageVersion,
      async (item, { cancel, afterStepEvent }) => {
        if (item === 1) {
          item1Threw.resolve();
          throw new Error('item 1 failed');
        }
        if (item === 0) {
          await item1Threw.promise;
          return item;
        }
        await afterStepEvent('step.completed');
        await cancel();
        return item;
      },
    );

    expect(result.status).toBe('canceled');
    expect(snapshot?.status).toBe('canceled');
    for (const event of published.filter(({ type }) => type === 'step.failed')) {
      expect(storedItems(event.stored)[1]).toMatchObject({ status: 'failed' });
    }
  });

  it('publishes every item completion event even when a foreach batches more than 16 items', async () => {
    const storage = new MockStore();
    const pubsub = new EventEmitterPubSub();
    const items = Array.from({ length: 18 }, (_, i) => i);
    const workflow = createWorkflow({
      id: `foreach-many-events-v${storageVersion}`,
      inputSchema: z.array(z.number()),
      outputSchema: z.any(),
      options: { storageVersion },
      retryConfig: { attempts: 0 },
    })
      .foreach(
        createStep({
          id: 'item',
          inputSchema: z.number(),
          outputSchema: z.number(),
          execute: async ({ inputData }) => inputData,
        }),
        { concurrency: 18 },
      )
      .commit();
    const mastra = new Mastra({ logger: false, storage, pubsub, workflows: { [workflow.id]: workflow } });
    const run = await workflow.createRun();

    const completed: unknown[] = [];
    const publish = pubsub.publish.bind(pubsub);
    vi.spyOn(pubsub, 'publish').mockImplementation(async (topic, event, options) => {
      const lifecycle = event.data?.event;
      if (lifecycle?.stepId === 'item' && lifecycle.type === 'step.completed') {
        completed.push(lifecycle);
      }
      return publish(topic, event, options);
    });

    try {
      const result = await run.start({ inputData: items });
      expect(result.status).toBe('success');
      expect(completed).toHaveLength(18);
    } finally {
      await mastra.shutdown();
    }
  });

  it('defers item completion events to the final entry write when a progress checkpoint throws', async () => {
    const storage = new MockStore();
    const pubsub = new EventEmitterPubSub();
    const workflow = createWorkflow({
      id: `foreach-checkpoint-fail-v${storageVersion}`,
      inputSchema: z.array(z.number()),
      outputSchema: z.any(),
      options: { storageVersion },
      retryConfig: { attempts: 0 },
    })
      .foreach(
        createStep({
          id: 'item',
          inputSchema: z.number(),
          outputSchema: z.number(),
          execute: async ({ inputData }) => inputData,
        }),
        { concurrency: 3 },
      )
      .commit();
    const mastra = new Mastra({ logger: false, storage, pubsub, workflows: { [workflow.id]: workflow } });
    const store = (await storage.getStore('workflows'))!;
    const run = await workflow.createRun();

    let failedOnce = false;
    if (storageVersion === 1) {
      const origUpdate = store.persistWorkflowStepUpdate.bind(store);
      vi.spyOn(store, 'persistWorkflowStepUpdate').mockImplementation(async input => {
        if (!failedOnce && input.snapshot.context.item?.metadata?.foreachProgress) {
          failedOnce = true;
          throw new Error('transient checkpoint failure');
        }
        return origUpdate(input);
      });
    } else {
      const origAppend = store.appendWorkflowRunEntries.bind(store);
      vi.spyOn(store, 'appendWorkflowRunEntries').mockImplementation(async input => {
        if (!failedOnce && input.steps.item?.metadata?.foreachProgress) {
          failedOnce = true;
          throw new Error('transient checkpoint failure');
        }
        return origAppend(input);
      });
    }

    const completed: unknown[] = [];
    const publish = pubsub.publish.bind(pubsub);
    vi.spyOn(pubsub, 'publish').mockImplementation(async (topic, event, options) => {
      const lifecycle = event.data?.event;
      if (lifecycle?.stepId === 'item' && lifecycle.type === 'step.completed') {
        completed.push(lifecycle);
      }
      return publish(topic, event, options);
    });

    try {
      const result = await run.start({ inputData: [0, 1, 2] });
      expect(result.status).toBe('failed');
      expect(failedOnce).toBe(true);
      expect(completed).toHaveLength(3);
    } finally {
      await mastra.shutdown();
    }
  });
});
