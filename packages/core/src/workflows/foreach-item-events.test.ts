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
  runItem: (item: number, context: { suspend: any; cancel: () => Promise<void> }) => Promise<unknown>,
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
        execute: async ({ inputData, suspend }) => runItem(inputData, { suspend, cancel: () => run.cancel() }),
      }),
      { concurrency: 3 },
    )
    .commit();
  const mastra = new Mastra({ logger: false, storage, pubsub, workflows: { [workflow.id]: workflow } });
  const store = (await storage.getStore('workflows'))!;
  const run = await workflow.createRun();

  const published: { type: string; error?: unknown; runStatus?: string; stored: any }[] = [];
  const publish = pubsub.publish.bind(pubsub);
  vi.spyOn(pubsub, 'publish').mockImplementation(async (topic, event, options) => {
    const lifecycle = event.data?.event;
    if (lifecycle?.stepId === 'item' && lifecycle.type !== 'step.started') {
      const snapshot = await store.loadWorkflowSnapshot({ workflowName: workflow.id, runId: run.runId });
      published.push({ type: lifecycle.type, runStatus: snapshot?.status, stored: snapshot?.context.item });
    }
    return publish(topic, event, options);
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
    const siblingsMayEnd = Promise.withResolvers<void>();
    const { result, of } = await runForeach(storageVersion, async item => {
      if (item === 1) {
        setTimeout(siblingsMayEnd.resolve, 30);
        throw new Error('item 1 failed');
      }
      await siblingsMayEnd.promise;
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
    const checkpointed = Promise.withResolvers<void>();
    const { published } = await runForeach(storageVersion, async item => {
      if (item === 0) return item;
      await new Promise(resolve => setTimeout(resolve, 30));
      checkpointed.resolve();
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
    const { result, of } = await runForeach(storageVersion, async (item, { suspend }) => {
      if (item === 1) return suspend({ item });
      await new Promise(resolve => setTimeout(resolve, 30));
      return item;
    });

    expect(result.status).toBe('suspended');
    expect(of('step.suspended')).toHaveLength(1);
    const [suspension] = of('step.suspended');
    expect(suspension!.runStatus).toBe('suspended');
    expect(storedItems(suspension!.stored)[1]).toMatchObject({ status: 'suspended', suspendPayload: { item: 1 } });
  });

  it('never announces a failure that a cancellation kept out of storage', async () => {
    const failed = Promise.withResolvers<void>();
    const { result, published, snapshot } = await runForeach(storageVersion, async (item, { cancel }) => {
      if (item === 1) {
        setTimeout(failed.resolve, 30);
        throw new Error('item 1 failed');
      }
      await failed.promise;
      if (item === 2) await cancel();
      return item;
    });

    expect(result.status).toBe('canceled');
    expect(snapshot?.status).toBe('canceled');
    for (const event of published.filter(({ type }) => type === 'step.failed')) {
      expect(storedItems(event.stored)[1]).toMatchObject({ status: 'failed' });
    }
  });
});
