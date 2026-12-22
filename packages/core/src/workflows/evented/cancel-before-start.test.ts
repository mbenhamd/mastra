/** Canceling an evented run before it was ever started must keep it from ever running. */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';
import { Mastra } from '../../mastra';
import { InMemoryStore } from '../../storage';
import { createStep, createWorkflow } from './index';

const workflowId = 'cancel-before-start';
const runId = 'canceled-run';
const startMethods = ['start', 'startAsync', 'stream'] as const;
type StartMethod = (typeof startMethods)[number];

describe.each([1, 2] as const)('a run canceled before it started (storage v%s)', storageVersion => {
  const processes: Mastra[] = [];
  afterEach(async () => {
    for (const mastra of processes.splice(0)) await mastra.stopWorkers();
  });

  /** A process on `storage`. Its workers only run once `startWorkers()` is called. */
  const createProcess = (storage: InMemoryStore, executed: string[], onStart?: () => Promise<void>) => {
    const step = createStep({
      id: 'step',
      inputSchema: z.object({}),
      outputSchema: z.object({}),
      execute: async () => {
        executed.push('step');
        return {};
      },
    });
    const workflow = createWorkflow({
      id: workflowId,
      inputSchema: z.object({}),
      outputSchema: z.object({}),
      steps: [step],
      options: { storageVersion, ...(onStart && { onStart }) },
    })
      .then(step)
      .commit();
    const mastra = new Mastra({ logger: false, storage, workflows: { [workflowId]: workflow } });
    processes.push(mastra);
    return { mastra, workflow };
  };

  const storedStatus = async (storage: InMemoryStore) =>
    (await (await storage.getStore('workflows'))!.loadWorkflowSnapshot({ workflowName: workflowId, runId }))?.status;

  const startWith = (
    run: Awaited<ReturnType<ReturnType<typeof createProcess>['workflow']['createRun']>>,
    method: StartMethod,
  ) => (method === 'stream' ? run.stream({ inputData: {} }).result : run[method]({ inputData: {} }));

  for (const from of ['the same process', 'another process'] as const)
    it.each(startMethods)(`refuses a later %s() from ${from} when no worker got the cancel`, async method => {
      const storage = new InMemoryStore();
      const executed: string[] = [];
      const canceling = createProcess(storage, executed);
      await (await canceling.workflow.createRun({ runId })).cancel();
      // Nobody consumed the cancel event, so the stored status can't have moved.
      expect(await storedStatus(storage)).toBe('pending');

      const starting = from === 'the same process' ? canceling : createProcess(storage, executed);
      await starting.mastra.startWorkers();
      const run = await starting.workflow.createRun({ runId });
      await expect(startWith(run, method)).rejects.toThrow('canceled before it started');
      await expect(startWith(run, method)).rejects.toThrow();
      expect(executed).toEqual([]);
    });

  it('ends as canceled once a worker takes a repeated cancel', async () => {
    const storage = new InMemoryStore();
    const executed: string[] = [];
    await (await createProcess(storage, executed).workflow.createRun({ runId })).cancel();

    const other = createProcess(storage, executed);
    await other.mastra.startWorkers();
    await (await other.workflow.createRun({ runId })).cancel();

    await expect.poll(() => storedStatus(storage)).toBe('canceled');
    expect(executed).toEqual([]);
  });

  it.each(['start', 'startAsync'] as const)(
    'refuses a %s() whose onStart was still running when another process canceled the run',
    async method => {
      const storage = new InMemoryStore();
      const executed: string[] = [];
      const canceling = createProcess(storage, executed);
      const starting = createProcess(storage, executed, async () => {
        await (await canceling.workflow.createRun({ runId })).cancel();
      });
      await starting.mastra.startWorkers();

      const run = await starting.workflow.createRun({ runId });
      await expect(startWith(run, method)).rejects.toThrow('canceled before it started');
      expect(executed).toEqual([]);
    },
  );

  it('rejects a cancel the storage could not record, and records it when the cancel is repeated', async () => {
    const storage = new InMemoryStore();
    const executed: string[] = [];
    const { mastra, workflow } = createProcess(storage, executed);
    const run = await workflow.createRun({ runId });
    const store = (await storage.getStore('workflows'))!;
    const failure = new Error('storage unavailable');
    const writes = [
      vi.spyOn(store, 'updateWorkflowState').mockRejectedValue(failure),
      vi.spyOn(store, 'updateWorkflowRunHeader').mockRejectedValue(failure),
    ];
    await expect(run.cancel()).rejects.toThrow('storage unavailable');
    expect(run.abortController.signal.aborted).toBe(true);
    for (const write of writes) write.mockRestore();

    await run.cancel();
    await mastra.startWorkers();
    await expect(startWith(await workflow.createRun({ runId }), 'start')).rejects.toThrow();
    const other = createProcess(storage, executed);
    await other.mastra.startWorkers();
    await expect(startWith(await other.workflow.createRun({ runId }), 'start')).rejects.toThrow(
      'canceled before it started',
    );
    expect(executed).toEqual([]);
  });

  it('leaves other runs of the workflow alone', async () => {
    const storage = new InMemoryStore();
    const executed: string[] = [];
    const { mastra, workflow } = createProcess(storage, executed);
    await (await workflow.createRun({ runId })).cancel();
    await mastra.startWorkers();

    const other = await workflow.createRun({ runId: 'other-run' });
    await expect(other.start({ inputData: {} })).resolves.toMatchObject({ status: 'success' });
    expect(executed).toEqual(['step']);
  });
});
