import { afterEach, describe, expect, it, vi } from 'vitest';
import type { WorkflowRunState } from '../../../workflows';
import { InMemoryStore } from '../../mock';

const makeSnapshot = (runId: string, status: WorkflowRunState['status']): WorkflowRunState =>
  ({
    runId,
    status,
    value: {},
    context: {},
    activePaths: [],
    activeStepsPath: {},
    suspendedPaths: {},
    resumeLabels: {},
    serializedStepGraph: [],
    waitingPaths: {},
    timestamp: Date.now(),
  }) as WorkflowRunState;

describe('WorkflowsInMemory persistWorkflowSnapshot', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  // Regression test for https://github.com/mastra-ai/mastra/issues/18003
  // The reference in-memory store previously reset createdAt on every re-persist, so the
  // canonical semantics disagreed with the persistent stores. Re-persisting an existing run
  // must preserve the original createdAt and only advance updatedAt.
  it('preserves createdAt and advances updatedAt when re-persisting a run (issue #18003)', async () => {
    const store = new InMemoryStore();
    const workflows = (await store.getStore('workflows'))!;
    const workflowName = 'wf';
    const runId = 'run-1';

    await workflows.persistWorkflowSnapshot({ workflowName, runId, snapshot: makeSnapshot(runId, 'running') });
    const first = await workflows.getWorkflowRunById({ runId, workflowName });
    expect(first).not.toBeNull();
    const createdAtBefore = new Date(first!.createdAt).getTime();

    await new Promise(resolve => setTimeout(resolve, 50));
    await workflows.persistWorkflowSnapshot({ workflowName, runId, snapshot: makeSnapshot(runId, 'success') });
    const second = await workflows.getWorkflowRunById({ runId, workflowName });
    expect(second).not.toBeNull();

    expect(new Date(second!.createdAt).getTime()).toBe(createdAtBefore);
    expect(new Date(second!.updatedAt).getTime()).toBeGreaterThan(createdAtBefore);
  });

  it('returns compact execution state without loading the full snapshot', async () => {
    const store = new InMemoryStore();
    const workflows = (await store.getStore('workflows'))!;
    const workflowName = 'compact-execution-state';
    const runId = 'run-compact-state';

    await workflows.persistWorkflowSnapshot({
      workflowName,
      runId,
      snapshot: {
        ...makeSnapshot(runId, 'running'),
        executionGeneration: 'wfeg:compact-state',
        value: { large: 'x'.repeat(10_000) },
      },
    });
    const load = vi.spyOn(workflows, 'loadWorkflowSnapshot');

    await expect(workflows.getWorkflowExecutionState({ workflowName, runId })).resolves.toEqual({
      status: 'running',
      executionGeneration: 'wfeg:compact-state',
    });
    expect(load).not.toHaveBeenCalled();
    await expect(workflows.getWorkflowExecutionState({ workflowName, runId: 'missing-run' })).resolves.toBeNull();
  });

  it('atomically replaces both terminal state views with a storage-clock timestamp', async () => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date('2026-07-12T15:00:00.000Z'));
    const store = new InMemoryStore();
    const workflows = (await store.getStore('workflows'))!;
    const workflowName = 'terminal-final-state';
    const runId = 'run-final-state';
    const snapshot = makeSnapshot(runId, 'running');
    snapshot.context.__state = { stale: true } as never;
    snapshot.value = { stale: true };
    snapshot.timestamp = 1;
    await workflows.persistWorkflowSnapshot({ workflowName, runId, snapshot });

    const finalState = { exact: { answer: 42 } };
    await workflows.updateWorkflowState({
      workflowName,
      runId,
      opts: { status: 'success', finalState },
    });
    finalState.exact.answer = 0;

    await expect(workflows.loadWorkflowSnapshot({ workflowName, runId })).resolves.toMatchObject({
      status: 'success',
      context: { __state: { exact: { answer: 42 } } },
      value: { exact: { answer: 42 } },
      timestamp: Date.now(),
    });
  });

  it('preserves status when applying a metadata-only state patch', async () => {
    const store = new InMemoryStore();
    const workflows = (await store.getStore('workflows'))!;
    const workflowName = 'metadata-only-patch';
    const runId = 'run-suspended';
    await workflows.persistWorkflowSnapshot({
      workflowName,
      runId,
      snapshot: makeSnapshot(runId, 'suspended'),
    });

    await workflows.updateWorkflowState({
      workflowName,
      runId,
      opts: {
        executionGeneration: 'wfeg:test',
        lifecycleResumeAttempt: 1,
        lifecycleStepStates: {
          step: { stepCallId: 'wfsc:test', stepAttempt: 2 },
        },
      },
    });

    await expect(workflows.loadWorkflowSnapshot({ workflowName, runId })).resolves.toMatchObject({
      status: 'suspended',
      executionGeneration: 'wfeg:test',
      lifecycleResumeAttempt: 1,
      lifecycleStepStates: {
        step: { stepCallId: 'wfsc:test', stepAttempt: 2 },
      },
    });
  });
});

describe('WorkflowsInMemory updateWorkflowResults', () => {
  it('returns a context that does not share objects with the stored run', async () => {
    const workflows = (await new InMemoryStore().getStore('workflows'))!;
    const run = { workflowName: 'wf', runId: 'run-results' };
    await workflows.persistWorkflowSnapshot({ ...run, snapshot: makeSnapshot(run.runId, 'running') });

    const context = await workflows.updateWorkflowResults({
      ...run,
      stepId: 'step',
      result: { status: 'success', output: { n: 1 }, payload: {}, startedAt: 1, endedAt: 2 },
      requestContext: {},
      state: { count: 1 },
    });
    context.step!.output.n = 2;
    (context.__state as any).count = 2;

    const stored = await workflows.loadWorkflowSnapshot(run);
    expect(stored?.context.step?.output).toEqual({ n: 1 });
    expect(stored?.context.__state).toEqual({ count: 1 });
  });
});

describe('WorkflowsInMemory guarded snapshot writes', () => {
  it('rejects a write whose expectedStatus does not match the persisted status', async () => {
    const workflows = (await new InMemoryStore().getStore('workflows'))!;
    const workflowName = 'wf';
    const runId = 'run-guarded';

    await workflows.persistWorkflowSnapshot({ workflowName, runId, snapshot: makeSnapshot(runId, 'canceled') });
    const written = await workflows.persistWorkflowSnapshot({
      workflowName,
      runId,
      snapshot: makeSnapshot(runId, 'success'),
      expectedStatus: ['running', 'success'],
    });

    expect(written).toBe(false);
    expect(await workflows.loadWorkflowRunStatus({ workflowName, runId })).toBe('canceled');
  });

  it('inserts a new run regardless of expectedStatus', async () => {
    const workflows = (await new InMemoryStore().getStore('workflows'))!;

    const written = await workflows.persistWorkflowSnapshot({
      workflowName: 'wf',
      runId: 'run-new',
      snapshot: makeSnapshot('run-new', 'running'),
      expectedStatus: ['running'],
    });

    expect(written).toBe(true);
    expect(await workflows.loadWorkflowRunStatus({ workflowName: 'wf', runId: 'run-new' })).toBe('running');
    expect(await workflows.loadWorkflowRunStatus({ workflowName: 'wf', runId: 'missing' })).toBeNull();
  });

  it('aborts deleteWorkflowRunById when a guard getter mutates a v2 header in place', async () => {
    const workflows = (await new InMemoryStore().getStore('workflows'))!;
    const workflowName = 'wf-v2-in-place';
    const runId = 'run-v2-in-place';
    const { context: _c, value: _v, ...header } = makeSnapshot(runId, 'canceled');
    await workflows.writeWorkflowRunCheckpoint({
      workflowName,
      runId,
      header: { ...header, executionGeneration: 'wfeg:gen-1' },
      steps: {},
    });

    const args = {
      workflowName,
      runId,
      expectedStatus: 'canceled' as const,
      get expectedExecutionGeneration() {
        // Synchronously mutate the v2 record header in place while the guard getter runs.
        void workflows.updateWorkflowRunHeader({
          workflowName,
          runId,
          opts: { status: 'running', executionGeneration: 'wfeg:gen-2' },
        });
        return 'wfeg:gen-1';
      },
    };

    await workflows.deleteWorkflowRunById(args);
    expect(await workflows.loadWorkflowRunStatus({ workflowName, runId })).toBe('running');
  });

  it('re-asserts the run fence after caller getters on v2 updateWorkflowState and updateWorkflowRunHeader', async () => {
    const workflows = (await new InMemoryStore().getStore('workflows'))!;
    const workflowName = 'wf-v2-fence-getter';
    const runId = 'run-v2-fence-getter';
    const claim1 = await workflows.claimRunOwnership({ runId, ownerId: 'worker-1', leaseMs: 60_000 });
    expect(claim1.acquired).toBe(true);
    const { context: _c, value: _v, ...header } = makeSnapshot(runId, 'running');
    await workflows.writeWorkflowRunCheckpoint({
      workflowName,
      runId,
      header: { ...header, executionGeneration: 'wfeg:gen-1' },
      steps: {},
    });
    const fence = { runId, generation: claim1.record!.generation, ownerId: 'worker-1' };

    const stealOwnership = () => {
      void workflows.claimRunOwnership({ runId, ownerId: 'worker-2', leaseMs: 60_000, force: true });
    };

    await expect(
      workflows.updateWorkflowState({
        workflowName,
        runId,
        fence,
        opts: {
          status: 'canceled',
          get expectedExecutionGeneration() {
            stealOwnership();
            return 'wfeg:gen-1';
          },
        },
      }),
    ).rejects.toThrow(/fence|ownership|generation|superseded/i);
    expect(await workflows.loadWorkflowRunStatus({ workflowName, runId })).toBe('running');

    // Read worker-2's active ownership and test updateWorkflowRunHeader getter fence invalidation.
    const ownership2 = await workflows.getRunOwnership({ runId });
    expect(ownership2?.ownerId).toBe('worker-2');
    const fence2 = { runId, generation: ownership2!.generation, ownerId: 'worker-2' };
    await expect(
      workflows.updateWorkflowRunHeader({
        workflowName,
        runId,
        fence: fence2,
        opts: {
          status: 'canceled',
          get expectedExecutionGeneration() {
            void workflows.claimRunOwnership({ runId, ownerId: 'worker-3', leaseMs: 60_000, force: true });
            return 'wfeg:gen-1';
          },
        },
      }),
    ).rejects.toThrow(/fence|ownership|generation|superseded/i);
    expect(await workflows.loadWorkflowRunStatus({ workflowName, runId })).toBe('running');
  });

  it('re-asserts the fence after nested tracingContext getters on v2 updateWorkflowState and updateWorkflowRunHeader', async () => {
    const workflows = (await new InMemoryStore().getStore('workflows'))!;
    const workflowName = 'wf-v2-nested-getter';
    const runId = 'run-v2-nested-getter';
    const claim1 = await workflows.claimRunOwnership({ runId, ownerId: 'worker-1', leaseMs: 60_000 });
    expect(claim1.acquired).toBe(true);
    const { context: _c, value: _v, ...header } = makeSnapshot(runId, 'running');
    await workflows.writeWorkflowRunCheckpoint({
      workflowName,
      runId,
      header: { ...header, executionGeneration: 'wfeg:gen-1' },
      steps: {},
    });
    const fence1 = { runId, generation: claim1.record!.generation, ownerId: 'worker-1' };

    await expect(
      workflows.updateWorkflowState({
        workflowName,
        runId,
        fence: fence1,
        opts: {
          status: 'canceled',
          tracingContext: {
            get traceId() {
              void workflows.claimRunOwnership({ runId, ownerId: 'worker-2', leaseMs: 60_000, force: true });
              return 'nested-trace-1';
            },
          } as any,
        },
      }),
    ).rejects.toThrow(/fence|ownership|generation|superseded/i);
    expect(await workflows.loadWorkflowRunStatus({ workflowName, runId })).toBe('running');

    const ownership2 = await workflows.getRunOwnership({ runId });
    expect(ownership2?.ownerId).toBe('worker-2');
    const fence2 = { runId, generation: ownership2!.generation, ownerId: 'worker-2' };

    await expect(
      workflows.updateWorkflowRunHeader({
        workflowName,
        runId,
        fence: fence2,
        opts: {
          status: 'canceled',
          tracingContext: {
            get traceId() {
              void workflows.claimRunOwnership({ runId, ownerId: 'worker-3', leaseMs: 60_000, force: true });
              return 'nested-trace-2';
            },
          } as any,
        },
      }),
    ).rejects.toThrow(/fence|ownership|generation|superseded/i);
    expect(await workflows.loadWorkflowRunStatus({ workflowName, runId })).toBe('running');
  });

  it('aborts deleteWorkflowRunById when a getter mutates the stored header status property in place on the same object', async () => {
    const storage = new InMemoryStore();
    const workflows = (await storage.getStore('workflows'))!;
    const workflowName = 'wf-v2-same-obj-mutate';
    const runId = 'run-v2-same-obj-mutate';
    const { context: _c, value: _v, ...header } = makeSnapshot(runId, 'canceled');
    await workflows.writeWorkflowRunCheckpoint({
      workflowName,
      runId,
      header: { ...header, executionGeneration: 'wfeg:gen-1' },
      steps: {},
    });

    const storedEntry = [...(workflows as any).db.workflowRunHeaders.values()].find(
      (entry: any) => entry?.header?.runId === runId,
    );
    expect(storedEntry).toBeDefined();

    // Mutate storedEntry.header.status in place on the EXACT same header object during expectedStatus evaluation.
    const expectedStatus: any = [];
    Object.defineProperty(expectedStatus, '0', {
      enumerable: true,
      get() {
        storedEntry.header.status = 'running';
        return 'canceled';
      },
    });
    expectedStatus.length = 1;

    await workflows.deleteWorkflowRunById({
      workflowName,
      runId,
      expectedStatus,
    });
    expect(await workflows.loadWorkflowRunStatus({ workflowName, runId })).toBe('running');
  });
});
