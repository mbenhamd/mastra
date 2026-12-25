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

  it('reasserts fence after materializing nested expectedCancelRequest getters in updateWorkflowRunHeader', async () => {
    const storage = new InMemoryStore();
    const workflows = (await storage.getStore('workflows'))!;
    const workflowName = 'wf-v2-cancel-getter';
    const runId = 'run-v2-cancel-getter';
    const claimA = await workflows.claimRunOwnership({ runId, ownerId: 'owner-a', leaseMs: 30_000 });
    expect(claimA.acquired).toBe(true);
    const genA = claimA.record!.generation;
    const { context: _c, value: _v, ...header } = makeSnapshot(runId, 'running');
    const cancelRequest = {
      version: 1,
      requestId: 'req-1',
      executionGeneration: 'wfeg:gen-1',
      lifecycleResumeAttempt: 0,
      requestedAt: 1000,
    };
    await workflows.writeWorkflowRunCheckpoint({
      workflowName,
      runId,
      header: { ...header, executionGeneration: 'wfeg:gen-1', cancelRequest } as any,
      steps: {},
    });

    let transferred = false;
    const poisonedCancelRequest: any = {
      requestId: 'req-1',
      executionGeneration: 'wfeg:gen-1',
      lifecycleResumeAttempt: 0,
      requestedAt: 1000,
      get version() {
        // Transfer ownership synchronously during nested guard materialization.
        const ownerRecord = (workflows as any).db.runOwners.get(runId);
        if (ownerRecord) {
          ownerRecord.ownerId = 'owner-b';
          ownerRecord.generation = genA + 1;
          transferred = true;
        }
        return 1;
      },
    };

    await expect(
      workflows.updateWorkflowRunHeader({
        workflowName,
        runId,
        opts: {
          status: 'canceled',
          expectedCancelRequest: poisonedCancelRequest,
        },
        fence: { runId, ownerId: 'owner-a', generation: genA },
      }),
    ).rejects.toThrow(/fence|ownership|generation|superseded/i);
    expect(transferred).toBe(true);
    expect(await workflows.loadWorkflowRunStatus({ workflowName, runId })).toBe('running');
  });

  it('evaluates storage-v1 updateWorkflowState patch getters once across retries, reasserts fence at commit, and protects deleteWorkflowRunById against second-read wrapper and nested header replacement', async () => {
    const storage = new InMemoryStore();
    const workflows = (await storage.getStore('workflows'))!;
    const workflowName = 'wf-v1-single-getter';
    const runId = 'run-v1-single-getter';
    await workflows.persistWorkflowSnapshot({
      workflowName,
      runId,
      snapshot: makeSnapshot(runId, 'running'),
    });

    // 1. Storage-v1 evaluates nested patch getter ONCE even when a stored-snapshot accessor triggers
    // a reentrant row replacement during snapshot cloning (inmemory.ts:3465), forcing a retry loop read.
    const v1Map = (workflows as any).db.workflows as Map<string, any>;
    const entryKey = [...v1Map.keys()].find(k => v1Map.get(k)?.run_id === runId)!;
    const initialRow = v1Map.get(entryKey);
    const replacementRow = {
      ...initialRow,
      snapshot: makeSnapshot(runId, 'running'),
    };
    let storedCloneTriggers = 0;
    Object.defineProperty(initialRow.snapshot, 'retryTrigger', {
      enumerable: true,
      get() {
        storedCloneTriggers += 1;
        if (storedCloneTriggers === 1) {
          v1Map.set(entryKey, replacementRow);
        }
        return 'replaced-once';
      },
    });
    let v1GetCount = 0;
    const origGet = v1Map.get.bind(v1Map);
    const getSpy = vi.spyOn(v1Map, 'get').mockImplementation((k: string) => {
      if (k === entryKey) v1GetCount += 1;
      return origGet(k);
    });
    let reads = 0;
    const tracingContext = {};
    Object.defineProperty(tracingContext, 'traceId', {
      enumerable: true,
      get() {
        reads += 1;
        if (reads > 1) throw new Error('getter evaluated twice');
        return 'trace-once';
      },
    });
    try {
      const updated = await workflows.updateWorkflowState({
        workflowName,
        runId,
        storageVersion: 1,
        opts: { status: 'canceled', tracingContext } as any,
      });
      expect(updated?.status).toBe('canceled');
      expect(reads).toBe(1);
      expect(storedCloneTriggers).toBe(1);
      // Attempt 1 read + commit check saw replacement, then attempt 2 re-read + commit check succeeded.
      expect(v1GetCount).toBeGreaterThanOrEqual(4);
    } finally {
      getSpy.mockRestore();
    }

    // 2. Storage-v1 updateWorkflowState refuses commit at the commit boundary when a stored-snapshot
    // accessor transfers ownership AFTER the initial fence check has already passed.
    const fencedRunId = 'run-v1-patch-fence';
    await workflows.persistWorkflowSnapshot({
      workflowName,
      runId: fencedRunId,
      snapshot: makeSnapshot(fencedRunId, 'running'),
    });
    const claimA = await workflows.claimRunOwnership({ runId: fencedRunId, ownerId: 'owner-a', leaseMs: 30_000 });
    expect(claimA.acquired).toBe(true);
    const fencedKey = [...v1Map.keys()].find(k => v1Map.get(k)?.run_id === fencedRunId)!;
    const fencedRow = v1Map.get(fencedKey);
    let ownershipStolen = false;
    Object.defineProperty(fencedRow.snapshot, 'commitBoundarySteal', {
      enumerable: true,
      get() {
        const ownerRecord = (workflows as any).db.runOwners.get(fencedRunId);
        if (ownerRecord && !ownershipStolen) {
          ownerRecord.ownerId = 'owner-b';
          ownerRecord.generation = claimA.record!.generation + 1;
          ownershipStolen = true;
        }
        return 'stolen-during-clone';
      },
    });
    await expect(
      workflows.updateWorkflowState({
        workflowName,
        runId: fencedRunId,
        storageVersion: 1,
        opts: { status: 'canceled' },
        fence: { runId: fencedRunId, ownerId: 'owner-a', generation: claimA.record!.generation },
      }),
    ).rejects.toThrow(/fence|ownership|generation|superseded/i);
    expect(ownershipStolen).toBe(true);
    expect(await workflows.loadWorkflowRunStatus({ workflowName, runId: fencedRunId })).toBe('running');

    // 3. Second-read row replacement during v1 deleteWorkflowRunById must NOT delete the replacement row.
    const originalRecord = v1Map.get(entryKey);
    const replacementRecord = {
      ...originalRecord,
      snapshot: { ...makeSnapshot(runId, 'running'), executionGeneration: 'wfeg:gen-2' },
    };
    let statusReads = 0;
    const snapWithGetter = { ...makeSnapshot(runId, 'canceled'), executionGeneration: 'wfeg:gen-1' };
    Object.defineProperty(snapWithGetter, 'status', {
      enumerable: true,
      get() {
        statusReads += 1;
        if (statusReads === 2) {
          v1Map.set(entryKey, replacementRecord);
        }
        return 'canceled';
      },
    });
    originalRecord.snapshot = snapWithGetter;

    await workflows.deleteWorkflowRunById({
      workflowName,
      runId,
      storageVersion: 1,
      expectedStatus: 'canceled',
    });
    // Replacement installed during the second guard read must still exist in the map.
    expect(v1Map.get(entryKey)).toBe(replacementRecord);

    // 4. Second-read in-place `storedV2.header` replacement inside the SAME map wrapper must NOT delete B.
    const v2RunId = 'run-v2-inplace-header-swap';
    const { context: _c2, value: _v2, ...baseHeader } = makeSnapshot(v2RunId, 'canceled');
    await workflows.writeWorkflowRunCheckpoint({
      workflowName,
      runId: v2RunId,
      header: { ...baseHeader, executionGeneration: 'wfeg:gen-a' } as any,
      steps: {},
    });
    const v2Map = (workflows as any).db.workflowRunHeaders as Map<string, any>;
    const v2Key = [...v2Map.keys()].find(k => k.includes(v2RunId))!;
    const v2Wrapper = v2Map.get(v2Key);
    const replacementHeader = { ...baseHeader, status: 'running', executionGeneration: 'wfeg:gen-b' };
    let v2StatusReads = 0;
    const poisonedHeader = { ...v2Wrapper.header };
    Object.defineProperty(poisonedHeader, 'status', {
      enumerable: true,
      get() {
        v2StatusReads += 1;
        if (v2StatusReads === 2) {
          // Mutate `.header` in place on the SAME wrapper object during second guard read.
          v2Wrapper.header = replacementHeader;
        }
        return 'canceled';
      },
    });
    v2Wrapper.header = poisonedHeader;

    await workflows.deleteWorkflowRunById({
      workflowName,
      runId: v2RunId,
      storageVersion: 2,
      expectedStatus: 'canceled',
      expectedExecutionGeneration: 'wfeg:gen-a',
    });
    expect(v2StatusReads).toBe(2);
    expect(v2Map.get(v2Key)?.header).toBe(replacementHeader);
  });
});
