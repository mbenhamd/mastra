import { describe, expect, it } from 'vitest';
import type { WorkflowRunState } from '../../../workflows';
import { InMemoryStore } from '../../mock';
import { WorkflowsStorage } from './base';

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

describe('WorkflowsInMemory getWorkflowRunById', () => {
  it('reads the owner and status for the selected run without returning its checkpoint', async () => {
    const workflows = (await new InMemoryStore().getStore('workflows'))!;
    const runId = 'shared-checkpoint';
    const first = new Date('2026-01-01T00:00:00Z');
    const last = new Date('2026-01-02T00:00:00Z');
    for (const [workflowName, resourceId, date] of [
      ['first', 'owner-a', first],
      ['last', 'owner-b', last],
    ] as const) {
      await workflows.persistWorkflowSnapshot({
        workflowName,
        runId,
        resourceId,
        createdAt: date,
        updatedAt: date,
        snapshot: { ...makeSnapshot(runId, 'suspended'), value: { payload: 'x'.repeat(65_536) } },
      });
    }

    for (const read of [workflows.getWorkflowRunMetadata, WorkflowsStorage.prototype.getWorkflowRunMetadata]) {
      await expect(read.call(workflows, { runId })).resolves.toStrictEqual({
        workflowName: 'last',
        runId,
        resourceId: 'owner-b',
        status: 'suspended',
        createdAt: last,
        updatedAt: last,
      });
      await expect(read.call(workflows, { runId, workflowName: 'first' })).resolves.toStrictEqual({
        workflowName: 'first',
        runId,
        resourceId: 'owner-a',
        status: 'suspended',
        createdAt: first,
        updatedAt: first,
      });
      await expect(read.call(workflows, { runId, workflowName: 'missing' })).resolves.toBeNull();
    }
  });

  it('reads an inherited status once without modifying the saved checkpoint', async () => {
    const workflows = (await new InMemoryStore().getStore('workflows'))!;
    const run = { workflowName: 'review', runId: 'accessor-status' };
    let statusReads = 0;
    class SnapshotWithStatus {
      context = { reads: 0 };
      get status(): WorkflowRunState['status'] {
        this.context.reads++;
        statusReads++;
        return 'running';
      }
    }
    const { status: _status, context: _context, ...fields } = makeSnapshot(run.runId, 'running');
    const snapshot = Object.assign(new SnapshotWithStatus(), fields) as WorkflowRunState;
    await workflows.persistWorkflowSnapshot({ ...run, snapshot });

    const before = await workflows.loadWorkflowSnapshot(run);
    const readsBefore = statusReads;
    await expect(workflows.getWorkflowRunMetadata(run)).resolves.toMatchObject({ status: 'running' });
    expect(statusReads).toBe(readsBefore + 1);
    expect((await workflows.loadWorkflowSnapshot(run))?.context).toEqual(before?.context);
  });

  it('finds the newest matching run when workflowName is omitted', async () => {
    const store = new InMemoryStore();
    const workflows = (await store.getStore('workflows'))!;
    const runId = 'shared-run-id';

    await workflows.persistWorkflowSnapshot({
      workflowName: 'older-workflow',
      runId,
      snapshot: makeSnapshot(runId, 'running'),
      createdAt: new Date('2026-01-01T00:00:00.000Z'),
    });
    await workflows.persistWorkflowSnapshot({
      workflowName: 'newer-workflow',
      runId,
      snapshot: makeSnapshot(runId, 'success'),
      createdAt: new Date('2026-01-02T00:00:00.000Z'),
    });

    await expect(workflows.getWorkflowRunById({ runId })).resolves.toMatchObject({
      runId,
      workflowName: 'newer-workflow',
      snapshot: { status: 'success' },
    });
  });

  it('prefers the later insertion when matching runs have the same creation time', async () => {
    const store = new InMemoryStore();
    const workflows = (await store.getStore('workflows'))!;
    const runId = 'same-millisecond-run-id';
    const createdAt = new Date('2026-01-01T00:00:00.000Z');

    await workflows.persistWorkflowSnapshot({
      workflowName: 'first-workflow',
      runId,
      snapshot: makeSnapshot(runId, 'running'),
      createdAt,
    });
    await workflows.persistWorkflowSnapshot({
      workflowName: 'second-workflow',
      runId,
      snapshot: makeSnapshot(runId, 'success'),
      createdAt,
    });

    await expect(workflows.getWorkflowRunById({ runId })).resolves.toMatchObject({
      workflowName: 'second-workflow',
      snapshot: { status: 'success' },
    });
  });

  it('filters by an explicitly provided workflowName', async () => {
    const store = new InMemoryStore();
    const workflows = (await store.getStore('workflows'))!;
    await workflows.persistWorkflowSnapshot({
      workflowName: 'workflow-a',
      runId: 'run-1',
      snapshot: makeSnapshot('run-1', 'running'),
    });

    await expect(workflows.getWorkflowRunById({ runId: 'run-1', workflowName: 'workflow-a' })).resolves.toMatchObject({
      workflowName: 'workflow-a',
    });
    await expect(workflows.getWorkflowRunById({ runId: 'run-1', workflowName: 'workflow-other' })).resolves.toBeNull();
    await expect(workflows.getWorkflowRunById({ runId: 'run-1', workflowName: '' })).resolves.toMatchObject({
      workflowName: 'workflow-a',
    });
  });

  it('returns null for an unknown runId', async () => {
    const store = new InMemoryStore();
    const workflows = (await store.getStore('workflows'))!;

    await expect(workflows.getWorkflowRunById({ runId: 'missing' })).resolves.toBeNull();
  });
});
