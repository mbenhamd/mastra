import { ErrorCategory, ErrorDomain, MastraError } from '../error';
import type { WorkflowsStorage } from '../storage/domains/workflows/base';
import type { WorkflowClaimErrorId } from './lifecycle-errors';
import type { WorkflowExecutionGeneration, WorkflowStepLifecycleStateMap } from './lifecycle-events';
import type { RunStorage } from './run-storage';
import type { WorkflowResumeIntentV1, WorkflowRunState } from './types';

/**
 * Atomically adopts a new lifecycle generation for a restart or time-travel
 * execution on stores that fence the row's lifetime discriminator.
 *
 * The claim names the generation it succeeds: a write carrying a fresh
 * generation without one is indistinguishable from a delayed dead-lifetime
 * write on fenced storage, and a rejected claim means another lifetime owns
 * the run — the caller must stand down rather than execute unowned work the
 * step-persist fences would drop as `stale_execution`.
 *
 * Throws `WORKFLOW_RESTART_NOT_CLAIMED` when the compare-and-set loses, so a
 * stranded-run recovery sweep or a racing restart never enters the execution
 * engine for a lifetime it does not own.
 */
export async function claimWorkflowRestart({
  runStorage,
  workflowsStore,
  snapshot,
  lifecycleExecution,
  workflowId,
  runId,
  resumeIntent,
}: {
  runStorage?: RunStorage;
  workflowsStore: WorkflowsStorage | undefined;
  snapshot: WorkflowRunState;
  lifecycleExecution: {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  };
  workflowId: string;
  runId: string;
  /**
   * The accepted resume this restart continues (PF-7806). The claim re-keys it
   * to the lineage it installs, so a crash before the continued step records
   * its own progress still leaves it restartable.
   */
  resumeIntent?: WorkflowResumeIntentV1;
}): Promise<void> {
  if (!workflowsStore) return;

  const carriedIntent =
    resumeIntent === undefined
      ? {}
      : {
          resumeIntent: {
            ...resumeIntent,
            executionGeneration: lifecycleExecution.executionGeneration,
            lifecycleResumeAttempt: lifecycleExecution.lifecycleResumeAttempt,
          },
        };

  const concurrentCas = workflowsStore.supportsConcurrentUpdates();
  if (!concurrentCas) {
    // No compare-and-set: install the fresh generation unconditionally. Adapters that
    // declare they do not implement `updateWorkflowState` (Cloudflare D1/KV/DO, ClickHouse,
    // LanceDB) get the adopted lineage through the snapshot instead, so restart()/timeTravel()
    // keep working there (upstream #27313 skips the claim).
    const nonCasOpts = {
      status: 'running' as const,
      executionGeneration: lifecycleExecution.executionGeneration,
      lifecycleResumeAttempt: lifecycleExecution.lifecycleResumeAttempt,
      lifecycleStepStates: lifecycleExecution.lifecycleStepStates,
      ...carriedIntent,
    };
    if (runStorage) {
      await runStorage.updateHeader(nonCasOpts);
    } else if (supportsWorkflowStateUpdate(workflowsStore)) {
      await workflowsStore.updateWorkflowState({
        workflowName: workflowId,
        runId,
        opts: nonCasOpts,
      });
    } else {
      await workflowsStore.persistWorkflowSnapshot({
        workflowName: workflowId,
        runId,
        snapshot: {
          ...snapshot,
          status: 'running',
          executionGeneration: lifecycleExecution.executionGeneration,
          lifecycleResumeAttempt: lifecycleExecution.lifecycleResumeAttempt,
          lifecycleStepStates: lifecycleExecution.lifecycleStepStates,
          ...carriedIntent,
        },
      });
    }
    return;
  }
  const casOpts = {
    status: 'running' as const,
    executionGeneration: lifecycleExecution.executionGeneration,
    lifecycleResumeAttempt: lifecycleExecution.lifecycleResumeAttempt,
    lifecycleStepStates: lifecycleExecution.lifecycleStepStates,
    ...carriedIntent,
    expectedStatus: snapshot.status,
    // A pre-upgrade `running` snapshot carries no lineage fields, so
    // name the absent generation explicitly: the guard then fails for a
    // second claimant that loaded the same legacy row after the winner
    // installed its generation, instead of degrading to status alone.
    expectedExecutionGeneration: snapshot.executionGeneration ?? null,
    expectedLifecycleResumeAttempt: snapshot.lifecycleResumeAttempt ?? 0,
  };
  const claimed = runStorage
    ? await runStorage.updateHeader(casOpts)
    : await workflowsStore.updateWorkflowState({
        workflowName: workflowId,
        runId,
        opts: casOpts,
      });
  if (claimed) return;

  const current = runStorage
    ? await runStorage.loadHeader()
    : await workflowsStore.loadWorkflowSnapshot({ workflowName: workflowId, runId });
  throw workflowRestartNotClaimedError({
    workflowId,
    runId,
    expected: {
      status: snapshot.status ?? 'unknown',
      executionGeneration: snapshot.executionGeneration ?? 'absent',
      lifecycleResumeAttempt: snapshot.lifecycleResumeAttempt ?? 'unknown',
    },
    actual: {
      status: current?.status ?? 'missing',
      executionGeneration: current?.executionGeneration ?? 'missing',
      lifecycleResumeAttempt: current?.lifecycleResumeAttempt ?? 'missing',
    },
  });
}

/**
 * Whether the adapter implements `updateWorkflowState`. Adapters without it (Cloudflare
 * D1/KV/DO, ClickHouse, LanceDB) declare `supportsWorkflowStateUpdate(): false`; an
 * adapter that does not declare the capability is assumed to implement the method, and
 * any error it throws still propagates.
 */
function supportsWorkflowStateUpdate(workflowsStore: WorkflowsStorage): boolean {
  const declared = (workflowsStore as { supportsWorkflowStateUpdate?: () => boolean }).supportsWorkflowStateUpdate;
  return typeof declared === 'function' ? declared.call(workflowsStore) !== false : true;
}

/**
 * The claim-loss error shared by the compare-and-set guard and the
 * pre-adoption re-read. Both detect the durable row moving to another
 * generation before the caller could adopt its minted lineage: the CAS loses
 * outright, or a second claimant supersedes the freshly claimed `running`
 * record while the first is still between claim and adoption.
 */
export function workflowRestartNotClaimedError({
  workflowId,
  runId,
  expected,
  actual,
}: {
  workflowId: string;
  runId: string;
  expected: {
    status: string;
    executionGeneration: string;
    lifecycleResumeAttempt: number | string;
  };
  actual: {
    status: string;
    executionGeneration: string;
    lifecycleResumeAttempt: number | string;
  };
}): MastraError {
  return new MastraError({
    id: 'WORKFLOW_RESTART_NOT_CLAIMED' satisfies WorkflowClaimErrorId,
    domain: ErrorDomain.MASTRA_WORKFLOW,
    category: ErrorCategory.USER,
    text:
      `This workflow run could not be claimed for a new lifecycle execution. Workflow "${workflowId}" run "${runId}" ` +
      `changed before the claim was adopted, so another generation owns it now. ` +
      `Only one restart() or timeTravel() may adopt a given run state; re-read the run state before trying again.`,
    details: {
      workflowId,
      runId,
      expectedStatus: expected.status,
      actualStatus: actual.status,
      expectedExecutionGeneration: expected.executionGeneration,
      actualExecutionGeneration: actual.executionGeneration,
      expectedLifecycleResumeAttempt: expected.lifecycleResumeAttempt,
      actualLifecycleResumeAttempt: actual.lifecycleResumeAttempt,
    },
  });
}
