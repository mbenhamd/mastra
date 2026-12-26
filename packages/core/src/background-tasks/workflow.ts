import { z } from 'zod';
import { extractExecutionFenceErrorId } from '../agent/durable/execution-fence';
import { TOOL_PERMISSION_DENIED_ERROR_NAME } from '../agent/tool-permission-prefilter';
import { resolveSuspendedToolRunId } from '../agent/utils';
import { InternalSpans } from '../observability';
import { slimProgressChunk } from '../stream/strip-model-snapshots';
import { createStep, createWorkflow } from '../workflows';
import type { SuspendOptions } from '../workflows';
import type { BackgroundTaskManager } from './manager';
import { BACKGROUND_TASK_SHUTDOWN_ABORT_MESSAGE } from './shutdown';
import { BACKGROUND_TASK_REQUIRES_PERMISSION_HOOK_KEY } from './types';
import type { BackgroundTaskStatus } from './types';
import {
  BACKGROUND_TASK_WORKFLOW_ID,
  findErrorNameInCauseChain,
  isBackgroundTaskAbortedError,
  nextAttemptStart,
  suspendEnvelope,
  toolSuspendPayload,
  unwrapSuspendData,
} from './workflow-id';

const NON_RETRYABLE_AUTH_ERROR_NAMES = new Set(['FGADeniedError', TOOL_PERMISSION_DENIED_ERROR_NAME]);

export { BACKGROUND_TASK_ABORTED_ERROR_NAME, BACKGROUND_TASK_WORKFLOW_ID } from './workflow-id';

const inputSchema = z.object({ taskId: z.string() });

const bodyIOSchema = z.object({
  taskId: z.string(),
  done: z.boolean().optional(),
  result: z.unknown().optional(),
});

const bodyOutputSchema = z.object({
  taskId: z.string(),
  done: z.boolean(),
  result: z.unknown().optional(),
});

const WORKFLOW_STATUS_TO_PERSIST = ['suspended', 'pending', 'paused', 'waiting'];

/**
 * Builds the per-task workflow that owns executor + retries.
 *
 * Uses the standard (default) execution engine so the workflow runs entirely
 * in-process on whichever background-task worker calls `run.start()`. This is
 * critical for distributed deployments: routing through the evented pipeline
 * would introduce another competing-consumer hop that could move execution to
 * an orchestration worker or API process without the internal workflow or
 * invocation-bound task context registered.
 *
 * A single `run-attempt` step is the `dountil` body. It invokes the executor,
 * persists the outcome, advances retry bookkeeping, and returns whether the
 * loop is done. Keeping the durable loop body as a step gives each retry the
 * outer run's iteration identity; a nested durable workflow would need a
 * separate iteration-scoped ownership contract before it could be replayed
 * safely.
 *
 * Step bodies close over `manager` directly — the bg-tasks layer is the only
 * consumer of the `@internal` private fields.
 */
export function buildBackgroundTaskWorkflow(manager: BackgroundTaskManager) {
  const runAttemptStep = createStep({
    id: 'run-attempt',
    inputSchema: bodyIOSchema,
    outputSchema: bodyOutputSchema,
    execute: async ({ inputData, abortSignal: workflowAbortSignal, suspend, resumeData, suspendData }) => {
      const { taskId } = inputData;
      const storage = await manager.getStorage();
      const task = await storage.getTask(taskId);
      if (!task || task.status === 'cancelled') {
        manager.deregisterTaskContext(taskId);
        return { taskId, done: true };
      }
      if (manager.isShuttingDown()) {
        manager.deregisterTaskContext(taskId);
        return { taskId, done: true };
      }

      // Resolve the executor. Two paths:
      //   1. Per-task `TaskContext` registered on the producer (in-process).
      //      Carries closure-captured state (e.g. agent memory hooks) and
      //      wins when present.
      //   2. Static executor registered by tool name. Used by remote workers
      //      that received the dispatch via PubSub and don't have access to
      //      the producer's per-task closure. Agent-owned executors are
      //      namespaced as `agentId:toolName` to avoid cross-agent collisions;
      //      we try the namespaced key first, then fall back to the plain key.
      const ctx = manager.taskContexts.get(taskId);
      const executor =
        ctx?.executor ??
        (task.agentId ? manager.getStaticExecutor(`${task.agentId}:${task.toolName}`) : undefined) ??
        manager.getStaticExecutor(task.toolName);
      const failTask = async (errorInfo: { message: string }) => {
        // Fenced on ownership: a worker whose lease was superseded must not
        // commit a terminal state for a task another worker now owns.
        const markedFailed = await storage.updateTask(
          taskId,
          {
            status: 'failed',
            error: errorInfo,
            completedAt: new Date(),
            ownerId: undefined,
            leaseExpiresAt: undefined,
          },
          { expectedOwnerId: manager.ownerId },
        );
        if (markedFailed) {
          const failedTask = await storage.getTask(taskId);
          if (failedTask) {
            await manager.runLocalCompletionHooks(failedTask, 'failed', { error: errorInfo });
            await manager.publishLifecycleEvent('task.failed', failedTask);
          }
        }
        manager.deregisterTaskContext(taskId);
        return { taskId, done: true };
      };
      if (!executor) {
        return failTask({
          message:
            `No executor registered for tool "${task.toolName}". ` +
            `Register the tool on Mastra (so workers can resolve it cross-process) ` +
            `or run the task in the same process as the producer.`,
        });
      }

      // The producing turn gated this call behind an awaited action-time
      // permission hook. The hook closure cannot cross process boundaries or
      // survive cold recovery, so only the producer's per-task TaskContext
      // executor (which revalidates on every attempt) may run it — a
      // statically-resolved executor has no way to revalidate the grant and
      // must fail closed rather than execute on stale authorization.
      if (task.args?.[BACKGROUND_TASK_REQUIRES_PERMISSION_HOOK_KEY] === true && !ctx?.executor) {
        return failTask({
          message:
            `Tool "${task.toolName}" requires an action-time permission revalidation hook ` +
            `that is not available on this worker; denying execution.`,
        });
      }

      // Throttled progress publisher.
      const progressThrottleMs = manager.config.progressThrottleMs;
      const shouldThrottleProgress =
        typeof progressThrottleMs === 'number' && Number.isFinite(progressThrottleMs) && progressThrottleMs > 0;
      let lastProgressEmitMs: number | undefined;
      const onProgress = async (chunk: any) => {
        // An aborted run (cancelled, timed out, or taken over or ended by
        // another worker) has nothing left to report. Its tool may ignore the
        // abort and keep going; its output must not reach anyone.
        if (abortController.signal.aborted) return;
        if (shouldThrottleProgress) {
          const now = Date.now();
          if (lastProgressEmitMs !== undefined && now - lastProgressEmitMs < progressThrottleMs) return;
          lastProgressEmitMs = now;
        }
        await manager.publishLifecycleEvent('task.output', { ...task, chunk: slimProgressChunk(chunk) });
      };

      const abortController = new AbortController();
      if (!manager.registerActiveAbortController(taskId, abortController)) {
        manager.deregisterTaskContext(taskId);
        return { taskId, done: true };
      }
      // Wire the workflow's run-level abort signal into our local controller
      // so `workflow.getRun(taskId).cancel()` propagates to the executor.
      const onWorkflowAbort = () => abortController.abort(new Error('Task cancelled'));
      if (workflowAbortSignal.aborted) {
        abortController.abort(new Error('Task cancelled'));
      } else {
        workflowAbortSignal.addEventListener('abort', onWorkflowAbort, { once: true });
      }
      const timeoutHandle =
        task.timeoutMs === 0
          ? undefined
          : setTimeout(() => {
              abortController.abort(new Error(`Task timed out after ${task.timeoutMs}ms`));
            }, task.timeoutMs);
      const wasShutdownAbort = () =>
        abortController.signal.aborted &&
        abortController.signal.reason instanceof Error &&
        abortController.signal.reason.message === BACKGROUND_TASK_SHUTDOWN_ABORT_MESSAGE;

      // Capture the tool's `suspend` call; the step body suspends the run
      // after the executor returns. The manager stores the task as
      // `suspended`, runs the suspend hooks and publishes `task.suspended`
      // only once the run's suspended snapshot is saved, so a stored
      // suspension can always be resumed. Recording the payload right away
      // also tells shutdown not to cancel a task that has asked (#30226).
      let pendingSuspend: { data?: unknown; suspendOptions?: SuspendOptions } | undefined;
      const wrappedSuspend = async (data?: unknown, suspendOptions?: SuspendOptions) => {
        pendingSuspend = { data, suspendOptions };
        return manager.noteSuspendRequested(taskId, data);
      };
      const suspendRun = async ({ data, suspendOptions }: { data?: unknown; suspendOptions?: SuspendOptions }) => {
        // A worker whose task was cancelled or taken over must not save its
        // suspension over what the task holds now.
        const current = await storage.getTask(taskId);
        if (current?.status !== 'running' || current.ownerId !== manager.ownerId) {
          return { taskId, done: true };
        }
        // Agent-as-tool and workflow-as-tool delegations carry the nested child's
        // runId in `suspendOptions.runId` (sub-agents also set `isAgentSuspend: true`;
        // workflow wrappers pass `runId` without that flag), never in the suspend
        // payload. The resume path below restores it from the step's persisted
        // `suspendData.suspendedToolRunId`, so bridge it into the engine suspend
        // data here. Keep the user-facing `suspendPayload` stored by the manager
        // untouched — this only augments the internal snapshot.
        const delegatedRunId =
          (suspendOptions?.isAgentSuspend || task.toolName.startsWith('workflow-')) &&
          typeof suspendOptions?.runId === 'string' &&
          suspendOptions.runId.length > 0 &&
          suspendOptions.runId !== taskId
            ? suspendOptions.runId
            : undefined;
        const engineData = !delegatedRunId
          ? data
          : data && typeof data === 'object'
            ? { ...(data as Record<string, unknown>), suspendedToolRunId: delegatedRunId }
            : { suspendedToolRunId: delegatedRunId };
        // Named by the attempt this step started (its claim's owner and
        // `startedAt`). Crash recovery restores only a suspension saved by the
        // attempt the task still names, so an answered or superseded one is
        // never asked again.
        return suspend(
          suspendEnvelope(engineData, { ownerId: manager.ownerId, startedAt: task.startedAt?.getTime() ?? 0 }),
          suspendOptions as SuspendOptions,
        );
      };

      const persistAttemptOutcome = async ({
        outcome,
        result,
        error,
      }: {
        outcome: 'success' | 'retry' | 'failed' | 'cancelled' | 'timed_out';
        result?: unknown;
        error?: { id?: string; name?: string; message: string; stack?: string };
      }) => {
        const currentTask = await storage.getTask(taskId);
        if (!currentTask) return { taskId, done: true };

        if (outcome === 'cancelled') {
          manager.deregisterTaskContext(taskId);
          return { taskId, done: true };
        }

        if (outcome === 'timed_out') {
          const status = currentTask.status as string;
          if (status !== 'timed_out' && status !== 'cancelled') {
            const marked = await storage.updateTask(
              taskId,
              {
                status: 'timed_out',
                error: { message: `Task timed out after ${currentTask.timeoutMs}ms` },
                completedAt: new Date(),
                ownerId: undefined,
                leaseExpiresAt: undefined,
              },
              { expectedStatus: 'running', expectedOwnerId: manager.ownerId },
            );
            if (marked) {
              const timedOutTask = await storage.getTask(taskId);
              if (timedOutTask) await manager.publishLifecycleEvent('task.failed', timedOutTask);
            }
          }
          return { taskId, done: true };
        }

        if (outcome === 'success') {
          if ((currentTask.status as BackgroundTaskStatus) === 'cancelled') {
            manager.deregisterTaskContext(taskId);
            return { taskId, done: true };
          }
          const completed = await storage.updateTask(
            taskId,
            {
              status: 'completed',
              result,
              completedAt: new Date(),
              ownerId: undefined,
              leaseExpiresAt: undefined,
            },
            { expectedStatus: 'running', expectedOwnerId: manager.ownerId },
          );
          if (completed) {
            const completedTask = await storage.getTask(taskId);
            if (completedTask) {
              await manager.runLocalCompletionHooks(completedTask, 'completed', { result });
              await manager.publishLifecycleEvent('task.completed', completedTask);
            }
          }
          return { taskId, done: true, result };
        }

        // outcome === 'retry' | 'failed' — authorization denials ('failed')
        // are non-retryable and fall through to the terminal-failure persist.
        if (outcome === 'retry' && currentTask.retryCount < currentTask.maxRetries) {
          // Still `running` and still ours — fence so a superseded worker stops
          // looping instead of racing the current owner's retries.
          const advanced = await storage.updateTask(
            taskId,
            {
              retryCount: currentTask.retryCount + 1,
              error: undefined,
              startedAt: nextAttemptStart(currentTask.startedAt),
            },
            { expectedStatus: 'running', expectedOwnerId: manager.ownerId },
          );
          if (!advanced) return { taskId, done: true };
          return { taskId, done: false };
        }

        // A tool failure is a modeled background-task result, not an engine
        // failure. Persist it and end the loop cleanly; throwing from a loop
        // body would ask the workflow engine to retry the transition itself.
        const errorInfo = error ?? { message: 'Unknown error' };
        const marked = await storage.updateTask(
          taskId,
          {
            status: 'failed',
            error: errorInfo,
            completedAt: new Date(),
            ownerId: undefined,
            leaseExpiresAt: undefined,
          },
          { expectedStatus: 'running', expectedOwnerId: manager.ownerId },
        );
        if (marked) {
          const failedTask = await storage.getTask(taskId);
          if (failedTask) {
            await manager.runLocalCompletionHooks(failedTask, 'failed', { error: errorInfo });
            await manager.publishLifecycleEvent('task.failed', failedTask);
          }
        }
        return { taskId, done: true };
      };

      let outcome: 'success' | 'retry' | 'failed' | 'cancelled' | 'timed_out';
      let attemptResult: unknown;
      let attemptError: { id?: string; name?: string; message: string; stack?: string } | undefined;
      try {
        const args = { ...task.args };
        // Internal enqueue-time marker — never part of the tool's input.
        delete args[BACKGROUND_TASK_REQUIRES_PERMISSION_HOOK_KEY];
        // Suspended-tool run identity is framework-owned: drop any model-authored
        // value and restore only the id persisted in the suspension snapshot.
        delete args.suspendedToolRunId;
        const isTaskResume = suspendData !== undefined;
        const suspendedToolRunId = resolveSuspendedToolRunId(
          (unwrapSuspendData(suspendData) as { suspendedToolRunId?: unknown } | undefined)?.suspendedToolRunId,
        );
        if (isTaskResume && suspendedToolRunId) {
          args.suspendedToolRunId = suspendedToolRunId;
        }
        // The payload this task suspended with, so the resumed tool knows which
        // request it is answering. The step's suspend data may carry the internal
        // `suspendedToolRunId` bridge (see below); strip it back off.
        const suspendPayload = toolSuspendPayload(suspendData);

        attemptResult = await manager.runWithTaskExecutionContext(taskId, task.agentId, () =>
          executor.execute(args, {
            abortSignal: abortController.signal,
            onProgress,
            suspend: wrappedSuspend,
            // On resume the runtime sets `isResume: true` (even for payload-free
            // `resume(taskId, undefined)`), alongside `resumeData` and the
            // suspension snapshot's payload/run ID.
            isResume: isTaskResume,
            resumeData,
            suspendedToolRunId: isTaskResume ? suspendedToolRunId : undefined,
            suspendPayload: isTaskResume ? suspendPayload : undefined,
          }),
        );

        if (pendingSuspend) return suspendRun(pendingSuspend);

        if (wasShutdownAbort()) {
          manager.deregisterTaskContext(taskId);
          outcome = 'cancelled';
        } else {
          outcome = 'success';
        }
      } catch (error: any) {
        const currentTask = await storage.getTask(taskId);
        if (!currentTask || currentTask.status === 'cancelled') {
          manager.deregisterTaskContext(taskId);
          outcome = 'cancelled';
        } else if (wasShutdownAbort() || manager.isShuttingDown()) {
          if (pendingSuspend) return suspendRun(pendingSuspend);
          // Shutdown aborts are local process teardown, not task timeouts.
          manager.deregisterTaskContext(taskId);
          outcome = 'cancelled';
        } else if (isBackgroundTaskAbortedError(error)) {
          // An awaited background task's foreground run cancelled while suspending:
          // cancel the task cleanly without retrying side effects or invoking failure hooks.
          const marked = await storage.updateTask(
            taskId,
            {
              status: 'cancelled',
              completedAt: new Date(),
              ownerId: undefined,
              leaseExpiresAt: undefined,
            },
            { expectedStatus: 'running', expectedOwnerId: manager.ownerId },
          );
          if (marked) {
            const cancelledTask = await storage.getTask(taskId);
            if (cancelledTask) await manager.publishLifecycleEvent('task.cancelled', cancelledTask);
          }
          manager.deregisterTaskContext(taskId);
          outcome = 'cancelled';
        } else {
          const fenceErrorId = extractExecutionFenceErrorId(error);
          const authErrorName = findErrorNameInCauseChain(error, NON_RETRYABLE_AUTH_ERROR_NAMES);
          if (fenceErrorId) {
            // Execution-fence loss is non-retryable and must retain its fence ID so awaiting
            // durable steps recognize ownership loss even without local lease observation.
            outcome = 'failed';
            attemptError = {
              id: fenceErrorId,
              name: error?.name ?? 'RunFenceConflictError',
              message: error?.message ?? 'Execution fenced',
              stack: error?.stack,
            };
          } else if (
            abortController.signal.aborted ||
            error?.message === 'Task cancelled' ||
            error?.message?.startsWith('Task timed out after ')
          ) {
            outcome = 'timed_out';
          } else if (authErrorName) {
            // Authorization denials are non-retryable — retrying cannot succeed
            // and would just burn attempts before surfacing the denial.
            outcome = 'failed';
            attemptError = {
              name: authErrorName,
              message: error?.message ?? 'Authorization denied',
              stack: error?.stack,
            };
          } else {
            outcome = 'retry';
            attemptError = { message: error?.message ?? 'Unknown error', stack: error?.stack };
          }
        }
      } finally {
        clearTimeout(timeoutHandle);
        workflowAbortSignal.removeEventListener('abort', onWorkflowAbort);
        manager.activeAbortControllers.delete(taskId);
      }

      return persistAttemptOutcome({ outcome, result: attemptResult, error: attemptError });
    },
  });

  return createWorkflow({
    id: BACKGROUND_TASK_WORKFLOW_ID,
    inputSchema,
    outputSchema: bodyOutputSchema,
    steps: [runAttemptStep],
    options: {
      shouldPersistSnapshot: ({ workflowStatus }) => WORKFLOW_STATUS_TO_PERSIST.includes(workflowStatus),
      tracingPolicy: { internal: InternalSpans.WORKFLOW },
    },
  })
    .dountil(runAttemptStep, async ({ inputData }) => inputData?.done === true)
    .commit();
}
