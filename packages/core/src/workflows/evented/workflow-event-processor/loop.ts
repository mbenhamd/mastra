import { RequestContext } from '../../../di';
import { getErrorFromUnknown } from '../../../error';
import type { PubSub } from '../../../events';
import { isStaleExecutionResult } from '../../../storage/types';
import type { UpdateWorkflowResultsResult } from '../../../storage/types';
import { isFrameworkCondition } from '../../framework-condition';
import type { StepFlowEntry, StepResult } from '../../index';
import type { RunStorage } from '../../run-storage';
import { getEntryId, getEntryWorkflow } from '../../step-entry';
import { WORKFLOW_TERMINAL_FOREACH_RUN_KEY } from '../../terminal-continuation/types';
import { resolveForeachConcurrency } from '../../utils';
import {
  getPersistedRequestContext,
  isNonRedeliverable,
  markNonRedeliverable,
  resolveCurrentState,
  runExpectsPersistedRow,
  RunFailure,
} from '../helpers';
import type { StepExecutor } from '../step-executor';
import { createPendingMarker } from '../types';
import {
  aggregateEventedForeachSuspensions,
  assertValidEventedForeachSuspensionResults,
  isEventedForeachSuspensionResult,
  restoreEventedForeachSuspensionPayloads,
} from './foreach-suspension';
import { currentStorageVersion } from './storage-scope';
import type { ProcessorArgs } from './index';

const FOREACH_QUEUED = '__mastra_foreach_queued__';

/**
 * A queued foreach slot: exactly the engine marker, optionally carrying the
 * nested child run id a restart must reuse (upstream #26368). A user output
 * that merely contains the marker key among other fields is not a marker (fork).
 */
export function isQueuedForeachIteration(value: unknown): value is { [FOREACH_QUEUED]: true; nestedRunId?: string } {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false;
  const record = value as Record<string, unknown>;
  if (!Object.hasOwn(record, FOREACH_QUEUED) || record[FOREACH_QUEUED] !== true) return false;
  return Object.keys(record).every(
    key => key === FOREACH_QUEUED || (key === 'nestedRunId' && typeof record.nestedRunId === 'string'),
  );
}

/**
 * Returns true when an `updateWorkflowResults` write fell back to the `{}`
 * missing-record result: no snapshot row exists for the run. Only a run
 * whose own `shouldPersistSnapshot` opted out (a transient nested execution)
 * may continue on that path — a durable row that disappeared was deleted
 * mid-flight, so the handler must stop before publishing further iteration
 * events. The discriminator is the run's own persistence decision, not the
 * parent workflow's (see `runExpectsPersistedRow`).
 */
function isMissingRecordResult(write: UpdateWorkflowResultsResult | undefined): boolean {
  return write !== undefined && !isStaleExecutionResult(write) && Object.keys(write).length === 0;
}

function isDeletedRunResultWrite(
  write: UpdateWorkflowResultsResult | undefined,
  workflow: ProcessorArgs['workflow'],
  parentWorkflow: ProcessorArgs['parentWorkflow'],
  stepResults: ProcessorArgs['stepResults'],
): boolean {
  return isMissingRecordResult(write) && runExpectsPersistedRow(workflow, parentWorkflow, stepResults);
}

export async function evaluateLoopCondition(
  args: Omit<ProcessorArgs, 'workflow'>,
  step: Extract<StepFlowEntry, { type: 'loop' }>,
  stepExecutor: StepExecutor,
  stepResult: StepResult<any, any, any, any>,
) {
  const evaluation = stepExecutor.evaluateCondition({
    workflowId: args.workflowId,
    condition: step.condition,
    runId: args.runId,
    // The body's latest result only arrives as stepResult, so expose it to the condition's
    // getStepResult(body) the way the default engine does (handlers/control-flow.ts).
    stepResults: { ...args.stepResults, [getEntryId(step.step)]: stepResult },
    state: resolveCurrentState({ stepResult, stepResults: args.stepResults, state: args.state }),
    requestContext: new RequestContext(Object.entries(args.requestContext ?? {}) as any),
    actor: args.actor,
    inputData: stepResult.status === 'success' ? stepResult.output : undefined,
    resumeData: args.resumeData,
    abortController: new AbortController(),
    retryCount: args.retryCount ?? 0,
    iterationCount: (args.stepResults[getEntryId(step.step)]?.metadata?.iterationCount ?? 0) + 1,
  });
  return evaluation.catch(error => {
    if (isFrameworkCondition(step.condition)) throw error;
    // Redelivery would run the user condition again, and a step body before it.
    throw userCallbackError(error);
  });
}

/** A user callback's error, marked so its delivery is not retried. */
function userCallbackError(error: unknown): Error {
  // A frozen error cannot take the marker, so wrap it.
  const markable =
    typeof error === 'object' && error !== null && !Object.isExtensible(error)
      ? new Error(String((error as { message?: unknown }).message ?? error), { cause: error })
      : error;
  return markNonRedeliverable(getErrorFromUnknown(markable, { serializeStack: false }));
}

/** The loop step's result when its condition throws. */
export function failedLoopStep(result: StepResult<any, any, any, any>, error: Error): StepResult<any, any, any, any> {
  return {
    status: 'failed',
    error,
    payload: result.payload,
    startedAt: result.startedAt ?? Date.now(),
    endedAt: Date.now(),
    nonRetryable: true,
    metadata: result.metadata,
  };
}

export async function processWorkflowLoop(
  {
    workflow,
    workflowId,
    prevResult,
    runId,
    executionGeneration,
    lifecycleResumeAttempt,
    lifecycleStepStates,
    executionPath,
    stepResults,
    activeStepsPath,
    resumeSteps,
    resumeData,
    parentWorkflow,
    requestContext,
    actor,
    retryCount = 0,
    perStep,
    state,
    outputOptions,
    guardedOnlySnapshotId,
  }: ProcessorArgs,
  {
    pubsub,
    runStorage,
    stepExecutor,
    step,
    stepResult,
    ownerWorkflow,
    savedCondition,
    replayedIterationCount,
  }: {
    pubsub: PubSub;
    runStorage: RunStorage;
    stepExecutor: StepExecutor;
    step: Extract<StepFlowEntry, { type: 'loop' }>;
    stepResult: StepResult<any, any, any, any>;
    /**
     * The live workflow owning the loop, when `workflow` is the parent
     * descriptor of a nested loop body that just ended; its options bound the
     * stored request context (PF-6182).
     */
    ownerWorkflow?: ProcessorArgs['workflow'];
    savedCondition?: boolean;
    /**
     * The count already stored for this completion by an earlier delivery's `loopAgain`. A replay
     * must report the same count instead of advancing it a second time.
     */
    replayedIterationCount?: number;
  },
) {
  const lifecycleExecution = { executionGeneration, lifecycleResumeAttempt, lifecycleStepStates };

  // Get current state from stepResult, stepResults or passed state
  const currentState = resolveCurrentState({ stepResult, stepResults, state });

  const prevIterationCount = stepResults[getEntryId(step.step)]?.metadata?.iterationCount ?? 0;
  const iterationCount = replayedIterationCount ?? prevIterationCount + 1;
  const loopCondition =
    savedCondition ??
    (await evaluateLoopCondition(
      {
        workflowId,
        runId,
        executionPath,
        stepResults,
        activeStepsPath,
        resumeSteps,
        resumeData,
        requestContext,
        actor,
        retryCount,
        state: currentState,
        prevResult,
      },
      step,
      stepExecutor,
      stepResult,
    ));

  const previousLoopResult = stepResults[getEntryId(step.step)] ?? stepResult;
  const previousLoopMetadata = previousLoopResult?.metadata ?? {};
  const { nestedRunId: _completedNestedRunId, ...nextIterationMetadata } = previousLoopMetadata;
  // Upstream #28054 carries the completed body's metadata (its occurrence stamp) into the next
  // iteration; the completed child run id stays cleared (fork nested ownership).
  const { nestedRunId: _completedBodyNestedRunId, ...completedBodyMetadata } = stepResult.metadata ?? {};
  const nextIterationResult: StepResult<any, any, any, any> = {
    ...previousLoopResult,
    metadata: { ...nextIterationMetadata, ...completedBodyMetadata, iterationCount },
  };
  const loopAgain = async () => {
    // On storage v2 the body's dispatch loads step results from the stored run, not this message.
    // (Before the body's first result is stored this is only the count, as on the v1 message.)
    if (currentStorageVersion() === 2) {
      await runStorage.writeStepResult({
        stepId: getEntryId(step.step),
        // Unguarded stores have no committed body result here; record the next iteration as
        // started with its input, so a restart re-runs it instead of a body with no input.
        result:
          savedCondition === undefined
            ? {
                status: 'running',
                payload: stepResult.status === 'success' ? stepResult.output : undefined,
                startedAt: Date.now(),
                metadata: nextIterationResult.metadata,
              }
            : (nextIterationResult as StepResult<any, any, any, any>),
        requestContext: getPersistedRequestContext(requestContext, ownerWorkflow ?? workflow),
        // The body's state as of this iteration, next to its next input: a restart then resumes
        // from the state its input belongs to instead of the previous iteration's.
        state: currentState,
      });
    } else if (await persistNextIteration()) return;
    await pubsub.publish('workflows', { type: 'workflow.step.run', runId, data: loopAgainData });
  };

  // When the loop body runs again, it's a fresh iteration — not a resume — so drop any
  // resume metadata. Otherwise the body would keep receiving the same resumeData on every
  // iteration (and e.g. never re-suspend).
  const loopAgainData = {
    ...lifecycleExecution,
    parentWorkflow,
    workflowId,
    runId,
    executionPath,
    resumeSteps: [] as string[],
    // Carry the iteration count forward on the loop body's stepResults entry. The
    // loop-again path does not merge the body result back into stepResults[bodyStepId]
    // (only prevResult carries it), and the evented step executor never writes
    // iterationCount, so without this the next processWorkflowLoop re-reads 0 and the
    // condition is always evaluated with iterationCount === 1 (an infinite loop when
    // termination depends on the count). Mirrors the default engine, which stamps
    // metadata.iterationCount onto the step result. See handlers/step.ts.
    stepResults: { ...stepResults, [getEntryId(step.step)]: nextIterationResult },
    prevResult: stepResult,
    resumeData: undefined,
    activeStepsPath,
    requestContext,
    actor,
    // Each iteration gets the body's full retry budget, as on the default engine.
    retryCount: 0,
    perStep,
    state: currentState,
    outputOptions,
    guardedOnlySnapshotId,
  };
  const loopEndData = {
    ...lifecycleExecution,
    parentWorkflow,
    workflowId,
    runId,
    executionPath,
    resumeSteps,
    stepResults,
    prevResult: stepResult,
    resumeData,
    activeStepsPath,
    requestContext,
    actor,
    perStep,
    state: currentState,
    outputOptions,
    guardedOnlySnapshotId,
  };
  // Upstream #28054: when the loop decision was committed under a completion
  // guard (`savedCondition`), the stored body result must stay the completed,
  // decided occurrence until the next iteration actually starts, so a worker
  // that dies before publishing it can be recovered from the saved result
  // without repeating the body. The fork still clears the completed nested
  // child run id at this boundary (nested ownership) and still fences the
  // write to this lifetime. Unguarded stores keep the fork's next-iteration row.
  const persistedNextIteration: StepResult<any, any, any, any> =
    savedCondition !== undefined
      ? { ...stepResult, metadata: completedBodyMetadata }
      : {
          status: 'running',
          payload: previousLoopResult.payload,
          startedAt: previousLoopResult.startedAt ?? Date.now(),
          metadata: nextIterationResult.metadata,
        };
  const persistNextIteration = async () => {
    const write = (
      await runStorage.writeStepResult({
        stepId: getEntryId(step.step),
        result: persistedNextIteration,
        requestContext: getPersistedRequestContext(requestContext, ownerWorkflow ?? workflow),
      })
    )?.results;
    return isStaleExecutionResult(write) || isDeletedRunResultWrite(write, workflow, parentWorkflow, stepResults);
  };

  if (step.loopType === 'dountil') {
    if (loopCondition) {
      await pubsub.publish('workflows', { type: 'workflow.step.end', runId, data: loopEndData });
    } else {
      await loopAgain();
    }
  } else if (loopCondition) {
    await loopAgain();
  } else {
    await pubsub.publish('workflows', { type: 'workflow.step.end', runId, data: loopEndData });
  }
}

interface ForEachDeps {
  pubsub: PubSub;
  runStorage: RunStorage;
  step: Extract<StepFlowEntry, { type: 'foreach' }>;
  /** The run was just resumed at this foreach, with or without resume data. */
  isResumeTarget?: boolean;
}

export async function processWorkflowForEach(args: ProcessorArgs, deps: ForEachDeps) {
  try {
    return await advanceForEach(args, deps);
  } catch (error) {
    if (!isNonRedeliverable(error)) throw error;
    // The concurrency function threw. Fail the run at the foreach step, so the failed step
    // is recorded and streamed.
    const stepId = getEntryId(deps.step.step);
    const failed: StepResult<any, any, any, any> = {
      status: 'failed',
      error: error as Error,
      payload: (args.prevResult as any)?.output,
      startedAt: Date.now(),
      endedAt: Date.now(),
      nonRetryable: true,
    };
    const { workflow: _workflow, ...run } = args;
    const failRun = {
      ...run,
      executionPath: [args.executionPath[0]!],
      stepResults: { ...args.stepResults, [stepId]: failed },
      prevResult: failed,
      state: resolveCurrentState({ stepResults: args.stepResults, state: args.state }),
    };
    try {
      await deps.pubsub.publish('workflows', { type: 'workflow.fail', runId: args.runId, data: failRun });
    } catch {
      // A plain throw here would be redelivered and call the concurrency function again.
      throw markNonRedeliverable(new RunFailure(error as Error, failRun));
    }
  }
}

async function advanceForEach(
  {
    workflow,
    workflowId,
    prevResult,
    runId,
    executionGeneration,
    lifecycleResumeAttempt,
    lifecycleStepStates,
    executionPath,
    stepResults,
    activeStepsPath,
    resumeSteps,
    timeTravel,
    restart,
    resumeData,
    resumeLabel,
    replayedByRestart,
    parentWorkflow,
    requestContext,
    actor,
    perStep,
    state,
    outputOptions,
    guardedOnlySnapshotId,
    forEachIndex,
  }: ProcessorArgs,
  { pubsub, runStorage, step, isResumeTarget = false }: ForEachDeps,
) {
  const lifecycleExecution = { executionGeneration, lifecycleResumeAttempt, lifecycleStepStates };
  const reqContext = new RequestContext(Object.entries(requestContext ?? {}) as any);

  // A fenced (stale-lifetime) write means this foreach's run moved to a
  // different execution generation: stop before advancing stepResults or
  // publishing further iteration events. A `{}` missing-record write means
  // the row was deleted mid-flight — also terminal unless the run's own
  // persistence decision opted out (a transient nested execution).
  const stopOnStaleWrite = (write: UpdateWorkflowResultsResult | undefined, _stepId: string): boolean => {
    if (!isStaleExecutionResult(write) && !isDeletedRunResultWrite(write, workflow, parentWorkflow, stepResults))
      return false;
    return true;
  };

  // Restart checkpoints may point at an iteration, but the coordinator advances the workflow path.
  if (restart) executionPath = [executionPath[0]!];

  // Get current state from stepResults or passed state
  const currentState = resolveCurrentState({ stepResults, state });
  const resolveConcurrency = () => {
    try {
      return resolveForeachConcurrency(step.opts, {
        inputData: (prevResult as any)?.output,
        getInitData: () => (stepResults as any)?.input,
        requestContext: reqContext,
      });
    } catch (error) {
      throw userCallbackError(error);
    }
  };
  const currentResult: Extract<StepResult<any, any, any, any>, { status: 'success' }> = stepResults[
    getEntryId(step.step)
  ] as any;
  let durableIterationResults: unknown[] | undefined;

  try {
    if (Array.isArray(currentResult?.output)) {
      assertValidEventedForeachSuspensionResults(currentResult.output);
      durableIterationResults = restoreEventedForeachSuspensionPayloads(
        currentResult.output,
        currentResult.suspendPayload?.__workflow_meta?.foreachOutput,
      );
    }
  } catch (error) {
    await pubsub.publish('workflows', {
      type: 'workflow.fail',
      runId,
      data: {
        ...lifecycleExecution,
        parentWorkflow,
        workflowId,
        runId,
        executionPath,
        resumeSteps,
        stepResults,
        prevResult: {
          status: 'failed',
          error: error instanceof Error ? error : new Error('Invalid evented foreach suspension state'),
        },
        activeStepsPath,
        requestContext,
        state: currentState,
        outputOptions,
      },
    });
    return;
  }

  const idx = currentResult?.output?.length ?? 0;
  const targetLen = (prevResult as any)?.output?.length ?? 0;

  // Fork: aggregate every iteration's durable suspension state (fails closed on a corrupted
  // envelope). The step-level payload still mirrors the first suspension for user-facing
  // compatibility; upstream #25639 keeps the step's existing workflow metadata.
  const publishSuspendedState = async () => {
    let suspension: ReturnType<typeof aggregateEventedForeachSuspensions>;
    try {
      suspension = aggregateEventedForeachSuspensions(durableIterationResults ?? currentResult.output);
    } catch (error) {
      await pubsub.publish('workflows', {
        type: 'workflow.fail',
        runId,
        data: {
          ...lifecycleExecution,
          parentWorkflow,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          stepResults,
          prevResult: {
            status: 'failed',
            error: error instanceof Error ? error : new Error('Invalid workflow resume label metadata'),
          },
          activeStepsPath,
          requestContext,
          state: currentState,
          outputOptions,
        },
      });
      return;
    }
    if (!suspension) return;

    const suspendMeta: {
      foreachIndex?: number;
      resumeLabels?: Record<string, { stepId: string; foreachIndex?: number }>;
    } = {
      foreachIndex: suspension.firstSuspendedIndex,
    };
    if (Object.keys(suspension.resumeLabels).length > 0) {
      suspendMeta.resumeLabels = suspension.resumeLabels;
    }

    const aggregatedSuspendPayload = {
      ...suspension.firstSuspendPayload,
      __workflow_meta: {
        ...(currentResult?.suspendPayload?.__workflow_meta ?? {}),
        ...(suspension.firstSuspendPayload?.__workflow_meta ?? {}),
        ...suspendMeta,
        foreachOutput: suspension.foreachOutput,
      },
    };

    // Re-suspend the workflow - there are still pending iterations
    // Use workflow.step.end with suspended status to update storage
    await pubsub.publish('workflows', {
      type: 'workflow.step.end',
      runId,
      data: {
        ...lifecycleExecution,
        parentWorkflow,
        workflowId,
        runId,
        executionPath,
        resumeSteps,
        stepResults: {
          ...stepResults,
          [getEntryId(step.step)]: {
            ...currentResult,
            status: 'suspended',
            suspendedAt: Date.now(),
            suspendPayload: aggregatedSuspendPayload,
          },
        },
        prevResult: {
          status: 'suspended',
          output: currentResult.output,
          suspendPayload: aggregatedSuspendPayload,
          payload: currentResult.payload,
          startedAt: currentResult.startedAt,
          suspendedAt: Date.now(),
        },
        activeStepsPath,
        requestContext,
        actor,
        state: currentState,
        outputOptions,
        guardedOnlySnapshotId,
      },
    });
  };

  // Handle resume with forEachIndex: kick off the targeted iteration resume
  if (forEachIndex !== undefined && resumeSteps?.length > 0 && idx > 0) {
    // Validate forEachIndex is within bounds to fail loudly instead of silently no-op
    const outputArray = currentResult?.output;
    const outputLength = Array.isArray(outputArray) ? outputArray.length : 0;
    if (!Array.isArray(outputArray) || forEachIndex < 0 || forEachIndex >= outputLength) {
      const error = new Error(
        `Invalid forEachIndex ${forEachIndex} for forEach resume: ` +
          `expected index in range [0, ${outputLength - 1}] but output array has length ${outputLength}`,
      );
      await pubsub.publish('workflows', {
        type: 'workflow.fail',
        runId,
        data: {
          ...lifecycleExecution,
          parentWorkflow,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          stepResults,
          prevResult: { status: 'failed', error },
          activeStepsPath,
          requestContext,
          actor,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        },
      });
      return;
    }

    // Check if the target iteration is suspended
    const iterationResult = currentResult?.output?.[forEachIndex];
    if (isEventedForeachSuspensionResult(iterationResult) || iterationResult === null) {
      // Only pass resumeData to the targeted iteration
      const isNestedWorkflow = getEntryWorkflow(step.step) !== null;
      const targetArray = (prevResult as any)?.output;
      const iterationPrevResult =
        isNestedWorkflow && prevResult.status === 'success' && Array.isArray(targetArray)
          ? { status: 'success' as const, output: targetArray[forEachIndex] }
          : prevResult;

      await pubsub.publish('workflows', {
        type: 'workflow.step.run',
        runId,
        data: {
          ...lifecycleExecution,
          parentWorkflow,
          workflowId,
          runId,
          executionPath: [executionPath[0]!, forEachIndex],
          resumeSteps,
          timeTravel,
          restart,
          stepResults,
          prevResult: iterationPrevResult,
          resumeData,
          resumeLabel,
          ...(replayedByRestart ? { replayedByRestart } : {}),
          activeStepsPath,
          requestContext,
          actor,
          perStep,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        },
      });
      return;
    }

    // If forEachIndex was provided but the iteration is already complete,
    // check if there are still pending (null or suspended) iterations.
    // If so, re-suspend the workflow to wait for those to be resumed.
    const hasActiveIterations = currentResult.output.some((result: any) => result === null);
    if (hasActiveIterations) {
      // A sibling is already in flight. Its completion event owns the next
      // transition; persisting a label-less suspension here would orphan it.
      return;
    }

    const suspendedIterations = currentResult.output.filter(isEventedForeachSuspensionResult);
    if (suspendedIterations.length > 0) {
      await publishSuspendedState();
      return;
    }

    // forEachIndex was provided but the target iteration is already complete,
    // and there are no pending iterations. The workflow step.end handler will
    // advance the workflow. This is expected behavior for completed forEach loops.
    return;
  }

  // Handle bulk resume: when the foreach is resumed without a forEachIndex, resume
  // suspended iterations up to the concurrency limit. Resume data is optional, as on
  // the default engine.
  if ((resumeData !== undefined || isResumeTarget) && forEachIndex === undefined && currentResult?.output?.length > 0) {
    const suspendedIndices: number[] = [];
    for (let i = 0; i < currentResult.output.length; i++) {
      const iterResult = currentResult.output[i];
      if (isEventedForeachSuspensionResult(iterResult)) {
        suspendedIndices.push(i);
      }
    }

    if (suspendedIndices.length > 0) {
      // Limit resumption to concurrency value (like initial execution)
      const concurrency = resolveConcurrency();
      const indicesToResume = suspendedIndices.slice(0, concurrency);

      // Reset suspended iterations to "pending" state before re-running them.
      //
      // Why PendingMarker instead of null?
      // The storage merge logic treats null as "keep existing value" to prevent
      // completed results from being overwritten by concurrent iterations that
      // haven't finished yet. But when resuming, we need to force-reset the
      // suspended result to null so the iteration can run fresh.
      //
      // PendingMarker ({ __mastra_pending__: true }) tells the storage layer
      // "force this to null, don't preserve the existing suspended result."
      // See inmemory.ts updateWorkflowResults for the merge logic.
      const updatedOutput = [...currentResult.output];
      for (const suspIdx of indicesToResume) {
        updatedOutput[suspIdx] = createPendingMarker() as any;
      }

      const resumeWrite = (
        await runStorage.mergeStepResult({
          stepId: getEntryId(step.step),
          result: {
            ...currentResult,
            output: updatedOutput,
          } as any,
          requestContext: getPersistedRequestContext(requestContext, workflow),
        })
      )?.results;
      if (stopOnStaleWrite(resumeWrite, getEntryId(step.step))) return;

      // Check if inner step is a nested workflow
      const isNestedWorkflow = getEntryWorkflow(step.step) !== null;

      // Resume iterations up to concurrency limit
      // Wrap in try-catch to prevent partial state issues if some publishes fail
      for (const suspIdx of indicesToResume) {
        const targetArray = (prevResult as any)?.output;
        const iterationPrevResult =
          isNestedWorkflow && prevResult.status === 'success' && Array.isArray(targetArray)
            ? { status: 'success' as const, output: targetArray[suspIdx] }
            : prevResult;

        try {
          await pubsub.publish('workflows', {
            type: 'workflow.step.run',
            runId,
            data: {
              ...lifecycleExecution,
              parentWorkflow,
              workflowId,
              runId,
              executionPath: [executionPath[0]!, suspIdx],
              resumeSteps,
              timeTravel,
              restart,
              stepResults,
              prevResult: iterationPrevResult,
              resumeData,
              ...(replayedByRestart ? { replayedByRestart } : {}),
              activeStepsPath,
              requestContext,
              actor,
              perStep,
              state: currentState,
              outputOptions,
              guardedOnlySnapshotId,
            },
          });
        } catch {
          // Log error but continue - the iteration will be picked up on next resume
          // State was already updated, so no data loss
        }
      }
      return;
    }
  }
  const stepId = getEntryId(step.step);
  const preservedForeachOutput = currentResult?.suspendPayload?.__workflow_meta?.foreachOutput;
  const preservedForeachEntries = Array.isArray(preservedForeachOutput)
    ? preservedForeachOutput
    : preservedForeachOutput && typeof preservedForeachOutput === 'object'
      ? preservedForeachOutput
      : undefined;

  // Time travel reconstructs the target step without its output. Restore only
  // durable successes and queue every failed or unfinished iteration for replay.
  if (
    timeTravel &&
    (!Array.isArray(currentResult?.output) ||
      currentResult.output.length === 0 ||
      currentResult.output.some((result: any) => result?.status === 'failed')) &&
    preservedForeachEntries &&
    Object.keys(preservedForeachEntries).length > 0
  ) {
    const progressLength = Math.max(
      targetLen,
      ...Object.keys(preservedForeachEntries)
        .map(Number)
        .filter(Number.isSafeInteger)
        .map(index => index + 1),
    );
    currentResult.output = Array.from({ length: progressLength }, (_unused, index) => {
      const iterationResult = (preservedForeachEntries as Record<number, any>)[index];
      return iterationResult?.status === 'success'
        ? iterationResult.output
        : ({ [FOREACH_QUEUED]: true } as { [FOREACH_QUEUED]: true });
    });

    // Drop failure records from the previous attempt so a replayed iteration that fails
    // again is treated as the first failure and fails the run (upstream #26651).
    const withoutFailedAttempts = (iterationResult: any) =>
      iterationResult?.status === 'failed' ? null : iterationResult;
    currentResult.suspendPayload = {
      ...currentResult.suspendPayload,
      __workflow_meta: {
        ...currentResult.suspendPayload?.__workflow_meta,
        foreachOutput: Array.isArray(preservedForeachEntries)
          ? preservedForeachEntries.map(withoutFailedAttempts)
          : Object.fromEntries(
              Object.entries(preservedForeachEntries).map(([index, iterationResult]) => [
                index,
                withoutFailedAttempts(iterationResult),
              ]),
            ),
      },
    };

    const restoreWrite = (
      await runStorage.mergeStepResult({
        stepId,
        result: currentResult,
        requestContext: getPersistedRequestContext(requestContext, workflow),
      })
    )?.results;
    if (stopOnStaleWrite(restoreWrite, stepId)) return;
    stepResults[stepId] = currentResult;
  }

  if (
    restart &&
    !restart.isForeachRestarted &&
    Array.isArray(currentResult?.output) &&
    currentResult.output.some((result: any) => result === null)
  ) {
    const unfinishedCount = currentResult.output.filter((result: any) => result === null).length;
    currentResult.output = currentResult.output.map((result: any, index: number) => {
      if (result !== null) return result;
      const nestedRunId =
        currentResult.metadata?.foreachNestedRunIds?.[index] ??
        // Fork: nested foreach children record their run id in the terminal-continuation map.
        currentResult.metadata?.__workflow_meta?.[WORKFLOW_TERMINAL_FOREACH_RUN_KEY]?.[String(index)] ??
        (!currentResult.metadata?.foreachNestedRunIds &&
        unfinishedCount === 1 &&
        restart.activeStepsPath?.[stepId]?.[1] === index
          ? currentResult.metadata?.nestedRunId
          : undefined);
      return { [FOREACH_QUEUED]: true, ...(nestedRunId ? { nestedRunId } : {}) };
    });

    const restoreWrite = (
      await runStorage.mergeStepResult({
        stepId,
        result: currentResult,
        requestContext: getPersistedRequestContext(requestContext, workflow),
      })
    )?.results;
    if (stopOnStaleWrite(restoreWrite, stepId)) return;
    stepResults[stepId] = currentResult;
  }

  const queuedIndices = Array.isArray(currentResult?.output)
    ? currentResult.output.flatMap((result: any, index: number) => (isQueuedForeachIteration(result) ? [index] : []))
    : [];
  if (queuedIndices.length > 0) {
    const concurrency = resolveConcurrency();
    const runningCount = currentResult.output.filter((result: any) => result === null).length;
    // Fork: only an engine suspension envelope is a suspended iteration; a user output may carry `status`.
    const suspendedIndices = currentResult.output.flatMap((result: any, index: number) =>
      isEventedForeachSuspensionResult(result) ? [index] : [],
    );
    const indicesToRun = queuedIndices.slice(0, Math.max(0, concurrency - runningCount - suspendedIndices.length));
    if (indicesToRun.length === 0 && runningCount === 0 && suspendedIndices.length > 0) {
      await publishSuspendedState();
      return;
    }

    if (indicesToRun.length > 0) {
      const updatedOutput = [...currentResult.output];
      for (const index of indicesToRun) {
        updatedOutput[index] = createPendingMarker() as any;
      }
      const queueWrite = (
        await runStorage.mergeStepResult({
          stepId,
          result: { ...currentResult, output: updatedOutput } as any,
          requestContext: getPersistedRequestContext(requestContext, workflow),
        })
      )?.results;
      if (stopOnStaleWrite(queueWrite, stepId)) return;

      const isNestedWorkflow = getEntryWorkflow(step.step) !== null;
      for (const index of indicesToRun) {
        const targetArray = (prevResult as any)?.output;
        const iterationPrevResult =
          isNestedWorkflow && prevResult.status === 'success' && Array.isArray(targetArray)
            ? { status: 'success' as const, output: targetArray[index] }
            : prevResult;
        await pubsub.publish('workflows', {
          type: 'workflow.step.run',
          runId,
          data: {
            ...lifecycleExecution,
            parentWorkflow,
            workflowId,
            runId,
            executionPath: [executionPath[0]!, index],
            resumeSteps,
            timeTravel,
            // Only recorded children receive recovery events. Plain steps and slots
            // that never started still execute normally through the leaf runner.
            restart:
              isNestedWorkflow && !timeTravel && currentResult.output[index]?.nestedRunId
                ? {
                    ...restart,
                    activePaths: restart?.activePaths ?? [executionPath[0]!, index],
                    activeStepsPath: { ...restart?.activeStepsPath, [stepId]: [executionPath[0]!, index] },
                    stepResults,
                    isForeachRestarted: true,
                  }
                : undefined,
            stepResults,
            prevResult: iterationPrevResult,
            resumeData,
            activeStepsPath,
            requestContext,
            actor,
            perStep,
            state: currentState,
            outputOptions,
            guardedOnlySnapshotId,
          },
        });
      }
    }
    return;
  }

  const concurrency = idx === 0 ? undefined : resolveConcurrency();
  const runningIterations = currentResult?.output?.filter((result: any) => result === null).length ?? 0;
  // Fork: only an engine suspension envelope is a suspended iteration; a user output may carry `status`.
  const suspendedIndices =
    currentResult?.output?.flatMap((result: any, index: number) =>
      isEventedForeachSuspensionResult(result) ? [index] : [],
    ) ?? [];
  const activeIterations = runningIterations + suspendedIndices.length;

  if (
    suspendedIndices.length > 0 &&
    runningIterations === 0 &&
    (idx >= targetLen || (concurrency !== undefined && activeIterations >= concurrency))
  ) {
    await publishSuspendedState();
    return;
  }

  if (
    (idx >= targetLen &&
      currentResult?.output?.filter(
        (r: any) => r !== null && !isEventedForeachSuspensionResult(r) && !isQueuedForeachIteration(r),
      )?.length >= targetLen) ||
    (prevResult as any)?.output?.length === 0
  ) {
    // Foreach completed all iterations or the previous result is an empty array - advance to next step
    // If the previous result is an empty array, we need to create a new result with an empty array output, save to stroage and stepResults
    let result = currentResult;
    if ((prevResult as any)?.output?.length === 0) {
      result = {
        status: 'success',
        output: [],
        startedAt: Date.now(),
        endedAt: Date.now(),
        payload: (prevResult as any)?.output,
      };
      const emptyWrite = (
        await runStorage.mergeStepResult({
          stepId: getEntryId(step.step),
          result,
          requestContext: getPersistedRequestContext(requestContext, workflow),
        })
      )?.results;
      if (stopOnStaleWrite(emptyWrite, getEntryId(step.step))) return;
      stepResults[getEntryId(step.step)] = result as StepResult<any, any, any, any>;
    } else if (result) {
      // A completed foreach must not carry the aggregate suspension envelope
      // into its terminal snapshot. Resume history can remain, but routing and
      // per-iteration suspend payloads are no longer live.
      const { suspendPayload: _suspendPayload, suspendOutput: _suspendOutput, ...completedResult } = result as any;
      // Iteration step-ends keep the record 'running' (upstream #27932); only here has every
      // iteration settled, so the coordinator settles the aggregate as 'success'.
      result = {
        ...completedResult,
        status: 'success',
        suspendedAt: undefined,
        startedAt: completedResult.startedAt ?? Date.now(),
        endedAt: completedResult.status === 'success' && completedResult.endedAt ? completedResult.endedAt : Date.now(),
      };
      const merged = await runStorage.mergeStepResult({
        stepId: getEntryId(step.step),
        result: { ...result, suspendPayload: undefined, suspendOutput: undefined } as any,
        requestContext: getPersistedRequestContext(requestContext, workflow),
      });
      if (stopOnStaleWrite(merged?.results, getEntryId(step.step))) return;
      stepResults[getEntryId(step.step)] = (merged?.results[getEntryId(step.step)] ?? result) as StepResult<
        any,
        any,
        any,
        any
      >;
      result = stepResults[getEntryId(step.step)] as typeof result;
    }

    await pubsub.publish('workflows', {
      type: 'workflow.step.run',
      runId,
      data: {
        ...lifecycleExecution,
        parentWorkflow,
        workflowId,
        runId,
        executionPath: executionPath.slice(0, -1).concat([executionPath[executionPath.length - 1]! + 1]),
        resumeSteps,
        stepResults,
        timeTravel,
        restart,
        prevResult: result,
        resumeData: undefined, // No resumeData when advancing past foreach
        activeStepsPath,
        requestContext,
        actor,
        perStep,
        state: currentState,
        outputOptions,
        guardedOnlySnapshotId,
      },
    });

    return;
  } else if (idx >= targetLen) {
    // wait for the 'null' values to be filled from the concurrent run
    return;
  }

  if (executionPath.length === 1 && idx === 0) {
    // on first iteratation we need to kick off up to the set concurrency
    const concurrency = Math.min(resolveConcurrency(), targetLen);
    const dummyResult = Array.from({ length: concurrency }, () => null);

    const kickoffWrite = (
      await runStorage.mergeStepResult({
        stepId: getEntryId(step.step),
        result: {
          // Iterations are still running; the completion branch above writes success.
          status: 'running',
          output: dummyResult as any,
          startedAt: Date.now(),
          payload: (prevResult as any)?.output,
        } as any,
        requestContext: getPersistedRequestContext(requestContext, workflow),
      })
    )?.results;
    if (stopOnStaleWrite(kickoffWrite, getEntryId(step.step))) return;

    // Check if inner step is a nested workflow - only then extract individual items
    // Regular steps use foreachIdx in step executor for item extraction
    const isNestedWorkflow = getEntryWorkflow(step.step) !== null;

    for (let i = 0; i < concurrency; i++) {
      // For nested workflows, extract individual item since they receive prevResult directly
      // For regular steps, step executor handles extraction via foreachIdx
      const targetArray = (prevResult as any)?.output;
      const iterationPrevResult =
        isNestedWorkflow && prevResult.status === 'success' && Array.isArray(targetArray)
          ? { status: 'success' as const, output: targetArray[i] }
          : prevResult;
      await pubsub.publish('workflows', {
        type: 'workflow.step.run',
        runId,
        data: {
          ...lifecycleExecution,
          parentWorkflow,
          workflowId,
          runId,
          executionPath: [executionPath[0]!, i],
          resumeSteps,
          stepResults,
          timeTravel,
          prevResult: iterationPrevResult,
          resumeData,
          activeStepsPath,
          requestContext,
          actor,
          perStep,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        },
      });
    }

    return;
  }

  if (concurrency !== undefined && activeIterations >= concurrency) {
    return;
  }

  (currentResult as any).output.push(null);
  const iterWrite = (
    await runStorage.mergeStepResult({
      stepId: getEntryId(step.step),
      result: {
        status: 'running',
        output: (currentResult as any).output,
        startedAt: currentResult?.startedAt ?? Date.now(),
        payload: (prevResult as any)?.output,
      } as any,
      requestContext: getPersistedRequestContext(requestContext, workflow),
    })
  )?.results;
  if (stopOnStaleWrite(iterWrite, getEntryId(step.step))) return;

  // For nested workflows, extract individual item since they receive prevResult directly
  // For regular steps, step executor handles extraction via foreachIdx
  const isNestedWorkflow = getEntryWorkflow(step.step) !== null;
  const targetArray = (prevResult as any)?.output;
  const iterationPrevResult =
    isNestedWorkflow && prevResult.status === 'success' && Array.isArray(targetArray)
      ? { status: 'success' as const, output: targetArray[idx] }
      : prevResult;

  await pubsub.publish('workflows', {
    type: 'workflow.step.run',
    runId,
    data: {
      ...lifecycleExecution,
      parentWorkflow,
      workflowId,
      runId,
      executionPath: [executionPath[0]!, idx],
      resumeSteps,
      timeTravel,
      stepResults,
      prevResult: iterationPrevResult,
      resumeData,
      activeStepsPath,
      requestContext,
      actor,
      perStep,
      state: currentState,
      outputOptions,
      guardedOnlySnapshotId,
    },
  });
}
