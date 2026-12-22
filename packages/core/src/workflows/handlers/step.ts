import type { ActorSignal } from '../../auth/ee';
import type { RequestContext } from '../../di';
import { MastraError, ErrorDomain, ErrorCategory, getErrorFromUnknown } from '../../error';
import type { MastraScorers } from '../../evals';
import { runScorer } from '../../evals/hooks';
import type { PubSub } from '../../events/pubsub';
import {
  EntityType,
  SpanType,
  wrapMastra,
  createObservabilityContext,
  resolveObservabilityContext,
  resolveExportedSpanId,
} from '../../observability';
import type { ObservabilityContext, Span } from '../../observability';
import { getSpanErrorOrigin, setSpanErrorOrigin } from '../../observability/error-count';
import { executeWithContext } from '../../observability/utils';
import { REPROCESS_PART_KEY } from '../../processors/stream-reprocess';
import type { PersistWorkflowStepUpdateResult } from '../../storage/types';
import { carryToolTerminalSource } from '../../stream/base/tool-terminal-source';
import { ToolStream } from '../../tools/stream';
import type { DynamicArgument } from '../../types';
import { resolveDynamicArgument } from '../../utils/dynamic-argument';
import { WorkflowCancelRequestedError } from '../cancel-request';
import {
  HAND_BACK_STATE_SYMBOL,
  PARENT_STATE_SYMBOL,
  RECORDED_SUSPENSION_SYMBOL,
  PUBSUB_SYMBOL,
  STREAM_FORMAT_SYMBOL,
  TRANSIENT_EXECUTION_SYMBOL,
  WORKFLOW_CANCELLED_SYMBOL,
} from '../constants';
import type { RecordedSuspension } from '../constants';
import type { DefaultExecutionEngine } from '../default';
import { workflowChildTermination as workflowTermination } from '../execution-outcome';
import {
  getOrCreateWorkflowStepLifecycleState,
  publishWorkflowLifecycleEvent,
  requireWorkflowExecutionGeneration,
  workflowLifecycleEventsAreSuppressed,
} from '../lifecycle-events';
import type { WorkflowLifecycleEvent } from '../lifecycle-events';
import { isPlainObject } from '../nested-state';
import { buildStepResultAccessors } from '../run-journal';
import type { ParentStateLink } from '../run-journal';
import type { Step, SuspendOptions } from '../step';
import type {
  ExecutionContext,
  OutputWriter,
  RestartExecutionParams,
  SerializedStepFlowEntry,
  StepExecutionResult,
  StepResult,
  TimeTravelExecutionParams,
  WorkflowCancelRequestV1,
  WorkflowOptions,
  WorkflowRunStatus,
} from '../types';
import {
  applyStateDelta,
  applyStateMutations,
  validateStepInput,
  createDeprecationProxy,
  defineLazyWriter,
  defineStateAccessors,
  omitPriorCompletionFields,
  removedNestedStateKeys,
  runCountDeprecationMessage,
  validateStepResumeData,
  validateStepSuspendData,
  validateStepStateData,
  validateStepRequestContext,
} from '../utils';
import { prepareStepSnapshot } from './entry';
import type { PersistStepUpdateParams } from './entry';
import { omitForeachProgress } from './foreach-progress';

export interface ExecuteStepParams extends ObservabilityContext {
  workflowId: string;
  runId: string;
  resourceId?: string;
  step: Step<string, any, any, any, any, any, any>;
  stepResults: Record<string, StepResult<any, any, any, any>>;
  executionContext: ExecutionContext;
  restart?: RestartExecutionParams;
  timeTravel?: TimeTravelExecutionParams;
  resume?: {
    steps: string[];
    resumePayload: any;
    label?: string;
    forEachIndex?: number;
  };
  prevOutput: any;
  pubsub: PubSub;
  abortController: AbortController;
  requestContext: RequestContext;
  actor?: ActorSignal;
  skipEmits?: boolean;
  outputWriter?: OutputWriter;
  disableScorers?: boolean;
  serializedStepGraph: SerializedStepFlowEntry[];
  iterationCount?: number;
  perStep?: boolean;
  /** @internal Let foreach release its queue slot before awaiting canonical result delivery. */
  deferLifecycleResult?: (emission: Promise<void>) => void;
  /**
   * @internal Set by a foreach that checkpoints its items itself. The step hands over the canonical
   * events of its result instead of writing the result, and the foreach publishes them once its
   * checkpoint is stored.
   */
  deferStepResult?: (lifecycleEvents: WorkflowLifecycleEvent[]) => void;
  /** Authored graph entry description to attach to the step span (e.g. mapping steps) */
  entryDescription?: string;
  /** Authored graph entry metadata to attach to the step span (e.g. mapping steps) */
  entryMetadata?: Record<string, any>;
}

export async function executeStep(
  engine: DefaultExecutionEngine,
  params: ExecuteStepParams,
): Promise<StepExecutionResult> {
  const {
    workflowId,
    runId,
    resourceId,
    step,
    stepResults,
    executionContext,
    restart,
    resume,
    timeTravel,
    prevOutput,
    pubsub,
    abortController,
    requestContext,
    actor,
    skipEmits: skipEmitsParam = false,
    outputWriter,
    disableScorers,
    serializedStepGraph,
    iterationCount,
    perStep,
    deferLifecycleResult,
    deferStepResult,
    entryDescription,
    entryMetadata,
    ...rest
  } = params;
  const skipEmits = skipEmitsParam || engine.options.emitStepEvents === false;
  const observabilityContext = resolveObservabilityContext(rest);

  const journal = engine.getRunJournal(runId);
  const executionGeneration = requireWorkflowExecutionGeneration(
    executionContext.executionGeneration,
    `Workflow step ${workflowId}/${runId}/${step.id}`,
  );
  const lifecycleStepStates = executionContext.lifecycleStepStates ?? {};
  executionContext.executionGeneration = executionGeneration;
  executionContext.lifecycleStepStates = lifecycleStepStates;
  const suppressLifecycleEvents = workflowLifecycleEventsAreSuppressed(pubsub);
  const lifecycleStepState = suppressLifecycleEvents
    ? // `ToolStream` does not serialize `callId` for workflow-step output. The
      // empty local placeholder therefore avoids lifecycle identity work without
      // removing any stream field; only the suppressed lifecycle records use it.
      { stepCallId: '', stepAttempt: 0 }
    : getOrCreateWorkflowStepLifecycleState({
        workflowId,
        runId,
        executionGeneration,
        stepId: step.id,
        executionPath: executionContext.executionPath,
        foreachIndex: executionContext.foreachIndex,
        iterationCount,
        states: lifecycleStepStates,
      }).state;
  const stepCallId = lifecycleStepState.stepCallId;
  const persistedNestedRunId =
    executionContext.foreachIndex !== undefined
      ? stepResults[step.id]?.suspendPayload?.__workflow_meta?.foreachOutput?.[executionContext.foreachIndex]?.metadata
          ?.nestedRunId
      : stepResults[step.id]?.suspendPayload?.__workflow_meta?.runId;
  // An agent loop keeps one nested row for all its iterations, under this run's id. On storage v1
  // this run's row stays at the suspension it was resumed from, so it couldn't name the row of a
  // later iteration, and a restart would resume the answered iteration again.
  const sharesNestedRow =
    step.component === 'WORKFLOW' &&
    executionContext.foreachIndex === undefined &&
    iterationCount !== undefined &&
    (step as { options?: WorkflowOptions }).options?.parentRetiresResumedRun === true;
  const nestedRunId =
    step.component === 'WORKFLOW'
      ? executionContext.foreachIndex !== undefined
        ? (persistedNestedRunId ?? globalThis.crypto.randomUUID())
        : iterationCount !== undefined && iterationCount > 1 && !sharesNestedRow
          ? (persistedNestedRunId ?? `${runId}:iter:${iterationCount}`)
          : undefined
      : undefined;

  const { inputData, validationError: inputValidationError } = await validateStepInput({
    prevOutput,
    step,
    validateInputs: engine.options?.validateInputs ?? true,
  });
  // When inputSchema transforms or rebuilds `part`, preserve the tool terminal occurrence from the raw input.
  if (
    prevOutput &&
    typeof prevOutput === 'object' &&
    'part' in prevOutput &&
    inputData &&
    typeof inputData === 'object' &&
    'part' in inputData
  ) {
    carryToolTerminalSource((prevOutput as { part?: unknown }).part, (inputData as { part?: unknown }).part);
  }

  const { validationError: requestContextValidationError } = await validateStepRequestContext({
    requestContext,
    step,
    validateInputs: engine.options?.validateInputs ?? true,
  });

  // Combine validation errors - input validation takes precedence
  const validationError = inputValidationError || requestContextValidationError;

  const { resumeData: timeTravelResumeData, validationError: timeTravelResumeValidationError } =
    await validateStepResumeData({
      resumeData: timeTravel?.stepResults[step.id]?.status === 'suspended' ? timeTravel?.resumeData : undefined,
      step,
    });

  const isTimeTravelResume = timeTravel?.stepResults[step.id]?.status === 'suspended';
  const isExplicitResume = resume?.steps[0] === step.id;
  let isResume = false;
  let resumeDataToUse: unknown;
  if (isTimeTravelResume && !timeTravelResumeValidationError) {
    resumeDataToUse = timeTravelResumeData;
    isResume = true;
  } else if (isTimeTravelResume && timeTravelResumeValidationError) {
    engine.getLogger().warn('Time travel resume data validation failed', {
      stepId: step.id,
      error: timeTravelResumeValidationError.message,
    });
  } else if (isExplicitResume) {
    resumeDataToUse = resume?.resumePayload;
    isResume = true;
  } else if (
    restart?.activeStepsPath?.[step.id] &&
    stepResults[step.id]?.status === 'running' &&
    ((stepResults[step.id] as { resumePayload?: unknown }).resumePayload !== undefined ||
      (stepResults[step.id] as { resumedAt?: unknown }).resumedAt !== undefined)
  ) {
    // Upstream #27127: a resumed step that was in flight when the process died re-runs with its
    // original resume data. The fork tracks the resume explicitly, so a resume whose payload was
    // undefined (recorded by `resumedAt`) is still a resume.
    resumeDataToUse = (stepResults[step.id] as { resumePayload?: unknown }).resumePayload;
    isResume = true;
  }

  // Capture the result before recording this invocation as running. Resumed
  // nested workflows need the suspended metadata after the shared map is
  // updated for the serialized start write.
  const priorStepResult = stepResults[step.id];
  const priorSuspendedStepResult = priorStepResult?.status === 'suspended' ? priorStepResult : undefined;

  // Extract suspend data if this step was previously suspended
  // A resumed step re-run after a crash is stored as 'running' but still carries its suspendPayload
  // (upstream #27127).
  const priorStatus = stepResults[step.id]?.status;
  const isForeachIteration = executionContext.foreachIndex !== undefined;

  // A resume with no `resumeData` (e.g. `run.resume({ step })`) still records its start so a
  // crash/restart resumes from it instead of replaying the suspension (issue #31873). During a
  // `restart()` the original `resume` object is gone, so the same call shape is recognized from
  // the persisted evidence: the resumed step is in flight (`running`) and kept its `suspendPayload`.
  // A nested workflow step is excluded: its parent re-enters it to continue a run whose nested
  // child was resumed, the nested run holds the parent's lease until it finishes, and recording
  // that re-entry would flip the parent's persisted status to `running` before the hand-back.
  const isPayloadFreeResumeTarget =
    step.component !== 'WORKFLOW' &&
    !isForeachIteration &&
    (isExplicitResume ||
      (restart?.activeStepsPath?.[step.id] !== undefined &&
        priorStatus === 'running' &&
        stepResults[step.id]?.suspendPayload !== undefined));

  // Whether this start write may overwrite the stored `suspended` snapshot with `running`.
  // A foreach iteration keeps the existing per-iteration handling, so the exception never applies
  // there (a resume carrying data still must not overwrite the suspended step record early).
  const recordResumedStepStartException =
    ((isResume && resumeDataToUse !== undefined) || isPayloadFreeResumeTarget) && !isForeachIteration;

  // Extract suspend data if this step was previously suspended. A payload-free resume of a
  // step stored as `running` must keep reading its `suspendPayload`, exactly as a resume with
  // data does, so a restart after another crash still restores the original suspend data.
  let suspendDataToUse =
    priorStatus === 'suspended' || (priorStatus === 'running' && (isResume || isPayloadFreeResumeTarget))
      ? stepResults[step.id]?.suspendPayload
      : undefined;

  // A suspended foreach step's step-level suspendPayload only carries the FIRST suspended
  // iteration's payload. When resuming a specific iteration, use that iteration's own payload
  // from `__workflow_meta.foreachOutput` so parallel suspensions don't read a sibling's data
  // (e.g. another tool call's suspended run id).
  const foreachIndex = executionContext.foreachIndex;
  let nestedIterationSuspendPayload: Record<string, any> | undefined;
  if (suspendDataToUse && foreachIndex !== undefined) {
    const iterationResult = suspendDataToUse.__workflow_meta?.foreachOutput?.[foreachIndex];
    if (iterationResult?.status === 'suspended' && iterationResult.suspendPayload) {
      suspendDataToUse = iterationResult.suspendPayload;
      nestedIterationSuspendPayload = iterationResult.suspendPayload;
    }
  }

  // Filter out internal workflow metadata before exposing to step code
  if (suspendDataToUse && '__workflow_meta' in suspendDataToUse) {
    const { __workflow_meta, ...userSuspendData } = suspendDataToUse;
    suspendDataToUse = userSuspendData;
  }

  const startTime = isResume ? undefined : Date.now();
  const resumeTime = isResume ? Date.now() : undefined;

  const stepInfo = {
    // Drop prior completion/suspend fields so they cannot linger across re-entry
    // (e.g. suspendPayload/suspendedAt after resume, or startedAt > suspendedAt on loops).
    ...omitForeachProgress(omitPriorCompletionFields((stepResults[step.id] ?? {}) as Record<string, unknown>)),
    ...(isResume ? { resumePayload: resumeDataToUse } : { payload: inputData, resumePayload: undefined }),
    // Keep the suspend payload while the resumed step runs so a restart after a crash still sees it.
    // A payload-free resume records its start too, so the payload has to stay on that record.
    ...((isResume || isPayloadFreeResumeTarget) && stepResults[step.id]?.suspendPayload !== undefined
      ? { suspendPayload: stepResults[step.id]?.suspendPayload }
      : {}),
    ...(startTime ? { startedAt: startTime } : {}),
    ...(resumeTime ? { resumedAt: resumeTime } : {}),
    status: 'running',
    ...(iterationCount ? { metadata: { iterationCount } } : {}),
  };

  executionContext.activeStepsPath[step.id] = executionContext.executionPath;

  const stepSpan = await engine.createStepSpan({
    parentSpan: observabilityContext.tracingContext.currentSpan,
    stepId: step.id,
    operationId: `workflow.${workflowId}.run.${runId}.step.${step.id}.span.start`,
    options: {
      name: `workflow step: '${step.id}'`,
      type: SpanType.WORKFLOW_STEP,
      outcome: null,
      entityType: EntityType.WORKFLOW_STEP,
      entityId: step.id,
      input: inputData,
      ...((entryDescription || entryMetadata) && {
        attributes: {
          ...(entryDescription ? { entryDescription } : {}),
          ...(entryMetadata ? { entryMetadata } : {}),
        },
      }),
      tracingPolicy: engine.options?.tracingPolicy,
      requestContext,
    },
    executionContext,
  });
  const persistenceTracingSpan = stepSpan ?? observabilityContext.tracingContext.currentSpan;

  if (!suppressLifecycleEvents) {
    lifecycleStepState.stepAttempt += 1;
  }

  // Foreach items do not write their own start snapshot when the foreach checkpoints its
  // progress: the foreach writes it once, throttled, instead of one growing full snapshot
  // per item (#26214). Engines that replay durable operations (Inngest) keep the write.
  const skipStartWrite = executionContext.foreachIndex !== undefined && !engine.requiresDurableContextSerialization();

  if (!executionContext.transientExecution) {
    let startPersist: PersistWorkflowStepUpdateResult | void = undefined;
    if (!skipStartWrite) {
      // Ordinary branches share progress until the serialized write boundary.
      // Foreach iterations retain separate results because they share a step id.
      const startStepResults =
        executionContext.foreachIndex === undefined ? stepResults : { ...stepResults, [step.id]: stepInfo };
      if (executionContext.foreachIndex === undefined) {
        stepResults[step.id] = stepInfo as StepResult<any, any, any, any>;
      }
      startPersist = await engine.persistStepUpdate({
        workflowId,
        runId,
        resourceId,
        serializedStepGraph,
        stepResults: startStepResults as Record<string, StepResult<any, any, any, any>>,
        executionContext,
        workflowStatus: 'running',
        requestContext,
        phase: 'start',
        // Upstream #27127 persists the resumed step's start. Adopted on storage v2 only: a storage v1
        // run keeps the suspended record as its durable resume artifact until the resumed step
        // settles, and a restart replays the step from its resume claim.
        recordResumedStepStart: recordResumedStepStartException && engine.getRunJournal(runId) !== undefined,
        // A foreach's iterations all run this step, so their writes would name the same step at the
        // same time. Its result is written when the foreach ends. A loop runs one iteration at a time
        // and can't be a parallel or branch arm, so nothing else of the run is in flight here: the
        // write is a boundary write and stores the state each iteration starts from, as v1 does.
        stepIds:
          executionContext.foreachIndex !== undefined ? [] : iterationCount !== undefined ? undefined : [step.id],
      });
    }
    // A start write can be acknowledged after another worker cancels the run, and a foreach item
    // that skips its start write has no other check. Recheck before emitting the start event or
    // entering user step code. A durable cancel request for this lineage stops here too, so loop
    // and foreach iterations and later steps honour it before running user code.
    let startDisposition: WorkflowRunStatus | 'superseded' | undefined;
    let cancelRequest: WorkflowCancelRequestV1 | undefined;
    if (startPersist && startPersist.status !== 'persisted' && startPersist.status !== 'protected_state') {
      startDisposition = startPersist.disposition ?? 'canceled';
    } else {
      ({ disposition: startDisposition, cancelRequest } = await engine.readExecutionAuthority({
        workflowId,
        runId,
        executionGeneration,
        lifecycleResumeAttempt: executionContext.lifecycleResumeAttempt,
      }));
    }
    if (cancelRequest) abortController.abort(new WorkflowCancelRequestedError(cancelRequest));
    if (startDisposition || cancelRequest) {
      delete executionContext.activeStepsPath[step.id];
      const canceledStepResult = {
        ...omitPriorCompletionFields(stepInfo),
        status: 'canceled',
        endedAt: Date.now(),
      } as unknown as StepResult<any, any, any, any>;
      await engine.endStepSpan({
        span: stepSpan,
        operationId: `workflow.${workflowId}.run.${runId}.step.${step.id}.span.end`,
        endOptions: { ...workflowTermination({ status: 'canceled' }), attributes: { status: 'canceled' } },
      });
      return {
        result: canceledStepResult,
        stepResults: { [step.id]: canceledStepResult },
        mutableContext: engine.buildMutableContext(executionContext),
        requestContext: engine.serializeRequestContext(requestContext),
      };
    }
  }

  if (!suppressLifecycleEvents) {
    await engine.onStepExecutionStart({
      step,
      inputData,
      pubsub,
      executionContext,
      stepCallId,
      stepInfo,
      operationId: `workflow.${workflowId}.run.${runId}.step.${step.id}.running_ev`,
      skipEmits,
    });
    await publishWorkflowLifecycleEvent({
      pubsub,
      workflowId,
      runId,
      executionGeneration,
      event: isResume
        ? {
            type: 'step.resumed',
            stepId: step.id,
            stepCallId,
            stepAttempt: lifecycleStepState.stepAttempt,
            resumeData: resumeDataToUse,
          }
        : {
            type: 'step.started',
            stepId: step.id,
            stepCallId,
            stepAttempt: lifecycleStepState.stepAttempt,
            input: inputData,
          },
    });
  }

  // Check if this is a nested workflow that requires special handling
  if (engine.isNestedWorkflowStep(step)) {
    // The shared map records this invocation as running before the platform
    // hook runs. Preserve the suspended parent result for engines that inspect
    // the map to recover the nested run id and resume path.
    const nestedStepResults = priorSuspendedStepResult
      ? { ...stepResults, [step.id]: priorSuspendedStepResult }
      : stepResults;
    const sharedState = executionContext.foreachIndex === undefined ? executionContext.state : undefined;
    const workflowResult = await engine.executeWorkflowStep({
      step,
      stepResults: nestedStepResults,
      executionContext,
      resume,
      timeTravel,
      prevOutput,
      inputData,
      pubsub,
      startedAt: startTime ?? Date.now(),
      abortController,
      requestContext,
      actor,
      ...observabilityContext,
      outputWriter,
      stepSpan: stepSpan as Span<SpanType.WORKFLOW_STEP> | undefined,
      perStep,
    });

    // If executeWorkflowStep returns a result, wrap it in StepExecutionResult
    if (workflowResult !== null) {
      if (isPlainObject(sharedState) && isPlainObject(executionContext.state)) {
        // Platform hooks may replace the branch state with the nested result's
        // state. Merge it into the shared root before the completed result is
        // persisted, so a sibling cannot observe completion with stale state.
        Object.assign(sharedState, executionContext.state);
        executionContext.state = sharedState;
      }

      // End the step span with the nested workflow result
      if (stepSpan) {
        if (workflowResult.status === 'failed') {
          const failure = getErrorFromUnknown(workflowResult.error, { supportSerialization: false });
          const origin = getSpanErrorOrigin(workflowResult.error);
          if (origin) setSpanErrorOrigin(failure, origin);
          await engine.errorStepSpan({
            span: stepSpan as Span<SpanType.WORKFLOW_STEP>,
            operationId: `workflow.${workflowId}.run.${runId}.step.${step.id}.span.error`,
            errorOptions: {
              ...workflowTermination(workflowResult),
              error: failure,
              attributes: { status: 'failed' },
            },
          });
        } else {
          // For success, suspended, paused, tripwire - end the span normally
          // Only 'success' has .output, others may have suspendOutput or nothing
          const output =
            workflowResult.status === 'success' ? workflowResult.output : (workflowResult as any).suspendOutput;

          await engine.endStepSpan({
            span: stepSpan as Span<SpanType.WORKFLOW_STEP>,
            operationId: `workflow.${workflowId}.run.${runId}.step.${step.id}.span.end`,
            endOptions: {
              ...workflowTermination(workflowResult),
              output,
              attributes: { status: workflowResult.status },
            },
          });
        }
      }

      const stepResult = {
        ...omitPriorCompletionFields(stepInfo),
        ...workflowResult,
      } as StepResult<any, any, any, any>;
      const nestedPublicationBlocked = await persistThenPublishStepResult({
        engine,
        workflowId,
        runId,
        resourceId,
        serializedStepGraph,
        stepResults,
        executionContext,
        requestContext,
        // Upstream #27149: an explicit resume target (the agent loop's initial
        // AGENT_RUN) wins over the suspending step's span, so repeated resumes stay
        // siblings under the initial invocation.
        tracingContext:
          stepResult.status === 'suspended'
            ? (engine.options?.resumeTracingContext ??
              (persistenceTracingSpan
                ? {
                    traceId: persistenceTracingSpan.traceId,
                    spanId: resolveExportedSpanId(persistenceTracingSpan),
                    parentSpanId: persistenceTracingSpan.getParentSpanId(),
                  }
                : undefined))
            : undefined,
        stepId: step.id,
        stepCallId,
        stepAttempt: lifecycleStepState.stepAttempt,
        execResults: stepResult,
        pubsub,
        suppressLifecycleEvents,
        emitLegacy: false,
        iterationCount,
        phase: 'nested-step-result',
      });
      if (nestedPublicationBlocked) {
        delete executionContext.activeStepsPath[step.id];
        const canceledStepResult = {
          ...stepResult,
          status: 'canceled',
          endedAt: Date.now(),
        } as unknown as StepResult<any, any, any, any>;
        return {
          result: canceledStepResult,
          stepResults: { [step.id]: canceledStepResult },
          mutableContext: engine.buildMutableContext(executionContext),
          requestContext: engine.serializeRequestContext(requestContext),
        };
      }
      return {
        result: stepResult,
        stepResults: { [step.id]: stepResult },
        mutableContext: engine.buildMutableContext(executionContext),
        // Serialize requestContext only for engines that restore it from
        // serialized results (Inngest memoization); the default engine keeps
        // the original reference and never reads this field.
        requestContext: engine.requiresDurableContextSerialization()
          ? engine.serializeRequestContext(requestContext)
          : undefined,
      };
    }
  }

  const runStep = async (data: any) => {
    // Wrap data with a Proxy to show deprecation warning for runCount
    const proxiedData = createDeprecationProxy(data, {
      paramName: 'runCount',
      deprecationMessage: runCountDeprecationMessage,
      logger: engine.getLogger(),
    });

    const stepInput = data?.inputData;
    const inputPart =
      stepInput && typeof stepInput === 'object' && 'part' in stepInput
        ? (stepInput as { part?: unknown }).part
        : undefined;
    const inputState =
      stepInput && typeof stepInput === 'object' && 'state' in stepInput
        ? (stepInput as { state?: unknown }).state
        : undefined;
    const stashedBefore =
      inputState && typeof inputState === 'object'
        ? (inputState as Record<string, unknown>)[REPROCESS_PART_KEY]
        : undefined;

    const result = await executeWithContext({ span: stepSpan, fn: () => step.execute(proxiedData) });
    if (inputPart !== undefined) {
      if (result && typeof result === 'object' && 'part' in result) {
        carryToolTerminalSource(inputPart, (result as { part?: unknown }).part);
      }
      if (inputState && typeof inputState === 'object') {
        const stashed = (inputState as Record<string, unknown>)[REPROCESS_PART_KEY];
        if (stashed !== stashedBefore) carryToolTerminalSource(inputPart, stashed);
      }
    }
    return result;
  };

  let execResults: any;

  const retries = step.retries ?? executionContext.retryConfig.attempts ?? 0;
  const delay = executionContext.retryConfig.delay ?? 0;
  const initialStepAttempt = lifecycleStepState.stepAttempt;

  // Use executeStepWithRetry to handle retry logic
  // Default engine: internal retry loop
  // Inngest engine: throws RetryAfterError for external retry handling
  const stepRetryResult = await engine.executeStepWithRetry(
    `workflow.${workflowId}.step.${step.id}`,
    async retryCount => {
      if (validationError) {
        throw validationError;
      }

      lifecycleStepState.stepAttempt = initialStepAttempt + retryCount;
      if (retryCount > 0 && !suppressLifecycleEvents) {
        await publishWorkflowLifecycleEvent({
          pubsub,
          workflowId,
          runId,
          executionGeneration,
          event: {
            type: 'step.retrying',
            stepId: step.id,
            stepCallId,
            stepAttempt: lifecycleStepState.stepAttempt,
          },
        });
      }

      let timeTravelSteps: string[] = [];
      if (timeTravel && timeTravel.steps.length > 0) {
        timeTravelSteps = timeTravel.steps[0] === step.id ? timeTravel.steps.slice(1) : [];
      }

      let suspended: { payload: any } | undefined;
      let bailed: { payload: any } | undefined;
      const contextMutations: {
        suspendedPaths: Record<string, number[]>;
        resumeLabels: Record<string, { stepId: string; foreachIndex?: number }>;
        stateUpdate: any;
        stateBase?: Record<string, unknown>;
        stateDelta?: Record<string, unknown>;
        requestContextUpdate: Record<string, any> | null;
      } = {
        suspendedPaths: {},
        resumeLabels: {},
        stateUpdate: null,
        requestContextUpdate: null,
      };

      // For nested workflow steps, pass raw mastra - the nested workflow will
      // register it on its own engine and wrap it fresh for its own steps.
      // For regular steps, wrap mastra with current step span for proper tracing.
      const isNestedWorkflow = step.component === 'WORKFLOW';
      const mastraForStep = engine.mastra
        ? isNestedWorkflow
          ? engine.mastra
          : wrapMastra(engine.mastra, { currentSpan: stepSpan })
        : undefined;

      let completedNestedOutput: {
        found: boolean;
        value?: unknown;
        state?: unknown;
        base?: Record<string, unknown>;
      } = { found: false };
      if (isNestedWorkflow && persistedNestedRunId && engine.mastra) {
        const workflowsStore = await engine.mastra.getStorage()?.getStore('workflows');
        // The nested run has this run's version, which is 2 when this run has a journal.
        if (journal) {
          const nestedRun = { workflowName: step.id, runId: persistedNestedRunId };
          const stored = await workflowsStore?.loadWorkflowRunHeader(nestedRun);
          if (stored?.header.status === 'success') {
            // The header alone has no state; read it only once the run is known to be finished.
            const run = await workflowsStore?.loadWorkflowRun({ ...nestedRun, successfulSteps: 'summary' });
            // The state the nested run's last drive started from: the one it parked with, which
            // this run already took in, or its start state if it never parked.
            const base =
              stored.startStateSeq === undefined
                ? undefined
                : await workflowsStore?.loadWorkflowRunState({ ...nestedRun, seq: stored.startStateSeq });
            completedNestedOutput = {
              found: true,
              value: stored.header.result,
              state: run?.state,
              base: base ?? undefined,
            };
          }
        } else {
          const snapshot = await workflowsStore?.loadWorkflowSnapshot({
            workflowName: step.id,
            runId: persistedNestedRunId,
            storageVersion: 1,
          });
          if (snapshot?.status === 'success') {
            // The state the nested run started from, recorded when this run parked on it.
            const meta = stepResults[step.id]?.suspendPayload?.__workflow_meta;
            completedNestedOutput = {
              found: true,
              value: snapshot.result,
              state: snapshot.value,
              base:
                executionContext.foreachIndex !== undefined
                  ? meta?.foreachOutput?.[executionContext.foreachIndex]?.suspendPayload?.__workflow_meta?.startState
                  : meta?.startState,
            };
          }
        }
      }

      if (completedNestedOutput.found) {
        // The finished run isn't run again, so its state changes are merged as its run would have.
        const { stateData, validationError: stateValidationError } = await validateStepStateData({
          stateData: completedNestedOutput.state,
          step,
          validateInputs: engine.options?.validateInputs ?? true,
        });
        if (stateValidationError) {
          throw stateValidationError;
        }
        contextMutations.stateUpdate = stateData;
        // Merging against the state the nested run started from replays only its own changes, so
        // keys another step changed while it ran keep their newer value instead of reverting to the
        // nested run's copy, and changes it handed back before parking aren't applied twice.
        contextMutations.stateBase = completedNestedOutput.base;
        contextMutations.stateDelta = await removedNestedStateKeys(
          step,
          completedNestedOutput.base,
          completedNestedOutput.state,
        );
        if (engine.requiresDurableContextSerialization()) {
          contextMutations.requestContextUpdate = engine.serializeRequestContext(requestContext);
        }
        return {
          output: completedNestedOutput.value,
          suspended,
          bailed,
          contextMutations,
          nestedWflowStepPaused: !!perStep,
          lifecycleStepAttempt: lifecycleStepState.stepAttempt,
        };
      }

      // A nested run hands back its state with the version of this run's state it started from.
      const setState = async (state: any, base?: Record<string, unknown>) => {
        const { stateData, validationError: stateValidationError } = await validateStepStateData({
          stateData: state,
          step,
          validateInputs: engine.options?.validateInputs ?? true,
        });
        if (stateValidationError) {
          throw stateValidationError;
        }
        contextMutations.stateUpdate = stateData;
        // Replacing the pending state also drops pending updateState changes, so an earlier update
        // can't override this call when the step's mutations are applied. What is left are the keys
        // a nested run removed.
        contextMutations.stateDelta = await removedNestedStateKeys(step, base, state);
        contextMutations.stateBase = base;
      };

      // The state as this step sees it, with its own setState and updateState changes, in call order:
      // the pending state replaces what earlier calls left, then the delta applies on top.
      const stateView = (): Record<string, any> => {
        const base = contextMutations.stateUpdate
          ? { ...executionContext.state, ...contextMutations.stateUpdate }
          : executionContext.state;
        if (!contextMutations.stateDelta) return base;
        const view = { ...base };
        applyStateDelta(view, contextMutations.stateDelta);
        return view;
      };

      const mergeIntoStateView = (update: Record<string, unknown> | null | undefined) => {
        const changes = update ?? {};
        const merged = { ...stateView() };
        applyStateDelta(merged, changes);
        return { changes, merged };
      };

      // updateState merges its top-level keys into the state and validates the result.
      // Only the keys it was given change: a key the step's stateSchema strips isn't set.
      const updateState = async (update: Record<string, unknown> | null | undefined) => {
        const { changes, merged } = mergeIntoStateView(update);
        const { stateData, validationError: stateValidationError } = await validateStepStateData({
          stateData: merged,
          step,
          validateInputs: engine.options?.validateInputs ?? true,
        });
        if (stateValidationError) {
          throw stateValidationError;
        }
        // Record only the given keys, so a key set to undefined is removed when the step's mutations
        // are applied instead of becoming an own property that holds undefined.
        const delta = { ...contextMutations.stateDelta };
        for (const [key, value] of Object.entries(changes)) {
          if (value === undefined) delta[key] = undefined;
          else if (Object.prototype.hasOwnProperty.call(stateData, key)) delta[key] = stateData[key];
        }
        contextMutations.stateDelta = delta;
      };

      // A nested run hands back its whole state, so its partial update is merged first.
      const updateNestedState = async (update: Record<string, unknown> | null | undefined) => {
        const { merged } = mergeIntoStateView(update);
        await setState(merged);
      };

      const stepParams = {
        runId: nestedRunId ?? runId,
        resourceId,
        workflowId,
        parentWorkflow: isNestedWorkflow
          ? {
              workflowId,
              runId,
              stepId: step.id,
              foreachIndex: executionContext.foreachIndex,
              ...(sharesNestedRow ? { iterationCount } : {}),
            }
          : undefined,
        mastra: mastraForStep,
        requestContext,
        actor,
        inputData,
        state: executionContext.state,
        // A nested workflow hands back its state through the internal path, as on v1.
        setState: (state: any) => setState(state),
        updateState: (state: any) => (isNestedWorkflow ? updateNestedState(state) : updateState(state)),
        retryCount,
        resumeData: resumeDataToUse,
        suspendData: suspendDataToUse,
        ...createObservabilityContext({ currentSpan: stepSpan }),
        getInitData: () => stepResults?.input as any,
        ...buildStepResultAccessors(engine, runId, stepResults),
        suspend: async (suspendPayload?: any, suspendOptions?: SuspendOptions): Promise<void> => {
          if (executionContext.transientExecution) {
            throw new Error('Transient workflow runs cannot suspend');
          }
          const { suspendData, validationError: suspendValidationError } = await validateStepSuspendData({
            suspendData: suspendPayload,
            step,
            validateInputs: engine.options?.validateInputs ?? true,
          });
          if (suspendValidationError) {
            throw suspendValidationError;
          }
          // Capture mutations for return value (needed for Inngest replay)
          contextMutations.suspendedPaths[step.id] = executionContext.executionPath;
          // Also apply directly for Default engine
          executionContext.suspendedPaths[step.id] = executionContext.executionPath;

          if (suspendOptions?.resumeLabel) {
            const resumeLabel = Array.isArray(suspendOptions.resumeLabel)
              ? suspendOptions.resumeLabel
              : [suspendOptions.resumeLabel];
            for (const label of resumeLabel) {
              const labelData = {
                stepId: step.id,
                foreachIndex: executionContext.foreachIndex,
              };
              // Capture for return value
              contextMutations.resumeLabels[label] = labelData;
              // Apply directly for Default engine
              executionContext.resumeLabels[label] = labelData;
            }
          }

          suspended = { payload: suspendData };
        },
        bail: (result: any) => {
          bailed = { payload: result };
        },
        abort: () => {
          abortController?.abort(WORKFLOW_CANCELLED_SYMBOL);
        },
        // Only pass resume data if this step was actually suspended before
        // This prevents pending nested workflows from trying to resume instead of start
        // In foreach, stepResults[step.id] is shared by all iterations, so also require that
        // this iteration itself suspended; otherwise it would claim a sibling's child run.
        resume:
          priorSuspendedStepResult && (foreachIndex === undefined || nestedIterationSuspendPayload)
            ? {
                steps: resume?.steps?.slice(1) || [],
                resumePayload: resume?.resumePayload,
                runId: (nestedIterationSuspendPayload ?? priorSuspendedStepResult.suspendPayload)?.__workflow_meta
                  ?.runId,
                label: resume?.label,
                forEachIndex: resume?.forEachIndex,
              }
            : undefined,
        // Only pass restart data if this step is part of activeStepsPath
        // This prevents pending nested workflows from trying to restart instead of start
        // A foreach item's nested run gets a fresh id unless one was recorded, so an item that was
        // running at the crash has no stored run to restart and starts over instead (COR-1501).
        restart: !!restart?.activeStepsPath?.[step.id] && (foreachIndex === undefined || !!persistedNestedRunId),
        timeTravel:
          timeTravelSteps.length > 0
            ? {
                inputData: timeTravel?.inputData,
                steps: timeTravelSteps,
                nestedStepResults: timeTravel?.nestedStepResults,
                resumeData: timeTravel?.resumeData,
              }
            : undefined,
        [PUBSUB_SYMBOL]: pubsub,
        [STREAM_FORMAT_SYMBOL]: executionContext.format,
        [TRANSIENT_EXECUTION_SYMBOL]: executionContext.transientExecution,
        [PARENT_STATE_SYMBOL]:
          isNestedWorkflow && journal
            ? (((state: unknown) => journal.baseFor(state)) satisfies ParentStateLink)
            : undefined,
        [HAND_BACK_STATE_SYMBOL]: isNestedWorkflow ? setState : undefined,
        [RECORDED_SUSPENSION_SYMBOL]: sharesNestedRow
          ? (priorStepResult?.suspendPayload?.__workflow_meta as RecordedSuspension | undefined)
          : undefined,
        engine: engine.getEngineContext(),
        abortSignal: abortController?.signal,
        outputWriter,
        // Disable scorers must be explicitly set to false they are on by default
        scorers: disableScorers === false ? undefined : step.scorers,
        validateInputs: engine.options?.validateInputs,
        perStep,
      };
      const output = await runStep(
        defineLazyWriter(
          defineStateAccessors(stepParams, stateView, !!journal && !isNestedWorkflow),
          () =>
            new ToolStream(
              {
                prefix: 'workflow-step',
                callId: stepCallId,
                name: step.id,
                runId,
              },
              outputWriter,
            ),
        ),
      );

      // Capture requestContext state after step execution (only for engines that need it)
      if (engine.requiresDurableContextSerialization()) {
        contextMutations.requestContextUpdate = engine.serializeRequestContext(requestContext);
      }

      const isNestedWorkflowStep = step.component === 'WORKFLOW';

      const nestedWflowStepPaused = isNestedWorkflowStep && perStep;

      return {
        output,
        suspended,
        bailed,
        contextMutations,
        nestedWflowStepPaused,
        lifecycleStepAttempt: lifecycleStepState.stepAttempt,
      };
    },
    { retries, delay, stepSpan, workflowId, runId, abortSignal: abortController?.signal },
  );

  // Check if step execution failed
  if (!stepRetryResult.ok) {
    const { retryCount: finalRetryCount = 0, ...failure } = stepRetryResult.error;
    lifecycleStepState.stepAttempt = initialStepAttempt + finalRetryCount;
    execResults = failure;
  } else {
    const { result: durableResult } = stepRetryResult;

    // Inngest restores the durable operation result without re-running the
    // retry loop. Retain its final attempt number so persisted snapshots and
    // later resumes agree with the lifecycle events already published.
    lifecycleStepState.stepAttempt = durableResult.lifecycleStepAttempt;

    // Apply context mutations from the durable operation result
    // For Default: these were already applied during execution, this is a no-op
    // For Inngest: on replay, the wrapped function didn't re-execute, so we restore from the memoized result
    Object.assign(executionContext.suspendedPaths, durableResult.contextMutations.suspendedPaths);
    Object.assign(executionContext.resumeLabels, durableResult.contextMutations.resumeLabels);

    // Restore requestContext from memoized result (only for engines that need it)
    if (engine.requiresDurableContextSerialization() && durableResult.contextMutations.requestContextUpdate) {
      requestContext.clear();
      for (const [key, value] of Object.entries(durableResult.contextMutations.requestContextUpdate)) {
        requestContext.set(key, value);
      }
    }

    if (step.scorers) {
      await runScorersForStep({
        engine,
        scorers: step.scorers,
        runId,
        input: inputData,
        output: durableResult.output,
        workflowId,
        stepId: step.id,
        requestContext,
        disableScorers,
        ...createObservabilityContext({ currentSpan: stepSpan }),
      });
    }

    if (durableResult.suspended) {
      execResults = {
        status: 'suspended',
        suspendPayload: durableResult.suspended.payload,
        ...(durableResult.output ? { suspendOutput: durableResult.output } : {}),
        suspendedAt: Date.now(),
      };
    } else if (durableResult.bailed) {
      execResults = { status: 'bailed', output: durableResult.bailed.payload, endedAt: Date.now() };
    } else if (durableResult.nestedWflowStepPaused) {
      execResults = { status: 'paused' };
    } else {
      execResults = { status: 'success', output: durableResult.output, endedAt: Date.now() };
    }
  }

  // The state the step's changes apply to. A foreach iteration's changes are applied to it by the
  // foreach, so its result returns them unapplied.
  const sharedState = executionContext.state;
  const stateMutations = stepRetryResult.ok ? stepRetryResult.result.contextMutations : undefined;
  if (stateMutations && (stateMutations.stateUpdate != null || stateMutations.stateDelta)) {
    // Parallel branches share the engine-owned state object. Merge the update in place before the
    // result enters the persistence queue so a sibling cannot snapshot stale state alongside newer
    // step results. Foreach iterations retain their isolated state update until the iteration
    // result is applied by the parent control-flow handler.
    executionContext.state = applyStateMutations(
      executionContext.foreachIndex !== undefined && isPlainObject(sharedState) ? { ...sharedState } : sharedState,
      stateMutations,
    );
  }

  delete executionContext.activeStepsPath[step.id];

  if (
    abortController.signal.aborted &&
    (abortController.signal.reason === WORKFLOW_CANCELLED_SYMBOL ||
      abortController.signal.reason instanceof WorkflowCancelRequestedError)
  ) {
    execResults = { ...execResults, status: 'canceled', endedAt: Date.now() };
  }

  if (nestedRunId) {
    execResults.metadata = {
      ...(stepInfo.metadata as Record<string, unknown> | undefined),
      ...execResults.metadata,
      nestedRunId,
    };
  }

  const stepResultForFence = {
    ...omitPriorCompletionFields(stepInfo),
    ...execResults,
  } as StepResult<any, any, any, any>;
  const publicationBlocked = await persistThenPublishStepResult({
    engine,
    workflowId,
    runId,
    resourceId,
    serializedStepGraph,
    stepResults,
    executionContext,
    requestContext,
    // Upstream #27149: an explicit resume target (the agent loop's initial
    // AGENT_RUN) wins over the suspending step's span, so repeated resumes stay
    // siblings under the initial invocation.
    tracingContext:
      stepResultForFence.status === 'suspended'
        ? (engine.options?.resumeTracingContext ??
          (persistenceTracingSpan
            ? {
                traceId: persistenceTracingSpan.traceId,
                spanId: resolveExportedSpanId(persistenceTracingSpan),
                parentSpanId: persistenceTracingSpan.getParentSpanId(),
              }
            : undefined))
        : undefined,
    stepId: step.id,
    stepCallId,
    stepAttempt: lifecycleStepState.stepAttempt,
    execResults: stepResultForFence,
    pubsub,
    suppressLifecycleEvents,
    emitLegacy: !skipEmits,
    deferLifecycleResult,
    deferStepResult,
    iterationCount,
    phase: 'step-result',
  });
  if (publicationBlocked) {
    // The durable terminal owner has already emitted its workflow terminal.
    // Convert the local result to a stop signal, but suppress this worker's
    // delayed step terminal so nothing is appended after workflow.finished.
    execResults = { ...execResults, status: 'canceled', endedAt: Date.now() };
  }

  if (execResults.status != 'failed') {
    await engine.endStepSpan({
      span: stepSpan,
      operationId: `workflow.${workflowId}.run.${runId}.step.${step.id}.span.end`,
      endOptions: {
        ...workflowTermination(execResults),
        output: execResults.output,
        attributes: {
          status: execResults.status,
        },
      },
    });
  }

  // Return the object the fence write stored: storage v2 writes a step result again when its
  // reference changes.
  const stepResult = publicationBlocked
    ? ({ ...stepResultForFence, ...execResults } as StepResult<any, any, any, any>)
    : stepResultForFence;

  return {
    result: stepResult,
    stepResults: { [step.id]: stepResult },
    mutableContext:
      executionContext.foreachIndex === undefined
        ? engine.buildMutableContext(executionContext)
        : {
            ...engine.buildMutableContext({
              ...executionContext,
              state: stateMutations?.stateUpdate ?? sharedState,
            }),
            stateBase: stateMutations?.stateBase,
            stateDelta: stateMutations?.stateDelta,
          },
    // Serialize requestContext only for engines that restore it from
    // serialized results (Inngest memoization); the default engine keeps
    // the original reference and never reads this field, so serializing
    // here would probe every stored value with JSON.stringify on every step.
    requestContext: engine.requiresDurableContextSerialization()
      ? engine.serializeRequestContext(requestContext)
      : undefined,
  };
}

export interface RunScorersParams extends ObservabilityContext {
  engine: DefaultExecutionEngine;
  scorers: DynamicArgument<MastraScorers>;
  runId: string;
  input: any;
  output: any;
  requestContext: RequestContext;
  workflowId: string;
  stepId: string;
  disableScorers?: boolean;
}

export async function runScorersForStep(params: RunScorersParams): Promise<void> {
  const { engine, scorers, runId, input, output, workflowId, stepId, requestContext, disableScorers, ...rest } = params;
  const observabilityContext = resolveObservabilityContext(rest);

  let scorersToUse = scorers;
  if (typeof scorersToUse === 'function') {
    try {
      scorersToUse = await resolveDynamicArgument(scorersToUse, { requestContext });
    } catch (e) {
      const errorInstance = getErrorFromUnknown(e, { serializeStack: false });
      const mastraError = new MastraError(
        {
          id: 'WORKFLOW_FAILED_TO_FETCH_SCORERS',
          domain: ErrorDomain.MASTRA_WORKFLOW,
          category: ErrorCategory.USER,
          details: {
            runId,
            workflowId,
            stepId,
          },
        },
        errorInstance,
      );
      engine.getLogger()?.trackException(mastraError);
      engine.getLogger()?.error('Error fetching scorers: ' + errorInstance?.stack);
    }
  }

  if (!disableScorers && scorersToUse && Object.keys(scorersToUse || {}).length > 0) {
    for (const [_id, scorerObject] of Object.entries(scorersToUse || {})) {
      if (engine.mastra) {
        scorerObject.scorer.__registerMastra(engine.mastra);
        engine.mastra.addScorer(scorerObject.scorer, undefined, { source: 'code' });
      }
      runScorer({
        mastra: engine.mastra,
        scorerId: scorerObject.scorer.id,
        scorerObject: scorerObject,
        runId: runId,
        input: input,
        output: output,
        requestContext,
        entity: {
          id: workflowId,
          stepId: stepId,
        },
        structuredOutput: true,
        source: 'LIVE',
        entityType: 'WORKFLOW',
        ...observabilityContext,
      });
    }
  }
}

/**
 * Emit step result events (suspended, result, finish).
 * Shared between Default and Inngest execution engines.
 */
export async function emitStepResultEvents(params: {
  stepId: string;
  stepCallId?: string;
  stepAttempt?: number;
  workflowId?: string;
  executionGeneration?: string;
  execResults:
    | StepResult<any, any, any, any>
    | { status: 'canceled'; output?: unknown; error?: unknown; suspendPayload?: unknown };
  pubsub: PubSub;
  runId: string;
  /** Preserve historical watch suppression while still emitting canonical lifecycle events. */
  emitLegacy?: boolean;
  /** Canonical events accepted with the fenced snapshot. An empty array suppresses them. */
  canonicalEvents?: WorkflowLifecycleEvent[];
}): Promise<void> {
  const {
    stepId,
    stepCallId,
    stepAttempt,
    workflowId,
    executionGeneration,
    execResults,
    pubsub,
    runId,
    emitLegacy = true,
    canonicalEvents,
  } = params;
  const lifecycleStatus = (execResults as any).status === 'bailed' ? ('success' as const) : execResults.status;
  const payloadBase = stepCallId
    ? { id: stepId, stepCallId, ...(stepAttempt === undefined ? {} : { stepAttempt }) }
    : { id: stepId };

  if (execResults.status === 'suspended') {
    if (emitLegacy) {
      await pubsub.publish(`workflow.events.v2.${runId}`, {
        type: 'watch',
        runId,
        data: { type: 'workflow-step-suspended', payload: { ...payloadBase, ...execResults } },
      });
    }
    if (canonicalEvents !== undefined && workflowId && executionGeneration) {
      for (const event of canonicalEvents) {
        await publishWorkflowLifecycleEvent({ pubsub, workflowId, runId, executionGeneration, event });
      }
    } else if (stepCallId && stepAttempt && workflowId && executionGeneration) {
      await publishWorkflowLifecycleEvent({
        pubsub,
        workflowId,
        runId,
        executionGeneration,
        event: {
          type: 'step.suspended',
          stepId,
          stepCallId,
          stepAttempt,
          suspendPayload: execResults.suspendPayload,
        },
      });
    }
  } else {
    if (emitLegacy) {
      await pubsub.publish(`workflow.events.v2.${runId}`, {
        type: 'watch',
        runId,
        data: { type: 'workflow-step-result', payload: { ...payloadBase, ...execResults } },
      });
      await pubsub.publish(`workflow.events.v2.${runId}`, {
        type: 'watch',
        runId,
        data: {
          type: 'workflow-step-finish',
          payload: { ...payloadBase, status: execResults.status, metadata: {} },
        },
      });
    }
    if (canonicalEvents !== undefined && workflowId && executionGeneration) {
      for (const event of canonicalEvents) {
        await publishWorkflowLifecycleEvent({ pubsub, workflowId, runId, executionGeneration, event });
      }
    } else if (stepCallId && stepAttempt && workflowId && executionGeneration) {
      const identity = { stepId, stepCallId, stepAttempt };
      if (lifecycleStatus === 'success') {
        await publishWorkflowLifecycleEvent({
          pubsub,
          workflowId,
          runId,
          executionGeneration,
          event: { type: 'step.completed', ...identity, output: (execResults as any).output },
        });
      } else if (lifecycleStatus === 'failed') {
        await publishWorkflowLifecycleEvent({
          pubsub,
          workflowId,
          runId,
          executionGeneration,
          event: { type: 'step.failed', ...identity, error: (execResults as any).error },
        });
      } else if (lifecycleStatus === 'canceled') {
        await publishWorkflowLifecycleEvent({
          pubsub,
          workflowId,
          runId,
          executionGeneration,
          event: { type: 'step.canceled', ...identity },
        });
      }

      if (lifecycleStatus === 'success' || lifecycleStatus === 'failed' || lifecycleStatus === 'canceled') {
        await publishWorkflowLifecycleEvent({
          pubsub,
          workflowId,
          runId,
          executionGeneration,
          event: { type: 'step.finished', ...identity, status: lifecycleStatus },
        });
      }
    }
  }
}

function collectStepResultLifecycleEvents(params: {
  stepId: string;
  stepCallId?: string;
  stepAttempt?: number;
  execResults:
    | StepResult<any, any, any, any>
    | { status: string; output?: unknown; error?: unknown; suspendPayload?: unknown };
}): WorkflowLifecycleEvent[] {
  const { stepId, stepCallId, stepAttempt, execResults } = params;
  if (!stepCallId || !stepAttempt) return [];
  const identity = { stepId, stepCallId, stepAttempt };
  if (execResults.status === 'suspended') {
    return [
      {
        type: 'step.suspended',
        ...identity,
        suspendPayload: (execResults as { suspendPayload?: unknown }).suspendPayload,
      },
    ];
  }
  const lifecycleStatus = execResults.status === 'bailed' ? ('success' as const) : execResults.status;
  const events: WorkflowLifecycleEvent[] = [];
  if (lifecycleStatus === 'success') {
    events.push({ type: 'step.completed', ...identity, output: (execResults as { output?: unknown }).output });
  } else if (lifecycleStatus === 'failed') {
    const rawError = (execResults as { error?: unknown }).error;
    const persistedError =
      rawError instanceof Error ? getErrorFromUnknown(rawError, { serializeStack: false }).toJSON() : rawError;
    events.push({ type: 'step.failed', ...identity, error: persistedError });
  } else if (lifecycleStatus === 'canceled') {
    events.push({ type: 'step.canceled', ...identity });
  }
  if (lifecycleStatus === 'success' || lifecycleStatus === 'failed' || lifecycleStatus === 'canceled') {
    events.push({
      type: 'step.finished',
      ...identity,
      status: lifecycleStatus,
    });
  }
  return events;
}

/**
 * The step results and execution context persisted with a step's result write.
 *
 * A loop or foreach body shares its step id with the enclosing entry, so a
 * successful iteration persisted as a finished `success` would make a restart
 * treat the whole entry as finished (`getRestartStartIndex`) and skip the
 * remaining iterations, the loop condition, or the foreach aggregation. Until
 * the entry itself finishes (its entry-end write), persist a successful
 * iteration in the same shape as its start write: `running` and still in
 * `activeStepsPath`, so a restart re-enters the entry (and restarts, rather
 * than re-starts, a nested workflow body). The in-memory result and the
 * lifecycle events keep the real iteration outcome.
 */
function iterationWriteView(params: {
  stepResults: Record<string, StepResult<any, any, any, any>>;
  executionContext: ExecutionContext;
  stepId: string;
  execResults: StepResult<any, any, any, any>;
  iterationCount?: number;
}): { stepResults: Record<string, StepResult<any, any, any, any>>; executionContext: ExecutionContext } {
  const { executionContext, stepId, execResults } = params;
  const isIteration = executionContext.foreachIndex !== undefined || params.iterationCount !== undefined;
  if (!isIteration) return { stepResults: params.stepResults, executionContext };
  // Upstream #27932 (adopted for the default engine too): a suspended foreach iteration
  // does not settle the entry while siblings may still run, so its write keeps the
  // entry `running` like a successful iteration. The entry-end write records the
  // aggregate suspension (with its foreach index) once every admitted sibling settles.
  const keepsEntryRunning =
    execResults.status === 'success' ||
    (execResults.status === 'suspended' && executionContext.foreachIndex !== undefined);
  if (!keepsEntryRunning) {
    return { stepResults: { ...params.stepResults, [stepId]: execResults }, executionContext };
  }
  return {
    stepResults: {
      ...params.stepResults,
      [stepId]: {
        ...omitPriorCompletionFields(execResults as unknown as Record<string, unknown>),
        status: 'running',
      } as unknown as StepResult<any, any, any, any>,
    },
    executionContext: {
      ...executionContext,
      activeStepsPath: { ...executionContext.activeStepsPath, [stepId]: executionContext.executionPath },
    },
  };
}

/**
 * Whether a step result's canonical events may be published after its write settled with `outcome`.
 * `canonicalEvents` is unset when storage did not narrow them, so all of the result's own apply.
 */
export async function admitStepResultPublication(
  engine: DefaultExecutionEngine,
  write: PersistStepUpdateParams,
  outcome: PersistWorkflowStepUpdateResult | void,
): Promise<{ blocked: true } | { blocked: false; canonicalEvents?: WorkflowLifecycleEvent[] }> {
  const { workflowId, runId, executionContext, workflowStatus } = write;
  if (executionContext.transientExecution) return { blocked: false };
  const isProtectedIntermediateWrite = outcome?.status === 'protected_state' && workflowStatus === 'running';
  // An accepted write can be acknowledged after a remote cancellation has
  // already published its terminal event. Keep the publication-time check
  // until storage and delivery share an ordered lifecycle authority.
  if (!outcome || outcome.status === 'persisted' || isProtectedIntermediateWrite) {
    const executionGeneration = requireWorkflowExecutionGeneration(
      executionContext.executionGeneration,
      `Workflow step result ${workflowId}/${runId}/${write.phase}`,
    );
    const disposition = await engine.getAuthoritativeExecutionDisposition({ workflowId, runId, executionGeneration });
    if (disposition) return { blocked: true };
  }
  if (outcome && outcome.status !== 'persisted' && !isProtectedIntermediateWrite) return { blocked: true };
  if (outcome?.status === 'persisted') return { blocked: false, canonicalEvents: outcome.acceptedEvents ?? [] };
  if (engine.options?.pruneSnapshot) {
    return { blocked: false, canonicalEvents: prepareStepSnapshot(engine, write).prunedLifecycleEvents ?? [] };
  }
  return { blocked: false };
}

async function persistThenPublishStepResult(params: {
  engine: DefaultExecutionEngine;
  workflowId: string;
  runId: string;
  resourceId?: string;
  serializedStepGraph: SerializedStepFlowEntry[];
  stepResults: Record<string, StepResult<any, any, any, any>>;
  executionContext: ExecutionContext;
  requestContext: ExecuteStepParams['requestContext'];
  tracingContext?: {
    traceId?: string;
    spanId?: string;
    parentSpanId?: string;
  };
  stepId: string;
  stepCallId?: string;
  stepAttempt?: number;
  execResults: StepResult<any, any, any, any>;
  pubsub: PubSub;
  suppressLifecycleEvents: boolean;
  emitLegacy: boolean;
  deferLifecycleResult?: (emission: Promise<void>) => void;
  deferStepResult?: (lifecycleEvents: WorkflowLifecycleEvent[]) => void;
  /** Set when this step is the body of a loop iteration. */
  iterationCount?: number;
  phase: string;
}): Promise<boolean> {
  // Sibling branches share this map. Record the local result before awaiting
  // persistence/publication so a sibling cannot overwrite it with "running".
  // Foreach iterations share one step id and retain their aggregate separately.
  if (params.executionContext.foreachIndex === undefined) {
    params.stepResults[params.stepId] = params.execResults;
  }
  const lifecycleEvents = collectStepResultLifecycleEvents(params);
  if (params.deferStepResult) {
    params.deferStepResult(lifecycleEvents);
    return false;
  }
  let canonicalEventsForPublication: WorkflowLifecycleEvent[] | undefined;
  const isCompositeChild =
    params.executionContext.foreachIndex !== undefined || params.executionContext.executionPath.length > 1;
  const stepStatus = params.execResults.status as WorkflowRunStatus;
  const workflowStatus =
    !isCompositeChild && (stepStatus === 'suspended' || stepStatus === 'paused') ? stepStatus : 'running';
  if (!params.executionContext.transientExecution) {
    const writeView = iterationWriteView(params);
    const persistenceParams: PersistStepUpdateParams = {
      workflowId: params.workflowId,
      runId: params.runId,
      resourceId: params.resourceId,
      serializedStepGraph: params.serializedStepGraph,
      stepResults: writeView.stepResults,
      executionContext: writeView.executionContext,
      workflowStatus,
      requestContext: params.requestContext,
      tracingContext: params.tracingContext,
      lifecycleEvents,
      phase: params.phase,
    };
    const outcome: PersistWorkflowStepUpdateResult | void = await params.engine.persistStepUpdate(persistenceParams);
    const publication = await admitStepResultPublication(params.engine, persistenceParams, outcome);
    if (publication.blocked) return true;
    canonicalEventsForPublication = publication.canonicalEvents;
  }

  if (params.suppressLifecycleEvents) {
    return false;
  }

  const executionGeneration = params.executionContext.executionGeneration;
  const emitOperationId = `workflow.${params.workflowId}.run.${params.runId}.step.${params.stepId}.emit_result`;
  const lifecycleResultEmission = params.engine.wrapDurableOperation(emitOperationId, async () => {
    await emitStepResultEvents({
      stepId: params.stepId,
      stepCallId: params.stepCallId,
      stepAttempt: params.stepAttempt,
      workflowId: params.workflowId,
      executionGeneration,
      execResults: params.execResults,
      pubsub: params.pubsub,
      runId: params.runId,
      emitLegacy: params.emitLegacy,
      canonicalEvents: canonicalEventsForPublication,
    });
  });
  if (params.deferLifecycleResult) {
    params.deferLifecycleResult(lifecycleResultEmission);
  } else {
    await lifecycleResultEmission;
  }
  return false;
}
