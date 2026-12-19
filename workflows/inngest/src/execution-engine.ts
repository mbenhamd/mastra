import { AsyncLocalStorage } from 'node:async_hooks';
import { createHash } from 'node:crypto';
import { emitSuspendedEvent } from '@mastra/core/agent/durable';
import type { ActorSignal } from '@mastra/core/auth/ee';
import type { RequestContext } from '@mastra/core/di';
import { getErrorFromUnknown, MastraNonRetryableError } from '@mastra/core/error';
import type { SerializedError } from '@mastra/core/error';
import type { PubSub } from '@mastra/core/events';
import type { Mastra } from '@mastra/core/mastra';
import * as coreObservability from '@mastra/core/observability';
import type { EntityType, SpanOutcomeFields, SpanSnapshot, SpanType } from '@mastra/core/observability';
import * as coreContextStorage from '@mastra/core/observability/context-storage';
import {
  DefaultExecutionEngine,
  createTimeTravelExecutionParams,
  requireWorkflowExecutionGeneration,
} from '@mastra/core/workflows';
import type {
  ExecutionContext,
  Step,
  StepResult,
  StepFailure,
  ExecutionEngineOptions,
  TimeTravelExecutionParams,
  WorkflowResult,
} from '@mastra/core/workflows';
import type { Inngest, BaseContext } from 'inngest';
import { NonRetriableError, StepError } from 'inngest';
import { NESTED_WORKFLOW_OUTPUT_MODE } from './nested-workflow-output';
import { workflowTermination } from './observability-compat';
import { inngestWorkflowResumeOperationHash } from './resume-operation';
import { InngestWorkflow } from './workflow';

const RESUMED_CHILD_TERMINAL_STATUSES = new Set(['success', 'failed', 'canceled', 'tripwire', 'bailed', 'skipped']);
const NESTED_WORKFLOW_RUN_ID_NAMESPACE = 'inngest-nested-workflow-run-v1';

function deriveNestedWorkflowRunId({
  workflowId,
  parentRunId,
  stepId,
  executionPath,
  foreachIndex,
  loopIterationCount,
  executionGeneration,
}: {
  workflowId: string;
  parentRunId: string;
  stepId: string;
  executionPath: number[];
  foreachIndex?: number;
  loopIterationCount?: number;
  executionGeneration?: string;
}): string {
  const identity = [
    NESTED_WORKFLOW_RUN_ID_NAMESPACE,
    workflowId,
    parentRunId,
    stepId,
    executionPath,
    foreachIndex ?? null,
    loopIterationCount ?? null,
    executionGeneration ?? null,
  ];

  return `nested-${createHash('sha256').update(JSON.stringify(identity)).digest('hex')}`;
}

function isNonRetryableStepFailure(error: unknown): boolean {
  if (error instanceof MastraNonRetryableError || error instanceof NonRetriableError) {
    return true;
  }

  if (error instanceof Error && error.cause !== undefined && isNonRetryableStepFailure(error.cause)) {
    return true;
  }

  if (error && typeof error === 'object') {
    const record = error as {
      nonRetryable?: true;
      error?: unknown;
      name?: string;
      isNonRetryable?: boolean;
    };

    if (record.nonRetryable) {
      return true;
    }

    if (record.name === 'MastraNonRetryableError' || record.isNonRetryable) {
      return true;
    }

    if (record.error !== undefined && isNonRetryableStepFailure(record.error)) {
      return true;
    }
  }

  return false;
}

const retryCountStorage = new AsyncLocalStorage<number>();

const BUILTIN_ERROR_TYPES = [TypeError, RangeError, ReferenceError, SyntaxError, EvalError, URIError, AggregateError];

export class InngestExecutionEngine extends DefaultExecutionEngine {
  private inngestStep: BaseContext<Inngest>['step'];
  /** A suspension in the failed nested run already ended the spans of the durable agent's segment. */
  segmentEnded = false;

  constructor(
    mastra: Mastra,
    inngestStep: BaseContext<Inngest>['step'],
    _inngestAttempts: number = 0,
    options: ExecutionEngineOptions,
    private parentStream?: { workflowId: string; runId: string },
    /** Inngest's id for this function run: stable across its replays, new for each resume. */
    private inngestRunId?: string,
    /** The run's root span. Step spans start without a live parent, so they take its trace state. */
    private workflowSpan?: Pick<SpanSnapshot<SpanType>, 'traceState'>,
  ) {
    super({ mastra, options });
    this.inngestStep = inngestStep;
  }

  override getOrGenerateRetryCount(_stepId: string): number {
    return retryCountStorage.getStore() ?? 0;
  }

  // =============================================================================
  // Hook Overrides
  // =============================================================================

  /**
   * Format errors while preserving Error instances and their custom properties.
   * Uses getErrorFromUnknown to ensure all error properties are preserved.
   */
  protected formatResultError(
    error: Error | string | undefined,
    lastOutput: StepResult<any, any, any, any>,
  ): SerializedError {
    const outputError = (lastOutput as StepFailure<any, any, any, any>)?.error;
    const errorSource = error || outputError;
    const errorInstance = getErrorFromUnknown(errorSource, {
      serializeStack: true, // Include stack in JSON for better debugging in Inngest
      fallbackMessage: 'Unknown workflow error',
    });
    const serialized = errorInstance.toJSON();
    const origin = coreObservability.getSpanErrorOrigin?.(errorSource);
    if (origin) coreObservability.setSpanErrorOrigin?.(serialized, origin);
    return serialized;
  }

  /**
   * Detect InngestWorkflow instances for special nested workflow handling
   */
  isNestedWorkflowStep(step: Step<any, any, any>): boolean {
    return step instanceof InngestWorkflow;
  }

  /**
   * Inngest requires requestContext serialization for memoization.
   * When steps are replayed, the original function doesn't re-execute,
   * so requestContext modifications must be captured and restored.
   */
  requiresDurableContextSerialization(): boolean {
    return true;
  }

  /**
   * Execute a step with retry logic for Inngest.
   * Each attempt is its own step.run() that fails as NonRetriableError, so Inngest never
   * retries step code; this loop owns the retries. After retries are exhausted we return
   * a failed result instead of rethrowing.
   */
  async executeStepWithRetry<T>(
    stepId: string,
    runStep: (retryCount: number) => Promise<T>,
    params: {
      retries: number;
      delay: number;
      stepSpan?: any;
      workflowId: string;
      runId: string;
    },
  ): Promise<
    | { ok: true; result: T }
    | {
        ok: false;
        error: { status: 'failed'; error: Error; endedAt: number; nonRetryable?: true; retryCount?: number };
      }
  > {
    for (let i = 0; i < params.retries + 1; i++) {
      if (i > 0 && params.delay) {
        await new Promise(resolve => setTimeout(resolve, params.delay));
      }
      try {
        // Every attempt needs its own Inngest step id. On function replay the
        // failed attempt is restored from durable history and the loop advances
        // to the next id without re-running the user callback. Each attempt
        // fails as NonRetriableError so Inngest never retries step code; this
        // loop owns the retries.
        const attemptId = `${params.stepSpan?.id ?? stepId}:attempt:${i}`;
        const runAttempt = () => this.runDurably(`${stepId}.attempt.${i}`, () => runStep(i), NonRetriableError);
        const result = await retryCountStorage.run(
          i,
          () => coreContextStorage.withSpanErrorAttempt?.(attemptId, runAttempt) ?? runAttempt(),
        );
        return { ok: true, result };
      } catch (e) {
        // Decide from the serialized failure in the cause, not the thrown error: the
        // transport error is always NonRetriableError (a StepError named
        // "NonRetriableError" under a real Inngest server), whatever the step threw.
        const cause = (e as any)?.cause;
        // This catch runs for both a fresh attempt and its memoized failure. Rebuild
        // the local count from that same attempt identity, without re-exporting children.
        const failure = getErrorFromUnknown(cause?.status === 'failed' ? cause.error : e);
        const transportedOrigin = coreObservability.getSpanErrorOrigin?.(e);
        if (transportedOrigin) coreObservability.setSpanErrorOrigin?.(failure, transportedOrigin);
        const attemptId = `${params.stepSpan?.id ?? stepId}:attempt:${i}`;
        const record = () => params.stepSpan?.recordError?.(failure, { occurrenceId: attemptId });
        if (coreContextStorage.withSpanErrorAttempt) coreContextStorage.withSpanErrorAttempt(attemptId, record);
        else record();
        if (cause?.status === 'failed') cause.error = failure;
        const isNonRetryable = isNonRetryableStepFailure(cause?.status === 'failed' ? cause : e);

        if (isNonRetryable || i === params.retries) {
          if (cause?.status === 'failed') {
            await this.errorStepSpan({
              span: params.stepSpan,
              operationId: `workflow.${params.workflowId}.run.${params.runId}.step.${stepId}.span.error`,
              errorOptions: {
                ...workflowTermination({
                  status: 'failed',
                  error: cause.error,
                }),
                error: failure,
                attributes: { status: 'failed' },
              },
            });
            // Ensure cause.error is an Error instance
            if (cause.error && !(cause.error instanceof Error)) {
              cause.error = getErrorFromUnknown(cause.error, { serializeStack: false });
            }
            const { __mastraSpanErrorOrigin: _transportOrigin, ...publicFailure } = cause;
            return {
              ok: false,
              error: {
                ...publicFailure,
                retryCount: i,
                ...(isNonRetryable && { nonRetryable: true as const }),
              },
            };
          }

          // Fallback for other errors - preserve the original error instance
          const errorInstance = getErrorFromUnknown(e, {
            serializeStack: false,
            fallbackMessage: 'Unknown step execution error',
          });
          await this.errorStepSpan({
            span: params.stepSpan,
            operationId: `workflow.${params.workflowId}.run.${params.runId}.step.${stepId}.span.error`,
            errorOptions: {
              ...workflowTermination({ status: 'failed', error: errorInstance }),
              error: errorInstance,
              attributes: { status: 'failed' },
            },
          });
          return {
            ok: false,
            error: {
              status: 'failed',
              error: errorInstance,
              endedAt: Date.now(),
              retryCount: i,
              ...(isNonRetryable && { nonRetryable: true as const }),
            },
          };
        }
      }
    }
    // Should never reach here, but TypeScript needs it
    return {
      ok: false,
      error: { status: 'failed', error: new Error('Unknown error'), endedAt: Date.now(), retryCount: params.retries },
    };
  }

  /**
   * Use Inngest's sleep primitive for durability
   */
  async executeSleepDuration(duration: number, sleepId: string, workflowId: string): Promise<void> {
    await this.inngestStep.sleep(`workflow.${workflowId}.sleep.${sleepId}`, duration < 0 ? 0 : duration);
  }

  /**
   * Use Inngest's sleepUntil primitive for durability
   */
  async executeSleepUntilDate(date: Date, sleepUntilId: string, workflowId: string): Promise<void> {
    await this.inngestStep.sleepUntil(`workflow.${workflowId}.sleepUntil.${sleepUntilId}`, date);
  }

  /**
   * Wrap durable operations in Inngest step.run() for durability.
   *
   * IMPORTANT: Errors are wrapped with a cause structure before throwing.
   * This is necessary because Inngest's error serialization (serialize-error-cjs)
   * only captures standard Error properties (message, name, stack, code, cause).
   * Custom properties like statusCode, responseHeaders from AI SDK errors would
   * be lost. By putting our serialized error (via getErrorFromUnknown with toJSON())
   * in the cause property, we ensure custom properties survive serialization.
   * The cause property is in serialize-error-cjs's allowlist, and when the cause
   * object is finally JSON.stringify'd, our error's toJSON() is called.
   *
   * Failures here stay retriable, so a non-zero function-level `retries` covers
   * transient errors in these operations (spans, event publishing, conditions).
   */
  async wrapDurableOperation<T>(operationId: string, operationFn: () => Promise<T>): Promise<T> {
    return this.runDurably(operationId, operationFn, Error);
  }

  /**
   * Runs `operationFn` in step.run() and throws failures as `ErrorType` with the
   * serialized failure in the cause. Step code passes NonRetriableError because Inngest
   * applies the function-level `retries` to every step.run() that throws, and step
   * retries are already handled by executeStepWithRetry.
   */
  private async runDurably<T>(
    operationId: string,
    operationFn: () => Promise<T>,
    ErrorType: new (message: string, options: { cause: unknown }) => Error,
  ): Promise<T> {
    const result = await this.inngestStep.run(operationId, async () => {
      try {
        const fnResult = await operationFn();
        return fnResult;
      } catch (e) {
        const errorInstance = getErrorFromUnknown(e, {
          serializeStack: true,
          fallbackMessage: 'Unknown step execution error',
        });
        const isNonRetryable = isNonRetryableStepFailure(e);
        const wrapped = new ErrorType(errorInstance.message, {
          cause: {
            status: 'failed',
            error: errorInstance,
            __mastraSpanErrorOrigin: coreObservability.getSpanErrorOrigin?.(errorInstance),
            endedAt: Date.now(),
            ...(isNonRetryable && { nonRetryable: true as const }),
          },
        });
        // Report the original failure site to Inngest instead of this wrapper frame.
        if (errorInstance.stack) {
          wrapped.stack = errorInstance.stack;
        }
        // Inngest derives the reported `name` from the prototype, so keep built-in error types (e.g. TypeError).
        const builtinErrorType =
          e instanceof Error
            ? BUILTIN_ERROR_TYPES.find(BuiltinType => Object.getPrototypeOf(e) === BuiltinType.prototype)
            : undefined;
        // A NonRetriableError keeps its own `name`, which Inngest also checks, so it stays non-retriable.
        // Newer SDKs report that `name` instead of the prototype's; the stack still shows the original type.
        if (builtinErrorType) {
          Object.setPrototypeOf(wrapped, builtinErrorType.prototype);
        }
        throw wrapped;
      }
    });
    return result as T;
  }

  /**
   * Provide Inngest step primitive in engine context
   */
  getEngineContext(): Record<string, any> {
    return { step: this.inngestStep, inngestRunId: this.inngestRunId };
  }

  /**
   * For Inngest, lifecycle callbacks are invoked in the workflow's finalize step
   * (wrapped in step.run for durability), not in execute(). Override to skip.
   */
  public async invokeLifecycleCallbacks(_result: {
    status: any;
    result?: any;
    error?: any;
    steps: Record<string, any>;
    tripwire?: any;
    runId: string;
    workflowId: string;
    resourceId?: string;
    input?: any;
    requestContext: RequestContext;
    state: Record<string, any>;
  }): Promise<void> {
    // No-op: Inngest handles callbacks in workflow.ts finalize step
  }

  /**
   * Actually invoke the lifecycle callbacks. Called from workflow.ts finalize step.
   */
  public async invokeLifecycleCallbacksInternal(result: {
    status: any;
    result?: any;
    error?: any;
    steps: Record<string, any>;
    tripwire?: any;
    runId: string;
    workflowId: string;
    resourceId?: string;
    input?: any;
    requestContext: RequestContext;
    state: Record<string, any>;
  }): Promise<void> {
    return super.invokeLifecycleCallbacks(result);
  }

  // =============================================================================
  // Durable Span Lifecycle Hooks
  // =============================================================================

  /**
   * The trace's hidden input/output and request context keys. A live parent hands them down;
   * spans here start from ids, so they take them from the nearest parent.
   */
  private inheritedTraceState(parentSpan: any) {
    const parent: typeof this.workflowSpan = parentSpan ?? this.workflowSpan;
    return parent?.traceState;
  }

  /**
   * Create a step span durably - on first execution, creates and exports span.
   * On replay, returns cached span data without re-creating.
   */
  async createStepSpan(params: {
    parentSpan: any;
    stepId: string;
    operationId: string;
    options: SpanOutcomeFields & {
      name: string;
      type: any;
      input?: unknown;
      entityType?: string;
      entityId?: string;
      attributes?: Record<string, unknown>;
      tracingPolicy?: any;
    };
    executionContext: ExecutionContext;
  }): Promise<any> {
    const { executionContext, operationId, options, parentSpan } = params;

    // Use the actual parent span's ID if provided (e.g., for steps inside control-flow),
    // otherwise fall back to workflow span
    const parentSpanId = parentSpan?.id ?? executionContext.tracingIds?.workflowSpanId;

    // Without observability there is no span to memoize; skip the durable operation.
    if (!this.mastra?.observability?.getSelectedInstance({})) return undefined;

    // Use wrapDurableOperation to memoize span creation
    const exportedSpan = await this.wrapDurableOperation(operationId, async () => {
      const observability = this.mastra?.observability?.getSelectedInstance({});
      if (!observability) return undefined;

      // Create span using tracingIds for traceId, and actual parent span for parentSpanId
      const span = observability.startSpan({
        ...options,
        entityType: options.entityType as EntityType | undefined,
        traceId: parentSpan?.traceId ?? executionContext.tracingIds?.traceId,
        parentSpanId,
        samplingDecision: executionContext.tracingIds?.sampled,
        traceState: this.inheritedTraceState(parentSpan),
      });

      // Return serializable form
      return span?.snapshot?.() ?? span?.exportSpan();
    });

    // Return a rebuilt span that can have .end()/.error() called later
    if (exportedSpan) {
      const observability = this.mastra?.observability?.getSelectedInstance({});
      return observability?.rebuildSpan(exportedSpan);
    }

    return undefined;
  }

  /**
   * End a step span durably.
   */
  async endStepSpan(params: {
    span: any;
    operationId: string;
    endOptions: SpanOutcomeFields & {
      output?: unknown;
      attributes?: Record<string, unknown>;
    };
  }): Promise<void> {
    const { span, operationId, endOptions } = params;
    if (!span) return;

    await this.wrapDurableOperation(operationId, async () => {
      span.end(endOptions);
    });
  }

  /**
   * Record error on step span durably.
   */
  async errorStepSpan(params: {
    span: any;
    operationId: string;
    errorOptions: SpanOutcomeFields & {
      error: Error;
      origin?: 'new' | 'propagated';
      attributes?: Record<string, unknown>;
    };
  }): Promise<void> {
    const { span, operationId, errorOptions } = params;
    if (!span) return;

    const origin = await this.wrapDurableOperation(operationId, async () => {
      span.error(errorOptions);
      return coreObservability.getSpanErrorOrigin?.(errorOptions.error);
    });
    // Restore attribution even when the error operation was replayed from its memoized result.
    if (origin) coreObservability.setSpanErrorOrigin?.(errorOptions.error, origin);
  }

  /**
   * Create a generic child span durably (for control-flow operations).
   * On first execution, creates and exports span. On replay, returns cached span data.
   */
  async createChildSpan(params: {
    parentSpan: any;
    operationId: string;
    options: SpanOutcomeFields & {
      name: string;
      type: any;
      input?: unknown;
      attributes?: Record<string, unknown>;
    };
    executionContext: ExecutionContext;
  }): Promise<any> {
    const { executionContext, operationId, options, parentSpan } = params;

    // Use the actual parent span's ID if provided, otherwise fall back to workflow span
    const parentSpanId = parentSpan?.id ?? executionContext.tracingIds?.workflowSpanId;

    // Without observability there is no span to memoize; skip the durable operation.
    if (!this.mastra?.observability?.getSelectedInstance({})) return undefined;

    // Use wrapDurableOperation to memoize span creation
    const exportedSpan = await this.wrapDurableOperation(operationId, async () => {
      const observability = this.mastra?.observability?.getSelectedInstance({});
      if (!observability) return undefined;

      // Create span using tracingIds for traceId, and actual parent span for parentSpanId
      const span = observability.startSpan({
        ...options,
        traceId: parentSpan?.traceId ?? executionContext.tracingIds?.traceId,
        parentSpanId,
        samplingDecision: executionContext.tracingIds?.sampled,
        traceState: this.inheritedTraceState(parentSpan),
        tracingPolicy: this.options?.tracingPolicy,
      });

      // Return serializable form
      return span?.snapshot?.() ?? span?.exportSpan();
    });

    // Return a rebuilt span that can have .end()/.error() called later
    if (exportedSpan) {
      const observability = this.mastra?.observability?.getSelectedInstance({});
      return observability?.rebuildSpan(exportedSpan);
    }

    return undefined;
  }

  /**
   * End a generic child span durably (for control-flow operations).
   */
  async endChildSpan(params: {
    span: any;
    operationId: string;
    endOptions?: SpanOutcomeFields & {
      output?: unknown;
      attributes?: Record<string, unknown>;
    };
  }): Promise<void> {
    const { span, operationId, endOptions } = params;
    if (!span) return;

    await this.wrapDurableOperation(operationId, async () => {
      span.end(endOptions);
    });
  }

  /**
   * Record error on a generic child span durably (for control-flow operations).
   */
  async errorChildSpan(params: {
    span: any;
    operationId: string;
    errorOptions: SpanOutcomeFields & {
      error: Error;
      origin?: 'new' | 'propagated';
      attributes?: Record<string, unknown>;
    };
  }): Promise<void> {
    const { span, operationId, errorOptions } = params;
    if (!span) return;

    const origin = await this.wrapDurableOperation(operationId, async () => {
      span.error(errorOptions);
      return coreObservability.getSpanErrorOrigin?.(errorOptions.error);
    });
    // Restore attribution even when the error operation was replayed from its memoized result.
    if (origin) coreObservability.setSpanErrorOrigin?.(errorOptions.error, origin);
  }

  /**
   * Execute nested InngestWorkflow using inngestStep.invoke() for durability.
   * This MUST be called directly (not inside step.run()) due to Inngest constraints.
   *
   * @param params - The nested workflow step and its current execution state.
   * @returns The nested workflow step result, or null when the step is not an Inngest workflow.
   */
  async executeWorkflowStep(params: {
    step: Step<string, any, any>;
    stepResults: Record<string, StepResult<any, any, any, any>>;
    executionContext: ExecutionContext;
    resume?: {
      steps: string[];
      resumePayload: any;
      runId?: string;
      label?: string;
    };
    timeTravel?: TimeTravelExecutionParams;
    prevOutput: any;
    inputData: any;
    pubsub: PubSub;
    startedAt: number;
    perStep?: boolean;
    stepSpan?: any;
    actor?: ActorSignal;
    requestContext?: RequestContext;
  }): Promise<StepResult<any, any, any, any> | null> {
    // Only handle InngestWorkflow instances
    if (!(params.step instanceof InngestWorkflow)) {
      return null;
    }

    const {
      step,
      stepResults,
      executionContext,
      resume,
      timeTravel,
      prevOutput,
      inputData,
      pubsub,
      startedAt,
      perStep,
      stepSpan,
      actor,
      requestContext: parentRequestContext,
    } = params;
    const forwardedRequestContext = parentRequestContext
      ? this.serializeRequestContext(parentRequestContext)
      : (inputData?.requestContextEntries ?? {});

    // Build trace context to propagate to nested workflow. Its root span starts in another function
    // run, so the trace's hidden input/output and request context keys travel with the ids.
    const { hideInput, hideOutput, requestContextKeys } = this.inheritedTraceState(stepSpan) ?? {};
    const nestedTracingContext = executionContext.tracingIds?.traceId
      ? {
          traceId: executionContext.tracingIds.traceId,
          parentSpanId: stepSpan?.id,
          hideInput,
          hideOutput,
          requestContextKeys,
        }
      : undefined;

    const parentStream = this.parentStream ?? {
      workflowId: executionContext.workflowId,
      runId: executionContext.runId,
    };
    const resumeStepId = resume?.steps?.[0];
    const resumeStepResult = resumeStepId ? stepResults[resumeStepId] : undefined;
    const resumeStepIsSuspended = resumeStepResult?.status === 'suspended';
    const explicitNestedResume = resumeStepId === step.id && resumeStepIsSuspended;
    const resumeRunId = resumeStepResult?.suspendPayload?.__workflow_meta?.runId;
    let result: WorkflowResult<any, any, any, any>;
    let isResume = false;
    let nestedErrorOrigin: ReturnType<typeof coreObservability.getSpanErrorOrigin>;
    let runId: string;

    const isTimeTravel = !!(timeTravel && timeTravel.steps?.length > 1 && timeTravel.steps[0] === step.id);

    // Fresh nested runs use a deterministic, bounded child ID so replay passes
    // address the same child snapshot. The parent run ID remains part of the
    // identity, so recursive nested calls carry their ancestry through the
    // authoritative child run ID in the trigger data.
    // Capture the caller's metadata before invoking the nested workflow. The
    // core step handler shallow-merges this result over the caller step, so
    // returning only nested metadata would otherwise lose loop occurrence
    // state (and any other caller-owned metadata) while the child runs.
    const parentStepMetadata = { ...(stepResults[step.id]?.metadata ?? {}) };
    const loopIterationCount = parentStepMetadata.iterationCount;
    const derivedNestedRunId = deriveNestedWorkflowRunId({
      workflowId: executionContext.workflowId,
      parentRunId: executionContext.runId,
      stepId: step.id,
      executionPath: executionContext.executionPath,
      foreachIndex: executionContext.foreachIndex,
      loopIterationCount,
      executionGeneration: executionContext.executionGeneration,
    });
    const nestedRunIdMetadata = stepResults[step.id]?.metadata?.nestedRunId;
    const timeTravelSourceRunId =
      stepResults[step.id]?.suspendPayload?.__workflow_meta?.runId ??
      (typeof nestedRunIdMetadata === 'string' ? nestedRunIdMetadata : undefined);

    try {
      const workflowsStoreForResume =
        resumeRunId && !explicitNestedResume ? await this.mastra?.getStorage()?.getStore('workflows') : undefined;
      const legacyNestedResumeSnapshot =
        resumeStepIsSuspended && resumeRunId && workflowsStoreForResume
          ? await workflowsStoreForResume.loadWorkflowSnapshot({
              workflowName: step.id,
              runId: resumeRunId,
            })
          : undefined;
      const legacyResumeSource =
        legacyNestedResumeSnapshot?.status === 'running' && legacyNestedResumeSnapshot.resumeCheckpoint
          ? legacyNestedResumeSnapshot.resumeCheckpoint.snapshot
          : legacyNestedResumeSnapshot?.status === 'suspended'
            ? legacyNestedResumeSnapshot
            : undefined;
      const legacyNestedResumeOwned =
        resumeStepId !== undefined &&
        (Object.prototype.hasOwnProperty.call(legacyResumeSource?.suspendedPaths ?? {}, resumeStepId) ||
          legacyNestedResumeSnapshot?.resumeResultReceipt?.operationReplayContext.steps[0] === resumeStepId);
      // The execution handler normally sends a parent-qualified path whose
      // first segment is this nested workflow ID. Keep accepting the older
      // direct-engine shape, where the path starts at the suspended child step,
      // only when the referenced run and suspended path are owned by this
      // workflow. The status and ownership checks prevent stale resume metadata
      // from turning a later sibling or repeated occurrence into a resume.
      isResume =
        resume !== undefined &&
        resume.steps.length > 0 &&
        (explicitNestedResume || (resumeRunId !== undefined && legacyNestedResumeOwned));

      if (isResume && resume) {
        runId = resumeRunId ?? globalThis.crypto.randomUUID();
        const workflowsStore = workflowsStoreForResume ?? (await this.mastra?.getStorage()?.getStore('workflows'));
        const snapshot: any =
          legacyNestedResumeSnapshot ??
          (await workflowsStore?.loadWorkflowSnapshot({
            workflowName: step.id,
            runId: runId,
          }));
        if (!snapshot) {
          throw new NonRetriableError(`Cannot resume nested workflow run ${step.id}/${runId}: snapshot not found`);
        }
        const retainedReceipt = snapshot.resumeResultReceipt;
        const resumeSource =
          snapshot.status === 'running' && snapshot.resumeCheckpoint
            ? snapshot.resumeCheckpoint.snapshot
            : snapshot.status === 'suspended'
              ? snapshot
              : undefined;
        const replayOnly =
          !resumeSource && !retainedReceipt && RESUMED_CHILD_TERMINAL_STATUSES.has(snapshot.status as string);
        if (!resumeSource && !retainedReceipt && !replayOnly) {
          throw new NonRetriableError(
            `Cannot resume nested workflow run ${step.id}/${runId}: workflow run is not suspended`,
          );
        }
        const resumeCapabilities = workflowsStore?.getWorkflowResumeCapabilities();
        if (
          !workflowsStore ||
          resumeCapabilities?.atomicResumeVersion !== 1 ||
          resumeCapabilities.fencedStepUpdateVersion !== 1
        ) {
          throw new NonRetriableError(
            `Workflow storage for nested run ${step.id}/${runId} does not support atomic resume admission and fenced step updates`,
          );
        }
        const resourceId = snapshot.resourceId ?? resumeSource?.resourceId;
        const outputOptions = { includeState: true, includeResumeLabels: true };
        const requestedNestedResumeSteps = explicitNestedResume ? resume.steps.slice(1) : [...resume.steps];
        const parentExecution = {
          workflowId: executionContext.workflowId,
          runId: executionContext.runId,
          executionGeneration: executionContext.executionGeneration,
          lifecycleResumeAttempt: executionContext.lifecycleResumeAttempt,
        };
        const operationHashFor = (steps: string[], resumePath?: number[]) =>
          inngestWorkflowResumeOperationHash({
            workflowId: step.id,
            runId,
            parentExecution,
            resourceId,
            inputData,
            steps,
            resumePayload: resume.resumePayload,
            resumePath,
            requestContext: forwardedRequestContext,
            outputOptions,
            tracingOptions: nestedTracingContext,
            perStep: perStep ?? false,
          });

        let exactReceiptReplay = false;
        if (replayOnly) {
          const invokeResp = (await this.inngestStep.invoke(`workflow.${executionContext.workflowId}.step.${step.id}`, {
            function: step.getFunction(),
            data: {
              inputData,
              initialState: executionContext.state ?? {},
              requestContext: forwardedRequestContext,
              parentStream,
              runId,
              outputOptions,
              nestedWorkflowOutputMode: NESTED_WORKFLOW_OUTPUT_MODE.COMPACT,
              perStep,
              tracingOptions: nestedTracingContext,
              parentSampled: executionContext.tracingIds?.sampled,
              actor,
            },
          })) as any;
          result = invokeResp.result;
          runId = invokeResp.runId;
          executionContext.state = invokeResp.result.state;
          exactReceiptReplay = true;
        } else if (retainedReceipt) {
          const replaySteps =
            requestedNestedResumeSteps.length > 0
              ? requestedNestedResumeSteps
              : retainedReceipt.operationReplayContext.steps;
          const replayOperationHash = operationHashFor(replaySteps, retainedReceipt.operationReplayContext.resumePath);
          const replayReceiptKey = `miwr:v1:${replayOperationHash.slice('sha256:'.length)}`;
          exactReceiptReplay =
            retainedReceipt.runId === runId &&
            retainedReceipt.operationReplayContext.label === resume.label &&
            retainedReceipt.receiptKey === replayReceiptKey &&
            retainedReceipt.resumeOperationHash === replayOperationHash;
          if (exactReceiptReplay) {
            result = retainedReceipt.result as WorkflowResult<any, any, any, any>;
            executionContext.state = retainedReceipt.result.state;
          } else if (!resumeSource) {
            throw new NonRetriableError(
              `Cannot resume nested workflow run ${step.id}/${runId}: terminal result belongs to a different resume operation`,
            );
          }
        }

        if (!exactReceiptReplay) {
          const nestedResumeSteps = [...requestedNestedResumeSteps];
          if (nestedResumeSteps.length === 0) {
            const suspendedStepIds = Object.keys(resumeSource!.suspendedPaths ?? {});
            if (suspendedStepIds.length !== 1) {
              throw new NonRetriableError(
                `Cannot infer nested resume step for ${step.id}/${runId}: expected exactly one suspended step`,
              );
            }
            nestedResumeSteps.push(suspendedStepIds[0]!);
          }
          const lifecycleExecution = {
            executionGeneration: requireWorkflowExecutionGeneration(
              resumeSource!.executionGeneration,
              `Nested Inngest workflow resume ${step.id}/${runId}`,
            ),
            lifecycleResumeAttempt: (resumeSource!.lifecycleResumeAttempt ?? 0) + 1,
            lifecycleStepStates: resumeSource!.lifecycleStepStates ?? {},
          };
          const resumePath = resumeSource!.suspendedPaths?.[nestedResumeSteps[0]!] as number[] | undefined;
          const resumeOperationHash = operationHashFor(nestedResumeSteps, resumePath);
          const receiptKey = `miwr:v1:${resumeOperationHash.slice('sha256:'.length)}`;
          const admission = await workflowsStore.admitWorkflowResume({
            workflowName: step.id,
            runId,
            resourceId,
            resumeOperationHash,
            operationReplayContext: {
              version: 1,
              steps: nestedResumeSteps,
              ...(resume.label === undefined ? {} : { label: resume.label }),
              ...(resumePath === undefined ? {} : { resumePath }),
            },
            executionGeneration: lifecycleExecution.executionGeneration,
            lifecycleResumeAttempt: resumeSource!.lifecycleResumeAttempt ?? 0,
            lifecycleStepStates: resumeSource!.lifecycleStepStates ?? {},
            nextLifecycleResumeAttempt: lifecycleExecution.lifecycleResumeAttempt,
            requestContext: forwardedRequestContext,
          });
          if (admission.status !== 'admitted' && admission.status !== 'already_admitted') {
            throw new NonRetriableError(
              `Cannot resume nested workflow run ${step.id}/${runId}: atomic admission failed with ${admission.status}`,
            );
          }

          let invokeResp: any;
          try {
            invokeResp = await this.inngestStep.invoke(`workflow.${executionContext.workflowId}.step.${step.id}`, {
              function: step.getFunction(),
              data: {
                inputData,
                resourceId,
                requestContext: forwardedRequestContext,
                parentStream,
                runId: runId,
                resume: {
                  runId: runId,
                  steps: nestedResumeSteps,
                  resumePayload: resume.resumePayload,
                  resumePath,
                  label: resume.label,
                  forEachIndex: resume.label ? resumeSource?.resumeLabels?.[resume.label]?.foreachIndex : undefined,
                },
                receiptKey,
                resumeOperationHash,
                parentExecution,
                outputOptions,
                nestedWorkflowOutputMode: NESTED_WORKFLOW_OUTPUT_MODE.COMPACT,
                perStep,
                tracingOptions: nestedTracingContext,
                parentSampled: executionContext.tracingIds?.sampled,
                actor,
                ...lifecycleExecution,
              },
            });
          } catch (invokeError) {
            // The child lifecycle tuple is admitted immediately before invoke.
            if (invokeError instanceof StepError) {
              const authoritativeChild = await workflowsStore.loadWorkflowSnapshot({
                workflowName: step.id,
                runId,
              });
              const terminalReceipt = authoritativeChild?.resumeResultReceipt;
              const hasAuthoritativeTerminalResult =
                terminalReceipt?.runId === runId &&
                terminalReceipt?.receiptKey === receiptKey &&
                terminalReceipt.resumeOperationHash === resumeOperationHash &&
                terminalReceipt.executionGeneration === lifecycleExecution.executionGeneration &&
                terminalReceipt.lifecycleResumeAttempt === lifecycleExecution.lifecycleResumeAttempt &&
                RESUMED_CHILD_TERMINAL_STATUSES.has(terminalReceipt.result.status);
              if (!hasAuthoritativeTerminalResult) {
                throw new NonRetriableError(
                  `Nested workflow ${step.id}/${runId} failed without authoritative terminal resume evidence`,
                  { cause: invokeError },
                );
              }
            } else if (admission.status === 'admitted') {
              try {
                const rollback = await workflowsStore.rollbackWorkflowResume({
                  workflowName: step.id,
                  runId,
                  resourceId,
                  resumeOperationHash,
                  ...lifecycleExecution,
                });
                if (rollback.status !== 'rolled_back' && rollback.status !== 'already_rolled_back') {
                  console.error(`Failed to roll back nested workflow resume admission: ${rollback.status}`);
                }
              } catch (rollbackError) {
                console.error('Failed to roll back nested workflow resume admission:', rollbackError);
              }
            }
            throw invokeError;
          }
          result = invokeResp.result;
          runId = invokeResp.runId;
          executionContext.state = invokeResp.result.state;
        }
      } else if (isTimeTravel) {
        const workflowsStoreForTimeTravel = await this.mastra?.getStorage()?.getStore('workflows');
        const snapshot: any = (await workflowsStoreForTimeTravel?.loadWorkflowSnapshot({
          workflowName: step.id,
          runId: timeTravelSourceRunId ?? derivedNestedRunId,
        })) ?? { context: {} };
        const timeTravelParams = createTimeTravelExecutionParams({
          steps: timeTravel.steps.slice(1),
          inputData: timeTravel.inputData,
          resumeData: timeTravel.resumeData,
          context: (timeTravel.nestedStepResults?.[step.id] ?? {}) as any,
          nestedStepsContext: (timeTravel.nestedStepResults ?? {}) as any,
          snapshot,
          graph: step.buildExecutionGraph(),
        });
        const invokeResp = (await this.inngestStep.invoke(`workflow.${executionContext.workflowId}.step.${step.id}`, {
          function: step.getFunction(),
          data: {
            timeTravel: timeTravelParams,
            initialState: executionContext.state ?? {},
            requestContext: forwardedRequestContext,
            parentStream,
            runId: derivedNestedRunId,
            outputOptions: { includeState: true, includeResumeLabels: true },
            nestedWorkflowOutputMode: NESTED_WORKFLOW_OUTPUT_MODE.COMPACT,
            perStep,
            tracingOptions: nestedTracingContext,
            parentSampled: executionContext.tracingIds?.sampled,
            actor,
          },
        })) as any;
        result = invokeResp.result;
        runId = invokeResp.runId;
        executionContext.state = invokeResp.result.state;
      } else {
        // Name the child run on its trigger event. `cancelOn` matches a cancel
        // event against `data.runId` on the trigger, so a nested run invoked
        // without one cannot be cancelled by id — and it would take the
        // unnamed-run branch, warning about advice the caller cannot act on.
        // Derived (not random) so every replay pass addresses the same child
        // snapshot — see `derivedNestedRunId` above.
        const nestedRunId = derivedNestedRunId;
        const invokeResp = (await this.inngestStep.invoke(`workflow.${executionContext.workflowId}.step.${step.id}`, {
          function: step.getFunction(),
          data: {
            inputData,
            initialState: executionContext.state ?? {},
            requestContext: forwardedRequestContext,
            parentStream,
            runId: nestedRunId,
            outputOptions: { includeState: true, includeResumeLabels: true },
            nestedWorkflowOutputMode: NESTED_WORKFLOW_OUTPUT_MODE.COMPACT,
            perStep,
            tracingOptions: nestedTracingContext,
            parentSampled: executionContext.tracingIds?.sampled,
            actor,
          },
        })) as any;
        result = invokeResp.result;
        runId = invokeResp.runId;
        executionContext.state = invokeResp.result.state;
      }
    } catch (e) {
      // Nested workflow threw an error (likely from finalization step).
      // Compact nested failures carry the workflow result and runId in the cause.
      const errorCause = e && typeof e === 'object' && 'cause' in e ? e.cause : undefined;

      // Try to extract runId from error cause or generate new one
      if (errorCause && typeof errorCause === 'object' && 'status' in errorCause && errorCause.status === 'failed') {
        nestedErrorOrigin = coreObservability.getSpanErrorOrigin?.(errorCause);
        const {
          __mastraSpanErrorOrigin: _transportOrigin,
          __mastraSegmentEnded: segmentEnded,
          ...publicResult
        } = errorCause as Record<string, unknown>;
        this.segmentEnded ||= !!segmentEnded;
        result = publicResult as WorkflowResult<any, any, any, any>;
        runId =
          'runId' in errorCause && typeof errorCause.runId === 'string'
            ? errorCause.runId
            : globalThis.crypto.randomUUID();
      } else {
        // Log before flattening: Error objects don't survive snapshot
        // serialization (JSON.stringify(new Error('x')) is `{}`), so without
        // this the real cause never surfaces past "Workflow failed".
        this.logger?.error(
          `Nested workflow step ${step.id} failed: ` + (e instanceof Error ? (e.stack ?? e.message) : String(e)),
        );
        // Fallback: if we can't get the result from error, construct a basic failed result.
        // The error is returned from the memoized step.run() below, so it must serialize
        // with its message (a raw StepError would keep only `stepId` and `name`).
        runId = runId! || globalThis.crypto.randomUUID();
        // Upstream types this as a compact NestedWorkflowResult; the fork keeps the
        // full WorkflowResult here, whose failed `error` is a plain Error.
        const error: Error = getErrorFromUnknown(e, {
          serializeStack: true,
          fallbackMessage: 'Nested workflow failed',
        });
        result = {
          status: 'failed',
          error,
        } as WorkflowResult<any, any, any, any>;
      }
    }

    const res = await this.inngestStep.run(
      `workflow.${executionContext.workflowId}.step.${step.id}.nestedwf-results`,
      async () => {
        if (result.status === 'failed') {
          await pubsub.publish(`workflow.events.v2.${executionContext.runId}`, {
            type: 'watch',
            runId: executionContext.runId,
            data: {
              type: 'workflow-step-result',
              payload: {
                id: step.id,
                status: 'failed',
                error: result?.error,
                payload: prevOutput,
              },
            },
          });

          return {
            executionContext,
            errorOrigin: nestedErrorOrigin,
            result: { status: 'failed', error: result?.error, endedAt: Date.now() },
          };
        } else if (result.status === 'suspended') {
          const suspendedSteps = Object.entries(result.steps).filter(([_stepName, stepResult]) => {
            const stepRes: StepResult<any, any, any, any> = stepResult as StepResult<any, any, any, any>;
            return stepRes?.status === 'suspended';
          });

          // A labelled resume whose tool call finished while another stays parked suspends the run
          // without any tool publishing a suspension, so the resumed stream would never end (#27925).
          // Published here, before the parent persists the suspension and the next resume can claim it.
          const agentInput: { __workflowKind?: string; runId?: string } | undefined = stepResults.input as any;
          const resumedCallFinished = isResume && !!resume?.label && !(result as any).resumeLabels?.[resume.label];
          const parked = (suspendedSteps[0]?.[1] as any)?.suspendPayload;
          // An approval requested during execution (e.g. by a sub-agent) nests the call here.
          const approval = parked?.requireToolApproval;
          const parkedToolCallId = parked?.toolCallId ?? approval?.toolCallId;
          // A call that first parked in this segment (approval tools run one at a time) published its
          // own suspension. The parent still holds the labels it parked on until it persists this one.
          let parkedBefore = false;
          if (resumedCallFinished && agentInput?.__workflowKind === 'durable-agent' && parkedToolCallId) {
            const store = await this.mastra?.getStorage()?.getStore('workflows');
            const parent = await store?.loadWorkflowSnapshot({
              workflowName: executionContext.workflowId,
              runId: executionContext.runId,
            });
            parkedBefore = !!parent?.resumeLabels?.[parkedToolCallId];
          }
          if (parkedBefore && agentInput?.runId) {
            // A tool's own suspension keeps no args; its call input is in the foreach output.
            const meta = parked?.__workflow_meta;
            await emitSuspendedEvent(pubsub, agentInput.runId, {
              toolCallId: parkedToolCallId,
              toolName: approval?.toolName ?? parked?.toolName,
              args: approval?.args ?? parked?.args ?? meta?.foreachOutput?.[meta.foreachIndex]?.payload?.args,
              suspendPayload: parked?.toolCallSuspended,
              type: parked?.type === 'approval' ? 'approval' : 'suspension',
            });
          }

          for (const [stepName, stepResult] of suspendedSteps) {
            const suspendPath: string[] = [stepName, ...(stepResult?.suspendPayload?.__workflow_meta?.path ?? [])];
            executionContext.suspendedPaths[step.id] = executionContext.executionPath;

            // Re-register the nested run's resume labels on the parent so the outer snapshot is
            // self-describing about every parked leaf (e.g. `resumeLabels[toolCallId]`). Without
            // this a caller can only target the outer step, and concurrent suspensions inside the
            // nested workflow become impossible to disambiguate. Mirrors `Workflow.execute()` in
            // packages/core/src/workflows/workflow.ts.
            for (const label of Object.keys((result as any)?.resumeLabels ?? {})) {
              executionContext.resumeLabels[label] = { stepId: step.id };
            }

            // Keep the nested workflow metadata (foreachIndex, foreachOutput, resumeLabels) when
            // propagating a suspension to the parent — only runId and path change as we move up.
            // Per-iteration `__streamState` blobs are stripped from the propagated copies: they can
            // be large and resume reads them from the nested run's own snapshot, so the parent only
            // needs the identifying fields.
            const nestedMeta = (stepResult as any)?.suspendPayload?.__workflow_meta ?? {};
            const propagatedForeachOutput = Array.isArray(nestedMeta.foreachOutput)
              ? nestedMeta.foreachOutput.map((entry: any) => {
                  if (entry?.status !== 'suspended' || !entry.suspendPayload) return entry;
                  const { __streamState: _streamState, ...suspendPayload } = entry.suspendPayload;
                  return { ...entry, suspendPayload };
                })
              : undefined;

            await pubsub.publish(`workflow.events.v2.${executionContext.runId}`, {
              type: 'watch',
              runId: executionContext.runId,
              data: {
                type: 'workflow-step-suspended',
                payload: {
                  id: step.id,
                  status: 'suspended',
                },
              },
            });

            return {
              executionContext,
              result: {
                status: 'suspended',
                suspendedAt: Date.now(),
                payload: stepResult.payload,
                suspendPayload: {
                  ...(stepResult as any)?.suspendPayload,
                  __workflow_meta: {
                    ...nestedMeta,
                    ...(propagatedForeachOutput ? { foreachOutput: propagatedForeachOutput } : {}),
                    runId: runId,
                    path: suspendPath,
                  },
                },
              },
            };
          }

          return {
            executionContext,
            result: {
              status: 'suspended',
              suspendedAt: Date.now(),
              payload: {},
            },
          };
        } else if (result.status === 'tripwire') {
          await pubsub.publish(`workflow.events.v2.${executionContext.runId}`, {
            type: 'watch',
            runId: executionContext.runId,
            data: {
              type: 'workflow-step-result',
              payload: {
                id: step.id,
                status: 'tripwire',
                error: result?.tripwire?.reason,
                payload: prevOutput,
              },
            },
          });

          return {
            executionContext,
            result: {
              status: 'tripwire',
              tripwire: result?.tripwire,
              endedAt: Date.now(),
            },
          };
        } else if (perStep || result.status === 'paused') {
          await pubsub.publish(`workflow.events.v2.${executionContext.runId}`, {
            type: 'watch',
            runId: executionContext.runId,
            data: {
              type: 'workflow-step-result',
              payload: {
                id: step.id,
                status: 'paused',
              },
            },
          });

          await pubsub.publish(`workflow.events.v2.${executionContext.runId}`, {
            type: 'watch',
            runId: executionContext.runId,
            data: {
              type: 'workflow-step-finish',
              payload: {
                id: step.id,
                metadata: {},
              },
            },
          });
          return { executionContext, result: { status: 'paused' } };
        }

        await pubsub.publish(`workflow.events.v2.${executionContext.runId}`, {
          type: 'watch',
          runId: executionContext.runId,
          data: {
            type: 'workflow-step-result',
            payload: {
              id: step.id,
              status: 'success',
              output: result?.result,
            },
          },
        });

        await pubsub.publish(`workflow.events.v2.${executionContext.runId}`, {
          type: 'watch',
          runId: executionContext.runId,
          data: {
            type: 'workflow-step-finish',
            payload: {
              id: step.id,
              metadata: {},
            },
          },
        });

        return { executionContext, result: { status: 'success', output: result?.result, endedAt: Date.now() } };
      },
    );

    Object.assign(executionContext, res.executionContext);
    if (res.result.status === 'failed' && 'error' in res.result) {
      const failure = getErrorFromUnknown(res.result.error);
      if ('errorOrigin' in res && res.errorOrigin) coreObservability.setSpanErrorOrigin?.(failure, res.errorOrigin);
      res.result.error = failure;
    }
    return {
      ...res.result,
      metadata: {
        ...((res.result as StepResult<any, any, any, any>).metadata ?? {}),
        ...parentStepMetadata,
        nestedRunId: runId,
      },
      startedAt,
      payload: inputData,
      resumedAt: resume?.steps[0] === step.id ? startedAt : undefined,
      resumePayload: resume?.steps[0] === step.id ? resume?.resumePayload : undefined,
    } as StepResult<any, any, any, any>;
  }
}
