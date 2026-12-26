import { randomUUID } from 'node:crypto';
import { ReadableStream, TransformStream } from 'node:stream/web';
import type { CoreMessage } from '@internal/ai-sdk-v4';
import { z } from 'zod/v4';
import type { MastraPrimitives } from '../action';
import type { Agent } from '../agent/agent';
import { MessageList, messagesAreEqual } from '../agent/message-list';
import type { MastraDBMessage, MessageInput } from '../agent/message-list';
import { isAgentCompatible } from '../agent/subagent';
import type { SubAgent } from '../agent/subagent';
import { TripWire } from '../agent/trip-wire';
import { MastraFGAPermissions, getWorkflowFGAResourceId, requireFGA } from '../auth/ee';
import type { ActorSignal } from '../auth/ee';
import { MastraBase } from '../base';
import type { ClassifierQuestions } from '../classifier';
import { Classifier } from '../classifier';
import { RequestContext } from '../di';
import { ErrorCategory, ErrorDomain, MastraError, MastraNonRetryableError, getErrorFromUnknown } from '../error';
import type { MastraScorers } from '../evals';
import { EventEmitterPubSub } from '../events/event-emitter';
import { PubSub } from '../events/pubsub';
import type { Event, EventCallback, PublishEvent, SubscribeOptions } from '../events/types';
import type { IMastraLogger } from '../logger';
import { RegisteredLogger } from '../logger';
import { mergeStructuredOutputSourceDecision } from '../loop/shared/compose-step-input';
import { latestProcessedModelOutput } from '../loop/shared/steps/tool-result-commit-core';
import type { Mastra } from '../mastra';
import { DEFAULT_RESTART_CONCURRENCY, runWithConcurrency } from '../mastra/run-with-concurrency';
import type { ObservabilityContext, Span, TracingOptions, TracingPolicy } from '../observability';
import {
  EntityType,
  SpanType,
  createObservabilityContext,
  getOrCreateSpan,
  getRootExportSpan,
  resolveObservabilityContext,
} from '../observability';
import { initContextStorage } from '../observability/context-storage';
import { executionFailureTermination } from '../observability/execution-outcome';
import { executeWithContext } from '../observability/utils';
import type {
  OutputResult,
  Processor,
  ProcessorStepExecutor,
  ProcessorStreamWriter,
  ProcessorStreamWriterOptions,
} from '../processors';
import {
  OUTPUT_STREAM_HOOK_DURATION_KEY_PREFIX,
  ProcessorRunner,
  ProcessorState,
  endOutputStreamSpanAtStepEnd,
  endOutputStreamSpanOutsideStep,
  findOwnModelStepSpan,
} from '../processors/runner';
import type { ProcessorLateSignalSink } from '../processors/send-signal';
import { createProcessorSendSignal, PROCESSOR_LATE_SIGNAL_SINK } from '../processors/send-signal';
import {
  resolveProcessorSpanAttributes,
  resolveProcessorSpanName,
  resolveProcessorSpanType,
  toProcessorSpanPhase,
} from '../processors/span-declaration';
import {
  summarizeActiveToolsForSpan,
  summarizeProcessorModelForSpan,
  summarizeProcessorResultForSpan,
  summarizeProcessorToolsForSpan,
  summarizeToolChoiceForSpan,
} from '../processors/span-payload';
import { ProcessorStepOutputSchema, ProcessorStepInputSchema } from '../processors/step-schema';
import type { ProcessorStepInput, ProcessorStepOutput } from '../processors/step-schema';
import { REPROCESS_PART_KEY } from '../processors/stream-reprocess';
import { withoutLiveRequestKeys } from '../request-context';
import { getRequestContextInputValues } from '../request-context/input-source';
import {
  standardSchemaToJSONSchema,
  toStandardSchema,
  jsonSchemaValidatorLoading,
  jsonSchemaValidatorReady,
} from '../schema';
import type { InferPublicSchema, InferStandardSchemaOutput, PublicSchema, StandardSchemaWithJSON } from '../schema';
import type { StorageListWorkflowRunsInput } from '../storage';
import type { WorkflowsStorage } from '../storage/domains/workflows/base';
import type { WorkflowRunHeader } from '../storage/domains/workflows/journal';
import { coverNestedRun } from '../storage/run-fencing';
import type { RunOwnershipRecord } from '../storage/run-fencing';
import { WorkflowStaleSnapshotPersistError } from '../storage/workflow-snapshot-handoff';
import { carryToolTerminalSource } from '../stream/base/tool-terminal-source';
import { WorkflowRunOutput } from '../stream/RunOutput';
import type { ChunkType, LanguageModelUsage, ProviderMetadata } from '../stream/types';
import { ChunkFrom } from '../stream/types';
import type { Tool } from '../tools/tool';
import { isMastraTool } from '../tools/toolchecks';
import type { ToolExecutionContext } from '../tools/types';
import type { DynamicArgument } from '../types';
import { resolveDynamicArgument } from '../utils/dynamic-argument';
import {
  WORKFLOW_CANCEL_REQUEST_EXECUTING_STATUSES,
  WorkflowCancelRequestedError,
  commitWorkflowLineageCancellation,
  isTerminalWorkflowRunStatus,
  markDurableCancelCommitted,
  workflowCancelRequestFor,
} from './cancel-request';
import type { WorkflowCancelRequestInput, WorkflowCancelRequestOutcome } from './cancel-request';
import {
  HAND_BACK_STATE_SYMBOL,
  PARENT_STATE_SYMBOL,
  PROCESSOR_EXECUTION_SYMBOL,
  PUBSUB_SYMBOL,
  RECORDED_SUSPENSION_SYMBOL,
  TRANSIENT_EXECUTION_SYMBOL,
  WORKFLOW_CANCELLED_SYMBOL,
} from './constants';
import type { RecordedSuspension } from './constants';
import { DefaultExecutionEngine } from './default';
import { getAdmittedJsonSchema } from './dynamic/admitted-schema-source';
import type { ClassifierStepOutput } from './entry-executors';
import { getPersistedRequestContext } from './evented/helpers';
import type { ExecutionEngine, ExecutionEngineOptions, ExecutionGraph } from './execution-engine';
import {
  workflowRunNotSuspendedError,
  workflowRunStillRunningError,
  workflowSnapshotNotFoundError,
} from './lifecycle-errors';
import type { WorkflowClaimErrorId } from './lifecycle-errors';
import {
  createWorkflowExecutionGeneration,
  getWorkflowLifecycleTopic,
  publishWorkflowLifecycleEvent,
  requireWorkflowExecutionGeneration,
  SUPPRESS_WORKFLOW_LIFECYCLE_EVENTS,
  workflowLifecycleEventsAreSuppressed,
} from './lifecycle-events';
import type {
  WorkflowExecutionGeneration,
  WorkflowLifecycleExecutionIdentity,
  WorkflowStepLifecycleStateMap,
} from './lifecycle-events';
import { validateTemplate } from './mapping-template';
import {
  cancelNestedRun,
  createNestedRunParentStatusLookup,
  isNestedResultStatus,
  nestedRunParentOf,
  nestedRunRecoveryAction,
  nestedRunStatusOf,
} from './nested-run-recovery';
import { copyState, toJsonState } from './nested-state';
import { derivePredicateLabel, evaluatePredicate } from './predicate';
import type { Predicate } from './predicate';
import { claimWorkflowRestart, workflowRestartNotClaimedError } from './restart-claim';
import {
  claimWorkflowResume,
  createWorkflowResumeIntent,
  getRestartableWorkflowResumeIntent,
  resumeAnswerIsPersistable,
} from './resume-claim';
import { loadedStepResults, loadStepResults, residentStepResults, stubSuccessfulStepResults } from './run-journal';
import type { ParentStateLink, StateBase } from './run-journal';
import {
  claimWorkflowRunOwnership,
  coverNestedWorkflowRun,
  isOwnRunFenceConflict,
  normalizeLeaseTtlMs,
  runFenceConflictOf,
  UNCLAIMED_WORKFLOW_RUN,
  WORKFLOW_RUN_LEASE_TTL_MS,
} from './run-ownership';
import type { WorkflowRunOwnership } from './run-ownership';
import { createRunStorage } from './run-storage';
import type { RunStorage } from './run-storage';
import { validateScheduleTiming } from './scheduler/cron';
import type { WorkflowScheduleConfig } from './scheduler/types';
import type {
  ConditionFunction,
  ExecuteFunction,
  ExecuteFunctionParams,
  InnerOutput,
  LoopConditionFunction,
  Step,
  SuspendOptions,
} from './step';
import { createMappingStep, createStepFromAgent, createStepFromClassifier, createStepFromTool } from './step-factories';
import type { AgentStepOptions, ClassifierStepOptions } from './step-factories';
import { collectPredicateStepRefs, predicateReadsState, resolveStepOutputs } from './step-refs';
import type {
  DefaultEngineType,
  DynamicMapping,
  ExtractSchemaFromStep,
  ExtractSchemaType,
  MappingConfig,
  PathsToStringProps,
  SerializedSingleStepEntry,
  SerializedStep,
  SerializedStepFlowEntry,
  SingleStepEntry,
  StepFlowEntry,
  StepResult,
  StepsRecord,
  StepWithComponent,
  StreamEvent,
  SubsetOf,
  TimeTravelContext,
  WorkflowCancelRequestV1,
  WorkflowConfig,
  WorkflowEngineType,
  WorkflowOptions,
  WorkflowStateTracingContext,
  WorkflowResult,
  WorkflowStepResults,
  WorkflowType,
  WorkflowRunState,
  WorkflowResumeIntentV1,
  NestedWorkflowParent,
  WorkflowRunStatus,
  WorkflowState,
  WorkflowStateField,
  WorkflowRunOutputChunk,
  WorkflowStreamEvent,
  ToolStep,
  StepParams,
  OutputWriter,
  StepMetadata,
  WorkflowRunStartOptions,
  WorkflowLifecycleEventCallback,
  WorkflowLifecycleWatchOptions,
  ForeachOptions,
  StepFlowEntryOptions,
  InferWorkflowRequestContext,
} from './types';
import {
  cleanStepResult,
  createRestartExecutionParams,
  createTimeTravelExecutionParams,
  getSingleStepEntryId,
  hydrateSerializedStepErrors,
} from './utils';
import { watchWorkflowLifecycleEvents } from './workflow-lifecycle';

class TransientProcessorPubSub extends PubSub {
  readonly [SUPPRESS_WORKFLOW_LIFECYCLE_EVENTS] = true as const;

  publish(_topic: string, _event: PublishEvent): Promise<void> {
    return Promise.resolve();
  }

  subscribe(_topic: string, _cb: EventCallback, _options?: SubscribeOptions): Promise<void> {
    return Promise.resolve();
  }

  unsubscribe(_topic: string, _cb: EventCallback): Promise<void> {
    return Promise.resolve();
  }

  flush(): Promise<void> {
    return Promise.resolve();
  }
}

const transientProcessorPubSub = new TransientProcessorPubSub();

// Re-exported so the public `@mastra/core/workflows` surface (and existing
// `./workflow` imports) are unchanged; the factories live in `step-factories.ts`
// so the execution engines can use them without importing this module.
export { createMappingStep, createStepFromAgent, createStepFromClassifier, createStepFromTool } from './step-factories';
export type { AgentStepOptions, ClassifierStepOptions } from './step-factories';
export type { ClassifierStepOutput } from './entry-executors';

/**
 * Extract the JSON-safe subset of an agent-step options bag for the in-process
 * `serializedStepFlow` (which feeds `WorkflowInfo.stepGraph` for dashboards
 * and client-side rendering). Kept intentionally best-effort: this path is
 * write-only and can't throw — the strict throwing round-trip serialization
 * lives in `toStorableGraph` / `serializeSingleEntry`.
 */
function serializeAgentStepFields(options: any): {
  outputSchema?: Record<string, any>;
  options?: { retries?: number; metadata?: StepMetadata };
} {
  const out: { outputSchema?: Record<string, any>; options?: { retries?: number; metadata?: StepMetadata } } = {};
  const raw = options?.structuredOutput?.schema;
  if (raw !== undefined && raw !== null) {
    const admitted = getAdmittedJsonSchema(raw);
    if (admitted !== undefined) {
      out.outputSchema = admitted;
    } else {
      try {
        out.outputSchema = standardSchemaToJSONSchema(toStandardSchema(raw)) as Record<string, any>;
      } catch {
        // best-effort; toStorableGraph will surface the real error at persist time
      }
    }
  }
  const opts: { retries?: number; metadata?: StepMetadata } = {};
  if (typeof options?.retries === 'number') opts.retries = options.retries;
  if (options?.metadata && typeof options.metadata === 'object') opts.metadata = options.metadata;
  if (Object.keys(opts).length > 0) out.options = opts;
  return out;
}

/**
 * Type guard for the opt-in declarative-predicate arg accepted by
 * `.branch()`, `.dowhile()`, and `.dountil()`.
 */
function isDeclarativePredicateArg(value: unknown): value is { predicate: Predicate } {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as { predicate?: unknown }).predicate === 'object' &&
    (value as { predicate?: unknown }).predicate !== null
  );
}

/**
 * Wrap a declarative `Predicate` as a runtime condition callback so the
 * existing execution engine (which only knows how to call `condition(params)`)
 * can execute stored / declarative predicates unchanged.
 *
 * Exported for the rehydration path (workflows/dynamic), which rebuilds
 * conditional/loop entries from stored predicates.
 */
export function predicateToCondition(predicate: Predicate): (params: any) => Promise<boolean> {
  const stepRefs = collectPredicateStepRefs(predicate);
  const readsState = predicateReadsState(predicate);
  return async (params: any) => {
    // Resolve every referenced step up front. Passing the sync getStepResult
    // instead would let the predicate's fail-quiet lookup swallow its throw on
    // runs that can't serve it, and silently take the wrong branch.
    const stepResults =
      typeof params?.getStepResultAsync === 'function'
        ? Object.fromEntries(await resolveStepOutputs(stepRefs, id => params.getStepResultAsync(id)))
        : {};
    return evaluatePredicate(predicate, {
      initData: params?.getInitData ? params.getInitData() : undefined,
      inputData: params?.inputData,
      // Storage v2 runs serve the state through getState only.
      state: readsState
        ? typeof params?.getState === 'function'
          ? await params.getState()
          : params?.state
        : undefined,
      stepResults,
    });
  };
}

function serializeToolStepFields(options: any): { options?: { retries?: number; metadata?: StepMetadata } } {
  const opts: { retries?: number; metadata?: StepMetadata } = {};
  if (typeof options?.retries === 'number') opts.retries = options.retries;
  if (options?.metadata && typeof options.metadata === 'object') opts.metadata = options.metadata;
  return Object.keys(opts).length > 0 ? { options: opts } : {};
}

type SerializedClassifierStepFields = {
  options?: {
    retries?: number;
    metadata?: StepMetadata;
    maxRetries?: number;
    providerOptions?: Record<string, Record<string, unknown>>;
  };
};

function serializeClassifierStepFields(
  options: ClassifierStepOptions<any> | undefined,
): SerializedClassifierStepFields {
  const out: SerializedClassifierStepFields = {};
  const opts: NonNullable<SerializedClassifierStepFields['options']> = {};
  if (typeof options?.retries === 'number') opts.retries = options.retries;
  if (options?.metadata && typeof options.metadata === 'object') opts.metadata = options.metadata;
  if (typeof options?.maxRetries === 'number') opts.maxRetries = options.maxRetries;
  if (options?.providerOptions && typeof options.providerOptions === 'object') {
    opts.providerOptions = options.providerOptions;
  }
  if (Object.keys(opts).length > 0) out.options = opts;

  return out;
}

export function mapVariable<TStep extends Step<string, any, any, any, any, any>>({
  step,
  path,
}: {
  step: TStep;
  path: PathsToStringProps<ExtractSchemaType<ExtractSchemaFromStep<TStep, 'outputSchema'>>> | '.';
}): {
  step: TStep;
  path: PathsToStringProps<ExtractSchemaType<ExtractSchemaFromStep<TStep, 'outputSchema'>>> | '.';
};
export function mapVariable<TWorkflow extends AnyWorkflow>({
  initData: TWorkflow,
  path,
}: {
  initData: TWorkflow;
  path: PathsToStringProps<ExtractSchemaType<ExtractSchemaFromStep<TWorkflow, 'inputSchema'>>> | '.';
}): {
  initData: TWorkflow;
  path: PathsToStringProps<ExtractSchemaType<ExtractSchemaFromStep<TWorkflow, 'inputSchema'>>> | '.';
};
export function mapVariable(config: any): any {
  return config;
}

// ============================================
// Type Guards
// ============================================

function isToolStep(input: unknown): input is ToolStep<any, any, any, any, any> {
  // `isMastraTool` also recognizes tools by their shared marker symbol, which
  // survives module duplication (Vite SSR) and spread copies — e.g. tools
  // renamed by `resolveStoredToolProviders` — where `instanceof` fails.
  return isMastraTool(input);
}

/**
 * Check if something is an Agent or Tool without importing the Agent class
 * (which would create an ESM init-time cycle with agent.ts).
 * Uses the `component` discriminator from MastraBase instead of instanceof.
 */
function isAgentOrTool(input: unknown): boolean {
  if (isMastraTool(input)) return true;
  const base = input as MastraBase;
  if (base && base.component === RegisteredLogger.AGENT) return true;
  return false;
}

function isStepParams(input: unknown): input is StepParams<any, any, any, any, any, any> {
  return input !== null && typeof input === 'object' && 'id' in input && 'execute' in input && !isAgentOrTool(input);
}

function areProcessorMessageArraysEqual(before: unknown[] | undefined, after: unknown[] | undefined): boolean {
  if (before === after) {
    return true;
  }

  if (!before || !after) {
    return before === after;
  }

  return (
    before.length === after.length &&
    before.every((message, index) => messagesAreEqual(message as MessageInput, after[index] as MessageInput))
  );
}

function findStepInGraph(graph: SerializedStepFlowEntry[], stepId: string): SerializedStepFlowEntry | undefined {
  for (const entry of graph) {
    if (entry.type === 'loop') {
      const inner = entry.step;
      const innerId = inner.type === 'step' ? inner.step.id : inner.id;
      if (innerId === stepId) return entry;
    }
    if (entry.type === 'foreach') {
      const inner = entry.step;
      const innerId = inner.type === 'step' ? inner.step.id : inner.id;
      if (innerId === stepId) return entry;
    }
    if (entry.type === 'step' && entry.step?.id === stepId) return entry;
    if (entry.type === 'workflow' && entry.id === stepId) return entry;
    if ('id' in entry && typeof entry.id === 'string' && entry.id === stepId) return entry;
    if ((entry.type === 'conditional' || entry.type === 'parallel') && 'steps' in entry) {
      const found = findStepInGraph(entry.steps as SerializedStepFlowEntry[], stepId);
      if (found) return found;
    }
  }
  return undefined;
}

/** The id of the nested workflow that runs as step `stepId`, or undefined when the step is not a workflow. */
function getNestedWorkflowId(graph: SerializedStepFlowEntry[], stepId: string): string | undefined {
  const entry = findStepInGraph(graph, stepId) as any;
  if (entry?.type === 'workflow') return entry.workflowId;
  if (entry?.step?.type === 'workflow') return entry.step.workflowId;
  if (entry?.step?.component === 'WORKFLOW') return stepId;
  return undefined;
}

/** A stored run as the cancel cascade reads it: its header, and a read of the step results to look through. */
type RunForCancel = {
  header: WorkflowRunHeader;
  storageVersion: 1 | 2;
  loadSteps(): Promise<Record<string, unknown>>;
};

/**
 * A run as the cancel cascade reads it. A storage v2 run's header names its suspended steps, so only those
 * that run a nested workflow are read. A v1 run is one snapshot. Without `storageVersion`, a run with a
 * storage v2 header is a storage v2 run. `header` is a storage v2 header already read.
 */
async function loadRunForCancel(
  store: WorkflowsStorage,
  run: { workflowName: string; runId: string },
  storageVersion?: 1 | 2,
  header?: WorkflowRunHeader,
): Promise<RunForCancel | null> {
  if (storageVersion !== 1 && store.supportsRunJournal()) {
    const v2Header = header ?? (await store.loadWorkflowRunHeader(run))?.header;
    if (v2Header) {
      const stepIds = Object.keys(v2Header.suspendedPaths ?? {}).filter(stepId =>
        getNestedWorkflowId(v2Header.serializedStepGraph, stepId),
      );
      return {
        header: v2Header,
        storageVersion: 2,
        loadSteps: async () => (stepIds.length ? ((await store.loadWorkflowRunSteps({ ...run, stepIds })) ?? {}) : {}),
      };
    }
    if (storageVersion === 2) return null;
  }
  // Storage v1 keeps the run in one record, so the header read or written there is the whole snapshot.
  const snapshot =
    storageVersion === 1 && header
      ? (header as WorkflowRunState)
      : await store.loadWorkflowSnapshot({ ...run, storageVersion: 1 });
  return snapshot && { header: snapshot, storageVersion: 1, loadSteps: async () => snapshot.context };
}

/**
 * Cancels the suspended nested runs reachable from `run`. A suspended nested run has no live execution for
 * its parent's abort signal to reach, so only its persisted status changes. Descendants are canceled before their
 * parent, so a nested run left suspended by a failed write is found again when cancel() is retried.
 */
async function cancelSuspendedNestedRuns(store: WorkflowsStorage, run: RunForCancel): Promise<void> {
  for (const [stepId, result] of Object.entries(await run.loadSteps())) {
    if ((result as StepResult<any, any, any, any>)?.status !== 'suspended') {
      continue;
    }

    const workflowName = getNestedWorkflowId(run.header.serializedStepGraph, stepId);

    if (!workflowName) {
      continue;
    }

    const { suspendPayload, output } = result as any;
    const meta = suspendPayload?.__workflow_meta;
    // Foreach keeps one record per iteration: the default engine under foreachOutput, the evented engine as output.
    const iterations: any[] = meta?.foreachOutput ?? (Array.isArray(output) ? output : []);

    const runIds = [
      meta?.runId,
      ...iterations.map(iteration =>
        iteration?.status === 'suspended' ? iteration.suspendPayload?.__workflow_meta?.runId : undefined,
      ),
    ];

    for (const runId of new Set(runIds)) {
      if (typeof runId !== 'string') {
        continue;
      }

      const nested = await loadRunForCancel(store, { workflowName, runId });

      if (nested?.header.status !== 'suspended') {
        continue;
      }

      await cancelSuspendedNestedRuns(store, nested);
      const opts = { status: 'canceled', expectedStatus: 'suspended' } as const;
      await (nested.storageVersion === 2
        ? store.updateWorkflowRunHeader({ workflowName, runId, opts })
        : store.updateWorkflowState({ workflowName, runId, storageVersion: 1, opts }));
    }
  }
}

// ============================================
// Overloads (Public API - clean types for consumers)
// ============================================

/**
 * Creates a step from explicit params (IMPORTANT: FIRST overload for best error messages when using .then in workflows)
 * @param params Configuration parameters for the step
 * @param params.id Unique identifier for the step
 * @param params.description Optional description of what the step does
 * @param params.inputSchema Zod schema defining the input structure
 * @param params.outputSchema Zod schema defining the output structure
 * @param params.execute Function that performs the step's operations
 * @returns A Step object that can be added to the workflow
 *
 * @example
 * ```typescript
 * import { createStep } from '@mastra/core/workflows';
 * import { z } from 'zod';
 *
 * const greet = createStep({
 *   id: 'greet',
 *   inputSchema: z.string(),
 *   outputSchema: z.string(),
 *   execute: async ({ inputData }) => `Hello, ${inputData}!`,
 * });
 * ```
 *
 * @see For documentation bundled with your installed package, locate
 * `@mastra/core/package.json` with your project's resolver or package-manager
 * tooling, then read `dist/docs/SKILL.md` from that package root and follow its
 * reference links. Use package-manager tools for virtual or archived packages.
 *
 * @see [Workflow documentation](https://mastra.ai/docs/workflows/overview)
 * if packaged docs are unavailable.
 */
export function createStep<
  TStepId extends string,
  TStateSchema extends PublicSchema | undefined,
  TInputSchema extends PublicSchema,
  TOutputSchema extends PublicSchema,
  TResumeSchema extends PublicSchema | undefined = undefined,
  TSuspendSchema extends PublicSchema | undefined = undefined,
  TRequestContextSchema extends PublicSchema | undefined = undefined,
>(
  params: StepParams<
    TStepId,
    TStateSchema,
    TInputSchema,
    TOutputSchema,
    TResumeSchema,
    TSuspendSchema,
    TRequestContextSchema
  >,
): Step<
  TStepId,
  TStateSchema extends PublicSchema ? InferPublicSchema<TStateSchema> : unknown,
  InferPublicSchema<TInputSchema>,
  InferPublicSchema<TOutputSchema>,
  TResumeSchema extends PublicSchema ? InferPublicSchema<TResumeSchema> : unknown,
  TSuspendSchema extends PublicSchema ? InferPublicSchema<TSuspendSchema> : unknown,
  DefaultEngineType,
  InferWorkflowRequestContext<TRequestContextSchema>
>;

/**
 * Creates a step from an agent (defaults to { text: string } output)
 */
export function createStep<TStepId extends string>(
  agent: SubAgent<TStepId, any> | Agent<TStepId, any>,
  agentOptions?: Omit<AgentStepOptions<{ text: string }>, 'structuredOutput'> & {
    structuredOutput?: never;
    retries?: number;
    scorers?: DynamicArgument<MastraScorers>;
  },
): Step<TStepId, unknown, { prompt: string }, { text: string }, unknown, unknown, DefaultEngineType>;

/**
 * Creates a step from an agent with structured output
 */
export function createStep<TStepId extends string, TStepOutput>(
  agent: SubAgent<TStepId, any> | Agent<TStepId, any>,
  agentOptions: Omit<AgentStepOptions<TStepOutput>, 'structuredOutput'> & {
    structuredOutput: { schema: PublicSchema<TStepOutput> };
    retries?: number;
    scorers?: DynamicArgument<MastraScorers>;
    metadata?: StepMetadata;
  },
): Step<TStepId, unknown, { prompt: string }, TStepOutput, unknown, unknown, DefaultEngineType>;

/**
 * Creates a step from a tool
 */
export function createStep<
  TSchemaIn,
  TSchemaOut,
  TSuspend,
  TResume,
  TContext extends ToolExecutionContext<TSuspend, TResume, any>,
  TId extends string,
  TRequestContext extends Record<string, any> | unknown = unknown,
>(
  tool: Tool<TSchemaIn, TSchemaOut, TSuspend, TResume, TContext, TId, TRequestContext>,
  toolOptions?: {
    retries?: number;
    scorers?: DynamicArgument<MastraScorers>;
    metadata?: StepMetadata;
    actor?: ActorSignal;
  },
): Step<TId, unknown, TSchemaIn, TSchemaOut, TSuspend, TResume, DefaultEngineType, TRequestContext>;

/** Creates a workflow step from a configured Classifier. */
export function createStep<const QUESTIONS extends ClassifierQuestions, TStepInput = unknown>(
  classifier: Classifier<QUESTIONS>,
  options?: ClassifierStepOptions<TStepInput>,
): Step<string, unknown, TStepInput, ClassifierStepOutput<QUESTIONS>, unknown, unknown, DefaultEngineType>;

/**
 * Creates a step from a Processor - wraps a Processor as a workflow step
 * Note: We require at least one processor method to distinguish from StepParams
 */
export function createStep<
  TProcessorId extends string,
  // Inferred from the previous step when chained, so a processor step accepts another processor step's output.
  TInput extends
    | InferPublicSchema<typeof ProcessorStepInputSchema>
    | InferPublicSchema<typeof ProcessorStepOutputSchema> = InferPublicSchema<typeof ProcessorStepInputSchema>,
>(
  processor:
    | (Processor<TProcessorId> & { processInput: Function })
    | (Processor<TProcessorId> & { processInputStream: Function })
    | (Processor<TProcessorId> & { processInputStep: Function })
    | (Processor<TProcessorId> & { processOutputStream: Function })
    | (Processor<TProcessorId> & { processOutputResult: Function })
    | (Processor<TProcessorId> & { processOutputStep: Function })
    | (Processor<TProcessorId> & { processToolResult: Function })
    | (Processor<TProcessorId> & { computeStateSignal: Function }),
): Step<
  `processor:${TProcessorId}`,
  unknown,
  TInput,
  InferPublicSchema<typeof ProcessorStepOutputSchema>,
  unknown,
  unknown,
  DefaultEngineType
>;

/**
 * IMPORTANT: Fallback overload - provides better error messages when StepParams doesn't match
 * This should be LAST and will show clearer errors about what's wrong
 * This is a copy of first one, KEEP THIS IN SYNC!
 */
export function createStep<
  TStepId extends string,
  TStateSchema extends PublicSchema | undefined,
  TInputSchema extends PublicSchema,
  TOutputSchema extends PublicSchema,
  TResumeSchema extends PublicSchema | undefined = undefined,
  TSuspendSchema extends PublicSchema | undefined = undefined,
  TRequestContextSchema extends PublicSchema | undefined = undefined,
>(
  params: StepParams<
    TStepId,
    TStateSchema,
    TInputSchema,
    TOutputSchema,
    TResumeSchema,
    TSuspendSchema,
    TRequestContextSchema
  >,
): Step<
  TStepId,
  TStateSchema extends PublicSchema ? InferPublicSchema<TStateSchema> : unknown,
  InferPublicSchema<TInputSchema>,
  InferPublicSchema<TOutputSchema>,
  TResumeSchema extends PublicSchema ? InferPublicSchema<TResumeSchema> : unknown,
  TSuspendSchema extends PublicSchema ? InferPublicSchema<TSuspendSchema> : unknown,
  DefaultEngineType,
  InferWorkflowRequestContext<TRequestContextSchema>
>;

// ============================================
// Implementation (uses type guards for clean logic)
// ============================================

export function createStep(params: any, agentOrToolOptions?: any): Step<any, any, any, any, any, any, any> {
  // Type assertions are needed because each branch returns a different Step type,
  // but the overloads ensure type safety for consumers
  if (params instanceof Classifier) {
    return createStepFromClassifier(params, agentOrToolOptions);
  }

  if (isAgentCompatible(params)) {
    return createStepFromAgent(params, agentOrToolOptions);
  }

  if (isToolStep(params)) {
    return createStepFromTool(params, agentOrToolOptions);
  }

  // StepParams check must come before isProcessor since both have 'id'
  // StepParams always has 'execute', while Processor has processor methods
  if (isStepParams(params)) {
    return createStepFromParams(params);
  }

  if (isProcessor(params)) {
    return createStepFromProcessor(params);
  }

  throw new Error('Invalid input: expected StepParams, Agent, ToolStep, or Processor');
}

// ============================================
// Internal Implementations
// ============================================

function createStepFromParams<
  TStepId extends string,
  TStateSchema extends PublicSchema<any> | undefined,
  TInputSchema extends PublicSchema<any>,
  TOutputSchema extends PublicSchema<any>,
  TResumeSchema extends PublicSchema<any> | undefined = undefined,
  TSuspendSchema extends PublicSchema<any> | undefined = undefined,
>(
  params: StepParams<TStepId, TStateSchema, TInputSchema, TOutputSchema, TResumeSchema, TSuspendSchema>,
): Step<
  TStepId,
  TStateSchema extends PublicSchema<any> ? InferPublicSchema<TStateSchema> : unknown,
  InferPublicSchema<TInputSchema>,
  InferPublicSchema<TOutputSchema>,
  TResumeSchema extends PublicSchema<any> ? InferPublicSchema<TResumeSchema> : unknown,
  TSuspendSchema extends PublicSchema<any> ? InferPublicSchema<TSuspendSchema> : unknown,
  DefaultEngineType
> {
  // Type assertion needed because toStandardSchema returns StandardSchemaWithJSON<unknown>
  // but we need it to match the inferred generic types. The public overloads ensure
  // type safety for consumers.
  const step = {
    id: params.id,
    description: params.description,
    inputSchema: params.inputSchema ? toStandardSchema(params.inputSchema) : params.inputSchema,
    stateSchema: params.stateSchema ? toStandardSchema(params.stateSchema) : undefined,
    outputSchema: params.outputSchema ? toStandardSchema(params.outputSchema) : params.outputSchema,
    resumeSchema: params.resumeSchema ? toStandardSchema(params.resumeSchema) : undefined,
    suspendSchema: params.suspendSchema ? toStandardSchema(params.suspendSchema) : undefined,
    requestContextSchema: params.requestContextSchema ? toStandardSchema(params.requestContextSchema) : undefined,
    scorers: params.scorers,
    retries: params.retries,
    metadata: params.metadata,
    execute: params.execute.bind(params) as Step<
      TStepId,
      TStateSchema extends PublicSchema<any> ? InferPublicSchema<TStateSchema> : unknown,
      InferPublicSchema<TInputSchema>,
      InferPublicSchema<TOutputSchema>,
      TResumeSchema extends PublicSchema<any> ? InferPublicSchema<TResumeSchema> : unknown,
      TSuspendSchema extends PublicSchema<any> ? InferPublicSchema<TSuspendSchema> : unknown,
      DefaultEngineType
    >['execute'],
  };

  const paramsWithChildren = params as StepParams<
    TStepId,
    TStateSchema,
    TInputSchema,
    TOutputSchema,
    TResumeSchema,
    TSuspendSchema
  > & {
    steps?: Record<string, unknown> | unknown[];
    children?: Record<string, unknown> | unknown[];
    stepGraph?: unknown[];
  };

  if (paramsWithChildren.steps || paramsWithChildren.children || paramsWithChildren.stepGraph) {
    Object.assign(step, {
      steps: paramsWithChildren.steps,
      children: paramsWithChildren.children,
      stepGraph: paramsWithChildren.stepGraph,
    });
  }

  return step;
}

/**
 * Steps produced by {@link createStepFromAgent} / {@link createStepFromTool}
 * smuggle the original agent/tool ref and options on non-public fields so we
 * can rebuild a declarative graph entry when they land in `.then()` etc.
 * The intersection with the widest `Step` generic keeps the return-side
 * assignment to {@link SingleStepEntry} typed while the optional metadata
 * fields carry the smuggled agent/tool refs.
 */
type StepWithRefMetadata = Step<string, any, any, any, any, any, any, any> & {
  __agentRef?: { id: string };
  __agentOptions?: unknown;
  __toolRef?: { id: string };
  __toolOptions?: unknown;
  __classifierRef?: Classifier<any>;
  __classifierOptions?: ClassifierStepOptions<any>;
};

/**
 * Converts a step passed to `.then()` / `.parallel()` / `.branch()` into the
 * appropriate declarative live graph entry based on its `component` discriminator.
 * Agent/tool steps (built via `createStep`) carry their original ref + options on
 * `__agentRef`/`__toolRef`, allowing us to emit a declarative entry.
 */
function toSingleStepEntry(step: StepWithRefMetadata): SingleStepEntry {
  if (step?.component === 'AGENT' && step.__agentRef) {
    return {
      type: 'agent',
      id: step.id,
      agentId: step.__agentRef.id,
      agent: step.__agentRef,
      options: step.__agentOptions,
    };
  }
  if (step?.component === 'TOOL' && step.__toolRef) {
    return { type: 'tool', id: step.id, toolId: step.__toolRef.id, tool: step.__toolRef, options: step.__toolOptions };
  }
  if (step?.component === 'CLASSIFIER' && step.__classifierRef) {
    return {
      type: 'classifier',
      id: step.id,
      classifierId: step.__classifierRef.id,
      classifier: step.__classifierRef,
      options: step.__classifierOptions,
    };
  }
  return { type: 'step', step: step as unknown as Step };
}

/** JSON-safe mirror of {@link toSingleStepEntry}. */
function toSerializedSingleStepEntry(step: StepWithRefMetadata): SerializedSingleStepEntry {
  if (step?.component === 'AGENT' && step.__agentRef) {
    return {
      type: 'agent',
      id: step.id,
      agentId: step.__agentRef.id,
      description: step.description,
      ...serializeAgentStepFields(step.__agentOptions),
    };
  }
  if (step?.component === 'TOOL' && step.__toolRef) {
    return {
      type: 'tool',
      id: step.id,
      toolId: step.__toolRef.id,
      description: step.description,
      ...serializeToolStepFields(step.__toolOptions),
    };
  }
  if (step?.component === 'CLASSIFIER' && step.__classifierRef) {
    return {
      type: 'classifier',
      id: step.id,
      classifierId: step.__classifierRef.id,
      ...serializeClassifierStepFields(step.__classifierOptions),
    };
  }
  if ((step as any)?.component === 'WORKFLOW') {
    // Prefer the public getter; fall back to the protected field / legacy
    // SerializedStep shape for any partial mock consumers.
    const nestedFlow =
      (step as { serializedStepGraph?: SerializedStepFlowEntry[] }).serializedStepGraph ??
      (step as SerializedStep).serializedStepFlow;
    return {
      type: 'workflow',
      id: step.id,
      workflowId: step.id,
      description: step.description,
      ...(nestedFlow ? { serializedStepFlow: nestedFlow } : {}),
    };
  }
  return {
    type: 'step',
    step: {
      id: step.id,
      description: step.description,
      metadata: step.metadata,
      component: (step as SerializedStep).component,
      serializedStepFlow: (step as SerializedStep).serializedStepFlow,
      canSuspend: Boolean(step.suspendSchema || step.resumeSchema),
    },
  };
}

/**
 * The identity/display fields of a control-flow entry as a spreadable object,
 * omitting absent fields so live and serialized graphs stay free of
 * `undefined`-valued keys (serialized graphs are persisted as JSON).
 */
function toEntryOptionFields(options?: StepFlowEntryOptions): StepFlowEntryOptions {
  const out: StepFlowEntryOptions = {};
  if (options?.id !== undefined) out.id = options.id;
  if (options?.description !== undefined) out.description = options.description;
  if (options?.metadata !== undefined) out.metadata = options.metadata;
  return out;
}

/** @internal Builds the adapter shared by processor workflows and direct stream execution. */
export function createStepFromProcessor<TProcessorId extends string>(
  processor: Processor<TProcessorId>,
): Step<
  `processor:${TProcessorId}`,
  unknown,
  z.infer<typeof ProcessorStepInputSchema>,
  z.infer<typeof ProcessorStepOutputSchema>,
  unknown,
  unknown,
  DefaultEngineType
> & {
  execute: ProcessorStepExecutor<ProcessorStepInput | ProcessorStepOutput>;
  providesSkillDiscovery?: Processor['providesSkillDiscovery'];
  /** The wrapped processor's own id; survives step id rewrites such as the Editor's graph step ids. */
  processorId: TProcessorId;
} {
  type ProcessorLoadedToolsProvider = {
    getLoadedToolsForRequestContext?: (args: { requestContext: RequestContext }) => unknown | Promise<unknown>;
  };

  // Helper to map phase to entity type
  const getProcessorEntityType = (phase: string): EntityType => {
    switch (phase) {
      case 'input':
        return EntityType.INPUT_PROCESSOR;
      case 'inputStep':
        return EntityType.INPUT_STEP_PROCESSOR;
      case 'outputStream':
      case 'outputResult':
        return EntityType.OUTPUT_PROCESSOR;
      case 'outputStep':
        return EntityType.OUTPUT_STEP_PROCESSOR;
      case 'toolResult':
        return EntityType.TOOL_RESULT_PROCESSOR;
      default:
        return EntityType.OUTPUT_PROCESSOR;
    }
  };

  // Helper to get span name prefix
  const getSpanNamePrefix = (phase: string): string => {
    switch (phase) {
      case 'input':
        return 'input processor';
      case 'inputStep':
        return 'input step processor';
      case 'outputStream':
        return 'output stream processor';
      case 'outputResult':
        return 'output processor';
      case 'outputStep':
        return 'output step processor';
      case 'toolResult':
        return 'tool result processor';
      default:
        return 'processor';
    }
  };

  // Helper to check if processor implements a phase
  const hasPhaseMethod = (phase: string): boolean => {
    switch (phase) {
      case 'input':
        return !!processor.processInput;
      case 'inputStep':
        return !!processor.processInputStep;
      case 'outputStream':
        return !!processor.processOutputStream;
      case 'outputResult':
        return !!processor.processOutputResult;
      case 'outputStep':
        return !!processor.processOutputStep;
      case 'toolResult':
        return !!processor.processToolResult;
      default:
        return false;
    }
  };

  // Note: Zod v4 schemas natively implement StandardSchemaWithJSON at runtime,
  // but TypeScript type inference has issues with the complex discriminated union types.
  // We use type assertions here since toStandardSchema returns the schema directly
  // when it already implements StandardSchemaWithJSON.
  const step = {
    id: `processor:${processor.id}`,
    processorId: processor.id,
    description: processor.name ?? `Processor ${processor.id}`,
    inputSchema: toStandardSchema(ProcessorStepInputSchema) as StandardSchemaWithJSON<ProcessorStepInput>,
    outputSchema: toStandardSchema(ProcessorStepOutputSchema) as StandardSchemaWithJSON<ProcessorStepOutput>,
    providesSkillDiscovery: processor.providesSkillDiscovery,
    execute: async ({
      inputData,
      requestContext,
      tracingContext,
      outputWriter,
      mastra,
      runId: workflowRunId,
    }: Parameters<ProcessorStepExecutor<ProcessorStepInput | ProcessorStepOutput>>[0] & {
      mastra?: Mastra;
      runId?: string;
    }) => {
      // Cast to output type for easier property access - the discriminated union
      // ensures type safety at the schema level, but inside the execute function
      // we need access to all possible properties
      const input = inputData as ProcessorStepOutput & {
        processorStates?: Map<string, ProcessorState>;
        llmRequestProcessorIds?: ReadonlySet<string>;
        abortSignal?: AbortSignal;
        agent?: Agent;
        lateSignalSink?: ProcessorLateSignalSink;
      };
      const {
        phase,
        messages,
        messageList,
        stepNumber,
        runId: agentRunId,
        systemMessages,
        part,
        streamParts,
        state,
        result: outputResult,
        finishReason,
        providerMetadata,
        toolCalls,
        text,
        retryCount,
        // inputStep phase fields for model/tools configuration
        model,
        tools,
        toolChoice,
        activeTools,
        providerOptions,
        modelSettings,
        structuredOutput,
        steps,
        usage,
        messageId,
        rotateResponseMessageId,
        // toolResult phase fields
        toolName,
        toolCallId,
        args: toolCallArgs,
        toolResultValue,
        modelOutput,
        providerExecuted,
        // Shared processor states map for accessing persisted state
        processorStates,
        // Processors whose processLLMRequest runs after this inputStep phase
        llmRequestProcessorIds,
        // Abort signal for cancelling in-flight processor work (e.g. OM observations)
        abortSignal,
        // Agent reference so processors can access the running agent (e.g. on signal/schedule wake)
        agent,
        // Receives sendSignal calls made after the creating durable step returned
        lateSignalSink,
      } = input;

      // Create a minimal abort function that throws TripWire
      const abort = (reason?: string, options?: { retry?: boolean; metadata?: unknown }): never => {
        throw new TripWire(reason || `Tripwire triggered by ${processor.id}`, options, processor.id);
      };
      const initialMessageId = messageId;
      let currentMessageId = messageId;
      const rotateCurrentResponseMessageId = rotateResponseMessageId
        ? () => {
            currentMessageId = rotateResponseMessageId();
            return currentMessageId;
          }
        : undefined;
      const defaultOutputResult: OutputResult = {
        text: '',
        usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
        finishReason: 'unknown',
        steps: [],
      };

      const buildProcessorSpanInput = () => {
        switch (phase) {
          case 'input':
            return {
              messages: (messages as MastraDBMessage[]) ?? [],
              ...(systemMessages ? { systemMessages } : {}),
              ...(retryCount !== undefined ? { retryCount } : {}),
            };
          case 'inputStep': {
            const summarizedModel = summarizeProcessorModelForSpan(model);
            const summarizedTools = summarizeProcessorToolsForSpan(tools);
            const summarizedToolChoice = summarizeToolChoiceForSpan(toolChoice, tools);
            const summarizedActiveTools = summarizeActiveToolsForSpan(activeTools, tools);

            return {
              messages: (messages as MastraDBMessage[]) ?? [],
              ...(systemMessages ? { systemMessages } : {}),
              ...(stepNumber !== undefined ? { stepNumber } : {}),
              ...(currentMessageId ? { messageId: currentMessageId } : {}),
              ...(retryCount !== undefined ? { retryCount } : {}),
              ...(summarizedModel ? { model: summarizedModel } : {}),
              ...(summarizedTools ? { tools: summarizedTools } : {}),
              ...(summarizedToolChoice ? { toolChoice: summarizedToolChoice } : {}),
              ...(summarizedActiveTools ? { activeTools: summarizedActiveTools } : {}),
            };
          }
          case 'outputResult': {
            const summarizedResult = summarizeProcessorResultForSpan(outputResult ?? defaultOutputResult);

            return {
              messages: (messages as MastraDBMessage[]) ?? [],
              ...(summarizedResult ? { result: summarizedResult } : {}),
              ...(retryCount !== undefined ? { retryCount } : {}),
            };
          }
          case 'outputStep':
            return {
              messages: (messages as MastraDBMessage[]) ?? [],
              ...(systemMessages ? { systemMessages } : {}),
              ...(stepNumber !== undefined ? { stepNumber } : {}),
              ...(finishReason !== undefined ? { finishReason } : {}),
              ...(text !== undefined ? { text } : {}),
              ...(toolCalls !== undefined ? { toolCalls } : {}),
              ...(retryCount !== undefined ? { retryCount } : {}),
            };
          case 'toolResult':
            return {
              ...(stepNumber !== undefined ? { stepNumber } : {}),
              ...(toolName !== undefined ? { toolName } : {}),
              ...(toolCallId !== undefined ? { toolCallId } : {}),
              ...(providerExecuted !== undefined ? { providerExecuted } : {}),
              ...(retryCount !== undefined ? { retryCount } : {}),
            };
          default:
            return undefined;
        }
      };

      const buildProcessorSpanOutput = (result: unknown) => {
        if (result === null || typeof result !== 'object' || Array.isArray(result)) {
          return result;
        }

        const payload = result as Record<string, unknown>;
        switch (phase) {
          case 'input':
            return {
              ...(Array.isArray(payload.messages) &&
              !areProcessorMessageArraysEqual(messages as unknown[] | undefined, payload.messages)
                ? { messages: payload.messages }
                : {}),
              ...(Array.isArray(payload.systemMessages) &&
              !areProcessorMessageArraysEqual(systemMessages as unknown[] | undefined, payload.systemMessages)
                ? { systemMessages: payload.systemMessages }
                : {}),
            };
          case 'inputStep': {
            const output: Record<string, unknown> = {};

            if (
              Array.isArray(payload.messages) &&
              !areProcessorMessageArraysEqual(messages as unknown[] | undefined, payload.messages)
            ) {
              output.messages = payload.messages;
            }

            if (
              Array.isArray(payload.systemMessages) &&
              !areProcessorMessageArraysEqual(systemMessages as unknown[] | undefined, payload.systemMessages)
            ) {
              output.systemMessages = payload.systemMessages;
            }

            if (payload.messageId !== undefined && payload.messageId !== initialMessageId) {
              output.messageId = payload.messageId;
            }

            if (payload.model !== undefined && payload.model !== model) {
              const summarizedModel = summarizeProcessorModelForSpan(payload.model);
              if (summarizedModel) {
                output.model = summarizedModel;
              }
            }

            if (payload.tools !== undefined && payload.tools !== tools) {
              const summarizedTools = summarizeProcessorToolsForSpan(payload.tools);
              if (summarizedTools) {
                output.tools = summarizedTools;
              }
            }

            if (payload.toolChoice !== undefined && payload.toolChoice !== toolChoice) {
              const summarizedToolChoice = summarizeToolChoiceForSpan(payload.toolChoice, payload.tools ?? tools);
              if (summarizedToolChoice) {
                output.toolChoice = summarizedToolChoice;
              }
            }

            if (payload.activeTools !== undefined && payload.activeTools !== activeTools) {
              const summarizedActiveTools = summarizeActiveToolsForSpan(payload.activeTools, payload.tools ?? tools);
              if (summarizedActiveTools) {
                output.activeTools = summarizedActiveTools;
              }
            }

            if (payload.retryCount !== undefined && payload.retryCount !== retryCount) {
              output.retryCount = payload.retryCount;
            }

            return output;
          }
          case 'outputResult':
          case 'outputStep':
          case 'toolResult':
            return {
              ...(Array.isArray(payload.messages) &&
              !areProcessorMessageArraysEqual(messages as unknown[] | undefined, payload.messages)
                ? { messages: payload.messages }
                : {}),
              ...(Array.isArray(payload.systemMessages) &&
              !areProcessorMessageArraysEqual(systemMessages as unknown[] | undefined, payload.systemMessages)
                ? { systemMessages: payload.systemMessages }
                : {}),
            };
          default:
            return undefined;
        }
      };

      // Early return if processor doesn't implement this phase - no span created
      // This prevents empty spans for phases the processor doesn't handle
      if (!hasPhaseMethod(phase)) {
        return input;
      }

      // Create processor span for non-stream phases
      // outputStream phase doesn't need its own span (stream chunks are already tracked)
      const currentSpan = tracingContext?.currentSpan;

      // Find appropriate parent span:
      // - For input/outputResult: find AGENT_RUN (processor runs once at start/end)
      // - For inputStep/outputStep/toolResult: find MODEL_STEP (processor runs per LLM call / tool round-trip)
      // - For outputStream: the MODEL_STEP whose stream is processed, else AGENT_RUN. Durable agents stay
      //   on AGENT_RUN because their stream runs with the agent run's context; their tool-result chunks
      //   do carry a step, but they reuse the span that is already open
      // When workflow is executed, currentSpan is WORKFLOW_STEP, so we walk up the parent chain
      // Fall back to currentSpan only when its tree can reach exporters — otherwise
      // the public processor span would export as an orphan trace root.
      const fallbackSpan = currentSpan && getRootExportSpan(currentSpan) ? currentSpan : undefined;
      const parentSpan =
        phase === 'inputStep' || phase === 'outputStep' || phase === 'toolResult'
          ? currentSpan?.findParent(SpanType.MODEL_STEP) || fallbackSpan
          : (phase === 'outputStream' && findOwnModelStepSpan(currentSpan)) ||
            currentSpan?.findParent(SpanType.AGENT_RUN) ||
            fallbackSpan;

      const processorSpan =
        phase !== 'outputStream'
          ? parentSpan?.createChildSpan({
              type: resolveProcessorSpanType(processor) ?? SpanType.PROCESSOR_RUN,
              name: resolveProcessorSpanName(
                processor,
                toProcessorSpanPhase(phase),
                `${getSpanNamePrefix(phase)}: ${processor.id}`,
              ),
              entityType: getProcessorEntityType(phase),
              entityId: processor.id,
              entityName: processor.name ?? processor.id,
              input: buildProcessorSpanInput(),
              attributes: {
                ...resolveProcessorSpanAttributes(processor, phase),
                processorExecutor: 'workflow',
                // Read processorIndex from processor (set in combineProcessorsIntoWorkflow)
                processorIndex: processor.processorIndex,
              },
            })
          : undefined;

      // Create observability context with processor span so internal agent calls nest correctly
      const processorObservabilityContext: ObservabilityContext | undefined = createObservabilityContext(
        processorSpan ? { currentSpan: processorSpan } : tracingContext,
      );

      // Create ProcessorStreamWriter from outputWriter if available
      // This enables processors to stream data-* parts to the UI in real-time
      const processorWriter: ProcessorStreamWriter | undefined = outputWriter
        ? {
            custom: async <T extends { type: string }>(data: T, options?: ProcessorStreamWriterOptions) => {
              await outputWriter(data as any, { messageId: options?.messageId ?? currentMessageId });
            },
          }
        : undefined;

      // Base context for all processor methods - includes requestContext for memory processors
      // and tracingContext for proper span nesting when processors call internal agents
      // state is per-processor state that persists across all method calls within this request
      // writer enables real-time streaming of data-* parts to the UI

      // If processorStates map is provided (from ProcessorRunner), use it to get this processor's state
      // Otherwise fall back to the state passed in inputData
      let processorState: Record<string, unknown>;
      let processorRuntimeState: ProcessorState | undefined;
      if (processorStates) {
        // Get or create the ProcessorState for this processor
        let ps = processorStates.get(processor.id);
        if (!ps) {
          ps = new ProcessorState();
          processorStates.set(processor.id, ps);
        }
        processorRuntimeState = ps;
        processorState = ps.customState;
      } else {
        processorState = state ?? {};
      }

      const processorMessageList =
        messageList ??
        (Array.isArray(messages)
          ? new MessageList()
              .add(messages as MastraDBMessage[], 'input')
              .addSystem((systemMessages ?? []) as CoreMessage[])
          : undefined);

      const baseContext = {
        abort,
        agent,
        retryCount: retryCount ?? 0,
        requestContext,
        ...processorObservabilityContext,
        state: processorState,
        writer: processorWriter,
        abortSignal,
        messageId: currentMessageId,
        rotateResponseMessageId: rotateCurrentResponseMessageId,
        ...(processorMessageList
          ? {
              sendSignal: createProcessorSendSignal({
                messageList: processorMessageList,
                writer: processorWriter,
                rotateResponseMessageId: rotateCurrentResponseMessageId,
                lateSink:
                  (workflowRunId ? mastra?.__getRunScope(workflowRunId)?.get(PROCESSOR_LATE_SIGNAL_SINK) : undefined) ??
                  lateSignalSink,
              }),
            }
          : {}),
      };

      // Pass-through data that should flow to the next processor in a chain
      // This enables processor workflows to use .then(), .parallel(), .branch(), etc.
      const passThrough = {
        agent,
        abortSignal,
        lateSignalSink,
        phase,
        runId: agentRunId,
        // Auto-create MessageList from messages if not provided
        // This enables running processor workflows from the UI where messageList can't be serialized
        messageList: processorMessageList,
        stepNumber,
        systemMessages,
        streamParts,
        state: processorState,
        processorStates,
        llmRequestProcessorIds,
        result: outputResult,
        finishReason,
        providerMetadata,
        toolCalls,
        text,
        retryCount,
        // inputStep phase fields for model/tools configuration
        model,
        tools,
        toolChoice,
        activeTools,
        providerOptions,
        modelSettings,
        structuredOutput,
        steps,
        usage,
        messageId: currentMessageId,
        rotateResponseMessageId: rotateCurrentResponseMessageId,
        // toolResult phase fields — passed through so chained processor steps can read them
        toolName,
        toolCallId,
        args: toolCallArgs,
        toolResultValue,
        modelOutput,
        providerExecuted,
      };

      // Helper to execute phase with proper span lifecycle management
      // Uses executeWithContext to set the processor span as the active OTEL context,
      // so auto-instrumented operations inside processors nest correctly under the span.
      const executePhaseWithSpan = async <T>(fn: () => Promise<T>): Promise<T> => {
        // Recorded around the phase rather than per branch below: every phase can
        // mutate the list, and the legacy runner records the same log, so a trace
        // would otherwise show or hide a processor's edits depending only on which
        // executor ran it.
        const recordingList = processorSpan ? processorMessageList : undefined;
        if (recordingList) initContextStorage();
        recordingList?.startRecording(processorSpan);
        const takeMutations = () => {
          const mutations = recordingList?.stopRecording(processorSpan) ?? [];
          return mutations.length > 0 ? { messageListMutations: mutations } : undefined;
        };
        try {
          const result = await executeWithContext({ span: processorSpan, fn });
          processorSpan?.end({ output: buildProcessorSpanOutput(result), attributes: takeMutations() });
          return result;
        } catch (error) {
          const mutationAttributes = takeMutations();
          // TripWire errors should end span but bubble up to halt the workflow
          if (error instanceof TripWire) {
            processorSpan?.error({
              error,
              endSpan: true,
              attributes: {
                ...mutationAttributes,
                tripwireAbort: {
                  reason: error.message,
                  retry: error.options?.retry,
                  metadata: error.options?.metadata,
                },
              },
            });
          } else {
            processorSpan?.error({ error: error as Error, endSpan: true, attributes: mutationAttributes });
          }
          throw error;
        }
      };

      // Execute the phase with span lifecycle management
      return executePhaseWithSpan(async () => {
        switch (phase) {
          case 'input': {
            if (processor.processInput) {
              if (!passThrough.messageList) {
                throw new MastraError({
                  category: ErrorCategory.USER,
                  domain: ErrorDomain.MASTRA_WORKFLOW,
                  id: 'PROCESSOR_MISSING_MESSAGE_LIST',
                  text: `Processor ${processor.id} requires messageList or messages for processInput phase`,
                });
              }

              // Extract messageList after null check for proper type narrowing
              const checkedMessageList = passThrough.messageList;

              // Create source checker before processing to preserve message sources
              const idsBeforeProcessing = (messages as MastraDBMessage[]).map(m => m.id);
              const check = checkedMessageList.makeMessageSourceChecker();

              const result = await processor.processInput({
                ...baseContext,
                messages: messages as MastraDBMessage[],
                messageList: checkedMessageList,
                systemMessages: (systemMessages ?? []) as CoreMessage[],
              });

              if (result instanceof MessageList) {
                // Validate same instance
                if (result !== checkedMessageList) {
                  throw new MastraError({
                    category: ErrorCategory.USER,
                    domain: ErrorDomain.MASTRA_WORKFLOW,
                    id: 'PROCESSOR_RETURNED_EXTERNAL_MESSAGE_LIST',
                    text: `Processor ${processor.id} returned a MessageList instance other than the one passed in. Use the messageList argument instead.`,
                  });
                }
                return {
                  ...passThrough,
                  messages: result.get.all.db(),
                  systemMessages: result.getSystemMessages(),
                };
              } else if (Array.isArray(result)) {
                // Processor returned an array of messages
                ProcessorRunner.applyMessagesToMessageList(
                  result as MastraDBMessage[],
                  checkedMessageList,
                  idsBeforeProcessing,
                  check,
                  'input',
                );
                return { ...passThrough, messages: result };
              } else if (result && 'messages' in result && 'systemMessages' in result) {
                // Processor returned { messages, systemMessages }
                const typedResult = result as { messages: MastraDBMessage[]; systemMessages: CoreMessage[] };
                ProcessorRunner.applyMessagesToMessageList(
                  typedResult.messages,
                  checkedMessageList,
                  idsBeforeProcessing,
                  check,
                  'input',
                );
                checkedMessageList.replaceAllSystemMessages(typedResult.systemMessages);
                return {
                  ...passThrough,
                  messages: typedResult.messages,
                  systemMessages: checkedMessageList.getSystemMessages(),
                };
              }
              return { ...passThrough, messages };
            }
            return { ...passThrough, messages };
          }

          case 'inputStep': {
            if (processor.processInputStep) {
              if (!passThrough.messageList) {
                throw new MastraError({
                  category: ErrorCategory.USER,
                  domain: ErrorDomain.MASTRA_WORKFLOW,
                  id: 'PROCESSOR_MISSING_MESSAGE_LIST',
                  text: `Processor ${processor.id} requires messageList or messages for processInputStep phase`,
                });
              }

              // Extract messageList after null check for proper type narrowing
              const checkedMessageList = passThrough.messageList;

              // Create source checker before processing to preserve message sources
              const idsBeforeProcessing = (messages as MastraDBMessage[]).map(m => m.id);
              const check = checkedMessageList.makeMessageSourceChecker();

              const result = await processor.processInputStep({
                ...baseContext,
                messages: messages as MastraDBMessage[],
                messageList: checkedMessageList,
                stepNumber: stepNumber ?? 0,
                runId: agentRunId,
                systemMessages: (systemMessages ?? []) as CoreMessage[],
                // Pass model/tools configuration fields - types match ProcessInputStepArgs
                model: model!,
                tools,
                toolChoice,
                activeTools,
                providerOptions,
                modelSettings,
                structuredOutput,
                steps: steps ?? [],
                messageId: currentMessageId,
                rotateResponseMessageId: rotateCurrentResponseMessageId,
                llmRequestStage: llmRequestProcessorIds?.has(processor.id) || undefined,
              });

              const validatedResult = await ProcessorRunner.validateAndFormatProcessInputStepResult(result, {
                messageList: checkedMessageList,
                processor,
                stepNumber: stepNumber ?? 0,
              });

              if (validatedResult.messages) {
                ProcessorRunner.applyMessagesToMessageList(
                  validatedResult.messages,
                  checkedMessageList,
                  idsBeforeProcessing,
                  check,
                );
              }

              if (validatedResult.systemMessages) {
                checkedMessageList.replaceAllSystemMessages(validatedResult.systemMessages as CoreMessage[]);
              }

              // Preserve messages in return - passThrough doesn't include messages,
              // so we must explicitly include it to avoid losing it for subsequent steps.
              // Unless the processor returned its own array, hand on the list as it is now: it may have
              // removed or added messages through the messageList, and a later processor that returns
              // the stale array would otherwise put removed messages back.
              return {
                ...passThrough,
                ...validatedResult,
                // PF-7309: decide a processor-returned structured-output schema after every processor.
                ...(validatedResult.structuredOutput !== undefined
                  ? {
                      structuredOutput: mergeStructuredOutputSourceDecision(
                        structuredOutput,
                        validatedResult.structuredOutput,
                      ),
                    }
                  : {}),
                messages: validatedResult.messages ?? checkedMessageList.get.all.db(),
                runId: agentRunId,
                systemMessages: checkedMessageList.getSystemMessages(),
                ...(currentMessageId ? { messageId: validatedResult.messageId ?? currentMessageId } : {}),
              };
            }
            return { ...passThrough, messages };
          }

          case 'outputStream': {
            // Skip data-* chunks for processors that haven't opted in
            if (part && (part as ChunkType).type.startsWith('data-') && !processor.processDataParts) {
              return { ...passThrough, part };
            }
            if (processor.processOutputStream && part) {
              // Use processorState (from the shared processorStates Map) so state persists
              // across processOutputStream and processOutputResult calls
              const mutableState = processorState;
              endOutputStreamSpanOutsideStep(
                processorRuntimeState,
                processor.id,
                part as ChunkType,
                parentSpan,
                (streamParts ?? []).length,
              );
              let processorSpan = processorRuntimeState?.getWorkflowOutputStreamSpan(processor.id);

              if (!processorSpan && parentSpan) {
                // First chunk - create span for this processor
                processorSpan = parentSpan.createChildSpan({
                  type: resolveProcessorSpanType(processor) ?? SpanType.PROCESSOR_RUN,
                  name: resolveProcessorSpanName(processor, 'output', `output stream processor: ${processor.id}`),
                  entityType: EntityType.OUTPUT_PROCESSOR,
                  entityId: processor.id,
                  entityName: processor.name ?? processor.id,
                  attributes: {
                    ...resolveProcessorSpanAttributes(processor, 'outputStream'),
                    processorExecutor: 'workflow',
                    processorIndex: processor.processorIndex,
                  },
                });
                processorRuntimeState?.setWorkflowOutputStreamSpan(processor.id, processorSpan);
              }

              // Create observability context with processor span for internal agent calls
              const processorObservabilityContext = createObservabilityContext(
                processorSpan ? { currentSpan: processorSpan } : baseContext.tracingContext,
              );

              // Handle outputStream span lifecycle explicitly (not via executePhaseWithSpan)
              // because outputStream uses a per-processor span stored in mutableState
              // Accumulates time spent inside the hook across chunks, beside the span.
              const hookDurationKey = `${OUTPUT_STREAM_HOOK_DURATION_KEY_PREFIX}${processor.id}`;
              const readHookDurationMs = () => (mutableState[hookDurationKey] as number | undefined) ?? 0;
              let result: ChunkType | null | undefined;
              try {
                const hookStart = performance.now();
                const stashedBefore = mutableState[REPROCESS_PART_KEY];
                try {
                  result = await processor.processOutputStream({
                    ...baseContext,
                    ...processorObservabilityContext,
                    part: part as ChunkType,
                    streamParts: (streamParts ?? []) as ChunkType[],
                    state: mutableState,
                    messageList: passThrough.messageList, // Optional for stream processing
                  });
                } finally {
                  mutableState[hookDurationKey] = readHookDurationMs() + (performance.now() - hookStart);
                }
                // What this step returns, or stashes for reprocessing, in place of the part it was given stays bound to
                // the tool terminal occurrence that part came from, in a workflow the caller made as in the agent's own
                // (see `ProcessorRunner.processPart`): a step after it that copies a part an earlier step kept from
                // another run copies that run's occurrence, not this one's.
                carryToolTerminalSource(part, result);
                const stashed = mutableState[REPROCESS_PART_KEY];
                if (stashed !== stashedBefore) carryToolTerminalSource(part, stashed);

                // Shared runtime state owns a span across chunks. Without it,
                // this invocation owns the span and must end it directly.
                if (processorRuntimeState) {
                  if (part && (part as ChunkType).type === 'finish') {
                    // Output just totalChunks (workflow processors don't track accumulated text yet)
                    processorRuntimeState.endWorkflowOutputStreamSpan(processor.id, {
                      retain: true,
                      output: { totalChunks: (streamParts ?? []).length },
                    });
                    // Keep the ended span reference in mutableState so that
                    // post-finish chunks (e.g. step-finish) don't trigger a
                    // new span creation at the guard above.
                  }
                } else {
                  processorSpan?.end({
                    output: { totalChunks: (streamParts ?? []).length },
                    attributes: { hookDurationMs: readHookDurationMs() },
                  });
                }
                endOutputStreamSpanAtStepEnd(
                  processorRuntimeState,
                  processor.id,
                  part as ChunkType,
                  (streamParts ?? []).length,
                );
              } catch (error) {
                // End the invocation's span with error. Shared state decides
                // whether that ended span should be retained.
                if (error instanceof TripWire) {
                  const spanError = {
                    error,
                    endSpan: true,
                    attributes: {
                      hookDurationMs: readHookDurationMs(),
                      tripwireAbort: {
                        reason: error.message,
                        retry: error.options?.retry,
                        metadata: error.options?.metadata,
                      },
                    },
                  };
                  if (processorRuntimeState) {
                    processorRuntimeState.errorWorkflowOutputStreamSpan(processor.id, spanError, true);
                  } else {
                    processorSpan?.error(spanError);
                  }
                } else {
                  // Ordinary processor failures are recoverable: the runner
                  // logs them and continues with later stream chunks. Let the
                  // next chunk open a fresh span instead of reusing this ended
                  // one. TripWire is terminal and intentionally retains it.
                  const spanError = {
                    error: error as Error,
                    endSpan: true,
                    attributes: { hookDurationMs: readHookDurationMs() },
                  };
                  if (processorRuntimeState) {
                    processorRuntimeState.errorWorkflowOutputStreamSpan(processor.id, spanError);
                  } else {
                    processorSpan?.error(spanError);
                  }
                }
                throw error;
              }

              return { ...passThrough, state: mutableState, part: result };
            }
            return { ...passThrough, part };
          }

          case 'outputResult': {
            if (processor.processOutputResult) {
              if (!passThrough.messageList) {
                throw new MastraError({
                  category: ErrorCategory.USER,
                  domain: ErrorDomain.MASTRA_WORKFLOW,
                  id: 'PROCESSOR_MISSING_MESSAGE_LIST',
                  text: `Processor ${processor.id} requires messageList or messages for processOutputResult phase`,
                });
              }

              // Create source checker before processing to preserve message sources
              const idsBeforeProcessing = (messages as MastraDBMessage[]).map(m => m.id);
              const check = passThrough.messageList.makeMessageSourceChecker();

              const defaultResult: OutputResult = {
                text: '',
                usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
                finishReason: 'unknown',
                steps: [],
              };

              const result = await processor.processOutputResult({
                ...baseContext,
                messages: messages as MastraDBMessage[],
                messageList: passThrough.messageList,
                result: (passThrough.result as OutputResult) ?? defaultResult,
              });

              if (result instanceof MessageList) {
                // Validate same instance
                if (result !== passThrough.messageList) {
                  throw new MastraError({
                    category: ErrorCategory.USER,
                    domain: ErrorDomain.MASTRA_WORKFLOW,
                    id: 'PROCESSOR_RETURNED_EXTERNAL_MESSAGE_LIST',
                    text: `Processor ${processor.id} returned a MessageList instance other than the one passed in. Use the messageList argument instead.`,
                  });
                }
                return {
                  ...passThrough,
                  messages: result.get.all.db(),
                  systemMessages: result.getSystemMessages(),
                };
              } else if (Array.isArray(result)) {
                // Processor returned an array of messages
                ProcessorRunner.applyMessagesToMessageList(
                  result as MastraDBMessage[],
                  passThrough.messageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                return { ...passThrough, messages: result };
              } else if (result && 'messages' in result && 'systemMessages' in result) {
                // Processor returned { messages, systemMessages }
                const typedResult = result as { messages: MastraDBMessage[]; systemMessages: CoreMessage[] };
                ProcessorRunner.applyMessagesToMessageList(
                  typedResult.messages,
                  passThrough.messageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                passThrough.messageList.replaceAllSystemMessages(typedResult.systemMessages);
                return {
                  ...passThrough,
                  messages: typedResult.messages,
                  systemMessages: passThrough.messageList.getSystemMessages(),
                };
              }
              return { ...passThrough, messages };
            }
            return { ...passThrough, messages };
          }

          case 'outputStep': {
            if (processor.processOutputStep) {
              if (!passThrough.messageList) {
                throw new MastraError({
                  category: ErrorCategory.USER,
                  domain: ErrorDomain.MASTRA_WORKFLOW,
                  id: 'PROCESSOR_MISSING_MESSAGE_LIST',
                  text: `Processor ${processor.id} requires messageList or messages for processOutputStep phase`,
                });
              }

              // Extract messageList after null check for proper type narrowing
              const checkedMessageList = passThrough.messageList;

              // Create source checker before processing to preserve message sources
              const idsBeforeProcessing = (messages as MastraDBMessage[]).map(m => m.id);
              const check = checkedMessageList.makeMessageSourceChecker();

              const defaultUsage: LanguageModelUsage = {
                inputTokens: undefined,
                outputTokens: undefined,
                totalTokens: undefined,
              };
              const result = await processor.processOutputStep({
                ...baseContext,
                messages: messages as MastraDBMessage[],
                messageList: checkedMessageList,
                stepNumber: stepNumber ?? 0,
                finishReason,
                providerMetadata: providerMetadata as ProviderMetadata | undefined,
                toolCalls: toolCalls as any,
                text,
                usage: (usage as LanguageModelUsage) ?? defaultUsage,
                systemMessages: (systemMessages ?? []) as CoreMessage[],
                steps: steps ?? [],
              });

              if (result instanceof MessageList) {
                // Validate same instance
                if (result !== checkedMessageList) {
                  throw new MastraError({
                    category: ErrorCategory.USER,
                    domain: ErrorDomain.MASTRA_WORKFLOW,
                    id: 'PROCESSOR_RETURNED_EXTERNAL_MESSAGE_LIST',
                    text: `Processor ${processor.id} returned a MessageList instance other than the one passed in. Use the messageList argument instead.`,
                  });
                }
                return {
                  ...passThrough,
                  messages: result.get.all.db(),
                  systemMessages: result.getSystemMessages(),
                };
              } else if (Array.isArray(result)) {
                // Processor returned an array of messages
                ProcessorRunner.applyMessagesToMessageList(
                  result as MastraDBMessage[],
                  checkedMessageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                return { ...passThrough, messages: result };
              } else if (result && 'messages' in result && 'systemMessages' in result) {
                // Processor returned { messages, systemMessages }
                const typedResult = result as { messages: MastraDBMessage[]; systemMessages: CoreMessage[] };
                ProcessorRunner.applyMessagesToMessageList(
                  typedResult.messages,
                  checkedMessageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                checkedMessageList.replaceAllSystemMessages(typedResult.systemMessages);
                return {
                  ...passThrough,
                  messages: typedResult.messages,
                  systemMessages: checkedMessageList.getSystemMessages(),
                };
              }
              return { ...passThrough, messages };
            }
            return { ...passThrough, messages };
          }

          case 'toolResult': {
            if (processor.processToolResult) {
              if (!passThrough.messageList) {
                throw new MastraError({
                  category: ErrorCategory.USER,
                  domain: ErrorDomain.MASTRA_WORKFLOW,
                  id: 'PROCESSOR_MISSING_MESSAGE_LIST',
                  text: `Processor ${processor.id} requires messageList or messages for processToolResult phase`,
                });
              }

              const checkedMessageList = passThrough.messageList;
              const idsBeforeProcessing = (messages as MastraDBMessage[]).map(m => m.id);
              const check = checkedMessageList.makeMessageSourceChecker();

              const result = await processor.processToolResult({
                ...baseContext,
                messages: messages as MastraDBMessage[],
                messageList: checkedMessageList,
                stepNumber: stepNumber ?? 0,
                toolName: toolName ?? '',
                toolCallId: toolCallId ?? '',
                args: toolCallArgs,
                result: toolResultValue,
                // The mapping an earlier processor committed, not the original.
                modelOutput: latestProcessedModelOutput(checkedMessageList, toolCallId ?? '', modelOutput),
                providerExecuted,
                systemMessages: (systemMessages ?? []) as CoreMessage[],
                steps: steps ?? [],
              });

              if (result instanceof MessageList) {
                if (result !== checkedMessageList) {
                  throw new MastraError({
                    category: ErrorCategory.USER,
                    domain: ErrorDomain.MASTRA_WORKFLOW,
                    id: 'PROCESSOR_RETURNED_EXTERNAL_MESSAGE_LIST',
                    text: `Processor ${processor.id} returned a MessageList instance other than the one passed in. Use the messageList argument instead.`,
                  });
                }
                return {
                  ...passThrough,
                  messages: result.get.all.db(),
                  systemMessages: result.getAllSystemMessages(),
                };
              } else if (Array.isArray(result)) {
                ProcessorRunner.applyMessagesToMessageList(
                  result as MastraDBMessage[],
                  checkedMessageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                return { ...passThrough, messages: result };
              } else if (result && 'messages' in result && 'systemMessages' in result) {
                const typedResult = result as { messages: MastraDBMessage[]; systemMessages: CoreMessage[] };
                ProcessorRunner.applyMessagesToMessageList(
                  typedResult.messages,
                  checkedMessageList,
                  idsBeforeProcessing,
                  check,
                  'response',
                );
                checkedMessageList.replaceAllSystemMessages(typedResult.systemMessages);
                return {
                  ...passThrough,
                  messages: typedResult.messages,
                  systemMessages: typedResult.systemMessages,
                };
              }
              return { ...passThrough, messages };
            }
            return { ...passThrough, messages };
          }

          default:
            return { ...passThrough, messages };
        }
      });
    },
    component: 'PROCESSOR',
  } satisfies Step<
    `processor:${TProcessorId}`,
    unknown,
    InferStandardSchemaOutput<typeof ProcessorStepInputSchema>,
    InferStandardSchemaOutput<typeof ProcessorStepOutputSchema>,
    unknown,
    unknown,
    DefaultEngineType
  > & { providesSkillDiscovery?: Processor['providesSkillDiscovery']; processorId: TProcessorId };

  const toolProvider = processor as ProcessorLoadedToolsProvider;
  if (typeof toolProvider.getLoadedToolsForRequestContext === 'function') {
    (step as ProcessorLoadedToolsProvider).getLoadedToolsForRequestContext =
      toolProvider.getLoadedToolsForRequestContext.bind(processor);
  }

  return step;
}

export function cloneStep<TStepId extends string>(
  step: Step<string, any, any, any, any, any, DefaultEngineType>,
  opts: { id: TStepId },
): Step<TStepId, any, any, any, any, any, DefaultEngineType> {
  return {
    id: opts.id,
    description: step.description,
    inputSchema: step.inputSchema,
    outputSchema: step.outputSchema,
    suspendSchema: step.suspendSchema,
    resumeSchema: step.resumeSchema,
    stateSchema: step.stateSchema,
    execute: step.execute,
    retries: step.retries,
    scorers: step.scorers,
    component: step.component,
    metadata: step.metadata,
    processorId: step.processorId,
  };
}

/**
 * Type guard to check if an object is a Processor.
 * A Processor must have an 'id' property and at least one processor method.
 */
export function isProcessor(obj: unknown): obj is Processor {
  if (
    obj === null ||
    typeof obj !== 'object' ||
    !('id' in obj) ||
    typeof (obj as Record<string, unknown>).id !== 'string' ||
    isAgentOrTool(obj)
  ) {
    return false;
  }
  const rec = obj as Record<string, unknown>;
  return (
    typeof rec.processInput === 'function' ||
    typeof rec.processInputStep === 'function' ||
    typeof rec.processOutputStream === 'function' ||
    typeof rec.processOutputResult === 'function' ||
    typeof rec.processOutputStep === 'function' ||
    typeof rec.processToolResult === 'function' ||
    typeof rec.processAPIError === 'function' ||
    typeof rec.computeStateSignal === 'function'
  );
}

/**
 * A Workflow with all type parameters erased.
 * Use this instead of manually specifying `Workflow<any, any, ...>` so that
 * adding or removing type parameters only requires updating one place.
 */
export type AnyWorkflow = Workflow<any, any, any, any, any, any, any, any, any>;

type ReplaceRunInputData<TArgs, TRawInput> = TArgs extends object
  ? Omit<TArgs, 'inputData'> & { inputData?: TRawInput }
  : TArgs;

/** A workflow run whose public entrypoints accept pre-validation schema input. */
export type RunWithRawInput<
  TEngineType,
  TSteps extends Step<string, any, any, any, any, any, TEngineType, any>[],
  TState,
  TInput,
  TOutput,
  TRequestContext extends Record<string, any> | unknown,
  TRawInput,
  TStorageVersion extends 1 | 2 = any,
> = [TInput, TRawInput] extends [TRawInput, TInput]
  ? Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>
  : Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion> & {
      start(
        args: ReplaceRunInputData<
          Parameters<Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>['start']>[0],
          TRawInput
        >,
      ): ReturnType<Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>['start']>;
      startAsync(
        args: ReplaceRunInputData<
          Parameters<
            Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>['startAsync']
          >[0],
          TRawInput
        >,
      ): ReturnType<Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>['startAsync']>;
      streamLegacy(
        args?: ReplaceRunInputData<
          NonNullable<
            Parameters<
              Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>['streamLegacy']
            >[0]
          >,
          TRawInput
        >,
      ): ReturnType<
        Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>['streamLegacy']
      >;
      stream(
        args: ReplaceRunInputData<
          Parameters<Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>['stream']>[0],
          TRawInput
        >,
      ): ReturnType<Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>['stream']>;
    };

/**
 * Compile-time guard for the declarative `.agent()` builder. Agent steps require a
 * `{ prompt: string }` input. When the previous step output `TPrev` is assignable to
 * that, this resolves to `unknown` (a no-op intersection); otherwise it resolves to a
 * branded object the passed agent can't satisfy, surfacing a readable error on the
 * argument that names the expected input.
 *
 * `[any] extends [...]` is `true` => `unknown`, so a `.map()` returning `any` stays a
 * deliberate escape hatch. A `unknown`/mismatched prev output errors. The tuple wrap
 * prevents distribution over union prev-output types.
 */
type RequireAgentInput<TPrev> = [TPrev] extends [{ prompt: string }]
  ? unknown
  : {
      readonly __chainError: 'Previous step output must be assignable to { prompt: string }';
      readonly expectedInput: { prompt: string };
      readonly receivedPrevOutput: TPrev;
    };

/**
 * Expected shape of one step passed to `.parallel()`. Distributes over unions so a
 * non-tuple array of different steps is checked step by step. Input follows the
 * `.then()` rule: the previous output only has to satisfy the step's input.
 */
type ParallelStepCheck<TStep, TState, TPrevSchema, TEngineType, TRequestContext> =
  TStep extends Step<
    string,
    infer S,
    infer TStepInput,
    infer O,
    any, // Don't infer TResume - causes issues with heterogeneous tuples
    any, // Don't infer TSuspend - causes issues with heterogeneous tuples
    TEngineType,
    infer TStepRC
  >
    ? Step<
        string,
        SubsetOf<S, TState>,
        TPrevSchema extends TStepInput ? TStepInput : TPrevSchema,
        O,
        any,
        any,
        TEngineType,
        // Allow steps that don't declare a requestContextSchema (TStepRC=unknown) or that
        // declare one matching the workflow's TRequestContext. Mismatched schemas error.
        unknown extends TStepRC ? unknown : TRequestContext
      >
    : `Error: Expected Step with state schema that is a subset of workflow state`;

export class Workflow<
  TEngineType = DefaultEngineType,
  TSteps extends Step<string, any, any, any, any, any, TEngineType, any>[] = Step<
    string,
    unknown,
    unknown,
    unknown,
    unknown,
    unknown,
    TEngineType
  >[],
  TWorkflowId extends string = string,
  TState = unknown,
  TInput = unknown,
  TOutput = unknown,
  TPrevSchema = TInput,
  TRequestContext extends Record<string, any> | unknown = unknown,
  TStorageVersion extends 1 | 2 = any,
  TRawInput = TInput,
>
  extends MastraBase
  implements Step<TWorkflowId, TState, TInput, TOutput | undefined, any, any, DefaultEngineType, TRequestContext>
{
  public id: TWorkflowId;
  public description?: string | undefined;
  public metadata?: Record<string, unknown> | undefined;
  public inputSchema: StandardSchemaWithJSON<TInput>;
  public outputSchema: StandardSchemaWithJSON<TOutput>;
  public stateSchema?: StandardSchemaWithJSON<TState>;
  public requestContextSchema?: StandardSchemaWithJSON<TRequestContext>;
  public steps: Record<string, StepWithComponent>;
  public stepDefs?: TSteps;
  public engineType: WorkflowEngineType = 'default';
  /** Type of workflow - 'processor' for processor workflows, 'default' otherwise */
  public type: WorkflowType = 'default';
  /** Where this workflow came from: 'code' for statically registered workflows, 'dynamic' for workflows rehydrated from storage. Set by rehydrateWorkflow; defaults to 'code'. */
  public origin: 'code' | 'dynamic' = 'code';
  public isInternal = false;
  /** Handed from execute() to the createRun() call right after it; see createRun. */
  #nestedRun?: {
    /** The parent run's storage version, which a new nested run takes. */
    storageVersion: 1 | 2;
    /**
     * Set when execute() may start the nested run: on a start, and on a restart, which starts it
     * when it wasn't stored before. Unset on a resume.
     */
    start?: { input: TInput; state: TState; inheritedState?: StateBase };
    /** The ended run stored under the same id, which this new run's first snapshot replaces. */
    replaces?: WorkflowRunHeader;
    /** Set by createRun() when it saved the run's first snapshot: the run wasn't stored before. */
    inserted?: boolean;
  };
  public committed: boolean = false;
  protected stepFlow: StepFlowEntry<TEngineType>[];
  protected serializedStepFlow: SerializedStepFlowEntry[];
  protected executionEngine: ExecutionEngine;

  /**
   * @internal For run-scoped agent loops only. Overrides the parent saved on
   * suspension without changing live tracing. Ordinary workflows derive it
   * from their execution span instead.
   */
  __setResumeTracingContext(context: WorkflowStateTracingContext | undefined): void {
    this.executionEngine.options = { ...this.executionEngine.options, resumeTracingContext: context };
  }

  /**
   * @internal Currently set by normal agent loops. Evented persistence also
   * honors it for engine parity: changing engines must not change the saved parent.
   */
  __getResumeTracingContext(): WorkflowStateTracingContext | undefined {
    return this.executionEngine.options.resumeTracingContext;
  }
  protected executionGraph: ExecutionGraph;
  #options: Omit<WorkflowOptions<TStorageVersion>, 'shouldPersistSnapshot' | 'validateInputs'> &
    Required<Pick<WorkflowOptions<TStorageVersion>, 'shouldPersistSnapshot' | 'validateInputs'>>;
  public retryConfig: {
    attempts?: number;
    delay?: number;
  };

  #mastra?: Mastra;

  #runs: Map<string, Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>> = new Map();

  /**
   * Runs evicted from `#runs`, held weakly: while a caller still holds one, reopening its run id
   * returns that same instance, so one run id never has two live instances in this process.
   */
  #evictedRuns = new Map<
    string,
    WeakRef<Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>>
  >();

  /**
   * Forgets an evicted run once nobody holds it. Its persistence override goes with it: a later
   * reopen builds a new instance from storage and options, as a reopen in a new process would.
   */
  // Some runtimes, such as Cloudflare Workers with a compatibility date before 2025-05-05, provide neither
  // WeakRef nor FinalizationRegistry. There, a suspended run stays strongly cached until it finishes or is
  // forgotten, as before eviction existed; every other path is unchanged.
  #forgetEvictedRun =
    typeof FinalizationRegistry === 'function' && typeof WeakRef === 'function'
      ? new FinalizationRegistry<{ runId: string; ref: WeakRef<object> }>(({ runId, ref }) => {
          if (this.#evictedRuns.get(runId) !== ref) return;
          this.#evictedRuns.delete(runId);
          if (!this.#runs.has(runId)) this.executionEngine.clearRunPersistenceOverride(runId);
        })
      : undefined;

  /** Reopens of a run id in flight, so concurrent reopens resolve to one instance. */
  #runOpenings = new Map<string, Promise<void>>();

  /** The instance of `runId` live in this process: cached, or evicted but still held by a caller. */
  protected liveRun(runId: string) {
    return this.#runs.get(runId) ?? this.#evictedRuns.get(runId)?.deref();
  }

  /**
   * Runs `open` once every earlier open of the same run id settled, so an open that finds no live
   * instance builds the one instance later opens reuse.
   */
  protected openRunOnce<T>(runId: string, open: () => Promise<T>): Promise<T> {
    const earlier = this.#runOpenings.get(runId);
    const opening = earlier ? earlier.then(open) : open();
    const settled = opening.then(
      () => {},
      () => {},
    );
    this.#runOpenings.set(runId, settled);
    void settled.then(() => {
      if (this.#runOpenings.get(runId) === settled) this.#runOpenings.delete(runId);
    });
    return opening;
  }

  /** Makes `run` the cached instance of its run id. */
  protected cacheRun(run: Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>) {
    this.#runs.set(run.runId, run);
    this.#evictedRuns.delete(run.runId);
  }

  /**
   * The cache hooks a new run instance gets: `cleanup` drops it once finished and runs `onFinished`;
   * `registration` evicts it to a weak hold while suspended and re-caches it when it executes again.
   * Each acts only while `getRun()` is the run id's live instance.
   */
  protected runCacheHooks(
    runId: string,
    getRun: () => Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>,
    onFinished?: () => void,
  ): { cleanup: () => void; registration: RunRegistration } {
    return {
      cleanup: () => {
        const run = getRun();
        if (this.#evictedRuns.get(runId)?.deref() === run) this.#evictedRuns.delete(runId);
        const live = this.liveRun(runId);
        if (live && live !== run) return;
        this.#runs.delete(runId);
        onFinished?.();
      },
      registration: {
        // Unlike cleanup, eviction keeps the run's persistence override: the run is not finished,
        // and a later resume of it must persist under the same policy.
        evict: () => {
          const forgetEvictedRun = this.#forgetEvictedRun;
          if (!forgetEvictedRun) return;
          const run = getRun();
          if (this.#runs.get(runId) !== run) return;
          this.#runs.delete(runId);
          const ref = new WeakRef(run);
          this.#evictedRuns.set(runId, ref);
          forgetEvictedRun.register(run, { runId, ref });
        },
        reattach: () => {
          const run = getRun();
          const live = this.liveRun(runId);
          if ((live && live !== run) || this.#forgottenRuns.has(run)) return;
          this.cacheRun(run);
        },
      },
    };
  }

  /** Instances dropped by {@link forgetRun}: a handle still held must not cache itself again. */
  #forgottenRuns = new WeakSet<object>();

  /** Drops this process's instance of a run, cached or held. */
  protected forgetRun(runId: string) {
    const live = this.liveRun(runId);
    if (live) this.#forgottenRuns.add(live);
    this.#runs.delete(runId);
    this.#evictedRuns.delete(runId);
    this.executionEngine.clearRunPersistenceOverride(runId);
  }

  /**
   * Drops this process's instance of a run whose stored rows were removed, so a later run may take its id.
   * @internal
   */
  __forgetRun(runId: string) {
    this.forgetRun(runId);
  }

  #schedules: WorkflowScheduleConfig[];

  constructor({
    mastra,
    id,
    inputSchema,
    outputSchema,
    stateSchema,
    requestContextSchema,
    description,
    metadata,
    executionEngine,
    retryConfig,
    steps,
    options = {},
    type,
    schedule,
  }: WorkflowConfig<TWorkflowId, TState, TInput, TOutput, TSteps, TRequestContext, TStorageVersion>) {
    super({ name: id, component: RegisteredLogger.WORKFLOW });
    // Stored type-erased: the scheduler reads these as plain records.
    const schedules = (!schedule ? [] : Array.isArray(schedule) ? schedule : [schedule]) as WorkflowScheduleConfig[];
    if (Array.isArray(schedule)) {
      const seenIds = new Set<string>();
      for (const entry of schedules) {
        if (!entry.id) {
          throw new Error(
            `Workflow "${id}" declares an array of schedules but one entry is missing the required \`id\` field. Every entry in a schedule array must have a unique stable id.`,
          );
        }
        if (seenIds.has(entry.id)) {
          throw new Error(`Workflow "${id}" declares duplicate schedule id "${entry.id}".`);
        }
        seenIds.add(entry.id);
      }
    }
    for (const entry of schedules) {
      // Declarative schedules are re-validated on every boot, so a `runAt`
      // or `endAt` that has already passed must not break construction.
      validateScheduleTiming(entry, { requireFuture: false });
    }
    this.#schedules = schedules.map(cfg => ({ ...cfg }));
    this.id = id;
    this.description = description;
    this.metadata = metadata;
    this.inputSchema = inputSchema ? toStandardSchema(inputSchema) : inputSchema;
    this.outputSchema = outputSchema ? toStandardSchema(outputSchema) : outputSchema;
    this.stateSchema = stateSchema ? toStandardSchema(stateSchema) : undefined;
    this.requestContextSchema = requestContextSchema ? toStandardSchema(requestContextSchema) : undefined;
    this.retryConfig = retryConfig ?? { attempts: 0, delay: 0 };
    this.executionGraph = this.buildExecutionGraph();
    this.stepFlow = [];
    this.serializedStepFlow = [];
    this.#mastra = mastra;
    this.steps = {};
    this.stepDefs = steps;
    this.type = type ?? 'default';
    this.#options = {
      validateInputs: options.validateInputs ?? true,
      executionMode: options.executionMode ?? 'durable',
      emitStepEvents: options.emitStepEvents ?? true,
      // Processor workflows carry live process-local values such as MessageList,
      // AbortSignal, and processor-state Maps. They are transient and cannot be
      // resumed safely from a JSON snapshot unless a caller explicitly supplies
      // a different persistence policy. Transient execution is decided per run
      // in createRun(), so explicit and custom-generated IDs can fall back to
      // this configured policy.
      shouldPersistSnapshot: options.shouldPersistSnapshot ?? (this.type === 'processor' ? () => false : () => true),
      evaluatePersistencePredicateBeforeDurableOperation: options.evaluatePersistencePredicateBeforeDurableOperation,
      allowUnclaimedResumes: options.allowUnclaimedResumes,
      parentRetiresResumedRun: options.parentRetiresResumedRun,
      persistResumeClaim: options.persistResumeClaim,
      localCancellationOnly: options.localCancellationOnly,
      isOwnershipLostError: options.isOwnershipLostError,
      isForeignExecution: options.isForeignExecution,
      persistedRequestContext: options.persistedRequestContext,
      watchExecutionLoss: options.watchExecutionLoss,
      pruneSnapshot: options.pruneSnapshot,
      storageVersion: options.storageVersion,
      autoStorageVersion: options.autoStorageVersion,
      tracingPolicy: options.tracingPolicy,
      onStart: options.onStart,
      onFinish: options.onFinish,
      onError: options.onError,
      sharePubsub: options.sharePubsub,
      autoRestartActiveRuns: options.autoRestartActiveRuns,
      leaseTtlMs: options.leaseTtlMs,
      publishNestedFinish: options.publishNestedFinish,
      onSuspendPersisted: options.onSuspendPersisted,
    };

    if (!executionEngine) {
      // TODO: this should be configured using the Mastra class instance that's passed in
      this.executionEngine = new DefaultExecutionEngine({
        mastra: this.#mastra,
        options: this.#options,
      });
    } else {
      this.executionEngine = executionEngine;
    }

    this.engineType = 'default';

    this.#runs = new Map();
  }

  get runs() {
    return this.#runs;
  }

  get mastra() {
    return this.#mastra;
  }

  get options() {
    return this.#options;
  }

  /**
   * Returns the cron schedule configurations declared on this workflow as a
   * normalized array. Used by the Mastra scheduler to register declarative
   * schedules at boot. Returns an empty array when no schedule is declared.
   */
  getScheduleConfigs(): WorkflowScheduleConfig[] {
    return this.#schedules.map(cfg => ({ ...cfg }));
  }

  __registerMastra(mastra: Mastra) {
    // Checked here rather than in the constructor: other engines set engineType after super().
    if (this.#options.storageVersion === 2 && this.engineType !== 'default' && this.engineType !== 'evented') {
      throw new MastraError({
        id: 'WORKFLOW_STORAGE_V2_UNSUPPORTED_ENGINE',
        domain: ErrorDomain.MASTRA_WORKFLOW,
        category: ErrorCategory.USER,
        text: `Workflow "${this.id}" sets storageVersion: 2, which the ${this.engineType} engine doesn't support yet. Use the default or evented engine, or storageVersion: 1.`,
      });
    }
    this.#mastra = mastra;
    this.executionEngine.__registerMastra(mastra);
  }

  __markInternal() {
    this.isInternal = true;
    // Nested workflows of an internal workflow are its own plumbing (e.g. the
    // background-task attempt body, the agentic loop iteration), not resources
    // end users are granted access to.
    for (const step of Object.values(this.steps)) {
      if (step instanceof Workflow && !step.isInternal) {
        step.__markInternal();
      }
    }
  }

  __registerPrimitives(p: MastraPrimitives) {
    if (p.logger) {
      this.__setLogger(p.logger);
    }
  }

  __setLogger(logger: IMastraLogger) {
    super.__setLogger(logger);
    this.executionEngine.__setLogger(logger);
  }

  setStepFlow(stepFlow: StepFlowEntry<TEngineType>[]) {
    this.stepFlow = stepFlow;
  }

  /**
   * @internal Rehydration-only (workflows/dynamic). Appends a fully-built
   * graph entry without laundering it through the live-`Step` builder
   * overloads: rehydration already holds the declarative entry it parsed from
   * storage, so wrapping it in a fake `Step` just so the builder can sniff it
   * back into the same entry would lose data (options, ids) and lie to the
   * type system. Mirrors the bookkeeping the public builder methods do:
   * pushes the live + serialized entries and registers inner steps in
   * `this.steps`.
   */
  __pushStepFlowEntry(live: StepFlowEntry<TEngineType>, serialized: SerializedStepFlowEntry): void {
    this.stepFlow.push(live);
    this.serializedStepFlow.push(serialized);
    const register = (entry: SingleStepEntry<TEngineType>) => {
      switch (entry.type) {
        case 'step':
          this.steps[entry.step.id] = entry.step as any;
          return;
        case 'agent':
          // Same lightweight handle the by-id `.agent()` builder registers.
          this.steps[entry.id] = { id: entry.id, component: 'AGENT' } as any;
          return;
        case 'tool':
          this.steps[entry.id] = { id: entry.id, component: 'TOOL' } as any;
          return;
        case 'classifier':
          this.steps[entry.id] = { id: entry.id, component: 'CLASSIFIER' } as any;
          return;
        case 'mapping':
          this.steps[entry.id] = createMappingStep(entry.id, entry.mapConfig as MappingConfig) as any;
          break;
      }
    };
    switch (live.type) {
      case 'parallel':
      case 'conditional':
        live.steps.forEach(register);
        return;
      case 'loop':
      case 'foreach':
        register(live.step);
        return;
      case 'step':
      case 'agent':
      case 'tool':
      case 'classifier':
      case 'mapping':
        register(live);
        return;
      case 'sleep':
      case 'sleepUntil':
        // Same no-op placeholder the sleep/sleepUntil builder methods register,
        // including the entry's display fields so steps/allSteps stay in sync.
        this.steps[live.id] = createStep({
          id: live.id,
          description: live.description,
          metadata: live.metadata,
          inputSchema: z.object({}),
          outputSchema: z.object({}),
          execute: async () => ({}),
        });
        break;
      default:
        break;
    }
  }

  /**
   * Adds a step to the workflow
   * @param step The step to add to the workflow
   * @returns The workflow instance for chaining
   *
   * The step's inputSchema must be satisfied by the previous step's output (or workflow input for first step).
   * This means: TPrevSchema must be assignable to TStepInput
   */
  then<TStepId extends string, TStepState, TStepInput, TSchemaOut>(
    step: Step<
      TStepId,
      // Allow steps with any/unknown state, or steps whose state is a subset of workflow state
      unknown extends TStepState ? TStepState : SubsetOf<TStepState, TState>,
      // Check: previous output (TPrevSchema) must satisfy step's input requirements (TStepInput)
      // If TPrevSchema can be assigned to TStepInput, allow it. Otherwise show expected type.
      TPrevSchema extends TStepInput ? TStepInput : TPrevSchema,
      TSchemaOut,
      any,
      any,
      TEngineType,
      any
    >,
  ) {
    this.stepFlow.push(toSingleStepEntry(step as StepWithRefMetadata));
    this.serializedStepFlow.push(toSerializedSingleStepEntry(step as StepWithRefMetadata));
    this.steps[step.id] = step;
    return this as unknown as Workflow<
      TEngineType,
      TSteps,
      TWorkflowId,
      TState,
      TInput,
      TOutput,
      TSchemaOut,
      TRequestContext,
      TStorageVersion,
      TRawInput
    >;
  }

  /** Adds a configured classifier as a declarative workflow step. */
  classifier<const QUESTIONS extends ClassifierQuestions>(
    classifier: Classifier<QUESTIONS>,
    options?: ClassifierStepOptions<TPrevSchema>,
    stepOptions?: { id?: string },
  ): Workflow<
    TEngineType,
    TSteps,
    TWorkflowId,
    TState,
    TInput,
    TOutput,
    ClassifierStepOutput<QUESTIONS>,
    TRequestContext,
    TStorageVersion,
    TRawInput
  >;
  classifier<const QUESTIONS extends ClassifierQuestions = ClassifierQuestions>(
    classifierId: string,
    options?: ClassifierStepOptions<TPrevSchema>,
    stepOptions?: { id?: string },
  ): Workflow<
    TEngineType,
    TSteps,
    TWorkflowId,
    TState,
    TInput,
    TOutput,
    ClassifierStepOutput<QUESTIONS>,
    TRequestContext,
    TStorageVersion,
    TRawInput
  >;
  classifier(
    classifierOrId: Classifier<any> | string,
    options?: ClassifierStepOptions<any>,
    stepOptions?: { id?: string },
  ): any {
    const isId = typeof classifierOrId === 'string';
    const classifierId = isId ? classifierOrId : classifierOrId.id;
    const id = stepOptions?.id ?? options?.id ?? classifierId;
    const entry = {
      type: 'classifier' as const,
      id,
      classifierId,
      classifier: isId ? undefined : classifierOrId,
      options,
    };
    this.stepFlow.push(entry as any);
    this.serializedStepFlow.push({
      type: 'classifier',
      id,
      classifierId,
      ...serializeClassifierStepFields(options),
    });
    this.steps[id] = isId
      ? ({ id, component: 'CLASSIFIER' } as any)
      : ({ ...createStepFromClassifier(classifierOrId, { ...options, id }), id } as any);
    return this as any;
  }

  /**
   * Adds an agent as a declarative `{ type: 'agent' }` step to the workflow.
   *
   * The step output is the agent's structured output (when `structuredOutput` is
   * provided) or `{ text: string }` otherwise.
   */
  agent<TStepId extends string>(
    // The previous step output (TPrevSchema) must satisfy the agent step input
    // `{ prompt: string }`; otherwise the guard makes this argument unsatisfiable.
    agent: (SubAgent<TStepId, any> | Agent<TStepId, any>) & RequireAgentInput<TPrevSchema>,
    options?: Omit<AgentStepOptions<{ text: string }>, 'structuredOutput'> & {
      structuredOutput?: never;
      retries?: number;
      scorers?: DynamicArgument<MastraScorers>;
      metadata?: StepMetadata;
    },
    stepOptions?: { id?: string },
  ): Workflow<
    TEngineType,
    TSteps,
    TWorkflowId,
    TState,
    TInput,
    TOutput,
    { text: string },
    TRequestContext,
    TStorageVersion,
    TRawInput
  >;
  agent<TStepId extends string, TStepOutput>(
    agent: (SubAgent<TStepId, any> | Agent<TStepId, any>) & RequireAgentInput<TPrevSchema>,
    options: Omit<AgentStepOptions<TStepOutput>, 'structuredOutput'> & {
      structuredOutput: { schema: PublicSchema<TStepOutput> };
      retries?: number;
      scorers?: DynamicArgument<MastraScorers>;
      metadata?: StepMetadata;
    },
    stepOptions?: { id?: string },
  ): Workflow<
    TEngineType,
    TSteps,
    TWorkflowId,
    TState,
    TInput,
    TOutput,
    TStepOutput,
    TRequestContext,
    TStorageVersion,
    TRawInput
  >;
  agent(
    agentId: string & RequireAgentInput<TPrevSchema>,
    options?: AgentStepOptions<any> & {
      retries?: number;
      scorers?: DynamicArgument<MastraScorers>;
      metadata?: StepMetadata;
    },
    stepOptions?: { id?: string },
  ): Workflow<
    TEngineType,
    TSteps,
    TWorkflowId,
    TState,
    TInput,
    TOutput,
    { text: string },
    TRequestContext,
    TStorageVersion,
    TRawInput
  >;
  agent(agentOrId: any, options?: any, stepOptions?: { id?: string }): any {
    const isId = typeof agentOrId === 'string';
    const agentId = isId ? agentOrId : agentOrId.id;
    const id = stepOptions?.id || agentId;
    this.stepFlow.push({ type: 'agent', id, agentId, agent: isId ? undefined : agentOrId, options });
    this.serializedStepFlow.push({
      type: 'agent',
      id,
      agentId,
      description: isId ? undefined : agentOrId.getDescription?.(),
      ...serializeAgentStepFields(options),
    });
    this.steps[id] = isId
      ? ({ id, component: 'AGENT' } as any)
      : ({ ...createStepFromAgent(agentOrId, options), id } as any);
    return this as any;
  }

  /**
   * Adds a tool as a declarative `{ type: 'tool' }` step to the workflow.
   *
   * The step output type is the tool's `outputSchema` type; the input it accepts
   * is the tool's `inputSchema` type.
   */
  tool<
    TSchemaIn,
    TSchemaOut,
    TSuspend,
    TResume,
    TContext extends ToolExecutionContext<TSuspend, TResume, any>,
    TId extends string,
    TToolRC extends Record<string, any> | unknown = unknown,
  >(
    // The previous step output (TPrevSchema) must satisfy the tool's input (TSchemaIn).
    // On a mismatch the input slot resolves to TPrevSchema, making the passed tool
    // unassignable so the call errors — same mechanics as `.then`.
    tool: Tool<
      TPrevSchema extends TSchemaIn ? TSchemaIn : TPrevSchema,
      TSchemaOut,
      TSuspend,
      TResume,
      TContext,
      TId,
      TToolRC
    >,
    options?: { retries?: number; scorers?: DynamicArgument<MastraScorers>; metadata?: StepMetadata },
    stepOptions?: { id?: string },
  ): Workflow<
    TEngineType,
    TSteps,
    TWorkflowId,
    TState,
    TInput,
    TOutput,
    TSchemaOut,
    TRequestContext,
    TStorageVersion,
    TRawInput
  >;
  tool(
    toolId: string,
    options?: { retries?: number; scorers?: DynamicArgument<MastraScorers>; metadata?: StepMetadata },
    stepOptions?: { id?: string },
  ): Workflow<
    TEngineType,
    TSteps,
    TWorkflowId,
    TState,
    TInput,
    TOutput,
    unknown,
    TRequestContext,
    TStorageVersion,
    TRawInput
  >;
  tool(toolOrId: any, options?: any, stepOptions?: { id?: string }): any {
    const isId = typeof toolOrId === 'string';
    const toolId = isId ? toolOrId : toolOrId.id;
    const id = stepOptions?.id || toolId;
    this.stepFlow.push({ type: 'tool', id, toolId, tool: isId ? undefined : toolOrId, options });
    this.serializedStepFlow.push({
      type: 'tool',
      id,
      toolId,
      description: isId ? undefined : toolOrId.description,
      ...serializeToolStepFields(options),
    });
    this.steps[id] = isId
      ? ({ id, component: 'TOOL' } as any)
      : ({ ...createStepFromTool(toolOrId, options), id } as any);
    return this as any;
  }

  // Sleep ids are recorded in snapshots, so a restart or time travel in another
  // process must derive the same id: use the ordinal of this entry among the
  // workflow's sleeps (`sleep` and `sleepUntil` share the prefix, so they share
  // one count), as `map()` does, unless a custom id generator is configured.
  #defaultSleepId(stepType: 'sleep' | 'sleep-until'): string {
    if (this.#mastra?.getIdGenerator()) {
      return `sleep_${this.#mastra.generateId({ idType: 'step', source: 'workflow', entityId: this.id, stepType })}`;
    }
    let ordinal = this.stepFlow.filter(entry => entry.type === 'sleep' || entry.type === 'sleepUntil').length;
    while (`sleep_${this.id}_${ordinal}` in this.steps) {
      ordinal++;
    }
    return `sleep_${this.id}_${ordinal}`;
  }

  /**
   * Adds a sleep step to the workflow
   * @param duration The duration to sleep for
   * @param options Optional stable `id`, `description`, and `metadata` for the entry
   * @returns The workflow instance for chaining
   */
  sleep(
    duration: number | ExecuteFunction<TState, TPrevSchema, number, any, any, TEngineType>,
    options?: StepFlowEntryOptions,
  ) {
    const id = options?.id || this.#defaultSleepId('sleep');
    // Only the display fields: `id` is spelled explicitly from the normalized
    // value above, so a falsy caller id can never override the generated one.
    const displayFields = toEntryOptionFields({ description: options?.description, metadata: options?.metadata });

    const opts: StepFlowEntry<TEngineType> =
      typeof duration === 'function'
        ? { type: 'sleep', id, ...displayFields, fn: duration }
        : { type: 'sleep', id, ...displayFields, duration: duration as number };
    const serializedOpts: SerializedStepFlowEntry =
      typeof duration === 'function'
        ? { type: 'sleep', id, ...displayFields, fn: duration.toString() }
        : { type: 'sleep', id, ...displayFields, duration: duration as number };

    this.stepFlow.push(opts);
    this.serializedStepFlow.push(serializedOpts);
    this.steps[id] = createStep({
      id,
      description: options?.description,
      metadata: options?.metadata,
      inputSchema: z.object({}),
      outputSchema: z.object({}),
      execute: async () => {
        return {};
      },
    });
    return this as unknown as Workflow<
      TEngineType,
      TSteps,
      TWorkflowId,
      TState,
      TInput,
      TOutput,
      TPrevSchema,
      TRequestContext,
      TStorageVersion,
      TRawInput
    >;
  }

  /**
   * Adds a sleep until step to the workflow
   * @param date The date to sleep until
   * @param options Optional stable `id`, `description`, and `metadata` for the entry
   * @returns The workflow instance for chaining
   */
  sleepUntil(
    date: Date | ExecuteFunction<TState, TPrevSchema, Date, any, any, TEngineType>,
    options?: StepFlowEntryOptions,
  ) {
    const id = options?.id || this.#defaultSleepId('sleep-until');
    // Only the display fields: `id` is spelled explicitly from the normalized
    // value above, so a falsy caller id can never override the generated one.
    const displayFields = toEntryOptionFields({ description: options?.description, metadata: options?.metadata });
    const opts: StepFlowEntry<TEngineType> =
      typeof date === 'function'
        ? { type: 'sleepUntil', id, ...displayFields, fn: date }
        : { type: 'sleepUntil', id, ...displayFields, date: date as Date };
    const serializedOpts: SerializedStepFlowEntry =
      typeof date === 'function'
        ? { type: 'sleepUntil', id, ...displayFields, fn: date.toString() }
        : { type: 'sleepUntil', id, ...displayFields, date: date as Date };

    this.stepFlow.push(opts);
    this.serializedStepFlow.push(serializedOpts);
    this.steps[id] = createStep({
      id,
      description: options?.description,
      metadata: options?.metadata,
      inputSchema: z.object({}),
      outputSchema: z.object({}),
      execute: async () => {
        return {};
      },
    });
    return this as unknown as Workflow<
      TEngineType,
      TSteps,
      TWorkflowId,
      TState,
      TInput,
      TOutput,
      TPrevSchema,
      TRequestContext,
      TStorageVersion,
      TRawInput
    >;
  }

  /**
   * @deprecated waitForEvent has been removed. Please use suspend/resume instead.
   */
  waitForEvent<TStepState, TStepInputSchema extends TPrevSchema, TStepId extends string, TSchemaOut>(
    _event: string,
    _step: Step<TStepId, SubsetOf<TStepState, TState>, TStepInputSchema, TSchemaOut, any, any, TEngineType>,
    _opts?: {
      timeout?: number;
    },
  ) {
    throw new MastraError({
      id: 'WORKFLOW_WAIT_FOR_EVENT_REMOVED',
      domain: ErrorDomain.MASTRA_WORKFLOW,
      category: ErrorCategory.USER,
      text: 'waitForEvent has been removed. Please use suspend & resume flow instead. See https://mastra.ai/en/docs/workflows/suspend-and-resume for more details.',
    });
  }

  /**
   * Maps the previous step's output with a function. The function's return
   * type becomes the input the next step must accept.
   *
   * The parameter is spelled out instead of using `ExecuteFunction`, whose
   * output type also types `bail` in its params: inferring `TMapOutput` through
   * it resolves to `unknown`.
   */
  map<TMapOutput>(
    mappingConfig: (
      params: ExecuteFunctionParams<TState, TPrevSchema, any, any, any, TEngineType, TRequestContext>,
    ) => Promise<TMapOutput | InnerOutput> | TMapOutput | InnerOutput,
    stepOptions?: { id?: string | null; description?: string; metadata?: StepMetadata },
  ): Workflow<
    TEngineType,
    TSteps,
    TWorkflowId,
    TState,
    TInput,
    TOutput,
    TMapOutput,
    TRequestContext,
    TStorageVersion,
    TRawInput
  >;
  map(
    mappingConfig: {
      [k: string]:
        | {
            step:
              | Step<string, any, any, any, any, any, TEngineType, any>
              | Step<string, any, any, any, any, any, TEngineType, any>[];
            path: string;
          }
        | { value: any; schema: PublicSchema<any> }
        | {
            initData: Workflow<TEngineType, any, any, any, any, any, any>;
            path: string;
          }
        | {
            requestContextPath: string;
            schema: PublicSchema<any>;
          }
        /**
         * String template with `${<scope>.<path>}` placeholders. Resolved at
         * run time against the step's execution context.
         *
         * Scopes: `inputData`, `initData`, `state`, `requestContext`,
         * `stepResults.<stepId>`. Paths are dotted (`a.b.c`). Whitespace
         * inside placeholders is not allowed (`${ inputData.x }` errors at
         * workflow-definition time). Renders `null`/`undefined` as `''`;
         * throws on objects/arrays.
         */
        | { template: string }
        | DynamicMapping<TPrevSchema, any>;
    },
    stepOptions?: { id?: string | null; description?: string; metadata?: StepMetadata },
  ): Workflow<
    TEngineType,
    TSteps,
    TWorkflowId,
    TState,
    TInput,
    TOutput,
    any,
    TRequestContext,
    TStorageVersion,
    TRawInput
  >;
  map(
    mappingConfig:
      | {
          [k: string]:
            | {
                step:
                  | Step<string, any, any, any, any, any, TEngineType, any>
                  | Step<string, any, any, any, any, any, TEngineType, any>[];
                path: string;
              }
            | { value: any; schema: PublicSchema<any> }
            | {
                initData: Workflow<TEngineType, any, any, any, any, any, any>;
                path: string;
              }
            | {
                requestContextPath: string;
                schema: PublicSchema<any>;
              }
            /**
             * String template with `${<scope>.<path>}` placeholders. Resolved at
             * run time against the step's execution context.
             *
             * Scopes: `inputData`, `initData`, `state`, `requestContext`,
             * `stepResults.<stepId>`. Paths are dotted (`a.b.c`). Whitespace
             * inside placeholders is not allowed (`${ inputData.x }` errors at
             * workflow-definition time). Renders `null`/`undefined` as `''`;
             * throws on objects/arrays.
             */
            | { template: string }
            | DynamicMapping<TPrevSchema, any>;
        }
      | ((params: ExecuteFunctionParams<TState, TPrevSchema, any, any, any, TEngineType, TRequestContext>) => unknown),
    stepOptions?: { id?: string | null; description?: string; metadata?: StepMetadata },
  ): Workflow<
    TEngineType,
    TSteps,
    TWorkflowId,
    TState,
    TInput,
    TOutput,
    any,
    TRequestContext,
    TStorageVersion,
    TRawInput
  > {
    // Build a declarative `{ type: 'mapping' }` graph entry; the mapping logic is
    // interpreted at execution time by `createMappingStep`, not baked in here.
    // Mapping ids must be stable across process restarts: they are recorded in
    // workflow snapshots, and `timeTravel()` matches the live graph against those
    // recorded ids. Only defer to `generateId` when a CUSTOM id generator is
    // configured (the built-in default is `randomUUID()`, which would mint a
    // different id per build and break time travel across restarts). Otherwise
    // mint a deterministic id from the workflow id plus the ordinal of this
    // mapping entry within the step flow.
    // Skip ordinals whose id is already taken (an explicit `stepOptions.id` may
    // have claimed a `mapping_<workflowId>_<n>` name) so the fallback never
    // collides with an existing step.
    let mappingOrdinal = this.stepFlow.filter(entry => entry.type === 'mapping').length;
    while (`mapping_${this.id}_${mappingOrdinal}` in this.steps) {
      mappingOrdinal++;
    }
    const mappingId =
      stepOptions?.id ||
      (this.#mastra?.getIdGenerator()
        ? `mapping_${this.#mastra.generateId({ idType: 'step', source: 'workflow', entityId: this.id, stepType: 'mapping' })}`
        : `mapping_${this.id}_${mappingOrdinal}`);

    const truncate = (s: string) => (s.length > 1000 ? s.slice(0, 1000) + '...\n}' : s);

    // Fail-fast: validate every `{ template }` source at definition time so
    // malformed placeholders surface here, not at run time.
    if (typeof mappingConfig === 'object' && mappingConfig !== null) {
      for (const mapping of Object.values(mappingConfig)) {
        const m: any = mapping;
        if (m && typeof m.template === 'string') {
          validateTemplate(m.template);
        }
      }
    }

    const mappingDisplayFields = toEntryOptionFields({
      description: stepOptions?.description,
      metadata: stepOptions?.metadata,
    });

    if (typeof mappingConfig === 'function') {
      this.stepFlow.push({ type: 'mapping', id: mappingId, ...mappingDisplayFields, mapConfig: mappingConfig as any });
      this.serializedStepFlow.push({
        type: 'mapping',
        id: mappingId,
        generatedId: !stepOptions?.id,
        ...mappingDisplayFields,
        mapConfig: truncate(mappingConfig.toString()),
      });
      this.steps[mappingId] = createMappingStep(mappingId, mappingConfig as any) as any;
      return this as unknown as Workflow<
        TEngineType,
        TSteps,
        TWorkflowId,
        TState,
        TInput,
        TOutput,
        any,
        TRequestContext,
        TStorageVersion,
        TRawInput
      >;
    }

    const newMappingConfig: Record<string, any> = Object.entries(mappingConfig).reduce<Record<string, any>>(
      (a, [key, mapping]) => {
        const m: any = mapping;
        if (m.value !== undefined) {
          a[key] = m;
        } else if (m.fn !== undefined) {
          a[key] = {
            fn: m.fn.toString(),
            schema: m.schema,
          };
        } else if (m.requestContextPath) {
          a[key] = {
            requestContextPath: m.requestContextPath,
            schema: m.schema,
          };
        } else if (typeof m.template === 'string') {
          a[key] = { template: m.template };
        } else if (m.initData !== undefined) {
          // `mapVariable({ initData: <workflow> })` keeps a live Workflow instance
          // by reference. Serializing it here would deep-walk the whole workflow
          // (logger, nested step graph, …) into `mapConfig` — a multi-hundred-MB
          // string that OOMs at .commit() before the length guard below can trim
          // it (#19018). The execute path only reads `m.initData` for truthiness
          // (it calls getInitData()), so a slim id reference is behaviourally
          // identical at runtime. Fall back to `true` so callers using the
          // sentinel form still round-trip successfully.
          a[key] = {
            initData: m.initData?.id ?? true,
            path: m.path,
          };
        } else if (m.step) {
          // Serialize step references as ids (single or array). The live entry
          // (this.stepFlow) keeps the real reference for execution; stringifying
          // the Step object here would walk back into the workflow graph and
          // form a circular structure.
          a[key] = {
            step: Array.isArray(m.step) ? m.step.map((s: any) => s?.id) : m.step?.id,
            path: m.path,
          };
        } else {
          a[key] = m;
        }
        return a;
      },
      {},
    );

    type MappedOutputSchema = any;

    this.stepFlow.push({
      type: 'mapping',
      id: mappingId,
      ...mappingDisplayFields,
      mapConfig: mappingConfig as MappingConfig,
    });
    this.serializedStepFlow.push({
      type: 'mapping',
      id: mappingId,
      generatedId: !stepOptions?.id,
      ...mappingDisplayFields,
      mapConfig: truncate(JSON.stringify(newMappingConfig, null, 2)),
    });
    this.steps[mappingId] = createMappingStep(mappingId, mappingConfig as MappingConfig) as any;
    return this as unknown as Workflow<
      TEngineType,
      TSteps,
      TWorkflowId,
      TState,
      TInput,
      TOutput,
      MappedOutputSchema,
      TRequestContext,
      TStorageVersion,
      TRawInput
    >;
  }

  // TODO: make typing better here
  parallel<TParallelSteps extends readonly Step<string, any, any, any, any, any, TEngineType, any>[]>(
    steps: TParallelSteps & {
      [K in keyof TParallelSteps]: ParallelStepCheck<
        TParallelSteps[K],
        TState,
        TPrevSchema,
        TEngineType,
        TRequestContext
      >;
    },
    options?: StepFlowEntryOptions,
  ) {
    const entryOptionFields = toEntryOptionFields(options);
    this.stepFlow.push({
      type: 'parallel',
      ...entryOptionFields,
      steps: steps.map(step => toSingleStepEntry(step as StepWithRefMetadata)),
    });
    this.serializedStepFlow.push({
      type: 'parallel',
      ...entryOptionFields,
      steps: steps.map(step => toSerializedSingleStepEntry(step as StepWithRefMetadata)),
    });
    steps.forEach(step => {
      this.steps[step.id] = step;
    });
    return this as unknown as Workflow<
      TEngineType,
      TSteps,
      TWorkflowId,
      TState,
      TInput,
      TOutput,
      {
        [K in keyof StepsRecord<TParallelSteps>]: InferStandardSchemaOutput<
          StepsRecord<TParallelSteps>[K]['outputSchema']
        >;
      },
      TRequestContext,
      TStorageVersion,
      TRawInput
    >;
  }

  // TODO: make typing better here
  // TODO: add state schema to the type, this is currently broken
  branch<
    TBranchSteps extends Array<
      [
        ConditionFunction<TState, TPrevSchema, any, any, any, TEngineType> | { predicate: Predicate },
        Step<string, any, TPrevSchema, any, any, any, TEngineType, any>,
      ]
    >,
  >(steps: TBranchSteps, options?: StepFlowEntryOptions) {
    const entryOptionFields = toEntryOptionFields(options);
    const resolved = steps.map(([condOrPred, step]) => {
      const isDeclarative = isDeclarativePredicateArg(condOrPred);
      const predicate = isDeclarative ? (condOrPred as { predicate: Predicate }).predicate : undefined;
      const condition = isDeclarative
        ? (predicateToCondition(predicate!) as ConditionFunction<TState, TPrevSchema, any, any, any, TEngineType>)
        : (condOrPred as ConditionFunction<TState, TPrevSchema, any, any, any, TEngineType>);
      const label = predicate ? derivePredicateLabel(predicate) : condition.toString();
      return { step, condition, predicate, label };
    });
    this.stepFlow.push({
      type: 'conditional',
      ...entryOptionFields,
      steps: resolved.map(({ step }) => toSingleStepEntry(step as StepWithRefMetadata)),
      conditions: resolved.map(({ condition }) => condition),
      serializedConditions: resolved.map(({ step, label }) => ({ id: `${step.id}-condition`, fn: label })),
      ...(resolved.some(({ predicate }) => predicate)
        ? { predicates: resolved.map(({ predicate }) => predicate ?? null) }
        : {}),
    } as StepFlowEntry<TEngineType>);
    this.serializedStepFlow.push({
      type: 'conditional',
      ...entryOptionFields,
      steps: resolved.map(({ step }) => toSerializedSingleStepEntry(step as StepWithRefMetadata)),
      serializedConditions: resolved.map(({ step, label }) => ({ id: `${step.id}-condition`, fn: label })),
      ...(resolved.some(({ predicate }) => predicate)
        ? { predicates: resolved.map(({ predicate }) => predicate ?? null) }
        : {}),
    } as SerializedStepFlowEntry);
    resolved.forEach(({ step }) => {
      this.steps[step.id] = step;
    });

    // Extract just the Step elements from the tuples array
    type BranchStepsArray = { [K in keyof TBranchSteps]: TBranchSteps[K][1] };

    // This creates a mapped type that extracts the second element from each tuple
    type ExtractedSteps = BranchStepsArray[number];

    // Now we can use this type as an array, similar to TParallelSteps
    return this as unknown as Workflow<
      TEngineType,
      TSteps,
      TWorkflowId,
      TState,
      TInput,
      TOutput,
      {
        [K in keyof StepsRecord<ExtractedSteps[]>]?: InferStandardSchemaOutput<
          StepsRecord<ExtractedSteps[]>[K]['outputSchema']
        >;
      },
      TRequestContext,
      TStorageVersion,
      TRawInput
    >;
  }

  dowhile<TStepState, TStepInputSchema, TStepId extends string, TSchemaOut, TStepRC>(
    step: Step<
      TStepId,
      SubsetOf<TStepState, TState>,
      // Same check as `.then()`: the previous output must satisfy the step's input.
      TPrevSchema extends TStepInputSchema ? TStepInputSchema : TPrevSchema,
      TSchemaOut,
      any,
      any,
      TEngineType,
      // Allow steps that don't declare a requestContextSchema (TStepRC=unknown) or that
      // declare one matching the workflow's TRequestContext. Mismatched schemas error.
      unknown extends TStepRC ? unknown : TRequestContext
    >,
    condition: LoopConditionFunction<TState, TSchemaOut, any, any, any, TEngineType> | { predicate: Predicate },
    options?: StepFlowEntryOptions,
  ) {
    const entryOptionFields = toEntryOptionFields(options);
    const isDeclarative = isDeclarativePredicateArg(condition);
    const predicate = isDeclarative ? (condition as { predicate: Predicate }).predicate : undefined;
    const runtimeCondition = isDeclarative
      ? (predicateToCondition(predicate!) as LoopConditionFunction<TState, TSchemaOut, any, any, any, TEngineType>)
      : (condition as LoopConditionFunction<TState, TSchemaOut, any, any, any, TEngineType>);
    const label = predicate ? derivePredicateLabel(predicate) : runtimeCondition.toString();
    this.stepFlow.push({
      type: 'loop',
      ...entryOptionFields,
      step: toSingleStepEntry(step),
      condition: runtimeCondition,
      loopType: 'dowhile',
      serializedCondition: { id: `${step.id}-condition`, fn: label },
      ...(predicate ? { predicate } : {}),
    } as StepFlowEntry<TEngineType>);
    this.serializedStepFlow.push({
      type: 'loop',
      ...entryOptionFields,
      step: toSerializedSingleStepEntry(step as StepWithRefMetadata),
      serializedCondition: { id: `${step.id}-condition`, fn: label },
      loopType: 'dowhile',
      ...(predicate ? { predicate } : {}),
    });
    this.steps[step.id] = step as any;
    return this as unknown as Workflow<
      TEngineType,
      TSteps,
      TWorkflowId,
      TState,
      TInput,
      TOutput,
      TSchemaOut,
      TRequestContext,
      TStorageVersion,
      TRawInput
    >;
  }

  dountil<TStepState, TStepInputSchema, TStepId extends string, TSchemaOut, TStepRC>(
    step: Step<
      TStepId,
      SubsetOf<TStepState, TState>,
      // Same check as `.then()`: the previous output must satisfy the step's input.
      TPrevSchema extends TStepInputSchema ? TStepInputSchema : TPrevSchema,
      TSchemaOut,
      any,
      any,
      TEngineType,
      // Allow steps that don't declare a requestContextSchema (TStepRC=unknown) or that
      // declare one matching the workflow's TRequestContext. Mismatched schemas error.
      unknown extends TStepRC ? unknown : TRequestContext
    >,
    condition: LoopConditionFunction<TState, TSchemaOut, any, any, any, TEngineType> | { predicate: Predicate },
    options?: StepFlowEntryOptions,
  ) {
    const entryOptionFields = toEntryOptionFields(options);
    const isDeclarative = isDeclarativePredicateArg(condition);
    const predicate = isDeclarative ? (condition as { predicate: Predicate }).predicate : undefined;
    const runtimeCondition = isDeclarative
      ? (predicateToCondition(predicate!) as LoopConditionFunction<TState, TSchemaOut, any, any, any, TEngineType>)
      : (condition as LoopConditionFunction<TState, TSchemaOut, any, any, any, TEngineType>);
    const label = predicate ? derivePredicateLabel(predicate) : runtimeCondition.toString();
    this.stepFlow.push({
      type: 'loop',
      ...entryOptionFields,
      step: toSingleStepEntry(step),
      condition: runtimeCondition,
      loopType: 'dountil',
      serializedCondition: { id: `${step.id}-condition`, fn: label },
      ...(predicate ? { predicate } : {}),
    } as StepFlowEntry<TEngineType>);
    this.serializedStepFlow.push({
      type: 'loop',
      ...entryOptionFields,
      step: toSerializedSingleStepEntry(step as StepWithRefMetadata),
      serializedCondition: { id: `${step.id}-condition`, fn: label },
      loopType: 'dountil',
      ...(predicate ? { predicate } : {}),
    });
    this.steps[step.id] = step as any;
    return this as unknown as Workflow<
      TEngineType,
      TSteps,
      TWorkflowId,
      TState,
      TInput,
      TOutput,
      TSchemaOut,
      TRequestContext,
      TStorageVersion,
      TRawInput
    >;
  }

  foreach<
    TPrevIsArray extends (TPrevSchema extends any[] ? true : false),
    TStepState,
    TStepInputSchema,
    TStepId extends string,
    TSchemaOut,
    TStepRC,
  >(
    step: TPrevIsArray extends true
      ? Step<
          TStepId,
          SubsetOf<TStepState, TState>,
          // Same check as `.then()`: each element must satisfy the step's input.
          TPrevSchema extends (infer TElement)[]
            ? TElement extends TStepInputSchema
              ? TStepInputSchema
              : TElement
            : any,
          TSchemaOut,
          any,
          any,
          TEngineType,
          // Allow steps that don't declare a requestContextSchema (TStepRC=unknown) or that
          // declare one matching the workflow's TRequestContext. Mismatched schemas error.
          unknown extends TStepRC ? unknown : TRequestContext
        >
      : 'Previous step must return an array type',
    opts?: Partial<ForeachOptions> & StepFlowEntryOptions,
  ) {
    const concurrency = opts?.concurrency ?? 1;
    const serializedOpts = typeof concurrency === 'function' ? { fn: concurrency.toString() } : { concurrency };
    const entryOptionFields = toEntryOptionFields(opts);
    const foreachStep = step as StepWithRefMetadata;
    this.stepFlow.push({
      type: 'foreach',
      ...entryOptionFields,
      step: toSingleStepEntry(foreachStep),
      // Keep the caller's options object BY REFERENCE when it carries a
      // concurrency: the agentic execution workflow mutates `concurrency` on it
      // between build and execution (see createAgenticExecutionWorkflow's
      // map-tool-calls step), and snapshotting would freeze tool-call
      // parallelism at its conservative initial value. `.foreach(step, { id })`
      // has no concurrency to mutate, so give that live entry the engine
      // default instead of an opts object that lies about the type.
      opts: opts?.concurrency === undefined ? { ...opts, concurrency: 1 } : (opts as ForeachOptions),
    });
    this.serializedStepFlow.push({
      type: 'foreach',
      ...entryOptionFields,
      step: toSerializedSingleStepEntry(foreachStep),
      opts: serializedOpts,
    });
    this.steps[foreachStep.id] = foreachStep;
    return this as unknown as Workflow<
      TEngineType,
      TSteps,
      TWorkflowId,
      TState,
      TInput,
      TOutput,
      TSchemaOut[],
      TRequestContext,
      TStorageVersion,
      TRawInput
    >;
  }

  /**
   * Builds the execution graph for this workflow
   * @returns The execution graph that can be used to execute the workflow
   */
  buildExecutionGraph(): ExecutionGraph {
    return {
      id: this.id,
      steps: this.stepFlow,
    };
  }

  /**
   * Finalizes the workflow definition and prepares it for execution
   * This method should be called after all steps have been added to the workflow
   * @returns A built workflow instance ready for execution
   */
  commit() {
    this.executionGraph = this.buildExecutionGraph();
    this.committed = true;
    return this as unknown as Workflow<
      TEngineType,
      TSteps,
      TWorkflowId,
      TState,
      TInput,
      TOutput,
      TOutput,
      TRequestContext,
      TStorageVersion,
      TRawInput
    >;
  }

  get stepGraph() {
    return this.stepFlow;
  }

  get serializedStepGraph() {
    return this.serializedStepFlow;
  }

  /**
   * Takes the nested-run handoff set by execute() and clears it, so a later top-level createRun()
   * on the same instance cannot inherit it. Concurrent parent runs share the workflow instance, so
   * this must be taken synchronously, before the first await.
   */
  protected takeNestedRun() {
    const nestedRun = this.#nestedRun;
    this.#nestedRun = undefined;
    return nestedRun;
  }

  #restartableStartGenerations = new Map<string, WorkflowExecutionGeneration>();

  /**
   * Claims a pre-persisted `running` start row written by `__persistRestartableStart` for this exact
   * workflow instance and lineage so `createRun()` + `start()` can admit it without weakening
   * lifecycle admission checks for any other running or competing snapshot.
   */
  protected claimRestartableStart(
    runId: string,
    stored?: Pick<WorkflowRunState, 'status' | 'executionGeneration' | 'lifecycleResumeAttempt'> & {
      activePaths?: WorkflowRunState['activePaths'];
    },
  ): WorkflowExecutionGeneration | undefined {
    const expected = this.#restartableStartGenerations.get(runId);
    if (!expected) return undefined;
    this.#restartableStartGenerations.delete(runId);
    if (
      stored?.status === 'running' &&
      stored.executionGeneration === expected &&
      (stored.lifecycleResumeAttempt ?? 0) === 0 &&
      (stored.activePaths?.length ?? 0) === 0
    ) {
      return expected;
    }
    return undefined;
  }

  /** @internal Clears any unclaimed restartable-start marker once discarded or handed off. */
  __forgetRestartableStart(runId: string): void {
    this.#restartableStartGenerations.delete(runId);
  }

  /**
   * Resolves the storage version a createRun() call uses, and reads the stored run that call
   * reopens. Shared by the default and evented engines so their rules cannot drift.
   *
   * A stored run keeps the version it was created with, whatever the workflow sets now. A new
   * nested run takes its parent run's version, so the version its parent looks it up under is the
   * one it is stored in. A new top-level run takes the workflow's option, or the automatic choice.
   * Only a caller-given top-level id can name a run stored in the other version's table.
   */
  protected async resolveRunStorage({
    runId,
    reopen,
    cachedRun,
    nestedRun,
    lookUpStoredRun,
  }: {
    runId: string;
    /** The caller supplied this id, so it may name a run created earlier. */
    reopen: boolean;
    cachedRun?: { storageVersion: 1 | 2 };
    nestedRun?: { storageVersion: 1 | 2 };
    /** The run can be in storage: the snapshot policy persists it, or the caller named it. */
    lookUpStoredRun: boolean;
  }): Promise<{
    storageVersion: 1 | 2;
    existsInStorage: boolean;
    stored?: Pick<WorkflowRunState, 'status' | 'parentWorkflow' | 'executionGeneration' | 'lifecycleResumeAttempt'> & {
      activePaths?: WorkflowRunState['activePaths'];
      resourceId?: string;
    };
  }> {
    // A v2 run can't be stored where the store has no journal, so only a stored v1 run may continue.
    // With autoStorageVersion, a new run takes v2 only where it can be stored as v2, on an engine
    // that can write one.
    const { storageVersion: optionVersion, autoStorageVersion } = this.#options;
    const workflowsStore = await (this.executionEngine.mastra ?? this.#mastra)?.getStorage()?.getStore('workflows');
    const journal = !!workflowsStore?.supportsRunJournal();
    let unsupportedV2 = false;
    let autoVersion: 1 | 2 | undefined;
    if (!nestedRun && (optionVersion === 2 || (optionVersion === undefined && autoStorageVersion))) {
      if (optionVersion === 2) unsupportedV2 = !!workflowsStore && !journal;
      else autoVersion = journal && (this.engineType === 'default' || this.engineType === 'evented') ? 2 : 1;
    }
    const throwUnsupportedV2 = (): never => {
      throw new MastraError({
        id: 'WORKFLOW_STORAGE_V2_UNSUPPORTED_STORE',
        domain: ErrorDomain.MASTRA_WORKFLOW,
        category: ErrorCategory.USER,
        text: `Workflow "${this.id}" sets storageVersion: 2, which the configured storage adapter doesn't support yet. Use storageVersion: 1.`,
      });
    };
    if (unsupportedV2 && !reopen) throwUnsupportedV2();

    let storageVersion: 1 | 2 =
      cachedRun?.storageVersion ??
      nestedRun?.storageVersion ??
      (unsupportedV2 ? 1 : (optionVersion ?? autoVersion ?? 1));
    // A cached run's version is already known, and a nested run is stored in its parent's.
    const probeOtherVersion = reopen && !cachedRun && !nestedRun;
    const loadStoredHeader = (version: 1 | 2) =>
      createRunStorage({
        storageVersion: version,
        workflowName: this.id,
        runId,
        getStore: async () => (this.executionEngine.mastra ?? this.#mastra)?.getStorage()?.getStore('workflows'),
      }).loadHeader();
    let existsInStorage = false;
    let stored:
      | (Pick<WorkflowRunState, 'status' | 'parentWorkflow' | 'executionGeneration' | 'lifecycleResumeAttempt'> & {
          activePaths?: WorkflowRunState['activePaths'];
          resourceId?: string;
        })
      | undefined;

    if (storageVersion === 2) {
      // The header holds the status, parent and resource this reads, so one header read replaces
      // the existence check and a snapshot load.
      const storedHeader = lookUpStoredRun
        ? await workflowsStore?.loadWorkflowRunHeader({ workflowName: this.id, runId })
        : null;
      if (storedHeader) {
        existsInStorage = true;
        stored = { ...storedHeader.header, resourceId: storedHeader.resourceId };
      } else if (probeOtherVersion) {
        const v1Header = await loadStoredHeader(1);
        if (v1Header) {
          existsInStorage = true;
          const resourceId = (
            await workflowsStore?.getWorkflowRunById({ runId, workflowName: this.id, storageVersion: 1 })
          )?.resourceId;
          stored = { ...v1Header, resourceId };
          storageVersion = 1;
        }
      }
    } else {
      // Unlike the header reads, this finds the run in either version's table.
      const existingRun = lookUpStoredRun
        ? await this.getWorkflowRunById(runId, { withNestedWorkflows: false })
        : undefined;
      existsInStorage = !!existingRun && !existingRun.isFromInMemory;
      if (existsInStorage && existingRun?.status) {
        let header = await loadStoredHeader(1);
        if (!header && probeOtherVersion && journal) {
          header = await loadStoredHeader(2);
          if (header) storageVersion = 2;
        }
        stored = {
          status: header?.status ?? (existingRun.status as WorkflowRunStatus),
          parentWorkflow: header?.parentWorkflow,
          executionGeneration: header?.executionGeneration,
          lifecycleResumeAttempt: header?.lifecycleResumeAttempt,
          activePaths: header?.activePaths,
          resourceId: existingRun.resourceId,
        };
      }
    }
    if (unsupportedV2 && !existsInStorage) throwUnsupportedV2();

    return { storageVersion, existsInStorage, stored };
  }

  /**
   * Stores a `running` snapshot holding only the input of a run that isn't stored yet. A caller
   * that commits a side effect before the run's first checkpoint writes it first, so a crash in
   * between still leaves a run that recovery finds and `restart()` starts from its first step.
   * Does nothing when the run is already stored or the snapshot policy doesn't persist `running`
   * snapshots. `onWrite` runs right before the write, which may commit even when it rejects.
   * @internal
   */
  async __persistRestartableStart({
    runId,
    resourceId,
    input,
    requestContext,
    onWrite,
  }: {
    runId: string;
    resourceId?: string;
    input: TInput;
    requestContext?: RequestContext;
    onWrite: () => void;
  }): Promise<void> {
    if (!this.#options.shouldPersistSnapshot({ workflowStatus: 'running', stepResults: {} })) return;
    const { storageVersion, existsInStorage } = await this.resolveRunStorage({
      runId,
      reopen: true,
      cachedRun: this.#runs.get(runId),
      lookUpStoredRun: true,
    });
    if (existsInStorage) return;
    // No active paths and no step results: `restart()` treats this as a run that hasn't
    // started its first step (see createRestartExecutionParams).
    const snapshot: WorkflowRunState = {
      runId,
      executionGeneration: createWorkflowExecutionGeneration(),
      lifecycleResumeAttempt: 0,
      lifecycleStepStates: {},
      status: 'running',
      value: {},
      context: { input } as WorkflowRunState['context'],
      requestContext: getPersistedRequestContext(
        (requestContext ?? new RequestContext()).toJSON(),
        this.executionEngine,
      ),
      activePaths: [],
      activeStepsPath: {},
      serializedStepGraph: this.serializedStepGraph,
      suspendedPaths: {},
      resumeLabels: {},
      waitingPaths: {},
      timestamp: Date.now(),
    };
    this.#restartableStartGenerations.set(runId, snapshot.executionGeneration!);
    onWrite();
    await createRunStorage({
      storageVersion,
      workflowName: this.id,
      runId,
      getStore: async () => (this.executionEngine.mastra ?? this.#mastra)?.getStorage()?.getStore('workflows'),
    }).writeSnapshot(
      this.#options.pruneSnapshot && storageVersion === 1
        ? {
            ...this.#options.pruneSnapshot({ snapshot, workflowStatus: 'running' }),
            executionGeneration: snapshot.executionGeneration,
            lifecycleResumeAttempt: 0,
            lifecycleStepStates: {},
          }
        : snapshot,
      resourceId,
    );
  }

  /**
   * Creates a new workflow run instance and stores a snapshot of the workflow in the storage
   * @param options Optional configuration for the run
   * @param options.runId Optional custom run ID, defaults to a random UUID
   * @param options.resourceId Optional resource ID to associate with this run
   * @param options.disableScorers Optional flag to disable scorers for this run
   * @returns A Run instance that can be used to execute the workflow
   */
  async createRun(options?: {
    runId?: string;
    resourceId?: string;
    disableScorers?: boolean;
    /** Optional pubsub instance for streaming events. If not provided, a new EventEmitterPubSub is created. */
    pubsub?: PubSub;
    /** @internal Execute a top-level processor workflow process-locally when its run ID is built in. */
    [PROCESSOR_EXECUTION_SYMBOL]?: boolean;
    /** @internal Inherit process-local execution from a transient parent workflow. */
    [TRANSIENT_EXECUTION_SYMBOL]?: boolean;
    /**
     * Overrides the workflow-wide `shouldPersistSnapshot` option for this run only.
     * Used for transient runs that must never touch storage even when the workflow
     * persists normally (e.g. per-chunk agent output-processor runs, #19605).
     */
    shouldPersistSnapshot?: WorkflowOptions['shouldPersistSnapshot'];
    /** Overrides the workflow-wide tracing policy for this run only. */
    tracingPolicy?: TracingPolicy;
    /** Overrides the workflow's `leaseTtlMs` option for this run only. */
    leaseTtlMs?: number;
    parentWorkflow?: NestedWorkflowParent;
  }): Promise<
    RunWithRawInput<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TRawInput, TStorageVersion>
  > {
    // Taken before the first await: concurrent parent runs share this workflow
    // instance, so a later execute() would otherwise swap in its own input and state.
    const nestedRun = this.takeNestedRun();
    const nestedRunStart = nestedRun?.start;
    if (this.stepFlow.length === 0) {
      throw new Error(
        'Execution flow of workflow is not defined. Add steps to the workflow via .then(), .branch(), etc.',
      );
    }
    if (!this.executionGraph.steps) {
      throw new Error('Uncommitted step flow changes detected. Call .commit() to register the steps.');
    }
    if (this.engineType === 'evented' && options?.[TRANSIENT_EXECUTION_SYMBOL] === true) {
      throw new Error('Evented workflows cannot run inside transient workflows');
    }
    const runIdToUse =
      options?.runId ||
      this.#mastra?.generateId({
        idType: 'run',
        source: 'workflow',
        entityId: this.id,
        resourceId: options?.resourceId,
      }) ||
      randomUUID();
    const usesCustomGeneratedRunId = !options?.runId && Boolean(this.#mastra?.getIdGenerator());
    const isNestedExecution = Object.prototype.hasOwnProperty.call(options ?? {}, TRANSIENT_EXECUTION_SYMBOL);
    const isProcessorExecution = options?.[PROCESSOR_EXECUTION_SYMBOL] === true;
    const transientExecution =
      this.engineType !== 'evented' &&
      (options?.[TRANSIENT_EXECUTION_SYMBOL] === true ||
        ((this.#options.executionMode === 'transient' || isProcessorExecution) &&
          (!options?.runId || isNestedExecution) &&
          !usesCustomGeneratedRunId));
    const cachedRun = this.liveRun(runIdToUse);
    if (cachedRun && cachedRun.transientExecution !== transientExecution) {
      throw new Error(`Workflow run ${this.id}/${runIdToUse} cannot change execution mode`);
    }

    const open = async () => {
      const cachedRun = this.liveRun(runIdToUse);
      // A run that replaces an ended one writes over its row whatever the policy says: that row
      // would otherwise refuse this run's admission.
      const shouldPersistSnapshot =
        !transientExecution &&
        (!!nestedRun?.replaces ||
          (options?.shouldPersistSnapshot ?? this.#options.shouldPersistSnapshot)({
            workflowStatus: cachedRun?.workflowRunStatus ?? 'pending',
            stepResults: {},
          }));
      // A freshly-minted run for a workflow that never persists a snapshot (e.g. the
      // transient processor workflows from #17344) cannot have a stored row, so this
      // existence read would be a guaranteed miss. Skipping it removes one storage
      // round trip per streamed chunk on the agent output-processor hot path (#19015).
      const lookUpStoredRun =
        !transientExecution && (shouldPersistSnapshot || !!options?.runId || usesCustomGeneratedRunId);
      const resolved = transientExecution
        ? { storageVersion: 1 as const, existsInStorage: false, stored: undefined }
        : await this.resolveRunStorage({
            runId: runIdToUse,
            reopen: !!options?.runId,
            cachedRun,
            nestedRun,
            lookUpStoredRun,
          });
      const { storageVersion } = resolved;
      // A run this one replaces isn't reopened: the first snapshot below is written over it.
      const replaces = nestedRun?.replaces;
      const existsInStorage = resolved.existsInStorage && !replaces;
      const stored = replaces ? undefined : resolved.stored;

      // Read again after the storage await: a held instance may have been evicted meanwhile.
      if (!this.liveRun(runIdToUse) && this.#evictedRuns.delete(runIdToUse)) {
        // Collected before its finalizer ran, which now finds no entry: its override goes with it here.
        this.executionEngine.clearRunPersistenceOverride(runIdToUse);
      }
      const hooks = this.runCacheHooks(
        runIdToUse,
        () => run,
        () => this.executionEngine.clearRunPersistenceOverride(runIdToUse),
      );
      const leaseTtlMs = normalizeLeaseTtlMs(
        options?.leaseTtlMs,
        normalizeLeaseTtlMs(this.#options.leaseTtlMs, WORKFLOW_RUN_LEASE_TTL_MS),
      );
      let reused = this.liveRun(runIdToUse);
      if (reused && !existsInStorage && shouldPersistSnapshot && reused.workflowRunStatus !== 'pending')
        reused = undefined;
      // A cached run takes a lease passed here for its next claim; a claim it holds keeps its length.
      if (reused && options?.leaseTtlMs !== undefined) setRunLeaseTtlMs(reused, leaseTtlMs);
      const run: Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion> =
        reused ??
        new Run({
          workflowId: this.id,
          stateSchema: this.stateSchema,
          inputSchema: this.inputSchema,
          requestContextSchema: this.requestContextSchema,
          runId: runIdToUse,
          parentWorkflow: options?.parentWorkflow,
          // A reopen without a resourceId keeps the one the run was stored under. SQL stores read a
          // missing one back as `null`, which the first save of a nested run started from here refuses.
          resourceId: options?.resourceId ?? resolved.stored?.resourceId ?? undefined,
          isInternalWorkflow: this.isInternal,
          executionEngine: this.executionEngine,
          executionGraph: this.executionGraph,
          mastra: this.#mastra,
          retryConfig: this.retryConfig,
          serializedStepGraph: this.serializedStepGraph,
          disableScorers: options?.disableScorers,
          ...hooks,
          tracingPolicy: options?.tracingPolicy ?? this.#options?.tracingPolicy,
          workflowSteps: this.steps,
          validateInputs: this.#options?.validateInputs,
          workflowEngineType: this.engineType,
          transientExecution,
          pubsub:
            options?.pubsub ??
            (transientExecution && isProcessorExecution ? transientProcessorPubSub : this.#mastra?.pubsub),
          storageVersion,
          recoverable:
            this.engineType === 'default' && this.#options.autoRestartActiveRuns !== false && this.type !== 'processor',
          leaseTtlMs,
        });

      const wasCached = this.runs.get(runIdToUse) === run;
      this.cacheRun(run);

      if (!transientExecution && options?.shouldPersistSnapshot) {
        this.executionEngine.setRunPersistenceOverride(runIdToUse, options.shouldPersistSnapshot);
      }

      const restartableStartGeneration = stored ? this.claimRestartableStart(runIdToUse, stored) : undefined;
      if (restartableStartGeneration) {
        run.workflowRunStatus = 'pending';
        run.admitRestartableStart(restartableStartGeneration);
        run.parentWorkflow = stored?.parentWorkflow ?? run.parentWorkflow;
      } else if (stored) {
        run.workflowRunStatus = stored.status;
        run.parentWorkflow = stored.parentWorkflow ?? run.parentWorkflow;
      }
      // A reopen does not execute, so no later settle would evict a run stored as suspended.
      if (stored?.status === 'suspended' && !wasCached) hooks.registration.evict();

      if (!existsInStorage && shouldPersistSnapshot) {
        const lifecycleExecution = {
          executionGeneration: createWorkflowExecutionGeneration(),
          lifecycleResumeAttempt: 0,
          lifecycleStepStates: {},
        };
        const initialSnapshot: WorkflowRunState = {
          ...lifecycleExecution,
          runId: runIdToUse,
          status: 'pending',
          parentWorkflow: options?.parentWorkflow,
          // A nested run restarted before its first step only has this snapshot to rebuild from,
          // so it must carry the parent's state alongside the input.
          value: nestedRunStart?.state ?? {},
          // Only a truthy input is kept, as on main: a restart recognizes this snapshot by its input and
          // restarts it without calling onStart, so a falsy input stays unrecognized and fails recovery.
          // @ts-expect-error - context type mismatch
          context: nestedRunStart?.input ? { input: nestedRunStart.input } : {},
          activePaths: [],
          activeStepsPath: {},
          serializedStepGraph: this.serializedStepGraph,
          suspendedPaths: {},
          resumeLabels: {},
          waitingPaths: {},
          result: undefined,
          error: undefined,
          timestamp: Date.now(),
        };
        const written = await run.runStorage.writeSnapshot(
          // Storage v2 doesn't prune; a nested workflow with the hook can still run as v2 under a v2 parent.
          this.#options.pruneSnapshot && storageVersion === 1
            ? {
                ...this.#options.pruneSnapshot({ snapshot: initialSnapshot, workflowStatus: 'pending' }),
                ...lifecycleExecution,
              }
            : initialSnapshot,
          options?.resourceId,
          // The nested run starts from exactly that version of the parent's state.
          { stateBase: nestedRunStart?.inheritedState?.ref, replaces },
        );
        if (!written) throw new WorkflowStaleSnapshotPersistError({ workflowName: this.id, runId: runIdToUse });
        if (nestedRun) nestedRun.inserted = true;
      }

      if (
        !transientExecution &&
        ((!existsInStorage && shouldPersistSnapshot) || stored?.status === 'pending') &&
        (await this.mastra?.getStorage()?.getStore('workflows'))
      )
        await run.getLifecycleExecutionIdentity();
      run.inheritedState = nestedRunStart?.inheritedState;
      return run;
    };
    // Only a caller-named run id can already have an instance; a minted one opens directly.
    return (options?.runId || usesCustomGeneratedRunId ? this.openRunOnce(runIdToUse, open) : open()) as Promise<
      RunWithRawInput<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TRawInput, TStorageVersion>
    >;
  }

  async listScorers({
    requestContext = new RequestContext(),
  }: { requestContext?: RequestContext } = {}): Promise<MastraScorers> {
    const steps = this.steps;

    if (!steps || Object.keys(steps).length === 0) {
      return {};
    }

    const scorers: MastraScorers = {};

    for (const step of Object.values(steps)) {
      if (step.scorers) {
        let scorersToUse = step.scorers;

        if (typeof scorersToUse === 'function') {
          scorersToUse = await resolveDynamicArgument(scorersToUse, { requestContext });
        }

        for (const [id, scorer] of Object.entries(scorersToUse)) {
          scorers[id] = scorer;
        }
      }
    }

    return scorers;
  }

  // This method should only be called internally for nested workflow execution, as well as from mastra server handlers
  // To run a workflow use `.createRun` and then `.start` or `.resume`
  async execute({
    runId,
    resourceId,
    inputData,
    resumeData,
    state,
    setState,
    suspend,
    restart,
    resume,
    timeTravel,
    parentWorkflow,
    [PUBSUB_SYMBOL]: pubsub,
    [TRANSIENT_EXECUTION_SYMBOL]: inheritedTransientExecution,
    [PARENT_STATE_SYMBOL]: parentState,
    [HAND_BACK_STATE_SYMBOL]: handBackState,
    [RECORDED_SUSPENSION_SYMBOL]: recordedSuspension,
    mastra,
    requestContext,
    abort,
    abortSignal,
    retryCount,
    outputWriter,
    validateInputs,
    perStep,
    actor,
    engine: _engine,
    bail: _bail,
    tracing,
    tracingContext,
    loggerVNext,
    metrics,
  }: {
    runId?: string;
    resourceId?: string;
    inputData: TInput;
    resumeData?: unknown;
    state: TState;
    setState: (state: TState) => Promise<void>;
    suspend: (suspendPayload: any, suspendOptions?: SuspendOptions) => InnerOutput | Promise<InnerOutput>;
    restart?: boolean;
    timeTravel?: {
      inputData?: TInput;
      steps: string[];
      nestedStepResults?: Record<string, Record<string, StepResult<any, any, any, any>>>;
      resumeData?: any;
    };
    parentWorkflow?: NestedWorkflowParent;
    resume?: {
      steps: string[];
      resumePayload: any;
      runId?: string;
      label?: string;
      forEachIndex?: number;
    };
    [PUBSUB_SYMBOL]: PubSub;
    [TRANSIENT_EXECUTION_SYMBOL]?: boolean;
    [PARENT_STATE_SYMBOL]?: ParentStateLink;
    [HAND_BACK_STATE_SYMBOL]?: (state: TState, base: Record<string, unknown>) => Promise<void>;
    [RECORDED_SUSPENSION_SYMBOL]?: RecordedSuspension;
    mastra: Mastra;
    requestContext?: RequestContext<TRequestContext>;
    engine: DefaultEngineType;
    abortSignal: AbortSignal;
    bail: (result: any) => any;
    abort: () => any;
    retryCount?: number;
    outputWriter?: OutputWriter;
    validateInputs?: boolean;
    perStep?: boolean;
    actor?: ActorSignal;
  } & Partial<ObservabilityContext>): Promise<TOutput | undefined> {
    const observabilityContext = resolveObservabilityContext({ tracing, tracingContext, loggerVNext, metrics });
    this.__registerMastra(mastra);

    // FGA authorization check (internal workflows are exempt, matching Run.start)
    const fgaProvider = mastra?.getServer()?.fga;
    if (fgaProvider && !this.isInternal) {
      const user = requestContext?.get('user' as any);
      await requireFGA({
        fgaProvider,
        user,
        resource: { type: 'workflow', id: getWorkflowFGAResourceId(this.id) },
        permission: MastraFGAPermissions.WORKFLOWS_EXECUTE,
        requestContext,
        actor,
        context: {
          resourceId,
        },
        metadata: {
          workflowId: this.id,
          runId,
          resourceId,
        },
      });
    }

    const effectiveValidateInputs = validateInputs ?? this.#options.validateInputs ?? true;

    this.#options = {
      ...(this.#options || {}),
      validateInputs: effectiveValidateInputs,
    };

    this.executionEngine.options = {
      ...(this.executionEngine.options || {}),
      validateInputs: effectiveValidateInputs,
    };

    const isResume =
      !!(resume?.steps && resume.steps.length > 0) ||
      !!resume?.label ||
      !!(resume?.steps && resume.steps.length === 0 && (!retryCount || retryCount === 0));
    // this check is for cases where you suspend/resume a nested workflow.
    // retryCount helps us know the step has been run at least once, which means it's running in a loop and should not be calling resume.

    const isTimeTravel = !!(timeTravel && timeTravel.steps.length > 0);

    // Forward the parent run's resourceId into the nested run so that
    // child workflow snapshots preserve the tenant/resource association.
    // When sharePubsub is enabled (e.g. durable agent workflows), pass the parent
    // pubsub so inner step events are visible to the outer subscriber.
    // Skip the watch relay in that case — events are already on the shared pubsub
    // and relaying with the same runId would cause an infinite event loop.
    const useSharedPubsub = !!this.#options?.sharePubsub || workflowLifecycleEventsAreSuppressed(pubsub);
    const nestedPubsub = useSharedPubsub ? pubsub : new EventEmitterPubSub();
    // A started nested run works on its own copy of the parent's state and hands back its changes
    // on top of the parent's state then, so changes the parent's other steps make meanwhile are kept.
    // A restart prepares the same, because it starts the nested run when it wasn't stored before.
    let startState = state;
    let startedFrom: Record<string, unknown> | undefined;
    if (!isResume) {
      startedFrom = toJsonState(state);
      // State that isn't JSON is shared and handed back whole, as before.
      if (startedFrom) startState = copyState(state);
    }
    // The nested run takes the parent run's version. Only a storage v2 parent hands over its
    // state link, and it stores the nested run's state as its changes to a version of the parent's.
    // Not on a restart: it only learns after createRun() whether it starts or restarts the nested
    // run, and taking the link can write a draft of the parent's state that a restarted run never uses.
    // A nested run a restart starts stores its full state instead, which costs space only.
    const inheritedState = !restart && !isResume ? await parentState?.(startState) : undefined;
    // The nested run's saves, from its first snapshot on, carry the claim its parent's execution holds.
    const inheritedTransientOptions =
      inheritedTransientExecution === undefined ? {} : { [TRANSIENT_EXECUTION_SYMBOL]: inheritedTransientExecution };
    const nestedRunId = isResume ? resume.runId : inheritedTransientExecution ? randomUUID() : runId;
    if (parentWorkflow && nestedRunId) {
      coverNestedWorkflowRun(parentWorkflow.runId, nestedRunId);
      // Fork (PF): default-engine loop iterations > 1 allocate `${runId}:iter:${iterationCount}`
      // for nested workflows (not the agent loops' own, see `parentRetiresResumedRun`); cover it on enclosing durable-agent fences as well.
      coverNestedRun(parentWorkflow.runId, nestedRunId);
    }
    // createRun() takes it off the instance, and records on it whether it saved the run.
    const nestedRunHandoff: { inserted?: boolean } = {};
    const openNestedRun = (openedRunId: string | undefined, replaces?: WorkflowRunHeader) => {
      // Nothing may await between this and createRun(), which takes it synchronously.
      this.#nestedRun = Object.assign(nestedRunHandoff, {
        storageVersion: parentState ? (2 as const) : (1 as const),
        start: !isResume ? { input: inputData, state: startState, inheritedState } : undefined,
        replaces,
      });
      return this.createRun({
        runId: openedRunId,
        resourceId,
        pubsub: nestedPubsub,
        parentWorkflow,
        ...inheritedTransientOptions,
      });
    };
    let run = await openNestedRun(nestedRunId);
    const existingNestedRunIsTerminal =
      run.workflowRunStatus === 'success' ||
      run.workflowRunStatus === 'failed' ||
      run.workflowRunStatus === 'canceled' ||
      run.workflowRunStatus === 'tripwire' ||
      run.workflowRunStatus === 'bailed';
    // Restart reuses terminal child snapshots via the _restart() terminal guard
    // (issue #20225): a parent's activeStepsPath can lag behind a child's
    // durable completion after a crash, and resetting the row here would turn
    // the child's restart into "was not active" and fail the parent.
    // Fork (PF-2007): an agent loop keeps one row for all its iterations (`parentRetiresResumedRun`),
    // so a restart can also find the ended iteration before the one it restarts. That one is replaced.
    const loopIteration = isTimeTravel ? undefined : parentWorkflow?.iterationCount;
    const existingNestedRunIsEarlierIteration =
      loopIteration !== undefined && (run.parentWorkflow?.iterationCount ?? 0) < loopIteration;
    // From a resume or restart on, that row also stores the result of an iteration that ended:
    // the parent's own row can still be at the suspension (storage v1), and storage readers must
    // find a resumed agent run until its final reply is saved (#27445). The next iteration replaces
    // it, and the parent deletes it once it has settled.
    let keepsResult = loopIteration !== undefined && (isResume || !!restart);
    // Time travel re-enters the stored run and claims its new lineage itself.
    if (
      !isResume &&
      !isTimeTravel &&
      existingNestedRunIsTerminal &&
      (!restart || existingNestedRunIsEarlierIteration)
    ) {
      // Loop and foreach iterations and step retries intentionally invoke a nested
      // workflow repeatedly under the parent run id. Replace the previous terminal row
      // with a fresh pending lineage before starting the next logical
      // invocation; otherwise lifecycle admission correctly rejects the stale
      // terminal generation loaded by createRun().
      // An agent loop's row is replaced in one write, not deleted first: its parent can only
      // recover from that row, so a crash must never leave the loop without one.
      const replaced = loopIteration !== undefined ? await run.runStorage.loadHeader() : null;
      if (run.transientExecution) {
        this.#runs.delete(run.runId);
      } else if (replaced) {
        this.forgetRun(run.runId);
        keepsResult = true;
      } else {
        await this.deleteWorkflowRunById(run.runId);
      }
      run = await openNestedRun(run.runId, replaced ?? undefined);
    }
    if (keepsResult && !run.transientExecution) {
      const { shouldPersistSnapshot } = this.#options;
      this.executionEngine.setRunPersistenceOverride(
        run.runId,
        params => isNestedResultStatus(params.workflowStatus) || shouldPersistSnapshot(params),
      );
    }
    const nestedAbortCb = () => {
      abort();
    };
    const parentAbortCb = async () => {
      run.abortController.signal.removeEventListener('abort', nestedAbortCb);
      // run.cancel() rejects when a nested snapshot can't be updated; an event listener has no caller to surface it to.
      try {
        await run.cancel();
      } catch (error) {
        mastra?.getLogger()?.error(`Failed to cancel nested workflow "${this.id}" run ${run.runId}`, error);
      }
    };
    run.abortController.signal.addEventListener('abort', nestedAbortCb);
    abortSignal.addEventListener('abort', parentAbortCb);

    const unwatch = useSharedPubsub
      ? () => {}
      : run.watch(event => {
          // The nested run emits on its own in-process pubsub, so it can keep
          // stepping after the parent's transport has closed (for example a
          // durable thread-title generation still running at Mastra shutdown).
          // The republish is fire-and-forget: log its failure here instead of
          // leaving an unhandled rejection (PF-6640 sync).
          pubsub
            .publish('nested-watch', {
              type: 'nested-watch',
              runId: run.runId,
              data: { event, workflowId: this.id },
            })
            .catch(error => {
              this.logger.warn('Failed to republish nested workflow event to the parent run', {
                workflowId: this.id,
                runId: run.runId,
                eventType: event.type,
                error,
              });
            });
        });

    if (retryCount && retryCount > 0 && isResume && requestContext) {
      (requestContext as RequestContext).set('__mastraWorflowInputData', inputData);
    }

    let res: WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>;

    // The parent and nested snapshots are written separately, so a crash can leave them out of
    // sync. Trust the nested run's status: an active nested run must be restarted, and a nested
    // run that never claimed its resume must be resumed. See https://github.com/mastra-ai/mastra/issues/25187
    // What the nested run's hand-back is relative to. A nested run a restarting parent resumes may
    // have changes its parent never received, so it hands back its whole state.
    let handBackBase: Record<string, unknown> | undefined;
    try {
      let restartNested = !!restart;
      let resumeNested = isResume;
      let storedPending = false;
      let parkedAgain: WorkflowRunState | null = null;
      if ((restart || isResume) && !isTimeTravel) {
        const recordedStepId = recordedSuspension?.path?.[0];
        const nestedSnapshot = recordedStepId
          ? await run.runStorage.loadStep(recordedStepId)
          : await run.runStorage.loadHeader();
        let nestedStatus = nestedSnapshot?.status;
        // The parent's resume data answers the suspension it recorded. An agent loop's row can have
        // parked on another one since (a later tool call), which only its own answer may resume.
        if (loopIteration !== undefined && nestedSnapshot && nestedStatus === 'suspended') {
          const recordedAt = recordedSuspension?.suspendedAt;
          const parkedAt = recordedStepId
            ? (nestedSnapshot as { context?: Record<string, { suspendedAt?: number }> }).context?.[recordedStepId]
                ?.suspendedAt
            : undefined;
          if (recordedAt !== undefined ? parkedAt !== recordedAt : !isResume && !recordedSuspension) {
            parkedAgain = await run.runStorage.loadForResume({ wait: false });
          }
        }
        // A crash between the nested run's resume claim and its resumed step starting leaves a
        // `running` snapshot that still only has suspended steps. Restarting it would drop the
        // resume data, so hand it back to `suspended` and resume it with the parent's saved data.
        if (
          nestedSnapshot &&
          (nestedStatus === 'running' || nestedStatus === 'waiting') &&
          Object.keys(nestedSnapshot.activeStepsPath ?? {}).length === 0 &&
          Object.keys(nestedSnapshot.suspendedPaths ?? {}).length > 0
        ) {
          // The resume claim is only written by stores with atomic updates, so a claim-only
          // snapshot implies one; compare-and-set on the lineage read here so a concurrent
          // caller's claim or restart is not re-armed.
          const released = await run.runStorage.updateHeader({
            status: 'suspended',
            resumeIntent: undefined,
            expectedStatus: nestedStatus,
            expectedExecutionGeneration: nestedSnapshot.executionGeneration ?? null,
            expectedLifecycleResumeAttempt: nestedSnapshot.lifecycleResumeAttempt ?? 0,
          });
          if (released) {
            nestedStatus = 'suspended';
            restartNested = false;
            resumeNested = true;
          }
        }
        if (isResume && (nestedStatus === 'running' || nestedStatus === 'waiting')) {
          restartNested = true;
        } else if (
          loopIteration !== undefined &&
          isResume &&
          nestedStatus &&
          (isNestedResultStatus(nestedStatus) || (nestedStatus === 'pending' && !nestedRunHandoff.inserted))
        ) {
          // The loop went on after the suspension the parent recorded: a later iteration was about
          // to start, or ended. A restart starts the first and returns the stored result of the second.
          restartNested = true;
        } else if (restart && nestedStatus === 'suspended') {
          restartNested = false;
          resumeNested = true;
        } else if (restart && !isResume && (!nestedSnapshot || nestedRunHandoff.inserted)) {
          // The parent saves this step as running before the nested run saves anything, so a crash
          // or a failed write in between leaves no nested run. createRun() just saved it, or it
          // doesn't save pending runs, so start it. A nested run that was already stored as
          // `pending` keeps the restart: its onStart may have accepted it already, and must not run twice.
          restartNested = false;
        }
        storedPending = nestedStatus === 'pending' && !nestedRunHandoff.inserted;
      }

      if (isTimeTravel) {
        res = await run.timeTravel({
          inputData: timeTravel?.inputData,
          resumeData: timeTravel?.resumeData,
          initialState: startState,
          step: timeTravel?.steps,
          context: (timeTravel?.nestedStepResults?.[this.id] ?? {}) as any,
          nestedStepsContext: timeTravel?.nestedStepResults as any,
          requestContext,
          actor,
          ...observabilityContext,
          outputWriter,
          outputOptions: { includeState: true, includeResumeLabels: true },
          perStep,
        });
        handBackBase = startedFrom;
      } else if (parkedAgain) {
        // The parent records the suspension this run is parked on now, and waits for its answer.
        handBackBase = await run.runStorage.loadDriveStartState();
        const { input: _input, ...steps } = parkedAgain.context;
        res = {
          status: 'suspended',
          steps,
          state: parkedAgain.value,
          resumeLabels: parkedAgain.resumeLabels,
        } as unknown as typeof res;
      } else if (restartNested) {
        // The changes since the drive started are the ones the parent hasn't received: from a fresh
        // start, none of them; from a resume, those after the suspension the parent took in.
        handBackBase = await run.runStorage.loadDriveStartState();
        // A nested run still `pending` never ran a step, so every change it makes is new to the
        // parent, relative to the state it was saved with. v1 records no drive start state.
        if (!handBackBase && storedPending) handBackBase = toJsonState((await run.runStorage.loadFull())?.value);
        res = await run.restartNestedByParent({
          requestContext,
          actor,
          ...observabilityContext,
          outputWriter,
          outputOptions: { includeState: true, includeResumeLabels: true },
        });
      } else if (resumeNested) {
        res = await run.resumeNestedByParent({
          resumeData,
          step: resume?.steps?.length ? (resume.steps as any) : undefined,
          requestContext,
          actor,
          ...observabilityContext,
          outputWriter,
          outputOptions: { includeState: true, includeResumeLabels: true },
          label: resume?.label,
          perStep,
        });
        if (isResume) handBackBase = run.resumedFromState;
      } else {
        res = await run.start({
          inputData,
          requestContext,
          actor,
          ...observabilityContext,
          outputWriter,
          initialState: startState,
          outputOptions: { includeState: true, includeResumeLabels: true },
          perStep,
        } as any);
        if (startedFrom) handBackBase = run.startedFromState;
      }
    } finally {
      run.resumedFromState = undefined;
      run.startedFromState = undefined;
      run.abortController.signal.removeEventListener('abort', nestedAbortCb);
      abortSignal.removeEventListener('abort', parentAbortCb);
      unwatch();
    }

    // On storage v2 `res.steps` is a loader. The suspended and failed results read here are never
    // evicted, so the ones it holds are enough.
    const nestedSteps = residentStepResults(res.steps) ?? res.steps;
    const suspendedSteps = Object.entries(nestedSteps).filter(([_stepName, stepResult]) => {
      const stepRes: StepResult<any, any, any, any> = stepResult as StepResult<any, any, any, any>;
      return stepRes?.status === 'suspended';
    });

    if (res.state) {
      await (handBackBase && handBackState ? handBackState(res.state, handBackBase) : setState(res.state));
    }
    // What this nested run has handed back so far. A suspended nested run may have changed state
    // before parking, and the hand-back above already merged those changes into the parent. If the
    // parent crashes and re-executes this step, the finished run's state is rebased onto the
    // parent's current state from here, so the changes it already handed back aren't applied twice.
    // Storage v2 keeps the state each drive started from, so a v2 parent reads it from there
    // instead of storing a copy.
    const handedBack = handBackBase && !parentState ? toJsonState(res.state) : undefined;

    // A workflow that persists only resumable states must retire that resume
    // artifact after a terminal nested execution. Otherwise a loop that invokes
    // the same nested workflow again under the parent run id sees the prior
    // `suspended` row and either resumes stale work or fails lifecycle admission.
    // This also keeps the in-memory run map from reusing a terminal handle for
    // the next logical nested invocation.
    const terminalStatus = isNestedResultStatus(res.status);
    const isStored = async () => {
      const { shouldPersistSnapshot } = this.#options;
      const stepResults = residentStepResults(res.steps) ?? (await loadStepResults(res.steps));
      return (
        shouldPersistSnapshot({ workflowStatus: res.status, stepResults }) &&
        // On storage v1 the row of an ended iteration stays `running` (see `endedIteration`).
        (loopIteration === undefined ||
          run.storageVersion === 2 ||
          shouldPersistSnapshot({ workflowStatus: 'running', stepResults }))
      );
    };
    if (terminalStatus && run.transientExecution) {
      this.#runs.delete(run.runId);
    } else if (terminalStatus && keepsResult) {
      this.forgetRun(run.runId);
    } else if (terminalStatus && !(await isStored())) {
      try {
        await this.deleteWorkflowRunById(run.runId);
      } catch (error) {
        // Snapshot cleanup is best-effort and must not replace a successful
        // workflow result with a storage error.
        this.logger.warn('Failed to delete terminal nested workflow run', {
          workflowId: this.id,
          runId: run.runId,
          error,
        });
      } finally {
        // deleteWorkflowRunById is a no-op without storage. Always retire the
        // local handle so a later logical invocation cannot reuse this terminal
        // run object.
        this.#runs.delete(run.runId);
      }
    }

    if (suspendedSteps?.length) {
      for (const [stepName, stepResult] of suspendedSteps) {
        const suspendPath: string[] = [stepName, ...(stepResult?.suspendPayload?.__workflow_meta?.path ?? [])];
        const nestedMeta = (stepResult as any)?.suspendPayload?.__workflow_meta ?? {};
        // Keep the nested workflow metadata (foreachIndex, foreachOutput, resumeLabels) when
        // propagating a suspension to the parent — mirrors the evented engine — so the parent
        // snapshot is self-describing about EVERY parked iteration, not just the first one.
        // Only runId and path change as we propagate up. Per-iteration `__streamState` blobs
        // are stripped from the propagated copies: they can be large and resume reads them
        // from the nested run's own snapshot, so the parent only needs the identifying fields.
        const propagatedForeachOutput = Array.isArray(nestedMeta.foreachOutput)
          ? nestedMeta.foreachOutput.map((entry: any) => {
              if (entry?.status !== 'suspended' || !entry.suspendPayload) return entry;
              const { __streamState: _streamState, ...suspendPayload } = entry.suspendPayload;
              return { ...entry, suspendPayload };
            })
          : undefined;
        await suspend(
          {
            ...(stepResult as any)?.suspendPayload,
            __workflow_meta: {
              ...nestedMeta,
              ...(propagatedForeachOutput ? { foreachOutput: propagatedForeachOutput } : {}),
              // The state this nested run had already handed back when it parked. If the parent
              // crashes and re-executes this step, the finished nested run's state is rebased onto
              // the parent's current state with this base, so keys a sibling changed meanwhile are
              // not overwritten and nothing this nested run already handed back is applied twice.
              ...(handedBack ? { startState: handedBack } : {}),
              // Which suspension the parent recorded, so its resume data never answers a later one.
              ...(loopIteration !== undefined ? { suspendedAt: (stepResult as any).suspendedAt } : {}),
              runId: run.runId,
              path: suspendPath,
            },
          },
          {
            resumeLabel: Object.keys(res.resumeLabels ?? {}),
          },
        );
      }
    }

    if (res.status === 'failed') {
      const isNonRetryable = Object.values(nestedSteps).some(stepResult => {
        const result = stepResult as StepResult<any, any, any, any>;
        return result.status === 'failed' && result.nonRetryable;
      });
      if (isNonRetryable) {
        throw new MastraNonRetryableError(res.error.message, { cause: res.error });
      }
      throw res.error;
    }

    if (res.status === 'tripwire') {
      const tripwire = res.tripwire;
      throw new TripWire(
        tripwire?.reason || 'Processor tripwire triggered',
        {
          retry: tripwire?.retry,
          metadata: tripwire?.metadata,
        },
        tripwire?.processorId,
      );
    }

    if (res.status === 'success') {
      return res.result;
    }

    if (res.status === 'suspended' && suspendedSteps?.length) {
      // Suspension was already propagated through suspend() above — the
      // engine recorded this step as suspended and ignores the return value.
      return undefined;
    }

    if (res.status === 'paused' && perStep) {
      // Per-step durable mode resolves the nested run 'paused' at every step
      // boundary; the step handler marks this step paused
      // (nestedWflowStepPaused) and ignores the return value.
      return undefined;
    }

    // Every other status (canceled, paused without perStep, suspended with no
    // propagatable step, or an engine-specific status like bailed on a
    // snapshot re-read)
    // yields no step output. Returning undefined here previously let the
    // parent miscast the nested run as { status: 'success', output:
    // undefined } — the agentic dowhile then crashed inside consumeStream
    // and left the turn a silent zombie. Surface the real status as a step
    // failure instead.
    throw new MastraError({
      id: 'MASTRA_WORKFLOW_NESTED_RUN_NON_SUCCESS_RESULT',
      text: `Nested workflow run '${run.runId}' for workflow '${this.id}' resolved with status '${res.status}' and cannot produce step output`,
      domain: ErrorDomain.MASTRA_WORKFLOW,
      category: ErrorCategory.SYSTEM,
    });
  }

  async listWorkflowRuns(args?: StorageListWorkflowRunsInput) {
    const storage = this.#mastra?.getStorage();
    if (!storage) {
      this.logger.debug('Cannot get workflow runs. Mastra storage is not initialized');
      return { runs: [], total: 0 };
    }

    const workflowsStore = await storage.getStore('workflows');
    if (!workflowsStore) {
      this.logger.debug('Cannot get workflow runs. Workflows storage domain is not available');
      return { runs: [], total: 0 };
    }

    return workflowsStore.listWorkflowRuns({ workflowName: this.id, ...(args ?? {}) });
  }

  public async listActiveWorkflowRuns() {
    const [runningRuns, waitingRuns] = await Promise.all([
      this.listWorkflowRuns({ status: 'running' }),
      this.listWorkflowRuns({ status: 'waiting' }),
    ]);

    return {
      runs: [...runningRuns.runs, ...waitingRuns.runs],
      total: runningRuns.total + waitingRuns.total,
    };
  }

  public async restartAllActiveWorkflowRuns(): Promise<void> {
    if (this.engineType !== 'default') {
      this.logger.debug('Cannot restart active workflow runs for engine type', { engineType: this.engineType });
      return;
    }
    const activeRuns = await this.listActiveWorkflowRuns();
    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    // One lookup per parent per sweep: a crashed foreach leaves one nested run per item, all under
    // the same parent.
    const parentStatusOf = createNestedRunParentStatusLookup({ store: workflowsStore });
    const runs: typeof activeRuns.runs = [];
    for (const runSnapshot of activeRuns.runs) {
      const parent = nestedRunParentOf(runSnapshot.snapshot);
      if (!parent) {
        runs.push(runSnapshot);
        continue;
      }
      // Restarting a nested run standalone while its parent drives it runs the item twice, and
      // after the parent finished nothing collects the result, so the item runs a second time.
      try {
        const parentStatus = await parentStatusOf(parent);
        const recovery = nestedRunRecoveryAction(parentStatus);
        if (recovery === 'restart') {
          runs.push(runSnapshot);
        } else if (recovery === 'cancel' && workflowsStore) {
          await cancelNestedRun({
            store: workflowsStore,
            workflowName: this.id,
            runId: runSnapshot.runId,
            expectedStatus: nestedRunStatusOf(runSnapshot.snapshot),
            logger: this.logger,
          });
        } else if (recovery === 'skip') {
          // The parent can still drive this run, so there is nothing to do here. Logged because a
          // nested run left waiting on a parent that never restarts is otherwise only visible in
          // the nested workflow's own active runs.
          this.logger.debug('Left a nested workflow run for its parent to drive', {
            workflowId: this.id,
            runId: runSnapshot.runId,
            parentWorkflow: parent.workflowName,
            parentRunId: parent.runId,
            parentStatus,
          });
        }
      } catch (error) {
        // One nested run's lookup must not stop the sweep, or unrelated runs go unrecovered.
        this.logger.error('Failed to recover nested workflow run', {
          workflowId: this.id,
          runId: runSnapshot.runId,
          error,
        });
      }
    }
    if (runs.length > 0) {
      this.logger.debug('Restarting active workflow runs', { count: runs.length });
    }
    const concurrency = this.#mastra?.recoveryConfig?.workflowConcurrency ?? DEFAULT_RESTART_CONCURRENCY;
    await runWithConcurrency(runs, concurrency, async runSnapshot => {
      try {
        const run = await this.createRun({ runId: runSnapshot.runId });
        await run.restart();
        this.logger.debug('Restarted workflow run', { workflowId: this.id, runId: runSnapshot.runId });
      } catch (error) {
        if (error instanceof MastraError && error.id === 'WORKFLOW_RESTART_RUN_OWNED') {
          this.logger.debug('Skipped restarting workflow run owned by a live process', {
            workflowId: this.id,
            runId: runSnapshot.runId,
          });
          return;
        }
        if (error instanceof MastraError && error.id === 'WORKFLOW_RESTART_DEFERRED_TO_PARENT') {
          this.logger.warn(
            'Skipped restarting nested workflow run driven by its parent; it waits for the parent run to be restarted',
            {
              workflowId: this.id,
              runId: runSnapshot.runId,
              parentWorkflowId: error.details?.parentWorkflowId,
              parentRunId: error.details?.parentRunId,
              parentStepId: error.details?.parentStepId,
            },
          );
          return;
        }
        // Another process took the run over while this restart drove it; that process finishes it.
        if (runFenceConflictOf(error)?.runId === runSnapshot.runId) {
          this.logger.debug('Stopped restarting workflow run another process took over', {
            workflowId: this.id,
            runId: runSnapshot.runId,
          });
          return;
        }
        this.logger.error('Failed to restart workflow run', { workflowId: this.id, runId: runSnapshot.runId, error });
      }
    });
  }

  async deleteWorkflowRunById(runId: string, options?: { storageVersion: 1 | 2 }) {
    const storage = this.#mastra?.getStorage();
    if (!storage) {
      this.logger.debug('Cannot delete workflow run by ID. Mastra storage is not initialized');
      return;
    }

    const workflowsStore = await storage.getStore('workflows');
    if (!workflowsStore) {
      this.logger.debug('Cannot delete workflow run. Workflows storage domain is not available');
      return;
    }

    // Queued behind opens in flight, so an open cannot store or cache the run between the storage
    // delete and dropping this process's instance; a held instance would otherwise come back.
    await this.openRunOnce(runId, async () => {
      await workflowsStore.deleteWorkflowRunById({ runId, workflowName: this.id, ...options });
      // An unversioned delete removes every record of the run; deleting only the other storage
      // version's record leaves this instance's record, so the instance stays live.
      const live = this.liveRun(runId);
      if (!live || options?.storageVersion === undefined || live.storageVersion === options.storageVersion) {
        this.forgetRun(runId);
      }
    });
  }

  protected async getWorkflowRunSteps({ runId, workflowId }: { runId: string; workflowId: string }) {
    const storage = this.#mastra?.getStorage();
    if (!storage) {
      this.logger.debug('Cannot get workflow run steps. Mastra storage is not initialized');
      return {};
    }

    const workflowsStore = await storage.getStore('workflows');
    if (!workflowsStore) {
      this.logger.debug('Cannot get workflow run steps. Workflows storage domain is not available');
      return {};
    }

    const run = await workflowsStore.getWorkflowRunById({ runId, workflowName: workflowId });

    let snapshot: WorkflowRunState | string = run?.snapshot!;

    if (!snapshot) {
      return {};
    }

    if (typeof snapshot === 'string') {
      // this occurs whenever the parsing of snapshot fails in storage
      try {
        snapshot = JSON.parse(snapshot);
      } catch (e) {
        this.logger.debug('Cannot get workflow run execution result. Snapshot is not a valid JSON string', {
          error: e,
        });
        return {};
      }
    }

    const { serializedStepGraph, context } = snapshot as WorkflowRunState;
    const { input, ...steps } = context;

    let finalSteps = {} as Record<string, StepResult<any, any, any, any>>;

    for (const step of Object.keys(steps)) {
      finalSteps[step] = steps[step] as StepResult<any, any, any, any>;
      const nestedWorkflowId = getNestedWorkflowId(serializedStepGraph, step);
      if (nestedWorkflowId) {
        const stepResult = steps[step] as any;
        const nestedRunIdMetadata = stepResult?.metadata?.nestedRunId;
        const invocationResults = Array.isArray(stepResult) ? stepResult : undefined;
        const nestedRunIds = Array.isArray(nestedRunIdMetadata)
          ? nestedRunIdMetadata
          : invocationResults
            ? invocationResults.map(result => result?.metadata?.nestedRunId)
            : [nestedRunIdMetadata ?? runId];
        const useIndexedPaths = Array.isArray(nestedRunIdMetadata) || !!invocationResults;
        const updatedNestedSteps = {} as Record<string, StepResult<any, any, any, any>>;

        for (const [index, nestedRunId] of nestedRunIds.entries()) {
          if (typeof nestedRunId !== 'string') continue;

          const nestedSteps = await this.getWorkflowRunSteps({ runId: nestedRunId, workflowId: nestedWorkflowId });
          for (const [key, value] of Object.entries(nestedSteps)) {
            const prefix = useIndexedPaths ? `${step}[${index}]` : step;
            updatedNestedSteps[`${prefix}.${key}`] = value as StepResult<any, any, any, any>;
          }
        }

        finalSteps = { ...finalSteps, ...updatedNestedSteps };

        // Nested suspend is recorded on both the container and the flattened leaf.
        // Demote the container in the public steps map so clients (e.g. Studio)
        // that treat every status==='suspended' entry as a resume target only
        // see the leaf. Keep the container entry for hierarchy; leave suspendedPaths alone.
        const parentStep = finalSteps[step];
        if (parentStep?.status === 'suspended') {
          const hasSuspendedChild = Object.values(updatedNestedSteps).some(child => child?.status === 'suspended');
          if (hasSuspendedChild) {
            finalSteps[step] = { ...parentStep, status: 'running' };
          }
        }
      }
    }

    return finalSteps;
  }

  /**
   * Converts an in-memory Run to a WorkflowState for API responses.
   * Used as a fallback when storage is not available.
   *
   * Limitations of in-memory fallback:
   * - createdAt/updatedAt are set to current time (approximate values)
   * - steps is empty {} because in-memory Run objects don't maintain step results
   *   in the WorkflowState format - step data is only available from persisted snapshots
   *
   * The returned object includes `isFromInMemory: true` so callers can distinguish
   * between persisted and in-memory runs.
   */
  #getInMemoryRunAsWorkflowState(runId: string): WorkflowState | null {
    const inMemoryRun = this.#runs.get(runId);
    if (!inMemoryRun) return null;

    // Explicitly construct WorkflowState to avoid leaking internal Run properties
    // Fields like result, payload, error are not available from in-memory runs (only from persisted snapshots)
    return {
      runId,
      workflowName: this.id,
      resourceId: inMemoryRun.resourceId,
      createdAt: new Date(),
      updatedAt: new Date(),
      isFromInMemory: true,
      status: inMemoryRun.workflowRunStatus,
      steps: {},
    };
  }

  /**
   * Get a workflow run by ID with processed execution state and metadata.
   *
   * @param runId - The unique identifier of the workflow run
   * @param options - Configuration options for the result
   * @param options.withNestedWorkflows - Whether to include nested workflow steps (default: true)
   * @param options.fields - Specific fields to return (for performance optimization)
   * @returns The workflow run result with metadata and processed execution state, or null if not found
   */
  async getWorkflowRunById(
    runId: string,
    options: {
      withNestedWorkflows?: boolean;
      fields?: WorkflowStateField[];
    } = {},
  ): Promise<WorkflowState | null> {
    const { withNestedWorkflows = true, fields } = options;

    const storage = this.#mastra?.getStorage();
    if (!storage) {
      this.logger.debug('Cannot get workflow run. Mastra storage is not initialized');
      return this.#getInMemoryRunAsWorkflowState(runId);
    }

    const workflowsStore = await storage.getStore('workflows');
    if (!workflowsStore) {
      this.logger.debug('Cannot get workflow run. Workflows storage domain is not available');
      return this.#getInMemoryRunAsWorkflowState(runId);
    }

    const run = await workflowsStore.getWorkflowRunById({ runId, workflowName: this.id });
    if (!run) {
      return this.#getInMemoryRunAsWorkflowState(runId);
    }

    // Parse snapshot if it's a string
    let snapshot: WorkflowRunState | string = run.snapshot;
    if (typeof snapshot === 'string') {
      try {
        snapshot = JSON.parse(snapshot);
      } catch (e) {
        this.logger.debug('Cannot parse workflow run snapshot. Snapshot is not valid JSON', { error: e });
        return null;
      }
    }

    const snapshotState = snapshot as WorkflowRunState;

    // Build the result based on requested fields
    const includeAllFields = !fields || fields.length === 0;
    const fieldsSet = new Set(fields ?? []);

    // Get steps if needed
    let steps: Record<string, any> = {};
    if (includeAllFields || fieldsSet.has('steps')) {
      let rawSteps: Record<string, any>;
      if (withNestedWorkflows) {
        rawSteps = await this.getWorkflowRunSteps({ runId, workflowId: this.id });
      } else {
        const { input, ...stepsOnly } = snapshotState.context || {};
        rawSteps = stepsOnly;
      }
      // Strip __state from steps (internal implementation detail for state propagation).
      // The evented runtime adds __state to step results for cross-step state passing.
      const { __state: _removedTopLevelState, ...stepsWithoutTopLevelState } = rawSteps;
      // Clean each step result to remove internal properties (__state, metadata.nestedRunId)
      // that are implementation details not meant for API consumers.
      // Handles both object and array step results (e.g., forEach outputs).
      for (const [stepId, stepResult] of Object.entries(stepsWithoutTopLevelState)) {
        steps[stepId] = cleanStepResult(stepResult);
      }
    }

    const result: WorkflowState = {
      // Metadata - always include these core fields
      runId: run.runId,
      workflowName: run.workflowName,
      resourceId: run.resourceId,
      createdAt: run.createdAt,
      updatedAt: run.updatedAt,

      // Execution state
      status: snapshotState.status,
      ...(snapshotState.executionGeneration === undefined
        ? {}
        : {
            executionGeneration: snapshotState.executionGeneration,
            lifecycleResumeAttempt: snapshotState.lifecycleResumeAttempt ?? 0,
          }),
      ...(snapshotState.cancelRequest === undefined ? {} : { cancelRequest: snapshotState.cancelRequest }),
      initialState: Object.keys(snapshotState.value).length > 0 ? snapshotState.value : undefined,
      result: includeAllFields || fieldsSet.has('result') ? snapshotState.result : undefined,
      error: includeAllFields || fieldsSet.has('error') ? snapshotState.error : undefined,
      payload: includeAllFields || fieldsSet.has('payload') ? snapshotState.context?.input : undefined,
      steps,

      // Optional detailed fields
      activeStepsPath: includeAllFields || fieldsSet.has('activeStepsPath') ? snapshotState.activeStepsPath : undefined,
      serializedStepGraph:
        includeAllFields || fieldsSet.has('serializedStepGraph') ? snapshotState.serializedStepGraph : undefined,
      suspendedPaths: includeAllFields || fieldsSet.has('suspendedPaths') ? snapshotState.suspendedPaths : undefined,
      resumeLabels: includeAllFields || fieldsSet.has('resumeLabels') ? snapshotState.resumeLabels : undefined,
      waitingPaths: includeAllFields || fieldsSet.has('waitingPaths') ? snapshotState.waitingPaths : undefined,
      ...(fieldsSet.has('requestContext') ? { requestContext: snapshotState.requestContext } : {}),
      ...(fieldsSet.has('tracingContext') ? { tracingContext: snapshotState.tracingContext } : {}),
    };

    // Clean up undefined/empty values if field filtering is active
    if (fields && fields.length > 0) {
      if (result.initialState === undefined) delete result.initialState;
      if (result.result === undefined) delete result.result;
      if (result.error === undefined) delete result.error;
      if (result.payload === undefined) delete result.payload;
      if (!fieldsSet.has('steps')) delete result.steps;
      if (result.activeStepsPath === undefined) delete result.activeStepsPath;
      if (result.serializedStepGraph === undefined) delete result.serializedStepGraph;
      if (result.suspendedPaths === undefined) delete result.suspendedPaths;
      if (result.resumeLabels === undefined) delete result.resumeLabels;
      if (result.waitingPaths === undefined) delete result.waitingPaths;
      if (result.requestContext === undefined) delete result.requestContext;
      if (result.tracingContext === undefined) delete result.tracingContext;
    }

    return result;
  }
}

const TERMINAL_WORKFLOW_RUN_STATUSES = new Set<WorkflowRunStatus>([
  'success',
  'failed',
  'canceled',
  'tripwire',
  'bailed',
]);

// Lets `createRun()` change the lease of a run it returns from its cache, without a public setter.
let setRunLeaseTtlMs: (run: Run<any, any, any, any, any, any, any>, leaseTtlMs: number) => void;

/**
 * Represents a workflow run that can be executed
 */

/**
 * Rebuilds the public result fields a live run would have returned from a
 * persisted snapshot, for operations that settle a run without executing it.
 */
function reconstructWorkflowResultBase<TState, TInput>(snapshot: WorkflowRunState, runId: string) {
  // Match fmtReturnValue: context keeps `input` alongside step results, and `input`
  // is also surfaced as a top-level field on the returned WorkflowResult.
  const hydratedSteps = hydrateSerializedStepErrors({ ...(snapshot.context ?? {}) }) ?? {};
  // Strip internal bookkeeping (__state, metadata.nestedRunId) from step results so the
  // reconstructed result matches what a live run would have returned via fmtReturnValue.
  const steps = Object.fromEntries(
    Object.entries(hydratedSteps).map(([stepId, stepResult]) => [stepId, cleanStepResult(stepResult)]),
  ) as typeof hydratedSteps;
  const input = (snapshot.context as { input?: TInput } | undefined)?.input as TInput;
  return {
    steps,
    input,
    runId,
    ...(snapshot.value && Object.keys(snapshot.value).length > 0 ? { state: snapshot.value as TState } : {}),
    ...(snapshot.stepExecutionPath ? { stepExecutionPath: snapshot.stepExecutionPath } : {}),
    ...(snapshot.resumeLabels ? { resumeLabels: snapshot.resumeLabels } : {}),
  };
}

/** Compare-and-set rounds `Run.requestCancel()` spends before reporting contention. */
const WORKFLOW_CANCEL_REQUEST_CAS_ATTEMPTS = 5;

/** How a run reaches its workflow's in-memory run cache. */
interface RunRegistration {
  /** Drops the run from the cache, if it is still the cached instance. */
  evict(): void;
  /** Re-adds the run when it executes again and no other instance holds its slot. */
  reattach(): void;
}

export class Run<
  TEngineType = DefaultEngineType,
  TSteps extends Step<string, any, any, any, any, any, TEngineType, any>[] = Step<
    string,
    unknown,
    unknown,
    unknown,
    unknown,
    unknown,
    TEngineType
  >[],
  TState = unknown,
  TInput = unknown,
  TOutput = unknown,
  TRequestContext extends Record<string, any> | unknown = unknown,
  TStorageVersion extends 1 | 2 = any,
> {
  #abortController?: AbortController;
  #executionGeneration?: string;
  #lifecycleResumeAttempt = 0;
  #lifecycleStepStates: WorkflowStepLifecycleStateMap = {};
  #activeExecutionGenerations = new Map<string, number>();
  #admittedCancellation?: { executionGeneration: string; lifecycleResumeAttempt: number };
  #pendingCancellations = new Set<{
    executionGeneration?: string;
    lifecycleResumeAttempt: number;
    settled: Promise<void>;
  }>();
  #committedTerminalStatus?: {
    executionGeneration: WorkflowExecutionGeneration;
    status: WorkflowRunStatus;
  };
  protected workflowRunSpan?: Span<SpanType.WORKFLOW_RUN>;
  protected pubsub: PubSub;
  /**
   * Unique identifier for this workflow
   */
  readonly workflowId: string;

  /**
   * Unique identifier for this run
   */
  readonly runId: string;

  /**
   * Unique identifier for the resource this run is associated with
   */
  readonly resourceId?: string;

  readonly isInternalWorkflow: boolean;

  /**
   * Whether to disable scorers for this run
   */
  readonly disableScorers?: boolean;

  /**
   * Options around how to trace this run
   */
  readonly tracingPolicy?: TracingPolicy;

  /**
   * Options around how to trace this run
   */
  readonly validateInputs?: boolean;

  /**
   * Internal state of the workflow run
   */
  protected state: Record<string, any> = {};

  /**
   * The execution engine for this run
   */
  public executionEngine: ExecutionEngine;

  /**
   * The execution graph for this run
   */
  public executionGraph: ExecutionGraph;

  /**
   * The serialized step graph for this run
   */
  public serializedStepGraph: SerializedStepFlowEntry[];

  /**
   * The steps for this workflow
   */

  readonly workflowSteps: Record<string, StepWithComponent>;

  workflowRunStatus: WorkflowRunStatus;

  parentWorkflow?: NestedWorkflowParent;

  readonly workflowEngineType: WorkflowEngineType;

  /** @internal True when a transient-mode workflow uses Mastra's built-in generated run ID. */
  readonly transientExecution: boolean;

  /**
   * How this run is stored: the version it was stored with, or for a new run the workflow's
   * `storageVersion` option.
   * @experimental
   */
  readonly storageVersion: 1 | 2;

  /**
   * For the next start or time travel of a storage v2 nested run: the stored version of its parent's
   * state it starts from and stores only its changes to. Set by `createRun`, taken by `_start` and
   * `_timeTravel`.
   * @internal
   */
  inheritedState?: StateBase;
  /**
   * For a nested run its parent resumes: the state it resumed from, as JSON. Its parent already
   * holds that state, so it takes only the changes after it. Set by `_resume`, taken by the parent's step.
   * @internal
   */
  resumedFromState?: Record<string, unknown>;
  /**
   * For a nested run its parent starts: the state it started from after its `stateSchema` parsed
   * it, as JSON. Its changes are taken relative to this, so a schema default or transform isn't
   * mistaken for one. Set by `_start`, taken by the parent's step.
   * @internal
   */
  startedFromState?: Record<string, unknown>;
  /**
   * The store calls this run makes, for its `storageVersion`.
   * @internal
   */
  readonly runStorage: RunStorage;

  /**
   * The storage for this run
   */
  #mastra?: Mastra;

  #observerHandlers: (() => void)[] = [];

  #recoverable: boolean;

  #leaseTtlMs: number;

  static {
    setRunLeaseTtlMs = (run, leaseTtlMs) => {
      run.#leaseTtlMs = leaseTtlMs;
    };
  }

  get mastra() {
    return this.#mastra;
  }

  streamOutput?: WorkflowRunOutput<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>>;
  protected closeStreamAction?: () => Promise<void>;
  protected executionResults?: Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>>;
  protected stateSchema?: StandardSchemaWithJSON<TState>;
  protected inputSchema?: StandardSchemaWithJSON<TInput>;
  protected requestContextSchema?: StandardSchemaWithJSON<any>;

  protected cleanup?: () => void;

  /** Lifecycle hooks into the owning workflow's in-memory run cache. */
  #registration?: RunRegistration;

  /** Bumped when an execution (start, resume, restart, time travel) begins on this run. */
  #executionEpoch = 0;

  /** Epochs of executions that began and have not returned yet. The run may only be evicted while this is empty. */
  #activeExecutions = new Set<number>();

  /** The latest execution epoch when the run was last canceled; executions up to it keep the cancel. */
  #canceledAtEpoch = 0;

  /** The result that decides how the run is released once no execution is active. Kept across executions. */
  #result?: { epoch: number; status: WorkflowRunStatus };

  /** The latest epoch whose execution storage refused because another process took the run over. */
  #lostAtEpoch = 0;

  /** Execution generation of a pre-persisted restartable start row admitted for this handle's first start. */
  #restartableStartGeneration?: WorkflowExecutionGeneration;

  /** In-process watchers that expect this instance to carry the run's next events. */
  #liveWatchers = 0;

  protected retryConfig?: {
    attempts?: number;
    delay?: number;
  };

  constructor(params: {
    workflowId: string;
    runId: string;
    parentWorkflow?: NestedWorkflowParent;
    resourceId?: string;
    isInternalWorkflow?: boolean;
    stateSchema?: StandardSchemaWithJSON<TState>;
    inputSchema?: StandardSchemaWithJSON<TInput>;
    requestContextSchema?: StandardSchemaWithJSON<any>;
    executionEngine: ExecutionEngine;
    executionGraph: ExecutionGraph;
    mastra?: Mastra;
    retryConfig?: {
      attempts?: number;
      delay?: number;
    };
    cleanup?: () => void;
    /** Hooks that drop a persisted suspended run from the workflow's run cache and re-add it when it executes again. */
    registration?: RunRegistration;
    serializedStepGraph: SerializedStepFlowEntry[];
    disableScorers?: boolean;
    tracingPolicy?: TracingPolicy;
    workflowSteps: Record<string, StepWithComponent>;
    validateInputs?: boolean;
    workflowEngineType: WorkflowEngineType;
    transientExecution?: boolean;
    /** Optional pubsub instance. If not provided, a new EventEmitterPubSub is created. */
    pubsub?: PubSub;
    /** @experimental Defaults to 1. */
    storageVersion?: 1 | 2;
    /** Whether the boot-time recovery sweep may restart this run, so it must hold an ownership lease while it executes. */
    recoverable?: boolean;
    /** The length of that lease, before any backoff. */
    leaseTtlMs?: number;
  }) {
    this.workflowId = params.workflowId;
    this.runId = params.runId;
    this.parentWorkflow = params.parentWorkflow;
    this.resourceId = params.resourceId;
    this.isInternalWorkflow = params.isInternalWorkflow ?? false;
    this.serializedStepGraph = params.serializedStepGraph;
    this.executionEngine = params.executionEngine;
    this.executionGraph = params.executionGraph;
    this.#mastra = params.mastra;
    this.pubsub = params.pubsub ?? new EventEmitterPubSub();
    this.retryConfig = params.retryConfig;
    this.cleanup = params.cleanup;
    this.#registration = params.registration;
    this.disableScorers = params.disableScorers;
    this.tracingPolicy = params.tracingPolicy;
    this.workflowSteps = params.workflowSteps;
    this.validateInputs = params.validateInputs;
    this.stateSchema = params.stateSchema;
    this.inputSchema = params.inputSchema;
    this.requestContextSchema = params.requestContextSchema;
    this.workflowRunStatus = 'pending';
    this.workflowEngineType = params.workflowEngineType;
    this.transientExecution = params.transientExecution ?? false;
    this.storageVersion = params.storageVersion ?? 1;
    this.runStorage = createRunStorage({
      storageVersion: this.storageVersion,
      workflowName: this.workflowId,
      runId: this.runId,
      // Use the store the engine writes to. The engine follows the workflow's latest Mastra
      // registration, while `#mastra` is fixed when the run is created (a run created before
      // `__registerInternalWorkflow`, or reused across registrations, would miss its stored run).
      getStore: async () => (this.executionEngine.mastra ?? this.#mastra)?.getStorage()?.getStore('workflows'),
    });
    this.#recoverable = params.recoverable ?? false;
    this.#leaseTtlMs = params.leaseTtlMs ?? WORKFLOW_RUN_LEASE_TTL_MS;
  }

  /**
   * Runs one execution (start, resume, restart, time travel) under a fresh epoch, so a pending
   * suspended-run eviction can tell it went stale. The execution counts as active until it
   * returns or throws, so a rejected start or resume still leaves the run evictable. An execution
   * that returns before its work ends passes that work to `holdUntil` to stay active until it
   * settles. Hands back the execution's own promise: an extra await here delays callers by a tick.
   */
  protected runExecution<T>(
    execute: (epoch: number, holdUntil: (work: Promise<unknown>) => void) => Promise<T>,
  ): Promise<T> {
    this.#registration?.reattach();
    const epoch = ++this.#executionEpoch;
    this.#activeExecutions.add(epoch);
    let held: Promise<unknown> | undefined;
    let execution: Promise<T>;
    try {
      execution = execute(epoch, work => (held = work));
    } catch (error) {
      execution = Promise.reject(error);
    }
    // Usually already settled by releaseAfterExecution; this covers executions that threw or returned early.
    const settle = () => this.#settleExecution(epoch);
    execution
      .then(
        () => held,
        error => {
          if (runFenceConflictOf(error)?.runId === this.runId) this.#lostAtEpoch = Math.max(this.#lostAtEpoch, epoch);
          return held;
        },
      )
      .then(settle, settle)
      .catch(() => {});
    return execution;
  }

  /**
   * Marks the run canceled, so executions already begun keep the cancel over the status they return.
   * With none active, nothing else will release the run, so it leaves the cache now.
   */
  protected markCanceled(): void {
    this.workflowRunStatus = 'canceled';
    this.#canceledAtEpoch = this.#executionEpoch;
    if (this.#activeExecutions.size === 0) this.cleanup?.();
  }

  /** Applies the status an execution returned, unless the run was canceled after it began. */
  protected applyExecutionStatus(status: WorkflowRunStatus, epoch: number): void {
    if (epoch > this.#canceledAtEpoch) this.workflowRunStatus = status;
  }

  /** Whether no execution began after the one that started at `epoch`. */
  protected isLatestExecution(epoch: number): boolean {
    return epoch === this.#executionEpoch;
  }

  /**
   * Counts an in-process watcher until its unwatch runs (once). A suspended run is kept in
   * the workflow's run cache while watched, so a later resume reuses this instance and its
   * events reach the watcher; the last unwatch lets the run be evicted.
   */
  protected trackWatcher<T>(unwatch: () => T): () => T | undefined {
    this.#liveWatchers++;
    let done = false;
    return () => {
      if (done) return undefined;
      done = true;
      this.#liveWatchers--;
      const result = unwatch();
      if (this.#liveWatchers === 0) void this.releaseIfSuspended();
      return result;
    };
  }

  /** Drops the run from the workflow's run cache once it finished, or suspended with a persisted snapshot. */
  protected async releaseAfterExecution(status: WorkflowRunStatus, epoch: number): Promise<void> {
    // Results win in the order they return, except that an older execution's suspension
    // cannot hide a finish another execution already returned.
    const kept = this.#result;
    const olderSuspensionHidesFinish =
      status === 'suspended' && !!kept && kept.status !== 'suspended' && epoch <= kept.epoch;
    if (!olderSuspensionHidesFinish) this.#result = { epoch, status };
    await this.#settleExecution(epoch);
  }

  /**
   * Ends an execution. Once none is active, a cancel or else the kept result decides the release:
   * an ended run leaves the cache now, a suspended one once its snapshot is persisted.
   */
  async #settleExecution(epoch: number): Promise<void> {
    if (!this.#activeExecutions.delete(epoch) || this.#activeExecutions.size > 0) return;
    // An execution that went stale, or threw after it began, may have left another status. A
    // cancel stands, and releases the run like any other end.
    const status = this.workflowRunStatus === 'canceled' ? 'canceled' : this.#result?.status;
    if (status) this.workflowRunStatus = status;
    // Another process drives the run now, so this instance is stale whatever it last returned. Evicted,
    // not cleaned up: the run is not finished, and a later resume here keeps its persistence override.
    if (this.#lostAtEpoch > (this.#result?.epoch ?? 0)) {
      this.#registration?.evict();
      return;
    }
    if (status && status !== 'suspended') {
      this.cleanup?.();
      return;
    }
    await this.releaseIfSuspended();
  }

  /**
   * Evicts a suspended run from the workflow's run cache when its snapshot is stored as
   * suspended, or as finished by another instance, and nothing in-process still depends on this instance. `resume()` rebuilds
   * the run from storage, so keeping it only pins memory until the process exits (see #30774).
   */
  protected async releaseIfSuspended(): Promise<void> {
    const registration = this.#registration;
    // An execution that began and has not returned yet still uses this instance, though the
    // run reads as suspended until it gets going.
    const settled = () => this.#activeExecutions.size === 0;
    if (!registration || !settled() || this.workflowRunStatus !== 'suspended' || this.#liveWatchers > 0) return;
    const epoch = this.#executionEpoch;
    const unchanged = () =>
      epoch === this.#executionEpoch && settled() && this.workflowRunStatus === 'suspended' && this.#liveWatchers === 0;
    let storedStatus: WorkflowRunStatus | undefined;
    // No later event retries a failed read, so a transient storage error would keep the run cached.
    for (let attempt = 0; ; attempt++) {
      try {
        storedStatus = (await this.runStorage.loadHeader())?.status;
        break;
      } catch {
        if (attempt === 2) return;
        await new Promise(resolve => setTimeout(resolve, 100 * 2 ** attempt));
        if (!unchanged()) return;
      }
    }
    // A stored finish means another instance finished the run, which leaves this one stale.
    if (storedStatus !== 'suspended' && !(storedStatus && TERMINAL_WORKFLOW_RUN_STATUSES.has(storedStatus))) return;
    if (!unchanged()) return;
    registration.evict();
  }

  public get abortController(): AbortController {
    if (!this.#abortController) {
      this.#abortController = new AbortController();
    }

    return this.#abortController;
  }

  /** @internal Replace execution-scoped cancellation state for a fresh lineage. */
  protected resetAbortController(): void {
    this.#abortController = new AbortController();
    this.#admittedCancellation = undefined;
  }

  /**
   * @internal Mint a fresh lifecycle identity without mutating this shared Run
   * handle. Restart and time travel build the candidate first and adopt it only
   * after their storage claim succeeds, so a losing caller never overwrites the
   * winning generation's lineage.
   */
  protected createLifecycleExecution(): {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  } {
    return {
      executionGeneration: createWorkflowExecutionGeneration(),
      lifecycleResumeAttempt: 0,
      lifecycleStepStates: {},
    };
  }

  /**
   * @internal Adopt a lifecycle lineage on this shared Run handle, replacing
   * execution-scoped cancellation and uncommitted terminal state. Only a caller
   * that owns the lineage — or needs no durable claim — may invoke this.
   *
   * A cancellation admitted against the adopted lineage survives the reset:
   * `cancel()` can land durably between the storage claim and this adoption, so
   * clearing it here would let the engine run steps against a canceled run.
   */
  protected adoptLifecycleExecution(lifecycleExecution: {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  }): void {
    const admittedCancellation =
      this.#admittedCancellation?.executionGeneration === lifecycleExecution.executionGeneration &&
      this.#admittedCancellation.lifecycleResumeAttempt === lifecycleExecution.lifecycleResumeAttempt
        ? this.#admittedCancellation
        : undefined;
    this.resetAbortController();
    this.#committedTerminalStatus = undefined;
    this.#executionGeneration = lifecycleExecution.executionGeneration;
    this.#lifecycleResumeAttempt = lifecycleExecution.lifecycleResumeAttempt;
    this.#lifecycleStepStates = lifecycleExecution.lifecycleStepStates;
    if (admittedCancellation) {
      this.#admittedCancellation = admittedCancellation;
      this.abortController.abort(WORKFLOW_CANCELLED_SYMBOL);
    }
  }

  /** @internal Establish a fresh lifecycle lineage for start, restart, or time travel. */
  protected beginLifecycleExecution(): {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  } {
    const lifecycleExecution = this.createLifecycleExecution();
    this.adoptLifecycleExecution(lifecycleExecution);
    return lifecycleExecution;
  }

  /** @internal Reuse a lineage reserved by a pre-start lifecycle subscriber. */
  protected startLifecycleExecution(): {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  } {
    if (this.workflowRunStatus === 'pending' && this.#executionGeneration) {
      return {
        executionGeneration: this.#executionGeneration,
        lifecycleResumeAttempt: this.#lifecycleResumeAttempt,
        lifecycleStepStates: this.#lifecycleStepStates,
      };
    }
    return this.beginLifecycleExecution();
  }

  /** @internal Hydrate lifecycle identity without advancing the resume counter. */
  protected hydrateLifecycleExecution(snapshot: WorkflowRunHeader): {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  } {
    const executionGeneration = requireWorkflowExecutionGeneration(
      snapshot.executionGeneration,
      `Workflow run ${this.workflowId}/${this.runId}`,
    );
    this.#executionGeneration = executionGeneration;
    this.#lifecycleResumeAttempt = snapshot.lifecycleResumeAttempt ?? 0;
    this.#lifecycleStepStates = snapshot.lifecycleStepStates ?? {};
    return {
      executionGeneration,
      lifecycleResumeAttempt: this.#lifecycleResumeAttempt,
      lifecycleStepStates: this.#lifecycleStepStates,
    };
  }

  /** @internal Restore the same lifecycle lineage when a suspended run resumes. */
  protected restoreLifecycleExecution(snapshot: WorkflowRunState): {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  } {
    const { executionGeneration } = this.hydrateLifecycleExecution(snapshot);
    this.#lifecycleResumeAttempt += 1;
    return {
      executionGeneration,
      lifecycleResumeAttempt: this.#lifecycleResumeAttempt,
      lifecycleStepStates: this.#lifecycleStepStates,
    };
  }

  /**
   * Resolve the exact identity needed by lifecycle replay/subscription.
   *
   * Before a fresh start this reserves the generation that `start()` will use.
   * For an existing execution it resolves the persisted generation without
   * minting a replacement or advancing its durable resume counter.
   */
  async getLifecycleExecutionIdentity(): Promise<WorkflowLifecycleExecutionIdentity> {
    if (this.transientExecution) {
      const executionGeneration =
        this.workflowRunStatus === 'pending'
          ? this.startLifecycleExecution().executionGeneration
          : requireWorkflowExecutionGeneration(
              this.#executionGeneration,
              `Transient workflow run ${this.workflowId}/${this.runId}`,
            );
      return {
        workflowId: this.workflowId,
        runId: this.runId,
        executionGeneration,
        topic: getWorkflowLifecycleTopic({ workflowId: this.workflowId, runId: this.runId, executionGeneration }),
      };
    }
    const snapshot = await this.runStorage.loadHeader();

    let executionGeneration: string;
    if (snapshot) {
      if (
        snapshot.status === 'pending' &&
        (typeof snapshot.executionGeneration !== 'string' ||
          snapshot.executionGeneration.length === 0 ||
          snapshot.lifecycleResumeAttempt !== 0 ||
          typeof snapshot.lifecycleStepStates !== 'object' ||
          snapshot.lifecycleStepStates === null ||
          Array.isArray(snapshot.lifecycleStepStates) ||
          Object.keys(snapshot.lifecycleStepStates).length !== 0)
      ) {
        throw new TypeError(
          `Workflow run ${this.workflowId}/${this.runId} pending snapshot requires a complete lifecycle lineage`,
        );
      }
      executionGeneration = this.hydrateLifecycleExecution(snapshot).executionGeneration;
    } else if (this.workflowRunStatus === 'pending') {
      executionGeneration = this.startLifecycleExecution().executionGeneration;
    } else {
      executionGeneration = requireWorkflowExecutionGeneration(
        this.#executionGeneration,
        `Workflow run ${this.workflowId}/${this.runId}`,
      );
    }

    return {
      workflowId: this.workflowId,
      runId: this.runId,
      executionGeneration,
      topic: getWorkflowLifecycleTopic({
        workflowId: this.workflowId,
        runId: this.runId,
        executionGeneration,
      }),
    };
  }

  /** @internal Resolve the public identity together with its durable resume tuple. */
  protected async getLifecycleExecutionTuple(): Promise<
    WorkflowLifecycleExecutionIdentity & {
      lifecycleResumeAttempt: number;
      lifecycleStepStates: WorkflowStepLifecycleStateMap;
    }
  > {
    const identity = await this.getLifecycleExecutionIdentity();
    return {
      ...identity,
      lifecycleResumeAttempt: this.#lifecycleResumeAttempt,
      lifecycleStepStates: Object.fromEntries(
        Object.entries(this.#lifecycleStepStates).map(([key, state]) => [key, { ...state }]),
      ),
    };
  }

  /** @internal Accept the pre-persisted running input row written by __persistRestartableStart for this exact lineage. */
  admitRestartableStart(executionGeneration: WorkflowExecutionGeneration): void {
    this.#executionGeneration = executionGeneration;
    this.#lifecycleResumeAttempt = 0;
    this.#lifecycleStepStates = {};
    this.#restartableStartGeneration = executionGeneration;
  }

  /** @internal Fail closed when another fresh-run creator owns the durable lineage. Returns the admitted row, if any. */
  protected async assertLifecycleExecutionAdmission(lifecycleExecution: {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  }): Promise<WorkflowRunHeader | null> {
    const snapshot = await this.runStorage.loadHeader();
    if (!snapshot) return null;

    const persistedStates = Object.entries(snapshot.lifecycleStepStates ?? {});
    const suppliedStateKeys = Object.keys(lifecycleExecution.lifecycleStepStates);
    const sameStates =
      persistedStates.length === suppliedStateKeys.length &&
      persistedStates.every(
        ([coordinate, state]) =>
          lifecycleExecution.lifecycleStepStates[coordinate]?.stepCallId === state.stepCallId &&
          lifecycleExecution.lifecycleStepStates[coordinate]?.stepAttempt === state.stepAttempt,
      );
    const isAdmittedRestartableStart =
      snapshot.status === 'running' &&
      this.#restartableStartGeneration !== undefined &&
      this.#restartableStartGeneration === lifecycleExecution.executionGeneration &&
      snapshot.executionGeneration === lifecycleExecution.executionGeneration &&
      (snapshot.activePaths?.length ?? 0) === 0;
    if (
      (snapshot.status !== 'pending' && !isAdmittedRestartableStart) ||
      snapshot.executionGeneration !== lifecycleExecution.executionGeneration ||
      snapshot.lifecycleResumeAttempt !== lifecycleExecution.lifecycleResumeAttempt ||
      !sameStates
    ) {
      throw new Error(`Workflow run ${this.workflowId}/${this.runId} lifecycle execution admission is stale`);
    }
    this.#restartableStartGeneration = undefined;
    return snapshot;
  }

  /**
   * PF-5928 adaptation (fork PF-4385 fenced step updates): a handle created before its workflow
   * was registered with Mastra (e.g. `createRun()` then `__registerInternalWorkflow()`) had no
   * storage binding, so createRun() admitted no pending row. Fenced step updates never recreate
   * a missing row, so such a start would be refused as canceled. Bind the engine's Mastra and
   * admit the pending row createRun() would have written, under this start's lifecycle tuple.
   * A handle that was storage-bound at creation keeps the tombstone fence unchanged.
   */
  async #admitLateBoundPendingRun(lifecycleExecution: {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  }): Promise<void> {
    if (this.#mastra) return;
    const mastra = this.executionEngine.mastra;
    const workflowsStore = await mastra?.getStorage()?.getStore('workflows');
    if (!mastra || !workflowsStore) return;
    this.#mastra = mastra;

    const shouldPersistSnapshot =
      this.executionEngine.getRunPersistenceOverride(this.runId) ?? this.executionEngine.options.shouldPersistSnapshot;
    if (!shouldPersistSnapshot({ workflowStatus: 'pending', stepResults: {} })) return;
    // A row admitted by another handle is judged by assertLifecycleExecutionAdmission().
    // Storage v2 and stores with `createIfAbsentVersion: 1` insert atomically, so this admission
    // can never overwrite a row another creator wrote (and may already be running) after an absence
    // check; other v1 stores keep the read-then-write fallback and its residual window.
    const createIfAbsent =
      this.storageVersion === 2 || workflowsStore.getWorkflowResumeCapabilities().createIfAbsentVersion === 1;
    if (!createIfAbsent && (await this.runStorage.loadHeader())) return;

    const initialSnapshot: WorkflowRunState = {
      runId: this.runId,
      status: 'pending',
      parentWorkflow: this.parentWorkflow,
      value: {},
      context: {} as WorkflowRunState['context'],
      activePaths: [],
      activeStepsPath: {},
      serializedStepGraph: this.serializedStepGraph,
      suspendedPaths: {},
      resumeLabels: {},
      waitingPaths: {},
      result: undefined,
      error: undefined,
      timestamp: Date.now(),
    };
    if (this.storageVersion === 2) {
      await this.runStorage.writeSnapshot({ ...initialSnapshot, ...lifecycleExecution }, this.resourceId, {
        ifAbsent: true,
      });
      return;
    }
    const admission = {
      workflowName: this.workflowId,
      runId: this.runId,
      resourceId: this.resourceId,
      snapshot: {
        ...(this.executionEngine.options.pruneSnapshot
          ? this.executionEngine.options.pruneSnapshot({ snapshot: initialSnapshot, workflowStatus: 'pending' })
          : initialSnapshot),
        executionGeneration: lifecycleExecution.executionGeneration,
        lifecycleResumeAttempt: lifecycleExecution.lifecycleResumeAttempt,
        lifecycleStepStates: lifecycleExecution.lifecycleStepStates,
      },
    };
    if (createIfAbsent) {
      await workflowsStore.createWorkflowSnapshotIfAbsent(admission);
      return;
    }
    await workflowsStore.persistWorkflowSnapshot(admission);
  }

  #getParentWorkflow(parent: NestedWorkflowParent) {
    if (!this.#mastra) {
      return undefined;
    }

    if (this.#mastra.__hasInternalWorkflow(parent.workflowId, parent.runId)) {
      return this.#mastra.__getInternalWorkflow(parent.workflowId, parent.runId);
    }

    return this.#mastra.getWorkflowById(parent.workflowId);
  }

  #wakeParentWorkflow({
    requestContext,
    actor,
  }: {
    requestContext?: RequestContext<TRequestContext>;
    actor?: ActorSignal;
  }): void {
    if (!this.parentWorkflow || !this.#mastra) {
      return;
    }

    const parent = this.parentWorkflow;
    void (async () => {
      const parentWorkflow = this.#getParentWorkflow(parent);
      if (!parentWorkflow) {
        throw new Error(`Parent workflow ${parent.workflowId} is not registered`);
      }
      const parentState = await parentWorkflow.getWorkflowRunById(parent.runId, { withNestedWorkflows: false });
      if (parentState?.status !== 'suspended') {
        return;
      }

      const parentRun = await parentWorkflow.createRun({ runId: parent.runId });
      await parentRun.resume({
        step: parent.stepId,
        forEachIndex: parent.foreachIndex,
        requestContext,
        actor,
      });
    })().catch(error => {
      // Another process took the parent's run over; the parent's claim already logged that.
      if (runFenceConflictOf(error)?.runId === parent.runId) return;
      this.#mastra?.getLogger()?.error('Failed to resume parent workflow after nested child completion.', error);
    });
  }

  /**
   * Whether the run has already finished, according to either its in-memory status or its persisted snapshot.
   * The snapshot covers runs finished by another Run instance; the in-memory status covers runs without storage
   * or whose terminal snapshot was not persisted.
   */
  protected async hasReachedTerminalStatus(): Promise<boolean> {
    if (TERMINAL_WORKFLOW_RUN_STATUSES.has(this.workflowRunStatus)) return true;
    try {
      const header = await this.runStorage.loadHeader();
      return !!header && TERMINAL_WORKFLOW_RUN_STATUSES.has(header.status);
    } catch {
      return false;
    }
  }

  /**
   * Cancels a canceled run's suspended nested runs. Running nested runs are canceled through the abort signal.
   * `header` is what the cancel just read or stored, so it isn't read again.
   * @throws When reading this run, or reading or updating a nested run, fails.
   */
  protected async cancelSuspendedNestedRuns(header?: WorkflowRunHeader): Promise<void> {
    const workflowsStore = await this.mastra?.getStorage()?.getStore('workflows');
    if (!workflowsStore) return;
    const run = await loadRunForCancel(
      workflowsStore,
      { workflowName: this.workflowId, runId: this.runId },
      this.storageVersion,
      header,
    );
    if (run?.header.status === 'canceled') await cancelSuspendedNestedRuns(workflowsStore, run);
  }

  /**
   * Cancels the workflow execution.
   * This aborts any running execution and, for durable runs, updates the
   * workflow status to 'canceled' in storage.
   */
  async cancel() {
    if (this.restoreCommittedTerminalStatus()) {
      // An earlier cancel can have stopped between this run and its nested runs, so a retry finishes them.
      if (this.workflowRunStatus === 'canceled' && !this.transientExecution) await this.cancelSuspendedNestedRuns();
      return;
    }

    const workflowsStore = this.transientExecution ? undefined : await this.mastra?.getStorage()?.getStore('workflows');
    if (this.restoreCommittedTerminalStatus()) return;
    if (
      this.transientExecution &&
      (this.workflowRunStatus === 'success' ||
        this.workflowRunStatus === 'failed' ||
        this.workflowRunStatus === 'canceled' ||
        this.workflowRunStatus === 'tripwire' ||
        this.workflowRunStatus === 'bailed' ||
        this.workflowRunStatus === 'skipped') &&
      !this.hasActiveLifecycleExecution(this.#executionGeneration)
    ) {
      return;
    }
    let snapshot: WorkflowRunHeader | null | undefined;
    try {
      snapshot = workflowsStore && (await this.runStorage.loadHeader());
    } catch {
      snapshot = undefined;
    }
    if (this.restoreCommittedTerminalStatus()) return;

    if (
      snapshot &&
      (snapshot.status === 'success' ||
        snapshot.status === 'failed' ||
        snapshot.status === 'canceled' ||
        snapshot.status === 'tripwire' ||
        snapshot.status === 'bailed' ||
        snapshot.status === 'skipped')
    ) {
      this.workflowRunStatus = snapshot.status;
      if (snapshot.status === 'canceled') await this.cancelSuspendedNestedRuns(snapshot);
      return;
    }

    let reservedExecutionGeneration = snapshot?.executionGeneration;
    if (!reservedExecutionGeneration) {
      try {
        reservedExecutionGeneration = (await this.getLifecycleExecutionIdentity()).executionGeneration;
      } catch {
        // Identity reservation is best-effort here. Cancellation must still abort
        // and persist status when storage itself is unavailable.
      }
    }

    const cancellationController = this.abortController;
    const cancellationSpan = this.workflowRunSpan;
    const localGeneration = this.#executionGeneration;
    const localResumeAttempt = this.#lifecycleResumeAttempt;
    const isCurrentExecution = () =>
      this.#abortController === cancellationController &&
      this.#executionGeneration === localGeneration &&
      this.#lifecycleResumeAttempt === localResumeAttempt;

    let canceled: WorkflowRunHeader | null = null;
    let hasStoredRun = !!workflowsStore;
    if (workflowsStore) {
      const concurrentCas = workflowsStore.supportsConcurrentUpdates();
      let settleCancellation = () => {};
      const pendingCancellation = {
        executionGeneration: reservedExecutionGeneration,
        lifecycleResumeAttempt: snapshot?.lifecycleResumeAttempt ?? this.#lifecycleResumeAttempt,
        settled: new Promise<void>(resolve => {
          settleCancellation = resolve;
        }),
      };
      if (concurrentCas) this.#pendingCancellations.add(pendingCancellation);
      try {
        try {
          canceled = await this.runStorage.updateHeader({
            status: 'canceled',
            ...(concurrentCas
              ? {
                  expectedStatus: snapshot?.status ?? ['pending', 'running', 'suspended', 'paused', 'waiting'],
                  expectedExecutionGeneration: requireWorkflowExecutionGeneration(
                    reservedExecutionGeneration,
                    `Workflow cancellation ${this.workflowId}/${this.runId}`,
                  ),
                  expectedLifecycleResumeAttempt: snapshot?.lifecycleResumeAttempt ?? this.#lifecycleResumeAttempt,
                }
              : {}),
          });
        } catch (error) {
          // Stop local work on storage failure, but do not publish an uncommitted
          // cancellation as a durable terminal outcome.
          cancellationController.abort(WORKFLOW_CANCELLED_SYMBOL);
          if (isCurrentExecution()) this.markCanceled();
          cancellationSpan?.endTree({
            outcome: 'abort',
            stopReason: 'caller_cancelled',
            attributes: { status: 'canceled' },
          });
          throw error;
        }
        if (!isCurrentExecution()) {
          // The compare-and-set still landed durably on the loaded lineage. When
          // that lineage is the live one — a restart or time-travel claim
          // adopted it while this cancel was in flight — keep the admitted
          // cancellation on the live controller so the adoption cannot reset
          // it away.
          if (canceled?.executionGeneration && canceled.executionGeneration === this.#executionGeneration) {
            this.#admittedCancellation = {
              executionGeneration: canceled.executionGeneration,
              lifecycleResumeAttempt: canceled.lifecycleResumeAttempt ?? 0,
            };
            this.abortController.abort(WORKFLOW_CANCELLED_SYMBOL);
            markDurableCancelCommitted(this.abortController.signal);
            this.markCanceled();
          }
          return;
        }
        if (concurrentCas && !canceled) {
          const current = await this.runStorage.loadHeader();
          if (current || snapshot) {
            if (current && isCurrentExecution()) this.workflowRunStatus = current.status;
            return;
          }
          // This run was never stored, so no other owner can settle it: it is canceled here, as
          // without storage.
          hasStoredRun = false;
        }
        if (concurrentCas && canceled?.executionGeneration) {
          this.#admittedCancellation = {
            executionGeneration: canceled.executionGeneration,
            lifecycleResumeAttempt: canceled.lifecycleResumeAttempt ?? 0,
          };
        }
      } finally {
        settleCancellation();
        this.#pendingCancellations.delete(pendingCancellation);
      }
    }

    // Durable cancellation already won its storage transition. Without storage,
    // the engine's synchronous terminal commit remains the ownership boundary.
    if (!hasStoredRun && this.restoreCommittedTerminalStatus()) return;

    // Abort any running execution and update in-memory status
    cancellationController.abort(WORKFLOW_CANCELLED_SYMBOL);
    // A cancel request may have aborted this execution first; the durable
    // cancellation committed above now owns the outcome.
    if (hasStoredRun) markDurableCancelCommitted(cancellationController.signal);
    this.markCanceled();

    // A step may ignore abortSignal and never unwind through the engine, so
    // cancellation closes the entire workflow span tree eagerly.
    cancellationSpan?.endTree({ outcome: 'abort', stopReason: 'caller_cancelled', attributes: { status: 'canceled' } });
    if (hasStoredRun) await this.cancelSuspendedNestedRuns(canceled ?? undefined);

    const executionGeneration = reservedExecutionGeneration ?? this.#executionGeneration;
    const resumeAttempt = snapshot?.lifecycleResumeAttempt ?? this.#lifecycleResumeAttempt;
    // An actively running execution owns its terminal emission. Suspended,
    // waiting, and pending runs have no active engine to observe abort.
    if (executionGeneration && !this.hasActiveLifecycleExecution(executionGeneration)) {
      try {
        await publishWorkflowLifecycleEvent({
          pubsub: this.pubsub,
          workflowId: this.workflowId,
          runId: this.runId,
          executionGeneration,
          event: { type: 'workflow.canceled', resumeAttempt },
        });
        await publishWorkflowLifecycleEvent({
          pubsub: this.pubsub,
          workflowId: this.workflowId,
          runId: this.runId,
          executionGeneration,
          event: { type: 'workflow.finished', resumeAttempt, status: 'canceled' },
        });
      } catch {
        // Cancellation is already durable. Lifecycle delivery remains
        // best-effort when the configured transport is unavailable.
      }
    }
    if (this.transientExecution && !this.hasActiveLifecycleExecution(executionGeneration)) {
      this.cleanup?.();
    }
  }

  /**
   * Durably requests cancellation of one execution lineage.
   *
   * `cancel()` cancels whatever lineage storage holds when it loads the run,
   * so a delayed call can land on a successor. `requestCancel()` names its
   * lineage — this handle's active execution, or the generation and resume
   * attempt the caller observed — and writes with a compare-and-set on status,
   * generation and attempt, so a successor is never touched.
   *
   * A running or waiting lineage records the request and keeps its status.
   * The engine executing it, in this process or another, commits `canceled`
   * at its next step boundary; when this handle executes the lineage its abort
   * signal also fires at once. `restart()` and `resume()` commit `canceled`
   * instead of executing a lineage that carries a request, so a request
   * outlives the process that owned the execution. A pending, suspended or
   * paused lineage that no engine executes is canceled immediately, as is a
   * running or waiting one when the caller passes `noActiveExecution` because
   * it knows no engine executes it, for example while it holds the run's
   * external execution lease.
   *
   * Supported on the default engine with workflow storage that applies
   * compare-and-set updates and fenced step writes (in-memory, PostgreSQL,
   * LibSQL), where step writes cannot drop the request.
   */
  async requestCancel(input: WorkflowCancelRequestInput): Promise<WorkflowCancelRequestOutcome> {
    try {
      return await this.recordCancelRequest(input);
    } finally {
      // A handle created only to send the request never executes, so nothing
      // else would release it from the workflow's run cache.
      if (!this.isExecutingLifecycle()) this.cleanup?.();
    }
  }

  /** True while this handle executes, or has claimed in start(), its current lineage. */
  private isExecutingLifecycle(): boolean {
    return (
      this.#executionGeneration !== undefined &&
      (this.hasActiveLifecycleExecution(this.#executionGeneration) || this.workflowRunStatus === 'running')
    );
  }

  private async recordCancelRequest(input: WorkflowCancelRequestInput): Promise<WorkflowCancelRequestOutcome> {
    const {
      requestId,
      expectedExecutionGeneration,
      expectedLifecycleResumeAttempt,
      noActiveExecution,
      retainCancellationRequest,
    } = input;
    if (typeof requestId !== 'string' || requestId.length === 0) {
      throw new TypeError('requestCancel() requires a non-empty requestId');
    }
    if ((expectedExecutionGeneration === undefined) !== (expectedLifecycleResumeAttempt === undefined)) {
      throw new TypeError(
        'requestCancel() takes expectedExecutionGeneration and expectedLifecycleResumeAttempt together, or neither',
      );
    }
    if (
      expectedExecutionGeneration !== undefined &&
      (typeof expectedExecutionGeneration !== 'string' || expectedExecutionGeneration.length === 0)
    ) {
      throw new TypeError('requestCancel() requires a non-empty expectedExecutionGeneration');
    }
    if (
      expectedLifecycleResumeAttempt !== undefined &&
      (!Number.isSafeInteger(expectedLifecycleResumeAttempt) || expectedLifecycleResumeAttempt < 0)
    ) {
      throw new TypeError('requestCancel() requires a non-negative integer expectedLifecycleResumeAttempt');
    }
    if (noActiveExecution !== undefined && typeof noActiveExecution !== 'boolean') {
      throw new TypeError('requestCancel() takes a boolean noActiveExecution');
    }
    if (noActiveExecution === true && expectedExecutionGeneration === undefined) {
      throw new TypeError(
        'requestCancel() with noActiveExecution requires expectedExecutionGeneration and expectedLifecycleResumeAttempt',
      );
    }
    if (retainCancellationRequest !== undefined && typeof retainCancellationRequest !== 'boolean') {
      throw new TypeError('requestCancel() takes a boolean retainCancellationRequest');
    }
    if (retainCancellationRequest === true && expectedExecutionGeneration === undefined) {
      throw new TypeError('requestCancel() with retainCancellationRequest requires an explicit execution lineage');
    }
    if (this.transientExecution) throw new Error('Transient workflow runs cannot record a cancel request');
    // Other engines notify their own runtime on cancel() and do not read the
    // request at their step boundaries.
    if (this.workflowEngineType !== 'default' || !(this.executionEngine instanceof DefaultExecutionEngine)) {
      throw new Error(`requestCancel() is not supported on ${this.workflowEngineType} workflows`);
    }
    const executionGeneration = expectedExecutionGeneration ?? this.#executionGeneration;
    const lifecycleResumeAttempt = expectedLifecycleResumeAttempt ?? this.#lifecycleResumeAttempt;
    if (!executionGeneration) {
      throw new Error(
        `Workflow run ${this.workflowId}/${this.runId} has no execution lineage on this handle; ` +
          'pass expectedExecutionGeneration and expectedLifecycleResumeAttempt',
      );
    }
    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    // A store whose step writes replace the whole snapshot could drop a
    // request written between its load and its write.
    if (
      !workflowsStore?.supportsConcurrentUpdates() ||
      workflowsStore.getWorkflowResumeCapabilities()?.fencedStepUpdateVersion !== 1
    ) {
      throw new Error('requestCancel() requires workflow storage with compare-and-set updates and fenced step writes');
    }
    if (
      retainCancellationRequest === true &&
      workflowsStore.getWorkflowResumeCapabilities()?.retainedCancelRequestVersion !== 1
    ) {
      throw new Error('requestCancel() retention requires workflow storage with atomic cancellation-marker updates');
    }
    const lineage = { executionGeneration, lifecycleResumeAttempt };
    // start() persists `running` only once its first step starts, so a run
    // whose execution this handle has begun can still read `pending`. That
    // includes the onStart preflight, after start() claimed the lineage and
    // before the engine is entered.
    const executedHere = () =>
      this.isCurrentLifecycleAttempt(executionGeneration, lifecycleResumeAttempt) &&
      (this.hasActiveLifecycleExecution(executionGeneration) || this.workflowRunStatus === 'running');

    // This is the first retained request's occurrence, not a reconstruction of
    // a historical cancellation time absent from older snapshots. CAS and
    // replays keep the first persisted marker, including this timestamp.
    const requestedAt = Date.now();

    // Each failed compare-and-set means the row changed under this call; the
    // next read reports where it went.
    for (let attempt = 0; attempt < WORKFLOW_CANCEL_REQUEST_CAS_ATTEMPTS; attempt++) {
      const snapshot = await workflowsStore.loadWorkflowSnapshot({ workflowName: this.workflowId, runId: this.runId });
      if (!snapshot) return { status: 'not_found' };
      if (
        snapshot.executionGeneration !== executionGeneration ||
        (snapshot.lifecycleResumeAttempt ?? 0) !== lifecycleResumeAttempt
      ) {
        return {
          status: 'lineage_moved',
          executionGeneration: snapshot.executionGeneration,
          lifecycleResumeAttempt: snapshot.lifecycleResumeAttempt ?? 0,
        };
      }
      if (
        isTerminalWorkflowRunStatus(snapshot.status) &&
        !(retainCancellationRequest === true && snapshot.status === 'canceled')
      ) {
        return { status: 'terminal', runStatus: snapshot.status };
      }
      const existing = workflowCancelRequestFor(snapshot.cancelRequest, lineage);
      const cancelRequest: WorkflowCancelRequestV1 = existing ?? {
        version: 1,
        requestId,
        executionGeneration,
        lifecycleResumeAttempt,
        requestedAt,
      };
      if (retainCancellationRequest === true && existing && snapshot.status === 'canceled') {
        return { status: 'canceled', cancelRequest: existing };
      }

      // With noActiveExecution the caller vouches that no engine executes the
      // lineage, so a running or waiting one is canceled like a suspended one.
      const executing =
        noActiveExecution !== true &&
        (WORKFLOW_CANCEL_REQUEST_EXECUTING_STATUSES.includes(snapshot.status) ||
          (snapshot.status === 'pending' && executedHere()));
      if (executing) {
        if (existing) {
          this.abortLocalLineageForRequest(existing);
          return { status: 'already_requested', cancelRequest: existing };
        }
        const written = await this.runStorage.updateHeader({
          cancelRequest,
          ...(workflowsStore.getWorkflowResumeCapabilities()?.retainedCancelRequestVersion === 1
            ? { expectedCancelRequest: snapshot.cancelRequest ?? null }
            : {}),
          expectedStatus: snapshot.status,
          expectedExecutionGeneration: executionGeneration,
          expectedLifecycleResumeAttempt: lifecycleResumeAttempt,
        });
        if (!written) continue;
        // A local execution that ended before its first write leaves the run
        // pending, where nothing would observe the request; cancel it instead.
        if (snapshot.status === 'pending' && !executedHere()) continue;
        this.abortLocalLineageForRequest(cancelRequest);
        return { status: 'requested', cancelRequest };
      }

      const canceled = await commitWorkflowLineageCancellation({
        workflowsStore,
        workflowName: this.workflowId,
        runId: this.runId,
        expectedStatus: snapshot.status,
        executionGeneration,
        lifecycleResumeAttempt,
        ...(retainCancellationRequest === true
          ? { cancelRequest, expectedCancelRequest: snapshot.cancelRequest ?? null }
          : {}),
      });
      if (!canceled) continue;
      if (snapshot.status !== 'canceled') await this.settleCommittedLineageCancellation(lineage);
      return { status: 'canceled', ...(retainCancellationRequest === true ? { cancelRequest } : {}) };
    }
    throw new Error(
      `Workflow run ${this.workflowId}/${this.runId} changed on every cancel request attempt; read it again before retrying`,
    );
  }

  /**
   * Fires this handle's abort signal when it is executing the requested
   * lineage, or has claimed it in start()'s onStart preflight.
   */
  private abortLocalLineageForRequest(cancelRequest: WorkflowCancelRequestV1): void {
    if (
      this.isCurrentLifecycleAttempt(cancelRequest.executionGeneration, cancelRequest.lifecycleResumeAttempt) &&
      (this.hasActiveLifecycleExecution(cancelRequest.executionGeneration) || this.workflowRunStatus === 'running')
    ) {
      this.abortController.abort(new WorkflowCancelRequestedError(cancelRequest));
    }
  }

  /**
   * Local bookkeeping after this handle committed `canceled` for a lineage it
   * was not executing, mirroring `cancel()`: an engine this handle starts on
   * that lineage later treats the cancellation as its own, and the terminal
   * lifecycle sequence is published when no local engine will publish it.
   */
  private async settleCommittedLineageCancellation(lineage: {
    executionGeneration: string;
    lifecycleResumeAttempt: number;
  }): Promise<void> {
    const { executionGeneration, lifecycleResumeAttempt } = lineage;
    if (this.isCurrentLifecycleAttempt(executionGeneration, lifecycleResumeAttempt)) {
      this.#admittedCancellation = { executionGeneration, lifecycleResumeAttempt };
      this.abortController.abort(WORKFLOW_CANCELLED_SYMBOL);
      this.workflowRunStatus = 'canceled';
    }
    if (this.hasActiveLifecycleExecution(executionGeneration)) return;
    try {
      await publishWorkflowLifecycleEvent({
        pubsub: this.pubsub,
        workflowId: this.workflowId,
        runId: this.runId,
        executionGeneration,
        event: { type: 'workflow.canceled', resumeAttempt: lifecycleResumeAttempt },
      });
      await publishWorkflowLifecycleEvent({
        pubsub: this.pubsub,
        workflowId: this.workflowId,
        runId: this.runId,
        executionGeneration,
        event: { type: 'workflow.finished', resumeAttempt: lifecycleResumeAttempt, status: 'canceled' },
      });
    } catch {
      // Cancellation is already durable. Lifecycle delivery remains
      // best-effort when the configured transport is unavailable.
    }
  }

  /**
   * `restart()` and `resume()` honour a cancel request recorded for the
   * lineage they would otherwise execute: they commit `canceled` with the
   * lineage compare-and-set and return the canceled result. When that
   * compare-and-set loses because the lineage's own engine already honoured
   * the request, the stored cancellation is returned. Returns undefined when
   * the snapshot carries no request for its own lineage, or when the row moved
   * on otherwise — the caller's own claim then fails as it always has.
   */
  private async commitRequestedCancellationInsteadOfExecuting(
    workflowsStore: WorkflowsStorage | undefined,
    snapshot: WorkflowRunState,
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion> | undefined> {
    if (
      !workflowsStore?.supportsConcurrentUpdates() ||
      !snapshot.executionGeneration ||
      isTerminalWorkflowRunStatus(snapshot.status)
    ) {
      return undefined;
    }
    const lineage = {
      executionGeneration: snapshot.executionGeneration,
      lifecycleResumeAttempt: snapshot.lifecycleResumeAttempt ?? 0,
    };
    if (!workflowCancelRequestFor(snapshot.cancelRequest, lineage)) return undefined;
    const canceled = await commitWorkflowLineageCancellation({
      workflowsStore,
      workflowName: this.workflowId,
      runId: this.runId,
      expectedStatus: snapshot.status,
      ...lineage,
    });
    let settled: WorkflowRunState | null | undefined = canceled;
    if (canceled) {
      await this.settleCommittedLineageCancellation(lineage);
    } else {
      settled = await workflowsStore.loadWorkflowSnapshot({ workflowName: this.workflowId, runId: this.runId });
      if (
        settled?.status !== 'canceled' ||
        settled.executionGeneration !== lineage.executionGeneration ||
        (settled.lifecycleResumeAttempt ?? 0) !== lineage.lifecycleResumeAttempt
      ) {
        return undefined;
      }
    }
    // A cached handle can still be executing this lineage in-process; its
    // engine owns cleanup then.
    if (!this.hasActiveLifecycleExecution(lineage.executionGeneration)) {
      this.workflowRunStatus = 'canceled';
      this.cleanup?.();
    }
    return {
      ...reconstructWorkflowResultBase<TState, TInput>(settled ?? snapshot, this.runId),
      status: 'canceled',
    } as unknown as WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>;
  }

  protected hasActiveLifecycleExecution(executionGeneration: string | undefined): boolean {
    return executionGeneration !== undefined && (this.#activeExecutionGenerations.get(executionGeneration) ?? 0) > 0;
  }

  protected isCurrentLifecycleExecution(executionGeneration: string | undefined): boolean {
    return executionGeneration !== undefined && this.#executionGeneration === executionGeneration;
  }

  protected claimPendingLifecycleExecution(): {
    executionGeneration: WorkflowExecutionGeneration;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: WorkflowStepLifecycleStateMap;
  } {
    if (this.workflowRunStatus !== 'pending') {
      throw new Error(`Workflow run ${this.workflowId}/${this.runId} lifecycle execution admission is stale`);
    }
    const lifecycleExecution = this.startLifecycleExecution();
    this.workflowRunStatus = 'running';
    return lifecycleExecution;
  }

  private isCurrentLifecycleAttempt(executionGeneration: string, lifecycleResumeAttempt: number): boolean {
    return this.#executionGeneration === executionGeneration && this.#lifecycleResumeAttempt === lifecycleResumeAttempt;
  }

  private commitTerminalStatus(
    executionGeneration: WorkflowExecutionGeneration,
    status: WorkflowRunStatus,
    lifecycleResumeAttempt: number,
  ): void {
    if (!this.isCurrentLifecycleAttempt(executionGeneration, lifecycleResumeAttempt)) return;
    const committed = this.#committedTerminalStatus;
    if (committed && committed.executionGeneration === executionGeneration && committed.status !== status) {
      throw new Error(
        `Workflow run ${this.workflowId}/${this.runId} cannot replace committed terminal status ${committed.status} with ${status}`,
      );
    }
    this.#committedTerminalStatus = { executionGeneration, status };
    this.workflowRunStatus = status;
  }

  private restoreCommittedTerminalStatus(): boolean {
    const committed = this.#committedTerminalStatus;
    if (!committed || committed.executionGeneration !== this.#executionGeneration) return false;
    this.workflowRunStatus = committed.status;
    return true;
  }

  private isCancellationAdmitted = async (
    executionGeneration: string,
    lifecycleResumeAttempt: number,
  ): Promise<boolean> => {
    await Promise.all(
      [...this.#pendingCancellations]
        .filter(
          pending =>
            pending.executionGeneration === executionGeneration &&
            pending.lifecycleResumeAttempt === lifecycleResumeAttempt,
        )
        .map(pending => pending.settled),
    );
    return (
      this.#admittedCancellation?.executionGeneration === executionGeneration &&
      this.#admittedCancellation.lifecycleResumeAttempt === lifecycleResumeAttempt
    );
  };

  private assertDurableLifecycleOperation(operation: 'resume' | 'restart' | 'time travel'): void {
    if (this.transientExecution) {
      throw new Error(`Transient workflow runs cannot ${operation}`);
    }
  }

  async #withActiveExecution<T>(executionGeneration: string, execute: () => Promise<T>): Promise<T> {
    this.#activeExecutionGenerations.set(
      executionGeneration,
      (this.#activeExecutionGenerations.get(executionGeneration) ?? 0) + 1,
    );
    try {
      return await execute();
    } finally {
      const remaining = (this.#activeExecutionGenerations.get(executionGeneration) ?? 1) - 1;
      if (remaining === 0) this.#activeExecutionGenerations.delete(executionGeneration);
      else this.#activeExecutionGenerations.set(executionGeneration, remaining);
    }
  }

  async #validateSchema<TInput>(schema: StandardSchemaWithJSON<TInput>, data: TInput, type: string) {
    if (jsonSchemaValidatorLoading()) await jsonSchemaValidatorReady();
    const validatedInputData = await schema['~standard'].validate(data);

    if (validatedInputData.issues) {
      throw new MastraError({
        category: ErrorCategory.USER,
        domain: ErrorDomain.MASTRA_WORKFLOW,
        id: 'WORKFLOW_SCHEMA_VALIDATION_FAILED',
        text:
          `Invalid ${type}: \n` + validatedInputData.issues.map(e => `- ${e.path?.join('.')}: ${e.message}`).join('\n'),
        details: { type },
      });
    }

    return validatedInputData.value;
  }

  protected async _validateInput(inputData?: TInput) {
    if (!this.validateInputs || !this.inputSchema) {
      return inputData;
    }

    const validated = await this.#validateSchema(this.inputSchema, inputData, 'input data');
    if (
      inputData &&
      typeof inputData === 'object' &&
      'part' in inputData &&
      validated &&
      typeof validated === 'object' &&
      'part' in validated
    ) {
      carryToolTerminalSource((inputData as { part?: unknown }).part, (validated as { part?: unknown }).part);
    }
    return validated;
  }

  protected async _validateInitialState(initialState?: TState) {
    if (!this.validateInputs || !this.stateSchema) {
      // Copy so step state writes never mutate the caller's object across runs.
      return copyState(initialState);
    }

    return this.#validateSchema(this.stateSchema, initialState, 'initial data');
  }

  protected async _validateRequestContext(requestContext?: RequestContext) {
    if (this.validateInputs && this.requestContextSchema) {
      if (jsonSchemaValidatorLoading()) await jsonSchemaValidatorReady();
      const contextValues = getRequestContextInputValues(requestContext);
      const validation = this.requestContextSchema['~standard'].validate(contextValues);

      if (validation instanceof Promise) {
        throw new Error('Your schema is async, which is not supported. Please use a sync schema.');
      }

      if (!('value' in validation)) {
        const errors = validation.issues;
        throw new Error(
          `Request context validation failed for workflow '${this.workflowId}': \n` +
            errors
              .map(e => {
                const pathStr = e.path?.map(p => (typeof p === 'object' ? p.key : p)).join('.');
                return `- ${pathStr}: ${e.message}`;
              })
              .join('\n'),
        );
      }
    }
  }

  protected async _validateResumeData<TResume>(resumeData: TResume, suspendedStep?: StepWithComponent) {
    if (!this.validateInputs || !suspendedStep?.resumeSchema) {
      return resumeData;
    }

    return this.#validateSchema(suspendedStep.resumeSchema, resumeData, 'resume data');
  }

  protected async _validateTimetravelInputData<TInput>(
    inputData: TInput,
    step: Step<string, any, TInput, any, any, any, TEngineType, any>,
  ) {
    if (!this.validateInputs || !step?.inputSchema) {
      return inputData;
    }

    return this.#validateSchema(step.inputSchema, inputData, 'inputData');
  }

  protected async _resolveTimetravelInputData(inputData: unknown, steps: string[]) {
    if (steps.length !== 1) {
      return inputData;
    }
    const step = this.workflowSteps[steps[0]!]!;
    // Only top-level foreach entries are detected; foreach nested in parallel/conditional is out of scope.
    const isForeachEntry = this.executionGraph.steps.some(
      entry => entry.type === 'foreach' && getSingleStepEntryId(entry.step) === steps[0],
    );
    if (isForeachEntry && this.validateInputs && inputData !== undefined) {
      if (!Array.isArray(inputData)) {
        throw new MastraError({
          category: ErrorCategory.USER,
          domain: ErrorDomain.MASTRA_WORKFLOW,
          id: 'WORKFLOW_SCHEMA_VALIDATION_FAILED',
          text: 'Invalid inputData: \n- : Expected an array for foreach step',
          details: { type: 'inputData' },
        });
      }
      if (!step?.inputSchema) {
        return inputData;
      }
      return Promise.all(inputData.map(item => this._validateTimetravelInputData(item, step)));
    }
    if (!inputData) {
      return inputData;
    }
    return this._validateTimetravelInputData(inputData, step);
  }

  protected _resolveTimetravelSnapshotState(_snapshot: WorkflowRunState): Record<string, unknown> | undefined {
    return undefined;
  }

  protected _start(
    params: (TInput extends unknown
      ? {
          inputData?: TInput;
        }
      : {
          inputData: TInput;
        }) &
      (TState extends unknown
        ? {
            initialState?: TState;
          }
        : {
            initialState: TState;
          }) & {
        requestContext?: RequestContext<TRequestContext>;
        outputWriter?: OutputWriter;
        tracingOptions?: TracingOptions;
        format?: 'legacy' | 'vnext' | undefined;
        outputOptions?: {
          includeState?: boolean;
          includeResumeLabels?: boolean;
        };
        perStep?: boolean;
        actor?: ActorSignal;
      } & Partial<ObservabilityContext>,
    onDispatched?: () => void,
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    return this.runExecution(executionEpoch => this.#executeStart(executionEpoch, params, onDispatched));
  }

  async #executeStart(
    executionEpoch: number,
    {
      inputData,
      initialState,
      requestContext,
      outputWriter,
      tracingOptions,
      format,
      outputOptions,
      perStep,
      actor,
      ...rest
    }: Parameters<Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>['_start']>[0],
    onDispatched?: () => void,
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    const inheritedState = this.inheritedState;
    this.inheritedState = undefined;
    try {
      if (this.transientExecution && perStep) {
        throw new Error('Transient workflow runs cannot use per-step execution');
      }
      const observabilityContext = resolveObservabilityContext(rest);
      // note: this span is ended inside this.executionEngine.execute()
      const workflowSpan = getOrCreateSpan({
        type: SpanType.WORKFLOW_RUN,
        outcome: null,
        name: `workflow run: '${this.workflowId}'`,
        entityType: EntityType.WORKFLOW_RUN,
        entityId: this.workflowId,
        entityName: this.workflowId,
        input: inputData,
        metadata: {
          resourceId: this.resourceId,
          runId: this.runId,
        },
        tracingPolicy: this.tracingPolicy,
        tracingOptions,
        tracingContext: observabilityContext.tracingContext,
        requestContext: requestContext as RequestContext,
        mastra: this.#mastra,
      });

      this.workflowRunSpan = workflowSpan;
      const traceId = workflowSpan?.externalTraceId;
      const spanId = workflowSpan?.id;
      let preflightExecutionGeneration: WorkflowExecutionGeneration | undefined;
      // execute() owns the success/error terminalization once it starts. Any
      // validation, admission, or onStart rejection must end the span here.
      const { inputDataToUse, initialStateToUse, startedFromSnapshot, lifecycleExecution } = await (async () => {
        const validatedInput = await this._validateInput(inputData);
        const validatedState = await this._validateInitialState(initialState ?? ({} as TState));
        // Capture the nested hand-back baseline after stateSchema validation and before
        // `onStart`, so in-place state mutations performed by `onStart` propagate to the parent.
        const preOnStartState = this.parentWorkflow ? toJsonState(validatedState) : undefined;
        await this._validateRequestContext(requestContext as RequestContext);

        if (this.workflowRunStatus !== 'pending') {
          throw new Error(`Workflow run ${this.workflowId}/${this.runId} lifecycle execution admission is stale`);
        }
        const admittedLifecycleExecution = this.startLifecycleExecution();
        if (!this.transientExecution) {
          await this.#admitLateBoundPendingRun(admittedLifecycleExecution);
          await this.assertLifecycleExecutionAdmission(admittedLifecycleExecution);
        }

        // Claim this handle before invoking user code. A stale handle cannot run
        // onStart, and a second start on this handle fails while the hook awaits.
        this.workflowRunStatus = 'running';
        preflightExecutionGeneration = admittedLifecycleExecution.executionGeneration;
        await this.executionEngine.invokeStartCallback({
          runId: this.runId,
          workflowId: this.workflowId,
          resourceId: this.resourceId,
          getInitData: () => validatedInput,
          requestContext: (requestContext ?? new RequestContext()) as RequestContext,
          state: validatedState as Record<string, any>,
        });
        if (
          this.workflowRunStatus !== 'running' ||
          this.#executionGeneration !== admittedLifecycleExecution.executionGeneration
        ) {
          throw new Error(`Workflow run ${this.workflowId}/${this.runId} lifecycle execution admission is stale`);
        }

        return {
          inputDataToUse: validatedInput,
          initialStateToUse: validatedState,
          startedFromSnapshot: preOnStartState,
          lifecycleExecution: admittedLifecycleExecution,
        };
      })().catch(error => {
        if (
          preflightExecutionGeneration === this.#executionGeneration &&
          this.workflowRunStatus === 'running' &&
          !this.hasActiveLifecycleExecution(preflightExecutionGeneration)
        ) {
          this.workflowRunStatus = 'pending';
        }
        workflowSpan?.error({ error: error as Error });
        throw error;
      });

      if (this.parentWorkflow) this.startedFromState = startedFromSnapshot;

      // Upstream #24673: startAsync() resolves only once dispatch is durable. The admitted
      // `pending` row carries no input (createRun writes `context: {}` for a top-level run), so a
      // crash after startAsync() resolved would leave nothing to restart from. Record the
      // dispatch as a `waiting` snapshot with the input, the persisted request context (no auth
      // token) and this execution's lifecycle tuple, so restart() replays the first entry.
      let held: WorkflowRunOwnership | { owner: RunOwnershipRecord | null } | undefined;
      if (onDispatched && !this.transientExecution) {
        held = await this.#claimOwnership(true);
        try {
          const shouldPersistSnapshot =
            this.executionEngine.getRunPersistenceOverride(this.runId) ??
            this.executionEngine.options.shouldPersistSnapshot;
          if (shouldPersistSnapshot({ workflowStatus: 'waiting', stepResults: {} })) {
            const workflowsStore = await this.mastra?.getStorage()?.getStore('workflows');
            const dispatchSnapshot: WorkflowRunState = {
              runId: this.runId,
              status: 'waiting',
              parentWorkflow: this.parentWorkflow,
              value: initialStateToUse as Record<string, any>,
              context: inputDataToUse !== undefined ? ({ input: inputDataToUse } as any) : ({} as any),
              requestContext: getPersistedRequestContext(
                (requestContext ?? new RequestContext()).toJSON(),
                this.executionEngine,
              ),
              activePaths: [0],
              activeStepsPath: {},
              serializedStepGraph: this.serializedStepGraph,
              suspendedPaths: {},
              resumeLabels: {},
              waitingPaths: {},
              timestamp: Date.now(),
            };
            const snapshotToPersist = {
              ...(this.executionEngine.options.pruneSnapshot
                ? this.executionEngine.options.pruneSnapshot({
                    snapshot: dispatchSnapshot,
                    workflowStatus: 'waiting',
                  })
                : dispatchSnapshot),
              ...lifecycleExecution,
            };
            try {
              const ownership = 'release' in held ? held : UNCLAIMED_WORKFLOW_RUN;
              await ownership.run(this.runId, async () => {
                if (this.storageVersion === 2) {
                  await this.runStorage.writeSnapshot({ ...dispatchSnapshot, ...lifecycleExecution }, this.resourceId);
                } else if (workflowsStore?.getWorkflowResumeCapabilities()?.fencedStepUpdateVersion === 1) {
                  // Fenced like every other write of this lineage: a cancellation (or a newer
                  // generation) that committed while onStart ran is never overwritten.
                  const dispatched = await workflowsStore.persistWorkflowStepUpdate({
                    workflowName: this.workflowId,
                    runId: this.runId,
                    resourceId: this.resourceId,
                    expectedExecutionGeneration: lifecycleExecution.executionGeneration,
                    expectedLifecycleResumeAttempt: lifecycleExecution.lifecycleResumeAttempt,
                    snapshot: snapshotToPersist,
                  });
                  if (dispatched.status !== 'persisted') {
                    throw new Error(
                      `Workflow run ${this.workflowId}/${this.runId} lifecycle execution admission is stale`,
                    );
                  }
                } else {
                  await workflowsStore?.persistWorkflowSnapshot({
                    workflowName: this.workflowId,
                    runId: this.runId,
                    resourceId: this.resourceId,
                    snapshot: snapshotToPersist,
                  });
                }
              });
            } catch (error) {
              workflowSpan?.error({ error: error as Error });
              throw error;
            }
          }
          this.workflowRunStatus = 'running';
          onDispatched();
        } catch (error) {
          if ('release' in held) await held.release();
          throw error;
        }
      } else onDispatched?.();

      const result = await this.#withActiveExecution(lifecycleExecution.executionGeneration, () =>
        // Upstream #25579: hold the boot-recovery ownership lease while this process drives the run.
        this.#executeOwned(
          () =>
            this.executionEngine.execute<
              TState,
              TInput,
              WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>
            >({
              workflowId: this.workflowId,
              runId: this.runId,
              parentWorkflow: this.parentWorkflow,
              transientExecution: this.transientExecution,
              ...lifecycleExecution,
              resourceId: this.resourceId,
              disableScorers: this.disableScorers,
              graph: this.executionGraph,
              serializedStepGraph: this.serializedStepGraph,
              input: inputDataToUse,
              initialState: initialStateToUse,
              firstAdmission: true,
              storageVersion: this.storageVersion,
              inheritedState,
              pubsub: this.pubsub,
              retryConfig: this.retryConfig,
              requestContext: (requestContext ?? new RequestContext()) as RequestContext,
              actor,
              abortController: this.abortController,
              outputWriter,
              workflowSpan,
              format,
              outputOptions,
              perStep,
              commitTerminalStatus: status =>
                this.commitTerminalStatus(
                  lifecycleExecution.executionGeneration,
                  status,
                  lifecycleExecution.lifecycleResumeAttempt,
                ),
              isCancellationAdmitted: this.isCancellationAdmitted,
            }),
          held,
        ),
      );

      if (
        this.isCurrentLifecycleAttempt(
          lifecycleExecution.executionGeneration,
          lifecycleExecution.lifecycleResumeAttempt,
        )
      ) {
        this.applyExecutionStatus(result.status, executionEpoch);
        await this.releaseAfterExecution(result.status, executionEpoch);
      }

      result.traceId = traceId;
      result.spanId = spanId;
      return result;
    } catch (error) {
      if (this.transientExecution && !this.hasActiveLifecycleExecution(this.#executionGeneration)) {
        this.cleanup?.();
      }
      throw error;
    }
  }

  /**
   * Starts the workflow execution with the provided input
   * @param input The input data for the workflow
   * @returns A promise that resolves to the workflow output
   */
  async start(
    args: (TInput extends unknown
      ? {
          inputData?: TInput;
        }
      : {
          inputData: TInput;
        }) &
      (TState extends unknown
        ? {
            initialState?: TState;
          }
        : {
            initialState: TState;
          }) & {
        requestContext?: RequestContext<TRequestContext>;
      } & WorkflowRunStartOptions,
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    return this._start(args);
  }

  /**
   * Starts the workflow execution without waiting for completion (fire-and-forget).
   * Returns immediately with the runId. The workflow executes in the background.
   * Use this when you don't need to wait for the result or want to avoid polling failures.
   * @param args The input data and configuration for the workflow
   * @returns A promise that resolves with the runId (and an observable execution promise) after startup
   * validation, lifecycle hooks, and dispatch, or rejects if any of those operations fail
   */
  async startAsync(
    args: (TInput extends unknown
      ? {
          inputData?: TInput;
        }
      : {
          inputData: TInput;
        }) &
      (TState extends unknown
        ? {
            initialState?: TState;
          }
        : {
            initialState: TState;
          }) & {
        requestContext?: RequestContext<TRequestContext>;
      } & WorkflowRunStartOptions,
  ): Promise<{ runId: string; execution?: Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> }> {
    let notifyStarted!: () => void;
    const started = new Promise<void>(resolve => {
      notifyStarted = resolve;
    });
    const execution = this._start(args, notifyStarted);

    // Surface startup failures, but don't wait for the workflow to finish (upstream #24673).
    await Promise.race([started, execution]);

    void execution.catch(error => {
      // Another process took the run over and drives it now; the claim already logged that.
      if (runFenceConflictOf(error)?.runId === this.runId) return;
      this.mastra?.getLogger()?.error(`[Workflow ${this.workflowId}] Background execution failed:`, error);
    });
    return { runId: this.runId, execution };
  }

  /**
   * Starts the workflow execution with the provided input as a stream
   * @param input The input data for the workflow
   * @returns A promise that resolves to the workflow output
   */
  streamLegacy(
    {
      inputData,
      requestContext,
      onChunk,
      tracingOptions,
      actor,
      ...rest
    }: (TInput extends unknown
      ? {
          inputData?: TInput;
        }
      : {
          inputData: TInput;
        }) & {
      requestContext?: RequestContext<TRequestContext>;
      onChunk?: (chunk: StreamEvent) => Promise<unknown>;
      tracingOptions?: TracingOptions;
      actor?: ActorSignal;
    } & Partial<ObservabilityContext> = {} as (TInput extends unknown
      ? {
          inputData?: TInput;
        }
      : {
          inputData: TInput;
        }) & {
      requestContext?: RequestContext<TRequestContext>;
      onChunk?: (chunk: StreamEvent) => Promise<unknown>;
      tracingOptions?: TracingOptions;
      actor?: ActorSignal;
    } & Partial<ObservabilityContext>,
  ): {
    stream: ReadableStream<StreamEvent>;
    getWorkflowState: () => Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>>;
  } {
    const observabilityContext = resolveObservabilityContext(rest);
    if (this.closeStreamAction) {
      return {
        stream: this.observeStreamLegacy().stream,
        getWorkflowState: () => this.executionResults!,
      };
    }

    const { readable, writable } = new TransformStream<StreamEvent, StreamEvent>();

    const writer = writable.getWriter();
    const unwatch = this.watch(async event => {
      try {
        const e: any = {
          ...event,
          type: event.type.replace('workflow-', ''),
        };
        // watch events are data stream events, so we need to cast them to the correct type
        await writer.write(e as any);
        if (onChunk) {
          await onChunk(e as any);
        }
      } catch {
        // Stream observers are best-effort and must not fail workflow execution.
      }
    });

    const closeStreamAction = async () => {
      await this.pubsub.publish(`workflow.events.v2.${this.runId}`, {
        type: 'watch',
        runId: this.runId,
        data: { type: 'workflow-finish', payload: { runId: this.runId } },
      });
      unwatch();

      try {
        await Promise.allSettled(this.#observerHandlers.map(handler => handler()));
        this.#observerHandlers = [];
        await writer.close();
      } catch (err) {
        this.mastra?.getLogger()?.error('Error closing stream:', err);
      } finally {
        writer.releaseLock();
      }
    };
    this.closeStreamAction = closeStreamAction;

    void this.pubsub.publish(`workflow.events.v2.${this.runId}`, {
      type: 'watch',
      runId: this.runId,
      data: { type: 'workflow-start', payload: { runId: this.runId } },
    });

    this.executionResults = this._start({
      inputData,
      requestContext,
      actor,
      format: 'legacy',
      ...observabilityContext,
      tracingOptions,
    } as any).then(result => {
      if (result.status !== 'suspended') {
        closeStreamAction().catch(() => {});
      }

      return result;
    });

    return {
      stream: readable,
      getWorkflowState: () => this.executionResults!,
    };
  }

  /**
   * Observe the workflow stream
   * @returns A readable stream of the workflow events
   */
  observeStreamLegacy(): {
    stream: ReadableStream<StreamEvent>;
  } {
    const { readable, writable } = new TransformStream<StreamEvent, StreamEvent>();

    const writer = writable.getWriter();
    const unwatch = this.watch(async event => {
      try {
        const e: any = {
          ...event,
          type: event.type.replace('workflow-', ''),
        };
        // watch events are data stream events, so we need to cast them to the correct type
        await writer.write(e as any);
      } catch {
        // Stream observers are best-effort and must not fail workflow execution.
      }
    });

    this.#observerHandlers.push(() => {
      unwatch();
      void writer.close().catch(err => {
        this.mastra?.getLogger()?.error('Error closing stream:', err);
      });
      writer.releaseLock();
    });

    return {
      stream: readable,
    };
  }

  /**
   * Observe the workflow stream
   * @returns A readable stream of the workflow events
   */
  observeStream(): ReadableStream<WorkflowRunOutputChunk> {
    if (!this.streamOutput) {
      return new ReadableStream<WorkflowRunOutputChunk>({
        pull(controller) {
          controller.close();
        },
        cancel(controller) {
          controller.close();
        },
      });
    }

    return this.streamOutput.fullStream;
  }

  /**
   * Starts the workflow execution with the provided input as a stream
   * @param input The input data for the workflow
   * @returns A promise that resolves to the workflow output
   */
  stream({
    inputData,
    requestContext,
    tracingOptions,
    closeOnSuspend = true,
    initialState,
    outputOptions,
    perStep,
    actor,
    ...rest
  }: (TInput extends unknown
    ? {
        inputData?: TInput;
      }
    : {
        inputData: TInput;
      }) &
    (TState extends unknown
      ? {
          initialState?: TState;
        }
      : {
          initialState: TState;
        }) & {
      requestContext?: RequestContext<TRequestContext>;
      tracingOptions?: TracingOptions;
      closeOnSuspend?: boolean;
      outputOptions?: {
        includeState?: boolean;
        includeResumeLabels?: boolean;
      };
      perStep?: boolean;
      actor?: ActorSignal;
    } & Partial<ObservabilityContext>): WorkflowRunOutput<
    WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>
  > {
    const observabilityContext = resolveObservabilityContext(rest);
    if (this.closeStreamAction && this.streamOutput) {
      return this.streamOutput;
    }

    this.closeStreamAction = async () => {};

    const self = this;
    const stream = new ReadableStream<WorkflowStreamEvent>({
      async start(controller) {
        // TODO: fix this, watch doesn't have a type
        const unwatch = self.watch(async (event: any) => {
          const { type, from = ChunkFrom.WORKFLOW, payload, data, ...rest } = event;
          // Check if this is a custom event (has 'data' property instead of 'payload')
          // Custom events should be passed through as-is with their original structure
          if (data !== undefined && payload === undefined) {
            controller.enqueue({
              type,
              runId: self.runId,
              from,
              data,
              ...rest,
            } as WorkflowStreamEvent);
          } else {
            controller.enqueue({
              type,
              runId: self.runId,
              from,
              payload: {
                stepName: (payload as unknown as { id: string })?.id,
                ...payload,
              },
            } as WorkflowStreamEvent);
          }
        });

        // Captured per invocation: `closeStreamAction` is a field on the run, and
        // `createRun({ runId })` returns the cached run, so concurrent calls would
        // otherwise each close the most recently created stream and strand the rest.
        // The field is still assigned for external consumers (observeStreamLegacy).
        const closeStreamAction = async () => {
          unwatch();

          try {
            // only close when not yet closed
            if (controller.desiredSize !== null) {
              controller.close();
            }
          } catch (err) {
            self.mastra?.getLogger()?.error('Error closing stream:', err);
          }
        };
        self.closeStreamAction = closeStreamAction;

        const executionResultsPromise = self._start({
          inputData,
          requestContext,
          actor,
          ...observabilityContext,
          tracingOptions,
          initialState,
          outputOptions,
          outputWriter: async (chunk: WorkflowStreamEvent) => {
            void self.pubsub.publish(`workflow.events.v2.${self.runId}`, {
              type: 'watch',
              runId: self.runId,
              data: chunk,
            });
          },
          perStep,
        } as any);
        let executionResults;
        try {
          executionResults = await executionResultsPromise;

          if (self.streamOutput) {
            self.streamOutput.updateResults(
              executionResults as unknown as WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>,
            );
          }

          if (closeOnSuspend) {
            // always close stream, even if the workflow is suspended
            // this will trigger a finish event with workflow status set to suspended
            closeStreamAction().catch(() => {});
          } else if (executionResults.status !== 'suspended') {
            closeStreamAction().catch(() => {});
          }
        } catch (err) {
          self.streamOutput?.rejectResults(err as unknown as Error);
          closeStreamAction().catch(() => {});
        }
      },
    });

    this.streamOutput = new WorkflowRunOutput<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>>({
      runId: this.runId,
      workflowId: this.workflowId,
      stream,
    });

    return this.streamOutput;
  }

  /**
   * Resumes the workflow execution with the provided input as a stream
   * @param input The input data for the workflow
   * @returns A promise that resolves to the workflow output
   */
  resumeStream<TResume>({
    step,
    label,
    resumeData,
    requestContext,
    tracingOptions,
    forEachIndex,
    outputOptions,
    perStep,
    actor,
    ...rest
  }: {
    resumeData?: TResume;
    label?: string;
    step?:
      | Step<string, any, any, any, TResume, any, TEngineType, any>
      | [
          ...Step<string, any, any, any, any, any, TEngineType, any>[],
          Step<string, any, any, any, TResume, any, TEngineType, any>,
        ]
      | string
      | string[];
    requestContext?: RequestContext<TRequestContext>;
    tracingOptions?: TracingOptions;
    forEachIndex?: number;
    outputOptions?: {
      includeState?: boolean;
      includeResumeLabels?: boolean;
    };
    perStep?: boolean;
    actor?: ActorSignal;
  } & Partial<ObservabilityContext> = {}) {
    const observabilityContext = resolveObservabilityContext(rest);
    this.closeStreamAction = async () => {};

    const self = this;
    const stream = new ReadableStream<WorkflowStreamEvent>({
      async start(controller) {
        // TODO: fix this, watch doesn't have a type
        const unwatch = self.watch(async (event: any) => {
          const { type, from = ChunkFrom.WORKFLOW, payload, data, ...rest } = event;
          // Check if this is a custom event (has 'data' property instead of 'payload')
          // Custom events should be passed through as-is with their original structure
          if (data !== undefined && payload === undefined) {
            controller.enqueue({
              type,
              runId: self.runId,
              from,
              data,
              ...rest,
            } as WorkflowStreamEvent);
          } else {
            controller.enqueue({
              type,
              runId: self.runId,
              from,
              payload: {
                stepName: (payload as unknown as { id: string })?.id,
                ...payload,
              },
            } as WorkflowStreamEvent);
          }
        });

        // Captured per invocation — see the note in the stream() path. Two concurrent
        // resumes of one suspended run are reachable in normal use (double-clicked
        // approval, client retry, two tabs) and each returned stream must terminate.
        const closeStreamAction = async () => {
          unwatch();

          try {
            // only close when not yet closed
            if (controller.desiredSize !== null) {
              controller.close();
            }
          } catch (err) {
            self.mastra?.getLogger()?.error('Error closing stream:', err);
          }
        };
        self.closeStreamAction = closeStreamAction;

        const executionResultsPromise = self._resume({
          resumeData,
          step,
          label,
          requestContext,
          actor,
          ...observabilityContext,
          tracingOptions,
          outputWriter: async chunk => {
            controller.enqueue(chunk);
          },
          isVNext: true,
          forEachIndex,
          outputOptions,
          perStep,
        });

        self.executionResults = executionResultsPromise;

        let executionResults;
        try {
          executionResults = await executionResultsPromise;
          if (self.streamOutput) {
            self.streamOutput.updateResults(executionResults);
          }

          closeStreamAction().catch(() => {});
        } catch (err) {
          self.streamOutput?.rejectResults(err as unknown as Error);
          closeStreamAction().catch(() => {});
        }
      },
    });

    this.streamOutput = new WorkflowRunOutput<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>>({
      runId: this.runId,
      workflowId: this.workflowId,
      stream,
    });

    return this.streamOutput;
  }

  /**
   * @internal
   */
  watch(cb: (event: WorkflowStreamEvent) => void | Promise<void>): () => void {
    // Both callbacks acknowledge every delivery, including events for other
    // runs. `nested-watch` is a shared topic, so a watcher sees every nested
    // workflow's events; leaving the ones it filters out unacknowledged grows
    // the subscription's pending list on a durable transport for as long as
    // the watcher is attached. The ack is the last thing each callback does so
    // a failure in the consumer or in the nested republish leaves the delivery
    // unacknowledged and redeliverable.
    const wrappedCb = async (event: Event, ack?: () => Promise<void>) => {
      if (event.runId === this.runId) {
        await cb(event.data as WorkflowStreamEvent);
      }
      await ack?.();
    };

    const nestedWatchCb = async (event: Event, ack?: () => Promise<void>) => {
      if (event.runId === this.runId) {
        const { event: nestedEvent, workflowId } = event.data as {
          event: { type: string; payload?: { id: string } & Record<string, unknown>; data?: any };
          workflowId: string;
        };

        // Data chunks from writer.custom() should bubble up directly without modification
        // These are events with type starting with 'data-' and have a 'data' property
        if (nestedEvent.type.startsWith('data-') && nestedEvent.data !== undefined) {
          // Bubble up custom data events directly to preserve their structure
          await this.pubsub.publish(`workflow.events.v2.${this.runId}`, {
            type: 'watch',
            runId: this.runId,
            data: nestedEvent,
          });
        } else {
          // Regular workflow events get prefixed with nested workflow ID
          await this.pubsub.publish(`workflow.events.v2.${this.runId}`, {
            type: 'watch',
            runId: this.runId,
            data: {
              ...nestedEvent,
              ...(nestedEvent.payload?.id
                ? { payload: { ...nestedEvent.payload, id: `${workflowId}.${nestedEvent.payload.id}` } }
                : {}),
            },
          });
        }
      }
      await ack?.();
    };

    void this.pubsub.subscribe(`workflow.events.v2.${this.runId}`, wrappedCb);
    void this.pubsub.subscribe('nested-watch', nestedWatchCb);

    return this.trackWatcher(() => {
      void this.pubsub.unsubscribe(`workflow.events.v2.${this.runId}`, wrappedCb);
      void this.pubsub.unsubscribe('nested-watch', nestedWatchCb);
    });
  }

  /**
   * @internal
   */
  async watchAsync(cb: (event: WorkflowStreamEvent) => void | Promise<void>): Promise<() => void> {
    return this.watch(cb);
  }

  /**
   * Watch this run as a replayable lifecycle stream.
   *
   * Unlike `watch()`, each delivery retains its stable event identity and
   * cursor. The callback may be async; successful completion acknowledges the
   * delivery, while rejection negatively acknowledges it when supported by
   * the configured transport.
   */
  async watchLifecycle(
    cb: WorkflowLifecycleEventCallback,
    options?: WorkflowLifecycleWatchOptions,
  ): Promise<() => Promise<void>> {
    const executionGeneration =
      options?.executionGeneration ?? (await this.getLifecycleExecutionIdentity()).executionGeneration;
    return watchWorkflowLifecycleEvents({
      pubsub: this.pubsub,
      workflowId: this.workflowId,
      runId: this.runId,
      executionGeneration,
      callback: cb,
      options,
    });
  }

  /** @internal */
  async resumeNestedByParent(params: Parameters<this['resume']>[0]) {
    return this._resume({ ...params, skipParentWorkflowClaim: true });
  }

  /**
   * Fork #399: a resume claim writes `running` whatever `shouldPersistSnapshot` says. When the
   * resumed execution then settles with a status the policy declines, no write replaces that
   * claim, so the finished run would stay `running` and boot recovery would drive it again. This
   * returns the row to `suspended` without the stored resume input, as before the resume.
   *
   * It applies only while the row is still the snapshot the claim loaded: this execution's
   * lineage (status `running`, its generation and attempt), with the resumed step still
   * `suspended`. A resume writes no `running` step update over a row it saw `suspended` in this
   * process (handlers/entry.ts), so that holds unless a step write of this execution landed; then
   * the row keeps that progress, as without a claim. The compare-and-set never overwrites a row
   * another execution has claimed since.
   *
   * Not for workflows with `persistResumeClaim` (durable agent loops): they write the claim on
   * purpose so their `running` status stands while running checkpoints are skipped (#27619).
   */
  protected async returnDeclinedResumeToSuspended({
    workflowsStore,
    persistencePredicate,
    result,
    resumedStepId,
    executionGeneration,
    lifecycleResumeAttempt,
  }: {
    workflowsStore: WorkflowsStorage | undefined;
    persistencePredicate: ExecutionEngineOptions['shouldPersistSnapshot'] | undefined;
    result: { status: WorkflowRunStatus; steps: Record<string, StepResult<any, any, any, any>> };
    resumedStepId: string;
    executionGeneration: string;
    lifecycleResumeAttempt: number;
  }): Promise<void> {
    if (
      this.parentWorkflow ||
      this.executionEngine.options.persistResumeClaim ||
      !workflowsStore?.supportsConcurrentUpdates()
    ) {
      return;
    }
    if (!persistencePredicate || persistencePredicate({ stepResults: result.steps, workflowStatus: result.status })) {
      return;
    }
    try {
      const row = await workflowsStore.loadWorkflowSnapshot({ workflowName: this.workflowId, runId: this.runId });
      if (
        row?.status !== 'running' ||
        row.executionGeneration !== executionGeneration ||
        (row.lifecycleResumeAttempt ?? 0) !== lifecycleResumeAttempt ||
        (row.context?.[resumedStepId] as { status?: unknown } | undefined)?.status !== 'suspended'
      ) {
        return;
      }
      await this.runStorage.updateHeader({
        status: 'suspended',
        resumeIntent: undefined,
        expectedStatus: 'running',
        expectedExecutionGeneration: executionGeneration,
        expectedLifecycleResumeAttempt: lifecycleResumeAttempt,
      });
    } catch (error) {
      this.#mastra
        ?.getLogger()
        ?.warn(
          `[Workflow ${this.workflowId}] Failed to return run ${this.runId} to suspended after shouldPersistSnapshot declined its ${result.status} snapshot`,
          error,
        );
    }
  }

  /**
   * Whether a resume claim of this run may store the accepted resume data for `stepId`: only
   * where that step's own `running` write would persist it unchanged. Logs when it may not.
   */
  protected resumeAnswerIsPersistable({
    snapshot,
    stepId,
    resumePayload,
  }: {
    snapshot: WorkflowRunState;
    stepId: string;
    resumePayload: unknown;
  }): boolean {
    const persistable = resumeAnswerIsPersistable({
      snapshot,
      stepId,
      resumePayload,
      persistence: {
        // Storage v2 prunes only a finished run, so its step writes keep the data as it is.
        options:
          this.storageVersion === 2
            ? { ...this.executionEngine.options, pruneSnapshot: undefined }
            : this.executionEngine.options,
        persistenceOverride: this.executionEngine.getRunPersistenceOverride(this.runId),
      },
    });
    if (!persistable) {
      this.#mastra
        ?.getLogger()
        ?.debug(
          `[Workflow ${this.workflowId}] step ${stepId} would not persist its resume data unchanged, so run ${this.runId} stores no resume input for restart()`,
        );
    }
    return persistable;
  }

  /**
   * Restarts a nested run from its parent's execution, which owns the
   * continuation of an accepted resume (PF-7806).
   * @internal
   */
  async restartNestedByParent(params: Parameters<this['restart']>[0] = {}) {
    return this._restart({ ...params, drivenByParent: true });
  }

  /**
   * Resumes a run whose suspension the caller already claimed (`suspended -> running`) in storage.
   * Skips the built-in claim and the `suspended` status check, which a claimed run no longer passes.
   * @internal
   */
  async resumeClaimed(
    params: Parameters<this['resume']>[0] & {
      claimedSnapshot: WorkflowRunState;
      onExecutionStarted?: () => void;
      /** The claim was written by this fork's resume flow, so a declined settle undoes it. */
      returnDeclinedClaim?: boolean;
      /** The boot-recovery lease the caller took before writing the claim; released when this run settles. */
      ownershipLease?: WorkflowRunOwnership;
    },
  ) {
    // The execution releases a handed lease when it settles; every exit before the execution
    // starts (a thrown check, a committed cancellation) releases it here instead.
    let executionStarted = false;
    try {
      return await this._resume({
        ...params,
        onExecutionStarted: () => {
          executionStarted = true;
          params.onExecutionStarted?.();
        },
      });
    } finally {
      if (!executionStarted) await params.ownershipLease?.release();
    }
  }

  async resume<TResume>(
    params: {
      resumeData?: TResume;
      step?:
        | Step<string, any, any, any, TResume, any, TEngineType, any>
        | [
            ...Step<string, any, any, any, any, any, TEngineType, any>[],
            Step<string, any, any, any, TResume, any, TEngineType, any>,
          ]
        | string
        | string[];
      label?: string;
      requestContext?: RequestContext<TRequestContext>;
      retryCount?: number;
      tracingOptions?: TracingOptions;
      outputWriter?: OutputWriter;
      outputOptions?: {
        includeState?: boolean;
        includeResumeLabels?: boolean;
      };
      forEachIndex?: number;
      perStep?: boolean;
      actor?: ActorSignal;
    } & Partial<ObservabilityContext>,
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    return this._resume(params);
  }

  /**
   * Resumes a suspended workflow without waiting for completion (fire-and-forget).
   * Returns immediately with the runId after dispatching the resume.
   *
   * The resume executes in the background and the result is never awaited. Engines that
   * poll for results (e.g. Inngest) override this with an implementation that skips polling
   * entirely, which avoids the `getRunOutput()` polling race.
   *
   * NOTE: this is exposed over HTTP / the client SDK as `resume-no-wait` / `resumeNoWait()`,
   * not `resumeAsync`, because the existing `resumeAsync()` client/server surface awaits the
   * full workflow result. TODO(v2): consolidate so `resumeAsync` consistently means
   * fire-and-forget (mirroring `start`/`startAsync` semantics) across core, client SDK and
   * HTTP routes; that consolidation is a breaking change deferred to Mastra v2.
   * @returns A promise that resolves to the runId
   */
  async resumeAsync<TResume>(
    params: {
      resumeData?: TResume;
      step?:
        | Step<string, any, any, any, TResume, any, TEngineType, any>
        | [
            ...Step<string, any, any, any, any, any, TEngineType, any>[],
            Step<string, any, any, any, TResume, any, TEngineType, any>,
          ]
        | string
        | string[];
      label?: string;
      requestContext?: RequestContext<TRequestContext>;
      retryCount?: number;
      tracingOptions?: TracingOptions;
      outputWriter?: OutputWriter;
      outputOptions?: {
        includeState?: boolean;
        includeResumeLabels?: boolean;
      };
      forEachIndex?: number;
      perStep?: boolean;
      actor?: ActorSignal;
    } & Partial<ObservabilityContext>,
  ): Promise<{ runId: string }> {
    // Fire resume in background, don't await completion
    this._resume(params).catch(err => {
      // Another process took the run over (or its parent's, whose lease a nested resume holds); the
      // claim already logged that.
      const conflictRunId = runFenceConflictOf(err)?.runId;
      if (
        conflictRunId !== undefined &&
        (conflictRunId === this.runId || conflictRunId === this.parentWorkflow?.runId)
      ) {
        return;
      }
      this.mastra?.getLogger()?.error(`[Workflow ${this.workflowId}] Background resume failed:`, err);
    });
    return { runId: this.runId };
  }

  /**
   * Restarts the workflow execution that was previously active.
   * Deprecated for evented workflows on a pubsub that redelivers unacknowledged events, where it logs a warning.
   * @returns A promise that resolves to the workflow output
   */
  async restart(
    args: {
      requestContext?: RequestContext<TRequestContext>;
      outputWriter?: OutputWriter;
      tracingOptions?: TracingOptions;
      outputOptions?: {
        includeState?: boolean;
        includeResumeLabels?: boolean;
      };
      actor?: ActorSignal;
    } & Partial<ObservabilityContext> = {},
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    // Evented workflows are only supported on a pubsub that redelivers unacknowledged events. The
    // warning is limited to that pubsub so its text stays true; on any other pubsub the boot restart
    // calls this for every evented run. restart() for evented workflows is going away (COR-1673).
    if (this.workflowEngineType === 'evented' && this.#mastra?.pubsub.__rawBus().redeliversUnacked) {
      this.#mastra
        .getLogger()
        ?.warn(
          'restart() is deprecated for evented workflows. The pubsub redelivers the events of an interrupted run; restarting a live run can run its steps twice.',
        );
    }
    return this._restart(args);
  }

  /**
   * Takes the storage ownership lease for runs the recovery sweep could restart, so a sweep on
   * another replica skips this run while this process drives it. Nested runs are covered by their
   * parent's lease unless `nested` is set. The sweep lists `running` and `waiting` runs of registered
   * workflows, so a run that persists neither is never swept. Internal workflows aren't registered,
   * so persisting `waiting` alone doesn't make their runs claim.
   *
   * A claim without `force` is a restart's, which backs off from a lease that lapsed, unless `backOff`
   * says otherwise.
   */
  async #claimOwnership(
    force: boolean,
    { nested = false, backOff = !force }: { nested?: boolean; backOff?: boolean } = {},
  ): Promise<WorkflowRunOwnership | { owner: RunOwnershipRecord | null }> {
    const shouldPersistSnapshot =
      this.executionEngine.getRunPersistenceOverride(this.runId) ?? this.executionEngine.options.shouldPersistSnapshot;
    const swept =
      shouldPersistSnapshot({ workflowStatus: 'running', stepResults: {} }) ||
      (!this.isInternalWorkflow && shouldPersistSnapshot({ workflowStatus: 'waiting', stepResults: {} }));
    if (this.transientExecution || !this.#recoverable || (this.parentWorkflow && !nested) || !swept) {
      return UNCLAIMED_WORKFLOW_RUN;
    }
    return claimWorkflowRunOwnership({
      // The store the engine and `runStorage` save to, so their saves carry this claim.
      store: await (this.executionEngine.mastra ?? this.#mastra)?.getStorage()?.getStore('workflows'),
      runId: this.runId,
      force,
      logger: this.#mastra?.getLogger(),
      leaseMs: this.#leaseTtlMs,
      backOff,
    });
  }

  /**
   * Takes the boot-recovery ownership lease for a resume, or returns `undefined` when another live
   * process holds it and `force` is off. A resume continues a run that stopped on its own, so it
   * takes the base lease. Runs that are never swept get a no-op lease.
   */
  async #takeResumeLease({ nested = false, force = false } = {}): Promise<WorkflowRunOwnership | undefined> {
    const ownership = await this.#claimOwnership(force, { nested, backOff: false });
    return 'release' in ownership ? ownership : undefined;
  }

  /**
   * Runs `execute` under the run's lease: `held`, when the caller hands one over, or a new claim.
   * Its saves carry that claim, or `fencedBy` when the run executes under another run's lease (a
   * nested run resumed while it holds its parent's). `onFailure` undoes the caller's own claim when
   * `execute` rejects, still under the lease, since a rejection can mean another process owns the run.
   */
  async #executeOwned<T>(
    execute: () => Promise<T>,
    held?: WorkflowRunOwnership | { owner: RunOwnershipRecord | null },
    { fencedBy, onFailure }: { fencedBy?: WorkflowRunOwnership; onFailure?: () => Promise<void> } = {},
  ): Promise<T> {
    const executeOrUndo = async () => {
      try {
        return await execute();
      } catch (error) {
        await onFailure?.();
        throw error;
      }
    };
    let ownership: WorkflowRunOwnership | { owner: RunOwnershipRecord | null };
    try {
      ownership = held ?? (await this.#claimOwnership(true));
    } catch (error) {
      await onFailure?.();
      throw error;
    }
    if (!('release' in ownership)) {
      return executeOrUndo();
    }

    try {
      return await (fencedBy ?? ownership).run(this.runId, executeOrUndo);
    } finally {
      await ownership.release();
    }
  }

  /**
   * Atomically claims a suspended run for exactly one resume caller by flipping the persisted
   * status from `suspended` to `running`.
   *
   * Throws `WORKFLOW_RESUME_ALREADY_CLAIMED` when another caller already claimed this
   * suspension, so losing callers never enter the execution engine.
   */
  protected async claimResume({
    workflowsStore,
    snapshot,
    executionGeneration,
    resumeIntent,
  }: {
    workflowsStore: WorkflowsStorage | undefined;
    snapshot: WorkflowRunState;
    executionGeneration: string;
    /** Resume input stored with the claim so `restart()` can continue this resume after a crash. */
    resumeIntent?: WorkflowResumeIntentV1;
  }): Promise<void> {
    await claimWorkflowResume({
      runStorage: this.runStorage,
      workflowsStore,
      snapshot,
      executionGeneration,
      resumeIntent,
      workflowId: this.workflowId,
      runId: this.runId,
      logger: this.#mastra?.getLogger(),
      allowUnclaimedResumes: this.executionEngine.options.allowUnclaimedResumes,
    });
  }

  /**
   * Atomically adopts a fresh lifecycle generation for restart() or timeTravel() on
   * stores that fence the row's lifetime discriminator.
   *
   * Throws `WORKFLOW_RESTART_NOT_CLAIMED` when another generation already owns the
   * run, so a losing caller never enters the execution engine.
   */
  protected async claimRestartLifecycleExecution({
    workflowsStore,
    snapshot,
    lifecycleExecution,
    resumeIntent,
  }: {
    workflowsStore: WorkflowsStorage | undefined;
    snapshot: WorkflowRunState;
    lifecycleExecution: {
      executionGeneration: WorkflowExecutionGeneration;
      lifecycleResumeAttempt: number;
      lifecycleStepStates: WorkflowStepLifecycleStateMap;
    };
    resumeIntent?: WorkflowResumeIntentV1;
  }): Promise<void> {
    await claimWorkflowRestart({
      runStorage: this.runStorage,
      workflowsStore,
      snapshot,
      lifecycleExecution,
      workflowId: this.workflowId,
      runId: this.runId,
      resumeIntent,
    });
    await this.preserveClaimedLifecycleCancellation({ workflowsStore, lifecycleExecution });
  }

  /**
   * @internal Keep a cancellation admitted while the lineage claim was in
   * flight.
   *
   * `cancel()` can persist `canceled` against the claimed generation after the
   * storage claim installs it but before this shared handle adopts it. Owning
   * that admission here keeps the adoption from clearing a cancellation that
   * already owns the lineage's terminal outcome — including one recorded from
   * another Run handle or process, which only the durable record reveals.
   */
  protected async preserveClaimedLifecycleCancellation({
    workflowsStore,
    lifecycleExecution,
  }: {
    workflowsStore: WorkflowsStorage | undefined;
    lifecycleExecution: {
      executionGeneration: WorkflowExecutionGeneration;
      lifecycleResumeAttempt: number;
    };
  }): Promise<void> {
    const { executionGeneration, lifecycleResumeAttempt } = lifecycleExecution;
    // Settle cancels already in flight against the claimed lineage so any
    // admission their compare-and-set recorded is visible before adoption.
    await Promise.all(
      [...this.#pendingCancellations]
        .filter(
          pending =>
            pending.executionGeneration === executionGeneration &&
            pending.lifecycleResumeAttempt === lifecycleResumeAttempt,
        )
        .map(pending => pending.settled),
    );
    // On fenced stores the pre-adoption re-read doubles as an ownership check,
    // so a locally admitted cancellation cannot skip it: a second claimant can
    // still supersede the row after that cancellation landed.
    const concurrentCas = workflowsStore?.supportsConcurrentUpdates() ?? false;
    if (
      !concurrentCas &&
      this.#admittedCancellation?.executionGeneration === executionGeneration &&
      this.#admittedCancellation.lifecycleResumeAttempt === lifecycleResumeAttempt
    ) {
      return;
    }
    const claimed = await workflowsStore?.getWorkflowExecutionState({
      workflowName: this.workflowId,
      runId: this.runId,
    });
    if (claimed?.status === 'canceled' && claimed.executionGeneration === executionGeneration) {
      this.#admittedCancellation = { executionGeneration, lifecycleResumeAttempt };
      return;
    }
    // The claim installed `running` under the candidate generation, so any
    // re-read that no longer matches means a second claimant compare-and-set
    // the freshly written record between the claim and this adoption.
    // Adopting the superseded lineage would run two generations of the same
    // run at once; stand down as a lost claim instead.
    if (concurrentCas && (claimed?.status !== 'running' || claimed.executionGeneration !== executionGeneration)) {
      throw workflowRestartNotClaimedError({
        workflowId: this.workflowId,
        runId: this.runId,
        expected: {
          status: 'running',
          executionGeneration,
          lifecycleResumeAttempt,
        },
        actual: {
          status: claimed?.status ?? 'missing',
          executionGeneration: claimed?.executionGeneration ?? 'missing',
          // getWorkflowExecutionState projects only status and generation.
          lifecycleResumeAttempt: 'unknown',
        },
      });
    }
  }

  protected _resume<TResume>(
    params: {
      resumeData?: TResume;
      step?:
        | Step<string, any, any, TResume, any, any, TEngineType, any>
        | [
            ...Step<string, any, any, any, any, any, TEngineType, any>[],
            Step<string, any, any, TResume, any, any, TEngineType, any>,
          ]
        | string
        | string[];
      label?: string;
      requestContext?: RequestContext<TRequestContext>;
      retryCount?: number;
      tracingOptions?: TracingOptions;
      outputWriter?: OutputWriter;
      format?: 'legacy' | 'vnext' | undefined;
      isVNext?: boolean;
      outputOptions?: {
        includeState?: boolean;
        includeResumeLabels?: boolean;
      };
      forEachIndex?: number;
      perStep?: boolean;
      actor?: ActorSignal;
      skipParentWorkflowClaim?: boolean;
      claimedSnapshot?: WorkflowRunState;
      onExecutionStarted?: () => void;
      /** Hands over a run lease the caller already holds, which the execution uses instead of claiming one. */
      ownershipLease?: WorkflowRunOwnership;
    } & Partial<ObservabilityContext>,
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    return this.runExecution(executionEpoch => this.#executeResume(executionEpoch, params));
  }

  async #executeResume(
    executionEpoch: number,
    params: Parameters<
      Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>['_resume']
    >[0],
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    this.assertDurableLifecycleOperation('resume');
    const observabilityContext = resolveObservabilityContext(params);
    const fgaProvider = this.#mastra?.getServer()?.fga;
    if (fgaProvider && !this.isInternalWorkflow) {
      await requireFGA({
        fgaProvider,
        user: params.requestContext?.get('user' as any),
        resource: { type: 'workflow', id: getWorkflowFGAResourceId(this.workflowId) },
        permission: MastraFGAPermissions.WORKFLOWS_EXECUTE,
        requestContext: params.requestContext,
        actor: params.actor,
        context: {
          resourceId: this.resourceId,
        },
        metadata: {
          workflowId: this.workflowId,
          runId: this.runId,
          resourceId: this.resourceId,
        },
      });
    }

    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    const snapshot = params.claimedSnapshot ?? (await this.runStorage.loadForResume({ wait: true }));

    if (!snapshot) {
      throw workflowSnapshotNotFoundError({
        workflowId: this.workflowId,
        runId: this.runId,
        text: 'No snapshot found for this workflow run: ' + this.workflowId + ' ' + this.runId,
      });
    }

    if (snapshot.status !== 'suspended') {
      throw workflowRunNotSuspendedError({ workflowId: this.workflowId, runId: this.runId, status: snapshot.status });
    }

    // A cancel request can land while the lineage runs and lose the race with
    // its suspension; resuming would then execute a lineage asked to stop.
    const requestedCancellation = await this.commitRequestedCancellationInsteadOfExecuting(workflowsStore, snapshot);
    if (requestedCancellation) {
      this.executionResults = Promise.resolve(requestedCancellation);
      if (!params.isVNext) this.closeStreamAction?.().catch(() => {});
      this.streamOutput?.updateResults(requestedCancellation);
      return requestedCancellation;
    }

    const snapshotResumeLabel = params.label ? snapshot?.resumeLabels?.[params.label] : undefined;
    const stepParam = snapshotResumeLabel?.stepId ?? params.step;

    // Auto-detect suspended steps if no step is provided
    let steps: string[];
    if (stepParam) {
      let newStepParam = stepParam;
      if (typeof stepParam === 'string') {
        newStepParam = stepParam.split('.');
      }
      steps = (Array.isArray(newStepParam) ? newStepParam : [newStepParam]).map(step =>
        typeof step === 'string' ? step : step?.id,
      );
    } else {
      // Use suspendedPaths to detect suspended steps
      const suspendedStepPaths: string[][] = [];

      Object.entries(snapshot?.suspendedPaths ?? {}).forEach(([stepId, _executionPath]) => {
        // Check if this step has nested workflow suspension data
        const stepResult = snapshot?.context?.[stepId];
        if (stepResult && typeof stepResult === 'object' && 'status' in stepResult) {
          const stepRes = stepResult as any;
          if (stepRes.status === 'suspended') {
            const nestedPath = stepRes.suspendPayload?.__workflow_meta?.path;
            if (nestedPath && Array.isArray(nestedPath)) {
              // For nested workflows, combine the parent step ID with the nested path
              suspendedStepPaths.push([stepId, ...nestedPath]);
            } else {
              // For single-level suspension, just use the step ID
              suspendedStepPaths.push([stepId]);
            }
          }
        }
      });

      if (suspendedStepPaths.length === 0) {
        throw new Error('No suspended steps found in this workflow run');
      }

      if (suspendedStepPaths.length === 1) {
        // For single suspended step, use the full path
        steps = suspendedStepPaths[0]!;
      } else {
        const pathStrings = suspendedStepPaths.map(path => `[${path.join(', ')}]`);
        throw new Error(
          `Multiple suspended steps found: ${pathStrings.join(', ')}. ` +
            'Please specify which step to resume using the "step" parameter.',
        );
      }
    }

    if (!params.retryCount) {
      const suspendedStepIds = Object.keys(snapshot?.suspendedPaths ?? {});

      const isStepSuspended = suspendedStepIds.includes(steps?.[0] ?? '');

      if (!isStepSuspended) {
        throw new Error(
          `This workflow step "${steps?.[0]}" was not suspended. Available suspended steps: [${suspendedStepIds.join(', ')}]`,
        );
      }
    }

    const suspendedStep = this.workflowSteps[steps?.[0] ?? ''];

    const resumeDataToUse = await this._validateResumeData(params.resumeData, suspendedStep);

    let requestContextInput;
    if (params.retryCount && params.retryCount > 0 && params.requestContext) {
      requestContextInput = (params.requestContext as RequestContext).get('__mastraWorflowInputData');
      (params.requestContext as RequestContext).delete('__mastraWorflowInputData');
    }

    const stepResults = { ...(snapshot?.context ?? {}), input: requestContextInput ?? snapshot?.context?.input } as any;

    const requestContextToUse = params.requestContext ?? new RequestContext();

    Object.entries(getPersistedRequestContext(withoutLiveRequestKeys(snapshot?.requestContext))).forEach(
      ([key, value]) => {
        if (!(requestContextToUse as RequestContext).has(key)) {
          (requestContextToUse as RequestContext).set(key, value);
        }
      },
    );

    const persistedTracingContext = snapshot?.tracingContext;
    const isAgentLoop = Boolean(this.executionEngine.options.resumeTracingContext);

    // note: this span is ended inside this.executionEngine.execute()
    const workflowSpan = getOrCreateSpan({
      type: SpanType.WORKFLOW_RUN,
      outcome: null,
      name: `workflow run: '${this.workflowId}' (resumed)`,
      entityType: EntityType.WORKFLOW_RUN,
      entityId: this.workflowId,
      entityName: this.workflowId,
      input: resumeDataToUse,
      metadata: {
        resourceId: this.resourceId,
        runId: this.runId,
        resumed: true,
        resumedFromSpanId: persistedTracingContext?.spanId,
      },
      tracingPolicy: this.tracingPolicy,
      tracingOptions: params.tracingOptions,
      tracingContext: observabilityContext.tracingContext,
      requestContext: requestContextToUse as RequestContext,
      mastra: this.#mastra,
      resumeFrom: isAgentLoop ? undefined : persistedTracingContext,
    });

    const traceId = workflowSpan?.externalTraceId;
    const spanId = workflowSpan?.id;

    // Validate the persisted lineage before claiming it, but do not mutate this
    // shared Run handle until the compare-and-set establishes ownership. A
    // delayed losing resume may reach this point after the winner has completed;
    // mutating first would replace the winner's terminal in-memory state.
    const loadedExecutionGeneration = requireWorkflowExecutionGeneration(
      snapshot.executionGeneration,
      `Workflow run ${this.workflowId}/${this.runId}`,
    );

    // Claim this suspension before entering the execution engine.
    //
    // Everything above this point is a read of the snapshot loaded at the top of this method,
    // and the engine does not persist `running` until the resumed step actually starts. Without
    // an atomic claim, two concurrent resume() callers can both observe the same `suspended`
    // snapshot and both enter the engine, running downstream steps (and their side effects)
    // twice. See https://github.com/mastra-ai/mastra/issues/20443.
    //
    // The compare-and-set is executed inside the store's own critical section, so exactly one
    // caller flips `suspended -> running` and every other caller loses and throws below.
    // Upstream #26688: an agent resume claim already took this suspension exclusively — it
    // advanced the lifecycle resume attempt under a generation/attempt compare-and-set and moved
    // the row to `running` in `claim.start()` (see Agent#claimSuspendedAgenticLoopRun). The
    // claimed snapshot carries the pre-claim attempt, so restoring it below yields exactly the
    // durable attempt every fenced write of this execution checks against.
    // A claim stores the resume data only where this run's resumed step would persist it
    // unchanged. Checked once, and only for a claim that can store it.
    //
    // The boot-recovery lease is taken before the claim, so a sweep on another host that lists the
    // claimed `running` row skips it instead of continuing the same answer. A lease another live
    // process still holds is not displaced here: this caller has not yet proven it owns the
    // suspension, so it takes the lease only after winning the claim, as before.
    //
    // A nested run resumed directly runs under its parent's lease (below). On a store without
    // compare-and-set the parent can't be claimed and stays `suspended`, so recovery would restart
    // this run on its own: it holds its own lease instead, or fails the resume when it can't.
    const claimsParent =
      !!this.parentWorkflow && !params.skipParentWorkflowClaim && !!workflowsStore?.supportsConcurrentUpdates();
    const takesNestedLease =
      !params.claimedSnapshot &&
      !!this.parentWorkflow &&
      !params.skipParentWorkflowClaim &&
      !!workflowsStore &&
      !claimsParent;
    const resumeLease = params.claimedSnapshot
      ? params.ownershipLease
      : await this.#takeResumeLease({ nested: takesNestedLease, force: takesNestedLease });
    if (takesNestedLease && !resumeLease) {
      throw new Error(`Failed to claim the lease of nested workflow run ${this.runId}`);
    }
    let claimedParent:
      | {
          run: Run<any, any, any, any, any, any>;
          snapshot: WorkflowRunState;
          generation: string;
          lease: WorkflowRunOwnership | undefined;
        }
      | undefined;
    const releaseResumeLease = async () => {
      await resumeLease?.release();
      // Every path that gives this run's claim back also gives back the parent's lease; the
      // parent continuation, once handed the lease, releases it when it settles.
      if (!claimedParent && parentForClaim?.ok) await parentForClaim.lease?.release();
    };

    // A nested child resumed directly also claims its parent (below). Both claims store the
    // answer, or neither does: the parent is read before this run's claim so its check is known.
    //
    // The parent row is `running` from its claim until its continuation runs in this process,
    // so this resume takes the parent's lease before the parent claim (never displacing a live
    // owner) and hands it to the parent's continuation. A parent that is itself nested needs the
    // lease too, as its own parent stays suspended.
    // A sweep on another host then skips the parent and defers the child to it. Without that
    // lease the answer is stored on neither row, so a sweep behaves as on base.
    let parentForClaim:
      | {
          ok: true;
          run: Run<any, any, any, any, any, any>;
          snapshot: WorkflowRunState;
          generation: string;
          lease: WorkflowRunOwnership | undefined;
        }
      | { ok: false; error: unknown }
      | undefined;
    if (claimsParent && this.parentWorkflow && workflowsStore) {
      try {
        const parentWorkflow = this.#getParentWorkflow(this.parentWorkflow);
        if (!parentWorkflow) throw new Error(`Parent workflow ${this.parentWorkflow.workflowId} is not registered`);
        // This load seeds the parent's resume (`claimedSnapshot`), so it loads the way the parent's own
        // resume would: in the version the parent run is stored with. That is this run's version for
        // runs that inherited it; older runs nested a different version, so the other table is probed
        // on a miss. The parent `Run` can't load it itself: creating it first would write a pending snapshot.
        const parent = this.parentWorkflow;
        const loadParentSnapshot = (storageVersion: 1 | 2) =>
          createRunStorage({
            storageVersion,
            workflowName: parent.workflowId,
            runId: parent.runId,
            getStore: async () => workflowsStore,
          }).loadForResume({ wait: false });
        let parentSnapshot = await loadParentSnapshot(this.storageVersion);
        if (!parentSnapshot && workflowsStore.supportsRunJournal()) {
          parentSnapshot = await loadParentSnapshot(this.storageVersion === 2 ? 1 : 2);
        }
        if (!parentSnapshot) {
          throw new Error(`No snapshot found for parent workflow run: ${this.parentWorkflow.runId}`);
        }
        const parentGeneration = requireWorkflowExecutionGeneration(
          parentSnapshot.executionGeneration,
          `Workflow run ${this.parentWorkflow.workflowId}/${this.parentWorkflow.runId}`,
        );
        const parentRun = await parentWorkflow.createRun({ runId: this.parentWorkflow.runId });
        parentForClaim = {
          ok: true,
          run: parentRun,
          snapshot: parentSnapshot,
          generation: parentGeneration,
          lease: await parentRun.#takeResumeLease({ nested: true }),
        };
      } catch (error) {
        parentForClaim = { ok: false, error };
      }
    }
    let answerPersistable: boolean | undefined;
    const answerStorable = () =>
      (answerPersistable ??=
        this.resumeAnswerIsPersistable({
          snapshot,
          stepId: steps[0]!,
          resumePayload: resumeDataToUse,
        }) &&
        (!claimsParent ||
          (parentForClaim?.ok === true &&
            parentForClaim.lease !== undefined &&
            parentForClaim.run.resumeAnswerIsPersistable({
              snapshot: parentForClaim.snapshot,
              stepId: this.parentWorkflow!.stepId,
              resumePayload: resumeDataToUse,
            }))));
    if (!params.claimedSnapshot) {
      try {
        await this.claimResume({
          workflowsStore,
          snapshot,
          executionGeneration: loadedExecutionGeneration,
          // Storage keeps the resumed step suspended until it settles, so the claim is the
          // only durable record of this input: restart() continues the resume from it.
          resumeIntent:
            workflowsStore?.supportsConcurrentUpdates() && answerStorable()
              ? createWorkflowResumeIntent({
                  snapshot,
                  executionGeneration: loadedExecutionGeneration,
                  steps,
                  resumePayload: resumeDataToUse,
                  label: params.label,
                  forEachIndex: params.forEachIndex ?? snapshotResumeLabel?.foreachIndex,
                })
              : undefined,
        });
      } catch (error) {
        await releaseResumeLease();
        workflowSpan?.error({ error: getErrorFromUnknown(error), endSpan: true });
        throw error;
      }
    }

    // Upstream #25817: a nested child resumed directly claims its suspended parent before the child
    // runs, so only one child can continue the parent; a losing child gives its own claim back
    // (nothing ran yet) and rejects with WORKFLOW_RESUME_ALREADY_CLAIMED. Both claims are the
    // fork's lineage compare-and-set (suspended@N -> running@N+1); a released claim returns the row
    // to `suspended` and keeps the advanced attempt, so attempts never rewind.
    const releaseResumeClaim = async (
      run: Pick<Run<any, any, any, any, any, any>, 'workflowId' | 'runId' | 'runStorage'>,
      claimed: WorkflowRunState,
      generation: string,
      lease: WorkflowRunOwnership = UNCLAIMED_WORKFLOW_RUN,
    ) => {
      if (!workflowsStore?.supportsConcurrentUpdates()) return;
      try {
        await lease.run(run.runId, () =>
          run.runStorage.updateHeader({
            status: 'suspended',
            // A released claim keeps no stored answer.
            resumeIntent: undefined,
            expectedStatus: 'running',
            expectedExecutionGeneration: generation,
            expectedLifecycleResumeAttempt: (claimed.lifecycleResumeAttempt ?? 0) + 1,
          }),
        );
      } catch (releaseError) {
        // A refused write leaves the run to the process that took it over, as intended.
        if (runFenceConflictOf(releaseError)?.runId === run.runId) return;
        this.#mastra
          ?.getLogger()
          ?.warn(
            `[Workflow ${run.workflowId}] Failed to release an unused resume claim for run ${run.runId}`,
            releaseError,
          );
      }
    };
    if (claimsParent && this.parentWorkflow && workflowsStore && parentForClaim) {
      const releaseOwnClaimIfUnused = () =>
        params.claimedSnapshot ? Promise.resolve() : releaseResumeClaim(this, snapshot, loadedExecutionGeneration);
      try {
        if (!parentForClaim.ok) throw parentForClaim.error;
        const { run: parentRun, snapshot: parentSnapshot, generation: parentGeneration, lease } = parentForClaim;
        await parentRun.claimResume({
          workflowsStore,
          snapshot: parentSnapshot,
          executionGeneration: parentGeneration,
          // The parent continues only after the child settles, and only in this process. Its
          // claim records the resume through the child, so a restart of the parent continues it.
          // It stores the data only where both this run's resumed step and the parent's nested
          // step would persist it unchanged, exactly when this run's claim stored it.
          resumeIntent: answerStorable()
            ? createWorkflowResumeIntent({
                snapshot: parentSnapshot,
                executionGeneration: parentGeneration,
                steps: [this.parentWorkflow.stepId, ...steps],
                resumePayload: resumeDataToUse,
                forEachIndex: this.parentWorkflow.foreachIndex,
              })
            : undefined,
        });
        claimedParent = { run: parentRun, snapshot: parentSnapshot, generation: parentGeneration, lease };
      } catch (error) {
        await releaseOwnClaimIfUnused();
        await releaseResumeLease();
        workflowSpan?.error({ error: getErrorFromUnknown(error), endSpan: true });
        throw error;
      }
    }
    const releaseParentClaim = async () => {
      if (!claimedParent || !this.parentWorkflow) return;
      const { run, snapshot: parentSnapshot, generation, lease } = claimedParent;
      await releaseResumeClaim(run, parentSnapshot, generation, lease);
      await lease?.release();
    };

    const restored = (() => {
      try {
        return { ok: true as const, value: this.restoreLifecycleExecution(snapshot) };
      } catch (error) {
        return { ok: false as const, error };
      }
    })();
    if (!restored.ok) {
      // Nothing ran: hand back the leases, which would otherwise keep renewing.
      await releaseResumeLease();
      await releaseParentClaim();
      workflowSpan?.error({ error: getErrorFromUnknown(restored.error), endSpan: true });
      throw restored.error;
    }
    const { executionGeneration, lifecycleResumeAttempt, lifecycleStepStates } = restored.value;
    this.workflowRunStatus = 'running';
    this.workflowRunSpan = workflowSpan;
    // Read before execution: cleanup() drops the run-scoped override once the run settles.
    const persistencePredicate =
      this.executionEngine.getRunPersistenceOverride(this.runId) ?? this.executionEngine.options.shouldPersistSnapshot;

    // A rejected engine execution does not prove that no external effect ran.
    // Keep the durable claim consumed rather than infer rollback safety from
    // checkpoint payloads whose persistence policy may suppress progress. (Upstream
    // releases an unused claim and claims the parent synchronously; the fork does neither.)
    params.onExecutionStarted?.();
    if (params.skipParentWorkflowClaim) this.resumedFromState = toJsonState(snapshot?.value);
    const executionResultPromise = this.#withActiveExecution(executionGeneration, () =>
      // Upstream #25579: hold the boot-recovery ownership lease while this process drives the run.
      this.#executeOwned(
        () =>
          this.executionEngine.execute<
            TState,
            TInput,
            WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>
          >({
            workflowId: this.workflowId,
            runId: this.runId,
            parentWorkflow: this.parentWorkflow,
            executionGeneration,
            lifecycleResumeAttempt,
            lifecycleStepStates,
            resourceId: this.resourceId,
            graph: this.executionGraph,
            serializedStepGraph: this.serializedStepGraph,
            input: snapshot?.context?.input as TInput,
            initialState: (snapshot?.value ?? {}) as any,
            resume: {
              steps,
              stepResults,
              resumePayload: resumeDataToUse,
              resumePath: (steps?.[0] ? snapshot?.suspendedPaths?.[steps[0]] : undefined) as any,
              stepExecutionPath: snapshot?.stepExecutionPath,
              forEachIndex: params.forEachIndex ?? snapshotResumeLabel?.foreachIndex,
              label: params.label,
            },
            format: params.format,
            pubsub: this.pubsub,
            requestContext: requestContextToUse as RequestContext,
            actor: params.actor,
            abortController: this.abortController,
            workflowSpan,
            outputOptions: params.outputOptions,
            outputWriter: params.outputWriter,
            perStep: params.perStep,
            storageVersion: this.storageVersion,
            storedState: this.runStorage.storedState(snapshot),
            commitTerminalStatus: status =>
              this.commitTerminalStatus(executionGeneration, status, lifecycleResumeAttempt),
            isCancellationAdmitted: this.isCancellationAdmitted,
          }),
        resumeLease,
        // A nested run resumed on its own saves under the lease of the parent it claimed.
        { fencedBy: claimedParent?.lease },
      ),
    ).then(
      async result => {
        try {
          if (!params.claimedSnapshot || (params as { returnDeclinedClaim?: boolean }).returnDeclinedClaim) {
            await this.returnDeclinedResumeToSuspended({
              workflowsStore,
              persistencePredicate,
              result: {
                status: result.status,
                // On storage v2 `shouldPersistSnapshot` sees successful steps without their output,
                // also when the last write loaded them for `pruneSnapshot`.
                steps:
                  typeof result.steps === 'function'
                    ? stubSuccessfulStepResults(
                        residentStepResults(result.steps) ?? (await loadStepResults(result.steps)),
                      )
                    : result.steps,
              },
              resumedStepId: steps[0]!,
              executionGeneration,
              lifecycleResumeAttempt,
            });
          }
          if (this.isCurrentLifecycleAttempt(executionGeneration, lifecycleResumeAttempt)) {
            this.applyExecutionStatus(result.status, executionEpoch);
            if (!params.isVNext && result.status !== 'suspended') {
              this.closeStreamAction?.().catch(() => {});
            }
            await this.releaseAfterExecution(result.status, executionEpoch);
          }
        } catch (error) {
          // The parent this child claimed was never handed over: give its claim and lease back.
          await releaseParentClaim();
          throw error;
        }
        // Upstream #25817: a nested child resumed directly continues the parent it claimed above.
        if (claimedParent && this.parentWorkflow) {
          if (result.status === 'success') {
            let parentExecutionStarted = false;
            const parentRunId = claimedParent.run.runId;
            void claimedParent.run
              .resumeClaimed({
                step: this.parentWorkflow.stepId,
                forEachIndex: this.parentWorkflow.foreachIndex,
                requestContext: params.requestContext,
                actor: params.actor,
                claimedSnapshot: claimedParent.snapshot,
                returnDeclinedClaim: true,
                ownershipLease: claimedParent.lease,
                onExecutionStarted: () => {
                  parentExecutionStarted = true;
                },
              })
              .catch(async error => {
                if (!parentExecutionStarted) await releaseParentClaim();
                // Another process took the parent's run over; the parent's claim already logged that.
                if (runFenceConflictOf(error)?.runId === parentRunId) return;
                this.#mastra
                  ?.getLogger()
                  ?.error('Failed to resume parent workflow after nested child completion.', error);
              });
          } else {
            void releaseParentClaim();
          }
        } else if (result.status === 'success' && !params.skipParentWorkflowClaim) {
          // Stores without atomic updates cannot hold the parent claim; wake the parent as before.
          this.#wakeParentWorkflow({ requestContext: params.requestContext, actor: params.actor });
        }
        result.traceId = traceId;
        result.spanId = spanId;
        return result;
      },
      async error => {
        // The child's execution failed; the parent it claimed never ran, so give that claim back.
        await releaseParentClaim();
        throw error;
      },
    );

    this.executionResults = executionResultPromise;

    return executionResultPromise.then(result => {
      this.streamOutput?.updateResults(
        result as unknown as WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>,
      );

      return result;
    });
  }

  /**
   * The result `restart()` returns for a run that already finished, or undefined for any other status.
   * On the finished path it also runs the run's cleanup.
   *
   * Parent parallel activeStepsPath can lag behind nested child completion after a crash:
   * children may already be terminal while the parent still lists them as active and
   * re-invokes restart(). Treat terminal snapshots as authoritative and reuse them.
   * See https://github.com/mastra-ai/mastra/issues/20225
   *
   * Only statuses already represented on WorkflowResult are reconstructed here.
   * Other terminal statuses (canceled/bailed) keep the "was not active" error from
   * createRestartExecutionParams, because WorkflowResult doesn't represent them.
   */
  async #storedRestartResult(
    snapshot: WorkflowRunState,
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion> | undefined> {
    if (snapshot.status === 'success' || snapshot.status === 'failed' || snapshot.status === 'tripwire') {
      this.cleanup?.();
      // Match fmtReturnValue: context keeps `input` alongside step results, and `input`
      // is also surfaced as a top-level field on the returned WorkflowResult.
      // Strip internal bookkeeping (__state, metadata.nestedRunId) from step results so the
      // reconstructed result matches what a live run would have returned via fmtReturnValue.
      const clean = <T extends Record<string, any>>(context: T): T =>
        Object.fromEntries(
          Object.entries(hydrateSerializedStepErrors({ ...context }) ?? {}).map(([stepId, stepResult]) => [
            stepId,
            cleanStepResult(stepResult),
          ]),
        ) as T;
      const steps = clean(snapshot.context ?? {});
      const input = (snapshot.context as { input?: TInput } | undefined)?.input as TInput;
      // On storage v2 the result holds the successful results as stubs, read again by `steps()`.
      const v2Store =
        this.storageVersion === 2
          ? await (this.executionEngine.mastra ?? this.#mastra)?.getStorage()?.getStore('workflows')
          : undefined;
      const storedState = this.runStorage.storedState(snapshot);
      const lastSeq = storedState?.seq;
      const base = {
        steps: (v2Store && lastSeq !== undefined
          ? loadedStepResults(
              {
                store: v2Store,
                workflowName: this.workflowId,
                runId: this.runId,
                lastSeq,
                runToken: storedState?.runToken,
              },
              snapshot.context ?? {},
              clean,
            )
          : steps) as WorkflowStepResults<typeof steps, TStorageVersion>,
        input,
        runId: this.runId,
        ...(snapshot.value && Object.keys(snapshot.value).length > 0 ? { state: snapshot.value as TState } : {}),
        ...(snapshot.stepExecutionPath ? { stepExecutionPath: snapshot.stepExecutionPath } : {}),
        ...(snapshot.resumeLabels ? { resumeLabels: snapshot.resumeLabels } : {}),
      };

      if (snapshot.status === 'success') {
        return { ...base, status: 'success', result: snapshot.result as TOutput } as WorkflowResult<
          TState,
          TInput,
          TOutput,
          TSteps,
          TStorageVersion
        >;
      }
      if (snapshot.status === 'failed') {
        return {
          ...base,
          status: 'failed',
          error: getErrorFromUnknown(snapshot.error, { serializeStack: false }),
        } as WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>;
      }
      return { ...base, status: 'tripwire', tripwire: snapshot.tripwire } as WorkflowResult<
        TState,
        TInput,
        TOutput,
        TSteps,
        TStorageVersion
      >;
    }
    return undefined;
  }

  protected _restart(
    params: {
      requestContext?: RequestContext<TRequestContext>;
      outputWriter?: OutputWriter;
      tracingOptions?: TracingOptions;
      outputOptions?: {
        includeState?: boolean;
        includeResumeLabels?: boolean;
      };
      actor?: ActorSignal;
      drivenByParent?: boolean;
    } & Partial<ObservabilityContext>,
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    return this.runExecution(executionEpoch => this.#executeRestart(executionEpoch, params));
  }

  async #executeRestart(
    executionEpoch: number,
    {
      requestContext,
      outputWriter,
      tracingOptions,
      outputOptions,
      actor,
      drivenByParent,
      ...rest
    }: Parameters<Run<TEngineType, TSteps, TState, TInput, TOutput, TRequestContext, TStorageVersion>['_restart']>[0],
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    this.assertDurableLifecycleOperation('restart');
    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    const observabilityContext = resolveObservabilityContext(rest);
    const allowedEngines = ['default', 'evented'];
    if (!allowedEngines.includes(this.workflowEngineType)) {
      throw new Error(`restart() is not supported on ${this.workflowEngineType} workflows`);
    }

    const firstRead =
      this.storageVersion === 2
        ? await this.runStorage.loadForResume({ wait: false })
        : await this.runStorage.loadFull();

    if (!firstRead) {
      throw workflowSnapshotNotFoundError({
        workflowId: this.workflowId,
        runId: this.runId,
        text: `Snapshot not found for run ${this.runId}`,
      });
    }

    const storedResult = await this.#storedRestartResult(firstRead);
    if (storedResult) {
      return storedResult;
    }
    // Throws for a run that isn't active, before it touches the lease table.
    if (!getRestartableWorkflowResumeIntent(firstRead))
      createRestartExecutionParams({ snapshot: firstRead, graph: this.executionGraph });

    const ownership = await this.#claimOwnership(false);
    if (!('release' in ownership)) {
      throw new MastraError({
        id: 'WORKFLOW_RESTART_RUN_OWNED' satisfies WorkflowClaimErrorId,
        domain: ErrorDomain.MASTRA_WORKFLOW,
        category: ErrorCategory.USER,
        text:
          `Workflow "${this.workflowId}" run "${this.runId}" is still being executed by another process, so it was not restarted. ` +
          `Restart it after that process stops renewing its ownership lease.`,
        details: {
          workflowId: this.workflowId,
          runId: this.runId,
          leaseExpiresAt: ownership.owner?.leaseExpiresAt?.toISOString() ?? null,
        },
      });
    }

    // The owner can finish, suspend or be canceled and release its lease between the first read
    // and the claim, so the restart acts on the run as it is once the claim is held.
    let snapshot: WorkflowRunState;
    let restartData: ReturnType<typeof createRestartExecutionParams> | undefined;
    let resumeIntent: WorkflowResumeIntentV1 | undefined;
    let restarting = false;
    try {
      const loaded = await this.runStorage.loadFull();
      if (!loaded) {
        throw new Error(`Snapshot not found for run ${this.runId}`);
      }
      snapshot = loaded;
      const finishedResult = await this.#storedRestartResult(snapshot);
      if (finishedResult) {
        return finishedResult;
      }
      // A cancel request recorded for the stranded lineage is honoured here, so a
      // restart or recovery sweep never re-executes a run its owner asked to stop.
      const requestedCancellation = await this.commitRequestedCancellationInsteadOfExecuting(workflowsStore, snapshot);
      if (requestedCancellation) return requestedCancellation;

      // A resume() claim whose step never settled (the process died while the resumed
      // step or a later one ran) left its accepted input on the claim. Continue that
      // resume instead of re-executing the suspended step without its input. Every
      // other running snapshot restarts from its recorded progress as before.
      resumeIntent = getRestartableWorkflowResumeIntent(snapshot);
      // The restarting host's own persistence options decide whether the stored answer still
      // applies: where its resumed step would not persist the answer unchanged, restart as on base.
      if (
        resumeIntent &&
        !this.resumeAnswerIsPersistable({
          snapshot,
          stepId: resumeIntent.steps[0]!,
          resumePayload: resumeIntent.resumePayload,
        })
      ) {
        resumeIntent = undefined;
      }
      if (this.parentWorkflow && !drivenByParent) {
        try {
          await this.#deferToParentDriving(workflowsStore, this.parentWorkflow, resumeIntent);
        } catch (error) {
          // Drop this handle from the run cache: the parent's nested step must create the nested
          // run with its own process-local PubSub. Reusing this handle (on the Mastra PubSub, under
          // the parent's run id) makes the nested-watch relay consume its own publications.
          this.cleanup?.();
          throw error;
        }
      }
      restartData = resumeIntent ? undefined : createRestartExecutionParams({ snapshot, graph: this.executionGraph });

      restarting = true;
    } finally {
      if (!restarting) {
        await ownership.release();
      }
    }

    const requestContextToUse = requestContext ?? new RequestContext();
    for (const [key, value] of Object.entries(
      getPersistedRequestContext(withoutLiveRequestKeys(snapshot.requestContext)),
    )) {
      if (!(requestContextToUse as RequestContext).has(key)) {
        (requestContextToUse as RequestContext).set(key, value);
      }
    }
    const workflowSpan = getOrCreateSpan({
      type: SpanType.WORKFLOW_RUN,
      outcome: null,
      name: `workflow run: '${this.workflowId}'`,
      entityType: EntityType.WORKFLOW_RUN,
      entityId: this.workflowId,
      entityName: this.workflowId,
      metadata: {
        resourceId: this.resourceId,
        runId: this.runId,
      },
      tracingPolicy: this.tracingPolicy,
      tracingOptions,
      tracingContext: observabilityContext.tracingContext,
      requestContext: requestContextToUse as RequestContext,
      mastra: this.#mastra,
    });

    const traceId = workflowSpan?.externalTraceId;
    const spanId = workflowSpan?.id;

    // Mint the candidate lineage without mutating this shared Run handle: a
    // restart that loses the claim must leave the winning generation's
    // identity, abort controller, and run span untouched. The candidate is
    // adopted only after the compare-and-set succeeds — the same claim-first
    // ordering _resume uses for its suspension claim.
    const lifecycleExecution = this.createLifecycleExecution();
    try {
      await this.claimRestartLifecycleExecution({
        workflowsStore,
        snapshot,
        lifecycleExecution,
        resumeIntent,
      });
    } catch (error) {
      workflowSpan?.error({ error: getErrorFromUnknown(error), endSpan: true });
      // The restart never executes: hand the boot-recovery lease back (upstream #25579).
      await ownership.release();
      throw error;
    }

    this.adoptLifecycleExecution(lifecycleExecution);
    this.workflowRunSpan = workflowSpan;
    // The restart claim persisted `running`. A status this process recorded for an earlier
    // execution (such as the `suspended` its start wrote) no longer describes the row, and would
    // make this restart skip every `running` step write and leave the claim, with any stored
    // answer, in place after the run settles.
    if (this.executionEngine instanceof DefaultExecutionEngine) {
      this.executionEngine.setLastPersistedStatus(this.runId, 'running');
    }

    let result: WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>;
    try {
      result = await ownership.run(this.runId, () =>
        this.#withActiveExecution(lifecycleExecution.executionGeneration, () =>
          this.executionEngine.execute<
            TState,
            TInput,
            WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>
          >({
            workflowId: this.workflowId,
            runId: this.runId,
            parentWorkflow: this.parentWorkflow,
            ...lifecycleExecution,
            resourceId: this.resourceId,
            disableScorers: this.disableScorers,
            graph: this.executionGraph,
            serializedStepGraph: this.serializedStepGraph,
            ...(resumeIntent
              ? {
                  input: snapshot.context?.input as TInput,
                  initialState: (snapshot.value ?? {}) as any,
                  resume: {
                    steps: resumeIntent.steps,
                    stepResults: { ...(snapshot.context ?? {}), input: snapshot.context?.input } as any,
                    resumePayload: resumeIntent.resumePayload,
                    // The evented engine clears top-level suspendedPaths when it dispatches a
                    // resume, so the claim recorded the path it resumed.
                    resumePath: (resumeIntent.resumePath ??
                      snapshot.suspendedPaths?.[resumeIntent.steps[0]!]) as number[],
                    stepExecutionPath: snapshot.stepExecutionPath,
                    forEachIndex: resumeIntent.forEachIndex,
                    label: resumeIntent.label,
                    replayedByRestart: true,
                  },
                }
              : { restart: restartData }),
            pubsub: this.pubsub,
            retryConfig: this.retryConfig,
            requestContext: requestContextToUse as RequestContext,
            actor,
            abortController: this.abortController,
            outputWriter,
            outputOptions,
            workflowSpan,
            commitTerminalStatus: status =>
              this.commitTerminalStatus(
                lifecycleExecution.executionGeneration,
                status,
                lifecycleExecution.lifecycleResumeAttempt,
              ),
            isCancellationAdmitted: this.isCancellationAdmitted,
            storageVersion: this.storageVersion,
            storedState: this.runStorage.storedState(snapshot),
          }),
        ),
      );
    } finally {
      // Upstream #25579: the restart held the boot-recovery ownership lease while it ran.
      await ownership.release();
    }

    this.applyExecutionStatus(result.status, executionEpoch);
    await this.releaseAfterExecution(result.status, executionEpoch);

    // A child resumed directly whose parent claim was never written (the process died between
    // the two claims) wakes the still-suspended parent, as the completed resume would have.
    if (resumeIntent && !drivenByParent && result.status === 'success') {
      this.#wakeParentWorkflow({ requestContext: requestContextToUse, actor });
    }

    result.traceId = traceId;
    result.spanId = spanId;
    return result;
  }

  /**
   * Nested runs take no ownership lease of their own: the parent's execution drives them. A
   * restart of a nested run while its parent drives it, or will once its recovery restarts it,
   * would execute the same steps twice, so it is refused with
   * `WORKFLOW_RESTART_DEFERRED_TO_PARENT`.
   *
   * The parent drives this run when its row is active and either its current lineage runs this
   * run's step or an accepted resume it continues targets this run. That parent is recovered
   * when a live process holds its lease (the recovery sweep re-checks this run once the lease
   * could have lapsed) or when this Mastra's recovery sweep restarts its workflow. Otherwise
   * nothing would drive the parent, and this run restarts on its own as before.
   */
  async #deferToParentDriving(
    workflowsStore: WorkflowsStorage | undefined,
    parent: NestedWorkflowParent,
    resumeIntent: WorkflowResumeIntentV1 | undefined,
  ): Promise<void> {
    if (!workflowsStore) return;
    const parentSnapshot = await workflowsStore.loadWorkflowSnapshot({
      workflowName: parent.workflowId,
      runId: parent.runId,
    });
    if (parentSnapshot?.status !== 'running' && parentSnapshot?.status !== 'waiting') return;
    const parentStep = parentSnapshot.context?.[parent.stepId] as { status?: unknown } | undefined;
    const parentIntent = getRestartableWorkflowResumeIntent(parentSnapshot);
    const resumeTargetsThisRun =
      parentIntent !== undefined &&
      parentIntent.steps[0] === parent.stepId &&
      parentIntent.forEachIndex === parent.foreachIndex &&
      // The rest of the parent's resume path continues inside this run, so it must lead to the
      // step this run resumes; an empty rest resumes this run's suspended step.
      (resumeIntent === undefined ||
        parentIntent.steps.slice(1).every((step, index) => resumeIntent.steps[index] === step));
    if (parentStep?.status !== 'running' && !resumeTargetsThisRun) return;

    const parentLease = (await workflowsStore.supportsRunFencing())
      ? await workflowsStore.getRunOwnership({ runId: parent.runId })
      : null;
    const parentLeaseExpiresAt = parentLease?.live ? (parentLease.leaseExpiresAt?.toISOString() ?? null) : null;
    if (!parentLease?.live && !this.#mastra?.__sweepRestartsWorkflow(parent.workflowId)) return;

    throw new MastraError({
      id: 'WORKFLOW_RESTART_DEFERRED_TO_PARENT',
      domain: ErrorDomain.MASTRA_WORKFLOW,
      category: ErrorCategory.USER,
      text:
        `Workflow "${this.workflowId}" run "${this.runId}" is driven by its parent workflow ` +
        `"${parent.workflowId}" run "${parent.runId}", so it was not restarted on its own. ` +
        `Restart the parent run instead.`,
      details: {
        workflowId: this.workflowId,
        runId: this.runId,
        parentWorkflowId: parent.workflowId,
        parentRunId: parent.runId,
        parentStepId: parent.stepId,
        reason: 'driven_by_parent',
        parentLeaseExpiresAt,
      },
    });
  }

  protected _timeTravel<TInput>(
    params: {
      inputData?: TInput;
      resumeData?: any;
      initialState?: TState;
      step:
        | Step<string, any, TInput, any, any, any, TEngineType, any>
        | [
            ...Step<string, any, any, any, any, any, TEngineType, any>[],
            Step<string, any, TInput, any, any, any, TEngineType, any>,
          ]
        | string
        | string[];
      context?: TimeTravelContext<any, any, any, any>;
      nestedStepsContext?: Record<string, TimeTravelContext<any, any, any, any>>;
      requestContext?: RequestContext<TRequestContext>;
      outputWriter?: OutputWriter;
      tracingOptions?: TracingOptions;
      outputOptions?: {
        includeState?: boolean;
        includeResumeLabels?: boolean;
      };
      perStep?: boolean;
      actor?: ActorSignal;
    } & Partial<ObservabilityContext>,
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    return this.runExecution(executionEpoch => this.#executeTimeTravel<TInput>(executionEpoch, params));
  }

  async #executeTimeTravel<TInput>(
    executionEpoch: number,
    {
      inputData,
      resumeData,
      initialState,
      step: stepParam,
      context,
      nestedStepsContext,
      requestContext,
      outputWriter,
      tracingOptions,
      outputOptions,
      perStep,
      actor,
      ...rest
    }: {
      inputData?: TInput;
      resumeData?: any;
      initialState?: TState;
      step:
        | Step<string, any, TInput, any, any, any, TEngineType, any>
        | [
            ...Step<string, any, any, any, any, any, TEngineType, any>[],
            Step<string, any, TInput, any, any, any, TEngineType, any>,
          ]
        | string
        | string[];
      context?: TimeTravelContext<any, any, any, any>;
      nestedStepsContext?: Record<string, TimeTravelContext<any, any, any, any>>;
      requestContext?: RequestContext<TRequestContext>;
      outputWriter?: OutputWriter;
      tracingOptions?: TracingOptions;
      outputOptions?: {
        includeState?: boolean;
        includeResumeLabels?: boolean;
      };
      perStep?: boolean;
      actor?: ActorSignal;
    } & Partial<ObservabilityContext>,
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    this.assertDurableLifecycleOperation('time travel');
    const observabilityContext = resolveObservabilityContext(rest);
    const inheritedState = this.inheritedState;
    this.inheritedState = undefined;
    if (!stepParam || (Array.isArray(stepParam) && stepParam.length === 0)) {
      throw new Error('Step is required and must be a valid step or array of steps');
    }

    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    const snapshot = await this.runStorage.loadFull();

    if (!snapshot) {
      throw workflowSnapshotNotFoundError({
        workflowId: this.workflowId,
        runId: this.runId,
        text: `Snapshot not found for run ${this.runId}`,
      });
    }

    if (snapshot.status === 'running') {
      throw workflowRunStillRunningError({ workflowId: this.workflowId, runId: this.runId });
    }

    let steps: string[];
    let newStepParam = stepParam;
    if (typeof stepParam === 'string') {
      newStepParam = stepParam.split('.');
    }
    steps = (Array.isArray(newStepParam) ? newStepParam : [newStepParam]).map(step =>
      typeof step === 'string' ? step : step?.id,
    );

    const inputDataToUse = (await this._resolveTimetravelInputData(inputData, steps)) as typeof inputData;

    const timeTravelData = createTimeTravelExecutionParams({
      steps,
      inputData: inputDataToUse,
      resumeData,
      context,
      nestedStepsContext,
      snapshot,
      initialState: initialState ?? this._resolveTimetravelSnapshotState(snapshot),
      graph: this.executionGraph,
      perStep,
    });

    const requestContextToUse = requestContext ?? new RequestContext();
    for (const [key, value] of Object.entries(
      getPersistedRequestContext(withoutLiveRequestKeys(snapshot.requestContext)),
    )) {
      if (!(requestContextToUse as RequestContext).has(key)) {
        (requestContextToUse as RequestContext).set(key, value);
      }
    }

    const workflowSpan = getOrCreateSpan({
      type: SpanType.WORKFLOW_RUN,
      outcome: null,
      name: `workflow run: '${this.workflowId}'`,
      input: inputData,
      entityType: EntityType.WORKFLOW_RUN,
      entityId: this.workflowId,
      entityName: this.workflowId,
      metadata: {
        resourceId: this.resourceId,
        runId: this.runId,
      },
      tracingPolicy: this.tracingPolicy,
      tracingOptions,
      tracingContext: observabilityContext.tracingContext,
      requestContext: requestContextToUse as RequestContext,
      mastra: this.#mastra,
    });

    const traceId = workflowSpan?.externalTraceId;
    const spanId = workflowSpan?.id;

    // Mint the candidate lineage without mutating this shared Run handle: a
    // time travel that loses the claim must leave the winning generation's
    // identity, abort controller, and run span untouched. The candidate is
    // adopted only after the compare-and-set succeeds — the same claim-first
    // ordering _resume uses for its suspension claim.
    const lifecycleExecution = this.createLifecycleExecution();
    try {
      await this.claimRestartLifecycleExecution({
        workflowsStore,
        snapshot,
        lifecycleExecution,
      });
    } catch (error) {
      workflowSpan?.error({ ...executionFailureTermination(error), error: error as Error, endSpan: true });
      throw error;
    }

    this.adoptLifecycleExecution(lifecycleExecution);
    this.workflowRunSpan = workflowSpan;

    // Upstream #27313: if the engine fails before it persisted anything, give the run
    // back so a retry can claim it. Fork: the generation stays adopted (lineage is
    // never reversed); only the status returns, compare-and-set against the exact
    // generation and resume attempt this call installed, and only while every
    // execution path and step result is as it was at claim time.
    const releaseTimeTravelClaimIfUnused = async () => {
      if (!workflowsStore?.supportsConcurrentUpdates()) return;
      try {
        const current = await this.runStorage.loadFull();
        const claimedStepIds = Object.keys(snapshot.context);
        const currentStepIds = Object.keys(current?.context ?? {});
        const engineNeverStarted =
          current?.status === 'running' &&
          current.executionGeneration === lifecycleExecution.executionGeneration &&
          currentStepIds.length === claimedStepIds.length &&
          claimedStepIds.every(stepId => current.context[stepId]?.status === snapshot.context[stepId]?.status) &&
          JSON.stringify(current.activePaths ?? []) === JSON.stringify(snapshot.activePaths ?? []) &&
          JSON.stringify(current.activeStepsPath ?? {}) === JSON.stringify(snapshot.activeStepsPath ?? {}) &&
          JSON.stringify(current.suspendedPaths ?? {}) === JSON.stringify(snapshot.suspendedPaths ?? {});
        if (!engineNeverStarted) return;
        await this.runStorage.updateHeader({
          status: snapshot.status,
          expectedStatus: 'running',
          expectedExecutionGeneration: lifecycleExecution.executionGeneration,
          expectedLifecycleResumeAttempt: lifecycleExecution.lifecycleResumeAttempt,
        });
      } catch (releaseError) {
        // A refused write leaves the run to the process that took it over, as intended.
        if (isOwnRunFenceConflict(releaseError)) return;
        this.#mastra
          ?.getLogger()
          ?.warn(
            `[Workflow ${this.workflowId}] Failed to release time travel claim for run ${this.runId}`,
            releaseError,
          );
      }
    };

    const result = await this.#withActiveExecution(lifecycleExecution.executionGeneration, () =>
      // Upstream #25579: hold the boot-recovery ownership lease while this process drives the run.
      this.#executeOwned(
        () =>
          this.executionEngine.execute<
            TState,
            TInput,
            WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>
          >({
            workflowId: this.workflowId,
            runId: this.runId,
            parentWorkflow: this.parentWorkflow,
            ...lifecycleExecution,
            resourceId: this.resourceId,
            disableScorers: this.disableScorers,
            graph: this.executionGraph,
            timeTravel: timeTravelData,
            storageVersion: this.storageVersion,
            inheritedState,
            serializedStepGraph: this.serializedStepGraph,
            pubsub: this.pubsub,
            retryConfig: this.retryConfig,
            requestContext: requestContextToUse as RequestContext,
            actor,
            abortController: this.abortController,
            outputWriter,
            workflowSpan,
            outputOptions,
            perStep,
            commitTerminalStatus: status =>
              this.commitTerminalStatus(
                lifecycleExecution.executionGeneration,
                status,
                lifecycleExecution.lifecycleResumeAttempt,
              ),
            isCancellationAdmitted: this.isCancellationAdmitted,
          }),
        undefined,
        { onFailure: releaseTimeTravelClaimIfUnused },
      ),
    );

    if (
      result.status !== 'suspended' &&
      this.isCurrentLifecycleAttempt(lifecycleExecution.executionGeneration, lifecycleExecution.lifecycleResumeAttempt)
    ) {
      this.applyExecutionStatus(result.status, executionEpoch);
      await this.releaseAfterExecution(result.status, executionEpoch);
    }

    result.traceId = traceId;
    result.spanId = spanId;
    return result;
  }

  async timeTravel<TInput>(
    args: {
      inputData?: TInput;
      resumeData?: any;
      initialState?: TState;
      step:
        | Step<string, any, TInput, any, any, any, TEngineType, any>
        | [
            ...Step<string, any, any, any, any, any, TEngineType, any>[],
            Step<string, any, TInput, any, any, any, TEngineType, any>,
          ]
        | string
        | string[];
      context?: TimeTravelContext<any, any, any, any>;
      nestedStepsContext?: Record<string, TimeTravelContext<any, any, any, any>>;
      requestContext?: RequestContext<TRequestContext>;
      outputWriter?: OutputWriter;
      tracingOptions?: TracingOptions;
      outputOptions?: {
        includeState?: boolean;
        includeResumeLabels?: boolean;
      };
      perStep?: boolean;
      actor?: ActorSignal;
    } & Partial<ObservabilityContext>,
  ): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> {
    return this._timeTravel(args);
  }

  timeTravelStream<TTravelInput>({
    inputData,
    resumeData,
    initialState,
    step,
    context,
    nestedStepsContext,
    requestContext,
    tracingOptions,
    outputOptions,
    perStep,
    actor,
    ...rest
  }: {
    inputData?: TTravelInput;
    initialState?: TState;
    resumeData?: any;
    step:
      | Step<string, any, any, any, any, any, TEngineType, any>
      | [
          ...Step<string, any, any, any, any, any, TEngineType, any>[],
          Step<string, any, any, any, any, any, TEngineType, any>,
        ]
      | string
      | string[];
    context?: TimeTravelContext<any, any, any, any>;
    nestedStepsContext?: Record<string, TimeTravelContext<any, any, any, any>>;
    requestContext?: RequestContext<TRequestContext>;
    tracingOptions?: TracingOptions;
    outputOptions?: {
      includeState?: boolean;
      includeResumeLabels?: boolean;
    };
    perStep?: boolean;
    actor?: ActorSignal;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    this.closeStreamAction = async () => {};

    const self = this;
    const stream = new ReadableStream<WorkflowStreamEvent>({
      async start(controller) {
        // TODO: fix this, watch doesn't have a type
        const unwatch = self.watch(async ({ type, from = ChunkFrom.WORKFLOW, payload }) => {
          controller.enqueue({
            type,
            runId: self.runId,
            from,
            payload: {
              stepName: (payload as unknown as { id: string }).id,
              ...payload,
            },
          } as WorkflowStreamEvent);
        });

        // Captured per invocation — see the note in the stream() path.
        const closeStreamAction = async () => {
          unwatch();

          try {
            // only close when not yet closed
            if (controller.desiredSize !== null) {
              controller.close();
            }
          } catch (err) {
            self.mastra?.getLogger()?.error('Error closing stream:', err);
          }
        };
        self.closeStreamAction = closeStreamAction;

        const executionResultsPromise = self._timeTravel({
          inputData,
          step,
          context,
          nestedStepsContext,
          resumeData,
          initialState,
          requestContext,
          actor,
          ...observabilityContext,
          tracingOptions,
          outputWriter: async chunk => {
            controller.enqueue(chunk);
          },
          outputOptions,
          perStep,
        }) as unknown as Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>>;

        self.executionResults = executionResultsPromise;

        let executionResults;
        try {
          executionResults = await executionResultsPromise;
          if (self.streamOutput) {
            self.streamOutput.updateResults(executionResults);
          }

          closeStreamAction().catch(() => {});
        } catch (err) {
          self.streamOutput?.rejectResults(err as unknown as Error);
          closeStreamAction().catch(() => {});
        }
      },
    });

    this.streamOutput = new WorkflowRunOutput<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>>({
      runId: this.runId,
      workflowId: this.workflowId,
      stream,
    });

    return this.streamOutput;
  }

  /**
   * @access private
   * @returns The execution results of the workflow run
   */
  _getExecutionResults(): Promise<WorkflowResult<TState, TInput, TOutput, TSteps, TStorageVersion>> | undefined {
    return this.executionResults ?? this.streamOutput?.result;
  }
}
