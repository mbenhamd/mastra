import { controllerRunRequestContext } from '../../agent-controller/worker-run-binding';
import { MastraFGAPermissions } from '../../auth/ee';
import type { MastraServerCache } from '../../cache/base';
import { MastraError, ErrorDomain, ErrorCategory, getErrorFromUnknown } from '../../error';
import { withAck } from '../../events/acking-callback';
import type { PubSub } from '../../events/pubsub';
import { reachesOtherProcesses } from '../../events/reach';
import { validateMaxSteps } from '../../llm/model/max-steps';
import { validateModelTimeoutSettings } from '../../llm/model/model-settings';
import type { MastraLanguageModel, MastraModelConfig } from '../../llm/model/shared.types';
import type { IMastraLogger } from '../../logger';
import { getRunStreamSlot, getScopeStreamSlot } from '../../loop/shared/stream-until-idle-helpers';
import { TOOL_ABORT_GRACE_MS, TOOL_SETTLE_MARGIN_MS } from '../../loop/shared/tool-abort-grace';
import { findLatestSuspendedAutoResume, listSuspendedAutoResumeEntries } from '../../loop/suspended-run-auto-resume';
import {
  createTimeoutAbortSignal,
  DEADLINE_SAVE_CLAIM_HOLD_MS,
  DEADLINE_SAVE_WAIT_MS,
  isMastraTimeoutError,
  settledOrElapsed,
} from '../../loop/timeout';
import type { Mastra } from '../../mastra';
import { DEFAULT_RESTART_CONCURRENCY, runWithConcurrency } from '../../mastra/run-with-concurrency';
import {
  createObservabilityContext,
  getOrCreateSpan,
  getResumeTracingContext,
  getWorkflowResumeTracingContext,
  SpanType,
  EntityType,
} from '../../observability';
import type { AIModelGenerationSpan, ExportedSpan, Span } from '../../observability';
import { unwrapMastraTracingProxy } from '../../observability/context';
import {
  MASTRA_AUTH_TOKEN_KEY,
  MASTRA_RESOURCE_ID_KEY,
  MASTRA_SCOPES_KEY,
  MASTRA_THREAD_ID_KEY,
  MASTRA_VERSIONS_KEY,
  RequestContext,
  isInfrastructureRequestContextKey,
  mergeVersionOverrides,
  withoutLiveRequestKeys,
} from '../../request-context';
import type { VersionOverrides } from '../../request-context';
import type { DeclaredAgentSchedule } from '../../schedules/define';
import { toStandardSchema } from '../../schema';
import type { MemoryStorage, WorkflowsStorage } from '../../storage';
import { runOutsideRunFenceScope } from '../../storage/run-fencing';
import type { FullOutput, MastraModelOutput } from '../../stream/base/output';
import type {
  ChunkType,
  MastraOnFinishCallback,
  MastraStreamTransformOptions,
  ToolCallChunk,
} from '../../stream/types';
import { ChunkFrom } from '../../stream/types';
import { isApprovalExempt, markApprovalExempt } from '../../tools/toolchecks';
import type { CoreTool } from '../../tools/types';
import type { DynamicArgument } from '../../types';
import { deepMerge, refreshStepToolsForCaller } from '../../utils';
import { warnProcessLocalServerCache } from '../../workflows/evented/setup-warning';
import { loadStepResults, residentStepResults } from '../../workflows/run-journal';
import type {
  ShouldPersistSnapshotFn,
  WorkflowFinishCallbackResult,
  WorkflowRunState,
  WorkflowRunStatus,
} from '../../workflows/types';
import { Agent } from '../agent';
import type { AgentListSuspendedRunsOptions, AgentListSuspendedRunsResult, AgentRunToolCall } from '../agent';
import type { AgentExecutionOptions, AgentExecutionOptionsBase } from '../agent.types';
import type { ResolvedAgentMemory } from '../execution-memory';
import { snapshotAgentExecutionOptions, snapshotAgentExecutionValue } from '../execution-snapshot';
import { beginGoalActivity, stopGoalActivity } from '../goal';
import { mergeAgentExecutionOptions } from '../merge-execution-options';
import { MessageList } from '../message-list';
import type { MessageListInput } from '../message-list';
import { stableStringify } from '../message-list/cache/stable-stringify';
import { modelSpanAttributes } from '../model-span-attributes';
import { buildResumeSpanInput } from '../resume-span-input';
import { whenRunStepsSettle } from '../run-lease-fence';
import { openAgentRunSpan } from '../run-span';
import { SaveQueueManager } from '../save-queue';
import type { AgentScopesSnapshot } from '../scopes';
import {
  applyResolvedAgentScopes,
  deriveAgentRunRequestContext,
  resolveAgentScopes,
  restoreRunAgentScopes,
} from '../scopes';
import type { AgentSignalInput } from '../signals';
import type { ThreadSignalsStore } from '../stored-signals';
import type { AgentStreamBus } from '../streams/bus';
import { replayResponseMessages, withRebuiltResponseMessages } from '../streams/response-messages';
import type { ResponseMessagesReplay } from '../streams/response-messages';
import { durableReplayOwnerKey, readAgentRunRecord, readDurableReplayOwner } from '../streams/run-records';
import type { AgentRunRecord } from '../streams/run-records';
import type { AgentStreamsConfig } from '../streams/types';
import type { AgentStreamStepFinishPayload } from '../streams/wire';
import { AgentThreadLeaseConflictError, agentThreadStreamRuntime } from '../thread-stream-runtime';
import type { AgentThreadRunRegistration } from '../thread-stream-runtime';
import { createToolSurfaceFence, materializeToolSurfaceFence } from '../tool-surface-fence';
import type {
  AgentAbortThreadOptions,
  AgentDurableOption,
  AgentMemoryOption,
  AgentModelManagerConfig,
  StructuredOutputOptions,
  ToolsInput,
} from '../types';
import { isSupportedLanguageModel } from '../utils';

import { publishAbortRequest, releaseRemoteAbortListener } from './abort-transport';
import {
  AGENT_CONTROL_TOPIC,
  AGENT_STREAM_TOPIC,
  AgentStreamEventTypes,
  DURABLE_STOP_WHEN_ERROR_ID,
  DurableStepIds,
  markErrorForStreamRejection,
  shouldRejectStream,
  RECOVER_CHECKPOINT_NOT_AVAILABLE_ERROR_ID,
} from './constants';
import {
  DURABLE_STREAM_UNTIL_IDLE_HANDOFF,
  runDurableStreamUntilIdle,
  runResumeDurableStreamUntilIdle,
} from './durable-stream-until-idle';
import type { DurableStreamUntilIdleHandoff } from './durable-stream-until-idle';
import { closeParkedStoredSignalRun } from './execution-engine';
import type { CloseParkedSignalsOptions } from './execution-engine';
import {
  DurableExecutionFenceError,
  EXECUTION_ABANDONED_ERROR_ID,
  EXECUTION_UNVERIFIED_ERROR_ID,
  ExecutionFence,
  assertExecutionOwned,
  executionLeaseKey,
  fencePubSub,
  getExecutionClaim,
  producedThreadStream,
  readRunGeneration,
  RECOVER_RUN_ACTIVE_LOCALLY_ERROR_ID,
  resolveLeaseProvider,
  RUN_ACTIVE_ERROR_ID,
  setExecutionClaim,
  supportsRunFencing,
} from './execution-fence';
import type { UntrackedRunLiveness } from './execution-fence';
import { boundedThreadWrite, getExecutionStreamOwner, withExecutionStreamProducer } from './execution-stream-publisher';
import { createLocalRequestReader } from './local-request-reader';
import { authorizeDurableMemory, getDurableMemoryAuthorizationChecks } from './memory-fga';
import { detachFullStreamOnEnd } from './observe-full-stream';
import { persistDurableRunInput } from './persist-run-input';
import { closeUnstartedSignalRun, openRunSignalsStore, prepareForDurableExecution } from './preparation';
import type { PreparationResult, PreparationThreadTarget } from './preparation';
import { createRunAbortController } from './run-abort';
import { recordRunSavedMessages } from './run-message-refs';
import {
  clearPinnedRunRegistryEntry,
  deleteBoundRunRegistryEntry,
  evictLostRunRegistryEntry,
  endRunSpansWithError,
  getBoundRunRegistryEntry,
  isRunIdReboundFrom,
  isRunIdTaken,
  getGlobalRunRegistryEntry,
  getRunRegistryEntry,
  globalRunRegistry,
  pinGlobalRunRegistryEntry,
  registerGlobalRunRegistryEntry,
  unpinGlobalRunRegistryEntry,
  markResumeInFlight,
  deleteRunRegistryEntry,
} from './run-registry';
import type { ExtendedRunRegistry } from './run-registry';
import { carrySegmentAutoResume, segmentAutoResume } from './segment-spans';
import {
  durableSnapshotPairIsConsistent,
  getDurableSuspendedToolCalls,
  getDurableWorkflowInput,
  resolveNestedExecutionRunId,
} from './snapshot-pair';
import { CONSUMED_SIGNAL_IDS_KEY, closeStoredSignalRun, durableRunSignalsStore } from './stored-signal-drain';
import {
  createDurableAgentStream,
  createRunGenerationFilter,
  createSupersededEventFilter,
  emitChunkEvent,
  emitErrorEvent,
  emitFinishEvent,
  emitOwnershipClaimedEvent,
  newestLogIndex,
} from './stream-adapter';
import type { DurableStreamAdapterOptions, DurableStreamAdapterResult } from './stream-adapter';
import type {
  AgentAbortEventData,
  AgentChunkEventData,
  AgentStreamEvent,
  DurableAgentStepFinishResult,
  DurableAgentStreamOptions,
  DurableAgentStreamResult,
  AgentSuspendedEventData,
  DurableAgenticWorkflowInput,
  DurableToolCallInput,
  RunRegistryEntry,
  SerializableModelListEntry,
} from './types';
import { normalizeResumeGenerateArgs } from './utils/resume-generate-args';
import {
  createRuntimeDependencyFingerprint,
  serializeModelConfig,
  serializeModelList,
  serializeToolsMetadata,
} from './utils/serialize-state';
import { assertDurableToolHookPolicyAvailable } from './utils/tool-hook-policy';
import { createDurableAgenticWorkflow } from './workflows';
import { MAP_FINAL_OUTPUT_STEP_ID } from './workflows/durable-loop-builder';
import { deadlineMessageListState, runDurableDeadlineOutputPass } from './workflows/finalize-run';
import { readAccumulatedSteps } from './workflows/shared/accumulated-steps';
import { hydrateMessageListState, loadMessageListStateForResume } from './workflows/shared/message-list-state';

/** Exact recovery execution owned by a returned handle; never resolved again through a reusable run ID. */
const RECOVERY_WORKFLOW_EXECUTION = Symbol('mastra.durable.recoveryWorkflowExecution');
const pendingRuns = new Map<string, Set<object>>();
const NO_MASTRA = {};

/**
 * Run IDs being prepared under `mastra`. A pending ID is held by the instance and by the store its row will
 * live in, so instances that share a store refuse it and separate ones may use it at the same time, as
 * `isRunIdTaken` decides for registered runs. The owners are fixed here: keep the handle that added an ID
 * to delete it, because the agent can be registered with another instance in between.
 */
function pendingRunIds(mastra: Mastra | undefined) {
  const store = mastra?.getStorage()?.stores?.workflows;
  const owners: object[] = [mastra ? unwrapMastraTracingProxy(mastra) : NO_MASTRA, ...(store ? [store] : [])];
  return {
    has: (runId: string) => owners.some(owner => pendingRuns.get(runId)?.has(owner)),
    add: (runId: string) => {
      const held = pendingRuns.get(runId) ?? new Set<object>();
      for (const owner of owners) held.add(owner);
      pendingRuns.set(runId, held);
    },
    delete: (runId: string) => {
      const held = pendingRuns.get(runId);
      for (const owner of owners) held?.delete(owner);
      if (held?.size === 0) pendingRuns.delete(runId);
    },
  };
}
const RESOLVED_EXECUTION_OPTIONS = Symbol('mastra.durable.resolvedExecutionOptions');
/**
 * Marker stamped by `resume({ untilIdle })` onto the resolved-defaults object
 * it hands the idle wrapper (the `_resolvedDefaultOptions` lane) after it has
 * fully FGA-authorized the public call. The wrapper's inner `resume()` for the
 * SAME runId consumes it to skip only the duplicate provider authorization —
 * every other fail-closed gate (principal check, request-context validation,
 * owner verification) still runs. The key is a module-local Symbol, so a
 * public caller who forges a plain `_resolvedDefaultOptions` object can never
 * attach it, and a marker minted for one run never authorizes another.
 */
const RESUME_PREFLIGHT_AUTHORIZED = Symbol('mastra.durable.resumePreflightAuthorized');
/** Recoveries in progress in this process, keyed by agent and run. */
const localRecoveryClaims = new Map<string, string>();
const RECOVER_ALREADY_IN_PROGRESS_ERROR_ID = 'DURABLE_AGENT_RECOVER_ALREADY_IN_PROGRESS';
const RECOVER_SHUTDOWN_ERROR_ID = 'DURABLE_AGENT_RECOVER_SHUTDOWN';
const RECOVER_SNAPSHOT_NOT_FOUND_ERROR_ID = 'DURABLE_AGENT_RECOVER_SNAPSHOT_NOT_FOUND';
const RECOVER_RUN_SUSPENDED_ERROR_ID = 'DURABLE_AGENT_RECOVER_RUN_SUSPENDED';
const RECOVER_RUN_NOT_ACTIVE_ERROR_ID = 'DURABLE_AGENT_RECOVER_RUN_NOT_ACTIVE';
/** Stores already reported as unable to fence run writes, so each is warned about once per process. */
const unfencedStoresWarned = new WeakSet<WorkflowsStorage | MemoryStorage>();

const TRANSIENT_RECOVERY_RETRY_DELAY_MS = 30_000;
const TRANSIENT_RECOVERY_ERROR_CODES = new Set([
  'ECONNRESET',
  'ECONNREFUSED',
  'ETIMEDOUT',
  'ESOCKETTIMEDOUT',
  'LOADING',
]);

function isTransientRecoveryError(error: unknown): boolean {
  const seen = new Set<object>();
  let transient = false;
  while (typeof error === 'object' && error !== null && !seen.has(error)) {
    seen.add(error);
    if ('name' in error && error.name === 'AbortError') return false;
    if ('code' in error && typeof error.code === 'string' && TRANSIENT_RECOVERY_ERROR_CODES.has(error.code)) {
      transient = true;
    }
    if ('message' in error && typeof error.message === 'string' && /^LOADING(?:\s|$)/.test(error.message)) {
      transient = true;
    }
    error = 'cause' in error ? error.cause : undefined;
  }
  return transient;
}

/** Why `recover()` should be deferred, or `undefined` for a permanent failure. */
function recoverySkip(error: unknown): Pick<DurableAgentRecoveredRun, 'reason' | 'retryAt'> | undefined {
  const { id, details } = (error ?? {}) as { id?: unknown; details?: { retryAt?: unknown } };
  switch (id) {
    case RUN_ACTIVE_ERROR_ID:
      return typeof details?.retryAt === 'number'
        ? { reason: 'run-active', retryAt: details.retryAt }
        : { reason: 'run-active' };
    case RECOVER_RUN_ACTIVE_LOCALLY_ERROR_ID:
      return { reason: 'run-active-locally' };
    case RECOVER_ALREADY_IN_PROGRESS_ERROR_ID:
      return { reason: 'already-in-progress' };
    default:
      return isTransientRecoveryError(error)
        ? { reason: 'transient-error', retryAt: Date.now() + TRANSIENT_RECOVERY_RETRY_DELAY_MS }
        : undefined;
  }
}

/** Whether a failed owned recovery should terminate observers of the run. */
function shouldReportRecoveryFailure(error: unknown): boolean {
  const errorId = (error as { id?: unknown })?.id;
  return (
    errorId !== RECOVER_SNAPSHOT_NOT_FOUND_ERROR_ID &&
    errorId !== RECOVER_CHECKPOINT_NOT_AVAILABLE_ERROR_ID &&
    errorId !== RECOVER_RUN_SUSPENDED_ERROR_ID &&
    errorId !== RECOVER_RUN_NOT_ACTIVE_ERROR_ID &&
    errorId !== RECOVER_SHUTDOWN_ERROR_ID
  );
}

/** The caller's stream callbacks. Each one the call leaves out comes from the agent's `defaultOptions`. */
function resolveStreamCallbacks<OUTPUT>(
  options: DurableAgentStreamOptions<OUTPUT> | undefined,
  defaults: AgentExecutionOptions<OUTPUT> | undefined,
): Pick<
  DurableAgentStreamOptions<OUTPUT>,
  'onChunk' | 'onStepFinish' | 'onFinish' | 'onError' | 'onSuspended' | 'onAbort'
> {
  const fallback = defaults as DurableAgentStreamOptions<OUTPUT> | undefined;
  return {
    onChunk: options?.onChunk ?? fallback?.onChunk,
    onStepFinish: options?.onStepFinish ?? fallback?.onStepFinish,
    onFinish: options?.onFinish ?? fallback?.onFinish,
    onError: options?.onError ?? fallback?.onError,
    onSuspended: options?.onSuspended ?? fallback?.onSuspended,
    onAbort: options?.onAbort ?? fallback?.onAbort,
  };
}

interface RehydratedRecoveryState {
  requestContext: RequestContext;
  threadId?: string;
  resourceId?: string;
  messageList: MessageList;
  recoverAgentSpan?: Span<SpanType.AGENT_RUN>;
  recoverModelSpan?: AIModelGenerationSpan;
  registryEntry: RunRegistryEntry;
}

/**
 * Whether a crashed run's persisted AGENT_RUN/MODEL_GENERATION spans were
 * already ended: map-final-output ends them on completion, and a suspension
 * ends them as `suspended` (a recorded `resumedAt` means one happened). The
 * spans of a segment after a resume live only in the lost process.
 */
function originalSpansEndedBeforeCrash(snapshot: WorkflowRunState): boolean {
  const context = snapshot.context as Record<string, { status?: string; resumedAt?: number } | undefined> | undefined;
  if (context?.[MAP_FINAL_OUTPUT_STEP_ID]?.status === 'success') return true;
  return Object.values(context ?? {}).some(result => result?.resumedAt != null);
}

/** Bind freshly resolved fallback models to the ids persisted for the run. */
function rebindRecoveredModelList(
  persisted: SerializableModelListEntry[],
  enabledLive: AgentModelManagerConfig[],
): AgentModelManagerConfig[] | undefined {
  const pool = [...enabledLive];
  const bound = persisted.map(entry => {
    const index = pool.findIndex(live => live.id === entry.id);
    return index === -1 ? undefined : pool.splice(index, 1)[0];
  });

  // Generated ids cannot match across resolutions. Positional binding is safe
  // only when every unmatched entry on both sides is explicitly known to have
  // a generated id. Equal cardinality alone must never turn an explicit-id
  // rename into a valid recovery binding.
  const unmatchedPersisted = persisted.filter((_entry, index) => !bound[index]);
  if (
    unmatchedPersisted.length === pool.length &&
    unmatchedPersisted.every(entry => entry.generatedId === true) &&
    pool.every(entry => entry.generatedId === true)
  ) {
    for (let index = 0; index < bound.length; index++) {
      bound[index] ??= pool.shift();
    }
  }

  const modelList = persisted.flatMap((entry, index) => {
    const live = bound[index];
    return live ? [{ ...live, id: entry.id, enabled: true }] : [];
  });
  return modelList.length ? modelList : undefined;
}

/** Restore the persisted fallback order while retaining freshly resolved model instances. */
function rebindRecoveredExecutionModels(
  persistedModelList: SerializableModelListEntry[] | undefined,
  resolvedModels: Awaited<ReturnType<Agent['__resolveExecutionModels']>>,
): {
  model: Awaited<ReturnType<Agent['__resolveExecutionModels']>>['model'];
  modelList: AgentModelManagerConfig[] | undefined;
} {
  const enabledResolvedModels = (resolvedModels.modelList ?? []).filter(entry => entry.enabled !== false);
  const modelList = persistedModelList?.length
    ? rebindRecoveredModelList(persistedModelList, enabledResolvedModels)
    : enabledResolvedModels.length
      ? enabledResolvedModels
      : undefined;

  // A persisted fallback list owns execution order. Select its rebound first
  // model only when every persisted entry was recovered; the exact list fence
  // below will reject partial or drifted recovery before execution continues.
  const model =
    persistedModelList?.length && modelList?.length === persistedModelList.length
      ? modelList[0]!.model
      : resolvedModels.model;
  return { model, modelList };
}

/** Merge caller context with registered run state while preserving run-owned memory coordinates. */
function mergeRegisteredRunRequestContext(
  caller: RequestContext | undefined,
  registered: RequestContext | undefined,
  durableApplicationKeys: readonly string[],
): RequestContext | undefined {
  const merged = caller ?? registered;
  if (!merged) return undefined;

  if (caller && registered && caller !== registered) {
    const allowedApplicationKeys = new Set(durableApplicationKeys);
    for (const [key, value] of registered.entries()) {
      if (
        key !== 'MastraMemory' &&
        allowedApplicationKeys.has(key) &&
        !isInfrastructureRequestContextKey(key) &&
        !caller.has(key)
      ) {
        caller.set(key, value);
      }
    }
  }
  if (registered?.has('MastraMemory')) {
    merged.set('MastraMemory', registered.get('MastraMemory'));
  } else {
    merged.delete('MastraMemory');
  }
  return merged;
}

/**
 * Copy of the context a run is registered with, for a resume that passes no context of its own. The keys
 * the server auth middleware set for the starting request (its token and signed-in user, see
 * `withoutLiveRequestKeys`) are left out: those come only from the resuming request, so a resume without
 * them is neither authorized nor run as that user. A bare `user` key the app set itself is carried over.
 */
function carriedRunRequestContext(registered: RequestContext | undefined): RequestContext | undefined {
  if (!registered) return undefined;
  return new RequestContext<unknown>(Object.entries(withoutLiveRequestKeys(Object.fromEntries(registered.entries()))));
}

export type { DurableAgentStreamOptions, DurableAgentStreamResult } from './types';

/**
 * Runtime callbacks plus caller identity used to resume a durable segment.
 * Tool hooks are fixed when the run starts and cannot be added or replaced on
 * resume.
 */
export interface DurableAgentResumeOptions<OUTPUT = undefined> extends Omit<
  DurableAgentStreamOptions<OUTPUT>,
  'hooks'
> {
  /** Exact workflow resume label for the suspended tool call. */
  toolCallId?: string;
}

/** Public, capability-safe result from DurableAgent.prepare(). */
export interface DurableAgentPreparationResult {
  runId: string;
  messageId: string;
  workflowInput: DurableAgenticWorkflowInput;
  threadId?: string;
  resourceId?: string;
  /** Releases an abandoned one-time handoff without exposing its runtime bindings. */
  cleanup: () => void;
}

/**
 * Configuration for DurableAgent - wraps an existing Agent with durable execution
 */
export interface DurableAgentConfig<
  TAgentId extends string = string,
  TTools extends ToolsInput = ToolsInput,
  TOutput = undefined,
> {
  /**
   * The Agent to wrap with durable execution capabilities.
   * All agent methods (getModel, listTools, etc.) delegate to this agent.
   */
  agent: Agent<TAgentId, TTools, TOutput>;

  /**
   * Optional ID override. Defaults to agent.id.
   */
  id?: TAgentId;

  /**
   * Optional name override. Defaults to agent.name.
   */
  name?: string;

  /**
   * PubSub instance for streaming events.
   * Optional - if not provided, defaults to EventEmitterPubSub.
   */
  pubsub?: PubSub;

  /**
   * Cache instance for storing stream events.
   * Enables resumable streams - clients can disconnect and reconnect
   * without missing events.
   *
   * - If not provided: Inherits from Mastra instance, or uses InMemoryServerCache
   * - If provided: Uses the provided cache backend (e.g., Redis)
   * - If set to `false`: Disables caching (streams are not resumable)
   */
  cache?: MastraServerCache | false;

  /**
   * Maximum steps for the agentic loop.
   * Defaults to the workflow default if not specified.
   */
  maxSteps?: number;

  /**
   * Timeout in milliseconds before automatic cleanup of registry entries
   * after a stream finishes or errors. This provides a grace period for
   * late observers to access the stream.
   *
   * Defaults to 30000 (30 seconds).
   * Set to 0 to disable auto-cleanup (manual cleanup() required).
   */
  storageVersion?: 1 | 2;
  cleanupTimeoutMs?: number;

  /**
   * Explicit non-secret application RequestContext keys that may be persisted
   * in durable workflow input. Infrastructure keys and raw credentials are
   * always forbidden. Persist stable IDs/references and re-resolve credentials
   * from a trusted provider after restart.
   */
  durableRequestContextKeys?: readonly string[];

  /**
   * Overrides the snapshot-persistence policy for this agent's durable
   * workflows. Returning false for a status skips that snapshot write.
   *
   * The default policy always persists `pending | paused | suspended`
   * (required for human-in-the-loop `resume()`), and persists `running`
   * when the Mastra instance is configured with
   * `recovery: { durableAgents: 'auto' }`, or at each step boundary after
   * `mastra.shutdown()` starts (even with recovery off). `running`
   * checkpoints exist solely so `listActiveRuns()` / `recover()` /
   * `recoverActiveRuns()` can see in-flight runs after a crash or shutdown.
   *
   * Footguns when providing a custom predicate:
   * - Excluding `paused` / `suspended` breaks human-in-the-loop resume.
   * - Excluding `running` makes the agent invisible to crash recovery.
   * A guardrail warning is logged for both cases (detected by probing the
   * predicate with an empty `stepResults`, so predicates that read
   * `stepResults` may probe inaccurately — the warning is best-effort).
   *
   * EventedAgent and InngestAgent own their persistence policy and ignore
   * this option with a warning.
   */
  shouldPersistSnapshot?: ShouldPersistSnapshotFn;

  /**
   * Per-topic opt-out of the replay cache.
   *
   * Return `false` to publish a topic straight through to the underlying
   * PubSub without recording it in the cache. Subscribers of that topic then
   * receive live events only and cannot resume from an offset. Use this to
   * trade replay for minimum publish latency on hot topics when the cache is
   * remote (e.g. cross-region Redis). Run-local topics are always excluded,
   * regardless of this option.
   */
  shouldCache?: (topic: string) => boolean;
}

/**
 * DurableAgent wraps an existing Agent with durable execution capabilities.
 *
 * Key features:
 * 1. Resumable streams - clients can disconnect and reconnect without missing events
 * 2. Serializable workflow inputs - works with durable execution engines
 * 3. PubSub-based streaming - events flow through pubsub for distribution
 *
 * DurableAgent extends Agent, delegating most methods to the wrapped agent.
 * It overrides stream() to use durable execution with the agentic workflow.
 *
 * Subclasses (EventedAgent, InngestAgent) override executeWorkflow() to
 * customize how the workflow is executed.
 *
 * @example
 * ```typescript
 * import { Agent } from '@mastra/core/agent';
 * import { DurableAgent } from '@mastra/core/agent/durable';
 *
 * const agent = new Agent({
 *   id: 'my-agent',
 *   instructions: 'You are a helpful assistant',
 *   model: openai('gpt-4'),
 * });
 *
 * const durableAgent = new DurableAgent({ agent });
 *
 * const { output, runId, cleanup } = await durableAgent.stream('Hello!');
 * const text = await output.text;
 * cleanup();
 * ```
 */

/**
 * Statuses of durable agent runs discoverable via {@link DurableAgent.listActiveRuns}.
 *
 * `running` is the status reported by the workflow engine while the durable
 * agent's agentic loop is actively executing (i.e. between suspend
 * boundaries). Persisted `running` snapshots are the recovery source for runs
 * orphaned by a process restart.
 */
export type DurableAgentActiveRunStatus = Extract<WorkflowRunStatus, 'running'>;

/**
 * Filters for {@link DurableAgent.listActiveRuns}. Mirrors the
 * `listWorkflowRuns` filter contract, plus the agent-level `threadId` /
 * `resourceId` filters used by the base {@link Agent.listSuspendedRuns}.
 */
export interface DurableAgentListActiveRunsOptions {
  /** Only return runs that belong to this memory thread. */
  threadId?: string;
  /** Only return runs that belong to this memory resource. */
  resourceId?: string;
  /** Only return runs created at or after this date. */
  fromDate?: Date;
  /** Only return runs created at or before this date. */
  toDate?: Date;
  /**
   * Number of items per page. Pagination is applied when both `perPage` and
   * `page` are provided; otherwise all matching runs are returned.
   */
  perPage?: number;
  /** Zero-indexed page number. */
  page?: number;
}

/**
 * A durable agent run currently reported as `running` in workflow snapshot
 * storage. These are the runs that a boot-time or operator-initiated
 * recovery would re-drive after a process restart.
 */
export interface DurableAgentActiveRun {
  /** Run ID accepted by {@link DurableAgent.recoverActiveRuns} and workflow `restart`. */
  runId: string;
  status: DurableAgentActiveRunStatus;
  threadId?: string;
  resourceId?: string;
  /** When the run's snapshot was last persisted while running. */
  updatedAt: Date;
}

export interface DurableAgentListActiveRunsResult {
  runs: DurableAgentActiveRun[];
  /** Total number of matching runs, before pagination. */
  total: number;
}

/**
 * Outcome of a single run restart attempted by
 * {@link DurableAgent.recoverActiveRuns}. `success` means `run.restart()`
 * returned; `failed` means it threw and the error was captured so recovery
 * of remaining runs could proceed; `skipped` means the run was not orphaned,
 * recovery hit a transient error, its recovery wait timed out, or recovery was interrupted by shutdown.
 */
export interface DurableAgentRecoveredRun {
  runId: string;
  status: 'success' | 'failed' | 'skipped';
  /** Set when `status` is `failed`. */
  error?: Error;
  /**
   * Set when `status` is `skipped`:
   * - `run-active`: another execution, possibly in another process, is live.
   *   Check again at `retryAt`.
   * - `run-active-locally`: this process is executing the run.
   * - `already-in-progress`: this process is already recovering the run.
   * - `transient-error`: recovery hit a transient infrastructure error. Check again at `retryAt`.
   * - `recovery-timeout`: the attempt is still pending or its 30-second wait expired. Check again at `retryAt`.
   */
  reason?: 'run-active' | 'run-active-locally' | 'already-in-progress' | 'transient-error' | 'recovery-timeout';
  /** Epoch ms to check again: claim expiry for `run-active`, or a retry delay for `transient-error` / `recovery-timeout`. */
  retryAt?: number;
}

/**
 * Filters for {@link DurableAgent.recoverActiveRuns}. Reuses the
 * {@link DurableAgentListActiveRunsOptions} discovery filters and adds an
 * escape hatch for targeting a specific run ID.
 */
export interface DurableAgentRecoverActiveRunsOptions extends DurableAgentListActiveRunsOptions {
  /**
   * Recover a specific run by ID. When set, the discovery filters and
   * pagination fields are ignored. Useful when the caller already knows the
   * run ID from another source (e.g. their own bookkeeping).
   */
  runId?: string;
}

export interface DurableAgentRecoverActiveRunsResult {
  recovered: DurableAgentRecoveredRun[];
  /** Number of runs that restarted successfully. */
  succeeded: number;
  /** Number of runs whose restart threw. */
  failed: number;
}

/**
 * Options for {@link DurableAgent.recover}, a single-run streamable recovery
 * counterpart to {@link DurableAgent.resume}.
 *
 * `recover()` rebuilds the run's non-serializable state from the persisted
 * workflow snapshot (message list, model, tools, memory, saveQueueManager,
 * request context, agent span) and returns a fresh {@link DurableAgentStreamResult}
 * whose `fullStream` observes the recovered run through pubsub. Callbacks
 * mirror `stream()` / `resume()`.
 */
export interface DurableAgentRecoverOptions<OUTPUT = undefined> {
  /** Callback when chunk is received */
  onChunk?: (chunk: ChunkType<OUTPUT>) => void | Promise<void>;
  /** Experimental transforms applied whenever `fullStream` is consumed. */
  experimentalTransform?: MastraStreamTransformOptions<OUTPUT>;
  /** Callback when a step finishes */
  onStepFinish?: (result: DurableAgentStepFinishResult) => void | Promise<void>;
  /** Callback when the recovered run finishes */
  onFinish?: MastraOnFinishCallback<OUTPUT>;
  /** Callback when the recovered run errors */
  onError?: ({ error }: { error: Error | string }) => void | Promise<void>;
  /** Callback when the recovered run is aborted */
  onAbort?: (data: AgentAbortEventData) => void | Promise<void>;
  /** Callback when the recovered run suspends again */
  onSuspended?: (data: AgentSuspendedEventData) => void | Promise<void>;
  /**
   * Close the recovered stream once the run suspends (e.g. awaiting tool
   * approval) so callers can hand off to `resume()`. Defaults to `false`.
   */
  closeOnSuspend?: boolean;
  /**
   * Optional abort signal for the recovered segment. Forwarded onto a fresh
   * internal `AbortController` installed on the run's registry entry, so
   * `result.abort()` and the external signal can both cancel the recovered run.
   */
  abortSignal?: AbortSignal;
  /**
   * Take the run over even while another execution is live. The other
   * execution loses the run and stops; its writes are rejected when the
   * workflows store supports run fencing. Without `force`, `recover()` throws
   * `DURABLE_AGENT_RUN_ACTIVE` for a live run.
   */
  force?: boolean;
}

/** The most recent transcript in a snapshot: workflow state, else the last step output carrying one. */
function latestMessageListState(snapshot: {
  value?: Record<string, any>;
  state?: Record<string, any>;
  context?: Record<string, any>;
}): unknown {
  // Workflow state (setState) is persisted under `value`.
  if (snapshot.value?.messageListState) return snapshot.value.messageListState;
  if (snapshot.state?.messageListState) return snapshot.state.messageListState;
  let latest: { at: number; value: unknown } | undefined;
  for (const step of Object.values(snapshot.context ?? {})) {
    const value = step?.output?.messageListState;
    const at = step?.endedAt ?? step?.startedAt ?? 0;
    if (value && (!latest || at >= latest.at)) latest = { at, value };
  }
  return latest?.value;
}

interface ThreadStartReservation {
  /** The run holds its thread, reserved for it here or by the caller that starts it (a wake, a queued message). */
  holdsThread: boolean;
  /** Gives the thread back. Absent when the caller reserved it: it settles its reservation and the input that joined. */
  release?: () => void;
  /** True once this preparation attempt was aborted, independent of abort tombstone TTL/eviction. */
  isAborted?: () => boolean;
  /** Holds this attempt's reservation across a storage write; returns undefined if the reservation was lost. */
  beginWrite?: () => (() => void) | undefined;
  /** Registers an exact-owner cleanup that runs immediately if preparation is aborted before release. */
  onAbortCleanup?: (cleanup: () => Promise<void>) => void;
  /** Defers a teardown hook to run after in-flight preparation writes settle and before the reservation releases. */
  deferAfterPendingWrites?: (hook: () => Promise<void>) => boolean;
  /** Detaches this attempt's abort tracker once the attempt registers or exits. */
  finish?: () => void;
}

type ThreadRunRegistration = ReturnType<typeof agentThreadStreamRuntime.registerRun>;

export class DurableAgent<
  TAgentId extends string = string,
  TTools extends ToolsInput = ToolsInput,
  TOutput = undefined,
> extends Agent<TAgentId, TTools, TOutput> {
  /** Explicitly identifies the built-in recovery lifecycle to structural consumers. */
  readonly supportsRunRecovery = true as const;
  protected static readonly executionEngine: 'default' | 'evented' = 'default';

  protected override get returnsDurableStreamResult(): boolean {
    return true;
  }

  /** The wrapped agent */
  readonly #storageVersion: 1 | 2;
  readonly #streamConfig: AgentStreamsConfig;
  #wrapperStreamBus?: AgentStreamBus;

  /** The wrapped agent */
  readonly #wrappedAgent: Agent<TAgentId, TTools, TOutput>;

  readonly #recoveryAttempts = new Map<string, Promise<DurableAgentRecoveredRun | undefined>>();

  /** The durable workflow for agent execution */
  #workflow: ReturnType<typeof createDurableAgenticWorkflow> | null = null;

  /** Maximum steps for the agentic loop */
  readonly #maxSteps?: number;

  /** Mastra instance (set via __setMastra when registered) */
  #mastra: Mastra | undefined;

  /** Dynamic defaults resolved by #resolveExecutionOptions, so later rebuilds never re-resolve them. */
  #resolvedDefaultsByOptions = new WeakMap<object, AgentExecutionOptions<TOutput>>();

  /** The stream segment (stream() or resume()) that currently owns each run id's shared state. */
  #segmentOwner = new Map<string, symbol>();
  #timedOutExecutions = new WeakSet<ExecutionFence>();
  /**
   * Upstream #31013: the accepted input and registry entry of each execution, so a run settled at its total
   * deadline can still save what completed in time (the run never reaches its finish step).
   */
  #deadlineSaveInputs = new WeakMap<ExecutionFence, { input: DurableAgenticWorkflowInput; entry: RunRegistryEntry }>();
  /** Runs whose pre-start restartable row this instance wrote and may still discard on failure (#30791). */
  #restartableStarts = new Set<string>();

  /** Stable identities for non-plain request values used in prepared handoffs. */
  #preparedRequestObjectIds = new WeakMap<object, number>();

  #nextPreparedRequestObjectId = 1;

  #preparedRequestSymbolIds = new Map<symbol, number>();

  #nextPreparedRequestSymbolId = 1;

  /** One-time prepare() results, kept private so callers cannot rewrite the handoff. */
  #preparedExecutions = new Map<
    string,
    { requestFingerprint: string; integrityFingerprint: string; preparation: PreparationResult<TOutput> }
  >();

  /**
   * `resume()` calls still setting up on each registry entry. Several can share one, because a resume finds the
   * entry another one rebuilt from storage; `refused` leaves removing it to the last of them.
   */
  readonly #resumeSetups = new WeakMap<RunRegistryEntry, { resumes: number; refused: boolean }>();

  /** Explicit application context allowlist for durable serialization. */
  readonly #durableRequestContextKeys: readonly string[];

  /**
   * User-supplied snapshot-persistence policy
   * (see DurableAgentConfig.shouldPersistSnapshot). Protected so subclasses
   * that pin their own policy (EventedAgent) can detect and warn when set.
   */
  protected readonly userShouldPersistSnapshot: ShouldPersistSnapshotFn | undefined;

  /** Whether the one-time persistence-policy guardrail warnings have run */
  #warnedPersistencePolicy = false;

  /**
   * Create a new DurableAgent that wraps an existing Agent
   */
  constructor(config: DurableAgentConfig<TAgentId, TTools, TOutput>) {
    const {
      agent,
      id: idOverride,
      name: nameOverride,
      pubsub,
      cache,
      maxSteps,
      cleanupTimeoutMs,
      durableRequestContextKeys,
      shouldCache,
      shouldPersistSnapshot,
      storageVersion,
    } = config;

    // Use provided id/name or fall back to agent.id/agent.name
    const agentId = idOverride ?? agent.id;
    const agentName = nameOverride ?? agent.name ?? agent.id;
    validateMaxSteps(maxSteps);

    // Call Agent constructor with minimal config - we delegate to the wrapped agent
    super({
      id: agentId as TAgentId,
      name: agentName,
      // Delegate to wrapped agent's instructions
      instructions: ({ requestContext }) => agent.getInstructions({ requestContext }),
      // Keep the base Agent model lazy. Eagerly calling getModel() here resolves
      // tenant-scoped model factories with an empty RequestContext before any
      // execution/admission boundary and can also create an unhandled rejected
      // promise during construction.
      model: ({ requestContext }) => agent.getModel({ requestContext }),
      notifications: agent.__getNotificationConfig(),
      durable: { executionEngine: (new.target as unknown as typeof DurableAgent).executionEngine },
    });

    this.#wrappedAgent = agent;
    // `maxRetries` is a public field on Agent, so read and write it through the wrapped agent.
    Object.defineProperty(this, 'maxRetries', {
      get: () => agent.maxRetries,
      set: (value: number | undefined) => {
        agent.maxRetries = value;
      },
      enumerable: true,
      configurable: true,
    });

    this.#storageVersion = storageVersion ?? 1;
    this.#streamConfig = { pubsub, cache, cleanupTimeoutMs, shouldCache };
    this.#maxSteps = maxSteps;
    this.#durableRequestContextKeys = Object.freeze([...(durableRequestContextKeys ?? [])]);
    this.userShouldPersistSnapshot = shouldPersistSnapshot;

    // Keep processor access on the wrapped agent, but dispatch through this wrapper.
    this.#wrappedAgent.getChannels()?.__setDispatchAgent(this);
  }

  /** @internal Read one request-context value captured in a suspended durable run snapshot. */
  // `toolCallId` is accepted for the base signature but ignored: the durable path reads `context.input`, written once at start.
  override async __getSuspendedRunRequestContextValue({
    runId,
    key,
  }: {
    runId: string;
    key: string;
    toolCallId?: string;
  }): Promise<unknown> {
    if (!this.#mastra) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_NO_MASTRA',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" __getSuspendedRunRequestContextValue() requires the agent to be registered on a Mastra instance.`,
        details: { agentName: this.name, runId },
      });
    }

    const workflowsStore = await this.#mastra.getStorage()?.getStore('workflows');
    if (!workflowsStore) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_NO_STORAGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" __getSuspendedRunRequestContextValue() requires persistent storage to load the run snapshot.`,
        details: { agentName: this.name, runId },
      });
    }

    const persisted = await workflowsStore.getWorkflowRunById({
      runId,
      workflowName: DurableStepIds.AGENTIC_LOOP,
    });
    if (!persisted) return undefined;
    const snapshot: WorkflowRunState =
      typeof persisted.snapshot === 'string' ? JSON.parse(persisted.snapshot) : persisted.snapshot;
    const workflowInput = snapshot?.context?.input as DurableAgenticWorkflowInput | undefined;
    if (workflowInput?.__workflowKind !== 'durable-agent' || workflowInput.agentId !== this.id) return undefined;
    return workflowInput.requestContextEntries?.[key];
  }

  // ===========================================================================
  // Lazy PubSub/Cache initialization (allows inheriting cache from Mastra)
  // ===========================================================================

  /**
   * Get the resolved cache instance.
   * Lazily initialized to allow inheriting from Mastra.
   */
  get cache(): MastraServerCache | null {
    return this.__getStreamBus().forRun(this.__usesSharedRunLog()).cache;
  }

  /**
   * Get the PubSub instance.
   * Returns CachingPubSub if caching is enabled, otherwise the inner pubsub.
   */
  get pubsub(): PubSub {
    return this.__getStreamBus().forRun(this.__usesSharedRunLog()).pubsub;
  }

  /**
   * Mark `runId` as being recovered by this process, and return the release.
   * A second `recover()` of the same run in this process fails fast instead
   * of contending for the claim. Across processes the run's execution claim
   * picks the winner.
   */
  #claimLocalRecovery(runId: string): () => void {
    const key = JSON.stringify([this.id, runId]);
    if (localRecoveryClaims.has(key)) {
      throw new MastraError({
        id: RECOVER_ALREADY_IN_PROGRESS_ERROR_ID,
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" recover(${runId}): this process is already recovering this run.`,
        details: { agentName: this.name, runId },
      });
    }
    const token = crypto.randomUUID();
    localRecoveryClaims.set(key, token);
    return () => {
      if (localRecoveryClaims.get(key) === token) localRecoveryClaims.delete(key);
    };
  }

  /**
   * Liveness of a run without an execution claim, i.e. one started before runs
   * were claimed: a live run keeps renewing its thread's lease. A run without a
   * thread has no signal and counts as not live.
   */
  #untrackedRunLiveness(runId: string, workflowInput: DurableAgenticWorkflowInput): UntrackedRunLiveness | undefined {
    const memoryInfo = (
      workflowInput.messageListState as { memoryInfo?: { threadId?: string; resourceId?: string } } | undefined
    )?.memoryInfo;
    const threadId = workflowInput.state?.threadId ?? memoryInfo?.threadId;
    if (!threadId) return undefined;
    const resourceId = workflowInput.state?.resourceId ?? memoryInfo?.resourceId;
    return {
      isLive: () => agentThreadStreamRuntime.isRunHoldingThreadLease(this.getPubSub(), runId, threadId, resourceId),
      ttlMs: agentThreadStreamRuntime.threadLeaseTtlMs,
    };
  }

  /**
   * The transcript as of the crash. The loop snapshot's input only has the one the run
   * started with; later steps keep it in the nested execution workflow's state.
   */
  async #loadLatestMessageListState(
    workflowsStore: WorkflowsStorage,
    runId: string,
    fallbackSnapshot: WorkflowRunState,
  ): Promise<Awaited<ReturnType<typeof hydrateMessageListState>> | undefined> {
    let latest: unknown;
    try {
      // Evented iterations have their own run id, which the parent records; the default engine's
      // iterations share one row under this run's id, so it always holds the newest one.
      const nestedRunId = fallbackSnapshot.context?.[DurableStepIds.AGENTIC_EXECUTION]?.metadata?.nestedRunId;
      const nested = await workflowsStore.getWorkflowRunById({
        runId: typeof nestedRunId === 'string' ? nestedRunId : runId,
        workflowName: DurableStepIds.AGENTIC_EXECUTION,
      });
      const snapshot = typeof nested?.snapshot === 'string' ? JSON.parse(nested.snapshot) : nested?.snapshot;
      latest = snapshot && latestMessageListState(snapshot);
    } catch {
      // Fall back to the supplied snapshot.
    }
    latest ??= latestMessageListState(fallbackSnapshot);
    if (!latest) return undefined;
    // Messages memory already stores are kept as refs; restore them so callers
    // see the full rows (e.g. ToolSearch results). #loadRecalledMessages has
    // already loaded them, so this normally needs no storage read.
    return hydrateMessageListState(
      { getInitData: () => fallbackSnapshot.context?.input, mastra: this.#mastra },
      latest as Parameters<typeof hydrateMessageListState>[1],
    );
  }

  async #loadRecoverableSnapshot(
    workflowsStore: WorkflowsStorage,
    runId: string,
  ): Promise<{ snapshot: WorkflowRunState; workflowInput: DurableAgenticWorkflowInput }> {
    const persisted = await workflowsStore.getWorkflowRunById({
      runId,
      workflowName: DurableStepIds.AGENTIC_LOOP,
    });
    if (!persisted) {
      throw new MastraError({
        id: RECOVER_SNAPSHOT_NOT_FOUND_ERROR_ID,
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text:
          `DurableAgent "${this.name}" recover(${runId}): no persisted workflow snapshot found. ` +
          `The run may have already completed or been cleaned up.`,
        details: { agentName: this.name, runId },
      });
    }

    const snapshot =
      typeof persisted.snapshot === 'string'
        ? (JSON.parse(persisted.snapshot) as WorkflowRunState)
        : persisted.snapshot;
    if (
      snapshot?.status === 'pending' &&
      snapshot.context != null &&
      typeof snapshot.context === 'object' &&
      !Array.isArray(snapshot.context) &&
      !Object.prototype.hasOwnProperty.call(snapshot.context, 'input')
    ) {
      throw new MastraError({
        id: RECOVER_CHECKPOINT_NOT_AVAILABLE_ERROR_ID,
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" recover(${runId}): no restartable checkpoint has been persisted yet. Enable recovery: { durableAgents: 'auto' } or a shouldPersistSnapshot policy that includes "running" before starting the run.`,
        details: { agentName: this.name, runId, snapshotStatus: snapshot.status },
      });
    }
    const workflowInput = snapshot?.context?.input as DurableAgenticWorkflowInput | undefined;
    if (!workflowInput || workflowInput.__workflowKind !== 'durable-agent') {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_INVALID_SNAPSHOT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `DurableAgent "${this.name}" recover(${runId}): persisted snapshot does not contain a durable-agent workflow input.`,
        details: { agentName: this.name, runId },
      });
    }

    if (workflowInput.agentId !== this.id) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_AGENT_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" recover(${runId}): persisted run belongs to agent "${workflowInput.agentId}", not "${this.id}".`,
        details: { agentName: this.name, runId, ownerAgentId: workflowInput.agentId },
      });
    }
    if (workflowInput.requiredRequestContextCapabilities?.authToken === true) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_AUTH_TOKEN_REQUIRED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" recover(${runId}) requires trusted auth-token reinjection and cannot reuse persisted credentials.`,
        details: { agentName: this.name, runId },
      });
    }
    assertDurableToolHookPolicyAvailable({ serialized: workflowInput.options?.toolHookPolicy });

    // Recovery re-drives the run with `restart()`, which the engine only accepts
    // for runs that were active when the process stopped (`running`/`waiting`, or
    // a nested `pending` run) plus the terminal snapshots `_restart` short-circuits
    // (`success`/`failed`/`tripwire`). Every other status would otherwise surface
    // as a single "This workflow run was not active" error chunk, asynchronously,
    // long after `recover()` resolved. Reject up front and say what to do instead:
    // a run suspended on a tool call or an approval is continued with `resume()`.
    // Checked again after the claim, since the run may suspend between discovery
    // and the claim.
    const restartable =
      snapshot.status === 'running' ||
      snapshot.status === 'waiting' ||
      snapshot.status === 'success' ||
      snapshot.status === 'failed' ||
      snapshot.status === 'tripwire' ||
      (snapshot.status === 'pending' &&
        snapshot.context != null &&
        Object.prototype.hasOwnProperty.call(snapshot.context, 'input'));
    if (!restartable) {
      throw new MastraError({
        // A suspended run is not orphaned: it waits for resume().
        id: snapshot.status === 'suspended' ? RECOVER_RUN_SUSPENDED_ERROR_ID : RECOVER_RUN_NOT_ACTIVE_ERROR_ID,
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text:
          `DurableAgent "${this.name}" recover(${runId}): run status is "${snapshot.status}", ` +
          `so the run cannot be recovered. Runs suspended on a tool call or an approval are ` +
          `continued with resume(${runId}, ...), not recover().`,
        details: { agentName: this.name, runId, status: snapshot.status },
      });
    }

    return { snapshot, workflowInput };
  }

  async #loadSuspendedIteration(
    runId: string,
  ): Promise<{ toolCalls: ToolCallChunk[]; resumedText?: { priorText: string; stepText: string } }> {
    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    const outerRun = await workflowsStore?.getWorkflowRunById({ runId, workflowName: DurableStepIds.AGENTIC_LOOP });
    if (!outerRun) return { toolCalls: [] };
    const outerSnapshot: WorkflowRunState =
      typeof outerRun.snapshot === 'string' ? JSON.parse(outerRun.snapshot) : outerRun.snapshot;
    const iteration = outerSnapshot.context?.[DurableStepIds.AGENTIC_EXECUTION];
    const nestedRunId = iteration?.metadata?.nestedRunId ?? runId;
    const persisted = await workflowsStore?.getWorkflowRunById({
      runId: nestedRunId,
      workflowName: DurableStepIds.AGENTIC_EXECUTION,
    });
    if (!persisted) return { toolCalls: [] };

    const snapshot =
      typeof persisted.snapshot === 'string'
        ? (JSON.parse(persisted.snapshot) as WorkflowRunState)
        : persisted.snapshot;
    const llmStep = snapshot.context?.[DurableStepIds.LLM_EXECUTION];
    if (llmStep?.status !== 'success') return { toolCalls: [] };
    // The step records hold completed iterations (in workflow state, or in the
    // nested input on runs that never seeded them); the LLM output holds the
    // current iteration, which has not reached the accumulator yet.
    const accumulatedSteps: Array<{ text?: string; toolCalls?: DurableToolCallInput[]; finishReason?: string }> =
      readAccumulatedSteps(snapshot.value, snapshot.context.input);
    const toolCalls: DurableToolCallInput[] = [
      ...accumulatedSteps.flatMap(step => step.toolCalls ?? []),
      ...(llmStep.output.toolCalls ?? []),
    ];
    // The text streamed before the suspension belongs to the resumed run's text, as on the
    // plain Agent, which restores it from its own snapshot (#27504).
    const stepText: string = llmStep.output.text ?? '';
    const priorText = accumulatedSteps
      .filter(step => step.finishReason !== 'retry')
      .map(step => step.text ?? '')
      .join('');

    const toolCallChunks: ToolCallChunk[] = toolCalls.map(toolCall => ({
      type: 'tool-call',
      runId,
      from: ChunkFrom.AGENT,
      payload: {
        toolCallId: toolCall.toolCallId,
        toolName: toolCall.toolName,
        args: toolCall.args,
        providerMetadata: toolCall.providerMetadata as ToolCallChunk['payload']['providerMetadata'],
        providerExecuted: toolCall.providerExecuted,
        output: toolCall.output,
      },
    }));
    return { toolCalls: toolCallChunks, resumedText: { priorText, stepText } };
  }

  /**
   * Loads the recalled messages a persisted run keeps as refs in its transcript
   * before resume() or recover() runs anything. A memory storage failure then
   * rejects the call and leaves the run as it was. Failing in a step instead,
   * after a resumed tool already ran, would end the run.
   */
  async #loadRecalledMessages(runId: string, snapshot?: WorkflowRunState, requestContext?: RequestContext) {
    if (!snapshot) {
      const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
      const persisted = await workflowsStore?.getWorkflowRunById({ runId, workflowName: DurableStepIds.AGENTIC_LOOP });
      snapshot =
        typeof persisted?.snapshot === 'string'
          ? (JSON.parse(persisted.snapshot) as WorkflowRunState)
          : persisted?.snapshot;
    }
    if (!snapshot) return;
    await loadMessageListStateForResume({
      state: (snapshot.context as Record<string, unknown> | undefined)?.__state ?? snapshot.value,
      getInitData: () => snapshot.context?.input,
      mastra: this.#mastra,
      requestContext,
    });
  }

  /**
   * Rebuild and register the stream for a claimed recovery attempt. Rolls back
   * every partial registration and releases the claim if setup fails.
   */
  async #setupRecoveredStream({
    runId,
    workflowInput,
    requestContext,
    threadId,
    resourceId,
    messageList,
    registryEntry,
    options,
    scheduleAutoCleanup,
    executionFence,
  }: {
    runId: string;
    workflowInput: DurableAgenticWorkflowInput;
    requestContext: RequestContext;
    threadId?: string;
    resourceId?: string;
    messageList: MessageList;
    registryEntry: RunRegistryEntry;
    options?: DurableAgentRecoverOptions<TOutput>;
    scheduleAutoCleanup: () => void;
    executionFence: ExecutionFence;
  }): Promise<{
    stream: DurableStreamAdapterResult<TOutput>;
    threadRegistration?: AgentThreadRunRegistration;
  }> {
    let streamCleanup: (() => void) | undefined;
    let streamOutput: MastraModelOutput<TOutput> | undefined;
    let threadRegistration: AgentThreadRunRegistration | undefined;
    try {
      this.#assertRecoveryActive();
      executionFence.throwIfLost();
      registryEntry.messageList = messageList;
      registryEntry.agentId = this.id;
      const readLocalRequest = createLocalRequestReader(runId, registryEntry, this.#mastra);
      // Registration stays run-identity scoped: the entry carries the immutable
      // runtime binding this recovery resolved, and a colliding registration for
      // the same runId is rejected instead of silently rebinding it. The
      // collision fence itself runs in `recover()` before this method is
      // entered — see the comment there — so a refused duplicate never reaches
      // this try's catch. `registerGlobalRunRegistryEntry` still throws on a
      // collision as a last-resort backstop; it cannot fire here because the
      // fence and this registration run in the same synchronous turn.
      registerGlobalRunRegistryEntry(runId, registryEntry, this.#mastra);
      this.executionRunRegistry.registerWithMessageList(runId, registryEntry, messageList, { threadId, resourceId });
      await this.#attachStreamPublisher(runId, { threadId, resourceId });

      // Persistent backends may retain chunks from the pre-crash segment.
      const recoveredDefaults = (await this.#wrappedAgent.getDefaultOptions({ requestContext })) as any;
      const recoverOffset = await this.#getPubsubOffset(runId);
      this.#assertRecoveryActive();
      executionFence.throwIfLost();
      const stream = createDurableAgentStream<TOutput>({
        agent: this.#wrappedAgent as Agent<any, any, any, any>,
        pubsub: this.pubsub,
        runId,
        minGeneration: executionFence.generation,
        onTerminalEvent: this.#owningReaderTerminal(runId, executionFence),
        messageId: workflowInput.messageId ?? crypto.randomUUID(),
        model: {
          modelId: workflowInput.modelConfig?.modelId,
          provider: workflowInput.modelConfig?.provider,
          version: 'v3',
        },
        threadId,
        resourceId,
        offset: recoverOffset,
        readLocalRequest,
        messageListFollowsStream: () => !this.executesStepsLocally,
        onChunk: options?.onChunk,
        experimentalTransform: options?.experimentalTransform,
        onStepFinish: options?.onStepFinish,
        onFinish: async (result: any) => {
          await recoveredDefaults?.onFinish?.(result);
          await options?.onFinish?.(result);
        },
        onStreamFinished: scheduleAutoCleanup,
        onError: async error => {
          await recoveredDefaults?.onError?.(error);
          await options?.onError?.(error);
          scheduleAutoCleanup();
        },
        onAbort: async data => {
          try {
            await recoveredDefaults?.onAbort?.(data);
            await options?.onAbort?.(data);
          } finally {
            scheduleAutoCleanup();
          }
        },
        onSuspended: options?.onSuspended,
        // Close (when requested) on the persisted workflow result in recover(),
        // not on the SUSPENDED event, which can precede a resumable snapshot.
        closeOnSuspend: false,
        messageList,
        // SAFETY: registry entries store the schema without the stream's OUTPUT type
        // parameter; the stream adapter re-casts it at its own consumption boundary.
        structuredOutput: registryEntry.structuredOutput as any,
        requestContext: registryEntry.requestContext,
        outputProcessors: registryEntry.outputProcessors,
        returnScorerData: workflowInput.options?.returnScorerData,
        tracingContext: registryEntry.agentSpan ? { currentSpan: registryEntry.agentSpan } : undefined,
      });
      streamCleanup = stream.cleanup;
      streamOutput = stream.output;
      await this.#raceFenceLoss(stream.ready, executionFence).catch(error => {
        if (this.#timedOutExecutions.has(executionFence)) return stream.ready;
        throw error;
      });
      if (
        (await this.#redeliverDeadlineError(registryEntry, executionFence)) ||
        this.#timedOutExecutions.has(executionFence)
      ) {
        return { stream, threadRegistration };
      }
      this.#assertRecoveryActive();

      const recoverStreamOptions: AgentExecutionOptions<TOutput> = {
        runId,
        requestContext,
        ...(threadId
          ? {
              memory: {
                thread: threadId,
                ...(resourceId ? { resource: resourceId } : {}),
              },
            }
          : {}),
      } as AgentExecutionOptions<TOutput>;
      executionFence.throwIfLost();
      threadRegistration = await agentThreadStreamRuntime.registerRun(
        this as unknown as Agent<any, any, any, any>,
        stream.output,
        recoverStreamOptions,
        this.getPubSub(),
        {
          strict: true,
          ...(options?.closeOnSuspend ? {} : { continuation: 'across-suspension' as const }),
          validate: () => {
            this.#assertRecoveryActive();
            executionFence.throwIfLost();
          },
          generation: executionFence.generation,
          ownershipLost: () => !executionFence.ownsRunTopics(),
          stepOwner: () => getBoundRunRegistryEntry(runId, registryEntry.runtimeBindingId, this.#mastra),
          ...(await this.#storedSignalRegistration(runId, workflowInput, requestContext)),
          ...(this.#producesThreadStream(workflowInput.options?.callOutputProcessors === true)
            ? { produced: true, resumes: true }
            : {}),
          terminateReader: () => {
            stream.detach();
            if (registryEntry.runtimeBindingId) {
              this.#cleanupBoundRun(runId, registryEntry.runtimeBindingId, {
                keepTopic: true,
                expectedEntry: registryEntry,
              });
            }
          },
        },
      );
      this.#assertRecoveryActive();
      executionFence.throwIfLost();
      return { stream, threadRegistration };
    } catch (error) {
      const settlement = await executionFence.settle(async () => {});
      try {
        // A superseded execution leaves the thread lease to the new owner,
        // which holds it under the same runId.
        await threadRegistration?.rollback({ releaseLease: settlement !== 'superseded' });
      } catch (rollbackError) {
        this.#mastra
          ?.getLogger?.()
          ?.warn?.(`[DurableAgent] recover(${runId}) failed to roll back thread registration: ${rollbackError}`);
      }
      if (streamOutput) {
        agentThreadStreamRuntime.closeRunContinuation(streamOutput, this.getPubSub());
      }
      streamCleanup?.();
      if (this.executionRunRegistry.get(runId) === registryEntry) {
        this.executionRunRegistry.cleanupBound(runId, registryEntry.runtimeBindingId);
      }
      if (getGlobalRunRegistryEntry(runId, this.#mastra) === registryEntry) {
        clearPinnedRunRegistryEntry(runId, registryEntry);
        deleteBoundRunRegistryEntry(runId, registryEntry.runtimeBindingId, registryEntry);
      }
      if (settlement !== 'superseded') {
        await this.#reportRecoveryFailure(runId, error, executionFence.generation);
      }
      throw error;
    }
  }

  #producesThreadStream(callOutputProcessors: boolean): boolean {
    if (callOutputProcessors) return false;
    if (this.resolveWorkflowEngine() !== 'evented') return false;
    const runBus = this.#mastra?.pubsub;
    const threadBus = this.getPubSub();
    return !!runBus && !!threadBus && threadBus.__rawBus() === runBus.__rawBus() && reachesOtherProcesses(runBus);
  }

  #detachProducedRunOnShutdown(entry: RunRegistryEntry | undefined, executionFence: ExecutionFence): void {
    const bus = this.#mastra?.pubsub ?? this.getPubSub();
    if (this.resolveWorkflowEngine() !== 'evented' || !bus || !reachesOtherProcesses(bus)) return;
    if (executionFence.generation === undefined) return;
    for (const registered of new Set([entry, getRunRegistryEntry(executionFence.runId, this.#mastra)])) {
      if (registered) registered.eventedExecution = true;
    }
  }

  #setClaimThreadStream(
    requestContext: RequestContext | undefined,
    runId: string,
    executionFence: ExecutionFence,
    stream: { streamId: string; threadId: string; resourceId?: string } | undefined,
    produced = false,
  ): void {
    if (!requestContext || stream === undefined) return;
    const { streamId } = stream;
    const current = getExecutionClaim(requestContext, runId);
    if (current && current.executionId !== executionFence.executionId) return;
    const claim = current ?? executionFence.claim;
    const thread = produced ? stream : undefined;
    setExecutionClaim(requestContext, runId, {
      ...claim,
      threadStream: {
        streamId,
        ...(thread
          ? {
              mode: 'produced',
              threadId: thread.threadId,
              ...(thread.resourceId ? { resourceId: thread.resourceId } : {}),
            }
          : {}),
      },
      ...(thread && claim.generation !== undefined
        ? { threadId: thread.threadId, ...(thread.resourceId ? { resourceId: thread.resourceId } : {}) }
        : {}),
    });
  }

  async #publishProducedStart(
    requestContext: RequestContext | undefined,
    runId: string,
    executionFence: ExecutionFence,
    part: ChunkType<any>,
  ): Promise<void> {
    const claim = getExecutionClaim(requestContext, runId);
    const stream = producedThreadStream(claim);
    const bus = this.getPubSub();
    if (!claim || !stream || !bus || executionFence.isLost()) return;
    await boundedThreadWrite(
      () =>
        agentThreadStreamRuntime.publishProducedPart(bus, stream, {
          runId,
          streamId: stream.streamId,
          part,
          sourceId: `exec:${claim.executionId}`,
          generation: claim.generation,
        }),
      error => this.logger.warn('Failed to write the start of a produced thread stream', { runId, error }),
    );
  }

  #assertRecoveryActive(): void {
    if (this.#mastra?.__shuttingDown) {
      throw new MastraError({
        id: RECOVER_SHUTDOWN_ERROR_ID,
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: 'Durable recovery stopped because Mastra is shutting down',
      });
    }
  }

  async #reportRecoveryFailure(runId: string, error: unknown, generation: number | undefined): Promise<boolean> {
    // Late setup can fail after pubsub teardown; preserve the failure outcome without publishing.
    if (this.#mastra?.__shuttingDown || !shouldReportRecoveryFailure(error)) return false;
    const normalizedError = error instanceof Error ? error : new Error(String(error));
    if (normalizedError instanceof AgentThreadLeaseConflictError) {
      return false;
    }

    try {
      await this.emitError(runId, normalizedError, generation);
      return true;
    } catch (reportingError) {
      this.#mastra
        ?.getLogger?.()
        ?.warn?.(`[DurableAgent] recover(${runId}) failed to publish terminal error: ${reportingError}`);
      return false;
    }
  }

  /**
   * Settle `operation`, or throw the loss error as soon as the execution loses
   * its claim. A superseded recovery then unwinds even when the work it waits
   * on ignores the abort signal.
   */
  #raceFenceLoss<T>(operation: Promise<T>, executionFence: ExecutionFence): Promise<T> {
    const lost = new Promise<never>((_, reject) => executionFence.onLost(reject));
    // The loser of the race must not surface as an unhandled rejection.
    lost.catch(() => {});
    return Promise.race([operation, lost]);
  }

  async #rehydrateRecoveryState({
    runId,
    workflowInput,
    abortController,
    onTerminalDeadline,
    executionFence,
    originalSpansEnded,
    latestMessageListState,
  }: {
    runId: string;
    workflowInput: DurableAgenticWorkflowInput;
    abortController: AbortController;
    onTerminalDeadline?: () => void;
    executionFence: ExecutionFence;
    originalSpansEnded: boolean;
    /** The transcript as of the crash; `workflowInput` only has the one the run started with. */
    latestMessageListState?: unknown;
  }): Promise<RehydratedRecoveryState> {
    // 1. Rebuild the RequestContext from the persisted JSON-safe snapshot.
    const requestContext: RequestContext = workflowInput.requestContextEntries
      ? new RequestContext(Object.entries(workflowInput.requestContextEntries) as Iterable<readonly [string, unknown]>)
      : new RequestContext();
    if (workflowInput.versions) {
      requestContext.set(MASTRA_VERSIONS_KEY, structuredClone(workflowInput.versions));
    }
    restoreRunAgentScopes(requestContext, workflowInput.state?.scopeGrant);

    // 2. Rebuild MessageList from the persisted state. threadId/resourceId
    //    come from the workflow input's `state` block when present; older
    //    snapshots may only have them under `messageListState.memoryInfo`.
    const messageListMemoryInfo = (
      workflowInput.messageListState as { memoryInfo?: { threadId?: string; resourceId?: string } } | undefined
    )?.memoryInfo;
    const threadId = workflowInput.state?.threadId ?? messageListMemoryInfo?.threadId;
    const resourceId = workflowInput.state?.resourceId ?? messageListMemoryInfo?.resourceId;
    const observationalMemorySourceWriteGuard =
      workflowInput.options?.observationalMemorySourceWriteGuard ??
      workflowInput.messageListState?.memoryInfo?.observationalMemorySourceWriteGuard;

    // `requestContextEntries` captures caller state before preparation adds
    // the run-owned memory context. Rebuild it from the persisted run so a
    // recovered execution cannot inherit a caller or parent thread.
    if (threadId && resourceId) {
      requestContext.set('MastraMemory', {
        thread: { id: threadId },
        resourceId,
        memoryConfig: workflowInput.state?.memoryConfig,
        ...(observationalMemorySourceWriteGuard ? { observationalMemorySourceWriteGuard } : {}),
      });
    } else {
      requestContext.delete('MastraMemory');
    }
    const messageList = new MessageList({ threadId, resourceId });
    try {
      // The persisted input keeps messages memory already stores as refs.
      messageList.deserialize(
        await hydrateMessageListState(
          { getInitData: () => workflowInput, mastra: this.#mastra },
          workflowInput.messageListState,
        ),
      );
    } catch (err) {
      // Fresh (never-executed) snapshots may have a minimal `messageListState`;
      // fall back to an empty MessageList so recovery still proceeds. The
      // workflow steps rebuild the real MessageList from serialized input.
      this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] recover(${runId}) messageList deserialize skipped: ${err}`);
    }

    // 3. Rebuild the exact native agent runtime. Registry-required runs cannot
    // fall back to name-based substitution inside a workflow step.
    const wrapped = this.#wrappedAgent as Agent<string, any, TOutput>;
    if (workflowInput.options?.toolSurfaceFence !== undefined) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_REPLACEMENT_TOOLS_UNRECOVERABLE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" recover(${runId}) cannot reconstruct call-time replacement tool implementations.`,
        details: { agentName: this.name, runId },
      });
    }
    const defaultOptionsPromise = wrapped.getDefaultOptions({ requestContext });
    const memoryPromise = wrapped.getMemory({ requestContext });
    const resolvedMemoryPromise = memoryPromise.then(value => ({ value }));
    const resolvedModelsPromise = wrapped.__resolveExecutionModels({ requestContext });
    const recoveredModelsPromise = resolvedModelsPromise.then(resolvedModels =>
      rebindRecoveredExecutionModels(workflowInput.modelList, resolvedModels),
    );
    const processorsPromise = resolvedMemoryPromise
      .then(resolvedMemory => wrapped.__resolveExecutionProcessors(requestContext, resolvedMemory))
      .catch(cause => {
        throw new MastraError(
          {
            id: 'DURABLE_AGENT_RECOVER_PROCESSOR_RESOLUTION_FAILED',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.USER,
            text: `DurableAgent "${this.name}" recover(${runId}) could not reconstruct its processor surface.`,
            details: { agentName: this.name, runId },
          },
          cause,
        );
      });
    const recoverableProcessorsPromise = processorsPromise.then(processors => {
      // Framework-default error processors (the stability stack) are stateless
      // per request and are rebuilt identically; configured and memory-contributed
      // ones carry request-local state that cold recovery cannot restore (PF-1875).
      if (
        workflowInput.hasProcessors ||
        processors.inputProcessors.length > 0 ||
        processors.outputProcessors.length > 0 ||
        (processors.hasNonDefaultErrorProcessors ?? processors.hasConfiguredErrorProcessors)
      ) {
        throw this.#processorStateUnrecoverableError(runId);
      }
      return processors;
    });
    const toolsPromise = Promise.all([
      defaultOptionsPromise,
      resolvedMemoryPromise,
      recoveredModelsPromise,
      recoverableProcessorsPromise,
    ]).then(([resolvedDefaultOptions, resolvedMemory, recoveredModels, processors]) =>
      wrapped.getToolsForExecution({
        runId,
        threadId,
        resourceId,
        requestContext,
        memoryConfig: workflowInput.state?.memoryConfig,
        autoResumeSuspendedTools: workflowInput.options?.autoResumeSuspendedTools,
        // Call-time client tools are persisted (schema only) so the recovered
        // surface can match the exact prepared tool fingerprint below.
        clientTools: workflowInput.options?.clientTools as ToolsInput | undefined,
        agentId: this.id,
        agentName: this.name,
        resolvedDefaultOptions: resolvedDefaultOptions as AgentExecutionOptions<any>,
        resolvedMemory,
        resolvedModel: recoveredModels.model,
        resolvedInputProcessors: processors.configuredInputProcessors,
        processorMessages: messageList.get.all.db(),
      }),
    );
    const [tools, recoveredModels, memory, workspace, processors] = await Promise.all([
      toolsPromise,
      recoveredModelsPromise,
      memoryPromise,
      wrapped.getWorkspace({ requestContext }),
      recoverableProcessorsPromise,
    ]);
    executionFence.throwIfLost();
    const { model, modelList } = recoveredModels;
    if (!isSupportedLanguageModel(model)) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_UNSUPPORTED_MODEL',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" recover(${runId}) requires an AI SDK v5+ model.`,
        details: { agentName: this.name, runId },
      });
    }
    if (stableStringify(serializeToolsMetadata(tools)) !== stableStringify(workflowInput.toolsMetadata)) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_TOOL_BINDING_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" recover(${runId}) resolved a different tool surface.`,
        details: { agentName: this.name, runId },
      });
    }
    if (stableStringify(serializeModelConfig(model)) !== stableStringify(workflowInput.modelConfig)) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_MODEL_BINDING_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" recover(${runId}) resolved a different model.`,
        details: { agentName: this.name, runId },
      });
    }
    if (
      stableStringify(modelList ? serializeModelList(modelList) : undefined) !==
      stableStringify(workflowInput.modelList)
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_MODEL_BINDING_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" recover(${runId}) resolved a different model list.`,
        details: { agentName: this.name, runId },
      });
    }
    if (
      stableStringify({
        memory: createRuntimeDependencyFingerprint(memory),
        workspace: createRuntimeDependencyFingerprint(workspace),
      }) !== stableStringify(workflowInput.runtimeBindings ?? {})
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_RUNTIME_BINDING_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" recover(${runId}) resolved different runtime services.`,
        details: { agentName: this.name, runId },
      });
    }
    const saveQueueManager = memory
      ? new SaveQueueManager({
          logger: this.#mastra?.getLogger?.() as any,
          memory,
          onSaved: recordRunSavedMessages(runId, workflowInput.runtimeBindingId),
        })
      : undefined;

    // Re-wire background-task state so the recovered segment can wait for
    // pre-crash tasks (via `bg-task-check`), dispatch new background tool
    // calls (via `tool-call`), and inject the background-task system prompt
    // (via `llm-execution`). The manager is storage-backed, so in-flight
    // tasks spawned before the crash are still discoverable via
    // `bgManager.listTasks(...)`.
    const backgroundTasksConfig = this.getBackgroundTasksConfig?.();
    const backgroundTaskManager = this.#mastra?.backgroundTaskManager;

    // Resolve the live surface to detect processor additions or drift. Active
    // cold recovery fails closed above because the pre-crash request-local
    // processor state, buffered chunks, and per-call overrides were not persisted.
    const { inputProcessors, llmRequestInputProcessors, outputProcessors, errorProcessors } = processors;
    const processorStates = new Map<string, any>();

    // 4. Re-open an AGENT_RUN span for the recovered segment. Follow the same
    //    pattern as resume(): reuse the original traceId when possible so the
    //    recovered run stays linked to the original agent trace.
    const origAgentSpanData = workflowInput.agentSpanData as ExportedSpan<SpanType.AGENT_RUN> | undefined;
    const origModelSpanData = workflowInput.modelSpanData as ExportedSpan<SpanType.MODEL_GENERATION> | undefined;
    let recoverAgentSpan: Span<SpanType.AGENT_RUN> | undefined;
    let recoverModelSpan: AIModelGenerationSpan | undefined;
    if (this.#mastra?.observability) {
      // The crashed process never ended the original spans, and stores persist
      // only span-end events, so end them here — otherwise the recovered span
      // below is parented under a root that never lands (or stays RUNNING).
      // Skip when they were already ended: as `suspended` before a resume, or
      // by map-final-output before the crash.
      if (!originalSpansEnded) {
        try {
          const observability = this.#mastra.observability.getSelectedInstance({ requestContext });
          const output = { status: 'interrupted' as const, reason: 'run recovered after its process stopped' };
          if (origModelSpanData) observability?.rebuildSpan(origModelSpanData)?.end({ output });
          if (origAgentSpanData) observability?.rebuildSpan(origAgentSpanData)?.end({ output });
        } catch (error) {
          this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] Failed to end interrupted spans: ${error}`);
        }
      }
      try {
        const rawConfig =
          typeof (wrapped as any).toRawConfig === 'function' ? (wrapped as any).toRawConfig() : undefined;
        const resolvedVersionId = rawConfig?.resolvedVersionId as string | undefined;
        const agentTracingPolicy =
          typeof wrapped.getTracingPolicy === 'function' ? wrapped.getTracingPolicy() : undefined;
        const persistedHead = workflowInput.modelList?.find(entry => entry.enabled);
        recoverAgentSpan = getOrCreateSpan({
          type: SpanType.AGENT_RUN,
          name: `agent run: '${wrapped.id}' (recovered)`,
          entityType: EntityType.AGENT,
          entityId: wrapped.id,
          entityName: wrapped.name,
          attributes: modelSpanAttributes(
            modelList?.find(entry => entry.id === persistedHead?.id)?.model ?? persistedHead?.config ?? model,
          ),
          metadata: {
            runId,
            recovered: true,
            ...(origAgentSpanData?.id ? { recoveredFromSpanId: origAgentSpanData.id } : {}),
            ...(resolvedVersionId ? { entityVersionId: resolvedVersionId } : {}),
          },
          tracingPolicy: agentTracingPolicy,
          resumeFrom: getResumeTracingContext(origAgentSpanData),
          requestContext,
          mastra: this.#mastra,
        });
        recoverModelSpan = recoverAgentSpan?.createChildSpan({
          type: SpanType.MODEL_GENERATION,
          name: `llm: '${model?.modelId ?? ''}'`,
          attributes: { model: model?.modelId, provider: model?.provider, streaming: true },
          metadata: { runId, recovered: true },
          // A child span does not inherit the policy; without it a hidden model span stays visible and its
          // usage never rolls up to the AGENT_RUN (upstream #30932, as the native path passes it).
          tracingPolicy: agentTracingPolicy,
          requestContext,
        });
      } catch (error) {
        // Span bookkeeping must never block recovery.
        this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] Failed to open recover span: ${error}`);
      }
    }
    executionFence.throwIfLost();

    // 5. Assemble the RunRegistryEntry for the recovered segment. Every runtime
    //    dependency above was verified against the persisted fingerprints, so
    //    the recovered run is bound to the exact tools/model/services the
    //    original run used.
    // Call-time toolset tools died with the original process. Upstream marks
    // such entries as placeholders so the first step fails loudly; here the
    // exact tool-surface fingerprint check above already refuses to recover
    // them (DURABLE_AGENT_RECOVER_TOOL_BINDING_MISMATCH), so the entry is
    // always a fully bound runtime entry.
    const registryEntry = {
      // Restore the original run's flag from the persisted snapshot so a
      // warm resume after recovery keeps returning scoringData without the
      // caller re-passing the option.
      returnScorerData: workflowInput.options?.returnScorerData,
      mastra: this.#mastra,
      runtimeBindingId: workflowInput.runtimeBindingId ?? crypto.randomUUID(),
      agentId: this.id,
      threadId,
      resourceId,
      tools,
      model,
      modelList,
      workspace,
      memory,
      saveQueueManager,
      requestContext,
      versions: workflowInput.versions ? structuredClone(workflowInput.versions) : undefined,
      messageList,
      agentSpan: recoverAgentSpan,
      // Same override resume() installs: steps nest under, and terminal
      // end()/error() target, the recovered spans instead of the persisted
      // originals ended above.
      resumeAgentSpan: recoverAgentSpan,
      resumeModelSpan: recoverModelSpan,
      resumeAgentSpanData: recoverAgentSpan?.snapshot?.() ?? recoverAgentSpan?.exportSpan(),
      resumeModelSpanData: recoverModelSpan?.snapshot?.() ?? recoverModelSpan?.exportSpan(),
      // abortController/abortSignal are installed by
      // #installAbortWithTotalTimeout below, with the run-level budget
      // composed in.
      abortController,
      abortSignal: abortController.signal,
      // Restore the run-level execution budget from the persisted snapshot so
      // a recovered session is bounded like the original one (#21724).
      timeoutTotalMs: workflowInput.options?.modelSettings?.timeout?.totalMs,
      // Rebuild the live structured output config from the persisted JSON Schema
      // so the recovered stream still emits `object-result` chunks.
      // SAFETY: the schema was serialized from a typed StandardSchemaWithJSON — the
      // original OUTPUT type parameter is not recoverable at this boundary, and the
      // stream adapter re-narrows it at its own consumption boundary.
      structuredOutput: workflowInput.options?.structuredOutput?.schema
        ? ({
            ...workflowInput.options.structuredOutput,
            schema: toStandardSchema(workflowInput.options.structuredOutput.schema),
          } as StructuredOutputOptions)
        : undefined,
      backgroundTaskManager,
      backgroundTasksConfig,
      inputProcessors,
      llmRequestInputProcessors,
      outputProcessors,
      errorProcessors,
      processorStates,
      subscribePendingSignals: (listener: () => void) => this.__getSubscribePendingSignals()(runId, listener),
      // Stored signals are claimed from the thread's store, never drained from this process's memory.
      ...(workflowInput.signalsStored
        ? {}
        : {
            drainPendingSignals: (scope?: 'pending' | 'pre-run') => this.__getDrainPendingSignals()(runId, scope),
            enqueuePendingSignal: (signalInput: AgentSignalInput) =>
              this.__getEnqueuePendingSignal()({ runId, resourceId, threadId }, signalInput),
          }),
      cleanup: () => {},
    };
    this.#installAbortWithTotalTimeout(
      registryEntry as unknown as RunRegistryEntry,
      abortController,
      executionFence,
      onTerminalDeadline,
    );

    return {
      requestContext,
      threadId,
      resourceId,
      messageList,
      recoverAgentSpan,
      recoverModelSpan,
      registryEntry,
    };
  }

  // ===========================================================================
  // Delegate to wrapped agent
  // ===========================================================================

  override get durable(): AgentDurableOption | undefined {
    return false;
  }

  async #storedSignalRegistration(
    runId: string,
    input: DurableAgenticWorkflowInput | undefined,
    requestContext?: RequestContext,
  ) {
    if (!input?.signalsStored) return {};
    const resolve = () => durableRunSignalsStore({ mastra: this.#mastra, runId, input, requestContext });
    return { signalsStore: await resolve(), resolveSignalsStore: resolve };
  }

  /** @internal */
  protected override closeParkedStoredSignals(
    runId: string,
    runtimeBindingId?: string,
    options?: CloseParkedSignalsOptions,
  ): Promise<boolean> | undefined {
    if (!this.__usesSharedRunLog()) return undefined;
    return closeParkedStoredSignalRun(this.#mastra, runId, runtimeBindingId, options);
  }

  /** @internal */
  override __usesSharedRunLog(): boolean {
    return !!this.#mastra && this.resolveWorkflowEngine() === 'evented';
  }

  override __getStreamBus(): AgentStreamBus {
    const bus = this.#wrappedAgent.__getStreamBus(true)!;
    if (!Object.values(this.#streamConfig).some(value => value !== undefined)) return bus;
    return (this.#wrapperStreamBus ??= bus.withConfig(this.#streamConfig));
  }

  /**
   * Owner of a run this process still tracks (until its auto-cleanup clears
   * the replay history), or undefined.
   * @internal
   */
  override __getRunOwner(runId: string): { resourceId?: string; threadId?: string } | undefined {
    if (!this.executionRunRegistry.has(runId)) return undefined;
    return { ...this.executionRunRegistry.getMemoryInfo(runId) };
  }

  override async __getRunRecord(runId: string): Promise<AgentRunRecord | undefined> {
    const bus = this.__getStreamBus();
    return readAgentRunRecord(
      bus.getRunRecordCache(this.__usesSharedRunLog()),
      this.id,
      runId,
      durableReplayOwnerKey(this.id, runId),
    );
  }

  /**
   * Owner of a run whose replay history is still retained: the local owner,
   * else the shared record, including legacy records without stream status.
   * Undefined once the run's topic is cleared. Only used for replay access.
   * Rejects when the shared cache cannot be read.
   * @internal
   */
  override async __getReplayOwner(runId: string): Promise<{ resourceId?: string; threadId?: string } | undefined> {
    const local = this.__getRunOwner(runId);
    if (local) return local;
    const shared = await readDurableReplayOwner(
      this.__getStreamBus().getRunRecordCache(this.__usesSharedRunLog()),
      this.id,
      runId,
    );
    if (!shared) return undefined;
    return { resourceId: shared.resourceId, threadId: shared.threadId };
  }

  /**
   * Share the owner of a run this process registered, so other replicas can
   * authorize replay of its history. Lives until {@link #clearPubsubTopic}. A
   * failed write only leaves other replicas refusing to replay the run.
   */
  async #attachStreamPublisher(runId: string, owner: { resourceId?: string; threadId?: string }): Promise<void> {
    const claim = getRunRegistryEntry(runId, this.#mastra)?.executionFence?.claim;
    const publisher = getExecutionStreamOwner({
      runId,
      agentId: this.id,
      mastra: this.#mastra,
      agent: this,
      claim: claim && { ...claim, ...owner },
    });
    await publisher?.ready.catch(error => {
      this.logger.warn(`[DurableAgent:${this.id}] run ${runId}: failed to attach its stream publisher`, { error });
    });
  }

  #unverifiedReaderFences = new WeakSet<ExecutionFence>();

  #scheduleReaderCleanup(executionFence: ExecutionFence, cleanup: () => void) {
    if (this.#unverifiedReaderFences.has(executionFence)) return;
    return this.__getStreamBus().scheduleCleanup(() => {
      if (!this.#unverifiedReaderFences.has(executionFence)) cleanup();
    });
  }

  #owningReaderTerminal(runId: string, executionFence: ExecutionFence) {
    const publisher = getExecutionStreamOwner({
      runId,
      agentId: this.id,
      mastra: this.#mastra,
      agent: this,
      claim: executionFence.claim,
    });
    return async (status: 'suspended' | 'finished', generation: number | undefined) => {
      if (generation !== executionFence.generation || !executionFence.ownsRunTopics()) return;
      const currentFence = getRunRegistryEntry(runId, this.#mastra)?.executionFence;
      // A continuation can finish an earlier reader after resume replaced its execution.
      if (currentFence && currentFence !== executionFence) return;
      // The workers settle a run this process detached from. Its terminal event can arrive after the
      // detach, and the reader still delivers it.
      if (executionFence.detached) return;
      try {
        await publisher?.settle(status);
      } catch (error) {
        const unverified = error instanceof DurableExecutionFenceError && error.id === EXECUTION_UNVERIFIED_ERROR_ID;
        // The local reader still finishes, but cannot mutate shared lifecycle state.
        if (unverified) this.#unverifiedReaderFences.add(executionFence);
        // The detach can also land while the write waits in the publisher's queue.
        if (executionFence.detached) return;
        if (!unverified) throw error;
        this.logger.warn(`[DurableAgent:${this.id}] run ${runId}: terminal ownership could not be verified`, { error });
      }
    };
  }

  // ===========================================================================
  // Delegate to wrapped agent
  // ===========================================================================

  protected override get agentForExecution(): Agent<TAgentId, TTools, TOutput> {
    return this.#wrappedAgent;
  }

  /**
   * Get the wrapped agent instance.
   */
  get agent(): Agent<TAgentId, TTools, TOutput> {
    return this.#wrappedAgent;
  }

  /**
   * File-based schedules live on the wrapped agent: `assembleAgentFromFsEntry`
   * attaches them to the inner `Agent` before it is wrapped for durable
   * execution, and `#declaredSchedules` is private to each instance. Without
   * this delegate the wrapper would report none of its own and Mastra would
   * never sync a durable agent's `schedules/` directory.
   */
  public override getDeclaredSchedules(): DeclaredAgentSchedule[] {
    return this.#wrappedAgent.getDeclaredSchedules();
  }

  /**
   * Mirrors {@link getDeclaredSchedules} so attaching schedules to an
   * already-wrapped agent lands on the instance the getter reads from.
   */
  public override __setDeclaredSchedules(schedules: DeclaredAgentSchedule[]): void {
    this.#wrappedAgent.__setDeclaredSchedules(schedules);
  }

  /**
   * Get the run registry (for testing and advanced usage)
   */
  get runRegistry(): ExtendedRunRegistry {
    return this.executionRunRegistry;
  }

  /**
   * Get the max steps configured for this agent
   */
  get maxSteps(): number | undefined {
    return this.#maxSteps;
  }

  /**
   * Get the cleanup timeout in milliseconds.
   * Returns 0 if auto-cleanup is disabled.
   */
  get cleanupTimeoutMs(): number {
    return this.__getStreamBus().cleanupTimeoutMs;
  }

  // ===========================================================================
  // Delegate Agent methods to wrapped agent
  //
  // DurableAgent's super() only passes id, name, instructions, and model.
  // All other private fields (#tools, #memory, #workspace, #processors, etc.)
  // are empty on the DurableAgent instance. Every public/protected method that
  // reads those fields must be overridden to delegate to the wrapped agent.
  // ===========================================================================

  // --- Model & LLM ---
  override getModel(options?: any) {
    return this.#wrappedAgent.getModel(options);
  }

  override __openPreparationScope(requestContext: any) {
    return this.#wrappedAgent.__openPreparationScope(requestContext);
  }

  override __pausePreparationScope(requestContext: any) {
    return this.#wrappedAgent.__pausePreparationScope(requestContext);
  }

  override __resolveExecutionModels(...args: Parameters<Agent<TAgentId, TTools, TOutput>['__resolveExecutionModels']>) {
    return this.#wrappedAgent.__resolveExecutionModels(...args);
  }

  override __resolveExecutionProcessors(
    ...args: Parameters<Agent<TAgentId, TTools, TOutput>['__resolveExecutionProcessors']>
  ) {
    return this.#wrappedAgent.__resolveExecutionProcessors(...args);
  }

  override __hasFixedMemory(): boolean {
    return this.#wrappedAgent.__hasFixedMemory();
  }

  override getKnowledge() {
    return this.#wrappedAgent.getKnowledge();
  }

  override __setKnowledge(knowledge: Parameters<Agent<TAgentId, TTools, TOutput>['__setKnowledge']>[0]) {
    this.#wrappedAgent.__setKnowledge(knowledge);
  }

  override __setLogger(logger: IMastraLogger) {
    super.__setLogger(logger);
    this.#wrappedAgent.__setLogger(logger);
  }

  override __getModelAndModelList(options?: Parameters<Agent<TAgentId, TTools, TOutput>['__getModelAndModelList']>[0]) {
    return this.#wrappedAgent.__getModelAndModelList(options);
  }

  override reorderModels(modelIds: string[]) {
    return this.#wrappedAgent.reorderModels(modelIds);
  }

  override updateModelInModelList(update: Parameters<Agent<TAgentId, TTools, TOutput>['updateModelInModelList']>[0]) {
    return this.#wrappedAgent.updateModelInModelList(update);
  }

  override __resetToOriginalModel() {
    this.#wrappedAgent.__resetToOriginalModel();
  }

  override __getMaxRetriesConfigured() {
    return this.#wrappedAgent.__getMaxRetriesConfigured();
  }

  override __getMaxProcessorRetries() {
    return this.#wrappedAgent.__getMaxProcessorRetries();
  }

  override getLLM(options?: any) {
    return this.#wrappedAgent.getLLM(options);
  }

  override async getModelList(requestContext?: any) {
    return this.#wrappedAgent.getModelList(requestContext);
  }

  // --- Instructions, description, metadata ---
  override getInstructions(options?: any) {
    return this.#wrappedAgent.getInstructions(options);
  }

  override getDescription() {
    return this.#wrappedAgent.getDescription();
  }

  override getMetadata(options?: any) {
    return this.#wrappedAgent.getMetadata(options);
  }

  override getTracingPolicy() {
    return this.#wrappedAgent.getTracingPolicy();
  }

  // --- Tools ---
  override listTools(options?: any) {
    return this.#wrappedAgent.listTools(options);
  }

  override getConfiguredToolHooks() {
    return this.#wrappedAgent.getConfiguredToolHooks();
  }

  // --- Default options ---
  override getDefaultOptions(options?: any) {
    return this.#wrappedAgent.getDefaultOptions(options);
  }

  async #resolveExecutionOptions(
    options?: DurableAgentStreamOptions<TOutput>,
    snapshot?: AgentScopesSnapshot,
    { applyScopes = true }: { applyScopes?: boolean } = {},
  ): Promise<DurableAgentStreamOptions<TOutput>> {
    if ((options as any)?.[RESOLVED_EXECUTION_OPTIONS]) {
      return options!;
    }

    // The until-idle wrapper resolves dynamic defaults once per public call
    // and carries them into inner segments; never re-resolve behind it.
    const carriedDefaultOptions = options?._resolvedDefaultOptions;
    const defaultOptions =
      carriedDefaultOptions ?? (await this.getDefaultOptions({ requestContext: options?.requestContext }));
    if (options?._resolvedDefaultOptions !== undefined) {
      const { _resolvedDefaultOptions: _carried, ...publicOptions } = options;
      options = publicOptions as DurableAgentStreamOptions<TOutput>;
    }
    const resolvedOptions = deepMerge(
      (defaultOptions ?? {}) as Record<string, unknown>,
      (options ?? {}) as Record<string, unknown>,
    ) as DurableAgentStreamOptions<TOutput>;
    // Actor is a per-call trust signal, so an explicit value replaces the
    // default actor as a whole rather than inheriting any of its fields.
    if (options?.actor !== undefined) {
      resolvedOptions.actor = options.actor;
    }
    // resume() resolves its scopes itself once the suspended run (and its
    // persisted scope set) is known, so it defers scope application here.
    const scopedOptions = applyScopes
      ? await this.#applyScopes(resolvedOptions, {
          callScopes: options?.scopes,
          defaultScopes: defaultOptions?.scopes,
          snapshot,
        })
      : resolvedOptions;
    // Preserve the marker when the until-idle wrapper spreads these options.
    Object.defineProperty(scopedOptions, RESOLVED_EXECUTION_OPTIONS, { value: true, enumerable: true });
    if (defaultOptions)
      this.#resolvedDefaultsByOptions.set(scopedOptions, defaultOptions as AgentExecutionOptions<TOutput>);
    return scopedOptions;
  }

  /**
   * Applies agent scopes to durable execution options. Durable runs resolve their thread and
   * resource from `memory` only, so options are returned unchanged unless the run has scopes.
   */
  async #applyScopes<T extends DurableAgentStreamOptions<TOutput>>(
    options: T,
    {
      callScopes,
      defaultScopes,
      snapshot,
    }: { callScopes?: string[]; defaultScopes?: string[]; snapshot?: AgentScopesSnapshot },
  ): Promise<T> {
    const requestContext = options.requestContext ?? new RequestContext();
    // A resumed run keeps its suspended scopes, so the Agent's configuration is not consulted.
    const agentScopes = snapshot?.scopes
      ? []
      : [...((await this.getScopes({ requestContext })) ?? []), ...(defaultScopes ?? [])];
    if (!agentScopes.length && !callScopes?.length && !requestContext.has(MASTRA_SCOPES_KEY) && !snapshot?.scopes) {
      return options;
    }
    const resolved = resolveAgentScopes({
      requestContext,
      agentScopes,
      callScopes,
      memory: options.memory,
      snapshot,
      mastra: this.#mastra,
    });
    return applyResolvedAgentScopes(options, resolved, requestContext);
  }

  override getDefaultGenerateOptionsLegacy(options?: any) {
    return this.#wrappedAgent.getDefaultGenerateOptionsLegacy(options);
  }

  override getDefaultStreamOptionsLegacy(options?: any) {
    return this.#wrappedAgent.getDefaultStreamOptionsLegacy(options);
  }

  override getDefaultNetworkOptions(options?: any) {
    return this.#wrappedAgent.getDefaultNetworkOptions(options);
  }

  // --- Memory ---
  override getMemory(options?: any) {
    return this.#wrappedAgent.getMemory(options);
  }

  override getScopes(options?: any) {
    return this.#wrappedAgent.getScopes(options);
  }

  override hasOwnMemory(): boolean {
    return this.#wrappedAgent.hasOwnMemory();
  }

  // --- Workspace ---
  override getWorkspace(options?: any) {
    return this.#wrappedAgent.getWorkspace(options);
  }

  override hasOwnWorkspace(): boolean {
    return this.#wrappedAgent.hasOwnWorkspace?.() ?? false;
  }

  // --- Voice ---
  override getVoice(options?: any) {
    return this.#wrappedAgent.getVoice(options);
  }

  override get voice() {
    return this.#wrappedAgent.voice;
  }

  // --- Request context ---
  override get requestContextSchema() {
    return this.#wrappedAgent.requestContextSchema;
  }

  // --- Processors ---
  override async getConfiguredProcessorWorkflows() {
    return this.#wrappedAgent.getConfiguredProcessorWorkflows();
  }

  override async listInputProcessors(requestContext?: any) {
    return this.#wrappedAgent.listInputProcessors(requestContext);
  }

  override async listOutputProcessors(requestContext?: any) {
    return this.#wrappedAgent.listOutputProcessors(requestContext);
  }

  override async listErrorProcessors(requestContext?: any) {
    return this.#wrappedAgent.listErrorProcessors(requestContext);
  }

  override async resolveProcessorById<TId extends string = string>(processorId: TId, requestContext?: any) {
    return this.#wrappedAgent.resolveProcessorById(processorId, requestContext);
  }

  override async listConfiguredInputProcessors(requestContext?: any) {
    return this.#wrappedAgent.listConfiguredInputProcessors(requestContext);
  }

  override async listConfiguredOutputProcessors(requestContext?: any) {
    return this.#wrappedAgent.listConfiguredOutputProcessors(requestContext);
  }

  override async getConfiguredProcessorIds(requestContext?: any) {
    return this.#wrappedAgent.getConfiguredProcessorIds(requestContext);
  }

  override async getConfiguredErrorProcessorIds(requestContext?: any) {
    return this.#wrappedAgent.getConfiguredErrorProcessorIds(requestContext);
  }

  override async __resolveRunErrorProcessors(requestContext: any, overrides?: any, resolvedMemory?: any) {
    return this.#wrappedAgent.__resolveRunErrorProcessors(requestContext, overrides, resolvedMemory);
  }

  override async __listLLMRequestProcessors(requestContext?: any, errorProcessorOverrides?: any) {
    return this.#wrappedAgent.__listLLMRequestProcessors(requestContext, errorProcessorOverrides);
  }

  // --- Sub-agents ---
  override listAgents(options?: any) {
    return this.#wrappedAgent.listAgents(options);
  }

  override __getStaticAgents() {
    return this.#wrappedAgent.__getStaticAgents();
  }

  override __hasSubAgentsConfigured() {
    return this.#wrappedAgent.__hasSubAgentsConfigured();
  }

  // --- Workflows ---
  override async listWorkflows(options?: any) {
    return this.#wrappedAgent.listWorkflows(options);
  }

  // --- Skills ---
  override async getSkill(skillName: string, options?: any) {
    return this.#wrappedAgent.getSkill(skillName, options);
  }

  override async listSkills(options?: any) {
    return this.#wrappedAgent.listSkills(options);
  }

  // --- Scorers ---
  override async listScorers(options?: any) {
    return this.#wrappedAgent.listScorers(options);
  }

  // --- Background tasks ---
  override getBackgroundTasksConfig() {
    return this.#wrappedAgent.getBackgroundTasksConfig();
  }

  override disableBackgroundTasks() {
    this.#wrappedAgent.disableBackgroundTasks();
  }

  override enableBackgroundTasks() {
    this.#wrappedAgent.enableBackgroundTasks();
  }

  // --- Tool payload transform & goal ---
  override getToolPayloadTransform() {
    return this.#wrappedAgent.getToolPayloadTransform();
  }

  override __getGoalConfig() {
    return this.#wrappedAgent.__getGoalConfig();
  }

  // --- Browser ---
  override get browser() {
    return this.#wrappedAgent.browser;
  }

  override setBrowser(browser: any) {
    this.#wrappedAgent.setBrowser(browser);
  }

  override hasOwnBrowser() {
    return this.#wrappedAgent.hasOwnBrowser();
  }

  // --- Channels ---
  override getChannels() {
    return this.#wrappedAgent.getChannels();
  }

  override setChannels(agentChannels: any) {
    this.#wrappedAgent.setChannels(agentChannels);
    agentChannels.__setDispatchAgent(this);
  }

  // --- PubSub (base Agent fields — DurableAgent has its own pubsub) ---
  override getPubSub() {
    // Upstream #30215: thread coordination (leases, thread runs, Stop) follows the wrapped agent's bus.
    // AgentController registration supplies a shared inherited transport. Fork PF-558: standalone
    // DurableAgents with no bus of their own still need the thread runtime and inherited Agent APIs to
    // use the durable stream's actual transport instead of the process-global fallback.
    return this.#wrappedAgent.getPubSub() ?? super.getPubSub() ?? this.pubsub;
  }

  override hasOwnPubSub() {
    return this.#wrappedAgent.hasOwnPubSub();
  }

  // --- Setters called by AgentController — forward to BOTH wrapper and wrapped ---
  // We propagate to both so that:
  //  - The wrapped agent sees the value for its own internal use.
  //  - The DurableAgent's inherited getPubSub()/getMemory()/getWorkspace()
  //    also work (they read #inheritedPubSub / #memory / #workspace set by super).
  override __setMemory(memory: any) {
    super.__setMemory(memory);
    this.#wrappedAgent.__setMemory(memory);
  }

  override __setPubSub(pubsub: any) {
    super.__setPubSub(pubsub);
    this.#wrappedAgent.__setPubSub(pubsub);
  }

  override __setWorkspace(workspace: any) {
    super.__setWorkspace(workspace);
    this.#wrappedAgent.__setWorkspace(workspace);
  }

  // ===========================================================================
  // Editor / fork delegation
  //
  // The base Agent serves tools/instructions/model from its own private fields,
  // but a DurableAgent serves all of them from the wrapped agent (see the
  // delegating getters above). The editor applies stored overrides per request
  // by calling `__fork()` and then mutating the fork via `__updateInstructions`
  // / `__updateModel` / `__setTools`, and inspecting it via `__getEditorConfig`
  // / `__getOverridableFields`. If those operated on the DurableAgent's own
  // (unused) base fields the served agent would silently lose its tools and
  // ignore overrides, so forward them to the wrapped agent — it stays the single
  // source of truth.
  // ===========================================================================

  override __getEditorConfig() {
    return this.#wrappedAgent.__getEditorConfig();
  }

  override __getOverridableFields() {
    return this.#wrappedAgent.__getOverridableFields();
  }

  override __updateInstructions(instructions: Parameters<Agent<TAgentId, TTools, TOutput>['__updateInstructions']>[0]) {
    this.#wrappedAgent.__updateInstructions(instructions);
  }

  override __updateModel(config: Parameters<Agent<TAgentId, TTools, TOutput>['__updateModel']>[0]) {
    this.#wrappedAgent.__updateModel(config);
  }

  override __setTools(tools: Parameters<Agent<TAgentId, TTools, TOutput>['__setTools']>[0]) {
    this.#wrappedAgent.__setTools(tools);
  }

  /**
   * Raw stored config lives on the wrapped agent for the same reason as the
   * mutators above: durable preparation and tracing read
   * `resolvedVersionId` from the wrapped agent's rawConfig, and the editor
   * stamps it on the outer fork via `__setRawConfig` after
   * `applyStoredOverrides`. Without this delegation the stamp lands on the
   * (unread) DurableAgent-level field and version metadata silently
   * disappears from spans and suspend snapshots.
   */
  override toRawConfig(): Record<string, unknown> | undefined {
    return this.#wrappedAgent.toRawConfig();
  }

  override __setRawConfig(rawConfig: Record<string, unknown>): void {
    this.#wrappedAgent.__setRawConfig(rawConfig);
  }

  /**
   * Create a per-request clone for applying stored editor overrides.
   *
   * The base `Agent.__fork()` builds a bare `new Agent(...)`, which for a
   * DurableAgent would drop the wrapped agent and every delegating override
   * (tools, model, memory, voice, durable streaming) — the served fork ends up a
   * plain `Agent` with no tools. Instead, fork the wrapped agent (so overrides
   * applied to this fork don't mutate the singleton) and re-wrap it in the same
   * durable subclass, preserving pubsub/cache/run configuration.
   *
   * @internal
   */
  override __fork(): Agent<TAgentId, TTools, TOutput> {
    const sharedChannels = this.#wrappedAgent.getChannels();
    const innerFork = this.#wrappedAgent.__fork();

    const Ctor = this.constructor as new (
      config: DurableAgentConfig<TAgentId, TTools, TOutput>,
    ) => DurableAgent<TAgentId, TTools, TOutput>;

    const fork = new Ctor({
      agent: innerFork,
      id: this.id,
      name: this.name,
      ...this.#streamConfig,
      maxSteps: this.#maxSteps,
      durableRequestContextKeys: this.#durableRequestContextKeys,
      shouldPersistSnapshot: this.userShouldPersistSnapshot,
      storageVersion: this.#storageVersion,
    });

    // A transient version fork must not take over the singleton's channel ingress.
    if (sharedChannels && sharedChannels === innerFork.getChannels()) {
      sharedChannels.__setAgent(this.#wrappedAgent);
      sharedChannels.__setDispatchAgent(this);
    }

    // Preserve runtime state set after construction (mastra registration and the
    // wired inner pubsub, e.g. mastra.pubsub) without re-triggering registration
    // side effects — mirrors Agent.__fork().
    if (this.#mastra) {
      fork.__inheritMastraForFork(this.#mastra);
      fork.#mastra = this.#mastra;
    }
    fork.source = this.source;
    fork.activeStreamUntilIdle = this.activeStreamUntilIdle;
    // `_agentNetworkAppend` is a private base-class flag; copy it via an indexed
    // cast (the same idiom the base uses in `toRawConfig()`) so the fork mirrors
    // `Agent.__fork()` without widening the field's visibility.
    (fork as unknown as { _agentNetworkAppend: unknown })._agentNetworkAppend = (
      this as unknown as { _agentNetworkAppend: unknown }
    )._agentNetworkAppend;

    // DurableAgent intentionally diverges from Agent's `stream` signature, so the
    // re-wrapped fork is bridged to the base `Agent` return type here. The editor's
    // fork-then-mutate contract only relies on the base Agent surface.
    return fork as unknown as Agent<TAgentId, TTools, TOutput>;
  }

  // ===========================================================================
  // Protected methods for subclass overrides
  // ===========================================================================

  /**
   * Get the run registry for use by subclasses.
   * @internal
   */
  protected get runRegistryInternal(): ExtendedRunRegistry {
    return this.executionRunRegistry;
  }

  /**
   * Which workflow execution engine the durable agentic loop runs on.
   * Subclasses override this (EventedAgent → 'evented').
   * @internal
   */
  protected get workflowEngine(): 'default' | 'evented' {
    return 'default';
  }

  /**
   * Resolve the engine this agent's workflow instance actually runs on.
   *
   * An evented agent without a Mastra host cannot execute evented runs — the
   * evented engine's `createRun` requires the host's registries, storage, and
   * event workers. Before the evented engine was re-enabled, a hostless
   * EventedAgent silently streamed on the default in-process engine; that is
   * released behavior, so we preserve it here as a fallback (with a warning)
   * instead of throwing.
   *
   * The same applies to a host whose storage cannot apply concurrent workflow
   * updates atomically. The evented engine advances a run from concurrent
   * workers, so `createRun()` refuses to start on such a store. Letting that
   * throw would turn a working durable agent into a hard failure on upgrade
   * for stores like Redis, so durable agents degrade to the in-process engine
   * the same way a hostless one does. A workflow that opts into the evented
   * engine directly (by declaring a `schedule`) still gets the error, because
   * there is no other engine it could have meant.
   *
   * The result is memoized: `getWorkflow()` caches the created workflow, so
   * an agent that first streamed hostless keeps its default-engine workflow
   * even if it is registered on a Mastra instance afterwards — identical to
   * the previously shipped behavior. The cache is deliberately not
   * invalidated.
   *
   * @internal
   */
  protected resolveWorkflowEngine(): 'default' | 'evented' {
    return this.executionEngine.resolveWorkflowEngine(this.logger);
  }

  /**
   * Evented-engine runs execute via pubsub events consumed by in-process
   * workers — without them `run.start()`/`resume()`/`restart()` never
   * resolve (they wait on the `workflows-finish` topic). No-op on the
   * default engine; idempotent on Mastra's side.
   * @internal
   */
  protected async ensureEngineWorkersStarted(): Promise<void> {
    await this.executionEngine.ensureEngineWorkersStarted(this.logger);
  }

  private async persistInitialInput(runId: string, workflowInput: DurableAgenticWorkflowInput): Promise<void> {
    // A crash after the input is saved but before the workflow's first checkpoint would strand a
    // stored user message that no run answers, so make the run recoverable first (#30791).
    try {
      await persistDurableRunInput(runId, workflowInput, this.#mastra, async () => {
        await this.getWorkflow().__persistRestartableStart({
          runId,
          resourceId: workflowInput.state?.resourceId,
          input: workflowInput,
          requestContext: getRunRegistryEntry(runId, this.#mastra)?.requestContext,
          // A write that rejects may still have committed, so the row counts as ours from here.
          onWrite: () => this.#restartableStarts.add(runId),
        });
      });
    } catch (error) {
      await this.discardRestartableStart(runId, workflowInput.agentId);
      throw error;
    }
  }

  /** The workflow owns the run's restartable start row from here, so a later failure must not delete it. */
  protected releaseRestartableStart(runId: string): void {
    if (!this.#restartableStarts.delete(runId)) return;
    this.getWorkflow().__forgetRestartableStart(runId);
  }

  /**
   * Deletes the run's restartable start row if the workflow never wrote over it. A start that
   * failed before its first checkpoint was reported to the caller, so recovery must not redo it.
   */
  protected async discardRestartableStart(runId: string, agentId: string): Promise<void> {
    // Only the execution that wrote the row, and only while it still owns the run: a recoverer
    // that took over restarts from this same row until its first checkpoint.
    if (!this.#restartableStarts.delete(runId)) return;
    this.getWorkflow().__forgetRestartableStart(runId);
    try {
      await assertExecutionOwned({
        runId,
        agentId,
        mastra: this.#mastra,
        requestContext: getRunRegistryEntry(runId, this.#mastra)?.requestContext,
      });
      const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
      const persisted = await workflowsStore?.getWorkflowRunById({
        runId,
        workflowName: DurableStepIds.AGENTIC_LOOP,
      });
      const snapshot = persisted
        ? typeof persisted.snapshot === 'string'
          ? (JSON.parse(persisted.snapshot) as WorkflowRunState)
          : persisted.snapshot
        : undefined;
      const context = snapshot?.context as Record<string, unknown> | undefined;
      if (
        snapshot?.status === 'running' &&
        snapshot.activePaths?.length === 0 &&
        context &&
        Object.keys(context).length === 1 &&
        Object.hasOwn(context, 'input')
      ) {
        await this.deleteRunSnapshots(runId);
      }
    } catch (error) {
      this.logger.warn(`Failed to delete the start snapshot of failed run ${runId}`, { runId, error });
    }
  }

  /**
   * Execute the durable workflow.
   *
   * Subclasses override this method to customize how the workflow is executed:
   * - DurableAgent (this): Runs the workflow directly via createRun + start
   * - EventedAgent: Runs steps through event workers and awaits the native run.start() persisted-finish receipt
   * - InngestAgent: Uses inngest.send() to trigger Inngest function
   *
   * @param runId - The unique run ID
   * @param workflowInput - The serialized workflow input
   * @internal
   */
  protected async executeWorkflow(
    runId: string,
    workflowInput: DurableAgenticWorkflowInput,
  ): Promise<{ status?: string } | void> {
    const workflow = this.getWorkflow();
    const entry = getBoundRunRegistryEntry(runId, workflowInput.runtimeBindingId, this.#mastra);
    const pinnedEntry = pinGlobalRunRegistryEntry(runId, this.#mastra);
    if (pinnedEntry !== entry) this.#throwRunIdConflict(runId);
    const requestContext = entry?.requestContext;
    // Captured now: a later resume() replaces the registry's fence.
    const executionFence = entry?.executionFence;

    // Populate the run row's resourceId column so storage-level resource
    // filters (listSuspendedRuns / listActiveRuns) can narrow the query,
    // mirroring the non-durable agentic loop (loop/workflows/stream.ts).
    const messageListMemoryInfo = (
      workflowInput.messageListState as { memoryInfo?: { resourceId?: string } } | undefined
    )?.memoryInfo;
    const resourceId = workflowInput.state?.resourceId ?? messageListMemoryInfo?.resourceId;

    let result: { status?: string; error?: unknown } | undefined;
    try {
      const run = await workflow.createRun({
        runId,
        resourceId,
        pubsub: this.fenceRunPubSub(executionFence, entry?.abortController),
      });
      // Parent the workflow run under the AGENT_RUN span so the trace exports under it.
      result = await this.withSuspensionAfterPersist(runId, () =>
        run.start({
          inputData: workflowInput,
          requestContext,
          actor: workflowInput.options?.actor,
          ...(workflowInput.signalsStored ? { outputOptions: { includeState: true } } : {}),
          ...createObservabilityContext({ currentSpan: entry?.agentSpan }),
        }),
      );
    } finally {
      unpinGlobalRunRegistryEntry(runId, workflowInput.runtimeBindingId, pinnedEntry);
    }
    await this.settleExecution(runId, executionFence, {
      status: result?.status,
      error: this.terminalWorkflowError(result, 'Workflow execution failed'),
      ...(workflowInput.signalsStored ? { state: (result as { state?: unknown } | undefined)?.state } : {}),
    });
    return result;
  }

  /**
   * The error a terminal workflow result reports to stream consumers. Fork
   * (PF-1875): `tripwire` terminals surface an ERROR event exactly like
   * `failed` ones, on every engine, so a consumer never waits on a run whose
   * workflow ended without a FINISH.
   * @internal
   */
  protected terminalWorkflowError(
    result: { status?: string; error?: unknown } | undefined,
    fallbackMessage: string,
  ): Error | undefined {
    if (result?.status !== 'failed' && result?.status !== 'tripwire') return undefined;
    return this.workflowFailureError(result.error, fallbackMessage);
  }

  /**
   * Workflow `onFinish` lifecycle hook, fired once per segment by every
   * engine. Terminal writes (the failed/tripwire ERROR event and terminal
   * snapshot deletion) are owned by {@link DurableAgent.settleExecution}, which
   * performs them only while the segment still owns the run (#23734): a
   * superseded execution must never delete the new owner's snapshots or end
   * its stream. Subclasses hook segment bookkeeping (e.g. registry pins) here.
   * @internal
   */
  protected async onDurableWorkflowFinish(_result: WorkflowFinishCallbackResult): Promise<void> {}

  /**
   * Run a workflow leg with suspension chunks/events held back until the leg
   * returns, i.e. until the engine has saved the suspended snapshot. Without
   * this a crash between publishing the question and saving the snapshot
   * leaves a run that `resume()` rejects (#26435).
   */
  protected async withSuspensionAfterPersist<T>(runId: string, execute: () => Promise<T>): Promise<T> {
    const entry = this.suspendPersistedOnReturn ? getRunRegistryEntry(runId, this.#mastra) : undefined;
    if (!entry) return execute();
    const pending: Array<() => Promise<void>> = [];
    entry.pendingSuspensionEvents = pending;
    let result: T;
    try {
      result = await execute();
    } finally {
      if (entry.pendingSuspensionEvents === pending) delete entry.pendingSuspensionEvents;
    }
    // Only announce a suspension the engine actually persisted; if persisting failed,
    // the run isn't resumable and the queued events would advertise a dead question.
    if ((result as { status?: string } | undefined)?.status === 'suspended') {
      for (const publish of pending) {
        try {
          await publish();
        } catch (error) {
          this.logger.warn('Failed to publish deferred suspension event', { runId, error });
        }
      }
    }
    return result;
  }

  /**
   * Whether `executeWorkflow()` resolves only after a suspended snapshot has
   * been persisted, reporting `{ status: 'suspended' }`. When true,
   * `closeOnSuspend` streams close on that result instead of on the SUSPENDED
   * pubsub event (which the tool-call step publishes before persistence), so
   * an immediate cold resume finds the `suspended` snapshot.
   * @internal
   */
  protected get suspendPersistedOnReturn(): boolean {
    return true;
  }

  /**
   * Whether this process runs the run's steps, which keep the run's MessageList in sync.
   * Otherwise the run's readers take each step's response messages from the stream.
   * @internal
   */
  protected get executesStepsLocally(): boolean {
    return true;
  }

  /**
   * Create the durable workflow for this agent.
   *
   * Subclasses can override this method to use a different workflow implementation:
   * - DurableAgent (this): Uses createDurableAgenticWorkflow()
   * - InngestAgent: Uses createInngestDurableAgenticWorkflow()
   *
   * @internal
   */
  protected createWorkflow(): ReturnType<typeof createDurableAgenticWorkflow> {
    return createDurableAgenticWorkflow(
      {
        maxSteps: this.#maxSteps,
        onFinish: result => this.onDurableWorkflowFinish(result),
        // Resolved, not raw: a hostless evented agent falls back to the default
        // in-process engine (see resolveWorkflowEngine).
        engine: this.resolveWorkflowEngine(),
        shouldPersistSnapshot: this.resolveShouldPersistSnapshot(),
        autoStorageVersion: this.#storageVersion === 2,
        // Stored snapshots keep only the allowlisted request context; the live
        // context stays whole in the run registry and the running workflow.
        persistedRequestContextKeys: this.#durableRequestContextKeys,
      },
      this.logger,
    );
  }

  /**
   * Resolve the effective snapshot-persistence policy for this agent's
   * workflows: the user-supplied predicate when set, otherwise the
   * recovery-aware default. Subclasses that own their persistence policy
   * (EventedAgent) override this to pin their required policy.
   *
   * @internal
   */
  protected resolveShouldPersistSnapshot(): ShouldPersistSnapshotFn {
    return this.userShouldPersistSnapshot ?? this.#recoveryAwarePersistencePolicy;
  }

  /**
   * Default snapshot-persistence policy for plain durable agents.
   *
   * Always persists `pending | paused | suspended` — those records are the
   * resume artifacts human-in-the-loop flows depend on. Persists `running`
   * when crash recovery is enabled (`recovery.durableAgents: 'auto'`), or
   * at each step boundary once `mastra.shutdown()` has started (even with
   * recovery off), so a run still in flight when the process exits leaves a
   * checkpoint to recover from (issue #26600). Otherwise `running`
   * checkpoints are pure write amplification: they exist solely to feed
   * `listActiveRuns()` / `recover()` / `recoverActiveRuns()` (issue #23915).
   *
   * Reads the recovery config lazily (per persist call, via the Mastra
   * reference) so the policy stays correct regardless of whether the
   * workflow was built before or after Mastra registration.
   */
  readonly #recoveryAwarePersistencePolicy: ShouldPersistSnapshotFn = ({ workflowStatus }) => {
    return (
      workflowStatus === 'pending' ||
      workflowStatus === 'paused' ||
      workflowStatus === 'suspended' ||
      (workflowStatus === 'running' &&
        (this.#mastra?.recoveryConfig?.durableAgents === 'auto' || this.#mastra?.__shuttingDown === true))
    );
  };

  protected workflowFailureError(workflowError: unknown, fallbackMessage: string): Error {
    const serialized = (workflowError ?? {}) as {
      code?: unknown;
      id?: unknown;
      message?: unknown;
      details?: { name?: unknown; message?: unknown };
    };
    if (serialized.code === DURABLE_STOP_WHEN_ERROR_ID || serialized.id === DURABLE_STOP_WHEN_ERROR_ID) {
      const error = new Error(
        typeof serialized.details?.message === 'string'
          ? serialized.details.message
          : typeof serialized.message === 'string'
            ? serialized.message
            : fallbackMessage,
      );
      error.name = typeof serialized.details?.name === 'string' ? serialized.details.name : 'Error';
      return markErrorForStreamRejection(error);
    }
    return new Error(typeof serialized.message === 'string' ? serialized.message : fallbackMessage);
  }

  protected workflowExecutionError(workflowError: unknown, fallbackMessage: string): Error {
    const serialized = (workflowError ?? {}) as { code?: unknown; id?: unknown };
    if (serialized.code === DURABLE_STOP_WHEN_ERROR_ID || serialized.id === DURABLE_STOP_WHEN_ERROR_ID) {
      return this.workflowFailureError(workflowError, fallbackMessage);
    }
    return getErrorFromUnknown(workflowError, { fallbackMessage });
  }

  /**
   * Emit an error event to pubsub.
   *
   * @param runId - The run ID
   * @param error - The error to emit
   * @param generation - Claim generation of the execution reporting the error
   * @internal
   */
  /** Whether `emitError` ends the open model step span (overridden by EventedAgent behind a broker). */
  protected endsStepOnRunError(_pubsub: PubSub | undefined): boolean {
    return true;
  }

  protected async emitError(runId: string, error: Error, generation?: number): Promise<void> {
    // End the root spans on error so the trace exports (mirrors the non-durable map-results-step).
    const bus = this.#mastra?.pubsub ?? this.getPubSub();
    endRunSpansWithError(runId, error, {
      mastra: this.#mastra,
      endStep: this.endsStepOnRunError(bus),
    });
    await runOutsideRunFenceScope(() =>
      emitErrorEvent(this.pubsub, runId, error, generation, shouldRejectStream(error) ? 'reject' : undefined),
    );
  }

  /**
   * Resolve the agent's default options once, before the run is claimed, and reject
   * invalid merged timeout settings there (upstream #28030: no ownership record for a
   * call that can never run). Preparation reuses the returned defaults.
   */
  async #resolveDefaultsBeforeClaim(
    options: DurableAgentStreamOptions<TOutput> | undefined,
    carried?: AgentExecutionOptions<TOutput>,
  ): Promise<AgentExecutionOptions<TOutput> | undefined> {
    const defaults =
      carried ??
      ((await this.#wrappedAgent.getDefaultOptions({ requestContext: options?.requestContext })) as
        | AgentExecutionOptions<TOutput>
        | undefined);
    const merged = deepMerge(
      (defaults?.modelSettings ?? {}) as Record<string, unknown>,
      (options?.modelSettings ?? {}) as Record<string, unknown>,
    ) as { timeout?: Parameters<typeof validateModelTimeoutSettings>[0] };
    validateModelTimeoutSettings(merged.timeout);
    return defaults;
  }

  /**
   * Claim the run's execution fence (#23734): `acquire` for a new execution
   * segment, `takeover` when recovering an orphaned run. With a
   * `requestContext`, the claim also covers the run's memory store (see
   * {@link DurableAgent.#coverMemory}).
   */
  async #claimExecution(
    runId: string,
    mode: 'acquire' | 'recover' | 'takeover',
    requestContext?: RequestContext,
    untrackedRun?: UntrackedRunLiveness,
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<ExecutionFence> {
    const fence = await ExecutionFence.claim({
      leaseProvider: resolveLeaseProvider(this.pubsub),
      workflowsStore: await this.#mastra?.getStorage()?.getStore('workflows'),
      agentId: this.id,
      runId,
      mode,
      untrackedRun,
      logger: this.logger,
    });
    if (requestContext) await this.#coverMemory(fence, requestContext, false, resolvedMemory);
    return fence;
  }

  /**
   * Raise the memory store the run writes to to the fence's claim before the
   * run touches memory. Settles the fence if a newer claim already covers
   * memory. Memory that cannot be resolved stays unfenced: the run's own
   * memory writes fail the same way. Warns about a memory store that can't
   * fence when the run is being recovered, or when recovery is automatic.
   */
  async #coverMemory(
    fence: ExecutionFence,
    requestContext: RequestContext,
    recovering = false,
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<void> {
    if (fence.generation === undefined) return;
    let store: MemoryStorage | undefined;
    try {
      // Fork: reuse the run's already-resolved memory so a dynamic memory
      // resolver runs once per public call.
      const memory = resolvedMemory ? resolvedMemory.value : await this.getMemory({ requestContext });
      store = memory ? await memory.storage.getStore('memory') : undefined;
    } catch (error) {
      this.logger.warn(`[DurableAgent] run ${fence.runId}: memory is not fenced, failed to resolve its store`, {
        runId: fence.runId,
        error,
      });
    }
    await this.#coverResolvedMemoryStore(fence, store, recovering);
  }

  /**
   * Raise a specific already-resolved memory store to `fence`'s claim (no redundant store
   * resolution and no swallowed resolution errors).
   */
  async #coverResolvedMemoryStore(
    fence: ExecutionFence,
    store: MemoryStorage | undefined,
    recovering = false,
  ): Promise<void> {
    if (fence.generation === undefined) return;
    if (recovering || this.#mastra?.recoveryConfig?.durableAgents === 'auto') {
      await this.#warnIfUnfenced(store, 'memory');
    }
    try {
      await fence.coverMemory(store);
    } catch (error) {
      await fence.settle(async () => {});
      throw error;
    }
  }

  /**
   * Warn, once per store, that a store recovery relies on can't fence run
   * writes (#23734). Returns whether it can't. A store that can't tell yet
   * isn't warned about: claims on it fail until it can.
   */
  async #warnIfUnfenced(
    store: WorkflowsStorage | MemoryStorage | undefined,
    domain: 'workflows' | 'memory',
  ): Promise<boolean> {
    if (!store || (await supportsRunFencing(store).catch(() => true))) return false;
    if (unfencedStoresWarned.has(store)) return true;
    unfencedStoresWarned.add(store);
    const consequence =
      domain === 'workflows'
        ? `Recovery can only tell that a run is still live through the pubsub lease, which works only when every instance shares the pubsub, and writes from an execution that lost its run are not rejected. A run recovered while it is still live can end with the stale execution's output.`
        : `When recovery takes a run over, the memory writes (messages, threads, working memory) of the execution that lost it are not rejected.`;
    this.guardrailLogger?.warn(
      `DurableAgent '${this.id}': the ${domain} store (${store.constructor.name}) can't fence run writes. ${consequence} ` +
        `Use a storage adapter that supports run fencing.`,
    );
    return true;
  }

  /**
   * The pubsub a run's workflow publishes on, bound to its execution.
   *
   * Once the execution loses the run, `abortController` is aborted so the LLM
   * stream and tool calls stop, and the execution's publishes are dropped:
   * the run's topics are shared with the new owner's consumers, which must not
   * see this execution's chunks or the `finish` its abort produces.
   *
   * The evented engine publishes on `mastra.pubsub` instead of this pubsub.
   * Its shared workflow controller must not be aborted on ownership loss:
   * that would publish a cancellation to the recovering execution. Durable
   * step guards instead cancel invocation-local work and suppress its stream
   * publications, leaving engine failure and settlement events untouched.
   *
   * @internal
   */
  protected fenceRunPubSub(
    executionFence: ExecutionFence | undefined,
    abortController: AbortController | undefined,
    pubsub: PubSub = this.pubsub,
  ): PubSub {
    if (executionFence) {
      pubsub = withExecutionStreamProducer(pubsub, {
        runId: executionFence.runId,
        agentId: this.id,
        mastra: this.#mastra,
        claim: executionFence.claim,
      });
    }
    if (!executionFence || this.resolveWorkflowEngine() !== 'default') return pubsub;
    executionFence.onLost(error => {
      if (abortController && !abortController.signal.aborted) abortController.abort(error);
    });
    return fencePubSub(pubsub, executionFence);
  }

  /**
   * End an execution segment: publish the error of a failed segment and delete
   * the snapshots of a run that reached a non-suspended terminal status.
   *
   * With an execution fence these writes happen only while the segment still
   * owns the run, and the fence is released afterwards. A superseded segment
   * writes nothing — the run belongs to the execution that took it over. A
   * segment that lost its lease without being replaced still reports its error
   * but keeps the snapshots so the run stays recoverable.
   *
   * Never rejects: a pubsub that is already closing (for example during
   * shutdown) must not turn a run's own failure into an unhandledRejection.
   *
   * @internal
   */
  protected async settleExecution(
    runId: string,
    fence: ExecutionFence | undefined,
    outcome: { status?: string; error?: Error; state?: unknown },
  ): Promise<void> {
    const { status, error } = outcome;
    if (fence && this.#timedOutExecutions.has(fence)) return;
    const totalTimeout = isMastraTimeoutError(error) && error.timeoutType === 'total';
    if (fence && totalTimeout) this.#timedOutExecutions.add(fence);
    const reportError = async (reported: Error) => {
      try {
        await this.emitError(runId, reported, fence?.generation);
      } catch (publishError) {
        this.logger.warn(`Failed to publish error event for run ${runId}`, { runId, error: publishError });
      }
    };
    // Reaching any non-suspended terminal status means the run is done and its
    // persisted snapshot rows will never be resumed. Suspended runs keep their
    // snapshots (and owner records) so `resume()` / `recoverActiveRuns()` can
    // find them.
    // Fork (PF-1875): non-terminal statuses (`running`, `waiting`, `pending`,
    // `paused`) never delete, and terminal cleanup removes both the outer and
    // nested snapshot rows best-effort (deleteTerminalRunSnapshots never throws).
    // Upstream #27941: a run settled at its total deadline is terminal whatever
    // status its hung execution last reported.
    const finished =
      totalTimeout ||
      (status !== undefined && !['running', 'suspended', 'waiting', 'pending', 'paused'].includes(status));
    const deadlineRun = totalTimeout && fence ? this.#deadlineSaveInputs.get(fence) : undefined;
    let wrote = false;
    let deadlineSave: Promise<unknown> | undefined;
    const writeTerminalState = async () => {
      wrote = true;
      if (totalTimeout && fence) fence.deadlineError = error;
      if (deadlineRun && !deadlineRun.entry.tripwire) {
        // Upstream #31013: the run never reaches its finish step, so the output processors get their pass here,
        // over the steps that completed in time (or just the accepted request). Saves made under the claim the
        // deadline replaced are rejected; this one writes under the replacement. Saves upsert by ID. Like the
        // finish step, memory is saved before the caller sees the run end.
        this.#deadlineSaveInputs.delete(fence!);
        const { input: runInput, entry: runInputEntry } = deadlineRun;
        // A step the deadline interrupted can hold signals absent from its last saved state.
        // Leave the close to the deadline so that a failed or skipped save returns those rows to pending.
        if (runInput.signalsStored) runInputEntry.deadlineClosesStoredSignals = true;
        const saving = (async () => {
          // A tool the deadline aborted still gets its grace window to return; wait (bounded) so its step can be saved.
          await settledOrElapsed(
            new Promise<void>(resolve => whenRunStepsSettle(runInputEntry, resolve)),
            TOOL_ABORT_GRACE_MS + TOOL_SETTLE_MARGIN_MS,
          );
          const deadlineSpan = runInputEntry.resumeAgentSpan ?? runInputEntry.agentSpan;
          const saved = deadlineMessageListState(runInputEntry, runInput.messageListState);
          return runDurableDeadlineOutputPass({
            runId,
            initData: runInput,
            ...saved,
            entry: runInputEntry,
            executionId: fence!.executionId,
            mastra: this.#mastra,
            tracingContext: deadlineSpan ? { currentSpan: deadlineSpan } : undefined,
            logger: this.logger,
          });
        })().catch(saveError => {
          this.logger.warn(`Failed to save run ${runId} at its total deadline`, { runId, error: saveError });
          return [];
        });
        deadlineSave = runInput.signalsStored
          ? saving.then(consumedIds =>
              closeStoredSignalRun({
                mastra: this.#mastra,
                runId,
                input: runInput,
                deadline: true,
                state: { [CONSUMED_SIGNAL_IDS_KEY]: consumedIds },
              }),
            )
          : saving;
        // Saved before the caller sees the run end, unless the store hangs: the deadline must still surface.
        await settledOrElapsed(deadlineSave, DEADLINE_SAVE_WAIT_MS);
      } else if (deadlineRun?.input.signalsStored) {
        this.#deadlineSaveInputs.delete(fence!);
        deadlineRun.entry.deadlineClosesStoredSignals = true;
        deadlineSave = closeStoredSignalRun({
          mastra: this.#mastra,
          runId,
          input: deadlineRun.input,
          deadline: true,
          state: { [CONSUMED_SIGNAL_IDS_KEY]: [] },
        });
        if (deadlineSave) await settledOrElapsed(deadlineSave, DEADLINE_SAVE_WAIT_MS);
      }
      const endedInput = fence && outcome.state !== undefined ? this.#deadlineSaveInputs.get(fence)?.input : undefined;
      if (finished && !totalTimeout && status !== 'success' && endedInput?.signalsStored) {
        const closing = closeStoredSignalRun({ mastra: this.#mastra, runId, input: endedInput, state: outcome.state });
        if (closing) await closing;
      }
      // The observable deadline must not wait for snapshot I/O.
      if (error) await reportError(error);
      if (!finished) return;
      try {
        await releaseRemoteAbortListener(runId, this.#mastra);
      } catch (releaseError) {
        // Best-effort, like the snapshot cleanup below: a failed unsubscribe must neither fail a finished run
        // nor leave its snapshots behind.
        this.logger.warn(`Failed to release the abort listener for run ${runId}`, { runId, error: releaseError });
      }
      try {
        if (deadlineRun?.input.runtimeBindingId && this.__usesSharedRunLog()) {
          await this.executionEngine.deleteTimedOutIteration(runId, deadlineRun.input.runtimeBindingId);
        }
        await this.deleteRunSnapshots(runId);
      } catch (deleteError) {
        // Fork (PF-1875): terminal cleanup is best-effort. Storage adapters
        // fail closed inside deleteTerminalRunSnapshots(), but an override or
        // adapter that throws must not settle the segment as failed or surface
        // its storage error as a second ERROR event on the run's stream.
        this.logger.warn(`Failed to delete terminal workflow snapshots for run ${runId}`, {
          runId,
          error: deleteError,
        });
      }
      // The claim is held until the save lands (bounded), so it is not rejected as a stale write.
      if (deadlineSave) await settledOrElapsed(deadlineSave, DEADLINE_SAVE_CLAIM_HOLD_MS);
    };

    if (!fence) return writeTerminalState();
    let settlement;
    try {
      settlement = await fence.settle(writeTerminalState, totalTimeout);
    } catch (settlementError) {
      if (totalTimeout && !wrote && error) await reportError(error);
      throw settlementError;
    }
    // A deadline losing to normal completion or suspension must not publish a
    // second terminal event. Non-timeout bookkeeping failures still surface.
    if (!wrote && error && (settlement === 'orphaned' || (!totalTimeout && settlement === 'owned'))) {
      await reportError(error);
    }
  }

  /**
   * Abort the thread's active run.
   *
   * The base implementation flips the run's prepared `AbortController`, which a
   * durable run never has: its controller lives on this agent's run registry,
   * and the steps reading it may execute in another process. Without the abort
   * request below, aborting a thread whose active run is durable records an
   * intent nothing reads and lets the run stream on.
   */
  abortThreadStream(options: AgentAbortThreadOptions): boolean {
    const scopeKey = `${options.threadId ?? ''}|${options.resourceId ?? ''}`;
    const wrapperClose = getScopeStreamSlot(this.activeStreamUntilIdle, scopeKey, options.expectedRunId);
    if (wrapperClose) {
      wrapperClose();
      return true;
    }

    // Resolve the run before the base call: aborting releases the thread lease,
    // after which the thread no longer has an active run to look up.
    const runId = agentThreadStreamRuntime.getActiveThreadRunId(options, this.getPubSub());
    // Upstream expectedRunId: a stale caller must not abort whichever run now
    // owns the thread. Let the base record its (no-op) decision and stop.
    if (options.expectedRunId !== undefined && options.expectedRunId !== runId) {
      return super.abortThreadStream(options);
    }
    // Upstream localOnly: never reach a durable execution this instance does
    // not own (no remote abort request for another process's run).
    if (options.localOnly && runId && !this.executionRunRegistry.get(runId)) {
      return super.abortThreadStream(options);
    }
    const registryEntry = runId
      ? (this.executionRunRegistry.get(runId) ?? getRunRegistryEntry(runId, this.#mastra))
      : undefined;
    if (registryEntry && registryEntry.agentId !== this.id) return false;
    const controller = registryEntry?.abortController;
    const runtimeBindingId = registryEntry?.runtimeBindingId;
    const wasExecuting = runId ? this.#isRunExecuting(runId) : false;
    const aborted = super.abortThreadStream(options);
    // Upstream #27907: a local host disconnect releases only this process's
    // view; it never aborts the durable execution, so parked approvals survive.
    if (options.localOnly) return aborted;
    if (runId) this.#abortDurableRun(runId, controller, runtimeBindingId);
    return aborted || wasExecuting;
  }

  /** Abort a durable execution by run id without weakening its binding fence. */
  abortRunStream(runId: string): boolean {
    const wrapperClose = getRunStreamSlot(this.activeStreamUntilIdle, runId);
    if (wrapperClose) {
      wrapperClose();
      return true;
    }

    const registryEntry = this.executionRunRegistry.get(runId) ?? getRunRegistryEntry(runId, this.#mastra);
    if (registryEntry && registryEntry.agentId !== this.id) return false;
    const controller = registryEntry?.abortController;
    const runtimeBindingId = registryEntry?.runtimeBindingId;
    const wasExecuting = this.#isRunExecuting(runId);
    // Unknown durable IDs must not create a runId-only tombstone: a future
    // execution may legitimately reuse the caller-supplied ID under a new
    // runtime binding. The same identity rule forbids an asynchronous storage
    // lookup from adopting a binding that appears after this call returns.
    const parked = agentThreadStreamRuntime.isRunParked(runId, this.getPubSub());
    // A parked run is released by the shared abort, which closes its stored signals and drops its snapshot.
    const aborted = parked
      ? super.abortRunStream(runId)
      : agentThreadStreamRuntime.abortRun(runId, this.getPubSub(), {
          heldByCaller: registryEntry !== undefined,
          runtimeBindingId,
        });
    this.#abortDurableRun(runId, controller, runtimeBindingId);
    // A held run may be parked without a thread that knows it, or before its thread does. Storage does.
    if (!parked && runtimeBindingId !== undefined) {
      void this.cancelParkedExecution(runId, runtimeBindingId, { announce: false }).catch(error => {
        this.logger.warn('Failed to cancel a parked durable run', { runId, error });
      });
    }
    return aborted || wasExecuting;
  }

  #isRunExecuting(runId: string): boolean {
    return (
      this.executionRunRegistry.get(runId) !== undefined ||
      getRunRegistryEntry(runId, this.#mastra) !== undefined ||
      agentThreadStreamRuntime.hasThreadRun(runId, this.getPubSub())
    );
  }

  /** Apply only the controller and binding captured before abort cleanup can mutate registry state. */
  #abortDurableRun(runId: string, controller: AbortController | undefined, runtimeBindingId: string | undefined): void {
    if (controller && !controller.signal.aborted) {
      controller.abort(new Error('Aborted'));
    }
    if (runtimeBindingId) {
      void this.requestBoundRemoteAbort(runId, runtimeBindingId).catch(() => {
        // requestRemoteAbort records the transport failure; local abort remains effective.
      });
    }
  }

  /** Abort the exact durable execution captured by a result handle. */
  protected async requestBoundRemoteAbort(runId: string, runtimeBindingId: string | undefined): Promise<void> {
    if (!runtimeBindingId) {
      const error = new Error(`Cannot publish durable agent abort for ${runId} without a runtime binding`);
      this.#mastra?.getLogger?.()?.warn?.(error.message, {
        agentId: this.id,
        runId,
      });
      throw error;
    }
    try {
      await publishAbortRequest(this.pubsub, runId, runtimeBindingId);
    } catch (error) {
      this.#mastra?.getLogger?.()?.warn?.('Failed to publish durable agent abort request', {
        agentId: this.id,
        runId,
        error: error instanceof Error ? error.message : String(error),
      });
      throw error;
    }
  }

  /** Best-effort deletion of the outer and nested snapshots for a terminal run. */
  protected async deleteTerminalRunSnapshots(runId: string): Promise<void> {
    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    const deleteWithRetry = async (deletion: () => Promise<void>) => {
      try {
        await deletion();
      } catch {
        // Retry once for transient driver failures. If both attempts fail,
        // preserve the original terminal row and its status for later cleanup.
        await deletion();
      }
    };
    const deletions = await Promise.allSettled([
      deleteWithRetry(() => this.getWorkflow().deleteWorkflowRunById(runId)),
      deleteWithRetry(async () => {
        await workflowsStore?.deleteWorkflowRunById({
          runId,
          workflowName: DurableStepIds.AGENTIC_EXECUTION,
        });
      }),
    ]);
    const errors = deletions
      .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
      .map(result => result.reason);
    if (errors.length > 0) {
      this.#mastra?.getLogger()?.warn?.('[DurableAgent] Failed to delete terminal workflow snapshots', {
        runId,
        errors,
      });
    }
  }

  async #redeliverDeadlineError(entry: RunRegistryEntry, fence: ExecutionFence): Promise<boolean> {
    if (!fence.deadlineError) return false;
    if (!entry.deadlineErrorRedelivered) {
      entry.deadlineErrorRedelivered = true;
      await this.emitError(fence.runId, fence.deadlineError, fence.generation);
    }
    return true;
  }

  /**
   * Install `abortController` on a registry entry with the run-level execution
   * budget (`modelSettings.timeout.totalMs`, #21724 parity port) composed in.
   *
   * Every durable step reads `abortSignal` off the registry, so composing here
   * bounds the whole session — every loop iteration, tool call and retry.
   * Pass-through when no budget is configured. The budget is armed per
   * execution session (stream/generate/resume), matching the main loop where
   * each session gets a fresh timer. The timer is torn down via the entry's
   * `cleanup` slot, which every settle path invokes through the run registry.
   */
  #installAbortWithTotalTimeout(
    entry: RunRegistryEntry,
    abortController: AbortController,
    executionFence: ExecutionFence,
    onTerminalDeadline?: () => void,
  ): void {
    entry.abortController = abortController;
    entry.deadlineErrorRedelivered = false;
    const totalTimeout = createTimeoutAbortSignal({
      parentSignal: abortController.signal,
      timeoutMs: entry.timeoutTotalMs,
      timeoutType: 'total',
      // The controller is per-session, but entry cleanup can also run on registry
      // eviction while calls holding `entry.abortSignal` are still in flight (#26126).
      // Only tear down the timer so `abort()` keeps reaching them.
      detachParentOnCleanup: false,
    });
    entry.abortSignal = totalTimeout.signal;
    if (totalTimeout.timeoutPromise) {
      void totalTimeout.timeoutPromise
        .catch(async error => {
          if (!isMastraTimeoutError(error) || error.timeoutType !== 'total' || totalTimeout.signal?.reason !== error)
            return;
          await this.settleExecution(executionFence.runId, executionFence, { status: 'failed', error });
          onTerminalDeadline?.();
        })
        .catch(error => {
          this.logger.warn('Failed to settle durable agent at its total deadline', { error });
        });
    }
    void executionFence.whenSettled.then(() => totalTimeout.cleanup());
    const previousCleanup = entry.cleanup;
    entry.cleanup = () => {
      totalTimeout.cleanup();
      previousCleanup?.();
    };
  }

  /**
   * Delete the persisted workflow snapshot rows for a completed durable run.
   *
   * A durable agent write two rows per run: one for the outer `AGENTIC_LOOP`
   * workflow and one for the nested `AGENTIC_EXECUTION` workflow (persisted
   * under the same `runId`). Once the run reaches a non-suspended terminal
   * state neither row is needed again — leaving them behind fills snapshot
   * storage with stale `pending`/`running` rows for every completed run and
   * pollutes `listActiveRuns` / `recoverActiveRuns` on the next boot.
   *
   * Best-effort: a cleanup failure must never turn a finished run into an
   * error — a stale row is preferable to a broken exit path.
   *
   * @internal
   */
  protected async deleteRunSnapshots(runId: string): Promise<void> {
    await this.deleteTerminalRunSnapshots(runId);
  }

  #throwRunIdConflict(runId: string): never {
    throw new MastraError({
      id: 'DURABLE_AGENT_RUN_ID_CONFLICT',
      domain: ErrorDomain.AGENT,
      category: ErrorCategory.USER,
      text: `DurableAgent "${this.name}" cannot claim runId "${runId}" because it is already in use.`,
      details: {
        agentName: this.name,
        runId,
      },
    });
  }

  #getPreparedRequestObjectId(value: object): number {
    const existing = this.#preparedRequestObjectIds.get(value);
    if (existing !== undefined) return existing;
    const id = this.#nextPreparedRequestObjectId++;
    this.#preparedRequestObjectIds.set(value, id);
    return id;
  }

  #normalizePreparedPropertyKey(key: PropertyKey): unknown {
    if (typeof key !== 'symbol') return { $stringKey: String(key) };
    const globalKey = Symbol.keyFor(key);
    if (globalKey !== undefined) return { $globalSymbolKey: globalKey };
    let identity = this.#preparedRequestSymbolIds.get(key);
    if (identity === undefined) {
      identity = this.#nextPreparedRequestSymbolId++;
      this.#preparedRequestSymbolIds.set(key, identity);
    }
    return { $localSymbolKey: identity, $description: key.description ?? '' };
  }

  #normalizePreparedObjectProperties(
    value: object,
    seen: WeakMap<object, number>,
    nextReference: { value: number },
    excludedKeys?: ReadonlySet<PropertyKey>,
  ): Array<[unknown, unknown]> {
    const normalizedKeys = new Map<PropertyKey, unknown>();
    const keys = Reflect.ownKeys(value)
      .filter(key => !excludedKeys?.has(key))
      .sort((left, right) => {
        const normalizedLeft = this.#normalizePreparedPropertyKey(left);
        const normalizedRight = this.#normalizePreparedPropertyKey(right);
        normalizedKeys.set(left, normalizedLeft);
        normalizedKeys.set(right, normalizedRight);
        return stableStringify(normalizedLeft).localeCompare(stableStringify(normalizedRight));
      });
    return keys.map(key => {
      const normalizedKey = normalizedKeys.get(key) ?? this.#normalizePreparedPropertyKey(key);
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (!descriptor) {
        return [normalizedKey, { $missingDescriptor: true }] as [unknown, unknown];
      }
      const normalizedDescriptor =
        'value' in descriptor
          ? {
              configurable: descriptor.configurable,
              enumerable: descriptor.enumerable,
              writable: descriptor.writable,
              value: this.#normalizePreparedRequestValue(descriptor.value, seen, nextReference),
            }
          : {
              configurable: descriptor.configurable,
              enumerable: descriptor.enumerable,
              get: this.#normalizePreparedRequestValue(descriptor.get, seen, nextReference),
              set: this.#normalizePreparedRequestValue(descriptor.set, seen, nextReference),
            };
      return [normalizedKey, normalizedDescriptor] as [unknown, unknown];
    });
  }

  #normalizePreparedRequestValue(
    value: unknown,
    seen = new WeakMap<object, number>(),
    nextReference = { value: 1 },
  ): unknown {
    if (value === null || typeof value === 'string' || typeof value === 'boolean') {
      return value;
    }
    if (value === undefined) return { $undefined: true };
    if (typeof value === 'number') {
      if (Number.isNaN(value)) return { $number: 'NaN' };
      if (value === Infinity) return { $number: 'Infinity' };
      if (value === -Infinity) return { $number: '-Infinity' };
      if (Object.is(value, -0)) return { $number: '-0' };
      return value;
    }
    if (typeof value === 'bigint') return { $bigint: String(value) };
    if (typeof value === 'symbol') return this.#normalizePreparedPropertyKey(value);
    const existingReference = seen.get(value);
    if (existingReference !== undefined) return { $ref: existingReference };
    const reference = nextReference.value++;
    seen.set(value, reference);
    const properties = () => this.#normalizePreparedObjectProperties(value, seen, nextReference);

    if (typeof value === 'function') {
      return {
        $id: reference,
        $identity: this.#getPreparedRequestObjectId(value),
        $type: 'function',
        $properties: properties(),
      };
    }

    if (value instanceof RequestContext) {
      return {
        $id: reference,
        $requestContext: this.#normalizePreparedRequestValue(Array.from(value.entries()), seen, nextReference),
        // `writeCount` is RequestContext's internal monotonic write counter (non-enumerable
        // cache key that stays out of deep equality); all entries and custom properties remain bound.
        $properties: this.#normalizePreparedObjectProperties(
          value,
          seen,
          nextReference,
          new Set<PropertyKey>(['writeCount']),
        ),
      };
    }
    if (value instanceof Date) {
      return {
        $id: reference,
        $date: Number.isNaN(value.getTime()) ? 'Invalid Date' : value.toISOString(),
        $properties: properties(),
      };
    }
    if (value instanceof RegExp && Object.getPrototypeOf(value) === RegExp.prototype) {
      return {
        $id: reference,
        $regexp: value.source,
        $flags: value.flags,
        $properties: properties(),
      };
    }
    if (value instanceof Map) {
      return {
        $id: reference,
        $map: Array.from(value.entries(), ([key, entryValue]) => [
          this.#normalizePreparedRequestValue(key, seen, nextReference),
          this.#normalizePreparedRequestValue(entryValue, seen, nextReference),
        ]),
        $properties: properties(),
      };
    }
    if (value instanceof Set) {
      return {
        $id: reference,
        $set: Array.from(value, entry => this.#normalizePreparedRequestValue(entry, seen, nextReference)),
        $properties: properties(),
      };
    }
    if (Array.isArray(value)) {
      return {
        $id: reference,
        $array: value.map(item => this.#normalizePreparedRequestValue(item, seen, nextReference)),
        $properties: properties(),
      };
    }

    const prototype = Object.getPrototypeOf(value);
    if (prototype !== Object.prototype && prototype !== null) {
      return {
        $id: reference,
        $identity: this.#getPreparedRequestObjectId(value),
        $type: value.constructor?.name ?? 'object',
        $properties: properties(),
      };
    }

    return {
      $id: reference,
      $prototype: Object.getPrototypeOf(value) === null ? 'null' : 'object',
      $object: properties(),
    };
  }

  #preparedRequestFingerprint(
    messages: MessageListInput,
    options?: AgentExecutionOptions<TOutput> | DurableAgentStreamOptions<TOutput>,
  ): string {
    const {
      runId: _runId,
      onChunk: _onChunk,
      onStepFinish: _onStepFinish,
      onFinish: _onFinish,
      onError: _onError,
      onAbort: _onAbort,
      onSuspended: _onSuspended,
      ...preparationOptions
    } = (options ?? {}) as AgentExecutionOptions<TOutput> & DurableAgentStreamOptions<TOutput>;
    return stableStringify(this.#normalizePreparedRequestValue({ messages, options: preparationOptions }));
  }

  #preparedExecutionIntegrityFingerprint(preparation: PreparationResult<TOutput>): string {
    return stableStringify(
      this.#normalizePreparedRequestValue({
        runId: preparation.runId,
        messageId: preparation.messageId,
        workflowInput: preparation.workflowInput,
        runtimeBindings: this.#preparedRegistryIntegrityFingerprint(preparation.registryEntry),
        threadId: preparation.threadId,
        resourceId: preparation.resourceId,
      }),
    );
  }

  #preparedRegistryIntegrityFingerprint(entry: RunRegistryEntry): string {
    const {
      cleanup: _cleanup,
      workflowExecution: _workflowExecution,
      messageList: _messageList,
      ...runtimeBindings
    } = entry;
    return stableStringify(this.#normalizePreparedRequestValue(runtimeBindings));
  }

  #createPrivatePreparation(preparation: PreparationResult<TOutput>): PreparationResult<TOutput> {
    const { tools: preparedTools, requestTools: preparedRequestTools } = preparation.registryEntry;
    const tools = Object.fromEntries(
      Object.entries(preparedTools).map(([toolId, tool]) => {
        const copy = { ...tool };
        // Upstream #27296: the approval-exemption marker is non-enumerable, so a framework copy
        // re-applies it (a user's own spread copy stays gated).
        if (isApprovalExempt(tool)) markApprovalExempt(copy);
        return [toolId, copy];
      }),
    );
    // A warm resume refreshes only the entries still holding a request-built
    // tool (by identity), so the private copy must point `requestTools` at the
    // copies of those same entries, not at the originals.
    const requestTools = preparedRequestTools
      ? Object.fromEntries(
          Object.entries(preparedRequestTools).map(([toolId, tool]) => [
            toolId,
            preparedTools[toolId] === tool ? tools[toolId]! : tool,
          ]),
        )
      : undefined;
    const registryEntry: RunRegistryEntry = {
      ...preparation.registryEntry,
      tools,
      requestTools,
      modelList: preparation.registryEntry.modelList?.map(entry => ({ ...entry })),
      versions: preparation.registryEntry.versions ? structuredClone(preparation.registryEntry.versions) : undefined,
      // Keep the private context object captured by converted tool closures.
      // prepare() snapshots the caller's options before preparation, so cloning
      // again here would only sever runtime signals such as delegation bail.
      requestContext: preparation.registryEntry.requestContext,
      inputProcessors: preparation.registryEntry.inputProcessors?.slice(),
      outputProcessors: preparation.registryEntry.outputProcessors?.slice(),
      errorProcessors: preparation.registryEntry.errorProcessors?.slice(),
      processorStates: preparation.registryEntry.processorStates
        ? new Map(preparation.registryEntry.processorStates)
        : undefined,
    };
    return {
      ...preparation,
      workflowInput: snapshotAgentExecutionValue(preparation.workflowInput),
      registryEntry,
    };
  }

  #getPreparedExecution(runId: string, requestFingerprint: string) {
    const prepared = this.#preparedExecutions.get(runId);
    const localEntry = this.executionRunRegistry.get(runId);
    const globalEntry = getGlobalRunRegistryEntry(runId, this.#mastra);
    const messageList = this.executionRunRegistry.getMessageList(runId);
    if (!prepared) {
      if (localEntry || globalEntry || messageList) this.#throwRunIdConflict(runId);
      return undefined;
    }
    if (
      !localEntry ||
      !globalEntry ||
      !messageList ||
      globalEntry !== localEntry ||
      prepared.requestFingerprint !== requestFingerprint ||
      prepared.integrityFingerprint !== this.#preparedExecutionIntegrityFingerprint(prepared.preparation) ||
      this.#preparedRegistryIntegrityFingerprint(globalEntry) !==
        this.#preparedRegistryIntegrityFingerprint(prepared.preparation.registryEntry) ||
      globalEntry.messageList !== messageList ||
      prepared.preparation.registryEntry !== localEntry ||
      prepared.preparation.messageList !== messageList
    ) {
      this.#throwRunIdConflict(runId);
    }
    return prepared.preparation;
  }

  #consumePreparedExecution(runId: string): void {
    this.#preparedExecutions.delete(runId);
  }

  #coordinateRegistryCleanup(runId: string, entry: RunRegistryEntry): void {
    const existingCleanup = entry.cleanup;
    let cleaning = false;
    entry.cleanup = () => {
      if (cleaning) return;
      cleaning = true;
      try {
        this.#preparedExecutions.delete(runId);
        if (this.executionRunRegistry.get(runId) === entry) {
          this.executionRunRegistry.cleanupBound(runId, entry.runtimeBindingId);
        }
        if (getGlobalRunRegistryEntry(runId, this.#mastra) === entry) {
          clearPinnedRunRegistryEntry(runId, entry);
          deleteBoundRunRegistryEntry(runId, entry.runtimeBindingId, entry);
        }
        existingCleanup?.();
      } finally {
        cleaning = false;
      }
    };
  }

  #activeRegistryPairIsValid(runId: string, expectedEntry: RunRegistryEntry): boolean {
    const localEntry = this.executionRunRegistry.get(runId);
    const globalEntry = getGlobalRunRegistryEntry(runId, this.#mastra);
    const messageList = this.executionRunRegistry.getMessageList(runId);
    if (!localEntry && !globalEntry && !messageList) return false;
    if (
      localEntry !== expectedEntry ||
      globalEntry !== expectedEntry ||
      !globalEntry ||
      !messageList ||
      globalEntry.messageList !== messageList ||
      globalEntry.runtimeBindingId !== expectedEntry.runtimeBindingId ||
      globalEntry.agentId !== expectedEntry.agentId ||
      globalEntry.threadId !== expectedEntry.threadId ||
      globalEntry.resourceId !== expectedEntry.resourceId ||
      globalEntry.tools !== expectedEntry.tools ||
      globalEntry.model !== expectedEntry.model ||
      globalEntry.modelList !== expectedEntry.modelList ||
      globalEntry.memory !== expectedEntry.memory ||
      globalEntry.saveQueueManager !== expectedEntry.saveQueueManager ||
      globalEntry.workspace !== expectedEntry.workspace ||
      globalEntry.requestContext !== expectedEntry.requestContext ||
      globalEntry.versions !== expectedEntry.versions ||
      globalEntry.inputProcessors !== expectedEntry.inputProcessors ||
      globalEntry.llmRequestInputProcessors !== expectedEntry.llmRequestInputProcessors ||
      globalEntry.outputProcessors !== expectedEntry.outputProcessors ||
      globalEntry.errorProcessors !== expectedEntry.errorProcessors ||
      globalEntry.processorStates !== expectedEntry.processorStates ||
      globalEntry.backgroundTaskManager !== expectedEntry.backgroundTaskManager ||
      globalEntry.backgroundTasksConfig !== expectedEntry.backgroundTasksConfig ||
      globalEntry.cleanup !== expectedEntry.cleanup
    ) {
      this.#throwRunIdConflict(runId);
    }
    return true;
  }

  #isReusablePreparedEntry(
    runId: string,
    expectedOwner?: Pick<RunRegistryEntry, 'agentId' | 'threadId' | 'resourceId'>,
  ): boolean {
    if (!expectedOwner) return false;
    if (!this.#preparedExecutions.has(runId)) return false;
    const entries = [this.executionRunRegistry.get(runId), getGlobalRunRegistryEntry(runId, this.#mastra)];
    return entries.every(
      entry =>
        entry !== undefined &&
        entry.workflowExecution === undefined &&
        entry.agentId === this.id &&
        entry.agentId === expectedOwner.agentId &&
        entry.threadId === expectedOwner.threadId &&
        entry.resourceId === expectedOwner.resourceId,
    );
  }

  #assertNoRegistryCollision(
    runId: string,
    ignorePending = false,
    reusablePreparedOwner?: Pick<RunRegistryEntry, 'agentId' | 'threadId' | 'resourceId'>,
  ): void {
    const canReusePreparedEntry = this.#isReusablePreparedEntry(runId, reusablePreparedOwner);
    if (
      (!ignorePending && pendingRunIds(this.#mastra).has(runId)) ||
      ((this.executionRunRegistry.has(runId) || isRunIdTaken(runId, this.#mastra)) && !canReusePreparedEntry)
    ) {
      this.#throwRunIdConflict(runId);
    }
  }

  async #assertRunIdAvailable(
    runId: string,
    ignorePending = false,
    reusablePreparedOwner?: Pick<RunRegistryEntry, 'agentId' | 'threadId' | 'resourceId'>,
  ): Promise<void> {
    this.#assertNoRegistryCollision(runId, ignorePending, reusablePreparedOwner);
    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    if (!workflowsStore) return;
    let taken: unknown[];
    try {
      taken = await Promise.all([
        workflowsStore.getWorkflowRunById({ workflowName: DurableStepIds.AGENTIC_LOOP, runId }),
        workflowsStore.getWorkflowRunById({ workflowName: DurableStepIds.AGENTIC_EXECUTION, runId }),
        this.executionEngine.isRunIdSpent(runId),
      ]);
    } catch {
      // An unreadable row still occupies the identifier and must not be overwritten.
      this.#throwRunIdConflict(runId);
    }
    if (taken.some(Boolean)) this.#throwRunIdConflict(runId);
  }

  async #reserveRunId(
    runId: string,
    reusablePreparedOwner?: Pick<RunRegistryEntry, 'agentId' | 'threadId' | 'resourceId'>,
  ): Promise<() => void> {
    const pending = pendingRunIds(this.#mastra);
    if (pending.has(runId)) this.#throwRunIdConflict(runId);
    pending.add(runId);
    try {
      await this.#assertRunIdAvailable(runId, true, reusablePreparedOwner);
    } catch (error) {
      pending.delete(runId);
      throw error;
    }
    // With no run stored under the id, what this process still holds is of a run another server stopped.
    this.forgetStoppedRun(runId);
    return () => pending.delete(runId);
  }

  #getDurableWorkflowInput(snapshot: any): DurableAgenticWorkflowInput | undefined {
    return getDurableWorkflowInput(snapshot);
  }

  async #assertPublicAgentResumePreflight(options: {
    requestContext?: RequestContext;
    memory?: AgentMemoryOption;
    runId?: string;
    snapshotMemoryInfo?: { threadId?: string; resourceId?: string };
    actor?: AgentExecutionOptions<any>['actor'];
    authorize?: boolean;
  }): Promise<void> {
    await this.#wrappedAgent.__assertAgentResumePreflight({
      ...options,
      agentId: this.id,
      agentName: this.name,
    });
  }

  #durableSnapshotPairIsConsistent(
    runId: string,
    outerRun: any,
    outerSnapshot: any,
    nestedRun: any,
    nestedSnapshot: any,
  ): boolean {
    return durableSnapshotPairIsConsistent(runId, outerRun, outerSnapshot, nestedRun, nestedSnapshot);
  }

  #getDurableSuspendedToolCalls(
    snapshot: any,
    nestedSnapshot?: any,
  ): { toolCalls: AgentRunToolCall[]; hasLabelConflict: boolean } {
    return getDurableSuspendedToolCalls(snapshot, nestedSnapshot);
  }

  #resolveNestedExecutionRunId(runId: string, snapshot: any): string | undefined {
    return resolveNestedExecutionRunId(runId, snapshot);
  }

  /**
   * Fetch the authoritative nested iteration-workflow run row.
   *
   * When the outer snapshot names an owned nested run id, that id selects the
   * row exclusively — the same-parent-ID row is never consulted, so a stale
   * row under the parent id can neither satisfy nor reject the resume. A
   * missing or malformed owned row surfaces exactly like a missing or
   * malformed same-ID row in the legacy path (absent row vs invalid-snapshot
   * throw), and storage errors propagate to the caller unchanged.
   */
  async #fetchOwnedNestedExecutionRun(
    workflowsStore: WorkflowsStorage,
    runId: string,
    nestedRunId: string | undefined,
  ): Promise<{ nestedRun: any; nestedSnapshot: any }> {
    const targetRunId = nestedRunId ?? runId;
    let nestedRun: any;
    try {
      nestedRun = await workflowsStore.getWorkflowRunById({
        workflowName: DurableStepIds.AGENTIC_EXECUTION,
        runId: targetRunId,
      });
    } catch (cause) {
      if (cause instanceof SyntaxError) {
        throw new MastraError(
          {
            id: 'DURABLE_AGENT_RESUME_INVALID_SNAPSHOT',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.SYSTEM,
            text: `DurableAgent "${this.name}" found an invalid nested snapshot for run "${runId}".`,
            details: { agentName: this.name, runId },
          },
          cause,
        );
      }
      throw cause;
    }
    if (!nestedRun) return { nestedRun: undefined, nestedSnapshot: undefined };
    let nestedSnapshot: any = nestedRun.snapshot;
    if (typeof nestedSnapshot === 'string') {
      try {
        nestedSnapshot = JSON.parse(nestedSnapshot);
      } catch (cause) {
        throw new MastraError(
          {
            id: 'DURABLE_AGENT_RESUME_INVALID_SNAPSHOT',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.SYSTEM,
            text: `DurableAgent "${this.name}" found an invalid nested snapshot for run "${runId}".`,
            details: { agentName: this.name, runId },
          },
          cause,
        );
      }
    }
    return { nestedRun, nestedSnapshot };
  }

  async #resolveDurableResumeLabel(
    runId: string,
    requestedToolCallId?: string,
  ): Promise<{ label?: string; persisted: boolean }> {
    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    if (!workflowsStore) return { label: requestedToolCallId, persisted: false };
    let persisted;
    try {
      persisted = await workflowsStore.getWorkflowRunById({
        workflowName: DurableStepIds.AGENTIC_LOOP,
        runId,
      });
    } catch (cause) {
      if (!(cause instanceof SyntaxError)) throw cause;
      throw new MastraError(
        {
          id: 'DURABLE_AGENT_RESUME_INVALID_SNAPSHOT',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.SYSTEM,
          text: `DurableAgent "${this.name}" found an invalid persisted snapshot for run "${runId}".`,
          details: { agentName: this.name, runId },
        },
        cause,
      );
    }
    if (!persisted) return { label: requestedToolCallId, persisted: false };

    let snapshot: any = persisted.snapshot;
    if (typeof snapshot === 'string') {
      try {
        snapshot = JSON.parse(snapshot);
      } catch {
        throw new MastraError({
          id: 'DURABLE_AGENT_RESUME_INVALID_SNAPSHOT',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.SYSTEM,
          text: `DurableAgent "${this.name}" found an invalid persisted snapshot for run "${runId}".`,
          details: { agentName: this.name, runId },
        });
      }
    }
    // The owned nested id recorded on the outer snapshot is authoritative:
    // resolve it before fetching the nested row so the same-parent-ID row is
    // consulted only for the legacy/default case without owned metadata.
    const ownedNestedRunId = this.#resolveNestedExecutionRunId(runId, snapshot);
    const { nestedRun: nestedPersisted, nestedSnapshot } = await this.#fetchOwnedNestedExecutionRun(
      workflowsStore,
      runId,
      ownedNestedRunId,
    );
    if (snapshot?.status !== 'suspended') {
      // Same id as Agent.resume (upstream): servers map it to a resume conflict.
      throw new MastraError({
        id: 'AGENT_RESUME_RUN_NOT_SUSPENDED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" resume(${runId}) cannot resume the run because it is not waiting to be resumed (status: ${snapshot?.status}).`,
        details: { agentName: this.name, runId, status: snapshot?.status },
      });
    }
    const input = this.#getDurableWorkflowInput(snapshot);
    if (!input || input.agentId !== this.id) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_AGENT_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot resume run "${runId}" because it is not owned by this agent.`,
        details: { agentName: this.name, runId },
      });
    }
    if (!this.#durableSnapshotPairIsConsistent(runId, persisted, snapshot, nestedPersisted, nestedSnapshot)) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_SNAPSHOT_PAIR_CONFLICT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `DurableAgent "${this.name}" found inconsistent outer and nested snapshots for run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }

    const { toolCalls, hasLabelConflict } = this.#getDurableSuspendedToolCalls(snapshot, nestedSnapshot);
    if (hasLabelConflict) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_LABEL_CONFLICT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `DurableAgent "${this.name}" found conflicting persisted resume labels for run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }
    if (toolCalls.length === 0) return { label: requestedToolCallId, persisted: true };
    if (requestedToolCallId) {
      const matchingCalls = toolCalls.filter(toolCall => toolCall.toolCallId === requestedToolCallId);
      if (matchingCalls.length === 1) return { label: requestedToolCallId, persisted: true };
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_TOOL_CALL_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot find suspended tool call "${requestedToolCallId}" in run "${runId}".`,
        details: { agentName: this.name, runId, toolCallId: requestedToolCallId },
      });
    }

    const [onlyCall] = toolCalls;
    if (toolCalls.length === 1 && onlyCall?.toolCallId) return { label: onlyCall.toolCallId, persisted: true };
    throw new MastraError({
      id: 'DURABLE_AGENT_RESUME_AMBIGUOUS_TOOL_CALL',
      domain: ErrorDomain.AGENT,
      category: ErrorCategory.USER,
      text: `DurableAgent "${this.name}" requires an exact toolCallId to resume run "${runId}".`,
      details: { agentName: this.name, runId },
    });
  }

  #assertWarmResumeVersionSelectors(
    runId: string,
    entry: RunRegistryEntry,
    options: Pick<DurableAgentResumeOptions<TOutput>, 'requestContext' | 'versions'>,
  ): void {
    const originalVersions = entry.versions;
    const resumeRequestContext = (options.requestContext ?? entry.requestContext) as RequestContext | undefined;
    const requestedVersions = resumeRequestContext?.get(MASTRA_VERSIONS_KEY) as VersionOverrides | undefined;
    let effectiveVersions = mergeVersionOverrides(this.#mastra?.getVersionOverrides(), originalVersions);
    effectiveVersions = mergeVersionOverrides(effectiveVersions, requestedVersions);
    if (options.versions) effectiveVersions = mergeVersionOverrides(effectiveVersions, options.versions);

    if (stableStringify(effectiveVersions ?? {}) !== stableStringify(originalVersions ?? {})) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_VERSION_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot resume run "${runId}" with different version selectors.`,
        details: { agentName: this.name, runId },
      });
    }
    if (effectiveVersions && resumeRequestContext) {
      resumeRequestContext.set(MASTRA_VERSIONS_KEY, structuredClone(effectiveVersions));
    }
  }

  async #rehydrateSuspendedRunRegistry(
    runId: string,
    options: Pick<
      DurableAgentResumeOptions<TOutput>,
      'requestContext' | 'memory' | 'versions' | 'actor' | 'modelSettings'
    > = {},
  ): Promise<{
    requestContext: RequestContext;
    defaultOptions: AgentExecutionOptions<TOutput>;
    resolvedMemory: ResolvedAgentMemory;
    /**
     * The run's persisted scope set (`[]` included), or `undefined` for a run
     * suspended before scopes were persisted. A recorded set is authoritative.
     */
    scopes: string[] | undefined;
    snapshot: WorkflowRunState;
  }> {
    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    if (!workflowsStore) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_NO_STORAGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot recover suspended run "${runId}" without workflow storage.`,
        details: { agentName: this.name, runId },
      });
    }

    let persisted;
    try {
      persisted = await workflowsStore.getWorkflowRunById({
        workflowName: DurableStepIds.AGENTIC_LOOP,
        runId,
      });
    } catch (cause) {
      if (!(cause instanceof SyntaxError)) throw cause;
      throw new MastraError(
        {
          id: 'DURABLE_AGENT_RESUME_INVALID_SNAPSHOT',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.SYSTEM,
          text: `DurableAgent "${this.name}" found an invalid persisted snapshot for run "${runId}".`,
          details: { agentName: this.name, runId },
        },
        cause,
      );
    }
    if (!persisted) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_SNAPSHOT_NOT_FOUND',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" could not find suspended run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }

    let snapshot: any = persisted.snapshot;
    if (typeof snapshot === 'string') {
      try {
        snapshot = JSON.parse(snapshot);
      } catch (cause) {
        throw new MastraError(
          {
            id: 'DURABLE_AGENT_RESUME_INVALID_SNAPSHOT',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.SYSTEM,
            text: `DurableAgent "${this.name}" found an invalid persisted snapshot for run "${runId}".`,
            details: { agentName: this.name, runId },
          },
          cause,
        );
      }
    }
    // The owned nested id recorded on the outer snapshot is authoritative:
    // resolve it before fetching the nested row so the same-parent-ID row is
    // consulted only for the legacy/default case without owned metadata.
    // A missing or malformed owned row fails closed even when a stale
    // same-parent-ID row exists — the pair check below then decides on the
    // actual owned row.
    const ownedNestedRunId = this.#resolveNestedExecutionRunId(runId, snapshot);
    const { nestedRun: nestedPersisted, nestedSnapshot } = await this.#fetchOwnedNestedExecutionRun(
      workflowsStore,
      runId,
      ownedNestedRunId,
    );

    const workflowInput = this.#getDurableWorkflowInput(snapshot);
    if (!workflowInput) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_INVALID_SNAPSHOT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `DurableAgent "${this.name}" found no durable-agent input in run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }

    const persistedMemoryInfo = workflowInput.messageListState?.memoryInfo ?? undefined;
    const threadIds = [workflowInput.state?.threadId, persistedMemoryInfo?.threadId].filter(
      (value): value is string => typeof value === 'string' && value.length > 0,
    );
    const resourceIds = [persisted.resourceId, workflowInput.state?.resourceId, persistedMemoryInfo?.resourceId].filter(
      (value): value is string => typeof value === 'string' && value.length > 0,
    );
    if (new Set(threadIds).size > 1 || new Set(resourceIds).size > 1) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_SNAPSHOT_OWNER_CONFLICT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `DurableAgent "${this.name}" found conflicting persisted ownership for run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }
    const threadId = threadIds[0];
    const resourceId = resourceIds[0];
    const observationalMemorySourceWriteGuard =
      workflowInput.options?.observationalMemorySourceWriteGuard ??
      workflowInput.messageListState?.memoryInfo?.observationalMemorySourceWriteGuard;
    const callerRequestContext = options.requestContext ?? new RequestContext();
    const requestContext: RequestContext = workflowInput.requestContextEntries
      ? new RequestContext(Object.entries(workflowInput.requestContextEntries) as Iterable<readonly [string, unknown]>)
      : new RequestContext();
    for (const [key, value] of callerRequestContext.entries()) {
      // The suspended run's scopes are applied from its own persisted context,
      // never the caller's (upstream #26593).
      if (key === MASTRA_SCOPES_KEY) continue;
      requestContext.set(key, value);
    }
    // Scopes Core wrote onto the run's persisted context stay trusted.
    restoreRunAgentScopes(requestContext, workflowInput.state?.scopeGrant);
    const persistedScopes = workflowInput.requestContextEntries?.[MASTRA_SCOPES_KEY];
    if (
      persistedScopes !== undefined &&
      (!Array.isArray(persistedScopes) || persistedScopes.some(scope => typeof scope !== 'string'))
    ) {
      // A malformed persisted set must not be coerced to "no scopes": that would both
      // drop the run's scopes and falsely reject re-supplied ones as additions.
      throw new MastraError({
        id: 'AGENT_SCOPES_INVALID',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `DurableAgent "${this.name}" resume(${runId}): persisted run scopes are malformed; expected an array of strings.`,
        details: { agentName: this.name, runId },
      });
    }
    // Caller context is fresh authority, but `MastraMemory` is framework-owned
    // run state. Never let a parent/caller thread replace the persisted owner.
    if (threadId && resourceId) {
      requestContext.set('MastraMemory', {
        thread: { id: threadId },
        resourceId,
        memoryConfig: workflowInput.state?.memoryConfig,
        ...(observationalMemorySourceWriteGuard ? { observationalMemorySourceWriteGuard } : {}),
      });
    } else {
      requestContext.delete('MastraMemory');
    }
    const requestVersions = callerRequestContext.get(MASTRA_VERSIONS_KEY) as VersionOverrides | undefined;
    let mergedVersions = mergeVersionOverrides(this.#mastra?.getVersionOverrides(), workflowInput.versions);
    mergedVersions = mergeVersionOverrides(mergedVersions, requestVersions);
    if (options.versions) {
      mergedVersions = mergeVersionOverrides(mergedVersions, options.versions);
    }
    if (mergedVersions) {
      requestContext.set(MASTRA_VERSIONS_KEY, mergedVersions);
    }
    if (
      workflowInput.requiredRequestContextCapabilities?.authToken === true &&
      !callerRequestContext.has(MASTRA_AUTH_TOKEN_KEY)
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_AUTH_TOKEN_REQUIRED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" requires a fresh trusted auth token to recover run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }
    // Persisted context is runtime input, never proof of the current caller.
    // Ownership must come from the live request context (or explicit memory
    // coordinates when FGA is not configured).
    const resourceIdFromContext = callerRequestContext.get(MASTRA_RESOURCE_ID_KEY);
    const hasFga = Boolean(this.#mastra?.getServer()?.fga);
    const callerResourceId = resourceIdFromContext ?? (hasFga ? undefined : options.memory?.resource);
    const requestedThread = options.memory?.thread;
    const memoryThreadId = typeof requestedThread === 'string' ? requestedThread : requestedThread?.id;
    const threadIdFromContext = callerRequestContext.get(MASTRA_THREAD_ID_KEY);
    const callerThreadId = threadIdFromContext ?? (hasFga ? undefined : memoryThreadId);

    // Cold recovery has no trusted in-process reservation. Fail closed unless
    // the caller proves the exact persisted resource and, when supplied, thread.
    if (!resourceId || !threadId || callerResourceId !== resourceId || callerThreadId !== threadId) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_OWNER_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot recover run "${runId}" from a different thread or resource.`,
        details: { agentName: this.name, runId },
      });
    }

    // An abort that stopped this suspension is final: here it left a fence, on another server a canceled run.
    const aborted =
      snapshot?.status === 'canceled' ||
      agentThreadStreamRuntime.isResumeFenced(runId, this.getPubSub(), workflowInput.runtimeBindingId);
    // PF-6739 (PF-6640 sync): upstream #27791's takeover of a `running` resume claim is
    // deferred; like Agent.resume, a cold resume of a non-suspended run is refused.
    if (!aborted && snapshot?.status !== 'suspended') {
      // Same id as Agent.resume (upstream): servers map it to a resume conflict.
      throw new MastraError({
        id: 'AGENT_RESUME_RUN_NOT_SUSPENDED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" resume(${runId}) cannot resume the run because it is not waiting to be resumed (status: ${snapshot?.status}).`,
        details: { agentName: this.name, runId, status: snapshot?.status },
      });
    }
    if (workflowInput.agentId !== this.id) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_AGENT_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot resume run "${runId}" because it is not owned by this agent.`,
        details: { agentName: this.name, runId },
      });
    }
    assertDurableToolHookPolicyAvailable({ serialized: workflowInput.options?.toolHookPolicy });
    if (
      !aborted &&
      !this.#durableSnapshotPairIsConsistent(runId, persisted, snapshot, nestedPersisted, nestedSnapshot)
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_SNAPSHOT_PAIR_CONFLICT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `DurableAgent "${this.name}" found inconsistent outer and nested snapshots for run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }

    await this.#assertPublicAgentResumePreflight({
      requestContext,
      memory: options.memory,
      runId,
      snapshotMemoryInfo: { threadId, resourceId },
      actor: options.actor,
    });

    if (aborted) {
      // PF-1875: a run with processors is never recovered cold, so its cold callers get the same answer as before the
      // abort.
      if (workflowInput.hasProcessors) throw this.#processorStateUnrecoverableError(runId);
      throw this.abortedRunError(runId);
    }

    if (stableStringify(mergedVersions ?? {}) !== stableStringify(workflowInput.versions ?? {})) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_VERSION_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot recover run "${runId}" with different version selectors.`,
        details: { agentName: this.name, runId },
      });
    }
    const messageList = new MessageList({ threadId, resourceId });
    try {
      // The persisted input keeps messages memory already stores as refs.
      messageList.deserialize(
        await hydrateMessageListState(
          { getInitData: () => workflowInput, mastra: this.#mastra },
          workflowInput.messageListState,
        ),
      );
    } catch (cause) {
      throw new MastraError(
        {
          id: 'DURABLE_AGENT_RESUME_INVALID_MESSAGE_STATE',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.SYSTEM,
          text: `DurableAgent "${this.name}" could not restore messages for run "${runId}".`,
          details: { agentName: this.name, runId },
        },
        cause,
      );
    }

    const memoryConfig = workflowInput.state?.memoryConfig;
    const defaultOptionsPromise = this.#wrappedAgent.getDefaultOptions({ requestContext });
    const memoryPromise = this.#wrappedAgent.getMemory({ requestContext });
    const resolvedMemoryPromise = memoryPromise.then(value => ({ value }));
    const resolvedModelsPromise = this.#wrappedAgent.__resolveExecutionModels({ requestContext });
    const recoveredModelsPromise = resolvedModelsPromise.then(resolvedModels =>
      rebindRecoveredExecutionModels(workflowInput.modelList, resolvedModels),
    );
    const processorsPromise = resolvedMemoryPromise.then(resolvedMemory =>
      this.#wrappedAgent.__resolveExecutionProcessors(requestContext, resolvedMemory),
    );
    const recoverableProcessorsPromise = processorsPromise.then(processors => {
      // Framework-default error processors (the stability stack) are rebuilt
      // identically per request; configured and memory-contributed ones carry
      // request-local state (PF-1875).
      if (
        workflowInput.hasProcessors ||
        processors.inputProcessors.length > 0 ||
        processors.outputProcessors.length > 0 ||
        (processors.hasNonDefaultErrorProcessors ?? processors.hasConfiguredErrorProcessors)
      ) {
        throw this.#processorStateUnrecoverableError(runId);
      }
      return processors;
    });
    const [resolvedDefaultOptions, tools, recoveredModels, memory, workspace, processors] = await Promise.all([
      defaultOptionsPromise,
      Promise.all([
        defaultOptionsPromise,
        resolvedMemoryPromise,
        recoveredModelsPromise,
        recoverableProcessorsPromise,
      ]).then(([resolvedDefaultOptions, resolvedMemory, recoveredModels, processors]) =>
        this.#wrappedAgent.getToolsForExecution({
          threadId,
          resourceId,
          runId,
          requestContext,
          memoryConfig,
          autoResumeSuspendedTools: workflowInput.options?.autoResumeSuspendedTools,
          // Call-time client tools are persisted (schema only) so the
          // rebuilt surface can match the exact prepared tool fingerprint.
          clientTools: workflowInput.options?.clientTools as ToolsInput | undefined,
          agentId: this.id,
          agentName: this.name,
          resolvedDefaultOptions: resolvedDefaultOptions as AgentExecutionOptions<any>,
          resolvedMemory,
          resolvedModel: recoveredModels.model,
          resolvedInputProcessors: processors.configuredInputProcessors,
          processorMessages: messageList.get.all.db(),
        }),
      ),
      recoveredModelsPromise,
      memoryPromise,
      this.#wrappedAgent.getWorkspace({ requestContext }),
      recoverableProcessorsPromise,
    ]);
    const { model, modelList } = recoveredModels;
    const { inputProcessors, outputProcessors, errorProcessors } = processors;
    const suspendedToolCalls = this.#getDurableSuspendedToolCalls(snapshot, nestedSnapshot);
    if (suspendedToolCalls.hasLabelConflict) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_LABEL_CONFLICT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `DurableAgent "${this.name}" found conflicting persisted resume labels for run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }
    const missingToolNames = suspendedToolCalls.toolCalls
      .map(toolCall => toolCall.toolName)
      .filter((toolName): toolName is string => Boolean(toolName && !tools[toolName]));
    if (missingToolNames.length > 0) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_TOOL_NOT_FOUND',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot restore suspended run "${runId}" because its tool is no longer available.`,
        details: {
          agentName: this.name,
          runId,
          toolNames: [...new Set(missingToolNames)].join(', '),
        },
      });
    }
    if (
      stableStringify({
        memory: createRuntimeDependencyFingerprint(memory),
        workspace: createRuntimeDependencyFingerprint(workspace),
      }) !== stableStringify(workflowInput.runtimeBindings ?? {})
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_RUNTIME_BINDING_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot recover run "${runId}" because its runtime services changed.`,
        details: { agentName: this.name, runId },
      });
    }
    if (stableStringify(serializeToolsMetadata(tools)) !== stableStringify(workflowInput.toolsMetadata)) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_TOOL_BINDING_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot recover run "${runId}" because its resolved tools changed.`,
        details: { agentName: this.name, runId },
      });
    }
    if (
      stableStringify(serializeModelConfig(model as MastraLanguageModel)) !== stableStringify(workflowInput.modelConfig)
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_MODEL_BINDING_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot recover run "${runId}" because its resolved model changed.`,
        details: { agentName: this.name, runId },
      });
    }
    if (
      stableStringify(modelList ? serializeModelList(modelList) : undefined) !==
      stableStringify(workflowInput.modelList)
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_MODEL_BINDING_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot recover run "${runId}" because its resolved model list changed.`,
        details: { agentName: this.name, runId },
      });
    }
    const saveQueueManager = memory
      ? new SaveQueueManager({
          logger: this.#mastra?.getLogger(),
          memory,
          onSaved: recordRunSavedMessages(runId, workflowInput.runtimeBindingId),
        })
      : undefined;
    const registryEntry: RunRegistryEntry = {
      returnScorerData: workflowInput.options?.returnScorerData,
      runtimeBindingId: workflowInput.runtimeBindingId ?? crypto.randomUUID(),
      agentId: this.id,
      threadId,
      resourceId,
      tools,
      // Rebuilt for this request, so a later warm resume can refresh them.
      requestTools: tools,
      model: model as MastraLanguageModel,
      modelList,
      memory,
      saveQueueManager,
      workspace,
      requestContext: snapshotAgentExecutionValue(requestContext),
      versions: workflowInput.versions ? structuredClone(workflowInput.versions) : undefined,
      inputProcessors,
      llmRequestInputProcessors: [],
      outputProcessors,
      errorProcessors,
      processorStates: new Map(),
      ...(workflowInput.signalsStored
        ? {}
        : { drainPendingSignals: (scope?: 'pending' | 'pre-run') => this.__getDrainPendingSignals()(runId, scope) }),
      subscribePendingSignals: (listener: () => void) => this.__getSubscribePendingSignals()(runId, listener),
      backgroundTaskManager: this.#mastra?.backgroundTaskManager,
      backgroundTasksConfig: this.#wrappedAgent.getBackgroundTasksConfig(),
      messageList,
      cleanup: () => {},
    };
    this.#coordinateRegistryCleanup(runId, registryEntry);
    this.#assertNoRegistryCollision(runId);
    this.executionRunRegistry.registerWithMessageList(runId, registryEntry, messageList, { threadId, resourceId });
    registerGlobalRunRegistryEntry(runId, registryEntry, this.#mastra);
    return {
      requestContext,
      defaultOptions: resolvedDefaultOptions as unknown as AgentExecutionOptions<TOutput>,
      resolvedMemory: { value: memory },
      scopes: persistedScopes as string[] | undefined,
      snapshot: snapshot as WorkflowRunState,
    };
  }

  // ===========================================================================
  // Public API
  // ===========================================================================

  /** List this durable agent's suspended runs from durable workflow storage. */
  override async listSuspendedRuns(options: AgentListSuspendedRunsOptions = {}): Promise<AgentListSuspendedRunsResult> {
    options = snapshotAgentExecutionOptions(options, [
      'threadId',
      'resourceId',
      'requestContext',
      'fromDate',
      'toDate',
      'perPage',
      'page',
    ]);
    const { threadId, resourceId, requestContext, fromDate, toDate, perPage, page } = options;
    if (perPage !== undefined && (!Number.isInteger(perPage) || perPage <= 0)) {
      throw new MastraError({
        id: 'DURABLE_AGENT_LIST_SUSPENDED_RUNS_INVALID_PER_PAGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" listSuspendedRuns() requires perPage to be a positive integer.`,
        details: { agentName: this.name, perPage },
      });
    }
    if (page !== undefined && (!Number.isInteger(page) || page < 0)) {
      throw new MastraError({
        id: 'DURABLE_AGENT_LIST_SUSPENDED_RUNS_INVALID_PAGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" listSuspendedRuns() requires page to be a non-negative integer.`,
        details: { agentName: this.name, page },
      });
    }

    const hasFga = Boolean(this.#mastra?.getServer()?.fga);
    const contextResourceId = requestContext?.get(MASTRA_RESOURCE_ID_KEY);
    const contextThreadId = requestContext?.get(MASTRA_THREAD_ID_KEY);
    if (hasFga && (typeof contextResourceId !== 'string' || contextResourceId.trim().length === 0)) {
      throw new MastraError({
        id: 'AGENT_LIST_SUSPENDED_RUNS_OWNER_UNVERIFIED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" listSuspendedRuns() requires a verified resource id.`,
        details: { agentName: this.name },
      });
    }
    if (typeof contextResourceId === 'string' && resourceId && contextResourceId !== resourceId) {
      throw new MastraError({
        id: 'AGENT_LIST_SUSPENDED_RUNS_OWNER_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" listSuspendedRuns() cannot list a different resource.`,
        details: { agentName: this.name },
      });
    }
    if (typeof contextThreadId === 'string' && threadId && contextThreadId !== threadId) {
      throw new MastraError({
        id: 'AGENT_LIST_SUSPENDED_RUNS_THREAD_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" listSuspendedRuns() cannot list a different thread.`,
        details: { agentName: this.name },
      });
    }
    const scopedResourceId =
      typeof contextResourceId === 'string' && contextResourceId.trim().length > 0 ? contextResourceId : resourceId;
    const scopedThreadId =
      typeof contextThreadId === 'string' && contextThreadId.trim().length > 0 ? contextThreadId : threadId;
    await this.#assertPublicAgentResumePreflight({
      requestContext,
      memory: scopedResourceId && scopedThreadId ? { resource: scopedResourceId, thread: scopedThreadId } : undefined,
      runId: 'list-suspended-runs',
    });

    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    if (!workflowsStore) {
      throw new MastraError({
        id: 'AGENT_LIST_SUSPENDED_RUNS_NO_STORAGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" listSuspendedRuns() requires workflow storage.`,
        details: { agentName: this.name },
      });
    }

    const [{ runs }, { runs: nestedRuns }] = await Promise.all([
      workflowsStore.listWorkflowRuns({
        workflowName: 'durable-agentic-loop',
        status: 'suspended',
        resourceId: scopedResourceId,
        fromDate,
        toDate,
        perPage: false,
      }),
      workflowsStore.listWorkflowRuns({
        workflowName: DurableStepIds.AGENTIC_EXECUTION,
        status: 'suspended',
        resourceId: scopedResourceId,
        perPage: false,
      }),
    ]);
    // listWorkflowRuns returns rows across storage v1 and v2; deduplicate per runId
    // using the exact same precedence as getWorkflowRunById / findWorkflowRunById
    // (strictly newer createdAt wins; on equal createdAt, storageVersion 2 wins over 1;
    // any remaining equal-timestamp tie without distinct storageVersion fails closed).
    type ListedWorkflowRun = (typeof runs)[number];
    const timestampOf = (run: ListedWorkflowRun): number => {
      const value = new Date(run.createdAt).getTime();
      return Number.isFinite(value) ? value : Number.NEGATIVE_INFINITY;
    };
    const versionOf = (run: ListedWorkflowRun): number | undefined => {
      const version = (run as { storageVersion?: unknown }).storageVersion;
      return typeof version === 'number' ? version : undefined;
    };
    const selectAuthoritativeRuns = (candidates: ListedWorkflowRun[]) => {
      const selected = new Map<string, ListedWorkflowRun>();
      const ambiguous = new Set<string>();
      for (const candidate of candidates) {
        const existing = selected.get(candidate.runId);
        if (!existing) {
          selected.set(candidate.runId, candidate);
          continue;
        }
        const candidateTime = timestampOf(candidate);
        const existingTime = timestampOf(existing);
        if (candidateTime > existingTime) {
          selected.set(candidate.runId, candidate);
          ambiguous.delete(candidate.runId);
          continue;
        }
        if (candidateTime < existingTime) continue;
        // Equal createdAt: match findWorkflowRunById (v2 wins over v1) when versions differ;
        // otherwise fail closed so discovery never disagrees with direct lookup.
        const candidateVersion = versionOf(candidate) ?? 1;
        const existingVersion = versionOf(existing) ?? 1;
        if (candidateVersion > existingVersion) {
          selected.set(candidate.runId, candidate);
          ambiguous.delete(candidate.runId);
        } else if (candidateVersion === existingVersion) {
          ambiguous.add(candidate.runId);
        }
      }
      for (const runId of ambiguous) selected.delete(runId);
      return { selected, ambiguous };
    };

    const { selected: authoritativeOuterRuns } = selectAuthoritativeRuns(runs);
    const { selected: nestedRunsById, ambiguous: ambiguousNestedRunIds } = selectAuthoritativeRuns(nestedRuns);
    const seenOuterRunIds = new Set<string>();
    const matchedRuns: AgentListSuspendedRunsResult['runs'] = [];
    for (const listedRun of runs) {
      if (seenOuterRunIds.has(listedRun.runId)) continue;
      seenOuterRunIds.add(listedRun.runId);
      const candidateOuter = authoritativeOuterRuns.get(listedRun.runId);
      if (!candidateOuter) continue;
      // Scoped storage filters (resourceId, status, date) can hide a newer or
      // equal-timestamp authoritative row in the other storage version (e.g. a
      // conflicting resourceId or terminal status). Revalidate every candidate
      // through authoritative direct lookup so discovery agrees with resume().
      let run: ListedWorkflowRun | null = candidateOuter;
      if (typeof workflowsStore.getWorkflowRunById === 'function') {
        try {
          run = await workflowsStore.getWorkflowRunById({
            workflowName: 'durable-agentic-loop',
            runId: candidateOuter.runId,
          });
        } catch (cause) {
          if (cause instanceof SyntaxError) continue;
          throw cause;
        }
      }
      if (!run) continue;
      const outerCreatedAt = new Date(run.createdAt).getTime();
      if (fromDate !== undefined && (!Number.isFinite(outerCreatedAt) || outerCreatedAt < fromDate.getTime())) continue;
      if (toDate !== undefined && (!Number.isFinite(outerCreatedAt) || outerCreatedAt > toDate.getTime())) continue;
      let snapshot: any = run.snapshot;
      if (typeof snapshot === 'string') {
        try {
          snapshot = JSON.parse(snapshot);
        } catch {
          continue;
        }
      }
      if (snapshot?.status !== 'suspended') continue;
      const input = this.#getDurableWorkflowInput(snapshot);
      if (!input || input.agentId !== this.id) continue;

      const memoryInfo = input.messageListState?.memoryInfo ?? undefined;
      const threadIds = [input.state?.threadId, memoryInfo?.threadId].filter(
        (value): value is string => typeof value === 'string' && value.length > 0,
      );
      const resourceIds = [run.resourceId, input.state?.resourceId, memoryInfo?.resourceId].filter(
        (value): value is string => typeof value === 'string' && value.length > 0,
      );
      if (new Set(threadIds).size > 1 || new Set(resourceIds).size > 1) continue;
      const runThreadId = threadIds[0];
      const runResourceId = resourceIds[0];
      if (scopedThreadId && scopedThreadId !== runThreadId) continue;
      if (scopedResourceId && scopedResourceId !== runResourceId) continue;

      // The owned nested id recorded on the outer snapshot is authoritative:
      // when present, select that row exclusively so a stale same-parent-ID
      // row can neither satisfy nor reject the pair check below. The
      // same-parent-ID row applies only to the legacy/default case without
      // owned metadata. A missing or malformed owned row skips this run.
      const nestedRunId = this.#resolveNestedExecutionRunId(run.runId, snapshot);
      const effectiveNestedRunId = nestedRunId ?? run.runId;
      if (ambiguousNestedRunIds.has(effectiveNestedRunId)) continue;
      let nestedRun: ListedWorkflowRun | null | undefined = nestedRunsById.get(effectiveNestedRunId);
      if (typeof workflowsStore.getWorkflowRunById === 'function') {
        try {
          nestedRun = await workflowsStore.getWorkflowRunById({
            workflowName: DurableStepIds.AGENTIC_EXECUTION,
            runId: effectiveNestedRunId,
          });
        } catch (cause) {
          if (cause instanceof SyntaxError) continue;
          throw cause;
        }
      }
      let nestedSnapshot: any = nestedRun?.snapshot;
      if (typeof nestedSnapshot === 'string') {
        try {
          nestedSnapshot = JSON.parse(nestedSnapshot);
        } catch {
          continue;
        }
      }
      if (!this.#durableSnapshotPairIsConsistent(run.runId, run, snapshot, nestedRun ?? undefined, nestedSnapshot)) {
        continue;
      }

      matchedRuns.push({
        runId: run.runId,
        status: 'suspended',
        workflowName: 'durable-agentic-loop',
        threadId: runThreadId,
        resourceId: runResourceId,
        suspendedAt: run.updatedAt,
        toolCalls: this.#getDurableSuspendedToolCalls(snapshot, nestedSnapshot).toolCalls,
      });
    }

    const total = matchedRuns.length;
    const paginatedRuns =
      perPage !== undefined && page !== undefined
        ? matchedRuns.slice(page * perPage, (page + 1) * perPage)
        : matchedRuns;
    return { runs: paginatedRuns, total };
  }

  /** Preserve caller IDs exactly, but retry the vanishingly rare generated-ID collision. */
  #allocateRunId(requestedRunId?: string): string {
    if (requestedRunId !== undefined) {
      if (this.executionRunRegistry.has(requestedRunId) || globalRunRegistry.has(requestedRunId)) {
        throw new Error(
          `Durable run ${requestedRunId} is already active. Refusing to replace its runtime dependencies.`,
        );
      }
      return requestedRunId;
    }

    for (let attempt = 0; attempt < 32; attempt++) {
      const candidate = crypto.randomUUID();
      if (!this.executionRunRegistry.has(candidate) && !globalRunRegistry.has(candidate)) return candidate;
    }

    throw new Error('Unable to allocate a unique durable run identifier after 32 attempts.');
  }

  // ===========================================================================
  // Public API
  // ===========================================================================

  /**
   * Stream a response from the agent using durable execution.
   */
  // @ts-expect-error - Intentionally different signature for durable execution
  async stream(
    messages: MessageListInput,
    options?: DurableAgentStreamOptions<TOutput>,
  ): Promise<DurableAgentStreamResult<TOutput>> {
    messages = snapshotAgentExecutionValue(messages);
    options = options
      ? snapshotAgentExecutionOptions(options, ['runId', 'requestContext', 'memory', 'versions'])
      : undefined;
    const idleLoopHandoff = (
      options as
        | (DurableAgentStreamOptions<TOutput> & {
            [DURABLE_STREAM_UNTIL_IDLE_HANDOFF]?: DurableStreamUntilIdleHandoff<TOutput>;
          })
        | undefined
    )?.[DURABLE_STREAM_UNTIL_IDLE_HANDOFF];
    if (options && idleLoopHandoff) {
      const { [DURABLE_STREAM_UNTIL_IDLE_HANDOFF]: _idleLoopHandoff, ...publicOptions } =
        options as DurableAgentStreamOptions<TOutput> & {
          [DURABLE_STREAM_UNTIL_IDLE_HANDOFF]?: DurableStreamUntilIdleHandoff<TOutput>;
        };
      options = publicOptions;
    }

    // Delegate to the idle-loop wrapper when `untilIdle` is set.
    // Strip `untilIdle` before passing to the wrapper so its internal
    // agent.stream() call doesn't recurse.
    if (options?.untilIdle) {
      const { untilIdle, ...rest } = options;
      const maxIdleMs = typeof untilIdle === 'object' ? untilIdle.maxIdleMs : undefined;
      let preflightedDefaultOptions: AgentExecutionOptions<TOutput> | undefined;
      if (this.requestContextSchema || this.#mastra?.getServer()?.fga) {
        // Resolve dynamic defaults exactly once per public call and preflight
        // with the merged options, so the effective default actor (and any
        // defaults-provided context) is what gets authorized. The resolved
        // defaults are handed to the idle wrapper so they are never
        // re-resolved for the inner stream segments.
        preflightedDefaultOptions = (await this.getDefaultOptions({
          requestContext: rest.requestContext,
        })) as AgentExecutionOptions<TOutput>;
        const resolvedOptions = mergeAgentExecutionOptions(
          preflightedDefaultOptions as Record<string, any>,
          rest as Record<string, any>,
        ) as AgentExecutionOptions<TOutput>;
        // Actor is a per-call trust signal: an explicit value replaces the
        // default actor as a whole rather than field-merging with it.
        if (rest.actor !== undefined) resolvedOptions.actor = rest.actor;
        await this.#assertPublicAgentResumePreflight({
          requestContext: resolvedOptions.requestContext,
          memory: resolvedOptions.memory,
          runId: rest.runId,
          actor: resolvedOptions.actor,
        });
      }
      return runDurableStreamUntilIdle<TOutput>(
        this as unknown as DurableAgent<any, any, TOutput>,
        messages,
        { ...rest, maxIdleMs },
        {
          activeStreams: this.activeStreamUntilIdle,
          bgManager: this.#mastra?.backgroundTaskManager,
          prepareContinuation:
            this.requestContextSchema || this.#mastra?.getServer()?.fga
              ? async resolvedOptions => {
                  await this.#assertPublicAgentResumePreflight({
                    requestContext: resolvedOptions.requestContext,
                    memory: resolvedOptions.memory,
                    actor: resolvedOptions.actor,
                  });
                  return resolvedOptions;
                }
              : undefined,
        },
        preflightedDefaultOptions,
      );
    }

    // Upstream #28030: reject invalid call-time timeout settings before the run is claimed.
    // Preparation validates the merged (defaults + call) settings again.
    validateModelTimeoutSettings(options?.modelSettings?.timeout);
    const allocatedRunId = options?.runId ?? this.#allocateRunId();
    // A run started from another run's context reads its own model and pins, not that run's.
    if (options?.requestContext) {
      const ownRequestContext = controllerRunRequestContext(options.requestContext, allocatedRunId);
      if (ownRequestContext !== options.requestContext) {
        options = {
          ...options,
          requestContext: ownRequestContext as typeof options.requestContext,
        };
      }
    }
    let releaseRunIdReservation: (() => void) | undefined;
    let reusedPreparedExecution = false;
    let preparation: PreparationResult<TOutput> | undefined;
    // Upstream #23734: the run is claimed (execution fence) before it is
    // prepared, so a run that is already executing fails before any span or
    // memory write is made for this call. The claim is taken after the public
    // preflight and run-ID reservation below, never before authorization.
    let executionFence: ExecutionFence | undefined;
    let startReservation: ThreadStartReservation | undefined;
    const claimRequestContext = options?.requestContext ?? new RequestContext();
    let releaseRunIdDeferred = false;
    try {
      const prepared = this.#preparedExecutions.get(allocatedRunId)?.preparation;
      if (prepared) {
        const snapshotMemoryInfo = { threadId: prepared.threadId, resourceId: prepared.resourceId };
        await this.#assertPublicAgentResumePreflight({
          requestContext: options?.requestContext,
          memory: options?.memory,
          runId: allocatedRunId,
          snapshotMemoryInfo,
          actor: options?.actor,
        });
        const requestFingerprint = this.#preparedRequestFingerprint(messages, options);
        const matchedPreparation = this.#getPreparedExecution(allocatedRunId, requestFingerprint);
        if (!matchedPreparation) this.#throwRunIdConflict(allocatedRunId);
        preparation = matchedPreparation;
        releaseRunIdReservation = await this.#reserveRunId(allocatedRunId, {
          agentId: preparation.registryEntry.agentId,
          threadId: preparation.threadId,
          resourceId: preparation.resourceId,
        });
        await this.#assertPublicAgentResumePreflight({
          requestContext: options?.requestContext,
          memory: options?.memory,
          runId: allocatedRunId,
          snapshotMemoryInfo,
          actor: options?.actor,
        });
        if (this.#getPreparedExecution(allocatedRunId, requestFingerprint) !== preparation) {
          this.#throwRunIdConflict(allocatedRunId);
        }
        executionFence = await this.#claimExecution(
          allocatedRunId,
          'acquire',
          preparation.registryEntry.requestContext ?? claimRequestContext,
          undefined,
          { value: preparation.registryEntry.memory },
        );
        startReservation = await this.#reserveStartThread(
          {
            runId: allocatedRunId,
            threadId: preparation.threadId,
            resourceId: preparation.resourceId,
            memory: preparation.memoryOptions,
            requestContext: preparation.registryEntry.requestContext ?? claimRequestContext,
          },
          options,
        );
        // The preparation can be cleaned up while its run waits for the thread.
        if (this.#preparedExecutions.get(allocatedRunId)?.preparation !== preparation) {
          this.#throwRunIdConflict(allocatedRunId);
        }
        if (
          startReservation.holdsThread &&
          this.__usesSharedRunLog() &&
          !(startReservation.isAborted?.() || agentThreadStreamRuntime.isRunAborted(allocatedRunId, this.getPubSub()))
        ) {
          await this.#attachSignalsStore(preparation, startReservation, executionFence);
        }
        reusedPreparedExecution = true;
      } else {
        if (options?.runId !== undefined) {
          await this.#assertPublicAgentResumePreflight({
            requestContext: options.requestContext,
            memory: options.memory,
            runId: allocatedRunId,
            actor: options.actor,
          });
          releaseRunIdReservation = await this.#reserveRunId(allocatedRunId);
        }
        // Upstream #28030: invalid default timeouts fail before the run is claimed. The
        // defaults are resolved once here and handed to preparation (fork: one resolution).
        const defaultsForClaim = await this.#resolveDefaultsBeforeClaim(options, idleLoopHandoff?.defaultOptions);
        // The memory store is covered before preparation opens the signal marker
        // (and after preparation if no signal store was opened), keeping one
        // memory resolution per public call.
        executionFence = await this.#claimExecution(allocatedRunId, 'acquire');
        let coveredSignalStore: MemoryStorage | undefined;
        preparation = await prepareForDurableExecution<TOutput>({
          agent: this.#wrappedAgent as Agent<string, any, TOutput>,
          signalAgent: this,
          messages,
          options: options as AgentExecutionOptions<TOutput>,
          resolvedDefaultOptions: defaultsForClaim,
          resolvedMemory: idleLoopHandoff?.resolvedMemory,
          reserveThread: async target => {
            startReservation = await this.#reserveStartThread(target, options);
            return { signalsStored: startReservation.holdsThread && this.__usesSharedRunLog() };
          },
          beginPreparationWrite: () =>
            startReservation?.beginWrite
              ? startReservation.beginWrite()
              : agentThreadStreamRuntime.beginPreparationWrite(allocatedRunId, this.getPubSub()),
          onPreparationAbortCleanup: cleanup => startReservation?.onAbortCleanup?.(cleanup),
          beforeSetSignalRun: async store => {
            await this.#coverResolvedMemoryStore(executionFence!, store);
            coveredSignalStore = store;
          },
          executionFence,
          isAborted: () =>
            Boolean(startReservation?.isAborted?.()) ||
            agentThreadStreamRuntime.isRunAborted(allocatedRunId, this.getPubSub()),
          durableRequestContextKeys: this.#durableRequestContextKeys,
          runId: allocatedRunId,
          requestContext: options?.requestContext,
          logger: this.logger,
          mastra: this.#mastra,
          durableAgentId: this.id,
          durableAgentName: this.name,
        });
        preparation.workflowInput.runtimeResolution = 'registry-required';
        if (!coveredSignalStore) {
          await this.#coverMemory(
            executionFence,
            preparation.registryEntry.requestContext ?? claimRequestContext,
            false,
            { value: preparation.registryEntry.memory },
          );
        }
      }
    } catch (error) {
      await this.#closeUnstartedSignalRunGuarded(
        preparation?.registryEntry.pendingSignalsStore,
        allocatedRunId,
        startReservation,
        executionFence,
      );
      startReservation?.release?.();
      startReservation?.finish?.();
      // The run never started: drop its owner record rather than leave it behind.
      // If an abort-triggered marker close is still in flight, keep the execution claim
      // and run-id reservation held until that close finishes and settle both before the
      // thread reservation releases.
      const releaseRunId = releaseRunIdReservation;
      const fenceToSettle = executionFence;
      const deferred = startReservation?.deferAfterPendingWrites?.(async () => {
        try {
          await fenceToSettle?.settle(async () => {});
        } finally {
          releaseRunId?.();
        }
      });
      if (deferred) {
        releaseRunIdDeferred = true;
      } else {
        await executionFence?.settle(async () => {});
      }
      throw error;
    } finally {
      if (!releaseRunIdDeferred) {
        releaseRunIdReservation?.();
      }
    }

    if (!preparation || !executionFence) throw new Error('Durable execution preparation did not complete.');
    const { runId, messageId, workflowInput, registryEntry, messageList, threadId, resourceId } = preparation;
    // Set after preparation so request-context schema validation never sees it.
    setExecutionClaim(registryEntry.requestContext ?? claimRequestContext, runId, executionFence.claim);
    registryEntry.executionFence = executionFence;
    this.#deadlineSaveInputs.set(executionFence, { input: workflowInput, entry: registryEntry });

    // 1b. Install the abort controller for this run. The controller is owned
    // by this DurableAgent instance; the result's abort() method flips it,
    // and the durable LLM-execution step reads `abortSignal` off the registry
    // to thread it into the model call + abort short-circuits. If the caller
    // also supplied an external signal, forward its abort to the internal
    // controller so either source can cancel the run.
    const { controller: abortController, detach: detachExternalAbort } = createRunAbortController(options?.abortSignal);
    let streamWorkflowOwnsDetach = false;
    let streamCleanup: (() => void) | undefined;
    let detachCreatedStream: (() => void) | undefined;
    let releaseStartupState: (() => void) | undefined;
    let cleanedUp = false;
    try {
      if (startReservation?.isAborted?.() || agentThreadStreamRuntime.isRunAborted(runId, this.getPubSub())) {
        abortController.abort();
      }
      this.#installAbortWithTotalTimeout(registryEntry, abortController, executionFence, detachExternalAbort);
      const readLocalRequest = createLocalRequestReader(runId, registryEntry, this.#mastra);
      const callbacks = resolveStreamCallbacks(options, preparation.defaultOptions);

      // 2. Register one exact non-serializable capability in both registries.
      if (reusedPreparedExecution) {
        this.#consumePreparedExecution(runId);
      } else {
        registryEntry.agentId = this.id;
        registryEntry.messageList = messageList;
        this.#coordinateRegistryCleanup(runId, registryEntry);
        registerGlobalRunRegistryEntry(runId, registryEntry, this.#mastra);
        this.executionRunRegistry.registerWithMessageList(runId, registryEntry, messageList, { threadId, resourceId });
      }
      const runtimeBindingId = registryEntry.runtimeBindingId;
      // The stream segment that currently owns this run id's shared state; a
      // later resume() segment of the same execution takes it over.
      const segment = Symbol(runId);
      this.#segmentOwner.set(runId, segment);
      let autoCleanupTimer: ReturnType<typeof setTimeout> | null = null;

      // Registry teardown stays keyed to the runtime binding observed when this
      // handle was created (a reused runId must never have a newer execution's
      // entry removed by an older observer) and to this segment (a deferred
      // cleanup must not tear down a newer resume() segment of the same run).
      // The topic stays when the run's latest execution here lost the run:
      // whoever took it over, in any process, writes to it.
      // A handle releases the bound run while its own segment owns it. Once a
      // later resume() segment of the same execution has taken the run over, this
      // stale handle must never tear the run down while that segment executes
      // (PF-5928; the class of bug the fork's lifecycle generations prevent).
      const releaseOwnedRunState = (explicit = false) => {
        const owner = this.#segmentOwner.get(runId);
        if (owner !== segment) {
          // Stale handle. A deferred teardown always defers to the owning segment.
          // The caller's explicit cleanup() may still release the execution this
          // handle started (resumeStream()/approveToolCall() hand back no cleanup of
          // their own), but only after the owning segment's execution has settled
          // and only if no newer segment took the run over meanwhile -- never while
          // a resumed segment is executing.
          if (!explicit || owner === undefined || !runtimeBindingId) return;
          // A successor reused the run id: it owns the id now, and this handle's
          // execution was already released (PF-5928).
          if (isRunIdReboundFrom(runId, runtimeBindingId, this.#mastra)) return;
          const ownerExecution = getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra)?.workflowExecution;
          void Promise.resolve(ownerExecution)
            .catch(() => {})
            .finally(() => {
              if (this.#segmentOwner.get(runId) !== owner) return;
              this.#segmentOwner.delete(runId);
              this.#cleanupBoundRun(runId, runtimeBindingId, {
                // Upstream #27941 / COR-1560: an execution that settled its own deadline still owns
                // its topics, while an unverified reader cannot clear shared lifecycle state.
                keepTopic:
                  this.#unverifiedReaderFences.has(executionFence) ||
                  (registryEntry.executionFence ? !registryEntry.executionFence.ownsRunTopics() : false),
                expectedEntry: registryEntry,
              });
            });
          return;
        }
        this.#segmentOwner.delete(runId);
        if (runtimeBindingId) {
          this.#cleanupBoundRun(runId, runtimeBindingId, {
            // Upstream #27941 / COR-1560: an execution that settled its own deadline still owns
            // its topics, while an unverified reader cannot clear shared lifecycle state.
            keepTopic:
              this.#unverifiedReaderFences.has(executionFence) ||
              (registryEntry.executionFence ? !registryEntry.executionFence.ownsRunTopics() : false),
            expectedEntry: registryEntry,
          });
        }
      };
      releaseStartupState = () => releaseOwnedRunState();
      await this.clearAbortOfReleasedRun(runId, registryEntry);
      await this.#attachStreamPublisher(runId, { threadId, resourceId });

      // Single cleanup path for the auto-cleanup timer. Revokes continuation
      // before unsubscribing the pubsub reader, then tears down the registry
      // entries and pubsub topic this execution still owns. Idempotent via
      // `cleanedUp`.
      const performCleanup = () => {
        if (autoCleanupTimer) {
          clearTimeout(autoCleanupTimer);
          autoCleanupTimer = null;
        }
        if (cleanedUp) return;

        agentThreadStreamRuntime.closeRunContinuation(output, this.getPubSub());
        streamCleanup?.();
        releaseOwnedRunState();
        cleanedUp = true;
      };

      // Schedule automatic registry cleanup after stream ends
      const scheduleAutoCleanup = () => {
        if (autoCleanupTimer || cleanedUp || this.cleanupTimeoutMs === 0) return;
        autoCleanupTimer = this.#scheduleReaderCleanup(executionFence, performCleanup) ?? null;
      };

      // Whether this caller's stream closes at the suspension boundary. Defaults
      // to false (stream stays open for a same-reader resume). The same value
      // gates the `across-suspension` continuation so the two cannot drift.
      const closeOnSuspend = options?.closeOnSuspend ?? false;
      const closeOnPersistedSuspend = closeOnSuspend && this.suspendPersistedOnReturn;

      // 3. Create the durable agent stream (subscribes to pubsub)
      const {
        output,
        cleanup: createdStreamCleanup,
        detach: detachStream,
        waitForEventDelivery,
        ready,
      } = createDurableAgentStream<TOutput>({
        agent: this.#wrappedAgent as Agent<any, any, any, any>,
        pubsub: this.pubsub,
        runId,
        minGeneration: executionFence.generation,
        onTerminalEvent: this.#owningReaderTerminal(runId, executionFence),
        messageId,
        model: {
          modelId: workflowInput.modelConfig.modelId,
          provider: workflowInput.modelConfig.provider,
          version: 'v3',
        },
        threadId,
        resourceId,
        readLocalRequest,
        messageListFollowsStream: () => !this.executesStepsLocally,
        onChunk: callbacks.onChunk,
        experimentalTransform: options?.experimentalTransform,
        onStepFinish: callbacks.onStepFinish,
        onFinish: callbacks.onFinish,
        onStreamFinished: scheduleAutoCleanup,
        onError: async error => {
          await callbacks.onError?.(error);
          scheduleAutoCleanup();
        },
        onSuspended: callbacks.onSuspended,
        onAbort: async data => {
          try {
            await callbacks.onAbort?.(data);
          } finally {
            scheduleAutoCleanup();
          }
        },
        // onIterationComplete is NOT forwarded here — the dowhile predicate
        // now calls it in-process from globalRunRegistry and honors its return
        // value ({ continue, feedback }). The pubsub ITERATION_COMPLETE event
        // still fires for external observability subscribers.
        // When the engine reports the persisted suspension, the stream is closed
        // after executeWorkflow() returns (below) rather than on the SUSPENDED
        // event, which is published before the snapshot is saved.
        closeOnSuspend: closeOnSuspend && !closeOnPersistedSuspend,
        hideSignals: options?.hideSignals,
        structuredOutput: registryEntry.structuredOutput as any,
        outputProcessors: registryEntry.outputProcessors,
        processorStates: registryEntry.processorStates,
        requestContext: registryEntry.requestContext,
        returnScorerData: workflowInput.options.returnScorerData,
        tracingContext: registryEntry.agentSpan ? { currentSpan: registryEntry.agentSpan } : undefined,
        messageList,
      });
      // Observe `ready` immediately so a subscription failure while awaiting thread registration
      // never surfaces as an unhandled promise rejection; `workflowExecution` still awaits `ready`.
      void Promise.resolve(ready).catch(() => {});
      streamCleanup = createdStreamCleanup;
      detachCreatedStream = detachStream;

      // 4. Register the output handle on the thread the run holds since before its preparation. This gives durable
      // streams the same one-run-per-thread admission invariant as regular Agent.stream(), including the explicit
      // fresh-turn handoff from a retained suspended run.
      const producedThreadStream = this.#producesThreadStream(workflowInput.options?.callOutputProcessors === true);
      const { threadRegistration } = await this.#registerRunOnThread({
        output,
        options,
        preparation,
        startReservation,
        executionFence,
        producedThreadStream,
        continuation: closeOnSuspend ? undefined : 'across-suspension',
        terminateReader: () => {
          detachStream();
          if (this.#segmentOwner.get(runId) === segment) this.#segmentOwner.delete(runId);
          if (runtimeBindingId) {
            this.#cleanupBoundRun(runId, runtimeBindingId, {
              keepTopic: true,
              expectedEntry: registryEntry,
            });
          }
        },
      });
      // Await thread registration (including `refuseWithoutLease` checks) before launching
      // `workflowExecution`, so a refused start rolls back cleanly without emitting a
      // run-level ERROR event or leaking registries / signalRunId.
      const registered = await threadRegistration;
      startReservation?.finish?.();

      // 4b. Wait for the durable subscription to be ready, then execute the
      // workflow. Registration has already landed so thread subscribers cannot miss
      // an immediately emitted start/tool event. The whole segment runs under
      // the execution fence so its writes carry this execution's claim.
      const workflowExecution = executionFence.run(() =>
        Promise.resolve(ready)
          .then(async () => {
            const registeredStream =
              registered && typeof registered === 'object' && 'streamId' in registered ? registered : undefined;
            this.#setClaimThreadStream(
              registryEntry.requestContext,
              runId,
              executionFence,
              registeredStream,
              producedThreadStream,
            );
            if (await this.#redeliverDeadlineError(registryEntry, executionFence)) return;
            // Emit 'start' chunk before the workflow begins (matches regular agent's stream.ts).
            // Only the initial stream() path emits 'start'; resume() does not.
            const startChunk = {
              type: 'start' as const,
              runId,
              from: ChunkFrom.AGENT,
              payload: { id: workflowInput.agentId, messageId },
            };
            await this.#publishProducedStart(registryEntry.requestContext, runId, executionFence, startChunk);
            await emitChunkEvent(fencePubSub(this.pubsub, executionFence), runId, startChunk);
            if (this.__getGoalConfig()) {
              await beginGoalActivity({
                mastra: this.#mastra,
                agentId: workflowInput.agentId,
                resourceId,
                threadId,
                runId,
                requestContext: registryEntry.requestContext,
              });
            }
            let result: { status?: string } | void;
            try {
              await this.#storedStartSignalsSettled(registryEntry);
              await this.persistInitialInput(runId, workflowInput);
              result = await this.executeWorkflow(runId, workflowInput);
            } catch (error) {
              await this.discardRestartableStart(runId, workflowInput.agentId);
              throw error;
            } finally {
              this.releaseRestartableStart(runId);
              await stopGoalActivity({ agentId: workflowInput.agentId, runId });
            }
            if (closeOnPersistedSuspend && result?.status === 'suspended') {
              // The workflow result is the persisted suspension boundary. Deliver
              // buffered events (including onSuspended) before closing the stream.
              await this.pubsub.flush();
              await waitForEventDelivery();
              detachStream();
            }
          })
          .catch(error =>
            this.settleExecution(runId, executionFence, {
              error: this.workflowExecutionError(error, 'Workflow execution failed'),
            }),
          )
          .finally(detachExternalAbort),
      );
      streamWorkflowOwnsDetach = true;
      // Track the execution on the exact entry this call registered so a
      // graceful shutdown awaits it without resolving a reusable run ID again.
      registryEntry.workflowExecution = workflowExecution;

      // 5. Create cleanup function (cancels auto-cleanup timer if called).
      // A cleanup() that arrives before the output settles waits for the run's
      // terminal event, including an error event still being published in the
      // background. Tearing down the reader first would drop it, leaving the
      // output unsettled and the thread busy forever (#25974).
      const releaseHandle = () => {
        if (cleanedUp) return;
        streamCleanup?.();
        releaseOwnedRunState(true);
        cleanedUp = true;
      };
      const cleanup = () => {
        if (autoCleanupTimer) {
          clearTimeout(autoCleanupTimer);
          autoCleanupTimer = null;
        }
        if (cleanedUp) return;
        if (output.status !== 'running') return releaseHandle();
        // Upstream #27941: a deadline settlement releases the handle without waiting on a hung tool,
        // and so does an execution that lost the run. A normal owned settlement precedes the
        // workflow's own trailing steps (mapping, scorers), so keep waiting for the execution then
        // (fork): releasing early lets those steps reseed the released run id.
        void Promise.race([
          workflowExecution,
          executionFence.whenSettled.then(() =>
            executionFence.deadlineError !== undefined || executionFence.isLost() ? undefined : workflowExecution,
          ),
        ])
          .then(() => this.pubsub.flush())
          .then(() => waitForEventDelivery())
          .catch(() => {})
          .finally(releaseHandle);
      };
      const abort = async (reason?: unknown) => {
        if (!abortController.signal.aborted) {
          abortController.abort(reason);
        }
        // Also stop the exact execution captured by this handle. Resolving the
        // binding at abort time could target a later execution that reused runId.
        await this.abortExecution(runId, runtimeBindingId);
      };

      return {
        output,
        get fullStream() {
          return output.fullStream as ReadableStream<any>;
        },
        runId,
        threadId,
        resourceId,
        traceId: output.traceId,
        spanId: output.spanId,
        cleanup,
        abort,
      };
    } finally {
      if (!streamWorkflowOwnsDetach) {
        if (!cleanedUp) {
          (detachCreatedStream ?? streamCleanup)?.();
          releaseStartupState?.();
          cleanedUp = true;
        }
        detachExternalAbort();
        await this.#closeUnstartedSignalRunGuarded(
          registryEntry.pendingSignalsStore,
          runId,
          startReservation,
          executionFence,
        );
        startReservation?.release?.();
        startReservation?.finish?.();
        // The workflow never started: drop the claim, or the run ID stays claimed by this process.
        await executionFence.settle(async () => {});
      }
    }
  }

  /**
   * Close a signal run that never started only while this attempt still holds its thread reservation,
   * so an aborted attempt cannot clear a successor reusing the same public run id.
   */
  async #closeUnstartedSignalRunGuarded(
    signalsStore: ThreadSignalsStore | undefined,
    runId: string,
    startReservation: ThreadStartReservation | undefined,
    executionFence?: ExecutionFence,
  ): Promise<void> {
    if (!signalsStore) return;
    if (startReservation?.beginWrite) {
      const finishClose = startReservation.beginWrite();
      if (!finishClose) return;
      try {
        await closeUnstartedSignalRun(signalsStore, runId, this.logger, executionFence);
      } finally {
        finishClose();
      }
      return;
    }
    await closeUnstartedSignalRun(signalsStore, runId, this.logger, executionFence);
  }

  /**
   * Takes the run's thread before the run reads or writes anything: it waits for the run in flight, here or in another
   * process, then holds the thread and its lease until the run registers. The run's caller may hold the thread for it
   * already.
   */
  async #reserveStartThread(
    target: PreparationThreadTarget,
    options: DurableAgentStreamOptions<TOutput> | undefined,
  ): Promise<ThreadStartReservation> {
    const { runId, threadId, memory, requestContext } = target;
    const pubsub = this.getPubSub();
    // A start names no execution yet, so an abort that stopped an earlier one of this run id isn't its own.
    if (!threadId || memory?.options?.readOnly) {
      agentThreadStreamRuntime.forgetAbortOfOtherExecution(runId, pubsub);
      return { holdsThread: false };
    }
    const agent = this as unknown as Agent<any, any, any, any>;
    const startOptions = { ...(options ?? {}), runId, memory, requestContext } as AgentExecutionOptions<TOutput> & {
      runId: string;
      _threadRunReservationOwner?: boolean;
    };
    const callerHoldsThread = startOptions._threadRunReservationOwner === true;
    await agentThreadStreamRuntime.waitForThreadLease(agent, startOptions, pubsub);
    let release = agentThreadStreamRuntime.reserveRun(startOptions, pubsub, this.id);
    let preparationAbort: ReturnType<typeof agentThreadStreamRuntime.trackPreparationAbort> | undefined;
    try {
      await agentThreadStreamRuntime.waitForCrossAgentThreadRun(agent, startOptions, pubsub, Boolean(release));
      while (!release) {
        release = agentThreadStreamRuntime.reserveRun(startOptions, pubsub, this.id);
        if (release) break;
        await agentThreadStreamRuntime.waitForThreadRunReservation(startOptions, pubsub, this.id, agent);
      }
      agentThreadStreamRuntime.forgetAbortOfOtherExecution(runId, pubsub);
      preparationAbort = agentThreadStreamRuntime.trackPreparationAbort(runId, pubsub);
      await agentThreadStreamRuntime.claimThreadLease(agent, startOptions, pubsub);
    } catch (error) {
      preparationAbort?.finish();
      if (!callerHoldsThread) release?.();
      throw error;
    }
    let released = false;
    return {
      holdsThread: true,
      release: callerHoldsThread
        ? undefined
        : () => {
            if (released) return;
            released = true;
            preparationAbort?.finish();
            release?.();
          },
      isAborted: preparationAbort.isAborted,
      beginWrite: preparationAbort.beginWrite,
      onAbortCleanup: preparationAbort.onAbortCleanup,
      deferAfterPendingWrites: preparationAbort.deferAfterPendingWrites,
      finish: preparationAbort.finish,
    };
  }

  /** Keep the signals of a run that `prepare()` prepared in its memory storage, now that the run takes its thread. */
  async #attachSignalsStore(
    preparation: PreparationResult<TOutput>,
    startReservation?: ThreadStartReservation,
    executionFence?: ExecutionFence,
  ): Promise<void> {
    const { runId, threadId, resourceId, memoryOptions, registryEntry, workflowInput } = preparation;
    const { memory } = registryEntry;
    const mastra = this.#mastra;
    const pubsub = this.getPubSub();
    const signalsStore = await openRunSignalsStore({
      runId,
      threadId,
      resourceId,
      memory,
      memoryOptions,
      mastra,
      logger: this.logger,
      isAborted: () => Boolean(startReservation?.isAborted?.()) || agentThreadStreamRuntime.isRunAborted(runId, pubsub),
      beginPreparationWrite: () =>
        startReservation?.beginWrite
          ? startReservation.beginWrite()
          : agentThreadStreamRuntime.beginPreparationWrite(runId, pubsub),
      onPreparationAbortCleanup: cleanup => startReservation?.onAbortCleanup?.(cleanup),
      beforeSetSignalRun: executionFence ? store => this.#coverResolvedMemoryStore(executionFence, store) : undefined,
      executionFence,
    });
    if (!signalsStore) return;
    registryEntry.pendingSignalsStore = signalsStore;
    delete registryEntry.drainPendingSignals;
    delete registryEntry.enqueuePendingSignal;
    workflowInput.signalsStored = true;
  }

  /**
   * Registers a prepared run on the thread it holds, before its workflow starts. A run aborted while it was prepared
   * gives the thread up instead: it only has its aborted output left to deliver, and the thread may already be another
   * run's.
   */
  async #registerRunOnThread(run: {
    output: MastraModelOutput<TOutput>;
    options: DurableAgentStreamOptions<TOutput> | undefined;
    preparation: PreparationResult<TOutput>;
    startReservation: ThreadStartReservation | undefined;
    executionFence: ExecutionFence;
    producedThreadStream: boolean;
    continuation: 'across-suspension' | undefined;
    terminateReader?: () => void;
  }): Promise<{ threadRegistration: ThreadRunRegistration }> {
    const { output, options, startReservation, executionFence } = run;
    const { runId, memoryOptions, registryEntry } = run.preparation;
    const { runtimeBindingId } = registryEntry;
    const pubsub = this.getPubSub();
    if (startReservation?.isAborted?.() || agentThreadStreamRuntime.isRunAborted(runId, pubsub)) {
      await this.#closeUnstartedSignalRunGuarded(
        registryEntry.pendingSignalsStore,
        runId,
        startReservation,
        executionFence,
      );
      startReservation?.release?.();
      startReservation?.finish?.();
      return { threadRegistration: undefined };
    }
    const threadStreamOptions = {
      ...(options ?? {}),
      runId,
      memory: memoryOptions,
      ...(startReservation?.holdsThread ? { _threadRunReservationOwner: true } : {}),
    } as AgentExecutionOptions<TOutput>;
    // Install thread controls and lease renewal before shared dispatch can hand renewal to a worker.
    // Passing `stepOwner` always selects the registration-readiness path (`#registerProducedRun`)
    // instead of the legacy completion-wait path, avoiding a deadlock when `closeOnSuspend: true`
    // runs under a lease-backed fence without a generation.
    const threadRegistration = agentThreadStreamRuntime.registerRun(
      this as unknown as Agent<any, any, any, any>,
      output,
      threadStreamOptions,
      pubsub,
      {
        continuation: run.continuation,
        generation: executionFence.generation,
        ownershipLost: () => !executionFence.ownsRunTopics(),
        stepOwner: () => getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra),
        signalsStore: registryEntry.pendingSignalsStore,
        produced: run.producedThreadStream,
        refuseWithoutLease: true,
        terminateReader: run.terminateReader,
      },
    );
    return { threadRegistration };
  }

  /** Waits for the signals the run's registration moved into its store, so its first model request claims them. */
  async #storedStartSignalsSettled(registryEntry: RunRegistryEntry): Promise<void> {
    const signalsStore = registryEntry.pendingSignalsStore;
    if (!signalsStore) return;
    await agentThreadStreamRuntime.storedSignalWritesSettled(signalsStore, this.getPubSub());
  }

  /**
   * Resume a suspended workflow execution.
   */
  async resume(
    runId: string,
    resumeData: unknown,
    options?: DurableAgentResumeOptions<TOutput>,
  ): Promise<DurableAgentStreamResult<TOutput>> {
    // Upstream #28030: invalid call-time timeouts fail before defaults resolve or the run is read.
    validateModelTimeoutSettings(options?.modelSettings?.timeout);
    // Upstream #27379: marked before the first await, so a second resume of the
    // same tool call fails fast even when both start in the same tick (#27365).
    // This is an in-process fast path only; the fork's storage resume claim
    // (suspended@N -> suspended@N+1 CAS) stays the cross-process fence.
    const toolCallId = options?.toolCallId;
    let releaseResumeMarker = () => {};
    if (toolCallId !== undefined) {
      const release = markResumeInFlight(runId, toolCallId, this.#mastra);
      if (!release) {
        throw new MastraError({
          id: 'AGENT_RESUME_ALREADY_CLAIMED',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `DurableAgent "${this.name}" resume(${runId}) cannot resume the run because another resume of it is already running.`,
          details: { agentName: this.name, runId, toolCallId },
        });
      }
      releaseResumeMarker = release;
    }
    const heldEntries = new Set<RunRegistryEntry>();
    const holdEntry = (entry: RunRegistryEntry) => {
      if (heldEntries.has(entry)) return;
      heldEntries.add(entry);
      const setup = this.#resumeSetups.get(entry) ?? { resumes: 0, refused: false };
      setup.resumes++;
      this.#resumeSetups.set(entry, setup);
    };
    const releaseResumeHold = agentThreadStreamRuntime.holdParkedRunForResume(runId, this.getPubSub());
    try {
      return await this.#resumeRun(runId, resumeData, options, releaseResumeMarker, holdEntry);
    } catch (error) {
      releaseResumeMarker();
      // The stopped run can never continue, so the refused caller must not find it in listSuspendedRuns() (#27619).
      if (error instanceof MastraError && error.id === 'AGENT_RESUME_ABORTED_RUN') {
        await this.cancelFencedSuspendedRun(runId);
      }
      throw error;
    } finally {
      releaseResumeHold();
      for (const entry of heldEntries) this.#releaseResumeSetup(runId, entry);
    }
  }

  #processorStateUnrecoverableError(runId: string): MastraError {
    return new MastraError({
      id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE',
      domain: ErrorDomain.AGENT,
      category: ErrorCategory.USER,
      text: `DurableAgent "${this.name}" cannot cold-recover run "${runId}" because request-local processor state was not persisted.`,
      details: { agentName: this.name, runId },
    });
  }

  /** Marks the state a cold resume rebuilt for removal, once no resume is setting up on it. */
  #refuseResumeSetup(entry: RunRegistryEntry): void {
    const setup = this.#resumeSetups.get(entry);
    if (setup) setup.refused = true;
  }

  /**
   * Ends one resume's use of `entry`. The last one removes an entry that a refused cold resume left behind, so
   * the next caller is cold again. An entry that has been executed, or that an unsettled execution holds, stays,
   * and so does an entry that has taken the run ID since.
   */
  #releaseResumeSetup(runId: string, entry: RunRegistryEntry): void {
    const setup = this.#resumeSetups.get(entry);
    if (!setup || --setup.resumes > 0) return;
    this.#resumeSetups.delete(entry);
    if (!setup.refused || entry.workflowExecution || entry.executionFence?.isSettled() === false) return;
    if (this.executionRunRegistry.get(runId) === entry) this.executionRunRegistry.cleanup(runId);
    if (getGlobalRunRegistryEntry(runId, this.#mastra) === entry) deleteRunRegistryEntry(runId, this.#mastra);
  }

  async #resumeRun(
    runId: string,
    resumeData: unknown,
    options: DurableAgentResumeOptions<TOutput> | undefined,
    releaseResumeMarker: () => void,
    holdEntry: (entry: RunRegistryEntry) => void,
  ): Promise<DurableAgentStreamResult<TOutput>> {
    if (
      typeof (options as DurableAgentStreamOptions<TOutput> | undefined)?.hooks?.beforeToolCall === 'function' ||
      typeof (options as DurableAgentStreamOptions<TOutput> | undefined)?.hooks?.afterToolCall === 'function'
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_TOOL_HOOKS_UNSUPPORTED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text:
          'Durable tool hooks are fixed when a run starts and cannot be added or replaced on resume. ' +
          'Configure durable policy on the Agent or pass per-execution hooks to the initial stream or generate call.',
      });
    }

    resumeData = snapshotAgentExecutionValue(resumeData);
    options = options
      ? snapshotAgentExecutionOptions(options, [
          'runId',
          'toolCallId',
          'requestContext',
          'memory',
          'versions',
          '_resolvedDefaultOptions',
        ])
      : undefined;

    // Delegate to the idle-loop wrapper when `untilIdle` is set. Strip
    // `untilIdle` before passing to the wrapper so the inner agent.resume()
    // call (and subsequent agent.stream([]) continuations) don't recurse.
    if (options?.untilIdle) {
      const { untilIdle, ...rest } = options;
      const maxIdleMs = typeof untilIdle === 'object' ? untilIdle.maxIdleMs : undefined;
      let preflightedDefaultOptions: AgentExecutionOptions<TOutput> | undefined;
      if (this.requestContextSchema || this.#mastra?.getServer()?.fga) {
        // Resolve dynamic defaults exactly once per public call and preflight
        // with the merged options — mirrors stream({ untilIdle }); the inner
        // resume segment reuses the resolution via `_resolvedDefaultOptions`.
        preflightedDefaultOptions = (await this.getDefaultOptions({
          requestContext: rest.requestContext,
        })) as AgentExecutionOptions<TOutput>;
        const resolvedOptions = mergeAgentExecutionOptions(
          preflightedDefaultOptions as Record<string, any>,
          rest as Record<string, any>,
        ) as AgentExecutionOptions<TOutput>;
        // Actor is a per-call trust signal: an explicit value replaces the
        // default actor as a whole rather than field-merging with it.
        if (rest.actor !== undefined) resolvedOptions.actor = rest.actor;
        await this.#assertPublicAgentResumePreflight({
          requestContext: resolvedOptions.requestContext,
          memory: resolvedOptions.memory,
          runId,
          actor: resolvedOptions.actor,
        });
        // The wrapper's inner resume() re-runs the public entry for the SAME
        // runId; carry proof of the authorization above on the wrapper-owned
        // `_resolvedDefaultOptions` object (enumerable so it survives the
        // spreads in the idle loop, module-local Symbol so it cannot be forged
        // from outside) so the provider is not consulted twice per call.
        // Shallow-clone first: static `defaultOptions` configs are returned by
        // reference, and the marker must never be stamped onto shared agent
        // config.
        preflightedDefaultOptions = { ...preflightedDefaultOptions };
        Object.defineProperty(preflightedDefaultOptions, RESUME_PREFLIGHT_AUTHORIZED, {
          value: { runId },
          enumerable: true,
          configurable: true,
          writable: true,
        });
      }
      // The idle loop scopes continuations to the run's memory thread. A warm run in
      // this process already holds trusted thread/resource ids (upstream resolves
      // them before delegating); cold callers must still supply and prove their own.
      const warmMemoryInfo = rest.memory === undefined ? this.executionRunRegistry.getMemoryInfo(runId) : undefined;
      const idleMemory =
        warmMemoryInfo?.threadId && warmMemoryInfo.resourceId
          ? { thread: warmMemoryInfo.threadId, resource: warmMemoryInfo.resourceId }
          : rest.memory;
      // Upstream #27379: the idle-loop wrapper re-enters resume() for this same tool call.
      releaseResumeMarker();
      return runResumeDurableStreamUntilIdle<TOutput>(
        this as unknown as DurableAgent<any, any, TOutput>,
        runId,
        resumeData,
        { ...rest, ...(idleMemory ? { memory: idleMemory } : {}), maxIdleMs } as DurableAgentResumeOptions<TOutput> & {
          maxIdleMs?: number;
        },
        {
          activeStreams: this.activeStreamUntilIdle,
          bgManager: this.#mastra?.backgroundTaskManager,
          prepareContinuation:
            this.requestContextSchema || this.#mastra?.getServer()?.fga
              ? async resolvedOptions => {
                  await this.#assertPublicAgentResumePreflight({
                    requestContext: resolvedOptions.requestContext,
                    memory: resolvedOptions.memory,
                    actor: resolvedOptions.actor,
                  });
                  return resolvedOptions;
                }
              : undefined,
        },
        preflightedDefaultOptions,
      );
    }

    // Until-idle handoff: when the outer resume({ untilIdle }) branch already
    // fully authorized this public call, its marker rides the resolved-defaults
    // object the wrapper controls. Validate it against THIS runId and strip it
    // before the defaults are merged, so it can only ever skip the duplicate
    // provider authorization for the run it was minted for.
    const carriedResumeDefaults = options?._resolvedDefaultOptions as Record<PropertyKey, unknown> | undefined;
    const carriedResumePreflight = carriedResumeDefaults?.[RESUME_PREFLIGHT_AUTHORIZED] as
      | { runId?: string }
      | undefined;
    if (carriedResumeDefaults && carriedResumePreflight !== undefined) {
      delete carriedResumeDefaults[RESUME_PREFLIGHT_AUTHORIZED];
    }
    const resumeAlreadyAuthorized = carriedResumePreflight?.runId === runId;

    let entry = this.executionRunRegistry.get(runId);
    let priorExecution = entry?.workflowExecution;
    const warmMemoryInfo = entry ? this.executionRunRegistry.getMemoryInfo(runId) : undefined;
    const hasFga = Boolean(this.#mastra?.getServer()?.fga);
    const explicitRequestContext = options?.requestContext;
    const registryRequestContext = entry?.requestContext as RequestContext | undefined;
    const initialResumeRequestContext = entry
      ? mergeRegisteredRunRequestContext(
          explicitRequestContext ?? carriedRunRequestContext(registryRequestContext),
          registryRequestContext,
          this.#durableRequestContextKeys,
        )
      : explicitRequestContext;
    const contextResourceId = explicitRequestContext?.get(MASTRA_RESOURCE_ID_KEY);
    const contextThreadId = explicitRequestContext?.get(MASTRA_THREAD_ID_KEY);
    const requestedThread = options?.memory?.thread;
    const requestedThreadId = typeof requestedThread === 'string' ? requestedThread : requestedThread?.id;

    // Resolve execution options (dynamic defaults) exactly once and before
    // authorization, so the effective per-call actor — the explicit option or
    // a freshly resolved default, never a persisted one — is the identity that
    // is both authorized and forwarded to the workflow segment.
    const resolvedOptions = (await this.#resolveExecutionOptions(
      {
        ...(options as DurableAgentStreamOptions<TOutput>),
        requestContext: initialResumeRequestContext as DurableAgentStreamOptions<TOutput>['requestContext'],
      },
      undefined,
      { applyScopes: false },
    )) as DurableAgentResumeOptions<TOutput>;
    validateModelTimeoutSettings(resolvedOptions.modelSettings?.timeout);

    // Warm resumes with no explicit caller context authorize against the values
    // carried over from the registered request context, without the starting
    // request's token and the user keys the server auth middleware set
    // (`withoutLiveRequestKeys`). A bare `user` key an app set itself, with no
    // `mastra__user` next to it, is application data: it is carried over, and
    // authorization still reads it. Cold resumes with no explicit caller context fall back to
    // the context the resolved dynamic defaults just supplied — the same context
    // the execution options carry — instead of authorizing against an empty
    // context. The reserved owner ids above still come exclusively from the caller's own explicit
    // context: neither the registered nor the defaults-resolved context ever
    // vouches for a caller's thread ownership, so the fail-closed
    // AGENT_RESUME_OWNER_UNVERIFIED gate below is unaffected.
    const effectiveRequestContext =
      initialResumeRequestContext ?? (resolvedOptions.requestContext as RequestContext | undefined);

    // Fail closed on the caller's principal before revealing anything about
    // the run: with FGA configured, a caller with neither an authenticated
    // user nor a trusted actor is denied outright, without consulting the
    // provider or storage.
    await this.#assertPublicAgentResumePreflight({
      requestContext: effectiveRequestContext,
      memory: options?.memory,
      runId,
      actor: resolvedOptions.actor,
      authorize: false,
    });

    // A registry-warm run that never bound a thread or resource has no owner
    // tuple to verify — FGA authorization below remains its gate. Every other
    // resume (cold, thread-bound, or making an explicit memory claim) must
    // present caller-verified reserved ids.
    const isWarmThreadlessResume =
      entry !== undefined && !warmMemoryInfo?.threadId && !warmMemoryInfo?.resourceId && options?.memory === undefined;
    if (
      hasFga &&
      !isWarmThreadlessResume &&
      (typeof contextResourceId !== 'string' ||
        contextResourceId.trim().length === 0 ||
        typeof contextThreadId !== 'string' ||
        contextThreadId.trim().length === 0)
    ) {
      throw new MastraError({
        id: 'AGENT_RESUME_OWNER_UNVERIFIED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" requires verified resource and thread ids before resuming run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }
    if (
      (typeof contextResourceId === 'string' &&
        options?.memory?.resource &&
        options.memory.resource !== contextResourceId) ||
      (typeof contextThreadId === 'string' && requestedThreadId && requestedThreadId !== contextThreadId)
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_OWNER_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot resume run "${runId}" from a different thread or resource.`,
        details: { agentName: this.name, runId },
      });
    }
    const callerMemory =
      typeof contextResourceId === 'string' && typeof contextThreadId === 'string'
        ? { resource: contextResourceId, thread: contextThreadId }
        : options?.memory;
    // Single FGA authorization for this resume call, with the effective
    // per-call actor and the warm owner tuple as authorization context. It
    // runs before the warm owner-tuple comparison so a denied caller never
    // learns whether their claim matched. When the until-idle wrapper's outer
    // branch already authorized this exact public call (validated marker
    // above), the provider is not consulted again — the preflight still runs
    // for request-context validation and the principal fail-closed check.
    await this.#assertPublicAgentResumePreflight({
      requestContext: effectiveRequestContext,
      memory:
        callerMemory ??
        (warmMemoryInfo?.threadId && warmMemoryInfo.resourceId
          ? { thread: warmMemoryInfo.threadId, resource: warmMemoryInfo.resourceId }
          : undefined),
      runId,
      snapshotMemoryInfo: warmMemoryInfo,
      actor: resolvedOptions.actor,
      ...(resumeAlreadyAuthorized ? { authorize: false } : {}),
    });
    if (
      (warmMemoryInfo?.resourceId &&
        (typeof contextResourceId === 'string' ? contextResourceId : options?.memory?.resource) &&
        (typeof contextResourceId === 'string' ? contextResourceId : options?.memory?.resource) !==
          warmMemoryInfo.resourceId) ||
      (warmMemoryInfo?.threadId &&
        (typeof contextThreadId === 'string' ? contextThreadId : requestedThreadId) &&
        (typeof contextThreadId === 'string' ? contextThreadId : requestedThreadId) !== warmMemoryInfo.threadId)
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_OWNER_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot resume run "${runId}" from a different thread or resource.`,
        details: { agentName: this.name, runId },
      });
    }
    // An abort that stopped this suspension is final: here it left a fence, on another server a canceled run.
    // Checked after authorization, so a denied caller learns nothing about the run. A cold caller has yet to prove that
    // it owns the persisted run, so the rehydration below answers it after that proof.
    if (entry && ((await this.isAbortedSuspension(runId)) || (await this.isRunCanceledInStorage(runId)))) {
      throw this.abortedRunError(runId);
    }
    // Fork (PF) ordering: the pinned-version storage read runs only after the
    // caller principal, reserved owner ids and FGA authorization above, so a
    // denied or unverified cold caller never triggers a workflow storage
    // lookup. The delegated fork re-runs its own public preflight.
    // A cold resume must resolve the agent definition the run actually
    // suspended on: cold rehydration rebuilds tools/model/instructions from
    // whatever `this` currently resolves to — which, for status selectors,
    // hot-switches to the latest publish mid-flight. Re-resolve to the pinned
    // id and delegate. An explicit exact version at the call site is an
    // operator escape hatch and wins over the pin, and forks already produced
    // by `resolveVersionedAgent` are left alone (they are either this very
    // delegation or an explicit server-side resolution). Warm resumes skip
    // the storage read; the rest of the cold rehydration (runtime registry
    // rebuild) stays inside the execution segment, after authorization.
    let pinnedAgent: Agent | undefined;
    if (!this.executionRunRegistry.get(runId)) {
      try {
        const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
        const persisted = await workflowsStore?.getWorkflowRunById({
          runId,
          workflowName: DurableStepIds.AGENTIC_LOOP,
        });
        const snapshot =
          typeof persisted?.snapshot === 'string'
            ? (JSON.parse(persisted.snapshot) as WorkflowRunState)
            : persisted?.snapshot;
        const workflowInput = snapshot?.context?.input as DurableAgenticWorkflowInput | undefined;
        if (workflowInput?.__workflowKind === 'durable-agent') {
          const pinnedVersionId = workflowInput.agentVersionId;
          if (pinnedVersionId && this.#mastra && !this.__isStoredVersionApplied()) {
            const callSiteSelector = options?.versions?.agents?.[this.id];
            const hasExplicitVersion = !!callSiteSelector && 'versionId' in callSiteSelector;
            const currentVersionId = this.toRawConfig()?.resolvedVersionId as string | undefined;
            if (!hasExplicitVersion && pinnedVersionId !== currentVersionId) {
              try {
                const resolved = await this.#mastra.resolveVersionedAgent(this as unknown as Agent, {
                  versionId: pinnedVersionId,
                });
                // Delegated below, outside these catch-alls (upstream #27379), so the
                // pinned agent's own resume failures reach the caller.
                if (resolved !== (this as unknown as Agent)) pinnedAgent = resolved;
              } catch (versionError) {
                // The pinned version may have been deleted while the run sat
                // suspended — resume on the current definition rather than
                // failing at the approver (mirrors Agent#execute's fallback).
                this.logger.warn(
                  'Failed to resolve pinned agent version for durable resume, using current definition',
                  {
                    agentId: this.id,
                    runId,
                    pinnedVersionId,
                    error: versionError,
                  },
                );
              }
            }
          }
        }
      } catch {
        // A malformed or unreadable snapshot falls through: the rehydration
        // in the execution segment owns validation and raises the proper
        // structured error.
      }
    }
    if (pinnedAgent) {
      // Hand the tool-call marker to the pinned agent's resume(), which
      // re-takes it synchronously before its first await.
      releaseResumeMarker();
      return (pinnedAgent as unknown as DurableAgent<TAgentId, TTools, TOutput>).resume(runId, resumeData, options);
    }
    if (entry && !this.#activeRegistryPairIsValid(runId, entry)) entry = undefined;
    if (entry) this.#assertWarmResumeVersionSelectors(runId, entry, options ?? {});

    // Snapshot and scopes of a run rebuilt from storage (cold resume). The
    // persisted scope set — [] included — is authoritative for the resume.
    let coldSnapshot: WorkflowRunState | undefined;
    let rehydratedScopes: string[] | undefined;
    const rehydrate = async () => {
      const rehydrated = await this.#rehydrateSuspendedRunRegistry(runId, options);
      coldSnapshot = rehydrated.snapshot;
      rehydratedScopes = rehydrated.scopes;
      entry = this.executionRunRegistry.get(runId);
    };
    if (!entry) await rehydrate();
    if (entry) holdEntry(entry);
    priorExecution ??= entry?.workflowExecution;
    if (priorExecution) {
      await priorExecution.catch(() => {
        // The prior segment already emits its own error event.
      });
      // The prior segment's `executeWorkflow` promise is the native persisted
      // finish receipt (`run.start()` resolves on `workflows-finish` after
      // suspension persistence), so awaiting it is sufficient before the
      // authoritative status/ownership/pair reads below. Cold resumes read
      // storage as the authority with no wait.
    }
    let resolvedResumeLabel: { label?: string; persisted: boolean };
    try {
      resolvedResumeLabel = await this.#resolveDurableResumeLabel(runId, options?.toolCallId);
    } catch (error) {
      // Drop what this call rebuilt, unless another resume of the run is using it.
      if (coldSnapshot && entry) this.#refuseResumeSetup(entry);
      throw error;
    }
    if (!entry || !this.#activeRegistryPairIsValid(runId, entry)) await rehydrate();
    if (!entry || !this.#activeRegistryPairIsValid(runId, entry)) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_REGISTRY_REHYDRATION_FAILED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `DurableAgent "${this.name}" could not restore runtime state for run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }
    holdEntry(entry);
    const runtimeBindingId = entry.runtimeBindingId;
    const prevalidatedResumeLabel = resolvedResumeLabel.persisted ? resolvedResumeLabel.label : undefined;
    const memoryInfo = this.executionRunRegistry.getMemoryInfo(runId);

    // Upstream #26593: a resumed run keeps the scopes it started with. A
    // resume may re-supply any subset of them, but adding a new scope throws,
    // and the Agent's scope configuration is not consulted. Warm entries carry
    // the run's scopes on their own context (read before the caller's context
    // is bound below); cold resumes use the persisted set, where an absent
    // value marks a run suspended before scopes were persisted.
    const registeredScopes = (entry.requestContext as RequestContext | undefined)?.get(MASTRA_SCOPES_KEY);
    const snapshotScopes = coldSnapshot
      ? rehydratedScopes
      : Array.isArray(registeredScopes)
        ? (registeredScopes as string[])
        : [];
    const resumeScopesSnapshot: AgentScopesSnapshot = {
      resourceId: memoryInfo?.resourceId,
      threadId: memoryInfo?.threadId,
      scopes: snapshotScopes,
    };
    let resumeScopes: string[] | undefined;
    if (snapshotScopes || options?.scopes?.length || options?.requestContext?.has(MASTRA_SCOPES_KEY)) {
      resumeScopes = resolveAgentScopes({
        requestContext: options?.requestContext ?? new RequestContext(),
        agentScopes: [],
        callScopes: options?.scopes,
        memory: resolvedOptions.memory,
        snapshot: resumeScopesSnapshot,
        mastra: this.#mastra,
      }).scopes;
    }

    const buildResumeRequestContext = (): RequestContext | undefined => {
      const registeredContext = entry?.requestContext as RequestContext | undefined;
      // Snapshot the parked entry's context when the caller did not supply its
      // own context (or passed the same reference) so mutations made during
      // preflight or dynamic tool resolution cannot leak into parked state if
      // resume setup throws before publication. A caller that passes the parked
      // context itself vouches for all of it, including its user.
      const callerContext = options?.requestContext;
      const baseContext = !callerContext
        ? carriedRunRequestContext(registeredContext)
        : callerContext === registeredContext
          ? new RequestContext<unknown>([...callerContext.entries()])
          : callerContext;
      let context = mergeRegisteredRunRequestContext(baseContext, registeredContext, this.#durableRequestContextKeys);
      // Scoped runs execute on a run-scoped copy of the request context.
      if (context && resumeScopes) context = deriveAgentRunRequestContext(context, resumeScopes);
      return context;
    };
    const publishResumeRequestContext = (context: RequestContext | undefined): RequestContext | undefined => {
      if (entry) entry.requestContext = context;
      const boundGlobalEntry = getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra);
      if (boundGlobalEntry) boundGlobalEntry.requestContext = context;
      resolvedOptions.requestContext = context as DurableAgentStreamOptions<TOutput>['requestContext'];
      return context;
    };
    const bindResumeRequestContext = (): RequestContext | undefined =>
      publishResumeRequestContext(buildResumeRequestContext());
    // Compute the resume request context without mutating the parked registry entry yet;
    // a rejected tool build or setup failure must leave the parked run's context intact.
    let resumeRequestContext = buildResumeRequestContext();
    resolvedOptions.requestContext = resumeRequestContext as DurableAgentStreamOptions<TOutput>['requestContext'];

    // Bind the resumed segment to the registered thread/resource. Execution
    // options (defaults, callbacks, actor) were already resolved exactly once
    // before authorization; only patch in what rehydration just made
    // available: the registered memory tuple and — for cold resumes without an
    // explicit caller context — the rehydrated registry context, so runtime
    // registration matches the pre-restructure behavior.
    const registeredMemory = memoryInfo?.threadId
      ? ({
          ...resolvedOptions.memory,
          thread: memoryInfo.threadId,
          resource: memoryInfo.resourceId ?? resolvedOptions.memory?.resource,
        } as DurableAgentStreamOptions<TOutput>['memory'])
      : resolvedOptions.memory;
    resolvedOptions.memory = registeredMemory;

    // Upstream #23734: claim the run before the abort controller and timeout
    // are replaced, so a conflicting resume leaves the executing segment's
    // state untouched. Upstream #27379: memory is covered only once the run is
    // known to be resumable below, so a resume that lost the race never raises
    // the memory fence past the winner.
    const executionFence = await this.#claimExecution(runId, 'acquire');
    let initialToolCalls: ToolCallChunk[];
    let resumedText: { priorText: string; stepText: string } | undefined;
    let resumeOffset: number | 'latest';
    let persistedInput: DurableAgenticWorkflowInput | undefined;
    let requestTools: Record<string, CoreTool> | undefined;
    let pinnedReplacementSurface: Record<string, CoreTool> | undefined;
    const rebuiltTools = new Map<RunRegistryEntry, Record<string, CoreTool>>();
    let rollbackParkedLease: (() => Promise<void>) | undefined;
    let resumeWorkflowOwnsDetach = false;
    let detachSetupAbort: (() => void) | undefined;
    try {
      // A concurrent resume of the same suspension may have claimed and run it while this one
      // waited for the execution claim. Report that as a lost race, not a generic failure.
      const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
      const current = await workflowsStore?.loadWorkflowSnapshot({
        workflowName: DurableStepIds.AGENTIC_LOOP,
        runId,
      });
      persistedInput = current?.context?.input as DurableAgenticWorkflowInput | undefined;
      // The segment's `autoResumeSuspendedTools`: explicit resume option, else this host's committed override
      // ONLY when the snapshot's suspended entries match the untouched pending siblings exactly, else the latest
      // persisted suspension / workflow input — never the agent default merged into `resolvedOptions`. (#30190)
      const currentSuspendedEntries = current ? listSuspendedAutoResumeEntries(current) : [];
      const currentSuspendedTokens = new Set(currentSuspendedEntries.map(item => item.token));
      const pendingSiblings = entry.autoResumePendingSiblings;
      const entryCoversPendingSiblings =
        !coldSnapshot &&
        pendingSiblings !== undefined &&
        pendingSiblings.tokens.size > 0 &&
        currentSuspendedTokens.size === pendingSiblings.tokens.size &&
        [...currentSuspendedTokens].every(token => pendingSiblings.tokens.has(token));
      const ownAutoResume =
        options?.autoResumeSuspendedTools ?? (entryCoversPendingSiblings ? pendingSiblings.value : undefined);
      const runAutoResume =
        ownAutoResume ??
        (current ? findLatestSuspendedAutoResume(current) : undefined) ??
        (coldSnapshot ? findLatestSuspendedAutoResume(coldSnapshot) : undefined) ??
        persistedInput?.options?.autoResumeSuspendedTools;
      const resumedTargetId = options?.toolCallId ?? currentSuspendedEntries[0]?.toolCallId;
      const remainingSiblingTokens =
        runAutoResume !== undefined && currentSuspendedEntries.length > 1
          ? new Set(currentSuspendedEntries.filter(item => item.toolCallId !== resumedTargetId).map(item => item.token))
          : undefined;
      // The row is gone once a run finishes (possibly in another process). When
      // this process already ran a segment of the run (settled above), a missing
      // row means there is nothing left to resume; resuming anyway would write a
      // fresh `pending` row. A run that was only prepared has no row yet.
      if (workflowsStore && !current && priorExecution) {
        throw new MastraError({
          id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `DurableAgent "${this.name}" resume(${runId}) could not find a suspended run for this runId. The run has already finished (for example, an earlier approval or resume already handled it), never suspended, or the runId is invalid.`,
          details: { agentName: this.name, runId },
        });
      }
      // Only a settled run counts: a just-suspended run's row can still read `running`
      // briefly, because the suspension chunk is emitted before the row is durable.
      if (current && !['suspended', 'running', 'pending', 'waiting'].includes(current.status)) {
        // Aborted while this resume was setting up.
        if (current.status === 'canceled') throw this.abortedRunError(runId);
        throw new MastraError({
          id: 'AGENT_RESUME_ALREADY_CLAIMED',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `DurableAgent "${this.name}" resume(${runId}) cannot resume the run because another resume of it already ran.`,
          details: { agentName: this.name, runId },
        });
      }
      // Upstream #26686, #31588, #31705: a warm resume holds tools built for an
      // earlier request, which close over its request context, delegation hooks,
      // and tool hooks (#25960). Rebuild them for this approving caller every time
      // (preserving initial per-execution toolHookPolicy hooks) and fail closed if
      // resolution throws so tools unavailable to this caller never execute and a
      // rejected resume never mutates the parked entry. Runs started with
      // `toolsetsMode: 'replace'` keep their pinned replacement catalog validated
      // against `toolSurfaceFence` instead of being overwritten by generic tools.
      // Cold resumes already rebuilt everything during rehydration.
      if (!coldSnapshot) {
        assertDurableToolHookPolicyAvailable({
          serialized: persistedInput?.options?.toolHookPolicy,
          registryEntry: entry,
        });
        const persistedToolSurfaceFence = persistedInput?.options?.toolSurfaceFence;
        if (persistedToolSurfaceFence !== undefined || entry.replacementToolSurface !== undefined) {
          const pinnedCatalog = entry.replacementToolSurface ?? entry.baseTools ?? entry.tools;
          pinnedReplacementSurface =
            persistedToolSurfaceFence !== undefined
              ? (Object.freeze(
                  materializeToolSurfaceFence(createToolSurfaceFence(pinnedCatalog, persistedToolSurfaceFence)),
                ) as Record<string, CoreTool>)
              : entry.replacementToolSurface;
        } else {
          const toolBuildContext = resumeRequestContext ?? new RequestContext();
          try {
            requestTools = await this.#wrappedAgent.getToolsForExecution({
              toolsets: resolvedOptions.toolsets,
              clientTools: resolvedOptions.clientTools,
              threadId: memoryInfo?.threadId,
              resourceId: memoryInfo?.resourceId,
              runId,
              requestContext: toolBuildContext,
              isResume: true,
              memoryConfig: resolvedOptions.memory?.options,
              autoResumeSuspendedTools: runAutoResume ?? resolvedOptions.autoResumeSuspendedTools,
              delegation: options?.delegation
                ? resolvedOptions.delegation
                : (entry.delegation ?? resolvedOptions.delegation),
              hooks: entry.toolHookPolicy?.hooks ?? (resolvedOptions as AgentExecutionOptions<TOutput>).hooks,
              methodType: entry.methodType ?? (resolvedOptions.closeOnSuspend ? 'generate' : 'stream'),
              backgroundTaskEnabled: Boolean(entry.backgroundTaskManager),
              backgroundTaskPolicy: resolvedOptions.backgroundTaskPolicy,
              model: entry.model,
              resolvedMemory: { value: entry.memory },
              // Dynamic defaults resolve exactly once per public call (fork).
              resolvedDefaultOptions: this.#resolvedDefaultsByOptions.get(
                resolvedOptions,
              ) as AgentExecutionOptions<any>,
            });
          } catch (error) {
            this.#mastra?.getLogger?.()?.error?.(`[DurableAgent] resume(${runId}) tool resolution failed: ${error}`);
            throw error;
          }
          for (const reg of new Set([entry, getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra)])) {
            if (!reg) continue;
            rebuiltTools.set(reg, refreshStepToolsForCaller(reg.tools ?? {}, requestTools, toolBuildContext));
          }
        }
      }
      if (current) {
        const registered = getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra) ?? entry;
        try {
          await this.__validateToolResumeData({
            snapshot: current,
            toolCallId: options?.toolCallId,
            resumeData,
            requestContext: resumeRequestContext,
            executableTools: (pinnedReplacementSurface ??
              rebuiltTools.get(registered) ??
              registered.tools ??
              entry.tools ??
              {}) as Record<string, unknown>,
            runId,
            method: 'resume',
          });
        } catch (error) {
          // A cold resume that is refused leaves no rebuilt state behind for the next caller.
          if (!priorExecution) this.#refuseResumeSetup(entry);
          throw error;
        }
      }
      await this.#coverMemory(executionFence, resumeRequestContext ?? new RequestContext(), false, {
        value: entry.memory,
      });
      // Load recalled messages kept as refs before anything runs, so a memory
      // storage failure rejects the call and leaves the run as it was.
      await this.#loadRecalledMessages(runId, coldSnapshot, resumeRequestContext);
      // Upstream #27582: the iteration also carries the text streamed before the suspension.
      ({ toolCalls: initialToolCalls, resumedText } = await this.#loadSuspendedIteration(runId));
      // Settle the prior segment before taking its event offset. Otherwise a late
      // suspension event can be replayed into the new segment and close it early.
      // Re-read the registry rather than reusing the earlier capture: the warm
      // entry may have been swapped by the second rehydration above, and the new
      // segment's execution is only assigned after this offset read.
      priorExecution = getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra)?.workflowExecution;
      await priorExecution?.catch(() => {
        /* errors already handled by the prior segment */
      });
      // Skip events already broadcast by the original run (e.g. the SUSPENDED
      // chunk that paused it). Without this, a resume that closes on suspend
      // (resumeGenerate) would immediately close on the replayed SUSPENDED.
      resumeOffset = await this.#getPubsubOffset(runId);
      // Verify ownership before touching the parked thread lease: a takeover
      // during async tool resolution or offset reads must fail closed without
      // perturbing the thread lease or publishing resume state.
      await executionFence.verify();
      // A parked run whose thread lease lapsed must hold it again before resume
      // state is published or dispatched; moving the lease to this claim's
      // generation also stops the parked renewal before the run resumes.
      rollbackParkedLease = await agentThreadStreamRuntime.reacquireParkedRunLease(
        runId,
        this.getPubSub(),
        executionFence.generation,
      );
      // Re-verify after the final async setup step so a concurrent takeover
      // during lease reacquisition cannot publish rejected resume state.
      await executionFence.verify();
      executionFence.throwIfLost();
      if (!entry || !this.#activeRegistryPairIsValid(runId, entry)) {
        this.#throwRunIdConflict(runId);
      }
      // Publish context, rebuilt tools, fence, and segment marker atomically only
      // after all resume setup and tool resolution succeeded.
      publishResumeRequestContext(resumeRequestContext);
      if (resumeRequestContext) setExecutionClaim(resumeRequestContext, runId, executionFence.claim);
      if (pinnedReplacementSurface !== undefined) {
        for (const reg of new Set([entry, getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra)])) {
          if (!reg) continue;
          reg.replacementToolSurface = pinnedReplacementSurface;
          reg.baseTools = pinnedReplacementSurface;
          reg.requestTools = pinnedReplacementSurface;
          if (options?.delegation) reg.delegation = resolvedOptions.delegation;
        }
      } else {
        for (const [reg, tools] of rebuiltTools) {
          reg.tools = tools;
          // Later steps start from this approving caller's build alone; processors add
          // or withhold tools again on every step.
          reg.baseTools = requestTools;
          reg.requestTools = requestTools;
          if (options?.delegation) reg.delegation = resolvedOptions.delegation;
        }
      }
      if (persistedInput) this.#deadlineSaveInputs.set(executionFence, { input: persistedInput, entry });
      // Background tasks of the parked segment may still suspend or finish; this claim covers their writes.
      executionFence.continueFrom(entry.executionFence);
      const prevAutoResume = entry.autoResumeSuspendedTools;
      const prevCarriedAutoResume = segmentAutoResume(resumeRequestContext, runId);
      for (const reg of new Set([entry, getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra)])) {
        if (!reg) continue;
        reg.executionFence = executionFence;
        // Upstream #27379: the tool call this resume drives; its in-flight marker is
        // cleared when the resumed segment suspends again.
        reg.resumeToolCallId = resolvedOptions.toolCallId;
        if (runAutoResume !== undefined || current) reg.autoResumeSuspendedTools = runAutoResume;
        // Upstream #31588: this process holds the resume's live request, so its steps adopt
        // the tools built here instead of rebuilding them from the snapshot.
        if (!coldSnapshot) {
          reg.toolsSegment = undefined;
          reg.toolsRequestContext = undefined;
        }
      }

      // Install a fresh abort controller for the resumed segment. The original
      // controller is gone (the stream that owned it has already settled), so
      // we overwrite the registry slot. If the caller passed an external
      // signal, forward it onto the new internal controller.
      const { controller: abortController, detach: detachExternalAbort } = createRunAbortController(
        resolvedOptions.abortSignal,
      );
      detachSetupAbort = detachExternalAbort;
      // The run may have been aborted while this resume was setting up. Without a thread only the fence says so.
      if (
        agentThreadStreamRuntime.isRunAborted(runId, this.getPubSub(), runtimeBindingId) ||
        agentThreadStreamRuntime.isResumeFenced(runId, this.getPubSub(), runtimeBindingId)
      ) {
        abortController.abort();
      }
      // Re-arm the run-level execution budget for the resumed session (#21724).
      // Warm resumes read the original budget parked on the registry entry;
      // cold resumes restored it from the persisted workflow input during
      // prepare(). A caller-supplied modelSettings on the resume call wins.
      const resumeTotalMs = (resolvedOptions.modelSettings as { timeout?: { totalMs?: number } } | undefined)?.timeout
        ?.totalMs;
      if (resumeTotalMs !== undefined) {
        entry.timeoutTotalMs = resumeTotalMs;
      }
      this.#installAbortWithTotalTimeout(entry, abortController, executionFence, detachExternalAbort);
      const globalEntryForAbort = getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra);
      if (globalEntryForAbort) {
        globalEntryForAbort.abortController = abortController;
        globalEntryForAbort.abortSignal = entry.abortSignal;
      }

      const segment = Symbol(runId);
      this.#segmentOwner.set(runId, segment);

      // Track cleanup state to avoid double cleanup
      let cleanedUp = false;
      let autoCleanupTimer: ReturnType<typeof setTimeout> | null = null;
      // Assigned once the stream is created below so the shared performCleanup()
      // closure can unsubscribe the pubsub reader (via streamCleanup) from both
      // the auto-cleanup timer and the explicit cleanup() path — mirroring observe().
      let streamCleanup: (() => void) | undefined;
      // Set when a concurrent resume ran the run first: the topic is that resume's.
      let lostResumeRace = false;
      let registrationFailure: { error: unknown } | undefined;

      // Single cleanup path for both the auto-cleanup timer and the explicit
      // cleanup(). Revokes continuation before unsubscribing the pubsub reader,
      // then tears down the registry entries and pubsub topic this segment still
      // owns. Registry teardown stays keyed to the runtime binding observed when
      // this handle was created (a reused runId must never have a newer
      // execution's entry removed by an older observer) and to this segment (a
      // later resume() of the same run owns the state from then on). The topic
      // stays when the run's latest execution here lost the run: whoever took it
      // over, in any process, writes to it. Idempotent via `cleanedUp`.
      const performCleanup = () => {
        if (autoCleanupTimer) {
          clearTimeout(autoCleanupTimer);
          autoCleanupTimer = null;
        }
        if (cleanedUp) return;

        agentThreadStreamRuntime.closeRunContinuation(output, this.getPubSub());
        streamCleanup?.();
        // A refused resume owns only its reader. The parked run still needs its registry entry on retry.
        if (!registrationFailure && this.#segmentOwner.get(runId) === segment) {
          this.#segmentOwner.delete(runId);
          if (runtimeBindingId) {
            this.#cleanupBoundRun(runId, runtimeBindingId, {
              // A resume that lost the race to a concurrent resume (#27379) never owned the topic.
              // Upstream #27941 / COR-1560: an execution that settled its own deadline still owns
              // its topics, while an unverified reader cannot clear shared lifecycle state.
              keepTopic:
                this.#unverifiedReaderFences.has(executionFence) ||
                lostResumeRace ||
                !(globalEntryForAbort?.executionFence ?? executionFence).ownsRunTopics(),
              // PF-5928 (PF-6640 sync): like the stream path, a late (auto-)cleanup of this segment
              // removes only the entry it resumed, never a successor that reused the run and binding id.
              expectedEntry: globalEntryForAbort ?? entry,
            });
          }
        }
        cleanedUp = true;
      };

      const scheduleAutoCleanup = () => {
        if (autoCleanupTimer || cleanedUp || this.cleanupTimeoutMs === 0) return;
        autoCleanupTimer = this.#scheduleReaderCleanup(executionFence, performCleanup) ?? null;
      };

      const globalEntry = getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra);
      const readLocalRequest = createLocalRequestReader(runId, globalEntry ?? entry, this.#mastra);
      const resumeModel = globalEntry?.model as any;

      // Open a fresh AGENT_RUN + MODEL_GENERATION for the resumed segment on the same
      // traceId — the originals were ended as `suspended` and can't be reopened. Post-resume
      // steps + terminal end() target these via the registry override.
      // Opened before the stream adapter so per-chunk processor spans parent under it.
      const origTraceId = entry.agentSpan?.traceId;
      const origSpanId = entry.agentSpan?.id;
      // Spans this resume opened, ended by it alone if it turns out to have lost the run.
      const ownResumeSpans: Array<{ error: (options: { error: Error; endSpan: boolean }) => void } | undefined> = [];
      if (origTraceId && this.#mastra?.observability) {
        try {
          const ag = this.#wrappedAgent as Agent<string, any, any>;
          const agentTracingPolicy = typeof ag.getTracingPolicy === 'function' ? ag.getTracingPolicy() : undefined;
          // The first call's trace settings hold unless this resume call sets its own. The agent's
          // defaults are already part of them, so they must not win here.
          const { hideInput, hideOutput, requestContextKeys } = options?.tracingOptions ?? {};
          const suspendedToolCallId = resolvedOptions.toolCallId ?? Object.keys(current?.resumeLabels ?? {})[0];
          const resumeAgentSpan = openAgentRunSpan({
            agent: ag,
            entity: ag,
            runId,
            kind: 'resumed',
            tracingPolicy: agentTracingPolicy,
            input: buildResumeSpanInput(resumeData, {
              toolCallId: suspendedToolCallId,
              toolName: initialToolCalls.find(call => call.payload.toolCallId === suspendedToolCallId)?.payload
                .toolName,
            }),
            attributes: { conversationId: memoryInfo?.threadId, ...modelSpanAttributes(resumeModel) },
            metadata: {
              resourceId: memoryInfo?.resourceId,
              threadId: memoryInfo?.threadId,
              resumed: true,
              ...(origSpanId ? { resumedFromSpanId: origSpanId } : {}),
            },
            resumeFrom: getWorkflowResumeTracingContext(entry.agentSpan),
            tracingOptions: {
              ...resolvedOptions.tracingOptions,
              hideInput,
              hideOutput,
              requestContextKeys,
              traceId: origTraceId,
            },
            samplingDecision: entry.agentSpan?.isValid,
            requestContext: resolvedOptions.requestContext,
            mastra: this.#mastra,
          });
          const resumeModelSpan = resumeAgentSpan?.createChildSpan({
            type: SpanType.MODEL_GENERATION,
            outcome: null,
            name: `llm: '${resumeModel?.modelId ?? ''}'`,
            attributes: { model: resumeModel?.modelId, provider: resumeModel?.provider, streaming: true },
            metadata: { runId, resumed: true },
            // A child span does not inherit the policy (see the recover span above).
            tracingPolicy: agentTracingPolicy,
            requestContext: resolvedOptions.requestContext,
          });
          ownResumeSpans.push(resumeModelSpan, resumeAgentSpan);
          for (const registryEntry of new Set([
            entry,
            getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra),
          ])) {
            if (!registryEntry) continue;
            registryEntry.resumeAgentSpan = resumeAgentSpan;
            registryEntry.resumeModelSpan = resumeModelSpan;
            registryEntry.resumeAgentSpanData = resumeAgentSpan?.snapshot?.() ?? resumeAgentSpan?.exportSpan();
            registryEntry.resumeModelSpanData = resumeModelSpan?.snapshot?.() ?? resumeModelSpan?.exportSpan();
            // Fresh spans capture their own first-chunk clock, never a prior segment's.
            registryEntry.resumeCompletionStartTime = undefined;
          }
        } catch (error) {
          this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] Failed to open resume spans: ${error}`);
        }
      }
      const resumeSegmentSpan = entry.resumeAgentSpan ?? entry.agentSpan;

      // Same default-false semantics as the initial stream() path.
      const closeOnSuspend = (resolvedOptions as DurableAgentStreamOptions<TOutput>).closeOnSuspend ?? false;

      const {
        output,
        cleanup: createdStreamCleanup,
        detach: detachResumeStream,
        fail: failResumeStream,
        waitForEventDelivery,
        ready,
      } = createDurableAgentStream<TOutput>({
        agent: this.#wrappedAgent as Agent<any, any, any, any>,
        pubsub: this.pubsub,
        runId,
        minGeneration: executionFence.generation,
        onTerminalEvent: this.#owningReaderTerminal(runId, executionFence),
        messageId: crypto.randomUUID(),
        initialToolCalls,
        resumedText,
        model: {
          modelId: resumeModel?.modelId,
          provider: resumeModel?.provider,
          version: 'v3',
        },
        threadId: memoryInfo?.threadId,
        resourceId: memoryInfo?.resourceId,
        offset: resumeOffset,
        readLocalRequest,
        messageListFollowsStream: () => !this.executesStepsLocally,
        onChunk: resolvedOptions.onChunk,
        experimentalTransform: resolvedOptions.experimentalTransform,
        hideSignals: resolvedOptions.hideSignals,
        onStepFinish: resolvedOptions.onStepFinish,
        onFinish: resolvedOptions.onFinish,
        onStreamFinished: scheduleAutoCleanup,
        onError: async error => {
          await resolvedOptions.onError?.(error);
          scheduleAutoCleanup();
        },
        onAbort: async data => {
          try {
            await resolvedOptions.onAbort?.(data);
          } finally {
            scheduleAutoCleanup();
          }
        },
        onSuspended: resolvedOptions.onSuspended,
        // Resume segments settle at the persisted workflow result below. A sibling
        // that was already suspended may not emit another SUSPENDED event, while
        // evented execution may emit one before its snapshot is safe to resume.
        closeOnSuspend: false,
        structuredOutput: entry.structuredOutput as any,
        outputProcessors: entry.outputProcessors,
        processorStates: entry.processorStates,
        requestContext: resumeRequestContext,
        // Caller option wins, then the flag persisted at prepare time. Only fall
        // back to resolvedOptions (which merges agent defaultOptions) last, so a
        // configured default can't override the original run-level request.
        returnScorerData: options?.returnScorerData ?? entry.returnScorerData ?? resolvedOptions.returnScorerData,
        tracingContext: resumeSegmentSpan ? { currentSpan: resumeSegmentSpan } : undefined,
        messageList: globalEntry?.messageList ?? this.executionRunRegistry.getMessageList(runId),
      });
      streamCleanup = createdStreamCleanup;

      const sharedExecution = this.executionEngine.prepareExecution(
        this.#mastra?.pubsub ?? this.getPubSub(),
        executionFence,
        this.logger,
        this.guardrailLogger,
      ).sharedExecution;
      const resumeStreamOptions: AgentExecutionOptions<TOutput> = {
        ...resolvedOptions,
        autoResumeSuspendedTools: runAutoResume ?? resolvedOptions.autoResumeSuspendedTools,
        runId,
      } as AgentExecutionOptions<TOutput>;
      // Continue or register the thread stream before dispatching the workflow
      // so workers see the claim's threadStream identity/mode and registration
      // failures leave the parked run untouched.
      const threadRegistration = (async (): Promise<
        { streamId: string; threadId: string; resourceId?: string; produced: boolean; continued: boolean } | undefined
      > => {
        const terminateResumeReader = () => {
          detachResumeStream();
          if (this.#segmentOwner.get(runId) === segment) this.#segmentOwner.delete(runId);
          if (runtimeBindingId && entry) {
            this.#cleanupBoundRun(runId, runtimeBindingId, {
              keepTopic: true,
              expectedEntry: entry,
            });
          }
        };
        const continued = agentThreadStreamRuntime.continueRun(
          this as unknown as Agent<any, any, any, any>,
          output,
          resumeStreamOptions,
          this.getPubSub(),
          {
            generation: executionFence.generation,
            ownershipLost: () => !executionFence.ownsRunTopics(),
            terminateReader: terminateResumeReader,
          },
        );
        if (continued) {
          const streamId = agentThreadStreamRuntime.getThreadRunStreamId(runId, this.getPubSub());
          const thread = agentThreadStreamRuntime.getThreadRunTarget(runId, this.getPubSub());
          return streamId === undefined || !thread
            ? undefined
            : {
                streamId,
                threadId: thread.threadId,
                ...(thread.resourceId ? { resourceId: thread.resourceId } : {}),
                produced: agentThreadStreamRuntime.isThreadRunProduced(runId, this.getPubSub()),
                continued: true,
              };
        }
        // The prior segment's terminal delivery can lag its provider; let it park
        // before this same-run segment registers.
        const priorSegmentSettlement = agentThreadStreamRuntime.waitForSuspendedSegmentSettlement(
          runId,
          this.getPubSub(),
        );
        if (priorSegmentSettlement) await priorSegmentSettlement;
        const produced = this.#producesThreadStream(
          persistedInput?.options?.callOutputProcessors === true ||
            entry.holdsCallOutputProcessors === true ||
            (options as { outputProcessors?: unknown } | undefined)?.outputProcessors !== undefined,
        );
        const registered = await agentThreadStreamRuntime.registerRun(
          this as unknown as Agent<any, any, any, any>,
          output,
          resumeStreamOptions,
          this.getPubSub(),
          {
            continuation: closeOnSuspend ? undefined : 'across-suspension',
            generation: executionFence.generation,
            discardIfUnregistered: true,
            // Shared workers drop dispatches without the thread lease. Leave the approval retryable instead.
            refuseWithoutLease: sharedExecution,
            ownershipLost: () => !executionFence.ownsRunTopics(),
            stepOwner: () => getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra),
            ...(await this.#storedSignalRegistration(runId, persistedInput, resumeRequestContext)),
            produced,
            ...(produced ? { resumes: true } : {}),
            terminateReader: terminateResumeReader,
          },
        );
        const registeredStream =
          registered && typeof registered === 'object' && 'streamId' in registered ? registered : undefined;
        return registeredStream ? { ...registeredStream, produced, continued: false } : undefined;
      })().catch(error => {
        registrationFailure = { error };
        throw error;
      });

      const ownSiblings =
        runAutoResume !== undefined && remainingSiblingTokens && remainingSiblingTokens.size > 0
          ? { value: runAutoResume, tokens: remainingSiblingTokens }
          : undefined;
      /** The siblings of the resumed call, when they are exactly what the stored run is still suspended on. */
      const siblingsLeftParked = async (
        settledResult: { steps?: unknown; resumeLabels?: unknown } | undefined,
        fallbackOnReadError: boolean,
      ): Promise<{ value: boolean; tokens: ReadonlySet<string> } | undefined> => {
        if (!ownSiblings) return undefined;
        const matchesOwn = (snapshot: unknown) => {
          const tokens = new Set(snapshot ? listSuspendedAutoResumeEntries(snapshot).map(item => item.token) : []);
          return tokens.size === ownSiblings.tokens.size && [...tokens].every(token => ownSiblings.tokens.has(token));
        };
        try {
          const settled = await workflowsStore?.loadWorkflowSnapshot({
            workflowName: DurableStepIds.AGENTIC_LOOP,
            runId,
          });
          return matchesOwn(settled) ? ownSiblings : undefined;
        } catch {
          if (settledResult && 'steps' in settledResult) {
            try {
              const context = residentStepResults(settledResult.steps) ?? (await loadStepResults(settledResult.steps));
              return matchesOwn({ context, resumeLabels: settledResult.resumeLabels }) ? ownSiblings : undefined;
            } catch {
              // Fall back below if step extraction also fails.
            }
          }
          return fallbackOnReadError ? ownSiblings : undefined;
        }
      };

      // Wait for subscription and thread registration to be ready, then resume
      // workflow. The whole segment runs under the execution fence so its writes
      // carry this claim.
      const workflowExecution = executionFence.run(() =>
        Promise.all([ready, threadRegistration])
          .then(async ([, threadStream]) => {
            // Looked up inside the chain so a throw settles (releases) the claim.
            const workflow = this.getWorkflow();
            let rehydratedBeforeDispatch = false;
            if (!entry || !this.#activeRegistryPairIsValid(runId, entry)) {
              await rehydrate();
              if (entry) entry.executionFence = executionFence;
              rehydratedBeforeDispatch = true;
            }
            const deferredResumeLabel = prevalidatedResumeLabel
              ? undefined
              : await this.#resolveDurableResumeLabel(runId, options?.toolCallId);
            const resumeLabel = prevalidatedResumeLabel ?? deferredResumeLabel?.label;
            if (!entry || !this.#activeRegistryPairIsValid(runId, entry)) {
              throw new MastraError({
                id: 'DURABLE_AGENT_RESUME_REGISTRY_REHYDRATION_FAILED',
                domain: ErrorDomain.AGENT,
                category: ErrorCategory.SYSTEM,
                text: `DurableAgent "${this.name}" lost runtime state before resuming run "${runId}".`,
                details: { agentName: this.name, runId },
              });
            }
            if (rehydratedBeforeDispatch) {
              resumeRequestContext = bindResumeRequestContext();
            }
            if (resumeRequestContext) {
              setExecutionClaim(resumeRequestContext, runId, executionFence.claim);
              if (runAutoResume !== undefined || current) {
                carrySegmentAutoResume(resumeRequestContext, runId, runAutoResume);
              }
            }
            this.#setClaimThreadStream(
              resumeRequestContext,
              runId,
              executionFence,
              threadStream,
              threadStream?.produced,
            );
            if (threadStream?.produced) this.#detachProducedRunOnShutdown(entry, executionFence);
            if (threadStream?.produced && !threadStream.continued) {
              await this.#publishProducedStart(resumeRequestContext, runId, executionFence, {
                type: 'start',
                runId,
                from: ChunkFrom.AGENT,
                payload: { messageId: output.messageId },
              } as ChunkType<any>);
            }
            // Upstream redelivers a run-deadline error before resuming; the fork may
            // only have the registry entry after rehydration, so check it here.
            if (await this.#redeliverDeadlineError(entry, executionFence)) return;
            // Evented engine: make sure the workflow event workers are running
            // before resume — a resume in a fresh process (or after shutdown())
            // would otherwise publish events nobody consumes and hang.
            await this.ensureEngineWorkersStarted();
            const activeEntry = entry;
            const pinnedEntry = pinGlobalRunRegistryEntry(runId, this.#mastra);
            if (pinnedEntry !== activeEntry) this.#throwRunIdConflict(runId);
            let result;
            let closesStoredSignals = false;
            try {
              const run = await workflow.createRun({
                runId,
                resourceId: memoryInfo?.resourceId,
                pubsub: this.fenceRunPubSub(executionFence, abortController),
              });
              if (this.__getGoalConfig()) {
                await beginGoalActivity({
                  mastra: this.#mastra,
                  agentId: this.id,
                  resourceId: memoryInfo?.resourceId,
                  threadId: memoryInfo?.threadId,
                  runId,
                  requestContext: resumeRequestContext,
                });
              }
              // Workers in other processes that settle the resumed run close it themselves.
              closesStoredSignals = persistedInput?.signalsStored === true && !sharedExecution;
              try {
                result = await this.withSuspensionAfterPersist(runId, () =>
                  run.resume({
                    resumeData,
                    label: resumeLabel,
                    requestContext: resumeRequestContext,
                    // Use the actor resolved for this resume call. A resumed segment
                    // must never recover the initial actor from serialized options.
                    actor: resolvedOptions.actor,
                    outputOptions: {
                      includeResumeLabels: true,
                      ...(closesStoredSignals ? { includeState: true } : {}),
                    },
                    ...createObservabilityContext({
                      currentSpan: activeEntry.resumeAgentSpan ?? activeEntry.agentSpan,
                    }),
                  }),
                );
              } catch (error) {
                // This resume saw the run suspended when it claimed it, so the workflow no longer
                // being suspended means a concurrent resume ran it first (the fork's resume
                // claim CAS refused it). Upstream #27379: the run, its topic and its spans
                // belong to that resume: release the claim without writing run state and
                // report the lost race to this caller only. When the resume claim is
                // persisted (`persistResumeClaim`), the losing CAS reports the race as
                // WORKFLOW_RESUME_ALREADY_CLAIMED instead (upstream #27791).
                if (
                  error instanceof MastraError &&
                  (error.id === 'WORKFLOW_RUN_NOT_SUSPENDED' || error.id === 'WORKFLOW_RESUME_ALREADY_CLAIMED')
                ) {
                  // Pin the exact continued/re-registered thread record before reading storage or
                  // closing `output`, so `#watchStoredRunCompletion` cannot discard carried-over
                  // `terminateReaders` or free the thread before cancellation reconciliation settles.
                  const releaseCancellationHold = agentThreadStreamRuntime.holdForCancellationReconciliation(
                    runId,
                    output,
                    { runtimeBindingId, expectedAgentId: this.id },
                    this.getPubSub(),
                  );
                  let reconcilerOwnsHold = false;
                  try {
                    // An abort cancels the stored run the same way, and then no resume ran it.
                    // Distinguish a transient snapshot read error from a definite non-canceled status:
                    // retry once immediately, and if storage remains unavailable schedule bounded
                    // reconciliation so a canceled continued record cannot stay wedged indefinitely.
                    const loadCanceledSnapshotStrict = async (): Promise<
                      { ok: true; snapshot: WorkflowRunState | null | undefined } | { ok: false }
                    > => {
                      if (!workflowsStore) return { ok: true, snapshot: undefined };
                      try {
                        return {
                          ok: true,
                          snapshot: await workflowsStore.loadWorkflowSnapshot({
                            workflowName: DurableStepIds.AGENTIC_LOOP,
                            runId,
                          }),
                        };
                      } catch {
                        return { ok: false };
                      }
                    };
                    let canceledRead = await loadCanceledSnapshotStrict();
                    if (!canceledRead.ok) {
                      await new Promise<void>(resolve => {
                        const t = setTimeout(resolve, 20);
                        t.unref?.();
                      });
                      canceledRead = await loadCanceledSnapshotStrict();
                    }
                    const canceledSnap = canceledRead.ok ? canceledRead.snapshot : undefined;
                    const canceled = canceledSnap?.status === 'canceled';
                    const lost = canceled
                      ? this.abortedRunError(runId)
                      : new MastraError({
                          id: 'AGENT_RESUME_ALREADY_CLAIMED',
                          domain: ErrorDomain.AGENT,
                          category: ErrorCategory.USER,
                          text: `DurableAgent "${this.name}" resume(${runId}) cannot resume the run because another resume of it already ran.`,
                          details: { agentName: this.name, runId },
                        });
                    lostResumeRace = true;
                    if (resumeRequestContext)
                      carrySegmentAutoResume(resumeRequestContext, runId, prevCarriedAutoResume);
                    for (const reg of new Set([
                      entry,
                      getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra),
                    ])) {
                      if (!reg || reg.executionFence !== executionFence) continue;
                      reg.autoResumeSuspendedTools = prevAutoResume;
                      reg.autoResumePendingSiblings = undefined;
                    }
                    await executionFence.settle(async () => {});
                    for (const span of ownResumeSpans) span?.error({ error: lost, endSpan: true });
                    // If storage confirmed THIS execution was canceled after `continueRun` unparked our
                    // local thread record, finalize/release that exact continued record so the thread
                    // does not remain wedged even when its original stored-watcher reader misses the terminal.
                    // Run teardown (or start reconciliation) immediately after closing the losing reader and
                    // BEFORE awaiting user `onError`, so an `onError` awaiting the original stream cannot deadlock.
                    const finalizeIfMatchesCanceled = (snap: WorkflowRunState | null | undefined) => {
                      const canceledInput = snap ? getDurableWorkflowInput(snap) : undefined;
                      const matches =
                        snap?.status === 'canceled' &&
                        !isRunIdReboundFrom(runId, runtimeBindingId, this.#mastra) &&
                        canceledInput?.runId === runId &&
                        canceledInput?.agentId === this.id &&
                        (runtimeBindingId !== undefined
                          ? canceledInput.runtimeBindingId === runtimeBindingId &&
                            agentThreadStreamRuntime.getThreadRunBindingId(runId, this.getPubSub()) === runtimeBindingId
                          : canceledInput.runtimeBindingId === undefined);
                      if (!matches) return false;
                      agentThreadStreamRuntime.finalizeCanceledContinuation(
                        runId,
                        output,
                        { runtimeBindingId, expectedAgentId: this.id },
                        this.getPubSub(),
                      );
                      if (this.#segmentOwner.get(runId) === segment) this.#segmentOwner.delete(runId);
                      if (runtimeBindingId && entry) {
                        this.#cleanupBoundRun(runId, runtimeBindingId, {
                          keepTopic: true,
                          expectedEntry: entry,
                        });
                      }
                      return true;
                    };
                    const runLostCancellationCleanup = () => {
                      if (canceledRead.ok) {
                        try {
                          finalizeIfMatchesCanceled(canceledSnap);
                        } finally {
                          releaseCancellationHold();
                        }
                        return;
                      }
                      if (
                        !workflowsStore ||
                        !agentThreadStreamRuntime.isCurrentContinuation(runId, output, this.getPubSub())
                      ) {
                        releaseCancellationHold();
                        return;
                      }
                      let lastFailureAt = Date.now();
                      let wakeSleep: (() => void) | undefined;
                      let nudgeTimer: ReturnType<typeof setTimeout> | undefined;
                      let nudged = false;
                      const nudge = () => {
                        nudged = true;
                        if (!wakeSleep) return;
                        const remaining = Math.max(0, 25 - (Date.now() - lastFailureAt));
                        if (remaining === 0) {
                          wakeSleep();
                        } else if (!nudgeTimer) {
                          nudgeTimer = setTimeout(() => {
                            nudgeTimer = undefined;
                            wakeSleep?.();
                          }, remaining);
                          nudgeTimer.unref?.();
                        }
                      };
                      const unregisterReconciler = agentThreadStreamRuntime.registerCanceledReconciler(
                        runId,
                        output,
                        nudge,
                        this.getPubSub(),
                      );
                      reconcilerOwnsHold = true;
                      void (async () => {
                        try {
                          let waitMs = 50;
                          while (true) {
                            const minNudgeDelay = nudged ? Math.max(0, 25 - (Date.now() - lastFailureAt)) : waitMs;
                            if (minNudgeDelay > 0) {
                              await new Promise<void>(resolve => {
                                let done = false;
                                const finish = () => {
                                  if (done) return;
                                  done = true;
                                  clearTimeout(t);
                                  clearTimeout(nudgeTimer);
                                  nudgeTimer = undefined;
                                  if (wakeSleep === finish) wakeSleep = undefined;
                                  resolve();
                                };
                                wakeSleep = finish;
                                const t = setTimeout(finish, minNudgeDelay);
                                t.unref?.();
                              });
                            }
                            nudged = false;
                            const lifecycle = this.#mastra?.getLifecycleStatus?.();
                            if (lifecycle === 'stopped' || lifecycle === 'failed' || this.#mastra?.__shuttingDown) {
                              return;
                            }
                            if (!agentThreadStreamRuntime.isCurrentContinuation(runId, output, this.getPubSub()))
                              return;
                            if (isRunIdReboundFrom(runId, runtimeBindingId, this.#mastra)) return;
                            const retryRead = await loadCanceledSnapshotStrict();
                            if (!retryRead.ok) {
                              lastFailureAt = Date.now();
                              waitMs = Math.min(waitMs * 2, 5000);
                              continue;
                            }
                            finalizeIfMatchesCanceled(retryRead.snapshot);
                            return;
                          }
                        } finally {
                          clearTimeout(nudgeTimer);
                          nudgeTimer = undefined;
                          unregisterReconciler();
                          releaseCancellationHold();
                        }
                      })();
                    };
                    await failResumeStream(lost, { afterTerminate: runLostCancellationCleanup });
                    return;
                  } finally {
                    if (!reconcilerOwnsHold) releaseCancellationHold();
                  }
                }
                throw error;
              } finally {
                await stopGoalActivity({ agentId: this.id, runId });
              }
            } finally {
              unpinGlobalRunRegistryEntry(runId, activeEntry.runtimeBindingId, activeEntry);
            }
            if (result?.status === 'suspended' || result?.status === 'success') {
              const nextPendingSiblings =
                result.status === 'suspended' ? await siblingsLeftParked(result as any, true) : undefined;
              for (const reg of new Set([entry, getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra)])) {
                if (!reg || reg.executionFence !== executionFence) continue;
                reg.autoResumePendingSiblings = nextPendingSiblings;
              }
            }
            // Terminal writes (failed/tripwire ERROR, snapshot cleanup) happen
            // only while this segment still owns the run.
            await this.settleExecution(runId, executionFence, {
              status: result?.status,
              error: this.terminalWorkflowError(result, 'Workflow resume failed'),
              ...(closesStoredSignals ? { state: (result as { state?: unknown } | undefined)?.state } : {}),
            });
            if (result?.status === 'suspended') {
              // A partial resume segment (including a cold resume on a host with no prior local
              // suspension metadata) can park again with an already-suspended sibling without
              // emitting another SUSPENDED event while the stream stays open (`closeOnSuspend: false`).
              // Restore any remaining authoritative sibling metadata before re-parking the thread record.
              let remainingSuspensions:
                | Array<{ toolCallId?: string; toolName?: string; kind: 'approval' | 'generic-tool' }>
                | undefined;
              let snapshotConfirmedSuspended = true;
              let storedOuter: any;
              try {
                storedOuter = await workflowsStore?.loadWorkflowSnapshot({
                  workflowName: DurableStepIds.AGENTIC_LOOP,
                  runId,
                });
              } catch {
                storedOuter = undefined;
              }
              if (storedOuter && storedOuter.status !== 'suspended') {
                snapshotConfirmedSuspended = false;
              } else {
                try {
                  let outerSnapshot: any = storedOuter;
                  let nestedSnapshot: unknown;
                  if (outerSnapshot) {
                    const nestedRunId = this.#resolveNestedExecutionRunId(runId, outerSnapshot) ?? runId;
                    try {
                      nestedSnapshot = await workflowsStore?.loadWorkflowSnapshot({
                        workflowName: DurableStepIds.AGENTIC_EXECUTION,
                        runId: nestedRunId,
                      });
                    } catch {
                      nestedSnapshot = undefined;
                    }
                  } else if (result && ('steps' in result || (result as any).resumeLabels)) {
                    let context: Record<string, any> = {};
                    if ('steps' in result && result.steps) {
                      const resident = residentStepResults(result.steps);
                      if (resident) {
                        context = resident;
                      } else {
                        try {
                          context = await loadStepResults(result.steps);
                        } catch {
                          context = {};
                        }
                      }
                    }
                    outerSnapshot = { status: 'suspended', context, resumeLabels: (result as any).resumeLabels };
                  }
                  if (outerSnapshot) {
                    const { toolCalls } = this.#getDurableSuspendedToolCalls(outerSnapshot, nestedSnapshot);
                    remainingSuspensions = toolCalls.map(tc => ({
                      toolCallId: tc.toolCallId,
                      toolName: tc.toolName,
                      kind: tc.requiresApproval ? ('approval' as const) : ('generic-tool' as const),
                    }));
                    if (
                      remainingSuspensions.length === 0 &&
                      outerSnapshot.resumeLabels &&
                      typeof outerSnapshot.resumeLabels === 'object'
                    ) {
                      const labels = Object.keys(outerSnapshot.resumeLabels);
                      if (labels.length > 0) {
                        const execPayload = outerSnapshot.context?.[DurableStepIds.AGENTIC_EXECUTION]?.suspendPayload;
                        const kind: 'approval' | 'generic-tool' =
                          execPayload?.requireToolApproval || execPayload?.type === 'approval'
                            ? 'approval'
                            : 'generic-tool';
                        remainingSuspensions = labels.map(toolCallId => ({ toolCallId, kind }));
                      }
                    }
                  }
                } catch {
                  // Fall back to already-tracked local suspension metadata if extraction fails.
                }
              }
              if (snapshotConfirmedSuspended) {
                agentThreadStreamRuntime.parkContinuedSegment(runId, output, this.getPubSub(), remainingSuspensions);
              }
            }
            if (result?.status === 'suspended' && closeOnSuspend) {
              // The workflow result is the authoritative persisted suspension boundary.
              // Flush transport buffers, then wait for callbacks already delivered to
              // this observer before closing only the resume segment. This preserves
              // onSuspended delivery without advancing queued resumes against a stale
              // sibling snapshot. Settling first releases the run, so a queued
              // resume can claim it without waiting.
              await this.pubsub.flush();
              await waitForEventDelivery();
              detachResumeStream();
            }
          })
          .catch(async error => {
            // The resumed call can have finished before the failure; its siblings then keep this segment's value.
            const nextPendingSiblings = registrationFailure ? undefined : await siblingsLeftParked(undefined, false);
            if (resumeRequestContext) carrySegmentAutoResume(resumeRequestContext, runId, prevCarriedAutoResume);
            for (const reg of new Set([entry, getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra)])) {
              if (!reg || reg.executionFence !== executionFence) continue;
              reg.autoResumeSuspendedTools = prevAutoResume;
              if (nextPendingSiblings) reg.autoResumePendingSiblings = nextPendingSiblings;
            }
            if (registrationFailure) {
              // Nothing was dispatched and the run is still parked. Release the
              // claim without touching run state and fail only this caller's stream.
              await executionFence.settle(async () => {});
              const failure =
                registrationFailure.error instanceof Error
                  ? registrationFailure.error
                  : new Error(String(registrationFailure.error));
              for (const span of ownResumeSpans) span?.error({ error: failure, endSpan: true });
              await failResumeStream(failure);
              return;
            }
            await this.settleExecution(runId, executionFence, {
              error: this.workflowExecutionError(error, 'Workflow resume failed'),
            });
          })
          .finally(detachExternalAbort),
      );
      resumeWorkflowOwnsDetach = true;
      const trackedResumeEntry = getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra);
      if (trackedResumeEntry) {
        trackedResumeEntry.workflowExecution = workflowExecution;
      }
      void workflowExecution.then(releaseResumeMarker, releaseResumeMarker);

      // Route the explicit cleanup through the shared performCleanup() so it and
      // the auto-cleanup timer release the same resources.
      const cleanup = performCleanup;

      const abort = async (reason?: unknown) => {
        if (!abortController.signal.aborted) {
          abortController.abort(reason);
        }
        await this.abortExecution(runId, runtimeBindingId);
      };

      return {
        output,
        get fullStream() {
          return output.fullStream as ReadableStream<any>;
        },
        runId,
        threadId: memoryInfo?.threadId,
        resourceId: memoryInfo?.resourceId,
        traceId: output.traceId,
        spanId: output.spanId,
        cleanup,
        abort,
      };
    } finally {
      if (!resumeWorkflowOwnsDetach) {
        detachSetupAbort?.();
        // Setup failed before the workflow took over either lease. Restore
        // the parked thread before releasing this execution for another retry.
        try {
          await rollbackParkedLease?.();
        } finally {
          await executionFence.settle(async () => {});
        }
      }
    }
  }

  /**
   * Recover a single durable run whose in-process agentic loop was orphaned by
   * a process restart. Streamable counterpart to
   * {@link DurableAgent.recoverActiveRuns} — where the bulk API only re-drives
   * the workflow and returns counts, `recover()` rebuilds the run's
   * non-serializable state (message list, model, tools, memory,
   * saveQueueManager, request context, agent span) from the persisted workflow
   * snapshot and returns a fresh {@link DurableAgentStreamResult} whose
   * `fullStream` observes the recovered run through pubsub.
   *
   * Because the rebuilt registry entry carries `memory` + `saveQueueManager`,
   * the durable agentic workflow's terminal step will flush new messages to
   * memory just like a fresh `stream()` call would. The single-run form is
   * useful when operators want to attach listeners to a specific recovered
   * run; for boot-time bulk recovery of every orphaned run, use
   * `recoverActiveRuns()`.
   *
   * Only orphaned runs are recovered. If another execution still owns the run
   * (its lease is live), this throws `DURABLE_AGENT_RUN_ACTIVE` with the
   * holder and a `retryAt` hint; pass `{ force: true }` to take the run over,
   * which aborts the other execution and rejects its later writes. A run this
   * process is already driving or recovering, or one that is suspended, is
   * refused with its own error id (use `resume()` for suspended runs).
   *
   * When the store doesn't fence runs, an execution whose lease lapsed with
   * nobody taking the run over keeps the thread's lease until that expires,
   * up to 15 seconds later. Until then this throws `DURABLE_AGENT_RUN_ACTIVE`
   * with `retryAt` no earlier than the expiry. The lease can't be released
   * sooner: an execution that recovers the run in the same process holds it
   * under the same run id.
   *
   * @example
   * ```typescript
   * const { fullStream, output, cleanup } = await durableAgent.recover(runId, {
   *   onChunk: chunk => process.stdout.write(chunk.payload?.text ?? ''),
   * });
   * for await (const chunk of fullStream) {
   *   // ...
   * }
   * cleanup();
   * ```
   */
  async recover(
    runId: string,
    options?: DurableAgentRecoverOptions<TOutput>,
  ): Promise<DurableAgentStreamResult<TOutput>> {
    if (!this.#mastra) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_NO_MASTRA',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" recover() requires the agent to be registered on a Mastra instance.`,
        details: { agentName: this.name, runId },
      });
    }

    this.#assertRecoveryActive();
    const workflowsStore = await this.#mastra.getStorage()?.getStore('workflows');
    if (!workflowsStore) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_NO_STORAGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text:
          `DurableAgent "${this.name}" recover() requires persistent storage to load the run snapshot. ` +
          `Register the agent on a Mastra instance with persistent storage (e.g. PostgreSQL, LibSQL).`,
        details: { agentName: this.name, runId },
      });
    }
    await this.#warnIfUnfenced(workflowsStore, 'workflows');

    // 1. Validate the persisted durable-agent input before claiming ownership
    //    so obvious caller errors fail fast.
    let { workflowInput } = await this.#loadRecoverableSnapshot(workflowsStore, runId);
    this.#assertRecoveryActive();

    // A crashed run that was executing a stored version must recover on
    // *that* version — rehydration rebuilds tools/model/instructions from
    // whatever `this` currently resolves to, which for status selectors
    // hot-switches to the latest publish (mirrors the resume() pin above).
    // Resolution happens BEFORE lease acquisition so we never delegate to a
    // fork while holding the lease; reading the pin from the pre-claim
    // snapshot is safe because `agentVersionId` is stamped once at
    // preparation and never mutated. Unlike resume(), recover options carry
    // no call-site version selector, so the pin always wins here — recovery
    // is unattended and has no operator escape hatch.
    const pinnedVersionId = workflowInput.agentVersionId;
    if (pinnedVersionId && this.#mastra && !this.__isStoredVersionApplied()) {
      const currentVersionId = this.toRawConfig()?.resolvedVersionId as string | undefined;
      if (pinnedVersionId !== currentVersionId) {
        try {
          const resolved = await this.#mastra.resolveVersionedAgent(this as unknown as Agent, {
            versionId: pinnedVersionId,
          });
          if (resolved !== (this as unknown as Agent)) {
            return (resolved as unknown as DurableAgent<TAgentId, TTools, TOutput>).recover(runId, options);
          }
        } catch (versionError) {
          // The pinned version may have been deleted while the run sat
          // crashed — recover on the current definition rather than failing
          // an unattended path (mirrors resume()'s deleted-pin fallback).
          this.logger.warn('Failed to resolve pinned agent version for durable recovery, using current definition', {
            agentId: this.id,
            runId,
            pinnedVersionId,
            error: versionError,
          });
        }
      }
    }

    // 2. Claim the run before resolving any live dependencies so a concurrent
    //    caller cannot finish first and leave this attempt using a stale
    //    snapshot.
    this.#assertRecoveryActive();
    const releaseLocalRecovery = this.#claimLocalRecovery(runId);
    const { controller: abortController, detach: detachExternalAbort } = createRunAbortController(options?.abortSignal);
    const releaseRecovery = () => {
      detachExternalAbort();
      releaseLocalRecovery();
    };

    let executionFence: ExecutionFence | undefined;
    let recoveryState: RehydratedRecoveryState;
    let claimedSnapshot: WorkflowRunState;
    let finishPublishedBeforeCrash: boolean;
    try {
      // A run this process is still executing is not orphaned. Recovering it
      // here would replace the live execution's registry entry mid-flight
      // (#23734), so not even `force` takes it over. Checked after the local
      // recovery claim so a concurrent recover() still reports
      // DURABLE_AGENT_RECOVER_ALREADY_IN_PROGRESS.
      const localExecution = ExecutionFence.getLocalActive(runId);
      if (localExecution && !localExecution.isLost()) {
        throw new MastraError({
          id: RECOVER_RUN_ACTIVE_LOCALLY_ERROR_ID,
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `DurableAgent "${this.name}" recover(${runId}): this process is still executing the run. Wait for it to finish instead of recovering it.`,
          details: { agentName: this.name, runId },
        });
      }
      // Claim the run only while no execution is live, or take it over from
      // the live one under `force`, before reading its state: from here on any
      // other execution can no longer write (#23734).
      executionFence = await this.#claimExecution(
        runId,
        options?.force ? 'takeover' : 'recover',
        undefined,
        this.#untrackedRunLiveness(runId, workflowInput),
      );
      this.#assertRecoveryActive();
      // An earlier owner may have completed while this one claimed. Re-read
      // after the claim and recover from that authoritative snapshot, never
      // from the pre-claim copy.
      const loaded = await this.#loadRecoverableSnapshot(workflowsStore, runId);
      workflowInput = loaded.workflowInput;
      claimedSnapshot = loaded.snapshot;
      // map-final-output publishes FINISH before saving its result. Restart skips
      // that saved success, so recovery must publish FINISH for the new subscriber.
      finishPublishedBeforeCrash = loaded.snapshot.context?.[MAP_FINAL_OUTPUT_STEP_ID]?.status === 'success';
      // Before anything is registered, so a failed load leaves only the claim to release.
      await this.#loadRecalledMessages(runId, loaded.snapshot);
      executionFence.throwIfLost();
      recoveryState = await this.#rehydrateRecoveryState({
        runId,
        workflowInput,
        abortController,
        onTerminalDeadline: detachExternalAbort,
        executionFence,
        originalSpansEnded: originalSpansEndedBeforeCrash(loaded.snapshot),
        latestMessageListState: await this.#loadLatestMessageListState(workflowsStore, runId, loaded.snapshot),
      });
      // Memory is resolved from the rehydrated context; rehydration does not write to it.
      await this.#coverMemory(executionFence, recoveryState.requestContext, true, {
        value: recoveryState.registryEntry.memory,
      });
      this.#assertRecoveryActive();
    } catch (error) {
      try {
        const settlement = await executionFence?.settle(async () => {});
        if (executionFence && settlement !== 'superseded' && shouldReportRecoveryFailure(error)) {
          await this.#reportRecoveryFailure(runId, error, executionFence.generation);
        }
      } finally {
        // The report itself can throw — a logger that fails must not skip the
        // release of the caller's listener and the local claim.
        releaseRecovery();
      }
      throw error;
    }
    let recoveryHandedOff = false;
    try {
      const { requestContext, threadId, resourceId, messageList, recoverAgentSpan, recoverModelSpan, registryEntry } =
        recoveryState;
      const runtimeBindingId = registryEntry.runtimeBindingId;
      // Before the first await below: the budget is already armed, so its deadline can fire during the announcement.
      // Every recovery needs it, including one on a store without run fencing, which has no generation to announce.
      this.#deadlineSaveInputs.set(executionFence, { input: workflowInput, entry: registryEntry });
      if (executionFence.generation !== undefined) {
        const supersededFrom = await this.#recoverySupersededFrom(workflowsStore, runId, claimedSnapshot);
        // Readers of the run's stream, including the superseded execution's own
        // caller, drop what that execution still publishes from here on.
        await emitOwnershipClaimedEvent(this.pubsub, runId, executionFence.generation, supersededFrom).catch(error => {
          this.logger.warn(`[DurableAgent] recover(${runId}) failed to announce its claim on the run stream`, {
            runId,
            error,
          });
        });
      }
      setExecutionClaim(requestContext, runId, executionFence.claim);
      registryEntry.executionFence = executionFence;

      // 3. Cleanup plumbing (mirrors stream()/resume()).
      let cleanedUp = false;
      let autoCleanupTimer: ReturnType<typeof setTimeout> | null = null;
      // Assigned once the recovered stream is created below so the shared
      // performCleanup() closure can unsubscribe the pubsub reader (via
      // streamCleanup) from both the auto-cleanup timer and the explicit
      // cleanup() path — mirroring observe().
      let streamCleanup: (() => void) | undefined;
      let streamOutput: DurableAgentStreamResult<TOutput>['output'] | undefined;
      const cleanupOwnedRegistryState = () => {
        // A warm resume reuses the registry entry but replaces its execution fence (COR-1560).
        if (registryEntry.executionFence !== executionFence) {
          cleanedUp = true;
          return;
        }
        // Identity- AND binding-scoped: this recovery may only tear down the exact
        // entry it registered, never a newer execution that reused the run ID.
        // The topic stays when the run's latest execution here (this one or a
        // later resume()) lost the run: whoever took it over writes to it.
        if (
          this.executionRunRegistry.get(runId) === registryEntry ||
          getGlobalRunRegistryEntry(runId, this.#mastra) === registryEntry
        ) {
          // Upstream #27941 / COR-1560: an execution that settled its own deadline still owns
          // its topics, while an unverified reader cannot clear shared lifecycle state.
          this.#cleanupBoundRun(runId, runtimeBindingId, {
            keepTopic:
              this.#unverifiedReaderFences.has(executionFence) ||
              (registryEntry.executionFence ? !registryEntry.executionFence.ownsRunTopics() : false),
            expectedEntry: registryEntry,
          });
        }
        cleanedUp = true;
      };
      // Single cleanup path for the auto-cleanup timer, the explicit cleanup(),
      // and the recovery error paths. Revokes continuation before unsubscribing
      // the pubsub reader, then tears down the owned registry entries. Idempotent
      // via `cleanedUp`.
      const performCleanup = () => {
        if (autoCleanupTimer) {
          clearTimeout(autoCleanupTimer);
          autoCleanupTimer = null;
        }
        if (cleanedUp) return;
        if (streamOutput) {
          agentThreadStreamRuntime.closeRunContinuation(streamOutput, this.getPubSub());
        }
        streamCleanup?.();
        cleanupOwnedRegistryState();
      };
      const scheduleAutoCleanup = () => {
        if (autoCleanupTimer || cleanedUp || this.cleanupTimeoutMs === 0) return;
        autoCleanupTimer = this.#scheduleReaderCleanup(executionFence, performCleanup) ?? null;
      };

      let workflow: ReturnType<DurableAgent<TAgentId, TTools, TOutput>['getWorkflow']>;
      try {
        this.#assertRecoveryActive();
        workflow = this.getWorkflow();
        executionFence.throwIfLost();
        // Run-identity fence. This must throw straight out of `recover()`, before
        // any stream, thread registration or registry entry exists for this
        // attempt. Running it inside `#setupRecoveredStream` would route the
        // refusal through that method's catch -> `#reportRecoveryFailure` ->
        // `emitError(runId)`, which publishes a terminal ERROR on
        // `AGENT_STREAM_TOPIC(runId)` and ends the run's spans. That topic is
        // keyed by run ID only, not by runtime binding, so a *refused* duplicate
        // recovery would terminate the healthy in-flight execution that already
        // owns this run ID. Reusing a run ID must never clear or terminate
        // another execution's signal.
        this.#coordinateRegistryCleanup(runId, registryEntry);
        // PF-5928 (#27357): this recovery now holds the run's claim. A local entry left by an
        // earlier execution of the run whose fence is lost (abandoned/superseded), or that never
        // settled and is no longer this process's active fence for the run, is not a live owner:
        // evict it so recovery does not collide with its own crashed execution. An entry without
        // a fence, whose fence is still the active one, or whose execution settled (for example
        // parked on a suspension) still collides.
        const lostEntry = getGlobalRunRegistryEntry(runId, this.#mastra);
        const lostFence = lostEntry?.executionFence;
        if (
          lostEntry &&
          lostEntry !== registryEntry &&
          lostFence !== undefined &&
          lostFence !== executionFence &&
          (lostFence.isLost() || (!lostFence.isSettled() && ExecutionFence.getLocalActive(runId) !== lostFence))
        ) {
          evictLostRunRegistryEntry(runId, lostEntry);
        }
        this.#assertNoRegistryCollision(runId);
      } catch (error) {
        try {
          const settlement = await executionFence.settle(async () => {});
          if (settlement !== 'superseded' && shouldReportRecoveryFailure(error)) {
            await this.#reportRecoveryFailure(runId, error, executionFence.generation);
          }
        } finally {
          releaseRecovery();
        }
        throw error;
      }

      // 4. Register the reconstructed state and recovered stream only after
      //    claiming the run.
      const { stream, threadRegistration } = await this.#setupRecoveredStream({
        runId,
        workflowInput,
        requestContext,
        threadId,
        resourceId,
        messageList,
        registryEntry,
        options,
        scheduleAutoCleanup,
        executionFence,
      }).catch(error => {
        releaseRecovery();
        throw error;
      });
      const { output, cleanup: createdStreamCleanup, ready } = stream;
      streamOutput = output;
      streamCleanup = createdStreamCleanup;
      const producedRecovery =
        threadRegistration !== undefined &&
        this.#producesThreadStream(workflowInput.options?.callOutputProcessors === true);
      this.#setClaimThreadStream(requestContext, runId, executionFence, threadRegistration, producedRecovery);
      if (producedRecovery) {
        this.#detachProducedRunOnShutdown(registryEntry, executionFence);
        await this.#publishProducedStart(requestContext, runId, executionFence, {
          type: 'start',
          runId,
          from: ChunkFrom.AGENT,
          payload: { messageId: output.messageId },
        } as ChunkType<any>);
      }
      const recoveryPubsub = this.fenceRunPubSub(executionFence, abortController);

      // 5. Re-drive the workflow from the persisted snapshot in the background
      //     and delete snapshot rows on non-suspended terminals (same contract
      //     as start()/resume()). Errors are also broadcast via `emitError` so
      //     observers on the pubsub topic see the failure. Callers who await
      //     the returned `workflowExecution` (e.g. `recoverActiveRuns()`) see
      //     the raw rejection so they can classify the run as failed.
      // Races the claim's loss so a recovery that lost the run settles promptly
      // even if the workflow ignores the abort.
      const workflowExecution = executionFence.run(() =>
        this.#raceFenceLoss(ready, executionFence)
          .then(async () => {
            executionFence.throwIfLost();
            this.#assertRecoveryActive();
            await this.ensureEngineWorkersStarted();
            executionFence.throwIfLost();
            this.#assertRecoveryActive();
            const run = await this.#raceFenceLoss(
              workflow.createRun({ runId, resourceId, pubsub: recoveryPubsub }),
              executionFence,
            );
            executionFence.throwIfLost();
            this.#assertRecoveryActive();
            const result = await this.#raceFenceLoss(
              run.restart({
                requestContext,
                ...createObservabilityContext({ currentSpan: recoverAgentSpan }),
              } as any),
              executionFence,
            );
            executionFence.throwIfLost();
            if (finishPublishedBeforeCrash && result?.status === 'success') {
              // The run's result is map-final-output's saved output, passed through
              // execute-scorers unchanged: the same payload the lost FINISH carried.
              const { output: finalOutput, stepResult, tracingTermination, stopCause } = result.result;
              // map-final-output, which ends the recovered spans, did not re-run. It saved the outcome
              // it ended the run's spans with, so the recovered pair ends the same way (upstream).
              recoverModelSpan?.end({ ...tracingTermination });
              recoverAgentSpan?.end({ ...tracingTermination, output: { text: finalOutput?.text } });
              await emitFinishEvent(recoveryPubsub, runId, {
                output: finalOutput,
                stepResult,
                ...(stopCause && { stopCause }),
              });
            }
            if (result?.status === 'suspended' && options?.closeOnSuspend) {
              // Same contract as resume(): close on the persisted suspension,
              // after flushing and delivering already-published events.
              await this.pubsub.flush();
              await stream.waitForEventDelivery();
              executionFence.throwIfLost();
              stream.detach();
            }
            // Snapshot cleanup runs for every non-suspended terminal (success or
            // failed) so storage stays bounded — mirrors the start()/resume()
            // contract — but only while this recovery still owns the run. Fork
            // (PF-1875): both the outer and nested rows, best-effort.
            const finished =
              !!result?.status && !['running', 'suspended', 'waiting', 'pending', 'paused'].includes(result.status);
            const settlement = await executionFence.settle(async () => {
              if (finished) await this.deleteRunSnapshots(runId);
            });
            // Fork (PF): a renewal still in flight when restart settled owns the
            // success decision. A recovery that could not prove it still owned the
            // run when it settled must not be reported as a successful recovery.
            if (settlement !== 'owned') {
              executionFence.throwIfLost();
              throw new MastraError({
                id: 'DURABLE_AGENT_RECOVER_OWNERSHIP_UNVERIFIED',
                domain: ErrorDomain.AGENT,
                category: ErrorCategory.SYSTEM,
                text: `DurableAgent "${this.name}" recover(${runId}): could not verify ownership of the run when it settled.`,
                details: { agentName: this.name, runId },
              });
            }
            if (result?.status === 'failed') {
              throw this.workflowFailureError((result as any).error, 'Workflow recover failed');
            }
          })
          .catch(async error => {
            if (error?.id === RECOVER_SHUTDOWN_ERROR_ID) {
              await executionFence.abandon();
            }
            const executionError = this.workflowExecutionError(error, 'Workflow recover failed');
            // Settles a recovery that failed before the run finished; otherwise
            // returns the settlement reached above.
            const settlement = await executionFence.settle(async () => {});
            if (settlement === 'superseded') {
              // Nothing is reported for a superseded recovery, so nothing else
              // ends the recovered spans; stores only persist span ends.
              const output = { status: 'interrupted' as const, reason: 'recovery superseded' };
              recoverModelSpan?.end({ output });
              recoverAgentSpan?.end({ output });
              // The execution that took the run over holds the thread lease under
              // the same runId and owns the run's topic: leave both to it.
              await threadRegistration?.rollback({ releaseLease: false });
              performCleanup();
            } else if (
              !this.#timedOutExecutions.has(executionFence) &&
              !(await this.#reportRecoveryFailure(runId, executionError, executionFence.generation))
            ) {
              await threadRegistration?.rollback();
              performCleanup();
            }
            throw executionError;
          })
          .finally(releaseRecovery),
      );
      recoveryHandedOff = true;
      // Track the execution on the exact entry this recovery registered so a
      // graceful shutdown awaits this run without resolving the ID again.
      registryEntry.workflowExecution = workflowExecution;
      // Guard against unhandled rejection warnings for callers who don't await
      // `workflowExecution` (single-run `recover()` returns a stream, not the
      // workflow promise). Errors are already surfaced through `emitError` /
      // the stream's `onError` callback.
      workflowExecution.catch(() => {});

      // Route the explicit cleanup through the shared performCleanup() so it, the
      // auto-cleanup timer, and the recovery error paths release the same resources.
      const cleanup = performCleanup;

      const abort = async (reason?: unknown) => {
        if (!abortController.signal.aborted) {
          abortController.abort(reason);
        }
        await this.abortExecution(runId, runtimeBindingId);
      };

      const result: DurableAgentStreamResult<TOutput> & { [RECOVERY_WORKFLOW_EXECUTION]: Promise<void> } = {
        output,
        get fullStream() {
          return output.fullStream as ReadableStream<any>;
        },
        runId,
        threadId,
        resourceId,
        traceId: output.traceId,
        spanId: output.spanId,
        cleanup,
        abort,
        [RECOVERY_WORKFLOW_EXECUTION]: workflowExecution,
      };
      return result;
    } finally {
      if (!recoveryHandedOff) releaseRecovery();
    }
  }

  /**
   * Override the inherited `resumeStream()` so that callers using the base
   * `Agent` API (including `approveToolCall` / `declineToolCall`) are routed
   * through the durable `resume()` path instead of the regular Agent's
   * snapshot-based resume.
   *
   * Returns just the `MastraModelOutput` (matching the base Agent's return
   * type) while internally delegating to `this.resume()`. Hook overrides are
   * rejected because the suspended run remains bound to its initial policy.
   */
  // @ts-expect-error - Intentionally specialized resume options for durable execution
  override async resumeStream(
    resumeData: unknown,
    streamOptions?: DurableAgentResumeOptions<TOutput> & { runId?: string },
  ): Promise<MastraModelOutput<TOutput>> {
    const runId = streamOptions?.runId;
    if (!runId) {
      throw new Error('resumeStream() on DurableAgent requires a runId in streamOptions.');
    }
    const { runId: _runId, ...resumeOptions } = streamOptions;
    const result = await this.resume(runId, resumeData, {
      ...resumeOptions,
      // Close the stream when the workflow re-suspends so the caller's
      // `for await` loop terminates. Without this the stream stays open
      // indefinitely when the resumed turn hits another suspend point.
      closeOnSuspend: resumeOptions.closeOnSuspend ?? true,
    });
    return result.output;
  }

  /** @deprecated Use `resumeStream(resumeData, { untilIdle: true })` instead. */
  override async resumeStreamUntilIdle(resumeData: any, streamOptions?: any): Promise<MastraModelOutput<TOutput>> {
    const { maxIdleMs, ...options } = streamOptions ?? {};
    return this.resumeStream(resumeData, {
      ...options,
      untilIdle: maxIdleMs === undefined ? true : { maxIdleMs },
    });
  }

  /**
   * Override the inherited `approveToolCall()` to route through the durable
   * `resume()` path.
   */
  override async approveToolCall(
    options: { runId: string; toolCallId?: string } & Record<string, any>,
  ): Promise<MastraModelOutput<any>> {
    return this.resumeStream({ approved: true }, options);
  }

  /**
   * Override the inherited `declineToolCall()` to route through the durable
   * `resume()` path.
   */
  override async declineToolCall(
    options: { runId: string; toolCallId?: string; reason?: string } & Record<string, any>,
  ): Promise<MastraModelOutput<any>> {
    const { reason, ...resumeOptions } = options;
    return this.resumeStream({ approved: false, ...(reason !== undefined ? { reason } : {}) }, resumeOptions);
  }

  override async approveToolCallGenerate<OUTPUT = undefined>(
    options: AgentExecutionOptions<OUTPUT> & { runId: string; toolCallId?: string },
  ): Promise<Awaited<ReturnType<MastraModelOutput<OUTPUT>['getFullOutput']>>> {
    const { runId, ...resumeOptions } = options;
    return this.resumeGenerate({ approved: true }, { ...resumeOptions, runId } as any) as any;
  }

  override async declineToolCallGenerate<OUTPUT = undefined>(
    options: AgentExecutionOptions<OUTPUT> & { runId: string; toolCallId?: string; reason?: string },
  ): Promise<Awaited<ReturnType<MastraModelOutput<OUTPUT>['getFullOutput']>>> {
    const { runId, reason, ...resumeOptions } = options;
    return this.resumeGenerate({ approved: false, ...(reason !== undefined ? { reason } : {}) }, {
      ...resumeOptions,
      runId,
    } as any) as any;
  }

  /**
   * Generate a complete response from the agent using durable execution.
   *
   * Drains the underlying durable stream to completion and returns the same
   * {@link FullOutput} shape as non-durable `Agent.generate`. The underlying
   * workflow is identical to `stream()` — it just collects the final result
   * for callers that don't want to consume chunks themselves.
   *
   * This method intentionally re-implements the `stream()` setup rather than
   * delegating to `this.stream(...)` so that `prepareForDurableExecution` (and
   * downstream `convertTools`) receives `methodType: 'generate'`. Tool
   * factories that vary their `CoreTool` output based on the calling method
   * (e.g. `clientTools` vs server-side tools) rely on this signal — calling
   * `stream()` here would silently pass `methodType: 'stream'`.
   *
   * If the run suspends (e.g. tool approval or `suspend()` from a tool), the
   * returned output's `finishReason` will be `'suspended'` and
   * `suspendPayload` will be populated. Use {@link DurableAgent.resumeGenerate}
   * to continue.
   *
   * Note on suspend persistence: both `DurableAgent` and `EventedAgent` track
   * the workflow engine's `run.start()` through snapshot persistence, so
   * awaiting `workflowExecution` on suspend is sufficient for a subsequent
   * `resumeGenerate()` to find the snapshot.
   */
  // @ts-expect-error - Intentionally different signature for durable execution
  async generate(
    messages: MessageListInput,
    options?: DurableAgentStreamOptions<TOutput>,
  ): Promise<FullOutput<TOutput>> {
    messages = snapshotAgentExecutionValue(messages);
    options = options
      ? snapshotAgentExecutionOptions(options, ['runId', 'requestContext', 'memory', 'versions'])
      : undefined;
    // Upstream #28030: reject invalid call-time timeout settings before the run is claimed.
    validateModelTimeoutSettings(options?.modelSettings?.timeout);
    const allocatedRunId = options?.runId ?? this.#allocateRunId();
    // A run started from another run's context reads its own model and pins, not that run's.
    if (options?.requestContext) {
      const ownRequestContext = controllerRunRequestContext(options.requestContext, allocatedRunId);
      if (ownRequestContext !== options.requestContext) {
        options = {
          ...options,
          requestContext: ownRequestContext as typeof options.requestContext,
        };
      }
    }
    let releaseRunIdReservation: (() => void) | undefined;
    let preparation: PreparationResult<TOutput> | undefined;
    // Upstream #23734: claim the run before preparing it — see stream(). The
    // claim is taken after the public preflight and run-ID reservation.
    let executionFence: ExecutionFence | undefined;
    let startReservation: ThreadStartReservation | undefined;
    const claimRequestContext = options?.requestContext ?? new RequestContext();
    let releaseRunIdDeferred = false;
    try {
      if (options?.runId !== undefined) {
        await this.#assertPublicAgentResumePreflight({
          requestContext: options.requestContext,
          memory: options.memory,
          runId: allocatedRunId,
          actor: options.actor,
        });
        releaseRunIdReservation = await this.#reserveRunId(allocatedRunId);
      }
      // Upstream #28030: invalid default timeouts fail before the run is claimed.
      const defaultsForClaim = await this.#resolveDefaultsBeforeClaim(options);
      // The memory store is covered before preparation opens the signal marker
      // (and after preparation if no signal store was opened).
      executionFence = await this.#claimExecution(allocatedRunId, 'acquire');
      let coveredSignalStore: MemoryStorage | undefined;
      preparation = await prepareForDurableExecution<TOutput>({
        agent: this.#wrappedAgent as Agent<string, any, TOutput>,
        signalAgent: this,
        messages,
        options: options as AgentExecutionOptions<TOutput>,
        resolvedDefaultOptions: defaultsForClaim,
        reserveThread: async target => {
          startReservation = await this.#reserveStartThread(target, options);
          return { signalsStored: startReservation.holdsThread && this.__usesSharedRunLog() };
        },
        beginPreparationWrite: () =>
          startReservation?.beginWrite
            ? startReservation.beginWrite()
            : agentThreadStreamRuntime.beginPreparationWrite(allocatedRunId, this.getPubSub()),
        onPreparationAbortCleanup: cleanup => startReservation?.onAbortCleanup?.(cleanup),
        beforeSetSignalRun: async store => {
          await this.#coverResolvedMemoryStore(executionFence!, store);
          coveredSignalStore = store;
        },
        executionFence,
        isAborted: () =>
          Boolean(startReservation?.isAborted?.()) ||
          agentThreadStreamRuntime.isRunAborted(allocatedRunId, this.getPubSub()),
        durableRequestContextKeys: this.#durableRequestContextKeys,
        runId: allocatedRunId,
        requestContext: options?.requestContext,
        logger: this.logger,
        mastra: this.#mastra,
        methodType: 'generate',
        durableAgentId: this.id,
        durableAgentName: this.name,
      });
      preparation.workflowInput.runtimeResolution = 'registry-required';
      if (!coveredSignalStore) {
        await this.#coverMemory(
          executionFence,
          preparation.registryEntry.requestContext ?? claimRequestContext,
          false,
          {
            value: preparation.registryEntry.memory,
          },
        );
      }
    } catch (error) {
      await this.#closeUnstartedSignalRunGuarded(
        preparation?.registryEntry.pendingSignalsStore,
        allocatedRunId,
        startReservation,
        executionFence,
      );
      startReservation?.release?.();
      startReservation?.finish?.();
      // The run never started: drop its owner record rather than leave it behind.
      // If an abort-triggered marker close is still in flight, keep the execution claim
      // and run-id reservation held until that close finishes and settle both before the
      // thread reservation releases.
      const releaseRunId = releaseRunIdReservation;
      const fenceToSettle = executionFence;
      const deferred = startReservation?.deferAfterPendingWrites?.(async () => {
        try {
          await fenceToSettle?.settle(async () => {});
        } finally {
          releaseRunId?.();
        }
      });
      if (deferred) {
        releaseRunIdDeferred = true;
      } else {
        await executionFence?.settle(async () => {});
      }
      throw error;
    } finally {
      if (!releaseRunIdDeferred) {
        releaseRunIdReservation?.();
      }
    }

    const { runId, messageId, workflowInput, registryEntry, messageList, threadId, resourceId } = preparation;
    // Set after preparation so request-context schema validation never sees it.
    setExecutionClaim(registryEntry.requestContext ?? claimRequestContext, runId, executionFence.claim);
    registryEntry.executionFence = executionFence;
    this.#deadlineSaveInputs.set(executionFence, { input: workflowInput, entry: registryEntry });

    // 1b. Install the abort controller for this run. The controller is owned
    // by this DurableAgent instance; the result's abort() method flips it,
    // and the durable LLM-execution step reads `abortSignal` off the registry
    // to thread it into the model call + abort short-circuits. If the caller
    // also supplied an external signal, forward its abort to the internal
    // controller so either source can cancel the run.
    const { controller: abortController, detach: detachExternalAbort } = createRunAbortController(options?.abortSignal);
    let generateWorkflowOwnsDetach = false;
    let streamCleanup: (() => void) | undefined;
    let detachCreatedStream: (() => void) | undefined;
    let releaseStartupState: (() => void) | undefined;
    let cleanedUp = false;
    try {
      if (startReservation?.isAborted?.() || agentThreadStreamRuntime.isRunAborted(runId, this.getPubSub())) {
        abortController.abort();
      }
      this.#installAbortWithTotalTimeout(registryEntry, abortController, executionFence, detachExternalAbort);
      const readLocalRequest = createLocalRequestReader(runId, registryEntry, this.#mastra);
      const callbacks = resolveStreamCallbacks(options, preparation.defaultOptions);

      // 2. Register the same capability object in both registries.
      registryEntry.agentId = this.id;
      registryEntry.messageList = messageList;
      this.#coordinateRegistryCleanup(runId, registryEntry);
      registerGlobalRunRegistryEntry(runId, registryEntry, this.#mastra);
      this.executionRunRegistry.registerWithMessageList(runId, registryEntry, messageList, { threadId, resourceId });
      const runtimeBindingId = registryEntry.runtimeBindingId;

      // Track cleanup state to avoid double cleanup
      let autoCleanupTimer: ReturnType<typeof setTimeout> | null = null;

      // Tears down the registry entries and pubsub topic this execution still
      // owns, as stream() does: binding-scoped, so a newer execution that reused
      // the run ID keeps its entry, and the topic stays when this execution lost
      // the run (whoever took it over, in any process, writes to it).
      const releaseRunState = () => {
        if (registryEntry.executionFence !== executionFence) return;
        // Upstream #27941 / COR-1560: an execution that settled its own deadline still owns
        // its topics, while an unverified reader cannot clear shared lifecycle state.
        this.#cleanupBoundRun(runId, runtimeBindingId, {
          keepTopic:
            this.#unverifiedReaderFences.has(executionFence) ||
            (registryEntry.executionFence ? !registryEntry.executionFence.ownsRunTopics() : false),
          expectedEntry: registryEntry,
        });
      };
      releaseStartupState = releaseRunState;
      await this.clearAbortOfReleasedRun(runId, registryEntry);
      await this.#attachStreamPublisher(runId, { threadId, resourceId });

      // Schedule automatic registry cleanup after stream ends
      const scheduleAutoCleanup = () => {
        if (autoCleanupTimer || cleanedUp || this.cleanupTimeoutMs === 0) return;
        autoCleanupTimer =
          this.#scheduleReaderCleanup(executionFence, () => {
            if (!cleanedUp) {
              releaseRunState();
              cleanedUp = true;
            }
          }) ?? null;
      };

      // 3. Create the durable agent stream (subscribes to pubsub)
      const {
        output,
        cleanup: createdStreamCleanup,
        detach: detachStream,
        ready,
      } = createDurableAgentStream<TOutput>({
        agent: this.#wrappedAgent as Agent<any, any, any, any>,
        pubsub: this.pubsub,
        runId,
        minGeneration: executionFence.generation,
        onTerminalEvent: this.#owningReaderTerminal(runId, executionFence),
        messageId,
        model: {
          modelId: workflowInput.modelConfig.modelId,
          provider: workflowInput.modelConfig.provider,
          version: 'v3',
        },
        threadId,
        resourceId,
        readLocalRequest,
        messageListFollowsStream: () => !this.executesStepsLocally,
        onChunk: callbacks.onChunk,
        experimentalTransform: options?.experimentalTransform,
        onStepFinish: callbacks.onStepFinish,
        onFinish: callbacks.onFinish,
        onStreamFinished: scheduleAutoCleanup,
        onError: async error => {
          await callbacks.onError?.(error);
          scheduleAutoCleanup();
        },
        onSuspended: callbacks.onSuspended,
        onAbort: async data => {
          try {
            await callbacks.onAbort?.(data);
          } finally {
            scheduleAutoCleanup();
          }
        },
        // onIterationComplete is NOT forwarded here — the dowhile predicate
        // now calls it in-process from globalRunRegistry and honors its return
        // value ({ continue, feedback }). The pubsub ITERATION_COMPLETE event
        // still fires for external observability subscribers.
        closeOnSuspend: true,
        structuredOutput: registryEntry.structuredOutput as any,
        outputProcessors: registryEntry.outputProcessors,
        processorStates: registryEntry.processorStates,
        requestContext: registryEntry.requestContext,
        returnScorerData: workflowInput.options.returnScorerData,
        tracingContext: registryEntry.agentSpan ? { currentSpan: registryEntry.agentSpan } : undefined,
        messageList,
      });
      // Observe `ready` immediately so a subscription failure while awaiting thread registration
      // never surfaces as an unhandled promise rejection; `workflowExecution` still awaits `ready`.
      void Promise.resolve(ready).catch(() => {});
      streamCleanup = createdStreamCleanup;
      detachCreatedStream = detachStream;

      // 4. Register the run on its thread, as stream() does, so signals sent to the thread reach it.
      const producedThreadStream = this.#producesThreadStream(workflowInput.options?.callOutputProcessors === true);
      const { threadRegistration } = await this.#registerRunOnThread({
        output,
        options,
        preparation,
        startReservation,
        executionFence,
        producedThreadStream,
        continuation: undefined,
        terminateReader: () => {
          detachStream();
          if (runtimeBindingId) {
            this.#cleanupBoundRun(runId, runtimeBindingId, {
              keepTopic: true,
              expectedEntry: registryEntry,
            });
          }
        },
      });
      const registered = await threadRegistration;
      startReservation?.finish?.();

      // 4b. Wait for the subscription to be ready, then execute the workflow.
      // This prevents race conditions where events are published before subscription
      const workflowExecution = executionFence.run(() =>
        Promise.resolve(ready)
          .then(async () => {
            this.#setClaimThreadStream(
              registryEntry.requestContext,
              runId,
              executionFence,
              registered || undefined,
              producedThreadStream,
            );
            if (await this.#redeliverDeadlineError(registryEntry, executionFence)) return;
            // Emit 'start' chunk before the workflow begins (matches regular agent's stream.ts).
            // Only the initial generate()/stream() path emits 'start'; resume() does not.
            const startChunk = {
              type: 'start' as const,
              runId,
              from: ChunkFrom.AGENT,
              payload: { id: workflowInput.agentId, messageId },
            };
            await this.#publishProducedStart(registryEntry.requestContext, runId, executionFence, startChunk);
            await emitChunkEvent(fencePubSub(this.pubsub, executionFence), runId, startChunk);
            if (this.__getGoalConfig()) {
              await beginGoalActivity({
                mastra: this.#mastra,
                agentId: workflowInput.agentId,
                resourceId,
                threadId,
                runId,
                requestContext: registryEntry.requestContext,
              });
            }
            try {
              await this.#storedStartSignalsSettled(registryEntry);
              await this.persistInitialInput(runId, workflowInput);
              return await this.executeWorkflow(runId, workflowInput);
            } catch (error) {
              await this.discardRestartableStart(runId, workflowInput.agentId);
              throw error;
            } finally {
              this.releaseRestartableStart(runId);
              await stopGoalActivity({ agentId: workflowInput.agentId, runId });
            }
          })
          .catch(error =>
            this.settleExecution(runId, executionFence, {
              error: this.workflowExecutionError(error, 'Workflow execution failed'),
            }),
          )
          .finally(detachExternalAbort),
      );
      generateWorkflowOwnsDetach = true;
      // Track the execution on the exact entry this call registered.
      registryEntry.workflowExecution = workflowExecution;

      // 5. Create cleanup function (cancels auto-cleanup timer if called)
      const cleanup = () => {
        if (autoCleanupTimer) {
          clearTimeout(autoCleanupTimer);
          autoCleanupTimer = null;
        }
        if (!cleanedUp) {
          agentThreadStreamRuntime.closeRunContinuation(output, this.getPubSub());
          streamCleanup?.();
          releaseRunState();
          cleanedUp = true;
        }
      };

      let suspended = false;
      try {
        const fullOutput = (await output.getFullOutput()) as FullOutput<TOutput>;
        if (fullOutput.error) {
          throw fullOutput.error;
        }
        suspended = fullOutput.finishReason === 'suspended';
        // On suspend, awaiting the workflow execution promise blocks until
        // `run.start()` returns, which happens after the suspend snapshot has
        // been persisted — so a later `resumeGenerate()` can find the snapshot.
        // Every engine's `executeWorkflow` promise is this native persisted
        // finish receipt.
        if (suspended) {
          await getRunRegistryEntry(runId, this.#mastra)?.workflowExecution;
        }
        // Fall back to the stream-level runId if MastraModelOutput.runId wasn't
        // populated (no chunk surfaced before suspend).
        if (!fullOutput.runId) {
          (fullOutput as { runId?: string }).runId = runId;
        }
        return fullOutput;
      } finally {
        // Keep the registry entry alive on suspend so `resumeGenerate()` can
        // pick it up. Auto-cleanup is scheduled by FINISH/ERROR/ABORT paths.
        if (!suspended) {
          cleanup();
        }
      }
    } finally {
      if (!generateWorkflowOwnsDetach) {
        if (!cleanedUp) {
          (detachCreatedStream ?? streamCleanup)?.();
          releaseStartupState?.();
          cleanedUp = true;
        }
        detachExternalAbort();
        await this.#closeUnstartedSignalRunGuarded(
          registryEntry.pendingSignalsStore,
          runId,
          startReservation,
          executionFence,
        );
        startReservation?.release?.();
        startReservation?.finish?.();
        // The workflow never started: drop the claim, or the run ID stays claimed by this process.
        await executionFence.settle(async () => {});
      }
    }
  }

  /**
   * Resume a suspended durable run and drain it to a single
   * {@link FullOutput}. Mirrors {@link Agent.resumeGenerate} on top of
   * {@link DurableAgent.resume}.
   *
   * Unlike `generate()`, this delegates to `resume()` because resume reads
   * its tools from the existing run-registry entry rather than running
   * `prepareForDurableExecution` again — there is no `methodType` to thread
   * through. The same `EventedAgent` caveat about fire-and-forget snapshot
   * persistence noted on `generate()` applies if the resumed turn suspends.
   */
  async resumeGenerate(
    resumeData: unknown,
    options: Parameters<DurableAgent<TAgentId, TTools, TOutput>['resume']>[2] & { runId: string },
  ): Promise<FullOutput<TOutput>>;
  /** @deprecated Use `resumeGenerate(resumeData, { runId, ...options })`, matching `Agent.resumeGenerate`. */
  async resumeGenerate(
    runId: string,
    resumeData: unknown,
    options?: Parameters<DurableAgent<TAgentId, TTools, TOutput>['resume']>[2],
  ): Promise<FullOutput<TOutput>>;
  async resumeGenerate(...args: unknown[]): Promise<FullOutput<TOutput>> {
    const { runId, resumeData, options } = normalizeResumeGenerateArgs(args);
    const result = await this.resume(runId, resumeData, {
      ...(options ?? {}),
      closeOnSuspend: true,
    } as Parameters<DurableAgent<TAgentId, TTools, TOutput>['resume']>[2]);
    let suspended = false;
    try {
      const fullOutput = (await result.output.getFullOutput()) as FullOutput<TOutput>;
      if (fullOutput.error) {
        throw fullOutput.error;
      }
      suspended = fullOutput.finishReason === 'suspended';
      if (suspended) {
        await getRunRegistryEntry(result.runId, this.#mastra)?.workflowExecution;
      }
      if (!fullOutput.runId) {
        (fullOutput as { runId?: string }).runId = result.runId;
      }
      return fullOutput;
    } finally {
      if (!suspended) {
        result.cleanup();
      }
    }
  }

  /**
   * List durable agent runs currently reported as `running` in workflow
   * snapshot storage.
   *
   * A `running` snapshot is a durable agent run whose agentic loop was
   * mid-execution the last time the workflow engine persisted its state. On a
   * healthy process these transition to `suspended` (waiting on
   * tool approval / resume) or a terminal status. On a crashed / restarted
   * process they are orphaned in the `running` state with no in-process
   * driver — this is the discovery API used to enumerate them for recovery
   * (see {@link DurableAgent.recoverActiveRuns} and workflow `restart`).
   *
   * Requires persistent workflow storage. Filters `agentId` against the
   * persisted `DurableAgenticWorkflowInput.agentId`, so runs started by other
   * durable agents sharing the same storage are not surfaced.
   *
   * @example
   * ```typescript
   * const { runs } = await durableAgent.listActiveRuns({ resourceId });
   * for (const run of runs) {
   *   await durableAgent.recoverActiveRuns({ runId: run.runId });
   * }
   * ```
   */
  async listActiveRuns(options: DurableAgentListActiveRunsOptions = {}): Promise<DurableAgentListActiveRunsResult> {
    return this.executionEngine.listActiveRuns(this.id, this.name, options);
  }

  /**
   * Bulk recover durable agent runs whose in-process agentic loop was orphaned
   * by a process restart. This is the recovery half of the discovery API
   * paired with {@link DurableAgent.listActiveRuns} and is the typical
   * boot-time hook.
   *
   * Each targeted run is delegated to {@link DurableAgent.recover}, which
   * rebuilds the run's non-serializable state (message list, model, memory,
   * save-queue manager, request context, agent span), re-subscribes to the
   * run's pubsub topic, and restarts the workflow in the background. Because
   * `recover()` registers `memory` + `saveQueueManager` on the run entry, the
   * durable agentic workflow's terminal step flushes new messages to memory
   * just like a fresh `stream()` call would.
   *
   * The per-run stream returned by `recover()` is discarded — this method
   * awaits each run's workflow settlement and reports summary counts instead
   * of surfacing live event streams. Callers who want to observe a specific
   * recovered run's events should use {@link DurableAgent.recover} directly
   * (or {@link DurableAgent.observe} with the returned `runId`).
   *
   * Failures are captured per-run so a single bad run does not block
   * recovery of the rest.
   *
   * Only orphaned runs are recovered. A run another execution still drives,
   * in this process or another, is reported as `skipped`; for one live in
   * another process, `retryAt` says when to check again. A run that finished
   * or suspended before its turn is left out.
   *
   * @example
   * ```typescript
   * // Recover every orphaned run for this agent (typical boot-time hook).
   * const { recovered, succeeded, failed } = await durableAgent.recoverActiveRuns();
   * logger.info('Recovered durable agent runs', { succeeded, failed });
   *
   * // Recover a single run by ID.
   * await durableAgent.recoverActiveRuns({ runId });
   * ```
   */
  async recoverActiveRuns(
    options: DurableAgentRecoverActiveRunsOptions = {},
  ): Promise<DurableAgentRecoverActiveRunsResult> {
    if (this.#mastra?.__shuttingDown) return { recovered: [], succeeded: 0, failed: 0 };
    const { runId, ...discoveryOptions } = options;

    // Without fencing in the workflows store nothing is fenced, memory included.
    const storage = this.#mastra?.getStorage();
    if (!(await this.#warnIfUnfenced(await storage?.getStore('workflows'), 'workflows'))) {
      await this.#warnIfUnfenced(await storage?.getStore('memory'), 'memory');
    }

    let targetRunIds: string[];
    if (runId) {
      // Like discovery, an explicit run is only recovered while its snapshot is
      // `running`: a finished run has nothing to recover, and a suspended one
      // waits for resume().
      targetRunIds = (await this.executionEngine.isRunningSnapshot(runId)) ? [runId] : [];
    } else {
      const { runs } = await this.listActiveRuns(discoveryOptions);
      targetRunIds = runs.map(r => r.runId);
    }

    const outcomes: (DurableAgentRecoveredRun | undefined)[] = new Array(targetRunIds.length);
    const timeoutOutcome = (targetRunId: string): DurableAgentRecoveredRun => ({
      runId: targetRunId,
      status: 'skipped',
      reason: 'recovery-timeout',
      retryAt: Date.now() + TRANSIENT_RECOVERY_RETRY_DELAY_MS,
    });

    await runWithConcurrency(
      targetRunIds.map((targetRunId, index) => ({ targetRunId, index })),
      DEFAULT_RESTART_CONCURRENCY,
      async ({ targetRunId, index }) => {
        // Upstream #27357: stop dispatching during shutdown and bound each attempt.
        if (this.#mastra?.__shuttingDown) return;
        if (this.#recoveryAttempts.has(targetRunId)) {
          outcomes[index] = timeoutOutcome(targetRunId);
          return;
        }
        // Defer execution until the map is populated, including synchronous re-entrant callers.
        const attempt = Promise.resolve().then(async (): Promise<DurableAgentRecoveredRun | undefined> => {
          if (this.#mastra?.__shuttingDown) return;
          let runError: Error | undefined;
          let started = false;
          try {
            // Delegate to the single-run streamable recover path so each run
            // benefits from the rebuilt registry entry (message list, memory,
            // saveQueueManager, request context, agent span) and the pubsub
            // stream / terminal snapshot-cleanup contract stays identical to
            // `recover()`. We don't surface the per-run stream here — bulk
            // callers only care about counts — so we just await the workflow
            // execution promise that `recover()` parks on the registry entry,
            // capture any failure it surfaces via `onError`, and drop the
            // stream. `recover()` cleans up on its own after FINISH/ERROR and keeps
            // suspended runs registered, so thread subscribers still see the
            // terminal event and a later approval can resume the run (#25891).
            // With auto-cleanup disabled nothing else releases a finished run, and
            // bulk callers never get the cleanup handle. Release it once the
            // terminal event has been delivered; suspended runs never get here.
            let releaseAfterTerminal: (() => void) | undefined;
            const onTerminal = () => {
              if (this.cleanupTimeoutMs === 0) setTimeout(() => releaseAfterTerminal?.(), 0);
            };
            const recoveredRun = await this.recover(targetRunId, {
              onError: ({ error }) => {
                runError = error instanceof Error ? error : new Error(String(error));
                onTerminal();
              },
              onFinish: onTerminal,
              onAbort: onTerminal,
            });
            started = true;
            releaseAfterTerminal = recoveredRun.cleanup;
            try {
              // Fork: await the exact execution this recovery owns; never resolve it again
              // through a reusable run ID.
              await (
                recoveredRun as DurableAgentStreamResult<TOutput> & {
                  [RECOVERY_WORKFLOW_EXECUTION]: Promise<void>;
                }
              )[RECOVERY_WORKFLOW_EXECUTION];
            } catch (error) {
              recoveredRun.cleanup();
              throw error;
            }
            if (runError) throw runError;
            return { runId: targetRunId, status: 'success' };
          } catch (error) {
            const errorId = (error as { id?: unknown })?.id;
            if (!runError && (errorId === RECOVER_SHUTDOWN_ERROR_ID || errorId === EXECUTION_ABANDONED_ERROR_ID)) {
              return { runId: targetRunId, status: 'skipped' };
            }
            if (!started) {
              // The run finished or suspended between discovery and its recovery.
              if (
                errorId === RECOVER_SNAPSHOT_NOT_FOUND_ERROR_ID ||
                errorId === RECOVER_CHECKPOINT_NOT_AVAILABLE_ERROR_ID ||
                errorId === RECOVER_RUN_SUSPENDED_ERROR_ID
              ) {
                return;
              }
              const skipped = recoverySkip(error);
              if (skipped) {
                if (skipped.reason === 'transient-error') {
                  this.#mastra
                    ?.getLogger()
                    ?.warn(`[DurableAgent] Deferring recovery of run ${targetRunId} after a transient error`, {
                      error,
                      retryAt: skipped.retryAt,
                    });
                }
                return { runId: targetRunId, status: 'skipped', ...skipped };
              }
            }
            const err = runError ?? (error instanceof Error ? error : new Error(String(error)));
            this.#mastra
              ?.getLogger?.()
              ?.error?.(`[DurableAgent] Failed to recover run ${targetRunId}: ${err.message}`, { error: err });
            return { runId: targetRunId, status: 'failed', error: err };
          }
        });
        this.#recoveryAttempts.set(targetRunId, attempt);
        const removeAttempt = () => {
          if (this.#recoveryAttempts.get(targetRunId) === attempt) this.#recoveryAttempts.delete(targetRunId);
        };
        void attempt.then(removeAttempt, removeAttempt);
        const bounded = this.#mastra
          ? await this.#mastra.__awaitDurableRecoveryAttempt(attempt, `durable agent ${this.id} run ${targetRunId}`)
          : { value: await attempt };
        outcomes[index] = bounded ? bounded.value : timeoutOutcome(targetRunId);
      },
    );

    const recovered = outcomes.filter((outcome): outcome is DurableAgentRecoveredRun => outcome !== undefined);
    const succeeded = recovered.filter(outcome => outcome.status === 'success').length;
    const failed = recovered.filter(outcome => outcome.status === 'failed').length;
    return { recovered, succeeded, failed };
  }

  /**
   * A replay from an offset can start past the marker of the execution that
   * took the run over, and would then accept what the lost execution still
   * publishes, its finish included. Start the reader with the floor it would
   * have reached by reading the skipped events: the highest generation among
   * them. Ordinary suspend/resume segments then still replay, since each
   * segment's events precede the next claim. When the transport keeps no
   * history to read, follow the run's current claim instead.
   * Runs fenced by a pubsub lease have no generation and are unaffected.
   * The floor only adds protection, so a failed read must not fail the reconnect;
   * the reader reads the claim again before an event can end its stream.
   */
  async #readReplayFloorSnapshot(
    runId: string,
    offset: number | undefined,
  ): Promise<{
    minGeneration?: number;
    keepReplayEvent: (event: AgentStreamEvent) => boolean;
    attachedAtLogIndex: number | undefined;
  }> {
    const history = (await this.pubsub.getHistory(AGENT_STREAM_TOPIC(runId), 0)) as AgentStreamEvent[];
    const keepReplayEvent = createSupersededEventFilter(history);
    const attachedAtLogIndex = newestLogIndex(history);
    if (!offset) return { keepReplayEvent, attachedAtLogIndex };
    let first: number | undefined;
    let floor: number | undefined;
    for (const event of history) {
      const index = event.index;
      if (typeof index !== 'number' || index >= offset) continue;
      if (first === undefined || index < first) first = index;
      const generation = event.generation;
      if (typeof generation === 'number' && (floor === undefined || generation > floor)) floor = generation;
    }
    if (first !== undefined) {
      return { minGeneration: floor, keepReplayEvent, attachedAtLogIndex };
    }
    return { minGeneration: await readRunGeneration(this.#mastra, runId), keepReplayEvent, attachedAtLogIndex };
  }

  async #readReplayFloor(
    runId: string,
    offset: number | undefined,
    closeOnSuspend = false,
  ): Promise<
    Pick<
      DurableStreamAdapterOptions,
      'minGeneration' | 'rereadMinGeneration' | 'keepReplayEvent' | 'attachedAtLogIndex'
    > & {
      refreshReplayFilter?: (force?: boolean) => Promise<unknown>;
    }
  > {
    try {
      const {
        keepReplayEvent: initialFilter,
        attachedAtLogIndex: initialAttachedAt,
        ...floor
      } = await this.#readReplayFloorSnapshot(runId, offset);
      let attachedAt = initialAttachedAt;
      const attachedAtLogIndex = closeOnSuspend ? () => attachedAt : undefined;
      let refreshedFilter: Promise<typeof initialFilter> | undefined;
      let currentFilter: typeof initialFilter | undefined;
      // Subscription can replay a newer claim than the snapshot above. Refresh
      // before the first replayed event; live events and later deliveries stay synchronous.
      const refreshReplayFilter = (force = false) => {
        if (force || !refreshedFilter) {
          refreshedFilter = this.#readReplayFloorSnapshot(runId, undefined)
            .then(evidence => {
              attachedAt = evidence.attachedAtLogIndex;
              return (currentFilter = evidence.keepReplayEvent);
            })
            .catch(() => (currentFilter = currentFilter ?? initialFilter));
        }
        return refreshedFilter;
      };
      const keepReplayEvent = (event: AgentStreamEvent): boolean | Promise<boolean> => {
        if (event.index === undefined) return (currentFilter ?? initialFilter)(event);
        if (currentFilter) return currentFilter(event);
        return refreshReplayFilter().then(filter => filter(event));
      };
      return { ...floor, attachedAtLogIndex, keepReplayEvent, refreshReplayFilter };
    } catch (error) {
      this.logger.warn(`[DurableAgent] Couldn't read the claim of run ${runId}; observing it without a floor`, {
        error,
      });
      return { rereadMinGeneration: () => readRunGeneration(this.#mastra, runId) };
    }
  }

  /** Reconcile only after subscribing, so a completion racing attachment is not lost. */
  async #isObservationComplete(runId: string): Promise<boolean> {
    try {
      const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
      // Read twice before concluding absence/completion. In particular a newer
      // claim must win over terminal replay from the execution it superseded.
      for (let attempt = 0; attempt < 2; attempt++) {
        const history = await this.pubsub.getHistory(AGENT_STREAM_TOPIC(runId), 0);
        // A newer segment's nonterminal history keeps the observer attached even
        // when ownership reads fail or an older segment ended with suspension.
        const historyGeneration = history.reduce<number | undefined>(
          (floor, event) =>
            event.generation === undefined ? floor : Math.max(floor ?? event.generation, event.generation),
          undefined,
        );
        const latest = history.findLast(
          event =>
            event.generation === undefined || historyGeneration === undefined || event.generation >= historyGeneration,
        );
        if (latest) {
          const type = latest.type === AgentStreamEventTypes.CHUNK ? latest.data?.type : latest.type;
          if (type !== 'finish' && type !== 'error' && type !== 'abort') return false;
        }
        const ownership =
          workflowsStore && (await supportsRunFencing(workflowsStore))
            ? await workflowsStore.getRunOwnership({ runId })
            : undefined;
        const minGeneration = history.reduce<number | undefined>(
          (floor, event) =>
            event.generation === undefined ? floor : Math.max(floor ?? event.generation, event.generation),
          ownership?.generation,
        );
        const keepGeneration = createRunGenerationFilter({ minGeneration });
        let hasHistory = false;
        let terminal = false;
        for (const event of history) {
          if (!(await keepGeneration(event as unknown as AgentStreamEvent))) continue;
          hasHistory = true;
          const type = event.type === AgentStreamEventTypes.CHUNK ? event.data?.type : event.type;
          if (type === 'finish' || type === 'error' || type === 'abort') terminal = true;
        }
        if (!terminal) {
          if (hasHistory || ownership?.live) return false;
          if (getRunRegistryEntry(runId, this.#mastra) || this.executionRunRegistry.get(runId)) return false;
          if (await resolveLeaseProvider(this.pubsub).getLeaseOwner(executionLeaseKey(this.id, runId))) {
            return false;
          }
          if (workflowsStore) {
            for (const workflowName of [DurableStepIds.AGENTIC_LOOP, DurableStepIds.AGENTIC_EXECUTION]) {
              const record = await workflowsStore.getWorkflowRunById({ runId, workflowName });
              if (!record) continue;
              const snapshot =
                typeof record.snapshot === 'string'
                  ? (JSON.parse(record.snapshot) as WorkflowRunState)
                  : record.snapshot;
              const input = snapshot?.context?.input as DurableAgenticWorkflowInput | undefined;
              if (input?.__workflowKind === 'durable-agent' && input.agentId !== this.id) {
                throw new MastraError({
                  id: 'DURABLE_AGENT_OBSERVE_AGENT_MISMATCH',
                  domain: ErrorDomain.AGENT,
                  category: ErrorCategory.USER,
                  text: `DurableAgent "${this.name}" observe(${runId}): persisted run belongs to agent "${input.agentId}", not "${this.id}".`,
                  details: { agentName: this.name, runId, ownerAgentId: input.agentId },
                });
              }
              // A failed cleanup can leave terminal snapshots behind. Unknown
              // statuses stay observable, including suspension without a lease.
              if (
                !snapshot ||
                !['success', 'failed', 'tripwire', 'canceled', 'bailed', 'skipped'].includes(snapshot.status)
              ) {
                return false;
              }
            }
          }
        }
      }
      return true;
    } catch (error) {
      if (error instanceof MastraError && error.id === 'DURABLE_AGENT_OBSERVE_AGENT_MISMATCH') throw error;
      // Unavailable lifecycle evidence cannot prove that the producer is gone.
      return false;
    }
  }

  /**
   * Subscribe to the raw events of a run's stream, for servers that forward
   * them as they are. Unlike a plain subscription to the run's topic, it drops
   * what an execution that lost the run still publishes and the marker
   * announcing the takeover, so a client never sees either. Resolves once
   * subscribed, with a function that unsubscribes.
   *
   * @internal
   */
  async __subscribeToRunStream(
    runId: string,
    options: { offset?: number; onComplete?: () => void },
    onEvent: (event: AgentStreamEvent) => void,
  ): Promise<() => Promise<void>> {
    const pubsub = this.pubsub;
    const replayFloor = await this.#readReplayFloor(runId, options.offset);
    const keepGeneration = createRunGenerationFilter(replayFloor);
    const topic = AGENT_STREAM_TOPIC(runId);
    type BufferedEvent = { run: () => Promise<void>; reject?: (error: unknown) => void };
    let subscribed = true;
    let activityVersion = 0;
    let bufferingReplay = true;
    const bufferedEvents: BufferedEvent[] = [];
    let replayDrainChain = Promise.resolve();
    const drainBufferedEvents = (finishBuffering: boolean): Promise<void> => {
      const run = replayDrainChain.then(async () => {
        try {
          await replayFloor.refreshReplayFilter?.(true);
          while (bufferedEvents.length > 0) {
            const next = bufferedEvents.shift()!;
            await next.run();
          }
          if (finishBuffering) bufferingReplay = false;
        } catch (error) {
          for (const remaining of bufferedEvents.splice(0)) {
            remaining.reject?.(error);
          }
          if (finishBuffering) bufferingReplay = false;
          throw error;
        }
      });
      replayDrainChain = run.catch(() => {});
      return run;
    };

    // Step-finish events carry only the response messages that changed; rebuild the full list so
    // the frames match what the run's own stream reports. A reader starting at an offset first
    // rebuilds it from the events it skips.
    let responseMessages: ResponseMessagesReplay = { messages: [] };
    const offset = options.offset;
    if (offset !== undefined && offset > 0 && pubsub.supportsOffsets) {
      try {
        const skipped = (await pubsub.getHistory(topic, 0)).filter(
          event => typeof event.index === 'number' && event.index < offset,
        );
        responseMessages = replayResponseMessages(skipped);
      } catch (error) {
        this.logger.warn(`[DurableAgent] Couldn't read run ${runId}'s history before offset ${offset}`, { error });
      }
    }

    const deliver = (event: AgentStreamEvent) => {
      activityVersion++;
      if (
        !subscribed ||
        event.type === AgentStreamEventTypes.OWNERSHIP_CLAIMED ||
        event.type === AgentStreamEventTypes.ITERATION_START
      )
        return;
      const chunk = event.type === AgentStreamEventTypes.CHUNK ? (event.data as AgentChunkEventData) : undefined;
      if (chunk?.type === 'step-finish' && chunk.payload) {
        event = {
          ...event,
          data: {
            ...chunk,
            payload: withRebuiltResponseMessages(
              responseMessages,
              chunk.payload as unknown as AgentStreamStepFinishPayload,
            ),
          },
        };
      }
      // Keep `index`: the observe route forwards it on each frame so clients can resume at index + 1.
      onEvent(event);
    };
    const filterEvent = (streamEvent: AgentStreamEvent) => {
      const filterGeneration = () => {
        const keep = keepGeneration(streamEvent);
        if (typeof keep === 'boolean') {
          if (keep) deliver(streamEvent);
          return;
        }
        return keep.then(kept => {
          if (kept) deliver(streamEvent);
        });
      };
      const keepReplay = replayFloor.keepReplayEvent?.(streamEvent);
      if (keepReplay === undefined || keepReplay === true) return filterGeneration();
      if (keepReplay === false) return;
      return keepReplay.then(keep => {
        if (keep) return filterGeneration();
      });
    };
    // Replayed frames are held until attachment finishes and the claim history
    // is refreshed; a claim can arrive partway through replay. Acknowledge only
    // after filtering and delivery, including frames that are dropped.
    const acknowledge = withAck(event => filterEvent(event as AgentStreamEvent));
    const callback: ReturnType<typeof withAck> = (event, ...args) => {
      if (!subscribed) return args[0]?.() ?? Promise.resolve();
      activityVersion++;
      if (bufferingReplay) {
        const [ack, nack] = args;
        if (pubsub.supportsIndexedReplay && (ack || nack)) {
          let resolveDelivery!: () => void;
          let rejectDelivery!: (error: unknown) => void;
          const settled = new Promise<void>((resolve, reject) => {
            resolveDelivery = resolve;
            rejectDelivery = reject;
          });
          bufferedEvents.push({
            run: async () => {
              try {
                await acknowledge(event, ...args);
                resolveDelivery();
              } catch (error) {
                rejectDelivery(error);
                throw error;
              }
            },
            reject: rejectDelivery,
          });
          void drainBufferedEvents(false).catch(() => {});
          return settled;
        }
        bufferedEvents.push({
          run: async () => {
            await acknowledge(event, ...args);
          },
        });
        return Promise.resolve();
      }
      return acknowledge(event, ...args);
    };
    const unsubscribe = async () => {
      if (!subscribed) return;
      subscribed = false;
      bufferingReplay = false;
      for (const pending of bufferedEvents.splice(0)) {
        await pending.run().catch(() => {});
      }
      await pubsub.unsubscribe(topic, callback);
    };

    try {
      await (options.offset !== undefined
        ? pubsub.subscribeFromOffset(topic, options.offset, callback)
        : pubsub.subscribeWithReplay(topic, callback));
      await drainBufferedEvents(true);

      const reconciledVersion = activityVersion;
      if (options.onComplete && (await this.#isObservationComplete(runId)) && activityVersion === reconciledVersion) {
        options.onComplete();
      }
      return unsubscribe;
    } catch (error) {
      await unsubscribe();
      throw error;
    }
  }

  /**
   * Observe an existing stream.
   * Use this to reconnect to a stream after a network disconnection.
   *
   * To stop observing without affecting the run, call the returned `detach()`
   * or leave the `for await` loop over `fullStream` (break, return, or throw).
   * Both unsubscribe this observer only; the run keeps going and other
   * observers can still replay it. To stop observing when a request is
   * cancelled, wire its signal to `detach`:
   *
   * ```ts
   * const { fullStream, detach } = await agent.observe(runId, { offset });
   * req.signal.addEventListener('abort', detach, { once: true });
   * if (req.signal.aborted) detach();
   * for await (const chunk of fullStream) send(chunk);
   * ```
   *
   * **Warning:** The returned `cleanup()` function destroys the run's registry
   * entries and cached PubSub events (replay history), including for other
   * observers. Only call it when you are done with the run entirely. If the
   * workflow is suspended and you intend to resume later, do not call cleanup —
   * let the auto-cleanup timer handle it after FINISH/ERROR. Auto-cleanup does
   * not fire on SUSPENDED events.
   *
   * Pass `idleTimeoutMs` to bound how long the stream waits on a silent topic:
   * a durable run whose driving process crashed stops emitting chunks but never
   * publishes a terminal event, so without this `observe()` hangs forever on a
   * producerless topic. When the idle timeout fires, the optional `isAlive`
   * probe is consulted first — returning true (e.g. a live run-liveness
   * heartbeat, or a suspended HITL gate) re-arms the timer and keeps waiting,
   * while false/absent terminates the stream with an error chunk. Only an
   * `isAlive` that returns false schedules the run's full cleanup; a bare
   * `idleTimeoutMs` (no `isAlive`) only detaches this observer, so pass
   * `isAlive` if you rely on the timeout to reclaim a crashed run's state. Both
   * options are opt-in; omit them for the current unbounded behavior.
   */
  async observe(
    runId: string,
    options?: {
      /**
       * Inclusive, zero-based PubSub event index. It counts all cached run-topic events, including
       * lifecycle events, not chunks. Omit it to replay all available cached events. Transports
       * without numeric offsets live-tail instead. Skipping earlier text deltas produces partial text
       * and may make structured output fail to parse; beyond retained history, an offset also skips
       * lower-index live events on numeric-offset transports. See
       * https://mastra.ai/reference/agents/durable-agent#observerunid-options.
       */
      offset?: number;
      idleTimeoutMs?: number;
      isAlive?: () => boolean | Promise<boolean>;
      onChunk?: (chunk: ChunkType<TOutput>) => void | Promise<void>;
      experimentalTransform?: MastraStreamTransformOptions<TOutput>;
      onStepFinish?: (result: DurableAgentStepFinishResult) => void | Promise<void>;
      onFinish?: MastraOnFinishCallback<TOutput>;
      onError?: ({ error }: { error: Error | string }) => void | Promise<void>;
      onAbort?: (data: AgentAbortEventData) => void | Promise<void>;
      onSuspended?: (data: AgentSuspendedEventData) => void | Promise<void>;
      /** Close the observed stream when the run suspends rather than waiting for resume. */
      closeOnSuspend?: boolean;
    },
  ): Promise<Omit<DurableAgentStreamResult<TOutput>, 'runId'> & { runId: string; detach: () => void }> {
    let memoryInfo = this.executionRunRegistry.getMemoryInfo(runId);
    // Another Mastra instance's live run under the same id is not observable here.
    let runtimeBindingId =
      this.executionRunRegistry.get(runId)?.runtimeBindingId ??
      getRunRegistryEntry(runId, this.#mastra)?.runtimeBindingId;

    // Track cleanup state to avoid double cleanup
    let cleanedUp = false;
    let terminalCompleted = false;
    let abortPending = false;
    let cleanupRequested = false;
    let autoCleanupTimer: ReturnType<typeof setTimeout> | null = null;
    let streamCleanup: (() => void) | undefined;

    const localEntry = this.executionRunRegistry.get(runId);
    // Bound reads only consult an entry this Mastra instance owns; another instance's run is not ours.
    const boundScopedEntry = () =>
      getRunRegistryEntry(runId, this.#mastra)
        ? getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra)
        : undefined;
    const observedEntry = boundScopedEntry() ?? localEntry;
    const observedFence = observedEntry?.executionFence;

    const performCleanup = () => {
      if (autoCleanupTimer) {
        clearTimeout(autoCleanupTimer);
        autoCleanupTimer = null;
      }
      if (cleanedUp) return;

      streamCleanup?.();
      cleanedUp = true;
      const currentEntry = boundScopedEntry() ?? this.executionRunRegistry.get(runId);
      // A warm resume reuses the same registry entry and binding while replacing
      // `executionFence` (including from `undefined` to a new fence). Never tear
      // down an entry whose live execution fence changed since this observer attached.
      if (
        currentEntry !== observedEntry ||
        currentEntry?.executionFence !== observedFence ||
        (observedFence && (this.#unverifiedReaderFences.has(observedFence) || !observedFence.ownsRunTopics()))
      ) {
        return;
      }
      // Registry teardown stays keyed to the runtime binding observed when this
      // handle was created: a reused runId must never have a newer execution's
      // entry removed by an older observer.
      if (runtimeBindingId) this.#cleanupBoundRun(runId, runtimeBindingId, { expectedEntry: observedEntry });
    };

    const scheduleAutoCleanup = () => {
      if (autoCleanupTimer || cleanedUp || this.cleanupTimeoutMs === 0) return;
      autoCleanupTimer =
        (observedFence
          ? this.#scheduleReaderCleanup(observedFence, performCleanup)
          : this.__getStreamBus().scheduleCleanup(performCleanup)) ?? null;
    };

    const completeTerminalLifecycle = () => {
      terminalCompleted = true;
      abortPending = false;
      if (cleanupRequested) {
        performCleanup();
      } else {
        scheduleAutoCleanup();
      }
    };

    const observedAgentSpan = observedEntry?.resumeAgentSpan ?? observedEntry?.agentSpan;
    let structuredOutput = observedEntry?.structuredOutput;
    let observedAgent = (observedEntry?.agent ?? this.#wrappedAgent) as Agent<any, any, any, any>;
    let outputProcessors = observedEntry?.outputProcessors;
    const processorStates = observedEntry?.processorStates;
    let returnScorerData = observedEntry?.returnScorerData;
    let requestContext = observedEntry?.requestContext;
    let messageList = observedEntry?.messageList ?? this.executionRunRegistry.getMessageList(runId);
    // Worker entries can carry runtime dependencies without the caller's live transcript.
    const liveEntry = messageList ? observedEntry : undefined;
    if (liveEntry?.agentId !== undefined && liveEntry.agentId !== this.id) {
      throw new MastraError({
        id: 'DURABLE_AGENT_OBSERVE_AGENT_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" observe(${runId}): live run belongs to agent "${liveEntry.agentId}", not "${this.id}".`,
        details: { agentName: this.name, runId, ownerAgentId: liveEntry.agentId },
      });
    }
    let workflowInput: DurableAgenticWorkflowInput | undefined;
    let loopSnapshot: WorkflowRunState | undefined;
    let workflowInputSnapshot: WorkflowRunState | undefined;
    const workflowsStore = !liveEntry ? await this.#mastra?.getStorage()?.getStore('workflows') : undefined;

    if (!structuredOutput || !liveEntry) {
      const snapshotStore = workflowsStore ?? (await this.#mastra?.getStorage()?.getStore('workflows'));

      for (const workflowName of [DurableStepIds.AGENTIC_LOOP, DurableStepIds.AGENTIC_EXECUTION]) {
        const persisted = await snapshotStore?.getWorkflowRunById({ runId, workflowName });
        if (!persisted) continue;

        const snapshot =
          typeof persisted.snapshot === 'string'
            ? (JSON.parse(persisted.snapshot) as WorkflowRunState)
            : persisted.snapshot;
        if (workflowName === DurableStepIds.AGENTIC_LOOP) loopSnapshot = snapshot;
        const persistedInput = snapshot?.context?.input as DurableAgenticWorkflowInput | undefined;
        if (persistedInput?.__workflowKind !== 'durable-agent') continue;

        workflowInput = persistedInput;
        workflowInputSnapshot = snapshot;
        runtimeBindingId ??= persistedInput.runtimeBindingId;
        break;
      }
    }

    if (!liveEntry && workflowInput && workflowInput.agentId !== this.id) {
      throw new MastraError({
        id: 'DURABLE_AGENT_OBSERVE_AGENT_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" observe(${runId}): persisted run belongs to agent "${workflowInput.agentId}", not "${this.id}".`,
        details: { agentName: this.name, runId, ownerAgentId: workflowInput.agentId },
      });
    }

    if (!structuredOutput && workflowInput) {
      const persistedStructuredOutput = workflowInput.options?.structuredOutput;
      if (persistedStructuredOutput?.schema) {
        const { errorStrategy, fallbackValue, ...rest } = persistedStructuredOutput;
        const schema = toStandardSchema<{}>(persistedStructuredOutput.schema);
        // A non-JSON-safe fallbackValue is not persisted; keep the default strategy then.
        structuredOutput =
          errorStrategy === 'fallback'
            ? fallbackValue === undefined
              ? { ...rest, schema }
              : { ...rest, schema, errorStrategy, fallbackValue: fallbackValue as {} }
            : { ...rest, schema, errorStrategy };
      }
    }

    if (!liveEntry && workflowInput) {
      requestContext = workflowInput.requestContextEntries
        ? new RequestContext(
            Object.entries(workflowInput.requestContextEntries) as Iterable<readonly [string, unknown]>,
          )
        : new RequestContext();

      const messageListMemoryInfo = (
        workflowInput.messageListState as { memoryInfo?: { threadId?: string; resourceId?: string } } | undefined
      )?.memoryInfo;
      const threadId = workflowInput.state?.threadId ?? messageListMemoryInfo?.threadId;
      const resourceId = workflowInput.state?.resourceId ?? messageListMemoryInfo?.resourceId;
      memoryInfo = threadId && resourceId ? { threadId, resourceId } : undefined;

      if (threadId && resourceId) {
        requestContext.set('MastraMemory', {
          thread: { id: threadId },
          resourceId,
          memoryConfig: workflowInput.state?.memoryConfig,
        });
      } else {
        requestContext.delete('MastraMemory');
      }

      messageList = new MessageList({ threadId, resourceId });
      try {
        const snapshot = workflowInputSnapshot ?? loopSnapshot;
        const storedState = workflowInput.messageListState ?? (snapshot ? latestMessageListState(snapshot) : undefined);
        if (storedState) {
          const initialState = await hydrateMessageListState(
            { getInitData: () => workflowInput!, mastra: this.#mastra },
            storedState,
          );
          messageList.deserialize(initialState);
        }

        if (workflowsStore && snapshot) {
          const inputMessages = messageList.get.input.db();
          const latestState = await this.#loadLatestMessageListState(workflowsStore, runId, snapshot);
          if (latestState) {
            messageList.deserialize(latestState);
            if (messageList.get.input.db().length === 0 && inputMessages.length > 0) {
              messageList.add(inputMessages, 'input');
            }
          }
        }
      } catch (error) {
        this.#mastra
          ?.getLogger?.()
          ?.warn?.(`[DurableAgent] observe(${runId}) messageList deserialize skipped: ${error}`);
      }

      let processorAgent: Agent<any, any, TOutput> = this.#wrappedAgent as Agent<any, any, TOutput>;
      const pinnedVersionId = workflowInput.agentVersionId;
      if (pinnedVersionId && this.#mastra && !this.__isStoredVersionApplied()) {
        const currentVersionId = this.toRawConfig()?.resolvedVersionId;
        if (pinnedVersionId !== currentVersionId) {
          try {
            processorAgent = (await this.#mastra.resolveVersionedAgent(this as unknown as Agent, {
              versionId: pinnedVersionId,
            })) as unknown as Agent<any, any, TOutput>;
          } catch (error) {
            this.#mastra
              .getLogger?.()
              ?.warn?.(
                `[DurableAgent] Failed to resolve pinned agent version for durable observe, using current definition: ${error}`,
              );
          }
        }
      }

      try {
        observedAgent = (processorAgent instanceof DurableAgent ? processorAgent.agent : processorAgent) as Agent<
          any,
          any,
          any,
          any
        >;
        outputProcessors = (await processorAgent.listOutputProcessors(requestContext)) ?? [];
      } catch (error) {
        outputProcessors = [];
        this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] observe(${runId}) processor resolution failed: ${error}`);
      }
      returnScorerData = workflowInput.options?.returnScorerData;
    }

    const replayFloor = await this.#readReplayFloor(runId, options?.offset, options?.closeOnSuspend);

    const stream = createDurableAgentStream<TOutput>({
      agent: observedAgent,
      pubsub: this.pubsub,
      runId,
      messageId: crypto.randomUUID(),
      model: {
        modelId: undefined,
        provider: undefined,
        version: 'v3',
      },
      threadId: memoryInfo?.threadId,
      resourceId: memoryInfo?.resourceId,
      offset: options?.offset,
      closeOnSuspend: options?.closeOnSuspend,
      replayResponseMessagesBeforeOffset: true,
      ...replayFloor,
      idleTimeoutMs: options?.idleTimeoutMs,
      isAlive: options?.isAlive,
      onChunk: options?.onChunk,
      experimentalTransform: options?.experimentalTransform,
      onStepFinish: options?.onStepFinish,
      onFinish: options?.onFinish,
      onStreamFinished: completeTerminalLifecycle,
      onError: async ({ error, runDead }) => {
        try {
          await options?.onError?.({ error });
        } finally {
          // A bare idle timeout (runDead === false) only means this observer
          // stopped hearing from the run — it may still be alive elsewhere, so
          // don't tear down its registry entry or replay history.
          if (runDead !== false) completeTerminalLifecycle();
        }
      },
      onAbort: async data => {
        try {
          await options?.onAbort?.(data);
        } finally {
          completeTerminalLifecycle();
        }
      },
      onSuspended: options?.onSuspended,
      structuredOutput: structuredOutput as any,
      outputProcessors,
      processorStates,
      returnScorerData,
      requestContext,
      tracingContext: observedAgentSpan ? { currentSpan: observedAgentSpan } : undefined,
      messageList,
      // A list loaded from storage has the conversation up to attach. Storage lags the stream, so each later step's
      // response messages come from the stream. A live list is kept current by the run's own steps.
      messageListFollowsStream: () => !liveEntry || !this.executesStepsLocally,
    });
    const { output, ready, detach } = stream;
    streamCleanup = stream.cleanup;

    // This output belongs to this observer alone, so a consumer that stops
    // reading fullStream (break/return/throw out of `for await`) should detach
    // the observer. Delegate to detachFullStreamOnEnd so the inherited getter
    // runs with `this` (the real MastraModelOutput, not the destructurable proxy).
    detachFullStreamOnEnd(output, detach);

    // Wait for subscription to be ready
    try {
      await ready;
      await replayFloor.refreshReplayFilter?.();
      await stream.waitForEventDelivery();
      const reconciledVersion = stream.activityVersion;
      if ((await this.#isObservationComplete(runId)) && stream.activityVersion === reconciledVersion) detach();
    } catch (error) {
      detach();
      throw error;
    }

    // Subscription replay is asynchronous. Revalidate the exact entry after it
    // becomes ready so a run ID rebound during setup cannot hand this observer
    // another execution's run-scoped events.
    let stillObservingSameEntry = false;
    try {
      const currentEntry = boundScopedEntry() ?? this.executionRunRegistry.get(runId);
      // An entry that vanished (its run settled and a deferred cleanup (#25974) released it) is
      // not a rebind: nothing else holds the identifier. A different entry is.
      stillObservingSameEntry =
        currentEntry === observedEntry || (observedEntry !== undefined && currentEntry === undefined);
    } catch {
      // A rebound binding is normalized to the public conflict below.
    }
    if (!stillObservingSameEntry) {
      performCleanup();
      this.#throwRunIdConflict(runId);
    }

    const cleanup = () => {
      if (abortPending) {
        cleanupRequested = true;
        scheduleAutoCleanup();
        return;
      }
      performCleanup();
    };

    // observe() doesn't own the run's lifecycle, but the returned `abort` can
    // still stop the exact execution observed when this handle was created.
    // Never resolve the current binding/controller at click time: the run ID
    // may have been reused by then.
    const observedAbortController =
      observedEntry?.abortController ?? this.executionRunRegistry.get(runId)?.abortController;
    const abort = async (reason?: unknown) => {
      // A terminal event is still expected after an abort; hold cleanup until it
      // arrives so the observer keeps seeing the run's final chunks.
      abortPending = !terminalCompleted;
      if (observedAbortController && !observedAbortController.signal.aborted) {
        observedAbortController.abort(reason);
      }
      await this.abortExecution(runId, runtimeBindingId);
    };

    return {
      output,
      get fullStream() {
        return output.fullStream as ReadableStream<any>;
      },
      runId,
      threadId: memoryInfo?.threadId,
      resourceId: memoryInfo?.resourceId,
      traceId: output.traceId,
      spanId: output.spanId,
      cleanup,
      detach,
      abort,
    };
  }

  /**
   * Clear retained pubsub state for a run's topics (cached history and, for
   * persistent transports, the underlying stream). Fire-and-forget: the
   * `clearTopic` contract is best-effort and non-throwing.
   *
   * Clears both the agent stream topic and `workflow.events.v2.<runId>`.
   * The agent stream topic is cleared only here, on both engines. For the
   * workflow events topic the engines differ:
   * - Default engine (`DurableAgent`): no other cleanup exists — without
   *   this, CachingPubSub permanently orphans a no-TTL counter key per
   *   completed run.
   * - Evented engine (`EventedAgent`): the WorkflowEventProcessor also
   *   clears `workflow.events.v2.<runId>` via its own delayed,
   *   restart-guarded terminal cleanup. The two clears overlap safely:
   *   `clearTopic` is idempotent and clearing an empty topic is a no-op.
   *
   * This needs no restart guard of its own — the lifecycle facts are
   * engine-agnostic: cleanup timers arm only on terminal outcomes
   * (FINISH/ERROR/ABORT — never SUSPENDED), `resume()` rejects runs whose
   * snapshot isn't `suspended`, `untilIdle` continuations mint a fresh runId
   * per segment, and cross-process `recover()` can't race a dead process's
   * timer. An execution that lost its run never calls this: the execution
   * that took the run over, in this or another process, may still be writing
   * to the topics, so it clears them when it ends. Caller-supplied IDs are also
   * rejected while either durable workflow has a persisted row; shared
   * persistence is required for supported cross-process execution. Ephemeral
   * no-storage runs are process-local and the binding checks below fence their
   * same-process reuse. No supported flow re-engages a runId after its timer is
   * armed. The one evented-only edge — at-least-once redelivery writing to the
   * workflow events topic after this clear — is covered by the WEP's own
   * cleanup, which reschedules deletion on that run's terminal end.
   */
  #clearPubsubTopic(runId: string, runtimeBindingId: string, entry = getRunRegistryEntry(runId, this.#mastra)): void {
    const publisher = getExecutionStreamOwner({
      runId,
      agentId: this.id,
      mastra: this.#mastra,
      agent: this,
      entry,
    });
    if (publisher) void publisher.cleanup();
    else void this.pubsub.clearTopic(AGENT_STREAM_TOPIC(runId));
    void this.pubsub.clearTopic(AGENT_CONTROL_TOPIC(runId, runtimeBindingId));
    void this.pubsub.clearTopic(`workflow.events.v2.${runId}`);
  }

  /**
   * Clear replay state only while this binding still owns the reused run ID.
   * `keepTopic` leaves the run's topics in place when this execution lost the
   * run (#23734): whoever took it over, in any process, still writes to them.
   */
  #cleanupBoundRun(
    runId: string,
    runtimeBindingId: string,
    { keepTopic = false, expectedEntry }: { keepTopic?: boolean; expectedEntry?: RunRegistryEntry } = {},
  ): void {
    // A lost execution's late cleanup must not remove a successor that reused the binding.
    const current = getGlobalRunRegistryEntry(runId, this.#mastra);
    if (expectedEntry !== undefined && current !== undefined && current !== expectedEntry) return;
    const entryForTopic = expectedEntry ?? getBoundRunRegistryEntry(runId, runtimeBindingId, this.#mastra);
    const cleanedLocal = this.executionRunRegistry.cleanupBound(runId, runtimeBindingId);
    const cleanedGlobal = deleteBoundRunRegistryEntry(runId, runtimeBindingId, expectedEntry);
    if ((cleanedLocal || cleanedGlobal) && !keepTopic) {
      this.#clearPubsubTopic(runId, runtimeBindingId, entryForTopic);
    }
  }

  async #recoverySupersededFrom(
    workflowsStore: WorkflowsStorage,
    runId: string,
    parentSnapshot: WorkflowRunState,
  ): Promise<number | undefined> {
    try {
      // Evented iterations have their own run id; the parent records the active one.
      const nestedRunId = parentSnapshot.context?.[DurableStepIds.AGENTIC_EXECUTION]?.metadata?.nestedRunId;
      const nested = await workflowsStore.getWorkflowRunById({
        runId: typeof nestedRunId === 'string' ? nestedRunId : runId,
        workflowName: DurableStepIds.AGENTIC_EXECUTION,
      });
      const snapshot = typeof nested?.snapshot === 'string' ? JSON.parse(nested.snapshot) : nested?.snapshot;
      if (!snapshot || snapshot.context?.[DurableStepIds.LLM_EXECUTION]?.status === 'success') return;
      const stepIndex = snapshot.context?.input?.iterationCount;
      if (typeof stepIndex !== 'number') return;
      const history = (await this.pubsub.getHistory(AGENT_STREAM_TOPIC(runId), 0)) as AgentStreamEvent[];
      const starts = history.filter(
        event =>
          (event.type === AgentStreamEventTypes.ITERATION_START || event.type === AgentStreamEventTypes.STEP_START) &&
          event.stepIndex === stepIndex,
      );
      const latestGeneration = starts.reduce<number | undefined>(
        (latest, event) =>
          typeof event.generation === 'number' ? Math.max(latest ?? event.generation, event.generation) : latest,
        undefined,
      );
      return (
        starts.find(
          event => event.type === AgentStreamEventTypes.ITERATION_START && event.generation === latestGeneration,
        ) ?? starts.find(event => event.generation === latestGeneration)
      )?.index;
    } catch (error) {
      this.logger.warn(`[DurableAgent] recover(${runId}) couldn't locate the uncheckpointed stream tail`, { error });
      return undefined;
    }
  }

  /**
   * Resolve the replay position for this run's stream topic.
   * Returns the cached event count when history is available, or `latest` when it is unavailable.
   * Resume and recovery use this position so they don't re-deliver events emitted by the prior segment
   * (notably the SUSPENDED chunk that paused it) from a persistent transport.
   */
  async #getPubsubOffset(runId: string): Promise<number | 'latest'> {
    const pubsub = this.pubsub as PubSub & {
      getHistory?: (topic: string) => Promise<unknown[]>;
    };
    if (typeof pubsub.getHistory !== 'function') return 'latest';
    try {
      const history = await pubsub.getHistory(AGENT_STREAM_TOPIC(runId));
      if (!Array.isArray(history) || history.length === 0) return 'latest';
      // Indices are opaque cursors, not list positions: a log recreated after
      // expiry is epoch-seeded (see MastraServerCache.listPushIndexed), so the
      // boundary is one past the newest numbered frame.
      let newest = -1;
      for (const event of history) {
        const index = (event as { index?: unknown })?.index;
        if (typeof index === 'number' && index > newest) newest = index;
      }
      return newest >= 0 ? newest + 1 : 'latest';
    } catch {
      return 'latest';
    }
  }

  /** The wrapper runs its own workflow instead of the engine's. */
  protected override forgetStoppedRun(runId: string): void {
    this.#workflow?.__forgetRun(runId);
  }

  /**
   * Get the workflow instance for direct execution.
   * Lazily creates the workflow and registers Mastra on it (needed for
   * getAgentById in execution steps).
   */
  getWorkflow() {
    if (!this.#workflow) {
      this.warnOnRiskyPersistencePolicy();
      this.#warnOnUnsupportedStorageVersion();
      this.#workflow = this.createWorkflow();
      // Register mastra on the workflow so execution steps can access agents/tools.
      // DurableAgent goes through the normal Agent registration path (not the durable wrapper
      // path that calls addWorkflow), so the workflow isn't registered in Mastra's #workflows.
      // We set mastra directly here instead.
      if (this.#mastra) {
        this.#workflow.__registerMastra(this.#mastra);
        this.#workflow.__registerPrimitives({
          logger: this.#mastra.getLogger(),
          storage: this.#mastra.getStorage(),
        });
        // Evented engine: the WorkflowEventProcessor resolves workflows by id
        // from Mastra's registries, so the loop workflow must be discoverable
        // there. Register it as an (unscoped) internal workflow — it's a
        // per-agent singleton. Without this, every run's events would be
        // unresolvable and the run would hang. Uses the resolved engine so
        // this stays consistent with the workflow instance just created.
        //
        // `distributed`: every process sharing this Mastra setup registers the
        // same loop, so a dedicated worker process can run it. Keeping its
        // events local would strand runs started in a process without workers.
        if (this.resolveWorkflowEngine() === 'evented') {
          this.#mastra.__registerInternalWorkflow(this.#workflow, undefined, { distributed: true });
          warnProcessLocalServerCache(this.#mastra);
        }
      }
    }
    return this.#workflow;
  }

  /** Tell an agent that asks for storage version 2 when its store can only keep version 1 runs. */
  #warnOnUnsupportedStorageVersion(): void {
    if (this.#storageVersion !== 2) return;
    // Workflow creation is synchronous; inspect the registered store without initializing it.
    const storage = this.#mastra?.getStorage();
    const workflowsStore = storage?.stores?.workflows;
    if (!workflowsStore || workflowsStore.supportsRunJournal()) return;
    this.guardrailLogger?.warn(
      `DurableAgent '${this.id}' sets storageVersion: 2, which ${storage?.name ?? 'the configured'} storage ` +
        `doesn't support yet; storing new runs as version 1.`,
    );
  }

  /**
   * One-time guardrail warnings for user-supplied `shouldPersistSnapshot`
   * policies. Probes the predicate with an empty `stepResults`, so predicates
   * that read `stepResults` may probe inaccurately — the warnings are
   * best-effort and never block execution.
   *
   * Subclasses that ignore the user predicate (EventedAgent) override this
   * with their own warning.
   *
   * @internal
   */
  protected warnOnRiskyPersistencePolicy(): void {
    if (this.#warnedPersistencePolicy) return;
    this.#warnedPersistencePolicy = true;
    const predicate = this.userShouldPersistSnapshot;
    if (!predicate) return;
    const probe = (workflowStatus: WorkflowRunStatus): boolean => {
      try {
        return predicate({ workflowStatus, stepResults: {} });
      } catch {
        // The predicate depends on data the probe can't fake — assume it
        // persists rather than emitting a false-positive warning.
        return true;
      }
    };
    if (!probe('suspended') || !probe('paused')) {
      this.guardrailLogger?.warn(
        `DurableAgent '${this.id}': the custom shouldPersistSnapshot policy does not persist 'suspended'/'paused' snapshots. ` +
          `Suspended runs cannot be resumed — human-in-the-loop flows will break.`,
      );
    }
    if (this.#mastra?.recoveryConfig?.durableAgents === 'auto' && !probe('running')) {
      this.guardrailLogger?.warn(
        `DurableAgent '${this.id}': recovery.durableAgents is 'auto' but the custom shouldPersistSnapshot policy does not persist 'running' snapshots. ` +
          `In-flight runs of this agent are invisible to crash recovery (listActiveRuns/recoverActiveRuns).`,
      );
    }
  }

  /**
   * Logger for the persistence-policy guardrail warnings. The durable
   * registration path rewires the *underlying* agent's logger but not the
   * wrapper's, so prefer the Mastra-configured logger (which also respects
   * `logger: false`) and fall back to the base logger for unregistered
   * agents.
   *
   * @internal
   */
  protected get guardrailLogger() {
    return this.#mastra?.getLogger() ?? this.logger;
  }

  /**
   * @deprecated Use `stream(messages, { untilIdle: true })` instead.
   *
   * Stream until all background tasks complete and the agent is idle.
   * Mirrors the regular Agent's streamUntilIdle but adapted for durable execution.
   */
  // @ts-expect-error - Intentionally different return type for durable execution
  override async streamUntilIdle<OUTPUT = TOutput>(
    messages: MessageListInput,
    streamOptions?: DurableAgentStreamOptions<OUTPUT> & { maxIdleMs?: number },
  ): Promise<DurableAgentStreamResult<OUTPUT>> {
    const { maxIdleMs, ...options } = streamOptions ?? {};
    return (this.stream as any)(messages, {
      ...options,
      untilIdle: maxIdleMs === undefined ? true : { maxIdleMs },
    }) as Promise<DurableAgentStreamResult<OUTPUT>>;
  }

  /**
   * Prepare for durable execution without starting it.
   */
  async prepare(
    messages: MessageListInput,
    options?: AgentExecutionOptions<TOutput>,
  ): Promise<DurableAgentPreparationResult> {
    messages = snapshotAgentExecutionValue(messages);
    options = options
      ? snapshotAgentExecutionOptions(options, [
          'runId',
          'toolCallId',
          'requestContext',
          'memory',
          'versions',
          '_resolvedDefaultOptions',
        ])
      : undefined;
    let releaseRunIdReservation: (() => void) | undefined;
    let preparation: PreparationResult<TOutput>;
    let cleanup = () => {};
    try {
      if (options?.runId !== undefined) {
        validateMaxSteps(options.maxSteps, this.logger);
        if (options.runId.trim().length === 0) {
          throw new Error('DurableAgent runId must be a non-empty string.');
        }
        await this.#assertPublicAgentResumePreflight({
          requestContext: options.requestContext,
          memory: options.memory,
          runId: options.runId,
          actor: options.actor,
        });
        releaseRunIdReservation = await this.#reserveRunId(options.runId);
      }
      preparation = await prepareForDurableExecution<TOutput>({
        agent: this.#wrappedAgent as Agent<string, any, TOutput>,
        signalAgent: this,
        durableAgentId: this.id,
        durableAgentName: this.name,
        messages,
        options,
        durableRequestContextKeys: this.#durableRequestContextKeys,
        runId: options?.runId,
        requestContext: options?.requestContext,
        logger: this.logger,
        mastra: this.#mastra,
      });
      preparation.workflowInput.runtimeResolution = 'registry-required';

      const privatePreparation = this.#createPrivatePreparation(preparation);
      privatePreparation.registryEntry.agentId = this.id;
      privatePreparation.registryEntry.messageList = privatePreparation.messageList;
      this.#coordinateRegistryCleanup(privatePreparation.runId, privatePreparation.registryEntry);
      this.#preparedExecutions.set(privatePreparation.runId, {
        requestFingerprint: this.#preparedRequestFingerprint(messages, options),
        integrityFingerprint: this.#preparedExecutionIntegrityFingerprint(privatePreparation),
        preparation: privatePreparation,
      });
      registerGlobalRunRegistryEntry(privatePreparation.runId, privatePreparation.registryEntry, this.#mastra);
      this.executionRunRegistry.registerWithMessageList(
        privatePreparation.runId,
        privatePreparation.registryEntry,
        privatePreparation.messageList,
        {
          threadId: privatePreparation.threadId,
          resourceId: privatePreparation.resourceId,
        },
      );
      await this.#attachStreamPublisher(privatePreparation.runId, {
        threadId: privatePreparation.threadId,
        resourceId: privatePreparation.resourceId,
      });
      let cleanupRequested = false;
      cleanup = () => {
        if (cleanupRequested) return;
        const current = this.#preparedExecutions.get(privatePreparation.runId);
        if (current?.preparation !== privatePreparation) return;
        cleanupRequested = true;
        privatePreparation.registryEntry.cleanup?.();
      };
    } finally {
      releaseRunIdReservation?.();
    }

    return {
      runId: preparation.runId,
      messageId: preparation.messageId,
      workflowInput: preparation.workflowInput,
      threadId: preparation.threadId,
      resourceId: preparation.resourceId,
      cleanup,
    };
  }

  /**
   * Get the durable workflows required by this agent.
   * Called by Mastra during agent registration.
   * @internal
   */
  getDurableWorkflows() {
    return [this.getWorkflow()];
  }

  /**
   * Set the Mastra instance.
   * Called by the durable agent registration path in addAgent().
   * Delegates to __registerMastra so the pubsub wiring and agent
   * registration happen regardless of which entry point is called first.
   * @internal
   */
  __setMastra(mastra: Mastra): void {
    this.__registerMastra(mastra);
  }

  /**
   * Register the Mastra instance.
   * Called by Mastra during agent registration (normal Agent path).
   *
   * Also wires mastra.pubsub as the inner pubsub (if the user didn't provide
   * a custom one), so that the OBSERVE_AGENT_STREAM_ROUTE handler can subscribe
   * to the same PubSub instance that this agent publishes to.
   * @internal
   */
  __registerMastra(mastra: Mastra): void {
    super.__registerMastra(mastra);
    this.#mastra = mastra;
    // Also set on wrapped agent
    this.#wrappedAgent.__registerMastra(mastra);
    this.#wrapperStreamBus?.registerMastra(mastra.pubsub);
  }
}
