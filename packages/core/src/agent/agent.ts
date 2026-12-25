/** Docs for this @mastra/core version are bundled at node_modules/@mastra/core/dist/docs/SKILL.md. Read it before guessing APIs from these types. */

import { randomUUID } from 'node:crypto';
import type { UIMessage } from '@internal/ai-sdk-v4';
import type { ModelMessage } from '@internal/ai-sdk-v5';
import { wrapSchemaWithNullTransform } from '@mastra/schema-compat';
import type { StandardSchemaWithJSON } from '@mastra/schema-compat/schema';
import type { JSONSchema7 } from 'json-schema';
import { z } from 'zod/v4';
import type { MastraPrimitives, MastraUnion } from '../action';
import { controllerRunRequestContext } from '../agent-controller/worker-run-binding';
import type { ActorSignal } from '../auth/ee';
import { MastraFGAPermissions } from '../auth/ee';
import type { AgentBackgroundConfig, ToolBackgroundConfig } from '../background-tasks';
import { MastraBase } from '../base';
import type { MastraBrowser } from '../browser/browser';
import type { BrowserContext } from '../browser/processor';
import { AgentChannels } from '../channels/agent-channels';
import type { ChannelConfig } from '../channels/types';
import { MastraError, ErrorDomain, ErrorCategory } from '../error';
import type {
  ScorerRunInputForAgent,
  ScorerRunOutputForAgent,
  MastraScorers,
  MastraScorer,
  ScoringSamplingConfig,
} from '../evals';
import { runScorer } from '../evals/hooks';
import type { ScoringFilter } from '../evals/predicate';
import { validateScoringPredicate } from '../evals/predicate';
import { withAck } from '../events/acking-callback';
import { EventEmitterPubSub } from '../events/event-emitter';
import type { PubSub } from '../events/pubsub';
import { reachesOtherProcesses } from '../events/reach';
import type { Knowledge } from '../knowledge';
import { HELD_SCOPES_STATE_ID, HeldScopesStateProcessor } from '../knowledge/held-scopes-state-processor';
import { KNOWLEDGE_INSTRUCTIONS_PROCESSOR_ID, KnowledgeInstructionsProcessor } from '../knowledge/instructions';
import { PINNED_KNOWLEDGE_STATE_ID } from '../knowledge/pinned';
import { PinnedStateProcessor } from '../knowledge/pinned-state-processor';
import type { KnowledgeRunContext } from '../knowledge/run';
import type { CoreMessage } from '../llm';
import { resolveModelConfig } from '../llm';
import { MastraLLMV1 } from '../llm/model';
import type {
  GenerateObjectResult,
  GenerateTextResult,
  StreamObjectResult,
  StreamTextResult,
} from '../llm/model/base.types';
import { validateModelTimeoutSettings } from '../llm/model/model-settings';
import type { MastraModelSettings } from '../llm/model/model-settings';
import { MastraLLMVNext } from '../llm/model/model.loop';
import type { ProviderOptions } from '../llm/model/provider-options';
import { mergeProviderOptions } from '../llm/model/provider-options';
import { ModelRouterLanguageModel } from '../llm/model/router';
import type {
  MastraLanguageModel,
  MastraLegacyLanguageModel,
  MastraModelConfig,
  WidenedMastraModelConfig,
} from '../llm/model/shared.types';
import { RegisteredLogger } from '../logger';
import { AGENTIC_EXECUTION_WORKFLOW_ID, AGENTIC_LOOP_WORKFLOW_ID } from '../loop/loop-builder';
import { networkLoop } from '../loop/network';
import { recordDelegationFailure } from '../loop/shared/delegation-outcome';
import { executionFailureTermination } from '../loop/shared/execution-outcome';
import {
  getRunStreamSlot,
  getScopeStreamSlot,
  untilIdleHandlesBackgroundTask,
} from '../loop/shared/stream-until-idle-helpers';
import { findLatestSuspendedAutoResume, listSuspendedAutoResumeEntries } from '../loop/suspended-run-auto-resume';
import type { AgenticLoopEditedApprovalResumeLoader, AgentLoopResumeClaim } from '../loop/types';
import { withDefaultToolCallConcurrencyLimit } from '../loop/workflows/agentic-execution/tool-call-concurrency';
import type { Mastra } from '../mastra';
import { mastraCtorHolder } from '../mastra/mastra-ctor-holder';
import { DEFAULT_RESTART_CONCURRENCY, runWithConcurrency } from '../mastra/run-with-concurrency';
import type { VersionOverrides } from '../mastra/types';
import { persistGeneratedMessages } from '../memory/internal';
import type { MastraMemory } from '../memory/memory';
import { normalizeMessageHistoryConfig } from '../memory/message-history-config';
import { getMemoryRunState } from '../memory/run-state';
import { isSystemReminderMessage } from '../memory/system-reminders';
import { checkThreadFGA } from '../memory/thread-fga';
import { parseMemoryRequestContext } from '../memory/types';
import type { MemoryConfig, MemoryConfigInternal } from '../memory/types';
import type { NotificationDeliveryPolicyInput } from '../notifications/delivery-policy';
import { resolveDeliveryFailureUpdate, resolveNotificationDeliveryDecision } from '../notifications/delivery-policy';
import { notificationIdForIdempotencyKey } from '../notifications/idempotency';
import { applyNotificationRoutingRequirement } from '../notifications/routing';
import {
  createNotificationSignal,
  createNotificationSummarySignal,
  summarizeNotifications,
} from '../notifications/signals';
import type {
  NotificationDeliveryDecision,
  NotificationRecord,
  SendNotificationSignalInput,
} from '../notifications/types';
import { requeueNotificationIfWakeFails } from '../notifications/wake-outcome';
import type {
  AnySpan,
  DefinitionSource,
  TracingProperties,
  ObservabilityContext,
  ResumeTracingContext,
  TracingContext,
  TracingPolicy,
  AIModelGenerationSpan,
  ExportedSpan,
  Span,
} from '../observability';
import {
  InternalSpans,
  SpanType,
  executeWithContext,
  createObservabilityContext,
  resolveCurrentSpan,
  resolveObservabilityContext,
  getResumeTracingContext,
  getWorkflowResumeTracingContext,
} from '../observability';
import type {
  ErrorProcessorOrWorkflow,
  InputProcessorOrWorkflow,
  LLMRequestProcessorOrWorkflow,
  OutputProcessorOrWorkflow,
  ProcessorWorkflow,
  ProcessorWorkflowPhase,
  Processor,
} from '../processors/index';
import {
  ProcessorStepSchema,
  getProcessorWorkflowPhases,
  isProcessorWorkflow,
  processorWorkflowHasPhaseRestrictions,
  processorWorkflowRequiresDurableExecution,
  setProcessorWorkflowPhases,
} from '../processors/index';
import { SkillsProcessor } from '../processors/processors/skills';
import { WorkspaceInstructionsProcessor } from '../processors/processors/workspace-instructions';
import type { ProcessorState } from '../processors/runner';
import { ProcessorRunner } from '../processors/runner';
import { defaultStabilityErrorProcessors, STABILITY_ERROR_PROCESSOR_IDS } from '../processors/stability-defaults';
import type { ProcessorStepOutput } from '../processors/step-schema';
import { REPROCESS_PART_KEY, takeHeldParts } from '../processors/stream-reprocess';
import {
  RequestContext,
  withoutLiveRequestKeys,
  MASTRA_INHERITED_MEMORY_KEY,
  MASTRA_RESOURCE_ID_KEY,
  MASTRA_SCOPES_KEY,
  MASTRA_THREAD_ID_KEY,
  MASTRA_VERSIONS_KEY,
} from '../request-context';
import { getRequestContextInputSource } from '../request-context/input-source';
import type { DeclaredAgentSchedule } from '../schedules/define';
import type { InferStandardSchemaOutput } from '../schema';
import {
  toStandardSchema,
  standardSchemaToJSONSchema,
  jsonSchemaValidatorLoading,
  jsonSchemaValidatorReady,
} from '../schema';
import type { SignalProvider } from '../signals/signal-provider';
import { resolveAgentSkills, mergeWorkspaceSkills } from '../skills/agent-skills-resolver';
import type { AgentSkillsInput, AgentSkillsResolver, SkillInput } from '../skills/types';
import { InMemoryStore } from '../storage';
import type { WorkflowsStorage } from '../storage';
import type { GoalObjectiveRecord } from '../storage/domains/thread-state/base';
import type { ChunkType, MastraAgentNetworkStream, MastraOnFinishCallback } from '../stream';
import { ChunkFrom } from '../stream';
import { structuredOutputSourceDecision, usesOpenAIStrictJsonSchema } from '../stream/aisdk/v5/execute';
import type { FullOutput, MastraModelOutput } from '../stream/base/output';
import { carryToolTerminalSource } from '../stream/base/tool-terminal-source';
import type { ToolCallChunk, DelegatedPauseIdentity, MastraStreamTransformOptions } from '../stream/types';
import { createTool } from '../tools';
import {
  createWebSearchProviderTool,
  normalizeWebSearchProvider,
  isWebSearchTool,
  resolveWebSearchProviderTool,
} from '../tools/builtin/web-search';
import { normalizeToolPayloadTransformPolicy, resolveRunToolPayloadTransform } from '../tools/payload-transform';
import type { ToolToConvert } from '../tools/tool-builder/builder';
import { unwrapToolsFromHooks, wrapToolsWithHooks } from '../tools/tool-hooks';
import { isMastraTool, isProviderTool, markAgentWorkflowTool, markApprovalExempt } from '../tools/toolchecks';
import type { CoreTool, ToolHooks, ToolPayloadTransformPolicy } from '../tools/types';
import { storedToolResult, validateToolInput } from '../tools/validation';
import type { DynamicArgument } from '../types';
import type { ToolOptions } from '../utils';
import { makeCoreTool, createMastraProxy, ensureToolProperties, deepMerge, refreshStepToolsForCaller } from '../utils';
import { resolveDynamicArgument } from '../utils/dynamic-argument';
import type { IMastraVoice } from '../voice';
import { DefaultVoice } from '../voice';
import { TRANSIENT_EXECUTION_SYMBOL } from '../workflows/constants';
import { createWorkflow } from '../workflows/create';
import { isUndispatched } from '../workflows/evented/helpers';
import { loadStepResults, residentStepResults } from '../workflows/run-journal';
import type { Step } from '../workflows/step';
import type { OutputWriter, WorkflowResult, WorkflowRunState, WorkflowRunStatus } from '../workflows/types';
import { waitForSuspendedSnapshot, RESUME_SNAPSHOT_WAIT_STATUSES } from '../workflows/utils';
import type { AnyWorkflow } from '../workflows/workflow';
import { createStepFromProcessor, isProcessor } from '../workflows/workflow';
import type { AnyWorkspace } from '../workspace';
import { createWorkspaceTools } from '../workspace';
import { ThreadStateFileReadTracker } from '../workspace/filesystem/thread-state-read-tracker';
import type { SkillFormat } from '../workspace/skills';
import { createSkillTools } from '../workspace/skills';
import type { Skill, SkillMetadata, WorkspaceSkills } from '../workspace/skills/types';
import { AgentLegacyHandler } from './agent-legacy';
import type {
  AgentDefaultOptions,
  AgentExecutionOptions,
  AgentExecutionOptionsBase,
  AgentStreamOutput,
  InnerAgentExecutionOptions,
  MultiPrimitiveExecutionOptions,
  NetworkOptions,
  DelegationConfig,
  DelegationStartContext,
  DelegationStartResult,
  DelegationCompleteContext,
  DelegationHookError,
} from './agent.types';
import {
  enforceChannelToolFence,
  isHarnessChannelBoundTurn,
  readChannelToolFence,
  stampChannelToolFence,
} from './channel-tool-fence';
import type { DelegationRefInput, DelegationRefRegistry } from './delegation-refs';
import { createDelegationRefRegistry, resolveDelegationRefs } from './delegation-refs';
import {
  publishAbortRequest as publishBoundAbortRequest,
  releaseRemoteAbortListener,
  requestBoundAcknowledgedAbort,
} from './durable/abort-transport';
import {
  AgentStreamEventTypes,
  DurableStepIds,
  RECOVER_SHUTDOWN_ERROR_ID,
  RECOVER_SNAPSHOT_NOT_FOUND_ERROR_ID,
  RECOVER_CHECKPOINT_NOT_AVAILABLE_ERROR_ID,
  RECOVER_RUN_SUSPENDED_ERROR_ID,
} from './durable/constants';
import type { DurableAgent } from './durable/durable-agent';
import { runDurableStreamUntilIdle, runResumeDurableStreamUntilIdle } from './durable/durable-stream-until-idle';
import { executionEngineClass } from './durable/execution-engine';
import type {
  CloseParkedSignalsOptions,
  DefaultAgentExecutionEngine,
  ExecutionCompletion,
  InheritedExecutionOptions,
  StrictCancelIdentity,
  TerminalPublishWrapper,
} from './durable/execution-engine';
import type { DurableExecutionClaim, ExecutionFence } from './durable/execution-fence';
import {
  EXECUTION_ABANDONED_ERROR_ID,
  EXECUTION_CONFLICT_ERROR_ID,
  fencePubSub,
  getExecutionClaim,
  setExecutionClaim,
  producedThreadStream,
} from './durable/execution-fence';
import {
  boundedThreadWrite,
  producedThreadWrite,
  writeProducedThreadParts,
} from './durable/execution-stream-publisher';
import type { ProducedThreadWrite } from './durable/execution-stream-publisher';
import { createLocalRequestReader } from './durable/local-request-reader';
import { detachFullStreamOnEnd } from './durable/observe-full-stream';
import type { PreparationOptions, PreparationResult } from './durable/preparation';
import {
  closeUnstartedSignalRun,
  prepareForDurableExecution,
  SCOPES_ALREADY_APPLIED,
  DISALLOW_PROCESSORS_FOR_COLD_RESUME,
  RESUMED_RUNTIME_BINDING_ID,
  RESUMED_SIGNALS_STORED,
  RESUMED_SPAN_DATA,
} from './durable/preparation';
import { createRunAbortController } from './durable/run-abort';
import { createRunCleanup } from './durable/run-cleanup';
import { recordRunSavedMessages } from './durable/run-message-refs';
import {
  getExecutionSegment,
  getRunRegistryEntry,
  ExtendedRunRegistry,
  isRunIdReboundFrom,
  markResumeInFlight,
  deleteBoundRunRegistryEntry,
  deleteRunRegistryEntry,
  setRunRegistryEntry,
} from './durable/run-registry';
import { canceledRunExecutionKey, DurableRunRuntime } from './durable/run-runtime';
import {
  carrySegmentAutoResume,
  segmentAutoResume,
  carrySegmentCallOutputProcessors,
  carrySegmentSpans,
  openedSegment,
} from './durable/segment-spans';
import type { SegmentSpanData } from './durable/segment-spans';
import {
  durableSnapshotPairIsConsistent,
  getDurableSuspendedToolCalls,
  getDurableWorkflowInput,
  resolveNestedExecutionRunId,
} from './durable/snapshot-pair';
import { durableRunSignalsStore } from './durable/stored-signal-drain';
import type { DurableStreamAdapterResult } from './durable/stream-adapter';
import {
  createDurableAgentStream,
  createRunGenerationFilter,
  emitChunkEvent,
  emitAbortEvent,
  emitFinishEvent,
  emitOwnershipClaimedEvent,
  newestLogIndex,
} from './durable/stream-adapter';
import { threadPartsOfEvent } from './durable/stream-parts';
import { toLiveStructuredOutputSchema } from './durable/structured-output-null-transform';
import type {
  DurableAgentRecoveredRun,
  DurableAgentListActiveRunsOptions,
  DurableAgentListActiveRunsResult,
  DurableAgentRecoverActiveRunsOptions,
  DurableAgentRecoverActiveRunsResult,
  DurableAgentRecoverOptions,
  DurableAgentStreamOptions,
  DurableAgentStreamResult,
  AgentSuspendedEventData,
  AgentAbortEventData,
  AgentChunkEventData,
  AgentStreamEvent,
  DurableAgentStepFinishResult,
  DurableAgenticWorkflowInput,
  RegistryModelListEntry,
  RunRegistryEntry,
  SerializableModelListEntry,
} from './durable/types';
import { DurableProcessorRebuildError } from './durable/utils/resolve-runtime';
import { restoreCompletionPolicy } from './durable/utils/restore-completion';
import { normalizeResumeGenerateArgs } from './durable/utils/resume-generate-args';
import { readRunThread, restoreRunMemoryContext } from './durable/utils/run-thread';
import { hydrateMessageListState, latestMessageListState } from './durable/workflows/shared/message-list-state';
import type { AgentRunLog, AgentRunOwner } from './execution-engine';
import { RESOLVED_AGENT_MEMORY_REGISTRY_KEY } from './execution-memory';
import type { ResolvedAgentMemory, ResolvedAgentMemoryHandoff } from './execution-memory';
import {
  snapshotAgentExecutionOptions,
  snapshotAgentExecutionOptionsWithRequestContexts,
  snapshotAgentExecutionValue,
} from './execution-snapshot';
import {
  mutateObjective,
  beginGoalActivity,
  stopGoalActivity,
  GoalSignalProvider,
  resolveGoalStore,
  readObjective,
  writeObjective,
  clearObjective,
} from './goal';
import {
  convertInstructionsToString,
  resolveRunId,
  resolveVersionContext,
  recoverySkip,
  TRANSIENT_RECOVERY_RETRY_DELAY_MS,
  applyReservedMemoryContextKeys,
} from './helpers';
import { getMcpServerGuidance } from './mcp-guidance';
import { mergeAgentExecutionOptions, omitLogicalMessageIdentity } from './merge-execution-options';
import type { MessageInput, MessageListInput, UIMessageWithMetadata, MastraDBMessage } from './message-list';
import { MessageList } from './message-list';
import { createStoredMessageLoader } from './message-list/memory-message-refs';
import type { SerializedMessageListState } from './message-list/state';
import { modelSpanAttributes } from './model-span-attributes';
import { PlainAgentExecutionEngine } from './plain-execution-engine';
import { validateAgentRequestContext } from './request-context-validation';
import { buildResumeSpanInput } from './resume-span-input';
import { AGENT_LEASE_RENEW_INTERVAL_MS, AGENT_LEASE_TTL_MS } from './run-ownership';
import { openAgentRunSpan } from './run-span';
import { SaveQueueManager } from './save-queue';
import type { AgentScopesConfig, AgentScopesSnapshot, DurableRunScopeGrant, ResolvedAgentScopes } from './scopes';
import {
  applyAgentScopesConfig,
  applyResolvedAgentScopes,
  assertRequestContextMatchesResolvedScopes,
  incomingAgentScopes,
  parseAgentScope,
  readPersistedRunScopes,
  resolveAgentScopes,
  setRunAgentScopes,
  withoutIdentityAgentScopes,
  restoreRunAgentScopes,
  getRunAgentScopes,
  readDurableRunScopeGrant,
} from './scopes';
import type { PendingSignalListener, AgentSignalInput, CreatedAgentSignal } from './signals';
import { isCreatedAgentSignal, signalSpanAttributes } from './signals';
import type { ThreadSignalsStore } from './stored-signals';
import { STREAM_UNTIL_IDLE_DEFAULT_OPTIONS, runStreamUntilIdle, runResumeStreamUntilIdle } from './stream-until-idle';
import { publishAbortRequest, requestAcknowledgedAbort } from './streams/abort-transport';
import { AgentStreamBus } from './streams/bus';
import { agentStreamsConfig, areAgentStreamsEnabled } from './streams/config';
import { AGENT_STREAM_TOPIC } from './streams/constants';
import { ExecutionEnginePolicy } from './streams/execution-policy';
import type { ExecutionEngineDefaults } from './streams/execution-policy';
import type { ResponseMessagesReplay } from './streams/response-messages';
import { replayResponseMessages, withRebuiltResponseMessages } from './streams/response-messages';
import type { AgentRunRecord } from './streams/run-records';
import type { AgentStreamStepFinishPayload } from './streams/wire';
import type { SubAgent, SubAgentToolCall, SubAgentToolResult } from './subagent';
import {
  getSnapshotAgentId,
  getSnapshotAgentVersionId,
  getSnapshotReturnScorerData,
  getSnapshotScopes,
  getSuspendedToolCalls,
} from './suspended-run-snapshot';
import type { ActiveThreadRun, AgentThreadRunRegistration } from './thread-stream-runtime';
import {
  defaultAgentThreadPubSub,
  agentThreadStreamRuntime,
  AgentThreadLeaseConflictError,
} from './thread-stream-runtime';
import { parseToolApprovalDecision } from './tool-call-identity';
import { formatToolName, recordRawToolNames } from './tool-name';
import { shouldOmitToolBeforeConversion } from './tool-permission-prefilter';
import {
  captureSuspendedToolSurfaceFenceLease,
  claimToolSurfaceFence,
  clearToolSurfaceFence,
  consumeToolSurfaceFenceRestore,
  createToolSurfaceFence,
  enforceToolSurfaceFence,
  materializeToolSurfaceFence,
  readToolSurfaceFence,
  stageToolSurfaceFenceRestore,
  stampToolSurfaceFence,
  suspendToolSurfaceFence,
  transferSuspendedToolSurfaceFence,
} from './tool-surface-fence';
import { TripWire } from './trip-wire';
import { isDurableAgentLike } from './types';
import type {
  AgentClaimThreadPeerOptions,
  AgentAbortThreadOptions,
  AgentConfig,
  AgentMemoryOption,
  AgentUpdateThreadPeerOptions,
  AgentDurableOption,
  AgentGenerateOptions,
  AgentNotificationConfig,
  GoalConfig,
  AgentStreamOptions,
  ToolsetsInput,
  ToolsetsMode,
  ToolsInput,
  AgentModelManagerConfig,
  AgentCreateOptions,
  AgentExecuteOnFinishOptions,
  AgentEditorConfig,
  AgentInstructions,
  AgentMessageInput,
  AgentMethodType,
  AgentSignal,
  AgentStateSignalInput,
  AgentSubscribeToThreadOptions,
  AgentThreadIdentityOptions,
  AgentThreadPeerAdvertisement,
  AgentThreadSubscription,
  DiscoverAgentThreadPeersOptions,
  CancelQueuedAgentMessagesOptions,
  CancelQueuedAgentMessagesResult,
  DurableAgentLike,
  AgentThreadEventListener,
  SubscribeAgentThreadEventsOptions,
  PublicStructuredOutputOptions,
  QueueAgentMessageOptions,
  QueueAgentMessageResult,
  QueueAgentSignalOptions,
  QueueAgentSignalResult,
  SendAgentMessageOptions,
  SendAgentMessageResult,
  SendAgentNotificationSignalOptions,
  SendAgentNotificationSignalResult,
  SendAgentSignalAccepted,
  SendAgentSignalOptions,
  SendAgentSignalResult,
  SendAgentStateSignalOptions,
  SendAgentStateSignalResult,
  SendAgentStreamResumeOptions,
  SendAgentStreamResumeResult,
  StructuredOutputOptions,
  ModelFallbackSettings,
  ModelWithRetries,
  ZodSchema,
} from './types';
import { isSupportedLanguageModel, resolveThreadIdFromArgs, supportedLanguageModelSpecifications } from './utils';
import { createPrepareStreamWorkflow } from './workflows/prepare-stream';
import type { AgentCapabilities } from './workflows/prepare-stream/schema';
/** Whether a failed owned recovery should terminate observers of the run. */
interface RehydratedRecoveryState {
  requestContext: RequestContext;
  threadId?: string;
  resourceId?: string;
  messageList: MessageList;
  recoverAgentSpan?: Span<SpanType.AGENT_RUN>;
  recoverModelSpan?: AIModelGenerationSpan;
  registryEntry: any;
}

/**
 * Bind live fallback model instances to the persisted ids that llm-execution
 * looks them up by (#22594).
 *
 * Identity first: explicit ids are stable across resolutions, so an exact-id
 * match is definitive regardless of resolver ordering. Position is only
 * trusted among the leftover entries on both sides — regenerated-uuid ids,
 * which can never match a persisted id — and only when those residues line up
 * 1:1. Anything still unbound degrades to config-based resolution in the
 * llm-execution step. (A renamed explicit id is indistinguishable from a
 * fresh uuid and lands in the positional residue — an inherent limit of the
 * persisted contract.)
 */
interface RebindModelListResult {
  modelList: RegistryModelListEntry[] | undefined;
  boundById: number;
  boundByPosition: number;
  unbound: number;
}

function rebindRecoveredModelList(
  persisted: SerializableModelListEntry[],
  enabledLive: AgentModelManagerConfig[],
): RebindModelListResult {
  // Phase 1: bind by identity. Explicit ids are stable across resolutions, so
  // an exact match is definitive regardless of resolver order. Each live entry
  // binds at most once (first unused occurrence wins for duplicate ids).
  const pool = [...enabledLive];
  const bound = persisted.map(entry => {
    const i = pool.findIndex(live => live.id === entry.id);
    return i === -1 ? undefined : pool.splice(i, 1)[0];
  });
  const boundById = bound.filter(Boolean).length;

  // Phase 2: the leftovers on both sides carry regenerated uuids that can
  // never match, so position is the only signal left. Zip them — but only
  // when they pair 1:1; anything else risks mis-binding and stays unbound.
  if (persisted.length - boundById === pool.length) {
    for (let i = 0; i < bound.length; i++) {
      bound[i] ??= pool.shift();
    }
  }

  // Emit in persisted order: the persisted id wins (llm-execution looks live
  // models up by it), everything else comes from the bound live entry — same
  // field mapping as preparation.ts.
  const modelList: RegistryModelListEntry[] = [];
  persisted.forEach((entry, i) => {
    const live = bound[i];
    if (live) {
      modelList.push({
        id: entry.id,
        model: live.model,
        maxRetries: live.maxRetries ?? 0,
        enabled: true,
        headers: live.headers,
      });
    }
  });

  return {
    modelList: modelList.length ? modelList : undefined,
    boundById,
    boundByPosition: modelList.length - boundById,
    unbound: persisted.length - modelList.length,
  };
}

// `Mastra` is imported type-only here: a runtime import would create an ESM
// init cycle (agent → mastra → agent/durable → agent) that breaks
// `class DurableAgent extends Agent` with a TDZ error. The plain engine builds
// its standalone fallback Mastra from `mastraCtorHolder` instead.

// Value import of durable constants is safe: constants.ts is a leaf module
// with no imports, so it cannot create the runtime cycle `agent →
// agent/durable → agent`.

// Type-only imports from the durable module: erased at build time so they
// don't create the runtime cycle `agent → agent/durable → agent`.

const RESOLVED_EXECUTION_OPTIONS = Symbol('mastra.durable.resolvedExecutionOptions');
const RESOLVED_DEFAULT_OPTIONS = Symbol('mastra.durable.resolvedDefaultOptions');
/** Scopes an until-idle run resolved for its first turn, which its continuation turns keep. */
const IDLE_RUN_SCOPES = Symbol('mastra.agent.idleRunScopes');

/**
 * Keeps an until-idle run's continuation turns on the thread, resource and scopes the run resolved, so a change to
 * defaultOptions between turns can't move them off the thread the wrapper watches. Everything else still comes from
 * the caller's options and the current defaults.
 */
function idleContinuationOptions(
  callerMemory: AgentMemoryOption | undefined,
  runMemory: AgentMemoryOption | undefined,
  resolved: ResolvedAgentScopes,
) {
  // Reuse the run's own thread value when it names the resolved thread, so object metadata is kept.
  const runThread = runMemory?.thread;
  const runThreadId = typeof runThread === 'string' ? runThread : runThread?.id;
  return {
    [IDLE_RUN_SCOPES]: resolved,
    memory: {
      ...callerMemory,
      thread: runThread && runThreadId === resolved.threadId ? runThread : resolved.threadId,
      resource: resolved.resourceId,
    },
  };
}

type DurableThreadStart = {
  /** The run holds its thread, reserved here or already held by the caller (wake, queued message). */
  holdsThread: boolean;
  /** Releases the reservation made here; undefined when the caller already held it. */
  release?: () => void;
  /** True once this preparation attempt was aborted, independent of tombstone TTL/eviction. */
  isAborted: () => boolean;
  /** Holds this attempt's reservation across a preparation storage write; undefined if lost. */
  beginWrite?: () => (() => void) | undefined;
  /** Registers an exact-owner cleanup to run immediately if aborted before release. */
  onAbortCleanup?: (cleanup: () => Promise<void>) => void;
  /** Defers a teardown hook to run after in-flight preparation writes settle and before the reservation releases. */
  deferAfterPendingWrites?: (hook: () => Promise<void>) => boolean;
  /** Detaches this attempt's abort tracker once the attempt registers or settles. */
  finish?: () => void;
};

type DurableAgentResumeOptions<OUTPUT = undefined> = DurableAgentStreamOptions<OUTPUT> & {
  toolCallId?: string;
};

export type MastraLLM = MastraLLMV1 | MastraLLMVNext;

function alreadyClaimedResumeError({
  agentName,
  method,
  runId,
  toolCallId,
}: {
  agentName: string;
  method: string;
  runId: string;
  toolCallId?: string;
}): MastraError {
  return new MastraError({
    id: 'AGENT_RESUME_ALREADY_CLAIMED',
    domain: ErrorDomain.AGENT,
    category: ErrorCategory.USER,
    text: `Agent "${agentName}" ${method}() cannot resume run "${runId}" because another resume of it already claimed it.`,
    details: { agentName, method, runId, ...(toolCallId !== undefined ? { toolCallId } : {}) },
  });
}

const SKIP_AGENT_EXECUTION_PREFLIGHT = Symbol('skipAgentExecutionPreflight');

type AgentExecutionPreflightOptions = {
  [SKIP_AGENT_EXECUTION_PREFLIGHT]?: true;
  [STREAM_UNTIL_IDLE_DEFAULT_OPTIONS]?: AgentExecutionOptions<any>;
};

type ResumeStreamInternalOptions = AgentExecutionOptionsBase<any> &
  AgentExecutionPreflightOptions & {
    structuredOutput?: PublicStructuredOutputOptions<any>;
    toolCallId?: string;
    model?: DynamicArgument<MastraModelConfig>;
    _pubsub: PubSub;
  };

function transferSnapshottedSuspendedToolSurfaceFence(
  options: { runId?: unknown; requestContext?: unknown } | undefined,
  requestContextSnapshots: ReadonlyMap<RequestContext, RequestContext>,
): void {
  const targetContext = options?.requestContext;
  if (!(targetContext instanceof RequestContext)) return;
  const runId = typeof options?.runId === 'string' ? options.runId : undefined;

  for (const [sourceContext, snapshottedContext] of requestContextSnapshots) {
    if (snapshottedContext !== targetContext) continue;
    const lease = captureSuspendedToolSurfaceFenceLease(sourceContext, runId);
    if (lease) {
      transferSuspendedToolSurfaceFence(sourceContext, targetContext, runId, lease);
    }
    return;
  }
}

/**
 * Agentic-loop runs currently being resumed in this process, for stores that
 * cannot claim a run atomically. Keyed by runId.
 */
const inFlightUnclaimedResumes = new Set<string>();

/**
 * How long a resume claim may stay unstarted (claimed but not started) before a later resume
 * treats it as abandoned by a process that died, and takes the suspension over. Fork (PF-6640):
 * a `running` claim is never taken over; see `#claimSuspendedAgenticLoopRun`.
 */
export const AGENT_RESUME_CLAIM_STALE_MS = 60_000;
/**
 * How long a stop keeps asking the workers of a produced run to abort it while its snapshot says it runs. A run still
 * running after this (a lost control topic) is left to finish.
 */
const PRODUCED_STOP_TIMEOUT_MS = 120_000;

/** How long a stop waits before it asks again after a process acknowledged it, while the run still runs. */
const PRODUCED_STOP_REPEAT_MS = 100;
/** How long an abort waits for a segment it stopped to leave the suspension it still reads as, and how often it looks. */
const ABORTED_SEGMENT_WAIT_MS = 5_000;
const ABORTED_SEGMENT_POLL_MS = 10;

const createSubAgentInputSchema = ({ withResultRefs = false }: { withResultRefs?: boolean } = {}) =>
  z.object({
    prompt: z.string().describe('The prompt to send to the agent'),
    ...(withResultRefs
      ? {
          contextFromRefs: z
            .array(
              z.union([
                z.string().min(1),
                z.object({
                  ref: z.string().min(1).describe('Reference ID from a [ref: ...] line'),
                  as: z.string().min(1).nullish().describe('Optional label for this result in the prompt'),
                  note: z.string().nullish().describe('Optional note about why this result is relevant'),
                }),
              ]),
            )
            .nullish()
            .describe(
              'Reference IDs from the [ref: ...] lines of earlier agent results in this task. The full text of each referenced result is inserted before your prompt exactly as it was produced, so you do not need to restate it.',
            ),
        }
      : {}),
    // Using .nullish() instead of .optional() because OpenAI sends null for unfilled optional fields
    threadId: z.string().nullish().describe('Thread ID for conversation continuity for memory messages'),
    resourceId: z.string().nullish().describe('Resource/user identifier for memory messages'),
    instructions: z
      .string()
      .nullish()
      .describe(
        'Additional instructions to append to the agent instructions. Only provide if you have specific guidance beyond what the agent already knows. Leave empty in most cases.',
      ),
    maxSteps: z
      .number()
      .or(z.string().transform(Number))
      .pipe(z.number().int().min(3))
      .nullish()
      .describe('Maximum number of execution steps for the sub-agent (integer, minimum 3)'),
    // using minimum of 3 to ensure if the agent has a tool call, the llm gets executed again after the tool call step, using the tool call result
    // to return a proper llm response
  });

const createSubAgentOutputSchema = () =>
  z.object({
    text: z.string().describe('The response from the agent'),
    subAgentThreadId: z.string().describe('The thread ID of the agent').optional(),
    subAgentResourceId: z.string().describe('The resource ID of the agent').optional(),
    subAgentToolResults: z
      .array(
        z.object({
          toolName: z.string().describe('The name of the tool'),
          toolCallId: z.string().describe('The ID of the tool call'),
          result: z.unknown().describe('The result of the tool call'),
          args: z.unknown().describe('The arguments of the tool call').optional(),
          isError: z.boolean().describe('Whether the tool call resulted in an error').optional(),
        }),
      )
      .describe("The results from the agent's tool calls")
      .optional(),
    subAgentPendingToolCalls: z
      .array(
        z.object({
          toolName: z.string().describe('The name of the tool'),
          toolCallId: z.string().describe('The ID of the tool call'),
          args: z.unknown().describe('The arguments of the tool call').optional(),
        }),
      )
      .describe(
        'Tool calls the agent made that were never resolved because the tool has no server-side execute (client tools)',
      )
      .optional(),
    ref: z.string().describe('Reference ID for this result when delegation.enableResultReferences is on').optional(),
  });

type SubAgentToolSchemas = {
  inputSchema: StandardSchemaWithJSON<SubAgentToolInput>;
  outputSchema: StandardSchemaWithJSON<SubAgentToolOutput>;
};

type SubAgentToolSchemaVariant = 'default' | 'withResultRefs';

type SubAgentToolInput = Omit<z.infer<ReturnType<typeof createSubAgentInputSchema>>, 'maxSteps'> & {
  maxSteps?: number | null;
  contextFromRefs?: DelegationRefInput[] | null;
};
type SubAgentToolOutput = z.infer<ReturnType<typeof createSubAgentOutputSchema>>;

type SubAgentPendingToolCall = NonNullable<SubAgentToolOutput['subAgentPendingToolCalls']>[number];

/** A run-log entry that ends the run. An error *chunk* can precede the finish, so it does not count. */
const isRunTerminalEvent = (event: any): boolean => {
  if (event?.type === 'error') return true;
  const type = event?.type === 'chunk' ? event.data?.type : event?.type;
  return type === 'finish' || type === 'abort';
};

const RESOLVED_TOOL_INVOCATION_STATES = new Set<string>(['result', 'output-error', 'output-denied']);

/**
 * Tool calls a sub-agent made that never got a result. A tool without a server-side
 * `execute` (a client tool) ends the sub-agent's run at the tool-calls step, and
 * nothing in a delegation can run it, so the call stays unresolved.
 *
 * Calls that failed or were declined also have no tool-result, but the loop records
 * them in the response messages (`output-error` / `output-denied`), so those count as
 * resolved too.
 */
function getPendingSubAgentToolCalls(
  toolCalls: SubAgentToolCall[] | undefined,
  toolResults: SubAgentToolResult[] | undefined,
  responseMessages: MastraDBMessage[],
): SubAgentPendingToolCall[] {
  const resolvedIds = new Set((toolResults ?? []).map(toolResult => toolResult.payload.toolCallId));
  for (const message of responseMessages) {
    for (const part of message.content.parts ?? []) {
      if (part.type === 'tool-invocation' && RESOLVED_TOOL_INVOCATION_STATES.has(part.toolInvocation.state)) {
        resolvedIds.add(part.toolInvocation.toolCallId);
      }
    }
  }
  return (toolCalls ?? [])
    .filter(toolCall => !toolCall.payload.providerExecuted && !resolvedIds.has(toolCall.payload.toolCallId))
    .map(toolCall => ({
      toolName: toolCall.payload.toolName,
      toolCallId: toolCall.payload.toolCallId,
      args: toolCall.payload.args,
    }));
}

/**
 * Note for the supervisor model when the sub-agent stopped on unresolved client tool
 * calls, so an empty sub-agent reply is not read as a finished task.
 */
function formatPendingSubAgentToolCalls(pendingToolCalls: SubAgentPendingToolCall[] | undefined): string {
  if (!pendingToolCalls?.length) return '';
  const calls = pendingToolCalls.map(toolCall => `${toolCall.toolName}(${JSON.stringify(toolCall.args ?? {})})`);
  return `\n\n[The sub-agent stopped before finishing: it called tools that have no server-side execute and were never run: ${calls.join(', ')}.]`;
}

/**
 * A real sub-agent result, as opposed to a hook short-circuit or other object
 * that happens to be stored as this tool's output. Every delegation path sets
 * the schema-required `text` (possibly empty), so metadata fields alone (ref,
 * thread ids) do not mark an object as a delegation result.
 */
function isStructuredSubAgentOutput(output: object): output is SubAgentToolOutput {
  return typeof (output as Record<string, unknown>).text === 'string';
}

function formatSubAgentModelText(output: SubAgentToolOutput): string {
  return `${output.text ?? ''}${formatPendingSubAgentToolCalls(output.subAgentPendingToolCalls)}${
    output.ref ? `\n\n[ref: ${output.ref}]` : ''
  }`;
}

/**
 * Model-facing form of a sub-agent tool result.
 *
 * Strings stay text: a background-task dispatch hands this mapper the
 * placeholder from tool-call-step.ts ("Background task started...") instead of
 * the agent output object. Reading `.text` off that string is undefined, which
 * serializes to a tool message with null content that providers (e.g. Anthropic)
 * reject. Structured delegation results (text, pending client-tool calls, ref)
 * stay text too. Any other object — notably `beforeToolCall`
 * `{ proceed: false, output }` with no `text` — is JSON so the refusal is not
 * dropped as an empty string.
 */
function subAgentToModelOutput(output: unknown): { type: 'text'; value: string } | { type: 'json'; value: unknown } {
  if (typeof output === 'string') {
    return { type: 'text', value: output };
  }
  if (output && typeof output === 'object' && !Array.isArray(output) && isStructuredSubAgentOutput(output)) {
    return { type: 'text', value: formatSubAgentModelText(output) };
  }
  return { type: 'json', value: output };
}

/**
 * The sub-agent's own tool call that paused, read from its `tool-call-suspended` /
 * `tool-call-approval` payload. When that sub-agent is itself re-raising a deeper
 * delegate's pause, the deeper call already rides on `delegatedToolCallId`, so the
 * call that actually paused wins over the intermediate delegation call.
 */
function getDelegatedPauseIdentity(payload: unknown): DelegatedPauseIdentity {
  if (!payload || typeof payload !== 'object') return {};
  const { toolCallId, toolName, delegatedToolCallId, delegatedToolName } = payload as Record<string, unknown>;
  const callId = delegatedToolCallId ?? toolCallId;
  const name = delegatedToolName ?? toolName;
  return {
    ...(typeof callId === 'string' ? { delegatedToolCallId: callId } : {}),
    ...(typeof name === 'string' ? { delegatedToolName: name } : {}),
  };
}

function logPendingSubAgentToolCalls(
  logger: { warn: (message: string, ...args: any[]) => void },
  agentName: string,
  pendingToolCalls: SubAgentPendingToolCall[],
) {
  logger.warn(
    `Sub-agent "${agentName}" stopped on tool calls that have no server-side execute (client tools), which sub-agents cannot resolve. Let the supervisor own client tools, or use suspend() in the sub-agent's tool.`,
    { tools: pendingToolCalls.map(toolCall => toolCall.toolName) },
  );
}

type ModelFallbacks = {
  id: string;
  generatedId: boolean;
  model: DynamicArgument<WidenedMastraModelConfig>;
  maxRetries: number;
  maxRetriesConfigured: boolean;
  enabled: boolean;
  modelSettings?: DynamicArgument<ModelFallbackSettings>;
  providerOptions?: DynamicArgument<ProviderOptions>;
  headers?: DynamicArgument<Record<string, string>>;
}[];

type ResolvedModelSelection = WidenedMastraModelConfig | ModelFallbacks;

type ResolvedExecutionModels = {
  model: MastraLanguageModel | MastraLegacyLanguageModel;
  modelList: AgentModelManagerConfig[] | null;
};

type ProcessorLoadedToolsProvider = {
  getLoadedToolsForRequestContext?: (args: {
    requestContext: RequestContext;
    messages?: MastraDBMessage[];
    tools?: Record<string, unknown>;
    getMessages?: () => Promise<MastraDBMessage[]>;
    runMessages?: MastraDBMessage[];
  }) => Record<string, ToolToConvert> | Promise<Record<string, ToolToConvert>>;
};

/** What a plain run holds of its thread until it is registered there. */
interface ThreadTurnReservation {
  owned: boolean;
  /** Frees the reservation. Unset when a caller made the reservation, or there is none. */
  release?: () => void;
  /** The thread `release` frees. */
  target?: { resourceId?: string; threadId?: string };
  /** The run whose stream PubSub is remembered, to forget it when the run fails to start. */
  trackedPubSub?: { runId?: string; resourceId?: string; threadId?: string };
  /** The prepared run's abort signal, so early failures without a reservation still release its listener and entry. */
  preparedAbortSignal?: AbortSignal;
}

function isReadOnlyMemoryExecution(memory: AgentExecutionOptions<any>['memory']): boolean {
  return Boolean(memory && typeof memory === 'object' && 'options' in memory && memory.options?.readOnly);
}

type AgentSnapshotMemoryInfo = {
  threadId?: string;
  resourceId?: string;
};

// Resume ownership can be checked with a resource alone when the caller's
// run scope has no thread. Keep the public AgentMemoryOption contract intact;
// this narrower private shape is only used by the ownership guards.
type AgenticLoopResumeMemoryOption = Omit<AgentMemoryOption, 'thread'> & {
  thread?: AgentMemoryOption['thread'];
};

type AgenticLoopResumeOwnershipOptions = {
  memory?: AgenticLoopResumeMemoryOption;
};

/**
 * A suspended tool call inside a suspended agent run — either waiting on a
 * tool-call approval or on resume data for a tool that called `suspend()`.
 */
export interface AgentRunToolCall {
  /** Exact workflow resume label required to continue this call. */
  toolCallId: string;
  toolName?: string;
  /** Arguments the model supplied for an approval-gated call. */
  args?: unknown;
  /** True when the run is waiting on tool-call approval. */
  requiresApproval: boolean;
  /** Tool-defined payload when the tool itself called `suspend()`. */
  suspendPayload?: unknown;
}

/** Persisted agent snapshots are discoverable only while suspended. */
export type AgentRunStatus = Extract<WorkflowRunStatus, 'suspended'>;

/** Storage-backed filters for {@link Agent.listSuspendedRuns}. */
export interface AgentListSuspendedRunsOptions {
  /** Only return runs that belong to this memory thread. */
  threadId?: string;
  /** Only return runs that belong to this memory resource. */
  resourceId?: string;
  /** Trusted request context used for ownership and FGA checks. */
  requestContext?: RequestContext;
  /** Only return runs created at or after this date. */
  fromDate?: Date;
  /** Only return runs created at or before this date. */
  toDate?: Date;
  /** Number of items per page when paired with `page`. */
  perPage?: number;
  /** Zero-indexed page number. */
  page?: number;
}

/** A suspended run owned by this agent and recovered from workflow storage. */
export interface AgentRun {
  /** Run ID accepted by the resume and approval APIs. */
  runId: string;
  status: AgentRunStatus;
  workflowName: 'agentic-loop' | 'durable-agentic-loop';
  threadId?: string;
  resourceId?: string;
  /** When the run's snapshot was last persisted. */
  suspendedAt: Date;
  /** Suspended tool calls awaiting approval or resume data. */
  toolCalls: AgentRunToolCall[];
}

export interface AgentListSuspendedRunsResult {
  runs: AgentRun[];
  /** Total number of matching runs, before pagination. */
  total: number;
}

function getInvocationActor(context: unknown): ActorSignal | undefined {
  return (context as { actor?: ActorSignal } | undefined)?.actor;
}

function isTrustedActorSignal(actor: unknown): actor is ActorSignal {
  if (actor === true) {
    return true;
  }

  if (typeof actor !== 'object' || actor === null) {
    return false;
  }

  const candidate = actor as { actorKind?: unknown; sourceWorkflow?: unknown };
  return (
    candidate.actorKind === 'system' &&
    (candidate.sourceWorkflow === undefined || typeof candidate.sourceWorkflow === 'string')
  );
}

/**
 * Whether any step in the workflow (including nested workflows) can suspend.
 * Mirrors the `canSuspend` rule used when serializing step graphs. Every
 * builder method (then/parallel/branch/loops/foreach) registers its inner
 * steps in `workflow.steps`, so no step-graph walk is needed.
 */
function workflowCanSuspend(workflow: unknown, seen = new Set<unknown>()): boolean {
  if (!workflow || seen.has(workflow)) return false;
  seen.add(workflow);
  const steps = (workflow as { steps?: Record<string, unknown> }).steps;
  return Object.values(steps ?? {}).some(step => {
    const s = step as { suspendSchema?: unknown; resumeSchema?: unknown; component?: string } | undefined;
    if (!s) return false;
    if (s.suspendSchema || s.resumeSchema) return true;
    return s.component === 'WORKFLOW' && workflowCanSuspend(s, seen);
  });
}

type ProcessorWorkflowChildrenContainer = {
  steps?: Record<string, unknown> | unknown[];
  children?: Record<string, unknown> | unknown[];
  stepGraph?: Array<{
    step?: unknown;
    steps?: Array<{ step?: unknown } | unknown>;
  }>;
};

function resolveMaybePromise<T, R = void>(value: T | Promise<T> | PromiseLike<T>, cb: (value: T) => R): R | Promise<R> {
  if (value instanceof Promise || (value != null && typeof (value as PromiseLike<T>).then === 'function')) {
    return Promise.resolve(value).then(cb);
  }

  return cb(value as T);
}

/**
 * Registers the Mastra instance on processors a signal provider contributed.
 *
 * The provider's own `__registerMastra` only reaches the provider. Its
 * processors need the instance too — they resolve storage through it (e.g. the
 * goal and task state processors read the thread-scoped state domain). The
 * array branch in `Agent.__registerMastra` covers processors configured as a
 * plain `inputProcessors` array, but a provider-contributed processor leaves
 * that walk as soon as `inputProcessors` is configured as a function: the Agent
 * folds the two into one resolved function, so `Array.isArray` is false and no
 * processor in it is registered. Without this, such a processor never resolves
 * a store and silently degrades (the goal processor projects `status: none`,
 * i.e. "the goal was cancelled").
 *
 * Callers pass the instances the agent actually wired into its chain, so a
 * provider that returns fresh processors per call still gets the instance on
 * the ones that run.
 *
 * `mastra.addProcessor` is deliberately not used here because these processors belong
 * to the agent's resolved chain and shouldn't be added to Mastra's processor registry.
 */
function registerProviderProcessors(
  processors: Array<InputProcessorOrWorkflow | OutputProcessorOrWorkflow>,
  mastra: Mastra,
) {
  for (const processor of processors) {
    if (typeof (processor as { __registerMastra?: unknown }).__registerMastra === 'function') {
      (processor as { __registerMastra: (m: Mastra) => void }).__registerMastra(mastra);
    }
  }
}

function listProcessorWorkflowChildren(workflow: ProcessorWorkflow): unknown[] {
  const workflowChildren = workflow as ProcessorWorkflowChildrenContainer;
  const children: unknown[] = [];
  const seen = new Set<unknown>();

  const addChild = (child: unknown) => {
    if (!child || seen.has(child)) {
      return;
    }
    seen.add(child);
    children.push(child);
  };

  const addChildren = (value: ProcessorWorkflowChildrenContainer['steps']) => {
    if (Array.isArray(value)) {
      value.forEach(addChild);
      return;
    }
    Object.values(value ?? {}).forEach(addChild);
  };

  addChildren(workflowChildren.steps);
  addChildren(workflowChildren.children);

  for (const entry of workflowChildren.stepGraph ?? []) {
    addChild(entry.step);
    for (const stepEntry of entry.steps ?? []) {
      addChild(
        stepEntry && typeof stepEntry === 'object' && 'step' in stepEntry
          ? (stepEntry as { step?: unknown }).step
          : stepEntry,
      );
    }
  }

  return children;
}

function hasConfiguredProcessor(
  processors: InputProcessorOrWorkflow[],
  predicate: (processor: Processor) => boolean,
): boolean {
  return processors.some(processor => {
    const maybeWorkflow = processor as {
      steps?: Record<string, unknown>;
      stepGraph?: Array<{ type: string; step?: unknown; steps?: Array<{ step?: unknown }> }>;
    };
    const isWorkflowLike = isProcessorWorkflow(processor);

    const workflowSteps = [
      ...Object.values(maybeWorkflow.steps ?? {}),
      ...(maybeWorkflow.stepGraph ?? []).flatMap(entry => {
        if (entry.type === 'step') {
          return entry.step ? [entry.step] : [];
        }
        return entry.steps?.map(stepEntry => stepEntry.step).filter(Boolean) ?? [];
      }),
    ];

    if (!isWorkflowLike || workflowSteps.length === 0) {
      const processorId =
        typeof (processor as Processor).id === 'string' && (processor as Processor).id.startsWith('processor:')
          ? (processor as Processor).id.slice('processor:'.length)
          : (processor as Processor).id;
      return predicate({
        ...(processor as Processor),
        id: processorId,
        providesSkillDiscovery: (processor as Processor).providesSkillDiscovery,
      } as Processor);
    }

    return workflowSteps.some(step => {
      if (isProcessorWorkflow(step)) {
        return hasConfiguredProcessor([step], predicate);
      }

      const stepId = typeof (step as { id?: unknown }).id === 'string' ? (step as { id: string }).id : undefined;
      if (!stepId?.startsWith('processor:')) {
        return false;
      }

      const processorId = stepId.slice('processor:'.length);
      const workflowStep = step as { providesSkillDiscovery?: Processor['providesSkillDiscovery'] };
      return predicate({
        id: processorId,
        providesSkillDiscovery: workflowStep.providesSkillDiscovery,
      } as Processor);
    });
  });
}

function hasEagerSkillsProcessor(processors: InputProcessorOrWorkflow[]): boolean {
  return hasConfiguredProcessor(processors, processor => processor.id === 'skills-processor');
}

function hasOnDemandSkillDiscoveryProcessor(processors: InputProcessorOrWorkflow[]): boolean {
  return hasConfiguredProcessor(processors, processor => processor.providesSkillDiscovery === 'on-demand');
}

/**
 * Rejects an OpenAI-style `{ messages: [...] }` options object passed where the
 * agent expects messages. Without this, `MessageList` fails deep inside the run
 * with `role "undefined"` and no hint of the accepted shapes.
 */
function assertNotMessagesWrapper(messages: unknown, { agentName, method }: { agentName: string; method: string }) {
  if (!messages || typeof messages !== 'object' || Array.isArray(messages) || isCreatedAgentSignal(messages)) return;
  if (!('messages' in messages) || 'role' in messages || 'content' in messages || 'parts' in messages) return;

  throw new MastraError({
    id: 'AGENT_MESSAGES_WRAPPER_INPUT',
    domain: ErrorDomain.AGENT,
    category: ErrorCategory.USER,
    text:
      `Agent "${agentName}" ${method}() received an object with a "messages" property. ` +
      `Pass the messages directly as the first argument, as a string, a message, or an array of messages ` +
      `(for example agent.${method}([{ role: 'user', content: 'Hello' }])), and pass options as the second argument.`,
    details: { agentName, method },
  });
}

/**
 * Run-level tool hooks with every non-function entry dropped. A request body can
 * carry `hooks: { beforeToolCall: null }`; that must not unset configured hooks.
 */
function definedToolHooks(hooks: ToolHooks | null | undefined): ToolHooks | undefined {
  if (!hooks || typeof hooks !== 'object') return undefined;
  const entries = Object.entries(hooks).filter(([, hook]) => typeof hook === 'function');
  return entries.length > 0 ? (Object.fromEntries(entries) as ToolHooks) : undefined;
}

/** Call options whose `hooks` hold only functions, ready to merge over defaults. */
function withDefinedToolHooks<T extends { hooks?: ToolHooks | null }>(options: T | undefined): T | undefined {
  if (options?.hooks === undefined) return options;
  return { ...options, hooks: definedToolHooks(options.hooks) };
}

/** Tool sources slower than this are named on the `agent:prepare-tools` span. */
const SLOW_TOOL_SOURCE_MS = 100;

/** How far back a title looks through stored messages for the user's request: 5 pages of 40. */
const STORED_TITLE_PAGE_SIZE = 40;
const STORED_TITLE_PAGES = 5;

/**
 * The entries of a request context, copied, so a preparation memo can tell whether the context
 * was written since a resolution started. Undefined for an object that cannot list its entries,
 * which then gets no memo.
 */
function contextEntriesOf(requestContext: RequestContext | undefined): Map<string, unknown> | undefined {
  if (typeof requestContext?.entries !== 'function') return undefined;
  return new Map(requestContext.entries() as Iterable<[string, unknown]>);
}

/**
 * How many writes the request context has had, or undefined when that cannot be read (an object
 * without the count, or one whose read throws), which then gets no memo.
 */
function contextWriteCountOf(requestContext: RequestContext | undefined): number | undefined {
  try {
    const count = requestContext?.__getWriteCount?.();
    return typeof count === 'number' ? count : undefined;
  } catch {
    return undefined;
  }
}

/** Whether two copies of a context's entries hold the same keys with the same values by identity. */
function sameContextEntries(before: Map<string, unknown>, now: Map<string, unknown>): boolean {
  if (before.size !== now.size) return false;
  for (const [key, value] of now) {
    if (!before.has(key) || !Object.is(before.get(key), value)) return false;
  }
  return true;
}

/**
 * Assistant messages in a delegating agent's context that keep content once tool calls
 * and tool results are removed. Reasoning still counts, so this matches the iteration
 * delegation hooks saw before `stripParentToolParts` also dropped reasoning (#29276).
 */
function countParentAssistantSteps(messages: ModelMessage[]): number {
  return messages.filter(
    message =>
      (message as { id?: string }).id !== 'om-continuation' &&
      message.role === 'assistant' &&
      (!Array.isArray(message.content) ||
        message.content.some(part => part.type !== 'tool-call' && part.type !== 'tool-result')),
  ).length;
}

/**
 * Creates an AI agent that generates and streams responses, with optional tools,
 * memory, and voice capabilities.
 *
 * Configure resumable streams with `durable`. For checkpoint-backed durable
 * execution, explicitly wrap the agent with `createDurableAgent`.
 *
 * @example
 * `yourModel` is your configured model.
 * ```typescript
 * import { Agent } from '@mastra/core/agent';
 *
 * const agent = new Agent({
 *   id: 'assistant',
 *   name: 'Assistant',
 *   instructions: 'You are a helpful assistant.',
 *   model: yourModel,
 * });
 * ```
 *
 * @see Docs for this @mastra/core version are bundled at node_modules/@mastra/core/dist/docs/SKILL.md. Read it before guessing APIs from these types.
 *
 * @see [Agent documentation](https://mastra.ai/docs/agents/overview)
 * if packaged docs are unavailable.
 */
export class Agent<
  TAgentId extends string = string,
  TTools extends ToolsInput = ToolsInput,
  TOutput = undefined,
  /**
   * Defaults to `any` (not `unknown`) so agents that declare a `requestContextSchema`
   * remain assignable to the bare `Agent` type. `TRequestContext` is invariant on
   * `Agent` (it appears in both parameter and return positions via `DynamicArgument`
   * / private fields), so a schema-narrowed agent is not assignable to
   * `Agent<..., unknown>` — which broke generic helpers typed as `(agent: Agent) => ...`.
   *
   * Construction without a schema still infers a concrete context from
   * `requestContextSchema` when present; the `any` default only affects the
   * unparameterized `Agent` alias used for "any agent" acceptors.
   */
  TRequestContext extends Record<string, any> | unknown = any,
  TEditor extends AgentEditorConfig | undefined = AgentEditorConfig | undefined,
>
  extends MastraBase
  implements SubAgent<TAgentId, TRequestContext>
{
  public id: TAgentId;
  public name: string;
  public source?: DefinitionSource;
  #instructions: DynamicArgument<AgentInstructions, TRequestContext>;
  /**
   * Schedules declared by a file-based agent's `schedules/` directory, attached
   * by `assembleAgentFromFsEntry`. Mastra reads these at boot and syncs them
   * into schedule storage. Empty for code-defined agents, which register
   * schedules through `mastra.schedules.create(...)` instead.
   */
  #declaredSchedules: DeclaredAgentSchedule[] = [];
  readonly #description?: string;
  readonly #metadata?: DynamicArgument<Record<string, unknown>, TRequestContext>;
  model: DynamicArgument<MastraModelConfig | ModelWithRetries[], TRequestContext> | ModelFallbacks;
  #originalModel: DynamicArgument<MastraModelConfig | ModelWithRetries[], TRequestContext> | ModelFallbacks;
  maxRetries?: number;
  readonly #maxRetriesConfigured: boolean;
  #mastra?: Mastra;
  /**
   * Lazily-created Mastra used as a fallback when the agent isn't attached to
   * a user-supplied Mastra. It provides both workflow storage and the pubsub
   * worker lifecycle required by the fork's evented Agent execution path.
   * Cleared when `__registerMastra` attaches a real Mastra later.
   */
  #ephemeralMastra?: Mastra;

  /**
   * True when this instance is a fork produced by resolving a stored agent
   * version (see Mastra#resolveVersionedAgent). Prevents #prepareAndStartPlainWorkflow from
   * re-resolving the version and recursing.
   * @internal
   */
  #storedVersionApplied = false;
  #pubsub?: PubSub;
  #inheritedPubSub?: PubSub;
  /** Active parked-run cancellation / abort-terminal barriers keyed by runtimeBindingId ?? runId. */
  readonly #inFlightParkedCancels = new Map<string, Set<Promise<void>>>();
  readonly #inFlightFencedCancels = new Map<string, Promise<void>>();
  readonly #inFlightStoppedDeletes = new Map<string, Set<Promise<void>>>();
  /**
   * The agent the shared `AgentThreadStreamRuntime` addresses for this agent's
   * signal, message, and subscription APIs. Defaults to `this`. See
   * {@link Agent.__setThreadRuntimeAgent}.
   */
  #threadRuntimeAgent?: Agent<any, any, any, any>;
  #memory?: DynamicArgument<MastraMemory, TRequestContext>;
  #skills?: AgentSkillsInput<TRequestContext>;
  #skillsFormat?: SkillFormat;
  // Per-request memoization so one resolver call serves both context injection and tool creation.
  #resolvedSkillsByRequest = new WeakMap<RequestContext<TRequestContext>, Promise<SkillInput[]>>();
  // Open durable preparation scopes; see `__openPreparationScope`.
  #preparationScopes = new WeakMap<
    RequestContext,
    {
      openCount: number;
      overlapped: boolean;
      paused: boolean;
      resolutions: Map<
        string,
        { promise: Promise<unknown>; entries: Map<string, unknown>; writeCount: number; settled: boolean }
      >;
    }
  >();
  #workflows?: DynamicArgument<Record<string, AnyWorkflow>, TRequestContext>;
  #defaultGenerateOptionsLegacy: DynamicArgument<AgentGenerateOptions, TRequestContext>;
  #defaultStreamOptionsLegacy: DynamicArgument<AgentStreamOptions, TRequestContext>;
  #defaultOptions: DynamicArgument<AgentDefaultOptions<TOutput>, TRequestContext>;
  #defaultNetworkOptions: DynamicArgument<NetworkOptions, TRequestContext>;
  #tools: DynamicArgument<TTools, TRequestContext>;
  #hooks?: ToolHooks;
  #scorers: DynamicArgument<MastraScorers, TRequestContext>;
  #scopes?: AgentScopesConfig<TRequestContext>;
  #agents: DynamicArgument<Record<string, SubAgent<string, TRequestContext>>, TRequestContext>;
  #voice: DynamicArgument<IMastraVoice, TRequestContext>;
  #agentChannels: AgentChannels | null = null;
  #workspace?: DynamicArgument<AnyWorkspace | undefined, TRequestContext>;
  #knowledge?: Knowledge | string;
  #inputProcessors?: DynamicArgument<InputProcessorOrWorkflow[], TRequestContext>;
  #outputProcessors?: DynamicArgument<OutputProcessorOrWorkflow[], TRequestContext>;
  #maxProcessorRetries?: number;
  #errorProcessors?: DynamicArgument<ErrorProcessorOrWorkflow[], TRequestContext>;
  #errorProcessorDefaults?: boolean;
  #browser?: MastraBrowser;
  #hasExplicitBrowser = false;
  #requestContextSchema?: StandardSchemaWithJSON<TRequestContext>;
  #backgroundTasks?: AgentBackgroundConfig;
  #notifications?: AgentNotificationConfig;
  #signals?: SignalProvider[];
  /**
   * The exact processor instances signal providers contributed and the agent
   * wired into its chain. Kept so Mastra can be registered on those instances
   * without calling the provider getters again — a provider is free to return
   * fresh processors per call, and registering on those would leave the wired
   * ones without an instance.
   */
  #signalProviderProcessors: Array<InputProcessorOrWorkflow | OutputProcessorOrWorkflow> = [];
  #goal?: GoalConfig;
  #toolPayloadTransform?: ToolPayloadTransformPolicy;
  #editorConfig?: AgentEditorConfig;
  /**
   * Tracks the active `streamUntilIdle` wrapper per `(threadId|resourceId)`
   * scope on this Agent instance. A new call for the same scope aborts the
   * prior one before subscribing so bg-task pubsub events aren't fanned into
   * two concurrent wrappers (which would forward duplicate events and
   * trigger duplicate continuation turns).
   *
   * Value is the prior wrapper's `forceClose`. Entries remove themselves on
   * close if they're still the active one.
   */
  protected activeStreamUntilIdle = new Map<string, () => void>();
  /**
   * Per-call output processors of suspended runs, by runId. They are functions, so the
   * suspend snapshot cannot hold them; a resume in this process that passes none reuses them,
   * as the durable agent does through its run registry.
   */
  #suspendedRunOutputProcessors = new Map<string, OutputProcessorOrWorkflow[]>();
  readonly #options?: AgentCreateOptions;
  #executionEnginePolicy: ExecutionEnginePolicy;
  readonly #executionPolicyWarnings = new Set<string>();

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

  #executionEngine?: DefaultAgentExecutionEngine;
  #plainExecutionEngine?: PlainAgentExecutionEngine;

  /** @internal One execution owner per Agent, initialized without starting a workflow. */
  protected get executionEngine(): DefaultAgentExecutionEngine {
    return this.#requireDurableEngine('execution');
  }

  /** The durable engine, for methods only durable agents have. Throws when no durable engine is selected. */
  #requireDurableEngine(method: string): DefaultAgentExecutionEngine {
    return this.#resolveExecutionEngine() ?? this.#requireDurableExecution(method);
  }

  /**
   * The engine runs of this agent execute on. A durable engine when the policy selects one,
   * else the plain engine, which holds no configuration and so never freezes the policy.
   */
  #engine(): PlainAgentExecutionEngine | DefaultAgentExecutionEngine {
    return this.#resolveExecutionEngine() ?? this.#plainEngine();
  }

  /**
   * The plain engine, for plain runs and the plain run state a durable agent can still reach
   * (for example `recoverResume()` on a legacy wrapper).
   */
  #plainEngine(): PlainAgentExecutionEngine {
    return (this.#plainExecutionEngine ??= new PlainAgentExecutionEngine(this.id, this.#mastra));
  }

  /**
   * The engine the policy selects, built on first use. Building freezes the policy, so
   * registration defaults can no longer pick a different engine. Undefined when no
   * engine is selected.
   */
  #resolveExecutionEngine(): DefaultAgentExecutionEngine | undefined {
    if (this.#executionEngine) return this.#executionEngine;
    const engine = this.#executionEnginePolicy.engine;
    if (!engine) return undefined;
    this.#beginExecutionPolicy();
    return (this.#executionEngine = new (executionEngineClass(engine))(this.id, this.#mastra));
  }

  /** @internal Register native durable workflows before execution workers subscribe. */
  __initializeDurableExecution(): void {
    if (this.#resolveExecutionEngine()) this.getWorkflow();
  }

  /** @internal Legacy wrappers expose the low-level durable stream result. */
  protected get returnsDurableStreamResult(): boolean {
    return false;
  }

  /** @internal Inspect engine selection without allocating a backend or freezing policy. */
  __hasDurableExecution(): boolean {
    return this.#executionEnginePolicy.engine !== false;
  }

  /** Resumable stream layer, built on first use once streams are enabled. */
  #streamBus?: AgentStreamBus;
  /** Forks share the fallback transport without making it override Mastra registration. */
  #defaultStreamPubsub?: PubSub;
  #threadStreamPubSubsByRunId = new Map<string, PubSub>();
  #threadStreamPubSubsByThreadKey = new Map<string, { runId: string; pubsub: PubSub }>();
  #legacyHandler?: AgentLegacyHandler;
  #config: AgentConfig<TAgentId, TTools, TOutput, TRequestContext, TEditor>;
  #subAgentToolSchemas: Partial<Record<SubAgentToolSchemaVariant, SubAgentToolSchemas>> = {};

  // This flag is for agent network messages. We should change the agent network formatting and remove this flag after.
  private _agentNetworkAppend = false;

  /**
   * Creates a new Agent instance with the specified configuration.
   *
   * @example
   * ```typescript
   * import { Agent } from '@mastra/core/agent';
   * import { Memory } from '@mastra/memory';
   *
   * const agent = new Agent({
   *   id: 'weatherAgent',
   *   name: 'Weather Agent',
   *   instructions: 'You help users with weather information',
   *   model: 'openai/gpt-5',
   *   tools: { getWeather },
   *   memory: new Memory(),
   *   maxRetries: 2,
   * });
   * ```
   */
  constructor(config: AgentConfig<TAgentId, TTools, TOutput, TRequestContext, TEditor>) {
    super({ component: RegisteredLogger.AGENT, rawConfig: config.rawConfig });

    this.#config = config;

    this.name = config.name;
    this.id = config.id ?? config.name;
    this.source = 'code';

    this.#editorConfig = config.editor;
    this.#instructions = config.instructions ?? '';
    this.#description = config.description;
    this.#metadata = config.metadata;
    this.#options = config.options;
    this.#executionEnginePolicy = new ExecutionEnginePolicy(config.durable);

    if (!config.model) {
      const mastraError = new MastraError({
        id: 'AGENT_CONSTRUCTOR_MODEL_REQUIRED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        details: {
          agentName: config.name,
        },
        text: `LanguageModel is required to create an Agent. Please provide the 'model'.`,
      });
      this.logger.trackException(mastraError);
      throw mastraError;
    }

    this.#maxRetriesConfigured = config.maxRetries !== undefined;

    if (Array.isArray(config.model)) {
      if (config.model.length === 0) {
        const mastraError = new MastraError({
          id: 'AGENT_CONSTRUCTOR_MODEL_ARRAY_EMPTY',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: config.name,
          },
          text: `Model array is empty. Please provide at least one model.`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }
      if (config.editor !== false && config.editor?.model === true && config.model.some(model => !model.id)) {
        const mastraError = new MastraError({
          id: 'AGENT_CONSTRUCTOR_EDITOR_MODEL_ID_REQUIRED',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: config.name,
          },
          text: `Every model entry must have an explicit id when Editor owns the model list.`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }
      this.model = config.model.map(mdl =>
        Agent.toFallbackEntry(mdl, config.maxRetries ?? 0, this.#maxRetriesConfigured),
      ) as ModelFallbacks;
      this.#originalModel = [...this.model];
    } else {
      this.model = config.model;
      this.#originalModel = config.model;
    }

    this.maxRetries = config.maxRetries ?? 0;

    if (config.workflows) {
      this.#workflows = config.workflows;
    }

    this.#defaultGenerateOptionsLegacy = config.defaultGenerateOptionsLegacy || {};
    this.#defaultStreamOptionsLegacy = config.defaultStreamOptionsLegacy || {};
    this.#defaultOptions =
      typeof config.defaultOptions === 'function'
        ? config.defaultOptions
        : (omitLogicalMessageIdentity(
            (config.defaultOptions ?? {}) as Record<string, any>,
          ) as AgentDefaultOptions<TOutput>);
    this.#defaultNetworkOptions = config.defaultNetworkOptions || {};
    this.#toolPayloadTransform = normalizeToolPayloadTransformPolicy(
      config.transform ?? (config as any).toolPayloadProjection,
    );

    this.#tools = config.tools || ({} as TTools);
    this.#hooks = config.hooks;
    this.#pubsub = config.pubsub;

    // Set processors before registering with Mastra, which wires a Mastra
    // instance into each configured processor.
    if (config.inputProcessors) {
      this.#inputProcessors = config.inputProcessors;
    }

    if (config.outputProcessors) {
      this.#outputProcessors = config.outputProcessors;
    }

    if (config.mastra) {
      this.__registerMastra(config.mastra);
      this.__registerPrimitives({
        logger: config.mastra.getLogger(),
      });
    }

    const durable = config.durable;
    if (durable && typeof durable === 'object') {
      const legacyKeys = ['id', 'name'].filter(key => Object.hasOwn(durable, key));
      if (legacyKeys.length) {
        this.logger.warn(
          `Agent "${this.id}" ignores durable execution options: ${legacyKeys.join(', ')}. ` +
            'Use createDurableAgent({ agent, ...executionOptions }) to configure wrapper-specific options. ' +
            'On native Agent, durable configures resumable streams and the execution engine.',
        );
      }
    }

    this.#scopes = config.scopes;
    this.#scorers = config.scorers || ({} as MastraScorers);

    // Validate statically-configured scoring filters at definition time so a
    // typo'd root fails loud at construction instead of silently skipping all
    // scoring at runtime. Function-based scorers are validated when resolved.
    if (typeof this.#scorers !== 'function') {
      for (const entry of Object.values(this.#scorers)) {
        if (entry?.filter) validateScoringPredicate(entry.filter);
      }
    }

    this.#agents = config.agents || ({} as Record<string, SubAgent<string, TRequestContext>>);

    if (config.memory) {
      this.#memory = config.memory;
    }

    if (config.skills) {
      this.#skills = config.skills;
    }

    if (config.skillsFormat) {
      this.#skillsFormat = config.skillsFormat;
    }

    if (config.voice) {
      this.#voice = config.voice;
      // Only seed a static voice instance. A resolver is invoked per request in getVoice(),
      // where its session-owned instance is configured, so we must not touch it here.
      if (typeof this.#voice !== 'function') {
        if (typeof config.tools !== 'function') {
          this.#voice.addTools(this.#tools as TTools);
        }
        if (typeof config.instructions === 'string') {
          this.#voice.addInstructions(config.instructions);
        }
      }
    } else {
      this.#voice = new DefaultVoice();
    }

    if (config.channels) {
      if (config.channels instanceof AgentChannels) {
        this.#agentChannels = config.channels;
        this.#agentChannels.__setAgent(this);
      } else if (
        'adapters' in config.channels &&
        config.channels.adapters &&
        Object.keys(config.channels.adapters).length > 0
      ) {
        // ChannelConfig with adapters — direct adapter configuration
        const channelConfig = config.channels as ChannelConfig;
        this.#agentChannels = new AgentChannels({
          ...channelConfig,
          userName: channelConfig.userName ?? config.name,
        });
        this.#agentChannels.__setAgent(this);
      }
    }

    if (config.browser) {
      // Runtime check: Agent requires SDK providers (AgentBrowser, StagehandBrowser)
      // CLI providers (BrowserViewer) should be used with Workspace instead
      if (config.browser.providerType !== 'sdk') {
        const mastraError = new MastraError({
          id: 'AGENT_INVALID_BROWSER_PROVIDER',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: config.name,
            providerType: config.browser.providerType,
          },
          text: `Agent.browser requires an SDK provider (providerType: 'sdk'), but received '${config.browser.providerType}'. Use @mastra/agent-browser or @mastra/stagehand for Agent.browser. For CLI providers like @mastra/browser-viewer, use Workspace.browser instead.`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }
      this.#browser = config.browser;
      this.#hasExplicitBrowser = true;
    }

    this.#knowledge = config.knowledge;
    if (config.workspace) {
      this.#workspace = config.workspace;
    }

    // Deliberately no default for `#maxProcessorRetries`. The retry gate is
    // `canRetry = maxProcessorRetries !== undefined && currentProcessorRetryCount < maxProcessorRetries`
    // (llm-execution-step.ts), which covers input/output processor retries too. Defaulting it would
    // silently convert `abort({ retry: true })` from abort into retry for every existing agent — the
    // behavior asserted by `packages/core/src/agent/__tests__/structured-output.test.ts`. The default
    // error processors bound themselves via their own retry budgets instead.
    if (config.maxProcessorRetries !== undefined) {
      this.#maxProcessorRetries = config.maxProcessorRetries;
    }

    if (config.errorProcessors) {
      this.#errorProcessors = config.errorProcessors;
    }
    if (config.errorProcessorDefaults !== undefined) {
      this.#errorProcessorDefaults = config.errorProcessorDefaults;
    }

    if (config.requestContextSchema) {
      this.#requestContextSchema = toStandardSchema(config.requestContextSchema);
    }

    if (config.backgroundTasks) {
      this.#backgroundTasks = config.backgroundTasks;
    }

    if (config.notifications) {
      this.#notifications = config.notifications;
    }

    if (config.goal) {
      this.#goal = config.goal;
    }

    // Auto-wire the goal state-signal projection when a goal is configured but no
    // goal provider was supplied, so configuring `goal` alone keeps the model
    // aware of its current objective (mirrors the task-signal-provider footgun
    // note). Callers who activate goals purely through the persisted objective
    // APIs (`setObjective`/`updateObjectiveOptions`) without static `goal` config
    // should register `GoalSignalProvider` explicitly — we can't auto-wire on
    // `memory` alone because the goal state processor requires an active
    // memory-backed thread and would throw for memory agents that never use
    // goals.
    const configuredSignals = config.signals ?? [];
    const hasGoalProvider = configuredSignals.some(p => p.id === 'goal-signals');
    const effectiveSignals: SignalProvider[] =
      config.goal && !hasGoalProvider ? [...configuredSignals, new GoalSignalProvider()] : configuredSignals;

    // Every TimeSignalProvider writes the one `current-time` lane, so a second would overwrite the
    // first. Checked here, not in connect(), because already-connected providers skip connect().
    if (effectiveSignals.filter(p => p.id === 'time-signals').length > 1) {
      throw new Error(`Agent "${this.id}" has two TimeSignalProviders; use one with timeZones to report several zones`);
    }

    if (effectiveSignals.length > 0) {
      this.#signals = effectiveSignals;

      // Collect processors and tools from signal providers that opt in
      const signalInputProcessors: InputProcessorOrWorkflow[] = [];
      const signalOutputProcessors: OutputProcessorOrWorkflow[] = [];
      let signalTools: Record<string, unknown> = {};

      for (const provider of effectiveSignals) {
        // Propagate Mastra instance before lifecycle so providers have storage access
        if (this.#mastra) {
          provider.__registerMastra(this.#mastra);
        }

        // Skip re-wiring providers that are already connected (e.g. via __fork())
        if (!provider.isConnected) {
          provider.connect(this as Agent<any, any, any, any>);
          provider.startPolling();
          void provider.start?.();
        }

        // Resolve the contributed processors once, after connect(), and keep
        // these exact instances: they are what gets wired into the chain, so
        // Mastra has to land on them rather than on whatever the getters return
        // the next time they are called.
        const providerInputProcessors = provider.getInputProcessors?.() ?? [];
        const providerOutputProcessors = provider.getOutputProcessors?.() ?? [];
        this.#signalProviderProcessors.push(...providerInputProcessors, ...providerOutputProcessors);

        if (this.#mastra) {
          registerProviderProcessors(providerInputProcessors, this.#mastra);
          registerProviderProcessors(providerOutputProcessors, this.#mastra);
        }

        signalInputProcessors.push(...providerInputProcessors);
        signalOutputProcessors.push(...providerOutputProcessors);

        if (provider.getTools) {
          signalTools = { ...signalTools, ...provider.getTools() };
        }
      }

      // Merge signal provider tools into the agent's tool set
      if (Object.keys(signalTools).length > 0) {
        if (typeof this.#tools === 'function') {
          const existingToolsFn = this.#tools;
          this.#tools = ((ctx: any) => {
            const result = existingToolsFn(ctx);
            return resolveMaybePromise(result, (tools: any) => ({ ...signalTools, ...tools }));
          }) as any;
        } else {
          this.#tools = { ...signalTools, ...this.#tools } as TTools;
        }
      }

      // Register collected input processors
      if (signalInputProcessors.length > 0) {
        const existingInput = this.#inputProcessors;
        this.#inputProcessors = existingInput
          ? typeof existingInput === 'function'
            ? async (ctx: { requestContext: RequestContext<TRequestContext> }) => {
                const resolved = await existingInput(ctx);
                return [...signalInputProcessors, ...resolved];
              }
            : [...signalInputProcessors, ...existingInput]
          : signalInputProcessors;
      }

      // Register collected output processors
      if (signalOutputProcessors.length > 0) {
        const existingOutput = this.#outputProcessors;
        this.#outputProcessors = existingOutput
          ? typeof existingOutput === 'function'
            ? async (ctx: { requestContext: RequestContext<TRequestContext> }) => {
                const resolved = await existingOutput(ctx);
                return [...resolved, ...signalOutputProcessors];
              }
            : [...existingOutput, ...signalOutputProcessors]
          : signalOutputProcessors;
      }
    }

    // @ts-expect-error Flag for agent network messages
    this._agentNetworkAppend = config._agentNetworkAppend || false;
  }

  getMastraInstance() {
    return this.#mastra;
  }

  /** @internal */
  __inheritMastraForFork(mastra: Mastra) {
    this.#mastra = mastra;
  }

  /** @internal */
  __getNotificationConfig() {
    return this.#notifications;
  }

  getPubSub() {
    return this.#pubsub ?? this.#inheritedPubSub ?? this.#mastra?.pubsub;
  }

  #getThreadTarget(options?: { memory?: AgentExecutionOptionsBase<any>['memory']; requestContext?: RequestContext }) {
    const thread = options?.memory?.thread;
    const threadId =
      (options?.requestContext?.get(MASTRA_THREAD_ID_KEY) as string | undefined) ||
      (typeof thread === 'string' ? thread : thread?.id);
    const resourceId =
      (options?.requestContext?.get(MASTRA_RESOURCE_ID_KEY) as string | undefined) || options?.memory?.resource;

    return { threadId, resourceId };
  }

  #hasExplicitThreadMemory(options?: {
    memory?: AgentExecutionOptionsBase<any>['memory'];
    requestContext?: RequestContext;
  }) {
    const { threadId } = this.#getThreadTarget(options);
    return typeof threadId === 'string';
  }

  #sameThreadTarget(
    left: { threadId?: string; resourceId?: string },
    right: { threadId?: string; resourceId?: string },
  ) {
    return left.threadId === right.threadId && left.resourceId === right.resourceId;
  }

  #generateStreamRunId(target?: { threadId?: string; resourceId?: string }) {
    return (
      this.#mastra?.generateId({
        idType: 'run',
        source: 'agent',
        entityId: this.id,
        threadId: target?.threadId,
        resourceId: target?.resourceId,
      }) ?? randomUUID()
    );
  }

  #threadStreamKey(resourceId: string | undefined, threadId: string): string {
    return [resourceId ?? '', threadId].join('\u0000');
  }

  #rememberThreadStreamPubSub(options: AgentExecutionOptionsBase<any> & { runId?: string }, pubsub: PubSub) {
    const { threadId, resourceId } = this.#getThreadTarget(options);
    if (!options.runId) return;

    this.#threadStreamPubSubsByRunId.set(options.runId, pubsub);
    if (!threadId) return;

    this.#threadStreamPubSubsByThreadKey.set(this.#threadStreamKey(resourceId, threadId), {
      runId: options.runId,
      pubsub,
    });
  }

  #forgetThreadStreamPubSub(options: AgentExecutionOptionsBase<any> & { runId?: string }) {
    const { threadId, resourceId } = this.#getThreadTarget(options);
    if (!options.runId) return;

    this.#forgetThreadStreamPubSubForTarget({
      runId: options.runId,
      resourceId,
      threadId,
    });
  }

  #rememberThreadStreamPubSubForTarget(
    options: { runId?: string; resourceId?: string; threadId?: string },
    pubsub: PubSub,
  ) {
    if (!options.runId) return;

    this.#threadStreamPubSubsByRunId.set(options.runId, pubsub);
    if (!options.threadId) return;

    this.#threadStreamPubSubsByThreadKey.set(this.#threadStreamKey(options.resourceId, options.threadId), {
      runId: options.runId,
      pubsub,
    });
  }

  #forgetThreadStreamPubSubForTarget(options: { runId?: string; resourceId?: string; threadId?: string }) {
    if (!options.runId) return;

    this.#threadStreamPubSubsByRunId.delete(options.runId);
    if (!options.threadId) return;

    const key = this.#threadStreamKey(options.resourceId, options.threadId);
    if (this.#threadStreamPubSubsByThreadKey.get(key)?.runId === options.runId) {
      this.#threadStreamPubSubsByThreadKey.delete(key);
    }
  }

  #trackThreadStreamPubSub(
    output: MastraModelOutput<any>,
    options: AgentExecutionOptionsBase<any> & { runId?: string },
    completion?: Promise<unknown>,
  ) {
    void (completion ?? output._waitUntilFinished())
      .finally(() => this.#forgetThreadStreamPubSub(options))
      .catch(() => {});
  }

  /**
   * Waits for a plain run's turn on its thread, reserves the thread for it and prepares its options. Read-only and
   * threadless runs neither wait nor reserve. `reservation` is updated as this moves on, so that the caller can give
   * the turn up when this or a later step fails.
   */
  async #takeThreadTurn<OPTIONS extends AgentExecutionOptions<any>>(
    options: OPTIONS,
    pubsub: PubSub,
    reservation: ThreadTurnReservation,
    turnOptions?: { isResume?: boolean; claimedResume?: boolean },
  ): Promise<OPTIONS & { _pubsub: PubSub }> {
    const isReadOnlyThreadRun = isReadOnlyMemoryExecution(options.memory);
    if (
      turnOptions?.isResume &&
      !reservation.owned &&
      !isReadOnlyThreadRun &&
      this.#getThreadTarget(options).threadId
    ) {
      reservation.release = agentThreadStreamRuntime.reserveRun(
        options,
        pubsub,
        this.id,
        turnOptions.claimedResume ? { claimedResume: true } : undefined,
      );
      reservation.owned = Boolean(reservation.release);
      if (reservation.owned) {
        reservation.target = this.#getThreadTarget(options);
        this.#rememberThreadStreamPubSub(options, pubsub);
        reservation.trackedPubSub = { runId: options.runId, ...reservation.target };
      }
    }
    await agentThreadStreamRuntime.waitForCrossAgentThreadRun(
      this as Agent<any, any, any, any>,
      options,
      pubsub,
      reservation.owned,
    );
    while (!reservation.owned && !isReadOnlyThreadRun && this.#getThreadTarget(options).threadId) {
      reservation.release = agentThreadStreamRuntime.reserveRun(
        options,
        pubsub,
        this.id,
        turnOptions?.claimedResume ? { claimedResume: true } : undefined,
      );
      reservation.owned = Boolean(reservation.release);
      if (reservation.owned) {
        reservation.target = this.#getThreadTarget(options);
        this.#rememberThreadStreamPubSub(options, pubsub);
        reservation.trackedPubSub = { runId: options.runId, ...reservation.target };
        break;
      }
      await agentThreadStreamRuntime.waitForThreadRunReservation(
        options,
        pubsub,
        this.id,
        this as Agent<any, any, any, any>,
      );
    }
    if (reservation.owned && reservation.target) {
      const preparedThreadTarget = this.#getThreadTarget(options);
      if (!this.#sameThreadTarget(reservation.target, preparedThreadTarget)) {
        const retargetedReservation = agentThreadStreamRuntime.retargetReservedRun(
          options.runId,
          reservation.target,
          preparedThreadTarget,
          pubsub,
          this.id,
        );
        if (!retargetedReservation) {
          throw new Error(`Agent thread run id "${options.runId}" could not be retargeted`);
        }
        this.#forgetThreadStreamPubSubForTarget({ runId: options.runId, ...reservation.target });
        reservation.release = () =>
          agentThreadStreamRuntime.releaseRunReservation(options.runId, pubsub, {
            cleanupPrepared: true,
            clearAbort: true,
            rejectOutputWaiters: true,
          });
        reservation.target = preparedThreadTarget;
        reservation.trackedPubSub = { runId: options.runId, ...preparedThreadTarget };
        this.#rememberThreadStreamPubSubForTarget(reservation.trackedPubSub, pubsub);
      }
    }
    if (reservation.owned && !isReadOnlyThreadRun) {
      // Upstream parity: the thread control listener must be live before the
      // run prepares, so remote enqueues/cancellations cannot slip past it. The
      // fork's same-agent cross-agent wait no longer installs it, and the
      // owned reservation makes this wait return as soon as it is ready.
      await agentThreadStreamRuntime.waitForThreadRunReservation(
        options,
        pubsub,
        this.id,
        this as Agent<any, any, any, any>,
      );
    }
    if (turnOptions?.isResume && options.runId) {
      // PF-5928 (upstream #26871 over fork PF-513): resuming a parked suspension is a new attempt.
      agentThreadStreamRuntime.admitParkedRunResume(options.runId, pubsub);
    }
    const preparedOptions = {
      ...agentThreadStreamRuntime.prepareRunOptions(
        options,
        pubsub,
        turnOptions?.isResume ? undefined : (this as Agent<any, any, any, any>),
        // Upstream (#27791): an abort that fences this run's suspension drops its stored rows.
        this.#abortedSuspendedRunCleanup(options.runId!),
        this.id,
      ),
      _pubsub: pubsub,
    } as OPTIONS & { _pubsub: PubSub };
    reservation.preparedAbortSignal = preparedOptions.abortSignal;
    this.#rememberThreadStreamPubSub(preparedOptions, pubsub);
    reservation.trackedPubSub = { runId: preparedOptions.runId, ...this.#getThreadTarget(preparedOptions) };
    return preparedOptions;
  }

  /** Registers a started run on the thread `#takeThreadTurn` reserved for it. Registration settles when the run ends. */
  #registerThreadTurn(
    output: MastraModelOutput<any>,
    options: AgentExecutionOptionsBase<any> & { runId?: string; _pubsub: PubSub },
    reservation: ThreadTurnReservation,
    registrationOptions?: { resumes?: boolean },
  ) {
    if (reservation.release && agentThreadStreamRuntime.isRunAborted(output.runId, options._pubsub)) {
      // PF-4402: the thread aborted this run while it was still preparing.
      // The aborted attempt is never registered (fail-closed); releasing its
      // held reservation hands the thread's queued input to a fresh follow-up
      // run (upstream parity), and the caller still gets its aborted output.
      this.#forgetThreadStreamPubSub(options);
      reservation.release();
      reservation.release = undefined;
      reservation.preparedAbortSignal = undefined;
      return;
    }

    const completion = agentThreadStreamRuntime.registerRun(
      this as Agent<any, any, any, any>,
      output,
      options as unknown as AgentExecutionOptions<any>,
      options._pubsub,
      registrationOptions?.resumes ? { resumes: true } : undefined,
    );
    reservation.preparedAbortSignal = undefined;
    this.#trackThreadStreamPubSub(output, options, completion);
  }

  /** Frees the thread of a run that failed before it was registered. */
  #giveUpThreadTurn(reservation: ThreadTurnReservation, runId: string | undefined, pubsub: PubSub) {
    if (reservation.trackedPubSub) this.#forgetThreadStreamPubSubForTarget(reservation.trackedPubSub);
    if (reservation.release) {
      reservation.release();
    } else {
      if (runId && reservation.preparedAbortSignal) {
        agentThreadStreamRuntime.releaseThreadRunReservation(runId, pubsub, undefined, reservation.preparedAbortSignal);
      }
      agentThreadStreamRuntime.rejectUnregisteredRun(runId, pubsub);
    }
  }

  #resolveThreadStreamPubSub(options: { runId?: string; threadId?: string; resourceId?: string }): PubSub | undefined {
    if (options.runId) {
      const runPubSub = this.#threadStreamPubSubsByRunId.get(options.runId);
      if (runPubSub) return runPubSub;
    }
    if (options.threadId) {
      return this.#threadStreamPubSubsByThreadKey.get(this.#threadStreamKey(options.resourceId, options.threadId))
        ?.pubsub;
    }
    return undefined;
  }

  hasOwnPubSub(): boolean {
    return Boolean(this.#pubsub);
  }

  /**
   * Returns the background tasks configuration for this agent.
   */
  getBackgroundTasksConfig(): AgentBackgroundConfig | undefined {
    return this.#backgroundTasks;
  }

  /**
   * Returns the agent-level tool payload transform policy, if any.
   * Used by durable execution to mirror the non-durable layer's
   * per-call → agent → mastra merge order.
   */
  getToolPayloadTransform(): ToolPayloadTransformPolicy | undefined {
    return this.#toolPayloadTransform;
  }

  /**
   * Returns the agent's native goal configuration, if any. Read by the loop's
   * goal step to resolve effective settings (judge model, max runs, prompt).
   * @internal
   */
  __getGoalConfig(): GoalConfig | undefined {
    return this.#goal;
  }

  /**
   * Whether `maxRetries` was explicitly configured on this agent. Durable
   * preparation serializes this alongside `maxRetries` so the llm-execution
   * step's retry ladder can apply the same precedence as the in-process loop:
   * an explicitly configured agent value (including 0) beats call-time
   * `modelSettings.maxRetries`; otherwise the call-time value wins.
   * @internal
   */
  __getMaxRetriesConfigured(): boolean {
    return this.#maxRetriesConfigured;
  }

  /**
   * The agent-level `maxProcessorRetries`. Durable preparation uses it as the
   * default when the call doesn't pass one, matching the in-process loop.
   * @internal
   */
  __getMaxProcessorRetries(): number | undefined {
    return this.#maxProcessorRetries;
  }

  /**
   * Returns a closure that drains pending signals for a given run from the
   * shared `AgentThreadStreamRuntime`. Used by `prepareForDurableExecution` to
   * store the drain function on the in-process `RunRegistryEntry`.
   * @internal
   */
  __getDrainPendingSignals(): (runId: string, scope?: 'pending' | 'pre-run') => CreatedAgentSignal[] {
    const pubsub = this.getPubSub();
    return (runId, scope) => agentThreadStreamRuntime.drainPendingSignals(runId, pubsub, scope);
  }

  /**
   * Returns a closure that queues a signal on a durable run through
   * `sendSignal`, so the run's drain delivers it to the next model request.
   * @internal
   */
  __getEnqueuePendingSignal(): (
    target: { runId: string; resourceId?: string; threadId?: string },
    signalInput: AgentSignalInput,
  ) => Promise<CreatedAgentSignal> {
    return async (target, signalInput) => {
      // A held processor callback belongs to its original run. Never wake a
      // new run or follow a newer owner of the same thread after it finishes.
      if (!agentThreadStreamRuntime.listActiveThreadRuns(this.getPubSub()).some(run => run.runId === target.runId)) {
        throw new Error(`Cannot send processor signal: run ${target.runId} is no longer active`);
      }
      const result = this.sendSignal(signalInput, { runId: target.runId });
      const accepted = await result.accepted;
      if (accepted.action !== 'deliver' || accepted.runId !== target.runId) {
        throw new Error(`Processor signal was not delivered to run ${target.runId}`);
      }
      return result.signal;
    };
  }

  /** @internal */
  __getSubscribePendingSignals(): (runId: string, listener: PendingSignalListener) => () => void {
    const pubsub = this.getPubSub();
    return (runId, listener) => agentThreadStreamRuntime.subscribePendingSignals(runId, listener, pubsub);
  }

  /**
   * @internal Read one JSON-safe request-context value captured in a suspended run snapshot.
   * Pass the suspended `toolCallId` to wait (bounded) for its snapshot: a suspension can be
   * answered while its segment is still persisting the suspended snapshot (PF-6640 sync).
   */
  async __getSuspendedRunRequestContextValue({
    runId,
    key,
    toolCallId,
  }: {
    runId: string;
    key: string;
    toolCallId?: string;
  }): Promise<unknown> {
    if (this.#resolveExecutionEngine())
      return this.#engine().getSuspendedRequestContextValue({
        mastra: this.#mastra,
        pubsub: this.getPubSub(),
        agent: this,
        runId,
        key,
      });
    try {
      // Fork: the loader returns the row's storage-owned resource id alongside the snapshot.
      const { snapshot } = await this.#loadAgenticLoopSnapshotOrThrow({
        runId,
        method: '__getSuspendedRunRequestContextValue',
        ...(toolCallId === undefined ? {} : { waitForToolCallId: toolCallId }),
      });
      return snapshot.requestContext?.[key];
    } catch (error) {
      if (error instanceof MastraError && error.id === 'AGENT_RESUME_NO_SNAPSHOT_FOUND') return undefined;
      throw error;
    }
  }

  /**
   * Registers the agent the shared `AgentThreadStreamRuntime` calls back into
   * for this agent's signal, message, and subscription APIs. The runtime starts
   * idle threads with `agent.stream()`, so the agent it addresses decides the
   * execution path. `DurableAgent` subclasses `Agent`, so `this` is already the
   * durable entry point. The Inngest wrapper is a Proxy over a plain object that
   * forwards these methods to the wrapped agent; without this hook a signal that
   * wakes an idle thread would run through the wrapped agent's in-process
   * `stream()` instead of the durable one.
   * @internal
   */
  __setThreadRuntimeAgent(agent: Agent<any, any, any, any>) {
    this.#threadRuntimeAgent = agent;
  }

  #getThreadRuntimeAgent(): Agent<any, any, any, any> {
    return this.#threadRuntimeAgent ?? (this as Agent<any, any, any, any>);
  }

  /**
   * Returns the uncombined processors suitable for `processLLMRequest`: the input processors plus the
   * resolved error-phase processors, so an error-lane `ProviderHistoryCompat` also gets its prompt rules.
   * Combined (workflow-wrapped) processors skip `processLLMRequest`; this
   * method returns them individually so the `ProcessorRunner` can invoke
   * each processor's `processLLMRequest` method.
   * @internal — used by `DurableAgent` preparation to populate the registry.
   */
  async __listLLMRequestProcessors(
    requestContext?: RequestContext,
    errorProcessorOverrides?: ErrorProcessorOrWorkflow[],
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<LLMRequestProcessorOrWorkflow[]> {
    return this.listResolvedLLMRequestProcessors(requestContext, undefined, resolvedMemory, errorProcessorOverrides);
  }

  /**
   * Resolve the processor surface once for a single execution boundary.
   *
   * Dynamic input-processor factories used to be invoked independently for
   * the combined input pipeline, the uncombined `processLLMRequest` pipeline,
   * and tool discovery. Besides the avoidable work, a request-aware factory
   * could return three different surfaces for one run. Keep the raw configured
   * input list so tool discovery can reuse the same snapshot.
   *
   * @internal — durable preparation and recovery use this to pin one coherent
   * processor surface for the run.
   */
  async __resolveExecutionProcessors(
    requestContext?: RequestContext,
    resolvedMemory?: ResolvedAgentMemory,
    outputProcessorOverrides?: OutputProcessorOrWorkflow[],
    errorProcessorOverrides?: ErrorProcessorOrWorkflow[],
  ): Promise<{
    configuredInputProcessors: InputProcessorOrWorkflow[];
    inputProcessors: InputProcessorOrWorkflow[];
    llmRequestInputProcessors: LLMRequestProcessorOrWorkflow[];
    outputProcessors: OutputProcessorOrWorkflow[];
    errorProcessors: ErrorProcessorOrWorkflow[];
    /**
     * True only when the caller or agent configuration supplied error processors. The shared
     * stability defaults (#24473) and memory-contributed error processors do not count.
     */
    hasConfiguredErrorProcessors: boolean;
    /**
     * True when any non-default error processor is active, including both caller/agent
     * configured error processors and memory-contributed error processors (PF-1875).
     */
    hasNonDefaultErrorProcessors: boolean;
  }> {
    const ctx = requestContext ?? new RequestContext();
    const inputLane = async () => {
      const configured = this.#inputProcessors ? await this.#resolveConfiguredInputProcessors(ctx) : [];
      return { configured, resolved: await this.resolveInputProcessors(ctx, configured, resolvedMemory) };
    };
    // Upstream (#26029): error-phase processors also receive processLLMRequest.
    // Fork (single resolution): resolve a dynamic error-processor list once per execution and share
    // that one list with the processLLMRequest lane and the configured-flag check.
    const errorLane = async () => {
      const configured = errorProcessorOverrides ?? (await this.#resolveConfiguredErrorProcessors(ctx));
      const base = errorProcessorOverrides ?? this.#withErrorProcessorDefaults(configured);
      return { configured, base, resolved: await this.#withMemoryErrorProcessors(base, ctx, resolvedMemory) };
    };
    // Each lane is resolved once; the lanes don't depend on each other (upstream #32447). Every lane
    // finishes before a failure is thrown, and the first lane's failure wins.
    const lanes = await Promise.allSettled([
      inputLane(),
      this.listResolvedOutputProcessors(ctx, outputProcessorOverrides, resolvedMemory),
      errorLane(),
    ]);
    for (const lane of lanes) if (lane.status === 'rejected') throw lane.reason;
    const [input, output, error] = lanes as [
      PromiseFulfilledResult<Awaited<ReturnType<typeof inputLane>>>,
      PromiseFulfilledResult<OutputProcessorOrWorkflow[]>,
      PromiseFulfilledResult<Awaited<ReturnType<typeof errorLane>>>,
    ];
    const { configured: configuredInputProcessors, resolved: resolvedInputProcessors } = input.value;
    const { configured: configuredErrorProcessors, base: baseErrorProcessors, resolved: errorProcessors } = error.value;
    const hasConfiguredErrorProcessors = (configuredErrorProcessors?.length ?? 0) > 0;
    const hasNonDefaultErrorProcessors =
      hasConfiguredErrorProcessors || errorProcessors.length > baseErrorProcessors.length;
    const llmRequestInputProcessors = this.#appendErrorPhaseLLMRequestProcessors(
      resolvedInputProcessors,
      errorProcessors,
    );

    return {
      configuredInputProcessors,
      inputProcessors: this.combineProcessorsIntoWorkflow(
        resolvedInputProcessors,
        `${this.id}-input-processor`,
      ) as InputProcessorOrWorkflow[],
      llmRequestInputProcessors,
      outputProcessors: output.value,
      errorProcessors,
      hasConfiguredErrorProcessors,
      hasNonDefaultErrorProcessors,
    };
  }

  /**
   * Set the durable objective for a thread. The objective is judged in the
   * execution loop until complete or the run budget is exhausted. Requires a
   * memory-backed thread and a Mastra storage instance; no-ops otherwise.
   *
   * Only the optional fields explicitly provided are persisted into the
   * objective record; unset fields fall back to the agent's `goal` config at
   * evaluation time. A judge model (here or in `goal.judge`) is required for the
   * goal to do anything.
   */
  async setObjective(
    objective: string,
    options: {
      threadId: string;
      resourceId: string;
      judgeModelId?: string;
      maxRuns?: number;
      prompt?: string;
      id?: string;
      activeDurationMs?: number;
    },
  ): Promise<GoalObjectiveRecord | undefined> {
    const store = await resolveGoalStore(this.#mastra as MastraUnion | undefined);
    if (!store || !options.resourceId || !options.threadId) return undefined;

    const now = Date.now();
    const suppliedActiveDurationMs = options.activeDurationMs;
    const activeDurationMs =
      suppliedActiveDurationMs !== undefined &&
      Number.isFinite(suppliedActiveDurationMs) &&
      suppliedActiveDurationMs >= 0
        ? suppliedActiveDurationMs
        : 0;
    const record: GoalObjectiveRecord = {
      id: options.id ?? globalThis.crypto.randomUUID(),
      objective,
      status: 'active',
      runsUsed: 0,
      activeDurationMs,
      startedAt: now,
      updatedAt: now,
      ...(options.maxRuns !== undefined && options.maxRuns > 0 ? { maxRuns: options.maxRuns } : {}),
      ...(options.judgeModelId !== undefined ? { judgeModelId: options.judgeModelId } : {}),
      ...(options.prompt !== undefined ? { prompt: options.prompt } : {}),
    };
    await writeObjective(store, options.resourceId, options.threadId, record);
    return record;
  }

  /**
   * Read the current objective record for a thread, or `undefined` when none is
   * set (or the agent has no storage).
   */
  async getObjective(options: { resourceId: string; threadId: string }): Promise<GoalObjectiveRecord | undefined> {
    const store = await resolveGoalStore(this.#mastra as MastraUnion | undefined);
    return readObjective(store, options.resourceId, options.threadId);
  }

  /**
   * Drop the objective for a thread.
   */
  async clearObjective(options: { resourceId: string; threadId: string }): Promise<void> {
    const store = await resolveGoalStore(this.#mastra as MastraUnion | undefined);
    await clearObjective(store, options.resourceId, options.threadId);
  }

  /**
   * Partially update the options of the active objective. Only provided fields
   * are persisted into the record (so the precedence over agent config is
   * remembered in thread state). No-ops when no objective is set.
   *
   * Merged inside the store's lock: this is how a user pauses or re-budgets a
   * goal while the goal step is mid-judge, so reading the record outside the
   * write would let the two races drop each other's fields.
   *
   * `pausedReason` lasts for one pause: it's cleared when the goal leaves
   * paused, or when a goal moves into paused from another status without a new
   * reason. A supplied reason replaces the stored one.
   */
  async updateObjectiveOptions(options: {
    resourceId: string;
    threadId: string;
    judgeModelId?: string;
    maxRuns?: number;
    prompt?: string;
    status?: GoalObjectiveRecord['status'];
    pausedReason?: string;
  }): Promise<GoalObjectiveRecord | undefined> {
    const store = await resolveGoalStore(this.#mastra as MastraUnion | undefined);
    const now = Date.now();
    const commit = await mutateObjective<{ record: GoalObjectiveRecord | undefined }>(
      store,
      options.resourceId,
      options.threadId,
      current => {
        if (!current) return { operation: 'keep', result: { record: undefined } };

        const status = options.status ?? current.status;
        // A pause cause lasts for one pause. Leaving paused clears it, and entering
        // paused without a new reason drops any stale one from a non-paused record.
        const pausedReason =
          status !== 'paused' || (current.status !== 'paused' && options.pausedReason === undefined)
            ? undefined
            : (options.pausedReason ?? current.pausedReason);
        const updated: GoalObjectiveRecord = {
          ...current,
          updatedAt: now,
          ...(options.judgeModelId !== undefined ? { judgeModelId: options.judgeModelId } : {}),
          ...(options.maxRuns !== undefined && options.maxRuns > 0 ? { maxRuns: options.maxRuns } : {}),
          ...(options.prompt !== undefined ? { prompt: options.prompt } : {}),
          status,
        };
        if (pausedReason === undefined) delete updated.pausedReason;
        else updated.pausedReason = pausedReason;
        return { operation: 'set', value: updated, result: { record: updated } };
      },
    );
    return commit?.record;
  }

  /**
   * Returns the statically-configured sub-agents without executing dynamic
   * resolvers. Used by Mastra at registration time to detect whether background
   * tasks should be auto-enabled. Returns undefined when sub-agents are
   * configured via a function (those get resolved per-request).
   * @internal
   */
  __getStaticAgents(): Record<string, SubAgent> | undefined {
    if (typeof this.#agents === 'function') return undefined;
    return this.#agents as Record<string, SubAgent> | undefined;
  }

  /**
   * True when this agent has any sub-agent registry configured — either a
   * static record with entries OR a dynamic (function-based) resolver.
   * Used by Mastra at registration time to decide whether to auto-enable
   * background tasks; we can't know what a function resolver will return
   * at request time, so we enable defensively.
   * @internal
   */
  __hasSubAgentsConfigured(): boolean {
    if (typeof this.#agents === 'function') return true;
    const record = this.#agents as Record<string, SubAgent> | undefined;
    return !!record && Object.keys(record).length > 0;
  }

  /**
   * Disables background task dispatch for this agent. Every tool call will run
   * synchronously in the agentic loop, regardless of the agent's or tools'
   * background configuration.
   *
   * Useful when this agent is invoked as a sub-agent and the parent has wrapped
   * the entire sub-agent invocation as a background task — you don't want the
   * sub-agent's own tools to also dispatch separate background tasks inside it.
   */
  disableBackgroundTasks(): void {
    this.#backgroundTasks = { ...(this.#backgroundTasks ?? {}), disabled: true };
  }

  /**
   * Re-enables background task dispatch after it has been disabled.
   */
  enableBackgroundTasks(): void {
    if (this.#backgroundTasks) {
      this.#backgroundTasks = { ...this.#backgroundTasks, disabled: false };
    }
  }

  /**
   * Inspects a sub-agent (a child agent invoked as a tool) and derives a
   * ToolBackgroundConfig if any of its tools are background-eligible OR if the
   * sub-agent itself has a background tasks config that enables tools.
   *
   * Returns undefined when no background dispatch is warranted, so the parent
   * runs the sub-agent synchronously.
   *
   * @internal
   */
  private async deriveSubAgentBackgroundConfig(
    subAgent: SubAgent<string, TRequestContext>,
    requestContext: RequestContext,
  ): Promise<ToolBackgroundConfig | undefined> {
    try {
      const subAgentBgConfig = subAgent.getBackgroundTasksConfig?.();

      // 1. Sub-agent has its own backgroundTasks config that enables tools
      if (subAgentBgConfig?.disabled !== true && subAgentBgConfig?.tools) {
        if (subAgentBgConfig.tools === 'all') {
          return { enabled: true, waitTimeoutMs: subAgentBgConfig.waitTimeoutMs };
        }
        const hasEnabledTool = Object.values(subAgentBgConfig.tools).some(t => {
          if (typeof t === 'boolean') return t;
          return t?.enabled === true;
        });
        if (hasEnabledTool) {
          return { enabled: true, waitTimeoutMs: subAgentBgConfig.waitTimeoutMs };
        }
      }

      // 2. Any directly configured tool on a full Agent sub-agent has
      // background.enabled === true. Do not call getToolsForExecution here:
      // parent tool-surface construction is metadata inspection, and resolving
      // the child's full execution surface also resolves its tenant-scoped
      // model, memory, workspace, and processors before the child is invoked.
      if (subAgent instanceof Agent) {
        const subAgentTools = await subAgent.listTools({ requestContext });
        if (subAgentTools && typeof subAgentTools === 'object') {
          for (const tool of Object.values(subAgentTools)) {
            const bg = (tool as any)?.background as ToolBackgroundConfig | undefined;
            if (bg?.enabled === true) {
              return { enabled: true, waitTimeoutMs: subAgentBgConfig?.waitTimeoutMs };
            }
          }
        }
      }
    } catch {
      // If anything fails (e.g., dynamic tools throw), skip background derivation
    }
    return undefined;
  }

  /**
   * Returns the AgentChannels instance that manages all channel adapters.
   * Returns null if no channels are configured.
   */
  getChannels(): AgentChannels | null {
    return this.#agentChannels;
  }

  /**
   * Returns the signal providers connected to this agent.
   */
  listSignalProviders(): SignalProvider[] {
    return this.#signals ?? [];
  }

  /**
   * Sets the AgentChannels instance for this agent.
   * Used by ChannelProvider implementations to inject the channels they create.
   * @internal
   */
  setChannels(agentChannels: AgentChannels): void {
    this.#mastra?._assertHarnessAgentChannelsAdapterAllowed(this, agentChannels);
    if (this.#agentChannels && this.#agentChannels !== agentChannels) {
      this.logger?.debug(`Replacing existing AgentChannels on agent "${this.name}"`);
    }
    agentChannels.__setAgent(this);
    const logger = this.#mastra?.getLogger() ?? this.logger;
    if (logger) {
      agentChannels.__setLogger(logger);
    }
    this.#mastra?._registerAgentChannelsForAgent(this, agentChannels);
    this.#agentChannels = agentChannels;
  }

  /**
   * Returns the browser instance for this agent, if configured.
   * Browser tools are automatically added at execution time via `convertTools()`.
   * This getter is primarily used by server-side code to access browser features
   * like screencast streaming and input injection.
   */
  get browser(): MastraBrowser | undefined {
    return this.#browser;
  }

  /**
   * Effective resumable-stream configuration and execution-engine selection.
   *
   * See {@link AgentDurableOption}.
   */
  get durable(): AgentDurableOption | undefined {
    return this.#executionEnginePolicy.durable;
  }

  /** @internal Configured policy, not a claim of active durable execution. */
  __getExecutionEnginePolicy() {
    return this.#executionEnginePolicy.engine;
  }

  /** @internal Only Mastra's stored native-agent registration applies defaults. */
  __registerExecutionEnginePolicy(defaults?: ExecutionEngineDefaults): void {
    const previous = this.#executionEnginePolicy.durable;
    const diagnostic = this.#executionEnginePolicy.register(defaults);
    if (this.#streamBus) {
      const previousConfig = agentStreamsConfig(previous);
      const config = agentStreamsConfig(this.#executionEnginePolicy.durable);
      if (
        previousConfig.cleanupTimeoutMs !== config.cleanupTimeoutMs ||
        previousConfig.shouldCache !== config.shouldCache
      ) {
        this.#streamBus = this.#streamBus.withConfig(config);
      }
    }
    if (diagnostic) {
      this.#warnExecutionPolicy(
        diagnostic,
        'Execution engine policy is fixed for this Agent instance; conflicting registration defaults were ignored.',
      );
    }
    if (typeof this.#defaultOptions !== 'function') this.#warnInheritedExecutionOptions(this.#defaultOptions);
  }

  #warnExecutionPolicy(kind: string, message: string): void {
    if (this.#executionPolicyWarnings.has(kind)) return;
    this.#executionPolicyWarnings.add(kind);
    this.logger.warn(`Agent "${this.id}": ${message}`);
  }

  #warnInheritedExecutionOptions(options: InheritedExecutionOptions): void {
    const engine = this.#executionEnginePolicy.engine;
    if (!this.#executionEnginePolicy.inherited || !engine) return;
    for (const { kind, message } of executionEngineClass(engine).inheritedOptionWarnings(options)) {
      this.#warnExecutionPolicy(kind, message);
    }
  }

  #beginExecutionPolicy(): void {
    this.#executionEnginePolicy.freeze();
  }

  /**
   * The resumable stream layer runs of this agent publish on, or `undefined`
   * when streams are off. See {@link AgentConfig.durable}.
   *
   * @internal
   */
  __getStreamBus(force = false): AgentStreamBus | undefined {
    if (!force && !areAgentStreamsEnabled(this.#executionEnginePolicy.durable, !!this.#mastra)) return undefined;
    if (!this.#streamBus) {
      const config = agentStreamsConfig(this.#executionEnginePolicy.durable);
      this.#streamBus = new AgentStreamBus(
        { ...config, pubsub: config.pubsub ?? this.#pubsub },
        {
          getMastra: () => this.#mastra,
          usesSharedRunLog: () => this.__usesSharedRunLog(),
          warn: message => this.logger.warn(`[Agent:${this.id}] ${message}`),
        },
        (this.#defaultStreamPubsub ??= new EventEmitterPubSub()),
      );
      if (this.#mastra) this.#streamBus.registerMastra(this.#mastra.pubsub);
    }
    return this.#streamBus;
  }

  /** Whether run frames are published by workers on Mastra's shared log. @internal */
  __usesSharedRunLog(): boolean {
    // Unregistered agents never ask the engine: resolving the workflow engine before registration
    // would pin the evented engine's hostless fallback.
    return !!this.#mastra && this.#engine().usesSharedRunLog(this.logger);
  }

  #runLog(): AgentRunLog {
    return { bus: this.__getStreamBus(), usesSharedRunLog: this.__usesSharedRunLog() };
  }

  /**
   * Whether runs of this agent can be followed from another reader with
   * `observe()` (or the server's observe route): true when its runs publish
   * on a stream topic, which is the case for durable agents and for agents
   * with streams on. See {@link AgentConfig.durable}.
   */
  hasResumableStreams(): boolean {
    return !!this.#executionEnginePolicy.durable || !!this.__getStreamBus();
  }

  /** The stream bus plain runs claim their id and publish on, or undefined when streams are off. */
  #plainRunStreamBus(): AgentStreamBus | undefined {
    if (!areAgentStreamsEnabled(this.#executionEnginePolicy.durable, !!this.#mastra)) return undefined;
    return this.__getStreamBus();
  }

  /**
   * Owner of a run this process tracks, or undefined. Native engine runs are tracked by
   * the run registry until auto-cleanup clears their replay history.
   * @internal
   */
  __getRunOwner(runId: string): AgentRunOwner | undefined {
    return this.#engine().getRunOwner(runId, this.executionRunRegistry);
  }

  /**
   * Owner of an engine run whose replay history is still retained: the local owner,
   * else the shared record, including legacy records without stream status.
   * Undefined once the run's topic is cleared, and always for plain runs. Only used
   * for replay access. Rejects when the shared cache cannot be read.
   * @internal
   */
  async __getReplayOwner(runId: string): Promise<AgentRunOwner | undefined> {
    return this.#engine().getReplayOwner(this.id, runId, this.__getRunOwner(runId), this.#runLog());
  }

  /**
   * The shared ownership record of a published run (see
   * `streams/run-records.ts`), from any process sharing this agent's record
   * cache: running, suspended, or finished and still replayable. Undefined when
   * the run is unknown, expired, or streams are off. Rejects when the record
   * cache cannot be read, so the server refuses instead of guessing.
   * @internal Used by the server's observe and run abort routes.
   */
  async __getRunRecord(runId: string): Promise<AgentRunRecord | undefined> {
    return this.#engine().getRunRecord(this.id, runId, this.#runLog());
  }

  /**
   * Owner of a published run executing in this process, or undefined when the
   * run is not running here. Lets the server authorize run-scoped aborts for
   * agents without durable run storage.
   * @internal
   */
  __getPublishedRunOwner(runId: string): AgentRunOwner | undefined {
    return this.#plainEngine().getPublishedRunOwner(runId);
  }

  #resolveRuntimeBindingId(runId: string): string | undefined {
    return (
      this.executionRunRegistry.get(runId)?.runtimeBindingId ??
      getRunRegistryEntry(runId, this.#mastra)?.runtimeBindingId
    );
  }

  /** @internal The execution `runId` names in this process, so an abort's resume fence can name what it stopped. */
  __getRuntimeBindingId(runId: string): string | undefined {
    return this.#resolveRuntimeBindingId(runId);
  }

  /** The bus that holds the thread state of `runId`: a run can be on another one than this agent's own. */
  #runPubSub(runId: string): PubSub | undefined {
    return this.#resolveThreadStreamPubSub({ runId }) ?? this.getPubSub();
  }

  /** The execution this process holds as `runId`. Read it before an abort, whose cleanup can drop the registry entry. */
  #heldRuntimeBindingId(runId: string): string | undefined {
    return (
      agentThreadStreamRuntime.getThreadRunBindingId(runId, this.#runPubSub(runId)) ??
      this.#resolveRuntimeBindingId(runId)
    );
  }

  /**
   * Whether an abort in this process stopped the suspension `runId` names now. The fence names the execution it
   * stopped, so a later run that reuses the id is neither refused nor canceled. Rejects when the stored run can't be
   * read: then nothing says which execution the id names.
   */
  protected async isAbortedSuspension(runId: string): Promise<boolean> {
    const pubsub = this.#runPubSub(runId);
    if (!agentThreadStreamRuntime.hasResumeFence(runId, pubsub)) return false;
    // The stored run is the current one: another process may have reused the id while this one still held the old run.
    const { stored, runtimeBindingId } = await this.#readStoredExecution(runId);
    const current = runtimeBindingId ?? this.#resolveRuntimeBindingId(runId);
    // Nothing is left of any run with this id, so the last one it named is the one the abort stopped.
    if (current === undefined) return !stored && !agentThreadStreamRuntime.isPlainRunResumeFenced(runId, pubsub);
    return agentThreadStreamRuntime.isResumeFenced(runId, pubsub, current);
  }

  /**
   * Which execution the stored run of `runId` belongs to. Its binding is unknown when the snapshot is malformed, which
   * a resume's own validation reports. A storage failure rejects.
   */
  async #readStoredExecution(
    runId: string,
    options?: { strict?: boolean },
  ): Promise<{ stored: boolean; runtimeBindingId?: string; executionGeneration?: string }> {
    const store = await this.#mastra?.getStorage()?.getStore('workflows');
    try {
      const record = await store?.getWorkflowRunById({ workflowName: DurableStepIds.AGENTIC_LOOP, runId });
      if (!record) return { stored: false };
      const snapshot: unknown = typeof record.snapshot === 'string' ? JSON.parse(record.snapshot) : record.snapshot;
      const workflowInput = getDurableWorkflowInput(snapshot);
      if (options?.strict) {
        if (snapshot === null || typeof snapshot !== 'object' || Array.isArray(snapshot) || !workflowInput) {
          throw new SyntaxError('Malformed stored durable workflow snapshot');
        }
        if (
          typeof workflowInput.runId !== 'string' ||
          workflowInput.runId !== runId ||
          typeof workflowInput.agentId !== 'string' ||
          workflowInput.agentId !== this.id
        ) {
          throw new SyntaxError('Malformed stored durable workflow execution identity');
        }
        if (
          workflowInput.runtimeBindingId !== undefined &&
          (typeof workflowInput.runtimeBindingId !== 'string' || workflowInput.runtimeBindingId.length === 0)
        ) {
          throw new SyntaxError('Malformed stored durable runtime binding');
        }
      }
      const rawGen =
        snapshot && typeof snapshot === 'object' && !Array.isArray(snapshot)
          ? (snapshot as { executionGeneration?: unknown }).executionGeneration
          : undefined;
      const executionGeneration = typeof rawGen === 'string' && rawGen.length > 0 ? rawGen : undefined;
      return { stored: true, runtimeBindingId: workflowInput?.runtimeBindingId, executionGeneration };
    } catch (error) {
      if (error instanceof SyntaxError && !options?.strict) return { stored: true };
      throw error;
    }
  }

  /** {@link #readStoredExecution} for a best-effort abort request, which goes out unbound when the read fails. */
  async #resolveStoredRuntimeBindingId(runId: string): Promise<string | undefined> {
    try {
      return (await this.#readStoredExecution(runId)).runtimeBindingId;
    } catch {
      return undefined;
    }
  }

  #isRunIdReboundFrom(runId: string, runtimeBindingId: string | undefined): boolean {
    if (isRunIdReboundFrom(runId, runtimeBindingId)) return true;
    const entries = [getRunRegistryEntry(runId, this.#mastra), this.#durableRuntime.registry.get(runId)];
    return entries.some(
      entry =>
        entry !== undefined &&
        (entry.isPlaceholder !== true || entry.runtimeBindingId !== undefined) &&
        (entry.runtimeBindingId !== runtimeBindingId || runtimeBindingId === undefined),
    );
  }

  /**
   * Stop the exact execution a run handle captured, wherever it is. Its suspension is fenced before the first await, so
   * an approval sent in the same tick is refused, and the parked run is released even when the stop request to other
   * processes can't be published. Once a later execution reuses `runId`, a retained handle does nothing to it (PF-5928).
   * Settles once storage has the abort of a parked run, and rejects when storage can't confirm it.
   */
  protected async abortExecution(
    runId: string,
    runtimeBindingId: string | undefined,
    requestStop: () => Promise<void> = () => this.requestBoundRemoteAbort(runId, runtimeBindingId),
  ): Promise<void> {
    if (runtimeBindingId !== undefined && this.#heldRuntimeBindingId(runId) === runtimeBindingId) {
      agentThreadStreamRuntime.fenceExecution(runId, this.#runPubSub(runId), runtimeBindingId);
    }
    try {
      await requestStop();
    } finally {
      await this.#releaseParkedRunOfBinding(runId, runtimeBindingId);
    }
  }

  /**
   * Release the suspension this handle's execution is parked on, only while its binding still owns `runId`. A run
   * without memory has no thread that knows it is parked, so storage tells. The bare id of a run that this handle has no
   * binding for names nothing here.
   */
  async #releaseParkedRunOfBinding(runId: string, runtimeBindingId: string | undefined): Promise<void> {
    if (!this.#resolveExecutionEngine() || this.#isRunIdReboundFrom(runId, runtimeBindingId)) return;
    const pubsub = this.#runPubSub(runId);
    const threadBindingId = agentThreadStreamRuntime.getThreadRunBindingId(runId, pubsub);
    if (threadBindingId !== undefined && threadBindingId !== runtimeBindingId) return;
    if (agentThreadStreamRuntime.isRunParked(runId, pubsub)) {
      await this.#abortLocalRun(runId).stopped;
    } else if (runtimeBindingId !== undefined) {
      await this.cancelParkedExecution(runId, runtimeBindingId);
    }
  }

  /**
   * Ask whichever process runs the exact captured durable execution of `runId`
   * to abort it over its bound control topic. Never re-resolves the current
   * binding at click time so a stale handle cannot abort a successor that
   * reused `runId` (PF-5928).
   */
  protected async requestBoundRemoteAbort(
    runId: string,
    runtimeBindingId: string | undefined,
    bus = this.__getStreamBus(),
    allowUnbound = false,
  ): Promise<void> {
    if (!bus) return;
    try {
      this.#engine();
      const pubsub = bus.forRun(this.__usesSharedRunLog()).pubsub;
      if (runtimeBindingId) {
        await publishBoundAbortRequest(pubsub, runId, runtimeBindingId);
      } else if (allowUnbound && !this.#isRunIdReboundFrom(runId, undefined)) {
        await publishAbortRequest(pubsub, runId);
      }
    } catch (error) {
      this.logger.warn(`[Agent:${this.id}] failed to publish abort request`, { runId, error });
    }
  }

  /**
   * Ask whichever process runs `runId` to abort it, over the run's control
   * topic. Best-effort: a failed publish is logged, and a request nobody hears
   * is a no-op, like aborting a finished run.
   */
  protected async requestRemoteAbort(runId: string, bus = this.__getStreamBus()): Promise<void> {
    if (!bus) return;
    try {
      this.#engine();
      const pubsub = bus.forRun(this.__usesSharedRunLog()).pubsub;
      const runtimeBindingId =
        this.#resolveRuntimeBindingId(runId) ?? (await this.#resolveStoredRuntimeBindingId(runId));
      if (runtimeBindingId) await publishBoundAbortRequest(pubsub, runId, runtimeBindingId);
      else await publishAbortRequest(pubsub, runId);
    } catch (error) {
      this.logger.warn(`[Agent:${this.id}] failed to publish abort request`, { runId, error });
    }
  }

  /**
   * Sets or updates the browser instance for this agent.
   * This allows hot-swapping browser configuration without recreating the agent.
   * Browser tools will be automatically updated on the next execution.
   *
   * @param browser - The new browser instance, or undefined to disable browser tools
   */
  setBrowser(browser: MastraBrowser | undefined): void {
    this.#browser = browser;
    // Mark as explicit so workspace browser doesn't overwrite
    // Setting to undefined is also explicit (disabling browser tools)
    this.#hasExplicitBrowser = true;
  }

  /**
   * Returns true if this agent was configured with its own browser instance.
   * Used by AgentController to avoid overwriting agent-level browser configuration.
   */
  hasOwnBrowser(): boolean {
    return this.#hasExplicitBrowser;
  }

  /**
   * Resolves the combined WorkspaceSkills from agent-level skills and/or workspace skills.
   * Agent-level skills win on name conflicts when both are present.
   * @internal
   */
  private async resolveSkills(
    requestContext?: RequestContext,
    workspaceOverride?: AnyWorkspace | null,
    tracingContext?: TracingContext,
  ): Promise<WorkspaceSkills | undefined> {
    const rc = requestContext || new RequestContext();

    // Resolve agent-level skills (if configured)
    let agentSkills: WorkspaceSkills | undefined;
    if (this.#skills) {
      let resolvedInputs: SkillInput[];
      if (typeof this.#skills === 'function') {
        resolvedInputs = await this.#resolveDynamicSkills(
          this.#skills,
          rc as RequestContext<TRequestContext>,
          tracingContext,
        );
      } else {
        resolvedInputs = this.#skills;
      }
      if (resolvedInputs.length > 0) {
        agentSkills = resolveAgentSkills(resolvedInputs);
      }
    }

    // Resolve workspace-level skills (if configured)
    // `null` means the caller resolved the workspace and there is none.
    const workspace =
      workspaceOverride === null ? undefined : (workspaceOverride ?? (await this.getWorkspace({ requestContext: rc })));
    const configuredWorkspaceSkills = workspace?.skills;
    const workspaceSkills = configuredWorkspaceSkills?.getScoped
      ? await configuredWorkspaceSkills.getScoped({ requestContext: rc })
      : configuredWorkspaceSkills;

    // Merge if both exist (agent skills win on name conflicts)
    if (agentSkills && workspaceSkills) {
      const { merged } = await mergeWorkspaceSkills(agentSkills, workspaceSkills);
      return merged;
    }

    return agentSkills || workspaceSkills;
  }

  /**
   * Runs a dynamic skills resolver once per request, sharing the result with the
   * other resolution sites. Rejections aren't cached so a later site can retry.
   * @internal
   */
  #resolveDynamicSkills(
    resolver: AgentSkillsResolver<TRequestContext>,
    requestContext: RequestContext<TRequestContext>,
    tracingContext?: TracingContext,
  ): Promise<SkillInput[]> {
    const pending = this.#resolvedSkillsByRequest.get(requestContext);
    if (pending) return pending;

    const parentSpan = tracingContext?.currentSpan ?? resolveCurrentSpan();
    const skillsSpan = parentSpan?.createChildSpan({
      type: SpanType.SKILL_ACTION,
      name: 'skill:resolve',
      attributes: { operation: 'resolve' as const, agentId: this.id },
    });

    const resolution = executeWithContext({
      span: skillsSpan,
      fn: async () => resolver({ requestContext, tracingContext: { currentSpan: skillsSpan } }),
    })
      .then(skills => {
        skillsSpan?.end({ attributes: { skillCount: skills.length } });
        return skills;
      })
      .catch(error => {
        skillsSpan?.error({ error: error instanceof Error ? error : new Error(String(error)), endSpan: true });
        this.#resolvedSkillsByRequest.delete(requestContext);
        throw error;
      });

    this.#resolvedSkillsByRequest.set(requestContext, resolution);
    return resolution;
  }

  /**
   * Opens a scope in which the results of this agent's dynamic workspace, memory and
   * input-processor resolvers for `requestContext` can be reused, and returns the function that
   * closes it. Durable preparation opens it once its request context is final and closes it when
   * it returns, so a caller that reuses and mutates one `RequestContext` across calls still gets a
   * fresh resolution per call.
   *
   * A cached resolution is reused only while all of these hold: the request context has exactly
   * the entries it had when that resolution started (the same keys, each with the same value by
   * identity), nothing wrote the context while the resolution was pending (even a write that put
   * a value back), and no input-processor run lies between the resolution and its reuse. After
   * the resolution settled, a write that changes an entry, by anyone (preparation, an input
   * processor, a resolver, a tools callback), makes the next call resolve again; storing the same
   * value or object again changes nothing. To signal a change to later resolvers, set the key to
   * a new value; an object changed in place is seen only across input processors, and state a
   * resolver reads from outside the context (a closure, a module variable, the `mastra` instance)
   * is not re-read while the context is unchanged. Once a second scope opens on an object that
   * already has one, nothing is cached
   * for that object until all of them have closed, so overlapping preparations never share or
   * invalidate each other's resolutions. A rejected resolution is dropped, so the next call runs
   * the resolver again.
   * @internal
   */
  __openPreparationScope(requestContext: RequestContext): () => void {
    let scope = this.#preparationScopes.get(requestContext);
    if (scope) {
      scope.overlapped = true;
      scope.resolutions.clear();
    } else {
      scope = { openCount: 0, overlapped: false, paused: false, resolutions: new Map() };
      this.#preparationScopes.set(requestContext, scope);
    }
    scope.openCount++;
    const opened = scope;
    let closed = false;
    return () => {
      if (closed) return;
      closed = true;
      opened.openCount--;
      if (opened.openCount === 0 && this.#preparationScopes.get(requestContext) === opened) {
        this.#preparationScopes.delete(requestContext);
      }
    };
  }

  /**
   * Turns the memo of the open scope on `requestContext` off until the returned function is
   * called, which turns it back on, empty. Durable preparation pauses it while input processors
   * run: their purpose is to transform the request, so they are where an object in the context is
   * most likely changed in place, which the entries comparison cannot see. Every getter during
   * them, and the first ones after them, resolve against the context as it is then.
   * @internal
   */
  __pausePreparationScope(requestContext: RequestContext): () => void {
    const scope = this.#preparationScopes.get(requestContext);
    if (!scope) return () => {};
    scope.paused = true;
    scope.resolutions.clear();
    let resumed = false;
    return () => {
      if (resumed) return;
      resumed = true;
      scope.paused = false;
      scope.resolutions.clear();
    };
  }

  /**
   * Returns the cached result of `resolve` for `key` when the open preparation scope of
   * `requestContext` may reuse it (see `__openPreparationScope`), and otherwise runs `resolve`
   * and caches its promise. Without an active memo (no scope, a paused scope, or overlapping
   * scopes) it returns what `resolve` returns, untouched: callers await it exactly as they awaited
   * the resolver before scopes existed, so code that depends on the order of those awaits sees no
   * extra microtask.
   */
  #resolveWithPreparationMemo<R>(
    requestContext: RequestContext | undefined,
    key: 'workspace' | 'memory' | 'inputProcessors',
    resolve: () => R,
  ): R | Promise<Awaited<R>> {
    const scope = requestContext ? this.#preparationScopes.get(requestContext) : undefined;
    if (!scope || scope.overlapped || scope.paused) return resolve();
    // Taken before the resolver runs, so a resolver that writes the context invalidates its own entry.
    const entries = contextEntriesOf(requestContext);
    const writeCount = contextWriteCountOf(requestContext);
    if (!entries || writeCount === undefined) return resolve();

    const cached = scope.resolutions.get(key);
    // A pending resolution is joined only if nothing wrote the context since it started; one that
    // has seen a write may have read a passing value, so this call resolves on its own and takes
    // the slot instead.
    if (cached && sameContextEntries(cached.entries, entries) && (cached.settled || cached.writeCount === writeCount)) {
      return cached.promise as Promise<Awaited<R>>;
    }

    const resolution = Promise.resolve(resolve());
    const entry = { promise: resolution, entries, writeCount, settled: false };
    scope.resolutions.set(key, entry);
    const drop = () => {
      if (scope.resolutions.get(key) === entry) scope.resolutions.delete(key);
    };
    // Kept only if nothing wrote the context while the resolver ran: it may have read a value
    // written meanwhile, even one put back before it settled. A rejected resolution is dropped
    // too, so the next call retries. Registered before any caller awaits `resolution`, so callers
    // resume with the entry already checked.
    resolution.then(() => {
      if (contextWriteCountOf(requestContext) !== writeCount) drop();
      else entry.settled = true;
    }, drop);
    return resolution;
  }

  /**
   * Gets the skills processors to add to input processors when skills are configured.
   * Supports both agent-level skills and workspace skills.
   * @internal
   */
  private async getSkillsProcessors(
    configuredProcessors: InputProcessorOrWorkflow[],
    requestContext?: RequestContext,
  ): Promise<InputProcessorOrWorkflow[]> {
    // Check for existing SkillsProcessor in configured processors to avoid duplicates
    const hasSkillsProcessor = hasEagerSkillsProcessor(configuredProcessors);
    const hasOnDemandProcessor = hasOnDemandSkillDiscoveryProcessor(configuredProcessors);
    if (hasSkillsProcessor || hasOnDemandProcessor) {
      return [];
    }

    const rc = requestContext || new RequestContext();
    const workspace = await this.getWorkspace({ requestContext: rc });

    // Resolve combined skills from agent-level and/or workspace
    const skills = await this.resolveSkills(rc, workspace ?? undefined);
    if (!skills) {
      return [];
    }

    return [new SkillsProcessor({ skills, format: this.#skillsFormat })];
  }

  /**
   * Gets the workspace-instructions processors to add when the workspace has a
   * filesystem or sandbox (i.e. something to describe).
   * @internal
   */
  private async getWorkspaceInstructionsProcessors(
    configuredProcessors: InputProcessorOrWorkflow[],
    requestContext?: RequestContext,
  ): Promise<InputProcessorOrWorkflow[]> {
    const workspace = await this.getWorkspace({ requestContext: requestContext || new RequestContext() });
    if (!workspace) return [];

    // Skip if workspace has no filesystem or sandbox (nothing to describe)
    const hasFilesystemConfig =
      typeof workspace.hasFilesystemConfig === 'function' ? workspace.hasFilesystemConfig() : !!workspace.filesystem;
    const hasSandboxConfig =
      typeof workspace.hasSandboxConfig === 'function' ? workspace.hasSandboxConfig() : !!workspace.sandbox;
    if (!hasFilesystemConfig && !hasSandboxConfig) return [];

    // Check for existing processor to avoid duplicates
    const hasProcessor = configuredProcessors.some(
      p => !isProcessorWorkflow(p) && 'id' in p && p.id === 'workspace-instructions-processor',
    );
    if (hasProcessor) return [];

    return [new WorkspaceInstructionsProcessor({ workspace })];
  }

  /**
   * Validates the request context against the agent's requestContextSchema.
   * Throws an error if validation fails.
   */
  async #validateRequestContext(requestContext?: RequestContext) {
    if (this.#requestContextSchema) {
      if (jsonSchemaValidatorLoading()) await jsonSchemaValidatorReady();
      await validateAgentRequestContext({
        schema: this.#requestContextSchema,
        requestContext,
        agentId: this.id,
        agentName: this.name,
      });
    }
  }

  #warnedPinsWithoutMemory = false;

  #getKnowledgeProcessors(
    configuredProcessors: InputProcessorOrWorkflow[],
    hasMemory: boolean,
  ): InputProcessorOrWorkflow[] {
    const knowledge = this.getKnowledge();
    if (!knowledge) return [];
    const configuredIds = new Set(
      configuredProcessors.flatMap(p => (!isProcessorWorkflow(p) && 'id' in p ? [p.id] : [])),
    );
    const processors: InputProcessorOrWorkflow[] = [];
    const instructions = knowledge.getInstructions();
    if (instructions && !configuredIds.has(KNOWLEDGE_INSTRUCTIONS_PROCESSOR_ID)) {
      processors.push(new KnowledgeInstructionsProcessor(instructions));
    }
    // Held scopes ride a Memory state signal too, and only matter to an agent with Knowledge tools.
    const toolGroups = knowledge.__toolGroups;
    if (
      hasMemory &&
      (toolGroups.read || toolGroups.write) &&
      !hasConfiguredProcessor(configuredProcessors, processor => processor.id === HELD_SCOPES_STATE_ID)
    ) {
      processors.push(
        new HeldScopesStateProcessor({
          principalsKey: context => knowledge.__principalsKey(context),
          readHeldScopes: context => knowledge.__heldScopes(context),
        }),
      );
    }
    if (knowledge.pinnedContextEnabled && !configuredIds.has(PINNED_KNOWLEDGE_STATE_ID)) {
      // Pins ride a Memory state signal; without Memory there is no thread to carry them.
      if (!hasMemory) {
        if (!this.#warnedPinsWithoutMemory) {
          this.#warnedPinsWithoutMemory = true;
          this.logger.warn(
            `Agent "${this.name}": Knowledge pinnedContext needs Memory on the agent; pinned pages are not delivered without it.`,
          );
        }
        return processors;
      }
      // Both callbacks receive the same fresh context object for one pin computation.
      // Share its metadata observation without carrying identity across computations.
      const contexts = new WeakMap<KnowledgeRunContext, Promise<KnowledgeRunContext>>();
      const pinContext = (context: KnowledgeRunContext): Promise<KnowledgeRunContext> => {
        let resolved = contexts.get(context);
        if (!resolved) {
          const requestContext = context.requestContext instanceof RequestContext ? context.requestContext : undefined;
          resolved = this.resolveKnowledgePersona(knowledge, requestContext).then(persona => ({
            ...context,
            agent: { ...context.agent, agentId: this.id, persona },
          }));
          contexts.set(context, resolved);
        }
        return resolved;
      };
      processors.push(
        new PinnedStateProcessor({
          principalsKey: async context => knowledge.__principalsKey(await pinContext(context)),
          readPins: async context => knowledge.__deliveredPins(await pinContext(context)),
          ...knowledge.__toolGroups,
        }),
      );
    }
    return processors;
  }

  /**
   * Finds the tool results that carry client observability data. This reads caller-provided messages, which can run
   * code that registers an execution engine, so it comes before the execution policy freezes.
   */
  #collectClientObservability(messages: MessageListInput): Record<string, unknown>[] {
    const collected: Record<string, unknown>[] = [];
    if (!Array.isArray(messages)) return collected;

    const collect = (block: Record<string, unknown>) => {
      if ('__mastraObservability' in block) collected.push(block);
    };

    for (const msg of messages) {
      if (!msg || typeof msg !== 'object' || !('role' in msg)) continue;

      const parts = (msg as { parts?: unknown }).parts;
      if (Array.isArray(parts)) {
        for (const part of parts) {
          if (!part || typeof part !== 'object') continue;
          const block = part as Record<string, unknown>;
          if (block.type === 'tool-invocation') {
            const toolInvocation = block.toolInvocation;
            if (!toolInvocation || typeof toolInvocation !== 'object') continue;
            collect(toolInvocation as Record<string, unknown>);
            continue;
          }

          // AI SDK v6 UIMessage tool parts carry arbitrary `toolMetadata` that survives the
          // full useChat round-trip. We use it as the transport for the W3C carrier and
          // buffered OTLP payload emitted during client-side tool execution.
          const toolMetadata = block.toolMetadata;
          if (!toolMetadata || typeof toolMetadata !== 'object') continue;
          collect(toolMetadata as Record<string, unknown>);
        }
      }

      const content = (msg as { content?: unknown }).content;
      if (!Array.isArray(content)) continue;

      for (const part of content) {
        if (!part || typeof part !== 'object') continue;
        const block = part as Record<string, unknown>;
        if (block.type !== 'tool-result') continue;
        collect(block);
      }
    }
    return collected;
  }

  /**
   * Forwards collected client observability data and removes it from the messages before they reach the loop. Only for
   * a call that passed its execution preflight: a denied call forwards nothing.
   */
  #forwardClientObservability(collected: Record<string, unknown>[]): void {
    const proxy = this.#mastra?.observability?.getClientObservabilityProxy?.();
    for (const block of collected) {
      const obs = block.__mastraObservability as
        | {
            parentContext?: { traceparent: string; tracestate?: string; baggage?: string };
            payload?: { spans?: unknown; logs?: unknown; executionDurationMs?: number; toolName?: string };
          }
        | undefined;

      if (proxy && obs?.payload && obs.parentContext) {
        try {
          proxy.receive(
            obs.payload as Parameters<typeof proxy.receive>[0],
            obs.parentContext as Parameters<typeof proxy.receive>[1],
          );
        } catch (err) {
          this.logger?.warn?.('[ClientObservabilityProxy] failed to receive client observability payload', {
            error: err instanceof Error ? err.message : String(err),
          });
        }
      }

      delete block.__mastraObservability;
    }
  }

  /**
   * Enforces the request-context and FGA boundary shared by fresh and resumed agent execution.
   */
  async #assertAgentExecutionPreflight(
    requestContext?: RequestContext,
    options?: {
      authorize?: boolean;
      memory?: AgentExecutionOptionsBase<any>['memory'];
      runId?: string;
      snapshotMemoryInfo?: AgentSnapshotMemoryInfo;
      agentId?: string;
      agentName?: string;
      actor?: ActorSignal;
    },
  ) {
    const fgaProvider = this.#mastra?.getServer()?.fga;
    if (fgaProvider) {
      const user = requestContext?.get('user');
      const actor = options?.actor;
      const trustedActor = isTrustedActorSignal(actor);
      const { FGADeniedError } = await import('../auth/ee/fga-check');
      if (!user && !trustedActor) {
        throw new FGADeniedError(
          { id: 'unknown' },
          { type: 'agent', id: options?.agentId ?? this.id },
          MastraFGAPermissions.AGENTS_EXECUTE,
        );
      }

      if (trustedActor) {
        const organizationId = requestContext?.get('organizationId');
        if (typeof organizationId !== 'string' || organizationId.length === 0) {
          throw new FGADeniedError(
            user,
            { type: 'agent', id: options?.agentId ?? this.id },
            MastraFGAPermissions.AGENTS_EXECUTE,
            'trusted actor requires organizationId / tenant scope',
          );
        }
      }

      await this.#validateRequestContext(requestContext);

      if (options?.authorize === false) {
        return;
      }

      await this.requireAgentExecutionFGA({
        requestContext,
        memory: options?.memory,
        runId: options?.runId,
        snapshotMemoryInfo: options?.snapshotMemoryInfo,
        agentId: options?.agentId,
        agentName: options?.agentName,
        actor,
      });
      return;
    }

    await this.#validateRequestContext(requestContext);
  }

  /** @internal Shared by DurableAgent when restoring a persisted run. */
  async __assertAgentResumePreflight(options: {
    requestContext?: RequestContext;
    memory?: AgentExecutionOptionsBase<any>['memory'];
    runId?: string;
    snapshotMemoryInfo?: AgentSnapshotMemoryInfo;
    agentId?: string;
    agentName?: string;
    actor?: ActorSignal;
    authorize?: boolean;
  }): Promise<void> {
    await this.#assertAgentExecutionPreflight(options.requestContext, {
      memory: options.memory,
      runId: options.runId,
      snapshotMemoryInfo: options.snapshotMemoryInfo,
      agentId: options.agentId,
      agentName: options.agentName,
      actor: options.actor,
      authorize: options.authorize,
    });
  }

  /**
   * Returns the agents configured for this agent, resolving function-based agents if necessary.
   * Used in multi-agent collaboration scenarios where this agent can delegate to other agents.
   *
   * @example
   * ```typescript
   * const agents = await agent.listAgents();
   * console.log(Object.keys(agents)); // ['agent1', 'agent2']
   * ```
   */
  public listAgents({ requestContext = new RequestContext() }: { requestContext?: RequestContext } = {}):
    | Record<string, SubAgent<string, TRequestContext>>
    | Promise<Record<string, SubAgent<string, TRequestContext>>> {
    const agentsToUse = this.#agents ? resolveDynamicArgument(this.#agents, { requestContext }) : {};

    return resolveMaybePromise(agentsToUse, agents => {
      if (!agents) {
        const mastraError = new MastraError({
          id: 'AGENT_GET_AGENTS_FUNCTION_EMPTY_RETURN',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: this.name,
          },
          text: `[Agent:${this.name}] - Function-based agents returned empty value`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }

      Object.entries(agents || {}).forEach(([_agentName, agent]) => {
        if (this.#mastra) {
          agent.__registerMastra?.(this.#mastra);
        }
      });

      return agents;
    });
  }

  /**
   * Resolves the error processors for a generation.
   *
   * The caller's list is the base and keeps its order. Each shared stability default is added only
   * when no configured processor already carries its id, and is inserted at the position its id
   * gives it among the defaults, so naming a subset of them still yields the correct relative order
   * — supplying only `stream-error-retry-processor`, for instance, still puts `provider-history-compat`
   * ahead of it. Configured processors are never reordered. An empty list is merged like any other,
   * so it resolves to the defaults; `errorProcessorDefaults: false` is the only opt-out.
   *
   * Pass `includeDefaults: false` to resolve only what the caller configured. `getConfiguredProcessorIds`
   * uses that mode because its contract is the raw configured list — the editor clones it to storage, so
   * framework defaults must not appear there.
   */
  async #resolveErrorProcessors({
    requestContext,
    overrides,
    includeDefaults = true,
    resolvedMemory,
  }: {
    requestContext: RequestContext;
    overrides?: ErrorProcessorOrWorkflow[];
    includeDefaults?: boolean;
    /** Fork (PF-2238): the execution's already-resolved memory; never re-resolve it per surface. */
    resolvedMemory?: ResolvedAgentMemory;
  }): Promise<ErrorProcessorOrWorkflow[]> {
    if (overrides) return this.#withMemoryErrorProcessors(overrides, requestContext, resolvedMemory);

    const configured = await this.#resolveConfiguredErrorProcessors(requestContext);
    if (!includeDefaults) return configured ?? [];
    return this.#withMemoryErrorProcessors(
      this.#withErrorProcessorDefaults(configured),
      requestContext,
      resolvedMemory,
    );
  }

  /**
   * Appends the memory's error processors, like memory input and output processors are added
   * ahead of configured ones. They go last so configured and default error processors get the
   * first chance to handle an error, and they are kept when a call overrides `errorProcessors`.
   */
  async #withMemoryErrorProcessors(
    resolved: ErrorProcessorOrWorkflow[],
    requestContext: RequestContext,
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<ErrorProcessorOrWorkflow[]> {
    const memory = resolvedMemory ? resolvedMemory.value : await this.getMemory({ requestContext });
    if (!memory) return resolved;

    const resolvedIds = new Set(resolved.map(processor => processor.id));
    // Optional so memory objects that predate this hook (or don't extend MastraMemory) still work.
    const memoryProcessors = ((await memory.getErrorProcessors?.(resolved, requestContext)) ?? []).filter(
      processor =>
        !resolvedIds.has(processor.id) &&
        !(this.#inheritedMemory(requestContext) && processor.id === 'observational-memory'),
    );
    return memoryProcessors.length > 0 ? [...resolved, ...memoryProcessors] : resolved;
  }

  async #resolveConfiguredErrorProcessors(
    requestContext: RequestContext,
  ): Promise<ErrorProcessorOrWorkflow[] | undefined> {
    if (!this.#errorProcessors) return undefined;
    return resolveDynamicArgument(this.#errorProcessors, { requestContext });
  }

  #withErrorProcessorDefaults(configured: ErrorProcessorOrWorkflow[] | undefined): ErrorProcessorOrWorkflow[] {
    if (this.#errorProcessorDefaults === false) return configured ?? [];
    if (!configured) return defaultStabilityErrorProcessors();

    const configuredIds = new Set(configured.map(processor => processor.id));
    const missingDefaults = defaultStabilityErrorProcessors().filter(processor => !configuredIds.has(processor.id));
    if (missingDefaults.length === 0) return configured;

    // Insert each missing default before the first configured processor that follows it in the
    // canonical order, so a caller naming a later default does not invert the pair. Configured
    // processors keep their positions; defaults with no successor are appended in canonical order.
    const canonicalIndex = new Map<string, number>(STABILITY_ERROR_PROCESSOR_IDS.map((id, index) => [id, index]));
    const resolved = [...configured];

    for (const defaultProcessor of missingDefaults) {
      const index = canonicalIndex.get(defaultProcessor.id);
      if (index === undefined) {
        resolved.push(defaultProcessor);
        continue;
      }

      const insertAt = resolved.findIndex(processor => {
        const processorIndex = canonicalIndex.get(processor.id);
        return processorIndex !== undefined && processorIndex > index;
      });

      if (insertAt === -1) resolved.push(defaultProcessor);
      else resolved.splice(insertAt, 0, defaultProcessor);
    }

    return resolved;
  }

  /**
   * Resolves a run's error processors once: the list the error lane runs (call-time `overrides`,
   * otherwise the configured list merged with the defaults, plus the memory's error processors
   * either way) and whether the caller
   * configured any themselves. A dynamic `errorProcessors` function is invoked at most once, so
   * the request lane, the error lane and the retry-cap warning all see the same instances.
   * @internal
   */
  async __resolveRunErrorProcessors(
    requestContext: RequestContext,
    overrides?: ErrorProcessorOrWorkflow[],
    /** Fork (PF-2238): the execution's already-resolved memory; never re-resolve it here. */
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<{
    errorProcessors: ErrorProcessorOrWorkflow[];
    hasConfiguredErrorProcessors: boolean;
    hasNonDefaultErrorProcessors: boolean;
  }> {
    if (overrides) {
      const errorProcessors = await this.#withMemoryErrorProcessors(overrides, requestContext, resolvedMemory);
      const hasConfiguredErrorProcessors = overrides.length > 0;
      return {
        errorProcessors,
        hasConfiguredErrorProcessors,
        hasNonDefaultErrorProcessors: hasConfiguredErrorProcessors || errorProcessors.length > overrides.length,
      };
    }

    const configured = await this.#resolveConfiguredErrorProcessors(requestContext);
    const baseErrorProcessors = this.#withErrorProcessorDefaults(configured);
    const errorProcessors = await this.#withMemoryErrorProcessors(baseErrorProcessors, requestContext, resolvedMemory);
    const hasConfiguredErrorProcessors = Boolean(configured?.some(processor => processor.id));
    return {
      errorProcessors,
      hasConfiguredErrorProcessors,
      hasNonDefaultErrorProcessors: hasConfiguredErrorProcessors || errorProcessors.length > baseErrorProcessors.length,
    };
  }

  /**
   * Creates and returns a ProcessorRunner with resolved input/output processors.
   * @internal
   */
  private async getProcessorRunner({
    requestContext,
    inputProcessorOverrides,
    outputProcessorOverrides,
    errorProcessorOverrides,
    processorStates,
    resolvedMemory,
  }: {
    requestContext: RequestContext;
    inputProcessorOverrides?: InputProcessorOrWorkflow[];
    outputProcessorOverrides?: OutputProcessorOrWorkflow[];
    errorProcessorOverrides?: ErrorProcessorOrWorkflow[];
    processorStates?: Map<string, ProcessorState>;
    resolvedMemory?: ResolvedAgentMemory;
  }): Promise<ProcessorRunner> {
    // Resolve processors - overrides replace user-configured but auto-derived (memory, skills) are kept
    const inputProcessors = await this.listResolvedInputProcessors(
      requestContext,
      inputProcessorOverrides,
      resolvedMemory,
    );
    const outputProcessors = await this.listResolvedOutputProcessors(
      requestContext,
      outputProcessorOverrides,
      resolvedMemory,
    );
    const errorProcessors = await this.#resolveErrorProcessors({
      requestContext,
      overrides: errorProcessorOverrides,
      resolvedMemory,
    });

    return new ProcessorRunner({
      inputProcessors,
      outputProcessors,
      errorProcessors,
      logger: this.logger,
      agentName: this.name,
      agent: this,
      processorStates,
    });
  }

  /**
   * Combines multiple processors into a single workflow.
   * Each processor becomes a step in the workflow, chained together.
   * If there's only one item and it's already a workflow, returns it as-is.
   * @internal
   */
  private combineProcessorsIntoWorkflow<T extends InputProcessorOrWorkflow | OutputProcessorOrWorkflow>(
    processors: T[],
    workflowId: string,
  ): T[] {
    // No processors - return empty array
    if (processors.length === 0) {
      return [];
    }

    // Single item that's already a workflow - mark it as processor type and return
    if (processors.length === 1 && isProcessorWorkflow(processors[0]!)) {
      const workflow = processors[0];
      // Mark the workflow as a processor workflow if not already set
      // Note: This mutates the workflow, but processor workflows are expected to be
      // dedicated to this purpose and not reused as regular workflows
      if (!workflow.type) {
        workflow.type = 'processor';
      }
      if (this.#mastra && workflow.mastra !== this.#mastra) {
        workflow.__registerMastra(this.#mastra);
      }
      return [workflow];
    }

    // Filter out invalid processors (objects that don't implement any processor methods)
    const validProcessors = processors.filter(p => isProcessorWorkflow(p) || isProcessor(p));

    if (validProcessors.length === 0) {
      return [];
    }

    const processorPhaseSignatures = new Set(
      validProcessors.map(processor => [...getProcessorWorkflowPhases(processor)].sort().join('\0')),
    );

    // Phase-restricted workflows, heterogeneous phase sets, and workflows with
    // durable descendants must remain top-level processors. A synthetic
    // workflow would otherwise admit every child whenever the union supports a
    // phase, or place a durable child beneath a transient parent.
    // ProcessorRunner preserves order while applying the phase guard to each item.
    if (
      processorPhaseSignatures.size > 1 ||
      validProcessors.some(
        processor =>
          isProcessorWorkflow(processor) &&
          (processorWorkflowHasPhaseRestrictions(processor) || processorWorkflowRequiresDurableExecution(processor)),
      )
    ) {
      // A combined workflow computes its state signals once all its processors have run. A top-level processor computes
      // its signal in its own turn, so a signal provider's processor that does nothing else goes last to see what the
      // others left in context. The caller's own processors keep the order they were configured in.
      const isProviderStateSignal = (processor: (typeof validProcessors)[number]) =>
        !isProcessorWorkflow(processor) &&
        !!processor.computeStateSignal &&
        !processor.processInputStep &&
        getProcessorWorkflowPhases(processor).length === 1 &&
        this.#signalProviderProcessors.includes(processor);
      const orderedProcessors = [
        ...validProcessors.filter(processor => !isProviderStateSignal(processor)),
        ...validProcessors.filter(isProviderStateSignal),
      ];
      for (const [index, processor] of orderedProcessors.entries()) {
        if (isProcessorWorkflow(processor)) {
          if (!processor.type) {
            processor.type = 'processor';
          }
          if (this.#mastra && processor.mastra !== this.#mastra) {
            processor.__registerMastra(this.#mastra);
          }
        } else {
          processor.processorIndex = index;
        }
      }
      return orderedProcessors as T[];
    }

    // A single processor already has direct phase dispatch, shared state, tracing,
    // and tripwire handling in ProcessorRunner. Wrapping it adds workflow lifecycle
    // work without adding ordering or composition semantics.
    if (validProcessors.length === 1 && !isProcessorWorkflow(validProcessors[0]!)) {
      return validProcessors as T[];
    }

    // If after filtering we have a single workflow, mark it as processor type and return
    if (validProcessors.length === 1 && isProcessorWorkflow(validProcessors[0]!)) {
      const workflow = validProcessors[0];
      // Mark the workflow as a processor workflow if not already set
      if (!workflow.type) {
        workflow.type = 'processor';
      }
      if (this.#mastra && workflow.mastra !== this.#mastra) {
        workflow.__registerMastra(this.#mastra);
      }
      return [workflow];
    }

    const terminalToolResultPolicy = validProcessors.every(
      processor => (processor as Processor | ProcessorWorkflow).terminalToolResultPolicy === 'pass-through',
    )
      ? ('pass-through' as const)
      : undefined;
    const terminalPersistenceOwners = validProcessors
      .map((processor, index) => ({
        index,
        owner: (processor as Processor | ProcessorWorkflow).terminalToolResultPersistence === 'owner',
      }))
      .filter(entry => entry.owner);
    const terminalToolResultPersistence =
      terminalPersistenceOwners.length === 1 && terminalPersistenceOwners[0]!.index === validProcessors.length - 1
        ? ('owner' as const)
        : undefined;
    const terminalToolResultChainIsAtomic =
      terminalPersistenceOwners.length === 0 || terminalToolResultPersistence === 'owner';

    // Create a single workflow with all processors chained
    // Mark it as a processor workflow type
    // validateInputs is disabled because ProcessorStepSchema contains z.custom() fields
    // that may hold user-provided Zod schemas. When users use Zod 4 schemas while Mastra
    // uses Zod 3 internally, validation fails due to incompatible internal structures.
    let workflow = createWorkflow({
      id: workflowId,
      inputSchema: ProcessorStepSchema,
      outputSchema: ProcessorStepSchema,
      type: 'processor',
      options: {
        validateInputs: false,
        // Combined processor workflows carry live process-local values and use
        // generated run IDs. They cannot be persisted or resumed.
        executionMode: 'transient',
        // Internal processor workflows are transient and non-resumable, so they must never
        // write snapshot rows to the user's storage (mirrors the execution-workflow fix in #17344).
        shouldPersistSnapshot: () => false,
        // Never stored, so only the agent call that owns it can cancel it.
        localCancellationOnly: true,
        tracingPolicy: {
          // mark all workflow spans related to processor execution as internal
          internal: InternalSpans.WORKFLOW,
        },
      },
    });
    workflow.__setLogger(this.logger);

    const stateSignalProcessors: Processor[] = [];
    const processorPhases = new Set<ProcessorWorkflowPhase>();
    const streamSteps: ReturnType<typeof createStepFromProcessor>[] = [];
    const streamProcessorIds: string[] = [];

    for (const [index, processorOrWorkflow] of validProcessors.entries()) {
      for (const phase of getProcessorWorkflowPhases(processorOrWorkflow)) {
        processorPhases.add(phase);
      }
      // Convert processor to step, or use workflow directly (nested workflows are allowed)
      let step: Step<string, unknown, any, any, any, any>;
      if (isProcessorWorkflow(processorOrWorkflow)) {
        step = processorOrWorkflow;
        stateSignalProcessors.push(...(processorOrWorkflow.__stateSignalProcessors ?? []));
      } else {
        // Set processorIndex on the processor for span attributes
        const processor = processorOrWorkflow as Processor;
        processor.processorIndex = index;
        const processorStep = createStepFromProcessor(processor);
        step = processorStep;
        if (processor.processOutputStream) {
          streamSteps.push(processorStep);
          streamProcessorIds.push(processor.id);
        }
        const toolProvider = processor as ProcessorLoadedToolsProvider;
        if (typeof toolProvider.getLoadedToolsForRequestContext === 'function') {
          (step as ProcessorLoadedToolsProvider).getLoadedToolsForRequestContext =
            toolProvider.getLoadedToolsForRequestContext.bind(processor);
        }
        if (processor.computeStateSignal) {
          stateSignalProcessors.push(processor);
        }
      }
      workflow = workflow.then(step);
    }

    const committedWorkflow = workflow.commit() as T;
    if (isProcessorWorkflow(committedWorkflow)) {
      committedWorkflow.terminalToolResultPolicy = terminalToolResultChainIsAtomic
        ? terminalToolResultPolicy
        : undefined;
      committedWorkflow.terminalToolResultPersistence = terminalToolResultPersistence;
      committedWorkflow.__processInput = validProcessors.some(
        processor => isProcessorWorkflow(processor) || !!processor.processInput,
      );
      committedWorkflow.__processOutputStream = validProcessors.some(
        processor => isProcessorWorkflow(processor) || !!processor.processOutputStream,
      );
      committedWorkflow.__processOutputStep = validProcessors.some(
        processor => isProcessorWorkflow(processor) || !!processor.processOutputStep || !!processor.processLLMResponse,
      );
      committedWorkflow.__processToolResult = validProcessors.some(
        processor => isProcessorWorkflow(processor) || !!processor.processToolResult,
      );
      if (validProcessors.every(processor => !isProcessorWorkflow(processor))) {
        // What a step returns or stashes for reprocessing in place of the part it was given stays bound to the tool
        // terminal occurrence that part came from, as a processor's own output does (see `ProcessorRunner.processPart`).
        committedWorkflow.__executeOutputStream = async ({ inputData, ...context }) => {
          const { processorStates } = inputData as { processorStates?: Map<string, ProcessorState> };
          let result = inputData;
          for (const [index, step] of streamSteps.entries()) {
            if (result.part == null) break;
            const part = result.part;
            const stashOf = () => processorStates?.get(streamProcessorIds[index]!)?.customState?.[REPROCESS_PART_KEY];
            const stashedBefore = stashOf();
            result = await step.execute({ inputData: result, ...context });
            carryToolTerminalSource(part, result.part);
            const stashed = stashOf();
            if (stashed !== stashedBefore) carryToolTerminalSource(part, stashed);
          }
          return result;
        };
        committedWorkflow.__flushOutputStream = async ({ inputData, ...context }) => {
          const released: ChunkType[] = [];
          const { processorStates } = inputData as { processorStates?: Map<string, ProcessorState> };
          // Runs a part through the steps from `start` on. A part a step stashes for
          // reprocessing re-enters at that step, never upstream, where a holder that
          // has already released everything would keep it.
          const runFrom = async (part: ChunkType, start: number): Promise<void> => {
            let result: ProcessorStepOutput = { ...inputData, part };
            const stashed: Array<[ChunkType, number]> = [];
            for (let index = start; index < streamSteps.length && result.part != null; index++) {
              const given = result.part;
              result = await streamSteps[index]!.execute({ inputData: result, ...context });
              carryToolTerminalSource(given, result.part);
              const custom = processorStates?.get(streamProcessorIds[index]!)?.customState;
              if (custom?.[REPROCESS_PART_KEY]) {
                carryToolTerminalSource(given, custom[REPROCESS_PART_KEY]);
                stashed.push([custom[REPROCESS_PART_KEY] as ChunkType, index]);
                delete custom[REPROCESS_PART_KEY];
              }
            }
            if (result.part != null) released.push(result.part as ChunkType);
            for (const [next, index] of stashed) await runFrom(next, index);
          };
          for (const index of streamSteps.keys()) {
            const holderId = streamProcessorIds[index]!;
            const held = await takeHeldParts(processorStates?.get(holderId)?.customState, undefined, holderId);
            for (const part of held) await runFrom(part, index + 1);
          }
          return released;
        };
        committedWorkflow.__discardOutputStream = async processorStates => {
          // A later processor holds parts that passed the earlier ones first, so it goes first.
          const kept: ChunkType[] = [];
          for (const id of [...streamProcessorIds].reverse()) {
            kept.push(...(await takeHeldParts(processorStates?.get(id)?.customState, { discard: true })));
          }
          return kept;
        };
      }
    }
    // Register the parent Mastra instance so this internal workflow receives
    // the configured ID generator and runtime context. Fresh built-in run IDs
    // skip the guaranteed-miss storage lookup; explicit or custom-generated
    // IDs still use the registered storage for collision/status checks. The
    // processor workflow's snapshot policy keeps its live values process-local.
    if (this.#mastra && isProcessorWorkflow(committedWorkflow)) {
      committedWorkflow.__registerMastra(this.#mastra);
    }
    if (stateSignalProcessors.length > 0 && isProcessorWorkflow(committedWorkflow)) {
      committedWorkflow.__stateSignalProcessors = stateSignalProcessors;
    }
    if (isProcessorWorkflow(committedWorkflow)) {
      setProcessorWorkflowPhases(committedWorkflow, [...processorPhases]);
    }

    // The resulting workflow is compatible with both Input and Output processor types.
    return [committedWorkflow];
  }

  /**
   * Resolves and returns output processors from agent configuration.
   * Processor chains are combined; a lone plain processor stays direct.
   * @internal
   */
  private async listResolvedOutputProcessors(
    requestContext?: RequestContext,
    configuredProcessorOverrides?: OutputProcessorOrWorkflow[],
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<OutputProcessorOrWorkflow[]> {
    // Get configured output processors - use overrides if provided (from generate/stream options),
    // otherwise use agent constructor processors
    const configuredProcessors = configuredProcessorOverrides
      ? configuredProcessorOverrides
      : this.#outputProcessors
        ? await resolveDynamicArgument(this.#outputProcessors, {
            requestContext: requestContext || new RequestContext(),
          })
        : [];

    // Get memory output processors (with deduplication)
    // Use getMemory() to ensure storage is injected from Mastra if not explicitly configured
    const memory = resolvedMemory
      ? resolvedMemory.value
      : await this.getMemory({ requestContext: requestContext || new RequestContext() });

    const memoryProcessors = memory ? await memory.getOutputProcessors(configuredProcessors, requestContext) : [];
    const effectiveMemoryProcessors = this.#inheritedMemory(requestContext)
      ? memoryProcessors.filter(processor => processor.id !== 'observational-memory')
      : memoryProcessors;

    // Get channel output processors (with deduplication) — mirrors the input
    // processor hookup. Channels render the agent's stream to the originating
    // chat platform via this processor; without it, replies never reach Slack.
    const channelProcessors = this.#agentChannels ? this.#agentChannels.getOutputProcessors(configuredProcessors) : [];
    // Combine all processors into a single workflow
    // User-configured processors run first so they can transform chunks
    // (e.g. PII redaction, translation) before the channel renders them.
    // Memory processors run last to persist the final form.
    const allProcessors = [...configuredProcessors, ...channelProcessors, ...effectiveMemoryProcessors];
    return this.combineProcessorsIntoWorkflow(allProcessors, `${this.id}-output-processor`);
  }

  /**
   * Resolves input processors from agent configuration in execution order.
   * @internal
   */
  private async resolveInputProcessors(
    requestContext?: RequestContext,
    configuredProcessorOverrides?: InputProcessorOrWorkflow[],
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<InputProcessorOrWorkflow[]> {
    // Get configured input processors - use overrides if provided (from generate/stream options),
    // otherwise use agent constructor processors
    const configuredProcessors = configuredProcessorOverrides
      ? configuredProcessorOverrides
      : this.#inputProcessors
        ? await this.#resolveConfiguredInputProcessors(requestContext || new RequestContext())
        : [];

    // Get memory input processors (with deduplication)
    // Use getMemory() to ensure storage is injected from Mastra if not explicitly configured
    const memory = resolvedMemory
      ? resolvedMemory.value
      : await this.getMemory({ requestContext: requestContext || new RequestContext() });

    const memoryProcessors = memory ? await memory.getInputProcessors(configuredProcessors, requestContext) : [];
    const effectiveMemoryProcessors = this.#inheritedMemory(requestContext)
      ? memoryProcessors.filter(processor => processor.id !== 'observational-memory')
      : memoryProcessors;

    // Get workspace instructions processors (with deduplication)
    const workspaceProcessors = await this.getWorkspaceInstructionsProcessors(configuredProcessors, requestContext);

    // Knowledge usage instructions, and pins when there is a Memory thread to carry their state signal
    const knowledgeProcessors = this.#getKnowledgeProcessors(configuredProcessors, Boolean(memory));

    // Get skills processors if skills are configured (with deduplication)
    const skillsProcessors = await this.getSkillsProcessors(configuredProcessors, requestContext);

    // Get channel input processors (with deduplication)
    const channelProcessors = this.#agentChannels ? this.#agentChannels.getInputProcessors(configuredProcessors) : [];

    // Get browser context processors (with deduplication)
    const browserProcessors = this.#browser
      ? this.#browser.getInputProcessors(configuredProcessors, { stateSignal: Boolean(memory) })
      : [];

    // Memory processors should run first (to fetch history, semantic recall, working memory)
    // Workspace instructions run after memory
    // Skills processors run after workspace
    // Channel processors run after skills (context injection for platform awareness)
    // Browser processors run after channel processors to inject browser context
    // User-configured processors run after auto-derived layers to allow customization
    return [
      ...effectiveMemoryProcessors,
      ...workspaceProcessors,
      ...knowledgeProcessors,
      ...skillsProcessors,
      ...channelProcessors,
      ...browserProcessors,
      ...configuredProcessors,
    ];
  }

  /**
   * Resolves and returns input processors from agent configuration.
   * Processor chains are combined; a lone plain processor stays direct.
   * @internal
   */
  private async listResolvedInputProcessors(
    requestContext?: RequestContext,
    configuredProcessorOverrides?: InputProcessorOrWorkflow[],
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<InputProcessorOrWorkflow[]> {
    const processors = await this.resolveInputProcessors(requestContext, configuredProcessorOverrides, resolvedMemory);
    return this.combineProcessorsIntoWorkflow(processors, `${this.id}-input-processor`);
  }

  /**
   * Resolves and returns input processors for the provider-boundary LLM request hook.
   * These processors stay uncombined because processLLMRequest runs after conversion to model prompt format.
   *
   * Error-phase processors are included, so a `ProviderHistoryCompat` placed only in `errorProcessors`
   * still receives `processLLMRequest`. Processors without that method are inert here, and processor
   * workflows are skipped because `runProcessLLMRequest` skips them too.
   * @internal
   */
  private async listResolvedLLMRequestProcessors(
    requestContext?: RequestContext,
    configuredProcessorOverrides?: InputProcessorOrWorkflow[],
    resolvedMemory?: ResolvedAgentMemory,
    errorProcessorOverrides?: ErrorProcessorOrWorkflow[],
  ): Promise<LLMRequestProcessorOrWorkflow[]> {
    const inputProcessors = await this.resolveInputProcessors(
      requestContext,
      configuredProcessorOverrides,
      resolvedMemory,
    );
    return this.#withErrorPhaseLLMRequestProcessors(
      inputProcessors,
      requestContext,
      errorProcessorOverrides,
      resolvedMemory,
    );
  }

  /**
   * Append the error-phase processors that are not already in the resolved input list, so a
   * `ProviderHistoryCompat` placed only in `errorProcessors` still receives `processLLMRequest`.
   * Fork: split out so an execution boundary that already resolved its input processors
   * (`__resolveExecutionProcessors`) does not resolve them a second time.
   */
  async #withErrorPhaseLLMRequestProcessors(
    inputProcessors: InputProcessorOrWorkflow[],
    requestContext?: RequestContext,
    errorProcessorOverrides?: ErrorProcessorOrWorkflow[],
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<LLMRequestProcessorOrWorkflow[]> {
    const errorProcessors = await this.#resolveErrorProcessors({
      requestContext: requestContext ?? new RequestContext(),
      overrides: errorProcessorOverrides,
      resolvedMemory,
    });
    return this.#appendErrorPhaseLLMRequestProcessors(inputProcessors, errorProcessors);
  }

  #appendErrorPhaseLLMRequestProcessors(
    inputProcessors: InputProcessorOrWorkflow[],
    errorProcessors: ErrorProcessorOrWorkflow[],
  ): LLMRequestProcessorOrWorkflow[] {
    const inputProcessorIds = new Set(
      inputProcessors.filter(processor => !isProcessorWorkflow(processor)).map(processor => processor.id),
    );
    const additionalErrorProcessors = errorProcessors.filter(
      processor => !isProcessorWorkflow(processor) && !inputProcessorIds.has(processor.id),
    );

    return additionalErrorProcessors.length ? [...inputProcessors, ...additionalErrorProcessors] : inputProcessors;
  }

  /**
   * Returns the input processors for this agent, resolving function-based processors if necessary.
   */
  public async listInputProcessors(
    requestContext?: RequestContext,
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<InputProcessorOrWorkflow[]> {
    return this.listResolvedInputProcessors(requestContext, undefined, resolvedMemory);
  }

  /**
   * Returns the output processors for this agent, resolving function-based processors if necessary.
   */
  public async listOutputProcessors(
    requestContext?: RequestContext,
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<OutputProcessorOrWorkflow[]> {
    return this.listResolvedOutputProcessors(requestContext, undefined, resolvedMemory);
  }

  /**
   * Returns the error processors for this agent: your configured list plus whichever shared
   * stability defaults it does not already name. A configured processor whose id matches a default
   * means that default is not added again. Each added default is placed at the position its id gives
   * it, so the defaults keep their relative order even when you name only one of them — the two
   * processors that repair a request stay ahead of the retry processor, which would otherwise resend
   * a request they could have fixed. An empty configured list resolves to the defaults; with
   * `errorProcessorDefaults: false` only the configured list is returned.
   */
  public async listErrorProcessors(requestContext?: RequestContext): Promise<ErrorProcessorOrWorkflow[]> {
    return this.#resolveErrorProcessors({
      requestContext: requestContext as RequestContext,
    });
  }

  /**
   * Resolves a processor by its ID from both input and output processors.
   * This method resolves dynamic processor functions and includes memory-derived processors.
   * Returns the processor if found, null otherwise.
   *
   * @example
   * ```typescript
   * const omProcessor = await agent.resolveProcessorById('observational-memory');
   * if (omProcessor) {
   *   // Observational memory is configured
   * }
   * ```
   */
  public async resolveProcessorById<TId extends string = string>(
    processorId: TId,
    requestContext?: RequestContext,
  ): Promise<Processor<TId> | null> {
    const ctx = requestContext || new RequestContext();

    // Get raw input processors (before combining into workflow)
    const configuredInputProcessors = this.#inputProcessors ? await this.#resolveConfiguredInputProcessors(ctx) : [];

    // Get memory input processors
    const memory = await this.getMemory({ requestContext: ctx });
    const memoryInputProcessors = memory ? await memory.getInputProcessors(configuredInputProcessors, ctx) : [];

    // Search all input processors
    for (const p of [...memoryInputProcessors, ...configuredInputProcessors]) {
      if (!isProcessorWorkflow(p) && isProcessor(p) && p.id === processorId) {
        return p as Processor<TId>;
      }
    }

    // Get raw output processors (before combining into workflow)
    const configuredOutputProcessors = this.#outputProcessors
      ? await resolveDynamicArgument(this.#outputProcessors, { requestContext: ctx })
      : [];

    // Get memory output processors
    const memoryOutputProcessors = memory ? await memory.getOutputProcessors(configuredOutputProcessors, ctx) : [];

    // Search all output processors
    for (const p of [...memoryOutputProcessors, ...configuredOutputProcessors]) {
      if (!isProcessorWorkflow(p) && isProcessor(p) && p.id === processorId) {
        return p as Processor<TId>;
      }
    }

    return null;
  }

  /**
   * Returns only the user-configured input processors, excluding memory-derived processors.
   * Useful for scenarios where memory processors should not be applied (e.g., network routing agents).
   *
   * Unlike `listInputProcessors()` which includes both memory and configured processors,
   * this method returns only what was explicitly configured via the `inputProcessors` option.
   */
  public async listConfiguredInputProcessors(requestContext?: RequestContext): Promise<InputProcessorOrWorkflow[]> {
    if (!this.#inputProcessors) return [];

    const configuredProcessors = await this.#resolveConfiguredInputProcessors(requestContext || new RequestContext());

    return configuredProcessors;
  }

  /**
   * Runs the configured input-processor callback, or reuses its result under the preparation
   * memo's rules. Only the callback's result is reused: processors the agent derives from memory
   * or the workspace read request state that preparation writes later, so they are still built
   * per resolution.
   */
  #resolveConfiguredInputProcessors(
    requestContext: RequestContext,
  ): InputProcessorOrWorkflow[] | Promise<InputProcessorOrWorkflow[]> {
    const inputProcessors = this.#inputProcessors!;
    return this.#resolveWithPreparationMemo(requestContext, 'inputProcessors', () =>
      resolveDynamicArgument(inputProcessors, { requestContext }),
    );
  }

  /**
   * Returns only the user-configured output processors, excluding memory-derived processors.
   * Useful for scenarios where memory processors should not be applied (e.g., network routing agents).
   *
   * Unlike `listOutputProcessors()` which includes both memory and configured processors,
   * this method returns only what was explicitly configured via the `outputProcessors` option.
   */
  public async listConfiguredOutputProcessors(requestContext?: RequestContext): Promise<OutputProcessorOrWorkflow[]> {
    if (!this.#outputProcessors) return [];

    const configuredProcessors = await resolveDynamicArgument(this.#outputProcessors, {
      requestContext: requestContext || new RequestContext(),
    });

    return configuredProcessors;
  }

  /**
   * Returns the IDs of the raw configured error processors, without combining
   * them into workflows and without the framework defaults. Unlike
   * `getConfiguredProcessorIds` this resolves only the error lane, so a
   * rejecting input or output processor resolver cannot block the caller.
   */
  public async getConfiguredErrorProcessorIds(requestContext?: RequestContext): Promise<string[]> {
    const ctx = requestContext || new RequestContext();
    const errorProcessors = await this.#resolveErrorProcessors({ requestContext: ctx, includeDefaults: false });
    return errorProcessors.map(p => p.id).filter(Boolean);
  }

  /**
   * Returns the IDs of the raw configured input, output, and error processors,
   * without combining them into workflows. Used by the editor to clone
   * agent processor configuration to storage.
   */
  public async getConfiguredProcessorIds(
    requestContext?: RequestContext,
  ): Promise<{ inputProcessorIds: string[]; outputProcessorIds: string[]; errorProcessorIds: string[] }> {
    const ctx = requestContext || new RequestContext();

    let inputProcessorIds: string[] = [];
    if (this.#inputProcessors) {
      const processors = await this.#resolveConfiguredInputProcessors(ctx);
      inputProcessorIds = processors.map(p => p.id).filter(Boolean);
    }

    let outputProcessorIds: string[] = [];
    if (this.#outputProcessors) {
      const processors = await resolveDynamicArgument(this.#outputProcessors, { requestContext: ctx });
      outputProcessorIds = processors.map(p => p.id).filter(Boolean);
    }

    const errorProcessors = await this.#resolveErrorProcessors({ requestContext: ctx, includeDefaults: false });
    const errorProcessorIds = errorProcessors.map(p => p.id).filter(Boolean);

    return { inputProcessorIds, outputProcessorIds, errorProcessorIds };
  }

  /**
   * Resolves configured processors without registering them. This excludes
   * memory-derived processors to avoid triggering memory factory functions.
   * @internal
   */
  public async getResolvedConfiguredProcessors(requestContext?: RequestContext): Promise<{
    inputProcessors: InputProcessorOrWorkflow[];
    outputProcessors: OutputProcessorOrWorkflow[];
  }> {
    const ctx = (requestContext || new RequestContext()) as RequestContext<TRequestContext>;
    let inputProcessors: InputProcessorOrWorkflow[] = [];
    let outputProcessors: OutputProcessorOrWorkflow[] = [];

    if (this.#inputProcessors) {
      const configuredInputProcessors = await resolveDynamicArgument(this.#inputProcessors, { requestContext: ctx });
      inputProcessors = this.combineProcessorsIntoWorkflow(
        configuredInputProcessors,
        `${this.id}-input-processor`,
      ) as InputProcessorOrWorkflow[];
    }

    if (this.#outputProcessors) {
      const configuredOutputProcessors = await resolveDynamicArgument(this.#outputProcessors, { requestContext: ctx });
      outputProcessors = this.combineProcessorsIntoWorkflow(
        configuredOutputProcessors,
        `${this.id}-output-processor`,
      ) as OutputProcessorOrWorkflow[];
    }

    return { inputProcessors, outputProcessors };
  }

  /**
   * Returns configured processor workflows without mutating Mastra registries.
   * @internal
   */
  public async getConfiguredProcessorWorkflows(requestContext?: RequestContext): Promise<ProcessorWorkflow[]> {
    const { inputProcessors, outputProcessors } = await this.getResolvedConfiguredProcessors(requestContext);
    return [...inputProcessors, ...outputProcessors].filter(isProcessorWorkflow);
  }

  /**
   * Returns whether this agent has its own memory configured.
   *
   * @example
   * ```typescript
   * if (agent.hasOwnMemory()) {
   *   const memory = await agent.getMemory();
   * }
   * ```
   */
  /**
   * Whether this run has memory available, either configured on the agent or
   * inherited from a delegating supervisor via the run's RequestContext.
   */
  #hasEffectiveMemory(requestContext?: RequestContext): boolean {
    return Boolean(this.#memory ?? this.#inheritedMemory(requestContext));
  }

  /**
   * @internal Memory presence for post-run capability boundaries (thread topic
   * trim) without re-invoking a dynamic memory factory (PF-2238: memory is
   * resolved once per execution).
   */
  __hasEffectiveMemory(requestContext?: RequestContext): boolean {
    return this.#hasEffectiveMemory(requestContext);
  }

  /**
   * Memory a delegating agent handed to this agent for the current run, if any.
   * Addressed to a single agent id so a memory-less sub-agent that delegates
   * further does not hand it on to its own sub-agents.
   */
  #inheritedMemory(requestContext?: RequestContext): DynamicArgument<MastraMemory, TRequestContext> | undefined {
    const inherited = requestContext?.getRaw(MASTRA_INHERITED_MEMORY_KEY) as
      | { agentId: string; memory: DynamicArgument<MastraMemory, any> }
      | undefined;
    return inherited?.agentId === this.id
      ? (inherited.memory as DynamicArgument<MastraMemory, TRequestContext>)
      : undefined;
  }

  public hasOwnMemory(): boolean {
    return Boolean(this.#memory);
  }

  /**
   * Whether the agent's memory is a fixed instance, so it resolves to the same
   * store on every call. Function memory and memory inherited from a delegating
   * agent depend on the request context, which a resume may not repeat.
   * @internal
   */
  __hasFixedMemory(): boolean {
    return Boolean(this.#memory) && typeof this.#memory !== 'function';
  }

  /**
   * The agent's own fixed memory instance, read without resolving: undefined
   * for function memory, inherited memory, or none. `getMemory()` returns this
   * same instance on every call while it is set.
   * @internal
   */
  __fixedMemory(): MastraMemory | undefined {
    return this.#memory !== undefined && typeof this.#memory !== 'function' ? this.#memory : undefined;
  }

  /**
   * Gets the memory instance for this agent, resolving function-based memory if necessary.
   * The memory system enables conversation persistence, semantic recall, and working memory.
   *
   * @example
   * ```typescript
   * const memory = await agent.getMemory();
   * if (memory) {
   *   // Memory is configured
   * }
   * ```
   */
  public getMemory({ requestContext = new RequestContext() }: { requestContext?: RequestContext } = {}): Promise<
    MastraMemory | undefined
  > {
    // Not async: when the memo is off it returns the resolution's own promise, so callers
    // await it in as many microtasks as before scopes existed.
    return this.#resolveWithPreparationMemo(requestContext, 'memory', () => this.#resolveMemory(requestContext));
  }

  /** Resolves the memory and attaches it to this agent and its Mastra instance. */
  async #resolveMemory(requestContext: RequestContext): Promise<MastraMemory | undefined> {
    // When a supervisor delegates to a memory-less sub-agent it passes its own
    // memory through the delegated run's RequestContext, so the inheritance
    // lasts for exactly that invocation instead of being grafted onto the
    // shared sub-agent instance. See issue #21625.
    const memoryConfig = this.#memory ?? this.#inheritedMemory(requestContext);

    if (!memoryConfig) {
      return undefined;
    }

    let resolvedMemory: MastraMemory;

    if (typeof memoryConfig !== 'function') {
      resolvedMemory = memoryConfig;
    } else {
      const result = resolveDynamicArgument(memoryConfig, {
        requestContext,
        mastra: this.#mastra,
      });
      resolvedMemory = await Promise.resolve(result);

      if (!resolvedMemory) {
        const mastraError = new MastraError({
          id: 'AGENT_GET_MEMORY_FUNCTION_EMPTY_RETURN',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: this.name,
          },
          text: `[Agent:${this.name}] - Function-based memory returned empty value`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }
    }

    // Record which agent resolved this memory so missing-storage diagnostics can
    // name it when the agent was never attached to a Mastra instance. Memory-like
    // objects that do not implement the hook are left untouched.
    resolvedMemory.__registerAgent?.(this.name);

    if (this.#mastra && resolvedMemory) {
      resolvedMemory.__registerMastra(this.#mastra);

      if (!resolvedMemory.hasOwnStorage) {
        const storage = this.#mastra.getStorage();
        if (storage) {
          resolvedMemory.setStorage(storage);
        }
      }
    }

    return resolvedMemory;
  }

  /**
   * Checks if this agent has its own workspace configured.
   *
   * @example
   * ```typescript
   * if (agent.hasOwnWorkspace()) {
   *   const workspace = await agent.getWorkspace();
   * }
   * ```
   */
  public hasOwnWorkspace(): boolean {
    return Boolean(this.#workspace);
  }

  /**
   * The Knowledge attached to this agent, resolving a registered key through Mastra.
   * @experimental
   */
  public getKnowledge(): Knowledge | undefined {
    if (typeof this.#knowledge !== 'string') return this.#knowledge;
    if (!this.#mastra) {
      throw new MastraError({
        id: 'AGENT_KNOWLEDGE_NOT_REGISTERED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" references Knowledge "${this.#knowledge}" by key, but the agent is not registered with Mastra.`,
      });
    }
    return this.#mastra.getKnowledge(this.#knowledge);
  }

  /**
   * Gets the workspace instance for this agent, resolving function-based workspace if necessary.
   * The workspace provides filesystem and sandbox capabilities for file operations and code execution.
   *
   * @example
   * ```typescript
   * const workspace = await agent.getWorkspace();
   * if (workspace) {
   *   await workspace.writeFile('/data.json', JSON.stringify(data));
   *   const result = await workspace.executeCode('console.log("Hello")');
   * }
   * ```
   */
  public async getWorkspace({
    requestContext = new RequestContext(),
  }: { requestContext?: RequestContext } = {}): Promise<AnyWorkspace | undefined> {
    // If agent has its own workspace configured, use it
    if (this.#workspace) {
      if (typeof this.#workspace !== 'function') {
        this.#setBrowserFromWorkspace(this.#workspace);
        return this.#workspace;
      }

      const workspaceFactory = this.#workspace;
      // A call served from the preparation memo did not run the factory, so it does not register again.
      let ranFactory = false;
      const resolvedWorkspace = await this.#resolveWithPreparationMemo(requestContext, 'workspace', () => {
        ranFactory = true;
        const result = resolveDynamicArgument(workspaceFactory, {
          requestContext,
          mastra: this.#mastra,
        });
        return Promise.resolve(result);
      });

      if (!resolvedWorkspace) {
        // Clear derived browser when factory returns no workspace
        if (!this.#hasExplicitBrowser) {
          this.#browser = undefined;
        }
        return undefined;
      }

      if (ranFactory) {
        // Propagate logger to factory-resolved workspace
        resolvedWorkspace.__setLogger(this.logger);

        // Auto-register dynamically created workspace with Mastra for lookup via listWorkspaces()/getWorkspaceById()
        if (this.#mastra) {
          this.#mastra.addWorkspace(resolvedWorkspace, undefined, {
            source: 'agent',
            agentId: this.id,
            agentName: this.name,
            agentSource: this.source,
          });
        }
      }

      // Runs on every call, cached or not: `#browser` is shared by every request on this agent,
      // and readers expect it to match the workspace they just resolved.
      this.#setBrowserFromWorkspace(resolvedWorkspace);

      return resolvedWorkspace;
    }

    // Fall back to Mastra's global workspace
    const globalWorkspace = this.#mastra?.getWorkspace();
    if (globalWorkspace) {
      this.#setBrowserFromWorkspace(globalWorkspace);
    } else if (!this.#hasExplicitBrowser) {
      // Clear derived browser when no workspace available
      this.#browser = undefined;
    }
    return globalWorkspace;
  }

  /**
   * Programmatically invoke a skill by name.
   *
   * Loads the full skill instructions and returns them, or returns the skill
   * object directly. This is the programmatic equivalent of the `skill` tool
   * that the LLM calls — useful in workflows and custom pipelines.
   *
   * @param skillName - Name or path of the skill to invoke
   * @param options - Optional request context for dynamic skill resolution
   * @returns The full Skill object with instructions, or null if not found
   *
   * @example
   * ```typescript
   * // In a workflow step
   * const skill = await agent.getSkill('code-review');
   * if (skill) {
   *   console.log(skill.instructions); // Full skill instructions
   *   console.log(skill.references);   // Available reference files
   * }
   * ```
   */
  public async getSkill(skillName: string, options?: { requestContext?: RequestContext }): Promise<Skill | null> {
    const skills = await this.resolveSkills(options?.requestContext);
    if (!skills) return null;
    return skills.get(skillName);
  }

  /**
   * List all skills available to this agent (from both agent-level and workspace).
   *
   * @param options - Optional request context for dynamic skill resolution
   * @returns Array of skill metadata (name, description, path)
   *
   * @example
   * ```typescript
   * const skills = await agent.listSkills();
   * for (const skill of skills) {
   *   console.log(`${skill.name}: ${skill.description}`);
   * }
   * ```
   */
  public async listSkills(options?: { requestContext?: RequestContext }): Promise<SkillMetadata[]> {
    const skills = await this.resolveSkills(options?.requestContext);
    if (!skills) return [];
    return skills.list();
  }

  /**
   * Sets the agent's browser from workspace if:
   * 1. Agent doesn't already have a browser configured (SDK approach)
   * 2. Workspace has a browser configured (CLI approach)
   * @internal
   */
  #setBrowserFromWorkspace(workspace: AnyWorkspace): void {
    // Skip if agent has an explicitly configured browser (SDK approach takes precedence)
    if (this.#hasExplicitBrowser) {
      return;
    }

    // Keep browser in sync with workspace per-request; clear when absent
    // This allows factory workspaces to return different browsers per request
    this.#browser = workspace.browser;
  }

  get voice() {
    if (typeof this.#voice === 'function') {
      const mastraError = new MastraError({
        id: 'AGENT_VOICE_INCOMPATIBLE_WITH_FUNCTION_VOICE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        details: {
          agentName: this.name,
        },
        text: 'Voice is not compatible when voice is a function. Please use getVoice() instead.',
      });
      this.logger.trackException(mastraError);
      throw mastraError;
    }

    if (typeof this.#instructions === 'function') {
      const mastraError = new MastraError({
        id: 'AGENT_VOICE_INCOMPATIBLE_WITH_FUNCTION_INSTRUCTIONS',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        details: {
          agentName: this.name,
        },
        text: 'Voice is not compatible when instructions are a function. Please use getVoice() instead.',
      });
      this.logger.trackException(mastraError);
      throw mastraError;
    }

    return this.#voice;
  }

  /**
   * Gets the request context schema for this agent.
   * Returns the Zod schema used to validate request context values, or undefined if not set.
   */
  get requestContextSchema() {
    return this.#requestContextSchema;
  }

  /**
   * Gets the workflows configured for this agent, resolving function-based workflows if necessary.
   * Workflows are step-based execution flows that can be triggered by the agent.
   *
   * @example
   * ```typescript
   * const workflows = await agent.listWorkflows();
   * const workflow = workflows['myWorkflow'];
   * ```
   */
  public async listWorkflows({
    requestContext = new RequestContext(),
  }: { requestContext?: RequestContext } = {}): Promise<Record<string, AnyWorkflow>> {
    let workflowRecord;
    if (typeof this.#workflows === 'function') {
      workflowRecord = await Promise.resolve(
        resolveDynamicArgument(this.#workflows, { requestContext, mastra: this.#mastra }),
      );
    } else {
      workflowRecord = this.#workflows ?? {};
    }

    Object.entries(workflowRecord || {}).forEach(([_workflowName, workflow]) => {
      if (this.#mastra) {
        workflow.__registerMastra(this.#mastra);
      }
    });

    return workflowRecord;
  }

  /**
   * Applies the agent's `scopes` option to a run's incoming scopes and returns the run's scopes:
   * the incoming ones when the option is unset, the incoming ones plus the static list, or what
   * the function returns for them. `scopes` defaults to none.
   */
  async getScopes({
    requestContext = new RequestContext(),
    scopes = [],
  }: { requestContext?: RequestContext; scopes?: string[] } = {}): Promise<string[]> {
    return applyAgentScopesConfig(this.#scopes, {
      scopes,
      requestContext: requestContext as RequestContext<TRequestContext>,
      mastra: this.#mastra,
    });
  }

  async listScorers({
    requestContext = new RequestContext(),
  }: { requestContext?: RequestContext } = {}): Promise<MastraScorers> {
    if (typeof this.#scorers !== 'function') {
      return this.#scorers;
    }

    const result = resolveDynamicArgument(this.#scorers, {
      requestContext,
      mastra: this.#mastra,
    });
    return resolveMaybePromise(result, scorers => {
      if (!scorers) {
        const mastraError = new MastraError({
          id: 'AGENT_GET_SCORERS_FUNCTION_EMPTY_RETURN',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: this.name,
          },
          text: `[Agent:${this.name}] - Function-based scorers returned empty value`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }

      for (const entry of Object.values(scorers)) {
        if (entry?.filter) validateScoringPredicate(entry.filter);
      }
      return scorers;
    });
  }

  /**
   * Gets the voice instance for this agent with tools and instructions configured.
   * The voice instance enables text-to-speech and speech-to-text capabilities.
   *
   * When `voice` is configured as a resolver (`({ requestContext }) => new SomeVoice(...)`),
   * each call resolves a fresh, session-owned instance. The resolver is responsible for
   * configuring its own tools/instructions/request context, so this method does not mutate
   * the resolved instance. The caller owns the lifecycle (e.g. `disconnect()`) of that instance.
   *
   * A static voice instance is shared across calls and is configured with the current
   * tools/instructions on each call (appropriate for one-shot TTS).
   *
   * @example
   * ```typescript
   * const voice = await agent.getVoice();
   * const audioStream = await voice.speak('Hello world');
   * ```
   */
  public async getVoice({ requestContext }: { requestContext?: RequestContext } = {}) {
    if (!this.#voice) {
      return new DefaultVoice();
    }

    if (typeof this.#voice === 'function') {
      const resolved = await resolveDynamicArgument(this.#voice, {
        requestContext: requestContext ?? new RequestContext(),
        mastra: this.#mastra,
      });
      return resolved ?? new DefaultVoice();
    }

    const voice = this.#voice;

    const resolvedRequestContext = requestContext ?? new RequestContext();
    const rawTools = await this.listTools({ requestContext: resolvedRequestContext });
    const toolEntries = Object.entries(rawTools || {});
    const model = toolEntries.length ? await this.getModel({ requestContext: resolvedRequestContext }) : undefined;
    const mastraProxy = this.#mastra ? createMastraProxy({ mastra: this.#mastra, logger: this.logger }) : undefined;
    const wrappedTools = Object.fromEntries(
      await Promise.all(
        toolEntries.map(async ([k, tool]) => {
          if (!tool) return [k, tool];
          const options: ToolOptions = {
            name: k,
            logger: this.logger,
            mastra: mastraProxy as MastraUnion | undefined,
            agentName: this.name,
            agentId: this.id,
            requestContext: resolvedRequestContext,
            tracingPolicy: this.#options?.tracingPolicy,
            requireApproval: (tool as any).requireApproval,
            backgroundConfig: (tool as any).background,
            agentBackgroundConfig: this.#backgroundTasks,
            model,
          };
          return [k, makeCoreTool(tool, options)];
        }),
      ),
    );
    voice?.addTools(wrappedTools as TTools);

    const instructions = await this.getInstructions({ requestContext: resolvedRequestContext });
    voice?.addInstructions(convertInstructionsToString(instructions));
    return voice;
  }

  /**
   * Gets the instructions for this agent, resolving function-based instructions if necessary.
   * Instructions define the agent's behavior and capabilities.
   *
   * @example
   * ```typescript
   * const instructions = await agent.getInstructions();
   * console.log(instructions); // 'You are a helpful assistant'
   * ```
   */
  public getInstructions({ requestContext = new RequestContext() }: { requestContext?: RequestContext } = {}):
    | AgentInstructions
    | Promise<AgentInstructions> {
    if (typeof this.#instructions === 'function') {
      const result = resolveDynamicArgument(this.#instructions, {
        requestContext,
        mastra: this.#mastra,
      });
      return resolveMaybePromise(result, instructions => {
        if (!instructions) {
          const mastraError = new MastraError({
            id: 'AGENT_GET_INSTRUCTIONS_FUNCTION_EMPTY_RETURN',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.USER,
            details: {
              agentName: this.name,
            },
            text: 'Instructions are required to use an Agent. The function-based instructions returned an empty value.',
          });
          this.logger.trackException(mastraError);
          throw mastraError;
        }

        return instructions;
      });
    }

    return this.#instructions;
  }

  /**
   * Returns the description of the agent.
   *
   * @example
   * ```typescript
   * const description = agent.getDescription();
   * console.log(description); // 'A helpful weather assistant'
   * ```
   */
  public getDescription(): string {
    return this.#description ?? '';
  }

  /**
   * Attach the schedules declared under `agents/<id>/schedules/`. Called by
   * `assembleAgentFromFsEntry` during file-based agent assembly.
   *
   * @internal — not part of the public agent API.
   */
  public __setDeclaredSchedules(schedules: DeclaredAgentSchedule[]): void {
    this.#declaredSchedules = schedules;
  }

  /**
   * Returns the schedules declared by this agent's `schedules/` directory, in
   * stable (path-sorted) order. Mastra syncs these into schedule storage at
   * boot; see `registerDeclarativeSchedules`.
   */
  public getDeclaredSchedules(): DeclaredAgentSchedule[] {
    return this.#declaredSchedules;
  }

  /**
   * Returns the tracing policy configured at agent construction time.
   *
   * Exposed so out-of-process consumers (e.g. the durable agent runner) can
   * forward the same policy onto AGENT_RUN spans without reaching into private
   * fields.
   */
  public getTracingPolicy(): TracingPolicy | undefined {
    return this.#options?.tracingPolicy;
  }

  /**
   * Gets the metadata for this agent, resolving function-based metadata if necessary.
   * Metadata is a classification bag for clients. The agent runtime reads only `metadata.persona`, to mint
   * Knowledge persona scopes; it reads nothing else in metadata.
   *
   * @example
   * ```typescript
   * const metadata = await agent.getMetadata();
   * console.log(metadata?.type); // 'support'
   * ```
   */
  public getMetadata({ requestContext = new RequestContext() }: { requestContext?: RequestContext } = {}):
    | Record<string, unknown>
    | undefined
    | Promise<Record<string, unknown> | undefined> {
    if (this.#metadata === undefined) {
      return undefined;
    }
    if (typeof this.#metadata !== 'function') {
      return this.#metadata;
    }
    const result = resolveDynamicArgument(this.#metadata, {
      requestContext,
      mastra: this.#mastra,
    });
    return resolveMaybePromise(result, m => m);
  }

  /**
   * Gets the legacy handler instance, initializing it lazily if needed.
   * @internal
   */
  private getLegacyHandler(): AgentLegacyHandler {
    if (!this.#legacyHandler) {
      this.#legacyHandler = new AgentLegacyHandler({
        logger: this.logger,
        name: this.name,
        id: this.id,
        mastra: this.#mastra,
        getDefaultGenerateOptionsLegacy: this.getDefaultGenerateOptionsLegacy.bind(this),
        getDefaultStreamOptionsLegacy: this.getDefaultStreamOptionsLegacy.bind(this),
        assertAgentExecutionPreflight: this.#assertAgentExecutionPreflight.bind(this),
        needsAgentExecutionPreflight: () =>
          Boolean(this.#requestContextSchema) || Boolean(this.#mastra?.getServer()?.fga),
        hasOwnMemory: this.hasOwnMemory.bind(this),
        getScopes: this.getScopes.bind(this),
        getInstructions: async (options: { requestContext: RequestContext }) => {
          const result = await this.getInstructions(options);
          return result;
        },
        getLLM: this.getLLM.bind(this) as any,
        getMemory: this.getMemory.bind(this),
        convertTools: this.convertTools.bind(this),
        getMemoryMessages: (...args) => this.getMemoryMessages(...args),
        __runInputProcessors: this.__runInputProcessors.bind(this),
        __runProcessInputStep: this.__runProcessInputStep.bind(this),
        getMostRecentUserMessage: this.getMostRecentUserMessage.bind(this),
        getTitleUiMessages: this.getTitleUiMessages.bind(this),
        genTitle: this.genTitle.bind(this),
        resolveTitleGenerationConfig: this.resolveTitleGenerationConfig.bind(this),
        convertInstructionsToString,
        tracingPolicy: this.#options?.tracingPolicy,
        resolvedVersionId: this.toRawConfig()?.resolvedVersionId as string | undefined,
        _agentNetworkAppend: this._agentNetworkAppend,
        listResolvedOutputProcessors: this.listResolvedOutputProcessors.bind(this),
        __runOutputProcessors: this.__runOutputProcessors.bind(this),
        runScorers: this.#runScorers.bind(this),
      });
    }
    return this.#legacyHandler;
  }

  /**
   * Gets the default generate options for the legacy generate method.
   * These options are used as defaults when calling `generateLegacy()` without explicit options.
   *
   * @example
   * ```typescript
   * const options = await agent.getDefaultGenerateOptionsLegacy();
   * console.log(options.maxSteps); // 5
   * ```
   */
  public getDefaultGenerateOptionsLegacy({
    requestContext = new RequestContext(),
  }: { requestContext?: RequestContext } = {}): AgentGenerateOptions | Promise<AgentGenerateOptions> {
    if (typeof this.#defaultGenerateOptionsLegacy !== 'function') {
      return this.#defaultGenerateOptionsLegacy;
    }

    const result = this.#defaultGenerateOptionsLegacy({
      requestContext: requestContext as RequestContext<TRequestContext>,
      mastra: this.#mastra,
    });
    return resolveMaybePromise(result, options => {
      if (!options) {
        const mastraError = new MastraError({
          id: 'AGENT_GET_DEFAULT_GENERATE_OPTIONS_FUNCTION_EMPTY_RETURN',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: this.name,
          },
          text: `[Agent:${this.name}] - Function-based default generate options returned empty value`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }

      return options;
    });
  }

  /**
   * Gets the default stream options for the legacy stream method.
   * These options are used as defaults when calling `streamLegacy()` without explicit options.
   *
   * @example
   * ```typescript
   * const options = await agent.getDefaultStreamOptionsLegacy();
   * console.log(options.temperature); // 0.7
   * ```
   */
  public getDefaultStreamOptionsLegacy({
    requestContext = new RequestContext(),
  }: { requestContext?: RequestContext } = {}): AgentStreamOptions | Promise<AgentStreamOptions> {
    if (typeof this.#defaultStreamOptionsLegacy !== 'function') {
      return this.#defaultStreamOptionsLegacy;
    }

    const result = this.#defaultStreamOptionsLegacy({
      requestContext: requestContext as RequestContext<TRequestContext>,
      mastra: this.#mastra,
    });
    return resolveMaybePromise(result, options => {
      if (!options) {
        const mastraError = new MastraError({
          id: 'AGENT_GET_DEFAULT_STREAM_OPTIONS_FUNCTION_EMPTY_RETURN',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: this.name,
          },
          text: `[Agent:${this.name}] - Function-based default stream options returned empty value`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }

      return options;
    });
  }

  /** @internal Validate context-independent timeout settings without invoking dynamic defaults. */
  public __validateStaticModelTimeoutSettings(modelSettings?: MastraModelSettings): void {
    const defaults = typeof this.#defaultOptions === 'function' ? undefined : this.#defaultOptions.modelSettings;
    validateModelTimeoutSettings(
      (
        deepMerge(defaults ?? {}, modelSettings ?? {}) as {
          timeout?: Parameters<typeof validateModelTimeoutSettings>[0];
        }
      ).timeout,
    );
  }

  /**
   * Gets the default options for this agent, resolving function-based options if necessary.
   * These options are used as defaults when calling `stream()` or `generate()` without explicit options.
   *
   * @example
   * ```typescript
   * const options = await agent.getDefaultStreamOptions();
   * console.log(options.maxSteps); // 5
   * ```
   */
  public getDefaultOptions({ requestContext = new RequestContext() }: { requestContext?: RequestContext } = {}):
    | AgentDefaultOptions<TOutput>
    | Promise<AgentDefaultOptions<TOutput>> {
    if (typeof this.#defaultOptions !== 'function') {
      return this.#defaultOptions;
    }

    const result = resolveDynamicArgument(this.#defaultOptions, {
      requestContext,
      mastra: this.#mastra,
    });

    return resolveMaybePromise(result, options => {
      if (!options) {
        const mastraError = new MastraError({
          id: 'AGENT_GET_DEFAULT_OPTIONS_FUNCTION_EMPTY_RETURN',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: this.name,
          },
          text: `[Agent:${this.name}] - Function-based default options returned empty value`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }

      return omitLogicalMessageIdentity(options as Record<string, any>) as AgentDefaultOptions<TOutput>;
    });
  }

  /**
   * Gets the default NetworkOptions for this agent, resolving function-based options if necessary.
   * These options are used as defaults when calling `network()` without explicit options.
   *
   * @returns NetworkOptions containing maxSteps, completion (CompletionConfig), and other network settings
   *
   * @example
   * ```typescript
   * const options = await agent.getDefaultNetworkOptions();
   * console.log(options.maxSteps); // 20
   * console.log(options.completion?.scorers); // [testsScorer, buildScorer]
   * ```
   */
  public getDefaultNetworkOptions({ requestContext = new RequestContext() }: { requestContext?: RequestContext } = {}):
    | NetworkOptions
    | Promise<NetworkOptions> {
    if (typeof this.#defaultNetworkOptions !== 'function') {
      return this.#defaultNetworkOptions;
    }

    const result = resolveDynamicArgument(this.#defaultNetworkOptions, { requestContext, mastra: this.#mastra });

    return resolveMaybePromise(result, options => {
      if (!options) {
        const mastraError = new MastraError({
          id: 'AGENT_GET_DEFAULT_NETWORK_OPTIONS_FUNCTION_EMPTY_RETURN',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: this.name,
          },
          text: `[Agent:${this.name}] - Function-based default network options returned empty value`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }

      return options;
    });
  }

  /**
   * Gets the tools configured for this agent, resolving function-based tools if necessary.
   * Tools extend the agent's capabilities, allowing it to perform specific actions or access external systems.
   *
   * Note: Browser tools are NOT included here. They are added at execution time via `convertTools()`.
   *
   * @example
   * ```typescript
   * const tools = await agent.listTools();
   * console.log(Object.keys(tools)); // ['calculator', 'weather', ...]
   * ```
   */
  public async listTools({
    requestContext = new RequestContext(),
    resolveWebSearch = true,
  }: { requestContext?: RequestContext; resolveWebSearch?: boolean } = {}): Promise<TTools> {
    const resolveToolList = async (tools: ToolsInput | undefined): Promise<TTools> => {
      if (!tools) {
        const mastraError = new MastraError({
          id: 'AGENT_GET_TOOLS_FUNCTION_EMPTY_RETURN',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: this.name,
          },
          text: `[Agent:${this.name}] - Function-based tools returned empty value`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }

      const ensuredTools = ensureToolProperties(tools) as ToolsInput;
      if (!resolveWebSearch || !Object.values(ensuredTools).some(isWebSearchTool)) {
        return ensuredTools as TTools;
      }

      const model = await this.getModel({ requestContext });
      return Object.fromEntries(
        Object.entries(ensuredTools).map(([key, tool]) => [
          key,
          isWebSearchTool(tool) ? resolveWebSearchProviderTool(model) : tool,
        ]),
      ) as TTools;
    };

    if (typeof this.#tools !== 'function') {
      return resolveToolList(this.#tools as ToolsInput | undefined);
    }

    const result = resolveDynamicArgument(this.#tools, {
      requestContext,
      mastra: this.#mastra,
    });

    return resolveMaybePromise(result, tools => resolveToolList(tools as ToolsInput | undefined));
  }

  /**
   * Gets or creates an LLM instance based on the provided or configured model.
   * The LLM wraps the language model with additional capabilities like error handling.
   *
   * @example
   * ```typescript
   * const llm = await agent.getLLM();
   * // Use with custom model
   * const customLlm = await agent.getLLM({ model: 'openai/gpt-5' });
   * ```
   */
  public getLLM({
    requestContext = new RequestContext(),
    model,
  }: {
    requestContext?: RequestContext;
    model?: DynamicArgument<MastraModelConfig, TRequestContext>;
  } = {}): MastraLLM | Promise<MastraLLM> {
    const modelSelectionPromise = model
      ? this.resolveModelSelection(
          model as DynamicArgument<MastraModelConfig | ModelWithRetries[], TRequestContext>,
          requestContext,
        )
      : this.resolveModelSelection(this.model, requestContext);

    return modelSelectionPromise.then(modelSelection => {
      const firstEnabledModel = Array.isArray(modelSelection)
        ? modelSelection.find(m => m.enabled)?.model
        : modelSelection;

      if (!firstEnabledModel) {
        const mastraError = new MastraError({
          id: 'AGENT_GET_LLM_NO_ENABLED_MODELS',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: { agentName: this.name },
          text: `[Agent:${this.name}] - No enabled models found in model list`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }

      const resolvedModel = this.resolveModelConfig(firstEnabledModel, requestContext);

      return resolveMaybePromise(resolvedModel, modelInfo => {
        let llm: MastraLLM | Promise<MastraLLM>;
        if (isSupportedLanguageModel(modelInfo)) {
          // Filter disabled entries before prepareModels so their model factories and
          // dynamic resolvers are never invoked on the streaming path. A disabled
          // entry's throwing/side-effecting factory must not break the request.
          const enabledSelection = Array.isArray(modelSelection)
            ? (modelSelection.filter(m => m.enabled) as typeof modelSelection)
            : modelSelection;

          llm = this.prepareModels(requestContext, enabledSelection).then(models => {
            return new MastraLLMVNext({
              models,
              mastra: this.#mastra,
              options: { tracingPolicy: this.#options?.tracingPolicy },
            });
          });
        } else {
          llm = new MastraLLMV1({
            model: modelInfo,
            mastra: this.#mastra,
            options: { tracingPolicy: this.#options?.tracingPolicy },
          });
        }

        return resolveMaybePromise(llm, resolvedLLM => {
          // Apply stored primitives if available
          if (this.#primitives) {
            resolvedLLM.__registerPrimitives(this.#primitives);
          }
          if (this.#mastra) {
            resolvedLLM.__registerMastra(this.#mastra);
          }
          return resolvedLLM;
        }) as MastraLLM;
      });
    });
  }

  /**
   * Resolves a model configuration to a LanguageModel instance
   * @param modelConfig The model configuration (magic string, config object, or LanguageModel)
   * @returns A LanguageModel instance
   * @internal
   */
  private async resolveModelConfig(
    modelConfig: DynamicArgument<MastraModelConfig>,
    requestContext: RequestContext,
  ): Promise<MastraLanguageModel | MastraLegacyLanguageModel> {
    try {
      return await resolveModelConfig(modelConfig, requestContext, this.#mastra);
    } catch (error) {
      const mastraError = new MastraError({
        id: 'AGENT_GET_MODEL_MISSING_MODEL_INSTANCE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        details: {
          agentName: this.name,
          originalError: error instanceof Error ? error.message : String(error),
        },
        text: `[Agent:${this.name}] - Failed to resolve model configuration`,
      });
      this.logger.trackException(mastraError);
      throw mastraError;
    }
  }

  /**
   * Type guard to check if an array is already normalized to ModelFallbacks.
   * Used to optimize and avoid double normalization.
   * @internal
   */
  private isModelFallbacks(arr: any[]): arr is ModelFallbacks {
    if (arr.length === 0) return false;
    return arr.every(
      item =>
        typeof item.id === 'string' &&
        typeof item.generatedId === 'boolean' &&
        typeof item.model !== 'undefined' &&
        typeof item.maxRetries === 'number' &&
        typeof item.maxRetriesConfigured === 'boolean' &&
        typeof item.enabled === 'boolean',
    );
  }

  /**
   * Normalizes model arrays into the internal fallback shape.
   * @internal
   */
  private normalizeModelFallbacks(models: ModelWithRetries[] | ModelFallbacks): ModelFallbacks {
    if (this.isModelFallbacks(models)) {
      return models;
    }

    return models.map(m =>
      Agent.toFallbackEntry(m, this.maxRetries ?? 0, this.#maxRetriesConfigured),
    ) as ModelFallbacks;
  }

  /**
   * Builds a single normalized fallback entry from a user-supplied `ModelWithRetries`.
   * Shared by the constructor and `normalizeModelFallbacks` to keep the mapping in one place.
   * @internal
   */
  private static toFallbackEntry(
    mdl: ModelWithRetries,
    defaultMaxRetries: number,
    defaultMaxRetriesConfigured: boolean,
  ): ModelFallbacks[number] {
    return {
      id: mdl.id ?? randomUUID(),
      generatedId: mdl.id === undefined,
      model: mdl.model as DynamicArgument<MastraModelConfig>,
      maxRetries: mdl.maxRetries ?? defaultMaxRetries,
      maxRetriesConfigured: mdl.maxRetries !== undefined || defaultMaxRetriesConfigured,
      enabled: mdl.enabled ?? true,
      modelSettings: mdl.modelSettings,
      providerOptions: mdl.providerOptions,
      headers: mdl.headers,
    };
  }

  /**
   * Ensures a model can participate in prepared multi-model execution.
   * @internal
   */
  private assertSupportsPreparedModels(
    model: MastraLanguageModel | MastraLegacyLanguageModel,
  ): asserts model is MastraLanguageModel {
    if (!isSupportedLanguageModel(model)) {
      const mastraError = new MastraError({
        id: 'AGENT_PREPARE_MODELS_INCOMPATIBLE_WITH_MODEL_ARRAY_V1',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        details: {
          agentName: this.name,
        },
        text: `[Agent:${this.name}] - Only v2/v3 models are allowed when an array of models is provided`,
      });
      this.logger.trackException(mastraError);
      throw mastraError;
    }
  }

  /**
   * Resolves model configuration that may be a dynamic function returning a single model or array of models.
   * Supports DynamicArgument for both MastraModelConfig and ModelWithRetries[].
   * Normalizes fallback arrays while preserving single-model semantics.
   *
   * @internal
   */
  private async resolveModelSelection(
    modelConfig: DynamicArgument<MastraModelConfig | ModelWithRetries[], TRequestContext> | ModelFallbacks,
    requestContext: RequestContext,
  ): Promise<ResolvedModelSelection> {
    // If it's a dynamic function, resolve it
    if (typeof modelConfig === 'function') {
      const resolved = await resolveDynamicArgument(modelConfig, {
        requestContext,
        mastra: this.#mastra,
      });

      // If function returns an array, validate and normalize it to ModelFallbacks
      if (Array.isArray(resolved)) {
        if (resolved.length === 0) {
          const mastraError = new MastraError({
            id: 'AGENT_RESOLVE_MODEL_EMPTY_ARRAY',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.USER,
            details: { agentName: this.name },
            text: `[Agent:${this.name}] - Dynamic function returned empty model array`,
          });
          this.logger.trackException(mastraError);
          throw mastraError;
        }

        return this.normalizeModelFallbacks(resolved);
      }

      return resolved;
    }

    // Already resolved - if it's a static array, check if already normalized
    if (Array.isArray(modelConfig)) {
      // Validate empty array
      if (modelConfig.length === 0) {
        const mastraError = new MastraError({
          id: 'AGENT_RESOLVE_MODEL_EMPTY_ARRAY',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: { agentName: this.name },
          text: `[Agent:${this.name}] - Empty model array provided`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }

      return this.normalizeModelFallbacks(modelConfig);
    }

    return modelConfig;
  }

  private resolveModelFromSelection(
    resolved: ResolvedModelSelection,
    requestContext: RequestContext,
  ): Promise<MastraLanguageModel | MastraLegacyLanguageModel> {
    if (!Array.isArray(resolved)) {
      return this.resolveModelConfig(resolved, requestContext);
    }

    const enabledModel = resolved.find(entry => entry.enabled);
    if (!enabledModel) {
      const mastraError = new MastraError({
        id: 'AGENT_GET_MODEL_MISSING_MODEL_INSTANCE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        details: { agentName: this.name },
        text: `[Agent:${this.name}] - No enabled models found in model list`,
      });
      this.logger.trackException(mastraError);
      throw mastraError;
    }

    return this.resolveModelConfig(enabledModel.model, requestContext);
  }

  /**
   * Gets the model instance, resolving it if it's a function or model configuration.
   * When the agent has multiple models configured, returns the first enabled model.
   *
   * @example
   * ```typescript
   * const model = await agent.getModel();
   * // Get with custom model config
   * const customModel = await agent.getModel({
   *   modelConfig: 'openai/gpt-5'
   * });
   * ```
   */
  public getModel({
    requestContext = new RequestContext(),
    modelConfig = this.model,
  }: {
    requestContext?: RequestContext;
    modelConfig?: DynamicArgument<MastraModelConfig | ModelWithRetries[], TRequestContext> | ModelFallbacks;
  } = {}): MastraLanguageModel | MastraLegacyLanguageModel | Promise<MastraLanguageModel | MastraLegacyLanguageModel> {
    return this.resolveModelSelection(modelConfig, requestContext).then(resolved =>
      this.resolveModelFromSelection(resolved, requestContext),
    );
  }

  /**
   * Gets the list of configured models if the agent has multiple models, otherwise returns null.
   * Used for model fallback and load balancing scenarios.
   *
   * @example
   * ```typescript
   * const models = await agent.getModelList();
   * if (models) {
   *   console.log(models.map(m => m.id));
   * }
   * ```
   */
  public async getModelList(
    requestContext: RequestContext = new RequestContext(),
  ): Promise<Array<AgentModelManagerConfig> | null> {
    let models: Array<AgentModelManagerConfig>;

    if (typeof this.model === 'function') {
      const resolved = await this.resolveModelSelection(this.model, requestContext);
      if (!Array.isArray(resolved)) {
        return null;
      }
      models = await this.prepareModels(requestContext, resolved);
    } else {
      // Backward compatibility: Return null for static single-model agents
      if (!Array.isArray(this.model)) {
        return null;
      }

      // Static array configuration
      models = await this.prepareModels(requestContext);
    }

    return models.map(({ maxRetriesConfigured: _, ...model }) => model);
  }

  /** Resolve a turn's primary model and fallback list from one selection snapshot. @internal */
  public async __resolveExecutionModels({
    requestContext = new RequestContext(),
  }: {
    requestContext?: RequestContext;
  } = {}): Promise<ResolvedExecutionModels> {
    const selection = await this.resolveModelSelection(this.model, requestContext);
    if (!Array.isArray(selection)) {
      return {
        model: await this.resolveModelConfig(selection, requestContext),
        modelList: null,
      };
    }

    // A disabled fallback is outside the execution surface. Resolve neither
    // its model factory nor its dynamic settings: those may be tenant-scoped,
    // side-effecting, slow, or intentionally unavailable. This keeps the
    // durable one-snapshot path aligned with getLLM(). A static timeout on a disabled
    // fallback is still validated (upstream #25188): it needs no resolution and must fail
    // before durable preparation persists a thread.
    for (const entry of selection) {
      if (!entry.enabled && typeof entry.modelSettings !== 'function') {
        validateModelTimeoutSettings(entry.modelSettings?.timeout);
      }
    }
    const enabledSelection = selection.filter(entry => entry.enabled);
    const modelList = await this.prepareModels(requestContext, enabledSelection);
    const model = modelList.find(entry => entry.enabled)?.model;
    if (!model) {
      const mastraError = new MastraError({
        id: 'AGENT_GET_MODEL_MISSING_MODEL_INSTANCE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        details: { agentName: this.name },
        text: `[Agent:${this.name}] - No enabled models found in model list`,
      });
      this.logger.trackException(mastraError);
      throw mastraError;
    }

    return { model, modelList };
  }

  /** @internal */
  public async __getModelAndModelList({
    requestContext = new RequestContext(),
    model: modelOverride,
  }: {
    requestContext?: RequestContext;
    /** Per-call model override (`stream(msgs, { model })`). */
    model?: Parameters<Agent['resolveModelSelection']>[0];
  } = {}): Promise<{
    model: MastraLanguageModel | MastraLegacyLanguageModel;
    modelList: Array<AgentModelManagerConfig> | null;
    fallbackTimeouts: Array<ModelFallbackSettings['timeout'] | undefined>;
  }> {
    let selectionInput: Parameters<Agent['resolveModelSelection']>[0] = this.model;
    if (modelOverride) selectionInput = modelOverride;
    const resolvedSelection = await this.resolveModelSelection(selectionInput, requestContext);
    const model = await this.resolveModelFromSelection(resolvedSelection, requestContext);
    if (!Array.isArray(resolvedSelection)) {
      return { model, modelList: null, fallbackTimeouts: [] };
    }

    const enabledModelIndex = resolvedSelection.findIndex(entry => entry.enabled);
    const preparedModels = await this.prepareModels(requestContext, resolvedSelection, {
      index: enabledModelIndex,
      model,
    });
    const fallbackTimeouts = resolvedSelection.map((modelConfig, index) => {
      if (modelConfig.enabled) {
        return preparedModels[index]?.modelSettings?.timeout;
      }
      return typeof modelConfig.modelSettings === 'function' ? undefined : modelConfig.modelSettings?.timeout;
    });
    const modelList = preparedModels.map(({ maxRetriesConfigured: _, ...preparedModel }) => preparedModel);

    return { model, modelList, fallbackTimeouts };
  }

  /**
   * Updates the agent's instructions.
   * @internal
   */
  __updateInstructions(newInstructions: DynamicArgument<AgentInstructions, any>) {
    this.#instructions = newInstructions as DynamicArgument<AgentInstructions, TRequestContext>;
  }

  /**
   * Updates the agent's model configuration.
   * @internal
   */
  __updateModel({ model }: { model: DynamicArgument<MastraModelConfig, TRequestContext> | ModelFallbacks }) {
    this.model = model as DynamicArgument<MastraModelConfig | ModelWithRetries[], TRequestContext> | ModelFallbacks;
    this.logger.debug(`[Agents:${this.name}] Model updated.`, { model: this.model, name: this.name });
  }

  /**
   * Resets the agent's model to the original model set during construction.
   * Clones arrays to prevent reordering mutations from affecting the original snapshot.
   * @internal
   */
  __resetToOriginalModel() {
    const originalModel = this.#originalModel;
    if (Array.isArray(originalModel)) {
      this.model = [...originalModel];
      return;
    }
    this.model = originalModel;
  }

  /**
   * Returns the editor ownership config for this agent.
   * @internal
   */
  __getEditorConfig() {
    return this.#editorConfig;
  }

  /**
   * Returns a snapshot of the raw field values that may be overridden by stored config.
   * Used by the editor to save/restore code defaults externally.
   * @internal
   */
  __getOverridableFields() {
    return {
      instructions: this.#instructions,
      model: this.model,
      tools: this.#tools,
      workspace: this.#workspace,
    };
  }

  /**
   * Reorders a static model list. Returns false when `model` is not an array (including
   * function-valued models, whose selection is resolved per request and cannot be edited in place).
   */
  reorderModels(modelIds: string[]): boolean {
    if (!Array.isArray(this.model)) {
      this.logger.warn('Model is not an array', { agent: this.name });
      return false;
    }

    if (!(this.model as ModelFallbacks).some(m => modelIds.includes(m.id))) {
      this.logger.warn('No matching model ids to reorder', { agent: this.name });
      return false;
    }

    // TypeScript sees this.model as ModelWithRetries[] | ModelFallbacks after Array.isArray check.
    // At runtime, arrays are always normalized to ModelFallbacks (with required id) in the constructor.
    // The cast tells TypeScript to trust this runtime invariant.
    this.model = (this.model as ModelFallbacks).sort((a, b) => {
      const aIndex = modelIds.indexOf(a.id);
      const bIndex = modelIds.indexOf(b.id);
      const aPos = aIndex === -1 ? Infinity : aIndex;
      const bPos = bIndex === -1 ? Infinity : bIndex;
      return aPos - bPos;
    });
    return true;
  }

  updateModelInModelList({
    id,
    model,
    enabled,
    maxRetries,
  }: {
    id: string;
    model?: DynamicArgument<MastraModelConfig>;
    enabled?: boolean;
    maxRetries?: number;
  }): boolean {
    if (!Array.isArray(this.model)) {
      this.logger.warn('Model is not an array', { agent: this.name });
      return false;
    }

    // TypeScript sees this.model as ModelWithRetries[] | ModelFallbacks after Array.isArray check.
    // At runtime, arrays are always normalized to ModelFallbacks (with required id) in the constructor.
    // The cast tells TypeScript to trust this runtime invariant.
    const modelArray = this.model as ModelFallbacks;
    const modelToUpdate = modelArray.find(m => m.id === id);
    if (!modelToUpdate) {
      this.logger.warn('Model not found', { agent: this.name, modelId: id });
      return false;
    }

    this.model = modelArray.map(mdl => {
      if (mdl.id === id) {
        return {
          ...mdl,
          model: model ?? mdl.model,
          enabled: enabled ?? mdl.enabled,
          maxRetries: maxRetries ?? mdl.maxRetries,
          maxRetriesConfigured: maxRetries !== undefined || mdl.maxRetriesConfigured,
        };
      }
      return mdl;
    });
    return true;
  }

  #primitives?: MastraPrimitives;

  /**
   * Returns the logger registered with the agent.
   * @internal
   */
  __getLogger() {
    return this.logger;
  }

  /**
   * Registers  logger primitives with the agent.
   * @internal
   */
  __registerPrimitives(p: MastraPrimitives) {
    if (p.logger) {
      this.__setLogger(p.logger);
    }

    // Store primitives for later use when creating LLM instances
    this.#primitives = p;
  }

  /**
   * Registers the Mastra instance with the agent.
   * @internal
   */
  __registerMastra(mastra: Mastra) {
    this.#mastra = mastra;
    this.#executionEngine?.registerMastra(mastra);
    this.#plainExecutionEngine?.registerMastra(mastra);

    // Tear down any ephemeral Mastra: we now have a real one. Workers stop in
    // the background so this registration path remains synchronous.
    if (this.#ephemeralMastra) {
      this.#ephemeralMastra.__unregisterHooks();
      void this.#ephemeralMastra.stopWorkers().catch(() => {});
      this.#ephemeralMastra = undefined;
    }

    this.#streamBus?.registerMastra(mastra.pubsub);

    // Propagate logger to workspace if it's a direct instance (not a factory function)
    if (this.#workspace && typeof this.#workspace !== 'function') {
      this.#workspace.__setLogger(this.logger);
    }
    // Mastra will be passed to the LLM when it's created in getLLM()

    // Auto-register tools with the Mastra instance
    if (this.#tools && typeof this.#tools === 'object') {
      Object.entries(this.#tools).forEach(([key, tool]) => {
        try {
          // Only add tools that have an id property (ToolAction type)
          if (tool && typeof tool === 'object' && 'id' in tool) {
            // Use tool's intrinsic ID to avoid collisions across agents
            const toolKey = typeof (tool as any).id === 'string' ? (tool as any).id : key;
            mastra.addTool(tool as any, toolKey);
          }
        } catch (error) {
          // Tool might already be registered, that's okay
          if (error instanceof MastraError && error.id !== 'MASTRA_ADD_TOOL_DUPLICATE_KEY') {
            throw error;
          }
        }
      });
    }

    // Auto-register input processors with the Mastra instance
    if (this.#inputProcessors && Array.isArray(this.#inputProcessors)) {
      this.#inputProcessors.forEach(processor => {
        try {
          mastra.addProcessor(processor);
        } catch (error) {
          // Processor might already be registered, that's okay
          if (error instanceof MastraError && error.id !== 'MASTRA_ADD_PROCESSOR_DUPLICATE_KEY') {
            throw error;
          }
        }
        // Always register the configuration with agent context
        mastra.addProcessorConfiguration(processor, this.id, 'input', this.source);
      });
    }

    // Auto-register output processors with the Mastra instance
    if (this.#outputProcessors && Array.isArray(this.#outputProcessors)) {
      this.#outputProcessors.forEach(processor => {
        try {
          mastra.addProcessor(processor);
        } catch (error) {
          // Processor might already be registered, that's okay
          if (error instanceof MastraError && error.id !== 'MASTRA_ADD_PROCESSOR_DUPLICATE_KEY') {
            throw error;
          }
        }
        // Always register the configuration with agent context
        mastra.addProcessorConfiguration(processor, this.id, 'output', this.source);
      });
    }

    // Propagate Mastra instance to signal providers and the processors they
    // contributed. Those instances were recorded when the agent wired them into
    // its chain, so this reaches exactly the processors that run.
    if (this.#signals) {
      for (const provider of this.#signals) {
        provider.__registerMastra(mastra);
      }
    }
    registerProviderProcessors(this.#signalProviderProcessors, mastra);
  }

  /**
   * Set the concrete tools for the agent
   * @param tools
   * @internal
   */
  __setTools(tools: DynamicArgument<TTools, any>) {
    this.#tools = tools as DynamicArgument<TTools, TRequestContext>;
  }

  /**
   * Create a lightweight clone of this agent that can be independently mutated
   * without affecting the original instance. Used by the editor to apply
   * version overrides without mutating the singleton agent.
   * @internal
   */
  __fork(): Agent<TAgentId, TTools, TOutput, TRequestContext> {
    const fork = new Agent<TAgentId, TTools, TOutput, TRequestContext>({
      ...this.#config,
      rawConfig: this.toRawConfig(),
    } as AgentConfig<TAgentId, TTools, TOutput, TRequestContext>);

    // Preserve runtime state that may have been set after construction
    // (e.g. when Mastra registers agents via __registerMastra / __registerPrimitives).
    // Assign fields directly to avoid re-triggering tool/processor registration
    // side effects that __registerMastra would cause.
    if (this.#mastra && !this.#config.mastra) {
      fork.#mastra = this.#mastra;
      // The fork collected its own processor instances during construction,
      // before the instance above was assigned, so those never got registered.
      // Register here to match the parent — this is the same propagation
      // `__registerMastra` does, not tool/processor registration.
      registerProviderProcessors(fork.#signalProviderProcessors, this.#mastra);
    }
    if (this.#primitives) {
      fork.#primitives = this.#primitives;
    }
    if (this.#pubsub) {
      fork.#pubsub = this.#pubsub;
    }
    if (this.#inheritedPubSub) {
      fork.#inheritedPubSub = this.#inheritedPubSub;
    }

    fork.#executionEnginePolicy = this.#executionEnginePolicy.clone();
    fork.#inheritedPubSub = this.#inheritedPubSub;
    fork.#defaultStreamPubsub = this.#defaultStreamPubsub ??= new EventEmitterPubSub();
    fork.source = this.source;
    fork._agentNetworkAppend = this._agentNetworkAppend;
    // A version fork runs inside this agent's `untilIdle` wrapper, so it must see that wrapper
    // to know a finished background task is already being reported.
    fork.activeStreamUntilIdle = this.activeStreamUntilIdle;

    return fork;
  }

  /**
   * Mark this agent as a stored-version fork so execution does not attempt
   * to resolve a version override for it again.
   * @internal
   */
  __markStoredVersionApplied() {
    this.#storedVersionApplied = true;
  }

  /**
   * Whether this agent is a stored-version fork produced by
   * `Mastra.resolveVersionedAgent()`. Subclasses that implement their own
   * resume paths (e.g. DurableAgent) use this to skip re-pinning a version
   * that the caller already resolved explicitly.
   * @internal
   */
  __isStoredVersionApplied(): boolean {
    return this.#storedVersionApplied;
  }

  /**
   * The stored version of this agent that `selector` picks. `undefined` means this agent runs as
   * it is: there is no Mastra, this instance already carries an applied stored version (it is a
   * fork from `Mastra.resolveVersionedAgent`), the resolver returned this instance, or resolution
   * failed. A failure is logged with `failure` and the call continues on the current definition.
   */
  async #resolveStoredVersion(
    selector: Parameters<Mastra['resolveVersionedAgent']>[1],
    failure: string,
    details: Record<string, unknown>,
  ): Promise<Agent | undefined> {
    if (!this.#mastra || this.#storedVersionApplied) return undefined;
    try {
      const resolved = await this.#mastra.resolveVersionedAgent(this as unknown as Agent, selector);
      return resolved === (this as unknown as Agent) ? undefined : resolved;
    } catch (error) {
      this.logger.warn(failure, { ...details, error });
      return undefined;
    }
  }

  /**
   * The stored version a durable run is pinned to, when this agent is not already on it. A run
   * keeps the exact version it started on: rebuilding its tools, model, and instructions from what
   * `this` resolves to now would hot-switch a status selector to the latest publish mid-run. A pin
   * that no longer resolves (deleted while the run waited) leaves the run on the current definition
   * rather than failing an approver or an unattended recovery.
   */
  async #resolvePinnedVersion(
    pinnedVersionId: string | undefined,
    runId: string,
    purpose: 'resume' | 'recovery' | 'observe',
  ): Promise<Agent | undefined> {
    if (!pinnedVersionId || pinnedVersionId === this.toRawConfig()?.resolvedVersionId) return undefined;
    return this.#resolveStoredVersion(
      { versionId: pinnedVersionId },
      `Failed to resolve pinned agent version for durable ${purpose}, using current definition`,
      { agentId: this.id, runId, pinnedVersionId },
    );
  }

  /**
   * Extract plain text lines from a single message's parts array.
   * Modeled after observational memory's formatObserverMessage — switches on
   * part type, emits role-prefixed text, and drops all metadata.
   */
  private formatMessagePartsForTitle(parts: Array<{ type: string; [key: string]: any }>, role: string): string[] {
    const lines: string[] = [];
    for (const part of parts) {
      if (part.type === 'text') {
        lines.push(`${role}: ${part.text}`);
      } else if (part.type === 'tool-invocation') {
        const inv = part.toolInvocation;
        if (inv.state === 'result') {
          const resultStr = typeof inv.result === 'string' ? inv.result : JSON.stringify(inv.result);
          lines.push(`Tool Result ${inv.toolName}: ${resultStr.slice(0, 200)}`);
        } else {
          lines.push(`Tool Call ${inv.toolName}: ${JSON.stringify(inv.args).slice(0, 200)}`);
        }
      } else if (part.type === 'reasoning') {
        if (part.reasoning) {
          lines.push(`Reasoning: ${part.reasoning}`);
        }
      } else if (part.type === 'source-url') {
        lines.push(`${role}: User added URL: ${part.url.substring(0, 100)}`);
      } else if (part.type === 'file') {
        lines.push(`${role}: User added ${part.mediaType} file: ${part.url.slice(0, 100)}`);
      }
    }
    return lines;
  }

  /**
   * Format an array of UI messages into plain text for title generation.
   * Like observational memory's formatMessagesForObserver — loops over messages,
   * formats each one's parts with role context, and joins the results.
   */
  formatMessagesForTitle(
    messages: Array<{ role: string; content?: string; parts?: Array<{ type: string; [key: string]: any }> }>,
  ): string {
    const lines: string[] = [];
    for (const msg of messages) {
      const role = msg.role.charAt(0).toUpperCase() + msg.role.slice(1);
      // AIV4 UI messages can carry the same text in both `content` and a text part.
      // Skip `content` only when a text part carries the exact same text, so each
      // message's text is emitted once without ever dropping distinct content.
      const hasContent = typeof msg.content === 'string' && msg.content !== '';
      const contentDuplicatedByPart =
        hasContent && msg.parts?.some(part => part.type === 'text' && part.text === msg.content);
      if (hasContent && !contentDuplicatedByPart) {
        lines.push(`${role}: ${msg.content}`);
      }
      if (msg.parts && Array.isArray(msg.parts) && msg.parts.length > 0) {
        lines.push(...this.formatMessagePartsForTitle(msg.parts, role));
      }
    }
    return lines.join('\n');
  }

  async generateTitleFromUserMessage({
    message,
    messages,
    requestContext = new RequestContext(),
    model,
    instructions,
    ...rest
  }: {
    message?: string | MessageInput;
    messages?: Array<{ role: string; content?: string; parts?: Array<{ type: string; [key: string]: any }> }>;
    requestContext?: RequestContext;
    model?: DynamicArgument<MastraModelConfig, TRequestContext>;
    instructions?: DynamicArgument<string>;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    // need to use text, not object output or it will error for models that don't support structured output (eg Deepseek R1)
    const llm = await this.getLLM({ requestContext, model });
    // Title generation can enter the same evented loop as normal execution.
    // Register an effective Mastra and make sure its workers are available.
    const effectiveMastra = this.#mastra ?? (await this.#getOrCreateEphemeralMastra());
    llm.__registerMastra(effectiveMastra);
    await effectiveMastra.startWorkers();

    let userContent: string;

    if (messages && messages.length > 0) {
      // Multi-message path: format all messages with roles
      userContent = this.formatMessagesForTitle(messages);
    } else if (message) {
      // Single message path (backward compat): normalize and format
      const normMessage = new MessageList().add(message, 'user').get.all.aiV5.ui().at(-1);
      if (!normMessage) {
        throw new Error(`Could not generate title from input ${JSON.stringify(message)}`);
      }
      userContent = this.formatMessagesForTitle([normMessage]);
    } else {
      throw new Error('Either message or messages must be provided');
    }

    if (!userContent) {
      return undefined;
    }

    // Resolve instructions using the dedicated method
    const systemInstructions = await this.resolveTitleInstructions(requestContext, instructions);

    let text = '';

    if (isSupportedLanguageModel(llm.getModel())) {
      const messageList = new MessageList()
        .add(
          [
            {
              role: 'system',
              content: systemInstructions,
            },
          ],
          'system',
        )
        .add(
          [
            {
              role: 'user',
              content: userContent,
            },
          ],
          'input',
        );
      const result = (llm as MastraLLMVNext).stream({
        methodType: 'generate',
        requestContext,
        ...observabilityContext,
        messageList,
        agentId: this.id,
        agentName: this.name,
        resultType: 'title_generation',
      });

      text = await result.text;
    } else {
      const result = await (llm as MastraLLMV1).__text({
        requestContext,
        ...observabilityContext,
        resultType: 'title_generation',
        messages: [
          {
            role: 'system',
            content: systemInstructions,
          },
          {
            role: 'user',
            content: userContent,
          },
        ],
      });

      text = result.text;
    }

    // Strip out any r1 think tags if present
    const cleanedText = text.replace(/<think>[\s\S]*?<\/think>/g, '').trim();
    return cleanedText;
  }

  getMostRecentUserMessage(messages: Array<UIMessage | UIMessageWithMetadata>) {
    const userMessages = messages.filter(message => message.role === 'user');
    return userMessages.at(-1);
  }

  /**
   * Restrict UI messages to those that belong to the given thread. Memory can
   * load messages from other threads of the same resource into the message list
   * (resource-scoped recall); those must not influence the generated title.
   */
  filterUiMessagesByThread<T extends { id: string }>(messageList: MessageList, threadId: string, uiMessages: T[]): T[] {
    const threadMessageIds = new Set(
      messageList.get.all
        .db()
        .filter(m => !m.threadId || m.threadId === threadId)
        .map(m => m.id),
    );
    return uiMessages.filter(m => threadMessageIds.has(m.id));
  }

  /**
   * The thread's messages a title is made from. System reminders, such as observational memory's
   * continuation reminder, are `user` messages but not the user's words, so they are left out.
   */
  private titleUiMessages(messageList: MessageList, threadId: string) {
    const reminderIds = new Set(
      messageList.get.all
        .db()
        .filter(isSystemReminderMessage)
        .map(m => m.id),
    );
    return this.filterUiMessagesByThread(messageList, threadId, messageList.get.all.ui()).filter(
      message => !reminderIds.has(message.id),
    );
  }

  /**
   * The thread's messages to generate a title from. Once observational memory observes mid-turn it
   * drops the request from the run's messages, leaving only its continuation reminder, so when no
   * user message remains, title from the thread's stored messages, which still hold it.
   * @internal
   */
  async getTitleUiMessages(memory: MastraMemory, messageList: MessageList, threadId: string, resourceId: string) {
    const uiMessages = this.titleUiMessages(messageList, threadId);
    if (uiMessages.some(message => message.role === 'user')) return uiMessages;
    try {
      return this.titleUiMessages(await this.loadStoredTitleMessages(memory, threadId, resourceId), threadId);
    } catch (error) {
      this.logger.warn('Failed to load stored messages for thread title', { agent: this.name, error });
      return [];
    }
  }

  /**
   * The thread's newest stored messages, for titling a run whose message list no longer holds the
   * user's request. A long turn stores an assistant message and a tool result per tool call after the
   * request, so page back until a user message turns up, but stop after STORED_TITLE_PAGES pages so a
   * huge thread cannot hold up the run.
   */
  private async loadStoredTitleMessages(memory: MastraMemory, threadId: string, resourceId: string) {
    const newestFirst: MastraDBMessage[] = [];
    for (let page = 0; page < STORED_TITLE_PAGES; page++) {
      const result = await memory.recall({
        threadId,
        resourceId,
        page,
        perPage: STORED_TITLE_PAGE_SIZE,
        orderBy: { field: 'createdAt', direction: 'DESC' },
      });
      newestFirst.push(...result.messages);
      if (!result.hasMore || result.messages.some(m => m.role === 'user' && !isSystemReminderMessage(m))) break;
    }
    return new MessageList({ threadId, resourceId }).add(newestFirst.reverse(), 'memory');
  }

  async genTitle(
    userMessage: string | MessageInput | undefined,
    requestContext: RequestContext,
    observabilityContext: ObservabilityContext,
    model?: DynamicArgument<MastraModelConfig, TRequestContext>,
    instructions?: DynamicArgument<string>,
    uiMessages?: Array<{ role: string; content?: string; parts?: Array<{ type: string; [key: string]: any }> }>,
  ) {
    try {
      if (uiMessages && uiMessages.length > 0) {
        return await this.generateTitleFromUserMessage({
          messages: uiMessages,
          requestContext,
          ...observabilityContext,
          model,
          instructions,
        });
      }
      if (userMessage) {
        const normMessage = new MessageList().add(userMessage, 'user').get.all.ui().at(-1);
        if (normMessage) {
          return await this.generateTitleFromUserMessage({
            message: normMessage,
            requestContext,
            ...observabilityContext,
            model,
            instructions,
          });
        }
      }
      // If no user message, return undefined so existing title is preserved
      return undefined;
    } catch (e) {
      this.logger.error('Error generating title', { agent: this.name, error: e });
      // Return undefined on error so existing title is preserved
      return undefined;
    }
  }

  public __setMemory(memory: DynamicArgument<MastraMemory, TRequestContext>) {
    this.#memory = memory;
  }

  public __setKnowledge(knowledge: Knowledge) {
    this.#knowledge = knowledge;
  }

  public __setPubSub(pubsub: PubSub) {
    this.#inheritedPubSub = pubsub;
  }

  public __setWorkspace(workspace: DynamicArgument<AnyWorkspace | undefined, TRequestContext>) {
    this.#workspace = workspace;
    if (this.#mastra && workspace && typeof workspace !== 'function') {
      workspace.__setLogger(this.logger);
      this.#mastra.addWorkspace(workspace, undefined, {
        source: 'agent',
        agentId: this.id,
        agentName: this.name,
        agentSource: this.source,
      });
    }
  }

  /**
   * Retrieves and converts memory tools to CoreTool format.
   * @internal
   */
  private async listMemoryTools({
    runId,
    resourceId,
    threadId,
    requestContext,
    mastraProxy,
    memoryConfig,
    autoResumeSuspendedTools,
    backgroundTaskEnabled,
    resolvedModel,
    getModel,
    agentId = this.id,
    agentName = this.name,
    preservePermissionDeniedTools = false,
    getMemory,
    ...rest
  }: {
    runId?: string;
    resourceId?: string;
    threadId?: string;
    requestContext: RequestContext;
    memory?: MastraMemory;
    mastraProxy?: MastraUnion;
    memoryConfig?: MemoryConfigInternal;
    autoResumeSuspendedTools?: boolean;
    backgroundTaskEnabled?: boolean;
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    getModel: () => Promise<MastraLanguageModel | MastraLegacyLanguageModel>;
    agentId?: string;
    agentName?: string;
    preservePermissionDeniedTools?: boolean;
    getMemory: () => Promise<MastraMemory | undefined>;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    let convertedMemoryTools: Record<string, CoreTool> = {};

    if (this._agentNetworkAppend) {
      this.logger.debug('Skipping memory tools (agent network context)', { agent: this.name, runId });
      return convertedMemoryTools;
    }

    // Get memory tools if available
    const memory = await getMemory();

    // Skip memory tools if there's no usable context — thread-scoped needs threadId, resource-scoped needs resourceId
    if (!threadId && !resourceId) {
      this.logger.debug('Skipping memory tools (no thread or resource context)', { agent: this.name, runId });
      return convertedMemoryTools;
    }

    const memoryTools = memory?.listTools?.(memoryConfig);

    if (memoryTools) {
      for (const [toolName, tool] of Object.entries(memoryTools)) {
        if (!preservePermissionDeniedTools && shouldOmitToolBeforeConversion(requestContext, runId, toolName)) continue;
        const toolObj = tool;
        const options: ToolOptions = {
          name: toolName,
          runId,
          threadId,
          resourceId,
          logger: this.logger,
          mastra: mastraProxy as MastraUnion | undefined,
          memory,
          agentName,
          agentId,
          requestContext,
          ...observabilityContext,
          model: resolvedModel ?? (await getModel()),
          tracingPolicy: this.#options?.tracingPolicy,
          requireApproval: (toolObj as any).requireApproval,
          backgroundConfig: (toolObj as any).background,
          agentBackgroundConfig: this.#backgroundTasks,
        };
        const convertedToCoreTool = makeCoreTool(
          toolObj,
          options,
          undefined,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
        );
        convertedMemoryTools[toolName] = convertedToCoreTool;
      }
    }

    return convertedMemoryTools;
  }

  /**
   * Lists the tools of the attached Knowledge, if any.
   * @internal
   */
  private async listKnowledgeTools({
    runId,
    resourceId,
    threadId,
    requestContext,
    mastraProxy,
    autoResumeSuspendedTools,
    backgroundTaskEnabled,
    resolvedModel,
    getModel,
    agentId = this.id,
    agentName = this.name,
    ...rest
  }: {
    runId?: string;
    resourceId?: string;
    threadId?: string;
    requestContext: RequestContext;
    mastraProxy?: MastraUnion;
    autoResumeSuspendedTools?: boolean;
    backgroundTaskEnabled?: boolean;
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    getModel: () => Promise<MastraLanguageModel | MastraLegacyLanguageModel>;
    agentId?: string;
    agentName?: string;
  } & Partial<ObservabilityContext>) {
    const converted: Record<string, CoreTool> = {};
    if (this._agentNetworkAppend) return converted;
    const knowledge = this.getKnowledge();
    if (!knowledge) return converted;

    const observabilityContext = resolveObservabilityContext(rest);
    for (const [toolName, tool] of Object.entries(knowledge.createTools())) {
      const options: ToolOptions = {
        name: toolName,
        runId,
        threadId,
        resourceId,
        logger: this.logger,
        mastra: mastraProxy as MastraUnion | undefined,
        agentName: this.name,
        agentId: this.id,
        requestContext,
        ...observabilityContext,
        model: await getModel(),
        tracingPolicy: this.#options?.tracingPolicy,
        requireApproval: (tool as any).requireApproval,
        backgroundConfig: (tool as any).background,
        agentBackgroundConfig: this.#backgroundTasks,
      };
      const execute = tool.execute;
      const agentTool = execute
        ? {
            ...tool,
            execute: async (input: Parameters<typeof execute>[0], context: Parameters<typeof execute>[1]) => {
              const persona = await this.resolveKnowledgePersona(knowledge, requestContext);
              const runContext = {
                ...context,
                agent: context?.agent ? { ...context.agent, agentId: this.id, persona } : undefined,
              };
              return execute(input, runContext);
            },
          }
        : tool;
      converted[toolName] = makeCoreTool(
        agentTool,
        options,
        undefined,
        autoResumeSuspendedTools,
        backgroundTaskEnabled,
      );
    }
    return converted;
  }

  private async resolveKnowledgePersona(knowledge: Knowledge, requestContext?: RequestContext) {
    if (!(await knowledge.__needsAgentPersona())) return undefined;
    // Only metadata failures fall back; declaration and store failures still propagate.
    try {
      return (await this.getMetadata({ requestContext }))?.persona;
    } catch {
      return undefined;
    }
  }

  /**
   * Lists workspace tools if a workspace is configured.
   * @internal
   */
  private async listWorkspaceTools({
    runId,
    resourceId,
    threadId,
    requestContext,
    mastraProxy,
    autoResumeSuspendedTools,
    backgroundTaskEnabled,
    getModel,
    agentName = this.name,
    agentId = this.id,
    preservePermissionDeniedTools = false,
    getWorkspace,
    ...rest
  }: {
    runId?: string;
    resourceId?: string;
    threadId?: string;
    requestContext: RequestContext;
    mastraProxy?: MastraUnion;
    autoResumeSuspendedTools?: boolean;
    backgroundTaskEnabled?: boolean;
    getModel: () => Promise<MastraLanguageModel | MastraLegacyLanguageModel>;
    agentName?: string;
    agentId?: string;
    preservePermissionDeniedTools?: boolean;
    getWorkspace: () => Promise<AnyWorkspace | undefined>;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    let convertedWorkspaceTools: Record<string, CoreTool> = {};

    if (this._agentNetworkAppend) {
      this.logger.debug('Skipping workspace tools (agent network context)', { agent: this.name, runId });
      return convertedWorkspaceTools;
    }

    // Get workspace tools if available
    const workspace = await getWorkspace();

    if (!workspace) {
      return convertedWorkspaceTools;
    }

    // Read-before-write records persist per thread in the `threadState`
    // storage domain (alongside task lists and goal objectives), so they
    // survive suspend/resume, later turns, and process restarts. Without
    // thread identity or storage, tracking falls back to per-run.
    const threadStateStore = threadId ? await this.#mastra?.getStorage()?.getStore('threadState') : undefined;
    const workspaceTools = await createWorkspaceTools(workspace, {
      requestContext: requestContext ? Object.fromEntries(requestContext.entries()) : {},
      workspace,
      readTracker:
        threadStateStore && threadId && resourceId
          ? new ThreadStateFileReadTracker({ resourceId, threadId, store: threadStateStore, logger: this.logger })
          : undefined,
    });

    if (Object.keys(workspaceTools).length > 0) {
      this.logger.debug('Adding workspace tools', { agent: this.name, tools: Object.keys(workspaceTools), runId });

      for (const [toolName, tool] of Object.entries(workspaceTools)) {
        if (!preservePermissionDeniedTools && shouldOmitToolBeforeConversion(requestContext, runId, toolName)) continue;
        const toolObj = tool;
        const options: ToolOptions = {
          name: toolName,
          runId,
          threadId,
          resourceId,
          logger: this.logger,
          mastra: mastraProxy as MastraUnion | undefined,
          agentName,
          agentId,
          requestContext,
          ...observabilityContext,
          model: await getModel(),
          tracingPolicy: this.#options?.tracingPolicy,
          requireApproval: (toolObj as any).requireApproval,
          backgroundConfig: (toolObj as any).background,
          agentBackgroundConfig: this.#backgroundTasks,
          workspace,
        };
        const convertedToCoreTool = makeCoreTool(
          toolObj,
          options,
          undefined,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
        );
        convertedWorkspaceTools[toolName] = convertedToCoreTool;
      }
    }

    return convertedWorkspaceTools;
  }

  /**
   * Returns tools provided by the agent's channels (e.g. discord_send_message).
   * @internal
   */
  private async listChannelTools({
    runId,
    resourceId,
    threadId,
    requestContext,
    memory,
    mastraProxy,
    autoResumeSuspendedTools,
    backgroundTaskEnabled,
    agentId = this.id,
    agentName = this.name,
    ...rest
  }: {
    runId?: string;
    resourceId?: string;
    threadId?: string;
    requestContext: RequestContext;
    memory?: MastraMemory;
    mastraProxy?: MastraUnion;
    autoResumeSuspendedTools?: boolean;
    backgroundTaskEnabled?: boolean;
    agentId?: string;
    agentName?: string;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    const convertedChannelTools: Record<string, CoreTool> = {};

    if (!this.#agentChannels) {
      return convertedChannelTools;
    }

    const channelTools = this.#agentChannels.getTools();

    if (Object.keys(channelTools).length > 0) {
      for (const [toolName, tool] of Object.entries(channelTools)) {
        const options: ToolOptions = {
          name: toolName,
          runId,
          threadId,
          resourceId,
          logger: this.logger,
          mastra: mastraProxy as MastraUnion | undefined,
          memory,
          agentName,
          agentId,
          requestContext,
          ...observabilityContext,
          tracingPolicy: this.#options?.tracingPolicy,
        };
        convertedChannelTools[toolName] = makeCoreTool(
          tool as ToolToConvert,
          options,
          undefined,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
        );
      }
    }

    return convertedChannelTools;
  }

  /**
   * Returns skill tools (skill, skill_search, skill_read) when the workspace
   * has skills configured. These are added at the Agent level (like workspace
   * tools) rather than inside a processor, so they persist across turns and
   * survive serialization across tool-approval pauses.
   * @internal
   */
  private async listSkillTools({
    runId,
    resourceId,
    threadId,
    requestContext,
    mastraProxy,
    autoResumeSuspendedTools,
    backgroundTaskEnabled,
    suppressEagerSkillTools,
    resolvedModel,
    getModel,
    agentId = this.id,
    agentName = this.name,
    preservePermissionDeniedTools = false,
    getWorkspace,
    ...rest
  }: {
    runId?: string;
    resourceId?: string;
    threadId?: string;
    requestContext: RequestContext;
    mastraProxy?: MastraUnion;
    autoResumeSuspendedTools?: boolean;
    backgroundTaskEnabled?: boolean;
    suppressEagerSkillTools: boolean;
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    getModel: () => Promise<MastraLanguageModel | MastraLegacyLanguageModel>;
    agentId?: string;
    agentName?: string;
    preservePermissionDeniedTools?: boolean;
    getWorkspace: () => Promise<AnyWorkspace | undefined>;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    let convertedSkillTools: Record<string, CoreTool> = {};

    if (this._agentNetworkAppend) {
      return convertedSkillTools;
    }

    const workspace = await getWorkspace();

    // Resolve skills from agent-level config and/or workspace (pass workspace to avoid double resolution)
    const skills = await this.resolveSkills(requestContext, workspace ?? null, observabilityContext.tracingContext);
    if (!skills) {
      return convertedSkillTools;
    }

    const skillTools = createSkillTools(skills);

    if (Object.keys(skillTools).length > 0) {
      this.logger.debug('Adding skill tools', { agent: this.name, tools: Object.keys(skillTools), runId });

      for (const [toolName, tool] of Object.entries(skillTools)) {
        if (suppressEagerSkillTools && (toolName === 'skill' || toolName === 'skill_search')) {
          continue;
        }
        if (!preservePermissionDeniedTools && shouldOmitToolBeforeConversion(requestContext, runId, toolName)) continue;
        const toolObj = tool;
        const options: ToolOptions = {
          name: toolName,
          runId,
          threadId,
          resourceId,
          logger: this.logger,
          mastra: mastraProxy as MastraUnion | undefined,
          agentName,
          agentId,
          requestContext,
          ...observabilityContext,
          model: resolvedModel ?? (await getModel()),
          tracingPolicy: this.#options?.tracingPolicy,
          requireApproval: false, // Skill tools never require approval
          backgroundConfig: (toolObj as any).background,
          agentBackgroundConfig: this.#backgroundTasks,
          workspace,
        };
        const convertedToCoreTool = makeCoreTool(
          toolObj,
          options,
          undefined,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
        );
        // Exempt from a global `requireToolApproval` too, not just tool-level approval.
        markApprovalExempt(convertedToCoreTool);
        convertedSkillTools[toolName] = convertedToCoreTool;
      }
    }

    return convertedSkillTools;
  }

  /**
   * Lists browser tools if a browser is configured.
   * @internal
   */
  private async listBrowserTools({
    runId,
    resourceId,
    threadId,
    requestContext,
    autoResumeSuspendedTools,
    backgroundTaskEnabled,
    resolvedModel,
    getModel,
    agentId = this.id,
    agentName = this.name,
    preservePermissionDeniedTools = false,
    getWorkspace,
    ...rest
  }: {
    runId?: string;
    resourceId?: string;
    threadId?: string;
    requestContext: RequestContext;
    autoResumeSuspendedTools?: boolean;
    backgroundTaskEnabled?: boolean;
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    getModel: () => Promise<MastraLanguageModel | MastraLegacyLanguageModel>;
    agentId?: string;
    agentName?: string;
    preservePermissionDeniedTools?: boolean;
    getWorkspace: () => Promise<AnyWorkspace | undefined>;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    let convertedBrowserTools: Record<string, CoreTool> = {};

    if (this._agentNetworkAppend) {
      return convertedBrowserTools;
    }

    // `#browser` is shared by every request on this agent and follows the workspace resolved
    // last, so take a derived browser from this assembly's own workspace.
    const browser = this.#hasExplicitBrowser ? this.#browser : (await getWorkspace())?.browser;
    if (!browser) {
      return convertedBrowserTools;
    }

    // Get browser tools from the provider
    const browserTools = browser.getTools();

    if (Object.keys(browserTools).length > 0) {
      this.logger.debug(`[Agent:${this.name}] - Adding browser tools: ${Object.keys(browserTools).join(', ')}`, {
        runId,
      });

      for (const [toolName, tool] of Object.entries(browserTools)) {
        if (!preservePermissionDeniedTools && shouldOmitToolBeforeConversion(requestContext, runId, toolName)) continue;
        const toolObj = tool;
        const options: ToolOptions = {
          name: toolName,
          runId,
          threadId,
          resourceId,
          logger: this.logger,
          mastra: undefined,
          agentName,
          agentId,
          requestContext,
          ...observabilityContext,
          model: resolvedModel ?? (await getModel()),
          tracingPolicy: this.#options?.tracingPolicy,
          requireApproval: (toolObj as any).requireApproval,
          backgroundConfig: (toolObj as any).background,
          agentBackgroundConfig: this.#backgroundTasks,
        };
        const convertedToCoreTool = makeCoreTool(
          toolObj,
          options,
          undefined,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
        );
        convertedBrowserTools[toolName] = convertedToCoreTool;
      }
    }

    return convertedBrowserTools;
  }

  /**
   * Returns tools that input processors loaded into their own state.
   * These tools need to be available before a resumed approval call enters toolCallStep.
   * Otherwise the resumed workflow bypasses processInputStep and loses dynamic executors.
   * @internal
   */
  private async listInputProcessorLoadedTools({
    processors,
    messages,
    tools,
    runId,
    resourceId,
    threadId,
    requestContext,
    mastraProxy,
    outputWriter,
    autoResumeSuspendedTools,
    backgroundTaskEnabled,
    resolvedModel,
    getModel,
    agentId = this.id,
    agentName = this.name,
    preservePermissionDeniedTools = false,
    getWorkspace,
    getMemory,
    memoryConfig,
    runMessages,
    ...rest
  }: {
    processors: InputProcessorOrWorkflow[];
    /** Fork (PF-4374): the persisted conversation behind the suspended call being resumed. */
    messages?: MastraDBMessage[];
    memoryConfig?: MemoryConfigInternal;
    /** In-flight messages of the run, not yet in memory (durable recovery). */
    runMessages?: MastraDBMessage[];
    /**
     * Tools already resolved for this request. A processor that made a
     * request-scoped tool searchable needs them to rebuild its executor here,
     * since the resumed run never re-enters processInputStep.
     */
    tools?: Record<string, unknown>;
    runId?: string;
    resourceId?: string;
    threadId?: string;
    requestContext: RequestContext;
    memory?: MastraMemory;
    mastraProxy?: MastraUnion;
    outputWriter?: OutputWriter;
    autoResumeSuspendedTools?: boolean;
    backgroundTaskEnabled?: boolean;
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    getModel: () => Promise<MastraLanguageModel | MastraLegacyLanguageModel>;
    agentId?: string;
    agentName?: string;
    preservePermissionDeniedTools?: boolean;
    getWorkspace: () => Promise<AnyWorkspace | undefined>;
    getMemory: () => Promise<MastraMemory | undefined>;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    const convertedProcessorTools: Record<string, CoreTool> = {};

    // Resumed runs never re-enter processInputStep, so processors that derive loaded
    // state from the conversation (e.g. ToolSearchProcessor storage: 'context') read
    // the persisted thread here. Loaded lazily and at most once.
    let messagesPromise: Promise<MastraDBMessage[]> | undefined;
    const getMessages = (): Promise<MastraDBMessage[]> => {
      // Fork (PF-4374): a caller that already holds the resumed call's persisted
      // conversation is authoritative; do not re-read the thread.
      if (messages !== undefined) return Promise.resolve(messages);
      if (!threadId) return Promise.resolve(runMessages ?? []);
      messagesPromise ??= this.getMemoryMessages({
        threadId,
        resourceId,
        vectorMessageSearch: '',
        memoryConfig,
        requestContext,
        returnEmptyIfThreadMissing: true,
        runId,
        getMemory,
      }).then(result => {
        if (!runMessages?.length) return result.messages;
        const seen = new Set(result.messages.map(m => m.id));
        return [...result.messages, ...runMessages.filter(m => !seen.has(m.id))];
      });
      return messagesPromise;
    };

    const collectLoadedTools = async (processor: InputProcessorOrWorkflow | unknown) => {
      if (isProcessorWorkflow(processor)) {
        for (const childProcessor of listProcessorWorkflowChildren(processor)) {
          await collectLoadedTools(childProcessor);
        }
      }

      const toolProvider = processor as ProcessorLoadedToolsProvider;

      if (typeof toolProvider.getLoadedToolsForRequestContext !== 'function') {
        return;
      }

      const loadedTools = await toolProvider.getLoadedToolsForRequestContext({
        requestContext,
        ...(messages !== undefined ? { messages } : {}),
        ...(tools !== undefined ? { tools } : {}),
        getMessages,
        runMessages,
      });
      if (!loadedTools || Object.keys(loadedTools).length === 0) {
        return;
      }

      const workspace = await getWorkspace();
      const memory = await getMemory();
      const model = await getModel();

      for (const [toolName, tool] of Object.entries(loadedTools)) {
        if (!preservePermissionDeniedTools && shouldOmitToolBeforeConversion(requestContext, runId, toolName)) continue;
        if (isMastraTool(tool) || isProviderTool(tool)) {
          convertedProcessorTools[toolName] = makeCoreTool(
            tool as unknown as ToolToConvert,
            {
              name: toolName,
              runId,
              threadId,
              resourceId,
              logger: this.logger,
              mastra: mastraProxy as MastraUnion | undefined,
              memory,
              agentName,
              agentId,
              requestContext,
              ...observabilityContext,
              model,
              outputWriter,
              tracingPolicy: this.#options?.tracingPolicy,
              requireApproval: (tool as any).requireApproval,
              backgroundConfig: (tool as any).background,
              agentBackgroundConfig: this.#backgroundTasks,
              workspace,
            },
            undefined,
            autoResumeSuspendedTools,
            backgroundTaskEnabled,
          );
        } else {
          convertedProcessorTools[toolName] = tool as CoreTool;
        }
      }
    };

    for (const processor of processors) {
      await collectLoadedTools(processor);
    }

    return convertedProcessorTools;
  }

  /**
   * Executes input processors on the message list before LLM processing.
   * @internal
   */
  private async __runInputProcessors({
    requestContext,
    messageList,
    inputProcessorOverrides,
    processorStates,
    resolvedMemory,
    ...observabilityContext
  }: {
    requestContext: RequestContext;
    messageList: MessageList;
    inputProcessorOverrides?: InputProcessorOrWorkflow[];
    processorStates?: Map<string, ProcessorState>;
    resolvedMemory?: ResolvedAgentMemory;
  } & ObservabilityContext): Promise<{
    messageList: MessageList;
    tripwire?: {
      reason: string;
      retry?: boolean;
      metadata?: unknown;
      processorId?: string;
    };
  }> {
    let tripwire: { reason: string; retry?: boolean; metadata?: unknown; processorId?: string } | undefined;

    if (
      inputProcessorOverrides?.length ||
      this.#inputProcessors ||
      this.#hasEffectiveMemory(requestContext) ||
      resolvedMemory?.value ||
      this.#skills ||
      this.#workspace ||
      this.#mastra?.getWorkspace() ||
      this.#browser ||
      this.#agentChannels
    ) {
      const runner = await this.getProcessorRunner({
        requestContext,
        inputProcessorOverrides,
        processorStates,
        resolvedMemory,
      });
      try {
        messageList = await runner.runInputProcessors(messageList, observabilityContext, requestContext, 0);
      } catch (error) {
        if (error instanceof TripWire) {
          tripwire = {
            reason: error.message,
            retry: error.options?.retry,
            metadata: error.options?.metadata,
            processorId: error.processorId,
          };
          this.logger.warn('Input processor tripwire triggered', {
            agent: this.name,
            reason: error.message,
            processorId: error.processorId,
            retry: error.options?.retry,
          });
        } else {
          throw new MastraError(
            {
              id: 'AGENT_INPUT_PROCESSOR_ERROR',
              domain: ErrorDomain.AGENT,
              category: ErrorCategory.USER,
              text: `[Agent:${this.name}] - Input processor error`,
            },
            error,
          );
        }
      }
    }

    return {
      messageList,
      tripwire,
    };
  }

  /**
   * Runs processInputStep phase on input processors.
   * Used by legacy path to execute per-step input processing (e.g., Observational Memory)
   * that would otherwise only run in the v5 agentic loop.
   * @internal
   */
  private async __runProcessInputStep(
    args: Partial<ObservabilityContext> & {
      requestContext: RequestContext;
      messageList: MessageList;
      stepNumber?: number;
      inputProcessorOverrides?: InputProcessorOrWorkflow[];
      processorStates?: Map<string, ProcessorState>;
      tools?: Record<string, CoreTool>;
      runId?: string;
      threadId?: string;
      resourceId?: string;
      outputWriter?: OutputWriter;
      autoResumeSuspendedTools?: boolean;
      backgroundTaskEnabled?: boolean;
      providerOptions?: ProviderOptions;
      hooks?: ToolHooks;
      resolvedMemory?: ResolvedAgentMemory;
    },
  ): Promise<{
    messageList: MessageList;
    tools?: Record<string, CoreTool>;
    tripwire?: {
      reason: string;
      retry?: boolean;
      metadata?: unknown;
      processorId?: string;
    };
  }> {
    const {
      requestContext,
      messageList,
      stepNumber = 0,
      inputProcessorOverrides,
      processorStates,
      tools,
      runId,
      threadId,
      resourceId,
      outputWriter,
      autoResumeSuspendedTools,
      backgroundTaskEnabled,
      providerOptions,
      hooks,
      resolvedMemory,
      ...rest
    } = args;
    const observabilityContext = resolveObservabilityContext(rest);

    let tripwire: { reason: string; retry?: boolean; metadata?: unknown; processorId?: string } | undefined;
    let nextTools = tools;

    if (
      inputProcessorOverrides?.length ||
      this.#inputProcessors ||
      this.#hasEffectiveMemory(requestContext) ||
      resolvedMemory?.value ||
      this.#skills
    ) {
      const runner = await this.getProcessorRunner({
        requestContext,
        inputProcessorOverrides,
        processorStates,
        resolvedMemory,
      });
      try {
        const llm = await this.getLLM({ requestContext });
        const model = llm.getModel();
        const processInputProviderOptions =
          llm instanceof MastraLLMVNext
            ? mergeProviderOptions(providerOptions, llm.getProviderOptions())
            : providerOptions;
        const memory = resolvedMemory ? resolvedMemory.value : await this.getMemory({ requestContext });
        const result = await runner.runProcessInputStep({
          messageList,
          runId,
          stepNumber,
          steps: [],
          ...observabilityContext,
          requestContext,
          memory,
          resourceId,
          threadId,
          // Cast needed: legacy v1 models return LanguageModelV1 which doesn't satisfy MastraLanguageModel.
          // OM's processInputStep doesn't use the model parameter, so this is safe.
          model: model as MastraLanguageModel,
          tools: tools ? unwrapToolsFromHooks(tools) : tools,
          providerOptions: processInputProviderOptions,
          retryCount: 0,
        });
        if (result.tools) {
          const workspace = await this.getWorkspace({ requestContext });
          const mastraProxy = this.#mastra
            ? createMastraProxy({ mastra: this.#mastra, logger: this.logger })
            : undefined;
          const convertedTools: Record<string, CoreTool> = {};

          for (const [name, tool] of Object.entries(result.tools)) {
            if (shouldOmitToolBeforeConversion(requestContext, runId, name)) continue;
            if (isMastraTool(tool) || isProviderTool(tool)) {
              convertedTools[name] = makeCoreTool(
                tool as unknown as ToolToConvert,
                {
                  name,
                  runId,
                  threadId,
                  resourceId,
                  logger: this.logger,
                  mastra: mastraProxy as MastraUnion | undefined,
                  memory,
                  agentName: this.name,
                  agentId: this.id,
                  requestContext,
                  ...observabilityContext,
                  model: model as MastraLanguageModel | MastraLegacyLanguageModel,
                  outputWriter,
                  tracingPolicy: this.#options?.tracingPolicy,
                  requireApproval: (tool as any).requireApproval,
                  backgroundConfig: (tool as any).background,
                  agentBackgroundConfig: this.#backgroundTasks,
                  workspace,
                },
                undefined,
                autoResumeSuspendedTools,
                backgroundTaskEnabled,
              );
            } else {
              convertedTools[name] = tool as CoreTool;
            }
          }

          nextTools = convertedTools;
        }
      } catch (error) {
        if (error instanceof TripWire) {
          tripwire = {
            reason: error.message,
            retry: error.options?.retry,
            metadata: error.options?.metadata,
            processorId: error.processorId,
          };
          this.logger.warn('Input step processor tripwire triggered', {
            agent: this.name,
            reason: error.message,
            processorId: error.processorId,
            retry: error.options?.retry,
          });
        } else {
          throw new MastraError(
            {
              id: 'AGENT_INPUT_STEP_PROCESSOR_ERROR',
              domain: ErrorDomain.AGENT,
              category: ErrorCategory.USER,
              text: `[Agent:${this.name}] - Input step processor error`,
            },
            error,
          );
        }
      }
    }

    // §14.7 INC-1b: an input processor may have re-introduced a reserved channel
    // tool name into `nextTools` after the assembled surface was already fenced in
    // convertTools. Re-enforce the reservation (no-op unless this is a channel-bound
    // turn that stamped a reserved set).
    const channelToolFence = readChannelToolFence(requestContext);
    if (channelToolFence) {
      enforceChannelToolFence(nextTools as Record<string, unknown>, channelToolFence, this.logger);
    }
    const toolSurfaceFence = readToolSurfaceFence(requestContext, runId);
    if (toolSurfaceFence) {
      nextTools = enforceToolSurfaceFence(
        nextTools as Record<string, unknown>,
        toolSurfaceFence,
        this.logger,
      ) as typeof nextTools;
    }
    if (nextTools) {
      nextTools = wrapToolsWithHooks(nextTools, this.resolveToolHooks(hooks), {
        agentId: this.id,
        agentName: this.name,
      });
    }

    return {
      messageList,
      tools: nextTools,
      tripwire,
    };
  }

  /**
   * Executes output processors on the message list after LLM processing.
   * @internal
   */
  private async __runOutputProcessors({
    requestContext,
    messageList,
    outputProcessorOverrides,
    resolvedMemory,
    ...observabilityContext
  }: {
    requestContext: RequestContext;
    messageList: MessageList;
    outputProcessorOverrides?: OutputProcessorOrWorkflow[];
    resolvedMemory?: ResolvedAgentMemory;
  } & ObservabilityContext): Promise<{
    messageList: MessageList;
    tripwire?: {
      reason: string;
      retry?: boolean;
      metadata?: unknown;
      processorId?: string;
    };
  }> {
    let tripwire: { reason: string; retry?: boolean; metadata?: unknown; processorId?: string } | undefined;

    if (
      outputProcessorOverrides?.length ||
      this.#outputProcessors ||
      this.#hasEffectiveMemory(requestContext) ||
      resolvedMemory?.value
    ) {
      const runner = await this.getProcessorRunner({
        requestContext,
        outputProcessorOverrides,
        resolvedMemory,
      });

      try {
        messageList = await runner.runOutputProcessors(messageList, observabilityContext, requestContext);
      } catch (e) {
        if (e instanceof TripWire) {
          tripwire = {
            reason: e.message,
            retry: e.options?.retry,
            metadata: e.options?.metadata,
            processorId: e.processorId,
          };
          this.logger.warn('Output processor tripwire triggered', {
            agent: this.name,
            reason: e.message,
            processorId: e.processorId,
            retry: e.options?.retry,
          });
        } else {
          throw e;
        }
      }
    }

    return {
      messageList,
      tripwire,
    };
  }

  /**
   * Fetches remembered messages from memory for the current thread.
   * @internal
   */
  private async getMemoryMessages({
    resourceId,
    threadId,
    vectorMessageSearch,
    memoryConfig,
    requestContext,
    resolvedMemory,
    returnEmptyIfThreadMissing,
    runId,
    getMemory,
  }: {
    resourceId?: string;
    threadId: string;
    vectorMessageSearch: string;
    memoryConfig?: MemoryConfigInternal;
    requestContext: RequestContext;
    resolvedMemory?: ResolvedAgentMemory;
    returnEmptyIfThreadMissing?: boolean;
    runId?: string;
    /** The memory a tool assembly already resolved, when called from one. */
    getMemory?: () => Promise<MastraMemory | undefined>;
  }): Promise<{ messages: MastraDBMessage[] }> {
    // Execution callers pass their already-resolved instance; standalone
    // memory-message reads preserve their existing dynamic resolution behavior.
    const memory = resolvedMemory
      ? resolvedMemory.value
      : await (getMemory ? getMemory() : this.getMemory({ requestContext }));
    if (!memory) {
      return { messages: [] };
    }

    const threadConfig = memory.getMergedThreadConfig(memoryConfig || {});
    const history = normalizeMessageHistoryConfig(threadConfig.lastMessages, threadConfig.messageHistory);
    if (!history.enabled && !threadConfig.semanticRecall) {
      return { messages: [] };
    }

    if (returnEmptyIfThreadMissing && !(await memory.getThreadById({ threadId }))) {
      this.logger.debug('Skipping processor-loaded tool history (thread does not exist yet)', {
        agent: this.name,
        runId,
        threadId,
      });
      return { messages: [] };
    }

    return memory.recall({
      threadId,
      resourceId,
      // Let recall apply the normalized count/token history configuration. In particular,
      // token-only history must page backwards instead of mapping to `perPage: false`.
      // The agent only consumes `messages` from recall; skip the COUNT(*) work.
      includeTotal: false,
      threadConfig: memoryConfig,
      // The new user messages aren't in the list yet cause we add memory messages first to try to make sure ordering is correct (memory comes before new user messages)
      vectorSearchString: threadConfig.semanticRecall && vectorMessageSearch ? vectorMessageSearch : undefined,
    });
  }

  /**
   * Retrieves and converts assigned tools to CoreTool format.
   * @internal
   */
  private async listAssignedTools({
    runId,
    resourceId,
    threadId,
    requestContext,
    mastraProxy,
    outputWriter,
    autoResumeSuspendedTools,
    backgroundTaskEnabled,
    resolvedModel,
    getModel,
    agentId = this.id,
    agentName = this.name,
    preservePermissionDeniedTools = false,
    getMemory,
    resolvedAgentTools,
    ...rest
  }: {
    runId?: string;
    resourceId?: string;
    threadId?: string;
    requestContext: RequestContext;
    memory?: MastraMemory;
    mastraProxy?: MastraUnion;
    outputWriter?: OutputWriter;
    autoResumeSuspendedTools?: boolean;
    backgroundTaskEnabled?: boolean;
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    getModel: () => Promise<MastraLanguageModel | MastraLegacyLanguageModel>;
    agentId?: string;
    agentName?: string;
    preservePermissionDeniedTools?: boolean;
    getMemory: () => Promise<MastraMemory | undefined>;
    resolvedAgentTools?: ToolsInput;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    let toolsForRequest: Record<string, CoreTool> = {};

    // Mastra tools passed into the Agent
    const assignedTools = resolvedAgentTools ?? (await this.listTools({ requestContext, resolveWebSearch: false }));

    // After the callback: memory is resolved once per assembly, so it must see what a `tools`
    // callback wrote to route it, as every later source does.
    const memory = await getMemory();

    const assignedToolEntries = Object.entries(assignedTools || {});
    const model = resolvedModel ?? (assignedToolEntries.length > 0 ? await getModel() : undefined);

    const assignedCoreToolEntries = await Promise.all(
      assignedToolEntries.map(async ([k, tool]) => {
        if (!tool) {
          return;
        }
        if (!preservePermissionDeniedTools && shouldOmitToolBeforeConversion(requestContext, runId, k)) return;

        const toolToConvert = isWebSearchTool(tool) ? resolveWebSearchProviderTool(model) : tool;

        const options: ToolOptions = {
          name: k,
          runId,
          threadId,
          resourceId,
          logger: this.logger,
          mastra: mastraProxy as MastraUnion | undefined,
          memory,
          agentName,
          agentId,
          requestContext,
          ...observabilityContext,
          model,
          outputWriter,
          tracingPolicy: this.#options?.tracingPolicy,
          requireApproval: (tool as any).requireApproval,
          backgroundConfig: (tool as any).background,
          agentBackgroundConfig: this.#backgroundTasks,
        };
        return [k, makeCoreTool(toolToConvert, options, undefined, autoResumeSuspendedTools, backgroundTaskEnabled)];
      }),
    );

    const assignedToolEntriesConverted = Object.fromEntries(
      assignedCoreToolEntries.filter((entry): entry is [string, CoreTool] => Boolean(entry)),
    );

    toolsForRequest = {
      ...assignedToolEntriesConverted,
    };

    return toolsForRequest;
  }

  /**
   * Retrieves and converts toolset tools to CoreTool format.
   * @internal
   */
  private async listToolsets({
    runId,
    threadId,
    resourceId,
    toolsets,
    requestContext,
    mastraProxy,
    outputWriter,
    autoResumeSuspendedTools,
    backgroundTaskEnabled,
    resolvedModel,
    getModel,
    agentId = this.id,
    agentName = this.name,
    preservePermissionDeniedTools = false,
    getMemory,
    ...rest
  }: {
    runId?: string;
    threadId?: string;
    resourceId?: string;
    toolsets: ToolsetsInput;
    requestContext: RequestContext;
    memory?: MastraMemory;
    mastraProxy?: MastraUnion;
    outputWriter?: OutputWriter;
    autoResumeSuspendedTools?: boolean;
    backgroundTaskEnabled?: boolean;
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    getModel: () => Promise<MastraLanguageModel | MastraLegacyLanguageModel>;
    agentId?: string;
    agentName?: string;
    /** Rebuild an already-fenced replacement surface before the final permission gate. */
    preservePermissionDeniedTools?: boolean;
    getMemory: () => Promise<MastraMemory | undefined>;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    let toolsForRequest: Record<string, CoreTool> = {};

    const memory = await getMemory();
    const toolsetEntries = Object.entries(toolsets || {});

    if (toolsetEntries.length > 0) {
      this.logger.debug('Adding tools from toolsets', {
        agent: this.name,
        toolsets: toolsetEntries.map(([toolsetName]) => toolsetName),
        runId,
      });
      // Toolsets are flattened by tool name, so a later toolset replaces an earlier
      // toolset's tool with the same name. Keep that behavior, but say so.
      const toolsetByToolName = new Map<string, string>();
      for (const [toolsetName, toolset] of toolsetEntries) {
        for (const [toolName, tool] of Object.entries(toolset)) {
          if (!preservePermissionDeniedTools && shouldOmitToolBeforeConversion(requestContext, runId, toolName)) {
            continue;
          }
          const earlierToolsetName = toolsetByToolName.get(toolName);
          if (earlierToolsetName !== undefined) {
            this.logger.warn(
              `Tool "${toolName}" from toolset "${toolsetName}" replaces the tool with the same name from toolset "${earlierToolsetName}", so the "${earlierToolsetName}" tool is not used. Give the tools distinct names to keep both.`,
              { agent: this.name, tool: toolName, toolsets: [earlierToolsetName, toolsetName], runId },
            );
          }
          toolsetByToolName.set(toolName, toolsetName);
          const model = resolvedModel ?? (await getModel());
          // Same `webSearchTool` sentinel resolution as the assigned-tools and
          // client-tools lanes: the placeholder must become the provider-executed
          // search tool before conversion, never reach makeCoreTool raw.
          const toolObj = isWebSearchTool(tool) ? createWebSearchProviderTool(normalizeWebSearchProvider(model)) : tool;
          const options: ToolOptions = {
            name: toolName,
            runId,
            threadId,
            resourceId,
            logger: this.logger,
            mastra: mastraProxy as MastraUnion | undefined,
            memory,
            agentName,
            agentId,
            requestContext,
            ...observabilityContext,
            model,
            outputWriter,
            tracingPolicy: this.#options?.tracingPolicy,
            requireApproval: (toolObj as any).requireApproval,
            backgroundConfig: (toolObj as any).background,
            agentBackgroundConfig: this.#backgroundTasks,
          };
          const convertedToCoreTool = makeCoreTool(
            toolObj,
            options,
            'toolset',
            autoResumeSuspendedTools,
            backgroundTaskEnabled,
          );
          toolsForRequest[toolName] = convertedToCoreTool;
        }
      }
    }

    return toolsForRequest;
  }

  /**
   * Retrieves and converts client-side tools to CoreTool format.
   * @internal
   */
  private async listClientTools({
    runId,
    threadId,
    resourceId,
    requestContext,
    mastraProxy,
    clientTools,
    autoResumeSuspendedTools,
    backgroundTaskEnabled,
    resolvedModel,
    getModel,
    agentId = this.id,
    agentName = this.name,
    preservePermissionDeniedTools = false,
    getMemory,
    ...rest
  }: {
    runId?: string;
    threadId?: string;
    resourceId?: string;
    requestContext: RequestContext;
    memory?: MastraMemory;
    mastraProxy?: MastraUnion;
    clientTools?: ToolsInput;
    autoResumeSuspendedTools?: boolean;
    backgroundTaskEnabled?: boolean;
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    getModel: () => Promise<MastraLanguageModel | MastraLegacyLanguageModel>;
    agentId?: string;
    agentName?: string;
    preservePermissionDeniedTools?: boolean;
    getMemory: () => Promise<MastraMemory | undefined>;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    let toolsForRequest: Record<string, CoreTool> = {};
    const memory = await getMemory();
    // Convert client tools
    const clientToolsForInput = Object.entries(clientTools || {});
    if (clientToolsForInput.length > 0) {
      this.logger.debug('Adding client tools', { agent: this.name, tools: Object.keys(clientTools || {}), runId });
      for (const [toolName, tool] of clientToolsForInput) {
        if (!preservePermissionDeniedTools && shouldOmitToolBeforeConversion(requestContext, runId, toolName)) continue;
        const model = resolvedModel ?? (await getModel());
        let toolToConvert: ToolToConvert;
        if (isWebSearchTool(tool)) {
          toolToConvert = resolveWebSearchProviderTool(model);
        } else if (isProviderTool(tool)) {
          toolToConvert = tool;
        } else {
          const { execute, ...toolRest } = tool;
          toolToConvert =
            'renderOnly' in tool && tool.renderOnly
              ? { ...toolRest, execute: async () => ({ acknowledged: true }) }
              : toolRest;
        }
        const options: ToolOptions = {
          name: toolName,
          runId,
          threadId,
          resourceId,
          logger: this.logger,
          mastra: mastraProxy as MastraUnion | undefined,
          memory,
          agentName,
          agentId,
          requestContext,
          ...observabilityContext,
          model,
          tracingPolicy: this.#options?.tracingPolicy,
          requireApproval: (tool as any).requireApproval,
          backgroundConfig: (tool as any).background,
          agentBackgroundConfig: this.#backgroundTasks,
        };
        const convertedToCoreTool = makeCoreTool(
          toolToConvert,
          options,
          'client-tool',
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
        );
        toolsForRequest[toolName] = convertedToCoreTool;
      }
    }

    return toolsForRequest;
  }

  /**
   * Strips tool parts from messages.
   *
   * When a supervisor delegates to a sub-agent, the parent's conversation
   * history may include tool_call parts for its own delegation tools
   * (agent-* and workflow-*) and other tools. The sub-agent doesn't have these tools,
   * so sending references to them causes model providers to reject or
   * mishandle the request.
   *
   * Provider-executed tool results are stripped too. When a provider runs a tool
   * itself (OpenAI hosted tool search, Anthropic server tools) AI SDK v5 places the
   * tool_result part in the *same assistant message* as its tool_call, so removing only
   * the call leaves an orphaned result that providers reject — "No tool call found for
   * tool search output with call_id ...". Client-executed results live in `role: 'tool'`
   * messages instead and are already dropped below.
   *
   * This function removes those parts while preserving all other
   * conversation context (user messages, assistant text, etc.).
   *
   * Reasoning parts are removed from assistant messages too. The parent's
   * reasoning is replayable only as part of the parent's own unmodified
   * responses: once tool calls and tool messages are removed,
   * `@ai-sdk/anthropic` merges the now-adjacent assistant steps into one
   * message, and Anthropic rejects any signed thinking (`signature` /
   * `redactedData`) in it as a modified thinking block (#29276). The forwarded
   * context never ends in a tool-use continuation, so no provider requires
   * thinking blocks in it.
   * @internal
   */
  private stripParentToolParts(messages: ModelMessage[]): ModelMessage[] {
    return messages
      .map((message): ModelMessage | null => {
        if ((message as { id?: string }).id === 'om-continuation') {
          return null;
        }

        if (message.role === 'tool') {
          return null;
        }

        if (message.role === 'assistant' && Array.isArray(message.content)) {
          const filtered = message.content.filter(
            part => part.type !== 'tool-call' && part.type !== 'tool-result' && part.type !== 'reasoning',
          );
          if (filtered.length === 0) return null;
          return { ...message, content: filtered };
        }

        return message;
      })
      .filter((message): message is ModelMessage => message !== null);
  }

  private getSubAgentToolSchemas(variant: SubAgentToolSchemaVariant = 'default'): SubAgentToolSchemas {
    let schemas = this.#subAgentToolSchemas[variant];
    if (!schemas) {
      const inputSchema = createSubAgentInputSchema({ withResultRefs: variant === 'withResultRefs' });
      const outputSchema = createSubAgentOutputSchema();

      schemas = {
        inputSchema: toStandardSchema(inputSchema) as StandardSchemaWithJSON<SubAgentToolInput>,
        outputSchema: toStandardSchema(outputSchema),
      };
      this.#subAgentToolSchemas[variant] = schemas;
    }

    return schemas;
  }

  /**
   * Retrieves and converts agent tools to CoreTool format.
   * @internal
   */
  private async listAgentTools({
    runId,
    threadId,
    resourceId,
    requestContext,
    methodType,
    autoResumeSuspendedTools,
    delegation,
    pubsub,
    backgroundTaskEnabled,
    resolvedModel,
    getModel,
    agentId = this.id,
    agentName: toolAgentName = this.name,
    preservePermissionDeniedTools = false,
    getMemory,
    ...rest
  }: {
    runId?: string;
    threadId?: string;
    resourceId?: string;
    requestContext: RequestContext;
    memory?: MastraMemory;
    methodType: AgentMethodType;
    autoResumeSuspendedTools?: boolean;
    delegation?: DelegationConfig;
    pubsub?: PubSub;
    backgroundTaskEnabled?: boolean;
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    getModel: () => Promise<MastraLanguageModel | MastraLegacyLanguageModel>;
    agentId?: string;
    agentName?: string;
    preservePermissionDeniedTools?: boolean;
    getMemory: () => Promise<MastraMemory | undefined>;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    const convertedAgentTools: Record<string, CoreTool> = {};
    const agents = await this.listAgents({ requestContext });

    // Result registry for `delegation.enableResultReferences`. The delegation
    // tools are built once per run (prepare-tools-step, before the agentic loop
    // registers its run scope), so the registry lives in this closure and is
    // shared by every `agent-*` tool of the run. It is not persisted and does
    // not survive a suspend/resume rebuild.
    const memory = await getMemory();
    const refRegistry: DelegationRefRegistry | undefined = delegation?.enableResultReferences
      ? createDelegationRefRegistry()
      : undefined;

    if (Object.keys(agents).length > 0) {
      for (const [agentName, agent] of Object.entries(agents)) {
        const generatedToolName = `agent-${agentName}`;
        if (
          !preservePermissionDeniedTools &&
          shouldOmitToolBeforeConversion(requestContext, runId, generatedToolName)
        ) {
          continue;
        }
        const { inputSchema: agentInputSchema, outputSchema: agentOutputSchema } = this.getSubAgentToolSchemas(
          refRegistry ? 'withResultRefs' : 'default',
        );

        const toModelOutput = delegation?.includeSubAgentToolResultsInModelContext ? undefined : subAgentToModelOutput;

        // A parent RequestContext can be shared by parallel tool calls. Every
        // delegated invocation needs its own copy because the child execution
        // temporarily clears and replaces the reserved memory coordinates.
        // Mutating the parent here lets sibling sub-agents observe one another's
        // thread/resource identity and makes restoration order-dependent.
        const parentRequestContext = requestContext;

        const toolObj = createTool({
          id: generatedToolName,
          description: agent.getDescription() || `Agent: ${agentName}`,
          inputSchema: agentInputSchema,
          outputSchema: agentOutputSchema,
          mastra: this.#mastra,
          ...(toModelOutput ? { toModelOutput } : {}),
          // manually wrap agent tools with tracing, so that we can pass the
          // current tool span onto the agent to maintain continuity of the trace
          execute: async (inputData: SubAgentToolInput, context) => {
            const requestContext = new RequestContext(parentRequestContext.entries());
            const invocationActor = getInvocationActor(context);
            const startTime = Date.now();
            const toolCallId = context?.agent?.toolCallId || globalThis.crypto.randomUUID();

            // Get messages from context - available at tool execution time
            const contextMessages = (context?.agent?.messages || []) as ModelMessage[];

            // Strip tool call/result parts from the context.
            const sanitizedMessages = this.stripParentToolParts(contextMessages);

            // Replaced with the sub-agent transcript once it runs; until then it holds the parent context.
            let fullSubAgentMessages = sanitizedMessages as unknown as MastraDBMessage[];

            // Derive iteration from the number of assistant messages (rough approximation)
            // Each iteration typically produces an assistant message. Counted on the parent
            // context with tool parts removed but reasoning kept, so dropping reasoning from
            // the forwarded context doesn't change what delegation hooks see.
            const derivedIteration = Math.max(1, countParentAssistantSteps(contextMessages));

            // The sub-agent run gets its own RequestContext map derived from the
            // parent's entries, excluding run-scoped identity keys. This isolates
            // set/delete operations across the delegation boundary and matches the
            // durable engine's snapshot/rehydrate behavior.
            const subAgentRequestContext: RequestContext = new RequestContext<unknown>(
              [...requestContext.entries()].filter(
                ([key]) =>
                  key !== 'MastraMemory' &&
                  key !== MASTRA_THREAD_ID_KEY &&
                  key !== MASTRA_RESOURCE_ID_KEY &&
                  // Inherited memory is scoped to the run that received it: a
                  // memory-less sub-agent does not pass this agent's memory further
                  // down to its own sub-agents.
                  key !== MASTRA_INHERITED_MEMORY_KEY,
              ),
            );
            // Sub-agents inherit the parent's non-identity scopes (org:, custom) and pick
            // their own resource/thread, as with the reserved ID keys above.
            const parentScopes = subAgentRequestContext.get(MASTRA_SCOPES_KEY);
            if (Array.isArray(parentScopes)) {
              const inheritedScopes = withoutIdentityAgentScopes(parentScopes);
              if (inheritedScopes.length > 0) {
                setRunAgentScopes(subAgentRequestContext, inheritedScopes);
              } else subAgentRequestContext.delete(MASTRA_SCOPES_KEY);
            }

            // Expand `contextFromRefs` into the prompt before any hook runs so
            // onDelegationStart and messageFilter see the prompt the sub-agent
            // will actually receive.
            let resolvedPrompt = inputData.prompt;
            if (refRegistry && inputData.contextFromRefs?.length) {
              const expanded = resolveDelegationRefs(refRegistry, inputData.contextFromRefs, inputData.prompt);
              resolvedPrompt = expanded.prompt;
              if (expanded.missing.length > 0) {
                this.logger.warn('Delegation referenced unknown result IDs; continuing without them', {
                  agent: this.name,
                  targetAgent: agentName,
                  missingRefs: expanded.missing,
                });
              }
            }

            // Build delegation start context
            const delegationStartContext: DelegationStartContext = {
              primitiveId: agent.id,
              primitiveType: 'agent',
              prompt: resolvedPrompt,
              params: {
                threadId: inputData.threadId || undefined,
                resourceId: inputData.resourceId || undefined,
                instructions: inputData.instructions || undefined,
                maxSteps: inputData.maxSteps || undefined,
              },
              iteration: derivedIteration,
              runId: runId || globalThis.crypto.randomUUID(),
              threadId,
              resourceId,
              parentAgentId: this.id,
              parentAgentName: this.name,
              toolCallId,
              messages: sanitizedMessages,
              requestContext: subAgentRequestContext,
            };

            const suspendedToolRunId = (inputData as any).suspendedToolRunId as string | undefined;
            const delegatedResumeToolCallId = (inputData as any).suspendedToolCallId;
            const suspendedToolCallId =
              typeof delegatedResumeToolCallId === 'string' && delegatedResumeToolCallId.length > 0
                ? delegatedResumeToolCallId
                : undefined;
            const subAgentRunId =
              suspendedToolRunId ||
              context?.mastra?.generateId({
                idType: 'run',
                source: 'agent',
                entityId: agent.id,
                threadId: inputData.threadId ?? threadId,
                resourceId: inputData.resourceId ?? resourceId,
              }) ||
              randomUUID();

            // Generate sub-agent thread and resource IDs early (before any rejection)
            // and bind the thread to the invocation's stable run id. Approval
            // resumes reuse suspendedToolRunId, so they must also reuse the exact
            // child thread that still owns that run's reservation.
            const slugify = await import(`@sindresorhus/slugify`);
            const subAgentThreadId = inputData.threadId ? `${inputData.threadId}-${subAgentRunId}` : subAgentRunId;

            const subAgentResourceId = inputData.resourceId
              ? `${inputData.resourceId}-${agentName}`
              : context?.mastra?.generateId({
                  idType: 'generic',
                  source: 'agent',
                  entityId: agentName,
                }) || `${slugify.default(this.id)}-${agentName}`;

            // Record a throwing delegation hook on the parent run context so
            // callers can detect "delegation ran but the hook failed" without
            // scraping logs. The execute closure clones requestContext so child
            // memory-coordinate mutations stay isolated; hook errors must still
            // land on the caller's object. Runs for every hookErrorStrategy.
            const recordHookError = (hook: DelegationHookError['hook'], hookError: unknown, logMessage: string) => {
              const error = hookError instanceof Error ? hookError : new Error(String(hookError));
              this.logger.error(logMessage, { agent: this.name, error });
              const existing =
                (parentRequestContext.get('__mastra_delegationHookErrors') as DelegationHookError[] | undefined) ?? [];
              parentRequestContext.set('__mastra_delegationHookErrors', [
                ...existing,
                {
                  hook,
                  primitiveId: agent.id,
                  toolCallId,
                  runId: runId || '',
                  name: error.name,
                  message: error.message,
                },
              ]);
              return error;
            };
            const hookErrorStrategy = delegation?.hookErrorStrategy ?? 'warn';
            // A hook that just threw is not in a state to handle its own
            // failure, so the failure path never re-invokes it.
            let completeHookInvoked = false;
            let result: any;

            // Call onDelegationStart before resolving the sub-agent's runtime
            // config so mutations of the delegated run's context in the hook
            // are visible to version, model, and default-options resolution
            // below. Rejection handling happens after resolution because the
            // rejection path needs the resolved model version and memory config.
            let startResult: DelegationStartResult | void | undefined;
            if (delegation?.onDelegationStart) {
              try {
                startResult = await delegation.onDelegationStart(delegationStartContext);
              } catch (hookError) {
                const error = recordHookError('onDelegationStart', hookError, 'onDelegationStart hook error');
                // Fail closed when configured: the delegation never started, so
                // this throws directly rather than routing through
                // onDelegationComplete. Otherwise continue with original values.
                if (hookErrorStrategy === 'throw') {
                  throw new MastraError(
                    {
                      id: 'AGENT_DELEGATION_HOOK_FAILED',
                      domain: ErrorDomain.AGENT,
                      category: ErrorCategory.USER,
                      details: {
                        agentName: this.name,
                        subAgentName: agent.name ?? agent.id,
                        hook: 'onDelegationStart',
                        runId: runId || '',
                      },
                    },
                    error,
                  );
                }
              }
            }

            // Resolve versioned sub-agent after the hook so context mutations made
            // by the hook participate in version and runtime configuration lookup.
            let resolvedAgent = agent;
            const versionOverrides = subAgentRequestContext.get(MASTRA_VERSIONS_KEY) as VersionOverrides | undefined;
            const agentVersionSelector =
              versionOverrides?.agents?.[agent.id] ??
              (versionOverrides?.defaultStatus ? { status: versionOverrides.defaultStatus } : undefined);
            if (agentVersionSelector && this.#mastra && agent instanceof Agent) {
              try {
                resolvedAgent = await this.#mastra.resolveVersionedAgent(agent, agentVersionSelector);
              } catch (versionError) {
                this.logger.warn('Failed to resolve versioned sub-agent, using code-defined default', {
                  agent: this.name,
                  targetAgent: agentName,
                  targetAgentId: agent.id,
                  versionSelector: agentVersionSelector,
                  error: versionError,
                });
              }
            }

            const resolvedModelVersion = (await resolvedAgent.getModel({ requestContext: subAgentRequestContext }))
              .specificationVersion;
            const resolvedDefaultOptions =
              'getDefaultOptions' in resolvedAgent
                ? await (resolvedAgent as Agent).getDefaultOptions({ requestContext: subAgentRequestContext })
                : {};
            const resolvedHasOwnMemoryConfig = resolvedDefaultOptions?.memory !== undefined;
            // The supervisor's own memory becomes the sub-agent's memory for this run
            // only, handed over through `#createResolvedMemoryHandoff` below. A memory
            // this agent itself inherited is not its own, so it goes no further down.
            const inheritParentMemory =
              resolvedAgent instanceof Agent && !resolvedAgent.hasOwnMemory() && this.hasOwnMemory();

            // Propagate parent memory to the resolved agent if it doesn't have its own.
            // This must happen before rejection handling so the rejection path can
            // save messages via resolvedAgent.getMemory().
            if (
              (methodType === 'generate' ||
                methodType === 'generateLegacy' ||
                methodType === 'stream' ||
                methodType === 'streamLegacy') &&
              supportedLanguageModelSpecifications.includes(resolvedModelVersion)
            ) {
              if (!resolvedAgent.hasOwnMemory() && this.#memory) {
                if (resolvedAgent instanceof Agent) {
                  // Pass the memory through the delegated run's context so it applies to
                  // this invocation only. Setting it on the sub-agent would permanently
                  // graft the first supervisor's memory onto an instance that is commonly
                  // a shared singleton reached by other supervisors and by direct
                  // invocations. See issue #21625.
                  subAgentRequestContext.setRaw(MASTRA_INHERITED_MEMORY_KEY, {
                    agentId: resolvedAgent.id,
                    memory: this.#memory,
                  });
                } else {
                  // Custom SubAgent implementations only expose __setMemory, so the
                  // in-place graft is the sole option available for them.
                  this.logger.warn('Injecting supervisor memory into a custom sub-agent instance', {
                    agent: this.name,
                    targetAgent: agentName,
                    targetAgentId: resolvedAgent.id,
                    reason:
                      'Custom SubAgent implementations do not support per-invocation memory inheritance, so the memory is set on the shared instance and persists for its lifetime. Configure memory on the sub-agent to avoid this.',
                  });
                  resolvedAgent.__setMemory(this.#memory as DynamicArgument<MastraMemory, TRequestContext>);
                }
              }
            }

            let effectivePrompt = resolvedPrompt;
            let effectiveInstructions = inputData.instructions;
            let effectiveMaxSteps = inputData.maxSteps;
            const subAgentMaxStepsCap = resolvedDefaultOptions?.maxSteps;
            if (
              typeof effectiveMaxSteps === 'number' &&
              typeof subAgentMaxStepsCap === 'number' &&
              effectiveMaxSteps > subAgentMaxStepsCap
            ) {
              this.logger.warn('Delegation maxSteps exceeds sub-agent default, capping', {
                agent: this.name,
                targetAgent: agentName,
                requestedMaxSteps: effectiveMaxSteps,
                cappedMaxSteps: subAgentMaxStepsCap,
              });
              effectiveMaxSteps = subAgentMaxStepsCap;
            }

            if (startResult?.proceed === false) {
              const rejectionMessage = startResult.rejectionReason || 'Delegation rejected by onDelegationStart hook';
              this.logger.debug('Delegation rejected', {
                agent: this.name,
                targetAgent: agentName,
                reason: rejectionMessage,
              });

              if (
                (methodType === 'stream' || methodType === 'streamLegacy') &&
                supportedLanguageModelSpecifications.includes(resolvedModelVersion)
              ) {
                await context.writer?.write({
                  type: 'text-delta',
                  payload: {
                    id: randomUUID(),
                    text: `[Delegation Rejected] ${rejectionMessage}`,
                  },
                  runId,
                  from: ChunkFrom.AGENT,
                });
              }

              const rejectionMemory = inheritParentMemory
                ? memory
                : await resolvedAgent.getMemory({ requestContext: subAgentRequestContext });
              if (rejectionMemory) {
                // Upstream (#26092): the rejection transcript is a memory write on the child thread.
                await checkThreadFGA({
                  mastra: this.#mastra,
                  user: subAgentRequestContext.get('user'),
                  threadId: subAgentThreadId,
                  resourceId: subAgentResourceId,
                  agentId: resolvedAgent.id,
                  requestContext: subAgentRequestContext,
                  permission: MastraFGAPermissions.MEMORY_WRITE,
                  actor: invocationActor,
                });
                try {
                  // A resumed delegation reuses the original child thread and
                  // execution. Never prepare a replacement fence for it: after
                  // erasure that would mint a fresh OM record and recreate the
                  // erased thread. Only a first invocation may prepare one.
                  const isResumedDelegation = suspendedToolRunId !== undefined;
                  const rejectionSourceWriteGuard = isResumedDelegation
                    ? undefined
                    : await rejectionMemory.prepareObservationalMemorySourceWriteGuard(
                        subAgentThreadId,
                        subAgentResourceId,
                      );
                  const userMessage: MastraDBMessage = {
                    id: this.#mastra?.generateId() || randomUUID(),
                    role: 'user',
                    type: 'text',
                    createdAt: new Date(),
                    threadId: subAgentThreadId,
                    resourceId: subAgentResourceId,
                    content: { format: 2, parts: [{ type: 'text', text: effectivePrompt }] },
                  };
                  const assistantMessage: MastraDBMessage = {
                    id: this.#mastra?.generateId() || randomUUID(),
                    role: 'assistant',
                    type: 'text',
                    createdAt: new Date(Date.now() + 1),
                    threadId: subAgentThreadId,
                    resourceId: subAgentResourceId,
                    content: {
                      format: 2,
                      parts: [{ type: 'text', text: `[Delegation Rejected] ${rejectionMessage}` }],
                    },
                  };

                  if (!isResumedDelegation) {
                    await rejectionMemory.createThread({
                      resourceId: subAgentResourceId,
                      threadId: subAgentThreadId,
                      observationalMemorySourceWriteGuard: rejectionSourceWriteGuard,
                      ...(startResult.threadMetadata ? { metadata: startResult.threadMetadata } : {}),
                    });
                  }
                  await persistGeneratedMessages(
                    rejectionMemory,
                    {
                      messages: [userMessage, assistantMessage],
                      ...(rejectionSourceWriteGuard
                        ? { observationalMemorySourceWriteGuard: rejectionSourceWriteGuard }
                        : {}),
                    },
                    [assistantMessage.id],
                  );
                } catch (memoryError) {
                  this.logger.error('Failed to save rejection to sub-agent memory', {
                    agent: this.name,
                    error: memoryError,
                  });
                }
              }

              return {
                text: `[Delegation Rejected] ${rejectionMessage}`,
                subAgentThreadId,
                subAgentResourceId,
              };
            }

            if (startResult?.modifiedPrompt !== undefined) {
              effectivePrompt = startResult.modifiedPrompt;
            }
            if (startResult?.modifiedInstructions !== undefined) {
              effectiveInstructions = startResult.modifiedInstructions;
            }
            if (startResult?.modifiedMaxSteps !== undefined) {
              effectiveMaxSteps = startResult.modifiedMaxSteps;
            }

            this.logger.debug('Delegation accepted', {
              agent: this.name,
              targetAgent: agentName,
              modifiedPrompt: effectivePrompt !== resolvedPrompt,
              modifiedInstructions: effectiveInstructions !== inputData.instructions,
              modifiedMaxSteps: effectiveMaxSteps !== inputData.maxSteps,
            });

            // Append LLM-provided instructions to the sub-agent's own instructions
            if (effectiveInstructions) {
              const agentOwnInstructions = await resolvedAgent.getInstructions({
                requestContext: subAgentRequestContext,
              });
              if (agentOwnInstructions) {
                const ownStr = convertInstructionsToString(agentOwnInstructions);
                if (ownStr) {
                  effectiveInstructions = `${ownStr}\n\n${effectiveInstructions}`;
                }
              }
            }

            let subAgentMemoryHandoff: ResolvedAgentMemoryHandoff | undefined;
            try {
              this.logger.debug('Executing agent as tool', {
                agent: this.name,
                targetAgent: agentName,
                args: inputData,
                runId,
                threadId,
                resourceId,
              });

              const { resumeData, suspend } = context?.agent ?? {};

              // A delegation only resumes when the suspended-tool lookup actually found a run to
              // resume. `resumeData` alone is model-authored and is present whenever the model
              // decides to fill the always-exposed schema field, so branching on it would send an
              // undefined runId into resumeGenerate/resumeStream and throw
              // AGENT_RESUME_NO_SNAPSHOT_FOUND before the sub-agent ever runs. See issue #21608.
              const shouldResumeSubAgent = !!resumeData && !!suspendedToolRunId;
              const subAgentThreadMetadata = shouldResumeSubAgent
                ? undefined
                : (startResult as DelegationStartResult | undefined)?.threadMetadata;
              // The projection after the child run writes the delegated transcript
              // into the child's memory at (subAgentThreadId, subAgentResourceId).
              // Capture its source-write fence for exactly those coordinates before
              // the run, so an erasure during the run revokes it. Resolve the memory
              // once and hand the same instance to the child execution. A resumed
              // delegation continues an earlier execution and never mints a new
              // fence. Only the generate/stream paths below (built-in or custom
              // sub-agents) project into memory; the v1 legacy paths do not.
              const projectsDelegationToMemory = supportedLanguageModelSpecifications.includes(resolvedModelVersion);
              const projectionMemory = projectsDelegationToMemory
                ? inheritParentMemory
                  ? memory
                  : await resolvedAgent.getMemory({ requestContext: subAgentRequestContext })
                : undefined;
              const projectionSourceWriteGuard =
                shouldResumeSubAgent || !projectionMemory
                  ? undefined
                  : await projectionMemory.prepareObservationalMemorySourceWriteGuard(
                      subAgentThreadId,
                      subAgentResourceId,
                    );
              // Apply messageFilter callback (runs after onDelegationStart so effectivePrompt
              // reflects any hook modifications). Falls back to full context on error.
              let filteredContextMessages = sanitizedMessages;
              if (delegation?.messageFilter) {
                try {
                  filteredContextMessages = await delegation.messageFilter({
                    messages: sanitizedMessages,
                    primitiveId: agent.id,
                    primitiveType: 'agent',
                    prompt: effectivePrompt,
                    iteration: derivedIteration,
                    runId: runId || globalThis.crypto.randomUUID(),
                    threadId,
                    resourceId,
                    parentAgentId: this.id,
                    parentAgentName: this.name,
                    toolCallId,
                  });
                } catch (filterError) {
                  recordHookError('messageFilter', filterError, 'messageFilter error');
                  // Fail closed when configured (handled by the surrounding
                  // catch, which fails the delegation). Otherwise fall back to
                  // the unfiltered context.
                  if (hookErrorStrategy === 'throw') {
                    throw filterError;
                  }
                }
              }

              // Supervisor memory (thread/resource identity) is injected into the sub-agent
              // run only when the parent has thread context and the sub-agent has no memory
              // config of its own. The prompt message format and the memory option passed to
              // generate/stream below must stay in lockstep on this condition.
              const injectSupervisorMemory = Boolean(resourceId && threadId && !resolvedHasOwnMemoryConfig);
              // When the child runs on the projection coordinates it must reuse the
              // fence captured above instead of preparing a replacement.
              const subAgentMemoryOption = injectSupervisorMemory
                ? {
                    ...(projectionSourceWriteGuard
                      ? { observationalMemorySourceWriteGuard: projectionSourceWriteGuard }
                      : {}),
                    memory: {
                      resource: subAgentResourceId,
                      // Fork: resumes keep the child thread binding; upstream (#25200) thread
                      // metadata from onDelegationStart applies to first invocations only.
                      thread: subAgentThreadMetadata
                        ? { id: subAgentThreadId, metadata: subAgentThreadMetadata }
                        : subAgentThreadId,
                      options: {
                        lastMessages: false as const,
                        // Title generation is a top-level thread concern. Ephemeral subagent
                        // delegation threads are never surfaced, so suppress it here to avoid
                        // an extra title-generation LLM call per delegation (issue #18738).
                        generateTitle: false,
                      },
                    },
                  }
                : {};

              const subAgentPromptCreatedAt = new Date();
              const projectDelegatedResponseMessages = (
                responseMessages: readonly MastraDBMessage[],
                fallbackText?: string,
              ): MastraDBMessage[] => {
                if (responseMessages.length > 0) {
                  return responseMessages.map(message => {
                    if (message.threadId === subAgentThreadId && message.resourceId === subAgentResourceId) {
                      return message;
                    }

                    // A child can persist to its own default memory coordinates.
                    // The delegation transcript is a separate UI projection: clone
                    // the child's message before changing identity/coordinates so
                    // neither this write nor a mutating adapter can move the
                    // authoritative child-memory record.
                    return {
                      ...structuredClone(message),
                      id:
                        this.#mastra?.generateId({
                          idType: 'message',
                          source: 'agent',
                          entityId: agent.id,
                          threadId: subAgentThreadId,
                          resourceId: subAgentResourceId,
                          role: message.role,
                        }) || randomUUID(),
                      threadId: subAgentThreadId,
                      resourceId: subAgentResourceId,
                    };
                  });
                }

                if (!fallbackText) return [];
                return [
                  {
                    id:
                      this.#mastra?.generateId({
                        idType: 'message',
                        source: 'agent',
                        entityId: agent.id,
                        threadId: subAgentThreadId,
                        resourceId: subAgentResourceId,
                        role: 'assistant',
                      }) || randomUUID(),
                    role: 'assistant',
                    type: 'text',
                    createdAt: new Date(Math.max(Date.now(), subAgentPromptCreatedAt.getTime() + 1)),
                    threadId: subAgentThreadId,
                    resourceId: subAgentResourceId,
                    content: {
                      format: 2,
                      parts: [{ type: 'text', text: fallbackText }],
                    },
                  },
                ];
              };

              // Build the delegation prompt as a full DB message up front so its ID is
              // stable across every write path. MessageList preserves IDs on DB-format
              // input, so when the sub-agent run itself persists input messages (e.g.
              // observational memory finalizing a turn), the explicit save after the run
              // upserts the same row instead of inserting a duplicate prompt.
              const subAgentUserMessage: MastraDBMessage = {
                id: this.#mastra?.generateId() || globalThis.crypto.randomUUID(),
                role: 'user',
                // New runs let MessageList stamp this after it adds forwarded context.
                // Resume runs do not add the prompt again, but still need a timestamp
                // for the explicit transcript save below.
                ...(resumeData ? { createdAt: new Date() } : {}),
                threadId: subAgentThreadId,
                resourceId: subAgentResourceId,
                content: {
                  format: 2,
                  parts: [
                    {
                      type: 'text',
                      text: effectivePrompt,
                    },
                  ],
                },
              } as MastraDBMessage;

              // The sub-agent run receives only the delegation prompt as input; supervisor
              // history is forwarded separately via the `context` option so it reaches the
              // LLM without being persisted to the sub-agent thread. Only pass the pre-built
              // DB message when supervisor memory is injected into the run — otherwise the
              // stamped threadId would conflict with the sub-agent's own memory thread.
              const messagesForSubAgent: MessageListInput = injectSupervisorMemory
                ? [subAgentUserMessage]
                : [{ role: 'user' as const, content: effectivePrompt }];

              // Forward the parent's abortSignal so aborting the supervisor stream/generate cancels
              // in-flight sub-agents. The signal reaches this delegation tool via the tool-execution
              // context; without forwarding it the sub-agent would run with a detached, never-aborted
              // signal and keep looping after the parent is cancelled. See issue #14820.
              const subAgentAbortOptions = context?.abortSignal ? { abortSignal: context.abortSignal } : {};
              subAgentMemoryHandoff =
                resolvedAgent instanceof Agent && supportedLanguageModelSpecifications.includes(resolvedModelVersion)
                  ? await resolvedAgent.#createResolvedMemoryHandoff(subAgentRunId, { value: projectionMemory })
                  : undefined;
              const executionAgent: Pick<SubAgent, 'generate' | 'stream' | 'resumeGenerate' | 'resumeStream'> =
                subAgentMemoryHandoff
                  ? {
                      generate: (messages, options) =>
                        (resolvedAgent.generate as any).call(
                          resolvedAgent,
                          messages,
                          options,
                          subAgentMemoryHandoff?.executionMemoryId,
                        ),
                      stream: (messages, options) =>
                        (resolvedAgent.stream as any).call(
                          resolvedAgent,
                          messages,
                          options,
                          subAgentMemoryHandoff?.executionMemoryId,
                        ),
                      resumeGenerate: (resumeData, options) =>
                        (resolvedAgent.resumeGenerate as any).call(
                          resolvedAgent,
                          resumeData,
                          options,
                          subAgentMemoryHandoff?.executionMemoryId,
                        ),
                      resumeStream: (resumeData, options) =>
                        (resolvedAgent.resumeStream as any).call(
                          resolvedAgent,
                          resumeData,
                          options,
                          subAgentMemoryHandoff?.executionMemoryId,
                        ),
                    }
                  : resolvedAgent;

              if (
                (methodType === 'generate' || methodType === 'generateLegacy') &&
                supportedLanguageModelSpecifications.includes(resolvedModelVersion)
              ) {
                const generateResult = shouldResumeSubAgent
                  ? await executionAgent.resumeGenerate(resumeData, {
                      runId: suspendedToolRunId,
                      toolCallId: suspendedToolCallId,
                      _pubsub: pubsub,
                      requestContext: subAgentRequestContext,
                      actor: invocationActor,
                      ...resolveObservabilityContext(context ?? {}),
                      ...(effectiveInstructions && { instructions: effectiveInstructions }),
                      ...(effectiveMaxSteps && { maxSteps: effectiveMaxSteps }),
                      context: filteredContextMessages,
                      ...subAgentMemoryOption,
                      ...subAgentAbortOptions,
                      backgroundTaskPolicy: {
                        allowToolDispatch: true,
                        allowDelegationDispatch: false,
                      },
                    })
                  : await executionAgent.generate(messagesForSubAgent, {
                      runId: subAgentRunId,
                      _pubsub: pubsub,
                      requestContext: subAgentRequestContext,
                      actor: invocationActor,
                      ...resolveObservabilityContext(context ?? {}),
                      ...(effectiveInstructions && { instructions: effectiveInstructions }),
                      ...(effectiveMaxSteps && { maxSteps: effectiveMaxSteps }),
                      context: filteredContextMessages,
                      ...subAgentMemoryOption,
                      ...subAgentAbortOptions,
                      backgroundTaskPolicy: {
                        allowToolDispatch: true,
                        allowDelegationDispatch: false,
                      },
                    });

                const subAgentExecutionMemory = subAgentMemoryHandoff?.get();
                const terminalStepResponseMessages =
                  'steps' in generateResult ? generateResult.steps.at(-1)?.response.dbMessages : undefined;
                const generatedResponseMessages: MastraDBMessage[] = generateResult.response.dbMessages?.length
                  ? generateResult.response.dbMessages
                  : (terminalStepResponseMessages ?? []);
                const agentResponseMessages = projectDelegatedResponseMessages(
                  generatedResponseMessages,
                  generateResult.text,
                );
                // Fork (PF-1782): stored copies, so a validation error's marker never reaches the delegation's output.
                const subAgentToolResults = generateResult.toolResults?.map((toolResult: SubAgentToolResult) => ({
                  toolName: toolResult.payload.toolName,
                  toolCallId: toolResult.payload.toolCallId,
                  result: storedToolResult(toolResult.payload.result),
                  args: toolResult.payload.args,
                  isError: toolResult.payload.isError,
                }));
                // A resumed run continues on the thread/resource persisted by
                // the suspended run. Avoid duplicating its already-persisted prompt.
                const resumedGenerateThreadId = shouldResumeSubAgent ? agentResponseMessages[0]?.threadId : undefined;
                const effectiveGenerateThreadId = resumedGenerateThreadId ?? subAgentThreadId;
                const effectiveGenerateResourceId =
                  (shouldResumeSubAgent ? agentResponseMessages[0]?.resourceId : undefined) ?? subAgentResourceId;
                fullSubAgentMessages = shouldResumeSubAgent
                  ? agentResponseMessages
                  : [subAgentUserMessage, ...agentResponseMessages];

                // Save response messages to sub-agent's memory so the UI can display them
                const memory = subAgentMemoryHandoff ? subAgentExecutionMemory?.value : projectionMemory;
                if (memory) {
                  await checkThreadFGA({
                    mastra: this.#mastra,
                    user: subAgentRequestContext.get('user'),
                    threadId: effectiveGenerateThreadId,
                    resourceId: effectiveGenerateResourceId,
                    agentId: resolvedAgent.id,
                    requestContext: subAgentRequestContext,
                    permission: MastraFGAPermissions.MEMORY_WRITE,
                    actor: invocationActor,
                  });
                  try {
                    // A resumed run's thread already exists; never upsert it, so an
                    // erased thread is not recreated by a late projection.
                    if (!shouldResumeSubAgent) {
                      await memory.createThread({
                        resourceId: effectiveGenerateResourceId,
                        threadId: effectiveGenerateThreadId,
                        observationalMemorySourceWriteGuard: projectionSourceWriteGuard,
                        ...(subAgentThreadMetadata ? { metadata: subAgentThreadMetadata } : {}),
                      });
                    }

                    await persistGeneratedMessages(
                      memory,
                      {
                        messages: fullSubAgentMessages,
                        ...(projectionSourceWriteGuard
                          ? { observationalMemorySourceWriteGuard: projectionSourceWriteGuard }
                          : {}),
                      },
                      agentResponseMessages.map(message => message.id),
                    );
                  } catch (memoryError) {
                    this.logger.error('Failed to save messages to sub-agent memory', {
                      agent: this.name,
                      error: memoryError,
                    });
                  }
                }

                if (generateResult.finishReason === 'suspended') {
                  return suspend?.(generateResult.suspendPayload, {
                    resumeSchema: generateResult.resumeSchema,
                    runId: generateResult.runId,
                    suspendedToolCallId:
                      typeof (generateResult.suspendPayload as any)?.toolCallId === 'string'
                        ? (generateResult.suspendPayload as any).toolCallId
                        : undefined,
                    isAgentSuspend: true,
                    // generate() resolves suspendPayload to the sub-agent's pause chunk payload.
                    ...getDelegatedPauseIdentity(generateResult.suspendPayload),
                  });
                }

                const subAgentPendingToolCalls = getPendingSubAgentToolCalls(
                  generateResult.toolCalls,
                  generateResult.toolResults,
                  agentResponseMessages,
                );
                if (subAgentPendingToolCalls.length > 0) {
                  logPendingSubAgentToolCalls(this.logger, agentName, subAgentPendingToolCalls);
                }

                result = {
                  text: generateResult.text,
                  finishReason: generateResult.finishReason,
                  subAgentThreadId: effectiveGenerateThreadId,
                  subAgentResourceId: effectiveGenerateResourceId,
                  subAgentToolResults,
                  ...(subAgentPendingToolCalls.length > 0 ? { subAgentPendingToolCalls } : {}),
                  usage: generateResult.usage,
                };
              } else if (
                (methodType === 'generate' || methodType === 'generateLegacy') &&
                resolvedModelVersion === 'v1'
              ) {
                if (typeof resolvedAgent.generateLegacy !== 'function') {
                  throw new Error(`Sub-agent ${agent.id} returned a v1 model but does not implement generateLegacy`);
                }
                const generateResult = await resolvedAgent.generateLegacy(messagesForSubAgent, {
                  requestContext: subAgentRequestContext,
                  actor: invocationActor,
                  ...resolveObservabilityContext(context ?? {}),
                  context: filteredContextMessages as CoreMessage[],
                  ...subAgentAbortOptions,
                });
                result = {
                  text: generateResult.text,
                  ...(generateResult.usage ? { usage: generateResult.usage } : {}),
                };
              } else if (
                (methodType === 'stream' || methodType === 'streamLegacy') &&
                supportedLanguageModelSpecifications.includes(resolvedModelVersion)
              ) {
                const subAgentStream = shouldResumeSubAgent
                  ? await executionAgent.resumeStream(resumeData, {
                      runId: suspendedToolRunId,
                      toolCallId: suspendedToolCallId,
                      _pubsub: pubsub,
                      requestContext: subAgentRequestContext,
                      actor: invocationActor,
                      ...resolveObservabilityContext(context ?? {}),
                      ...(effectiveInstructions && { instructions: effectiveInstructions }),
                      ...(effectiveMaxSteps && { maxSteps: effectiveMaxSteps }),
                      context: filteredContextMessages,
                      ...subAgentMemoryOption,
                      ...subAgentAbortOptions,
                      backgroundTaskPolicy: {
                        allowToolDispatch: true,
                        allowDelegationDispatch: false,
                      },
                    })
                  : await executionAgent.stream(messagesForSubAgent, {
                      runId: subAgentRunId,
                      _pubsub: pubsub,
                      requestContext: subAgentRequestContext,
                      actor: invocationActor,
                      ...resolveObservabilityContext(context ?? {}),
                      ...(effectiveInstructions && { instructions: effectiveInstructions }),
                      ...(effectiveMaxSteps && { maxSteps: effectiveMaxSteps }),
                      context: filteredContextMessages,
                      ...subAgentMemoryOption,
                      ...subAgentAbortOptions,
                      // Durable sub-agents keep their stream open across a suspension by
                      // default; end it so the supervisor can suspend with the worker.
                      closeOnSuspend: true,
                      backgroundTaskPolicy: {
                        allowToolDispatch: true,
                        allowDelegationDispatch: false,
                      },
                    });
                // Some sub-agents (e.g. durable stream()) return their MastraModelOutput nested
                // under `output` next to fullStream/runId; others return the output itself.
                const nestedStreamOutput = (subAgentStream as { output?: typeof subAgentStream }).output;
                const streamResult = nestedStreamOutput ?? subAgentStream;

                let requireToolApproval;
                let suspendedPayload;
                let resumeSchema;
                const streamSuspendedToolCallIds = new Set<string>();
                let delegatedPause: DelegatedPauseIdentity = {};
                for await (const chunk of subAgentStream.fullStream) {
                  if (context?.writer) {
                    // Data chunks from writer.custom() should bubble up directly without wrapping
                    if (chunk.type.startsWith('data-')) {
                      // Write data chunks directly to original stream to bubble up. A durable
                      // sub-agent's run-log index means nothing in the parent's stream.
                      const { index: _childIndex, ...parentChunk } = chunk as any;
                      await context.writer.custom(parentChunk);
                    } else {
                      await context.writer.write(chunk);
                      if (chunk.type === 'tool-call-approval') {
                        suspendedPayload = {};
                        requireToolApproval = true;
                        if (typeof chunk.payload.toolCallId === 'string' && chunk.payload.toolCallId.length > 0) {
                          streamSuspendedToolCallIds.add(chunk.payload.toolCallId);
                        }
                      }

                      if (chunk.type === 'tool-call-suspended') {
                        suspendedPayload = chunk.payload.suspendPayload;
                        resumeSchema = chunk.payload.resumeSchema;
                        if (typeof chunk.payload.toolCallId === 'string' && chunk.payload.toolCallId.length > 0) {
                          streamSuspendedToolCallIds.add(chunk.payload.toolCallId);
                        }
                      }
                    }
                  }

                  if (chunk.type === 'data-tool-call-approval') {
                    requireToolApproval = (chunk as any).data ?? true;
                    suspendedPayload = {
                      requireToolApproval: (chunk as any).data ?? {},
                    };
                    delegatedPause = getDelegatedPauseIdentity((chunk as any).data);
                  } else if (chunk.type === 'data-tool-call-suspended') {
                    suspendedPayload = chunk.data.suspendPayload;
                    resumeSchema = chunk.data.resumeSchema;
                    delegatedPause = getDelegatedPauseIdentity(chunk.data);
                  } else if (chunk.type === 'tool-call-approval') {
                    requireToolApproval = chunk.payload ?? true;
                    suspendedPayload = {
                      requireToolApproval: chunk.payload ?? {},
                    };
                    delegatedPause = getDelegatedPauseIdentity(chunk.payload);
                  } else if (chunk.type === 'tool-call-suspended') {
                    suspendedPayload = chunk.payload.suspendPayload;
                    resumeSchema = chunk.payload.resumeSchema;
                    delegatedPause = getDelegatedPauseIdentity(chunk.payload);
                  }
                }

                const subAgentExecutionMemory = subAgentMemoryHandoff?.get();
                const streamToolResults = await streamResult.toolResults;
                // Fork (PF-1782): stored copies, so a validation error's marker never reaches the delegation's output.
                const subAgentToolResults = streamToolResults?.map((toolResult: SubAgentToolResult) => ({
                  toolName: toolResult.payload.toolName,
                  toolCallId: toolResult.payload.toolCallId,
                  result: storedToolResult(toolResult.payload.result),
                  args: toolResult.payload.args,
                  isError: toolResult.payload.isError,
                }));
                const agentResponseMessages = projectDelegatedResponseMessages(
                  streamResult.messageList.getPersisted.response.db(),
                );
                // A resumed run continues on the thread/resource persisted by
                // the suspended run. Avoid duplicating its already-persisted prompt.
                const resumedStreamThreadId = shouldResumeSubAgent ? agentResponseMessages[0]?.threadId : undefined;
                const effectiveStreamThreadId = resumedStreamThreadId ?? subAgentThreadId;
                const effectiveStreamResourceId =
                  (shouldResumeSubAgent ? agentResponseMessages[0]?.resourceId : undefined) ?? subAgentResourceId;
                fullSubAgentMessages = shouldResumeSubAgent
                  ? agentResponseMessages
                  : [subAgentUserMessage, ...agentResponseMessages];

                // Save response messages to sub-agent's memory so the UI can display them
                const streamMemory = subAgentMemoryHandoff ? subAgentExecutionMemory?.value : projectionMemory;
                if (streamMemory) {
                  await checkThreadFGA({
                    mastra: this.#mastra,
                    user: subAgentRequestContext.get('user'),
                    threadId: effectiveStreamThreadId,
                    resourceId: effectiveStreamResourceId,
                    agentId: resolvedAgent.id,
                    requestContext: subAgentRequestContext,
                    permission: MastraFGAPermissions.MEMORY_WRITE,
                    actor: invocationActor,
                  });
                  try {
                    // A resumed run's thread already exists; never upsert it, so an
                    // erased thread is not recreated by a late projection.
                    if (!shouldResumeSubAgent) {
                      await streamMemory.createThread({
                        resourceId: effectiveStreamResourceId,
                        threadId: effectiveStreamThreadId,
                        observationalMemorySourceWriteGuard: projectionSourceWriteGuard,
                        ...(subAgentThreadMetadata ? { metadata: subAgentThreadMetadata } : {}),
                      });
                    }

                    // Apply tool transcript transforms, as the worker's own saves do, so this
                    // same-id re-save can't overwrite redacted rows with raw tool payloads.
                    await persistGeneratedMessages(
                      streamMemory,
                      {
                        ...(projectionSourceWriteGuard
                          ? { observationalMemorySourceWriteGuard: projectionSourceWriteGuard }
                          : {}),
                        messages: streamResult.messageList.transformMessagesForTranscript(fullSubAgentMessages),
                      },
                      agentResponseMessages.map(message => message.id),
                    );
                  } catch (memoryError) {
                    this.logger.error('Failed to save messages to sub-agent memory', {
                      agent: this.name,
                      error: memoryError,
                    });
                  }
                }

                // Use streamResult.text (a delayed promise) which resolves to the
                // output-processor-modified text, rather than the raw accumulated text-deltas.
                const processedText = await streamResult.text;
                const subAgentFinishReason = await streamResult.finishReason;
                const subAgentUsage = await streamResult.usage;
                // Calls that are waiting on approval or suspension also lack results, but
                // those return through suspend() below and never reach the delegation result.
                const isSuspending = !!(requireToolApproval || suspendedPayload || resumeSchema);
                const subAgentPendingToolCalls = isSuspending
                  ? []
                  : getPendingSubAgentToolCalls(await streamResult.toolCalls, streamToolResults, agentResponseMessages);
                if (subAgentPendingToolCalls.length > 0) {
                  logPendingSubAgentToolCalls(this.logger, agentName, subAgentPendingToolCalls);
                }

                result = {
                  text: processedText,
                  finishReason: subAgentFinishReason,
                  subAgentThreadId: effectiveStreamThreadId,
                  subAgentResourceId: effectiveStreamResourceId,
                  subAgentToolResults,
                  ...(subAgentPendingToolCalls.length > 0 ? { subAgentPendingToolCalls } : {}),
                  usage: subAgentUsage,
                };

                // Keep partial results available to the failure hook and saved transcript.
                if (streamResult.error) {
                  throw streamResult.error;
                }

                if (requireToolApproval || suspendedPayload || resumeSchema) {
                  return suspend?.(suspendedPayload, {
                    resumeSchema,
                    requireToolApproval,
                    runId: subAgentStream.runId,
                    isAgentSuspend: true,
                    ...delegatedPause,
                    suspendedToolCallId:
                      streamSuspendedToolCallIds.size > 1
                        ? undefined
                        : (streamSuspendedToolCallIds.values().next().value ?? delegatedPause.delegatedToolCallId),
                  });
                }
              } else {
                if (typeof resolvedAgent.streamLegacy !== 'function') {
                  throw new Error(`Sub-agent ${agent.id} returned a v1 model but does not implement streamLegacy`);
                }
                const streamResult = await resolvedAgent.streamLegacy(effectivePrompt, {
                  requestContext: subAgentRequestContext,
                  actor: invocationActor,
                  ...resolveObservabilityContext(context ?? {}),
                  ...subAgentAbortOptions,
                });

                let fullText = '';
                for await (const chunk of streamResult.fullStream) {
                  if (context?.writer) {
                    // Data chunks from writer.custom() should bubble up directly without wrapping
                    if (chunk.type.startsWith('data-')) {
                      // Write data chunks directly to original stream to bubble up. A durable
                      // sub-agent's run-log index means nothing in the parent's stream.
                      const { index: _childIndex, ...parentChunk } = chunk as any;
                      await context.writer.custom(parentChunk);
                    } else {
                      await context.writer.write(chunk);
                    }
                  }

                  if (chunk.type === 'text-delta') {
                    fullText += chunk.textDelta;
                  }
                }

                result = { text: fullText };
              }

              // `usage` is available for successful generate, generateLegacy,
              // and stream paths. The legacy stream path accumulates text only.

              // Call onDelegationComplete hook if provided
              if (delegation?.onDelegationComplete) {
                try {
                  let bailed = false;
                  const delegationCompleteContext: DelegationCompleteContext = {
                    primitiveId: agent.id,
                    primitiveType: 'agent',
                    prompt: effectivePrompt,
                    result,
                    duration: Date.now() - startTime,
                    // A cancelled child did not complete its work (#32324).
                    success:
                      result.finishReason !== 'error' &&
                      result.finishReason !== 'aborted' &&
                      result.finishReason !== 'abort',
                    iteration: derivedIteration,
                    runId: runId || globalThis.crypto.randomUUID(),
                    toolCallId,
                    parentAgentId: this.id,
                    parentAgentName: this.name,
                    messages: fullSubAgentMessages,
                    bail: () => {
                      bailed = true;
                    },
                  };

                  completeHookInvoked = true;
                  const completeResult = await delegation.onDelegationComplete(delegationCompleteContext);

                  // The invocation context is intentionally isolated from the parent so
                  // parallel sub-agents cannot overwrite one another's memory coordinates.
                  // Bail is a monotonic, turn-level signal, however, and the parent loop is
                  // its consumer. Publish that signal on the parent context explicitly.
                  if (bailed) {
                    parentRequestContext.set('__mastra_delegationBailed', true);
                    // A finish reason establishes failure, but not its cause. Thrown
                    // errors take the catch path below, which classifies the actual error.
                    if (result.finishReason === 'error')
                      recordDelegationFailure(parentRequestContext, { outcome: 'error', stopReason: null });
                  }

                  // Apply an in-run replacement for the text the parent model sees,
                  // so the hook can correct a misleading result before the parent reasons on it.
                  if (typeof completeResult?.resultText === 'string') {
                    result = { ...result, text: completeResult.resultText };
                  }

                  // Handle feedback if provided
                  if (completeResult?.feedback) {
                    const feedbackMessage: MastraDBMessage = {
                      id: this.#mastra?.generateId() || globalThis.crypto.randomUUID(),
                      role: 'assistant',
                      type: 'text',
                      createdAt: new Date(),
                      content: {
                        format: 2,
                        parts: [{ type: 'text', text: completeResult.feedback }],
                        metadata: {
                          mode: 'stream',
                          completionResult: {
                            suppressFeedback: true,
                          },
                        },
                      },
                      threadId,
                      resourceId,
                    };
                    const supervisorMemory = memory;
                    if (supervisorMemory && threadId && resourceId) {
                      await checkThreadFGA({
                        mastra: this.#mastra,
                        user: requestContext.get('user'),
                        threadId,
                        resourceId,
                        agentId: this.id,
                        requestContext,
                        permission: MastraFGAPermissions.MEMORY_WRITE,
                        actor: invocationActor,
                      });
                      try {
                        await persistGeneratedMessages(
                          supervisorMemory,
                          {
                            messages: [feedbackMessage],
                            ...{
                              observationalMemorySourceWriteGuard:
                                parseMemoryRequestContext(parentRequestContext)?.observationalMemorySourceWriteGuard,
                            },
                          },
                          [feedbackMessage.id],
                        );
                      } catch (memoryError) {
                        this.logger.error('Failed to save feedback to supervisor memory', {
                          agent: this.name,
                          error: memoryError,
                        });
                      }
                    }
                  }
                } catch (hookError) {
                  recordHookError('onDelegationComplete', hookError, 'onDelegationComplete hook error');
                  // Fail closed when configured: the surrounding catch turns
                  // this into a tool failure for the parent.
                  if (hookErrorStrategy === 'throw') {
                    throw hookError;
                  }
                }
              }

              // Mint the reference after the hook so a `resultText` replacement is
              // what later delegations receive. Empty or failed results get no ref.
              // Background delegations get none either: the parent already received
              // a placeholder, so a `[ref: …]` marker would never reach its model.
              if (
                refRegistry &&
                !context?.agent?.isBackgroundTask &&
                typeof result?.text === 'string' &&
                result.text.trim() &&
                result.finishReason !== 'error'
              ) {
                result = { ...result, ref: refRegistry.register(agentName, result.text) };
              }
              return result;
            } catch (err) {
              let bailed = false;
              let completeHookError: Error | undefined;
              let failureResultText: string | undefined;
              // Call onDelegationComplete with error if hook is provided.
              // Skipped when the success path already invoked it — including
              // when that invocation is what threw us into this catch.
              if (delegation?.onDelegationComplete && !completeHookInvoked) {
                try {
                  const delegationCompleteContext: DelegationCompleteContext = {
                    primitiveId: agent.id,
                    primitiveType: 'agent',
                    prompt: effectivePrompt,
                    result: result ?? { text: '' },
                    duration: Date.now() - startTime,
                    success: false,
                    error: err instanceof Error ? err : new Error(String(err)),
                    iteration: derivedIteration,
                    runId: runId || globalThis.crypto.randomUUID(),
                    toolCallId,
                    parentAgentId: this.id,
                    parentAgentName: this.name,
                    messages: fullSubAgentMessages,
                    bail: () => {
                      bailed = true;
                    },
                  };

                  const completeResult = await delegation.onDelegationComplete(delegationCompleteContext);

                  if (typeof completeResult?.resultText === 'string') {
                    failureResultText = completeResult.resultText;
                  }

                  if (bailed) {
                    parentRequestContext.set('__mastra_delegationBailed', true);
                    recordDelegationFailure(parentRequestContext, executionFailureTermination(err));
                  }

                  if (completeResult?.feedback) {
                    const feedbackMessage: MastraDBMessage = {
                      id: this.#mastra?.generateId() || globalThis.crypto.randomUUID(),
                      role: 'assistant',
                      type: 'text',
                      createdAt: new Date(),
                      content: {
                        format: 2,
                        parts: [{ type: 'text', text: completeResult.feedback }],
                        metadata: {
                          mode: 'stream',
                          completionResult: {
                            suppressFeedback: true,
                          },
                        },
                      },
                      threadId,
                      resourceId,
                    };
                    const supervisorMemory = memory;
                    if (supervisorMemory && threadId && resourceId) {
                      await checkThreadFGA({
                        mastra: this.#mastra,
                        user: requestContext.get('user'),
                        threadId,
                        resourceId,
                        agentId: this.id,
                        requestContext,
                        permission: MastraFGAPermissions.MEMORY_WRITE,
                        actor: invocationActor,
                      });
                      try {
                        await persistGeneratedMessages(
                          supervisorMemory,
                          {
                            messages: [feedbackMessage],
                            ...{
                              observationalMemorySourceWriteGuard:
                                parseMemoryRequestContext(parentRequestContext)?.observationalMemorySourceWriteGuard,
                            },
                          },
                          [feedbackMessage.id],
                        );
                      } catch (memoryError) {
                        this.logger.error('Failed to save feedback to supervisor memory', {
                          agent: this.name,
                          error: memoryError,
                        });
                      }
                    }
                  }
                } catch (hookError) {
                  // Never rethrown, even under `throw`: the original delegation
                  // error is strictly more informative than the hook's, so it
                  // is surfaced below with the hook error attached as detail.
                  completeHookError = recordHookError(
                    'onDelegationComplete',
                    hookError,
                    'onDelegationComplete hook error on failure',
                  );
                }
              }

              const mastraError = new MastraError(
                {
                  id: 'AGENT_AGENT_TOOL_EXECUTION_FAILED',
                  domain: ErrorDomain.AGENT,
                  category: ErrorCategory.USER,
                  details: {
                    agentName: this.name,
                    subAgentName: agent.name ?? agent.id,
                    ...(result?.subAgentThreadId
                      ? { subAgentThreadId: result.subAgentThreadId, subAgentResourceId: result.subAgentResourceId }
                      : {}),
                    runId: runId || '',
                    threadId: threadId || '',
                    resourceId: resourceId || '',
                    ...(completeHookError ? { hookError: completeHookError.message } : {}),
                  },
                  text: failureResultText ?? `[Agent:${this.name}] - Failed agent tool execution for ${agentName}`,
                },
                err,
              );
              this.logger.trackException(mastraError);
              throw mastraError;
            } finally {
              subAgentMemoryHandoff?.release();
            }
          },
        });

        // Derive a ToolBackgroundConfig from the sub-agent's tools/config so the
        // parent can dispatch the entire sub-agent invocation as a background task
        // when appropriate.
        const subAgentBackgroundConfig = backgroundTaskEnabled
          ? await this.deriveSubAgentBackgroundConfig(agent, requestContext)
          : undefined;

        const options: ToolOptions = {
          name: generatedToolName,
          runId,
          threadId,
          resourceId,
          logger: this.logger,
          mastra: this.#mastra,
          memory: await getMemory(),
          agentName: toolAgentName,
          agentId,
          requestContext,
          model: resolvedModel ?? (await getModel()),
          ...observabilityContext,
          tracingPolicy: this.#options?.tracingPolicy,
          backgroundConfig: subAgentBackgroundConfig,
          agentBackgroundConfig: this.#backgroundTasks,
        };

        convertedAgentTools[generatedToolName] = makeCoreTool(
          toolObj,
          options,
          undefined,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
        );
      }
    }

    return convertedAgentTools;
  }

  /**
   * Retrieves and converts workflow tools to CoreTool format.
   * @internal
   */
  private async listWorkflowTools({
    runId,
    threadId,
    resourceId,
    requestContext,
    methodType,
    autoResumeSuspendedTools,
    backgroundTaskEnabled,
    resolvedModel,
    getModel,
    agentId = this.id,
    agentName = this.name,
    preservePermissionDeniedTools = false,
    getMemory,
    ...rest
  }: {
    runId?: string;
    threadId?: string;
    resourceId?: string;
    requestContext: RequestContext;
    memory?: MastraMemory;
    methodType: AgentMethodType;
    autoResumeSuspendedTools?: boolean;
    backgroundTaskEnabled?: boolean;
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    getModel: () => Promise<MastraLanguageModel | MastraLegacyLanguageModel>;
    agentId?: string;
    agentName?: string;
    preservePermissionDeniedTools?: boolean;
    getMemory: () => Promise<MastraMemory | undefined>;
  } & Partial<ObservabilityContext>) {
    const observabilityContext = resolveObservabilityContext(rest);
    const convertedWorkflowTools: Record<string, CoreTool> = {};
    const workflows = await this.listWorkflows({ requestContext });
    if (Object.keys(workflows).length > 0) {
      for (const [workflowName, workflow] of Object.entries(workflows)) {
        const generatedToolName = `workflow-${workflowName}`;
        if (
          !preservePermissionDeniedTools &&
          shouldOmitToolBeforeConversion(requestContext, runId, generatedToolName)
        ) {
          continue;
        }
        // Build input/output schemas as JSONSchema7 to avoid Zod composition issues
        // when workflow schemas are StandardSchemaWithJSON wrappers (e.g. from storage)
        const inputDataJsonSchema: JSONSchema7 = workflow.inputSchema
          ? standardSchemaToJSONSchema(workflow.inputSchema, { io: 'input' })
          : { type: 'object', additionalProperties: true };

        const inputProperties: Record<string, JSONSchema7> = {
          inputData: inputDataJsonSchema,
        };
        const inputRequired = ['inputData'];

        if (workflow.stateSchema) {
          inputProperties.initialState = standardSchemaToJSONSchema(workflow.stateSchema, { io: 'input' });
        }

        const extendedInputSchema: JSONSchema7 = {
          type: 'object',
          properties: inputProperties,
          required: inputRequired,
          additionalProperties: true,
        };

        const outputResultProperties: Record<string, JSONSchema7> = {
          runId: { type: 'string', description: 'Unique identifier for the workflow run' },
        };
        if (workflow.outputSchema) {
          outputResultProperties.result = standardSchemaToJSONSchema(workflow.outputSchema, { io: 'output' });
        }

        const outputSchema: JSONSchema7 = {
          anyOf: [
            {
              type: 'object',
              properties: outputResultProperties,
              required: ['runId'],
            },
            {
              type: 'object',
              properties: {
                runId: { type: 'string', description: 'Unique identifier for the workflow run' },
                error: { type: 'string', description: 'Error message if workflow execution failed' },
              },
              required: ['runId', 'error'],
            },
          ],
        };

        // Workflow tools may run concurrently and workflows are allowed to
        // enrich their request context. Give each invocation an isolated copy
        // so child memory/context mutations cannot leak into the parent turn or
        // a sibling workflow call.
        const parentRequestContext = requestContext;

        const toolObj = createTool({
          id: generatedToolName,
          description: workflow.description || `Workflow: ${workflowName}`,
          inputSchema: extendedInputSchema,
          outputSchema,
          // Advertise suspension so tool-call concurrency gates serialize this tool.
          // Permissive because any suspending step's payload may be forwarded.
          ...(workflowCanSuspend(workflow) ? { suspendSchema: z.any() } : {}),
          mastra: this.#mastra,
          // manually wrap workflow tools with tracing, so that we can pass the
          // current tool span onto the workflow to maintain continuity of the trace
          execute: async (inputData, context) => {
            const requestContext = new RequestContext(parentRequestContext.entries());
            const invocationActor = getInvocationActor(context);
            const abortSignal = context?.abortSignal;
            const savedMastraMemory = requestContext.get('MastraMemory');
            let runIdToUse: string | undefined;
            try {
              const { initialState, inputData: workflowInputData } = inputData as any;
              const { resumeData, suspendedToolRunId, suspend } = context?.agent ?? {};
              // Use a unique runId for every fresh workflow delegation. Only a run ID
              // resolved by the framework from persisted suspension state may select an
              // existing run; model-authored arguments never control run identity.
              const shouldResumeWorkflow = resumeData !== undefined && !!suspendedToolRunId;
              runIdToUse = shouldResumeWorkflow ? suspendedToolRunId : globalThis.crypto.randomUUID();
              this.logger.debug('Executing workflow as tool', {
                agent: this.name,
                workflow: workflowName,
                description: workflow.description,
                args: inputData,
                runId: runIdToUse,
                threadId,
                resourceId,
              });

              abortSignal?.throwIfAborted();
              const run = await workflow.createRun({ runId: runIdToUse, resourceId });

              // Aborting the tool (parent abort, background cancel or timeout) must stop the run it started.
              if (abortSignal?.aborted) {
                // createRun stored a pending run; cancel it rather than leave it orphaned.
                await run.cancel();
                abortSignal.throwIfAborted();
              }
              const cancelRun = () => {
                // An event listener has no caller to surface a cancel failure to.
                run.cancel().catch(error => {
                  this.logger.error(`Failed to cancel workflow "${workflowName}" run ${run.runId}`, error);
                });
              };
              abortSignal?.addEventListener('abort', cancelRun, { once: true });

              let result: WorkflowResult<any, any, any, any, 1 | 2> | undefined = undefined;
              try {
                if (methodType === 'generate' || methodType === 'generateLegacy') {
                  if (shouldResumeWorkflow) {
                    result = await run.resume({
                      resumeData,
                      requestContext,
                      actor: invocationActor,
                      ...resolveObservabilityContext(context ?? {}),
                    });
                  } else {
                    result = await run.start({
                      inputData: workflowInputData,
                      requestContext,
                      actor: invocationActor,
                      ...resolveObservabilityContext(context ?? {}),
                      ...(initialState && { initialState }),
                    });
                  }
                } else if (methodType === 'streamLegacy') {
                  const streamResult = run.streamLegacy({
                    inputData: workflowInputData,
                    requestContext,
                    actor: invocationActor,
                    ...resolveObservabilityContext(context ?? {}),
                  });

                  if (context?.writer) {
                    await streamResult.stream.pipeTo(context.writer);
                  } else {
                    for await (const _chunk of streamResult.stream) {
                      // complete the stream
                    }
                  }

                  result = await streamResult.getWorkflowState();
                } else if (methodType === 'stream') {
                  const streamResult = shouldResumeWorkflow
                    ? run.resumeStream({
                        resumeData,
                        requestContext,
                        actor: invocationActor,
                        ...resolveObservabilityContext(context ?? {}),
                      })
                    : run.stream({
                        inputData: workflowInputData,
                        requestContext,
                        actor: invocationActor,
                        ...resolveObservabilityContext(context ?? {}),
                        ...(initialState && { initialState }),
                      });

                  if (context?.writer) {
                    await streamResult.fullStream.pipeTo(context.writer);
                  }

                  result = await streamResult.result;
                }
              } finally {
                abortSignal?.removeEventListener('abort', cancelRun);
              }
              // A run cancelled by the abort has no result for the model; report the abort itself.
              abortSignal?.throwIfAborted();

              if (savedMastraMemory !== undefined) {
                requestContext.set('MastraMemory', savedMastraMemory);
              }

              if (result?.status === 'success') {
                const workflowOutput = result.result || { ...result, steps: await loadStepResults(result.steps) };
                return { result: workflowOutput, runId: run.runId };
              } else if (result?.status === 'failed') {
                const workflowOutputError = result?.error;
                return {
                  error: workflowOutputError?.message || String(workflowOutputError) || 'Workflow execution failed',
                  runId: run.runId,
                };
              } else if (result?.status === 'suspended') {
                const suspendedStep = result?.suspended?.[0]?.[0]!;
                // A storage v2 result's `steps` is a loader; it holds the suspended results without reading storage.
                const steps = typeof result.steps === 'function' ? residentStepResults(result.steps) : result.steps;
                const suspendPayload = steps?.[suspendedStep]?.suspendPayload;
                const suspendedStepIds = result?.suspended?.map(stepPath => stepPath.join('.'));
                const firstSuspendedStepPath = [...(result?.suspended?.[0] ?? [])];
                let wflowStep = workflow;
                while (firstSuspendedStepPath.length > 0) {
                  const key = firstSuspendedStepPath.shift();
                  if (key) {
                    if (!wflowStep.steps[key]) {
                      this.logger.warn('Suspended step not found in workflow', {
                        agent: this.name,
                        step: key,
                        workflow: workflowName,
                      });
                      break;
                    }
                    wflowStep = wflowStep.steps[key] as any;
                  }
                }
                const resumeSchema = (wflowStep as Step<any, any, any, any, any, any>)?.resumeSchema;
                if (suspendPayload?.__workflow_meta) {
                  delete suspendPayload.__workflow_meta;
                }
                // Normalize resumeSchema to StandardSchemaWithJSON before extracting JSON Schema
                const normalizedResumeSchema = resumeSchema ? toStandardSchema(resumeSchema) : undefined;
                return suspend?.(suspendPayload, {
                  resumeLabel: suspendedStepIds,
                  resumeSchema: normalizedResumeSchema
                    ? JSON.stringify(standardSchemaToJSONSchema(normalizedResumeSchema))
                    : undefined,
                  runId: runIdToUse,
                });
              }
              // This is to satisfy the execute fn's return value for typescript
              return {
                error: `Workflow should never reach this path, workflow returned no status`,
                runId: run.runId,
              };
            } catch (err) {
              if (savedMastraMemory !== undefined) {
                requestContext.set('MastraMemory', savedMastraMemory);
              }

              // An aborted call is a cancellation, not a workflow failure.
              if (abortSignal?.aborted) throw err;

              const mastraError = new MastraError(
                {
                  id: 'AGENT_WORKFLOW_TOOL_EXECUTION_FAILED',
                  domain: ErrorDomain.AGENT,
                  category: ErrorCategory.USER,
                  details: {
                    agentName: this.name,
                    runId: runIdToUse || runId || '',
                    threadId: threadId || '',
                    resourceId: resourceId || '',
                  },
                  text: `[Agent:${this.name}] - Failed workflow tool execution`,
                },
                err,
              );
              this.logger.trackException(mastraError);
              throw mastraError;
            }
          },
        });

        const options: ToolOptions = {
          name: generatedToolName,
          runId,
          threadId,
          resourceId,
          logger: this.logger,
          mastra: this.#mastra,
          memory: await getMemory(),
          agentName,
          agentId,
          requestContext,
          model: resolvedModel ?? (await getModel()),
          ...observabilityContext,
          tracingPolicy: this.#options?.tracingPolicy,
          agentBackgroundConfig: this.#backgroundTasks,
        };

        const workflowTool = makeCoreTool(toolObj, options, undefined, autoResumeSuspendedTools, backgroundTaskEnabled);
        // Its results are marked `mastra.workflowTool` so tracing can show them (#30219).
        markAgentWorkflowTool(workflowTool);
        convertedWorkflowTools[generatedToolName] = workflowTool;
      }
    }

    return convertedWorkflowTools;
  }

  /**
   * Get tools for execution.
   *
   * This method assembles all tools from various sources (assigned tools, memory tools,
   * toolsets, client tools, agent tools, workflow tools) into a unified CoreTool dictionary.
   *
   * This is useful for durable execution where tools need to be reconstructed from
   * serialized state rather than stored in a registry.
   *
   * @param options - Options for tool assembly
   * @returns A record of tool names to CoreTool instances
   */
  async getToolsForExecution(options: {
    toolsets?: ToolsetsInput;
    toolsetsMode?: ToolsetsMode;
    clientTools?: ToolsInput;
    threadId?: string;
    resourceId?: string;
    runId?: string;
    requestContext?: RequestContext;
    outputWriter?: OutputWriter;
    memoryConfig?: MemoryConfig;
    autoResumeSuspendedTools?: boolean;
    agentId?: string;
    agentName?: string;
    hooks?: ToolHooks;
    delegation?: DelegationConfig;
    methodType?: AgentMethodType;
    backgroundTaskEnabled?: boolean;
    /** @internal Owner used only by an execution path that will clear the registered fence. */
    _toolSurfaceFenceOwnerId?: string;
    /** @internal Defaults already resolved by the enclosing execution boundary. */
    /** @internal Memory already resolved by the enclosing execution boundary. */
    resolvedMemory?: ResolvedAgentMemory;
    /** @internal Primary model already resolved by the enclosing execution boundary. */
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    /** @internal Configured input processors pinned by the execution boundary. */
    resolvedInputProcessors?: InputProcessorOrWorkflow[];
    /** @internal Persisted messages available before a live processor step exists. */
    processorMessages?: MastraDBMessage[];
    backgroundTaskPolicy?: AgentExecutionOptionsBase<any>['backgroundTaskPolicy'];
    model?: MastraLanguageModel | MastraLegacyLanguageModel;
    /** @internal In-flight run messages, so recovery can restore processor-loaded tools. */
    runMessages?: MastraDBMessage[];
    /** @internal Defaults already evaluated for this invocation. */
    resolvedDefaultOptions?: AgentExecutionOptionsBase<any>;
    /** @internal The agent's own tools, already resolved for this invocation. */
    resolvedAgentTools?: ToolsInput;
    /** @internal True when assembling tools for a resumed run so denied tools reach the action-time gate. */
    isResume?: boolean;
    /** Parent of the `agent:prepare-tools` span. Without it, tool assembly is not traced. */
    tracingContext?: TracingContext;
    /**
     * @internal Parent of the `agent:prepare-tools` span only. Unlike `tracingContext`, the built
     * tools do not keep it as their fallback context, so a span that ends before they run can be used.
     */
    prepareSpanParent?: AnySpan;
  }): Promise<Record<string, CoreTool>> {
    const requestContext = options.requestContext ?? new RequestContext();
    const defaultOptions = options.resolvedDefaultOptions ?? (await this.getDefaultOptions({ requestContext }));
    const {
      resolvedDefaultOptions: _resolvedDefaultOptions,
      resolvedMemory,
      resolvedModel,
      resolvedInputProcessors,
      processorMessages,
      ...executionOptions
    } = options;
    const mergedOptions = mergeAgentExecutionOptions(
      defaultOptions as Record<string, any>,
      { ...withDefinedToolHooks(executionOptions), requestContext } as Record<string, any>,
    ) as AgentExecutionOptions & typeof options;
    const optionMemory = (executionOptions as { memory?: AgentExecutionOptionsBase<any>['memory'] }).memory;
    const mergedMemory = mergedOptions.memory;
    const threadIdFromContext = requestContext.get(MASTRA_THREAD_ID_KEY) as string | undefined;
    const explicitThreadFromArgs = resolveThreadIdFromArgs({
      memory: optionMemory,
      threadId: options.threadId,
      overrideId: threadIdFromContext,
    });
    const defaultThreadFromArgs = resolveThreadIdFromArgs({
      memory: mergedMemory,
      overrideId: threadIdFromContext,
    });
    const resourceIdFromContext = requestContext.get(MASTRA_RESOURCE_ID_KEY) as string | undefined;

    return this.convertTools({
      toolsets: mergedOptions.toolsets,
      toolsetsMode: mergedOptions.toolsetsMode,
      clientTools: mergedOptions.clientTools,
      threadId: explicitThreadFromArgs?.id ?? defaultThreadFromArgs?.id,
      resourceId: resourceIdFromContext || options.resourceId || optionMemory?.resource || mergedMemory?.resource,
      runId: mergedOptions.runId,
      requestContext,
      resolvedMemory,
      resolvedModel,
      outputWriter: mergedOptions.outputWriter,
      memoryConfig: options.memoryConfig ?? mergedMemory?.options,
      autoResumeSuspendedTools: mergedOptions.autoResumeSuspendedTools,
      // Use the deep-merged delegation so default callbacks (e.g. messageFilter)
      // survive when callers pass a partial per-call delegation override.
      delegation: mergedOptions.delegation,
      hooks: mergedOptions.hooks,
      methodType: options.methodType ?? 'stream',
      pubsub: this.getPubSub() ?? defaultAgentThreadPubSub,
      agentId: options.agentId,
      agentName: options.agentName,
      inputProcessors: resolvedInputProcessors,
      ...(processorMessages !== undefined ? { processorMessages } : {}),
      toolSurfaceFenceOwnerId: options._toolSurfaceFenceOwnerId,
      registerToolSurfaceFence: options._toolSurfaceFenceOwnerId !== undefined,
      backgroundTaskEnabled: options.backgroundTaskEnabled,
      backgroundTaskPolicy: mergedOptions.backgroundTaskPolicy,
      model: options.model,
      runMessages: options.runMessages,
      isResume: options.isResume,
      resolvedAgentTools: options.resolvedAgentTools,
      tracingContext: options.tracingContext,
      prepareSpanParent: options.prepareSpanParent,
    });
  }

  /**
   * Assembles all tools from various sources into a unified CoreTool dictionary.
   * @internal
   */
  private async convertTools({
    toolsets,
    toolsetsMode,
    clientTools,
    threadId,
    resourceId,
    runId,
    requestContext,
    resolvedMemory,
    resolvedModel,
    outputWriter,
    methodType,
    memoryConfig,
    autoResumeSuspendedTools,
    delegation,
    pubsub,
    backgroundTaskEnabled,
    backgroundTaskPolicy,
    inputProcessors,
    processorMessages,
    agentId = this.id,
    agentName = this.name,
    hooks,
    isResume,
    toolSurfaceFenceOwnerId,
    registerToolSurfaceFence = true,
    model,
    runMessages,
    prepareSpanParent,
    resolvedAgentTools,
    ...rest
  }: {
    toolsets?: ToolsetsInput;
    toolsetsMode?: ToolsetsMode;
    clientTools?: ToolsInput;
    threadId?: string;
    resourceId?: string;
    runId?: string;
    requestContext: RequestContext;
    resolvedMemory?: ResolvedAgentMemory;
    resolvedModel?: MastraLanguageModel | MastraLegacyLanguageModel;
    outputWriter?: OutputWriter;
    methodType: AgentMethodType;
    memoryConfig?: MemoryConfigInternal;
    autoResumeSuspendedTools?: boolean;
    delegation?: DelegationConfig;
    pubsub?: PubSub;
    backgroundTaskEnabled?: boolean;
    backgroundTaskPolicy?: {
      allowToolDispatch: boolean;
      allowDelegationDispatch: boolean;
    };
    inputProcessors?: InputProcessorOrWorkflow[];
    /** Persisted messages available before input processors run on a resume. */
    processorMessages?: MastraDBMessage[];
    agentId?: string;
    agentName?: string;
    hooks?: ToolHooks;
    isResume?: boolean;
    toolSurfaceFenceOwnerId?: string;
    registerToolSurfaceFence?: boolean;
    model?: MastraLanguageModel | MastraLegacyLanguageModel;
    runMessages?: MastraDBMessage[];
    prepareSpanParent?: AnySpan;
    resolvedAgentTools?: ToolsInput;
  } & Partial<ObservabilityContext>): Promise<Record<string, CoreTool>> {
    const observabilityContext = resolveObservabilityContext(rest);
    // Callers pass the resolved execution model either as the fork's
    // `resolvedModel` or upstream's `model` (prepare-tools-step); coalesce so
    // provider-native placeholders respect per-call and Studio overrides.
    resolvedModel ??= model;
    let mastraProxy = undefined;
    const logger = this.logger;
    // Execution callers pass their already-resolved instance; standalone tool assembly resolves it once, at
    // first use, so the agent's `tools` function runs first and its context writes are seen.
    let memorySnapshot: Promise<MastraMemory | undefined> | undefined;
    const getAssemblyMemory = () =>
      (memorySnapshot ??= resolvedMemory ? Promise.resolve(resolvedMemory.value) : this.getMemory({ requestContext }));

    if (this.#mastra) {
      mastraProxy = createMastraProxy({ mastra: this.#mastra, logger });
    }

    // Resolve the effective model lazily, at most once per convertTools call, so every
    // tool source shares one snapshot. The fork's already-resolved execution model (or
    // upstream's per-call model) wins over the configured dynamic model.
    let modelSnapshot: Promise<MastraLanguageModel | MastraLegacyLanguageModel> | undefined;
    const getResolvedModel = () =>
      (modelSnapshot ??= Promise.resolve(resolvedModel ?? this.getModel({ requestContext })));

    const fenceOwnerId = toolSurfaceFenceOwnerId ?? randomUUID();
    const restoredToolSurfaceFence = registerToolSurfaceFence
      ? consumeToolSurfaceFenceRestore(requestContext, runId)
      : undefined;
    if (registerToolSurfaceFence && isResume) {
      const existingFence = claimToolSurfaceFence(requestContext, runId, fenceOwnerId);
      if (existingFence) {
        if (
          restoredToolSurfaceFence &&
          (restoredToolSurfaceFence.length !== existingFence.allowedNames.length ||
            restoredToolSurfaceFence.some(name => !existingFence.allowedNames.includes(name)))
        ) {
          throw new Error(
            `Cannot resume replacement tool surface for run ${runId ?? '<unknown>'}: the persisted and in-process tool ceilings disagree.`,
          );
        }
        return wrapToolsWithHooks(
          materializeToolSurfaceFence(existingFence) as Record<string, CoreTool>,
          this.resolveToolHooks(hooks),
          { agentId, agentName },
        );
      }
    } else if (registerToolSurfaceFence && readToolSurfaceFence(requestContext, runId)) {
      throw new Error(
        `Cannot start another execution for run ${runId ?? '<unknown>'}: its replacement tool surface is still active or suspended on this RequestContext.`,
      );
    }
    if (restoredToolSurfaceFence && toolsetsMode !== 'replace') {
      throw new Error(
        `Cannot reconstruct replacement tool surface for resumed run ${runId ?? '<unknown>'} without toolsetsMode "replace".`,
      );
    }
    const preservePermissionDeniedTools = Boolean(isResume || restoredToolSurfaceFence !== undefined);
    if (toolsetsMode === 'replace') {
      const toolsetTools = await this.listToolsets({
        runId,
        resourceId,
        threadId,
        requestContext,
        getMemory: getAssemblyMemory,
        resolvedModel,
        getModel: getResolvedModel,
        ...observabilityContext,
        mastraProxy,
        toolsets: toolsets ?? {},
        autoResumeSuspendedTools,
        backgroundTaskEnabled,
        agentId,
        agentName,
        preservePermissionDeniedTools,
      });
      let formattedTools = this.formatTools(toolsetTools);
      if (isHarnessChannelBoundTurn(requestContext)) {
        // Replacement suppresses AgentChannels tools, but their normalized
        // names remain reserved on a Harness-bound channel turn. Resolve only
        // that reservation set so a caller cannot reintroduce a direct-provider
        // channel tool through a replacement toolset and bypass the Harness
        // durable outbox and permission boundary.
        const channelTools = await this.listChannelTools({
          runId,
          resourceId,
          threadId,
          requestContext,
          memory: await getAssemblyMemory(),
          ...observabilityContext,
          mastraProxy,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          agentId,
          agentName,
        });
        const reservedChannelToolNames = new Set(Object.keys(channelTools));
        if (reservedChannelToolNames.size > 0) {
          stampChannelToolFence(requestContext, reservedChannelToolNames);
          enforceChannelToolFence(formattedTools, reservedChannelToolNames, logger);
        }
      }
      if (restoredToolSurfaceFence) {
        const missingRestoredTools = [...restoredToolSurfaceFence].filter(name => formattedTools[name] === undefined);
        if (missingRestoredTools.length > 0) {
          throw new Error(
            `Cannot reconstruct replacement tool implementations for resumed run ${runId ?? '<unknown>'}: ${missingRestoredTools.join(', ')}. Refusing to continue with a widened or incomplete tool surface.`,
          );
        }
        formattedTools = enforceToolSurfaceFence(
          formattedTools,
          createToolSurfaceFence(formattedTools, restoredToolSurfaceFence),
          logger,
        ) as typeof formattedTools;
      }
      formattedTools = wrapToolsWithHooks(formattedTools, this.resolveToolHooks(hooks), { agentId, agentName });
      const fence = registerToolSurfaceFence
        ? stampToolSurfaceFence(requestContext, runId, formattedTools, fenceOwnerId)
        : createToolSurfaceFence(formattedTools);
      return materializeToolSurfaceFence(fence) as Record<string, CoreTool>;
    }

    // The workspace follows the same rule: resolved at first use, where the sources resolved
    // it before, and shared by every later source of this assembly even if the request context
    // changes in between. The first call returns the getter's own promise.
    let workspaceSnapshot: Promise<AnyWorkspace | undefined> | undefined;
    const getAssemblyWorkspace = () => (workspaceSnapshot ??= this.getWorkspace({ requestContext }));

    // Tool sources resolve before the first model call; name the slow ones so a trace shows what held the run up.
    // Tracing must not fail or change tool assembly, which a durable cold rebuild depends on, so every call
    // into this span is guarded.
    let prepareSpan: AnySpan | undefined;
    try {
      prepareSpan = (prepareSpanParent ?? observabilityContext.tracingContext?.currentSpan)?.createChildSpan({
        type: SpanType.GENERIC,
        name: 'agent:prepare-tools',
      });
    } catch {
      // No span; assembly goes on.
    }
    const slowSourcesMs: Record<string, number> = {};
    let failedSource: string | undefined;
    const traced = async <T extends object>(source: string, list: () => Promise<T>): Promise<T> => {
      const startedAt = Date.now();
      try {
        return await list();
      } catch (error) {
        failedSource = source;
        throw error;
      } finally {
        const elapsed = Date.now() - startedAt;
        if (elapsed >= SLOW_TOOL_SOURCE_MS) slowSourcesMs[source] = elapsed;
      }
    };

    let allTools: Record<string, CoreTool>;
    try {
      const assignedTools = await traced('assigned', () =>
        this.listAssignedTools({
          runId,
          resourceId,
          threadId,
          requestContext,
          ...observabilityContext,
          mastraProxy,
          outputWriter,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          getModel: getResolvedModel,
          agentId,
          agentName,
          preservePermissionDeniedTools,
          getMemory: getAssemblyMemory,
          resolvedAgentTools,
        }),
      );

      const memoryTools = await traced('memory', () =>
        this.listMemoryTools({
          runId,
          resourceId,
          threadId,
          requestContext,
          ...observabilityContext,
          mastraProxy,
          memoryConfig,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          getModel: getResolvedModel,
          agentId,
          agentName,
          preservePermissionDeniedTools,
          getMemory: getAssemblyMemory,
        }),
      );

      const toolsetTools = await traced('toolsets', () =>
        this.listToolsets({
          runId,
          resourceId,
          threadId,
          requestContext,
          ...observabilityContext,
          mastraProxy,
          toolsets: toolsets!,
          outputWriter,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          getModel: getResolvedModel,
          agentId,
          agentName,
          preservePermissionDeniedTools,
          getMemory: getAssemblyMemory,
        }),
      );

      const clientSideTools = await traced('client', () =>
        this.listClientTools({
          runId,
          resourceId,
          threadId,
          requestContext,
          ...observabilityContext,
          mastraProxy,
          clientTools: clientTools!,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          getModel: getResolvedModel,
          agentId,
          agentName,
          preservePermissionDeniedTools,
          getMemory: getAssemblyMemory,
        }),
      );

      // Preserve `onOutput` and `toModelOutput` from server-declared execute-less
      // tools when the serialized client copy overwrites them below. Normal
      // server-executed tools never hand hooks to client-controlled input. Copy
      // instead of mutating so a future cache inside listClientTools cannot leak
      // hooks across requests.
      const serverDeclaredTools = { ...assignedTools, ...toolsetTools };
      for (const [name, clientSideTool] of Object.entries(clientSideTools)) {
        const serverTool = serverDeclaredTools[name];
        if (!serverTool || serverTool.execute) continue;
        const preserveOnOutput = !clientSideTool.onOutput && typeof serverTool.onOutput === 'function';
        const preserveToModelOutput = !clientSideTool.toModelOutput && typeof serverTool.toModelOutput === 'function';
        if (preserveOnOutput || preserveToModelOutput) {
          clientSideTools[name] = {
            ...clientSideTool,
            ...(preserveOnOutput ? { onOutput: serverTool.onOutput } : {}),
            ...(preserveToModelOutput ? { toModelOutput: serverTool.toModelOutput } : {}),
          };
        }
      }

      const agentTools = await traced('agents', () =>
        this.listAgentTools({
          runId,
          resourceId,
          threadId,
          requestContext,
          methodType,
          ...observabilityContext,
          autoResumeSuspendedTools,
          delegation,
          pubsub,
          backgroundTaskEnabled: backgroundTaskPolicy?.allowDelegationDispatch ?? backgroundTaskEnabled,
          getModel: getResolvedModel,
          agentId,
          agentName,
          preservePermissionDeniedTools,
          getMemory: getAssemblyMemory,
        }),
      );

      const workflowTools = await traced('workflows', () =>
        this.listWorkflowTools({
          runId,
          resourceId,
          threadId,
          requestContext,
          methodType,
          ...observabilityContext,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          getModel: getResolvedModel,
          agentId,
          agentName,
          preservePermissionDeniedTools,
          getMemory: getAssemblyMemory,
        }),
      );

      const workspaceTools = await traced('workspace', () =>
        this.listWorkspaceTools({
          runId,
          resourceId,
          threadId,
          requestContext,
          ...observabilityContext,
          mastraProxy,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          getModel: getResolvedModel,
          agentId,
          agentName,
          preservePermissionDeniedTools,
          getWorkspace: getAssemblyWorkspace,
        }),
      );

      const knowledgeTools = await traced('knowledge', () =>
        this.listKnowledgeTools({
          runId,
          resourceId,
          threadId,
          requestContext,
          ...observabilityContext,
          mastraProxy,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          getModel: getResolvedModel,
        }),
      );

      const configuredInputProcessors =
        inputProcessors ??
        (await traced('input-processor-config', () => this.listConfiguredInputProcessors(requestContext)));
      const hasOnDemandProcessor = hasOnDemandSkillDiscoveryProcessor(configuredInputProcessors);
      const hasSkillsProcessor = hasEagerSkillsProcessor(configuredInputProcessors);

      const skillTools = await traced('skills', () =>
        this.listSkillTools({
          runId,
          resourceId,
          threadId,
          requestContext,
          ...observabilityContext,
          mastraProxy,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          suppressEagerSkillTools: hasOnDemandProcessor && !hasSkillsProcessor,
          getModel: getResolvedModel,
          agentId,
          agentName,
          preservePermissionDeniedTools,
          getWorkspace: getAssemblyWorkspace,
        }),
      );

      const browserTools = await traced('browser', () =>
        this.listBrowserTools({
          runId,
          resourceId,
          threadId,
          requestContext,
          ...observabilityContext,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          getModel: getResolvedModel,
          agentId,
          agentName,
          preservePermissionDeniedTools,
          getWorkspace: getAssemblyWorkspace,
        }),
      );

      const requestResolvedTools = {
        ...assignedTools,
        ...memoryTools,
        ...toolsetTools,
        ...clientSideTools,
        ...agentTools,
        ...workflowTools,
        ...workspaceTools,
        ...knowledgeTools,
        ...skillTools,
        ...browserTools,
      };

      const inputProcessorLoadedTools = await traced('input-processors', () =>
        this.listInputProcessorLoadedTools({
          processors: configuredInputProcessors,
          messages: processorMessages,
          tools: requestResolvedTools,
          memoryConfig,
          runMessages,
          runId,
          resourceId,
          threadId,
          requestContext,
          ...observabilityContext,
          mastraProxy,
          outputWriter,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          getModel: getResolvedModel,
          agentId,
          agentName,
          preservePermissionDeniedTools,
          getWorkspace: getAssemblyWorkspace,
          getMemory: getAssemblyMemory,
        }),
      );

      allTools = {
        ...requestResolvedTools,
        ...inputProcessorLoadedTools,
      };
    } catch (error) {
      // Covers every tool source and the skill detection between them, so the span never stays open.
      try {
        prepareSpan?.error({
          error: error instanceof Error ? error : new Error(String(error)),
          endSpan: true,
          metadata: { ...(failedSource ? { failedSource } : {}), slowSourcesMs },
        });
      } catch {
        // The assembly's own error is what the caller gets.
      }
      throw error;
    }
    try {
      prepareSpan?.end({
        output: {
          toolCount: Object.keys(allTools).length,
          ...(Object.keys(slowSourcesMs).length > 0 ? { slowSourcesMs } : {}),
        },
      });
    } catch {
      // Ignored for the same reason as at creation.
    }

    const channelTools = isHarnessChannelBoundTurn(requestContext)
      ? await this.listChannelTools({
          runId,
          resourceId,
          threadId,
          requestContext,
          memory: await getAssemblyMemory(),
          ...observabilityContext,
          mastraProxy,
          autoResumeSuspendedTools,
          backgroundTaskEnabled,
          agentId,
          agentName,
        })
      : {};

    // §14.7: a turn admitted under an active harness ChannelBinding carries both the
    // harness slot and a resolved channel request-context. On such turns the legacy
    // AgentChannels direct-provider tools (e.g. add_reaction) post straight to the
    // platform, bypassing the harness durable outbox / permission / event-ordering
    // guarantees, so they MUST NOT reach the model. Omit them, and reserve their names
    // so NO other tool source (toolset / client / per-turn addTools / skill / …) can
    // re-expose the same name on this turn and spoof the fenced platform surface.
    const channelBoundTurn = isHarnessChannelBoundTurn(requestContext);
    const reservedChannelToolNames = channelBoundTurn ? new Set(Object.keys(channelTools)) : undefined;

    const rawToolNames = Object.keys(allTools);
    const formattedTools = this.formatTools(allTools);
    if (reservedChannelToolNames && reservedChannelToolNames.size > 0) {
      // Reservation runs on the FINAL normalized surface (post-formatTools), so a tool
      // whose name normalizes INTO a reserved channel-tool name is caught too. Stamp the
      // reserved set onto the per-call requestContext so the §14.7 INC-1b re-fence at the
      // dynamic processor-tool sites (Agent.__runProcessInputStep + the agentic-execution
      // loop) can catch a processor that re-introduces a reserved name AFTER assembly.
      stampChannelToolFence(requestContext, reservedChannelToolNames);
      enforceChannelToolFence(formattedTools, reservedChannelToolNames, logger);
    }
    const executionTools = wrapToolsWithHooks(formattedTools, this.resolveToolHooks(hooks), { agentId, agentName });
    recordRawToolNames(executionTools, rawToolNames);
    return executionTools;
  }

  /**
   * Returns the agent's statically-configured tool hooks, if any.
   *
   * @internal Used by dataset experiments to compose item-level tool mocks with
   * the user's configured `beforeToolCall`/`afterToolCall` hooks. Run-level hooks
   * override these via {@link resolveToolHooks}, so callers that need to preserve
   * the configured hooks must read and compose them explicitly.
   */
  getConfiguredToolHooks(): ToolHooks | undefined {
    return this.#hooks;
  }

  private resolveToolHooks(hooks?: ToolHooks): ToolHooks | undefined {
    const runHooks = definedToolHooks(hooks);
    if (!this.#hooks) return runHooks;
    if (!runHooks) return this.#hooks;

    return deepMerge(this.#hooks as Record<string, unknown>, runHooks as Record<string, unknown>) as ToolHooks;
  }

  /**
   * Formats and validates tool names to comply with naming restrictions.
   * @internal
   */
  private formatTools(tools: Record<string, CoreTool>): Record<string, CoreTool> {
    for (const key of Object.keys(tools)) {
      if (!tools[key]) continue;

      const canonicalName = formatToolName(key);
      if (canonicalName === key) continue;

      if (tools[canonicalName]) {
        const mastraError = new MastraError({
          id: 'AGENT_TOOL_NAME_COLLISION',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          details: {
            agentName: this.name,
            toolName: canonicalName,
          },
          text: `Two or more tools resolve to the same name "${canonicalName}". Please rename one of the tools to avoid this collision.`,
        });
        this.logger.trackException(mastraError);
        throw mastraError;
      }

      tools[canonicalName] = tools[key];
      delete tools[key];
    }

    return tools;
  }

  async #runScorers({
    messageList,
    runId,
    requestContext,
    structuredOutput,
    overrideScorers,
    threadId,
    resourceId,
    memory,
    ...observabilityContext
  }: {
    messageList: MessageList;
    runId: string;
    memory?: MastraMemory;
    requestContext: RequestContext;
    structuredOutput?: boolean;
    overrideScorers?:
      | MastraScorers
      | Record<string, { scorer: MastraScorer['name']; sampling?: ScoringSamplingConfig; filter?: ScoringFilter }>;
    threadId?: string;
    resourceId?: string;
  } & ObservabilityContext) {
    let scorers: Record<string, { scorer: MastraScorer; sampling?: ScoringSamplingConfig; filter?: ScoringFilter }> =
      {};
    try {
      scorers = overrideScorers
        ? this.resolveOverrideScorerReferences(overrideScorers)
        : await this.listScorers({ requestContext });
    } catch (e) {
      this.logger.warn('Failed to get scorers', { agent: this.name, error: e });
      return;
    }

    if (Object.keys(scorers || {}).length === 0) {
      return;
    }

    const scorerInput: ScorerRunInputForAgent = {
      inputMessages: messageList.getPersisted.input.db(),
      rememberedMessages: messageList.getPersisted.remembered.db(),
      systemMessages: messageList.getSystemMessages(),
      taggedSystemMessages: messageList.getPersisted.taggedSystemMessages,
    };

    let scorerOutput: ScorerRunOutputForAgent;
    try {
      // A resumed run knows the response messages pruned before it suspended by id only.
      scorerOutput = await messageList.getRunResponseMessages(createStoredMessageLoader(memory));
    } catch (e) {
      this.logger.warn('Failed to load run response messages for scorers', { agent: this.name, error: e });
      return;
    }

    for (const [_id, scorerObject] of Object.entries(scorers)) {
      runScorer({
        mastra: this.#mastra ?? this.#plainExecutionEngine?.ephemeralMastra,
        scorerId: scorerObject.scorer.id,
        scorerObject: scorerObject,
        runId,
        input: scorerInput,
        output: scorerOutput,
        requestContext,
        entity: {
          id: this.id,
          name: this.name,
        },
        source: 'LIVE',
        entityType: 'AGENT',
        structuredOutput: !!structuredOutput,
        threadId,
        resourceId,
        ...observabilityContext,
      });
    }
  }

  /**
   * Resolves scorer name references to actual scorer instances from Mastra.
   * @internal
   */
  private resolveOverrideScorerReferences(
    overrideScorers:
      | MastraScorers
      | Record<string, { scorer: MastraScorer['name']; sampling?: ScoringSamplingConfig; filter?: ScoringFilter }>,
  ) {
    const result: Record<string, { scorer: MastraScorer; sampling?: ScoringSamplingConfig; filter?: ScoringFilter }> =
      {};
    for (const [id, scorerObject] of Object.entries(overrideScorers)) {
      // If the scorer is a string (scorer name), we need to get the scorer from the mastra instance
      if (typeof scorerObject.scorer === 'string') {
        try {
          if (!this.#mastra) {
            throw new MastraError({
              id: 'AGENT_GENEREATE_SCORER_NOT_FOUND',
              domain: ErrorDomain.AGENT,
              category: ErrorCategory.USER,
              text: `Mastra not found when fetching scorer. Make sure to fetch agent from mastra.getAgent()`,
            });
          }

          const scorer = this.#mastra.getScorerById(scorerObject.scorer);
          result[id] = { scorer, sampling: scorerObject.sampling, filter: scorerObject.filter };
        } catch (error) {
          this.logger.warn('Failed to get scorer', { agent: this.name, scorer: scorerObject.scorer, error });
        }
      } else {
        result[id] = scorerObject;
      }
    }

    // Only throw if scorers were provided but none could be resolved
    if (Object.keys(result).length === 0 && Object.keys(overrideScorers).length > 0) {
      throw new MastraError({
        id: 'AGENT_GENEREATE_SCORER_NOT_FOUND',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `No scorers found in overrideScorers`,
      });
    }

    return result;
  }

  /**
   * Resolves and prepares model configurations for the LLM.
   * @internal
   */
  private async prepareModels(
    requestContext: RequestContext,
    resolvedSelection?: ResolvedModelSelection,
    resolvedModel?: {
      index: number;
      model: MastraLanguageModel | MastraLegacyLanguageModel;
    },
  ): Promise<Array<AgentModelManagerConfig>> {
    const selection =
      resolvedSelection ??
      (await this.resolveModelSelection(
        this.model as DynamicArgument<MastraModelConfig | ModelWithRetries[], TRequestContext> | ModelFallbacks,
        requestContext,
      ));

    if (!Array.isArray(selection)) {
      const resolvedModel = await this.resolveModelConfig(selection, requestContext);
      this.assertSupportsPreparedModels(resolvedModel);

      let headers: Record<string, string> | undefined;
      if (resolvedModel instanceof ModelRouterLanguageModel) {
        headers = (resolvedModel as any).config?.headers;
      }

      return [
        {
          id: 'main',
          model: resolvedModel,
          maxRetries: this.maxRetries ?? 0,
          maxRetriesConfigured: this.#maxRetriesConfigured,
          enabled: true,
          headers,
        },
      ];
    }

    const models = await Promise.all(
      selection.map(async (modelConfig, index) => {
        const model =
          resolvedModel?.index === index
            ? resolvedModel.model
            : await this.resolveModelConfig(modelConfig.model, requestContext);
        this.assertSupportsPreparedModels(model);

        const modelId = modelConfig.id || model.modelId;
        if (!modelId) {
          const mastraError = new MastraError({
            id: 'AGENT_PREPARE_MODELS_MISSING_MODEL_ID',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.USER,
            details: {
              agentName: this.name,
            },
            text: `[Agent:${this.name}] - Unable to determine model ID. Please provide an explicit ID in the model configuration.`,
          });
          this.logger.trackException(mastraError);
          throw mastraError;
        }

        // Extract headers from ModelRouterLanguageModel if available
        let routerHeaders: Record<string, string> | undefined;
        if (model instanceof ModelRouterLanguageModel) {
          routerHeaders = (model as any).config?.headers;
        }

        // Disabled entries are filtered out in getLLM(); skip resolving their dynamic
        // fields so a throwing or side-effecting resolver on an unused entry can't
        // break the whole fallback array.
        const isEnabled = modelConfig.enabled ?? true;
        const [resolvedModelSettings, resolvedProviderOptions, resolvedUserHeaders] = isEnabled
          ? await Promise.all([
              this.resolveFallbackDynamic(modelConfig.modelSettings, requestContext),
              this.resolveFallbackDynamic(modelConfig.providerOptions, requestContext),
              this.resolveFallbackDynamic(modelConfig.headers, requestContext),
            ])
          : [undefined, undefined, undefined];

        const mergedHeaders =
          routerHeaders || resolvedUserHeaders
            ? { ...(routerHeaders ?? {}), ...(resolvedUserHeaders ?? {}) }
            : undefined;

        return {
          id: modelId,
          generatedId: modelConfig.generatedId,
          model: model,
          maxRetries: modelConfig.maxRetries ?? 0,
          maxRetriesConfigured: modelConfig.maxRetriesConfigured,
          enabled: isEnabled,
          headers: mergedHeaders,
          modelSettings: resolvedModelSettings,
          providerOptions: resolvedProviderOptions,
        };
      }),
    );

    return models;
  }

  /** @internal */
  private async resolveFallbackDynamic<T>(
    value: DynamicArgument<T> | undefined,
    requestContext: RequestContext,
  ): Promise<T | undefined> {
    if (value === undefined) return undefined;
    return await resolveDynamicArgument(value, { requestContext, mastra: this.#mastra });
  }

  /**
   * Loads the agentic-loop workflow snapshot for resume, or throws an actionable error.
   * Used by resumeStream and resumeGenerate to fail fast at the agent boundary.
   */
  #throwIfRunAborted(runId: string) {
    if (agentThreadStreamRuntime.isPlainRunResumeFenced(runId, this.#runPubSub(runId))) {
      throw new MastraError({
        id: 'AGENT_RESUME_ABORTED_RUN',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" cannot resume aborted run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }
  }

  async #loadAgenticLoopSnapshotOrThrow({
    runId,
    method,
    workflowName = 'agentic-loop',
    waitForToolCallId,
    rowOwnership,
  }: {
    runId: string;
    method: string;
    workflowName?: string;
    waitForToolCallId?: string;
    rowOwnership?: {
      requestContext?: RequestContext;
      options?: AgenticLoopResumeOwnershipOptions;
    };
  }): Promise<{ resourceId: string | undefined; snapshot: WorkflowRunState }> {
    // Upstream (#27791): resuming a run that abortRunStream()/abortThreadStream() fenced fails fast.
    this.#throwIfRunAborted(runId);
    const effectiveMastra = this.#mastra ?? (await this.#getOrCreateEphemeralMastra());
    const workflowsStore = await effectiveMastra?.getStorage()?.getStore('workflows');
    let workflowRun: { resourceId?: unknown; snapshot?: unknown } | null | undefined;
    if (typeof workflowsStore?.getWorkflowRunById === 'function') {
      workflowRun = await workflowsStore.getWorkflowRunById({ workflowName, runId });
    }
    const workflowRunResourceId = typeof workflowRun?.resourceId === 'string' ? workflowRun.resourceId : undefined;
    // Storage rows carry either the parsed WorkflowRunState or its JSON string; only the parsed form is used here.
    const workflowRunSnapshot: WorkflowRunState | undefined =
      workflowRun?.snapshot && typeof workflowRun.snapshot === 'object'
        ? (workflowRun.snapshot as WorkflowRunState)
        : undefined;
    const workflowRunStatus = workflowRunSnapshot?.status;
    // Fork (PF-1875 fail-closed resume, PF-6640 sync): only `pending`/`paused` rows and an explicit
    // tool-call wait are polled. Upstream (#26688) also polls a `running` row; the fork does not,
    // because a `running` row is a started resume claim or an executing segment, never an
    // in-flight suspension, so it is refused below instead of waited on.
    const shouldPoll =
      !workflowRunSnapshot ||
      workflowRunStatus === 'pending' ||
      workflowRunStatus === 'paused' ||
      waitForToolCallId !== undefined;
    if (workflowRun && shouldPoll && rowOwnership) {
      // A pending/paused row may not yet contain the suspended-step metadata
      // needed for full snapshot verification. Its storage-owned resource id is
      // still sufficient to reject a foreign or unauthenticated caller before
      // entering the bounded snapshot poll. Ready suspended snapshots retain
      // the stronger embedded-vs-row integrity error precedence below.
      this.#assertAgenticLoopResumeOwnership({
        method,
        runId,
        runResourceId: workflowRunResourceId,
        requestContext: rowOwnership.requestContext,
        options: rowOwnership.options,
      });
    }
    // Upstream (#26688): a concurrent resume may claim the row (suspended -> pending), run it to
    // completion, and have it cleaned up while we poll.
    let claimedThenFinished = false;
    const existingSnapshot = shouldPoll
      ? await waitForSuspendedSnapshot(workflowsStore, workflowName, runId, {
          missingSnapshotGraceReads: 3,
          onClaimedRunFinished: () => {
            claimedThenFinished = true;
          },
          isReady: snapshot => {
            if (waitForToolCallId === undefined) return true;
            const { toolCalls, hasLabelConflict } = this.#getAgenticLoopSuspendedToolCalls(snapshot);
            return !hasLabelConflict && toolCalls.some(toolCall => toolCall.toolCallId === waitForToolCallId);
          },
        })
      : workflowRunSnapshot;

    // Upstream (#27617): an abort that lands while the snapshot loads fences the run; report it
    // before the fork reserves the thread, whose aborted reservation would fail less clearly.
    this.#throwIfRunAborted(runId);
    // The run was claimed by another resume while we waited, then finished and was cleaned up.
    if (claimedThenFinished) throw alreadyClaimedResumeError({ agentName: this.name, method, runId });

    if (!existingSnapshot) {
      const hasStorage = !!workflowsStore;
      throw new MastraError({
        id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text:
          `Agent "${this.name}" ${method}() could not find a suspended run for runId "${runId}". ` +
          (hasStorage
            ? `The run has already finished (for example, an earlier approval or resume already handled it), never suspended, or the runId is invalid. `
            : `No storage is configured on this Mastra instance, so workflow snapshots cannot be persisted. Register the agent on a Mastra instance with persistent storage (e.g. PostgreSQL, LibSQL). `) +
          `Ensure you are calling ${method}() only with a runId from a currently-suspended run.`,
        details: {
          runId,
          agentName: this.name,
          hasStorage,
        },
      });
    }
    const snapshotStatus = (existingSnapshot as { status?: unknown }).status;
    if (snapshotStatus !== 'suspended') {
      throw new MastraError({
        id: 'AGENT_RESUME_RUN_NOT_SUSPENDED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" ${method}() cannot resume runId "${runId}" because it is not suspended.`,
        details: {
          runId,
          agentName: this.name,
          status: typeof snapshotStatus === 'string' ? snapshotStatus : 'unknown',
        },
      });
    }

    return {
      resourceId: workflowRunResourceId,
      snapshot: existingSnapshot,
    };
  }

  #getResumeCallerResourceId(
    requestContext: RequestContext | undefined,
    options: AgenticLoopResumeOwnershipOptions | undefined,
    { trustMemoryResource = true }: { trustMemoryResource?: boolean } = {},
  ): string | undefined {
    const contextResourceId = requestContext?.get(MASTRA_RESOURCE_ID_KEY);
    if (typeof contextResourceId === 'string' && contextResourceId.length > 0) {
      return contextResourceId;
    }
    if (!trustMemoryResource) {
      return undefined;
    }
    const memoryResourceId = options?.memory?.resource;
    return typeof memoryResourceId === 'string' && memoryResourceId.length > 0 ? memoryResourceId : undefined;
  }

  #assertAgenticLoopResumeOwnership({
    method,
    runId,
    runResourceId,
    runThreadId,
    snapshot,
    requestContext,
    options,
  }: {
    method: string;
    runId: string;
    runResourceId?: string;
    runThreadId?: string;
    snapshot?: any;
    requestContext?: RequestContext;
    options?: AgenticLoopResumeOwnershipOptions;
  }): void {
    const hasFga = Boolean(this.#mastra?.getServer()?.fga);
    const callerResourceId = this.#getResumeCallerResourceId(requestContext, options, {
      trustMemoryResource: !hasFga,
    });
    const requestedThread = options?.memory?.thread;
    const memoryThreadId = typeof requestedThread === 'string' ? requestedThread : requestedThread?.id;
    const contextThreadId = requestContext?.get(MASTRA_THREAD_ID_KEY);
    const callerThreadId = typeof contextThreadId === 'string' ? contextThreadId : hasFga ? undefined : memoryThreadId;

    const runAgentId = snapshot ? this.#getAgenticLoopSnapshotAgentId(snapshot) : undefined;
    if (snapshot && runAgentId !== this.id) {
      throw new MastraError({
        id: 'AGENT_RESUME_AGENT_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" ${method}() cannot resume runId "${runId}" because it is not owned by this agent.`,
        details: {
          runId,
          agentName: this.name,
        },
      });
    }

    if (runResourceId && callerResourceId && runResourceId !== callerResourceId) {
      throw new MastraError({
        id: 'AGENT_RESUME_OWNER_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" ${method}() cannot resume runId "${runId}" from a different resource.`,
        details: {
          runId,
          agentName: this.name,
        },
      });
    }

    if (hasFga && runResourceId && !callerResourceId) {
      throw new MastraError({
        id: 'AGENT_RESUME_OWNER_UNVERIFIED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" ${method}() requires the matching resource id to resume runId "${runId}".`,
        details: {
          runId,
          agentName: this.name,
        },
      });
    }

    if (runThreadId && callerThreadId && callerThreadId !== runThreadId) {
      throw new MastraError({
        id: 'AGENT_RESUME_THREAD_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" ${method}() requires the matching thread id to resume runId "${runId}".`,
        details: {
          runId,
          agentName: this.name,
        },
      });
    }

    if (hasFga && runThreadId && !callerThreadId) {
      throw new MastraError({
        id: 'AGENT_RESUME_THREAD_UNVERIFIED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" ${method}() requires the matching thread id to resume runId "${runId}".`,
        details: {
          runId,
          agentName: this.name,
        },
      });
    }

    if (hasFga && !runResourceId) {
      throw new MastraError({
        id: 'AGENT_RESUME_PERSISTED_RUN_NO_OWNER',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" ${method}() cannot verify ownership for runId "${runId}" because the persisted run has no resource id.`,
        details: {
          runId,
          agentName: this.name,
        },
      });
    }
  }

  #getAgenticLoopSnapshotMemoryInfo(
    existingSnapshot: any,
  ): { threadId?: string; resourceId?: string } | null | undefined {
    const threadIds = new Set<string>();
    const resourceIds = new Set<string>();
    let foundMemoryInfo = false;
    for (const key in existingSnapshot?.context) {
      const step = existingSnapshot?.context[key];
      const payload = step?.status === 'suspended' ? step.suspendPayload : undefined;
      const isToolSuspension = Boolean(
        payload?.requireToolApproval || payload?.toolCallSuspended || payload?.toolName || payload?.toolCallId,
      );
      if (isToolSuspension) {
        const serializedMessageList = payload?.__streamState?.messageList;
        if (
          !serializedMessageList ||
          typeof serializedMessageList !== 'object' ||
          !Object.prototype.hasOwnProperty.call(serializedMessageList, 'memoryInfo')
        ) {
          // Durable agentic-loop snapshots don't embed `__streamState` in
          // suspend payloads; their thread/resource info lives on the
          // serialized workflow input's message-list state instead.
          const durableMessageListState = (existingSnapshot?.context as Record<string, any> | undefined)?.input
            ?.messageListState;
          if (
            durableMessageListState &&
            typeof durableMessageListState === 'object' &&
            Object.prototype.hasOwnProperty.call(durableMessageListState, 'memoryInfo')
          ) {
            foundMemoryInfo = true;
            const durableMemoryInfo = durableMessageListState.memoryInfo;
            if (durableMemoryInfo === null) continue;
            if (typeof durableMemoryInfo !== 'object') return null;
            if (typeof durableMemoryInfo.threadId === 'string' && durableMemoryInfo.threadId.length > 0) {
              threadIds.add(durableMemoryInfo.threadId);
            }
            if (typeof durableMemoryInfo.resourceId === 'string' && durableMemoryInfo.resourceId.length > 0) {
              resourceIds.add(durableMemoryInfo.resourceId);
            }
            continue;
          }
          return null;
        }
        foundMemoryInfo = true;
        const memoryInfo = serializedMessageList.memoryInfo;
        // MessageList serializes a deliberate no-memory run as null. The
        // property itself is the integrity evidence; only an absent or
        // malformed value means ownership metadata was lost.
        if (memoryInfo === null) continue;
        if (typeof memoryInfo !== 'object') return null;
        if (typeof memoryInfo.threadId === 'string' && memoryInfo.threadId.length > 0) {
          threadIds.add(memoryInfo.threadId);
        }
        if (typeof memoryInfo.resourceId === 'string' && memoryInfo.resourceId.length > 0) {
          resourceIds.add(memoryInfo.resourceId);
        }
      }
    }
    if (threadIds.size > 1 || resourceIds.size > 1) return null;
    if (!foundMemoryInfo) return undefined;
    return {
      threadId: [...threadIds][0],
      resourceId: [...resourceIds][0],
    };
  }

  #verifyAgenticLoopResumeSnapshot({
    method,
    runId,
    runResourceId,
    snapshot,
    requestContext,
    options,
  }: {
    method: string;
    runId: string;
    runResourceId?: string;
    snapshot: any;
    requestContext?: RequestContext;
    options?: AgenticLoopResumeOwnershipOptions;
  }): { threadId?: string; resourceId?: string } | undefined {
    const snapshotMemoryInfo = this.#getAgenticLoopSnapshotMemoryInfo(snapshot);
    if (snapshotMemoryInfo === null) {
      throw new MastraError({
        id: 'AGENT_RESUME_SNAPSHOT_OWNER_CONFLICT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `Agent "${this.name}" found conflicting persisted ownership for runId "${runId}".`,
        details: { runId, agentName: this.name },
      });
    }
    if (runResourceId && snapshotMemoryInfo?.resourceId && runResourceId !== snapshotMemoryInfo.resourceId) {
      throw new MastraError({
        id: 'AGENT_RESUME_SNAPSHOT_OWNER_CONFLICT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `Agent "${this.name}" found conflicting resource ownership for runId "${runId}".`,
        details: { runId, agentName: this.name },
      });
    }
    this.#assertAgenticLoopResumeOwnership({
      method,
      runId,
      runResourceId: runResourceId ?? snapshotMemoryInfo?.resourceId,
      runThreadId: snapshotMemoryInfo?.threadId,
      snapshot,
      requestContext,
      options,
    });
    this.#assertAgenticLoopResumeLabelIntegrity(snapshot, runId);
    return snapshotMemoryInfo;
  }

  #getAgenticLoopSnapshotAgentId(existingSnapshot: any): string | undefined {
    // Durable agentic-loop snapshots persist the owning agent id on the
    // serialized workflow input instead of in suspend payloads.
    const durableAgentId = (existingSnapshot?.context as Record<string, any> | undefined)?.input?.agentId;
    const agentIds = new Set<string>();
    for (const key in existingSnapshot?.context) {
      const step = existingSnapshot?.context[key];
      const payload = step?.status === 'suspended' ? step.suspendPayload : undefined;
      const isToolSuspension = Boolean(
        payload?.requireToolApproval || payload?.toolCallSuspended || payload?.toolName || payload?.toolCallId,
      );
      if (typeof payload?.__agentId === 'string') {
        agentIds.add(payload.__agentId);
      } else if (isToolSuspension) {
        if (typeof durableAgentId !== 'string') return undefined;
        agentIds.add(durableAgentId);
      }
    }
    if (agentIds.size === 1) return [...agentIds][0];
    if (agentIds.size === 0 && typeof durableAgentId === 'string') return durableAgentId;
    return undefined;
  }

  /** Exact stored version id the run was executing when it suspended, if any. */
  #getSnapshotAgentVersionId(existingSnapshot: WorkflowRunState | null | undefined): string | undefined {
    for (const key in existingSnapshot?.context) {
      const step = existingSnapshot?.context[key];
      if (step && step.status === 'suspended' && step.suspendPayload?.__agentVersionId) {
        return step.suspendPayload.__agentVersionId;
      }
    }
    return undefined;
  }

  #findResumeLabelForStep(existingSnapshot: any, stepId: string, persistedToolCallId?: unknown): string | undefined {
    if (typeof persistedToolCallId === 'string' && persistedToolCallId.length > 0) {
      const target = existingSnapshot?.resumeLabels?.[persistedToolCallId] as { stepId?: string } | undefined;
      return target?.stepId === stepId ? persistedToolCallId : undefined;
    }
    const matchingLabels = Object.entries(existingSnapshot?.resumeLabels ?? {}).filter(
      ([, target]) => (target as { stepId?: string } | undefined)?.stepId === stepId,
    );
    return matchingLabels.length === 1 ? matchingLabels[0]![0] : undefined;
  }

  #getAgenticLoopSuspendedToolCalls(existingSnapshot: any): {
    toolCalls: AgentRunToolCall[];
    hasLabelConflict: boolean;
  } {
    const toolCalls: AgentRunToolCall[] = [];
    let hasLabelConflict = false;

    const collectFromPayload = (payload: Record<string, any>, stepKey: string) => {
      if (payload.requireToolApproval) {
        const payloadToolCallId = payload.requireToolApproval.toolCallId;
        const envelopeToolCallId = payload.toolCallResume?.toolCallId;
        const resumeLabel = this.#findResumeLabelForStep(
          existingSnapshot,
          stepKey,
          payloadToolCallId ?? envelopeToolCallId,
        );
        if (
          !resumeLabel ||
          (payloadToolCallId && payloadToolCallId !== resumeLabel) ||
          (envelopeToolCallId && envelopeToolCallId !== resumeLabel)
        ) {
          hasLabelConflict = true;
          return;
        }
        toolCalls.push({
          toolCallId: resumeLabel,
          toolName: payload.requireToolApproval.toolName,
          args: payload.requireToolApproval.args,
          requiresApproval: true,
        });
      } else if (payload.type === 'approval' && payload.toolCallId) {
        // Durable tool-call step suspending a directly approval-gated tool.
        toolCalls.push({
          toolCallId: payload.toolCallId,
          toolName: payload.toolName,
          args: payload.args,
          requiresApproval: true,
        });
      } else if (payload.toolCallSuspended || payload.toolName || payload.toolCallId) {
        const envelopeToolCallId = payload.toolCallResume?.toolCallId;
        const resumeLabel = this.#findResumeLabelForStep(
          existingSnapshot,
          stepKey,
          payload.toolCallId ?? envelopeToolCallId,
        );
        if (
          !resumeLabel ||
          (payload.toolCallId && payload.toolCallId !== resumeLabel) ||
          (envelopeToolCallId && envelopeToolCallId !== resumeLabel)
        ) {
          hasLabelConflict = true;
          return;
        }
        toolCalls.push({
          toolCallId: resumeLabel,
          toolName: payload.toolName,
          requiresApproval: false,
          suspendPayload: payload.toolCallSuspended,
        });
      }
    };

    for (const key in existingSnapshot?.context) {
      const step = existingSnapshot?.context[key];
      if (step?.status !== 'suspended') continue;
      const payload = step.suspendPayload;
      if (!payload) continue;

      // A foreach step (e.g. parallel tool calls in the agentic loop) can park several
      // iterations at once, but its step-level suspendPayload only carries the first
      // suspended iteration. The full set lives in `__workflow_meta.foreachOutput`,
      // where each suspended entry keeps its own per-iteration payload — surface every
      // one of them so all pending tool calls are discoverable and resumable.
      const suspendedIterations = this.#getSuspendedForeachIterations(payload);
      if (suspendedIterations.length > 0) {
        for (const iteration of suspendedIterations) {
          collectFromPayload(iteration.suspendPayload, key);
        }
      } else {
        collectFromPayload(payload, key);
      }
    }
    return { toolCalls, hasLabelConflict };
  }

  /**
   * Upstream #22413 reconciled with the fork's bounded durable poll (PF-2011):
   * a targeted resume whose parent `agentic-loop` row is already settled
   * `suspended` on a different tool call is a genuine stale target unless the
   * nested execution row still carries the target suspension or is still
   * progressing. Only a proven-stale target skips the bounded poll, so the
   * sequential-approval race (the nested row persists first) keeps waiting.
   */
  async #isSettledStaleToolCallTarget(runId: string, parentSnapshot: unknown, toolCallId: string): Promise<boolean> {
    if ((parentSnapshot as { status?: unknown } | undefined)?.status !== 'suspended') return false;
    if (this.#getAgenticLoopSuspendedToolCalls(parentSnapshot).toolCalls.length === 0) return false;
    return (await this.#mayStillSuspendOnToolCall(runId, toolCallId)) === false;
  }

  /**
   * Whether the run's nested execution row carries a suspension on `toolCallId`, or is still progressing, so the
   * parent row resume reads may yet get it. `undefined` when there is no workflows store to ask.
   */
  async #mayStillSuspendOnToolCall(runId: string, toolCallId: string): Promise<boolean | undefined> {
    const effectiveMastra = this.#mastra ?? (await this.#getOrCreateEphemeralMastra());
    const workflowsStore = await effectiveMastra?.getStorage()?.getStore('workflows');
    if (!workflowsStore) return undefined;
    for (const workflowName of ['executionWorkflow', DurableStepIds.AGENTIC_EXECUTION]) {
      const nested = await workflowsStore.loadWorkflowSnapshot({ workflowName, runId });
      if (!nested) continue;
      if (RESUME_SNAPSHOT_WAIT_STATUSES.has(nested.status)) return true;
      if (
        this.#getAgenticLoopSuspendedToolCalls(nested).toolCalls.some(toolCall => toolCall.toolCallId === toolCallId)
      ) {
        return true;
      }
    }
    return false;
  }

  #getSuspendedForeachIterations(
    payload: Record<string, any>,
  ): { status: 'suspended'; suspendPayload: Record<string, any> }[] {
    // The default engine persists foreach aggregation as an array; the evented
    // engine persists it as an object keyed by iteration index.
    const foreachOutput = payload.__workflow_meta?.foreachOutput;
    const entries = Array.isArray(foreachOutput)
      ? foreachOutput
      : foreachOutput && typeof foreachOutput === 'object'
        ? Object.values(foreachOutput)
        : [];
    return entries.filter(
      (entry: any): entry is { status: 'suspended'; suspendPayload: Record<string, any> } =>
        entry?.status === 'suspended' && !!entry.suspendPayload,
    );
  }

  #assertAgenticLoopResumeLabelIntegrity(snapshot: any, runId: string): AgentRunToolCall[] {
    const { toolCalls, hasLabelConflict } = this.#getAgenticLoopSuspendedToolCalls(snapshot);
    if (hasLabelConflict) {
      throw new MastraError({
        id: 'AGENT_RESUME_LABEL_CONFLICT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `Agent "${this.name}" found conflicting persisted resume labels for runId "${runId}".`,
        details: { runId, agentName: this.name },
      });
    }
    return toolCalls;
  }

  /**
   * `timedOut` marks a wait for the target's suspension that ran out while the run may still suspend on it, so callers
   * can retry it instead of treating the tool call as answered (upstream #29618).
   */
  #assertAgenticLoopSuspendedToolCall(
    snapshot: any,
    runId: string,
    requestedToolCallId?: string,
    timedOut = false,
  ): void {
    const toolCalls = this.#assertAgenticLoopResumeLabelIntegrity(snapshot, runId);
    if (requestedToolCallId !== undefined) {
      const matchingCalls = toolCalls.filter(toolCall => toolCall.toolCallId === requestedToolCallId);
      if (matchingCalls.length !== 1) {
        throw new MastraError({
          id: 'AGENT_RESUME_TOOL_CALL_NOT_SUSPENDED',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `Agent "${this.name}" cannot resume tool call "${requestedToolCallId}" because it is not suspended.`,
          details: {
            runId,
            agentName: this.name,
            toolCallId: requestedToolCallId,
            ...(timedOut && matchingCalls.length === 0 ? { timedOut } : {}),
          },
        });
      }
    } else if (toolCalls.length > 1) {
      throw new MastraError({
        id: 'AGENT_RESUME_AMBIGUOUS_TOOL_CALL',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" requires an exact toolCallId to resume runId "${runId}".`,
        details: { runId, agentName: this.name },
      });
    }
  }

  /**
   * Load edited approval arguments from the private suspended agentic-loop
   * snapshot. Recalled transcript metadata may intentionally redact these
   * fields, so this helper is only called by the cold auto-resume path after
   * the tool-call step has authenticated that recovery is necessary.
   * @internal
   */
  async __getAgenticLoopEditedApprovalResume(
    request: Parameters<AgenticLoopEditedApprovalResumeLoader>[0],
  ): Promise<Awaited<ReturnType<AgenticLoopEditedApprovalResumeLoader>>> {
    const memory =
      request.threadId !== undefined || request.resourceId !== undefined
        ? {
            ...(request.threadId !== undefined ? { thread: request.threadId } : {}),
            ...(request.resourceId !== undefined ? { resource: request.resourceId } : {}),
          }
        : undefined;

    await this.requireAgentExecutionFGA({
      requestContext: request.requestContext,
      memory,
      runId: request.runId,
      actor: request.actor,
    });

    const { resourceId: runResourceId, snapshot } = await this.#loadAgenticLoopSnapshotOrThrow({
      runId: request.runId,
      method: 'editedApprovalResume',
      waitForToolCallId: request.toolCallId,
      rowOwnership: {
        requestContext: request.requestContext,
        options: { memory },
      },
    });

    this.#verifyAgenticLoopResumeSnapshot({
      method: 'editedApprovalResume',
      runId: request.runId,
      runResourceId,
      snapshot,
      requestContext: request.requestContext,
      options: { memory },
    });
    this.#assertAgenticLoopSuspendedToolCall(snapshot, request.runId, request.toolCallId);

    const snapshotForScan = snapshot as any;
    const matches: {
      approvedArgs: Record<string, unknown>;
      approvalInputIdentityDigest: string;
    }[] = [];
    for (const stepKey in snapshotForScan?.context) {
      const step = snapshotForScan?.context[stepKey];
      if (step?.status !== 'suspended' || !step.suspendPayload) continue;

      const foreachIterations = this.#getSuspendedForeachIterations(step.suspendPayload);
      const payloads =
        foreachIterations.length > 0
          ? foreachIterations.map(iteration => iteration.suspendPayload)
          : [step.suspendPayload];
      for (const payload of payloads) {
        const toolCallResume = payload?.toolCallResume;
        if (!toolCallResume || typeof toolCallResume !== 'object' || Array.isArray(toolCallResume)) continue;
        if (
          toolCallResume.type !== 'suspension' ||
          toolCallResume.identityDigest !== request.identityDigest ||
          toolCallResume.originRunId !== request.originRunId ||
          toolCallResume.toolCallId !== request.toolCallId ||
          toolCallResume.toolName !== request.toolName ||
          !Object.hasOwn(toolCallResume, 'approvedArgs') ||
          !Object.hasOwn(toolCallResume, 'approvalInputIdentityDigest') ||
          typeof toolCallResume.approvalInputIdentityDigest !== 'string'
        ) {
          continue;
        }

        matches.push({
          approvedArgs: structuredClone(toolCallResume.approvedArgs) as Record<string, unknown>,
          approvalInputIdentityDigest: toolCallResume.approvalInputIdentityDigest,
        });
      }
    }

    return matches.length === 1 ? matches[0] : undefined;
  }

  #getAgenticLoopSnapshotToolSurfaceFence(existingSnapshot: any): readonly string[] | undefined {
    for (const key in existingSnapshot?.context) {
      const step = existingSnapshot?.context[key];
      for (const candidate of [step?.payload, step?.output]) {
        const allowedNames = candidate?.toolSurfaceFence;
        if (Array.isArray(allowedNames) && allowedNames.every(name => typeof name === 'string')) {
          return Object.freeze([...allowedNames]);
        }
      }
    }
    return undefined;
  }

  #withSnapshotThreadTarget<T extends { memory?: AgentExecutionOptionsBase<any>['memory'] }>(
    options: T | undefined,
    snapshotMemoryInfo: { threadId?: string; resourceId?: string } | undefined,
  ): T | undefined {
    if (!snapshotMemoryInfo?.threadId && !snapshotMemoryInfo?.resourceId) return options;

    const memory = options?.memory as ({ resource?: string; thread?: unknown } & Record<string, unknown>) | undefined;
    const memoryPatch: Record<string, unknown> = {};
    if (!memory?.resource && snapshotMemoryInfo.resourceId) memoryPatch.resource = snapshotMemoryInfo.resourceId;
    if (!memory?.thread && snapshotMemoryInfo.threadId) memoryPatch.thread = snapshotMemoryInfo.threadId;
    if (Object.keys(memoryPatch).length === 0) return options;

    return {
      ...(options ?? ({} as T)),
      memory: {
        ...(memory && typeof memory === 'object' ? memory : {}),
        ...memoryPatch,
      },
    } as T;
  }

  #getSnapshotMemoryInfo(existingSnapshot: any): AgentSnapshotMemoryInfo | null | undefined {
    return this.#getAgenticLoopSnapshotMemoryInfo(existingSnapshot);
  }

  /** The check below, for a durable resume to run before it publishes or starts anything. */
  protected __validateToolResumeData(args: {
    snapshot: WorkflowRunState;
    toolCallId: string | undefined;
    resumeData: unknown;
    requestContext: RequestContext | undefined;
    executableTools?: Record<string, unknown>;
    runId: string;
    method: string;
  }): Promise<void> {
    return this.#validateToolResumeData(args);
  }

  /**
   * Rejects resume data that fails the suspended tool's `resumeSchema` while the run is
   * still suspended. Otherwise the tool-call step hands the validation error to the model,
   * the run finishes and the caller can never resume it with corrected data.
   */
  async #validateToolResumeData({
    snapshot,
    toolCallId,
    resumeData,
    requestContext,
    toolsets,
    clientTools,
    executableTools,
    runId,
    method,
  }: {
    snapshot: WorkflowRunState;
    toolCallId: string | undefined;
    resumeData: unknown;
    requestContext: RequestContext | undefined;
    toolsets?: Record<string, Record<string, unknown>>;
    clientTools?: Record<string, unknown>;
    executableTools?: Record<string, unknown>;
    runId: string;
    method: string;
  }): Promise<void> {
    // A run pinned to a stored version resolves that version's tools later; the current
    // agent's schema may differ, so leave validation to the tool-call step.
    if (this.#getSnapshotAgentVersionId(snapshot)) return;

    // Without a toolCallId the target is only certain when exactly one call is suspended.
    const suspended = this.#getAgenticLoopSuspendedToolCalls(snapshot).toolCalls;
    const target =
      toolCallId !== undefined
        ? suspended.find(call => call.toolCallId === toolCallId)
        : suspended.length === 1
          ? suspended[0]
          : undefined;
    if (!target?.toolName || target.requiresApproval) return;

    let tool: any = executableTools?.[target.toolName];
    if (!executableTools) {
      const assigned = (await this.listTools({ requestContext, resolveWebSearch: false })) as Record<string, any>;
      const tools: Record<string, any> = {
        ...assigned,
        ...Object.assign({}, ...Object.values(toolsets ?? {})),
        ...clientTools,
      };
      tool = tools[target.toolName] ?? Object.values(tools).find(t => t?.id === target.toolName);
    }
    // Tools resolved elsewhere (workspace, processors) keep the tool-call step's validation.
    if (!tool?.resumeSchema) return;
    if (jsonSchemaValidatorLoading()) await jsonSchemaValidatorReady();
    const validation = validateToolInput(tool.resumeSchema, resumeData, target.toolName);
    if (!validation.error) return;

    throw new MastraError({
      id: 'AGENT_RESUME_INVALID_DATA',
      domain: ErrorDomain.AGENT,
      category: ErrorCategory.USER,
      text: `Agent "${this.name}" ${method}() received resume data that does not match the resumeSchema of tool "${target.toolName}". The run is still suspended. ${validation.error.message}`,
      details: { agentName: this.name, method, runId, toolName: target.toolName, toolCallId: target.toolCallId ?? '' },
    });
  }

  /**
   * Claims a suspended agentic-loop run for one resume before the resumed loop starts, so
   * concurrent approvals/resumes of the same run (double clicks, client retries, two tabs)
   * cannot both execute the suspended tool. Losers throw `AGENT_RESUME_ALREADY_CLAIMED`.
   *
   * Stores that support atomic updates get compare-and-set transitions that hold across
   * processes, and the resumed run starts from the claimed snapshot. Other stores only get an
   * in-process guard. The `agentic-loop` row moves:
   *
   * - claimed while still `suspended`, by advancing its lifecycle resume attempt (fork lineage
   *   CAS) and stamping `resumeClaimedAt`.
   * - `suspended -> running` in `claim.start()`, right before the resumed run executes. Only one
   *   caller can make this move, so only one resume executes the tool.
   * - back to an unclaimed `suspended` in `claim.release()` when the resume fails before the run executes.
   *
   * A claim left unstarted by a process that died before starting or releasing it is abandoned.
   * Once it is older than `AGENT_RESUME_CLAIM_STALE_MS`, a later resume hands the suspension back
   * and claims it again. A live claimant that loses the suspension this way fails in `start()`.
   *
   * Fork (PF-6640 sync): upstream #27791 also holds the claim as a run-ownership lease and lets a
   * later resume take over a `running` claim whose lease lapsed (re-running the in-flight tool).
   * That takeover is not adopted: the fork's PF-4389 lineage claim never passes through `pending`,
   * `start()` clears the claim stamp, and a stranded `running` lineage is recovered only through
   * the fork's fenced restart path (PF-6181), never by a second resume. A `running` claim is
   * therefore never taken over here, as upstream does on stores without run fencing.
   *
   * `claim.release()` is idempotent. The loop calls it when the resumed run ends; resume methods
   * also call it on any failure before or after handing the claim to the loop. It hands the
   * suspension back to later callers only if the resumed run never started executing.
   */
  async #claimSuspendedAgenticLoopRun({
    snapshot,
    runId,
    toolCallId,
    resumeData,
    recoverClaimedAt,
    method,
  }: {
    resumeData: unknown;
    recoverClaimedAt?: number;
    snapshot: WorkflowRunState;
    runId: string;
    toolCallId: string | undefined;
    method: string;
  }): Promise<AgentLoopResumeClaim> {
    const throwAlreadyClaimed = (): never => {
      throw alreadyClaimedResumeError({ agentName: this.name, method, runId, toolCallId });
    };

    const effectiveMastra = this.#mastra ?? (await this.#getOrCreateEphemeralMastra());
    const workflowsStore = await effectiveMastra?.getStorage()?.getStore('workflows');
    // The run may have been aborted while the snapshot was loading or validating; recheck with no await before claiming.
    this.#throwIfRunAborted(runId);

    if (!workflowsStore?.supportsConcurrentUpdates()) {
      if (workflowsStore) {
        this.logger.warn(
          `[Agent:${this.name}] - The configured workflow storage does not support concurrent updates, so concurrent ${method}() calls for run ${runId} are only de-duplicated within this process. Resumes arriving at other processes may execute the suspended tool more than once.`,
        );
      }
      if (inFlightUnclaimedResumes.has(runId)) throwAlreadyClaimed();
      inFlightUnclaimedResumes.add(runId);
      return {
        release: async () => {
          inFlightUnclaimedResumes.delete(runId);
        },
      };
    }

    // Fork (PF-4389 lineage): the claim never leaves `suspended` through `pending`, which the
    // fork reserves for a freshly admitted lineage. Claiming advances the suspension's
    // `lifecycleResumeAttempt` under a compare-and-set on its execution generation and attempt,
    // so exactly one caller wins and every later caller (or a stale claimant) loses its CAS:
    //
    // - claim: `suspended@N -> suspended@N+1`, stamped with `resumeClaimedAt`.
    // - start(): `suspended@N+1 -> running@N+1`. Only one caller can make this move, so only one
    //   resume executes the tool. The resumed run then restores attempt N+1 from the claimed
    //   snapshot (attempt N), so its fenced writes match the durable lineage.
    // - release() (resume failed before executing): back to `suspended@N+1` with the claim stamp
    //   cleared; the next resume claims N+2. A consumed attempt number is never reused.
    //
    // A fresh `resumeClaimedAt` on the suspension means another resume holds it. One older than
    // `AGENT_RESUME_CLAIM_STALE_MS` was abandoned before starting and is taken over by claiming
    // the current attempt; the abandoned claimant then fails in `start()`.
    const executionGeneration = snapshot.executionGeneration;
    const lineageGuard = (attempt: number) => ({
      ...(executionGeneration ? { expectedExecutionGeneration: executionGeneration } : {}),
      expectedLifecycleResumeAttempt: attempt,
    });
    const claimedAt = Date.now();
    const claimFrom = (attempt: number) =>
      workflowsStore.updateWorkflowState({
        workflowName: AGENTIC_LOOP_WORKFLOW_ID,
        runId,
        opts: {
          status: 'suspended',
          expectedStatus: 'suspended',
          ...lineageGuard(attempt),
          lifecycleResumeAttempt: attempt + 1,
          resumeClaimedAt: claimedAt,
          resumeClaimIntent: { claimedAt, toolCallId, resumeData },
        },
      });
    const isFreshClaim = (state: WorkflowRunState | null | undefined) =>
      typeof state?.resumeClaimedAt === 'number' && Date.now() - state.resumeClaimedAt < AGENT_RESUME_CLAIM_STALE_MS;

    if (recoverClaimedAt !== undefined && recoverClaimedAt !== snapshot.resumeClaimedAt) throwAlreadyClaimed();
    if (isFreshClaim(snapshot)) throwAlreadyClaimed();
    let claimedFromAttempt = snapshot.lifecycleResumeAttempt ?? 0;
    let claimed = await claimFrom(claimedFromAttempt);
    if (!claimed) {
      const current = await workflowsStore.loadWorkflowSnapshot({ workflowName: AGENTIC_LOOP_WORKFLOW_ID, runId });
      const abandoned =
        current?.status === 'suspended' &&
        (recoverClaimedAt === undefined || current.resumeClaimedAt === recoverClaimedAt) &&
        current.timestamp === snapshot.timestamp &&
        current.executionGeneration === executionGeneration &&
        typeof current.resumeClaimedAt === 'number' &&
        !isFreshClaim(current);
      if (!abandoned) throwAlreadyClaimed();

      this.logger.warn(
        `[Agent:${this.name}] - Taking over resume claim for run ${runId} that was not started within ${AGENT_RESUME_CLAIM_STALE_MS}ms.`,
      );
      claimedFromAttempt = current!.lifecycleResumeAttempt ?? 0;
      claimed = await claimFrom(claimedFromAttempt);
      if (!claimed) throwAlreadyClaimed();
    }

    const claimedAttempt = claimedFromAttempt + 1;
    let claimStatus: 'suspended' | 'running' = 'suspended';
    let started = false;
    let released = false;
    const release = async () => {
      if (started || released) return;
      released = true;
      try {
        // The attempt CAS skips this when a later resume took the claim over.
        await workflowsStore.updateWorkflowState({
          workflowName: AGENTIC_LOOP_WORKFLOW_ID,
          runId,
          opts: {
            status: 'suspended',
            expectedStatus: claimStatus,
            ...lineageGuard(claimedAttempt),
            resumeClaimedAt: undefined,
          },
        });
      } catch (error) {
        this.logger.warn(`[Agent ${this.name}] Failed to release resume claim for run ${runId}`, { error });
      }
    };

    // Another resume can claim, run, and re-suspend the run between the validation read and this
    // claim. Every suspend persist rewrites the snapshot timestamp, so a different timestamp means
    // this caller claimed a newer suspension than the one it validated.
    if (claimed!.timestamp !== snapshot.timestamp) {
      await release();
      throwAlreadyClaimed();
    }

    return {
      // The resumed run restores `claimedAttempt` from this snapshot's attempt.
      snapshot: { ...snapshot, lifecycleResumeAttempt: claimedFromAttempt },
      start: async () => {
        const running = await workflowsStore.updateWorkflowState({
          workflowName: AGENTIC_LOOP_WORKFLOW_ID,
          runId,
          // Clear the stamp: a later suspension of this run must not read as claimed.
          opts: {
            status: 'running',
            expectedStatus: 'suspended',
            ...lineageGuard(claimedAttempt),
            resumeClaimedAt: undefined,
          },
        });
        if (!running) {
          // A later resume took this claim over as abandoned; it owns the suspension now.
          released = true;
          throwAlreadyClaimed();
        }
        claimStatus = 'running';
      },
      onExecutionStarted: () => {
        started = true;
      },
      release,
    };
  }

  #getSuspendedToolInfo(
    existingSnapshot: WorkflowRunState | null | undefined,
    targetToolCallId?: string,
  ): { toolCallId?: string; toolName?: string } | undefined {
    const suspendedToolCalls = this.#getAgenticLoopSuspendedToolCalls(existingSnapshot).toolCalls;
    // Several tool calls can be parked at once. Never label an explicitly targeted
    // resume with a sibling if this snapshot predates the target's persistence.
    const info =
      targetToolCallId !== undefined
        ? (suspendedToolCalls.find(toolCall => toolCall.toolCallId === targetToolCallId) ?? {
            toolCallId: targetToolCallId,
            toolName: undefined,
          })
        : suspendedToolCalls[0];
    return info ? { toolCallId: info.toolCallId, toolName: info.toolName } : undefined;
  }

  /**
   * Rehydrate the exact persisted conversation behind a suspended tool call.
   * Tool-discovery processors need this before `processInputStep` exists on a
   * cold approval resume, otherwise context-backed loaded executors disappear.
   */
  #getResumeProcessorMessages(
    existingSnapshot: WorkflowRunState | null | undefined,
    targetToolCallId?: string,
  ): MastraDBMessage[] | undefined {
    const suspendedCalls = this.#getAgenticLoopSuspendedToolCalls(existingSnapshot).toolCalls;
    const resolvedToolCallId =
      targetToolCallId ?? (suspendedCalls.length === 1 ? suspendedCalls[0]?.toolCallId : undefined);
    if (!resolvedToolCallId) return undefined;

    const serializedMessageLists: unknown[] = [];
    for (const stepKey in existingSnapshot?.context) {
      const step = existingSnapshot?.context[stepKey];
      if (step?.status !== 'suspended' || !step.suspendPayload) continue;
      const suspendedIterations = this.#getSuspendedForeachIterations(step.suspendPayload);
      const payloads =
        suspendedIterations.length > 0
          ? suspendedIterations.map(iteration => iteration.suspendPayload)
          : [step.suspendPayload];

      for (const payload of payloads) {
        const persistedToolCallId =
          payload.requireToolApproval?.toolCallId ?? payload.toolCallId ?? payload.toolCallResume?.toolCallId;
        const resumeLabel = this.#findResumeLabelForStep(existingSnapshot, stepKey, persistedToolCallId);
        if (resumeLabel !== resolvedToolCallId) continue;
        serializedMessageLists.push(
          payload.__streamState?.messageList ?? step.suspendPayload.__streamState?.messageList,
        );
      }
    }

    if (
      serializedMessageLists.length !== 1 ||
      !serializedMessageLists[0] ||
      typeof serializedMessageLists[0] !== 'object'
    ) {
      throw new MastraError({
        id: 'AGENT_RESUME_PROCESSOR_MESSAGES_INVALID',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `Agent "${this.name}" could not reconstruct one persisted message state for suspended tool call "${resolvedToolCallId}".`,
        details: { agentName: this.name, toolCallId: resolvedToolCallId },
      });
    }

    const serialized = serializedMessageLists[0] as SerializedMessageListState;
    try {
      return new MessageList({
        threadId: serialized.memoryInfo?.threadId,
        resourceId: serialized.memoryInfo?.resourceId,
      })
        .deserialize(serialized)
        .get.all.db();
    } catch (cause) {
      throw new MastraError(
        {
          id: 'AGENT_RESUME_PROCESSOR_MESSAGES_INVALID',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.SYSTEM,
          text: `Agent "${this.name}" could not deserialize persisted messages for suspended tool call "${resolvedToolCallId}".`,
          details: { agentName: this.name, toolCallId: resolvedToolCallId },
        },
        cause,
      );
    }
  }

  /**
   * The scopes a suspended network run held. Its run-scoped request context (persisted with the
   * network workflow snapshot) carries the non-identity scopes; its input carries the thread and
   * resource. Returns undefined when no snapshot is stored.
   */
  async #getNetworkSnapshotScopes(runId: string): Promise<AgentScopesSnapshot | undefined> {
    const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
    const snapshot = await workflowsStore?.loadWorkflowSnapshot({ workflowName: 'agent-loop-main-workflow', runId });
    if (!snapshot) return undefined;
    const scopes = readPersistedRunScopes(snapshot.requestContext?.[MASTRA_SCOPES_KEY], {
      text: `Agent "${this.name}" resume(${runId}): persisted network run scopes are malformed; expected an array of strings.`,
      details: { agentName: this.name, runId },
    });
    const input = snapshot.context?.input as { threadId?: string; threadResourceId?: string } | undefined;
    return {
      resourceId: input?.threadResourceId,
      threadId: input?.threadId,
      // `network()` records the run's scope set unconditionally ([] included), so a recorded
      // empty set is authoritative: a resume may not add scopes. An ABSENT key marks a run
      // suspended before the scopes upgrade — it adopts the supplied scopes, the same trust
      // posture as a fresh run (identity stays pinned by the snapshot's resource/thread above).
      scopes: Array.isArray(scopes) ? scopes : undefined,
    };
  }

  /**
   * Resolves a run's scopes (see `resolveAgentScopes`) and returns the options the run
   * executes with. When scopes carry `resource:`/`thread:`, `memory` is set from them so
   * every downstream reader sees the same identity. When the run has scopes, the options
   * carry a run-scoped copy of the request context (`deriveAgentRunRequestContext`); the
   * caller's context is never modified. Options without scopes are returned unchanged.
   */
  async #resolveRunScopes<T extends { requestContext?: RequestContext; memory?: AgentMemoryOption }>(
    options: T,
    {
      callScopes,
      defaultScopes,
      existingSnapshot,
      snapshot,
    }: {
      callScopes?: string[];
      defaultScopes?: string[];
      existingSnapshot?: WorkflowRunState | null;
      snapshot?: AgentScopesSnapshot;
    },
  ): Promise<{ options: T; resolved: ResolvedAgentScopes }> {
    const requestContext = options.requestContext ?? new RequestContext();
    const snapshotMemoryInfo = this.#getSnapshotMemoryInfo(existingSnapshot);
    const resumeSnapshot =
      snapshot ??
      (existingSnapshot
        ? {
            resourceId: snapshotMemoryInfo?.resourceId,
            threadId: snapshotMemoryInfo?.threadId,
            // Suspensions persist their scope set unconditionally ([] included), so a recorded
            // empty set is authoritative: a resume may not add scopes. An ABSENT set marks a
            // run suspended before the scopes upgrade — it adopts the supplied scopes, the
            // same trust posture as a fresh run (identity is still pinned by the snapshot's
            // resource/thread above).
            scopes: getSnapshotScopes(existingSnapshot, this.name),
          }
        : undefined);
    // A resumed run keeps its suspended scopes, so the Agent's configuration is not consulted.
    const incomingScopes = resumeSnapshot?.scopes
      ? undefined
      : incomingAgentScopes({ requestContext, callScopes, defaultScopes, mastra: this.#mastra });
    const agentScopes = incomingScopes ? await this.getScopes({ requestContext, scopes: incomingScopes }) : undefined;
    const resolved = resolveAgentScopes({
      requestContext,
      agentScopes,
      incomingScopes,
      callScopes,
      memory: options.memory,
      snapshot: resumeSnapshot,
      mastra: this.#mastra,
    });

    return { options: applyResolvedAgentScopes(options, resolved, requestContext), resolved };
  }

  #getAgentExecutionResourceId({
    requestContext,
    memory,
    snapshotMemoryInfo,
  }: {
    requestContext?: RequestContext;
    memory?: AgenticLoopResumeMemoryOption;
    snapshotMemoryInfo?: AgentSnapshotMemoryInfo;
  }): string | undefined {
    const resourceIdFromContext = requestContext?.get(MASTRA_RESOURCE_ID_KEY) as string | undefined;
    return resourceIdFromContext || memory?.resource || snapshotMemoryInfo?.resourceId;
  }

  /**
   * Enforce agent-level FGA (`agents:execute`) before running the agent.
   * `protected` so durable/evented subclasses can enforce the same gate before
   * their workflow-based execution (they override the public entry points and
   * would otherwise bypass it).
   */
  protected async requireAgentExecutionFGA({
    requestContext,
    memory,
    runId,
    snapshotMemoryInfo,
    agentId = this.id,
    agentName = this.name,
    actor,
  }: {
    requestContext?: RequestContext;
    memory?: AgenticLoopResumeMemoryOption;
    runId?: string;
    snapshotMemoryInfo?: AgentSnapshotMemoryInfo;
    agentId?: string;
    agentName?: string;
    actor?: ActorSignal;
  }): Promise<void> {
    const fgaProvider = this.#mastra?.getServer()?.fga;
    if (!fgaProvider) {
      return;
    }

    const user = requestContext?.get('user');
    const executionResourceId = this.#getAgentExecutionResourceId({ requestContext, memory, snapshotMemoryInfo });
    const { getAgentFGAResourceId, requireFGA } = await import('../auth/ee/fga-check');
    await requireFGA({
      fgaProvider,
      user,
      resource: { type: 'agent', id: getAgentFGAResourceId(agentId) },
      permission: MastraFGAPermissions.AGENTS_EXECUTE,
      requestContext,
      actor,
      context: {
        resourceId: executionResourceId,
      },
      metadata: {
        agentId,
        agentName,
        runId,
        executionResourceId,
      },
    });
  }

  /**
   * Lazily build (and cache) an ephemeral in-memory Mastra. Standalone agents
   * need both workflow storage and a pubsub worker for evented execution.
   * Reused for subsequent calls; `__registerMastra(real)` tears it down.
   */
  /**
   * The intent `recoverResume()` replays: the one persisted by the resume that holds the run's
   * current claim. Whether that claim is abandoned is left to the claim's takeover rules.
   */
  #getRecoverableResumeIntent(snapshot: WorkflowRunState, runId: string) {
    const intent = snapshot.resumeClaimIntent;
    if (intent && snapshot.status === 'suspended' && intent.claimedAt === snapshot.resumeClaimedAt) {
      return intent;
    }
    throw new MastraError({
      id: 'AGENT_RESUME_NOTHING_TO_RECOVER',
      domain: ErrorDomain.AGENT,
      category: ErrorCategory.USER,
      text: `Agent "${this.name}" recoverResume() found no resume to recover for run "${runId}". Either no resume has claimed the run, or the claim was taken by a Mastra version that did not persist the resume data. Continue the run with approveToolCall(), declineToolCall(), or resumeStream().`,
      details: { agentName: this.name, runId, status: snapshot.status },
    });
  }

  async #getOrCreateEphemeralMastra(): Promise<Mastra> {
    if (this.#ephemeralMastra) {
      return this.#ephemeralMastra;
    }
    // Resolve the Mastra constructor without a static `agent → mastra` runtime
    // edge (see the type-only import at the top of this file). In any app that
    // constructed a Mastra, the holder is already populated and no dynamic
    // import runs; the `await import` is a fallback for standalone agents that
    // never loaded the Mastra module.
    const MastraClass = mastraCtorHolder.ctor ?? (await import('../mastra')).Mastra;
    const ephemeral = new MastraClass({
      logger: false,
      storage: new InMemoryStore(),
      pubsub: new EventEmitterPubSub(),
      // Skip module-level scorer-hook registration: the hook can never resolve
      // a scorer on this registry-less instance, and it would pin the whole
      // ephemeral graph against GC for the process lifetime (#19404).
      __ephemeral: true,
    });
    await ephemeral.startWorkers();
    this.#ephemeralMastra = ephemeral;
    return ephemeral;
  }

  async #createResolvedMemoryHandoff(
    runId: string,
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<ResolvedAgentMemoryHandoff> {
    const effectiveMastra = this.#mastra ?? (await this.#getOrCreateEphemeralMastra());
    const runScope = effectiveMastra.__createRunScope(runId);
    let registry = runScope.get(RESOLVED_AGENT_MEMORY_REGISTRY_KEY);
    if (!registry) {
      registry = new Map();
      runScope.set(RESOLVED_AGENT_MEMORY_REGISTRY_KEY, registry);
    }
    const executionMemoryId = randomUUID();
    if (resolvedMemory) registry.set(executionMemoryId, resolvedMemory);
    let released = false;
    return {
      executionMemoryId,
      get: () => registry.get(executionMemoryId),
      release: () => {
        if (released) return;
        released = true;
        registry.delete(executionMemoryId);
        if (registry.size === 0) {
          runScope.delete(RESOLVED_AGENT_MEMORY_REGISTRY_KEY);
        }
        effectiveMastra.__releaseRunScope(runId);
      },
    };
  }

  async #prepareResolvedMemoryHandoff(
    runId: string,
    resolvedMemory: ResolvedAgentMemory,
    executionMemoryId?: string,
  ): Promise<ResolvedAgentMemoryHandoff> {
    if (!executionMemoryId) {
      return this.#createResolvedMemoryHandoff(runId, resolvedMemory);
    }

    const effectiveMastra = this.#mastra ?? (await this.#getOrCreateEphemeralMastra());
    const runScope = effectiveMastra.__getRunScope(runId);
    if (!runScope) {
      throw new Error(`Agent execution memory handoff is missing runScope for run ${runId}`);
    }

    let registry = runScope.get(RESOLVED_AGENT_MEMORY_REGISTRY_KEY);
    if (!registry) {
      registry = new Map();
      runScope.set(RESOLVED_AGENT_MEMORY_REGISTRY_KEY, registry);
    }
    registry.set(executionMemoryId, resolvedMemory);

    return {
      executionMemoryId,
      get: () => registry.get(executionMemoryId),
      // The caller that created the token owns its runScope hold.
      release: () => undefined,
    };
  }

  /**
   * Executes the agent call, handling tools, memory, and streaming.
   * @internal
   */
  async #execute<OUTPUT>(
    { methodType, resumeContext, _pubsub, ...options }: InnerAgentExecutionOptions<OUTPUT>,
    executionMemoryId?: string,
  ) {
    const existingSnapshot = resumeContext?.snapshot;
    const snapshotMemoryInfo = existingSnapshot
      ? (this.#getAgenticLoopSnapshotMemoryInfo(existingSnapshot) ?? undefined)
      : undefined;
    const requestContext = options.requestContext || new RequestContext();

    const requestVersions = requestContext.get(MASTRA_VERSIONS_KEY) as VersionOverrides | undefined;
    const mergedVersions = resolveVersionContext(
      requestContext,
      requestVersions,
      this.#mastra?.getVersionOverrides(),
      options,
    );

    // A run that suspended while executing a stored version must resume on *that* version.
    // The exact id was persisted into the suspend payload, so prefer it over any status
    // selector, which would otherwise re-resolve to whatever is published now. Kept as a
    // local value: the caller's requestContext keeps its original selector so their later
    // (new) runs still hot-switch.
    const pinnedVersionId =
      existingSnapshot &&
      (() => {
        const snapshotAgentId = getSnapshotAgentId(existingSnapshot);
        // Sub-agent suspensions carry the sub-agent's id/version; those must not pin the root.
        if (snapshotAgentId && snapshotAgentId !== this.id) return undefined;
        return getSnapshotAgentVersionId(existingSnapshot);
      })();

    // Resolve a versioned variant of *this* agent when a version override
    // selects it (by id or defaultStatus) and delegate execution to it. This
    // keeps direct programmatic calls consistent with HTTP routes and
    // sub-agent delegation, which already honor version overrides.
    if (mergedVersions || pinnedVersionId) {
      const callSiteSelector = options.versions?.agents?.[this.id];
      const selfVersionSelector =
        // An explicit exact version at the call site is an operator escape hatch and wins
        // over the pin; status selectors and defaults do not.
        (callSiteSelector && 'versionId' in callSiteSelector ? callSiteSelector : undefined) ??
        (pinnedVersionId ? { versionId: pinnedVersionId } : undefined) ??
        mergedVersions?.agents?.[this.id] ??
        (mergedVersions?.defaultStatus ? { status: mergedVersions.defaultStatus } : undefined);
      const resolved =
        selfVersionSelector &&
        (await this.#resolveStoredVersion(
          selfVersionSelector,
          'Failed to resolve versioned agent for direct call, using code-defined default',
          { agent: this.name, agentId: this.id, versionSelector: selfVersionSelector },
        ));
      if (resolved) {
        // Cast: reassembled options are exactly this method's input. The
        // `unknown` annotation breaks the circular return-type inference
        // of the self-recursion (TS7023).
        const delegated: unknown = (resolved as unknown as this).#execute<OUTPUT>({
          methodType,
          resumeContext,
          _pubsub,
          ...options,
          requestContext,
        } as unknown as InnerAgentExecutionOptions<OUTPUT> & { _threadStreamPubSub?: PubSub });
        return delegated as never;
      }
    }

    // Resolve workspace early so we can get browser from it if needed
    const earlyWorkspace = await this.getWorkspace({ requestContext });

    // Inject browser context for BrowserContextProcessor
    // Check both agent's browser (SDK providers) and workspace's browser (CLI providers)
    const browser = this.#browser ?? earlyWorkspace?.browser;
    if (browser && !requestContext.has('browser')) {
      // Get threadId early for browser context - can come from requestContext, options, or snapshot
      // Normalize memory.thread which can be a string or { id, ... } object
      const memoryThread = options.memory?.thread;
      const memoryThreadId = typeof memoryThread === 'string' ? memoryThread : memoryThread?.id;
      const browserThreadId =
        (requestContext.get(MASTRA_THREAD_ID_KEY) as string | undefined) ||
        memoryThreadId ||
        snapshotMemoryInfo?.threadId;

      // Use thread-aware running check to avoid cross-thread state leakage
      // In thread scope, only report running if this specific thread has a session
      const isThreadRunning = browserThreadId
        ? browser.hasThreadSession(browserThreadId) && browser.isBrowserRunning(browserThreadId)
        : browser.isBrowserRunning();

      const getBrowserContextState = async (): Promise<Partial<BrowserContext> | undefined> => {
        const running = browserThreadId
          ? browser.hasThreadSession(browserThreadId) && browser.isBrowserRunning(browserThreadId)
          : browser.isBrowserRunning();
        if (!running) {
          const state = browser.getLastBrowserState(browserThreadId);
          const activeTab = state?.tabs[state.activeTabIndex];
          return {
            isOpen: false,
            currentUrl: activeTab?.url,
            pageTitle: activeTab?.title,
            tabCount: state?.tabs.length,
            closeReason: state?.closeReason,
          };
        }

        try {
          const state = await browser.getBrowserState(browserThreadId);
          const activeTab = state?.tabs[state.activeTabIndex];
          return {
            isOpen: true,
            currentUrl: activeTab?.url ?? (await browser.getCurrentUrl(browserThreadId)) ?? undefined,
            pageTitle: activeTab?.title,
            tabCount: state?.tabs.length,
            activeUrlChangeSource: state?.activeUrlChangeSource,
          };
        } catch {
          return { isOpen: false, closeReason: 'error' };
        }
      };
      const currentBrowserState = await getBrowserContextState();
      const browserCtx: BrowserContext = {
        provider: browser.provider,
        providerType: browser.providerType,
        sessionId: browser.getSessionId(browserThreadId),
        headless: browser.headless,
        ...currentBrowserState,
        getState: getBrowserContextState,
        // For CLI providers, include CDP URL so agent can pass it to CLI commands
        // Only expose CDP URL if the thread is actually running to avoid stale endpoints
        cdpUrl:
          browser.providerType === 'cli' && isThreadRunning
            ? (browser.getCdpUrl(browserThreadId) ?? undefined)
            : undefined,
      };
      requestContext.set('browser', browserCtx);
    }

    // Reserved keys from requestContext take precedence for security.
    // This allows middleware to securely set resourceId/threadId based on authenticated user,
    // preventing attackers from hijacking another user's memory by passing different values in the body.
    const threadIdFromContext = requestContext.get(MASTRA_THREAD_ID_KEY) as string | undefined;

    const threadFromArgs = resolveThreadIdFromArgs({
      memory: {
        ...options.memory,
        thread: options.memory?.thread || snapshotMemoryInfo?.threadId,
      },
      overrideId: threadIdFromContext,
    });

    const resourceId = this.#getAgentExecutionResourceId({
      requestContext,
      memory: options.memory,
      snapshotMemoryInfo,
    });
    const memoryConfig = options.memory?.options;

    const llm = (await this.getLLM({
      requestContext,
      model: options.model as DynamicArgument<MastraModelConfig, TRequestContext> | undefined,
    })) as MastraLLMVNext;

    const resolvedModel = llm.getModel();
    const isGatewayModel =
      typeof resolvedModel === 'object' &&
      resolvedModel !== null &&
      'gatewayId' in resolvedModel &&
      resolvedModel.gatewayId === 'mastra';
    // Only warn for ids the caller passed in `memory` args. Reserved request-context ids are set
    // per request (auth middleware, AgentController) and inherited by every agent in that request,
    // including internal memory-less agents such as the OM Observer and Reflector.
    if (
      options.memory?.resource &&
      options.memory?.thread &&
      !this.hasOwnMemory() &&
      !this.#knowledge &&
      !isGatewayModel
    ) {
      this.logger.warn('No memory is configured but resourceId and threadId were passed in args', { agent: this.name });
    }

    // Apply null→undefined transform for OpenAI structured output validation.
    // OpenAI strict mode sends null for optional fields, but schemas like Zod's .optional()
    // reject null. The wrapper transforms null→undefined for non-required fields before
    // validation, working with any schema type (Zod, ArkType, JSON Schema, etc.).
    //
    // Skip when structuredOutput.model is provided because the StructuredOutputProcessor will
    // create its own inner agent call, which will apply its own transform.
    if ('structuredOutput' in options && options.structuredOutput?.schema && !options.structuredOutput?.model) {
      const structuredOutputModel = llm.getModel();
      const targetProvider = structuredOutputModel.provider;
      const targetModelId = structuredOutputModel.modelId;

      if (
        targetProvider.includes('openai') ||
        targetModelId?.includes('openai') ||
        usesOpenAIStrictJsonSchema(
          structuredOutputModel,
          mergeProviderOptions(options.providerOptions, llm.getProviderOptions()),
        )
      ) {
        options = {
          ...options,
          structuredOutput: {
            ...options.structuredOutput,
            schema: wrapSchemaWithNullTransform(options.structuredOutput.schema as any) as any,
          },
        };
      }
    }

    const runId =
      options.runId ||
      this.#mastra?.generateId({
        idType: 'run',
        source: 'agent',
        entityId: this.id,
        threadId: threadFromArgs?.id,
        resourceId,
      }) ||
      globalThis.crypto.randomUUID();
    const keptOutputProcessors = this.#suspendedRunOutputProcessors.get(runId);
    this.#suspendedRunOutputProcessors.delete(runId);
    if (resumeContext && options.outputProcessors === undefined && keptOutputProcessors) {
      options = { ...options, outputProcessors: keptOutputProcessors };
    }
    const instructions = options.instructions || (await this.getInstructions({ requestContext }));
    const mcpServerGuidance = getMcpServerGuidance({
      agentTools:
        options.toolsetsMode === 'replace'
          ? undefined
          : await this.listTools({ requestContext, resolveWebSearch: false }),
      toolsets: options.toolsets,
      clientTools: options.clientTools,
    });

    // Set Tracing context
    // Note this span is ended at the end of #executeOnFinish
    // For resumed runs, surface resumeData as the span input and link the resumed
    // span back to the original suspended trace. Mirrors Workflow.resume tracing.
    const isResume = !!resumeContext;
    const suspendedToolInfo = isResume
      ? this.#getSuspendedToolInfo(resumeContext?.snapshot, options.toolCallId)
      : undefined;
    const processorResumeMessages = isResume
      ? this.#getResumeProcessorMessages(resumeContext?.snapshot, options.toolCallId)
      : undefined;
    const persistedTracingContext = isResume
      ? (resumeContext?.snapshot?.tracingContext as ResumeTracingContext | undefined)
      : undefined;

    const spanInput = isResume ? buildResumeSpanInput(resumeContext.resumeData, suspendedToolInfo) : options.messages;
    const startingSignal = isResume ? undefined : signalSpanAttributes(options.messages);

    const agentSpan = openAgentRunSpan({
      agent: this,
      entity: this,
      runId,
      kind: isResume ? 'resumed' : undefined,
      input: spanInput,
      attributes: {
        conversationId: threadFromArgs?.id,
        instructions: convertInstructionsToString(instructions),
        ...modelSpanAttributes(resolvedModel),
        ...(startingSignal ? { signal: startingSignal } : {}),
      },
      legacyVersionAttribute: true,
      metadata: {
        resourceId,
        threadId: threadFromArgs?.id,
        ...(isResume ? { resumed: true, resumedFromSpanId: persistedTracingContext?.spanId } : {}),
      },
      // The plain path has always read this instance's own options rather than `getTracingPolicy()`.
      tracingPolicy: this.#options?.tracingPolicy,
      tracingOptions: options.tracingOptions,
      tracingContext: options.tracingContext,
      requestContext,
      mastra: this.#mastra,
      resumeFrom: persistedTracingContext,
    });

    // A dynamic memory factory may perform remote lookup and may return a
    // request-specific instance. Resolve it exactly once at the execution
    // boundary, then close every downstream capability over that instance.
    // Internal wrappers pass only a random token; the live memory remains in
    // Mastra's process-local runScope and never enters workflow options.
    const memoryRunScope = executionMemoryId
      ? (this.#mastra ?? this.#ephemeralMastra)?.__getRunScope(runId)
      : undefined;
    let memoryRegistry = memoryRunScope?.get(RESOLVED_AGENT_MEMORY_REGISTRY_KEY);
    let resolvedMemory = executionMemoryId ? memoryRegistry?.get(executionMemoryId) : undefined;
    if (!resolvedMemory) {
      try {
        resolvedMemory = { value: await this.getMemory({ requestContext }) };
      } catch (error) {
        agentSpan?.error({ error: error as Error, endSpan: true });
        throw error;
      }
    }
    if (executionMemoryId && memoryRunScope) {
      if (!memoryRegistry) {
        memoryRegistry = new Map();
        memoryRunScope.set(RESOLVED_AGENT_MEMORY_REGISTRY_KEY, memoryRegistry);
      }
      memoryRegistry.set(executionMemoryId, resolvedMemory);
    }
    const memory = resolvedMemory.value;
    // Reuse early workspace (resolved earlier for browser context) to avoid
    // duplicate factory resolution which could create different instances
    const workspace = earlyWorkspace;

    const saveQueueManager = new SaveQueueManager({
      logger: this.logger,
      memory,
    });

    // Create a capabilities object with bound methods
    const capabilities = {
      agent: this,
      agentName: this.name,
      logger: this.logger,
      onRunSuspended: () => {
        if (options.outputProcessors?.length) this.#suspendedRunOutputProcessors.set(runId, options.outputProcessors);
      },
      getMemory: async (_options?: { requestContext?: RequestContext }) => memory,
      getModel: this.getModel.bind(this),
      generateMessageId: this.#mastra?.generateId?.bind(this.#mastra) || (() => globalThis.crypto.randomUUID()),
      mastra: this.#mastra,
      _agentNetworkAppend:
        '_agentNetworkAppend' in this
          ? Boolean((this as unknown as { _agentNetworkAppend: unknown })._agentNetworkAppend)
          : undefined,
      convertTools: (args: Parameters<typeof this.convertTools>[0]) => this.convertTools({ ...args, resolvedMemory }),
      resolveToolHooks: (runHooks?: ToolHooks) => this.resolveToolHooks(runHooks),
      getMemoryMessages: (args: Parameters<typeof this.getMemoryMessages>[0]) =>
        this.getMemoryMessages({ ...args, resolvedMemory }),
      runInputProcessors: (args: Parameters<typeof this.__runInputProcessors>[0]) =>
        this.__runInputProcessors({ ...args, resolvedMemory }),
      executeOnFinish: (args: AgentExecuteOnFinishOptions) => this.#executeOnFinish(args, memory),
      inputProcessors: async ({
        requestContext,
        overrides,
      }: {
        requestContext: RequestContext;
        overrides?: InputProcessorOrWorkflow[];
      }) => this.listResolvedInputProcessors(requestContext, overrides, resolvedMemory),
      llmRequestInputProcessors: async ({
        requestContext,
        overrides,
        errorOverrides,
      }: {
        requestContext: RequestContext;
        overrides?: InputProcessorOrWorkflow[];
        errorOverrides?: ErrorProcessorOrWorkflow[];
      }) => this.listResolvedLLMRequestProcessors(requestContext, overrides, resolvedMemory, errorOverrides),
      outputProcessors: async ({
        requestContext,
        overrides,
      }: {
        requestContext: RequestContext;
        overrides?: OutputProcessorOrWorkflow[];
      }) => this.listResolvedOutputProcessors(requestContext, overrides, resolvedMemory),
      errorProcessors: async ({
        requestContext,
        overrides,
      }: {
        requestContext: RequestContext;
        overrides?: ErrorProcessorOrWorkflow[];
      }) => this.__resolveRunErrorProcessors(requestContext, overrides, resolvedMemory),
      llm,
    };

    const initialSignalEchoes =
      methodType === 'stream'
        ? (Array.isArray(options.messages) ? options.messages : [options.messages]).filter(isCreatedAgentSignal)
        : [];
    const initialSignalEchoesForRun =
      initialSignalEchoes.length > 0
        ? [...initialSignalEchoes, ...(options._initialSignalEchoes ?? [])]
        : options._initialSignalEchoes;
    const toolPayloadTransform = resolveRunToolPayloadTransform({
      options,
      agentTransform: this.#toolPayloadTransform,
      mastra: this.#mastra,
    });

    const priorRunRecord = await this.#plainEngine().assertRunIdAvailable(this.#plainRunStreamBus(), {
      agentId: this.id,
      agentName: this.name,
      runId,
      resourceId,
      resuming: Boolean(resumeContext?.claim),
    });

    // A finished run's log stays on the topic until its cleanup timer fires, so a reused id
    // starts the new run on top of the old frames: a reader replaying from the start would
    // get the previous finish event and close before the new run says anything. Suspended
    // runs keep their log, because that is the history the resume continues.
    if (priorRunRecord?.status === 'finished') {
      await this.__getStreamBus()?.pubsub.clearTopic(AGENT_STREAM_TOPIC(runId));
    }

    const streamPublisher = this.#plainEngine().createStreamPublisher(this.#plainRunStreamBus(), {
      agentId: this.id,
      runId,
      logger: this.logger,
      resourceId,
      threadId: threadFromArgs?.id,
      abortSignal: options.abortSignal,
    });

    const pubsub = _pubsub ?? this.getPubSub() ?? defaultAgentThreadPubSub;

    // Create the workflow with all necessary context
    const executionWorkflow = createPrepareStreamWorkflow<OUTPUT>({
      capabilities: capabilities as AgentCapabilities,
      // The loop runs under the publisher's signal so a stop request from another reader can reach it. The run's step
      // bookkeeping stays on the signal the runtime prepared, or a lease retake would read the run as idle.
      options: {
        ...options,
        ...(streamPublisher ? { abortSignal: streamPublisher.abortSignal } : {}),
        stepOwner: options.abortSignal,
        methodType,
        _pubsub: pubsub,
      } as any,
      threadFromArgs,
      resourceId,
      runId,
      requestContext,
      agentSpan: agentSpan!,
      methodType,
      instructions,
      mcpServerGuidance,
      memoryConfig,
      memory,
      saveQueueManager,
      returnScorerData: options.returnScorerData,
      requireToolApproval: options.requireToolApproval,
      toolCallConcurrency: options.toolCallConcurrency,
      streamPublisher,
      // Resolved to a boolean here, at the one entry point the contract covers, rather
      // than left undefined and defaulted deep in the loop. Anything that reaches the
      // agentic-execution workflow without coming through a regular agent call — the
      // durable steps, a direct `loop()` caller — therefore has to opt in by passing
      // `true`, instead of inheriting the default by omission.
      eagerToolExecution: options.eagerToolExecution ?? true,
      resumeContext,
      agentId: this.id,
      actor: options.actor,
      agentVersionId: this.toRawConfig()?.resolvedVersionId as string | undefined,
      resolvedScopes: options.resolvedScopes,
      agentName: this.name,
      toolCallId: options.toolCallId,
      ...(processorResumeMessages !== undefined ? { processorResumeMessages } : {}),
      workspace,
      toolPayloadTransform,
      ...(options.disableBackgroundTasks || options.backgroundTaskPolicy?.allowToolDispatch === false
        ? {}
        : {
            backgroundTaskManager: this.#mastra?.backgroundTaskManager,
            agentBackgroundConfig: this.#backgroundTasks,
          }),
      skipBgTaskWait: options._skipBgTaskWait,
      drainPendingSignals: (runId, scope) => agentThreadStreamRuntime.drainPendingSignals(runId, pubsub, scope),
      subscribePendingSignals: (runId, listener) =>
        agentThreadStreamRuntime.subscribePendingSignals(runId, listener, pubsub),
      initialSignalEchoes: initialSignalEchoesForRun,
    });

    // The prepare-stream workflow runs on the evented engine and needs a
    // pubsub-equipped Mastra to dispatch events. If the agent isn't attached
    // to one, fall back to a lazily-created ephemeral Mastra (see field doc).
    // The same Mastra is registered on the LLM so the agentic loop inside
    // `capabilities.llm.stream(...)` inherits it.
    const effectiveMastra = this.#mastra ?? (await this.#getOrCreateEphemeralMastra());
    // Idempotent: the LLM was already given this.#mastra (or undefined) in
    // getLLM; re-register so the ephemeral case takes effect.
    llm.__registerMastra(effectiveMastra);

    const useEventedExecution = process.env.MASTRA_EVENTED_EXECUTION === 'true';
    const executionRunId = randomUUID();

    if (useEventedExecution) {
      // Evented engine path needs pubsub workers before the workflow starts.
      // Ensure the evented engine's workers are running on the effective Mastra.
      // Users who just do `new Mastra({ agents })` without calling startWorkers
      // would otherwise hang here — events would publish but no worker would
      // consume them. startWorkers is idempotent.
      await effectiveMastra?.startWorkers();
    }

    // Both execution engines need a run-scoped registration. The evented engine
    // resolves workflow events through it; the direct engine still needs the
    // ownership generation so nested agentic-loop events stay local to this
    // Mastra instance. Registering also wires storage/observability primitives.
    // Keep the generation so cleanup cannot remove a newer concurrent resume.
    const executionWorkflowRegistration = effectiveMastra.__registerInternalWorkflow(executionWorkflow, executionRunId);

    const observabilityContext = createObservabilityContext({ currentSpan: agentSpan });
    try {
      // The direct wrapper is non-resumable but uses this explicit ID for
      // internal registration. Preserve its declared transient mode instead
      // of letting the explicit-ID collision rule promote it to durable.
      const run = await executionWorkflow.createRun({
        runId: executionRunId,
        ...(useEventedExecution ? {} : { [TRANSIENT_EXECUTION_SYMBOL]: true }),
      });
      const result = await run.start({ requestContext, actor: options.actor, ...observabilityContext });
      // The loop never started, so its publisher would otherwise stay open.
      if (result.status === 'failed') void streamPublisher?.fail(result.error);
      // A step failure surfaces as a resolved 'failed' result, not a rejection.
      // The stream terminal handlers never ran, so close the span tree here.
      if (result.status !== 'success' && agentSpan && !agentSpan.endTime) {
        if (result.status === 'failed') {
          const raw = result.error as unknown;
          const error =
            raw instanceof Error
              ? raw
              : new MastraError(
                  {
                    id: 'AGENT_PREPARE_STREAM_FAILED',
                    domain: ErrorDomain.AGENT,
                    category: ErrorCategory.SYSTEM,
                    details: { runId },
                  },
                  raw,
                );
          agentSpan.error({ error, ...executionFailureTermination(error), endTree: true });
        } else {
          agentSpan.end({ endTree: true });
        }
      }
      return result;
    } catch (error) {
      const spanError =
        error instanceof Error
          ? error
          : new MastraError(
              {
                id: 'AGENT_PREPARE_STREAM_REJECTED',
                domain: ErrorDomain.AGENT,
                category: ErrorCategory.SYSTEM,
                details: { runId },
              },
              error,
            );
      agentSpan?.error({ error: spanError, ...executionFailureTermination(spanError), endTree: true });
      void streamPublisher?.fail(error);
      throw error;
    } finally {
      // Evented terminal handlers may already have released this registration;
      // direct execution always releases it here. The generation makes either
      // path a no-op if a newer concurrent registration owns the run.
      effectiveMastra.__unregisterInternalWorkflow(executionWorkflow.id, executionRunId, executionWorkflowRegistration);

      if (useEventedExecution) {
        // The prepare-stream workflow opts out of persisting via `shouldPersistSnapshot: () => false`,
        // but the evented engine's `EventedRun.start` still writes the initial 'running' row
        // (see issue #17137). Drop it here so this throwaway internal workflow never leaves a
        // row in the user's storage. Best-effort: swallow errors so a delete miss doesn't mask
        // a real failure in the surrounding run.
        try {
          await executionWorkflow.deleteWorkflowRunById(executionRunId);
        } catch (err) {
          this.logger.debug('Failed to clean up internal execution-workflow run row', {
            runId: executionRunId,
            error: err instanceof Error ? err.message : String(err),
          });
        }
      }
    }
  }

  /**
   * Handles post-execution tasks including memory persistence and title generation.
   * @internal
   */
  async #executeOnFinish(
    {
      termination,
      result,
      readOnlyMemory,
      thread: threadAfter,
      threadId,
      resourceId,
      memoryConfig,
      outputText,
      requestContext,
      agentSpan,
      runId,
      messageList,
      threadExists,
      structuredOutput = false,
      overrideScorers,
      _toolSurfaceFenceOwnerId,
      writer,
      abortSignal,
      onTitleGenerated,
      waitUntil,
    }: AgentExecuteOnFinishOptions,
    memory?: MastraMemory,
  ) {
    const observabilityContext = createObservabilityContext({ currentSpan: agentSpan });

    const resToLog = {
      text: result.text,
      object: result.object,
      toolResults: result.toolResults,
      toolCalls: result.toolCalls,
      usage: result.usage,
      steps: result.steps.map(s => {
        return {
          stepType: s.stepType,
          text: s.text,
          toolResults: s.toolResults,
          toolCalls: s.toolCalls,
          usage: s.usage,
        };
      }),
    };
    this.logger.debug('Post processing LLM response', {
      agent: this.name,
      runId,
      result: resToLog,
      threadId,
      resourceId,
    });

    const memoryRunState = memory ? getMemoryRunState(requestContext, memory, threadId, resourceId) : undefined;
    const observationalMemorySourceWriteGuard = messageList.serialize().memoryInfo?.observationalMemorySourceWriteGuard;
    // Re-read the latest thread so metadata written mid-run (working memory,
    // processors) is not overwritten by the pre-run snapshot.
    const thread = (!readOnlyMemory && threadId ? await memory?.getThreadById({ threadId }) : undefined) ?? threadAfter;

    // Add LLM response messages to the list
    // Prefer dbMessages (MastraDBMessage[] with original IDs) over response.messages
    // (ModelMessage[] without IDs) to avoid generating new IDs during format conversion
    let responseMessages: MessageInput[] | undefined = result.response.dbMessages?.length
      ? result.response.dbMessages
      : result.response.messages;
    if ((!responseMessages || responseMessages.length === 0) && result.object) {
      responseMessages = [
        {
          id: result.response.id,
          role: 'assistant',
          content: [
            {
              type: 'text',
              text: outputText, // outputText contains the stringified object
            },
          ],
        },
      ];
    }

    if (responseMessages?.length) {
      messageList.add(responseMessages, 'response');
    }

    if (memory && resourceId && thread && !readOnlyMemory) {
      try {
        if (!threadExists && !memoryRunState?.ownershipValidated) {
          await memory.createThread({
            threadId: thread.id,
            metadata: thread.metadata,
            title: thread.title,
            memoryConfig,
            resourceId: thread.resourceId,
            observationalMemorySourceWriteGuard,
          });
        }

        // Generate title if needed
        // Note: Message saving is now handled by MessageHistory output processor
        // Use threadExists to determine if this is the first turn - it's reliable regardless
        // of whether MessageHistory processor is loaded (e.g., when lastMessages is disabled)
        const config = memory.getMergedThreadConfig(memoryConfig);
        const {
          shouldGenerate,
          model: titleModel,
          instructions: titleInstructions,
          minMessages,
          emitEvent,
        } = this.resolveTitleGenerationConfig(
          config?.generateTitle as
            | boolean
            | {
                model?: DynamicArgument<MastraModelConfig, TRequestContext>;
                instructions?: DynamicArgument<string>;
                minMessages?: number;
                emitEvent?: boolean;
              }
            | undefined,
        );

        const requiredMessages = minMessages ?? 1;

        if (shouldGenerate && !thread.title) {
          const threadUiMessages = await this.getTitleUiMessages(memory, messageList, thread.id, thread.resourceId);

          if (threadUiMessages.length >= requiredMessages) {
            const userMessage = this.getMostRecentUserMessage(threadUiMessages);

            if (userMessage) {
              // Fire-and-forget so generate()/stream() stay fast — unless the caller
              // opted into streaming the title on this run, in which case `finish`
              // waits for persist+emit below. On serverless runtimes that freeze
              // after the response, pass `serverless.waitUntil` so the platform
              // keeps this promise alive (#20682).
              const persistAndEmitPromise = this.genTitle(
                userMessage,
                requestContext,
                observabilityContext,
                titleModel,
                titleInstructions,
                threadUiMessages,
              )
                .then(async title => {
                  if (title) {
                    // Update-only write: the thread may have been deleted (or erased) while the
                    // title was generating, and an upsert would resurrect it (#25203).
                    const latestThread = await memory.getThreadById({ threadId: thread.id });
                    if (!latestThread) {
                      this.logger.debug('Skipping generated title save: thread was deleted', {
                        threadId: thread.id,
                      });
                      return undefined;
                    }
                    try {
                      await memory.updateThread({
                        id: thread.id,
                        title,
                        metadata: latestThread.metadata ?? thread.metadata ?? {},
                        memoryConfig,
                        observationalMemorySourceWriteGuard,
                      });
                    } catch (error) {
                      // A delete can still land between the check and the update; only swallow that case.
                      if (!(await memory.getThreadById({ threadId: thread.id }))) return undefined;
                      throw error;
                    }

                    if (emitEvent && writer && !abortSignal?.aborted) {
                      try {
                        // Transient chunk: delivered to stream consumers before
                        // `finish`, never persisted to the message history.
                        await writer.custom({
                          type: 'data-thread-title',
                          data: { threadId: thread.id, title },
                          transient: true,
                        });
                      } catch {
                        // The stream may already be closed by the consumer; the
                        // title is still persisted above.
                        this.logger.debug('Failed to emit data-thread-title chunk: stream already closed');
                      }
                    }

                    return title;
                  }
                  return undefined;
                })
                .catch(error => {
                  this.logger.error('Error persisting generated title:', error);
                  return undefined as string | undefined;
                });

              // The user callback runs after persist+emit but never holds `finish`.
              const titlePromise = persistAndEmitPromise
                .then(title => {
                  if (title && typeof onTitleGenerated === 'function') {
                    return onTitleGenerated(title);
                  }
                })
                .catch(error => {
                  this.logger.error('Error in onTitleGenerated callback:', error);
                });

              if (emitEvent && writer && !abortSignal?.aborted) {
                // Hold `finish` until the title is generated, persisted, and emitted
                // so the `data-thread-title` chunk lands before `finish`. An abort
                // during the wait releases `finish` immediately; title generation
                // continues detached and still persists.
                if (abortSignal) {
                  let onAbort: () => void = () => {};
                  const abortedDuringWait = new Promise<'aborted'>(resolve => {
                    onAbort = () => resolve('aborted');
                    if (abortSignal.aborted) {
                      onAbort();
                    } else {
                      abortSignal.addEventListener('abort', onAbort, { once: true });
                    }
                  });
                  try {
                    await Promise.race([persistAndEmitPromise, abortedDuringWait]);
                  } finally {
                    abortSignal.removeEventListener('abort', onAbort);
                  }
                } else {
                  await persistAndEmitPromise;
                }

                if (typeof waitUntil === 'function') {
                  waitUntil(titlePromise);
                } else {
                  void titlePromise;
                }
              } else if (typeof waitUntil === 'function') {
                waitUntil(titlePromise);
              } else {
                void titlePromise;
              }
            }
          }
        }
      } catch (e) {
        if (e instanceof MastraError) {
          throw e;
        }
        const mastraError = new MastraError(
          {
            id: 'AGENT_MEMORY_PERSIST_RESPONSE_MESSAGES_FAILED',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.SYSTEM,
            details: {
              agentName: this.name,
              runId: runId || '',
              threadId: threadId || '',
              result: JSON.stringify(resToLog),
            },
          },
          e,
        );
        this.logger.trackException(mastraError);
        throw mastraError;
      }
    }

    await this.#runScorers({
      messageList,
      runId,
      requestContext,
      structuredOutput,
      overrideScorers,
      threadId,
      resourceId,
      memory,
      ...observabilityContext,
    });

    agentSpan?.end({
      ...termination,
      output: {
        text: result.text,
        object: result.object,
        files: result.files,
        ...(result.tripwire ? { tripwire: result.tripwire } : {}),
      },
      ...(result.tripwire
        ? {
            attributes: {
              tripwireAbort: {
                reason: result.tripwire.reason,
                processorId: result.tripwire.processorId,
                retry: result.tripwire.retry,
                metadata: result.tripwire.metadata,
              },
            },
          }
        : {}),
    });
    if (_toolSurfaceFenceOwnerId) {
      if (result.finishReason === 'suspended') {
        suspendToolSurfaceFence(requestContext, runId, _toolSurfaceFenceOwnerId);
      } else {
        clearToolSurfaceFence(requestContext, runId, _toolSurfaceFenceOwnerId);
      }
    }
  }

  /**
   * Executes a network loop where multiple agents can collaborate to handle messages.
   * The routing agent delegates tasks to appropriate sub-agents based on the conversation.
   *
   * @experimental
   *
   * @example
   * ```typescript
   * const result = await agent.network('Find the weather in Tokyo and plan an activity', {
   *   memory: {
   *     thread: 'user-123',
   *     resource: 'my-app'
   *   },
   *   maxSteps: 10
   * });
   *
   * for await (const chunk of result.stream) {
   *   console.log(chunk);
   * }
   * ```
   */
  async network(
    messages: MessageListInput,
    options?: MultiPrimitiveExecutionOptions<undefined>,
  ): Promise<MastraAgentNetworkStream<undefined>>;
  async network<OUTPUT extends {}>(
    messages: MessageListInput,
    options?: MultiPrimitiveExecutionOptions<OUTPUT>,
  ): Promise<MastraAgentNetworkStream<OUTPUT>>;
  async network<OUTPUT = undefined>(messages: MessageListInput, options?: MultiPrimitiveExecutionOptions<OUTPUT>) {
    assertNotMessagesWrapper(messages, { agentName: this.name, method: 'network' });
    const explicitRequestContext = options?.requestContext;
    const requestContextForDefaults = explicitRequestContext || new RequestContext();
    if (explicitRequestContext) {
      await this.#assertAgentExecutionPreflight(explicitRequestContext, { authorize: false });
    }

    // Merge default network options with call-specific options
    const defaultNetworkOptions = await this.getDefaultNetworkOptions({ requestContext: requestContextForDefaults });
    const callerRequestContext: RequestContext<any> =
      explicitRequestContext ||
      (defaultNetworkOptions?.requestContext as RequestContext<any> | undefined) ||
      requestContextForDefaults;
    if (!explicitRequestContext) {
      await this.#assertAgentExecutionPreflight(callerRequestContext, { authorize: false });
    }
    const { options: mergedOptions, resolved: resolvedScopes } = await this.#resolveRunScopes(
      {
        ...defaultNetworkOptions,
        ...options,
        requestContext: callerRequestContext,
        routing: { ...defaultNetworkOptions?.routing, ...options?.routing },
        completion: { ...defaultNetworkOptions?.completion, ...options?.completion },
      },
      { callScopes: options?.scopes, defaultScopes: defaultNetworkOptions?.scopes },
    );
    let requestContextToUse = mergedOptions.requestContext;
    // Persist the run's scope set unconditionally — [] included — so a resume can tell
    // "held no scopes" (recorded [], re-supplied scopes are rejected) from a pre-upgrade
    // snapshot (key absent, supplied scopes are adopted). The derived run context omits
    // the key when the run has no non-identity scopes, so stamp a marked empty set on a
    // copy (never the caller's context) before the workflow run snapshots it. Mirrors
    // prepareForDurableExecution's persisted-entries stamp.
    if (!Array.isArray(requestContextToUse.get(MASTRA_SCOPES_KEY))) {
      const stamped = new RequestContext(Array.from(requestContextToUse.entries())) as typeof requestContextToUse;
      setRunAgentScopes(stamped, []);
      requestContextToUse = stamped;
    }

    // Reserved keys from requestContext take precedence for security (see resolveAgentScopes).
    // This allows middleware to securely set resourceId/threadId based on authenticated user,
    // preventing attackers from hijacking another user's memory by passing different values in the body.
    // Fork: with FGA configured only the request-context identity is trusted; body/scope identity is ignored.
    const resourceIdFromContext = requestContextToUse.get(MASTRA_RESOURCE_ID_KEY) as string | undefined;
    const threadIdFromContext = requestContextToUse.get(MASTRA_THREAD_ID_KEY) as string | undefined;
    const hasFga = Boolean(this.#mastra?.getServer()?.fga);

    const threadId = hasFga ? threadIdFromContext : resolvedScopes.threadId;
    const resourceId = hasFga ? resourceIdFromContext : resolvedScopes.resourceId;

    if (hasFga && !resourceId) {
      throw new MastraError({
        id: 'AGENT_NETWORK_OWNER_UNVERIFIED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" network() requires a verified resource id when FGA is configured.`,
        details: {
          agentName: this.name,
        },
      });
    }

    const runId = hasFga
      ? this.#mastra?.generateId() || randomUUID()
      : mergedOptions?.runId || this.#mastra?.generateId() || randomUUID();
    // Fork: authorize the caller's own context; the run-scoped copy only adds the scope stamp.
    await this.requireAgentExecutionFGA({
      requestContext: callerRequestContext,
      memory: mergedOptions?.memory,
      runId,
    });

    return await networkLoop<OUTPUT>({
      networkName: this.name,
      requestContext: requestContextToUse,
      runId,
      routingAgent: this,
      routingAgentOptions: {
        model: mergedOptions?.model,
        modelSettings: mergedOptions?.modelSettings,
        memory: mergedOptions?.memory,
      },
      generateId: context => this.#mastra?.generateId(context) || globalThis.crypto.randomUUID(),
      maxIterations: mergedOptions?.maxSteps || 1,
      messages,
      threadId,
      resourceId,
      validation: mergedOptions?.completion,
      routing: mergedOptions?.routing,
      onIterationComplete: mergedOptions?.onIterationComplete,
      autoResumeSuspendedTools: mergedOptions?.autoResumeSuspendedTools,
      mastra: this.#mastra,
      structuredOutput: mergedOptions?.structuredOutput as OUTPUT extends {} ? StructuredOutputOptions<OUTPUT> : never,
      onStepFinish: mergedOptions?.onStepFinish as NetworkOptions<OUTPUT>['onStepFinish'],
      onError: mergedOptions?.onError,
      onAbort: mergedOptions?.onAbort,
      abortSignal: mergedOptions?.abortSignal,
    });
  }

  /**
   * Resumes a suspended network loop where multiple agents can collaborate to handle messages.
   * The routing agent delegates tasks to appropriate sub-agents based on the conversation.
   *
   * @experimental
   *
   * @example
   * ```typescript
   * const result = await agent.resumeNetwork({ approved: true }, {
   *   runId: 'previous-run-id',
   *   memory: {
   *     thread: 'user-123',
   *     resource: 'my-app'
   *   },
   *   maxSteps: 10
   * });
   *
   * for await (const chunk of result.stream) {
   *   console.log(chunk);
   * }
   * ```
   */
  async resumeNetwork(resumeData: any, options: Omit<MultiPrimitiveExecutionOptions, 'runId'> & { runId: string }) {
    const runId = options.runId;
    const explicitRequestContext = options.requestContext;
    const requestContextForDefaults = explicitRequestContext || new RequestContext();
    if (explicitRequestContext) {
      await this.#assertAgentExecutionPreflight(explicitRequestContext, { authorize: false });
    }
    const isNetworkToolApprovalResume =
      (options as { __mastraNetworkToolApprovalResume?: boolean }).__mastraNetworkToolApprovalResume === true;

    // Merge default network options with call-specific options
    const defaultNetworkOptions = await this.getDefaultNetworkOptions({ requestContext: requestContextForDefaults });
    const callerRequestContext: RequestContext<any> =
      explicitRequestContext ||
      (defaultNetworkOptions?.requestContext as RequestContext<any> | undefined) ||
      requestContextForDefaults;
    if (!explicitRequestContext) {
      await this.#assertAgentExecutionPreflight(callerRequestContext, { authorize: false });
    }
    const mergedBaseOptions = {
      ...defaultNetworkOptions,
      ...options,
      requestContext: callerRequestContext,
      routing: { ...defaultNetworkOptions?.routing, ...options?.routing },
      completion: { ...defaultNetworkOptions?.completion, ...options?.completion },
    };
    let authorizationContext = callerRequestContext;
    if (isNetworkToolApprovalResume) {
      authorizationContext = new RequestContext(authorizationContext.entries()) as typeof authorizationContext;
      authorizationContext.set('__mastra_networkToolApprovalResume', true);
    }
    // Fork: verified ownership and FGA run before any persisted network state (including the
    // snapshot's scope set below) is read, so a denied caller never touches the run.
    const hasFga = Boolean(this.#mastra?.getServer()?.fga);
    const trustedResourceId = authorizationContext.get(MASTRA_RESOURCE_ID_KEY) as string | undefined;
    if (hasFga && !trustedResourceId) {
      throw new MastraError({
        id: 'AGENT_RESUME_OWNER_UNVERIFIED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" resumeNetwork() requires a matching resource id to resume runId "${runId}".`,
        details: {
          runId,
          agentName: this.name,
        },
      });
    }
    await this.requireAgentExecutionFGA({
      requestContext: authorizationContext,
      memory: mergedBaseOptions?.memory,
      runId,
    });
    const { options: mergedOptions, resolved: resolvedScopes } = await this.#resolveRunScopes(
      { ...mergedBaseOptions, requestContext: authorizationContext },
      {
        callScopes: options?.scopes,
        defaultScopes: defaultNetworkOptions?.scopes,
        // Without a stored snapshot at all there is nothing to resume against, so a resume
        // may not add scopes. Key-absent-on-snapshot (pre-upgrade) adopts — see
        // #getNetworkSnapshotScopes.
        snapshot: (await this.#getNetworkSnapshotScopes(runId)) ?? { scopes: [] },
      },
    );
    const requestContextToUse = mergedOptions.requestContext;
    const { resourceId: runResourceId } = await this.#loadAgenticLoopSnapshotOrThrow({
      runId,
      method: 'resumeNetwork',
      workflowName: 'agent-loop-main-workflow',
    });
    this.#assertAgenticLoopResumeOwnership({
      method: 'resumeNetwork',
      runId,
      runResourceId,
      requestContext: requestContextToUse,
      options: { memory: mergedOptions?.memory },
    });

    // Reserved keys from requestContext take precedence for security.
    // This allows middleware to securely set resourceId/threadId based on authenticated user,
    // preventing attackers from hijacking another user's memory by passing different values in the body.
    // Fork: with FGA configured only the request-context identity is trusted. Otherwise identity comes
    // from scopes when present (upstream #26593), else from the reserved keys then memory.
    const resourceIdFromContext = requestContextToUse.get(MASTRA_RESOURCE_ID_KEY) as string | undefined;
    const threadIdFromContext = requestContextToUse.get(MASTRA_THREAD_ID_KEY) as string | undefined;
    const hasScopeIdentity = (type: 'resource' | 'thread') =>
      resolvedScopes.scopes.some(scope => parseAgentScope(scope)?.type === type);
    const memoryThreadId =
      typeof mergedOptions?.memory?.thread === 'string'
        ? mergedOptions?.memory?.thread
        : mergedOptions?.memory?.thread?.id;
    const threadId = hasFga
      ? threadIdFromContext
      : hasScopeIdentity('thread')
        ? resolvedScopes.threadId
        : threadIdFromContext || memoryThreadId;
    const resourceId = hasFga
      ? resourceIdFromContext
      : hasScopeIdentity('resource')
        ? resolvedScopes.resourceId
        : resourceIdFromContext || mergedOptions?.memory?.resource;

    return await networkLoop({
      networkName: this.name,
      requestContext: requestContextToUse,
      runId,
      routingAgent: this,
      routingAgentOptions: {
        model: mergedOptions?.model,
        modelSettings: mergedOptions?.modelSettings,
        memory: mergedOptions?.memory,
      },
      generateId: context => this.#mastra?.generateId(context) || globalThis.crypto.randomUUID(),
      maxIterations: mergedOptions?.maxSteps || 1,
      messages: [],
      threadId,
      resourceId,
      resumeData,
      validation: mergedOptions?.completion,
      routing: mergedOptions?.routing,
      onIterationComplete: mergedOptions?.onIterationComplete,
      autoResumeSuspendedTools: mergedOptions?.autoResumeSuspendedTools,
      mastra: this.#mastra,
      onStepFinish: mergedOptions?.onStepFinish,
      onError: mergedOptions?.onError,
      onAbort: mergedOptions?.onAbort,
      abortSignal: mergedOptions?.abortSignal,
    });
  }

  /**
   * Approves a pending network tool call and resumes execution.
   * Used when `tool.requireApproval` is enabled to allow the agent to proceed with a tool call.
   *
   * @example
   * ```typescript
   * const stream = await agent.approveNetworkToolCall({
   *   runId: 'pending-run-id'
   * });
   *
   * for await (const chunk of stream) {
   *   console.log(chunk);
   * }
   * ```
   */
  async approveNetworkToolCall(options: Omit<MultiPrimitiveExecutionOptions, 'runId'> & { runId: string }) {
    const resumeOptions = { ...options } as typeof options & { __mastraNetworkToolApprovalResume: true };
    resumeOptions.__mastraNetworkToolApprovalResume = true;
    return this.resumeNetwork({ approved: true }, resumeOptions);
  }

  /**
   * Declines a pending network tool call and resumes execution.
   * Used when `tool.requireApproval` is enabled to allow the agent to proceed with a tool call.
   *
   * @example
   * ```typescript
   * const stream = await agent.declineNetworkToolCall({
   *   runId: 'pending-run-id'
   * });
   *
   * for await (const chunk of stream) {
   *   console.log(chunk);
   * }
   * ```
   */
  async declineNetworkToolCall(
    options: Omit<MultiPrimitiveExecutionOptions, 'runId'> & { runId: string; reason?: string },
  ) {
    const { reason, ...optionsWithoutReason } = options;
    const resumeOptions = {
      ...optionsWithoutReason,
      __mastraNetworkToolApprovalResume: true as const,
    };
    return this.resumeNetwork({ approved: false, ...(reason !== undefined ? { reason } : {}) }, resumeOptions);
  }

  async generate<
    OUTPUT extends StandardSchemaWithJSON<any, any>,
    T extends InferStandardSchemaOutput<OUTPUT> = InferStandardSchemaOutput<OUTPUT>,
  >(
    messages: MessageListInput,
    options: AgentExecutionOptionsBase<T> & {
      structuredOutput: PublicStructuredOutputOptions<T>;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<FullOutput<T>>;
  async generate<OUTPUT extends {}>(
    messages: MessageListInput,
    options: AgentExecutionOptionsBase<OUTPUT> & {
      structuredOutput: PublicStructuredOutputOptions<OUTPUT>;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<FullOutput<OUTPUT>>;
  async generate(
    messages: MessageListInput,
    options: AgentExecutionOptionsBase<unknown> & {
      structuredOutput?: never;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<FullOutput<TOutput>>;
  async generate<OUTPUT = TOutput>(messages: MessageListInput): Promise<FullOutput<OUTPUT>>;
  async generate<OUTPUT = TOutput>(
    messages: MessageListInput,
    options?: AgentExecutionOptionsBase<any> & {
      structuredOutput?: PublicStructuredOutputOptions<any>;
    } & { model?: DynamicArgument<MastraModelConfig> },
    executionMemoryId?: string,
  ): Promise<FullOutput<OUTPUT>> {
    assertNotMessagesWrapper(messages, { agentName: this.name, method: 'generate' });
    const clientObservability = this.#collectClientObservability(messages);
    this.#beginExecutionPolicy();
    if (this.#resolveExecutionEngine()) {
      this.#forwardClientObservability(clientObservability);
      return this.#generateDurable(messages, options as DurableAgentStreamOptions<TOutput>) as unknown as Promise<
        FullOutput<OUTPUT>
      >;
    }

    const requestContextToUse = options?.requestContext;
    const toolSurfaceFenceOwnerId = randomUUID();
    if (requestContextToUse) {
      await this.#assertAgentExecutionPreflight(requestContextToUse, { authorize: false, actor: options?.actor });
    }

    const defaultOptions = await this.getDefaultOptions({
      requestContext: requestContextToUse,
    });
    const mergedBaseOptions = deepMerge(
      withDefaultToolCallConcurrencyLimit(defaultOptions, options) as Record<string, unknown>,
      (options ?? {}) as Record<string, unknown>,
    ) as AgentExecutionOptions<any> & { model?: DynamicArgument<MastraModelConfig> };
    if (mergedBaseOptions.toolsetsMode === 'replace') {
      if (options?.toolsetsMode === 'replace') {
        mergedBaseOptions.toolsets = options.toolsets ?? {};
      } else if (options?.toolsets !== undefined) {
        mergedBaseOptions.toolsets = options.toolsets;
      }
    }
    if (requestContextToUse) {
      mergedBaseOptions.requestContext = requestContextToUse;
    } else {
      await this.#assertAgentExecutionPreflight(mergedBaseOptions.requestContext, {
        authorize: false,
        actor: mergedBaseOptions.actor,
      });
    }
    // Upstream (#26593): resolve the run's agent scopes after the fork's preflight; the
    // returned options carry a run-scoped request context copy when scopes exist.
    const { options: mergedOptions, resolved: resolvedScopes } = await this.#resolveRunScopes(mergedBaseOptions, {
      callScopes: options?.scopes,
      defaultScopes: defaultOptions?.scopes,
    });
    validateModelTimeoutSettings(mergedOptions.modelSettings?.timeout);

    // Pin the runId before execution so the replacement tool-surface fence can
    // be keyed (and later cleared/suspended) against a concrete run identifier.
    if (!mergedOptions.runId) {
      const target = this.#getThreadTarget(mergedOptions);
      mergedOptions.runId =
        this.#mastra?.generateId({
          idType: 'run',
          source: 'agent',
          entityId: this.id,
          threadId: target.threadId,
          resourceId: target.resourceId,
        }) || randomUUID();
    }

    await this.requireAgentExecutionFGA({
      requestContext: mergedOptions.requestContext,
      memory: mergedOptions.memory,
      runId: mergedOptions.runId,
      actor: mergedOptions.actor,
    });
    this.#forwardClientObservability(clientObservability);

    const llm = await this.getLLM({
      requestContext: mergedOptions.requestContext,
      model: mergedOptions.model as DynamicArgument<MastraModelConfig, TRequestContext> | undefined,
    });

    const modelInfo = llm.getModel();

    if (!isSupportedLanguageModel(modelInfo)) {
      const modelId = modelInfo.modelId || 'unknown';
      const provider = modelInfo.provider || 'unknown';
      const specVersion = modelInfo.specificationVersion;

      throw new MastraError({
        id: 'AGENT_GENERATE_V1_MODEL_NOT_SUPPORTED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text:
          specVersion === 'v1'
            ? `Agent "${this.name}" is using AI SDK v4 model (${provider}:${modelId}) which is not compatible with generate(). Please use AI SDK v5+ models or call the generateLegacy() method instead. See https://mastra.ai/en/docs/streaming/overview for more information.`
            : `Agent "${this.name}" has a model (${provider}:${modelId}) with unrecognized specificationVersion "${specVersion}". Supported versions: v1 (legacy), v2 (AI SDK v5), v3 (AI SDK v6), v4 (AI SDK v7). Please ensure your AI SDK provider is compatible with this version of Mastra.`,
        details: {
          agentName: this.name,
          modelId,
          provider,
          specificationVersion: specVersion,
        },
      });
    }

    const pubsub =
      (options as { _pubsub?: PubSub } | undefined)?._pubsub ?? this.getPubSub() ?? defaultAgentThreadPubSub;
    const reservation: ThreadTurnReservation = { owned: false };
    let output: MastraModelOutput<OUTPUT>;
    try {
      const preparedOptions = await this.#takeThreadTurn(mergedOptions, pubsub, reservation);
      const executeOptions = {
        ...preparedOptions,
        structuredOutput: mergedOptions.structuredOutput
          ? {
              ...mergedOptions.structuredOutput,
              // Convert PublicSchema to StandardSchemaWithJSON at API boundary
              // This follows the same pattern as Tool/Workflow constructors
              schema: toStandardSchema(mergedOptions.structuredOutput.schema),
              // PF-7309: recorded once from the caller's schema, before any normalization (or kept from upstream).
              sourceDecision: structuredOutputSourceDecision(mergedOptions.structuredOutput as { schema: unknown }),
            }
          : undefined,
        messages,
        resolvedScopes: resolvedScopes.scopes,
        methodType: 'generate',
        _toolSurfaceFenceOwnerId: toolSurfaceFenceOwnerId,
        // Use agent's maxProcessorRetries as default, allow options to override
        maxProcessorRetries: mergedOptions.maxProcessorRetries ?? this.#maxProcessorRetries,
      } as unknown as InnerAgentExecutionOptions<any>;

      const result = await this.#execute(executeOptions, executionMemoryId);

      if (result.status !== 'success') {
        if (result.status === 'failed') {
          throw new MastraError(
            {
              id: 'AGENT_GENERATE_FAILED',
              domain: ErrorDomain.AGENT,
              category: ErrorCategory.USER,
            },
            // pass original error to preserve stack trace
            result.error,
          );
        }
        throw new MastraError({
          id: 'AGENT_GENERATE_UNKNOWN_ERROR',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: 'An unknown error occurred while streaming',
        });
      }

      if (typeof result.result?.getFullOutput !== 'function') {
        throw new MastraError({
          id: 'AGENT_GENERATE_MALFORMED_RESULT',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.SYSTEM,
          text: 'Execution workflow produced a result without getFullOutput — this usually means the evented engine failed to deliver events (e.g. socket publish failure)',
        });
      }

      output = result.result as MastraModelOutput<OUTPUT>;
      // Not awaited: the registration settles when the run ends, and reading the output below is what ends it.
      this.#registerThreadTurn(output, preparedOptions, reservation);
    } catch (error) {
      if (mergedOptions.requestContext) {
        clearToolSurfaceFence(mergedOptions.requestContext, mergedOptions.runId, toolSurfaceFenceOwnerId);
      }
      this.#giveUpThreadTurn(reservation, mergedOptions.runId, pubsub);
      throw error;
    }

    let fullOutput: FullOutput<OUTPUT>;
    try {
      fullOutput = await output.getFullOutput();
    } catch (error) {
      if (mergedOptions.requestContext) {
        clearToolSurfaceFence(mergedOptions.requestContext, mergedOptions.runId, toolSurfaceFenceOwnerId);
      }
      throw error;
    }
    const error = fullOutput.error;

    if (error) {
      if (mergedOptions.requestContext) {
        clearToolSurfaceFence(mergedOptions.requestContext, mergedOptions.runId, toolSurfaceFenceOwnerId);
      }
      throw error;
    }

    if (mergedOptions.requestContext) {
      if (fullOutput.finishReason === 'suspended') {
        suspendToolSurfaceFence(mergedOptions.requestContext, mergedOptions.runId, toolSurfaceFenceOwnerId);
      } else {
        clearToolSurfaceFence(mergedOptions.requestContext, mergedOptions.runId, toolSurfaceFenceOwnerId);
      }
    }

    return fullOutput;
  }

  /**
   * @internal Test-only hook for duck-typed agents (e.g. harness v1 MockAgent) that
   * @internal Test-only hook for duck-typed agents (e.g. harness v1 MockAgent) that
   * override `stream()` without going through the real execution loop. Production
   * `Agent.stream()` registers its output via the same runtime path (§thread-stream-runtime).
   * Without this hook, signal-routed `subscribeToThread` consumers never see chunks
   * from test agents. Do not use outside of test mocks.
   */
  _internalRegisterStreamRun<OUTPUT = TOutput>(
    output: MastraModelOutput<OUTPUT>,
    streamOptions: AgentExecutionOptions<OUTPUT>,
  ): void {
    const pubsub =
      (streamOptions as { _pubsub?: PubSub })._pubsub ??
      this.#resolveThreadStreamPubSub({
        runId: output.runId,
        ...this.#getThreadTarget(streamOptions),
      }) ??
      this.getPubSub() ??
      defaultAgentThreadPubSub;
    const streamOptionsWithRunId = { ...streamOptions, runId: output.runId };
    const completion = agentThreadStreamRuntime.registerRun(
      this as Agent<any, any, any, any>,
      output,
      streamOptionsWithRunId,
      pubsub,
    );
    this.#rememberThreadStreamPubSub(streamOptionsWithRunId, pubsub);
    this.#trackThreadStreamPubSub(output, streamOptionsWithRunId, completion);
  }

  /**
   * Look up the `MastraModelOutput` for a run registered with the thread stream
   * runtime. Returns `undefined` if the run has finished and been cleared.
   * Signal-routed callers (e.g. harness v1 `Session.message()`) use this after
   * `sendSignal()` returns a `runId` to drain events from the run's output.
   */
  getRunOutput<OUTPUT = TOutput>(runId: string): MastraModelOutput<OUTPUT> | undefined {
    return agentThreadStreamRuntime.getRunOutput<OUTPUT>(
      runId,
      this.#resolveThreadStreamPubSub({ runId }) ?? this.getPubSub(),
    );
  }

  /**
   * Resolves with the `MastraModelOutput` for `runId` as soon as it is
   * registered with the thread stream runtime (or immediately if already
   * registered). Pairs with `sendSignal()` to give callers a handle to the
   * output without polling `getRunOutput()` until it returns non-undefined.
   *
   * The returned promise rejects if the run is rejected or aborted before it registers.
   * Callers waiting on optional/admission paths should still enforce their own deadline.
   */
  waitForRunOutput<OUTPUT = TOutput>(
    runId: string,
    options?: { abortSignal?: AbortSignal; signal?: AbortSignal },
  ): Promise<MastraModelOutput<OUTPUT>> {
    return agentThreadStreamRuntime.waitForRunOutput<OUTPUT>(
      runId,
      this.#resolveThreadStreamPubSub({ runId }) ?? this.getPubSub(),
      options?.abortSignal ?? options?.signal,
    );
  }

  subscribeToThread<OUTPUT = TOutput>(
    options: AgentSubscribeToThreadOptions & { withRunStatus: true; withInitialHistory: true | { perPage?: number } },
  ): Promise<AgentThreadSubscription<OUTPUT, true, true>>;
  subscribeToThread<OUTPUT = TOutput>(
    options: AgentSubscribeToThreadOptions & { withRunStatus: true; withInitialHistory?: false },
  ): Promise<AgentThreadSubscription<OUTPUT, false, true>>;
  subscribeToThread<OUTPUT = TOutput>(
    options: AgentSubscribeToThreadOptions & { withRunStatus: true },
  ): Promise<AgentThreadSubscription<OUTPUT, boolean, true>>;
  subscribeToThread<OUTPUT = TOutput>(
    options: AgentSubscribeToThreadOptions & { withRunStatus?: false; withInitialHistory: true | { perPage?: number } },
  ): Promise<AgentThreadSubscription<OUTPUT, true>>;
  subscribeToThread<OUTPUT = TOutput>(
    options: AgentSubscribeToThreadOptions & { withRunStatus?: false; withInitialHistory?: false },
  ): Promise<AgentThreadSubscription<OUTPUT>>;
  subscribeToThread<OUTPUT = TOutput>(
    options: AgentSubscribeToThreadOptions & { withRunStatus?: false },
  ): Promise<AgentThreadSubscription<OUTPUT, boolean>>;
  subscribeToThread<OUTPUT = TOutput>(
    options: AgentSubscribeToThreadOptions,
  ): Promise<AgentThreadSubscription<OUTPUT, boolean, boolean>>;
  async subscribeToThread<OUTPUT = TOutput>(
    options: AgentSubscribeToThreadOptions,
  ): Promise<AgentThreadSubscription<OUTPUT, boolean, boolean>> {
    const pubsub = this.#resolveThreadStreamPubSub(options) ?? this.getPubSub();
    return agentThreadStreamRuntime.subscribeToThread<OUTPUT>(this.#getThreadRuntimeAgent(), options, pubsub);
  }

  async claimThreadOwnership<OUTPUT = TOutput>(options: {
    resourceId: string;
    threadId: string;
    streamOptions?:
      | AgentExecutionOptions<OUTPUT>
      | (() => AgentExecutionOptions<OUTPUT> | Promise<AgentExecutionOptions<OUTPUT>>);
    peer?: false | AgentClaimThreadPeerOptions;
    /**
     * Called when another process asks to claim this thread. Return `true` to
     * transfer the claim to that requester when leasing is available, or release
     * it on lease-less transports.
     */
    yieldOwnership?: () => boolean;
    /** Called after this claim has been transferred or released for the requester. */
    onOwnershipYielded?: () => void;
    /** Called when lease renewal proves that another live owner has taken this claim. */
    onOwnershipLost?: () => void;
  }): Promise<{ claimed: boolean; unsubscribe: () => void }> {
    return agentThreadStreamRuntime.claimThreadOwnership(
      this.#getThreadRuntimeAgent(),
      options as Parameters<typeof agentThreadStreamRuntime.claimThreadOwnership>[1],
      this.getPubSub(),
    );
  }

  updateThreadPeerAdvertisement(options: {
    resourceId: string;
    threadId: string;
    peer: AgentUpdateThreadPeerOptions;
  }): boolean {
    return agentThreadStreamRuntime.updateThreadPeerAdvertisement(
      this as Agent<any, any, any, any>,
      options,
      this.getPubSub(),
    );
  }

  async discoverThreadPeers(options?: DiscoverAgentThreadPeersOptions): Promise<AgentThreadPeerAdvertisement[]> {
    return agentThreadStreamRuntime.discoverThreadPeers(options, this.getPubSub(), this.#getThreadRuntimeAgent());
  }

  getActiveThreadRunId(options: AgentThreadIdentityOptions): string | undefined {
    return agentThreadStreamRuntime.getActiveThreadRunId(options, this.getPubSub());
  }

  listActiveThreadRuns(): ActiveThreadRun[] {
    return agentThreadStreamRuntime.listActiveThreadRuns(this.getPubSub());
  }

  /**
   * The resource and thread that a `runId`-only `sendSignal`, `sendMessage` or `queueMessage`
   * target resolves to, or undefined when this process doesn't track the run. Servers use it to
   * check that a caller owns the run before sending to it. Core rejects a target whose `resourceId` doesn't own
   * its `runId`, but that is a consistency check, not authorization: Core doesn't know who is calling and trusts a
   * `runId`-only target. Callers that take `runId` from untrusted input must authenticate the caller and compare
   * this owner with the caller's trusted resource before sending.
   */
  getThreadRunTarget(runId: string): { resourceId?: string; threadId: string } | undefined {
    return agentThreadStreamRuntime.getThreadRunTarget(runId, this.getPubSub());
  }

  /**
   * Lists suspended agent runs from workflow snapshot storage — runs waiting on
   * a tool-call approval (`requireApproval` / `requireToolApproval`) or on a
   * tool that called `suspend()`.
   *
   * Unlike {@link getActiveThreadRunId}, which only knows about runs started by the
   * current process, this is backed by storage: it works after a server restart and
   * across multiple server instances. Pass the returned `runId` to `resumeStream()`,
   * `approveToolCall()`, or `declineToolCall()`.
   *
   * Results are scoped to runs started by this agent: snapshots persist the owning
   * agent's id, and runs whose snapshots carry a different id are skipped. Filter by
   * `threadId`/`resourceId` to scope results to a conversation.
   *
   * Storage pagination is offset-based, so concurrent changes or rows with tied sort
   * values can make a multi-page discovery reflect the storage adapter's ordering
   * rather than a transactional snapshot.
   *
   * @example
   * ```typescript
   * const { runs } = await agent.listSuspendedRuns({ threadId, resourceId });
   * if (runs[0]) {
   *   await agent.approveToolCall({ runId: runs[0].runId });
   * }
   * ```
   */
  async listSuspendedRuns(options: AgentListSuspendedRunsOptions = {}): Promise<AgentListSuspendedRunsResult> {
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
        id: 'AGENT_LIST_SUSPENDED_RUNS_INVALID_PER_PAGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" listSuspendedRuns() requires perPage to be a positive integer.`,
        details: { agentName: this.name, perPage },
      });
    }
    if (page !== undefined && (!Number.isInteger(page) || page < 0)) {
      throw new MastraError({
        id: 'AGENT_LIST_SUSPENDED_RUNS_INVALID_PAGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" listSuspendedRuns() requires page to be a non-negative integer.`,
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
        text: `Agent "${this.name}" listSuspendedRuns() requires a verified resource id.`,
        details: { agentName: this.name },
      });
    }
    if (typeof contextResourceId === 'string' && resourceId && contextResourceId !== resourceId) {
      throw new MastraError({
        id: 'AGENT_LIST_SUSPENDED_RUNS_OWNER_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" listSuspendedRuns() cannot list a different resource.`,
        details: { agentName: this.name },
      });
    }
    if (typeof contextThreadId === 'string' && threadId && contextThreadId !== threadId) {
      throw new MastraError({
        id: 'AGENT_LIST_SUSPENDED_RUNS_THREAD_MISMATCH',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" listSuspendedRuns() cannot list a different thread.`,
        details: { agentName: this.name },
      });
    }
    const scopedResourceId =
      typeof contextResourceId === 'string' && contextResourceId.trim().length > 0 ? contextResourceId : resourceId;
    const scopedThreadId =
      typeof contextThreadId === 'string' && contextThreadId.trim().length > 0 ? contextThreadId : threadId;
    await this.#assertAgentExecutionPreflight(requestContext, {
      memory: scopedThreadId
        ? {
            ...(scopedResourceId ? { resource: scopedResourceId } : {}),
            thread: scopedThreadId,
          }
        : undefined,
    });

    const effectiveMastra = this.#mastra ?? (await this.#getOrCreateEphemeralMastra());
    const workflowsStore = await effectiveMastra?.getStorage()?.getStore('workflows');
    if (!workflowsStore) {
      throw new MastraError({
        id: 'AGENT_LIST_SUSPENDED_RUNS_NO_STORAGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text:
          `Agent "${this.name}" listSuspendedRuns() requires storage to discover suspended runs. ` +
          `Register the agent on a Mastra instance with persistent storage (e.g. PostgreSQL, LibSQL).`,
        details: { agentName: this.name },
      });
    }

    // resourceId is a storage column and threadId is a best-effort JSON-path
    // filter, so push both down to narrow the query where the adapter supports
    // them. The in-process checks below stay as the correctness backstop:
    // adapters silently skip filters they can't evaluate (missing column,
    // non-JSON snapshot storage) and return a superset, and rows persisted
    // before the resourceId column was populated carry the resource only in
    // the snapshot. Scan in bounded pages.
    // Fork (PF-4163, PF-4402 user decision): a plain Agent scans only its own
    // `agentic-loop` workflow so bare durable rows cannot bypass the snapshot-pair
    // consistency fence. When native durable execution is configured on this Agent,
    // also scan `durable-agentic-loop` using the same outer/nested pair fence that
    // DurableAgent enforces.
    const storagePageSize = 100;
    const isPaginated = perPage !== undefined && page !== undefined;
    const firstRequestedMatch = isPaginated ? page * perPage : 0;
    const pastLastRequestedMatch = isPaginated ? firstRequestedMatch + perPage : Number.POSITIVE_INFINITY;
    const matchedRuns: AgentRun[] = [];
    let total = 0;

    for (const workflowName of ['agentic-loop']) {
      for (let storagePage = 0; ; storagePage++) {
        const { runs } = await workflowsStore.listWorkflowRuns({
          workflowName,
          status: 'suspended',
          resourceId: scopedResourceId,
          threadId,
          fromDate,
          toDate,
          perPage: storagePageSize,
          page: storagePage,
        });

        for (const run of runs) {
          let snapshot: any = run.snapshot;
          if (typeof snapshot === 'string') {
            try {
              snapshot = JSON.parse(snapshot) as WorkflowRunState;
            } catch {
              continue;
            }
          }
          if (snapshot?.status !== 'suspended') continue;
          if (this.#getAgenticLoopSnapshotAgentId(snapshot) !== this.id) continue;

          const memoryInfo = this.#getAgenticLoopSnapshotMemoryInfo(snapshot);
          if (memoryInfo === null) continue;
          const runThreadId = memoryInfo?.threadId;
          if (run.resourceId && memoryInfo?.resourceId && run.resourceId !== memoryInfo.resourceId) continue;
          const runResourceId = run.resourceId ?? memoryInfo?.resourceId;
          if (scopedThreadId && runThreadId !== scopedThreadId) continue;
          if (scopedResourceId && runResourceId !== scopedResourceId) continue;
          const suspendedToolCalls = this.#getAgenticLoopSuspendedToolCalls(snapshot);
          if (suspendedToolCalls.hasLabelConflict) continue;

          const matchingIndex = total++;
          if (matchingIndex < firstRequestedMatch || matchingIndex >= pastLastRequestedMatch) continue;
          matchedRuns.push({
            runId: run.runId,
            status: 'suspended',
            workflowName: 'agentic-loop',
            threadId: runThreadId,
            resourceId: runResourceId,
            suspendedAt: run.updatedAt,
            toolCalls: suspendedToolCalls.toolCalls,
          });
        }

        if (runs.length < storagePageSize) break;
      }
    }

    if (this.#resolveExecutionEngine()) {
      const [{ runs: durableRuns }, { runs: nestedRuns }] = await Promise.all([
        workflowsStore.listWorkflowRuns({
          workflowName: DurableStepIds.AGENTIC_LOOP,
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
      const nestedRunsById = new Map(nestedRuns.map(run => [run.runId, run]));
      for (const run of durableRuns) {
        let snapshot: any = run.snapshot;
        if (typeof snapshot === 'string') {
          try {
            snapshot = JSON.parse(snapshot);
          } catch {
            continue;
          }
        }
        if (snapshot?.status !== 'suspended') continue;
        const input = getDurableWorkflowInput(snapshot);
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

        const nestedRunId = resolveNestedExecutionRunId(run.runId, snapshot);
        const nestedRun = nestedRunId ? nestedRunsById.get(nestedRunId) : nestedRunsById.get(run.runId);
        let nestedSnapshot: any = nestedRun?.snapshot;
        if (typeof nestedSnapshot === 'string') {
          try {
            nestedSnapshot = JSON.parse(nestedSnapshot);
          } catch {
            continue;
          }
        }
        if (!durableSnapshotPairIsConsistent(run.runId, run, snapshot, nestedRun, nestedSnapshot)) continue;

        const matchingIndex = total++;
        if (matchingIndex < firstRequestedMatch || matchingIndex >= pastLastRequestedMatch) continue;
        matchedRuns.push({
          runId: run.runId,
          status: 'suspended',
          workflowName: DurableStepIds.AGENTIC_LOOP,
          threadId: runThreadId,
          resourceId: runResourceId,
          suspendedAt: run.updatedAt,
          toolCalls: getDurableSuspendedToolCalls(snapshot, nestedSnapshot).toolCalls,
        });
      }
    }

    return { runs: matchedRuns, total };
  }

  /** @internal Allows server adapters to detect thread-wide cancellation and clear-on-abort support. */
  get __supportsThreadSignalCancellation(): boolean {
    return true;
  }

  /**
   * @internal Whether a finished background task is already handled by an
   * `untilIdle` stream: one is open for the thread and will report it, or the
   * caller stopped the stream that was waiting for it.
   */
  __untilIdleHandlesBackgroundTask(threadId: string, resourceId: string, taskId: string): boolean {
    return untilIdleHandlesBackgroundTask(this.activeStreamUntilIdle, threadId, resourceId, taskId);
  }

  /**
   * @internal Tells the agent that a deferred background task on a thread has
   * finished and its result is now on the tool call. An open `untilIdle` stream
   * for the thread already reports it with its own follow-up turn, and a caller
   * that stopped the stream waiting for the task doesn't want a reply, so this
   * does nothing then. It also does nothing when the background task config
   * sets `notifyAgentOnFinish: false`. Otherwise it sends a signal to the thread: an active run gets
   * it on its next step, and an idle thread wakes so the agent can report the
   * outcome. The signal names the tool call, never the result: the result is
   * already in the thread, and tool output may hold data that must not be
   * copied into a prompt.
   */
  async __notifyBackgroundTaskFinished(params: {
    threadId: string;
    resourceId: string;
    taskId: string;
    toolCallId: string;
    toolName: string;
    status: 'completed' | 'failed';
    /** The dispatching run's request context, so a woken run resolves model, instructions and memory as it did. */
    requestContext?: RequestContext;
  }): Promise<void> {
    const { threadId, resourceId, taskId, toolCallId, toolName, status } = params;
    if (this.#mastra?.backgroundTaskManager?.config.notifyAgentOnFinish === false) return;
    if (this.__untilIdleHandlesBackgroundTask(threadId, resourceId, taskId)) return;
    const outcome = status === 'completed' ? 'completed' : 'failed';
    // A copy, so later writes by the finished run don't reach the woken one. A tool's
    // schema-transformed view is copied in its input form: the woken run validates it again.
    const requestContext = params.requestContext
      ? new RequestContext((getRequestContextInputSource(params.requestContext) ?? params.requestContext).entries())
      : undefined;
    const ifIdleStreamOptions = requestContext ? { streamOptions: { requestContext } } : {};
    const signal: AgentSignal = {
      type: 'notification',
      tagName: 'background-task',
      contents:
        `Background task ${taskId} for tool call ${toolCallId} (${toolName}) has ${outcome}. ` +
        `It ran as a background task: when called, the tool returned only a placeholder with the task id, and ` +
        `that placeholder has now been replaced with the task's ${status === 'completed' ? 'result' : 'error'}. ` +
        `Earlier messages saying it was running, and the task id they quoted, were correct; don't correct them. ` +
        `Tell the user the outcome. Do not call the tool again for it.`,
      attributes: { taskId, toolCallId, toolName, status },
    };
    try {
      const result = this.sendSignal<unknown>(signal, {
        threadId,
        resourceId,
        ifActive: { behavior: 'deliver' },
        ifIdle: { behavior: 'wake', ...ifIdleStreamOptions },
      });
      const accepted = await result.accepted;
      // Another agent's run holds the thread (e.g. waiting for approval, or in another
      // process). Queue the notice so it starts this agent's run once that run ends.
      if (accepted.action === 'blocked' && accepted.reason === 'thread-blocked') {
        const queued = { ...signal, id: result.signal.id };
        const target = {
          threadId,
          resourceId,
          ...(requestContext ? { ifIdle: { streamOptions: { requestContext } } } : {}),
        };
        // Queueing is refused too while the lease is held by a suspended run this process
        // evicted, or is mid-handover. Both clear within a lease TTL, and nothing else
        // reports this task, so try again until then.
        const deadline = Date.now() + 2 * AGENT_LEASE_TTL_MS;
        for (;;) {
          const queuedAccepted = await this.queueSignal<unknown>(queued, target).accepted;
          if (queuedAccepted.action !== 'blocked' || queuedAccepted.reason !== 'thread-blocked') break;
          if (Date.now() >= deadline) {
            this.logger.warn('Could not notify the agent that a background task finished: the thread stayed blocked', {
              taskId,
              toolCallId,
            });
            break;
          }
          await new Promise(resolve => setTimeout(resolve, AGENT_LEASE_RENEW_INTERVAL_MS));
        }
      }
    } catch (error) {
      this.logger.warn('Could not notify the agent that a background task finished', {
        taskId,
        toolCallId,
        error,
      });
    }
  }

  abortThreadStream(options: AgentAbortThreadOptions): boolean {
    const aborted = this.#abortThreadStreamLocally(options);
    // The synchronous API cannot report the asynchronous lease-owner lookup.
    if (!aborted && !options.localOnly && this.#engine().abortsRemoteExecutors) {
      void this.#abortThreadLeaseOwner(options).catch(error => {
        this.#mastra?.getLogger?.()?.warn?.('Failed to abort durable agent thread run on another process', {
          agentId: this.id,
          threadId: options.threadId,
          error: error instanceof Error ? error.message : String(error),
        });
      });
    }
    return aborted;
  }

  #abortThreadStreamLocally(options: AgentAbortThreadOptions): boolean {
    const scopeKey = `${options.threadId ?? ''}|${options.resourceId ?? ''}`;
    const wrapperClose = getScopeStreamSlot(this.activeStreamUntilIdle, scopeKey, options.expectedRunId);
    if (wrapperClose) {
      wrapperClose();
      return true;
    }
    const pubsub = this.#resolveThreadStreamPubSub(options) ?? this.getPubSub();
    // Aborting releases the lease, so resolve its run first.
    const runId = agentThreadStreamRuntime.getActiveThreadRunId(options, pubsub);
    const parked = !!runId && agentThreadStreamRuntime.isRunParked(runId, pubsub);
    const runtimeBindingId = runId ? this.#heldRuntimeBindingId(runId) : undefined;
    let closing: Promise<unknown> | undefined;
    const aborted = agentThreadStreamRuntime.abortThread(
      options,
      this.getPubSub(),
      options.localOnly
        ? undefined
        : parkedRunId => (closing = this.#closeParkedRunSignals(parkedRunId, runtimeBindingId)),
      options.localOnly || !runId ? undefined : () => this.#stopParkedThreadRun(runId, runtimeBindingId, closing),
    );
    // A parked produced run, held here or by another process, is canceled in storage, so a concurrent resume elsewhere
    // either wins or finds it canceled, and its thread gets the abort and its end from the cancel's announcement.
    const parkedProduced = aborted && parked && !options.localOnly && this.#producesThreadStream(false);
    if (aborted && parked && !options.localOnly) void this.#stopParkedThreadRun(runId, runtimeBindingId, closing);
    if (aborted && runId && !options.localOnly && !parkedProduced) {
      const engine = this.#engine();
      if (engine.abortsRemoteExecutors) {
        engine.abortLocalExecution(runId, this.executionRunRegistry, this.#mastra);
        if (this.#producesThreadStream(false)) void this.#stopRunOnWorkers(runId, runtimeBindingId);
        else void this.requestRemoteAbort(runId);
      }
    }
    return aborted;
  }

  /**
   * Stop a run that workers execute, over its control topic, until the run no longer runs. The starting process of a
   * produced run may be gone, so no process with a record of the run forwards the stop, and one request can fall
   * between two steps, before the process that runs the next step listens. Any listening process acknowledges, but
   * it only stops its own work: with several workers the next step can run in one that never heard the stop, so the
   * request repeats until the run's snapshot leaves `running`. A worker that applies it ends the run with its own
   * `abort` and `finish` and a `canceled` end; nothing else ends it. Gives up after {@link PRODUCED_STOP_TIMEOUT_MS}.
   * @param runtimeBindingId - The execution to stop, resolved from `runId` when the caller doesn't know it
   * @returns Whether any process acknowledged the stop
   */
  async #stopRunOnWorkers(runId: string, runtimeBindingId?: string): Promise<boolean> {
    const pubsub = this.__getStreamBus(true)?.forRun(this.__usesSharedRunLog()).pubsub;
    if (!pubsub) return false;
    const deadline = Date.now() + PRODUCED_STOP_TIMEOUT_MS;
    let acknowledged = false;
    try {
      while (Date.now() < deadline) {
        if (!runtimeBindingId) {
          runtimeBindingId = this.#resolveRuntimeBindingId(runId) ?? (await this.#resolveStoredRuntimeBindingId(runId));
        }
        // An unanswered request waits a moment for its acknowledgement, which spaces the repeats; an answered one
        // returns at once, so the repeat after it waits as long.
        const stopAcked = runtimeBindingId
          ? await requestBoundAcknowledgedAbort(pubsub, runId, runtimeBindingId).catch(() => false)
          : await requestAcknowledgedAbort(pubsub, runId).catch(() => false);
        if (stopAcked) {
          acknowledged = true;
          await new Promise(resolve => setTimeout(resolve, PRODUCED_STOP_REPEAT_MS));
        }
        // The run's status lives on its stored run record. A read can find no status while a step's result is being
        // saved, which says nothing about the run's end, so only a status other than running stops the repeats, or a
        // record that is gone: a run that ended canceled has its snapshot deleted by its settle.
        const store = await this.#mastra?.getStorage()?.getStore('workflows');
        const status = await store
          ?.loadWorkflowRunStatus({ workflowName: DurableStepIds.AGENTIC_LOOP, runId })
          .catch(() => undefined);
        if (status && status !== 'running' && status !== 'pending' && status !== 'waiting') return acknowledged;
        if (!status && store) {
          const record = await store
            .getWorkflowRunById({ runId, workflowName: DurableStepIds.AGENTIC_LOOP })
            .catch(() => undefined);
          if (record === null) return acknowledged;
        }
      }
    } catch (error) {
      this.logger.warn('Failed to stop a durable run on its workers', { runId, error });
    }
    return acknowledged;
  }

  /** Finish the abort of a run the thread runtime released while it was parked. Best effort: a failure is logged. */
  async #stopParkedThreadRun(
    runId: string,
    runtimeBindingId: string | undefined,
    closing?: Promise<unknown>,
  ): Promise<void> {
    try {
      if (this.#producesThreadStream(false)) await this.#stopParkedProducedRun(runId, runtimeBindingId, closing);
      else await this.#deleteAbortedSuspendedRun(runId, runtimeBindingId, closing);
    } catch (error) {
      this.logger.warn('Failed to stop a parked durable run', { runId, error });
    }
  }

  /**
   * Stop a parked produced run through {@link cancelParkedExecution}, which writes the abort and the run's end to the
   * stream it is parked in. The holder's relay publishes no `run-aborted` for a produced stream, so this announcement
   * is the one end followers get.
   *
   * The runtime counts a run as parked once it read the approval part, which can be before a worker saved the
   * suspension. While the stored run still runs, the stop goes to its workers, repeated until the run leaves running,
   * and the cancel is tried again once: it succeeds if the run parked meanwhile, and a run its workers stopped has
   * already ended on its own.
   * @param runtimeBindingId - The execution to stop, or `undefined` for the one stored under `runId` now
   * @param closing - The close of the run's stored signals the runtime already started when it released the run here
   */
  async #stopParkedProducedRun(
    runId: string,
    runtimeBindingId: string | undefined,
    closing?: Promise<unknown>,
  ): Promise<void> {
    runtimeBindingId ??= await this.#resolveStoredRuntimeBindingId(runId);
    if (await this.cancelParkedExecution(runId, runtimeBindingId, { closing })) return;
    if ((await this.#storedRunStatus(runId)) !== 'running') return;
    await this.#stopRunOnWorkers(runId, runtimeBindingId);
    await this.cancelParkedExecution(runId, runtimeBindingId, { closing });
  }

  /**
   * Stop the parked execution an abort names: cancel it in storage, which only succeeds while that execution is still
   * parked there, close its stored signals, then publish its abort, so observers on every server end. The stored run
   * stays, canceled: that is what stops another server from resuming it. Rejects when storage can't take the cancel.
   * @param runtimeBindingId - The execution to stop, or `undefined` for the one stored under `runId` now
   * @param options.closing - A close of the run's stored signals that already started
   * @param options.announce - `false` leaves observers attached until an answer to the run is refused, as
   * `abortRunStream()` does for a run without a thread
   * @returns Whether this call canceled the run
   */
  protected async cancelParkedExecution(
    runId: string,
    runtimeBindingId: string | undefined,
    {
      closing,
      announce = true,
      strictIdentity,
    }: {
      closing?: Promise<unknown>;
      announce?: boolean;
      strictIdentity?: StrictCancelIdentity;
    } = {},
  ): Promise<boolean> {
    // Read before the first await: the abort's own cleanup can drop or replace the registry entry.
    const segment =
      runtimeBindingId === undefined ? undefined : getExecutionSegment(runId, runtimeBindingId, this.#mastra);
    const initialLocalEntry = this.executionRunRegistry.get(runId);
    const initialGlobalEntry = getRunRegistryEntry(runId, this.#mastra);
    const entryMatchesTarget = (entry: RunRegistryEntry | undefined): entry is RunRegistryEntry => {
      if (!entry) return false;
      if (runtimeBindingId !== undefined) return entry.runtimeBindingId === runtimeBindingId;
      if (strictIdentity !== undefined) {
        return (
          entry.runtimeBindingId === undefined &&
          (entry.agentId === undefined ||
            strictIdentity.expectedAgentId === undefined ||
            entry.agentId === strictIdentity.expectedAgentId)
        );
      }
      return true;
    };
    let targetGlobalEntry = entryMatchesTarget(initialGlobalEntry) ? initialGlobalEntry : undefined;
    let targetRemoteAbortListener = targetGlobalEntry?.remoteAbortListener;
    const runPubSub = this.#runPubSub(runId);
    const preCancelGeneration =
      targetGlobalEntry?.executionFence?.generation ??
      getExecutionClaim(targetGlobalEntry?.requestContext, runId)?.generation ??
      (runtimeBindingId === undefined ||
      agentThreadStreamRuntime.getThreadRunBindingId(runId, runPubSub) === runtimeBindingId
        ? agentThreadStreamRuntime.getThreadRunGeneration(runId, runPubSub)
        : undefined);
    const executionKey = canceledRunExecutionKey(runId, runtimeBindingId, strictIdentity?.expectedExecutionGeneration);
    // Register the per-execution settlement BEFORE awaiting cancelParkedRun so concurrent
    // deletion paths (`#deleteAbortedSuspendedRun`, `cancelFencedSuspendedRun`) always wait
    // for cancellation + signal close + terminal publication before freeing the run ID.
    let settleInFlight!: () => void;
    const barrier = new Promise<void>(resolve => {
      settleInFlight = resolve;
    });
    const barriers = this.#inFlightParkedCancels.get(executionKey) ?? new Set<Promise<void>>();
    barriers.add(barrier);
    this.#inFlightParkedCancels.set(executionKey, barriers);
    try {
      if (segment) await this.#storedRunSettledBy(runId, segment);
      let canceledSnapshot: WorkflowRunState | undefined;
      let preCancelOwnershipGen: number | undefined;
      let workflowsFenced = false;
      if (
        !(await this.executionEngine.cancelParkedRun(runId, runtimeBindingId, strictIdentity, info => {
          canceledSnapshot = info.snapshot;
          preCancelOwnershipGen = info.preCancelOwnershipGen;
          workflowsFenced = info.workflowsFenced;
        }))
      ) {
        return false;
      }
      // Best effort: the canceled run's end must reach its followers even when its stored signals cannot be closed.
      let signalCloseGeneration: number | undefined;
      let signalCloseIdentityMismatch = false;
      try {
        await (closing ??
          this.#closeParkedRunSignals(runId, runtimeBindingId, {
            strictIdentity,
            onClaimGeneration: gen => {
              signalCloseGeneration = gen;
            },
            onIdentityMismatch: () => {
              signalCloseIdentityMismatch = true;
            },
          }));
      } catch (error) {
        this.logger.warn('Failed to close the stored signals of a canceled parked run', { runId, error });
      }
      // Storage established that `runId` was replaced or deleted before signal close could act on this execution:
      // suppress terminal publication and listener cleanup so a replacement execution's topic and listeners stay intact.
      if (signalCloseIdentityMismatch) return true;
      // A later run that took the id meanwhile shares the run's topic, and this abort would end it.
      if (runtimeBindingId !== undefined && this.#isRunIdReboundFrom(runId, runtimeBindingId)) return true;
      let verifiedAfterSnapshot: WorkflowRunState | null | undefined;
      if (runtimeBindingId === undefined && strictIdentity !== undefined) {
        // Revalidate that the stored row and local registries still name our canceled legacy
        // unbound execution before run-ID-scoped terminal announcement or listener cleanup.
        // Retry once on transient storage read errors before giving up.
        const after = await this.executionEngine
          .loadRunSnapshot(runId)
          .catch(() => this.executionEngine.loadRunSnapshot(runId).catch(() => undefined));
        const afterInput = after ? getDurableWorkflowInput(after) : undefined;
        const currentLocal = this.executionRunRegistry.get(runId);
        const currentGlobal = getRunRegistryEntry(runId, this.#mastra);
        const hasForeignLocalThreadOwner =
          strictIdentity.expectedAgentId !== undefined &&
          agentThreadStreamRuntime.hasForeignLocalRunOwner(runId, strictIdentity.expectedAgentId, runPubSub);
        const stillSameCanceledUnbound =
          after?.status === 'canceled' &&
          afterInput?.runId === runId &&
          (strictIdentity.expectedAgentId === undefined || afterInput.agentId === strictIdentity.expectedAgentId) &&
          afterInput.runtimeBindingId === undefined &&
          (strictIdentity.expectedExecutionGeneration === undefined ||
            after.executionGeneration === strictIdentity.expectedExecutionGeneration) &&
          (!currentLocal || (currentLocal === initialLocalEntry && currentLocal.runtimeBindingId === undefined)) &&
          (!currentGlobal || (currentGlobal === initialGlobalEntry && currentGlobal.runtimeBindingId === undefined)) &&
          !hasForeignLocalThreadOwner;
        if (!stillSameCanceledUnbound) return true;
        verifiedAfterSnapshot = after;
      }
      if (!targetGlobalEntry && runtimeBindingId !== undefined) {
        const currentGlobal = getRunRegistryEntry(runId, this.#mastra);
        if (currentGlobal && currentGlobal.runtimeBindingId === runtimeBindingId) {
          targetGlobalEntry = currentGlobal;
          targetRemoteAbortListener = currentGlobal.remoteAbortListener;
        }
      } else if (
        targetGlobalEntry &&
        !targetRemoteAbortListener &&
        runtimeBindingId !== undefined &&
        targetGlobalEntry.runtimeBindingId === runtimeBindingId
      ) {
        targetRemoteAbortListener = targetGlobalEntry.remoteAbortListener;
      }
      // Capture any produced thread target for THIS execution before announcing so asynchronous
      // terminal publication cannot later select a replacement run's claim.
      const shouldAnnounce = announce && !this.#inFlightStoppedDeletes.get(executionKey)?.size;
      const snapshotForTarget = verifiedAfterSnapshot !== undefined ? verifiedAfterSnapshot : canceledSnapshot;
      const producedWrite = shouldAnnounce
        ? this.#producesThreadStream(false)
          ? ((await this.#producedRunWrite(runId, {
              latest: true,
              ...(snapshotForTarget !== undefined ? { snapshot: snapshotForTarget } : {}),
              runtimeBindingId,
              strictIdentity,
            })) ?? null)
          : null
        : undefined;
      if (runtimeBindingId !== undefined && this.#isRunIdReboundFrom(runId, runtimeBindingId)) return true;
      const canceledClaimGen = snapshotForTarget?.requestContext
        ? getExecutionClaim(new RequestContext<unknown>(Object.entries(snapshotForTarget.requestContext)), runId)
            ?.generation
        : undefined;
      const baseGeneration =
        producedWrite?.claim.generation ?? canceledClaimGen ?? preCancelGeneration ?? preCancelOwnershipGen;
      const abortGeneration =
        signalCloseGeneration !== undefined
          ? Math.max(baseGeneration ?? 0, signalCloseGeneration)
          : baseGeneration !== undefined
            ? baseGeneration
            : workflowsFenced
              ? 0
              : undefined;
      this.forgetStoppedRun(runId);
      const resolvedExecutionGeneration =
        strictIdentity?.expectedExecutionGeneration ?? snapshotForTarget?.executionGeneration;
      if (shouldAnnounce && !this.#inFlightStoppedDeletes.get(executionKey)?.size) {
        await this.#durableRuntime.announceCanceledRun(
          runId,
          runtimeBindingId,
          this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub,
          this.#canceledRunTerminal(runId, producedWrite),
          abortGeneration,
          resolvedExecutionGeneration,
        );
      }
      // Only detach the exact listener captured for this execution before announcement, never a
      // replacement listener installed on a new entry or stamped onto an existing placeholder.
      if (targetGlobalEntry && targetRemoteAbortListener) {
        await releaseRemoteAbortListener(runId, this.#mastra, {
          entry: targetGlobalEntry,
          listener: targetRemoteAbortListener,
        });
      }
      return true;
    } finally {
      settleInFlight();
      const current = this.#inFlightParkedCancels.get(executionKey);
      if (current) {
        current.delete(barrier);
        if (current.size === 0) this.#inFlightParkedCancels.delete(executionKey);
      }
    }
  }

  /** Wait until all `cancelParkedExecution` barriers and in-flight abort terminal publications for `executionKey` settle. */
  async #waitForParkedCancelBarriers(
    runId: string,
    runtimeBindingId: string | undefined,
    executionGeneration?: string,
  ): Promise<boolean> {
    const executionKey = canceledRunExecutionKey(runId, runtimeBindingId, executionGeneration);
    for (;;) {
      const barriers = this.#inFlightParkedCancels.get(executionKey);
      const pendingCancels = barriers ? [...barriers] : [];
      const pendingTerminal = this.#durableRuntime.pendingCanceledRunTerminal(
        runId,
        runtimeBindingId,
        executionGeneration,
      );
      if (pendingCancels.length === 0 && !pendingTerminal) return true;
      if (pendingCancels.length > 0) {
        await Promise.allSettled(pendingCancels);
      }
      if (pendingTerminal) {
        try {
          await pendingTerminal;
        } catch {
          return false;
        }
      }
    }
  }

  /** Drop this process's instance of a run that was canceled while it was parked, so a later run can take its id. */
  protected forgetStoppedRun(runId: string): void {
    this.executionEngine.forgetStoppedRun(runId);
  }

  /** Delete the rows of a parked durable execution an abort stopped, and this process's instance of it. */
  async #deleteStoppedRun(
    runId: string,
    runtimeBindingId: string,
    options?: { guardedOnly?: boolean; fromFencedCancel?: boolean },
  ): Promise<void> {
    const executionKey = runtimeBindingId;
    const waitAllBarriers = async (): Promise<boolean> => {
      for (;;) {
        const pendingCancels = this.#inFlightParkedCancels.get(executionKey);
        const pendingFenced = options?.fromFencedCancel ? undefined : this.#inFlightFencedCancels.get(executionKey);
        const pendingTerminal = this.#durableRuntime.pendingCanceledRunTerminal(runId, runtimeBindingId);
        if ((!pendingCancels || pendingCancels.size === 0) && !pendingFenced && !pendingTerminal) return true;
        if (pendingCancels && pendingCancels.size > 0) await Promise.allSettled([...pendingCancels]);
        if (pendingFenced) await pendingFenced.catch(() => {});
        if (pendingTerminal) {
          try {
            await pendingTerminal;
          } catch {
            return false;
          }
        }
      }
    };
    if (!(await waitAllBarriers())) return;
    // Wrap each destructive delete so that once all cancel/fenced/terminal barriers are synchronously
    // empty, `#inFlightStoppedDeletes` is claimed in the same synchronous tick with zero microtask gap.
    // Any late `cancelFencedSuspendedRun` entering while deletion is pending awaits this barrier and
    // re-checks storage instead of publishing a stale abort onto a potentially reused run-ID topic.
    const aroundDelete = async (performDelete: () => Promise<void>): Promise<boolean> => {
      for (;;) {
        const pendingCancels = this.#inFlightParkedCancels.get(executionKey);
        const pendingFenced = options?.fromFencedCancel ? undefined : this.#inFlightFencedCancels.get(executionKey);
        const pendingTerminal = this.#durableRuntime.pendingCanceledRunTerminal(runId, runtimeBindingId);
        if ((!pendingCancels || pendingCancels.size === 0) && !pendingFenced && !pendingTerminal) {
          let releaseDelete!: () => void;
          const deleteDone = new Promise<void>(resolve => {
            releaseDelete = resolve;
          });
          const activeDeletes = this.#inFlightStoppedDeletes.get(executionKey) ?? new Set<Promise<void>>();
          activeDeletes.add(deleteDone);
          this.#inFlightStoppedDeletes.set(executionKey, activeDeletes);
          try {
            await performDelete();
            return true;
          } finally {
            releaseDelete();
            const current = this.#inFlightStoppedDeletes.get(executionKey);
            if (current) {
              current.delete(deleteDone);
              if (current.size === 0) this.#inFlightStoppedDeletes.delete(executionKey);
            }
          }
        }
        if (pendingCancels && pendingCancels.size > 0) await Promise.allSettled([...pendingCancels]);
        if (pendingFenced) await pendingFenced.catch(() => {});
        if (pendingTerminal) {
          try {
            await pendingTerminal;
          } catch {
            return false;
          }
        }
      }
    };
    const stopped = await this.executionEngine.deleteStoppedRun(runId, runtimeBindingId, {
      guardedOnly: options?.guardedOnly,
      aroundDelete,
    });
    if (stopped && !this.#isRunIdReboundFrom(runId, runtimeBindingId)) this.forgetStoppedRun(runId);
  }

  /** A previous execution may have published an abort after releasing this run's topic. */
  protected async clearAbortOfReleasedRun(
    runId: string,
    localEntry: RunRegistryEntry,
    globalEntry = localEntry,
  ): Promise<void> {
    try {
      await this.#durableRuntime.clearAbortOfReleasedRun(runId);
    } catch (error) {
      // No reader exists to release these registrations yet. A retry needs the old abort
      // marker, and a successor installed while deletion was pending owns its own entries.
      if (this.executionRunRegistry.get(runId) === localEntry) this.executionRunRegistry.cleanup(runId);
      deleteBoundRunRegistryEntry(runId, globalEntry.runtimeBindingId, globalEntry);
      throw error;
    }
  }

  /** The run's stored status, or `undefined` when there is none or it can't be read. */
  async #storedRunStatus(runId: string): Promise<WorkflowRunStatus | undefined> {
    try {
      const store = await this.#mastra?.getStorage()?.getStore('workflows');
      return (await store?.loadWorkflowRunStatus({ workflowName: DurableStepIds.AGENTIC_LOOP, runId })) ?? undefined;
    } catch {
      return undefined;
    }
  }

  /**
   * Wait while the stored run reads suspended although `segment` of it is still in progress in this process: a resume
   * that was dispatched and hasn't taken the run yet, or a segment about to return from saving its suspension. The
   * abort already reached that segment, and a stopped resume still records the answer it was given, so canceling the
   * run under it would lose that answer. A segment that doesn't move on in time can't keep the run from being canceled.
   */
  async #storedRunSettledBy(runId: string, segment: Promise<unknown>): Promise<void> {
    let settled = false;
    const done = segment.then(
      () => void (settled = true),
      () => void (settled = true),
    );
    const deadline = Date.now() + ABORTED_SEGMENT_WAIT_MS;
    // A segment that settled earlier has set the flag by now, without a storage read.
    await Promise.resolve();
    while (!settled && Date.now() < deadline && (await this.#storedRunStatus(runId)) === 'suspended') {
      await Promise.race([done, new Promise(resolve => setTimeout(resolve, ABORTED_SEGMENT_POLL_MS))]);
    }
  }

  /** @internal Abort the thread's run even when another process executes it, reporting whether one was asked to stop. */
  async __abortThreadStreamAcrossProcesses(options: AgentAbortThreadOptions): Promise<boolean> {
    if (!this.#engine().abortsRemoteExecutors) return this.abortThreadStream(options);
    const aborted = this.#abortThreadStreamLocally(options);
    if (aborted || options.localOnly) return aborted;
    return this.#abortThreadLeaseOwner(options);
  }

  /** Stop the lease owner even when this process has no thread subscription. */
  async #abortThreadLeaseOwner(options: AgentAbortThreadOptions): Promise<boolean> {
    const runId = await agentThreadStreamRuntime.getThreadLeaseOwnerRunId(this.getPubSub(), options);
    if (!runId) return false;
    // Never stop a successor run the caller didn't mean (#24422).
    if (options.expectedRunId !== undefined && options.expectedRunId !== runId) return false;
    // Only the thread request clears queued input before the run drains it.
    const pubsub = this.__getStreamBus(true)!.forRun(this.__usesSharedRunLog()).pubsub;
    // A produced run's starting process may be gone, and only it acts on the thread request, so the workers are
    // asked directly whatever the request clears.
    const produced = this.#producesThreadStream(false);
    // Started first: the workers' stop uses the run's own bus and must not depend on the thread request going out.
    // It returns once the run leaves running, which includes parking on an approval; a parked run keeps the thread
    // lease, so its holder may be gone too, and the run is canceled here. The cancel only takes a still-parked run:
    // a holder acting on the thread request, or a resume elsewhere, that got there first leaves it alone.
    const resolvingBindingId = async () =>
      this.#heldRuntimeBindingId(runId) ?? (await this.#resolveStoredRuntimeBindingId(runId));
    if (produced) {
      void resolvingBindingId().then(async bindingId => {
        await this.#stopRunOnWorkers(runId, bindingId);
        await this.#stopParkedThreadRun(runId, bindingId);
      });
    }
    const runtimeBindingId = options.clearPendingSignals || produced ? undefined : await resolvingBindingId();
    await Promise.all([
      agentThreadStreamRuntime.requestThreadRunAbort(this.getPubSub(), options, runId),
      options.clearPendingSignals || produced
        ? undefined
        : runtimeBindingId
          ? publishBoundAbortRequest(pubsub, runId, runtimeBindingId)
          : publishAbortRequest(pubsub, runId),
    ]);
    return true;
  }

  abortRunStream(runId: string): boolean {
    // Read before the abort, whose cleanup can drop the registry entry.
    const runtimeBindingId = this.#heldRuntimeBindingId(runId);
    const aborted = this.__abortLocalRun(runId);
    if (aborted) {
      // A durable run parked here may have been resumed by another process (where
      // __abortLocalRun forwarded a thread-topic stop and returned true). Always
      // notify remote durable executors as well so an executing resume stops.
      if (this.#engine().abortsRemoteExecutors) void this.requestRemoteAbort(runId);
      return true;
    }
    // A published run may be executing in another process; it listens on its
    // control topic.
    void this.requestRemoteAbort(runId);
    // A native evented worker may be saving a suspension of a run this process holds, whose prompt only shows once
    // saved. The workers are stopped, and a run that parked anyway is canceled, as the lease owner's stop does.
    if (agentThreadStreamRuntime.hasThreadRun(runId, this.getPubSub()) && this.#producesThreadStream(false)) {
      void this.#stopParkedThreadRun(runId, runtimeBindingId);
    }
    return (
      this.#engine().abortsRemoteExecutors &&
      (this.executionRunRegistry.has(runId) ||
        getRunRegistryEntry(runId, this.#mastra) !== undefined ||
        agentThreadStreamRuntime.hasThreadRun(runId, this.getPubSub()))
    );
  }

  /**
   * Abort `runId` if this process executes it or holds it parked.
   * @internal Also called by the thread runtime when a remote abort targets a parked run here.
   */
  __abortLocalRun(runId: string): boolean {
    const { aborted, stopped } = this.#abortLocalRun(runId);
    stopped?.catch(error => this.logger.warn('Failed to cancel a parked durable run', { runId, error }));
    return aborted;
  }

  /**
   * @returns `stopped`, when the run may be parked: settles once storage has the abort, so that no other process
   * resumes the run, and rejects when storage can't confirm it
   */
  #abortLocalRun(runId: string): { aborted: boolean; stopped?: Promise<unknown> } {
    const wrapperClose = getRunStreamSlot(this.activeStreamUntilIdle, runId);
    wrapperClose?.();
    if (wrapperClose !== undefined) return { aborted: true };
    const pubsub = this.#runPubSub(runId);
    const parked = agentThreadStreamRuntime.isRunParked(runId, pubsub);
    const onThread = agentThreadStreamRuntime.hasThreadRun(runId, pubsub);
    // Read before the abort, whose cleanup can drop the registry entry.
    const heldByCaller = this.executionRunRegistry.has(runId) || getRunRegistryEntry(runId, this.#mastra) !== undefined;
    const runtimeBindingId = this.#heldRuntimeBindingId(runId);
    let closing: Promise<unknown> | undefined;
    const aborted = agentThreadStreamRuntime.abortRun(runId, pubsub, {
      heldByCaller,
      runtimeBindingId,
      closeStoredRun: parkedRunId => (closing = this.#closeParkedRunSignals(parkedRunId, runtimeBindingId)),
      onLocalFallback: () => this.#stopParkedThreadRun(runId, runtimeBindingId, closing),
    });
    let stopped: Promise<unknown> | undefined;
    if (aborted && parked) {
      stopped = this.#producesThreadStream(false)
        ? this.#stopParkedProducedRun(runId, runtimeBindingId, closing)
        : this.#deleteAbortedSuspendedRun(runId, runtimeBindingId, closing);
    } else if (heldByCaller && !onThread && runtimeBindingId !== undefined && this.#resolveExecutionEngine()) {
      // Without a thread nothing here knows whether the run is parked. Storage does.
      stopped = this.cancelParkedExecution(runId, runtimeBindingId, { announce: false });
    }
    const engine = this.#engine();
    const heldController = engine.abortLocalExecution(runId, this.executionRunRegistry, this.#mastra);
    return { aborted: aborted || (engine.confirmsLocalAbort(this.logger) && heldController), stopped };
  }

  /**
   * Abort `runId` wherever it executes and report whether that was confirmed:
   * true when this process aborted it, or when the executing process answered
   * the request on the run's control topic; false when nobody answered in
   * time (the run finished, is parked elsewhere, or the transport dropped the
   * request). Rejects when the request cannot be published.
   * @internal Used by the server's run abort route.
   */
  async __abortRunAcknowledged(runId: string): Promise<boolean> {
    const engine = this.#engine();
    if (engine.durable) return this.#abortDurableRunAcknowledged(runId, engine);
    if (this.__abortLocalRun(runId)) return true;
    const bus = this.__getStreamBus();
    if (!bus) return false;
    const runtimeBindingId = this.#resolveRuntimeBindingId(runId) ?? (await this.#resolveStoredRuntimeBindingId(runId));
    return runtimeBindingId
      ? requestBoundAcknowledgedAbort(bus.pubsub, runId, runtimeBindingId)
      : requestAcknowledgedAbort(bus.pubsub, runId);
  }

  /**
   * A registry entry alone is not confirmation: evented steps may execute elsewhere.
   * Keep the local executor alive until its correlated abort request is answered.
   */
  async #abortDurableRunAcknowledged(runId: string, _engine: DefaultAgentExecutionEngine): Promise<boolean> {
    const wrapperClose = getRunStreamSlot(this.activeStreamUntilIdle, runId);
    if (wrapperClose) {
      wrapperClose();
      return true;
    }
    const pubsub = this.__getStreamBus(true)!.forRun(this.__usesSharedRunLog()).pubsub;
    const runPubSub = this.#runPubSub(runId);
    // Validate ownership BEFORE capturing controllers, adopting `heldBindingId`, or fencing.
    let initialLocalEntry = this.executionRunRegistry.get(runId);
    let initialGlobalEntry = getRunRegistryEntry(runId, this.#mastra);
    if (
      (initialLocalEntry?.agentId !== undefined && initialLocalEntry.agentId !== this.id) ||
      (initialGlobalEntry?.agentId !== undefined && initialGlobalEntry.agentId !== this.id) ||
      agentThreadStreamRuntime.hasForeignLocalRunOwner(runId, this.id, runPubSub)
    ) {
      return false;
    }
    // A worker-seeded placeholder (or unattributed shared global entry on a Mastra instance with
    // storage) lacks a local `agentId`: verify ownership against storage BEFORE fencing or
    // capturing its controller so a sibling agent cannot abort or fence a foreign worker entry.
    let prevalidatedStored: { stored: boolean; runtimeBindingId?: string; executionGeneration?: string } | undefined;
    if (
      initialGlobalEntry &&
      initialGlobalEntry.agentId === undefined &&
      (initialGlobalEntry.isPlaceholder === true ||
        (initialGlobalEntry !== initialLocalEntry && this.#mastra?.getStorage()))
    ) {
      const origLocalEntry = initialLocalEntry;
      const origGlobalEntry = initialGlobalEntry;
      const origGlobalBindingId = origGlobalEntry.runtimeBindingId;
      const origLocalThreadIdentity = agentThreadStreamRuntime.getLocalRunIdentityToken(runId, runPubSub);
      const checked = await this.#readStoredExecution(runId, { strict: true }).catch(() => undefined);
      // Fail closed when storage cannot validate ownership or has no record for the entry.
      if (!checked || !checked.stored) return false;
      if (checked.runtimeBindingId !== origGlobalBindingId) return false;
      if (checked.runtimeBindingId === undefined && !checked.executionGeneration) return false;
      prevalidatedStored = checked;
      // Re-read local state after awaiting storage and require every live entry, binding, and
      // thread-runtime token/record to still represent the exact execution validated by storage,
      // never a replacement that arrived meanwhile.
      const refreshedLocal = this.executionRunRegistry.get(runId);
      const refreshedGlobal = getRunRegistryEntry(runId, this.#mastra);
      const refreshedThreadBindingId = agentThreadStreamRuntime.getThreadRunBindingId(runId, runPubSub);
      const refreshedLocalThreadIdentity = agentThreadStreamRuntime.getLocalRunIdentityToken(runId, runPubSub);
      const hasAnyLiveThreadState =
        refreshedLocalThreadIdentity.threadRecord !== undefined ||
        refreshedLocalThreadIdentity.preparedRun !== undefined ||
        refreshedLocalThreadIdentity.reservationToken !== undefined ||
        refreshedLocalThreadIdentity.threadKey !== undefined ||
        refreshedLocalThreadIdentity.pendingIdleItem !== undefined ||
        refreshedLocalThreadIdentity.drainingIdleItem !== undefined ||
        refreshedLocalThreadIdentity.inflightIdleKey !== undefined ||
        refreshedLocalThreadIdentity.inflightIdleToken !== undefined;
      const unboundThreadIdentityIntact =
        (refreshedLocalThreadIdentity.threadRecord === undefined ||
          refreshedLocalThreadIdentity.threadRecord === origLocalThreadIdentity.threadRecord) &&
        (refreshedLocalThreadIdentity.preparedRun === undefined ||
          refreshedLocalThreadIdentity.preparedRun === origLocalThreadIdentity.preparedRun) &&
        (refreshedLocalThreadIdentity.reservationToken === undefined ||
          refreshedLocalThreadIdentity.reservationToken === origLocalThreadIdentity.reservationToken) &&
        (refreshedLocalThreadIdentity.threadKey === undefined ||
          (refreshedLocalThreadIdentity.threadKey === origLocalThreadIdentity.threadKey &&
            (refreshedLocalThreadIdentity.reservationToken === origLocalThreadIdentity.reservationToken ||
              refreshedLocalThreadIdentity.threadRecord === origLocalThreadIdentity.threadRecord))) &&
        (refreshedLocalThreadIdentity.pendingIdleItem === undefined ||
          refreshedLocalThreadIdentity.pendingIdleItem === origLocalThreadIdentity.pendingIdleItem) &&
        (refreshedLocalThreadIdentity.drainingIdleItem === undefined ||
          refreshedLocalThreadIdentity.drainingIdleItem === origLocalThreadIdentity.drainingIdleItem) &&
        (refreshedLocalThreadIdentity.inflightIdleKey === undefined ||
          refreshedLocalThreadIdentity.inflightIdleKey === origLocalThreadIdentity.inflightIdleKey) &&
        (refreshedLocalThreadIdentity.inflightIdleToken === undefined ||
          refreshedLocalThreadIdentity.inflightIdleToken === origLocalThreadIdentity.inflightIdleToken);
      const matchesValidatedEntry = (
        entry: RunRegistryEntry | undefined,
        origEntry: RunRegistryEntry | undefined,
      ): boolean => {
        if (!entry) return true;
        if (entry.agentId !== undefined && entry.agentId !== this.id) return false;
        if (checked.runtimeBindingId !== undefined) {
          return entry.runtimeBindingId === checked.runtimeBindingId;
        }
        return entry === origEntry && entry.runtimeBindingId === undefined;
      };
      if (
        agentThreadStreamRuntime.hasForeignLocalRunOwner(runId, this.id, runPubSub) ||
        (refreshedThreadBindingId !== undefined && refreshedThreadBindingId !== checked.runtimeBindingId) ||
        (checked.runtimeBindingId !== undefined
          ? hasAnyLiveThreadState && refreshedThreadBindingId !== checked.runtimeBindingId
          : !unboundThreadIdentityIntact) ||
        !matchesValidatedEntry(refreshedLocal, origLocalEntry) ||
        !matchesValidatedEntry(refreshedGlobal, origGlobalEntry)
      ) {
        return false;
      }
      initialLocalEntry = refreshedLocal;
      initialGlobalEntry = refreshedGlobal;
    }
    const initialLocalController = initialLocalEntry?.abortController;
    const initialGlobalController = initialGlobalEntry?.abortController;
    const heldByCaller = initialLocalEntry !== undefined || initialGlobalEntry !== undefined;
    const heldBindingId =
      prevalidatedStored !== undefined ? prevalidatedStored.runtimeBindingId : this.#heldRuntimeBindingId(runId);
    const heldStrictIdentity = {
      expectedAgentId: this.id,
      ...(heldBindingId === undefined ? { requireUnbound: true } : {}),
      ...(prevalidatedStored?.executionGeneration !== undefined
        ? { expectedExecutionGeneration: prevalidatedStored.executionGeneration }
        : {}),
    };
    const abortCapturedLocalExecution = () => {
      if (
        initialLocalEntry &&
        initialLocalController &&
        this.executionRunRegistry.get(runId) === initialLocalEntry &&
        initialLocalEntry.runtimeBindingId === heldBindingId &&
        initialLocalEntry.abortController === initialLocalController &&
        !initialLocalController.signal.aborted
      ) {
        initialLocalController.abort(new Error('Aborted'));
      }
      if (
        initialGlobalEntry &&
        initialGlobalController &&
        getRunRegistryEntry(runId, this.#mastra) === initialGlobalEntry &&
        initialGlobalEntry.runtimeBindingId === heldBindingId &&
        initialGlobalEntry.abortController === initialGlobalController &&
        !initialGlobalController.signal.aborted
      ) {
        initialGlobalController.abort(new Error('Aborted'));
      }
    };
    const wasParked = agentThreadStreamRuntime.isRunParked(runId, runPubSub);
    let parkedCancel: Promise<boolean> | undefined;
    const held = agentThreadStreamRuntime.abortRun(runId, runPubSub, {
      heldByCaller,
      runtimeBindingId: heldBindingId,
      expectedAgentId: this.id,
      // A storage-backed parked run is closed once canceled, before its thread is checked for pending work.
      closeStoredRun: () =>
        (parkedCancel = this.cancelParkedExecution(runId, heldBindingId, { strictIdentity: heldStrictIdentity })).then(
          () => undefined,
          // Reported by the await of `parkedCancel` below.
          () => undefined,
        ),
    });
    const notifyBestEffortBoundRemoteAbort = () => {
      if (heldBindingId) {
        void this.requestBoundRemoteAbort(runId, heldBindingId).catch(() => {
          // Best-effort remote notification; local abort/cancellation already settled and any failure was logged.
        });
      } else if (!this.#mastra?.getStorage() && !this.#isRunIdReboundFrom(runId, undefined)) {
        void publishAbortRequest(pubsub, runId).catch(error => {
          this.logger.warn(`[Agent:${this.id}] failed to publish abort request`, { runId, error });
        });
      }
    };
    const readBindingStrictly = async (): Promise<
      | {
          ok: true;
          stored: boolean;
          runtimeBindingId: string | undefined;
          executionGeneration: string | undefined;
        }
      | { ok: false }
    > => {
      if (heldBindingId !== undefined) {
        return {
          ok: true,
          stored: prevalidatedStored?.stored ?? false,
          runtimeBindingId: heldBindingId,
          executionGeneration: prevalidatedStored?.executionGeneration,
        };
      }
      if (prevalidatedStored !== undefined) {
        return {
          ok: true,
          stored: prevalidatedStored.stored,
          runtimeBindingId: prevalidatedStored.runtimeBindingId,
          executionGeneration: prevalidatedStored.executionGeneration,
        };
      }
      try {
        const stored = await this.#readStoredExecution(runId, { strict: true });
        return {
          ok: true,
          stored: stored.stored,
          runtimeBindingId: stored.runtimeBindingId,
          executionGeneration: stored.executionGeneration,
        };
      } catch {
        // Fail closed when the stored binding cannot be read or parsed so we never issue an
        // unbound cancellation or unbound remote abort against a bound or foreign execution.
        return { ok: false };
      }
    };
    const verifyNotStillSuspended = async (
      bindingId: string | undefined,
      expectedGeneration?: string,
      wasStored = false,
    ): Promise<'clear' | 'suspended' | 'foreign' | 'indeterminate'> => {
      try {
        const snapshot = await this.executionEngine.loadRunSnapshot(runId);
        if (!snapshot) {
          // If a stored legacy unbound row vanished before verification, we cannot prove a
          // bare-runId remote abort targets that execution rather than a replacement.
          return bindingId === undefined && wasStored ? 'foreign' : 'clear';
        }
        if (bindingId === undefined && !wasStored) {
          // The initial strict read saw no stored row; any snapshot that appeared afterwards
          // belongs to a newly started replacement execution and must not authorize a bare abort.
          return 'foreign';
        }
        const snapshotInput = getDurableWorkflowInput(snapshot);
        if (
          !snapshotInput ||
          typeof snapshotInput.runId !== 'string' ||
          snapshotInput.runId !== runId ||
          typeof snapshotInput.agentId !== 'string' ||
          snapshotInput.agentId !== this.id ||
          (bindingId === undefined &&
            (snapshotInput.runtimeBindingId !== undefined ||
              (wasStored && (!expectedGeneration || snapshot.executionGeneration !== expectedGeneration))))
        ) {
          // A replacement belonging to a different agent, a newly bound execution, or a different
          // legacy generation must never authorize an unbound remote abort.
          return 'foreign';
        }
        const stillSuspended =
          snapshot.status === 'suspended' && (bindingId === undefined || snapshotInput.runtimeBindingId === bindingId);
        return stillSuspended ? 'suspended' : 'clear';
      } catch {
        // Fail closed on read failure so an unreadable store never lets a parked listener
        // falsely confirm cancellation while the stored run may remain `suspended`.
        return 'indeterminate';
      }
    };
    if (held) {
      abortCapturedLocalExecution();
      if (!wasParked) notifyBestEffortBoundRemoteAbort();
      // The runtime closes only a storage-backed parked run, through `closeStoredRun`.
      const canceled = await (parkedCancel ??
        this.cancelParkedExecution(runId, heldBindingId, { strictIdentity: heldStrictIdentity }));
      if (!canceled) {
        const verification = await verifyNotStillSuspended(
          heldBindingId,
          prevalidatedStored?.executionGeneration,
          prevalidatedStored?.stored ?? false,
        );
        if (verification !== 'clear') {
          // Storage still holds this execution `suspended` (for example, a non-concurrent adapter
          // lacking atomic execution-generation snapshot guards) or verification failed.
          // Never report abort success while cancellation of the parked row is unconfirmed.
          return false;
        }
        if (wasParked) {
          const bindingResult = await readBindingStrictly();
          if (!bindingResult.ok) return false;
          const { stored, runtimeBindingId } = bindingResult;
          if (heldBindingId !== undefined && this.#isRunIdReboundFrom(runId, heldBindingId)) return false;
          if (runtimeBindingId) {
            return requestBoundAcknowledgedAbort(pubsub, runId, runtimeBindingId);
          }
          // On a storage-backed durable agent, an unbound execution whose parked cancellation did
          // not apply cannot be targeted unambiguously over the bare runId control topic; fail closed.
          if (stored || this.#mastra?.getStorage()) return false;
          return requestAcknowledgedAbort(pubsub, runId);
        }
      }
      if (wasParked && (heldBindingId !== undefined || !prevalidatedStored?.stored)) {
        notifyBestEffortBoundRemoteAbort();
      }
      return true;
    }
    try {
      const bindingResult = await readBindingStrictly();
      if (!bindingResult.ok) return false;
      const { stored, runtimeBindingId, executionGeneration } = bindingResult;
      if (stored && runtimeBindingId === undefined && !executionGeneration) {
        // A stored legacy unbound execution without an executionGeneration cannot be identified
        // atomically across storage reads/writes; fail closed rather than risking adoption of a
        // replacement execution reusing `runId`.
        return false;
      }
      const strictIdentity: StrictCancelIdentity = {
        expectedAgentId: this.id,
        ...(runtimeBindingId === undefined ? { requireUnbound: true } : {}),
        ...(executionGeneration !== undefined ? { expectedExecutionGeneration: executionGeneration } : {}),
      };
      const canceled = await this.cancelParkedExecution(runId, runtimeBindingId, { strictIdentity });
      if (runtimeBindingId === undefined) {
        if (canceled) {
          // Confirmed storage cancellation already stopped the parked legacy unbound execution.
          // Never follow up with a bare-runId remote abort that could target a replacement.
          return true;
        }
        if (stored || this.#mastra?.getStorage()) {
          // On a storage-backed durable agent, a running, missing, or replaced unbound execution
          // cannot be targeted unambiguously over the bare runId control topic; fail closed.
          return false;
        }
        const verification = await verifyNotStillSuspended(undefined, executionGeneration, false);
        if (verification !== 'clear') return false;
        return await requestAcknowledgedAbort(pubsub, runId);
      }
      if (!canceled) {
        const verification = await verifyNotStillSuspended(runtimeBindingId, executionGeneration, stored);
        if (verification !== 'clear') {
          // Storage refused to cancel the parked execution (e.g. unsupported non-concurrent adapter)
          // or verification failed / observed a foreign replacement. Do not ask a remote abort
          // listener to confirm cancellation.
          return false;
        }
      }
      const acknowledged = await requestBoundAcknowledgedAbort(pubsub, runId, runtimeBindingId);
      return acknowledged || canceled;
    } finally {
      abortCapturedLocalExecution();
    }
  }

  /**
   * Close the stored signals of a parked run being aborted. Reads its snapshot, so it starts before the delete.
   * Runs of an agent that never stores signals read nothing. Whether a run of an evented agent stored them is in
   * its snapshot: one without memory of its own stores them when a delegating agent hands it memory.
   */
  #closeParkedRunSignals(
    runId: string,
    runtimeBindingId?: string,
    options?: CloseParkedSignalsOptions,
  ): Promise<boolean> | undefined {
    return this.closeParkedStoredSignals(runId, runtimeBindingId, options);
  }

  protected closeParkedStoredSignals(
    runId: string,
    runtimeBindingId?: string,
    options?: CloseParkedSignalsOptions,
  ): Promise<boolean> | undefined {
    if (!this.__usesSharedRunLog()) return undefined;
    return this.#resolveExecutionEngine()?.closeParkedRunSignals(runId, runtimeBindingId, options);
  }

  /**
   * @internal Close the stored signals of a parked run that an abort requested by another process releases here.
   * With `exclusiveOfResume`, the close holds the run's execution claim from its snapshot read through its commit, as
   * a resume segment does. A resume that starts meanwhile waits for it, instead of consuming a signal that the close,
   * working from the snapshot it read before, would then return to pending. Resolves `false` while another
   * execution holds the run, and when `runtimeBindingId` names another execution than the stored one.
   */
  __closeParkedRunSignals(
    runId: string,
    options?: { exclusiveOfResume?: boolean; runtimeBindingId?: string },
  ): Promise<boolean> | undefined {
    if (!options?.exclusiveOfResume || !this.__usesSharedRunLog() || !this.#resolveExecutionEngine()) {
      return this.#closeParkedRunSignals(runId, options?.runtimeBindingId);
    }
    return this.#closeParkedRunSignalsExclusively(runId, options.runtimeBindingId);
  }

  async #closeParkedRunSignalsExclusively(runId: string, runtimeBindingId: string | undefined): Promise<boolean> {
    let executionFence: ExecutionFence;
    try {
      executionFence = await this.#durableRuntime.claimExecution(runId, 'acquire');
    } catch (error) {
      if (error instanceof MastraError && error.id === EXECUTION_CONFLICT_ERROR_ID) return false;
      throw error;
    }
    let closed = false;
    try {
      closed = (await this.#closeParkedRunSignals(runId, runtimeBindingId, { activeFence: executionFence })) ?? false;
    } finally {
      await executionFence.settle(async () => {});
    }
    return closed;
  }

  /**
   * Fork (PF-6640 sync): the cleanup a prepared run keeps for #27791. Built here, not inline in
   * stream()/resumeStream(), so the closure's context holds only the run id: an inline arrow
   * shares the caller's context and kept a thread-less run's unconsumed output from being
   * garbage collected (the prepared run holds this closure until that output is collected).
   */
  #abortedSuspendedRunCleanup(runId: string): () => Promise<boolean> {
    return () => this.#deleteAbortedSuspendedRun(runId, undefined);
  }

  /**
   * An aborted suspended run can never be resumed, so drop its workflow
   * registration and snapshot rows; otherwise it stays listed as suspended.
   * `closing` is the close of its stored signals, which reads those rows and
   * so settles before they are deleted.
   * @param runtimeBindingId - The durable execution the abort stopped. Its rows only go while they are still its own.
   */
  async #deleteAbortedSuspendedRun(
    runId: string,
    runtimeBindingId: string | undefined,
    closing?: Promise<unknown>,
  ): Promise<boolean> {
    const mastra = this.#mastra ?? this.#plainExecutionEngine?.ephemeralMastra;
    if (!mastra) return true;
    // A failed close leaves the run's rows to the thread's next run; the snapshot is deleted either way.
    if (closing) {
      await closing.catch(error => {
        this.logger.warn(`Failed to close the stored signals of aborted suspended run ${runId}`, { runId, error });
      });
    }
    try {
      // A bound execution owns only its durable rows. A plain run may already be using the same public id.
      if (runtimeBindingId !== undefined && this.#resolveExecutionEngine()) {
        await this.#deleteStoppedRun(runId, runtimeBindingId);
        return true;
      }
      const runtimeLoopWorkflowName = (
        this.#threadRuntimeAgent as Partial<Pick<DurableAgentLike, 'durableLoopWorkflowName'>> | undefined
      )?.durableLoopWorkflowName;
      const workflowNames = new Set([
        AGENTIC_LOOP_WORKFLOW_ID,
        AGENTIC_EXECUTION_WORKFLOW_ID,
        DurableStepIds.AGENTIC_LOOP,
        DurableStepIds.AGENTIC_EXECUTION,
      ]);
      if (typeof runtimeLoopWorkflowName === 'string') workflowNames.add(runtimeLoopWorkflowName);
      mastra.__unregisterInternalWorkflow(AGENTIC_LOOP_WORKFLOW_ID, runId);
      const workflowsStore = await mastra.getStorage()?.getStore('workflows');
      await Promise.all(
        [...workflowNames].map(workflowName => workflowsStore?.deleteWorkflowRunById({ runId, workflowName })),
      );
      return true;
    } catch (error) {
      this.logger.warn(`Failed to delete snapshot of aborted suspended run ${runId}`, { runId, error });
      return false;
    }
  }

  sendMessage<OUTPUT = TOutput>(
    message: AgentMessageInput,
    target: SendAgentMessageOptions<OUTPUT>,
  ): SendAgentMessageResult<OUTPUT> {
    return agentThreadStreamRuntime.sendMessage<OUTPUT>(
      this.#getThreadRuntimeAgent(),
      message,
      target,
      this.getPubSub(),
    );
  }

  queueMessage<OUTPUT = TOutput>(
    message: AgentMessageInput,
    target: QueueAgentMessageOptions<OUTPUT>,
  ): QueueAgentMessageResult<OUTPUT> {
    return agentThreadStreamRuntime.queueMessage<OUTPUT>(
      this.#getThreadRuntimeAgent(),
      message,
      target,
      this.getPubSub(),
    );
  }

  /**
   * Queues a typed signal to start a new run after the active thread run completes, or wakes
   * the thread immediately when it is idle. Shares the queue used by `queueMessage()`.
   */
  queueSignal<OUTPUT = TOutput>(
    signal: AgentSignal,
    target: QueueAgentSignalOptions<OUTPUT>,
  ): QueueAgentSignalResult<OUTPUT> {
    return agentThreadStreamRuntime.queueSignal<OUTPUT>(
      this.#getThreadRuntimeAgent(),
      signal,
      target,
      this.getPubSub(),
    );
  }

  /**
   * Cancels queued input of a thread: signals sent to its active run that no
   * model request took yet, and messages queued for its next run. Resolves
   * with every cancelled id once the cancellation settled, including signals
   * kept in memory storage. A signal a run already took into its transcript is
   * not cancelled.
   */
  async cancelQueuedMessages(target: CancelQueuedAgentMessagesOptions): Promise<CancelQueuedAgentMessagesResult> {
    return agentThreadStreamRuntime.cancelQueuedMessages(this as Agent<any, any, any, any>, target, this.getPubSub());
  }

  subscribeThreadEvents(scope: SubscribeAgentThreadEventsOptions, listener: AgentThreadEventListener): () => void {
    return agentThreadStreamRuntime.subscribeThreadEvents(
      this as Agent<any, any, any, any>,
      scope,
      listener,
      this.getPubSub(),
    );
  }

  sendStateSignal<OUTPUT = TOutput>(
    state: AgentStateSignalInput,
    target: SendAgentStateSignalOptions<OUTPUT>,
  ): Promise<SendAgentStateSignalResult<OUTPUT>> {
    return agentThreadStreamRuntime.sendStateSignal<OUTPUT>(
      this.#getThreadRuntimeAgent(),
      state,
      target,
      this.getPubSub(),
    );
  }

  /**
   * Run this agent's notification delivery policy for a record. Called at
   * receipt time by `sendNotificationSignal` and again at delivery time by the
   * notification dispatch workflow, so a deferred delivery can carry
   * freshly-resolved decision fields (e.g. `streamOptions` with the request
   * context a woken idle thread needs to resolve a model).
   */
  resolveNotificationDeliveryDecision(input: NotificationDeliveryPolicyInput): Promise<NotificationDeliveryDecision> {
    return resolveNotificationDeliveryDecision({
      config: this.#notifications?.deliveryPolicy,
      ...input,
    });
  }

  async sendNotificationSignal<OUTPUT = TOutput>(
    notification: SendNotificationSignalInput,
    target: SendAgentNotificationSignalOptions<OUTPUT>,
  ): Promise<SendAgentNotificationSignalResult<OUTPUT>>;
  async sendNotificationSignal<OUTPUT = TOutput>(
    notification: SendNotificationSignalInput[],
    target: SendAgentNotificationSignalOptions<OUTPUT>,
  ): Promise<SendAgentNotificationSignalResult<OUTPUT>[]>;
  async sendNotificationSignal<OUTPUT = TOutput>(
    notification: SendNotificationSignalInput | SendNotificationSignalInput[],
    target: SendAgentNotificationSignalOptions<OUTPUT>,
  ): Promise<SendAgentNotificationSignalResult<OUTPUT> | SendAgentNotificationSignalResult<OUTPUT>[]> {
    const isBatch = Array.isArray(notification);
    const inputs = isBatch ? notification : [notification];
    const unsent = new Map<string, NotificationRecord>();
    const results = await this.#sendNotificationSignalBatch<OUTPUT>(inputs, target, unsent).catch(error =>
      this.#failUnsentKeyedNotifications(unsent, error),
    );
    return isBatch ? results : results[0]!;
  }

  /**
   * Mark `failed` the keyed records a throwing send stored and had not handled yet, then rethrow.
   * Left `pending` with no schedule, such a record would make every retry with its key a
   * duplicate; `failed` lets a retry revive it and run the normal flow. A record whose signal went
   * out is never in `unsent`, since a retry would send it twice.
   */
  async #failUnsentKeyedNotifications(unsent: Map<string, NotificationRecord>, error: unknown): Promise<never> {
    const notifications = unsent.size ? await this.#mastra?.getStorage()?.getStore('notifications') : undefined;
    for (const record of notifications ? unsent.values() : []) {
      try {
        // Skips a row the inbox dismissed, read or archived meanwhile. This narrows the window
        // between the read and the write; it doesn't close it. A row the read can't find is still
        // marked: a lagging read replica can miss a row inserted a moment ago, and if the row is
        // really gone the update throws and is logged below.
        const current = await notifications!.getNotification({ threadId: record.threadId, id: record.id });
        if (current && current.status !== 'pending') continue;
        await notifications!.updateNotification({
          id: record.id,
          threadId: record.threadId,
          status: 'failed',
          lastDeliveryError: error instanceof Error ? error.message : String(error),
        });
      } catch (cleanupError) {
        this.logger.warn(`Could not mark notification ${record.id} failed after its send failed`, {
          error: cleanupError,
        });
      }
    }
    throw error;
  }

  /**
   * A run's scopes are fixed when it starts, so a notification naming other scopes than the
   * run active on its thread can't join that run: it queues to start its own run after it.
   */
  async #sendNotificationRunSignal<OUTPUT>(
    signal: CreatedAgentSignal,
    target: SendAgentSignalOptions<OUTPUT>,
  ): Promise<SendAgentSignalResult<OUTPUT>> {
    const result = agentThreadStreamRuntime.sendSignal<OUTPUT>(
      this.#getThreadRuntimeAgent(),
      signal,
      target,
      this.getPubSub(),
    );
    if (!target.scopes?.length) return result;
    // A rejection still reaches the caller through `result.accepted`.
    const accepted = await result.accepted.catch(() => undefined);
    if (accepted?.action !== 'blocked' || accepted.reason !== 'scope-mismatch') return result;
    return agentThreadStreamRuntime.queueSignal<OUTPUT>(
      this.#getThreadRuntimeAgent(),
      signal,
      target,
      this.getPubSub(),
    );
  }

  /**
   * Store each notification, then deliver it as its policy decides. Results follow input order.
   * An input with `idempotencyKey` is handled only by the send whose insert stored its record;
   * every other send with that key gets the stored record back with `duplicate: true`. `unsent`
   * holds, by id, the keyed records this call stored whose signal hasn't gone out and whose branch
   * hasn't finished; the caller marks them `failed` if this throws.
   */
  async #sendNotificationSignalBatch<OUTPUT = TOutput>(
    inputs: SendNotificationSignalInput[],
    target: SendAgentNotificationSignalOptions<OUTPUT>,
    unsent: Map<string, NotificationRecord>,
  ): Promise<SendAgentNotificationSignalResult<OUTPUT>[]> {
    const notifications = await this.#mastra?.getStorage()?.getStore('notifications');
    if (!notifications) {
      throw new Error('sendNotificationSignal requires a notifications storage domain');
    }
    // Before any write, so a bad key leaves no earlier input of the batch stored.
    for (const notification of inputs) {
      if (notification.idempotencyKey === undefined) continue;
      // JS and JSON callers bypass the type, and hashing a non-string throws.
      if (typeof notification.idempotencyKey !== 'string' || notification.idempotencyKey === '') {
        throw new Error('sendNotificationSignal idempotencyKey must be a non-empty string');
      }
      // Hashing encodes the key as UTF-8, which turns every lone surrogate into U+FFFD, so two
      // different ill-formed keys would share a record id. `isWellFormed` is ES2024 and missing
      // from the ES2023 lib this package compiles against; Node has it from version 20.
      if (!(notification.idempotencyKey as string & { isWellFormed(): boolean }).isWellFormed()) {
        throw new Error('sendNotificationSignal idempotencyKey must be well-formed Unicode');
      }
      if (notification.dedupeKey !== undefined || notification.coalesceKey !== undefined) {
        throw new Error('sendNotificationSignal idempotencyKey cannot be combined with dedupeKey or coalesceKey');
      }
    }

    const records = [];
    // Keyed records another send already stored: returned as they are, with no policy call or write.
    const duplicates = new Set<NotificationRecord>();
    // A delayed delivery rebuilds its target from the record, so the routing
    // requirement the caller asked for has to travel with it. Without it the
    // retry would fall back to running the thread wherever the dispatch happens
    // rather than on the process that claims it.
    const routingRequirement = {
      requireClaimedOwner: target.ifIdle?.requireClaimedOwner === true,
      scopes: target.scopes,
      // A persist-only send must stay persist-only when the delivery is delayed:
      // the deferred dispatch would otherwise wake the idle thread the caller
      // explicitly asked not to wake.
      ...(target.ifIdle?.behavior === 'persist' ? { idleBehavior: 'persist' as const } : {}),
    };
    for (const notification of inputs) {
      if (notification.idempotencyKey !== undefined) {
        const { idempotencyKey, ...content } = notification;
        const { record, created } = await notifications.createNotificationOnce({
          ...content,
          id: notificationIdForIdempotencyKey(idempotencyKey),
          agentId: this.id,
          resourceId: target.resourceId,
          threadId: target.threadId,
          metadata: applyNotificationRoutingRequirement(content.metadata, routingRequirement),
        });
        if (created) unsent.set(record.id, record);
        else duplicates.add(record);
        records.push(record);
        continue;
      }
      records.push(
        await notifications.createNotification({
          ...notification,
          agentId: this.id,
          resourceId: target.resourceId,
          threadId: target.threadId,
          metadata: applyNotificationRoutingRequirement(notification.metadata, routingRequirement),
        }),
      );
    }

    const threadState = agentThreadStreamRuntime.getThreadState(
      { resourceId: target.resourceId, threadId: target.threadId },
      this.getPubSub(),
    );
    const now = new Date();
    const planned: Array<
      | { record: NotificationRecord; decision: NotificationDeliveryDecision }
      | { record: NotificationRecord; error: unknown }
      | { record: NotificationRecord; duplicate: true }
    > = [];
    for (const record of records) {
      if (duplicates.has(record)) {
        planned.push({ record, duplicate: true });
        continue;
      }
      try {
        planned.push({
          record,
          decision: await this.resolveNotificationDeliveryDecision({ now, record, threadState }),
        });
      } catch (error) {
        planned.push({ record, error });
      }
    }

    const results: SendAgentNotificationSignalResult<OUTPUT>[] = [];
    // Set when a record stays pending with a scheduled deliverAt/summaryAt —
    // those are delivered later by the notification dispatch workflow, so the
    // dispatcher schedule (and scheduler) must be lazily activated.
    let needsDispatcher = false;
    for (const entry of planned) {
      // Every branch pushes exactly one result, so the previous record's branch finished.
      if (results.length) unsent.delete(results[results.length - 1]!.record.id);
      const { record } = entry;
      if ('duplicate' in entry) {
        // The first sender's arming call only logs when it fails, so a stored record with a due
        // time can have no dispatch schedule. Arming again costs a read and sends nothing.
        if (record.status === 'pending' && (record.deliverAt || record.summaryAt)) needsDispatcher = true;
        results.push({ record, decision: { action: 'persist', reason: 'duplicate' }, duplicate: true });
        continue;
      }
      if ('error' in entry) {
        // The record already exists with no schedule, so a throwing policy here
        // would leave it pending forever: no dispatch pass considers it due.
        // Fail this attempt and give it a due time, as a dispatch-time throw
        // does, so the dispatcher retries it up to the attempt limit.
        const failed = await notifications.updateNotification({
          id: record.id,
          threadId: record.threadId,
          deliverAt: now,
          ...resolveDeliveryFailureUpdate(record),
          lastDeliveryAttemptAt: new Date(),
          lastDeliveryError: entry.error instanceof Error ? entry.error.message : String(entry.error),
        });
        needsDispatcher = true;
        results.push({
          record: failed,
          decision: { action: 'defer', deliverAt: now, reason: 'delivery-policy-failed' },
        });
        continue;
      }
      const { decision } = entry;
      if (decision.action === 'discard') {
        const updated = await notifications.updateNotification({
          id: record.id,
          threadId: record.threadId,
          status: 'discarded',
          deliveryReason: decision.reason,
        });
        results.push({ record: updated, decision });
        continue;
      }

      if (decision.action === 'persist') {
        const updated = await notifications.updateNotification({
          id: record.id,
          threadId: record.threadId,
          deliveryReason: decision.reason,
        });
        results.push({ record: updated, decision });
        continue;
      }

      if (decision.action === 'defer' || decision.action === 'summarize') {
        const shouldEmitSummaryNow = Boolean(
          decision.action === 'summarize' &&
          decision.summaryAt &&
          decision.summaryAt.getTime() <= now.getTime() &&
          (record.priority === 'medium' || (record.priority === 'high' && decision.deliverAt)),
        );
        const updated = await notifications.updateNotification({
          id: record.id,
          threadId: record.threadId,
          deliverAt: decision.action === 'defer' ? decision.deliverAt : (decision.deliverAt ?? record.deliverAt),
          summaryAt: shouldEmitSummaryNow
            ? null
            : decision.action === 'summarize'
              ? decision.summaryAt
              : (decision.summaryAt ?? record.summaryAt),
          deliveryReason: decision.reason,
        });

        if (updated.deliverAt != null || updated.summaryAt != null) {
          needsDispatcher = true;
        }

        if (shouldEmitSummaryNow) {
          const signal = createNotificationSummarySignal(summarizeNotifications([updated]));
          // From here a signal may be out, so a retry must not find this record `failed`.
          unsent.delete(record.id);
          const result = await this.#sendNotificationRunSignal<OUTPUT>(signal, {
            ...target,
            ifIdle: {
              // Caller-supplied stream options win over the policy's. The
              // policy's options are typed on the default OUTPUT, matching
              // how deliveries run.
              ...(decision.streamOptions
                ? { streamOptions: decision.streamOptions as AgentExecutionOptions<OUTPUT> }
                : {}),
              ...target.ifIdle,
              behavior: record.priority === 'high' ? ('persist' as const) : ('wake' as const),
            },
          });
          let summaryAccepted: SendAgentSignalAccepted<OUTPUT>;
          try {
            summaryAccepted = await result.accepted;
          } catch (error) {
            const failed = await notifications.updateNotification({
              id: updated.id,
              threadId: updated.threadId,
              // `summaryAt` was cleared to emit this summary. Restore it so the
              // record stays due and the dispatcher can retry it.
              summaryAt: now,
              ...resolveDeliveryFailureUpdate(updated),
              lastDeliveryAttemptAt: new Date(),
              lastDeliveryError: error instanceof Error ? error.message : 'Notification summary signal was rejected',
            });
            results.push({ record: failed, decision });
            continue;
          }
          // Another run holds the thread, so the summary was not taken. Keep it
          // due for the dispatcher without counting a failed attempt.
          if (summaryAccepted.action === 'blocked') {
            const deferred = await notifications.updateNotification({
              id: updated.id,
              threadId: updated.threadId,
              summaryAt: now,
              lastDeliveryAttemptAt: new Date(),
            });
            needsDispatcher = true;
            results.push({ record: deferred, decision, signal: result.signal, accepted: result.accepted });
            continue;
          }
          // The routing policy can resolve to `persist`/`discard` (no run, no
          // delivery). Only stamp `summarySignalId` when a run actually picked
          // the signal up (`wake`/`deliver`).
          if (summaryAccepted.action === 'persist' || summaryAccepted.action === 'discard') {
            results.push({
              record: updated,
              decision,
              signal: result.signal,
              persisted: result.persisted,
              accepted: result.accepted,
            });
            continue;
          }
          const summarized = await notifications.updateNotification({
            id: updated.id,
            threadId: updated.threadId,
            summarySignalId: result.signal.id,
          });
          results.push({
            record: summarized,
            decision,
            runId: 'runId' in summaryAccepted ? summaryAccepted.runId : undefined,
            signal: result.signal,
            persisted: result.persisted,
            accepted: result.accepted,
          });
          continue;
        }

        results.push({ record: updated, decision });
        continue;
      }

      const signal = createNotificationSignal({ ...record, status: 'delivered' });
      // An immediate `deliver` to an idle thread is a wake, so it needs the
      // policy's stream options as much as a deferred dispatch does.
      // Caller-supplied stream options win over the policy's.
      const deliverTarget =
        decision.streamOptions && !target.ifIdle?.streamOptions
          ? {
              ...target,
              ifIdle: { ...target.ifIdle, streamOptions: decision.streamOptions as AgentExecutionOptions<OUTPUT> },
            }
          : target;
      // From here a signal may be out, so a retry must not find this record `failed`.
      unsent.delete(record.id);
      const result = await this.#sendNotificationRunSignal<OUTPUT>(signal, deliverTarget);
      let delivered: SendAgentSignalAccepted<OUTPUT>;
      try {
        delivered = await result.accepted;
      } catch (error) {
        // An immediate `deliver` record carries no schedule: without one a
        // failed attempt leaves it pending forever, because no dispatch pass
        // considers it due. That also makes the `pending` -> `failed`
        // transition unreachable for these records, so a sender that queued a
        // signal could never learn it terminally failed. Give it a due time so
        // the dispatcher retries it up to MAX_NOTIFICATION_DELIVERY_ATTEMPTS,
        // and activate the dispatcher schedule for it.
        const failed = await notifications.updateNotification({
          id: record.id,
          threadId: record.threadId,
          deliverAt: now,
          ...resolveDeliveryFailureUpdate(record),
          lastDeliveryAttemptAt: new Date(),
          lastDeliveryError: error instanceof Error ? error.message : 'Notification signal was rejected',
          deliveryReason: decision.reason,
        });
        needsDispatcher = true;
        results.push({ record: failed, decision });
        continue;
      }

      // Another run holds the thread, so the signal was not taken. Schedule the
      // record for the dispatcher without counting a failed attempt.
      if (delivered.action === 'blocked') {
        const deferred = await notifications.updateNotification({
          id: record.id,
          threadId: record.threadId,
          deliverAt: now,
          lastDeliveryAttemptAt: new Date(),
          deliveryReason: decision.reason,
        });
        needsDispatcher = true;
        results.push({ record: deferred, decision, signal: result.signal, accepted: result.accepted });
        continue;
      }

      // The routing policy can resolve to `persist`/`discard` (no run picked the
      // signal up). Don't mark the notification `delivered` in that case — the
      // record stays in its current state with the emitted signal attached.
      if (delivered.action === 'persist' || delivered.action === 'discard') {
        results.push({
          record,
          decision,
          signal: result.signal,
          persisted: result.persisted,
          accepted: result.accepted,
        });
        continue;
      }

      const updated = await notifications.updateNotification({
        id: record.id,
        threadId: record.threadId,
        status: 'delivered',
        deliveredSignalId: result.signal.id,
        deliveryReason: decision.reason,
      });
      requeueNotificationIfWakeFails({
        mastra: this.#mastra,
        storage: notifications,
        record: updated,
        signalId: result.signal.id,
        accepted: delivered,
      });

      results.push({
        record: updated,
        decision,
        runId: 'runId' in delivered ? delivered.runId : undefined,
        signal: result.signal,
        persisted: result.persisted,
        accepted: result.accepted,
      });
    }
    // Every branch finished.
    unsent.clear();

    if (needsDispatcher) {
      await this.#mastra?.__ensureNotificationDispatchReady();
    }

    return results;
  }

  sendSignal<OUTPUT = TOutput>(
    signal: AgentSignal,
    target: SendAgentSignalOptions<OUTPUT>,
  ): SendAgentSignalResult<OUTPUT> {
    const requestedIdlePubSub = (target.ifIdle?.streamOptions as { _pubsub?: PubSub } | undefined)?._pubsub;
    const pubsub =
      this.#resolveThreadStreamPubSub(target) ?? requestedIdlePubSub ?? this.getPubSub() ?? defaultAgentThreadPubSub;
    const idleStreamTarget = this.#getThreadTarget(target.ifIdle?.streamOptions);
    const idleResourceId = idleStreamTarget.resourceId ?? target.resourceId;
    const idleThreadId = idleStreamTarget.threadId ?? target.threadId;
    const idleThreadKey = idleThreadId ? this.#threadStreamKey(idleResourceId, idleThreadId) : undefined;
    const previousThreadPubSubEntry = idleThreadKey
      ? this.#threadStreamPubSubsByThreadKey.get(idleThreadKey)
      : undefined;
    const previousThreadRunId = previousThreadPubSubEntry?.runId;
    const shouldSnapshotIdleWake =
      Boolean(idleThreadId) && target.ifIdle?.behavior !== 'persist' && target.ifIdle?.behavior !== 'discard';
    const shouldTrackIdleWake = shouldSnapshotIdleWake && (Boolean(target.ifIdle) || !target.runId);
    const idleWakeCanRejectBeforeRegistration =
      shouldTrackIdleWake && (Boolean(this.#requestContextSchema) || Boolean(this.#mastra?.getServer()?.fga));
    let acceptedIdleRunId: string | undefined;
    const forgetAcceptedIdleRunPubSub = () => {
      if (!acceptedIdleRunId) return;
      const currentThreadPubSubEntry = idleThreadKey
        ? this.#threadStreamPubSubsByThreadKey.get(idleThreadKey)
        : undefined;
      this.#threadStreamPubSubsByRunId.delete(acceptedIdleRunId);
      if (!idleThreadKey || currentThreadPubSubEntry?.runId !== acceptedIdleRunId) return;
      if (
        previousThreadPubSubEntry &&
        previousThreadPubSubEntry.runId !== acceptedIdleRunId &&
        this.#threadStreamPubSubsByRunId.get(previousThreadPubSubEntry.runId) === previousThreadPubSubEntry.pubsub
      ) {
        this.#threadStreamPubSubsByThreadKey.set(idleThreadKey, previousThreadPubSubEntry);
        return;
      }
      this.#threadStreamPubSubsByThreadKey.delete(idleThreadKey);
    };
    const signalTarget = shouldSnapshotIdleWake
      ? ({
          ...target,
          resourceId: target.resourceId ?? idleResourceId,
          threadId: target.threadId ?? idleThreadId,
          ifIdle: {
            ...(target.ifIdle ?? {}),
            _attachToReservedRun: !target.ifIdle,
            _onThreadStreamRunRejected: forgetAcceptedIdleRunPubSub,
            _skipThreadRunReservationBeforePreflight: idleWakeCanRejectBeforeRegistration,
            streamOptions: {
              ...(target.ifIdle?.streamOptions ?? {}),
              _pubsub: requestedIdlePubSub ?? pubsub,
            },
          },
        } as unknown as SendAgentSignalOptions<OUTPUT>)
      : target;

    const result = agentThreadStreamRuntime.sendSignal<OUTPUT>(
      this.#getThreadRuntimeAgent(),
      signal,
      signalTarget,
      pubsub,
    );
    if (shouldTrackIdleWake && idleThreadId) {
      // Bind the reserved run to the broker captured for this signal before
      // async default-context/FGA preflight completes. Callers may immediately
      // wait by run id, and the agent's active broker can change meanwhile.
      acceptedIdleRunId = result.runId;
      this.#rememberThreadStreamPubSubForTarget(
        {
          runId: result.runId,
          resourceId: idleResourceId,
          threadId: idleThreadId,
        },
        pubsub,
      );

      // The unified accepted result carries the run association: `wake` means this
      // process owns the started stream, `deliver` means the signal joined an
      // existing/winning run. Remember the pubsub for either so later
      // runId/thread-targeted calls route through the same broker (PF-557).
      void result.accepted
        .then(accepted => {
          if (accepted.action !== 'wake' && accepted.action !== 'deliver') {
            forgetAcceptedIdleRunPubSub();
            return;
          }
          if (accepted.runId !== acceptedIdleRunId) {
            forgetAcceptedIdleRunPubSub();
          }
          acceptedIdleRunId = accepted.runId;
          if (accepted.action === 'wake' || accepted.runId !== previousThreadRunId) {
            this.#rememberThreadStreamPubSubForTarget(
              {
                runId: accepted.runId,
                resourceId: idleResourceId,
                threadId: idleThreadId,
              },
              pubsub,
            );
          }
        })
        .catch(forgetAcceptedIdleRunPubSub);
    }
    return result;
  }

  async stream<
    OUTPUT extends StandardSchemaWithJSON<any, any>,
    T extends InferStandardSchemaOutput<OUTPUT> = InferStandardSchemaOutput<OUTPUT>,
  >(
    messages: MessageListInput,
    streamOptions: AgentExecutionOptionsBase<T> & {
      structuredOutput: PublicStructuredOutputOptions<T>;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<T>>;
  async stream<OUTPUT extends {}>(
    messages: MessageListInput,
    streamOptions: AgentExecutionOptionsBase<OUTPUT> & {
      structuredOutput: PublicStructuredOutputOptions<OUTPUT>;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<OUTPUT>>;
  async stream(
    messages: MessageListInput,
    streamOptions: AgentExecutionOptionsBase<unknown> & {
      structuredOutput?: never;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<TOutput>>;
  async stream(messages: MessageListInput): Promise<MastraModelOutput<TOutput>>;
  async stream<OUTPUT = TOutput>(
    messages: MessageListInput,
    streamOptions?: AgentExecutionOptionsBase<any> & {
      structuredOutput?: PublicStructuredOutputOptions<any>;
    } & { model?: DynamicArgument<MastraModelConfig> },
    executionMemoryId?: string,
  ): Promise<MastraModelOutput<OUTPUT> | MastraModelOutput<TOutput> | DurableAgentStreamResult<TOutput>> {
    assertNotMessagesWrapper(messages, { agentName: this.name, method: 'stream' });
    // Client observability data attached to tool-result messages is forwarded
    // and removed before they reach the loop/model.
    const clientObservability = this.#collectClientObservability(messages);
    this.#beginExecutionPolicy();
    if (this.#resolveExecutionEngine()) {
      this.#forwardClientObservability(clientObservability);
      const result = await this.#streamDurable(messages, streamOptions as DurableAgentStreamOptions<TOutput>);
      if (this.returnsDurableStreamResult) return result;
      return Object.assign(result.output, {
        abort: result.abort,
        cleanup: result.cleanup,
        threadId: result.threadId,
        resourceId: result.resourceId,
      });
    }

    const pubsub =
      ((streamOptions as any)?._pubsub as PubSub | undefined) ?? this.getPubSub() ?? defaultAgentThreadPubSub;
    const toolSurfaceFenceOwnerId = randomUUID();
    const streamOptionsBase = { ...(streamOptions ?? {}) };

    // Delegate to the idle-loop wrapper when `untilIdle` is set. Strip
    // `untilIdle` before passing to the wrapper so its internal
    // agent.stream() call doesn't recurse. Signal-woken runs pass
    // `untilIdle: true` so a run with no consumer is still driven to
    // completion (#18493).
    if (streamOptionsBase.untilIdle) {
      const { untilIdle, ...rest } = streamOptionsBase as Record<string, any>;
      const maxIdleMs = typeof untilIdle === 'object' ? untilIdle.maxIdleMs : undefined;
      // Reuse the wrapper entrypoint so the convenience option cannot resolve
      // dynamic defaults or memory before its execution preflight succeeds.
      return (this.streamUntilIdle as any)(messages, { ...rest, maxIdleMs }, executionMemoryId) as Promise<
        MastraModelOutput<OUTPUT>
      >;
    }

    const initialThreadTarget = this.#getThreadTarget(streamOptionsBase);
    const canReserveBeforeDefaults =
      this.#hasExplicitThreadMemory(streamOptionsBase) && !isReadOnlyMemoryExecution(streamOptionsBase.memory);
    const callerProvidedRunId = Boolean(streamOptionsBase.runId);
    const requestContextToUse = streamOptionsBase.requestContext;
    const hasExecutionPreflight = Boolean(this.#requestContextSchema) || Boolean(this.#mastra?.getServer()?.fga);
    const skipExecutionPreflight = Boolean(
      (streamOptionsBase as AgentExecutionPreflightOptions)[SKIP_AGENT_EXECUTION_PREFLIGHT],
    );
    const preflightedDefaultOptions = (streamOptionsBase as AgentExecutionPreflightOptions)[
      STREAM_UNTIL_IDLE_DEFAULT_OPTIONS
    ] as AgentExecutionOptions<OUTPUT> | undefined;
    const needsDefaultRequestContextPreflight = !requestContextToUse && hasExecutionPreflight;
    const staticDefaultOptions =
      !skipExecutionPreflight && needsDefaultRequestContextPreflight && typeof this.#defaultOptions !== 'function'
        ? (this.#defaultOptions as unknown as AgentExecutionOptions<OUTPUT>)
        : undefined;
    const streamOptionsWithRunId = {
      ...streamOptionsBase,
      runId:
        streamOptionsBase.runId ??
        (canReserveBeforeDefaults ? this.#generateStreamRunId(initialThreadTarget) : undefined),
    };
    const ownsExternalReservation = Boolean((streamOptionsWithRunId as any)._threadRunReservationOwner);
    const canReserveBeforePreflight = canReserveBeforeDefaults && !hasExecutionPreflight;
    const releaseReservedRun = canReserveBeforePreflight
      ? agentThreadStreamRuntime.reserveRun(streamOptionsWithRunId as AgentExecutionOptions<OUTPUT>, pubsub, this.id)
      : undefined;
    const reservation: ThreadTurnReservation = {
      owned: Boolean(releaseReservedRun) || ownsExternalReservation,
      release: releaseReservedRun,
      target: releaseReservedRun ? initialThreadTarget : undefined,
    };
    let attemptedRunId = streamOptionsWithRunId.runId;
    if (reservation.owned) {
      this.#rememberThreadStreamPubSub(streamOptionsWithRunId, pubsub);
      reservation.trackedPubSub = {
        runId: streamOptionsWithRunId.runId,
        resourceId: initialThreadTarget.resourceId,
        threadId: initialThreadTarget.threadId,
      };
    } else if (hasExecutionPreflight && streamOptionsWithRunId.runId) {
      this.#threadStreamPubSubsByRunId.set(streamOptionsWithRunId.runId, pubsub);
      reservation.trackedPubSub = { runId: streamOptionsWithRunId.runId };
    }
    let preparedOptionsWithPubSub: (AgentExecutionOptionsBase<any> & { runId?: string; _pubsub: PubSub }) | undefined;
    let preflightedRequestContext: RequestContext | undefined = skipExecutionPreflight
      ? (preflightedDefaultOptions?.requestContext ?? requestContextToUse)
      : undefined;
    let hasPreflightedRequestContext = skipExecutionPreflight;
    let fenceRequestContext = requestContextToUse ?? staticDefaultOptions?.requestContext;
    const reserveAdmittedRun = () => {
      if (reservation.owned || !canReserveBeforeDefaults) return;
      reservation.release = agentThreadStreamRuntime.reserveRun(
        streamOptionsWithRunId as AgentExecutionOptions<OUTPUT>,
        pubsub,
        this.id,
      );
      reservation.owned = Boolean(reservation.release);
      if (!reservation.owned) return;
      reservation.target = initialThreadTarget;
      this.#rememberThreadStreamPubSub(streamOptionsWithRunId, pubsub);
      reservation.trackedPubSub = {
        runId: streamOptionsWithRunId.runId,
        resourceId: initialThreadTarget.resourceId,
        threadId: initialThreadTarget.threadId,
      };
    };
    try {
      if (!skipExecutionPreflight && requestContextToUse) {
        await this.#assertAgentExecutionPreflight(requestContextToUse, {
          memory: streamOptionsWithRunId.memory,
          runId: streamOptionsWithRunId.runId,
          actor: streamOptionsWithRunId.actor,
        });
        preflightedRequestContext = requestContextToUse;
        hasPreflightedRequestContext = true;
        reserveAdmittedRun();
      } else if (!skipExecutionPreflight && staticDefaultOptions) {
        await this.#assertAgentExecutionPreflight(staticDefaultOptions.requestContext, {
          memory: staticDefaultOptions.memory,
          runId: streamOptionsWithRunId.runId,
          actor: streamOptionsWithRunId.actor ?? staticDefaultOptions.actor,
        });
        preflightedRequestContext = staticDefaultOptions.requestContext;
        hasPreflightedRequestContext = true;
        reserveAdmittedRun();
      }
      const defaultOptions =
        preflightedDefaultOptions ??
        staticDefaultOptions ??
        (await this.getDefaultOptions({
          requestContext: requestContextToUse,
        }));
      // A default `untilIdle` takes the idle loop too, as upstream routes on the
      // merged options. A call that set `untilIdle` was routed above. Calls
      // from inside the loop (its first turn and continuations) carry the
      // loop's defaults and never re-enter it.
      const defaultUntilIdle = (defaultOptions as { untilIdle?: boolean | { maxIdleMs?: number } } | undefined)
        ?.untilIdle;
      if (
        streamOptionsBase.untilIdle === undefined &&
        !(STREAM_UNTIL_IDLE_DEFAULT_OPTIONS in streamOptionsBase) &&
        defaultUntilIdle
      ) {
        if (reservation.trackedPubSub) {
          this.#forgetThreadStreamPubSubForTarget(reservation.trackedPubSub);
        } else {
          this.#forgetThreadStreamPubSub(streamOptionsWithRunId);
        }
        if (reservation.release && !ownsExternalReservation) reservation.release();
        reservation.release = undefined;
        const maxIdleMs = typeof defaultUntilIdle === 'object' ? defaultUntilIdle.maxIdleMs : undefined;
        return (this.streamUntilIdle as any)(
          messages,
          {
            ...streamOptionsBase,
            ...(maxIdleMs === undefined ? {} : { maxIdleMs }),
            // Hand the loop the defaults resolved for this route, so it runs
            // with the same snapshot instead of resolving them again.
            [STREAM_UNTIL_IDLE_DEFAULT_OPTIONS]: defaultOptions,
          },
          executionMemoryId,
        ) as Promise<MastraModelOutput<OUTPUT>>;
      }
      const mergedBaseOptions = mergeAgentExecutionOptions(
        withDefaultToolCallConcurrencyLimit(defaultOptions, streamOptionsWithRunId) as Record<string, unknown>,
        streamOptionsWithRunId as Record<string, unknown>,
      ) as AgentExecutionOptions<OUTPUT> & { model?: DynamicArgument<MastraModelConfig> };
      if (mergedBaseOptions.toolsetsMode === 'replace') {
        if (streamOptionsWithRunId.toolsetsMode === 'replace') {
          mergedBaseOptions.toolsets = streamOptionsWithRunId.toolsets ?? {};
        } else if (streamOptionsWithRunId.toolsets !== undefined) {
          mergedBaseOptions.toolsets = streamOptionsWithRunId.toolsets;
        }
      }
      if (requestContextToUse) {
        mergedBaseOptions.requestContext = requestContextToUse;
      } else if (
        hasExecutionPreflight &&
        (!hasPreflightedRequestContext || mergedBaseOptions.requestContext !== preflightedRequestContext)
      ) {
        await this.#assertAgentExecutionPreflight(mergedBaseOptions.requestContext, {
          memory: mergedBaseOptions.memory,
          runId: mergedBaseOptions.runId,
          actor: mergedBaseOptions.actor,
        });
      }
      // Upstream (#26593): resolve the run's agent scopes after the fork's preflight, before the
      // thread reservation reads the (possibly scope-derived) memory identity.
      const idleScopes = (streamOptionsWithRunId as { [IDLE_RUN_SCOPES]?: ResolvedAgentScopes })[IDLE_RUN_SCOPES];
      if (idleScopes) {
        assertRequestContextMatchesResolvedScopes(idleScopes, mergedBaseOptions.requestContext);
      }
      const { options: mergedOptions, resolved: resolvedScopes } = idleScopes
        ? {
            options: applyResolvedAgentScopes(
              mergedBaseOptions,
              idleScopes,
              mergedBaseOptions.requestContext ?? new RequestContext(),
            ),
            resolved: idleScopes,
          }
        : await this.#resolveRunScopes(mergedBaseOptions, {
            callScopes: streamOptionsWithRunId.scopes,
            defaultScopes: defaultOptions?.scopes,
          });
      validateModelTimeoutSettings(mergedOptions.modelSettings?.timeout);
      fenceRequestContext = mergedOptions.requestContext;
      const isReadOnlyThreadRun = isReadOnlyMemoryExecution(mergedOptions.memory);

      if (isReadOnlyThreadRun && reservation.release && !ownsExternalReservation) {
        if (reservation.target) {
          this.#forgetThreadStreamPubSubForTarget({
            runId: streamOptionsWithRunId.runId,
            resourceId: reservation.target.resourceId,
            threadId: reservation.target.threadId,
          });
        }
        reservation.release();
        reservation.release = undefined;
        reservation.owned = false;
        reservation.target = undefined;
        reservation.trackedPubSub = undefined;
      }

      const mergedThreadTarget = this.#getThreadTarget(mergedOptions);
      if (!mergedOptions.runId) {
        mergedOptions.runId = this.#generateStreamRunId(mergedThreadTarget);
      }
      attemptedRunId = mergedOptions.runId;
      if (reservation.owned && reservation.target) {
        if (!this.#sameThreadTarget(reservation.target, mergedThreadTarget)) {
          const retargetedReservation = agentThreadStreamRuntime.retargetReservedRun(
            streamOptionsWithRunId.runId,
            reservation.target,
            mergedThreadTarget,
            pubsub,
            this.id,
          );
          if (retargetedReservation) {
            this.#forgetThreadStreamPubSubForTarget({
              runId: streamOptionsWithRunId.runId,
              resourceId: reservation.target.resourceId,
              threadId: reservation.target.threadId,
            });
            reservation.release = () =>
              agentThreadStreamRuntime.releaseRunReservation(mergedOptions.runId, pubsub, {
                cleanupPrepared: true,
                clearAbort: true,
                rejectOutputWaiters: true,
              });
            reservation.target = mergedThreadTarget;
            this.#rememberThreadStreamPubSubForTarget(
              {
                runId: mergedOptions.runId,
                resourceId: mergedThreadTarget.resourceId,
                threadId: mergedThreadTarget.threadId,
              },
              pubsub,
            );
            reservation.trackedPubSub = {
              runId: mergedOptions.runId,
              resourceId: mergedThreadTarget.resourceId,
              threadId: mergedThreadTarget.threadId,
            };
          } else if (!callerProvidedRunId) {
            this.#forgetThreadStreamPubSubForTarget({
              runId: streamOptionsWithRunId.runId,
              resourceId: reservation.target.resourceId,
              threadId: reservation.target.threadId,
            });
            reservation.release?.();
            reservation.release = undefined;
            reservation.owned = false;
            reservation.target = undefined;
            reservation.trackedPubSub = undefined;
            mergedOptions.runId = this.#generateStreamRunId(mergedThreadTarget);
          }
        }
      }
      if (!reservation.owned && !isReadOnlyThreadRun) {
        reservation.release = agentThreadStreamRuntime.reserveRun(mergedOptions, pubsub, this.id);
        reservation.owned = Boolean(reservation.release);
        if (reservation.owned) {
          reservation.target = this.#getThreadTarget(mergedOptions);
          this.#rememberThreadStreamPubSub(mergedOptions, pubsub);
          reservation.trackedPubSub = {
            runId: mergedOptions.runId,
            resourceId: reservation.target.resourceId,
            threadId: reservation.target.threadId,
          };
        }
      }

      this.#forwardClientObservability(clientObservability);

      const llm = await this.getLLM({
        requestContext: mergedOptions.requestContext,
        model: mergedOptions.model as DynamicArgument<MastraModelConfig, TRequestContext> | undefined,
      });

      const modelInfo = llm.getModel();

      if (!isSupportedLanguageModel(modelInfo)) {
        const modelId = modelInfo.modelId || 'unknown';
        const provider = modelInfo.provider || 'unknown';
        const specVersion = modelInfo.specificationVersion;

        throw new MastraError({
          id: 'AGENT_STREAM_V1_MODEL_NOT_SUPPORTED',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text:
            specVersion === 'v1'
              ? `Agent "${this.name}" is using AI SDK v4 model (${provider}:${modelId}) which is not compatible with stream(). Please use AI SDK v5+ models or call the streamLegacy() method instead. See https://mastra.ai/en/docs/streaming/overview for more information.`
              : `Agent "${this.name}" has a model (${provider}:${modelId}) with unrecognized specificationVersion "${specVersion}". Supported versions: v1 (legacy), v2 (AI SDK v5), v3 (AI SDK v6), v4 (AI SDK v7). Please ensure your AI SDK provider is compatible with this version of Mastra.`,
          details: {
            agentName: this.name,
            modelId,
            provider,
            specificationVersion: specVersion,
          },
        });
      }

      preparedOptionsWithPubSub = await this.#takeThreadTurn(mergedOptions, pubsub, reservation);

      const executeOptions = {
        ...preparedOptionsWithPubSub,
        structuredOutput: mergedOptions.structuredOutput
          ? {
              ...mergedOptions.structuredOutput,
              // Convert PublicSchema to StandardSchemaWithJSON at API boundary
              // This follows the same pattern as Tool/Workflow constructors
              schema: toStandardSchema(mergedOptions.structuredOutput.schema),
              // PF-7309: recorded once from the caller's schema, before any normalization (or kept from upstream).
              sourceDecision: structuredOutputSourceDecision(mergedOptions.structuredOutput as { schema: unknown }),
            }
          : undefined,
        messages,
        resolvedScopes: resolvedScopes.scopes,
        methodType: 'stream',
        _pubsub: pubsub,
        _toolSurfaceFenceOwnerId: toolSurfaceFenceOwnerId,
        // Use agent's maxProcessorRetries as default, allow options to override
        maxProcessorRetries: mergedOptions.maxProcessorRetries ?? this.#maxProcessorRetries,
      } as unknown as InnerAgentExecutionOptions<OUTPUT>;

      const result = await this.#execute(executeOptions, executionMemoryId);

      if (result.status !== 'success') {
        if (result.status === 'failed') {
          throw new MastraError(
            {
              id: 'AGENT_STREAM_FAILED',
              domain: ErrorDomain.AGENT,
              category: ErrorCategory.USER,
            },
            // pass original error to preserve stack trace
            result.error,
          );
        }
        throw new MastraError({
          id: 'AGENT_STREAM_UNKNOWN_ERROR',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: 'An unknown error occurred while streaming',
        });
      }

      const output = result.result as MastraModelOutput<OUTPUT>;
      const outputFenceRequestContext = mergedOptions.requestContext;

      if (outputFenceRequestContext && readToolSurfaceFence(outputFenceRequestContext, output.runId)) {
        void output.getFullOutput().then(
          full => {
            if (full.finishReason === 'suspended') {
              suspendToolSurfaceFence(outputFenceRequestContext, output.runId, toolSurfaceFenceOwnerId);
            } else {
              clearToolSurfaceFence(outputFenceRequestContext, output.runId, toolSurfaceFenceOwnerId);
            }
          },
          () => {
            clearToolSurfaceFence(outputFenceRequestContext, output.runId, toolSurfaceFenceOwnerId);
          },
        );
      }

      this.#registerThreadTurn(output, preparedOptionsWithPubSub, reservation);
      return output;
    } catch (error) {
      if (fenceRequestContext) {
        clearToolSurfaceFence(fenceRequestContext, attemptedRunId, toolSurfaceFenceOwnerId);
      }
      if (!reservation.trackedPubSub) this.#forgetThreadStreamPubSub(streamOptionsWithRunId);
      this.#giveUpThreadTurn(reservation, attemptedRunId, pubsub);
      throw error;
    }
  }

  /**
   * @deprecated Use `stream(messages, { untilIdle: true })` instead.
   *
   * Streams the agent's response and keeps the stream open until all
   * background tasks dispatched during this turn (and any triggered by
   * follow-up turns) complete. When a background task finishes, its tool
   * result is injected into memory by the tool-call-step's `onResult` hook,
   * and this method re-enters the agentic loop via `agent.stream([], ...)`
   * so the LLM can process the result immediately — without waiting for a
   * new user message.
   *
   * Invariants:
   * - Only one inner LLM stream runs at a time (a completion arriving
   *   mid-turn is queued and processed after the current turn ends).
   * - When there are no running background tasks and no queued completions,
   *   the outer stream closes.
   * - If the agent has no memory configured, this falls through to a plain
   *   `stream()` call since continuation requires memory.
   *
   * Return shape: `streamUntilIdle` returns a `MastraModelOutput` that looks
   * like the one from `stream()` — *only* `fullStream` spans the initial
   * turn **and** any auto-continuations. Aggregate properties (`text`,
   * `toolCalls`, `toolResults`, `finishReason`, `messageList`,
   * `getFullOutput()`) still resolve against the **first turn's** internal
   * buffer. If you need an aggregate view across continuations, consume
   * `fullStream` yourself and accumulate — or follow up with `agent.generate`
   * once the stream closes.
   *
   * @example
   * ```typescript
   * const stream = await agent.streamUntilIdle('Research solana for me', {
   *   memory: { thread: 't1', resource: 'u1' },
   * });
   *
   * for await (const chunk of stream.fullStream) {
   *   // chunks from the initial turn AND any continuation turns
   *   // triggered by background task completions flow through here
   * }
   * ```
   */
  async streamUntilIdle<
    OUTPUT extends StandardSchemaWithJSON<any, any>,
    T extends InferStandardSchemaOutput<OUTPUT> = InferStandardSchemaOutput<OUTPUT>,
  >(
    messages: MessageListInput,
    streamOptions: AgentExecutionOptionsBase<T> & {
      structuredOutput: PublicStructuredOutputOptions<T>;
      maxIdleMs?: number;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<T>>;
  async streamUntilIdle<OUTPUT extends {}>(
    messages: MessageListInput,
    streamOptions: AgentExecutionOptionsBase<OUTPUT> & {
      structuredOutput: PublicStructuredOutputOptions<OUTPUT>;
      maxIdleMs?: number;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<OUTPUT>>;
  async streamUntilIdle(
    messages: MessageListInput,
    streamOptions: AgentExecutionOptionsBase<unknown> & {
      structuredOutput?: never;
      maxIdleMs?: number;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<TOutput>>;
  async streamUntilIdle(messages: MessageListInput): Promise<MastraModelOutput<TOutput>>;
  async streamUntilIdle<OUTPUT = TOutput>(
    messages: MessageListInput,
    streamOptions?: AgentExecutionOptionsBase<any> & {
      structuredOutput?: PublicStructuredOutputOptions<any>;
      /** Close the outer stream after this many ms of idleness. Default: 5 minutes. */
      maxIdleMs?: number;
    } & { model?: DynamicArgument<MastraModelConfig> },
    executionMemoryId?: string,
  ): Promise<MastraModelOutput<OUTPUT>> {
    assertNotMessagesWrapper(messages, { agentName: this.name, method: 'streamUntilIdle' });
    if (this.#resolveExecutionEngine()) {
      const { maxIdleMs, ...opts } = streamOptions ?? {};
      return (this.stream as any)(messages, { ...opts, untilIdle: maxIdleMs === undefined ? true : { maxIdleMs } });
    }
    const pubsub =
      (streamOptions as { _pubsub?: PubSub } | undefined)?._pubsub ?? this.getPubSub() ?? defaultAgentThreadPubSub;
    let streamOptionsWithPubSub: Record<string | symbol, any> & { maxIdleMs?: number; _pubsub: PubSub } = {
      ...(streamOptions ?? {}),
      _pubsub: pubsub,
    };
    if (streamOptionsWithPubSub.requestContext) {
      await this.#assertAgentExecutionPreflight(streamOptionsWithPubSub.requestContext, {
        memory: streamOptionsWithPubSub.memory,
        runId: streamOptionsWithPubSub.runId,
        actor: streamOptionsWithPubSub.actor,
      });
      streamOptionsWithPubSub = {
        ...streamOptionsWithPubSub,
        [SKIP_AGENT_EXECUTION_PREFLIGHT]: true,
      };
    } else if (this.#requestContextSchema || this.#mastra?.getServer()?.fga) {
      // A route from `stream()` hands over the defaults it routed on; resolving
      // them again could pick a different configuration for the same call.
      const defaultOptions =
        streamOptionsWithPubSub[STREAM_UNTIL_IDLE_DEFAULT_OPTIONS] ??
        (await this.getDefaultOptions({
          requestContext: streamOptionsWithPubSub.requestContext,
        }));
      const preflightOptions = deepMerge(
        defaultOptions as Record<string, unknown>,
        streamOptionsWithPubSub as Record<string, unknown>,
      ) as AgentExecutionOptionsBase<any> & { requestContext?: RequestContext; runId?: string };
      await this.#assertAgentExecutionPreflight(preflightOptions.requestContext, {
        memory: preflightOptions.memory,
        runId: preflightOptions.runId,
        actor: preflightOptions.actor,
      });
      streamOptionsWithPubSub = {
        ...streamOptionsWithPubSub,
        [STREAM_UNTIL_IDLE_DEFAULT_OPTIONS]: preflightOptions as AgentExecutionOptions<any>,
        [SKIP_AGENT_EXECUTION_PREFLIGHT]: true,
      };
    }
    const idleDefaults =
      streamOptionsWithPubSub[STREAM_UNTIL_IDLE_DEFAULT_OPTIONS] ??
      (await this.getDefaultOptions({ requestContext: streamOptionsWithPubSub.requestContext }));
    const idleOptions = mergeAgentExecutionOptions(idleDefaults, streamOptionsWithPubSub);
    const { options: runOptions, resolved: idleScopes } = await this.#resolveRunScopes(idleOptions, {
      callScopes: streamOptions?.scopes,
      defaultScopes: idleDefaults.scopes,
    });
    streamOptionsWithPubSub[STREAM_UNTIL_IDLE_DEFAULT_OPTIONS] = idleDefaults;
    streamOptionsWithPubSub[IDLE_RUN_SCOPES] = idleScopes;
    const { threadId, resourceId } = idleScopes;
    const memory = await this.getMemory({ requestContext: runOptions.requestContext });
    return runStreamUntilIdle<OUTPUT>(
      this,
      messages,
      streamOptionsWithPubSub,
      {
        activeStreams: this.activeStreamUntilIdle,
        scope: {
          threadId,
          resourceId,
          memory,
          scopeKey: threadId || resourceId ? [threadId ?? '', resourceId ?? ''].join('|') : null,
          scopes: idleScopes.scopes,
        },
        continuationOptions: idleContinuationOptions(streamOptions?.memory, runOptions.memory, idleScopes),
        bgManager: this.#mastra?.backgroundTaskManager,
        prepareContinuation:
          this.#requestContextSchema || this.#mastra?.getServer()?.fga
            ? async resolvedOptions => {
                await this.#assertAgentExecutionPreflight(resolvedOptions.requestContext, {
                  memory: resolvedOptions.memory,
                  actor: resolvedOptions.actor,
                });
                return {
                  ...resolvedOptions,
                  [SKIP_AGENT_EXECUTION_PREFLIGHT]: true,
                };
              }
            : undefined,
        prepareResolvedMemoryHandoff: (runId, resolvedMemory, incomingExecutionMemoryId) =>
          this.#prepareResolvedMemoryHandoff(runId, resolvedMemory, incomingExecutionMemoryId),
        resolveRunId: options => this.#generateStreamRunId(this.#getThreadTarget(options)),
      },
      executionMemoryId,
    );
  }

  /**
   * @deprecated Use `resumeStream(resumeData, { untilIdle: true, ... })` instead.
   *
   * Resume-flavored counterpart to {@link streamUntilIdle}. Resumes a
   * previously suspended stream identified by `streamOptions.runId`, then
   * keeps the outer stream open across any continuations that background
   * task completions trigger — same idle-loop semantics as `streamUntilIdle`.
   *
   * Use this when (a) the suspended run produced a background task whose
   * completion should drive a follow-up turn, or (b) a tool dispatched as a
   * background task from inside the resume itself needs the outer stream to
   * stay open until it finishes.
   *
   * @example
   * ```typescript
   * const stream = await agent.resumeStreamUntilIdle(
   *   { approved: true },
   *   { runId: 'previous-run-id', memory: { thread: 't1', resource: 'u1' } },
   * );
   *
   * for await (const chunk of stream.fullStream) {
   *   // chunks from the resumed turn AND any continuation turns
   * }
   * ```
   */
  async resumeStreamUntilIdle<
    OUTPUT extends StandardSchemaWithJSON<any, any>,
    T extends InferStandardSchemaOutput<OUTPUT> = InferStandardSchemaOutput<OUTPUT>,
  >(
    resumeData: any,
    streamOptions: AgentExecutionOptionsBase<T> & {
      structuredOutput: PublicStructuredOutputOptions<T>;
      toolCallId?: string;
      /** Close the outer stream after this many ms of idleness. Default: 5 minutes. */
      maxIdleMs?: number;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<T>>;
  async resumeStreamUntilIdle<OUTPUT extends {}>(
    resumeData: any,
    streamOptions: AgentExecutionOptionsBase<OUTPUT> & {
      structuredOutput: PublicStructuredOutputOptions<OUTPUT>;
      toolCallId?: string;
      maxIdleMs?: number;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<OUTPUT>>;
  async resumeStreamUntilIdle(
    resumeData: any,
    streamOptions: AgentExecutionOptionsBase<unknown> & {
      structuredOutput?: never;
      toolCallId?: string;
      maxIdleMs?: number;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<TOutput>>;
  async resumeStreamUntilIdle<OUTPUT = TOutput>(
    resumeData: any,
    streamOptions?: AgentExecutionOptionsBase<any> & {
      structuredOutput?: PublicStructuredOutputOptions<any>;
      toolCallId?: string;
      maxIdleMs?: number;
    } & { model?: DynamicArgument<MastraModelConfig> },
    executionMemoryId?: string,
  ): Promise<MastraModelOutput<OUTPUT>> {
    // A native execution engine writes no agentic-loop snapshot; its resume handles `untilIdle` itself,
    // as `streamUntilIdle` routes a fresh run.
    if (this.#resolveExecutionEngine()) {
      const { maxIdleMs, ...opts } = streamOptions ?? {};
      return (this.resumeStream as any)(resumeData, {
        ...opts,
        untilIdle: maxIdleMs === undefined ? true : { maxIdleMs },
      });
    }
    const pubsub =
      (streamOptions as { _pubsub?: PubSub } | undefined)?._pubsub ?? this.getPubSub() ?? defaultAgentThreadPubSub;
    let streamOptionsWithPubSub: AgentExecutionOptionsBase<any> & {
      toolCallId?: string;
      maxIdleMs?: number;
      model?: DynamicArgument<MastraModelConfig>;
      _pubsub: PubSub;
      [SKIP_AGENT_EXECUTION_PREFLIGHT]: true;
      [STREAM_UNTIL_IDLE_DEFAULT_OPTIONS]?: AgentExecutionOptions<TOutput>;
    } = {
      ...(streamOptions ?? {}),
      _pubsub: pubsub,
      [SKIP_AGENT_EXECUTION_PREFLIGHT]: true,
    };
    if (streamOptionsWithPubSub.requestContext) {
      // Preflight before idle-wrapper setup, which can resolve defaults and memory before delegating to resumeStream().
      await this.#assertAgentExecutionPreflight(streamOptionsWithPubSub.requestContext, {
        memory: streamOptionsWithPubSub.memory,
        runId: streamOptionsWithPubSub.runId,
        actor: streamOptionsWithPubSub.actor,
      });
    } else {
      // A route from `resumeStream()` hands over the defaults it routed on.
      const defaultOptions =
        streamOptionsWithPubSub[STREAM_UNTIL_IDLE_DEFAULT_OPTIONS] ??
        (await this.getDefaultOptions({
          requestContext: streamOptionsWithPubSub.requestContext,
        }));
      const preflightOptions = deepMerge(
        defaultOptions as Record<string, unknown>,
        streamOptionsWithPubSub as Record<string, unknown>,
      ) as AgentExecutionOptionsBase<any> & { requestContext?: RequestContext; runId?: string };
      await this.#assertAgentExecutionPreflight(preflightOptions.requestContext, {
        memory: preflightOptions.memory,
        runId: preflightOptions.runId,
        actor: preflightOptions.actor,
      });
      streamOptionsWithPubSub = {
        ...streamOptionsWithPubSub,
        _pubsub: pubsub,
        [STREAM_UNTIL_IDLE_DEFAULT_OPTIONS]: preflightOptions as AgentExecutionOptions<TOutput>,
        [SKIP_AGENT_EXECUTION_PREFLIGHT]: true,
      };
    }
    const idleDefaults =
      streamOptionsWithPubSub[STREAM_UNTIL_IDLE_DEFAULT_OPTIONS] ??
      (await this.getDefaultOptions({ requestContext: streamOptionsWithPubSub.requestContext }));
    let idleOptions = mergeAgentExecutionOptions(idleDefaults, streamOptionsWithPubSub);
    // As upstream, an until-idle resume also takes the run id from defaultOptions.
    const runId = idleOptions.runId as string | undefined;
    if (runId && !streamOptionsWithPubSub.runId) {
      // The preflight above saw the caller's options only when the caller passed a request context, so it has not
      // authorized this run yet.
      if (streamOptionsWithPubSub.requestContext) {
        await this.#assertAgentExecutionPreflight(streamOptionsWithPubSub.requestContext, {
          memory: streamOptionsWithPubSub.memory,
          runId,
          actor: streamOptionsWithPubSub.actor,
        });
      }
      streamOptionsWithPubSub.runId = runId;
    }
    const snapshot = runId
      ? (
          await this.#loadAgenticLoopSnapshotOrThrow({
            runId,
            method: 'resumeStream',
            rowOwnership: { requestContext: idleOptions.requestContext, options: { memory: idleOptions.memory } },
          })
        ).snapshot
      : undefined;
    // Upstream (#30190): a caller that names no thread resumes the run on its own thread, not on the thread
    // `defaultOptions` names by now. Only the thread comes from the snapshot: the ownership check in `resumeStream`
    // compares `memory.resource` with the run's owner, so a resource filled in here would pass it for any caller.
    const runThreadId = this.#getSnapshotMemoryInfo(snapshot)?.threadId;
    const defaultThread = idleOptions.memory?.thread as AgentMemoryOption['thread'] | undefined;
    const defaultThreadId = typeof defaultThread === 'string' ? defaultThread : defaultThread?.id;
    if (
      runThreadId &&
      defaultThreadId &&
      defaultThreadId !== runThreadId &&
      !streamOptions?.memory?.thread &&
      !idleOptions.requestContext?.get(MASTRA_THREAD_ID_KEY)
    ) {
      streamOptionsWithPubSub.memory = { ...streamOptions?.memory, thread: runThreadId } as AgentMemoryOption;
      idleOptions = { ...idleOptions, memory: { ...idleOptions.memory, thread: runThreadId } };
    }
    const { options: runOptions, resolved: idleScopes } = await this.#resolveRunScopes(idleOptions, {
      callScopes: streamOptions?.scopes,
      defaultScopes: idleDefaults.scopes,
      existingSnapshot: snapshot,
    });
    streamOptionsWithPubSub[STREAM_UNTIL_IDLE_DEFAULT_OPTIONS] = idleDefaults as AgentExecutionOptions<TOutput>;
    const { threadId, resourceId } = idleScopes;
    const memory = await this.getMemory({ requestContext: runOptions.requestContext });
    return runResumeStreamUntilIdle<OUTPUT>(
      this,
      resumeData,
      streamOptionsWithPubSub,
      {
        activeStreams: this.activeStreamUntilIdle,
        scope: {
          threadId,
          resourceId,
          memory,
          scopeKey: threadId || resourceId ? [threadId ?? '', resourceId ?? ''].join('|') : null,
          scopes: idleScopes.scopes,
        },
        continuationOptions: idleContinuationOptions(streamOptions?.memory, runOptions.memory, idleScopes),
        bgManager: this.#mastra?.backgroundTaskManager,
        prepareContinuation:
          this.#requestContextSchema || this.#mastra?.getServer()?.fga
            ? async resolvedOptions => {
                await this.#assertAgentExecutionPreflight(resolvedOptions.requestContext, {
                  memory: resolvedOptions.memory,
                  actor: resolvedOptions.actor,
                });
                return {
                  ...resolvedOptions,
                  [SKIP_AGENT_EXECUTION_PREFLIGHT]: true,
                };
              }
            : undefined,
        prepareResolvedMemoryHandoff: (runId, resolvedMemory, incomingExecutionMemoryId) =>
          this.#prepareResolvedMemoryHandoff(runId, resolvedMemory, incomingExecutionMemoryId),
        resolveRunId: options => this.#generateStreamRunId(this.#getThreadTarget(options)),
      },
      undefined,
      executionMemoryId,
    );
  }

  /**
   * Resumes a previously suspended stream execution.
   * Used to continue execution after a suspension point (e.g., tool approval, workflow suspend).
   *
   * @example
   * ```typescript
   * // Resume after suspension
   * const stream = await agent.resumeStream(
   *   { approved: true },
   *   { runId: 'previous-run-id' }
   * );
   * ```
   */
  async resumeStream<
    OUTPUT extends StandardSchemaWithJSON<any, any>,
    T extends InferStandardSchemaOutput<OUTPUT> = InferStandardSchemaOutput<OUTPUT>,
  >(
    resumeData: any,
    streamOptions: AgentExecutionOptionsBase<T> & {
      structuredOutput: PublicStructuredOutputOptions<T>;
      toolCallId?: string;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<T>>;
  async resumeStream<OUTPUT extends {}>(
    resumeData: any,
    streamOptions: AgentExecutionOptionsBase<OUTPUT> & {
      structuredOutput: PublicStructuredOutputOptions<OUTPUT>;
      toolCallId?: string;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<OUTPUT>>;
  async resumeStream(
    resumeData: any,
    streamOptions: AgentExecutionOptionsBase<unknown> & {
      structuredOutput?: never;
      toolCallId?: string;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<TOutput>>;
  async resumeStream<OUTPUT = TOutput>(
    resumeData: any,
    streamOptions?: AgentExecutionOptionsBase<any> & {
      structuredOutput?: PublicStructuredOutputOptions<any>;
      toolCallId?: string;
    } & { model?: DynamicArgument<MastraModelConfig> },
    executionMemoryId?: string,
  ): Promise<MastraModelOutput<OUTPUT>> {
    if (this.#resolveExecutionEngine())
      return this.#resumeDurableStream(
        resumeData,
        streamOptions as DurableAgentResumeOptions<TOutput>,
      ) as unknown as Promise<MastraModelOutput<OUTPUT>>;
    const releaseResumeHold = agentThreadStreamRuntime.holdParkedRunForResume(
      streamOptions?.runId ?? '',
      this.getPubSub(),
    );
    try {
      return await this.#resumePlainStream<OUTPUT>(resumeData, streamOptions, executionMemoryId);
    } finally {
      releaseResumeHold();
    }
  }

  async #resumePlainStream<OUTPUT>(
    resumeData: any,
    streamOptions?:
      | ResumeStreamInternalOptions
      | (AgentExecutionOptionsBase<any> & {
          structuredOutput?: PublicStructuredOutputOptions<any>;
          toolCallId?: string;
          model?: DynamicArgument<MastraModelConfig>;
        }),
    executionMemoryId?: string,
    recoverClaimedAt?: number,
  ): Promise<MastraModelOutput<OUTPUT>> {
    resumeData = snapshotAgentExecutionValue(resumeData);
    if (streamOptions) {
      const snapshot = snapshotAgentExecutionOptionsWithRequestContexts(streamOptions, [
        'runId',
        'toolCallId',
        'requestContext',
        'memory',
      ]);
      streamOptions = snapshot.value;
      transferSnapshottedSuspendedToolSurfaceFence(streamOptions, snapshot.requestContextSnapshots);
    }
    // Upstream (#28030): validate timeouts before touching the persisted run. Only
    // context-independent settings here; dynamic defaults are checked after preflight.
    this.__validateStaticModelTimeoutSettings(streamOptions?.modelSettings);
    const pubsub =
      ((streamOptions as any)?._pubsub as PubSub | undefined) ?? this.getPubSub() ?? defaultAgentThreadPubSub;
    const toolSurfaceFenceOwnerId = randomUUID();
    const streamOptionsWithPubSub: ResumeStreamInternalOptions | undefined = streamOptions
      ? {
          ...streamOptions,
          _pubsub: pubsub,
        }
      : undefined;

    // Delegate to the idle-loop wrapper when `untilIdle` is set. Strip
    // `untilIdle` before passing to the wrapper so its internal
    // agent.resumeStream() call doesn't recurse.
    if (streamOptionsWithPubSub?.untilIdle) {
      const { untilIdle, ...rest } = streamOptionsWithPubSub as Record<string, any>;
      const maxIdleMs = typeof untilIdle === 'object' ? untilIdle.maxIdleMs : undefined;
      // Keep the convenience option on the same authorization-before-memory
      // path as resumeStreamUntilIdle before touching the persisted run.
      return (this.resumeStreamUntilIdle as any)(resumeData, { ...rest, maxIdleMs }, executionMemoryId) as Promise<
        MastraModelOutput<OUTPUT>
      >;
    }

    const runId = streamOptionsWithPubSub?.runId ?? '';
    const requestContextToUse = streamOptionsWithPubSub?.requestContext;
    const preflightedDefaultOptions = streamOptionsWithPubSub?.[STREAM_UNTIL_IDLE_DEFAULT_OPTIONS] as
      | AgentExecutionOptions<TOutput>
      | undefined;
    let defaultOptions: AgentExecutionOptions<TOutput> | undefined = preflightedDefaultOptions;
    if (!streamOptionsWithPubSub?.[SKIP_AGENT_EXECUTION_PREFLIGHT]) {
      if (requestContextToUse) {
        // Keep explicit-context resume preflight before snapshot loading/reservation so denied callers cannot touch persisted runs.
        await this.#assertAgentExecutionPreflight(requestContextToUse, {
          memory: streamOptionsWithPubSub.memory,
          runId,
          actor: streamOptionsWithPubSub.actor,
        });
      } else if (this.#requestContextSchema || this.#mastra?.getServer()?.fga) {
        defaultOptions = (await this.getDefaultOptions({
          requestContext: requestContextToUse,
        })) as AgentExecutionOptions<TOutput>;
        await this.#assertAgentExecutionPreflight(defaultOptions.requestContext, {
          memory: defaultOptions.memory,
          runId,
          actor: streamOptionsWithPubSub?.actor ?? defaultOptions.actor,
        });
      }
    }
    const requestedToolCallId = streamOptionsWithPubSub?.toolCallId;
    let { resourceId: runResourceId, snapshot: existingSnapshot } = await this.#loadAgenticLoopSnapshotOrThrow({
      runId,
      method: 'resumeStream',
      rowOwnership: {
        requestContext: requestContextToUse ?? defaultOptions?.requestContext,
        options: {
          memory: streamOptionsWithPubSub?.memory ?? defaultOptions?.memory,
        },
      },
    });
    defaultOptions ??= (await this.getDefaultOptions({
      requestContext: requestContextToUse,
    })) as AgentExecutionOptions<TOutput>;
    // Upstream (#28030): resolved defaults are validated before any resume work starts.
    validateModelTimeoutSettings(
      mergeAgentExecutionOptions(
        defaultOptions as Record<string, unknown>,
        (streamOptionsWithPubSub ?? {}) as Record<string, unknown>,
      ).modelSettings?.timeout,
    );
    // A default `untilIdle` takes the idle loop too (see `stream`). Nothing is
    // reserved yet. Calls from inside the loop carry its defaults and never
    // re-enter it.
    const defaultUntilIdle = (defaultOptions as { untilIdle?: boolean | { maxIdleMs?: number } } | undefined)
      ?.untilIdle;
    if (
      streamOptionsWithPubSub?.untilIdle === undefined &&
      !(streamOptionsWithPubSub && STREAM_UNTIL_IDLE_DEFAULT_OPTIONS in streamOptionsWithPubSub) &&
      defaultUntilIdle
    ) {
      const maxIdleMs = typeof defaultUntilIdle === 'object' ? defaultUntilIdle.maxIdleMs : undefined;
      return (this.resumeStreamUntilIdle as any)(
        resumeData,
        {
          ...(streamOptionsWithPubSub ?? {}),
          ...(maxIdleMs === undefined ? {} : { maxIdleMs }),
          [STREAM_UNTIL_IDLE_DEFAULT_OPTIONS]: defaultOptions,
        },
        executionMemoryId,
      ) as Promise<MastraModelOutput<OUTPUT>>;
    }
    const ownershipOptions = deepMerge(
      defaultOptions as Record<string, unknown>,
      (streamOptionsWithPubSub ?? {}) as Record<string, unknown>,
    ) as typeof defaultOptions & { model?: DynamicArgument<MastraModelConfig> };
    ownershipOptions.requestContext ??= new RequestContext();
    if (ownershipOptions.toolsetsMode === 'replace') {
      if (streamOptionsWithPubSub?.toolsetsMode === 'replace') {
        ownershipOptions.toolsets = streamOptionsWithPubSub.toolsets ?? {};
      } else if (streamOptionsWithPubSub?.toolsets !== undefined) {
        ownershipOptions.toolsets = streamOptionsWithPubSub.toolsets;
      }
    }
    if (requestContextToUse) {
      ownershipOptions.requestContext = requestContextToUse;
    }
    if (
      streamOptionsWithPubSub?.[SKIP_AGENT_EXECUTION_PREFLIGHT] &&
      !requestContextToUse &&
      !preflightedDefaultOptions &&
      (this.#requestContextSchema || this.#mastra?.getServer()?.fga)
    ) {
      await this.#assertAgentExecutionPreflight(ownershipOptions.requestContext, {
        memory: ownershipOptions.memory,
        runId,
        actor: ownershipOptions.actor,
      });
    }

    let snapshotMemoryInfo = this.#verifyAgenticLoopResumeSnapshot({
      method: 'resumeStream',
      runId,
      runResourceId,
      snapshot: existingSnapshot,
      requestContext: ownershipOptions.requestContext,
      options: ownershipOptions,
    });
    const targetIsNotYetSuspended =
      requestedToolCallId !== undefined &&
      !this.#getAgenticLoopSuspendedToolCalls(existingSnapshot).toolCalls.some(
        toolCall => toolCall.toolCallId === requestedToolCallId,
      );
    let targetWaitTimedOut = false;
    if (
      targetIsNotYetSuspended &&
      !(await this.#isSettledStaleToolCallTarget(runId, existingSnapshot, requestedToolCallId))
    ) {
      const refreshedRun = await this.#loadAgenticLoopSnapshotOrThrow({
        runId,
        method: 'resumeStream',
        waitForToolCallId: requestedToolCallId,
      });
      runResourceId = refreshedRun.resourceId ?? runResourceId;
      existingSnapshot = refreshedRun.snapshot;
      snapshotMemoryInfo = this.#verifyAgenticLoopResumeSnapshot({
        method: 'resumeStream',
        runId,
        runResourceId,
        snapshot: existingSnapshot,
        requestContext: ownershipOptions.requestContext,
        options: ownershipOptions,
      });
      targetWaitTimedOut =
        !this.#getAgenticLoopSuspendedToolCalls(existingSnapshot).toolCalls.some(
          toolCall => toolCall.toolCallId === requestedToolCallId,
        ) && (await this.#mayStillSuspendOnToolCall(runId, requestedToolCallId)) === true;
    }
    this.#assertAgenticLoopSuspendedToolCall(existingSnapshot, runId, requestedToolCallId, targetWaitTimedOut);
    const persistedToolSurfaceFence = this.#getAgenticLoopSnapshotToolSurfaceFence(existingSnapshot);
    const streamOptionsWithSnapshotTarget = this.#withSnapshotThreadTarget(streamOptionsWithPubSub, snapshotMemoryInfo);
    const initialThreadTarget = this.#getThreadTarget(streamOptionsWithSnapshotTarget);
    const canReserveBeforeDefaults =
      this.#hasExplicitThreadMemory(streamOptionsWithSnapshotTarget) &&
      !isReadOnlyMemoryExecution(streamOptionsWithSnapshotTarget?.memory);
    if (streamOptionsWithPubSub && canReserveBeforeDefaults && runId) {
      // The suspended segment's terminal delivery can lag its provider; let it
      // park before this same-run resume reserves the thread.
      const priorSegmentSettlement = agentThreadStreamRuntime.waitForSuspendedSegmentSettlement(runId, pubsub);
      if (priorSegmentSettlement) await priorSegmentSettlement;
    }
    // A same-run reservation clears the parked record. Check its thread
    // lease first, while a refusal can still leave the suspension intact.
    if (runId && agentThreadStreamRuntime.isRunParked(runId, pubsub)) {
      await agentThreadStreamRuntime.reacquireParkedRunLease(runId, pubsub);
    }
    let releaseReservedRun =
      streamOptionsWithPubSub && canReserveBeforeDefaults
        ? agentThreadStreamRuntime.reserveRun(
            streamOptionsWithSnapshotTarget as unknown as AgentExecutionOptions<OUTPUT>,
            pubsub,
            this.id,
          )
        : undefined;
    let reservedThreadTarget = releaseReservedRun ? initialThreadTarget : undefined;
    const ownsExternalReservation = Boolean((streamOptionsWithPubSub as any)?._threadRunReservationOwner);
    let ownsReservation = Boolean(releaseReservedRun) || ownsExternalReservation;
    let trackedThreadStreamPubSubTarget: { runId?: string; resourceId?: string; threadId?: string } | undefined;
    if (streamOptionsWithSnapshotTarget && ownsReservation) {
      this.#rememberThreadStreamPubSub(streamOptionsWithSnapshotTarget, pubsub);
      trackedThreadStreamPubSubTarget = {
        runId: streamOptionsWithSnapshotTarget.runId,
        resourceId: initialThreadTarget.resourceId,
        threadId: initialThreadTarget.threadId,
      };
    }
    let preparedOptionsWithPubSub: (AgentExecutionOptionsBase<any> & { runId?: string; _pubsub: PubSub }) | undefined;
    let fenceRequestContext = ownershipOptions.requestContext;
    let stagedToolSurfaceFenceRestore = false;
    let resumeClaim: AgentLoopResumeClaim | undefined;

    try {
      let mergedStreamOptions = mergeAgentExecutionOptions(
        withDefaultToolCallConcurrencyLimit(defaultOptions, streamOptionsWithSnapshotTarget) as Record<string, unknown>,
        (streamOptionsWithSnapshotTarget ?? {}) as Record<string, unknown>,
      ) as typeof defaultOptions & { model?: DynamicArgument<MastraModelConfig> };
      // Upstream (#28030): resume validates timeouts like generation does.
      validateModelTimeoutSettings(mergedStreamOptions.modelSettings?.timeout);
      if (mergedStreamOptions.toolsetsMode === 'replace') {
        if (streamOptionsWithSnapshotTarget?.toolsetsMode === 'replace') {
          mergedStreamOptions.toolsets = streamOptionsWithSnapshotTarget.toolsets ?? {};
        } else if (streamOptionsWithSnapshotTarget?.toolsets !== undefined) {
          mergedStreamOptions.toolsets = streamOptionsWithSnapshotTarget.toolsets;
        }
      }
      if (requestContextToUse) {
        mergedStreamOptions.requestContext = requestContextToUse;
      }
      mergedStreamOptions.requestContext ??= ownershipOptions.requestContext;
      // Upstream (#26593): a resumed run keeps the scopes it suspended with; the returned options
      // carry the run-scoped request context copy.
      const { options: scopedStreamOptions, resolved: resolvedScopes } = await this.#resolveRunScopes(
        mergedStreamOptions,
        {
          callScopes: streamOptionsWithSnapshotTarget?.scopes,
          defaultScopes: defaultOptions?.scopes,
          existingSnapshot,
        },
      );
      mergedStreamOptions = scopedStreamOptions;
      // Scope resolution keeps (or replaces with a run-scoped copy) the context set just above.
      mergedStreamOptions.requestContext ??= ownershipOptions.requestContext;
      fenceRequestContext = mergedStreamOptions.requestContext;
      // Upstream (#27747): precedence is resume call > the run's own flag > defaultOptions (merged above).
      const persistedReturnScorerData =
        streamOptionsWithSnapshotTarget?.returnScorerData === undefined
          ? getSnapshotReturnScorerData(existingSnapshot)
          : undefined;
      if (persistedReturnScorerData !== undefined) mergedStreamOptions.returnScorerData = persistedReturnScorerData;
      const runAutoResume =
        streamOptionsWithSnapshotTarget?.autoResumeSuspendedTools ?? findLatestSuspendedAutoResume(existingSnapshot);
      if (runAutoResume !== undefined) mergedStreamOptions.autoResumeSuspendedTools = runAutoResume;
      // Upstream (#27130): reject resume data that fails the tool's resumeSchema while still suspended.
      await this.#validateToolResumeData({
        snapshot: existingSnapshot,
        toolCallId: requestedToolCallId,
        resumeData,
        requestContext: mergedStreamOptions.requestContext,
        toolsets: mergedStreamOptions.toolsets,
        clientTools: mergedStreamOptions.clientTools,
        runId,
        method: 'resumeStream',
      });
      const isReadOnlyThreadRun = isReadOnlyMemoryExecution(mergedStreamOptions.memory);

      if (isReadOnlyThreadRun && releaseReservedRun && !ownsExternalReservation) {
        if (reservedThreadTarget) {
          this.#forgetThreadStreamPubSubForTarget({
            runId: streamOptionsWithSnapshotTarget?.runId,
            resourceId: reservedThreadTarget.resourceId,
            threadId: reservedThreadTarget.threadId,
          });
        }
        releaseReservedRun();
        releaseReservedRun = undefined;
        ownsReservation = false;
        reservedThreadTarget = undefined;
        trackedThreadStreamPubSubTarget = undefined;
      }

      if (ownsReservation && reservedThreadTarget) {
        const mergedThreadTarget = this.#getThreadTarget(mergedStreamOptions);
        if (!this.#sameThreadTarget(reservedThreadTarget, mergedThreadTarget)) {
          const retargetedReservation = agentThreadStreamRuntime.retargetReservedRun(
            streamOptionsWithSnapshotTarget?.runId,
            reservedThreadTarget,
            mergedThreadTarget,
            pubsub,
            this.id,
          );
          if (retargetedReservation) {
            this.#forgetThreadStreamPubSubForTarget({
              runId: streamOptionsWithSnapshotTarget?.runId,
              resourceId: reservedThreadTarget.resourceId,
              threadId: reservedThreadTarget.threadId,
            });
            releaseReservedRun = () =>
              agentThreadStreamRuntime.releaseRunReservation(
                (mergedStreamOptions as { runId?: string }).runId,
                pubsub,
                {
                  cleanupPrepared: true,
                  clearAbort: true,
                  rejectOutputWaiters: true,
                },
              );
            reservedThreadTarget = mergedThreadTarget;
            this.#rememberThreadStreamPubSubForTarget(
              {
                runId: (mergedStreamOptions as { runId?: string }).runId,
                resourceId: mergedThreadTarget.resourceId,
                threadId: mergedThreadTarget.threadId,
              },
              pubsub,
            );
            trackedThreadStreamPubSubTarget = {
              runId: (mergedStreamOptions as { runId?: string }).runId,
              resourceId: mergedThreadTarget.resourceId,
              threadId: mergedThreadTarget.threadId,
            };
          }
        }
      }
      if (!ownsReservation && !isReadOnlyThreadRun) {
        releaseReservedRun = agentThreadStreamRuntime.reserveRun(
          mergedStreamOptions as unknown as AgentExecutionOptions<OUTPUT>,
          pubsub,
          this.id,
        );
        ownsReservation = Boolean(releaseReservedRun);
        if (ownsReservation) {
          reservedThreadTarget = this.#getThreadTarget(mergedStreamOptions);
          this.#rememberThreadStreamPubSub(mergedStreamOptions, pubsub);
          trackedThreadStreamPubSubTarget = {
            runId: (mergedStreamOptions as { runId?: string }).runId,
            resourceId: reservedThreadTarget.resourceId,
            threadId: reservedThreadTarget.threadId,
          };
        }
      }

      const llm = await this.getLLM({
        requestContext: mergedStreamOptions.requestContext,
        model: mergedStreamOptions.model as DynamicArgument<MastraModelConfig, TRequestContext> | undefined,
      });

      if (!isSupportedLanguageModel(llm.getModel())) {
        const modelInfo = llm.getModel();
        const specVersion = modelInfo.specificationVersion;
        throw new MastraError({
          id: 'AGENT_STREAM_V1_MODEL_NOT_SUPPORTED',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text:
            specVersion === 'v1'
              ? 'V1 models are not supported for resumeStream. Please use streamLegacy instead.'
              : `Model has unrecognized specificationVersion "${specVersion}". Supported versions: v1 (legacy), v2 (AI SDK v5), v3 (AI SDK v6), v4 (AI SDK v7). Please ensure your AI SDK provider is compatible with this version of Mastra.`,
          details: {
            modelId: modelInfo.modelId,
            provider: modelInfo.provider,
            specificationVersion: specVersion,
          },
        });
      }

      let preflightRan = false;
      if (
        !ownsReservation &&
        !isReadOnlyThreadRun &&
        runId &&
        agentThreadStreamRuntime.hasRemoteActiveRun(runId, mergedStreamOptions, pubsub)
      ) {
        // Another process holds the active thread slot for this same run (e.g. `run-suspended`
        // lagged behind storage). Run fork preflight and claim the suspended row atomically
        // before reserving so we do not deadlock waiting on our own parked run.
        await this.#assertAgentExecutionPreflight(mergedStreamOptions.requestContext, {
          memory: mergedStreamOptions.memory,
          runId,
          snapshotMemoryInfo: snapshotMemoryInfo ?? undefined,
          actor: mergedStreamOptions.actor,
        });
        preflightRan = true;
        resumeClaim = await this.#claimSuspendedAgenticLoopRun({
          resumeData,
          snapshot: existingSnapshot,
          runId,
          toolCallId: requestedToolCallId,
          recoverClaimedAt,
          method: 'resumeStream',
        });
        releaseReservedRun = agentThreadStreamRuntime.reserveRun(
          mergedStreamOptions as unknown as AgentExecutionOptions<OUTPUT>,
          pubsub,
          this.id,
          { claimedResume: true },
        );
        ownsReservation = Boolean(releaseReservedRun);
        if (ownsReservation) {
          reservedThreadTarget = this.#getThreadTarget(mergedStreamOptions);
          this.#rememberThreadStreamPubSub(mergedStreamOptions, pubsub);
          trackedThreadStreamPubSubTarget = {
            runId: (mergedStreamOptions as { runId?: string }).runId,
            resourceId: reservedThreadTarget.resourceId,
            threadId: reservedThreadTarget.threadId,
          };
        }
      }

      await agentThreadStreamRuntime.waitForCrossAgentThreadRun(
        this as Agent<any, any, any, any>,
        mergedStreamOptions as unknown as AgentExecutionOptions<OUTPUT>,
        pubsub,
        ownsReservation,
      );
      while (!ownsReservation && !isReadOnlyThreadRun && this.#getThreadTarget(mergedStreamOptions).threadId) {
        releaseReservedRun = agentThreadStreamRuntime.reserveRun(
          mergedStreamOptions as unknown as AgentExecutionOptions<OUTPUT>,
          pubsub,
          this.id,
          resumeClaim ? { claimedResume: true } : undefined,
        );
        ownsReservation = Boolean(releaseReservedRun);
        if (ownsReservation) {
          reservedThreadTarget = this.#getThreadTarget(mergedStreamOptions);
          this.#rememberThreadStreamPubSub(mergedStreamOptions, pubsub);
          trackedThreadStreamPubSubTarget = {
            runId: (mergedStreamOptions as { runId?: string }).runId,
            resourceId: reservedThreadTarget.resourceId,
            threadId: reservedThreadTarget.threadId,
          };
          break;
        }
        await agentThreadStreamRuntime.waitForThreadRunReservation(
          mergedStreamOptions as unknown as AgentExecutionOptions<OUTPUT>,
          pubsub,
          this.id,
          this as Agent<any, any, any, any>,
        );
      }
      if (ownsReservation && reservedThreadTarget) {
        const preparedThreadTarget = this.#getThreadTarget(mergedStreamOptions);
        if (!this.#sameThreadTarget(reservedThreadTarget, preparedThreadTarget)) {
          const retargetedReservation = agentThreadStreamRuntime.retargetReservedRun(
            (mergedStreamOptions as { runId?: string }).runId,
            reservedThreadTarget,
            preparedThreadTarget,
            pubsub,
            this.id,
          );
          if (!retargetedReservation) {
            throw new Error(
              `Agent thread run id "${(mergedStreamOptions as { runId?: string }).runId}" could not be retargeted`,
            );
          }
          this.#forgetThreadStreamPubSubForTarget({
            runId: (mergedStreamOptions as { runId?: string }).runId,
            resourceId: reservedThreadTarget.resourceId,
            threadId: reservedThreadTarget.threadId,
          });
          releaseReservedRun = () =>
            agentThreadStreamRuntime.releaseRunReservation((mergedStreamOptions as { runId?: string }).runId, pubsub, {
              cleanupPrepared: true,
              clearAbort: true,
              rejectOutputWaiters: true,
            });
          reservedThreadTarget = preparedThreadTarget;
          this.#rememberThreadStreamPubSubForTarget(
            {
              runId: (mergedStreamOptions as { runId?: string }).runId,
              resourceId: preparedThreadTarget.resourceId,
              threadId: preparedThreadTarget.threadId,
            },
            pubsub,
          );
          trackedThreadStreamPubSubTarget = {
            runId: (mergedStreamOptions as { runId?: string }).runId,
            resourceId: preparedThreadTarget.resourceId,
            threadId: preparedThreadTarget.threadId,
          };
        }
      }
      // PF-5928 (upstream #26871 over fork PF-513): resuming a parked suspension is a new attempt.
      agentThreadStreamRuntime.admitParkedRunResume(runId, pubsub);
      const preparedOptions = agentThreadStreamRuntime.prepareRunOptions(
        mergedStreamOptions as unknown as AgentExecutionOptions<OUTPUT>,
        pubsub,
        undefined,
        // Upstream (#27791): an abort that fences this resumed suspension drops its stored rows.
        this.#abortedSuspendedRunCleanup(runId),
        this.id,
      );
      preparedOptionsWithPubSub = { ...preparedOptions, _pubsub: pubsub };
      this.#rememberThreadStreamPubSub(preparedOptionsWithPubSub, pubsub);
      trackedThreadStreamPubSubTarget = {
        runId: preparedOptionsWithPubSub.runId,
        ...this.#getThreadTarget(preparedOptionsWithPubSub),
      };

      if (!preflightRan) {
        await this.#assertAgentExecutionPreflight(preparedOptionsWithPubSub.requestContext, {
          memory: preparedOptionsWithPubSub.memory,
          runId: preparedOptionsWithPubSub.runId,
          snapshotMemoryInfo: snapshotMemoryInfo ?? undefined,
          actor: preparedOptionsWithPubSub.actor,
        });
      }
      if (persistedToolSurfaceFence && fenceRequestContext) {
        stageToolSurfaceFenceRestore(fenceRequestContext, runId, persistedToolSurfaceFence);
        stagedToolSurfaceFenceRestore = true;
      }

      // Upstream (#26688): claim the suspended agentic-loop row for exactly one resume, after every
      // fork admission check above and immediately before the resumed loop starts. The claim is
      // released on any failure below and by the loop when the resumed run ends.
      if (!resumeClaim) {
        resumeClaim = await this.#claimSuspendedAgenticLoopRun({
          resumeData,
          snapshot: existingSnapshot,
          runId,
          toolCallId: requestedToolCallId,
          recoverClaimedAt,
          method: 'resumeStream',
        });
      }

      const result = await this.#execute(
        {
          ...preparedOptionsWithPubSub,
          structuredOutput: mergedStreamOptions.structuredOutput
            ? {
                ...mergedStreamOptions.structuredOutput,
                schema: toStandardSchema(mergedStreamOptions.structuredOutput.schema),
                // PF-7309: recorded once from the caller's schema, before any normalization (or kept from upstream).
                sourceDecision: structuredOutputSourceDecision(
                  mergedStreamOptions.structuredOutput as { schema: unknown },
                ),
              }
            : undefined,
          messages: [],
          resolvedScopes: resolvedScopes.scopes,
          resumeContext: {
            resumeData,
            snapshot: existingSnapshot,
            claim: resumeClaim,
          },
          methodType: 'stream',
          _pubsub: pubsub,
          _toolSurfaceFenceOwnerId: toolSurfaceFenceOwnerId,
          // Use agent's maxProcessorRetries as default, allow options to override
          maxProcessorRetries: mergedStreamOptions.maxProcessorRetries ?? this.#maxProcessorRetries,
        } as unknown as InnerAgentExecutionOptions<OUTPUT>,
        executionMemoryId,
      );

      if (result.status !== 'success') {
        this.#forgetThreadStreamPubSub(preparedOptionsWithPubSub);
        if (releaseReservedRun) {
          releaseReservedRun();
        } else if (runId && preparedOptionsWithPubSub.abortSignal) {
          agentThreadStreamRuntime.releaseThreadRunReservation(
            runId,
            pubsub,
            undefined,
            preparedOptionsWithPubSub.abortSignal,
          );
        }
        if (result.status === 'failed') {
          throw new MastraError(
            {
              id: 'AGENT_STREAM_FAILED',
              domain: ErrorDomain.AGENT,
              category: ErrorCategory.USER,
            },
            // pass original error to preserve stack trace
            result.error,
          );
        }
        throw new MastraError({
          id: 'AGENT_STREAM_UNKNOWN_ERROR',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: 'An unknown error occurred while streaming',
        });
      }

      const completion = agentThreadStreamRuntime.registerRun(
        this as Agent<any, any, any, any>,
        result.result as unknown as MastraModelOutput<OUTPUT>,
        preparedOptionsWithPubSub as unknown as AgentExecutionOptions<OUTPUT>,
        pubsub,
        { resumes: true },
      );
      this.#trackThreadStreamPubSub(
        result.result as unknown as MastraModelOutput<OUTPUT>,
        preparedOptionsWithPubSub,
        completion,
      );

      const output = result.result as unknown as MastraModelOutput<OUTPUT>;
      if (fenceRequestContext && readToolSurfaceFence(fenceRequestContext, runId)) {
        void output.getFullOutput().then(
          full => {
            if (full.finishReason === 'suspended') {
              suspendToolSurfaceFence(fenceRequestContext, runId, toolSurfaceFenceOwnerId);
            } else {
              clearToolSurfaceFence(fenceRequestContext, runId, toolSurfaceFenceOwnerId);
            }
          },
          () => {
            clearToolSurfaceFence(fenceRequestContext, runId, toolSurfaceFenceOwnerId);
          },
        );
      }

      return output;
    } catch (error) {
      await resumeClaim?.release();
      if (stagedToolSurfaceFenceRestore && fenceRequestContext) {
        consumeToolSurfaceFenceRestore(fenceRequestContext, runId);
      }
      if (fenceRequestContext) clearToolSurfaceFence(fenceRequestContext, runId, toolSurfaceFenceOwnerId);
      if (preparedOptionsWithPubSub) {
        this.#forgetThreadStreamPubSub(preparedOptionsWithPubSub);
      } else if (trackedThreadStreamPubSubTarget) {
        this.#forgetThreadStreamPubSubForTarget(trackedThreadStreamPubSubTarget);
      } else {
        this.#forgetThreadStreamPubSub(streamOptionsWithSnapshotTarget ?? {});
      }
      if (releaseReservedRun) {
        releaseReservedRun();
      } else if (runId && preparedOptionsWithPubSub?.abortSignal) {
        agentThreadStreamRuntime.releaseThreadRunReservation(
          runId,
          pubsub,
          undefined,
          preparedOptionsWithPubSub.abortSignal,
        );
      }
      throw error;
    }
  }

  /**
   * Resumes a previously suspended generate execution.
   * Used to continue execution after a suspension point (e.g., tool approval, workflow suspend).
   *
   * @example
   * ```typescript
   * // Resume after suspension
   * const stream = await agent.resumeGenerate(
   *   { approved: true },
   *   { runId: 'previous-run-id' }
   * );
   * ```
   */
  async resumeGenerate<
    OUTPUT extends StandardSchemaWithJSON<any, any>,
    T extends InferStandardSchemaOutput<OUTPUT> = InferStandardSchemaOutput<OUTPUT>,
  >(
    resumeData: any,
    options: AgentExecutionOptionsBase<T> & {
      structuredOutput: PublicStructuredOutputOptions<T>;
      toolCallId?: string;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<FullOutput<T>>;
  async resumeGenerate<OUTPUT extends {}>(
    resumeData: any,
    options: AgentExecutionOptionsBase<OUTPUT> & {
      structuredOutput: PublicStructuredOutputOptions<OUTPUT>;
      toolCallId?: string;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<FullOutput<OUTPUT>>;
  async resumeGenerate(
    resumeData: any,
    options: AgentExecutionOptionsBase<unknown> & {
      structuredOutput?: never;
      toolCallId?: string;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<FullOutput<TOutput>>;
  async resumeGenerate<OUTPUT = TOutput>(
    resumeData: any,
    options?: AgentExecutionOptionsBase<any> & {
      structuredOutput?: PublicStructuredOutputOptions<any>;
      toolCallId?: string;
    } & { model?: DynamicArgument<MastraModelConfig> },
    executionMemoryId?: string,
  ): Promise<FullOutput<OUTPUT>> {
    if (this.#resolveExecutionEngine())
      return this.#resumeDurableGenerate(Array.from(arguments)) as unknown as Promise<FullOutput<OUTPUT>>;
    const pubsub = (options as { _pubsub?: PubSub } | undefined)?._pubsub ?? this.getPubSub();
    const releaseResumeHold = agentThreadStreamRuntime.holdParkedRunForResume(options?.runId ?? '', pubsub);
    try {
      return await this.#resumePlainGenerate<OUTPUT>(resumeData, options, executionMemoryId);
    } finally {
      releaseResumeHold();
    }
  }

  async #resumePlainGenerate<OUTPUT>(
    resumeData: any,
    options?: AgentExecutionOptionsBase<any> & {
      structuredOutput?: PublicStructuredOutputOptions<any>;
      toolCallId?: string;
      model?: DynamicArgument<MastraModelConfig>;
    },
    executionMemoryId?: string,
  ): Promise<FullOutput<OUTPUT>> {
    resumeData = snapshotAgentExecutionValue(resumeData);
    if (options) {
      const snapshot = snapshotAgentExecutionOptionsWithRequestContexts(options, [
        'runId',
        'toolCallId',
        'requestContext',
        'memory',
      ]);
      options = snapshot.value;
      transferSnapshottedSuspendedToolSurfaceFence(options, snapshot.requestContextSnapshots);
    }
    // Upstream (#28030): validate timeouts before touching the persisted run (see resumeStream).
    this.__validateStaticModelTimeoutSettings(options?.modelSettings);
    const requestContextToUse = options?.requestContext;
    const toolSurfaceFenceOwnerId = randomUUID();
    let defaultOptions: AgentExecutionOptions<TOutput> | undefined;
    if (requestContextToUse) {
      // Keep explicit-context resume preflight before snapshot loading/model resolution so denied callers cannot touch persisted runs.
      await this.#assertAgentExecutionPreflight(requestContextToUse, {
        memory: options?.memory,
        runId: options?.runId,
        actor: options?.actor,
      });
    } else if (this.#requestContextSchema || this.#mastra?.getServer()?.fga) {
      defaultOptions = (await this.getDefaultOptions({
        requestContext: requestContextToUse,
      })) as AgentExecutionOptions<TOutput>;
      await this.#assertAgentExecutionPreflight(defaultOptions.requestContext, {
        memory: defaultOptions.memory,
        runId: options?.runId,
        actor: options?.actor ?? defaultOptions.actor,
      });
    }

    const runId = options?.runId ?? '';
    let { resourceId: runResourceId, snapshot: existingSnapshot } = await this.#loadAgenticLoopSnapshotOrThrow({
      runId,
      method: 'resumeGenerate',
      rowOwnership: {
        requestContext: requestContextToUse ?? defaultOptions?.requestContext,
        options: {
          memory: options?.memory ?? defaultOptions?.memory,
        },
      },
    });

    defaultOptions ??= (await this.getDefaultOptions({
      requestContext: requestContextToUse,
    })) as AgentExecutionOptions<TOutput>;

    const mergedBaseOptions = mergeAgentExecutionOptions(
      withDefaultToolCallConcurrencyLimit(defaultOptions, options) as Record<string, unknown>,
      (options ?? {}) as Record<string, unknown>,
    ) as typeof defaultOptions & { model?: DynamicArgument<MastraModelConfig> };
    // Upstream (#28030): resume validates timeouts like generation does.
    validateModelTimeoutSettings(mergedBaseOptions.modelSettings?.timeout);
    mergedBaseOptions.requestContext ??= new RequestContext();
    if (mergedBaseOptions.toolsetsMode === 'replace') {
      if (options?.toolsetsMode === 'replace') {
        mergedBaseOptions.toolsets = options.toolsets ?? {};
      } else if (options?.toolsets !== undefined) {
        mergedBaseOptions.toolsets = options.toolsets;
      }
    }
    if (requestContextToUse) {
      mergedBaseOptions.requestContext = requestContextToUse;
    }
    const requestedToolCallId = options?.toolCallId;
    let snapshotMemoryInfo = this.#verifyAgenticLoopResumeSnapshot({
      method: 'resumeGenerate',
      runId,
      runResourceId,
      snapshot: existingSnapshot,
      requestContext: mergedBaseOptions.requestContext,
      options: mergedBaseOptions,
    });
    const targetIsNotYetSuspended =
      requestedToolCallId !== undefined &&
      !this.#getAgenticLoopSuspendedToolCalls(existingSnapshot).toolCalls.some(
        toolCall => toolCall.toolCallId === requestedToolCallId,
      );
    let targetWaitTimedOut = false;
    if (
      targetIsNotYetSuspended &&
      !(await this.#isSettledStaleToolCallTarget(runId, existingSnapshot, requestedToolCallId))
    ) {
      const refreshedRun = await this.#loadAgenticLoopSnapshotOrThrow({
        runId,
        method: 'resumeGenerate',
        waitForToolCallId: requestedToolCallId,
      });
      runResourceId = refreshedRun.resourceId ?? runResourceId;
      existingSnapshot = refreshedRun.snapshot;
      snapshotMemoryInfo = this.#verifyAgenticLoopResumeSnapshot({
        method: 'resumeGenerate',
        runId,
        runResourceId,
        snapshot: existingSnapshot,
        requestContext: mergedBaseOptions.requestContext,
        options: mergedBaseOptions,
      });
      targetWaitTimedOut =
        !this.#getAgenticLoopSuspendedToolCalls(existingSnapshot).toolCalls.some(
          toolCall => toolCall.toolCallId === requestedToolCallId,
        ) && (await this.#mayStillSuspendOnToolCall(runId, requestedToolCallId)) === true;
    }
    this.#assertAgenticLoopSuspendedToolCall(existingSnapshot, runId, requestedToolCallId, targetWaitTimedOut);
    const persistedToolSurfaceFence = this.#getAgenticLoopSnapshotToolSurfaceFence(existingSnapshot);
    // Upstream (#27747): precedence is resume call > the run's own flag > defaultOptions (merged above).
    const persistedReturnScorerData =
      options?.returnScorerData === undefined ? getSnapshotReturnScorerData(existingSnapshot) : undefined;
    if (persistedReturnScorerData !== undefined) mergedBaseOptions.returnScorerData = persistedReturnScorerData;
    const runAutoResume = options?.autoResumeSuspendedTools ?? findLatestSuspendedAutoResume(existingSnapshot);
    if (runAutoResume !== undefined) mergedBaseOptions.autoResumeSuspendedTools = runAutoResume;
    // Upstream (#26593): a resumed run keeps the scopes it suspended with. Ownership above is
    // verified against the caller's own options; execution uses the run-scoped copy and carries
    // the snapshot's thread/resource target when the caller omitted memory.
    const mergedBaseWithSnapshotTarget =
      this.#withSnapshotThreadTarget(mergedBaseOptions, snapshotMemoryInfo) ?? mergedBaseOptions;
    const { options: mergedOptions, resolved: resolvedScopes } = await this.#resolveRunScopes(
      mergedBaseWithSnapshotTarget,
      {
        callScopes: options?.scopes,
        defaultScopes: defaultOptions?.scopes,
        existingSnapshot,
      },
    );
    // Scope resolution keeps (or replaces with a run-scoped copy) the context set above.
    mergedOptions.requestContext ??= mergedBaseOptions.requestContext;
    if (runId) mergedOptions.runId = runId;
    // Upstream (#27130): reject resume data that fails the tool's resumeSchema while still suspended.
    await this.#validateToolResumeData({
      snapshot: existingSnapshot,
      toolCallId: requestedToolCallId,
      resumeData,
      requestContext: mergedOptions.requestContext,
      toolsets: mergedOptions.toolsets,
      clientTools: mergedOptions.clientTools,
      runId,
      method: 'resumeGenerate',
    });
    const actor = mergedOptions.actor;

    await this.#assertAgentExecutionPreflight(mergedOptions.requestContext, {
      memory: mergedOptions.memory,
      runId: mergedOptions.runId,
      snapshotMemoryInfo: snapshotMemoryInfo ?? undefined,
      actor,
    });

    const llm = await this.getLLM({
      requestContext: mergedOptions.requestContext,
      model: mergedOptions.model as DynamicArgument<MastraModelConfig, TRequestContext> | undefined,
    });

    const modelInfo = llm.getModel();

    if (!isSupportedLanguageModel(modelInfo)) {
      const modelId = modelInfo.modelId || 'unknown';
      const provider = modelInfo.provider || 'unknown';
      const specVersion = modelInfo.specificationVersion;
      throw new MastraError({
        id: 'AGENT_GENERATE_V1_MODEL_NOT_SUPPORTED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text:
          specVersion === 'v1'
            ? `Agent "${this.name}" is using AI SDK v4 model (${provider}:${modelId}) which is not compatible with generate(). Please use AI SDK v5+ models or call the generateLegacy() method instead. See https://mastra.ai/en/docs/streaming/overview for more information.`
            : `Agent "${this.name}" has a model (${provider}:${modelId}) with unrecognized specificationVersion "${specVersion}". Supported versions: v1 (legacy), v2 (AI SDK v5), v3 (AI SDK v6), v4 (AI SDK v7). Please ensure your AI SDK provider is compatible with this version of Mastra.`,
        details: {
          agentName: this.name,
          modelId,
          provider,
          specificationVersion: specVersion,
        },
      });
    }

    const pubsub =
      (options as { _pubsub?: PubSub } | undefined)?._pubsub ?? this.getPubSub() ?? defaultAgentThreadPubSub;
    const reservation: ThreadTurnReservation = { owned: false };
    let fenceRequestContext = mergedOptions.requestContext;
    let output: MastraModelOutput<OUTPUT>;
    let stagedToolSurfaceFenceRestore = false;
    let resumeClaim: AgentLoopResumeClaim | undefined;
    try {
      if (runId && this.#getThreadTarget(mergedOptions).threadId && !isReadOnlyMemoryExecution(mergedOptions.memory)) {
        // The suspended segment's terminal delivery can lag its provider; let it
        // park before this same-run resume reserves the thread.
        const priorSegmentSettlement = agentThreadStreamRuntime.waitForSuspendedSegmentSettlement(runId, pubsub);
        if (priorSegmentSettlement) await priorSegmentSettlement;
      }
      // Generation resumes must also refuse a thread taken by a successor, before
      // claiming or reserving the thread clears the parked record.
      await agentThreadStreamRuntime.reacquireParkedRunLease(runId, pubsub);
      // Upstream (#26688): claim the suspended agentic-loop row for exactly one resume BEFORE
      // taking thread ownership from the parked run, so a lost/failed claim leaves the parked
      // run intact and only the winning process transfers the thread lease.
      resumeClaim = await this.#claimSuspendedAgenticLoopRun({
        resumeData,
        snapshot: existingSnapshot,
        runId,
        toolCallId: requestedToolCallId,
        method: 'resumeGenerate',
      });
      const preparedOptions = await this.#takeThreadTurn(mergedOptions, pubsub, reservation, {
        isResume: true,
        claimedResume: true,
      });
      fenceRequestContext = preparedOptions.requestContext ?? mergedOptions.requestContext;
      if (persistedToolSurfaceFence && fenceRequestContext) {
        stageToolSurfaceFenceRestore(fenceRequestContext, runId, persistedToolSurfaceFence);
        stagedToolSurfaceFenceRestore = true;
      }
      const result = await this.#execute(
        {
          ...preparedOptions,
          actor,
          structuredOutput: mergedOptions.structuredOutput
            ? {
                ...mergedOptions.structuredOutput,
                schema: toStandardSchema(mergedOptions.structuredOutput.schema),
                // PF-7309: recorded once from the caller's schema, before any normalization (or kept from upstream).
                sourceDecision: structuredOutputSourceDecision(mergedOptions.structuredOutput as { schema: unknown }),
              }
            : undefined,
          messages: [],
          resolvedScopes: resolvedScopes.scopes,
          resumeContext: {
            resumeData,
            snapshot: existingSnapshot,
            claim: resumeClaim,
          },
          methodType: 'generate',
          _pubsub: pubsub,
          _toolSurfaceFenceOwnerId: toolSurfaceFenceOwnerId,
          // Use agent's maxProcessorRetries as default, allow options to override
          maxProcessorRetries: mergedOptions.maxProcessorRetries ?? this.#maxProcessorRetries,
        } as unknown as InnerAgentExecutionOptions<OUTPUT> & { _threadStreamPubSub?: PubSub },
        executionMemoryId,
      );

      if (result.status !== 'success') {
        if (result.status === 'failed') {
          throw new MastraError(
            {
              id: 'AGENT_GENERATE_FAILED',
              domain: ErrorDomain.AGENT,
              category: ErrorCategory.USER,
            },
            // pass original error to preserve stack trace
            result.error,
          );
        }
        throw new MastraError({
          id: 'AGENT_GENERATE_UNKNOWN_ERROR',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: 'An unknown error occurred while generating',
        });
      }

      if (typeof result.result?.getFullOutput !== 'function') {
        throw new MastraError({
          id: 'AGENT_GENERATE_MALFORMED_RESULT',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.SYSTEM,
          text: 'Execution workflow produced a result without getFullOutput — this usually means the evented engine failed to deliver events (e.g. socket publish failure)',
        });
      }

      output = result.result as MastraModelOutput<OUTPUT>;
      // Replace the parked thread record (or take over the same-run lease from another process)
      // so completion releases the thread lease and drains queued input (and a re-suspension stays tracked).
      this.#registerThreadTurn(output, preparedOptions, reservation, { resumes: true });
    } catch (error) {
      await resumeClaim?.release();
      if (stagedToolSurfaceFenceRestore && fenceRequestContext) {
        consumeToolSurfaceFenceRestore(fenceRequestContext, runId);
      }
      if (fenceRequestContext) {
        clearToolSurfaceFence(fenceRequestContext, runId, toolSurfaceFenceOwnerId);
      }
      if (mergedOptions.requestContext && mergedOptions.requestContext !== fenceRequestContext) {
        clearToolSurfaceFence(mergedOptions.requestContext, runId, toolSurfaceFenceOwnerId);
      }
      this.#giveUpThreadTurn(reservation, runId, pubsub);
      throw error;
    }

    let fullOutput: Awaited<ReturnType<MastraModelOutput<OUTPUT>['getFullOutput']>>;
    try {
      fullOutput = (await output.getFullOutput()) as Awaited<ReturnType<MastraModelOutput<OUTPUT>['getFullOutput']>>;
    } catch (error) {
      await resumeClaim?.release();
      if (fenceRequestContext) {
        clearToolSurfaceFence(fenceRequestContext, runId, toolSurfaceFenceOwnerId);
      }
      if (mergedOptions.requestContext && mergedOptions.requestContext !== fenceRequestContext) {
        clearToolSurfaceFence(mergedOptions.requestContext, runId, toolSurfaceFenceOwnerId);
      }
      throw error;
    }
    const error = fullOutput.error;

    if (error) {
      if (fenceRequestContext) {
        clearToolSurfaceFence(fenceRequestContext, runId, toolSurfaceFenceOwnerId);
      }
      if (mergedOptions.requestContext && mergedOptions.requestContext !== fenceRequestContext) {
        clearToolSurfaceFence(mergedOptions.requestContext, runId, toolSurfaceFenceOwnerId);
      }
      throw error;
    }

    const fenceTarget = fenceRequestContext ?? mergedOptions.requestContext;
    if (fenceTarget) {
      if (fullOutput.finishReason === 'suspended') {
        suspendToolSurfaceFence(fenceTarget, runId, toolSurfaceFenceOwnerId);
      } else {
        clearToolSurfaceFence(fenceTarget, runId, toolSurfaceFenceOwnerId);
      }
    }
    if (mergedOptions.requestContext && mergedOptions.requestContext !== fenceTarget) {
      clearToolSurfaceFence(mergedOptions.requestContext, runId, toolSurfaceFenceOwnerId);
    }

    return fullOutput;
  }

  async #resumeDurableStream(
    resumeData: unknown,
    streamOptions?: DurableAgentResumeOptions<TOutput> & { runId?: string },
  ): Promise<AgentStreamOutput<TOutput>> {
    const runId = streamOptions?.runId;
    if (!runId) {
      throw new Error('resumeStream() on DurableAgent requires a runId in streamOptions.');
    }
    const { runId: _runId, ...resumeOptions } = streamOptions;
    const result = await this.resume(runId, resumeData, {
      ...resumeOptions,
      // Close when the resumed workflow suspends again so the caller's reader terminates.
      closeOnSuspend: resumeOptions.closeOnSuspend ?? true,
    });
    return Object.assign(result.output, {
      abort: result.abort,
      cleanup: result.cleanup,
      threadId: result.threadId,
      resourceId: result.resourceId,
    });
  }
  async #resumeDurableGenerate(args: unknown[]): Promise<FullOutput<TOutput>> {
    const { runId, resumeData, options } = normalizeResumeGenerateArgs<DurableAgentResumeOptions<TOutput>>(args);
    const result = await this.resume(runId, resumeData, {
      ...options,
      closeOnSuspend: true,
    });
    let suspended = false;
    try {
      const fullOutput = await result.output.getFullOutput();
      if (fullOutput.error) throw fullOutput.error;
      suspended = fullOutput.finishReason === 'suspended';
      if (suspended) {
        await getRunRegistryEntry(result.runId, this.#mastra)?.workflowExecution;
      }
      if (!fullOutput.runId) {
        fullOutput.runId = result.runId;
      }
      return fullOutput;
    } finally {
      if (!suspended) result.cleanup();
    }
  }

  async recoverResume<OUTPUT = TOutput>(
    options: AgentExecutionOptionsBase<any> & {
      runId: string;
      structuredOutput?: PublicStructuredOutputOptions<any>;
    } & { model?: DynamicArgument<MastraModelConfig> },
  ): Promise<MastraModelOutput<OUTPUT>> {
    // A durable/evented run keeps its resume intent in the engine's snapshot, not the plain
    // loop's; refuse before the plain lookup reports the suspension as missing.
    if (!this.returnsDurableStreamResult && this.#resolveExecutionEngine())
      throw new MastraError({
        id: 'AGENT_RECOVER_RESUME_UNSUPPORTED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" recoverResume() is not supported when the agent runs on a durable or evented execution engine. Use recover(runId) to continue an interrupted run.`,
        details: { agentName: this.name, runId: options.runId },
      });
    const releaseResumeHold = agentThreadStreamRuntime.holdParkedRunForResume(options.runId, this.getPubSub());
    try {
      const { snapshot } = await this.#loadAgenticLoopSnapshotOrThrow({
        runId: options.runId,
        method: 'recoverResume',
      });
      const intent = this.#getRecoverableResumeIntent(snapshot, options.runId);
      return await this.#resumePlainStream<OUTPUT>(
        intent.resumeData,
        { ...options, toolCallId: intent.toolCallId },
        undefined,
        intent.claimedAt,
      );
    } finally {
      releaseResumeHold();
    }
  }

  /**
   * Approves a pending tool call and resumes execution.
   * Used when `requireToolApproval` is enabled to allow the agent to proceed with a tool call.
   *
   * @example
   * ```typescript
   * const stream = await agent.approveToolCall({
   *   runId: 'pending-run-id'
   * });
   *
   * for await (const chunk of stream) {
   *   console.log(chunk);
   * }
   * ```
   */
  async approveToolCall<OUTPUT = undefined>(
    options: AgentExecutionOptions<OUTPUT> & { runId: string; toolCallId?: string } & {
      model?: DynamicArgument<MastraModelConfig>;
    },
  ): Promise<MastraModelOutput<OUTPUT>> {
    // @ts-expect-error - the types here are wrong
    return this.resumeStream({ approved: true }, options);
  }

  async sendStreamResume<OUTPUT = undefined>(
    options: SendAgentStreamResumeOptions<OUTPUT>,
  ): Promise<SendAgentStreamResumeResult> {
    const { threadId, resourceId, runId, toolCallId, resumeData, streamOptions } = options;

    if (!threadId || !resourceId || !runId) {
      throw new MastraError({
        id: 'AGENT_SEND_STREAM_RESUME_MISSING_TARGET',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: 'sendStreamResume() requires threadId, resourceId, and runId.',
        details: { threadId, resourceId, runId, agentName: this.name },
      });
    }

    const pubsub = this.getPubSub();
    let resumableRun = agentThreadStreamRuntime.getResumableThreadRun(
      { threadId, resourceId, runId, toolCallId },
      pubsub,
    );
    const resumableFromLocal = Boolean(resumableRun);

    if (!resumableRun) {
      // A local run can belong to an earlier segment of a cross-instance
      // execution. Check storage when it does not hold this suspension.
      let suspendedRuns: AgentRun[] = [];
      try {
        ({ runs: suspendedRuns } = await this.listSuspendedRuns({
          threadId,
          resourceId,
          requestContext: streamOptions?.requestContext,
        }));
      } catch (error) {
        if (!(error instanceof MastraError) || error.id !== 'AGENT_LIST_SUSPENDED_RUNS_NO_STORAGE') {
          throw error;
        }
      }

      const storedRun = suspendedRuns.find(
        run =>
          run.runId === runId && (!toolCallId || run.toolCalls.some(toolCall => toolCall.toolCallId === toolCallId)),
      );
      if (storedRun) {
        resumableRun = { runId, toolCallId };
      }
    }

    if (!resumableRun) {
      throw new MastraError({
        id: 'AGENT_SEND_STREAM_RESUME_NO_SUSPENDED_THREAD_RUN',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" sendStreamResume() could not find a suspended run "${runId}" for thread "${threadId}".`,
        details: {
          threadId,
          resourceId,
          runId,
          agentName: this.name,
        },
      });
    }

    const resumeOptions = (streamOptions ?? {}) as AgentExecutionOptionsBase<unknown> & { toolCallId?: string };

    await agentThreadStreamRuntime.queueStreamResume(
      runId,
      async () => {
        const queuedResumableRun = resumableFromLocal
          ? agentThreadStreamRuntime.getResumableThreadRun(
              { threadId, resourceId, runId, toolCallId: resumableRun.toolCallId },
              this.getPubSub(),
            )
          : resumableRun;
        if (!queuedResumableRun) {
          throw new MastraError({
            id: 'AGENT_SEND_STREAM_RESUME_NO_SUSPENDED_THREAD_RUN',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.USER,
            text: `Agent "${this.name}" sendStreamResume() could not find a suspended run "${runId}" for thread "${threadId}".`,
            details: {
              threadId,
              resourceId,
              runId,
              agentName: this.name,
            },
          });
        }

        return this.resumeStream(resumeData, {
          ...resumeOptions,
          runId,
          ...(queuedResumableRun.toolCallId ? { toolCallId: queuedResumableRun.toolCallId } : {}),
          memory: {
            ...(resumeOptions.memory ?? {}),
            thread: threadId,
            resource: resourceId,
          },
        });
      },
      this.getPubSub(),
    );

    return { accepted: true, runId, toolCallId: resumableRun.toolCallId };
  }

  async sendToolApproval<OUTPUT = undefined>(
    options: AgentExecutionOptions<OUTPUT> & {
      threadId: string;
      resourceId: string;
      toolCallId?: string;
      approved: boolean;
      /** Resume data for a `suspend()`-parked call identified by `toolCallId`. */
      resumeData?: unknown;
      declineContext?: { reason?: string; message?: string };
      messages?: MessageListInput;
      streamOptions?: AgentExecutionOptions<OUTPUT>;
    },
  ): Promise<{ accepted: true; runId: string; toolCallId?: string }> {
    const optionsSnapshot = snapshotAgentExecutionOptionsWithRequestContexts(options, [
      'threadId',
      'resourceId',
      'toolCallId',
      'approved',
      'resumeData',
      'declineContext',
      'messages',
      'streamOptions',
      'requestContext',
      'memory',
    ]);
    options = optionsSnapshot.value;
    const {
      threadId,
      resourceId,
      approved,
      resumeData: customResumeData,
      declineContext,
      messages,
      streamOptions,
      ...executionOptions
    } = options;
    const hasMessages = messages !== undefined;

    if (hasMessages && customResumeData !== undefined) {
      throw new MastraError({
        id: 'AGENT_SEND_TOOL_APPROVAL_CONFLICTING_CONTINUATION_INPUT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" sendToolApproval() accepts messages or resumeData, not both.`,
        details: { threadId, resourceId, agentName: this.name },
      });
    }

    if (hasMessages && !approved) {
      throw new MastraError({
        id: 'AGENT_SEND_TOOL_APPROVAL_MESSAGES_REQUIRE_APPROVAL',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" sendToolApproval() only accepts messages when approved is true.`,
        details: { threadId, resourceId, agentName: this.name },
      });
    }

    if (customResumeData !== undefined && !options.toolCallId) {
      throw new MastraError({
        id: 'AGENT_SEND_TOOL_APPROVAL_RESUME_DATA_REQUIRES_TOOL_CALL_ID',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" sendToolApproval() requires toolCallId when resumeData is provided.`,
        details: { threadId, resourceId, agentName: this.name },
      });
    }

    const activeRunId = this.getActiveThreadRunId({ threadId, resourceId });
    let runId: string | undefined;
    let recoveredToolCallId = options.toolCallId;
    let suspendedRuns: AgentRun[] = [];
    let suspendedRunDiscoveryAvailable = true;
    const discoverSuspendedRuns = async () =>
      this.listSuspendedRuns({
        threadId,
        resourceId,
        requestContext: executionOptions.requestContext,
      });
    try {
      ({ runs: suspendedRuns } = await discoverSuspendedRuns());
    } catch (error) {
      // Preserve the in-memory-only path when storage is not configured. Driver
      // failures and authorization failures remain visible.
      if (!(error instanceof MastraError) || error.id !== 'AGENT_LIST_SUSPENDED_RUNS_NO_STORAGE') {
        throw error;
      }
      suspendedRunDiscoveryAvailable = false;
    }

    type ApprovalCandidate = {
      run: Pick<AgentRun, 'runId'>;
      toolCall: { toolCallId?: string; requiresApproval: boolean };
    };
    const collectCandidates = (runs: AgentRun[]): ApprovalCandidate[] =>
      runs
        .filter(run => !executionOptions.runId || run.runId === executionOptions.runId)
        .flatMap(run =>
          run.toolCalls
            .filter(toolCall => toolCall.requiresApproval || customResumeData !== undefined)
            .filter(toolCall => !options.toolCallId || toolCall.toolCallId === options.toolCallId)
            .map(toolCall => ({ run, toolCall })),
        );
    const hasExactStoredCall = (runs: AgentRun[]) =>
      runs.some(
        run => run.runId === activeRunId && run.toolCalls.some(toolCall => toolCall.toolCallId === options.toolCallId),
      );

    let candidates = collectCandidates(suspendedRuns);
    const exactActiveRunRequested = Boolean(
      activeRunId && options.toolCallId && executionOptions.runId === activeRunId,
    );
    const localResumableRun = exactActiveRunRequested
      ? agentThreadStreamRuntime.getResumableThreadRun(
          {
            threadId,
            resourceId,
            runId: activeRunId!,
            toolCallId: options.toolCallId,
            ...(customResumeData === undefined && !hasMessages ? { suspensionKind: 'approval' as const } : {}),
          },
          this.getPubSub(),
        )
      : undefined;

    // A remote subscriber can observe the next sequential approval before its
    // owner persists the replacement snapshot. Without local suspension metadata,
    // wait for the exact stored occurrence (and its approval kind) instead of
    // treating the previous call's row as authority or fabricating a candidate.
    // Upstream parity (queued approvals): a call addressed by toolCallId on the thread's active
    // run may be answered while that run is still resuming an earlier call. Wait for storage to
    // re-suspend the run on that exact call instead of rejecting; storage stays the authority.
    const queuedActiveRunCall = Boolean(activeRunId && options.toolCallId && !executionOptions.runId);
    if (
      (exactActiveRunRequested || queuedActiveRunCall) &&
      !localResumableRun &&
      candidates.length === 0 &&
      suspendedRunDiscoveryAvailable &&
      !hasMessages &&
      !hasExactStoredCall(suspendedRuns)
    ) {
      const deadline = Date.now() + 2000;
      while (candidates.length === 0 && !hasExactStoredCall(suspendedRuns) && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 25));
        ({ runs: suspendedRuns } = await discoverSuspendedRuns());
        candidates = collectCandidates(suspendedRuns);
      }
    }

    // Only locally observed, exact suspension metadata may bridge the interval
    // before storage catches up. Message continuation is a separate active-run
    // mode; approval-shaped resumes additionally require an approval suspension.
    if (
      activeRunId &&
      candidates.length === 0 &&
      exactActiveRunRequested &&
      ((localResumableRun && !hasExactStoredCall(suspendedRuns)) || hasMessages)
    ) {
      candidates.push({
        run: { runId: activeRunId } as AgentRun,
        toolCall: {
          toolCallId: options.toolCallId,
          requiresApproval: customResumeData === undefined,
        },
      });
    }

    if (candidates.length > 1) {
      throw new MastraError({
        id: 'AGENT_SEND_TOOL_APPROVAL_AMBIGUOUS_SUSPENDED_CALLS',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text:
          `Agent "${this.name}" sendToolApproval() found ${candidates.length} matching suspended tool calls for thread "${threadId}". ` +
          `Pass a toolCallId that identifies exactly one call.`,
        details: {
          threadId,
          resourceId,
          agentName: this.name,
          runIds: [...new Set(candidates.map(candidate => candidate.run.runId))].join(', '),
        },
      });
    }

    runId = candidates[0]?.run.runId;
    recoveredToolCallId = candidates[0]?.toolCall.toolCallId;
    if (activeRunId && runId && activeRunId !== runId) {
      throw new MastraError({
        id: 'AGENT_SEND_TOOL_APPROVAL_ACTIVE_RUN_CONFLICT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text:
          `Agent "${this.name}" sendToolApproval() found the requested call in suspended run "${runId}", ` +
          `but run "${activeRunId}" currently owns thread "${threadId}". Resolve the active run first.`,
        details: { threadId, resourceId, agentName: this.name, runId, activeRunId },
      });
    }
    if (hasMessages) {
      if (!activeRunId) {
        throw new MastraError({
          id: 'AGENT_SEND_TOOL_APPROVAL_MESSAGES_REQUIRE_ACTIVE_RUN',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `Agent "${this.name}" sendToolApproval() only accepts messages while an in-memory run owns thread "${threadId}".`,
          details: { threadId, resourceId, agentName: this.name },
        });
      }
      const continuation = agentThreadStreamRuntime.continueWithMessages(
        this as Agent<any, any, any, any>,
        messages,
        {
          resourceId,
          threadId,
          // The continuation is a new turn queued behind the active run (upstream #30190), so it takes
          // the caller's run id or a fresh one; reusing the parked run's id would collide with that run.
          runId: executionOptions.runId,
          streamOptions: deepMerge(
            (streamOptions ?? {}) as Record<string, unknown>,
            executionOptions as Record<string, unknown>,
          ) as unknown as AgentExecutionOptions<OUTPUT>,
        },
        this.getPubSub(),
      );
      return { accepted: continuation.accepted, runId: continuation.runId, toolCallId: options.toolCallId };
    }
    const resolvedFromStorage = Boolean(runId && !activeRunId);
    if (!runId) {
      throw new MastraError({
        id: 'AGENT_SEND_TOOL_APPROVAL_NO_ACTIVE_THREAD_RUN',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text:
          `Agent "${this.name}" sendToolApproval() could not find an active or suspended approval for thread "${threadId}". ` +
          `The run may have already completed or been resumed.`,
        details: {
          threadId,
          resourceId,
          agentName: this.name,
        },
      });
    }

    // Upstream (#25632): an approval-gated call keeps the decision when custom resume data is supplied.
    // Fork: reuse the authorized discovery above (it carries the caller's request context).
    let suspendedRun: AgentRun | undefined = suspendedRuns.find(run => run.runId === runId);
    const pubsub = this.getPubSub();
    const inMemorySuspension = agentThreadStreamRuntime.getResumableThreadRunSuspension(
      { threadId, resourceId, runId, toolCallId: options.toolCallId },
      pubsub,
    );

    if (!suspendedRun && !inMemorySuspension && suspendedRunDiscoveryAvailable) {
      suspendedRun = (await discoverSuspendedRuns()).runs.find(run => run.runId === runId);
    }

    const suspendedToolCall = options.toolCallId
      ? suspendedRun?.toolCalls.find(toolCall => toolCall.toolCallId === options.toolCallId)
      : suspendedRun?.toolCalls[0];
    const approvalGated = inMemorySuspension
      ? inMemorySuspension.kind === 'approval'
      : suspendedToolCall?.requiresApproval === true;

    const resumeOptions = deepMerge(
      (streamOptions ?? {}) as Record<string, unknown>,
      executionOptions as Record<string, unknown>,
    ) as unknown as AgentExecutionOptions<OUTPUT>;

    const customResumeDataCanCarryApproval =
      typeof customResumeData === 'object' && customResumeData !== null && !Array.isArray(customResumeData);
    if (approvalGated && customResumeData !== undefined && !customResumeDataCanCarryApproval) {
      throw new MastraError({
        id: 'AGENT_SEND_TOOL_APPROVAL_INVALID_RESUME_DATA',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" sendToolApproval() requires custom resumeData to be a non-null object for an approval-gated tool call.`,
        details: {
          threadId,
          resourceId,
          runId,
          agentName: this.name,
          ...(options.toolCallId ? { toolCallId: options.toolCallId } : {}),
        },
      });
    }

    const resumeData =
      customResumeData !== undefined
        ? approvalGated && customResumeDataCanCarryApproval
          ? { ...customResumeData, ...(!approved && declineContext ? declineContext : {}), approved }
          : customResumeData
        : approved
          ? { approved }
          : declineContext
            ? { ...declineContext, approved }
            : { approved };
    // PF-1703 strict approval decision kept (PF-5928): the tool step only accepts an approval
    // decision with allowlisted keys, so refuse other custom keys here, before anything resumes,
    // instead of reporting acceptance for a resume that would end in a tool error.
    if (approvalGated && customResumeData !== undefined && parseToolApprovalDecision(resumeData) === undefined) {
      throw new MastraError({
        id: 'AGENT_SEND_TOOL_APPROVAL_INVALID_RESUME_DATA',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" sendToolApproval() custom resumeData for an approval-gated tool call may only carry approval decision fields (reason, message, editedArgs).`,
        details: {
          threadId,
          resourceId,
          runId,
          agentName: this.name,
          ...(options.toolCallId ? { toolCallId: options.toolCallId } : {}),
        },
      });
    }
    const resumeStreamOptions = {
      ...resumeOptions,
      memory: {
        ...(resumeOptions.memory ?? {}),
        thread: threadId,
        resource: resourceId,
      },
    };
    transferSnapshottedSuspendedToolSurfaceFence(
      { ...resumeStreamOptions, runId },
      optionsSnapshot.requestContextSnapshots,
    );

    if (resolvedFromStorage) {
      // Resume directly from the persisted snapshot, mirroring the explicit-runId
      // approveToolCall()/declineToolCall() entry points.
      // @ts-expect-error - resumeStream overloads don't narrow cleanly here; matches
      // the same pattern used by approveToolCall()/declineToolCall() above.
      await this.resumeStream(resumeData, {
        ...resumeStreamOptions,
        runId,
        ...(recoveredToolCallId ? { toolCallId: recoveredToolCallId } : {}),
      });
      return { accepted: true, runId, toolCallId: recoveredToolCallId };
    }

    return this.sendStreamResume({
      threadId,
      resourceId,
      runId,
      toolCallId: recoveredToolCallId,
      resumeData,
      streamOptions: resumeStreamOptions,
    });
  }

  /**
   * Declines a pending tool call and resumes execution.
   * Used when `requireToolApproval` is enabled to prevent the agent from executing a tool call.
   *
   * @example
   * ```typescript
   * const stream = await agent.declineToolCall({
   *   runId: 'pending-run-id',
   *   reason: 'The user does not want to share their location'
   * });
   *
   * for await (const chunk of stream) {
   *   console.log(chunk);
   * }
   * ```
   *
   * @param options.reason - Optional explanation for the decline. It is persisted on the
   * tool invocation's `approval.reason` and surfaced to the model in place of the default
   * "Tool call was not approved by the user" message.
   */
  async declineToolCall<OUTPUT = undefined>(
    options: AgentExecutionOptions<OUTPUT> & { runId: string; toolCallId?: string; reason?: string } & {
      model?: DynamicArgument<MastraModelConfig>;
    },
  ): Promise<MastraModelOutput<OUTPUT>> {
    const { reason, ...resumeOptions } = options;
    // @ts-expect-error - the types here are wrong
    return this.resumeStream({ approved: false, ...(reason !== undefined ? { reason } : {}) }, resumeOptions);
  }

  /**
   * Approves a pending tool call and returns the complete result (non-streaming).
   * Used when `requireToolApproval` is enabled with generate() to allow the agent to proceed.
   *
   * @example
   * ```typescript
   * const output = await agent.generate('Find user', { requireToolApproval: true });
   * if (output.finishReason === 'suspended') {
   *   const result = await agent.approveToolCallGenerate({
   *     runId: output.runId,
   *     toolCallId: output.suspendPayload.toolCallId
   *   });
   *   console.log(result.text);
   * }
   * ```
   */
  async approveToolCallGenerate<OUTPUT = undefined>(
    options: AgentExecutionOptions<OUTPUT> & { runId: string; toolCallId?: string } & {
      model?: DynamicArgument<MastraModelConfig>;
    },
  ): Promise<Awaited<ReturnType<MastraModelOutput<OUTPUT>['getFullOutput']>>> {
    // @ts-expect-error - the types here are wrong
    return this.resumeGenerate({ approved: true }, options);
  }

  /**
   * Declines a pending tool call and returns the complete result (non-streaming).
   * Used when `requireToolApproval` is enabled with generate() to prevent tool execution.
   *
   * @example
   * ```typescript
   * const output = await agent.generate('Find user', { requireToolApproval: true });
   * if (output.finishReason === 'suspended') {
   *   const result = await agent.declineToolCallGenerate({
   *     runId: output.runId,
   *     toolCallId: output.suspendPayload.toolCallId,
   *     reason: 'Budget approval is required first'
   *   });
   *   console.log(result.text);
   * }
   * ```
   *
   * @param options.reason - Optional explanation for the decline, persisted on the tool
   * invocation's `approval.reason` and surfaced to the model.
   */
  async declineToolCallGenerate<OUTPUT = undefined>(
    options: AgentExecutionOptions<OUTPUT> & { runId: string; toolCallId?: string; reason?: string } & {
      model?: DynamicArgument<MastraModelConfig>;
    },
  ): Promise<Awaited<ReturnType<MastraModelOutput<OUTPUT>['getFullOutput']>>> {
    const { reason, ...resumeOptions } = options;
    // @ts-expect-error - the types here are wrong
    return this.resumeGenerate({ approved: false, ...(reason !== undefined ? { reason } : {}) }, resumeOptions);
  }

  /**
   * Legacy implementation of generate method using AI SDK v4 models.
   * Use this method if you need to continue using AI SDK v4 models.
   *
   * @example
   * ```typescript
   * const result = await agent.generateLegacy('What is 2+2?');
   * console.log(result.text);
   * ```
   */
  async generateLegacy(
    messages: MessageListInput,
    args?: AgentGenerateOptions<undefined, undefined> & {
      output?: never;
      experimental_output?: never;
      model?: DynamicArgument<MastraModelConfig>;
    },
  ): Promise<GenerateTextResult<any, undefined>>;
  async generateLegacy<OUTPUT extends ZodSchema | JSONSchema7>(
    messages: MessageListInput,
    args?: AgentGenerateOptions<OUTPUT, undefined> & {
      output?: OUTPUT;
      experimental_output?: never;
      model?: DynamicArgument<MastraModelConfig>;
    },
  ): Promise<GenerateObjectResult<OUTPUT>>;
  async generateLegacy<EXPERIMENTAL_OUTPUT extends ZodSchema | JSONSchema7>(
    messages: MessageListInput,
    args?: AgentGenerateOptions<undefined, EXPERIMENTAL_OUTPUT> & {
      output?: never;
      experimental_output?: EXPERIMENTAL_OUTPUT;
      model?: DynamicArgument<MastraModelConfig>;
    },
  ): Promise<GenerateTextResult<any, EXPERIMENTAL_OUTPUT>>;
  async generateLegacy<
    OUTPUT extends ZodSchema | JSONSchema7 | undefined = undefined,
    EXPERIMENTAL_OUTPUT extends ZodSchema | JSONSchema7 | undefined = undefined,
  >(
    messages: MessageListInput,
    generateOptions: AgentGenerateOptions<OUTPUT, EXPERIMENTAL_OUTPUT> & {
      model?: DynamicArgument<MastraModelConfig>;
    } = {},
  ): Promise<OUTPUT extends undefined ? GenerateTextResult<any, EXPERIMENTAL_OUTPUT> : GenerateObjectResult<OUTPUT>> {
    assertNotMessagesWrapper(messages, { agentName: this.name, method: 'generateLegacy' });
    return this.getLegacyHandler().generateLegacy(messages, generateOptions);
  }

  /**
   * Legacy implementation of stream method using AI SDK v4 models.
   * Use this method if you need to continue using AI SDK v4 models.
   *
   * @example
   * ```typescript
   * const result = await agent.streamLegacy('Tell me a story');
   * for await (const chunk of result.textStream) {
   *   process.stdout.write(chunk);
   * }
   * ```
   */
  async streamLegacy<
    OUTPUT extends ZodSchema | JSONSchema7 | undefined = undefined,
    EXPERIMENTAL_OUTPUT extends ZodSchema | JSONSchema7 | undefined = undefined,
  >(
    messages: MessageListInput,
    args?: AgentStreamOptions<OUTPUT, EXPERIMENTAL_OUTPUT> & {
      output?: never;
      experimental_output?: never;
      model?: DynamicArgument<MastraModelConfig>;
    },
  ): Promise<StreamTextResult<any, OUTPUT>>;
  async streamLegacy<
    OUTPUT extends ZodSchema | JSONSchema7 | undefined = undefined,
    EXPERIMENTAL_OUTPUT extends ZodSchema | JSONSchema7 | undefined = undefined,
  >(
    messages: MessageListInput,
    args?: AgentStreamOptions<OUTPUT, EXPERIMENTAL_OUTPUT> & {
      output?: OUTPUT;
      experimental_output?: never;
      model?: DynamicArgument<MastraModelConfig>;
    },
  ): Promise<StreamObjectResult<OUTPUT extends ZodSchema | JSONSchema7 ? OUTPUT : never> & TracingProperties>;
  async streamLegacy<
    OUTPUT extends ZodSchema | JSONSchema7 | undefined = undefined,
    EXPERIMENTAL_OUTPUT extends ZodSchema | JSONSchema7 | undefined = undefined,
  >(
    messages: MessageListInput,
    args?: AgentStreamOptions<OUTPUT, EXPERIMENTAL_OUTPUT> & {
      output?: never;
      experimental_output?: EXPERIMENTAL_OUTPUT;
      model?: DynamicArgument<MastraModelConfig>;
    },
  ): Promise<
    StreamTextResult<any, EXPERIMENTAL_OUTPUT> & {
      partialObjectStream: StreamTextResult<any, EXPERIMENTAL_OUTPUT>['experimental_partialOutputStream'];
    }
  >;
  async streamLegacy<
    OUTPUT extends ZodSchema | JSONSchema7 | undefined = undefined,
    EXPERIMENTAL_OUTPUT extends ZodSchema | JSONSchema7 | undefined = undefined,
  >(
    messages: MessageListInput,
    streamOptions: AgentStreamOptions<OUTPUT, EXPERIMENTAL_OUTPUT> & {
      model?: DynamicArgument<MastraModelConfig>;
    } = {},
  ): Promise<
    | StreamTextResult<any, OUTPUT>
    | (StreamObjectResult<OUTPUT extends ZodSchema | JSONSchema7 ? OUTPUT : never> & TracingProperties)
  > {
    assertNotMessagesWrapper(messages, { agentName: this.name, method: 'streamLegacy' });
    return this.getLegacyHandler().streamLegacy(messages, streamOptions) as Promise<
      | StreamTextResult<any, OUTPUT>
      | (StreamObjectResult<OUTPUT extends ZodSchema | JSONSchema7 ? OUTPUT : never> & TracingProperties)
    >;
  }

  /**
   * Resolves the configuration for title generation.
   * @internal
   */
  resolveTitleGenerationConfig(
    generateTitleConfig:
      | boolean
      | {
          model?: DynamicArgument<MastraModelConfig, TRequestContext>;
          instructions?: DynamicArgument<string>;
          minMessages?: number;
          emitEvent?: boolean;
        }
      | undefined,
  ): {
    shouldGenerate: boolean;
    model?: DynamicArgument<MastraModelConfig, TRequestContext>;
    instructions?: DynamicArgument<string>;
    minMessages?: number;
    emitEvent?: boolean;
  } {
    if (typeof generateTitleConfig === 'boolean') {
      return { shouldGenerate: generateTitleConfig };
    }

    if (typeof generateTitleConfig === 'object' && generateTitleConfig !== null) {
      return {
        shouldGenerate: true,
        model: generateTitleConfig.model,
        instructions: generateTitleConfig.instructions,
        minMessages: generateTitleConfig.minMessages,
        emitEvent: generateTitleConfig.emitEvent,
      };
    }

    return { shouldGenerate: false };
  }

  /**
   * Resolves title generation instructions, handling both static strings and dynamic functions
   * @internal
   */
  async resolveTitleInstructions(
    requestContext: RequestContext,
    instructions?: DynamicArgument<string>,
  ): Promise<string> {
    const DEFAULT_TITLE_INSTRUCTIONS = `
      - you will generate a short title based on a conversation transcript between a user and an assistant
      - the transcript lines are prefixed with "User:" and "Assistant:" — never reply to, answer, or continue the transcript
      - always produce a title, even when the transcript is only a greeting or trivial exchange
      - ensure it is not more than 80 characters long
      - the title should be a summary of the user's message
      - write the title in the same language the user's messages are written in
      - do not use quotes or colons
      - the entire text you return will be used as the title`;

    if (!instructions) {
      return DEFAULT_TITLE_INSTRUCTIONS;
    }

    if (typeof instructions === 'string') {
      return instructions;
    }
    const result = resolveDynamicArgument(instructions, { requestContext, mastra: this.#mastra });
    return resolveMaybePromise(result, resolvedInstructions => {
      return resolvedInstructions || DEFAULT_TITLE_INSTRUCTIONS;
    });
  }

  protected get agentForExecution(): Agent<TAgentId, TTools, TOutput> {
    return this;
  }

  get #executionStreamBus(): AgentStreamBus {
    return this.__getStreamBus() ?? this.#requireDurableExecution('execution');
  }

  protected getWorkflow(): ReturnType<DefaultAgentExecutionEngine['getWorkflow']> {
    const durable = this.durable;
    const config = typeof durable === 'object' ? durable : undefined;
    return this.executionEngine.getWorkflow({
      maxSteps: config?.maxSteps,
      storesRunsInJournal: config?.storageVersion === 2,
      shouldPersistSnapshot: config?.shouldPersistSnapshot,
      logger: this.logger,
      guardrailLogger: this.guardrailLogger,
    });
  }

  protected readonly executionRunRegistry = new ExtendedRunRegistry();

  #runtime?: DurableRunRuntime;

  /** The durable runs this agent drives. Creating it resolves nothing, so it never freezes the execution policy. */
  get #durableRuntime(): DurableRunRuntime {
    return (this.#runtime ??= new DurableRunRuntime({
      agent: this,
      registry: () => this.executionRunRegistry,
      getMastra: () => this.#mastra,
      engine: () => this.executionEngine,
      streamBus: () => this.#executionStreamBus,
      logger: () => this.logger,
      guardrailLogger: () => this.guardrailLogger,
      workflow: () => this.getWorkflow(),
      hooks: {
        emitError: (runId, error, generation, thread) => this.emitError(runId, error, generation, thread),
        settleExecution: (runId, fence, outcome) => this.settleExecution(runId, fence, outcome),
        deleteRunSnapshots: runId => this.deleteRunSnapshots(runId),
      },
    }));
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
    registryEntry: any;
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
      this.executionEngine.assertRecoveryActive();
      executionFence.throwIfLost();
      registryEntry.messageList = messageList;
      registryEntry.agentId = this.id;
      this.#durableRuntime.registry.registerWithMessageList(runId, registryEntry, messageList, {
        threadId,
        resourceId,
      });
      setRunRegistryEntry(runId, registryEntry, this.#mastra);
      await this.#durableRuntime.attachStreamPublisher(runId, { threadId, resourceId });

      // Recovered runs run the agent's default lifecycle callbacks like stream() does, then the
      // caller's. Both run (rather than the caller replacing the default) because
      // recoverActiveRuns() and automatic recovery always pass their own bookkeeping callbacks.
      const defaultOptions = await this.getDefaultOptions({ requestContext });
      const onFinish = async (result: any) => {
        await defaultOptions?.onFinish?.(result);
        await options?.onFinish?.(result);
      };
      const onErrorCallback = async (error: any) => {
        await defaultOptions?.onError?.(error);
        await options?.onError?.(error);
      };
      const onAbortCallback = async (data: any) => {
        await defaultOptions?.onAbort?.(data);
        await options?.onAbort?.(data);
      };

      // Persistent backends may retain chunks from the pre-crash segment.
      const recoverOffset = await this.executionEngine.getPubsubOffset(
        this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub,
        runId,
      );
      this.executionEngine.assertRecoveryActive();
      executionFence.throwIfLost();
      const stream = createDurableAgentStream<TOutput>({
        pubsub: this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub,
        runId,
        minGeneration: executionFence.generation,
        onTerminalEvent: this.#durableRuntime.owningReaderTerminal(runId, executionFence),
        messageId: workflowInput.messageId ?? crypto.randomUUID(),
        model: {
          modelId: workflowInput.modelConfig?.modelId,
          provider: workflowInput.modelConfig?.provider,
          version: 'v3',
        },
        threadId,
        resourceId,
        offset: recoverOffset,
        onChunk: options?.onChunk,
        experimentalTransform: options?.experimentalTransform,
        onStepFinish: options?.onStepFinish,
        onFinish,
        onStreamFinished: scheduleAutoCleanup,
        onError: async error => {
          await onErrorCallback(error);
          scheduleAutoCleanup();
        },
        onAbort: async data => {
          try {
            await onAbortCallback(data);
          } finally {
            scheduleAutoCleanup();
          }
        },
        onSuspended: options?.onSuspended,
        // Close (when requested) on the persisted workflow result in recover(),
        // not on the SUSPENDED event, which can precede a resumable snapshot.
        closeOnSuspend: false,
        messageList,
        messageListFollowsStream: () => !this.executionEngine.executesStepsLocally,
        structuredOutput: registryEntry.structuredOutput,
        processorStates: registryEntry.processorStates,
        resolveOutputProcessors: this.#createOutputProcessorResolver(runId, registryEntry.runtimeBindingId),
        requestContext: registryEntry.requestContext,
        tracingContext: registryEntry.agentSpan ? { currentSpan: registryEntry.agentSpan } : undefined,
        returnScorerData: workflowInput.options?.returnScorerData,
      });
      streamCleanup = stream.cleanup;
      streamOutput = stream.output;
      await this.executionEngine.raceFenceLoss(stream.ready, executionFence).catch(error => {
        if (this.#durableRuntime.isTimedOut(executionFence)) return stream.ready;
        throw error;
      });
      if (
        (await this.#durableRuntime.redeliverDeadlineError(registryEntry, executionFence)) ||
        this.#durableRuntime.isTimedOut(executionFence)
      ) {
        return { stream, threadRegistration };
      }
      this.executionEngine.assertRecoveryActive();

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
            this.executionEngine.assertRecoveryActive();
            executionFence.throwIfLost();
          },
          generation: executionFence.generation,
          // An owned deadline is lost but still owns the run. Only a takeover does not.
          ownershipLost: () => !executionFence.ownsRunTopics(),
          stepOwner: () => getRunRegistryEntry(runId, this.#mastra),
          signalsStore: workflowInput.signalsStored
            ? await durableRunSignalsStore({ mastra: this.#mastra, runId, input: workflowInput, requestContext })
            : undefined,
          resolveSignalsStore: workflowInput.signalsStored
            ? () => durableRunSignalsStore({ mastra: this.#mastra, runId, input: workflowInput, requestContext })
            : undefined,
          // The recovering process holds no call-time processors, so only the run's own marker decides.
          ...(this.#producesThreadStream(workflowInput.options?.callOutputProcessors === true)
            ? // Local subscribers get the recovered stream's start from the local copy, as for a produced resume.
              { produced: true, resumes: true }
            : {}),
          terminateReader: () => {
            stream.detach();
            if (this.#durableRuntime.registry.get(runId) === registryEntry) {
              this.#durableRuntime.registry.cleanup(runId);
            }
            if (getRunRegistryEntry(runId, this.#mastra) === registryEntry) {
              deleteRunRegistryEntry(runId, this.#mastra);
            }
          },
        },
      );
      this.executionEngine.assertRecoveryActive();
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
      if (this.#durableRuntime.registry.get(runId) === registryEntry) {
        this.#durableRuntime.registry.cleanup(runId);
      }
      if (getRunRegistryEntry(runId, this.#mastra) === registryEntry) {
        deleteRunRegistryEntry(runId, this.#mastra);
      }
      if (settlement !== 'superseded') {
        await this.#reportRecoveryFailure(runId, error, executionFence.generation);
      }
      throw error;
    }
  }

  async #reportRecoveryFailure(runId: string, error: unknown, generation: number | undefined): Promise<boolean> {
    // Late setup can fail after pubsub teardown; preserve the failure outcome without publishing.
    if (this.#mastra?.__shuttingDown || !this.executionEngine.shouldReportRecoveryFailure(error)) return false;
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

  /** Rebuilds process-local recovery state from the persisted durable workflow input. */
  async #rehydrateRecoveryState({
    runId,
    workflowInput,
    abortController,
    onTerminalDeadline,
    executionFence,
    originalSpansEnded,
    openStepsOf,
    latestMessageListState,
    checkpointScopeGrant,
  }: {
    runId: string;
    workflowInput: DurableAgenticWorkflowInput;
    abortController: AbortController;
    // Forwarded to `installAbortWithTotalTimeout` so the caller's listener goes at the deadline too.
    onTerminalDeadline?: () => void;
    executionFence: ExecutionFence;
    originalSpansEnded: boolean;
    /** The generations whose MODEL_STEP the crash left open, when the snapshot names them. */
    openStepsOf?: string[];
    /** The transcript as of the crash; `workflowInput` only has the one the run started with. */
    latestMessageListState?: unknown;
    checkpointScopeGrant: DurableRunScopeGrant;
  }): Promise<RehydratedRecoveryState> {
    const requestContext: RequestContext = workflowInput.requestContextEntries
      ? new RequestContext(Object.entries(workflowInput.requestContextEntries) as Iterable<readonly [string, unknown]>)
      : new RequestContext();
    restoreRunAgentScopes(requestContext, checkpointScopeGrant);

    const { threadId, resourceId } = readRunThread(workflowInput);
    restoreRunMemoryContext(requestContext, workflowInput, { threadId, resourceId });

    // PF-1875: reject snapshots that originally executed with processors before
    // resolving models, tools, or opening spans.
    if (workflowInput.hasProcessors) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot cold-recover run "${runId}" because request-local processor state was not persisted.`,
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
    } catch (error) {
      this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] recover(${runId}) messageList deserialize skipped: ${error}`);
    }

    const wrapped = this.agentForExecution;
    let model;
    try {
      model = await wrapped.getModel({ requestContext });
    } catch (error) {
      this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] Failed to resolve model during recover(${runId}): ${error}`);
    }
    // A per-call `model` is a live instance and cannot be persisted, so recovery
    // resolves the agent's own model instead. Say so rather than switching silently.
    const persistedModelId = workflowInput.modelConfig?.modelId;
    if (model && persistedModelId && model.modelId !== persistedModelId) {
      this.#mastra
        ?.getLogger?.()
        ?.warn?.(
          `[DurableAgent] recover(${runId}) continues with the agent's model '${model.modelId}'; the run started with '${persistedModelId}', which cannot be restored.`,
        );
    }
    executionFence.throwIfLost();

    // Restore the live fallback model list the run was prepared with (#22594).
    // The persisted (enabled-only, ordered) list is the source of truth for
    // the run's shape; the live resolution is the only source of real model
    // instances. Ids regenerate on every resolution (`toFallbackEntry` assigns
    // `mdl.id ?? randomUUID()`), so live entries must be rebound to the
    // persisted ids that llm-execution looks models up by — identity first,
    // position only for the unidentifiable residue (see
    // rebindRecoveredModelList).
    let modelList: RegistryModelListEntry[] | undefined;
    const persistedModelList = workflowInput.modelList;
    if (persistedModelList?.length) {
      try {
        const liveModelList = await wrapped.getModelList(requestContext);
        const enabledLive = (liveModelList ?? []).filter(entry => entry.enabled !== false);
        const rebound = rebindRecoveredModelList(persistedModelList, enabledLive);
        modelList = rebound.modelList;
        if (rebound.unbound > 0) {
          this.#mastra
            ?.getLogger?.()
            ?.warn?.(
              `[DurableAgent] recover(${runId}) model list drifted (persisted ${persistedModelList.length} enabled entries, resolved ${enabledLive.length}); ` +
                `bound ${rebound.boundById} by id, ${rebound.boundByPosition} by position; ${rebound.unbound} will resolve from serialized config`,
            );
        }
      } catch (error) {
        this.#mastra
          ?.getLogger?.()
          ?.warn?.(`[DurableAgent] Failed to resolve model list during recover(${runId}): ${error}`);
      }
    }
    executionFence.throwIfLost();

    // Like step-level rehydration, fail recovery rather than run the recovered
    // turn without memory (nothing it produces would be persisted).
    let memory;
    try {
      memory = await wrapped.getMemory({ requestContext });
    } catch (error) {
      this.#mastra
        ?.getLogger?.()
        ?.error?.(`[DurableAgent] Failed to resolve memory during recover(${runId}): ${error}`);
      throw new DurableProcessorRebuildError(this.id, error);
    }
    executionFence.throwIfLost();

    // Resolve processors ONCE against the effective recovery context BEFORE tool
    // assembly so dynamic factories cannot run twice or bypass PF-1875 admission.
    let configuredInputProcessors: any[] = [];
    let inputProcessors: any[] = [];
    let llmRequestInputProcessors: any[] = [];
    let outputProcessors: any[] = [];
    let errorProcessors: any[] = [];
    let hasNonDefaultErrorProcessors = false;
    try {
      if (typeof (wrapped as any).__resolveExecutionProcessors === 'function') {
        const resolvedProcessors = await (wrapped as any).__resolveExecutionProcessors(requestContext, {
          value: memory,
        });
        configuredInputProcessors = resolvedProcessors.configuredInputProcessors ?? [];
        inputProcessors = resolvedProcessors.inputProcessors ?? [];
        llmRequestInputProcessors = resolvedProcessors.llmRequestInputProcessors ?? [];
        outputProcessors = resolvedProcessors.outputProcessors ?? [];
        errorProcessors = resolvedProcessors.errorProcessors ?? [];
        hasNonDefaultErrorProcessors = Boolean(
          resolvedProcessors.hasNonDefaultErrorProcessors ?? resolvedProcessors.hasConfiguredErrorProcessors,
        );
      } else {
        inputProcessors = (await (wrapped as any).listInputProcessors?.(requestContext)) ?? [];
        configuredInputProcessors = inputProcessors;
        llmRequestInputProcessors = (await (wrapped as any).__listLLMRequestProcessors?.(requestContext)) ?? [];
        outputProcessors = (await (wrapped as any).listOutputProcessors?.(requestContext)) ?? [];
        const resolvedErrorProcessors = await (wrapped as any).__resolveRunErrorProcessors?.(
          requestContext,
          undefined,
          { value: memory },
        );
        errorProcessors =
          resolvedErrorProcessors?.errorProcessors ??
          (await (wrapped as any).listErrorProcessors?.(requestContext)) ??
          [];
        hasNonDefaultErrorProcessors = resolvedErrorProcessors
          ? Boolean(
              resolvedErrorProcessors.hasNonDefaultErrorProcessors ??
              resolvedErrorProcessors.hasConfiguredErrorProcessors,
            )
          : errorProcessors.some(processor => !STABILITY_ERROR_PROCESSOR_IDS.includes(processor.id));
      }
    } catch (error) {
      // Running the recovered turn without its processors would silently skip guardrails.
      this.#mastra?.getLogger?.()?.error?.(`[DurableAgent] recover(${runId}) processor resolution failed: ${error}`);
      throw new DurableProcessorRebuildError(this.id, error);
    }
    executionFence.throwIfLost();

    // PF-1875: framework-default error processors (the stability stack) are stateless
    // per request and are rebuilt identically; configured and memory-contributed error
    // processors and input/output processors carry request-local state that cold
    // recovery cannot restore.
    if (
      workflowInput.hasProcessors ||
      inputProcessors.length > 0 ||
      outputProcessors.length > 0 ||
      hasNonDefaultErrorProcessors
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" cannot cold-recover run "${runId}" because request-local processor state was not persisted.`,
        details: { agentName: this.name, runId },
      });
    }

    // Restart reads the persisted workflow input verbatim, so a snapshot lacking a
    // runtimeBindingId would always fail binding verification on step execution.
    // Reject it explicitly before opening spans or registering an entry.
    const runtimeBindingId = workflowInput.runtimeBindingId;
    if (typeof runtimeBindingId !== 'string' || runtimeBindingId.length === 0) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RECOVER_INVALID_SNAPSHOT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `DurableAgent "${this.name}" cannot recover run "${runId}" because its persisted snapshot is missing a runtimeBindingId.`,
        details: { agentName: this.name, runId },
      });
    }

    // The entry below carries a live model, so resolveRuntimeDependencies trusts
    // it as fully hydrated and never rebuilds tools — they must be restored here.
    let tools: Record<string, CoreTool> = {};
    let workspace;
    try {
      tools = await wrapped.getToolsForExecution({
        runId,
        threadId,
        resourceId,
        requestContext,
        isResume: true,
        memoryConfig: workflowInput.state?.memoryConfig,
        autoResumeSuspendedTools: workflowInput.options?.autoResumeSuspendedTools,
        clientTools: workflowInput.options?.clientTools as ToolsInput | undefined,
        resolvedMemory: { value: memory },
        resolvedModel: model,
        resolvedInputProcessors: configuredInputProcessors,
        // Tools a processor (ToolSearch) loaded mid-run are only recorded in the run's transcript (#26437).
        runMessages: latestMessageListState
          ? new MessageList({ threadId, resourceId })
              .deserialize(latestMessageListState as Parameters<MessageList['deserialize']>[0])
              .get.all.db()
          : undefined,
      });
      workspace = await wrapped.getWorkspace({ requestContext });
    } catch (error) {
      this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] recover(${runId}) tool resolution failed: ${error}`);
    }
    executionFence.throwIfLost();

    const saveQueueManager = memory
      ? new SaveQueueManager({
          logger: this.#mastra?.getLogger?.() as any,
          memory,
          onSaved: recordRunSavedMessages(runId, workflowInput.runtimeBindingId),
        })
      : undefined;
    const backgroundTasksConfig = this.getBackgroundTasksConfig?.();
    const backgroundTaskManager = this.#mastra?.backgroundTaskManager;

    const processorStates = new Map<string, any>();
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
          if (origModelSpanData)
            observability
              ?.rebuildSpan(origModelSpanData)
              ?.end({ output, outcome: 'interrupted', stopReason: null, stopReasonContext: null });
          if (origAgentSpanData)
            observability
              ?.rebuildSpan(origAgentSpanData)
              ?.end({ output, outcome: 'interrupted', stopReason: null, stopReasonContext: null });
        } catch (error) {
          this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] Failed to end interrupted spans: ${error}`);
        }
      }
      try {
        const persistedHead = persistedModelList?.find(entry => entry.enabled);
        const agentTracingPolicy =
          typeof wrapped.getTracingPolicy === 'function' ? wrapped.getTracingPolicy() : undefined;
        recoverAgentSpan = openAgentRunSpan({
          agent: wrapped,
          entity: wrapped,
          runId,
          kind: 'recovered',
          tracingPolicy: agentTracingPolicy,
          // The persisted list is the run's shape: the recovered step tries its
          // first enabled entry first, as the live model rebound to that id, or
          // rebuilt from the serialized config when the resolver no longer returns it.
          attributes: modelSpanAttributes(
            modelList?.find(entry => entry.id === persistedHead?.id)?.model ?? persistedHead?.config ?? model,
          ),
          metadata: {
            recovered: true,
            ...(origAgentSpanData?.id ? { recoveredFromSpanId: origAgentSpanData.id } : {}),
          },
          resumeFrom: getResumeTracingContext(origAgentSpanData),
          requestContext,
          mastra: this.#mastra,
        });
        recoverModelSpan = recoverAgentSpan?.createChildSpan({
          type: SpanType.MODEL_GENERATION,
          outcome: null,
          name: `llm: '${model?.modelId ?? ''}'`,
          attributes: { model: model?.modelId, provider: model?.provider, streaming: true },
          tracingPolicy: agentTracingPolicy,
          metadata: { runId, recovered: true },
          requestContext,
        });
      } catch (error) {
        this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] Failed to open recover span: ${error}`);
      }
    }
    // Every worker's steps report under the recovered pair and finish the MODEL_STEP the crashed
    // execution left open. The originals' own steps stay as a suspension ended them.
    carrySegmentSpans(
      requestContext,
      runId,
      recoverAgentSpan
        ? {
            ...openedSegment(recoverAgentSpan, recoverModelSpan),
            adoptsOpenSteps: true,
            ...(openStepsOf
              ? { openStepsOf }
              : originalSpansEnded && origModelSpanData?.id
                ? { endedStepsOf: origModelSpanData.id }
                : {}),
          }
        : null,
    );
    executionFence.throwIfLost();

    const restoredCompletion = await restoreCompletionPolicy({
      agent: wrapped,
      persisted: workflowInput.options?.isTaskComplete,
      requestContext,
      runId,
      logger: this.#mastra?.getLogger?.(),
    });

    const registryEntry = {
      isTaskComplete: restoredCompletion,
      // Call-time toolset tools died with the original process. Mark the entry
      // as a placeholder so the first step rebuilds tools and fails loudly
      // (DURABLE_AGENT_TOOLSETS_UNAVAILABLE) instead of running without them.
      isPlaceholder: (workflowInput.options?.toolsetToolNames?.length ?? 0) > 0,
      // Restore the original run's flag from the persisted snapshot so a
      // warm resume after recovery keeps returning scoringData without the
      // caller re-passing the option.
      returnScorerData: workflowInput.options?.returnScorerData,
      mastra: this.#mastra,
      runtimeBindingId,
      // The live model below makes resolveRuntimeDependencies skip its rebuild,
      // so processor hooks only get the agent if it is stored here.
      agent: wrapped,
      model,
      modelList,
      tools,
      workspace,
      memory,
      saveQueueManager,
      requestContext,
      agentSpan: recoverAgentSpan,
      // Same live handles resume() installs: terminal end()/error() in this process target the
      // recovered spans instead of the persisted originals ended above.
      resumeAgentSpan: recoverAgentSpan,
      resumeModelSpan: recoverModelSpan,
      // abortController/abortSignal are installed by
      // installAbortWithTotalTimeout below, with the run-level budget
      // composed in.
      // Restore the run-level execution budget from the persisted snapshot so
      // a recovered session is bounded like the original one (#21724).
      timeoutTotalMs: workflowInput.options?.modelSettings?.timeout?.totalMs,
      // Rebuild the live structured output config from the persisted JSON Schema
      // so the recovered stream still emits `object-result` chunks.
      structuredOutput: workflowInput.options?.structuredOutput?.schema
        ? {
            ...workflowInput.options.structuredOutput,
            schema: toLiveStructuredOutputSchema(
              workflowInput.options.structuredOutput.schema,
              workflowInput.options.structuredOutput.nullToUndefined,
            ),
          }
        : undefined,
      backgroundTaskManager,
      backgroundTasksConfig,
      inputProcessors,
      llmRequestInputProcessors,
      outputProcessors,
      errorProcessors,
      processorStates,
      // A run that keeps its signals in storage reads them there from any process.
      ...(workflowInput.signalsStored
        ? {}
        : {
            drainPendingSignals: (scope?: 'pending' | 'pre-run') => wrapped.__getDrainPendingSignals()(runId, scope),
            enqueuePendingSignal: (signalInput: AgentSignalInput) =>
              wrapped.__getEnqueuePendingSignal()({ runId, resourceId, threadId }, signalInput),
          }),
      subscribePendingSignals: (listener: PendingSignalListener) =>
        wrapped.__getSubscribePendingSignals()(runId, listener),
      cleanup: () => {},
    };
    this.#durableRuntime.installAbortWithTotalTimeout(
      registryEntry as unknown as RunRegistryEntry,
      abortController,
      executionFence,
      onTerminalDeadline,
    );
    // The recovered run's deadline saves the turn as of the crash, until its first step snapshots it.
    this.#durableRuntime.trackRunInput(executionFence, {
      ...workflowInput,
      state: { ...workflowInput.state, scopeGrant: checkpointScopeGrant },
      messageListState:
        (latestMessageListState as DurableAgenticWorkflowInput['messageListState'] | undefined) ??
        workflowInput.messageListState,
    });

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

  /**
   * Emit an error event on the run's stream. For a produced thread stream, `thread: 'end'` also writes the error part
   * and the stream's failed end, for a failure nothing else will report to followers: a dispatch, recovery or deadline
   * failure this process settles. With `'none'` the thread gets nothing, because the workflow ran and the worker that
   * handled its end (settle, or the processor on a store without run fencing) writes the error part and the end.
   *
   * @param runId - The run ID
   * @param error - The error to emit
   * @param generation - Claim generation of the execution reporting the error
   * @param thread - Whether this error ends a produced thread stream; ending it twice would put the end before the
   *   worker's last parts or give followers two error parts
   * @internal
   */
  protected async emitError(
    runId: string,
    error: Error,
    generation?: number,
    thread: 'end' | 'none' = 'end',
  ): Promise<void> {
    return this.#durableRuntime.publishError(
      runId,
      error,
      generation,
      thread === 'none'
        ? undefined
        : (publish, event) => this.#publishTerminal(runId, event, publish, { status: 'failed' }),
    );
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
    pubsub: PubSub = this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub,
  ): PubSub {
    return this.executionEngine.fenceRunPubSub(executionFence, abortController, pubsub, this.logger);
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
   * A total deadline also closes the stored signals of a run that keeps them in
   * storage, with the signals of the transcript it saves. When the run's steps
   * execute in another process, this process holds no transcript of them and
   * saves only the turn's input, so the signals those steps took and memory
   * did not save yet are pending again for the thread's next run.
   *
   * Never rejects: a pubsub that is already closing (for example during
   * shutdown) must not turn a run's own failure into an unhandledRejection.
   *
   * @internal
   */
  protected async settleExecution(
    runId: string,
    fence: ExecutionFence | undefined,
    outcome: { status?: string; error?: Error; state?: unknown; ran?: boolean },
  ): Promise<void> {
    return this.#durableRuntime.settle(runId, fence, outcome);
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
    try {
      await this.executionEngine.deleteRunSnapshots(runId, this.getWorkflow());
    } catch (error) {
      this.#mastra
        ?.getLogger?.()
        ?.warn?.(`[DurableAgent] Failed to delete workflow snapshot rows after terminal state`, { runId, error });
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
    this.#requireDurableEngine('recover');
    const workflowsStore = await this.executionEngine.recoveryStore(runId, this.name, this.guardrailLogger);

    // 1. Validate the persisted durable-agent input before claiming ownership
    //    so obvious caller errors fail fast.
    let { workflowInput } = await this.executionEngine.loadRecoverableSnapshot(workflowsStore, runId, this);
    this.executionEngine.assertRecoveryActive();

    // A crashed run that was executing a stored version must recover on
    // *that* version. Resolution happens BEFORE lease acquisition so we never
    // delegate to a fork while holding the lease; reading the pin from the
    // pre-claim snapshot is safe because `agentVersionId` is stamped once at
    // preparation and never mutated. Unlike resume(), recover options carry
    // no call-site version selector, so the pin always wins here — recovery
    // is unattended and has no operator escape hatch.
    const pinnedAgent = await this.#resolvePinnedVersion(workflowInput.agentVersionId, runId, 'recovery');
    if (pinnedAgent) {
      return (pinnedAgent as unknown as Agent<TAgentId, TTools, TOutput>).recover(runId, options);
    }

    // 2. Claim the run before resolving any live dependencies so a concurrent
    //    caller cannot finish first and leave this attempt using a stale
    //    snapshot.
    this.executionEngine.assertRecoveryActive();
    const releaseLocalRecovery = this.executionEngine.claimLocalRecovery(this.id, this.name, runId);
    const { controller: abortController, detach: detachExternalAbort } = createRunAbortController(options?.abortSignal);
    // Every exit from a recovery attempt releases the local claim and the
    // forwarding listener installed on the caller's signal, on success and on
    // setup errors alike, so the caller's composite signal does not accumulate
    // listeners. Idempotent: the ownership guard below and the recovered
    // workflow promise can both reach it.
    let recoveryReleased = false;
    const releaseRecovery = () => {
      if (recoveryReleased) return;
      recoveryReleased = true;
      detachExternalAbort();
      releaseLocalRecovery();
    };

    let executionFence: ExecutionFence | undefined;
    let recoveryState: RehydratedRecoveryState;
    let finishPublishedBeforeCrash: boolean;
    let claimedSnapshot: WorkflowRunState;
    // Until the recovered workflow promise owns the release, every error on the
    // path to it must still free the caller's listener and the local claim.
    let recoveryHandedOff = false;
    try {
      // Claim the run only while no execution is live, or take it over from
      // the live one under `force`, before reading its state: from here on any
      // other execution can no longer write (#23734).
      executionFence = await this.executionEngine.claimExecution(
        runId,
        options?.force ? 'takeover' : 'recover',
        this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub,
        this.logger,
        this.#durableRuntime.untrackedRunLiveness(runId, workflowInput),
      );
      this.executionEngine.assertRecoveryActive();
      // An earlier owner may have completed while this one claimed. Re-read
      // after the claim and recover from that authoritative snapshot, never
      // from the pre-claim copy.
      const loaded = await this.executionEngine.loadRecoverableSnapshot(workflowsStore, runId, this);
      workflowInput = loaded.workflowInput;
      claimedSnapshot = loaded.snapshot;
      // map-final-output publishes FINISH before saving its result. Restart skips
      // that saved success, so recovery must publish FINISH for the new subscriber.
      finishPublishedBeforeCrash = loaded.finishPublishedBeforeCrash;
      // Before anything is registered, so a failed load leaves only the claim to release.
      await this.#durableRuntime.loadRecalledMessages(runId, loaded.snapshot);
      executionFence.throwIfLost();
      recoveryState = await this.#rehydrateRecoveryState({
        runId,
        workflowInput,
        abortController,
        onTerminalDeadline: detachExternalAbort,
        executionFence,
        originalSpansEnded: loaded.originalSpansEnded,
        openStepsOf: loaded.openStepsOf,
        latestMessageListState: await this.#durableRuntime.loadLatestMessageListState(
          workflowsStore,
          runId,
          loaded.snapshot,
        ),
        checkpointScopeGrant: await this.executionEngine.loadCheckpointScopeGrant(workflowsStore, loaded.snapshot),
      });
      // Memory is resolved from the rehydrated context; rehydration does not write to it.
      await this.#durableRuntime.coverMemory(executionFence, recoveryState.requestContext, true);
      this.#durableRuntime.trackRecoveredEntry(
        executionFence,
        recoveryState.registryEntry as unknown as RunRegistryEntry,
      );
      this.executionEngine.assertRecoveryActive();
    } catch (error) {
      try {
        const settlement = await executionFence?.settle(async () => {});
        if (executionFence && settlement !== 'superseded' && this.executionEngine.shouldReportRecoveryFailure(error)) {
          await this.#reportRecoveryFailure(runId, error, executionFence.generation);
        }
      } finally {
        // The report itself can throw — a logger that fails must not skip the
        // release of the caller's listener and the local claim.
        releaseRecovery();
      }
      throw error;
    }

    try {
      const { requestContext, threadId, resourceId, messageList, recoverAgentSpan, recoverModelSpan, registryEntry } =
        recoveryState;
      if (executionFence.generation !== undefined) {
        // Record the earliest event from the step the persisted snapshot will re-execute.
        // A replay can then omit the abandoned tail without losing completed iterations.
        const supersededFrom = await this.executionEngine.recoverySupersededFrom(
          workflowsStore,
          runId,
          claimedSnapshot,
          () => this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub,
          () => this.logger,
        );
        await emitOwnershipClaimedEvent(
          this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub,
          runId,
          executionFence.generation,
          supersededFrom,
        ).catch(error => {
          this.logger.warn(`[DurableAgent] recover(${runId}) failed to announce its claim on the run stream`, {
            runId,
            error,
          });
        });
      }
      setExecutionClaim(requestContext, runId, executionFence.claim);
      registryEntry.executionFence = executionFence;

      // 3. Cleanup plumbing (mirrors stream()/resume()).
      // Assigned once the recovered stream is created below so the shared
      // performCleanup() closure can unsubscribe the pubsub reader (via
      // streamCleanup) from both the auto-cleanup timer and the explicit
      // cleanup() path — mirroring observe().
      let streamCleanup: (() => void) | undefined;
      const cleanupOwnedRegistryState = () => {
        // A warm resume reuses the registry entry but replaces its execution fence.
        if (registryEntry.executionFence !== executionFence) return;
        if (this.#durableRuntime.registry.get(runId) === registryEntry) {
          this.#durableRuntime.registry.cleanup(runId);
        }
        if (getRunRegistryEntry(runId, this.#mastra) === registryEntry) {
          deleteRunRegistryEntry(runId, this.#mastra);
          // The topic stays when the run's latest execution here (this one or a
          // later resume()) lost the run: whoever took it over writes to it.
          if (
            !this.#durableRuntime.isReaderUnverified(executionFence) &&
            (registryEntry.executionFence?.ownsRunTopics() ?? true)
          )
            this.#durableRuntime.clearPubsubTopic(runId, registryEntry);
        }
      };
      // A recovered stream whose *setup* fails (e.g. its pubsub subscription
      // rejects) never reaches the destructure below, but onError still arms the
      // auto-cleanup timer from inside that failure. Track the recovered output
      // separately so the release closure can skip revoking a continuation that
      // was never created — same guard #setupRecoveredStream uses for the
      // partially-built stream it discards.
      let cleanupOutput: MastraModelOutput<TOutput> | undefined;
      // Single cleanup path for the auto-cleanup timer, the explicit cleanup(),
      // and the recovery error paths. Revokes continuation before unsubscribing
      // the pubsub reader, then tears down the owned registry entries. Runs at
      // most once.
      const runCleanup = createRunCleanup({
        scheduleTimer: cleanup => this.#durableRuntime.scheduleReaderCleanup(executionFence, cleanup),
        release: () => {
          if (cleanupOutput) {
            agentThreadStreamRuntime.closeRunContinuation(cleanupOutput, this.getPubSub());
          }
          streamCleanup?.();
          cleanupOwnedRegistryState();
        },
      });
      const performCleanup = runCleanup.run;
      const scheduleAutoCleanup = runCleanup.schedule;

      let workflow: ReturnType<DefaultAgentExecutionEngine['getWorkflow']>;
      try {
        this.executionEngine.assertRecoveryActive();
        workflow = this.getWorkflow();
      } catch (error) {
        const settlement = await executionFence.settle(async () => {});
        if (settlement !== 'superseded' && this.executionEngine.shouldReportRecoveryFailure(error)) {
          await this.#reportRecoveryFailure(runId, error, executionFence.generation);
        }
        releaseRecovery();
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
      streamCleanup = createdStreamCleanup;
      // Now that the recovered output exists, let the cleanup closure above
      // revoke its continuation.
      cleanupOutput = output;
      // The recovery's strict registration has resolved, so the claim can name its stream before restartRun
      // dispatches the workflow.
      // The same decision #setupRecoveredStream registered the stream with: the run's own marker alone.
      const producedRecovery =
        threadRegistration !== undefined &&
        this.#producesThreadStream(workflowInput.options?.callOutputProcessors === true);
      this.#setClaimThreadStream(requestContext, runId, executionFence, threadRegistration, producedRecovery);
      if (producedRecovery) this.#detachProducedRunOnShutdown(registryEntry, executionFence);
      if (producedRecovery) {
        // A recovered stream is new to followers and has no `start` of its own; the relay used to open a resumed
        // stream with a synthetic one, and a produced one gets it from here, before any worker writes to it.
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
        this.executionEngine
          .raceFenceLoss(ready, executionFence)
          .then(async () => {
            const result = await this.executionEngine.restartRun(
              workflow,
              executionFence,
              recoveryPubsub,
              this.logger,
              resourceId,
              requestContext,
              createObservabilityContext({ currentSpan: recoverAgentSpan }),
            );
            if (finishPublishedBeforeCrash && result?.status === 'success') {
              // The run's result is map-final-output's saved output, passed through
              // execute-scorers unchanged: the same payload the lost FINISH carried.
              const { output: finalOutput, stepResult, tracingTermination, stopCause } = result.result;
              // map-final-output, which ends the recovered spans, did not re-run. It saved the outcome
              // it ended the run's spans with, so the recovered pair ends the same way.
              recoverModelSpan?.end({ ...tracingTermination });
              recoverAgentSpan?.end({ ...tracingTermination, output: { text: finalOutput?.text } });
              const finishData = { output: finalOutput, stepResult, ...(stopCause && { stopCause }) };
              // The run ended before the crash and nothing settles it again, so a produced stream ends here.
              await this.#publishTerminal(
                runId,
                { type: AgentStreamEventTypes.FINISH, runId, data: finishData },
                () => emitFinishEvent(recoveryPubsub, runId, finishData),
                { status: 'success' },
              );
            }
            if (result?.status === 'suspended' && options?.closeOnSuspend) {
              // Same contract as resume(): close on the persisted suspension,
              // after flushing and delivering already-published events.
              await this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub.flush();
              await stream.waitForEventDelivery();
              executionFence.throwIfLost();
              stream.detach();
            }
            // Snapshot cleanup runs for every non-suspended terminal (success or
            // failed) so storage stays bounded — mirrors the start()/resume()
            // contract — but only while this recovery still owns the run.
            const finished = !!result?.status && result.status !== 'suspended';
            await executionFence.settle(async () => {
              if (finished) await this.deleteRunSnapshots(runId);
              if (finished) await releaseRemoteAbortListener(runId, this.#mastra);
            });
            if (result?.status === 'failed') {
              throw this.executionEngine.workflowFailureError((result as any).error, 'Workflow recover failed');
            }
          })
          .catch(async error => {
            if (error?.id === RECOVER_SHUTDOWN_ERROR_ID) {
              await executionFence.abandon();
            }
            const executionError = this.executionEngine.workflowExecutionError(error, 'Workflow recover failed');
            // Settles a recovery that failed before the run finished; otherwise
            // returns the settlement reached above.
            const settlement = await executionFence.settle(async () => {});
            if (settlement === 'superseded') {
              // Nothing is reported for a superseded recovery, so nothing else
              // ends the recovered spans; stores only persist span ends.
              const output = { status: 'interrupted' as const, reason: 'recovery superseded' };
              recoverModelSpan?.end({ output, outcome: 'interrupted', stopReason: null, stopReasonContext: null });
              recoverAgentSpan?.end({ output, outcome: 'interrupted', stopReason: null, stopReasonContext: null });
              // The execution that took the run over holds the thread lease under
              // the same runId and owns the run's topic: leave both to it.
              await threadRegistration?.rollback({ releaseLease: false });
              performCleanup();
            } else if (
              !this.#durableRuntime.isTimedOut(executionFence) &&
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
      const trackedRecoverEntry = getRunRegistryEntry(runId, this.#mastra);
      if (trackedRecoverEntry) {
        trackedRecoverEntry.workflowExecution = workflowExecution;
      }
      // Guard against unhandled rejection warnings for callers who don't await
      // `workflowExecution` (single-run `recover()` returns a stream, not the
      // workflow promise). Errors are already surfaced through `emitError` /
      // the stream's `onError` callback.
      workflowExecution.catch(() => {});

      // Route the explicit cleanup through the shared performCleanup() so it, the
      // auto-cleanup timer, and the recovery error paths release the same resources.
      const cleanup = performCleanup;

      const capturedBindingId = registryEntry.runtimeBindingId;
      const abort = async (reason?: unknown) => {
        if (!abortController.signal.aborted) {
          abortController.abort(reason);
        }
        // Also stop the exact recovered execution captured by this handle so a
        // stale handle cannot target a later run that reused runId (PF-5928).
        await this.abortExecution(runId, capturedBindingId);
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
      if (!recoveryHandedOff) releaseRecovery();
    }
  }

  // ---------------------------------------------------------------------------
  // Durable invocation and resume orchestration
  //
  // Plain agents only publish streams; execution requires an engine.

  async #resolveDurableRunOptions(
    options?: DurableAgentStreamOptions<TOutput>,
    snapshot?: AgentScopesSnapshot,
  ): Promise<DurableAgentStreamOptions<TOutput>> {
    if ((options as any)?.[RESOLVED_EXECUTION_OPTIONS]) {
      return options!;
    }

    const defaultOptions = await this.getDefaultOptions({ requestContext: options?.requestContext });
    const resolvedOptions = deepMerge(
      withDefaultToolCallConcurrencyLimit(defaultOptions ?? {}, options) as Record<string, unknown>,
      (options ?? {}) as Record<string, unknown>,
    ) as DurableAgentStreamOptions<TOutput>;
    this.#warnInheritedExecutionOptions(resolvedOptions);
    // Actor is a per-call trust signal, so an explicit value replaces the
    // default actor as a whole rather than inheriting any of its fields.
    if (options?.actor !== undefined) {
      resolvedOptions.actor = options.actor;
    }
    const scopedOptions = await this.#applyScopes(resolvedOptions, {
      callScopes: options?.scopes,
      defaultScopes: defaultOptions?.scopes,
      snapshot,
    });
    // Preserve the marker when the until-idle wrapper spreads these options.
    Object.defineProperty(scopedOptions, RESOLVED_EXECUTION_OPTIONS, { value: true, enumerable: true });
    Object.defineProperty(scopedOptions, RESOLVED_DEFAULT_OPTIONS, { value: defaultOptions, enumerable: true });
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
    const incomingScopes = snapshot?.scopes
      ? undefined
      : incomingAgentScopes({ requestContext, callScopes, defaultScopes, mastra: this.#mastra });
    const agentScopes = incomingScopes ? await this.getScopes({ requestContext, scopes: incomingScopes }) : undefined;
    if (!agentScopes?.length && !callScopes?.length && !requestContext.has(MASTRA_SCOPES_KEY) && !snapshot?.scopes) {
      return options;
    }
    const resolved = resolveAgentScopes({
      requestContext,
      agentScopes,
      incomingScopes,
      callScopes,
      memory: options.memory,
      snapshot,
      mastra: this.#mastra,
    });
    return applyResolvedAgentScopes(options, resolved, requestContext);
  }

  /**
   * Execute the durable workflow on the agent's execution engine, then settle
   * the run unless the engine hands settlement to its workers.
   *
   * @param runId - The unique run ID
   * @param workflowInput - The serialized workflow input
   * @returns The workflow result
   * @internal
   */
  protected async executeWorkflow(
    runId: string,
    workflowInput: DurableAgenticWorkflowInput,
  ): Promise<{ status?: string } | void> {
    // Captured now: a later resume() replaces the registry's fence before this
    // segment settles.
    const entry = getRunRegistryEntry(runId, this.#mastra);
    const executionFence = entry?.executionFence;
    const pubsub = this.#mastra?.pubsub ?? this.getPubSub();
    const { sharedExecution, usesRunPubSub } = this.executionEngine.prepareExecution(
      pubsub,
      executionFence,
      this.logger,
      this.guardrailLogger,
    );
    if (entry) entry.eventedExecution = sharedExecution;

    // Populate the run row's resourceId column so storage-level resource
    // filters (listSuspendedRuns / listActiveRuns) can narrow the query,
    // mirroring the non-durable agentic loop (loop/workflows/stream.ts).
    const { threadId, resourceId } = readRunThread(workflowInput);

    const workflow = this.getWorkflow();
    await this.executionEngine.beforeStart(
      { runId, pubsub, executionFence, requestContext: entry?.requestContext, threadId, resourceId, sharedExecution },
      this.logger,
    );
    // Evented workers publish on the host bus. A default-engine fallback must
    // instead publish on this run's transport or the caller's stream hangs.
    const run = await this.executionEngine.createRun(workflow, {
      runId,
      resourceId,
      ...(usesRunPubSub ? { pubsub: this.fenceRunPubSub(executionFence, entry?.abortController) } : {}),
    });
    let result;
    try {
      let completion: ExecutionCompletion;
      // A start that failed before its dispatch reached no worker, so none will end a produced thread stream.
      let ran = true;
      try {
        // Parent the workflow run under the AGENT_RUN span so the trace exports under it.
        result = await this.#durableRuntime.withSuspensionAfterPersist(runId, () =>
          this.executionEngine.startRun(
            run,
            workflowInput,
            entry?.requestContext,
            createObservabilityContext({ currentSpan: entry?.agentSpan }),
          ),
        );
        completion = { result };
      } catch (error) {
        ran = !isUndispatched(error);
        await this.#durableRuntime.discardRestartableStart(runId, workflowInput.agentId);
        completion = { error };
      }
      const outcome = this.executionEngine.finishExecution(runId, executionFence, sharedExecution, completion);
      if (outcome.owner === 'agent') {
        await this.settleExecution(runId, executionFence, { ...outcome, ran });
      } else if (outcome.error) {
        await this.emitError(runId, outcome.error, executionFence?.generation).catch(publishError =>
          this.logger.warn(`Failed to publish error event for run ${runId}`, { runId, error: publishError }),
        );
      }
    } finally {
      this.executionEngine.releaseRun(workflow, runId, run, result?.status);
    }
    return result;
  }

  /**
   * Mark a resumed or recovered produced run as one whose execution other processes may hold, as a first start marks
   * a shared execution. Shutdown then detaches from the run instead of abandoning its claim: the workers keep running
   * it and write its output to the thread, as for a run this process started.
   * @param entry - The registry entry of the resume or recovery driving the run here. A resume keeps its own entry
   *   next to the global one shutdown reads, so both are marked.
   */
  #detachProducedRunOnShutdown(entry: RunRegistryEntry | undefined, executionFence: ExecutionFence): void {
    const { sharedExecution } = this.executionEngine.prepareExecution(
      this.#mastra?.pubsub ?? this.getPubSub(),
      executionFence,
      this.logger,
      this.guardrailLogger,
    );
    if (!sharedExecution) return;
    for (const registered of new Set([entry, getRunRegistryEntry(executionFence.runId, this.#mastra)])) {
      if (registered) registered.eventedExecution = true;
    }
  }

  /**
   * Record on this execution's claim the thread stream its process registered. Call it before the workflow is
   * dispatched: the claim travels on every workflow event of the run, so a process that never saw the registration
   * learns the stream from it. A claim another execution of the run put on the context is left alone.
   *
   * A produced stream also names its thread and mode on the claim, so workers write it and the end helpers find it;
   * a fenced one names its thread on the claim itself as well, so workers renew the thread lease under the claim.
   * @param stream - The stream the registration (or the continued record) names, with the thread it resolved
   * @param produced - The stream's producers write it to the thread
   */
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
    // From the registration itself: a lookup by run id could find a record a later registration put there.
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
      // A fenced produced run is renewed by its workers under the claim, also after a resume or recovery whose
      // starting process may be gone, and settle releases the thread lease for it. A first start gets the same
      // fields in EventedAgentExecutionEngine.beforeStart.
      ...(thread && claim.generation !== undefined
        ? { threadId: thread.threadId, ...(thread.resourceId ? { resourceId: thread.resourceId } : {}) }
        : {}),
    });
  }

  /**
   * Write the `start` part of a produced stream from the process that registered it, after its `run-registered`.
   * The registering process publishes `start` outside the execution's producer queue, so it writes the thread part
   * itself, first, as the queue does for every other part. A lost claim writes nothing, as `fencePubSub` publishes
   * nothing for it. Does nothing for a relayed stream, whose relay writes `start` from the run stream.
   *
   * The write is bounded and best-effort, like a terminal's: it runs before the dispatch, and a refused or stalled
   * write must not keep the run from starting, resuming or recovering, which would leave the stream it just
   * registered without an end. Followers that miss the part open the stream from its next one.
   */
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

  /**
   * Where this process writes a produced run's thread stream when it publishes one of the run's terminal events itself,
   * or `undefined` when the run's current stream is relayed or unknown here. The candidates are the claim the run's
   * entry here carries, this process's record of the stream, and the claim saved with the run's workflow snapshot.
   *
   * A process reporting an error of an execution it just dispatched or recovered knows the run's stream: the first
   * candidate it has wins. A cancel can land on a process whose entry and record describe an earlier segment, after
   * another process resumed the run into a newer stream, so `latest` reads the snapshot too and takes the claim with
   * the highest generation: ending the older stream would leave the current one open.
   * @param options.snapshot - The run's snapshot when the caller already read it
   */
  async #producedRunWrite(
    runId: string,
    options: {
      latest?: boolean;
      snapshot?: WorkflowRunState | null;
      runtimeBindingId?: string;
      strictIdentity?: StrictCancelIdentity;
    } = {},
  ): Promise<ProducedThreadWrite | undefined> {
    // An agent whose runs can never be produced reads nothing, storage included.
    if (!this.#producesThreadStream(false)) return undefined;
    const { runtimeBindingId, strictIdentity } = options;
    const candidates: DurableExecutionClaim[] = [];
    const entry = getRunRegistryEntry(runId, this.#mastra);
    const entryMatches =
      entry !== undefined &&
      (runtimeBindingId === undefined || entry.runtimeBindingId === runtimeBindingId) &&
      (strictIdentity === undefined ||
        ((!strictIdentity.requireUnbound || entry.runtimeBindingId === undefined) &&
          (entry.agentId === undefined ||
            strictIdentity.expectedAgentId === undefined ||
            entry.agentId === strictIdentity.expectedAgentId)));
    const entryClaim = entryMatches ? getExecutionClaim(entry?.requestContext, runId) : undefined;
    if (entryClaim?.threadStream) candidates.push(entryClaim);
    const pubsub = this.getPubSub();
    const threadBindingId = agentThreadStreamRuntime.getThreadRunBindingId(runId, pubsub);
    const hasForeignThreadOwner =
      strictIdentity?.expectedAgentId !== undefined &&
      agentThreadStreamRuntime.hasForeignLocalRunOwner(runId, strictIdentity.expectedAgentId, pubsub);
    const threadMatches =
      (runtimeBindingId === undefined || threadBindingId === runtimeBindingId) &&
      (strictIdentity === undefined ||
        ((!strictIdentity.requireUnbound || threadBindingId === undefined) && !hasForeignThreadOwner));
    const streamId = threadMatches ? agentThreadStreamRuntime.getThreadRunStreamId(runId, pubsub) : undefined;
    const thread = threadMatches ? agentThreadStreamRuntime.getThreadRunTarget(runId, pubsub) : undefined;
    if (streamId !== undefined && thread && streamId !== entryClaim?.threadStream?.streamId) {
      const generation = agentThreadStreamRuntime.getThreadRunGeneration(runId, pubsub);
      candidates.push({
        executionId: entry?.executionFence?.executionId ?? runId,
        ...(generation === undefined ? {} : { generation }),
        threadStream: {
          streamId,
          ...(agentThreadStreamRuntime.isThreadRunProduced(runId, pubsub) ? { mode: 'produced' as const } : {}),
          ...thread,
        },
      });
    }
    if (options.latest || candidates.length === 0) {
      const snapshot =
        options.snapshot !== undefined
          ? options.snapshot
          : await this.executionEngine.loadRunSnapshot(runId).catch(() => undefined);
      const snapshotInput = snapshot ? getDurableWorkflowInput(snapshot) : undefined;
      const snapshotMatches =
        snapshot !== undefined &&
        snapshot !== null &&
        (runtimeBindingId === undefined || snapshotInput?.runtimeBindingId === runtimeBindingId) &&
        (strictIdentity === undefined ||
          (snapshotInput?.runId === runId &&
            (strictIdentity.expectedAgentId === undefined ||
              snapshotInput.agentId === strictIdentity.expectedAgentId) &&
            (!strictIdentity.requireUnbound || snapshotInput.runtimeBindingId === undefined) &&
            (strictIdentity.expectedExecutionGeneration === undefined ||
              snapshot.executionGeneration === strictIdentity.expectedExecutionGeneration)));
      const saved =
        snapshotMatches && snapshot.requestContext
          ? getExecutionClaim(new RequestContext<unknown>(Object.entries(snapshot.requestContext)), runId)
          : undefined;
      if (saved?.threadStream) candidates.push(saved);
    }
    // The newest execution's stream is the one followers read; an equal or unknown generation keeps the first found.
    const current = candidates.reduce<DurableExecutionClaim | undefined>(
      (best, claim) => (best === undefined || (claim.generation ?? -1) > (best.generation ?? -1) ? claim : best),
      undefined,
    );
    return producedThreadWrite({
      runId,
      agentId: this.id,
      mastra: this.#mastra,
      agent: this as unknown as Parameters<typeof producedThreadWrite>[0]['agent'],
      claim: current,
    });
  }

  /**
   * Publish a terminal run-stream event that this process sends outside the run's steps and outside settle, where
   * nothing else will end the run's stream (a failure before or instead of a dispatch, a recovered finish, the abort
   * of a canceled parked run). For a produced stream the event's thread parts go first, as the producer queue writes
   * them, and the stream's end follows. Both thread writes are bounded and only log on failure: the run-stream event
   * is this process's own caller's terminal, which it waits for whatever the thread bus does.
   * @param resolved - The thread to write to, when the caller looked it up already
   */
  async #publishTerminal(
    runId: string,
    event: { type: string; runId: string; data: unknown },
    publish: () => Promise<void>,
    end: { status: 'success' | 'failed' | 'canceled' },
    resolved?: ProducedThreadWrite,
  ): Promise<void> {
    const write = resolved ?? (await this.#producedRunWrite(runId));
    const stream = producedThreadStream(write?.claim);
    if (!write || !stream) return publish();
    const logFailure = (error: unknown) =>
      this.logger.warn('Failed to write the end of a durable run to its thread', { runId, error });
    await boundedThreadWrite(() => writeProducedThreadParts(write, event), logFailure);
    // The run topic and the thread can be on different buses: followers still get the end when the run-stream event
    // is refused, and the refusal still reaches the caller, whose retry publishes it again.
    let publishFailure: { error: unknown } | undefined;
    try {
      await publish();
    } catch (error) {
      publishFailure = { error };
    }
    const failure =
      end.status === 'failed' && event.type === AgentStreamEventTypes.ERROR ? threadPartsOfEvent(event)[0] : undefined;
    await boundedThreadWrite(
      () =>
        agentThreadStreamRuntime.publishProducedEnd(write.bus, stream, {
          runId,
          streamId: stream.streamId,
          generation: write.claim.generation,
          status: end.status,
          ...(failure ? { failure } : {}),
          agent: this as unknown as Agent<any, any, any, any>,
          requestContext: getRunRegistryEntry(runId, this.#mastra)?.requestContext,
        }),
      logFailure,
    );
    if (publishFailure) throw publishFailure.error;
  }

  /**
   * Publishes the abort of a parked run this process canceled, ending a produced stream as canceled: nothing settles a
   * parked run once storage canceled it. The stream is the newest one the run's claims name (see
   * {@link #producedRunWrite}), since another process may have resumed the run into a newer stream.
   * @param write - The thread to write to when the caller read it before deleting the run's snapshot
   */
  #canceledRunTerminal(runId: string, write?: ProducedThreadWrite | null): TerminalPublishWrapper {
    return async (publish, event) => {
      const target = write === undefined ? await this.#producedRunWrite(runId, { latest: true }) : write;
      if (!target) return publish();
      return this.#publishTerminal(runId, event, publish, { status: 'canceled' }, target);
    };
  }

  /**
   * Whether a thread stream this agent registers is written by the run's producers rather than relayed by this
   * process. Producers write their output to the thread themselves only when the run executes on the evented engine
   * and the thread is on Mastra's own pubsub, which reaches other processes: then followers keep receiving the run
   * after the process that started it is gone. A run whose call or resume replaced the output processors stays relayed, because
   * only this process holds those processors and its reader applies them to every chunk.
   * @param callOutputProcessors - The run's call, or the resume registering the stream, passed its own `outputProcessors`
   */
  #producesThreadStream(callOutputProcessors: boolean): boolean {
    if (callOutputProcessors) return false;
    // A plain agent's stop and abort paths ask too; it has no durable engine and its runs are always relayed.
    const engine = this.#resolveExecutionEngine();
    if (!engine || engine.resolveWorkflowEngine(this.logger) !== 'evented') return false;
    const runBus = this.#mastra?.pubsub;
    const threadBus = this.getPubSub();
    // Workers renew and release the thread lease on Mastra's pubsub, so the thread must be registered on that same
    // bus: an agent with a pubsub of its own may lease on another backend, and stays relayed. Compared unwrapped, as
    // Mastra wraps the bus it is given, which an agent may also be given.
    return !!runBus && !!threadBus && threadBus.__rawBus() === runBus.__rawBus() && reachesOtherProcesses(runBus);
  }

  protected async isRunCanceledInStorage(runId: string): Promise<boolean> {
    try {
      return await this.executionEngine.isRunCanceledInStorage(runId);
    } catch (error) {
      // Not a canceled run: the resume's own validation reports a malformed snapshot.
      if (error instanceof SyntaxError) return false;
      throw error;
    }
  }

  protected abortedRunError(runId: string): MastraError {
    return new MastraError({
      id: 'AGENT_RESUME_ABORTED_RUN',
      domain: ErrorDomain.AGENT,
      category: ErrorCategory.USER,
      text: `DurableAgent "${this.name}" cannot resume aborted run "${runId}".`,
      details: { agentName: this.name, runId },
    });
  }

  /**
   * Finish the abort of a run whose resume the abort fence just refused. The run can never continue, so it must drop
   * out of `listSuspendedRuns()` (#27619), and observers still attached to the parked run must see it end. Usually the
   * abort did both already; this repeats whichever part failed or hadn't happened yet. Then the run's rows go, so that
   * its id can be used again. Where the store can't delete them under a guard they stay, canceled.
   *
   * Only for the stored run the fence names: the id may belong to a later run by now, and a read that fails says
   * nothing about it. A failure is logged, since the caller is reporting the refusal.
   */
  protected async cancelFencedSuspendedRun(runId: string): Promise<void> {
    try {
      for (;;) {
        const snapshot = await this.executionEngine.loadRunSnapshot(runId);
        if (!snapshot) return;
        const runtimeBindingId = getDurableWorkflowInput(snapshot)?.runtimeBindingId;
        if (!agentThreadStreamRuntime.isResumeFenced(runId, this.#runPubSub(runId), runtimeBindingId)) return;
        const executionKey = runtimeBindingId ?? runId;

        // Coalesce concurrent fenced refusals for the same execution so they share one
        // cancellation/publication/deletion pass and can never wait on each other's barriers.
        const inFlightFenced = this.#inFlightFencedCancels.get(executionKey);
        if (inFlightFenced) {
          await inFlightFenced;
          return;
        }

        // If a direct abort is already deleting this execution's workflow rows, do NOT start a
        // new terminal publication that could race out after the row is deleted and the run ID is
        // reused. Wait for the in-flight deletion to finish, then re-read storage to verify whether
        // the execution still exists before deciding to publish.
        const activeDeletes = this.#inFlightStoppedDeletes.get(executionKey);
        if (activeDeletes && activeDeletes.size > 0) {
          await Promise.allSettled([...activeDeletes]);
          continue;
        }

        // Claim the single coalesced fenced-cancel operation synchronously (zero await gap after
        // verifying no deletion is active) so concurrent direct aborts wait for our publication
        // before entering `#inFlightStoppedDeletes`.
        const operation = (async () => {
          if (snapshot.status !== 'canceled') {
            await this.cancelParkedExecution(runId, runtimeBindingId);
          }
          // Wait for any concurrent local cancel (signal close + terminal publication) before revalidating storage.
          await this.#waitForParkedCancelBarriers(runId, runtimeBindingId);
          // Revalidate the stored execution inside the coalesced operation before publishing any
          // abort terminal. A delayed initial `loadRunSnapshot` can resolve after direct deletion
          // already finished and another execution reused `runId`; publishing then would emit A's
          // abort onto B's run topic.
          if (runtimeBindingId !== undefined && this.#isRunIdReboundFrom(runId, runtimeBindingId)) {
            return;
          }
          const latest = await this.executionEngine.loadRunSnapshot(runId);
          if (latest?.status !== 'canceled' || getDurableWorkflowInput(latest)?.runtimeBindingId !== runtimeBindingId) {
            return;
          }
          if (runtimeBindingId === undefined && latest.executionGeneration !== undefined) {
            await this.#waitForParkedCancelBarriers(runId, runtimeBindingId, latest.executionGeneration);
          }
          if (runtimeBindingId !== undefined && this.#isRunIdReboundFrom(runId, runtimeBindingId)) {
            return;
          }
          // Always ensure the shared abort terminal has finished publishing before freeing the run ID.
          // This is a fast no-op if the winning cancel already published, joins if still in flight,
          // and throws on publish failure so the canceled row stays for a retry.
          const canceledWrite = await this.#producedRunWrite(runId, {
            latest: true,
            snapshot: latest,
            runtimeBindingId,
          });
          if (runtimeBindingId !== undefined && this.#isRunIdReboundFrom(runId, runtimeBindingId)) {
            return;
          }
          const fencedClaimGen = latest.requestContext
            ? getExecutionClaim(new RequestContext<unknown>(Object.entries(latest.requestContext)), runId)?.generation
            : undefined;
          const fencedAbortGen = canceledWrite?.claim.generation ?? fencedClaimGen;
          await this.#durableRuntime.publishCanceledRunTerminal(
            runId,
            runtimeBindingId,
            this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub,
            canceledWrite ? this.#canceledRunTerminal(runId, canceledWrite) : undefined,
            fencedAbortGen,
            latest.executionGeneration,
          );
          if (runtimeBindingId !== undefined) {
            await this.#deleteStoppedRun(runId, runtimeBindingId, {
              guardedOnly: true,
              fromFencedCancel: true,
            });
          }
        })();
        this.#inFlightFencedCancels.set(executionKey, operation);
        try {
          await operation;
        } finally {
          if (this.#inFlightFencedCancels.get(executionKey) === operation) {
            this.#inFlightFencedCancels.delete(executionKey);
          }
        }
        return;
      }
    } catch (error) {
      this.#mastra?.getLogger?.()?.warn?.(`Failed to cancel aborted suspended run ${runId}`, { runId, error });
    }
  }

  async #streamDurable(
    messages: MessageListInput,
    options?: DurableAgentStreamOptions<TOutput>,
  ): Promise<DurableAgentStreamResult<TOutput>> {
    options = await this.#resolveDurableRunOptions(applyReservedMemoryContextKeys(options));

    // Delegate to the idle-loop wrapper when `untilIdle` is set.
    // Strip `untilIdle` before passing to the wrapper so its internal
    // agent.stream() call doesn't recurse.
    if (options?.untilIdle) {
      const { untilIdle, ...rest } = options;
      const maxIdleMs = typeof untilIdle === 'object' ? untilIdle.maxIdleMs : undefined;
      // The idle helper normally resolves defaults for scope discovery. These
      // options are already resolved, so keep its inner stream on the same values.
      const resolvedOptionsAgent = {
        id: this.id,
        getDefaultOptions: () => ({}),
        getMemory: (args?: any) => this.getMemory(args),
        // Legacy wrappers route continuations through their public stream() so subclass overrides still run.
        stream: this.returnsDurableStreamResult
          ? this.stream.bind(this)
          : (innerMessages: MessageListInput, innerOptions?: DurableAgentStreamOptions<TOutput>) =>
              this.#streamDurable(innerMessages, innerOptions),
      } as unknown as DurableAgent<any, any, TOutput>;
      return runDurableStreamUntilIdle<TOutput>(
        resolvedOptionsAgent,
        messages,
        { ...rest, maxIdleMs },
        {
          activeStreams: this.activeStreamUntilIdle,
          bgManager: this.#mastra?.backgroundTaskManager,
        },
      );
    }

    return this.#startDurableRun(messages, options, 'stream');
  }

  async #startDurableRun(
    messages: MessageListInput,
    options: DurableAgentStreamOptions<TOutput>,
    methodType: 'stream' | 'generate',
  ): Promise<DurableAgentStreamResult<TOutput>> {
    // Enforce agent-level FGA (agents:execute) before durable execution. The
    // base Agent enforces this in its stream()/generate(); durable execution
    // runs a workflow instead and would otherwise skip the gate. This also
    // covers evented subclasses, which inherit stream()/generate().
    await this.requireAgentExecutionFGA({
      requestContext: options?.requestContext,
      memory: options?.memory,
      runId: options?.runId,
      actor: options?.actor,
    });

    validateModelTimeoutSettings(options?.modelSettings?.timeout);

    const runId = resolveRunId(options?.runId);
    // A run started from another run's context reads its own model and pins, not that run's.
    const requestContext = controllerRunRequestContext(options?.requestContext ?? new RequestContext(), runId);
    if (options?.requestContext && requestContext !== options.requestContext) {
      options = { ...options, requestContext: requestContext as typeof options.requestContext };
    }
    return this.#onReservedThread(runId, options, thread =>
      this.#prepareAndStartDurableRun(messages, options, methodType, runId, requestContext, thread),
    );
  }

  /**
   * Takes the run's thread before `start` reads or writes anything, as `Agent.stream()` does, so a
   * second message on a busy thread waits for the run in flight instead of running beside it (#30069).
   * A registered run owns the thread from then on. A run that fails before it registers gives the
   * thread back.
   *
   * `start` learns whether the run holds its thread: it reserved it here, the
   * thread was already held under its run id (a wake, a queued message, a
   * follow-up or a continuation), or it takes the thread over from a parked
   * run of this agent. It also learns whether the reservation is the one made
   * here, which it may give up; a thread held for it belongs to its holder.
   *
   * On a pubsub with leases it first waits for a run of another server that
   * holds the thread, and takes the thread's lease itself.
   */
  async #onReservedThread<T>(
    runId: string,
    options: DurableAgentStreamOptions<TOutput> | undefined,
    start: (thread: DurableThreadStart) => Promise<T>,
  ): Promise<T> {
    const pubsub = this.getPubSub();
    const agent = this as unknown as Agent<any, any, any, any>;
    const startOptions = {
      ...(options ?? {}),
      memory: options?.memory,
      requestContext: options?.requestContext,
      runId,
      abortSignal: options?.abortSignal,
    } as AgentExecutionOptions<TOutput> & {
      runId: string;
      _threadRunReservationOwner?: boolean;
    };
    const { threadId } = this.#getThreadTarget(startOptions);
    if (!threadId || startOptions.memory?.options?.readOnly) {
      agentThreadStreamRuntime.forgetAbortOfOtherExecution(runId, pubsub);
      return await start({
        holdsThread: false,
        isAborted: () => agentThreadStreamRuntime.isRunAborted(runId, pubsub),
      });
    }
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
      // A start names no execution yet, so an abort that stopped an earlier one of this run id isn't its own.
      agentThreadStreamRuntime.forgetAbortOfOtherExecution(runId, pubsub);
      preparationAbort = agentThreadStreamRuntime.trackPreparationAbort(runId, pubsub);
      await agentThreadStreamRuntime.claimThreadLease(agent, startOptions, pubsub);
    } catch (error) {
      preparationAbort?.finish();
      if (!callerHoldsThread) release?.();
      throw error;
    }
    let released = false;
    const releaseReservation = callerHoldsThread
      ? undefined
      : () => {
          if (released) return;
          released = true;
          preparationAbort?.finish();
          release?.();
        };
    const threadStart: DurableThreadStart = {
      holdsThread: true,
      release: releaseReservation,
      isAborted: preparationAbort.isAborted,
      beginWrite: preparationAbort.beginWrite,
      onAbortCleanup: preparationAbort.onAbortCleanup,
      deferAfterPendingWrites: preparationAbort.deferAfterPendingWrites,
      finish: preparationAbort.finish,
    };
    try {
      return await start(threadStart);
    } catch (error) {
      releaseReservation?.();
      preparationAbort.finish();
      throw error;
    }
  }

  /**
   * Close a signal run that never started only while this attempt still holds its thread reservation,
   * so an aborted attempt cannot clear a successor reusing the same public run id.
   */
  async #closeUnstartedSignalRunGuarded(
    signalsStore: ThreadSignalsStore | undefined,
    runId: string,
    thread: DurableThreadStart,
    executionFence?: ExecutionFence,
  ): Promise<void> {
    if (!signalsStore) return;
    if (thread.beginWrite) {
      const finishClose = thread.beginWrite();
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

  async #prepareAndStartDurableRun(
    messages: MessageListInput,
    options: DurableAgentStreamOptions<TOutput>,
    methodType: 'stream' | 'generate',
    runId: string,
    requestContext: RequestContext,
    thread: DurableThreadStart,
  ): Promise<DurableAgentStreamResult<TOutput>> {
    if (options?.runId !== undefined && (await this.executionEngine.isRunIdSpent(runId))) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RUN_ID_CONFLICT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Agent "${this.name}" cannot claim runId "${runId}" because an earlier run ended under it.`,
        details: { agentName: this.name, runId },
      });
    }

    // 1. Claim the run before preparing it, so a run that is already executing
    // fails before any span or memory write is made for this call.
    const executionFence = await this.#durableRuntime.claimExecution(runId, 'acquire', requestContext);

    // 1a. Prepare for durable execution (non-durable phase)
    let preparation: PreparationResult<TOutput>;
    try {
      // With no run stored under the caller's id, what this process still holds is of a run another server stopped.
      if (options?.runId !== undefined && !(await this.executionEngine.loadRunSnapshot(runId))) {
        this.forgetStoppedRun(runId);
      }
      preparation = await prepareForDurableExecution<TOutput>({
        agent: this.agentForExecution as Agent<string, any, TOutput>,
        messages,
        options: options as AgentExecutionOptions<TOutput>,
        runId,
        requestContext,
        optionsAreResolved: true,
        resolvedDefaultOptions: (options as any)?.[RESOLVED_DEFAULT_OPTIONS],
        scopesResolved: true,
        onRequestContextEntryOmitted: this.#executionEnginePolicy.inherited
          ? () =>
              this.#warnExecutionPolicy(
                'requestContextSnapshot',
                'Mastra-inherited durable execution omitted a value from the request context snapshot. Use JSON-safe values that fit in the snapshot if another process needs them.',
              )
          : undefined,
        mastra: this.#mastra,
        methodType,
        durableAgentId: this.id,
        // A run that holds no thread runs beside the thread's run and leaves its signals to it.
        signalsStored: thread.holdsThread && this.__usesSharedRunLog(),
        beginPreparationWrite: thread.beginWrite,
        onPreparationAbortCleanup: thread.onAbortCleanup,
        beforeSetSignalRun: store => this.#durableRuntime.coverMemoryStore(executionFence, store),
        executionFence,
        isAborted: thread.isAborted,
        durableAgentName: this.name,
      });
    } catch (error) {
      // The run never started: drop its owner record rather than leave it behind.
      // If an abort-triggered marker close is still in flight, keep the execution claim
      // held until that close finishes and settle it before releasing the thread reservation.
      const deferred = thread.deferAfterPendingWrites?.(async () => {
        await executionFence.settle(async () => {});
      });
      if (!deferred) {
        await executionFence.settle(async () => {});
      }
      throw error;
    }

    const { messageId, workflowInput, registryEntry, messageList, threadId, resourceId } = preparation;
    // Set after preparation so request-context schema validation never sees it.
    setExecutionClaim(requestContext, runId, executionFence.claim);
    registryEntry.executionFence = executionFence;
    this.#durableRuntime.trackRunInput(executionFence, workflowInput);

    // 1b. Install the abort controller for this run. The controller is owned
    // by this DurableAgent instance; the result's abort() method flips it,
    // and the durable LLM-execution step reads `abortSignal` off the registry
    // to thread it into the model call + abort short-circuits. If the caller
    // also supplied an external signal, forward its abort to the internal
    // controller so either source can cancel the run.
    const { controller: abortController, detach: detachExternalAbort } = createRunAbortController(options?.abortSignal);
    // Until the workflow promise owns the listener, this method's own exit path must detach it.
    let workflowExecutionOwnsDetach = false;
    let streamCleanup: (() => void) | undefined;
    let detachCreatedStream: (() => void) | undefined;
    let releaseStartupState: (() => void) | undefined;
    try {
      if (thread.isAborted()) {
        abortController.abort();
      }
      this.#durableRuntime.installAbortWithTotalTimeout(
        registryEntry,
        abortController,
        executionFence,
        detachExternalAbort,
      );

      // Share the scope before either registry copies the entry.
      const readLocalRequest = createLocalRequestReader(runId, registryEntry, this.#mastra);

      // 2. Register non-serializable state (both local and global registries)
      registryEntry.agentId = this.id;
      this.#durableRuntime.registry.registerWithMessageList(runId, registryEntry, messageList, {
        threadId,
        resourceId,
      });
      const globalRegistryEntry = { ...registryEntry, messageList };
      setRunRegistryEntry(runId, globalRegistryEntry, this.#mastra);
      const segment = methodType === 'stream' ? this.#durableRuntime.beginSegment(runId) : undefined;

      // Stream segments and generate registry entries have distinct release guards.
      // Neither may tear down state registered by a newer execution.
      const releaseRunState = () => {
        if (segment !== undefined) {
          if (!this.#durableRuntime.releaseSegment(runId, segment, registryEntry)) return;
        } else if (this.#durableRuntime.registry.get(runId) === registryEntry) {
          this.#durableRuntime.registry.cleanup(runId);
        }
        if (getRunRegistryEntry(runId, this.#mastra) === globalRegistryEntry) {
          deleteRunRegistryEntry(runId, this.#mastra);
          if (
            !this.#durableRuntime.isReaderUnverified(executionFence) &&
            (globalRegistryEntry.executionFence?.ownsRunTopics() ?? true)
          )
            this.#durableRuntime.clearPubsubTopic(runId, globalRegistryEntry);
        }
      };
      releaseStartupState = releaseRunState;
      await this.clearAbortOfReleasedRun(runId, registryEntry, globalRegistryEntry);
      await this.#durableRuntime.attachStreamPublisher(runId, { threadId, resourceId });

      const runCleanup = createRunCleanup({
        scheduleTimer: cleanup => this.#durableRuntime.scheduleReaderCleanup(executionFence, cleanup),
        release: () => {
          agentThreadStreamRuntime.closeRunContinuation(output, this.getPubSub());
          streamCleanup?.();
          releaseRunState();
        },
        // Generate's timer releases state without disposing its draining reader.
        ...(methodType === 'generate' ? { releaseOnTimer: releaseRunState } : {}),
      });
      const performCleanup = runCleanup.run;
      // Schedule automatic registry cleanup after stream ends
      const scheduleAutoCleanup = runCleanup.schedule;

      // Generate closes at suspension; stream defaults to staying open for a
      // same-reader resume. The same value gates stream's continuation.
      const closeOnSuspend = methodType === 'generate' || (options?.closeOnSuspend ?? false);
      const closeOnPersistedSuspend =
        methodType === 'stream' && closeOnSuspend && this.executionEngine.suspendPersistedOnReturn;

      // 3. Create the durable agent stream (subscribes to pubsub)
      const {
        output,
        cleanup: createdStreamCleanup,
        detach: detachStream,
        waitForEventDelivery,
        ready,
      } = createDurableAgentStream<TOutput>({
        pubsub: this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub,
        runId,
        minGeneration: executionFence.generation,
        onTerminalEvent: this.#durableRuntime.owningReaderTerminal(runId, executionFence),
        readLocalRequest,
        messageId,
        model: {
          modelId: workflowInput.modelConfig.modelId,
          provider: workflowInput.modelConfig.provider,
          version: 'v3',
        },
        threadId,
        resourceId,
        onChunk: options?.onChunk,
        experimentalTransform: options?.experimentalTransform,
        onStepFinish: options?.onStepFinish,
        onFinish: options?.onFinish,
        onStreamFinished: scheduleAutoCleanup,
        onError: async error => {
          await options?.onError?.(error);
          scheduleAutoCleanup();
        },
        onSuspended: options?.onSuspended,
        onAbort: async data => {
          try {
            await (options?.onAbort as ((event: any) => void | Promise<void>) | undefined)?.(data);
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
        ...(methodType === 'stream' ? { hideSignals: options?.hideSignals } : {}),
        structuredOutput: registryEntry.structuredOutput as any,
        outputProcessors: registryEntry.outputProcessors,
        processorStates: registryEntry.processorStates,
        resolveOutputProcessors: this.#createOutputProcessorResolver(runId, registryEntry.runtimeBindingId),
        agent: registryEntry.agent,
        requestContext: registryEntry.requestContext,
        returnScorerData: workflowInput.options.returnScorerData,
        tracingContext: registryEntry.agentSpan ? { currentSpan: registryEntry.agentSpan } : undefined,
        messageList,
        messageListFollowsStream: () => !this.executionEngine.executesStepsLocally,
      });
      // Observe `ready` immediately so a subscription failure while awaiting thread registration
      // never surfaces as an unhandled promise rejection; `workflowExecution` still awaits `ready`.
      void Promise.resolve(ready).catch(() => {});
      streamCleanup = createdStreamCleanup;
      detachCreatedStream = detachStream;

      // A run aborted while it was prepared gives its thread up: it only has its aborted output left to deliver.
      const abortedBeforeStart = thread.isAborted();
      if (abortedBeforeStart) {
        await this.#closeUnstartedSignalRunGuarded(registryEntry.pendingSignalsStore, runId, thread, executionFence);
        thread.release?.();
        thread.finish?.();
      }
      const producedThreadStream =
        !abortedBeforeStart && this.#producesThreadStream(workflowInput.options?.callOutputProcessors === true);
      const threadStreamOptions = {
        ...(options ?? {}),
        runId,
        ...(thread.holdsThread ? { _threadRunReservationOwner: true } : {}),
      } as AgentExecutionOptions<TOutput>;
      // Install thread controls and lease renewal before shared dispatch can hand renewal to a worker.
      const threadRegistration = abortedBeforeStart
        ? undefined
        : agentThreadStreamRuntime.registerRun(
            this as unknown as Agent<any, any, any, any>,
            output,
            threadStreamOptions,
            this.getPubSub(),
            {
              continuation: methodType === 'stream' && !closeOnSuspend ? 'across-suspension' : undefined,
              generation: executionFence.generation,
              // An owned deadline is lost but still owns the run. Only a takeover does not.
              ownershipLost: () => !executionFence.ownsRunTopics(),
              stepOwner: () => getRunRegistryEntry(runId, this.#mastra),
              signalsStore: registryEntry.pendingSignalsStore,
              produced: producedThreadStream,
              refuseWithoutLease: true,
              terminateReader: () => {
                detachStream();
                if (segment !== undefined) {
                  this.#durableRuntime.releaseSegment(runId, segment, registryEntry);
                } else if (this.#durableRuntime.registry.get(runId) === registryEntry) {
                  this.#durableRuntime.registry.cleanup(runId);
                }
                if (getRunRegistryEntry(runId, this.#mastra) === globalRegistryEntry) {
                  deleteRunRegistryEntry(runId, this.#mastra);
                }
              },
            },
          );
      // Await thread registration (including `refuseWithoutLease` checks) before launching
      // `workflowExecution`, so a refused start rolls back cleanly without emitting a
      // run-level ERROR event or leaking registries / signalRunId.
      const registered = await threadRegistration;
      thread.finish?.();

      // Wait for the stream subscription to prevent publishing before it is ready.
      const workflowExecution = executionFence.run(() =>
        Promise.resolve(ready)
          .then(async () => {
            this.#setClaimThreadStream(requestContext, runId, executionFence, registered, producedThreadStream);
            if (await this.#durableRuntime.redeliverDeadlineError(registryEntry, executionFence)) return;
            // Emit 'start' chunk before the workflow begins (matches regular agent's stream.ts).
            // Only initial generate()/stream() emits 'start'; resume() does not.
            const startChunk = {
              type: 'start' as const,
              runId,
              from: ChunkFrom.AGENT,
              payload: { id: workflowInput.agentId, messageId },
            };
            // Published outside the producer queue, so the thread part is written here, first, as the queue would.
            await this.#publishProducedStart(requestContext, runId, executionFence, startChunk);
            await emitChunkEvent(
              fencePubSub(this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub, executionFence),
              runId,
              startChunk,
            );
            if (this.__getGoalConfig()) {
              await beginGoalActivity({
                mastra: this.#mastra,
                agentId: workflowInput.agentId,
                threadId,
                resourceId,
                runId,
                requestContext: getRunRegistryEntry(runId, this.#mastra)?.requestContext,
              });
            }
            let result: { status?: string } | void;
            try {
              // The run's registration moved the signals sent while it was only reserved into its store. Once those
              // inserts committed, the run's first model request claims them.
              const signalsStore = registryEntry.pendingSignalsStore;
              const moved = signalsStore
                ? agentThreadStreamRuntime.storedSignalWritesSettled(signalsStore, this.getPubSub())
                : undefined;
              if (moved) await moved;
              await this.#durableRuntime.persistInitialInput(runId, workflowInput);
              result = await this.executeWorkflow(runId, workflowInput);
            } catch (error) {
              await this.#durableRuntime.discardRestartableStart(runId, workflowInput.agentId);
              throw error;
            } finally {
              // Past this point the workflow owns the row; a later failure must not delete it.
              this.#durableRuntime.releaseRestartableStart(runId);
              await stopGoalActivity({ agentId: workflowInput.agentId, runId });
            }
            if (closeOnPersistedSuspend && result?.status === 'suspended') {
              // The workflow result is the persisted suspension boundary. Deliver
              // buffered events (including onSuspended) before closing the stream.
              await this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub.flush();
              await waitForEventDelivery();
              detachStream();
            }
            if (methodType === 'generate') return result;
          })
          .catch(error =>
            this.settleExecution(runId, executionFence, {
              error: this.executionEngine.workflowExecutionError(error, 'Workflow execution failed'),
            }),
          )
          .finally(detachExternalAbort),
      );
      workflowExecutionOwnsDetach = true;
      const trackedEntry = getRunRegistryEntry(runId, this.#mastra);
      if (trackedEntry) {
        trackedEntry.workflowExecution = workflowExecution;
      }

      // 5. Cleanup function — routes through the shared performCleanup() so the
      // explicit call and the auto-cleanup timer release the same resources.
      // A cleanup() that arrives before the output settles waits for the run's
      // terminal event, including an error event still being published in the
      // background. Tearing down the reader first would drop it, leaving the
      // output unsettled and the thread busy forever (#25974).
      const cleanup = () => {
        if (methodType === 'generate' || runCleanup.done || output.status !== 'running') return performCleanup();
        void Promise.race([workflowExecution, executionFence.whenSettled])
          .then(() => this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub.flush())
          .then(() => waitForEventDelivery())
          .catch(() => {})
          .finally(performCleanup);
      };

      const capturedBindingId = workflowInput.runtimeBindingId ?? registryEntry.runtimeBindingId;
      const abort = async (reason?: unknown) => {
        if (!abortController.signal.aborted) {
          abortController.abort(reason);
        }
        // Also stop the exact execution captured by this handle. Resolving the
        // binding at abort time could target a later execution that reused runId (PF-5928).
        await this.abortExecution(runId, capturedBindingId);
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
      if (!workflowExecutionOwnsDetach) {
        (detachCreatedStream ?? streamCleanup)?.();
        releaseStartupState?.();
        detachExternalAbort();
        await this.#closeUnstartedSignalRunGuarded(registryEntry.pendingSignalsStore, runId, thread, executionFence);
        thread.release?.();
        thread.finish?.();
        // No workflow took ownership of the claim. Release it so the caller can retry the same id.
        await executionFence.settle(async () => {});
      }
    }
  }

  async #generateDurable(
    messages: MessageListInput,
    options?: DurableAgentStreamOptions<TOutput>,
  ): Promise<FullOutput<TOutput>> {
    options = await this.#resolveDurableRunOptions(applyReservedMemoryContextKeys(options));

    const { output, runId, cleanup } = await this.#startDurableRun(messages, options, 'generate');

    let suspended = false;
    try {
      const fullOutput = (await output.getFullOutput()) as FullOutput<TOutput>;
      if (fullOutput.error) throw fullOutput.error;
      suspended = fullOutput.finishReason === 'suspended';
      // On suspend, the SUSPENDED event is emitted from the tool-call step
      // before the workflow engine has persisted the snapshot. Awaiting the
      // workflow execution promise blocks until `run.start()` returns, which
      // happens after the suspend snapshot has been persisted — so a later
      // `resumeGenerate()` can find the snapshot. Subclasses that drive the
      // workflow with a fire-and-forget API (see `EventedAgent`) need their
      // own persistence guarantee here; their `executeWorkflow` promise may
      // resolve before the snapshot lands.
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
  }

  #requireDurableExecution(method: string): never {
    throw new MastraError({
      id: 'AGENT_DURABLE_METHOD_NOT_AVAILABLE',
      domain: ErrorDomain.AGENT,
      category: ErrorCategory.USER,
      text: `Agent.${method}() requires durable execution. Set durable.executionEngine to 'default' or 'evented', or use createDurableAgent({ agent }).`,
      details: { agentId: this.id, method },
    });
  }

  /** Resume a suspended durable run. Requires createDurableAgent() or DurableAgent. */
  /**
   * Resume a suspended workflow execution.
   */
  async resume(
    runId: string,
    resumeData: unknown,
    options?: DurableAgentResumeOptions<TOutput>,
  ): Promise<DurableAgentStreamResult<TOutput>> {
    this.#requireDurableEngine('resume');
    // Reads the fence first, so a resume of a run nobody aborted takes its marker and hold below without an await.
    if (
      agentThreadStreamRuntime.hasResumeFence(runId, this.#runPubSub(runId)) &&
      (await this.isAbortedSuspension(runId))
    ) {
      // The fenced run can never continue, so the rejected caller must not find it in
      // listSuspendedRuns() afterwards (#27619).
      await this.cancelFencedSuspendedRun(runId);
      throw this.abortedRunError(runId);
    }
    // Marked before the first await, so a second resume of the same tool call
    // fails fast even when both start in the same tick (#27365).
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
    const releaseResumeHold = agentThreadStreamRuntime.holdParkedRunForResume(runId, this.#runPubSub(runId));
    try {
      // An abort on another server leaves the run canceled in storage.
      if (await this.isRunCanceledInStorage(runId)) throw this.abortedRunError(runId);
      return await this.#resumeRun(runId, resumeData, options, releaseResumeMarker);
    } catch (error) {
      releaseResumeMarker();
      throw error;
    } finally {
      releaseResumeHold();
    }
  }

  async #assertDurableSnapshotPairConsistent(
    workflowsStore: WorkflowsStorage,
    runId: string,
    outerRun: unknown,
    snapshot: WorkflowRunState,
  ): Promise<void> {
    const ownedNestedRunId = resolveNestedExecutionRunId(runId, snapshot);
    const targetNestedRunId = ownedNestedRunId ?? runId;
    let nestedRun: any;
    try {
      nestedRun = await workflowsStore.getWorkflowRunById({
        workflowName: DurableStepIds.AGENTIC_EXECUTION,
        runId: targetNestedRunId,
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
    let nestedSnapshot = nestedRun?.snapshot;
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
    if (!durableSnapshotPairIsConsistent(runId, outerRun, snapshot, nestedRun, nestedSnapshot)) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_SNAPSHOT_PAIR_CONFLICT',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.SYSTEM,
        text: `DurableAgent "${this.name}" found inconsistent outer and nested snapshots for run "${runId}".`,
        details: { agentName: this.name, runId },
      });
    }
  }

  /**
   * A resume claims the run by marking it `running` (#27619). When the process holding
   * that claim dies, nothing else moves the run on, so the run would stay unresumable.
   * Recover the run once the claim's lease has lapsed: when no running progress was
   * checkpointed (the default snapshot policy) recovery parks it at its suspension
   * again and this resume goes on; otherwise recovery finishes it.
   */
  async #takeOverResumeClaim(runId: string, workflowsStore: WorkflowsStorage) {
    const outcome = (await this.recoverActiveRuns({ runId })).recovered[0];
    if (outcome?.status === 'skipped') {
      throw new MastraError({
        id: 'AGENT_RESUME_ALREADY_CLAIMED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" resume(${runId}) cannot resume the run because another resume of it is still running.`,
        details: { agentName: this.name, runId, reason: outcome.reason ?? '', retryAt: outcome.retryAt ?? '' },
      });
    }
    if (outcome?.status === 'failed' && outcome.error) throw outcome.error;
    const persisted = await this.executionEngine.loadPersistedRunSnapshot(workflowsStore, runId);
    if (!persisted) {
      throw new MastraError({
        id: 'AGENT_RESUME_RUN_FINISHED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${this.name}" resume(${runId}) cannot resume the run because it already finished: recovery completed it after the process running its previous resume stopped.`,
        details: { agentName: this.name, runId },
      });
    }
    return persisted;
  }

  async #resumeRun(
    runId: string,
    resumeData: unknown,
    options: DurableAgentResumeOptions<TOutput> | undefined,
    releaseResumeMarker: () => void,
  ): Promise<DurableAgentStreamResult<TOutput>> {
    let entry = this.#durableRuntime.registry.get(runId);
    // Scopes persisted with a run rebuilt from storage. They are the suspended run's set even when
    // the caller passes its own request context.
    let rehydratedScopes: unknown;
    let coldSnapshot: WorkflowRunState | undefined;
    // The run's latest `autoResumeSuspendedTools`, read back from storage when this process holds no record of it.
    let coldRunAutoResume: boolean | undefined;
    if (!entry) {
      // A persisted durable run can outlive this process (or the registry TTL).
      // Rebuild the non-serializable runtime state before resuming the stored
      // workflow snapshot. Keep warm resumes on the existing path to avoid
      // racing an active registry entry with a second preparation pass.
      const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
      const persisted = workflowsStore
        ? await this.executionEngine.loadPersistedRunSnapshot(workflowsStore, runId)
        : undefined;
      if (!persisted) {
        throw new MastraError({
          id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `No registry entry found for run ${runId}. Cannot resume.`,
          details: { agentName: this.name, runId },
        });
      }

      let outerRecord = persisted.persisted;
      let snapshot = persisted.snapshot;
      const readWorkflowInput = (snapshot: WorkflowRunState, allowRunning = false) => {
        if (snapshot?.status !== 'suspended' && !(allowRunning && snapshot?.status === 'running')) {
          throw new MastraError({
            id: 'AGENT_RESUME_RUN_NOT_SUSPENDED',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.USER,
            text: `DurableAgent "${this.name}" resume(${runId}) cannot resume the run because it is not waiting to be resumed (status: ${snapshot?.status}).`,
            details: { agentName: this.name, runId, status: snapshot?.status },
          });
        }
        return this.executionEngine.readWorkflowInput(snapshot, this, runId, 'resume');
      };
      let workflowInput = readWorkflowInput(snapshot, true);
      if (snapshot?.status === 'suspended' && workflowsStore) {
        await this.#assertDurableSnapshotPairConsistent(workflowsStore, runId, outerRecord, snapshot);
      }

      // A run that suspended while executing a stored version must resume on
      // *that* version: re-resolve to the pinned id and delegate. An explicit
      // exact version at the call site is an operator escape hatch and wins
      // over the pin, and forks already produced by `resolveVersionedAgent`
      // are left alone (they are either this very delegation or an explicit
      // server-side resolution).
      const callSiteSelector = options?.versions?.agents?.[this.id];
      const pinnedAgent =
        callSiteSelector && 'versionId' in callSiteSelector
          ? undefined
          : await this.#resolvePinnedVersion(workflowInput.agentVersionId, runId, 'resume');
      if (pinnedAgent) {
        // Hand the tool-call marker to the pinned agent's resume(), which
        // re-takes it synchronously before its first await.
        releaseResumeMarker();
        return (pinnedAgent as unknown as Agent<TAgentId, TTools, TOutput>).resume(runId, resumeData, options);
      }

      if (snapshot?.status === 'running' && workflowsStore) {
        // Recovery can execute the run. Dynamic defaults still require the rehydrated context below.
        this.agentForExecution.__validateStaticModelTimeoutSettings(options?.modelSettings);
        validateModelTimeoutSettings((options?.modelSettings ?? workflowInput.options?.modelSettings)?.timeout);
        const takenOver = await this.#takeOverResumeClaim(runId, workflowsStore);
        outerRecord = takenOver.persisted;
        snapshot = takenOver.snapshot;
        workflowInput = readWorkflowInput(snapshot);
        await this.#assertDurableSnapshotPairConsistent(workflowsStore, runId, outerRecord, snapshot);
      }
      coldSnapshot = snapshot;

      const { threadId, resourceId } = readRunThread(workflowInput);
      // The starting request's user and token are left out, so they come only from this resume.
      const snapshotRequestContext = workflowInput.requestContextEntries
        ? new RequestContext<unknown>(Object.entries(withoutLiveRequestKeys(workflowInput.requestContextEntries)))
        : undefined;
      const checkpointScopeGrant = await this.executionEngine.loadCheckpointScopeGrant(workflowsStore, snapshot);
      if (snapshotRequestContext) restoreRunAgentScopes(snapshotRequestContext, checkpointScopeGrant);
      rehydratedScopes = readDurableRunScopeGrant(checkpointScopeGrant);
      // A resume can override the value the run started with, so the one persisted with its latest suspension comes first.
      coldRunAutoResume = findLatestSuspendedAutoResume(snapshot) ?? workflowInput.options?.autoResumeSuspendedTools;
      // PF-1875: fail closed immediately when the suspended run originally ran with
      // processors, before touching memory or preparation.
      if (workflowInput.hasProcessors) {
        throw new MastraError({
          id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `DurableAgent "${this.name}" cannot cold-recover run "${runId}" because request-local processor state was not persisted.`,
          details: { agentName: this.name, runId },
        });
      }
      if (typeof workflowInput.runtimeBindingId !== 'string' || workflowInput.runtimeBindingId.length === 0) {
        throw new MastraError({
          id: 'DURABLE_AGENT_RESUME_INVALID_SNAPSHOT',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.SYSTEM,
          text: `DurableAgent "${this.name}" cannot resume run "${runId}" because its persisted snapshot is missing a runtimeBindingId.`,
          details: { agentName: this.name, runId },
        });
      }
      const coldRequestContext = options?.requestContext ?? snapshotRequestContext;
      const memory = threadId
        ? {
            ...options?.memory,
            thread: threadId,
            resource: resourceId ?? options?.memory?.resource,
          }
        : options?.memory;

      // The resume below applies the suspended run's scopes, so preparation does not resolve them again.
      // DISALLOW_PROCESSORS_FOR_COLD_RESUME enforces PF-1875 against the single authoritative
      // processor resolution inside prepare() after memory context is established.
      await this.prepare([], {
        [SCOPES_ALREADY_APPLIED]: true,
        [DISALLOW_PROCESSORS_FOR_COLD_RESUME]: true,
        [RESUMED_SPAN_DATA]: { agentSpanData: workflowInput.agentSpanData, modelSpanData: workflowInput.modelSpanData },
        [RESUMED_SIGNALS_STORED]: workflowInput.signalsStored === true,
        [RESUMED_RUNTIME_BINDING_ID]: workflowInput.runtimeBindingId,
        ...(options as AgentExecutionOptions<TOutput>),
        runId,
        requestContext: coldRequestContext,
        memory,
        // Restore the original run's flag from the persisted snapshot so a
        // cross-process resume still returns scoringData; caller override wins.
        returnScorerData: options?.returnScorerData ?? workflowInput.options?.returnScorerData,
        // Restore the original run's modelSettings so the rebuilt registry
        // entry re-arms the run-level timeout budget (#21724); caller
        // override wins.
        modelSettings: options?.modelSettings ?? (workflowInput.options?.modelSettings as any),
      } as AgentExecutionOptions<TOutput>);
      entry = this.#durableRuntime.registry.get(runId);
    }
    if (!entry) {
      throw new Error(`Failed to rehydrate registry entry for run ${runId}. Cannot resume.`);
    }

    const memoryInfo = this.#durableRuntime.registry.getMemoryInfo(runId);
    const registeredMemory = memoryInfo?.threadId
      ? ({
          ...options?.memory,
          thread: memoryInfo.threadId,
          resource: memoryInfo.resourceId ?? options?.memory?.resource,
        } as DurableAgentStreamOptions<TOutput>['memory'])
      : options?.memory;

    // The suspended run's non-identity scopes live on its persisted request context;
    // its identity is the registered memory. A resume keeps that set (rule: re-supplied
    // scopes may only be a subset of it).
    // Missing durable provenance and unverified live entries both confer no scopes.
    const snapshotScopes = coldSnapshot ? (rehydratedScopes ?? []) : getRunAgentScopes(entry.requestContext);
    const resumeScopesSnapshot: AgentScopesSnapshot = {
      resourceId: memoryInfo?.resourceId,
      threadId: memoryInfo?.threadId,
      scopes: Array.isArray(snapshotScopes) ? snapshotScopes : undefined,
    };

    // The suspended run's values carry over, except the starting request's user and
    // token: those come only from this resume, so a resume without a signed-in user
    // can't act as the user who started the run.
    const carriedEntries = entry.requestContext
      ? Object.entries(withoutLiveRequestKeys(Object.fromEntries(entry.requestContext.entries())))
      : undefined;
    // Tools built for the starting request are bound to its context, so they are rebuilt below.
    const droppedStartingUser = carriedEntries !== undefined && carriedEntries.length < entry.requestContext!.size();
    // Copy only when user keys were removed; otherwise keep the run's own instance.
    let resumeRequestContext = droppedStartingUser ? new RequestContext<unknown>(carriedEntries) : entry.requestContext;
    if (options?.requestContext) {
      // Keep the caller's instance so schema-transformed contexts retain their
      // input source. Caller values win except for framework-managed memory.
      resumeRequestContext = options.requestContext;
      for (const [key, value] of carriedEntries ?? []) {
        // The suspended run's scopes are applied on the run's own context below, never the caller's.
        if (key === MASTRA_SCOPES_KEY) continue;
        if (!resumeRequestContext.has(key)) resumeRequestContext.set(key, value);
      }
      if (entry.requestContext?.has('MastraMemory')) {
        resumeRequestContext.set('MastraMemory', entry.requestContext.get('MastraMemory'));
      } else {
        resumeRequestContext.delete('MastraMemory');
      }
    }

    // The resumed segment always carries its own claim: without a context the
    // engine would restore the previous segment's claim from the snapshot.
    resumeRequestContext ??= new RequestContext();
    const resolvedOptions = (await this.#resolveDurableRunOptions(
      {
        ...(options as DurableAgentStreamOptions<TOutput>),
        requestContext: resumeRequestContext as DurableAgentStreamOptions<TOutput>['requestContext'],
        memory: registeredMemory ?? options?.memory,
      },
      resumeScopesSnapshot,
    )) as DurableAgentResumeOptions<TOutput>;
    validateModelTimeoutSettings(resolvedOptions.modelSettings?.timeout);
    // The first call's trace settings hold unless this resume call sets its own. The agent's
    // defaults are already part of them, so they must not win here.
    const { hideInput, hideOutput, requestContextKeys } = options?.tracingOptions ?? {};
    const resumeTracingOptions = { ...resolvedOptions.tracingOptions, hideInput, hideOutput, requestContextKeys };
    // Scoped runs execute on a run-scoped copy of the request context.
    resumeRequestContext = (resolvedOptions.requestContext as typeof resumeRequestContext) ?? resumeRequestContext;
    // Explicit resume override (or cold snapshot value) forwarded through the idle-loop wrapper; warm fallback
    // is resolved after `executionFence` and `current` are loaded so a stale warm entry cannot override a newer
    // suspension written by another host. (#30190)
    const explicitOrColdAutoResume =
      options?.autoResumeSuspendedTools ?? (coldSnapshot ? coldRunAutoResume : undefined);

    // Delegate to the idle-loop wrapper when `untilIdle` is set. Strip
    // `untilIdle` before passing to the wrapper so the inner agent.resume()
    // call (and subsequent agent.stream([]) continuations) don't recurse.
    if (resolvedOptions.untilIdle) {
      const { untilIdle, ...rest } = { ...resolvedOptions, autoResumeSuspendedTools: explicitOrColdAutoResume };
      const maxIdleMs = typeof untilIdle === 'object' ? untilIdle.maxIdleMs : undefined;
      // The idle-loop wrapper re-enters resume() for this same tool call.
      releaseResumeMarker();
      const resolvedOptionsAgent = {
        id: this.id,
        getDefaultOptions: () => ({}),
        getMemory: (args?: any) => this.getMemory(args),
        resume: (innerRunId: string, innerResumeData: unknown, innerOptions?: DurableAgentResumeOptions<TOutput>) =>
          this.resume(innerRunId, innerResumeData, {
            ...innerOptions,
            tracingOptions: resumeTracingOptions,
          } as DurableAgentResumeOptions<TOutput>),
        // Legacy wrappers route continuations through their public stream() so subclass overrides still run.
        // A follow-up turn keeps the value the resumed segment resolved, which that segment left on the entry.
        stream: (innerMessages: MessageListInput, innerOptions?: DurableAgentStreamOptions<TOutput>) => {
          const followUpOptions = {
            ...innerOptions,
            autoResumeSuspendedTools: innerOptions?.autoResumeSuspendedTools ?? entry.autoResumeSuspendedTools,
          } as DurableAgentStreamOptions<TOutput>;
          return this.returnsDurableStreamResult
            ? this.stream(innerMessages as any, followUpOptions as any)
            : this.#streamDurable(innerMessages, followUpOptions);
        },
      } as unknown as DurableAgent<any, any, TOutput>;
      return runResumeDurableStreamUntilIdle<TOutput>(
        resolvedOptionsAgent,
        runId,
        resumeData,
        { ...rest, maxIdleMs } as DurableAgentStreamOptions<TOutput> & { maxIdleMs?: number },
        {
          activeStreams: this.activeStreamUntilIdle,
          bgManager: this.#mastra?.backgroundTaskManager,
        },
      );
    }

    await this.requireAgentExecutionFGA({
      requestContext: resolvedOptions.requestContext,
      memory: resolvedOptions.memory,
      runId,
      snapshotMemoryInfo: memoryInfo,
      actor: resolvedOptions.actor,
    });

    // Settle the prior segment before claiming the run and reading its snapshot
    // and event offset. The suspension chunk can arrive before the suspended
    // snapshot is persisted, and a late suspension event replayed into the new
    // segment would close it early.
    const priorExecution = getRunRegistryEntry(runId, this.#mastra)?.workflowExecution;
    await priorExecution?.catch(() => {
      /* errors already handled by the prior segment */
    });
    // Claimed before the abort controller and timeout are replaced, so a
    // conflicting resume leaves the executing segment's state untouched.
    // Memory is covered only once the run is known to be resumable below, so a
    // resume that lost the race never raises the memory fence past the winner.
    const executionFence = await this.#durableRuntime.claimExecution(runId, 'acquire');
    let requestTools: Record<string, CoreTool> | undefined;
    const rebuiltTools = new Map<RunRegistryEntry, Record<string, CoreTool>>();
    let initialToolCalls: ToolCallChunk[];
    let resumedText: { priorText: string; stepText: string } | undefined;
    let resumeOffset: number | 'latest';
    let persistedInput: DurableAgenticWorkflowInput | undefined;
    let suspendedToolCallIds: string[] = [];
    let rollbackParkedLease: (() => Promise<void>) | undefined;
    let detachSetupAbort: (() => void) | undefined;
    let resumeWorkflowOwnsDetach = false;
    try {
      // A concurrent resume of the same suspension may have claimed and run it while this one
      // waited for the execution claim. Report that as a lost race, not a generic failure.
      const workflowsStore = await this.#mastra?.getStorage()?.getStore('workflows');
      const current = await workflowsStore?.loadWorkflowSnapshot({
        workflowName: DurableStepIds.AGENTIC_LOOP,
        runId,
      });
      persistedInput = current?.context?.input as DurableAgenticWorkflowInput | undefined;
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
      const effectiveRunAutoResume =
        ownAutoResume ??
        (current ? findLatestSuspendedAutoResume(current) : undefined) ??
        (coldSnapshot ? coldRunAutoResume : undefined) ??
        persistedInput?.options?.autoResumeSuspendedTools;
      const resumedTargetId = options?.toolCallId ?? currentSuspendedEntries[0]?.toolCallId;
      const remainingSiblingTokens =
        effectiveRunAutoResume !== undefined && currentSuspendedEntries.length > 1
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
      // A toolCallId that names none of the suspended calls would otherwise skip resume-data validation, and the
      // engine would resume whichever call is suspended, using up the suspension. Checked before this call's tools
      // are rebuilt, so a rejected resume leaves the run as it was.
      const toolCallId = options?.toolCallId;
      const suspendedCalls = current?.status === 'suspended' ? getSuspendedToolCalls(current) : [];
      if (
        toolCallId !== undefined &&
        suspendedCalls.length > 0 &&
        !suspendedCalls.some(call => call.toolCallId === toolCallId) &&
        !Object.hasOwn(current?.resumeLabels ?? {}, toolCallId)
      ) {
        if (!priorExecution) {
          this.#durableRuntime.registry.cleanup(runId);
          deleteRunRegistryEntry(runId, this.#mastra);
        }
        const suspendedIds = suspendedCalls.map(call => call.toolCallId ?? '').filter(Boolean);
        throw new MastraError({
          id: 'AGENT_RESUME_TOOL_CALL_NOT_SUSPENDED',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `DurableAgent "${this.name}" resume(${runId}) cannot resume tool call "${toolCallId}" because it is not suspended. The run is still suspended on: ${suspendedIds.join(', ')}.`,
          details: { agentName: this.name, runId, toolCallId, suspendedToolCallIds: suspendedIds.join(',') },
        });
      }
      // A warm resume holds tools built for an earlier request, which close over its request context, delegation
      // hooks, and tool hooks (#25960). Rebuild them for this call every time, and fail the resume if that fails, so
      // the suspended call and later steps never run an earlier caller's build. Processor-added tools are rebuilt for
      // this call's request context (#27544). Cold resumes already rebuilt everything in prepare() above.
      if (!coldSnapshot) {
        try {
          requestTools = await this.agentForExecution.getToolsForExecution({
            toolsets: resolvedOptions.toolsets,
            clientTools: resolvedOptions.clientTools,
            threadId: memoryInfo?.threadId,
            resourceId: memoryInfo?.resourceId,
            runId,
            requestContext: resumeRequestContext,
            isResume: true,
            memoryConfig: resolvedOptions.memory?.options,
            autoResumeSuspendedTools: effectiveRunAutoResume ?? resolvedOptions.autoResumeSuspendedTools,
            // resolvedOptions always carries defaultOptions.delegation, so only a delegation passed
            // to this resume may replace the one the first call parked on the entry.
            delegation: options?.delegation
              ? resolvedOptions.delegation
              : (entry.delegation ?? resolvedOptions.delegation),
            hooks: resolvedOptions.hooks,
            // Build for the method that started the run. `closeOnSuspend` is also a
            // stream() option and resumeStream() always sets it, so it cannot tell (#29436).
            methodType: entry.methodType ?? 'stream',
            backgroundTaskEnabled: Boolean(entry.backgroundTaskManager),
            backgroundTaskPolicy: resolvedOptions.backgroundTaskPolicy,
            model: entry.model,
          });
        } catch (error) {
          this.#mastra?.getLogger?.()?.error?.(`[DurableAgent] resume(${runId}) tool resolution failed: ${error}`);
          // The run keeps its own context: a later resume without one starts from the run's context, never from
          // this caller's. Marked rebuilt, it is no longer returned as an execution's live context.
          for (const reg of new Set([entry, getRunRegistryEntry(runId, this.#mastra)])) {
            if (reg) reg.requestContextRebuilt = true;
          }
          throw error;
        }
        for (const reg of new Set([entry, getRunRegistryEntry(runId, this.#mastra)])) {
          if (reg)
            rebuiltTools.set(reg, refreshStepToolsForCaller(reg.tools ?? {}, requestTools, resumeRequestContext));
        }
      }
      // Checked against the tools the suspended call will execute: this call's build for a warm resume, the tools
      // the run registered for a cold one.
      if (current) {
        const registered = getRunRegistryEntry(runId, this.#mastra) ?? entry;
        const registeredTools = registered.tools ?? entry.tools ?? {};
        try {
          await this.#validateToolResumeData({
            snapshot: current,
            toolCallId: options?.toolCallId,
            resumeData,
            requestContext: resumeRequestContext,
            executableTools: rebuiltTools.get(registered) ?? registeredTools,
            runId,
            method: 'resume',
          });
        } catch (error) {
          // A rejected resume of a run this process never executed (a cold resume, or the idle
          // loop re-entering one) must not leave behind the entry prepare() registered for it.
          if (!priorExecution) {
            this.#durableRuntime.registry.cleanup(runId);
            deleteRunRegistryEntry(runId, this.#mastra);
          }
          throw error;
        }
      }
      if (resumeRequestContext) await this.#durableRuntime.coverMemory(executionFence, resumeRequestContext);
      ({ toolCalls: initialToolCalls, resumedText } = await this.#durableRuntime.loadSuspendedIteration(runId));
      // Skip events already broadcast by the original run (e.g. the SUSPENDED
      // chunk that paused it). Without this, a resume that closes on suspend
      // (resumeGenerate) would immediately close on the replayed SUSPENDED.
      resumeOffset = await this.executionEngine.getPubsubOffset(
        this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub,
        runId,
      );
      suspendedToolCallIds = Object.keys(current?.resumeLabels ?? {});
      // A parked run that lost its thread lease must hold it again before the segment runs. Later
      // registration fails open, so take it here: a successor that now holds the thread refuses this
      // resume instead of running beside it, and the run stays parked.
      // The lease also moves to this resume's claim generation here, before the stream continues and the workflow is
      // dispatched, so the parked renewal is stopped before anything marks the run running again.
      rollbackParkedLease = await agentThreadStreamRuntime.reacquireParkedRunLease(
        runId,
        this.getPubSub(),
        executionFence.generation,
      );

      await this.#durableRuntime.loadRecalledMessages(runId, coldSnapshot, resumeRequestContext);
      const explicitResumeOutputProcessors = (options as { outputProcessors?: OutputProcessorOrWorkflow[] } | undefined)
        ?.outputProcessors;
      let resumeOutputProcessors: OutputProcessorOrWorkflow[] | undefined;
      if (!coldSnapshot && explicitResumeOutputProcessors !== undefined) {
        const resolvedMemory = await this.agentForExecution.getMemory({ requestContext: resumeRequestContext });
        resumeOutputProcessors = await this.agentForExecution.listResolvedOutputProcessors(
          resumeRequestContext,
          explicitResumeOutputProcessors,
          { value: resolvedMemory },
        );
      }
      // Another worker can take over while the thread lease moves or the
      // caller's processors resolve. Check before publishing any resume state.
      await executionFence.verify();
      // Publish a warm resume's tools only after setup succeeds, so a rejected attempt
      // cannot change the paused step's tool map for the next caller.
      for (const [reg, tools] of rebuiltTools) {
        reg.tools = tools;
        // Later steps start from this caller's build alone; processors run again on each step.
        reg.baseTools = requestTools;
        reg.requestTools = requestTools;
        if (options?.delegation) reg.delegation = resolvedOptions.delegation;
      }
      // A rejected resume must not replace the context of the active segment.
      entry.requestContext = resumeRequestContext;
      entry.requestContextRebuilt = false;
      const globalEntryForContext = getRunRegistryEntry(runId, this.#mastra);
      if (globalEntryForContext) {
        globalEntryForContext.requestContext = resumeRequestContext;
        globalEntryForContext.requestContextRebuilt = false;
      }
      const prevAutoResume = entry.autoResumeSuspendedTools;
      const prevCarriedAutoResume = segmentAutoResume(resumeRequestContext, runId);
      const resumeProcessorStates = resumeOutputProcessors !== undefined ? new Map() : undefined;
      for (const reg of new Set([entry, globalEntryForContext])) {
        if (!reg) continue;
        if (effectiveRunAutoResume !== undefined || current) reg.autoResumeSuspendedTools = effectiveRunAutoResume;
        if (resumeOutputProcessors !== undefined) {
          reg.outputProcessors = resumeOutputProcessors;
          reg.processorStates = resumeProcessorStates;
          reg.outputProcessorRunner = undefined;
          reg.holdsCallOutputProcessors = true;
        }
      }
      executionFence.continueFrom(entry.executionFence);
      setExecutionClaim(resumeRequestContext, runId, executionFence.claim);
      for (const reg of [entry, getRunRegistryEntry(runId, this.#mastra)]) {
        if (!reg) continue;
        reg.executionFence = executionFence;
        reg.resumeToolCallId = resolvedOptions.toolCallId;
        // This process holds the resume's live request, so its steps adopt the tools built here
        // instead of rebuilding them from the snapshot.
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
      const runPubSub = this.#runPubSub(runId);
      const resumedBindingId = entry.runtimeBindingId ?? getRunRegistryEntry(runId, this.#mastra)?.runtimeBindingId;
      if (
        agentThreadStreamRuntime.isRunAborted(runId, runPubSub, resumedBindingId) ||
        agentThreadStreamRuntime.isResumeFenced(runId, runPubSub, resumedBindingId)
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
      // The resumed segment's deadline saves the turn from the run's persisted input, as a first segment does.
      if (persistedInput) this.#durableRuntime.trackRunInput(executionFence, persistedInput);
      this.#durableRuntime.installAbortWithTotalTimeout(entry, abortController, executionFence, detachExternalAbort);
      const globalEntryForAbort = getRunRegistryEntry(runId, this.#mastra);
      if (globalEntryForAbort) {
        globalEntryForAbort.abortController = abortController;
        globalEntryForAbort.abortSignal = entry.abortSignal;
      }

      const segment = this.#durableRuntime.beginSegment(runId);

      // Assigned once the stream is created below so the shared performCleanup()
      // closure can unsubscribe the pubsub reader (via streamCleanup) from both
      // the auto-cleanup timer and the explicit cleanup() path — mirroring observe().
      let streamCleanup: (() => void) | undefined;
      // Set when a concurrent resume ran the run first: the topic is that resume's.
      let lostResumeRace = false;
      // Set when the resume's thread registration failed before anything was dispatched. The run stays parked for its
      // next resume, which reads the same topic.
      let registrationFailure: { error: unknown } | undefined;

      // Single cleanup path for both the auto-cleanup timer and the explicit
      // cleanup(). Revokes continuation before unsubscribing the pubsub reader,
      // then tears down the registry entries and pubsub topic this execution
      // still owns — an execution that recovered the run in this process holds
      // its own. The topic stays when the run's latest execution here (this one
      // or a later resume()) lost the run: whoever took it over, in any process,
      // writes to it. Runs at most once.
      const runCleanup = createRunCleanup({
        scheduleTimer: cleanup => this.#durableRuntime.scheduleReaderCleanup(executionFence, cleanup),
        release: () => {
          agentThreadStreamRuntime.closeRunContinuation(output, this.getPubSub());
          streamCleanup?.();
          // A refused resume owns only its reader. The parked run still needs its registry entry on retry.
          if (!registrationFailure && this.#durableRuntime.releaseSegment(runId, segment, entry)) {
            if (getRunRegistryEntry(runId, this.#mastra) === globalEntryForAbort) {
              deleteRunRegistryEntry(runId, this.#mastra);
              if (
                !this.#durableRuntime.isReaderUnverified(executionFence) &&
                !lostResumeRace &&
                (globalEntryForAbort?.executionFence ?? executionFence).ownsRunTopics()
              ) {
                this.#durableRuntime.clearPubsubTopic(runId, globalEntryForAbort);
              }
            }
          }
        },
      });
      const performCleanup = runCleanup.run;
      const scheduleAutoCleanup = runCleanup.schedule;

      const globalEntry = getRunRegistryEntry(runId, this.#mastra);
      const resumeModel = globalEntry?.model as any;

      // Open a fresh AGENT_RUN + MODEL_GENERATION for the resumed segment on the same
      // traceId — the originals were ended as `suspended` and can't be reopened. Post-resume
      // steps + terminal end() target these via the registry override.
      // Opened before the stream adapter so per-chunk processor spans parent under it.
      const origTraceId = entry.agentSpan?.traceId;
      const origSpanId = entry.agentSpan?.id;
      // Spans this resume opened, ended by it alone if it turns out to have lost the run.
      const ownResumeSpans: Array<{ error: (options: { error: Error; endSpan: boolean }) => void } | undefined> = [];
      // The pair every worker's steps report under for this segment; none when it opened no spans.
      let resumeSegment: SegmentSpanData | null = null;
      if (origTraceId && this.#mastra?.observability) {
        try {
          const ag = this.agentForExecution as Agent<string, any, any>;
          const agentTracingPolicy = typeof ag.getTracingPolicy === 'function' ? ag.getTracingPolicy() : undefined;
          const suspendedToolCallId = resolvedOptions.toolCallId ?? suspendedToolCallIds[0];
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
            tracingOptions: { ...resumeTracingOptions, traceId: origTraceId },
            samplingDecision: entry.agentSpan?.isValid,
            requestContext: resolvedOptions.requestContext,
            mastra: this.#mastra,
          });
          const resumeModelSpan = resumeAgentSpan?.createChildSpan({
            type: SpanType.MODEL_GENERATION,
            outcome: null,
            name: `llm: '${resumeModel?.modelId ?? ''}'`,
            attributes: { model: resumeModel?.modelId, provider: resumeModel?.provider, streaming: true },
            tracingPolicy: agentTracingPolicy,
            metadata: { runId, resumed: true },
            requestContext: resolvedOptions.requestContext,
          });
          ownResumeSpans.push(resumeModelSpan, resumeAgentSpan);
          if (resumeAgentSpan) {
            resumeSegment = openedSegment(resumeAgentSpan, resumeModelSpan);
          }
          for (const reg of [entry, getRunRegistryEntry(runId, this.#mastra)]) {
            if (!reg) continue;
            reg.resumeAgentSpan = resumeAgentSpan;
            reg.resumeModelSpan = resumeModelSpan;
            // Fresh spans capture their own first-chunk clock, never a prior segment's.
            reg.resumeCompletionStartTime = undefined;
            reg.resumeTimeToFirstTokenMs = undefined;
          }
        } catch (error) {
          // Span bookkeeping must never block resume.
          this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] Failed to open resume spans: ${error}`);
        }
      }
      carrySegmentSpans(resumeRequestContext, runId, resumeSegment);
      if (effectiveRunAutoResume !== undefined || current) {
        carrySegmentAutoResume(resumeRequestContext, runId, effectiveRunAutoResume);
      }
      // A cold resume prepared the run again with the resume's options, so this entry says whether this
      // process's reader applies output processors passed with the resume.
      carrySegmentCallOutputProcessors(resumeRequestContext, runId, entry.holdsCallOutputProcessors === true);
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
        pubsub: this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub,
        runId,
        minGeneration: executionFence.generation,
        onTerminalEvent: this.#durableRuntime.owningReaderTerminal(runId, executionFence),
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
        resolveOutputProcessors: this.#createOutputProcessorResolver(runId, entry.runtimeBindingId),
        agent: entry.agent,
        requestContext: resolvedOptions.requestContext,
        // Caller option wins, then the flag persisted at prepare time. Only fall
        // back to resolvedOptions (which merges agent defaultOptions) last, so a
        // configured default can't override the original run-level request.
        returnScorerData: options?.returnScorerData ?? entry.returnScorerData ?? resolvedOptions.returnScorerData,
        tracingContext: resumeSegmentSpan ? { currentSpan: resumeSegmentSpan } : undefined,
        messageList: globalEntry?.messageList ?? this.#durableRuntime.registry.getMessageList(runId),
        messageListFollowsStream: () => !this.executionEngine.executesStepsLocally,
      });
      // Observe `ready` immediately so a subscription failure while awaiting thread registration
      // never surfaces as an unhandled promise rejection; `workflowExecution` still awaits `ready`.
      void Promise.resolve(ready).catch(() => {});
      streamCleanup = createdStreamCleanup;

      // Wait for subscription to be ready, then resume workflow
      const requestContext = resolvedOptions.requestContext;

      const sharedExecution = this.executionEngine.prepareExecution(
        this.#mastra?.pubsub ?? this.getPubSub(),
        executionFence,
        this.logger,
        this.guardrailLogger,
      ).sharedExecution;
      const resumeStreamOptions: AgentExecutionOptions<TOutput> = {
        ...resolvedOptions,
        runId,
        autoResumeSuspendedTools: effectiveRunAutoResume ?? resolvedOptions.autoResumeSuspendedTools,
      } as AgentExecutionOptions<TOutput>;
      // Continue or register the thread stream before the workflow is dispatched, as a first start does: a worker in
      // another process can publish the resumed segment's first event as soon as the resume is dispatched, and the
      // claim has to name the stream that output belongs to. Resolves with that stream's id and mode, or `undefined`
      // when the run has no thread.
      const threadRegistration = (async (): Promise<
        { streamId: string; threadId: string; resourceId?: string; produced: boolean; continued: boolean } | undefined
      > => {
        const terminateResumeReader = () => {
          detachResumeStream();
          this.#durableRuntime.releaseSegment(runId, segment, entry);
          if (getRunRegistryEntry(runId, this.#mastra) === globalEntry) {
            deleteRunRegistryEntry(runId, this.#mastra);
          }
        };
        const continued = agentThreadStreamRuntime.continueRun(
          this as unknown as Agent<any, any, any, any>,
          output,
          resumeStreamOptions,
          this.getPubSub(),
          {
            generation: executionFence.generation,
            // An owned deadline is lost but still owns the run. Only a takeover does not.
            ownershipLost: () => !executionFence.ownsRunTopics(),
            terminateReader: terminateResumeReader,
          },
        );
        if (continued) {
          // A continued stream keeps the mode and thread it was registered with, read right after it continued.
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
        // A new stream is a new decision. The run's persisted marker covers a start that passed its own processors.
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
            // This resume dispatches nothing without the registration, so a failed one leaves the run parked.
            discardIfUnregistered: true,
            // Shared workers drop dispatches without the thread lease. Leave the approval retryable instead.
            refuseWithoutLease: sharedExecution,
            // An owned deadline is lost but still owns the run. Only a takeover does not.
            ownershipLost: () => !executionFence.ownsRunTopics(),
            stepOwner: () => getRunRegistryEntry(runId, this.#mastra),
            signalsStore: persistedInput?.signalsStored
              ? await durableRunSignalsStore({ mastra: this.#mastra, runId, input: persistedInput })
              : undefined,
            resolveSignalsStore: persistedInput?.signalsStored
              ? () => durableRunSignalsStore({ mastra: this.#mastra, runId, input: persistedInput })
              : undefined,
            produced,
            // Local subscribers get the resumed stream's start from the local copy; followers elsewhere get the copy
            // #publishProducedStart writes. A relayed stream keeps the relay's own rule.
            ...(produced ? { resumes: true } : {}),
            terminateReader: terminateResumeReader,
          },
        );
        return registered && { ...registered, produced, continued: false };
      })().catch(error => {
        registrationFailure = { error };
        throw error;
      });

      const ownSiblings =
        effectiveRunAutoResume !== undefined && remainingSiblingTokens && remainingSiblingTokens.size > 0
          ? { value: effectiveRunAutoResume, tokens: remainingSiblingTokens }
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

      const workflowExecution = executionFence.run(() =>
        Promise.all([ready, threadRegistration])
          .then(async ([, threadStream]) => {
            // The claim was set before the stream existed; it now names the stream, still ahead of the dispatch.
            this.#setClaimThreadStream(
              resumeRequestContext,
              runId,
              executionFence,
              threadStream,
              threadStream?.produced,
            );
            if (threadStream?.produced) this.#detachProducedRunOnShutdown(entry, executionFence);
            if (threadStream?.produced && !threadStream.continued) {
              // A resume emits no `start` of its own. The relay opens a resumed stream with a synthetic one so followers
              // see the run running again; a produced stream gets it from here, before any worker writes to it.
              await this.#publishProducedStart(resumeRequestContext, runId, executionFence, {
                type: 'start',
                runId,
                from: ChunkFrom.AGENT,
                payload: { messageId: output.messageId },
              } as ChunkType<any>);
            }
            if (await this.#durableRuntime.redeliverDeadlineError(entry, executionFence)) return;
            // Looked up inside the chain so a throw settles (releases) the claim.
            const workflow = this.getWorkflow();
            // The prior segment was settled above (before the event-offset
            // capture), so the snapshot is already persisted as 'suspended'.
            await this.executionEngine.beforeResume(this.logger);
            const run = await workflow.createRun({
              runId,
              resourceId: memoryInfo?.resourceId,
              pubsub: this.fenceRunPubSub(executionFence, abortController),
            });
            if (this.__getGoalConfig()) {
              await beginGoalActivity({
                mastra: this.#mastra,
                agentId: this.id,
                threadId: memoryInfo?.threadId,
                resourceId: memoryInfo?.resourceId,
                runId,
                requestContext,
              });
            }
            // A run that keeps its signals in storage and fails here is closed with the consumed set its state ended
            // with, unless workers in other processes settle it: their settle closes it.
            const closesStoredSignals = persistedInput?.signalsStored === true && !sharedExecution;
            let result;
            try {
              result = await this.#durableRuntime.withSuspensionAfterPersist(runId, () =>
                run.resume({
                  resumeData,
                  label: resolvedOptions.toolCallId,
                  requestContext,
                  actor: resolvedOptions.actor,
                  ...createObservabilityContext({ currentSpan: entry.resumeAgentSpan ?? entry.agentSpan }),
                  outputOptions: {
                    includeResumeLabels: true,
                    ...(closesStoredSignals ? { includeState: true } : {}),
                  },
                }),
              );
            } catch (error) {
              // This resume saw the run suspended when it claimed it, so the workflow no longer
              // being suspended means a concurrent resume ran it first. The run, its topic and
              // its spans belong to that resume: release the claim without writing run state
              // and report the lost race to this caller only.
              // When the resume claim is persisted (`persistResumeClaim`), the losing CAS reports the
              // race as WORKFLOW_RESUME_ALREADY_CLAIMED instead.
              if (
                error instanceof MastraError &&
                (error.id === 'WORKFLOW_RUN_NOT_SUSPENDED' || error.id === 'WORKFLOW_RESUME_ALREADY_CLAIMED')
              ) {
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
                carrySegmentAutoResume(resumeRequestContext, runId, prevCarriedAutoResume);
                for (const reg of new Set([entry, getRunRegistryEntry(runId, this.#mastra)])) {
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
                const resumedBindingId = entry.runtimeBindingId ?? globalEntry?.runtimeBindingId;
                const finalizeIfMatchesCanceled = (snap: WorkflowRunState | null | undefined) => {
                  const canceledInput = snap ? getDurableWorkflowInput(snap) : undefined;
                  const matches =
                    snap?.status === 'canceled' &&
                    !this.#isRunIdReboundFrom(runId, resumedBindingId) &&
                    canceledInput?.runId === runId &&
                    canceledInput?.agentId === this.id &&
                    (resumedBindingId !== undefined
                      ? canceledInput.runtimeBindingId === resumedBindingId
                      : canceledInput.runtimeBindingId === undefined);
                  if (!matches) return false;
                  agentThreadStreamRuntime.finalizeCanceledContinuation(
                    runId,
                    output,
                    { runtimeBindingId: resumedBindingId, expectedAgentId: this.id },
                    this.getPubSub(),
                  );
                  this.#durableRuntime.releaseSegment(runId, segment, entry);
                  if (getRunRegistryEntry(runId, this.#mastra) === globalEntry) {
                    deleteRunRegistryEntry(runId, this.#mastra);
                  }
                  return true;
                };
                const runLostCancellationCleanup = () => {
                  if (canceledRead.ok) {
                    finalizeIfMatchesCanceled(canceledSnap);
                    return;
                  }
                  if (
                    !workflowsStore ||
                    !agentThreadStreamRuntime.isCurrentContinuation(runId, output, this.getPubSub())
                  ) {
                    return;
                  }
                  let wakeSleep: (() => void) | undefined;
                  let nudged = false;
                  const nudge = () => {
                    nudged = true;
                    wakeSleep?.();
                  };
                  const unregisterReconciler = agentThreadStreamRuntime.registerCanceledReconciler(
                    runId,
                    output,
                    nudge,
                    this.getPubSub(),
                  );
                  void (async () => {
                    try {
                      let waitMs = 50;
                      let lastFailureAt = Date.now();
                      while (true) {
                        const minNudgeDelay = nudged ? Math.max(0, 25 - (Date.now() - lastFailureAt)) : waitMs;
                        if (minNudgeDelay > 0) {
                          await new Promise<void>(resolve => {
                            let done = false;
                            const finish = () => {
                              if (done) return;
                              done = true;
                              clearTimeout(t);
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
                        if (lifecycle === 'stopped' || lifecycle === 'failed' || this.#mastra?.__shuttingDown) return;
                        if (!agentThreadStreamRuntime.isCurrentContinuation(runId, output, this.getPubSub())) return;
                        if (this.#isRunIdReboundFrom(runId, resumedBindingId)) return;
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
                      unregisterReconciler();
                    }
                  })();
                };
                await failResumeStream(lost, { afterTerminate: runLostCancellationCleanup });
                return;
              }
              throw error;
            } finally {
              await stopGoalActivity({ agentId: this.id, runId });
              if (result?.status !== 'suspended' && workflow.runs.get(runId) === run) {
                workflow.runs.delete(runId);
              }
            }
            if (result?.status === 'suspended' || result?.status === 'success') {
              const nextPendingSiblings =
                result.status === 'suspended' ? await siblingsLeftParked(result as any, true) : undefined;
              for (const reg of new Set([entry, getRunRegistryEntry(runId, this.#mastra)])) {
                if (!reg || reg.executionFence !== executionFence) continue;
                reg.autoResumePendingSiblings = nextPendingSiblings;
              }
            }
            await this.settleExecution(runId, executionFence, {
              status: result?.status,
              ran: true,
              error:
                result?.status === 'failed'
                  ? this.executionEngine.workflowFailureError((result as any).error, 'Workflow resume failed')
                  : undefined,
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
                    const nestedRunId = resolveNestedExecutionRunId(runId, outerSnapshot) ?? runId;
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
                    const { toolCalls } = getDurableSuspendedToolCalls(outerSnapshot, nestedSnapshot);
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
              await this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub.flush();
              await waitForEventDelivery();
              detachResumeStream();
            }
          })
          .catch(async error => {
            // The resumed call can have finished before the failure; its siblings then keep this segment's value.
            const nextPendingSiblings = registrationFailure ? undefined : await siblingsLeftParked(undefined, false);
            carrySegmentAutoResume(resumeRequestContext, runId, prevCarriedAutoResume);
            for (const reg of new Set([entry, getRunRegistryEntry(runId, this.#mastra)])) {
              if (!reg || reg.executionFence !== executionFence) continue;
              reg.autoResumeSuspendedTools = prevAutoResume;
              if (nextPendingSiblings) reg.autoResumePendingSiblings = nextPendingSiblings;
            }
            // Dispatch runs only once the registration succeeded, so a failure recorded by the registration itself means
            // nothing was dispatched. The marker decides, not the rejection value: a value such as NaN equals nothing.
            if (registrationFailure) {
              // Nothing was dispatched and the run is still parked. Release the claim without writing run state and fail
              // only this caller's stream: a run-level error would tell the run's followers that it failed, although its
              // next resume can still finish it.
              await executionFence.settle(async () => {});
              const failure =
                registrationFailure.error instanceof Error
                  ? registrationFailure.error
                  : new Error(String(registrationFailure.error));
              for (const span of ownResumeSpans) span?.error({ error: failure, endSpan: true });
              await failResumeStream(failure);
              return;
            }
            return this.settleExecution(runId, executionFence, {
              error: this.executionEngine.workflowExecutionError(error, 'Workflow resume failed'),
            });
          })
          .finally(detachExternalAbort),
      );
      resumeWorkflowOwnsDetach = true;
      const trackedResumeEntry = getRunRegistryEntry(runId, this.#mastra);
      if (trackedResumeEntry) {
        trackedResumeEntry.workflowExecution = workflowExecution;
      }
      void workflowExecution.then(releaseResumeMarker, releaseResumeMarker);
      // A failed registration also fails the dispatch above; the caller still learns of it here, as before.
      await threadRegistration;

      // Route the explicit cleanup through the shared performCleanup() so it and
      // the auto-cleanup timer release the same resources.
      const cleanup = performCleanup;

      const capturedBindingId = entry.runtimeBindingId ?? globalEntry?.runtimeBindingId;
      const abort = async (reason?: unknown) => {
        if (!abortController.signal.aborted) {
          abortController.abort(reason);
        }
        // Also stop the exact execution captured by this handle. Resolving the
        // binding at abort time could target a later execution that reused runId (PF-5928).
        await this.abortExecution(runId, capturedBindingId);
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
        // A failure while creating the resumed stream must leave the parked
        // run available to the next caller, just like a failed claim check.
        try {
          await rollbackParkedLease?.();
        } finally {
          await executionFence.settle(async () => {});
        }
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
   * (see {@link Agent.recoverActiveRuns} and workflow `restart`).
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
    const executionEngine = this.#requireDurableEngine('listActiveRuns');

    return executionEngine.listActiveRuns(this.id, this.name, options);
  }

  /**
   * Bulk recover durable agent runs whose in-process agentic loop was orphaned
   * by a process restart. This is the recovery half of the discovery API
   * paired with {@link Agent.listActiveRuns} and is the typical
   * boot-time hook.
   *
   * Each targeted run is delegated to {@link Agent.recover}, which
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
   * recovered run's events should use {@link Agent.recover} directly
   * (or {@link Agent.observe} with the returned `runId`).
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
    // Resolve an existing engine synchronously so discovery starts before a concurrent shutdown can begin.
    const executionEngine = this.#requireDurableEngine('recoverActiveRuns');
    if (this.#mastra?.__shuttingDown) return { recovered: [], succeeded: 0, failed: 0 };
    const { runId, ...discoveryOptions } = options;

    // Without fencing in the workflows store nothing is fenced, memory included.
    const storage = this.#mastra?.getStorage();
    if (
      !(await executionEngine.warnIfUnfenced(await storage?.getStore('workflows'), 'workflows', this.guardrailLogger))
    ) {
      await executionEngine.warnIfUnfenced(await storage?.getStore('memory'), 'memory', this.guardrailLogger);
    }

    let targetRunIds: string[];
    if (runId) {
      // Like discovery, an explicit run is only recovered while its snapshot is
      // `running`: a finished run has nothing to recover, and a suspended one
      // waits for resume().
      targetRunIds = (await executionEngine.isRunningSnapshot(runId)) ? [runId] : [];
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
        if (this.#mastra?.__shuttingDown) return;
        if (this.#durableRuntime.hasRecoveryAttempt(targetRunId)) {
          outcomes[index] = timeoutOutcome(targetRunId);
          return;
        }
        const attempt = this.#durableRuntime.startRecoveryAttempt(
          targetRunId,
          async (): Promise<DurableAgentRecoveredRun | undefined> => {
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
                if (this.__getStreamBus()?.cleanupTimeoutMs === 0) setTimeout(() => releaseAfterTerminal?.(), 0);
              };
              const { cleanup } = await this.recover(targetRunId, {
                onError: ({ error }) => {
                  runError = error instanceof Error ? error : new Error(String(error));
                  onTerminal();
                },
                onFinish: onTerminal,
                onAbort: onTerminal,
              });
              started = true;
              releaseAfterTerminal = cleanup;
              try {
                const workflowExecution = getRunRegistryEntry(targetRunId, this.#mastra)?.workflowExecution;
                if (workflowExecution) {
                  await workflowExecution;
                }
              } catch (error) {
                cleanup();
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
                // The checkpoint disappeared or the run suspended between discovery and recovery.
                if (
                  errorId === RECOVER_SNAPSHOT_NOT_FOUND_ERROR_ID ||
                  errorId === RECOVER_CHECKPOINT_NOT_AVAILABLE_ERROR_ID ||
                  errorId === RECOVER_RUN_SUSPENDED_ERROR_ID
                )
                  return;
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
          },
        );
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

  /** Observe a resumable run without driving it. */
  async observe(
    runId: string,
    options?: {
      /**
       * Inclusive, zero-based PubSub event index. It counts all cached run-topic events, including
       * lifecycle events, not chunks. Each chunk carries its event's index as `chunk.index`: to resume
       * after a dropped connection, pass the `index + 1` of the last chunk that has an index. Omit it to replay all available cached events. Transports
       * without numeric offsets live-tail instead. Skipping earlier text deltas produces partial text
       * and may make structured output fail to parse; beyond retained history, an offset also skips
       * lower-index live events on numeric-offset transports. See
       * https://mastra.ai/reference/agents/durable-agent#observerunid-options.
       */
      offset?: number;
      /** Close this observer at suspension, keeping the run resumable. Defaults to false. */
      closeOnSuspend?: boolean;
      onChunk?: (chunk: ChunkType<TOutput>) => void | Promise<void>;
      onStepFinish?: (result: DurableAgentStepFinishResult) => void | Promise<void>;
      onFinish?: MastraOnFinishCallback<TOutput>;
      onError?: ({ error }: { error: Error | string }) => void | Promise<void>;
      onSuspended?: (data: AgentSuspendedEventData) => void | Promise<void>;
    },
  ): Promise<Omit<DurableAgentStreamResult<TOutput>, 'runId'> & { runId: string; detach: () => void }> {
    if (this.#resolveExecutionEngine()) return this.#observeDurableRun(runId, options);

    const bus = this.__getStreamBus();
    if (bus) return this.#observeRun(bus, runId, options);
    throw new MastraError({
      id: 'AGENT_STREAMS_NOT_ENABLED',
      domain: ErrorDomain.AGENT,
      category: ErrorCategory.USER,
      text: 'Agent.observe() requires resumable streams. Register the agent on Mastra or set durable: true.',
      details: { agentId: this.id },
    });
  }

  /**
   * Subscribe to a run's raw AgentStreamEvents, filtering out events from
   * executions that lost ownership and takeover markers. Callers must map
   * these events to the public frame contract produced by stream-adapter.ts's
   * createDurableAgentStream before sending them to clients; raw event
   * envelopes are not public stream frames. Resolves once subscribed, with
   * a function that unsubscribes.
   *
   * @internal
   */
  async __subscribeToRunStream(
    runId: string,
    options: { offset?: number; onComplete?: () => void },
    onEvent: (event: AgentStreamEvent) => void,
  ): Promise<() => Promise<void>> {
    const pubsub = this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub;
    const replayFloor = await this.#durableRuntime.readReplayFloor(runId, options.offset);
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
      if (
        options.onComplete &&
        (await this.#durableRuntime.isObservationComplete(runId)) &&
        activityVersion === reconciledVersion
      ) {
        options.onComplete();
      }
      return unsubscribe;
    } catch (error) {
      await unsubscribe();
      throw error;
    }
  }

  async #observeDurableRun(
    runId: string,
    options?: {
      /**
       * Inclusive, zero-based PubSub event index. It counts all cached run-topic events, including
       * lifecycle events, not chunks. Each chunk carries its event's index as `chunk.index`: to resume
       * after a dropped connection, pass the `index + 1` of the last chunk that has an index. Omit it to replay all available cached events. Transports
       * without numeric offsets live-tail instead. Skipping earlier text deltas produces partial text
       * and may make structured output fail to parse; beyond retained history, an offset also skips
       * lower-index live events on numeric-offset transports. See
       * https://mastra.ai/reference/agents/durable-agent#observerunid-options.
       */
      offset?: number;
      idleTimeoutMs?: number;
      isAlive?: () => boolean | Promise<boolean>;
      closeOnSuspend?: boolean;
      onChunk?: (chunk: ChunkType<TOutput>) => void | Promise<void>;
      experimentalTransform?: MastraStreamTransformOptions<TOutput>;
      onStepFinish?: (result: DurableAgentStepFinishResult) => void | Promise<void>;
      onFinish?: MastraOnFinishCallback<TOutput>;
      onError?: ({ error }: { error: Error | string }) => void | Promise<void>;
      onAbort?: (data: AgentAbortEventData) => void | Promise<void>;
      onSuspended?: (data: AgentSuspendedEventData) => void | Promise<void>;
    },
  ): Promise<Omit<DurableAgentStreamResult<TOutput>, 'runId'> & { runId: string; detach: () => void }> {
    const pubsub = this.#executionStreamBus.forRun(this.__usesSharedRunLog()).pubsub;
    let memoryInfo = this.#durableRuntime.registry.getMemoryInfo(runId);

    let terminalCompleted = false;
    let abortPending = false;
    let cleanupRequested = false;
    let streamCleanup: (() => void) | undefined;

    const localEntry = this.#durableRuntime.registry.get(runId);
    const observedEntry = localEntry ?? getRunRegistryEntry(runId, this.#mastra);
    const observedFence = observedEntry?.executionFence;
    const observedAbortController = observedEntry?.abortController;
    let observedRuntimeBindingId = observedEntry?.runtimeBindingId;
    const runCleanup = createRunCleanup({
      scheduleTimer: cleanup =>
        observedFence
          ? this.#durableRuntime.scheduleReaderCleanup(observedFence, cleanup)
          : this.#executionStreamBus.scheduleCleanup(cleanup),
      release: () => {
        streamCleanup?.();
        // Observers without verified local execution ownership (such as remote
        // host observers) must only detach their own subscription and never
        // clear shared stream or workflow topics that a successor run may reuse.
        if (!observedFence || this.#isRunIdReboundFrom(runId, observedRuntimeBindingId)) {
          return;
        }
        if (
          this.#durableRuntime.isReaderUnverified(observedFence) ||
          !observedFence.ownsRunTopics() ||
          getRunRegistryEntry(runId, this.#mastra)?.executionFence !== observedFence ||
          (localEntry &&
            (this.#durableRuntime.registry.get(runId) !== localEntry || localEntry.executionFence !== observedFence))
        ) {
          return;
        }
        this.#durableRuntime.registry.cleanup(runId);
        deleteRunRegistryEntry(runId, this.#mastra);
        this.#durableRuntime.clearPubsubTopic(runId, observedEntry);
      },
    });
    const performCleanup = runCleanup.run;
    const scheduleAutoCleanup = runCleanup.schedule;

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
    let outputProcessors = observedEntry?.outputProcessors;
    let streamAgent: Agent<any, any, any, any> = observedEntry?.agent ?? this.agentForExecution;
    let returnScorerData = observedEntry?.returnScorerData;
    let requestContext = observedEntry?.requestContext;
    let messageList = observedEntry?.messageList ?? this.#durableRuntime.registry.getMessageList(runId);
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
        observedRuntimeBindingId ??= persistedInput.runtimeBindingId;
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
        const schema = toLiveStructuredOutputSchema<{}>(
          persistedStructuredOutput.schema,
          persistedStructuredOutput.nullToUndefined,
        );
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
        ? new RequestContext(Object.entries(workflowInput.requestContextEntries))
        : new RequestContext();

      const { threadId, resourceId } = readRunThread(workflowInput);
      memoryInfo = threadId && resourceId ? { threadId, resourceId } : undefined;
      restoreRunMemoryContext(requestContext, workflowInput, { threadId, resourceId });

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
          const latestState = await this.#durableRuntime.loadLatestMessageListState(workflowsStore, runId, snapshot);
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

      const pinnedAgent = await this.#resolvePinnedVersion(workflowInput.agentVersionId, runId, 'observe');
      const processorAgent = (pinnedAgent ?? this.agentForExecution) as Agent<any, any, TOutput>;

      // Hooks get the agent the output processors come from, not an entry's agent
      // (which is the current version). A pinned version is a DurableAgent fork; unwrap it.
      streamAgent =
        isDurableAgentLike(processorAgent) && processorAgent.agent !== processorAgent
          ? processorAgent.agent
          : processorAgent;
      try {
        outputProcessors = (await processorAgent.listOutputProcessors(requestContext)) ?? [];
      } catch (error) {
        outputProcessors = [];
        this.#mastra?.getLogger?.()?.warn?.(`[DurableAgent] observe(${runId}) processor resolution failed: ${error}`);
      }
      returnScorerData = workflowInput.options?.returnScorerData;
    }

    const replayFloor = await this.#durableRuntime.readReplayFloor(runId, options?.offset, options?.closeOnSuspend);

    const stream = createDurableAgentStream<TOutput>({
      pubsub: pubsub,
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
      replayResponseMessagesBeforeOffset: true,
      ...replayFloor,
      idleTimeoutMs: options?.idleTimeoutMs,
      isAlive: options?.isAlive,
      closeOnSuspend: options?.closeOnSuspend,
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
      agent: streamAgent,
      outputProcessors,
      processorStates: observedEntry?.processorStates,
      resolveOutputProcessors: observedEntry
        ? this.#createOutputProcessorResolver(runId, observedEntry.runtimeBindingId)
        : undefined,
      returnScorerData,
      requestContext,
      tracingContext: observedAgentSpan ? { currentSpan: observedAgentSpan } : undefined,
      messageList,
      // A list loaded from storage has the conversation up to attach; the stream brings each
      // step's response messages from there.
      messageListFollowsStream: () => !liveEntry || !this.executionEngine.executesStepsLocally,
    });
    const { output, ready, detach } = stream;
    streamCleanup = stream.cleanup;

    // This output belongs to this observer alone, so a consumer that stops
    // reading fullStream (break/return/throw out of `for await`) should detach
    // the observer. MastraModelOutput fans out to several readers and only drops
    // the cancelled reader's listeners, so the cancel never reaches the pubsub
    // subscription — pass it through here.
    detachFullStreamOnEnd(output, detach);

    // Wait for subscription to be ready
    try {
      await ready;
      await replayFloor.refreshReplayFilter?.();
      await stream.waitForEventDelivery();
      const reconciledVersion = stream.activityVersion;
      if ((await this.#durableRuntime.isObservationComplete(runId)) && stream.activityVersion === reconciledVersion)
        detach();
    } catch (error) {
      detach();
      throw error;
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
    // may have been reused by then (PF-5928).
    const abort = async (reason?: unknown) => {
      const rebound = this.#isRunIdReboundFrom(runId, observedRuntimeBindingId);
      if (!rebound) {
        abortPending = !terminalCompleted;
      }
      if (observedAbortController && !observedAbortController.signal.aborted) {
        observedAbortController.abort(reason);
      }
      await this.abortExecution(runId, observedRuntimeBindingId);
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
   * Follow a run of this agent from its stream topic: replay what the cache
   * kept, then tail live events. The run keeps going when the observer stops
   * reading or detaches.
   */
  async #observeRun(
    bus: AgentStreamBus,
    runId: string,
    options: Parameters<Agent<TAgentId, TTools, TOutput>['observe']>[1],
  ): Promise<Omit<DurableAgentStreamResult<TOutput>, 'runId'> & { runId: string; detach: () => void }> {
    let attachedAt: number | undefined;
    // Buffer replay until its attachment boundary distinguishes past suspensions from the current tail.
    const refreshReplayFilter = options?.closeOnSuspend
      ? async () => {
          try {
            const history = await bus.pubsub.getHistory(AGENT_STREAM_TOPIC(runId), 0);
            attachedAt = newestLogIndex(history as AgentStreamEvent[]);
          } catch (error) {
            this.logger.warn(`Couldn't read the replay boundary of run ${runId}`, { error });
          }
        }
      : undefined;
    const stream = createDurableAgentStream<TOutput>({
      pubsub: bus.pubsub,
      runId,
      messageId: globalThis.crypto.randomUUID(),
      model: { modelId: undefined, provider: undefined, version: 'v3' },
      offset: options?.offset,
      closeOnSuspend: options?.closeOnSuspend,
      attachedAtLogIndex: () => attachedAt,
      refreshReplayFilter,
      replayResponseMessagesBeforeOffset: true,
      onChunk: options?.onChunk,
      onStepFinish: options?.onStepFinish,
      onFinish: options?.onFinish,
      onError: options?.onError ? ({ error }) => options.onError!({ error }) : undefined,
      onSuspended: options?.onSuspended,
      // By default, suspension is an event, not the end: the resumed run
      // publishes on the same topic, so the observation follows it to its finish.
      // closeOnSuspend opts out without canceling the underlying run.
      logger: this.logger,
    });
    const { output, detach } = stream;

    // This output belongs to this observer alone: a consumer that stops reading
    // fullStream detaches the subscription (MastraModelOutput only drops the
    // cancelled reader's listeners).
    detachFullStreamOnEnd(output, detach);

    try {
      await stream.ready;
    } catch (error) {
      detach();
      throw error;
    }

    // Resuming past the run's last entry replays nothing; if that entry ended the
    // run, nothing more will arrive, so close (matches the HTTP /observe route).
    // Read only after subscribing so a terminal entry racing attachment is not lost.
    // A failed read only means we can't close early.
    // A client resuming at last index + 1 needs a one-entry read; only an offset
    // further past the end falls back to the full log to find the true tail.
    const offset = options?.offset;
    if (offset !== undefined && offset > 0) {
      const topic = AGENT_STREAM_TOPIC(runId);
      const readTail = async () => {
        const window = await bus.pubsub.getHistory(topic, offset - 1);
        return window.length > 0 ? window.at(-1) : (await bus.pubsub.getHistory(topic, 0)).at(-1);
      };
      // Don't hold back the returned stream while the read waits on the cache.
      void readTail()
        .catch(() => undefined)
        .then(last => {
          if (typeof last?.index === 'number' && last.index < offset && isRunTerminalEvent(last)) detach();
        });
    }

    const observedRuntimeBindingId =
      this.#resolveRuntimeBindingId(runId) ?? (await this.#resolveStoredRuntimeBindingId(runId));
    return {
      output,
      get fullStream() {
        return output.fullStream as ReadableStream<any>;
      },
      runId,
      // The run's publisher owns its topic; an observer only unsubscribes.
      cleanup: detach,
      detach,
      abort: async () => {
        await this.abortExecution(runId, observedRuntimeBindingId, () =>
          this.requestBoundRemoteAbort(runId, observedRuntimeBindingId, bus, true),
        );
      },
    };
  }

  #createOutputProcessorResolver(runId: string, runtimeBindingId: string | undefined) {
    if (!runtimeBindingId) return undefined;
    return () => {
      const current = this.#durableRuntime.registry.get(runId) ?? getRunRegistryEntry(runId, this.#mastra);
      if (!current || current.runtimeBindingId !== runtimeBindingId) return undefined;
      return {
        outputProcessors: current.outputProcessors,
        pipelineToken: current.processorStates,
        processorStates: current.processorStates,
        requestContext: current.requestContext,
      };
    };
  }

  /** Prepare a durable execution without starting it. Requires createDurableAgent() or DurableAgent. */
  async prepare(
    messages: MessageListInput,
    options?: AgentExecutionOptions<TOutput>,
  ): Promise<
    Omit<PreparationResult<TOutput>, 'messageList' | 'registryEntry'> & {
      registryEntry?: PreparationResult<TOutput>['registryEntry'];
    }
  > {
    this.#requireDurableEngine('prepare');

    const preparation = await prepareForDurableExecution<TOutput>({
      agent: this.agentForExecution as Agent<string, any, TOutput>,
      messages,
      options,
      // Forward the caller-provided runId (mirrors stream()). Without this,
      // prepareForDurableExecution mints a fresh id, so prepare() registers a
      // different run than requested and a follow-up resume(runId) — e.g. when
      // rehydrating a persisted, suspended run in a fresh process — can't find
      // its registry entry.
      runId: options?.runId,
      requestContext: options?.requestContext,
      scopesResolved: !!(options as { [SCOPES_ALREADY_APPLIED]?: boolean } | undefined)?.[SCOPES_ALREADY_APPLIED],
      resumedSpanData: (options as { [RESUMED_SPAN_DATA]?: PreparationOptions['resumedSpanData'] } | undefined)?.[
        RESUMED_SPAN_DATA
      ],
      mastra: this.#mastra,
      durableAgentId: this.id,
      // A run prepared here holds no thread, so only a run rebuilt from storage keeps its signals there, as it
      // decided when it started.
      resumedSignalsStored: (options as { [RESUMED_SIGNALS_STORED]?: boolean } | undefined)?.[RESUMED_SIGNALS_STORED],
      resumedRuntimeBindingId: (options as { [RESUMED_RUNTIME_BINDING_ID]?: string } | undefined)?.[
        RESUMED_RUNTIME_BINDING_ID
      ],
      disallowProcessorsForColdResume: !!(options as { [DISALLOW_PROCESSORS_FOR_COLD_RESUME]?: boolean } | undefined)?.[
        DISALLOW_PROCESSORS_FOR_COLD_RESUME
      ],
      durableAgentName: this.name,
    });

    preparation.registryEntry.agentId = this.id;
    this.#durableRuntime.registry.registerWithMessageList(
      preparation.runId,
      preparation.registryEntry,
      preparation.messageList,
      {
        threadId: preparation.threadId,
        resourceId: preparation.resourceId,
      },
    );
    await this.#durableRuntime.attachStreamPublisher(preparation.runId, {
      threadId: preparation.threadId,
      resourceId: preparation.resourceId,
    });
    setRunRegistryEntry(
      preparation.runId,
      { ...preparation.registryEntry, messageList: preparation.messageList },
      this.#mastra,
    );

    return {
      runId: preparation.runId,
      messageId: preparation.messageId,
      workflowInput: preparation.workflowInput,
      registryEntry: preparation.registryEntry,
      threadId: preparation.threadId,
      resourceId: preparation.resourceId,
    };
  }
}
