import type { ToolSet } from '@internal/ai-sdk-v5';
import type { StandardSchemaWithJSON } from '@mastra/schema-compat/schema';
import {
  CONTROLLER_RUN_BINDING_KEY,
  RUN_MODE_ID_CONTEXT_KEY,
  THREAD_OWNER_ID_CONTEXT_KEY,
  controllerRunBindingSchema,
} from '../../agent-controller/worker-run-binding';
import { MastraFGAPermissions } from '../../auth/ee';
import type { MastraFGAPermissionInput } from '../../auth/ee';
import type { AgentBackgroundConfig } from '../../background-tasks/types';
import { ErrorCategory, ErrorDomain, MastraError } from '../../error';
import { validateMaxSteps, validateRecoveryMaxSteps } from '../../llm/model/max-steps';
import { validateModelTimeoutSettings } from '../../llm/model/model-settings';
import { mergeProviderOptions } from '../../llm/model/provider-options';
import type { MastraLanguageModel, MastraModelConfig } from '../../llm/model/shared.types';
import type { IMastraLogger } from '../../logger';
import { executionFailureTermination } from '../../loop/shared/execution-outcome';
import { withDefaultToolCallConcurrencyLimit } from '../../loop/workflows/agentic-execution/tool-call-concurrency';
import type { Mastra } from '../../mastra';
import type { MastraMemory } from '../../memory/memory';
import { isObservationalMemoryEnabled } from '../../memory/types';
import type { MemoryConfig, MemoryConfig as _MemoryConfig, StorageThreadType } from '../../memory/types';
import type { AIModelGenerationSpan, ExportedSpan, Span, TracingContext } from '../../observability';
import { SpanType, createObservabilityContext } from '../../observability';
import type {
  InputProcessorOrWorkflow,
  LLMRequestProcessorOrWorkflow,
  OutputProcessorOrWorkflow,
  ErrorProcessorOrWorkflow,
} from '../../processors';
import type { ProcessorState } from '../../processors/runner';
import {
  MASTRA_AUTH_TOKEN_KEY,
  RequestContext,
  MASTRA_RESOURCE_ID_KEY,
  MASTRA_SCOPES_KEY,
  MASTRA_THREAD_ID_KEY,
  MASTRA_VERSIONS_KEY,
  isInfrastructureRequestContextKey,
  isReservedRequestContextKey,
  mergeVersionOverrides,
} from '../../request-context';
import type { VersionOverrides } from '../../request-context';
import { getRequestContextInputValues } from '../../request-context/input-source';
import { jsonSchemaValidatorLoading, jsonSchemaValidatorReady } from '../../schema';
import { assertObservationalMemorySourceWriteGuardSupported } from '../../storage';
import type { EmptyThreadRollbackCondition, MemoryStorage } from '../../storage';
import type { RunFence } from '../../storage/run-fencing';
import { getToolDefinitionsForTracing } from '../../stream/aisdk/v5/compat/prepare-tools';
import { sendsNativeResponseFormat, structuredOutputSourceDecision } from '../../stream/aisdk/v5/execute';
import { getSemanticJsonSchema } from '../../stream/base/schema';
import { resolveRunToolPayloadTransform } from '../../tools/payload-transform';
import type { CoreTool, ToolHooks, ToolPayloadTransformPolicy } from '../../tools/types';
import type { DynamicArgument } from '../../types';
import { boundedStringify } from '../../utils';
import { warnUnsharedAgentSignals } from '../../workflows/evented/setup-warning';
import type { Workspace } from '../../workspace';
import type { Agent } from '../agent';
import type { AgentDefaultOptions, AgentExecutionOptions, DelegationConfig } from '../agent.types';
import type { ResolvedAgentMemory } from '../execution-memory';
import { addSystemMessage } from '../helpers';
import { getMcpServerGuidance } from '../mcp-guidance';
import { assertThreadOwnedByResource } from '../memory-thread-ownership';
import { mergeAgentExecutionOptions, omitLogicalMessageIdentity } from '../merge-execution-options';
import { MessageList } from '../message-list';
import type { MastraDBMessage, MessageListInput } from '../message-list';
import { modelSpanAttributes } from '../model-span-attributes';
import { openAgentRunSpan } from '../run-span';
import type { AgentRunSpanSource } from '../run-span';
import { SaveQueueManager } from '../save-queue';
import { applyResolvedAgentScopes, getRunAgentScopes, incomingAgentScopes, resolveAgentScopes } from '../scopes';
import type { AgentSignalInput, CreatedAgentSignal } from '../signals';
import { mastraDBMessageToSignal, signalSpanAttributes } from '../signals';
import { pendingSignalsStoreOf } from '../stored-signals';
import type { ThreadSignalsStore } from '../stored-signals';
import { ON_BEFORE_TOOL_EXECUTION_KEY, TOOL_PERMISSION_POLICY_KEY } from '../tool-permission-prefilter';
import {
  clearToolSurfaceFence,
  createToolSurfaceFence,
  materializeToolSurfaceFence,
  readToolSurfaceFence,
} from '../tool-surface-fence';
import { TripWire } from '../trip-wire';
import type {
  AgentInstructions,
  AgentMethodType,
  AgentModelManagerConfig,
  GoalConfig,
  ModelFallbackSettings,
  ToolsetsInput,
  ToolsInput,
} from '../types';
import { withoutApprovalMetadata } from '../utils';
import {
  applyClientToolModelOutput,
  fireClientToolOutputHooks,
} from '../workflows/prepare-stream/client-tool-output-hooks';
import { isExecutionFenceError, supportsRunFencing } from './execution-fence';
import type { ExecutionFence } from './execution-fence';
import { authorizeDurableMemory } from './memory-fga';
import { runInRunFenceScope } from './run-fence-scope';
import { recordRunSavedMessages } from './run-message-refs';
import { setRunScorerInstances } from './run-registry';
import { needsNullToUndefined, toLiveStructuredOutputSchema } from './structured-output-null-transform';
import type { DurableAgenticWorkflowInput, RunRegistryEntry, SerializableStructuredOutput } from './types';
import {
  createRuntimeDependencyFingerprint,
  createWorkflowInput,
  serializeClientTools,
  serializeModelConfig,
  serializeModelSettings,
  serializeToolsetToolNames,
} from './utils/serialize-state';
import { generateDurableThreadTitle } from './workflows/finalize-run';
import { clearRunEnded } from './workflows/shared/background-results';
import { isJsonSafe } from './workflows/shared/schemas';

/**
 * Persist only explicitly allowlisted, non-infrastructure RequestContext
 * entries. Durable snapshots can outlive the process and must never become a
 * credential cache. An allowlisted value that cannot be preserved exactly as
 * bounded JSON fails preparation instead of silently changing recovery
 * semantics.
 */
/** Marks `prepare()` options whose scopes the caller applies itself (a resume rebuilt from storage). */
export const SCOPES_ALREADY_APPLIED = Symbol('mastra.durable.scopesAlreadyApplied');
/** Carries the persisted spans a resume rebuilt from storage reattaches to into `prepare()`. */
export const RESUMED_SPAN_DATA = Symbol('mastra.durable.resumedSpanData');
/** Carries where a resume rebuilt from storage keeps its run's signals, as the run decided when it started. */
export const RESUMED_SIGNALS_STORED = Symbol('mastra.durable.resumedSignalsStored');
/** Carries the original run's runtime binding id when a resume is rebuilt from storage. */
export const RESUMED_RUNTIME_BINDING_ID = Symbol('mastra.durable.resumedRuntimeBindingId');
/** Enforces the PF-1875 cold-resume processor gate on the single processor resolution in `prepare()`. */
export const DISALLOW_PROCESSORS_FOR_COLD_RESUME = Symbol('mastra.durable.disallowProcessorsForColdResume');

const MAX_DURABLE_REQUEST_CONTEXT_KEYS = 100;
const MAX_DURABLE_REQUEST_CONTEXT_KEY_BYTES = 256;
const MAX_DURABLE_REQUEST_CONTEXT_VALUE_BYTES = 8_192;
const MAX_DURABLE_REQUEST_CONTEXT_TOTAL_BYTES = 32_768;
const durableRequestContextEncoder = new TextEncoder();

/**
 * RequestContext allowlists are an application boundary, not permission to
 * turn durable workflow state into a credential store. Reject names that are
 * conventionally used for raw credentials even when the caller explicitly
 * allowlists them. Stable references such as `connectionId` remain valid.
 */
function isCredentialLikeDurableRequestContextKey(key: string): boolean {
  const normalized = key
    .replace(/([a-z0-9])([A-Z])/g, '$1_$2')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '');
  const segments = normalized.split('_').filter(Boolean);
  const segmentSet = new Set(segments);

  if (
    segments.some(segment =>
      [
        'credential',
        'credentials',
        'password',
        'passphrase',
        'secret',
        'secrets',
        'authorization',
        'jwt',
        'cookie',
        'cookies',
      ].includes(segment),
    )
  ) {
    return true;
  }

  if (
    ['apikey', 'privatekey', 'clientsecret', 'auth', 'authentication', 'headers', 'oauth', 'session', 'token'].includes(
      normalized,
    )
  ) {
    return true;
  }

  return (
    (segmentSet.has('api') && segmentSet.has('key')) ||
    (segmentSet.has('access') && segmentSet.has('key')) ||
    (segmentSet.has('private') && segmentSet.has('key')) ||
    (segmentSet.has('client') && segmentSet.has('key')) ||
    (segmentSet.has('session') && segmentSet.has('key')) ||
    (segmentSet.has('service') && segmentSet.has('account') && segmentSet.has('key')) ||
    (segmentSet.has('signing') && segmentSet.has('key')) ||
    (segmentSet.has('encryption') && segmentSet.has('key')) ||
    (segmentSet.has('ssh') && segmentSet.has('key')) ||
    (segmentSet.has('client') && segmentSet.has('secret')) ||
    (segmentSet.has('token') &&
      [
        'access',
        'refresh',
        'auth',
        'authentication',
        'bearer',
        'session',
        'identity',
        'id',
        'oauth',
        'api',
        'csrf',
        'xsrf',
      ].some(segment => segmentSet.has(segment)))
  );
}

export function snapshotDurableRequestContextEntries(
  requestContext: RequestContext | undefined,
  allowedKeys: readonly string[] | undefined,
  onEntryOmitted?: () => void,
): Record<string, unknown> | undefined {
  if (!requestContext) return undefined;
  const hasOmittedUserEntry = (includedKeys?: ReadonlySet<string>): boolean => {
    for (const [key] of requestContext.entries()) {
      if (
        key === 'MastraMemory' ||
        isInfrastructureRequestContextKey(key) ||
        isReservedRequestContextKey(key) ||
        includedKeys?.has(key)
      ) {
        continue;
      }
      return true;
    }
    return false;
  };
  if (!allowedKeys || allowedKeys.length === 0) {
    if (onEntryOmitted && hasOmittedUserEntry()) onEntryOmitted();
    return undefined;
  }
  const uniqueKeys = [...new Set(allowedKeys)];
  if (onEntryOmitted && hasOmittedUserEntry(new Set(uniqueKeys))) onEntryOmitted();
  if (uniqueKeys.length > MAX_DURABLE_REQUEST_CONTEXT_KEYS) {
    throw new MastraError({
      id: 'DURABLE_AGENT_REQUEST_CONTEXT_ALLOWLIST_TOO_LARGE',
      domain: ErrorDomain.AGENT,
      category: ErrorCategory.USER,
      text: `DurableAgent request-context persistence allows at most ${MAX_DURABLE_REQUEST_CONTEXT_KEYS} keys.`,
    });
  }
  const out: Record<string, unknown> = {};
  for (const key of uniqueKeys) {
    // Rebuilt from persisted run state; never snapshot a caller's parent-run
    // memory context even when it appears in the application allowlist.
    if (key === 'MastraMemory') continue;
    if (isInfrastructureRequestContextKey(key)) {
      throw new MastraError({
        id: 'DURABLE_AGENT_REQUEST_CONTEXT_INFRASTRUCTURE_KEY_FORBIDDEN',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent cannot persist infrastructure request-context key "${key}". Persist a non-secret application reference instead.`,
      });
    }
    if (isCredentialLikeDurableRequestContextKey(key)) {
      throw new MastraError({
        id: 'DURABLE_AGENT_REQUEST_CONTEXT_CREDENTIAL_KEY_FORBIDDEN',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent cannot persist credential-like request-context key "${key}". Persist a stable application reference instead.`,
      });
    }
    if (durableRequestContextEncoder.encode(key).byteLength > MAX_DURABLE_REQUEST_CONTEXT_KEY_BYTES) {
      throw new MastraError({
        id: 'DURABLE_AGENT_REQUEST_CONTEXT_KEY_TOO_LARGE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent request-context persistence key "${key.slice(0, 64)}" is too large.`,
      });
    }
    if (!requestContext.has(key)) continue;
    const value = requestContext.get(key);
    try {
      const json = boundedStringify(value);
      if (json === undefined) {
        throw new MastraError({
          id: 'DURABLE_AGENT_REQUEST_CONTEXT_VALUE_NOT_SERIALIZABLE',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `DurableAgent request-context persistence value for "${key}" is not JSON serializable.`,
        });
      }
      if (durableRequestContextEncoder.encode(json).byteLength > MAX_DURABLE_REQUEST_CONTEXT_VALUE_BYTES) {
        throw new MastraError({
          id: 'DURABLE_AGENT_REQUEST_CONTEXT_VALUE_TOO_LARGE',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `DurableAgent request-context persistence value for "${key}" exceeds ${MAX_DURABLE_REQUEST_CONTEXT_VALUE_BYTES} bytes.`,
        });
      }
      out[key] = JSON.parse(json) as unknown;
    } catch (error) {
      if (error instanceof MastraError) throw error;
      throw new MastraError(
        {
          id: 'DURABLE_AGENT_REQUEST_CONTEXT_VALUE_NOT_SERIALIZABLE',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `DurableAgent request-context persistence value for "${key}" is not JSON serializable.`,
        },
        error,
      );
    }
  }
  if (Object.keys(out).length === 0) return undefined;
  if (durableRequestContextEncoder.encode(JSON.stringify(out)).byteLength > MAX_DURABLE_REQUEST_CONTEXT_TOTAL_BYTES) {
    throw new MastraError({
      id: 'DURABLE_AGENT_REQUEST_CONTEXT_SNAPSHOT_TOO_LARGE',
      domain: ErrorDomain.AGENT,
      category: ErrorCategory.USER,
      text: `DurableAgent request-context persistence snapshot exceeds ${MAX_DURABLE_REQUEST_CONTEXT_TOTAL_BYTES} bytes.`,
    });
  }
  return out;
}

/**
 * Mirror of Agent#convertInstructionsToString — used for the AGENT_RUN span
 * `attributes.instructions` field so durable runs publish the same shape as
 * non-durable runs. Kept local to avoid promoting the private method.
 */
function convertInstructionsToString(instructions: AgentInstructions | undefined): string {
  if (!instructions) return '';
  if (typeof instructions === 'string') return instructions;
  if (Array.isArray(instructions)) {
    return instructions
      .map(msg => (typeof msg === 'string' ? msg : typeof msg.content === 'string' ? msg.content : ''))
      .filter(Boolean)
      .join('\n\n');
  }
  return typeof instructions.content === 'string' ? instructions.content : '';
}

/**
 * Extract signal messages already present in the messageList at run start
 * (from persisted history) so they can be echoed as data-signal stream parts
 * on the first LLM step. Mirrors `prepare-memory-step.ts#getInitialSignalEchoes`.
 */
function getInitialSignalEchoes(messageList: MessageList): CreatedAgentSignal[] {
  const inputMessageIds = messageList.makeMessageSourceChecker().input;
  return messageList.get.all
    .db()
    .filter(message => message.role === 'signal' && inputMessageIds.has(message.id))
    .map(mastraDBMessageToSignal);
}

/** The Agent methods that reach the queued signals of the runs on an agent's bus. */
interface SignalBusAgent {
  __getDrainPendingSignals(): (runId: string, scope?: 'pending' | 'pre-run') => CreatedAgentSignal[];
  __getSubscribePendingSignals(): (runId: string, listener: () => void) => () => void;
  __getEnqueuePendingSignal(): (
    target: { runId: string; resourceId?: string; threadId?: string },
    signalInput: AgentSignalInput,
  ) => Promise<CreatedAgentSignal>;
}

/**
 * Interface for the Agent methods needed during durable preparation.
 * This provides proper typing for the public Agent methods we call.
 */
interface DurablePreparationAgent extends SignalBusAgent {
  __openPreparationScope?(requestContext: RequestContext): () => void;
  __pausePreparationScope?(requestContext: RequestContext): () => void;
  listTools: Agent['listTools'];
  id: string;
  name?: string;
  maxRetries?: number;
  requestContextSchema?: StandardSchemaWithJSON<unknown>;
  getDefaultOptions(opts: { requestContext: RequestContext }): AgentDefaultOptions | Promise<AgentDefaultOptions>;
  getScopes?(opts: { requestContext: RequestContext; scopes?: string[] }): Promise<string[]>;
  getInstructions(opts: { requestContext: RequestContext }): AgentInstructions | Promise<AgentInstructions>;
  getModel(opts: { requestContext: RequestContext }): MastraLanguageModel | Promise<MastraLanguageModel>;
  getModelList(requestContext: RequestContext): Promise<AgentModelManagerConfig[] | null>;
  /** Fork: one selection snapshot; disabled fallbacks are never resolved. */
  __resolveExecutionModels(opts: { requestContext: RequestContext }): Promise<{
    model: MastraLanguageModel;
    modelList: AgentModelManagerConfig[] | null;
  }>;
  /** Upstream: resolves a per-call `model` override (`stream(msgs, { model })`). */
  __getModelAndModelList(opts: { requestContext: RequestContext; model?: unknown }): Promise<{
    model: MastraLanguageModel;
    modelList: AgentModelManagerConfig[] | null;
    fallbackTimeouts: Array<ModelFallbackSettings['timeout'] | undefined>;
  }>;
  getMemory(opts: { requestContext: RequestContext }): Promise<MastraMemory | undefined>;
  getWorkspace(opts: { requestContext: RequestContext }): Promise<Workspace | undefined>;
  listScorers(opts: {
    requestContext: RequestContext;
  }): Promise<Record<string, { scorer: unknown; sampling?: unknown }> | undefined>;
  getToolsForExecution(opts: {
    resolvedAgentTools?: ToolsInput;
    tracingContext?: TracingContext;
    toolsets?: ToolsetsInput;
    toolsetsMode?: AgentExecutionOptions['toolsetsMode'];
    clientTools?: ToolsInput;
    threadId?: string;
    resourceId?: string;
    runId?: string;
    requestContext?: RequestContext;
    memoryConfig?: MemoryConfig;
    autoResumeSuspendedTools?: boolean;
    agentId?: string;
    agentName?: string;
    hooks?: ToolHooks;
    delegation?: DelegationConfig;
    methodType?: AgentMethodType;
    _toolSurfaceFenceOwnerId?: string;
    resolvedDefaultOptions?: AgentExecutionOptions<any>;
    resolvedMemory?: ResolvedAgentMemory;
    resolvedModel?: MastraLanguageModel;
    resolvedInputProcessors?: InputProcessorOrWorkflow[];
    processorMessages?: MastraDBMessage[];
    backgroundTaskEnabled?: boolean;
    backgroundTaskPolicy?: AgentExecutionOptions<any>['backgroundTaskPolicy'];
    model?: MastraLanguageModel;
  }): Promise<Record<string, CoreTool>>;
  listInputProcessors(
    requestContext?: RequestContext,
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<InputProcessorOrWorkflow[]>;
  listOutputProcessors(
    requestContext?: RequestContext,
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<OutputProcessorOrWorkflow[]>;
  __resolveRunErrorProcessors(
    requestContext: RequestContext,
    overrides?: ErrorProcessorOrWorkflow[],
    resolvedMemory?: ResolvedAgentMemory,
  ): Promise<{
    errorProcessors: ErrorProcessorOrWorkflow[];
    hasConfiguredErrorProcessors: boolean;
    hasNonDefaultErrorProcessors?: boolean;
  }>;
  getBackgroundTasksConfig(): AgentBackgroundConfig | undefined;
  __assertAgentResumePreflight(options: {
    requestContext?: RequestContext;
    memory?: AgentExecutionOptions<any>['memory'];
    runId?: string;
    agentId?: string;
    agentName?: string;
    actor?: AgentExecutionOptions<any>['actor'];
  }): Promise<void>;
  getToolPayloadTransform?(): ToolPayloadTransformPolicy | undefined;
  __getGoalConfig(): GoalConfig | undefined;
  __hasFixedMemory(): boolean;
  __getMaxRetriesConfigured?(): boolean;
  __getMaxProcessorRetries?(): number | undefined;
  __listLLMRequestProcessors(
    requestContext?: RequestContext,
    errorProcessorOverrides?: ErrorProcessorOrWorkflow[],
  ): Promise<LLMRequestProcessorOrWorkflow[]>;
  /**
   * Resolves the run's whole processor surface once (fork single-resolution
   * boundary). Error processors follow upstream semantics: call-time overrides
   * replace the configured list including the framework defaults, memory
   * error processors are appended, and `hasConfiguredErrorProcessors` excludes
   * framework defaults. `llmRequestInputProcessors` includes the resolved
   * error-phase processors (upstream #26029).
   */
  __resolveExecutionProcessors(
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
    hasConfiguredErrorProcessors: boolean;
    hasNonDefaultErrorProcessors?: boolean;
  }>;
}

/**
 * Result from the preparation phase
 */
export interface PreparationResult<_OUTPUT = undefined> {
  /** Unique run identifier */
  runId: string;
  /** Message ID for this generation */
  messageId: string;
  /** Serialized workflow input */
  workflowInput: DurableAgenticWorkflowInput;
  /** Non-serializable state for the run registry */
  registryEntry: RunRegistryEntry;
  /** MessageList for callback access */
  messageList: MessageList;
  /** Thread ID if using memory */
  threadId?: string;
  /** Resource ID if using memory */
  resourceId?: string;
  /** The memory options the run executes with, naming its thread and resource. */
  memoryOptions?: AgentExecutionOptions<any>['memory'];
  /** The agent defaults this run was prepared with. Callbacks on them apply to the call that starts the run. */
  defaultOptions?: AgentExecutionOptions<_OUTPUT>;
}

/** The thread and memory options a run executes with, from the call and the agent defaults. */
export interface PreparationThreadTarget {
  runId: string;
  threadId?: string;
  resourceId?: string;
  memory: AgentExecutionOptions<any>['memory'];
  requestContext: RequestContext;
}

/**
 * Options for preparation phase
 */
export interface PreparationOptions<OUTPUT = undefined> {
  /** The agent instance (wrapped agent — used for config resolution: tools, model, instructions, memory) */
  agent: Agent<string, any, OUTPUT>;
  /** User messages to process */
  messages: MessageListInput;
  /** Execution options */
  options?: AgentExecutionOptions<OUTPUT>;
  /**
   * Defaults already resolved by an enclosing execution boundary. Internal
   * callers use this to keep dynamic defaults single-resolution.
   */
  resolvedDefaultOptions?: AgentExecutionOptions<OUTPUT>;
  /** Whether execution options already include the agent defaults. */
  optionsAreResolved?: boolean;
  /** Memory already resolved by an enclosing execution boundary. */
  resolvedMemory?: ResolvedAgentMemory;
  /** Explicit non-secret application keys that may cross the durable boundary. */
  durableRequestContextKeys?: readonly string[];
  /**
   * Whether agent scopes were already applied to `options` (DurableAgent does this itself).
   * When false, preparation resolves scopes so wrappers that call it directly honor them.
   */
  scopesResolved?: boolean;
  /**
   * Scopes the caller passed. When the property is absent, `options.scopes`; set it (even to
   * undefined) when `options` already include the agent defaults, so the Agent's own
   * `defaultOptions.scopes` are not treated as caller input.
   */
  callScopes?: string[];
  /** Run ID (will be generated if not provided) */
  runId?: string;
  /** Request context */
  requestContext?: RequestContext;
  /** Logger */
  logger?: IMastraLogger;
  /** Mastra instance (for version overrides, background tasks, etc.) */
  mastra?: Mastra;
  /** Method type */
  methodType?: AgentMethodType;
  /**
   * The public-facing agent ID (the DurableAgent wrapper's ID).
   * Used for spans, background tasks, scorers, and all identification visible to Studio.
   * Falls back to `agent.id` if not provided.
   */
  durableAgentId?: string;
  /**
   * The public-facing agent name (the DurableAgent wrapper's name).
   * Used for spans, background tasks, scorers, and all identification visible to Studio.
   * Falls back to `agent.name` if not provided.
   */
  durableAgentName?: string;
  /**
   * The agent whose bus holds the run's thread record, where its queued signals wait: the
   * DurableAgent wrapper, whose bus the wrapped agent doesn't know when neither was given one.
   * Falls back to `agent` if not provided.
   */
  signalAgent?: SignalBusAgent;
  /** Whether the run holds its thread and keeps the signals sent to it in memory storage. */
  signalsStored?: boolean;
  /**
   * Takes the thread for a run that starts once it is prepared, and answers `signalsStored` for it. Called once the
   * thread and memory options the run executes with are final, and before the run reads or writes anything.
   */
  reserveThread?: (target: PreparationThreadTarget) => Promise<{ signalsStored: boolean }>;
  /** Hold the reservation during a marker write or rollback. An undefined return means ownership was lost. */
  beginPreparationWrite?: () => (() => void) | undefined;
  /** Registers an exact-owner cleanup that runs immediately if preparation is aborted before release. */
  onPreparationAbortCleanup?: (cleanup: () => Promise<void>) => void;
  /**
   * Runs right before `openRunSignalsStore` writes `setSignalRun` on the exact resolved
   * memory store so the caller raises the execution's memory fence against that exact store
   * instance before opening the marker (no second lookup, no swallowed resolution errors).
   */
  beforeSetSignalRun?: (store: MemoryStorage) => Promise<void>;
  /**
   * Execution fence for this starting run. Captured by preparation abort/failure cleanup so
   * a delayed `closeSignalRun` outliving its lease carries A's exact RunFence and is rejected
   * atomically by storage if a successor execution has already raised the memory fence.
   */
  executionFence?: ExecutionFence;
  /** Whether the run was aborted while it was prepared. It then never becomes the run its thread's signals go to. */
  isAborted?: () => boolean;
  resumedSignalsStored?: boolean;
  resumedRuntimeBindingId?: string;
  disallowProcessorsForColdResume?: boolean;
  resumedSpanData?: { agentSpanData?: unknown; modelSpanData?: unknown };
  onRequestContextEntryOmitted?: () => void;
}

/** Completed authorization/version boundary for the preparation phase. */
interface PreparationPreflightResult {
  runId: string;
  requestContext: RequestContext;
  mergedVersions?: VersionOverrides;
}

/** @internal Runs the durable request-context/FGA boundary without resolving runtime dependencies. */
async function preflightDurableExecution<OUTPUT = undefined>(
  options: PreparationOptions<OUTPUT>,
): Promise<PreparationPreflightResult> {
  const {
    agent,
    options: execOptions,
    runId: providedRunId,
    requestContext: providedRequestContext,
    durableAgentId,
    durableAgentName,
    logger,
    mastra,
  } = options;

  validateMaxSteps(execOptions?.maxSteps, logger);
  validateRecoveryMaxSteps(execOptions?.recoveryMaxSteps, logger);
  if (providedRunId !== undefined && providedRunId.trim().length === 0) {
    throw new Error('DurableAgent runId must be a non-empty string.');
  }
  const runId = providedRunId ?? crypto.randomUUID();
  const requestContext = providedRequestContext ?? new RequestContext();
  const requestVersions = requestContext.get(MASTRA_VERSIONS_KEY) as VersionOverrides | undefined;
  let effectiveVersions = mergeVersionOverrides(mastra?.getVersionOverrides?.(), requestVersions);
  if ((execOptions as any)?.versions) {
    effectiveVersions = mergeVersionOverrides(effectiveVersions, (execOptions as any).versions);
  }
  const mergedVersions = effectiveVersions ? structuredClone(effectiveVersions) : undefined;
  if (mergedVersions) {
    requestContext.set(MASTRA_VERSIONS_KEY, structuredClone(mergedVersions));
  }

  const typedAgent = agent as unknown as DurablePreparationAgent;
  await typedAgent.__assertAgentResumePreflight({
    requestContext,
    memory: execOptions?.memory,
    runId,
    agentId: durableAgentId ?? agent.id,
    agentName: durableAgentName ?? agent.name,
    actor: execOptions?.actor,
  });

  return { runId, requestContext, mergedVersions };
}

/**
 * Prepare for durable agent execution.
 *
 * This function performs the non-durable preparation phase:
 * 1. Generates run ID and message ID
 * 2. Resolves thread/memory context
 * 3. Creates MessageList with instructions and messages
 * 4. Converts tools to CoreTool format
 * 5. Gets the model configuration
 * 6. Creates serialized workflow input
 * 7. Creates run registry entry for non-serializable state
 *
 * The result includes both the serialized workflow input (for the durable
 * workflow) and the run registry entry (for non-serializable state).
 */
export async function prepareForDurableExecution<OUTPUT = undefined>(
  options: PreparationOptions<OUTPUT>,
): Promise<PreparationResult<OUTPUT>> {
  // While this scope is open, resolver calls below reuse an earlier result while the request
  // context is unchanged (see `Agent.__openPreparationScope`).
  let closeScope: (() => void) | undefined;
  try {
    return await prepareInScope(options, requestContext => {
      closeScope = (options.agent as unknown as DurablePreparationAgent).__openPreparationScope?.(requestContext);
    });
  } finally {
    closeScope?.();
  }
}

/**
 * Run a memory-storage signal mutation carrying the originating execution's exact `RunFence`,
 * even if `executionFence` has already settled/disarmed (e.g. a delayed preparation opening or
 * abort cleanup that outlives its lease). Storage atomically rejects stale mutations via
 * `RunFenceConflictError` if a successor execution has already raised the memory fence.
 */
function runWithCapturedExecutionFence<T>(
  store: MemoryStorage,
  executionFence: ExecutionFence | undefined,
  fn: () => Promise<T>,
): Promise<T> {
  if (!executionFence || executionFence.generation === undefined) return fn();
  const capturedFence: RunFence = {
    runId: executionFence.runId,
    generation: executionFence.generation,
    ownerId: executionFence.executionId,
  };
  return runInRunFenceScope(
    {
      fenceFor: candidate => (candidate === store ? capturedFence : undefined),
      onConflict: fence => executionFence.onConflict(fence),
    },
    fn,
  );
}

/**
 * Where a run that takes its thread keeps the signals sent to it: the storage of its memory, once the run is named the
 * one the thread's signals go to. `undefined` when that storage keeps none, or for a read-only run, which leaves the
 * thread's signals alone; they then stay in the thread runtime's queues.
 */
export async function openRunSignalsStore(run: {
  runId: string;
  threadId?: string;
  resourceId?: string;
  memory?: MastraMemory;
  memoryOptions: AgentExecutionOptions<any>['memory'];
  beginPreparationWrite?: () => (() => void) | undefined;
  onPreparationAbortCleanup?: (cleanup: () => Promise<void>) => void;
  beforeSetSignalRun?: (store: MemoryStorage) => Promise<void>;
  executionFence?: ExecutionFence;
  isAborted?: () => boolean;
  logger?: IMastraLogger;
  mastra?: Mastra;
}): Promise<ThreadSignalsStore | undefined> {
  const { runId, threadId, resourceId, memory, mastra } = run;
  if (run.memoryOptions?.options?.readOnly) return undefined;
  const hasThread = memory && threadId && resourceId;
  const store = hasThread ? await pendingSignalsStoreOf(memory) : undefined;
  let opened: ThreadSignalsStore | undefined;
  if (store) {
    // Resolution can outlast an abort. Raise the memory fence on this exact resolved store BEFORE
    // writing `setSignalRun`, and hold the reservation around the marker write and its cleanup.
    if (run.isAborted?.()) return undefined;
    await run.beforeSetSignalRun?.(store);
    if (run.isAborted?.()) return undefined;
    const finishOpening = run.beginPreparationWrite?.();
    if (run.beginPreparationWrite && !finishOpening) {
      throw new Error(`Agent thread run id "${runId}" lost its reservation before opening the signal store`);
    }
    try {
      await runWithCapturedExecutionFence(store, run.executionFence, () =>
        store.setSignalRun({ threadId: threadId!, runId }),
      );
      opened = { store, threadId: threadId!, resourceId: resourceId! };
      let markerClosed = false;
      const closeMarker = () => {
        if (markerClosed) return Promise.resolve();
        markerClosed = true;
        return closeUnstartedSignalRun(opened, runId, run.logger, run.executionFence);
      };
      if (run.isAborted?.()) {
        await closeMarker();
        return undefined;
      }
      run.onPreparationAbortCleanup?.(closeMarker);
    } finally {
      finishOpening?.();
    }
  }
  if (mastra && !store?.pendingSignalsSharedAcrossProcesses) {
    warnUnsharedAgentSignals(
      mastra,
      store ? 'unshared-memory-storage' : hasThread ? 'unsupported-memory-storage' : 'no-memory-thread',
    );
  }
  return opened;
}

/**
 * Stop naming a run that never started the one its thread's signals go to. Only this run is unnamed: a later run that
 * took the thread stays. Best effort, as the thread's next run replaces it anyway.
 */
export async function closeUnstartedSignalRun(
  signalsStore: ThreadSignalsStore | undefined,
  runId: string,
  logger?: IMastraLogger,
  executionFence?: ExecutionFence,
): Promise<void> {
  if (!signalsStore) return;
  try {
    await runWithCapturedExecutionFence(signalsStore.store, executionFence, () =>
      signalsStore.store.closeSignalRun({ threadId: signalsStore.threadId, runId, consumedIds: [] }),
    );
  } catch (error) {
    logger?.warn?.('A run that never started stays the signal run of its thread until the next run', { runId, error });
  }
}

/**
 * The body of `prepareForDurableExecution`. Calls `openScope` once, as soon as the request
 * context every resolver receives is final.
 */
async function prepareInScope<OUTPUT>(
  options: PreparationOptions<OUTPUT>,
  openScope: (requestContext: RequestContext) => void,
): Promise<PreparationResult<OUTPUT>> {
  const {
    agent,
    messages,
    options: rawExecOptions,
    optionsAreResolved = false,
    scopesResolved = false,
    resumedSpanData,
    resumedSignalsStored,
    requestContext: providedRequestContext,
    logger,
    mastra,
    methodType = 'stream',
    durableAgentId,
    durableAgentName,
  } = options;

  // Public-facing identity: use the durable wrapper's ID/name for all
  // external-facing identification (spans, background tasks, scorers, Studio).
  // Fall back to the wrapped agent's ID/name when called outside the durable wrapper.
  const publicAgentId = durableAgentId ?? agent.id;
  const publicAgentName = durableAgentName ?? agent.name ?? agent.id;

  const typedAgent = agent as unknown as DurablePreparationAgent;
  const signalAgent: SignalBusAgent = options.signalAgent ?? typedAgent;
  // 2. Get request context
  let requestContext = providedRequestContext ?? new RequestContext();

  // 2a. Merge the wrapped agent's defaultOptions under the per-request options,
  // mirroring the non-durable Agent.stream()/generate() paths. Without this the
  // agent's configured defaults (maxSteps, providerOptions, etc.) are silently
  // dropped and durable runs fall back to DurableAgentDefaults.MAX_STEPS.
  // Dynamic defaults resolve exactly once per run: the pre-resolved lane must
  // reuse the caller-provided snapshot and never re-invoke getDefaultOptions.
  const resolvedDefaultOptions = optionsAreResolved
    ? options.resolvedDefaultOptions
    : (options.resolvedDefaultOptions ?? (await typedAgent.getDefaultOptions({ requestContext })));
  const defaultOptions = resolvedDefaultOptions
    ? (omitLogicalMessageIdentity(resolvedDefaultOptions as Record<string, any>) as AgentExecutionOptions<OUTPUT>)
    : undefined;
  let execOptions: AgentExecutionOptions<OUTPUT> = optionsAreResolved
    ? (rawExecOptions ?? ({} as AgentExecutionOptions<OUTPUT>))
    : (mergeAgentExecutionOptions(
        withDefaultToolCallConcurrencyLimit(defaultOptions ?? {}, rawExecOptions) as Record<string, any>,
        (rawExecOptions ?? {}) as Record<string, any>,
      ) as AgentExecutionOptions<OUTPUT>);
  // Actor is a per-call trust signal: an explicit value replaces the default
  // actor as a whole rather than field-merging with it (a default's
  // sourceWorkflow must never tag a caller-supplied actor).
  if (!optionsAreResolved && rawExecOptions?.actor !== undefined) {
    execOptions.actor = rawExecOptions.actor;
  }
  // An explicit context wins. Otherwise the context supplied by dynamic
  // defaults is the execution context and must drive preflight, dependency
  // resolution, and cold-recovery persistence rather than the empty bootstrap
  // context used to resolve those defaults.
  requestContext = providedRequestContext ?? execOptions.requestContext ?? requestContext;
  execOptions.requestContext = requestContext;

  // 2b. Validate the request context against the agent's requestContextSchema,
  // using the effective context (a dynamic-default context replaces the empty
  // bootstrap one — fork contract),
  // mirroring Agent.stream()/generate(). Without this, schema violations are
  // silently ignored on the durable path.
  if (typedAgent.requestContextSchema) {
    if (jsonSchemaValidatorLoading()) await jsonSchemaValidatorReady();
    const contextValues = getRequestContextInputValues(requestContext);
    const validation = await typedAgent.requestContextSchema['~standard'].validate(contextValues);

    if (validation.issues) {
      const errorMessages = validation.issues
        .map(e => {
          const pathStr = e.path?.map((p: any) => (typeof p === 'object' ? p.key : p)).join('.');
          return `- ${pathStr}: ${e.message}`;
        })
        .join('\n');
      throw new MastraError({
        id: 'AGENT_REQUEST_CONTEXT_VALIDATION_FAILED',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `Request context validation failed for agent '${publicAgentId}':\n${errorMessages}`,
        details: {
          agentId: publicAgentId,
          agentName: publicAgentName,
        },
      });
    }
  }

  // An explicit `callScopes`, even undefined, means `options` already carry the Agent defaults.
  const callScopes = 'callScopes' in options ? options.callScopes : rawExecOptions?.scopes;

  // 2a'. Resolve agent scopes for callers that did not (upstream #26593).
  // Durable runs read identity from `memory` only, so nothing changes without scopes.
  if (!scopesResolved) {
    const defaultScopes = optionsAreResolved ? [] : (defaultOptions?.scopes ?? []);
    const incoming = incomingAgentScopes({ requestContext, callScopes, defaultScopes, mastra });
    const agentScopes = typedAgent.getScopes
      ? await typedAgent.getScopes({ requestContext, scopes: incoming })
      : incoming;
    if (agentScopes.length || callScopes?.length || requestContext.has(MASTRA_SCOPES_KEY)) {
      const resolved = resolveAgentScopes({
        requestContext,
        agentScopes,
        incomingScopes: incoming,
        callScopes,
        memory: execOptions.memory,
        mastra,
      });
      execOptions = applyResolvedAgentScopes({ ...execOptions, requestContext }, resolved, requestContext);
      requestContext = execOptions.requestContext ?? requestContext;
      execOptions.requestContext = requestContext;
    }
  }

  validateModelTimeoutSettings(execOptions.modelSettings?.timeout);

  if (execOptions.eagerToolExecution) {
    throw new Error('eagerToolExecution is not supported by durable agents');
  }

  // Snapshot the effective external context before preparation adds internal
  // version or memory keys. Dynamic-default context is part of the execution
  // contract and must survive cold recovery just like caller context.
  let requestContextEntriesSnapshot = snapshotDurableRequestContextEntries(
    requestContext,
    options.durableRequestContextKeys,
  );
  const requiredRequestContextCapabilities = requestContext.has(MASTRA_AUTH_TOKEN_KEY)
    ? { authToken: true as const }
    : undefined;
  // 3. Authorization and version overrides (Mastra defaults < requestContext <
  // call-site) are merged by the preflight boundary.
  const preflight = await preflightDurableExecution({
    ...options,
    options: execOptions,
    requestContext,
    durableAgentId: publicAgentId,
    durableAgentName: publicAgentName,
  });
  const { runId, mergedVersions } = preflight;
  // 4. Resolve the run's thread, and take it before anything else of the run happens.
  const requestedThread =
    typeof execOptions?.memory?.thread === 'string'
      ? { id: execOptions.memory.thread }
      : execOptions?.memory?.thread
        ? withoutApprovalMetadata(execOptions.memory.thread)
        : undefined;
  const contextThreadId = requestContext.get(MASTRA_THREAD_ID_KEY);
  const contextResourceId = requestContext.get(MASTRA_RESOURCE_ID_KEY);
  const hasFga = Boolean(mastra?.getServer()?.fga);
  if (hasFga && requestedThread?.id && typeof contextThreadId !== 'string') {
    throw new Error('DurableAgent requires a verified request-context thread id when FGA is enabled.');
  }
  const threadId = typeof contextThreadId === 'string' ? contextThreadId : requestedThread?.id;
  const resourceId = typeof contextResourceId === 'string' ? contextResourceId : execOptions?.memory?.resource;
  const thread = requestedThread
    ? {
        ...requestedThread,
        id: threadId ?? requestedThread.id,
      }
    : threadId
      ? { id: threadId }
      : undefined;
  const memoryOptions = threadId
    ? { ...execOptions.memory, thread: threadId, ...(resourceId ? { resource: resourceId } : {}) }
    : execOptions.memory;
  const signalsStoredOption = options.reserveThread
    ? (await options.reserveThread({ runId, threadId, resourceId, memory: memoryOptions, requestContext }))
        .signalsStored
    : (options.signalsStored ?? false);
  openScope(requestContext);
  clearRunEnded(runId, mastra);
  const messageId = crypto.randomUUID();
  const runtimeBindingId = options.resumedRuntimeBindingId ?? crypto.randomUUID();

  // Resolve and validate the complete model selection before durable preparation
  // can persist a thread or run user-defined processors, tools, or hooks
  // (upstream), but only after the preflight above admitted the call (fork):
  // tenant-scoped model factories never run for an unauthorized caller. One
  // selection snapshot serves the whole run; disabled fallbacks are never
  // resolved. A per-call `model` override resolves through the upstream path.
  const modelOverride = (execOptions as { model?: DynamicArgument<MastraModelConfig> }).model;
  const resolveModels = async (): Promise<
    | Awaited<ReturnType<typeof typedAgent.__getModelAndModelList>>
    | Awaited<ReturnType<typeof typedAgent.__resolveExecutionModels>>
  > => {
    if (modelOverride) {
      const overrideModels = await typedAgent.__getModelAndModelList({ requestContext, model: modelOverride });
      if (!overrideModels.model) throw new Error('Agent model not available');
      for (const timeout of overrideModels.fallbackTimeouts) validateModelTimeoutSettings(timeout);
      return overrideModels;
    }
    const executionModels = await typedAgent.__resolveExecutionModels({ requestContext });
    if (!executionModels.model) throw new Error('Agent model not available');
    for (const modelConfig of executionModels.modelList ?? []) {
      validateModelTimeoutSettings(modelConfig.modelSettings?.timeout);
    }
    return executionModels;
  };
  let threadObject: StorageThreadType | undefined;
  let threadExists = false;
  let processorMemory: MastraMemory | undefined;
  let createdThreadDuringPreparation = false;
  let createdThreadRollbackCondition: EmptyThreadRollbackCondition | undefined;
  let openedSignalsStore: ThreadSignalsStore | undefined;
  const inheritedMastraMemory = requestContext.get('MastraMemory');
  let agentSpan: RunRegistryEntry['agentSpan'];
  let toolSurfaceFenceOwnerId: string | undefined;

  const memoryConfig = execOptions?.memory?.options;
  // Upstream #26092: internal memory reads/writes are FGA-authorized for the
  // run's thread. Checks are memoized per permission and parked on the
  // registry so durable steps reuse the same decisions.
  const memoryAuthorizationChecks = new Map<MastraFGAPermissionInput, Promise<void>>();
  const authorizeMemory = (permission: MastraFGAPermissionInput) =>
    authorizeDurableMemory(memoryAuthorizationChecks, {
      mastra,
      user: requestContext.get('user'),
      threadId: threadId!,
      resourceId,
      agentId: publicAgentId,
      requestContext,
      permission,
      actor: execOptions?.actor,
    });
  const resolveMemoryAndThread = async (after: Promise<unknown>) => {
    await after;
    const memory = options.resolvedMemory
      ? options.resolvedMemory.value
      : await typedAgent.getMemory({ requestContext });
    // Native OM source fencing is configured on the Memory instance. Validate any
    // per-execution override before preparing the guard or reading the thread.
    if (memory && memoryConfig?.observationalMemory !== undefined) {
      memory.getMergedThreadConfig(memoryConfig);
    }
    if (!memory || !threadId || !resourceId) return { memory };
    // Authorize the run's memory read before any thread or OM record lookup.
    await authorizeMemory(MastraFGAPermissions.MEMORY_READ);
    const existingThread = await memory.getThreadById({ threadId });
    if (existingThread) {
      assertThreadOwnedByResource({ thread: existingThread, resourceId, agentName: publicAgentName });
    }
    return { memory, existingThread };
  };
  // The workspace and the memory wait for the model and the instructions because a request-context
  // key they write may select them. Nothing is written until the whole group succeeded (upstream #32447).
  const modelResolution = resolveModels();
  const instructionsResolution = (async () =>
    execOptions?.instructions || (await typedAgent.getInstructions({ requestContext })))();
  const configured = Promise.all([modelResolution, instructionsResolution]);
  const [resolvedModels, instructions, { workspace, workspaceInstructions }, memoryResolution] = await settleInOrder([
    modelResolution,
    instructionsResolution,
    resolveWorkspaceAndInstructions(configured, typedAgent, requestContext),
    resolveMemoryAndThread(configured),
  ]);

  // 5. Create MessageList
  const messageList = new MessageList({
    threadId,
    resourceId,
    observationalMemorySourceWriteGuard: execOptions.observationalMemorySourceWriteGuard,
    logicalMessageIdentity: execOptions?.logicalMessageIdentity,
  });

  // Add agent instructions. Per-call `options.instructions` overrides the
  // agent's default instructions to mirror non-durable Agent.stream() behavior.
  messageList.reserveSystemSlot('mcp-guidance');
  if (instructions) {
    if (typeof instructions === 'string') {
      messageList.addSystem(instructions);
    } else if (Array.isArray(instructions)) {
      for (const inst of instructions) {
        messageList.addSystem(inst);
      }
    } else {
      messageList.addSystem(instructions);
    }
  }
  if (workspaceInstructions) {
    messageList.addSystem({ role: 'system', content: workspaceInstructions });
  }

  // Add context messages if provided
  if (execOptions?.context) {
    messageList.add(execOptions.context, 'context');
  }

  // Per-call `options.system` is appended as an additional system message after
  // context. Mirrors the non-durable Agent.stream() prepare-memory-step path.
  addSystemMessage(messageList, execOptions?.system, 'user-provided');

  // Add user messages
  messageList.add(messages, 'input');

  // 6. Establish the memory/thread context BEFORE resolving input processors.
  //
  // Memory.getInputProcessors() decides whether to add the working-memory
  // injector by reading requestContext.get('MastraMemory')?.memoryConfig. When
  // working memory is disabled in the constructor and enabled per-request (the
  // documented setup), that runtime config is the only signal that turns the
  // injector on. If we resolve processors before setting MastraMemory, the
  // per-request config is invisible, the chain falls back to the constructor
  // config, and the injector is silently omitted — so stored working memory is
  // saved by the update-working-memory tool but never read back into the prompt.
  // Setting the context first keeps read (inject) and write (tool) in sync.
  try {
    const { memory } = memoryResolution;
    // Tracked so a failed replacement-mode preparation below can roll back a
    // thread this preparation created (never a pre-existing one).
    processorMemory = memory;
    let existingThread = memoryResolution.existingThread;
    // A resumed execution already carries its original source-write fence; a fresh one captures its
    // fence here and reuses it for thread creation. Capturing can create the OM record, so it waits
    // until the whole group succeeded.
    let observationalMemorySourceWriteGuard = execOptions.observationalMemorySourceWriteGuard;
    if (!observationalMemorySourceWriteGuard && memory && threadId) {
      observationalMemorySourceWriteGuard = await memory.prepareObservationalMemorySourceWriteGuard(
        threadId,
        resourceId,
      );
      // The fence only covers what is read after it: a thread deleted since the group read it must
      // not be used under a fence captured after the deletion.
      if (observationalMemorySourceWriteGuard) existingThread = undefined;
    }
    if (observationalMemorySourceWriteGuard && memory) {
      assertObservationalMemorySourceWriteGuardSupported(await memory.storage.getStore('memory'));
    }
    if (observationalMemorySourceWriteGuard && !execOptions.observationalMemorySourceWriteGuard) {
      messageList.setObservationalMemorySourceWriteGuard(observationalMemorySourceWriteGuard);
      execOptions.observationalMemorySourceWriteGuard = observationalMemorySourceWriteGuard;
    }
    if (memory && threadId && resourceId) {
      // Raise the memory run fence BEFORE reading or creating the thread so a live successor
      // cannot observe a thread created by an older generation before fencing out its rollback.
      const prepMemoryStore = await memory.storage?.getStore?.('memory');
      if (options.executionFence?.generation !== undefined && prepMemoryStore) {
        if (options.beforeSetSignalRun) {
          await options.beforeSetSignalRun(prepMemoryStore);
        } else {
          await options.executionFence.coverMemory(prepMemoryStore);
        }
        // Discard any pre-fence thread lookup: an older generation's rollback could have deleted
        // the thread between `resolveMemoryAndThread` and raising this generation's memory fence.
        existingThread = undefined;
      }
      // Another writer may have created (or rolled back) the thread while the group resolved, so
      // read it post-fence before deciding whether to create it.
      existingThread ??= (await memory.getThreadById({ threadId })) ?? undefined;
      if (existingThread) {
        assertThreadOwnedByResource({ thread: existingThread, resourceId, agentName: publicAgentName });
        threadObject = existingThread;
      } else {
        await authorizeMemory(MastraFGAPermissions.MEMORY_WRITE);
        const creationReceipt = { created: false };
        const createThreadCall = () =>
          memory.createThread({
            threadId,
            metadata: thread?.metadata,
            title: thread?.title,
            memoryConfig,
            resourceId,
            saveThread: true,
            observationalMemorySourceWriteGuard,
            ifNotExists: true,
            creationReceipt,
          });
        threadObject =
          prepMemoryStore && options.executionFence
            ? await runWithCapturedExecutionFence(prepMemoryStore, options.executionFence, createThreadCall)
            : await createThreadCall();
        assertThreadOwnedByResource({ thread: threadObject, resourceId, agentName: publicAgentName });
        createdThreadDuringPreparation = creationReceipt.created;
        if (createdThreadDuringPreparation) {
          const createdAt = threadObject.createdAt ? new Date(threadObject.createdAt) : undefined;
          const updatedAt = threadObject.updatedAt ? new Date(threadObject.updatedAt) : undefined;
          // Capture an immutable rollback condition immediately after insertion, BEFORE exposing
          // `threadObject` in `requestContext` where processors can mutate it in-place.
          createdThreadRollbackCondition = {
            runId,
            resourceId,
            ...(createdAt && Number.isFinite(createdAt.getTime()) ? { createdAt } : {}),
            ...(updatedAt && Number.isFinite(updatedAt.getTime()) ? { updatedAt } : {}),
            title: threadObject.title ?? '',
            metadata: threadObject.metadata ? structuredClone(threadObject.metadata) : {},
          };
        }
      }
      threadExists = true;
      requestContext.set('MastraMemory', {
        thread: threadObject,
        resourceId,
        memoryConfig,
        ...(observationalMemorySourceWriteGuard ? { observationalMemorySourceWriteGuard } : {}),
      });
    } else {
      // This run has no complete per-request memory context. Clear any
      // MastraMemory inherited from a caller-provided requestContext (e.g. a
      // parent agent's context during sub-agent delegation) so processor
      // resolution can't pick up the working-memory injector from stale/parent
      // memory — that would both leak prior resource memory into this prompt and
      // break the "no per-request memory options means no injection" gate.
      requestContext.delete('MastraMemory');
    }

    // Resolve input processors now that the memory context is in place.
    let signalsStore: ThreadSignalsStore | undefined;
    if (resumedSignalsStored && memory && threadId && resourceId) {
      const store = await pendingSignalsStoreOf(memory);
      if (store) signalsStore = { store, threadId, resourceId };
    } else if (signalsStoredOption && resumedSignalsStored === undefined && !options.isAborted?.()) {
      signalsStore = await openRunSignalsStore({
        runId,
        threadId,
        resourceId,
        memory,
        memoryOptions,
        mastra,
        logger,
        isAborted: options.isAborted,
        beginPreparationWrite: options.beginPreparationWrite,
        onPreparationAbortCleanup: options.onPreparationAbortCleanup,
        beforeSetSignalRun: options.beforeSetSignalRun,
        executionFence: options.executionFence,
      });
      openedSignalsStore = signalsStore;
    }
    const signalsStored = resumedSignalsStored ?? signalsStore !== undefined;
    if (resumedSignalsStored && !signalsStore) {
      logger?.error?.('This run keeps its signals in memory storage that this process cannot resolve', { runId });
    }

    const processorStates = new Map<string, ProcessorState>();
    const resolvedMemory = { value: memory } satisfies ResolvedAgentMemory;
    const memoryContextEntries = contextEntries(requestContext);
    // One resolution for the whole run. Call-time errorProcessors replace the
    // resolved list (framework defaults included); `hasConfiguredErrorProcessors`
    // excludes framework defaults and gates the implicit retry-cap warning.
    const {
      configuredInputProcessors,
      inputProcessors,
      llmRequestInputProcessors,
      outputProcessors,
      errorProcessors,
      hasConfiguredErrorProcessors,
      hasNonDefaultErrorProcessors,
    } = await typedAgent.__resolveExecutionProcessors(
      requestContext,
      resolvedMemory,
      execOptions?.outputProcessors,
      execOptions?.errorProcessors,
    );
    if (typeof hasConfiguredErrorProcessors !== 'boolean') {
      // Fail closed: an Agent without the merged processor contract would make
      // durable recovery treat configured error processors as absent.
      throw new Error(
        'DurableAgent requires Agent.__resolveExecutionProcessors to report hasConfiguredErrorProcessors.',
      );
    }
    const hasStatefulErrorProcessors = hasNonDefaultErrorProcessors ?? hasConfiguredErrorProcessors;
    if (
      options.disallowProcessorsForColdResume &&
      (inputProcessors.length > 0 || outputProcessors.length > 0 || hasStatefulErrorProcessors)
    ) {
      throw new MastraError({
        id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE',
        domain: ErrorDomain.AGENT,
        category: ErrorCategory.USER,
        text: `DurableAgent "${publicAgentName}" cannot cold-recover run "${runId}" because request-local processor state was not persisted.`,
        details: { agentName: publicAgentName, runId },
      });
    }

    // Open AGENT_RUN here so processor_run spans (and their MEMORY_OPERATION
    // children) parent to it. MODEL_GENERATION is opened later under it.
    //
    // Mirrors non-durable Agent.stream(): forward attributes (conversationId,
    // resolved instructions string, resolvedVersionId), metadata (entityVersionId),
    // and the agent-level tracingPolicy so durable runs land in the same span
    // shape as in-process runs.
    const rawConfig = typeof (agent as any).toRawConfig === 'function' ? (agent as any).toRawConfig() : undefined;
    const resolvedVersionId = rawConfig?.resolvedVersionId as string | undefined;
    const agentTracingPolicy =
      typeof (agent as any).getTracingPolicy === 'function' ? (agent as any).getTracingPolicy() : undefined;
    const startingSignal = signalSpanAttributes(messages);
    // A cold resume reattaches to the spans the run opened when it started (ended as `suspended`)
    // instead of opening a second root in a new trace. The resume then opens its own spans under them.
    // A run that recorded no span stays unrecorded. An unsampled run saved a no-op span (id `no-op`),
    // and rebuilding it would record spans the run never sampled.
    const { agentSpanData, modelSpanData } = resumedSpanData ?? {};
    const agentSpanId = (agentSpanData as { id?: unknown } | undefined)?.id;
    const resumedObservability =
      typeof agentSpanId === 'string' && agentSpanId !== 'no-op'
        ? mastra?.observability?.getSelectedInstance({ requestContext })
        : undefined;
    let resumedSpans: { agentSpan?: Span<SpanType.AGENT_RUN>; modelSpan?: AIModelGenerationSpan } | undefined;
    if (resumedSpanData) {
      resumedSpans = {};
      try {
        resumedSpans.agentSpan = resumedObservability?.rebuildSpan(agentSpanData as ExportedSpan<SpanType.AGENT_RUN>);
        if (modelSpanData) {
          resumedSpans.modelSpan = resumedObservability?.rebuildSpan(
            modelSpanData as ExportedSpan<SpanType.MODEL_GENERATION>,
          ) as AIModelGenerationSpan | undefined;
        }
      } catch (error) {
        // Span bookkeeping must never block a resume, so a run whose spans cannot be rebuilt continues unrecorded.
        resumedSpans = {};
        (logger ?? mastra?.getLogger?.())?.warn?.(
          `[DurableAgent] Failed to rebuild the spans of run ${runId}: ${error}`,
        );
      }
    }
    agentSpan = resumedSpans
      ? resumedSpans.agentSpan
      : openAgentRunSpan({
          agent: agent as AgentRunSpanSource,
          entity: { id: publicAgentId, name: publicAgentName },
          runId,
          input: messages,
          attributes: {
            conversationId: threadId,
            instructions: instructions ? convertInstructionsToString(instructions) : '',
            ...modelSpanAttributes(resolvedModels.model),
            ...(startingSignal ? { signal: startingSignal } : {}),
          },
          legacyVersionAttribute: true,
          metadata: { resourceId, threadId },
          tracingPolicy: agentTracingPolicy,
          tracingContext: execOptions?.tracingContext,
          tracingOptions: execOptions?.tracingOptions,
          requestContext,
          mastra,
        });
    // Run processInput (once, before execution) if we have any processors.
    // The MastraMemory context (thread + memoryConfig) was already established
    // above, before processor resolution, so processors that need it (working
    // memory, OM, message history) can access it here.
    let tripwireData: RunRegistryEntry['tripwire'];
    if (inputProcessors.length > 0) {
      const resumeScope = typedAgent.__pausePreparationScope?.(requestContext);
      try {
        const { ProcessorRunner } = await import('../../processors/runner');
        const runner = new ProcessorRunner({
          inputProcessors,
          outputProcessors,
          errorProcessors,
          logger: logger as any,
          agentName: publicAgentName,
          agent: agent as unknown as Agent<any, any, any, any>,
          processorStates,
        });
        await runner.runInputProcessors(
          messageList,
          createObservabilityContext({ currentSpan: agentSpan }),
          requestContext,
          0,
        );
      } catch (error) {
        if (error instanceof TripWire) {
          tripwireData = {
            reason: error.message,
            retry: error.options?.retry,
            metadata: error.options?.metadata,
            processorId: error.processorId,
          };
          logger?.warn?.('Input processor tripwire triggered', {
            agent: publicAgentName,
            reason: error.message,
            processorId: error.processorId,
            retry: error.options?.retry,
          });
        } else {
          const processorError = new MastraError(
            {
              id: 'AGENT_INPUT_PROCESSOR_ERROR',
              domain: ErrorDomain.AGENT,
              category: ErrorCategory.USER,
              text: `[Agent:${publicAgentName}] - Input processor error`,
            },
            error,
          );
          // End the whole run span tree on a hard input-processor failure (upstream).
          if (!resumedSpans)
            agentSpan?.error({ error: processorError, ...executionFailureTermination(processorError), endTree: true });
          spanEndedPreparationErrors.add(processorError);
          throw processorError;
        }
      } finally {
        resumeScope?.();
      }
    }
    // Resolve background task configuration before converting tools so eligible
    // tools expose the per-call `_background` override in their input schemas.
    const backgroundTasksConfig = typedAgent.getBackgroundTasksConfig?.();
    const backgroundTaskManager =
      execOptions?.disableBackgroundTasks || execOptions?.backgroundTaskPolicy?.allowToolDispatch === false
        ? undefined
        : mastra?.backgroundTaskManager;

    // Snapshot the request context AFTER input processors have run so their
    // writes reach the durable run (#23904 parity) — re-take the fork's
    // allowlist-gated snapshot so the persistence boundary still applies.
    requestContextEntriesSnapshot = snapshotDurableRequestContextEntries(
      requestContext,
      options.durableRequestContextKeys,
      options.onRequestContextEntryOmitted,
    );
    // Persist the run's scope set unconditionally — [] included — so a cold
    // resume can tell "held no scopes" (recorded [], re-supplied scopes are
    // rejected) from a pre-upgrade snapshot (key absent, supplied scopes are
    // adopted). This is Core-written run state, never a caller allowlist entry
    // (infrastructure keys are rejected from the allowlist above); the live run
    // context omits the key when the run has no non-identity scopes (upstream #26593).
    const verifiedScopes = getRunAgentScopes(requestContext);
    requestContextEntriesSnapshot = { ...requestContextEntriesSnapshot, [MASTRA_SCOPES_KEY]: verifiedScopes };
    // Persist Core-owned AgentController run-binding metadata (validated against
    // its schema) so cross-process workers and restarted sessions can restore
    // pinned models, mode, owner, category grants, and tool hooks without
    // relaxing the caller `durableRequestContextKeys` allowlist boundary.
    const rawControllerRunBinding = requestContext.getRaw(CONTROLLER_RUN_BINDING_KEY);
    if (rawControllerRunBinding !== undefined) {
      const bindingJson = boundedStringify(rawControllerRunBinding);
      if (bindingJson !== undefined) {
        const parsedBinding = controllerRunBindingSchema.safeParse(JSON.parse(bindingJson));
        if (parsedBinding.success) {
          requestContextEntriesSnapshot = {
            ...requestContextEntriesSnapshot,
            [CONTROLLER_RUN_BINDING_KEY]: parsedBinding.data,
          };
        }
      }
    }
    const rawRunModeId = requestContext.getRaw(RUN_MODE_ID_CONTEXT_KEY);
    if (typeof rawRunModeId === 'string' && rawRunModeId.length > 0) {
      requestContextEntriesSnapshot = {
        ...requestContextEntriesSnapshot,
        [RUN_MODE_ID_CONTEXT_KEY]: rawRunModeId,
      };
    }
    const rawThreadOwnerId = requestContext.getRaw(THREAD_OWNER_ID_CONTEXT_KEY);
    if (typeof rawThreadOwnerId === 'string') {
      requestContextEntriesSnapshot = {
        ...requestContextEntriesSnapshot,
        [THREAD_OWNER_ID_CONTEXT_KEY]: rawThreadOwnerId,
      };
    }
    let tools: Record<string, CoreTool> = {};
    // Hooks from the agent's own defaultOptions are not per-execution: a recovering worker resolves them again.
    const isCallHook = (name: 'beforeToolCall' | 'afterToolCall') =>
      typeof execOptions?.hooks?.[name] === 'function' &&
      execOptions.hooks[name] !== (defaultOptions as AgentExecutionOptions<any> | undefined)?.hooks?.[name];
    const perExecutionToolHooks =
      isCallHook('beforeToolCall') || isCallHook('afterToolCall') ? execOptions.hooks : undefined;
    const toolHookPolicy = perExecutionToolHooks
      ? {
          kind: 'run-registry' as const,
          id: crypto.randomUUID(),
          beforeToolCall: typeof perExecutionToolHooks.beforeToolCall === 'function',
          afterToolCall: typeof perExecutionToolHooks.afterToolCall === 'function',
        }
      : undefined;
    toolSurfaceFenceOwnerId = crypto.randomUUID();
    try {
      const agentTools = await typedAgent.listTools({ requestContext, resolveWebSearch: false });
      // An input processor or the tools function may route the run to another memory through the
      // request context (upstream #32931), or by changing an object in it, which its entries don't show.
      // Otherwise the run keeps its one resolution.
      const toolMemory =
        options.resolvedMemory ||
        (configuredInputProcessors.length === 0 && sameEntries(memoryContextEntries, contextEntries(requestContext)))
          ? resolvedMemory
          : ({ value: await typedAgent.getMemory({ requestContext }) } satisfies ResolvedAgentMemory);
      tools = await typedAgent.getToolsForExecution({
        resolvedAgentTools: agentTools,
        tracingContext: agentSpan ? { currentSpan: agentSpan } : undefined,
        toolsets: execOptions?.toolsets,
        toolsetsMode: execOptions?.toolsetsMode,
        clientTools: execOptions?.clientTools,
        threadId,
        resourceId,
        runId,
        requestContext,
        memoryConfig: execOptions?.memory?.options,
        autoResumeSuspendedTools: execOptions?.autoResumeSuspendedTools,
        agentId: publicAgentId,
        agentName: publicAgentName,
        hooks: execOptions?.hooks,
        delegation: execOptions?.delegation,
        methodType,
        _toolSurfaceFenceOwnerId: toolSurfaceFenceOwnerId,
        resolvedDefaultOptions: defaultOptions as AgentExecutionOptions<any>,
        resolvedMemory: toolMemory,
        resolvedModel: resolvedModels.model,
        model: resolvedModels.model,
        resolvedInputProcessors: configuredInputProcessors,
        processorMessages: messageList.get.all.db(),
        backgroundTaskEnabled: Boolean(backgroundTaskManager),
        backgroundTaskPolicy: execOptions?.backgroundTaskPolicy,
      });
      addSystemMessage(
        messageList,
        getMcpServerGuidance({ agentTools, toolsets: execOptions?.toolsets, clientTools: execOptions?.clientTools }),
        'mcp-guidance',
      );
      if (messageList.getSystemMessages('mcp-guidance').length === 0) messageList.clearSystemMessages('mcp-guidance');
    } catch (error) {
      logger?.warn?.(`[DurableAgent] Error converting tools: ${error}`);
      if (error instanceof MastraError) throw error;
      const toolResolutionError = new MastraError(
        {
          id: 'AGENT_TOOL_RESOLUTION_ERROR',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `[Agent:${publicAgentName}] - Tool resolution error`,
        },
        error,
      );
      throw toolResolutionError;
    }
    // A cold resume reuses the first segment's span, which already lists its tools.
    const availableTools = Object.keys(tools);
    if (!resumedSpans && availableTools.length > 0) agentSpan?.update({ attributes: { availableTools } });
    const replacementFence = readToolSurfaceFence(requestContext, runId);
    const ownsReplacementFence = replacementFence
      ? clearToolSurfaceFence(requestContext, runId, toolSurfaceFenceOwnerId)
      : false;
    const toolSurfaceFence = ownsReplacementFence ? [...replacementFence!.allowedNames] : undefined;

    // 8. Get model (and model list if configured)
    const model = resolvedModels.model;
    if (!model) {
      throw new Error('Agent model not available');
    }

    // Client-executed results fire only after processors accept the request and
    // the required runtime model has resolved.
    if (!tripwireData) {
      await fireClientToolOutputHooks({
        messages,
        tools,
        abortSignal: execOptions?.abortSignal,
        logger,
      });
      await applyClientToolModelOutput({
        messageList,
        tools,
        logger,
      });
    }

    // Fallback timeouts were validated with the model selection above.
    const modelList = resolvedModels.modelList;

    // 8b. Get scorers configuration
    const overrideScorers = (execOptions as any)?.scorers;
    let scorers: Record<string, { scorer: any; sampling?: any }> | undefined;

    if (overrideScorers) {
      scorers = overrideScorers;
    } else {
      try {
        const agentScorers = await typedAgent.listScorers({ requestContext });
        if (agentScorers && Object.keys(agentScorers).length > 0) {
          scorers = agentScorers;
        }
      } catch (error) {
        logger?.debug?.(`[DurableAgent] Error getting scorers: ${error}`);
      }
    }
    if (scorers) {
      // Workflow input carries scorers by name only; keep the instances so a
      // scorer Mastra has never registered still runs in this process (#27579).
      setRunScorerInstances(
        runId,
        Object.fromEntries(
          Object.entries(scorers).flatMap(([key, entry]) =>
            entry?.scorer && typeof entry.scorer === 'object' ? [[key, entry.scorer]] : [],
          ),
        ),
        mastra,
      );
    }

    // 9. Create SaveQueueManager (memory + memoryConfig were resolved in step 6)
    const saveQueueManager = memory
      ? new SaveQueueManager({
          logger,
          memory,
          onSaved: recordRunSavedMessages(runId, runtimeBindingId),
        })
      : undefined;

    // 10. Serialize structured output if provided
    let serializedStructuredOutput: SerializableStructuredOutput | undefined;
    const nullToUndefined =
      Boolean(execOptions?.structuredOutput?.schema) &&
      !(execOptions?.structuredOutput as any)?.model &&
      // The model list already contains the enabled model, so the bare model is only used without a list.
      (modelList ?? [{ model, providerOptions: undefined }]).some(candidate =>
        needsNullToUndefined(
          candidate.model as any,
          mergeProviderOptions(execOptions?.providerOptions, candidate.providerOptions),
        ),
      );
    const structuredOutputSchema = execOptions?.structuredOutput?.schema
      ? toLiveStructuredOutputSchema<{}>(execOptions.structuredOutput.schema, nullToUndefined)
      : undefined;
    if (execOptions?.structuredOutput) {
      const so = execOptions.structuredOutput as any;
      if (structuredOutputSchema) {
        serializedStructuredOutput = {
          jsonPromptInjection: so.jsonPromptInjection,
          // With `model` set these are structuring-agent instructions for the finish-time
          // structuring pass (upstream #26571); otherwise they are injected into the main
          // model's prompt.
          instructions: so.instructions,
          useAgent: so.useAgent,
          hasStructuringModel: so.model ? true : undefined,
          // Workers without the live config (remote/recovered runs) resolve the structuring
          // model from this. Model instances persist as `provider/modelId`, like the main model.
          structuringModelConfig:
            typeof so.model === 'string'
              ? { provider: so.model.split('/')[0] ?? '', modelId: so.model, originalConfig: so.model }
              : so.model && typeof so.model.provider === 'string' && typeof so.model.modelId === 'string'
                ? serializeModelConfig(so.model)
                : undefined,
          errorStrategy: so.errorStrategy,
          // A non-JSON-safe fallback would fail options validation; in-process runs still
          // have it through the run registry's live config.
          fallbackValue: isJsonSafe(so.fallbackValue) ? so.fallbackValue : undefined,
          // Always convert to plain JSON Schema: this crosses step boundaries as JSON, and a
          // live Zod/standard-schema instance does not survive that round trip. PF-7309: the
          // semantic schema keeps every object as open as the caller's schema library makes it,
          // so recovered runs, cold structuring passes and validation see the caller's records.
          schema: getSemanticJsonSchema(so.schema),
          // PF-7309: the strict-output decision, recorded before serialization; steps read it.
          sourceDecision: structuredOutputSourceDecision(so),
          nullToUndefined: nullToUndefined || undefined,
        };
      }
    }

    // Resolve tool payload transform policy with the same precedence the
    // non-durable Agent uses: per-call > agent-level > mastra-level. The
    // resolved policy carries a closure, so it lives on the run registry; the
    // JSON-safe `targets` shadow is serialized into workflow input below.
    const toolPayloadTransform = resolveRunToolPayloadTransform({
      options: execOptions,
      agentTransform: typedAgent.getToolPayloadTransform?.(),
      mastra,
    });

    // 12. Resolve memory persistence flags
    const savePerStep = execOptions?.savePerStep;
    // A call-level OM opt-in counts only if it is still on after merging with the Memory instance's
    // config; otherwise the run saves through finalize like any other. Instance-only OM (#28886) still
    // reads as off here; durable relies on the finalize flush for output-processor edits.
    const observationalMemory =
      isObservationalMemoryEnabled(memoryConfig?.observationalMemory) &&
      isObservationalMemoryEnabled(
        (memory ? memory.getMergedThreadConfig(memoryConfig) : memoryConfig)?.observationalMemory,
      );

    // 12b. Open MODEL_GENERATION under the AGENT_RUN opened in step 6, and export both
    // into the workflow input so each durable step can rebuild them. No-ops when
    // observability is off.
    const modelSpan = resumedSpans
      ? resumedSpans.modelSpan
      : agentSpan?.createChildSpan({
          type: SpanType.MODEL_GENERATION,
          outcome: null,
          name: `llm: '${model.modelId}'`,
          input: {
            messages: [...messageList.getAllSystemMessages(), ...messageList.get.all.aiV5.model()],
          },
          attributes: {
            model: model.modelId,
            provider: model.provider,
            streaming: true,
            parameters: serializeModelSettings(execOptions?.modelSettings),
            tools: agentSpan?.isValid
              ? getToolDefinitionsForTracing({
                  tools: tools as unknown as ToolSet,
                  toolChoice: execOptions?.toolChoice,
                  activeTools: execOptions?.activeTools,
                  stripToolsWhenNone: sendsNativeResponseFormat(execOptions?.structuredOutput, model),
                })
              : undefined,
          },
          metadata: {
            runId,
            threadId,
            resourceId,
          },
          tracingPolicy: agentTracingPolicy,
          requestContext,
        });

    const modelSnapshot = modelSpan?.snapshot?.() ?? modelSpan?.exportSpan();
    // The key is left out, not set to undefined: steps copy these attributes back onto the live span,
    // where an undefined value would erase its tools.
    const { tools: _tools, ...modelSnapshotAttributes } = modelSnapshot?.attributes ?? {};
    const modelSnapshotWithoutPromptOrTools = modelSnapshot && {
      ...modelSnapshot,
      input: undefined,
      attributes: modelSnapshotAttributes,
    };

    // 13. Create serialized workflow input
    const workflowInput = createWorkflowInput({
      runId,
      runtimeBindingId,
      agentId: publicAgentId,
      agentName: publicAgentName,
      // Pin the exact stored version this run resolved to (if any) so a resume
      // after a newer publish still re-resolves to the started version.
      agentVersionId: resolvedVersionId,
      signalsStored,
      versions: mergedVersions,
      // Framework-default error processors (the upstream stability stack) carry
      // no request-local state, so configured and memory-contributed error
      // processors mark the run as holding processor state that cold recovery
      // cannot restore (PF-1875).
      hasProcessors: inputProcessors.length > 0 || outputProcessors.length > 0 || hasStatefulErrorProcessors,
      runtimeBindings: {
        memory: createRuntimeDependencyFingerprint(memory),
        workspace: createRuntimeDependencyFingerprint(workspace),
      },
      messageList,
      tools,
      model,
      modelList: modelList ?? undefined,
      scorers,
      options: {
        observationalMemorySourceWriteGuard: execOptions?.observationalMemorySourceWriteGuard,
        clientTools: serializeClientTools(execOptions?.clientTools, tools),
        toolsetToolNames: serializeToolsetToolNames(execOptions?.toolsets),
        maxSteps: execOptions?.maxSteps,
        recoveryMaxSteps: execOptions?.recoveryMaxSteps,
        toolChoice: execOptions?.toolChoice as any,
        activeTools: execOptions?.activeTools?.filter((name): name is string => typeof name === 'string'),
        toolSurfaceFence,
        toolHookPolicy,
        modelSettings: execOptions?.modelSettings as any,
        // Agent-level retry config for the llm-execution step's retry ladder.
        // Single-model agents have no modelList entry to carry maxRetries, so
        // it rides on options; the flag preserves the in-process precedence
        // rule (an explicitly configured agent value — including 0 — beats
        // call-time modelSettings.maxRetries).
        agentMaxRetries: typedAgent.maxRetries,
        agentMaxRetriesConfigured: typedAgent.__getMaxRetriesConfigured?.() ?? false,
        // Function-form approval policies are closures that can't ride on the
        // serialized workflow input — the live closure is parked on the run
        // registry below. This boolean shadow is the cross-process fallback:
        // function policies degrade to "require approval for every tool call"
        // when the registry slot is unavailable (e.g. Inngest after a worker
        // restart), which is the safe default.
        requireToolApproval:
          typeof execOptions?.requireToolApproval === 'function' ? true : execOptions?.requireToolApproval,
        // Persist only the fact that an authoritative host policy is required.
        // The policy closure itself remains in RequestContext/RunRegistry and
        // must be reconstructed by the trusted resume caller. A cold worker
        // that cannot recover it denies at the action boundary.
        permissionPolicyRequired: typeof requestContext.get(TOOL_PERMISSION_POLICY_KEY) === 'function',
        // Same shadow for the awaited per-tool revalidation hook: the closure
        // never serializes, so a cold worker that cannot reconstruct it must
        // deny rather than skip revalidation.
        onBeforeToolExecutionRequired: typeof requestContext.get(ON_BEFORE_TOOL_EXECUTION_KEY) === 'function',
        toolCallConcurrency: execOptions?.toolCallConcurrency,
        autoResumeSuspendedTools: execOptions?.autoResumeSuspendedTools,
        maxProcessorRetries: execOptions?.maxProcessorRetries ?? typedAgent.__getMaxProcessorRetries?.(),
        includeRawChunks: execOptions?.includeRawChunks,
        returnScorerData: execOptions?.returnScorerData,
        // "Configured" excludes framework default processors — the durable step
        // uses this to gate the implicit retry-cap warning (the cap itself is
        // driven by the resolved list from the run registry).
        hasErrorProcessors: hasConfiguredErrorProcessors,
        emptyErrorProcessorOverride: execOptions?.errorProcessors?.length === 0 ? true : undefined,
        callOutputProcessors: execOptions?.outputProcessors ? true : undefined,
        providerOptions: execOptions?.providerOptions,
        structuredOutput: serializedStructuredOutput,
        skipBgTaskWait: (execOptions as any)?._skipBgTaskWait,
        disableBackgroundTasks: execOptions?.disableBackgroundTasks,
        backgroundTaskPolicy: execOptions?.backgroundTaskPolicy,
        tracingOptions: execOptions?.tracingOptions,
        actor: execOptions?.actor,
        // Serialize transform presence even when `targets` is omitted (omitted targets apply
        // to all targets), so cold workers without the live policy closure still fail closed.
        transform: toolPayloadTransform
          ? toolPayloadTransform.targets
            ? { targets: toolPayloadTransform.targets }
            : {}
          : undefined,
        isTaskComplete: execOptions?.isTaskComplete
          ? {
              fromAgentDefaults: (() => {
                const configured = defaultOptions?.isTaskComplete;
                const active = execOptions.isTaskComplete;
                return (
                  !!configured &&
                  !!active.scorers &&
                  !!configured.scorers &&
                  active.scorers.length === configured.scorers.length &&
                  active.scorers.every((scorer, index) => scorer === configured.scorers?.[index]) &&
                  active.onComplete === configured.onComplete
                );
              })(),
              scorerIds: execOptions.isTaskComplete.scorers?.map(s => s.id),
              scorerNames: execOptions.isTaskComplete.scorers?.map(s => s.name).filter((n): n is string => !!n),
              strategy: execOptions.isTaskComplete.strategy,
              timeout: execOptions.isTaskComplete.timeout,
              parallel: execOptions.isTaskComplete.parallel,
              suppressFeedback: execOptions.isTaskComplete.suppressFeedback,
            }
          : undefined,
      },
      state: {
        memoryConfigured: Boolean(memory),
        memoryConfig,
        threadId,
        resourceId,
        threadExists,
        savePerStep,
        observationalMemory,
        fixedMemory: typedAgent.__hasFixedMemory(),
        scopeGrant: { version: 1, scopes: verifiedScopes },
      },
      messageId,
      agentSpanData: agentSpan?.snapshot?.() ?? agentSpan?.exportSpan(),
      modelSpanData: modelSnapshotWithoutPromptOrTools,
      requestContextEntries: requestContextEntriesSnapshot,
      requiredRequestContextCapabilities,
      inputTripwire: tripwireData,
    });

    // 14. Create registry entry for non-serializable state.
    // For a replacement run, capture an immutable surface bound to the ORIGINAL
    // fenced implementations now, before any per-step input processor can mutate
    // the shared `tools` map in place. The tool-call step dispatches from this
    // instead of re-snapshotting the mutable registry object.
    const replacementToolSurface =
      toolSurfaceFence !== undefined
        ? (Object.freeze(materializeToolSurfaceFence(createToolSurfaceFence(tools, toolSurfaceFence))) as Record<
            string,
            CoreTool
          >)
        : undefined;
    const registryEntry: RunRegistryEntry = {
      // Owning Mastra instance — graceful shutdown awaits only the durable
      // workflow executions that belong to it.
      mastra,
      runtimeBindingId,
      agentId: publicAgentId,
      threadId,
      resourceId,
      tools,
      // The tools built for this request; a warm resume refreshes only entries
      // still holding one of these (upstream #26686).
      requestTools: tools,
      methodType,
      agent: agent as unknown as Agent<any, any, any, any>,
      replacementToolSurface,
      toolHookPolicy: perExecutionToolHooks ? { id: toolHookPolicy!.id, hooks: perExecutionToolHooks } : undefined,
      saveQueueManager,
      memory,
      memoryAuthorizationChecks,
      model,
      modelList: modelList
        ? modelList.map((entry: AgentModelManagerConfig) => ({
            id: entry.id,
            model: entry.model,
            maxRetries: entry.maxRetries ?? 0,
            enabled: entry.enabled ?? true,
            headers: entry.headers,
          }))
        : undefined,
      workspace,
      requestContext,
      mcp: execOptions?.mcp,
      versions: mergedVersions ? structuredClone(mergedVersions) : undefined,
      inputProcessors,
      llmRequestInputProcessors,
      outputProcessors,
      errorProcessors,
      processorStates,
      backgroundTaskManager,
      backgroundTasksConfig,
      agentSpan,
      modelSpan,
      // Park the stopWhen predicate(s) on the registry so the durable agentic
      // loop can evaluate them on each iteration. The predicate is a closure and
      // cannot ride on the serialized workflow input; in-process engines read it
      // back via globalRunRegistry, cross-process engines degrade to maxSteps.
      stopWhen: execOptions?.stopWhen,
      onIterationComplete: execOptions?.onIterationComplete,
      prepareStep: execOptions?.prepareStep,
      toolPayloadTransform,
      isTaskComplete: execOptions?.isTaskComplete,
      // Park the per-call requireToolApproval policy on the registry so the
      // durable tool-call step can evaluate function-form policies with the
      // real (toolName, args) on each call. The boolean shadow on the
      // serialized workflow input is the cross-process fallback.
      requireToolApproval: execOptions?.requireToolApproval,
      delegation: execOptions?.delegation,
      // Signal drain — the closure reads from AgentThreadStreamRuntime's queues.
      // Non-serializable, so a run whose steps can execute in another process
      // keeps its signals in storage instead, and its steps read them there.
      ...(signalsStored
        ? {}
        : {
            drainPendingSignals: (scope?: 'pending' | 'pre-run') =>
              signalAgent.__getDrainPendingSignals()(runId, scope),
            enqueuePendingSignal: (signalInput: AgentSignalInput) =>
              signalAgent.__getEnqueuePendingSignal()({ runId, resourceId, threadId }, signalInput),
          }),
      ...(signalsStore ? { pendingSignalsStore: signalsStore } : {}),
      // The in-process interrupt for a run executing where its signals are sent.
      subscribePendingSignals: listener => signalAgent.__getSubscribePendingSignals()(runId, listener),
      // Thread title generation — mirrors the non-durable `#executeOnFinish` branch,
      // which was never ported to the durable finish step (so `generateTitle` never
      // fired for durable/evented agents). Parked here because the agent instance is
      // in scope; the durable finish step invokes it after the run completes. No-op
      // when the merged config has no `generateTitle` or the thread already has a
      // title. Non-serializable — cross-process engines skip title generation.
      generateThreadTitle: memory ? async args => generateDurableThreadTitle({ agent, memory, ...args }) : undefined,
      // generate() returns JSON, so only stream() runs carry the title chunk (as in #executeOnFinish).
      streamThreadTitle:
        methodType === 'stream' &&
        !!memory &&
        !!agent.resolveTitleGenerationConfig(memory.getMergedThreadConfig(memoryConfig).generateTitle).emitEvent,
      onTitleGenerated: execOptions?.memory?.onTitleGenerated,
      // Signal messages already in the messageList at run start (from persisted
      // history). Echoed as data-signal parts on the first LLM step so the client
      // sees them without refetching. Spliced once, never re-emitted.
      initialSignalEchoes: getInitialSignalEchoes(messageList),
      // Agent-level goal config (judge resolver, tools resolver, scorer).
      // Non-serializable — cross-process engines skip goal evaluation.
      goal: agent.__getGoalConfig(),
      // Tripwire from processInput (initial input processing). When an input
      // processor calls abort() during runInputProcessors, we store the tripwire
      // data here so the first llm-execution step can emit a tripwire chunk and
      // bail immediately without calling the model.
      tripwire: tripwireData,
      // Call-time headers from modelSettings.headers. Kept off the serialized
      // workflow input so they never reach durable storage; the durable
      // llm-execution step reads them from this registry slot instead.
      callTimeHeaders: extractCallTimeHeaders(execOptions?.modelSettings),
      // Call-time structured output config with the live schema. The schema is
      // non-serializable (Zod / standard-schema instance), so it lives on the
      // in-process registry. The durable stream adapter reads it to pipe LLM
      // text through `createObjectStreamTransformer`, producing `object-result`
      // chunks. Cross-process engines lose this slot and structured output
      // degrades to raw text.
      structuredOutput: execOptions?.structuredOutput?.schema
        ? {
            ...execOptions.structuredOutput,
            schema: structuredOutputSchema!,
          }
        : undefined,
      // Retain the call-time flag for warm resume/observe paths that rebuild
      // scoring data without rereading the persisted workflow input.
      returnScorerData: execOptions?.returnScorerData,
      holdsCallOutputProcessors: execOptions?.outputProcessors ? true : undefined,
      // Run-level execution budget (#21724). Parked on the registry so the
      // abort-controller install sites (stream/resume) can arm a session
      // timer without re-deriving it from options or the snapshot.
      timeoutTotalMs: (execOptions?.modelSettings as { timeout?: { totalMs?: number } } | undefined)?.timeout?.totalMs,
      cleanup: () => {},
    };

    return {
      runId,
      messageId,
      workflowInput,
      registryEntry,
      messageList,
      threadId,
      resourceId,
      memoryOptions,
      defaultOptions,
    };
  } catch (error) {
    if (toolSurfaceFenceOwnerId) {
      clearToolSurfaceFence(requestContext, runId, toolSurfaceFenceOwnerId);
    }
    const isFenceLost = (): boolean => {
      if (isExecutionFenceError(error)) return true;
      if (options.isAborted?.()) return true;
      if (!options.executionFence) return false;
      if (!options.executionFence.ownsRunTopics()) return true;
      try {
        options.executionFence.throwIfLost();
        return false;
      } catch {
        return true;
      }
    };
    if (openedSignalsStore && !isFenceLost()) {
      // Only close while this attempt still owns the reservation; an aborted attempt that already
      // released its reservation must not close a successor reusing the same public run id.
      const finishSignalClose = options.beginPreparationWrite?.();
      if (!options.beginPreparationWrite || finishSignalClose) {
        try {
          await closeUnstartedSignalRun(openedSignalsStore, runId, logger, options.executionFence);
        } finally {
          finishSignalClose?.();
        }
      }
    }
    if (
      createdThreadDuringPreparation &&
      createdThreadRollbackCondition &&
      processorMemory &&
      threadId &&
      resourceId &&
      !isFenceLost()
    ) {
      // A new run can already be using this thread if the failed start was aborted or lost its fence.
      // Keep the reservation through the delete, skip rollback after fence loss, verify execution
      // ownership before touching memory, and require atomic conditional empty-thread deletion so
      // another writer's messages, queued signals, signal-run claim, or metadata can never be wiped.
      const finishRollback = options.beginPreparationWrite?.();
      if (!options.beginPreparationWrite || finishRollback) {
        try {
          const rollbackStore = await processorMemory.storage?.getStore?.('memory');
          const onlyIfEmptyForRun = createdThreadRollbackCondition;
          if (options.executionFence) {
            const needsMemoryFence = options.executionFence.generation !== undefined;
            const canRollbackAtomically =
              rollbackStore !== undefined &&
              rollbackStore.supportsConditionalEmptyThreadDelete === true &&
              (!needsMemoryFence || (await supportsRunFencing(rollbackStore)));
            if (canRollbackAtomically && rollbackStore) {
              // Prove this execution still holds its workflows/lease claim BEFORE raising or
              // reaffirming `memory_run_fences`, and reverify immediately BEFORE the conditional
              // delete so ownership loss during asynchronous coverage cannot delete a live thread.
              await options.executionFence.verify();
              if (!isFenceLost()) {
                if (needsMemoryFence) {
                  if (options.beforeSetSignalRun) {
                    await options.beforeSetSignalRun(rollbackStore);
                  } else {
                    await options.executionFence.coverMemory(rollbackStore);
                  }
                  await options.executionFence.verify();
                }
                if (!isFenceLost()) {
                  await runWithCapturedExecutionFence(rollbackStore, options.executionFence, () =>
                    rollbackStore.deleteThread({ threadId, onlyIfEmptyForRun }),
                  );
                }
              }
            }
          } else if (rollbackStore?.supportsConditionalEmptyThreadDelete === true) {
            await rollbackStore.deleteThread({ threadId, onlyIfEmptyForRun });
          }
        } catch (rollbackError) {
          logger?.warn?.(`[DurableAgent] Error rolling back preparation thread: ${rollbackError}`);
        } finally {
          finishRollback?.();
        }
      }
    }
    if (inheritedMastraMemory === undefined) {
      requestContext.delete('MastraMemory');
    } else {
      requestContext.set('MastraMemory', inheritedMastraMemory);
    }
    const preparationError = error instanceof Error ? error : new Error(String(error));
    // A failure that already ended the run's span tree must not record the error a second time.
    if (!spanEndedPreparationErrors.has(preparationError)) agentSpan?.error({ error: preparationError, endSpan: true });
    throw error;
  }
}

type SettledBranches<T extends readonly Promise<unknown>[]> = { -readonly [K in keyof T]: Awaited<T[K]> };

/**
 * Waits for every branch, then returns their values in order. On failure it throws the error of the
 * first failed branch by position, so the error does not depend on which branch settled first.
 */
async function settleInOrder<const T extends readonly Promise<unknown>[]>(branches: T): Promise<SettledBranches<T>> {
  const settled = await Promise.allSettled(branches);
  const rejected = settled.find((result): result is PromiseRejectedResult => result.status === 'rejected');
  if (rejected) throw rejected.reason;
  return settled.map(result => (result as PromiseFulfilledResult<unknown>).value) as SettledBranches<T>;
}

/** Once `after` resolved, resolves the workspace, then the instructions it adds to the system prompt. */
async function resolveWorkspaceAndInstructions(
  after: Promise<unknown>,
  agent: DurablePreparationAgent,
  requestContext: RequestContext,
): Promise<{ workspace: Workspace | undefined; workspaceInstructions: string | undefined }> {
  await after;
  const workspace = await agent.getWorkspace({ requestContext });
  let workspaceInstructions: string | undefined;
  // Durable preparation runs processInput processors below, but workspace
  // instructions are a processInputStep concern in the non-durable path.
  // Add them here once so durable runs get the same workspace context.
  if (workspace) {
    const hasFs =
      typeof workspace.hasFilesystemConfig === 'function' ? workspace.hasFilesystemConfig() : !!workspace.filesystem;
    const hasSb = typeof workspace.hasSandboxConfig === 'function' ? workspace.hasSandboxConfig() : !!workspace.sandbox;
    if (hasFs || hasSb) {
      workspaceInstructions =
        typeof workspace.getInstructionsAsync === 'function'
          ? await workspace.getInstructionsAsync({ requestContext })
          : workspace.getInstructions({ requestContext });
    }
  }
  return { workspace, workspaceInstructions };
}

/** The request context's own entries, read without the framework's memory key, which preparation itself writes. */
function contextEntries(requestContext: RequestContext): Map<string, unknown> {
  return new Map([...requestContext.entries()].filter(([key]) => key !== 'MastraMemory') as [string, unknown][]);
}

function sameEntries(before: Map<string, unknown>, after: Map<string, unknown>): boolean {
  return before.size === after.size && [...before].every(([key, value]) => after.has(key) && after.get(key) === value);
}

/** Preparation failures whose handler already ended the run's span tree. */
const spanEndedPreparationErrors = new WeakSet<Error>();

/**
 * Extract string-valued headers from `modelSettings.headers` for storage on the
 * in-process `RunRegistryEntry`. Returns `undefined` when no valid headers are
 * present so the registry slot stays empty rather than carrying an empty object.
 */
function extractCallTimeHeaders(
  modelSettings: Record<string, unknown> | undefined,
): Record<string, string> | undefined {
  const raw = (modelSettings as Record<string, unknown> | undefined)?.headers;
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return undefined;

  const headers: Record<string, string> = {};
  for (const [key, value] of Object.entries(raw as Record<string, unknown>)) {
    if (typeof value === 'string') headers[key] = value;
  }
  return Object.keys(headers).length > 0 ? headers : undefined;
}
