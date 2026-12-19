/**
 * Factory function to create an Inngest-powered durable agent.
 *
 * This provides a clean API for wrapping a Mastra Agent with Inngest's
 * durable execution engine. The returned object can be registered with
 * Mastra like any other agent, and the required workflow is automatically
 * registered when added to Mastra.
 *
 * @example
 * ```typescript
 * import { Agent } from '@mastra/core/agent';
 * import { createInngestAgent } from '@mastra/inngest';
 * import { Inngest } from 'inngest';
 *
 * const inngest = new Inngest({
 *   id: 'my-app',
 * });
 *
 * const agent = new Agent({
 *   id: 'my-agent',
 *   name: 'My Agent',
 *   instructions: 'You are a helpful assistant',
 *   model: openai('gpt-4'),
 * });
 *
 * const durableAgent = createInngestAgent({ agent, inngest });
 *
 * const mastra = new Mastra({
 *   agents: { myAgent: durableAgent },
 * });
 *
 * // Use the agent
 * const { output, cleanup } = await durableAgent.stream('Hello!');
 * const text = await output.text;
 * cleanup();
 * ```
 */

import type { Agent, AgentExecutionOptions, StructuredOutputOptions } from '@mastra/core/agent';
import {
  AGENT_STREAM_TOPIC,
  AgentStreamEventTypes,
  agentThreadStreamRuntime,
  applyReservedMemoryContextKeys,
  prepareForDurableExecution,
  persistDurableRunInput,
  createDurableAgentStream,
  createRunAbortController,
  emitChunkEvent,
  emitErrorEvent,
  publishAbortRequest,
  requestAcknowledgedAbort,
  RUN_DEADLINE_KEY,
  runDurableStreamUntilIdle,
  runResumeDurableStreamUntilIdle,
  deleteBoundRunRegistryEntry as deleteCoreBoundRunRegistryEntry,
  getBoundRunRegistryEntry,
  getRunStreamSlot,
  getScopeStreamSlot,
  untilIdleHandlesBackgroundTask,
  globalRunRegistry,
  ON_BEFORE_TOOL_EXECUTION_KEY,
  ON_BEFORE_TOOL_EXECUTION_REQUIRED_KEY,
  TOOL_PERMISSION_POLICY_KEY,
  TOOL_PERMISSION_POLICY_REQUIRED_KEY,
  snapshotDurableRequestContextEntries,
  getRunRegistryEntry,
  normalizeResumeGenerateArgs,
  validateModelTimeoutSettings,
  DurableStepIds,
} from '@mastra/core/agent/durable';
import type {
  AgentStepFinishEventData,
  AgentSuspendedEventData,
  RunDeadline,
  SegmentSpanData,
  DurableToolPermissionResolver,
  RunRegistryEntry,
} from '@mastra/core/agent/durable';
import type { MessageListInput } from '@mastra/core/agent/message-list';
import { InMemoryServerCache } from '@mastra/core/cache';
import type { MastraServerCache } from '@mastra/core/cache';
import { ErrorCategory, ErrorDomain, getErrorFromUnknown, MastraError } from '@mastra/core/error';
import { CachingPubSub, isRunLocalTopic } from '@mastra/core/events';
import type { PubSub } from '@mastra/core/events';
import { createTimeoutAbortSignal, isMastraTimeoutError } from '@mastra/core/loop';
import type { Mastra } from '@mastra/core/mastra';
import {
  EntityType,
  getOrCreateSpan,
  getResumeTracingContext,
  resolveExportedSpanId,
  SpanType,
} from '@mastra/core/observability';
import type { AIModelGenerationSpan, Span, SpanSnapshot } from '@mastra/core/observability';
import { RequestContext, withoutLiveRequestKeys } from '@mastra/core/request-context';
import { matchesRunFence } from '@mastra/core/storage';
import type { RunFence } from '@mastra/core/storage';
import { ChunkFrom } from '@mastra/core/stream';
import type {
  MastraModelOutput,
  ChunkType,
  FullOutput,
  MastraOnFinishCallback,
  ToolCallChunk,
} from '@mastra/core/stream';
import type { CoreTool } from '@mastra/core/tools';
import { deepMerge, rebindProcessorTools } from '@mastra/core/utils';
import type { ShouldPersistSnapshotFn, Workflow, WorkflowRunState } from '@mastra/core/workflows';
import { NonRetriableError } from 'inngest';
import type { Inngest } from 'inngest';

import { RESUME_CLAIM_DISPATCH_LEASE_MS } from '../durable-event-payload';
import {
  carriesSegmentSpans,
  carrySegmentSpans,
  endRunSpansWithError,
  executionFailureTermination,
} from '../observability-compat';
import { InngestPubSub } from '../pubsub';
import type { InngestRun } from '../run';
import type { InngestFlowControlConfig } from '../types';
import { INNGEST_WORKFLOW_LIFECYCLE_REPLAY, InngestWorkflow } from '../workflow';
import {
  assertInngestResponseRecoveryDisabled,
  createInngestDurableAgenticWorkflow,
  createInngestDurableAgenticWorkflowIds,
  resumeClaimKey,
  resumeClaimStore,
} from './create-inngest-agentic-workflow';
import { keepSuspendedRunScopes } from './resume-scopes';

const DURABLE_CONTEXT_SEGMENT_KEY = '__mastra_durableContextSegment';

function registerGlobalRunRegistryEntry(runId: string, entry: RunRegistryEntry): void {
  let occupied = false;
  try {
    occupied = getBoundRunRegistryEntry(runId, undefined) !== undefined;
  } catch {
    occupied = true;
  }
  if (occupied) {
    throw new Error(`Durable run ${runId} is already active. Refusing to replace its runtime dependencies.`);
  }
  globalRunRegistry.set(runId, entry);
}

function deleteBoundRunRegistryEntry(
  runId: string,
  runtimeBindingId: string,
  expectedAbortController: AbortController,
): boolean {
  let entry: RunRegistryEntry | undefined;
  try {
    entry = getBoundRunRegistryEntry(runId, runtimeBindingId);
  } catch {
    return false;
  }
  if (!entry || entry.abortController !== expectedAbortController) return false;
  return deleteCoreBoundRunRegistryEntry(runId, runtimeBindingId, entry);
}

const pendingInngestResumeKeys = new Set<string>();

function reserveInngestResume(key: string): () => void {
  if (pendingInngestResumeKeys.has(key)) {
    throw new Error(`Inngest durable-agent resume is already pending for ${key}`);
  }
  pendingInngestResumeKeys.add(key);
  let released = false;
  return () => {
    if (released) return;
    released = true;
    pendingInngestResumeKeys.delete(key);
  };
}

/**
 * Internal sentinel used by {@link InngestAgent.generate} and
 * {@link InngestAgent.resumeGenerate} to ask the underlying `stream()` /
 * `resume()` implementation to close the consumer stream on a SUSPENDED
 * event, so `getFullOutput()` resolves promptly with `finishReason:
 * 'suspended'` instead of waiting for FINISH/ERROR.
 *
 * Modelled on `CLOSE_ON_SUSPEND` in core `DurableAgent`.
 */
const CLOSE_ON_SUSPEND = Symbol('mastra.durable.inngest.closeOnSuspend');

/**
 * Internal symbol used by `generate()` / `resumeGenerate()` to tear down the
 * pubsub subscription on suspend without removing the run-registry entry.
 * The public `cleanup()` does both; this lets the generate wrappers keep the
 * registry alive across `suspend` → `resumeGenerate()` while still releasing
 * the local stream subscription.
 */
const STREAM_CLEANUP = Symbol('mastra.durable.inngest.streamCleanup');

const RESUME_SNAPSHOT_WAIT_MS = 10_000;
const RESUME_SNAPSHOT_POLL_MS = 100;

/** runId -> toolCallId -> token of the resume of that tool call in flight in this process. */
const inFlightToolCallResumes = new Map<string, Map<string, symbol>>();

/** Names this process in resume claim owner ids, to recognize its own claims. */
const RESUME_CLAIM_PROCESS_ID = crypto.randomUUID();

/**
 * Marks a resume of `toolCallId` as in flight. Returns `undefined` when another resume already
 * holds the mark. The returned release only clears its own mark.
 */
function markToolCallResume(runId: string, toolCallId: string): (() => void) | undefined {
  const token = Symbol(toolCallId);
  const marks = inFlightToolCallResumes.get(runId) ?? new Map<string, symbol>();
  if (marks.has(toolCallId)) return undefined;
  marks.set(toolCallId, token);
  inFlightToolCallResumes.set(runId, marks);
  return () => {
    if (marks.get(toolCallId) !== token) return;
    marks.delete(toolCallId);
    if (marks.size === 0) inFlightToolCallResumes.delete(runId);
  };
}

function resumeAlreadyClaimedError(agentName: string, runId: string, toolCallId: string | undefined): MastraError {
  return new MastraError({
    id: 'AGENT_RESUME_ALREADY_CLAIMED',
    domain: ErrorDomain.AGENT,
    category: ErrorCategory.USER,
    text: `InngestAgent "${agentName}" resume(${runId}) cannot resume the run because another resume of it is already running.`,
    details: { agentName, runId, ...(toolCallId ? { toolCallId } : {}) },
  });
}

/** A second approval of a tool call this process is already resuming fails right away (#27485). */
function assertToolCallResumeNotInFlight(agentName: string, runId: string, toolCallId: string | undefined): void {
  if (toolCallId && inFlightToolCallResumes.get(runId)?.has(toolCallId)) {
    throw resumeAlreadyClaimedError(agentName, runId, toolCallId);
  }
}

/**
 * Merges the wrapped agent's `defaultOptions` under the call options, matching
 * core `DurableAgent`, so lifecycle callbacks configured as defaults fire unless
 * the caller overrides them.
 */
async function withDefaultOptions<T extends { requestContext?: AgentExecutionOptions<any>['requestContext'] }>(
  agent: Agent<any, any, any>,
  options: T | undefined,
): Promise<T & Pick<AgentExecutionOptions, 'modelSettings'>> {
  const defaults = await agent.getDefaultOptions({ requestContext: options?.requestContext });
  return deepMerge((defaults ?? {}) as Record<string, unknown>, (options ?? {}) as Record<string, unknown>) as T &
    Pick<AgentExecutionOptions, 'modelSettings'>;
}

// =============================================================================
// Types
// =============================================================================

/**
 * Options for createInngestAgent factory function.
 */
export interface CreateInngestAgentOptions {
  /** The Mastra Agent to wrap with durable execution */
  agent: Agent<any, any, any>;
  /** Inngest client instance */
  inngest: Inngest;
  /** Optional ID override (defaults to agent.id) */
  id?: string;
  /** Optional name override (defaults to agent.name) */
  name?: string;
  /** Optional PubSub override (defaults to InngestPubSub) */
  pubsub?: PubSub;
  /**
   * Cache instance for storing stream events.
   * Enables resumable streams - clients can disconnect and reconnect
   * without missing events.
   *
   * When provided, the pubsub is wrapped with CachingPubSub.
   */
  cache?: MastraServerCache | false;
  /**
   * Optional early Mastra reference. Durable execution still requires this
   * wrapper to be registered as an agent on the same Mastra instance and that
   * instance to have workflow storage. Normal Mastra registration sets this
   * reference automatically.
   */
  mastra?: Mastra;
  /**
   * Resolve the current tool permission on the worker that executes the
   * durable action. Configure this when policy must survive Inngest replay or
   * process loss. The resolver function itself is never serialized; it should
   * use durable identifiers from `requestContext` to load current policy.
   */
  resolveToolPermission?: InngestToolPermissionResolver;
  /**
   * Application RequestContext keys that may be copied into durable workflow
   * state. Values are bounded JSON snapshots; infrastructure/credential keys
   * are rejected. Use references such as session or project IDs, not secrets.
   */
  durableRequestContextKeys?: readonly string[];
  /**
   * Accepted for API symmetry with `createDurableAgent`, but **ignored** by
   * InngestAgent (a warning is logged if set). Inngest's step memoization and
   * replay own durability, so InngestAgent pins a suspended-and-terminal snapshot
   * policy — Mastra snapshots exist purely for human-in-the-loop resume.
   */
  shouldPersistSnapshot?: ShouldPersistSnapshotFn;
  /**
   * Inngest function-level retries for the durable agent loop function. Inngest
   * re-invokes the function when an SDK request fails (e.g. the process restarts
   * mid-run), replaying memoized steps. Defaults to 0.
   *
   * All durable agents share the same loop functions, so the value from the first
   * agent registered with Mastra applies to every durable agent.
   */
  retries?: InngestFlowControlConfig['retries'];
}

export type InngestToolPermissionResolver = DurableToolPermissionResolver;

/**
 * Options for InngestAgent.stream().
 *
 * Mirrors `DurableAgentStreamOptions` from `@mastra/core/agent/durable` so that
 * Inngest-backed durable agents accept the same execution surface as the
 * in-memory `DurableAgent`. Most options flow straight through
 * `prepareForDurableExecution` and onto the shared workflow steps; see
 * `.context/durable-agent-parity.md` for the per-option durability matrix.
 */
export interface InngestAgentStreamOptions<OUTPUT = undefined> {
  /** Custom instructions that override the agent's default instructions */
  instructions?: AgentExecutionOptions<OUTPUT>['instructions'];
  /** Additional context messages */
  context?: AgentExecutionOptions<OUTPUT>['context'];
  /** Memory configuration */
  memory?: AgentExecutionOptions<OUTPUT>['memory'];
  /** Unique identifier for this execution run */
  runId?: string;
  /** Request Context */
  requestContext?: AgentExecutionOptions<OUTPUT>['requestContext'];
  /**
   * Per-call tool lifecycle hooks. They take priority over `defaultOptions.hooks`
   * and constructor hooks. Function hooks are not serialized, so a run recovered
   * in a fresh process only runs constructor and `defaultOptions.hooks`.
   */
  hooks?: AgentExecutionOptions<OUTPUT>['hooks'];
  /** Maximum number of steps */
  maxSteps?: number;
  /**
   * Stop condition(s) for the agentic loop. Data-shaped conditions are
   * serialized into the workflow snapshot; function-form conditions are stored
   * on the in-process run registry and degrade to "no extra stop" on a
   * cross-worker resume (same as core DurableAgent).
   */
  stopWhen?: AgentExecutionOptions<OUTPUT>['stopWhen'];
  /** Additional tool sets */
  toolsets?: AgentExecutionOptions<OUTPUT>['toolsets'];
  /** Client-side tools */
  clientTools?: AgentExecutionOptions<OUTPUT>['clientTools'];
  /** Tool selection strategy */
  toolChoice?: AgentExecutionOptions<OUTPUT>['toolChoice'];
  /** Tool names enabled for this execution */
  activeTools?: AgentExecutionOptions<OUTPUT>['activeTools'];
  /** Model settings */
  modelSettings?: AgentExecutionOptions<OUTPUT>['modelSettings'];
  /** Require approval for tool calls. Boolean (gate all / none) or a per-call function policy. */
  requireToolApproval?: AgentExecutionOptions<OUTPUT>['requireToolApproval'];
  /** Automatically resume suspended tools */
  autoResumeSuspendedTools?: boolean;
  /** Maximum concurrent tool calls */
  toolCallConcurrency?: number;
  /** Include raw chunks in output */
  includeRawChunks?: boolean;
  /** Maximum processor retries */
  maxProcessorRetries?: number;
  /** Structured output configuration */
  structuredOutput?: AgentExecutionOptions<OUTPUT>['structuredOutput'];
  /** Version overrides for sub-agent delegation */
  versions?: AgentExecutionOptions<OUTPUT>['versions'];
  /** Additional system message appended after context but before user messages. */
  system?: AgentExecutionOptions<OUTPUT>['system'];
  /** When true, background tasks are disabled for this run. */
  disableBackgroundTasks?: AgentExecutionOptions<OUTPUT>['disableBackgroundTasks'];
  /** Tracing options forwarded to the agent/model spans. */
  tracingOptions?: AgentExecutionOptions<OUTPUT>['tracingOptions'];
  /** Per-call actor signal forwarded to FGA checks and tool execution. */
  actor?: AgentExecutionOptions<OUTPUT>['actor'];
  /**
   * Tool payload transform policy. `targets` is JSON-safe and persisted in the
   * workflow snapshot; `transformToolPayload` is a closure on the run registry
   * and degrades on cross-worker resume.
   */
  transform?: AgentExecutionOptions<OUTPUT>['transform'];
  /**
   * Per-step preparation hook. Stored on the run registry and applied via a
   * processor in the durable LLM step. Closure — degrades on cross-worker
   * resume.
   */
  prepareStep?: AgentExecutionOptions<OUTPUT>['prepareStep'];
  /**
   * Optional completion config (scorers + onComplete + suppressFeedback).
   * JSON-safe parts are serialized; the `onComplete` callback lives on the run
   * registry and degrades on cross-worker resume.
   */
  isTaskComplete?: AgentExecutionOptions<OUTPUT>['isTaskComplete'];
  /**
   * Sub-agent delegation hooks. Forwarded into `convertTools` at prepare time
   * and baked into the sub-agent tool wrappers stored on the run registry.
   * Cross-worker resume on a fresh worker loses the callbacks and degrades to
   * the agent's default delegation.
   */
  delegation?: AgentExecutionOptions<OUTPUT>['delegation'];
  /** Callback when chunk is received */
  onChunk?: (chunk: ChunkType<OUTPUT>) => void | Promise<void>;
  /** Callback when step finishes */
  onStepFinish?: (result: AgentStepFinishEventData & { runId: string }) => void | Promise<void>;
  /** Callback when execution finishes */
  onFinish?: MastraOnFinishCallback<OUTPUT>;
  /** Callback on error */
  onError?: ({ error }: { error: Error | string }) => void | Promise<void>;
  /** Callback when workflow suspends */
  onSuspended?: (data: AgentSuspendedEventData) => void | Promise<void>;
  /** Callback when execution is aborted via abortSignal or `result.abort()` */
  onAbort?: AgentExecutionOptions<OUTPUT>['onAbort'];
  /** Callback fired after each agentic-loop iteration (observation only) */
  onIterationComplete?: AgentExecutionOptions<OUTPUT>['onIterationComplete'];
  /**
   * Optional external abort signal. Forwarded onto an internal AbortController
   * stored on the run registry. Either the external signal or
   * `result.abort()` will cancel the stream and emit an ABORT event over
   * pubsub.
   */
  abortSignal?: AbortSignal;
  /**
   * When set, `stream()` delegates to the idle-loop wrapper that keeps the
   * outer stream open across background-task continuations.
   *
   * Pass `true` for default idle timeout (5 min), or `{ maxIdleMs }` to
   * customise.
   */
  untilIdle?: boolean | { maxIdleMs?: number };
  /**
   * Whether this caller's stream closes when the run suspends (e.g. for tool
   * approval). Defaults to `false`: the stream stays open across suspension for
   * a same-reader resume.
   *
   * Set to `true` so `fullStream` / `getFullOutput()` resolve at the suspension
   * boundary instead of hanging. `resumeStream()` / `resume()` always return a
   * fresh stream.
   */
  closeOnSuspend?: boolean;
  /** @internal */
  _skipBgTaskWait?: boolean;
}

/**
 * Result from InngestAgent.stream()
 */
export interface InngestAgentStreamResult<OUTPUT = undefined> {
  /** The streaming output */
  output: MastraModelOutput<OUTPUT>;
  /** The full stream - delegates to output.fullStream for server compatibility */
  readonly fullStream: ReadableStream<any>;
  /** The unique run ID */
  runId: string;
  /** Thread ID if using memory */
  threadId?: string;
  /** Resource ID if using memory */
  resourceId?: string;
  /** Trace ID of the run, when the run is traced */
  traceId?: string;
  /** ID of the agent run span, when the run is traced */
  spanId?: string;
  /** Cleanup function */
  cleanup: () => void;
  /**
   * Abort this run. Flips the internal AbortController for this stream so the
   * durable LLM step short-circuits (when the step worker shares the same
   * process) and emits an ABORT event over pubsub so the consumer stream
   * closes. Safe to call after the run has already finished.
   *
   * Also publishes an abort request over pubsub, which is what stops work
   * already running on a step worker — a different process from this one.
   * Await the returned promise to confirm the request was dispatched; it
   * rejects when binding or transport state cannot provide that guarantee.
   */
  abort: (reason?: unknown) => Promise<void>;
}

/**
 * Options for InngestAgent.resume(). Mirrors core DurableAgent.resume().
 */
export interface InngestAgentResumeOptions<OUTPUT = undefined> {
  threadId?: string;
  resourceId?: string;
  /**
   * Resume a specific suspended tool call. The agentic loop suspends tool calls
   * with `resumeLabel: toolCallId`, so this targets that exact leaf instead of
   * inferring one from the run's suspended paths. Required when more than one
   * tool call is suspended concurrently.
   */
  toolCallId?: string;
  /** See `InngestAgentStreamOptions.closeOnSuspend`. Defaults to `false`. */
  closeOnSuspend?: boolean;
  /**
   * Fresh context for this resume. JSON-safe entries replace matching values
   * in the allowlisted subset of persisted workflow context. Unallowlisted and
   * credential-like snapshot keys are removed. A `TOOL_PERMISSION_POLICY_KEY`
   * function is never serialized; it only sets a durable policy-required
   * marker. Configure `resolveToolPermission` on the agent to produce allow/ask
   * decisions on a cold worker. Without a resolver, a required policy fails
   * closed.
   */
  requestContext?: AgentExecutionOptions<OUTPUT>['requestContext'];
  /** Toolsets for this caller's warm resume. Call-time tool implementations are not persisted. */
  toolsets?: AgentExecutionOptions<OUTPUT>['toolsets'];
  /** Client tools for this caller's warm resume. */
  clientTools?: AgentExecutionOptions<OUTPUT>['clientTools'];
  /**
   * Monotonically require current policy resolution for this resume. Omit when
   * the run has no host permission policy. There is intentionally no `false`
   * form that could downgrade a persisted requirement.
   */
  requireToolPermissionPolicy?: true;
  /**
   * Per-call actor signal forwarded to FGA checks and tool execution. Must be
   * re-supplied on every resume and is never rehydrated from the snapshot.
   */
  actor?: AgentExecutionOptions<OUTPUT>['actor'];
  onChunk?: (chunk: ChunkType<OUTPUT>) => void | Promise<void>;
  onStepFinish?: (result: AgentStepFinishEventData & { runId: string }) => void | Promise<void>;
  onFinish?: MastraOnFinishCallback<OUTPUT>;
  onError?: ({ error }: { error: Error | string }) => void | Promise<void>;
  onSuspended?: (data: AgentSuspendedEventData) => void | Promise<void>;
  /** Callback when execution is aborted via abortSignal or `result.abort()` */
  onAbort?: AgentExecutionOptions<OUTPUT>['onAbort'];
  /**
   * Optional abort signal scoped to the resumed segment. Forwarded onto a
   * fresh internal controller installed on the run's registry entry, so
   * `result.abort()` and the external signal can both cancel the resumed
   * iterations.
   */
  abortSignal?: AbortSignal;
  /**
   * Per-call tool lifecycle hooks for the resumed segment. Applied when the
   * run's tools are still held in this process; function hooks are not
   * serialized, so a resume in a fresh process cannot restore them.
   */
  hooks?: AgentExecutionOptions<OUTPUT>['hooks'];
  /**
   * When set, keep the resumed segment open after the workflow's initial
   * resume turn finishes and continue streaming follow-up turns until the
   * agent goes idle (no in-flight background tasks for the same memory
   * scope). Same semantics as `stream({ untilIdle })`. Pass an object to
   * tune `maxIdleMs`.
   */
  untilIdle?: boolean | { maxIdleMs?: number };
}

/**
 * An Inngest-powered durable agent.
 *
 * This interface represents an agent that uses Inngest's durable execution engine.
 * It can be registered with Mastra like a regular Agent, and the required workflow
 * is automatically registered.
 *
 * At runtime, a Proxy forwards all Agent method calls (e.g., `generate()`, `listTools()`,
 * `getMemory()`) to the underlying agent. The index signature below reflects this:
 * any property not explicitly declared here is available via the Proxy.
 */
export interface InngestAgent<TOutput = undefined> {
  /** Agent ID */
  readonly id: string;
  /** Agent name */
  readonly name: string;
  /** The underlying Mastra Agent (for Mastra registration) */
  readonly agent: Agent<any, any, TOutput>;
  /** The Inngest client */
  readonly inngest: Inngest;
  /** The cache instance if resumable streams are enabled */
  readonly cache?: MastraServerCache;

  /**
   * The PubSub instance used for streaming events.
   * Returns the CachingPubSub wrapper if caching is enabled.
   * @internal Used by the server's observe endpoint to subscribe to the correct PubSub instance.
   */
  readonly pubsub: PubSub;

  /** Runs publish independently of the HTTP reader, even when the wrapped Agent has streams off. */
  hasResumableStreams(): boolean;

  /**
   * Stream a response using Inngest's durable execution.
   */
  stream(
    messages: MessageListInput,
    options?: InngestAgentStreamOptions<TOutput>,
  ): Promise<InngestAgentStreamResult<TOutput>>;

  /**
   * Resume a suspended workflow execution.
   */
  resume(
    runId: string,
    resumeData: unknown,
    options?: InngestAgentResumeOptions<TOutput>,
  ): Promise<InngestAgentStreamResult<TOutput>>;

  /**
   * Prepare for durable execution without starting it.
   */
  prepare(
    messages: MessageListInput,
    options?: AgentExecutionOptions<TOutput>,
  ): Promise<{
    runId: string;
    messageId: string;
    workflowInput: any;
    threadId?: string;
    resourceId?: string;
  }>;

  /**
   * Observe (reconnect to) an existing stream.
   * Use this to resume receiving events after a disconnection.
   *
   * @param runId - The run ID to observe
   * @param options.offset - Resume from this event index (0-based). If omitted, replays all events.
   * @param options.idleTimeoutMs - End the observation after this much silence, unless `isAlive` reports the run is still live.
   * @param options.isAlive - Liveness probe consulted when `idleTimeoutMs` elapses.
   */
  observe(
    runId: string,
    options?: {
      offset?: number;
      idleTimeoutMs?: number;
      isAlive?: () => boolean | Promise<boolean>;
      onChunk?: (chunk: ChunkType<TOutput>) => void | Promise<void>;
      onStepFinish?: (result: AgentStepFinishEventData & { runId: string }) => void | Promise<void>;
      onFinish?: MastraOnFinishCallback<TOutput>;
      onError?: ({ error }: { error: Error | string }) => void | Promise<void>;
      onSuspended?: (data: AgentSuspendedEventData) => void | Promise<void>;
    },
  ): Promise<
    Omit<InngestAgentStreamResult<TOutput>, 'threadId' | 'resourceId'> & { runId: string; detach: () => void }
  >;

  /**
   * Not supported. Inngest owns durability for this agent (see the `retries`
   * option), so Mastra never re-drives Inngest runs.
   * Use {@link InngestAgent.observe} to reconnect to a running run's stream.
   *
   * @throws MastraError `INNGEST_AGENT_RECOVER_NOT_SUPPORTED` (HTTP 400)
   */
  recover(runId: string, options?: unknown): Promise<never>;

  /**
   * Not supported, for the same reason as {@link InngestAgent.recover}.
   *
   * @throws MastraError `INNGEST_AGENT_RECOVER_NOT_SUPPORTED` (HTTP 400)
   */
  listActiveRuns(options?: unknown): Promise<never>;

  /**
   * No-op. Inngest owns durability for its runs, so boot-time durable
   * agent recovery has nothing to re-drive and skips Inngest agents.
   */
  recoverActiveRuns(options?: unknown): Promise<{ recovered: never[]; succeeded: number; failed: number }>;

  /**
   * The owner and lifecycle of one of this agent's runs, read from its saved workflow
   * row: `running`, `suspended`, or `finished`. Undefined when the run is unknown,
   * belongs to another agent, or storage is not configured.
   * @internal Used by resumable chat routes to reconnect to a run.
   */
  __getRunRecord: Agent<any, any, TOutput>['__getRunRecord'];

  /**
   * Get the durable workflows required by this agent.
   * Called by Mastra during agent registration.
   * @internal
   */
  getDurableWorkflows(): Workflow<any, any, any, any, any, any, any>[];

  /**
   * Storage workflow name of the agentic-loop snapshot (`inngest:durable-agentic-loop`).
   * Server handlers and suspended-run discovery use it to locate this agent's runs.
   */
  readonly durableLoopWorkflowName: string;

  /**
   * Set the Mastra instance for observability.
   * Called by Mastra during agent registration.
   * @internal
   */
  __setMastra(mastra: Mastra): void;

  /**
   * Drain a durable run to a single {@link FullOutput}. Mirrors
   * {@link DurableAgent.generate}: kicks off the same Inngest durable
   * workflow as {@link InngestAgent.stream}, but threads
   * `methodType: 'generate'` into preparation (so tool/preparation paths
   * that branch on method behave consistently with non-durable
   * `Agent.generate`) and awaits `output.getFullOutput()`.
   *
   * If the run suspends (e.g. tool approval), the returned output's
   * `finishReason` is `'suspended'` — use {@link InngestAgent.resumeGenerate}
   * to continue. The run registry entry is intentionally not cleaned up on
   * suspend so resume can pick it up.
   */
  generate(messages: MessageListInput, options?: InngestAgentStreamOptions<TOutput>): Promise<FullOutput<TOutput>>;

  /**
   * Resume a suspended durable run and drain it to a single
   * {@link FullOutput}. Mirrors {@link DurableAgent.resumeGenerate} on top
   * of {@link InngestAgent.resume}.
   */
  resumeGenerate(
    resumeData: unknown,
    options: InngestAgentResumeOptions<TOutput> & { runId: string },
  ): Promise<FullOutput<TOutput>>;
  /** @deprecated Use `resumeGenerate(resumeData, { runId, ...options })`, matching `Agent.resumeGenerate`. */
  resumeGenerate(
    runId: string,
    resumeData: unknown,
    options?: InngestAgentResumeOptions<TOutput>,
  ): Promise<FullOutput<TOutput>>;

  // ---------------------------------------------------------------------------
  // Agent methods forwarded via Proxy to the underlying Agent at runtime.
  // Declared here so TypeScript can see them without the Proxy indirection.
  // ---------------------------------------------------------------------------

  /** Get the agent's description. Forwarded to the underlying Agent. */
  getDescription(): string;
  /** Get the agent's instructions. Forwarded to the underlying Agent. */
  getInstructions(...args: any[]): any;
  /** List tools available to the agent. Forwarded to the underlying Agent. */
  listTools(...args: any[]): any;
  /** Get the agent's LLM configuration. Forwarded to the underlying Agent. */
  getLLM(...args: any[]): any;
  /** Get the agent's model. Forwarded to the underlying Agent. */
  getModel(...args: any[]): any;
  /** Get the agent's memory instance. Forwarded to the underlying Agent. */
  getMemory(...args: any[]): any;
  /** Check if agent has its own memory. Forwarded to the underlying Agent. */
  hasOwnMemory(): boolean;
  /** Get the agent's workspace. Forwarded to the underlying Agent. */
  getWorkspace(...args: any[]): any;
  /** List sub-agents. Forwarded to the underlying Agent. */
  listAgents(...args: any[]): any;
  /** List workflows. Forwarded to the underlying Agent. */
  listWorkflows(...args: any[]): any;
  /** Get default execution options. Forwarded to the underlying Agent. */
  getDefaultOptions(...args: any[]): any;
  /** Get legacy generate options. Forwarded to the underlying Agent. */
  getDefaultGenerateOptionsLegacy(...args: any[]): any;
  /** Get legacy stream options. Forwarded to the underlying Agent. */
  getDefaultStreamOptionsLegacy(...args: any[]): any;
  /** Get available models. Forwarded to the underlying Agent. */
  getModelList(...args: any[]): any;
  /** Get configured processor workflows. Forwarded to the underlying Agent. */
  getConfiguredProcessorWorkflows(...args: any[]): any;
  /** Get raw agent configuration. Forwarded to the underlying Agent. */
  toRawConfig(...args: any[]): any;
  /**
   * Send a signal to a thread. Forwarded to the underlying Agent; a signal that
   * wakes an idle thread starts the run through this agent's durable `stream()`.
   */
  sendSignal: Agent<any, any, TOutput>['sendSignal'];
  /** Send a state signal to a thread. Forwarded to the underlying Agent. */
  sendStateSignal: Agent<any, any, TOutput>['sendStateSignal'];
  /** Send a notification signal to a thread. Forwarded to the underlying Agent. */
  sendNotificationSignal: Agent<any, any, TOutput>['sendNotificationSignal'];
  /** Subscribe to a thread's runs. Forwarded to the underlying Agent. */
  subscribeToThread: Agent<any, any, TOutput>['subscribeToThread'];
  /** Get the active run id for a thread. Forwarded to the underlying Agent. */
  getActiveThreadRunId: Agent<any, any, TOutput>['getActiveThreadRunId'];
  /**
   * Abort the thread's active run, including on the Inngest worker executing it.
   * Returns `false` when there is no matching active run.
   */
  abortThreadStream: Agent<any, any, TOutput>['abortThreadStream'];
  /** @internal Thread abort for the server route; runs the Inngest override above. */
  __abortThreadStreamAcrossProcesses: Agent<any, any, TOutput>['__abortThreadStreamAcrossProcesses'];
  /** @internal Whether an open `untilIdle` stream on this agent handles a finished background task. */
  __untilIdleHandlesBackgroundTask: Agent<any, any, TOutput>['__untilIdleHandlesBackgroundTask'];
  /** @internal Wakes the thread for a finished background task unless an `untilIdle` stream on this agent handles it. */
  __notifyBackgroundTaskFinished: Agent<any, any, TOutput>['__notifyBackgroundTaskFinished'];
  /** Abort a run by id, including on the Inngest worker executing it. */
  abortRunStream: Agent<any, any, TOutput>['abortRunStream'];
  /**
   * Abort a run by id and resolve whether the abort was confirmed, locally or
   * by the Inngest worker executing it. Used by the server's run abort route.
   * @internal
   */
  __abortRunAcknowledged(runId: string): Promise<boolean>;
  /**
   * Resume a suspended durable run and return its streaming output. Routes
   * through {@link InngestAgent.resume}; requires `runId` in `streamOptions`.
   */
  resumeStream(resumeData: any, streamOptions?: any): Promise<MastraModelOutput<TOutput>>;
  /**
   * @deprecated Use `stream(messages, { untilIdle: true })` instead.
   *
   * Runs through the durable {@link InngestAgent.stream} with `untilIdle`, so
   * every turn executes on Inngest.
   */
  streamUntilIdle(
    messages: MessageListInput,
    streamOptions?: InngestAgentStreamOptions<TOutput> & { maxIdleMs?: number },
  ): Promise<InngestAgentStreamResult<TOutput>>;
  /**
   * @deprecated Use `resumeStream(resumeData, { runId, untilIdle: true })` instead.
   *
   * Runs through the durable {@link InngestAgent.resumeStream} with `untilIdle`;
   * requires `runId` in `streamOptions`.
   */
  resumeStreamUntilIdle(
    resumeData: any,
    streamOptions?: { runId?: string; maxIdleMs?: number } & Record<string, any>,
  ): Promise<MastraModelOutput<TOutput>>;
  /** Approve a pending tool call on a suspended durable run (via {@link InngestAgent.resumeStream}). */
  approveToolCall(
    options: { runId: string; toolCallId?: string } & Record<string, any>,
  ): Promise<MastraModelOutput<TOutput>>;
  /** Decline a pending tool call on a suspended durable run (via {@link InngestAgent.resumeStream}). */
  declineToolCall(
    options: { runId: string; toolCallId?: string; reason?: string } & Record<string, any>,
  ): Promise<MastraModelOutput<TOutput>>;
  /**
   * Approve or decline a pending tool call on a thread (used by Studio and the
   * `send-tool-approval` route). Resolves the suspended run like the base Agent,
   * then resumes it through the durable {@link InngestAgent.resumeStream}.
   */
  sendToolApproval: Agent<any, any, TOutput>['sendToolApproval'];
  /** Approve a pending tool call and drain the resumed run (via {@link InngestAgent.resumeGenerate}). */
  approveToolCallGenerate(
    options: { runId: string; toolCallId?: string } & Record<string, any>,
  ): Promise<FullOutput<TOutput>>;
  /** Decline a pending tool call and drain the resumed run (via {@link InngestAgent.resumeGenerate}). */
  declineToolCallGenerate(
    options: { runId: string; toolCallId?: string; reason?: string } & Record<string, any>,
  ): Promise<FullOutput<TOutput>>;
  /**
   * @internal Fork the agent for per-request overrides (used by the editor).
   * Returns a new InngestAgent wrapping a fork of the underlying Agent so the
   * fork keeps durable Inngest execution.
   */
  __fork(): InngestAgent<TOutput>;
  /** @internal Update the agent's model. Forwarded to the underlying Agent. */
  __updateModel(...args: any[]): any;
  /** @internal Reset to original model. Forwarded to the underlying Agent. */
  __resetToOriginalModel(...args: any[]): any;
  /** @internal Set logger. Forwarded to the underlying Agent. */
  __setLogger(...args: any[]): any;
  /** @internal Register primitives. Forwarded to the underlying Agent. */
  __registerPrimitives(...args: any[]): any;
  /** @internal Register Mastra instance. Forwarded to the underlying Agent. */
  __registerMastra(...args: any[]): any;
}

// =============================================================================
// Factory Function
// =============================================================================

/**
 * Create an Inngest-powered durable agent from a Mastra Agent.
 *
 * This factory function wraps a regular Mastra Agent with Inngest's durable
 * execution capabilities. The returned InngestAgent can be registered with
 * Mastra, and the required workflow will be automatically registered.
 *
 * @param options - Configuration options
 * @returns An InngestAgent that can be registered with Mastra
 *
 * @example
 * ```typescript
 * const agent = new Agent({
 *   id: 'my-agent',
 *   instructions: 'You are helpful',
 *   model: openai('gpt-4'),
 * });
 *
 * const durableAgent = createInngestAgent({ agent, inngest });
 *
 * const mastra = new Mastra({
 *   agents: { myAgent: durableAgent },
 * });
 * ```
 */
export function createInngestAgent<TOutput = undefined>(options: CreateInngestAgentOptions): InngestAgent<TOutput> {
  const {
    agent,
    inngest,
    id: idOverride,
    name: nameOverride,
    pubsub: customPubsub,
    cache,
    mastra: mastraOption,
    resolveToolPermission,
    durableRequestContextKeys,
    shouldPersistSnapshot,
    retries,
  } = options;

  if (shouldPersistSnapshot) {
    console.warn(
      `InngestAgent '${idOverride ?? agent.id}': ignoring the shouldPersistSnapshot option. ` +
        `Inngest's step memoization/replay owns durability, so InngestAgent always persists ` +
        `only 'suspended' and terminal snapshots (for human-in-the-loop resume).`,
    );
  }

  // Use provided id/name or fall back to agent.id/agent.name
  const agentId = idOverride ?? agent.id;
  const agentName = nameOverride ?? agent.name;

  // Track mastra instance - can be set later when registered with Mastra
  let mastra: Mastra | undefined = mastraOption;

  // Active untilIdle wrappers keyed by scope (threadId|resourceId)
  const activeStreamUntilIdle = new Map<string, () => void>();

  // Late-bound reference to the proxy so stream() can pass it to runDurableStreamUntilIdle
  let proxyRef: InngestAgent<TOutput> | undefined;

  // Create the durable workflow for this agent
  // Parent and nested workflow IDs are both namespaced to the public durable
  // agent ID. Mastra and Inngest therefore register every agent's complete
  // function tree without allowing one wrapper's transport/cache factory to
  // become the accidental owner for all durable agents.
  const workflowIds = createInngestDurableAgenticWorkflowIds(agentId);
  const workflow = createInngestDurableAgenticWorkflow({
    inngest,
    workflowIds,
    resolveToolPermission,
    retries,
  });

  // Track whether user provided a custom cache (if not, we'll inherit from mastra)
  let _customCache = cache || undefined;

  // Set up pubsub with lazy CachingPubSub creation
  // CachingPubSub is an internal implementation detail - users just configure cache and pubsub separately
  const innerPubsub: PubSub = customPubsub ?? new InngestPubSub(inngest, workflowIds.AGENTIC_LOOP);
  let _cachingPubsub: CachingPubSub | null = null;

  function resolveCache(): MastraServerCache {
    const resolved = _customCache ?? mastra?.serverCache ?? new InMemoryServerCache();
    _customCache = resolved;
    return resolved;
  }

  // Lazily create CachingPubSub for the agent.
  //
  // We always wrap the inner pubsub with CachingPubSub (mirroring the in-memory DurableAgent
  // at packages/core/src/agent/durable/durable-agent.ts#ensurePubsubInitialized). Without it,
  // `observe()` would only see live events: the bare InngestPubSub.subscribe streams from the
  // current point in the realtime channel, with no history replay, so reconnects and late
  // observers miss everything emitted before they attached.
  //
  // If the inner pubsub is already a CachingPubSub (e.g. a user passed `new Mastra({ pubsub })`
  // with their own caching layer), we reuse it instead of double-wrapping (issue #18148).
  function getPubsub(): CachingPubSub {
    if (!_cachingPubsub) {
      if (innerPubsub instanceof CachingPubSub) {
        if (!innerPubsub.indexedReplay) {
          throw new TypeError(
            'Inngest durable agents require CachingPubSub indexedReplay so agent observers and workflow lifecycle publishers share one exact replay log',
          );
        }
        _cachingPubsub = innerPubsub;
        _customCache = innerPubsub.cache;
      } else {
        _cachingPubsub = new CachingPubSub(innerPubsub, resolveCache(), {
          indexedReplay: INNGEST_WORKFLOW_LIFECYCLE_REPLAY,
          shouldCache: topic => !isRunLocalTopic(topic) && (cache !== false || !topic.startsWith('agent.stream.')),
        });
      }
    }
    return _cachingPubsub;
  }

  async function getPubsubOffset(runId: string): Promise<number> {
    const history = await getPubsub().getHistory(AGENT_STREAM_TOPIC(runId));
    // Event indices are cursors, not list positions, so the next one follows the newest.
    return history.reduce((next, { index = -1 }) => Math.max(next, index + 1), 0);
  }

  /**
   * Whether nothing will publish to the run again, so an observer can close.
   * Mirrors core `DurableAgent.#isObservationComplete`, minus run fencing and
   * execution leases, which the Inngest engine does not use.
   */
  async function isObservationComplete(runId: string): Promise<boolean> {
    try {
      const history = await getPubsub().getHistory(AGENT_STREAM_TOPIC(runId), 0);
      const latest = history.at(-1);
      if (latest) {
        const type = latest.type === AgentStreamEventTypes.CHUNK ? latest.data?.type : latest.type;
        return type === 'finish' || type === 'error' || type === 'abort';
      }
      if (getRunRegistryEntry(runId, mastra)) return false;
      const workflowsStore = await mastra?.getStorage()?.getStore('workflows');
      if (!workflowsStore) return true;
      for (const workflowName of [workflowIds.AGENTIC_LOOP, workflowIds.AGENTIC_EXECUTION]) {
        const snapshot = await workflowsStore.loadWorkflowSnapshot({ runId, workflowName });
        if (!snapshot) continue;
        // Unknown statuses stay observable, including suspension.
        if (!['success', 'failed', 'tripwire', 'canceled', 'bailed', 'skipped'].includes(snapshot.status)) {
          return false;
        }
      }
      return true;
    } catch {
      // Unavailable lifecycle evidence cannot prove that the producer is gone.
      return false;
    }
  }

  /**
   * The agent run span saved with a run that has no live span in this process (another process
   * started it, or it already finished here), so an observer still names the run's trace.
   * `undefined` when the run is untraced or its snapshot is gone. Never throws.
   */
  async function loadRunAgentSpan(runId: string): Promise<Span<SpanType.AGENT_RUN> | undefined> {
    try {
      const workflowsStore = await mastra?.getStorage()?.getStore('workflows');
      const snapshot = await workflowsStore?.loadWorkflowSnapshot({
        runId,
        workflowName: workflowIds.AGENTIC_LOOP,
      });
      const agentSpanData = (
        snapshot?.context?.input as { agentSpanData?: SpanSnapshot<SpanType.AGENT_RUN> } | undefined
      )?.agentSpanData;
      return agentSpanData ? mastra?.observability?.getSelectedInstance({})?.rebuildSpan(agentSpanData) : undefined;
    } catch {
      return undefined;
    }
  }

  /**
   * Arm the total timeout for one execution session (stream or resume) and compose it into the registry
   * entry's `abortSignal`, which co-located durable steps read. At the
   * deadline the run is reported failed: the stream gets one
   * `MastraTimeoutError` and the snapshot rows are deleted. A step on another
   * worker stops at the same deadline through the timer it arms from the
   * carried deadline. Mirrors core
   * `DurableAgent.#installAbortWithTotalTimeout` + `settleExecution`.
   * Returns the timer teardown (a no-op when no budget is configured) and the
   * segment's absolute deadline, which the segment's event carries to workers.
   */
  function armTotalTimeout(
    entry: { abortSignal?: AbortSignal; runtimeBindingId?: string },
    abortController: AbortController,
    runId: string,
    timeoutMs: number | undefined,
  ): { clear: () => void; deadline: RunDeadline | undefined } {
    const totalTimeout = createTimeoutAbortSignal({
      parentSignal: abortController.signal,
      timeoutMs,
      timeoutType: 'total',
      // Steps already holding `entry.abortSignal` must still see a later abort().
      detachParentOnCleanup: false,
    });
    entry.abortSignal = totalTimeout.signal;
    const deadline = timeoutMs !== undefined && timeoutMs > 0 ? { at: Date.now() + timeoutMs, timeoutMs } : undefined;
    void totalTimeout.timeoutPromise?.catch(async error => {
      // A worker in this process can abort the shared controller with its own copy of the
      // deadline a tick earlier; that is still this deadline, not a caller abort.
      if (!isMastraTimeoutError(error) || !isMastraTimeoutError(totalTimeout.signal?.reason)) return;
      // The worker owns span finalization and accumulated usage/output (OBS-754).
      // Ending caller copies here races that finalization.
      if (globalRunRegistry.get(runId) !== entry || entry.abortSignal !== totalTimeout.signal) return;
      await emitError(runId, error);
      await deleteRunSnapshots(runId, entry.runtimeBindingId);
    });
    return { clear: () => totalTimeout.cleanup(), deadline };
  }

  /**
   * The AGENT_RUN + MODEL_GENERATION pair a resumed execution reports under, nested under the run's
   * first pair in its trace, with its wire form for the workers' steps. `null` when the run is
   * untraced, span creation fails, or this core's steps would not end a carried pair. Never throws.
   */
  function openResumeSegment(
    runId: string,
    snapshot: WorkflowRunState | undefined,
    requestContext: RequestContext | undefined,
  ): { agentSpan: Span<SpanType.AGENT_RUN>; modelSpan?: AIModelGenerationSpan; carried: SegmentSpanData } | null {
    const input = snapshot?.context?.input as
      | { agentSpanData?: SpanSnapshot<SpanType.AGENT_RUN>; modelSpanData?: SpanSnapshot<SpanType.MODEL_GENERATION> }
      | undefined;
    const previous = input?.agentSpanData;
    if (!previous || !mastra?.observability || !carriesSegmentSpans()) return null;
    // The pair travels in the resume event and in every step the worker memoizes, so it leaves the
    // system prompt on the run's first span, as the core resume does.
    const { instructions: _instructions, ...attributes } = (previous.attributes ?? {}) as Record<string, unknown>;
    const { threadId, resourceId } = (previous.metadata ?? {}) as { threadId?: string; resourceId?: string };
    try {
      // An unsampled run saved a no-op span, which yields no lineage: its resume stays unsampled.
      const resumeFrom = getResumeTracingContext(previous);
      const resolvedVersionId = (
        agent as { toRawConfig?: () => { resolvedVersionId?: unknown } | undefined }
      ).toRawConfig?.()?.resolvedVersionId;
      const agentSpan = getOrCreateSpan({
        type: SpanType.AGENT_RUN,
        outcome: null,
        name: `agent run: '${agent.id}' (resumed)`,
        entityType: EntityType.AGENT,
        entityId: agent.id,
        entityName: agent.name,
        attributes,
        metadata: {
          runId,
          resourceId,
          threadId,
          resumed: true,
          ...(resumeFrom ? { resumedFromSpanId: previous.id } : {}),
          ...(typeof resolvedVersionId === 'string' ? { entityVersionId: resolvedVersionId } : {}),
        },
        resumeFrom,
        tracingPolicy: agent.getTracingPolicy?.(),
        tracingOptions: { traceId: previous.traceId, ...previous.traceState },
        traceState: previous.traceState,
        samplingDecision: !!resumeFrom,
        requestContext,
        mastra,
      });
      if (!agentSpan) return null;
      const modelSpan = agentSpan.createChildSpan({
        type: SpanType.MODEL_GENERATION,
        outcome: null,
        name: input.modelSpanData?.name ?? "llm: ''",
        attributes: input.modelSpanData?.attributes ?? {},
        metadata: { runId, resumed: true },
        tracingPolicy: agent.getTracingPolicy?.(),
        requestContext,
      });
      return {
        agentSpan,
        modelSpan,
        carried: {
          agentSpanData: agentSpan.snapshot?.() ?? agentSpan.exportSpan(),
          modelSpanData: modelSpan?.snapshot?.() ?? modelSpan?.exportSpan(),
          stepParentId: resolveExportedSpanId(modelSpan ?? agentSpan),
        },
      };
    } catch (error) {
      mastra?.getLogger?.()?.warn?.(`[InngestAgent] resume(${runId}) failed to open its spans: ${error}`);
      return null;
    }
  }

  /**
   * The request context a segment's event carries: the caller's, plus this segment's absolute
   * deadline (or none), so a worker that subscribes after the deadline's abort request went out
   * still stops at it.
   */
  function withSegmentDeadline(
    requestContext: Record<string, any>,
    deadline: RunDeadline | undefined,
  ): Record<string, any> {
    const { [RUN_DEADLINE_KEY]: _stale, ...rest } = requestContext;
    return deadline ? { ...rest, [RUN_DEADLINE_KEY]: deadline } : rest;
  }

  async function deleteRunSnapshots(runId: string, runtimeBindingId: string | undefined): Promise<void> {
    try {
      const workflowsStore = await mastra?.getStorage()?.getStore('workflows');
      const snapshot = await workflowsStore?.loadWorkflowSnapshot({ workflowName: workflowIds.AGENTIC_LOOP, runId });
      if (!runtimeBindingId || snapshot?.context?.input?.runtimeBindingId !== runtimeBindingId) return;
      await workflowsStore?.deleteWorkflowRunById({ runId, workflowName: workflowIds.AGENTIC_LOOP });
      await workflowsStore?.deleteWorkflowRunById({ runId, workflowName: workflowIds.AGENTIC_EXECUTION });
    } catch (error) {
      mastra?.getLogger?.()?.warn?.('Failed to delete Inngest durable agent snapshot rows', {
        agentId,
        runId,
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }
  /** The live lease of the resume holding the run's claim, if any. */
  async function liveResumeClaim(runId: string) {
    const owner = await (await resumeClaimStore(mastra))?.getRunOwnership({ runId: resumeClaimKey(runId, workflowIds.AGENTIC_LOOP) });
    return owner?.live ? owner : undefined;
  }

  /**
   * Claims a suspension read by `resume()` (`suspended` -> `running`) so no other resume, in this
   * process or another, dispatches it again (#27485, #27925). The lease is taken first and is the
   * mutex: a `running` snapshot without a live lease is a claim whose event never started, which
   * this resume takes over. Returns `undefined` when another resume got there first.
   */
  async function claimSuspension(
    runId: string,
    snapshot: { status?: WorkflowRunState['status']; timestamp?: number },
    toolCallId: string | undefined,
  ): Promise<{ fence?: RunFence; release: () => Promise<void> } | undefined> {
    const store = await resumeClaimStore(mastra);
    if (!store || !snapshot.status) return { release: async () => {} };
    const key = resumeClaimKey(runId, workflowIds.AGENTIC_LOOP);
    const owner = await store.getRunOwnership({ runId: key });
    if (owner?.live) return undefined;
    const ownerId = `${RESUME_CLAIM_PROCESS_ID}/${crypto.randomUUID()}/${toolCallId ?? ''}`;
    const lease = await store.claimRunOwnership({
      runId: key,
      ownerId,
      leaseMs: RESUME_CLAIM_DISPATCH_LEASE_MS,
      // Racing claimers read the same generation, so only one of them gets the lease.
      expectedGeneration: owner?.generation ?? 0,
    });
    if (!lease.acquired) return undefined;
    const fence = { runId: key, generation: lease.record.generation, ownerId };
    // The lease serializes agent segments. The run admits the snapshot atomically
    // with its operation hash and checkpoint, so it must still be suspended here.
    const current = await store.loadWorkflowSnapshot({ workflowName: workflowIds.AGENTIC_LOOP, runId });
    if (!current || current.timestamp !== snapshot.timestamp || current.status !== snapshot.status) {
      await store.releaseRunOwnership(fence);
      return undefined;
    }
    return {
      fence,
      release: async () => {
        if (!matchesRunFence(await store.getRunOwnership({ runId: key }), fence)) return;
        await store.releaseRunOwnership(fence);
      },
    };
  }

  /**
   * Throws unless this resume may wait for the live one holding the run: one resuming a different
   * call, or any resume once the holder's segment parked again in this process. Any other resume is a
   * duplicate, and waiting would hand its resume data to whatever the run suspends on next.
   */
  function assertMayWaitFor(owner: { ownerId: string }, runId: string, toolCallId: string | undefined) {
    const [ownerProcess, , ...label] = owner.ownerId.split('/');
    const ownerToolCallId = label.join('/');
    const parkedAgain =
      ownerProcess === RESUME_CLAIM_PROCESS_ID && !inFlightToolCallResumes.get(runId)?.has(ownerToolCallId);
    if (parkedAgain || (toolCallId && ownerToolCallId !== toolCallId)) return;
    throw resumeAlreadyClaimedError(agent.name, runId, toolCallId);
  }

  /**
   * Tool calls and text from before the suspension, seeded into the resumed stream
   * so its `toolCalls` and `text` include them without replaying their chunks.
   * Mirrors core `DurableAgent.#loadSuspendedIteration`. The outer suspension can persist
   * before the nested execution snapshot catches up, so wait until the nested
   * snapshot carries every suspended call rather than reading an earlier iteration.
   */
  async function loadSuspendedIteration(
    runId: string,
    suspendedSnapshot: { context?: Record<string, any>; resumeLabels?: Record<string, unknown> } | undefined,
    /** Nested snapshot already read for `suspendedSnapshot`, reused instead of a second read. */
    preloadedNestedSnapshot?: any,
  ): Promise<{ toolCalls: ToolCallChunk[]; resumedText?: { priorText: string; stepText: string } }> {
    const suspendedToolCallIds = Object.keys(suspendedSnapshot?.resumeLabels ?? {});
    if (suspendedToolCallIds.length === 0) return { toolCalls: [] };
    const workflowsStore = await mastra?.getStorage()?.getStore('workflows');
    if (!workflowsStore) return { toolCalls: [] };
    // Fork: the nested iteration workflow is registered and persisted under
    // this agent's per-owner id (createInngestDurableAgenticWorkflowIds), which
    // is also its step id in the loop snapshot.
    const nestedRunId =
      suspendedSnapshot?.context?.[workflowIds.AGENTIC_EXECUTION]?.suspendPayload?.__workflow_meta?.runId ?? runId;
    const load = () =>
      workflowsStore.loadWorkflowSnapshot({
        workflowName: workflowIds.AGENTIC_EXECUTION,
        runId: nestedRunId,
      });
    const isCurrent = (s: Awaited<ReturnType<typeof load>>) =>
      !!s && suspendedToolCallIds.every(id => !!s.resumeLabels?.[id]);
    let snapshot = preloadedNestedSnapshot ?? (await load());
    const deadline = Date.now() + RESUME_SNAPSHOT_WAIT_MS;
    while (!isCurrent(snapshot) && Date.now() < deadline) {
      await new Promise(resolve => setTimeout(resolve, RESUME_SNAPSHOT_POLL_MS));
      snapshot = await load();
    }
    if (!snapshot || !isCurrent(snapshot)) {
      throw new Error(
        `Cannot resume run ${runId}: the nested iteration snapshot does not contain suspended tool calls ` +
          `${suspendedToolCallIds.join(', ')}.`,
      );
    }
    const llmStep = snapshot.context?.[DurableStepIds.LLM_EXECUTION];
    if (llmStep?.status !== 'success') {
      throw new Error(
        `Cannot resume run ${runId}: the nested iteration snapshot does not contain completed LLM tool calls.`,
      );
    }
    // The nested input holds completed iterations; the LLM output holds the
    // current iteration, which has not reached the accumulator yet.
    const accumulatedSteps: { text?: string; finishReason?: string; toolCalls?: ToolCallChunk['payload'][] }[] =
      snapshot.context.input?.accumulatedSteps ?? [];
    const toolCalls: ToolCallChunk['payload'][] = [
      ...accumulatedSteps.flatMap(step => step.toolCalls ?? []),
      ...(llmStep.output?.toolCalls ?? []),
    ];
    const resumedText = {
      priorText: accumulatedSteps
        .filter(step => step.finishReason !== 'retry')
        .map(step => step.text ?? '')
        .join(''),
      stepText: llmStep.output?.text ?? '',
    };
    return {
      resumedText,
      toolCalls: toolCalls.map(toolCall => ({
        type: 'tool-call',
        runId,
        from: ChunkFrom.AGENT,
        payload: {
          toolCallId: toolCall.toolCallId,
          toolName: toolCall.toolName,
          args: toolCall.args,
          providerMetadata: toolCall.providerMetadata,
          providerExecuted: toolCall.providerExecuted,
          output: toolCall.output,
        },
      })),
    };
  }

  // Fork PubSub rule: with a caller-supplied pubsub, every topic (agent stream,
  // control and workflow events) goes through that exact transport. Without
  // one, each workflow keeps its local InngestPubSub, wrapped in a CachingPubSub
  // that shares the agent's cache so observe() can replay workflow writes.
  // The chained `.commit()` builder loses the InngestWorkflow subtype, so cast back.
  (workflow as unknown as InngestWorkflow).__setPubsubFactory(defaultPubsub => {
    // A caller-supplied transport is the live delivery contract for both
    // observers and workflow publishers. Sharing only its cache would make
    // events replayable after reconnect while starving observers that were
    // already attached to the caller's live transport.
    if (customPubsub) return getPubsub();
    // If the caller already supplied a CachingPubSub upstream, defer to it.
    if (defaultPubsub instanceof CachingPubSub) return defaultPubsub;
    // Ensure the agent's CachingPubSub (and its cache) is resolved so workflow
    // events and agent.stream events share the same history backend.
    getPubsub();
    return new CachingPubSub(defaultPubsub, resolveCache(), {
      indexedReplay: INNGEST_WORKFLOW_LIFECYCLE_REPLAY,
      // Run-local `workflow.events.v2.*` watch events carry cumulative step
      // results (often megabytes) and no other instance ever replays them, so
      // they bypass retention while still being delivered live over Inngest
      // realtime (upstream #21572 / issue #20646). This mirrors the in-memory
      // DurableAgent wiring in packages/core/src/agent/durable/durable-agent.ts.
      shouldCache: topic => !isRunLocalTopic(topic) && (cache !== false || !topic.startsWith('agent.stream.')),
    });
  });

  // Upstream: the agentic loop's legacy workflow watch events are internal
  // noise next to the agent stream; suppress them (lifecycle replay topics are
  // unaffected — WorkflowEventPolicyPubSub only filters workflow.events.v2.*).
  (workflow as unknown as InngestWorkflow).__setEmitWorkflowEvents(false);

  // Lazily resolve cache
  function getCache(): MastraServerCache | undefined {
    // Ensure pubsub is initialized (which resolves cache)
    getPubsub();
    return _customCache;
  }

  /**
   * Resolve the workflow instance used for durable dispatch.
   *
   * The public durable-agent examples register the wrapper with Mastra before
   * execution. Fail closed when that contract is missing: direct `inngest.send`
   * would bypass the run's persisted lifecycle tuple and deterministic event ID.
   */
  function getAdmittedWorkflow(): InngestWorkflow {
    if (!mastra || !mastra.getStorage()) {
      throw new TypeError(
        'Inngest durable-agent execution requires registration with a Mastra instance configured with workflow storage',
      );
    }

    let registeredWorkflow: unknown;
    try {
      registeredWorkflow = mastra.getWorkflow(workflowIds.AGENTIC_LOOP);
    } catch {
      // Normalize Mastra's registry lookup error to the durable-agent contract
      // exposed below.
    }
    if (!(registeredWorkflow instanceof InngestWorkflow)) {
      throw new TypeError(
        'Inngest durable-agent execution requires its durable workflow to be registered on the Mastra instance',
      );
    }

    const admittedWorkflow = workflow as InngestWorkflow;
    // This wrapper owns a deterministic per-agent workflow ID. Register the
    // local instance with the same Mastra storage before using InngestRun's
    // canonical admission path.
    admittedWorkflow.__registerMastra(mastra);
    return admittedWorkflow;
  }

  function requestContextFromEntries(entries: unknown): RequestContext {
    const requestContext = new RequestContext();
    if (!entries || typeof entries !== 'object' || Array.isArray(entries)) return requestContext;

    for (const [key, value] of Object.entries(entries)) {
      requestContext.set(key, value);
    }
    return requestContext;
  }

  /**
   * Make the worker resolver requirement part of the durable run contract.
   * Protocol-v3 workers that receive this marker deny when the configured
   * callback is unavailable. Versioned function IDs keep pre-v3 workers from
   * claiming these events because those workers don't understand the marker.
   */
  function requireWorkerPermissionResolver(workflowInput: any): void {
    if (!resolveToolPermission) return;
    workflowInput.options = {
      ...(workflowInput.options ?? {}),
      permissionPolicyRequired: true,
    };
  }

  /**
   * Remove the live permission closure before Inngest event/storage transport.
   * The JSON-safe marker is monotonic: a caller can require policy evaluation
   * on resume, but cannot clear a requirement persisted by the original run.
   */
  function prepareResumeRequestContext(
    input: RequestContext | undefined,
    requireToolPermissionPolicy: true | undefined,
    persistedEntries: unknown,
  ): RequestContext | undefined {
    const livePolicy = input?.get(TOOL_PERMISSION_POLICY_KEY);
    const policyRequired =
      resolveToolPermission !== undefined ||
      requireToolPermissionPolicy === true ||
      typeof livePolicy === 'function' ||
      (persistedEntries !== null &&
        typeof persistedEntries === 'object' &&
        !Array.isArray(persistedEntries) &&
        (persistedEntries as Record<string, unknown>)[TOOL_PERMISSION_POLICY_REQUIRED_KEY] === true);
    // Same monotonic marker for the awaited revalidation hook: its closure
    // never survives this transport, so the requirement must cross as data or
    // a resumed worker would execute without revalidation.
    const liveOnBeforeToolExecution = input?.get(ON_BEFORE_TOOL_EXECUTION_KEY);
    const hookRequired =
      typeof liveOnBeforeToolExecution === 'function' ||
      input?.get(ON_BEFORE_TOOL_EXECUTION_REQUIRED_KEY) === true ||
      (persistedEntries !== null &&
        typeof persistedEntries === 'object' &&
        !Array.isArray(persistedEntries) &&
        (persistedEntries as Record<string, unknown>)[ON_BEFORE_TOOL_EXECUTION_REQUIRED_KEY] === true);
    const persistedDurableEntries = snapshotDurableRequestContextEntries(
      requestContextFromEntries(persistedEntries),
      durableRequestContextKeys,
    );
    const freshDurableEntries = snapshotDurableRequestContextEntries(input, durableRequestContextKeys);
    const durableEntries = {
      ...(persistedDurableEntries ?? {}),
      ...(freshDurableEntries ?? {}),
    };
    if (Object.keys(durableEntries).length === 0 && !policyRequired && !hookRequired) return undefined;

    const transported = requestContextFromEntries(durableEntries);
    if (policyRequired) {
      transported.set(TOOL_PERMISSION_POLICY_REQUIRED_KEY, true);
    }
    if (hookRequired) {
      transported.set(ON_BEFORE_TOOL_EXECUTION_REQUIRED_KEY, true);
    }
    return transported;
  }

  /**
   * Trigger the workflow through InngestRun so lifecycle identity is admitted
   * before dispatch and the event receives its deterministic dispatch ID.
   */
  async function triggerWorkflow(
    runId: string,
    workflowInput: any,
    tracingOptions?: { traceId: string; parentSpanId: string },
    resourceId?: string,
    actor?: AgentExecutionOptions<TOutput>['actor'],
    deadline?: RunDeadline,
    contextSegment?: string,
  ): Promise<void> {
    const run = await getAdmittedWorkflow().createRun({ runId, resourceId });
    await run.startAsync({
      inputData: workflowInput,
      requestContext: requestContextFromEntries(withSegmentDeadline(
        { ...workflowInput.requestContextEntries, [DURABLE_CONTEXT_SEGMENT_KEY]: contextSegment },
        deadline,
      )),
      tracingOptions,
      actor,
    });
  }

  /**
   * Emit an error event to pubsub.
   *
   * Best-effort: callers fire-and-forget this on paths that are already
   * failing, so an unreachable pubsub must not turn error reporting into an
   * unhandled rejection.
   */
  async function emitError(runId: string, error: Error): Promise<void> {
    try {
      await emitErrorEvent(getPubsub(), runId, error);
    } catch (publishError) {
      mastra?.getLogger?.()?.warn?.('Failed to publish Inngest durable agent error event', {
        agentId,
        runId,
        error: publishError instanceof Error ? publishError.message : String(publishError),
      });
    }
  }

  async function resolveRuntimeBindingId(runId: string): Promise<string | undefined> {
    const localBinding = globalRunRegistry.get(runId)?.runtimeBindingId;

    try {
      const workflowsStore = await mastra?.getStorage()?.getStore('workflows');
      const snapshot = await workflowsStore?.loadWorkflowSnapshot({
        workflowName: workflowIds.AGENTIC_LOOP,
        runId,
      });
      const persistedBinding = snapshot?.context?.input?.runtimeBindingId;
      if (typeof persistedBinding === 'string' && persistedBinding.length > 0) return persistedBinding;
    } catch (error) {
      mastra?.getLogger?.()?.warn?.('Failed to resolve durable run binding for abort request', {
        agentId,
        runId,
        error: error instanceof Error ? error.message : String(error),
      });
    }
    return localBinding;
  }

  /**
   * Stop a run in whichever worker is executing it.
   *
   * An Inngest agent's steps run on Inngest's infrastructure, essentially never
   * in the process that called `stream()`. The local `AbortController` is
   * therefore invisible to the step worker, and on its own `abort()` cannot
   * stop anything. Publishing an abort request lets the worker flip its own
   * controller and unwind the run gracefully, emitting the terminal stream
   * event consumers wait on — which a hard workflow cancel would skip.
   *
   * Public abort handles surface dispatch failures so callers can retry. The
   * external AbortSignal bridge explicitly contains those rejections after the
   * warning is recorded because event listeners cannot return an awaitable
   * delivery result.
   */
  async function requestRemoteAbort(runId: string, runtimeBindingId: string | undefined): Promise<void> {
    if (!runtimeBindingId) {
      const error = new Error(`Cannot publish Inngest durable agent abort for ${runId} without a runtime binding`);
      mastra?.getLogger?.()?.warn?.(error.message, {
        agentId,
        runId,
      });
      throw error;
    }
    try {
      await publishAbortRequest(getPubsub(), runId, runtimeBindingId);
    } catch (error) {
      mastra?.getLogger?.()?.warn?.('Failed to publish Inngest durable agent abort request', {
        agentId,
        runId,
        error: error instanceof Error ? error.message : String(error),
      });
      throw error;
    }
  }

  // Recovery re-drives a run from Mastra's persisted snapshot. Inngest drives
  // these runs (re-invoking and replaying memoized steps when `retries` is
  // configured), so doing it here would race Inngest.
  const recoverNotSupportedError = (method: 'recover' | 'listActiveRuns') =>
    new MastraError({
      id: 'INNGEST_AGENT_RECOVER_NOT_SUPPORTED',
      domain: ErrorDomain.AGENT,
      category: ErrorCategory.USER,
      text: `InngestAgent.${method}() is not supported. Inngest owns durability for this agent: configure \`retries\` on createInngestAgent() to have Inngest re-invoke interrupted runs. Use observe(runId) to reconnect to a running run's stream.`,
      details: { status: 400, agentId, method },
    });

  /**
   * Stop `runId` wherever it is executing: the controller this process holds
   * for it, if any, plus the abort request that reaches the Inngest step
   * worker. Mirrors the `abort()` handed out with a stream result.
   */
  function abortDurableRun(runId: string): void {
    abortLocalController(runId);
    void resolveRuntimeBindingId(runId)
      .then(runtimeBindingId => requestRemoteAbort(runId, runtimeBindingId))
      .catch(() => {});
  }

  function abortLocalController(runId: string): void {
    const controller = getRunRegistryEntry(runId, mastra)?.abortController;
    if (controller && !controller.signal.aborted) {
      controller.abort(new Error('Aborted'));
    }
  }

  // Return the InngestAgent object (Agent methods are added by the Proxy below)
  const inngestAgent: Pick<
    InngestAgent<TOutput>,
    | 'id'
    | 'name'
    | 'agent'
    | 'inngest'
    | 'cache'
    | 'pubsub'
    | 'hasResumableStreams'
    | 'stream'
    | 'resume'
    | 'prepare'
    | 'observe'
    | 'recover'
    | 'listActiveRuns'
    | 'recoverActiveRuns'
    | '__getRunRecord'
    | 'generate'
    | 'resumeGenerate'
    | 'resumeStream'
    | 'streamUntilIdle'
    | 'resumeStreamUntilIdle'
    | 'approveToolCall'
    | 'declineToolCall'
    | 'sendToolApproval'
    | 'approveToolCallGenerate'
    | 'declineToolCallGenerate'
    | 'abortThreadStream'
    | '__abortThreadStreamAcrossProcesses'
    | '__untilIdleHandlesBackgroundTask'
    | '__notifyBackgroundTaskFinished'
    | 'abortRunStream'
    | '__abortRunAcknowledged'
    | '__fork'
    | 'getDurableWorkflows'
    | 'durableLoopWorkflowName'
    | '__setMastra'
  > = {
    get id() {
      return agentId;
    },

    // The loop workflow is registered and persisted under the per-owner id;
    // run lookups (e.g. server tool-call access checks) must use the same name.
    durableLoopWorkflowName: workflowIds.AGENTIC_LOOP,

    get name() {
      return agentName;
    },

    get agent() {
      return agent as Agent<any, any, TOutput>;
    },

    get inngest() {
      return inngest;
    },

    get cache() {
      return getCache();
    },

    get pubsub() {
      return getPubsub();
    },

    hasResumableStreams() {
      return true;
    },

    async stream(messages, streamOptions): Promise<InngestAgentStreamResult<TOutput>> {
      // Reserved request-context keys win over `memory` options, as in core.
      streamOptions = applyReservedMemoryContextKeys(streamOptions);
      // Delegate to the idle-loop wrapper when `untilIdle` is set.
      if (streamOptions?.untilIdle) {
        const { untilIdle, ...rest } = streamOptions;
        const maxIdleMs = typeof untilIdle === 'object' ? untilIdle.maxIdleMs : undefined;
        return runDurableStreamUntilIdle<TOutput>(proxyRef as any, messages, { ...rest, maxIdleMs } as any, {
          activeStreams: activeStreamUntilIdle,
          bgManager: mastra?.backgroundTaskManager,
        }) as Promise<InngestAgentStreamResult<TOutput>>;
      }

      // Inngest can move the next operation to another worker. Resolve the
      // effective defaults before preparation so a configured recovery budget
      // is rejected before memory, processors, spans, or dispatch side effects.
      const callerRequestContext = streamOptions?.requestContext;
      const defaultOptions = await agent.getDefaultOptions({
        requestContext: callerRequestContext ?? new RequestContext(),
      });
      const requestContext = callerRequestContext ?? defaultOptions.requestContext;
      assertInngestResponseRecoveryDisabled(streamOptions);
      assertInngestResponseRecoveryDisabled(defaultOptions);
      // Lifecycle callbacks configured as Agent defaults fire unless the caller
      // overrides them (upstream #26533), from the same single resolution.
      const callbackOptions = deepMerge(
        (defaultOptions ?? {}) as Record<string, unknown>,
        (streamOptions ?? {}) as Record<string, unknown>,
      ) as InngestAgentStreamOptions<TOutput>;

      // 1. Prepare for durable execution
      const preparation = await prepareForDurableExecution<TOutput>({
        agent: agent as Agent<string, any, TOutput>,
        messages,
        options: streamOptions as AgentExecutionOptions<TOutput>,
        resolvedDefaultOptions: defaultOptions as AgentExecutionOptions<TOutput>,
        ...(requestContext ? { requestContext } : {}),
        callScopes: (streamOptions as { scopes?: string[] } | undefined)?.scopes,
        runId: streamOptions?.runId,
        methodType: (streamOptions as any)?.__methodType ?? 'stream',
        durableRequestContextKeys,
        mastra,
        durableAgentId: agentId,
        durableAgentName: agentName,
      });

      const { runId, messageId, workflowInput, registryEntry, threadId, resourceId } = preparation;
      assertInngestResponseRecoveryDisabled(workflowInput.options);
      const runtimeBindingId = registryEntry.runtimeBindingId;
      if (!runtimeBindingId) {
        throw new TypeError(`Cannot start Inngest durable-agent run ${runId}: runtime binding is missing`);
      }

      // Override agentId and agentName in workflowInput with the durable agent's values
      workflowInput.agentId = agentId;
      workflowInput.agentName = agentName;
      requireWorkerPermissionResolver(workflowInput);
      const streamPubsub = getPubsub();

      // 1a. Install abort controller for this run. The controller is owned by
      // this InngestAgent instance; `result.abort()` flips it, the durable
      // LLM-execution step reads `abortSignal` off the global run registry
      // (when running in the same process) and the consumer stream closes via
      // an ABORT pubsub event when the inner catch detects the signal. If the
      // caller supplied an external signal, forward it onto the internal
      // controller so either source can cancel the run.
      const abortController = new AbortController();
      registryEntry.abortController = abortController;
      const contextSegment = crypto.randomUUID();
      registryEntry.requestContextSegment = contextSegment;
      const { clear: clearTotalTimeout, deadline: segmentDeadline } = armTotalTimeout(
        registryEntry,
        abortController,
        runId,
        callbackOptions.modelSettings?.timeout?.totalMs,
      );

      // 1b. Register non-serializable state on the global run registry so
      // workflow steps running in the same process can recover it. Admission
      // happens before external listener attachment so a duplicate run cannot
      // leak a listener or publish a tombstone for an execution that never won.
      registryEntry.messageList = preparation.messageList;
      registerGlobalRunRegistryEntry(runId, registryEntry);
      let detachExternalAbort = () => {};
      if (streamOptions?.abortSignal) {
        const external = streamOptions.abortSignal;
        const forwardExternalAbort = () => {
          abortController.abort((external as AbortSignal & { reason?: unknown }).reason);
          void requestRemoteAbort(runId, runtimeBindingId).catch(() => {});
        };
        if (external.aborted) {
          forwardExternalAbort();
        } else {
          external.addEventListener('abort', forwardExternalAbort, { once: true });
          detachExternalAbort = () => external.removeEventListener('abort', forwardExternalAbort);
        }
      }

      let initialStreamCleanup: (() => void) | undefined;
      try {
        // Preparation opens and exports the AGENT_RUN and MODEL_GENERATION
        // spans. Reuse them so preparation work and durable execution remain
        // on one trace.
        workflowInput.stepIndex = 0;
        // Track cleanup state and global registry entry lifecycle.
        let cleanedUp = false;
        const finalizeGlobalRegistry = () => {
          clearTotalTimeout();
          if (cleanedUp) return;
          cleanedUp = true;
          detachExternalAbort();
          deleteBoundRunRegistryEntry(runId, runtimeBindingId, abortController);
        };

        const closeStreamOnSuspend =
          (streamOptions as any)?.[CLOSE_ON_SUSPEND] === true || streamOptions?.closeOnSuspend === true;

        // 2. Create the durable agent stream (subscribes to pubsub)
        const {
          output,
          cleanup: streamCleanup,
          fail: failStream,
          ready,
        } = createDurableAgentStream<TOutput>({
          pubsub: streamPubsub,
          runId,
          messageId,
          model: {
            modelId: workflowInput.modelConfig.modelId,
            provider: workflowInput.modelConfig.provider,
            version: 'v3',
          },
          threadId,
          resourceId,
          structuredOutput: registryEntry.structuredOutput as StructuredOutputOptions<TOutput> | undefined,
          messageList: registryEntry.messageList,
          outputProcessors: registryEntry.outputProcessors,
          processorStates: registryEntry.processorStates,
          requestContext: registryEntry.requestContext,
          tracingContext: registryEntry.agentSpan ? { currentSpan: registryEntry.agentSpan } : undefined,
          onChunk: chunk => {
            // Upstream #27907: a parked segment is resumable; its observer's
            // signal must not abort the next segment.
            if (chunk.type === 'tool-call-approval' || chunk.type === 'tool-call-suspended') detachExternalAbort();
            return callbackOptions.onChunk?.(chunk);
          },
          onStepFinish: callbackOptions.onStepFinish,
          onFinish: async result => {
            try {
              await callbackOptions.onFinish?.(result);
            } finally {
              finalizeGlobalRegistry();
            }
          },
          onError: async errorArg => {
            try {
              await callbackOptions.onError?.(errorArg);
            } finally {
              finalizeGlobalRegistry();
            }
          },
          onSuspended: async data => {
            clearTotalTimeout();
            await callbackOptions.onSuspended?.(data);
          },
          onAbort: async data => {
            try {
              await (callbackOptions.onAbort as ((event: any) => void | Promise<void>) | undefined)?.(data);
            } finally {
              finalizeGlobalRegistry();
            }
          },
          onIterationComplete: callbackOptions.onIterationComplete
            ? async data => {
                await (callbackOptions.onIterationComplete as (ctx: any) => void | Promise<void>)?.(data);
              }
            : undefined,
          // Honour upstream's public option as well as the fork's internal symbol:
          // generate()/resumeGenerate() now pass `closeOnSuspend: true`.
          closeOnSuspend: closeStreamOnSuspend,
        });

        initialStreamCleanup = streamCleanup;

        // 2b. Register with the thread-stream runtime under the durable
        // wrapper's identity, mirroring DurableAgent: subscribeToThread /
        // sendSignal can find the run, and a signal-woken thread reservation is
        // released once the durable stream finishes. Uses the Mastra-level
        // pubsub (agent.getPubSub()), not the CachingPubSub carrying workflow
        // chunks. Registered before dispatch so a synchronous registration
        // rejection never leaves a triggered run behind. The returned promise
        // tracks terminal delivery (a suspended stream stays open) and is not
        // awaited, matching DurableAgent's `void registerRun`.
        // Claim the thread first, exactly like DurableAgent.stream(): the fork
        // runtime admits one run per thread and rejects registering over an
        // active run, so reserve (waiting out a cross-agent or same-agent run)
        // before registering.
        const runtimePubSub = agent.getPubSub();
        const optionMemory = streamOptions?.memory;
        const threadStreamOptions = {
          ...(streamOptions ?? {}),
          runId,
          memory: threadId
            ? {
                ...(optionMemory && typeof optionMemory === 'object' ? optionMemory : {}),
                thread: threadId,
                ...(resourceId ? { resource: resourceId } : {}),
              }
            : optionMemory,
        } as AgentExecutionOptions<TOutput> & { _threadRunReservationOwner?: boolean };
        let releaseThreadReservation = agentThreadStreamRuntime.reserveRun(threadStreamOptions, runtimePubSub, agentId);
        try {
          await agentThreadStreamRuntime.waitForCrossAgentThreadRun(
            proxyRef as unknown as Agent<any, any, any, any>,
            threadStreamOptions,
            runtimePubSub,
            Boolean(releaseThreadReservation),
          );
          // Read-only runs are outside the reservation protocol; retrying them
          // would spin forever (same guard as Agent.stream()).
          const threadMemory = threadStreamOptions.memory;
          const isReadOnlyThreadRun = Boolean(
            threadMemory &&
            typeof threadMemory === 'object' &&
            'options' in threadMemory &&
            (threadMemory as { options?: { readOnly?: boolean } }).options?.readOnly,
          );
          while (!releaseThreadReservation && threadId && !isReadOnlyThreadRun) {
            releaseThreadReservation = agentThreadStreamRuntime.reserveRun(threadStreamOptions, runtimePubSub, agentId);
            if (releaseThreadReservation) break;
            await agentThreadStreamRuntime.waitForThreadRunReservation(threadStreamOptions, runtimePubSub, agentId);
          }
          // A suspended run stays the thread's active run so a resume continues
          // it on the thread feed (upstream #25759).
          const threadRegistration = agentThreadStreamRuntime.registerRun(
            proxyRef as unknown as Agent<any, any, any, any>,
            output,
            threadStreamOptions,
            runtimePubSub,
            {
              continuation: closeStreamOnSuspend ? undefined : 'across-suspension',
              stepOwner: () => getBoundRunRegistryEntry(runId, runtimeBindingId, mastra),
            },
          );
          void threadRegistration?.catch(() => {});
        } catch (error) {
          releaseThreadReservation?.();
          streamCleanup();
          finalizeGlobalRegistry();
          throw error;
        }

        // 3. Wait for subscription to be established, then trigger workflow
        // Pass tracing options so workflow spans are children of the agent span
        const agentSpanData = workflowInput.agentSpanData as { traceId?: string; id?: string } | undefined;
        const tracingOptions =
          agentSpanData?.traceId && agentSpanData?.id
            ? { traceId: agentSpanData.traceId, parentSpanId: agentSpanData.id }
            : undefined;

        // Wait for subscription to be ready before triggering workflow
        // This prevents race conditions where events are published before subscription.
        // Track the trigger promise on the registry so generate() can await suspend
        // snapshot persistence before returning.
        const workflowExecution = ready.then(
          async () => {
            try {
              // Upstream #27943: only initial runs open a message; resume
              // continues the existing stream.
              await emitChunkEvent(streamPubsub, runId, {
                type: 'start',
                runId,
                from: ChunkFrom.AGENT,
                payload: { id: workflowInput.agentId, messageId },
              });
            } catch (error) {
              // Nothing was dispatched yet: definite non-admission, so release
              // the registry/listener state as for a failed subscription.
              finalizeGlobalRegistry();
              const failure = error instanceof Error ? error : new Error(String(error));
              await emitError(runId, failure).catch(() => {});
              await failStream(failure);
              return;
            }
            try {
              await persistDurableRunInput(runId, workflowInput, mastra);
              const reason = registryEntry.abortSignal?.reason;
              if (isMastraTimeoutError(reason) && reason !== abortController.signal.reason) {
                endRunSpansWithError(runId, reason);
                return;
              }
              await triggerWorkflow(runId, workflowInput, tracingOptions, resourceId, streamOptions?.actor, segmentDeadline, contextSegment);
            } catch (error) {
              // Dispatch acknowledgement can be ambiguous, so preserve the
              // binding and any abort tombstone for a possibly queued worker.
              const failure = error instanceof Error ? error : new Error(String(error));
              await emitError(runId, failure).catch(() => {});
              // Upstream #27943: fail the caller's stream even when the error
              // event could not be published.
              await failStream(failure);
            }
          },
          async error => {
            // Subscription setup failed before dispatch was attempted. This is
            // definite non-admission, so release the registry/listener state.
            finalizeGlobalRegistry();
            const failure = error instanceof Error ? error : new Error(String(error));
            await emitError(runId, failure).catch(() => {});
            await failStream(failure);
          },
        );
        const trackedEntry = getBoundRunRegistryEntry(runId, runtimeBindingId);
        if (trackedEntry) {
          trackedEntry.workflowExecution = workflowExecution;
        }

        // 4. Return stream result - attach extra properties to output for compatibility
        // This allows both destructuring { output, runId, cleanup } AND direct access to fullStream
        const cleanup = () => {
          streamCleanup();
          finalizeGlobalRegistry();
        };
        const abort = async (reason?: unknown) => {
          if (!abortController.signal.aborted) {
            abortController.abort(reason);
          }
          // The step worker is a different process — see `requestRemoteAbort`.
          await requestRemoteAbort(runId, runtimeBindingId);
        };
        const result = {
          output,
          runId,
          threadId,
          resourceId,
          traceId: output.traceId,
          spanId: output.spanId,
          cleanup,
          abort,
          // Also expose fullStream directly for server compatibility
          get fullStream() {
            return output.fullStream;
          },
          // Internal: stream-only cleanup for generate()/resumeGenerate() to
          // release the subscription on suspend without dropping the registry.
          [STREAM_CLEANUP]: streamCleanup,
        };

        return result as InngestAgentStreamResult<TOutput>;
      } catch (error) {
        clearTotalTimeout();
        initialStreamCleanup?.();
        detachExternalAbort();
        deleteBoundRunRegistryEntry(runId, runtimeBindingId, abortController);
        throw error;
      }
    },

    async resume(runId, resumeData, resumeOptions): Promise<InngestAgentStreamResult<TOutput>> {
      // PF-6995 (PF-6640 sync, split A): durable resume fence deferred. Like core DurableAgent.resume(),
      // Inngest resume keeps fork-main behaviour with no #27617 run-id fence: the thread runtime's
      // run-id-only fence could refuse a replacement execution that reuses the run id. PF-6995 tracks a
      // fence that names the stopped execution.
      // Delegate to the resume idle-loop wrapper when `untilIdle` is set.
      // After the resumed segment completes, the wrapper runs
      // `agent.stream([], ...)` continuations against the same thread until
      // pending background tasks settle.
      if (resumeOptions?.untilIdle) {
        const { untilIdle, ...rest } = resumeOptions;
        const maxIdleMs = typeof untilIdle === 'object' ? untilIdle.maxIdleMs : undefined;
        return runResumeDurableStreamUntilIdle<TOutput>(
          proxyRef as any,
          runId,
          resumeData,
          { ...rest, maxIdleMs } as any,
          {
            activeStreams: activeStreamUntilIdle,
            bgManager: mastra?.backgroundTaskManager,
          },
        ) as Promise<InngestAgentStreamResult<TOutput>>;
      }

      const releaseResumeReservation = reserveInngestResume(`${workflowIds.AGENTIC_LOOP}:${runId}`);
      try {
        const markedToolCallId = resumeOptions?.toolCallId ?? '';
        if (inFlightToolCallResumes.get(runId)?.has(markedToolCallId)) {
          // A mark outlives its resume when the segment died without a terminal event reaching this
          // process; its claim is no longer live then.
          if (!(await resumeClaimStore(mastra)) || (await liveResumeClaim(runId))) {
            throw resumeAlreadyClaimedError(agent.name, runId, resumeOptions?.toolCallId);
          }
          inFlightToolCallResumes.get(runId)?.delete(markedToolCallId);
        }

        const existingRegistryEntry = getRunRegistryEntry(runId, mastra);
        const priorExecution = existingRegistryEntry?.workflowExecution;

        // Settle the prior segment before reading its snapshot or event offset. Otherwise a late
        // suspension event can be replayed into the new segment and close it early.
        await priorExecution?.catch(() => {
          /* errors already handled by the prior segment */
        });

        // The suspension reaches the caller's stream before the loop's finalize step
        // persists the suspended snapshot. Resuming inside that window used to find no
        // suspended step and dispatch a fresh run whose input was the resume payload,
        // crashing with "Cannot read properties of undefined (reading 'threadId')" (#24749).
        // After a resume re-suspends, the stored snapshot is still the previous suspended
        // one until the new suspension is persisted, so a named tool call must also wait
        // for its label to appear rather than failing against the stale labels (#25158).
        const resumableSnapshot = (async (): Promise<{
          hasStore: boolean;
          snapshot?: any;
          nestedSnapshot?: any;
          ready?: boolean;
          held?: boolean;
        }> => {
          const workflowsStore = await mastra?.getStorage()?.getStore('workflows');
          if (!workflowsStore) return { hasStore: false };
          const loadSnapshot = async (): Promise<any> =>
            workflowsStore.loadWorkflowSnapshot({ workflowName: workflowIds.AGENTIC_LOOP, runId });
          const toolCallId = resumeOptions?.toolCallId;
          // Kept so loadSuspendedIteration reuses the nested read of the accepted snapshot.
          let nestedSnapshot: any;
          // Whether a live resume held the run at the last check.
          let held = false;
          // After a second suspension the nested execution snapshot can persist
          // before the outer one, leaving the outer snapshot `suspended` on the
          // previous call. Wait until the nested snapshot carries the outer labels.
          const isReady = async (s: any) => {
            nestedSnapshot = undefined;
            held = false;
            // A claim keeps the suspension paths it was taken on.
            const claimed = s?.status === 'running' && Object.keys(s.suspendedPaths ?? {}).length > 0;
            if (s?.status !== 'suspended' && !claimed) return false;
            const owner = await liveResumeClaim(runId);
            if (owner) {
              held = true;
              // A `suspended` run under a live claim parked again and is about to release it.
              if (s.status !== 'suspended') assertMayWaitFor(owner, runId, toolCallId);
              return false;
            }
            // A claim with no live lease never started its event, so this resume takes it over.
            if (claimed && !(await resumeClaimStore(mastra))) return false;
            if (toolCallId && !s.resumeLabels?.[toolCallId]) return false;
            // The engine persists a suspension more than once before the finalize step writes it last
            // with `activePaths: []`. A claim taken on an earlier write would be overwritten (#27925).
            if (s.activePaths?.length) return false;
            const labelIds = Object.keys(s.resumeLabels ?? {});
            if (labelIds.length === 0) return true;
            nestedSnapshot = await workflowsStore.loadWorkflowSnapshot({
              workflowName: workflowIds.AGENTIC_EXECUTION,
              runId:
                s.context?.[workflowIds.AGENTIC_EXECUTION]?.suspendPayload?.__workflow_meta?.runId ?? runId,
            });
            return !nestedSnapshot || labelIds.every(id => !!nestedSnapshot.resumeLabels?.[id]);
          };
          let snapshot: any = await loadSnapshot();
          const deadline = Date.now() + RESUME_SNAPSHOT_WAIT_MS;
          let ready: boolean;
          while (!(ready = await isReady(snapshot)) && Date.now() < deadline) {
            // The tool call may have been claimed by a resume that started alongside this one.
            assertToolCallResumeNotInFlight(agent.name, runId, toolCallId);
            await new Promise(resolve => setTimeout(resolve, RESUME_SNAPSHOT_POLL_MS));
            snapshot = await loadSnapshot();
          }
          return { hasStore: true, snapshot, nestedSnapshot, ready, held };
        })();
        // Storage failures surface through dispatch; don't let them go unhandled meanwhile.
        resumableSnapshot.catch(() => {});

        // Resolve defaults against the run's saved request context with the
        // caller's values on top, matching core `DurableAgent.resume`, so dynamic
        // defaults pick the same callbacks they did for the original run. A resume
        // in a fresh process has no registry entry, so use the suspended snapshot
        // that dispatch resumes from.
        // The run's user and token are left out, so they come only from this resume.
        const savedRequestContext = Object.entries(
          withoutLiveRequestKeys(
            existingRegistryEntry?.requestContext
              ? Object.fromEntries(existingRegistryEntry.requestContext.entries())
              : (await resumableSnapshot.catch(() => undefined))?.snapshot?.requestContext,
          ),
        );
        const callbackOptions = await withDefaultOptions(agent, {
          ...resumeOptions,
          requestContext: new RequestContext([
            ...savedRequestContext,
            ...(resumeOptions?.requestContext?.entries() ?? []),
          ]),
        });
        validateModelTimeoutSettings(callbackOptions.modelSettings?.timeout);
        const {
          hasStore,
          snapshot: suspendedSnapshot,
          nestedSnapshot,
          ready: snapshotReady,
          held,
        } = await resumableSnapshot;
        // A ready `running` snapshot is a claim whose event never started, which this resume takes over.
        const takeover = snapshotReady && suspendedSnapshot?.status === 'running';
        // Another resume's claim keeps the suspension paths; a run that never suspended has none. A
        // claim still held after the wait belongs to a live resume, so retrying later succeeds.
        if (
          held ||
          (!takeover &&
            suspendedSnapshot?.status === 'running' &&
            Object.keys(suspendedSnapshot.suspendedPaths ?? {}).length)
        ) {
          throw resumeAlreadyClaimedError(agent.name, runId, resumeOptions?.toolCallId);
        }
        if (hasStore && !takeover && suspendedSnapshot?.status !== 'suspended') {
          throw new NonRetriableError(
            `Cannot resume run ${runId}: it is not suspended` +
              (suspendedSnapshot?.status ? ` (status: ${suspendedSnapshot.status}).` : ' (no snapshot found).'),
          );
        }
        const runtimeBindingId = suspendedSnapshot?.context?.input?.runtimeBindingId;
        if (typeof runtimeBindingId !== 'string' || !runtimeBindingId) {
          throw new TypeError(`Cannot resume Inngest durable-agent run ${runId}: runtime binding is unavailable`);
        }
        getBoundRunRegistryEntry(runId, runtimeBindingId, mastra);
        // Resolve the suspended leaf before loading its history. Invalid or ambiguous
        // tool IDs should fail as non-resumable, not as missing nested history.
        const suspendedStepIds = suspendedSnapshot?.suspendedPaths ? Object.keys(suspendedSnapshot.suspendedPaths) : [];
        const resumeLabels: Record<string, { stepId?: string } | undefined> = suspendedSnapshot?.resumeLabels ?? {};
        const expandToLeafPath = (stepId: string): string[] => {
          const stepResult = (suspendedSnapshot?.context ?? {})[stepId];
          const nestedPath = stepResult?.suspendPayload?.__workflow_meta?.path;
          return Array.isArray(nestedPath) ? [stepId, ...nestedPath] : [stepId];
        };
        const toolCallId = resumeOptions?.toolCallId;
        let steps: string[];
        if (toolCallId) {
          const targetStepId = resumeLabels[toolCallId]?.stepId;
          // The nested run picks the parked call by this label; without it every parked call resumes (#27925).
          if (!targetStepId || (nestedSnapshot && !nestedSnapshot.resumeLabels?.[toolCallId])) {
            const available = Object.keys(resumeLabels);
            throw new NonRetriableError(
              `Cannot resume run ${runId}: no suspended tool call with id "${toolCallId}". ` +
                (available.length > 0
                  ? `Suspended tool call ids: ${available.join(', ')}.`
                  : `No tool calls are currently suspended.`),
            );
          }
          steps = expandToLeafPath(targetStepId);
        } else {
          const available = Object.keys(resumeLabels);
          if (suspendedStepIds.length > 1 || available.length > 1) {
            throw new NonRetriableError(
              `Cannot resume run ${runId}: more than one suspension is parked. ` +
                `Pass "toolCallId" to choose which suspended tool call to resume.` +
                (available.length > 0 ? ` Suspended tool call ids: ${available.join(', ')}.` : ''),
            );
          }
          steps = suspendedStepIds[0] ? expandToLeafPath(suspendedStepIds[0]) : [];
        }
        const resumeOffset = await getPubsubOffset(runId);
        // The resumed segment only receives new pubsub chunks, so output state from
        // before the suspension is restored from the suspended iteration snapshot.
        const { toolCalls: initialToolCalls, resumedText } = await loadSuspendedIteration(
          runId,
          suspendedSnapshot,
          nestedSnapshot,
        );

        // A warm resume holds tools built for an earlier request, which close over that request's
        // context and hooks (#25960). Build this caller's tools before claiming, so a failed build
        // rejects the resume and leaves the run parked for another caller.
        const callerTools =
          existingRegistryEntry && !existingRegistryEntry.isPlaceholder
            ? await (async () => {
                const snapshotMemoryInfo = (await resumableSnapshot.catch(() => undefined))?.snapshot?.context?.input
                  ?.messageListState?.memoryInfo as { threadId?: string; resourceId?: string } | undefined;
                const execOptions = callbackOptions as AgentExecutionOptions<TOutput>;
                return agent.getToolsForExecution({
                  toolsets: execOptions.toolsets,
                  clientTools: execOptions.clientTools,
                  threadId: resumeOptions?.threadId ?? snapshotMemoryInfo?.threadId,
                  resourceId: resumeOptions?.resourceId ?? snapshotMemoryInfo?.resourceId,
                  runId,
                  requestContext: callbackOptions.requestContext,
                  memoryConfig: execOptions.memory?.options,
                  autoResumeSuspendedTools: execOptions.autoResumeSuspendedTools,
                  // Resume options carry no delegation, so execOptions.delegation is only the
                  // agent default; the first call parked its own delegation on the entry.
                  delegation: existingRegistryEntry.delegation ?? execOptions.delegation,
                  hooks: resumeOptions?.hooks ?? execOptions.hooks,
                  // Build for the method that started the run, not from `closeOnSuspend` (#29436).
                  methodType: existingRegistryEntry.methodType ?? 'stream',
                  backgroundTaskEnabled: Boolean(existingRegistryEntry.backgroundTaskManager),
                  backgroundTaskPolicy: execOptions.backgroundTaskPolicy,
                  model: existingRegistryEntry.model,
                });
              })()
            : undefined;

        // Claimed before this resume touches the run's registry entry, which a concurrent winner uses.
        // Marked before claiming, so a resume in this process that sees the claim also sees the mark. A
        // resume without a tool call id is only told apart through a claim, so without one it stays unmarked.
        const markKey = toolCallId ?? ((await resumeClaimStore(mastra)) ? '' : undefined);
        const releaseToolCallMarker = markKey === undefined ? () => {} : markToolCallResume(runId, markKey);
        if (!releaseToolCallMarker) throw resumeAlreadyClaimedError(agent.name, runId, toolCallId);
        const claim = await claimSuspension(runId, suspendedSnapshot, toolCallId).catch(error => {
          releaseToolCallMarker();
          throw error;
        });
        if (!claim) {
          releaseToolCallMarker();
          // Unless the winner resumes this same tool call, wait for the run to suspend again.
          assertToolCallResumeNotInFlight(agent.name, runId, toolCallId);
          releaseResumeReservation();
          return proxyRef!.resume(runId, resumeData, resumeOptions);
        }

        // Install a fresh abort controller scoped to the resumed segment and
        // attach it to the run-registry entry so the durable LLM step (when
        // co-located) can react. The previous run's controller is no longer
        // relevant.
        // Forward the caller's signal to the local controller and also publish the
        // abort request: the step worker may be another process that never sees
        // this controller (mirrors `result.abort()`).
        const { controller: abortController, detach: stopForwardingAbort } = createRunAbortController(
          resumeOptions?.abortSignal,
          { onExternalAbort: () => void requestRemoteAbort(runId, runtimeBindingId).catch(() => {}) },
        );
        // Ensure a registry entry exists for this resumed segment. On Inngest,
        // a resume frequently runs in a fresh process where no prior stream()
        // entry is in memory — without this, the abort controller would be
        // silently dropped and the durable LLM step (when co-located) would
        // have nothing to react to.
        const previousEntry = existingRegistryEntry && { ...existingRegistryEntry };
        let existingEntry = existingRegistryEntry;
        if (!existingEntry) {
          existingEntry = {
            mastra,
            // Minimal placeholder fields. The durable LLM step recreates tools
            // and model from the workflow input; this slot exists primarily to
            // carry the abort controller across the resumed segment. The
            // explicit flag tells resolveRuntimeDependencies to rebuild runtime
            // state from the Mastra instance instead of trusting this entry.
            isPlaceholder: true,
            runtimeBindingId,
            tools: {},
            model: undefined as any,
          };
          registerGlobalRunRegistryEntry(runId, existingEntry);
        }
        existingEntry.abortController = abortController;
        // Steps and stream-side processors on this segment see the merged
        // context, as core `DurableAgent.resume` does.
        existingEntry.requestContext = callbackOptions.requestContext;
        existingEntry.requestContextRebuilt = false;
        // An ambiguous send must retry with the admitted metadata and operation hash.
        const admittedContext = takeover ? suspendedSnapshot.requestContext : undefined;
        const contextSegment = admittedContext?.[DURABLE_CONTEXT_SEGMENT_KEY] ?? crypto.randomUUID();
        existingEntry.requestContextSegment = contextSegment;
        // The resumed execution reports under its own span pair. The claim is held, so this resume is
        // the one the workers run; they end the pair where the run finishes or parks again.
        const resumeSegment = takeover
          ? undefined
          : openResumeSegment(runId, suspendedSnapshot, callbackOptions.requestContext);
        existingEntry.resumeAgentSpan = resumeSegment?.agentSpan;
        existingEntry.resumeModelSpan = resumeSegment?.modelSpan;
        // Fresh spans capture their own first-chunk clock, never an earlier resume's.
        existingEntry.resumeCompletionStartTime = undefined;
        existingEntry.resumeTimeToFirstTokenMs = undefined;
        // Re-arm the run-level budget for the resumed session, as core does: a
        // budget on the resume call wins, otherwise the original run's budget from
        // its registry entry (warm) or persisted workflow input (cold).
        const { clear: clearTotalTimeout, deadline: segmentDeadline } = armTotalTimeout(
          existingEntry,
          abortController,
          runId,
          callbackOptions.modelSettings?.timeout?.totalMs ??
            existingRegistryEntry?.timeoutTotalMs ??
            (await resumableSnapshot.catch(() => undefined))?.snapshot?.context?.input?.options?.modelSettings?.timeout
              ?.totalMs,
        );

        // Replace the paused step's tools with the caller's, as core DurableAgent.resume does: keep
        // processor-added tools rebuilt for this caller (#27544), take the caller's same-named tool
        // otherwise, and drop what the caller's build lacks. Later steps start from the caller's build,
        // and this process's steps adopt it rather than rebuilding for their segment.
        if (existingRegistryEntry && callerTools) {
          const stepTools = existingRegistryEntry.tools ?? {};
          const rebound = rebindProcessorTools(stepTools, callbackOptions.requestContext);
          const nextTools: Record<string, CoreTool> = {};
          for (const [name, tool] of Object.entries(stepTools)) {
            if (rebound[name] !== tool) nextTools[name] = rebound[name]!;
            else if (name in callerTools) nextTools[name] = callerTools[name]!;
          }
          existingRegistryEntry.tools = nextTools;
          existingRegistryEntry.baseTools = callerTools;
          existingRegistryEntry.requestTools = callerTools;
          existingRegistryEntry.toolsSegment = undefined;
          existingRegistryEntry.toolsRequestContext = undefined;
        }

        // Track cleanup state for the resumed segment so terminal events
        // (finish/error/abort/cleanup) always tear down the registry entry.
        let resumeCleanedUp = false;
        const finalizeResumeRegistry = () => {
          clearTotalTimeout();
          releaseToolCallMarker();
          if (resumeCleanedUp) return;
          resumeCleanedUp = true;
          stopForwardingAbort?.();
          // A run stopped by its deadline keeps executing until its in-flight step
          // returns. Keep its entry, whose signal is aborted, so the next
          // co-located step stops instead of calling the model again; the
          // registry TTL evicts it.
          if (isMastraTimeoutError(existingEntry.abortSignal?.reason)) return;
          deleteBoundRunRegistryEntry(runId, runtimeBindingId, abortController);
        };

        // The segment being resumed publishes its SUSPENDED event after its
        // snapshot is saved, so it can land after `resumeOffset`. Every real
        // re-suspension of this segment streams its own chunk first, so a
        // SUSPENDED event seen before any chunk belongs to the earlier segment
        // and must not close (or be reported by) this stream.
        let resumedChunkSeen = false;
        const resumeSegmentSpan = existingEntry.resumeAgentSpan ?? existingEntry.agentSpan;
        // Re-subscribe to the stream
        const {
          output,
          cleanup: streamCleanup,
          detach: detachStream,
          ready,
        } = createDurableAgentStream<TOutput>({
          pubsub: getPubsub(),
          runId,
          offset: resumeOffset,
          // Step-finish events carry only the response messages that changed; start from the full list.
          replayResponseMessagesBeforeOffset: true,
          initialToolCalls,
          messageId: crypto.randomUUID(),
          resumedText,
          model: {
            modelId: undefined,
            provider: undefined,
            version: 'v3',
          },
          threadId: resumeOptions?.threadId,
          resourceId: resumeOptions?.resourceId,
          structuredOutput: existingEntry.structuredOutput as StructuredOutputOptions<TOutput> | undefined,
          messageList: existingEntry.messageList,
          outputProcessors: existingEntry.outputProcessors,
          processorStates: existingEntry.processorStates,
          requestContext: callbackOptions.requestContext,
          tracingContext: resumeSegmentSpan ? { currentSpan: resumeSegmentSpan } : undefined,
          onChunk: chunk => {
            resumedChunkSeen = true;
            if (chunk.type === 'tool-call-approval' || chunk.type === 'tool-call-suspended') {
              stopForwardingAbort?.();
              // The call parked again, so approving it again is not a duplicate. This runs before the
              // caller reads the chunk.
              if (!toolCallId || chunk.payload.toolCallId === toolCallId) releaseToolCallMarker();
            }
            return callbackOptions.onChunk?.(chunk);
          },
          onStepFinish: callbackOptions.onStepFinish,
          onFinish: async result => {
            try {
              await callbackOptions.onFinish?.(result);
            } finally {
              finalizeResumeRegistry();
            }
          },
          onError: async errorArg => {
            try {
              await callbackOptions.onError?.(errorArg);
            } finally {
              finalizeResumeRegistry();
            }
          },
          onSuspended: async data => {
            if (!resumedChunkSeen) return;
            clearTotalTimeout();
            releaseToolCallMarker();
            try {
              await callbackOptions.onSuspended?.(data);
            } finally {
              if (resumeOptions?.closeOnSuspend) detachStream();
            }
          },
          onAbort: async data => {
            try {
              await (callbackOptions.onAbort as ((event: any) => void | Promise<void>) | undefined)?.(data);
            } finally {
              finalizeResumeRegistry();
            }
          },
          // Closing on suspend is handled in onSuspended above.
          closeOnSuspend: false,
        });

        // Set when the run is not resumable: that rejection belongs to this caller only
        // and must not be published to the run's shared stream topic, which would close
        // the original run's stream too.
        let notResumable = false;
        let sendStarted = false;
        const didThreadRunPublishTerminal = agentThreadStreamRuntime.captureThreadRunTerminalPublish(
          runId,
          agent.getPubSub(),
        );

        const dispatch = ready.then(async () => {
          const snapshot = suspendedSnapshot;
          const requestContext = prepareResumeRequestContext(
            resumeOptions?.requestContext,
            resumeOptions?.requireToolPermissionPolicy,
            snapshot.requestContext,
          )?.toJSON() ?? {};
          try {
            keepSuspendedRunScopes(snapshot, requestContext, resumeOptions);
          } catch (error) {
            // A scope rejection belongs to this caller; the parked run stays resumable.
            notResumable = true;
            throw error;
          }
          carrySegmentSpans(
            requestContext,
            runId,
            admittedContext?.mastra__durableSegments?.[runId] ?? resumeSegment?.carried ?? null,
          );
          const tracingOptions = snapshot?.tracingContext
            ? {
                traceId: snapshot.tracingContext.traceId,
                parentSpanId: snapshot.tracingContext.spanId,
              }
            : undefined;

          const run = (await getAdmittedWorkflow().createRun({
            runId,
            resourceId: resumeOptions?.resourceId,
          })) as InngestRun;
          await run.resumeAsync({
            __onResumeAdmitted: () => {
              sendStarted = true;
            },
            resumeData,
            step: steps,
            label: toolCallId,
            __resumeClaim: claim.fence,
            requestContext: requestContextFromEntries(withSegmentDeadline(
              { ...requestContext, [DURABLE_CONTEXT_SEGMENT_KEY]: contextSegment },
              admittedContext?.[RUN_DEADLINE_KEY] ?? segmentDeadline,
            )),
            __requestContextMode: 'replace',
            actor: resumeOptions?.actor,
            tracingOptions,
          });
        });

        // The registry tracks the whole dispatch, including pre-admission failures.
        const workflowExecution = dispatch.catch(error => {
          // A send without an acknowledgement may still execute. A terminal
          // stream error would retire its binding before the worker can use it.
          if (!notResumable && !sendStarted) void emitError(runId, error);
        });
        existingEntry.workflowExecution = workflowExecution;

        // Await the dispatch itself (not workflow completion) so a failure to hand the
        // resume event to Inngest rejects the caller. Previously it was fire-and-forget:
        // resume() resolved successfully while the run stayed parked and resumable, and
        // the only signal was a terminal error on the stream.
        try {
          await dispatch;
        } catch (error) {
          // A run that was never resumed must not keep its registry entry or stream
          // subscription, otherwise a later resume of the same runId is blocked.
          streamCleanup();
          if (sendStarted) {
            // Keep the worker's binding and abort controller until the lease
            // expires or that execution completes.
            releaseToolCallMarker();
          } else if (previousEntry && existingEntry.abortController === abortController) {
            clearTotalTimeout();
            releaseToolCallMarker();
            stopForwardingAbort();
            for (const key of Object.keys(existingEntry)) {
              if (!Object.hasOwn(previousEntry, key)) Reflect.deleteProperty(existingEntry, key);
            }
            Object.assign(existingEntry, previousEntry);
          } else {
            finalizeResumeRegistry();
          }
          // A failed send may still have reached Inngest, so the claim stays until its lease lapses and a
          // later resume takes it over, and the pair stays open for the worker that may yet end it. A
          // failure before sending hands the suspension straight back and ends the pair here.
          if (!sendStarted) {
            const failure = getErrorFromUnknown(error);
            for (const span of [resumeSegment?.modelSpan, resumeSegment?.agentSpan]) {
              span?.error({ error: failure, ...executionFailureTermination(failure), endSpan: true });
            }
            await claim
              .release()
              .catch(releaseError =>
                mastra
                  ?.getLogger?.()
                  ?.warn?.(`[InngestAgent] resume(${runId}) failed to release its claim`, releaseError),
              );
          }
          throw error;
        }

        const resumeMemory = (
          resumeOptions as InngestAgentResumeOptions<TOutput> & {
            memory?: AgentExecutionOptions<TOutput>['memory'];
          }
        )?.memory;
        const thread = resumeOptions?.threadId ?? resumeMemory?.thread;
        const resumeStreamOptions = {
          ...(resumeOptions ?? {}),
          runId,
          ...(thread
            ? {
                memory: {
                  ...(resumeMemory ?? {}),
                  thread,
                  resource: resumeMemory?.resource ?? resumeOptions?.resourceId,
                },
              }
            : {}),
        } as AgentExecutionOptions<TOutput>;
        const continued = agentThreadStreamRuntime.continueRun(
          proxyRef as unknown as Agent<any, any, any, any>,
          output,
          resumeStreamOptions,
          agent.getPubSub(),
        );
        const terminalPublishedDuringDispatch = !resumeOptions?.closeOnSuspend && didThreadRunPublishTerminal?.();
        if (!continued && !terminalPublishedDuringDispatch) {
          await agentThreadStreamRuntime.registerRun(
            proxyRef as unknown as Agent<any, any, any, any>,
            output,
            resumeStreamOptions,
            agent.getPubSub(),
            {
              continuation: resumeOptions?.closeOnSuspend ? undefined : 'across-suspension',
              stepOwner: () => getBoundRunRegistryEntry(runId, runtimeBindingId, mastra),
            },
          );
        }

        const abort = async (reason?: unknown) => {
          if (!abortController.signal.aborted) {
            abortController.abort(reason);
          }
          // The step worker is a different process — see `requestRemoteAbort`.
          await requestRemoteAbort(runId, runtimeBindingId);
        };

        const cleanup = () => {
          streamCleanup();
          finalizeResumeRegistry();
        };

        return {
          output,
          get fullStream() {
            return output.fullStream as ReadableStream<any>;
          },
          runId,
          threadId: resumeOptions?.threadId,
          resourceId: resumeOptions?.resourceId,
          traceId: output.traceId,
          spanId: output.spanId,
          cleanup,
          abort,
          // Internal: stream-only cleanup for resumeGenerate() to release the
          // subscription on suspend without dropping the resumed registry entry.
          [STREAM_CLEANUP]: streamCleanup,
        } as InngestAgentStreamResult<TOutput>;
      } finally {
        releaseResumeReservation();
      }
    },

    async prepare(messages, prepareOptions) {
      const callerRequestContext = prepareOptions?.requestContext;
      const defaultOptions = await agent.getDefaultOptions({
        requestContext: callerRequestContext ?? new RequestContext(),
      });
      const requestContext = callerRequestContext ?? defaultOptions.requestContext;
      assertInngestResponseRecoveryDisabled(prepareOptions);
      assertInngestResponseRecoveryDisabled(defaultOptions);
      const preparation = await prepareForDurableExecution<TOutput>({
        agent: agent as Agent<string, any, TOutput>,
        messages,
        options: prepareOptions,
        callScopes: (prepareOptions as { scopes?: string[] } | undefined)?.scopes,
        resolvedDefaultOptions: defaultOptions as AgentExecutionOptions<TOutput>,
        ...(requestContext ? { requestContext } : {}),
        durableRequestContextKeys,
        mastra,
        durableAgentId: agentId,
        durableAgentName: agentName,
      });

      assertInngestResponseRecoveryDisabled(preparation.workflowInput.options);

      // Override with durable agent's id/name
      preparation.workflowInput.agentId = agentId;
      preparation.workflowInput.agentName = agentName;
      requireWorkerPermissionResolver(preparation.workflowInput);

      return {
        runId: preparation.runId,
        messageId: preparation.messageId,
        workflowInput: preparation.workflowInput,
        threadId: preparation.threadId,
        resourceId: preparation.resourceId,
      };
    },

    async recover() {
      throw recoverNotSupportedError('recover');
    },

    async listActiveRuns() {
      throw recoverNotSupportedError('listActiveRuns');
    },

    async recoverActiveRuns() {
      return { recovered: [], succeeded: 0, failed: 0 };
    },

    async __getRunRecord(runId) {
      // Inngest runs publish no core run record. Their loop row is written as `running`
      // before dispatch and replaced by the engine once the run suspends or ends, so it
      // carries the same owner and lifecycle a run record would.
      const workflowsStore = await mastra?.getStorage()?.getStore('workflows');
      const snapshot = await workflowsStore?.loadWorkflowSnapshot({
        workflowName: workflowIds.AGENTIC_LOOP,
        runId,
      });
      const input = snapshot?.context?.input as
        | { agentId?: string; state?: { threadId?: string; resourceId?: string } }
        | undefined;
      if (!snapshot || !input || input.agentId !== agentId) return undefined;
      const parked =
        snapshot.status === 'suspended' ||
        (snapshot.status === 'running' && Object.keys(snapshot.suspendedPaths ?? {}).length > 0);
      const live = ['running', 'waiting', 'pending'].includes(snapshot.status);
      return {
        agentId,
        runId,
        threadId: input.state?.threadId,
        resourceId: input.state?.resourceId,
        status: parked ? 'suspended' : live ? 'running' : 'finished',
        updatedAt: snapshot.timestamp,
      };
    },

    async observe(runId, observeOptions) {
      const runtimeBindingId = await resolveRuntimeBindingId(runId);
      const observedEntry = getRunRegistryEntry(runId, mastra);
      const observedAgentSpan =
        observedEntry?.resumeAgentSpan ?? observedEntry?.agentSpan ?? (await loadRunAgentSpan(runId));

      // Create the stream subscription with offset support
      const stream = createDurableAgentStream<TOutput>({
        pubsub: getPubsub(),
        runId,
        messageId: crypto.randomUUID(),
        model: {
          modelId: undefined,
          provider: undefined,
          version: 'v3',
        },
        offset: observeOptions?.offset,
        replayResponseMessagesBeforeOffset: true,
        idleTimeoutMs: observeOptions?.idleTimeoutMs,
        isAlive: observeOptions?.isAlive,
        structuredOutput: observedEntry?.structuredOutput as StructuredOutputOptions<TOutput> | undefined,
        tracingContext: observedAgentSpan ? { currentSpan: observedAgentSpan } : undefined,
        onChunk: observeOptions?.onChunk,
        onStepFinish: observeOptions?.onStepFinish,
        onFinish: observeOptions?.onFinish,
        onError: observeOptions?.onError,
        onSuspended: observeOptions?.onSuspended,
      });
      const { output, cleanup: streamCleanup, ready, detach } = stream;

      // As in core `DurableAgent.observe()`: this output belongs to this
      // observer alone, so a consumer that stops reading fullStream detaches
      // the pubsub subscription instead of leaving it open.
      //
      // Kept inline rather than using core's `detachFullStreamOnEnd`: the
      // `@mastra/core` peer range admits published versions (1.83.0-alpha.7
      // through .9) that do not export it, which would fail at module load.
      // Migrate this call site once a released core supplies the export.
      const baseFullStream = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(output), 'fullStream')!.get!;
      Object.defineProperty(output, 'fullStream', {
        configurable: true,
        get(this: typeof output) {
          // `this` is the real instance (the destructurable proxy reads getters
          // with its target as receiver); the proxy itself can't reach private fields.
          const reader = (baseFullStream.call(this) as ReadableStream<ChunkType<TOutput>>).getReader();
          return new ReadableStream<ChunkType<TOutput>>({
            async pull(controller) {
              let result: Awaited<ReturnType<typeof reader.read>>;
              try {
                result = await reader.read();
              } catch (error) {
                detach();
                throw error;
              }
              if (result.done) {
                detach();
                controller.close();
              } else {
                controller.enqueue(result.value);
              }
            },
            cancel(reason) {
              detach();
              return reader.cancel(reason);
            },
          });
        },
      });

      // Reconcile only after subscribing, so a completion racing attachment is
      // not lost: close at once when nothing will publish to the run again.
      try {
        await ready;
        await stream.waitForEventDelivery();
        const reconciledVersion = stream.activityVersion;
        if ((await isObservationComplete(runId)) && stream.activityVersion === reconciledVersion) detach();
      } catch (error) {
        detach();
        throw error;
      }

      // `observe()` does not own the run, but it can still stop it by publishing
      // an abort request, which reaches the worker actually executing it. The
      // observation stays open until the run publishes its abort finish.
      const abort = async (_reason?: unknown) => {
        streamCleanup();
        await requestRemoteAbort(runId, runtimeBindingId);
        if (agentThreadStreamRuntime.isRunParked(runId, agent.getPubSub())) agent.abortRunStream(runId);
      };

      return {
        output,
        get fullStream() {
          return output.fullStream as ReadableStream<any>;
        },
        runId,
        traceId: output.traceId,
        spanId: output.spanId,
        cleanup: streamCleanup,
        detach,
        abort,
      };
    },

    async generate(messages, generateOptions): Promise<FullOutput<TOutput>> {
      // Delegate to stream() with `methodType: 'generate'` and `closeOnSuspend`
      // so that getFullOutput() resolves promptly on suspend (mirroring
      // DurableAgent.generate). We do NOT pass `untilIdle` through — generate
      // is a one-shot drain, not an idle loop.
      const { untilIdle, ...rest } = generateOptions ?? {};
      void untilIdle;
      const streamOpts = {
        ...rest,
        closeOnSuspend: true,
        __methodType: 'generate',
      } as InngestAgentStreamOptions<TOutput>;
      const result = await proxyRef!.stream(messages, streamOpts);

      let suspended = false;
      try {
        const fullOutput = (await result.output.getFullOutput()) as FullOutput<TOutput>;
        if (fullOutput.error) {
          throw fullOutput.error;
        }
        suspended = fullOutput.finishReason === 'suspended';
        // On suspend, wait for the workflow trigger promise so the suspend
        // snapshot has landed before returning — otherwise a follow-up
        // resumeGenerate() may race the storage write.
        if (suspended) {
          await getRunRegistryEntry(result.runId, mastra)?.workflowExecution;
        }
        if (!fullOutput.runId) {
          (fullOutput as { runId?: string }).runId = result.runId;
        }
        return fullOutput;
      } finally {
        // Always release the local stream subscription. On suspend, keep the
        // registry entry alive so resumeGenerate() can pick it up; other
        // outcomes run the full public cleanup (which also finalizes the
        // registry).
        if (suspended) {
          const streamOnlyCleanup = (result as unknown as { [STREAM_CLEANUP]?: () => void })[STREAM_CLEANUP];
          streamOnlyCleanup?.();
        } else {
          result.cleanup();
        }
      }
    },

    async resumeGenerate(...args: unknown[]): Promise<FullOutput<TOutput>> {
      const {
        runId,
        resumeData,
        options: resumeOptions,
      } = normalizeResumeGenerateArgs<InngestAgentResumeOptions<TOutput>>(args);
      // `resumeGenerate` is a one-shot drain; strip `untilIdle` so the
      // underlying resume() never delegates to the idle-loop wrapper.
      const { untilIdle, ...rest } = resumeOptions;
      void untilIdle;
      const result = await proxyRef!.resume(runId, resumeData, {
        ...rest,
        closeOnSuspend: true,
      } as InngestAgentResumeOptions<TOutput>);

      let suspended = false;
      try {
        const fullOutput = (await result.output.getFullOutput()) as FullOutput<TOutput>;
        if (fullOutput.error) {
          throw fullOutput.error;
        }
        suspended = fullOutput.finishReason === 'suspended';
        if (suspended) {
          await getRunRegistryEntry(result.runId, mastra)?.workflowExecution;
        }
        if (!fullOutput.runId) {
          (fullOutput as { runId?: string }).runId = result.runId;
        }
        return fullOutput;
      } finally {
        if (suspended) {
          const streamOnlyCleanup = (result as unknown as { [STREAM_CLEANUP]?: () => void })[STREAM_CLEANUP];
          streamOnlyCleanup?.();
        } else {
          result.cleanup();
        }
      }
    },

    async resumeStream(resumeData, streamOptions) {
      const runId = streamOptions?.runId;
      if (!runId) {
        throw new Error('resumeStream() on InngestAgent requires a runId in streamOptions.');
      }
      const { runId: _runId, ...resumeOptions } = streamOptions;
      const result = await proxyRef!.resume(runId, resumeData, {
        ...resumeOptions,
        // Close the stream when the run re-suspends so callers' loops terminate.
        closeOnSuspend: resumeOptions.closeOnSuspend ?? true,
      } as InngestAgentResumeOptions<TOutput>);
      return result.output;
    },

    // Without these, the Proxy forwards the deprecated shims to the wrapped
    // Agent, which runs the idle loop in-process and never creates an Inngest run.
    async streamUntilIdle(messages, streamOptions) {
      const { maxIdleMs, ...options } = streamOptions ?? {};
      return proxyRef!.stream(messages, {
        ...options,
        untilIdle: maxIdleMs === undefined ? true : { maxIdleMs },
      });
    },

    async resumeStreamUntilIdle(resumeData, streamOptions) {
      const { maxIdleMs, ...options } = streamOptions ?? {};
      return proxyRef!.resumeStream(resumeData, {
        ...options,
        untilIdle: maxIdleMs === undefined ? true : { maxIdleMs },
      });
    },

    async approveToolCall(options) {
      return proxyRef!.resumeStream({ approved: true }, options);
    },

    async declineToolCall(options) {
      const { reason, ...resumeOptions } = options;
      return proxyRef!.resumeStream({ approved: false, ...(reason !== undefined ? { reason } : {}) }, resumeOptions);
    },

    // The base Agent's sendToolApproval resumes through its in-process path,
    // which looks up the snapshot under the non-durable workflow name.
    async sendToolApproval(options) {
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

      // Message continuations start a new turn; pass the durable wrapper so
      // the runtime calls its stream() and tracks the turn under proxyRef.
      if (messages && approved) {
        const continuation = agentThreadStreamRuntime.continueWithMessages(
          proxyRef as unknown as Agent<any, any, any, any>,
          messages,
          {
            resourceId,
            threadId,
            runId: executionOptions.runId,
            streamOptions: deepMerge(
              (streamOptions ?? {}) as Record<string, any>,
              executionOptions as Record<string, any>,
            ) as AgentExecutionOptions<any>,
          },
          agent.getPubSub(),
        );
        return { accepted: continuation.accepted, runId: continuation.runId, toolCallId: options.toolCallId };
      }

      let runId = executionOptions.runId ?? agent.getActiveThreadRunId({ threadId, resourceId });
      let suspendedRun: Awaited<ReturnType<typeof agent.listSuspendedRuns>>['runs'][number] | undefined;
      if (!runId) {
        // listSuspendedRuns also queries this agent's durableLoopWorkflowName.
        let runs: Awaited<ReturnType<typeof agent.listSuspendedRuns>>['runs'] = [];
        try {
          ({ runs } = await agent.listSuspendedRuns({ threadId, resourceId }));
        } catch (error) {
          if (!(error instanceof MastraError) || error.id !== 'AGENT_LIST_SUSPENDED_RUNS_NO_STORAGE') {
            throw error;
          }
        }
        const matchingRuns = options.toolCallId
          ? runs.filter(run => run.toolCalls.some(toolCall => toolCall.toolCallId === options.toolCallId))
          : runs;
        if (matchingRuns.length > 1) {
          throw new MastraError({
            id: 'AGENT_SEND_TOOL_APPROVAL_AMBIGUOUS_SUSPENDED_RUNS',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.USER,
            text:
              `Agent "${agent.name}" sendToolApproval() found ${matchingRuns.length} suspended runs for thread "${threadId}". ` +
              `Pass a toolCallId to disambiguate, or resume a specific run with approveToolCall()/declineToolCall() and an explicit runId.`,
            details: {
              threadId,
              resourceId,
              agentName: agent.name,
              runIds: matchingRuns.map(run => run.runId).join(', '),
            },
          });
        }
        suspendedRun = matchingRuns[0];
        runId = suspendedRun?.runId;
      }

      if (!runId) {
        throw new MastraError({
          id: 'AGENT_SEND_TOOL_APPROVAL_NO_ACTIVE_THREAD_RUN',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text:
            `Agent "${agent.name}" sendToolApproval() could not find an active or suspended run for thread "${threadId}". ` +
            `The run may have already completed or been resumed.`,
          details: { threadId, resourceId, agentName: agent.name },
        });
      }

      const inMemorySuspension = agentThreadStreamRuntime.getResumableThreadRunSuspension(
        { threadId, resourceId, runId, toolCallId: options.toolCallId },
        agent.getPubSub(),
      );
      if (!suspendedRun && !inMemorySuspension) {
        let storageUnavailable = false;
        const findTargetRun = async () => {
          try {
            const { runs } = await agent.listSuspendedRuns({ threadId, resourceId });
            return runs.find(
              run =>
                run.runId === runId &&
                (!options.toolCallId || run.toolCalls.some(toolCall => toolCall.toolCallId === options.toolCallId)),
            );
          } catch (error) {
            if (error instanceof MastraError && error.id === 'AGENT_LIST_SUSPENDED_RUNS_NO_STORAGE') {
              storageUnavailable = true;
              return undefined;
            }
            throw error;
          }
        };

        suspendedRun = await findTargetRun();
        const deadline = Date.now() + RESUME_SNAPSHOT_WAIT_MS;
        while (!suspendedRun && !storageUnavailable && Date.now() < deadline) {
          await new Promise(resolve => setTimeout(resolve, RESUME_SNAPSHOT_POLL_MS));
          suspendedRun = await findTargetRun();
        }
        if (!suspendedRun && !storageUnavailable) {
          throw new MastraError({
            id: 'AGENT_SEND_STREAM_RESUME_NO_SUSPENDED_THREAD_RUN',
            domain: ErrorDomain.AGENT,
            category: ErrorCategory.USER,
            text: `Agent "${agent.name}" sendToolApproval() could not resolve suspended run "${runId}" before resuming it.`,
            details: {
              threadId,
              resourceId,
              runId,
              agentName: agent.name,
              ...(options.toolCallId ? { toolCallId: options.toolCallId } : {}),
            },
          });
        }
      }

      const suspendedToolCall = options.toolCallId
        ? suspendedRun?.toolCalls.find(toolCall => toolCall.toolCallId === options.toolCallId)
        : suspendedRun?.toolCalls[0];
      const approvalGated = inMemorySuspension
        ? inMemorySuspension.kind === 'approval'
        : suspendedToolCall?.requiresApproval === true;
      const customResumeDataCanCarryApproval =
        typeof customResumeData === 'object' && customResumeData !== null && !Array.isArray(customResumeData);
      if (approvalGated && customResumeData !== undefined && !customResumeDataCanCarryApproval) {
        throw new MastraError({
          id: 'AGENT_SEND_TOOL_APPROVAL_INVALID_RESUME_DATA',
          domain: ErrorDomain.AGENT,
          category: ErrorCategory.USER,
          text: `Agent "${agent.name}" sendToolApproval() requires custom resumeData to be a non-null object for an approval-gated tool call.`,
          details: {
            threadId,
            resourceId,
            runId,
            agentName: agent.name,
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
            : { ...(declineContext ?? {}), approved };
      const resumeOptions = deepMerge(
        (streamOptions ?? {}) as Record<string, any>,
        executionOptions as Record<string, any>,
      );

      await proxyRef!.resumeStream(resumeData, {
        ...resumeOptions,
        runId,
        ...(options.toolCallId ? { toolCallId: options.toolCallId } : {}),
        memory: {
          ...(resumeOptions.memory ?? {}),
          thread: resumeOptions.memory?.thread ?? threadId,
          resource: resumeOptions.memory?.resource ?? resourceId,
        },
      });
      return { accepted: true, runId, toolCallId: options.toolCallId };
    },

    async approveToolCallGenerate(options) {
      const { runId, ...resumeOptions } = options;
      if (!runId) {
        throw new Error('approveToolCallGenerate() on InngestAgent requires a runId.');
      }
      return proxyRef!.resumeGenerate(
        { approved: true },
        {
          ...(resumeOptions as InngestAgentResumeOptions<TOutput>),
          runId,
        },
      );
    },

    async declineToolCallGenerate(options) {
      const { runId, reason, ...resumeOptions } = options;
      if (!runId) {
        throw new Error('declineToolCallGenerate() on InngestAgent requires a runId.');
      }
      return proxyRef!.resumeGenerate(
        { approved: false, ...(reason !== undefined ? { reason } : {}) },
        { ...(resumeOptions as InngestAgentResumeOptions<TOutput>), runId },
      );
    },

    // The wrapped Agent's thread/run abort only reaches in-process state; an
    // Inngest run executes on the step worker, which must be told to stop.
    abortThreadStream(abortOptions) {
      const scopeKey = `${abortOptions.threadId ?? ''}|${abortOptions.resourceId ?? ''}`;
      const wrapperClose = getScopeStreamSlot(activeStreamUntilIdle, scopeKey, abortOptions.expectedRunId);
      if (wrapperClose && !abortOptions.localOnly) {
        wrapperClose();
        return true;
      }
      // Resolve the run before the base call: aborting releases the thread
      // lease, after which the thread no longer has an active run to look up.
      const runId = agent.getActiveThreadRunId(abortOptions);
      const aborted = agent.abortThreadStream(abortOptions);
      if (!aborted || !runId) return aborted;

      if (!abortOptions.localOnly) abortDurableRun(runId);
      return true;
    },

    // Defined here so the proxy doesn't forward it to the wrapped Agent, whose
    // version would call that Agent's abortThreadStream and skip the override above.
    async __abortThreadStreamAcrossProcesses(abortOptions) {
      const aborted = proxyRef!.abortThreadStream(abortOptions);
      if (aborted || abortOptions.localOnly) return aborted;
      // This server never saw the run: the thread lease names it wherever it
      // started, as in DurableAgent (#28310).
      const threadPubSub = agent.getPubSub();
      const runId = await agentThreadStreamRuntime.getThreadLeaseOwnerRunId(threadPubSub, abortOptions);
      if (!runId) return false;
      if (abortOptions.expectedRunId !== undefined && abortOptions.expectedRunId !== runId) return false;
      // Same split as DurableAgent: the thread request also releases a parked run.
      await Promise.all([
        agentThreadStreamRuntime.requestThreadRunAbort(threadPubSub, abortOptions, runId),
        abortOptions.clearPendingSignals ? undefined : requestRemoteAbort(runId, await resolveRuntimeBindingId(runId)),
      ]);
      return true;
    },

    // untilIdle streams are tracked on this agent, not the wrapped one, so
    // the wrapped Agent's check would never see them (#29785).
    __untilIdleHandlesBackgroundTask(threadId, resourceId, taskId) {
      return untilIdleHandlesBackgroundTask(activeStreamUntilIdle, threadId, resourceId, taskId);
    },

    // Defined here too: the proxy binds forwarded methods to the wrapped Agent,
    // so its version would call its own check above instead of this agent's.
    async __notifyBackgroundTaskFinished(params) {
      if (untilIdleHandlesBackgroundTask(activeStreamUntilIdle, params.threadId, params.resourceId, params.taskId)) {
        return;
      }
      return agent.__notifyBackgroundTaskFinished(params);
    },

    abortRunStream(runId) {
      const wrapperClose = getRunStreamSlot(activeStreamUntilIdle, runId);
      if (wrapperClose) {
        wrapperClose();
        return true;
      }
      const aborted = agent.abortRunStream(runId);
      // Publish regardless of local knowledge: the run is normally executing
      // on an Inngest worker this process cannot see.
      abortDurableRun(runId);
      return aborted || getRunRegistryEntry(runId, mastra) !== undefined;
    },

    // Mirrors DurableAgent.__abortRunAcknowledged: a registry entry is not
    // confirmation, the run normally executes on an Inngest worker.
    async __abortRunAcknowledged(runId) {
      const wrapperClose = getRunStreamSlot(activeStreamUntilIdle, runId);
      if (wrapperClose) {
        wrapperClose();
        return true;
      }
      if (agent.abortRunStream(runId)) {
        abortDurableRun(runId);
        return true;
      }
      try {
        return await requestAcknowledgedAbort(getPubsub(), runId);
      } finally {
        abortLocalController(runId);
      }
    },

    __fork() {
      // Re-wrap a fork of the underlying agent so editor overrides keep
      // durable execution (mirrors DurableAgent.__fork, see #18106).
      // shouldPersistSnapshot is dropped: it is ignored and would only re-warn.
      const { shouldPersistSnapshot: _ignored, ...forkOptions } = options;
      return createInngestAgent<TOutput>({
        ...forkOptions,
        agent: agent.__fork(),
        pubsub: innerPubsub,
        cache: cache === false ? false : _customCache,
        mastra,
      });
    },

    getDurableWorkflows() {
      return [workflow];
    },

    __setMastra(mastraInstance: Mastra) {
      mastra = mastraInstance;

      // NOTE: Unlike core DurableAgent, we do NOT replace innerPubsub with mastra.pubsub.
      // InngestAgent uses InngestPubSub which handles both publishing (via
      // `inngest.realtime.publish()` in SDK v4) and subscribing (via @inngest/realtime).
      // Replacing it with mastra's EventEmitterPubSub would break streaming because
      // the subscriber would be on a different transport than the publisher.
    },
  };

  // Use a Proxy to forward any unknown property/method calls to the underlying agent
  // This ensures the InngestAgent has all Agent methods (getMemory, etc.) while
  // overriding stream() to use durable execution
  const result = new Proxy(inngestAgent, {
    get(target, prop, receiver) {
      // First check if the property exists on our InngestAgent object
      if (prop in target) {
        return Reflect.get(target, prop, receiver);
      }
      // Otherwise, forward to the underlying agent
      const agentValue = (agent as any)[prop];
      if (typeof agentValue === 'function') {
        return agentValue.bind(agent);
      }
      return agentValue;
    },
    has(target, prop) {
      return prop in target || prop in agent;
    },
  }) as InngestAgent<TOutput>;

  // Assign the late-bound reference so stream()'s untilIdle path can use it
  proxyRef = result;
  // Signal, message, and subscription APIs are forwarded to the wrapped agent
  // by the Proxy above, and the thread-stream runtime wakes idle threads with
  // `agent.stream()`. Point the runtime at the proxy so those wakes take the
  // durable path instead of the wrapped agent's in-process stream().
  agent.__setThreadRuntimeAgent(result as unknown as Agent<any, any, any, any>);
  return result;
}

// =============================================================================
// Type Guard
// =============================================================================

/**
 * Check if an object is an InngestAgent
 */
export function isInngestAgent(obj: any): obj is InngestAgent {
  if (!obj) return false;
  return (
    typeof obj.id === 'string' &&
    typeof obj.name === 'string' &&
    'agent' in obj &&
    'inngest' in obj &&
    typeof obj.stream === 'function' &&
    typeof obj.getDurableWorkflows === 'function'
  );
}
