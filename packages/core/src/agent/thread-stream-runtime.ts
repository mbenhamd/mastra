import { claimControllerRunContext } from '../agent-controller/worker-run-binding';
import { getErrorFromUnknown } from '../error';
import { withAck } from '../events/acking-callback';
import { EventEmitterPubSub } from '../events/event-emitter';
import { isLeaseProvider, NoopLeaseProvider } from '../events/pubsub';
import type { LeaseProvider, PubSub } from '../events/pubsub';
import { reachesOtherProcesses } from '../events/reach';
import type { EventCallback } from '../events/types';
import { AGENTIC_LOOP_WORKFLOW_ID } from '../loop/loop-builder';
import { persistGeneratedMessages } from '../memory/internal';
import { parseMemoryRequestContext } from '../memory/types';
import type { MastraDBMessage } from '../memory/types';
import {
  MASTRA_AUTH_TOKEN_KEY,
  MASTRA_RESOURCE_ID_KEY,
  MASTRA_SCOPES_KEY,
  MASTRA_THREAD_ID_KEY,
  RequestContext,
  withoutLiveRequestKeys,
} from '../request-context';
import { getRequestContextInputSource } from '../request-context/input-source';
import { ObservationalMemorySourceWriteConflictError } from '../storage';
import type { ObservationalMemorySourceWriteGuard } from '../storage';
import type { MastraModelOutput } from '../stream/base/output';
import { getChunkProducedAt } from '../stream/base/produced-at';
import {
  detachToolTerminal,
  misattributesToolTerminal,
  toolTerminalIdentity,
} from '../stream/base/tool-terminal-source';
import { isSignalChunkExcluded } from '../stream/signal-exclusions';
import { stripModelSnapshots } from '../stream/strip-model-snapshots';
import { ChunkFrom } from '../stream/types';
import type {
  ChunkType,
  ThreadHistoryChunk,
  ThreadRunStatusChunk,
  UserMessagePendingChunk,
  UserMessageCancelledChunk,
} from '../stream/types';
import { readPositiveIntEnv } from '../utils';
import type { WorkflowRunStatus } from '../workflows/types';
import type { Agent } from './agent';
import type { AgentExecutionOptions } from './agent.types';
import { DurableStepIds } from './durable/constants';
import { getDurableWorkflowInput } from './durable/snapshot-pair';
import type { MessageListInput } from './message-list';
import {
  getLogicalMessageId,
  LOGICAL_MESSAGE_ID_METADATA_KEY,
  normalizeLogicalMessageInputIdentity,
} from './message-list/logical-message-identity';

import { createRecentRequests } from './recent-requests';
import { RemoteStreamFilters } from './remote-stream-filters';
import { liveRequestEntries, restoreRequestContext, snapshotRequestContextEntries } from './request-context-snapshot';
import {
  clearRunLeaseFence,
  hasRunningRunStep,
  isRunStepActive,
  setRunLeaseFence,
  whenRunStepsSettle,
} from './run-lease-fence';
import { AGENT_LEASE_LOST_TOOL_GRACE_MS, AGENT_LEASE_RENEW_INTERVAL_MS, AGENT_LEASE_TTL_MS } from './run-ownership';
import { deriveAgentRunRequestContext, resolveAgentScopes } from './scopes';
import { createSignal, resolveDeliveryAttributes } from './signals';
import type { PendingSignalListener, AgentMessageInput, AgentStateSignalInput, CreatedAgentSignal } from './signals';
import { applyStateSignal } from './state-signals';
import { createStoredRunSignals } from './stored-run-signals';
import type { PreRunSignalDisposition, StoredRunSignals } from './stored-run-signals';
import { expireRowWithRun, maySignalsBeStored, resolveThreadSignalsStore, storedRowsToSignals } from './stored-signals';
import type { ThreadSignalsStore } from './stored-signals';
import { publishSignalAvailable } from './streams/abort-transport';
import { hasDurableExecution } from './streams/execution-capability';
import { getSnapshotAgentId } from './suspended-run-snapshot';
import {
  collectStoredPendingToolApprovals,
  createThreadHistoryFilter,
  getPartProducedAt,
  stampPartProducedAt,
  toolCallApprovalChunkFromStored,
} from './thread-history';
import { onThreadMessagesSaved } from './thread-saves';
import { AGENT_THREAD_KEY_SEPARATOR, agentThreadStreamKey, agentThreadStreamTopicForKey } from './thread-stream-topic';
import type {
  AgentAbortThreadOptions,
  AgentClaimThreadPeerOptions,
  AgentSignal,
  AgentSubscribeToThreadOptions,
  AgentThreadIdentityOptions,
  AgentThreadPeerAdvertisement,
  AgentThreadPeerInfo,
  AgentThreadSubscription,
  AgentUpdateThreadPeerOptions,
  DiscoverAgentThreadPeersOptions,
  DurableAgentLike,
  CancelQueuedAgentMessagesOptions,
  CancelQueuedAgentMessagesResult,
  AgentThreadEventListener,
  SubscribeAgentThreadEventsOptions,
  QueueAgentMessageOptions,
  QueueAgentMessageResult,
  QueueAgentSignalOptions,
  QueueAgentSignalResult,
  SendAgentMessageOptions,
  SendAgentMessageResult,
  SendAgentSignalOptions,
  SendAgentSignalAccepted,
  SendAgentSignalResult,
  SendAgentStateSignalOptions,
  SendAgentStateSignalResult,
} from './types';

/**
 * DurableAgent.stream() resolves to a wrapper whose `output` is the model output;
 * Agent.stream() resolves to the model output itself. Normalize to the latter.
 */
function toModelOutput<OUTPUT>(result: unknown): MastraModelOutput<OUTPUT> {
  const inner = (result as { output?: unknown } | null)?.output;
  if (inner && typeof inner === 'object' && 'fullStream' in inner) {
    return inner as MastraModelOutput<OUTPUT>;
  }
  return result as MastraModelOutput<OUTPUT>;
}

function userMessageSignalId(part: unknown): string | undefined {
  if (!part || typeof part !== 'object' || !('type' in part) || part.type !== 'data-user-message') return;
  if (!('data' in part) || !part.data || typeof part.data !== 'object') return;
  return 'id' in part.data && typeof part.data.id === 'string' ? part.data.id : undefined;
}

const TERMINAL_STORED_RUN_STATUSES = new Set<WorkflowRunStatus>([
  'success',
  'failed',
  'canceled',
  'bailed',
  'tripwire',
]);

/** Keys {@link AgentThreadRuntimeState.claimedQueuedMessages} by thread and signal id. */
function claimedQueuedMessageKey(key: string, signalId: string): string {
  return JSON.stringify([key, signalId]);
}

/**
 * Formats a thread key for use in error messages.
 *
 * Thread keys are `resourceId + NUL + threadId`. Never put a raw key in an
 * error message: these errors flow back to senders (e.g. `agent_signal_send`)
 * and into a notification's `lastDeliveryError`, and anything that treats the
 * string as NUL-terminated (SQLite text binding, terminals, the TUI) silently
 * drops everything after the resource id, including the thread id and the rest
 * of the message. Ids themselves may contain NUL, so it is escaped as well.
 */
function describeThreadKey(key: string): string {
  const separator = key.indexOf(AGENT_THREAD_KEY_SEPARATOR);
  // An id containing NUL makes the split ambiguous: show the whole key, escaped.
  if (separator === -1 || key.lastIndexOf(AGENT_THREAD_KEY_SEPARATOR) !== separator) {
    return `thread ${key.replaceAll(AGENT_THREAD_KEY_SEPARATOR, '\\0')}`;
  }
  const resourceId = key.slice(0, separator);
  const threadId = key.slice(separator + AGENT_THREAD_KEY_SEPARATOR.length);
  return resourceId ? `thread ${threadId} (resource ${resourceId})` : `thread ${threadId}`;
}

const AGENT_THREAD_LEASE_OWNER_PREFIX = 'mastra-thread-owner:';
const REJECTED_RUN_TOMBSTONE_TTL_MS = 5 * 60 * 1000;
const MAX_REJECTED_RUN_TOMBSTONES = 1000;
/** Run ids whose latest registered segment's restored declines a subscriber can still read. */
const MAX_LATEST_SEGMENT_RESTORED_DECLINES = 1000;
const ABORTED_RUN_TOMBSTONE_TTL_MS = 5 * 60 * 1000;
const MAX_ABORTED_RUN_TOMBSTONES = 1000;
const SIGNAL_ADMISSION_TOMBSTONE_TTL_MS = 5 * 60 * 1000;
const MAX_SIGNAL_ADMISSION_TOMBSTONES_PER_THREAD = 1000;
const MAX_SIGNAL_ADMISSION_THREADS = 1000;
const TERMINAL_PUBLISH_TIMEOUT_MS = 10_000;
const TERMINAL_DELIVERY_TIMEOUT_MS = 30_000;
// `run-aborted` can arrive just before an already-running tool publishes its
// authoritative `tool-error`. Give that terminal a short, bounded chance to
// cross the subscriber before cancelling its view and falling back to a
// synthetic abort. The bound preserves prompt teardown for abort-ignoring
// streams while keeping real tool errors observable.
const ABORT_OUTPUT_DRAIN_GRACE_MS = 250;
// A segment whose registration failed publishes its parts through a broker that just failed, to followers that do
// not know the segment. Each publication gets this long, and at most this many parts wait behind one, before the
// segment fails (see `captureToolTerminals` in `#withBroadcastStream`).
const UNREGISTERED_SEGMENT_PUBLICATION_TIMEOUT_MS = 1_000;
const MAX_UNREGISTERED_SEGMENT_BACKLOG = 256;
/** How many parts a thread subscription holds for streams whose registration it has not read yet. */
const MAX_UNREGISTERED_STREAM_PARTS = 256;

/** @internal Bounded LRU retention for suspended/resumed stream identities. */
export function rememberBoundedResumableTerminalStream(
  retainedByRunId: Map<string, Set<string>>,
  runId: string,
  streamId: string,
  maxRetained = MAX_ABORTED_RUN_TOMBSTONES,
): string[] {
  const evictedStreamIds: string[] = [];
  const retained = retainedByRunId.get(runId) ?? new Set<string>();
  retained.delete(streamId);
  retained.add(streamId);
  while (retained.size > maxRetained) {
    const oldest = retained.values().next().value;
    if (oldest === undefined) break;
    retained.delete(oldest);
    evictedStreamIds.push(oldest);
  }
  retainedByRunId.delete(runId);
  retainedByRunId.set(runId, retained);
  while (retainedByRunId.size > maxRetained) {
    const oldestRunId = retainedByRunId.keys().next().value;
    if (oldestRunId === undefined) break;
    const evictedRun = retainedByRunId.get(oldestRunId);
    retainedByRunId.delete(oldestRunId);
    for (const evictedStreamId of evictedRun ?? []) evictedStreamIds.push(evictedStreamId);
  }
  return evictedStreamIds;
}

/**
 * The OM source-write fence for a direct signal write. A guard passed in
 * stream options is the execution's captured fence; the memory request
 * context may carry the same one. Conflicting values are rejected rather
 * than letting either silently win.
 */
function resolveSignalSourceWriteGuard(streamOptions?: {
  requestContext?: RequestContext;
  observationalMemorySourceWriteGuard?: ObservationalMemorySourceWriteGuard;
}): ObservationalMemorySourceWriteGuard | undefined {
  const explicit = streamOptions?.observationalMemorySourceWriteGuard;
  const contextual = parseMemoryRequestContext(streamOptions?.requestContext)?.observationalMemorySourceWriteGuard;
  if (
    explicit &&
    contextual &&
    (explicit.recordId !== contextual.recordId ||
      explicit.threadId !== contextual.threadId ||
      explicit.resourceId !== contextual.resourceId)
  ) {
    throw new ObservationalMemorySourceWriteConflictError(
      'Signal stream options and memory request context carry different observational memory source-write guards.',
    );
  }
  return explicit ?? contextual;
}

export type AgentThreadOutputDrainErrorReason =
  | 'subscription-closed'
  | 'stream-stopped'
  | 'registration-publish-failed'
  | 'terminal-publish-failed'
  | 'terminal-delivery-timeout';

/** Internal failure for the subscription barrier that makes terminal delivery observable. */
export class AgentThreadOutputDrainError extends Error {
  readonly name = 'AgentThreadOutputDrainError';

  constructor(
    readonly reason: AgentThreadOutputDrainErrorReason,
    message: string,
    readonly cause?: unknown,
  ) {
    super(message);
  }
}

class AgentThreadLeaseOwnershipLostError extends AgentThreadOutputDrainError {}

/** Pre-dispatch lease failure for callers that require strict signal admission. */
export class AgentThreadSignalAdmissionError extends Error {
  readonly name = 'AgentThreadSignalAdmissionError';

  constructor(
    readonly reason: 'lease-unavailable' | 'run-not-started',
    message: string,
    readonly cause?: unknown,
  ) {
    super(message);
  }
}

/** Internal marker for a claimed-owner request that failed before stream admission. */
class ClaimedOwnerPreAdmissionError extends Error {
  readonly name = 'ClaimedOwnerPreAdmissionError';

  constructor(
    message: string,
    readonly cause?: unknown,
  ) {
    super(message);
  }
}

/** Teardown may wake a terminal model result without replacing that already-known result. */
export function isAgentThreadOutputDrainTeardownError(error: unknown): boolean {
  return (
    error instanceof AgentThreadOutputDrainError &&
    (error.reason === 'subscription-closed' || error.reason === 'stream-stopped')
  );
}

async function waitWithTimeout<T>(work: Promise<T>, timeoutMs: number, timeoutError: () => Error): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(timeoutError()), timeoutMs);
    (timer as ReturnType<typeof setTimeout> & { unref?: () => void }).unref?.();
  });
  try {
    return await Promise.race([work, timeout]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}
/** The thread and resource of a key, or `undefined` when either is missing or the split is ambiguous. */
function threadOfKey(key: string): { resourceId: string; threadId: string } | undefined {
  const separator = key.indexOf(AGENT_THREAD_KEY_SEPARATOR);
  if (separator <= 0 || key.lastIndexOf(AGENT_THREAD_KEY_SEPARATOR) !== separator) return undefined;
  const threadId = key.slice(separator + AGENT_THREAD_KEY_SEPARATOR.length);
  return threadId ? { resourceId: key.slice(0, separator), threadId } : undefined;
}

const AGENT_THREAD_OWNER_DISCOVERY_TOPIC = 'agent.thread-owner-discovery';
/**
 * Per-attempt window for a claimed thread owner to answer a discovery request.
 * Kept short because the claim path waits out the full window whenever no owner
 * exists. Overridable via `MASTRA_AGENT_THREAD_OWNER_DISCOVERY_TIMEOUT_MS`.
 */
const AGENT_THREAD_OWNER_DISCOVERY_TIMEOUT_MS = readPositiveIntEnv(
  'MASTRA_AGENT_THREAD_OWNER_DISCOVERY_TIMEOUT_MS',
  100,
);
/**
 * Total budget a `requireClaimedOwner` wake spends retrying owner discovery
 * before rejecting. A live owner on a loaded host can miss a single short
 * window; retrying with growing per-attempt timeouts keeps that from reading as
 * "no owner". Overridable via `MASTRA_AGENT_THREAD_WAKE_OWNER_DISCOVERY_DEADLINE_MS`.
 */
const AGENT_THREAD_WAKE_OWNER_DISCOVERY_DEADLINE_MS = readPositiveIntEnv(
  'MASTRA_AGENT_THREAD_WAKE_OWNER_DISCOVERY_DEADLINE_MS',
  1_000,
);
const AGENT_THREAD_CLAIM_LEASE_PREFIX = 'thread-claim:';
const AGENT_THREAD_OWNER_ACCEPTANCE_TIMEOUT_MS = 5_000;
// Long enough for live subscribers (including cross-process readers polling the
// topic) to read an unsaved run's output before its entries are deleted.
const UNSAVED_RUN_TRIM_DELAY_MS = 30_000;
/** Waits before a parked storage-backed run tries again to let go of its thread for queued input (#30190). */
const PARKED_STORED_RUN_RELEASE_RETRY_DELAYS_MS = [100, 200, 400, 800, 1_600, 3_200];
const AGENT_THREAD_PEER_DISCOVERY_TOPIC = 'agent.thread-peer-discovery';
const AGENT_THREAD_PEER_DISCOVERY_TIMEOUT_MS = 100;
const THREAD_LEASE_OWNER_PREFIX = 'mastra:thread-lease:';

type ThreadLeaseIdentity =
  | [runId: string, kind: 'run', value: null]
  | [runId: string, kind: 'generation', value: number]
  | [runId: string, kind: 'execution' | 'retake', value: string];

function encodeThreadLeaseOwner(identity: ThreadLeaseIdentity): string {
  return THREAD_LEASE_OWNER_PREFIX + JSON.stringify(identity);
}

function parseThreadLeaseOwner(owner: string | undefined): ThreadLeaseIdentity | undefined {
  if (!owner?.startsWith(THREAD_LEASE_OWNER_PREFIX)) return undefined;
  try {
    const identity: unknown = JSON.parse(owner.slice(THREAD_LEASE_OWNER_PREFIX.length));
    if (!Array.isArray(identity) || identity.length !== 3 || typeof identity[0] !== 'string') return undefined;
    const [runId, kind, value] = identity;
    if (kind === 'run' && value === null) return [runId, kind, value];
    if (kind === 'generation' && typeof value === 'number') return [runId, kind, value];
    if ((kind === 'execution' || kind === 'retake') && typeof value === 'string') return [runId, kind, value];
  } catch {
    // Legacy owners are bare run IDs, including IDs that happen to start with the encoding prefix.
  }
  return undefined;
}

/**
 * Whether a lease owner token identifies a specific execution attempt/generation
 * rather than a bare reusable public run id.
 */
function isExecutionUniqueLeaseOwner(owner: string | undefined): boolean {
  if (!owner) return false;
  if (owner.startsWith(AGENT_THREAD_LEASE_OWNER_PREFIX)) return true;
  const parsed = parseThreadLeaseOwner(owner);
  return parsed !== undefined && (parsed[1] === 'generation' || parsed[1] === 'execution');
}

function threadLeaseOwner(runId: string, generation?: number, executionId?: string): string {
  if (generation !== undefined) return encodeThreadLeaseOwner([runId, 'generation', generation]);
  if (executionId) return encodeThreadLeaseOwner([runId, 'execution', executionId]);
  return runId.startsWith(THREAD_LEASE_OWNER_PREFIX) ? encodeThreadLeaseOwner([runId, 'run', null]) : runId;
}

function threadLeaseRunId(owner: string): string {
  if (!owner.startsWith(AGENT_THREAD_LEASE_OWNER_PREFIX)) return parseThreadLeaseOwner(owner)?.[0] ?? owner;
  try {
    const decoded = JSON.parse(owner.slice(AGENT_THREAD_LEASE_OWNER_PREFIX.length));
    if (Array.isArray(decoded) && typeof decoded[0] === 'string') return decoded[0];
  } catch {
    // Treat malformed/legacy owner values as opaque run ids.
  }
  return owner;
}

// Retake token suffix written by releases before the encoded lease-owner format.
const LEGACY_RETAKE_LEASE_MARKER = '\u0000retake\u0000';

/** Resolves a follow-up address forwarded as a lease owner, in either format, to its run ID. */
function forwardedSignalRunId(address: string): string {
  const legacyRetake = address.lastIndexOf(LEGACY_RETAKE_LEASE_MARKER);
  const owner = legacyRetake > 0 ? address.slice(0, legacyRetake) : address;
  return threadLeaseRunId(owner);
}

/**
 * A handover token in either format. The legacy shape can also be a caller-supplied run id, so it is only
 * ever waited on, never rejected.
 */
function isHandoverLeaseOwner(owner: string | undefined): boolean {
  if (isRetakeLeaseOwner(owner)) return true;
  return !!owner && !parseThreadLeaseOwner(owner) && owner.lastIndexOf(LEGACY_RETAKE_LEASE_MARKER) > 0;
}

/** What taking a thread's lease answered. A refused one names its holder. */
type ThreadLeaseAcquisition = {
  acquired: boolean;
  owner?: string;
  ownerToken?: string;
  /** `owner` held the lease when a handover this caller waited for ended. */
  handoverResolved?: boolean;
  error?: unknown;
};

/**
 * Whether a refused lease is still under a handover token. The owner a handover resolved to is a run, even when its
 * caller-supplied id has the legacy token's shape.
 */
function isLeaseUnderHandover(lease: ThreadLeaseAcquisition): boolean {
  return lease.handoverResolved !== true && isHandoverLeaseOwner(lease.ownerToken ?? lease.owner);
}

/** @internal Distinguishes temporary handover tokens from qualified execution owners. */
export function isRetakeLeaseOwner(owner: string | undefined): boolean {
  return parseThreadLeaseOwner(owner)?.[1] === 'retake';
}

// How much longer than its window a discovery may wait for a caller whose event loop was busy.
const AGENT_THREAD_PEER_DISCOVERY_MAX_EXTRA_MS = 1_000;

/**
 * Calls `close` once the caller has had `windowMs` in which it could read replies, or after
 * `windowMs + maxExtraMs` of wall time. Time the event loop spent busy doesn't count: replies that
 * arrived meanwhile are still unread when the loop frees up, so closing on a plain timer then
 * would drop every answer and report live peers as absent. Elapsed time is read from the monotonic
 * clock, so a wall-clock step can't keep the window open. Returns a cancel function.
 */
function startListeningWindow(windowMs: number, maxExtraMs: number, close: () => void): () => void {
  const tickMs = Math.max(1, Math.min(10, Math.floor(windowMs / 10)));
  const startedAt = performance.now();
  let lastTickAt = startedAt;
  let listenedMs = 0;
  let timer: ReturnType<typeof setTimeout>;
  const tick = () => {
    const now = performance.now();
    // A tick far later than scheduled means the loop was busy; credit only a normal tick for it.
    listenedMs += Math.min(now - lastTickAt, tickMs * 2);
    lastTickAt = now;
    if (listenedMs >= windowMs || now - startedAt >= windowMs + maxExtraMs) close();
    else timer = setTimeout(tick, tickMs);
  };
  timer = setTimeout(tick, tickMs);
  return () => clearTimeout(timer);
}

/**
 * Slack added to a request's carried `expiresAt` before a responder drops it
 * as stale. Requests cross processes, so the check compares two machines'
 * clocks; without slack, skew larger than the 100ms discovery window would
 * make responders drop every live request and silently break cross-process
 * discovery. The grace only needs to be small next to the delays it exists to
 * reject — reclaim redelivery (tens of seconds) and backlog replay on a fresh
 * fan-out group (arbitrarily old) — where a late reply would recreate the
 * caller's already-released reply stream on persistent backends.
 */
const AGENT_REQUEST_EXPIRY_SKEW_GRACE_MS = 5_000;

/**
 * True when a request's caller-side deadline has passed by more than the skew
 * grace. Tolerates events without a deadline (older senders): comparisons
 * against `undefined`/`NaN` are false, which degrades to the previous
 * always-respond behavior.
 */
function isStaleRequest(expiresAt: number | undefined): boolean {
  return (
    typeof expiresAt === 'number' &&
    Number.isFinite(expiresAt) &&
    Date.now() - expiresAt > AGENT_REQUEST_EXPIRY_SKEW_GRACE_MS
  );
}

/** Thread lease TTL and renew interval; shared with the durable execution lease. */
const AGENT_THREAD_LEASE_TTL_MS = AGENT_LEASE_TTL_MS;
const AGENT_THREAD_LEASE_RENEW_INTERVAL_MS = AGENT_LEASE_RENEW_INTERVAL_MS;
/** How long a resume waits for the lease backend to move a parked run's lease before it gives up. */
const PARKED_LEASE_MOVE_WAIT_MS = 2 * AGENT_THREAD_LEASE_TTL_MS;
const DURABLE_THREAD_CLAIM_WAIT_MS = 5_000;
const DURABLE_THREAD_CLAIM_POLL_MS = 100;
/** Longest pause between two reads of a thread lease a fresh start waits for. A run can hold it for many minutes. */
const THREAD_LEASE_WAIT_MAX_POLL_MS = 1_000;
/**
 * Bound for the single exact-owner reconciliation read that follows a failed
 * lease operation, following the same internal-deadline pattern as
 * TERMINAL_PUBLISH_TIMEOUT_MS. A read that cannot settle in time is treated
 * as unreadable ownership (fail closed) instead of blocking the failed
 * operation's disposition indefinitely. The agent-signals suite exercises
 * the deadline deterministically with fake timers.
 */
const AGENT_THREAD_LEASE_RECONCILE_TIMEOUT_MS = 5_000;
/**
 * TTL for a suspended run's warm in-memory state — the parked thread-run record
 * (swept by #sweepStaleSuspendedRecords). The Mastra internal-workflow registry
 * reads the same `MASTRA_SUSPENDED_RUN_TTL_MS` so both expire on one bound. A
 * suspended run is kept warm so a same-instance resume can reattach and the thread
 * stays blocked; once it lapses the state is evicted and resume falls back to the
 * durable snapshot. Multi-instance deployments (resume rarely lands on the origin)
 * can shed it sooner; 30 minute default.
 */
const AGENT_SUSPENDED_RUN_TTL_MS = readPositiveIntEnv('MASTRA_SUSPENDED_RUN_TTL_MS', 30 * 60 * 1000);

export const AGENT_THREAD_LEASE_CONFLICT_CODE = 'AGENT_THREAD_LEASE_CONFLICT';

export class AgentThreadLeaseConflictError extends Error {
  readonly code = AGENT_THREAD_LEASE_CONFLICT_CODE;

  constructor(runId: string, owner: string) {
    super(`Cannot register run ${runId}: thread lease is held by ${owner}`);
    this.name = 'AgentThreadLeaseConflictError';
  }
}

/** The `reason` an `abort` chunk carries when its run stopped because another run holds its thread lease. */
export const THREAD_LEASE_LOST_ABORT_REASON = 'thread-lease-lost';

export class AgentThreadLeaseLostError extends Error {
  constructor(runId: string) {
    super(`Thread run ${runId} lost its lease before publishing a terminal event`);
    this.name = 'AgentThreadLeaseLostError';
  }
}

export let defaultAgentThreadPubSub: PubSub = new EventEmitterPubSub();

function hasReadOnlyMemory(options?: { memory?: AgentExecutionOptions<any>['memory'] }): boolean {
  const memory = options?.memory;
  return Boolean(memory && typeof memory === 'object' && 'options' in memory && memory.options?.readOnly);
}

function callerSignalPayloadKey(signal: AgentSignal): string | undefined {
  try {
    return JSON.stringify({
      type: signal.type,
      contents: signal.contents,
      attributes: signal.attributes,
      metadata: signal.metadata,
    });
  } catch {
    return undefined;
  }
}

/**
 * Strip raw model-request bookkeeping from a chunk before it is broadcast to
 * the thread-stream topic (and retained for subscriber replay). `step-start`
 * embeds the full serialized provider request (including any base64 media in
 * context), and `step-finish`/`finish` repeat it via `metadata.request`,
 * `output.steps[]` (each step re-embeds its cumulative request/response) and
 * `messages`. No thread subscriber needs those — they are available to the
 * local caller via `output.request`/`output.steps` — and broadcasting them
 * multiplies the largest object in the system ≥5× per step, persists it in
 * durable pubsub backends, and exposes prompt contents to every subscriber.
 * Delegated agent chunks are wrapped in `tool-output.payload.output`, so known
 * agent-stream wrappers are sanitized recursively. Only broadcast copies are
 * rewritten; the caller's MastraModelOutput is untouched.
 */
const DEFAULT_INITIAL_HISTORY_PER_PAGE = 40;

/**
 * Boundary type for broadcast stream parts after sanitization: parts are
 * opaque chunks, so unrecognized values pass through untouched and only the
 * rewritten `{ type, payload }` object form is reconstructed.
 */
type SanitizedBroadcastPart = { type?: string; payload?: Record<string, unknown> };

function sanitizeBroadcastPart(part: unknown): SanitizedBroadcastPart {
  if (!part || typeof part !== 'object' || !('type' in part)) return part as SanitizedBroadcastPart;
  const typed = part as SanitizedBroadcastPart;
  const payload = typed.payload;
  if (!payload || typeof payload !== 'object') return part as SanitizedBroadcastPart;

  if (typed.type === 'tool-output') {
    const output = payload.output;
    if (output && typeof output === 'object' && 'type' in output && 'from' in output && output.from === 'AGENT') {
      const sanitizedOutput = sanitizeBroadcastPart(output);
      if (sanitizedOutput !== output) {
        return { ...typed, payload: { ...payload, output: sanitizedOutput } };
      }
    }
    return part as SanitizedBroadcastPart;
  }

  // A reader rebuilds a step's response messages from the run stream with its own state, and they hold tool results
  // as the transcript has them, without output processors. A follower cannot check either, and none reads them.
  if (typed.type === 'step-finish' && '_durableResponseMessages' in payload) {
    const { _durableResponseMessages: _messages, ...rest } = payload;
    return stripModelSnapshots({ ...typed, payload: rest });
  }

  return stripModelSnapshots(typed);
}

/**
 * Tear down a per-request reply topic once its request has settled. The
 * requester mints the topic name (it embeds a fresh UUID), is its only
 * subscriber, and nothing will publish to it again — so beyond unsubscribing,
 * ask the broker to drop the topic entirely. On persistent backends (e.g.
 * Redis Streams) merely subscribing creates a real key; without the
 * `clearTopic` every discovery/acceptance round trip would leak one stream
 * forever. Best-effort and fire-and-forget: `clearTopic` is a no-op on
 * in-memory brokers and failures here must never affect the request outcome.
 */
function releaseReplyTopic(pubsub: PubSub, replyTopic: string, cb: EventCallback): void {
  void pubsub
    .unsubscribe(replyTopic, cb)
    .catch(() => {})
    .then(() => pubsub.clearTopic(replyTopic))
    .catch(() => {});
}

/**
 * The caller's request context as it crosses to a claimed owner in another process. Scopes are
 * dropped: they don't cross processes (a message naming scopes is refused before it gets here).
 * The caller's signed-in user is dropped too: the owner's run acts as the owner's own user.
 */
function snapshotWireRequestContext(requestContext: RequestContext | undefined): Record<string, unknown> | undefined {
  const entries = snapshotRequestContextEntries(getRequestContextInputSource(requestContext) ?? requestContext);
  if (!entries) return undefined;
  const { [MASTRA_SCOPES_KEY]: _scopes, ...rest } = withoutLiveRequestKeys(entries);
  return Object.keys(rest).length > 0 ? rest : undefined;
}

/**
 * The caller's request context, as a claimed owner's run uses it. The caller's thread and
 * resource keys would override the owner's `memory` (Agent reads them first), so the run would
 * execute and save on the caller's thread: the owner's own values (usually none) replace them.
 * An owner with its own auth token keeps it; an owner without one acts with the caller's.
 * The caller's context is returned as-is when nothing differs.
 */
function claimedOwnerRequestContext(caller: RequestContext, owner: RequestContext | undefined): RequestContext {
  // An owner with its own token runs as its own signed-in user: its whole live identity (token,
  // user, roles, permissions) replaces the caller's, as on the remote path. An owner without one
  // keeps the caller's whole identity, so the two are never mixed.
  const ownerHasToken = owner?.getRaw(MASTRA_AUTH_TOKEN_KEY) !== undefined;
  const ownerLive = ownerHasToken ? liveRequestEntries(owner) : [];
  const swapLive = ownerHasToken && !sameEntries(liveRequestEntries(caller), ownerLive);
  const replaced = [MASTRA_THREAD_ID_KEY, MASTRA_RESOURCE_ID_KEY]
    .map(key => [key, owner?.getRaw(key)] as const)
    .filter(([key, value]) => caller.getRaw(key) !== value);
  if (!swapLive && replaced.length === 0) return caller;
  // Copy the input form, so a schema-transformed tool view is validated as its inputs again.
  const source = Object.fromEntries((getRequestContextInputSource(caller) ?? caller).entries());
  const restored: RequestContext = new RequestContext<unknown>(
    swapLive ? [...Object.entries(withoutLiveRequestKeys(source)), ...ownerLive] : Object.entries(source),
  );
  for (const [key, value] of replaced) {
    if (value === undefined) restored.deleteRaw(key);
    else restored.setRaw(key, value);
  }
  return restored;
}

/** Two entry lists hold the same keys with identical values. */
function sameEntries(a: [string, unknown][], b: [string, unknown][]): boolean {
  const right = new Map(b);
  return a.length === b.length && a.every(([key, value]) => right.has(key) && right.get(key) === value);
}

/** Unions scope lists, dropping duplicates. */
function unionScopes(...lists: Array<readonly string[] | undefined>): string[] {
  return [...new Set(lists.flatMap(list => list ?? []))];
}

/** Two scope lists hold the same scopes, ignoring order and duplicates. */
function sameScopes(a: readonly string[], b: readonly string[]): boolean {
  const left = new Set(a);
  const right = new Set(b);
  return left.size === right.size && [...left].every(scope => right.has(scope));
}

type ThreadTargetScopes = {
  scopes?: string[];
  ifIdle?: { streamOptions?: { scopes?: string[]; requestContext?: RequestContext } };
};

/**
 * Validates the scopes a thread target carries: top-level `scopes` unioned with
 * `ifIdle.streamOptions.scopes`. `resource:`/`thread:` scopes must equal the target's ids.
 * Returns the union, or undefined when the target carries no scopes.
 *
 * The agent's Mastra instance and the queued run's request context are passed through so
 * the boundary checks fire at intake — an outdated registered server
 * (`AGENT_SCOPES_SERVER_OUTDATED`) or a reserved-key identity conflict must reject the
 * signal before `accepted` resolves, not when the queued run eventually starts.
 */
function resolveThreadTargetScopes(
  target: ThreadTargetScopes,
  ids: { resourceId?: string; threadId?: string },
  mastra?: { getMastraServer?(): unknown },
): string[] | undefined {
  const idleScopes = target.ifIdle?.streamOptions?.scopes;
  if (target.scopes === undefined && idleScopes === undefined) return undefined;
  const scopes = unionScopes(target.scopes, idleScopes);
  resolveAgentScopes({
    callScopes: scopes,
    resourceId: ids.resourceId,
    threadId: ids.threadId,
    requestContext: target.ifIdle?.streamOptions?.requestContext,
    mastra,
  });
  return scopes;
}

/**
 * Moves a signal target's top-level `scopes` onto the run it may start
 * (`ifIdle.streamOptions.scopes`). A target that delivers to a known run only has its
 * scopes validated: an active run keeps the scopes it started with.
 */
function withThreadTargetScopes<T extends SendAgentSignalOptions<any>>(
  target: T,
  mastra?: { getMastraServer?(): unknown },
): T {
  const scopes = resolveThreadTargetScopes(target, target, mastra);
  if (target.scopes === undefined) return target;
  const { scopes: _scopes, ...rest } = target;
  const startsRun = !!target.resourceId && !!target.threadId && (target.runId === undefined || !!target.ifIdle);
  if (!startsRun) return rest as T;
  return {
    ...rest,
    ifIdle: { ...target.ifIdle, streamOptions: { ...target.ifIdle?.streamOptions, scopes } },
  } as T;
}

function withThreadMemory(memory: unknown, resourceId: string, threadId: string) {
  return {
    ...((memory && typeof memory === 'object' ? memory : {}) as Record<string, unknown>),
    resource: (memory as { resource?: string } | undefined)?.resource ?? resourceId,
    thread: (memory as { thread?: string } | undefined)?.thread ?? threadId,
  };
}

type RunMemoryOption = AgentExecutionOptions<any>['memory'];

/**
 * The memory a resume that names no thread continues its run with: the run's thread and resource, the run's
 * settings, and on top of those every setting the resume passes itself (`options` merged key by key, so a resume
 * that sets only `lastMessages` or `readOnly` keeps the rest).
 */
function resumeMemoryOnOwnThread({
  run,
  resume,
  threadId,
  resourceId,
}: {
  run: RunMemoryOption;
  resume: RunMemoryOption;
  threadId: string;
  resourceId: string | undefined;
}): NonNullable<RunMemoryOption> {
  const options = run?.options || resume?.options ? { ...run?.options, ...resume?.options } : undefined;
  return {
    ...run,
    ...resume,
    thread: run?.thread ?? threadId,
    resource: run?.resource ?? resourceId,
    ...(options ? { options } : {}),
  };
}

/**
 * The options a resume leaves on its run's record. Resume callers hand over the resume's own
 * `autoResumeSuspendedTools`, not the agent default merged in, so `undefined` means the resume left it out. The run
 * then keeps the value it started with: a run that turned auto-resume off keeps holding a queued message for an
 * explicit resume after it parks again. Callers that resume a run rebuilt from storage pass the run's persisted value
 * instead, since this process has no record of it. (#30190)
 */
function keepRunAutoResume<OUTPUT>(
  resume: AgentExecutionOptions<OUTPUT>,
  run: Pick<AgentExecutionOptions<any>, 'autoResumeSuspendedTools'> | undefined,
): AgentExecutionOptions<OUTPUT> {
  if (resume.autoResumeSuspendedTools !== undefined || run?.autoResumeSuspendedTools === undefined) return resume;
  return { ...resume, autoResumeSuspendedTools: run.autoResumeSuspendedTools };
}

type AgentThreadRunLifecycle = 'running' | 'suspending' | 'suspended' | 'completed' | 'failed' | 'aborted';

type AgentThreadRunSuspension = {
  toolCallId?: string;
  toolName?: string;
  kind: 'approval' | 'generic-tool';
};

type AgentThreadRunContinuation<OUTPUT = unknown> = {
  sourceOutput: MastraModelOutput<OUTPUT>;
  canContinue: () => boolean;
  didPublishTerminal: () => boolean;
};

type AgentThreadRunRecord<OUTPUT = unknown> = {
  agent: Agent<any, any, any, any>;
  /**
   * Where signals sent to this run are kept, as decided when the run was
   * prepared; `undefined` keeps them in this runtime's queues unless
   * `resolveSignalsStore` is set.
   */
  signalsStore?: ThreadSignalsStore;
  /** See {@link AgentThreadRunClaim.resolveSignalsStore}. */
  resolveSignalsStore?: () => Promise<ThreadSignalsStore | undefined> | undefined;
  /** The source output that owns the subscriber-facing broadcast. */
  output: MastraModelOutput<OUTPUT>;
  /** The latest execution segment attached to a suspension-spanning broadcast. */
  currentSegmentOutput?: MastraModelOutput<OUTPUT>;
  runId: string;
  /**
   * The durable execution `runId` named when this record registered. Kept on the record, because an abort can arrive
   * after the run's registry entry is gone and must still name the execution it stops. Unset for a plain agent's run.
   */
  runtimeBindingId?: string;
  streamId: string;
  streamSeq: number;
  /** Claim generation of the durable execution producing this stream, if fenced. */
  generation?: number;
  /**
   * The processes that produce the run's output write this stream to the thread themselves. This process still
   * reads the run for its local subscribers and bookkeeping, but publishes none of the stream's parts or its end.
   */
  produced?: boolean;
  /** Registered by a recovering process: the run's streams under earlier generations are superseded. */
  supersedes?: boolean;
  /** See {@link AgentThreadRunClaim.ownershipLost}. */
  ownershipLost?: () => boolean;
  /** See {@link AgentThreadRunClaim.stepOwner}. */
  stepOwner?: () => object | undefined;
  /**
   * The abort controller of the run's last prepared segment, kept once that segment is cleaned up: a step raising a
   * suspension can end the segment while a sibling tool call of the same step still executes under it.
   */
  segmentAbortController?: AbortController;
  /** This process read the record's own `run-registered` back from the thread topic. */
  registrationSeen?: boolean;
  /** Another process registered the run after this record did, so it executes the run now: that registration's stream. */
  registeredElsewhere?: string;
  /** This process observed a terminal event (`run-aborted`, `run-completed`, `run-failed`) for `registeredElsewhere`. */
  remoteTerminalSeen?: boolean;
  /** Resumes of this parked run that are still setting up; queued input is theirs, see {@link AgentThreadStreamRuntime.holdParkedRunForResume}. */
  resumeHolds?: number;
  /**
   * Another process holds queued work behind this run (`queued-input-waiting`). Kept until the run is released, so a
   * notice that arrives while a resume holds the run still counts once the hold ends. (#30190, #32093)
   */
  queuedInputElsewhere?: boolean;
  /**
   * This record's retake gave up while its handoff was still in flight, so that handoff may yet install the run id
   * on a lease nothing here renews. Ending must leave such a lease to expire rather than release a successor's.
   * Kept on the record, not on the run id: a later execution reusing the id owns its own lease again.
   */
  lateRetakeHandoff?: boolean;
  /**
   * The parked record of the run this registration replaced, kept for a registration that passed
   * `discardIfUnregistered`. If the registration fails, the run stays parked, so this record takes its place again.
   */
  replacedParkedRecord?: AgentThreadRunRecord<any>;

  /** Registration did not get the thread lease, so ending must not release whichever owner holds it. */
  leaseNotAcquired?: boolean;
  lifecycle: AgentThreadRunLifecycle;
  suspensions?: Map<string | undefined, AgentThreadRunSuspension>;
  /** When the record was parked as suspended (ms epoch); drives the TTL sweep. */
  suspendedAt?: number;
  threadId: string;
  resourceId?: string;
  streamOptions: AgentExecutionOptions<OUTPUT>;
  // For local (same-runtime / EventEmitterPubSub) runs, a multicast factory that
  // returns an independent ReadableStream per thread subscriber. The fork does not
  // republish local runs through pubsub, so without this every subscriber (and the
  // caller) would compete over the single `output.fullStream`, starving all but the
  // first reader. Absent for remote runs, whose subscribers already get a dedicated
  // per-subscription stream fed by `stream-part` pubsub events.
  createSubscriberStream?: () => ReadableStream<unknown>;
  /** Mark provider cancellation before its source can reject. */
  markAbortRequested?: () => void;
  /** Force the broadcast/replay view closed after the bounded abort drain grace. */
  abortBroadcast?: () => Promise<void>;
  /** Reliable registration/fence/broadcast/final-terminal delivery for abort. */
  abortDelivery?: Promise<void>;
  /** Shutdown owns this stream's terminal and its lease until running steps settle. */
  shutdownDelivery?: Promise<void>;
  /** Last confirmed thread lease when durable execution abandonment stopped its renewer. */
  abandonedLease?: { owner: string; confirmedSentAt: number };
  /** Exact process-attempt owner authenticated by the thread lease. */
  leaseOwner: string;
  /** Terminalize this exact registered stream independently of provider settlement. */
  finalizeAbort?: () => boolean;
  /** Settles once every stream-part broadcast publish for this run completed. */
  broadcastFinished?: Promise<void>;
  /** The sanitized error part the run's broadcast carried last, if any. */
  failurePart?: () => unknown;
  /** Present only while the broadcast may accept resumed execution segments. */
  continuation?: AgentThreadRunContinuation<OUTPUT>;
  /**
   * Outstanding `run-suspended` terminal publication for this record. Installed
   * synchronously before the publication is awaited so abort re-entry can see
   * it and order its own fencing behind the publication.
   */
  suspensionPublication?: Promise<void>;
  /** Set by `#watchStoredRunCompletion`, which uses `#releaseStoredParkedRun` rather than `finalizeAbort`. */
  storedWatcher?: boolean;
  /**
   * Set only after `run-suspended` publication settled, the record generation
   * was revalidated, and the completion watcher performed its last
   * run/thread-shared effects. Until this marker is set the watcher remains
   * the sole finalizer; afterwards `#releaseParkedRun` owns finalization.
   */
  parked?: boolean;
  /**
   * Set by the completion watcher once this segment's provider output has
   * settled (its source can produce no more parts). Only then may a same-run
   * resume wait for the segment's own terminal delivery.
   */
  providerSettled?: boolean;
  /** The run that held the thread lease when this one was refused it, before anything of it was published. */
  refusedByRunId?: string;
};

type ObservedAdmission = {
  runId: string;
  sourceId: string;
  fromParked: boolean;
  handedOff?: boolean;
  retiredRunIds?: Set<string>;
  retiredSourcesForRun?: Set<string>;
};

type ThreadControlSubscription = {
  ready: Promise<void>;
  references: number;
  observers: number;
  ownedRunIds: Set<string>;
  admittedSignalIds: Set<string>;
  /** Signal IDs survive a run change. Only the admitting replica can transfer a queued copy. */
  observedAdmissions: Map<string, ObservedAdmission>;
  liveAdmittedSignalIds: Set<string>;
  parkedAdmittedSignalIds: Set<string>;
  /**
   * Ids a `signals-cancelled` event named. A forward whose insert failed is
   * reopened to redelivery in `admittedSignalIds` only when it is not one of
   * these: a cancel handled while that insert waited deleted nothing.
   */
  cancelledSignalIds: Set<string>;
  /**
   * Runs this process lost to an execution elsewhere while idle messages or
   * continuations stayed queued here, keyed to the lost execution's stream.
   * The successor's terminal event drains those queues; the lost stream's own
   * terminal event does not, since the run is still executing elsewhere.
   */
  successorRunIds: Map<string, string>;
  /**
   * Runs that another runtime registered on the thread while this one had a run
   * active there, mapped to that run. When one of them ends after the local run
   * parked on a tool suspension, the thread has moved on without the parked run.
   */
  supersedingRunIds: Map<string, string>;
  unsubscribe: () => void;
};

type PreparedThreadRun = {
  threadKey?: string;
  abortController: AbortController;
  cleanup: () => void;
  cleanupAbortedRun?: () => Promise<boolean>;
  output?: WeakRef<{ status: string }>;
  finalizerToken?: object;
  /**
   * Set for a first-party `Agent.stream()` preparation. An abort before the
   * preparation settles keeps the reservation until `Agent.stream()` releases
   * it; that release then hands the thread's queued input to a fresh
   * follow-up run (upstream parity) instead of dropping it.
   */
  abortHandoff?: Pick<AgentThreadRunRecord<any>, 'agent' | 'streamOptions'>;
};

type RejectedRunErrorRecord = {
  error: Error;
  cleanupTimer: ReturnType<typeof setTimeout>;
  /**
   * True when the retained error is an infrastructure failure recorded while
   * settling a cancelled attempt: later same-attempt lookups keep the abort
   * message and attach this error as `Error.cause`. Ordinary abort/reject
   * receipts never set it, so their rejection shape is unchanged.
   */
  infrastructure?: boolean;
};

type PendingIdleSignal<OUTPUT = unknown> = {
  agent: Agent<any, any, any, any>;
  signal: CreatedAgentSignal;
  runId: string;
  resourceId: string;
  threadId: string;
  streamOptions?: AgentExecutionOptions<OUTPUT>;
  onRunRejected?: () => void;
  reserveBeforePreflight?: boolean;
  queueOwnerId?: string;
  cancelled?: boolean;
  /** Guards once-only settlement of a cancelled drain item. */
  cancelSettled?: boolean;
  /** Queued with `queueSignal`: it waits for the thread to be idle, so a run in flight elsewhere must not take it. */
  queued?: boolean;
  /** Requeued after its forward failed: its admission record was forgotten, so the drain records it again. */
  readmit?: boolean;
};

type PendingContinuation<OUTPUT = unknown> = {
  agent: Agent<any, any, any, any>;
  messages: MessageListInput;
  runId: string;
  resourceId: string;
  threadId: string;
  streamOptions?: AgentExecutionOptions<OUTPUT>;
};

type CachedCallerSignal = {
  result: SendAgentSignalResult;
  /** Harness dispatch attempt that owns a still-pending native acknowledgement. */
  admissionAttemptId?: string;
  status: 'pending' | 'accepted' | 'rejected';
};

type ClaimedThreadOwnerStreamOptions =
  | AgentExecutionOptions<any>
  | (() => AgentExecutionOptions<any> | Promise<AgentExecutionOptions<any>>);

type ClaimedThreadOwner<OUTPUT = unknown> = {
  agent: Agent<any, any, any, any>;
  resourceId: string;
  threadId: string;
  streamOptions?: ClaimedThreadOwnerStreamOptions;
  peer?: AdvertisedThreadPeer;
  unsubscribe: () => void;
};

type ClaimedThreadOwnerStartResult<OUTPUT = unknown> = {
  runId: string;
  error?: string;
  /** Only set when this helper proves that Agent.stream was never called. */
  preAdmission?: true;
  /** Set when a run started here; lets the caller join its output (wake action). */
  output?: MastraModelOutput<OUTPUT>;
  /** Upstream #27389: the lease is held by a run this instance's TTL sweep evicted. */
  blocked?: true;
};

type AdvertisedThreadPeer = AgentThreadPeerInfo & {
  sourceId: string;
  unsubscribe: () => void;
};

type ThreadEventListenerRegistration = SubscribeAgentThreadEventsOptions & {
  agent: Agent<any, any, any, any>;
  listener: AgentThreadEventListener;
  lastCount: number;
};

/**
 * What a claimed owner remembers about an idle signal once it has acted on it.
 * A redelivery must not act on the signal again, but it may still have to
 * deliver the caller's reply if the first attempt never reached the backend.
 */
type HandledIdleSignal = {
  /** Where the caller is waiting for its reply. */
  replyTopic: string;
  /** The acceptance reply, kept so a repeat can re-send it verbatim. */
  reply?: AgentThreadIdleSignalAcceptanceEvent;
  /** Whether that reply reached the backend. Set once its publish resolves. */
  replyPublished: boolean;
};

type UnresolvedForwarding = {
  /**
   * The committed item whose forwarding publication rejected: its admission
   * is unknown. Retained with its original payload and stable id — never
   * restored into an ordinary queue, so no completion drain, in-loop or
   * pre-run consumption, sibling advancement, or later forwarding handoff
   * can consume or overtake it automatically.
   */
  signal: CreatedAgentSignal;
  /** Which ordinary queue the item headed when it was committed. */
  queueKind: 'pending' | 'pre-run' | 'idle';
  /** Exact winner the rejected publication targeted. */
  destinationRunId: string;
  /** Exact winner owner token the rejected publication targeted. */
  destinationOwner: string;
  /** Local attempt whose infrastructure receipt carries the original error. */
  receiptRunId: string;
  /** The original publication rejection: unknown admission, not proof unsent. */
  error: Error;
  /**
   * Idle-only settlement identity, preserved for explicit reconciliation.
   * It is never invoked automatically: a later cancellation or drain must
   * not claim the ambiguously published item as locally cancelled/unsent.
   */
  onRunRejected?: () => void;
};

/**
 * A claimed owner's record of a logical cross-agent message it has already
 * accepted. `HandledIdleSignal` remembers the transport request id, but a sender
 * whose acknowledgement never landed retries the *same* logical message with a
 * fresh request id, so accepting has to be remembered against the message's own
 * identity instead. Starting the wake is not idempotent — it re-runs the turn's
 * tools — so the retry must resolve to whatever the first attempt reached.
 */
type AcceptedIdleMessage = {
  /** The run that accepted the logical message, whether queued or started. */
  runId: string;
  /**
   * Set once the accepted message can no longer run (for example it was
   * cancelled while queued), so a retry is told the original outcome instead of
   * waiting on a run that will never start.
   */
  terminalReason?: string;
  /**
   * Set while the first delivery attempt is still resolving its admission — the
   * owner's stream options, the thread control subscription, the execution lease.
   * A duplicate arriving in that window waits on this promise for the real
   * outcome; answering it from the provisional reservation would report a
   * delivery for a wake the first attempt may yet reject.
   */
  admission?: Promise<AcceptedIdleMessage>;
};

type ThreadAdmissionOutcome = {
  action: 'local' | 'remote' | 'blocked';
  runId: string;
};

type PendingThreadAdmission = {
  runId: string;
  /** The agent whose run holds the reservation. */
  agentId: string;
  outcome: Promise<ThreadAdmissionOutcome>;
  /**
   * An idle wake: when it loses the thread it moves the input queued for it to the winner, or keeps it queued here,
   * and answers that input's senders itself (`PreRunInputAnswer`).
   */
  answersInput?: boolean;
};

/** The answer a sender of input queued for an idle wake's reservation waits for. */
type PreRunInputAnswer = {
  /** The input names scopes. The winner's are unknown here, so it is refused instead of moved or kept. */
  scoped: boolean;
  /** The wake lost the thread and took the input off the queue, so the wake answers. */
  taken: boolean;
  deliver: (runId: string) => void;
  fail: (error: unknown) => void;
};

/** The finished run an end-of-run check starts the thread's next turn from. */
type EndedThreadRun = Pick<
  AgentThreadRunRecord<any>,
  'agent' | 'streamOptions' | 'runId' | 'resourceId' | 'threadId' | 'signalsStore' | 'resolveSignalsStore' | 'produced'
> &
  Partial<Pick<AgentThreadRunRecord<any>, 'leaseOwner' | 'runtimeBindingId' | 'streamId'>>;

/** A run's store, or a resolution of it that settles in a write of the thread's stored signals. */
type SignalsStoreRef = ThreadSignalsStore | Promise<ThreadSignalsStore | undefined>;

/** A claimed-owner message queued for a run in flight, tracked so cancelling it ends the logical message. */
type ClaimedQueuedMessage = {
  identity?: string;
  /** The run the logical message was settled on, once it is. */
  runId?: string;
  cancelled?: boolean;
};

const CANCELLED_BEFORE_RUN = 'The accepted message was cancelled before it ran';

/** An idle message forwarded to the run holding the thread lease, kept until that run admits it. */
type ForwardedIdleSignal = {
  pendingIdle: PendingIdleSignal<any>;
  /** The run it was forwarded to, as the owner resolves the address (see `forwardedSignalRunId`). */
  runId: string;
  /** The last lease check found the lease no longer naming `runId`. */
  leaseGone?: boolean;
};

type AgentThreadRuntimeState = {
  threadRunsById: Map<string, AgentThreadRunRecord<any>>;
  threadRunsByStreamId: Map<string, AgentThreadRunRecord<any>>;
  threadKeysByRunId: Map<string, string>;
  remoteThreadKeysByRunId: Map<string, string>;
  remoteAgentIdsByRunId: Map<string, string>;
  unobservedRemoteRunIds: Set<string>;
  activeThreadRunIds: Map<string, string>;
  activeThreadStreamIds: Map<string, string>;
  streamSeqByRunId: Map<string, number>;
  approvalSuspendedRunIds: Set<string>;
  suspendedRunIds: Set<string>;
  suspensionMetadataByRunId: Map<string, Map<string | undefined, AgentThreadRunSuspension>>;
  preRunSignalsByThread: Map<string, CreatedAgentSignal[]>;
  pendingSignalsByThread: Map<string, CreatedAgentSignal[]>;
  /**
   * Per thread key, ids of queued signals sent with `ifActive.expireWithRun`,
   * mapped to the run they were queued for:
   * they belong to the run they were queued for. One that run did not consume
   * is dropped when it ends or loses the thread, never replayed as a
   * follow-up run or handed to another owner.
   */
  runScopedSignalIdsByThread: Map<string, Map<string, string>>;
  // Signal IDs this runtime queued locally before publishing them, mapped to the owner run they were
  // later forwarded to (if any). Replays of these are echoes, except one addressed to that forwarded owner.
  locallyQueuedSignalIdsByThread: Map<string, Map<string, string | undefined>>;
  // Signal IDs this runtime took from its queues as a turn's input. A copy of one forwarded back from another
  // process is never admitted again, so one message starts at most one turn here. (#30190)
  startedSignalIdsByThread: Map<string, Set<string>>;
  pendingSignalListenersByRunId: Map<string, Set<PendingSignalListener>>;
  /**
   * Threads whose queued signals belong to a run whose execution here lost it
   * before the run's next execution registered, keyed by thread key to that
   * execution's record. The next registration takes the queues: one in this
   * process adopts them, one of the same run elsewhere gets them re-published.
   */
  lostRunsByThread: Map<string, AgentThreadRunRecord<any>>;
  pendingIdleSignalsByThread: Map<string, PendingIdleSignal<any>[]>;
  pendingIdleThreadKeysByRunId: Map<string, string>;
  inflightIdleThreadKeysByRunId: Map<string, string>;
  inflightIdleAgentIdsByRunId: Map<string, string>;
  /**
   * Idle messages this runtime forwarded to another process's lease-owning run, keyed by thread key and then
   * signal ID. A forward can reach the owner after its run has finished locally, and the owner then drops it, so
   * each copy is kept until the owner admits it on that run (`user-message-admitted`, or the pending presentation
   * from owners that predate it) and is queued
   * again here if the run ends first, or if the lease stops naming that run (see `forwardedIdleLeaseChecks`).
   */
  forwardedIdleSignalsByThread: Map<string, Map<string, ForwardedIdleSignal>>;
  /** Per thread key, the timer that checks the lease while `forwardedIdleSignalsByThread` holds messages for it. */
  forwardedIdleLeaseChecks: Map<string, ReturnType<typeof setInterval>>;
  /**
   * Runs the suspended-run TTL sweep evicted, mapped to when their lease was last
   * known to be extended. The sweep keeps their lease, so until it lapses an idle
   * send loses the lease to a run that no longer exists here.
   */
  sweptLeasedRunIds: Map<string, number>;
  /** Owning agent id of each swept parked run, preserving cross-agent serialization across TTL sweeps. */
  sweptLeaseAgentIds: Map<string, string>;
  /** Lease renewals still awaiting a result, by runId. */
  pendingLeaseRenewals: Map<string, number>;
  /** A dequeued idle message retains its cancellation identity until execution begins. */
  drainingIdleSignalsByThread: Map<string, PendingIdleSignal<any>>;
  /**
   * An outstanding verified-loss forwarding handoff per thread: the original
   * owner positively lost the lease to a foreign winner and is transferring
   * its ordered queued tail to that winner by publication only. Presence is
   * an exclusive marker — a competing observer/drain must not capture the
   * same queued work while the handoff's publications are outstanding.
   */
  foreignWinnerHandoffsByThread: Map<string, { owner: string; runId: string }>;
  /**
   * Fail-closed retention for an ambiguously published forward per thread.
   * Once a committed forwarding publication rejects, the runtime cannot
   * tell whether the winner admitted the item (a generic rejection is not
   * proof it never arrived), so the item is fenced here pending an
   * authoritative disposition or explicit reconciliation — neither of which
   * is implemented (no shared ledger/service or public reconciliation API
   * exists absent a product decision). Presence fences every automatic
   * execution path on the thread; retention is in-memory only, with no
   * guaranteed liveness or crash durability. Receipt/admission TTL expiry
   * never converts this entry back into executable work.
   */
  unresolvedForwardingsByThread: Map<string, UnresolvedForwarding>;
  /**
   * Threads whose storage-backed run ended here within one lease TTL, so the thread's control events stay subscribed:
   * the run's worker can still hold its lease, and a sender in another process forwards to it.
   */
  recentlyEndedStoredRunTimers: Map<string, ReturnType<typeof setTimeout>>;
  /** The owners each thread's lease is being released from, until the backend answers. */
  releasingLeaseOwners: Map<string, Set<string>>;
  /** A follow-up of a storage-backed run also names its run id and the store its leftovers were read from. */
  drainingPendingSignalsByThread: Map<
    string,
    { signal: CreatedAgentSignal; cancelled: boolean; handedOff: boolean; runId?: string; store?: ThreadSignalsStore }
  >;
  pendingContinuationsByThread: Map<string, PendingContinuation<any>[]>;
  claimedThreadOwnerDiscoveries: Map<string, Promise<string | undefined>>;
  /** Idle-start reservations whose execution lease has not resolved yet. */
  pendingThreadAdmissions: Map<string, PendingThreadAdmission>;
  /** By thread, settles once the newest signal persisted to it while idle finished its broadcast and gave up the lease. */
  persistedSignalBroadcasts: Map<string, Promise<void>>;
  storedSignals: StoredRunSignals<EndedThreadRun>;
  /** Call scopes of runs this process reserved through an idle start, until their record registers. */
  reservedRunScopes: Map<string, string[] | undefined>;
  /**
   * Idle signals this process has already acted on, keyed by request id, with the
   * reply it sent. Backends deliver at least once, so a redelivery of a signal
   * that already started or joined a run must not queue it again or start a
   * second run — the wake path is not idempotent — but it may still have to
   * re-send a reply that never reached the caller.
   */
  handledIdleSignals: ReturnType<typeof createRecentRequests<HandledIdleSignal>>;
  /**
   * Logical cross-agent messages this process has already accepted, keyed by
   * target agent, thread, source peer and message id — the identity a sender
   * preserves when it retries a message whose acknowledgement never landed.
   */
  acceptedIdleMessagesByIdentity: ReturnType<typeof createRecentRequests<AcceptedIdleMessage>>;
  /**
   * Claimed-owner messages queued for a run in flight, keyed by {@link claimedQueuedMessageKey}: the thread and the
   * signal id, since callers may choose signal ids and two threads can queue the same one.
   */
  claimedQueuedMessages: ReturnType<typeof createRecentRequests<ClaimedQueuedMessage>>;
  /**
   * Streams this process registered on a thread. A retained backend replays a registration to every later
   * subscription, including one opened after the run ended here and its record was dropped, and the ending process
   * of a produced run may not have published the run's end yet. Such a replay names a run nothing consumes: it is
   * still shown, but never becomes the thread's active run again. A stream is listed again when its run ends here, so
   * newer registrations can't push it out before then. The suspended-run sweep drops a record without ending its run,
   * so it removes the stream from this set.
   */
  registeredStreamIds: ReturnType<typeof createRecentRequests<true>>;
  claimedThreadOwners: Map<string, ClaimedThreadOwner<any>>;
  advertisedThreadPeers: Map<string, AdvertisedThreadPeer>;
  watchedThreadStreamIds: Set<string>;
  /**
   * The restored declines of the latest segment registered per run id on this PubSub
   * (the output's live set), so a subscriber can read them (`_hasRestoredDecline`) for
   * the parts it reads, however far behind the pump it is. Bounded.
   */
  latestSegmentRestoredDeclines: Map<string, ReadonlySet<string>>;
  preparedRunsById: Map<string, PreparedThreadRun>;
  /** A reservation outlives its abort while a write could overwrite a successor's marker or delete its thread. */
  preparationWritesByRunId: Map<string, { key: string; pending: number; aborted: boolean }>;
  /** Active preparation attempts bound to their current reservation so cancellation never expires on tombstone TTL. */
  preparationAttemptsByRunId: Map<
    string,
    Set<{ key: string; aborted: boolean; abortCleanups: Array<() => Promise<void>> }>
  >;
  /** Unique per-reservation owner tokens so run-scoped signals never collide across reused public run ids. */
  reservationOwnerTokensByRunId: Map<string, string>;
  reservedAgentIdsByRunId: Map<string, string>;
  reservationWaitersByRunId: Map<string, Array<() => void>>;
  resumeTailsByRunId: Map<string, Promise<void>>;
  abortedRunIds: Set<string>;
  /**
   * Aborted-run tombstones created while the run was parked on (or entering) a suspension. Stop on
   * a parked run is the decision on it, so these never admit a later resume (PF-5928).
   */
  parkedAbortRunIds: Set<string>;
  /**
   * The durable execution each tombstone in `abortedRunIds` stopped, when the abort found one. A later execution that
   * reuses the run id was never aborted. An id aborted while it was only reserved has no entry: the abort is meant for
   * the start that holds the reservation.
   */
  abortedRunBindingsByRunId: Map<string, string>;
  abortedRunCleanupTimersByRunId: Map<string, ReturnType<typeof setTimeout>>;
  rejectedRunErrorsByRunId: Map<string, RejectedRunErrorRecord>;
  acceptedCallerSignals: Map<string, CachedCallerSignal>;
  callerSignalIdsByRunId: Map<string, Set<string>>;
  /** Bounded stable signal-id admissions retained beyond run termination. */
  signalAdmissionsByThread: Map<
    string,
    Map<
      string,
      {
        payloadKey: string;
        runId: string;
        expiresAt: number;
        admissionAttemptId?: string;
        /** The queue may come back from this run. Keep runId for the original caller's receipt. */
        forwardedToRunId?: string;
        admittedBy?: string;
      }
    >
  >;
  /** One unref'd sweep timer evicts expired admissions across otherwise-idle threads. */
  signalAdmissionCleanupTimer?: ReturnType<typeof setTimeout>;
  /** Process-attempt lease owner tokens keyed by the stable public run id. */
  leaseOwnerTokensByRunId: Map<string, string>;
  /** Exact authenticated identity for the one current remote segment per thread. */
  remoteStreamIdentityByThread: Map<
    string,
    { runId: string; streamId: string; leaseOwner: string; streamSeq: number; runtimeBindingId?: string }
  >;
  pendingOutputWaiters: Map<
    string,
    Array<{ resolve: (out: MastraModelOutput<any>) => void; reject: (error: Error) => void }>
  >;
  registrationPublishesByStreamId: Map<string, Promise<void>>;
  broadcastsByStreamId: Map<string, Promise<void>>;
  /**
   * Fenced run ids, each with the runtime binding of the execution the abort stopped. A plain agent's run has no
   * binding, so its fence holds `undefined`, which names no durable execution.
   */
  resumeFencedRunIds: Map<string, string | undefined>;
  startingQueuedRunIds: Set<string>;
  /** Run ids an idle `persist` signal holds while its storage write is pending. */
  persistingIdleRunIds: Set<string>;
  /**
   * Active lease-renewal timers keyed by runId. Set when the owner
   * process wins the cross-process lease, cleared on release. Stored
   * here (not on a Map<key,timer>) so a run's renewal timer survives even
   * if `activeThreadRunIds` is rotated by a follow-up signal.
   */
  leaseRenewalTimers: Map<string, ReturnType<typeof setInterval>>;
  leaseOwners: Map<string, string>;
  /**
   * Per-run local lease deadline: one TTL after the last acquire or renewal
   * this process sent and had confirmed. When it fires, the run can no longer
   * prove it still holds the lease, so it is aborted.
   */
  leaseDeadlines: Map<string, { timer: ReturnType<typeof setTimeout>; confirmedSentAt: number }>;
  leaseFences: Map<string, () => Promise<void>>;
  /** A run's in-flight attempt to take back a lease that lapsed, so the renewal, deadline and fence share one. */
  leaseRetakes: Map<string, Promise<boolean>>;
  /**
   * Resumes of a parked run moving its lease in this process, by run id. A hand-back that lands late restarts the
   * parked renewal only while none is in flight, since such a resume stopped that renewal on purpose.
   */
  parkedLeaseMoves: Map<string, number>;
  /** Runs this runtime stopped because another run holds their thread lease, until their abort is broadcast. */
  leaseLostRunIds: Set<string>;
  /**
   * Streams of runs a shutting-down Mastra is handing back, by stream id. `ending` while an aborted run gets a
   * moment to stop: its parts still go out, but its own end publishes nothing and keeps its lease. `ended` once
   * shutdown published its terminal event and released its lease: nothing more goes out for it.
   */
  shutdownStreams: Map<string, 'ending' | 'ended'>;
  /**
   * Streams registered with `discardIfUnregistered` whose `run-registered` publish failed. Followers never learned of
   * them, so their parts stay off the thread, and their end is announced as `run-discarded`: a `run-completed` would
   * end the run for followers, although a resume whose registration failed leaves the run parked.
   */
  unregisteredStreamIds: Set<string>;
  threadEventListeners: Set<ThreadEventListenerRegistration>;
  threadControlSubscriptions: Map<string, ThreadControlSubscription>;
  /**
   * Thread subscribers reading a run's stream, by run id, with the stream each
   * reads. A parked run that continues across its suspension keeps its stream
   * open; once the thread moves on without it, its readers stop and read the
   * runs queued behind it.
   */
  runStreamReaders: Map<string, Set<{ streamId: string; stop: () => void }>>;
  /**
   * Parked records the thread moved on without: swept, taken over, released or
   * aborted. A subscriber that queued one before reading it skips it instead of
   * waiting on its open stream, and ends an aborted one with an abort.
   */
  displacedRecords: WeakMap<AgentThreadRunRecord<any>, 'moved-on' | 'aborted'>;
};

export type AgentThreadState = 'active' | 'idle';

export type ActiveThreadRun = { runId: string; resourceId?: string; threadId: string };

type AgentThreadRunContinuationMode = 'across-suspension';

/** The durable execution claim producing a run, when the run is fenced. */
type AgentThreadRunClaim = {
  /**
   * Whether the execution producing the run lost its claim to another
   * execution. That execution holds the run's thread lease under the same
   * runId, so a run that ends after losing its claim leaves the lease alone
   * and leaves the follow-ups queued for it to the run's next execution.
   */
  ownershipLost?: () => boolean;
  /**
   * The object a durable run's steps mark themselves running under (its registry entry). A run that loses its
   * thread lease lets those steps finish before it stops; a run this runtime prepared uses its own abort signal.
   */
  stepOwner?: () => object | undefined;
  /**
   * Where the run keeps the signals sent to it, as decided when it was
   * prepared and carried in its workflow input. Absent for a run that keeps
   * them in this runtime's queues.
   */
  signalsStore?: ThreadSignalsStore;
  /**
   * For a run that keeps its signals in storage whose store could not be
   * resolved when it registered: resolves it again. A send, cancel or check
   * of the thread for the run calls it until it resolves.
   */
  resolveSignalsStore?: () => Promise<ThreadSignalsStore | undefined> | undefined;
  /** The run's producers write the new stream to the thread; see {@link AgentThreadRunRecord.produced}. */
  produced?: boolean;
  /**
   * The new stream carries on a run that already ran, in a process that may never have held it: local subscribers get
   * a synthetic `start` for it, as for a later stream of a run this process registered before.
   */
  resumes?: boolean;
};

export type AgentThreadStrictRegistrationOptions = AgentThreadRunClaim & {
  strict: true;
  continuation?: AgentThreadRunContinuationMode;
  /**
   * Revalidates ownership held outside this runtime (for example, a durable
   * recovery lease). A validation failure rolls back local registration but
   * deliberately leaves the same-run thread lease intact for the new owner.
   */
  validate?: () => void | Promise<void>;
  /**
   * Claim generation of the durable execution producing this run. A recovering
   * process strictly re-registers the run under a later generation, and
   * subscribers stop following the run's streams under earlier generations.
   */
  generation?: number;
};

type AgentThreadStreamRegistrationOptions = AgentThreadRunClaim & {
  strict?: false;
  continuation?: AgentThreadRunContinuationMode;
  /**
   * Claim generation of the durable execution producing this run. Stamped on
   * the stream; unlike a strict registration's, it supersedes nothing — a
   * resume claims a later generation but follows a cleanly suspended half.
   */
  generation?: number;
  /**
   * When the `run-registered` publish fails, keep the stream off the thread: none of its parts go out, and its end is
   * announced as `run-discarded`. Only for a caller that runs nothing without the registration, such as a durable
   * resume, whose run stays parked: any other run executes anyway, and followers show it from its first part.
   */
  discardIfUnregistered?: boolean;
  /**
   * The run starts here, so it must not run while another run holds the thread lease: when that one refuses it, the
   * registration rejects with an {@link AgentThreadLeaseConflictError} instead of leaving the run without a lease. A
   * backend that fails refuses nobody.
   */
  refuseWithoutLease?: boolean;
};

/** A run that is about to start, and the thread it starts on, as its registration will name it. */
export type ThreadLeaseStartOptions = {
  runId: string;
  memory?: AgentExecutionOptions<any>['memory'];
  requestContext?: RequestContext;
  abortSignal?: AbortSignal;
};

/** What a non-strict registration resolves with once its `run-registered` event is published. */
export type AgentThreadRunRegistered = {
  /** The thread stream this registration opened, which a durable execution records on its claim. */
  streamId: string;
  /** The thread the stream is on, as the registration resolved it, so the claim names the same one. */
  threadId: string;
  resourceId?: string;
};

export type AgentThreadRunRegistration = AgentThreadRunRegistered & {
  /**
   * Remove this exact registration. Callers that lost an external ownership
   * claim can preserve the same-run thread lease for its successor.
   */
  rollback(options?: { releaseLease?: boolean }): Promise<void>;
};

/** The thread a produced stream is written to, as its claim names it. */
export type ProducedThreadTarget = { threadId: string; resourceId?: string };

/** One part a producing process writes to a produced stream. */
export type ProducedThreadPart = {
  runId: string;
  streamId: string;
  /** The part as the run stream carries it; it is sanitized for the thread on publish. */
  part: unknown;
  /** `exec:<executionId>` of the execution that produced it, never a runtime's own source id. */
  sourceId: string;
  generation?: number;
  /** When the part was produced (ms epoch); defaults to the stamp the chunk carries. */
  producedAt?: number;
};

/** A registered stream of a run, as one subscription knows it. */
type RunHalfRegistration = {
  streamSeq: number;
  /** A registration that can still be discarded. It answers nothing until its stream shows it ran. */
  tentative?: boolean;
  sourceId?: string;
  generation?: number;
  order: number;
  /** The sequence is a follower's placeholder until the stream's registration supplies the real one. */
  provisional?: boolean;
};

type SerializableAgentSignal = AgentSignal & Pick<CreatedAgentSignal, 'id' | 'createdAt'>;

type AgentThreadStreamRuntimeEvent =
  | {
      type: 'run-registered';
      runId: string;
      streamId: string;
      streamSeq: number;
      sourceId?: string;
      leaseOwner: string;
      agentId?: string;
      generation?: number;
      /** See {@link AgentThreadRunRecord.supersedes}. */
      supersedes?: boolean;
      /** The run keeps the signals sent to it in storage. Absent when it does not, or from a release that never says. */
      signalsStored?: boolean;
      /** Lets observers distinguish pending signals of different executions of a reused id. */
      runtimeBindingId?: string;
      /** The stream's producers write it to the thread (see {@link AgentThreadRunRecord.produced}). Absent: relayed. */
      mode?: 'produced';
      /** The registration can still be discarded: the stream answers the run's suspension only once it runs. */
      discardable?: boolean;
    }
  | {
      type: 'run-aborting';
      runId: string;
      streamId: string;
      leaseOwner: string;
      /** Fork (PF-6640 sync): why the run stops, e.g. {@link THREAD_LEASE_LOST_ABORT_REASON}. */
      reason?: string;
    }
  | {
      type: 'stream-part';
      runId: string;
      streamId: string;
      part: unknown;
      sourceId: string;
      leaseOwner: string;
      generation?: number;
      /** Epoch ms the part was produced; publishing can lag behind it. */
      producedAt?: number;
      /** Kept by save-time trims; removed only when the whole run is trimmed. */
      pinned?: boolean;
    }
  | {
      type: 'run-completed';
      runId: string;
      streamId?: string;
      persisted?: boolean;
      /**
       * The run's final status; `success` means storage holds all of it and nothing is left to act on. A shutdown
       * hand-back of a durable run sends `interrupted`, which isn't final: recovery can continue the run.
       */
      status?: string;
      leaseOwner?: string;
      /** Remains non-authoritative even if retention evicts the recovery registration. */
      superseded?: boolean;
      /**
       * The sanitized error part a failed run ended with. It outlives the run's unsaved output, which is trimmed soon
       * after the run ends, so a subscriber that reopens later still learns why the run failed.
       */
      failure?: unknown;
    }
  | { type: 'run-suspended'; runId: string; streamId?: string; leaseOwner?: string }
  /**
   * A process holding queued work behind run `runId`, which it doesn't execute, asks the run's holder to let go of the
   * thread if the run counts as ended for queued work: parked with auto-resume on. (#30190, #32093)
   */
  | { type: 'queued-input-waiting'; runId: string; sourceId: string }
  /** The holder of run `runId`, parked with auto-resume on, let go of the thread for queued work. (#30190, #32093) */
  | { type: 'parked-run-released'; runId: string; streamId: string; sourceId: string }
  | { type: 'run-discarded'; leaseOwner?: string; runId: string; streamId: string }
  // Without a streamId the sender found the run through the thread lease, not a stream it watches.
  | {
      type: 'run-abort-requested';
      leaseOwner?: string;
      runId: string;
      streamId?: string;
      clearPendingSignals?: boolean;
    }
  | { type: 'signals-cancelled'; signalIds: string[] }
  // runId is the run whose trim removes the entry; a cancellation has no owning run.
  | { type: 'user-message-presentation'; runId?: string; chunk: UserMessagePendingChunk | UserMessageCancelledChunk }
  | { type: 'user-message-delivered'; signalId: string }
  // The owner admitted a forwarded message on admittedRunId. Unlike the presentation, it carries no runId of its own, so
  // the run's trim keeps it for a forwarder that reads the thread after that run ended.
  | {
      type: 'user-message-admitted';
      signalId: string;
      admittedRunId: string;
      sourceId?: string;
      fromParked?: boolean;
      /** The forward a parked replica admitted, to distinguish a late competing copy from a handoff. */
      receivedFrom?: string;
    }
  // Non-user signals admitted by another process executing the run, so stale copies elsewhere drop them.
  | {
      type: 'signal-admitted';
      signalId: string;
      admittedRunId: string;
      sourceId?: string;
      fromParked?: boolean;
      receivedFrom?: string;
    }
  | { type: 'run-aborted'; leaseOwner?: string; runId: string; streamId?: string; superseded?: boolean }
  | { type: 'run-failed'; leaseOwner?: string; runId: string; streamId?: string; error: string }
  | {
      type: 'signal-enqueued';
      runId: string;
      signal: SerializableAgentSignal;
      sourceId: string;
      preRun?: boolean;
      /** Transfer of already queued input to a successor. A retry can come from the same source. */
      handoff?: boolean;
      /** The sender owns a local reservation for this run and already queued the signal in its own pre-run queue. */
      ownerQueued?: boolean;
      /** The sender holds the message until the run admits it, and queues it again if the run ends first. (#30190) */
      senderKeepsCopy?: boolean;
      /** The sender stored the signal for the run itself, so the run's holder must not store it again. */
      stored?: boolean;
      /**
       * Queued input (`queueSignal`, `queueMessage`): the run's holder queues it for after that run instead of
       * joining it. Absent from senders before this field, whose forwards join the run as before.
       */
      queued?: boolean;
      /** Signal was sent with `ifActive.expireWithRun: true` and must never outlive or transfer past its target run. */
      expireWithRun?: boolean;
      /** Exact execution identity targeted by an `expireWithRun: true` forward so delayed events cannot hit a successor. */
      targetRuntimeBindingId?: string;
      targetStreamId?: string;
      targetLeaseOwner?: string;
    }
  | {
      type: 'idle-signal-enqueued';
      runId: string;
      signal: SerializableAgentSignal;
      sourceId: string;
      requestId: string;
      replyTopic: string;
      targetSourceId: string;
      /**
       * Caller's absolute deadline. Optional only on the wire: current senders
       * always set it, but during a rolling deploy an older process publishes
       * `timeoutMs` instead. The receiving handler normalizes.
       */
      expiresAt?: number;
      /** Legacy relative window from pre-`expiresAt` senders. */
      timeoutMs?: number;
      /**
       * The sender asks for this to join a run in flight at the owner. Absent (queued input, and every
       * sender from before this field) keeps it waiting until the thread is idle.
       */
      joinActiveRun?: boolean;
      /**
       * The same signal with the sender's `ifActive` attributes, for an owner that hands it to a run in flight. The
       * sender can't see that run, so `signal` carries its `ifIdle` attributes.
       */
      joinSignal?: SerializableAgentSignal;
      /** Propagates `ifActive.expireWithRun: true` when joining or forwarding to an active run. */
      expireWithRun?: boolean;
      /**
       * JSON-safe snapshot of the caller's request context (see `snapshotRequestContextEntries`), so the owner's
       * run resolves request-scoped model, instructions and memory as the caller's would. Absent from senders
       * before this field, and when the caller passed no context.
       */
      requestContextEntries?: Record<string, unknown>;
    };

type AgentThreadIdleSignalAcceptanceEvent =
  | { type: 'idle-signal-accepted'; requestId: string; runId: string; sourceId: string }
  | {
      type: 'idle-signal-rejected';
      requestId: string;
      runId: string;
      sourceId: string;
      error: string;
      /** Internal wire marker; sender may safely release this attempt's admission. */
      preAdmission?: boolean;
    };

type AgentThreadOwnerDiscoveryEvent =
  | {
      type: 'thread-owner-request';
      key: string;
      requestId: string;
      replyTopic: string;
      sourceId: string;
      /** Caller's absolute deadline; optional on the wire (legacy senders omit it). */
      expiresAt?: number;
      /**
       * Set when the requester wants to own the thread itself (as opposed to
       * looking the owner up for signal delivery). Owners may yield to it.
       */
      intent?: 'claim';
      /** Lease owner the request is addressed to. Older senders omit it. */
      targetSourceId?: string;
    }
  | { type: 'thread-owner-response'; key: string; requestId: string; sourceId: string };

type AgentThreadPeerDiscoveryEvent =
  // expiresAt is optional on the wire: legacy senders omit it.
  | { type: 'thread-peer-request'; requestId: string; replyTopic: string; sourceId: string; expiresAt?: number }
  | { type: 'thread-peer-response'; requestId: string; peer: AgentThreadPeerInfo; sourceId: string };

function toPublicThreadPeer(peer: AdvertisedThreadPeer): Omit<AdvertisedThreadPeer, 'unsubscribe'> {
  const { unsubscribe: _unsubscribe, ...publicPeer } = peer;
  return publicPeer;
}

function createThreadPeerId(agentId: string, resourceId: string, threadId: string): string {
  return [agentId, resourceId, threadId].map(part => encodeURIComponent(part)).join(':');
}

function getIdleRunRejectedHandler(ifIdle: unknown): (() => void) | undefined {
  const handler = (ifIdle as { _onThreadStreamRunRejected?: unknown } | undefined)?._onThreadStreamRunRejected;
  return typeof handler === 'function' ? () => handler() : undefined;
}

function getIdleSignalDiscardHandler(ifIdle: unknown): (() => void) | undefined {
  const handler = (ifIdle as { _onThreadStreamSignalDiscarded?: unknown } | undefined)?._onThreadStreamSignalDiscarded;
  return typeof handler === 'function' ? () => handler() : undefined;
}

/**
 * PF-5928 option A (PM decision): a signal carrying fork PF-4229 lineage is
 * deduplicated only by the fork's admission model (caller signal id + payload
 * tombstones, Harness durable admission). Upstream #24774's in-memory
 * `(agent, thread, sourcePeerId, messageId)` ledger must neither read nor write
 * for it. Lineage is the reserved `metadata.logicalMessageId` key the Harness
 * stamps on every lineaged signal (it survives pubsub serialization with the
 * signal) or a `logicalMessageIdentity` on the run's stream options.
 *
 * - `'none'`: no lineage claimed; upstream dedup applies unchanged.
 * - `'valid'`: validated lineage; upstream dedup is bypassed.
 * - `'invalid'`: a lineage key is present but malformed. Treated as lineaged
 *   (never folded into the upstream ledger) and refused at admission, so a
 *   misclassified signal can never silently lose its lineage.
 *
 * Retire when upstream supports the fork's identity, payload-conflict and
 * retention semantics (see PF-5928 logical-identity decision).
 */
type ForkSignalLineage = 'none' | 'valid' | 'invalid';

function forkSignalLineage(signal: AgentSignal, streamOptions?: unknown): ForkSignalLineage {
  const metadata = signal.metadata as unknown;
  const metadataClaimsLineage =
    typeof metadata === 'object' &&
    metadata !== null &&
    !Array.isArray(metadata) &&
    Object.hasOwn(metadata, LOGICAL_MESSAGE_ID_METADATA_KEY);
  const streamIdentity = (streamOptions as { logicalMessageIdentity?: unknown } | undefined)?.logicalMessageIdentity;
  if (!metadataClaimsLineage && streamIdentity === undefined) return 'none';
  if (metadataClaimsLineage && getLogicalMessageId(metadata) === undefined) return 'invalid';
  if (streamIdentity !== undefined) {
    try {
      normalizeLogicalMessageInputIdentity(streamIdentity);
    } catch {
      return 'invalid';
    }
  }
  return 'valid';
}

function forkSignalLineageError(): TypeError {
  return new TypeError(
    `Agent signal metadata.${LOGICAL_MESSAGE_ID_METADATA_KEY} or logicalMessageIdentity is malformed; a lineaged signal must carry a valid logical message id`,
  );
}

function hasFullLogicalMessageIdentity(ifIdle: unknown): boolean {
  const identity = (ifIdle as { streamOptions?: { logicalMessageIdentity?: unknown } } | undefined)?.streamOptions
    ?.logicalMessageIdentity;
  return typeof identity === 'object' && identity !== null && 'response' in identity;
}
const MAX_LOCALLY_QUEUED_SIGNAL_IDS_PER_THREAD = 1000;
// Resume fences outlive their stream segment until the suspended snapshot is gone, so cap them.
const MAX_RESUME_FENCED_RUN_IDS = 1000;

function createRuntimeState(): AgentThreadRuntimeState {
  return {
    threadRunsById: new Map(),
    threadRunsByStreamId: new Map(),
    threadKeysByRunId: new Map(),
    remoteThreadKeysByRunId: new Map(),
    remoteAgentIdsByRunId: new Map(),
    unobservedRemoteRunIds: new Set(),
    activeThreadRunIds: new Map(),
    activeThreadStreamIds: new Map(),
    streamSeqByRunId: new Map(),
    approvalSuspendedRunIds: new Set(),
    suspendedRunIds: new Set(),
    suspensionMetadataByRunId: new Map(),
    preRunSignalsByThread: new Map(),
    pendingSignalsByThread: new Map(),
    runScopedSignalIdsByThread: new Map(),
    locallyQueuedSignalIdsByThread: new Map(),
    startedSignalIdsByThread: new Map(),
    pendingSignalListenersByRunId: new Map(),
    lostRunsByThread: new Map(),
    pendingIdleSignalsByThread: new Map(),
    pendingIdleThreadKeysByRunId: new Map(),
    inflightIdleThreadKeysByRunId: new Map(),
    inflightIdleAgentIdsByRunId: new Map(),
    forwardedIdleSignalsByThread: new Map(),
    forwardedIdleLeaseChecks: new Map(),
    sweptLeasedRunIds: new Map(),
    sweptLeaseAgentIds: new Map(),
    pendingLeaseRenewals: new Map(),
    drainingIdleSignalsByThread: new Map(),
    releasingLeaseOwners: new Map(),
    recentlyEndedStoredRunTimers: new Map(),
    drainingPendingSignalsByThread: new Map(),
    foreignWinnerHandoffsByThread: new Map(),
    unresolvedForwardingsByThread: new Map(),
    pendingContinuationsByThread: new Map(),
    claimedThreadOwnerDiscoveries: new Map(),
    pendingThreadAdmissions: new Map(),
    persistedSignalBroadcasts: new Map(),
    storedSignals: createStoredRunSignals<EndedThreadRun>(),
    reservedRunScopes: new Map(),
    handledIdleSignals: createRecentRequests<HandledIdleSignal>(),
    acceptedIdleMessagesByIdentity: createRecentRequests<AcceptedIdleMessage>(),
    claimedQueuedMessages: createRecentRequests<ClaimedQueuedMessage>(),
    registeredStreamIds: createRecentRequests<true>(),
    claimedThreadOwners: new Map(),
    advertisedThreadPeers: new Map(),
    watchedThreadStreamIds: new Set(),
    latestSegmentRestoredDeclines: new Map(),
    preparedRunsById: new Map(),
    preparationWritesByRunId: new Map(),
    preparationAttemptsByRunId: new Map(),
    reservationOwnerTokensByRunId: new Map(),
    reservedAgentIdsByRunId: new Map(),
    reservationWaitersByRunId: new Map(),
    resumeTailsByRunId: new Map(),
    abortedRunIds: new Set(),
    parkedAbortRunIds: new Set(),
    abortedRunBindingsByRunId: new Map(),
    abortedRunCleanupTimersByRunId: new Map(),
    rejectedRunErrorsByRunId: new Map(),
    acceptedCallerSignals: new Map(),
    callerSignalIdsByRunId: new Map(),
    signalAdmissionsByThread: new Map(),
    leaseOwnerTokensByRunId: new Map(),
    remoteStreamIdentityByThread: new Map(),
    pendingOutputWaiters: new Map(),
    registrationPublishesByStreamId: new Map(),
    broadcastsByStreamId: new Map(),
    resumeFencedRunIds: new Map(),
    startingQueuedRunIds: new Set(),
    persistingIdleRunIds: new Set(),
    leaseRenewalTimers: new Map(),
    leaseOwners: new Map(),
    leaseDeadlines: new Map(),
    leaseFences: new Map(),
    leaseRetakes: new Map(),
    parkedLeaseMoves: new Map(),
    leaseLostRunIds: new Set(),
    shutdownStreams: new Map(),
    unregisteredStreamIds: new Set(),
    threadEventListeners: new Set(),
    threadControlSubscriptions: new Map(),
    runStreamReaders: new Map(),
    displacedRecords: new WeakMap(),
  };
}

type ThreadRegistrationListener = (
  event: Extract<AgentThreadStreamRuntimeEvent, { type: 'run-registered' }>,
  trustedRecord: AgentThreadRunRecord<any>,
) => void;

/**
 * Immutable lease-ownership provenance for one thread-lease operation.
 *
 * Captured synchronously BEFORE the operation's provider await (and refreshed
 * for the renewal timer / run record the settled operation itself installs),
 * then passed into transfer/release cleanup instead of rereading the mutable
 * maps by run id. A successor installed for the same run id while the
 * operation is outstanding — including one that re-adopts the retained token,
 * where token equality cannot distinguish the attempts — replaces the run
 * record and/or the renewal timer, so cleanup fences on all three captured
 * identities. A record that is merely absent was trimmed, not adopted.
 */
type ThreadLeaseOperationProvenance = {
  runId: string;
  token: string | undefined;
  timer: ReturnType<typeof setInterval> | undefined;
  record: AgentThreadRunRecord<any> | undefined;
};

let agentThreadRuntimeInstanceSequence = 0;

/** PF-7473: shared empty result for the common no-run-scoped-signal path. */
const NO_RUN_SCOPED_SIGNALS: ReadonlySet<string> = new Set<string>();

export class AgentThreadStreamRuntime {
  // Upstream parity (PF-5928): resolved lazily by `#getSourceId()`, from
  // `globalThis.crypto`, when the runtime first participates in a thread. The
  // fork's eager `node:crypto` initializer made the getter's fallback dead code
  // and drew the module singleton's id at import time.
  #id?: string;
  #statesByPubSub = new WeakMap<PubSub, AgentThreadRuntimeState>();
  #threadRegistrationListenersByPubSub = new WeakMap<PubSub, Map<string, Set<ThreadRegistrationListener>>>();
  #threadOutputRegistrations = new WeakMap<object, Promise<void>>();
  #threadOutputTerminals = new WeakMap<object, Promise<void>>();
  /**
   * Per resumed segment's output, the tool terminals its stream carried (see `captureToolTerminals` in
   * `#withBroadcastStream`).
   */
  #resumedToolTerminals = new WeakMap<object, Promise<ReadonlyMap<string, unknown>>>();
  /**
   * Parked-abort delivery receipts keyed by the exact retired output object.
   * `#finalizeParkedRunRelease` installs the retired attempt's authenticated
   * `run-aborted` publication here: a same-run successor replaces the run-id
   * record, and the retired output's terminal entry already settled at its
   * suspension, so this output-scoped entry is the only lookup that still
   * resolves to THIS attempt's publication after replacement.
   */
  #threadOutputParkedAbortDeliveries = new WeakMap<object, Promise<void>>();
  #eagerAbortListenersByStreamId = new Map<string, Set<() => void>>();
  #preparedRunsByAbortSignal = new WeakMap<AbortSignal, PreparedThreadRun>();
  #stalledLeaseReads = new WeakMap<LeaseProvider, Map<string, number>>();
  #preRunInputAnswers = new WeakMap<CreatedAgentSignal, PreRunInputAnswer>();
  /** Per run, the resolution of its signals store in flight (see `#signalsStoreOf`). */
  #storeResolutions = new WeakMap<object, Promise<ThreadSignalsStore | undefined>>();
  /**
   * Parked storage-backed runs letting go of their thread for queued input, one release at a time per run. `again`
   * records a trigger that arrived meanwhile, which checks the run again unless the release let go of the thread.
   */
  #releasingParkedStoredRuns = new WeakMap<AgentThreadRunRecord<any>, { again: boolean }>();
  // Some runtimes, such as Cloudflare Workers with a compatibility date before 2025-05-05, do not provide
  // FinalizationRegistry. There, an abandoned output that is never consumed keeps its prepared run until the
  // run finishes, is aborted, or the runtime state is reset; every other cleanup path is unchanged.
  #threadlessRunFinalizer =
    typeof FinalizationRegistry === 'function'
      ? new FinalizationRegistry<{
          state: AgentThreadRuntimeState;
          runId: string;
          token: object;
        }>(({ state, runId, token }) => {
          if (state.preparedRunsById.get(runId)?.finalizerToken !== token) return;
          this.#cleanupPreparedRun(state, runId);
        })
      : undefined;

  #getPubSub(pubsub?: PubSub): PubSub {
    return pubsub ?? defaultAgentThreadPubSub;
  }

  /**
   * Resolve the {@link LeaseProvider} for the configured pubsub. Leasing is
   * a separate capability from event delivery: a backend only implements it
   * when it can genuinely coordinate a distributed lock (Redis via SET-NX,
   * in-memory for single-process). We feature-detect once here so all lease
   * call sites can use the resolved provider unconditionally.
   *
   * `CachingPubSub` exposes its inner's lease provider via `getLeaseProvider`
   * (caching is transparent to leasing). Otherwise we duck-type the pubsub
   * directly. Backends that cannot lease fall back to {@link NoopLeaseProvider}
   * (always-win / no-op), preserving single-process behavior.
   */
  #getLeaseProvider(pubsub?: PubSub): LeaseProvider {
    const resolved = this.#getPubSub(pubsub);
    const unwrap = (resolved as { getLeaseProvider?: () => LeaseProvider | undefined }).getLeaseProvider;
    if (typeof unwrap === 'function') {
      const inner = unwrap.call(resolved);
      return inner ?? NoopLeaseProvider;
    }
    return isLeaseProvider(resolved) ? resolved : NoopLeaseProvider;
  }

  /**
   * Resolves once the thread lease no longer names `runId` (the successor execution in another
   * process released it after its run ended), or after one lease TTL, whichever comes first.
   */
  async #waitForSuccessorLeaseRelease(pubsub: PubSub, key: string, runId: string): Promise<void> {
    const { provider, isFallback } = this.#resolveLeaseProvider(pubsub);
    if (isFallback) return;
    const deadline = Date.now() + AGENT_THREAD_LEASE_TTL_MS;
    while (Date.now() < deadline) {
      const owner = await provider.getLeaseOwner(key).catch(() => undefined);
      if (owner === undefined || this.#runIdFromLeaseOwner(owner) !== runId) return;
      await new Promise(resolve => setTimeout(resolve, 25));
    }
  }

  /**
   * Starts the thread's queued idle work after a run's end reached this process. Upstream takes the lease over from
   * the ended run, whose owner value it can derive from the run id. Fork (PF-6640): only the process that ran it has
   * its owner token, so work queued behind a run that ended elsewhere waits until that process hands the lease on or
   * releases it; draining at once would lose to the ended run and forward the work to it. That wait is not awaited:
   * callers run inside a thread-topic delivery.
   */
  async #drainPendingIdleSignalsAfterRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub,
    key: string,
    runId: string,
  ): Promise<void> {
    const drain = () => this.#drainPendingIdleSignals(state, pubsub, key, runId);
    if (
      !state.pendingIdleSignalsByThread.get(key)?.length ||
      state.leaseOwners.has(runId) ||
      state.leaseOwnerTokensByRunId.has(runId)
    ) {
      await drain();
      return;
    }
    void this.#waitForSuccessorLeaseRelease(pubsub, key, runId)
      .then(drain)
      .catch(() => {});
  }

  #resolveLeaseProvider(pubsub?: PubSub): { provider: LeaseProvider; isFallback: boolean } {
    const provider = this.#getLeaseProvider(pubsub);
    return { provider, isFallback: provider === NoopLeaseProvider };
  }

  /**
   * Whether the thread lease is currently held by an owner other than `ownerToken`.
   * `false` when nobody holds it (#27738: a lost lease still lets the stop through) or
   * without a lease backend. Also `false` while this process's own retake of `runId`
   * holds the lease under its temporary token: that is still this run, so an
   * authenticated stop must not be dropped.
   *
   * Fork fail-closed rule (PF-6640 sync, matching fork main's `#hasLiveThreadLease`
   * authentication of `run-abort-requested`): when the backend cannot answer, the
   * request's token cannot be verified against the current owner, so it is treated
   * as superseded (`true`) and the request stops nothing. A stale request carrying a
   * transferred token must not stop the run while a successor may hold the lease.
   */
  async #leaseHeldByAnotherOwner(
    pubsub: PubSub,
    key: string,
    runId: string,
    ownerToken: string | undefined,
  ): Promise<boolean> {
    const { provider, isFallback } = this.#resolveLeaseProvider(pubsub);
    if (isFallback) return false;
    const read = await provider.getLeaseOwner(key).then(
      owner => ({ ok: true as const, owner }),
      () => ({ ok: false as const }),
    );
    if (!read.ok) return true;
    const owner = read.owner;
    if (owner === undefined || owner === ownerToken) return false;
    const ownRetake =
      isRetakeLeaseOwner(owner) && threadLeaseRunId(owner) === runId && this.#getState(pubsub).leaseRetakes.has(runId);
    return !ownRetake;
  }

  /**
   * Remembers a lease read that outlived its deadline until it settles. Reads behind it on the same backend
   * connection can't answer sooner, so waiting on each of them again would cost a full deadline per event.
   * After one lease TTL the backend is asked again, so a read that never settles can't skip it for good.
   */
  #noteStalledLeaseRead(provider: LeaseProvider, key: string, read: Promise<unknown>) {
    let stalled = this.#stalledLeaseReads.get(provider);
    if (!stalled) this.#stalledLeaseReads.set(provider, (stalled = new Map()));
    if (this.#isLeaseReadStalled(provider, key)) return;
    const since = Date.now();
    // Reads that never settle never clear their own mark; drop expired marks so they can't pile up.
    for (const [staleKey, staleSince] of stalled) {
      if (since - staleSince >= AGENT_THREAD_LEASE_TTL_MS) stalled.delete(staleKey);
    }
    stalled.set(key, since);
    const clear = () => {
      if (stalled.get(key) === since) stalled.delete(key);
    };
    void read.then(clear, clear);
  }

  #isLeaseReadStalled(provider: LeaseProvider, key: string): boolean {
    const since = this.#stalledLeaseReads.get(provider)?.get(key);
    return since !== undefined && Date.now() - since < AGENT_THREAD_LEASE_TTL_MS;
  }

  async #hasLiveThreadLease(pubsub: PubSub, key: string, runId: string, expectedOwner?: string): Promise<boolean> {
    const { provider, isFallback } = this.#resolveLeaseProvider(pubsub);
    if (isFallback) return true;
    // Subscribers process events in order, so a read that never answers would hold every later event, and
    // initial history waits on those events. An unanswered read counts as no lease, like a failed one.
    if (this.#isLeaseReadStalled(provider, key)) return false;
    const read = provider.getLeaseOwner(key);
    let giveUp: ReturnType<typeof setTimeout> | undefined;
    // A read that answered by the time the deadline fired still wins, even when the deadline settles the race.
    let reply: boolean | undefined;
    const answered = await Promise.race([
      read.then(
        owner =>
          (reply =
            owner !== undefined &&
            (expectedOwner === undefined || owner === expectedOwner) &&
            threadLeaseRunId(owner) === runId &&
            !isRetakeLeaseOwner(owner)),
        () => (reply = false),
      ),
      new Promise<undefined>(
        resolve => (giveUp = setTimeout(() => resolve(undefined), AGENT_THREAD_LEASE_RENEW_INTERVAL_MS)),
      ),
    ]).finally(() => clearTimeout(giveUp));
    if (answered !== undefined) return answered;
    if (reply !== undefined) return reply;
    this.#noteStalledLeaseRead(provider, key, read);
    return false;
  }

  /**
   * Like #hasLiveThreadLease, but also counts a lease this process holds under a temporary
   * retake token for `runId`: it waits for that retake and counts the lease only once handed
   * back to the run. A token minted anywhere else doesn't count.
   */
  async #holdsThreadLeaseThroughRetake(pubsub: PubSub, key: string, runId: string): Promise<boolean> {
    const { provider, isFallback } = this.#resolveLeaseProvider(pubsub);
    if (isFallback) return true;
    // A backend that fails or doesn't answer in time is no proof the run holds the thread.
    const owner = await this.#readLeaseOwnerInTime(provider, key).catch(() => undefined);
    const expectedOwner = this.#threadLeaseOwner(pubsub, runId);
    if (owner === expectedOwner) return true;
    if (!isHandoverLeaseOwner(owner) || forwardedSignalRunId(owner!) !== runId) return false;
    const retake = this.#getState(pubsub).leaseRetakes.get(runId);
    if (retake) return retake.catch(() => false);
    // The retake may have settled between the two reads; the owner then names the run again.
    return (await this.#readLeaseOwnerInTime(provider, key).catch(() => undefined)) === expectedOwner;
  }

  /**
   * The lease owner naming `runId`, to authenticate a stop for it with (fork contract: owner-side handlers accept
   * only the live owner). A live run takes a lost lease back (upstream #32741), so a lease that is briefly empty or
   * held by this run's handover token is waited out, for at most one lease TTL. `undefined` when another run holds
   * the thread, or when the run never takes it back: it lost the thread, and its own lease fence stops it.
   */
  async #leaseOwnerNamingRun(provider: LeaseProvider, key: string, runId: string): Promise<string | undefined> {
    const deadline = Date.now() + AGENT_THREAD_LEASE_TTL_MS;
    let owner = await this.#readLeaseOwnerInTime(provider, key);
    for (;;) {
      if (owner && forwardedSignalRunId(owner) !== runId) return undefined;
      if (owner && !isHandoverLeaseOwner(owner)) return owner;
      if (owner) {
        owner = (await this.#waitForRetakeOwner(provider, key, { acquired: false, owner })).owner;
        if (owner && !isHandoverLeaseOwner(owner)) continue;
      }
      if (Date.now() >= deadline) return undefined;
      await new Promise(resolve => setTimeout(resolve, 25));
      owner = await this.#readLeaseOwnerInTime(provider, key);
    }
  }

  /** The lease owner of `key`, rejecting when the backend doesn't answer within one renewal interval. */
  async #readLeaseOwnerInTime(provider: LeaseProvider, key: string): Promise<string | undefined> {
    let giveUp: ReturnType<typeof setTimeout> | undefined;
    return Promise.race([
      provider.getLeaseOwner(key),
      new Promise<never>((_, reject) => {
        giveUp = setTimeout(
          () => reject(new Error('Thread lease backend did not answer')),
          AGENT_THREAD_LEASE_RENEW_INTERVAL_MS,
        );
      }),
    ]).finally(() => clearTimeout(giveUp));
  }

  /**
   * Whether `runId` still holds its thread's lease, which it renews for as
   * long as it is live in some process. `false` without a lease backend.
   * Throws when the backend can't answer.
   */
  async isRunHoldingThreadLease(
    pubsub: PubSub | undefined,
    runId: string,
    threadId: string,
    resourceId?: string,
  ): Promise<boolean> {
    const { provider, isFallback } = this.#resolveLeaseProvider(pubsub);
    if (isFallback) return false;
    const owner = await provider.getLeaseOwner(this.#threadKey(resourceId, threadId));
    return owner !== undefined && threadLeaseRunId(owner) === runId && !isRetakeLeaseOwner(owner);
  }

  /**
   * The owner `runId` holds its thread lease under. A run keeps the owner it acquired the lease with for as long as
   * it holds it: a generation learned later must not change the owner its renewals, fence and release use. Pass
   * `generation` only to name the owner a new acquisition takes.
   */
  #threadLeaseOwner(pubsub: PubSub | undefined, runId: string, generation?: number): string {
    const resolved = this.#getPubSub(pubsub);
    const state = this.#getState(resolved);
    const held = state.leaseOwners.get(runId);
    const current = state.leaseOwnerTokensByRunId.get(runId);
    if (!reachesOtherProcesses(resolved)) {
      return held ?? current ?? threadLeaseOwner(runId);
    }
    if (generation !== undefined) return threadLeaseOwner(runId, generation);
    return held ?? current ?? threadLeaseOwner(runId, state.threadRunsById.get(runId)?.generation);
  }

  /** @internal Qualify a shared thread lease before dispatching this execution. */
  async claimDurableThreadLease(
    pubsub: PubSub,
    runId: string,
    threadId: string,
    resourceId: string | undefined,
    generation: number | undefined,
    executionId?: string,
    workerFenced = false,
  ): Promise<void> {
    const key = this.#threadKey(resourceId, threadId);
    const owner = threadLeaseOwner(runId, generation, executionId);
    let lease = await this.#acquireThreadLease(pubsub, key, runId, owner);
    const previousOwner = parseThreadLeaseOwner(lease.owner);
    if (
      !lease.acquired &&
      (lease.owner === undefined ||
        (previousOwner &&
          previousOwner[0] !== runId &&
          (previousOwner[1] === 'generation' || previousOwner[1] === 'execution')))
    ) {
      // A shared evented worker can publish finish before releasing the thread. An
      // ownerless failure can mean the lease disappeared between the claim and owner lookup.
      // Retry within the same deadline, but don't wait behind a new owner.
      const blockingOwner = lease.owner;
      const deadline = Date.now() + DURABLE_THREAD_CLAIM_WAIT_MS;
      while (!lease.acquired && (lease.owner === undefined || lease.owner === blockingOwner)) {
        const remaining = deadline - Date.now();
        if (remaining <= 0) break;
        await new Promise(resolve => setTimeout(resolve, Math.min(remaining, DURABLE_THREAD_CLAIM_POLL_MS)));
        lease = await this.#acquireThreadLease(pubsub, key, runId, owner);
      }
    }
    if (!lease.acquired) throw new AgentThreadLeaseConflictError(runId, lease.owner ?? 'another owner');
    const state = this.#getState(pubsub);
    state.leaseOwnerTokensByRunId.set(runId, owner);
    if (state.leaseRenewalTimers.has(runId)) {
      this.#stopLeaseRenewal(pubsub, runId);
      this.#startLeaseRenewal(pubsub, key, runId, owner, workerFenced);
    }
  }

  /** @internal Renew only the captured execution's thread lease; never acquire or transfer it. */
  async renewDurableThreadLease(
    pubsub: PubSub,
    runId: string,
    threadId: string,
    resourceId?: string,
    generation?: number,
    executionId?: string,
  ): Promise<boolean> {
    return this.#getLeaseProvider(pubsub).renewLease(
      this.#threadKey(resourceId, threadId),
      threadLeaseOwner(runId, generation, executionId),
      AGENT_THREAD_LEASE_TTL_MS,
    );
  }

  /**
   * @internal Renew the captured execution's thread lease, or take it back if it lapsed and nobody else holds it.
   * Only for an execution whose run ownership was just verified: a lease that expired while Redis was unreachable
   * (e.g. restarting) otherwise fences every redelivery of the run forever. Never takes a lease another owner holds.
   */
  async reclaimDurableThreadLease(
    pubsub: PubSub,
    runId: string,
    threadId: string,
    resourceId?: string,
    generation?: number,
    executionId?: string,
  ): Promise<boolean> {
    const { acquired } = await this.#getLeaseProvider(pubsub).acquireLease(
      this.#threadKey(resourceId, threadId),
      threadLeaseOwner(runId, generation, executionId),
      AGENT_THREAD_LEASE_TTL_MS,
    );
    return acquired;
  }

  /** @internal Missing ownership is not evidence that another run took the thread. */
  async isDurableThreadLeaseHeldByAnotherRun(
    pubsub: PubSub,
    runId: string,
    threadId: string,
    resourceId?: string,
  ): Promise<boolean> {
    const owner = await this.#getLeaseProvider(pubsub).getLeaseOwner(this.#threadKey(resourceId, threadId));
    return owner !== undefined && threadLeaseRunId(owner) !== runId;
  }

  /** @internal Whether `error` from the thread lease backend means it is refusing every client, not just this one. */
  isThreadLeaseBackendUnavailableToAll(pubsub: PubSub, error: unknown): boolean {
    return this.#getLeaseProvider(pubsub).isUnavailableToAll?.(error) === true;
  }

  /** @internal Release only the terminal execution's thread lease, never a recovered successor's. */
  async releaseDurableThreadLease(
    pubsub: PubSub,
    runId: string,
    threadId: string,
    resourceId?: string,
    generation?: number,
    executionId?: string,
  ): Promise<void> {
    await this.#getLeaseProvider(pubsub).releaseLease(
      this.#threadKey(resourceId, threadId),
      threadLeaseOwner(runId, generation, executionId),
    );
  }

  /** @internal Stop this process renewing an abandoned execution's thread lease, then release it. */
  async abandonDurableThreadLease(
    pubsub: PubSub,
    runId: string,
    threadId: string,
    resourceId?: string,
    generation?: number,
    executionId?: string,
  ): Promise<void> {
    const owner = threadLeaseOwner(runId, generation, executionId);
    if (this.#getState(pubsub).leaseOwners.get(runId) === owner) this.#stopLeaseRenewal(pubsub, runId);
    await this.#getLeaseProvider(pubsub).releaseLease(this.#threadKey(resourceId, threadId), owner);
  }

  async #acquireThreadLease(
    pubsub: PubSub,
    key: string,
    runId: string,
    owner: string,
  ): Promise<{ acquired: boolean; owner?: string }> {
    const provider = this.#getLeaseProvider(pubsub);
    const lease = await provider.acquireLease(key, owner, AGENT_THREAD_LEASE_TTL_MS);
    if (lease.acquired || !lease.owner || threadLeaseRunId(lease.owner) !== runId || isRetakeLeaseOwner(lease.owner))
      return lease;
    const previousIdentity = parseThreadLeaseOwner(lease.owner);
    const identity = parseThreadLeaseOwner(owner);
    if (
      (identity?.[1] !== 'generation' &&
        !(identity?.[1] === 'execution' && lease.owner.startsWith(AGENT_THREAD_LEASE_OWNER_PREFIX))) ||
      (previousIdentity !== undefined &&
        previousIdentity[1] !== 'run' &&
        (previousIdentity[1] !== 'generation' || identity[1] !== 'generation' || previousIdentity[2] >= identity[2]))
    )
      return lease;
    const acquired = await provider.transferLease(key, lease.owner, owner, AGENT_THREAD_LEASE_TTL_MS);
    return { acquired, owner: acquired ? owner : lease.owner };
  }

  /**
   * The run holding the thread's lease, wherever it executes. Lets a process
   * that never saw a thread's run find it. `undefined` without a lease backend
   * or when no run holds the lease; rejects when the backend can't answer
   * within one renewal interval.
   */
  async getThreadLeaseOwnerRunId(
    pubsub: PubSub | undefined,
    options: AgentThreadIdentityOptions,
  ): Promise<string | undefined> {
    const { provider, isFallback } = this.#resolveLeaseProvider(pubsub);
    if (isFallback) return undefined;
    const owner = await this.#readLeaseOwnerInTime(provider, this.#threadKey(options.resourceId, options.threadId));
    return owner ? forwardedSignalRunId(owner) : undefined;
  }

  /**
   * Ask whichever process runs `runId` on the thread to stop it, clearing the
   * thread's queued input there when requested. For a run found through the
   * thread lease: the owner clears input only while that run still holds it.
   */
  async requestThreadRunAbort(
    pubsub: PubSub | undefined,
    options: AgentThreadIdentityOptions & { clearPendingSignals?: boolean },
    runId: string,
  ): Promise<void> {
    const resolved = this.#getPubSub(pubsub);
    const key = this.#threadKey(options.resourceId, options.threadId);
    const provider = this.#getLeaseProvider(resolved);
    const current = await this.#readLeaseOwnerInTime(provider, key);
    if (!current || forwardedSignalRunId(current) !== runId) return;
    const leaseOwner = isHandoverLeaseOwner(current)
      ? (await this.#waitForRetakeOwner(provider, key, { acquired: false, owner: current })).owner
      : current;
    if (!leaseOwner || threadLeaseRunId(leaseOwner) !== runId || isRetakeLeaseOwner(leaseOwner)) return;
    return this.#publishAndWait(resolved, key, {
      type: 'run-abort-requested',
      leaseOwner,
      runId,
      ...(options.clearPendingSignals ? { clearPendingSignals: true } : {}),
    });
  }

  /** How long a thread lease outlives the process that stopped renewing it. */
  get threadLeaseTtlMs(): number {
    return AGENT_THREAD_LEASE_TTL_MS;
  }

  /**
   * @internal Hand back the thread runs a shutting-down Mastra (`owner`) still holds on `pubsub`. Observers in other
   * processes follow each run until its terminal event and watch its thread lease meanwhile; a process that exits
   * without either leaves them waiting for the lease to lapse and then failing the run as having lost its lease,
   * and leaves the thread blocked until then.
   *
   * A run still executing here is aborted and gets up to `abortGraceMs` to stop. A run parked on a suspension is
   * announced as `run-suspended`, so it stays resumable; any other run as an unpersisted `run-completed`. Each lease
   * is released only after that event is published, so no observer finds the thread free while the run still looks
   * live there. A run that hasn't stopped within the grace, such as one whose tool call ignores the abort, keeps its
   * lease until it expires, and its remaining tool calls fail. Every lease renewal
   * of the owner's runs stops, whether or not the run still held its thread. A run `executesElsewhere` reports as
   * executed by another process is left to that process, lease included.
   */
  async shutdown(
    pubsub: PubSub | undefined,
    owner: unknown,
    {
      abortGraceMs,
      executesElsewhere = () => false,
    }: { abortGraceMs: number; executesElsewhere?: (runId: string) => boolean },
  ): Promise<void> {
    const resolved = this.#getPubSub(pubsub);
    const state = this.#statesByPubSub.get(resolved);
    if (!state) return;
    const { provider, isFallback } = this.#resolveLeaseProvider(resolved);
    const records = [...state.threadRunsById.values()].filter(
      record => record.agent.getMastraInstance?.() === owner && !state.shutdownStreams.has(record.streamId),
    );

    const handBack = async (record: AgentThreadRunRecord<any>) => {
      const { runId, streamId } = record;
      // A run another process executes gets its end from that process; for a produced run a hand-back would put a
      // second, false end on its stream. A fenced produced run counts as executing elsewhere whether this process
      // started, resumed or recovered it. An unfenced one does not: shutdown abandons the claim only this process
      // holds, the run stops, and the hand-back's interrupted end is the only end its followers get.
      if (executesElsewhere(runId)) {
        // Another process executes this run and keeps its thread lease alive; leave the thread to it.
        this.#stopLeaseRenewal(resolved, runId);
        return;
      }
      // A run is parked only once its suspension settled and no step of it still executes. A partially resumed run is
      // still parked on its sibling suspensions while its resumed segment executes, and a step raising a suspension
      // can end its segment while a sibling tool call of that step still executes: both are aborted like any executing
      // run. Neither its suspension bookkeeping nor the output a resumed segment reuses says whether it still executes.
      // A durable run's steps register under its registry entry instead; abandoning the run already aborted them.
      const preparedRun = state.preparedRunsById.get(runId);
      const controller = preparedRun?.abortController ?? record.segmentAbortController;
      const stepOwners = this.#runStepOwners(state, record);
      const executing =
        (!!preparedRun && record.lifecycle !== 'suspended') || stepOwners.some(owner => hasRunningRunStep(owner));
      const abortController = executing ? controller : undefined;
      const renewing = state.leaseRenewalTimers.has(runId);
      const abandoned = !renewing && !isFallback ? record.abandonedLease : undefined;
      const key = state.threadKeysByRunId.get(runId) ?? this.#threadKey(record.resourceId, record.threadId);
      const preserveAbandonedQueue = () => {
        const activeRunId = state.activeThreadRunIds.get(key);
        if (activeRunId !== undefined && activeRunId !== runId) return;
        if (!this.#hasPendingThreadWork(state, key)) return;
        if (record.registeredElsewhere) {
          // A successor is already listening, so forward the queued input before this process closes its bus.
          this.#handOffQueuedSignals(state, pubsub, key, record.runId, record.streamId);
        } else {
          // Keep the local queue until the successor's registration arrives. The registration handler will hand it
          // off while this runtime still owns the control subscription.
          state.lostRunsByThread.set(key, record);
        }
      };
      if (
        (!renewing && (!abandoned || abandoned.owner !== record.leaseOwner)) ||
        record.registeredElsewhere ||
        record.lateRetakeHandoff
      ) {
        // Another execution has the thread; it ends the run and releases the thread.
        abortController?.abort();
        this.#stopLeaseRenewal(resolved, runId);
        return;
      }
      const leaseOwner = state.leaseOwners.get(runId) ?? record.leaseOwner ?? this.#threadLeaseOwner(resolved, runId);
      // From here the run's own end neither publishes nor gives up its lease: shutdown does both below.
      state.shutdownStreams.set(streamId, 'ending');
      let deliverShutdown!: (delivery: Promise<void>) => void;
      record.shutdownDelivery = new Promise<void>(resolve => (deliverShutdown = resolve));
      void record.shutdownDelivery.catch(() => {});
      abortController?.abort();
      // Abandoning a durable execution stops its next thread renewal. Leave time to announce
      // the interruption before followers see the lease expire, even on a short lease.
      const lastRenewal = state.leaseDeadlines.get(runId)?.confirmedSentAt ?? abandoned?.confirmedSentAt;
      const graceMs =
        !isFallback && lastRenewal !== undefined && record.ownershipLost?.()
          ? Math.min(abortGraceMs, Math.max(0, lastRenewal + AGENT_THREAD_LEASE_TTL_MS - Date.now()) * 0.8)
          : abortGraceMs;
      // Ask the lease backend rather than the record: a durable run this Mastra just abandoned counts as having lost
      // its execution, yet still holds its thread here until released. The read runs while the run winds down and
      // shares its grace, so a slow backend can neither keep the run executing nor outlast shutdown; a backend that
      // doesn't answer in time leaves the lease to expire. The run has stopped once its output finished and no step
      // of it, such as a tool call ignoring the abort, still executes.
      const [holdsLease, stopped] = await Promise.all([
        isFallback ||
          this.#withinGrace(
            this.#readLeaseOwnerInTime(provider, key).then(
              current => current === leaseOwner,
              () => false,
            ),
            graceMs,
            false,
          ),
        executing
          ? this.#withinGrace(
              Promise.allSettled([
                preparedRun && (record.currentSegmentOutput ?? record.output)._waitUntilFinished(),
                preparedRun && record.broadcastFinished,
                ...stepOwners.map(owner => new Promise<void>(resolve => whenRunStepsSettle(owner, resolve))),
              ]).then(() => true),
              graceMs,
              false,
            )
          : true,
      ]);
      state.shutdownStreams.set(streamId, 'ended');
      if (record.ownershipLost?.()) preserveAbandonedQueue();
      // Without a renewer we must still own that exact, unexpired lease. A successor ends its own stream.
      if (
        abandoned &&
        (!holdsLease ||
          Date.now() >= abandoned.confirmedSentAt + AGENT_THREAD_LEASE_TTL_MS ||
          state.leaseRenewalTimers.has(runId) ||
          record.registeredElsewhere ||
          record.lateRetakeHandoff)
      ) {
        deliverShutdown(Promise.resolve());
        return;
      }
      const event: AgentThreadStreamRuntimeEvent = this.#isParkedRun(state, runId)
        ? { type: 'run-suspended', runId, streamId }
        : hasDurableExecution(record.agent)
          ? // Not final: durable recovery can continue the run under the same runId. Older subscribers read it as failed.
            { type: 'run-completed', runId, streamId, persisted: false, status: 'interrupted' }
          : // Nothing recovers a regular agent's run, so the hand-back ends it.
            { type: 'run-completed', runId, streamId, persisted: false };
      // Release even if the publish failed: holding the lease past this process only delays every observer by a TTL.
      // Followers only accept a terminal from the owner that registered this stream.
      const delivery = this.#publishTerminalAndWait(resolved, key, { ...event, leaseOwner });
      deliverShutdown(delivery);
      await delivery.catch(() => {});
      this.#stopLeaseRenewal(resolved, runId);
      if (!stopped) {
        // The run's output didn't finish after the abort, so it may still call tools or write: fail its remaining
        // tool calls and leave the lease to expire instead of handing the thread over now.
        const handedBack = async () => {
          throw new AgentThreadLeaseLostError(runId);
        };
        state.leaseFences.set(runId, handedBack);
        setRunLeaseFence(runId, handedBack);
        return;
      }
      if (holdsLease) await provider.releaseLease(key, leaseOwner).catch(() => {});
    };

    await Promise.all(records.map(handBack));
  }

  /** `promise`'s value, or `fallback` once `ms` pass first. */
  async #withinGrace<T>(promise: Promise<T>, ms: number, fallback: T): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    return Promise.race([
      promise,
      new Promise<T>(resolve => {
        timer = setTimeout(() => resolve(fallback), ms);
      }),
    ]).finally(() => clearTimeout(timer));
  }

  #getSourceId(): string {
    // Fork (PF-6640 sync): in production, `randomUUID` alone makes the source id unique. The
    // per-process instance suffix only guards deterministic-UUID test harnesses (the shared test
    // setup makes `randomUUID` a per-test counter, and the fork draws the singleton's id on paths
    // upstream does not), where two runtimes in one process could otherwise share an id. A runtime
    // that shares a peer's source id drops that peer's requests as its own echoes.
    this.#id ??= `${globalThis.crypto.randomUUID()}-${++agentThreadRuntimeInstanceSequence}`;
    return this.#id;
  }

  /**
   * One bounded exact-owner reconciliation after a failed lease operation.
   *
   * A failed transfer/acquisition is not proof that nothing committed: the
   * provider may have moved the key before rejecting. This performs a single
   * `getLeaseOwner` read and matches it against the captured provenance
   * (candidate tokens and their run ids):
   *
   * - `'holder'` — the current owner verifiably matches one of the captured
   *   candidates; `holder` carries that exact run id and token.
   * - `'foreign'` — the current owner is a verified owner this attempt never
   *   held; `owner` is the raw current owner value.
   * - `'absent'` — the key is verifiably empty.
   * - `'unreadable'` — the read itself failed. Ownership stays unknown.
   */
  async #reconcileThreadLeaseHolder(
    pubsub: PubSub | undefined,
    key: string,
    candidates: Array<{ runId: string; token: string | undefined }>,
  ): Promise<
    | { status: 'holder'; holder: { runId: string; token: string | undefined } }
    | { status: 'foreign'; owner: string }
    | { status: 'absent' }
    | { status: 'unreadable' }
  > {
    let owner: string | undefined;
    let timedOut = false;
    try {
      // Bounded exact-owner read: the reconciliation must settle as
      // unreadable once the deadline passes — an unbounded provider await
      // would leave the failed operation's disposition pending forever, and a
      // read slower than the lease TTL can no longer authenticate any owner
      // worth releasing. The timeout is not an owner value: `timedOut`
      // distinguishes it from a verified empty key.
      let deadline: ReturnType<typeof setTimeout> | undefined;
      try {
        owner = await Promise.race([
          this.#getLeaseProvider(this.#getPubSub(pubsub)).getLeaseOwner(key),
          new Promise<undefined>(resolve => {
            deadline = setTimeout(() => {
              timedOut = true;
              resolve(undefined);
            }, AGENT_THREAD_LEASE_RECONCILE_TIMEOUT_MS);
          }),
        ]);
      } finally {
        if (deadline !== undefined) clearTimeout(deadline);
      }
    } catch {
      return { status: 'unreadable' };
    }
    if (timedOut) return { status: 'unreadable' };
    if (owner === undefined) return { status: 'absent' };
    for (const candidate of candidates) {
      if (candidate.token !== undefined && owner === candidate.token) {
        return { status: 'holder', holder: { runId: candidate.runId, token: candidate.token } };
      }
    }
    return { status: 'foreign', owner };
  }

  /**
   * Capture the immutable lease-ownership provenance for `runId` — its exact
   * retained token, renewal-timer identity and run record — synchronously,
   * before a lease operation's provider await. Callers refresh it with
   * {@link #refreshLeaseProvenance} once the operation settles so only
   * successors adopted DURING later awaits trip the fence.
   */
  #captureLeaseProvenance(
    state: AgentThreadRuntimeState,
    runId: string | undefined,
    token?: string,
  ): ThreadLeaseOperationProvenance | undefined {
    if (runId === undefined) return undefined;
    return {
      runId,
      token: token ?? state.leaseOwnerTokensByRunId.get(runId),
      timer: state.leaseRenewalTimers.get(runId),
      record: state.threadRunsById.get(runId),
    };
  }

  /**
   * Refresh the renewal-timer and run-record identities a settled lease
   * operation may itself have installed (its acquisition starts a renewal;
   * its own failed registration leaves its record). The captured token stays
   * the operation's candidate token.
   */
  #refreshLeaseProvenance(
    state: AgentThreadRuntimeState,
    provenance: ThreadLeaseOperationProvenance | undefined,
  ): void {
    if (!provenance) return;
    provenance.timer = state.leaseRenewalTimers.get(provenance.runId);
    provenance.record = state.threadRunsById.get(provenance.runId);
  }

  /**
   * Whether a successor adopted `provenance.runId` while its operation was
   * outstanding. A successor that adopted this run id replaced the token
   * and/or started its own renewal; one that re-adopted the RETAINED token
   * keeps token equality but still replaces the run record — so token
   * equality alone is insufficient and all three captured identities fence.
   * A record that is merely absent was trimmed, not adopted: known
   * foreign/absent state is never treated as a stale predecessor.
   */
  #leaseProvenanceSuperseded(state: AgentThreadRuntimeState, provenance: ThreadLeaseOperationProvenance): boolean {
    if (state.leaseOwnerTokensByRunId.get(provenance.runId) !== provenance.token) return true;
    if (state.leaseRenewalTimers.get(provenance.runId) !== provenance.timer) return true;
    const record = state.threadRunsById.get(provenance.runId);
    return record !== undefined && record !== provenance.record;
  }

  #leaseOwnerForRun(state: AgentThreadRuntimeState, runId: string): string {
    const retained = state.leaseOwners.get(runId) ?? state.leaseOwnerTokensByRunId.get(runId);
    if (retained) return retained;
    // Lease providers intentionally treat reacquisition by the same owner as
    // idempotent. The public run id can itself be retry-stable, so it cannot be
    // the lease owner: two processes retrying that run id would both "win".
    // Keep the public correlation id inside a process-attempt-unique token.
    const owner = `${AGENT_THREAD_LEASE_OWNER_PREFIX}${JSON.stringify([runId, this.#getSourceId(), globalThis.crypto.randomUUID()])}`;
    state.leaseOwnerTokensByRunId.set(runId, owner);
    return owner;
  }

  #runIdFromLeaseOwner(owner: string): string {
    return threadLeaseRunId(owner);
  }

  /**
   * Whether `runId` is a suspended run this instance's TTL sweep evicted whose kept
   * lease may still be held. Nothing here consumes signals for it any more.
   */
  /**
   * Whether a run on this thread was started with exactly `scopes` as its call scopes. A run
   * whose scopes this process can't see (owned by another process, or reserved without going
   * through an idle start) never matches, so a signal naming scopes waits for it instead.
   */
  #runHoldsScopes(state: AgentThreadRuntimeState, runId: string, scopes: readonly string[]): boolean {
    const record = state.threadRunsById.get(runId);
    if (record) return sameScopes(record.streamOptions?.scopes ?? [], scopes);
    if (!state.reservedRunScopes.has(runId)) return false;
    return sameScopes(state.reservedRunScopes.get(runId) ?? [], scopes);
  }

  /** Whether `runId` already names a run this runtime knows about (active, retained, reserved, queued or remote). */
  #isRunIdInUse(state: AgentThreadRuntimeState, runId: string): boolean {
    if (
      state.threadRunsById.has(runId) ||
      state.threadKeysByRunId.has(runId) ||
      state.reservedRunScopes.has(runId) ||
      state.remoteThreadKeysByRunId.has(runId) ||
      state.startingQueuedRunIds.has(runId) ||
      state.persistingIdleRunIds.has(runId) ||
      state.preparedRunsById.has(runId)
    ) {
      return true;
    }
    for (const queue of state.pendingIdleSignalsByThread.values()) {
      if (queue.some(pending => pending.runId === runId)) return true;
    }
    for (const draining of state.drainingIdleSignalsByThread.values()) {
      if (draining.runId === runId) return true;
    }
    for (const queue of state.pendingContinuationsByThread.values()) {
      if (queue.some(pending => pending.runId === runId)) return true;
    }
    return false;
  }

  /**
   * The run id a signal-started run uses: the caller's `ifIdle.streamOptions.runId` when
   * non-empty, else a fresh one (`agent.stream()` also replaces an empty id). A caller id naming a run already known here is refused.
   */
  #idleStartRunId(
    state: AgentThreadRuntimeState,
    requestedRunId: string | undefined,
  ): { runId: string; refused?: undefined } | { runId?: undefined; refused: Promise<never> } {
    if (!requestedRunId) return { runId: globalThis.crypto.randomUUID() };
    if (!this.#isRunIdInUse(state, requestedRunId)) return { runId: requestedRunId };
    const refused = Promise.reject(
      new Error(`Run id "${requestedRunId}" is already in use; ifIdle.streamOptions.runId must name a new run.`),
    );
    void refused.catch(() => {});
    return { refused };
  }

  #isSweptLeaseOwner(state: AgentThreadRuntimeState, runId: string): boolean {
    const sweptAt = state.sweptLeasedRunIds.get(runId);
    if (sweptAt === undefined || state.threadRunsById.has(runId)) return false;
    // A renewal still in flight may yet extend the kept lease, however old the marker is.
    return Date.now() - sweptAt <= AGENT_THREAD_LEASE_TTL_MS || state.pendingLeaseRenewals.has(runId);
  }

  /**
   * Fire-and-forget release of the cross-process thread lease held by
   * this owner. Safe to call when no lease was ever acquired — the
   * pubsub's `releaseLease` is a no-op for non-owners (Lua-guarded
   * GET+DEL on Redis), and the default in-memory implementation is
   * identical. Also stops the renewal timer if one is running for
   * this run.
   */
  #releaseThreadLease(
    pubsub: PubSub | undefined,
    key: string,
    runId: string,
    ownerOrProvenance?: ThreadLeaseOperationProvenance | string,
  ): void {
    const resolved = this.#getPubSub(pubsub);
    const state = this.#getState(resolved);
    const provenance = typeof ownerOrProvenance === 'string' ? undefined : ownerOrProvenance;
    const leaseOwner =
      typeof ownerOrProvenance === 'string'
        ? ownerOrProvenance
        : (provenance?.token ?? state.leaseOwners.get(runId) ?? state.leaseOwnerTokensByRunId.get(runId) ?? runId);
    this.#releaseThreadLeaseOwner(resolved, key, runId, leaseOwner, provenance).catch(error => {
      // Truthful failure evidence for the release: retained through the
      // existing error-record mechanism so later lookups for the same
      // cancelled attempt keep the abort message with this error as cause.
      this.#rememberRejectedRunError(state, runId, getErrorFromUnknown(error), { infrastructure: true });
    });
  }

  async #releaseThreadLeaseOwner(
    pubsub: PubSub,
    key: string,
    runId: string,
    leaseOwner: string,
    provenance?: ThreadLeaseOperationProvenance,
  ): Promise<void> {
    const state = this.#getState(pubsub);
    try {
      if (provenance && this.#leaseProvenanceSuperseded(state, provenance)) {
        // A successor adopted this run id while the operation was outstanding
        // — it may even have re-adopted the retained token, where token
        // equality cannot distinguish the attempts. Never revoke its token,
        // renewal timer or lease; the release is abandoned, not swallowed into
        // a success.
        return;
      }
      // Retain the captured token as provenance even when invalidating the
      // reusable map entry at committed release: post-await cleanup must never
      // remove a replacement token/timer a successor started meanwhile, so all
      // cleanup happens before the bounded exact-token release is awaited.
      if (state.leaseOwnerTokensByRunId.get(runId) === leaseOwner) {
        state.leaseOwnerTokensByRunId.delete(runId);
      }
      if (!state.leaseOwners.has(runId) || state.leaseOwners.get(runId) === leaseOwner)
        this.#stopLeaseRenewal(pubsub, runId, provenance?.timer);
      // Await the bounded exact-token result and preserve its rejection: a
      // swallowed provider failure must not masquerade as a successful
      // release. Callers decide how to retain the evidence.
      const releasing = state.releasingLeaseOwners.get(key) ?? new Set<string>();
      state.releasingLeaseOwners.set(key, releasing.add(leaseOwner));
      try {
        await this.#getLeaseProvider(pubsub).releaseLease(key, leaseOwner);
      } finally {
        releasing.delete(leaseOwner);
        if (releasing.size === 0) state.releasingLeaseOwners.delete(key);
      }
    } finally {
      // Relocated from the unreachable post-return tail; uses the actual
      // pubsub argument at this guarded boundary.
      this.#releaseUnusedThreadControlSubscription(state, key);
    }
  }

  /**
   * Start a background timer that renews the cross-process lease at
   * TTL/3 intervals while the run is still going. A refused renewal takes
   * back a lease nobody holds; once another owner holds it the renewal
   * stops and the run is aborted, since a successor may own the thread.
   *
   * A renewal that rejects or never settles proves nothing either way, so
   * the run also keeps a local deadline one TTL after the send time of its
   * last confirmed acquire or renewal. The backend's lease can't outlive
   * that point, so once it passes a successor may own the thread and the
   * run is aborted, even if the backend never answers.
   */
  #startLeaseRenewal(
    pubsub: PubSub,
    key: string,
    runId: string,
    owner = this.#threadLeaseOwner(pubsub, runId),
    workerFenced = false,
    confirmedSentAt = Date.now(),
  ): void {
    const state = this.#getState(pubsub);
    if (state.leaseRenewalTimers.has(runId)) {
      if (state.leaseOwners.get(runId) === owner) return;
      this.#stopLeaseRenewal(pubsub, runId);
    }
    const leaseProvider = this.#getLeaseProvider(pubsub);
    // Shared evented dispatch delegates lease-loss decisions to the worker's execution fence.
    const timer = setInterval(() => {
      // An execution that lost its durable claim stops renewing, so the thread lease lapses to the claim's new
      // execution instead of blocking it until this output ends. (PF-5928)
      const record = state.threadRunsById.get(runId);
      if (record?.ownershipLost?.()) {
        // Shutdown may still be waiting for execution abandonment. Remember the exact lease, never extend it.
        const deadline = state.leaseDeadlines.get(runId);
        if (deadline && state.leaseRenewalTimers.get(runId) === timer && record.leaseOwner === owner) {
          record.abandonedLease = { owner, confirmedSentAt: deadline.confirmedSentAt };
        }
        this.#stopLeaseRenewal(pubsub, runId, timer);
        return;
      }
      if (workerFenced && state.pendingLeaseRenewals.has(runId)) return;
      const sentAt = Date.now();
      state.pendingLeaseRenewals.set(runId, (state.pendingLeaseRenewals.get(runId) ?? 0) + 1);
      void leaseProvider
        .renewLease(key, owner, AGENT_THREAD_LEASE_TTL_MS)
        .then(renewed => {
          if (!renewed) {
            if (workerFenced) return;
            // A renewal that settles after the run ended or re-registered speaks for no live run, and must not
            // leave a rejecting fence behind for a later run with this id.
            if (state.leaseRenewalTimers.get(runId) !== timer) return;
            // The lease lapsed while this process was late (a stall under load), or the backend lost it while it
            // was live (a Redis eviction, say). Either way the run takes it back if nobody else did, and stops
            // only when another owner holds the thread.
            void this.#retakeLease(pubsub, key, runId, timer).then(kept => {
              if (kept || state.leaseRenewalTimers.get(runId) !== timer) return;
              this.#stopLeaseRenewal(pubsub, runId, timer);
              this.#abortLeaseLostRun(state, runId);
            });
          } else {
            if (!workerFenced && state.leaseRenewalTimers.get(runId) === timer) {
              this.#armLeaseDeadline(pubsub, key, runId, sentAt);
            }
            if (state.sweptLeasedRunIds.has(runId)) {
              // A renewal in flight when the sweep stopped this timer still extended the lease.
              state.sweptLeasedRunIds.set(runId, Date.now());
            }
          }
        })
        // A failed renewal leaves the deadline in place: the run stops once the lease may have lapsed.
        .catch(() => {})
        // Stop counting the renewal only after the marker is refreshed, so nothing sees a stale marker in between.
        .finally(() => {
          const pending = (state.pendingLeaseRenewals.get(runId) ?? 1) - 1;
          if (pending > 0) state.pendingLeaseRenewals.set(runId, pending);
          else state.pendingLeaseRenewals.delete(runId);
        });
    }, AGENT_THREAD_LEASE_RENEW_INTERVAL_MS);
    // Don't keep the process alive solely to renew a lease.
    if (typeof timer === 'object' && timer && typeof (timer as any).unref === 'function') {
      (timer as any).unref();
    }
    state.leaseRenewalTimers.set(runId, timer);
    state.leaseOwners.set(runId, owner);
    if (workerFenced) return;
    // The lease was acquired or transferred just before this call.
    this.#armLeaseDeadline(pubsub, key, runId, confirmedSentAt);
    // A pubsub that can't lease has no owner to check, so every tool call would look like a takeover.
    if (!this.#resolveLeaseProvider(pubsub).isFallback) {
      const fence = this.#leaseFence(pubsub, key, runId, timer, owner);
      state.leaseFences.set(runId, fence);
      setRunLeaseFence(runId, fence);
    }
  }

  /**
   * Checked before each tool call. Renewals run every TTL/3, so a lease that was
   * taken over is otherwise only noticed after the run may have called tools beside
   * its successor. A backend that can't answer leaves the decision to the deadline.
   * A lease with no owner, lapsed or lost by the backend, is taken back rather than stopping the run.
   */
  #leaseFence(
    pubsub: PubSub,
    key: string,
    runId: string,
    timer: ReturnType<typeof setInterval>,
    expectedOwner: string,
  ): () => Promise<void> {
    const state = this.#getState(pubsub);
    const leaseProvider = this.#getLeaseProvider(pubsub);

    return async () => {
      const deadline = state.leaseDeadlines.get(runId);
      if (state.leaseRenewalTimers.get(runId) !== timer || !deadline) return;
      let onExpired: (value: undefined) => void = () => {};
      const expiredAt = new Promise<undefined>(resolve => (onExpired = resolve));
      const expired = setTimeout(
        () => onExpired(undefined),
        Math.max(0, deadline.confirmedSentAt + AGENT_THREAD_LEASE_TTL_MS - Date.now()),
      );
      const unreachable = Symbol('unreachable');
      let owner = await Promise.race([leaseProvider.getLeaseOwner(key).catch(() => unreachable), expiredAt]).finally(
        () => clearTimeout(expired),
      );
      // A check that began before this process moved the run onto a new owner (a generation learned at
      // registration) reads the new owner; the run still holds the lease under it.
      const heldByRun = (current: unknown) =>
        current === expectedOwner ||
        (state.leaseRenewalTimers.get(runId) !== timer &&
          current !== undefined &&
          current === state.leaseOwners.get(runId));
      if (heldByRun(owner)) return;
      // This run's own retake holds the lease under a temporary token until it hands it to the run id, which a
      // queued tool call can still catch in flight. Nobody else took the thread, so the run keeps it.
      if (typeof owner === 'string' && threadLeaseRunId(owner) === runId && isRetakeLeaseOwner(owner)) {
        const retake = state.leaseRetakes.get(runId);
        if (await (retake ?? Promise.resolve(false))) return;
        // That check may have settled it, so read the owner once more. Bound that read by one renewal interval:
        // a backend that answered the token and then stalls must not leave this fence pending. A silent read is
        // reported as unreachable, and every answer falls through to the policy below exactly like the first read.
        let giveUp: ReturnType<typeof setTimeout> | undefined;
        owner = await Promise.race([
          leaseProvider.getLeaseOwner(key).catch(() => unreachable),
          new Promise<typeof unreachable>(
            resolve => (giveUp = setTimeout(() => resolve(unreachable), AGENT_THREAD_LEASE_RENEW_INTERVAL_MS)),
          ),
        ]).finally(() => clearTimeout(giveUp));
        if (owner === expectedOwner) return;
      }
      // A backend error only passes while the last confirmed renewal still covers this call.
      if (owner === unreachable) {
        const covering = state.leaseDeadlines.get(runId);
        if (covering && Date.now() < covering.confirmedSentAt + AGENT_THREAD_LEASE_TTL_MS) return;
      }
      // No owner, or no answer past the deadline: the lease lapsed while this process was late or the backend lost
      // it, and is this run's again if nobody took it.
      if (typeof owner !== 'string' && (await this.#retakeLease(pubsub, key, runId, timer))) return;
      // Only the registration that owns this fence may stop the run.
      if (state.leaseRenewalTimers.get(runId) === timer) {
        this.#stopLeaseRenewal(pubsub, runId, timer);
        this.#abortLeaseLostRun(state, runId);
      }
      // A parked run calls no tools, so this call belongs to a resume of it. A resume on another server holds the
      // lease under this run id (a newer generation), and its step's delivery ownership is checked on its own, so
      // the parked registration doesn't stop it. A different run holding the thread is still a takeover.
      if (
        state.threadRunsById.get(runId)?.lifecycle === 'suspended' &&
        typeof owner === 'string' &&
        threadLeaseRunId(owner) === runId
      ) {
        return;
      }
      throw new AgentThreadLeaseLostError(runId);
    };
  }

  #armLeaseDeadline(pubsub: PubSub, key: string, runId: string, confirmedSentAt: number): void {
    const state = this.#getState(pubsub);
    const previous = state.leaseDeadlines.get(runId);
    // A slow renewal that settles after a newer one must not pull the deadline back.
    if (previous && previous.confirmedSentAt >= confirmedSentAt) return;
    if (previous) clearTimeout(previous.timer);
    const timer = setTimeout(
      () => {
        if (state.leaseDeadlines.get(runId)?.timer !== timer) return;
        // The lease may have lapsed, say while this process stalled past the TTL. The run keeps going only
        // if it gets the lease back, which it can't when another run took the thread.
        const renewal = state.leaseRenewalTimers.get(runId);
        void (renewal ? this.#retakeLease(pubsub, key, runId, renewal) : Promise.resolve(false)).then(kept => {
          if (kept || (renewal && state.leaseRenewalTimers.get(runId) !== renewal)) return;
          this.#stopLeaseRenewal(pubsub, runId);
          this.#abortLeaseLostRun(state, runId);
        });
      },
      Math.max(0, confirmedSentAt + AGENT_THREAD_LEASE_TTL_MS - Date.now()),
    );
    if (typeof timer === 'object' && timer && typeof (timer as any).unref === 'function') {
      (timer as any).unref();
    }
    state.leaseDeadlines.set(runId, { timer, confirmedSentAt });
  }

  /**
   * Takes back a lease that lapsed while its run was still going because this process was late:
   * it stalled past the TTL, so a renewal went out after the lease had run out, or not at all
   * before the deadline. It also takes back a live lease the backend lost, as Redis evicts keys
   * with a TTL under memory pressure. A free lease is acquired under a token unique to this
   * attempt and then handed to the run id; a lease still held under the run id is taken again under it. A run another process
   * took over under a different id is still stopped. A retake granted after this run gave up
   * releases only a grant made under its own token: a lease under the run id may be a successor's
   * (a durable recover takes the run under the same id), so it is left to expire.
   * The run keeps calling the model while this waits, so a backend that doesn't answer within one
   * renewal interval counts as a lost lease: a process that only stalled answers at once when it runs again.
   */
  #retakeLease(pubsub: PubSub, key: string, runId: string, timer: ReturnType<typeof setInterval>): Promise<boolean> {
    const state = this.#getState(pubsub);
    const inFlight = state.leaseRetakes.get(runId);
    if (inFlight) return inFlight;
    // The record this attempt belongs to. A later run can register under the same id while this attempt is in
    // flight, so the marking below must use this reference and never a fresh lookup that could land on it.
    const record = state.threadRunsById.get(runId);
    const expectedOwner = this.#threadLeaseOwner(pubsub, runId);
    const sentAt = Date.now();
    const leaseProvider = this.#getLeaseProvider(pubsub);
    const newToken = () => encodeThreadLeaseOwner([runId, 'retake', globalThis.crypto.randomUUID()]);
    let token = newToken();
    // Tokens this retake gave back. A release can land after the next acquire, which then names one as the owner.
    const released = new Set<string>();
    const releaseToken = (held = token) => {
      released.add(held);
      void leaseProvider.releaseLease(key, held).catch(() => {});
    };
    /**
     * `token` when it acquired a free lease under the token, `run` when the lease was still under the run id,
     * `refused` when another owner holds it, `unavailable` when the backend refused every client (so nobody else
     * could take the thread either), and `unanswered` when the backend failed to answer.
     */
    const take = async (asked: string): Promise<'token' | 'run' | 'refused' | 'unavailable' | 'unanswered'> => {
      // A token this retake already gave back, whose release hasn't landed yet: the thread is still this run's.
      const heldByReleasedToken = (owner: string | undefined) => owner !== undefined && released.has(owner);
      try {
        let lease = await leaseProvider.acquireLease(key, asked, AGENT_THREAD_LEASE_TTL_MS);
        if (!lease.acquired && asked === token && heldByReleasedToken(lease.owner)) {
          await leaseProvider.releaseLease(key, lease.owner!);
          lease = await leaseProvider.acquireLease(key, asked, AGENT_THREAD_LEASE_TTL_MS);
        }
        if (lease.acquired) return 'token';
        if (heldByReleasedToken(lease.owner)) return 'unanswered';
        if (lease.owner !== expectedOwner) return 'refused';
        return (await leaseProvider.acquireLease(key, expectedOwner, AGENT_THREAD_LEASE_TTL_MS)).acquired
          ? 'run'
          : 'refused';
      } catch (error) {
        return leaseProvider.isUnavailableToAll?.(error) ? 'unavailable' : 'unanswered';
      }
    };
    /**
     * While the run has a step running, a backend that doesn't answer is no reason to stop it: only another owner
     * is. The retake keeps asking, one renewal interval at a time, until it gets an answer or the run is idle, but
     * no longer than the grace period after the lease ran out: a backend silent that long is treated as lost too.
     * A backend refusing every client (restarting, say) can't have given the thread to anyone else, so an idle run
     * waits for it within the same grace period too.
     */
    const lapsedAt = (state.leaseDeadlines.get(runId)?.confirmedSentAt ?? sentAt) + AGENT_THREAD_LEASE_TTL_MS;
    let backendUnavailable = false;
    const keepAsking = () =>
      state.leaseRenewalTimers.get(runId) === timer &&
      Date.now() < lapsedAt + AGENT_LEASE_LOST_TOOL_GRACE_MS &&
      (backendUnavailable ||
        isRunStepActive(
          state.preparedRunsById.get(runId)?.abortController.signal ?? record?.stepOwner?.(),
          AGENT_THREAD_LEASE_RENEW_INTERVAL_MS,
        ));
    const retake = (async () => {
      // One renewal interval bounds each attempt, handoff included: a thread this process can't take back within
      // it counts as lost unless a step is running, so the deadline, renewal and fence paths never wait on a silent
      // backend for an idle run.
      let giveUpAt = sentAt + AGENT_THREAD_LEASE_RENEW_INTERVAL_MS;
      const gaveUp = Symbol('gave-up');
      const remaining = <T>(work: Promise<T>) => {
        const left = giveUpAt - Date.now();
        if (left <= 0) return Promise.resolve<T | typeof gaveUp>(gaveUp);
        let giveUp: ReturnType<typeof setTimeout> | undefined;
        return Promise.race([
          work,
          new Promise<typeof gaveUp>(resolve => (giveUp = setTimeout(() => resolve(gaveUp), left))),
        ]).finally(() => clearTimeout(giveUp)) as Promise<T | typeof gaveUp>;
      };
      // Every attempt of a round asks under the same token, and acquiring a lease its owner already holds succeeds,
      // so a late grant of an earlier attempt never reads as another owner. The first answer wins; attempts that
      // answer after the round settled give back what they took.
      let taken: 'token' | 'run';
      let takenSentAt: number;
      let handoverRetryDelay = 5;
      for (;;) {
        const asked = token;
        let settled = false;
        let answer!: (result: { taken: 'token' | 'run' | 'refused'; sentAt: number }) => void;
        const answered = new Promise<{ taken: 'token' | 'run' | 'refused'; sentAt: number }>(
          resolve => (answer = resolve),
        );
        const attempt = () => {
          const attemptSentAt = Date.now();
          void take(asked).then(result => {
            if (result === 'unavailable' || result === 'unanswered') {
              backendUnavailable = result === 'unavailable';
              return;
            }
            if (settled) {
              if (result === 'token') releaseToken(asked);
              return;
            }
            answer({ taken: result, sentAt: attemptSentAt });
          });
        };
        attempt();
        let first = await remaining(answered);
        while (first === gaveUp && keepAsking()) {
          giveUpAt = Date.now() + AGENT_THREAD_LEASE_RENEW_INTERVAL_MS;
          attempt();
          first = await remaining(answered);
        }
        settled = true;
        // The run stops now, but the backend may still grant an attempt; that grant is released above.
        if (first === gaveUp) return false;
        if (first.taken === 'refused') return false;
        taken = first.taken;
        takenSentAt = first.sentAt;
        if (taken !== 'token') break;
        // The run ended meanwhile: don't hold its thread for a TTL.
        if (state.leaseRenewalTimers.get(runId) !== timer) {
          releaseToken(asked);
          return false;
        }
        const transferring = leaseProvider
          .transferLease(key, asked, expectedOwner, AGENT_THREAD_LEASE_TTL_MS)
          .catch(() => false);
        let handedOver = await remaining(transferring);
        while (handedOver === gaveUp && keepAsking()) {
          // Keep the token alive while a slow handover runs, so it can still land.
          void leaseProvider.renewLease(key, asked, AGENT_THREAD_LEASE_TTL_MS).catch(() => false);
          giveUpAt = Date.now() + AGENT_THREAD_LEASE_RENEW_INTERVAL_MS;
          handedOver = await remaining(transferring);
        }
        if (handedOver === gaveUp) {
          // The run stops now. A handoff that lands after this installs the run id on a lease this execution no
          // longer renews, so this record's end must leave that lease to expire instead of releasing it. The flag
          // sits on this record, captured when the attempt began: a run that registered under the same id since
          // then owns its own lease and must not inherit the exemption.
          if (record) record.lateRetakeHandoff = true;
          releaseToken(asked);
          void transferring.then(late => {
            // Only the attempt that set the flag clears it, and only while that same record still holds the id.
            if (!late && record && state.threadRunsById.get(runId) === record) record.lateRetakeHandoff = false;
          });
          return false;
        }
        if (handedOver) break;
        releaseToken(asked);
        // The handoff failed, for instance because the token's lease ran out while it was slow. Nobody else is
        // known to hold the thread, so a run with a step running takes it again under a new token. A backend that
        // rejects every handoff at once would otherwise be asked in a tight loop, so wait a little longer each
        // round, never more than a quarter of the renewal interval so a retake can still land within one.
        if (!keepAsking()) return false;
        handoverRetryDelay = Math.min(handoverRetryDelay * 2, AGENT_THREAD_LEASE_RENEW_INTERVAL_MS / 4);
        await new Promise(resolve => setTimeout(resolve, handoverRetryDelay));
        if (!keepAsking()) return false;
        token = newToken();
        giveUpAt = Date.now() + AGENT_THREAD_LEASE_RENEW_INTERVAL_MS;
      }
      if (state.leaseRenewalTimers.get(runId) !== timer) {
        // The run ended meanwhile. A lease this attempt handed over is its own, so free it unless a later
        // registration of the run now renews it. One it found under the run id may be a successor's: leave it.
        if (taken === 'token' && !state.leaseRenewalTimers.has(runId)) {
          void leaseProvider.releaseLease(key, expectedOwner).catch(() => {});
        }
        return false;
      }
      // A lease that was still live by this process's clock was lost by the backend; keep that visible.
      if (sentAt < lapsedAt) {
        state.threadRunsById
          .get(runId)
          ?.agent.__getLogger?.()
          ?.warn?.('Took back a thread lease the lease backend lost while it was live', {
            thread: describeThreadKey(key),
            runId,
          });
      }
      this.#armLeaseDeadline(pubsub, key, runId, takenSentAt);
      return true;
    })().finally(() => state.leaseRetakes.delete(runId));
    state.leaseRetakes.set(runId, retake);
    return retake;
  }

  #abortLeaseLostRun(state: AgentThreadRuntimeState, runId: string): void {
    const record = state.threadRunsById.get(runId);
    // A parked run calls neither the model nor tools, so there is nothing to stop, and aborting it would delete the
    // snapshot it resumes from. It gets no lost fence either: its resumed tool calls would throw on it. Its resume
    // must hold the lease again, so every resume calls reacquireParkedRunLease before it runs, which refuses the
    // resume when a successor now holds the thread. The in-place continuation is dropped so the resume registers
    // again. A run that is still suspending, or a partly resumed run whose sibling suspensions are pending, is still
    // executing (its lifecycle is not 'suspended'), so it is stopped.
    if (record?.lifecycle === 'suspended') {
      record.continuation = undefined;
      return;
    }
    state.leaseLostRunIds.add(runId);
    // Tool calls the step already queued check the fence after this, so they must keep failing until the
    // run ends, not find no fence and run beside the successor.
    const lost = async () => {
      throw new AgentThreadLeaseLostError(runId);
    };
    state.leaseFences.set(runId, lost);
    setRunLeaseFence(runId, lost);
    const preparedRun = state.preparedRunsById.get(runId);
    // A step already running (a model request or a tool call) finishes, fails or is aborted first: stopping it
    // mid-way would lose its work, and the fence above already keeps the run from starting a tool. The run stops as
    // soon as the step settles, before another can start. One that never ends is stopped after a grace period, so it
    // can't keep working beside the thread's new owner for long.
    let stopped = false;
    let grace: ReturnType<typeof setTimeout> | undefined;
    const stop = () => {
      if (stopped) return;
      stopped = true;
      clearTimeout(grace);
      if (preparedRun) preparedRun.abortController.abort(new AgentThreadLeaseLostError(runId));
      // Durable runs own their controller outside the thread runtime.
      else this.#abortAgentRunStream(state, runId);
    };
    grace = setTimeout(stop, AGENT_LEASE_LOST_TOOL_GRACE_MS);
    if (typeof grace === 'object' && grace && typeof (grace as any).unref === 'function') (grace as any).unref();
    whenRunStepsSettle(preparedRun?.abortController.signal ?? record?.stepOwner?.(), stop);
  }

  /** Guard the detached lease-loss callback; awaited control events must reject so the backend can retry. */
  #abortAgentRunStream(state: AgentThreadRuntimeState, runId: string): void {
    try {
      state.threadRunsById.get(runId)?.agent.abortRunStream?.(runId);
    } catch {
      // Nothing to recover: the caller has already fenced the run or released its queue.
    }
  }

  /**
   * Pass `only` to stop that timer alone, never one a later registration of the run started.
   * Without `only`, also clears the fence a lost lease left after its renewal had stopped.
   */
  #stopLeaseRenewal(
    pubsub: PubSub,
    runId: string,
    /**
     * Renewal-timer identity captured before the operation's provider await.
     * When provided, only that exact timer is stopped: a successor that
     * adopted the run id meanwhile owns the current timer, and stopping it
     * would silently kill the adopted lease's keep-alive.
     */
    only?: ReturnType<typeof setInterval>,
  ): void {
    const state = this.#getState(pubsub);
    const timer = state.leaseRenewalTimers.get(runId);
    if (only ? timer !== only : !timer && !state.leaseFences.has(runId)) return;
    if (timer) clearInterval(timer);
    state.leaseRenewalTimers.delete(runId);
    state.leaseOwners.delete(runId);
    const fence = state.leaseFences.get(runId);
    if (fence) clearRunLeaseFence(runId, fence);
    state.leaseFences.delete(runId);
    const deadline = state.leaseDeadlines.get(runId);
    if (deadline) clearTimeout(deadline.timer);
    state.leaseDeadlines.delete(runId);
  }

  /**
   * Hand the cross-process thread lease from a finishing run (`fromRunId`)
   * to the run that will drain queued follow-up work next (`toRunId`),
   * without the lease key ever going empty.
   *
   * The previous owner releases its renewal timer and the new owner starts
   * its own; the lease key is re-stamped by `transferLease` (with a full fresh
   * TTL). On atomic backends (Redis, in-memory) a racing process cannot win a
   * freed key between a release and a re-acquire. Backends that can't transfer
   * atomically implement `transferLease` as release+acquire internally and own
   * that race cost. Returns `true` if the new owner now holds the lease.
   */
  async #transferThreadLease(
    pubsub: PubSub | undefined,
    key: string,
    fromRunId: string,
    toRunId: string,
    failClosed = false,
    previousOwner?: string,
  ): Promise<boolean> {
    const resolved = this.#getPubSub(pubsub);
    const state = this.#getState(resolved);
    const leaseProvider = this.#getLeaseProvider(resolved);
    // Operation provenance, read BEFORE the provider await: the predecessor's
    // exact token and renewal-timer identity. Post-await cleanup uses these
    // instead of rereading the mutable maps, so a successor installed for
    // either run id during the transfer — including one that re-adopts the
    // retained token — is never mistaken for this operation's attempt.
    const fromOwner =
      previousOwner ?? state.leaseOwners.get(fromRunId) ?? state.leaseOwnerTokensByRunId.get(fromRunId) ?? fromRunId;
    const fromTimer = state.leaseRenewalTimers.get(fromRunId);
    const toOwner = this.#leaseOwnerForRun(state, toRunId);
    // `transferLease` is a required `LeaseProvider` method. Atomic backends
    // (Redis, in-memory) swap the key gap-free; backends that can't be atomic
    // implement it as release+acquire internally and own that race cost.
    const transfer = leaseProvider.transferLease(key, fromOwner, toOwner, AGENT_THREAD_LEASE_TTL_MS);
    const held = failClosed ? await transfer : await transfer.catch(() => false);
    // Move the renewal timer to the new owner, fenced on the captured timer
    // identity: the old timer is owner-guarded and would only no-op now, the
    // new owner needs its own keep-alive for long drains, and a successor's
    // timer must survive this cleanup untouched.
    this.#stopLeaseRenewal(resolved, fromRunId, fromTimer);
    if (held) {
      if (state.leaseOwnerTokensByRunId.get(fromRunId) === fromOwner) {
        state.leaseOwnerTokensByRunId.delete(fromRunId);
      }
      this.#startLeaseRenewal(resolved, key, toRunId);
    } else if (state.leaseOwnerTokensByRunId.get(toRunId) === toOwner) {
      state.leaseOwnerTokensByRunId.delete(toRunId);
    }
    return held;
  }

  async #waitForRetakeOwner(
    provider: LeaseProvider,
    key: string,
    lease: { acquired: boolean; owner?: string },
  ): Promise<{ acquired: boolean; owner?: string; handoverResolved?: boolean }> {
    if (lease.acquired) return lease;
    if (!isHandoverLeaseOwner(lease.owner)) return lease;
    // The token is not a run. Wait briefly for its handover, without acquiring a
    // new lease that could arrive after this caller has already given up.
    let stopped = false;
    let timeout: ReturnType<typeof setTimeout> | undefined;
    try {
      return await Promise.race([
        (async () => {
          while (!stopped) {
            await new Promise(resolve => setTimeout(resolve, 10));
            if (stopped) break;
            const owner = await provider.getLeaseOwner(key);
            // Stop on the first owner that differs from the token, even one shaped like a legacy token: a run id
            // can contain the marker, and the handover may resolve to it.
            if (!stopped && owner && owner !== lease.owner && !isRetakeLeaseOwner(owner))
              return { acquired: false, owner, handoverResolved: true };
          }
          return lease;
        })().catch(() => lease),
        new Promise<typeof lease>(resolve => {
          timeout = setTimeout(() => resolve(lease), AGENT_THREAD_LEASE_RENEW_INTERVAL_MS);
        }),
      ]);
    } finally {
      stopped = true;
      clearTimeout(timeout);
    }
  }

  #trackPendingThreadAdmission(
    state: AgentThreadRuntimeState,
    key: string,
    runId: string,
    agentId: string,
    outcome: Promise<ThreadAdmissionOutcome>,
    answersInput?: boolean,
  ): void {
    const pendingAdmission: PendingThreadAdmission = { runId, agentId, outcome, answersInput };
    state.pendingThreadAdmissions.set(key, pendingAdmission);
    const clearPendingAdmission = () => {
      if (state.pendingThreadAdmissions.get(key) === pendingAdmission) {
        state.pendingThreadAdmissions.delete(key);
      }
    };
    void outcome.then(clearPendingAdmission, clearPendingAdmission);
  }

  #threadAdmissionOutcome(runId: string, lease: { acquired: boolean; owner?: string }): ThreadAdmissionOutcome {
    if (lease.acquired) return { action: 'local', runId };
    if (lease.owner && !isRetakeLeaseOwner(lease.owner))
      return { action: 'remote', runId: threadLeaseRunId(lease.owner) };
    return { action: 'blocked', runId: lease.owner ? threadLeaseRunId(lease.owner) : runId };
  }

  /**
   * Answers the sender of input queued for a run this process reserved but has not admitted yet. The run takes the
   * input once it owns the thread. When the reservation loses the thread, an idle wake answers with where it moved
   * the input (PF-6944); any other reservation leaves it queued for this thread's next run here (PF-6997). Input that
   * names scopes goes to neither: the winner's scopes are unknown here, and the next run's may differ.
   */
  #answerPreRunInput(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    signal: CreatedAgentSignal,
    reservation: PendingThreadAdmission,
    options: { scoped: boolean; expiresWithRun: boolean; inserted?: Promise<PreRunSignalDisposition> },
  ): Promise<SendAgentSignalAccepted<any>> {
    const accepted = new Promise<SendAgentSignalAccepted<any>>((resolve, reject) => {
      let answered = false;
      const settle = (result: SendAgentSignalAccepted<any>) => {
        answered = true;
        resolve(result);
      };
      const deliver = (runId: string) => settle({ action: 'deliver', runId });
      const refuse = (reason: 'scope-mismatch' | 'thread-blocked', runId: string) =>
        settle({ action: 'blocked', reason, runId });
      // The sender has to retry, so a retry under the same id must not be answered from this attempt.
      const forget = () => {
        this.#discardQueuedPreRunSignal(state, key, signal.id);
        this.#forgetSignalAdmission(state, key, reservation.runId, signal);
        this.#publishCancelledUserMessages(pubsub, key, [signal.id]);
      };
      const answer: PreRunInputAnswer = {
        scoped: options.scoped,
        taken: false,
        deliver,
        fail: error => {
          // Input already moved or kept stays where it is.
          if (answered) return;
          answered = true;
          forget();
          reject(error);
        },
      };
      if (reservation.answersInput) this.#preRunInputAnswers.set(signal, answer);
      const isQueued = () => state.preRunSignalsByThread.get(key)?.includes(signal) === true;
      reservation.outcome.then(
        outcome => {
          if (outcome.action === 'local') {
            if (!options.inserted) return deliver(outcome.runId);
            // The run moves the input into its store when it registers; that insert answers the sender.
            options.inserted.then(
              action => (action === 'discard' ? settle({ action }) : deliver(outcome.runId)),
              answer.fail,
            );
            return;
          }
          if (options.scoped) {
            forget();
            return refuse(outcome.action === 'remote' ? 'scope-mismatch' : 'thread-blocked', outcome.runId);
          }
          if (answer.taken) return;
          // PF-7473: input that expires with its run was dropped with the reservation.
          if (options.expiresWithRun && !isQueued()) return refuse('thread-blocked', outcome.runId);
          // Still queued for the thread's next run here, or cancelled by its sender while it waited.
          deliver(reservation.runId);
        },
        error => {
          if (answer.taken) return;
          if (!options.scoped && isQueued()) deliver(reservation.runId);
          else answer.fail(error);
        },
      );
    });
    void accepted.catch(() => {});
    return accepted;
  }

  /**
   * Take the input queued for an idle wake that lost the thread. The wake answers its senders from here on, except
   * for input naming scopes, which it neither moves nor keeps.
   */
  #takeInputOfLostWake(state: AgentThreadRuntimeState, key: string): CreatedAgentSignal[] {
    return this.#takeQueuedSignals(state, 'pre-run', key).filter(signal => {
      const answer = this.#preRunInputAnswers.get(signal);
      if (answer?.scoped) return false;
      if (answer) answer.taken = true;
      return true;
    });
  }

  /** Put input a lost idle wake took back on the queue for the thread's next run here, and tell its senders. */
  #keepInputOfLostWake(state: AgentThreadRuntimeState, key: string, runId: string, signals: CreatedAgentSignal[]) {
    this.#requeueKeptInput(state, key, signals);
    for (const signal of signals) this.#preRunInputAnswers.get(signal)?.deliver(runId);
  }

  /**
   * Ensure this process owns the cross-process lease for `toRunId` before it
   * starts a run, regardless of whether it already held the lease.
   *
   * - When `fromRunId` is provided (draining after a run this process owned),
   *   atomically transfer the held lease to `toRunId` — gap-free, no empty key.
   * - When `fromRunId` is absent, or the transfer reports the old owner no
   *   longer holds the lease, fall back to a fresh `acquireLease`. This covers
   *   a *different* process that observed the owner finish via pub/sub and now
   *   wants to wake the thread: it never held the lease, so it must win one.
   *
   * On success the renewal timer is started for `toRunId`. On failure the
   * returned `owner` is the current holder so the caller can forward work to it.
   */
  async #acquireOrTransferThreadLease(
    pubsub: PubSub | undefined,
    key: string,
    toRunId: string,
    fromRunId?: string,
    previous: { failClosed?: boolean } | string = {},
  ): Promise<ThreadLeaseAcquisition> {
    const resolved = this.#getPubSub(pubsub);
    const options = typeof previous === 'string' ? {} : previous;
    if (fromRunId) {
      const transferred = await this.#transferThreadLease(
        pubsub,
        key,
        fromRunId,
        toRunId,
        options.failClosed,
        typeof previous === 'string' ? previous : undefined,
      );
      if (transferred) return { acquired: true, owner: toRunId };
      // Old owner lost the lease before the handoff — fall through to acquire.
    }
    const leaseProvider = this.#getLeaseProvider(resolved);
    const state = this.#getState(resolved);
    const toOwner = this.#leaseOwnerForRun(state, toRunId);
    const acquisition = leaseProvider.acquireLease(key, toOwner, AGENT_THREAD_LEASE_TTL_MS);
    const result = options.failClosed
      ? await acquisition
      : await acquisition.catch((error: unknown) => ({
          acquired: false as boolean,
          owner: undefined as string | undefined,
          error,
        }));
    if (result.acquired) {
      this.#startLeaseRenewal(resolved, key, toRunId, toOwner);
      return { acquired: true, owner: toRunId };
    }
    state.leaseOwnerTokensByRunId.delete(toRunId);
    // Upstream (#28079): a lease held under another run's retake token is about to be handed back
    // to that run; wait briefly for the handover so the caller sees the real owner.
    const settled = await this.#waitForRetakeOwner(leaseProvider, key, result);
    return {
      acquired: false,
      owner: settled.owner ? this.#runIdFromLeaseOwner(settled.owner) : undefined,
      // The raw exact owner the provider reported, retained alongside the
      // decoded routing run id: the public run id alone is not lease
      // authority (a different attempt can reuse it), so verified-loss
      // forwarding must verify the exact token, never the decoded id.
      ownerToken: settled.owner,
      handoverResolved: settled.handoverResolved,
      error: (result as { error?: unknown }).error,
    };
  }

  /**
   * Whether the thread has any queued follow-up work that a finishing run's
   * completion handler would drain next: pending follow-up signals (including
   * any pre-run leftover that will be folded in), queued continuations, or
   * queued idle signals.
   */
  #hasPendingThreadWork(state: AgentThreadRuntimeState, key: string): boolean {
    return (
      state.pendingSignalsByThread.has(key) ||
      state.preRunSignalsByThread.has(key) ||
      (state.pendingContinuationsByThread.get(key)?.length ?? 0) > 0 ||
      (state.pendingIdleSignalsByThread.get(key)?.length ?? 0) > 0
    );
  }

  #ensureThreadControlSubscription(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
  ): ThreadControlSubscription {
    const ownedRunIds = new Set(
      [...state.threadKeysByRunId].filter(([, threadKey]) => threadKey === key).map(([runId]) => runId),
    );
    const existing = state.threadControlSubscriptions.get(key);
    if (existing) {
      for (const runId of ownedRunIds) existing.ownedRunIds.add(runId);
      return existing;
    }
    const resolvedPubSub = this.#getPubSub(pubsub);
    const topic = this.#threadTopic(key);
    let active = true;
    let tail = Promise.resolve();
    const handleEvent = async (event: Parameters<EventCallback>[0]) => {
      if (!active) return;
      const data = event.data as AgentThreadStreamRuntimeEvent | undefined;
      if (data?.type === 'signal-enqueued') {
        if (
          (data.sourceId === this.#id && this.#isLocalSignalEcho(state, key, data.signal.id, data.runId)) ||
          subscription.admittedSignalIds.has(data.signal.id) ||
          // Another process can forward a message this runtime already ran, e.g. one sent here while that process
          // was resuming the run: running it again would answer it twice.
          state.startedSignalIdsByThread.get(key)?.has(data.signal.id)
        )
          return;
        // Keep predecessor routing through a handoff, but never promote observer copies into execution.
        const answersTo = (runId: string) =>
          state.threadKeysByRunId.get(runId) === key ||
          subscription.ownedRunIds.has(runId) ||
          state.storedSignals.endedRun(key)?.run.runId === runId;
        // A sender on another lease-owner format forwards the lease owner verbatim. Use the literal
        // address when a run here answers to it (a caller run ID may look like an encoded owner).
        const runId = answersTo(data.runId) ? data.runId : forwardedSignalRunId(data.runId);
        // A sender retry is stale. Once the admitting owner forwards its own queue, a subsequent
        // admission is a handoff, not a competing parked copy, even on a replica still observing.
        const admission = subscription.observedAdmissions.get(data.signal.id);
        if (admission) {
          if (!data.handoff || admission.sourceId !== data.sourceId) return;
          admission.handedOff = true;
        }
        if (!answersTo(runId)) return;
        if (data.ownerQueued) {
          // Only the sender queued this input. A former host may later recover the run
          // and receive that queue, so remember who can transfer it without claiming a local copy.
          subscription.observedAdmissions.set(data.signal.id, { runId, sourceId: data.sourceId, fromParked: false });
          this.#dropAdmittedLocalSignal(state, key, data.signal.id);
          return;
        }
        // Another process resumed the run and executes it, so its follow-ups are that execution's input, wherever
        // they were sent. A copy kept here would run as a second reply turn once that execution's turn ends and this
        // stale record is released. (#30190)
        if (state.threadRunsById.get(runId)?.registeredElsewhere) return;
        // With no run on the thread here, the run's end may already have drained the queue. A sender that keeps its
        // copy queues it again once it reads that end. (#30190)
        if (data.senderKeepsCopy && !state.activeThreadRunIds.has(key)) return;
        // Fail closed for run-scoped forwards: reject queued, ended, unverifiable, or mismatched target executions
        // before admitting the payload, storing rows, or enqueueing in-memory copies.
        if (data.expireWithRun) {
          if (data.queued || !this.#matchesScopedForwardTarget(state, key, runId, data)) {
            if (!data.stored) this.#publishCancelledUserMessages(pubsub, key, [data.signal.id]);
            return;
          }
        }
        // Queued input waits for the run in flight here, as `queueSignal` on this process would, even when it was
        // addressed to another run of the thread (one parked on an approval while a later run took the thread). A run
        // parked here with auto-resume on takes it as its next message, as it does from `queueSignal`. With no run in
        // flight, it takes the path below for the thread's next turn.
        // A sender remembers the payload to reject conflicting retries, but it hasn't consumed the input.
        // Accept that exact payload back from the observed owner, or from an explicit queue handoff
        // for the destination run if our subscription closed before the owner's admission arrived.
        const retained = state.signalAdmissionsByThread.get(key)?.get(data.signal.id);
        const incoming = createSignal(data.signal);
        if (
          data.handoff &&
          retained?.forwardedToRunId !== undefined &&
          data.sourceId !== undefined &&
          data.sourceId !== this.#getSourceId() &&
          (retained.admittedBy === data.sourceId ||
            (retained.admittedBy === undefined && retained.forwardedToRunId === runId))
        ) {
          this.#forgetSignalAdmission(state, key, retained.runId, incoming);
        }
        if (this.#rememberSignalPayloadForRun(state, key, runId, incoming).disposition !== 'accepted') return;
        const activeRunId = data.queued ? state.activeThreadRunIds.get(key) : undefined;
        const live = activeRunId ? state.threadRunsById.get(activeRunId) : undefined;
        if (live && this.#isThreadBlockingRun(state, live)) {
          const signal = createSignal(data.signal);
          subscription.admittedSignalIds.add(signal.id);
          // Under the addressed run: the sender holds its copy until the run it forwarded to admits it.
          const admit = () => {
            const fromParked = live.lifecycle === 'suspended';
            if (fromParked) subscription.parkedAdmittedSignalIds.add(signal.id);
            else subscription.liveAdmittedSignalIds.add(signal.id);
            if (this.#pendingUserMessageChunk(runId, signal, 'pending')) {
              this.#publish(pubsub, key, {
                type: 'user-message-admitted',
                signalId: signal.id,
                admittedRunId: runId,
                sourceId: this.#getSourceId(),
                ...(fromParked ? { fromParked: true, receivedFrom: data.sourceId } : {}),
              });
            } else {
              this.#publish(pubsub, key, {
                type: 'signal-admitted',
                signalId: signal.id,
                admittedRunId: runId,
                sourceId: this.#getSourceId(),
                ...(fromParked ? { fromParked: true, receivedFrom: data.sourceId } : {}),
              });
            }
          };
          // Shown queued to the thread's subscribers as `queueSignal` shows it for a plain run, since a sender that
          // forwards from its drain never showed it. A queued row is never claimed, so no run is told it committed.
          const admitStored = () => {
            this.#publishPendingUserMessage(pubsub, key, live.runId, signal, 'queued');
            admit();
            // A run parked with auto-resume on has ended for queued work: the queued row is its next message. (#30190)
            this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, live);
          };
          // A sender that stored a queued row left it to the store, which hands it to the thread's next run.
          if (data.stored) return admitStored();
          const liveStore = this.#signalsStoreOf(live);
          if (!liveStore) {
            this.queueSignal(live.agent, signal, { runId: live.runId }, pubsub);
            return admit();
          }
          // A sender that did not know the run keeps its signals in storage sent the input only in this event. On the
          // evented engine it becomes a queued row here, so a crash of this process does not lose it. The insert joins
          // the thread's writes now, so a cancel handled after this event deletes the row.
          const to = { runId: live.runId, agent: live.agent };
          // A run that ended before the write leaves the input for the thread's next turn as a pending row, like an
          // unmarked forward that arrives too late.
          const written = this.#enqueueStoredSignal(state, key, liveStore, signal, to, true, true);
          return {
            settled: (async () => {
              try {
                if ((await written) === 'run-closed') {
                  // A cancel handled meanwhile deletes the row after it is inserted, and announces that and settles
                  // the sender itself.
                  if (subscription.cancelledSignalIds.has(signal.id)) return;
                  this.#announceLeftoverSignal(state, pubsub, key, live, signal);
                  // The leftover is presented under the run that closed, which settles the sender only when it is
                  // the run the sender forwarded to.
                  if (live.runId !== runId) admit();
                  // A run resumed after it let go of the thread parks again without being the thread's signal run,
                  // and the leftover pending row is its next message.
                  this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, live);
                  return;
                }
              } catch (error) {
                // No row was stored, so a redelivery of the event may store it, unless a cancel named it meanwhile.
                if (!subscription.cancelledSignalIds.has(signal.id)) {
                  subscription.admittedSignalIds.delete(signal.id);
                  this.#forgetCurrentSignalAdmission(state, key, signal);
                }
                live.agent.__getLogger?.()?.warn?.('Could not store a queued signal forwarded to a running run', {
                  runId,
                  signalId: signal.id,
                  error,
                });
                throw error;
              }
              admitStored();
            })(),
          };
        }
        // A storage-backed run that ended here, last on the thread, keeps a late signal for the thread's next turn.
        // Run-scoped (`expireWithRun`) signals must never fall back to an ended run.
        const ended = data.expireWithRun ? undefined : state.storedSignals.endedRun(key)?.run;
        const run = state.threadRunsById.get(runId) ?? (ended?.runId === runId ? ended : undefined);
        const store = run && this.#signalsStoreOf(run);
        if (store) {
          // Joins the thread's writes now; the delivery is acknowledged once the insert committed, without holding
          // the thread's later control events behind the store.
          return { settled: this.#admitForwardedStoredSignal(state, pubsub, key, subscription, run, data, store) };
        }
        if (this.#queuedSignals(state, key).some(signal => signal.id === data.signal.id)) return;
        const signal = createSignal(data.signal);
        // Not awaited: if the run ended while this runtime waited on the publish, the forwarder would settle its copy
        // on this event while this runtime never queued it, losing the message.
        const admittedFromParked = state.threadRunsById.get(runId)?.lifecycle === 'suspended';
        if (admittedFromParked) subscription.parkedAdmittedSignalIds.add(signal.id);
        else subscription.liveAdmittedSignalIds.add(signal.id);
        if (this.#pendingUserMessageChunk(runId, signal, 'pending')) {
          this.#publish(pubsub, key, {
            type: 'user-message-admitted',
            signalId: signal.id,
            admittedRunId: runId,
            sourceId: this.#getSourceId(),
            ...(admittedFromParked ? { fromParked: true, receivedFrom: data.sourceId } : {}),
          });
        } else {
          this.#publish(pubsub, key, {
            type: 'signal-admitted',
            signalId: signal.id,
            admittedRunId: runId,
            sourceId: this.#getSourceId(),
            ...(admittedFromParked ? { fromParked: true, receivedFrom: data.sourceId } : {}),
          });
        }
        this.#enqueueSignal(state, data.preRun ? 'pre-run' : 'pending', key, signal);
        if (data.expireWithRun) {
          const targetRecord = state.threadRunsById.get(runId);
          const ownerKey = targetRecord
            ? this.#runScopedOwnerKey(targetRecord)
            : this.#reservationScopedOwnerKey(state, runId);
          this.#markRunScopedSignal(state, key, signal.id, ownerKey);
        }
        subscription.admittedSignalIds.add(data.signal.id);
        this.#publishPendingUserMessage(pubsub, key, runId, signal, 'pending');
        this.#notifyPendingSignals(state, key, signal);
        // Input from another process can be the answer a run parked here is waiting for.
        const record = state.threadRunsById.get(runId);
        if (record) {
          void this.#startQueuedTurnAfterParkedRun(state, pubsub, key, record).catch(error =>
            this.#logParkedRunReleaseFailure(record, error),
          );
        }
      } else if (data?.type === 'user-message-admitted' || data?.type === 'signal-admitted') {
        if (data.type === 'user-message-admitted') {
          this.#settleForwardedIdleSignal(state, key, data.signalId, data.admittedRunId);
        }
        if (data.sourceId !== undefined && data.sourceId !== this.#getSourceId()) {
          const localRecord = state.threadRunsById.get(data.admittedRunId);
          const isLocalLiveExecutor =
            (localRecord === undefined && state.threadKeysByRunId.get(data.admittedRunId) === key) ||
            localRecord?.lifecycle === 'running';
          // Decide by each runtime's state at the moment it admitted the signal:
          // - if this runtime admitted it while live, it always keeps its copy even if
          //   the run has since re-parked or finished;
          // - if both runtimes admitted it while parked, use an immutable sourceId
          //   tie-break so later lifecycle transitions can never leave zero or two copies;
          // - if this runtime has not admitted it yet, a live executor keeps the slot
          //   open against a parked admission so it can admit the incoming signal live.
          const localAdmittedParked = subscription.parkedAdmittedSignalIds.has(data.signalId);
          const localAdmittedLive = subscription.liveAdmittedSignalIds.has(data.signalId);
          const keepOverParked =
            data.fromParked === true &&
            (localAdmittedLive ||
              (localAdmittedParked
                ? data.sourceId < this.#getSourceId()
                : isLocalLiveExecutor ||
                  (localRecord === undefined && subscription.ownedRunIds.has(data.admittedRunId))));
          const shouldKeep =
            localAdmittedLive || (localAdmittedParked ? keepOverParked : isLocalLiveExecutor || keepOverParked);
          if (!shouldKeep) {
            const removed = this.#dropAdmittedLocalSignal(state, key, data.signalId);
            // Only reopen a parked admission if we actually discarded its queued copy. A consumed or
            // cancelled signal remains fenced. Its winning owner may later hand the queue back to us.
            if (localAdmittedParked) {
              if (!removed) return;
              subscription.parkedAdmittedSignalIds.delete(data.signalId);
              subscription.admittedSignalIds.delete(data.signalId);
              const discarded = state.signalAdmissionsByThread.get(key)?.get(data.signalId);
              if (discarded?.runId === data.admittedRunId) discarded.forwardedToRunId = data.admittedRunId;
            }
            const previous = subscription.observedAdmissions.get(data.signalId);
            // A delayed admission from a previous run can arrive during a later handoff.
            if (previous?.retiredRunIds?.has(data.admittedRunId)) return;
            const sameRun = previous?.runId === data.admittedRunId;
            // Recovery may keep the run ID. In that case the source distinguishes the old
            // owner from the recovering one. A duplicate must not undo an observed forward.
            if (sameRun && previous.retiredSourcesForRun?.has(data.sourceId)) return;
            if (sameRun && previous.sourceId === data.sourceId && previous.fromParked === !!data.fromParked) return;
            const transferred =
              previous?.handedOff && (data.receivedFrom === undefined || data.receivedFrom === previous.sourceId);
            // Live and parked replicas compete only within a run.
            if (
              !previous ||
              transferred ||
              (sameRun && (!data.fromParked || (previous.fromParked && previous.sourceId < data.sourceId)))
            ) {
              let retiredRunIds = previous?.retiredRunIds;
              let retiredSourcesForRun = sameRun ? previous.retiredSourcesForRun : undefined;
              if (previous && !sameRun) {
                (retiredRunIds ??= new Set()).add(previous.runId);
              } else if (previous && transferred && previous.sourceId !== data.sourceId) {
                (retiredSourcesForRun ??= new Set()).add(previous.sourceId);
              }
              subscription.observedAdmissions.set(data.signalId, {
                runId: data.admittedRunId,
                retiredRunIds,
                retiredSourcesForRun,
                sourceId: data.sourceId,
                fromParked: data.fromParked === true,
              });
              // A sender can close its control subscription between forwarding and recovering the run.
              const sent = state.signalAdmissionsByThread.get(key)?.get(data.signalId);
              if (sent?.forwardedToRunId === data.admittedRunId) sent.admittedBy = data.sourceId;
            }
          }
        }
      } else if (data?.type === 'user-message-presentation') {
        // Owners that predate user-message-admitted only announce the admission this way.
        const { chunk } = data;
        if (chunk.type === 'data-user-message-pending' && chunk.data.metadata?.status === 'pending') {
          this.#settleForwardedIdleSignal(state, key, chunk.data.id, chunk.runId);
        }
      } else if (data?.type === 'signals-cancelled') {
        for (const id of data.signalIds) this.#settleForwardedIdleSignal(state, key, id);
        // A backend retry can deliver the original enqueue after its cancellation.
        for (const id of data.signalIds) {
          subscription.admittedSignalIds.add(id);
          subscription.cancelledSignalIds.add(id);
        }
        // Cancelled in the store here even when the canceller shares it: a canceller whose agent keeps its signals
        // in memory only cancelled its own queues. The store returns only the rows this call deleted, so nothing
        // is announced twice.
        this.#cancelPendingSignals(state, key, new Set(data.signalIds), pubsub, this.#threadSignalsStore(state, key));
        this.#notifyThreadEvents(state);
      } else if (data?.type === 'queued-input-waiting') {
        // Another process holds queued work behind a run parked here: release the run if it counts as ended for it.
        const record = state.threadRunsById.get(data.runId);
        if (data.sourceId === this.#getSourceId() || !record || state.threadKeysByRunId.get(data.runId) !== key) return;
        record.queuedInputElsewhere = true;
        this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, record);
      } else if (data?.type === 'parked-run-released') {
        // The run's holder let it go for queued work: queued work here starts as after the run's end.
        if (data.sourceId === this.#getSourceId() || state.activeThreadRunIds.get(key) !== data.runId) return;
        const record = state.threadRunsById.get(data.runId);
        if (record && record.registeredElsewhere === undefined) return;
        // Only the released stream: a late or replayed notice must not end a resume of the run that registered since.
        if (state.activeThreadStreamIds.get(key) !== data.streamId && record?.registeredElsewhere !== data.streamId)
          return;
        state.activeThreadRunIds.delete(key);
        state.activeThreadStreamIds.delete(key);
        this.#notifyThreadEvents(state);
        await this.#drainPendingIdleSignals(state, resolvedPubSub, key, data.runId);
      } else if (data?.type === 'run-abort-requested') {
        const ownsRun = () =>
          active &&
          (state.preparedRunsById.has(data.runId) || state.threadRunsById.has(data.runId)) &&
          state.threadKeysByRunId.get(data.runId) === key &&
          state.activeThreadRunIds.get(key) === data.runId &&
          (data.streamId === undefined || state.activeThreadStreamIds.get(key) === data.streamId);
        // Fork contract: authenticate the request against the run's exact
        // owner token — a forged or transferred owner must not stop a run it
        // does not hold, and an unauthenticated request is rejected. The
        // remote abort path publishes with the provider's current owner.
        const runRecord = data.streamId
          ? state.threadRunsByStreamId.get(data.streamId)
          : state.threadRunsById.get(data.runId);
        const authenticated = runRecord?.runId === data.runId && data.leaseOwner === runRecord.leaseOwner;
        // Upstream (#27738): queued input is cleared only while this run still holds the lease
        // (exact owner token): after a handover it may belong to the successor. The run itself is
        // stopped either way, since one that lost its lease keeps running until its renewal or
        // deadline notices.
        const clearPendingSignals =
          ownsRun() &&
          authenticated &&
          data.clearPendingSignals &&
          (await this.#holdsThreadLeaseThroughRetake(resolvedPubSub, key, data.runId));
        // Fork contract (PF-6640 sync): once the lease names a different owner (a
        // successor took the thread), a request carrying this run's old token is
        // stale and must not stop anything. This process's own in-flight retake of
        // the run is still this run, so it does not count as another owner. A lease
        // that is merely gone (#27738) still lets the authenticated request stop the run.
        // A lease owner that cannot be read fails closed (fork main): the request stops nothing.
        const supersededByAnotherOwner =
          ownsRun() &&
          authenticated &&
          !clearPendingSignals &&
          (await this.#leaseHeldByAnotherOwner(resolvedPubSub, key, data.runId, runRecord!.leaseOwner));
        if (ownsRun() && authenticated && !supersededByAnotherOwner) {
          if (clearPendingSignals) {
            // The lease can move before the store write runs; the store then keeps the rows of a successor whose
            // preparation named it the thread's signal run.
            this.#cancelPendingSignals(state, key, undefined, pubsub, this.#threadSignalsStore(state, key), data.runId);
          }
          if (state.preparedRunsById.has(data.runId)) {
            this.abortRun(data.runId, resolvedPubSub, {
              closeStoredRun: this.#closeStoredRunOf(state, data.runId),
            });
          } else if (this.#isParkedRun(state, data.runId)) {
            // A parked (suspended) run has no prepared run left; route through the
            // agent's local abort so it also deletes the suspended snapshot from
            // storage (plain and in-process durable agents) and cancels produced runs.
            const agent = state.threadRunsById.get(data.runId)?.agent;
            if (agent?.__abortLocalRun) {
              agent.__abortLocalRun(data.runId);
            } else {
              this.abortRun(data.runId, resolvedPubSub, {
                closeStoredRun: this.#closeStoredRunOf(state, data.runId),
              });
            }
          } else {
            // Durable runs own their controller outside the thread runtime.
            state.threadRunsById.get(data.runId)?.agent.abortRunStream?.(data.runId);
          }
          if (clearPendingSignals) this.#notifyThreadEvents(state);
        }
      } else if (data?.type === 'run-registered') {
        // Recorded whether or not the local run has parked yet: a run that starts
        // while it is still streaming can end after it parks.
        const localRunId = this.#localActiveRunId(state, key);
        if (localRunId !== undefined && localRunId !== data.runId && !state.threadRunsByStreamId.has(data.streamId)) {
          subscription.supersedingRunIds.set(data.runId, localRunId);
        }
        const lost = state.lostRunsByThread.get(key);
        if (data.sourceId === this.#getSourceId()) {
          const record =
            state.threadRunsByStreamId.get(data.streamId) ?? (lost?.streamId === data.streamId ? lost : undefined);
          if (record) record.registrationSeen = true;
          return;
        }
        // Registrations of the run read before this process's own are history
        // (e.g. a replayed backlog); one read after it is a later execution.
        const current = state.threadRunsById.get(data.runId);
        if (current?.registrationSeen) {
          current.registeredElsewhere = data.streamId;
          // A discardable registration may still fail and roll back via `run-discarded`;
          // keep the parked run's lease renewal alive until it genuinely loses the lease
          // (renewal self-stops when another owner takes the key). Non-discardable
          // registrations have already transferred the lease before publishing.
          if (!data.discardable) {
            this.#stopLeaseRenewal(resolvedPubSub, data.runId);
          }
        }
        // Queued work held here behind the run waits for this execution now. (#30190, #32093)
        if (state.activeThreadRunIds.get(key) === data.runId) {
          this.#requestParkedRunReleaseElsewhere(state, resolvedPubSub, key, { executionChanged: true });
        }
        if (lost?.runId === data.runId && lost.registrationSeen) {
          state.lostRunsByThread.delete(key);
          this.#handOffQueuedSignals(state, resolvedPubSub, key, data.runId, lost.streamId);
        }
      } else if (data?.type === 'run-aborted' || data?.type === 'run-discarded') {
        // A superseding run that parks and is then aborted, or whose
        // registration is rolled back, never publishes a completion.
        this.#releaseRunSupersededBy(state, resolvedPubSub, key, subscription, data.runId);
        if (data.type === 'run-aborted') {
          this.#retireRunEndedElsewhere(state, resolvedPubSub, key, data.runId, data.streamId, { terminalSeen: true });
        } else if (data.type === 'run-discarded') {
          const current = state.threadRunsById.get(data.runId);
          if (current && data.streamId !== undefined && current.registeredElsewhere === data.streamId) {
            current.registeredElsewhere = undefined;
          }
        }
        // A discarded run never starts, so it admits nothing. Upstream: a stopped run still admits until its stream
        // ends and then completes. Fork (PF-11637 sync): a stopped run publishes no completion; its `run-aborted`
        // comes once its stream has ended (see the observer), so it admits nothing after it.
        // A discard can roll back an older registration of a run that still lives under a newer one, which may have
        // admitted the forward already; while the lease still names the run (or can't be read), keep holding.
        if (
          (data.type === 'run-aborted' ||
            !(
              state.forwardedIdleLeaseChecks.has(key) &&
              (await this.#leaseMayStillName(resolvedPubSub, key, data.runId))
            )) &&
          this.#requeueUnadmittedForwards(state, key, data.runId)
        ) {
          await this.#drainPendingIdleSignals(state, resolvedPubSub, key, data.runId);
        }
      } else if (data?.type === 'run-completed' || data?.type === 'run-failed') {
        this.#releaseRunSupersededBy(state, resolvedPubSub, key, subscription, data.runId);
        // A shutdown hand-back ends that stream, not the run: recovery continues it, and a tool call the hand-back
        // stopped waiting for may still run. The record keeps routing to the run, and forwards to it stay held until
        // they are admitted, the run ends, or the lease check finds the lease gone. (#30190)
        if (
          data.type === 'run-completed' &&
          data.status === 'interrupted' &&
          state.threadRunsById.get(data.runId)?.registeredElsewhere === data.streamId
        ) {
          return;
        }
        this.#retireRunEndedElsewhere(state, resolvedPubSub, key, data.runId, data.streamId, { terminalSeen: true });
        // The process that ended a produced run ends its stream while this process may still read it. Its queued
        // work starts when the local record ends, from the local completion handler, as for a relayed run.
        if (data.type === 'run-completed' && this.#isLiveLocalProducedStream(state, data.streamId)) return;
        const lostStreamId = subscription.successorRunIds.get(data.runId);
        // The lost segment ended but the run goes on elsewhere: its forwards stay held so its admission settles them.
        if (lostStreamId !== undefined && data.streamId === lostStreamId) return;
        // A superseded end hands the run to another execution this runtime never registered, so it has no successor
        // id for it. The lease check requeues the forwards if that execution never admits them; without a lease
        // check (no lease provider) requeue now.
        if (
          lostStreamId === undefined &&
          data.type === 'run-completed' &&
          data.superseded &&
          state.forwardedIdleLeaseChecks.has(key)
        ) {
          return;
        }
        const requeued = this.#requeueUnadmittedForwards(state, key, data.runId);
        if (lostStreamId === undefined) {
          // Like a remote completion drain, start once the ended run no longer holds the lease.
          if (requeued) await this.#drainPendingIdleSignalsAfterRun(state, resolvedPubSub, key, data.runId);
          return;
        }
        subscription.successorRunIds.delete(data.runId);
        // Fork: the successor holds the thread lease under its own owner token (upstream shares
        // the raw runId), so this process cannot take it over at the terminal; wait for it to be
        // released before draining. Never awaited: this runs inside a thread-topic delivery.
        void this.#waitForSuccessorLeaseRelease(resolvedPubSub, key, data.runId)
          .then(async () => {
            // Fork: the drain reports 'started' | 'none' | 'unresolved'; only 'none' lets idle work start.
            if ((await this.#drainPendingContinuations(state, resolvedPubSub, key, data.runId)) !== 'none') return;
            await this.#drainPendingIdleSignals(state, resolvedPubSub, key, data.runId);
          })
          .catch(() => {});
      }
    };
    const onEvent: EventCallback = (event, ack) => {
      const type = (event.data as AgentThreadStreamRuntimeEvent | undefined)?.type;
      const awaitingForwards = state.forwardedIdleSignalsByThread.has(key);
      if (
        type !== 'signal-enqueued' &&
        type !== 'queued-input-waiting' &&
        type !== 'parked-run-released' &&
        type !== 'signals-cancelled' &&
        type !== 'run-abort-requested' &&
        type !== 'run-registered' &&
        !(
          type === 'user-message-admitted' ||
          type === 'signal-admitted' ||
          (type === 'user-message-presentation' && (awaitingForwards || this.#hasPendingThreadWork(state, key)))
        ) &&
        !(
          (type === 'run-completed' || type === 'run-failed') &&
          // While a local run is active, its superseding runs are looked up in
          // handleEvent: their registration may still be queued behind `tail`.
          (awaitingForwards ||
            subscription.successorRunIds.has((event.data as { runId: string }).runId) ||
            this.#localActiveRunId(state, key) !== undefined)
        ) &&
        !((type === 'run-aborted' || type === 'run-discarded') && this.#localActiveRunId(state, key) !== undefined) &&
        !((type === 'run-aborted' || type === 'run-discarded') && awaitingForwards)
      )
        return ack?.();
      // Finish acknowledging the delivery before an empty queue can release its listener.
      subscription.references++;
      const handled = tail.then(() => handleEvent(event));
      tail = handled.then(
        () => {},
        () => {},
      );
      return handled
        .then(result => (result ? result.settled.then(() => ack?.()) : ack?.()))
        .finally(() => {
          subscription.references--;
          this.#releaseUnusedThreadControlSubscription(state, key);
        });
    };
    const subscription: ThreadControlSubscription = {
      ready: Promise.resolve(),
      references: 0,
      observers: 0,
      ownedRunIds,
      admittedSignalIds: new Set(),
      observedAdmissions: new Map(),
      liveAdmittedSignalIds: new Set(),
      parkedAdmittedSignalIds: new Set(),
      cancelledSignalIds: new Set(),
      successorRunIds: new Map(),
      supersedingRunIds: new Map(),
      unsubscribe: () => {
        active = false;
        void subscription.ready.then(() => resolvedPubSub.unsubscribe(topic, onEvent)).catch(() => {});
      },
    };
    state.threadControlSubscriptions.set(key, subscription);
    subscription.ready = resolvedPubSub.subscribe(topic, onEvent).catch(error => {
      if (state.threadControlSubscriptions.get(key) === subscription) state.threadControlSubscriptions.delete(key);
      active = false;
      void resolvedPubSub.unsubscribe(topic, onEvent).catch(() => {});
      throw error;
    });
    // Synchronous queue APIs install immediately; their async execution/acceptance paths await readiness.
    void subscription.ready.catch(() => {});
    return subscription;
  }

  #releaseUnusedThreadControlSubscription(state: AgentThreadRuntimeState, key: string) {
    const subscription = state.threadControlSubscriptions.get(key);
    if (
      !subscription ||
      subscription.references > subscription.observers ||
      this.#hasPendingThreadWork(state, key) ||
      state.forwardedIdleSignalsByThread.has(key) ||
      state.drainingPendingSignalsByThread.has(key) ||
      state.drainingIdleSignalsByThread.has(key) ||
      state.foreignWinnerHandoffsByThread.has(key) ||
      state.recentlyEndedStoredRunTimers.has(key) ||
      [...state.threadKeysByRunId.values()].includes(key) ||
      [...state.preparedRunsById.values()].some(run => run.threadKey === key)
    )
      return;
    subscription.ownedRunIds.clear();
    subscription.admittedSignalIds.clear();
    subscription.observedAdmissions.clear();
    subscription.liveAdmittedSignalIds.clear();
    subscription.parkedAdmittedSignalIds.clear();
    subscription.cancelledSignalIds.clear();
    state.locallyQueuedSignalIdsByThread.delete(key);
    state.startedSignalIdsByThread.delete(key);
    if (subscription.observers) return;
    state.threadControlSubscriptions.delete(key);
    subscription.unsubscribe();
  }

  #getState(pubsub?: PubSub): AgentThreadRuntimeState {
    const resolvedPubSub = this.#getPubSub(pubsub);
    let state = this.#statesByPubSub.get(resolvedPubSub);
    if (!state) {
      state = createRuntimeState();
      this.#statesByPubSub.set(resolvedPubSub, state);
    }
    return state;
  }

  #registerThreadRegistrationListener(pubsub: PubSub, key: string, listener: ThreadRegistrationListener): () => void {
    let listenersByKey = this.#threadRegistrationListenersByPubSub.get(pubsub);
    if (!listenersByKey) {
      listenersByKey = new Map();
      this.#threadRegistrationListenersByPubSub.set(pubsub, listenersByKey);
    }
    let listeners = listenersByKey.get(key);
    if (!listeners) {
      listeners = new Set();
      listenersByKey.set(key, listeners);
    }
    listeners.add(listener);

    return () => {
      const currentByKey = this.#threadRegistrationListenersByPubSub.get(pubsub);
      const current = currentByKey?.get(key);
      if (!current?.delete(listener)) return;
      if (current.size === 0) currentByKey?.delete(key);
      if (currentByKey?.size === 0) this.#threadRegistrationListenersByPubSub.delete(pubsub);
    };
  }

  #queuedMessageCount(
    state: AgentThreadRuntimeState,
    scope: SubscribeAgentThreadEventsOptions & { agent: Agent<any, any, any, any> },
  ): number {
    const key = this.#threadKey(scope.resourceId, scope.threadId);
    const matches = (pending: PendingIdleSignal<any> | undefined) =>
      pending !== undefined &&
      !pending.cancelled &&
      (scope.queueOwnerId === undefined ||
        (pending.agent === scope.agent && pending.queueOwnerId === scope.queueOwnerId));
    let forwarded = 0;
    for (const entry of state.forwardedIdleSignalsByThread.get(key)?.values() ?? []) {
      if (matches(entry.pendingIdle)) forwarded++;
    }
    return (
      (state.pendingIdleSignalsByThread.get(key)?.filter(matches).length ?? 0) +
      (matches(state.drainingIdleSignalsByThread.get(key)) ? 1 : 0) +
      forwarded
    );
  }

  /** The thread's active run, when it is one this runtime is running. */
  /**
   * Whether `streamId` is a produced stream this process registered and still reads. Its end comes from the process
   * that ended the run, possibly before this process read the rest of it, so process-wide thread state (the active
   * run, the suspension, queued work) waits for the local record to end.
   */
  #isLiveLocalProducedStream(state: AgentThreadRuntimeState, streamId: string | undefined): boolean {
    if (streamId === undefined) return false;
    const record = state.threadRunsByStreamId.get(streamId);
    return record?.produced === true && record.lifecycle !== 'completed';
  }

  #localActiveRunId(state: AgentThreadRuntimeState, key: string): string | undefined {
    const runId = state.activeThreadRunIds.get(key);
    return runId !== undefined && state.threadKeysByRunId.get(runId) === key && state.threadRunsById.has(runId)
      ? runId
      : undefined;
  }

  #notifyThreadEvents(state: AgentThreadRuntimeState): void {
    for (const registration of [...state.threadEventListeners]) {
      const count = this.#queuedMessageCount(state, registration);
      if (count === registration.lastCount) continue;
      registration.lastCount = count;
      try {
        registration.listener({ type: 'queue-count-changed', count });
      } catch {
        // One listener that throws must not break notification for the rest.
      }
    }
    for (const key of state.threadControlSubscriptions.keys()) this.#releaseUnusedThreadControlSubscription(state, key);
  }

  /**
   * A `runId` target that also names a `resourceId` must name the run's own resource. Without this, the signal
   * would be created for the caller's resource and delivered into another resource's run. Core cannot know who the
   * caller is: a target naming only a `runId` is trusted, so callers exposing `runId` targets to untrusted input
   * must pass the caller's `resourceId` or check ownership with `getThreadRunTarget()` first.
   */
  #assertRunTargetOwner(state: AgentThreadRuntimeState, target: { runId?: string; resourceId?: string }): void {
    if (!target.runId || !target.resourceId) return;
    const owner = state.threadRunsById.get(target.runId)?.resourceId;
    if (owner && owner !== target.resourceId) {
      throw new Error(`Agent run ${target.runId} belongs to a different resource`);
    }
  }

  #threadKey(resourceId: string | undefined, threadId: string): string {
    return agentThreadStreamKey(resourceId, threadId);
  }

  #parseThreadKey(key: string): { resourceId?: string; threadId: string } {
    const separator = key.indexOf(AGENT_THREAD_KEY_SEPARATOR);
    const resourceId = key.slice(0, separator);
    return { resourceId: resourceId || undefined, threadId: key.slice(separator + AGENT_THREAD_KEY_SEPARATOR.length) };
  }

  #threadIdFromKey(key: string): string {
    return key.slice(key.indexOf(AGENT_THREAD_KEY_SEPARATOR) + AGENT_THREAD_KEY_SEPARATOR.length);
  }

  #findUniqueActiveThreadRunByThreadId(
    state: AgentThreadRuntimeState,
    threadId: string,
  ): { key: string; runId: string } | undefined {
    let match: { key: string; runId: string } | undefined;
    for (const [candidateKey, candidateRunId] of state.activeThreadRunIds.entries()) {
      if (this.#threadIdFromKey(candidateKey) !== threadId || state.abortedRunIds.has(candidateRunId)) continue;
      if (match && match.runId !== candidateRunId) {
        throw new Error('resourceId is required when multiple active agent runs match signal target');
      }
      match = { key: candidateKey, runId: candidateRunId };
    }
    return match;
  }

  #threadTopic(key: string): string {
    return agentThreadStreamTopicForKey(key);
  }

  /**
   * The identity of a logical cross-agent idle message: the target agent and
   * thread plus the sender's peer id and message id. These are the
   * `(targetAgentId, targetResourceId, targetThreadId, sourcePeerId, messageId)`
   * tuple a retrying sender preserves. Returns undefined for signals that carry
   * no message identity (for example a plain `sendSignal`), which are never
   * deduplicated — unlike the transport `requestId`, which the sender regenerates.
   */
  #idleMessageIdentity(
    agentId: string,
    key: string,
    signal: CreatedAgentSignal,
    streamOptions?: unknown,
  ): string | undefined {
    // PF-5928 option A: fork-lineage signals bypass the upstream ledger for reads and writes.
    // This is the single source of the ledger key, so every read/write site inherits it.
    if (forkSignalLineage(signal, streamOptions) !== 'none') return undefined;
    const messageId = signal.attributes?.messageId;
    const sourcePeerId = signal.attributes?.sourcePeerId;
    if (typeof messageId !== 'string' || messageId === '') return undefined;
    if (typeof sourcePeerId !== 'string' || sourcePeerId === '') return undefined;
    return [agentId, key, sourcePeerId, messageId].map(part => encodeURIComponent(part)).join(':');
  }

  /**
   * Marks an accepted logical message as cancelled so a sender retrying it is
   * told the original outcome instead of waiting on a run that will never start.
   */
  #markIdleMessageCancelled(state: AgentThreadRuntimeState, key: string, pending: PendingIdleSignal<any>): void {
    const identity = this.#idleMessageIdentity(pending.agent.id, key, pending.signal, pending.streamOptions);
    if (identity) this.#markAcceptedMessageCancelled(state, identity, pending.runId);
  }

  #markAcceptedMessageCancelled(state: AgentThreadRuntimeState, identity: string, runId: string): void {
    const acceptedMessage = state.acceptedIdleMessagesByIdentity.get(identity);
    if (!acceptedMessage || acceptedMessage.runId !== runId) return;
    state.acceptedIdleMessagesByIdentity.set(identity, { runId, terminalReason: CANCELLED_BEFORE_RUN });
  }

  /**
   * The accepted identity stops a retry from running the same turn twice. A run
   * that failed before any model step finished ran no turn, so let a retry of
   * the message start a new run instead of being answered with this one.
   */
  #releaseIdentityIfRunFailsBeforeModelStep(
    state: AgentThreadRuntimeState,
    identity: string,
    runId: string,
    output: MastraModelOutput<any>,
  ): void {
    if (typeof output._waitUntilFinished !== 'function') return;
    void output
      ._waitUntilFinished()
      .then(() => {
        if (output.status !== 'failed' || output._hasFinishedModelStep() || output._hasStartedToolCall?.()) return;
        const acceptedMessage = state.acceptedIdleMessagesByIdentity.get(identity);
        if (acceptedMessage?.runId === runId && !acceptedMessage.admission) {
          state.acceptedIdleMessagesByIdentity.delete(identity);
        }
      })
      .catch(() => {});
  }

  /**
   * PF-11783: the same release for the fork's payload ledger, which answers a retry
   * by signal id. A run that failed before any model step finished or any tool call
   * started ran no irreversible work, so a later send under that id (a notification
   * the store put back to `pending`, with new delivery metadata) starts a run
   * instead of being refused. A signal with a logical message id keeps its record:
   * its sender owns that retry decision.
   */
  #forgetAdmissionIfRunFailsBeforeModelStep(
    state: AgentThreadRuntimeState,
    key: string,
    runId: string,
    signal: CreatedAgentSignal,
    output: MastraModelOutput<any>,
    streamOptions?: unknown,
  ): void {
    if (typeof output._waitUntilFinished !== 'function') return;
    if (forkSignalLineage(signal, streamOptions) !== 'none') return;
    void output
      ._waitUntilFinished()
      .then(() => {
        if (output.status !== 'failed' || output._hasFinishedModelStep() || output._hasStartedToolCall?.()) return;
        this.#forgetSignalAdmission(state, key, runId, signal);
        this.#forgetCallerSignalsForRun(state, runId);
      })
      .catch(() => {});
  }

  #isApprovalSuspendedRun(state: AgentThreadRuntimeState, runId: string) {
    return state.approvalSuspendedRunIds.has(runId);
  }

  #isSuspendedRun(state: AgentThreadRuntimeState, runId: string) {
    return state.suspendedRunIds.has(runId) || this.#isApprovalSuspendedRun(state, runId);
  }

  #candidateRunWorkflowNames(agent: Agent<any, any, any, any>): string[] {
    const workflowNames = new Set([AGENTIC_LOOP_WORKFLOW_ID, DurableStepIds.AGENTIC_LOOP]);
    const advertisedLoopWorkflowName = (agent as Partial<Pick<DurableAgentLike, 'durableLoopWorkflowName'>>)
      .durableLoopWorkflowName;
    if (typeof advertisedLoopWorkflowName === 'string') workflowNames.add(advertisedLoopWorkflowName);
    return [...workflowNames];
  }

  /**
   * Reads the persisted state of an agent run from the regular or durable agent
   * loop row, including the namespaced loop name a durable engine advertises
   * (e.g. Inngest). Returns 'missing' when storage was read but holds no row for the
   * run (both loops delete the row once a run finishes), and undefined when the
   * agent has no storage or the read fails, so callers keep the event-derived view.
   */
  async #readStoredRunStatus(
    agent: Agent<any, any, any, any>,
    runId: string,
    abortSignal?: AbortSignal,
  ): Promise<WorkflowRunStatus | 'missing' | undefined> {
    try {
      const read = async (): Promise<WorkflowRunStatus | 'missing' | undefined> => {
        const workflowsStore = await agent.getMastraInstance?.()?.getStorage?.()?.getStore('workflows');
        if (!workflowsStore) return undefined;
        // Status only: the full run would pull a multi-megabyte snapshot into memory.
        for (const workflowName of this.#candidateRunWorkflowNames(agent)) {
          const status = await workflowsStore.loadWorkflowRunStatus({ runId, workflowName });
          if (typeof status === 'string') return status;
        }
        return 'missing';
      };
      return await this.#awaitLeaseRead(read, abortSignal, undefined);
    } catch {
      if (abortSignal?.aborted) throw this.#abortError(abortSignal);
      return undefined;
    }
  }

  /**
   * Returns all candidate workflow names whose persisted row for `runId` has status `'suspended'`,
   * failing closed (`'not-suspended'`) if any candidate row has a non-suspended status.
   */
  async #readSuspendedRunWorkflowNames(
    agent: Agent<any, any, any, any>,
    runId: string,
    abortSignal?: AbortSignal,
  ): Promise<string[] | 'missing' | 'not-suspended' | undefined> {
    try {
      const read = async (): Promise<string[] | 'missing' | 'not-suspended' | undefined> => {
        const workflowsStore = await agent.getMastraInstance?.()?.getStorage?.()?.getStore('workflows');
        if (!workflowsStore) return undefined;
        const suspendedWorkflows: string[] = [];
        let sawAny = false;
        for (const workflowName of this.#candidateRunWorkflowNames(agent)) {
          const status = await workflowsStore.loadWorkflowRunStatus({ runId, workflowName });
          if (typeof status !== 'string') continue;
          sawAny = true;
          if (status !== 'suspended') return 'not-suspended';
          suspendedWorkflows.push(workflowName);
        }
        return sawAny ? suspendedWorkflows : 'missing';
      };
      return await this.#awaitLeaseRead(read, abortSignal, undefined);
    } catch {
      if (abortSignal?.aborted) throw this.#abortError(abortSignal);
      return undefined;
    }
  }

  /**
   * Verifies that every workflow row in `workflowNames` for `runId` is still suspended
   * and explicitly owned by `agent.id`. Binding verification to the exact workflow row(s)
   * that supplied the suspended status prevents mixing an unidentified plain row with an
   * unrelated durable row under the same public id. Fails closed on missing or ambiguous identity.
   */
  async #verifySuspendedWorkflowRowsOwnedByAgent(
    agent: Agent<any, any, any, any>,
    runId: string,
    workflowNames: string[],
    abortSignal?: AbortSignal,
  ): Promise<boolean> {
    if (workflowNames.length === 0) return false;
    try {
      const read = async (): Promise<boolean> => {
        const workflowsStore = await agent.getMastraInstance?.()?.getStorage?.()?.getStore('workflows');
        if (!workflowsStore?.getWorkflowRunById) return false;
        for (const workflowName of workflowNames) {
          const persisted = await workflowsStore.getWorkflowRunById({ runId, workflowName });
          if (!persisted?.snapshot) return false;
          const snapshot = typeof persisted.snapshot === 'string' ? JSON.parse(persisted.snapshot) : persisted.snapshot;
          if (snapshot && typeof snapshot === 'object' && 'status' in snapshot && snapshot.status !== 'suspended') {
            return false;
          }
          const durableInput = getDurableWorkflowInput(snapshot);
          const rowAgentId =
            typeof durableInput?.agentId === 'string' ? durableInput.agentId : getSnapshotAgentId(snapshot);
          if (rowAgentId !== agent.id) return false;
        }
        return true;
      };
      return (await this.#awaitLeaseRead(read, abortSignal, false)) === true;
    } catch {
      if (abortSignal?.aborted) throw this.#abortError(abortSignal);
      return false;
    }
  }

  #isThreadBlockingRun(state: AgentThreadRuntimeState, record: AgentThreadRunRecord<any>) {
    return (
      record.output.status === 'running' ||
      record.output.status === 'suspended' ||
      record.lifecycle === 'suspending' ||
      record.lifecycle === 'suspended' ||
      !!record.suspensions?.size ||
      this.#isSuspendedRun(state, record.runId)
    );
  }

  #isActivelyRunning(record: AgentThreadRunRecord<any>) {
    // Activity is derived from the current execution segment and the record lifecycle only.
    // Pending sibling suspensions legitimately coexist with an actively running resumed
    // segment (partial resume), so suspension bookkeeping must not make the run look idle.
    return (record.currentSegmentOutput ?? record.output).status === 'running' && record.lifecycle === 'running';
  }

  #serializeSignal(signal: CreatedAgentSignal): SerializableAgentSignal {
    return signal;
  }

  #nextStreamIdentity(state: AgentThreadRuntimeState, runId: string) {
    const streamSeq = (state.streamSeqByRunId.get(runId) ?? 0) + 1;
    state.streamSeqByRunId.set(runId, streamSeq);
    return { streamId: globalThis.crypto.randomUUID(), streamSeq };
  }

  #markRunSuspending(
    state: AgentThreadRuntimeState,
    runId: string,
    streamId: string,
    suspension: AgentThreadRunSuspension,
  ) {
    state.suspendedRunIds.add(runId);
    const suspensions = state.suspensionMetadataByRunId.get(runId) ?? new Map();
    suspensions.set(suspension.toolCallId, suspension);
    state.suspensionMetadataByRunId.set(runId, suspensions);
    const record = state.threadRunsByStreamId.get(streamId) ?? state.threadRunsById.get(runId);
    if (record) {
      record.lifecycle = 'suspending';
      record.suspensions = suspensions;
    }
    if (suspension.kind === 'approval') {
      state.approvalSuspendedRunIds.add(runId);
    }
  }

  #clearSuspendedRun(state: AgentThreadRuntimeState, runId: string) {
    state.suspendedRunIds.delete(runId);
    state.suspensionMetadataByRunId.delete(runId);
    state.approvalSuspendedRunIds.delete(runId);
    const record = state.threadRunsById.get(runId);
    if (record) {
      record.suspensions = undefined;
    }
  }

  #clearSuspendedToolCall(state: AgentThreadRuntimeState, runId: string, toolCallId: string) {
    const suspensions = state.suspensionMetadataByRunId.get(runId);
    suspensions?.delete(toolCallId);

    if (suspensions?.size) {
      if (![...suspensions.values()].some(suspension => suspension.kind === 'approval')) {
        state.approvalSuspendedRunIds.delete(runId);
      }
      return;
    }

    this.#clearSuspendedRun(state, runId);
  }

  #generateSignalMessageId(
    agent: Agent<any, any, any, any>,
    target: { threadId?: string; resourceId?: string },
  ): string {
    return (
      agent.getMastraInstance?.()?.generateId({
        idType: 'message',
        source: 'agent',
        entityId: agent.id,
        threadId: target.threadId,
        resourceId: target.resourceId,
      }) ?? globalThis.crypto.randomUUID()
    );
  }

  #createMessageSignalInput(message: AgentMessageInput): AgentSignal {
    const normalizedMessage = typeof message === 'string' || Array.isArray(message) ? { contents: message } : message;
    return {
      ...normalizedMessage,
      type: 'user',
      tagName: 'user',
    };
  }

  getThreadState(options: { resourceId?: string; threadId: string }, pubsub?: PubSub): AgentThreadState {
    const state = this.#getState(pubsub);
    const key = this.#threadKey(options.resourceId, options.threadId);
    const activeRunId = state.activeThreadRunIds.get(key);
    if (!activeRunId) return 'idle';

    const activeRecord = state.threadRunsById.get(activeRunId);
    if (activeRecord && !this.#isThreadBlockingRun(state, activeRecord)) {
      state.activeThreadRunIds.delete(key);
      return 'idle';
    }

    return 'active';
  }

  async claimThreadOwnership<OUTPUT = unknown>(
    agent: Agent<any, any, any, any>,
    options: {
      resourceId: string;
      threadId: string;
      streamOptions?: ClaimedThreadOwnerStreamOptions;
      peer?: false | AgentClaimThreadPeerOptions;
      yieldOwnership?: () => boolean;
      onOwnershipYielded?: () => void;
      onOwnershipLost?: () => void;
    },
    pubsub?: PubSub,
  ): Promise<{ claimed: boolean; unsubscribe: () => void }> {
    const resolvedPubSub = this.#getPubSub(pubsub);
    const state = this.#getState(resolvedPubSub);
    const key = this.#threadKey(options.resourceId, options.threadId);
    const topic = this.#threadTopic(key);
    const sourceId = this.#getSourceId();
    const initialLocalClaim = state.claimedThreadOwners.get(key);
    const claimLeaseKey = `${AGENT_THREAD_CLAIM_LEASE_PREFIX}${key}`;
    const { provider: leaseProvider, isFallback: isLeaseFallback } = this.#resolveLeaseProvider(resolvedPubSub);

    if (isLeaseFallback) {
      if (!initialLocalClaim) {
        const remoteOwnerSourceId = await this.#findClaimedThreadOwner(resolvedPubSub, key, {
          includeLocal: false,
          intent: 'claim',
        });
        if (remoteOwnerSourceId) {
          return { claimed: false, unsubscribe: () => {} };
        }
      }
    } else {
      let lease = await leaseProvider.acquireLease(claimLeaseKey, sourceId, AGENT_THREAD_LEASE_TTL_MS);
      if (!lease.acquired) {
        await this.#findClaimedThreadOwner(resolvedPubSub, key, {
          includeLocal: false,
          intent: 'claim',
          targetSourceId: lease.owner,
        });
        lease = await leaseProvider.acquireLease(claimLeaseKey, sourceId, AGENT_THREAD_LEASE_TTL_MS);
      }
      if (!lease.acquired) {
        return { claimed: false, unsubscribe: () => {} };
      }
    }

    const peerOptions = options.peer === false ? undefined : (options.peer ?? {});
    const peerAgentId = peerOptions?.agentId ?? agent.id;
    const peer: AdvertisedThreadPeer | undefined = peerOptions
      ? {
          id: peerOptions.id ?? createThreadPeerId(peerAgentId, options.resourceId, options.threadId),
          agentId: peerAgentId,
          resourceId: options.resourceId,
          threadId: options.threadId,
          ...(peerOptions.label ? { label: peerOptions.label } : {}),
          ...(peerOptions.title ? { title: peerOptions.title } : {}),
          ...(peerOptions.metadata ? { metadata: peerOptions.metadata } : {}),
          sourceId,
          unsubscribe: () => {},
        }
      : undefined;

    let active = false;

    const onEvent: EventCallback = async (event, ack) => {
      if (!active) {
        await ack?.();
        return;
      }
      const data = event.data as AgentThreadStreamRuntimeEvent | undefined;
      if (data?.type !== 'idle-signal-enqueued' || data.sourceId === sourceId || data.targetSourceId !== sourceId) {
        await ack?.();
        return;
      }
      // The caller's deadline, normalized for a legacy sender (a rolling-deploy
      // peer on an older core) that published a relative `timeoutMs` instead of
      // an absolute `expiresAt`. Deriving at receipt is exactly what that
      // sender expected; without a deadline at all the checks degrade to the
      // previous always-respond behavior.
      const expiresAt =
        data.expiresAt ?? (data.timeoutMs === undefined ? Number.POSITIVE_INFINITY : Date.now() + data.timeoutMs);
      // The caller already timed out on this request (it arrived via backlog
      // replay or redelivery). Starting a run now would duplicate work the
      // caller reported as failed, and the reply would recreate its released
      // reply stream. Returning still acks: a stale request must not redeliver.
      if (isStaleRequest(expiresAt)) {
        await ack?.();
        return;
      }
      const owner = state.claimedThreadOwners.get(key);
      if (!owner) {
        await ack?.();
        return;
      }

      const handled = state.handledIdleSignals.get(data.requestId);
      if (handled) {
        // Backends deliver at least once. This handler starts a run or queues the
        // signal onto one, and neither is idempotent, so the repeat must not touch
        // the signal again. What it still owes the caller is the reply: without
        // it the caller waits out its acceptance timeout and reports that no
        // owner accepted, when a run is in fact already in flight.
        if (handled.reply && !handled.replyPublished) {
          const reply = handled.reply;
          await resolvedPubSub.publish(handled.replyTopic, {
            type: reply.type,
            runId: reply.runId,
            data: reply,
          });
          handled.replyPublished = true;
        }
        await ack?.();
        return;
      }
      const handledSignal: HandledIdleSignal = { replyTopic: data.replyTopic, replyPublished: false };
      state.handledIdleSignals.set(data.requestId, handledSignal);

      let replyAttempted = false;
      const reply = async (response: AgentThreadIdleSignalAcceptanceEvent) => {
        if (replyAttempted) return;
        replyAttempted = true;
        // Record the reply before the publish settles, so a repeat can re-send the
        // same answer if this attempt never lands. A duplicate reply is harmless:
        // the caller settles on the first one it sees.
        handledSignal.reply = response;
        await resolvedPubSub.publish(handledSignal.replyTopic, {
          type: response.type,
          runId: response.runId,
          data: response,
        });
        handledSignal.replyPublished = true;
      };

      try {
        const accepted = await this.#startClaimedIdleRun(
          state,
          resolvedPubSub,
          key,
          owner,
          data.runId,
          createSignal(data.signal),
          // The caller's deadline translated onto this process's clock. The
          // deadline crossed machines, so the strict `Date.now() >= expiresAt`
          // checks inside #startClaimedIdleRun would reject live requests
          // whenever this clock runs ahead of the caller's; the same skew
          // grace `isStaleRequest` applies covers that. The cap keeps a
          // request that arrived late (but inside the grace) or a slow local
          // clock from granting more than one fresh acceptance window —
          // deriving an uncapped fresh window at receive time is exactly the
          // bug that let arbitrarily old replayed requests start runs.
          Math.min(
            expiresAt + AGENT_REQUEST_EXPIRY_SKEW_GRACE_MS,
            Date.now() + AGENT_THREAD_OWNER_ACCEPTANCE_TIMEOUT_MS,
          ),
          () => active && state.claimedThreadOwners.get(key)?.unsubscribe === unsubscribe,
          // Fork: no finishing run to hand the lease over from, and no caller stream options cross processes.
          undefined,
          undefined,
          // PF-6761 (PF-6640 sync): a remote claimed-owner wake queues as its own run under its
          // pre-assigned runId (the id the sender already returned), so the owner ignores the
          // sender's #28298 `joinActiveRun` request and never joins a run in flight or reserved.
          true,
          undefined,

          undefined,
          data.requestContextEntries,
          data.expireWithRun === true,
        );
        if (!active || state.claimedThreadOwners.get(key)?.unsubscribe !== unsubscribe) {
          await ack?.();
          return;
        }
        if (!accepted) {
          await reply({
            type: 'idle-signal-rejected',
            requestId: data.requestId,
            runId: data.runId,
            sourceId,
            error: `Claimed thread owner could not acquire the execution lease for ${describeThreadKey(key)}`,
            preAdmission: true,
          });
        } else if (accepted.error) {
          await reply({
            type: 'idle-signal-rejected',
            requestId: data.requestId,
            runId: accepted.runId,
            sourceId,
            error: accepted.error,
            ...(accepted.preAdmission ? { preAdmission: true } : {}),
          });
        } else {
          await reply({
            type: 'idle-signal-accepted',
            requestId: data.requestId,
            runId: accepted.runId,
            sourceId,
          });
        }
      } catch (error) {
        if (!active || state.claimedThreadOwners.get(key)?.unsubscribe !== unsubscribe) {
          await ack?.();
          return;
        }
        if (replyAttempted) {
          // The reply never reached the backend, so the caller cannot learn the
          // signal was accepted. Leave the delivery unacked: the backend
          // redelivers, and the repeat re-sends the remembered reply instead of
          // acting on the signal again.
          throw error;
        }
        await reply({
          type: 'idle-signal-rejected',
          requestId: data.requestId,
          runId: data.runId,
          sourceId,
          error: getErrorFromUnknown(error).message,
          ...(error instanceof ClaimedOwnerPreAdmissionError ? { preAdmission: true } : {}),
        });
      }
      await ack?.();
    };

    // Both discovery handlers await their reply before returning, so the request is only
    // acked once the reply publish has settled. Acking first would let a failed publish lose
    // the request — the backend sees it as handled and cannot redeliver, leaving the caller's
    // `#deliverAfterClaimedOwnerDiscovery` to throw with no response. Awaiting keeps the ack
    // behind the publish and lets a rejection reach the nack path, matching `onEvent`.
    const onOwnerDiscovery: EventCallback = withAck(async event => {
      if (!active) return;
      const data = event.data as AgentThreadOwnerDiscoveryEvent | undefined;
      if (
        data?.type !== 'thread-owner-request' ||
        data.key !== key ||
        data.sourceId === sourceId ||
        (data.targetSourceId !== undefined && data.targetSourceId !== sourceId)
      ) {
        return;
      }
      // A stale request's caller has timed out and released its reply topic;
      // replying would recreate the stream on persistent backends. Fan-out
      // groups anchor at the stream start, so a fresh claimant replays the
      // whole discovery backlog — without this guard it would answer every
      // request ever retained.
      if (isStaleRequest(data.expiresAt)) return;
      // Yield-on-demand: a requester that wants to own this thread asks first.
      // Lease-backed transports hand the claim over atomically before this
      // owner unsubscribes. Lease-less transports preserve the legacy silent
      // release, allowing the requester's discovery to settle without an owner.
      const requesterStillWaiting = data.expiresAt === undefined || Date.now() < data.expiresAt;
      if (data.intent === 'claim' && requesterStillWaiting && options.yieldOwnership?.()) {
        if (!isLeaseFallback) {
          const transferred = await leaseProvider.transferLease(
            claimLeaseKey,
            sourceId,
            data.sourceId,
            AGENT_THREAD_LEASE_TTL_MS,
          );
          if (!transferred) return;
          unsubscribe();
          options.onOwnershipYielded?.();
          await resolvedPubSub.publish(data.replyTopic, {
            type: 'thread-owner-response',
            runId: data.requestId,
            data: { type: 'thread-owner-response', key, requestId: data.requestId, sourceId },
          });
          return;
        }
        unsubscribe();
        options.onOwnershipYielded?.();
        return;
      }
      await resolvedPubSub.publish(data.replyTopic, {
        type: 'thread-owner-response',
        runId: data.requestId,
        data: { type: 'thread-owner-response', key, requestId: data.requestId, sourceId },
      });
    });

    const onPeerDiscovery: EventCallback = withAck(async event => {
      if (!active || !peer) return;
      const data = event.data as AgentThreadPeerDiscoveryEvent | undefined;
      if (data?.type !== 'thread-peer-request' || data.sourceId === sourceId) return;
      if (isStaleRequest(data.expiresAt)) return; // see onOwnerDiscovery
      await resolvedPubSub.publish(data.replyTopic, {
        type: 'thread-peer-response',
        runId: data.requestId,
        data: { type: 'thread-peer-response', requestId: data.requestId, peer: toPublicThreadPeer(peer), sourceId },
      });
    });

    let threadSubscribed = false;
    let ownerDiscoverySubscribed = false;
    let peerDiscoverySubscribed = false;
    try {
      await resolvedPubSub.subscribe(topic, onEvent);
      threadSubscribed = true;
      await resolvedPubSub.subscribe(AGENT_THREAD_OWNER_DISCOVERY_TOPIC, onOwnerDiscovery);
      ownerDiscoverySubscribed = true;
      if (peer) {
        await resolvedPubSub.subscribe(AGENT_THREAD_PEER_DISCOVERY_TOPIC, onPeerDiscovery);
        peerDiscoverySubscribed = true;
      }
    } catch (error) {
      await Promise.all([
        threadSubscribed ? resolvedPubSub.unsubscribe(topic, onEvent).catch(() => {}) : Promise.resolve(),
        ownerDiscoverySubscribed
          ? resolvedPubSub.unsubscribe(AGENT_THREAD_OWNER_DISCOVERY_TOPIC, onOwnerDiscovery).catch(() => {})
          : Promise.resolve(),
        peerDiscoverySubscribed
          ? resolvedPubSub.unsubscribe(AGENT_THREAD_PEER_DISCOVERY_TOPIC, onPeerDiscovery).catch(() => {})
          : Promise.resolve(),
        !isLeaseFallback && !initialLocalClaim
          ? leaseProvider.releaseLease(claimLeaseKey, sourceId).catch(() => {})
          : Promise.resolve(),
      ]);
      throw error;
    }

    let claimLeaseRenewalTimer: ReturnType<typeof setInterval> | undefined;
    const unsubscribe = () => {
      active = false;
      if (claimLeaseRenewalTimer) {
        clearInterval(claimLeaseRenewalTimer);
        claimLeaseRenewalTimer = undefined;
      }
      const currentOwner = state.claimedThreadOwners.get(key);
      if (currentOwner?.unsubscribe === unsubscribe) {
        state.claimedThreadOwners.delete(key);
        if (!isLeaseFallback) void leaseProvider.releaseLease(claimLeaseKey, sourceId).catch(() => {});
      }
      if (peer && state.advertisedThreadPeers.get(peer.id)?.unsubscribe === unsubscribe) {
        state.advertisedThreadPeers.delete(peer.id);
      }
      void resolvedPubSub.unsubscribe(topic, onEvent).catch(() => {});
      void resolvedPubSub.unsubscribe(AGENT_THREAD_OWNER_DISCOVERY_TOPIC, onOwnerDiscovery).catch(() => {});
      if (peer) {
        void resolvedPubSub.unsubscribe(AGENT_THREAD_PEER_DISCOVERY_TOPIC, onPeerDiscovery).catch(() => {});
      }
    };

    const displacedClaim = state.claimedThreadOwners.get(key);
    const displacedPeer = peer ? state.advertisedThreadPeers.get(peer.id) : undefined;
    if (peer) {
      peer.unsubscribe = unsubscribe;
      state.advertisedThreadPeers.set(peer.id, peer);
    }

    let claimLeaseRenewalInFlight = false;
    if (!isLeaseFallback) {
      claimLeaseRenewalTimer = setInterval(() => {
        if (claimLeaseRenewalInFlight) return;
        claimLeaseRenewalInFlight = true;
        void leaseProvider
          .renewLease(claimLeaseKey, sourceId, AGENT_THREAD_LEASE_TTL_MS)
          .then(async renewed => {
            if (renewed || !active || state.claimedThreadOwners.get(key)?.unsubscribe !== unsubscribe) return;
            const reacquired = await leaseProvider.acquireLease(claimLeaseKey, sourceId, AGENT_THREAD_LEASE_TTL_MS);
            if (reacquired.acquired || !active || state.claimedThreadOwners.get(key)?.unsubscribe !== unsubscribe)
              return;
            unsubscribe();
            options.onOwnershipLost?.();
          })
          .catch(() => {})
          .finally(() => {
            claimLeaseRenewalInFlight = false;
          });
      }, AGENT_THREAD_LEASE_RENEW_INTERVAL_MS);
      claimLeaseRenewalTimer.unref?.();
    }
    state.claimedThreadOwners.set(key, {
      agent,
      resourceId: options.resourceId,
      threadId: options.threadId,
      streamOptions: options.streamOptions,
      peer,
      unsubscribe,
    });
    active = true;

    displacedClaim?.unsubscribe();
    if (displacedPeer?.unsubscribe !== displacedClaim?.unsubscribe) displacedPeer?.unsubscribe();

    return { claimed: true, unsubscribe };
  }

  updateThreadPeerAdvertisement(
    agent: Agent<any, any, any, any>,
    options: { resourceId: string; threadId: string; peer: AgentUpdateThreadPeerOptions },
    pubsub?: PubSub,
  ): boolean {
    const state = this.#getState(this.#getPubSub(pubsub));
    const key = this.#threadKey(options.resourceId, options.threadId);
    const owner = state.claimedThreadOwners.get(key);
    if (!owner?.peer || owner.agent.id !== agent.id) return false;

    const peer = owner.peer;
    if (Object.hasOwn(options.peer, 'label')) peer.label = options.peer.label;
    if (Object.hasOwn(options.peer, 'title')) peer.title = options.peer.title;
    if (Object.hasOwn(options.peer, 'metadata')) peer.metadata = options.peer.metadata;
    return true;
  }

  async discoverThreadPeers(
    options: DiscoverAgentThreadPeersOptions = {},
    pubsub?: PubSub,
    callerAgent?: Agent<any, any, any, any>,
  ): Promise<AgentThreadPeerAdvertisement[]> {
    const resolvedPubSub = this.#getPubSub(pubsub);
    const state = this.#getState(resolvedPubSub);
    const requestId = globalThis.crypto.randomUUID();
    const replyTopic = `${AGENT_THREAD_PEER_DISCOVERY_TOPIC}.${requestId}`;
    const peers = new Map<string, AgentThreadPeerAdvertisement>();
    const discoveredAt = new Date();

    for (const peer of state.advertisedThreadPeers.values()) {
      peers.set(peer.id, { ...toPublicThreadPeer(peer), discoveredAt });
    }

    await new Promise<void>(resolve => {
      let settled = false;
      const finish = () => {
        if (settled) return;
        settled = true;
        cancelWindow();
        resolve();
        releaseReplyTopic(resolvedPubSub, replyTopic, onReply);
      };
      const onReply: EventCallback = withAck(event => {
        const data = event.data as AgentThreadPeerDiscoveryEvent | undefined;
        if (data?.type !== 'thread-peer-response' || data.requestId !== requestId) return;
        peers.set(data.peer.id, { ...data.peer, sourceId: data.sourceId, discoveredAt: new Date() });
      });
      const timeoutMs = options.timeoutMs ?? AGENT_THREAD_PEER_DISCOVERY_TIMEOUT_MS;
      // Absolute deadline carried on the request so a responder that receives
      // it late (backlog replay, redelivery) can drop it instead of replying
      // into the released reply topic.
      const expiresAt = Date.now() + timeoutMs;
      const cancelWindow = startListeningWindow(timeoutMs, AGENT_THREAD_PEER_DISCOVERY_MAX_EXTRA_MS, finish);

      void resolvedPubSub
        .subscribe(replyTopic, onReply)
        .then(() => {
          // If the timeout already settled the request, the reply topic has
          // been released. Publishing now would invite replies that recreate
          // it, and the subscribe that just finished may have attached the
          // callback after the release — so release again instead.
          if (settled) {
            releaseReplyTopic(resolvedPubSub, replyTopic, onReply);
            return;
          }
          return resolvedPubSub.publish(AGENT_THREAD_PEER_DISCOVERY_TOPIC, {
            type: 'thread-peer-request',
            runId: requestId,
            data: { type: 'thread-peer-request', requestId, replyTopic, sourceId: this.#getSourceId(), expiresAt },
          });
        })
        .catch(() => finish());
    });

    // The mark is applied after every pass that can produce an entry: a reply can
    // describe a thread this caller already owns — a second live instance with the
    // same thread loaded answers discovery too, and its reply replaces the local
    // entry. The runtime is shared by every agent in the process, so the mark is
    // scoped to the claiming agent: a sibling agent's claim stays a real peer.
    if (callerAgent !== undefined) {
      for (const [id, peer] of peers) {
        const owner = state.claimedThreadOwners.get(this.#threadKey(peer.resourceId, peer.threadId));
        if (owner?.agent === callerAgent) peers.set(id, { ...peer, selfAdvertised: true });
      }
    }

    return [...peers.values()].sort((a, b) => a.id.localeCompare(b.id));
  }

  async #startClaimedIdleRun<OUTPUT>(
    state: AgentThreadRuntimeState,
    pubsub: PubSub,
    key: string,
    owner: ClaimedThreadOwner<OUTPUT>,
    runId: string,
    signal: CreatedAgentSignal,
    expiresAt: number,
    isOwnerActive: () => boolean,
    finishingRunId?: string,
    incomingStreamOptions?: AgentExecutionOptions<any>,
    waitForIdle = false,
    joinSignal?: CreatedAgentSignal,
    messageScopes?: string[],
    remoteRequestContextEntries?: Record<string, unknown>,
    expireWithRun = false,
  ): Promise<ClaimedThreadOwnerStartResult<OUTPUT> | undefined> {
    const inspectRunIdentity = (): {
      activeRunId: string | undefined;
      activeRecord: AgentThreadRunRecord<any> | undefined;
      activeRunIsBlocking: boolean;
      error?: ClaimedThreadOwnerStartResult<OUTPUT>;
    } => {
      const activeRunId = state.activeThreadRunIds.get(key);
      const activeRecord = activeRunId ? state.threadRunsById.get(activeRunId) : undefined;
      const activeRunIsBlocking = Boolean(
        activeRunId && (!activeRecord || this.#isThreadBlockingRun(state, activeRecord)),
      );
      const existingRun = state.threadRunsById.get(runId);
      const knownRunKeys = new Set<string>();
      if (existingRun) {
        knownRunKeys.add(this.#threadKey(existingRun.resourceId, existingRun.threadId));
      }
      const reservedKeys = [
        state.threadKeysByRunId.get(runId),
        state.pendingIdleThreadKeysByRunId.get(runId),
        state.inflightIdleThreadKeysByRunId.get(runId),
      ];
      for (const existingKey of reservedKeys) {
        if (existingKey) knownRunKeys.add(existingKey);
      }
      const foreignIdentity = [...knownRunKeys].some(existingKey => existingKey !== key);
      const sameKeyIdentity =
        activeRunId === runId || knownRunKeys.has(key) || reservedKeys.some(existingKey => existingKey === key);
      let error: ClaimedThreadOwnerStartResult<OUTPUT> | undefined;
      if (foreignIdentity) {
        error = {
          runId,
          error: `Agent thread run id "${runId}" is already reserved for another thread`,
          preAdmission: true,
        };
      } else if (existingRun) {
        error = { runId, error: `Agent thread run id "${runId}" is already registered` };
      } else if (sameKeyIdentity) {
        error = { runId, error: `Agent thread run id "${runId}" is already reserved` };
      }
      return { activeRunId, activeRecord, activeRunIsBlocking, error };
    };

    if (forkSignalLineage(signal, incomingStreamOptions) === 'invalid') {
      // Fail closed before any reservation: a malformed lineage is never admitted.
      return { runId, error: forkSignalLineageError().message, preAdmission: true };
    }
    const messageIdentity = this.#idleMessageIdentity(owner.agent.id, key, signal, incomingStreamOptions);
    const joins = (activeRunId: string) =>
      !waitForIdle && (messageScopes === undefined || this.#runHoldsScopes(state, activeRunId, messageScopes));
    let admissionSettled = false;
    // Records this attempt's real admission outcome for the logical message and
    // resolves a duplicate that raced in behind the reservation on it. `keep`
    // retains the reservation (the message queued or ran); otherwise the
    // reservation is released so a later retry can route.
    let settleMessageIdentity: ((result: AcceptedIdleMessage, keep?: boolean) => void) | undefined;
    // Releases the reservation for an admission that produced no result to report.
    // A duplicate waiting on the reservation is rejected with the same failure
    // instead of being told the message was delivered.
    let failMessageIdentity: ((error: unknown) => void) | undefined;
    if (messageIdentity) {
      const acceptedMessage = state.acceptedIdleMessagesByIdentity.get(messageIdentity);
      if (acceptedMessage) {
        // This logical message was already accepted on an earlier delivery attempt.
        // The sender regenerates the transport request id when it retries, so
        // `handledIdleSignals` cannot catch this — and admitting it again would run
        // the wake a second time and repeat the turn's tools' side effects. Resolve
        // the retry to what the first attempt reached, waiting for an admission that
        // is still in flight: answering now would report a delivery for a wake that
        // may yet be rejected.
        const settled = acceptedMessage.admission ? await acceptedMessage.admission : acceptedMessage;
        return settled.terminalReason
          ? { runId: settled.runId, error: settled.terminalReason }
          : { runId: settled.runId };
      }
    }
    const initialIdentity = inspectRunIdentity();
    if (initialIdentity.error) {
      // Fork: a foreign/duplicate run-id reservation is rejected before admission; no identity reserved yet.
      return initialIdentity.error;
    }
    if (messageIdentity) {
      // Reserve the identity before the first await, so two delivery attempts of the
      // same logical message racing into this method cannot both admit a run. The
      // reservation carries the pending admission so a duplicate that arrives in that
      // window settles on this attempt's real outcome instead of a provisional one.
      // It is released below if this attempt turns out not to admit a run.
      const admission = new Promise<AcceptedIdleMessage>((resolve, reject) => {
        settleMessageIdentity = (result, keep = true) => {
          admissionSettled = true;
          if (state.acceptedIdleMessagesByIdentity.get(messageIdentity)?.runId === runId) {
            if (keep) state.acceptedIdleMessagesByIdentity.set(messageIdentity, result);
            else state.acceptedIdleMessagesByIdentity.delete(messageIdentity);
          }
          resolve(result);
        };
        failMessageIdentity = error => {
          admissionSettled = true;
          if (state.acceptedIdleMessagesByIdentity.get(messageIdentity)?.runId === runId) {
            state.acceptedIdleMessagesByIdentity.delete(messageIdentity);
          }
          reject(error);
        };
      });
      // A reservation nobody is waiting on must not surface as an unhandled
      // rejection when this attempt fails.
      void admission.catch(() => {});
      state.acceptedIdleMessagesByIdentity.set(messageIdentity, { runId, admission });
    }
    // Releases the reservation for an attempt that did not admit the message, so a
    // later retry of the same logical message is still free to route. A duplicate
    // already waiting on it observes the same failure.
    const releaseMessageIdentity = (failure: string | Error) => {
      if (typeof failure === 'string') settleMessageIdentity?.({ runId, terminalReason: failure }, false);
      else failMessageIdentity?.(failure);
    };
    if (!isOwnerActive()) {
      releaseMessageIdentity(`Claimed thread owner was released for ${describeThreadKey(key)}`);
      return { runId, error: `Claimed thread owner was released for ${describeThreadKey(key)}`, preAdmission: true };
    }
    if (Date.now() >= expiresAt) {
      releaseMessageIdentity(`Claimed thread owner acceptance expired for ${describeThreadKey(key)}`);
      return {
        runId,
        error: `Claimed thread owner acceptance expired for ${describeThreadKey(key)}`,
        preAdmission: true,
      };
    }
    // Upstream (#28298): only a wake or a queued run uses the owner's stream options, so they are
    // resolved after the joins below, which never read them: a slow or failing options factory must
    // not hold up input joining a run. Resolving them can reject. A later retry of the same logical
    // message must be free to route instead of being told this message was already accepted, so
    // release the reservation before propagating (fork: as a pre-admission failure).
    let streamOptions: AgentExecutionOptions<any> | undefined;
    let streamOptionsResolved = false;
    const resolveStreamOptions = async (): Promise<ClaimedThreadOwnerStartResult<OUTPUT> | undefined> => {
      let ownerStreamOptions: AgentExecutionOptions<any> | undefined;
      try {
        ownerStreamOptions =
          typeof owner.streamOptions === 'function' ? await owner.streamOptions() : owner.streamOptions;
      } catch (error) {
        releaseMessageIdentity(getErrorFromUnknown(error));
        const identityAfterOptionsFailure = inspectRunIdentity();
        if (identityAfterOptionsFailure.error) return identityAfterOptionsFailure.error;
        throw new ClaimedOwnerPreAdmissionError(getErrorFromUnknown(error).message, error);
      }
      // The run executes inside the claiming owner's session, so the owner's
      // options stay authoritative for everything that shapes the run — memory,
      // toolsets, provider options. Only `requestContext` crosses over: it
      // identifies the caller this wake acts for rather than the shape of the run.
      // A dispatcher waking a session on behalf of an authenticated caller needs
      // that identity visible downstream, or the run starts anonymously and a
      // workspace resolver that requires a caller rejects it.
      //
      // Deliberately narrower than the no-owner path below, which spreads the whole
      // incoming `streamOptions` because there is no owner configuration to keep.
      //
      // Scopes cross over with the request context for the same reason: they say
      // what the caller acts as. They are unioned with any owner scopes.
      //
      // A caller in another process sends a snapshot instead of the live context.
      // It never holds an auth token, so the owner's own token is kept.
      //
      // Either way the run keeps the owner's thread and resource, and the owner's
      // own auth token when it has one (see `claimedOwnerRequestContext`).
      const callerRequestContext = remoteRequestContextEntries
        ? restoreRequestContext(remoteRequestContextEntries, ownerStreamOptions?.requestContext)
        : incomingStreamOptions?.requestContext;
      const incomingRequestContext =
        callerRequestContext && claimedOwnerRequestContext(callerRequestContext, ownerStreamOptions?.requestContext);
      streamOptions =
        incomingRequestContext === undefined
          ? ownerStreamOptions
          : { ...ownerStreamOptions, requestContext: incomingRequestContext };
      if (incomingStreamOptions?.scopes?.length) {
        streamOptions = {
          ...streamOptions,
          scopes: unionScopes(ownerStreamOptions?.scopes, incomingStreamOptions.scopes),
        };
      }
      streamOptionsResolved = true;
      return undefined;
    };
    let control: ThreadControlSubscription | undefined;
    /** The input was never stored for the run it was handed to: forget it there and let a retry route it. */
    const unclaimStored = (error: unknown): never => {
      state.claimedQueuedMessages.delete(claimedQueuedMessageKey(key, signal.id));
      releaseMessageIdentity(getErrorFromUnknown(error));
      throw error;
    };
    try {
      let activeRunId: string | undefined;
      let activeRecord: AgentThreadRunRecord<any> | undefined;
      for (;;) {
        activeRunId = state.activeThreadRunIds.get(key);
        activeRecord = activeRunId ? state.threadRunsById.get(activeRunId) : undefined;
        // Queued input waits for the thread to go idle; only a send joins a run in flight.
        const pendingAdmission =
          activeRunId && !activeRecord && joins(activeRunId) ? state.pendingThreadAdmissions.get(key) : undefined;
        // An idle wake moves the input queued for it itself when it loses the thread, so input this owner would route
        // again doesn't join one.
        if (
          pendingAdmission &&
          pendingAdmission.runId === activeRunId &&
          pendingAdmission.agentId === owner.agent.id &&
          !pendingAdmission.answersInput
        ) {
          // The owner has reserved the thread for a run that has not started yet. Hand
          // it the input for its first model request, as a local send does.
          const deliveredSignal = joinSignal ?? signal;
          this.#enqueueSignal(state, 'pre-run', key, deliveredSignal);
          if (expireWithRun) {
            this.#markRunScopedSignal(
              state,
              key,
              deliveredSignal.id,
              this.#reservationScopedOwnerKey(state, pendingAdmission.runId),
            );
          }
          const queued: ClaimedQueuedMessage = { identity: messageIdentity };
          state.claimedQueuedMessages.set(claimedQueuedMessageKey(key, signal.id), queued);
          this.#recordLocallyQueuedSignal(state, key, signal.id);
          this.#notifyPendingSignals(state, key, joinSignal ?? signal);
          // A durable run takes the input once it registers, or once it stored it when it keeps its signals in
          // storage; that answers this send.
          const inserted = hasDurableExecution(owner.agent)
            ? this.#preRunInsertWaiter(state, pendingAdmission.runId, joinSignal ?? signal)
            : undefined;
          const admission = await pendingAdmission.outcome.catch(() => undefined);
          if (admission?.action === 'local' && inserted) await inserted.catch(unclaimStored);
          if (queued.cancelled) {
            // Cancelled while waiting. It was admitted like queued input on an idle owner, so
            // this attempt is accepted; the message is ended so a retry learns it was cancelled.
            const cancelledRunId = admission?.action === 'local' ? admission.runId : runId;
            settleMessageIdentity?.({ runId: cancelledRunId, terminalReason: CANCELLED_BEFORE_RUN });
            return { runId: cancelledRunId };
          }
          if (admission?.action === 'local') {
            queued.runId = admission.runId;
            settleMessageIdentity?.({ runId: admission.runId });
            return { runId: admission.runId };
          }
          // That run never started here, so it will not take the input; route it again.
          state.claimedQueuedMessages.delete(claimedQueuedMessageKey(key, signal.id));
          this.#discardQueuedPreRunSignal(state, key, signal.id);
          if (!isOwnerActive()) {
            releaseMessageIdentity(`Claimed thread owner was released for ${describeThreadKey(key)}`);
            return { runId, error: `Claimed thread owner was released for ${describeThreadKey(key)}` };
          }
          activeRunId = state.activeThreadRunIds.get(key);
          activeRecord = activeRunId ? state.threadRunsById.get(activeRunId) : undefined;
        }
        if (
          !streamOptionsResolved &&
          activeRecord &&
          joins(activeRecord.runId) &&
          activeRecord.agent.id === owner.agent.id &&
          this.#isThreadBlockingRun(state, activeRecord)
        ) {
          // The sender asked for an idle wake only because it cannot see this run from
          // its process. Hand the input to the run in flight, the way a local send does,
          // so it reaches the next model request instead of waiting for the run to end.
          // Tracked before it is queued: queuing can cut the run's request short at once, and
          // whatever cancels the input from there must find it.
          const queued: ClaimedQueuedMessage = { identity: messageIdentity, runId: activeRecord.runId };
          state.claimedQueuedMessages.set(claimedQueuedMessageKey(key, signal.id), queued);
          const deliveredSignal = joinSignal ?? signal;
          const store = this.#signalsStoreOf(activeRecord);
          if (store) {
            const acceptedStored = await this.#queueForStoredRun(
              state,
              pubsub,
              key,
              activeRecord,
              deliveredSignal,
              store,
              expireWithRun,
            ).catch(unclaimStored);
            if (!acceptedStored) {
              state.claimedQueuedMessages.delete(claimedQueuedMessageKey(key, signal.id));
              this.#publishCancelledUserMessages(pubsub, key, [deliveredSignal.id]);
              const error = `Active run ${activeRecord.runId} ended before accepting run-scoped signal`;
              releaseMessageIdentity(error);
              return { runId: activeRecord.runId, error, blocked: true };
            }
          } else {
            this.#queueForActiveRun(state, pubsub, key, activeRecord, deliveredSignal, expireWithRun);
          }
          settleMessageIdentity?.(
            queued.cancelled
              ? { runId: activeRecord.runId, terminalReason: CANCELLED_BEFORE_RUN }
              : { runId: activeRecord.runId },
          );
          return { runId: activeRecord.runId };
        }
        if (streamOptionsResolved) break;
        // No join applies: this wakes or queues a run, which needs the owner's options and the thread's
        // control subscription. The thread may change while they settle, so look at it again after.
        const optionsFailure = await resolveStreamOptions();
        if (optionsFailure) return optionsFailure;
        // Fork: the run id may have been reserved or registered while the options settled.
        const identityAfterOptions = inspectRunIdentity();
        if (identityAfterOptions.error) {
          releaseMessageIdentity(identityAfterOptions.error.error ?? 'Claimed thread owner run id is already reserved');
          return identityAfterOptions.error;
        }
        const subscription = this.#ensureThreadControlSubscription(state, pubsub, key);
        control = subscription;
        subscription.references++;
        await subscription.ready;
        if (!isOwnerActive()) {
          releaseMessageIdentity(`Claimed thread owner was released for ${describeThreadKey(key)}`);
          return {
            runId,
            error: `Claimed thread owner was released for ${describeThreadKey(key)}`,
            preAdmission: true,
          };
        }
        if (Date.now() >= expiresAt) {
          releaseMessageIdentity(`Claimed thread owner acceptance expired for ${describeThreadKey(key)}`);
          return {
            runId,
            error: `Claimed thread owner acceptance expired for ${describeThreadKey(key)}`,
            preAdmission: true,
          };
        }
      }
      if (activeRunId && (!activeRecord || this.#isThreadBlockingRun(state, activeRecord))) {
        const idleQueue = state.pendingIdleSignalsByThread.get(key) ?? [];
        idleQueue.push({
          agent: owner.agent,
          signal,
          runId,
          resourceId: owner.resourceId,
          threadId: owner.threadId,
          streamOptions,
          ...(waitForIdle ? { queued: true } : {}),
        });
        state.pendingIdleSignalsByThread.set(key, idleQueue);
        state.pendingIdleThreadKeysByRunId.set(runId, key);
        this.#publishPendingUserMessage(pubsub, key, activeRunId, signal, 'queued');
        if (activeRecord) {
          void this.#watchThreadRunCompletion(state, pubsub, key, activeRecord);
          // A run parked with auto-resume on has ended for queued work: this is its next message. (#30190)
          this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, activeRecord);
        }
        this.#requestParkedRunReleaseElsewhere(state, pubsub, key);
        // No run starts here. The thread is held by another agent's run, or by a
        // reservation this process is not admitting, so the signal waits and starts
        // its own run once the thread clears. Returning without `output` is what tells the caller this
        // queued instead of running, so it reports `deliver` rather than `wake`. Queueing
        // is an admission, so a duplicate waiting on this reservation is told the
        // same thing rather than left to start a second run.
        settleMessageIdentity?.({ runId });
        return { runId };
      }
      const finishingRunToTransfer =
        finishingRunId ??
        (activeRunId &&
        activeRecord &&
        !this.#isThreadBlockingRun(state, activeRecord) &&
        state.threadKeysByRunId.get(activeRunId) === key
          ? activeRunId
          : undefined);
      if (activeRunId) {
        state.activeThreadRunIds.delete(key);
      }

      if (!isOwnerActive()) {
        releaseMessageIdentity(`Claimed thread owner was released for ${describeThreadKey(key)}`);
        return {
          runId,
          error: `Claimed thread owner was released for ${describeThreadKey(key)}`,
          preAdmission: true,
        };
      }
      state.activeThreadRunIds.set(key, runId);
      state.threadKeysByRunId.set(runId, key);
      state.reservedAgentIdsByRunId.set(runId, owner.agent.id);
      let settleThreadAdmission!: (outcome: ThreadAdmissionOutcome) => void;
      let failThreadAdmission!: (error: unknown) => void;
      const threadAdmission = new Promise<ThreadAdmissionOutcome>((resolve, reject) => {
        settleThreadAdmission = resolve;
        failThreadAdmission = reject;
      });
      this.#trackPendingThreadAdmission(state, key, runId, owner.agent.id, threadAdmission);
      let lease: ThreadLeaseAcquisition;
      // A run that ended here can hold the lease until its worker settles it or its release is through; take it over from
      // its exact owner (COR-1676).
      const [endedOwner] = this.#endedLeaseOwners(state, key);
      try {
        lease = await this.#acquireOrTransferThreadLease(
          pubsub,
          key,
          runId,
          finishingRunToTransfer ?? (endedOwner && threadLeaseRunId(endedOwner)),
          finishingRunToTransfer ? undefined : endedOwner,
        );
      } catch (error) {
        failThreadAdmission(error);
        // No run and no lease exist for this attempt yet, so unwind the run
        // bookkeeping it just claimed and let a retry of the logical message route.
        // Upstream (#28079): identity-first, so a newer reservation keeps the thread slot.
        // PF-6997 (PF-6640 sync, split A): the pre-run queue is kept; input sent to this
        // reservation was already acknowledged (fork-main ack timing).
        releaseMessageIdentity(getErrorFromUnknown(error));
        if (state.activeThreadRunIds.get(key) === runId) {
          state.activeThreadRunIds.delete(key);
        }
        state.threadKeysByRunId.delete(runId);
        state.reservationOwnerTokensByRunId.delete(runId);
        // Senders that joined this attempt answer from its admission; no run registers to remove their waiters.
        this.#answerReservedRunInput(state, runId);
        throw error;
      }
      const ownerActive = isOwnerActive();
      const expired = Date.now() >= expiresAt;
      if (!lease.acquired || !ownerActive || expired) {
        // This attempt admitted no run of its own — the owner went away, the
        // deadline passed, or the wake was handed to another live lease owner — so
        // a later retry of the same logical message must be free to route. Give up
        // the reservation identity-first: a newer reservation may own the thread
        // slot, and only this attempt's provisional pre-run copies (queued behind
        // its own admission and forwarded by their senders on a remote outcome)
        // may be discarded — otherwise a later local run replays them.
        if (state.activeThreadRunIds.get(key) === runId) {
          state.activeThreadRunIds.delete(key);
        }
        state.threadKeysByRunId.delete(runId);
        state.reservationOwnerTokensByRunId.delete(runId);
        state.storedSignals.settlePreRunWaiters(runId);
        if (!ownerActive || expired) {
          settleThreadAdmission({ action: 'blocked', runId });
          const error = !ownerActive
            ? `Claimed thread owner was released for ${describeThreadKey(key)}`
            : `Claimed thread owner acceptance expired for ${describeThreadKey(key)}`;
          releaseMessageIdentity(error);
          const drained = await this.#drainPendingIdleSignals(state, pubsub, key, lease.acquired ? runId : undefined);
          if (lease.acquired && !drained) this.#releaseThreadLease(pubsub, key, runId);
          return { runId, error, preAdmission: true };
        }
        if (isLeaseUnderHandover(lease) && lease.owner) {
          const ownerRunId = threadLeaseRunId(lease.owner);
          settleThreadAdmission({ action: 'blocked', runId: ownerRunId });
          const error = `Thread ${describeThreadKey(key)} is waiting for its lease owner to finish starting`;
          releaseMessageIdentity(error);
          return { runId: ownerRunId, error, blocked: true };
        }
        const ownerRunId = lease.owner ? threadLeaseRunId(lease.owner) : undefined;
        if (ownerRunId && this.#isSweptLeaseOwner(state, ownerRunId)) {
          // The lease still belongs to a suspended run the TTL sweep evicted, so a
          // signal forwarded to it is never consumed. Fail the admission instead.
          settleThreadAdmission({ action: 'blocked', runId: ownerRunId });
          const error = `Thread ${describeThreadKey(key)} is still leased to a suspended run that was released from memory; retry once its lease expires`;
          releaseMessageIdentity(error);
          return { runId: ownerRunId, error, blocked: true };
        }
        if (ownerRunId) {
          settleThreadAdmission({ action: 'remote', runId: ownerRunId });
          const wakeExpireWithRun = !waitForIdle && expireWithRun;
          const winnerOwner = lease.ownerToken ?? lease.owner;
          const forwarded = await this.#forwardToOwner(
            state,
            pubsub,
            key,
            owner.agent,
            ownerRunId,
            signal,
            waitForIdle,
            wakeExpireWithRun,
            winnerOwner ? { leaseOwner: winnerOwner } : undefined,
          ).catch(error => {
            releaseMessageIdentity(getErrorFromUnknown(error));
            throw error;
          });
          if (!forwarded) {
            const error = `Thread ${describeThreadKey(key)} is held by run ${ownerRunId}, which ended before it took the message`;
            releaseMessageIdentity(error);
            return { runId: ownerRunId, error, blocked: true };
          }
          // Another live lease owner took the wake, so this attempt delivered it
          // without running it here. Report that to a duplicate instead of leaving
          // it waiting, while still releasing the reservation so a later retry routes.
          settleMessageIdentity?.({ runId: ownerRunId }, false);
          return { runId: ownerRunId };
        }
        settleThreadAdmission({ action: 'blocked', runId });
        releaseMessageIdentity(
          new Error(`Claimed thread owner could not acquire the execution lease for ${describeThreadKey(key)}`),
        );
        await this.#drainPendingIdleSignals(state, pubsub, key);
        return undefined;
      }
      settleThreadAdmission({ action: 'local', runId });

      try {
        const output = toModelOutput<OUTPUT>(
          await owner.agent.stream(signal, {
            ...(streamOptions as any),
            _threadRunReservationOwner: true,
            runId,
            memory: withThreadMemory(streamOptions?.memory, owner.resourceId, owner.threadId),
          }),
        );
        // A run that never registers on the thread, such as a read-only one, leaves its input for the thread's next run.
        this.#answerReservedRunInput(state, runId);
        // The run started, so the admission a duplicate is waiting on succeeded.
        settleMessageIdentity?.({ runId });
        if (messageIdentity) this.#releaseIdentityIfRunFailsBeforeModelStep(state, messageIdentity, runId, output);
        this.#forgetAdmissionIfRunFailsBeforeModelStep(state, key, runId, signal, output, streamOptions);
        return { runId, output };
      } catch (error) {
        const message = getErrorFromUnknown(error).message;
        // The run did start, so keep the identity instead of releasing it: a sender
        // retrying the same logical message must learn the original turn failed
        // rather than run that turn's tools a second time. Only settle the identity
        // this run reserved — a newer reservation for the same logical message must
        // survive an older run's failure.
        settleMessageIdentity?.({ runId, terminalReason: message });
        state.threadKeysByRunId.delete(runId);
        state.reservedAgentIdsByRunId.delete(runId);
        state.reservationOwnerTokensByRunId.delete(runId);
        this.#cleanupPreparedRun(state, runId);
        if (state.activeThreadRunIds.get(key) === runId) {
          state.activeThreadRunIds.delete(key);
        }
        this.#publish(pubsub, key, {
          type: 'run-failed',
          runId,
          error: message,
        });
        this.#trimRunLater(pubsub, key, runId);
        if (!(await this.#drainPendingIdleSignals(state, pubsub, key, runId))) {
          this.#releaseThreadLease(pubsub, key, runId);
        }
        return { runId, error: message };
      }
    } finally {
      // An unexpected failure before admission settled (a control subscription that
      // never became ready, for example) must not leave a duplicate waiting on an
      // outcome that will never arrive.
      if (!admissionSettled) {
        failMessageIdentity?.(
          new Error(`Claimed thread owner admission for ${describeThreadKey(key)} did not complete`),
        );
      }
      if (control) {
        control.references--;
        this.#releaseUnusedThreadControlSubscription(state, key);
      }
    }
  }

  /** Stop tracking a forwarded idle message: admitted (by `runId`, when given) or cancelled. */
  #settleForwardedIdleSignal(state: AgentThreadRuntimeState, key: string, signalId: string, runId?: string) {
    const forwarded = state.forwardedIdleSignalsByThread.get(key);
    const entry = forwarded?.get(signalId);
    if (!forwarded || !entry || (runId !== undefined && entry.runId !== runId)) return;
    forwarded.delete(signalId);
    if (forwarded.size === 0) this.#stopTrackingForwards(state, key);
    this.#notifyThreadEvents(state);
  }

  #stopTrackingForwards(state: AgentThreadRuntimeState, key: string) {
    state.forwardedIdleSignalsByThread.delete(key);
    clearInterval(state.forwardedIdleLeaseChecks.get(key));
    state.forwardedIdleLeaseChecks.delete(key);
  }

  /**
   * Queues held forwards again once the lease stops naming the run they went to without this runtime seeing that
   * run end: its process died, or it ended before the forward was recorded. The lease must be gone on two checks in
   * a row, so an admission the owner published just before letting go still arrives first.
   */
  #watchForwardedIdleLease(state: AgentThreadRuntimeState, pubsub: PubSub | undefined, key: string) {
    if (state.forwardedIdleLeaseChecks.has(key)) return;
    const { provider, isFallback } = this.#resolveLeaseProvider(pubsub);
    if (isFallback) return;
    let checking = false;
    const checkLease = async () => {
      const forwarded = state.forwardedIdleSignalsByThread.get(key);
      if (!forwarded) return;
      const streamBeforeRead = state.activeThreadStreamIds.get(key);
      // Bounded, so a read that never returns frees the in-flight guard and the next tick retries.
      const owner = await this.#readLeaseOwnerInTime(provider, key);
      const holder = owner === undefined ? undefined : forwardedSignalRunId(owner);
      const ended = new Set<string>();
      for (const entry of forwarded.values()) {
        if (entry.runId === holder) entry.leaseGone = false;
        else if (entry.leaseGone) ended.add(entry.runId);
        else entry.leaseGone = true;
      }
      for (const runId of ended) {
        if (this.#requeueUnadmittedForwards(state, key, runId)) {
          // A record parked here for a run another process registered keeps the thread for that execution, which the
          // lease shows is gone: retire it, and start the follow-up on a fresh lease, never one taken from that run.
          // (#30190)
          const executedElsewhere = state.threadRunsById.get(runId)?.registeredElsewhere;
          if (executedElsewhere !== undefined) {
            this.#retireRunEndedElsewhere(state, this.#getPubSub(pubsub), key, runId, executedElsewhere);
          }
          // The lease has dropped that run, so a remote run this runtime saw register but never saw end (its observer
          // unsubscribed) no longer holds the thread; left marked active, it would keep the drain waiting. A run that
          // registered here, or a new stream that took the slot while the lease was read, is not that remote run.
          // The drain still runs either way: it waits while any run holds the thread.
          if (
            !state.threadRunsById.has(runId) &&
            state.activeThreadStreamIds.get(key) === streamBeforeRead &&
            state.activeThreadRunIds.get(key) === runId
          ) {
            state.activeThreadRunIds.delete(key);
            state.activeThreadStreamIds.delete(key);
          }
          await this.#drainPendingIdleSignals(state, pubsub, key, executedElsewhere === undefined ? runId : undefined);
        }
      }
    };
    // A slow lease read must not overlap the next tick: two overlapping reads would count as two checks.
    const check = setInterval(() => {
      if (checking) return;
      checking = true;
      void checkLease()
        .catch(() => {})
        .finally(() => {
          checking = false;
        });
    }, AGENT_THREAD_LEASE_RENEW_INTERVAL_MS);
    check.unref?.();
    state.forwardedIdleLeaseChecks.set(key, check);
  }

  /**
   * Wait until the thread lease no longer names `runId`, for a produced run whose end this process read before the
   * workers that run it released the thread: their settle releases it after the run's last step. Polls as
   * `claimDurableThreadLease` does for the same race, and gives up after the same wait; the drain then transfers the
   * lease as it did before.
   */
  async #waitForProducedRunRelease(pubsub: PubSub | undefined, key: string, runId: string): Promise<void> {
    const deadline = Date.now() + DURABLE_THREAD_CLAIM_WAIT_MS;
    while (await this.#leaseMayStillName(pubsub, key, runId)) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) return;
      await new Promise(resolve => setTimeout(resolve, Math.min(remaining, DURABLE_THREAD_CLAIM_POLL_MS)));
    }
  }

  /** Whether the thread lease may still name `runId`: it does, or the backend could not say. */
  async #leaseMayStillName(pubsub: PubSub | undefined, key: string, runId: string): Promise<boolean> {
    const { provider } = this.#resolveLeaseProvider(pubsub);
    try {
      const owner = await this.#readLeaseOwnerInTime(provider, key);
      return owner !== undefined && forwardedSignalRunId(owner) === runId;
    } catch {
      return true;
    }
  }

  /** Queue again the idle messages forwarded to `runId` that it ended without admitting. */
  #requeueUnadmittedForwards(state: AgentThreadRuntimeState, key: string, runId: string): boolean {
    const forwarded = state.forwardedIdleSignalsByThread.get(key);
    if (!forwarded) return false;
    const unadmitted = [...forwarded].filter(([, entry]) => entry.runId === runId);
    if (unadmitted.length === 0) return false;
    for (const [signalId] of unadmitted) forwarded.delete(signalId);
    if (forwarded.size === 0) this.#stopTrackingForwards(state, key);
    state.pendingIdleSignalsByThread.set(key, [
      ...unadmitted.map(([, entry]) => entry.pendingIdle),
      ...(state.pendingIdleSignalsByThread.get(key) ?? []),
    ]);
    return true;
  }

  /** Signals taken from this runtime's queues as a turn's input; `#forgetStartedSignals` undoes it on a requeue. */
  #recordStartedSignals(state: AgentThreadRuntimeState, key: string, signals: readonly CreatedAgentSignal[]) {
    if (signals.length === 0) return;
    const ids = state.startedSignalIdsByThread.get(key) ?? new Set<string>();
    for (const signal of signals) {
      ids.delete(signal.id);
      ids.add(signal.id);
    }
    // Bound memory like the local queue record: evict oldest first.
    while (ids.size > MAX_LOCALLY_QUEUED_SIGNAL_IDS_PER_THREAD) ids.delete(ids.values().next().value!);
    state.startedSignalIdsByThread.set(key, ids);
  }

  #forgetStartedSignals(state: AgentThreadRuntimeState, key: string, signals: readonly CreatedAgentSignal[]) {
    const ids = state.startedSignalIdsByThread.get(key);
    for (const signal of signals) ids?.delete(signal.id);
  }

  #recordLocallyQueuedSignal(state: AgentThreadRuntimeState, key: string, signalId: string) {
    const ids = state.locallyQueuedSignalIdsByThread.get(key) ?? new Map<string, string | undefined>();
    ids.delete(signalId);
    ids.set(signalId, undefined);
    // Bound memory: retained replays of very old local signals are vanishingly rare, so evict oldest first.
    if (ids.size > MAX_LOCALLY_QUEUED_SIGNAL_IDS_PER_THREAD) ids.delete(ids.keys().next().value!);
    state.locallyQueuedSignalIdsByThread.set(key, ids);
  }

  /** Undo `#recordLocallyQueuedSignal` for a signal whose stored row was never written. */
  #forgetLocallyQueuedSignal(state: AgentThreadRuntimeState, key: string, signalId: string) {
    const ids = state.locallyQueuedSignalIdsByThread.get(key);
    ids?.delete(signalId);
    if (ids?.size === 0) state.locallyQueuedSignalIdsByThread.delete(key);
  }

  /**
   * Upstream (#27081): echoes of a locally queued enqueue stay suppressed, but a forward of
   * that signal to another run must be queued if this runtime later takes over that run.
   */
  #readdressLocallyQueuedSignal(state: AgentThreadRuntimeState, key: string, signalId: string, runId: string) {
    const ids = state.locallyQueuedSignalIdsByThread.get(key);
    if (ids?.has(signalId)) ids.set(signalId, runId);
  }

  /** Only unconsumed input actually leaving the queue can be handed back by another worker. */
  #prepareSignalHandoff(state: AgentThreadRuntimeState, key: string, signal: CreatedAgentSignal, runId: string) {
    this.#readdressLocallyQueuedSignal(state, key, signal.id, runId);
    const subscription = state.threadControlSubscriptions.get(key);
    const retained = state.signalAdmissionsByThread.get(key)?.get(signal.id);
    if (
      !retained ||
      subscription?.cancelledSignalIds.has(signal.id) ||
      state.startedSignalIdsByThread.get(key)?.has(signal.id) ||
      retained.payloadKey !== callerSignalPayloadKey(signal)
    )
      return;

    // Keep rejecting conflicting payloads and ordinary retries, even if the transfer crosses run IDs.
    retained.forwardedToRunId = runId;
    delete retained.admittedBy;
    subscription?.admittedSignalIds.delete(signal.id);
    subscription?.liveAdmittedSignalIds.delete(signal.id);
    subscription?.parkedAdmittedSignalIds.delete(signal.id);
    subscription?.observedAdmissions.delete(signal.id);
  }

  #discardQueuedPreRunSignal(state: AgentThreadRuntimeState, key: string, signalId: string) {
    const queue = state.preRunSignalsByThread.get(key);
    if (!queue) return;
    const index = queue.findIndex(signal => signal.id === signalId);
    if (index < 0) return;
    queue.splice(index, 1);
    if (!queue.length) state.preRunSignalsByThread.delete(key);
  }

  #queuedSignals(state: AgentThreadRuntimeState, key: string) {
    return [...(state.preRunSignalsByThread.get(key) ?? []), ...(state.pendingSignalsByThread.get(key) ?? [])];
  }

  #enqueueSignal(
    state: AgentThreadRuntimeState,
    scope: 'pre-run' | 'pending',
    key: string,
    signal: CreatedAgentSignal,
  ) {
    const queues = scope === 'pre-run' ? state.preRunSignalsByThread : state.pendingSignalsByThread;
    const queue = queues.get(key) ?? [];
    queue.push(signal);
    queues.set(key, queue);
  }

  #takeQueuedSignals(state: AgentThreadRuntimeState, scope: 'pre-run' | 'pending', key: string) {
    const queues = scope === 'pre-run' ? state.preRunSignalsByThread : state.pendingSignalsByThread;
    const queue = queues.get(key) ?? [];
    queues.delete(key);
    return queue;
  }

  #isLocalSignalEcho(state: AgentThreadRuntimeState, key: string, signalId: string, runId: string) {
    const ids = state.locallyQueuedSignalIdsByThread.get(key);
    return !!ids?.has(signalId) && ids.get(signalId) !== runId;
  }

  /**
   * PF-6944: hand follow-ups that were queued for an idle wake's reservation
   * to the run that won the lease, the same way
   * the wake signal itself was handed over: `signal-enqueued` to that run id, in
   * arrival order, after the wake's own publish. One detached chain; only the
   * input's own senders wait for it, each for its own publish. It stops at the
   * first failed publish and hands that input and the rest to `onUndelivered`;
   * without it their senders are told to retry.
   *
   * With `readmit`, each follow-up's admission record (forgotten when it was taken
   * off the queue) is recorded again under the winning run id just before its
   * publish; a follow-up whose id a retry has admitted meanwhile is skipped, since
   * that retry now carries it.
   */
  #forwardKeptInput(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    runId: string,
    signals: CreatedAgentSignal[],
    options: {
      readmit?: boolean;
      onUndelivered?: (undelivered: CreatedAgentSignal[], readmitted: ReadonlyMap<CreatedAgentSignal, object>) => void;
    } = {},
  ): void {
    if (signals.length === 0) return;
    // The record each follow-up was re-admitted with, so a later requeue can tell it from a
    // record a retry created meanwhile.
    const readmitted = new Map<CreatedAgentSignal, object>();
    let failure: unknown;
    const chain = async () => {
      for (const [index, signal] of signals.entries()) {
        if (options.readmit) {
          if (this.#rememberSignalPayloadForRun(state, key, runId, signal).disposition !== 'accepted') continue;
          const record = state.signalAdmissionsByThread.get(key)?.get(signal.id);
          if (record) readmitted.set(signal, record);
        }
        this.#prepareSignalHandoff(state, key, signal, runId);
        const delivered = await this.#publishAndWait(pubsub, key, {
          type: 'signal-enqueued',
          handoff: true,
          runId,
          signal: this.#serializeSignal(signal),
          sourceId: this.#getSourceId(),
        }).then(
          () => true,
          (error: unknown) => {
            failure = error;
            return false;
          },
        );
        if (!delivered) {
          const undelivered = signals.slice(index);
          options.onUndelivered?.(undelivered, readmitted);
          for (const left of undelivered) this.#preRunInputAnswers.get(left)?.fail(failure);
          return;
        }
        this.#preRunInputAnswers.get(signal)?.deliver(runId);
      }
    };
    void chain().catch(() => {});
  }

  /**
   * PF-6944: put kept follow-ups back at the head of the thread's pre-run queue.
   * With `readmitUnder`, each is recorded again under that run id first, or keeps
   * the record the forward chain re-admitted it with (`readmitted`, by identity);
   * one whose id carries any other record meanwhile was taken by a retry and is
   * left to that retry instead of being queued a second time.
   */
  #requeueKeptInput(
    state: AgentThreadRuntimeState,
    key: string,
    signals: CreatedAgentSignal[],
    readmitUnder?: string,
    readmitted?: ReadonlyMap<CreatedAgentSignal, object>,
  ): void {
    const requeued =
      readmitUnder === undefined
        ? signals
        : signals.filter(signal => {
            const own = readmitted?.get(signal);
            if (own !== undefined && state.signalAdmissionsByThread.get(key)?.get(signal.id) === own) return true;
            return this.#rememberSignalPayloadForRun(state, key, readmitUnder, signal).disposition === 'accepted';
          });
    if (requeued.length === 0) return;
    state.preRunSignalsByThread.set(key, [...requeued, ...(state.preRunSignalsByThread.get(key) ?? [])]);
  }

  /**
   * PF-6944: forget the admission record a signal has right now, whichever run id
   * it names. The record is captured and deleted in the same synchronous step, and
   * only if it is still that captured object with the signal's payload.
   */
  #forgetCurrentSignalAdmission(state: AgentThreadRuntimeState, key: string, signal: AgentSignal): void {
    if (signal.id === undefined) return;
    const admissions = state.signalAdmissionsByThread.get(key);
    const captured = admissions?.get(signal.id);
    if (!admissions || !captured || captured.payloadKey !== callerSignalPayloadKey(signal)) return;
    if (admissions.get(signal.id) !== captured) return;
    admissions.delete(signal.id);
    if (admissions.size === 0) state.signalAdmissionsByThread.delete(key);
    this.#clearSignalAdmissionCleanupIfEmpty(state);
  }

  /**
   * PF-6944: a kept follow-up requeued under a reservation that has since retired
   * would answer a retry of the same signal as a duplicate of that retired run,
   * which never runs it. When the record's run is no longer live for this thread
   * and the copy still sits unconsumed in the thread's pre-run queue, take that
   * copy off the queue and forget its record so the retry is admitted (and runs)
   * in its place.
   */
  #releaseStrandedKeptInput(state: AgentThreadRuntimeState, key: string, signal: AgentSignal): void {
    if (signal.id === undefined) return;
    const record = state.signalAdmissionsByThread.get(key)?.get(signal.id);
    if (!record || record.payloadKey !== callerSignalPayloadKey(signal)) return;
    const recordRunId = record.runId;
    const registered = state.threadRunsById.get(recordRunId);
    const live =
      state.threadKeysByRunId.get(recordRunId) === key ||
      (registered !== undefined && this.#threadKey(registered.resourceId, registered.threadId) === key) ||
      state.preparedRunsById.get(recordRunId)?.threadKey === key ||
      state.pendingIdleThreadKeysByRunId.get(recordRunId) === key ||
      state.inflightIdleThreadKeysByRunId.get(recordRunId) === key ||
      state.activeThreadRunIds.get(key) === recordRunId;
    if (live) return;
    const queue = state.preRunSignalsByThread.get(key);
    const index = queue?.findIndex(queued => queued.id === signal.id) ?? -1;
    if (!queue || index === -1) return;
    const [stranded] = queue.splice(index, 1);
    if (queue.length === 0) state.preRunSignalsByThread.delete(key);
    this.#forgetCurrentSignalAdmission(state, key, stranded!);
  }

  /**
   * PF-6944: a retry delivered straight to a remote run carries the signal. A kept
   * copy of it still queued on this thread's pre-run queue (same payload) is taken
   * off the queue, and the signal's current record (whichever run it names) is
   * forgotten so this delivery records it afresh; a kept forward still in flight
   * then sees that record is no longer its own and does not requeue its copy. The
   * signal then exists once.
   *
   * Returns `restore`, for when that delivery's publish fails: while the record
   * the delivery admitted is still the current one (identity), the original record
   * is put back and the taken copy returns to its place in the pre-run queue, so a
   * live local reservation still runs it. Otherwise nothing is restored.
   */
  #takeQueuedKeptInputForDelivery(
    state: AgentThreadRuntimeState,
    key: string,
    signal: AgentSignal,
  ): { admitted: () => void; restore: () => void } {
    const signalId = signal.id;
    const payloadKey = callerSignalPayloadKey(signal);
    const queue = state.preRunSignalsByThread.get(key);
    const index =
      queue?.findIndex(queued => queued.id === signalId && callerSignalPayloadKey(queued) === payloadKey) ?? -1;
    const taken = queue && index !== -1 ? queue.splice(index, 1)[0] : undefined;
    if (queue && taken && queue.length === 0) state.preRunSignalsByThread.delete(key);
    const original = signalId === undefined ? undefined : state.signalAdmissionsByThread.get(key)?.get(signalId);
    this.#forgetCurrentSignalAdmission(state, key, signal);
    let delivery: object | undefined;
    return {
      admitted: () => {
        delivery = signalId === undefined ? undefined : state.signalAdmissionsByThread.get(key)?.get(signalId);
      },
      restore: () => {
        if (signalId === undefined) return;
        const admissions = state.signalAdmissionsByThread.get(key);
        const current = admissions?.get(signalId);
        if (current !== delivery) return;
        if (original && current !== original) {
          const restored = admissions ?? new Map();
          restored.set(signalId, original);
          state.signalAdmissionsByThread.set(key, restored);
        } else if (current && !original) {
          admissions!.delete(signalId);
          if (admissions!.size === 0) state.signalAdmissionsByThread.delete(key);
          this.#clearSignalAdmissionCleanupIfEmpty(state);
        }
        if (taken && !(state.preRunSignalsByThread.get(key) ?? []).includes(taken)) {
          const live = state.preRunSignalsByThread.get(key) ?? [];
          live.splice(Math.min(index, live.length), 0, taken);
          state.preRunSignalsByThread.set(key, live);
        }
      },
    };
  }

  #publish(pubsub: PubSub | undefined, key: string, event: AgentThreadStreamRuntimeEvent) {
    void this.#publishAndWait(pubsub, key, event).catch(() => {});
  }

  async #publishAndWait(pubsub: PubSub | undefined, key: string, event: AgentThreadStreamRuntimeEvent) {
    const resolvedPubSub = this.#getPubSub(pubsub);
    const topic = this.#threadTopic(key);
    const registration = event.type === 'run-registered' ? event : undefined;
    let trustedRecord: AgentThreadRunRecord<any> | undefined;
    let registrationListeners: ThreadRegistrationListener[] = [];
    if (registration) {
      const state = this.#getState(resolvedPubSub);
      const candidate = state.threadRunsByStreamId.get(registration.streamId);
      if (
        candidate &&
        state.threadRunsById.get(registration.runId) === candidate &&
        state.threadKeysByRunId.get(registration.runId) === key &&
        this.#threadKey(candidate.resourceId, candidate.threadId) === key &&
        candidate.runId === registration.runId &&
        candidate.streamId === registration.streamId &&
        candidate.streamSeq === registration.streamSeq &&
        candidate.leaseOwner === registration.leaseOwner
      ) {
        trustedRecord = candidate;
        registrationListeners = [...(this.#threadRegistrationListenersByPubSub.get(resolvedPubSub)?.get(key) ?? [])];
      }
    }
    await resolvedPubSub.publish(topic, {
      type: event.type,
      // Events tied to a run carry its ID so that run's trim removes them; thread-scoped
      // control events fall back to the thread key.
      runId: ('runId' in event ? event.runId : undefined) ?? key,
      data: event,
    });
    if (registration && trustedRecord) {
      for (const listener of registrationListeners) {
        try {
          listener(registration, trustedRecord);
        } catch {
          // Private admission delivery must not turn a successful publication into a failure.
        }
      }
    }
  }

  async #publishRegistrationAndWait(
    pubsub: PubSub | undefined,
    key: string,
    event: Extract<AgentThreadStreamRuntimeEvent, { type: 'run-registered' }>,
  ): Promise<void> {
    try {
      await this.#publishAndWait(pubsub, key, event);
    } catch (error) {
      if (error instanceof AgentThreadOutputDrainError) throw error;
      throw new AgentThreadOutputDrainError(
        'registration-publish-failed',
        `Failed to publish run-registered for agent thread run ${event.runId}`,
        error,
      );
    }
  }

  async #publishTerminalAndWait(
    pubsub: PubSub | undefined,
    key: string,
    event: Extract<
      AgentThreadStreamRuntimeEvent,
      { type: 'run-aborting' | 'run-aborted' | 'run-completed' | 'run-suspended' | 'run-failed' }
    >,
  ): Promise<void> {
    const state = this.#getState(pubsub);
    const leaseOwner =
      event.leaseOwner ??
      state.threadRunsById.get(event.runId)?.leaseOwner ??
      state.leaseOwnerTokensByRunId.get(event.runId);
    const authenticatedEvent = leaseOwner ? { ...event, leaseOwner } : event;
    try {
      await waitWithTimeout(
        this.#publishAndWait(pubsub, key, authenticatedEvent),
        TERMINAL_PUBLISH_TIMEOUT_MS,
        () =>
          new AgentThreadOutputDrainError(
            'terminal-publish-failed',
            `Timed out publishing ${event.type} for agent thread run ${event.runId}`,
          ),
      );
    } catch (error) {
      if (error instanceof AgentThreadOutputDrainError) throw error;
      throw new AgentThreadOutputDrainError(
        'terminal-publish-failed',
        `Failed to publish ${event.type} for agent thread run ${event.runId}`,
        error,
      );
    }
  }

  async #deliverToClaimedThreadOwner(
    pubsub: PubSub,
    key: string,
    runId: string,
    signal: CreatedAgentSignal,
    targetSourceId: string,
    waitForIdle: boolean,
    joinSignal?: CreatedAgentSignal,
    requestContext?: RequestContext,
    expireWithRun = false,
  ): Promise<string> {
    const requestId = globalThis.crypto.randomUUID();
    const requestContextEntries = snapshotWireRequestContext(requestContext);
    const replyTopic = `${this.#threadTopic(key)}.idle-acceptance.${requestId}`;

    return new Promise<string>((resolve, reject) => {
      let settled = false;
      const finish = (result: { runId: string } | { error: Error }) => {
        if (settled) return;
        settled = true;
        clearTimeout(timeout);
        if ('error' in result) reject(result.error);
        else resolve(result.runId);
        releaseReplyTopic(pubsub, replyTopic, onReply);
      };
      const onReply: EventCallback = withAck(event => {
        const data = event.data as AgentThreadIdleSignalAcceptanceEvent | undefined;
        if (!data || data.requestId !== requestId || data.sourceId !== targetSourceId) return;
        if (data.type === 'idle-signal-rejected') {
          finish({
            error: data.preAdmission ? new ClaimedOwnerPreAdmissionError(data.error) : new Error(data.error),
          });
          return;
        }
        if (data.type === 'idle-signal-accepted') {
          finish({ runId: data.runId });
        }
      });
      // Absolute deadline carried on the request so a responder that receives
      // it late (backlog replay, redelivery) drops it instead of starting a run
      // this caller has already reported as timed out.
      const expiresAt = Date.now() + AGENT_THREAD_OWNER_ACCEPTANCE_TIMEOUT_MS;
      const timeout = setTimeout(
        () => finish({ error: new Error(`Claimed thread owner did not accept signal for ${describeThreadKey(key)}`) }),
        AGENT_THREAD_OWNER_ACCEPTANCE_TIMEOUT_MS,
      );

      // This event can reach a claimed owner in another process. Besides the
      // signal, the request/reply ids and the timeout, it carries a JSON-safe
      // snapshot of the caller's request context, so the owner's run sees the
      // caller's request-scoped values as a locally claimed owner's does (see
      // `#startClaimedIdleRun`). The live context is an open map that may hold
      // non-serializable values; the snapshot keeps only what survives JSON and
      // never the auth token.
      void pubsub
        .subscribe(replyTopic, onReply)
        .then(() => {
          // If the acceptance timeout already settled the request, the reply
          // topic has been released and the caller has its timeout error.
          // Publishing now would recreate the topic and enqueue a signal the
          // caller will never see accepted, and the subscribe that just
          // finished may have attached the callback after the release — so
          // release again instead.
          if (settled) {
            releaseReplyTopic(pubsub, replyTopic, onReply);
            return;
          }
          return this.#publishAndWait(pubsub, key, {
            type: 'idle-signal-enqueued',
            runId,
            signal: this.#serializeSignal(signal),
            sourceId: this.#getSourceId(),
            requestId,
            replyTopic,
            targetSourceId,
            expiresAt,
            ...(waitForIdle ? {} : { joinActiveRun: true }),
            ...(!waitForIdle && joinSignal ? { joinSignal: this.#serializeSignal(joinSignal) } : {}),
            ...(!waitForIdle && expireWithRun ? { expireWithRun: true } : {}),
            ...(requestContextEntries ? { requestContextEntries } : {}),
          });
        })
        .catch(error => finish({ error: getErrorFromUnknown(error) }));
    });
  }

  async #deliverAfterClaimedOwnerDiscovery<OUTPUT>(
    pubsub: PubSub,
    key: string,
    runId: string,
    signal: CreatedAgentSignal,
    discovery: Promise<string | undefined>,
    onNoOwner?: () => void,
    onPreAdmissionFailure?: () => void,
    rejectFullLogicalMessageIdentity = false,
    onIdleSignalDiscarded?: () => void,
    waitForIdle = false,
    joinSignal?: CreatedAgentSignal,
    requestContext?: RequestContext,
    expireWithRun = false,
  ): Promise<SendAgentSignalAccepted<OUTPUT>> {
    const claimedOwnerSourceId = await discovery;
    if (!claimedOwnerSourceId) {
      onNoOwner?.();
      throw new Error(
        `No claimed thread owner responded for ${describeThreadKey(key)} within ${AGENT_THREAD_WAKE_OWNER_DISCOVERY_DEADLINE_MS}ms`,
      );
    }
    if (rejectFullLogicalMessageIdentity) {
      onIdleSignalDiscarded?.();
      onPreAdmissionFailure?.();
      return { action: 'discard' as const };
    }
    let acceptedRunId: string;
    try {
      acceptedRunId = await this.#deliverToClaimedThreadOwner(
        pubsub,
        key,
        runId,
        signal,
        claimedOwnerSourceId,
        waitForIdle,
        joinSignal,
        requestContext,
        expireWithRun,
      );
    } catch (error) {
      if (error instanceof ClaimedOwnerPreAdmissionError) onPreAdmissionFailure?.();
      throw error;
    }
    return { action: 'deliver', runId: acceptedRunId };
  }

  async #findClaimedThreadOwnerWithRetry(pubsub: PubSub, key: string): Promise<string | undefined> {
    const deadline = Date.now() + AGENT_THREAD_WAKE_OWNER_DISCOVERY_DEADLINE_MS;
    let attemptTimeoutMs = AGENT_THREAD_OWNER_DISCOVERY_TIMEOUT_MS;
    while (true) {
      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) return undefined;
      const attemptMs = Math.min(attemptTimeoutMs, remainingMs);
      const attemptStartedAt = Date.now();
      const sourceId = await this.#findClaimedThreadOwner(pubsub, key, {
        includeLocal: false,
        timeoutMs: attemptMs,
      });
      if (sourceId) return sourceId;
      // A PubSub subscribe/publish failure settles the attempt immediately;
      // wait out the rest of its window so retries stay paced.
      const unusedMs = attemptMs - (Date.now() - attemptStartedAt);
      if (unusedMs > 0) await new Promise(resolve => setTimeout(resolve, unusedMs));
      // Stop when this window ran to the deadline. Rereading Date.now() here can come up a
      // millisecond short, since timers can fire just before it reaches their due time.
      if (attemptStartedAt + attemptMs >= deadline) return undefined;
      attemptTimeoutMs *= 2;
    }
  }

  async #findClaimedThreadOwner(
    pubsub: PubSub,
    key: string,
    options?: { includeLocal?: boolean; intent?: 'claim'; targetSourceId?: string; timeoutMs?: number },
  ): Promise<string | undefined> {
    const hasLocalOwner = this.#getState(pubsub).claimedThreadOwners.has(key);
    if (options?.includeLocal !== false && hasLocalOwner) {
      return this.#getSourceId();
    }

    const requestId = globalThis.crypto.randomUUID();
    const replyTopic = `${AGENT_THREAD_OWNER_DISCOVERY_TOPIC}.${requestId}`;

    return new Promise<string | undefined>(resolve => {
      let settled = false;
      const finish = (sourceId?: string) => {
        if (settled) return;
        settled = true;
        clearTimeout(timeout);
        resolve(sourceId);
        releaseReplyTopic(pubsub, replyTopic, onReply);
      };
      const onReply: EventCallback = withAck(event => {
        const data = event.data as AgentThreadOwnerDiscoveryEvent | undefined;
        if (data?.type === 'thread-owner-response' && data.key === key && data.requestId === requestId) {
          finish(data.sourceId);
        }
      });
      // Absolute deadline carried on the request; see discoverThreadPeers.
      const timeoutMs = options?.timeoutMs ?? AGENT_THREAD_OWNER_DISCOVERY_TIMEOUT_MS;
      const expiresAt = Date.now() + timeoutMs;
      const timeout = setTimeout(() => finish(), timeoutMs);

      void pubsub
        .subscribe(replyTopic, onReply)
        .then(() => {
          // If the timeout already settled the request, the reply topic has
          // been released. Publishing now would invite replies that recreate
          // it, and the subscribe that just finished may have attached the
          // callback after the release — so release again instead.
          if (settled) {
            releaseReplyTopic(pubsub, replyTopic, onReply);
            return;
          }
          return pubsub.publish(AGENT_THREAD_OWNER_DISCOVERY_TOPIC, {
            type: 'thread-owner-request',
            runId: requestId,
            data: {
              type: 'thread-owner-request',
              key,
              requestId,
              replyTopic,
              sourceId: this.#getSourceId(),
              expiresAt,
              ...(options?.intent ? { intent: options.intent } : {}),
              ...(options?.targetSourceId ? { targetSourceId: options.targetSourceId } : {}),
            },
          });
        })
        .catch(() => finish());
    });
  }

  #withBroadcastStream<OUTPUT>(
    output: MastraModelOutput<OUTPUT>,
    pubsub: PubSub | undefined,
    key: string,
    streamId: string,
    resumed = false,
    // Read per part: a run continued across suspension takes the resuming claim's generation.
    getGeneration?: () => number | undefined,
    // The run's producers write this stream to the thread: the pump only feeds local subscribers and bookkeeping.
    produced = false,
  ) {
    const runtime = this;

    const parts: unknown[] = [];
    // Parts already dropped from the front of `parts`; reader positions are absolute.
    let dropped = 0;
    let published = 0;
    const readers = new Set<{ index: number }>();
    let startPart: unknown;
    // The last error part broadcast: why the run failed, kept with its outcome.
    let failurePart: unknown;
    const waiters = new Set<() => void>();
    let started = false;
    let done = false;
    let forceStopped = false;
    let abortRequested = false;
    let cancelled = false;
    const visibleToolCallIds = new Set<string>();
    let failed = false;
    let publishedTerminal = false;
    /** Cancels whichever source shape the drain loop is attached to. */
    let cancelSource: (() => Promise<void>) | undefined;
    let suspensionBoundaryHandler: (() => Promise<void>) | undefined;
    let abortTimer: ReturnType<typeof setTimeout> | undefined;
    let resolveBroadcast!: () => void;
    let rejectBroadcast!: (error: unknown) => void;
    const broadcastCompletion = new Promise<void>((resolve, reject) => {
      resolveBroadcast = resolve;
      rejectBroadcast = reject;
    });
    // A local view can start the broadcast before anyone waits on it (its registration still pending), and the
    // broadcast can fail before then: observed from the start, so that failure is no unhandled rejection. Callers that
    // await it still receive the rejection.
    void broadcastCompletion.catch(() => {});
    // Never-rejecting twin of `broadcastCompletion`, settled at exactly the same
    // points. Terminal publishes and rollbacks gate on this so a fail-closed
    // publish error cannot turn a `void`-ed gate into an unhandled rejection;
    // callers that must observe the error keep awaiting `broadcastCompletion`.
    let stopSaveListener: (() => void) | undefined;
    let startSaveListener: () => void;
    // Resolves once the broadcast pump has drained the source stream AND every
    // stream-part publish has completed. Terminal events (`run-completed` /
    // `run-suspended`) must wait on this: publishing the terminal event while
    // part publishes are still in flight lets it overtake them on the wire,
    // and a subscriber that deferred the run would flush an empty buffer and
    // then drop the late-arriving parts.
    let resolveBroadcastFinished!: () => void;
    const broadcastFinished = new Promise<void>(resolve => {
      resolveBroadcastFinished = resolve;
    });
    let broadcastSettled = false;
    let broadcastError: unknown;
    let hasBroadcastError = false;
    const settleBroadcast = () => {
      if (broadcastSettled) return;
      broadcastSettled = true;
      if (abortTimer !== undefined) {
        clearTimeout(abortTimer);
        abortTimer = undefined;
      }
      resolveBroadcastFinished();
      if (hasBroadcastError) rejectBroadcast(broadcastError);
      else resolveBroadcast();
    };
    let error: unknown;
    // Presence-tracked separately: a source that throws a FALSY value
    // (undefined/null/0/'') must still fail the subscriber stream instead of
    // silently closing it (PF-802 / PR #204 review).
    let hasError = false;

    const wake = () => {
      const pending = [...waiters];
      waiters.clear();
      for (const waiter of pending) waiter();
    };

    // A real `MastraModelOutput` exposes `fullStream` as an evented getter that
    // yields a fresh independent stream on every access, so the drain loop can
    // read it lazily without competing with the caller. The synthetic
    // persisted-signal output (#broadcastPersistedSignal) instead defines
    // `fullStream` as a one-shot OWN-PROPERTY ReadableStream that only one
    // consumer can drain. Capture that single stream up front so the drain owns
    // it and subscribers replay the shared buffer instead of racing the drain.
    const ownFullStream = Object.prototype.hasOwnProperty.call(output, 'fullStream');
    const capturedSource = ownFullStream ? (output.fullStream as any) : undefined;

    // The tool terminals of this stream's run, taken from the parts as the source is read, ahead of their
    // publication (see `captureToolTerminals`). Per call id, the first terminal, or null once a `tool-call` under
    // that id came first: what follows it belongs to a call no earlier segment started.
    let toolTerminalCapture: { terminals: Map<string, unknown>; settle: () => void } | undefined;
    // Set while the drain reads the source; the reader settles the capture when it stops.
    let readingSource = false;
    // Set once the run's registration failed (`recover`): the reader no longer waits for publication.
    let recovering = false;
    let onRecover: (() => void) | undefined;
    // Set once the segment failed on a publication that did not settle in time, or on a backlog past its bound: no
    // part goes out after that, not even one whose publication was already in flight.
    let segmentFenced = false;
    // Calls this stream started before an abort was requested, as the pump tracks them (`visibleToolCallIds`).
    const capturedVisibleToolCallIds = new Set<string>();
    const captureToolTerminalPart = (rawPart: unknown) => {
      const capture = toolTerminalCapture;
      if (!capture || runtime.#getState(pubsub).unregisteredStreamIds.has(streamId)) return;
      const typed = rawPart as { type?: string; runId?: string; payload?: { toolCallId?: unknown } } | null;
      const toolCallId = typed?.payload?.toolCallId;
      if (typeof toolCallId !== 'string' || (typed!.runId ?? output.runId) !== output.runId) return;
      const settlesTool = typed!.type === 'tool-result' || typed!.type === 'tool-error';
      // The pump drops the same parts once an abort is requested.
      if (abortRequested && !(settlesTool && capturedVisibleToolCallIds.has(toolCallId))) return;
      if (typed!.type === 'tool-call') {
        capturedVisibleToolCallIds.add(toolCallId);
        if (!capture.terminals.has(toolCallId)) capture.terminals.set(toolCallId, null);
        return;
      }
      if (!settlesTool && typed!.type !== 'tool-output-denied') return;
      // A terminal an output processor moved to another call, or turned into another outcome, ends no call: it
      // leaves the slot of the call it names to that call's own terminal.
      if (misattributesToolTerminal(rawPart)) return;
      if (settlesTool) capturedVisibleToolCallIds.delete(toolCallId);
      // As subscribers receive it: after the run's output processors and transform, sanitized like a broadcast part,
      // and copied as it is now (see `detachToolTerminal`): a processor or transform that keeps the part it put out and
      // changes it later (its call id, say) changes nothing the capture holds.
      if (!capture.terminals.has(toolCallId)) {
        capture.terminals.set(toolCallId, detachToolTerminal(sanitizeBroadcastPart(rawPart)));
      }
    };

    let needsStart = resumed;
    const emitPart = async (streamedPart: unknown): Promise<void> => {
      if (forceStopped || segmentFenced) return;
      // A tool terminal goes out, and into the replay buffer later readers read, as a copy taken now, when it is
      // checked (see `detachToolTerminal`): an output processor or stream transform that keeps the part it put out and
      // changes it later (its call id, say) changes nothing a subscriber reads, however late it reads.
      const rawPart = detachToolTerminal(streamedPart);
      // A stream whose registration failed is unknown to followers, and the run it would have resumed is still parked:
      // none of its parts go out, nor to sessions in this process that attached while the registration was pending.
      // Only the end of the broadcast is kept, so the stream's end can still be announced.
      if (runtime.#getState(pubsub).unregisteredStreamIds.has(streamId)) {
        if ((rawPart as { type?: string } | null | undefined)?.type === 'error') {
          failed = true;
          resolveBroadcastFinished();
          // A session that attached while the registration was pending learns the stream failed now, not only once the
          // source stream ends.
          wake();
        }
        return;
      }
      // Nor does a terminal an output processor moved to another call or outcome go out: it would end a call it
      // did not come from (see `misattributesToolTerminal`). For the run's subscribers, the processors withheld it.
      if (misattributesToolTerminal(rawPart)) return;
      startSaveListener();
      if (needsStart) {
        needsStart = false;
        // A resumed half of a run doesn't emit its own `start`, and the first
        // half's is dropped once saved. Open the resumed half so subscribers
        // (and joiners) see the run running again.
        if ((rawPart as { type?: string } | null | undefined)?.type !== 'start') {
          await emitPart({
            type: 'start',
            runId: output.runId,
            from: ChunkFrom.AGENT,
            payload: { messageId: output.messageId },
          });
          if (segmentFenced) return;
        }
      }
      let isSuspensionBoundary = false;
      if (rawPart && typeof rawPart === 'object' && 'type' in rawPart) {
        const typedPart = rawPart as { type?: string; payload?: { toolCallId?: string; toolName?: string } };
        const toolCallId = typedPart.payload?.toolCallId;
        const settlingVisibleTool =
          (typedPart.type === 'tool-result' || typedPart.type === 'tool-error') &&
          toolCallId !== undefined &&
          visibleToolCallIds.has(toolCallId);
        if (abortRequested && !settlingVisibleTool && typedPart.type !== 'abort') return;
        if (!abortRequested && typedPart.type === 'tool-call' && toolCallId !== undefined) {
          visibleToolCallIds.add(toolCallId);
        } else if (settlingVisibleTool) {
          visibleToolCallIds.delete(toolCallId!);
        }
        if (typedPart.type === 'tool-call-approval' || typedPart.type === 'tool-call-suspended') {
          isSuspensionBoundary = true;
          runtime.#markRunSuspending(runtime.#getState(pubsub), output.runId, streamId, {
            toolCallId: typedPart.payload?.toolCallId,
            toolName: typedPart.payload?.toolName,
            kind: typedPart.type === 'tool-call-approval' ? 'approval' : 'generic-tool',
          });
        }
      }
      let part = sanitizeBroadcastPart(rawPart);
      const producedAt = getChunkProducedAt(rawPart) ?? Date.now();
      // Say why a run stopped when it lost its thread lease, so a subscriber can show more than "aborted".
      if ((part as { type?: string } | null)?.type === 'abort') {
        const runState = runtime.#getState(pubsub);
        if (runState.leaseLostRunIds.delete(output.runId)) {
          const abortPart = part as { payload?: Record<string, unknown> };
          part = { ...abortPart, payload: { ...abortPart.payload, reason: THREAD_LEASE_LOST_ABORT_REASON } };
        }
      } else if (
        (part as { type?: string } | null)?.type === 'finish' &&
        (part as { payload?: { stepResult?: { reason?: string } } }).payload?.stepResult?.reason === 'abort'
      ) {
        // Fork (PF-6640 sync, PF-2246): upstream lets a lease-lost run the loop stopped at a step boundary
        // end with `finish` (reason `abort`), not an abort chunk, so subscribers saw it complete. Rewrite it to
        // the abort chunk with the reason. Recorded in run-recovery.md; drop if upstream fixes it.
        const runState = runtime.#getState(pubsub);
        if (runState.leaseLostRunIds.delete(output.runId)) {
          part = {
            type: 'abort',
            runId: output.runId,
            from: (part as { from?: unknown }).from,
            payload: { reason: THREAD_LEASE_LOST_ABORT_REASON },
          } as typeof part;
        }
      }
      stampPartProducedAt(part, producedAt);
      parts.push(part);
      if ((part as { type?: string } | null | undefined)?.type === 'start') startPart = part;
      const partType = (part as { type?: string } | null | undefined)?.type;
      // Wake same-runtime replay subscribers before awaiting distributed
      // publication. A lifecycle abort may be published by a concurrently
      // settling completion watcher; local subscribers must not wait for the
      // broker round trip before observing the authoritative tool terminal.
      wake();
      if (partType === 'error') failurePart = part;
      // A produced stream's parts reach followers from the processes that produced them, ahead of this copy: the
      // pump still reads every part, because local subscribers read this buffer and the run's local end waits for
      // the pump, but it publishes none of them.
      const deliveredSignalId = userMessageSignalId(part);
      if (deliveredSignalId && !produced) {
        await runtime.#publishAndWait(pubsub, key, { type: 'user-message-delivered', signalId: deliveredSignalId });
        if (segmentFenced) return;
      }
      // Shutdown already announced this run's end; a later part would make observers track the stream again.
      if (!produced && runtime.#getState(pubsub).shutdownStreams.get(streamId) !== 'ended') {
        await runtime.#publishAndWait(pubsub, key, {
          type: 'stream-part',
          runId: output.runId,
          streamId,
          part,
          sourceId: runtime.#getSourceId(),
          leaseOwner:
            runtime.#getState(pubsub).threadRunsByStreamId.get(streamId)?.leaseOwner ??
            runtime.#threadLeaseOwner(pubsub, output.runId, getGeneration?.()),
          generation: getGeneration?.(),
          producedAt,
          // `start` and prompts stay on the topic until the run is trimmed as a
          // whole, so a subscriber joining mid-run still sees the run begin.
          ...(partType === 'start' || partType === 'tool-call-approval' || partType === 'tool-call-suspended'
            ? { pinned: true }
            : {}),
        });
      }
      // A publication that settles after its segment failed changes nothing.
      if (segmentFenced) return;
      const typedPart = part as { type?: string; finishReason?: string; payload?: { finishReason?: string } };
      const finishReason = typedPart.finishReason ?? typedPart.payload?.finishReason;
      if (
        typedPart.type === 'error' ||
        typedPart.type === 'abort' ||
        typedPart.type === 'tripwire' ||
        (typedPart.type === 'finish' && finishReason !== 'tool-calls')
      ) {
        publishedTerminal = true;
      }
      published++;
      if (savedAt !== undefined) trimSaved();
      if (isSuspensionBoundary) {
        await suspensionBoundaryHandler?.().catch(() => {});
        stopSaveListener?.();
        stopSaveListener = undefined;
      }
      // An error chunk settles `_waitUntilFinished()` without closing
      // `fullStream` (durable error-recovery keeps consuming), so the pump can
      // stay blocked on `read()` forever. The error chunk is the last part
      // this run broadcasts, and it has now been published — settle the
      // broadcast here so the terminal publish gate (and the lease
      // release/drain behind it) is never stranded on the error path.
      if ((part as { type?: string } | null | undefined)?.type === 'error') {
        failed = true;
        resolveBroadcastFinished();
      }
    };

    const emitPublishedPart = async (part: unknown) => {
      try {
        await emitPart(part);
      } catch (cause) {
        const error =
          cause instanceof AgentThreadOutputDrainError
            ? cause
            : new AgentThreadOutputDrainError(
                'terminal-publish-failed',
                `Failed to publish a stream part for agent thread run ${output.runId}`,
                cause,
              );
        broadcastError = error;
        hasBroadcastError = true;
        throw error;
      }
    };

    // `start` is idempotent and returns the drain-completion promise so callers
    // (registerRun / #broadcastPersistedSignal) can gate `run-completed` on the
    // stream-part broadcast settling (PR #202/#204: publishing completion off
    // `_waitUntilFinished()` alone let remote subscribers observe completion
    // FIRST and ignore the late parts).
    let drain: Promise<void> | undefined;
    const start = (): Promise<void> => {
      if (started) return broadcastCompletion;
      started = true;
      if (forceStopped || cancelled) {
        done = true;
        wake();
        settleBroadcast();
        return broadcastCompletion;
      }
      drain = (async () => {
        try {
          // For getter-based outputs read `output.fullStream` lazily so the
          // evented getter yields a fresh stream for the drain loop, independent
          // of the caller's own access; for own-property one-shot outputs drain
          // the single captured stream.
          const source = ownFullStream
            ? capturedSource
            : ((output.__getUnfilteredFullStream?.() ?? output.fullStream) as ReadableStream<unknown> | undefined);
          if (!source) return;

          // Without a capture open, each branch below reads a part, publishes it, then reads the next one, so the
          // source is never read ahead of publication.
          let next: () => Promise<IteratorResult<unknown>>;
          let release: () => Promise<void>;
          if (typeof source.getReader === 'function') {
            const reader = source.getReader();
            cancelSource = async () => {
              await reader.cancel().catch(() => {});
            };
            if (!toolTerminalCapture) {
              try {
                while (!cancelled) {
                  const { value: part, done: streamDone } = await reader.read();
                  if (streamDone) break;
                  await emitPublishedPart(part);
                }
              } finally {
                reader.releaseLock();
              }
              return;
            }
            next = () => reader.read() as Promise<IteratorResult<unknown>>;
            release = async () => reader.releaseLock();
          } else {
            const iterable = source as AsyncIterable<unknown> | Iterable<unknown>;
            const iterator =
              Symbol.asyncIterator in Object(iterable)
                ? (iterable as AsyncIterable<unknown>)[Symbol.asyncIterator]()
                : (iterable as Iterable<unknown>)[Symbol.iterator]();
            let iteratorClosed = false;
            const closeIterator = async () => {
              if (iteratorClosed) return;
              iteratorClosed = true;
              await iterator.return?.();
            };
            cancelSource = async () => {
              await closeIterator().catch(() => {});
            };
            if (!toolTerminalCapture) {
              try {
                while (!cancelled) {
                  const { value: part, done: streamDone } = await iterator.next();
                  if (streamDone) {
                    iteratorClosed = true;
                    break;
                  }
                  await emitPublishedPart(part);
                }
              } finally {
                if (!iteratorClosed) await closeIterator();
              }
              return;
            }
            next = async () => {
              const result = await iterator.next();
              if (result.done) iteratorClosed = true;
              return result;
            };
            release = closeIterator;
          }

          // With a capture open (`captureToolTerminals`), a reader and the pump below split the drain. While the
          // run's registration is pending, or once it registered, the reader reads a part only after the pump has
          // published the one before, as above. Once the registration failed (`recover`), the reader no longer waits,
          // so a publication that fails or stalls cannot keep the capture from a later part of the stream: it queues
          // each part for the pump, which emits them in order, one publication at a time. A publication that does not
          // settle in time, or a backlog past its bound, fails the segment: the pump stops, its views end, and a
          // publication still in flight changes nothing when it settles. Once the pump stops, the reader keeps reading
          // only for a capture still open, and queues nothing.
          const queued: unknown[] = [];
          let sourceEnded = false;
          let sourceFailure: { error: unknown } | undefined;
          let segmentFailure: AgentThreadOutputDrainError | undefined;
          let pumpStopped = false;
          let publishing = false;
          let wakePump: (() => void) | undefined;
          let wakeReader: (() => void) | undefined;
          const nudgePump = () => {
            const resume = wakePump;
            wakePump = undefined;
            resume?.();
          };
          const nudgeReader = () => {
            const resume = wakeReader;
            wakeReader = undefined;
            resume?.();
          };
          // Ends the wait for the publication in flight, set for that publication only: a failed segment stops
          // waiting for it at once.
          let endPublicationWait: (() => void) | undefined;
          const failSegment = (message: string) => {
            if (segmentFailure) return;
            segmentFailure = new AgentThreadOutputDrainError(
              'terminal-publish-failed',
              `${message} for agent thread run ${output.runId}`,
            );
            broadcastError = segmentFailure;
            hasBroadcastError = true;
            segmentFenced = true;
            pumpStopped = true;
            queued.length = 0;
            endPublicationWait?.();
            nudgePump();
          };
          let publicationTimer: ReturnType<typeof setTimeout> | undefined;
          const boundPublication = () => {
            if (!recovering || !publishing || publicationTimer !== undefined) return;
            publicationTimer = setTimeout(
              () => failSegment('Timed out publishing a stream part'),
              UNREGISTERED_SEGMENT_PUBLICATION_TIMEOUT_MS,
            );
            publicationTimer.unref?.();
          };
          onRecover = () => {
            boundPublication();
            nudgeReader();
          };
          readingSource = true;
          void (async () => {
            try {
              while (!cancelled && !forceStopped && !(pumpStopped && !toolTerminalCapture)) {
                if (!recovering && !pumpStopped && (publishing || queued.length > 0)) {
                  await new Promise<void>(resolve => {
                    wakeReader = resolve;
                  });
                  continue;
                }
                const { value: part, done: streamDone } = await next();
                if (streamDone) break;
                captureToolTerminalPart(part);
                if (pumpStopped) continue;
                if (queued.length >= MAX_UNREGISTERED_SEGMENT_BACKLOG) {
                  failSegment('Stream parts outran their publication');
                  continue;
                }
                queued.push(part);
                nudgePump();
              }
            } catch (caught) {
              sourceFailure = { error: caught };
            } finally {
              await release().catch(() => {});
              readingSource = false;
              toolTerminalCapture?.settle();
              sourceEnded = true;
              nudgePump();
            }
          })();
          try {
            while (!cancelled && !pumpStopped) {
              if (queued.length > 0) {
                const publication = emitPublishedPart(queued.shift());
                // A publication the segment's failure overtook settles unobserved.
                void publication.catch(() => {});
                publishing = true;
                boundPublication();
                try {
                  await new Promise<void>((resolve, reject) => {
                    if (segmentFailure) return resolve();
                    endPublicationWait = resolve;
                    publication.then(resolve, reject);
                  });
                } finally {
                  endPublicationWait = undefined;
                  publishing = false;
                  clearTimeout(publicationTimer);
                  publicationTimer = undefined;
                  nudgeReader();
                }
                continue;
              }
              if (sourceEnded) break;
              await new Promise<void>(resolve => {
                wakePump = resolve;
              });
            }
          } finally {
            pumpStopped = true;
            queued.length = 0;
            onRecover = undefined;
            nudgeReader();
            // Without a capture to serve, nothing reads further: let go of the source as soon as the pump stops,
            // without waiting for a read in progress.
            if (!toolTerminalCapture) void release().catch(() => {});
          }
          if (segmentFailure) throw segmentFailure;
          if (sourceFailure) throw sourceFailure.error;
        } catch (caught) {
          // Abort-time source rejection is the provider's cancellation boundary,
          // not a competing subscriber error. Preserve buffered tool terminals
          // and close replay views so they synthesize the authoritative abort.
          if (!abortRequested || hasBroadcastError) {
            error = caught;
            hasError = true;
            failed = true;
          }
        } finally {
          done = true;
          wake();
          settleBroadcast();
        }
      })();
      void drain.catch(() => {});
      return broadcastCompletion;
    };

    const markAbortRequested = () => {
      abortRequested = true;
    };

    const abortBroadcast = (): Promise<void> => {
      markAbortRequested();
      if (done || forceStopped) {
        settleBroadcast();
        return broadcastCompletion;
      }
      if (abortTimer === undefined) {
        abortTimer = setTimeout(() => {
          abortTimer = undefined;
          forceStopped = true;
          done = true;
          toolTerminalCapture?.settle();
          wake();
          // The producer may ignore cancellation; its detached source must not
          // keep the thread terminal/output-drain barriers pending.
          void cancelSource?.();
          settleBroadcast();
        }, ABORT_OUTPUT_DRAIN_GRACE_MS);
        abortTimer.unref?.();
      }
      return broadcastCompletion;
    };

    /**
     * Roll back a registration that lost its ownership claim: stop the pump and
     * do not return until any in-flight publish has drained, so no later part
     * can land under a stream id the successor now owns.
     */
    const cancel = async () => {
      if (cancelled) return;
      cancelled = true;
      if (!started) {
        done = true;
        wake();
        settleBroadcast();
        return;
      }
      await cancelSource?.();
      await broadcastFinished;
    };

    // Messages saved mid-run (e.g. at each step) already hold every part up to
    // the last finished step: drop those parts from the topic and, once every
    // open reader has passed them, from this buffer.
    // Latest save not yet fully trimmed; publishing can lag behind the save.
    let savedAt: number | undefined;
    let trimmedThrough = -1;
    const trimSaved = () => {
      if (savedAt === undefined) return;
      let cutoff = -1;
      let cutoffAt: number | undefined;
      for (let i = dropped; i < published; i++) {
        const part = parts[i - dropped] as { type?: string } | undefined;
        const at = getPartProducedAt(part);
        if (at === undefined || at > savedAt) {
          // Saves at a step's end (savePerStep) start before its step-finish is
          // produced: every part of the step is saved, only the marker is newer.
          if (at !== undefined && part?.type === 'step-finish' && i > cutoff + 1) {
            cutoff = i;
            cutoffAt = at;
          }
          savedAt = undefined;
          break;
        }
        if (part?.type === 'step-finish') {
          cutoff = i;
          cutoffAt = at;
        }
      }
      if (cutoffAt === undefined || cutoff <= trimmedThrough) return;
      trimmedThrough = cutoff;
      // The topic holds a produced stream's parts as its producers wrote them, which this process does not track.
      if (!produced) {
        void runtime.#getPubSub(pubsub)
          .trimTopic(runtime.#threadTopic(key), { runId: output.runId, producedBefore: cutoffAt })
          .catch(() => {});
      }
      let keep = cutoff + 1;
      for (const reader of readers) keep = Math.min(keep, reader.index);
      for (let i = dropped; i < keep; i++) {
        const type = (parts[i - dropped] as { type?: string } | undefined)?.type;
        if (type === 'tool-call-approval' || type === 'tool-call-suspended') {
          keep = i;
          break;
        }
      }
      if (keep > dropped) {
        parts.splice(0, keep - dropped);
        dropped = keep;
      }
    };
    const { threadId: savedThreadId, resourceId: savedResourceId } = runtime.#parseThreadKey(key);
    startSaveListener = () => {
      // Once the broadcast has finished (including the error path, where the pump
      // keeps reading), nothing would stop a listener attached here.
      if (stopSaveListener || done || failed || cancelled) return;
      stopSaveListener = onThreadMessagesSaved({ threadId: savedThreadId, resourceId: savedResourceId }, at => {
        savedAt = Math.max(savedAt ?? at, at);
        trimSaved();
      });
    };
    startSaveListener();
    void broadcastFinished.then(() => {
      stopSaveListener?.();
      stopSaveListener = undefined;
    });

    const createStream = () => {
      // A subscriber that joins late starts after parts already dropped as
      // saved, but still gets the run's `start`.
      const reader = { index: dropped };
      let pendingStart = dropped > 0 ? startPart : undefined;
      let closed = false;
      let waiter: (() => void) | undefined;
      readers.add(reader);
      const stream = new ReadableStream({
        async pull(controller) {
          void start();
          while (!closed) {
            if (pendingStart !== undefined) {
              controller.enqueue(pendingStart);
              pendingStart = undefined;
              return;
            }
            if (reader.index < dropped) reader.index = dropped;
            if (reader.index - dropped < parts.length) {
              controller.enqueue(parts[reader.index++ - dropped]);
              return;
            }
            if (hasError) {
              controller.error(error);
              return;
            }
            if (done) {
              readers.delete(reader);
              controller.close();
              return;
            }
            await new Promise<void>(resolve => {
              waiter = resolve;
              waiters.add(resolve);
            });
            if (waiter) {
              waiters.delete(waiter);
              waiter = undefined;
            }
          }
        },
        cancel() {
          closed = true;
          readers.delete(reader);
          if (waiter) {
            waiters.delete(waiter);
            waiter();
            waiter = undefined;
          }
        },
      });
      return stream;
    };

    return {
      output,
      createSubscriberStream: createStream,
      startBroadcast: start,
      markAbortRequested,
      abortBroadcast,
      cancelBroadcast: cancel,
      canContinueBroadcast: () => started && !done && !cancelled && !failed,
      setSuspensionBoundaryHandler: (handler: () => Promise<void>) => {
        suspensionBoundaryHandler = handler;
      },
      didPublishTerminal: () => publishedTerminal,
      broadcastFinished,
      failurePart: () => failurePart,
      /**
       * The tool results, tool errors and declined approvals this stream carries in its own run, by call id: the
       * first for each id, as subscribers receive it (after the run's output processors and transform), and none
       * for an id once a `tool-call` under it came first. A part counts only for a call the segment's loop settled
       * for the part's tool with a terminal of the part's type, as the loop recorded it out of band
       * (`_settledToolCall`): a processor or transform that gives a part another call's id, another tool's name or
       * another type cannot end a call the batch did not settle so, whatever content it puts in the part. Taken as the source is read. Once the registration failed
       * (`recover`), the source is read ahead of publication, so a segment whose publication fails, or stalls,
       * still has them; until then it is read part by part as it is published, and a registered segment
       * (`discard`) keeps none. Settles when the source ends or the stream stops, or through `endUnlessReading`
       * when no read is in progress (a broadcast that never started). Call before the broadcast starts.
       */
      captureToolTerminals: () => {
        let resolveTerminals!: (terminals: ReadonlyMap<string, unknown>) => void;
        const terminals = new Promise<ReadonlyMap<string, unknown>>(resolve => {
          resolveTerminals = resolve;
        });
        const capture: { terminals: Map<string, unknown>; settle: () => void } = {
          terminals: new Map<string, unknown>(),
          settle: () => {
            if (toolTerminalCapture === capture) toolTerminalCapture = undefined;
            resolveTerminals(
              new Map(
                [...capture.terminals].filter(([toolCallId, part]) => {
                  if (part === null) return false;
                  const settled = output._settledToolCall?.(toolCallId);
                  // The captured copy names the call it is kept under, and the loop settled that call for its tool
                  // with a terminal of its type.
                  const identity = toolTerminalIdentity(part);
                  return (
                    settled !== undefined &&
                    identity !== undefined &&
                    identity.toolCallId === toolCallId &&
                    identity.type === settled.type &&
                    identity.toolName === settled.toolName &&
                    !misattributesToolTerminal(part)
                  );
                }),
              ),
            );
          },
        };
        toolTerminalCapture = capture;
        return {
          terminals,
          endUnlessReading: () => {
            if (!readingSource) capture.settle();
          },
          /** The run registered: its subscribers receive its terminals, and its stream is read only as published. */
          discard: () => {
            if (toolTerminalCapture === capture) toolTerminalCapture = undefined;
            resolveTerminals(new Map());
          },
          /** The run's registration failed: read the stream to its end, ahead of publication, which is bounded. */
          recover: () => {
            recovering = true;
            onRecover?.();
          },
        };
      },
    };
  }

  #getThreadTarget(options?: { memory?: AgentExecutionOptions<any>['memory']; requestContext?: RequestContext }) {
    const thread = options?.memory?.thread;
    const threadId =
      (options?.requestContext?.get(MASTRA_THREAD_ID_KEY) as string | undefined) ||
      (typeof thread === 'string' ? thread : thread?.id);
    const resourceId =
      (options?.requestContext?.get(MASTRA_RESOURCE_ID_KEY) as string | undefined) || options?.memory?.resource;

    return { threadId, resourceId };
  }

  prepareRunOptions<OUTPUT>(
    options: AgentExecutionOptions<OUTPUT>,
    pubsub?: PubSub,
    agent?: Agent<any, any, any, any>,
    // Upstream (#27791): drops an aborted suspended run's stored rows; see PreparedThreadRun.cleanupAbortedRun.
    cleanupAbortedRun?: () => Promise<boolean>,
  ): AgentExecutionOptions<OUTPUT> {
    if (hasReadOnlyMemory(options)) return options;
    // Upstream (#26188): threadless runs are prepared too, so they can be aborted by run id.
    if (!options.runId) return options;
    const { threadId, resourceId } = this.#getThreadTarget(options);
    const key = threadId ? this.#threadKey(resourceId, threadId) : undefined;

    const state = this.#getState(pubsub);
    const abortController = new AbortController();
    const upstreamAbortSignal = options.abortSignal;
    const abort = () => abortController.abort(upstreamAbortSignal?.reason);
    if (upstreamAbortSignal?.aborted) {
      abort();
    } else {
      upstreamAbortSignal?.addEventListener('abort', abort, { once: true });
    }

    const preparedRun: PreparedThreadRun = {
      ...(key ? { threadKey: key } : {}),
      abortController,
      cleanup: () => upstreamAbortSignal?.removeEventListener('abort', abort),
      ...(agent
        ? { abortHandoff: { agent, streamOptions: options as AgentThreadRunRecord<any>['streamOptions'] } }
        : {}),
      cleanupAbortedRun,
    };
    state.preparedRunsById.set(options.runId, preparedRun);
    this.#preparedRunsByAbortSignal.set(abortController.signal, preparedRun);
    if (key) this.#ensureThreadControlSubscription(state, pubsub, key);

    if (state.abortedRunIds.has(options.runId)) {
      abort();
    }

    const requestContext = options.requestContext;
    const controllerContext = requestContext?.get('controller');
    if (requestContext && typeof controllerContext === 'object' && controllerContext !== null) {
      const preparedRequestContext = new RequestContext(requestContext.entries());
      // A run started from another run's context reads its own model and pins, not that run's.
      const runControllerContext = claimControllerRunContext(preparedRequestContext, controllerContext, options.runId);
      preparedRequestContext.set('controller', { ...runControllerContext, abortSignal: abortController.signal });
      return {
        ...options,
        abortSignal: abortController.signal,
        requestContext: preparedRequestContext,
      };
    }

    return {
      ...options,
      abortSignal: abortController.signal,
    };
  }

  reserveRun<OUTPUT>(
    options: AgentExecutionOptions<OUTPUT>,
    pubsub?: PubSub,
    agentId?: string,
    reserveOptions?: { claimedResume?: boolean },
  ): (() => void) | undefined {
    if (hasReadOnlyMemory(options)) return;

    const { threadId, resourceId } = this.#getThreadTarget(options);
    const runId = options.runId;
    if (!threadId || !runId) return;

    const state = this.#getState(pubsub);
    const key = this.#threadKey(resourceId, threadId);
    // An approval resume reuses the suspended run's id; drop its retained record
    // so the reservation can re-establish it on the same thread (upstream parity).
    this.#clearApprovalSuspendedRunForResume(state, runId, key);
    if (
      reserveOptions?.claimedResume &&
      state.activeThreadRunIds.get(key) === runId &&
      !state.threadRunsById.has(runId) &&
      state.threadKeysByRunId.get(runId) !== key
    ) {
      // This process already won the atomic storage claim for `runId` while only a
      // remote observation of the same run occupies the local active slot (even if
      // `run-suspended` lagged over pubsub). Clear the stale remote observation so
      // the claimed resume can reserve the thread without waiting on itself.
      state.activeThreadRunIds.delete(key);
      state.activeThreadStreamIds.delete(key);
    }
    const existingKey = state.threadKeysByRunId.get(runId) ?? state.pendingIdleThreadKeysByRunId.get(runId);
    if (existingKey) {
      const reservedAgentId = state.reservedAgentIdsByRunId.get(runId);
      const ownsExistingReservation =
        existingKey === key &&
        Boolean(agentId) &&
        reservedAgentId === agentId &&
        Boolean((options as { _threadRunReservationOwner?: unknown })._threadRunReservationOwner);
      if (!ownsExistingReservation) {
        throw new Error(
          existingKey === key
            ? `Agent thread run id "${runId}" is already reserved`
            : `Agent thread run id "${runId}" is already reserved for another thread`,
        );
      }
      this.#forgetRejectedRunError(state, runId);
      const existingToken = this.#reservationScopedOwnerKey(state, runId);
      let released = false;
      return () => {
        if (released) return;
        released = true;
        if (state.reservationOwnerTokensByRunId.get(runId) !== existingToken) return;
        this.#releaseReservedRun(state, pubsub, key, runId, {
          cleanupPrepared: true,
          clearAbort: true,
          rejectOutputWaiters: true,
        });
      };
    }
    const inflightIdleKey = state.inflightIdleThreadKeysByRunId.get(runId);
    let ownsInflightIdle = false;
    if (inflightIdleKey) {
      ownsInflightIdle =
        inflightIdleKey === key &&
        Boolean(agentId) &&
        state.inflightIdleAgentIdsByRunId.get(runId) === agentId &&
        Boolean((options as { _threadRunInflightIdleOwner?: unknown })._threadRunInflightIdleOwner);
      if (!ownsInflightIdle) {
        throw new Error(
          inflightIdleKey === key
            ? `Agent thread run id "${runId}" is already reserved`
            : `Agent thread run id "${runId}" is already reserved for another thread`,
        );
      }
    }
    if (state.activeThreadRunIds.has(key)) return;

    if (ownsInflightIdle) {
      state.inflightIdleThreadKeysByRunId.delete(runId);
      state.inflightIdleAgentIdsByRunId.delete(runId);
    }
    this.#forgetRejectedRunError(state, runId);
    state.activeThreadRunIds.set(key, runId);
    state.threadKeysByRunId.set(runId, key);
    const ownerToken = globalThis.crypto.randomUUID();
    state.reservationOwnerTokensByRunId.set(runId, ownerToken);
    if (agentId) {
      state.reservedAgentIdsByRunId.set(runId, agentId);
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      if (state.reservationOwnerTokensByRunId.get(runId) !== ownerToken) return;
      this.#releaseReservedRun(state, pubsub, key, runId, {
        cleanupPrepared: true,
        clearAbort: true,
        rejectOutputWaiters: true,
      });
    };
  }

  /**
   * Hold a start's reservation across a signal marker write or thread rollback.
   * If preparation already lost its reservation, neither write is safe.
   */
  beginPreparationWrite(runId: string, pubsub?: PubSub): (() => void) | undefined {
    const state = this.#getState(pubsub);
    const key = state.threadKeysByRunId.get(runId);
    if (!key || state.activeThreadRunIds.get(key) !== runId) return undefined;

    const writes = state.preparationWritesByRunId;
    const write = writes.get(runId) ?? { key, pending: 0, aborted: false };
    write.pending++;
    writes.set(runId, write);
    return () => {
      // A stale completion must never release a newer reservation of the same public id.
      if (writes.get(runId) !== write || --write.pending > 0) return;
      writes.delete(runId);
      if (!write.aborted || state.threadKeysByRunId.get(runId) !== key || state.activeThreadRunIds.get(key) !== runId) {
        return;
      }
      // The write or close may have outlasted the bounded abort cache. Keep the decision visible
      // to the rest of preparation after we remove the in-flight write.
      if (!state.abortedRunIds.has(runId)) this.#rememberAbortedRun(state, runId);
      this.#releaseReservedRun(state, pubsub, key, runId, {
        cleanupPrepared: true,
        rejectOutputWaiters: true,
        preserveQueuedInput: state.startingQueuedRunIds.has(runId),
      });
    };
  }

  /**
   * Bind a preparation attempt to its current reservation so cancellation stays visible
   * for the entire lifetime of the attempt (even past abort tombstone TTL/eviction), and
   * storage writes during preparation can only run while this exact reservation is still active.
   */
  trackPreparationAbort(
    runId: string,
    pubsub?: PubSub,
  ): {
    isAborted: () => boolean;
    beginWrite: () => (() => void) | undefined;
    onAbortCleanup: (cleanup: () => Promise<void>) => void;
    finish: () => void;
  } {
    const state = this.#getState(pubsub);
    const key = state.threadKeysByRunId.get(runId);
    const ownerToken = key ? this.#reservationScopedOwnerKey(state, runId) : undefined;
    const attempt = {
      key: key ?? '',
      aborted: this.isRunAborted(runId, pubsub),
      abortCleanups: [] as Array<() => Promise<void>>,
    };
    if (key && !attempt.aborted) {
      const attempts = state.preparationAttemptsByRunId.get(runId) ?? new Set();
      attempts.add(attempt);
      state.preparationAttemptsByRunId.set(runId, attempts);
    }
    return {
      isAborted: () => attempt.aborted || this.isRunAborted(runId, pubsub),
      beginWrite: () => {
        if (attempt.aborted || !key) return undefined;
        if (ownerToken !== undefined && state.reservationOwnerTokensByRunId.get(runId) !== ownerToken) {
          return undefined;
        }
        return this.beginPreparationWrite(runId, pubsub);
      },
      onAbortCleanup: (cleanup: () => Promise<void>) => {
        if (!key) return;
        if (ownerToken !== undefined && state.reservationOwnerTokensByRunId.get(runId) !== ownerToken) {
          return;
        }
        if (attempt.aborted || this.isRunAborted(runId, pubsub)) {
          // Abort arrived while the marker write was in flight: close the marker immediately
          // under the still-held preparation write fence before the reservation releases.
          const finishCleanup = this.beginPreparationWrite(runId, pubsub);
          if (finishCleanup) {
            void Promise.resolve()
              .then(() => cleanup())
              .catch(() => {})
              .finally(() => finishCleanup());
          }
          return;
        }
        attempt.abortCleanups.push(cleanup);
      },
      finish: () => {
        attempt.abortCleanups.length = 0;
        const attempts = state.preparationAttemptsByRunId.get(runId);
        if (!attempts) return;
        attempts.delete(attempt);
        if (attempts.size === 0) state.preparationAttemptsByRunId.delete(runId);
      },
    };
  }

  #abortPreparationAttempts(state: AgentThreadRuntimeState, runId: string, key?: string): Array<() => Promise<void>> {
    const attempts = state.preparationAttemptsByRunId.get(runId);
    if (!attempts) return [];
    const cleanups: Array<() => Promise<void>> = [];
    for (const attempt of [...attempts]) {
      if (key === undefined || attempt.key === key) {
        attempt.aborted = true;
        if (attempt.abortCleanups.length > 0) {
          cleanups.push(...attempt.abortCleanups);
          attempt.abortCleanups.length = 0;
        }
        attempts.delete(attempt);
      }
    }
    if (attempts.size === 0) state.preparationAttemptsByRunId.delete(runId);
    return cleanups;
  }

  #runPreparationAbortCleanups(runId: string, pubsub: PubSub | undefined, cleanups: Array<() => Promise<void>>): void {
    if (cleanups.length === 0) return;
    const finishCleanup = this.beginPreparationWrite(runId, pubsub);
    void Promise.allSettled(cleanups.map(fn => Promise.resolve().then(() => fn()))).finally(() => finishCleanup?.());
  }

  retargetReservedRun(
    runId: string | undefined,
    fromTarget: { resourceId?: string; threadId?: string },
    toTarget: { resourceId?: string; threadId?: string },
    pubsub?: PubSub,
    agentId?: string,
  ): boolean {
    if (!runId || !fromTarget.threadId || !toTarget.threadId) return false;

    const state = this.#getState(pubsub);
    const fromKey = this.#threadKey(fromTarget.resourceId, fromTarget.threadId);
    const toKey = this.#threadKey(toTarget.resourceId, toTarget.threadId);
    if (fromKey === toKey) return true;
    if (state.threadRunsById.has(runId) || state.threadKeysByRunId.get(runId) !== fromKey) return false;

    const reservedAgentId = state.reservedAgentIdsByRunId.get(runId);
    if (agentId && reservedAgentId && reservedAgentId !== agentId) {
      throw new Error(`Agent thread run id "${runId}" is reserved by another agent`);
    }

    const activeRunId = state.activeThreadRunIds.get(toKey);
    if (activeRunId && activeRunId !== runId) return false;

    state.activeThreadRunIds.delete(fromKey);
    state.activeThreadRunIds.set(toKey, runId);
    state.threadKeysByRunId.set(runId, toKey);
    const attempts = state.preparationAttemptsByRunId.get(runId);
    if (attempts) {
      for (const attempt of attempts) {
        if (attempt.key === fromKey) attempt.key = toKey;
      }
    }
    this.#resolveReservationWaiters(state, runId);

    const runScoped = state.runScopedSignalIdsByThread.get(fromKey);
    if (runScoped) {
      state.runScopedSignalIdsByThread.delete(fromKey);
      const merged = state.runScopedSignalIdsByThread.get(toKey) ?? new Map<string, string>();
      for (const [id, owner] of runScoped) merged.set(id, owner);
      state.runScopedSignalIdsByThread.set(toKey, merged);
    }
    const pendingSignals = state.pendingSignalsByThread.get(fromKey);
    if (pendingSignals?.length) {
      state.pendingSignalsByThread.delete(fromKey);
      const existingSignals = state.pendingSignalsByThread.get(toKey) ?? [];
      existingSignals.push(...pendingSignals);
      state.pendingSignalsByThread.set(toKey, existingSignals);
    }
    const preRunSignals = state.preRunSignalsByThread.get(fromKey);
    if (preRunSignals?.length) {
      state.preRunSignalsByThread.delete(fromKey);
      const existingSignals = state.preRunSignalsByThread.get(toKey) ?? [];
      existingSignals.push(...preRunSignals);
      state.preRunSignalsByThread.set(toKey, existingSignals);
    }
    if (state.pendingIdleSignalsByThread.has(fromKey)) {
      void this.#drainPendingIdleSignals(state, pubsub, fromKey).catch(() => {});
    }

    return true;
  }

  releaseRunReservation(
    runId: string | undefined,
    pubsub?: PubSub,
    options: {
      cleanupPrepared?: boolean;
      clearAbort?: boolean;
      rejectOutputWaiters?: boolean;
    } = {},
  ): boolean {
    if (!runId) return false;

    const state = this.#getState(pubsub);
    const key = state.threadKeysByRunId.get(runId) ?? state.pendingIdleThreadKeysByRunId.get(runId);
    if (!key) return false;

    this.#releaseReservedRun(state, pubsub, key, runId, options);
    return true;
  }

  rejectUnregisteredRun(runId: string | undefined, pubsub?: PubSub) {
    if (!runId) return;

    const state = this.#getState(pubsub);
    if (
      state.threadRunsById.has(runId) ||
      state.threadKeysByRunId.has(runId) ||
      state.pendingIdleThreadKeysByRunId.has(runId) ||
      state.inflightIdleThreadKeysByRunId.has(runId) ||
      state.preparedRunsById.has(runId)
    ) {
      return;
    }
    this.#forgetCallerSignalsForRun(state, runId);
    this.#rejectPendingOutputWaiters(state, runId, new Error(`Agent thread run id "${runId}" was rejected`));
  }

  /**
   * Whether `runId` was aborted.
   * @param runtimeBindingId - The durable execution asking. An abort that stopped another execution of the id is not its.
   */
  isRunAborted(runId: string, pubsub?: PubSub, runtimeBindingId?: string): boolean {
    const state = this.#getState(pubsub);
    if (state.preparationWritesByRunId.get(runId)?.aborted) return true;
    if (!state.abortedRunIds.has(runId)) return false;
    const stopped = state.abortedRunBindingsByRunId.get(runId);
    return stopped === undefined || runtimeBindingId === undefined || stopped === runtimeBindingId;
  }

  /**
   * Forget an abort that stopped another execution of `runId`, before an execution that reuses the id takes it: the
   * tombstone would end that one empty. An abort of the id while it is only reserved stays, and so does one whose
   * stopped run is still ending here.
   * @param runtimeBindingId - The execution taking the id, `undefined` for a start, which has no binding yet
   */
  forgetAbortOfOtherExecution(runId: string, pubsub?: PubSub, runtimeBindingId?: string): void {
    const state = this.#getState(pubsub);
    const stopped = state.abortedRunBindingsByRunId.get(runId);
    if (stopped === undefined || stopped === runtimeBindingId || state.threadRunsById.has(runId)) return;
    this.#forgetAbortedRun(state, runId);
  }

  /**
   * Whether an abort fenced some execution of `runId`. It doesn't say which one, so it only tells a durable resume
   * that the execution is worth reading; see {@link isResumeFenced}.
   */
  hasResumeFence(runId: string, pubsub?: PubSub): boolean {
    return this.#getState(pubsub).resumeFencedRunIds.has(runId);
  }

  /**
   * Whether an abort stopped this durable execution of `runId` while it was waiting on a tool approval or suspension,
   * so that suspension must never be resumed.
   * @param runtimeBindingId - The execution `runId` names now. A fence that names another one doesn't apply to it:
   * the caller reused the id for a later run. An execution that isn't known is never matched.
   */
  isResumeFenced(runId: string, pubsub: PubSub | undefined, runtimeBindingId: string | undefined): boolean {
    return runtimeBindingId !== undefined && this.#getState(pubsub).resumeFencedRunIds.get(runId) === runtimeBindingId;
  }

  /** {@link isResumeFenced} for a plain agent's run, which has no runtime binding: its run id alone names it. */
  isPlainRunResumeFenced(runId: string, pubsub?: PubSub): boolean {
    const { resumeFencedRunIds } = this.#getState(pubsub);
    return resumeFencedRunIds.has(runId) && resumeFencedRunIds.get(runId) === undefined;
  }

  /**
   * Refuse every later answer to the suspension of a durable execution whose own handle aborted it. It names the
   * execution, so it needs no thread record of the run and says nothing about a later run that reuses the id.
   */
  fenceExecution(runId: string, pubsub: PubSub | undefined, runtimeBindingId: string): void {
    this.#fenceResume(this.#getState(pubsub), runId, runtimeBindingId);
  }

  #fenceResume(state: AgentThreadRuntimeState, runId: string, runtimeBindingId: string | undefined): void {
    state.resumeFencedRunIds.delete(runId);
    state.resumeFencedRunIds.set(runId, runtimeBindingId);
    if (state.resumeFencedRunIds.size > MAX_RESUME_FENCED_RUN_IDS) {
      state.resumeFencedRunIds.delete(state.resumeFencedRunIds.keys().next().value!);
    }
  }

  /**
   * `fenceResume: false` is for lifecycle teardowns (detach, thread switch) that
   * stop the local segment but leave its parked suspensions answerable.
   */
  abortRun(
    runId: string,
    pubsub?: PubSub,
    options: {
      fenceResume?: boolean;
      /**
       * The aborting agent holds this run although no thread does (a durable run without memory). Its suspension is
       * fenced; the id of a run nobody holds never is.
       */
      heldByCaller?: boolean;
      /** The execution the abort stops, so the fence never refuses a later run that reuses the id. */
      runtimeBindingId?: string;
      /** Closes the stored signals of a parked run this call releases; only called for a storage-backed run. */
      closeStoredRun?: (runId: string) => Promise<unknown> | undefined;
      /** Also clear queued pending signals on a remote owner when forwarding an abort request. */
      clearPendingSignals?: boolean;
      /**
       * Runs if a remote abort forward finds no live lease owner (e.g. the remote process
       * died and its lease lapsed) and this process falls back to releasing the run locally.
       */
      onLocalFallback?: () => Promise<unknown> | undefined;
    } = {},
  ): boolean {
    const fenceResume = options.fenceResume ?? true;
    const resolvedPubSub = this.#getPubSub(pubsub);
    const state = this.#getState(resolvedPubSub);
    const preparedRun = state.preparedRunsById.get(runId);
    const registeredRecord = state.threadRunsById.get(runId);
    // The record names the execution registered here, also after its registry entry is gone or another run reused it.
    const runtimeBindingId = registeredRecord?.runtimeBindingId ?? options.runtimeBindingId;
    if (!preparedRun && !registeredRecord) {
      const key = state.threadKeysByRunId.get(runId);
      if (key) {
        const cleanups = this.#abortPreparationAttempts(state, runId, key);
        this.#rememberAbortedRun(state, runId);
        this.#runPreparationAbortCleanups(runId, pubsub, cleanups);
        if (this.#deferPreparationWriteAbort(state, key, runId)) {
          this.#rejectPendingOutputWaiters(state, runId, new Error(`Agent thread run id "${runId}" has been aborted`));
          return true;
        }
        // The run may be captured by an idle drain that is still awaiting its
        // lease operation. Record cancellation and reject existing output
        // waiters synchronously, but defer every ownership effect — index
        // removal, reservation-waiter release, prepared/admission cleanup,
        // lease disposition and queue continuation — to that original drain's
        // awaited `#settleCancelledIdleRun`, so no competing drain can start a
        // queued sibling while the lease outcome is still unknown.
        const capturedDraining = state.drainingIdleSignalsByThread.get(key);
        if (capturedDraining?.runId === runId) {
          capturedDraining.cancelled = true;
          this.#rejectPendingOutputWaiters(state, runId, new Error(`Agent thread run id "${runId}" has been aborted`));
          return true;
        }
        this.#releaseReservedRun(state, pubsub, key, runId, { rejectOutputWaiters: true });
        return true;
      }
      const pendingIdleKey = state.pendingIdleThreadKeysByRunId.get(runId);
      if (pendingIdleKey) {
        this.#rememberAbortedRun(state, runId);
        this.#removePendingIdleRun(state, pendingIdleKey, runId, true);
        this.#publish(pubsub, pendingIdleKey, { type: 'run-aborted', runId });
        return true;
      }
      const inflightIdleKey = state.inflightIdleThreadKeysByRunId.get(runId);
      if (inflightIdleKey) {
        this.#rememberAbortedRun(state, runId);
        // Non-reserving drains also capture their item before the lease
        // operation; the same deferred-settlement contract applies.
        const capturedDraining = state.drainingIdleSignalsByThread.get(inflightIdleKey);
        if (capturedDraining?.runId === runId) {
          capturedDraining.cancelled = true;
          this.#rejectPendingOutputWaiters(state, runId, new Error(`Agent thread run id "${runId}" has been aborted`));
          return true;
        }
        state.inflightIdleThreadKeysByRunId.delete(runId);
        state.inflightIdleAgentIdsByRunId.delete(runId);
        this.#forgetCallerSignalsForRun(state, runId);
        this.#rejectPendingOutputWaiters(state, runId, new Error(`Agent thread run id "${runId}" has been aborted`));
        this.#publish(pubsub, inflightIdleKey, { type: 'run-aborted', runId });
        return true;
      }
      if (fenceResume && options.heldByCaller) this.#fenceResume(state, runId, runtimeBindingId);
      // No execution owns this bare ID. Do not create a tombstone that could
      // abort a legitimate future execution reusing the caller-supplied ID.
      return false;
    }
    if (!preparedRun) {
      if (registeredRecord?.registeredElsewhere !== undefined && !registeredRecord.produced) {
        const remoteKey = state.threadKeysByRunId.get(runId);
        if (!remoteKey) return false;
        const remoteStreamId = registeredRecord.registeredElsewhere;
        if (fenceResume) this.#fenceResume(state, runId, runtimeBindingId);
        const fallbackLocal = () => {
          const current = state.threadRunsById.get(runId);
          if (current !== registeredRecord || registeredRecord.registeredElsewhere !== remoteStreamId) {
            // Even if A's stale record was retired while checking the lease (e.g. by a
            // forward watcher after B's lease lapsed), still fence and close the stored
            // run so a late approval on another process cannot execute after Stop.
            if (current === undefined && registeredRecord.registeredElsewhere === remoteStreamId) {
              this.#rememberParkedAbort(state, runId, runtimeBindingId);
              void options.closeStoredRun?.(runId);
              void options.onLocalFallback?.();
            }
            return;
          }
          this.#rememberParkedAbort(state, runId, runtimeBindingId);
          // B took the thread lease over when it resumed this run; drop A's stale
          // lease token so follow-up work acquires a fresh lease instead of failing
          // a transferLease from A's superseded token.
          this.#stopLeaseRenewal(resolvedPubSub, runId);
          state.leaseOwners.delete(runId);
          state.leaseOwnerTokensByRunId.delete(runId);
          registeredRecord.registeredElsewhere = undefined;
          this.#releaseParkedRun(state, resolvedPubSub, runId, options.closeStoredRun);
          void options.onLocalFallback?.();
        };
        const sendRemoteAbort = (leaseOwner: string) => {
          this.#publish(resolvedPubSub, remoteKey, {
            type: 'run-abort-requested',
            runId,
            streamId: remoteStreamId,
            leaseOwner,
            ...(options.clearPendingSignals ? { clearPendingSignals: true } : {}),
          });
        };
        const { provider, isFallback } = this.#resolveLeaseProvider(resolvedPubSub);
        // Another process resumed this run (plain or in-process durable) and owns
        // its live or re-parked segment. Read the lease owner immediately:
        // - if it names this run (or is mid-retake), forward `run-abort-requested`;
        // - if another run holds the thread, fall back locally at once;
        // - if the lease is empty, fall back locally at once so a dead remote
        //   owner never stalls Stop or leaves the stored run approvable, AND watch
        //   in the background in case a live remote owner retakes the empty lease;
        // - on read error, retry once then fail closed with a warning.
        if (isFallback) {
          fallbackLocal();
          return true;
        }
        const readInitialOwner = async () => {
          try {
            return await this.#readLeaseOwnerInTime(provider, remoteKey);
          } catch {
            await new Promise<void>(resolve => {
              const t = setTimeout(resolve, 50);
              t.unref?.();
            });
            return await this.#readLeaseOwnerInTime(provider, remoteKey);
          }
        };
        const retakePollMs = Math.min(200, Math.max(25, Math.floor(AGENT_THREAD_LEASE_RENEW_INTERVAL_MS / 4)));
        const confirmPollMs = Math.min(100, Math.max(25, Math.floor(AGENT_THREAD_LEASE_RENEW_INTERVAL_MS / 4)));
        const confirmRemoteAbort = async (forwardedOwner: string) => {
          const until = Date.now() + 2 * AGENT_THREAD_LEASE_TTL_MS;
          while (Date.now() < until && this.#statesByPubSub.get(resolvedPubSub) === state) {
            if (registeredRecord.remoteTerminalSeen) return;
            await new Promise<void>(resolve => {
              const t = setTimeout(resolve, confirmPollMs);
              t.unref?.();
            });
            if (this.#statesByPubSub.get(resolvedPubSub) !== state || registeredRecord.remoteTerminalSeen) return;
            const owner = await this.#readLeaseOwnerInTime(provider, remoteKey).catch(() => forwardedOwner);
            if (registeredRecord.remoteTerminalSeen) return;
            if (owner && forwardedSignalRunId(owner) === runId) continue;
            // The remote lease lapsed (or another run took the thread) without a
            // terminal from the remote owner — e.g. the remote process crashed
            // before reading `run-abort-requested`. Close the stored run locally.
            fallbackLocal();
            return;
          }
        };
        const watchRetakeAndAbort = async () => {
          const deadline = Date.now() + AGENT_THREAD_LEASE_TTL_MS;
          while (Date.now() < deadline && this.#statesByPubSub.get(resolvedPubSub) === state) {
            await new Promise<void>(resolve => {
              const t = setTimeout(resolve, retakePollMs);
              t.unref?.();
            });
            if (this.#statesByPubSub.get(resolvedPubSub) !== state) return;
            const owner = await this.#readLeaseOwnerInTime(provider, remoteKey).catch(() => undefined);
            if (!owner) continue;
            if (forwardedSignalRunId(owner) !== runId) return;
            if (isHandoverLeaseOwner(owner)) {
              const settled = (await this.#waitForRetakeOwner(provider, remoteKey, { acquired: false, owner })).owner;
              if (settled && forwardedSignalRunId(settled) === runId && !isHandoverLeaseOwner(settled)) {
                sendRemoteAbort(settled);
                return;
              }
              if (settled && forwardedSignalRunId(settled) !== runId) return;
              continue;
            }
            sendRemoteAbort(owner);
            return;
          }
        };
        void readInitialOwner()
          .then(async initialOwner => {
            if (initialOwner === undefined) {
              fallbackLocal();
              void watchRetakeAndAbort().catch(() => {});
              return;
            }
            if (forwardedSignalRunId(initialOwner) !== runId) {
              fallbackLocal();
              return;
            }
            if (isHandoverLeaseOwner(initialOwner)) {
              const settled = (
                await this.#waitForRetakeOwner(provider, remoteKey, { acquired: false, owner: initialOwner })
              ).owner;
              if (settled && forwardedSignalRunId(settled) === runId && !isHandoverLeaseOwner(settled)) {
                sendRemoteAbort(settled);
                void confirmRemoteAbort(settled).catch(() => {});
              } else {
                fallbackLocal();
                if (!settled) void watchRetakeAndAbort().catch(() => {});
              }
              return;
            }
            sendRemoteAbort(initialOwner);
            void confirmRemoteAbort(initialOwner).catch(() => {});
          })
          .catch(error => {
            registeredRecord.agent.__getLogger?.()?.warn?.('Could not read thread lease owner to forward run abort', {
              runId,
              error,
            });
          });
        return true;
      }
      if (this.#isParkedRun(state, runId)) {
        this.#rememberParkedAbort(state, runId, runtimeBindingId);
      } else {
        state.abortedRunIds.add(runId);
        if (runtimeBindingId !== undefined) state.abortedRunBindingsByRunId.set(runId, runtimeBindingId);
      }
      if (fenceResume) this.#fenceResume(state, runId, runtimeBindingId);
      if (
        (registeredRecord?.produced || registeredRecord?.storedWatcher) &&
        !registeredRecord.finalizeAbort &&
        !this.#isParkedRun(state, runId)
      ) {
        // This host only reads the worker's stream, or the stored watcher owns the record's end. Record the fence,
        // but don't report a local stop: the agent still has to abort the executor, which may be remote.
        return false;
      }
      // A run parked on a tool suspension (a question to the user, a pending
      // generation) has no prepared run left to abort, and its completion
      // watcher returned when it suspended, so nothing else frees its thread.
      // A run still inside its suspension window — terminal publication
      // outstanding or the watcher not yet parked — is NOT released here: the
      // watcher remains the sole finalizer, so fall through to the
      // registered-record lifecycle path whose fence orders `run-aborting`
      // behind the outstanding publication.
      const inSuspensionWindow =
        registeredRecord !== undefined &&
        !this.#isStorageBacked(registeredRecord) &&
        !registeredRecord.storedWatcher &&
        !registeredRecord.parked &&
        !state.approvalSuspendedRunIds.has(runId) &&
        (registeredRecord.lifecycle === 'suspended' ||
          registeredRecord.lifecycle === 'suspending' ||
          this.#isSuspendedRun(state, runId));
      // Only an actually parked run is released by the parked finalizer; a
      // registered run that is neither parked nor inside its suspension window
      // (e.g. registered directly without a prepared entry) still needs its
      // ordinary registered-record lifecycle abort below. So does a parked
      // approval suspension whose watcher has not yet handed finalization over
      // (a durable run's output stays open while it waits): #releaseParkedRun
      // refuses it, and the record lifecycle below aborts it instead (#26583).
      if (
        !inSuspensionWindow &&
        this.#isParkedRun(state, runId) &&
        this.#releaseParkedRun(state, pubsub, runId, options.closeStoredRun)
      ) {
        return true;
      }
    }

    // Upstream (#27791): only a suspension that already existed is fenced. One that parks after
    // the abort (the loop finishing its in-flight tools) stays answerable (#26871).
    if (fenceResume && preparedRun?.output?.deref()?.status === 'suspended')
      this.#fenceResume(state, runId, runtimeBindingId);

    const key = state.threadKeysByRunId.get(runId);
    if (preparedRun && key && !registeredRecord) {
      if (preparedRun.abortHandoff && !state.startingQueuedRunIds.has(runId)) {
        // Upstream parity (PF-4402): a first-party preparation keeps its
        // reservation until it settles, so queued input is not dropped and no
        // competing run starts meanwhile. Agent.stream() refuses to register
        // the aborted attempt (fail-closed) and its release hands queued input
        // to a fresh follow-up run. Queued follow-up startups keep the fork's
        // immediate release so a cancelled follow-up never recurses.
        preparedRun.abortController.abort();
        const cleanups = this.#abortPreparationAttempts(state, runId, key);
        this.#rememberAbortedRun(state, runId);
        this.#runPreparationAbortCleanups(runId, pubsub, cleanups);
        this.#rejectPendingOutputWaiters(state, runId, new Error(`Agent thread run id "${runId}" has been aborted`));
        return true;
      }
      preparedRun.abortController.abort();
      const cleanups = this.#abortPreparationAttempts(state, runId, key);
      this.#rememberAbortedRun(state, runId);
      this.#runPreparationAbortCleanups(runId, pubsub, cleanups);
      if (this.#deferPreparationWriteAbort(state, key, runId)) {
        this.#cleanupPreparedRun(state, runId, true);
        this.#rejectPendingOutputWaiters(state, runId, new Error(`Agent thread run id "${runId}" has been aborted`));
        return true;
      }
      preparedRun.cleanup();
      state.preparedRunsById.delete(runId);
      this.#releaseReservedRun(state, pubsub, key, runId, {
        rejectOutputWaiters: true,
        // Upstream parity (PF-4402): aborting a queued follow-up while it
        // prepares cancels that attempt only. The draining handoff restores
        // its captured signal; input queued behind it stays for the next
        // natural turn and is not re-drained here (no recursion).
        preserveQueuedInput: state.startingQueuedRunIds.has(runId),
      });
      return true;
    }

    // Captured before finalizeAbort rewrites the lifecycle to 'aborted'.
    const abortedWhileParkedAcrossSuspension =
      registeredRecord?.continuation !== undefined && registeredRecord.lifecycle === 'suspended';
    const ownsAbortLifecycle = registeredRecord?.finalizeAbort?.() ?? false;
    if (ownsAbortLifecycle) registeredRecord?.markAbortRequested?.();
    // Upstream (#27632), PF-6640 sync: a run parked across its suspension keeps its
    // stream open and is aborted through this record lifecycle, not #releaseParkedRun.
    // A subscriber that queued it before reading it skips it with one abort, as it
    // does for a released parked run.
    if (registeredRecord && ownsAbortLifecycle && abortedWhileParkedAcrossSuspension) {
      state.displacedRecords.set(registeredRecord, 'aborted');
    }
    preparedRun?.abortController.abort();
    this.#rememberAbortedRun(state, runId, registeredRecord && runtimeBindingId);

    if (registeredRecord && ownsAbortLifecycle) {
      // Preserve a short window for the provider/tool stream to publish its
      // authoritative cancellation terminal, then detach even if it ignores
      // abort forever. Terminalize completion only after that bounded broadcast
      // barrier so remote subscribers receive all prompt tool terminals before
      // the lifecycle abort event closes their proxy.
      for (const notifyAbort of this.#eagerAbortListenersByStreamId.get(registeredRecord.streamId) ?? []) {
        notifyAbort();
      }
      const registration = this.#threadOutputRegistrations.get(registeredRecord.output) ?? Promise.resolve();
      // Order the abort fence behind an already-started `run-suspended`
      // publication so `run-aborting` cannot overtake it on the wire. Only the
      // record-local publication receipt is awaited — never the watcher's
      // terminal promise, whose completion this fence itself fulfills.
      const suspensionPublication = registeredRecord.suspensionPublication ?? Promise.resolve();
      // Fork (PF-6640 sync, PF-2246): a lease-lost run that stops at a step boundary publishes no
      // source abort chunk to tag with the reason, so the fence carries it to the subscriber's abort.
      const abortReason = state.leaseLostRunIds.has(runId) ? THREAD_LEASE_LOST_ABORT_REASON : undefined;
      const publishAborting = async () => {
        if (!key) return;
        await this.#publishTerminalAndWait(resolvedPubSub, key, {
          type: 'run-aborting',
          runId,
          streamId: registeredRecord.streamId,
          leaseOwner: registeredRecord.leaseOwner,
          ...(abortReason ? { reason: abortReason } : {}),
        });
      };
      const publishAbortAfterBroadcast = async () => {
        if (!key) return;
        await this.#publishTerminalAndWait(resolvedPubSub, key, {
          type: 'run-aborted',
          runId,
          streamId: registeredRecord.streamId,
          leaseOwner: registeredRecord.leaseOwner ?? this.#leaseOwnerForRun(state, runId),
        });
      };
      const fence = Promise.all([registration, suspensionPublication]).then(publishAborting);
      // Arm local bounded teardown whether the distributed fence succeeds or
      // fails. A failed fence must block later publication, but it cannot leave
      // an abort-ignoring provider/broadcast retaining the run and lease.
      const broadcastAbort = fence.then(
        () => registeredRecord.abortBroadcast?.() ?? Promise.resolve(),
        async error => {
          await registeredRecord.abortBroadcast?.();
          throw error;
        },
      );
      const abortDelivery = broadcastAbort.then(publishAbortAfterBroadcast);
      registeredRecord.abortDelivery = abortDelivery;
      // A failed registration/fence has no valid distributed segment to
      // terminate. Retain the rejection for the output-drain barrier instead
      // of publishing an orphan terminal; local provider abort still occurred.
      void abortDelivery.catch(() => {});
    }

    if (key) {
      // Preserve-by-default abort: queued follow-up input survives an
      // ordinary exact-run abort and is handed off by the bounded abort
      // finalizer below. Only the explicit `clearPendingSignals` flow —
      // owned by `abortThread` and the control subscription — cancels it.
      const streamId = state.activeThreadRunIds.get(key) === runId ? state.activeThreadStreamIds.get(key) : undefined;
      // Registered runs retain the lease through their bounded abort finalizer,
      // which either transfers it to queued work or releases it without a gap.
      // Pre-registration abort paths still release in their reservation cleanup.
      if (!registeredRecord) {
        this.#releaseThreadLease(pubsub, key, runId);
        this.#publish(pubsub, key, { type: 'run-aborted', runId, streamId });
      }
    }

    return true;
  }

  /**
   * A run parked on a tool suspension: its active segment ended (so it was
   * evicted from `preparedRunsById` by {@link #cleanupPreparedRun}), but its
   * record remains the thread's blocking run until it is resumed or released.
   */
  /** Whether `runId` is parked on a tool suspension in this process. */
  isRunParked(runId: string, pubsub?: PubSub): boolean {
    return this.#isParkedRun(this.#getState(pubsub), runId);
  }

  #isParkedRun(state: AgentThreadRuntimeState, runId: string): boolean {
    const record = state.threadRunsById.get(runId);
    // Fork (PF-11637): a partly resumed run is executing while its sibling suspensions stay pending (the resume set it
    // running), so a stop must reach its executor, not release it as parked. Likewise, once another process registered
    // a resume of this run (`registeredElsewhere`), this record no longer owns the live parked run — stops must reach
    // the remote execution instead of locally releasing or deleting storage.
    if (record?.lifecycle === 'running' || record?.registeredElsewhere !== undefined) return false;
    return state.suspendedRunIds.has(runId) || record?.lifecycle === 'suspended' || record?.lifecycle === 'suspending';
  }

  /**
   * Release an aborted run that is parked on a tool suspension. Its completion
   * watcher returned when it suspended, so without this the thread keeps it as
   * its blocking run: every later message is queued onto a run that will never
   * resume, and nothing sent after Stop is answered. The run is released the
   * way a finished run is: an authenticated `run-aborted` terminal is delivered
   * under the captured owner token, then its records and thread reservation are
   * dropped and the thread's pending work starts or its lease is given up. A run
   * parked on a tool approval is released the same way: the abort is the decision.
   */
  #releaseParkedRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    runId: string,
    closeStoredRun?: (runId: string) => Promise<unknown> | undefined,
  ): boolean {
    const record = state.threadRunsById.get(runId);
    if (!this.#isParkedRun(state, runId) || !record) return false;
    if (this.#isStorageBacked(record) || record.storedWatcher) {
      return this.#releaseStoredParkedRun(state, pubsub, runId, closeStoredRun);
    }
    // Neither `lifecycle === 'suspended'` nor the stream watch proves
    // retirement: the completion watcher is the sole finalizer until it sets
    // the explicit parked marker after successful suspension publication and
    // generation revalidation. A run whose run-suspended publication is still
    // outstanding (or whose stream is still locally watched mid-run) must be
    // aborted through the record lifecycle instead — tearing it down here
    // would race the watcher's own finalization.
    if (
      !record.parked &&
      (record.suspensionPublication !== undefined || state.watchedThreadStreamIds.has(record.streamId))
    ) {
      return false;
    }
    const key = state.threadKeysByRunId.get(runId) ?? this.#threadKey(record.resourceId, record.threadId);
    // Retire the parked bookkeeping synchronously so a repeated abort while the
    // terminal publication is in flight cannot start a second settlement
    // owner. The ownership indexes and the captured owner token survive until
    // the authenticated terminal is actually delivered; cleanup and handoff
    // are generation-fenced in #finalizeParkedRunRelease.
    this.#clearSuspendedRun(state, runId);
    record.lifecycle = 'completed';
    // Upstream (#27632): a subscriber that queued this parked record ends it with an abort.
    state.displacedRecords.set(record, 'aborted');
    const ownedActive = state.activeThreadRunIds.get(key) === runId;
    void this.#finalizeParkedRunRelease(state, pubsub, key, runId, record, ownedActive);
    return true;
  }

  /**
   * Bounded authenticated terminal publication for a parked run aborted through
   * {@link #releaseParkedRun}, followed by generation-fenced cleanup and
   * handoff. The captured owner token signs the `run-aborted` terminal the same
   * way the registered-run abort fence does, so receivers accept it against the
   * exact owner that signed the segment instead of rejecting an unauthenticated
   * terminal. A failed publication rejects truthfully and is retained as
   * infrastructure evidence — it is never swallowed into a successful-looking
   * release, and a same-run successor that registers while the terminal is in
   * flight keeps its records, token and prepared state.
   */
  async #finalizeParkedRunRelease(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    runId: string,
    record: AgentThreadRunRecord<any>,
    ownedActive: boolean,
  ): Promise<void> {
    const streamId = record.streamId;
    const leaseOwner = record.leaseOwner ?? this.#leaseOwnerForRun(state, runId);
    // Capture the retired attempt's own output-waiter identities before the
    // terminal publication is awaited. A same-run successor that reserves,
    // prepares or registers this run id while the terminal is in flight owns
    // the run-id waiter bucket from that point on; the stale-generation branch
    // below must settle only these captured identities, never the successor's.
    const retiredOutputWaiters = [...(state.pendingOutputWaiters.get(runId) ?? [])];
    // Output-scoped delivery receipt: install the bounded terminal promise on
    // this retired record before awaiting it, so a later drain of the same run
    // id settles on this attempt's own publication outcome instead of racing
    // it detached. The receipt is ALSO bound to the exact retired output
    // object: the run-id record is replaced by a successor, and the retired
    // output's terminal entry settled at its suspension, so the output-scoped
    // entry is what keeps this publication observable through the old output.
    const delivery = this.#publishTerminalAndWait(pubsub, key, {
      type: 'run-aborted',
      runId,
      streamId,
      leaseOwner,
    });
    record.abortDelivery = delivery;
    this.#threadOutputParkedAbortDeliveries.set(record.output, delivery);
    // The rejection is retained as the receipt below; keep the record-scoped
    // promise handled so it never surfaces as an unhandled rejection.
    void delivery.catch(() => {});
    try {
      await delivery;
    } catch (error) {
      // Truthful delivery failure: no run-aborted terminal reached the wire.
      // Reject this attempt's waiters with the failure and retain it as
      // infrastructure evidence so a later lookup for the same aborted attempt
      // keeps the abort message with the original delivery error as cause.
      const deliveryError = getErrorFromUnknown(error);
      // Generation fence for the run-id receipt and waiters, checked before
      // any mutation: a same-run successor that registered — or an attempt
      // that reserved/prepared this run id — while the terminal was in flight
      // owns the run-id receipt and its own waiters now. This retired record
      // may settle only its own output-scoped receipt (already installed
      // above) plus waiters that still belong to it; it must not poison the
      // successor's state with a stale failure.
      const successorHoldsRunId =
        state.threadRunsById.get(runId) !== record ||
        state.preparedRunsById.has(runId) ||
        state.reservedAgentIdsByRunId.has(runId);
      if (successorHoldsRunId) {
        // Stale generation: the current run-id waiter bucket belongs to the
        // successor now. Settle only the waiter identities captured for this
        // retired attempt; waiters installed after the capture (the successor's
        // reservation/registration waiters) must never see this failure.
        this.#rejectCapturedOutputWaiters(state, runId, retiredOutputWaiters, deliveryError);
      } else {
        this.#rejectPendingOutputWaiters(state, runId, deliveryError);
        this.#rememberRejectedRunError(state, runId, deliveryError, { infrastructure: true });
      }
    }
    // Generation fence: a same-run successor that registered while the terminal
    // was in flight owns these indexes now. This retired record may settle only
    // its own receipt — never the successor's records, token or prepared state.
    if (state.threadRunsById.get(runId) !== record) return;
    if (state.threadRunsByStreamId.get(streamId) === record) {
      state.threadRunsByStreamId.delete(streamId);
    }
    state.threadRunsById.delete(runId);
    if (state.threadKeysByRunId.get(runId) === key) {
      state.threadKeysByRunId.delete(runId);
    }
    if (!ownedActive) return;
    if (state.activeThreadRunIds.get(key) === runId) {
      state.activeThreadRunIds.delete(key);
      if (state.activeThreadStreamIds.get(key) === streamId) {
        state.activeThreadStreamIds.delete(key);
      }
    }
    if (this.#hasPendingThreadWork(state, key)) {
      await this.#drainPendingSignals(state, pubsub, key, record);
    } else {
      this.#releaseThreadLease(pubsub, key, runId);
    }
    this.#resolveReservationWaiters(state, runId);
  }

  #releaseStoredParkedRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    runId: string,
    closeStoredRun?: (runId: string) => Promise<unknown> | undefined,
  ): boolean {
    const record = state.threadRunsById.get(runId);
    if (!this.#isParkedRun(state, runId) || !record) return false;
    const storageBacked = this.#isStorageBacked(record);
    const closing = storageBacked ? closeStoredRun?.(runId) : undefined;
    const key = state.threadKeysByRunId.get(runId) ?? this.#threadKey(record.resourceId, record.threadId);
    this.#clearSuspendedRun(state, runId);
    record.lifecycle = 'completed';
    state.displacedRecords.set(record, 'aborted');
    state.threadRunsByStreamId.delete(record.streamId);
    if (state.threadRunsById.get(runId) === record) state.threadRunsById.delete(runId);
    state.threadKeysByRunId.delete(runId);
    if (state.activeThreadRunIds.get(key) !== runId) return true;
    state.activeThreadRunIds.delete(key);
    if (state.activeThreadStreamIds.get(key) === record.streamId) state.activeThreadStreamIds.delete(key);
    this.#resolveReservationWaiters(state, runId);
    // A produced stream's end comes with the run-stream abort the agent publishes once storage canceled the run, which
    // writes the abort parts and a canceled end. An early `run-aborted` here would put those parts after an end.
    if (!record.produced) {
      this.#publish(pubsub, key, {
        type: 'run-aborted',
        runId,
        streamId: record.streamId,
        leaseOwner: record.leaseOwner ?? this.#leaseOwnerForRun(state, runId),
        superseded: record.ownershipLost?.() || record.lateRetakeHandoff,
      });
    }
    if (storageBacked) {
      // As at the end of any storage-backed run, the lease is released unless queued work here takes it, and the
      // check of the store acquires it fresh. A produced run counts as parked once its approval part is read, which
      // can be before its worker saved the suspension under the run's claim: the check waits until that claim is no
      // longer live, so a follow-up doesn't take the lease from the worker. A failed close still waits for the claim.
      const queued = this.#hasPendingThreadWork(state, key);
      if (!queued) this.#releaseEndedStoredRun(state, pubsub, key, record);
      const check = () => this.#startDrainingPendingSignals(state, pubsub, key, record, { freshLease: !queued });
      const claimReleased = record.produced
        ? this.#waitForRunClaimRelease(record, this.#claimWaitWanted(pubsub, state, key, record))
        : undefined;
      if (closing || record.produced) {
        void Promise.allSettled([closing, claimReleased]).then(([, wait]) => {
          if (wait.status !== 'fulfilled' || wait.value !== false) check();
        });
      } else check();
      return true;
    }
    if (this.#hasPendingThreadWork(state, key)) {
      this.#startDrainingPendingSignals(state, pubsub, key, record);
    } else {
      this.#releaseThreadLease(pubsub, key, runId);
    }
    return true;
  }
  /**
   * The execution another process registered for a run parked here has ended, so nothing executes the run any more.
   * The stale record stops routing the thread's input to it: input sent from now on runs as a new turn here, and
   * forwards that crossed the end are queued again by the terminal handler. (#30190)
   */
  #retireRunEndedElsewhere(
    state: AgentThreadRuntimeState,
    pubsub: PubSub,
    key: string,
    runId: string,
    streamId: string | undefined,
    options?: { terminalSeen?: boolean },
  ): void {
    const record = state.threadRunsById.get(runId);
    if (!record || streamId === undefined || record.registeredElsewhere !== streamId) return;
    if (options?.terminalSeen) record.remoteTerminalSeen = true;
    record.lifecycle = 'completed';
    this.#clearSuspendedRun(state, runId);
    this.#stopLeaseRenewal(pubsub, runId);
    state.threadRunsByStreamId.delete(record.streamId);
    state.threadRunsById.delete(runId);
    state.threadKeysByRunId.delete(runId);
    if (state.activeThreadRunIds.get(key) === runId) {
      state.activeThreadRunIds.delete(key);
      state.activeThreadStreamIds.delete(key);
    }
    this.#resolveReservationWaiters(state, runId);
    this.#notifyThreadEvents(state);
    if (!this.#isStorageBacked(record) && this.#hasPendingThreadWork(state, key)) {
      // Wait for the executing process to release the thread lease before draining
      // local input that was queued here before or during that remote segment.
      void this.#waitForSuccessorLeaseRelease(pubsub, key, runId)
        .then(() => {
          if (!state.activeThreadRunIds.has(key) && this.#hasPendingThreadWork(state, key)) {
            this.#startDrainingPendingSignals(state, pubsub, key, record, { freshLease: true });
          }
        })
        .catch(() => {});
    }
  }

  #dropAdmittedLocalSignal(state: AgentThreadRuntimeState, key: string, signalId: string): boolean {
    let removed = false;
    for (const queues of [state.pendingSignalsByThread, state.preRunSignalsByThread]) {
      const queue = queues.get(key);
      if (!queue?.length) continue;
      const kept = queue.filter(signal => signal.id !== signalId);
      if (kept.length !== queue.length) {
        removed = true;
        if (kept.length > 0) queues.set(key, kept);
        else queues.delete(key);
      }
    }
    if (removed) this.#notifyThreadEvents(state);
    return removed;
  }

  /** Release the local run that `runId` superseded, if it superseded one. */
  #releaseRunSupersededBy(
    state: AgentThreadRuntimeState,
    pubsub: PubSub,
    key: string,
    subscription: ThreadControlSubscription,
    runId: string,
  ): void {
    const supersededRunId = subscription.supersedingRunIds.get(runId);
    if (supersededRunId === undefined) return;
    subscription.supersedingRunIds.delete(runId);
    this.#releaseSupersededParkedRun(state, pubsub, key, supersededRunId, runId);
  }

  /**
   * Another runtime ran the thread to an end while this process's run was
   * parked on it. The parked run keeps its record and stays resumable, but it
   * no longer holds the thread: otherwise every later send would be queued
   * onto it, reported delivered, and never run. Queued work starts now, the
   * way it does after a run finishes.
   */
  #releaseSupersededParkedRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub,
    key: string,
    runId: string,
    supersededByRunId?: string,
  ): boolean {
    const record = state.threadRunsById.get(runId);
    if (
      !record ||
      state.activeThreadRunIds.get(key) !== runId ||
      !(record.registeredElsewhere !== undefined || this.#isParkedRun(state, runId))
    )
      return false;
    state.activeThreadRunIds.delete(key);
    if (state.activeThreadStreamIds.get(key) === record.streamId) state.activeThreadStreamIds.delete(key);
    this.#stopReadingDisplacedRun(state, runId);
    if (record.registeredElsewhere !== undefined) {
      // Another process took over this run; drop this process's local active
      // slot without touching the remote execution's lease, and drain any
      // queued local input once the superseding run (if any) releases the lease.
      this.#notifyThreadEvents(state);
      if (!this.#isStorageBacked(record) && this.#hasPendingThreadWork(state, key)) {
        if (supersededByRunId !== undefined) {
          void this.#waitForSuccessorLeaseRelease(pubsub, key, supersededByRunId)
            .then(() => {
              if (!state.activeThreadRunIds.has(key) && this.#hasPendingThreadWork(state, key)) {
                this.#startDrainingPendingSignals(state, pubsub, key, record, { freshLease: true });
              }
            })
            .catch(() => {});
        } else {
          this.#startDrainingPendingSignals(state, pubsub, key, record, { freshLease: true });
        }
      }
      return true;
    }
    if (this.#hasPendingThreadWork(state, key)) {
      this.#startDrainingPendingSignals(state, pubsub, key, record);
    } else {
      this.#releaseThreadLease(pubsub, key, runId);
    }
    return true;
  }

  /**
   * With `autoResumeSuspendedTools`, the next turn is what resumes a run parked on
   * a tool's suspend(): the model reads the user's answer from the new message.
   * The parked run itself never drains its queue, so a message queued onto it
   * would be reported delivered and never run (#30190). Once the run has parked,
   * queued messages start the next turn the way a stream call on the thread
   * would; the parked run keeps its record and stays resumable.
   *
   * Without auto-resume, the message keeps waiting for the explicit resume (an
   * AgentController prompt waits for its answer), and a run parked on a tool
   * approval keeps holding the thread: consent arrives through the approval APIs.
   *
   * Any input starts the turn: a sent message, a continuation, or work queued
   * for after the run (`queueMessage`, `queueSignal`, here, forwarded from
   * another process, or held by another process that sent `queued-input-waiting`). Queued work waits for the thread's run to end (#32093), and
   * a run parked with auto-resume on counts as ended: it waits for the next
   * message and nothing else, so queued work is that message. Every other run
   * still holds queued work: one in flight, one parked without auto-resume, and
   * one parked on an approval.
   */
  async #startQueuedTurnAfterParkedRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    record: AgentThreadRunRecord<any>,
  ): Promise<void> {
    // The options the decision below reads. A resume of this record replaces them (`continueRun`), and can park the
    // run again with auto-resume off while this check awaits; that park checks again with the new options.
    const options = record.streamOptions;
    const storageBacked = this.#isStorageBacked(record);
    const canStart = () =>
      // A resume registers a new record under the run id; that one holds the thread now.
      state.threadRunsById.get(record.runId) === record &&
      record.streamOptions === options &&
      record.lifecycle === 'suspended' &&
      // A resume that another process registered executes the run there; this record only looks parked. A follow-up
      // sent here is only forwarded to that process (`#queueForActiveRun`), which runs the reply turn once.
      !record.registeredElsewhere &&
      // A resume setting up runs the tool again on this run; queued input is its next model input.
      !record.resumeHolds &&
      !this.#isApprovalSuspendedRun(state, record.runId) &&
      // Shutdown hands parked runs back as they are; it starts no new turns.
      !state.shutdownStreams.has(record.streamId) &&
      // A storage-backed run's input is a pending or queued row of its thread, read below.
      (storageBacked || record.queuedInputElsewhere === true || this.#hasPendingThreadWork(state, key));
    if (!canStart()) return;
    // A call's own option wins over the agent's default, as when the run was started.
    const autoResume =
      options.autoResumeSuspendedTools ??
      (await record.agent.getDefaultOptions({ requestContext: options.requestContext })).autoResumeSuspendedTools;
    if (!autoResume || !canStart()) return;
    // A step that raises a suspension can end its segment while a sibling tool call of that step still runs. The
    // next turn waits for it rather than run beside it on the thread.
    let owners = this.#runStepOwners(state, record);
    while (canStart() && owners.some(owner => hasRunningRunStep(owner))) {
      await Promise.all(owners.map(owner => new Promise<void>(resolve => whenRunStepsSettle(owner, resolve))));
      owners = this.#runStepOwners(state, record);
    }
    if (!canStart()) return;
    const released = storageBacked
      ? await this.#releaseParkedStoredRunForInput(state, pubsub, key, record, canStart)
      : this.#releaseSupersededParkedRun(state, this.#getPubSub(pubsub), key, record.runId);
    // Queued work held in other processes starts there now, as after the run's end. The lease, if this process still
    // holds it for the run, is taken over from the run.
    if (released) {
      record.queuedInputElsewhere = false;
      this.#publish(pubsub, key, {
        type: 'parked-run-released',
        runId: record.runId,
        streamId: record.streamId,
        sourceId: this.#getSourceId(),
      });
    }
  }

  /**
   * Whether the thread of a storage-backed run has input for it: a pending or queued row (`listPendingSignals` returns
   * both), or a continuation or queued work held here.
   */
  async #hasStoredRunInput(
    state: AgentThreadRuntimeState,
    key: string,
    record: AgentThreadRunRecord<any>,
  ): Promise<boolean> {
    if (this.#hasPendingThreadWork(state, key)) return true;
    const store = await this.#signalsStoreOf(record);
    if (!store) return false;
    const rows = await store.store.listPendingSignals({ threadId: store.threadId });
    // Only thread-scoped deliverable signals can start a follow-up turn; expired run-scoped rows must not
    // prematurely release a parked auto-resume run.
    return storedRowsToSignals(rows, () => {}).length > 0;
  }

  /**
   * `#releaseSupersededParkedRun` for a storage-backed run: its input waits in its store, so the thread is checked
   * as at the end of a run, which starts the next turn with the oldest pending row. The run's signals are closed first,
   * as when a parked run is aborted, so rows it took and never consumed are pending again for that turn. The run keeps
   * its record and stays resumable; a resume keeps the thread's signal run as it finds it. (#30190)
   */
  async #releaseParkedStoredRunForInput(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    record: AgentThreadRunRecord<any>,
    canStart: () => boolean,
  ): Promise<boolean> {
    const inFlight = this.#releasingParkedStoredRuns.get(record);
    if (inFlight) {
      inFlight.again = true;
      return false;
    }
    const release = { again: false };
    this.#releasingParkedStoredRuns.set(record, release);
    let released = false;
    const { runId } = record;
    const holds = () => canStart() && state.activeThreadRunIds.get(key) === runId && this.#isParkedRun(state, runId);
    try {
      for (let attempt = 0; ; attempt++) {
        // One link of the thread's writes, so a cancel either deletes the input before this reads it or runs after
        // the run let go of the thread. The run keeps the thread and its lease until its close committed: until then
        // its taken rows, consumed ones included, would come back to another process's next run.
        const outcome = await state.storedSignals
          .runWrite(key, async (): Promise<'released' | 'kept' | 'retry'> => {
            if (!holds() || !(record.queuedInputElsewhere || (await this.#hasStoredRunInput(state, key, record))))
              return 'kept';
            // A resume that took its hold during the read keeps the run's signals for its next model request.
            if (!holds()) return 'kept';
            // `false`: the run was left open, as when its committed state isn't readable yet or a resume holds it.
            if ((await record.agent.__closeParkedRunSignals?.(runId, { exclusiveOfResume: true })) === false) {
              return 'retry';
            }
            if (!holds()) return 'kept';
            state.activeThreadRunIds.delete(key);
            if (state.activeThreadStreamIds.get(key) === record.streamId) state.activeThreadStreamIds.delete(key);
            this.#stopReadingDisplacedRun(state, runId);
            return 'released';
          })
          .catch(error => {
            this.#logParkedRunReleaseFailure(record, error);
            return 'retry' as const;
          });
        if (outcome === 'kept') return false;
        if (outcome === 'released') {
          released = true;
          break;
        }
        if (attempt >= PARKED_STORED_RUN_RELEASE_RETRY_DELAYS_MS.length) {
          this.#logParkedRunReleaseFailure(record, new Error('The parked run kept the thread after every retry'));
          return false;
        }
        await new Promise(resolve => setTimeout(resolve, PARKED_STORED_RUN_RELEASE_RETRY_DELAYS_MS[attempt]));
      }
    } finally {
      this.#releasingParkedStoredRuns.delete(record);
      if (release.again && !released) {
        this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, record);
      }
    }
    // As at the end of any storage-backed run, the lease is released unless queued work here takes it, and the
    // check of the store acquires it fresh.
    const queued = this.#hasPendingThreadWork(state, key);
    if (!queued) this.#releaseEndedStoredRun(state, pubsub, key, record);
    this.#startDrainingPendingSignals(state, pubsub, key, record, { freshLease: !queued });
    return true;
  }

  /**
   * Holds a parked run for a resume that is setting up, so input queued meanwhile stays the resumed run's next model
   * input, as it was before parked runs were released for queued input, instead of starting a turn beside the resumed
   * tool. The returned function ends the hold; if the run is still parked then, for example because the resume
   * failed, queued input starts the next turn. (#30190)
   */
  holdParkedRunForResume(runId: string, pubsub?: PubSub): () => void {
    const state = this.#getState(pubsub);
    const record = state.threadRunsById.get(runId);
    if (!record) return () => {};
    record.resumeHolds = (record.resumeHolds ?? 0) + 1;
    let held = true;
    return () => {
      if (!held) return;
      held = false;
      record.resumeHolds = (record.resumeHolds ?? 1) - 1;
      if (record.resumeHolds > 0) return;
      const key = this.#threadKey(record.resourceId, record.threadId);
      void this.#startQueuedTurnAfterParkedRun(state, pubsub, key, record).catch(error =>
        this.#logParkedRunReleaseFailure(record, error),
      );
    };
  }

  #startQueuedTurnAfterParkedRunLater(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    record: AgentThreadRunRecord<any>,
  ): void {
    void this.#startQueuedTurnAfterParkedRun(state, pubsub, key, record).catch(error =>
      this.#logParkedRunReleaseFailure(record, error),
    );
  }

  /**
   * The message that triggered the release was already answered `deliver`, so a failure here would otherwise
   * leave it queued on the parked run with no trace.
   */
  #logParkedRunReleaseFailure(record: AgentThreadRunRecord<any>, error: unknown): void {
    record.agent.__getLogger?.()?.error('Could not start the queued turn for a run parked on a suspended tool', {
      runId: record.runId,
      threadId: record.threadId,
      resourceId: record.resourceId,
      error,
    });
  }

  /**
   * The objects the steps of a run register under while they run: the abort signal of its prepared run or current
   * segment, and a durable run's registry entry.
   */
  #runStepOwners(state: AgentThreadRuntimeState, record: AgentThreadRunRecord<any>): object[] {
    const controller = state.preparedRunsById.get(record.runId)?.abortController ?? record.segmentAbortController;
    return [controller?.signal, record.stepOwner?.()].filter(owner => owner !== undefined);
  }

  /**
   * A parked run no longer holds its thread, so its answer resumes it on a new
   * stream. Subscribers reading its open stream, or with it still queued, move on
   * to the runs queued behind it.
   */
  #stopReadingDisplacedRun(state: AgentThreadRuntimeState, runId: string, streamId?: string): void {
    if (streamId === undefined) {
      const record = state.threadRunsById.get(runId);
      if (record) state.displacedRecords.set(record, 'moved-on');
    }
    for (const reader of [...(state.runStreamReaders.get(runId) ?? [])]) {
      if (streamId === undefined || reader.streamId === streamId) reader.stop();
    }
  }

  getActiveThreadRunId(options: AgentThreadIdentityOptions, pubsub?: PubSub): string | undefined {
    const state = this.#getState(pubsub);
    const key = this.#threadKey(options.resourceId, options.threadId);
    const activeRunId = state.activeThreadRunIds.get(key);
    if (!activeRunId) return undefined;

    const record = state.threadRunsById.get(activeRunId);
    if (record && !this.#isThreadBlockingRun(state, record)) return undefined;

    return activeRunId;
  }

  /** Same predicate as {@link getActiveThreadRunId}, over every tracked thread. */
  listActiveThreadRuns(pubsub?: PubSub): ActiveThreadRun[] {
    const state = this.#getState(pubsub);
    const runs: ActiveThreadRun[] = [];
    for (const [key, runId] of state.activeThreadRunIds) {
      const record = state.threadRunsById.get(runId);
      if (record && !this.#isThreadBlockingRun(state, record)) continue;
      runs.push({ runId, ...this.#parseThreadKey(key) });
    }
    return runs;
  }

  /** Closes the stored signals of the execution registered here as `runId`, never those of a later run with its id. */
  #closeStoredRunOf(
    state: AgentThreadRuntimeState,
    runId: string,
  ): ((runId: string) => Promise<boolean> | undefined) | undefined {
    const record = state.threadRunsById.get(runId);
    if (!record) return undefined;
    const { agent, runtimeBindingId } = record;
    return closedRunId => agent.__closeParkedRunSignals?.(closedRunId, { runtimeBindingId });
  }

  /** The durable execution registered on a thread as `runId`, also after its registry entry is gone. */
  getThreadRunBindingId(runId: string, pubsub?: PubSub): string | undefined {
    return this.#getState(pubsub).threadRunsById.get(runId)?.runtimeBindingId;
  }

  hasThreadRun(runId: string, pubsub?: PubSub): boolean {
    return this.#getState(pubsub).threadRunsById.has(runId);
  }

  /**
   * Whether `runId` is currently projected as the thread's active run from a remote
   * process (no local record or local thread reservation owns it).
   */
  hasRemoteActiveRun(
    runId: string | undefined,
    options: { memory?: AgentExecutionOptions<any>['memory']; requestContext?: RequestContext },
    pubsub?: PubSub,
  ): boolean {
    if (!runId || hasReadOnlyMemory(options)) return false;
    const { threadId, resourceId } = this.#getThreadTarget(options);
    if (!threadId) return false;
    const state = this.#getState(pubsub);
    const key = this.#threadKey(resourceId, threadId);
    return (
      state.activeThreadRunIds.get(key) === runId &&
      !state.threadRunsById.has(runId) &&
      state.threadKeysByRunId.get(runId) !== key
    );
  }

  /**
   * Resolves once a retained same-run segment whose provider output already
   * finished as `suspended` has finished its own terminal delivery (published
   * `run-suspended` and parked, or been finalized otherwise).
   *
   * The completion watcher gates `run-suspended` on the stream-part broadcast,
   * which can lag the provider (a remote publish round trip per part). A resume
   * that reuses the run id and arrives inside that window would otherwise find
   * a record that still looks live and be rejected as a duplicate
   * reservation/registration. Waiting for the exact watcher's terminal keeps
   * the prior segment the sole finalizer (no forced record replacement, no
   * lease release racing the successor) and orders the resumed segment's
   * `run-registered` behind the prior `run-suspended` on the wire. A live
   * running segment, or a suspension-spanning registration, returns
   * `undefined` synchronously so the existing duplicate guards keep applying.
   */
  waitForSuspendedSegmentSettlement(runId: string, pubsub?: PubSub): Promise<void> | undefined {
    // Synchronous when there is nothing to wait for: callers must not yield
    // (and let the prior segment's lifecycle advance) on the common path.
    const record = this.#getState(pubsub).threadRunsById.get(runId);
    if (!record || record.parked || !record.providerSettled) return undefined;
    if (record.lifecycle !== 'running' && record.lifecycle !== 'suspending') return undefined;
    if ((record.currentSegmentOutput ?? record.output).status !== 'suspended') return undefined;
    // A suspension-spanning registration keeps its source output open across
    // the suspension, so its terminal only lands when the whole run ends.
    if (record.continuation) return undefined;
    // A rejected terminal is retained as the run's own failure evidence by the
    // watcher; the resume then meets the ordinary guards unchanged.
    return this.#threadOutputTerminals.get(record.output)?.catch(() => {});
  }

  /** The resource and thread a `runId`-only signal or message target resolves to in this process. */
  getThreadRunTarget(runId: string, pubsub?: PubSub): { resourceId?: string; threadId: string } | undefined {
    const record = this.#getState(pubsub).threadRunsById.get(runId);
    return record ? { resourceId: record.resourceId, threadId: record.threadId } : undefined;
  }

  /** Whether the run's original stream is still live and carries its resumed segments. */
  hasRunContinuation(runId: string, pubsub?: PubSub): boolean {
    return this.#getState(pubsub).threadRunsById.get(runId)?.continuation?.canContinue() === true;
  }

  /** Capture whether the currently registered continuation publishes its terminal stream part. */
  captureThreadRunTerminalPublish(runId: string, pubsub?: PubSub): (() => boolean) | undefined {
    return this.#getState(pubsub).threadRunsById.get(runId)?.continuation?.didPublishTerminal;
  }

  getResumableThreadRunSuspension(
    options: AgentSubscribeToThreadOptions & { runId: string; toolCallId?: string },
    pubsub?: PubSub,
  ): AgentThreadRunSuspension | undefined {
    const state = this.#getState(pubsub);
    const key = this.#threadKey(options.resourceId, options.threadId);
    const record = state.threadRunsById.get(options.runId);
    const isSuspended = this.#isSuspendedRun(state, options.runId);
    if (!record || state.threadKeysByRunId.get(options.runId) !== key || !isSuspended) {
      return undefined;
    }

    const suspensions = state.suspensionMetadataByRunId.get(options.runId);
    return options.toolCallId ? suspensions?.get(options.toolCallId) : suspensions?.values().next().value;
  }

  /** @internal Restore a suspension consumed while attaching a second observer. */
  __restoreThreadRunSuspension(
    options: AgentSubscribeToThreadOptions & { runId: string },
    suspension: AgentThreadRunSuspension,
    pubsub?: PubSub,
  ): boolean {
    const state = this.#getState(pubsub);
    const key = this.#threadKey(options.resourceId, options.threadId);
    const record = state.threadRunsById.get(options.runId);
    if (
      !record ||
      state.threadKeysByRunId.get(options.runId) !== key ||
      (record.lifecycle !== 'suspending' && record.lifecycle !== 'suspended')
    ) {
      return false;
    }
    const lifecycle = record.lifecycle;
    this.#markRunSuspending(state, options.runId, record.streamId, suspension);
    record.lifecycle = lifecycle;
    return true;
  }

  getResumableThreadRun(
    options: AgentSubscribeToThreadOptions & {
      runId: string;
      toolCallId?: string;
      suspensionKind?: AgentThreadRunSuspension['kind'];
    },
    pubsub?: PubSub,
  ): { runId: string; toolCallId?: string } | undefined {
    const state = this.#getState(pubsub);
    const key = this.#threadKey(options.resourceId, options.threadId);
    const record = state.threadRunsById.get(options.runId);
    const isSuspended = this.#isSuspendedRun(state, options.runId);
    if (!record || state.threadKeysByRunId.get(options.runId) !== key || !isSuspended) {
      return undefined;
    }

    const suspensions = state.suspensionMetadataByRunId.get(options.runId);
    const suspension = options.toolCallId
      ? suspensions?.get(options.toolCallId)
      : options.suspensionKind
        ? [...(suspensions?.values() ?? [])].find(candidate => candidate.kind === options.suspensionKind)
        : suspensions?.values().next().value;
    if ((options.toolCallId || options.suspensionKind) && !suspension) {
      return undefined;
    }
    if (options.suspensionKind && suspension?.kind !== options.suspensionKind) {
      return undefined;
    }

    return { runId: options.runId, toolCallId: options.toolCallId ?? suspension?.toolCallId };
  }

  /** Whether the live run registry has already advanced to this exact suspended tool call. */
  isSuspendedToolCall(runId: string, toolCallId: string, pubsub?: PubSub): boolean {
    const state = this.#getState(pubsub);
    if (!this.#isSuspendedRun(state, runId)) return false;
    const suspensions = state.threadRunsById.get(runId)?.suspensions ?? state.suspensionMetadataByRunId.get(runId);
    return suspensions?.has(toolCallId) ?? false;
  }

  async queueStreamResume<OUTPUT>(
    runId: string,
    resume: () => Promise<MastraModelOutput<OUTPUT>>,
    pubsub?: PubSub,
  ): Promise<MastraModelOutput<OUTPUT>> {
    const state = this.#getState(pubsub);
    const previousTail = state.resumeTailsByRunId.get(runId) ?? Promise.resolve();
    let resolveStarted!: (output: MastraModelOutput<OUTPUT>) => void;
    let rejectStarted!: (error: unknown) => void;
    const started = new Promise<MastraModelOutput<OUTPUT>>((resolve, reject) => {
      resolveStarted = resolve;
      rejectStarted = reject;
    });

    const resumeTail = previousTail
      .catch(() => {})
      .then(async () => {
        try {
          const output = await resume();
          resolveStarted(output);
          await output._waitUntilFinished();
        } catch (error) {
          rejectStarted(error);
          throw error;
        }
      });
    const settledTail = resumeTail
      .catch(() => {})
      .finally(() => {
        if (state.resumeTailsByRunId.get(runId) === settledTail) {
          state.resumeTailsByRunId.delete(runId);
        }
      });
    state.resumeTailsByRunId.set(runId, settledTail);

    return started;
  }

  abortThread(
    options: AgentAbortThreadOptions,
    pubsub?: PubSub,
    closeStoredRun?: (runId: string) => Promise<unknown> | undefined,
    onLocalFallback?: () => Promise<unknown> | undefined,
  ): boolean {
    const resolvedPubSub = this.#getPubSub(pubsub);
    const state = this.#getState(resolvedPubSub);
    const key = this.#threadKey(options.resourceId, options.threadId);
    const runId = this.getActiveThreadRunId(options, resolvedPubSub);
    // A stale request conditioned on a run that is no longer active must not
    // stop the successor run or clear input queued for it.
    if (options.expectedRunId !== undefined && options.expectedRunId !== runId) return false;
    // Stored rows of a run held elsewhere are cleared by its holder, which checks it still holds the lease. The store
    // keeps the rows of a run that took the thread from this one once its preparation named it the signal run.
    if (options.clearPendingSignals) {
      // A storage-backed run is named once it registers; a clear for one not yet named deletes the thread's rows.
      const forRunId = runId && state.threadRunsById.has(runId) ? runId : undefined;
      this.#cancelPendingSignals(state, key, undefined, pubsub, this.#threadSignalsStore(state, key), forRunId);
    }
    try {
      if (!runId) return false;
      if (
        options.localOnly &&
        (this.#isParkedRun(state, runId) || state.threadRunsById.get(runId)?.registeredElsewhere !== undefined) &&
        !state.preparedRunsById.has(runId)
      ) {
        this.#releaseSupersededParkedRun(state, resolvedPubSub, key, runId);
        return true;
      }
      const abortOptions = {
        fenceResume: !options.localOnly,
        closeStoredRun,
        clearPendingSignals: options.clearPendingSignals,
        onLocalFallback: options.localOnly ? undefined : onLocalFallback,
      };
      if (state.preparedRunsById.has(runId)) return this.abortRun(runId, resolvedPubSub, abortOptions);
      const parkedProduced = this.#isParkedRun(state, runId) ? state.threadRunsById.get(runId) : undefined;
      if (
        parkedProduced?.produced &&
        parkedProduced.agent.abortRunStream &&
        state.threadKeysByRunId.get(runId) === key
      ) {
        // A produced run's end comes from its agent's stop, which cancels it in storage and ends its stream, and
        // releases the record here; abortRun alone would only release the record and publish nothing for it.
        return parkedProduced.agent.abortRunStream(runId);
      }
      if (state.threadKeysByRunId.get(runId) === key) {
        // A durable run that already started, from a wake the session did not send (an agent-level signal or
        // notification), reads no recorded abort: its agent's stop ends it here or on the worker executing it.
        // A local teardown leaves it running. Runs registered elsewhere route through abortRun below so
        // clearPendingSignals and local dead-remote fallback are preserved (and the agent still sends remote abort).
        const startedDurable = state.threadRunsById.get(runId);
        if (
          !options.localOnly &&
          (startedDurable?.registeredElsewhere === undefined || startedDurable.produced) &&
          startedDurable?.agent.__hasDurableExecution?.() &&
          startedDurable.agent.abortRunStream
        ) {
          startedDurable.agent.abortRunStream(runId);
          return true;
        }
        // Reserved locally (a sendSignal wake that has not prepared its run yet):
        // record the abort intent so preparation aborts the run before it starts.
        this.abortRun(runId, resolvedPubSub, abortOptions);
        return true;
      }
      if (state.remoteThreadKeysByRunId.get(runId) !== key) return false;
      const streamId = state.activeThreadStreamIds.get(key);
      if (!streamId) return false;
      // A remote owner's run is only stopped when the abort is meant for it. Thread
      // lifecycle transitions abort locally on the way out and must not reach across
      // processes: a follower running `/new` would otherwise kill the owner's run.
      if (options.localOnly) return false;
      // Publish authenticated with the provider's current owner (fork contract):
      // every owner-side handler rejects an unauthenticated or forged request.
      void this.#leaseOwnerNamingRun(this.#getLeaseProvider(resolvedPubSub), key, runId)
        .then(leaseOwner => {
          if (leaseOwner) {
            this.#publish(resolvedPubSub, key, {
              type: 'run-abort-requested',
              runId,
              streamId,
              leaseOwner,
              ...(options.clearPendingSignals ? { clearPendingSignals: true } : {}),
            });
          }
        })
        .catch(() => {});
      return true;
    } finally {
      // Synchronous listeners must see the completed clear/abort, not an intermediate state.
      if (options.clearPendingSignals) this.#notifyThreadEvents(state);
    }
  }

  /** @internal */
  resetForTests(pubsub?: PubSub) {
    if (pubsub) {
      this.#resetState(pubsub);
      this.#statesByPubSub.delete(pubsub);
      return;
    }
    this.#eagerAbortListenersByStreamId.clear();
    for (const ps of [defaultAgentThreadPubSub]) {
      this.#resetState(ps);
      this.#statesByPubSub.delete(ps);
      void (ps as { close?: () => Promise<void> }).close?.();
    }
    defaultAgentThreadPubSub = new EventEmitterPubSub();
  }

  #resetState(pubsub: PubSub) {
    const state = this.#statesByPubSub.get(pubsub);
    if (!state) return;

    state.preparedRunsById.forEach(preparedRun => {
      preparedRun.abortController.abort();
      preparedRun.cleanup();
    });
    for (const subscription of state.threadControlSubscriptions.values()) subscription.unsubscribe();
    state.threadControlSubscriptions.clear();
    state.leaseRenewalTimers.forEach(timer => clearInterval(timer));
    state.leaseRenewalTimers.clear();
    state.leaseDeadlines.forEach(({ timer }) => clearTimeout(timer));
    state.leaseDeadlines.clear();
    state.recentlyEndedStoredRunTimers.forEach(timer => clearTimeout(timer));
    state.recentlyEndedStoredRunTimers.clear();
    state.leaseFences.forEach((fence, runId) => clearRunLeaseFence(runId, fence));
    state.leaseFences.clear();
    state.threadRunsById.clear();
    state.threadRunsByStreamId.clear();
    state.threadKeysByRunId.clear();
    state.remoteThreadKeysByRunId.clear();
    state.remoteAgentIdsByRunId.clear();
    state.unobservedRemoteRunIds.clear();
    state.activeThreadRunIds.clear();
    state.approvalSuspendedRunIds.clear();
    state.suspendedRunIds.clear();
    state.suspensionMetadataByRunId.clear();
    state.preRunSignalsByThread.clear();
    state.pendingSignalsByThread.clear();
    state.runScopedSignalIdsByThread.clear();
    state.locallyQueuedSignalIdsByThread.clear();
    state.startedSignalIdsByThread.clear();
    state.lostRunsByThread.clear();
    state.pendingIdleSignalsByThread.clear();
    state.pendingIdleThreadKeysByRunId.clear();
    state.inflightIdleThreadKeysByRunId.clear();
    state.inflightIdleAgentIdsByRunId.clear();
    state.forwardedIdleSignalsByThread.clear();
    for (const check of state.forwardedIdleLeaseChecks.values()) clearInterval(check);
    state.forwardedIdleLeaseChecks.clear();
    state.sweptLeasedRunIds.clear();
    state.sweptLeaseAgentIds.clear();
    state.pendingLeaseRenewals.clear();
    state.leaseRetakes.clear();
    state.leaseLostRunIds.clear();
    state.shutdownStreams.clear();
    state.drainingPendingSignalsByThread.clear();
    state.foreignWinnerHandoffsByThread.clear();
    state.unresolvedForwardingsByThread.clear();
    state.pendingContinuationsByThread.clear();
    state.claimedThreadOwnerDiscoveries.clear();
    state.reservedRunScopes.clear();
    state.pendingThreadAdmissions.clear();
    state.persistedSignalBroadcasts.clear();
    state.storedSignals.clear();
    state.handledIdleSignals.clear();
    state.acceptedIdleMessagesByIdentity.clear();
    state.claimedQueuedMessages.clear();
    state.registeredStreamIds.clear();
    for (const claim of [...state.claimedThreadOwners.values()]) {
      claim.unsubscribe();
    }
    state.claimedThreadOwners.clear();
    for (const peer of [...state.advertisedThreadPeers.values()]) {
      peer.unsubscribe();
    }
    state.advertisedThreadPeers.clear();
    state.activeThreadStreamIds.clear();
    state.streamSeqByRunId.clear();
    state.watchedThreadStreamIds.clear();
    state.latestSegmentRestoredDeclines.clear();
    for (const preparedRun of state.preparedRunsById.values()) {
      if (preparedRun.finalizerToken) this.#threadlessRunFinalizer?.unregister(preparedRun.finalizerToken);
    }
    state.preparedRunsById.clear();
    state.preparationWritesByRunId.clear();
    state.preparationAttemptsByRunId.clear();
    state.reservationOwnerTokensByRunId.clear();
    state.reservedAgentIdsByRunId.clear();
    state.reservationWaitersByRunId.clear();
    state.resumeTailsByRunId.clear();
    for (const runId of state.abortedRunIds) {
      this.#forgetAbortedRun(state, runId);
    }
    for (const runId of state.rejectedRunErrorsByRunId.keys()) {
      this.#forgetRejectedRunError(state, runId);
    }
    state.acceptedCallerSignals.clear();
    state.callerSignalIdsByRunId.clear();
    if (state.signalAdmissionCleanupTimer !== undefined) {
      clearTimeout(state.signalAdmissionCleanupTimer);
      state.signalAdmissionCleanupTimer = undefined;
    }
    state.signalAdmissionsByThread.clear();
    state.leaseOwnerTokensByRunId.clear();
    state.remoteStreamIdentityByThread.clear();
    for (const runId of state.pendingOutputWaiters.keys()) {
      this.#rejectPendingOutputWaiters(state, runId, new Error(`Agent thread run id "${runId}" was reset`));
    }
    for (const runId of state.rejectedRunErrorsByRunId.keys()) {
      this.#forgetRejectedRunError(state, runId);
    }
    state.registrationPublishesByStreamId.clear();
    state.broadcastsByStreamId.clear();
    this.#eagerAbortListenersByStreamId.clear();
    state.resumeFencedRunIds.clear();
  }

  #cleanupPreparedRun(
    state: AgentThreadRuntimeState,
    runId: string,
    preserveAbort = false,
    /** Upstream (#26188): only clean up this exact preparation; a newer one for the run id is left alone. */
    expectedPreparedRun?: PreparedThreadRun,
  ) {
    const preparedRun = state.preparedRunsById.get(runId);
    if (expectedPreparedRun && preparedRun !== expectedPreparedRun) {
      expectedPreparedRun.cleanup();
      if (expectedPreparedRun.finalizerToken) {
        this.#threadlessRunFinalizer?.unregister(expectedPreparedRun.finalizerToken);
      }
      return;
    }
    preparedRun?.cleanup();
    if (preparedRun?.finalizerToken) this.#threadlessRunFinalizer?.unregister(preparedRun.finalizerToken);
    const record = state.threadRunsById.get(runId);
    if (preparedRun && record) record.segmentAbortController = preparedRun.abortController;
    state.preparedRunsById.delete(runId);
    this.#answerReservedRunInput(state, runId);
    state.pendingSignalListenersByRunId.delete(runId);
    if (!preserveAbort) this.#forgetAbortedRun(state, runId);
    // Upstream (#27791): an aborted suspension drops its stored rows once its preparation is cleaned up.
    // The cleanup deletes by run id, so the fence must name the execution that was prepared here.
    if (
      preparedRun?.cleanupAbortedRun &&
      state.resumeFencedRunIds.has(runId) &&
      state.resumeFencedRunIds.get(runId) === record?.runtimeBindingId
    ) {
      // The aborted segment persisted a suspended snapshot. Keep the fence until that
      // snapshot is deleted; if deletion fails the fence stays (bounded by MAX_RESUME_FENCED_RUN_IDS).
      void preparedRun.cleanupAbortedRun().then(
        deleted => {
          if (deleted) state.resumeFencedRunIds.delete(runId);
        },
        () => {},
      );
    }
  }

  #forgetAbortedRun(state: AgentThreadRuntimeState, runId: string) {
    const cleanupTimer = state.abortedRunCleanupTimersByRunId.get(runId);
    if (cleanupTimer) {
      clearTimeout(cleanupTimer);
      state.abortedRunCleanupTimersByRunId.delete(runId);
    }
    state.abortedRunIds.delete(runId);
    state.parkedAbortRunIds.delete(runId);
    state.abortedRunBindingsByRunId.delete(runId);
  }

  /** The tombstone of an abort that decided a parked run's suspension. It never expires (PF-5928). */
  #rememberParkedAbort(state: AgentThreadRuntimeState, runId: string, runtimeBindingId: string | undefined) {
    state.abortedRunIds.add(runId);
    state.parkedAbortRunIds.add(runId);
    if (runtimeBindingId === undefined) state.abortedRunBindingsByRunId.delete(runId);
    else state.abortedRunBindingsByRunId.set(runId, runtimeBindingId);
  }

  /**
   * A resume of a parked suspension is a new attempt: storage still holds the run as suspended,
   * and the resume claim (upstream #26688) admits exactly one caller. The aborted-run tombstone
   * (PF-513) exists to refuse the aborted attempt itself, so once that attempt has settled (no
   * preparation, no live record here) it must not refuse the resume: a tool call that parked
   * after its run was aborted stays resumable (upstream #26871). A run aborted while it was
   * parked keeps its tombstone: Stop on a parked run is the decision, so an approval sent after
   * it never runs the tool. Called before the resume prepares, because preparation aborts a
   * tombstoned run id.
   */
  admitParkedRunResume(runId: string, pubsub?: PubSub): void {
    const state = this.#getState(pubsub);
    if (!state.abortedRunIds.has(runId) || state.preparedRunsById.has(runId)) return;
    if (state.parkedAbortRunIds.has(runId)) return;
    const record = state.threadRunsById.get(runId);
    if (record && !this.#isParkedRun(state, runId)) return;
    this.#forgetAbortedRun(state, runId);
  }

  /** @param runtimeBindingId - The execution the abort stopped, `undefined` for a run that had not registered yet */
  #rememberAbortedRun(state: AgentThreadRuntimeState, runId: string, runtimeBindingId?: string) {
    if (runtimeBindingId === undefined) {
      this.#abortPreparationAttempts(state, runId);
    }
    // Refreshing the tombstone (Stop pressed again) keeps an earlier abort-while-parked decision:
    // like the first Stop on a parked run, that tombstone never expires.
    const parkedAbort = state.parkedAbortRunIds.has(runId);
    this.#forgetAbortedRun(state, runId);
    if (parkedAbort) {
      this.#rememberParkedAbort(state, runId, runtimeBindingId);
      return;
    }

    const cleanupTimer = setTimeout(() => this.#forgetAbortedRun(state, runId), ABORTED_RUN_TOMBSTONE_TTL_MS);
    (cleanupTimer as { unref?: () => void }).unref?.();
    state.abortedRunIds.add(runId);
    if (runtimeBindingId !== undefined) state.abortedRunBindingsByRunId.set(runId, runtimeBindingId);
    state.abortedRunCleanupTimersByRunId.set(runId, cleanupTimer);

    if (state.abortedRunIds.size <= MAX_ABORTED_RUN_TOMBSTONES) return;

    const oldestRunId = state.abortedRunIds.values().next().value;
    if (oldestRunId) {
      this.#forgetAbortedRun(state, oldestRunId);
    }
  }

  #forgetRejectedRunError(state: AgentThreadRuntimeState, runId: string) {
    const rejectedRunError = state.rejectedRunErrorsByRunId.get(runId);
    if (!rejectedRunError) return;

    clearTimeout(rejectedRunError.cleanupTimer);
    state.rejectedRunErrorsByRunId.delete(runId);
  }

  #rememberRejectedRunError(
    state: AgentThreadRuntimeState,
    runId: string,
    error: Error,
    options: { infrastructure?: boolean } = {},
  ) {
    this.#forgetRejectedRunError(state, runId);

    const cleanupTimer = setTimeout(() => {
      state.rejectedRunErrorsByRunId.delete(runId);
    }, REJECTED_RUN_TOMBSTONE_TTL_MS);
    (cleanupTimer as { unref?: () => void }).unref?.();
    state.rejectedRunErrorsByRunId.set(runId, { error, cleanupTimer, infrastructure: options.infrastructure });

    if (state.rejectedRunErrorsByRunId.size <= MAX_REJECTED_RUN_TOMBSTONES) return;

    const oldestRunId = state.rejectedRunErrorsByRunId.keys().next().value;
    if (oldestRunId) {
      this.#forgetRejectedRunError(state, oldestRunId);
    }
  }

  #forgetCallerSignalsForRun(state: AgentThreadRuntimeState, runId: string) {
    const callerSignalIds = state.callerSignalIdsByRunId.get(runId);
    if (callerSignalIds) {
      state.callerSignalIdsByRunId.delete(runId);
      for (const callerSignalId of callerSignalIds) state.acceptedCallerSignals.delete(callerSignalId);
    }
  }

  #scheduleSignalAdmissionCleanup(state: AgentThreadRuntimeState): void {
    if (state.signalAdmissionCleanupTimer !== undefined || state.signalAdmissionsByThread.size === 0) return;
    let nextExpiry = Number.POSITIVE_INFINITY;
    for (const admissions of state.signalAdmissionsByThread.values()) {
      for (const retained of admissions.values()) nextExpiry = Math.min(nextExpiry, retained.expiresAt);
    }
    if (!Number.isFinite(nextExpiry)) return;
    const timer = setTimeout(
      () => {
        state.signalAdmissionCleanupTimer = undefined;
        const now = Date.now();
        for (const [key, admissions] of state.signalAdmissionsByThread) {
          for (const [signalId, retained] of admissions) {
            if (retained.expiresAt <= now) admissions.delete(signalId);
          }
          if (admissions.size === 0) state.signalAdmissionsByThread.delete(key);
        }
        this.#scheduleSignalAdmissionCleanup(state);
      },
      Math.max(0, nextExpiry - Date.now()),
    );
    timer.unref?.();
    state.signalAdmissionCleanupTimer = timer;
  }

  #clearSignalAdmissionCleanupIfEmpty(state: AgentThreadRuntimeState): void {
    if (state.signalAdmissionsByThread.size !== 0 || state.signalAdmissionCleanupTimer === undefined) return;
    clearTimeout(state.signalAdmissionCleanupTimer);
    state.signalAdmissionCleanupTimer = undefined;
  }

  #rememberSignalPayloadForRun(
    state: AgentThreadRuntimeState,
    key: string,
    runId: string,
    signal: AgentSignal,
    options: { admissionAttemptId?: string; allowAttemptSupersede?: boolean; forwardedOnly?: boolean } = {},
  ): { disposition: 'accepted' | 'duplicate' | 'conflict'; runId: string } {
    const signalId = signal.id;
    const payloadKey = callerSignalPayloadKey(signal);
    if (signalId === undefined || payloadKey === undefined) return { disposition: 'accepted', runId };
    const now = Date.now();
    const admissions = state.signalAdmissionsByThread.get(key) ?? new Map();
    for (const [retainedId, retained] of admissions) {
      if (retained.expiresAt <= now) admissions.delete(retainedId);
    }
    const retained = admissions.get(signalId);
    if (retained !== undefined) {
      if (
        retained.payloadKey === payloadKey &&
        options.allowAttemptSupersede === true &&
        options.admissionAttemptId !== undefined &&
        retained.admissionAttemptId !== undefined &&
        retained.admissionAttemptId !== options.admissionAttemptId
      ) {
        admissions.set(signalId, {
          payloadKey,
          runId,
          expiresAt: now + SIGNAL_ADMISSION_TOMBSTONE_TTL_MS,
          admissionAttemptId: options.admissionAttemptId,
        });
        return { disposition: 'accepted', runId };
      }
      return {
        disposition: retained.payloadKey === payloadKey ? 'duplicate' : 'conflict',
        runId: retained.runId,
      };
    }
    admissions.set(signalId, {
      payloadKey,
      runId,
      expiresAt: now + SIGNAL_ADMISSION_TOMBSTONE_TTL_MS,
      ...(options.admissionAttemptId !== undefined ? { admissionAttemptId: options.admissionAttemptId } : {}),
      ...(options.forwardedOnly ? { forwardedToRunId: runId } : {}),
    });
    while (admissions.size > MAX_SIGNAL_ADMISSION_TOMBSTONES_PER_THREAD) {
      const oldest = admissions.keys().next().value;
      if (oldest === undefined) break;
      admissions.delete(oldest);
    }
    state.signalAdmissionsByThread.set(key, admissions);
    while (state.signalAdmissionsByThread.size > MAX_SIGNAL_ADMISSION_THREADS) {
      const oldestKey = state.signalAdmissionsByThread.keys().next().value;
      if (oldestKey === undefined) break;
      state.signalAdmissionsByThread.delete(oldestKey);
    }
    this.#scheduleSignalAdmissionCleanup(state);
    return { disposition: 'accepted', runId };
  }

  #findSignalPayloadForRun(
    state: AgentThreadRuntimeState,
    key: string,
    signal: AgentSignal,
  ): { disposition: 'duplicate' | 'conflict'; runId: string } | undefined {
    const signalId = signal.id;
    const payloadKey = callerSignalPayloadKey(signal);
    if (signalId === undefined || payloadKey === undefined) return undefined;
    const retained = state.signalAdmissionsByThread.get(key)?.get(signalId);
    if (retained === undefined || retained.expiresAt <= Date.now()) return undefined;
    return {
      disposition: retained.payloadKey === payloadKey ? 'duplicate' : 'conflict',
      runId: retained.runId,
    };
  }

  #hasConfirmedSignalAdmission(state: AgentThreadRuntimeState, key: string, runId: string): boolean {
    const record = state.threadRunsById.get(runId);
    if (record) return this.#threadKey(record.resourceId, record.threadId) === key;
    return (
      state.leaseRenewalTimers.has(runId) &&
      (state.threadKeysByRunId.get(runId) === key ||
        state.activeThreadRunIds.get(key) === runId ||
        state.inflightIdleThreadKeysByRunId.get(runId) === key)
    );
  }

  #forgetSignalAdmission(state: AgentThreadRuntimeState, key: string, runId: string, signal: AgentSignal): void {
    const signalId = signal.id;
    const payloadKey = callerSignalPayloadKey(signal);
    if (signalId === undefined || payloadKey === undefined) return;
    const admissions = state.signalAdmissionsByThread.get(key);
    if (!admissions) return;
    const retained = admissions.get(signalId);
    if (retained?.runId !== runId || retained.payloadKey !== payloadKey) return;
    admissions.delete(signalId);
    if (admissions.size === 0) state.signalAdmissionsByThread.delete(key);
    this.#clearSignalAdmissionCleanupIfEmpty(state);
  }

  #forgetSignalAdmissionsForRun(state: AgentThreadRuntimeState, key: string, runId: string): void {
    const admissions = state.signalAdmissionsByThread.get(key);
    if (!admissions) return;
    for (const [signalId, retained] of admissions) {
      if (retained.runId === runId) admissions.delete(signalId);
    }
    if (admissions.size === 0) state.signalAdmissionsByThread.delete(key);
    this.#clearSignalAdmissionCleanupIfEmpty(state);
  }

  /** Hands a registered run's output to the callers waiting for the run to start. */
  #resolvePendingOutputWaiters(state: AgentThreadRuntimeState, output: MastraModelOutput<any>) {
    const waiters = state.pendingOutputWaiters.get(output.runId);
    if (!waiters) return;
    state.pendingOutputWaiters.delete(output.runId);
    for (const waiter of waiters) waiter.resolve(output);
  }

  #resolveReservationWaiters(state: AgentThreadRuntimeState, runId: string) {
    const waiters = state.reservationWaitersByRunId.get(runId);
    if (!waiters) return;

    state.reservationWaitersByRunId.delete(runId);
    for (const resolve of waiters) resolve();
  }

  #rejectPendingOutputWaiters(state: AgentThreadRuntimeState, runId: string, error: Error) {
    this.#rememberRejectedRunError(state, runId, error);
    const waiters = state.pendingOutputWaiters.get(runId);
    if (!waiters) return;

    state.pendingOutputWaiters.delete(runId);
    for (const waiter of waiters) waiter.reject(error);
  }

  /**
   * Reject only the waiter identities captured for one retired attempt of
   * `runId`, leaving waiters installed after the capture — a same-run
   * successor's reservation or registration waiters — untouched. Used by the
   * parked-run release, whose terminal publication can fail after a successor
   * already owns the run-id waiter bucket.
   */
  #rejectCapturedOutputWaiters(
    state: AgentThreadRuntimeState,
    runId: string,
    captured: Array<{ resolve: (out: MastraModelOutput<any>) => void; reject: (error: Error) => void }>,
    error: Error,
  ) {
    if (captured.length === 0) return;
    const current = state.pendingOutputWaiters.get(runId);
    if (current) {
      for (const waiter of captured) {
        const index = current.indexOf(waiter);
        if (index !== -1) current.splice(index, 1);
      }
      if (current.length === 0) state.pendingOutputWaiters.delete(runId);
    }
    for (const waiter of captured) waiter.reject(error);
  }

  #removePendingIdleRun(state: AgentThreadRuntimeState, key: string, runId: string, reject = false) {
    state.pendingIdleThreadKeysByRunId.delete(runId);
    const queue = state.pendingIdleSignalsByThread.get(key);
    if (!queue) return false;

    const index = queue.findIndex(pendingIdle => pendingIdle.runId === runId);
    if (index === -1) return false;

    const [pendingIdle] = queue.splice(index, 1);
    if (queue.length === 0) {
      state.pendingIdleSignalsByThread.delete(key);
    }
    this.#forgetCallerSignalsForRun(state, runId);
    if (reject) {
      this.#forgetSignalAdmissionsForRun(state, key, runId);
      const error = state.abortedRunIds.has(runId)
        ? new Error(`Agent thread run id "${runId}" has been aborted`)
        : new Error(`Agent thread run id "${runId}" was rejected`);
      this.#rejectPendingOutputWaiters(state, runId, error);
      pendingIdle?.onRunRejected?.();
    }
    return true;
  }

  #deferPreparationWriteAbort(state: AgentThreadRuntimeState, key: string, runId: string): boolean {
    const write = state.preparationWritesByRunId.get(runId);
    if (write?.key !== key) return false;
    write.aborted = true;
    this.#abortPreparationAttempts(state, runId, key);
    return true;
  }

  #releaseReservedRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    runId: string,
    options: {
      cleanupPrepared?: boolean;
      clearAbort?: boolean;
      rejectOutputWaiters?: boolean;
      announceAbort?: boolean;
      /**
       * Cleanup-only mode for a caller that owns the ownership handoff: the
       * helper performs index/waiter/admission cleanup but suppresses BOTH the
       * lease release and the sibling idle drain, leaving lease disposition
       * and queue continuation to the caller. `announceAbort: false` alone is
       * insufficient — it only suppresses the terminal publish.
       */
      callerOwnedHandoff?: boolean;
      /** Keep the thread's pending/pre-run queues (see the abortRun follow-up branch). */
      preserveQueuedInput?: boolean;
    } = {},
  ) {
    const ownsThread = state.activeThreadRunIds.get(key) === runId || state.threadKeysByRunId.get(runId) === key;
    const wasAborted = state.abortedRunIds.has(runId);
    const currentKey = state.threadKeysByRunId.get(runId);
    if (currentKey === undefined || currentKey === key) state.preparationWritesByRunId.delete(runId);
    // An aborted first-party preparation settling (see `abortRun`): hand its
    // queued input to a fresh follow-up run instead of dropping it.
    const abortHandoff =
      wasAborted && ownsThread && !state.startingQueuedRunIds.has(runId)
        ? state.preparedRunsById.get(runId)?.abortHandoff
        : undefined;
    // Upstream parity: a queued idle/continuation startup's own catch path
    // restores its input and drains pending-before-idle work, so releasing its
    // reservation here must not drop the queues, dispatch idle work or give up
    // its lease. (A follow-up drain's startup keeps the fork's release: its
    // draining record already owns the captured signal.)
    if (state.startingQueuedRunIds.has(runId) && !state.drainingPendingSignalsByThread.has(key)) {
      options = { ...options, callerOwnedHandoff: true };
    }
    if (state.activeThreadRunIds.get(key) === runId) {
      state.activeThreadRunIds.delete(key);
    }
    if (state.threadKeysByRunId.get(runId) === key) {
      state.threadKeysByRunId.delete(runId);
    }
    if (state.pendingIdleThreadKeysByRunId.get(runId) === key) {
      this.#removePendingIdleRun(state, key, runId, Boolean(options.rejectOutputWaiters));
    }
    state.reservedAgentIdsByRunId.delete(runId);
    state.reservationOwnerTokensByRunId.delete(runId);
    if (wasAborted) this.#abortPreparationAttempts(state, runId, key);
    if (ownsThread && !options.callerOwnedHandoff && !abortHandoff && !options.preserveQueuedInput) {
      // A caller that owns the handoff drains the surviving queue itself;
      // deleting it here would destroy the work the caller is about to
      // hand off.
      const discarded = [
        ...(state.pendingSignalsByThread.get(key) ?? []),
        ...(state.preRunSignalsByThread.get(key) ?? []),
      ];
      state.pendingSignalsByThread.delete(key);
      state.preRunSignalsByThread.delete(key);
      state.runScopedSignalIdsByThread.delete(key);
      // PF-6944: discarded input may have been admitted under an earlier
      // reservation that kept it (an idle wake that lost its lease without a
      // winner). Forget exactly these records, whichever run they name, so a
      // retry can run it again.
      for (const discardedSignal of discarded) this.#forgetCurrentSignalAdmission(state, key, discardedSignal);
    }
    this.#answerReservedRunInput(state, runId);
    if (options.cleanupPrepared) {
      this.#cleanupPreparedRun(state, runId, Boolean(options.rejectOutputWaiters && wasAborted));
    } else if (options.clearAbort) {
      this.#forgetAbortedRun(state, runId);
    }
    this.#forgetCallerSignalsForRun(state, runId);
    this.#resolveReservationWaiters(state, runId);
    if (options.rejectOutputWaiters) {
      this.#forgetSignalAdmissionsForRun(state, key, runId);
      const error = wasAborted
        ? new Error(`Agent thread run id "${runId}" has been aborted`)
        : new Error(`Agent thread run id "${runId}" was rejected`);
      this.#rejectPendingOutputWaiters(state, runId, error);
    }
    // A suspended owner can hand its distributed lease to a fresh-turn
    // reservation before that successor has registered an output. If setup
    // then fails, release the transferred lease here; otherwise its renewal
    // timer would keep the thread locked indefinitely. Registered runs own
    // their lease through the normal completion finalizer instead.
    if (
      ownsThread &&
      !state.threadRunsById.has(runId) &&
      state.leaseRenewalTimers.has(runId) &&
      !options.callerOwnedHandoff
    ) {
      this.#releaseThreadLease(pubsub, key, runId);
    }
    if (ownsThread && !options.callerOwnedHandoff) {
      if (options.announceAbort !== false) {
        this.#publish(pubsub, key, { type: 'run-aborted', runId });
      }
      const target = abortHandoff ? this.#getThreadTarget(abortHandoff.streamOptions) : undefined;
      if (abortHandoff && target?.threadId) {
        this.#startDrainingPendingSignals(state, pubsub, key, {
          ...abortHandoff,
          runId,
          threadId: target.threadId,
          resourceId: target.resourceId,
        });
      } else {
        void this.#drainPendingIdleSignals(state, pubsub, key).catch(() => {});
      }
    }
  }

  /**
   * Clears the retained record for an approval-suspended run so it can be
   * re-reserved/re-registered by a resume on the same thread.
   *
   * The completion finalizer leaves `threadRunsById`/`threadKeysByRunId`/
   * `activeThreadRunIds`/`approvalSuspendedRunIds` in place for an
   * approval-suspended run so the thread stays blocked awaiting approval. The
   * fork's reservation guards (`reserveRun`/`registerRun`) reject a runId that
   * is still registered, which would wedge an approval resume that reuses the
   * same runId. Upstream resumes by simply re-`registerRun`ing the same id
   * (overwriting the record); we reproduce that within the fork's machinery by
   * quietly dropping the stale record here — without aborting subscribers,
   * rejecting waiters, or dropping pending signals queued behind the approval
   * (those must still flow to the resumed run). Returns true if a stale
   * approval-suspended record was cleared for this thread key.
   */
  #clearApprovalSuspendedRunForResume(state: AgentThreadRuntimeState, runId: string, key: string): boolean {
    // A retained record is released to a same-runId re-registration when the
    // prior segment can no longer produce visible work: any suspension kind
    // (suspended records are retained precisely so a later resume can
    // re-attach) or a segment already marked completed whose terminal delivery
    // is still being finalized by its completion watcher (the watcher's later
    // cleanup is identity/streamId-guarded, so it cannot clobber the new
    // registration). A live 'running' record still rejects duplicates.
    const retainedRecord = state.threadRunsById.get(runId);
    const suspended = this.#isSuspendedRun(state, runId) || retainedRecord?.lifecycle === 'suspended';
    const terminalInFlight = retainedRecord?.lifecycle === 'completed';
    if (!suspended && !terminalInFlight) return false;
    const reservedKey = state.threadKeysByRunId.get(runId);
    if (reservedKey !== undefined && reservedKey !== key) return false;
    // The suspension bookkeeping outlives this clear (below), so a concurrent duplicate resume
    // would still see the run as suspended. Once an earlier resume has cleared the retained record
    // and re-reserved or prepared the id, that live attempt owns it: refuse to clear it again, so
    // the duplicate fails at the reservation instead of tearing the winner down (PF-5928).
    if (!retainedRecord && (reservedKey !== undefined || state.preparedRunsById.has(runId))) return false;

    // Keep the suspension bookkeeping (PF-5928): the same-run re-registration clears only the
    // resumed call (#clearSuspendedToolCall, or the whole run when no call is named), so a
    // sibling call's suspension stays resumable for a queued concurrent approval.
    state.threadRunsById.delete(runId);
    if (retainedRecord) {
      state.threadRunsByStreamId.delete(retainedRecord.streamId);
      // The suspended run's watcher entry was already removed by its finalizer;
      // the resume registers a fresh streamId, so no stale watch entry remains.
    }
    if (state.threadKeysByRunId.get(runId) === key) {
      state.threadKeysByRunId.delete(runId);
    }
    if (state.activeThreadRunIds.get(key) === runId) {
      state.activeThreadRunIds.delete(key);
      state.activeThreadStreamIds.delete(key);
    }
    state.reservedAgentIdsByRunId.delete(runId);
    state.reservationOwnerTokensByRunId.delete(runId);
    return true;
  }

  #pendingUserMessageChunk(
    runId: string,
    signal: CreatedAgentSignal,
    status: 'pending' | 'queued',
  ): UserMessagePendingChunk | undefined {
    if (signal.type !== 'user' || signal.transient) return;
    const { data } = signal.toDataPart();
    return {
      type: 'data-user-message-pending',
      runId,
      from: ChunkFrom.AGENT,
      transient: true,
      data: { ...data, metadata: { ...data.metadata, status } },
    };
  }

  /**
   * Queues a signal for in-loop draining by a same-agent run that is already in
   * flight here, so it becomes that run's next model input instead of waiting for
   * the run to finish. If the run is parked on a suspension that auto-resume
   * answers, the signal starts the next turn instead.
   */
  #queueForActiveRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    record: AgentThreadRunRecord<any>,
    signal: CreatedAgentSignal,
    expiresWithRun = false,
  ) {
    this.#recordLocallyQueuedSignal(state, key, signal.id);
    if (record.registeredElsewhere) {
      // Another process resumed the run and executes it, so the signal is that execution's input: it admits it from
      // the `signal-enqueued` below, and runs the reply turn itself if the run parked there. No copy stays here: a
      // copy would start a second reply turn once that execution's turn ends and this stale record is released.
      // A user message is held until that execution admits it, like an idle forward: one that ends first never
      // admits it, and its terminal event queues the message here again as a new turn. (#30190)
      // A run-scoped signal (`expiresWithRun`) must never be replayed as a new turn if the remote run ends first.
      const senderKeepsCopy = !expiresWithRun && !!this.#pendingUserMessageChunk(record.runId, signal, 'pending');
      if (senderKeepsCopy) {
        const forwarded = state.forwardedIdleSignalsByThread.get(key) ?? new Map();
        forwarded.set(signal.id, {
          pendingIdle: {
            agent: record.agent,
            signal,
            runId: globalThis.crypto.randomUUID(),
            resourceId: record.resourceId ?? '',
            threadId: record.threadId,
            streamOptions: { ...record.streamOptions, abortSignal: undefined },
          },
          runId: record.runId,
        });
        state.forwardedIdleSignalsByThread.set(key, forwarded);
        this.#ensureThreadControlSubscription(state, pubsub, key);
        this.#watchForwardedIdleLease(state, pubsub, key);
      }
      this.#publish(pubsub, key, {
        type: 'signal-enqueued',
        runId: record.runId,
        signal: this.#serializeSignal(signal),
        sourceId: this.#getSourceId(),
        ...(senderKeepsCopy ? { senderKeepsCopy } : {}),
        ...(expiresWithRun ? { expireWithRun: true } : {}),
        ...this.#scopedForwardTargetFields(state, key, record.runId, expiresWithRun, {
          runtimeBindingId: record.runtimeBindingId,
          streamId: record.registeredElsewhere,
          leaseOwner: record.leaseOwner,
        }),
      });
      return;
    }
    this.#enqueueSignal(state, 'pending', key, signal);
    if (expiresWithRun) {
      this.#markRunScopedSignal(state, key, signal.id, this.#runScopedOwnerKey(record));
    }
    this.#publishPendingUserMessage(pubsub, key, record.runId, signal, 'pending');
    this.#notifyPendingSignals(state, key, signal);
    this.#publish(pubsub, key, {
      type: 'signal-enqueued',
      runId: record.runId,
      signal: this.#serializeSignal(signal),
      sourceId: this.#getSourceId(),
      ...(record.lifecycle === 'running' ? { ownerQueued: true } : {}),
      ...(expiresWithRun ? { expireWithRun: true } : {}),
      ...this.#scopedForwardTargetFields(state, key, record.runId, expiresWithRun, {
        runtimeBindingId: record.runtimeBindingId,
        streamId: record.streamId,
        leaseOwner: record.leaseOwner,
      }),
    });
    void this.#watchThreadRunCompletion(state, pubsub, key, record);
    this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, record);
  }

  /**
   * `#queueForActiveRun` for a run that keeps its signals in storage. Resolves
   * once the row committed; everything the map path announces at once is
   * announced only then. A run that closed in the meantime gets the signal as
   * the thread's next turn, unless the signal expires with the run: then
   * nothing is stored, and this resolves to `false`.
   */
  async #queueForStoredRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    record: AgentThreadRunRecord<any>,
    signal: CreatedAgentSignal,
    store: SignalsStoreRef,
    expiresWithRun = false,
  ): Promise<boolean> {
    this.#recordLocallyQueuedSignal(state, key, signal.id);
    let written: 'accepted' | 'run-closed';
    try {
      const onlyRunId = expiresWithRun ? record.runId : undefined;
      written = await this.#enqueueStoredSignal(state, key, store, signal, record, false, true, onlyRunId);
    } catch (error) {
      this.#forgetLocallyQueuedSignal(state, key, signal.id);
      throw error;
    }
    if (written === 'run-closed' && expiresWithRun) {
      this.#forgetLocallyQueuedSignal(state, key, signal.id);
      return false;
    }
    if (written === 'run-closed') {
      this.#announceLeftoverSignal(state, pubsub, key, record, signal);
      // A run resumed after it let go of the thread parks again without being the thread's signal run, and the
      // check the leftover triggered finds it holding the thread.
      this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, record);
      return true;
    }
    this.#publishSignalAvailable(record.agent, record.runId, signal.id);
    this.#publishPendingUserMessage(pubsub, key, record.runId, signal, 'pending');
    this.#notifyPendingSignals(state, key, signal, record.runId);
    this.#publish(pubsub, key, {
      type: 'signal-enqueued',
      runId: record.runId,
      signal: this.#serializeSignal(signal),
      sourceId: this.#getSourceId(),
      stored: true,
    });
    void this.#watchThreadRunCompletion(state, pubsub, key, record);
    this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, record);
    return true;
  }

  /**
   * `signal-enqueued` for a run this runtime holds that keeps its signals in
   * storage. The event says whether its sender stored the signal; when it did
   * not, this runtime is the one that stores it. Resolves once the insert
   * committed, so an event whose insert failed can be delivered again.
   */
  async #admitForwardedStoredSignal(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    subscription: ThreadControlSubscription,
    run: EndedThreadRun,
    data: Extract<AgentThreadStreamRuntimeEvent, { type: 'signal-enqueued' }>,
    store: SignalsStoreRef,
  ) {
    const { runId } = run;
    const expiresWithRun = data.expireWithRun === true;
    if (expiresWithRun) {
      const liveRecord = state.threadRunsById.get(runId);
      if (!liveRecord || liveRecord !== run || !this.#matchesScopedForwardTarget(state, key, runId, data)) {
        if (!data.stored) this.#publishCancelledUserMessages(pubsub, key, [data.signal.id]);
        return;
      }
    }
    subscription.admittedSignalIds.add(data.signal.id);
    const signal = createSignal(data.signal);
    if (!data.stored) {
      try {
        const onlyRunId = expiresWithRun ? runId : undefined;
        if (
          (await this.#enqueueStoredSignal(state, key, store, signal, run, false, !expiresWithRun, onlyRunId)) ===
          'run-closed'
        ) {
          // A cancel handled meanwhile deletes the row after it is inserted and announces that itself.
          if (!subscription.cancelledSignalIds.has(signal.id)) {
            if (expiresWithRun) {
              this.#publishCancelledUserMessages(pubsub, key, [signal.id]);
            } else {
              this.#announceLeftoverSignal(state, pubsub, key, run, signal);
              const parked = state.threadRunsById.get(runId);
              if (parked) this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, parked);
            }
          }
          return;
        }
      } catch (error) {
        // No row was stored, so a redelivery of the event may store it, unless a cancel named it meanwhile.
        if (!subscription.cancelledSignalIds.has(data.signal.id)) {
          subscription.admittedSignalIds.delete(data.signal.id);
          this.#forgetCurrentSignalAdmission(state, key, signal);
        }
        run.agent
          .__getLogger?.()
          ?.warn?.('Could not store a signal forwarded to a running run', { runId, signalId: signal.id, error });
        throw error;
      }
      // A sender that stored the row announced it itself.
      this.#publishSignalAvailable(run.agent, runId, signal.id);
    }
    if (this.#pendingUserMessageChunk(runId, signal, 'pending')) {
      this.#publish(pubsub, key, {
        type: 'user-message-admitted',
        signalId: signal.id,
        admittedRunId: runId,
        sourceId: this.#getSourceId(),
      });
    }
    this.#publishPendingUserMessage(pubsub, key, runId, signal, 'pending');
    this.#notifyPendingSignals(state, key, signal, runId);
    const record = state.threadRunsById.get(runId);
    // Input from another process can be the answer a run parked here is waiting for.
    if (record) this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, record);
    // The run ended here but is still the thread's signal run until it is settled, so the insert was accepted for it.
    // Its end-of-run check already ran, so run it again: the signal starts the thread's next turn.
    else this.#startDrainingPendingSignals(state, pubsub, key, run, { freshLease: true });
  }

  /**
   * Move the signals this runtime queued for a run that is only reserved into
   * the store the run registered with: conditional inserts for the run, in
   * queue order, joining the thread's writes now. Senders waiting for their
   * signal's insert get its outcome. A signal whose insert fails after its
   * sender was answered goes back to the front of the thread's pre-run queue,
   * for the thread's next storage-backed run here to move again. One the store
   * refuses because the run is no longer the thread's signal run is kept for
   * the thread's next run, and the thread is checked as at the end of a run;
   * one that expires with its run is dropped instead.
   * Resolves once every insert settled; never rejects.
   */
  #moveQueuedSignalsToStore(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    run: EndedThreadRun,
    store: SignalsStoreRef,
  ): Promise<void> {
    const { runId, agent } = run;
    const ownerKey = this.#runScopedOwnerKey(run);
    this.#dropRunScopedSignals(state, pubsub, key, owner => owner !== ownerKey);
    const signals = [
      ...this.#takeQueuedSignals(state, 'pre-run', key),
      ...this.#takeQueuedSignals(state, 'pending', key),
    ];
    const runScoped = new Set(state.runScopedSignalIdsByThread.get(key)?.keys());
    this.#forgetRunScopedSignals(state, key, runScoped);
    const waiters = state.storedSignals.takePreRunWaiters(runId);
    const unstored: CreatedAgentSignal[] = [];
    let leftForNextRun = false;
    const inserts = signals.map(signal => {
      const waiter = waiters.take(signal.id);
      const expiresWithRun = runScoped.has(signal.id);
      const onlyRunId = expiresWithRun ? runId : undefined;
      return this.#enqueueStoredSignal(state, key, store, signal, run, false, true, onlyRunId).then(
        written => {
          if (written === 'run-closed' && expiresWithRun) {
            this.#publishCancelledUserMessages(pubsub, key, [signal.id]);
            waiter?.resolve('discard');
            return;
          }
          if (written === 'run-closed') leftForNextRun = true;
          waiter?.resolve('deliver');
        },
        error => {
          if (waiter) {
            this.#forgetLocallyQueuedSignal(state, key, signal.id);
            return waiter.reject(error);
          }
          if (expiresWithRun) this.#markRunScopedSignal(state, key, signal.id, ownerKey);
          unstored.push(signal);
          agent
            .__getLogger?.()
            ?.error?.(
              "Could not store a signal sent while its run was starting; it waits in this process for the thread's next run",
              {
                agentId: agent.id,
                runId,
                threadId: run.threadId,
                resourceId: run.resourceId,
                signalId: signal.id,
                error,
              },
            );
        },
      );
    });
    // Waiters whose signal was no longer queued (cancelled, or taken elsewhere) have no insert to wait for.
    waiters.resolveRest();
    return Promise.all(inserts).then(() => {
      if (unstored.length) {
        // In send order, ahead of what was queued for the thread since.
        const later = this.#takeQueuedSignals(state, 'pre-run', key);
        for (const signal of [...unstored, ...later]) this.#enqueueSignal(state, 'pre-run', key, signal);
      }
      if (leftForNextRun) this.#startDrainingPendingSignals(state, pubsub, key, run, { freshLease: true });
    });
  }

  /**
   * Store as pending rows of the thread, in queue order, the signals this
   * runtime still queues for it with no run to take them, such as one put back
   * after its move into the store failed. Called inside a write of the
   * thread's stored signals. What fails to store stays queued, in order.
   */
  async #storeQueuedSignalsForThread(
    state: AgentThreadRuntimeState,
    key: string,
    store: ThreadSignalsStore,
    endedRun: EndedThreadRun,
  ): Promise<void> {
    const queued = [
      ...this.#takeQueuedSignals(state, 'pre-run', key),
      ...this.#takeQueuedSignals(state, 'pending', key),
    ];
    for (const [index, signal] of queued.entries()) {
      try {
        await this.#insertStoredSignal(state, key, store, signal);
      } catch (error) {
        endedRun.agent
          .__getLogger?.()
          ?.error?.("Could not store a signal queued in this process for the thread's next run", {
            agentId: endedRun.agent.id,
            threadId: endedRun.threadId,
            resourceId: endedRun.resourceId,
            signalId: signal.id,
            error,
          });
        const later = this.#takeQueuedSignals(state, 'pre-run', key);
        for (const left of [...queued.slice(index), ...later]) this.#enqueueSignal(state, 'pre-run', key, left);
        return;
      }
    }
  }

  /**
   * For a sender that just queued `signal` for `runId`, a durable run only
   * reserved here: settles once that run took the signal, by registering or,
   * when it keeps its signals in storage, by committing the signal's insert.
   * Rejects when the run ended before that and dropped the signal.
   */
  #preRunInsertWaiter(
    state: AgentThreadRuntimeState,
    runId: string,
    signal: CreatedAgentSignal,
  ): Promise<PreRunSignalDisposition> | undefined {
    if (state.threadRunsById.has(runId) || !state.threadKeysByRunId.has(runId)) return undefined;
    return state.storedSignals.preRunInsertWaiter(runId, signal);
  }

  /**
   * Answers the senders still waiting for `runId` to take the signals they
   * queued for it, now that it registered, failed to start or gave up its
   * reservation. A signal still queued here is kept for the thread's next run,
   * so its sender is told it was delivered. One dropped with the reservation
   * fails, so its sender can send it again.
   */
  #answerReservedRunInput(state: AgentThreadRuntimeState, runId: string) {
    if (state.threadRunsById.has(runId)) return state.storedSignals.settlePreRunWaiters(runId);
    const isQueued = (signal: CreatedAgentSignal) =>
      [state.preRunSignalsByThread, state.pendingSignalsByThread].some(queues =>
        [...queues.values()].some(queue => queue.includes(signal)),
      );
    state.storedSignals.failPreRunWaiters(
      runId,
      new AgentThreadSignalAdmissionError(
        'run-not-started',
        `Run ${runId} ended before it took this signal. Send the signal again.`,
      ),
      isQueued,
    );
  }

  /**
   * Release the thread lease of a storage-backed run that gives up its thread
   * here, and remember the run and the owner it held the lease under, so a
   * later end-of-run check of that run takes the lease over from it instead of
   * racing its release, and a signal forwarded to it late is kept for the
   * thread's next turn.
   */
  #releaseEndedStoredRun(state: AgentThreadRuntimeState, pubsub: PubSub | undefined, key: string, run: EndedThreadRun) {
    // Remembered before the release, which forgets the owner the run holds the lease under. A run that took the thread
    // over meanwhile keeps it: nothing sent from now on is for the ended one.
    const leaseOwner = this.#endedLeaseOwner(pubsub, run);
    const activeRunId = state.activeThreadRunIds.get(key);
    if (activeRunId === undefined || activeRunId === run.runId) this.#rememberEndedRun(state, pubsub, key, run);
    // The run's worker can take the lease back until it settles the run, so a sender in another process may be refused
    // the lease and forward to this run. Keep listening while the run may still hold the lease, checking once per lease TTL.
    const leaseProvider = this.#getLeaseProvider(this.#getPubSub(pubsub));
    const listen = () => {
      clearTimeout(state.recentlyEndedStoredRunTimers.get(key));
      const timer = setTimeout(async () => {
        if (state.recentlyEndedStoredRunTimers.get(key) !== timer) return;
        const mayHold = await this.#endedRunMayHoldThreadLease(leaseProvider, key, run);
        if (state.recentlyEndedStoredRunTimers.get(key) !== timer) return;
        if (mayHold) return listen();
        state.recentlyEndedStoredRunTimers.delete(key);
        this.#releaseUnusedThreadControlSubscription(state, key);
      }, AGENT_THREAD_LEASE_TTL_MS);
      timer.unref?.();
      state.recentlyEndedStoredRunTimers.set(key, timer);
    };
    listen();
    this.#releaseThreadLease(pubsub, key, run.runId, leaseOwner);
  }

  /** The exact owner an ended run held, or still holds, its thread lease under. */
  #endedLeaseOwner(pubsub: PubSub | undefined, run: EndedThreadRun): string {
    return run.leaseOwner ?? this.#threadLeaseOwner(pubsub, run.runId);
  }

  /** Remember `run` as the last one that ended on the thread here, with the owner it held the lease under. */
  #rememberEndedRun(state: AgentThreadRuntimeState, pubsub: PubSub | undefined, key: string, run: EndedThreadRun) {
    // Only what a follow-up start and a late forward read, not the run's record.
    const { agent, streamOptions, runId, resourceId, threadId, signalsStore, resolveSignalsStore, produced } = run;
    state.storedSignals.rememberEndedRun(
      key,
      { agent, streamOptions, runId, resourceId, threadId, signalsStore, resolveSignalsStore, produced },
      this.#endedLeaseOwner(pubsub, run),
    );
  }

  /** The owners under which no run of this process needs the thread's lease any more, though it may still hold it. */
  #endedLeaseOwners(state: AgentThreadRuntimeState, key: string): ReadonlySet<string> {
    const ended = state.storedSignals.endedRun(key);
    return new Set([...(ended ? [ended.leaseOwner] : []), ...(state.releasingLeaseOwners.get(key) ?? [])]);
  }

  /**
   * Take the thread lease for `toOwner` from the run that last ended here, when `lease` was refused because that run
   * still holds it: its broadcast is still going out, its worker didn't settle it yet, or its release is still on the
   * way. Only the exact owner the run held is taken over. A newer generation of the run that holds the lease took the
   * run over, and keeps it. The ended run's later owner-conditional release then frees nothing.
   * @param endedOwners - The ended owners as read before `lease` was asked for: a release can be answered right after it
   * @returns The acquisition after the takeover, or `undefined` when the lease isn't the ended run's
   */
  async #takeLeaseOfEndedRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub,
    key: string,
    toOwner: string,
    lease: ThreadLeaseAcquisition,
    acquire: () => Promise<ThreadLeaseAcquisition>,
    endedOwners: ReadonlySet<string>,
    prior?: { run: EndedThreadRun; leaseOwner: string },
  ): Promise<ThreadLeaseAcquisition | undefined> {
    if (lease.acquired || !lease.owner || (!endedOwners.has(lease.owner) && prior?.leaseOwner !== lease.owner))
      return undefined;
    const last = prior?.leaseOwner === lease.owner ? prior : state.storedSignals.endedRun(key);
    const ended = last?.leaseOwner === lease.owner ? last.run : undefined;
    // The workers of a produced run still finish it under the lease after this process read its end. Taking it from
    // them would make their last steps lose the run.
    if (ended?.produced) await this.#waitForProducedRunRelease(pubsub, key, ended.runId);
    const taken = await this.#getLeaseProvider(pubsub)
      .transferLease(key, lease.owner, toOwner, AGENT_THREAD_LEASE_TTL_MS)
      .catch(() => false);
    if (!taken) {
      // The run may have released the lease since the first attempt; then it is free to take.
      return acquire();
    }
    // The run no longer has a lease to renew; a refused renewal would stop its last steps as if it lost the thread.
    if (ended && state.leaseOwners.get(ended.runId) === lease.owner) this.#stopLeaseRenewal(pubsub, ended.runId);
    return { acquired: true, owner: toOwner };
  }

  /**
   * Whether a storage-backed run that ended here holds its thread lease, or may still take it back: its worker can
   * reclaim the lease while storage shows a live execution claim for the run, even after another owner held it for a
   * while. A read that fails or doesn't answer in time proves nothing, so it counts as held.
   */
  async #endedRunMayHoldThreadLease(provider: LeaseProvider, key: string, run: EndedThreadRun): Promise<boolean> {
    let owner: string | undefined;
    try {
      owner = await this.#readLeaseOwnerInTime(provider, key);
    } catch {
      return true;
    }
    if (owner !== undefined && threadLeaseRunId(owner) === run.runId) return true;
    let giveUp: ReturnType<typeof setTimeout> | undefined;
    const readClaim = async () => {
      const store = await run.agent.getMastraInstance?.()?.getStorage?.()?.getStore('workflows');
      if (!store?.supportsRunFencing()) return false;
      return ((await store.getRunOwnership({ runId: run.runId }))?.leaseExpiresAt ?? null) !== null;
    };
    return Promise.race([
      readClaim(),
      new Promise<boolean>(resolve => (giveUp = setTimeout(() => resolve(true), AGENT_THREAD_LEASE_RENEW_INTERVAL_MS))),
    ])
      .catch(() => true)
      .finally(() => clearTimeout(giveUp));
  }

  /**
   * Wait until the execution claim of a produced run that ended here is no longer live, before a check of its stored
   * leftovers starts a follow-up that takes the thread lease. This process can read the run's end while the run's last
   * step is still settling: the worker that ran it renews and may reclaim the thread lease under the same owner until
   * its settle releases the claim, and a follow-up that took the lease meanwhile makes that worker lose the run, which
   * then ends failed although it finished. A free lease the worker simply takes back. A run settled here releases its
   * claim in this process right after its end, and a run whose claim already lapsed or was released (never dispatched,
   * settled, parked) goes on at once. Without run fencing nothing records the claim, and the run goes on as before.
   *
   * A claim that is live, or that can't be read in time, is read again: the stored input waits in storage meanwhile,
   * so nothing is lost. A dead worker's claim stops being live once its lease expires, so the wait ends on its own.
   * It is given up when `wanted` turns false: the thread's state here was replaced, or another run holds the thread,
   * which then takes the stored input. It is given up too once the run's Mastra shuts down, checked before each read
   * and before the check goes on: an ended run has no record left for the runtime's shutdown to stop, and a follow-up
   * must not start in a process that is stopping. The stored input then waits for the thread's next run.
   * @param wanted - Whether the check this wait guards is still wanted
   * @returns Whether to go on with the check
   */
  async #waitForRunClaimRelease(run: EndedThreadRun, wanted: () => boolean): Promise<boolean> {
    for (;;) {
      if (this.#runHostShuttingDown(run)) return false;
      const claim = await this.#readRunClaimInTime(run);
      // Checked again after the read, which can take a while, and before a released claim lets the check go on.
      if (!wanted()) return false;
      if (claim === 'released' || claim === 'unfenced') return true;
      await new Promise(resolve => {
        const retry = setTimeout(resolve, DURABLE_THREAD_CLAIM_POLL_MS);
        retry.unref?.();
      });
    }
  }

  /**
   * One read of a run's execution claim, bounded as {@link #readLeaseOwnerInTime} bounds a lease read: store
   * resolution and the ownership read share one deadline. `unknown` when they fail or don't answer in time, which
   * says nothing about the claim; `unfenced` when storage has no run fencing to record one.
   */
  async #readRunClaimInTime(
    run: Pick<EndedThreadRun, 'agent' | 'runId'>,
    abortSignal?: AbortSignal,
  ): Promise<'live' | 'released' | 'unknown' | 'unfenced'> {
    const read = async () => {
      const store = await run.agent.getMastraInstance?.()?.getStorage?.()?.getStore('workflows');
      if (!store || !(await store.supportsRunFencing())) return 'unfenced' as const;
      return (await store.getRunOwnership({ runId: run.runId }))?.live === true
        ? ('live' as const)
        : ('released' as const);
    };
    try {
      return await this.#awaitLeaseRead(read, abortSignal, 'unknown');
    } catch (error) {
      if (abortSignal?.aborted) throw error;
      return 'unknown';
    }
  }

  /**
   * Whether a check that waits for `run`'s claim, for the thread at `key`, is still wanted: the run's Mastra isn't
   * shutting down, the thread's state here is still `state`, and no other run holds the thread.
   */
  #claimWaitWanted(pubsub: PubSub | undefined, state: AgentThreadRuntimeState, key: string, run: EndedThreadRun) {
    return () => {
      if (this.#runHostShuttingDown(run)) return false;
      const active = state.activeThreadRunIds.get(key);
      return (
        this.#statesByPubSub.get(this.#getPubSub(pubsub)) === state && (active === undefined || active === run.runId)
      );
    };
  }

  /** Whether the Mastra instance `run`'s agent belongs to has started shutting down. */
  #runHostShuttingDown(run: EndedThreadRun): boolean {
    return run.agent.getMastraInstance?.()?.__shuttingDown === true;
  }

  /**
   * A run's record exists: a storage-backed run moves what was queued here
   * while it was only reserved into its store, joining the thread's writes
   * now, so sends to the registered run stay behind those inserts. Its
   * workflow starts once they committed (see `storedSignalWritesSettled`).
   * Senders still waiting on the run's decision are released.
   */
  #takeQueuedSignalsAtRegistration(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    record: AgentThreadRunRecord<any>,
  ) {
    if (this.#isStorageBacked(record)) {
      // A run registered without its store resolves it only when there is something to move.
      const store =
        state.pendingSignalsByThread.has(key) || state.preRunSignalsByThread.has(key)
          ? this.#signalsStoreOf(record)
          : undefined;
      if (store) void this.#moveQueuedSignalsToStore(state, pubsub, key, record, store);
    }
    // The thread has a run again: a signal forwarded late to the run that ended before is not stored for it.
    state.storedSignals.forgetEndedRun(key);
    state.storedSignals.settlePreRunWaiters(record.runId);
  }

  /**
   * Settles once the writes this runtime started for the thread's stored
   * signals so far settled, such as the inserts a run's registration made for
   * what was sent while it was only reserved. A run's workflow starts after
   * them, so its first model request claims those signals.
   */
  storedSignalWritesSettled(store: ThreadSignalsStore, pubsub?: PubSub): Promise<void> | undefined {
    return this.#getState(pubsub).storedSignals.writesSettled(this.#threadKey(store.resourceId, store.threadId));
  }

  /**
   * After a signal whose run closed first was kept as a pending row of the
   * thread (`#enqueueStoredSignal` with `keepWhenClosed`), in the process that
   * started that run: present it, then run the end-of-run check again, since
   * the run's own check may have found nothing.
   */
  #announceLeftoverSignal(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    endedRun: EndedThreadRun,
    signal: CreatedAgentSignal,
  ): void {
    this.#publishPendingUserMessage(pubsub, key, endedRun.runId, signal, 'pending');
    this.#startDrainingPendingSignals(state, pubsub, key, endedRun, { freshLease: true });
  }

  /**
   * Hand a signal to a run another process holds. When this sender may store
   * for it (see `#runSignalsStore`), the row is inserted here and the event
   * only carries bookkeeping; otherwise the process holding the run stores it
   * when the event arrives. Returns `false` when the store reports that run
   * closed.
   */
  #scopedForwardTargetFields(
    state: AgentThreadRuntimeState,
    key: string,
    targetRunId: string,
    expireWithRun: boolean,
    explicit?: { runtimeBindingId?: string; streamId?: string; leaseOwner?: string },
  ): { targetRuntimeBindingId?: string; targetStreamId?: string; targetLeaseOwner?: string } {
    if (!expireWithRun) return {};
    const remoteIdentity = state.remoteStreamIdentityByThread.get(key);
    const observed = remoteIdentity?.runId === targetRunId ? remoteIdentity : undefined;
    const targetRuntimeBindingId = explicit?.runtimeBindingId ?? observed?.runtimeBindingId;
    const targetStreamId = explicit?.streamId ?? observed?.streamId;
    const candidateLeaseOwner = explicit?.leaseOwner ?? observed?.leaseOwner;
    const targetLeaseOwner = candidateLeaseOwner || undefined;
    return {
      ...(targetRuntimeBindingId !== undefined ? { targetRuntimeBindingId } : {}),
      ...(targetStreamId !== undefined ? { targetStreamId } : {}),
      ...(targetLeaseOwner !== undefined ? { targetLeaseOwner } : {}),
    };
  }

  #hasVerifiableScopedTarget(fields: {
    targetRuntimeBindingId?: string;
    targetStreamId?: string;
    targetLeaseOwner?: string;
  }): boolean {
    return (
      fields.targetRuntimeBindingId !== undefined ||
      fields.targetStreamId !== undefined ||
      isExecutionUniqueLeaseOwner(fields.targetLeaseOwner)
    );
  }

  #matchesScopedForwardTarget(
    state: AgentThreadRuntimeState,
    key: string,
    runId: string,
    data: Extract<AgentThreadStreamRuntimeEvent, { type: 'signal-enqueued' }>,
  ): boolean {
    if (!this.#hasVerifiableScopedTarget(data)) return false;
    const targetRecord = state.threadRunsById.get(runId);
    if (targetRecord) {
      if (targetRecord.lifecycle === 'completed') return false;
      if (data.targetRuntimeBindingId !== undefined && targetRecord.runtimeBindingId !== data.targetRuntimeBindingId) {
        return false;
      }
      if (data.targetStreamId !== undefined && targetRecord.streamId !== data.targetStreamId) {
        return false;
      }
      if (data.targetLeaseOwner !== undefined) {
        const currentLeaseOwner = targetRecord.leaseOwner ?? state.leaseOwners.get(runId);
        if (currentLeaseOwner !== data.targetLeaseOwner) return false;
      }
      return true;
    }
    // Cold wake-loss can forward to a run that is still locally reserved and already holds a
    // unique per-attempt lease token; it has no streamId or runtimeBindingId yet.
    if (state.activeThreadRunIds.get(key) === runId && state.threadKeysByRunId.get(runId) === key) {
      if (data.targetRuntimeBindingId !== undefined || data.targetStreamId !== undefined) return false;
      if (!isExecutionUniqueLeaseOwner(data.targetLeaseOwner)) return false;
      const reservedLeaseOwner = state.leaseOwners.get(runId) ?? state.leaseOwnerTokensByRunId.get(runId);
      return reservedLeaseOwner === data.targetLeaseOwner;
    }
    return false;
  }

  async #forwardSignal(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    agent: Agent<any, any, any, any>,
    runId: string,
    signal: CreatedAgentSignal,
    queued = false,
    expireWithRun = false,
    targetIdentity?: { runtimeBindingId?: string; streamId?: string; leaseOwner?: string },
  ): Promise<boolean> {
    const target = forwardedSignalRunId(runId);
    const scopedFields = this.#scopedForwardTargetFields(state, key, target, expireWithRun, targetIdentity);
    const remoteBindingId = scopedFields.targetRuntimeBindingId;
    if (expireWithRun && !this.#hasVerifiableScopedTarget(scopedFields)) {
      return false;
    }
    // Never store an `expireWithRun` signal unscoped: without the target execution's runtimeBindingId
    // we must route through `signal-enqueued` so the owner holding the binding stores it scoped.
    const canStoreDirectly = !expireWithRun || remoteBindingId !== undefined;
    const store = canStoreDirectly ? await this.#runSignalsStore(state, agent, target, key) : undefined;
    if (store) {
      if (
        (await this.#enqueueStoredSignal(
          state,
          key,
          store,
          signal,
          {
            runId: target,
            agent,
            ...(remoteBindingId !== undefined ? { runtimeBindingId: remoteBindingId } : {}),
            ...(scopedFields.targetStreamId !== undefined ? { streamId: scopedFields.targetStreamId } : {}),
          },
          queued,
          false,
          expireWithRun ? target : undefined,
          true,
        )) === 'run-closed'
      ) {
        return false;
      }
      // The hint makes the run's model request step claim again, cutting a reasoning-only request short, and a
      // queued row is one that claim never returns.
      if (!queued) this.#publishSignalAvailable(agent, target, signal.id);
      this.#recordLocallyQueuedSignal(state, key, signal.id);
      state.locallyQueuedSignalIdsByThread.get(key)?.set(signal.id, target);
    }
    await this.#publishAndWait(pubsub, key, {
      type: 'signal-enqueued',
      runId,
      signal: this.#serializeSignal(signal),
      sourceId: this.#getSourceId(),
      ...(store ? { stored: true } : {}),
      ...(queued ? { queued: true } : {}),
      ...(expireWithRun ? { expireWithRun: true } : {}),
      ...scopedFields,
    }).catch(error => {
      // A queued row is durable, but a queued signal the owner never stored is only in this event.
      if (queued && !store) throw error;
    });
    return true;
  }

  /**
   * Whether a sender here may store a signal itself for `runId`, a run this
   * process does not hold, decided without resolving anything: the run is one
   * of the same agent that announced it keeps its signals in storage, and the
   * agent's memory is a fixed instance. A run held here, or any other run, is
   * reached through the event its holder stores or queues from.
   */
  #mayStoreForRunHeldElsewhere(
    state: AgentThreadRuntimeState,
    agent: Agent<any, any, any, any>,
    runId: string,
  ): boolean {
    if (state.threadRunsById.has(runId) || state.threadKeysByRunId.has(runId)) return false;
    return (
      state.remoteAgentIdsByRunId.get(runId) === agent.id &&
      state.storedSignals.isRemoteRunStored(runId) &&
      maySignalsBeStored(agent) &&
      agent.__hasFixedMemory?.() === true
    );
  }

  /**
   * Hand `signal` to `ownerRunId`, a run another process holds. Queued input must wait for that run to end, so it is
   * never a row the run would claim: for a storage-backed run it is stored as a queued row, otherwise it travels as a
   * marked event its holder queues, and a failed publish of that event rejects. Other input is stored for a
   * storage-backed run and published otherwise, ignoring publish failure. Answers false only when the storage-backed
   * run ended before it took the row.
   */
  async #forwardToOwner(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    agent: Agent<any, any, any, any>,
    ownerRunId: string,
    signal: CreatedAgentSignal,
    queued: boolean,
    expireWithRun = false,
    targetIdentity?: { runtimeBindingId?: string; streamId?: string; leaseOwner?: string },
  ): Promise<boolean> {
    const target = forwardedSignalRunId(ownerRunId);
    if (this.#mayStoreForRunHeldElsewhere(state, agent, target)) {
      // The evented engine keeps queued input durable: a queued row the owner's run never claims and the store
      // makes pending when that run ends, so a crash of the owner does not lose it.
      return this.#forwardSignal(state, pubsub, key, agent, ownerRunId, signal, queued, expireWithRun, targetIdentity);
    }
    const scopedFields = this.#scopedForwardTargetFields(state, key, target, expireWithRun, targetIdentity);
    if (expireWithRun && !this.#hasVerifiableScopedTarget(scopedFields)) {
      return false;
    }
    const published = this.#publishAndWait(pubsub, key, {
      type: 'signal-enqueued',
      runId: ownerRunId,
      signal: this.#serializeSignal(signal),
      sourceId: this.#getSourceId(),
      ...(queued ? { queued: true } : {}),
      ...(expireWithRun ? { expireWithRun: true } : {}),
      ...scopedFields,
    });
    await (queued ? published : published.catch(() => {}));
    return true;
  }

  /**
   * Where `runId` keeps its signals as far as this process knows: the
   * decision on its record here (none for a run only reserved here), or, for
   * a run another process holds that passes `#mayStoreForRunHeldElsewhere`,
   * the agent's store when it is shared by every process. A process without
   * the run's request context never resolves a memory given as a function.
   */
  async #runSignalsStore(
    state: AgentThreadRuntimeState,
    agent: Agent<any, any, any, any>,
    runId: string,
    key: string,
  ): Promise<ThreadSignalsStore | undefined> {
    if (state.threadRunsById.has(runId) || state.threadKeysByRunId.has(runId)) {
      const record = state.threadRunsById.get(runId);
      return record && this.#isStorageBacked(record) ? await this.#signalsStoreOf(record) : undefined;
    }
    const thread = this.#mayStoreForRunHeldElsewhere(state, agent, runId) ? threadOfKey(key) : undefined;
    const store = thread ? await resolveThreadSignalsStore(agent, thread) : undefined;
    return store?.store.pendingSignalsSharedAcrossProcesses ? store : undefined;
  }

  /** Whether `run` keeps its signals in storage, resolved or not. */
  #isStorageBacked(run: Pick<EndedThreadRun, 'signalsStore' | 'resolveSignalsStore'>): boolean {
    return !!(run.signalsStore || run.resolveSignalsStore);
  }

  /**
   * Where `run` keeps its signals: its store, or, for a run registered without
   * it, a resolution that is kept once it succeeds and shared by the calls
   * made while it is pending. `undefined` for a run that keeps them in this
   * runtime's queues.
   */
  #signalsStoreOf(run: Pick<EndedThreadRun, 'signalsStore' | 'resolveSignalsStore'>): SignalsStoreRef | undefined {
    const resolve = run.resolveSignalsStore;
    if (run.signalsStore || !resolve) return run.signalsStore;
    const pending = this.#storeResolutions.get(run);
    if (pending) return pending;
    const resolving = Promise.resolve()
      .then(resolve)
      .catch(() => undefined)
      .then(store => {
        // A failure is not kept: the next call resolves again.
        this.#storeResolutions.delete(run);
        if (store) run.signalsStore = store;
        return store;
      });
    this.#storeResolutions.set(run, resolving);
    return resolving;
  }

  /**
   * Insert a signal as a pending row of the thread, behind this process's
   * earlier writes for it. With `to` the row is only inserted while that run
   * is the thread's signal run, and a thread without a row rejects. With
   * `keepWhenClosed`, a run that closed first leaves the signal as a pending
   * row for the thread's next turn, inserted in the same write: a cancel
   * handled after this call is ordered after that insert too, so it deletes
   * the row. The answer is still `run-closed`. With `onlyRunId` the signal
   * expires with that run, so no other run ever takes the row, and a run that
   * closed first leaves none.
   */
  #enqueueStoredSignal(
    state: AgentThreadRuntimeState,
    key: string,
    storeRef: SignalsStoreRef,
    signal: CreatedAgentSignal,
    to?: { runId: string; agent: Agent<any, any, any, any>; runtimeBindingId?: string; streamId?: string },
    queued = false,
    keepWhenClosed = false,
    onlyRunId?: string,
    remote = false,
  ): Promise<'accepted' | 'run-closed'> {
    return state.storedSignals.runWrite(key, async () => {
      const store = storeRef instanceof Promise ? await storeRef : storeRef;
      if (!store) {
        throw new Error(
          `The memory storage that keeps the signals of ${describeThreadKey(key)} could not be resolved, so the signal was not stored`,
        );
      }
      const written = await this.#insertStoredSignal(state, key, store, signal, to, queued, onlyRunId, remote);
      if (written === 'run-closed' && keepWhenClosed && onlyRunId === undefined) {
        await this.#insertStoredSignal(state, key, store, signal);
      }
      return written;
    });
  }

  /** The insert of `#enqueueStoredSignal`, for a caller already inside a write of the thread's stored signals. */
  async #insertStoredSignal(
    state: AgentThreadRuntimeState,
    key: string,
    store: ThreadSignalsStore,
    signal: CreatedAgentSignal,
    to?: { runId: string; agent: Agent<any, any, any, any>; runtimeBindingId?: string; streamId?: string },
    queued = false,
    onlyRunId?: string,
    remote = false,
  ): Promise<'accepted' | 'run-closed'> {
    const message = signal.toDBMessage({ threadId: store.threadId, resourceId: store.resourceId });
    if (onlyRunId !== undefined) {
      if (!to?.runtimeBindingId) return 'run-closed';
      expireRowWithRun(message, onlyRunId, to.runtimeBindingId);
    }
    const recordAccepted = state.storedSignals.stampNewRow(key, message);
    const written = await store.store.enqueuePendingSignal({
      message,
      ...(to ? { toRunId: to.runId } : {}),
      ...(queued ? { queued: true } : {}),
    });
    if (written === 'thread-not-found') {
      throw new Error(
        `Thread ${store.threadId} of resource ${store.resourceId} was not found in the memory storage of agent ${to?.agent.id}, so the signal was not stored`,
      );
    }
    if (written === 'accepted') {
      recordAccepted();
      if (onlyRunId !== undefined) {
        state.storedSignals.noteRunScoped(key, signal.id, to ? this.#runScopedOwnerKey(to) : onlyRunId, remote);
      }
    }
    return written;
  }

  /**
   * PF-7473 for a thread whose signals are stored: delete the pending rows that expired with `endedRun` or with
   * another execution that no longer holds the thread, before any row starts a follow-up. Called inside a write of the
   * thread's stored signals. A row this process doesn't know of, or fails to delete, still goes to no other run: its
   * mark keeps it out of every claim but its own execution's.
   */
  async #expireStoredSignals(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    store: ThreadSignalsStore,
    endedRun: Pick<EndedThreadRun, 'runId' | 'runtimeBindingId' | 'streamId'>,
  ): Promise<void> {
    const endedOwnerKey = this.#runScopedOwnerKey(endedRun);
    const activeOwnerKey = this.#activeRunScopedOwnerKey(state, key);
    this.#dropRunScopedSignals(state, pubsub, key, owner => owner === endedOwnerKey || owner !== activeOwnerKey);
    // Storage skips rows a run already took. Only announce the rows it actually deleted.
    const dropped = await state.storedSignals.cancelExpired(key, endedOwnerKey, activeOwnerKey, ids =>
      store.store.cancelPendingSignals({ threadId: store.threadId, ids }),
    );
    this.#publishCancelledUserMessages(pubsub, key, dropped);
  }

  /**
   * Tell the process running `runId`'s model request that a row for it committed, on the transport its abort
   * requests travel on, where every executing process listens. The row reaches the run's next drain either way, so
   * a failed publish changes nothing the sender is told.
   */
  #publishSignalAvailable(agent: Agent<any, any, any, any>, runId: string, signalId: string): void {
    const logWarning = (error: unknown) =>
      agent.__getLogger?.()?.warn?.('Could not announce a stored signal to the run executing it', {
        runId,
        signalId,
        error,
      });
    try {
      const pubsub = agent.__getStreamBus()?.forRun(agent.__usesSharedRunLog()).pubsub;
      if (pubsub) void publishSignalAvailable(pubsub, runId, signalId).catch(logWarning);
    } catch (error) {
      logWarning(error);
    }
  }

  /**
   * The store of the thread's signals as far as this process knows: the
   * decision of the run it registered there or of the follow-up turn it is
   * starting there, or, when it holds none, the calling agent's when its
   * memory is a fixed instance and the thread's run is known to keep its
   * signals in storage (a run another process announced so, or, on an idle
   * thread, the storage-backed run that last ended here). A
   * memory given as a function is never resolved without the run's request
   * context, so on an idle thread its stored rows wait for the thread's next
   * run and a cancel reports no id for them.
   */
  #threadSignalsStore(
    state: AgentThreadRuntimeState,
    key: string,
    agent?: Agent<any, any, any, any>,
  ): SignalsStoreRef | undefined {
    const runId = state.activeThreadRunIds.get(key);
    const record = runId ? state.threadRunsById.get(runId) : undefined;
    if (record) return this.#signalsStoreOf(record);
    // A follow-up waiting for the thread's lease has no record yet, and its first claim takes every pending row.
    const draining = state.drainingPendingSignalsByThread.get(key);
    if (runId && draining?.runId === runId) return draining.store;
    const ended = runId ? undefined : state.storedSignals.endedRun(key)?.run;
    const storageBacked = runId ? state.storedSignals.isRemoteRunStored(runId) : ended && this.#isStorageBacked(ended);
    const thread =
      storageBacked && agent && maySignalsBeStored(agent) && agent.__hasFixedMemory?.() ? threadOfKey(key) : undefined;
    return thread ? resolveThreadSignalsStore(agent, thread).catch(() => undefined) : undefined;
  }

  #publishPendingUserMessage(
    pubsub: PubSub | undefined,
    key: string,
    runId: string,
    signal: CreatedAgentSignal,
    status: 'pending' | 'queued',
  ) {
    const chunk = this.#pendingUserMessageChunk(runId, signal, status);
    if (chunk) this.#publish(pubsub, key, { type: 'user-message-presentation', runId, chunk });
  }

  #publishCancelledUserMessages(pubsub: PubSub | undefined, key: string, signalIds: string[]) {
    for (const id of signalIds) {
      this.#publish(pubsub, key, {
        type: 'user-message-presentation',
        chunk: { type: 'data-user-message-cancelled', runId: '', from: ChunkFrom.AGENT, transient: true, data: { id } },
      });
    }
  }

  async #persistSignal(
    agent: Agent<any, any, any, any>,
    signal: CreatedAgentSignal,
    resourceId: string,
    threadId: string,
    streamOptions?: AgentExecutionOptions<any>,
  ) {
    // Transient signals are delivery-only: never save them as messages, even when the
    // active-behavior asked to persist. Honored here (not just in the memory layer) so it holds
    // for any memory implementation, including ones without a signal-aware save filter.
    if (signal.transient) return;
    const requestContext = streamOptions?.requestContext;
    const memory = await agent.getMemory({ requestContext });
    if (!memory) return;
    const message = signal.toDBMessage({ resourceId, threadId });
    await persistGeneratedMessages(
      memory,
      { messages: [message], ...{ observationalMemorySourceWriteGuard: resolveSignalSourceWriteGuard(streamOptions) } },
      [message.id],
    );
  }

  #broadcastPersistedSignal(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    runId: string,
    agentId: string,
    signal: CreatedAgentSignal,
    resourceId: string,
    threadId: string,
  ) {
    let finish!: () => void;
    const finished = new Promise<void>(resolve => {
      finish = resolve;
    });
    // Mirror the shape every real `start` emitter uses (see loop/workflows/stream.ts).
    // The messageId is derived from the signal id rather than reused verbatim so
    // consumers keying messages by id don't collide with the persisted signal row.
    const startChunk: ChunkType = {
      type: 'start',
      runId,
      from: ChunkFrom.AGENT,
      payload: { id: agentId, messageId: `persisted-signal:${signal.id}` },
    };
    const parts: any[] = [
      startChunk,
      { ...signal.toDataPart(), runId },
      {
        type: 'finish',
        runId,
        from: ChunkFrom.AGENT,
        payload: {
          stepResult: { reason: 'stop' },
          output: {
            usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
          },
        },
      },
    ];
    const output = {
      runId,
      status: 'running',
      fullStream: new ReadableStream({
        start(controller) {
          for (const part of parts) controller.enqueue(part);
          controller.close();
          finish();
        },
      }),
      _waitUntilFinished: () => finished,
    } as MastraModelOutput<any>;
    const { streamId, streamSeq } = this.#nextStreamIdentity(state, runId);
    const leaseOwner = this.#leaseOwnerForRun(state, runId);
    const {
      output: outputForSubscribers,
      createSubscriberStream,
      startBroadcast,
      abortBroadcast,
    } = this.#withBroadcastStream(output, pubsub, key, streamId);
    const record: AgentThreadRunRecord<any> = {
      agent: { id: `persisted-signal:${signal.id}` } as Agent<any, any, any, any>,
      output,
      runId,
      streamId,
      streamSeq,
      lifecycle: 'running',
      threadId,
      resourceId,
      streamOptions: {},
      createSubscriberStream,
      abortBroadcast,
      leaseOwner,
    };

    state.threadRunsById.set(runId, record);
    state.threadRunsByStreamId.set(streamId, record);
    state.registeredStreamIds.set(streamId, true);
    state.threadKeysByRunId.set(runId, key);
    state.activeThreadRunIds.set(key, runId);
    state.activeThreadStreamIds.set(key, streamId);
    // Each broadcast holds the thread lease under its own owner, so signals persisted in a row take it in turn.
    const acquireLease = () => this.#getLeaseProvider(pubsub).acquireLease(key, leaseOwner, AGENT_THREAD_LEASE_TTL_MS);
    const previousBroadcast = state.persistedSignalBroadcasts.get(key);
    let endBroadcast!: () => void;
    const broadcastEnded = new Promise<void>(resolve => {
      endBroadcast = resolve;
    });
    state.persistedSignalBroadcasts.set(key, broadcastEnded);
    const registered = (previousBroadcast ? previousBroadcast.then(acquireLease) : acquireLease()).then(lease => {
      if (!lease.acquired) throw new Error(`Agent thread run id "${runId}" lost its persisted-signal lease`);
      this.#startLeaseRenewal(this.#getPubSub(pubsub), key, runId);
      return this.#publishAndWait(pubsub, key, {
        type: 'run-registered',
        runId,
        streamId,
        streamSeq,
        sourceId: this.#getSourceId(),
        leaseOwner,
        agentId,
      });
    });
    const broadcast = registered.then(startBroadcast, startBroadcast).catch(() => {});
    // PR #202 review (P2): the synthetic output's `finish()` fires at stream
    // CONSTRUCTION, long before an async pubsub has published the stream-parts.
    // Publishing `run-completed` off `_waitUntilFinished()` alone let remote
    // subscribers observe completion FIRST, delete the remote run, and ignore
    // the late persisted-signal parts. Gate completion on registration + the
    // stream-part broadcast settling.
    void Promise.allSettled([outputForSubscribers._waitUntilFinished(), broadcast]).then(() => {
      setTimeout(() => {
        void (async () => {
          try {
            await this.#publishTerminalAndWait(pubsub, key, {
              type: 'run-completed',
              runId,
              streamId,
              // The signal this run rebroadcasts is persisted by definition, so
              // once run-completed lands its entries can leave the topic.
              persisted: true,
              status: 'success',
              leaseOwner,
            });
            // Upstream (#30593): the outcome stays for subscribers that open the thread later.
            await this.#trimRun(pubsub, key, runId).catch(() => {});
          } catch {
            // A terminal broker failure cannot retain the synthetic run and
            // lease indefinitely; local teardown remains bounded and truthful.
          } finally {
            state.threadRunsByStreamId.delete(streamId);
            if (state.threadRunsById.get(runId) === record) {
              state.threadRunsById.delete(runId);
              state.threadKeysByRunId.delete(runId);
            }
            if (state.activeThreadRunIds.get(key) === runId && state.activeThreadStreamIds.get(key) === streamId) {
              state.activeThreadRunIds.delete(key);
              state.activeThreadStreamIds.delete(key);
            }
            // Contenders park on this run's reservation lifecycle (fork
            // waitForCrossAgentThreadRun); wake them now that it cleared.
            this.#resolveReservationWaiters(state, runId);
            await this.#releaseThreadLeaseOwner(this.#getPubSub(pubsub), key, runId, leaseOwner).catch(() => {});
            if (state.persistedSignalBroadcasts.get(key) === broadcastEnded)
              state.persistedSignalBroadcasts.delete(key);
            endBroadcast();
          }
        })();
      }, 0);
    });
  }

  async #persistAndBroadcastIdleSignal(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    runId: string,
    agent: Agent<any, any, any, any>,
    signal: CreatedAgentSignal,
    resourceId: string,
    threadId: string,
    streamOptions?: AgentExecutionOptions<any>,
  ) {
    if (signal.transient) return;

    state.persistingIdleRunIds.add(runId);
    try {
      await this.#persistSignal(agent, signal, resourceId, threadId, streamOptions);
      this.#broadcastPersistedSignal(state, pubsub, key, runId, agent.id, signal, resourceId, threadId);
    } finally {
      state.persistingIdleRunIds.delete(runId);
    }
  }

  /**
   * Evict SUSPENDED records parked longer than {@link AGENT_SUSPENDED_RUN_TTL_MS}.
   * Called lazily on each registration so cleanup is proportional to activity and
   * zero-cost when idle — mirrors the internal-workflow registry sweep. Bounds the
   * records left behind by abandoned suspends and by resumes that land on a
   * different instance (which never clean the origin instance's record).
   *
   * An expiring record only proves that this runtime no longer owns warm state.
   * Another instance may have resumed the same runId and taken over its lease, so
   * cleanup must remain local: stop this runtime's renewal timer and let an
   * abandoned lease expire naturally instead of releasing or broadcasting a
   * terminal event that could disrupt the resumed run.
   */
  #sweepStaleSuspendedRecords(state: AgentThreadRuntimeState, pubsub: PubSub | undefined) {
    const now = Date.now();
    for (const [runId, sweptAt] of state.sweptLeasedRunIds) {
      if (now - sweptAt > AGENT_THREAD_LEASE_TTL_MS && !state.pendingLeaseRenewals.has(runId)) {
        state.sweptLeasedRunIds.delete(runId);
        state.sweptLeaseAgentIds.delete(runId);
      }
    }
    for (const [streamId, record] of state.threadRunsByStreamId) {
      if (record.lifecycle !== 'suspended' || record.suspendedAt === undefined) continue;
      if (now - record.suspendedAt <= AGENT_SUSPENDED_RUN_TTL_MS) continue;
      state.threadRunsByStreamId.delete(streamId);
      state.watchedThreadStreamIds.delete(streamId);
      // Dropping the record is not the run's end, so its stream keeps no ended-here mark.
      state.registeredStreamIds.delete(streamId);
      // A same-instance resume re-registers the run under a newer streamId, so a
      // record that is no longer the run's current record is just the superseded
      // older stream: dropping its stream entry above is enough. Only the current
      // record (an abandoned suspend) gets the full run-level teardown below.
      if (state.threadRunsById.get(record.runId) !== record) continue;
      const staleKey = this.#threadKey(record.resourceId, record.threadId);
      state.threadRunsById.delete(record.runId);
      state.threadKeysByRunId.delete(record.runId);
      this.#clearSuspendedRun(state, record.runId);
      this.#stopLeaseRenewal(this.#getPubSub(pubsub), record.runId);
      // Remove the retired token from local reuse while leaving any distributed
      // lease untouched. Another instance may already own the resumed run, and an
      // abandoned lease will expire naturally now that renewal has stopped.
      if (state.leaseOwnerTokensByRunId.get(record.runId) === record.leaseOwner) {
        state.leaseOwnerTokensByRunId.delete(record.runId);
      }
      state.sweptLeasedRunIds.set(record.runId, now);
      state.sweptLeaseAgentIds.set(record.runId, record.agent.id);
      state.displacedRecords.set(record, 'moved-on');
      // A run parked across its suspension keeps its stream open, so subscribers
      // reading it would never reach the runs queued behind it. Only this record's
      // stream: a subscriber may be reading another instance's resume of the run.
      this.#stopReadingDisplacedRun(state, record.runId, streamId);
      if (
        state.activeThreadRunIds.get(staleKey) === record.runId &&
        state.activeThreadStreamIds.get(staleKey) === streamId
      ) {
        state.activeThreadRunIds.delete(staleKey);
        state.activeThreadStreamIds.delete(staleKey);
      }
      this.#releaseUnusedThreadControlSubscription(state, staleKey);
    }
  }

  /**
   * @internal The thread stream this process holds for `runId`. A stream continued with `continueRun` keeps the id
   * it was registered with, which `continueRun` does not return because its callers only need to know whether it
   * continued. Read it right after `continueRun` returns `true`: a later registration of the run replaces it.
   */
  getThreadRunStreamId(runId: string, pubsub?: PubSub): string | undefined {
    return this.#getState(pubsub).threadRunsById.get(runId)?.streamId;
  }

  /**
   * @internal Whether the thread stream this process holds for `runId` is written by the run's producers. A resume
   * that continues the stream with `continueRun` keeps that mode, so it reads it here for the claim it dispatches.
   */
  isThreadRunProduced(runId: string, pubsub?: PubSub): boolean {
    return this.#getState(pubsub).threadRunsById.get(runId)?.produced === true;
  }

  /**
   * @internal The claim generation of the execution producing the thread stream this process holds for `runId`, so a
   * caller can tell it from a newer stream another process registered for the run.
   */
  getThreadRunGeneration(runId: string, pubsub?: PubSub): number | undefined {
    return this.#getState(pubsub).threadRunsById.get(runId)?.generation;
  }

  /**
   * Keep the run's open thread stream for a resume in the process that registered it, instead of registering a new
   * one. Returns `false` when the stream cannot continue, so the caller registers a new stream.
   */
  continueRun<OUTPUT>(
    agent: Agent<any, any, any, any>,
    output: MastraModelOutput<OUTPUT>,
    streamOptions: AgentExecutionOptions<OUTPUT>,
    pubsub?: PubSub,
    claim?: AgentThreadRunClaim & { generation?: number },
  ): boolean {
    const state = this.#getState(pubsub);
    this.#sweepStaleSuspendedRecords(state, pubsub);
    const existing = state.threadRunsById.get(output.runId);
    const named = this.#getThreadTarget(streamOptions);
    // A resume can name only its run, as Inngest's `approveToolCall({ runId, toolCallId })` does. It continues on the
    // thread the run holds; otherwise the answered approval stays recorded and the run never gives up the thread
    // to a follow-up queued behind it. (#30190)
    // A resume that names another resource is not this run's; it keeps the old path and registers separately.
    const continuesOwnThread =
      !named.threadId &&
      existing !== undefined &&
      (named.resourceId === undefined || named.resourceId === existing.resourceId);
    const { threadId, resourceId } = continuesOwnThread ? existing : named;
    if (!threadId) return false;
    const key = this.#threadKey(resourceId, threadId);
    if (
      !existing?.continuation?.canContinue() ||
      existing.agent !== agent ||
      existing.threadId !== threadId ||
      existing.resourceId !== resourceId ||
      state.activeThreadRunIds.get(key) !== output.runId ||
      state.activeThreadStreamIds.get(key) !== existing.streamId ||
      (output.status !== 'running' && output.status !== 'suspended') ||
      existing.lifecycle === 'completed' ||
      existing.lifecycle === 'failed' ||
      existing.lifecycle === 'aborted'
    ) {
      return false;
    }

    const resumedToolCallId = (streamOptions as AgentExecutionOptions<OUTPUT> & { toolCallId?: string }).toolCallId;
    if (resumedToolCallId) this.#clearSuspendedToolCall(state, output.runId, resumedToolCallId);
    else this.#clearSuspendedRun(state, output.runId);
    existing.lifecycle = 'running';
    // A resume that names no thread keeps the run's thread and resource, and the memory settings it does not pass
    // itself, so the turns it starts later keep them too.
    const resumeOptions = keepRunAutoResume(streamOptions, existing.streamOptions);
    existing.streamOptions = continuesOwnThread
      ? {
          ...resumeOptions,
          memory: resumeMemoryOnOwnThread({
            run: existing.streamOptions.memory,
            resume: streamOptions.memory,
            threadId,
            resourceId,
          }),
        }
      : resumeOptions;
    existing.currentSegmentOutput = output;
    if (claim?.generation !== undefined) existing.generation = claim.generation;
    if (claim?.ownershipLost) existing.ownershipLost = claim.ownershipLost;
    if (claim?.stepOwner) existing.stepOwner = claim.stepOwner;
    // Resume callers may only send an approval and never read this segment.
    // Drain its native output so completion and subsequent approvals advance.
    void output.consumeStream();
    return true;
  }

  /**
   * A parked run whose lease lapsed keeps its record (its snapshot is still needed) but holds no
   * lease, renewal or deadline. A resume can start executing before it re-registers, and non-strict
   * registration runs on even when another owner holds the lease, so the resume must take the lease
   * here, before it calls the model or tools. The lease is taken under the owner the run held it with,
   * since its renewals use that owner. It is a no-op when this process has no record of the run that is
   * the thread's active run, or it already renews the owner for the claimed generation. The record is parked,
   * except for a produced run resumed with a generation: its record may still be running or parking,
   * because the resume claimed the stored suspension before this process's reader reached it.
   *
   * A durable resume passes its claim's `generation`. The lease then moves to that generation's owner, whether the
   * parked run still renews it or it lapsed, the way a resume registered in another process takes it. The lease is
   * then under the owner a worker carrying the resume's claim renews it as, before the resume is dispatched.
   * Without a generation, verify even an unchanged owner with the broker. Another server may have taken
   * the thread since the last renewal.
   *
   * @throws AgentThreadLeaseConflictError when another run now holds the thread, so the resume is
   * refused and the run stays parked.
   */
  async reacquireParkedRunLease(
    runId: string,
    pubsub?: PubSub,
    generation?: number,
  ): Promise<(() => Promise<void>) | undefined> {
    let settle!: (refused: boolean) => void;
    const refused = new Promise<boolean>(resolve => (settle = resolve));
    const moves = this.#getState(pubsub).parkedLeaseMoves;
    moves.set(runId, (moves.get(runId) ?? 0) + 1);
    try {
      const rollback = await this.#reacquireParkedRunLease(runId, pubsub, generation, refused);
      settle(false);
      return rollback;
    } catch (error) {
      settle(true);
      throw error;
    } finally {
      const left = (moves.get(runId) ?? 1) - 1;
      if (left > 0) moves.set(runId, left);
      else moves.delete(runId);
    }
  }

  /**
   * The work of `reacquireParkedRunLease`. `refused` settles once that call ended: `true` when it refused the resume,
   * `false` when the resume went on. A lease request that answers after this gave up on it waits for that before it
   * hands a late commit back, since the resume may still go on with the lease.
   */
  async #reacquireParkedRunLease(
    runId: string,
    pubsub: PubSub | undefined,
    generation: number | undefined,
    refused: Promise<boolean>,
  ): Promise<(() => Promise<void>) | undefined> {
    const state = this.#getState(pubsub);
    const record = state.threadRunsById.get(runId);
    if (!record) return;
    // Another process resumed this run and owns the thread lease under its own
    // token; let the returning resume claim storage and transfer the lease on
    // registration rather than failing to reacquire under this stale token.
    if (generation === undefined && record.registeredElsewhere !== undefined) return;
    // Workers of a produced run renew the thread lease under the resume's claim, so the lease has to move to it even
    // when this process has not yet read the run's suspension (its reader lags the stored snapshot the resume
    // claimed), or a sibling suspension is still settling. A relayed run's workers never check that lease.
    const parkedLifecycle = record.lifecycle;
    const movesUnparked =
      record.produced === true &&
      generation !== undefined &&
      (parkedLifecycle === 'running' || parkedLifecycle === 'suspending');
    if (parkedLifecycle !== 'suspended' && !movesUnparked) return;
    // A record that was still running when the move began may park while the move is in flight: its reader reaches the
    // suspension the stored snapshot already holds. That is the same run, and the moved lease is still its own.
    const stillMovable = () =>
      record.lifecycle === parkedLifecycle ||
      (movesUnparked &&
        (record.lifecycle === 'running' || record.lifecycle === 'suspending' || record.lifecycle === 'suspended'));
    const key = this.#threadKey(record.resourceId, record.threadId);
    if (state.activeThreadRunIds.get(key) !== runId) return;
    const resolvedPubSub = this.#getPubSub(pubsub);
    const renewing = state.leaseRenewalTimers.has(runId);
    const heldOwner = state.leaseOwners.get(runId) ?? record.leaseOwner;
    const owner =
      generation === undefined
        ? (record.leaseOwner ?? this.#threadLeaseOwner(resolvedPubSub, runId, record.generation))
        : this.#threadLeaseOwner(resolvedPubSub, runId, generation);
    if (renewing && generation !== undefined && owner === heldOwner) return;
    // Stop the parked renewal before the transfer. Renewals under the old owner are refused once the lease is under
    // the new one. While the old timer is still the run's, a refusal counts: for the parked record it drops the
    // continuation, so the resume registers a second stream instead of continuing the parked one, and once the resume
    // marks the record running (continueRun is synchronous) it would abort the run as having lost its lease. After the
    // stop, an answer to a renewal already in flight is ignored, because the renewal checks that its timer is still
    // the run's before acting on it.
    const confirmedSentAt = renewing ? state.leaseDeadlines.get(runId)?.confirmedSentAt : undefined;
    if (renewing) this.#stopLeaseRenewal(resolvedPubSub, runId);
    // A move that fails leaves the run parked under the owner it had, renewing again from its last confirmed
    // renewal, or checking the lease at once when none is known, so a failed resume costs the parked run nothing.
    const restoreParkedRenewal = () => {
      if (
        !renewing ||
        !heldOwner ||
        state.threadRunsById.get(runId) !== record ||
        !stillMovable() ||
        state.leaseRenewalTimers.has(runId)
      ) {
        return;
      }
      this.#startLeaseRenewal(
        resolvedPubSub,
        key,
        runId,
        heldOwner,
        false,
        confirmedSentAt ?? Date.now() - AGENT_THREAD_LEASE_TTL_MS,
      );
    };
    // A hand-back that commits after the refusal stopped waiting for it puts the lease under the parked owner when the
    // renewal restored meanwhile may already have stopped: it found the lease under the refused resume's owner. Without
    // this, nothing renews the handed-back lease. A resume of the run in flight stopped the renewal itself and is left
    // to settle the lease; so is a run that went on or a renewal that is running.
    const renewLateHandBack = (handBackSentAt: number): void => {
      // The restored renewal may be retaking the lease right now. A retake the backend answered before the hand-back
      // committed reports a refusal after it, and its handler then stops that renewal. So decide only once the retake
      // settled: its handlers were attached first and have run by then, and the renewal still running means it kept
      // the lease.
      const retake = state.leaseRetakes.get(runId);
      if (retake) {
        void retake.catch(() => false).then(() => renewLateHandBack(handBackSentAt));
        return;
      }
      if (
        !renewing ||
        !heldOwner ||
        state.threadRunsById.get(runId) !== record ||
        record.lifecycle !== 'suspended' ||
        state.activeThreadRunIds.get(key) !== runId ||
        state.leaseRenewalTimers.has(runId) ||
        state.parkedLeaseMoves.has(runId)
      ) {
        return;
      }
      this.#startLeaseRenewal(resolvedPubSub, key, runId, heldOwner, false, handBackSentAt);
    };
    let lease: { acquired: boolean; owner?: string; ownerToken?: string };
    let askedAt = Date.now();
    try {
      // A retake of a lapsed lease may still hold it under its temporary token, which the transfer below would read
      // as another holder and refuse. With its renewal stopped the retake gives up within one renewal interval and
      // gives the token back, so wait for that first.
      await state.leaseRetakes.get(runId)?.catch(() => false);
      // The backend may commit the lease at any point of the call, so its TTL counts from when it was asked for. Renewal
      // is timed from then: a slow call that answers after the lease ran out is noticed at once and the lease taken
      // back, instead of the first renewal finding it gone and aborting the resumed run.
      askedAt = Date.now();
      // Same run, newer generation: the lease is transferred from the parked owner without the key going empty.
      const answered = await this.#acquireParkedLeaseInTime(
        resolvedPubSub,
        key,
        runId,
        owner,
        heldOwner,
        refused,
        renewLateHandBack,
      );
      if (!answered) {
        throw new Error(
          `The thread lease backend did not answer within ${PARKED_LEASE_MOVE_WAIT_MS} ms while resuming run ${runId}`,
        );
      }
      lease = answered;
    } catch (error) {
      lease = await this.#settleFailedParkedLeaseMove(
        resolvedPubSub,
        key,
        owner,
        heldOwner,
        error,
        restoreParkedRenewal,
      );
    }
    if (!lease.acquired) {
      // The owner a refused move reports can predate the refusal (a transfer reports the owner its acquire found), so
      // it is read again and settled like a failed call: the parked renewal comes back only for a lease the parked run
      // can still hold.
      lease = await this.#settleFailedParkedLeaseMove(
        resolvedPubSub,
        key,
        owner,
        heldOwner,
        new AgentThreadLeaseConflictError(runId, lease.owner ?? 'another owner'),
        restoreParkedRenewal,
      );
    }
    // A move that answered only after the lease it took could have run out may have lost the thread meanwhile, and
    // the resume must not dispatch beside a run that took it. Such a lease is not trusted; it is settled before this
    // returns.
    if (Date.now() >= askedAt + AGENT_THREAD_LEASE_TTL_MS) {
      askedAt = await this.#confirmLateParkedLeaseMove(
        resolvedPubSub,
        key,
        runId,
        owner,
        heldOwner,
        restoreParkedRenewal,
        refused,
        renewLateHandBack,
      );
    }
    // The run may have been aborted (and its record dropped) while the lease was being taken. Give back
    // only this lease; a newer registration of the run owns and renews its own.
    if (
      state.threadRunsById.get(runId) !== record ||
      (record.lifecycle !== 'suspended' && !stillMovable()) ||
      state.activeThreadRunIds.get(key) !== runId
    ) {
      if (!state.threadRunsById.has(runId)) {
        void this.#getLeaseProvider(resolvedPubSub)
          .releaseLease(key, owner)
          .catch(() => {});
      }
      return;
    }
    const previousToken = state.leaseOwnerTokensByRunId.get(runId);
    this.#startLeaseRenewal(resolvedPubSub, key, runId, owner, false, askedAt);
    record.leaseOwner = owner;
    state.leaseOwnerTokensByRunId.set(runId, owner);
    const renewal = state.leaseRenewalTimers.get(runId);
    // Setup can still lose its execution claim before the segment registers.
    // Only undo this move while the same parked record and renewal own it.
    return async () => {
      if (
        !renewal ||
        state.leaseRenewalTimers.get(runId) !== renewal ||
        state.threadRunsById.get(runId) !== record ||
        state.activeThreadRunIds.get(key) !== runId ||
        !stillMovable()
      ) {
        return;
      }
      this.#stopLeaseRenewal(resolvedPubSub, runId, renewal);
      record.leaseOwner = heldOwner;
      if (previousToken === undefined) state.leaseOwnerTokensByRunId.delete(runId);
      else state.leaseOwnerTokensByRunId.set(runId, previousToken);
      // The backend compares the exact owner. A successor that already took
      // the lease keeps it and no parked renewal starts for that lease.
      await this.#handParkedLeaseBack(resolvedPubSub, key, owner, renewing ? heldOwner : undefined, renewLateHandBack);
    };
  }

  /**
   * Decide a parked lease move whose success reply arrived one TTL or more after it was asked for. A lease counts as
   * held only when its reply arrived within one TTL of its request by this process's clock: a later one may describe
   * a lease that had already expired and been taken by another run. Checking the owner after such a reply only moves
   * the doubt to that read, so the lease is asked for again under the same rule instead. Returns the time the
   * resume's renewal counts from.
   * - The owner is read once. Under another run: that lease is left alone and the resume is refused. The read decides
   *   nothing the next step would not: an acquire under another run's lease is refused too, with the same outcome. It
   *   only saves that acquire attempt.
   * - Otherwise the lease is asked for once more; a reply within one TTL of that request counts, and renewal counts
   *   from it.
   * - When that attempt fails or answers late too: the resume is refused and the run stays parked. A lease still under
   *   this resume's owner, or one the read cannot name, is handed back to the parked owner (or released). The parked
   *   renewal then comes back unless another run holds the lease.
   */
  async #confirmLateParkedLeaseMove(
    pubsub: PubSub,
    key: string,
    runId: string,
    owner: string,
    heldOwner: string | undefined,
    restoreParkedRenewal: () => void,
    refused: Promise<boolean>,
    renewLateHandBack: (handBackSentAt: number) => void,
  ): Promise<number> {
    const provider = this.#getLeaseProvider(pubsub);
    const current = await this.#readLeaseOwnerInTime(provider, key).catch(() => undefined);
    if (current !== undefined && threadLeaseRunId(current) !== runId) {
      throw new AgentThreadLeaseConflictError(runId, current);
    }
    const askedAt = Date.now();
    const lease = await this.#acquireParkedLeaseInTime(
      pubsub,
      key,
      runId,
      owner,
      heldOwner,
      refused,
      renewLateHandBack,
    ).catch(() => undefined);
    if (lease?.acquired && Date.now() < askedAt + AGENT_THREAD_LEASE_TTL_MS) return askedAt;
    const after = await this.#readLeaseOwnerInTime(provider, key).catch(() => null);
    // The lease may still be live under this resume's owner, which nothing renews once the resume is refused. An
    // unanswered read is handled the same way: the hand-back acts only on a lease under this owner.
    if (after === owner || after === null) {
      await this.#handParkedLeaseBack(pubsub, key, owner, heldOwner, renewLateHandBack);
    }
    if (after === owner || after === null || after === heldOwner || after === undefined) restoreParkedRenewal();
    throw new AgentThreadLeaseConflictError(runId, typeof after === 'string' ? after : 'another owner');
  }

  /**
   * Ask for the parked run's lease under the resume's `owner`, waiting at most two lease TTLs. The parked renewal is
   * stopped while this runs, so a backend that never answers would leave the resume pending while the parked lease
   * expires. A reply later than one TTL is not trusted anyway (see `#confirmLateParkedLeaseMove`); the second TTL
   * leaves a late reply that does arrive to that rule. Resolves `undefined` when the call did not answer in time;
   * rejects when it failed in time.
   * A call that answers after giving up may still have committed the lease. Giving up does not end the resume: a later
   * read can find the lease under `owner` and go on with it. So a late commit is handed back to the parked owner only
   * once the resume's lease move ended in a refusal (`refused`), and never while a resume that went on holds it.
   */
  async #acquireParkedLeaseInTime(
    pubsub: PubSub,
    key: string,
    runId: string,
    owner: string,
    heldOwner: string | undefined,
    refused: Promise<boolean>,
    renewLateHandBack: (handBackSentAt: number) => void,
  ): Promise<{ acquired: boolean; owner?: string } | undefined> {
    const attempt = this.#acquireThreadLease(pubsub, key, runId, owner);
    let giveUp: ReturnType<typeof setTimeout> | undefined;
    const gaveUp = new Promise<undefined>(resolve => {
      giveUp = setTimeout(() => resolve(undefined), PARKED_LEASE_MOVE_WAIT_MS);
    });
    const lease = await Promise.race([attempt, gaveUp]).finally(() => clearTimeout(giveUp));
    if (lease === undefined) {
      void attempt.then(
        async late => {
          if (late.acquired && (await refused)) {
            void this.#handParkedLeaseBack(pubsub, key, owner, heldOwner, renewLateHandBack);
          }
        },
        () => {},
      );
    }
    return lease;
  }

  /**
   * Give a lease held under a refused resume's `owner` back to the parked run: transferred straight to the parked
   * `heldOwner`, or released when that is not possible. The owner names the resume's own claim generation, and both
   * calls act only on a lease under it, so another run's lease is never touched, however late they land. The caller
   * waits at most one renewal interval: a backend that never answers must not keep the refusal, and the parked
   * renewal restored after it, waiting. The calls go on in the background. A transfer that commits is reported to
   * `renewLateHandBack` with the time it was asked for, which counts as the lease's last confirmation: the parked
   * renewal restored before it landed may already have stopped, and nothing else renews the lease it hands back.
   */
  async #handParkedLeaseBack(
    pubsub: PubSub,
    key: string,
    owner: string,
    heldOwner: string | undefined,
    renewLateHandBack: (handBackSentAt: number) => void,
  ): Promise<void> {
    const provider = this.#getLeaseProvider(pubsub);
    const handBack = (async () => {
      const sentAt = Date.now();
      const handedBack =
        heldOwner !== undefined &&
        (await provider.transferLease(key, owner, heldOwner, AGENT_THREAD_LEASE_TTL_MS).catch(() => false));
      if (handedBack) renewLateHandBack(sentAt);
      else await provider.releaseLease(key, owner).catch(() => {});
    })();
    let giveUp: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([
      handBack,
      new Promise<void>(resolve => (giveUp = setTimeout(resolve, AGENT_THREAD_LEASE_RENEW_INTERVAL_MS))),
    ]).finally(() => clearTimeout(giveUp));
  }

  /**
   * Decide what a lease move that failed or was refused did. The backend may have committed the transfer and lost only
   * its reply, and a refusal may report an owner that has since changed, so the lease owner is read before anything is
   * restored: renewing the parked owner after a committed move would be refused on every tick and leave the lease to
   * expire, and renewing it against another holder's lease would be refused too.
   * - Under the resume's `owner`: the move happened, and the resume goes on with the lease.
   * - Under the parked `heldOwner`, free, or unreadable: the parked renewal is restored and `error` is thrown.
   * - Under anyone else: that holder's lease is left alone and `error` is thrown.
   */
  async #settleFailedParkedLeaseMove(
    pubsub: PubSub,
    key: string,
    owner: string,
    heldOwner: string | undefined,
    error: unknown,
    restoreParkedRenewal: () => void,
  ): Promise<{ acquired: boolean; owner?: string }> {
    const unreadable = Symbol('unreadable');
    const current = await this.#readLeaseOwnerInTime(this.#getLeaseProvider(pubsub), key).catch(() => unreadable);
    if (current === owner) return { acquired: true, owner };
    if (current === heldOwner || current === undefined || current === unreadable) restoreParkedRenewal();
    throw error;
  }

  closeRunContinuation<OUTPUT>(ownerOutput: MastraModelOutput<OUTPUT>, pubsub?: PubSub): boolean {
    const record = this.#getState(pubsub).threadRunsById.get(ownerOutput.runId);
    if (
      !record?.continuation ||
      (record.continuation.sourceOutput !== ownerOutput && record.currentSegmentOutput !== ownerOutput)
    ) {
      return false;
    }
    record.continuation = undefined;
    return true;
  }

  /**
   * End a stream whose registration failed after it replaced the run's parked record in this process. The run is still
   * parked (the resume dispatched nothing), so only the failed stream goes: the parked record takes its place again
   * with the run's suspension, which the registration left alone, and the lease renewal goes on under the owner the
   * resume moved the lease to. Followers get `run-discarded` for the failed stream, which leaves the parked one alone.
   * A newer registration of the run that replaced this one meanwhile keeps its place.
   */
  #restoreParkedRecord(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    record: AgentThreadRunRecord<any>,
    parked: AgentThreadRunRecord<any>,
    forgetUnregistered: () => void,
  ) {
    state.watchedThreadStreamIds.delete(record.streamId);
    if (state.threadRunsByStreamId.get(record.streamId) === record) state.threadRunsByStreamId.delete(record.streamId);
    if (state.threadRunsById.get(record.runId) === record) {
      state.threadRunsById.set(record.runId, parked);
      parked.leaseOwner = state.leaseOwners.get(record.runId) ?? parked.leaseOwner;
      if (state.activeThreadStreamIds.get(key) === record.streamId)
        state.activeThreadStreamIds.set(key, parked.streamId);
    }
    void Promise.resolve(record.broadcastFinished).then(() => {
      forgetUnregistered();
      void this.#publishAndWait(pubsub, key, {
        type: 'run-discarded',
        runId: record.runId,
        streamId: record.streamId,
        leaseOwner: record.leaseOwner,
      }).catch(() => {});
    });
  }

  /** Clear the suspension a resume answers: the tool call it names, or the whole run's. */
  #clearResumedSuspension(state: AgentThreadRuntimeState, runId: string, streamOptions: AgentExecutionOptions<any>) {
    const resumedToolCallId = (streamOptions as AgentExecutionOptions<any> & { toolCallId?: string }).toolCallId;
    if (resumedToolCallId) this.#clearSuspendedToolCall(state, runId, resumedToolCallId);
    else this.#clearSuspendedRun(state, runId);
  }

  #attachInvocationOutput<OUTPUT>(
    state: AgentThreadRuntimeState,
    agent: Agent<any, any, any, any>,
    output: MastraModelOutput<OUTPUT>,
    streamOptions: AgentExecutionOptions<OUTPUT>,
    pubsub: PubSub | undefined,
    threadId: string,
    resourceId: string | undefined,
    registrationOptions?: AgentThreadStrictRegistrationOptions | AgentThreadStreamRegistrationOptions,
    leaseOwner?: string,
  ) {
    const key = this.#threadKey(resourceId, threadId);
    const { streamId, streamSeq } = this.#nextStreamIdentity(state, output.runId);
    const broadcast = this.#withBroadcastStream(
      output,
      pubsub,
      key,
      streamId,
      streamSeq > 1 || registrationOptions?.resumes === true,
      () => record.generation,
      registrationOptions?.produced === true,
    );
    // A registration that may be discarded leaves the run's suspension until it succeeds: if it fails, the run is
    // still parked on it.
    if (!registrationOptions?.strict && !registrationOptions?.discardIfUnregistered) {
      this.#clearResumedSuspension(state, output.runId, streamOptions);
    }
    const record: AgentThreadRunRecord<OUTPUT> = {
      agent,
      signalsStore: registrationOptions?.signalsStore,
      resolveSignalsStore: registrationOptions?.signalsStore ? undefined : registrationOptions?.resolveSignalsStore,
      output: broadcast.output,
      currentSegmentOutput: output,
      runId: output.runId,
      runtimeBindingId: agent.__getRuntimeBindingId?.(output.runId),
      streamId,
      streamSeq,
      generation: registrationOptions?.generation,
      ...(registrationOptions?.produced ? { produced: true } : {}),
      leaseOwner: leaseOwner ?? this.#threadLeaseOwner(pubsub, output.runId, registrationOptions?.generation),
      ...(registrationOptions?.strict ? { supersedes: registrationOptions.generation !== undefined } : {}),
      ownershipLost: registrationOptions?.ownershipLost,
      stepOwner: registrationOptions?.stepOwner,
      lifecycle: 'running',
      threadId,
      resourceId,
      streamOptions: streamOptions as AgentThreadRunRecord<OUTPUT>['streamOptions'],
      createSubscriberStream: broadcast.createSubscriberStream,
      abortBroadcast: broadcast.abortBroadcast,
      markAbortRequested: broadcast.markAbortRequested,
      suspensions: state.suspensionMetadataByRunId.get(output.runId),
      broadcastFinished: broadcast.broadcastFinished,
      failurePart: broadcast.failurePart,
      continuation:
        registrationOptions?.continuation === 'across-suspension'
          ? {
              sourceOutput: output,
              canContinue: broadcast.canContinueBroadcast,
              didPublishTerminal: broadcast.didPublishTerminal,
            }
          : undefined,
      // A resume of the run keeps another process's queued work waiting behind it.
      queuedInputElsewhere: state.threadRunsById.get(output.runId)?.queuedInputElsewhere,
    };
    return { record, streamId, streamSeq, ...broadcast };
  }

  /**
   * Open a new thread stream for `output` on the thread its options name. Resolves once `run-registered` is
   * published, with the new stream's id so a durable execution can record it on its claim. `undefined` when the
   * options name no thread.
   */
  registerRun<OUTPUT>(
    agent: Agent<any, any, any, any>,
    output: MastraModelOutput<OUTPUT>,
    streamOptions: AgentExecutionOptions<OUTPUT>,
    pubsub: PubSub | undefined,
    registrationOptions: AgentThreadStrictRegistrationOptions,
  ): Promise<AgentThreadRunRegistration> | undefined;
  registerRun<OUTPUT>(
    agent: Agent<any, any, any, any>,
    output: MastraModelOutput<OUTPUT>,
    streamOptions: AgentExecutionOptions<OUTPUT>,
    pubsub: PubSub | undefined,
    registrationOptions: AgentThreadStreamRegistrationOptions,
  ): Promise<AgentThreadRunRegistered> | undefined;
  registerRun<OUTPUT>(
    agent: Agent<any, any, any, any>,
    output: MastraModelOutput<OUTPUT>,
    streamOptions: AgentExecutionOptions<OUTPUT>,
    pubsub?: PubSub,
    registrationOptions?: undefined,
  ): Promise<void> | undefined;
  registerRun<OUTPUT>(
    agent: Agent<any, any, any, any>,
    output: MastraModelOutput<OUTPUT>,
    streamOptions: AgentExecutionOptions<OUTPUT>,
    pubsub?: PubSub,
    registrationOptions?: AgentThreadStreamRegistrationOptions,
  ): Promise<void | AgentThreadRunRegistered> | undefined;
  registerRun<OUTPUT>(
    agent: Agent<any, any, any, any>,
    output: MastraModelOutput<OUTPUT>,
    streamOptions: AgentExecutionOptions<OUTPUT>,
    pubsub?: PubSub,
    registrationOptions?: AgentThreadStrictRegistrationOptions | AgentThreadStreamRegistrationOptions,
  ): Promise<void | AgentThreadRunRegistration | AgentThreadRunRegistered> | undefined {
    if (hasReadOnlyMemory(streamOptions)) return;
    if (
      registrationOptions &&
      !registrationOptions.strict &&
      (registrationOptions.generation !== undefined ||
        registrationOptions.continuation ||
        registrationOptions.stepOwner ||
        registrationOptions.produced ||
        registrationOptions.signalsStore ||
        registrationOptions.resolveSignalsStore ||
        registrationOptions.discardIfUnregistered)
    ) {
      return this.#registerProducedRun(agent, output, streamOptions, pubsub, registrationOptions);
    }

    const { threadId, resourceId } = this.#getThreadTarget(streamOptions);
    const preparedRun = streamOptions.abortSignal
      ? this.#preparedRunsByAbortSignal.get(streamOptions.abortSignal)
      : undefined;
    // Weak, so the threadless finalizer below can still collect an abandoned output.
    if (preparedRun) preparedRun.output = new WeakRef(output);
    if (!threadId) {
      if (registrationOptions?.strict) return;
      const state = this.#getState(pubsub);
      const runId = output.runId;
      const finalizerToken = {};
      if (preparedRun) {
        preparedRun.finalizerToken = finalizerToken;
        this.#threadlessRunFinalizer?.register(output, { state, runId, token: finalizerToken }, finalizerToken);
        void Promise.allSettled([output._waitUntilFinished()]).then(() => {
          this.#cleanupPreparedRun(state, runId, false, preparedRun);
        });
      }
      return;
    }

    if (registrationOptions?.strict) {
      return this.#registerRunStrict(agent, output, streamOptions, pubsub, threadId, resourceId, registrationOptions);
    }

    const state = this.#getState(pubsub);
    this.#sweepStaleSuspendedRecords(state, pubsub);
    const key = this.#threadKey(resourceId, threadId);
    // An approval resume re-registers the suspended run's id; drop its retained
    // record so registration overwrites it on the same thread (upstream parity).
    this.#clearApprovalSuspendedRunForResume(state, output.runId, key);
    const existingKey =
      state.threadKeysByRunId.get(output.runId) ?? state.pendingIdleThreadKeysByRunId.get(output.runId);
    const inflightIdleKey = state.inflightIdleThreadKeysByRunId.get(output.runId);
    const activeRunId = state.activeThreadRunIds.get(key);
    const reservedAgentId = state.reservedAgentIdsByRunId.get(output.runId);
    const rejectedRunError = state.rejectedRunErrorsByRunId.get(output.runId);
    if (state.abortedRunIds.has(output.runId)) {
      throw new Error(`Agent thread run id "${output.runId}" has been aborted`);
    }
    if (rejectedRunError) {
      throw rejectedRunError.error;
    }
    if (state.threadRunsById.has(output.runId)) {
      throw new Error(`Agent thread run id "${output.runId}" is already registered`);
    }
    if (inflightIdleKey) {
      const ownsInflightIdle =
        inflightIdleKey === key &&
        state.inflightIdleAgentIdsByRunId.get(output.runId) === agent.id &&
        Boolean((streamOptions as { _threadRunInflightIdleOwner?: unknown })._threadRunInflightIdleOwner);
      if (!ownsInflightIdle) {
        throw new Error(
          inflightIdleKey === key
            ? `Agent thread run id "${output.runId}" is already reserved`
            : `Agent thread run id "${output.runId}" is already reserved for another thread`,
        );
      }
    }
    // A run parked on a tool suspension keeps renewing the thread lease while it
    // waits. A run that starts on the thread anyway takes the thread over, so it
    // takes the lease too: otherwise, once it ends, every send loses the lease to
    // the parked run and is forwarded to a run nothing resumes. The parked run
    // keeps its record and stays resumable (upstream #27545). Any other active
    // run still refuses the registration (fork single-active-run guard).
    const takesLeaseFrom =
      activeRunId !== undefined &&
      activeRunId !== output.runId &&
      state.threadKeysByRunId.get(activeRunId) === key &&
      this.#isParkedRun(state, activeRunId)
        ? activeRunId
        : undefined;
    if (activeRunId && activeRunId !== output.runId && takesLeaseFrom === undefined) {
      throw new Error(`Agent thread run id "${activeRunId}" is already active for this thread`);
    }
    if (existingKey && existingKey !== key) {
      throw new Error(`Agent thread run id "${output.runId}" is already reserved for another thread`);
    }
    if (reservedAgentId && reservedAgentId !== agent.id) {
      throw new Error(`Agent thread run id "${output.runId}" is reserved by another agent`);
    }
    if (inflightIdleKey) {
      state.inflightIdleThreadKeysByRunId.delete(output.runId);
      state.inflightIdleAgentIdsByRunId.delete(output.runId);
    }
    const { streamId, streamSeq } = this.#nextStreamIdentity(state, output.runId);
    const leaseOwner = this.#leaseOwnerForRun(state, output.runId);
    const {
      output: outputForSubscribers,
      createSubscriberStream,
      startBroadcast,
      markAbortRequested,
      abortBroadcast,
      canContinueBroadcast,
      setSuspensionBoundaryHandler,
      didPublishTerminal,
      broadcastFinished,
      captureToolTerminals,
      failurePart,
    } = this.#withBroadcastStream(output, pubsub, key, streamId, streamSeq > 1, () => record.generation);
    state.latestSegmentRestoredDeclines.delete(output.runId);
    const restoredDeclines = output._restoredDeclines?.();
    if (restoredDeclines) state.latestSegmentRestoredDeclines.set(output.runId, restoredDeclines);
    if (state.latestSegmentRestoredDeclines.size > MAX_LATEST_SEGMENT_RESTORED_DECLINES) {
      state.latestSegmentRestoredDeclines.delete(state.latestSegmentRestoredDeclines.keys().next().value!);
    }
    const resumedToolCallId = (streamOptions as AgentExecutionOptions<OUTPUT> & { toolCallId?: string }).toolCallId;
    // The tool terminals of a segment that resumed a call, for a caller that must end the calls when this
    // segment's registration fails and no subscriber receives them: the resumed call, and the calls of its batch
    // that settled with it.
    const resumedToolTerminals = resumedToolCallId ? captureToolTerminals() : undefined;
    if (resumedToolTerminals) this.#resumedToolTerminals.set(output, resumedToolTerminals.terminals);
    if (resumedToolCallId) {
      this.#clearSuspendedToolCall(state, output.runId, resumedToolCallId);
    } else {
      this.#clearSuspendedRun(state, output.runId);
    }
    const record: AgentThreadRunRecord<OUTPUT> = {
      agent,
      output: outputForSubscribers,
      currentSegmentOutput: output,
      runId: output.runId,
      runtimeBindingId: agent.__getRuntimeBindingId?.(output.runId),
      streamId,
      streamSeq,
      generation: registrationOptions?.generation,
      ownershipLost: registrationOptions?.ownershipLost,
      continuation:
        registrationOptions?.continuation === 'across-suspension'
          ? { sourceOutput: output, canContinue: canContinueBroadcast, didPublishTerminal }
          : undefined,
      lifecycle: 'running',
      threadId,
      resourceId,
      streamOptions: streamOptions as AgentThreadRunRecord<OUTPUT>['streamOptions'],
      createSubscriberStream,
      markAbortRequested,
      abortBroadcast,
      leaseOwner,
      suspensions: state.suspensionMetadataByRunId.get(output.runId),
      broadcastFinished,
      failurePart,
    };

    state.threadRunsById.set(output.runId, record);
    state.threadRunsByStreamId.set(streamId, record);
    state.registeredStreamIds.set(streamId, true);
    state.threadKeysByRunId.set(output.runId, key);
    state.activeThreadRunIds.set(key, output.runId);
    state.activeThreadStreamIds.set(key, streamId);
    this.#migrateReservationRunScopedSignals(state, key, output.runId, this.#runScopedOwnerKey(record));
    this.#forgetRejectedRunError(state, output.runId);
    state.reservedAgentIdsByRunId.delete(output.runId);
    this.#resolveReservationWaiters(state, output.runId);
    this.#resolvePendingOutputWaiters(state, output);
    state.storedSignals.settlePreRunWaiters(output.runId);
    state.lostRunsByThread.delete(key);
    if (takesLeaseFrom) this.#stopReadingDisplacedRun(state, takesLeaseFrom);
    const resolvedPubSub = this.#getPubSub(pubsub);
    // Registration is part of the subscriber's delivery barrier just like the
    // terminal event. Normalize its rejection so a provider run that already
    // executed cannot become retryable merely because PubSub rejected the
    // segment's run-registered publication.
    const registrationPublish = (async () => {
      await this.#ensureThreadControlSubscription(state, resolvedPubSub, key).ready;
      // Every thread-bound run must hold the cross-process lease while it is
      // live: the liveness checks (markActiveIfLive / #waitForRemoteRunToFinish)
      // treat a lease-less run as a ghost, so a plain `agent.stream()` run that
      // never acquired would let contending instances start competing runs
      // instead of serializing behind it. Acquire BEFORE publishing
      // `run-registered` so an observer that checks liveness on receipt finds
      // the lease held. Acquire under the run's retained owner TOKEN
      // (#leaseOwnerForRun) — never the raw run id — so a signal-woken run that
      // already holds the lease under its token just refreshes idempotently,
      // and the completion drain's transfer/release find the matching owner.
      // Fail-open on loss or error (simultaneous-start race): proceed and never
      // roll back the local registration — matches pre-lease semantics and
      // sendSignal's documented fail-open rationale. A thrown acquire
      // (transient provider error) is treated as acquired so renewal starts: if
      // the acquire landed server-side but the response failed, skipping
      // renewal would let the lease expire mid-run; renewal self-stops when we
      // don't own the key.
      // Upstream (#27545): a run that takes the thread over from a run parked on a prompt takes
      // its lease too (an exact-token transfer, fork contract), so the parked run stops renewing it.
      let lease: ThreadLeaseAcquisition = takesLeaseFrom
        ? await this.#acquireOrTransferThreadLease(resolvedPubSub, key, output.runId, takesLeaseFrom)
        : await this.#getLeaseProvider(resolvedPubSub)
            .acquireLease(key, leaseOwner, AGENT_THREAD_LEASE_TTL_MS)
            .catch(() => ({ acquired: true }));
      if (
        !lease.acquired &&
        registrationOptions?.resumes &&
        lease.owner &&
        threadLeaseRunId(lease.owner) === output.runId &&
        !isRetakeLeaseOwner(lease.owner)
      ) {
        // Cross-process resume after winning the atomic storage claim: transfer the
        // parked run's exact lease token to this process's new owner token so the
        // parking process stops renewing and retires once this resumed turn ends.
        // Match `acquireLease`'s fail-open handling on a transient backend throw
        // (a genuine `false` refusal still rejects the registration).
        const transferred = await this.#getLeaseProvider(resolvedPubSub)
          .transferLease(key, lease.owner, leaseOwner, AGENT_THREAD_LEASE_TTL_MS)
          .catch(() => true);
        if (transferred) {
          lease = { acquired: true, owner: leaseOwner };
        }
      }
      if (lease.acquired) {
        this.#startLeaseRenewal(resolvedPubSub, key, output.runId);
      } else if (takesLeaseFrom || state.leaseOwnerTokensByRunId.get(output.runId) === leaseOwner) {
        // Another owner genuinely holds the key. Never publish a registration
        // signed by the losing token: remote subscribers authenticate this
        // exact owner before projecting a live segment.
        if (state.leaseOwnerTokensByRunId.get(output.runId) === leaseOwner) {
          state.leaseOwnerTokensByRunId.delete(output.runId);
        }
        record.refusedByRunId = lease.owner ? threadLeaseRunId(lease.owner) : undefined;
        const ownershipError = new AgentThreadLeaseOwnershipLostError(
          'registration-publish-failed',
          `Agent thread run ${output.runId} did not acquire its exact lease owner`,
        );
        // The provider output may already exist, but a process that lost this
        // exact lease must not execute or publish any part of the run. Nobody stopped a run this would
        // have resumed: its suspension stays answerable.
        this.abortRun(output.runId, resolvedPubSub, { fenceResume: false });
        throw ownershipError;
      }
      await this.#publishRegistrationAndWait(pubsub, key, {
        type: 'run-registered',
        runId: output.runId,
        streamId,
        streamSeq,
        sourceId: this.#getSourceId(),
        leaseOwner,
        agentId: agent.id,
        generation: record.generation,
      });
    })();
    // The Harness output-drain waiter may not attach until the model has already
    // produced FullOutput. Mark the promise observed immediately while retaining
    // the original rejecting promise below for that later waiter.
    void registrationPublish.catch(() => {});
    this.#threadOutputRegistrations.set(output, registrationPublish);
    state.registrationPublishesByStreamId.set(streamId, registrationPublish);
    // Always drive the run's stream to completion, even when no caller consumes
    // the returned output (e.g. a fire-and-forget schedule wake). The broadcast
    // tee buffers every part, so a later/external subscriber still replays the
    // full stream; without this pump the run never reaches a terminal state and
    // its active-run record + thread lease would never release, permanently
    // wedging the thread. The broadcast promise settles when the parts drain
    // finishes; the completion watcher gates `run-completed` on it (PR #202/#204).
    if (record.continuation) {
      // Upstream (#25764): a segment parked across suspension publishes run-suspended at the boundary.
      setSuspensionBoundaryHandler(() => this.#publishRunSuspended(pubsub, key, record));
    }
    const broadcast = registrationPublish.then(
      () => {
        resumedToolTerminals?.discard();
        return startBroadcast();
      },
      error => {
        if (error instanceof AgentThreadLeaseOwnershipLostError) throw error;
        resumedToolTerminals?.recover();
        return startBroadcast();
      },
    );
    state.broadcastsByStreamId.set(streamId, broadcast);
    void broadcast.catch(() => {});
    // A broadcast that never read its source (its registration lost the lease, or it stopped first) settles the
    // capture here; one that reads it settles the capture when the read ends, however its publications went.
    if (resumedToolTerminals) {
      void broadcast.then(resumedToolTerminals.endUnlessReading, resumedToolTerminals.endUnlessReading);
    }
    return this.#watchThreadRunCompletion(state, pubsub, key, record);
  }

  /**
   * Returns the `MastraModelOutput` for a registered run, or `undefined` if the
   * run has finished and been cleared. Used by signal-routed callers that send
   * a signal, receive a `runId`, and then need the matching output handle.
   */
  getRunOutput<OUTPUT = unknown>(runId: string, pubsub?: PubSub): MastraModelOutput<OUTPUT> | undefined {
    const state = this.#getState(pubsub);
    const record = state.threadRunsById.get(runId);
    return record?.output as MastraModelOutput<OUTPUT> | undefined;
  }

  /**
   * Resolves with the `MastraModelOutput` for `runId` as soon as `registerRun`
   * registers it, or immediately if it is already registered and retained.
   */
  waitForRunOutput<OUTPUT = unknown>(
    runId: string,
    pubsub?: PubSub,
    abortSignal?: AbortSignal,
  ): Promise<MastraModelOutput<OUTPUT>> {
    const state = this.#getState(pubsub);
    const existing = state.threadRunsById.get(runId);
    if (existing) return Promise.resolve(existing.output as MastraModelOutput<OUTPUT>);
    if (abortSignal?.aborted) {
      return Promise.reject(abortSignal.reason ?? new Error(`Agent thread run id "${runId}" wait was aborted`));
    }
    if (state.abortedRunIds.has(runId)) {
      // A cancelled attempt whose settlement hit an infrastructure failure
      // keeps its abort message; the retained original error rides along as
      // `Error.cause` (same-attempt only — ordinary aborts carry no cause).
      const retained = state.rejectedRunErrorsByRunId.get(runId);
      const abortedError = new Error(`Agent thread run id "${runId}" has been aborted`);
      if (retained?.infrastructure) abortedError.cause = retained.error;
      return Promise.reject(abortedError);
    }
    const rejectedRunError = state.rejectedRunErrorsByRunId.get(runId);
    if (rejectedRunError) {
      return Promise.reject(rejectedRunError.error);
    }
    return new Promise<MastraModelOutput<OUTPUT>>((resolve, reject) => {
      const waiters = state.pendingOutputWaiters.get(runId) ?? [];
      let waiter: { resolve: (out: MastraModelOutput<any>) => void; reject: (error: Error) => void };
      const cleanup = () => abortSignal?.removeEventListener('abort', onAbort);
      const onAbort = () => {
        const currentWaiters = state.pendingOutputWaiters.get(runId);
        const index = currentWaiters?.indexOf(waiter) ?? -1;
        if (index !== -1) {
          currentWaiters!.splice(index, 1);
          if (currentWaiters!.length === 0) state.pendingOutputWaiters.delete(runId);
        }
        cleanup();
        reject(abortSignal?.reason ?? new Error(`Agent thread run id "${runId}" wait was aborted`));
      };
      waiter = {
        resolve: out => {
          cleanup();
          resolve(out);
        },
        reject: error => {
          cleanup();
          reject(error);
        },
      };
      abortSignal?.addEventListener('abort', onAbort, { once: true });
      waiters.push(waiter);
      state.pendingOutputWaiters.set(runId, waiters);
    });
  }

  #registerProducedRun<OUTPUT>(
    agent: Agent<any, any, any, any>,
    output: MastraModelOutput<OUTPUT>,
    streamOptions: AgentExecutionOptions<OUTPUT>,
    pubsub?: PubSub,
    registrationOptions?: AgentThreadStrictRegistrationOptions | AgentThreadStreamRegistrationOptions,
  ): Promise<AgentThreadRunRegistered | AgentThreadRunRegistration> | undefined {
    const { threadId, resourceId } = this.#getThreadTarget(streamOptions);
    const preparedRun = streamOptions.abortSignal
      ? this.#preparedRunsByAbortSignal.get(streamOptions.abortSignal)
      : undefined;
    // Weak, so the threadless finalizer below can still collect an abandoned output.
    if (preparedRun) preparedRun.output = new WeakRef(output);
    if (!threadId) {
      if (registrationOptions?.strict) return;
      const state = this.#getState(pubsub);
      const runId = output.runId;
      const finalizerToken = {};
      if (preparedRun) {
        preparedRun.finalizerToken = finalizerToken;
        this.#threadlessRunFinalizer?.register(output, { state, runId, token: finalizerToken }, finalizerToken);
        void Promise.allSettled([output._waitUntilFinished()]).then(() => {
          this.#cleanupPreparedRun(state, runId, false, preparedRun);
        });
      }
      return;
    }

    if (registrationOptions?.strict) {
      return this.#registerRunStrict(agent, output, streamOptions, pubsub, threadId, resourceId, registrationOptions);
    }

    const state = this.#getState(pubsub);
    this.#sweepStaleSuspendedRecords(state, pubsub);
    const key = this.#threadKey(resourceId, threadId);
    // A claimed resume can arrive before the prior reader processes the
    // suspension. A second start must never replace a live invocation.
    // An execution under another claim generation is no second start: a recovery and the execution it replaced both
    // produce this run, and only the generation that owns the thread lease keeps it. (PF-5928)
    const replaced = state.threadRunsById.get(output.runId);
    const otherGeneration =
      registrationOptions?.generation !== undefined &&
      replaced?.generation !== undefined &&
      registrationOptions.generation !== replaced.generation;
    if (replaced?.lifecycle === 'running' && !registrationOptions?.discardIfUnregistered && !otherGeneration) {
      throw new Error(`Agent thread run id "${output.runId}" is already registered`);
    }
    const activeRunId = state.activeThreadRunIds.get(key);
    // A refused start or resume must not replace a live or reserved local turn in the thread directory, even briefly.
    if (registrationOptions?.refuseWithoutLease && activeRunId && activeRunId !== output.runId) {
      const active = state.threadRunsById.get(activeRunId);
      // A local turn reserves the thread before resolving instructions. It has no stream yet,
      // but already owns its queued input and must remain the target of an abort.
      if (!active && state.threadKeysByRunId.get(activeRunId) === key) {
        throw new AgentThreadLeaseConflictError(output.runId, state.leaseOwners.get(activeRunId) ?? activeRunId);
      }
      if (active && this.#isActivelyRunning(active) && !active.registeredElsewhere && !active.ownershipLost?.()) {
        throw new AgentThreadLeaseConflictError(output.runId, active.leaseOwner);
      }
    }
    const runOptions = keepRunAutoResume(streamOptions, replaced?.streamOptions);
    const { record, streamId, streamSeq, startBroadcast, setSuspensionBoundaryHandler } = this.#attachInvocationOutput(
      state,
      agent,
      output,
      runOptions,
      pubsub,
      threadId,
      resourceId,
      registrationOptions,
    );

    // A run parked on a tool suspension keeps renewing the thread lease while it
    // waits. A run that starts on the thread anyway takes the thread over, so it
    // takes the lease too: otherwise, once it ends, every send loses the lease to
    // the parked run and is forwarded to a run nothing resumes. The parked run
    // keeps its record and stays resumable.
    const takesLeaseFrom =
      activeRunId !== undefined &&
      activeRunId !== output.runId &&
      state.threadKeysByRunId.get(activeRunId) === key &&
      this.#isParkedRun(state, activeRunId)
        ? activeRunId
        : undefined;
    // A start that requires the thread lease (`refuseWithoutLease` without `discardIfUnregistered`)
    // keeps registration provisional until control readiness, lease acquisition, and `run-registered`
    // publication all succeed. That way a real lease conflict or publish error leaves the reservation
    // token, thread directory, queued signals, and waiters completely untouched for caller rollback.
    const provisional = Boolean(registrationOptions?.refuseWithoutLease && !registrationOptions?.discardIfUnregistered);
    const hadReservation =
      state.activeThreadRunIds.get(key) === output.runId && state.threadKeysByRunId.get(output.runId) === key;
    const initialReservationToken = state.reservationOwnerTokensByRunId.get(output.runId);
    const hadLeaseBefore = state.leaseRenewalTimers.has(output.runId);
    // Registration forgets the previous signal destination. Retain its exact lease for this acquisition:
    // the previous turn may still be releasing it while the user approves an earlier parked run.
    const prior = state.storedSignals.endedRun(key);

    const commitRegistration = () => {
      if (registrationOptions?.discardIfUnregistered && replaced?.lifecycle === 'suspended') {
        record.replacedParkedRecord = replaced;
      }
      state.threadRunsById.set(output.runId, record);
      state.threadRunsByStreamId.set(streamId, record);
      state.registeredStreamIds.set(streamId, true);
      state.threadKeysByRunId.set(output.runId, key);
      state.activeThreadRunIds.set(key, output.runId);
      state.activeThreadStreamIds.set(key, streamId);
      state.lostRunsByThread.delete(key);
      this.#migrateReservationRunScopedSignals(state, key, output.runId, this.#runScopedOwnerKey(record));
      // The run is registered, which ends its reservation as in `registerRun`.
      this.#forgetRejectedRunError(state, output.runId);
      state.reservedAgentIdsByRunId.delete(output.runId);
      this.#resolveReservationWaiters(state, output.runId);
      this.#resolvePendingOutputWaiters(state, output);
      this.#takeQueuedSignalsAtRegistration(state, pubsub, key, record);
      if (takesLeaseFrom) this.#stopReadingDisplacedRun(state, takesLeaseFrom);
    };

    if (!provisional) {
      commitRegistration();
    }
    const resolvedPubSub = this.#getPubSub(pubsub);
    const refused = (owner: string | undefined) => {
      record.leaseNotAcquired = true;
      if (registrationOptions?.refuseWithoutLease && owner && forwardedSignalRunId(owner) !== output.runId) {
        throw new AgentThreadLeaseConflictError(output.runId, owner);
      }
    };
    const assertProvisionalStillValid = () => {
      if (this.isRunAborted(output.runId, pubsub, record.runtimeBindingId)) {
        throw new Error(`Agent thread run id "${output.runId}" has been aborted`);
      }
      if (hadReservation) {
        if (
          state.threadKeysByRunId.get(output.runId) !== key ||
          state.activeThreadRunIds.get(key) !== output.runId ||
          (initialReservationToken !== undefined &&
            state.reservationOwnerTokensByRunId.get(output.runId) !== initialReservationToken)
        ) {
          throw new Error(`Agent thread run id "${output.runId}" lost its reservation before registration`);
        }
      } else {
        const currentActive = state.activeThreadRunIds.get(key);
        if (currentActive && currentActive !== output.runId) {
          const active = state.threadRunsById.get(currentActive);
          if (!active && state.threadKeysByRunId.get(currentActive) === key) {
            throw new AgentThreadLeaseConflictError(
              output.runId,
              state.leaseOwners.get(currentActive) ?? currentActive,
            );
          }
          if (active && this.#isActivelyRunning(active) && !active.registeredElsewhere && !active.ownershipLost?.()) {
            throw new AgentThreadLeaseConflictError(output.runId, active.leaseOwner);
          }
        }
      }
    };
    let leaseAcquiredHere = false;
    let provisionalStreamInstalled = false;
    let publishedRunRegistered = false;
    const registered = (async () => {
      await this.#ensureThreadControlSubscription(state, resolvedPubSub, key).ready;
      if (provisional) assertProvisionalStillValid();
      // Every thread-bound run must hold the cross-process lease while it is
      // live: the liveness checks (markActiveIfLive / #waitForRemoteRunToFinish)
      // treat a lease-less run as a ghost, so a plain `agent.stream()` run that
      // never acquired would let contending instances start competing runs
      // instead of serializing behind it. Acquire BEFORE publishing
      // `run-registered` so an observer that checks liveness on receipt finds
      // the lease held. Same-owner acquire is an idempotent TTL refresh, so
      // signal-woken runs that already hold the lease under this runId just
      // renew. A run that starts here fails when another run holds the lease
      // (see `refuseWithoutLease`). Any other registration proceeds without it:
      // the run is already executing somewhere. A thrown
      // acquire (transient provider error) is treated as acquired so renewal
      // starts: if the acquire landed server-side but the response failed,
      // skipping renewal would let the lease expire mid-run; renewal
      // self-stops when we don't own the key.
      // Taken under the attempt's token, which starts its renewal.
      const taken = takesLeaseFrom
        ? await this.#acquireOrTransferThreadLease(resolvedPubSub, key, output.runId, takesLeaseFrom)
        : undefined;
      if (taken && !taken.acquired) {
        refused(taken.owner);
      } else if (taken?.acquired) {
        leaseAcquiredHere = true;
        record.leaseOwner = state.leaseOwners.get(output.runId) ?? this.#threadLeaseOwner(resolvedPubSub, output.runId);
      } else {
        // The run's end releases the lease, and later turns take it over, under exactly the owner recorded here, so it
        // has to be the one its workers renew. They know a produced run without a generation only by its run id, and
        // followers take the run's end only from its lease owner. So such a run moves the lease its reservation took
        // under an attempt token to its run id.
        const attemptOwner =
          record.produced && record.generation === undefined && reachesOtherProcesses(resolvedPubSub)
            ? state.leaseOwners.get(output.runId)
            : undefined;
        const owner = attemptOwner
          ? threadLeaseOwner(output.runId)
          : record.generation === undefined && !record.stepOwner && !record.continuation
            ? this.#leaseOwnerForRun(state, output.runId)
            : this.#threadLeaseOwner(resolvedPubSub, output.runId, record.generation);
        const acquire = () => this.#acquireThreadLease(resolvedPubSub, key, output.runId, owner);
        const lease: ThreadLeaseAcquisition = await (async () => {
          if (attemptOwner && attemptOwner !== owner) {
            const provider = this.#getLeaseProvider(resolvedPubSub);
            await provider.transferLease(key, attemptOwner, owner, AGENT_THREAD_LEASE_TTL_MS);
            state.leaseOwnerTokensByRunId.set(output.runId, owner);
          }
          // An answered approval can arrive while the turn that ended since still holds the lease.
          const endedOwners = this.#endedLeaseOwners(state, key);
          const first = await acquire();
          if (first.owner && threadLeaseRunId(first.owner) === output.runId) return first;
          return (
            (await this.#takeLeaseOfEndedRun(state, resolvedPubSub, key, owner, first, acquire, endedOwners, prior)) ??
            first
          );
        })().catch(() => ({ acquired: true }));
        if (lease.acquired) {
          leaseAcquiredHere = true;
          this.#startLeaseRenewal(resolvedPubSub, key, output.runId, owner);
          record.leaseOwner = owner;
        } else {
          refused(lease.owner);
        }
      }
      if (provisional) {
        assertProvisionalStillValid();
        // Expose the stream record before publishing `run-registered` so local thread subscribers
        // recognize it as a local stream (not a remote proxy) during synchronous pubsub delivery,
        // while keeping thread ownership, reservation tokens, waiters, and queued signals untouched
        // until publication succeeds.
        state.threadRunsByStreamId.set(streamId, record);
        state.registeredStreamIds.set(streamId, true);
        provisionalStreamInstalled = true;
      }
      await this.#publishAndWait(pubsub, key, {
        type: 'run-registered',
        runId: output.runId,
        streamId,
        streamSeq,
        sourceId: this.#getSourceId(),
        leaseOwner: record.leaseOwner,
        agentId: agent.id,
        generation: registrationOptions?.generation,
        ...(this.#isStorageBacked(record) ? { signalsStored: true } : {}),
        ...(record.runtimeBindingId !== undefined ? { runtimeBindingId: record.runtimeBindingId } : {}),
        ...(record.produced ? { mode: 'produced' as const } : {}),
        ...(registrationOptions?.discardIfUnregistered ? { discardable: true } : {}),
      });
      publishedRunRegistered = true;
      if (provisional) {
        assertProvisionalStillValid();
        commitRegistration();
        if (record.continuation) {
          setSuspensionBoundaryHandler(() => this.#publishRunSuspended(pubsub, key, record));
        }
        void startBroadcast().catch(() => {});
        this.#watchStoredRunCompletion(state, pubsub, key, record, Promise.resolve());
      }
      // Registered: the resume answers the run's suspension now (see #attachInvocationOutput).
      if (registrationOptions?.discardIfUnregistered) this.#clearResumedSuspension(state, output.runId, runOptions);
      record.replacedParkedRecord = undefined;
      return { streamId, threadId, ...(resourceId ? { resourceId } : {}) };
    })().catch(error => {
      // Any failure of the registration counts, the thread subscription's as much as the publish's. Marked before the
      // broadcast starts (it starts once this settles), so none of the stream's parts go out. A run refused the thread
      // lease keeps its parts off a thread another run holds.
      if (provisional || registrationOptions?.discardIfUnregistered || error instanceof AgentThreadLeaseConflictError) {
        state.unregisteredStreamIds.add(streamId);
      }
      if (provisional) {
        if (provisionalStreamInstalled) {
          if (state.threadRunsByStreamId.get(streamId) === record) {
            state.threadRunsByStreamId.delete(streamId);
          }
          state.registeredStreamIds.delete(streamId);
          if (state.activeThreadStreamIds.get(key) === streamId) {
            state.activeThreadStreamIds.delete(key);
          }
          if (!hadReservation && state.activeThreadRunIds.get(key) === output.runId) {
            state.activeThreadRunIds.delete(key);
          }
        }
        if (publishedRunRegistered) {
          void this.#publishAndWait(pubsub, key, {
            type: 'run-discarded',
            runId: output.runId,
            streamId,
            leaseOwner: record.leaseOwner,
          }).catch(() => {});
        }
        if (!hadReservation) {
          if (leaseAcquiredHere) {
            this.#releaseThreadLease(pubsub, key, output.runId, record.leaseOwner);
          }
          this.#rejectPendingOutputWaiters(state, output.runId, getErrorFromUnknown(error));
        } else if (
          leaseAcquiredHere &&
          !hadLeaseBefore &&
          (state.threadKeysByRunId.get(output.runId) !== key || state.activeThreadRunIds.get(key) !== output.runId)
        ) {
          this.#releaseThreadLease(pubsub, key, output.runId, record.leaseOwner);
        }
      }
      throw error;
    });
    // Always drive the run's stream to completion, even when no caller consumes
    // the returned output (e.g. a fire-and-forget schedule wake). The broadcast
    // tee buffers every part, so a later/external subscriber still replays the
    // full stream; without this pump the run never reaches a terminal state and
    // its active-run record + thread lease would never release, permanently
    // wedging the thread.
    if (!provisional) {
      if (record.continuation) {
        setSuspensionBoundaryHandler(() => this.#publishRunSuspended(pubsub, key, record));
      }
      void registered.then(startBroadcast, startBroadcast).catch(() => {});
      this.#watchStoredRunCompletion(state, pubsub, key, record, registered);
    }
    this.#threadOutputRegistrations.set(
      output,
      registered.then(() => {}),
    );
    void this.#threadOutputRegistrations.get(output)?.catch(() => {});
    return registered;
  }

  async #registerRunStrict<OUTPUT>(
    agent: Agent<any, any, any, any>,
    output: MastraModelOutput<OUTPUT>,
    streamOptions: AgentExecutionOptions<OUTPUT>,
    pubsub: PubSub | undefined,
    threadId: string,
    resourceId: string | undefined,
    registrationOptions: AgentThreadStrictRegistrationOptions,
  ): Promise<AgentThreadRunRegistration> {
    await registrationOptions.validate?.();

    const state = this.#getState(pubsub);
    this.#sweepStaleSuspendedRecords(state, pubsub);
    const key = this.#threadKey(resourceId, threadId);
    const activeRunId = state.activeThreadRunIds.get(key);
    const activeRecord = activeRunId ? state.threadRunsById.get(activeRunId) : undefined;
    if (activeRecord && activeRecord.runId !== output.runId && this.#isThreadBlockingRun(state, activeRecord)) {
      throw new Error(`Cannot register run ${output.runId}: thread is already active with run ${activeRunId}`);
    }
    const resolvedPubSub = this.#getPubSub(pubsub);
    // A fenced recovery can move a previous generation's lease forward. Without
    // such a fence, two attempts for the same public run id must never share it.
    const leaseOwner =
      registrationOptions.generation !== undefined && reachesOtherProcesses(resolvedPubSub)
        ? threadLeaseOwner(output.runId, registrationOptions.generation)
        : this.#leaseOwnerForRun(state, output.runId);
    const lease = await this.#acquireThreadLease(resolvedPubSub, key, output.runId, leaseOwner);
    if (!lease.acquired) {
      if (state.leaseOwnerTokensByRunId.get(output.runId) === leaseOwner) {
        state.leaseOwnerTokensByRunId.delete(output.runId);
      }
      throw new AgentThreadLeaseConflictError(output.runId, lease.owner ?? 'another owner');
    }

    // A failed external-ownership validation means another recovery attempt may
    // already own this same runId. Do not release this thread lease; its TTL or
    // the successor registration (which reuses the retained owner token) will
    // take over renewal.
    await registrationOptions.validate?.();

    this.#startLeaseRenewal(resolvedPubSub, key, output.runId, leaseOwner);
    const { record, streamId, streamSeq, cancelBroadcast, startBroadcast, setSuspensionBoundaryHandler } =
      this.#attachInvocationOutput(
        state,
        agent,
        output,
        streamOptions,
        pubsub,
        threadId,
        resourceId,
        registrationOptions,
        leaseOwner,
      );

    let rolledBack = false;
    let registrationPublished = false;
    let completionWatcherDisabled = false;
    const rollback = async ({ releaseLease = true }: { releaseLease?: boolean } = {}) => {
      if (rolledBack) return;
      rolledBack = true;
      completionWatcherDisabled = true;
      await cancelBroadcast();

      const ownsCurrentRecord = state.threadRunsById.get(record.runId) === record;
      if (state.threadRunsByStreamId.get(record.streamId) === record) {
        state.threadRunsByStreamId.delete(record.streamId);
      }
      state.watchedThreadStreamIds.delete(record.streamId);
      if (ownsCurrentRecord) {
        state.threadRunsById.delete(record.runId);
        if (state.threadKeysByRunId.get(record.runId) === key) {
          state.threadKeysByRunId.delete(record.runId);
        }
      }
      if (
        state.activeThreadRunIds.get(key) === record.runId &&
        state.activeThreadStreamIds.get(key) === record.streamId
      ) {
        state.activeThreadRunIds.delete(key);
        state.activeThreadStreamIds.delete(key);
      }

      // Renewal is keyed by runId, so only the current record may stop or
      // release it; an older rollback must not disturb a newer registration.
      if (ownsCurrentRecord) {
        if (releaseLease) {
          // Release under the exact owner token the lease was acquired with;
          // releasing under the raw run id is a no-op for a token-owned key.
          // This also drops the retained token so the run cannot be resurrected
          // under a stale owner.
          await this.#releaseThreadLeaseOwner(resolvedPubSub, key, record.runId, leaseOwner).catch(() => {});
        } else {
          // Keep both the lease and its retained owner token so the successor
          // registration for this same run re-acquires idempotently under the
          // same owner and resumes renewal.
          this.#stopLeaseRenewal(resolvedPubSub, record.runId);
        }
      }
      if (registrationPublished) await discardPublishedRegistration().catch(() => {});
      this.#releaseUnusedThreadControlSubscription(state, key);
    };

    const discardPublishedRegistration = async () => {
      await this.#publishAndWait(pubsub, key, {
        type: 'run-discarded',
        runId: record.runId,
        streamId: record.streamId,
        leaseOwner,
      });
    };

    state.threadRunsById.set(output.runId, record);
    state.threadRunsByStreamId.set(streamId, record);
    state.registeredStreamIds.set(streamId, true);
    state.threadKeysByRunId.set(output.runId, key);
    state.activeThreadRunIds.set(key, output.runId);
    state.activeThreadStreamIds.set(key, streamId);

    try {
      await this.#ensureThreadControlSubscription(state, resolvedPubSub, key).ready;
      await this.#publishAndWait(pubsub, key, {
        type: 'run-registered',
        runId: output.runId,
        streamId,
        streamSeq,
        sourceId: this.#getSourceId(),
        leaseOwner,
        agentId: agent.id,
        generation: registrationOptions.generation,
        supersedes: record.supersedes,
        ...(this.#isStorageBacked(record) ? { signalsStored: true, runtimeBindingId: record.runtimeBindingId } : {}),
        ...(record.produced ? { mode: 'produced' as const } : {}),
      });
      registrationPublished = true;
      await registrationOptions.validate?.();
    } catch (error) {
      if (!rolledBack) {
        let releaseLease = true;
        try {
          await registrationOptions.validate?.();
        } catch {
          releaseLease = false;
        }
        await rollback({ releaseLease });
        // A durable backend may accept/deliver the registration and still fail
        // its acknowledgement. `rollback` compensates every confirmed publish;
        // an ambiguous acknowledgement also gets an idempotent discard here.
        if (!registrationPublished) await discardPublishedRegistration().catch(() => {});
      }
      throw error;
    }
    // Adopt only once registered: a rolled-back registration leaves them for the run's next execution.
    state.lostRunsByThread.delete(key);
    this.#migrateReservationRunScopedSignals(state, key, output.runId, this.#runScopedOwnerKey(record));

    const resumedToolCallId = (streamOptions as AgentExecutionOptions<OUTPUT> & { toolCallId?: string }).toolCallId;
    if (resumedToolCallId) {
      this.#clearSuspendedToolCall(state, output.runId, resumedToolCallId);
    } else {
      this.#clearSuspendedRun(state, output.runId);
    }
    if (record.continuation) {
      setSuspensionBoundaryHandler(() => this.#publishRunSuspended(pubsub, key, record));
    }
    // Fire-and-forget, matching every other fork call site for this method: the fork
    // made it promise-returning, upstream calls it synchronously.
    if (record.generation !== undefined || record.stepOwner || record.produced || this.#isStorageBacked(record)) {
      this.#takeQueuedSignalsAtRegistration(state, pubsub, key, record);
      this.#watchStoredRunCompletion(state, pubsub, key, record, undefined, () => completionWatcherDisabled);
    } else {
      state.storedSignals.settlePreRunWaiters(record.runId);
      void this.#watchThreadRunCompletion(state, pubsub, key, record, undefined, () => completionWatcherDisabled);
    }
    // Register the drain promise the way the non-strict path does so the
    // completion watcher's terminal gate still waits for every stream-part
    // publish before `run-completed` goes on the wire.
    const broadcast = startBroadcast();
    state.broadcastsByStreamId.set(streamId, broadcast);
    void broadcast.catch(() => {});
    return { rollback, streamId, threadId, ...(resourceId ? { resourceId } : {}) };
  }

  /**
   * @internal Publish one part of a produced stream to its thread, from the process that produced the part. Sanitized
   * and pinned as the relay does, so followers read a produced part as they read a relayed one. A user message is
   * announced as delivered first, as the relay announces it. Rejects when a publish fails, so the caller does not
   * publish the run-stream event the part belongs to.
   */
  async publishProducedPart(pubsub: PubSub, thread: ProducedThreadTarget, produced: ProducedThreadPart): Promise<void> {
    const key = this.#threadKey(thread.resourceId, thread.threadId);
    const part = sanitizeBroadcastPart(produced.part);
    const partType = (part as { type?: string } | null | undefined)?.type;
    const deliveredSignalId = userMessageSignalId(part);
    if (deliveredSignalId) {
      await this.#publishAndWait(pubsub, key, { type: 'user-message-delivered', signalId: deliveredSignalId });
    }
    await this.#publishAndWait(pubsub, key, {
      type: 'stream-part',
      runId: produced.runId,
      streamId: produced.streamId,
      part,
      sourceId: produced.sourceId,
      leaseOwner: this.#threadLeaseOwner(pubsub, produced.runId, produced.generation),
      ...(produced.generation === undefined ? {} : { generation: produced.generation }),
      producedAt: produced.producedAt ?? getChunkProducedAt(produced.part) ?? Date.now(),
      // Kept until the whole run is trimmed, so a follower that joins mid-run still sees the run begin and its prompts.
      ...(partType === 'start' || partType === 'tool-call-approval' || partType === 'tool-call-suspended'
        ? { pinned: true }
        : {}),
    });
  }

  /** @internal Tell a produced stream's followers that the run parked, from the process that saved the suspension. */
  async publishProducedRunSuspended(
    pubsub: PubSub,
    thread: ProducedThreadTarget,
    run: { runId: string; streamId: string; generation?: number },
  ): Promise<void> {
    await this.#publishAndWait(pubsub, this.#threadKey(thread.resourceId, thread.threadId), {
      type: 'run-suspended',
      runId: run.runId,
      streamId: run.streamId,
      leaseOwner: this.#threadLeaseOwner(pubsub, run.runId, run.generation),
    });
  }

  /**
   * @internal End a produced stream for its followers, from the process that ended the run, and trim the run's output
   * from the thread topic as the relay does when its run ends: at once when storage saved a successful run, otherwise
   * after the delay that lets live followers finish reading.
   * @param end.agent - The run's agent, whose memory decides whether a successful run's output is saved
   */
  async publishProducedEnd(
    pubsub: PubSub,
    thread: ProducedThreadTarget,
    end: {
      runId: string;
      streamId: string;
      generation?: number;
      status: string;
      failure?: unknown;
      agent?: Pick<Agent<any, any, any, any>, 'getMemory'>;
      requestContext?: RequestContext;
    },
  ): Promise<void> {
    const key = this.#threadKey(thread.resourceId, thread.threadId);
    await this.#publishAndWait(pubsub, key, {
      type: 'run-completed',
      runId: end.runId,
      streamId: end.streamId,
      leaseOwner: this.#threadLeaseOwner(pubsub, end.runId, end.generation),
      persisted: end.status === 'success',
      status: end.status,
      ...(end.status === 'failed' && end.failure !== undefined ? { failure: sanitizeBroadcastPart(end.failure) } : {}),
    });
    if (end.status !== 'success') {
      this.#trimRunLater(pubsub, key, end.runId);
      return;
    }
    let memory: unknown;
    try {
      memory = await end.agent?.getMemory?.({ requestContext: end.requestContext });
    } catch {
      // Without a readable memory the output may be all live followers have; it goes after the delay instead.
    }
    if (memory) await this.#trimRun(pubsub, key, end.runId).catch(() => {});
    else this.#trimRunLater(pubsub, key, end.runId);
  }

  async #publishRunSuspended(
    pubsub: PubSub | undefined,
    key: string,
    record: AgentThreadRunRecord<any>,
  ): Promise<void> {
    const state = this.#getState(pubsub);
    if (state.displacedRecords.get(record) === 'aborted') return;
    record.lifecycle = 'suspended';
    // Keep the record intact for resume routing while bounding how long a parked
    // run remains cached in this process.
    record.suspendedAt = Date.now();
    // A direct start waiting for this run to give up the thread takes it over once the run is parked
    // (see waitForThreadRunReservation): an approval may never come, or come from the turn that waits.
    this.#resolveReservationWaiters(state, record.runId);
    // A suspended worker no longer renews the thread. Restore the parked runtime's
    // deadline and fence if the shared dispatch had put its timer in passive mode.
    const owner = state.leaseOwners.get(record.runId);
    if (owner && state.threadRunsById.get(record.runId) === record && !state.leaseDeadlines.has(record.runId)) {
      const resolvedPubSub = this.#getPubSub(pubsub);
      this.#stopLeaseRenewal(resolvedPubSub, record.runId);
      // No local deadline was tracked during dispatch. Verify the lease immediately.
      this.#startLeaseRenewal(
        resolvedPubSub,
        key,
        record.runId,
        owner,
        false,
        record.suspendedAt - AGENT_THREAD_LEASE_TTL_MS,
      );
    }
    // Shutdown announces the runs it hands back itself.
    if (state.shutdownStreams.has(record.streamId)) return;
    // The step that parked a produced run told followers already; this process keeps only its own bookkeeping.
    if (!record.produced) {
      await this.#publishAndWait(pubsub, key, {
        type: 'run-suspended',
        runId: record.runId,
        streamId: record.streamId,
        leaseOwner: record.leaseOwner,
      });
    }
    // A message queued while the run was still working starts the next turn now.
    void this.#startQueuedTurnAfterParkedRun(this.#getState(pubsub), pubsub, key, record).catch(error =>
      this.#logParkedRunReleaseFailure(record, error),
    );
  }

  #watchThreadRunCompletion(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    record: AgentThreadRunRecord<any>,
    /**
     * Publication of this run's `run-registered`, when the caller published it
     * outside `state.registrationPublishesByStreamId` (the strict recovery
     * registration path). Terminal delivery waits on it so `run-completed`
     * cannot overtake `run-registered` on the wire.
     */
    registered?: Promise<unknown>,
    /** A rolled-back registration must not publish any lifecycle terminal. */
    isDisabled?: () => boolean,
  ): Promise<void> | undefined {
    if (state.watchedThreadStreamIds.has(record.streamId)) return;
    state.watchedThreadStreamIds.add(record.streamId);

    let terminalSettled = false;
    let resolveTerminal!: () => void;
    let rejectTerminal!: (error: AgentThreadOutputDrainError) => void;
    const terminal = new Promise<void>((resolve, reject) => {
      resolveTerminal = () => {
        if (terminalSettled) return;
        terminalSettled = true;
        resolve();
      };
      rejectTerminal = error => {
        if (terminalSettled) return;
        terminalSettled = true;
        reject(error);
      };
    });
    this.#threadOutputTerminals.set(record.output, terminal);
    void terminal.catch(() => {});

    let completionSettled = false;
    let completionTerminalPublished = false;
    let abortRequested = false;
    let resolveAbortCompletion!: () => void;
    const abortCompletion = new Promise<void>(resolve => {
      resolveAbortCompletion = resolve;
    });
    record.finalizeAbort = () => {
      if (abortRequested || record.lifecycle === 'aborted') return false;
      // Once completion has won and published its terminal, its exact
      // publication owns the run: a late abort may still signal the provider,
      // but cannot schedule a competing run-aborted lifecycle terminal. The
      // narrowly scoped generic-suspension window is exempt — the completion
      // callback is finalizing a suspended run whose terminal is not on the
      // wire yet, so a genuine cancellation still wins finalization; its abort
      // fence orders behind the outstanding run-suspended publication and the
      // watcher stays the sole finalizer until the parked marker lands.
      if (completionSettled) {
        const inGenericSuspensionWindow =
          !completionTerminalPublished &&
          !record.parked &&
          record.suspensionPublication !== undefined &&
          !state.approvalSuspendedRunIds.has(record.runId);
        if (!inGenericSuspensionWindow) return false;
      }
      record.lifecycle = 'aborted';
      abortRequested = true;
      resolveAbortCompletion();
      return true;
    };

    const providerCompletion = record.output._waitUntilFinished();
    const completionSignal = new Promise<void>((resolve, reject) => {
      providerCompletion.then(resolve, error => {
        // Cancellation can reject synchronously when the abort signal fires.
        // Abort intent was marked before provider abort, so route that rejection
        // into finalization while preserving non-abort provider failures.
        if (abortRequested || record.lifecycle === 'aborted') resolve();
        else reject(error);
      });
      void abortCompletion.then(resolve);
    });
    const cleanupStreamBarriers = () => {
      state.registrationPublishesByStreamId.delete(record.streamId);
      state.broadcastsByStreamId.delete(record.streamId);
    };
    const finishShutdown = async (delivery: Promise<void>) => {
      // The provider may resolve successfully in response to abort. Only
      // shutdown knows whether a tool is still running and owns the hand-back.
      await delivery.then(resolveTerminal, rejectTerminal);
      state.watchedThreadStreamIds.delete(record.streamId);
      state.threadRunsByStreamId.delete(record.streamId);
      if (state.threadRunsById.get(record.runId) !== record) return;
      this.#cleanupPreparedRun(state, record.runId);
      state.threadRunsById.delete(record.runId);
      state.threadKeysByRunId.delete(record.runId);
      if (state.activeThreadStreamIds.get(key) === record.streamId) {
        state.activeThreadRunIds.delete(key);
        state.activeThreadStreamIds.delete(key);
        this.#resolveReservationWaiters(state, record.runId);
      }
      this.#releaseUnusedThreadControlSubscription(state, key);
    };
    const completion = completionSignal
      .then(
        async () => {
          completionSettled = true;
          record.providerSettled = true;
          try {
            // Gate finalization on the registration publish + the stream-part
            // broadcast settling (PR #202/#204): publishing `run-completed` off
            // `_waitUntilFinished()` alone let remote subscribers observe completion
            // FIRST, delete the remote run, and ignore the late parts.
            await state.registrationPublishesByStreamId.get(record.streamId)?.catch(() => {});
            state.registrationPublishesByStreamId.delete(record.streamId);
            // Callers that published `run-registered` outside the stream-barrier
            // map (strict recovery registration) hand their publish in directly.
            if (registered) await Promise.allSettled([registered]);
            await state.broadcastsByStreamId.get(record.streamId)?.catch(() => {});
            state.broadcastsByStreamId.delete(record.streamId);
            state.watchedThreadStreamIds.delete(record.streamId);
            // A registration rolled back by its owner has already been discarded
            // on the wire; publishing a lifecycle terminal for it would resurrect
            // a segment the successor now owns.
            if (isDisabled?.()) {
              resolveTerminal();
              return;
            }
            if (record.shutdownDelivery) return finishShutdown(record.shutdownDelivery);
            const abortedTerminal = abortRequested || record.lifecycle === 'aborted';

            if (abortedTerminal) {
              await record.abortDelivery;
              record.lifecycle = 'aborted';
              this.#clearSuspendedRun(state, record.runId);
              this.#forgetCallerSignalsForRun(state, record.runId);
              resolveTerminal();
              state.threadRunsByStreamId.delete(record.streamId);
              if (
                state.activeThreadRunIds.get(key) === record.runId &&
                state.activeThreadStreamIds.get(key) === record.streamId
              ) {
                state.activeThreadRunIds.delete(key);
                state.activeThreadStreamIds.delete(key);
              }
              if (state.threadKeysByRunId.get(record.runId) === key) {
                state.threadKeysByRunId.delete(record.runId);
              }
              try {
                // A foreign winner projected before this abort (its
                // registration set the active identity while this run was
                // still finishing) takes the same forwarding-only
                // disposition as the normal completion handoff below: the
                // ordinary drain would return immediately on the winner's
                // active identity and strand the queued input. Ordinary
                // guards stay intact: without a positively verified foreign
                // projection the original drain/release path runs unchanged.
                const forwarded = await this.#forwardProjectedWinnerAtHandoff(state, pubsub, key, record);
                if (!forwarded) {
                  if (this.#hasPendingThreadWork(state, key)) {
                    await this.#drainPendingSignals(state, pubsub, key, record);
                  } else {
                    this.#releaseThreadLease(pubsub, key, record.runId);
                  }
                }
              } finally {
                if (state.threadRunsById.get(record.runId) === record) {
                  state.threadRunsById.delete(record.runId);
                }
                this.#resolveReservationWaiters(state, record.runId);
                // A failed follow-up drain rethrows its setup failure; the
                // aborted run's prepared state must still be released, and the
                // thread's control listener re-checked once it is gone.
                this.#cleanupPreparedRun(state, record.runId, true);
                this.#releaseUnusedThreadControlSubscription(state, key);
              }
              return;
            }

            this.#cleanupPreparedRun(state, record.runId);
            // A suspended run (approval or generic tool suspension) is paused, not
            // finished: surface run-suspended and leave its records in place so a
            // later resume can re-attach to the same thread.
            if (record.output.status === 'suspended' && this.#isSuspendedRun(state, record.runId)) {
              record.lifecycle = 'suspended';
              record.suspendedAt = Date.now();
              // Install the pending-suspension-publication receipt BEFORE
              // invoking the publication so synchronous abort re-entry can see
              // it and order its fence behind the publication. The receipt is
              // record-local; the watcher's terminal promise is never awaited
              // by that fence.
              let markSuspensionPublished!: () => void;
              const suspensionPublication = new Promise<void>(resolve => {
                markSuspensionPublished = resolve;
              });
              record.suspensionPublication = suspensionPublication;
              try {
                await this.#publishTerminalAndWait(pubsub, key, {
                  type: 'run-suspended',
                  runId: record.runId,
                  streamId: record.streamId,
                  leaseOwner: record.leaseOwner,
                });
              } finally {
                if (record.suspensionPublication === suspensionPublication) {
                  record.suspensionPublication = undefined;
                }
                markSuspensionPublished();
              }
              // After the publication settles, recheck cancellation instead of
              // blindly parking. An abort that won during the window still
              // finds this watcher as the sole finalizer: release the run the
              // way the aborted-terminal path does, deferring the
              // run-aborting/run-aborted terminals to the abort chain (whose
              // fence awaited this very publication) rather than republishing.
              // SAFETY: re-widen the property read so the comparison sees the
              // full declared union. CFA still holds the pre-await 'suspended'
              // narrowing, but the abort chain may write 'aborted' while the
              // publication is in flight — the recheck is against that mutation.
              const lifecycleAfterPublication = record.lifecycle as AgentThreadRunLifecycle;
              if (abortRequested || lifecycleAfterPublication === 'aborted') {
                record.lifecycle = 'aborted';
                this.#clearSuspendedRun(state, record.runId);
                this.#forgetCallerSignalsForRun(state, record.runId);
                state.threadRunsByStreamId.delete(record.streamId);
                if (state.threadRunsById.get(record.runId) === record) {
                  state.threadRunsById.delete(record.runId);
                }
                if (state.threadKeysByRunId.get(record.runId) === key) {
                  state.threadKeysByRunId.delete(record.runId);
                }
                if (
                  state.activeThreadRunIds.get(key) === record.runId &&
                  state.activeThreadStreamIds.get(key) === record.streamId
                ) {
                  state.activeThreadRunIds.delete(key);
                  state.activeThreadStreamIds.delete(key);
                }
                try {
                  await record.abortDelivery;
                } catch {
                  // The abort chain retains its own failure evidence;
                  // this cleanup must still complete.
                }
                try {
                  if (this.#hasPendingThreadWork(state, key)) {
                    await this.#drainPendingSignals(state, pubsub, key, record);
                  } else {
                    this.#releaseThreadLease(pubsub, key, record.runId);
                  }
                } finally {
                  this.#resolveReservationWaiters(state, record.runId);
                }
                this.#cleanupPreparedRun(state, record.runId, true);
                resolveTerminal();
                return;
              }
              // Successful publication, exact-generation revalidation and the
              // watcher's last run/thread-shared effects are done: only now
              // does the parked marker transfer finalization ownership to
              // #releaseParkedRun. A record replaced by a successor
              // registration is never marked.
              if (state.threadRunsById.get(record.runId) === record) {
                record.parked = true;
                // A reply queued while the suspension was publishing could
                // not release the run until this watcher finished parking it.
                this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, record);
              }
              this.#resolveReservationWaiters(state, record.runId);
              resolveTerminal();
              return;
            }

            record.lifecycle = 'completed';
            completionTerminalPublished = true;
            this.#clearSuspendedRun(state, record.runId);
            this.#forgetCallerSignalsForRun(state, record.runId);
            await this.#publishTerminalAndWait(pubsub, key, {
              type: 'run-completed',
              runId: record.runId,
              streamId: record.streamId,
              leaseOwner: record.leaseOwner,
              // Origin-side truth for replay filtering: only a successful run
              // flushed its messages to storage, so only its retained chunks are
              // backed by a persisted message and safe to replay to fresh
              // subscribers.
              persisted: record.output.status === 'success',
              status: record.output.status,
              superseded: record.ownershipLost?.() || record.lateRetakeHandoff,
              ...(record.output.status === 'failed' && record.failurePart?.() ? { failure: record.failurePart() } : {}),
            });
            resolveTerminal();
            // Saved runs can leave the topic once their terminal landed;
            // other ended runs leave once live followers have read them.
            // Suspended runs keep everything for resume replay.
            if (record.output.status === 'success') {
              void this.#trimSavedRun(pubsub, key, record).catch(() => {});
            } else if (record.output.status !== 'suspended') {
              this.#trimRunLater(pubsub, key, record.runId);
            }
            state.threadRunsByStreamId.delete(record.streamId);
            if (
              state.activeThreadRunIds.get(key) === record.runId &&
              state.activeThreadStreamIds.get(key) === record.streamId
            ) {
              state.activeThreadRunIds.delete(key);
              state.activeThreadStreamIds.delete(key);
            }
            // Retain threadKeysByRunId through the queued-work handoff so the
            // finishing run's exact lease-owner token remains available to the
            // atomic transfer. Cleanup it only after drain/release completes.
            // If queued follow-up work exists, keep the cross-process lease held by
            // handing it to the next run instead of releasing it: releasing here
            // would briefly empty the lease key, letting a racing process win it and
            // start a competing run on this thread. The drain runs under the
            // transferred lease and releases it only once every queue is empty. If
            // there's no pending work, release as usual so other processes can wake
            // the thread.
            try {
              // A foreign winner projected before this completion (its
              // registration set the active identity while this run was
              // still finishing) bypasses the drain's active-run guard
              // below, so route it through the explicit forwarding-only
              // disposition. Ordinary guards stay intact: without a
              // positively verified foreign projection the original
              // drain/release path runs unchanged. The aborted-terminal
              // handoff above shares this same disposition.
              const localSuccessor = state.threadRunsById.get(record.runId);
              if (record.ownershipLost?.() && (localSuccessor === undefined || localSuccessor === record)) {
                // Upstream (#26418): the execution that took the run over holds its lease under the
                // same runId, so neither release it nor hand it to queued work here. Queued
                // follow-ups go to that execution instead.
                this.#stopLeaseRenewal(this.#getPubSub(pubsub), record.runId);
                if (record.registeredElsewhere) {
                  this.#handOffQueuedSignals(state, pubsub, key, record.runId, record.streamId);
                } else if (this.#hasPendingThreadWork(state, key)) {
                  // It has not registered yet; its registration takes the queues.
                  state.lostRunsByThread.set(key, record);
                }
                this.#releaseUnusedThreadControlSubscription(state, key);
              } else if (record.lateRetakeHandoff && (localSuccessor === undefined || localSuccessor === record)) {
                // Upstream (#28316): this record may no longer own the lease it holds: a handoff that
                // landed after the retake gave up installed its owner on a lease nothing here renews.
                // Neither release it nor drain through it; mirror the ownership-lost sibling and leave
                // the lease to expire.
                this.#stopLeaseRenewal(this.#getPubSub(pubsub), record.runId);
                if (record.registeredElsewhere) {
                  this.#handOffQueuedSignals(state, pubsub, key, record.runId, record.streamId);
                } else if (this.#hasPendingThreadWork(state, key)) {
                  // Nothing has taken the run yet; its registration takes the queues.
                  state.lostRunsByThread.set(key, record);
                }
                this.#releaseUnusedThreadControlSubscription(state, key);
              } else {
                const forwarded = await this.#forwardProjectedWinnerAtHandoff(state, pubsub, key, record);
                if (!forwarded) {
                  if (this.#hasPendingThreadWork(state, key)) {
                    await this.#drainPendingSignals(state, pubsub, key, record);
                  } else {
                    this.#releaseThreadLease(pubsub, key, record.runId);
                  }
                }
              }
            } finally {
              if (state.threadKeysByRunId.get(record.runId) === key) {
                state.threadKeysByRunId.delete(record.runId);
              }
              if (state.threadRunsById.get(record.runId) === record) {
                state.threadRunsById.delete(record.runId);
              }
              this.#resolveReservationWaiters(state, record.runId);
            }
          } catch (error) {
            if (terminalSettled) throw error;
            const terminalError =
              error instanceof AgentThreadOutputDrainError
                ? error
                : new AgentThreadOutputDrainError(
                    'terminal-publish-failed',
                    `Failed to finalize terminal delivery for agent thread run ${record.runId}`,
                    error,
                  );
            rejectTerminal(terminalError);
            this.#clearSuspendedRun(state, record.runId);
            state.pendingSignalsByThread.delete(key);
            const failedOwnerKey = this.#runScopedOwnerKey(record);
            this.#dropRunScopedSignals(state, pubsub, key, owner => owner === failedOwnerKey);
            state.threadRunsByStreamId.delete(record.streamId);
            if (
              state.activeThreadRunIds.get(key) === record.runId &&
              state.activeThreadStreamIds.get(key) === record.streamId
            ) {
              state.activeThreadRunIds.delete(key);
              state.activeThreadStreamIds.delete(key);
            }
            if (state.threadKeysByRunId.get(record.runId) === key) {
              state.threadKeysByRunId.delete(record.runId);
            }
            if (state.threadRunsById.get(record.runId) === record) {
              state.threadRunsById.delete(record.runId);
            }
            this.#forgetCallerSignalsForRun(state, record.runId);
            this.#releaseThreadLease(pubsub, key, record.runId);
            this.#resolveReservationWaiters(state, record.runId);
            this.#rememberRejectedRunError(state, record.runId, terminalError);
            void this.#drainPendingIdleSignals(state, pubsub, key).catch(() => {});
            throw terminalError;
          }
        },
        error => {
          if (record.shutdownDelivery) return finishShutdown(record.shutdownDelivery);
          const providerError = getErrorFromUnknown(error);
          rejectTerminal(
            error instanceof AgentThreadOutputDrainError
              ? error
              : new AgentThreadOutputDrainError(
                  'terminal-publish-failed',
                  `Agent thread run ${record.runId} failed before terminal delivery`,
                  error,
                ),
          );
          this.#clearSuspendedRun(state, record.runId);
          state.pendingSignalsByThread.delete(key);
          const errorOwnerKey = this.#runScopedOwnerKey(record);
          this.#dropRunScopedSignals(state, pubsub, key, owner => owner === errorOwnerKey);
          state.threadRunsByStreamId.delete(record.streamId);
          if (
            state.activeThreadRunIds.get(key) === record.runId &&
            state.activeThreadStreamIds.get(key) === record.streamId
          ) {
            state.activeThreadRunIds.delete(key);
            state.activeThreadStreamIds.delete(key);
          }
          if (state.threadKeysByRunId.get(record.runId) === key) state.threadKeysByRunId.delete(record.runId);
          if (state.threadRunsById.get(record.runId) === record) state.threadRunsById.delete(record.runId);
          this.#cleanupPreparedRun(state, record.runId);
          this.#forgetCallerSignalsForRun(state, record.runId);
          // Registration now awaits the control subscription before acquiring
          // the lease (upstream), so a provider that rejects immediately can
          // settle first; release only once that acquisition has settled, or
          // the lease it later acquires would never be released.
          const pendingRegistration = state.registrationPublishesByStreamId.get(record.streamId);
          if (pendingRegistration) {
            void pendingRegistration.catch(() => {}).then(() => this.#releaseThreadLease(pubsub, key, record.runId));
          } else {
            this.#releaseThreadLease(pubsub, key, record.runId);
          }
          this.#resolveReservationWaiters(state, record.runId);
          this.#rememberRejectedRunError(state, record.runId, providerError);
          void this.#drainPendingIdleSignals(state, pubsub, key).catch(() => {});
          throw error;
        },
      )
      .finally(cleanupStreamBarriers);
    void completion.catch(() => {});
    return completion;
  }

  /** Complete an execution-engine registration after its broadcast and any stored input settle. */
  #watchStoredRunCompletion(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    record: AgentThreadRunRecord<any>,
    registered?: Promise<unknown>,
    isDisabled?: () => boolean,
  ) {
    if (state.watchedThreadStreamIds.has(record.streamId)) return;
    record.storedWatcher = true;
    state.watchedThreadStreamIds.add(record.streamId);

    // Wait for BOTH the run to finish AND `run-registered` to be on the wire
    // before publishing the terminal event. A run that finishes faster than
    // the async lease-acquire that precedes the registration publish would
    // otherwise put `run-completed` on the wire before `run-registered`,
    // which subscribers cannot reconcile (and would release a lease that is
    // still being acquired).
    const finished = record.output._waitUntilFinished();
    // A stream kept off the thread is forgotten on every way out of this watcher, not only where its discard goes out.
    const forgetUnregistered = () => state.unregisteredStreamIds.delete(record.streamId);
    void Promise.allSettled(registered ? [finished, registered] : [finished]).then(async () => {
      if (isDisabled?.()) {
        state.watchedThreadStreamIds.delete(record.streamId);
        forgetUnregistered();
        return;
      }
      if (record.replacedParkedRecord && state.unregisteredStreamIds.has(record.streamId)) {
        this.#restoreParkedRecord(state, pubsub, key, record, record.replacedParkedRecord, forgetUnregistered);
        return;
      }
      const ownsRunId = () => {
        const current = state.threadRunsById.get(record.runId);
        return current === undefined || current === record;
      };
      if (ownsRunId()) {
        this.#cleanupPreparedRun(state, record.runId);
      }

      // The output settles ahead of the broadcast pump, which awaits one publish
      // per part. Only the pump marks the run suspended (when it reads the
      // approval/suspend part), so with pubsub latency the check below would
      // misread a suspended run as completed. Wait for the pump to drain; a
      // suspended stream has ended, so it settles. Continuation runs keep their
      // stream open across the suspension and publish `run-suspended` from the pump.
      // The stream stays marked as watched while waiting so no second watcher
      // can attach to this record and publish its terminal event again.
      if (record.output.status === 'suspended' && !record.continuation && !this.#isSuspendedRun(state, record.runId)) {
        await Promise.resolve(record.broadcastFinished);
      }
      state.watchedThreadStreamIds.delete(record.streamId);
      if (isDisabled?.() || state.displacedRecords.get(record) === 'aborted') {
        forgetUnregistered();
        return;
      }

      if (record.output.status === 'suspended' && this.#isSuspendedRun(state, record.runId)) {
        forgetUnregistered();
        void this.#publishRunSuspended(pubsub, key, record).catch(() => {});
        return;
      }

      record.lifecycle = 'completed';
      if (ownsRunId()) {
        this.#clearSuspendedRun(state, record.runId);
      }
      state.threadRunsByStreamId.delete(record.streamId);
      // The list keeps only the newest streams, so newer runs can push out a long run's stream before it ends. Listing
      // it again as it ends means it only has to stay listed until the worker puts the end on the thread.
      state.registeredStreamIds.delete(record.streamId);
      state.registeredStreamIds.set(record.streamId, true);
      // A same-instance resume leaves the run's suspended half registered under
      // its older streamId. Once the run ends both halves are saved, so drop it,
      // or a later subscriber is handed that half again as if it were new.
      if (state.threadRunsById.get(record.runId) === record) {
        for (const [streamId, other] of state.threadRunsByStreamId) {
          if (other.runId !== record.runId || other.lifecycle !== 'suspended') continue;
          state.threadRunsByStreamId.delete(streamId);
          state.watchedThreadStreamIds.delete(streamId);
        }
      }
      if (state.threadRunsById.get(record.runId) === record) {
        state.threadRunsById.delete(record.runId);
        state.threadKeysByRunId.delete(record.runId);
      }

      if (
        state.activeThreadRunIds.get(key) === record.runId &&
        state.activeThreadStreamIds.get(key) === record.streamId
      ) {
        // The run keeps its lease until the end of its broadcast is out, which can take a while. A message or a direct
        // start that finds the thread free before that takes the lease over from this exact owner; forwarded to the
        // ended run instead, the message would be dropped as one this process already has.
        if (!record.ownershipLost?.() && !record.lateRetakeHandoff && !record.leaseNotAcquired) {
          this.#rememberEndedRun(state, pubsub, key, record);
        }
        state.activeThreadRunIds.delete(key);
        state.activeThreadStreamIds.delete(key);
        this.#resolveReservationWaiters(state, record.runId);
      }

      // If queued follow-up work exists, keep the cross-process lease held by
      // handing it to the next run instead of releasing it: releasing here
      // would briefly empty the lease key, letting a racing process win it and
      // start a competing run on this thread. The drain runs under the
      // transferred lease and releases it only once every queue is empty. If
      // there's no pending work, release as usual so other processes can wake
      // the thread.
      // Wait for every stream-part broadcast publish to land before putting the
      // terminal event on the wire: `run-completed` overtaking in-flight parts
      // makes a deferred subscriber flush an empty buffer and drop the late
      // parts. The stream has already ended here (the run is terminal, not
      // suspended), so the broadcast pump is guaranteed to settle. Local state
      // cleanup above stays immediate.
      void Promise.resolve(record.broadcastFinished).then(() => {
        // A run shutdown hands back gets its terminal event and lease release from shutdown.
        if (isDisabled?.() || state.shutdownStreams.has(record.streamId)) {
          forgetUnregistered();
          return;
        }
        if (forgetUnregistered()) {
          // Followers never saw this stream start, and the run it belongs to may still be parked for another
          // resume. `run-discarded` ends the stream as one that never ran, and leaves the run's other streams alone.
          // Nothing of it was published, so there is nothing to trim.
          void this.#publishAndWait(pubsub, key, {
            type: 'run-discarded',
            runId: record.runId,
            streamId: record.streamId,
            leaseOwner: record.leaseOwner,
          }).catch(() => {});
        } else if (record.produced) {
          // The process that ended the run ends a produced stream and trims it. This process ending its read is not
          // the run's end: a late reader here can trail the run, and the run may have ended while this process kept
          // reading. The lease hand-over below stays, and falls back to a fresh acquire when settle released it first.
        } else {
          // Suspended runs save their messages too, so their parts are backed by
          // storage; only a successful run leaves nothing actionable to trim.
          const persisted = record.output.status === 'success' || record.output.status === 'suspended';
          void this.#publishAndWait(pubsub, key, {
            type: 'run-completed',
            runId: record.runId,
            streamId: record.streamId,
            leaseOwner: record.leaseOwner,
            // Origin-side truth for replay filtering: only a successful run flushed
            // its messages to storage, so only its retained chunks are backed by a
            // persisted message and safe to replay to fresh subscribers.
            persisted,
            status: record.output.status,
            superseded: record.ownershipLost?.() || record.lateRetakeHandoff,
            ...(record.output.status === 'failed' && record.failurePart?.() ? { failure: record.failurePart() } : {}),
          })
            .then(() =>
              record.output.status === 'success'
                ? this.#trimSavedRun(pubsub, key, record)
                : record.output.status !== 'suspended'
                  ? this.#trimRunLater(pubsub, key, record.runId)
                  : undefined,
            )
            .catch(() => {});
        }
        if (record.ownershipLost?.()) {
          // The execution that took the run over holds its lease under the same
          // runId, so neither release it nor hand it to queued work here. Queued
          // follow-ups go to that execution instead. One in this process already
          // shares this thread's queues and the run's lease renewal.
          if (!state.threadRunsById.has(record.runId)) {
            this.#stopLeaseRenewal(this.#getPubSub(pubsub), record.runId);
            if (record.registeredElsewhere) {
              this.#handOffQueuedSignals(state, pubsub, key, record.runId, record.streamId);
            } else if (this.#hasPendingThreadWork(state, key)) {
              // It has not registered yet; its registration takes the queues.
              state.lostRunsByThread.set(key, record);
            }
            this.#releaseUnusedThreadControlSubscription(state, key);
          }
        } else if (record.lateRetakeHandoff) {
          // This record may no longer own the lease it holds the run id under: a handoff that landed after the
          // retake gave up installed that id on a lease nothing here renews, and a successor can hold it. Neither
          // release it nor drain through it — a drain transfers the lease from the run id to its own run. Mirror
          // the ownership-lost sibling and leave the lease to expire.
          if (!state.threadRunsById.has(record.runId)) {
            this.#stopLeaseRenewal(this.#getPubSub(pubsub), record.runId);
            if (record.registeredElsewhere) {
              this.#handOffQueuedSignals(state, pubsub, key, record.runId, record.streamId);
            } else if (this.#hasPendingThreadWork(state, key)) {
              // Nothing has taken the run yet; its registration takes the queues. Handing off now would publish
              // to a run id no execution holds and drop the local copies with it.
              state.lostRunsByThread.set(key, record);
            }
            this.#releaseUnusedThreadControlSubscription(state, key);
          }
        } else if (
          record.leaseNotAcquired &&
          (!this.#hasPendingThreadWork(state, key) ||
            [...state.threadRunsByStreamId.values()].some(other => other.runId === record.runId))
        ) {
          // A registration that never got the lease has no lease to release, and a drain transfers the lease to the
          // follow-up run, so it must not drain while the execution holding the lease is still live here; that
          // execution takes the queued work when it finishes. Once it has finished, this is the last execution that
          // can take the queue, and the drain moves the lease from the run's held owner or acquires it fresh.
          this.#releaseUnusedThreadControlSubscription(state, key);
        } else if (this.#hasPendingThreadWork(state, key)) {
          // A produced run's workers still finish it under the thread lease after this process read its end, and a
          // drain moves that lease to the follow-up: the workers' last steps would lose the run and fail it. Any other
          // run drains at once, in this turn: the drain claims the queued work before anything else can.
          if (record.produced) {
            void this.#waitForProducedRunRelease(pubsub, key, record.runId).then(() =>
              this.#startDrainingPendingSignals(state, pubsub, key, record),
            );
          } else {
            this.#startDrainingPendingSignals(state, pubsub, key, record);
          }
        } else if (this.#isStorageBacked(record)) {
          // A storage-backed run's leftovers are only known to the store. The lease is released first, as for
          // any run with nothing queued here, since a read can outlast this run's hold on it; a check that finds
          // leftovers takes the lease again. A produced run's worker may still be settling it under that lease, and
          // a follow-up taking the lease meanwhile makes it lose the run: the check waits until the run's claim is no
          // longer live. The release itself is harmless to the worker, which takes a free lease back.
          this.#releaseEndedStoredRun(state, pubsub, key, record);
          const check = () => this.#startDrainingPendingSignals(state, pubsub, key, record, { freshLease: true });
          if (record.produced) {
            void this.#waitForRunClaimRelease(record, this.#claimWaitWanted(pubsub, state, key, record)).then(go => {
              if (go) check();
            });
          } else check();
        } else {
          this.#releaseThreadLease(pubsub, key, record.runId, record.leaseOwner);
          // Only a storage-backed run is looked up after it gave up its lease.
          const ended = state.storedSignals.endedRun(key);
          if (ended?.run.runId === record.runId) state.storedSignals.forgetEndedRunIfCurrent(key, ended);
        }
      });
    });
  }

  #handOffQueuedSignals(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    runId: string,
    lostStreamId: string,
  ) {
    // PF-7473: a run-scoped signal is never handed to another execution.
    this.#dropRunScopedSignals(state, pubsub, key);
    // Idle messages and continuations start new runs once the thread is idle,
    // so they stay here and start when that execution's run ends.
    if (state.pendingIdleSignalsByThread.get(key)?.length || state.pendingContinuationsByThread.get(key)?.length) {
      this.#ensureThreadControlSubscription(state, pubsub, key).successorRunIds.set(runId, lostStreamId);
    }
    for (const preRun of [true, false]) {
      const queues = preRun ? state.preRunSignalsByThread : state.pendingSignalsByThread;
      for (const signal of queues.get(key) ?? []) {
        this.#prepareSignalHandoff(state, key, signal, runId);
        void this.#publishAndWait(pubsub, key, {
          type: 'signal-enqueued',
          runId,
          signal: this.#serializeSignal(signal),
          sourceId: this.#getSourceId(),
          handoff: true,
          preRun,
        }).catch(() => {});
      }
      queues.delete(key);
    }
  }

  /**
   * Once a run saved successfully, delete its topic entries except its outcome: at once when the agent has memory,
   * and otherwise after live followers have had time to read them. Matching by runId (not tracked entry IDs) also
   * removes entries published before a restart, e.g. the suspended half of a resumed run. Other runs' entries are
   * never touched.
   */
  async #trimSavedRun(
    pubsub: PubSub | undefined,
    key: string,
    record: Pick<AgentThreadRunRecord<any>, 'agent' | 'streamOptions' | 'runId' | 'refusedByRunId'>,
  ) {
    // Another run held the thread, so this one never registered and no subscriber can credit its outcome.
    if (record.refusedByRunId !== undefined && record.refusedByRunId !== record.runId) {
      await this.#getPubSub(pubsub).trimTopic(this.#threadTopic(key), { runId: record.runId });
      return;
    }
    // Fork (PF-2238/PF-4402): a real Agent answers from its configuration so a
    // dynamic memory factory is not invoked again after the execution resolved it.
    const hasEffectiveMemory = (record.agent as { __hasEffectiveMemory?: (rc?: unknown) => boolean })
      .__hasEffectiveMemory;
    const memory =
      typeof hasEffectiveMemory === 'function'
        ? hasEffectiveMemory.call(record.agent, record.streamOptions.requestContext)
        : await record.agent.getMemory?.({ requestContext: record.streamOptions.requestContext });
    if (memory) await this.#trimRun(pubsub, key, record.runId);
    else this.#trimRunLater(pubsub, key, record.runId);
  }

  /** Unique per-execution owner token so `expireWithRun` tracking never collides across reused public run ids. */
  #runScopedOwnerKey(run: { runId: string; runtimeBindingId?: string; streamId?: string }): string {
    return run.runtimeBindingId ?? run.streamId ?? run.runId;
  }

  #reservationScopedOwnerKey(state: AgentThreadRuntimeState, runId: string): string {
    let token = state.reservationOwnerTokensByRunId.get(runId);
    if (!token) {
      token = globalThis.crypto.randomUUID();
      state.reservationOwnerTokensByRunId.set(runId, token);
    }
    return token;
  }

  #activeRunScopedOwnerKey(state: AgentThreadRuntimeState, key: string): string | undefined {
    const activeRunId = state.activeThreadRunIds.get(key);
    if (!activeRunId) return undefined;
    const record = state.threadRunsById.get(activeRunId);
    if (record) return this.#runScopedOwnerKey(record);
    const reservationToken = state.reservationOwnerTokensByRunId.get(activeRunId);
    if (reservationToken) return reservationToken;
    const remoteIdentity = state.remoteStreamIdentityByThread.get(key);
    if (remoteIdentity && remoteIdentity.runId === activeRunId) {
      return this.#runScopedOwnerKey(remoteIdentity);
    }
    return activeRunId;
  }

  #migrateReservationRunScopedSignals(
    state: AgentThreadRuntimeState,
    key: string,
    runId: string,
    newOwnerKey: string,
  ): void {
    const prevToken = state.reservationOwnerTokensByRunId.get(runId);
    state.reservationOwnerTokensByRunId.delete(runId);
    if (!prevToken || prevToken === newOwnerKey) return;
    const ids = state.runScopedSignalIdsByThread.get(key);
    if (!ids) return;
    for (const [signalId, owner] of ids) {
      if (owner === prevToken) ids.set(signalId, newOwnerKey);
    }
  }

  /**
   * PF-7473: a run-scoped signal its run never consumed expires with that run.
   * Dropped before any follow-up run is chosen, so it can never start one.
   */
  #markRunScopedSignal(state: AgentThreadRuntimeState, key: string, signalId: string, ownerKey: string) {
    const ids = state.runScopedSignalIdsByThread.get(key) ?? new Map<string, string>();
    ids.set(signalId, ownerKey);
    state.runScopedSignalIdsByThread.set(key, ids);
  }

  #forgetRunScopedSignals(state: AgentThreadRuntimeState, key: string, signalIds: Iterable<string>) {
    const ids = state.runScopedSignalIdsByThread.get(key);
    if (!ids) return;
    for (const id of signalIds) ids.delete(id);
    if (ids.size === 0) state.runScopedSignalIdsByThread.delete(key);
  }

  /**
   * PF-7473: drop queued run-scoped signals for `key` that `expire` selects
   * (by owning run id); they are never replayed as a follow-up run or handed
   * to another execution. Returns the dropped ids.
   */
  #dropRunScopedSignals(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    expire: (ownerRunId: string) => boolean = () => true,
  ): ReadonlySet<string> {
    const ids = state.runScopedSignalIdsByThread.get(key);
    if (!ids) return NO_RUN_SCOPED_SIGNALS;
    const dropped = new Set<string>();
    for (const [id, owner] of ids) if (expire(owner)) dropped.add(id);
    if (dropped.size === 0) return dropped;
    this.#forgetRunScopedSignals(state, key, dropped);
    for (const queues of [state.preRunSignalsByThread, state.pendingSignalsByThread]) {
      const queue = queues.get(key);
      if (!queue) continue;
      const kept = queue.filter(signal => !dropped.has(signal.id));
      if (kept.length > 0) queues.set(key, kept);
      else queues.delete(key);
    }
    this.#publishCancelledUserMessages(pubsub, key, [...dropped]);
    return dropped;
  }

  /** Deletes a run's topic entries. Its outcome stays, so a subscriber that opens the thread later learns it. */
  async #trimRun(pubsub: PubSub | undefined, key: string, runId: string) {
    await this.#getPubSub(pubsub).trimTopic(this.#threadTopic(key), {
      runId,
      retainTerminalEvents: true,
    });
  }

  /** Trims a run nothing saved, once subscribers reading it live have had time to read it. */
  #trimRunLater(pubsub: PubSub | undefined, key: string, runId: string) {
    const timer = setTimeout(() => {
      this.#trimRun(pubsub, key, runId).catch(() => {});
    }, UNSAVED_RUN_TRIM_DELAY_MS);
    timer.unref?.();
  }

  /**
   * Drains for a caller that cannot wait for it. A follow-up that fails to start is settled by the drain, which
   * publishes its `run-failed` and queues its input again; the drain rejects only for callers that await it. Left
   * unhandled here, that rejection would end the process.
   */
  #startDrainingPendingSignals(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    previousRun: EndedThreadRun,
    options?: { freshLease?: boolean },
  ): void {
    void this.#drainPendingSignals(state, pubsub, key, previousRun, options).catch(() => {});
  }

  async #drainPendingSignals(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    previousRun: EndedThreadRun,
    options?: { freshLease?: boolean },
  ) {
    const store = this.#signalsStoreOf(previousRun);
    if (store) {
      // Not awaited: a check can start work whose failure path checks the thread again, and that check waits
      // behind this one.
      void this.#checkStoredEndOfRun(state, pubsub, key, previousRun, store, options?.freshLease === true);
      return;
    }
    if (state.unresolvedForwardingsByThread.has(key)) {
      // Fail-closed: a committed forward on this thread rejected with
      // unknown admission. The ambiguous item and everything behind it are
      // fenced from ordinary completion drains — an owner change or natural
      // trigger is not evidence of nondelivery, so nothing here may consume
      // past it or start a competing run.
      return;
    }
    // PF-7473: run-scoped signals the finished run never consumed expire with
    // it, even when a successor run is already active on the thread.
    // A displaced owner's leftovers expire too: only the thread's current
    // active execution keeps its scoped input.
    const endedOwnerKey = this.#runScopedOwnerKey(previousRun);
    const activeOwnerKey = this.#activeRunScopedOwnerKey(state, key);
    this.#dropRunScopedSignals(state, pubsub, key, owner => owner === endedOwnerKey || owner !== activeOwnerKey);
    if (state.activeThreadRunIds.has(key)) {
      return;
    }
    if (state.drainingPendingSignalsByThread.has(key)) {
      // An outstanding handoff cannot be overwritten by a competing drain:
      // the drain that captured a follow-up signal owns its settlement and
      // the queue continuation. Retained work waits for the next natural
      // trigger instead of racing the outstanding lease operation.
      return;
    }

    // A run can finish before its first model request drained its pre-run
    // signals (e.g. it errored early). Don't strand them — fold them into the
    // follow-up queue so the next run still picks them up.
    const preRunLeftover = state.preRunSignalsByThread.get(key);
    if (preRunLeftover?.length) {
      state.preRunSignalsByThread.delete(key);
      state.pendingSignalsByThread.set(key, [...preRunLeftover, ...(state.pendingSignalsByThread.get(key) ?? [])]);
    }

    const queue = state.pendingSignalsByThread.get(key);
    let signal: CreatedAgentSignal | undefined;
    let nextRunId: string | undefined;
    let draining: { signal: CreatedAgentSignal; cancelled: boolean; handedOff: boolean } | undefined;
    // Ownership across the lease await: assigned only after the
    // transfer/acquisition settles, so the catch can distinguish a positively
    // acquired attempt (startup failed after acquisition) from a lease
    // operation that failed with an unknown outcome. A generated `nextRunId`
    // or a token-map entry alone does not prove acquisition.
    let leaseOutcome: { acquired: boolean; owner?: string; ownerToken?: string; error?: unknown } | undefined;
    // Immutable operation provenance, captured BEFORE the lease operation's
    // provider await: the finished predecessor's exact token, renewal timer
    // and run record, plus the failed attempt's candidate token. Post-await
    // cleanup reconciles and fences against these instead of rereading the
    // mutable maps by run id, so a successor installed for either run id
    // during the operation — including one that re-adopts the retained
    // predecessor token — can never be mistaken for this attempt.
    let attemptProvenance: ThreadLeaseOperationProvenance | undefined;
    let predecessorProvenance: ThreadLeaseOperationProvenance | undefined;
    try {
      signal = queue?.shift();
      if (signal && queue) {
        this.#recordStartedSignals(state, key, [signal]);
        if (queue.length === 0) {
          state.pendingSignalsByThread.delete(key);
        }

        // Hand the lease from the finished run to this drained run before
        // streaming, so the lease key never goes empty during the handoff. If the
        // old owner already lost the lease (e.g. a pubsub blip let the TTL lapse
        // and another process took over), forward the signal to the new winner
        // instead of starting a competing run here.
        nextRunId = globalThis.crypto.randomUUID();
        state.activeThreadRunIds.set(key, nextRunId);
        state.threadKeysByRunId.set(nextRunId, key);
        draining = { signal, cancelled: false, handedOff: false };
        state.drainingPendingSignalsByThread.set(key, draining);
        const leaseFromRunId = options?.freshLease ? undefined : previousRun.runId;
        predecessorProvenance = this.#captureLeaseProvenance(state, leaseFromRunId);
        attemptProvenance = this.#captureLeaseProvenance(state, nextRunId, this.#leaseOwnerForRun(state, nextRunId));
        // Fail-closed lease operation: an asynchronous rejection propagates
        // to the catch instead of collapsing into a verified loss that would
        // permit fallback acquisition after an ambiguous transfer.
        const owns = await this.#acquireOrTransferThreadLease(pubsub, key, nextRunId, leaseFromRunId, {
          failClosed: true,
        });
        leaseOutcome = owns;
        this.#refreshLeaseProvenance(state, attemptProvenance);
        if (draining.cancelled) {
          if (state.activeThreadRunIds.get(key) === nextRunId) state.activeThreadRunIds.delete(key);
          state.threadKeysByRunId.delete(nextRunId);
          state.reservationOwnerTokensByRunId.delete(nextRunId);
          this.#cleanupPreparedRun(state, nextRunId);
          if (state.drainingPendingSignalsByThread.get(key) === draining) {
            state.drainingPendingSignalsByThread.delete(key);
          }
          await this.#drainPendingSignals(state, pubsub, key, {
            ...previousRun,
            runId: owns.acquired ? nextRunId : previousRun.runId,
          });
          return;
        }
        // The exclusive handoff marker and the selective-cancellation
        // handoff flag are both installed synchronously at the forwarding
        // publication's initiation inside the helper (see
        // `#forwardVerifiedLossHandoff`): the captured item stays exactly
        // cancellable through owner verification, and a competing handoff
        // cannot interleave once verification starts.
        if (!owns.acquired) {
          this.#forgetStartedSignals(state, key, [signal]);
          // PF-7473: run-scoped input never follows the thread to the winner.
          this.#dropRunScopedSignals(state, pubsub, key);
          if (state.activeThreadRunIds.get(key) === nextRunId) {
            state.activeThreadRunIds.delete(key);
          }
          state.threadKeysByRunId.delete(nextRunId);
          // Senders that joined this follow-up answer from its admission; no run registers to remove their waiters.
          state.storedSignals.settlePreRunWaiters(nextRunId);
          // Pre-run input that arrived for the optimistic reservation during
          // lease settlement is preserved: the forwarding handoff below
          // incorporates the survivors into its ordered tail (ahead of the
          // pending tail). The winner rejects the original attempted-run
          // address, so deleting the local copies here would strand that
          // input instead of delivering it.
          // Upstream (#28079): a lease still under another run's retake token names no run to forward to.
          if (owns.owner && owns.ownerToken && !isLeaseUnderHandover(owns)) {
            // Positively verified foreign winner: the forwarding-only
            // disposition completes this item's publication and then
            // transfers the ordered surviving pre-run/pending tail and
            // eligible idle work to that exact winner. It never reserves,
            // acquires, transfers, renews or releases anything, never calls
            // `agent.stream`, and never overwrites the winner's projected
            // active/stream identity.
            // Narrowed const capture: `signal` is a `let` whose narrowing
            // does not persist into the closures below.
            // Upstream (#27081): echoes of the original enqueue stay suppressed, but the forwarded
            // event must be queued if this runtime later takes over the owner run.
            this.#readdressLocallyQueuedSignal(state, key, signal.id, owns.owner);
            const capturedSignal = signal;
            await this.#forwardVerifiedLossHandoff(
              state,
              pubsub,
              key,
              { owner: owns.ownerToken, runId: owns.owner },
              {
                signal: capturedSignal,
                queueKind: 'pending',
                receiptRunId: nextRunId,
                // Already shifted from the pending queue above; committing
                // the handoff flag synchronously at publication initiation
                // ends exact-item selective cancellation exactly when the
                // item leaves local ownership.
                commit: () => {
                  if (draining) draining.handedOff = true;
                },
                restore: () => {
                  const restored = state.pendingSignalsByThread.get(key) ?? [];
                  state.pendingSignalsByThread.set(key, [capturedSignal, ...restored]);
                },
                // Clear-pending (or selective cancellation, while the flag
                // above is still unset) marks the draining record during
                // the verification await; the helper rechecks before
                // publishing.
                isCancelled: () => draining?.cancelled === true,
              },
            );
          } else {
            const restored = state.pendingSignalsByThread.get(key) ?? [];
            state.pendingSignalsByThread.set(key, [signal, ...restored]);
          }
          return;
        }
        // Selective cancellation ends here for the starting run, but retain
        // clear-on-abort intent through startup recovery. (The loss branch
        // above commits its handoff flag later, inside the forwarding
        // helper at the publication's initiation, so the captured item
        // stays exactly cancellable through owner verification.)
        draining.handedOff = true;

        // The lease now belongs to nextRunId, so mirror that ownership in the
        // local reservation maps before Agent.stream performs its admission
        // checks. Passing the native owner marker lets Agent.stream adopt this
        // reservation instead of waiting on the run it is itself responsible for
        // starting.
        state.threadKeysByRunId.set(nextRunId, key);
        state.reservedAgentIdsByRunId.set(nextRunId, previousRun.agent.id);
        // Every signal sent to the finished run belongs in one follow-up turn, so
        // fold the rest of the queue into this run's first model request instead
        // of starting one run per signal. Read the map, not `queue`: cancellation
        // during the lease await replaces the array.
        const batched = state.pendingSignalsByThread.get(key) ?? [];
        if (batched.length > 0) {
          state.pendingSignalsByThread.delete(key);
          state.preRunSignalsByThread.set(key, [...batched, ...(state.preRunSignalsByThread.get(key) ?? [])]);
        }

        state.startingQueuedRunIds.add(nextRunId);

        const output = await previousRun.agent.stream(signal, {
          ...(previousRun.streamOptions as any),
          _pubsub: this.#getPubSub(pubsub),
          _threadRunReservationOwner: true,
          // Cancellation belongs to the finished run, not its queued follow-up.
          abortSignal: undefined,
          runId: nextRunId,
          memory: withThreadMemory(
            previousRun.streamOptions.memory,
            previousRun.resourceId ?? '',
            previousRun.threadId ?? '',
          ),
        });

        // If the follow-up stops before its first model request, its completion
        // must drain the batched signals left in the pre-run queue.
        if (batched.length > 0) {
          const nextRecord = state.threadRunsById.get(output.runId);
          if (nextRecord) {
            void this.#watchThreadRunCompletion(state, pubsub, key, nextRecord);
          }
        }
        return;
      }
    } catch (error) {
      // Starting the follow-up run failed (e.g. a transient connection error
      // from `agent.stream`, or the lease transfer itself threw). Clean up the
      // failed run's state, restore the signal so it is not lost, publish this
      // segment's authenticated failure terminal, then hand the lease to
      // remaining queued work and only release once nothing is left to drain.
      // The restored signal is deliberately NOT re-drained here (that would
      // tight-loop against a still-broken upstream); it delivers on the next
      // natural drain trigger instead.
      if (signal) this.#forgetStartedSignals(state, key, [signal]);
      const failedRunId = nextRunId ?? previousRun.runId;
      const runError = getErrorFromUnknown(error);
      if (nextRunId) {
        if (state.activeThreadRunIds.get(key) === nextRunId) {
          state.activeThreadRunIds.delete(key);
        }
        if (state.threadKeysByRunId.get(nextRunId) === key) {
          state.threadKeysByRunId.delete(nextRunId);
        }
        state.reservedAgentIdsByRunId.delete(nextRunId);
        state.reservationOwnerTokensByRunId.delete(nextRunId);
        this.#cleanupPreparedRun(state, nextRunId);
        this.#forgetCallerSignalsForRun(state, nextRunId);
        this.#resolveReservationWaiters(state, nextRunId);
        this.#rejectPendingOutputWaiters(state, nextRunId, runError);
      }
      // Restore through the map, not the local `queue` array: the shift above
      // deletes the map entry when it empties the queue, so the local array
      // may be detached from the map by the time we get here. Signals batched
      // into the failed run's pre-run queue go back behind the drained signal.
      const batchedLeftover = state.preRunSignalsByThread.get(key) ?? [];
      state.preRunSignalsByThread.delete(key);
      const restored = [
        ...(signal && !draining?.cancelled ? [signal] : []),
        ...batchedLeftover,
        ...(state.pendingSignalsByThread.get(key) ?? []),
      ];
      if (restored.length > 0) state.pendingSignalsByThread.set(key, restored);
      try {
        // Published under the failed segment's still-live lease owner, before
        // any release below, so subscribers can authenticate the terminal.
        await this.#publishTerminalAndWait(pubsub, key, {
          type: 'run-failed',
          runId: failedRunId,
          error: `failed to start follow-up run for queued message: ${runError.message}${draining?.cancelled ? '; the message was cancelled' : '; the message was requeued and will deliver on the next turn'}`,
          leaseOwner: attemptProvenance?.token ?? state.leaseOwnerTokensByRunId.get(failedRunId),
        });
      } catch {
        // The original setup error remains authoritative while the failed
        // segment still proceeds through bounded lease handoff cleanup.
      }
      if (previousRun.runId !== failedRunId) {
        this.#trimRunLater(pubsub, key, failedRunId);
      }
      // Exact captured provenance (read before the lease operation's provider
      // await): the failed attempt's candidate token and the finished
      // predecessor's retained token/timer/record are what the ownership-aware
      // disposition below reconciles and fences against — never a reread of
      // the mutable maps, which a successor installed during the outstanding
      // operation may already have replaced. The attempt's record identity is
      // refreshed after its own failed registration so the release fence only
      // blocks on successors adopted while the terminal publication and
      // reconciliation below are outstanding.
      this.#refreshLeaseProvenance(state, attemptProvenance);
      // Ownership-aware lease disposition. The unconditional predecessor
      // release is gone: whether this catch may release or forward anything
      // depends on what the lease operation positively established across
      // the await, never on queue occupancy.
      let holder: ThreadLeaseOperationProvenance | undefined;
      let forwardTo: string | undefined;
      // The raw exact owner token behind `forwardTo` — retained so the
      // forwarding handoff verifies the exact token, never just the decoded
      // public run id (a different attempt can reuse the public id).
      let forwardOwner: string | undefined;
      let ownershipUnreadable = false;
      if (leaseOutcome === undefined) {
        // The lease operation itself failed. Its outcome is unknown — the
        // provider may have committed the transfer before rejecting. One
        // bounded exact-owner read reconciles the captured provenance.
        const reconciled = await this.#reconcileThreadLeaseHolder(pubsub, key, [
          ...(attemptProvenance ? [{ runId: attemptProvenance.runId, token: attemptProvenance.token }] : []),
          ...(predecessorProvenance
            ? [{ runId: predecessorProvenance.runId, token: predecessorProvenance.token }]
            : []),
        ]);
        if (reconciled.status === 'unreadable') {
          ownershipUnreadable = true;
        } else if (reconciled.status === 'holder') {
          holder =
            reconciled.holder.runId === attemptProvenance?.runId
              ? attemptProvenance
              : reconciled.holder.runId === predecessorProvenance?.runId
                ? predecessorProvenance
                : undefined;
        } else if (reconciled.status === 'foreign') {
          forwardTo = this.#runIdFromLeaseOwner(reconciled.owner);
          forwardOwner = reconciled.owner;
        }
        // Verified absence follows the known-loss disposition below: the
        // restored input stays queued for the next natural trigger under a
        // fresh lease; nothing local owns the key, so there is nothing to
        // release or forward.
      } else if (leaseOutcome.acquired) {
        // Positively acquired by this attempt, then startup failed: the
        // captured failed-attempt token is the proven holder.
        holder = attemptProvenance;
      }
      if (ownershipUnreadable) {
        // Ownership unreadable: fail closed. Inputs and token provenance are
        // preserved, the infrastructure receipt is retained, and only this
        // drain's captured renewal is stopped — no release, forwarding,
        // sibling dispatch, or eager reacquisition, for the cancelled item's
        // recursive drain exactly as for the surviving queue. Recovery
        // happens on a later natural trigger once ownership becomes
        // verifiable; a failed operation is not proof that nothing committed.
        this.#rememberRejectedRunError(state, failedRunId, runError, { infrastructure: true });
        this.#stopLeaseRenewal(this.#getPubSub(pubsub), previousRun.runId, predecessorProvenance?.timer);
        return;
      }
      if (draining?.cancelled) {
        if (state.drainingPendingSignalsByThread.get(key) === draining) {
          state.drainingPendingSignalsByThread.delete(key);
        }
        // Cancellation routes through the outcome classification above BEFORE
        // any recursive drain: the cancelled item's own disposition is already
        // settled (its terminal was published and its input retained as
        // cancelled), and the surviving queue may only continue from a
        // positively established holder — never from an unresolved operation.
        await this.#drainPendingSignals(state, pubsub, key, {
          ...previousRun,
          runId: holder?.runId ?? previousRun.runId,
        });
        return;
      }
      if (forwardTo !== undefined && signal !== undefined) {
        // Verified foreign owner: the known-loss disposition — the same
        // forwarding-only handoff as the normal lease-loss branch completes
        // the restored signal's publication and then transfers the ordered
        // surviving pending tail and eligible idle work to that exact winner
        // (a handoff: the item is no longer locally cancellable). A failed
        // forward retains the restored input and preserves the forwarding
        // failure as evidence.
        const forwardOwnerToken = forwardOwner;
        if (forwardOwnerToken !== undefined) {
          // Narrowed const capture: `signal` is a `let` whose narrowing
          // does not persist into the closures below.
          const capturedSignal = signal;
          await this.#forwardVerifiedLossHandoff(
            state,
            pubsub,
            key,
            { owner: forwardOwnerToken, runId: forwardTo },
            {
              signal: capturedSignal,
              queueKind: 'pending',
              receiptRunId: failedRunId,
              // Queue-resident capture: commit removes it synchronously at
              // the publication's initiation, and a failed publication
              // restores it to the head (it may have been cancelled out of
              // the queue during verification, in which case both are
              // no-ops and the item stays dropped).
              commit: () => {
                const restoredQueue = state.pendingSignalsByThread.get(key);
                const restoredIndex = restoredQueue?.indexOf(capturedSignal) ?? -1;
                if (restoredIndex !== -1) {
                  restoredQueue!.splice(restoredIndex, 1);
                  if (restoredQueue!.length === 0) state.pendingSignalsByThread.delete(key);
                }
              },
              restore: () => {
                const restored = state.pendingSignalsByThread.get(key) ?? [];
                if (!restored.includes(capturedSignal))
                  state.pendingSignalsByThread.set(key, [capturedSignal, ...restored]);
              },
              // The capture sits in the restored queue until the
              // publication's initiation: cancellation during verification
              // removes it (and marks the draining record), so the helper
              // must recheck instead of publishing the retained reference.
              isCancelled: () =>
                draining?.cancelled === true ||
                !(state.pendingSignalsByThread.get(key)?.includes(capturedSignal) ?? false),
            },
          );
        }
        return;
      }
      if (holder !== undefined) {
        // Acquired or reconciled holder: await the native continuation/idle
        // handoff (never a detached chain) so settlement is observed before
        // any disposition. A continuation or idle successor transfers the
        // proven holder's exact token token-to-token.
        const continuationOutcome = await this.#drainPendingContinuations(state, pubsub, key, holder.runId);
        if (continuationOutcome === 'unresolved') {
          // The continuation's lease operation failed with an unknown
          // outcome: fail closed — no idle sibling dispatch and no release.
          // The helper retained the re-queued continuation and the
          // infrastructure receipt and stopped only its captured renewal.
        } else if (
          continuationOutcome === 'none' &&
          !(await this.#drainPendingIdleSignals(state, pubsub, key, holder.runId))
        ) {
          // A `true` from the idle helper is not proof a local successor
          // started — it also reports an already-owned outstanding drain,
          // whose owner this settlement must preserve. Only a `none` reaches
          // the release decision, fenced on the captured holder provenance:
          // no successor and no outstanding original drain owns the handoff,
          // so release the captured holder token — even though the restored
          // signal remains queued, it delivers on the next natural trigger
          // under a fresh lease, and a successor that adopted the same run id
          // (even reusing the retained token) must keep its lease.
          await this.#releaseThreadLeaseOwner(
            this.#getPubSub(pubsub),
            key,
            holder.runId,
            holder.token ?? holder.runId,
            holder,
          ).catch(releaseError => {
            this.#rememberRejectedRunError(state, failedRunId, getErrorFromUnknown(releaseError), {
              infrastructure: true,
            });
          });
        }
      }
      // The caller's terminal barrier must observe a setup failure it fenced.
      throw error;
    } finally {
      if (state.drainingPendingSignalsByThread.get(key) === draining) state.drainingPendingSignalsByThread.delete(key);
      if (nextRunId) state.startingQueuedRunIds.delete(nextRunId);
      this.#releaseUnusedThreadControlSubscription(state, key);
    }

    const leaseFromRunId = options?.freshLease ? undefined : previousRun.runId;
    const continuationOutcome = await this.#drainPendingContinuations(state, pubsub, key, leaseFromRunId);
    if (continuationOutcome !== 'none') {
      // 'started': a continuation run owns the handoff. 'unresolved': its
      // lease operation failed with an unknown outcome — no idle dispatch and
      // no release may follow on the strength of a boolean; the thread stays
      // fenced until a later natural trigger can verify ownership.
      return;
    }

    if (await this.#drainPendingIdleSignals(state, pubsub, key, leaseFromRunId)) {
      return;
    }

    // Nothing left to drain: release the lease we kept held for the drain.
    // Retained work (a re-queued continuation that lost its lease, pre-run
    // input, still-queued signals) is not an empty queue — the next natural
    // trigger drains it under whoever owns the lease then.
    if (!this.#hasPendingThreadWork(state, key)) {
      this.#releaseThreadLease(pubsub, key, previousRun.runId);
    }
  }

  /**
   * Bounded reverify and projected-identity fence for a verified-loss
   * forwarding handoff, checked synchronously before entry and again before
   * every advance (each item's publication).
   *
   * The handoff may only continue while BOTH hold:
   *
   * - the provider positively still reports the captured exact winner token
   *   (`#reconcileThreadLeaseHolder` bounds the read; a changed owner, an
   *   absent key, or an unreadable/deadline-expired read retains the
   *   unhanded-off work — it is never permission to acquire or execute);
   * - the thread's projected identity does not belong to a live local
   *   reservation or successor. The authenticated remote projection of the
   * verified winner may be present (it arrived before handoff entry or while
   * the lease operation was outstanding — both reach this same decision);
   *   the same PUBLIC run id held by a local run/reservation is a different
   *   attempt with a different token and is not authority.
   */
  /**
   * Shared forwarding-only disposition for a foreign winner projected before
   * this run's terminal handoff, used by both the normal completion handoff
   * and the original aborted-terminal handoff. Returns true when the handoff
   * owned the disposition (the forwarding helper was invoked), false when the
   * ordinary drain/release path must run instead.
   *
   * At handoff entry, already-present pre-run input leads the capture
   * (mirroring the drain-entry fold, so existing pre-run X plus pending A/B
   * forwards as X/A/B); the pending queue supplies the capture only when no
   * pre-run input is present. Input arriving after the capture still lands
   * behind it through the handoff's ordered tail (captured A, later pre-run
   * X, pending tail B).
   *
   * Forwarding-only: never reserves a local execution run, never overwrites
   * the winner's active/stream identity, never acquires, transfers, renews or
   * releases the lease, and never calls `agent.stream`. Positive verification
   * (exact owner plus the projected stream/owner fence) happens in
   * `#verifiedForeignWinnerStillHolds` before anything forwards.
   */
  async #forwardProjectedWinnerAtHandoff(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    record: Pick<AgentThreadRunRecord<any>, 'runId'>,
  ): Promise<boolean> {
    const projectedWinner = this.#projectedForeignWinner(state, key, record.runId);
    if (projectedWinner === undefined) return false;
    // PF-7473: run-scoped signals never follow the thread to another owner.
    this.#dropRunScopedSignals(state, pubsub, key);
    if (state.unresolvedForwardingsByThread.has(key)) {
      // Fail-closed: the completion handoff never forwards past an
      // ambiguously published item. The ordinary drain/release path below
      // stays fenced the same way, so returning false is safe.
      return false;
    }
    const firstSource =
      (state.preRunSignalsByThread.get(key)?.length ?? 0) > 0
        ? state.preRunSignalsByThread
        : state.pendingSignalsByThread;
    const handoffFirst = firstSource.get(key)?.[0];
    if (handoffFirst === undefined) return false;
    const winner = projectedWinner;
    const firstSignal = handoffFirst;
    const commitFirst = () => {
      for (const queue of [state.pendingSignalsByThread, state.preRunSignalsByThread]) {
        const owned = queue.get(key);
        const index = owned?.indexOf(firstSignal) ?? -1;
        if (index !== -1) {
          owned!.splice(index, 1);
          if (owned!.length === 0) queue.delete(key);
        }
      }
    };
    await this.#forwardVerifiedLossHandoff(state, pubsub, key, winner, {
      signal: firstSignal,
      queueKind: firstSource === state.preRunSignalsByThread ? 'pre-run' : 'pending',
      receiptRunId: record.runId,
      commit: commitFirst,
      restore: () => {
        if (
          !state.pendingSignalsByThread.get(key)?.includes(firstSignal) &&
          !state.preRunSignalsByThread.get(key)?.includes(firstSignal)
        ) {
          const owned = firstSource.get(key) ?? [];
          firstSource.set(key, [firstSignal, ...owned]);
        }
      },
      isCancelled: () =>
        !state.pendingSignalsByThread.get(key)?.includes(firstSignal) &&
        !state.preRunSignalsByThread.get(key)?.includes(firstSignal),
    });
    return true;
  }

  /**
   * Synchronous candidate derivation for the completion-handoff forwarding
   * route: the thread's active identity is a projected foreign run (neither
   * the just-finished run nor any locally owned run/reservation), with a
   * remote stream projection matching it. Returns undefined for ordinary
   * local/idle states so the native drain/release path runs unchanged.
   * Positive verification (exact owner plus the projected stream/owner
   * fence) happens in `#verifiedForeignWinnerStillHolds` before anything
   * forwards.
   */
  #projectedForeignWinner(
    state: AgentThreadRuntimeState,
    key: string,
    finishedRunId: string,
  ): { owner: string; runId: string } | undefined {
    const activeRunId = state.activeThreadRunIds.get(key);
    if (!activeRunId || activeRunId === finishedRunId) return undefined;
    if (state.threadRunsById.has(activeRunId)) return undefined;
    if (state.threadKeysByRunId.get(activeRunId) === key) return undefined;
    const identity = state.remoteStreamIdentityByThread.get(key);
    if (!identity || identity.runId !== activeRunId) return undefined;
    return { owner: identity.leaseOwner, runId: identity.runId };
  }

  async #verifiedForeignWinnerStillHolds(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    winner: { owner: string; runId: string },
  ): Promise<boolean> {
    const winnerProjectionIntact = () => {
      const activeRunId = state.activeThreadRunIds.get(key);
      if (activeRunId === undefined) return true;
      if (activeRunId !== winner.runId) return false;
      // Same public run id: only the winner's remote projection (never a
      // local record/reservation reusing the public id) keeps the handoff.
      return !state.threadRunsById.has(winner.runId) && state.threadKeysByRunId.get(winner.runId) !== key;
    };
    // Exact projected remote stream+owner identity at entry, fenced across
    // the bounded read below: a delayed owner read must not forward under a
    // stale token after an authenticated replacement was projected, and the
    // same public run id with a different attempt token or stream is a
    // different owner. An absent projection stays permissible (registrations
    // can be missed), but only while it stays absent or a projection exactly
    // matching the winner appears.
    const projectedAtEntry = state.remoteStreamIdentityByThread.get(key);
    const projectedIdentityIntact = () => {
      const current = state.remoteStreamIdentityByThread.get(key);
      if (projectedAtEntry === undefined) {
        if (current === undefined) return true;
        return current.runId === winner.runId && current.leaseOwner === winner.owner;
      }
      if (projectedAtEntry.runId !== winner.runId || projectedAtEntry.leaseOwner !== winner.owner) return false;
      return (
        current !== undefined &&
        current.runId === projectedAtEntry.runId &&
        current.streamId === projectedAtEntry.streamId &&
        current.leaseOwner === projectedAtEntry.leaseOwner
      );
    };
    if (!winnerProjectionIntact() || !projectedIdentityIntact()) return false;
    const reconciled = await this.#reconcileThreadLeaseHolder(pubsub, key, [
      { runId: winner.runId, token: winner.owner },
    ]);
    if (reconciled.status !== 'holder') return false;
    // Recheck the projected identity after the bounded read's await: a
    // successor installed while the read was outstanding owns the queue now.
    return winnerProjectionIntact() && projectedIdentityIntact();
  }

  /**
   * Forwarding-only disposition for a positively verified foreign lease
   * winner, invoked after the drain's lease operation positively established
   * the loss (the normal lease-loss branch, or successful foreign-owner
   * reconciliation in the catch), or from the original completion handoff
   * when a foreign winner was already projected before drain entry. The
   * ordinary idle-start path keeps its active-run guard; this path never
   * reserves a local execution run, never overwrites the winner's
   * active/stream identity, never acquires, transfers, renews or releases
   * the lease, and never calls `agent.stream`.
   *
   * One settlement owner — the original drain (or the finishing run's
   * completion handoff) — transfers the ordered queue tail by publication,
   * awaiting each publication:
   *
   * 1. Complete the captured item's publication. The capture stays exactly
   *    cancellable through owner verification: cancellation is rechecked
   *    immediately before initiation, the handoff commits synchronously at
   *    initiation, and a cancelled capture is dropped without publishing.
   * 2. Forward surviving pre-run input in arrival order, ahead of the
   *    pending tail (mirroring the drain-entry fold).
   * 3. Forward the surviving pending work in order (the live queue is
   *    re-read before every item, so clear-pending cancellation during an
   *    outstanding publication cannot be overtaken).
   * 4. Only then forward eligible idle work, in order. A queued continuation
   *    cannot be forwarded by publication and its disposition in this
   *    handoff is unresolved — exactly as in the native chain, no idle work
   *    is forwarded behind it.
   *
   * A committed publication that rejects has unknown admission: the item
   * is retained as unresolved forwarding provenance (never restored as
   * executable work), the unsent tail stays fenced behind it, the failure
   * is retained as truthful infrastructure evidence, and the handoff stops
   * — no immediate retry loop and no automatic redispatch. A changed owner,
   * an unreadable read, or a live local reservation or successor retains
   * the unhanded-off work the same way, in its ordinary queues.
   * `signal-enqueued` is thread/run-addressed input delivery, not an
   * execution-lease transfer: publication confirms delivery, never atomic
   * recipient admission.
   */
  /**
   * Retain a committed-but-rejected forward as unresolved provenance.
   * First ambiguity wins and stays: later triggers must neither overwrite
   * the original attempt/error nor re-arm automatic dispatch. There is no
   * reconciling/clearing path here — authoritative disposition and explicit
   * reconciliation need a product decision first.
   */
  #retainUnresolvedForwarding(state: AgentThreadRuntimeState, key: string, entry: UnresolvedForwarding): void {
    if (!state.unresolvedForwardingsByThread.has(key)) {
      state.unresolvedForwardingsByThread.set(key, entry);
    }
  }

  async #forwardVerifiedLossHandoff(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    winner: { owner: string; runId: string },
    first: {
      signal: CreatedAgentSignal;
      /** Which ordinary queue the captured item headed when committed. */
      queueKind: 'pending' | 'pre-run';
      /** Run id the failed-forward infrastructure receipt is recorded under. */
      receiptRunId: string;
      /**
       * Commits the captured item's handoff synchronously at its forwarding
       * publication's initiation: removes the item from its queue (or flips
       * the draining handoff flag for an already-shifted item) so exact-item
       * cancellation ends exactly when the item leaves local ownership.
       */
      commit: () => void;
      /** Puts the captured item back at its queue head after a failed publication. */
      restore: () => void;
      /**
       * Exact-item cancellation ownership recheck, evaluated immediately
       * before the captured item's publication is initiated: cancellation
       * that won during owner verification (clear-pending, or selective
       * cancellation while the handoff flag is still unset, or a queue
       * removal for a queue-resident capture) drops the item without
       * publishing it.
       */
      isCancelled: () => boolean;
    },
  ): Promise<void> {
    if (state.foreignWinnerHandoffsByThread.has(key)) {
      // Defensive: an outstanding handoff already owns this thread's queue
      // continuation; retain the captured item for the next natural trigger
      // instead of racing its publications — but only a surviving capture:
      // a capture cancelled while racing this guard stays dropped instead
      // of resurrecting. A committed, failed publication retains its item
      // as unresolved provenance through the failure paths below.
      if (first.isCancelled()) first.commit();
      else first.restore();
      return;
    }
    if (state.unresolvedForwardingsByThread.has(key)) {
      // Fail-closed: an earlier committed publication on this thread
      // rejected with unknown admission. The ambiguous item is fenced
      // pending reconciliation, so this handoff must not publish past it:
      // restore the new capture to its ordinary queue and publish nothing.
      // An owner change or natural trigger is not evidence of nondelivery.
      if (first.isCancelled()) first.commit();
      else first.restore();
      return;
    }
    // Install the exclusive handoff marker BEFORE the first await: the
    // check-and-set above is synchronous, so a competing handoff that
    // arrives during verification observes it instead of interleaving its
    // own publications. The finally below releases it; a failed entry
    // verification restores the captured item through the same path.
    state.foreignWinnerHandoffsByThread.set(key, winner);
    try {
      if (!(await this.#verifiedForeignWinnerStillHolds(state, pubsub, key, winner))) {
        // Pre-publication verification failure: restore only a surviving
        // capture. A capture cancelled during verification stays dropped
        // (never resurrected); a genuinely committed, failed publication
        // below instead retains its item as unresolved provenance (never as
        // executable work) because publication was invoked and admission is
        // unknown.
        if (first.isCancelled()) first.commit();
        else first.restore();
        return;
      }
      // 1. Complete the captured item's publication. The item stays exactly
      //    cancellable through verification: recheck immediately before
      //    initiating its publication, and commit synchronously at
      //    initiation. A cancelled capture is dropped — never published,
      //    never restored — while the surviving tail still forwards below.
      let forwardingError: unknown;
      if (!first.isCancelled()) {
        first.commit();
        this.#prepareSignalHandoff(state, key, first.signal, winner.runId);
        await this.#publishAndWait(pubsub, key, {
          type: 'signal-enqueued',
          handoff: true,
          runId: winner.runId,
          signal: this.#serializeSignal(first.signal),
          sourceId: this.#getSourceId(),
        }).catch(error => {
          forwardingError = error;
        });
        if (forwardingError !== undefined) {
          // Post-commit rejection: admission is unknown — a generic
          // rejection is not proof the item never arrived. Retain the
          // committed item as unresolved provenance instead of restoring it
          // as executable work; the surviving tail stays fenced behind it.
          this.#retainUnresolvedForwarding(state, key, {
            signal: first.signal,
            queueKind: first.queueKind,
            destinationRunId: winner.runId,
            destinationOwner: winner.owner,
            receiptRunId: first.receiptRunId,
            error: getErrorFromUnknown(forwardingError),
          });
          this.#rememberRejectedRunError(state, first.receiptRunId, getErrorFromUnknown(forwardingError), {
            infrastructure: true,
          });
          return;
        }
      } else {
        first.commit();
      }

      // 2. Forward surviving pre-run input in arrival order, ahead of the
      //    pending tail (mirroring the drain-entry fold): these signals were
      //    addressed to the optimistic reservation during lease settlement
      //    and the winner rejects that address, so only this handoff
      //    delivers them. The live queue is re-read before every advance so
      //    cancellation during an outstanding publication is observed; a
      //    capture removed before its commitment point is skipped, never
      //    published.
      for (;;) {
        const preRunQueue = state.preRunSignalsByThread.get(key);
        if (!preRunQueue || preRunQueue.length === 0) break;
        if (!(await this.#verifiedForeignWinnerStillHolds(state, pubsub, key, winner))) return;
        const livePreRunQueue = state.preRunSignalsByThread.get(key);
        const preRunSignal = livePreRunQueue?.[0];
        if (!preRunSignal) break;
        livePreRunQueue!.shift();
        if (livePreRunQueue!.length === 0) state.preRunSignalsByThread.delete(key);
        this.#prepareSignalHandoff(state, key, preRunSignal, winner.runId);
        await this.#publishAndWait(pubsub, key, {
          type: 'signal-enqueued',
          handoff: true,
          runId: winner.runId,
          signal: this.#serializeSignal(preRunSignal),
          sourceId: this.#getSourceId(),
        }).catch(error => {
          forwardingError = error;
        });
        if (forwardingError !== undefined) {
          // Post-commit rejection with unknown admission: fence the item
          // as unresolved provenance (already shifted out above, so it is
          // not restored) instead of letting a later trigger redispatch it.
          this.#retainUnresolvedForwarding(state, key, {
            signal: preRunSignal,
            queueKind: 'pre-run',
            destinationRunId: winner.runId,
            destinationOwner: winner.owner,
            receiptRunId: first.receiptRunId,
            error: getErrorFromUnknown(forwardingError),
          });
          this.#rememberRejectedRunError(state, first.receiptRunId, getErrorFromUnknown(forwardingError), {
            infrastructure: true,
          });
          return;
        }
      }

      // 3. Forward the surviving pending tail in order. The live queue is
      //    re-read before every advance, so cancellation that removed tail
      //    items (including clear-pending during the outstanding publication
      //    above) is always observed before the next item is taken.
      for (;;) {
        if (!(await this.#verifiedForeignWinnerStillHolds(state, pubsub, key, winner))) return;
        const queue = state.pendingSignalsByThread.get(key);
        const signal = queue?.shift();
        if (!signal || !queue) break;
        if (queue.length === 0) state.pendingSignalsByThread.delete(key);
        this.#prepareSignalHandoff(state, key, signal, winner.runId);
        await this.#publishAndWait(pubsub, key, {
          type: 'signal-enqueued',
          handoff: true,
          runId: winner.runId,
          signal: this.#serializeSignal(signal),
          sourceId: this.#getSourceId(),
        }).catch(error => {
          forwardingError = error;
        });
        if (forwardingError !== undefined) {
          // Post-commit rejection with unknown admission: fence the item
          // as unresolved provenance (already shifted out above, so it is
          // not restored) instead of letting a later trigger redispatch it.
          this.#retainUnresolvedForwarding(state, key, {
            signal,
            queueKind: 'pending',
            destinationRunId: winner.runId,
            destinationOwner: winner.owner,
            receiptRunId: first.receiptRunId,
            error: getErrorFromUnknown(forwardingError),
          });
          this.#rememberRejectedRunError(state, first.receiptRunId, getErrorFromUnknown(forwardingError), {
            infrastructure: true,
          });
          return;
        }
      }

      // A queued continuation stays retained (its disposition is unresolved
      // in this handoff): stop before idle work, never behind it.
      if ((state.pendingContinuationsByThread.get(key)?.length ?? 0) > 0) return;

      // 4. Forward eligible idle work, in order. Each dequeued item keeps its
      //    cancellation identity until its forwarding commitment point.
      for (;;) {
        if (!(await this.#verifiedForeignWinnerStillHolds(state, pubsub, key, winner))) return;
        const idleQueue = state.pendingIdleSignalsByThread.get(key);
        const pendingIdle = idleQueue?.shift();
        if (!pendingIdle || !idleQueue) break;
        if (idleQueue.length === 0) state.pendingIdleSignalsByThread.delete(key);
        state.pendingIdleThreadKeysByRunId.delete(pendingIdle.runId);
        state.drainingIdleSignalsByThread.set(key, pendingIdle);
        if (pendingIdle.cancelled) {
          // Cancellation before the commitment point wins and prevents
          // publication. The native once-only settlement is exact-item and
          // cleanup-only here — this handoff never held a local lease — and
          // the surviving queue continues through this same settlement owner.
          await this.#settleCancelledIdleRun(state, pubsub, key, pendingIdle, {});
          continue;
        }
        // Commitment point: publication is initiated, so the item leaves its
        // cancellation identity — a later cancellation can no longer claim
        // the item as locally cancelled and unsent.
        const rejection = pendingIdle.onRunRejected;
        pendingIdle.onRunRejected = undefined;
        if (state.drainingIdleSignalsByThread.get(key) === pendingIdle) {
          state.drainingIdleSignalsByThread.delete(key);
        }
        this.#prepareSignalHandoff(state, key, pendingIdle.signal, winner.runId);
        await this.#publishAndWait(pubsub, key, {
          type: 'signal-enqueued',
          handoff: true,
          runId: winner.runId,
          signal: this.#serializeSignal(pendingIdle.signal),
          sourceId: this.#getSourceId(),
          // Upstream (#32093), PF-11637 sync: queued input waits for the winner's run to end instead of joining it.
          ...(pendingIdle.queued === true ? { queued: true } : {}),
        }).catch(error => {
          forwardingError = error;
        });
        if (forwardingError !== undefined) {
          // Post-commit rejection with unknown admission: fence the item
          // as unresolved provenance (already dequeued above, so it is not
          // re-queued) instead of letting a later drain settle it as if
          // unsent. The rejection identity is preserved for explicit
          // reconciliation and never invoked automatically.
          this.#retainUnresolvedForwarding(state, key, {
            signal: pendingIdle.signal,
            queueKind: 'idle',
            destinationRunId: winner.runId,
            destinationOwner: winner.owner,
            receiptRunId: pendingIdle.runId,
            error: getErrorFromUnknown(forwardingError),
            onRunRejected: rejection,
          });
          this.#rememberRejectedRunError(state, pendingIdle.runId, getErrorFromUnknown(forwardingError), {
            infrastructure: true,
          });
          return;
        }
        // The local run id never executes: settle its receipt exactly once,
        // cleanup-only — never the default release's surviving-queue
        // deletion, abort publication, or sibling dispatch.
        this.#releaseReservedRun(state, pubsub, key, pendingIdle.runId, {
          rejectOutputWaiters: true,
          callerOwnedHandoff: true,
        });
        this.#notifyThreadEvents(state);
        rejection?.();
      }
    } finally {
      if (state.foreignWinnerHandoffsByThread.get(key) === winner) {
        state.foreignWinnerHandoffsByThread.delete(key);
      }
    }
  }

  /**
   * Drain one queued continuation, handing the finished run's lease to it.
   *
   * - `'started'` — a continuation run was started and owns the handoff.
   * - `'none'` — nothing to drain, the thread is already active, or the
   *   transfer/acquisition reported a VERIFIED loss (the continuation is
   *   re-queued for the next natural trigger under a fresh lease).
   * - `'unresolved'` — the lease operation failed with an UNKNOWN outcome.
   *   Callers must not dispatch an idle sibling, release, forward, or
   *   reacquire on this result: ownership is unresolved, so the thread stays
   *   fenced until a later natural trigger can verify it. Neither `false`
   *   nor a cosmetic `true` establishes a safe disposition.
   */
  /** Runs the end-of-run check of a storage-backed run after the thread's earlier checks in this process. */
  #checkStoredEndOfRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    endedRun: EndedThreadRun,
    store: SignalsStoreRef,
    freshLease: boolean,
  ): Promise<void> {
    return state.storedSignals.runEndOfRunCheck(
      key,
      () => this.#drainStoredLeftovers(state, pubsub, key, endedRun, store, freshLease),
      error => {
        endedRun.agent.__getLogger?.()?.warn?.('Could not check the thread for signals left by an ended run', {
          runId: endedRun.runId,
          error,
        });
      },
    );
  }

  /**
   * End-of-run check of a storage-backed run: start the thread's next turn
   * with its oldest pending row as input, else a queued continuation, else a
   * queued message, else release the lease. Rows are neither moved nor
   * deleted here: the follow-up's first model request claims every pending
   * row of the thread. A row still queued at this read, because the ended
   * run's close has not landed, is not delivered twice: saving the
   * follow-up's input under the row's id moves the row into the thread in
   * every store, and a follow-up that keeps its signals in storage counts the
   * id as consumed, so its claims never return it.
   *
   * Rows that expired with the ended run are the exception: they are deleted
   * first, also when another run already holds the thread.
   *
   * `freshLease` is for a check that a late send triggered after the run's own
   * check: the ended run's lease may be gone, so it is acquired fresh, and
   * queued work is only taken under a lease this check acquired.
   */
  async #drainStoredLeftovers(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    previousRun: EndedThreadRun,
    storeRef: SignalsStoreRef,
    freshLease: boolean,
  ): Promise<void> {
    // The read and the choice of input share one link of the thread's writes, so a cancel either deletes the row
    // before it is read or finds the follow-up it would start.
    const chosen = await state.storedSignals.runWrite(key, async () => {
      const store = storeRef instanceof Promise ? await storeRef : storeRef;
      if (store) {
        await this.#expireStoredSignals(state, pubsub, key, store, previousRun).catch(error => {
          previousRun.agent.__getLogger?.()?.warn?.('Could not delete the signals that expired with an ended run', {
            runId: previousRun.runId,
            error,
          });
        });
      }
      if (state.activeThreadRunIds.has(key)) return undefined;
      if (store) {
        await this.#storeQueuedSignalsForThread(state, key, store, previousRun);
      }
      let rows: MastraDBMessage[] = [];
      try {
        if (!store) throw new Error(`The memory storage of ${describeThreadKey(key)} could not be resolved`);
        rows = await store.store.listPendingSignals({ threadId: store.threadId });
      } catch (error) {
        // The rows stay pending; the thread's next run takes them at its first model request.
        previousRun.agent.__getLogger?.()?.warn?.('Could not read the signals an ended run left', {
          runId: previousRun.runId,
          error,
        });
      }
      if (state.activeThreadRunIds.has(key)) return undefined;
      // No execution owns this follow-up, so it can only start from a thread-scoped signal.
      const leftovers = storedRowsToSignals(rows, (id, error) =>
        previousRun.agent.__getLogger?.()?.warn?.('Skipped a stored agent signal this version cannot read', {
          runId: previousRun.runId,
          signalId: id,
          error,
        }),
      );
      const signal = state.storedSignals.takeFollowUpInput(key, leftovers, rows);
      if (!signal || !store) return { next: undefined };
      const runId = globalThis.crypto.randomUUID();
      const next = { runId, draining: { signal, cancelled: false, handedOff: false, runId, store }, store };
      state.activeThreadRunIds.set(key, next.runId);
      state.threadKeysByRunId.set(next.runId, key);
      state.drainingPendingSignalsByThread.set(key, next.draining);
      return { next };
    });
    if (!chosen) return;
    const { next } = chosen;
    // The run id holding the lease this check hands on, if any.
    let leaseRunId: string | undefined = freshLease ? undefined : previousRun.runId;
    if (next) {
      const { runId: nextRunId, draining, store } = next;
      const { signal } = draining;
      let owns: { acquired: boolean; owner?: string; ownerToken?: string } | undefined;
      try {
        // When the ended run is the thread's last run here, the lease is taken over from the exact owner it held,
        // whether or not its release landed: a transfer that finds the lease released acquires it, and a release
        // landing afterwards frees nothing the follow-up holds.
        const ended = state.storedSignals.endedRun(key);
        const from = leaseRunId
          ? { runId: leaseRunId, owner: previousRun.leaseOwner }
          : ended?.run.runId === previousRun.runId
            ? { runId: ended.run.runId, owner: ended.leaseOwner }
            : undefined;
        const ownership = this.#acquireOrTransferThreadLease(pubsub, key, nextRunId, from?.runId, from?.owner).then(
          async lease => {
            // The ended run's worker can take its lease back under the same owner between the transfer and the
            // acquire, until it settles the run. Only that exact owner is taken over: a newer generation of the run
            // holding the lease took it over and keeps it.
            for (let attempt = 0; attempt < 3; attempt++) {
              if (lease.acquired || !from?.owner || lease.ownerToken !== from.owner) break;
              lease = await this.#acquireOrTransferThreadLease(pubsub, key, nextRunId, from.runId, from.owner);
            }
            return lease;
          },
        );
        this.#trackPendingThreadAdmission(
          state,
          key,
          nextRunId,
          previousRun.agent.id,
          ownership.then(lease => this.#threadAdmissionOutcome(nextRunId, lease)),
        );
        owns = await ownership;
        if (owns.acquired) {
          leaseRunId = nextRunId;
          state.storedSignals.forgetEndedRunIfCurrent(key, ended);
        }
        if (draining.cancelled || !owns.acquired) {
          if (state.activeThreadRunIds.get(key) === nextRunId) state.activeThreadRunIds.delete(key);
          state.threadKeysByRunId.delete(nextRunId);
          state.reservedAgentIdsByRunId.delete(nextRunId);
          state.reservationOwnerTokensByRunId.delete(nextRunId);
          this.#cleanupPreparedRun(state, nextRunId);
          // A turn that queued behind this follow-up waits on its reservation, which ends here.
          this.#resolveReservationWaiters(state, nextRunId);
          if (!owns.acquired) {
            // The rows stay pending. A run holding the thread that reads this store claims them at its next model
            // request, or, past its last one, its own end-of-run check starts a follow-up with them; otherwise the
            // thread's next run that reads this store claims them. This follow-up never started.
            state.storedSignals.returnFollowUpInput(key, signal.id);
            return;
          }
          return this.#drainStoredLeftovers(
            state,
            pubsub,
            key,
            { ...previousRun, runId: nextRunId, leaseOwner: undefined, runtimeBindingId: undefined },
            store,
            false,
          );
        }
        draining.handedOff = true;
        state.reservedAgentIdsByRunId.set(nextRunId, previousRun.agent.id);
        state.startingQueuedRunIds.add(nextRunId);
        const output = await previousRun.agent.stream(signal, {
          ...(previousRun.streamOptions as any),
          _pubsub: this.#getPubSub(pubsub),
          _threadRunReservationOwner: true,
          // Cancellation belongs to the finished run, not its follow-up.
          abortSignal: undefined,
          runId: nextRunId,
          memory: withThreadMemory(
            previousRun.streamOptions.memory,
            previousRun.resourceId ?? '',
            previousRun.threadId ?? '',
          ),
        });
        const nextRecord = state.threadRunsById.get(output.runId);
        if (nextRecord) void this.#watchThreadRunCompletion(state, pubsub, key, nextRecord);
        return;
      } catch (err) {
        // The leftovers stay stored and deliver on the thread's next turn, with what was sent to the follow-up
        // while it started.
        if (state.activeThreadRunIds.get(key) === nextRunId) {
          void this.#moveQueuedSignalsToStore(
            state,
            pubsub,
            key,
            { ...previousRun, runId: nextRunId, leaseOwner: undefined, runtimeBindingId: undefined },
            store,
          );
        }
        state.threadKeysByRunId.delete(nextRunId);
        state.reservedAgentIdsByRunId.delete(nextRunId);
        state.reservationOwnerTokensByRunId.delete(nextRunId);
        this.#cleanupPreparedRun(state, nextRunId);
        if (state.activeThreadRunIds.get(key) === nextRunId) state.activeThreadRunIds.delete(key);
        this.#resolveReservationWaiters(state, nextRunId);
        this.#publish(pubsub, key, {
          type: 'run-failed',
          runId: nextRunId,
          error: `failed to start follow-up run for queued message: ${getErrorFromUnknown(err).message}${draining.cancelled ? '; the message was cancelled' : '; the message stays queued and will deliver on the next turn'}`,
        });
        this.#trimRunLater(pubsub, key, nextRunId);
        if (!owns?.acquired && leaseRunId) {
          // The lease call itself threw, so the ended run may still hold the lease under its own id. Queued work
          // below then acquires it fresh; releasing is owner-guarded.
          this.#releaseThreadLease(pubsub, key, leaseRunId);
        }
        leaseRunId = nextRunId;
      } finally {
        if (state.drainingPendingSignalsByThread.get(key) === draining)
          state.drainingPendingSignalsByThread.delete(key);
        state.startingQueuedRunIds.delete(nextRunId);
        this.#releaseUnusedThreadControlSubscription(state, key);
      }
    }
    if (!leaseRunId) return;
    // An unresolved forward fences the thread like a started run does: nothing after it may start or release the lease.
    if ((await this.#drainPendingContinuations(state, pubsub, key, leaseRunId)) !== 'none') return;
    if (await this.#drainPendingIdleSignals(state, pubsub, key, leaseRunId)) return;
    if (leaseRunId === previousRun.runId) this.#releaseEndedStoredRun(state, pubsub, key, previousRun);
    else this.#releaseThreadLease(pubsub, key, leaseRunId);
  }

  async #drainPendingContinuations(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    fromRunId?: string,
  ): Promise<'started' | 'none' | 'unresolved'> {
    if (state.unresolvedForwardingsByThread.has(key)) {
      // Fail-closed: no continuation sibling may advance past an
      // ambiguously published forward. Report unresolved (not none) so
      // callers stay fenced: no idle dispatch and no release follow.
      return 'unresolved';
    }
    if (state.activeThreadRunIds.has(key)) {
      return 'none';
    }

    const queue = state.pendingContinuationsByThread.get(key);
    const pending = queue?.shift();
    if (!pending || !queue) {
      return 'none';
    }
    if (queue.length === 0) {
      state.pendingContinuationsByThread.delete(key);
    }

    // A continuation only ever drains in the process that owned the finished
    // run, so it always carries a `fromRunId` to hand the held lease to. If the
    // old owner already lost the lease, re-queue the continuation and let the
    // new lease owner take over rather than starting a competing run here.
    if (fromRunId) {
      state.activeThreadRunIds.set(key, pending.runId);
      state.threadKeysByRunId.set(pending.runId, key);
      // Operation provenance, captured BEFORE the lease operation's provider
      // await: the predecessor's exact renewal-timer identity, used to fence
      // the fail-closed stop below against a successor adopted meanwhile.
      const fromTimer = state.leaseRenewalTimers.get(fromRunId);
      let owns: { acquired: boolean; owner?: string; ownerToken?: string; error?: unknown };
      try {
        // Fail-closed lease operation: an asynchronous rejection propagates
        // here instead of collapsing into a verified loss that would permit
        // fallback acquisition after an ambiguous transfer.
        owns = await this.#acquireOrTransferThreadLease(pubsub, key, pending.runId, fromRunId, { failClosed: true });
      } catch (error) {
        // The lease operation failed with an unknown outcome: no eager
        // reacquisition and no sibling start. Roll the optimistic reservation
        // back, requeue the continuation for the next natural trigger, retain
        // the failure as infrastructure evidence for this attempt, and stop
        // only the captured predecessor renewal so the TTL can lapse — never
        // a successor's timer.
        if (state.activeThreadRunIds.get(key) === pending.runId) {
          state.activeThreadRunIds.delete(key);
        }
        state.threadKeysByRunId.delete(pending.runId);
        const restored = state.pendingContinuationsByThread.get(key) ?? [];
        state.pendingContinuationsByThread.set(key, [pending, ...restored]);
        this.#rememberRejectedRunError(state, pending.runId, getErrorFromUnknown(error), {
          infrastructure: true,
        });
        this.#stopLeaseRenewal(this.#getPubSub(pubsub), fromRunId, fromTimer);
        return 'unresolved';
      }
      if (!owns.acquired) {
        if (state.activeThreadRunIds.get(key) === pending.runId) {
          state.activeThreadRunIds.delete(key);
        }
        state.threadKeysByRunId.delete(pending.runId);
        // Retained work is not an empty queue: the re-queued continuation
        // still needs the thread's pre-run input, so it is not deleted here.
        const restored = state.pendingContinuationsByThread.get(key) ?? [];
        state.pendingContinuationsByThread.set(key, [pending, ...restored]);
        return 'none';
      }
    }

    this.#startContinuation(state, pubsub, key, pending);
    return 'started';
  }

  #startContinuation(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    pending: PendingContinuation<any>,
  ) {
    state.activeThreadRunIds.set(key, pending.runId);
    state.threadKeysByRunId.set(pending.runId, key);
    // Mirror the pending-signal startup contract (see #drainPendingSignals):
    // the runtime already owns this run's optimistic reservation and lease
    // handoff, so establish the reserved agent identity and pass the internal
    // reservation-owner marker plus the captured PubSub. A real Agent.stream
    // then adopts the existing reservation instead of attempting a fresh one
    // whose run-id collision cannot authenticate adoption. Duck-typed agents
    // without the reserveRun hook keep working: they ignore the marker.
    state.reservedAgentIdsByRunId.set(pending.runId, pending.agent.id);
    // Queued startups own their failure path; keep an external
    // releaseThreadRunReservation from tearing down this optimistic
    // reservation while the stream call is still in flight.
    state.startingQueuedRunIds.add(pending.runId);
    void pending.agent
      .stream(pending.messages, {
        ...(pending.streamOptions as any),
        _pubsub: this.#getPubSub(pubsub),
        _threadRunReservationOwner: true,
        runId: pending.runId,
        memory: withThreadMemory(pending.streamOptions?.memory, pending.resourceId, pending.threadId),
      })
      .then(output => {
        state.startingQueuedRunIds.delete(pending.runId);
        this.#answerReservedRunInput(state, pending.runId);
        if ((state.pendingContinuationsByThread.get(key)?.length ?? 0) > 0) {
          const nextRecord = state.threadRunsById.get(output.runId);
          if (nextRecord) {
            void this.#watchThreadRunCompletion(state, pubsub, key, nextRecord);
          }
        }
      })
      .catch(async err => {
        state.startingQueuedRunIds.delete(pending.runId);
        if (state.threadKeysByRunId.get(pending.runId) === key) {
          state.threadKeysByRunId.delete(pending.runId);
        }
        state.reservedAgentIdsByRunId.delete(pending.runId);
        state.reservationOwnerTokensByRunId.delete(pending.runId);
        this.#cleanupPreparedRun(state, pending.runId);
        if (state.activeThreadRunIds.get(key) === pending.runId) {
          state.activeThreadRunIds.delete(key);
        }
        try {
          await this.#publishTerminalAndWait(pubsub, key, {
            type: 'run-failed',
            runId: pending.runId,
            error: getErrorFromUnknown(err).message,
            leaseOwner: state.leaseOwnerTokensByRunId.get(pending.runId),
          });
        } catch {
          // Continue bounded queue/lease cleanup without replacing the original
          // continuation setup failure.
        }
        this.#trimRunLater(pubsub, key, pending.runId);
        // Hand the lease to remaining queued work (transfer keeps the key from
        // going empty); only release once nothing is left to drain. An
        // unresolved continuation outcome must reach this finally too: the
        // release is gated on it so an unknown lease outcome can never be
        // released around on the strength of a boolean.
        let leaseDispositionUnresolved = false;
        try {
          const continuationOutcome = await this.#drainPendingContinuations(state, pubsub, key, pending.runId);
          if (continuationOutcome === 'started') return;
          if (continuationOutcome === 'unresolved') {
            leaseDispositionUnresolved = true;
            return;
          }
          await this.#drainPendingIdleSignals(state, pubsub, key, pending.runId);
        } finally {
          if (!leaseDispositionUnresolved && !state.activeThreadRunIds.has(key)) {
            this.#releaseThreadLease(pubsub, key, pending.runId);
          }
        }
      });
  }

  continueWithMessages<OUTPUT = unknown>(
    agent: Agent<any, any, any, any>,
    messages: MessageListInput,
    target: { resourceId: string; threadId: string; streamOptions?: AgentExecutionOptions<OUTPUT>; runId?: string },
    pubsub?: PubSub,
  ): { accepted: true; runId: string } {
    const state = this.#getState(pubsub);
    const key = this.#threadKey(target.resourceId, target.threadId);
    const runId = target.runId ?? globalThis.crypto.randomUUID();
    const pending: PendingContinuation<OUTPUT> = {
      agent,
      messages,
      runId,
      resourceId: target.resourceId,
      threadId: target.threadId,
      streamOptions: target.streamOptions,
    };

    const activeRunId = state.activeThreadRunIds.get(key);
    const activeRecord = activeRunId ? state.threadRunsById.get(activeRunId) : undefined;
    if (state.activeThreadRunIds.has(key)) {
      const queue = state.pendingContinuationsByThread.get(key) ?? [];
      queue.push(pending);
      state.pendingContinuationsByThread.set(key, queue);
      if (activeRecord) {
        void this.#watchThreadRunCompletion(state, pubsub, key, activeRecord);
        // A run parked on a tool's suspend() never ends on its own; with auto-resume the continuation is its answer.
        void this.#startQueuedTurnAfterParkedRun(state, pubsub, key, activeRecord).catch(error =>
          this.#logParkedRunReleaseFailure(activeRecord, error),
        );
      }
      return { accepted: true, runId };
    }

    this.#startContinuation(state, pubsub, key, pending);
    return { accepted: true, runId };
  }

  /**
   * Settles a cancelled idle-drain item exactly once, from its original drain.
   *
   * `abortRun` records cancellation on the item captured by a drain whose
   * lease operation is still outstanding — it marks `cancelled`, retains the
   * abort tombstone and synchronously rejects already-registered output
   * waiters — but defers every ownership effect to here: exact-item index
   * cleanup, reservation-waiter release, the rejection callback (consumed
   * once), lease disposition and the queue continuation. A repeated
   * cancellation can therefore never create a second settlement owner, and no
   * competing drain can start a queued sibling while the lease outcome is
   * unknown.
   *
   * `leaseHolderRunId` is the run whose owner token this process verifiably
   * holds once the lease operation settled (the cancelled attempt after a
   * successful transfer/acquisition). `fromRunId` is the predecessor the drain
   * started from; it is used as the holder only when the attempt verifiably
   * still owns it. With no verified holder the settlement stays fail-closed:
   * inputs are retained and only the abandoned captured renewal is stopped.
   */
  async #settleCancelledIdleRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    pendingIdle: PendingIdleSignal<any>,
    options: {
      fromRunId?: string;
      leaseHolderRunId?: string;
      infrastructureError?: unknown;
      /**
       * Provenance of the verified holder, captured before the cancelled
       * drain's lease operation: the final release is fenced on it so a
       * same-run successor adopted while the settlement was outstanding —
       * even one re-adopting the retained token — keeps its lease.
       */
      leaseHolderProvenance?: ThreadLeaseOperationProvenance;
    } = {},
  ): Promise<void> {
    if (pendingIdle.cancelSettled) return;
    pendingIdle.cancelSettled = true;

    const runId = pendingIdle.runId;
    // Waiter sets are removed before the rejection callback is invoked, and
    // the callback is consumed exactly once.
    const rejection = pendingIdle.onRunRejected;
    pendingIdle.onRunRejected = undefined;
    if (state.drainingIdleSignalsByThread.get(key) === pendingIdle) {
      state.drainingIdleSignalsByThread.delete(key);
    }
    // Caller-owned handoff: exact-item reservation rollback without the lease
    // release, the sibling drain, or the surviving-queue deletion — this
    // settlement owns all three dispositions below.
    this.#releaseReservedRun(state, pubsub, key, runId, {
      rejectOutputWaiters: true,
      callerOwnedHandoff: true,
    });
    state.inflightIdleThreadKeysByRunId.delete(runId);
    state.inflightIdleAgentIdsByRunId.delete(runId);
    this.#notifyThreadEvents(state);
    rejection?.();
    this.#publish(pubsub, key, {
      type: 'run-aborted',
      runId,
      leaseOwner: options.leaseHolderRunId !== undefined ? state.leaseOwnerTokensByRunId.get(runId) : undefined,
    });

    const holder = options.leaseHolderRunId ?? options.fromRunId;
    if (holder === undefined || options.infrastructureError !== undefined) {
      // No verified holder, or ownership unreadable after a provider failure:
      // reject the drain without a progress claim. Unhanded-off inputs and
      // token provenance are retained; only the abandoned captured renewal is
      // stopped. TTL/next natural trigger may recover — no retry loop.
      if (options.infrastructureError !== undefined) {
        this.#rememberRejectedRunError(state, runId, getErrorFromUnknown(options.infrastructureError), {
          infrastructure: true,
        });
        if (options.fromRunId !== undefined) {
          this.#stopLeaseRenewal(this.#getPubSub(pubsub), options.fromRunId);
        }
      }
      return;
    }
    if (this.#hasPendingThreadWork(state, key)) {
      // One awaited native continuation with the verified actual holder:
      // pre-run folding, follow-up delivery, continuation priority, idle
      // work and the final release all stay inside the native chain, which
      // transfers the actual retained lease token-to-token — never a
      // release-and-reacquire gap.
      await this.#drainPendingSignals(state, pubsub, key, {
        agent: pendingIdle.agent,
        streamOptions: (pendingIdle.streamOptions ?? {}) as AgentExecutionOptions<any>,
        runId: holder,
        resourceId: pendingIdle.resourceId,
        threadId: pendingIdle.threadId,
      });
      return;
    }
    // Positively empty queue: release the exact captured token and preserve
    // the rejection as truthful failure evidence instead of treating a
    // swallowed provider failure as a successful release.
    const resolvedPubSub = this.#getPubSub(pubsub);
    if (options.leaseHolderProvenance && this.#leaseProvenanceSuperseded(state, options.leaseHolderProvenance)) {
      // A successor adopted the holder run id while this settlement was
      // outstanding (possibly re-adopting the retained token, where token
      // equality cannot distinguish the attempts): never revoke its token,
      // timer or lease. The cancellation settlement itself is already
      // complete; only the release is abandoned.
      return;
    }
    const capturedToken = options.leaseHolderProvenance?.token ?? state.leaseOwnerTokensByRunId.get(holder);
    // Committed release: invalidate the reusable map entry now, retaining the
    // captured token as provenance; post-await cleanup must never remove a
    // replacement token or timer a successor started meanwhile.
    if (capturedToken !== undefined && state.leaseOwnerTokensByRunId.get(holder) === capturedToken) {
      state.leaseOwnerTokensByRunId.delete(holder);
    }
    this.#stopLeaseRenewal(resolvedPubSub, holder, options.leaseHolderProvenance?.timer);
    try {
      await this.#getLeaseProvider(resolvedPubSub).releaseLease(key, capturedToken ?? holder);
    } catch (error) {
      this.#rememberRejectedRunError(state, runId, getErrorFromUnknown(error), { infrastructure: true });
    }
  }

  async #drainPendingIdleSignals(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    fromRunId?: string,
  ): Promise<boolean> {
    if (state.unresolvedForwardingsByThread.has(key)) {
      // Fail-closed: an ambiguously published forward fences the thread's
      // queue continuation exactly like an outstanding handoff. Report the
      // thread as claimed rather than starting an idle sibling past it;
      // the ordinary active-run guard below is unchanged for every other
      // drain.
      return true;
    }
    if (state.foreignWinnerHandoffsByThread.has(key)) {
      // An outstanding verified-loss forwarding handoff owns this thread's
      // queue continuation — its publications are transferring the ordered
      // tail to the foreign winner. Report the thread as claimed rather than
      // racing the handoff for its idle items; the ordinary active-run guard
      // below is unchanged for every other drain.
      return true;
    }
    if (state.activeThreadRunIds.has(key)) {
      return false;
    }
    if (state.drainingIdleSignalsByThread.has(key)) {
      // An outstanding handoff — a captured item whose lease operation has
      // not settled — cannot be overwritten by a competing drain, including
      // the non-reserving mode (which never blocks on activeThreadRunIds).
      // The original drain owns the once-only settlement and the queue
      // continuation, so report the thread as claimed rather than racing it.
      return true;
    }

    const idleQueue = state.pendingIdleSignalsByThread.get(key);
    const pendingIdle = idleQueue?.shift();
    if (!pendingIdle || !idleQueue) {
      return false;
    }
    if (pendingIdle.cancelled) {
      // A cancelled item must not be captured by a competing drain: its
      // original drain owns the once-only settlement. This drain continues
      // the surviving queue through the settlement's native chain.
      if (idleQueue.length === 0) state.pendingIdleSignalsByThread.delete(key);
      await this.#settleCancelledIdleRun(state, pubsub, key, pendingIdle, { fromRunId });
      return true;
    }
    if (idleQueue.length === 0) {
      state.pendingIdleSignalsByThread.delete(key);
    }
    state.pendingIdleThreadKeysByRunId.delete(pendingIdle.runId);
    // A dequeued idle message retains its cancellation identity until execution
    // begins, so a concurrent abort can find and settle the exact item.
    state.drainingIdleSignalsByThread.set(key, pendingIdle);

    // A retry can be admitted with a new run id after this copy was queued (for
    // example the accepted record was evicted by newer messages before the retry
    // arrived). The accepted record is authoritative, so drop the superseded copy
    // rather than start a second run for the same logical message.
    const drainedIdentity = this.#idleMessageIdentity(
      pendingIdle.agent.id,
      key,
      pendingIdle.signal,
      pendingIdle.streamOptions,
    );
    if (drainedIdentity) {
      const acceptedMessage = state.acceptedIdleMessagesByIdentity.get(drainedIdentity);
      if (acceptedMessage && acceptedMessage.runId !== pendingIdle.runId) {
        state.drainingIdleSignalsByThread.delete(key);
        // Fork: every shifted idle item is settled exactly once; the superseded copy never runs.
        const rejectSuperseded = pendingIdle.onRunRejected;
        pendingIdle.onRunRejected = undefined;
        rejectSuperseded?.();
        this.#notifyThreadEvents(state);
        // Hand the finishing run's lease on to whatever drains next, and report
        // whether work actually started — the caller only keeps the lease if so.
        return await this.#drainPendingIdleSignals(state, pubsub, key, fromRunId);
      }
    }

    // A retry admitted under the same id since the requeue carries the signal now, so this copy must not run too.
    if (
      pendingIdle.readmit &&
      this.#rememberSignalPayloadForRun(state, key, pendingIdle.runId, pendingIdle.signal).disposition !== 'accepted'
    ) {
      state.drainingIdleSignalsByThread.delete(key);
      const rejectSuperseded = pendingIdle.onRunRejected;
      pendingIdle.onRunRejected = undefined;
      rejectSuperseded?.();
      this.#notifyThreadEvents(state);
      return await this.#drainPendingIdleSignals(state, pubsub, key, fromRunId);
    }

    const existingRunKey = state.threadKeysByRunId.get(pendingIdle.runId);
    if (existingRunKey && existingRunKey !== key) {
      pendingIdle.onRunRejected?.();
      this.#releaseReservedRun(state, pubsub, existingRunKey, pendingIdle.runId, {
        cleanupPrepared: true,
        clearAbort: true,
        rejectOutputWaiters: true,
      });
      state.drainingIdleSignalsByThread.delete(key);
      return this.#drainPendingIdleSignals(state, pubsub, key, fromRunId);
    }
    if (state.threadRunsById.has(pendingIdle.runId)) {
      pendingIdle.onRunRejected?.();
      this.#releaseReservedRun(state, pubsub, key, pendingIdle.runId, {
        cleanupPrepared: true,
        clearAbort: true,
        rejectOutputWaiters: true,
      });
      state.drainingIdleSignalsByThread.delete(key);
      return this.#drainPendingIdleSignals(state, pubsub, key, fromRunId);
    }
    const reserveBeforePreflight = pendingIdle.reserveBeforePreflight ?? true;
    if (reserveBeforePreflight) {
      state.activeThreadRunIds.set(key, pendingIdle.runId);
      state.threadKeysByRunId.set(pendingIdle.runId, key);
      state.reservedAgentIdsByRunId.set(pendingIdle.runId, pendingIdle.agent.id);
    } else {
      state.inflightIdleThreadKeysByRunId.set(pendingIdle.runId, key);
      state.inflightIdleAgentIdsByRunId.set(pendingIdle.runId, pendingIdle.agent.id);
    }

    // A queued idle signal may be draining either in the process that just
    // finished a run (it still holds the lease — hand it over) or in a
    // *different* process that observed the owner's run finish via pub/sub and
    // now wants to wake the thread (it holds no lease — it must win one). Either
    // way the run must only start if this process owns the cross-process lease,
    // otherwise two processes could each start a competing idle run.
    // Operation provenance, captured BEFORE the lease operation's provider
    // await: this attempt's candidate token and the predecessor's exact
    // token/timer/record. Post-await cleanup reconciles and fences against
    // these instead of rereading the mutable maps by run id.
    const attemptProvenance = this.#captureLeaseProvenance(
      state,
      pendingIdle.runId,
      this.#leaseOwnerForRun(state, pendingIdle.runId),
    );
    const predecessorProvenance = this.#captureLeaseProvenance(state, fromRunId);
    let owns: ThreadLeaseAcquisition;
    try {
      // Fail-closed lease operation: an asynchronous rejection propagates to
      // the catch instead of collapsing into a verified loss that would
      // permit fallback acquisition after an ambiguous transfer.
      owns = await this.#acquireOrTransferThreadLease(pubsub, key, pendingIdle.runId, fromRunId, { failClosed: true });
      this.#refreshLeaseProvenance(state, attemptProvenance);
    } catch (err) {
      if (pendingIdle.cancelled) {
        // The lease operation itself threw while the item was cancelled: the
        // abort already owns this item's settlement. Ownership is unreadable,
        // so the settlement stays fail-closed and the original infrastructure
        // error is retained as the cancelled attempt's Error.cause.
        await this.#settleCancelledIdleRun(state, pubsub, key, pendingIdle, {
          fromRunId,
          infrastructureError: err,
        });
        return true;
      }
      // No run started for this message and it will not be retried from the queue,
      // so the accepted identity must not keep claiming delivery — a sender retry
      // has to be free to route it again. Unless the signal was cancelled while the
      // lease was pending: that cancellation is the outcome a retry must observe, so
      // the tombstone has to outlive this failure instead of being cleared.
      if (
        !pendingIdle.cancelled &&
        drainedIdentity &&
        state.acceptedIdleMessagesByIdentity.get(drainedIdentity)?.runId === pendingIdle.runId
      ) {
        state.acceptedIdleMessagesByIdentity.delete(drainedIdentity);
      }
      // Settle the captured original item exactly once, BEFORE disposing of
      // its ownership: the shifted item's rejection callback is consumed, its
      // already-installed output/reservation waiters settle, and its
      // reserved/in-flight identities are removed. Cleanup-only
      // (callerOwnedHandoff) so this settlement cannot independently release
      // the lease or dispatch a sibling — the ownership disposition below
      // owns both. The original idle item stays owned until this settlement;
      // its input is not silently dropped alongside the failed lease op.
      const rejection = pendingIdle.onRunRejected;
      pendingIdle.onRunRejected = undefined;
      state.drainingIdleSignalsByThread.delete(key);
      if (reserveBeforePreflight) {
        this.#releaseReservedRun(state, pubsub, key, pendingIdle.runId, {
          cleanupPrepared: true,
          clearAbort: true,
          rejectOutputWaiters: true,
          announceAbort: false,
          callerOwnedHandoff: true,
        });
      } else {
        state.inflightIdleThreadKeysByRunId.delete(pendingIdle.runId);
        state.inflightIdleAgentIdsByRunId.delete(pendingIdle.runId);
        this.#rejectPendingOutputWaiters(state, pendingIdle.runId, getErrorFromUnknown(err));
        this.#resolveReservationWaiters(state, pendingIdle.runId);
      }
      rejection?.();
      this.#notifyThreadEvents(state);
      this.#publish(pubsub, key, {
        type: 'run-failed',
        runId: pendingIdle.runId,
        error: getErrorFromUnknown(err).message,
      });
      this.#trimRunLater(pubsub, key, pendingIdle.runId);
      // Ownership-aware disposition: the lease operation failed with an
      // unknown outcome — the provider may have committed the transfer before
      // rejecting — so nothing may be released or reacquired on the strength
      // of a boolean alone. One bounded exact-owner read reconciles the
      // captured provenance (this attempt's candidate token and the
      // predecessor's retained token).
      const reconciled = await this.#reconcileThreadLeaseHolder(pubsub, key, [
        ...(attemptProvenance ? [{ runId: attemptProvenance.runId, token: attemptProvenance.token }] : []),
        ...(predecessorProvenance ? [{ runId: predecessorProvenance.runId, token: predecessorProvenance.token }] : []),
      ]);
      if (reconciled.status === 'unreadable') {
        // Ownership unreadable: fail closed. The failed attempt already
        // published its run-failed terminal and settled its original item;
        // retain the infrastructure receipt, stop only this drain's captured
        // renewal, and skip sibling dispatch, release, and reacquisition.
        // Recovery happens on a later natural trigger once ownership becomes
        // verifiable.
        this.#rememberRejectedRunError(state, pendingIdle.runId, getErrorFromUnknown(err), {
          infrastructure: true,
        });
        if (fromRunId !== undefined) {
          this.#stopLeaseRenewal(this.#getPubSub(pubsub), fromRunId, predecessorProvenance?.timer);
        }
        return true;
      }
      if (reconciled.status === 'holder') {
        // The provider verifiably still holds one of the captured tokens:
        // continue the native handoff from that proven holder, releasing its
        // exact captured token — fenced on the captured provenance — only
        // when no sibling or successor claims it.
        const holder =
          reconciled.holder.runId === attemptProvenance?.runId
            ? attemptProvenance
            : reconciled.holder.runId === predecessorProvenance?.runId
              ? predecessorProvenance
              : undefined;
        if (holder !== undefined && !(await this.#drainPendingIdleSignals(state, pubsub, key, holder.runId))) {
          await this.#releaseThreadLeaseOwner(
            this.#getPubSub(pubsub),
            key,
            holder.runId,
            holder.token ?? holder.runId,
            holder,
          ).catch(releaseError => {
            this.#rememberRejectedRunError(state, pendingIdle.runId, getErrorFromUnknown(releaseError), {
              infrastructure: true,
            });
          });
        }
        return true;
      }
      // Verified foreign owner or verified absence: nothing local owns the
      // key, so there is nothing to release. Continue draining siblings from
      // the predecessor the drain started from — the native chain re-verifies
      // ownership at every step.
      await this.#drainPendingIdleSignals(state, pubsub, key, fromRunId);
      return true;
    }
    if (!owns.acquired) {
      // A cancellation during lease acquisition must not forward the signal.
      if (pendingIdle.cancelled) {
        // A provider failure (not a verified loss) leaves ownership
        // unreadable: settle fail-closed with the retained infrastructure
        // error. A verified different live owner or a positively absent
        // owner continues from the predecessor the drain started from — the
        // native chain re-verifies at every step.
        const ownershipUnreadable = owns.owner === undefined && owns.error !== undefined;
        await this.#settleCancelledIdleRun(
          state,
          pubsub,
          key,
          pendingIdle,
          ownershipUnreadable ? { fromRunId, infrastructureError: owns.error } : { fromRunId },
        );
        return true;
      }
      // Lost the wake race. Roll back the optimistic local reservation and
      // forward the signal to the winner so it is not dropped, then try the
      // next queued idle signal (which may belong to a different run we can win).
      // PF-6944: input queued for this reservation follows its signal to the winner.
      // Its admission records are forgotten here, as fork main forgets them (whichever
      // run they name), and recorded again when it is forwarded or requeued; a retry in
      // between is admitted afresh and carries it instead.
      // PF-7473: run-scoped input never follows the signal to the winner.
      this.#dropRunScopedSignals(state, pubsub, key);
      const keptInput = state.preRunSignalsByThread.get(key) ?? [];
      state.preRunSignalsByThread.delete(key);
      for (const kept of keptInput) this.#forgetCurrentSignalAdmission(state, key, kept);
      // The input goes to the winner or back on the queue, so its senders are answered before the release below.
      state.storedSignals.settlePreRunWaiters(pendingIdle.runId);
      // The signal's own record stays while it is handed to the winner, so a retry of it is answered as the duplicate
      // it is, whichever run the record names: a forward taken in from another process is recorded under the run it
      // was addressed to, and a wake that skipped the reservation is not released below. A copy queued again records
      // itself when it drains and would take its own old record for a retry's, so queueing it again drops the record,
      // unless a retry replaced it meanwhile.
      const ownAdmission = state.signalAdmissionsByThread.get(key)?.get(pendingIdle.signal.id);
      const forgetOwnAdmission = () => {
        if (ownAdmission && state.signalAdmissionsByThread.get(key)?.get(pendingIdle.signal.id) === ownAdmission) {
          this.#forgetCurrentSignalAdmission(state, key, pendingIdle.signal);
        }
      };
      if (reserveBeforePreflight) {
        this.#releaseReservedRun(state, pubsub, key, pendingIdle.runId, {
          cleanupPrepared: true,
          clearAbort: true,
          rejectOutputWaiters: true,
        });
      } else {
        state.inflightIdleThreadKeysByRunId.delete(pendingIdle.runId);
        state.inflightIdleAgentIdsByRunId.delete(pendingIdle.runId);
      }
      // If another process owns the lease, hand the already-accepted signal to
      // that run's owner; drop the draining marker either way.
      if (state.activeThreadRunIds.get(key) === pendingIdle.runId) {
        state.activeThreadRunIds.delete(key);
      }
      state.drainingIdleSignalsByThread.delete(key);
      state.threadKeysByRunId.delete(pendingIdle.runId);
      // Upstream (#29142): a held forward is tracked before listeners hear of the move, so the count never dips.
      const holdsForward =
        !isLeaseUnderHandover(owns) &&
        !!owns.owner &&
        !!this.#pendingUserMessageChunk(owns.owner, pendingIdle.signal, 'pending');
      if (!holdsForward) this.#notifyThreadEvents(state);
      if (isLeaseUnderHandover(owns)) {
        // Keep the accepted input for the next natural drain trigger, rather
        // than forwarding to a token that no run can consume.
        forgetOwnAdmission();
        const queue = state.pendingIdleSignalsByThread.get(key) ?? [];
        state.pendingIdleSignalsByThread.set(key, [pendingIdle, ...queue]);
        // PF-6944: its kept follow-ups stay queued behind it for that same trigger,
        // recorded again under its run id (their records were forgotten above), as
        // the no-winner requeue below records them.
        this.#requeueKeptInput(state, key, keptInput, pendingIdle.runId);
        return true;
      }
      if (owns.owner) {
        const winnerRunId = owns.owner;
        this.#prepareSignalHandoff(state, key, pendingIdle.signal, winnerRunId);
        // The rollback above rejected this reservation's run id, so a copy queued again runs as a new turn under
        // a new run id, as upstream's held copies do; a retry of the message is pointed at that run.
        const copyForNewTurn = () => {
          const copy: PendingIdleSignal<any> = { ...pendingIdle, runId: globalThis.crypto.randomUUID() };
          if (drainedIdentity) {
            const accepted = state.acceptedIdleMessagesByIdentity.get(drainedIdentity);
            if (accepted?.runId === pendingIdle.runId && accepted.terminalReason === undefined) {
              state.acceptedIdleMessagesByIdentity.set(drainedIdentity, { ...accepted, runId: copy.runId });
            }
          }
          return copy;
        };
        // Upstream (#29142), PF-11637 sync: a forwarded user message is held here until the winner admits it. If
        // the winner's run ends without admitting it, that end or the lease check queues it again. Only user
        // messages have an admission the owner announces, so only they are held.
        if (holdsForward) {
          const forwarded = state.forwardedIdleSignalsByThread.get(key) ?? new Map();
          forwarded.set(pendingIdle.signal.id, {
            pendingIdle: copyForNewTurn(),
            runId: forwardedSignalRunId(winnerRunId),
          });
          state.forwardedIdleSignalsByThread.set(key, forwarded);
          this.#ensureThreadControlSubscription(state, pubsub, key);
          this.#watchForwardedIdleLease(state, pubsub, key);
          this.#notifyThreadEvents(state);
        }
        const published = await this.#publishAndWait(pubsub, key, {
          type: 'signal-enqueued',
          handoff: true,
          runId: winnerRunId,
          signal: this.#serializeSignal(pendingIdle.signal),
          sourceId: this.#getSourceId(),
          // Upstream (#32093): a queued message waits for the winner's run to end instead of joining it.
          ...(pendingIdle.queued === true ? { queued: true } : {}),
        }).then(
          () => true,
          () => false,
        );
        if (published) {
          // PF-6944: a failed forward requeues the undelivered input for the next local run.
          this.#forwardKeptInput(state, pubsub, key, winnerRunId, keptInput, {
            readmit: true,
            onUndelivered: (undelivered, readmitted) =>
              this.#requeueKeptInput(state, key, undelivered, winnerRunId, readmitted),
          });
        } else if (
          !holdsForward &&
          !state.threadControlSubscriptions.get(key)?.cancelledSignalIds.has(pendingIdle.signal.id)
        ) {
          // PF-11783: nothing holds this signal for the winner, so it waits at the front of the queue for the next
          // drain trigger, with the input queued behind it, as when the lease is under a handover token above.
          forgetOwnAdmission();
          const requeued = { ...copyForNewTurn(), readmit: true };
          state.pendingIdleSignalsByThread.set(key, [requeued, ...(state.pendingIdleSignalsByThread.get(key) ?? [])]);
          this.#requeueKeptInput(state, key, keptInput, requeued.runId);
          this.#ensureThreadControlSubscription(state, pubsub, key);
          this.#notifyThreadEvents(state);
          return true;
        }
        // PF-6944: otherwise input is never forwarded past a failed publish of its own wake signal; it is dropped as
        // on fork main (its records were already forgotten above). A held message is queued again by its winner's end.
      } else {
        // PF-6944: no winner to hand it to; keep it for the next local run.
        this.#requeueKeptInput(state, key, keptInput, pendingIdle.runId);
      }
      const drained = await this.#drainPendingIdleSignals(
        state,
        pubsub,
        key,
        owns.acquired ? pendingIdle.runId : fromRunId,
      );
      if (owns.acquired && !drained) this.#releaseThreadLease(pubsub, key, pendingIdle.runId);
      return drained || owns.acquired;
    }

    if (pendingIdle.cancelled) {
      // The transfer/acquisition succeeded, so the cancelled attempt is the
      // verified lease holder; the settlement hands its exact token onward,
      // fenced on the captured attempt provenance so a successor adopted
      // meanwhile — even one re-adopting the retained token — keeps its lease.
      await this.#settleCancelledIdleRun(state, pubsub, key, pendingIdle, {
        fromRunId,
        leaseHolderRunId: pendingIdle.runId,
        leaseHolderProvenance: attemptProvenance,
      });
      return true;
    }

    try {
      state.drainingIdleSignalsByThread.delete(key);
      this.#notifyThreadEvents(state);
      state.startingQueuedRunIds.add(pendingIdle.runId);
      const output = await pendingIdle.agent.stream(pendingIdle.signal, {
        ...(pendingIdle.streamOptions as any),
        ...(reserveBeforePreflight ? { _threadRunReservationOwner: true } : { _threadRunInflightIdleOwner: true }),
        runId: pendingIdle.runId,
        memory: withThreadMemory(pendingIdle.streamOptions?.memory, pendingIdle.resourceId, pendingIdle.threadId),
      });
      state.inflightIdleThreadKeysByRunId.delete(pendingIdle.runId);
      state.inflightIdleAgentIdsByRunId.delete(pendingIdle.runId);

      const registeredRecord = state.threadRunsById.get(pendingIdle.runId) ?? state.threadRunsById.get(output.runId);
      if (!registeredRecord) {
        // Duck-typed Agent overrides can return a valid output without calling
        // the native registerRun hook. There is no completion watcher in that
        // case, so clear the optimistic reservation and explicitly hand off or
        // release the lease instead of wedging every later wake on this thread.
        if (state.activeThreadRunIds.get(key) === pendingIdle.runId) {
          state.activeThreadRunIds.delete(key);
        }
        if (state.threadKeysByRunId.get(pendingIdle.runId) === key) {
          state.threadKeysByRunId.delete(pendingIdle.runId);
        }
        state.reservedAgentIdsByRunId.delete(pendingIdle.runId);
        state.reservationOwnerTokensByRunId.delete(pendingIdle.runId);
        this.#answerReservedRunInput(state, pendingIdle.runId);
        this.#resolveReservationWaiters(state, pendingIdle.runId);
        const outputWaiters = state.pendingOutputWaiters.get(pendingIdle.runId);
        if (outputWaiters) {
          state.pendingOutputWaiters.delete(pendingIdle.runId);
          for (const waiter of outputWaiters) waiter.resolve(output);
        }
        if (!(await this.#drainPendingIdleSignals(state, pubsub, key, pendingIdle.runId))) {
          this.#releaseThreadLease(pubsub, key, pendingIdle.runId);
        }
        return true;
      }

      if ((idleQueue?.length ?? 0) > 0) {
        void this.#watchThreadRunCompletion(state, pubsub, key, registeredRecord);
      }
    } catch (err) {
      const message = getErrorFromUnknown(err).message;
      // The queued run did start, so settle its identity on the failure the same
      // way the immediate-start path does: a sender retrying this logical message
      // must learn the turn failed rather than be told it was delivered. Only
      // settle the identity this run reserved.
      if (drainedIdentity && state.acceptedIdleMessagesByIdentity.get(drainedIdentity)?.runId === pendingIdle.runId) {
        state.acceptedIdleMessagesByIdentity.set(drainedIdentity, {
          runId: pendingIdle.runId,
          terminalReason: message,
        });
      }
      const leaseOwner = state.leaseOwnerTokensByRunId.get(pendingIdle.runId);
      try {
        await this.#publishTerminalAndWait(pubsub, key, {
          type: 'run-failed',
          runId: pendingIdle.runId,
          error: message,
          leaseOwner,
        });
      } catch {
        // The queued setup failure stays authoritative; cleanup must proceed
        // even when its bounded distributed terminal cannot be delivered.
      }
      pendingIdle.onRunRejected?.();
      if (reserveBeforePreflight) {
        this.#releaseReservedRun(state, pubsub, key, pendingIdle.runId, {
          cleanupPrepared: true,
          clearAbort: true,
          rejectOutputWaiters: true,
          announceAbort: false,
        });
      } else {
        state.inflightIdleThreadKeysByRunId.delete(pendingIdle.runId);
        state.inflightIdleAgentIdsByRunId.delete(pendingIdle.runId);
        this.#forgetSignalAdmissionsForRun(state, key, pendingIdle.runId);
        this.rejectUnregisteredRun(pendingIdle.runId, pubsub);
      }
      // The authenticated terminal above is the only run-failed publish.
      this.#trimRunLater(pubsub, key, pendingIdle.runId);
      // No completion watcher exists for a failed startup. Preserve pending-before-idle recovery here too.
      await this.#drainPendingSignals(state, pubsub, key, {
        agent: pendingIdle.agent,
        runId: pendingIdle.runId,
        resourceId: pendingIdle.resourceId,
        threadId: pendingIdle.threadId,
        streamOptions: pendingIdle.streamOptions ?? {},
      });
      // Hand the lease to remaining idle work; release only when none remains.
      if (!(await this.#drainPendingIdleSignals(state, pubsub, key, pendingIdle.runId))) {
        this.#releaseThreadLease(pubsub, key, pendingIdle.runId);
      }
    } finally {
      state.startingQueuedRunIds.delete(pendingIdle.runId);
    }
    return true;
  }

  #requestParkedRunReleaseElsewhere(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    { executionChanged = false }: { executionChanged?: boolean } = {},
  ): void {
    const runId = state.activeThreadRunIds.get(key);
    if (!runId) return;
    const record = state.threadRunsById.get(runId);
    // A run this runtime executes is checked here; a record a resume elsewhere took over executes there.
    if (record && record.registeredElsewhere === undefined) return;
    // A new execution of the run doesn't know about this work yet, so it's told even while it runs: its holder keeps
    // the notice for when the run parks.
    if (!executionChanged && !this.#isSuspendedRun(state, runId) && record?.lifecycle !== 'suspended') return;
    if (!state.pendingIdleSignalsByThread.get(key)?.some(entry => entry.queued)) return;
    this.#ensureThreadControlSubscription(state, pubsub, key);
    this.#publish(pubsub, key, { type: 'queued-input-waiting', runId, sourceId: this.#getSourceId() });
  }

  /** @internal Listen only to input actually admitted to this process's owning run. */
  subscribePendingSignals(runId: string, listener: PendingSignalListener, pubsub?: PubSub): () => void {
    const state = this.#getState(pubsub);
    if (!state.threadKeysByRunId.has(runId)) return () => {};
    const listeners = state.pendingSignalListenersByRunId.get(runId) ?? new Set();
    listeners.add(listener);
    state.pendingSignalListenersByRunId.set(runId, listeners);
    return () => {
      listeners.delete(listener);
      if (listeners.size === 0 && state.pendingSignalListenersByRunId.get(runId) === listeners) {
        state.pendingSignalListenersByRunId.delete(runId);
      }
    };
  }

  /**
   * `forRunId` is the run a stored signal was inserted for: an insert answers after its wait on the store, by when
   * the thread may hold another run, which must not hear of it.
   */
  #notifyPendingSignals(
    state: AgentThreadRuntimeState,
    key: string,
    signal: CreatedAgentSignal,
    forRunId?: string,
  ): void {
    const runId = state.activeThreadRunIds.get(key);
    if (
      !runId ||
      (forRunId !== undefined && runId !== forRunId) ||
      state.threadKeysByRunId.get(runId) !== key ||
      state.abortedRunIds.has(runId) ||
      state.preparedRunsById.get(runId)?.abortController.signal.aborted
    ) {
      return;
    }
    const listeners = [...(state.pendingSignalListenersByRunId.get(runId) ?? [])];
    if (listeners.length === 0) return;
    const signals = [signal.toDataPart().data];
    for (const listener of listeners) listener(signals);
  }

  /**
   * Drains queued signals for a run.
   *
   * - `scope: 'pending'` (default) returns active-run follow-up signals — each
   *   becomes its own model turn via `signalDrainStep`.
   * - `scope: 'pre-run'` returns signals queued before the run's first model
   *   request — the first LLM step folds these into that request.
   */
  drainPendingSignals(runId: string, pubsub?: PubSub, scope: 'pending' | 'pre-run' = 'pending'): CreatedAgentSignal[] {
    const state = this.#getState(pubsub);
    // Leave queued input for the completion handler to deliver in a fresh run.
    if (state.abortedRunIds.has(runId) || state.preparedRunsById.get(runId)?.abortController.signal.aborted) {
      return [];
    }
    const record = state.threadRunsById.get(runId);
    const key = record ? this.#threadKey(record.resourceId, record.threadId) : state.threadKeysByRunId.get(runId);
    if (!key) return [];
    if (state.unresolvedForwardingsByThread.has(key)) {
      // Fail-closed: in-loop and pre-run consumption never take past an
      // ambiguously published forward. The retained input stays queued for
      // explicit reconciliation instead of becoming executable input again.
      return [];
    }

    const signalsByThread = scope === 'pre-run' ? state.preRunSignalsByThread : state.pendingSignalsByThread;
    const queue = signalsByThread.get(key);
    if (!queue || queue.length === 0) {
      return [];
    }

    signalsByThread.delete(key);
    if (!state.runScopedSignalIdsByThread.has(key)) {
      this.#recordStartedSignals(state, key, queue);
      return queue;
    }
    // A run never consumes another execution's run-scoped signals.
    const ownerKey = record
      ? this.#runScopedOwnerKey(record)
      : (state.reservationOwnerTokensByRunId.get(runId) ?? runId);
    const foreign = this.#dropRunScopedSignals(state, pubsub, key, owner => owner !== ownerKey);
    const taken = foreign.size > 0 ? queue.filter(signal => !foreign.has(signal.id)) : queue;
    this.#forgetRunScopedSignals(
      state,
      key,
      taken.map(signal => signal.id),
    );
    this.#recordStartedSignals(state, key, taken);
    return taken;
  }

  #abortError(signal: AbortSignal): unknown {
    return signal.reason ?? new Error('The operation was aborted');
  }

  #awaitWithAbort<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
    if (!signal) return promise;
    if (signal.aborted) return Promise.reject(this.#abortError(signal));
    return new Promise<T>((resolve, reject) => {
      const onAbort = () => {
        signal.removeEventListener('abort', onAbort);
        reject(this.#abortError(signal));
      };
      signal.addEventListener('abort', onAbort, { once: true });
      promise.then(
        value => {
          signal.removeEventListener('abort', onAbort);
          resolve(value);
        },
        error => {
          signal.removeEventListener('abort', onAbort);
          reject(error);
        },
      );
    });
  }

  /** Bound a storage read without letting a timeout or cancellation become proof the lease is idle. */
  async #awaitLeaseRead<T>(read: () => Promise<T>, signal: AbortSignal | undefined, timeoutValue: T): Promise<T> {
    if (signal?.aborted) throw this.#abortError(signal);
    let timer: ReturnType<typeof setTimeout>;
    let onAbort: () => void;
    const timeout = new Promise<T>((resolve, reject) => {
      timer = setTimeout(() => resolve(timeoutValue), AGENT_THREAD_LEASE_RENEW_INTERVAL_MS);
      timer.unref?.();
      onAbort = () => reject(this.#abortError(signal!));
      signal?.addEventListener('abort', onAbort, { once: true });
    });
    try {
      return await Promise.race([read(), timeout]);
    } finally {
      clearTimeout(timer!);
      signal?.removeEventListener('abort', onAbort!);
    }
  }

  #waitForDelay(ms: number, signal?: AbortSignal): Promise<void> {
    if (!signal) return new Promise(resolve => setTimeout(resolve, ms));
    if (signal.aborted) return Promise.reject(this.#abortError(signal));
    return new Promise<void>((resolve, reject) => {
      const onAbort = () => {
        signal.removeEventListener('abort', onAbort);
        clearTimeout(timer);
        reject(this.#abortError(signal));
      };
      const timer = setTimeout(() => {
        signal.removeEventListener('abort', onAbort);
        resolve();
      }, ms);
      signal.addEventListener('abort', onAbort, { once: true });
    });
  }

  #waitForReservationRelease(
    state: AgentThreadRuntimeState,
    runId: string,
    signal?: AbortSignal,
    isStillWaiting?: () => boolean,
  ): Promise<void> {
    if (isStillWaiting && !isStillWaiting()) return Promise.resolve();
    if (signal?.aborted) return Promise.reject(this.#abortError(signal));
    return new Promise<void>((resolve, reject) => {
      const waiters = state.reservationWaitersByRunId.get(runId) ?? [];
      let waiter!: () => void;
      const onAbort = () => {
        signal?.removeEventListener('abort', onAbort);
        const current = state.reservationWaitersByRunId.get(runId);
        if (current) {
          const index = current.indexOf(waiter);
          if (index !== -1) current.splice(index, 1);
          if (current.length === 0) state.reservationWaitersByRunId.delete(runId);
        }
        reject(this.#abortError(signal!));
      };
      waiter = () => {
        signal?.removeEventListener('abort', onAbort);
        resolve();
      };
      signal?.addEventListener('abort', onAbort, { once: true });
      waiters.push(waiter);
      state.reservationWaitersByRunId.set(runId, waiters);
    });
  }

  /**
   * Resolves `'reserved'` when this call reserved the thread for `runId`; the
   * caller then owns the reservation. Resolves `'held'` when the thread is
   * already held under `runId` (a wake, a queued message, a follow-up or a
   * continuation reserved it for the run).
   */
  async waitForCrossAgentThreadRun(
    agent: Agent<any, any, any, any>,
    options: {
      memory?: AgentExecutionOptions<any>['memory'];
      requestContext?: RequestContext;
      runId?: string;
      abortSignal?: AbortSignal;
      /**
       * Also stop waiting once the run holding the thread parks on a prompt, and
       * wait out the lease of a parked run the TTL sweep dropped from memory.
       * Resolves `'suspended'` when it stopped because the run is parked.
       */
      untilSuspended?: boolean;
    },
    pubsub?: PubSub,
    ownsReservation?: boolean,
  ): Promise<'suspended' | 'reserved' | 'held' | undefined> {
    const { threadId, resourceId } = this.#getThreadTarget(options);
    if (!threadId) return;

    // Read-only runs never persist to the thread, so they cannot corrupt
    // message ordering and must not serialize (or reserve): structured-output's
    // `useAgent` path re-enters agent.stream() on the same thread mid-run.
    if (hasReadOnlyMemory(options)) return;

    const state = this.#getState(pubsub);
    const key = this.#threadKey(resourceId, threadId);
    while (true) {
      const activeRunId = state.activeThreadRunIds.get(key);
      const activeRecord = activeRunId ? state.threadRunsById.get(activeRunId) : undefined;
      const reservedAgentId = activeRunId ? state.reservedAgentIdsByRunId.get(activeRunId) : undefined;
      if (
        activeRunId &&
        activeRunId === (options as { runId?: string }).runId &&
        ownsReservation &&
        ((activeRecord && activeRecord.agent.id === agent.id) || (!activeRecord && reservedAgentId === agent.id))
      ) {
        return;
      }
      if (!activeRunId) {
        if (options.untilSuspended) {
          // Upstream (#27624): a parked run the sweep dropped keeps its lease until it expires, and
          // the thread stays blocked until then. Nothing announces the expiry. Fork: the lease is
          // held under an owner token, so decode it to the run id the sweep recorded.
          const owner = await this.#getLeaseProvider(this.#getPubSub(pubsub))
            .getLeaseOwner(key)
            .catch(() => undefined);
          const ownerRunId = owner ? this.#runIdFromLeaseOwner(owner) : undefined;
          if (ownerRunId && this.#isSweptLeaseOwner(state, ownerRunId)) {
            await this.#waitForRemoteRunToFinish(pubsub, key, ownerRunId, false, options.abortSignal);
            continue;
          }
        }
        // Plain calls make their own reservation with reserveRun once this wait ends.
        if (ownsReservation === undefined && options.runId) {
          this.#forgetRejectedRunError(state, options.runId);
          state.activeThreadRunIds.set(key, options.runId);
          state.threadKeysByRunId.set(options.runId, key);
          state.reservationOwnerTokensByRunId.set(options.runId, globalThis.crypto.randomUUID());
          return 'reserved';
        }
        return;
      }
      if (ownsReservation === undefined && activeRunId === options.runId) return 'held';
      if (activeRecord) {
        if (!this.#isThreadBlockingRun(state, activeRecord)) return;
        // Upstream (#27624): with `untilSuspended`, any agent's parked run ends the wait.
        if (
          (options.untilSuspended || (ownsReservation === undefined && activeRecord.agent.id === agent.id)) &&
          !this.#isActivelyRunning(activeRecord)
        )
          return 'suspended';
        if (ownsReservation !== undefined && activeRecord.agent.id === agent.id) return;
        // The output of a run whose reader left at the prompt it parked on never finishes, so parking ends this wait too.
        await Promise.race([
          this.#awaitWithAbort(
            activeRecord.output._waitUntilFinished().catch(() => {}),
            options.abortSignal,
          ),
          this.#waitForReservationRelease(state, activeRunId, options.abortSignal),
        ]);
        if (ownsReservation === undefined) {
          await this.#waitForDelay(10, options.abortSignal);
          continue;
        }
        if (
          state.activeThreadRunIds.get(key) === activeRunId &&
          state.threadRunsById.get(activeRunId) === activeRecord
        ) {
          await this.#waitForReservationRelease(state, activeRunId, options.abortSignal);
        } else {
          await this.#waitForDelay(0, options.abortSignal);
        }
        continue;
      }
      if (state.threadKeysByRunId.get(activeRunId) === key) {
        if (ownsReservation === undefined) {
          await this.#waitForDelay(10, options.abortSignal);
          continue;
        }
        await this.#waitForReservationRelease(state, activeRunId, options.abortSignal);
        continue;
      }
      if (this.#isSuspendedRun(state, activeRunId)) {
        if (options.untilSuspended) return 'suspended';
        const takeover = await this.#canTakeOverObservedRemoteParkedRun(
          state,
          pubsub,
          key,
          agent,
          activeRunId,
          options.abortSignal,
        );
        if (takeover.ok) {
          return ownsReservation === undefined ? 'suspended' : undefined;
        }
      }
      const wakeOnSameAgentPark =
        options.untilSuspended ||
        state.remoteAgentIdsByRunId.get(activeRunId) === agent.id ||
        state.remoteAgentIdsByRunId.get(activeRunId) === undefined;
      const outcome = await this.#waitForRemoteRunToFinish(
        pubsub,
        key,
        activeRunId,
        wakeOnSameAgentPark,
        options.abortSignal,
      );
      if (outcome === 'suspended' || this.#isSuspendedRun(state, activeRunId)) {
        if (options.untilSuspended) return 'suspended';
        const takeover = await this.#canTakeOverObservedRemoteParkedRun(
          state,
          pubsub,
          key,
          agent,
          activeRunId,
          options.abortSignal,
          true,
        );
        if (takeover.ok) {
          return ownsReservation === undefined ? 'suspended' : undefined;
        }
        // Not eligible for same-agent takeover (different agent or live resume claim); wait for terminal/lease end.
        await this.#waitForRemoteRunToFinish(pubsub, key, activeRunId, false, options.abortSignal);
      }
    }
  }

  /**
   * Wait while a run of another process holds the thread's lease, before a fresh start reserves the thread here: the
   * two would write the thread side by side, and messages sent here meanwhile still belong to the run that holds it.
   * A run this process knows is left to the local waits. The lease of a run that no longer executes (parked on a
   * prompt, or ended here) isn't waited for; {@link claimThreadLease} takes it over. Without a shared lease backend,
   * or when it can't answer, the start goes on.
   */
  async waitForThreadLease(
    agent: Agent<any, any, any, any>,
    options: ThreadLeaseStartOptions,
    pubsub?: PubSub,
  ): Promise<void> {
    const { threadId, resourceId } = this.#getThreadTarget(options);
    if (!threadId || hasReadOnlyMemory(options)) return;
    const { provider, isFallback } = this.#resolveLeaseProvider(pubsub);
    if (isFallback) return;
    const state = this.#getState(pubsub);
    const key = this.#threadKey(resourceId, threadId);
    for (let delay = DURABLE_THREAD_CLAIM_POLL_MS; ; delay = Math.min(delay * 2, THREAD_LEASE_WAIT_MAX_POLL_MS)) {
      const owner = await this.#readLeaseOwnerInTime(provider, key).catch(() => undefined);
      if (owner === undefined) return;
      const holder = forwardedSignalRunId(owner);
      if (
        holder === options.runId ||
        state.activeThreadRunIds.get(key) === holder ||
        state.threadRunsById.has(holder) ||
        state.threadKeysByRunId.get(holder) === key ||
        state.leaseOwners.get(holder) === owner ||
        state.storedSignals.endedRun(key)?.leaseOwner === owner ||
        (await this.#isIdleLeaseHolder(state, agent, holder, owner, options.abortSignal))
      ) {
        return;
      }
      await this.#waitForDelay(delay, options.abortSignal);
    }
  }

  /**
   * Take the thread's lease for a run that reserved the thread here and starts fresh, before it reads or writes the
   * thread. The lease of a run that no longer executes is taken over: one parked on a prompt keeps its record and
   * stays answerable, and one that ended here gives up what it still held. A run of another process that took the
   * lease since {@link waitForThreadLease} is waited for with the reservation kept. A backend that can't answer
   * doesn't stop the start: its registration asks again.
   */
  async claimThreadLease(
    agent: Agent<any, any, any, any>,
    options: ThreadLeaseStartOptions,
    pubsub?: PubSub,
  ): Promise<void> {
    const { threadId, resourceId } = this.#getThreadTarget(options);
    if (!threadId || hasReadOnlyMemory(options)) return;
    const { provider, isFallback } = this.#resolveLeaseProvider(pubsub);
    if (isFallback) return;
    const { runId } = options;
    const state = this.#getState(pubsub);
    const resolvedPubSub = this.#getPubSub(pubsub);
    const key = this.#threadKey(resourceId, threadId);
    // A wake, a follow-up or a run that took the thread from a parked one brought the lease with it.
    if (state.leaseRenewalTimers.has(runId)) return;
    // The owner a start registers under. Across processes that is the attempt's own token, so a start of the same run id
    // that loses the execution claim elsewhere can't give back this one's lease.
    const owner = reachesOtherProcesses(resolvedPubSub)
      ? this.#leaseOwnerForRun(state, runId)
      : this.#threadLeaseOwner(resolvedPubSub, runId);
    const acquire = () => this.#acquireThreadLease(resolvedPubSub, key, runId, owner);
    for (let delay = DURABLE_THREAD_CLAIM_POLL_MS; ; delay = Math.min(delay * 2, THREAD_LEASE_WAIT_MAX_POLL_MS)) {
      let lease: ThreadLeaseAcquisition;
      const endedOwners = this.#endedLeaseOwners(state, key);
      try {
        lease = await acquire();
        lease =
          (await this.#takeLeaseOfEndedRun(state, resolvedPubSub, key, owner, lease, acquire, endedOwners)) ?? lease;
        const holder = lease.owner === undefined ? undefined : forwardedSignalRunId(lease.owner);
        if (!lease.acquired && holder !== undefined && holder !== runId) {
          if (await this.#isIdleLeaseHolder(state, agent, holder, lease.owner!, options.abortSignal)) {
            lease.acquired = await provider.transferLease(key, lease.owner!, owner, AGENT_THREAD_LEASE_TTL_MS);
            if (lease.acquired && state.leaseOwners.get(holder) === lease.owner) {
              this.#stopLeaseRenewal(resolvedPubSub, holder);
            }
          }
        } else if (!lease.acquired) {
          // Another execution of this run id holds it. The execution claim decides between the two.
          return;
        }
      } catch (error) {
        if (options.abortSignal?.aborted) throw error;
        return;
      }
      if (state.activeThreadRunIds.get(key) !== runId || state.threadKeysByRunId.get(runId) !== key) {
        // An abort of the run ended its reservation, and nothing else gives back a lease taken after that.
        if (lease.acquired) this.#releaseThreadLease(pubsub, key, runId, owner);
        return;
      }
      if (lease.acquired) {
        this.#startLeaseRenewal(resolvedPubSub, key, runId, owner);
        return;
      }
      await this.#waitForDelay(delay, options.abortSignal);
    }
  }

  /**
   * Whether the run holding a thread lease no longer executes, so a run that starts on the thread takes the lease from
   * it: it is parked on a prompt, here or in another process, or it ended here and left the lease behind.
   */
  async #isIdleLeaseHolder(
    state: AgentThreadRuntimeState,
    agent: Agent<any, any, any, any>,
    holder: string,
    owner: string,
    abortSignal?: AbortSignal,
  ): Promise<boolean> {
    // On its way back to a run that is live.
    if (isHandoverLeaseOwner(owner)) return false;
    if (state.threadRunsById.has(holder)) {
      const record = state.threadRunsById.get(holder)!;
      return record.agent.id === agent.id && this.#isParkedRun(state, holder);
    }
    if (this.#isSweptLeaseOwner(state, holder)) {
      const sweptAgentId = state.sweptLeaseAgentIds.get(holder);
      return sweptAgentId === undefined || sweptAgentId === agent.id;
    }
    if (state.leaseOwners.get(holder) === owner && !state.threadKeysByRunId.has(holder)) return true;
    const suspendedWorkflows = await this.#readSuspendedRunWorkflowNames(agent, holder, abortSignal);
    if (!Array.isArray(suspendedWorkflows)) return false;
    // A resume in progress still reads suspended, with a live claim.
    const claim = await this.#readRunClaimInTime({ agent, runId: holder }, abortSignal);
    if (claim !== 'released' && claim !== 'unfenced') return false;
    // Cross-agent serialization: verify agent identity on the exact workflow row(s) that reported suspended.
    return this.#verifySuspendedWorkflowRowsOwnedByAgent(agent, holder, suspendedWorkflows, abortSignal);
  }

  /**
   * Authenticated takeover decision for an observed remote parked run, mirroring
   * `#isIdleLeaseHolder` so subscribed observers neither deadlock same-agent starts
   * nor let cross-agent starts bypass serialization.
   */
  async #canTakeOverObservedRemoteParkedRun(
    state: AgentThreadRuntimeState,
    pubsub: PubSub | undefined,
    key: string,
    agent: Agent<any, any, any, any>,
    activeRunId: string,
    abortSignal?: AbortSignal,
    observedSuspendedEvent = false,
  ): Promise<{ ok: boolean; owner?: string }> {
    if (!observedSuspendedEvent && !this.#isSuspendedRun(state, activeRunId)) return { ok: false };
    const knownRemoteAgentId = state.remoteAgentIdsByRunId.get(activeRunId);
    if (knownRemoteAgentId !== undefined && knownRemoteAgentId !== agent.id) return { ok: false };
    const { provider, isFallback } = this.#resolveLeaseProvider(pubsub);
    if (isFallback) {
      const suspendedWorkflows = await this.#readSuspendedRunWorkflowNames(agent, activeRunId, abortSignal);
      if (suspendedWorkflows === undefined) {
        return { ok: knownRemoteAgentId === agent.id };
      }
      if (!Array.isArray(suspendedWorkflows)) return { ok: false };
      const claim = await this.#readRunClaimInTime({ agent, runId: activeRunId }, abortSignal);
      if (claim !== 'released' && claim !== 'unfenced') return { ok: false };
      const owned = await this.#verifySuspendedWorkflowRowsOwnedByAgent(
        agent,
        activeRunId,
        suspendedWorkflows,
        abortSignal,
      );
      return { ok: owned };
    }
    const owner = await this.#readLeaseOwnerInTime(provider, key).catch(() => undefined);
    if (owner !== undefined) {
      if (forwardedSignalRunId(owner) !== activeRunId) return { ok: false };
      const idle = await this.#isIdleLeaseHolder(state, agent, activeRunId, owner, abortSignal);
      return idle ? { ok: true, owner } : { ok: false };
    }
    // Lease already disappeared; still verify the parked run belongs to this agent before rotating.
    const suspendedWorkflows = await this.#readSuspendedRunWorkflowNames(agent, activeRunId, abortSignal);
    if (!Array.isArray(suspendedWorkflows)) return { ok: false };
    const claim = await this.#readRunClaimInTime({ agent, runId: activeRunId }, abortSignal);
    if (claim !== 'released' && claim !== 'unfenced') return { ok: false };
    const owned = await this.#verifySuspendedWorkflowRowsOwnedByAgent(
      agent,
      activeRunId,
      suspendedWorkflows,
      abortSignal,
    );
    return owned ? { ok: true, owner: undefined } : { ok: false };
  }

  /**
   * Wait until a failed thread reservation attempt can be retried.
   *
   * `waitForCrossAgentThreadRun()` deliberately returns immediately for a
   * same-agent run, because that run is not a cross-agent execution blocker.
   * A caller that still needs an exclusive reservation must nevertheless wait
   * for the current reservation to be released. Retrying in a resolved-promise
   * loop can starve the terminal publish that performs that release, so park on
   * the reservation lifecycle instead.
   */
  async waitForThreadRunReservation(
    options: {
      runId?: string;
      memory?: AgentExecutionOptions<any>['memory'];
      requestContext?: RequestContext;
      abortSignal?: AbortSignal;
      _threadRunReservationOwner?: boolean;
    },
    pubsub?: PubSub,
    agentId?: string,
    agent?: Agent<any, any, any, any>,
  ) {
    const { threadId, resourceId } = this.#getThreadTarget(options);
    if (!threadId) return;

    // Read-only runs are outside the reservation protocol; callers should not
    // park or retry them if a thread-bound run is already active.
    if (hasReadOnlyMemory(options)) return;

    const state = this.#getState(pubsub);
    const key = this.#threadKey(resourceId, threadId);
    const control = this.#ensureThreadControlSubscription(state, pubsub, key);
    control.references++;
    try {
      const waitSignal =
        state.activeThreadRunIds.has(key) && state.activeThreadRunIds.get(key) !== options.runId
          ? options.abortSignal
          : undefined;
      await this.#awaitWithAbort(control.ready, waitSignal);
      while (true) {
        const activeRunId = state.activeThreadRunIds.get(key);
        if (!activeRunId) {
          // The caller owns the retrying `reserveRun()` operation. Reserving here
          // would make that immediate retry collide with its own run id; multiple
          // awakened callers instead race through the single atomic local reserve,
          // and losers park again on the winner's lifecycle.

          return;
        }

        // A caller that targets the active run (resumeStream, approval continuations) is a
        // continuation of that run, not a contender — never wait on ourselves.
        if (options.runId && options.runId === activeRunId) return;

        const activeRecord = state.threadRunsById.get(activeRunId);
        if (activeRecord && !this.#isThreadBlockingRun(state, activeRecord)) {
          // PF-4402: a finished run stays the active owner until its terminal
          // publishes settle, and `reserveRun()` refuses while it does. Yield a
          // macrotask so the caller's retry cannot starve that release.
          await this.#waitForDelay(0, options.abortSignal);
          return;
        }
        const requestedRunId = options.runId;
        const canRotateSuspendedOwner =
          requestedRunId !== undefined &&
          requestedRunId !== activeRunId &&
          agentId !== undefined &&
          activeRecord?.agent.id === agentId &&
          this.#isSuspendedRun(state, activeRunId) &&
          (activeRecord.lifecycle === 'suspending' ||
            activeRecord.lifecycle === 'suspended' ||
            activeRecord.output.status === 'suspended');

        if (canRotateSuspendedOwner) {
          // A suspended run remains addressable by run id for explicit resume,
          // approval, and subscribers, but it must not deadlock a fresh direct
          // Agent.stream() turn on the same agent/thread. Rotate only the active
          // thread owner; retain the old run record and thread-key binding.
          // Signal/idle admission still sees the suspended run as active until a
          // direct caller explicitly reaches this reservation path.
          const heldLease = state.leaseRenewalTimers.has(activeRunId);
          if (heldLease) {
            const transferred = await this.#transferThreadLease(pubsub, key, activeRunId, requestedRunId);
            if (!transferred) {
              await this.#waitForDelay(0, options.abortSignal);
              continue;
            }
          }

          // The lease transfer is asynchronous. Re-check ownership before
          // committing the local handoff so a concurrent resume/new run cannot
          // be overwritten by this waiter.
          if (
            state.activeThreadRunIds.get(key) !== activeRunId ||
            state.threadRunsById.get(activeRunId) !== activeRecord ||
            !this.#isSuspendedRun(state, activeRunId)
          ) {
            if (heldLease) this.#releaseThreadLease(pubsub, key, requestedRunId);
            continue;
          }

          this.#forgetRejectedRunError(state, requestedRunId);
          state.activeThreadRunIds.set(key, requestedRunId);
          if (state.activeThreadStreamIds.get(key) === activeRecord.streamId) {
            state.activeThreadStreamIds.delete(key);
          }
          state.threadKeysByRunId.set(requestedRunId, key);
          state.reservedAgentIdsByRunId.set(requestedRunId, agentId);
          state.reservationOwnerTokensByRunId.set(requestedRunId, globalThis.crypto.randomUUID());
          options._threadRunReservationOwner = true;
          // Upstream (#27545), PF-6640 sync: the new run took the thread over from the parked
          // run here, before registerRun, so registerRun's `takesLeaseFrom` never sees it.
          // Subscribers still reading the parked run's open stream (durable runs keep it open
          // across the suspension) move on to the runs queued behind it.
          this.#stopReadingDisplacedRun(state, activeRunId);
          this.#resolveReservationWaiters(state, activeRunId);
          return;
        }

        const isLocalRun = state.threadRunsById.has(activeRunId) || state.threadKeysByRunId.get(activeRunId) === key;
        if (!isLocalRun) {
          const tryRotateRemoteParked = async (observedSuspendedEvent = false): Promise<boolean> => {
            if (!agent || requestedRunId === undefined || requestedRunId === activeRunId || agentId === undefined) {
              return false;
            }
            const takeover = await this.#canTakeOverObservedRemoteParkedRun(
              state,
              pubsub,
              key,
              agent,
              activeRunId,
              options.abortSignal,
              observedSuspendedEvent,
            );
            if (!takeover.ok) return false;
            const resolvedPubSub = this.#getPubSub(pubsub);
            const { provider, isFallback } = this.#resolveLeaseProvider(resolvedPubSub);
            const newLeaseOwner = reachesOtherProcesses(resolvedPubSub)
              ? this.#leaseOwnerForRun(state, requestedRunId)
              : this.#threadLeaseOwner(resolvedPubSub, requestedRunId);
            let acquiredLease = false;
            if (!isFallback) {
              acquiredLease =
                takeover.owner !== undefined
                  ? await provider
                      .transferLease(key, takeover.owner, newLeaseOwner, AGENT_THREAD_LEASE_TTL_MS)
                      .catch(() => false)
                  : (
                      await provider
                        .acquireLease(key, newLeaseOwner, AGENT_THREAD_LEASE_TTL_MS)
                        .catch(() => ({ acquired: false }))
                    ).acquired;
              if (!acquiredLease) {
                await this.#waitForDelay(0, options.abortSignal);
                return false;
              }
              this.#startLeaseRenewal(resolvedPubSub, key, requestedRunId, newLeaseOwner);
            }
            if (
              state.activeThreadRunIds.get(key) !== activeRunId ||
              state.threadRunsById.has(activeRunId) ||
              state.threadKeysByRunId.get(activeRunId) === key
            ) {
              if (acquiredLease) this.#releaseThreadLease(pubsub, key, requestedRunId, newLeaseOwner);
              return false;
            }
            this.#forgetRejectedRunError(state, requestedRunId);
            state.activeThreadRunIds.set(key, requestedRunId);
            state.activeThreadStreamIds.delete(key);
            const retiredRemote = state.remoteStreamIdentityByThread.get(key);
            if (retiredRemote?.runId === activeRunId) {
              state.storedSignals.forgetRunScopedOwner(key, this.#runScopedOwnerKey(retiredRemote));
              state.remoteStreamIdentityByThread.delete(key);
            }
            state.threadKeysByRunId.set(requestedRunId, key);
            state.reservedAgentIdsByRunId.set(requestedRunId, agentId);
            state.reservationOwnerTokensByRunId.set(requestedRunId, globalThis.crypto.randomUUID());
            options._threadRunReservationOwner = true;
            this.#resolveReservationWaiters(state, activeRunId);
            return true;
          };
          if (this.#isSuspendedRun(state, activeRunId) && (await tryRotateRemoteParked(false))) {
            return;
          }
          const watchForSameAgentPark =
            Boolean(agent && agentId) &&
            (state.remoteAgentIdsByRunId.get(activeRunId) === agentId ||
              state.remoteAgentIdsByRunId.get(activeRunId) === undefined);
          const remoteOutcome = await this.#waitForRemoteRunToFinish(
            pubsub,
            key,
            activeRunId,
            watchForSameAgentPark,
            options.abortSignal,
          );
          if (remoteOutcome === 'suspended' || this.#isSuspendedRun(state, activeRunId)) {
            if (await tryRotateRemoteParked(remoteOutcome === 'suspended')) return;
            await this.#waitForRemoteRunToFinish(pubsub, key, activeRunId, false, options.abortSignal);
          }
          continue;
        }

        await this.#waitForReservationRelease(
          state,
          activeRunId,
          options.abortSignal,
          () => state.activeThreadRunIds.get(key) === activeRunId,
        );
      }
    } finally {
      control.references--;
      this.#releaseUnusedThreadControlSubscription(state, key);
    }
  }

  /**
   * Releases a thread reservation made by `waitForCrossAgentThreadRun` when the
   * run fails before reaching `registerRun`. No-op once the run has registered
   * (registration owns cleanup from then on) or if the reservation was already
   * replaced. A lease the run took meanwhile goes to the queued work the thread
   * starts next, or is released.
   */
  releaseThreadRunReservation(
    runId: string,
    pubsub?: PubSub,
    failedRun?: Pick<AgentThreadRunRecord<any>, 'agent' | 'streamOptions'>,
    expectedAbortSignal?: AbortSignal,
  ) {
    const state = this.#getState(pubsub);
    // Queued startups have their own catch path, which must restore input before draining anything else.
    if (state.threadRunsById.has(runId) || state.startingQueuedRunIds.has(runId)) return;
    const preparedRun = state.preparedRunsById.get(runId);
    const expectedPreparedRun = expectedAbortSignal
      ? this.#preparedRunsByAbortSignal.get(expectedAbortSignal)
      : undefined;
    if (expectedAbortSignal && preparedRun !== expectedPreparedRun) {
      if (expectedPreparedRun) this.#cleanupPreparedRun(state, runId, false, expectedPreparedRun);
      return;
    }
    const key = state.threadKeysByRunId.get(runId) ?? preparedRun?.threadKey;
    if (!key) {
      this.#cleanupPreparedRun(state, runId, false, expectedPreparedRun);
      return;
    }
    let deferredToPreparationWrite = false;
    try {
      const inFlightWrite = state.preparationWritesByRunId.get(runId);
      if (inFlightWrite?.key === key && inFlightWrite.pending > 0) {
        inFlightWrite.aborted = true;
        deferredToPreparationWrite = true;
        return;
      }
      state.threadKeysByRunId.delete(runId);
      state.reservedAgentIdsByRunId.delete(runId);
      state.reservationOwnerTokensByRunId.delete(runId);
      if (state.preparationWritesByRunId.get(runId)?.key === key) {
        state.preparationWritesByRunId.delete(runId);
      }
      const activeRunId = state.activeThreadRunIds.get(key);
      const wasAborted =
        state.abortedRunIds.has(runId) || state.preparedRunsById.get(runId)?.abortController.signal.aborted;
      if (wasAborted) this.#abortPreparationAttempts(state, runId, key);
      if (activeRunId !== runId && (activeRunId || !wasAborted)) return;
      state.activeThreadRunIds.delete(key);
      this.#resolveReservationWaiters(state, runId);
      const target = failedRun ? this.#getThreadTarget(failedRun.streamOptions) : undefined;
      if (wasAborted && failedRun && target?.threadId) {
        // Failed preparation never registers a completion watcher. Recover pending input before idle work.
        this.#cleanupPreparedRun(state, runId, false, expectedPreparedRun);
        this.#startDrainingPendingSignals(state, pubsub, key, {
          ...failedRun,
          threadId: target.threadId,
          resourceId: target.resourceId,
          runId,
        });
      } else if (state.leaseRenewalTimers.has(runId)) {
        void this.#drainPendingIdleSignals(state, pubsub, key, runId).then(
          started => {
            if (!started) this.#releaseThreadLease(pubsub, key, runId);
          },
          () => {},
        );
      } else {
        void this.#drainPendingIdleSignals(state, pubsub, key).catch(() => {});
      }
    } finally {
      if (!deferredToPreparationWrite) {
        this.#cleanupPreparedRun(state, runId, false, expectedPreparedRun);
        this.#releaseUnusedThreadControlSubscription(state, key);
      }
    }
  }

  async #waitForRemoteRunToFinish(
    pubsub: PubSub | undefined,
    key: string,
    runId: string,
    untilSuspended = false,
    abortSignal?: AbortSignal,
  ): Promise<'ended' | 'suspended'> {
    if (abortSignal?.aborted) throw this.#abortError(abortSignal);
    const resolvedPubSub = this.#getPubSub(pubsub);
    const state = this.#getState(resolvedPubSub);
    const { provider, isFallback } = this.#resolveLeaseProvider(resolvedPubSub);
    const topic = this.#threadTopic(key);
    const expectedStreamId =
      state.activeThreadRunIds.get(key) === runId ? state.activeThreadStreamIds.get(key) : undefined;
    const remoteIdentity = state.remoteStreamIdentityByThread.get(key);
    const expectedLeaseOwner =
      expectedStreamId && remoteIdentity?.streamId === expectedStreamId ? remoteIdentity.leaseOwner : undefined;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let subscribed = false;
    let settled = false;
    let aborted = false;
    // Another subscription records the park in `suspendedRunIds`, and a backend need not
    // run it before this one, so report a park seen here directly.
    let outcome: 'ended' | 'suspended' = 'ended';
    let resolveWait!: () => void;
    const wait = new Promise<void>(resolve => {
      resolveWait = resolve;
    });
    const clearRemoteActive = (streamId?: string) => {
      const activeStreamId = state.activeThreadStreamIds.get(key);
      if (state.activeThreadRunIds.get(key) !== runId || (streamId && activeStreamId !== streamId)) {
        return;
      }
      state.activeThreadRunIds.delete(key);
      state.activeThreadStreamIds.delete(key);
      const retiredRemote = state.remoteStreamIdentityByThread.get(key);
      if (retiredRemote && retiredRemote.streamId === activeStreamId) {
        state.storedSignals.forgetRunScopedOwner(key, this.#runScopedOwnerKey(retiredRemote));
        state.remoteStreamIdentityByThread.delete(key);
      }
      if (state.remoteThreadKeysByRunId.get(runId) === key) {
        state.remoteThreadKeysByRunId.delete(runId);
        state.remoteAgentIdsByRunId.delete(runId);
        state.storedSignals.forgetRemoteRun(runId);
        state.unobservedRemoteRunIds.delete(runId);
      }
    };
    const finish = () => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      resolveWait();
    };
    const onAbort = () => {
      aborted = true;
      finish();
    };
    abortSignal?.addEventListener('abort', onAbort, { once: true });
    const checkLease = async () => {
      if (settled) return;
      if (isFallback) return;
      const owner = await provider.getLeaseOwner(key).catch(() => undefined);
      if (settled) return;
      if (!owner || threadLeaseRunId(owner) !== runId || isRetakeLeaseOwner(owner)) {
        clearRemoteActive();
        finish();
        return;
      }
      timer = setTimeout(() => void checkLease(), AGENT_THREAD_LEASE_TTL_MS);
    };
    const onEvent: EventCallback = async (event, ack) => {
      const data = event.data as AgentThreadStreamRuntimeEvent | undefined;
      const terminalCandidate =
        data?.type === 'run-completed' ||
        data?.type === 'run-aborted' ||
        data?.type === 'run-failed' ||
        data?.type === 'run-discarded';
      const exactStream =
        terminalCandidate &&
        data.runId === runId &&
        expectedStreamId !== undefined &&
        data.streamId === expectedStreamId;
      const exactOwner = exactStream && expectedLeaseOwner !== undefined && data.leaseOwner === expectedLeaseOwner;
      // A discard retracts the exact registration this waiter follows, and the
      // rolled-back owner never publishes a lifecycle terminal for that stream,
      // so stream identity alone authenticates it.
      const isTerminal =
        terminalCandidate &&
        data.runId === runId &&
        (isFallback || exactOwner || (data.type === 'run-discarded' && exactStream));
      // Acknowledge every delivered event, not just the terminal one — this is a
      // private fan-out subscription, so anything left unacked stays pending on
      // the backend. The terminal ack completes before the waiter resolves so
      // the subsequent unsubscribe cannot race it.
      // A failing ack must never strand the waiter: the backend's ack deadline
      // will redeliver or expire the entry, but this run is still finished.
      try {
        await ack?.();
      } catch {
        // Ack expiry/redelivery is handled by the backend.
      }
      if (isTerminal) {
        clearRemoteActive(data.streamId);
        finish();
      } else if (untilSuspended && data?.type === 'run-suspended' && data.runId === runId) {
        outcome = 'suspended';
        finish();
      }
    };

    let unsubscribePending = false;
    const triggerUnsubscribe = () => {
      if (!subscribed || unsubscribePending) return;
      unsubscribePending = true;
      return resolvedPubSub.unsubscribe(topic, onEvent).catch(() => {});
    };

    try {
      const subscribePromise = resolvedPubSub.subscribe(topic, onEvent).then(() => {
        subscribed = true;
        // If the wait already settled (aborted or ended) while subscribe() was pending,
        // tear down the late subscription immediately so it does not leak.
        if (settled) {
          void triggerUnsubscribe();
        }
      });
      await Promise.race([subscribePromise, wait]);
      if (aborted) {
        void subscribePromise.catch(() => {});
      } else {
        // It may have parked before this subscription could see it.
        if (untilSuspended && this.#isSuspendedRun(this.#getState(resolvedPubSub), runId)) {
          outcome = 'suspended';
          finish();
        }
        if (!isFallback) timer = setTimeout(() => void checkLease(), AGENT_THREAD_LEASE_TTL_MS);
        await wait;
      }
    } catch {
      finish();
      await wait;
    } finally {
      abortSignal?.removeEventListener('abort', onAbort);
      if (timer) clearTimeout(timer);
      if (subscribed) {
        if (aborted) void triggerUnsubscribe();
        else await triggerUnsubscribe();
      }
    }
    if (aborted) throw this.#abortError(abortSignal!);
    return outcome;
  }

  async #loadThreadHistory(agent: Agent<any, any, any, any>, options: AgentSubscribeToThreadOptions) {
    const memory = await agent.getMemory({ requestContext: options.requestContext });
    if (!memory) return { messages: [], hasMore: false };
    // The controller subscribes as soon as it creates a thread, before memory
    // may hold it; a thread that doesn't exist yet has no history.
    if (!(await memory.getThreadById({ threadId: options.threadId }))) return { messages: [], hasMore: false };
    const perPage =
      typeof options.withInitialHistory === 'object' && options.withInitialHistory.perPage !== undefined
        ? options.withInitialHistory.perPage
        : DEFAULT_INITIAL_HISTORY_PER_PAGE;
    const result = await memory.recall({
      threadId: options.threadId,
      resourceId: options.resourceId,
      perPage,
      page: 0,
      orderBy: { field: 'createdAt', direction: 'DESC' },
      hideSignals: options.hideSignals,
    });
    // DESC selects the newest page; implementations differ in the order they
    // return it (Memory sorts chronologically, storage-backed mocks keep DESC).
    const messages = [...result.messages].sort(
      (a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime(),
    );
    return { messages, hasMore: result.hasMore };
  }

  /**
   * Rebuilds the `tool-call-approval` prompts of runs that died while waiting
   * on the user (restart, lost lease). The broadcast backlog of such a run is
   * rejected because its lease owner can no longer be proven live, so the
   * prompt is rebuilt from the `pendingToolApprovals` entry the tool-call step
   * persisted, and only when the agent's own suspended-run discovery confirms
   * that exact run is suspended in storage on that approval. Runs this runtime
   * still holds replay their own prompt; any failure to verify rebuilds
   * nothing (PF-4402 user decision).
   */
  async #restoreStoredPendingApprovals(
    agent: Agent<any, any, any, any>,
    options: AgentSubscribeToThreadOptions,
    messages: MastraDBMessage[],
    state: AgentThreadRuntimeState,
  ): Promise<ReturnType<typeof toolCallApprovalChunkFromStored>[]> {
    const stored = collectStoredPendingToolApprovals(messages).filter(
      approval => !state.threadRunsById.has(approval.runId),
    );
    if (stored.length === 0 || typeof agent.listSuspendedRuns !== 'function') return [];
    let verified: Set<string>;
    try {
      const { runs } = await agent.listSuspendedRuns({
        threadId: options.threadId,
        resourceId: options.resourceId,
        requestContext: options.requestContext,
      });
      verified = new Set(
        runs.flatMap(run =>
          run.status === 'suspended' && run.threadId === options.threadId && run.resourceId === options.resourceId
            ? run.toolCalls
                .filter(toolCall => toolCall.requiresApproval)
                .map(toolCall => `${run.runId}\u0000${toolCall.toolCallId}`)
            : [],
        ),
      );
    } catch {
      return [];
    }
    const seen = new Set<string>();
    return stored
      .filter(approval => {
        const key = `${approval.runId}\u0000${approval.toolCallId}`;
        if (!verified.has(key) || seen.has(key)) return false;
        seen.add(key);
        return true;
      })
      .map(toolCallApprovalChunkFromStored);
  }

  async subscribeToThread<OUTPUT = unknown>(
    agent: Agent<any, any, any, any>,
    options: AgentSubscribeToThreadOptions,
    pubsub?: PubSub,
  ): Promise<AgentThreadSubscription<OUTPUT, boolean, boolean>> {
    const resolvedPubSub = this.#getPubSub(pubsub);
    const { provider: leaseProvider, isFallback: hasFallbackLeaseProvider } =
      this.#resolveLeaseProvider(resolvedPubSub);
    const state = this.#getState(resolvedPubSub);
    const key = this.#threadKey(options.resourceId, options.threadId);
    const topic = this.#threadTopic(key);
    const seenStreamIds = new Set<string>();
    const highestLocalStreamSeqByRunId = new Map<string, number>();
    const pendingRuns: AgentThreadRunRecord<any>[] = [];
    /** Outcomes to yield, a failed one after the error part its run ended with when the run itself won't replay. */
    const statuses: Array<{ chunk: ThreadRunStatusChunk; streamId: string; failure?: unknown }> = [];
    /** The error part a failed run ended with, kept to say why with its outcome unless the run replayed it. */
    const failurePartsByStreamId = new Map<string, unknown>();
    /** Runs whose own replay yielded their error part. */
    const failureYieldedStreamIds = new Set<string>();
    const settledRunIds = new Map<string, string>();
    const reportedSuspensions = new Set<string>();
    const reportedInterruptions = new Set<string>();
    const presentations: Array<UserMessagePendingChunk | UserMessageCancelledChunk> = [];
    const presentedSignalIds = new Set<string>();
    const settledSignalIds = new Set<string>();
    const waiters: Array<() => void> = [];
    const drainedOutputs = new WeakSet<object>();
    const enqueuedOutputs = new WeakSet<object>();
    const streamDrainedOutputs = new WeakSet<object>();
    const terminalOutputs = new WeakSet<object>();
    const outputsByStreamId = new Map<string, MastraModelOutput<unknown>>();
    const outputDrainWaiters = new Map<object, Set<{ resolve: () => void; reject: (error: Error) => void }>>();
    const streamDrainWaiters = new Map<object, Set<{ resolve: () => void; reject: (error: Error) => void }>>();
    const remoteRuns = new Map<
      string,
      {
        parts: unknown[];
        waiters: Array<() => void>;
        finishWaiters: Array<() => void>;
        done: boolean;
        stream: ReadableStream<unknown>;
        closed: boolean;
      }
    >();
    // Remote terminals can be redelivered out of order. Retain bounded stream
    // tombstones so late registration/part events cannot resurrect a completed
    // segment or overwrite a newer same-run stream's active identity.
    const terminalRemoteStreamIds = new Set<string>();
    // Suspended runs legitimately reuse their public run id across resume
    // segments. Retain a bounded recent identity window; exact lease-owner and
    // active-stream checks independently reject older delayed events.
    const resumableTerminalStreamIdsByRunId = new Map<string, Set<string>>();
    let done = false;

    const rememberTerminalRemoteStream = (streamId: string) => {
      terminalRemoteStreamIds.delete(streamId);
      terminalRemoteStreamIds.add(streamId);
      while (terminalRemoteStreamIds.size > MAX_ABORTED_RUN_TOMBSTONES) {
        const oldest = terminalRemoteStreamIds.values().next().value;
        if (oldest === undefined) break;
        terminalRemoteStreamIds.delete(oldest);
      }
    };

    const wake = () => {
      while (waiters.length) waiters.shift()?.();
    };

    const settleOutputDrainIfReady = (output: MastraModelOutput<unknown>) => {
      if (!streamDrainedOutputs.has(output) || !terminalOutputs.has(output)) return;
      drainedOutputs.add(output);
      const pending = outputDrainWaiters.get(output);
      outputDrainWaiters.delete(output);
      for (const waiter of pending ?? []) waiter.resolve();
    };

    const markOutputStreamDrained = (output: MastraModelOutput<unknown>) => {
      streamDrainedOutputs.add(output);
      const pending = streamDrainWaiters.get(output);
      streamDrainWaiters.delete(output);
      for (const waiter of pending ?? []) waiter.resolve();
      settleOutputDrainIfReady(output);
    };

    const removeTrackedOutput = (streamId: string, output: MastraModelOutput<unknown>) => {
      if (outputsByStreamId.get(streamId) === output) outputsByStreamId.delete(streamId);
    };

    const markRunTerminalDelivered = (streamId: string) => {
      const output = outputsByStreamId.get(streamId);
      outputsByStreamId.delete(streamId);
      if (!output) return;
      terminalOutputs.add(output);
      settleOutputDrainIfReady(output);
    };

    const forgetAcceptedOwner = (streamId: string) => {
      acceptedLeaseOwnersByStreamId.delete(streamId);
      acceptedStreamSeqByStreamId.delete(streamId);
      const retiredRemote = state.remoteStreamIdentityByThread.get(key);
      if (retiredRemote && retiredRemote.streamId === streamId) {
        state.storedSignals.forgetRunScopedOwner(key, this.#runScopedOwnerKey(retiredRemote));
        state.remoteStreamIdentityByThread.delete(key);
      }
    };

    const rejectOutputDrain = (output: MastraModelOutput<unknown>, error: Error) => {
      const pending = outputDrainWaiters.get(output);
      outputDrainWaiters.delete(output);
      for (const waiter of pending ?? []) waiter.reject(error);
    };

    const rejectStreamDrain = (output: MastraModelOutput<unknown>, error: Error) => {
      const pending = streamDrainWaiters.get(output);
      streamDrainWaiters.delete(output);
      for (const waiter of pending ?? []) waiter.reject(error);
    };

    const waitForStreamDrain = (output: MastraModelOutput<unknown>): Promise<void> => {
      if (streamDrainedOutputs.has(output)) return Promise.resolve();
      if (done) {
        return Promise.reject(
          new AgentThreadOutputDrainError(
            'subscription-closed',
            'Thread subscription closed before output stream drain completed',
          ),
        );
      }
      const pending = streamDrainWaiters.get(output) ?? new Set();
      let waiter!: { resolve: () => void; reject: (error: Error) => void };
      const drained = new Promise<void>((resolve, reject) => {
        waiter = { resolve, reject };
      });
      pending.add(waiter);
      streamDrainWaiters.set(output, pending);
      return drained.finally(() => {
        pending.delete(waiter);
        if (pending.size === 0) streamDrainWaiters.delete(output);
      });
    };

    const rejectAfterEnqueuedStreamDrain = async (
      output: MastraModelOutput<unknown>,
      error: unknown,
      waitForDrain = true,
    ): Promise<never> => {
      // A PubSub can invoke this subscription and then reject later in the same
      // publish. Once enqueued, the segment is observable regardless of the
      // publication promise's outcome. Do not let its failure reach Session
      // until every buffered part has crossed the subscription generator; turn
      // teardown can then close all tools that actually started, with no later
      // tool_start appearing after the failure terminal.
      if (waitForDrain && enqueuedOutputs.has(output) && !streamDrainedOutputs.has(output)) {
        try {
          await waitForStreamDrain(output);
        } catch {
          // Explicit subscription teardown stops the generator and is therefore
          // also a safe boundary after which this segment cannot emit more parts.
        }
      }
      for (const [streamId, trackedOutput] of outputsByStreamId) {
        if (trackedOutput === output) removeTrackedOutput(streamId, output);
      }
      throw error;
    };

    const waitForOutputDrain = (output: MastraModelOutput<unknown>): Promise<void> | undefined => {
      const registration = this.#threadOutputRegistrations.get(output);
      const record = this.#getState(resolvedPubSub).threadRunsById.get(output.runId);
      // Duck-typed Agent overrides may return an output without registering it
      // with the thread runtime. There is no subscription segment to drain in
      // that case, so preserve their existing direct completion contract.
      if (!registration) return undefined;
      // Parked-abort receipt bound to this exact output generation. Consult it
      // BEFORE the drained-output shortcut: a retired parked output can be
      // fully drained (its suspension settled) while its authenticated
      // run-aborted publication is still pending, and the shortcut would
      // otherwise hide that newly pending receipt behind a success.
      const parkedAbortDelivery = this.#threadOutputParkedAbortDeliveries.get(output);
      if (drainedOutputs.has(output)) {
        if (!parkedAbortDelivery) return Promise.resolve();
        return parkedAbortDelivery.then(
          () => undefined,
          error => rejectAfterEnqueuedStreamDrain(output, error, false),
        );
      }
      if (done) {
        return Promise.reject(
          new AgentThreadOutputDrainError(
            'subscription-closed',
            'Thread subscription closed before output drain completed',
          ),
        );
      }
      const pending = outputDrainWaiters.get(output) ?? new Set();
      let waiter!: { resolve: () => void; reject: (error: Error) => void };
      const drained = new Promise<void>((resolve, reject) => {
        waiter = { resolve, reject };
      });
      // Unsubscribe can reject this waiter while registration or the terminal
      // fence below is still pending, before `waitWithTimeout` observes it. The
      // returned chain still sees the rejection; this only keeps the early one
      // from surfacing as an unhandled rejection.
      void drained.catch(() => {});
      pending.add(waiter);
      outputDrainWaiters.set(output, pending);
      return registration
        .then(
          async () => {
            // Abort delivery may be installed after this waiter is created.
            // Resolve the terminal promise after registration settles instead
            // of snapshotting it before abortRun can attach the exact fence.
            // The parked-abort receipt outranks the run-id record: after a
            // same-run successor replaced the record, only the output-scoped
            // receipt still names THIS output's publication.
            const terminal = this.#threadOutputTerminals.get(output);
            const exactReceipt = this.#threadOutputParkedAbortDeliveries.get(output);
            const exactTerminal = exactReceipt ?? record?.abortDelivery ?? terminal;
            if (exactTerminal) {
              try {
                await exactTerminal;
              } catch (error) {
                // A failed abort fence is itself the fail-closed boundary: the
                // broadcaster stopped accepting post-abort chunks synchronously.
                // Waiting for a source that may ignore abort would hide this
                // delivery failure until teardown.
                await rejectAfterEnqueuedStreamDrain(
                  output,
                  error,
                  exactReceipt === undefined && record?.abortDelivery === undefined,
                );
              }
            }
            try {
              await waitWithTimeout(
                drained,
                TERMINAL_DELIVERY_TIMEOUT_MS,
                () =>
                  new AgentThreadOutputDrainError(
                    'terminal-delivery-timeout',
                    `Thread subscription did not observe terminal delivery for agent run ${output.runId}`,
                  ),
              );
            } catch (error) {
              await rejectAfterEnqueuedStreamDrain(output, error);
            }
          },
          error => rejectAfterEnqueuedStreamDrain(output, error),
        )
        .catch(error => {
          pending.delete(waiter);
          if (pending.size === 0) outputDrainWaiters.delete(output);
          throw error;
        });
    };

    const activeRunId = () => {
      const runId = state.activeThreadRunIds.get(key);
      if (!runId) return null;
      const record = state.threadRunsById.get(runId);
      // No record yet means either a remote run (record never lives locally) or a local run
      // that sendSignal has reserved but has not yet registered via registerRun. Both are
      // in flight from the subscriber's perspective; treat them as active.
      if (!record) return runId;
      return this.#isThreadBlockingRun(state, record) ? runId : null;
    };

    const enqueueStatus = (runId: string, streamId: string, status: ThreadRunStatusChunk['payload']['status']) => {
      // The failure goes with this outcome or not at all: nothing keeps it past here.
      const failure = status === 'failed' ? failurePartsByStreamId.get(streamId) : undefined;
      failurePartsByStreamId.delete(streamId);
      if (supersededStreamIds.has(streamId) || isAnsweredHalf(runId, streamId) || settledRunIds.has(runId)) {
        failureYieldedStreamIds.delete(streamId);
        return;
      }
      if (status === 'suspended') {
        if (reportedSuspensions.has(streamId)) return;
        reportedSuspensions.add(streamId);
      } else if (status === 'interrupted') {
        if (reportedInterruptions.has(streamId)) return;
        reportedInterruptions.add(streamId);
      } else {
        settledRunIds.set(runId, streamId);
      }
      if (!options.withRunStatus) return;
      statuses.push({
        streamId,
        chunk: { type: 'thread-run-status', runId, from: ChunkFrom.AGENT, payload: { status } },
        ...(failure ? { failure: { ...(failure as object), runId } } : {}),
      });
      wake();
    };

    const enqueuePresentation = (chunk: UserMessagePendingChunk | UserMessageCancelledChunk) => {
      const id = chunk.data.id;
      if (chunk.type === 'data-user-message-cancelled') {
        if (settledSignalIds.has(id)) return;
        settledSignalIds.add(id);
      } else {
        if (settledSignalIds.has(id) || presentedSignalIds.has(id)) return;
        presentedSignalIds.add(id);
      }
      presentations.push(chunk);
      wake();
    };

    const enqueueRun = (record: AgentThreadRunRecord<any>) => {
      if (done || seenStreamIds.has(record.streamId)) return;
      seenStreamIds.add(record.streamId);
      enqueuedOutputs.add(record.output);
      outputsByStreamId.set(record.streamId, record.output);
      // The per-run correlation queue exists even when no caller uses the
      // internal output-drain waiter. A rejected terminal has no delivery event
      // that could shift this output, so observe the runtime's terminal promise
      // and remove this exact object on failure.
      queueMicrotask(() => {
        const terminal = this.#threadOutputTerminals.get(record.output);
        void terminal?.catch(() => removeTrackedOutput(record.streamId, record.output));
      });
      pendingRuns.push(record);
      wake();
    };

    const createRemoteRun = (
      runId: string,
      streamId: string,
      streamSeq: number,
      leaseOwner: string,
    ): AgentThreadRunRecord<any> => {
      const remoteRun = {
        parts: [] as unknown[],
        waiters: [] as Array<() => void>,
        finishWaiters: [] as Array<() => void>,
        done: false,
        // SAFETY: placeholder until the ReadableStream constructed below is
        // assigned immediately after; readers only reach the stream after a
        // `parts`/`waiters` drain, so the undefined gap is never observed.
        stream: undefined as unknown as ReadableStream<unknown>,
        closed: false,
      };
      remoteRun.stream = new ReadableStream({
        pull(controller) {
          const drain = () => {
            if (remoteRun.closed) return;
            while (remoteRun.parts.length > 0) {
              controller.enqueue(remoteRun.parts.shift());
            }
            if (remoteRun.done) {
              remoteRun.closed = true;
              try {
                controller.close();
              } catch {
                // A second close after the consumer already closed the stream
                // is the expected terminal state, not an error to surface.
              }
            }
          };
          drain();
          if (!remoteRun.done && !remoteRun.closed) {
            remoteRun.waiters.push(drain);
          }
        },
        cancel() {
          remoteRun.done = true;
          remoteRun.closed = true;
          remoteRun.waiters.length = 0;
          while (remoteRun.finishWaiters.length) remoteRun.finishWaiters.shift()?.();
        },
      });
      remoteRuns.set(streamId, remoteRun);
      return {
        agent,
        output: {
          runId,
          status: 'running',
          fullStream: remoteRun.stream,
          _waitUntilFinished: async () => {
            if (remoteRun.done) return;
            await new Promise<void>(resolve => remoteRun.finishWaiters.push(resolve));
          },
        } as MastraModelOutput<any>,
        runId,
        streamId,
        streamSeq,
        lifecycle: 'running',
        threadId: options.threadId,
        resourceId: options.resourceId,
        streamOptions: {},
        leaseOwner,
      };
    };

    const localStreamIds = new Set<string>();
    // Authentication is established once at registration (or late-subscriber
    // bootstrap) and retained through terminal delivery. This survives local
    // record/lease cleanup without trusting forgeable event source ids.
    const acceptedLeaseOwnersByStreamId = new Map<string, string>();
    const acceptedStreamSeqByStreamId = new Map<string, number>();
    const eagerAbortListenersByStreamId = new Map<string, () => void>();
    const replayedStreamIds = new Set<string>();
    /** Ended streams, and per open or parked remote stream which tool calls a reader shows; both bounded. */
    const remoteStreams = new RemoteStreamFilters();
    /** Record that `streamId` ended (completed, aborted, failed, discarded) or that a tripwire part closed it. */
    const endStream = (streamId: string) => remoteStreams.end(streamId);
    // Replayed runs whose origin no longer holds the thread lease (the run is
    // terminal or its process died). Their parts are buffered instead of being
    // yielded live: a retained backend replays every run's chunks to a fresh
    // subscriber, but a run that failed mid-stream never persisted a message,
    // so replaying it would surface a phantom partial message that hydrated
    // history can never reconcile. The run is only released to the subscriber
    // once its terminal control event proves it finished cleanly; failed,
    // aborted, or never-terminated (process crash) runs are dropped.
    //
    // PF-3375 UPSTREAM SYNC — RECORDED GAP, NOT AN OVERSIGHT. Upstream (#21223)
    // populated this map at two admission sites: a `run-registered` with no live
    // owner, and a `stream-part` arriving before any registration. This fork
    // authenticates remote admission against the segment's exact lease owner
    // instead, so both of those sites `return` (see the `run-registered` and
    // `stream-part` handlers below) and this map is currently never written —
    // the flush/discard wiring on the terminal handlers is retained but
    // unreachable. That is deliberate: `agent-signals.test.ts` ("uses lease
    // ownership as the authority for remote active thread state") pins the drop
    // for an unsigned registration AND for one signed by a non-lease-holder, and
    // relaxing either would let any topic publisher project a forged segment.
    // How such a run ended is still reported to `withRunStatus` subscribers
    // (see `isReplayedOutcome`); its output is not replayed.
    // Re-enabling upstream's phantom-replay protection is a product decision that
    // must (a) defer ONLY when `getLeaseOwner(key)` is `undefined` — an empty key
    // grants no authority to anyone, so buffering costs nothing, whereas a key
    // held by a DIFFERENT owner must keep failing closed — and (b) come with
    // signed fixtures: `thread-stream-test-utils.ts` emits unsigned events with
    // raw-run-id owners, which this fork drops before deferral is ever reached.
    const deferredRunsByStreamId = new Map<string, AgentThreadRunRecord<any>>();
    // Earlier segments of a run retired by a newer live segment or a later
    // recovery generation (the original process died or lost the run and
    // recovery took over). Redeliveries for them are ignored.
    const supersededStreamIds = new Set<string>();
    const remoteRunLeaseTimers = new Map<string, ReturnType<typeof setTimeout>>();
    const remoteRunLeaseWatchTokens = new Map<string, symbol>();
    const remoteRunSuspensionPrompts = new Set<string>();
    let currentReader: ReadableStreamDefaultReader<any> | null = null;
    let activeReaderRunId: string | null = null;
    let activeReaderStreamId: string | null = null;
    let currentRunRequestContext: RequestContext | undefined;
    // Abort finalization is owned by the fork's authoritative abort terminal
    // (`abortTerminalPending` / `pendingAuthoritativeAbortPart`), which carries
    // the origin's abort part instead of synthesizing one on reader cancel.
    let abortTerminalPending = false;
    const activeToolCallIdsByRunId = new Map<string, Set<string>>();
    let abortDrainTimer: ReturnType<typeof setTimeout> | undefined;
    // Upstream (#27632), adapted to the fork's authoritative abort terminal (no reader-cancel flag):
    /** Runs whose suspension or approval prompt this subscriber yielded. */
    const parkedPromptRunIds = new Set<string>();
    /** Parked runs aborted after their stream ended here, awaiting a synthetic abort. */
    const parkedPromptAbortRunIds: string[] = [];
    // Queued streams of a run aborted before this subscriber read them.
    const abortedPendingStreamIds = new Set<string>();
    // Fork (PF-6640 sync): the reason a `run-aborting` fence gave, for the synthetic abort it ends with.
    const abortReasonsByStreamId = new Map<string, string>();

    /** Owner agents of remote runs registered here, kept for runs whose lease check deferred them. */
    const remoteAgentIdsByRegisteredRunId = new Map<string, string>();
    /** Remote runs registered here whose latest registration said they keep their signals in storage. */
    const remoteStoredRegisteredRunIds = new Set<string>();
    const noteRemoteSignalsStored = (runId: string, signalsStored: boolean) =>
      state.storedSignals.noteRemoteRun(runId, signalsStored);
    const clearAbortDrainTimer = () => {
      if (abortDrainTimer === undefined) return;
      clearTimeout(abortDrainTimer);
      abortDrainTimer = undefined;
    };

    const markAbortPending = (streamId: string) => {
      if (activeReaderStreamId === streamId && currentReader) abortTerminalPending = true;
    };

    const armAbortDrain = (runId: string, streamId: string) => {
      if (activeReaderStreamId !== streamId || !currentReader) return;
      abortTerminalPending = true;
      clearAbortDrainTimer();
      const readerAtAbort = currentReader;
      const remoteRunAtAbort = remoteRuns.get(streamId);
      abortDrainTimer = setTimeout(() => {
        abortDrainTimer = undefined;
        if (remoteRunAtAbort && remoteRuns.get(streamId) === remoteRunAtAbort) {
          remoteRunAtAbort.done = true;
          while (remoteRunAtAbort.waiters.length) remoteRunAtAbort.waiters.shift()?.();
          while (remoteRunAtAbort.finishWaiters.length) remoteRunAtAbort.finishWaiters.shift()?.();
          remoteRuns.delete(streamId);
          return;
        }
        if (currentReader !== readerAtAbort || activeReaderStreamId !== streamId) return;
        void readerAtAbort.cancel().catch(() => {
          // Cancellation is best-effort after the run has already aborted.
        });
      }, ABORT_OUTPUT_DRAIN_GRACE_MS);
      abortDrainTimer.unref?.();
    };

    const registerEagerAbortListener = (runId: string, streamId: string) => {
      if (eagerAbortListenersByStreamId.has(streamId)) return;
      const listener = () => markAbortPending(streamId);
      eagerAbortListenersByStreamId.set(streamId, listener);
      const listeners = this.#eagerAbortListenersByStreamId.get(streamId) ?? new Set<() => void>();
      listeners.add(listener);
      this.#eagerAbortListenersByStreamId.set(streamId, listeners);
    };

    const removeEagerAbortListener = (streamId: string) => {
      const listener = eagerAbortListenersByStreamId.get(streamId);
      if (!listener) return;
      eagerAbortListenersByStreamId.delete(streamId);
      const listeners = this.#eagerAbortListenersByStreamId.get(streamId);
      listeners?.delete(listener);
      if (listeners?.size === 0) this.#eagerAbortListenersByStreamId.delete(streamId);
    };

    /** Whether this process registered the stream and no longer holds a record of it: its run ended here. */
    const endedHere = (streamId: string) =>
      state.registeredStreamIds.get(streamId) === true && !state.threadRunsByStreamId.has(streamId);
    /** Whether the stream may be shown: its run holds the lease, which also makes it the thread's active run. */
    const markActiveIfLive = async (
      runId: string,
      streamId: string,
      local: boolean,
      leaseOwner?: string,
    ): Promise<boolean> => {
      if (!local && !(await this.#hasLiveThreadLease(resolvedPubSub, key, runId, leaseOwner))) return false;
      // The replay of a stream that ended here is still shown, but the run takes no sends.
      if (!local && endedHere(streamId)) return true;
      state.activeThreadRunIds.set(key, runId);
      state.activeThreadStreamIds.set(key, streamId);
      if (!local) {
        state.remoteThreadKeysByRunId.set(runId, key);
        const agentId = remoteAgentIdsByRegisteredRunId.get(runId);
        if (agentId) state.remoteAgentIdsByRunId.set(runId, agentId);
        noteRemoteSignalsStored(runId, remoteStoredRegisteredRunIds.has(runId));
        // The lease check awaited; only trust the run if someone still observes the thread.
        if (state.threadControlSubscriptions.get(key)?.observers) state.unobservedRemoteRunIds.delete(runId);
      }
      return true;
    };

    // A deferred run may be flushed only when its replayed chunks ended with a
    // clean `finish` — the origin publishes `run-completed` after the run's
    // messages were flushed to storage, so a clean finish implies a persisted
    // message backs the replay. An in-band `error` chunk, a finish with
    // `stepResult.reason: 'error'`, or a missing finish all mean nothing was
    // persisted for the run.
    const deferredRunEndedCleanly = (parts: unknown[]) => {
      let sawFinish = false;
      for (const part of parts) {
        const typed = part as { type?: string; payload?: { stepResult?: { reason?: string } } } | undefined;
        if (typed?.type === 'error' || typed?.type === 'abort') return false;
        if (typed?.type === 'finish') {
          if (typed.payload?.stepResult?.reason === 'error') return false;
          sawFinish = true;
        }
      }
      return sawFinish;
    };

    const discardDeferredRun = (streamId: string) => {
      deferredRunsByStreamId.delete(streamId);
      remoteRunSuspensionPrompts.delete(streamId);
      remoteRunLeaseWatchTokens.delete(streamId);
      const timer = remoteRunLeaseTimers.get(streamId);
      if (timer) clearTimeout(timer);
      remoteRunLeaseTimers.delete(streamId);
      const remoteRun = remoteRuns.get(streamId);
      if (!remoteRun) return;
      remoteRun.parts.length = 0;
      remoteRun.done = true;
      while (remoteRun.waiters.length) remoteRun.waiters.shift()?.();
      while (remoteRun.finishWaiters.length) remoteRun.finishWaiters.shift()?.();
      remoteRuns.delete(streamId);
    };

    const clearActiveIfCurrent = (runId: string, streamId?: string) => {
      // The run ended; a later registration of it says again whether it keeps its signals in storage.
      remoteStoredRegisteredRunIds.delete(runId);
      if (
        state.activeThreadRunIds.get(key) !== runId ||
        (streamId && state.activeThreadStreamIds.get(key) !== streamId)
      ) {
        return;
      }
      state.activeThreadRunIds.delete(key);
      state.activeThreadStreamIds.delete(key);
      const retiredRemote = state.remoteStreamIdentityByThread.get(key);
      if (retiredRemote && (!streamId || retiredRemote.streamId === streamId)) {
        state.storedSignals.forgetRunScopedOwner(key, this.#runScopedOwnerKey(retiredRemote));
        state.remoteStreamIdentityByThread.delete(key);
      }
      if (state.remoteThreadKeysByRunId.get(runId) === key) {
        state.remoteThreadKeysByRunId.delete(runId);
        state.remoteAgentIdsByRunId.delete(runId);
        state.storedSignals.forgetRemoteRun(runId);
        state.unobservedRemoteRunIds.delete(runId);
      }
    };

    const stopRemoteRunLeaseWatch = (streamId: string) => {
      remoteRunLeaseWatchTokens.delete(streamId);
      const timer = remoteRunLeaseTimers.get(streamId);
      if (timer) clearTimeout(timer);
      remoteRunLeaseTimers.delete(streamId);
    };

    const startRemoteRunLeaseWatch = (runId: string, streamId: string) => {
      if (hasFallbackLeaseProvider || remoteRunLeaseWatchTokens.has(streamId)) return;

      const watchToken = Symbol(streamId);
      remoteRunLeaseWatchTokens.set(streamId, watchToken);
      const scheduleCheck = () => {
        if (remoteRunLeaseWatchTokens.get(streamId) !== watchToken) return;
        remoteRunLeaseTimers.set(
          streamId,
          setTimeout(() => void checkLease(), AGENT_THREAD_LEASE_TTL_MS),
        );
      };
      const checkLease = async () => {
        remoteRunLeaseTimers.delete(streamId);
        const remoteRun = remoteRuns.get(streamId);
        if (done || remoteRunLeaseWatchTokens.get(streamId) !== watchToken || !remoteRun || remoteRun.done) return;

        let owner: string | undefined;
        try {
          owner = await leaseProvider.getLeaseOwner(key);
        } catch {
          if (
            done ||
            remoteRunLeaseWatchTokens.get(streamId) !== watchToken ||
            remoteRuns.get(streamId) !== remoteRun ||
            remoteRun.done
          ) {
            return;
          }
          scheduleCheck();
          return;
        }
        if (
          done ||
          remoteRunLeaseWatchTokens.get(streamId) !== watchToken ||
          remoteRuns.get(streamId) !== remoteRun ||
          remoteRun.done
        ) {
          return;
        }
        // Liveness is keyed on the exact process-attempt lease token this proxy
        // accepted, never on the public run id: `#leaseOwnerForRun` deliberately
        // makes the owner unique per attempt because a retry-stable run id would
        // let two processes both "win" the lease. Comparing against `runId` here
        // can never match a token-owned run and would falsely terminate it.
        // Mirrors `#hasLiveThreadLease`, including its legacy opaque-owner path.
        const expectedLeaseOwner = acceptedLeaseOwnersByStreamId.get(streamId);
        const stillOwned =
          expectedLeaseOwner !== undefined
            ? owner === expectedLeaseOwner && this.#runIdFromLeaseOwner(expectedLeaseOwner) === runId
            : owner !== undefined && this.#runIdFromLeaseOwner(owner) === runId;
        if (stillOwned) {
          scheduleCheck();
          return;
        }

        // The lease alone cannot tell a parked run from a dead producer: a run
        // suspended on approval releases its lease, and the prompt that would
        // tell us so may never have reached this subscriber. A stored suspended
        // row settles it; anything else keeps the prompt heuristic, since a
        // running regular-loop run has no row either.
        const storedStatus = await this.#readStoredRunStatus(agent, runId);
        if (
          done ||
          remoteRunLeaseWatchTokens.get(streamId) !== watchToken ||
          remoteRuns.get(streamId) !== remoteRun ||
          remoteRun.done
        ) {
          return;
        }
        stopRemoteRunLeaseWatch(streamId);
        const promptSeen = remoteRunSuspensionPrompts.delete(streamId);
        const parked = storedStatus === 'suspended' || storedStatus === 'waiting' || promptSeen;
        if (parked) {
          const deferredRecord = deferredRunsByStreamId.get(streamId);
          if (deferredRecord) {
            deferredRunsByStreamId.delete(streamId);
            enqueueRun(deferredRecord);
          }
          suspendedStreamIdsByRunId.set(runId, streamId);
          noteRunHalf(runId);
          state.suspendedRunIds.add(runId);
          const record = state.threadRunsByStreamId.get(streamId) ?? state.threadRunsById.get(runId);
          if (record) record.lifecycle = 'suspended';
        } else {
          clearActiveIfCurrent(runId, streamId);
          remoteRun.parts.push({
            type: 'error',
            payload: { error: new AgentThreadLeaseLostError(runId) },
          });
          // The stream ended here with no terminal event, so nothing else drops its tracker. A parked one keeps it.
          remoteStreams.forget(streamId);
        }
        remoteRun.done = true;
        while (remoteRun.waiters.length) remoteRun.waiters.shift()?.();
        while (remoteRun.finishWaiters.length) remoteRun.finishWaiters.shift()?.();
        remoteRuns.delete(streamId);
        seenStreamIds.delete(streamId);
        if (!parked) {
          await this.#drainPendingIdleSignals(state, resolvedPubSub, key, runId);
        }
        wake();
      };

      scheduleCheck();
    };

    // Selects the registered segment a terminal belongs to without marking it, so
    // the PF-2935 owner check can authenticate against that segment's accepted
    // owner before `resolveTerminalEventStreamId` records the match.
    const peekTerminalEventStreamId = (
      runId: string,
      type: 'run-failed' | 'run-completed' | 'run-aborted' | 'run-suspended',
      streamId?: string,
    ) => {
      if (streamId) return streamId;

      const registered = registeredSeqsByRunId.get(runId);
      let oldestUnmatched: { streamId: string; half: RunHalfRegistration } | undefined;
      let newestTracked: { streamId: string; half: RunHalfRegistration } | undefined;
      for (const [registeredStreamId, half] of registered ?? []) {
        if (terminalEventStreamIds.has(registeredStreamId)) continue;
        if (oldestUnmatched === undefined || isLaterHalf(oldestUnmatched.half, half)) {
          oldestUnmatched = { streamId: registeredStreamId, half };
        }
        const tracked =
          remoteRuns.has(registeredStreamId) ||
          deferredRunsByStreamId.has(registeredStreamId) ||
          remoteRunLeaseWatchTokens.has(registeredStreamId);
        if (tracked && (newestTracked === undefined || isLaterHalf(half, newestTracked.half))) {
          newestTracked = { streamId: registeredStreamId, half };
        }
      }
      return (
        (type === 'run-suspended' ? oldestUnmatched?.streamId : newestTracked?.streamId) ??
        oldestUnmatched?.streamId ??
        runId
      );
    };

    const resolveTerminalEventStreamId = (
      runId: string,
      type: 'run-failed' | 'run-completed' | 'run-aborted' | 'run-suspended',
      streamId?: string,
    ) => {
      const resolvedStreamId = peekTerminalEventStreamId(runId, type, streamId);
      terminalEventStreamIds.add(resolvedStreamId);
      return resolvedStreamId;
    };

    const discardStream = (runId: string, streamId: string) => {
      stopRemoteRunLeaseWatch(streamId);
      remoteRunSuspensionPrompts.delete(streamId);
      clearActiveIfCurrent(runId, streamId);
      localStreamIds.delete(streamId);
      replayedStreamIds.delete(streamId);
      for (let index = pendingRuns.length - 1; index >= 0; index--) {
        if (pendingRuns[index]?.streamId === streamId) pendingRuns.splice(index, 1);
      }
      discardDeferredRun(streamId);
      const remoteRun = remoteRuns.get(streamId);
      if (remoteRun) {
        remoteRun.done = true;
        while (remoteRun.waiters.length) remoteRun.waiters.shift()?.();
        while (remoteRun.finishWaiters.length) remoteRun.finishWaiters.shift()?.();
        remoteRuns.delete(streamId);
      }
      seenStreamIds.delete(streamId);
      if (activeReaderRunId === runId && activeReaderStreamId === streamId && currentReader) {
        try {
          void currentReader.cancel();
        } catch {}
      }
      wake();
    };

    // A process recovering a durable run re-registers it under a later claim
    // generation. Streams of the run under an earlier generation belong to a
    // superseded execution: the original process may have died mid-stream (its
    // stream never terminates) or may still be relaying output it no longer owns.
    // A resume also claims a later generation, but its suspended half ended
    // cleanly and stays readable, so only a recovery registration supersedes.
    // A superseded stream's own terminal event (its abort, failure, or
    // completion once it notices the loss) must not end the recovered stream.
    const supersededBelowByRunId = new Map<string, number>();
    const generationsByStreamId = new Map<string, { runId: string; generation: number }>();
    const isSuperseded = (runId: string, generation: number | undefined) =>
      generation !== undefined && generation < (supersededBelowByRunId.get(runId) ?? -Infinity);
    const noteGeneration = (
      runId: string,
      streamId: string,
      generation: number | undefined,
      supersedes: boolean | undefined,
    ) => {
      if (generation === undefined) return;
      generationsByStreamId.set(streamId, { runId, generation });
      if (!supersedes || generation <= (supersededBelowByRunId.get(runId) ?? -Infinity)) return;
      supersededBelowByRunId.set(runId, generation);
      for (const [olderStreamId, older] of generationsByStreamId) {
        if (older.runId !== runId || older.generation >= generation) continue;
        generationsByStreamId.delete(olderStreamId);
        // streamSeq is per process, so a recovering process can register a lower one than the
        // stream it supersedes. Forget the superseded sequence so it can't mark the recovered
        // stream as an answered half and drop its outcome.
        registeredSeqsByRunId.get(runId)?.delete(olderStreamId);
        supersededStreamIds.add(olderStreamId);
        discardStream(runId, olderStreamId);
      }
    };

    // `olderOnly` keeps segments ordered after the given one: a resume's output can arrive after a later resume registered.
    const retireEarlierSegments = (runId: string, streamId: string, olderOnly = false) => {
      const registered = registeredSeqsByRunId.get(runId);
      const half = registered?.get(streamId);
      for (const [staleStreamId, staleHalf] of registered ?? []) {
        if (staleStreamId === streamId || terminalEventStreamIds.has(staleStreamId)) continue;
        if (olderOnly && (half === undefined || !isLaterHalf(half, staleHalf))) continue;
        const staleRun = remoteRuns.get(staleStreamId);
        if (!staleRun || staleRun.done) continue;
        supersededStreamIds.add(staleStreamId);
        if (deferredRunsByStreamId.has(staleStreamId)) {
          discardDeferredRun(staleStreamId);
          continue;
        }
        stopRemoteRunLeaseWatch(staleStreamId);
        remoteRunSuspensionPrompts.delete(staleStreamId);
        staleRun.done = true;
        while (staleRun.waiters.length) staleRun.waiters.shift()?.();
        while (staleRun.finishWaiters.length) staleRun.finishWaiters.shift()?.();
        remoteRuns.delete(staleStreamId);
      }
    };

    const terminalStatus = (
      data: Extract<AgentThreadStreamRuntimeEvent, { type: 'run-completed' | 'run-aborted' | 'run-suspended' }>,
    ): ThreadRunStatusChunk['payload']['status'] => {
      if (data.type === 'run-aborted') return 'aborted';
      if (data.type === 'run-suspended' || data.status === 'suspended') return 'suspended';
      if (data.status === 'canceled') return 'aborted';
      if (data.status === 'interrupted') return 'interrupted';
      return data.status === 'success' || (data.status === undefined && data.persisted !== false)
        ? 'success'
        : 'failed';
    };

    /** Whether an event was published before this subscription started, or in the same millisecond. */
    const isBacklog = (event: Parameters<EventCallback>[0]) =>
      event.createdAt !== undefined && new Date(event.createdAt).getTime() <= subscribedAt;

    // Parts of a stream whose registration has not been read yet, while another stream of the run is the thread's
    // active one: the publishers of a run's parts and of its registration can be different processes. They count only
    // once the registration is accepted, and are authenticated against it then.
    const unregisteredParts: Array<Parameters<EventCallback>[0]> = [];
    const takeUnregisteredParts = (streamId: string) => {
      const isOfStream = (event: Parameters<EventCallback>[0]) => event.data?.streamId === streamId;
      const taken = unregisteredParts.filter(isOfStream);
      if (taken.length > 0) {
        unregisteredParts.splice(0, Infinity, ...unregisteredParts.filter(event => !isOfStream(event)));
      }
      return taken;
    };

    /** Ends a remote stream for this subscriber: its reader reads the parts that arrived and moves on. */
    const finishRemoteRun = (streamId: string) => {
      const remoteRun = remoteRuns.get(streamId);
      if (!remoteRun) return;
      remoteRun.done = true;
      while (remoteRun.waiters.length) remoteRun.waiters.shift()?.();
      while (remoteRun.finishWaiters.length) remoteRun.finishWaiters.shift()?.();
      remoteRuns.delete(streamId);
      seenStreamIds.delete(streamId);
    };

    // By stream, the signed registrations the backlog carried, for runs whose end nothing else here can credit.
    const replayedRegistrations = new Map<string, { runId: string; leaseOwner: string }>();
    // Runs the backlog shows ended by such a registration. Only the initial history reads it: while a retake holds the
    // thread under the ended run's ID, that run is not the active one.
    const replayedEndedRunIds = new Set<string>();

    // Whether the backlog carried a terminal event's registration too: the same stream, signed by the same owner.
    const endsReplayedRegistration = (
      event: Parameters<EventCallback>[0],
      data: Extract<AgentThreadStreamRuntimeEvent, { type: 'run-completed' | 'run-aborted' | 'run-suspended' }>,
    ) => {
      if (!isBacklog(event) || data.leaseOwner === undefined || data.streamId === undefined) return false;
      if (threadLeaseRunId(data.leaseOwner) !== data.runId) return false;
      const registration = replayedRegistrations.get(data.streamId);
      if (registration?.runId !== data.runId || registration.leaseOwner !== data.leaseOwner) return false;
      replayedRegistrations.delete(data.streamId);
      return true;
    };

    // Whether such an event, of a run nobody holds the lease for, says how that run ended before this subscription: no
    // run holds the thread now. It counts for the reported outcome only, never for thread state, and none of the run's
    // output replays.
    const isReplayedOutcome = async (
      data: Extract<AgentThreadStreamRuntimeEvent, { type: 'run-completed' | 'run-aborted' | 'run-suspended' }>,
    ) => {
      if (!options.withRunStatus) return false;
      try {
        if ((await this.#readLeaseOwnerInTime(this.#getLeaseProvider(resolvedPubSub), key)) !== undefined) return false;
      } catch {
        // An owner that can't be read may be a live run.
        return false;
      }
      // A parked run may have been answered since: storage has to hold it suspended still.
      return (
        terminalStatus(data) !== 'suspended' || (await this.#readStoredRunStatus(agent, data.runId)) === 'suspended'
      );
    };

    const handleEvent = async (
      event: Parameters<EventCallback>[0],
      trustedRegistration?: AgentThreadRunRecord<any>,
    ) => {
      if (done) return;
      const data = event.data as AgentThreadStreamRuntimeEvent | undefined;
      if (!data) return;
      if (data.type === 'user-message-presentation') {
        enqueuePresentation(data.chunk);
        return;
      }
      if (data.type === 'user-message-delivered') {
        settledSignalIds.add(data.signalId);
        return;
      }
      if ('streamId' in data && data.streamId !== undefined && supersededStreamIds.has(data.streamId)) return;
      // Output or an end from a discardable registration's stream shows it ran: it answers the run's suspension now.
      if (
        (data.type === 'stream-part' ||
          data.type === 'run-completed' ||
          data.type === 'run-suspended' ||
          data.type === 'run-aborted' ||
          data.type === 'run-failed') &&
        data.streamId !== undefined &&
        registeredSeqsByRunId.get(data.runId)?.get(data.streamId)?.tentative
      ) {
        registeredSeqsByRunId.get(data.runId)!.get(data.streamId)!.tentative = false;
        noteRunHalf(data.runId);
        retireEarlierSegments(data.runId, data.streamId, true);
      }
      if (
        (data.type === 'run-completed' || data.type === 'run-aborted') &&
        data.superseded &&
        data.streamId !== undefined
      ) {
        supersededStreamIds.add(data.streamId);
        discardStream(data.runId, data.streamId);
        return;
      }
      if (data.type === 'run-registered') {
        // At-least-once delivery can replay a registration after its aborted
        // segment was terminalized. Never recreate a proxy that is intentionally
        // tombstoned and can no longer receive a terminal.
        const trustedLocalRecord =
          trustedRegistration &&
          trustedRegistration.runId === data.runId &&
          trustedRegistration.streamId === data.streamId &&
          trustedRegistration.streamSeq === data.streamSeq &&
          trustedRegistration.leaseOwner === data.leaseOwner &&
          this.#threadKey(trustedRegistration.resourceId, trustedRegistration.threadId) === key
            ? trustedRegistration
            : undefined;
        if (trustedRegistration && !trustedLocalRecord) return;
        if (isSuperseded(data.runId, data.generation)) return;
        noteGeneration(data.runId, data.streamId, data.generation, data.supersedes);
        const registrationRedelivery = handledRegistrationEventIds.has(event.id);
        handledRegistrationEventIds.add(event.id);
        const firstRegistration = !registeredSeqsByRunId.get(data.runId)?.has(data.streamId);
        noteRunHalf(data.runId, {
          streamId: data.streamId,
          streamSeq: data.streamSeq,
          sourceId: data.sourceId,
          generation: data.generation,
          tentative: data.discardable,
        });
        // A redelivered registration for a stream that already ended must not
        // restore the finished run as the thread's active run.
        if (registrationRedelivery && terminalEventStreamIds.has(data.streamId)) {
          discardDeferredRun(data.streamId);
          wake();
          return;
        }
        const localRecord = trustedLocalRecord ?? state.threadRunsByStreamId.get(data.streamId);
        if (
          terminalRemoteStreamIds.has(data.streamId) ||
          resumableTerminalStreamIdsByRunId.get(data.runId)?.has(data.streamId) ||
          (!localRecord && seenStreamIds.has(data.streamId))
        ) {
          return;
        }
        const activeRunId = state.activeThreadRunIds.get(key);
        const activeStreamId = state.activeThreadStreamIds.get(key);
        if (
          !localRecord &&
          activeRunId === data.runId &&
          activeStreamId !== undefined &&
          activeStreamId !== data.streamId &&
          !resumableTerminalStreamIdsByRunId.get(data.runId)?.has(activeStreamId)
        ) {
          const activeIdentity = state.remoteStreamIdentityByThread.get(key);
          const activeOwner =
            acceptedLeaseOwnersByStreamId.get(activeStreamId) ??
            (activeIdentity?.streamId === activeStreamId ? activeIdentity.leaseOwner : undefined);
          const activeStreamSeq =
            acceptedStreamSeqByStreamId.get(activeStreamId) ??
            (activeIdentity?.streamId === activeStreamId ? activeIdentity.streamSeq : undefined);
          if (
            activeOwner !== undefined &&
            data.leaseOwner === activeOwner &&
            (activeStreamSeq === undefined || data.streamSeq <= activeStreamSeq)
          ) {
            return;
          }
        }
        if (localRecord) {
          if (data.leaseOwner !== localRecord.leaseOwner) return;
          if (
            data.streamSeq < (highestLocalStreamSeqByRunId.get(data.runId) ?? 0) ||
            localStreamIds.has(data.streamId)
          ) {
            return;
          }
          registerEagerAbortListener(data.runId, data.streamId);
          acceptedLeaseOwnersByStreamId.set(data.streamId, localRecord.leaseOwner);
          acceptedStreamSeqByStreamId.set(data.streamId, data.streamSeq);
          highestLocalStreamSeqByRunId.set(data.runId, data.streamSeq);
          localStreamIds.add(data.streamId);
        } else {
          // Upstream #27389: this instance's own registration of a run its TTL sweep
          // evicted is a redelivery of the dead execution, however held its kept lease
          // looks. Restoring it as active would route sends to a run nothing consumes.
          // Another instance resuming the run registers under its own source id.
          if (this.#isSweptLeaseOwner(state, data.runId)) {
            if (data.sourceId === this.#getSourceId()) {
              discardDeferredRun(data.streamId);
              wake();
              return;
            }
            // Only a registration published after the sweep proves a live resume elsewhere;
            // an older or undated one may be a replay of an execution that has since ended.
            const registeredAt = event.createdAt === undefined ? undefined : new Date(event.createdAt).getTime();
            const sweptAt = state.sweptLeasedRunIds.get(data.runId)!;
            if (registeredAt !== undefined && registeredAt > sweptAt) {
              state.sweptLeasedRunIds.delete(data.runId);
              state.sweptLeaseAgentIds.delete(data.runId);
            }
          }
          const { isFallback } = this.#resolveLeaseProvider(resolvedPubSub);
          if (!isFallback && data.leaseOwner === undefined) return;
          if (data.leaseOwner !== undefined && isBacklog(event)) {
            replayedRegistrations.set(data.streamId, { runId: data.runId, leaseOwner: data.leaseOwner });
            replayedEndedRunIds.delete(data.runId);
          }
          if (data.agentId) remoteAgentIdsByRegisteredRunId.set(data.runId, data.agentId);
          if (data.signalsStored) remoteStoredRegisteredRunIds.add(data.runId);
          else remoteStoredRegisteredRunIds.delete(data.runId);
          const active = activeRunId ? state.threadRunsById.get(activeRunId) : undefined;
          if (active && active.runId !== data.runId && this.#isThreadBlockingRun(state, active)) return;
          if (!(await markActiveIfLive(data.runId, data.streamId, false, data.leaseOwner))) return;
          if (data.leaseOwner !== undefined || isFallback) {
            if (data.leaseOwner !== undefined) acceptedLeaseOwnersByStreamId.set(data.streamId, data.leaseOwner);
            if (!endedHere(data.streamId)) {
              const previousRemote = state.remoteStreamIdentityByThread.get(key);
              if (previousRemote && previousRemote.streamId !== data.streamId) {
                state.storedSignals.forgetRunScopedOwner(key, this.#runScopedOwnerKey(previousRemote));
              }
              state.remoteStreamIdentityByThread.set(key, {
                runId: data.runId,
                streamId: data.streamId,
                leaseOwner: data.leaseOwner ?? '',
                streamSeq: data.streamSeq,
                runtimeBindingId: data.runtimeBindingId,
              });
            }
          }
          acceptedStreamSeqByStreamId.set(data.streamId, data.streamSeq);
          replayedStreamIds.add(data.streamId);
        }
        if (localRecord) await markActiveIfLive(data.runId, data.streamId, true);
        else if (data.agentId && !endedHere(data.streamId)) {
          state.remoteAgentIdsByRunId.set(data.runId, data.agentId);
        }
        if (firstRegistration && !data.discardable) retireEarlierSegments(data.runId, data.streamId);
        // Liveness is already authenticated above: a non-local registration only
        // reaches here once its exact lease owner was proven live, so the run is
        // released rather than deferred. Reuse a proxy that a stream-part-first
        // delivery already created for this stream — creating a fresh record
        // here would orphan its buffered parts.
        const record =
          localRecord ??
          deferredRunsByStreamId.get(data.streamId) ??
          createRemoteRun(data.runId, data.streamId, data.streamSeq, data.leaseOwner ?? data.runId);
        deferredRunsByStreamId.delete(data.streamId);
        enqueueRun(record);
        wake();
        for (const part of takeUnregisteredParts(data.streamId)) await handleEvent(part);
        return;
      }
      if (data.type === 'run-aborting') {
        const activeStreamId =
          state.activeThreadRunIds.get(key) === data.runId ? state.activeThreadStreamIds.get(key) : undefined;
        if (activeStreamId !== data.streamId) return;
        const remoteIdentity = state.remoteStreamIdentityByThread.get(key);
        const expectedOwner =
          acceptedLeaseOwnersByStreamId.get(data.streamId) ??
          (remoteIdentity?.streamId === data.streamId ? remoteIdentity.leaseOwner : undefined);
        const { isFallback } = this.#resolveLeaseProvider(resolvedPubSub);
        if (!isFallback && (expectedOwner === undefined || data.leaseOwner !== expectedOwner)) return;
        if (data.reason) abortReasonsByStreamId.set(data.streamId, data.reason);
        markAbortPending(data.streamId);
        return;
      }
      if (data.type === 'stream-part') {
        // A stream this process registered reaches its subscribers here through the local buffer. A produced stream's
        // parts also come back from the processes that produced them, named by their execution, not this runtime.
        if (localStreamIds.has(data.streamId) || state.threadRunsByStreamId.has(data.streamId)) return;
        // A stream that ended, or that a tripwire part closed, takes nothing more: a late part would start the run
        // again for this subscriber, and a reader shows nothing of a stream after its tripwire.
        if (remoteStreams.isEnded(data.streamId)) return;
        if (supersededStreamIds.has(data.streamId)) return;
        const localRecord = state.threadRunsByStreamId.get(data.streamId);
        if (
          data.sourceId === this.#getSourceId() &&
          (localStreamIds.has(data.streamId) || !replayedStreamIds.has(data.streamId))
        ) {
          return;
        }
        if (isSuperseded(data.runId, data.generation)) return;
        noteGeneration(data.runId, data.streamId, data.generation, false);
        const activeStreamId =
          state.activeThreadRunIds.get(key) === data.runId ? state.activeThreadStreamIds.get(key) : undefined;
        // Once a newer stream for this stable run id is active, a delayed part
        // from an older segment cannot reactivate it. `run-registered` is the
        // sole authority that advances stream identity.
        if (activeStreamId !== undefined && activeStreamId !== data.streamId) {
          if (
            !registeredSeqsByRunId.get(data.runId)?.has(data.streamId) &&
            unregisteredParts.length < MAX_UNREGISTERED_STREAM_PARTS
          ) {
            unregisteredParts.push(event);
          }
          return;
        }
        const remoteIdentity = state.remoteStreamIdentityByThread.get(key);
        const expectedOwner =
          acceptedLeaseOwnersByStreamId.get(data.streamId) ??
          (remoteIdentity?.streamId === data.streamId ? remoteIdentity.leaseOwner : undefined);
        const { isFallback } = this.#resolveLeaseProvider(resolvedPubSub);
        // A produced stream can continue under a newer claim without another
        // registration. Authenticate that exact generation before reopening
        // the parked stream. A terminal or displaced stream stays closed.
        const parkedHere =
          suspendedStreamIdsByRunId.get(data.runId) === data.streamId &&
          resumableTerminalStreamIdsByRunId.get(data.runId)?.has(data.streamId) &&
          !isAnsweredHalf(data.runId, data.streamId) &&
          !settledRunIds.has(data.runId);
        const previousOwner = parkedHere ? parseThreadLeaseOwner(expectedOwner) : undefined;
        const continued =
          previousOwner?.[0] === data.runId &&
          previousOwner[1] === 'generation' &&
          data.generation !== undefined &&
          data.generation > previousOwner[2] &&
          data.leaseOwner === threadLeaseOwner(data.runId, data.generation);
        if (continued) {
          if (isFallback || !(await markActiveIfLive(data.runId, data.streamId, false, data.leaseOwner))) return;
          acceptedLeaseOwnersByStreamId.set(data.streamId, data.leaseOwner);
          if (remoteIdentity?.streamId === data.streamId) remoteIdentity.leaseOwner = data.leaseOwner;
        } else if (expectedOwner !== undefined) {
          if (data.leaseOwner !== expectedOwner) return;
          if (!isFallback && !(await this.#hasLiveThreadLease(resolvedPubSub, key, data.runId, expectedOwner))) {
            return;
          }
        } else if (!localRecord && !isFallback) {
          if (!(await this.#hasLiveThreadLease(resolvedPubSub, key, data.runId, data.leaseOwner))) return;
          acceptedLeaseOwnersByStreamId.set(data.streamId, data.leaseOwner);
          if (!endedHere(data.streamId)) {
            state.remoteStreamIdentityByThread.set(key, {
              runId: data.runId,
              streamId: data.streamId,
              leaseOwner: data.leaseOwner,
              streamSeq: state.streamSeqByRunId.get(data.runId) ?? 1,
            });
          }
        }
        // A produced stream reaches followers as each step published it, without the reader in between that shows a
        // tool call once: a redelivered or retried step repeats its calls. The reader's own rule drops them here. A
        // relayed stream is already filtered by it, and the rule changes nothing a second time.
        if (!remoteStreams.accept(data.streamId, data.part)) return;
        stampPartProducedAt(data.part, data.producedAt ?? new Date(event.createdAt ?? Date.now()).getTime());
        const partType = (data.part as { type?: string } | undefined)?.type;
        // Sibling approvals can reach the same still-held stream one at a
        // time, with a suspension boundary between their prompts.
        const siblingPrompt =
          parkedHere &&
          expectedOwner !== undefined &&
          data.leaseOwner === expectedOwner &&
          (partType === 'tool-call-approval' || partType === 'tool-call-suspended');
        if (continued || siblingPrompt) {
          terminalRemoteStreamIds.delete(data.streamId);
          resumableTerminalStreamIdsByRunId.get(data.runId)?.delete(data.streamId);
          terminalEventStreamIds.delete(data.streamId);
          if (continued) {
            reportedSuspensions.delete(data.streamId);
            suspendedStreamIdsByRunId.delete(data.runId);
          }
        }
        if (
          terminalRemoteStreamIds.has(data.streamId) ||
          resumableTerminalStreamIdsByRunId.get(data.runId)?.has(data.streamId)
        ) {
          return;
        }
        // Another subscriber here may have made the stream active while this one could not read the lease.
        if (
          (activeStreamId === undefined && !endedHere(data.streamId)) ||
          continued ||
          siblingPrompt ||
          !remoteRuns.has(data.streamId)
        ) {
          if (!continued && !(await markActiveIfLive(data.runId, data.streamId, false, data.leaseOwner))) return;
          replayedStreamIds.add(data.streamId);
          enqueueRun(
            createRemoteRun(data.runId, data.streamId, state.streamSeqByRunId.get(data.runId) ?? 1, data.leaseOwner),
          );
        }
        const remoteRun = remoteRuns.get(data.streamId);
        // A part whose stream never produced an authenticated proxy above is not
        // proof of a remote run: this runtime only projects a segment whose exact
        // lease owner it verified, so an unauthenticated part is dropped rather
        // than used to synthesize a proxy stream.
        if (!remoteRun) return;
        const typedPart = data.part as { type?: string } | undefined;
        if (typedPart?.type === 'tool-call-approval' || typedPart?.type === 'tool-call-suspended') {
          remoteRunSuspensionPrompts.add(data.streamId);
        } else {
          remoteRunSuspensionPrompts.delete(data.streamId);
        }
        if (typedPart?.type === 'tripwire') endStream(data.streamId);
        remoteRun.parts.push(data.part);
        while (remoteRun.waiters.length) remoteRun.waiters.shift()?.();
        return;
      }
      if (data.type === 'signal-enqueued') {
        // Observer-only view: execution-queue admission is owned solely by the
        // control subscription (`#ensureThreadControlSubscription`), which
        // admits remote signals through the canonical stable-id/payload-conflict
        // ledger. Enqueueing here as well would double-execute a signal whenever
        // both subscriptions receive the same delivery, so this subscription
        // only projects run state and never mutates the execution queues.
        return;
      }
      if (data.type === 'run-abort-requested') {
        const record = data.streamId
          ? state.threadRunsByStreamId.get(data.streamId)
          : state.threadRunsById.get(data.runId);
        if (
          record?.runId === data.runId &&
          state.preparedRunsById.has(data.runId) &&
          state.threadKeysByRunId.get(data.runId) === key &&
          state.activeThreadRunIds.get(key) === data.runId &&
          (data.streamId === undefined || state.activeThreadStreamIds.get(key) === data.streamId) &&
          data.leaseOwner === record.leaseOwner &&
          (await this.#hasLiveThreadLease(resolvedPubSub, key, data.runId, record.leaseOwner))
        ) {
          this.abortRun(data.runId, resolvedPubSub);
        }
        return;
      }
      if (data.type === 'run-failed') {
        const authStreamId = peekTerminalEventStreamId(data.runId, data.type, data.streamId);
        const localRecord = data.streamId
          ? state.threadRunsByStreamId.get(data.streamId)
          : state.threadRunsById.get(data.runId);
        const remoteIdentity = state.remoteStreamIdentityByThread.get(key);
        const expectedOwner =
          acceptedLeaseOwnersByStreamId.get(authStreamId) ??
          (remoteIdentity?.streamId === authStreamId ? remoteIdentity.leaseOwner : undefined) ??
          localRecord?.leaseOwner;
        const { isFallback } = this.#resolveLeaseProvider(resolvedPubSub);
        if (expectedOwner !== undefined) {
          if (data.leaseOwner !== expectedOwner) return;
        } else if (
          !isFallback &&
          (data.leaseOwner === undefined ||
            !(await this.#hasLiveThreadLease(resolvedPubSub, key, data.runId, data.leaseOwner)))
        ) {
          return;
        }
        endStream(authStreamId);
        forgetAcceptedOwner(authStreamId);
        const activeRunId = state.activeThreadRunIds.get(key);
        const activeStreamId = state.activeThreadStreamIds.get(key);
        if (
          (activeRunId !== undefined && activeRunId !== data.runId) ||
          (data.streamId !== undefined && activeStreamId !== undefined && activeStreamId !== data.streamId)
        ) {
          rememberTerminalRemoteStream(authStreamId);
          removeEagerAbortListener(authStreamId);
          return;
        }
        this.#forgetCallerSignalsForRun(state, data.runId);
        this.#forgetSignalAdmissionsForRun(state, key, data.runId);
        // Upstream (#26554): only an authenticated terminal resolves (and marks) its segment.
        const eventStreamId = resolveTerminalEventStreamId(data.runId, data.type, authStreamId);
        stopRemoteRunLeaseWatch(eventStreamId);
        remoteRunSuspensionPrompts.delete(eventStreamId);
        clearActiveIfCurrent(data.runId, data.streamId);
        if (deferredRunsByStreamId.has(eventStreamId)) {
          // Replayed failure of a run that never persisted anything — drop it.
          discardDeferredRun(eventStreamId);
          seenStreamIds.delete(eventStreamId);
          await this.#drainPendingIdleSignalsAfterRun(state, resolvedPubSub, key, data.runId);
          enqueueStatus(data.runId, eventStreamId, 'failed');
          wake();
          return;
        }
        let errorRun: AgentThreadRunRecord<any> | undefined;
        let remoteRun = remoteRuns.get(eventStreamId);
        if (!remoteRun) {
          errorRun = createRemoteRun(
            data.runId,
            eventStreamId,
            state.streamSeqByRunId.get(data.runId) ?? 1,
            data.leaseOwner ?? data.runId,
          );
          remoteRun = remoteRuns.get(eventStreamId);
        }
        if (remoteRun) {
          remoteRun.parts.push({ type: 'error', payload: { error: new Error(data.error) } });
          remoteRun.done = true;
          while (remoteRun.waiters.length) remoteRun.waiters.shift()?.();
          while (remoteRun.finishWaiters.length) remoteRun.finishWaiters.shift()?.();
          remoteRuns.delete(eventStreamId);
          seenStreamIds.delete(eventStreamId);
        }
        if (errorRun) enqueueRun(errorRun);
        removeEagerAbortListener(eventStreamId);
        await this.#drainPendingIdleSignalsAfterRun(state, resolvedPubSub, key, data.runId);
        enqueueStatus(data.runId, eventStreamId, 'failed');
        wake();
        return;
      }
      if (data.type === 'run-discarded') {
        // A discard tears down the active reader, so it is authenticated exactly
        // like the lifecycle terminals below rather than trusted on stream
        // identity alone: its sole publisher (#registerRunStrict's rollback)
        // signs it with the same owner token that signed the registration.
        // `#waitForRemoteRunToFinish` accepts a discard on stream identity alone
        // for its own documented reason (it only ends a wait); this path mutates
        // subscriber state, so it fails closed instead.
        const discardLocalRecord = state.threadRunsByStreamId.get(data.streamId);
        const discardIdentity = state.remoteStreamIdentityByThread.get(key);
        const discardExpectedOwner =
          acceptedLeaseOwnersByStreamId.get(data.streamId) ??
          (discardIdentity?.streamId === data.streamId ? discardIdentity.leaseOwner : undefined) ??
          discardLocalRecord?.leaseOwner;
        const { isFallback } = this.#resolveLeaseProvider(resolvedPubSub);
        if (discardExpectedOwner !== undefined) {
          if (data.leaseOwner !== discardExpectedOwner) return;
        } else if (!isFallback && data.leaseOwner === undefined) {
          return;
        }
        endStream(data.streamId);
        // The accepted owner for this stream id is deliberately retained: a
        // later replay of its `run-registered` must still be fenced against the
        // exact owner that was authenticated, not re-admitted under a new one.
        discardStream(data.runId, data.streamId);
        // A discarded stream never ran, so it answered nothing: forget it, and recheck the parked half against the
        // run's remaining streams.
        if (registeredSeqsByRunId.get(data.runId)?.delete(data.streamId)) {
          const suspendedStreamId = suspendedStreamIdsByRunId.get(data.runId);
          if (suspendedStreamId !== undefined && !storedEndedStreamIds.has(suspendedStreamId)) {
            answeredStreamIds.delete(suspendedStreamId);
          }
          noteRunHalf(data.runId);
        }
        // A session that subscribed here while a resume's registration was pending was seeded with that resume's
        // stream, not the parked one it replaced. The failed registration restored the parked record before announcing
        // the discard, so read that record now: it carries the run's suspension and pending approval.
        const parked = state.threadRunsById.get(data.runId);
        if (
          parked &&
          parked.streamId !== data.streamId &&
          parked.lifecycle === 'suspended' &&
          state.activeThreadStreamIds.get(key) === parked.streamId
        ) {
          answeredStreamIds.delete(parked.streamId);
          localStreamIds.add(parked.streamId);
          enqueueRun(parked);
        }
        // The control-channel drain ran before discardStream released the run, so it found the thread busy.
        await this.#drainPendingIdleSignals(state, resolvedPubSub, key, data.runId);
        return;
      }
      if (data.type === 'run-completed' || data.type === 'run-aborted' || data.type === 'run-suspended') {
        const eventStreamId = peekTerminalEventStreamId(data.runId, data.type, data.streamId);
        const localRecord =
          state.threadRunsByStreamId.get(eventStreamId) ??
          (data.streamId === undefined ? state.threadRunsById.get(data.runId) : undefined);
        const remoteIdentity = state.remoteStreamIdentityByThread.get(key);
        const expectedOwner =
          acceptedLeaseOwnersByStreamId.get(eventStreamId) ??
          (remoteIdentity?.streamId === eventStreamId ? remoteIdentity.leaseOwner : undefined) ??
          localRecord?.leaseOwner;
        const { isFallback } = this.#resolveLeaseProvider(resolvedPubSub);
        if (expectedOwner !== undefined) {
          if (data.leaseOwner !== expectedOwner) return;
        } else if (
          !isFallback &&
          (data.leaseOwner === undefined ||
            !(await this.#hasLiveThreadLease(resolvedPubSub, key, data.runId, data.leaseOwner)))
        ) {
          if (!endsReplayedRegistration(event, data)) return;
          if (data.type !== 'run-suspended') replayedEndedRunIds.add(data.runId);
          if (await isReplayedOutcome(data)) {
            if (data.type === 'run-completed' && data.failure) failurePartsByStreamId.set(eventStreamId, data.failure);
            enqueueStatus(data.runId, eventStreamId, terminalStatus(data));
          }
          return;
        }
        if (data.type !== 'run-suspended') endStream(eventStreamId);
        // Upstream (#26554): record the authenticated terminal against its registered segment.
        resolveTerminalEventStreamId(data.runId, data.type, eventStreamId);
        const activeRunId = state.activeThreadRunIds.get(key);
        const activeStreamId = state.activeThreadStreamIds.get(key);
        const currentStreamId = activeRunId === data.runId ? activeStreamId : undefined;
        // Delivery belongs to the exact stream even if a resume already made a
        // newer same-run segment active. Mark that segment's barrier first, then
        // refuse every thread-state mutation from the stale terminal. This subscriber still learns how it ended, and
        // its reader moves on to the newer stream.
        markRunTerminalDelivered(eventStreamId);
        const settleStaleStream = () => {
          rememberTerminalRemoteStream(eventStreamId);
          removeEagerAbortListener(eventStreamId);
          finishRemoteRun(eventStreamId);
          enqueueStatus(data.runId, eventStreamId, terminalStatus(data));
          wake();
        };
        if (activeRunId !== undefined && activeRunId !== data.runId) {
          forgetAcceptedOwner(eventStreamId);
          settleStaleStream();
          return;
        }
        if (data.type === 'run-suspended') {
          const evictedStreamIds = rememberBoundedResumableTerminalStream(
            resumableTerminalStreamIdsByRunId,
            data.runId,
            eventStreamId,
          );
          for (const evictedStreamId of evictedStreamIds) forgetAcceptedOwner(evictedStreamId);
        } else {
          forgetAcceptedOwner(eventStreamId);
        }
        // A legacy (streamId-less) terminal is compared through the segment it resolved to, so a
        // delayed terminal of an older segment never mutates a newer same-run segment (PF-5928).
        const terminalStreamId = data.streamId ?? (eventStreamId !== data.runId ? eventStreamId : undefined);
        if (terminalStreamId !== undefined && currentStreamId !== undefined && terminalStreamId !== currentStreamId) {
          settleStaleStream();
          return;
        }
        // Keep retired identities for a live same-run resume chain. Once the
        // run's lease is gone, stale registration/part events fail liveness
        // admission independently; clearing this set is therefore unnecessary
        // and would reopen older suspended segments during finalization races.
        const localLive = this.#isLiveLocalProducedStream(state, eventStreamId);
        // Read before the stream's local mark is cleared below: a run this runtime registered drains its own queues.
        const ranHere = localStreamIds.has(eventStreamId);
        stopRemoteRunLeaseWatch(eventStreamId);
        remoteRunSuspensionPrompts.delete(eventStreamId);
        const deferredRecord = deferredRunsByStreamId.get(eventStreamId);
        // Why a failed run failed goes with its outcome, even when its unsaved parts don't replay: a subscriber that
        // reopens after it can say so, as the live stream would have.
        // The run's output may be trimmed already (soon after it ends): its outcome then carries the error part.
        const failure =
          data.type === 'run-completed'
            ? (remoteRuns
                .get(eventStreamId)
                ?.parts.findLast(part => (part as { type?: unknown } | undefined)?.type === 'error') ?? data.failure)
            : undefined;
        if (failure && options.withRunStatus) failurePartsByStreamId.set(eventStreamId, failure);
        if (options.withInitialHistory && data.type === 'run-completed' && data.status === 'success') {
          // Judge by publish time, not delivery time: backends such as Redis
          // Streams deliver the backlog after subscribe() returns.
          const completedAt = event.createdAt === undefined ? undefined : new Date(event.createdAt).getTime();
          if (historyReadAt === undefined || (completedAt !== undefined && completedAt <= historyReadAt)) {
            // Finished successfully before history was read, so storage holds all of it.
            storedStreamIds.add(eventStreamId);
          }
        }
        // A replayed run-suspended can describe a run that has since resumed and
        // finished. Both loops persist the suspended row before publishing
        // run-suspended and delete it when the run finishes, so a readable store
        // without that row (or with a terminal one) means the run is no longer parked.
        // A missing row only counts for backlog suspensions (deferred, or
        // published before this subscription): a live suspension whose
        // persistence policy skips suspended rows is still parked.
        const storedStatus =
          data.type === 'run-suspended' ? await this.#readStoredRunStatus(agent, data.runId) : undefined;
        const suspendedAt = event.createdAt === undefined ? undefined : new Date(event.createdAt).getTime();
        const historicalSuspension =
          deferredRecord !== undefined || (suspendedAt !== undefined && suspendedAt < subscribedAt);
        const suspendedRunEnded =
          (storedStatus === 'missing' && historicalSuspension) ||
          (storedStatus !== undefined && storedStatus !== 'missing' && TERMINAL_STORED_RUN_STATUSES.has(storedStatus));
        // Its prompt was answered; keep the history but drop the stale prompt.
        if (suspendedRunEnded) {
          answeredStreamIds.add(eventStreamId);
          storedEndedStreamIds.add(eventStreamId);
        }
        if (deferredRecord) {
          deferredRunsByStreamId.delete(eventStreamId);
          const bufferedRun = remoteRuns.get(eventStreamId);
          // Prefer the origin's explicit `persisted` verdict; fall back to the
          // clean-finish heuristic for events published by older origins.
          const flush =
            data.type === 'run-suspended' ||
            (data.type === 'run-completed' &&
              (data.persisted ?? (bufferedRun !== undefined && deferredRunEndedCleanly(bufferedRun.parts))));
          if (storedStreamIds.has(eventStreamId)) {
            discardDeferredRun(eventStreamId);
          } else if (flush) {
            enqueueRun(deferredRecord);
          } else {
            // Unpersisted terminal run (mid-stream failure surfaces as
            // `run-completed` on the wire, aborts as `run-aborted`): no stored
            // message backs its partial content, so it must not replay.
            discardDeferredRun(eventStreamId);
          }
        }
        if (data.type === 'run-suspended' && !suspendedRunEnded) {
          suspendedStreamIdsByRunId.set(data.runId, eventStreamId);
          noteRunHalf(data.runId);
          if (!localLive) {
            state.suspendedRunIds.add(data.runId);
            const record = state.threadRunsByStreamId.get(eventStreamId) ?? state.threadRunsById.get(data.runId);
            if (record) record.lifecycle = 'suspended';
            // Queued work held here for a run parked in another process may be what that run waits for. (#30190, #32093)
            this.#requestParkedRunReleaseElsewhere(state, resolvedPubSub, key);
          }
        } else if (!localLive && !(data.type === 'run-completed' && localRecord)) {
          // A local completion watcher still owns the lease until its terminal publish
          // settles. Keep that owner visible for an immediate wake's atomic handoff.
          clearActiveIfCurrent(data.runId, data.streamId);
        }
        if (data.type === 'run-aborted') {
          // Preserve-by-default abort: the queued follow-up input survives an
          // ordinary exact-run abort and is drained by the abort finalizer's
          // handoff. Cancelling it here would race that handoff and delete
          // preserved work; only the explicit `clearPendingSignals` flow —
          // owned by the control subscription and `abortThread` — cancels
          // queued input, and the admission tombstones must be retained so an
          // at-least-once redelivery of a preserved or already-consumed signal
          // cannot be re-admitted and executed twice.
        }
        if (!localLive && (data.type !== 'run-suspended' || suspendedRunEnded)) {
          this.#clearSuspendedRun(state, data.runId);
          this.#forgetCallerSignalsForRun(state, data.runId);
          highestLocalStreamSeqByRunId.delete(data.runId);
          for (const retiredStreamId of resumableTerminalStreamIdsByRunId.get(data.runId) ?? []) {
            forgetAcceptedOwner(retiredStreamId);
          }
          resumableTerminalStreamIdsByRunId.delete(data.runId);
        }
        const abortingActiveReader =
          data.type === 'run-aborted' && activeReaderStreamId === eventStreamId && currentReader !== null;
        rememberTerminalRemoteStream(eventStreamId);
        localStreamIds.delete(eventStreamId);
        replayedStreamIds.delete(eventStreamId);
        removeEagerAbortListener(eventStreamId);
        if (data.type === 'run-aborted') {
          // Only an actively consumed segment gets the grace period. A terminal
          // for a queued/unconsumed remote proxy cannot be waiting on a visible
          // tool_start in this subscriber, so retain the old prompt close.
          if (!abortingActiveReader) finishRemoteRun(eventStreamId);
        } else {
          finishRemoteRun(eventStreamId);
        }
        // A run terminal can race the active tool's own abort rejection. Keep
        // reading briefly so an authoritative `tool-error` can cross this
        // subscriber; only then cancel the view and synthesize the abort. This
        // never delays the abort signal itself, and the bound prevents an
        // abort-ignoring stream from hanging the subscription.
        if (data.type === 'run-aborted' && abortingActiveReader && currentReader) {
          abortTerminalPending = true;
          clearAbortDrainTimer();
          armAbortDrain(data.runId, eventStreamId);
        } else if (data.type === 'run-aborted' && parkedPromptRunIds.has(data.runId)) {
          const abortedPending = pendingRuns.filter(
            pending =>
              pending.runId === data.runId && (data.streamId === undefined || pending.streamId === data.streamId),
          );
          if (abortedPending.length > 0) {
            // Not read yet: yield the abort once that stream ends without one.
            for (const pending of abortedPending) abortedPendingStreamIds.add(pending.streamId);
          } else if (activeReaderRunId !== data.runId) {
            // A run whose prompt this subscriber surfaced, aborted while parked:
            // its stream already ended here, so yield the abort without a reader.
            parkedPromptAbortRunIds.push(data.runId);
          }
        }
        if (data.type !== 'run-suspended') parkedPromptRunIds.delete(data.runId);
        // An abort is not completion upstream: an aborted run publishes `run-completed` once its stream ends,
        // just before its owner drains pending signals. Fork (PF-11637 sync): an aborted run publishes no
        // `run-completed`. Its `run-aborted` is published at that point instead (after its abort broadcast
        // settled, before the owner's drain), so it ends a run another runtime ran here. The runtime that ran it
        // drains after its own pending-signal follow-up, which this drain would otherwise overtake.
        if ((data.type === 'run-completed' || (data.type === 'run-aborted' && !ranHere)) && !localLive) {
          if (ranHere) await this.#drainPendingIdleSignals(state, resolvedPubSub, key, data.runId);
          else await this.#drainPendingIdleSignalsAfterRun(state, resolvedPubSub, key, data.runId);
        }
        if (data.type !== 'run-suspended' || !suspendedRunEnded) {
          enqueueStatus(data.runId, eventStreamId, terminalStatus(data));
        }
        wake();
      }
    };

    let historyReadAt: number | undefined;
    /** Events published before this subscription started are backlog. */
    const subscribedAt = Date.now();
    const storedStreamIds = new Set<string>();
    const suspendedStreamIdsByRunId = new Map<string, string>();
    /** Each registered stream of a run, in the order this subscription learned of them. */
    const registeredSeqsByRunId = new Map<string, Map<string, RunHalfRegistration>>();
    let registrationOrder = 0;
    // Read lazily: creating the source id early changes this runtime's self-echo checks.
    const getLocalSourceId = () => this.#getSourceId();
    // Whether `a` is a later half of its run than `b`. `streamSeq` counts per process, so it
    // only orders streams from the same source. Across processes, storage ownership claims
    // order them by generation; pubsub leases carry no generation, so without both generations
    // fall back to the order the registrations reached this subscription.
    const isLaterHalf = (a: RunHalfRegistration, b: RunHalfRegistration) => {
      if (a.sourceId !== undefined && a.sourceId === b.sourceId) return a.streamSeq > b.streamSeq;
      if (a.generation !== undefined && b.generation !== undefined && a.generation !== b.generation) {
        return a.generation > b.generation;
      }
      return a.order > b.order;
    };
    /** Registered streams already matched to an explicit or legacy terminal event. */
    const terminalEventStreamIds = new Set<string>();
    /** Terminal deliveries whose lifecycle side effects completed successfully. */
    const handledTerminalEventIds = new Set<string>();
    /** Registration deliveries already handled by this subscription. */
    const handledRegistrationEventIds = new Set<string>();
    /** Suspended halves whose run has since resumed: their prompts are already answered. */
    const answeredStreamIds = new Set<string>();
    /** Suspensions storage reports as ended; a discard must not revive their prompt. */
    const storedEndedStreamIds = new Set<string>();
    // A run registering a later stream means its suspension was answered. A
    // lagging publisher can deliver that registration before the suspended
    // half's `run-suspended`, so check whichever arrives second. Only a later
    // stream answers: a resumed half that suspends again is still pending.
    function noteRunHalf(
      runId: string,
      registration?: {
        streamId: string;
        streamSeq: number;
        sourceId?: string;
        generation?: number;
        provisional?: boolean;
        tentative?: boolean;
      },
    ) {
      const registered = registeredSeqsByRunId.get(runId) ?? new Map<string, RunHalfRegistration>();
      if (registration) {
        const { streamId, streamSeq, sourceId, generation, provisional, tentative } = registration;
        // A stream's sequence never changes; a later sighting only fills in what an earlier one lacked,
        // and a registration replaces a placeholder sequence.
        const known = registered.get(streamId);
        const replacesPlaceholder = known?.provisional && !provisional;
        registered.set(
          streamId,
          known
            ? {
                ...known,
                streamSeq: replacesPlaceholder ? streamSeq : known.streamSeq,
                sourceId: known.sourceId ?? sourceId,
                generation: known.generation ?? generation,
                provisional: known.provisional && provisional,
                // Only a sighting that says whether the stream can still be discarded changes it.
                tentative: tentative === undefined ? known.tentative : known.tentative && tentative,
              }
            : { streamSeq, sourceId, generation, order: ++registrationOrder, provisional, tentative },
        );
        const settledStreamId = settledRunIds.get(runId);
        if (settledStreamId && settledStreamId !== registration.streamId) settledRunIds.delete(runId);
      }
      registeredSeqsByRunId.set(runId, registered);
      const suspendedStreamId = suspendedStreamIdsByRunId.get(runId);
      if (suspendedStreamId === undefined) return;
      const suspendedHalf = registered.get(suspendedStreamId);
      for (const [streamId, half] of registered) {
        if (streamId === suspendedStreamId || half.tentative) continue;
        if (suspendedHalf === undefined || isLaterHalf(half, suspendedHalf)) answeredStreamIds.add(suspendedStreamId);
      }
    }

    // The resumed half's registration can still be queued behind the suspended
    // half's parts; a local run already records which stream it moved to.
    const isAnsweredHalf = (runId: string, streamId: string) => {
      if (answeredStreamIds.has(streamId)) return true;
      // A run registers a later stream only after this one ended, so its
      // prompts were answered even if `run-suspended` hasn't arrived yet.
      const registered = registeredSeqsByRunId.get(runId);
      const half = registered?.get(streamId);
      if (half !== undefined && [...registered!.values()].some(other => !other.tentative && isLaterHalf(other, half))) {
        return true;
      }
      const current = state.threadRunsById.get(runId);
      // A local resume whose registration is still pending can be discarded, leaving this half parked.
      if (current?.replacedParkedRecord?.streamId === streamId) return false;
      return current !== undefined && current.streamId !== streamId && current.lifecycle !== 'suspended';
    };

    let eventTail = Promise.resolve();
    const queueEvent = (
      event: Parameters<EventCallback>[0],
      trustedRegistration?: AgentThreadRunRecord<any>,
      ack?: () => Promise<void>,
    ): Promise<void> => {
      if (done) return Promise.resolve();
      // Events are processed strictly in publish order, but each delivery is
      // acknowledged on its own outcome. Every delivered event is acked once it
      // has been inspected — including events this subscriber filters out —
      // because a persistent backend (Redis consumer groups) keeps unacked
      // deliveries pending for the lifetime of the subscription.
      const data = event.data as AgentThreadStreamRuntimeEvent | undefined;
      const terminal =
        data?.type === 'run-failed' ||
        data?.type === 'run-completed' ||
        data?.type === 'run-aborted' ||
        data?.type === 'run-suspended';
      const processed = eventTail.then(async () => {
        if (done) return;
        // Upstream (#25641): a redelivered terminal event is handled once.
        if (terminal && handledTerminalEventIds.has(event.id)) return;
        await handleEvent(event, trustedRegistration);
        if (terminal) handledTerminalEventIds.add(event.id);
      });
      // The tail must survive a failed event so later events still run.
      eventTail = processed.then(
        () => {},
        () => {},
      );
      // Returned rejection lets the backend nack and redeliver.
      return processed.then(() => ack?.());
    };

    const onEvent: EventCallback = (event, ack) => {
      if (done) return;
      return queueEvent(event, undefined, ack);
    };

    const registrationListener: ThreadRegistrationListener = (registration, trustedRecord) => {
      if (done) return;
      void queueEvent(
        {
          type: registration.type,
          id: `local-registration:${registration.streamId}`,
          createdAt: new Date(),
          runId: registration.runId,
          data: registration,
        },
        trustedRecord,
      ).catch(() => {});
    };

    const control = this.#ensureThreadControlSubscription(state, resolvedPubSub, key);
    control.references++;
    control.observers++;
    try {
      await control.ready;
      // Initial history can't cover a remote run's unsaved output, so read it
      // back from the event cache; history filtering drops what storage holds.
      if (options.withInitialHistory) await resolvedPubSub.subscribeWithReplay(topic, onEvent);
      else await resolvedPubSub.subscribe(topic, onEvent);
    } catch (error) {
      control.references--;
      control.observers--;
      this.#releaseUnusedThreadControlSubscription(state, key);
      throw error;
    }

    // Subscribe first, then load: parts published while history loads are held
    // by the subscription and filtered against it, so nothing falls in the gap.
    let historyChunk: ThreadHistoryChunk | undefined;
    let historyFilter: ((part: unknown, runId: string) => boolean) | undefined;
    let restoredApprovalChunks: ReturnType<typeof toolCallApprovalChunkFromStored>[] = [];
    if (options.withInitialHistory) {
      // Events already processed were published before this read, so any run
      // they completed is in storage.
      await eventTail;
      historyReadAt = Date.now();
      try {
        const history = await this.#loadThreadHistory(agent, options);
        // Only activeRunId depends on the lease backend, so it must not decide whether the subscription opens.
        // All reads share one renewal interval; a stalled or failing backend falls back to this process's view.
        const unreachable = Symbol('unreachable');
        let giveUp: ReturnType<typeof setTimeout> | undefined;
        let expired = false;
        const deadline = new Promise<typeof unreachable>(
          resolve =>
            (giveUp = setTimeout(() => {
              expired = true;
              resolve(unreachable);
            }, AGENT_THREAD_LEASE_RENEW_INTERVAL_MS)),
        );
        let leaseError: unknown;
        const readOwner = async (): Promise<string | null | undefined | typeof unreachable> => {
          if (hasFallbackLeaseProvider) return activeRunId();
          if (this.#isLeaseReadStalled(leaseProvider, key)) return unreachable;
          const read = leaseProvider.getLeaseOwner(key);
          let settled = false;
          let reply: { owner: string | null | undefined } | undefined;
          void read.then(
            owner => {
              settled = true;
              reply = { owner };
            },
            () => (settled = true),
          );
          const owner = await Promise.race([
            read.catch((error): typeof unreachable => {
              leaseError = error;
              return unreachable;
            }),
            deadline.then((timedOut): typeof unreachable => {
              if (!settled) this.#noteStalledLeaseRead(leaseProvider, key, read);
              return timedOut;
            }),
          ]);
          // A read that answered by the time the deadline fired still wins, even when the deadline settles the race.
          return owner === unreachable && reply ? reply.owner : owner;
        };
        let leaseOwner: string | null | undefined | typeof unreachable;
        let localOwner = false;
        try {
          leaseOwner = await readOwner();
          for (let attempt = 0; attempt < 3 && leaseOwner !== unreachable; attempt++) {
            const tail = eventTail;
            await tail;
            // The deadline passed while earlier events were processed: keep the last answer rather than
            // issue a read that would get no time and be noted as a stall on a healthy backend.
            if (expired) break;
            const nextOwner = await readOwner();
            // A re-read that got no answer in the time left keeps the answer the backend already gave.
            if (nextOwner === unreachable) break;
            const stable = nextOwner === leaseOwner && tail === eventTail;
            leaseOwner = nextOwner;
            if (stable) break;
          }
        } finally {
          clearTimeout(giveUp);
        }
        if (leaseOwner === unreachable) {
          agent.__getLogger?.()?.warn('Could not read the thread lease owner for initial history; using local state', {
            threadId: options.threadId,
            resourceId: options.resourceId,
            error: leaseError ?? `no answer within ${AGENT_THREAD_LEASE_RENEW_INTERVAL_MS}ms`,
          });
          leaseOwner = activeRunId();
          localOwner = true;
        }
        // Only an owner read from the lease backend is encoded; a local run id round-trips unchanged.
        const ownerRunId =
          leaseOwner && !hasFallbackLeaseProvider && !localOwner ? threadLeaseRunId(leaseOwner) : leaseOwner;
        const endedUnderRetake =
          !!leaseOwner && !!ownerRunId && isRetakeLeaseOwner(leaseOwner) && replayedEndedRunIds.has(ownerRunId);
        const snapshotRunId = ownerRunId && !settledRunIds.has(ownerRunId) && !endedUnderRetake ? ownerRunId : null;
        historyChunk = {
          type: 'thread-history',
          runId: '',
          from: ChunkFrom.AGENT,
          payload: { ...history, activeRunId: snapshotRunId },
        };
        const storedHistoryFilter = createThreadHistoryFilter(history.messages);
        historyFilter = storedHistoryFilter;
        restoredApprovalChunks = await this.#restoreStoredPendingApprovals(agent, options, history.messages, state);
        if (restoredApprovalChunks.length > 0) {
          const restoredToolCallIds = new Set(restoredApprovalChunks.map(chunk => chunk.payload.toolCallId));
          // A still-live remote run may replay the same prompt; the rebuilt
          // card already covers it.
          historyFilter = (part, runId) => {
            const allowed = storedHistoryFilter(part, runId);
            const typed = part as { type?: unknown; payload?: { toolCallId?: unknown } } | undefined;
            return (
              allowed && !(typed?.type === 'tool-call-approval' && restoredToolCallIds.has(typed.payload?.toolCallId))
            );
          };
        }
        // Upstream (#28204): messages already in history are settled; no pending card for them.
        for (const message of history.messages) settledSignalIds.add(message.id);
      } catch (error) {
        control.references--;
        control.observers--;
        this.#releaseUnusedThreadControlSubscription(state, key);
        await resolvedPubSub.unsubscribe(topic, onEvent).catch(() => {});
        throw error;
      }
    }

    const removeRegistrationListener = this.#registerThreadRegistrationListener(
      resolvedPubSub,
      key,
      registrationListener,
    );

    const resolvingStore = this.#threadSignalsStore(state, key, agent);
    const signalsStore = resolvingStore instanceof Promise ? await resolvingStore : resolvingStore;
    let storedPending: CreatedAgentSignal[] = [];
    if (signalsStore) {
      try {
        const rows = await signalsStore.store.listPendingSignals({ threadId: signalsStore.threadId });
        const current = activeRunId();
        const local = current ? state.threadRunsById.get(current) : undefined;
        const remote = state.remoteStreamIdentityByThread.get(key);
        const binding = local
          ? local.runtimeBindingId
          : remote && remote.runId === current && remote.streamId === state.activeThreadStreamIds.get(key)
            ? remote.runtimeBindingId
            : undefined;
        storedPending = storedRowsToSignals(
          rows,
          (id, error) =>
            agent.__getLogger?.()?.warn('Skipped a stored agent signal this version cannot read', {
              threadId: options.threadId,
              resourceId: options.resourceId,
              signalId: id,
              error,
            }),
          { runId: current, runtimeBindingId: binding },
        );
      } catch (error) {
        agent.__getLogger?.()?.warn('Could not read the pending input of the thread for its history', {
          threadId: options.threadId,
          resourceId: options.resourceId,
          error,
        });
      }
    }
    const currentRunId = activeRunId();
    // Pending input is not in saved history or a finished-step stream buffer.
    // A storage-backed thread's pending input is its stored rows, plus what was sent while its run was only reserved.
    const pendingInput = signalsStore
      ? [...storedPending, ...this.#queuedSignals(state, key)]
      : this.#queuedSignals(state, key);
    for (const signal of pendingInput) {
      const chunk = this.#pendingUserMessageChunk(currentRunId ?? '', signal, 'pending');
      if (chunk) enqueuePresentation(chunk);
    }
    for (const pending of state.pendingIdleSignalsByThread.get(key) ?? []) {
      const chunk = this.#pendingUserMessageChunk(currentRunId ?? pending.runId, pending.signal, 'queued');
      if (chunk) enqueuePresentation(chunk);
    }
    // An aborted run stays active until it terminalizes, but its lifecycle already
    // ended for earlier subscribers. Seeding it here would replay that run.
    const currentRecord =
      currentRunId && !state.abortedRunIds.has(currentRunId) ? state.threadRunsById.get(currentRunId) : undefined;
    if (currentRecord) {
      localStreamIds.add(currentRecord.streamId);
      acceptedLeaseOwnersByStreamId.set(currentRecord.streamId, currentRecord.leaseOwner);
      acceptedStreamSeqByStreamId.set(currentRecord.streamId, currentRecord.streamSeq);
      registerEagerAbortListener(currentRecord.runId, currentRecord.streamId);
      enqueueRun(currentRecord);
    }

    const unsubscribe = () => {
      if (done) return;
      done = true;
      removeRegistrationListener();
      for (const timer of remoteRunLeaseTimers.values()) clearTimeout(timer);
      remoteRunLeaseTimers.clear();
      remoteRunLeaseWatchTokens.clear();
      remoteRunSuspensionPrompts.clear();
      control.references--;
      control.observers--;
      // With no observer left, remote terminal events go unseen: stop trusting
      // these runs as signal targets until a live registration confirms them.
      if (!control.observers) {
        for (const [runId, runKey] of state.remoteThreadKeysByRunId) {
          if (runKey === key) state.unobservedRemoteRunIds.add(runId);
        }
      }
      this.#releaseUnusedThreadControlSubscription(state, key);
      void resolvedPubSub.unsubscribe(topic, onEvent).catch(() => {});
      clearAbortDrainTimer();
      for (const streamId of [...eagerAbortListenersByStreamId.keys()]) removeEagerAbortListener(streamId);
      // Cancel current reader so the generator's inner loop breaks.
      if (currentReader) {
        try {
          void currentReader.cancel().catch(() => {
            // Cancellation is best-effort during unsubscribe.
          });
        } catch {
          // Cancellation is best-effort during unsubscribe.
        }
      }
      const error = new AgentThreadOutputDrainError(
        'subscription-closed',
        'Thread subscription closed before output drain completed',
      );
      for (const [output] of outputDrainWaiters) rejectOutputDrain(output as MastraModelOutput<unknown>, error);
      for (const [output] of streamDrainWaiters) rejectStreamDrain(output as MastraModelOutput<unknown>, error);
      wake();
    };

    function* takePresentations() {
      while (presentations.length) {
        const chunk = presentations.shift()!;
        if (chunk.type === 'data-user-message-pending' && settledSignalIds.has(chunk.data.id)) continue;
        if (!isSignalChunkExcluded(chunk, options.hideSignals)) yield chunk;
      }
    }

    return {
      activeRunId,
      __getCurrentRunRequestContext: () => {
        const record = activeReaderStreamId ? state.threadRunsByStreamId.get(activeReaderStreamId) : undefined;
        return record ? record.streamOptions.requestContext : currentRunRequestContext;
      },
      abort: abortOptions => {
        const abort = { ...options, ...abortOptions };
        // A parked storage-backed run is closed as the agent's own abort closes it.
        return this.abortThread(
          abort,
          resolvedPubSub,
          abort.localOnly ? undefined : runId => this.#closeStoredRunOf(state, runId)?.(runId),
        );
      },
      unsubscribe,
      _waitForOutputDrain: waitForOutputDrain,
      _resumedToolTerminals: output => this.#resumedToolTerminals.get(output),
      _hasRestoredDecline: (runId, toolCallId) =>
        state.latestSegmentRestoredDeclines.get(runId)?.has(toolCallId) === true,
      stream: (async function* () {
        try {
          if (historyChunk) yield historyChunk;
          for (const chunk of restoredApprovalChunks) yield chunk;
          while (!done || pendingRuns.length > 0 || presentations.length > 0 || statuses.length > 0) {
            for (let i = 0; i < statuses.length;) {
              const status = statuses[i]!;
              if (pendingRuns.some(run => run.streamId === status.streamId)) {
                i++;
                continue;
              }
              statuses.splice(i, 1);
              const failureYielded = failureYieldedStreamIds.delete(status.streamId);
              if (supersededStreamIds.has(status.streamId)) continue;
              if (status.chunk.payload.status === 'suspended' && isAnsweredHalf(status.chunk.runId, status.streamId))
                continue;
              if (status.failure && !failureYielded) yield status.failure as ChunkType<OUTPUT>;
              yield status.chunk;
            }
            yield* takePresentations();
            const parkedAbortRunId = parkedPromptAbortRunIds.shift();
            if (parkedAbortRunId !== undefined) {
              yield { type: 'abort', runId: parkedAbortRunId } as any;
              continue;
            }
            if (pendingRuns.length === 0) {
              // Presentation draining can yield while a terminal event wakes us.
              if (statuses.length > 0 || presentations.length > 0 || done) continue;
              await new Promise<void>(resolve => waiters.push(resolve));
              continue;
            }
            let run = pendingRuns.shift();
            if (!run) continue;
            const displaced = state.displacedRecords.get(run);
            if (isSuperseded(run.runId, run.generation) || displaced) {
              abortedPendingStreamIds.delete(run.streamId);
              if (displaced === 'aborted' && !isSuperseded(run.runId, run.generation)) {
                yield { type: 'abort', runId: run.runId } as any;
              }
              run = undefined;
              continue;
            }
            // A local run can be read before its `run-registered` event arrives.
            noteGeneration(run.runId, run.streamId, run.generation, run.supersedes);
            noteRunHalf(run.runId, {
              streamId: run.streamId,
              streamSeq: run.streamSeq,
              // Remote runs pass through here too; only a local run is this process's own stream.
              sourceId: run.createSubscriberStream ? getLocalSourceId() : undefined,
              generation: run.generation,
              // A remote run seen before its registration carries a placeholder sequence.
              provisional: !run.createSubscriberStream,
              // A local resume whose registration is still pending can be discarded. Reading a remote run says nothing
              // about whether it ran; its own parts and end events do.
              tentative: run.createSubscriberStream ? run.replacedParkedRecord !== undefined : undefined,
            });
            // Local registered runs expose createSubscriberStream, while remote runs are
            // already per-subscription streams. Do not silently skip locked streams here:
            // a locked fallback stream means a caller is sharing a non-multicast stream.
            const subscriberStream = run.createSubscriberStream?.() ?? run.output.fullStream;
            const reader = subscriberStream.getReader();
            currentReader = reader as ReadableStreamDefaultReader<any>;
            activeReaderRunId = run.runId;
            activeReaderStreamId = run.streamId;
            const stopReading = {
              streamId: run.streamId,
              stop: () => {
                try {
                  void reader.cancel();
                } catch {}
              },
            };
            const readers = state.runStreamReaders.get(run.runId) ?? new Set();
            readers.add(stopReading);
            state.runStreamReaders.set(run.runId, readers);
            currentRunRequestContext = run.streamOptions.requestContext;
            if (remoteRuns.has(run.streamId)) startRemoteRunLeaseWatch(run.runId, run.streamId);
            let readerReleased = false;
            let fullyDrained = false;
            let pendingAuthoritativeAbortPart: any;
            const currentRunId = run.runId;
            const partWithRunId = (part: any) =>
              part && typeof part === 'object' && !('runId' in part) ? { ...part, runId: currentRunId } : part;
            const acceptSourceTerminal = (output: MastraModelOutput<unknown>) => {
              abortTerminalPending = false;
              clearAbortDrainTimer();
              // Every model-visible part has crossed this generator once the
              // terminal below is delivered. Mark the barrier before pausing
              // at `yield`; otherwise a caller awaiting `_waitForOutputDrain()`
              // immediately after consuming it would deadlock.
              fullyDrained = true;
              markOutputStreamDrained(output);
              // Drain non-visible trailers in the background to prevent
              // upstream backpressure while serving subsequent runs.
              readerReleased = true;
              void (async () => {
                try {
                  while (true) {
                    const { done: d } = await reader.read();
                    if (d) break;
                  }
                } catch {
                  // Background trailer draining is best-effort.
                }
                reader.releaseLock();
              })();
            };
            // A `start` covered by stored history is held back and sent before the
            // first live part of this stream, so a mid-run joiner sees the run begin.
            let heldStart: unknown;
            let pendingRead: ReturnType<typeof reader.read> | undefined;
            try {
              while (true) {
                yield* takePresentations();
                if (done) break;
                pendingRead ??= reader.read();
                let notify!: () => void;
                const awakened = new Promise<void>(resolve => {
                  notify = resolve;
                  waiters.push(notify);
                });
                const next = await Promise.race([
                  pendingRead.then(value => ({ kind: 'part' as const, value })),
                  awakened.then(() => ({ kind: 'wake' as const })),
                ]);
                const waiterIndex = waiters.indexOf(notify);
                if (waiterIndex !== -1) waiters.splice(waiterIndex, 1);
                if (next.kind === 'wake') continue;
                pendingRead = undefined;
                const { value: part, done: streamDone } = next.value;
                const deliveredSignalId = userMessageSignalId(part);
                if (deliveredSignalId) settledSignalIds.add(deliveredSignalId);
                if (streamDone) {
                  // A natural close, or the deliberate bounded abort fallback,
                  // means no later part can cross this subscriber view. Only an
                  // explicit subscription teardown leaves the segment un-drained.
                  fullyDrained = !done;
                  break;
                }
                const typedPart = part as any;
                const toolCallId =
                  typedPart?.payload && typeof typedPart.payload.toolCallId === 'string'
                    ? typedPart.payload.toolCallId
                    : undefined;
                const activeToolCallIds = activeToolCallIdsByRunId.get(run.runId) ?? new Set<string>();
                if (typedPart.type === 'tool-call' && toolCallId !== undefined && !abortTerminalPending) {
                  activeToolCallIds.add(toolCallId);
                  activeToolCallIdsByRunId.set(run.runId, activeToolCallIds);
                }
                const isSettlingActiveTool =
                  (typedPart.type === 'tool-result' || typedPart.type === 'tool-error') &&
                  toolCallId !== undefined &&
                  activeToolCallIds.has(toolCallId);
                if (isSettlingActiveTool) {
                  activeToolCallIds.delete(toolCallId!);
                  if (activeToolCallIds.size === 0) activeToolCallIdsByRunId.delete(run.runId);
                }
                const finishReason = typedPart.finishReason ?? typedPart.payload?.finishReason;
                const sourceTerminal =
                  typedPart.type === 'error' ||
                  typedPart.type === 'abort' ||
                  typedPart.type === 'tripwire' ||
                  (typedPart.type === 'finish' && finishReason !== 'tool-calls');
                const authoritativeAbortTerminal = typedPart.type === 'abort';
                // `run-aborted` is a hard stop. During its bounded drain grace,
                // surface only terminals for tools that were already visible
                // before the abort, plus the source's matching abort boundary.
                // Some providers emit their source `abort` before an in-flight
                // tool observes cancellation. Hold that boundary until the
                // already-visible tool settles (or the bounded reader cancel
                // closes the source) so the authoritative tool payload is not
                // discarded as a trailer.
                const deferAuthoritativeAbort =
                  abortTerminalPending && authoritativeAbortTerminal && activeToolCallIds.size > 0;
                if (deferAuthoritativeAbort && pendingAuthoritativeAbortPart === undefined) {
                  pendingAuthoritativeAbortPart = typedPart;
                }
                const visibleAfterAbort = isSettlingActiveTool || authoritativeAbortTerminal;
                const shouldYieldPart = (!abortTerminalPending || visibleAfterAbort) && !deferAuthoritativeAbort;
                const acceptedSourceTerminal =
                  sourceTerminal && (!abortTerminalPending || (authoritativeAbortTerminal && !deferAuthoritativeAbort));
                if (acceptedSourceTerminal) {
                  // A matching source abort supersedes the synthetic fallback
                  // once every visible tool has settled. Competing terminals
                  // after `run-aborted` remain filtered until close/cancellation.
                  acceptSourceTerminal(run.output);
                }
                if (shouldYieldPart) {
                  const visiblePart = partWithRunId(typedPart);
                  if (
                    !isSignalChunkExcluded(visiblePart, options.hideSignals) &&
                    !storedStreamIds.has(run.streamId) &&
                    !(
                      (typedPart?.type === 'tool-call-approval' || typedPart?.type === 'tool-call-suspended') &&
                      isAnsweredHalf(run.runId, run.streamId)
                    ) &&
                    (!historyFilter || historyFilter(typedPart, run.runId))
                  ) {
                    // A `start` covered by stored history is held back and sent
                    // before the first live part, so a mid-run joiner sees the
                    // run begin.
                    const isPrompt =
                      typedPart?.type === 'tool-call-approval' || typedPart?.type === 'tool-call-suspended';
                    if (heldStart !== undefined && typedPart?.type !== 'start' && !isPrompt) {
                      yield heldStart;
                    }
                    if (!isPrompt) heldStart = undefined;
                    else parkedPromptRunIds.add(run.runId);
                    // Its outcome then does not repeat why it failed.
                    if (typedPart?.type === 'error' && options.withRunStatus) failureYieldedStreamIds.add(run.streamId);
                    yield visiblePart;
                  } else if (typedPart?.type === 'start' && historyFilter && !storedStreamIds.has(run.streamId)) {
                    heldStart = visiblePart;
                  }
                }
                if (typedPart.type === 'error' || typedPart.type === 'abort' || typedPart.type === 'tripwire') {
                  parkedPromptRunIds.delete(run.runId);
                }
                if (
                  abortTerminalPending &&
                  pendingAuthoritativeAbortPart !== undefined &&
                  activeToolCallIds.size === 0
                ) {
                  const abortPart = pendingAuthoritativeAbortPart;
                  pendingAuthoritativeAbortPart = undefined;
                  acceptSourceTerminal(run.output);
                  yield partWithRunId(abortPart);
                  break;
                }
                if (done || acceptedSourceTerminal) break;
              }
              // A source that closed without its own terminal still needs an
              // abort boundary. This covers both a prompt authoritative tool
              // error followed by close and the bounded cancellation fallback.
              // Upstream (#27632): a stream whose run was aborted before this subscriber read it ends with an abort.
              const abortedWhilePending = abortedPendingStreamIds.delete(run.streamId);
              if (!readerReleased && !done && (abortTerminalPending || abortedWhilePending)) {
                // No later part can cross this subscriber once the source has
                // closed/cancelled, so certify stream drain before yielding.
                // An async generator pauses at `yield`; delaying the mark until
                // `finally` would deadlock callers that await the drain barrier
                // immediately after consuming this terminal.
                fullyDrained = true;
                markOutputStreamDrained(run.output);
                const abortReason = abortReasonsByStreamId.get(run.streamId);
                abortReasonsByStreamId.delete(run.streamId);
                const abortPart = pendingAuthoritativeAbortPart ?? {
                  type: 'abort',
                  runId: run.runId,
                  ...(abortReason ? { payload: { reason: abortReason } } : {}),
                };
                pendingAuthoritativeAbortPart = undefined;
                yield partWithRunId(abortPart);
                abortTerminalPending = false;
              }
            } finally {
              clearAbortDrainTimer();
              abortTerminalPending = false;
              activeToolCallIdsByRunId.delete(run.runId);
              readers.delete(stopReading);
              if (readers.size === 0 && state.runStreamReaders.get(run.runId) === readers) {
                state.runStreamReaders.delete(run.runId);
              }
              stopRemoteRunLeaseWatch(run.streamId);
              currentReader = null;
              activeReaderRunId = null;
              activeReaderStreamId = null;
              currentRunRequestContext = undefined;
              if (!readerReleased) {
                reader.releaseLock();
              }
              if (fullyDrained) {
                if (!streamDrainedOutputs.has(run.output)) markOutputStreamDrained(run.output);
              } else {
                rejectOutputDrain(
                  run.output,
                  new AgentThreadOutputDrainError(
                    'stream-stopped',
                    'Thread subscription stopped before output drain completed',
                  ),
                );
              }
              // The suspended generator otherwise retains the finished record while idle.
              run = undefined;
            }
          }
        } finally {
          unsubscribe();
        }
      })(),
    };
  }

  sendMessage<OUTPUT = unknown>(
    agent: Agent<any, any, any, any>,
    message: AgentMessageInput,
    target: SendAgentMessageOptions<OUTPUT>,
    pubsub?: PubSub,
  ): SendAgentMessageResult<OUTPUT> {
    return this.sendSignal<OUTPUT>(agent, this.#createMessageSignalInput(message), target, pubsub);
  }

  subscribeThreadEvents(
    agent: Agent<any, any, any, any>,
    scope: SubscribeAgentThreadEventsOptions,
    listener: AgentThreadEventListener,
    pubsub?: PubSub,
  ): () => void {
    const state = this.#getState(pubsub);
    const registration: ThreadEventListenerRegistration = { ...scope, agent, listener, lastCount: 0 };
    const count = this.#queuedMessageCount(state, registration);
    registration.lastCount = count;
    state.threadEventListeners.add(registration);
    try {
      listener({ type: 'queue-count-changed', count });
    } catch {
      // One listener that throws must not break its own registration flow.
    }
    let subscribed = true;
    return () => {
      if (!subscribed) return;
      subscribed = false;
      state.threadEventListeners.delete(registration);
    };
  }

  /**
   * Cancel queued input of a thread. Resolves once the stored part, if any,
   * answered: a signal a run already took into its transcript is not
   * cancelled.
   */
  async cancelQueuedMessages(
    agent: Agent<any, any, any, any>,
    target: CancelQueuedAgentMessagesOptions,
    pubsub?: PubSub,
  ): Promise<CancelQueuedAgentMessagesResult> {
    const state = this.#getState(pubsub);
    const key = this.#threadKey(target.resourceId, target.threadId);
    const hasSignalIds = Array.isArray((target as { signalIds?: unknown }).signalIds);
    const hasQueueOwnerId = typeof (target as { queueOwnerId?: unknown }).queueOwnerId === 'string';
    if (hasSignalIds === hasQueueOwnerId) {
      throw new Error('cancelQueuedMessages requires exactly one of signalIds or queueOwnerId');
    }
    if (hasSignalIds) {
      const signalIds = new Set(target.signalIds);
      const { cancelledSignalIds, stored } = this.#cancelPendingSignals(
        state,
        key,
        signalIds,
        pubsub,
        this.#threadSignalsStore(state, key, agent),
      );
      if (!stored) {
        this.#publish(pubsub, key, { type: 'signals-cancelled', signalIds: [...signalIds] });
        if (cancelledSignalIds.length) {
          this.#notifyThreadEvents(state);
        }
        return { cancelledSignalIds };
      }
      if (cancelledSignalIds.length) this.#notifyThreadEvents(state);
      // The rows are cancelled here before the process holding the run hears of it, so the ids this call
      // cancelled are the ones it lists; that process then finds nothing left to cancel in the store.
      let storeIds: string[];
      try {
        storeIds = await stored;
      } finally {
        this.#publish(pubsub, key, { type: 'signals-cancelled', signalIds: [...signalIds] });
      }
      return {
        cancelledSignalIds: [...cancelledSignalIds, ...storeIds.filter(id => !cancelledSignalIds.includes(id))],
      };
    }
    const matches = (pending: PendingIdleSignal<any>) =>
      pending.agent === agent && pending.queueOwnerId === target.queueOwnerId;
    const forwardedIds = [...(state.forwardedIdleSignalsByThread.get(key) ?? [])]
      .filter(([, entry]) => matches(entry.pendingIdle))
      .map(([signalId]) => signalId);
    const cancelledSignalIds = this.#cancelIdleSignals(state, key, matches);
    this.#publishCancelledUserMessages(pubsub, key, cancelledSignalIds);
    // The owner may hold a forwarded copy in its own queue.
    if (forwardedIds.length) this.#publish(pubsub, key, { type: 'signals-cancelled', signalIds: forwardedIds });
    if (cancelledSignalIds.length > 0) this.#notifyThreadEvents(state);
    return { cancelledSignalIds };
  }

  #cancelIdleSignals(
    state: AgentThreadRuntimeState,
    key: string,
    matches: (pending: PendingIdleSignal<any>) => boolean,
  ): string[] {
    const cancelledSignalIds: string[] = [];
    const queue = state.pendingIdleSignalsByThread.get(key);
    if (queue) {
      const remaining = queue.filter(pending => {
        if (!matches(pending)) return true;
        cancelledSignalIds.push(pending.signal.id);
        this.#markIdleMessageCancelled(state, key, pending);
        return false;
      });
      if (remaining.length === 0) state.pendingIdleSignalsByThread.delete(key);
      else state.pendingIdleSignalsByThread.set(key, remaining);
    }

    const draining = state.drainingIdleSignalsByThread.get(key);
    if (draining && matches(draining) && !draining.cancelled) {
      draining.cancelled = true;
      cancelledSignalIds.push(draining.signal.id);
      this.#markIdleMessageCancelled(state, key, draining);
    }

    for (const [signalId, entry] of state.forwardedIdleSignalsByThread.get(key) ?? []) {
      if (!matches(entry.pendingIdle)) continue;
      this.#settleForwardedIdleSignal(state, key, signalId);
      entry.pendingIdle.cancelled = true;
      cancelledSignalIds.push(signalId);
      this.#markIdleMessageCancelled(state, key, entry.pendingIdle);
    }
    return cancelledSignalIds;
  }

  #cancelPendingSignals(
    state: AgentThreadRuntimeState,
    key: string,
    signalIds?: ReadonlySet<string>,
    pubsub?: PubSub,
    store?: ThreadSignalsStore | Promise<ThreadSignalsStore | undefined>,
    /** The run the cancel acts for: the store deletes nothing once the thread's signal run is another run. */
    forRunId?: string,
  ): { cancelledSignalIds: string[]; stored?: Promise<string[]> } {
    const matches = (signal: CreatedAgentSignal) => signalIds === undefined || signalIds.has(signal.id);
    const cancelled = new Set<string>();
    for (const queues of [state.preRunSignalsByThread, state.pendingSignalsByThread]) {
      const queue = queues.get(key);
      if (!queue) continue;
      const remaining = queue.filter(signal => {
        if (!matches(signal)) return true;
        cancelled.add(signal.id);
        return false;
      });
      if (remaining.length) queues.set(key, remaining);
      else queues.delete(key);
    }
    this.#forgetRunScopedSignals(state, key, cancelled);
    const draining = state.drainingPendingSignalsByThread.get(key);
    const stored = store
      ? this.#cancelStoredPendingSignals(state, key, store, signalIds, draining, pubsub, forRunId)
      : undefined;
    if (
      draining &&
      !draining.cancelled &&
      matches(draining.signal) &&
      (!draining.handedOff || signalIds === undefined)
    ) {
      draining.cancelled = true;
      if (!draining.handedOff) cancelled.add(draining.signal.id);
    }
    // A claimed-owner message joined a run in flight: a retry must learn it was cancelled.
    for (const id of cancelled) {
      const queued = state.claimedQueuedMessages.get(claimedQueuedMessageKey(key, id));
      if (!queued) continue;
      queued.cancelled = true;
      if (queued.identity && queued.runId) this.#markAcceptedMessageCancelled(state, queued.identity, queued.runId);
    }
    for (const id of this.#cancelIdleSignals(state, key, pending => matches(pending.signal))) cancelled.add(id);
    const control = state.threadControlSubscriptions.get(key);
    for (const id of cancelled) control?.admittedSignalIds.add(id);
    this.#publishCancelledUserMessages(pubsub, key, [...cancelled]);
    // Callers that don't wait for the store must not see a failed store call as an unhandled rejection.
    void stored?.catch(() => {});
    return { cancelledSignalIds: [...cancelled], stored };
  }

  /**
   * The stored part of a cancellation: delete what no run has taken yet,
   * behind this process's earlier writes for the thread, and announce only
   * what the store deleted. A follow-up already started with a signal as its
   * input keeps it.
   */
  async #cancelStoredPendingSignals(
    state: AgentThreadRuntimeState,
    key: string,
    resolving: ThreadSignalsStore | Promise<ThreadSignalsStore | undefined>,
    signalIds: ReadonlySet<string> | undefined,
    draining: { signal: CreatedAgentSignal; handedOff: boolean } | undefined,
    pubsub: PubSub | undefined,
    forRunId: string | undefined,
  ): Promise<string[]> {
    // Joins the thread's writes before anything is awaited, so a send made after this call is never deleted by it.
    const deleted = await state.storedSignals.runWrite(key, async () => {
      const store = await resolving;
      if (!store) return [];
      // An end-of-run check may have chosen its follow-up's input since this call: that choice is made in the
      // link before this one, so it is visible here.
      const current = state.drainingPendingSignalsByThread.get(key);
      if (
        current &&
        current !== draining &&
        !current.handedOff &&
        !current.cancelled &&
        (signalIds === undefined || signalIds.has(current.signal.id))
      ) {
        current.cancelled = true;
      }
      const started = current?.handedOff ? current.signal.id : undefined;
      const ids = signalIds
        ? [...signalIds]
        : (await store.store.listPendingSignals({ threadId: store.threadId })).map(row => row.id);
      const cancellable = ids.filter(id => id !== started);
      return cancellable.length
        ? store.store.cancelPendingSignals({ threadId: store.threadId, ids: cancellable, forRunId })
        : [];
    });
    // A follow-up that had not started when this was called is cancelled synchronously; its row is only deleted here.
    const fresh = deleted.filter(id => id !== draining?.signal.id || draining.handedOff);
    for (const id of fresh) {
      const queued = state.claimedQueuedMessages.get(claimedQueuedMessageKey(key, id));
      if (queued) {
        queued.cancelled = true;
        if (queued.identity && queued.runId) this.#markAcceptedMessageCancelled(state, queued.identity, queued.runId);
      }
      state.threadControlSubscriptions.get(key)?.admittedSignalIds.add(id);
    }
    this.#publishCancelledUserMessages(pubsub, key, fresh);
    if (fresh.length) this.#notifyThreadEvents(state);
    return deleted;
  }

  queueMessage<OUTPUT = unknown>(
    agent: Agent<any, any, any, any>,
    message: AgentMessageInput,
    target: QueueAgentMessageOptions<OUTPUT>,
    pubsub?: PubSub,
  ): QueueAgentMessageResult<OUTPUT> {
    return this.queueSignal<OUTPUT>(agent, this.#createMessageSignalInput(message), target, pubsub);
  }

  /**
   * Queues a signal to start a new run after the active thread run completes, or wakes the
   * thread immediately when it is idle. Unlike `sendSignal`, it never joins the active run.
   */
  queueSignal<OUTPUT = unknown>(
    agent: Agent<any, any, any, any>,
    signalInput: AgentSignal,
    target: QueueAgentSignalOptions<OUTPUT>,
    pubsub?: PubSub,
  ): QueueAgentSignalResult<OUTPUT> {
    // PF-5928 option A: queued signals reach the drain without sendSignal, so refuse a
    // malformed fork lineage here too.
    if (forkSignalLineage(signalInput, (target as { streamOptions?: unknown }).streamOptions) === 'invalid') {
      throw forkSignalLineageError();
    }
    const state = this.#getState(pubsub);
    const acceptedAt = new Date();
    let key: string | undefined;
    let runId = target.runId;
    let activeRecord: AgentThreadRunRecord<any> | undefined;

    if (target.resourceId && target.threadId) {
      key = this.#threadKey(target.resourceId, target.threadId);
      let activeRunId = state.activeThreadRunIds.get(key);
      activeRecord = activeRunId ? state.threadRunsById.get(activeRunId) : undefined;
      if (activeRecord && !this.#isThreadBlockingRun(state, activeRecord)) {
        state.activeThreadRunIds.delete(key);
        activeRecord = undefined;
      }
      if (activeRunId && !activeRecord && this.#isSweptLeaseOwner(state, activeRunId)) {
        // A run the TTL sweep evicted never completes here to drain the idle queue;
        // let sendSignal decide from the lease instead.
        state.activeThreadRunIds.delete(key);
        state.activeThreadStreamIds.delete(key);
        activeRunId = undefined;
      }
      runId ??= activeRunId;
    }

    if (runId) {
      activeRecord ??= state.threadRunsById.get(runId);
      if (activeRecord) {
        key ??= this.#threadKey(activeRecord.resourceId, activeRecord.threadId);
      }
    }

    this.#assertRunTargetOwner(state, target);
    const resourceId = target.resourceId ?? activeRecord?.resourceId;
    const threadId = target.threadId ?? activeRecord?.threadId;
    if (!resourceId || !threadId) {
      throw new Error('resourceId and threadId are required to queue a message');
    }

    key ??= this.#threadKey(resourceId, threadId);
    const signal = createSignal({
      ...signalInput,
      id: signalInput.id ?? this.#generateSignalMessageId(agent, { resourceId, threadId }),
      acceptedAt,
    });
    // Preserve explicit cancellation, but don't inherit the active run's signal.
    const baseQueuedStreamOptions = target.ifIdle?.streamOptions ?? {
      ...activeRecord?.streamOptions,
      abortSignal: undefined,
    };
    const queuedScopes = resolveThreadTargetScopes(target, { resourceId, threadId }, agent.getMastraInstance?.());
    // A queued run naming scopes holds exactly those (they already include
    // `ifIdle.streamOptions.scopes`), never the active run's it would otherwise fall back to.
    // Falling back to the active run's options, drop what pins them to that run's scopes:
    // its request context carries them, and a durable agent skips re-resolving options
    // carrying its (symbol-keyed) resolved marker.
    const inherited = target.ifIdle?.streamOptions ? undefined : baseQueuedStreamOptions;
    const queuedStreamOptions = queuedScopes
      ? {
          ...(inherited ? Object.fromEntries(Object.entries(inherited)) : baseQueuedStreamOptions),
          scopes: queuedScopes,
          ...(inherited?.requestContext
            ? { requestContext: deriveAgentRunRequestContext(inherited.requestContext, []) }
            : {}),
        }
      : baseQueuedStreamOptions;

    if (activeRecord || state.activeThreadRunIds.has(key)) {
      // The queued run starts once the thread is idle, so idle delivery attributes apply.
      const queuedSignal = resolveDeliveryAttributes(signal, target.ifIdle?.attributes);
      const queued = this.#idleStartRunId(state, target.ifIdle?.streamOptions?.runId);
      if (queued.refused) {
        return { signal: queuedSignal, runId: target.ifIdle!.streamOptions!.runId!, accepted: queued.refused };
      }
      const queuedRunId = queued.runId;
      const idleQueue = state.pendingIdleSignalsByThread.get(key) ?? [];
      idleQueue.push({
        agent,
        signal: queuedSignal,
        runId: queuedRunId,
        resourceId,
        threadId,
        streamOptions: queuedStreamOptions,
        queueOwnerId: target.queueOwnerId,
        queued: true,
      });
      state.pendingIdleSignalsByThread.set(key, idleQueue);
      const control = this.#ensureThreadControlSubscription(state, pubsub, key);
      this.#publishPendingUserMessage(pubsub, key, runId ?? queuedRunId, queuedSignal, 'queued');
      this.#notifyThreadEvents(state);
      if (activeRecord) {
        void this.#watchThreadRunCompletion(state, pubsub, key, activeRecord);
        // A run parked with auto-resume on has ended for queued work: this is its next message. (#30190)
        this.#startQueuedTurnAfterParkedRunLater(state, pubsub, key, activeRecord);
      }
      this.#requestParkedRunReleaseElsewhere(state, pubsub, key);
      return {
        signal: queuedSignal,
        runId: queuedRunId,
        accepted: control.ready.then(() => ({ action: 'deliver' as const, runId: queuedRunId })),
      };
    }

    return this.#sendSignal<OUTPUT>(
      agent,
      signal,
      { ...target, runId, resourceId, threadId, ifIdle: { ...target.ifIdle, behavior: 'wake' } },
      pubsub,
      true,
    );
  }

  async sendStateSignal<OUTPUT = unknown>(
    agent: Agent<any, any, any, any>,
    stateInput: AgentStateSignalInput,
    target: SendAgentStateSignalOptions<OUTPUT>,
    pubsub?: PubSub,
  ): Promise<SendAgentStateSignalResult<OUTPUT>> {
    if (!target.resourceId || !target.threadId) {
      throw new Error('resourceId and threadId are required to send a state signal');
    }
    const resourceId = target.resourceId;
    const threadId = target.threadId;

    const requestContext = target.ifIdle?.streamOptions?.requestContext;
    const memoryContext = parseMemoryRequestContext(requestContext);
    const memory = await agent.getMemory({ requestContext });
    if (!memory) {
      throw new Error('sendStateSignal requires Mastra memory');
    }

    const loadedThread = (await memory.getThreadById({ threadId })) ?? memoryContext?.thread;
    if (!loadedThread) {
      throw new Error(`sendStateSignal could not load thread ${threadId}`);
    }

    const thread = {
      ...loadedThread,
      id: threadId,
      resourceId: loadedThread.resourceId ?? resourceId,
      createdAt: loadedThread.createdAt ?? new Date(),
      updatedAt: loadedThread.updatedAt ?? new Date(),
      metadata: loadedThread.metadata,
    };

    const applied = await applyStateSignal({
      input: stateInput,
      memory,
      thread,
      resourceId,
      threadId,
      memoryConfig: memoryContext?.memoryConfig,
      observationalMemorySourceWriteGuard: resolveSignalSourceWriteGuard(target.ifIdle?.streamOptions),
      acceptedAt: new Date(),
    });

    if (applied.skipped) {
      return { skipped: true, reason: 'unchanged' };
    }

    return this.sendSignal<OUTPUT>(agent, applied.signal, target, pubsub);
  }

  /**
   * Routes a signal to an agent thread.
   *
   * Signals can land in three places:
   * - an active same-agent run, where they are queued for the execution loop to drain;
   * - a reserved thread run that has not registered its stream record yet;
   * - a new idle-started run, when idle behavior allows a wakeup.
   *
   * Cross-agent active runs are intentionally not interrupted here. They either finish first
   * through `waitForCrossAgentThreadRun()` on the stream path, or this method falls through to
   * the idle-start path when the caller provided a resource/thread target and idle behavior allows a wakeup.
   */
  sendSignal<OUTPUT = unknown>(
    agent: Agent<any, any, any, any>,
    signalInput: AgentSignal,
    inputTarget: SendAgentSignalOptions<OUTPUT>,
    pubsub?: PubSub,
  ): SendAgentSignalResult<OUTPUT> {
    return this.#sendSignal(agent, signalInput, inputTarget, pubsub, false);
  }

  /** `waitForIdle` keeps queued input out of a run in flight at a claimed owner in another process. */
  #sendSignal<OUTPUT = unknown>(
    agent: Agent<any, any, any, any>,
    signalInput: AgentSignal,
    inputTarget: SendAgentSignalOptions<OUTPUT>,
    pubsub: PubSub | undefined,
    waitForIdle: boolean,
  ): SendAgentSignalResult<OUTPUT> {
    // PF-5928 option A: refuse a malformed fork lineage at the public admission entry.
    if (forkSignalLineage(signalInput, inputTarget.ifIdle?.streamOptions) === 'invalid') {
      throw forkSignalLineageError();
    }
    const target = withThreadTargetScopes(inputTarget, agent.getMastraInstance?.());
    const state = this.#getState(pubsub);
    const callerSignalId = signalInput.id;
    // A run's scopes are fixed when it starts. A thread-targeted signal that names its
    // scopes joins an active run only when that run holds exactly those scopes; otherwise
    // it is refused with `scope-mismatch`, and the sender waits for that run to end and
    // sends again so the signal starts its own run.
    const messageScopes = inputTarget.resourceId && inputTarget.threadId ? inputTarget.scopes : undefined;
    const scopeMismatch = (activeRunId: string) =>
      messageScopes !== undefined && !this.#runHoldsScopes(state, activeRunId, messageScopes);
    const refuseScopes = (activeRunId: string) => ({
      signal,
      runId: activeRunId,
      accepted: Promise.resolve({ action: 'blocked' as const, reason: 'scope-mismatch' as const, runId: activeRunId }),
    });
    let key: string | undefined;
    let runId = target.runId;
    const activeBehavior = target.ifActive?.behavior ?? 'deliver';
    const idleBehavior = target.ifIdle?.behavior ?? 'wake';
    const onIdleSignalDiscarded = getIdleSignalDiscardHandler(target.ifIdle);
    const fullLogicalMessageIdentity = hasFullLogicalMessageIdentity(target.ifIdle);

    let activeRecord: AgentThreadRunRecord<any> | undefined;
    let finishingLeaseOwnerRunId: string | undefined;

    let remoteCrossAgent = false;
    // The foreign run a cross-agent signal is blocked by. The fork may not attach
    // this signal to that run (see below), but the blocked outcome still names it.
    let remoteCrossAgentRunId: string | undefined;
    if (target.threadId) {
      key = this.#threadKey(target.resourceId, target.threadId);
      let activeRunId = state.activeThreadRunIds.get(key);
      if (!activeRunId && !target.resourceId) {
        const activeThreadMatch = this.#findUniqueActiveThreadRunByThreadId(state, target.threadId);
        if (activeThreadMatch) {
          key = activeThreadMatch.key;
          activeRunId = activeThreadMatch.runId;
        }
      }
      activeRecord = activeRunId ? state.threadRunsById.get(activeRunId) : undefined;
      // A stopped run takes no more input, but until it ends one that keeps its signals in storage has a send stored
      // for the thread's next run. A send whose caller said how an idle thread starts still waits to start its own run.
      const storedForNextRun =
        activeRecord !== undefined &&
        activeRecord.agent.id === agent.id &&
        this.#isStorageBacked(activeRecord) &&
        this.#isThreadBlockingRun(state, activeRecord) &&
        activeBehavior === 'deliver' &&
        messageScopes === undefined &&
        (!target.ifIdle || Boolean((target.ifIdle as { _attachToReservedRun?: unknown })._attachToReservedRun));
      const activeRunAborted = activeRunId ? state.abortedRunIds.has(activeRunId) && !storedForNextRun : false;
      const reservedAgentId = activeRunId ? state.reservedAgentIdsByRunId.get(activeRunId) : undefined;
      if (activeRunAborted) {
        activeRecord = undefined;
      } else if (activeRecord && !this.#isThreadBlockingRun(state, activeRecord)) {
        // A subscriber can observe the final stream part before the completion
        // watcher releases this local run's thread lease. Preserve that owner
        // for a gap-free handoff to an immediately following idle wake instead
        // of racing a fresh acquire against the finishing run.
        if (state.threadKeysByRunId.get(activeRecord.runId) === key) {
          finishingLeaseOwnerRunId = activeRecord.runId;
        }
        state.activeThreadRunIds.delete(key);
        activeRunId = undefined;
        activeRecord = undefined;
      }

      // Prefer the active same-agent run for thread-targeted signals. This is the normal
      // follow-up path used by clients that know the thread/resource but not the run id.
      if (activeRecord && activeRecord.agent.id === agent.id) {
        runId = activeRecord.runId;
      } else if (activeRunId && !activeRecord && !activeRunAborted) {
        if (
          // A run the TTL sweep evicted consumes nothing, whatever restored it as active.
          !this.#isSweptLeaseOwner(state, activeRunId) &&
          (state.threadKeysByRunId.get(activeRunId) === key ||
            (state.remoteThreadKeysByRunId.get(activeRunId) === key && !state.unobservedRemoteRunIds.has(activeRunId)))
        ) {
          // A remote run whose owner agent is unknown (e.g. seen via a stream part
          // before its registration) is not a safe target for this agent.
          remoteCrossAgent =
            state.threadKeysByRunId.get(activeRunId) !== key &&
            state.remoteAgentIdsByRunId.get(activeRunId) !== agent.id;
          if (remoteCrossAgent) remoteCrossAgentRunId = activeRunId;
          // A run can be reserved before its stream record is registered. Keep the reserved
          // id so early follow-ups still attach to the run that is starting — but only when
          // the reservation belongs to this agent or the caller explicitly opted in
          // (an unrelated agent's idle wake must not silently join a foreign reservation).
          // A run another instance registered for this same agent is not a foreign
          // reservation: it already made its model requests (upstream #27389 forwards to it).
          const registeredRemoteSameAgent =
            state.threadKeysByRunId.get(activeRunId) !== key &&
            state.remoteAgentIdsByRunId.get(activeRunId) === agent.id;
          if (
            !target.ifIdle ||
            reservedAgentId === agent.id ||
            registeredRemoteSameAgent ||
            Boolean((target.ifIdle as { _attachToReservedRun?: unknown })._attachToReservedRun)
          ) {
            runId = activeRunId;
          }
        } else {
          // Stale cross-pod entry. Clean it up from the local map, then let the lease decide.
          state.activeThreadRunIds.delete(key);
          state.activeThreadStreamIds.delete(key);
        }
      }
    }

    if (target.runId && state.abortedRunIds.has(target.runId)) {
      throw new Error(`Agent thread run id "${target.runId}" has been aborted`);
    }
    if (runId && activeRecord?.runId !== runId) {
      activeRecord = state.threadRunsById.get(runId);
    }
    if (!key && activeRecord) {
      key = this.#threadKey(activeRecord.resourceId, activeRecord.threadId);
    }

    this.#assertRunTargetOwner(state, target);
    const resourceId = target.resourceId ?? activeRecord?.resourceId;
    const threadId = target.threadId ?? activeRecord?.threadId;
    const isActiveTarget = Boolean(
      runId && (activeRecord?.output.status === 'running' || (key && state.activeThreadRunIds.get(key) === runId)),
    );
    let signal = createSignal({
      ...signalInput,
      id: signalInput.id ?? this.#generateSignalMessageId(agent, { resourceId, threadId }),
      acceptedAt: new Date(),
    });

    // A claimed owner in another process may hand idle-routed input to a run this process can't see. It gets
    // the input as it would arrive at an active run too, and uses that copy if it joins a run.
    const joinSignal =
      !isActiveTarget && (target.ifActive?.attributes || target.ifIdle?.attributes)
        ? resolveDeliveryAttributes(signal, target.ifActive?.attributes)
        : undefined;
    // Resolve the selected branch only after admission determined whether the
    // signal is targeting active work or taking the idle path.
    signal = resolveDeliveryAttributes(
      signal,
      isActiveTarget ? target.ifActive?.attributes : target.ifIdle?.attributes,
    );

    const scopedRunId = target.runId;
    // Harness durable admission retries retain the public signal/run identity
    // but acquire a new dispatch attempt after the previous claim expires. A
    // permanently-pending native acknowledgement from the old attempt must not
    // pin that retry to the same cached Promise forever. This is intentionally
    // an AgentThreadStreamRuntime concern: the runtime owns this cache and the
    // stable signal-id tombstone that preserves same-payload idempotence.
    const admissionAttemptId = (target as SendAgentSignalOptions<OUTPUT> & { _signalAdmissionAttemptId?: string })
      ._signalAdmissionAttemptId;
    const signalPayloadKey = callerSignalPayloadKey(signalInput);
    const callerSignalKey =
      callerSignalId !== undefined && signalPayloadKey !== undefined
        ? [agent.id, resourceId ?? '', threadId ?? '', scopedRunId ?? '', callerSignalId, signalPayloadKey].join(
            '\u0000',
          )
        : undefined;
    if (callerSignalKey) {
      const cached = state.acceptedCallerSignals.get(callerSignalKey);
      if (cached) {
        const supersedesPendingAttempt =
          cached.status === 'pending' &&
          admissionAttemptId !== undefined &&
          cached.admissionAttemptId !== undefined &&
          cached.admissionAttemptId !== admissionAttemptId;
        if (
          supersedesPendingAttempt &&
          cached.result.runId !== undefined &&
          key !== undefined &&
          !this.#hasConfirmedSignalAdmission(state, key, cached.result.runId)
        ) {
          // The original attempt has reserved the thread but has not crossed
          // native admission yet. Keep the retry attached to its acknowledgement
          // rather than synthesizing a successful duplicate from its provisional
          // signal tombstone; that reservation may still lose the lease.
          return cached.result as SendAgentSignalResult<OUTPUT>;
        }
        if (!supersedesPendingAttempt && cached.status !== 'rejected') {
          return cached.result as SendAgentSignalResult<OUTPUT>;
        }
        state.acceptedCallerSignals.delete(callerSignalKey);
      }
    }
    const acceptSignal = <T extends SendAgentSignalResult<OUTPUT>>(
      result: T,
      acceptedRunId: string | undefined,
      cache = true,
    ): T => {
      if (callerSignalKey && cache) {
        const cached: CachedCallerSignal = {
          result: result as SendAgentSignalResult,
          admissionAttemptId,
          status: 'pending',
        };
        state.acceptedCallerSignals.set(callerSignalKey, cached);
        void result.accepted.then(
          () => {
            if (state.acceptedCallerSignals.get(callerSignalKey) === cached) cached.status = 'accepted';
          },
          () => {
            if (state.acceptedCallerSignals.get(callerSignalKey) === cached) cached.status = 'rejected';
          },
        );
        if (acceptedRunId) {
          const signalIds = state.callerSignalIdsByRunId.get(acceptedRunId) ?? new Set<string>();
          signalIds.add(callerSignalKey);
          state.callerSignalIdsByRunId.set(acceptedRunId, signalIds);
        }
      }
      return result;
    };

    const activeSignalDisposition =
      isActiveTarget && activeBehavior !== 'deliver' && key !== undefined
        ? this.#findSignalPayloadForRun(state, key, signal)
        : undefined;
    if (activeSignalDisposition?.disposition === 'conflict') {
      throw new Error(`Agent signal id "${signal.id}" was already accepted with a different payload`);
    }
    if (activeSignalDisposition?.disposition === 'duplicate') {
      return acceptSignal(
        {
          signal,
          runId: activeSignalDisposition.runId,
          accepted: Promise.resolve({ action: 'deliver' as const, runId: activeSignalDisposition.runId }),
        },
        activeSignalDisposition.runId,
        false,
      );
    }

    if (remoteCrossAgent) {
      // Upstream reports the blocking run; under the fork's guard `runId` stays unset for a
      // foreign idle wake, so name the blocking run explicitly (PF-6640 sync).
      const blockingRunId = (runId ?? remoteCrossAgentRunId)!;
      return {
        signal,
        runId: blockingRunId,
        accepted: Promise.resolve({
          action: 'blocked' as const,
          reason: 'thread-blocked' as const,
          runId: blockingRunId,
        }),
      };
    }

    if (isActiveTarget && activeBehavior !== 'deliver') {
      runId ??= globalThis.crypto.randomUUID();
      if (activeBehavior === 'persist') {
        if (!resourceId || !threadId) {
          throw new Error('resourceId and threadId are required to persist an active signal');
        }
        // Transient signals are never saved as messages, so a `persist` behavior has nothing
        // to do with them — report the drop honestly as `discard` instead of `persist`.
        if (signal.transient) {
          return {
            signal,
            runId,
            accepted: Promise.resolve({ action: 'discard' as const }),
          };
        }
        const persisted = this.#persistSignal(agent, signal, resourceId, threadId, target.ifIdle?.streamOptions);
        void persisted.catch(() => {});
        return acceptSignal(
          {
            signal,
            runId,
            persisted,
            accepted: Promise.resolve({ action: 'persist' as const }),
          },
          runId,
        );
      }
      return acceptSignal(
        {
          signal,
          runId,
          accepted: Promise.resolve({ action: 'discard' as const }),
        },
        runId,
      );
    }

    if (runId) {
      // A run is "blocking" while it is running or suspended awaiting tool approval. Both
      // states mean the run has already made model requests, so a follow-up signal must be
      // queued as a pending (next-turn) signal rather than folded into a not-yet-started
      // first request via the pre-run path below.
      if (activeRecord && this.#isThreadBlockingRun(state, activeRecord)) {
        key ??= this.#threadKey(activeRecord.resourceId, activeRecord.threadId);
        if (activeRecord.agent.id === agent.id) {
          if (scopeMismatch(runId)) return refuseScopes(runId);
          const store = this.#signalsStoreOf(activeRecord);
          if (store) {
            const deliveredTo = runId;
            const expiresWithRun = target.ifActive?.expireWithRun === true;
            const accepted = this.#queueForStoredRun(
              state,
              pubsub,
              key,
              activeRecord,
              signal,
              store,
              expiresWithRun,
            ).then(queued =>
              queued ? { action: 'deliver' as const, runId: deliveredTo } : { action: 'discard' as const },
            );
            void accepted.catch(() => {});
            return acceptSignal({ signal, runId: deliveredTo, accepted }, deliveredTo);
          }
          // Same-agent active run: queue the signal for in-loop draining so it becomes
          // the next model input instead of waiting for the run to finish.
          const disposition = this.#rememberSignalPayloadForRun(state, key, runId, signal);
          if (disposition.disposition === 'conflict') {
            throw new Error(`Agent signal id "${signal.id}" was already accepted with a different payload`);
          }
          if (disposition.disposition === 'duplicate') {
            return acceptSignal(
              {
                signal,
                runId: disposition.runId,
                accepted: Promise.resolve({ action: 'deliver' as const, runId: disposition.runId }),
              },
              disposition.runId,
              false,
            );
          }
          const expiresWithRun = target.ifActive?.expireWithRun === true;
          if (expiresWithRun) {
            this.#markRunScopedSignal(state, key, signal.id, this.#runScopedOwnerKey(activeRecord));
          }
          this.#queueForActiveRun(state, pubsub, key, activeRecord, signal, expiresWithRun);
          return acceptSignal(
            {
              signal,
              runId,
              accepted: Promise.resolve({ action: 'deliver' as const, runId }),
            },
            runId,
          );
        }

        return {
          signal,
          runId: activeRecord.runId,
          accepted: Promise.resolve({
            action: 'blocked' as const,
            reason: 'thread-blocked' as const,
            runId: activeRecord.runId,
          }),
        };
      }

      if (key && state.activeThreadRunIds.get(key) === runId) {
        if (scopeMismatch(runId)) return refuseScopes(runId);
        // A local reserved run has not registered its stream record yet, so it
        // has not made its first model request — queue the signal as a pre-run
        // signal so the first LLM step folds it into that request. A run owned
        // by another runtime instance is reached only via PubSub; treat it as a
        // follow-up, since the sender cannot see the owner's request state.
        const isLocalReservedRun = state.threadKeysByRunId.get(runId) === key;
        const claimedOwnerDiscovery = isLocalReservedRun ? state.claimedThreadOwnerDiscoveries.get(key) : undefined;
        if (claimedOwnerDiscovery) {
          if (messageScopes !== undefined) return refuseScopes(runId);
          const discoveryKey = key;
          const discoveredRunId = globalThis.crypto.randomUUID();
          const disposition = this.#rememberSignalPayloadForRun(state, key, discoveredRunId, signal, {
            admissionAttemptId,
            allowAttemptSupersede: true,
          });
          if (disposition.disposition === 'conflict') {
            throw new Error(`Agent signal id "${signal.id}" was already accepted with a different payload`);
          }
          if (disposition.disposition === 'duplicate') {
            return acceptSignal(
              {
                signal,
                runId: disposition.runId,
                accepted: Promise.resolve({ action: 'deliver' as const, runId: disposition.runId }),
              },
              disposition.runId,
              false,
            );
          }
          const accepted = this.#deliverAfterClaimedOwnerDiscovery<OUTPUT>(
            this.#getPubSub(pubsub),
            discoveryKey,
            discoveredRunId,
            signal,
            claimedOwnerDiscovery,
            () => this.#forgetSignalAdmission(state, discoveryKey, discoveredRunId, signal),
            () => this.#forgetSignalAdmission(state, discoveryKey, discoveredRunId, signal),
            fullLogicalMessageIdentity,
            onIdleSignalDiscarded,
            waitForIdle,
            joinSignal,
            target.ifIdle?.streamOptions?.requestContext,
            target.ifActive?.expireWithRun === true,
          );
          void accepted.catch(() => {});
          return acceptSignal(
            { signal, accepted, runId: discoveredRunId },
            discoveredRunId,
            !fullLogicalMessageIdentity,
          );
        }
        let restoreHandover: (() => void) | undefined;
        let preRunAnswer: Promise<SendAgentSignalAccepted<OUTPUT>> | undefined;
        if (isLocalReservedRun) {
          const disposition = this.#rememberSignalPayloadForRun(state, key, runId, signal);
          if (disposition.disposition === 'conflict') {
            throw new Error(`Agent signal id "${signal.id}" was already accepted with a different payload`);
          }
          if (disposition.disposition === 'duplicate') {
            return acceptSignal(
              {
                signal,
                runId: disposition.runId,
                accepted: Promise.resolve({ action: 'deliver' as const, runId: disposition.runId }),
              },
              disposition.runId,
              false,
            );
          }
          const queue = state.preRunSignalsByThread.get(key) ?? [];
          queue.push(signal);
          state.preRunSignalsByThread.set(key, queue);
          if (target.ifActive?.expireWithRun === true && runId !== undefined) {
            this.#markRunScopedSignal(state, key, signal.id, this.#reservationScopedOwnerKey(state, runId));
          }
          this.#recordLocallyQueuedSignal(state, key, signal.id);
          this.#publishPendingUserMessage(pubsub, key, runId, signal, 'pending');
          this.#notifyPendingSignals(state, key, signal);
          // A durable run answers once it took the input: it can still fail to start after it owns the thread.
          const inserted = hasDurableExecution(agent) ? this.#preRunInsertWaiter(state, runId, signal) : undefined;
          const trackedAdmission = state.pendingThreadAdmissions.get(key);
          const pendingAdmission: PendingThreadAdmission | undefined =
            trackedAdmission?.runId === runId
              ? trackedAdmission
              : inserted && { runId, agentId: agent.id, outcome: Promise.resolve({ action: 'local', runId }) };
          if (
            pendingAdmission &&
            !pendingAdmission.answersInput &&
            pendingAdmission === trackedAdmission &&
            maySignalsBeStored(agent) &&
            threadOfKey(key)
          ) {
            const pendingKey = key;
            const expiresWithRun = target.ifActive?.expireWithRun === true;
            const accepted = pendingAdmission.outcome.then(async admission => {
              if (admission.action === 'local') {
                if (inserted && (await inserted) === 'discard') return { action: 'discard' as const };
                return { action: 'deliver' as const, runId: admission.runId };
              }
              this.#discardQueuedPreRunSignal(state, pendingKey, signal.id);
              if (expiresWithRun) {
                this.#publishCancelledUserMessages(pubsub, pendingKey, [signal.id]);
                return { action: 'blocked' as const, reason: 'thread-blocked' as const, runId: admission.runId };
              }
              if (admission.action === 'remote') {
                if (messageScopes !== undefined)
                  return { action: 'blocked' as const, reason: 'scope-mismatch' as const, runId: admission.runId };
                if (await this.#forwardSignal(state, pubsub, pendingKey, agent, admission.runId, signal)) {
                  return { action: 'deliver' as const, runId: admission.runId };
                }
              }
              return { action: 'blocked' as const, reason: 'thread-blocked' as const, runId: admission.runId };
            });
            void accepted.catch(() => this.#discardQueuedPreRunSignal(state, pendingKey, signal.id));
            return acceptSignal({ signal, runId, accepted }, runId);
          }
          if (pendingAdmission) {
            preRunAnswer = this.#answerPreRunInput(state, pubsub, key, signal, pendingAdmission, {
              scoped: messageScopes !== undefined,
              expiresWithRun: target.ifActive?.expireWithRun === true,
              inserted,
            });
            // Scopes don't cross processes, so input naming them is not announced to other ones.
            if (messageScopes !== undefined) return acceptSignal({ signal, runId, accepted: preRunAnswer }, runId);
          }
        } else {
          // Fork: upstream (#25080) now delivers straight to an observed remote active run
          // instead of the lease-routed idle path; keep the sender's stable-id payload ledger
          // on this path too, so a conflicting replay of an accepted id fails closed here.
          // PF-6944: a kept copy of this signal still queued on this thread is handed to this
          // delivery, which carries it (the owner's ledger admits the id once); a failed
          // publish restores it.
          const handover = this.#takeQueuedKeptInputForDelivery(state, key, signal);
          const disposition = this.#rememberSignalPayloadForRun(state, key, runId, signal, { forwardedOnly: true });
          if (disposition.disposition === 'conflict') {
            handover.restore();
            throw new Error(`Agent signal id "${signal.id}" was already accepted with a different payload`);
          }
          handover.admitted();
          restoreHandover = handover.restore;
        }
        const deliveredRunId = runId;
        const expiresWithRun = target.ifActive?.expireWithRun === true;
        if (
          !isLocalReservedRun &&
          this.#mayStoreForRunHeldElsewhere(state, agent, forwardedSignalRunId(deliveredRunId))
        ) {
          const accepted = this.#forwardSignal(
            state,
            pubsub,
            key,
            agent,
            deliveredRunId,
            signal,
            false,
            expiresWithRun,
          ).then(forwarded => {
            if (forwarded) return { action: 'deliver' as const, runId: deliveredRunId };
            restoreHandover?.();
            return { action: 'blocked' as const, reason: 'thread-blocked' as const, runId: deliveredRunId };
          });
          void accepted.catch(() => restoreHandover?.());
          return acceptSignal({ signal, runId: deliveredRunId, accepted }, deliveredRunId);
        }
        const scopedFields = !isLocalReservedRun
          ? this.#scopedForwardTargetFields(state, key, forwardedSignalRunId(deliveredRunId), expiresWithRun)
          : {};
        if (!isLocalReservedRun && expiresWithRun && !this.#hasVerifiableScopedTarget(scopedFields)) {
          restoreHandover?.();
          return acceptSignal(
            {
              signal,
              runId: deliveredRunId,
              accepted: Promise.resolve({
                action: 'blocked' as const,
                reason: 'thread-blocked' as const,
                runId: deliveredRunId,
              }),
            },
            deliveredRunId,
          );
        }
        const publication = this.#publishAndWait(pubsub, key, {
          type: 'signal-enqueued',
          runId: deliveredRunId,
          signal: this.#serializeSignal(signal),
          sourceId: this.#getSourceId(),
          preRun: isLocalReservedRun,
          ...(isLocalReservedRun ? { ownerQueued: true } : {}),
          ...(expiresWithRun ? { expireWithRun: true } : {}),
          ...scopedFields,
        });
        void publication.catch(() => restoreHandover?.());
        const accepted: Promise<SendAgentSignalAccepted<OUTPUT>> = isLocalReservedRun
          ? (preRunAnswer ?? Promise.resolve({ action: 'deliver' as const, runId: deliveredRunId }))
          : publication.then(() => ({ action: 'deliver' as const, runId: deliveredRunId }));
        return acceptSignal(
          {
            signal,
            runId: deliveredRunId,
            accepted,
          },
          deliveredRunId,
        );
      }
    }

    if (!resourceId || !threadId) {
      throw new Error('No active agent run found for signal target');
    }

    if (!runId) {
      const idleStart = this.#idleStartRunId(state, target.ifIdle?.streamOptions?.runId);
      if (idleStart.refused)
        return { signal, runId: target.ifIdle!.streamOptions!.runId!, accepted: idleStart.refused };
      runId = idleStart.runId;
    }
    key ??= this.#threadKey(resourceId, threadId);
    if (idleBehavior === 'persist') {
      if (signal.transient) {
        return { signal, runId, accepted: Promise.resolve({ action: 'discard' as const }) };
      }
      // Persist the signal AND broadcast it to thread subscribers.
      // #persistAndBroadcastIdleSignal persists first, then emits a synthetic
      // start/data/finish run through the (multicast) broadcast machinery
      // without waking the agent.
      const persisted = this.#persistAndBroadcastIdleSignal(
        state,
        pubsub,
        key,
        runId,
        agent,
        signal,
        resourceId,
        threadId,
        target.ifIdle?.streamOptions,
      );
      void persisted.catch(() => {});
      return acceptSignal(
        {
          signal,
          runId,
          persisted,
          accepted: Promise.resolve({ action: 'persist' as const }),
        },
        runId,
        false,
      );
    }
    if (idleBehavior !== 'wake') {
      if (idleBehavior === 'discard') onIdleSignalDiscarded?.();
      return acceptSignal(
        {
          signal,
          runId,
          accepted: Promise.resolve({ action: 'discard' as const }),
        },
        runId,
        false,
      );
    }

    key ??= this.#threadKey(resourceId, threadId);
    const onRunRejected = getIdleRunRejectedHandler(target.ifIdle);
    const reserveBeforeIdleWake = !(target.ifIdle as { _skipThreadRunReservationBeforePreflight?: unknown } | undefined)
      ?._skipThreadRunReservationBeforePreflight;
    const failClosedOnLeaseError = Boolean(
      (target.ifIdle as { _failClosedOnLeaseError?: unknown } | undefined)?._failClosedOnLeaseError,
    );
    const existingRunKey =
      state.threadKeysByRunId.get(runId) ??
      state.pendingIdleThreadKeysByRunId.get(runId) ??
      state.inflightIdleThreadKeysByRunId.get(runId);
    if (existingRunKey) {
      throw new Error(
        existingRunKey === key
          ? `Agent thread run id "${runId}" is already reserved`
          : `Agent thread run id "${runId}" is already reserved for another thread`,
      );
    }
    if (state.activeThreadRunIds.has(key)) {
      const blockingRunId = state.activeThreadRunIds.get(key)!;
      const blockingRecord = activeRecord ?? state.threadRunsById.get(blockingRunId);
      if (
        this.#isSuspendedRun(state, blockingRunId) ||
        blockingRecord?.output.status === 'suspended' ||
        blockingRecord?.lifecycle === 'suspended'
      ) {
        return {
          signal,
          runId: blockingRunId,
          accepted: Promise.resolve({
            action: 'blocked' as const,
            reason: 'thread-blocked' as const,
            runId: blockingRunId,
          }),
        };
      }

      // A full logical message owns a response stream and cannot wait behind
      // a foreign reservation: this branch would otherwise report `deliver`
      // while the queued idle signal later starts with its original response
      // identity after the active owner finishes.
      if (fullLogicalMessageIdentity) {
        onIdleSignalDiscarded?.();
        return acceptSignal(
          {
            signal,
            runId,
            accepted: Promise.resolve({ action: 'discard' as const }),
          },
          runId,
          false,
        );
      }

      const disposition = this.#rememberSignalPayloadForRun(state, key, runId, signal);
      if (disposition.disposition === 'conflict') {
        throw new Error(`Agent signal id "${signal.id}" was already accepted with a different payload`);
      }
      if (disposition.disposition === 'duplicate') {
        return acceptSignal(
          {
            signal,
            runId: disposition.runId,
            accepted: Promise.resolve({ action: 'deliver' as const, runId: disposition.runId }),
          },
          disposition.runId,
          false,
        );
      }

      // Another run owns the thread. Queue this idle-start request and let the watcher
      // launch it only after the active run clears the thread reservation.
      const idleQueue = state.pendingIdleSignalsByThread.get(key) ?? [];
      idleQueue.push({
        agent,
        signal,
        runId,
        resourceId,
        threadId,
        streamOptions: target.ifIdle?.streamOptions,
        onRunRejected,
        reserveBeforePreflight: reserveBeforeIdleWake,
      });
      state.pendingIdleSignalsByThread.set(key, idleQueue);
      state.pendingIdleThreadKeysByRunId.set(runId, key);
      if (activeRecord) {
        void this.#watchThreadRunCompletion(state, pubsub, key, activeRecord);
      }
      return acceptSignal(
        {
          signal,
          runId,
          accepted: Promise.resolve({ action: 'deliver' as const, runId }),
        },
        runId,
      );
    }

    this.#releaseStrandedKeptInput(state, key, signal);
    const idleSignalDisposition = this.#rememberSignalPayloadForRun(state, key, runId, signal, {
      admissionAttemptId,
      allowAttemptSupersede: true,
    });
    if (idleSignalDisposition.disposition === 'conflict') {
      throw new Error(`Agent signal id "${signal.id}" was already accepted with a different payload`);
    }
    if (idleSignalDisposition.disposition === 'duplicate') {
      return acceptSignal(
        {
          signal,
          runId: idleSignalDisposition.runId,
          accepted: Promise.resolve({ action: 'deliver' as const, runId: idleSignalDisposition.runId }),
        },
        idleSignalDisposition.runId,
        false,
      );
    }

    // No active same-agent run accepted the signal. Reserve early when the runtime owns
    // admission; deferred starts let Agent.stream() claim the run under its own preflight rules.
    if (reserveBeforeIdleWake) {
      state.activeThreadRunIds.set(key, runId);
      state.threadKeysByRunId.set(runId, key);
      state.reservedAgentIdsByRunId.set(runId, agent.id);
    } else {
      state.inflightIdleThreadKeysByRunId.set(runId, key);
      state.inflightIdleAgentIdsByRunId.set(runId, agent.id);
    }
    const reservedKey = key;
    const reservedRunId = runId;
    state.reservedRunScopes.set(reservedRunId, target.ifIdle?.streamOptions?.scopes);
    const resolvedPubSub = this.#getPubSub(pubsub);
    const leaseProvider = this.#getLeaseProvider(resolvedPubSub);
    const reservedLeaseOwner = this.#leaseOwnerForRun(state, reservedRunId);
    const hasForeignRunIdentity = () => {
      const registeredRun = state.threadRunsById.get(reservedRunId);
      if (registeredRun && this.#threadKey(registeredRun.resourceId, registeredRun.threadId) !== reservedKey) {
        return true;
      }
      return [
        state.threadKeysByRunId.get(reservedRunId),
        state.pendingIdleThreadKeysByRunId.get(reservedRunId),
        state.inflightIdleThreadKeysByRunId.get(reservedRunId),
      ].some(existingKey => existingKey !== undefined && existingKey !== reservedKey);
    };
    const rollbackLocalReservation = (rejectRun: boolean, announceAbort = rejectRun, preserveOtherRunState = false) => {
      if (preserveOtherRunState) return;
      onRunRejected?.();
      if (reserveBeforeIdleWake) {
        this.#releaseReservedRun(state, pubsub, reservedKey, reservedRunId, {
          cleanupPrepared: true,
          clearAbort: true,
          rejectOutputWaiters: rejectRun,
          announceAbort,
        });
      } else {
        state.inflightIdleThreadKeysByRunId.delete(reservedRunId);
        state.inflightIdleAgentIdsByRunId.delete(reservedRunId);
        this.#forgetCallerSignalsForRun(state, reservedRunId);
        if (rejectRun) {
          this.#forgetSignalAdmissionsForRun(state, reservedKey, reservedRunId);
          this.rejectUnregisteredRun(reservedRunId, pubsub);
        }
      }
    };
    const cleanupDefiniteClaimedOwnerFailure = () => {
      const preserveOtherRunState =
        hasForeignRunIdentity() || state.leaseOwnerTokensByRunId.get(reservedRunId) !== reservedLeaseOwner;
      rollbackLocalReservation(false, false, preserveOtherRunState);
      this.#forgetSignalAdmission(state, reservedKey, reservedRunId, signal);
      if (!preserveOtherRunState && state.leaseOwnerTokensByRunId.get(reservedRunId) === reservedLeaseOwner) {
        state.leaseOwnerTokensByRunId.delete(reservedRunId);
        this.#stopLeaseRenewal(resolvedPubSub, reservedRunId);
      }
    };
    // First acquire the cross-process lease via pubsub; on win, kick off the stream and
    // resolve a `wake` accepted result carrying the owned stream. On loss, hand the user
    // signal off to the winning process via signal-enqueued and resolve a `deliver` result
    // (the signal was queued onto the winning run, not run locally).
    let settleThreadAdmission: ((outcome: ThreadAdmissionOutcome) => void) | undefined;
    let failThreadAdmission: ((error: unknown) => void) | undefined;
    const accepted: Promise<SendAgentSignalAccepted<OUTPUT>> = (async () => {
      const localClaimedOwner = state.claimedThreadOwners.get(reservedKey);
      const rejectClaimedOwnerLineage = fullLogicalMessageIdentity;
      if (localClaimedOwner && rejectClaimedOwnerLineage) {
        onIdleSignalDiscarded?.();
        cleanupDefiniteClaimedOwnerFailure();
        return { action: 'discard' as const };
      }
      if (localClaimedOwner) {
        if (
          state.inflightIdleThreadKeysByRunId.get(reservedRunId) === reservedKey &&
          state.inflightIdleAgentIdsByRunId.get(reservedRunId) === agent.id
        ) {
          state.inflightIdleThreadKeysByRunId.delete(reservedRunId);
          state.inflightIdleAgentIdsByRunId.delete(reservedRunId);
        }
        if (state.activeThreadRunIds.get(reservedKey) === reservedRunId) {
          state.activeThreadRunIds.delete(reservedKey);
        }
        state.threadKeysByRunId.delete(reservedRunId);
        state.reservationOwnerTokensByRunId.delete(reservedRunId);
        let localAcceptance: ClaimedThreadOwnerStartResult<OUTPUT> | undefined;
        try {
          localAcceptance = await this.#startClaimedIdleRun(
            state,
            resolvedPubSub,
            reservedKey,
            localClaimedOwner,
            reservedRunId,
            signal,
            Date.now() + AGENT_THREAD_OWNER_ACCEPTANCE_TIMEOUT_MS,
            () => state.claimedThreadOwners.get(reservedKey)?.unsubscribe === localClaimedOwner.unsubscribe,
            finishingLeaseOwnerRunId,
            target.ifIdle?.streamOptions,
            waitForIdle,
            joinSignal,
            messageScopes,
            undefined,
            target.ifActive?.expireWithRun === true,
          );
        } catch (error) {
          if (error instanceof ClaimedOwnerPreAdmissionError) cleanupDefiniteClaimedOwnerFailure();
          throw error;
        }
        if (!localAcceptance) {
          cleanupDefiniteClaimedOwnerFailure();
          throw new Error(
            `Claimed thread owner could not acquire the execution lease for ${describeThreadKey(reservedKey)}`,
          );
        }
        if (localAcceptance.blocked) {
          // Upstream #27389: the lease belongs to a suspended run this instance's TTL sweep
          // evicted. This attempt admitted nothing, so unwind it like a definite failure.
          cleanupDefiniteClaimedOwnerFailure();
          return { action: 'blocked' as const, reason: 'thread-blocked' as const, runId: localAcceptance.runId };
        }
        if (localAcceptance.error) {
          if (localAcceptance.preAdmission) cleanupDefiniteClaimedOwnerFailure();
          throw new Error(localAcceptance.error);
        }
        if (!localAcceptance.output) {
          // The signal joined a run that was still in flight, so nothing ran here.
          return { action: 'deliver' as const, runId: localAcceptance.runId };
        }
        // This owner ran the turn. Reporting `deliver` would claim no run started,
        // leaving the caller waiting on a delivery that already happened and
        // re-sending into a run it believes is still in flight.
        return { action: 'wake' as const, runId: localAcceptance.runId, output: localAcceptance.output };
      }

      if (target.ifIdle?.requireClaimedOwner) {
        if (messageScopes !== undefined) {
          if (state.activeThreadRunIds.get(reservedKey) === reservedRunId) {
            state.activeThreadRunIds.delete(reservedKey);
          }
          state.threadKeysByRunId.delete(reservedRunId);
          state.reservationOwnerTokensByRunId.delete(reservedRunId);
          // The request to a claimed owner in another process carries no scopes, so the
          // owner would join or start a run without them. Refuse rather than drop them.
          throw new Error(
            `A message with scopes can't be sent to the owner of ${describeThreadKey(reservedKey)} in another process: scopes don't cross processes.`,
          );
        }
        const discovery = this.#findClaimedThreadOwnerWithRetry(resolvedPubSub, reservedKey);
        state.claimedThreadOwnerDiscoveries.set(reservedKey, discovery);
        try {
          return await this.#deliverAfterClaimedOwnerDiscovery<OUTPUT>(
            resolvedPubSub,
            reservedKey,
            reservedRunId,
            signal,
            discovery,
            cleanupDefiniteClaimedOwnerFailure,
            cleanupDefiniteClaimedOwnerFailure,
            rejectClaimedOwnerLineage,
            onIdleSignalDiscarded,
            waitForIdle,
            joinSignal,
            target.ifIdle?.streamOptions?.requestContext,
            target.ifActive?.expireWithRun === true,
          );
        } finally {
          if (state.claimedThreadOwnerDiscoveries.get(reservedKey) === discovery) {
            state.claimedThreadOwnerDiscoveries.delete(reservedKey);
          }
          if (state.activeThreadRunIds.get(reservedKey) === reservedRunId) {
            state.activeThreadRunIds.delete(reservedKey);
          }
          state.threadKeysByRunId.delete(reservedRunId);
          state.reservationOwnerTokensByRunId.delete(reservedRunId);
        }
      }

      if (reserveBeforeIdleWake) {
        // Input sent to this reservation is answered once the wake owns the thread, or by where a lost wake moved it.
        const threadAdmission = new Promise<ThreadAdmissionOutcome>((resolve, reject) => {
          settleThreadAdmission = resolve;
          failThreadAdmission = reject;
        });
        this.#trackPendingThreadAdmission(state, reservedKey, reservedRunId, agent.id, threadAdmission, true);
      }

      try {
        await this.#ensureThreadControlSubscription(state, resolvedPubSub, reservedKey).ready;
      } catch (error) {
        this.releaseThreadRunReservation(reservedRunId, resolvedPubSub);
        throw error;
      }

      // Fail-open on pubsub errors: if the lease backend is unreachable we treat the
      // call as "acquired" so the caller still gets a response. The tradeoff is that
      // if multiple processes hit the same pubsub failure simultaneously they can each
      // start a stream for the same thread (the bug this lease is supposed to prevent),
      // but failing closed would silently drop user messages on any Redis blip which
      // is the worse failure mode. Lease TTL + renewal still bound the duplicate
      // window to a single run, and the next clean acquireLease re-serializes callers.
      const acquireReservedLease = (): Promise<ThreadLeaseAcquisition> => {
        const acquisition = leaseProvider.acquireLease(reservedKey, reservedLeaseOwner, AGENT_THREAD_LEASE_TTL_MS);
        return failClosedOnLeaseError
          ? acquisition
          : acquisition.catch(() => ({ acquired: true, owner: reservedLeaseOwner }));
      };
      let lease: ThreadLeaseAcquisition;
      let takeoverTried = false;
      const endedOwners = this.#endedLeaseOwners(state, reservedKey);
      try {
        lease = finishingLeaseOwnerRunId
          ? await this.#acquireOrTransferThreadLease(
              resolvedPubSub,
              reservedKey,
              reservedRunId,
              finishingLeaseOwnerRunId,
              { failClosed: failClosedOnLeaseError },
            )
          : // Upstream (#28079): a lease held under a retake token is about to go back to its run;
            // wait briefly for that handover so the winner below is a real run.
            await this.#waitForRetakeOwner(leaseProvider, reservedKey, await acquireReservedLease());
        // The message is for the next turn, so it starts that turn rather than be acknowledged as delivered to a run
        // that has ended (COR-1676).
        const takeover = finishingLeaseOwnerRunId
          ? undefined
          : await this.#takeLeaseOfEndedRun(
              state,
              resolvedPubSub,
              reservedKey,
              reservedLeaseOwner,
              lease,
              acquireReservedLease,
              endedOwners,
            );
        if (takeover) {
          takeoverTried = true;
          lease = takeover;
        }
      } catch (error) {
        rollbackLocalReservation(false);
        state.leaseOwnerTokensByRunId.delete(reservedRunId);
        this.#forgetSignalAdmission(state, reservedKey, reservedRunId, signal);
        throw new AgentThreadSignalAdmissionError(
          'lease-unavailable',
          'Agent signal admission could not acquire the thread lease',
          error,
        );
      }

      if (!lease.acquired) {
        // Lost the wake race to another process. Roll back our optimistic local reservation
        // so we don't trip our own activeThreadRunIds check on a follow-up.
        // PF-6944: take the input queued for this reservation first (the rollback would
        // delete it); it follows the wake signal to the winner below.
        if (reserveBeforeIdleWake) this.#dropRunScopedSignals(state, pubsub, reservedKey);
        const keptInput =
          reserveBeforeIdleWake && state.threadKeysByRunId.get(reservedRunId) === reservedKey
            ? this.#takeInputOfLostWake(state, reservedKey)
            : [];
        rollbackLocalReservation(false);
        state.leaseOwnerTokensByRunId.delete(reservedRunId);
        state.storedSignals.settlePreRunWaiters(reservedRunId);
        // The ended run's lease went to a holder the retry could not name, so the thread is taken. Without a
        // takeover a loss that names no winner stays an error (PF-6944).
        if (takeoverTried && !(lease.ownerToken ?? lease.owner)) {
          this.#forgetSignalAdmission(state, reservedKey, reservedRunId, signal);
          this.#keepInputOfLostWake(state, reservedKey, reservedRunId, keptInput);
          return { action: 'blocked' as const, reason: 'thread-blocked' as const, runId: reservedRunId };
        }

        // A full logical message must never be forwarded into the active run that won
        // this distributed wake race. The caller can retry through its owned-turn path;
        // publishing here would lose the response identity at the winning process.
        if (activeBehavior === 'discard' || fullLogicalMessageIdentity) {
          onIdleSignalDiscarded?.();
          this.#forgetSignalAdmission(state, reservedKey, reservedRunId, signal);
          this.#keepInputOfLostWake(state, reservedKey, reservedRunId, keptInput);
          return { action: 'discard' as const };
        }

        const winnerOwner = lease.ownerToken ?? lease.owner;
        const winnerRunId = winnerOwner
          ? lease.handoverResolved
            ? threadLeaseRunId(winnerOwner)
            : forwardedSignalRunId(winnerOwner)
          : undefined;
        if (winnerRunId && isLeaseUnderHandover(lease)) {
          // Upstream (#28079): still under a retake token after the wait; the thread is held.
          // PF-6640 sync (fork PF-4229 stable-id ledger): nothing accepted this wake, so drop its
          // admission tombstone; otherwise a retry under the same id would replay `deliver` to this
          // abandoned reservation. Follow-ups already acknowledged to it keep their own records and
          // go back on the queue for the next local run (PF-6944: nothing consumes a retake token).
          this.#forgetSignalAdmission(state, reservedKey, reservedRunId, signal);
          this.#keepInputOfLostWake(state, reservedKey, reservedRunId, keptInput);
          return {
            action: 'blocked' as const,
            reason: 'thread-blocked' as const,
            runId: winnerRunId!,
          };
        }
        if (winnerRunId && this.#isSweptLeaseOwner(state, winnerRunId)) {
          // The lease still belongs to a suspended run the TTL sweep evicted. Nothing
          // consumes a signal forwarded to it, so report the thread blocked rather
          // than acknowledge a delivery that never happens. Nothing was delivered, so
          // drop this attempt's admission tombstone and let a retry make progress.
          this.#forgetSignalAdmission(state, reservedKey, reservedRunId, signal);
          this.#keepInputOfLostWake(state, reservedKey, reservedRunId, keptInput);
          return { action: 'blocked' as const, reason: 'thread-blocked' as const, runId: winnerRunId };
        }

        // The winner's scopes are unknown here, so a signal naming scopes waits for it.
        if (winnerRunId && messageScopes !== undefined) {
          // Input that names no scopes joins any run, so it still goes to the winner.
          this.#forwardKeptInput(state, pubsub, reservedKey, winnerRunId, keptInput);
          return { action: 'blocked' as const, reason: 'scope-mismatch' as const, runId: winnerRunId };
        }
        // Forward the user signal to the winning runId so the message is not dropped.
        // Await the publish so that callers using `accepted` resolution as their
        // "safe to exit" boundary (e.g. a serverless Lambda holding the request open
        // via waitUntil) don't tear down before the enqueue lands on the broker.
        try {
          if (!winnerRunId) {
            // PF-6944: no winner to hand it to; keep it for the next local run.
            this.#keepInputOfLostWake(state, reservedKey, reservedRunId, keptInput);
            throw new Error('Agent thread idle wake lost its lease without an owning run');
          }
          const wakeExpireWithRun = !waitForIdle && target.ifActive?.expireWithRun === true;
          const wakeTargetIdentity = winnerOwner ? { leaseOwner: winnerOwner } : undefined;
          // Queued input waits for the winner's run to end, and a winner that shares its signals store gets a row.
          // Any other input is published here: `#forwardToOwner` ignores a failed publish of it, while this wake
          // rejects so its sender can retry.
          if (
            waitForIdle ||
            (this.#mayStoreForRunHeldElsewhere(state, agent, winnerRunId) &&
              (await this.#runSignalsStore(state, agent, winnerRunId, reservedKey)))
          ) {
            if (
              !(await this.#forwardToOwner(
                state,
                pubsub,
                reservedKey,
                agent,
                winnerRunId,
                signal,
                waitForIdle,
                wakeExpireWithRun,
                wakeTargetIdentity,
              ))
            ) {
              // The winner's run ended before it took the row.
              this.#forgetSignalAdmission(state, reservedKey, reservedRunId, signal);
              this.#keepInputOfLostWake(state, reservedKey, reservedRunId, keptInput);
              return { action: 'blocked' as const, reason: 'thread-blocked' as const, runId: winnerRunId };
            }
          } else {
            const wakeScopedFields = this.#scopedForwardTargetFields(
              state,
              reservedKey,
              winnerRunId,
              wakeExpireWithRun,
              wakeTargetIdentity,
            );
            if (wakeExpireWithRun && !this.#hasVerifiableScopedTarget(wakeScopedFields)) {
              this.#forgetSignalAdmission(state, reservedKey, reservedRunId, signal);
              this.#keepInputOfLostWake(state, reservedKey, reservedRunId, keptInput);
              return { action: 'blocked' as const, reason: 'thread-blocked' as const, runId: winnerRunId };
            }
            await this.#publishAndWait(pubsub, reservedKey, {
              type: 'signal-enqueued',
              runId: winnerRunId,
              signal: this.#serializeSignal(signal),
              sourceId: this.#getSourceId(),
              ...(wakeExpireWithRun ? { expireWithRun: true } : {}),
              ...wakeScopedFields,
            });
          }
          // PF-6944: only after the wake signal's own publish succeeded; on a failure its senders retry too.
          this.#forwardKeptInput(state, pubsub, reservedKey, winnerRunId, keptInput);
          return { action: 'deliver' as const, runId: winnerRunId };
        } catch (error) {
          // No owner accepted this signal. Remove only this attempt's matching
          // tombstone so a retry can make progress instead of falsely replaying
          // a delivery that never reached the broker.
          this.#forgetSignalAdmission(state, reservedKey, reservedRunId, signal);
          for (const kept of keptInput) this.#preRunInputAnswers.get(kept)?.fail(error);
          throw error;
        }
      }

      // We own the lease. Start the renewal timer so it survives runs
      // that outlive the TTL, then kick off the stream.
      // A handoff already started renewal, potentially with a fresh token if
      // the predecessor released its lease before the transfer.
      if (!finishingLeaseOwnerRunId) {
        this.#startLeaseRenewal(resolvedPubSub, reservedKey, reservedRunId, reservedLeaseOwner);
      }
      settleThreadAdmission?.({ action: 'local', runId: reservedRunId });
      try {
        const output = toModelOutput<OUTPUT>(
          await agent.stream(signal, {
            // The woken run stays open until its background tasks finish, unless the app sets
            // `backgroundTasks.wokenRunsEndAfterTurn`; its deferred tasks then report back through
            // a `background-task` signal. The signal's own `untilIdle` wins either way.
            // TODO(v2): make ending after the turn the default and remove `wokenRunsEndAfterTurn`.
            untilIdle: !agent.getMastraInstance?.()?.backgroundTaskManager?.config.wokenRunsEndAfterTurn,
            ...(target.ifIdle?.streamOptions as any),
            ...(reserveBeforeIdleWake ? { _threadRunReservationOwner: true } : { _threadRunInflightIdleOwner: true }),

            runId: reservedRunId,
            memory: withThreadMemory(target.ifIdle?.streamOptions?.memory, resourceId, threadId),
          }),
        );
        state.inflightIdleThreadKeysByRunId.delete(reservedRunId);
        state.inflightIdleAgentIdsByRunId.delete(reservedRunId);
        this.#answerReservedRunInput(state, reservedRunId);
        this.#forgetAdmissionIfRunFailsBeforeModelStep(
          state,
          reservedKey,
          reservedRunId,
          signal,
          output,
          target.ifIdle?.streamOptions,
        );
        return { action: 'wake' as const, runId: reservedRunId, output };
      } catch (error) {
        const leaseOwner = state.leaseOwnerTokensByRunId.get(reservedRunId) ?? reservedLeaseOwner;
        try {
          await this.#publishTerminalAndWait(pubsub, reservedKey, {
            type: 'run-failed',
            runId: reservedRunId,
            error: getErrorFromUnknown(error).message,
            leaseOwner,
          });
        } catch {
          // Stream setup failure remains authoritative even when its best-effort
          // distributed terminal cannot be delivered within the bounded fence.
        }
        rollbackLocalReservation(true, false);
        if (!reserveBeforeIdleWake) {
          this.#releaseThreadLease(pubsub, reservedKey, reservedRunId);
          void this.#drainPendingIdleSignals(state, pubsub, reservedKey).catch(() => {});
        }
        // The authenticated terminal above is this wake's only run-failed
        // publish; delete it from the topic once it has been observed.
        this.#trimRunLater(pubsub, reservedKey, reservedRunId);
        throw error;
      }
    })();
    // Attach a detached no-op catch so that if stream setup throws (a misconfigured
    // agent: no/unsupported model, FGA denial) and the caller never awaits
    // `result.accepted`, the rejection does not surface as an unhandled rejection.
    // Callers that opt in to `accepted` still see the rejection via their own
    // await/catch — `accepted` itself remains rejectable; only this detached branch is
    // swallowed.
    void accepted.finally(() => this.#releaseUnusedThreadControlSubscription(state, reservedKey)).catch(() => {});
    // A wake that won the thread settled its admission already; one that didn't settles it with its own answer.
    void accepted.then(
      result =>
        settleThreadAdmission?.(
          result.action === 'deliver' || (result.action === 'blocked' && result.reason === 'scope-mismatch')
            ? { action: 'remote', runId: result.runId }
            : { action: 'blocked', runId: result.action === 'blocked' ? result.runId : reservedRunId },
        ),
      error => failThreadAdmission?.(error),
    );

    const output: Promise<MastraModelOutput<unknown>> = accepted.then(result => {
      if (result.action !== 'wake') {
        const destinationRunId = 'runId' in result ? result.runId : runId;
        throw new Error(`Agent thread idle wake was delivered to run "${destinationRunId}" in another process`);
      }
      // SAFETY: `accepted` resolves with the idle run's model output; the
      // union's non-wake members are ruled out by the action check above.
      return result.output as unknown as MastraModelOutput<unknown>;
    });
    void output.catch(() => {});

    const releaseScopes = () => state.reservedRunScopes.delete(reservedRunId);
    void accepted.then(releaseScopes, releaseScopes);
    return acceptSignal({ signal, runId, accepted, output }, runId);
  }
}

export const agentThreadStreamRuntime = new AgentThreadStreamRuntime();
