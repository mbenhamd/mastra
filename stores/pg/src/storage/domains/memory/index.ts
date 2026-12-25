import {
  assertActiveObservationsApplied,
  isAppendOnlySince,
  isBufferedChunkCoveredByCursor,
  isBufferedReflectionUnchangedSince,
  maxObservationCursor,
  planReflectionGenerationText,
  withObservationalMemoryLifecycleColumns,
  withBufferedReflectionVerified,
} from '@internal/core/memory';
import type { UpdateActiveObservationsResult, UpdateBufferedObservationsResult } from '@internal/core/memory';
import { MessageList } from '@mastra/core/agent';
import type { MastraMessageContentV2 } from '@mastra/core/agent';
import { ErrorCategory, ErrorDomain, MastraError } from '@mastra/core/error';
import type { MastraMessageV1, MastraDBMessage, StorageThreadType } from '@mastra/core/memory';
import {
  assertNotQueueThreadId,
  MemoryStorage,
  normalizePerPage,
  calculatePagination,
  isQueueThreadId,
  OBSERVATIONAL_MEMORY_TABLE_SCHEMA,
  pendingQueueThreadId,
  queuedQueueThreadId,
  takenQueueThreadId,
  RUN_FENCING_TABLE_SCHEMAS,
  TABLE_MEMORY_RUN_FENCES,
  TABLE_MESSAGES,
  TABLE_RESOURCES,
  TABLE_THREADS,
  TABLE_SCHEMAS,
  createStorageErrorId,
  isRunFenceConflictError,
  jsonValueEquals,
  resolveRunFence,
  RunFenceConflictError,
  storageMessageMatchesMetadataFilter,
  validateStorageMetadataFilter,
  applyWorkingMemorySnapshotUpdate,
  assertGovernedThreadResourceUnchanged,
  assertThreadWorkingMemoryRemoved,
  assertThreadWorkingMemoryIsUngoverned,
  assertWorkingMemorySnapshotUnchanged,
  assertWorkingMemoryTransitionParticipant,
  hasWorkingMemorySnapshotControls,
  mergeThreadMetadataForWorkingMemoryTransition,
  preserveWorkingMemorySnapshotControls,
  readWorkingMemoryIncarnation,
  readWorkingMemorySnapshot,
  reincarnateWorkingMemorySnapshotMetadata,
  retractObserverWorkingMemorySnapshot,
  stripThreadWorkingMemoryMetadata,
  writeWorkingMemorySnapshotMetadata,
  WorkingMemoryRevisionConflictError,
  WorkingMemoryValidationError,
  assertObservationalMemoryClearExpectation,
  ObservationalMemorySourceWriteConflictError,
  HarnessStorageLeaseConflictError,
  HarnessStorageSessionClosedError,
  TABLE_HARNESS_SESSIONS,
} from '@mastra/core/storage';

/**
 * Local constant for the observational memory table name.
 * Defined locally to avoid a static import that crashes on older @mastra/core
 * versions that don't export TABLE_OBSERVATIONAL_MEMORY.
 */
const OM_TABLE = 'mastra_observational_memory' as const;
const OM_LOOKUP_INDEX = 'idx_om_lookup_key';
/**
 * Newest generation first. Databases written before generation creation was
 * serialized can hold several rows with the same generation; the earliest-created
 * one wins so the active record stays stable across reads.
 */
const OM_GENERATION_ORDER = `"generationCount" DESC, "createdAt" ASC, id ASC`;
/**
 * Canonical lock acquisition order for multi-row OM `FOR UPDATE` queries:
 * retired rows (`supersededBy IS NOT NULL`) before live rows (`supersededBy IS NULL`),
 * then oldest generation first, matching `#resolveLiveOMRow` even when backfilled
 * equal-generation duplicates exist.
 */
const OM_LOCK_ORDER = `("supersededBy" IS NULL) ASC, "generationCount" ASC, "createdAt" ASC, id ASC`;
/** Lifecycle writes aimed at a retired record follow it to the head at most this many times. */
const OM_MAX_HEAD_HOPS = 3;
const POSTGRES_MAX_BIND_PARAMETERS = 65535;
// Keep in sync with the message INSERT column list in saveMessages.
const MESSAGE_INSERT_BIND_PARAMETERS = 8;
const MAX_MESSAGES_PER_INSERT = Math.floor(POSTGRES_MAX_BIND_PARAMETERS / MESSAGE_INSERT_BIND_PARAMETERS);
const POSTGRES_SQLSTATE_PATTERN = /^[0-9A-Z]{5}$/;
const SAFE_NETWORK_ERROR_CODES = new Set([
  'EAI_AGAIN',
  'ECONNREFUSED',
  'ECONNRESET',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENOTFOUND',
  'ETIMEDOUT',
]);
const SAFE_PAGINATION_ERROR_MESSAGES = new Set([
  'page must be >= 0',
  'page must be 0 when perPage is false',
  'page value too large',
  'perPage must be >= 0',
  'perPage must be false or a safe integer',
]);

class ObservationalMemoryGenerationConflictError extends Error {
  constructor() {
    super('Observational memory generation is no longer current.');
    this.name = 'ObservationalMemoryGenerationConflictError';
  }
}

class ThreadCloneRollbackConflictError extends Error {
  constructor(readonly reason: 'thread' | 'messages' | 'observational_memory') {
    super(`Thread clone rollback conflict: ${reason}`);
    this.name = 'ThreadCloneRollbackConflictError';
  }
}

class MessageMutationConflictError extends Error {
  constructor(readonly messageId: string) {
    super(`Message ${messageId} changed concurrently while its observational memory was being retracted.`);
    this.name = 'MessageMutationConflictError';
  }
}

/**
 * Columns added to the OM table after its initial release.
 * Used in `alterTable({ ifNotExists })` so that databases created on older
 * versions get the new columns automatically.
 *
 * When you add a column to OBSERVATIONAL_MEMORY_SCHEMA in @mastra/core,
 * you MUST also add it here — the unit test `om-migration-columns.test.ts`
 * will fail otherwise.
 */
export const OM_MIGRATION_COLUMNS: string[] = [
  'observedMessageIds',
  'observedTimezone',
  'bufferedObservations',
  'bufferedObservationTokens',
  'bufferedMessageIds',
  'bufferedReflection',
  'bufferedReflectionTokens',
  'bufferedReflectionInputTokens',
  'reflectedObservationLineCount',
  'bufferedObservationChunks',
  'isBufferingObservation',
  'isBufferingReflection',
  'lastBufferedAtTokens',
  'lastBufferedAtTime',
  'metadata',
  'supersededBy',
];

/**
 * Pending-signal columns of the threads table. They are not part of core's
 * shared table schemas, so `init()` adds them to new and existing tables alike.
 * A queued signal is a message row with a NULL `resourceId` under
 * `pendingQueueThreadId(threadId)` until a run takes it and
 * `takenQueueThreadId(threadId)` after, so it is not part of any thread until
 * `saveMessages` moves it to one.
 */
const SIGNAL_THREAD_COLUMNS: Record<string, StorageColumn> = {
  signalRunId: { type: 'text', nullable: true },
};

/**
 * Lock order of message rows. Every statement that locks several message rows
 * locks them by `id COLLATE "C"`, and `saveMessages` and `updateMessages` write
 * them in the same order, so two writers cannot wait on each other's rows.
 * Thread rows are always locked before message rows.
 */
const MESSAGE_LOCK_ORDER = `id COLLATE "C"`;

/** `items` sorted by `MESSAGE_LOCK_ORDER`: `COLLATE "C"` compares the UTF-8 bytes of the ids. */
function sortInMessageLockOrder<T>(items: T[], idOf: (item: T) => string): T[] {
  return items
    .map(item => ({ item, key: Buffer.from(idOf(item)) }))
    .sort((a, b) => Buffer.compare(a.key, b.key))
    .map(({ item }) => item);
}

/**
 * For transactions that wait for a row lock and then read or write rows another
 * transaction may have changed during the wait. Under a REPEATABLE READ session
 * default the snapshot predates the wait, so later statements would miss those
 * rows or fail with serialization errors.
 */
const READ_COMMITTED: TxOptions = { isolationLevel: 'read committed' };

/**
 * For transactions whose first statements, the ones `BEGIN` may travel with on a pipelined
 * connection, are the fence check and row locks: they write nothing, so a refused `BEGIN` leaves no
 * trace. See {@link TxOptions.readOnlyUntilBegin}.
 */
const READ_ONLY_UNTIL_BEGIN: TxOptions = { readOnlyUntilBegin: true };
const READ_COMMITTED_READ_ONLY_UNTIL_BEGIN: TxOptions = { ...READ_COMMITTED, ...READ_ONLY_UNTIL_BEGIN };

/** A statement and its values, built before it is sent. */
type PreparedSaveMessage = {
  id: string;
  threadId: string;
  resourceId: string;
  role: MastraDBMessage['role'];
  type: string;
  createdAt: Date;
  createdAtIso: string;
  contentJson: string;
  returnMessage: MastraDBMessage;
};

type SqlStatement = { query: string; values: unknown[] };

/**
 * The OM schema is imported statically above: the peer dependency range
 * (`@mastra/core >= 1.58.0-alpha.11`) guarantees the export exists. This used to be a
 * dynamic `require` guarded by `typeof require === 'function'` for older core
 * versions, but esbuild rewrites the bare `require` identifier in the ESM
 * bundle to a shim that always throws, and the silent catch meant the
 * published ESM build skipped creating the OM table entirely (#18954).
 */
const _omTableSchema: Record<string, Record<string, any>> = {
  ...OBSERVATIONAL_MEMORY_TABLE_SCHEMA,
  [OM_TABLE]: withObservationalMemoryLifecycleColumns(OBSERVATIONAL_MEMORY_TABLE_SCHEMA?.[OM_TABLE])!,
};
import type {
  StorageResourceType,
  StorageListMessagesInput,
  StorageListMessagesByResourceIdInput,
  StorageListMessagesOutput,
  StorageListThreadsInput,
  StorageListThreadsOutput,
  CreateIndexOptions,
  StorageCloneThreadInput,
  StorageCopyThreadOutput,
  StorageRollbackThreadCloneInput,
  StorageRollbackThreadCloneResult,
  StorageObservationalMemoryCloneReceipt,
  ThreadCloneMetadata,
  ObservationalMemoryRecord,
  ObservationalMemoryHistoryOptions,
  BufferedObservationChunk,
  CreateObservationalMemoryInput,
  ClearObservationalMemoryOptions,
  UpdateActiveObservationsInput,
  UpdateBufferedObservationsInput,
  SwapBufferedToActiveInput,
  SwapBufferedToActiveResult,
  UpdateBufferedReflectionInput,
  SwapBufferedReflectionToActiveInput,
  CreateReflectionGenerationInput,
  ObservationalMemoryWriteGuard,
  ObservationalMemorySourceWriteGuard,
  MessageDeletionSessionLeaseFence,
  ObservationalMemoryRetractionReceipt,
  RetractObservationalMemoryInput,
  RetractObservationalMemoryResult,
  ConditionalThreadErasureDecision,
  ConditionalThreadErasureInput,
  ConditionalThreadErasureResult,
  UpdateObservationalMemoryConfigInput,
  EmptyThreadRollbackCondition,
  PendingSignalEnqueueResult,
  PruneOptions,
  PruneResult,
  RetentionTablesDescriptor,
  RunFence,
  StorageColumn,
  TableRetentionPolicy,
  TABLE_NAMES,
  ApplyWorkingMemoryUpdateInput,
  WorkingMemorySnapshot,
  WorkingMemorySnapshotInput,
  StorageThreadToResourceWorkingMemoryTransitionPreparation,
  StorageTransitionThreadToResourceWorkingMemoryInput,
  StorageTransitionThreadToResourceWorkingMemoryOutput,
  StorageMutateThreadWithWorkingMemoryInput,
  StorageMutateThreadWithWorkingMemoryOutput,
} from '@mastra/core/storage';
import { schemaNamePrefix } from '../../../shared/schema-name';
import { runFlight, sendsFlightsTogether } from '../../client';
import type { TxClient, TxOptions } from '../../client';
import {
  PgDB,
  resolvePgConfig,
  generateTableSQL,
  generateIndexSQL,
  getSchemaName as dbGetSchemaName,
  getTableName as dbGetTableName,
} from '../../db';
import type { PgDomainConfig } from '../../db';
import { normalizeDefaultIndexNames, truncateIdentifierWithHash } from '../../db/constraint-utils';
import { assertRunFence, DB_NOW_MS, withRunFence } from '../../db/run-fencing';
import type { Queryable } from '../../db/run-fencing';
import { toPgJson } from '../../db/sanitize-json';
import { runPrune, runBatchedDelete, resolveTargets } from '../../retention';

// Database row type that includes timezone-aware columns
type MessageRowFromDB = {
  id: string;
  content: string | any;
  role: string;
  type?: string;
  createdAt: Date | string;
  createdAtZ?: Date | string;
  threadId: string;
  resourceId: string | null;
};

type MessageCoordinateRow = Pick<MessageRowFromDB, 'id' | 'threadId' | 'resourceId'>;

/**
 * The working-memory scope a record's `_managedWorkingMemoryScope` marker
 * names: `'unmarked'` when the record carries no marker at all (written before
 * the marker existed), `undefined` when it marks working memory as not managed
 * (`null`). An unreadable config (not JSON, or not an object) is also
 * `undefined`: a retraction's policy fallback does not reach it, a deliberate
 * choice since the column always holds the engine's JSON object.
 */
function getManagedWorkingMemoryScope(config: unknown): 'thread' | 'resource' | 'unmarked' | undefined {
  let parsed = config;
  if (typeof parsed === 'string') {
    try {
      parsed = JSON.parse(parsed);
    } catch {
      return undefined;
    }
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    return undefined;
  }
  if (!Object.prototype.hasOwnProperty.call(parsed, '_managedWorkingMemoryScope')) return 'unmarked';
  const scope = (parsed as Record<string, unknown>)._managedWorkingMemoryScope;
  return scope === 'thread' || scope === 'resource' ? scope : undefined;
}

/**
 * Whether a record's config explicitly marks working memory as not managed
 * (`_managedWorkingMemoryScope: null`), the only state a guarded observer
 * write stamps.
 */
function isNotManagedObservationalMemoryConfig(config: unknown): boolean {
  let parsed = config;
  if (typeof parsed === 'string') {
    try {
      parsed = JSON.parse(parsed);
    } catch {
      return false;
    }
  }
  return (
    typeof parsed === 'object' &&
    parsed !== null &&
    !Array.isArray(parsed) &&
    (parsed as Record<string, unknown>)._managedWorkingMemoryScope === null
  );
}

/**
 * The working-memory scopes the retracted records manage. A record with no
 * marker at all counts as `fallback` when the caller's policy names one; an
 * explicit `null` ("not managed") marker is never overridden.
 */
function getManagedWorkingMemoryScopes(
  records: ReadonlyArray<{ config: unknown }>,
  fallback?: 'thread' | 'resource',
): Set<'thread' | 'resource'> {
  const scopes = new Set<'thread' | 'resource'>();
  for (const record of records) {
    const marked = getManagedWorkingMemoryScope(record.config);
    const scope = marked === 'unmarked' ? fallback : marked;
    if (scope) scopes.add(scope);
  }
  return scopes;
}

function parseMetadata(value: unknown): Record<string, unknown> {
  if (value === null || value === undefined) return {};
  if (typeof value === 'string') {
    try {
      const parsed: unknown = JSON.parse(value);
      if (typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>;
      }
    } catch {
      throw new WorkingMemoryValidationError('Stored metadata is invalid.');
    }
    throw new WorkingMemoryValidationError('Stored metadata is invalid.');
  }
  if (typeof value === 'object' && !Array.isArray(value)) return value as Record<string, unknown>;
  throw new WorkingMemoryValidationError('Stored metadata is invalid.');
}

function asRecord(value: unknown): Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) ? (value as Record<string, unknown>) : {};
}

function isObservationalMemoryMarkerPart(part: unknown): boolean {
  if (typeof part !== 'object' || part === null) return false;
  const type = (part as { type?: unknown }).type;
  if (typeof type !== 'string') return false;
  return (
    type === 'data-om-activation' || type.startsWith('data-om-observation-') || type.startsWith('data-om-buffering-')
  );
}

function stripObservationalMemoryMarkersFromPgContent(rawContent: unknown): { changed: boolean; content: string } {
  let parsed: unknown = rawContent;
  if (typeof rawContent === 'string') {
    try {
      parsed = JSON.parse(rawContent);
    } catch {
      return { changed: false, content: rawContent };
    }
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    return { changed: false, content: typeof rawContent === 'string' ? rawContent : JSON.stringify(rawContent) };
  }
  const parts = (parsed as { parts?: unknown }).parts;
  if (!Array.isArray(parts)) {
    return { changed: false, content: typeof rawContent === 'string' ? rawContent : JSON.stringify(rawContent) };
  }
  const filtered = parts.filter(part => !isObservationalMemoryMarkerPart(part));
  if (filtered.length === parts.length) {
    return { changed: false, content: typeof rawContent === 'string' ? rawContent : JSON.stringify(rawContent) };
  }
  return {
    changed: true,
    content: JSON.stringify({ ...(parsed as Record<string, unknown>), parts: filtered }),
  };
}

function hasNonEmptyBufferedChunks(value: unknown): boolean {
  if (Array.isArray(value)) return value.length > 0;
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (trimmed.length === 0 || trimmed === '[]' || trimmed === 'null') return false;
    try {
      const parsed: unknown = JSON.parse(trimmed);
      return Array.isArray(parsed) ? parsed.length > 0 : parsed !== null && parsed !== undefined;
    } catch {
      return true;
    }
  }
  return false;
}

function hasObservationalMemoryRowActivity(row: {
  lastObservedAt?: Date | string | null;
  lastObservedAtZ?: Date | string | null;
  supersededBy?: string | null;
  generationCount?: number | string | null;
  isObserving?: boolean | string | null;
  isReflecting?: boolean | string | null;
  isBufferingObservation?: boolean | string | null;
  isBufferingReflection?: boolean | string | null;
  lastBufferedAtTime?: Date | string | null;
  lastBufferedAtTokens?: number | string | null;
  lastReflectionAt?: Date | string | null;
  lastReflectionAtZ?: Date | string | null;
  bufferedObservationChunks?: unknown;
  bufferedReflection?: string | null;
  activeObservations?: string | null;
}): boolean {
  return (
    (row.lastObservedAtZ !== undefined && row.lastObservedAtZ !== null) ||
    (row.lastObservedAt !== undefined && row.lastObservedAt !== null) ||
    (row.supersededBy !== undefined && row.supersededBy !== null) ||
    Number(row.generationCount ?? 0) > 0 ||
    row.isObserving === true ||
    row.isObserving === 'true' ||
    row.isReflecting === true ||
    row.isReflecting === 'true' ||
    row.isBufferingObservation === true ||
    row.isBufferingObservation === 'true' ||
    row.isBufferingReflection === true ||
    row.isBufferingReflection === 'true' ||
    (row.lastBufferedAtTime !== undefined && row.lastBufferedAtTime !== null) ||
    Number(row.lastBufferedAtTokens ?? 0) > 0 ||
    (row.lastReflectionAtZ !== undefined && row.lastReflectionAtZ !== null) ||
    (row.lastReflectionAt !== undefined && row.lastReflectionAt !== null) ||
    hasNonEmptyBufferedChunks(row.bufferedObservationChunks) ||
    (typeof row.bufferedReflection === 'string' && row.bufferedReflection.length > 0) ||
    (typeof row.activeObservations === 'string' && row.activeObservations.length > 0)
  );
}

const OBSERVATIONAL_MEMORY_SOURCE_WRITE_SUCCESSOR_METADATA_KEY = 'sourceWriteSuccessor';

function getSourceWriteSuccessorPredecessor(value: unknown): ObservationalMemorySourceWriteGuard | undefined {
  const metadata = parseMetadata(value);
  const successor = asRecord(metadata[OBSERVATIONAL_MEMORY_SOURCE_WRITE_SUCCESSOR_METADATA_KEY]);
  const predecessor = asRecord(successor.predecessor);
  if (
    typeof predecessor.recordId !== 'string' ||
    typeof predecessor.resourceId !== 'string' ||
    (predecessor.threadId !== null && typeof predecessor.threadId !== 'string')
  ) {
    return undefined;
  }
  return {
    recordId: predecessor.recordId,
    threadId: predecessor.threadId,
    resourceId: predecessor.resourceId,
  };
}

function matchesSourceWriteGuardRow(
  row: { id: string; resourceId: string; threadId: string | null },
  guard: ObservationalMemorySourceWriteGuard,
): boolean {
  return row.id === guard.recordId && row.resourceId === guard.resourceId && row.threadId === guard.threadId;
}

function mergeThreadMetadataPreservingWorkingMemory(
  current: Record<string, unknown>,
  update: Record<string, unknown>,
): Record<string, unknown> {
  const merged = { ...current, ...update };
  const currentMastra = asRecord(current.mastra);
  const updateMastra = asRecord(update.mastra);
  if (Object.keys(currentMastra).length > 0 || Object.keys(updateMastra).length > 0) {
    merged.mastra = { ...currentMastra, ...updateMastra };
  }
  const currentValue = typeof current.workingMemory === 'string' ? current.workingMemory : null;
  assertWorkingMemorySnapshotUnchanged({
    currentValue,
    currentMetadata: current,
    proposedValue: update.workingMemory,
    proposedValueProvided: Object.prototype.hasOwnProperty.call(update, 'workingMemory'),
    proposedMetadata: update,
  });
  if (!hasWorkingMemorySnapshotControls(current)) return merged;

  const preserved = preserveWorkingMemorySnapshotControls(current, merged);
  if (Object.prototype.hasOwnProperty.call(current, 'workingMemory')) preserved.workingMemory = current.workingMemory;
  else delete preserved.workingMemory;
  return preserved;
}

function replaceThreadMetadataPreservingWorkingMemory(
  current: Record<string, unknown>,
  proposed: Record<string, unknown> | undefined,
): Record<string, unknown> {
  const next = proposed ?? {};
  const currentValue = typeof current.workingMemory === 'string' ? current.workingMemory : null;
  assertWorkingMemorySnapshotUnchanged({
    currentValue,
    currentMetadata: current,
    proposedValue: proposed?.workingMemory,
    proposedValueProvided: proposed !== undefined && Object.prototype.hasOwnProperty.call(proposed, 'workingMemory'),
    proposedMetadata: proposed,
  });
  if (!hasWorkingMemorySnapshotControls(current)) return next;
  const preserved = preserveWorkingMemorySnapshotControls(current, next);
  if (Object.prototype.hasOwnProperty.call(current, 'workingMemory')) preserved.workingMemory = current.workingMemory;
  return preserved;
}

function mergeObservationalThreadMetadata(
  current: Record<string, unknown>,
  update: Record<string, unknown>,
): Record<string, unknown> {
  const currentMastra = asRecord(current.mastra);
  const updateMastra = asRecord(update.mastra);
  if (!Object.prototype.hasOwnProperty.call(updateMastra, 'om')) return current;
  return { ...current, mastra: { ...currentMastra, om: updateMastra.om } };
}

function getSchemaName(schema?: string) {
  return schema ? `"${schema}"` : '"public"';
}

function getTableName({ indexName, schemaName }: { indexName: string; schemaName?: string }) {
  const quotedIndexName = `"${indexName}"`;
  return schemaName ? `${schemaName}.${quotedIndexName}` : quotedIndexName;
}

/**
 * Generate SQL placeholder string for IN clauses.
 * @param count - Number of placeholders to generate
 * @param startIndex - Starting index for placeholders (default: 1)
 * @returns Comma-separated placeholder string, e.g. "$1, $2, $3"
 */
function inPlaceholders(count: number, startIndex = 1): string {
  return Array.from({ length: count }, (_, i) => `$${i + startIndex}`).join(', ');
}

/**
 * Bind dates as UTC strings because node-postgres serializes Date parameters
 * for TIMESTAMP columns using the process's local timezone.
 */
function toUtcISOString(date: Date): string {
  return date.toISOString();
}

/**
 * Read a `timestamp without time zone` column written from a UTC ISO string. Postgres drops the
 * zone on input, so the stored wall time is UTC; node-postgres parses it as local time.
 */
function utcFromTimestampWithoutTimeZone(value: Date | string): Date {
  if (value instanceof Date) {
    return new Date(
      Date.UTC(
        value.getFullYear(),
        value.getMonth(),
        value.getDate(),
        value.getHours(),
        value.getMinutes(),
        value.getSeconds(),
        value.getMilliseconds(),
      ),
    );
  }
  return new Date(/[zZ]|[+-]\d{2}:?\d{2}$/.test(value) ? value : `${value.replace(' ', 'T')}Z`);
}

function hasSameUniqueStrings(left: readonly string[], right: readonly string[]): boolean {
  if (left.length !== right.length || new Set(left).size !== left.length || new Set(right).size !== right.length) {
    return false;
  }
  const sortedLeft = [...left].sort();
  const sortedRight = [...right].sort();
  return sortedLeft.every((value, index) => value === sortedRight[index]);
}

function sortedUniqueStrings(values: Iterable<string | null | undefined>): string[] {
  return [...new Set([...values].filter((value): value is string => typeof value === 'string'))].sort();
}

function hasSameMessageCoordinates(
  left: readonly MessageCoordinateRow[],
  right: readonly MessageCoordinateRow[],
): boolean {
  if (left.length !== right.length) return false;
  const rightById = new Map(right.map(message => [message.id, message]));
  return left.every(message => {
    const current = rightById.get(message.id);
    return current?.threadId === message.threadId && current.resourceId === message.resourceId;
  });
}

function snapshotRunFence(fence: RunFence | undefined): RunFence | undefined {
  return fence ? { runId: fence.runId, generation: fence.generation, ownerId: fence.ownerId } : undefined;
}

function snapshotFenceCeiling(
  ceiling: { runId: string; maxGeneration: number } | undefined,
): { runId: string; maxGeneration: number } | undefined {
  return ceiling ? { runId: ceiling.runId, maxGeneration: ceiling.maxGeneration } : undefined;
}

export class MemoryPG extends MemoryStorage {
  override readonly supportsPartialThreadUpdate = true;
  readonly supportsObservationalMemory = true;
  override readonly supportsPendingSignals = true;
  readonly supportsObservationalMemorySourceWriteGuards = true;
  readonly supportsObservationalMemoryThreadCursorReset = true;
  readonly supportsAtomicObservationalMemoryRetraction = true;
  readonly supportsConditionalThreadErasure = true;
  readonly supportsFencedThreadLifecycle = true;
  override readonly supportsConditionalEmptyThreadDelete = true;
  readonly supportsSessionLeaseFencedMessageDeletion = true;
  readonly supportsRevisionedWorkingMemory = true;
  readonly supportsThreadUpdatedBeforeFilter = true;
  readonly supportsAtomicThreadCloneRollback = true;
  readonly supportsThreadCloneSourceSnapshot = true;
  // Upstream's atomic `mergeResourceWorkingMemory` path is deliberately not
  // advertised (`supportsAtomicWorkingMemoryMerge` stays false): it bypasses
  // the revisioned, lock-governed working-memory snapshot contract
  // (`supportsRevisionedWorkingMemory`) that every fork working-memory write
  // goes through.
  readonly supportsObservationalMemoryHistorySearch = true;

  /**
   * Retention-eligible tables. `threads`, `messages`, and `resources` all anchor
   * on the timezone-aware `createdAtZ` mirror column (kept in sync by triggers),
   * and are indexed for fast batched deletes. Cascade order is enforced in
   * `prune()` (children before threads), not here. Observational memory has no
   * timestamp anchor and is deliberately excluded.
   *
   * Run fences anchor on `retiredAt` (epoch ms), which stays NULL until the
   * execution holding the fence settles, so a running execution's fence is
   * never pruned.
   */
  static override readonly retentionTables: RetentionTablesDescriptor = {
    messages: { table: TABLE_MESSAGES, column: 'createdAtZ', indexed: true },
    resources: { table: TABLE_RESOURCES, column: 'createdAtZ', indexed: true },
    threads: { table: TABLE_THREADS, column: 'createdAtZ', indexed: true },
    runFences: { table: TABLE_MEMORY_RUN_FENCES, column: 'retiredAt', indexed: true, anchorType: 'epoch-ms' },
  };

  #db: PgDB;
  #schema: string;
  #skipDefaultIndexes?: boolean;
  #indexes?: CreateIndexOptions[];

  /** Tables managed by this domain */
  static readonly MANAGED_TABLES = [TABLE_THREADS, TABLE_MESSAGES, TABLE_RESOURCES, OM_TABLE] as const;

  constructor(config: PgDomainConfig) {
    super();
    const { client, readClient, schemaName, disableInit, skipDefaultIndexes, indexes } = resolvePgConfig(config);
    this.#db = new PgDB({ client, readClient, schemaName, disableInit, skipDefaultIndexes });
    this.#schema = schemaName || 'public';
    this.#skipDefaultIndexes = skipDefaultIndexes;
    // Filter indexes to only those for tables managed by this domain
    this.#indexes = indexes?.filter(idx => (MemoryPG.MANAGED_TABLES as readonly string[]).includes(idx.table));
  }

  private async renameLegacyOmLookupIndex(indexName: string): Promise<void> {
    if (this.#db.isExternalSchemaMode() || this.#schema === 'public' || indexName === OM_LOOKUP_INDEX) return;

    // PostgresStore's init snapshot already answers the common warm-init case.
    // Only a snapshot that contains the legacy name needs the migration DDL;
    // a cold/direct domain init falls through to the live catalog check.
    const desiredInSnapshot = this.#db.getSchemaSnapshotIndex(indexName);
    const legacyInSnapshot = this.#db.getSchemaSnapshotIndex(OM_LOOKUP_INDEX);
    if (desiredInSnapshot === true || legacyInSnapshot === false) return;

    await this.#db.client.tx(async tx => {
      // Serialize the check and rename across migration processes. Without a
      // lock, two initializers can both observe the legacy name and the loser
      // fails after the winner has renamed it.
      await tx.none('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [
        `mastra:om-lookup-index:${this.#schema}`,
      ]);

      const existingIndexes = await tx.manyOrNone<{ indexname: string }>(
        `SELECT indexname
         FROM pg_catalog.pg_indexes
         WHERE schemaname = $1
           AND tablename = $2
           AND indexname IN ($3, $4)`,
        [this.#schema, OM_TABLE, OM_LOOKUP_INDEX, indexName],
      );
      const existingNames = new Set(existingIndexes.map(index => index.indexname));
      if (existingNames.has(indexName) || !existingNames.has(OM_LOOKUP_INDEX)) return;

      await tx.none(
        `ALTER INDEX IF EXISTS ${dbGetSchemaName(this.#schema)}."${OM_LOOKUP_INDEX}" RENAME TO "${indexName}"`,
      );
    });
  }

  async init(): Promise<void> {
    await this.#db.createTable({ tableName: TABLE_THREADS, schema: TABLE_SCHEMAS[TABLE_THREADS] });
    await this.#db.createTable({ tableName: TABLE_MESSAGES, schema: TABLE_SCHEMAS[TABLE_MESSAGES] });
    await this.#db.createTable({ tableName: TABLE_RESOURCES, schema: TABLE_SCHEMAS[TABLE_RESOURCES] });

    // Reuse the module-level `_omTableSchema` (static import). Don't switch
    // this to `await import('@mastra/core/storage')`: that used to deadlock
    // `mastra build` output, because bundlers rewrite the dynamic import to
    // point at the entry chunk that statically depends on this file, so the
    // cycle never resolves when storage initializes during module
    // evaluation (#18298).
    const omSchema = _omTableSchema?.[OM_TABLE];

    if (omSchema) {
      await this.#db.createTable({
        tableName: OM_TABLE as any,
        schema: omSchema,
      });
      // Add new OM columns for backwards compatibility with existing databases
      await this.#db.alterTable({
        tableName: OM_TABLE as any,
        schema: omSchema,
        ifNotExists: OM_MIGRATION_COLUMNS,
      });
    }
    await this.#db.alterTable({
      tableName: TABLE_MESSAGES,
      schema: TABLE_SCHEMAS[TABLE_MESSAGES],
      ifNotExists: ['resourceId'],
    });
    await this.#db.alterTable({
      tableName: TABLE_THREADS,
      schema: SIGNAL_THREAD_COLUMNS,
      ifNotExists: Object.keys(SIGNAL_THREAD_COLUMNS),
    });
    if (omSchema) {
      // Create index on lookupKey for efficient OM queries. Keep the schema
      // prefix aligned with getExportDDL() so external validation recognizes
      // the index created by the exported schema.
      const omTableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });
      const omIndexName = truncateIdentifierWithHash(
        this.#schema !== 'public' ? `${schemaNamePrefix(this.#schema)}_${OM_LOOKUP_INDEX}` : OM_LOOKUP_INDEX,
      );
      await this.renameLegacyOmLookupIndex(omIndexName);
      await this.#db.createIndexFromStatement(
        omIndexName,
        `CREATE INDEX IF NOT EXISTS "${omIndexName}" ON ${omTableName} ("lookupKey")`,
      );
      await this.#backfillSupersededBy(omTableName);
    }
    await this.#db.createTable({
      tableName: TABLE_MEMORY_RUN_FENCES as TABLE_NAMES,
      schema: RUN_FENCING_TABLE_SCHEMAS[TABLE_MEMORY_RUN_FENCES],
    });
    await this.createDefaultIndexes();
    await this.createCustomIndexes();
  }

  /**
   * Lazily ensures a btree index exists on each configured policy's retention
   * anchor column so age-based `prune()` deletes stay fast on large tables.
   * Called from the prune path (not init) so only deployments that configure
   * retention pay the index's write/disk overhead. Best-effort: failures are
   * logged and pruning proceeds (correct, just slower).
   * Created even with `skipDefaultIndexes` — retention is an explicit opt-in,
   * so its supporting index is not part of the default index set.
   */
  private async ensureRetentionIndexes(policies: Record<string, TableRetentionPolicy>): Promise<void> {
    const prefix = this.#schema && this.#schema !== 'public' ? `${schemaNamePrefix(this.#schema)}_` : '';
    for (const [key, entry] of Object.entries(MemoryPG.retentionTables)) {
      if (!entry.indexed || !policies[key]) continue;
      try {
        await this.#db.ensureIndex({
          indexName: `${prefix}mastra_${key}_retention_idx`,
          tableName: entry.table as TABLE_NAMES,
          column: entry.column,
        });
      } catch (error) {
        if (this.#db.isExternalSchemaMode()) throw error;
        this.logger?.warn?.(`Failed to create retention index for ${entry.table}:`, error);
      }
    }
  }

  /**
   * Returns default index definitions for the memory domain tables.
   * @param schemaPrefix - Prefix for index names (e.g. "my_schema_" or "")
   */
  static getDefaultIndexDefs(schemaPrefix: string): CreateIndexOptions[] {
    return normalizeDefaultIndexNames([
      {
        name: truncateIdentifierWithHash(`${schemaPrefix}mastra_threads_resourceid_createdat_idx`),
        table: TABLE_THREADS,
        columns: ['resourceId', 'createdAt DESC'],
      },
      // listThreads filters and counts by metadata containment (@>); without this every call scans the table.
      {
        name: `${schemaPrefix}mastra_threads_metadata_gin_idx`,
        table: TABLE_THREADS,
        columns: ['metadata'],
        method: 'gin',
        opclass: 'jsonb_path_ops',
      },
      {
        name: truncateIdentifierWithHash(`${schemaPrefix}mastra_messages_thread_id_createdat_idx`),
        table: TABLE_MESSAGES,
        columns: ['thread_id', 'createdAt DESC'],
      },
    ]);
  }

  /**
   * Returns all DDL statements for this domain: tables (threads, messages, resources, OM), indexes.
   * Used by exportSchemas to produce a complete, reproducible schema export.
   */
  static getExportDDL(schemaName?: string): string[] {
    const statements: string[] = [];
    const parsedSchema = schemaName ? schemaNamePrefix(schemaName) : '';
    const schemaPrefix = parsedSchema && parsedSchema !== 'public' ? `${parsedSchema}_` : '';
    const quotedSchemaName = dbGetSchemaName(schemaName);

    // Tables: threads, messages, resources
    for (const tableName of [TABLE_THREADS, TABLE_MESSAGES, TABLE_RESOURCES] as const) {
      statements.push(
        generateTableSQL({
          tableName,
          schema: TABLE_SCHEMAS[tableName],
          schemaName,
          includeAllConstraints: true,
        }),
      );
    }
    for (const [tableName, columns] of [[TABLE_THREADS, SIGNAL_THREAD_COLUMNS]] as const) {
      const fullTableName = dbGetTableName({ indexName: tableName, schemaName: quotedSchemaName });
      for (const column of Object.keys(columns)) {
        statements.push(`ALTER TABLE ${fullTableName} ADD COLUMN IF NOT EXISTS "${column}" TEXT;`);
      }
    }

    // Observational memory table (if schema available in this version of core)
    const omSchema = _omTableSchema?.[OM_TABLE];
    if (omSchema) {
      statements.push(
        generateTableSQL({
          tableName: OM_TABLE as any,
          schema: omSchema,
          schemaName,
          includeAllConstraints: true,
        }),
      );
      // idx_om_lookup_key index
      const fullOmTableName = dbGetTableName({ indexName: OM_TABLE, schemaName: quotedSchemaName });
      const omIndexName = truncateIdentifierWithHash(`${schemaPrefix}${OM_LOOKUP_INDEX}`);
      statements.push(`CREATE INDEX IF NOT EXISTS "${omIndexName}" ON ${fullOmTableName} ("lookupKey");`);
    }

    // Default indexes
    for (const idx of MemoryPG.getDefaultIndexDefs(schemaPrefix)) {
      statements.push(generateIndexSQL(idx, schemaName));
    }

    statements.push(
      generateTableSQL({
        tableName: TABLE_MEMORY_RUN_FENCES as TABLE_NAMES,
        schema: RUN_FENCING_TABLE_SCHEMAS[TABLE_MEMORY_RUN_FENCES],
        schemaName,
        includeAllConstraints: true,
      }),
    );

    return statements;
  }

  /**
   * Returns default index definitions for this instance's schema.
   */
  getDefaultIndexDefinitions(): CreateIndexOptions[] {
    const schemaPrefix = this.#schema !== 'public' ? `${schemaNamePrefix(this.#schema)}_` : '';
    return MemoryPG.getDefaultIndexDefs(schemaPrefix);
  }

  /**
   * Creates default indexes for optimal query performance.
   */
  async createDefaultIndexes(): Promise<void> {
    if (this.#skipDefaultIndexes) {
      return;
    }

    for (const indexDef of this.getDefaultIndexDefinitions()) {
      try {
        await this.#db.createIndex(indexDef);
      } catch (error) {
        if (this.#db.isExternalSchemaMode()) throw error;
        // Log but continue - indexes are performance optimizations
        this.logger?.warn?.(`Failed to create index ${indexDef.name}:`, error);
      }
    }
  }

  /**
   * Creates custom user-defined indexes for this domain's tables.
   */
  async createCustomIndexes(): Promise<void> {
    if (!this.#indexes || this.#indexes.length === 0) {
      return;
    }

    for (const indexDef of this.#indexes) {
      try {
        await this.#db.createIndex(indexDef);
      } catch (error) {
        if (this.#db.isExternalSchemaMode()) throw error;
        // Log but continue - indexes are performance optimizations
        this.logger?.warn?.(`Failed to create custom index ${indexDef.name}:`, error);
      }
    }
  }

  async dangerouslyClearAll(): Promise<void> {
    await this.#db.clearTable({ tableName: TABLE_MESSAGES });
    await this.#db.clearTable({ tableName: TABLE_THREADS });
    await this.#db.clearTable({ tableName: TABLE_RESOURCES });
    await this.#db.clearTable({ tableName: TABLE_MEMORY_RUN_FENCES as TABLE_NAMES });
  }

  // Fence reads and writes always go to the primary client: a replica's stale
  // view of a fence would let a superseded write through.

  supportsRunFencing(): boolean {
    return true;
  }

  #runFencesTable(): string {
    return getTableName({ indexName: TABLE_MEMORY_RUN_FENCES, schemaName: getSchemaName(this.#schema) });
  }

  /** Runs `write` behind the run's fence check when it carries a fence. */
  #fenced<T>(fence: RunFence | undefined, operation: string, write: (q: Queryable) => Promise<T>): Promise<T> {
    return withRunFence(
      this.#db.client,
      this.#runFencesTable(),
      snapshotRunFence(resolveRunFence(this, snapshotRunFence(fence))),
      operation,
      write,
    );
  }

  private async lockMemoryRunFence(t: TxClient, runId: string): Promise<void> {
    await t.none('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [`mastra:memory-run-fence:${runId}`]);
  }

  async raiseRunFence(fence: RunFence): Promise<boolean> {
    const frozenFence = snapshotRunFence(fence)!;
    try {
      // Serialize with `fenceCeiling` checks even when no row exists yet so a
      // ceiling read on a missing row cannot race fence creation.
      return await this.#db.client.tx(async t => {
        await this.lockMemoryRunFence(t, frozenFence.runId);
        // One statement: inserts the first fence, raises an older one, and
        // re-affirms an identical one; any other existing fence is left alone
        // and no row comes back. Every write un-retires the fence.
        const current = await t.oneOrNone(
          `INSERT INTO ${this.#runFencesTable()} AS f ("runId", generation, "ownerId")
           VALUES ($1, $2, $3)
           ON CONFLICT ("runId") DO UPDATE
             SET generation = EXCLUDED.generation, "ownerId" = EXCLUDED."ownerId", "retiredAt" = NULL
           WHERE f.generation < EXCLUDED.generation
              OR (f.generation = EXCLUDED.generation AND f."ownerId" = EXCLUDED."ownerId")
           RETURNING "runId"`,
          [frozenFence.runId, frozenFence.generation, frozenFence.ownerId],
        );
        return current !== null;
      });
    } catch (error) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'RAISE_RUN_FENCE', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { runId: frozenFence.runId },
        },
        error,
      );
    }
  }

  async retireRunFence(fence: RunFence): Promise<boolean> {
    const frozenFence = snapshotRunFence(fence)!;
    try {
      const retired = await this.#db.client.oneOrNone(
        `UPDATE ${this.#runFencesTable()}
         SET "retiredAt" = ${DB_NOW_MS}
         WHERE "runId" = $1 AND generation = $2 AND "ownerId" = $3
         RETURNING "runId"`,
        [frozenFence.runId, frozenFence.generation, frozenFence.ownerId],
      );
      return retired !== null;
    } catch (error) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'RETIRE_RUN_FENCE', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { runId: frozenFence.runId },
        },
        error,
      );
    }
  }

  /**
   * Deletes rows older than the configured `maxAge` per table, in bounded,
   * batched, cancellable chunks. Tables are pruned children-first (messages and
   * resources before threads) since PostgreSQL has no FK cascade in this schema.
   * Unset tables are kept forever.
   *
   * When a `messages` policy is set, semantic-recall embeddings for pruned
   * messages are also swept from same-schema `memory_messages*` vector tables
   * (best-effort, mirroring `deleteThread`). Embeddings held in an external
   * vector store are out of reach and must be pruned by the operator.
   */
  async prune(policies: Record<string, TableRetentionPolicy>, options?: PruneOptions): Promise<PruneResult[]> {
    await this.ensureRetentionIndexes(policies);
    const targets = resolveTargets({
      policies,
      descriptor: MemoryPG.retentionTables,
      order: ['messages', 'resources', 'threads', 'runFences'],
    });
    const results = await runPrune({ db: this.#db, domain: 'memory', targets, options });
    if (policies['messages']) {
      await this.pruneOrphanedVectorRows(policies['messages'], options);
    }
    return results;
  }

  /**
   * Best-effort sweep of semantic-recall vector rows whose source message no
   * longer exists (e.g. it was just pruned), so recall doesn't keep returning
   * embeddings that resolve to nothing. Only same-schema default vector tables
   * (`memory_messages*`) are covered — the same set `deleteThread` cleans up.
   * Failures are logged, never thrown: vector cleanup must not fail the prune.
   */
  private async pruneOrphanedVectorRows(policy: TableRetentionPolicy, options?: PruneOptions): Promise<void> {
    try {
      const schemaName = this.#schema || 'public';
      const vectorTables = await this.#db.client.manyOrNone<{ tablename: string }>(
        `
        SELECT tablename
        FROM pg_tables
        WHERE schemaname = $1
        AND (tablename = 'memory_messages' OR tablename LIKE 'memory\\_messages\\_%' ESCAPE '\\')
      `,
        [schemaName],
      );

      const messagesTable = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
      for (const { tablename } of vectorTables) {
        const vectorTableName = getTableName({ indexName: tablename, schemaName: getSchemaName(this.#schema) });
        await runBatchedDelete({
          deleteBatch: async limit => {
            const result = await this.#db.client.query(
              `
              DELETE FROM ${vectorTableName}
              WHERE ctid IN (
                SELECT v.ctid FROM ${vectorTableName} v
                WHERE v.metadata->>'message_id' IS NOT NULL
                AND NOT EXISTS (SELECT 1 FROM ${messagesTable} m WHERE m.id = v.metadata->>'message_id')
                LIMIT $1
              )
            `,
              [limit],
            );
            return result.rowCount ?? 0;
          },
          batchSize: policy.batchSize ?? 1000,
          options,
        });
      }
    } catch (error) {
      this.logger?.warn?.('Failed to sweep orphaned semantic-recall vector rows after prune:', error);
    }
  }

  /**
   * Normalizes message row from database by applying createdAtZ fallback
   */
  private normalizeMessageRow(row: MessageRowFromDB): Omit<MessageRowFromDB, 'createdAtZ'> {
    return {
      id: row.id,
      content: row.content,
      role: row.role,
      type: row.type,
      createdAt: row.createdAtZ || row.createdAt,
      threadId: row.threadId,
      resourceId: row.resourceId,
    };
  }

  async getThreadById({
    threadId,
    resourceId,
  }: {
    threadId: string;
    resourceId?: string;
  }): Promise<StorageThreadType | null> {
    return this.#getThreadById(this.#db.readClient, { threadId, resourceId });
  }

  /**
   * Thread lookup against an explicit client. Mutation paths pass the writer so
   * a lagging read replica cannot produce false not-found or stale metadata.
   */
  async #getThreadById(
    client: Queryable,
    { threadId, resourceId }: { threadId: string; resourceId?: string },
  ): Promise<StorageThreadType | null> {
    try {
      const tableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });

      let query = `SELECT * FROM ${tableName} WHERE id = $1`;
      let params: any[] = [threadId];

      if (resourceId !== undefined) {
        query += ` AND "resourceId" = $2`;
        params.push(resourceId);
      }

      const thread = await client.oneOrNone<StorageThreadType & { createdAtZ: Date; updatedAtZ: Date }>(query, params);

      if (!thread) {
        return null;
      }

      return {
        id: thread.id,
        resourceId: thread.resourceId,
        title: thread.title,
        metadata: typeof thread.metadata === 'string' ? JSON.parse(thread.metadata) : thread.metadata,
        createdAt: thread.createdAtZ || thread.createdAt,
        updatedAt: thread.updatedAtZ || thread.updatedAt,
      };
    } catch (error) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'GET_THREAD_BY_ID', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: {
            threadId,
          },
        },
        error,
      );
    }
  }

  /**
   * Atomically reassign a thread and all of its messages to a different resource.
   *
   * Runs inside a single transaction and takes a `SELECT ... FOR UPDATE` row lock on the
   * thread, so overlapping transfers of the same thread serialize and can never interleave
   * the thread update with the message update. Either both the thread and every message move
   * to the new resource, or neither does — there is no split-ownership window. The thread's
   * `createdAt` is preserved. Callers are responsible for authorizing the reassignment.
   */
  async updateThreadResourceId({
    threadId,
    resourceId,
  }: {
    threadId: string;
    resourceId: string;
  }): Promise<StorageThreadType> {
    const threadsTable = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const messagesTable = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });

    try {
      return await this.#db.client.tx(async t => {
        // Lock the thread row for the duration of the transaction. Concurrent transfers of the
        // same thread block here until this transaction commits, so they cannot interleave.
        const thread = await t.oneOrNone<StorageThreadType & { createdAtZ: Date; updatedAtZ: Date }>(
          `SELECT * FROM ${threadsTable} WHERE id = $1 FOR UPDATE`,
          [threadId],
        );

        if (!thread) {
          throw new Error(`Thread "${threadId}" not found`);
        }

        const normalized: StorageThreadType = {
          id: thread.id,
          resourceId: thread.resourceId,
          title: thread.title,
          metadata: typeof thread.metadata === 'string' ? JSON.parse(thread.metadata) : thread.metadata,
          createdAt: thread.createdAtZ || thread.createdAt,
          updatedAt: thread.updatedAtZ || thread.updatedAt,
        };

        if (thread.resourceId === resourceId) {
          return normalized;
        }

        await t.none(
          `UPDATE ${threadsTable} SET "resourceId" = $1, "updatedAt" = NOW(), "updatedAtZ" = NOW() WHERE id = $2`,
          [resourceId, threadId],
        );
        // In lock order: a save can be moving these rows to another thread without holding this one.
        // The outer thread_id test lets the join use the thread index instead of scanning the table.
        await t.none(
          `WITH locked AS (
             SELECT id FROM ${messagesTable} WHERE thread_id = $2 ORDER BY ${MESSAGE_LOCK_ORDER} FOR UPDATE
           )
           UPDATE ${messagesTable} m SET "resourceId" = $1 FROM locked WHERE m.id = locked.id AND m.thread_id = $2`,
          [resourceId, threadId],
        );

        return { ...normalized, resourceId, updatedAt: new Date() };
      }, READ_COMMITTED);
    } catch (error) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'UPDATE_THREAD_RESOURCE_ID', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId, resourceId },
        },
        error,
      );
    }
  }

  public async listThreads(args: StorageListThreadsInput): Promise<StorageListThreadsOutput> {
    const { page = 0, perPage: perPageInput, orderBy, filter } = args;

    try {
      // Validate pagination input before normalization
      // This ensures page === 0 when perPageInput === false
      this.validatePaginationInput(page, perPageInput === undefined ? 100 : perPageInput);
    } catch (error) {
      throw new MastraError({
        id: createStorageErrorId('PG', 'LIST_THREADS', 'INVALID_PAGE'),
        domain: ErrorDomain.STORAGE,
        category: ErrorCategory.USER,
        text: this.getSafePaginationErrorText(error),
        details: this.getSafePaginationDetails(page, perPageInput),
      });
    }

    const perPage = normalizePerPage(perPageInput, 100);

    if (
      filter?.updatedBefore !== undefined &&
      (!(filter.updatedBefore instanceof Date) || Number.isNaN(filter.updatedBefore.getTime()))
    ) {
      throw new MastraError({
        id: createStorageErrorId('PG', 'LIST_THREADS', 'INVALID_UPDATED_BEFORE'),
        domain: ErrorDomain.STORAGE,
        category: ErrorCategory.USER,
        text: 'updatedBefore must be a valid Date',
        details: { hasUpdatedBeforeFilter: true },
      });
    }

    // Validate metadata keys to prevent SQL injection
    try {
      this.validateMetadataKeys(filter?.metadata);
    } catch {
      throw new MastraError({
        id: createStorageErrorId('PG', 'LIST_THREADS', 'INVALID_METADATA_KEY'),
        domain: ErrorDomain.STORAGE,
        category: ErrorCategory.USER,
        text: 'Invalid metadata filter',
        details: { hasMetadataFilter: filter?.metadata !== undefined },
      });
    }

    const { field, direction } = this.parseOrderBy(orderBy);
    const { offset, perPage: perPageForResponse } = calculatePagination(page, perPageInput, perPage);

    try {
      const tableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
      const whereClauses: string[] = [];
      const queryParams: any[] = [];
      let paramIndex = 1;

      // Add resourceId filter if provided
      if (filter?.resourceId) {
        whereClauses.push(`"resourceId" = $${paramIndex}`);
        queryParams.push(filter.resourceId);
        paramIndex++;
      }

      if (filter?.updatedBefore) {
        whereClauses.push(`COALESCE("updatedAtZ", "updatedAt") < $${paramIndex}`);
        queryParams.push(filter.updatedBefore);
        paramIndex++;
      }

      // Add metadata filters if provided (AND logic)
      // Uses JSONB containment (@>) to avoid SQL injection and correctly match all value types including null
      // Cast through JSONB so filters work with both current JSONB and legacy TEXT columns.
      if (filter?.metadata && Object.keys(filter.metadata).length > 0) {
        for (const [key, value] of Object.entries(filter.metadata)) {
          // Use JSONB containment operator - no key interpolation needed
          whereClauses.push(`metadata::jsonb @> $${paramIndex}::jsonb`);
          // Build a small JSON object for each key-value pair
          queryParams.push(toPgJson({ [key]: value }));
          paramIndex++;
        }
      }

      const whereClause = whereClauses.length > 0 ? `WHERE ${whereClauses.join(' AND ')}` : '';
      const baseQuery = `FROM ${tableName} ${whereClause}`;

      const countQuery = `SELECT COUNT(*) ${baseQuery}`;
      const countResult = await this.#db.readClient.one(countQuery, queryParams);
      const total = parseInt(countResult.count, 10);

      if (total === 0) {
        return {
          threads: [],
          total: 0,
          page,
          perPage: perPageForResponse,
          hasMore: false,
        };
      }

      const limitValue = perPageInput === false ? total : perPage;
      // Select both standard and timezone-aware columns (*Z) for proper UTC timestamp handling
      const dataQuery = `SELECT id, "resourceId", title, metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ" ${baseQuery} ORDER BY COALESCE("${field}Z", "${field}") ${direction}, "id" ${direction} LIMIT $${paramIndex} OFFSET $${paramIndex + 1}`;
      const rows = await this.#db.readClient.manyOrNone<StorageThreadType & { createdAtZ: Date; updatedAtZ: Date }>(
        dataQuery,
        [...queryParams, limitValue, offset],
      );

      const threads = (rows || []).map(thread => ({
        id: thread.id,
        resourceId: thread.resourceId,
        title: thread.title,
        metadata: typeof thread.metadata === 'string' ? JSON.parse(thread.metadata) : thread.metadata,
        // Use timezone-aware columns (*Z) for correct UTC timestamps, with fallback for legacy data
        createdAt: thread.createdAtZ || thread.createdAt,
        updatedAt: thread.updatedAtZ || thread.updatedAt,
      }));

      return {
        threads,
        total,
        page,
        perPage: perPageForResponse,
        hasMore: perPageInput === false ? false : offset + perPage < total,
      };
    } catch (rawError) {
      throw this.createAndTrackSafeStorageError({
        operation: 'LIST_THREADS',
        text: 'Failed to list PostgreSQL threads',
        details: {
          hasResourceIdFilter: Boolean(filter?.resourceId),
          hasMetadataFilter: Boolean(filter?.metadata),
          page,
        },
        rawError,
      });
    }
  }

  async saveThread({
    thread,
    observationalMemorySourceWriteGuard,
    fence,
    ifNotExists,
    creationReceipt,
  }: {
    thread: StorageThreadType;
    observationalMemorySourceWriteGuard?: ObservationalMemorySourceWriteGuard;
    fence?: RunFence;
    ifNotExists?: boolean;
    creationReceipt?: { created: boolean; status?: 'created' | 'existing' };
  }): Promise<StorageThreadType> {
    assertNotQueueThreadId(thread.id, 'saveThread');
    const tableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    if (
      observationalMemorySourceWriteGuard &&
      (observationalMemorySourceWriteGuard.resourceId !== thread.resourceId ||
        (observationalMemorySourceWriteGuard.threadId !== null &&
          observationalMemorySourceWriteGuard.threadId !== thread.id))
    ) {
      throw new ObservationalMemorySourceWriteConflictError(
        'Observational memory source write guard does not match the target thread.',
      );
    }
    try {
      const createdAt = toUtcISOString(thread.createdAt);
      const updatedAt = toUtcISOString(thread.updatedAt);
      const resolvedFence = snapshotRunFence(resolveRunFence(this, snapshotRunFence(fence)));
      return await this.#db.client.tx(async t => {
        if (resolvedFence) await assertRunFence(t, this.#runFencesTable(), resolvedFence, 'saveThread');
        await this.lockThreadLifecycles(t, [thread.id]);
        if (observationalMemorySourceWriteGuard) {
          await this.lockObservationalMemoryResource(t, observationalMemorySourceWriteGuard.resourceId);
          await this.assertObservationalMemorySourceRecordExists(t, observationalMemorySourceWriteGuard);
        }
        await this.lockWorkingMemoryTarget(t, 'thread', thread.id);
        const currentRow = await t.oneOrNone<
          StorageThreadType & { createdAtZ: Date | string; updatedAtZ: Date | string }
        >(`SELECT * FROM ${tableName} WHERE id = $1 FOR UPDATE`, [thread.id]);
        if (ifNotExists && currentRow) {
          if (creationReceipt) {
            creationReceipt.created = false;
            creationReceipt.status = 'existing';
          }
          return {
            id: currentRow.id,
            resourceId: currentRow.resourceId,
            title: currentRow.title,
            metadata: currentRow.metadata == null ? undefined : parseMetadata(currentRow.metadata),
            createdAt: new Date(currentRow.createdAtZ || currentRow.createdAt),
            updatedAt: new Date(currentRow.updatedAtZ || currentRow.updatedAt),
          };
        }
        if (
          observationalMemorySourceWriteGuard &&
          currentRow &&
          currentRow.resourceId !== observationalMemorySourceWriteGuard.resourceId
        ) {
          throw new ObservationalMemorySourceWriteConflictError(
            'Observational memory source write guard does not match the stored thread owner.',
          );
        }
        const currentMetadata = currentRow ? parseMetadata(currentRow.metadata) : undefined;
        if (currentRow) {
          assertGovernedThreadResourceUnchanged({
            currentResourceId: currentRow.resourceId,
            currentMetadata,
            proposedResourceId: thread.resourceId,
          });
        }
        const proposedMetadata = currentMetadata
          ? replaceThreadMetadataPreservingWorkingMemory(currentMetadata, thread.metadata)
          : (thread.metadata ?? {});
        const metadata =
          currentMetadata && hasWorkingMemorySnapshotControls(currentMetadata)
            ? proposedMetadata
            : (reincarnateWorkingMemorySnapshotMetadata(proposedMetadata) ?? {});
        const row = ifNotExists
          ? await t.oneOrNone<StorageThreadType & { createdAtZ: Date | string; updatedAtZ: Date | string }>(
              `INSERT INTO ${tableName} (
                id, "resourceId", title, metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ"
              ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
              ON CONFLICT (id) DO NOTHING
              RETURNING *`,
              [
                thread.id,
                thread.resourceId,
                thread.title,
                thread.metadata === undefined && !Object.keys(metadata).length ? null : toPgJson(metadata),
                createdAt,
                createdAt,
                updatedAt,
                updatedAt,
              ],
            )
          : await t.oneOrNone<StorageThreadType & { createdAtZ: Date | string; updatedAtZ: Date | string }>(
              `INSERT INTO ${tableName} AS t (
                id, "resourceId", title, metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ"
              ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
              ON CONFLICT (id) DO UPDATE SET
                title = EXCLUDED.title,
                metadata = EXCLUDED.metadata,
                "updatedAt" = EXCLUDED."updatedAt",
                "updatedAtZ" = EXCLUDED."updatedAtZ"
              WHERE t."resourceId" = EXCLUDED."resourceId"
              RETURNING *`,
              [
                thread.id,
                thread.resourceId,
                thread.title,
                thread.metadata === undefined && !Object.keys(metadata).length ? null : toPgJson(metadata),
                createdAt,
                createdAt,
                updatedAt,
                updatedAt,
              ],
            );
        if (!row) {
          if (ifNotExists) {
            if (creationReceipt) {
              creationReceipt.created = false;
              creationReceipt.status = 'existing';
            }
            const existing = await t.oneOrNone<
              StorageThreadType & { createdAtZ: Date | string; updatedAtZ: Date | string }
            >(`SELECT * FROM ${tableName} WHERE id = $1`, [thread.id]);
            if (existing) {
              return {
                id: existing.id,
                resourceId: existing.resourceId,
                title: existing.title,
                metadata: existing.metadata == null ? undefined : parseMetadata(existing.metadata),
                createdAt: new Date(existing.createdAtZ || existing.createdAt),
                updatedAt: new Date(existing.updatedAtZ || existing.updatedAt),
              };
            }
          }
          throw new MastraError({
            id: createStorageErrorId('PG', 'SAVE_THREAD', 'RESOURCE_ID_MISMATCH'),
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.USER,
            text: `Thread ${thread.id} already exists and belongs to a different resource. Use updateThreadResourceId to move a thread and its messages to another resource.`,
            details: { threadId: thread.id, resourceId: thread.resourceId },
          });
        }
        if (creationReceipt) {
          creationReceipt.created = !currentRow;
          creationReceipt.status = !currentRow ? 'created' : 'existing';
        }
        return {
          id: row.id,
          resourceId: row.resourceId,
          title: row.title,
          metadata: row.metadata == null ? undefined : parseMetadata(row.metadata),
          createdAt: new Date(row.createdAtZ || row.createdAt),
          updatedAt: new Date(row.updatedAtZ || row.updatedAt),
        };
      });
    } catch (error) {
      if (
        error instanceof MastraError ||
        error instanceof WorkingMemoryValidationError ||
        error instanceof ObservationalMemorySourceWriteConflictError ||
        isRunFenceConflictError(error)
      ) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'SAVE_THREAD', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: {
            threadId: thread.id,
          },
        },
        error,
      );
    }
  }

  #toThread(row: StorageThreadType & { createdAtZ?: Date; updatedAtZ?: Date }): StorageThreadType {
    return {
      id: row.id,
      resourceId: row.resourceId,
      title: row.title,
      metadata: typeof row.metadata === 'string' ? JSON.parse(row.metadata) : row.metadata,
      createdAt: row.createdAtZ || row.createdAt,
      updatedAt: row.updatedAtZ || row.updatedAt,
    };
  }

  async #lockThread(
    t: Queryable,
    tableName: string,
    { id, resourceId }: { id: string; resourceId?: string },
  ): Promise<StorageThreadType | null> {
    const params: unknown[] = [id];
    let query = `SELECT * FROM ${tableName} WHERE id = $1`;
    if (resourceId !== undefined) {
      query += ` AND "resourceId" = $2`;
      params.push(resourceId);
    }
    const row = await t.oneOrNone<StorageThreadType & { createdAtZ: Date; updatedAtZ: Date }>(
      `${query} FOR UPDATE`,
      params,
    );
    return row ? this.#toThread(row) : null;
  }

  /**
   * Locks thread rows before any of their message rows, as every writer of a thread's messages
   * does, so two writers of one thread run one after the other instead of waiting on each other's
   * message rows. Returns the ids of the threads that exist and are now locked.
   */
  async #lockThreads(t: Queryable, threadIds: string[]): Promise<Set<string>> {
    if (threadIds.length === 0) return new Set();
    const threadsTable = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const ids = [...new Set(threadIds)];
    // Rows are locked in the order the plan returns them; ORDER BY keeps two writes that span the
    // same threads (two multi-thread saves) in one order whatever plan each gets.
    const rows = await t.manyOrNone<{ id: string }>(
      `SELECT id FROM ${threadsTable} WHERE id = ANY($1::text[]) ORDER BY id COLLATE "C" FOR NO KEY UPDATE`,
      [ids],
    );
    return new Set(rows.map(row => row.id));
  }

  /**
   * Writes `title` (when given) and the full `metadata` value (when given).
   * Callers that merge metadata must hold the row lock from `#lockThread`.
   */
  async #writeThread(
    q: Queryable,
    tableName: string,
    thread: { id: string; title?: string; metadata?: Record<string, unknown> },
  ): Promise<StorageThreadType | null> {
    const row = await this.#sendThreadWrite(q, tableName, thread);
    return row ? this.#toThread(row) : null;
  }

  /** The statement of {@link #writeThread}, as the promise of that one statement, for a commit flight. */
  #sendThreadWrite(
    q: Queryable,
    tableName: string,
    { id, title, metadata }: { id: string; title?: string; metadata?: Record<string, unknown> },
  ): Promise<(StorageThreadType & { createdAtZ: Date; updatedAtZ: Date }) | null> {
    const nowStr = toUtcISOString(new Date());
    const params: unknown[] = [title ?? null, nowStr, nowStr, id];
    // Leave the column out when no metadata is given, so a title-only update
    // never touches the stored value.
    let metadataSet = '';
    if (metadata !== undefined) {
      params.push(toPgJson(metadata));
      metadataSet = 'metadata = $5,';
    }
    // By primary key, so `oneOrNone` never rejects on the row count.
    return q.oneOrNone<StorageThreadType & { createdAtZ: Date; updatedAtZ: Date }>(
      `UPDATE ${tableName}
       SET
         title = COALESCE($1, title),
         ${metadataSet}
         "updatedAt" = $2,
         "updatedAtZ" = $3
       WHERE id = $4
       RETURNING *`,
      params,
    );
  }

  /**
   * Cross-process atomic metadata read-modify-write: the thread row stays locked
   * (`SELECT ... FOR UPDATE`) from the read through the write, so concurrent
   * writers from any process serialize instead of overwriting each other.
   */
  override async updateThreadMetadata({
    id,
    resourceId,
    update,
    fence: explicitFence,
  }: {
    id: string;
    resourceId?: string;
    update: (thread: StorageThreadType) => Record<string, unknown> | undefined;
    fence?: RunFence;
  }): Promise<StorageThreadType | null> {
    const fence = snapshotRunFence(resolveRunFence(this, snapshotRunFence(explicitFence)));
    const threadsTable = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    try {
      return await this.#db.client.tx(async t => {
        if (fence) await assertRunFence(t, this.#runFencesTable(), fence, 'updateThreadMetadata');
        await this.lockWorkingMemoryTarget(t, 'thread', id);
        const thread = await this.#lockThread(t, threadsTable, { id, resourceId });
        if (!thread) return null;

        const storedMetadata = parseMetadata(thread.metadata);
        const metadata = update({ ...thread, metadata: structuredClone(thread.metadata) });
        if (!metadata) return thread;

        const merged = { id, metadata: mergeThreadMetadataPreservingWorkingMemory(storedMetadata, metadata) };
        const [row] = await runFlight(t, () => [this.#sendThreadWrite(t, threadsTable, merged)] as const, {
          commit: true,
        });
        return row ? this.#toThread(row) : null;
      }, READ_ONLY_UNTIL_BEGIN);
    } catch (error) {
      if (error instanceof MastraError || isRunFenceConflictError(error)) throw error;
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'UPDATE_THREAD_METADATA', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId: id },
        },
        error,
      );
    }
  }

  async updateThread({
    id,
    title,
    metadata,
    observationalMemorySourceWriteGuard,
    fence,
  }: {
    id: string;
    title?: string;
    metadata?: Record<string, unknown>;
    observationalMemorySourceWriteGuard?: ObservationalMemorySourceWriteGuard;
    fence?: RunFence;
  }): Promise<StorageThreadType> {
    const threadTableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    if (
      observationalMemorySourceWriteGuard?.threadId !== null &&
      observationalMemorySourceWriteGuard?.threadId !== undefined &&
      observationalMemorySourceWriteGuard.threadId !== id
    ) {
      throw new ObservationalMemorySourceWriteConflictError(
        'Observational memory source write guard does not match the target thread.',
      );
    }
    try {
      const resolvedFence = snapshotRunFence(resolveRunFence(this, snapshotRunFence(fence)));
      return await this.#db.client.tx(async t => {
        if (resolvedFence) await assertRunFence(t, this.#runFencesTable(), resolvedFence, 'updateThread');
        if (observationalMemorySourceWriteGuard) {
          await this.lockThreadLifecycles(t, [id]);
          await this.lockObservationalMemoryResource(t, observationalMemorySourceWriteGuard.resourceId);
        }
        await this.lockWorkingMemoryTarget(t, 'thread', id);
        const existingThread = await t.oneOrNone<StorageThreadType & { createdAtZ: Date; updatedAtZ: Date }>(
          `SELECT * FROM ${threadTableName} WHERE id = $1 FOR UPDATE`,
          [id],
        );
        if (!existingThread) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'UPDATE_THREAD', 'FAILED'),
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.USER,
            text: `Thread ${id} not found`,
            details: { threadId: id, title: title ?? null },
          });
        }
        if (observationalMemorySourceWriteGuard) {
          if (existingThread.resourceId !== observationalMemorySourceWriteGuard.resourceId) {
            throw new ObservationalMemorySourceWriteConflictError(
              'Observational memory source write guard does not match the stored thread owner.',
            );
          }
          await this.assertObservationalMemorySourceRecordExists(t, observationalMemorySourceWriteGuard);
        }
        const currentMetadata = parseMetadata(existingThread.metadata);
        const proposedMetadata =
          metadata === undefined
            ? currentMetadata
            : mergeThreadMetadataPreservingWorkingMemory(currentMetadata, metadata);
        const mergedMetadata = hasWorkingMemorySnapshotControls(currentMetadata)
          ? proposedMetadata
          : (reincarnateWorkingMemorySnapshotMetadata(proposedMetadata) ?? {});
        if (metadata === undefined) {
          const unchanged = await this.#writeThread(t, threadTableName, { id, title });
          if (!unchanged) throw new Error(`Locked thread ${id} disappeared`);
          return unchanged;
        }
        const nowStr = toUtcISOString(new Date());
        const thread = await t.one<StorageThreadType & { createdAtZ: Date; updatedAtZ: Date }>(
          `UPDATE ${threadTableName}
                    SET
                        title = COALESCE($1, title),
                        metadata = $2,
                        "updatedAt" = $3,
                        "updatedAtZ" = $4
                    WHERE id = $5
                    RETURNING *
                `,
          [title ?? null, toPgJson(mergedMetadata), nowStr, nowStr, id],
        );

        return {
          id: thread.id,
          resourceId: thread.resourceId,
          title: thread.title,
          metadata: parseMetadata(thread.metadata),
          createdAt: thread.createdAtZ || thread.createdAt,
          updatedAt: thread.updatedAtZ || thread.updatedAt,
        };
      });
    } catch (error) {
      if (error instanceof MastraError) throw error;
      if (error instanceof WorkingMemoryValidationError) throw error;
      if (error instanceof ObservationalMemorySourceWriteConflictError) throw error;
      if (isRunFenceConflictError(error)) throw error;
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'UPDATE_THREAD', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: {
            threadId: id,
            title: title ?? null,
          },
        },
        error,
      );
    }
  }

  async deleteThread({
    threadId,
    managedWorkingMemoryScope,
    observationalMemoryRetractions,
    fence,
    onlyIfEmptyForRun,
  }: {
    threadId: string;
    managedWorkingMemoryScope?: 'thread' | 'resource';
    observationalMemoryRetractions?: ObservationalMemoryRetractionReceipt[];
    fence?: RunFence;
    onlyIfEmptyForRun?: EmptyThreadRollbackCondition;
  }): Promise<void> {
    // No thread has a reserved id; deleting by it would remove another thread's queued signals
    // without that thread's lock.
    if (isQueueThreadId(threadId)) return;
    const resolvedFence = snapshotRunFence(resolveRunFence(this, snapshotRunFence(fence)));
    try {
      const tableName = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
      const threadTableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
      const omTableName = getTableName({ indexName: OM_TABLE, schemaName: getSchemaName(this.#schema) });
      let committedRetraction: ObservationalMemoryRetractionReceipt | undefined;
      await this.#db.client.tx(async t => {
        if (resolvedFence) await assertRunFence(t, this.#runFencesTable(), resolvedFence, 'deleteThread');
        await this.lockThreadLifecycles(t, [threadId]);
        if (onlyIfEmptyForRun) {
          const row = await t.oneOrNone<{
            resourceId: string;
            signalRunId: string | null;
            title: string | null;
            metadata: unknown;
            createdAt: Date | string;
            createdAtZ: Date | string | null;
            updatedAt: Date | string;
            updatedAtZ: Date | string | null;
          }>(
            `SELECT "resourceId", "signalRunId", title, metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ"
             FROM ${threadTableName} WHERE id = $1 FOR UPDATE`,
            [threadId],
          );
          if (!row) return;
          if (row.resourceId !== onlyIfEmptyForRun.resourceId) return;
          if (row.signalRunId !== null && row.signalRunId !== onlyIfEmptyForRun.runId) return;
          const rowCreatedAt = new Date(row.createdAtZ || row.createdAt).getTime();
          const rowUpdatedAt = new Date(row.updatedAtZ || row.updatedAt).getTime();
          if (onlyIfEmptyForRun.createdAt !== undefined && rowCreatedAt !== onlyIfEmptyForRun.createdAt.getTime()) {
            return;
          }
          if (onlyIfEmptyForRun.updatedAt !== undefined && rowUpdatedAt !== onlyIfEmptyForRun.updatedAt.getTime()) {
            return;
          }
          if (onlyIfEmptyForRun.title !== undefined && (row.title ?? '') !== onlyIfEmptyForRun.title) {
            return;
          }
          if (onlyIfEmptyForRun.metadata !== undefined) {
            const rowMetadata = row.metadata == null ? {} : (parseMetadata(row.metadata) ?? {});
            if (!jsonValueEquals(rowMetadata, onlyIfEmptyForRun.metadata)) return;
          }
          const existingMessage = await t.oneOrNone<{ id: string }>(
            `SELECT id FROM ${tableName} WHERE thread_id = ANY($1::text[]) LIMIT 1 FOR UPDATE`,
            [[threadId, pendingQueueThreadId(threadId), takenQueueThreadId(threadId), queuedQueueThreadId(threadId)]],
          );
          if (existingMessage) return;
          await t.none(`DELETE FROM ${threadTableName} WHERE id = $1`, [threadId]);
          return;
        }
        const threadSnapshot = await t.oneOrNone<{ resourceId: string }>(
          `SELECT "resourceId" FROM ${threadTableName} WHERE id = $1`,
          [threadId],
        );
        const schemaName = this.#schema || 'public';
        const omTableExists = await t.oneOrNone<{ tablename: string }>(
          `SELECT tablename FROM pg_tables WHERE schemaname = $1 AND tablename = $2`,
          [schemaName, OM_TABLE],
        );
        let retraction: RetractObservationalMemoryResult | undefined;
        let deletionResourceId = threadSnapshot?.resourceId;
        if (!deletionResourceId && omTableExists !== null) {
          const threadScopedRecord = await t.oneOrNone<{ resourceId: string }>(
            `SELECT "resourceId" FROM ${omTableName}
             WHERE "lookupKey" = $1
             ORDER BY "generationCount" DESC
             LIMIT 1`,
            [this.getOMKey(threadId, '')],
          );
          deletionResourceId = threadScopedRecord?.resourceId;
        }
        if (deletionResourceId) {
          if (omTableExists !== null) {
            const input = {
              resourceId: deletionResourceId,
              threadId,
              ...(managedWorkingMemoryScope ? { managedWorkingMemoryScope } : {}),
            };
            retraction = await this.retractObservationalMemoryInTransaction(t, input);
            committedRetraction = { input, result: retraction };
          } else {
            await this.lockObservationalMemoryResource(t, deletionResourceId);
          }
        }

        const thread = await t.oneOrNone<{ resourceId: string }>(
          `SELECT "resourceId" FROM ${threadTableName} WHERE id = $1 FOR UPDATE`,
          [threadId],
        );
        if (thread?.resourceId !== threadSnapshot?.resourceId) {
          throw new Error(`Thread ${threadId} changed resources while it was being deleted.`);
        }

        await t.none(
          `WITH locked AS (
             SELECT id FROM ${tableName} WHERE thread_id = ANY($1::text[]) ORDER BY ${MESSAGE_LOCK_ORDER} FOR UPDATE
           )
           DELETE FROM ${tableName} m USING locked WHERE m.id = locked.id AND m.thread_id = ANY($1::text[])`,
          [[threadId, pendingQueueThreadId(threadId), takenQueueThreadId(threadId), queuedQueueThreadId(threadId)]],
        );

        const vectorTables = await t.manyOrNone<{ tablename: string }>(
          `
          SELECT tablename
          FROM pg_tables
          WHERE schemaname = $1
          AND (
            tablename = 'memory_messages'
            OR tablename LIKE 'memory\\_messages\\_%' ESCAPE '\\'
            OR tablename = 'memory_observations'
            OR tablename LIKE 'memory\\_observations\\_%' ESCAPE '\\'
          )
        `,
          [schemaName],
        );

        for (const { tablename } of vectorTables) {
          const vectorTableName = getTableName({ indexName: tablename, schemaName: getSchemaName(this.#schema) });
          const isObservationTable =
            tablename === 'memory_observations' || tablename.startsWith('memory_observations_');
          const clearedResourceId = retraction?.clearedScopes.includes('resource') ? deletionResourceId : undefined;
          if (isObservationTable && clearedResourceId) {
            await t.none(`DELETE FROM ${vectorTableName} WHERE metadata->>'resource_id' = $1`, [clearedResourceId]);
          } else {
            await t.none(`DELETE FROM ${vectorTableName} WHERE metadata->>'thread_id' = $1`, [threadId]);
          }
        }

        await t.none(`DELETE FROM ${threadTableName} WHERE id = $1`, [threadId]);
      }, READ_COMMITTED);
      if (committedRetraction) {
        observationalMemoryRetractions?.push(committedRetraction);
      }
    } catch (error) {
      if (isRunFenceConflictError(error)) throw error;
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'DELETE_THREAD', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: {
            threadId,
          },
        },
        error,
      );
    }
  }

  override async eraseThreadConditionally(
    input: ConditionalThreadErasureInput,
  ): Promise<ConditionalThreadErasureResult> {
    // Capture immutable coordinates before calling `decide` so a callback
    // mutating the input object cannot redirect deletion to another thread.
    const threadId = input.threadId;
    assertNotQueueThreadId(threadId, 'eraseThreadConditionally');
    const resourceId = input.resourceId;
    const explicitFence = snapshotRunFence(input.fence);
    const fenceCeiling = snapshotFenceCeiling(input.fenceCeiling);
    const decide = input.decide;

    if (!threadId || threadId.trim().length === 0) {
      throw new Error('Conditional thread erasure requires a non-empty threadId.');
    }
    if (!resourceId || resourceId.trim().length === 0) {
      throw new Error('Conditional thread erasure requires a non-empty resourceId.');
    }
    const resolvedFence = snapshotRunFence(resolveRunFence(this, explicitFence));
    if (fenceCeiling !== undefined) {
      if (
        typeof fenceCeiling.runId !== 'string' ||
        fenceCeiling.runId.trim().length === 0 ||
        !Number.isSafeInteger(fenceCeiling.maxGeneration) ||
        fenceCeiling.maxGeneration < 1
      ) {
        throw new RunFenceConflictError(
          { runId: fenceCeiling.runId ?? '', generation: fenceCeiling.maxGeneration, ownerId: '' },
          'eraseThreadConditionally',
        );
      }
      if (
        resolvedFence &&
        resolvedFence.runId === fenceCeiling.runId &&
        resolvedFence.generation > fenceCeiling.maxGeneration
      ) {
        throw new RunFenceConflictError(resolvedFence, 'eraseThreadConditionally');
      }
    }

    const schemaName = this.#schema || 'public';
    const messageTableName = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
    const threadTableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const omTableName = getTableName({ indexName: OM_TABLE, schemaName: getSchemaName(this.#schema) });
    const resourceLookupKey = this.getOMKey(null, resourceId);
    const threadLookupKey = this.getOMKey(threadId, resourceId);

    const decideAbortMarker = Symbol('conditionalThreadErasureDecideAbort');
    type DecideAbortError = { readonly [decideAbortMarker]: true; readonly error: unknown };
    const isDecideAbortError = (error: unknown): error is DecideAbortError =>
      typeof error === 'object' && error !== null && decideAbortMarker in error;

    try {
      return await this.#db.client.tx(async t => {
        if (fenceCeiling !== undefined) {
          // Lock the runId advisory key so even a missing fence row cannot race
          // concurrent `raiseRunFence` creation before our transaction commits.
          await this.lockMemoryRunFence(t, fenceCeiling.runId);
          const fenceRow = await t.oneOrNone<{ generation: string | number; ownerId: string }>(
            `SELECT generation, "ownerId" FROM ${this.#runFencesTable()} WHERE "runId" = $1 FOR SHARE`,
            [fenceCeiling.runId],
          );
          if (fenceRow !== null && Number(fenceRow.generation) > fenceCeiling.maxGeneration) {
            throw new RunFenceConflictError(
              { runId: fenceCeiling.runId, generation: fenceCeiling.maxGeneration, ownerId: '' },
              'eraseThreadConditionally',
            );
          }
        }
        if (resolvedFence) {
          await assertRunFence(t, this.#runFencesTable(), resolvedFence, 'eraseThreadConditionally');
        }

        await this.lockThreadLifecycles(t, [threadId]);
        await this.lockObservationalMemoryResource(t, resourceId);

        const omTableExists = await t.oneOrNone<{ tablename: string }>(
          `SELECT tablename FROM pg_tables WHERE schemaname = $1 AND tablename = $2`,
          [schemaName, OM_TABLE],
        );
        // Lock retired OM rows (`supersededBy IS NOT NULL`) BEFORE live rows
        // (`supersededBy IS NULL`) and oldest-first (`generationCount ASC`) so
        // lock acquisition matches `#resolveLiveOMRow` even for equal-generation
        // backfilled duplicates.
        const allOmRows =
          omTableExists !== null
            ? await t.manyOrNone<{
                id: string;
                lookupKey: string;
                resourceId: string;
                lastObservedAt: Date | string | null;
                lastObservedAtZ: Date | string | null;
              }>(
                `SELECT id, "lookupKey", "resourceId", "lastObservedAt", "lastObservedAtZ"
                 FROM ${omTableName}
                 WHERE "lookupKey" IN ($1, $2)
                 ORDER BY "lookupKey" ASC, ${OM_LOCK_ORDER}
                 FOR UPDATE`,
                [resourceLookupKey, threadLookupKey],
              )
            : [];
        const hasResourceOm = allOmRows.some(row => row.lookupKey === resourceLookupKey);
        const omRows = allOmRows.filter(row => row.lookupKey === threadLookupKey);
        for (const omRow of omRows) {
          if (omRow.resourceId !== resourceId) {
            throw new ObservationalMemorySourceWriteConflictError(
              'Observational memory thread owner does not match resourceId.',
            );
          }
        }

        // Lock target and any sibling resource threads together in one
        // deterministic `ORDER BY id FOR UPDATE` BEFORE locking message rows,
        // avoiding both sibling-vs-target cross-resource cycles and
        // retraction-vs-saveMessages thread/message cycles.
        type LockedThreadRow = {
          id: string;
          resourceId: string;
          title: string;
          metadata: unknown;
          createdAt: Date | string;
          createdAtZ: Date | string | null;
          updatedAt: Date | string;
          updatedAtZ: Date | string | null;
        };
        const lockedThreads = hasResourceOm
          ? await t.manyOrNone<LockedThreadRow>(
              `SELECT id, "resourceId", title, metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ"
               FROM ${threadTableName}
               WHERE id = $1 OR "resourceId" = $2
               ORDER BY id
               FOR UPDATE`,
              [threadId, resourceId],
            )
          : await t.manyOrNone<LockedThreadRow>(
              `SELECT id, "resourceId", title, metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ"
               FROM ${threadTableName}
               WHERE id = $1
               FOR UPDATE`,
              [threadId],
            );
        const threadRow = lockedThreads.find(row => row.id === threadId) ?? null;
        if (threadRow !== null && threadRow.resourceId !== resourceId) {
          throw new ObservationalMemorySourceWriteConflictError('Thread owner does not match resourceId.');
        }

        const msgRows = await t.manyOrNone<{ id: string; content: unknown; resourceId: string | null }>(
          `SELECT id, content, "resourceId"
           FROM ${messageTableName}
           WHERE thread_id = $1
           ORDER BY id COLLATE "C"
           FOR UPDATE`,
          [threadId],
        );
        const lockedMessageIds = new Set(msgRows.map(row => row.id));

        const thread: StorageThreadType | null = threadRow
          ? {
              id: threadRow.id,
              resourceId: threadRow.resourceId,
              title: threadRow.title,
              metadata: parseMetadata(threadRow.metadata),
              createdAt: new Date(threadRow.createdAtZ || threadRow.createdAt),
              updatedAt: new Date(threadRow.updatedAtZ || threadRow.updatedAt),
            }
          : null;

        const snapshotMessages = msgRows.map(row => {
          let parsed: unknown;
          if (typeof row.content === 'string') {
            try {
              parsed = JSON.parse(row.content);
            } catch {
              parsed = undefined;
            }
          } else {
            parsed = row.content;
          }
          return {
            id: row.id,
            rawContent: row.content,
            content: parsed,
            resourceId: row.resourceId,
          };
        });

        let decision;
        try {
          decision = decide({
            thread,
            rawThreadMetadata: threadRow?.metadata,
            messages: snapshotMessages,
            observationalMemory: {
              exists: omRows.length > 0,
              hasObservedCursor: omRows.some(row => row.lastObservedAtZ !== null || row.lastObservedAt !== null),
            },
          });
        } catch (error) {
          throw { [decideAbortMarker]: true, error } satisfies DecideAbortError;
        }

        let decisionAction: ConditionalThreadErasureDecision['action'];
        let decisionDeleteMessageIds: readonly string[] | undefined;
        let decisionRetractOm: boolean;
        let decisionManagedWmScope: 'thread' | 'resource' | undefined;
        try {
          if (
            decision === null ||
            typeof decision !== 'object' ||
            Array.isArray(decision) ||
            typeof (decision as { then?: unknown }).then === 'function'
          ) {
            if (
              decision !== null &&
              typeof decision === 'object' &&
              typeof (decision as { then?: unknown }).then === 'function'
            ) {
              void Promise.resolve(decision).catch(() => {});
            }
            throw new Error('Conditional thread erasure decide callback must synchronously return a decision object.');
          }
          decisionAction = decision.action;
          decisionDeleteMessageIds = decision.deleteMessageIds;
          decisionRetractOm = decision.retractObservationalMemory === true;
          decisionManagedWmScope = decision.managedWorkingMemoryScope;
          if (decisionAction !== 'noop' && decisionAction !== 'delete-messages' && decisionAction !== 'erase-thread') {
            throw new Error(`Conditional thread erasure received invalid action "${String(decisionAction)}".`);
          }
          if (
            decisionDeleteMessageIds !== undefined &&
            (!Array.isArray(decisionDeleteMessageIds) || decisionDeleteMessageIds.some(id => typeof id !== 'string'))
          ) {
            throw new Error('Conditional thread erasure deleteMessageIds must be an array of strings.');
          }
        } catch (error) {
          throw { [decideAbortMarker]: true, error } satisfies DecideAbortError;
        }

        const deleteMessageIds = [...new Set(decisionDeleteMessageIds ?? [])];
        for (const messageId of deleteMessageIds) {
          if (!lockedMessageIds.has(messageId)) {
            throw {
              [decideAbortMarker]: true,
              error: new Error(`Conditional thread erasure requested deletion of unknown message "${messageId}".`),
            } satisfies DecideAbortError;
          }
        }

        if (decisionAction === 'noop') {
          return {
            deletedThread: false,
            deletedMessageIds: [],
            clearedScopes: [],
            clearedResourceWorkingMemory: false,
            clearedThreadMetadata: false,
          };
        }

        if (decisionAction === 'delete-messages') {
          let clearedScopes: Array<'resource' | 'thread'> = [];
          let clearedResourceWorkingMemory = false;
          let clearedThreadMetadata = false;
          if (decisionRetractOm && omTableExists !== null) {
            const retraction = await this.retractObservationalMemoryInTransaction(t, {
              resourceId,
              threadId,
              ...(decisionManagedWmScope ? { managedWorkingMemoryScope: decisionManagedWmScope } : {}),
            });
            clearedScopes = retraction.clearedScopes;
            clearedResourceWorkingMemory = retraction.clearedResourceWorkingMemory;
            clearedThreadMetadata = retraction.clearedThreadMetadata;
          }
          if (deleteMessageIds.length > 0) {
            await t.none(`DELETE FROM ${messageTableName} WHERE thread_id = $1 AND id = ANY($2::text[])`, [
              threadId,
              deleteMessageIds,
            ]);
            const messageVectorTables = await t.manyOrNone<{ tablename: string }>(
              `
              SELECT tablename
              FROM pg_tables
              WHERE schemaname = $1
                AND (
                  tablename = 'memory_messages'
                  OR tablename LIKE 'memory\\_messages\\_%' ESCAPE '\\'
                )
            `,
              [schemaName],
            );
            for (const { tablename } of messageVectorTables) {
              const vectorTableName = getTableName({ indexName: tablename, schemaName: getSchemaName(this.#schema) });
              await t.none(`DELETE FROM ${vectorTableName} WHERE metadata->>'message_id' = ANY($1::text[])`, [
                deleteMessageIds,
              ]);
            }
          }
          return {
            deletedThread: false,
            deletedMessageIds: deleteMessageIds,
            clearedScopes,
            clearedResourceWorkingMemory,
            clearedThreadMetadata,
          };
        }

        if (decisionAction !== 'erase-thread') {
          throw new Error('Conditional thread erasure decision action was not handled.');
        }

        if (msgRows.length > 0 && deleteMessageIds.length !== msgRows.length) {
          throw {
            [decideAbortMarker]: true,
            error: new Error('Cannot erase thread while non-deleted messages remain.'),
          } satisfies DecideAbortError;
        }

        let clearedScopes: Array<'resource' | 'thread'> = [];
        let clearedResourceWorkingMemory = false;
        let clearedThreadMetadata = false;
        if (decisionRetractOm && omTableExists !== null) {
          const retraction = await this.retractObservationalMemoryInTransaction(t, {
            resourceId,
            threadId,
            ...(decisionManagedWmScope ? { managedWorkingMemoryScope: decisionManagedWmScope } : {}),
          });
          clearedScopes = retraction.clearedScopes;
          clearedResourceWorkingMemory = retraction.clearedResourceWorkingMemory;
          clearedThreadMetadata = retraction.clearedThreadMetadata;
        } else if (omRows.length > 0) {
          await t.none(`DELETE FROM ${omTableName} WHERE "lookupKey" = $1 AND "resourceId" = $2`, [
            threadLookupKey,
            resourceId,
          ]);
          clearedScopes = ['thread'];
        }

        if (deleteMessageIds.length > 0) {
          await t.none(`DELETE FROM ${messageTableName} WHERE thread_id = $1 AND id = ANY($2::text[])`, [
            threadId,
            deleteMessageIds,
          ]);
        }

        const vectorTables = await t.manyOrNone<{ tablename: string }>(
          `
          SELECT tablename
          FROM pg_tables
          WHERE schemaname = $1
          AND (
            tablename = 'memory_messages'
            OR tablename LIKE 'memory\\_messages\\_%' ESCAPE '\\'
            OR tablename = 'memory_observations'
            OR tablename LIKE 'memory\\_observations\\_%' ESCAPE '\\'
          )
        `,
          [schemaName],
        );
        for (const { tablename } of vectorTables) {
          const vectorTableName = getTableName({ indexName: tablename, schemaName: getSchemaName(this.#schema) });
          const isObservationTable =
            tablename === 'memory_observations' || tablename.startsWith('memory_observations_');
          const clearedResourceId = clearedScopes.includes('resource') ? resourceId : undefined;
          if (isObservationTable && clearedResourceId) {
            await t.none(`DELETE FROM ${vectorTableName} WHERE metadata->>'resource_id' = $1`, [clearedResourceId]);
          } else {
            await t.none(`DELETE FROM ${vectorTableName} WHERE metadata->>'thread_id' = $1`, [threadId]);
          }
        }

        await t.none(`DELETE FROM ${messageTableName} WHERE thread_id = ANY($1::text[])`, [
          [pendingQueueThreadId(threadId), takenQueueThreadId(threadId), queuedQueueThreadId(threadId)],
        ]);
        if (threadRow !== null) {
          await t.none(`DELETE FROM ${threadTableName} WHERE id = $1 AND "resourceId" = $2`, [threadId, resourceId]);
        }
        return {
          deletedThread: threadRow !== null,
          deletedMessageIds: deleteMessageIds,
          clearedScopes,
          clearedResourceWorkingMemory,
          clearedThreadMetadata,
        };
      });
    } catch (error) {
      if (isDecideAbortError(error)) throw error.error;
      if (isRunFenceConflictError(error) || error instanceof ObservationalMemorySourceWriteConflictError) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'ERASE_THREAD_CONDITIONALLY', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId, resourceId },
        },
        error,
      );
    }
  }

  /**
   * Fetches messages around target messages using cursor-based pagination.
   *
   * This replaces the previous ROW_NUMBER() approach which caused severe performance
   * issues on large tables (see GitHub issue #11150). The old approach required
   * scanning and sorting ALL messages in a thread to assign row numbers.
   *
   * The current approach uses two phases for optimal performance:
   * 1. Batch-fetch all target messages' metadata (thread_id, createdAt) in one query
   * 2. Build cursor subqueries using "createdAt" directly (not COALESCE) so that
   *    the existing (thread_id, createdAt DESC) index can be used for index scans
   *    instead of sequential scans. This fixes GitHub issue #11702 where semantic
   *    recall latency scaled linearly with message count (~30s for 7.4k messages).
   */
  private _sortMessages(messages: MastraDBMessage[], field: string, direction: string): MastraDBMessage[] {
    return messages.sort((a, b) => {
      const aValue = field === 'createdAt' ? new Date(a.createdAt).getTime() : (a as any)[field];
      const bValue = field === 'createdAt' ? new Date(b.createdAt).getTime() : (b as any)[field];

      const idOrder = direction === 'ASC' ? a.id.localeCompare(b.id) : b.id.localeCompare(a.id);

      if (aValue == null && bValue == null) return idOrder;
      if (aValue == null) return 1;
      if (bValue == null) return -1;

      if (aValue === bValue) {
        return idOrder;
      }

      if (typeof aValue === 'number' && typeof bValue === 'number') {
        return direction === 'ASC' ? aValue - bValue : bValue - aValue;
      }
      return direction === 'ASC'
        ? String(aValue).localeCompare(String(bValue))
        : String(bValue).localeCompare(String(aValue));
    });
  }

  /**
   * Fetches included messages by ID, discovering their thread automatically.
   * This handles cross-thread includes where the include item doesn't specify a threadId.
   * When a resourceId is given, both the target lookup and the surrounding window stay
   * inside that resource, so an include never leaks another resource's messages.
   */
  private async _getIncludedMessages({
    include,
    resourceId,
  }: {
    include: StorageListMessagesInput['include'];
    resourceId?: string;
  }) {
    if (!include || include.length === 0) return null;

    const tableName = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
    const selectColumns = `id, content, role, type, "createdAt", "createdAtZ", thread_id AS "threadId", "resourceId"`;

    // Phase 1: Batch-fetch metadata for all target messages in a single query.
    // This eliminates the correlated subselects that previously ran per-subquery.
    const targetIds = include.map(inc => inc.id).filter(Boolean);
    if (targetIds.length === 0) return null;

    const idPlaceholders = targetIds.map((_, i) => '$' + (i + 1)).join(', ');
    const targetResourceCondition = resourceId ? ` AND "resourceId" = $${targetIds.length + 1}` : '';
    // Found by message id, so without a resource a queued row named here is returned as stored.
    const targetRows = await this.#db.readClient.manyOrNone<{
      id: string;
      thread_id: string;
      createdAt: Date | string;
    }>(
      `SELECT id, thread_id, "createdAt" FROM ${tableName} WHERE id IN (${idPlaceholders})${targetResourceCondition}`,
      resourceId ? [...targetIds, resourceId] : targetIds,
    );

    if (targetRows.length === 0) return null;

    const targetMap = new Map(targetRows.map(r => [r.id, { threadId: r.thread_id, createdAt: r.createdAt }]));

    // Phase 2: Build cursor subqueries using materialized constants from Phase 1.
    // Uses "createdAt" directly instead of COALESCE("createdAtZ", "createdAt") so
    // the (thread_id, createdAt DESC) composite index covers the query.
    // createdAt and createdAtZ always store the same instant (createdAtZ is a TIMESTAMPTZ
    // copy for timezone-correctness), so using createdAt for ordering is safe.
    const unionQueries: string[] = [];
    const params: any[] = [];
    // resourceId is the same for every subquery, so bind it once as $1 and reference
    // that placeholder from each subquery instead of re-binding it per include item.
    let resourceCondition = '';
    if (resourceId) {
      params.push(resourceId);
      resourceCondition = ` AND m."resourceId" = $1`;
    }
    let paramIdx = params.length + 1;

    for (const inc of include) {
      const { id, withPreviousMessages = 0, withNextMessages = 0 } = inc;
      const target = targetMap.get(id);
      if (!target) continue;

      // Fetch the target message itself plus previous messages.
      // Uses createdAt <= target's createdAt, ordered DESC, limited to withPreviousMessages + 1
      const p1 = '$' + paramIdx;
      const p2 = '$' + (paramIdx + 1);
      const p3 = '$' + (paramIdx + 2);
      unionQueries.push(`(
        SELECT ${selectColumns}
        FROM ${tableName} m
        WHERE m.thread_id = ${p1}
          AND m."createdAt" <= ${p2}${resourceCondition}
        ORDER BY m."createdAt" DESC, m.id DESC
        LIMIT ${p3}
      )`);
      params.push(target.threadId, target.createdAt, withPreviousMessages + 1);
      paramIdx += 3;

      // Fetch messages after the target (only if requested)
      if (withNextMessages > 0) {
        const p4 = '$' + paramIdx;
        const p5 = '$' + (paramIdx + 1);
        const p6 = '$' + (paramIdx + 2);
        unionQueries.push(`(
          SELECT ${selectColumns}
          FROM ${tableName} m
          WHERE m.thread_id = ${p4}
            AND m."createdAt" > ${p5}${resourceCondition}
          ORDER BY m."createdAt" ASC, m.id ASC
          LIMIT ${p6}
        )`);
        params.push(target.threadId, target.createdAt, withNextMessages);
        paramIdx += 3;
      }
    }

    if (unionQueries.length === 0) return null;

    // When there's only one subquery, we don't need UNION ALL or an outer ORDER BY
    // (the subquery already has its own ORDER BY)
    // When there are multiple subqueries, we join them and sort the combined result
    let finalQuery: string;
    if (unionQueries.length === 1) {
      // Single query - just use it directly (remove outer parentheses for cleaner SQL)
      finalQuery = unionQueries[0]!.slice(1, -1); // Remove ( and )
    } else {
      // Multiple queries - UNION ALL and sort the result
      finalQuery = `SELECT * FROM (${unionQueries.join(' UNION ALL ')}) AS combined ORDER BY "createdAt" ASC, id ASC`;
    }
    const includedRows = await this.#db.readClient.manyOrNone(finalQuery, params);

    // Deduplicate results (messages may appear in multiple context windows)
    const seen = new Set<string>();
    const dedupedRows = includedRows.filter(row => {
      if (seen.has(row.id)) return false;
      seen.add(row.id);
      return true;
    });
    return dedupedRows;
  }

  private parseRow(row: MessageRowFromDB): MastraDBMessage {
    const normalized = this.normalizeMessageRow(row);
    let content = normalized.content;
    try {
      content = JSON.parse(normalized.content);
    } catch {
      // use content as is if it's not JSON
    }
    return {
      id: normalized.id,
      content,
      role: normalized.role as MastraDBMessage['role'],
      createdAt: new Date(normalized.createdAt as string),
      threadId: normalized.threadId,
      resourceId: normalized.resourceId ?? undefined,
      ...(normalized.type && normalized.type !== 'v2' ? { type: normalized.type } : {}),
    } satisfies MastraDBMessage;
  }

  private createAndTrackSafeStorageError({
    operation,
    text,
    details = {},
    rawError,
  }: {
    // Pinned Prettier and Oxfmt disagree on this union's line wrapping.
    // prettier-ignore
    operation:
      | 'LIST_THREADS'
      | 'LIST_MESSAGES_BY_ID'
      | 'HAS_MESSAGES'
      | 'LIST_MESSAGES'
      | 'LIST_MESSAGES_BY_RESOURCE_ID'
      | 'SAVE_RESOURCE'
      | 'UPDATE_RESOURCE';
    text: string;
    details?: Record<string, string | number | boolean>;
    rawError: unknown;
  }): MastraError {
    const failureCode = this.getSafeStorageFailureCode(rawError);
    const definition = {
      id: createStorageErrorId('PG', operation, 'FAILED'),
      domain: ErrorDomain.STORAGE,
      category: ErrorCategory.THIRD_PARTY,
      text,
      details: {
        ...details,
        ...(failureCode && { failureCode }),
      },
    } as const;
    // Do not retain the driver error as `cause`: Mastra error normalization can later add `toJSON` to a
    // plain Error, which would make driver messages, query text, or connection details serializable.
    const error = new MastraError(definition, new Error(text));
    this.logger?.error?.(error.toString());
    this.logger?.trackException(error);
    return error;
  }

  private getSafeStorageFailureCode(error: unknown): string | undefined {
    try {
      if ((typeof error !== 'object' && typeof error !== 'function') || error === null) return undefined;
      const code = (error as { code?: unknown }).code;
      if (typeof code !== 'string') return undefined;
      if (SAFE_NETWORK_ERROR_CODES.has(code)) return code;
      if (POSTGRES_SQLSTATE_PATTERN.test(code)) return `SQLSTATE_${code.slice(0, 2)}`;
    } catch {
      // Ignore error-like values with throwing property accessors.
    }
    return undefined;
  }

  private getSafePaginationDetails(page: unknown, perPage: unknown) {
    const hasValidPage = typeof page === 'number' && Number.isFinite(page) && Number.isSafeInteger(page) && page >= 0;
    const hasValidPerPage =
      perPage === undefined ||
      perPage === false ||
      (typeof perPage === 'number' && Number.isFinite(perPage) && Number.isSafeInteger(perPage) && perPage >= 0);

    return {
      hasValidPage,
      hasValidPerPage,
      hasValidPaginationCombination: perPage !== false || page === 0,
    };
  }

  private getSafePaginationErrorText(error: unknown): string {
    try {
      if ((typeof error !== 'object' && typeof error !== 'function') || error === null) {
        return 'Invalid pagination parameters';
      }
      const message = (error as { message?: unknown }).message;
      return typeof message === 'string' && SAFE_PAGINATION_ERROR_MESSAGES.has(message)
        ? message
        : 'Invalid pagination parameters';
    } catch {
      // Error-like values may expose throwing accessors. Never reflect them.
      return 'Invalid pagination parameters';
    }
  }

  public async listMessagesById({ messageIds }: { messageIds: string[] }): Promise<{ messages: MastraDBMessage[] }> {
    if (messageIds.length === 0) return { messages: [] };
    // Queued rows come back too, with their reserved `threadId`; no read by id filters them.
    const selectStatement = `SELECT id, content, role, type, "createdAt", "createdAtZ", thread_id AS "threadId", "resourceId"`;

    try {
      const tableName = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
      const query = `
        ${selectStatement} FROM ${tableName}
        WHERE id = ANY($1::text[])
        ORDER BY "createdAt" DESC
      `;
      const resultRows = await this.#db.readClient.manyOrNone(query, [messageIds]);

      const messages = resultRows.map(row => this.parseRow(row));
      // MessageList re-sorts after each out-of-order insertion. Sort format-2 rows once, stably.
      // Legacy tool results consult previously added calls, so preserve their input order.
      if (messages.every(message => message.content?.format === 2)) {
        messages.sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime());
      }
      const list = new MessageList().add(messages, 'memory');
      return { messages: list.get.all.db() };
    } catch (rawError) {
      throw this.createAndTrackSafeStorageError({
        operation: 'LIST_MESSAGES_BY_ID',
        text: 'Failed to list PostgreSQL messages by ID',
        details: { messageIdCount: messageIds.length },
        rawError,
      });
    }
  }

  public override async hasMessages({
    threadId,
    resourceId,
  }: Pick<StorageListMessagesInput, 'threadId' | 'resourceId'>): Promise<boolean> {
    const threadIds = (Array.isArray(threadId) ? threadId : [threadId]).filter(
      (id): id is string => typeof id === 'string',
    );

    if (threadIds.length === 0 || threadIds.some(id => !id.trim())) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'HAS_MESSAGES', 'INVALID_THREAD_ID'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: {
            hasThreadId: threadId !== undefined && threadId !== null,
            threadIdCount: Array.isArray(threadId) ? threadId.length : 1,
          },
        },
        new Error('threadId must be a non-empty string or array of non-empty strings'),
      );
    }

    try {
      const tableName = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
      const conditions = [`thread_id IN (${inPlaceholders(threadIds.length)})`];
      const queryParams: unknown[] = [...threadIds];
      if (resourceId !== undefined) {
        conditions.push(`"resourceId" = $${queryParams.length + 1}`);
        queryParams.push(resourceId);
      }
      const result = await this.#db.client.one<{ exists: boolean }>(
        `SELECT EXISTS (SELECT 1 FROM ${tableName} WHERE ${conditions.join(' AND ')}) AS "exists"`,
        queryParams,
      );
      return result.exists;
    } catch (rawError) {
      throw this.createAndTrackSafeStorageError({
        operation: 'HAS_MESSAGES',
        text: 'Failed to check for PostgreSQL messages',
        details: { hasResourceId: resourceId !== undefined, threadIdCount: threadIds.length },
        rawError,
      });
    }
  }

  /**
   * Reads one page of messages together with the total row count.
   *
   * Every page query carries a skinny scalar `(SELECT COUNT(*) ...)` subquery that
   * reports the total over the whole WHERE result on the same statement as the page,
   * so the page costs one database round-trip instead of two. The page and the count
   * also come from one snapshot, so the count always describes the returned rows. A
   * separate `COUNT(*)` runs only as a fallback when the page is empty and the caller
   * asked for a page after the last row, because there is then no row to carry the
   * count on.
   */
  async #fetchMessagePage({
    selectStatement,
    tableName,
    whereClause,
    orderByStatement,
    queryParams,
    perPageInput,
    perPage,
    offset,
    includeTotal = true,
  }: {
    selectStatement: string;
    tableName: string;
    whereClause: string;
    orderByStatement: string;
    queryParams: any[];
    perPageInput: number | false | undefined;
    perPage: number;
    offset: number;
    includeTotal?: boolean;
  }): Promise<{ total: number; messages: MessageRowFromDB[]; hasMore?: boolean }> {
    // When the caller does not need `total` (e.g. agent last-N reads), skip the
    // `COUNT(*)` subquery entirely. For a bounded page we peek one extra row
    // (LIMIT perPage + 1) so `hasMore` can be derived without counting the whole
    // thread. `total` is not a real count in this path, so callers must not use it.
    if (includeTotal === false && perPageInput !== false) {
      const peekLimit = perPage + 1;
      const rows =
        (await this.#db.readClient.manyOrNone<MessageRowFromDB>(
          `${selectStatement} FROM ${tableName} ${whereClause} ${orderByStatement} LIMIT $${queryParams.length + 1} OFFSET $${queryParams.length + 2}`,
          [...queryParams, peekLimit, offset],
        )) || [];
      const hasMore = rows.length > perPage;
      const messages = hasMore ? rows.slice(0, perPage) : rows;
      return { total: offset + messages.length, messages, hasMore };
    }

    // `perPageInput === false` means "every row", so no LIMIT is applied.
    const limitClause =
      perPageInput === false ? '' : ` LIMIT $${queryParams.length + 1} OFFSET $${queryParams.length + 2}`;
    const dataParams = perPageInput === false ? queryParams : [...queryParams, perPage, offset];

    if (includeTotal === false) {
      // Unbounded read (perPageInput === false) that does not need `total`: skip the
      // COUNT(*) subquery. Every matching row is returned, so `hasMore` is false.
      const rows =
        (await this.#db.readClient.manyOrNone<MessageRowFromDB>(
          `${selectStatement} FROM ${tableName} ${whereClause} ${orderByStatement}`,
          dataParams,
        )) || [];
      return { total: rows.length, messages: rows, hasMore: false };
    }

    // Use a skinny scalar COUNT(*) subquery rather than COUNT(*) OVER (). The window ran over
    // the full SELECT list, forcing Postgres to materialize/heap-fetch `content` for every
    // matching row before LIMIT. The uncorrelated subquery is evaluated once (InitPlan) and
    // can use an index-only scan, while the outer SELECT is served by an index scan + LIMIT.
    // Both WHERE clauses reference the same positional params, so `dataParams` is unchanged.
    const rows =
      (await this.#db.readClient.manyOrNone<MessageRowFromDB & { __total?: string | number }>(
        `${selectStatement}, (SELECT COUNT(*) FROM ${tableName} ${whereClause}) AS "__total" FROM ${tableName} ${whereClause} ${orderByStatement}${limitClause}`,
        dataParams,
      )) || [];

    if (rows.length > 0) {
      return { total: Number(rows[0]!.__total), messages: rows };
    }
    if (offset === 0) {
      return { total: 0, messages: [] };
    }
    const countResult = await this.#db.readClient.one(`SELECT COUNT(*) FROM ${tableName} ${whereClause}`, queryParams);
    return { total: parseInt(countResult.count, 10), messages: [] };
  }

  public async listMessages(args: StorageListMessagesInput): Promise<StorageListMessagesOutput> {
    const {
      threadId,
      resourceId,
      include,
      filter,
      perPage: perPageInput,
      page = 0,
      orderBy,
      includeTotal = true,
    } = args;

    const threadIds = (Array.isArray(threadId) ? threadId : [threadId]).filter(
      (id): id is string => typeof id === 'string',
    );

    if (threadIds.length === 0 || threadIds.some(id => !id.trim())) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'LIST_MESSAGES', 'INVALID_THREAD_ID'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: {
            hasThreadId: threadId !== undefined && threadId !== null,
            threadIdCount: Array.isArray(threadId) ? threadId.length : 1,
          },
        },
        new Error('threadId must be a non-empty string or array of non-empty strings'),
      );
    }
    for (const id of threadIds) assertNotQueueThreadId(id, 'listMessages');

    try {
      this.validatePaginationInput(page, perPageInput === undefined ? 40 : perPageInput);
    } catch (error) {
      throw new MastraError({
        id: createStorageErrorId('PG', 'LIST_MESSAGES', 'INVALID_PAGE'),
        domain: ErrorDomain.STORAGE,
        category: ErrorCategory.USER,
        text: this.getSafePaginationErrorText(error),
        details: {
          hasThreadId: true,
          threadIdCount: threadIds.length,
          ...this.getSafePaginationDetails(page, perPageInput),
        },
      });
    }

    const perPage = normalizePerPage(perPageInput, 40);
    const { offset, perPage: perPageForResponse } = calculatePagination(page, perPageInput, perPage);
    const metadataFilter = validateStorageMetadataFilter(filter?.metadata);

    try {
      const { field, direction } = this.parseOrderBy(orderBy, 'ASC');
      // Order by the raw timestamp column (not COALESCE("${field}Z", "${field}")) so the
      // (thread_id, createdAt DESC) composite index can serve the LIMIT with an index scan
      // instead of materializing/seq-scanning the whole thread. createdAt and createdAtZ
      // always store the same instant (createdAtZ is a TIMESTAMPTZ copy), so row selection
      // under LIMIT is identical. This mirrors the index-safe ordering in _getIncludedMessages.
      const orderByStatement = `ORDER BY "${field}" ${direction}, "id" ${direction}`;

      const selectStatement = `SELECT id, content, role, type, "createdAt", "createdAtZ", thread_id AS "threadId", "resourceId"`;
      const tableName = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });

      const conditions: string[] = [`thread_id IN (${inPlaceholders(threadIds.length)})`];
      const queryParams: any[] = [...threadIds];
      let paramIndex = threadIds.length + 1;

      if (resourceId) {
        conditions.push(`"resourceId" = $${paramIndex++}`);
        queryParams.push(resourceId);
      }

      if (filter?.dateRange?.start) {
        const startOp = filter.dateRange.startExclusive ? '>' : '>=';
        conditions.push(`COALESCE("createdAtZ", "createdAt") ${startOp} $${paramIndex++}`);
        queryParams.push(filter.dateRange.start);
      }

      if (filter?.dateRange?.end) {
        const endOp = filter.dateRange.endExclusive ? '<' : '<=';
        conditions.push(`COALESCE("createdAtZ", "createdAt") ${endOp} $${paramIndex++}`);
        queryParams.push(filter.dateRange.end);
      }

      const whereClause = `WHERE ${conditions.join(' AND ')}`;

      // When perPage is 0 with no includes, there's nothing to return.
      if (perPage === 0 && (!include || include.length === 0)) {
        return { messages: [], total: 0, page, perPage: perPageForResponse, hasMore: false };
      }

      // When perPage is 0 and we have include targets, skip COUNT(*) and data queries.
      // This is the semantic recall path where we only need the included messages.
      if (perPage === 0 && include && include.length > 0) {
        const includeMessages = await this._getIncludedMessages({ include, resourceId });
        if (!includeMessages || includeMessages.length === 0) {
          return { messages: [], total: 0, page, perPage: perPageForResponse, hasMore: false };
        }
        const messagesWithParsedContent = includeMessages.map(row => this.parseRow(row));
        const list = new MessageList().add(messagesWithParsedContent, 'memory');
        return {
          messages: this._sortMessages(list.get.all.db(), field, direction),
          total: 0,
          page,
          perPage: perPageForResponse,
          hasMore: false,
        };
      }

      // The included messages do not depend on the page, so start that read now and
      // let it overlap the page read. The rejection is captured here so a failure of
      // the page read cannot leave this promise unhandled.
      let includeFailure: unknown;
      const includePromise =
        include && include.length > 0
          ? this._getIncludedMessages({ include, resourceId }).catch((error: unknown) => {
              includeFailure = error;
              return null;
            })
          : null;

      let total: number;
      let messages: MessageRowFromDB[];
      let peekedHasMore: boolean | undefined;
      if (metadataFilter) {
        const rows = await this.#db.readClient.manyOrNone(
          `${selectStatement} FROM ${tableName} ${whereClause} ${orderByStatement}`,
          queryParams,
        );
        const filteredRows = (rows || []).filter(row =>
          storageMessageMatchesMetadataFilter(row.content, metadataFilter),
        );
        total = filteredRows.length;
        messages = perPageInput === false ? filteredRows : filteredRows.slice(offset, offset + perPage);
      } else {
        const pageResult = await this.#fetchMessagePage({
          selectStatement,
          tableName,
          whereClause,
          orderByStatement,
          queryParams,
          perPageInput,
          perPage,
          offset,
          includeTotal,
        });
        total = pageResult.total;
        messages = pageResult.messages;
        peekedHasMore = pageResult.hasMore;
      }
      const primaryPageCount = messages.length;

      if (total === 0 && messages.length === 0 && (!include || include.length === 0)) {
        return {
          messages: [],
          total: 0,
          page,
          perPage: perPageForResponse,
          hasMore: false,
        };
      }

      const messageIds = new Set(messages.map(m => m.id));
      if (include && include.length > 0) {
        const includeMessages = await includePromise;
        if (includeFailure) throw includeFailure;
        if (includeMessages) {
          for (const includeMsg of includeMessages) {
            if (!messageIds.has(includeMsg.id)) {
              messages.push(includeMsg);
              messageIds.add(includeMsg.id);
            }
          }
        }
      }

      const messagesWithParsedContent = messages.map(row => this.parseRow(row));

      const list = new MessageList().add(messagesWithParsedContent, 'memory');
      const finalMessages = this._sortMessages(list.get.all.db(), field, direction);

      const threadIdSet = new Set(threadIds);
      const returnedThreadMessageIds = new Set(
        finalMessages.filter(m => m.threadId && threadIdSet.has(m.threadId)).map(m => m.id),
      );
      const allThreadMessagesReturned = returnedThreadMessageIds.size >= total;
      const hasMore =
        peekedHasMore !== undefined
          ? peekedHasMore
          : metadataFilter
            ? perPageInput !== false && offset + primaryPageCount < total
            : perPageInput !== false && !allThreadMessagesReturned && offset + perPage < total;

      return {
        messages: finalMessages,
        total,
        page,
        perPage: perPageForResponse,
        hasMore,
      };
    } catch (rawError) {
      throw this.createAndTrackSafeStorageError({
        operation: 'LIST_MESSAGES',
        text: 'Failed to list PostgreSQL messages',
        details: {
          threadIdCount: threadIds.length,
          hasResourceId: resourceId !== undefined,
          hasIncludeTargets: Boolean(include?.length),
          page,
        },
        rawError,
      });
    }
  }

  public async listMessagesByResourceId(
    args: StorageListMessagesByResourceIdInput,
  ): Promise<StorageListMessagesOutput> {
    const { resourceId, include, filter, perPage: perPageInput, page = 0, orderBy, includeTotal = true } = args;

    // Validate that resourceId is provided
    const hasResourceId = typeof resourceId === 'string' && resourceId.trim() !== '';
    if (!hasResourceId) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'LIST_MESSAGES_BY_RESOURCE_ID', 'INVALID_QUERY'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.USER,
          details: {
            hasResourceId,
          },
        },
        new Error('resourceId is required'),
      );
    }

    try {
      this.validatePaginationInput(page, perPageInput === undefined ? 40 : perPageInput);
    } catch (error) {
      throw new MastraError({
        id: createStorageErrorId('PG', 'LIST_MESSAGES_BY_RESOURCE_ID', 'INVALID_PAGE'),
        domain: ErrorDomain.STORAGE,
        category: ErrorCategory.USER,
        text: this.getSafePaginationErrorText(error),
        details: {
          hasResourceId,
          ...this.getSafePaginationDetails(page, perPageInput),
        },
      });
    }

    const perPage = normalizePerPage(perPageInput, 40);
    const { offset, perPage: perPageForResponse } = calculatePagination(page, perPageInput, perPage);
    const metadataFilter = validateStorageMetadataFilter(filter?.metadata);

    try {
      const { field, direction } = this.parseOrderBy(orderBy, 'ASC');
      // Order by the raw timestamp column (not COALESCE("${field}Z", "${field}")) so the
      // (thread_id, createdAt DESC) composite index can serve the LIMIT with an index scan
      // instead of materializing/seq-scanning the whole thread. createdAt and createdAtZ
      // always store the same instant (createdAtZ is a TIMESTAMPTZ copy), so row selection
      // under LIMIT is identical. This mirrors the index-safe ordering in _getIncludedMessages.
      const orderByStatement = `ORDER BY "${field}" ${direction}, "id" ${direction}`;

      const selectStatement = `SELECT id, content, role, type, "createdAt", "createdAtZ", thread_id AS "threadId", "resourceId"`;
      const tableName = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });

      // Build WHERE conditions
      const conditions: string[] = [];
      const queryParams: any[] = [];
      let paramIndex = 1;

      // Add resourceId filter
      conditions.push(`"resourceId" = $${paramIndex++}`);
      queryParams.push(resourceId);

      if (filter?.dateRange?.start) {
        const startOp = filter.dateRange.startExclusive ? '>' : '>=';
        conditions.push(`COALESCE("createdAtZ", "createdAt") ${startOp} $${paramIndex++}`);
        queryParams.push(filter.dateRange.start);
      }

      if (filter?.dateRange?.end) {
        const endOp = filter.dateRange.endExclusive ? '<' : '<=';
        conditions.push(`COALESCE("createdAtZ", "createdAt") ${endOp} $${paramIndex++}`);
        queryParams.push(filter.dateRange.end);
      }

      const whereClause = `WHERE ${conditions.join(' AND ')}`;

      // When perPage is 0 with no includes, there's nothing to return.
      if (perPage === 0 && (!include || include.length === 0)) {
        return { messages: [], total: 0, page, perPage: perPageForResponse, hasMore: false };
      }

      // Fast path: when perPage is 0 and include is provided, skip COUNT(*) and the
      // main data query entirely. This is the semantic recall path where only included
      // (vector-matched) messages are needed. Skipping the COUNT(*) avoids scanning
      // the entire thread which was a major source of latency for large threads.
      if (perPage === 0 && include && include.length > 0) {
        const includeMessages = await this._getIncludedMessages({ include, resourceId });
        if (!includeMessages || includeMessages.length === 0) {
          return {
            messages: [],
            total: 0,
            page,
            perPage: perPageForResponse,
            hasMore: false,
          };
        }

        const messagesWithParsedContent = includeMessages.map(row => this.parseRow(row));
        const list = new MessageList().add(messagesWithParsedContent, 'memory');

        return {
          messages: this._sortMessages(list.get.all.db(), field, direction),
          total: 0,
          page,
          perPage: perPageForResponse,
          hasMore: false,
        };
      }

      // The included messages do not depend on the page, so start that read now and
      // let it overlap the page read. The rejection is captured here so a failure of
      // the page read cannot leave this promise unhandled.
      let includeFailure: unknown;
      const includePromise =
        include && include.length > 0
          ? this._getIncludedMessages({ include, resourceId }).catch((error: unknown) => {
              includeFailure = error;
              return null;
            })
          : null;

      let total: number;
      let messages: MessageRowFromDB[];
      let peekedHasMore: boolean | undefined;
      if (metadataFilter) {
        const rows = await this.#db.readClient.manyOrNone(
          `${selectStatement} FROM ${tableName} ${whereClause} ${orderByStatement}`,
          queryParams,
        );
        const filteredRows = (rows || []).filter(row =>
          storageMessageMatchesMetadataFilter(row.content, metadataFilter),
        );
        total = filteredRows.length;
        messages = perPageInput === false ? filteredRows : filteredRows.slice(offset, offset + perPage);
      } else {
        const pageResult = await this.#fetchMessagePage({
          selectStatement,
          tableName,
          whereClause,
          orderByStatement,
          queryParams,
          perPageInput,
          perPage,
          offset,
          includeTotal,
        });
        total = pageResult.total;
        messages = pageResult.messages;
        peekedHasMore = pageResult.hasMore;
      }

      if (total === 0 && messages.length === 0 && (!include || include.length === 0)) {
        return {
          messages: [],
          total: 0,
          page,
          perPage: perPageForResponse,
          hasMore: false,
        };
      }

      const messageIds = new Set(messages.map(m => m.id));
      if (include && include.length > 0) {
        const includeMessages = await includePromise;
        if (includeFailure) throw includeFailure;
        if (includeMessages) {
          for (const includeMsg of includeMessages) {
            if (!messageIds.has(includeMsg.id)) {
              messages.push(includeMsg);
              messageIds.add(includeMsg.id);
            }
          }
        }
      }

      const messagesWithParsedContent = messages.map(row => this.parseRow(row));

      const list = new MessageList().add(messagesWithParsedContent, 'memory');
      const finalMessages = this._sortMessages(list.get.all.db(), field, direction);

      const hasMore = peekedHasMore !== undefined ? peekedHasMore : perPageInput !== false && offset + perPage < total;

      return {
        messages: finalMessages,
        total,
        page,
        perPage: perPageForResponse,
        hasMore,
      };
    } catch (rawError) {
      throw this.createAndTrackSafeStorageError({
        operation: 'LIST_MESSAGES_BY_RESOURCE_ID',
        text: 'Failed to list PostgreSQL messages by resource ID',
        details: {
          hasResourceId: Boolean(resourceId),
          hasIncludeTargets: Boolean(include?.length),
          page,
        },
        rawError,
      });
    }
  }

  async saveMessages({
    messages,
    observationalMemorySourceWriteGuard: rawSourceWriteGuard,
    requireUnobservedObservationalMemory,
    fence: explicitFence,
  }: {
    messages: MastraDBMessage[];
    observationalMemorySourceWriteGuard?: ObservationalMemorySourceWriteGuard;
    requireUnobservedObservationalMemory?: boolean;
    fence?: RunFence;
  }): Promise<{ messages: MastraDBMessage[] }> {
    const requireUnobserved = requireUnobservedObservationalMemory === true;
    const observationalMemorySourceWriteGuard = rawSourceWriteGuard
      ? {
          recordId: rawSourceWriteGuard.recordId,
          threadId: rawSourceWriteGuard.threadId,
          resourceId: rawSourceWriteGuard.resourceId,
        }
      : undefined;
    if (requireUnobserved && !observationalMemorySourceWriteGuard) {
      throw new ObservationalMemorySourceWriteConflictError(
        'requireUnobservedObservationalMemory requires an observationalMemorySourceWriteGuard.',
      );
    }
    if (messages.length === 0) return { messages: [] };
    const fence = snapshotRunFence(resolveRunFence(this, snapshotRunFence(explicitFence)));

    // Snapshot and serialize every caller-owned message once before any await
    // so mutating message coordinates or content during the thread lock
    // cannot redirect the upsert outside the validated/locked thread set.
    const rawMessages = Array.from(messages);
    const firstThreadId = rawMessages[0]?.threadId;
    if (!firstThreadId) {
      throw new MastraError({
        id: createStorageErrorId('PG', 'SAVE_MESSAGES', 'FAILED'),
        domain: ErrorDomain.STORAGE,
        category: ErrorCategory.THIRD_PARTY,
        text: `Thread ID is required`,
      });
    }

    try {
      const tableName = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
      const threadIds = new Set<string>();
      const preparedMessages: PreparedSaveMessage[] = [];
      for (const message of rawMessages) {
        const {
          id: msgId,
          threadId: msgThreadId,
          resourceId: msgResourceId,
          role: msgRole,
          type: msgType,
          createdAt: messageCreatedAt,
          content: rawContent,
          ...otherFields
        } = message;
        assertNotQueueThreadId(msgThreadId, 'saveMessages');
        if (!msgThreadId) {
          throw new Error(
            `Expected to find a threadId for message, but couldn't find one. An unexpected error has occurred.`,
          );
        }
        if (!msgResourceId) {
          throw new Error(
            `Expected to find a resourceId for message, but couldn't find one. An unexpected error has occurred.`,
          );
        }
        const rawCreatedAt = messageCreatedAt || new Date();
        const createdAt = rawCreatedAt instanceof Date ? new Date(rawCreatedAt.getTime()) : new Date(rawCreatedAt);
        const createdAtIso = toUtcISOString(createdAt);
        const contentJson = typeof rawContent === 'string' ? rawContent : JSON.stringify(rawContent);
        let parsedContent: unknown = rawContent;
        if (typeof rawContent === 'string') {
          try {
            parsedContent = JSON.parse(rawContent);
          } catch {
            parsedContent = rawContent;
          }
        } else {
          parsedContent = JSON.parse(contentJson);
        }
        threadIds.add(msgThreadId);
        preparedMessages.push({
          id: msgId,
          threadId: msgThreadId,
          resourceId: msgResourceId,
          role: msgRole,
          // The column needs a format marker even when the caller supplied no type.
          type: msgType || 'v2',
          createdAt,
          createdAtIso,
          contentJson,
          returnMessage: {
            ...otherFields,
            id: msgId,
            threadId: msgThreadId,
            resourceId: msgResourceId,
            role: msgRole,
            ...(msgType !== undefined ? { type: msgType } : {}),
            createdAt: new Date(createdAt.getTime()),
            content: parsedContent as MastraDBMessage['content'],
          },
        });
      }

      if (observationalMemorySourceWriteGuard) {
        const guard = observationalMemorySourceWriteGuard;
        if (
          preparedMessages.some(
            message =>
              message.resourceId !== guard.resourceId ||
              (guard.threadId !== null && message.threadId !== guard.threadId),
          )
        ) {
          throw new ObservationalMemorySourceWriteConflictError(
            'Observational memory source write guard does not match the message scope.',
          );
        }
      }

      const threadNotFound = (missingThreadId: string) =>
        new MastraError({
          id: createStorageErrorId('PG', 'SAVE_MESSAGES', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          text: `Thread ${missingThreadId} not found`,
          details: {
            threadId: missingThreadId,
          },
        });

      // Preserve the first occurrence's timestamp when duplicate message IDs
      // appear in a single save batch.
      const dedupedById = new Map<string, PreparedSaveMessage>();
      for (const message of preparedMessages) {
        const existing = dedupedById.get(message.id);
        if (existing) {
          const preservedCreatedAt = new Date(existing.createdAt.getTime());
          dedupedById.set(message.id, {
            ...message,
            createdAt: preservedCreatedAt,
            createdAtIso: existing.createdAtIso,
            returnMessage: {
              ...message.returnMessage,
              createdAt: new Date(preservedCreatedAt.getTime()),
            },
          });
        } else {
          dedupedById.set(message.id, message);
        }
      }
      const messagesToSave = [...dedupedById.values()];
      await this.#db.client.tx(async t => {
        if (fence) await assertRunFence(t, this.#runFencesTable(), fence, 'saveMessages');
        await this.lockThreadLifecycles(t, threadIds);
        if (observationalMemorySourceWriteGuard) {
          await this.lockObservationalMemoryResource(t, observationalMemorySourceWriteGuard.resourceId);
          await this.assertObservationalMemorySourceRecordExists(
            t,
            observationalMemorySourceWriteGuard,
            requireUnobserved,
          );
        }
        const sortedThreadIds = sortedUniqueStrings(threadIds);
        const lockedThreads = observationalMemorySourceWriteGuard
          ? await this.lockThreadRows(t, sortedThreadIds)
          : Array.from(await this.#lockThreads(t, sortedThreadIds), id => ({ id, resourceId: undefined }));
        if (
          !hasSameUniqueStrings(
            lockedThreads.map(thread => thread.id),
            sortedThreadIds,
          )
        ) {
          const lockedThreadIds = new Set(lockedThreads.map(thread => thread.id));
          const missingThreadId = sortedThreadIds.find(threadId => !lockedThreadIds.has(threadId));
          if (observationalMemorySourceWriteGuard) {
            throw new ObservationalMemorySourceWriteConflictError(
              `Observational memory source write guard thread ${missingThreadId ?? sortedThreadIds[0]} no longer exists.`,
            );
          }
          throw threadNotFound(missingThreadId ?? sortedThreadIds[0]!);
        }
        if (
          observationalMemorySourceWriteGuard &&
          lockedThreads.some(thread => thread.resourceId !== observationalMemorySourceWriteGuard.resourceId)
        ) {
          throw new ObservationalMemorySourceWriteConflictError(
            'Observational memory source write guard does not match the stored thread owner.',
          );
        }
        const ordered = sortInMessageLockOrder(messagesToSave, message => message.id);
        if (sendsFlightsTogether(t) && ordered.length <= MAX_MESSAGES_PER_INSERT) {
          const writes = [this.#messageUpsert(tableName, ordered), this.#threadTouch(threadIds)];
          await runFlight(t, () => this.#sendStatements(t, writes), { commit: true });
        } else {
          // Building ahead pays off only for one batch travelling together; several would all be held at
          // once. So each batch is built when sent, and the threads' updatedAt taken after the upserts.
          await this.#saveMessagesInTurn(t, tableName, ordered, threadIds);
        }
      }, READ_COMMITTED_READ_ONLY_UNTIL_BEGIN);

      const list = new MessageList().add(
        messagesToSave.map(message => message.returnMessage) as (MastraMessageV1 | MastraDBMessage)[],
        'memory',
      );
      return { messages: list.get.all.db() };
    } catch (error) {
      if (
        error instanceof MastraError ||
        error instanceof ObservationalMemorySourceWriteConflictError ||
        isRunFenceConflictError(error)
      ) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'SAVE_MESSAGES', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: {
            threadId: firstThreadId,
          },
        },
        error,
      );
    }
  }

  /** The writes of a message save sent one at a time: each upsert batch, then the threads' `updatedAt`. */
  async #saveMessagesInTurn(
    t: Queryable,
    tableName: string,
    messagesToSave: PreparedSaveMessage[],
    threadIds: Set<string>,
  ): Promise<void> {
    for (let offset = 0; offset < messagesToSave.length; offset += MAX_MESSAGES_PER_INSERT) {
      const { query, values } = this.#messageUpsert(
        tableName,
        messagesToSave.slice(offset, offset + MAX_MESSAGES_PER_INSERT),
      );
      await t.none(query, values);
    }
    const { query, values } = this.#threadTouch(threadIds);
    await t.none(query, values);
  }

  /** The upsert of one batch of messages. */
  #messageUpsert(tableName: string, batch: PreparedSaveMessage[]): SqlStatement {
    const values: unknown[] = [];
    const valuePlaceholders = batch
      .map((message, messageIndex) => {
        const createdAt = message.createdAtIso;
        values.push(
          message.id,
          message.threadId,
          message.contentJson,
          createdAt,
          createdAt,
          message.role,
          message.type || 'v2',
          message.resourceId,
        );

        const paramOffset = messageIndex * MESSAGE_INSERT_BIND_PARAMETERS;
        return `(${Array.from(
          { length: MESSAGE_INSERT_BIND_PARAMETERS },
          (_, paramIndex) => `$${paramOffset + paramIndex + 1}`,
        ).join(', ')})`;
      })
      .join(', ');

    // A queued signal saved under its own thread becomes a message that takes the saved
    // createdAt; any other existing row keeps its createdAt.
    const ownQueueThread = `m.thread_id IN ('${pendingQueueThreadId('')}' || EXCLUDED.thread_id, '${takenQueueThreadId('')}' || EXCLUDED.thread_id, '${queuedQueueThreadId('')}' || EXCLUDED.thread_id)`;
    return {
      query: `INSERT INTO ${tableName} AS m (id, thread_id, content, "createdAt", "createdAtZ", role, type, "resourceId")
             VALUES ${valuePlaceholders}
             ON CONFLICT (id) DO UPDATE SET
              thread_id = EXCLUDED.thread_id,
              content = EXCLUDED.content,
              role = EXCLUDED.role,
              type = EXCLUDED.type,
              "resourceId" = EXCLUDED."resourceId",
              "createdAt" = CASE WHEN ${ownQueueThread} THEN EXCLUDED."createdAt" ELSE m."createdAt" END,
              "createdAtZ" = CASE WHEN ${ownQueueThread} THEN EXCLUDED."createdAtZ" ELSE m."createdAtZ" END`,
      values,
    };
  }

  /** Sets the `updatedAt` of every thread a message save wrote to, stamped now, in one statement. */
  #threadTouch(threadIds: Set<string>): SqlStatement {
    const threadTableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const now = toUtcISOString(new Date());
    return {
      query: `UPDATE ${threadTableName}
              SET
                "updatedAt" = $1,
                "updatedAtZ" = $2
              WHERE id = ANY($3::text[])`,
      values: [now, now, [...threadIds]],
    };
  }

  /** Issues `statements` on `t` in order and returns their promises, one per statement, for a commit flight. */
  #sendStatements(t: Queryable, statements: SqlStatement[]): Promise<null>[] {
    return statements.map(({ query, values }) => t.none(query, values));
  }

  async updateMessages({
    messages,
    retractObservationalMemory,
    managedWorkingMemoryScope,
    observationalMemoryRetractions,
    observationalMemorySourceWriteGuard: rawSourceWriteGuard,
    replaceContent: rawReplaceContent,
    fence: explicitFence,
  }: {
    messages: (Partial<Omit<MastraDBMessage, 'createdAt'>> & {
      id: string;
      content?: {
        metadata?: MastraMessageContentV2['metadata'];
        content?: MastraMessageContentV2['content'];
        parts?: MastraMessageContentV2['parts'];
      };
    })[];
    retractObservationalMemory?: boolean;
    managedWorkingMemoryScope?: 'thread' | 'resource';
    observationalMemoryRetractions?: ObservationalMemoryRetractionReceipt[];
    observationalMemorySourceWriteGuard?: ObservationalMemorySourceWriteGuard;
    replaceContent?: boolean;
    fence?: RunFence;
  }): Promise<MastraDBMessage[]> {
    const observationalMemorySourceWriteGuard = rawSourceWriteGuard
      ? {
          recordId: rawSourceWriteGuard.recordId,
          threadId: rawSourceWriteGuard.threadId,
          resourceId: rawSourceWriteGuard.resourceId,
        }
      : undefined;
    const retractOm = Boolean(retractObservationalMemory);
    const replaceContent = rawReplaceContent === true;
    if (observationalMemorySourceWriteGuard && retractOm) {
      throw new ObservationalMemorySourceWriteConflictError(
        'updateMessages cannot combine observationalMemorySourceWriteGuard with retractObservationalMemory.',
      );
    }
    const rawMessages = Array.from(messages);
    if (rawMessages.length === 0) {
      return [];
    }
    const fence = snapshotRunFence(resolveRunFence(this, snapshotRunFence(explicitFence)));

    // Snapshot every update payload up front (including JSON serialization of
    // `content`) so getters or concurrent caller mutations cannot alter
    // destination coordinates or column values between validation and SQL writes.
    type PreparedPgMessageUpdate = {
      id: string;
      threadId?: string;
      resourceId?: string | null;
      role?: MastraDBMessage['role'];
      type?: string;
      content?: MastraMessageContentV2 | Record<string, unknown>;
    };
    const allowedUpdateKeys = new Set(['id', 'threadId', 'resourceId', 'role', 'type', 'content']);
    const updatesById = new Map<string, PreparedPgMessageUpdate>();
    for (const message of rawMessages) {
      for (const key of Object.keys(message)) {
        if (!allowedUpdateKeys.has(key) && (message as Record<string, unknown>)[key] !== undefined) {
          throw new ObservationalMemorySourceWriteConflictError(
            `Unsupported message update field "${key}" in updateMessages.`,
          );
        }
      }
      const id = message.id;
      const threadId = message.threadId;
      assertNotQueueThreadId(threadId, 'updateMessages');
      const resourceId = message.resourceId;
      const role = message.role;
      const type = message.type;
      const rawContent = message.content;
      let content: MastraMessageContentV2 | Record<string, unknown> | undefined;
      if (rawContent) {
        const serialized = JSON.stringify(rawContent);
        content = serialized === undefined ? undefined : JSON.parse(serialized);
      }
      updatesById.set(id, {
        id,
        ...(threadId !== undefined ? { threadId } : {}),
        ...(resourceId !== undefined ? { resourceId } : {}),
        ...(role !== undefined ? { role } : {}),
        ...(type !== undefined ? { type } : {}),
        ...(content !== undefined ? { content } : {}),
      });
    }
    const messageIds = [...updatesById.keys()];
    const messageTableName = getTableName({
      indexName: TABLE_MESSAGES,
      schemaName: getSchemaName(this.#schema),
    });
    const threadTableName = getTableName({
      indexName: TABLE_THREADS,
      schemaName: getSchemaName(this.#schema),
    });
    // Bind ID sets as arrays throughout the transaction. This keeps discovery, ordered locks and
    // readback in single statements even when the edits span more than 65,535 distinct IDs.
    const selectQuery = `SELECT id, content, role, type, "createdAt", "createdAtZ", thread_id AS "threadId", "resourceId"
      FROM ${messageTableName}
      WHERE id = ANY($1::text[])
      ORDER BY id`;

    let existingMessages: MastraDBMessage[] = [];
    let updatedMessages: MessageRowFromDB[] = [];
    let committedRetractions: ObservationalMemoryRetractionReceipt[] = [];

    await this.#db.client.tx(async t => {
      if (fence) await assertRunFence(t, this.#runFencesTable(), fence, 'updateMessages');
      // This first read intentionally takes no row lock: OM advisory locks must
      // precede thread/message row locks. Shared thread lifecycle locks and the
      // authoritative checks below turn coordinate drift into a rolled-back
      // conflict instead of retracting A and then mutating a message now at B.
      const discoveredRows = (await t.manyOrNone<MessageRowFromDB>(selectQuery, [messageIds])).filter(
        row => !isQueueThreadId(row.threadId),
      );
      if (discoveredRows.length === 0) {
        if (observationalMemorySourceWriteGuard) {
          if (observationalMemorySourceWriteGuard.threadId) {
            await this.lockThreadLifecycles(t, [observationalMemorySourceWriteGuard.threadId]);
          }
          await this.lockObservationalMemoryResource(t, observationalMemorySourceWriteGuard.resourceId);
          await this.assertObservationalMemorySourceRecordExists(t, observationalMemorySourceWriteGuard);
        }
        return;
      }

      const mutationThreadIds = sortedUniqueStrings([
        ...discoveredRows.flatMap(message => [message.threadId, updatesById.get(message.id)?.threadId]),
        ...(observationalMemorySourceWriteGuard?.threadId ? [observationalMemorySourceWriteGuard.threadId] : []),
      ]);
      await this.lockThreadLifecycles(t, mutationThreadIds);

      const coordinateRows = (await t.manyOrNone<MessageRowFromDB>(selectQuery, [messageIds])).filter(
        row => !isQueueThreadId(row.threadId),
      );
      if (!hasSameMessageCoordinates(discoveredRows, coordinateRows)) {
        throw new MessageMutationConflictError(messageIds[0]!);
      }

      if (observationalMemorySourceWriteGuard) {
        await this.lockObservationalMemoryResource(t, observationalMemorySourceWriteGuard.resourceId);
        await this.assertObservationalMemorySourceRecordExists(t, observationalMemorySourceWriteGuard);
      }

      const discoveredThreadRows =
        mutationThreadIds.length === 0
          ? []
          : await t.manyOrNone<{ id: string; resourceId: string }>(
              `SELECT id, "resourceId" FROM ${threadTableName}
               WHERE id = ANY($1::text[])
               ORDER BY id`,
              [mutationThreadIds],
            );
      const threadResources = new Map(discoveredThreadRows.map(thread => [thread.id, thread.resourceId]));

      if (retractOm) {
        const retractionRows = coordinateRows.flatMap(existingMessage => {
          const update = updatesById.get(existingMessage.id);
          const destinationThreadId = update?.threadId ?? existingMessage.threadId;
          const sourceResourceId = existingMessage.resourceId ?? threadResources.get(existingMessage.threadId);
          return [
            {
              threadId: existingMessage.threadId,
              resourceId: sourceResourceId,
            },
            {
              threadId: destinationThreadId,
              resourceId:
                update?.resourceId ??
                (destinationThreadId === existingMessage.threadId
                  ? sourceResourceId
                  : threadResources.get(destinationThreadId)),
            },
          ];
        });
        committedRetractions = await this.retractObservationalMemoryForMessageRowsInTransaction(
          t,
          retractionRows,
          messageIds[0],
          managedWorkingMemoryScope,
        );
      }

      const lockedThreadRows = await this.lockThreadRows(t, mutationThreadIds);
      if (
        discoveredThreadRows.length !== lockedThreadRows.length ||
        lockedThreadRows.some(locked => threadResources.get(locked.id) !== locked.resourceId)
      ) {
        throw new MessageMutationConflictError(messageIds[0]!);
      }

      const lockedMessageRows = await this.lockMessageRows(
        t,
        messageTableName,
        coordinateRows.map(row => row.id),
      );
      if (!hasSameMessageCoordinates(coordinateRows, lockedMessageRows)) {
        throw new MessageMutationConflictError(messageIds[0]!);
      }
      if (observationalMemorySourceWriteGuard) {
        const guard = observationalMemorySourceWriteGuard;
        const lockedThreadsById = new Map(lockedThreadRows.map(thread => [thread.id, thread]));
        for (const row of lockedMessageRows) {
          // Validate BOTH original row ownership and destination scope against the guard.
          const origThread = lockedThreadsById.get(row.threadId);
          if (
            !origThread ||
            origThread.resourceId !== guard.resourceId ||
            (guard.threadId !== null && row.threadId !== guard.threadId) ||
            (row.resourceId !== undefined && row.resourceId !== null && row.resourceId !== guard.resourceId)
          ) {
            throw new ObservationalMemorySourceWriteConflictError(
              'Observational memory source write guard does not match the existing message scope.',
            );
          }
          const update = updatesById.get(row.id);
          const targetThreadId = update?.threadId ?? row.threadId;
          const targetResourceId = update?.resourceId ?? row.resourceId;
          const targetThread = lockedThreadsById.get(targetThreadId);
          if (
            !targetThread ||
            targetThread.resourceId !== guard.resourceId ||
            (guard.threadId !== null && targetThreadId !== guard.threadId) ||
            (targetResourceId !== undefined && targetResourceId !== null && targetResourceId !== guard.resourceId)
          ) {
            throw new ObservationalMemorySourceWriteConflictError(
              'Observational memory source write guard does not match the updated message scope.',
            );
          }
        }
      }

      existingMessages = lockedMessageRows.map(row => {
        const normalized = this.normalizeMessageRow(row);
        if (typeof normalized.content === 'string') {
          try {
            return { ...normalized, content: JSON.parse(normalized.content) } as MastraDBMessage;
          } catch {
            // Preserve non-JSON message content exactly as stored.
          }
        }
        return normalized as MastraDBMessage;
      });

      const lockedRowsById = new Map(lockedMessageRows.map(message => [message.id, message]));
      const threadIdsToUpdate = new Set<string>();
      // Prepared updates have a fixed field order. Group them by the columns actually supplied so
      // omitted fields stay untouched, even for an explicit null and a move in the same request.
      const groups = new Map<string, { columns: string[]; rows: { id: string; values: unknown[] }[] }>();

      for (const existingMessage of existingMessages) {
        const updatePayload = updatesById.get(existingMessage.id);
        if (!updatePayload) continue;

        const { id, content: updateContent, ...knownFields } = updatePayload;
        const updatableFields: Record<string, unknown> = { ...knownFields };
        if (updateContent === undefined && Object.keys(updatableFields).length === 0) continue;

        threadIdsToUpdate.add(existingMessage.threadId!);
        if (updatePayload.threadId && updatePayload.threadId !== existingMessage.threadId) {
          threadIdsToUpdate.add(updatePayload.threadId);
        }

        const columns: string[] = [];
        const values: unknown[] = [];
        if (updateContent) {
          const newContent = replaceContent
            ? updateContent
            : {
                ...existingMessage.content,
                ...updateContent,
                ...(existingMessage.content?.metadata && (updateContent as { metadata?: unknown }).metadata
                  ? {
                      metadata: {
                        ...existingMessage.content.metadata,
                        ...((updateContent as { metadata: Record<string, unknown> }).metadata ?? {}),
                      },
                    }
                  : {}),
              };
          columns.push('content');
          values.push(newContent);
        }
        for (const [key, value] of Object.entries(updatableFields)) {
          columns.push(key === 'threadId' ? 'thread_id' : key);
          values.push(value);
        }
        if (!columns.length) continue;
        const lockedRow = lockedRowsById.get(id);
        if (!lockedRow) throw new MessageMutationConflictError(id);
        values.push(id, lockedRow.threadId, lockedRow.resourceId);

        const key = columns.join(',');
        let group = groups.get(key);
        if (!group) {
          group = { columns, rows: [] };
          groups.set(key, group);
        }
        group.rows.push({ id, values });
      }

      for (const { columns, rows } of groups.values()) {
        // Keep the simple point update for a single edit. Only the allowlisted fields snapshotted
        // above can supply column names. All data, including the original coordinates, stays bound.
        if (rows.length === 1) {
          const { id, values } = rows[0]!;
          const idIndex = columns.length + 1;
          const updated = await t.oneOrNone<{ id: string }>(
            `UPDATE ${messageTableName}
             SET ${columns.map((column, i) => `"${column}" = $${i + 1}`).join(', ')}
             WHERE id = $${idIndex}
               AND thread_id = $${idIndex + 1}
               AND "resourceId" IS NOT DISTINCT FROM $${idIndex + 2}
             RETURNING id`,
            values,
          );
          if (!updated) throw new MessageMutationConflictError(id);
          continue;
        }

        const width = columns.length + 3;
        const batchSize = Math.floor(POSTGRES_MAX_BIND_PARAMETERS / width);
        const assignments = columns.map(column => `"${column}" = u."${column}"`).join(', ');
        const fields = columns.map(column => `"${column}"`).join(', ');
        for (let offset = 0; offset < rows.length; offset += batchSize) {
          const batch = rows.slice(offset, offset + batchSize);
          const tuples = batch.map(
            ({ values }, i) => `(${values.map((_, j) => `$${i * width + j + 1}::text`).join(', ')})`,
          );
          const updated = await t.manyOrNone<{ id: string }>(
            `UPDATE ${messageTableName} AS m
             SET ${assignments}
             FROM (VALUES ${tuples.join(', ')}) AS u(${fields}, id, old_thread_id, old_resource_id)
             WHERE m.id = u.id
               AND m.thread_id = u.old_thread_id
               AND m."resourceId" IS NOT DISTINCT FROM u.old_resource_id
             RETURNING m.id`,
            batch.flatMap(row => row.values),
          );
          const written = new Set(updated.map(row => row.id));
          for (const { id } of batch) {
            if (!written.has(id)) throw new MessageMutationConflictError(id);
          }
        }
      }

      let updatedRowsInTx: MessageRowFromDB[] = [];
      if (threadIdsToUpdate.size > 0) {
        const threadIds = [...threadIdsToUpdate].sort();
        await t.none(
          `UPDATE ${threadTableName}
           SET "updatedAt" = NOW(), "updatedAtZ" = NOW()
           WHERE id = ANY($1::text[])`,
          [threadIds],
        );
      }

      // Re-read ONLY the IDs that existed and were locked inside the same
      // transaction so neither concurrent insertions nor post-commit edits
      // leak into the returned rows or `onUpdatedIds`.
      if (existingMessages.length > 0) {
        const lockedIds = existingMessages.map(message => message.id);
        updatedRowsInTx = await t.manyOrNone<MessageRowFromDB>(selectQuery, [lockedIds]);
      }
      updatedMessages = updatedRowsInTx;
    }, READ_COMMITTED);
    // A move can retract both endpoints. Avoid the argument limit on large receipt lists.
    if (observationalMemoryRetractions) {
      for (const receipt of committedRetractions) observationalMemoryRetractions.push(receipt);
    }

    if (existingMessages.length === 0) return [];

    return (updatedMessages || []).map((row: MessageRowFromDB) => {
      const message = this.normalizeMessageRow(row);
      if (typeof message.content === 'string') {
        try {
          return { ...message, content: JSON.parse(message.content) } as MastraDBMessage;
        } catch {
          /* ignore */
        }
      }
      return message as MastraDBMessage;
    });
  }

  async deleteMessages(
    messageIds: string[],
    options?: {
      retractObservationalMemory?: boolean;
      managedWorkingMemoryScope?: 'thread' | 'resource';
      observationalMemoryRetractions?: ObservationalMemoryRetractionReceipt[];
      sessionLeaseFence?: MessageDeletionSessionLeaseFence;
      fence?: RunFence;
    },
  ): Promise<void> {
    if (!messageIds || messageIds.length === 0) {
      return;
    }
    const fence = snapshotRunFence(resolveRunFence(this, snapshotRunFence(options?.fence)));

    try {
      const messageTableName = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
      const threadTableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
      const committedRetractions: ObservationalMemoryRetractionReceipt[] = [];

      await this.#db.client.tx(async t => {
        // PF-5373: the Harness session row is share-locked first (before any
        // memory row), so its lease cannot move to another owner until this
        // deletion commits, and the lease is judged again right before the
        // first destructive write.
        const assertHoldsSessionLease = options?.sessionLeaseFence
          ? await this.lockSessionLeaseFence(t, options.sessionLeaseFence)
          : () => {};
        assertHoldsSessionLease([]);
        if (fence) await assertRunFence(t, this.#runFencesTable(), fence, 'deleteMessages');
        const placeholders = messageIds.map((_, idx) => `$${idx + 1}`).join(',');
        const coordinateQuery = `SELECT
             messages.id,
             messages.thread_id AS "threadId",
             messages."resourceId",
             COALESCE(messages."resourceId", threads."resourceId") AS "resolvedResourceId"
           FROM ${messageTableName} AS messages
           LEFT JOIN ${threadTableName} AS threads ON threads.id = messages.thread_id
           WHERE messages.id IN (${placeholders})
           ORDER BY messages.id`;
        const discoveredMessages = (
          await t.manyOrNone<{
            id: string;
            threadId: string;
            resourceId: string | null;
            resolvedResourceId: string | null;
          }>(coordinateQuery, messageIds)
        ).filter(row => !isQueueThreadId(row.threadId));
        if (discoveredMessages.length === 0) return;

        const threadIds = sortedUniqueStrings(discoveredMessages.map(message => message.threadId));
        await this.lockThreadLifecycles(t, threadIds);

        const messages = (
          await t.manyOrNone<{
            id: string;
            threadId: string;
            resourceId: string | null;
            resolvedResourceId: string | null;
          }>(coordinateQuery, messageIds)
        ).filter(row => !isQueueThreadId(row.threadId));
        if (!hasSameMessageCoordinates(discoveredMessages, messages)) {
          throw new MessageMutationConflictError(messageIds[0]!);
        }

        assertHoldsSessionLease(messages);
        if (options?.retractObservationalMemory) {
          committedRetractions.push(
            ...(await this.retractObservationalMemoryForMessageRowsInTransaction(
              t,
              messages.map(message => ({
                threadId: message.threadId,
                resourceId: message.resolvedResourceId,
              })),
              messageIds[0],
              options.managedWorkingMemoryScope,
            )),
          );
        }

        const lockedThreadRows = await this.lockThreadRows(t, threadIds);
        const threadResources = new Map(lockedThreadRows.map(thread => [thread.id, thread.resourceId]));
        if (
          messages.some(
            message =>
              message.resourceId === null &&
              (threadResources.get(message.threadId) ?? null) !== message.resolvedResourceId,
          )
        ) {
          throw new MessageMutationConflictError(messageIds[0]!);
        }

        const keptIds = messages.map(row => row.id);
        const lockedMessages = await this.lockMessageRows(t, messageTableName, keptIds);
        if (!hasSameMessageCoordinates(messages, lockedMessages)) {
          throw new MessageMutationConflictError(messageIds[0]!);
        }

        await t.none(`DELETE FROM ${messageTableName} WHERE id IN (${inPlaceholders(keptIds.length)})`, keptIds);

        if (threadIds.length > 0) {
          await t.none(
            `UPDATE ${threadTableName} SET "updatedAt" = NOW(), "updatedAtZ" = NOW() WHERE id IN (${inPlaceholders(threadIds.length)})`,
            threadIds,
          );
        }
      }, READ_COMMITTED);
      options?.observationalMemoryRetractions?.push(...committedRetractions);
    } catch (error) {
      if (error instanceof HarnessStorageLeaseConflictError || error instanceof HarnessStorageSessionClosedError) {
        throw error;
      }
      if (isRunFenceConflictError(error)) throw error;
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'DELETE_MESSAGES', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { messageIds: messageIds.join(', ') },
        },
        error,
      );
    }
  }

  // ============================================
  // Pending Agent Signals
  //
  // Lock order: a transaction that locks a thread row and message rows locks
  // the thread row first, and statements that lock several message rows take
  // them in MESSAGE_LOCK_ORDER. Sends with a run and claims hold a shared lock
  // on the thread row while they check its signal run and write; a close holds
  // it exclusively from before it reads any message row until it has cleared
  // the signal run. Every transaction here starts at READ COMMITTED, so each
  // statement after a lock wait sees what committed during the wait.
  // ============================================

  #signalError(operation: string, error: unknown, details: Record<string, string>): MastraError {
    return new MastraError(
      {
        id: createStorageErrorId('PG', operation, 'FAILED'),
        domain: ErrorDomain.STORAGE,
        category: ErrorCategory.THIRD_PARTY,
        details,
      },
      error,
    );
  }

  /**
   * Signal rows as messages of `threadId` carrying `resourceId`, the thread's current one, ordered
   * by createdAt, then id in code unit order.
   */
  #toSignalMessages(
    threadId: string,
    resourceId: string | null | undefined,
    rows: MessageRowFromDB[],
  ): MastraDBMessage[] {
    return rows
      .map(row => {
        const { resourceId: _stored, ...message } = this.parseRow(row);
        return { ...message, threadId, ...(resourceId && { resourceId }) } as MastraDBMessage;
      })
      .sort((a, b) => {
        const byCreatedAt = a.createdAt.getTime() - b.createdAt.getTime();
        if (byCreatedAt !== 0) return byCreatedAt;
        return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
      });
  }

  async setSignalRun({ threadId, runId }: { threadId: string; runId: string }): Promise<void> {
    assertNotQueueThreadId(threadId, 'setSignalRun');
    const threadsTable = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const fence = snapshotRunFence(resolveRunFence(this, undefined));
    try {
      const messagesTable = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
      await this.#db.client.tx(async t => {
        if (fence?.runId === runId) {
          await assertRunFence(t, this.#runFencesTable(), fence, 'setSignalRun');
        }
        // Exclusive like a close, so a queued send sees either the run it replaces or this one.
        const thread = await t.oneOrNone<{ signalRunId: string | null }>(
          `SELECT "signalRunId" FROM ${threadsTable} WHERE id = $1 FOR UPDATE`,
          [threadId],
        );
        if (!thread) return;
        // The run the queued rows waited for is gone. With no run recorded, a store that predates
        // queued rows closed it without releasing them.
        const release = thread.signalRunId !== runId;
        await runFlight(t, () => this.#sendSignalRunSet(t, { threadsTable, messagesTable, threadId, runId, release }), {
          commit: true,
        });
      }, READ_COMMITTED_READ_ONLY_UNTIL_BEGIN);
    } catch (error) {
      if (isRunFenceConflictError(error)) throw error;
      throw this.#signalError('SET_SIGNAL_RUN', error, { threadId, runId });
    }
  }

  /** The writes of {@link setSignalRun} once the thread is locked, one promise per statement. */
  #sendSignalRunSet(
    t: Queryable,
    {
      threadsTable,
      messagesTable,
      threadId,
      runId,
      release,
    }: { threadsTable: string; messagesTable: string; threadId: string; runId: string; release: boolean },
  ): Promise<null>[] {
    const set = t.none(`UPDATE ${threadsTable} SET "signalRunId" = $2 WHERE id = $1`, [threadId, runId]);
    return release ? [set, this.#releaseQueuedRows(t, messagesTable, threadId)] : [set];
  }

  async getSignalRun({ threadId }: { threadId: string }): Promise<string | null> {
    assertNotQueueThreadId(threadId, 'getSignalRun');
    const threadsTable = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    try {
      const row = await this.#db.client.oneOrNone<{ signalRunId: string | null }>(
        `SELECT "signalRunId" FROM ${threadsTable} WHERE id = $1`,
        [threadId],
      );
      return row?.signalRunId ?? null;
    } catch (error) {
      throw this.#signalError('GET_SIGNAL_RUN', error, { threadId });
    }
  }

  async enqueuePendingSignal({
    message,
    toRunId,
    queued,
  }: {
    message: MastraDBMessage;
    toRunId?: string;
    queued?: boolean;
  }): Promise<PendingSignalEnqueueResult> {
    const { threadId, resourceId } = message;
    if (!threadId) throw new Error('Thread ID is required');
    if (!resourceId) throw new Error('Resource ID is required');
    assertNotQueueThreadId(threadId, 'enqueuePendingSignal');
    const threadsTable = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const messagesTable = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
    const createdAt = toUtcISOString(message.createdAt || new Date());
    // The row has no resource until the save moves it to its thread.
    const insert = (q: Queryable, asQueued = false) =>
      q.none(
        `INSERT INTO ${messagesTable} (id, thread_id, content, "createdAt", "createdAtZ", role, type)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (id) DO NOTHING`,
        [
          message.id,
          asQueued ? queuedQueueThreadId(threadId) : pendingQueueThreadId(threadId),
          typeof message.content === 'string' ? message.content : JSON.stringify(message.content),
          createdAt,
          createdAt,
          message.role,
          message.type || 'v2',
        ],
      );

    try {
      if (toRunId === undefined && !queued) {
        // Share-lock the thread row when it exists so an unscoped enqueue serializes cleanly
        // with `deleteThread({ onlyIfEmptyForRun })`'s `FOR UPDATE` check while still permitting
        // enqueues targeting an absent thread.
        await this.#db.client.tx(async t => {
          await t.oneOrNone(`SELECT 1 FROM ${threadsTable} WHERE id = $1 FOR SHARE`, [threadId]);
          await insert(t);
        }, READ_COMMITTED);
        return 'accepted';
      }
      return await this.#db.client.tx(async t => {
        // Shared, so sends to one run do not wait for each other or for a claim, while a close waits
        // for this send.
        const thread = await t.oneOrNone<{ resourceId: string; signalRunId: string | null }>(
          `SELECT "resourceId", "signalRunId" FROM ${threadsTable} WHERE id = $1 FOR SHARE`,
          [threadId],
        );
        if (toRunId !== undefined) {
          if (!thread || thread.resourceId !== resourceId) return 'thread-not-found';
          if (thread.signalRunId !== toRunId) return 'run-closed';
        }
        // A close or a replacing `setSignalRun` holds the row exclusively, so the run read here is
        // still the signal run when this commits and its end releases the queued row.
        await insert(t, !!queued && !!thread?.signalRunId);
        return 'accepted';
      }, READ_COMMITTED);
    } catch (error) {
      throw this.#signalError('ENQUEUE_PENDING_SIGNAL', error, { threadId, messageId: message.id });
    }
  }

  async claimPendingSignals({
    threadId,
    runId,
    consumedIds,
  }: {
    threadId: string;
    runId: string;
    consumedIds: string[];
  }): Promise<MastraDBMessage[]> {
    assertNotQueueThreadId(threadId, 'claimPendingSignals');
    const threadsTable = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const messagesTable = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
    try {
      const { resourceId, rows } = await this.#db.client.tx(async t => {
        // Shared with sends: a send that commits after the UPDATE below stays pending for this run's
        // next claim or, after the close, for the thread's next run. Claims and sends only read the
        // signal run, so only a write to it (the close or `setSignalRun`) excludes them.
        const thread = await t.oneOrNone<{ resourceId: string; signalRunId: string | null }>(
          `SELECT "resourceId", "signalRunId" FROM ${threadsTable} WHERE id = $1 FOR SHARE`,
          [threadId],
        );
        if (thread?.signalRunId !== runId) return { resourceId: undefined, rows: [] };
        // Taken rows belong to the thread, not to a run. A second live run taking on this thread is
        // a bug outside storage; this does not guard against it. Rows of a run that ended without
        // its close come back here, consumed ones included, instead of staying out of reach.
        const [, claimed] = await runFlight(
          t,
          () => this.#sendPendingSignalsClaim(t, messagesTable, threadId, consumedIds),
          { commit: true },
        );
        return { resourceId: thread.resourceId, rows: claimed };
      }, READ_COMMITTED_READ_ONLY_UNTIL_BEGIN);
      return this.#toSignalMessages(threadId, resourceId, rows);
    } catch (error) {
      throw this.#signalError('CLAIM_PENDING_SIGNALS', error, { threadId, runId });
    }
  }

  /**
   * The statements of {@link claimPendingSignals} once the run is known to be current: take the
   * pending rows, then read every taken row the run has not consumed. The read has no row-count
   * check, so it can sit in a commit flight.
   */
  #sendPendingSignalsClaim(
    t: Queryable,
    messagesTable: string,
    threadId: string,
    consumedIds: string[],
  ): readonly [Promise<null>, Promise<MessageRowFromDB[]>] {
    const takenThreadId = takenQueueThreadId(threadId);
    return [
      t.none(
        `WITH locked AS (
           SELECT id FROM ${messagesTable} WHERE thread_id = $1 ORDER BY ${MESSAGE_LOCK_ORDER} FOR UPDATE
         )
         UPDATE ${messagesTable} m SET thread_id = $2
         FROM locked WHERE m.id = locked.id`,
        [pendingQueueThreadId(threadId), takenThreadId],
      ),
      t.manyOrNone<MessageRowFromDB>(
        `SELECT id, content, role, type, "createdAt", "createdAtZ", thread_id AS "threadId", "resourceId"
         FROM ${messagesTable}
         WHERE thread_id = $1 AND id <> ALL($2::text[])`,
        [takenThreadId, consumedIds],
      ),
    ] as const;
  }

  async closeSignalRun({
    threadId,
    runId,
    consumedIds,
  }: {
    threadId: string;
    runId: string;
    consumedIds: string[];
  }): Promise<void> {
    assertNotQueueThreadId(threadId, 'closeSignalRun');
    const threadsTable = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const messagesTable = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
    const fence = snapshotRunFence(resolveRunFence(this, undefined));
    try {
      await this.#db.client.tx(async t => {
        if (fence?.runId === runId) {
          await assertRunFence(t, this.#runFencesTable(), fence, 'closeSignalRun');
        }
        // Before any message row: a claim holding the shared lock commits first and its rows are
        // settled below. If this run is the signal run, a claim that comes later finds it cleared.
        const thread = await t.oneOrNone<{ signalRunId: string | null }>(
          `SELECT "signalRunId" FROM ${threadsTable} WHERE id = $1 FOR UPDATE`,
          [threadId],
        );
        // Taken rows belong to the thread. Only its signal run gives them back to pending; a later
        // close of an earlier run deletes what that run consumed. A second live run taking on this
        // thread is a bug outside storage; this does not guard against it. The delete goes by id;
        // ids are assumed unique.
        const current = thread?.signalRunId === runId;
        await runFlight(
          t,
          () => this.#sendSignalRunClose(t, { threadsTable, messagesTable, threadId, runId, consumedIds, current }),
          { commit: true },
        );
      }, READ_COMMITTED_READ_ONLY_UNTIL_BEGIN);
    } catch (error) {
      if (isRunFenceConflictError(error)) throw error;
      throw this.#signalError('CLOSE_SIGNAL_RUN', error, { threadId, runId });
    }
  }

  /**
   * The writes of {@link closeSignalRun} once the thread is locked, one promise per statement: settle
   * the taken rows, and when the run is the signal run, release the queued rows and clear it.
   */
  #sendSignalRunClose(
    t: Queryable,
    {
      threadsTable,
      messagesTable,
      threadId,
      runId,
      consumedIds,
      current,
    }: {
      threadsTable: string;
      messagesTable: string;
      threadId: string;
      runId: string;
      consumedIds: string[];
      current: boolean;
    },
  ): Promise<null>[] {
    // One statement locks the thread's taken rows in lock order.
    const settle = t.none(
      `WITH locked AS (
         SELECT id, id = ANY($2::text[]) AS consumed
         FROM ${messagesTable}
         WHERE thread_id = $1
         ORDER BY ${MESSAGE_LOCK_ORDER} FOR UPDATE
       ), deleted AS (
         DELETE FROM ${messagesTable} m USING locked WHERE m.id = locked.id AND locked.consumed
       )
       UPDATE ${messagesTable} m SET thread_id = $3
       FROM locked WHERE m.id = locked.id AND NOT locked.consumed AND $4::boolean`,
      [takenQueueThreadId(threadId), consumedIds, pendingQueueThreadId(threadId), current],
    );
    if (!current) return [settle];
    return [
      settle,
      this.#releaseQueuedRows(t, messagesTable, threadId),
      t.none(`UPDATE ${threadsTable} SET "signalRunId" = NULL WHERE id = $1 AND "signalRunId" = $2`, [threadId, runId]),
    ];
  }

  async cancelPendingSignals({
    threadId,
    ids,
    forRunId,
  }: {
    threadId: string;
    ids: string[];
    forRunId?: string;
  }): Promise<string[]> {
    assertNotQueueThreadId(threadId, 'cancelPendingSignals');
    if (ids.length === 0) return [];
    const threadsTable = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const messagesTable = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
    try {
      const deleted = await this.#db.client.tx(async t => {
        // Waits for a close, a transfer or a deletion that holds the thread row, so the delete below
        // reads the rows as that write left them: a row a close put back to pending can be cancelled.
        // A `setSignalRun` updates the row, so the signal run read here holds until the commit.
        const thread = await t.oneOrNone<{ signalRunId: string | null }>(
          `SELECT "signalRunId" FROM ${threadsTable} WHERE id = $1 FOR SHARE`,
          [threadId],
        );
        if (forRunId !== undefined && thread?.signalRunId && thread.signalRunId !== forRunId) return [];
        return t.manyOrNone<{ id: string }>(
          `WITH locked AS (
             SELECT id FROM ${messagesTable}
             WHERE thread_id = ANY($1::text[]) AND id = ANY($2::text[])
             ORDER BY ${MESSAGE_LOCK_ORDER} FOR UPDATE
           )
           DELETE FROM ${messagesTable} m USING locked WHERE m.id = locked.id RETURNING m.id`,
          [[pendingQueueThreadId(threadId), queuedQueueThreadId(threadId)], ids],
        );
      }, READ_COMMITTED);
      const deletedIds = new Set(deleted.map(row => row.id));
      // In the order given; an id named twice was deleted once.
      return ids.filter(id => deletedIds.delete(id));
    } catch (error) {
      throw this.#signalError('CANCEL_PENDING_SIGNALS', error, { threadId });
    }
  }

  async listPendingSignals({ threadId }: { threadId: string }): Promise<MastraDBMessage[]> {
    assertNotQueueThreadId(threadId, 'listPendingSignals');
    const threadsTable = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const messagesTable = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
    try {
      // The primary, not a replica: a list after a close or a send must see its writes. The thread's
      // resource is read in the same statement, so rows and resource come from one snapshot.
      const rows = await this.#db.client.manyOrNone<MessageRowFromDB & { threadResourceId: string | null }>(
        `SELECT m.id, m.content, m.role, m.type, m."createdAt", m."createdAtZ", m.thread_id AS "threadId",
                t."resourceId" AS "threadResourceId"
         FROM ${messagesTable} m LEFT JOIN ${threadsTable} t ON t.id = $2
         WHERE m.thread_id = ANY($1::text[])`,
        [[pendingQueueThreadId(threadId), queuedQueueThreadId(threadId)], threadId],
      );
      return this.#toSignalMessages(threadId, rows[0]?.threadResourceId, rows);
    } catch (error) {
      throw this.#signalError('LIST_PENDING_SIGNALS', error, { threadId });
    }
  }

  /**
   * Moves the thread's queued rows to pending. The caller holds the thread row exclusively. Returns
   * the promise of its one statement, so it can sit in a commit flight.
   */
  #releaseQueuedRows(t: Queryable, messagesTable: string, threadId: string): Promise<null> {
    return t.none(
      `WITH locked AS (
         SELECT id FROM ${messagesTable} WHERE thread_id = $1 ORDER BY ${MESSAGE_LOCK_ORDER} FOR UPDATE
       )
       UPDATE ${messagesTable} m SET thread_id = $2
       FROM locked WHERE m.id = locked.id`,
      [queuedQueueThreadId(threadId), pendingQueueThreadId(threadId)],
    );
  }

  async getResourceById({ resourceId }: { resourceId: string }): Promise<StorageResourceType | null> {
    return this.#getResourceById(this.#db.readClient, resourceId);
  }

  async #getResourceById(client: Queryable, resourceId: string): Promise<StorageResourceType | null> {
    const tableName = getTableName({ indexName: TABLE_RESOURCES, schemaName: getSchemaName(this.#schema) });
    const result = await client.oneOrNone<StorageResourceType & { createdAtZ: Date; updatedAtZ: Date }>(
      `SELECT * FROM ${tableName} WHERE id = $1`,
      [resourceId],
    );

    if (!result) {
      return null;
    }

    return {
      id: result.id,
      createdAt: result.createdAtZ || result.createdAt,
      updatedAt: result.updatedAtZ || result.updatedAt,
      workingMemory: result.workingMemory,
      metadata: typeof result.metadata === 'string' ? JSON.parse(result.metadata) : result.metadata,
    };
  }

  async saveResource({ resource }: { resource: StorageResourceType }): Promise<StorageResourceType> {
    const createdAt = toUtcISOString(resource.createdAt);
    const updatedAt = toUtcISOString(resource.updatedAt);
    const resourceMetadata = resource.metadata;
    const tableName = getTableName({ indexName: TABLE_RESOURCES, schemaName: getSchemaName(this.#schema) });
    const write = this.#db.client.tx(async t => {
      await this.lockWorkingMemoryTarget(t, 'resource', resource.id);
      const current = await t.oneOrNone<{ workingMemory: string | null; metadata: unknown }>(
        `SELECT "workingMemory", metadata FROM ${tableName} WHERE id = $1 FOR UPDATE`,
        [resource.id],
      );
      const currentMetadata = current ? parseMetadata(current.metadata) : undefined;
      assertWorkingMemorySnapshotUnchanged({
        currentValue: current?.workingMemory,
        currentMetadata,
        proposedValue: resource.workingMemory,
        proposedValueProvided: Object.prototype.hasOwnProperty.call(resource, 'workingMemory'),
        proposedMetadata: resourceMetadata,
      });
      const governed = currentMetadata && hasWorkingMemorySnapshotControls(currentMetadata);
      const metadata = governed
        ? preserveWorkingMemorySnapshotControls(currentMetadata, resourceMetadata ?? {})
        : (reincarnateWorkingMemorySnapshotMetadata(resourceMetadata) ?? {});
      const row = await t.one<StorageResourceType & { createdAtZ: Date | string; updatedAtZ: Date | string }>(
        `INSERT INTO ${tableName}
             (id, "workingMemory", metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ")
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           ON CONFLICT (id) DO UPDATE SET
             "workingMemory" = EXCLUDED."workingMemory",
             metadata = EXCLUDED.metadata,
             "createdAt" = EXCLUDED."createdAt",
             "createdAtZ" = EXCLUDED."createdAtZ",
             "updatedAt" = EXCLUDED."updatedAt",
             "updatedAtZ" = EXCLUDED."updatedAtZ"
           RETURNING *`,
        [
          resource.id,
          governed ? current?.workingMemory : resource.workingMemory,
          toPgJson(metadata),
          createdAt,
          createdAt,
          updatedAt,
          updatedAt,
        ],
      );
      return {
        id: row.id,
        workingMemory: row.workingMemory,
        metadata: parseMetadata(row.metadata),
        createdAt: new Date(row.createdAtZ || row.createdAt),
        updatedAt: new Date(row.updatedAtZ || row.updatedAt),
      };
    });
    try {
      return await write;
    } catch (rawError) {
      if (rawError instanceof WorkingMemoryValidationError) throw rawError;
      throw this.createAndTrackSafeStorageError({
        operation: 'SAVE_RESOURCE',
        text: 'Failed to save PostgreSQL memory resource',
        rawError,
      });
    }
  }

  override async mergeResourceWorkingMemory({
    resourceId,
    merge,
  }: {
    resourceId: string;
    merge: (existing: string | undefined) => string;
  }): Promise<StorageResourceType> {
    const tableName = getTableName({ indexName: TABLE_RESOURCES, schemaName: getSchemaName(this.#schema) });
    const fence = snapshotRunFence(resolveRunFence(this, undefined));

    const callbackError: { error?: unknown } = {};
    try {
      return await this.#db.client.tx(async t => {
        if (fence) await assertRunFence(t, this.#runFencesTable(), fence, 'mergeResourceWorkingMemory');
        const now = new Date().toISOString();
        // Ensure the row exists so concurrent first writes both lock the same row.
        await t.none(
          `INSERT INTO ${tableName} (id, metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ")
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (id) DO NOTHING`,
          [resourceId, toPgJson({}), now, now, now, now],
        );
        await t.one(`SELECT id FROM ${tableName} WHERE id = $1 FOR UPDATE`, [resourceId]);

        const existing = (await this.#getResourceById(t, resourceId))!;
        let workingMemory: string;
        try {
          workingMemory = merge(existing.workingMemory ?? undefined);
        } catch (error) {
          callbackError.error = error;
          throw error;
        }
        const updatedAt = new Date();
        const updatedAtStr = updatedAt.toISOString();

        await t.none(
          `UPDATE ${tableName} SET "workingMemory" = $1, "updatedAt" = $2, "updatedAtZ" = $3 WHERE id = $4`,
          [workingMemory, updatedAtStr, updatedAtStr, resourceId],
        );

        return { ...existing, workingMemory, updatedAt };
      });
    } catch (error) {
      if (error === callbackError.error || error instanceof MastraError) throw error;
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'MERGE_RESOURCE_WORKING_MEMORY', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { resourceId },
        },
        error,
      );
    }
  }

  async updateResource({
    resourceId,
    workingMemory,
    metadata,
    fence,
  }: {
    resourceId: string;
    workingMemory?: string;
    metadata?: Record<string, unknown>;
    fence?: RunFence;
  }): Promise<StorageResourceType> {
    const tableName = getTableName({ indexName: TABLE_RESOURCES, schemaName: getSchemaName(this.#schema) });
    const resolvedFence = snapshotRunFence(resolveRunFence(this, snapshotRunFence(fence)));
    const write = this.#db.client.tx(async t => {
      if (resolvedFence) await assertRunFence(t, this.#runFencesTable(), resolvedFence, 'updateResource');
      await this.lockWorkingMemoryTarget(t, 'resource', resourceId);
      const current = await t.oneOrNone<StorageResourceType & { createdAtZ: Date | string; updatedAtZ: Date | string }>(
        `SELECT * FROM ${tableName} WHERE id = $1 FOR UPDATE`,
        [resourceId],
      );
      const currentMetadata = current ? parseMetadata(current.metadata) : undefined;
      assertWorkingMemorySnapshotUnchanged({
        currentValue: current?.workingMemory,
        currentMetadata,
        proposedValue: workingMemory,
        proposedValueProvided: workingMemory !== undefined,
        proposedMetadata: metadata,
      });
      const now = new Date();
      if (!current) {
        const row = await t.one<StorageResourceType & { createdAtZ: Date | string; updatedAtZ: Date | string }>(
          `INSERT INTO ${tableName}
               (id, "workingMemory", metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ")
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             RETURNING *`,
          [
            resourceId,
            workingMemory,
            JSON.stringify(reincarnateWorkingMemorySnapshotMetadata(metadata) ?? {}),
            now.toISOString(),
            now.toISOString(),
            now.toISOString(),
            now.toISOString(),
          ],
        );
        return {
          id: row.id,
          workingMemory: row.workingMemory,
          metadata: parseMetadata(row.metadata),
          createdAt: new Date(row.createdAtZ || row.createdAt),
          updatedAt: new Date(row.updatedAtZ || row.updatedAt),
        };
      }

      const governed = hasWorkingMemorySnapshotControls(currentMetadata);
      const proposedMetadata = preserveWorkingMemorySnapshotControls(currentMetadata, {
        ...currentMetadata,
        ...metadata,
      });
      const mergedMetadata = governed
        ? proposedMetadata
        : (reincarnateWorkingMemorySnapshotMetadata(proposedMetadata) ?? {});
      const row = await t.one<StorageResourceType & { createdAtZ: Date | string; updatedAtZ: Date | string }>(
        `UPDATE ${tableName}
           SET "workingMemory" = $1, metadata = $2, "updatedAt" = $3, "updatedAtZ" = $4
           WHERE id = $5
           RETURNING *`,
        [
          governed || workingMemory === undefined ? current.workingMemory : workingMemory,
          JSON.stringify(mergedMetadata),
          now.toISOString(),
          now.toISOString(),
          resourceId,
        ],
      );
      return {
        id: row.id,
        workingMemory: row.workingMemory,
        metadata: parseMetadata(row.metadata),
        createdAt: new Date(row.createdAtZ || row.createdAt),
        updatedAt: new Date(row.updatedAtZ || row.updatedAt),
      };
    });
    try {
      return await write;
    } catch (rawError) {
      if (rawError instanceof WorkingMemoryValidationError || isRunFenceConflictError(rawError)) throw rawError;
      throw this.createAndTrackSafeStorageError({
        operation: 'UPDATE_RESOURCE',
        text: 'Failed to update PostgreSQL memory resource',
        rawError,
      });
    }
  }

  async updateResourceFromObservationalMemory({
    resourceId,
    workingMemory,
    guard,
  }: {
    resourceId: string;
    workingMemory: string;
    guard: ObservationalMemoryWriteGuard;
  }): Promise<StorageResourceType> {
    if (guard.resourceId !== resourceId) {
      throw new Error('Observational memory guard does not match the target resource.');
    }
    const tableName = getTableName({ indexName: TABLE_RESOURCES, schemaName: getSchemaName(this.#schema) });
    try {
      return await this.#db.client.tx(async t => {
        await this.lockObservationalMemoryResource(t, guard.resourceId);
        await this.lockWorkingMemoryTarget(t, 'resource', resourceId);
        const generation = await this.assertCurrentObservationalMemoryGeneration(t, guard, { lockRowForStamp: true });
        const currentRow = await t.oneOrNone<{ workingMemory: string | null; metadata: unknown }>(
          `SELECT "workingMemory", metadata FROM ${tableName} WHERE id = $1 FOR UPDATE`,
          [resourceId],
        );
        assertWorkingMemorySnapshotUnchanged({
          currentValue: currentRow?.workingMemory,
          currentMetadata: currentRow ? parseMetadata(currentRow.metadata) : undefined,
          proposedValue: workingMemory,
          proposedValueProvided: true,
          proposedMetadata: undefined,
        });
        const now = new Date();
        const nowStr = now.toISOString();
        const row = await t.one<StorageResourceType & { createdAtZ: Date | string; updatedAtZ: Date | string }>(
          `INSERT INTO ${tableName}
             (id, "workingMemory", metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ")
           VALUES ($1, $2, '{}'::jsonb, $3, $4, $3, $4)
           ON CONFLICT (id) DO UPDATE SET
             "workingMemory" = EXCLUDED."workingMemory",
             "updatedAt" = EXCLUDED."updatedAt",
             "updatedAtZ" = EXCLUDED."updatedAtZ"
           RETURNING *`,
          // One parameter per column type: a parameter shared by the timestamp
          // and timestamptz columns is refused (42P08, inconsistent types).
          [resourceId, workingMemory, nowStr, nowStr],
        );
        if ((currentRow?.workingMemory ?? null) !== workingMemory) {
          await this.markObservationalMemoryManagingWorkingMemory(t, guard, 'resource', generation);
        }
        return {
          id: row.id,
          workingMemory: row.workingMemory,
          metadata: typeof row.metadata === 'string' ? JSON.parse(row.metadata) : row.metadata,
          createdAt: new Date(row.createdAtZ || row.createdAt),
          updatedAt: new Date(row.updatedAtZ || row.updatedAt),
        };
      });
    } catch (error) {
      if (error instanceof WorkingMemoryValidationError) throw error;
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'UPDATE_RESOURCE_FROM_OBSERVATIONAL_MEMORY', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { resourceId, recordId: guard.recordId },
        },
        error,
      );
    }
  }

  async updateThreadFromObservationalMemory({
    id,
    title,
    metadata,
    guard,
  }: {
    id: string;
    title?: string;
    metadata: Record<string, unknown>;
    guard: ObservationalMemoryWriteGuard;
  }): Promise<StorageThreadType> {
    if (guard.threadId !== null && guard.threadId !== id) {
      throw new Error('Observational memory guard does not match the target thread.');
    }
    const tableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    try {
      return await this.#db.client.tx(async t => {
        if (guard.threadId !== null) {
          await this.lockThreadLifecycles(t, [id]);
        }
        await this.lockObservationalMemoryResource(t, guard.resourceId);
        await this.lockWorkingMemoryTarget(t, 'thread', id);
        await this.assertCurrentObservationalMemoryGeneration(t, guard);
        const currentRow = await t.oneOrNone<{ metadata: unknown }>(
          `SELECT metadata FROM ${tableName} WHERE id = $1 AND "resourceId" = $2 FOR UPDATE`,
          [id, guard.resourceId],
        );
        if (!currentRow) {
          throw new Error('Observational memory guard does not match the target thread resource.');
        }
        const mergedMetadata = mergeObservationalThreadMetadata(parseMetadata(currentRow.metadata), metadata);
        const now = new Date();
        const row = await t.one<StorageThreadType & { createdAtZ: Date | string; updatedAtZ: Date | string }>(
          `UPDATE ${tableName}
           SET title = COALESCE($1, title), metadata = $2, "updatedAt" = $3, "updatedAtZ" = $4
           WHERE id = $5 AND "resourceId" = $6
           RETURNING *`,
          [title, JSON.stringify(mergedMetadata), now.toISOString(), now.toISOString(), id, guard.resourceId],
        );
        return {
          id: row.id,
          resourceId: row.resourceId,
          title: row.title,
          metadata: typeof row.metadata === 'string' ? JSON.parse(row.metadata) : row.metadata,
          createdAt: new Date(row.createdAtZ || row.createdAt),
          updatedAt: new Date(row.updatedAtZ || row.updatedAt),
        };
      });
    } catch (error) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'UPDATE_THREAD_FROM_OBSERVATIONAL_MEMORY', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId: id, recordId: guard.recordId },
        },
        error,
      );
    }
  }

  async getWorkingMemorySnapshot(input: WorkingMemorySnapshotInput): Promise<WorkingMemorySnapshot> {
    try {
      if (input.scope === 'resource') {
        const tableName = getTableName({ indexName: TABLE_RESOURCES, schemaName: getSchemaName(this.#schema) });
        const row = await this.#db.client.oneOrNone<{ workingMemory: string | null; metadata: unknown }>(
          `SELECT "workingMemory", metadata FROM ${tableName} WHERE id = $1`,
          [input.resourceId],
        );
        return readWorkingMemorySnapshot(row?.workingMemory, parseMetadata(row?.metadata));
      }

      const tableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
      const row = await this.#db.client.oneOrNone<{ metadata: unknown }>(
        `SELECT metadata FROM ${tableName} WHERE id = $1 AND "resourceId" = $2`,
        [input.threadId, input.resourceId],
      );
      if (!row)
        throw new WorkingMemoryValidationError('Working-memory thread was not found in the requested resource.');
      const metadata = parseMetadata(row.metadata);
      return readWorkingMemorySnapshot(
        typeof metadata.workingMemory === 'string' ? metadata.workingMemory : null,
        metadata,
      );
    } catch (error) {
      if (error instanceof MastraError) throw error;
      if (error instanceof WorkingMemoryValidationError) throw error;
      const text = 'Failed to read PostgreSQL working memory';
      const failureCode = this.getSafeStorageFailureCode(error);
      const safeError = new MastraError(
        {
          id: createStorageErrorId('PG', 'GET_WORKING_MEMORY_SNAPSHOT', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          text,
          details: {
            scope: input.scope,
            ...(failureCode ? { failureCode } : {}),
          },
        },
        new Error(text),
      );
      this.logger?.error?.(safeError.toString());
      this.logger?.trackException(safeError);
      throw safeError;
    }
  }

  async applyWorkingMemoryUpdate(input: ApplyWorkingMemoryUpdateInput): Promise<WorkingMemorySnapshot> {
    try {
      return await this.#db.client.tx(async t => {
        await this.lockObservationalMemoryResource(t, input.resourceId);
        await this.lockWorkingMemoryTarget(
          t,
          input.scope,
          input.scope === 'resource' ? input.resourceId : input.threadId,
        );
        let guardedGeneration: { config: unknown } | undefined;
        if (input.observationalMemoryGuard) {
          if (input.source !== 'observer') {
            throw new WorkingMemoryValidationError('Only observer updates may carry an observational-memory guard.');
          }
          const guard = input.observationalMemoryGuard;
          if (guard.resourceId !== input.resourceId || (guard.threadId !== null && guard.threadId !== input.threadId)) {
            throw new WorkingMemoryValidationError(
              'Observational memory guard does not match the working-memory target.',
            );
          }
          guardedGeneration = await this.assertCurrentObservationalMemoryGeneration(t, guard, {
            lockRowForStamp: true,
          });
        }

        const now = new Date();
        const nowString = now.toISOString();
        if (input.scope === 'resource') {
          const tableName = getTableName({ indexName: TABLE_RESOURCES, schemaName: getSchemaName(this.#schema) });
          const row = await t.oneOrNone<{
            workingMemory: string | null;
            metadata: unknown;
            createdAt: Date | string;
            createdAtZ?: Date | string;
          }>(`SELECT "workingMemory", metadata, "createdAt", "createdAtZ" FROM ${tableName} WHERE id = $1 FOR UPDATE`, [
            input.resourceId,
          ]);
          const metadata = parseMetadata(row?.metadata);
          const current = readWorkingMemorySnapshot(row?.workingMemory, metadata);
          const next = applyWorkingMemorySnapshotUpdate(current, input, nowString);
          if (next === current) return current;
          const nextMetadata = writeWorkingMemorySnapshotMetadata(metadata, next);
          if (row) {
            await t.none(
              `UPDATE ${tableName}
               SET "workingMemory" = $1, metadata = $2, "updatedAt" = $3, "updatedAtZ" = $4
               WHERE id = $5`,
              [next.value, JSON.stringify(nextMetadata), nowString, nowString, input.resourceId],
            );
          } else {
            await t.none(
              `INSERT INTO ${tableName}
                 (id, "workingMemory", metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ")
               VALUES ($1, $2, $3, $4, $5, $6, $7)`,
              [input.resourceId, next.value, JSON.stringify(nextMetadata), nowString, nowString, nowString, nowString],
            );
          }
          if (input.observationalMemoryGuard && guardedGeneration) {
            await this.markObservationalMemoryManagingWorkingMemory(
              t,
              input.observationalMemoryGuard,
              'resource',
              guardedGeneration,
            );
          }
          return next;
        }

        const tableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
        const row = await t.oneOrNone<{ metadata: unknown }>(
          `SELECT metadata FROM ${tableName} WHERE id = $1 AND "resourceId" = $2 FOR UPDATE`,
          [input.threadId, input.resourceId],
        );
        if (!row)
          throw new WorkingMemoryValidationError('Working-memory thread was not found in the requested resource.');
        const metadata = parseMetadata(row.metadata);
        const current = readWorkingMemorySnapshot(
          typeof metadata.workingMemory === 'string' ? metadata.workingMemory : null,
          metadata,
        );
        const next = applyWorkingMemorySnapshotUpdate(current, input, nowString);
        if (next === current) return current;
        const nextMetadata = writeWorkingMemorySnapshotMetadata(metadata, next);
        if (next.value === null) delete nextMetadata.workingMemory;
        else nextMetadata.workingMemory = next.value;
        await t.none(
          `UPDATE ${tableName} SET metadata = $1, "updatedAt" = $2, "updatedAtZ" = $3
           WHERE id = $4 AND "resourceId" = $5`,
          [JSON.stringify(nextMetadata), nowString, nowString, input.threadId, input.resourceId],
        );
        if (input.observationalMemoryGuard && guardedGeneration) {
          await this.markObservationalMemoryManagingWorkingMemory(
            t,
            input.observationalMemoryGuard,
            'thread',
            guardedGeneration,
          );
        }
        return next;
      });
    } catch (error) {
      if (error instanceof WorkingMemoryRevisionConflictError) throw error;
      if (error instanceof WorkingMemoryValidationError || error instanceof ObservationalMemoryGenerationConflictError)
        throw error;
      const text = 'Failed to update PostgreSQL working memory';
      const failureCode = this.getSafeStorageFailureCode(error);
      const safeError = new MastraError(
        {
          id: createStorageErrorId('PG', 'APPLY_WORKING_MEMORY_UPDATE', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          text,
          details: {
            scope: input.scope,
            source: input.source,
            ...(failureCode ? { failureCode } : {}),
          },
        },
        new Error(text),
      );
      this.logger?.error?.(safeError.toString());
      this.logger?.trackException(safeError);
      throw safeError;
    }
  }

  async mutateThreadWithWorkingMemory(
    input: StorageMutateThreadWithWorkingMemoryInput,
  ): Promise<StorageMutateThreadWithWorkingMemoryOutput> {
    const threadId = input.mutation.type === 'save' ? input.mutation.thread.id : input.mutation.id;
    const threadTableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const resolvedFence = snapshotRunFence(resolveRunFence(this, undefined));

    try {
      return await this.#db.client.tx(async t => {
        if (resolvedFence) {
          await assertRunFence(t, this.#runFencesTable(), resolvedFence, 'mutateThreadWithWorkingMemory');
        }
        if (input.mutation.type === 'save' || input.observationalMemorySourceWriteGuard) {
          await this.lockThreadLifecycles(t, [threadId]);
        }
        if (input.observationalMemorySourceWriteGuard) {
          // Source-derived thread writes share the same lock order as the
          // observer working-memory update path: lifecycle -> OM resource ->
          // working-memory target. Holding the resource lock after the
          // working-memory row can deadlock against applyWorkingMemoryUpdate.
          await this.lockObservationalMemoryResource(t, input.observationalMemorySourceWriteGuard.resourceId);
        } else if (input.workingMemory.type === 'observer-update') {
          await this.lockObservationalMemoryResource(t, input.workingMemory.resourceId);
        }
        await this.lockWorkingMemoryTarget(t, 'thread', threadId);

        const currentThread = await t.oneOrNone<
          StorageThreadType & { createdAtZ?: Date | string; updatedAtZ?: Date | string }
        >(`SELECT * FROM ${threadTableName} WHERE id = $1 FOR UPDATE`, [threadId]);
        if (input.mutation.type === 'update' && !currentThread) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'UPDATE_THREAD', 'FAILED'),
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.USER,
            text: `Thread ${threadId} not found`,
            details: { threadId, title: input.mutation.title ?? null },
          });
        }

        const currentMetadata = currentThread ? parseMetadata(currentThread.metadata) : undefined;
        if (input.mutation.type === 'save' && input.ifNotExists && currentThread) {
          if (input.creationReceipt) {
            input.creationReceipt.created = false;
            input.creationReceipt.status = 'existing';
          }
          return {
            thread: {
              id: currentThread.id,
              resourceId: currentThread.resourceId,
              title: currentThread.title,
              metadata: currentMetadata,
              createdAt: new Date(currentThread.createdAtZ || currentThread.createdAt),
              updatedAt: new Date(currentThread.updatedAtZ || currentThread.updatedAt),
            },
          };
        }
        const proposedMetadata =
          input.mutation.type === 'save' ? input.mutation.thread.metadata : input.mutation.metadata;
        assertThreadWorkingMemoryRemoved(proposedMetadata);
        const resourceId =
          input.mutation.type === 'save' ? input.mutation.thread.resourceId : currentThread!.resourceId;
        if (input.observationalMemorySourceWriteGuard) {
          this.assertObservationalMemorySourceWriteTarget(
            input.observationalMemorySourceWriteGuard,
            threadId,
            resourceId,
          );
          if (currentThread && currentThread.resourceId !== input.observationalMemorySourceWriteGuard.resourceId) {
            throw new ObservationalMemorySourceWriteConflictError(
              'The guarded thread owner changed before the source write could be committed.',
            );
          }
          await this.assertObservationalMemorySourceRecordExists(t, input.observationalMemorySourceWriteGuard);
        }
        if (input.mutation.type === 'save' && currentThread) {
          assertGovernedThreadResourceUnchanged({
            currentResourceId: currentThread.resourceId,
            currentMetadata,
            proposedResourceId: resourceId,
          });
        }
        if (input.workingMemory.type === 'observer-update' && input.workingMemory.resourceId !== resourceId) {
          throw new WorkingMemoryValidationError('Working-memory update does not match the mutated thread resource.');
        }

        let workingMemory: WorkingMemorySnapshot | undefined;
        let currentWorkingMemory: WorkingMemorySnapshot | undefined;
        if (input.workingMemory.type === 'require-ungoverned') {
          assertThreadWorkingMemoryIsUngoverned(currentMetadata);
        } else {
          const currentValue =
            typeof currentMetadata?.workingMemory === 'string' ? currentMetadata.workingMemory : null;
          currentWorkingMemory = readWorkingMemorySnapshot(currentValue, currentMetadata);
          workingMemory = applyWorkingMemorySnapshotUpdate(
            currentWorkingMemory,
            {
              value: input.workingMemory.value,
              expectedRevision: input.workingMemory.expectedRevision,
              source: 'observer',
              ...(input.workingMemory.maxDataBytes === undefined
                ? {}
                : { maxDataBytes: input.workingMemory.maxDataBytes }),
            },
            new Date().toISOString(),
          );
        }

        const baseMetadata =
          input.mutation.type === 'save'
            ? preserveWorkingMemorySnapshotControls(currentMetadata, input.mutation.thread.metadata ?? {})
            : input.mutation.metadata === undefined
              ? (currentMetadata ?? {})
              : mergeThreadMetadataPreservingWorkingMemory(currentMetadata ?? {}, input.mutation.metadata);
        let metadata: Record<string, unknown>;
        if (input.workingMemory.type === 'require-ungoverned') {
          metadata = stripThreadWorkingMemoryMetadata(baseMetadata) ?? {};
        } else {
          metadata =
            workingMemory !== currentWorkingMemory || hasWorkingMemorySnapshotControls(currentMetadata)
              ? writeWorkingMemorySnapshotMetadata(baseMetadata, workingMemory!)
              : { ...baseMetadata };
          if (workingMemory!.value === null) delete metadata.workingMemory;
          else metadata.workingMemory = workingMemory!.value;
        }

        let row: StorageThreadType & { createdAtZ?: Date | string; updatedAtZ?: Date | string };
        let insertedNewRow = false;
        if (input.mutation.type === 'save') {
          const createdAt = toUtcISOString(input.mutation.thread.createdAt);
          const updatedAt = toUtcISOString(input.mutation.thread.updatedAt);
          if (input.ifNotExists) {
            const inserted = await t.oneOrNone<
              StorageThreadType & { createdAtZ?: Date | string; updatedAtZ?: Date | string }
            >(
              `INSERT INTO ${threadTableName}
                 (id, "resourceId", title, metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ")
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
               ON CONFLICT (id) DO NOTHING
               RETURNING *`,
              [
                threadId,
                resourceId,
                input.mutation.thread.title,
                JSON.stringify(metadata),
                createdAt,
                createdAt,
                updatedAt,
                updatedAt,
              ],
            );
            if (inserted) {
              insertedNewRow = true;
              row = inserted;
            } else {
              row = await t.one(`SELECT * FROM ${threadTableName} WHERE id = $1`, [threadId]);
              if (input.creationReceipt) {
                input.creationReceipt.created = false;
                input.creationReceipt.status = 'existing';
              }
              return {
                thread: {
                  id: row.id,
                  resourceId: row.resourceId,
                  title: row.title,
                  metadata: parseMetadata(row.metadata),
                  createdAt: new Date(row.createdAtZ || row.createdAt),
                  updatedAt: new Date(row.updatedAtZ || row.updatedAt),
                },
              };
            }
          } else {
            insertedNewRow = !currentThread;
            row = await t.one(
              `INSERT INTO ${threadTableName}
                 (id, "resourceId", title, metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ")
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
               ON CONFLICT (id) DO UPDATE SET
                 "resourceId" = EXCLUDED."resourceId",
                 title = EXCLUDED.title,
                 metadata = EXCLUDED.metadata,
                 "createdAt" = EXCLUDED."createdAt",
                 "createdAtZ" = EXCLUDED."createdAtZ",
                 "updatedAt" = EXCLUDED."updatedAt",
                 "updatedAtZ" = EXCLUDED."updatedAtZ"
               RETURNING *`,
              [
                threadId,
                resourceId,
                input.mutation.thread.title,
                JSON.stringify(metadata),
                createdAt,
                createdAt,
                updatedAt,
                updatedAt,
              ],
            );
          }
          if (input.creationReceipt) {
            input.creationReceipt.created = insertedNewRow;
            input.creationReceipt.status = insertedNewRow ? 'created' : 'existing';
          }
        } else {
          const now = toUtcISOString(new Date());
          row = await t.one(
            `UPDATE ${threadTableName}
             SET title = COALESCE($1, title), metadata = $2, "updatedAt" = $3, "updatedAtZ" = $4
             WHERE id = $5
             RETURNING *`,
            [input.mutation.title ?? null, JSON.stringify(metadata), now, now, threadId],
          );
        }

        return {
          thread: {
            id: row.id,
            resourceId: row.resourceId,
            title: row.title,
            metadata: parseMetadata(row.metadata),
            createdAt: new Date(row.createdAtZ || row.createdAt),
            updatedAt: new Date(row.updatedAtZ || row.updatedAt),
          },
          ...(workingMemory === undefined ? {} : { workingMemory }),
        };
      });
    } catch (error) {
      if (
        error instanceof MastraError ||
        error instanceof WorkingMemoryRevisionConflictError ||
        error instanceof WorkingMemoryValidationError ||
        error instanceof ObservationalMemorySourceWriteConflictError
      ) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'MUTATE_THREAD_WITH_WORKING_MEMORY', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId },
        },
        error,
      );
    }
  }

  async prepareThreadToResourceWorkingMemoryTransition({
    threadId,
    resourceId,
  }: {
    threadId: string;
    resourceId: string;
  }): Promise<StorageThreadToResourceWorkingMemoryTransitionPreparation> {
    const threadTableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const resourceTableName = getTableName({ indexName: TABLE_RESOURCES, schemaName: getSchemaName(this.#schema) });
    try {
      const row = await this.#db.client.one<{
        sourceResourceId: string | null;
        sourceMetadata: unknown;
        destinationWorkingMemory: string | null;
        destinationMetadata: unknown;
      }>(
        `SELECT
           source."resourceId" AS "sourceResourceId",
           source.metadata AS "sourceMetadata",
           destination."workingMemory" AS "destinationWorkingMemory",
           destination.metadata AS "destinationMetadata"
         FROM (VALUES (1)) AS seed(marker)
         LEFT JOIN ${threadTableName} AS source ON source.id = $1
         LEFT JOIN ${resourceTableName} AS destination ON destination.id = $2`,
        [threadId, resourceId],
      );
      if (row.sourceResourceId !== null && row.sourceResourceId !== resourceId) {
        throw new WorkingMemoryValidationError('Working-memory thread does not belong to the requested resource.');
      }
      const sourceMetadata = parseMetadata(row.sourceMetadata);
      const sourceValue = typeof sourceMetadata.workingMemory === 'string' ? sourceMetadata.workingMemory : null;
      const destinationMetadata = parseMetadata(row.destinationMetadata);
      return {
        threadId,
        resourceId,
        sourceThread: {
          snapshot: readWorkingMemorySnapshot(sourceValue, sourceMetadata),
          workingMemoryIncarnation: readWorkingMemoryIncarnation(sourceMetadata),
        },
        destinationResource: {
          snapshot: readWorkingMemorySnapshot(row.destinationWorkingMemory, destinationMetadata),
          workingMemoryIncarnation: readWorkingMemoryIncarnation(destinationMetadata),
        },
      };
    } catch (error) {
      if (error instanceof MastraError || error instanceof WorkingMemoryValidationError) throw error;
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'PREPARE_THREAD_TO_RESOURCE_WORKING_MEMORY_TRANSITION', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId, resourceId },
        },
        error,
      );
    }
  }

  async transitionThreadToResourceWorkingMemory(
    input: StorageTransitionThreadToResourceWorkingMemoryInput,
  ): Promise<StorageTransitionThreadToResourceWorkingMemoryOutput> {
    const threadId = input.mutation.type === 'save' ? input.mutation.thread.id : input.mutation.id;
    const resourceId = input.mutation.type === 'save' ? input.mutation.thread.resourceId : input.mutation.resourceId;
    const proposedMetadata = input.mutation.type === 'save' ? input.mutation.thread.metadata : input.mutation.metadata;
    assertThreadWorkingMemoryRemoved(proposedMetadata);
    if (input.preparation.threadId !== threadId || input.preparation.resourceId !== resourceId) {
      throw new WorkingMemoryValidationError('Working-memory transition preparation does not match its coordinates.');
    }
    const threadTableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const resourceTableName = getTableName({ indexName: TABLE_RESOURCES, schemaName: getSchemaName(this.#schema) });
    const resolvedFence = snapshotRunFence(resolveRunFence(this, undefined));

    try {
      return await this.#db.client.tx(async t => {
        if (resolvedFence) {
          await assertRunFence(t, this.#runFencesTable(), resolvedFence, 'transitionThreadToResourceWorkingMemory');
        }
        if (input.mutation.type === 'save' || input.observationalMemorySourceWriteGuard) {
          await this.lockThreadLifecycles(t, [threadId]);
        }
        await this.lockObservationalMemoryResource(t, resourceId);
        await this.lockWorkingMemoryTarget(t, 'resource', resourceId);
        await this.lockWorkingMemoryTarget(t, 'thread', threadId);
        if (input.observationalMemorySourceWriteGuard) {
          this.assertObservationalMemorySourceWriteTarget(
            input.observationalMemorySourceWriteGuard,
            threadId,
            resourceId,
          );
          await this.assertObservationalMemorySourceRecordExists(t, input.observationalMemorySourceWriteGuard);
        }

        const currentThread = await t.oneOrNone<
          StorageThreadType & { createdAtZ?: Date | string; updatedAtZ?: Date | string }
        >(`SELECT * FROM ${threadTableName} WHERE id = $1 FOR UPDATE`, [threadId]);
        if (input.mutation.type === 'update' && !currentThread) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'UPDATE_THREAD', 'FAILED'),
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.USER,
            text: `Thread ${threadId} not found`,
            details: { threadId, title: input.mutation.title ?? null },
          });
        }
        if (input.mutation.type === 'save' && input.ifNotExists && currentThread) {
          if (input.creationReceipt) {
            input.creationReceipt.created = false;
            input.creationReceipt.status = 'existing';
          }
          return {
            thread: {
              id: currentThread.id,
              resourceId: currentThread.resourceId,
              title: currentThread.title,
              metadata: parseMetadata(currentThread.metadata),
              createdAt: new Date(currentThread.createdAtZ || currentThread.createdAt),
              updatedAt: new Date(currentThread.updatedAtZ || currentThread.updatedAt),
            },
            workingMemory: structuredClone(input.preparation.destinationResource.snapshot),
          };
        }
        if (currentThread && currentThread.resourceId !== resourceId) {
          throw new WorkingMemoryValidationError('Working-memory thread does not belong to the requested resource.');
        }
        const currentThreadMetadata = parseMetadata(currentThread?.metadata);
        const currentThreadValue =
          typeof currentThreadMetadata.workingMemory === 'string' ? currentThreadMetadata.workingMemory : null;
        const currentThreadSnapshot = readWorkingMemorySnapshot(currentThreadValue, currentThreadMetadata);
        assertWorkingMemoryTransitionParticipant(
          currentThreadSnapshot,
          readWorkingMemoryIncarnation(currentThreadMetadata),
          input.preparation.sourceThread,
        );

        const currentResource = await t.oneOrNone<{
          workingMemory: string | null;
          metadata: unknown;
          createdAt: Date | string;
          createdAtZ?: Date | string;
        }>(
          `SELECT "workingMemory", metadata, "createdAt", "createdAtZ"
           FROM ${resourceTableName} WHERE id = $1 FOR UPDATE`,
          [resourceId],
        );
        const currentMetadata = parseMetadata(currentResource?.metadata);
        const current = readWorkingMemorySnapshot(currentResource?.workingMemory, currentMetadata);
        assertWorkingMemoryTransitionParticipant(
          current,
          readWorkingMemoryIncarnation(currentMetadata),
          input.preparation.destinationResource,
        );
        let preInsertedThread:
          | (StorageThreadType & { createdAtZ?: Date | string; updatedAtZ?: Date | string })
          | undefined;
        if (input.mutation.type === 'save' && input.ifNotExists) {
          const createdAt = toUtcISOString(input.mutation.thread.createdAt);
          const updatedAt = toUtcISOString(input.mutation.thread.updatedAt);
          const inserted = await t.oneOrNone<
            StorageThreadType & { createdAtZ?: Date | string; updatedAtZ?: Date | string }
          >(
            `INSERT INTO ${threadTableName}
               (id, "resourceId", title, metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ")
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             ON CONFLICT (id) DO NOTHING
             RETURNING *`,
            [
              threadId,
              resourceId,
              input.mutation.thread.title,
              JSON.stringify(input.mutation.thread.metadata ?? {}),
              createdAt,
              createdAt,
              updatedAt,
              updatedAt,
            ],
          );
          if (!inserted) {
            const existingRow = await t.one<
              StorageThreadType & { createdAtZ?: Date | string; updatedAtZ?: Date | string }
            >(`SELECT * FROM ${threadTableName} WHERE id = $1`, [threadId]);
            if (input.creationReceipt) {
              input.creationReceipt.created = false;
              input.creationReceipt.status = 'existing';
            }
            return {
              thread: {
                id: existingRow.id,
                resourceId: existingRow.resourceId,
                title: existingRow.title,
                metadata: parseMetadata(existingRow.metadata),
                createdAt: new Date(existingRow.createdAtZ || existingRow.createdAt),
                updatedAt: new Date(existingRow.updatedAtZ || existingRow.updatedAt),
              },
              workingMemory: structuredClone(input.preparation.destinationResource.snapshot),
            };
          }
          preInsertedThread = inserted;
        }

        const now = new Date();
        const nowString = now.toISOString();
        const next = applyWorkingMemorySnapshotUpdate(
          current,
          {
            value: input.value,
            expectedRevision: input.preparation.destinationResource.snapshot.revision,
            source: 'observer',
            ...(input.maxDataBytes === undefined ? {} : { maxDataBytes: input.maxDataBytes }),
          },
          nowString,
        );
        const nextMetadata = writeWorkingMemorySnapshotMetadata(currentMetadata, next);
        if (currentResource) {
          await t.none(
            `UPDATE ${resourceTableName}
             SET "workingMemory" = $1, metadata = $2, "updatedAt" = $3, "updatedAtZ" = $4
             WHERE id = $5`,
            [next.value, JSON.stringify(nextMetadata), nowString, nowString, resourceId],
          );
        } else {
          await t.none(
            `INSERT INTO ${resourceTableName}
               (id, "workingMemory", metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ")
             VALUES ($1, $2, $3, $4, $5, $6, $7)`,
            [resourceId, next.value, JSON.stringify(nextMetadata), nowString, nowString, nowString, nowString],
          );
        }

        let thread: StorageThreadType & { createdAtZ?: Date | string; updatedAtZ?: Date | string };
        if (preInsertedThread) {
          thread = preInsertedThread;
          if (input.creationReceipt) {
            input.creationReceipt.created = true;
            input.creationReceipt.status = 'created';
          }
        } else if (input.mutation.type === 'save') {
          const createdAt = toUtcISOString(input.mutation.thread.createdAt);
          const updatedAt = toUtcISOString(input.mutation.thread.updatedAt);
          thread = await t.one(
            `INSERT INTO ${threadTableName}
               (id, "resourceId", title, metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ")
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             ON CONFLICT (id) DO UPDATE SET
               "resourceId" = EXCLUDED."resourceId",
               title = EXCLUDED.title,
               metadata = EXCLUDED.metadata,
               "createdAt" = EXCLUDED."createdAt",
               "createdAtZ" = EXCLUDED."createdAtZ",
               "updatedAt" = EXCLUDED."updatedAt",
               "updatedAtZ" = EXCLUDED."updatedAtZ"
             RETURNING *`,
            [
              threadId,
              resourceId,
              input.mutation.thread.title,
              JSON.stringify(input.mutation.thread.metadata ?? {}),
              createdAt,
              createdAt,
              updatedAt,
              updatedAt,
            ],
          );
          if (input.creationReceipt) {
            input.creationReceipt.created = !currentThread;
            input.creationReceipt.status = !currentThread ? 'created' : 'existing';
          }
        } else {
          const metadata =
            mergeThreadMetadataForWorkingMemoryTransition(
              parseMetadata(currentThread!.metadata),
              input.mutation.metadata,
            ) ?? {};
          const updatedAt = toUtcISOString(new Date());
          thread = await t.one(
            `UPDATE ${threadTableName}
             SET title = COALESCE($1, title), metadata = $2, "updatedAt" = $3, "updatedAtZ" = $4
             WHERE id = $5
             RETURNING *`,
            [input.mutation.title ?? null, JSON.stringify(metadata), updatedAt, updatedAt, threadId],
          );
        }
        return {
          thread: {
            id: thread.id,
            resourceId: thread.resourceId,
            title: thread.title,
            metadata: parseMetadata(thread.metadata),
            createdAt: new Date(thread.createdAtZ || thread.createdAt),
            updatedAt: new Date(thread.updatedAtZ || thread.updatedAt),
          },
          workingMemory: next,
        };
      });
    } catch (error) {
      if (
        error instanceof MastraError ||
        error instanceof WorkingMemoryRevisionConflictError ||
        error instanceof WorkingMemoryValidationError ||
        error instanceof ObservationalMemorySourceWriteConflictError
      ) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'TRANSITION_THREAD_TO_RESOURCE_WORKING_MEMORY', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId, resourceId },
        },
        error,
      );
    }
  }

  async deleteResource({
    resourceId,
    observationalMemoryRecordIds,
  }: {
    resourceId: string;
    observationalMemoryRecordIds?: string[];
  }): Promise<void> {
    try {
      const tableName = getTableName({ indexName: TABLE_RESOURCES, schemaName: getSchemaName(this.#schema) });
      let committedRecordIds: string[] = [];
      await this.#db.client.tx(async t => {
        await this.lockObservationalMemoryResource(t, resourceId);
        await t.none(`DELETE FROM ${tableName} WHERE id = $1`, [resourceId]);

        // Resource erasure must not orphan the resource-scoped observational
        // memory record. Thread-scoped rows stay with their threads (which
        // deleteResource deliberately preserves) — only the threadId-less
        // resource record goes.
        const schemaName = this.#schema || 'public';
        const omTableExists = await t.oneOrNone<{ tablename: string }>(
          `SELECT tablename FROM pg_tables WHERE schemaname = $1 AND tablename = $2`,
          [schemaName, OM_TABLE],
        );
        if (omTableExists !== null) {
          const omTableName = getTableName({
            indexName: OM_TABLE,
            schemaName: getSchemaName(this.#schema),
          });
          const erasedRows = await t.manyOrNone<{ id: string }>(
            `DELETE FROM ${omTableName} WHERE "resourceId" = $1 AND "threadId" IS NULL RETURNING id`,
            [resourceId],
          );
          committedRecordIds = erasedRows.map(row => row.id);
        }
      });
      observationalMemoryRecordIds?.push(...committedRecordIds);
    } catch (rawError) {
      const text = 'Failed to delete PostgreSQL memory resource';
      const failureCode = this.getSafeStorageFailureCode(rawError);
      const error = new MastraError(
        {
          id: createStorageErrorId('PG', 'DELETE_RESOURCE', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          text,
          details: { operation: 'delete-resource', ...(failureCode && { failureCode }) },
        },
        // Keep the cause sanitized: retaining the driver error could serialize query or connection details.
        new Error(text),
      );
      this.logger?.error?.(error.toString());
      this.logger?.trackException(error);
      throw error;
    }
  }

  async copyThread(args: StorageCloneThreadInput): Promise<StorageCopyThreadOutput> {
    const { sourceThreadId, newThreadId: providedThreadId, resourceId, title, metadata, options } = args;

    // Use provided ID or generate a new one
    const newThreadId = providedThreadId || crypto.randomUUID();
    assertNotQueueThreadId(newThreadId, 'copyThread');

    const threadTableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const messageTableName = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });

    try {
      return await this.#db.client.tx(async t => {
        const lifecycleThreadIds = [...new Set([sourceThreadId, newThreadId])].sort();
        await this.lockThreadLifecycles(t, lifecycleThreadIds);
        type CloneThreadRow = StorageThreadType & {
          createdAtZ?: Date | string;
          updatedAtZ?: Date | string;
        };
        const lockedThreadRows = new Map<string, CloneThreadRow>();
        for (const threadId of lifecycleThreadIds) {
          const row = await t.oneOrNone<CloneThreadRow>(`SELECT * FROM ${threadTableName} WHERE id = $1 FOR UPDATE`, [
            threadId,
          ]);
          if (row) lockedThreadRows.set(threadId, row);
        }
        const sourceRow = lockedThreadRows.get(sourceThreadId);
        if (!sourceRow) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'CLONE_THREAD', 'SOURCE_NOT_FOUND'),
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.USER,
            text: `Source thread with id ${sourceThreadId} not found`,
            details: { sourceThreadId },
          });
        }
        if (lockedThreadRows.has(newThreadId)) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'CLONE_THREAD', 'THREAD_EXISTS'),
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.USER,
            text: `Thread with id ${newThreadId} already exists`,
            details: { newThreadId },
          });
        }
        const sourceThread: StorageThreadType = {
          id: sourceRow.id,
          resourceId: sourceRow.resourceId,
          title: sourceRow.title,
          metadata: parseMetadata(sourceRow.metadata),
          createdAt: new Date(sourceRow.createdAtZ || sourceRow.createdAt),
          updatedAt: new Date(sourceRow.updatedAtZ || sourceRow.updatedAt),
        };
        const sourceResourceId = sourceThread.resourceId;

        // Build message query with filters. Only ids (and createdAt for ordering / clone
        // metadata) are read here — content is copied inside the database via
        // INSERT … SELECT and never returned to the JS heap.
        let messageQuery = `SELECT id, "createdAt"
                            FROM ${messageTableName} WHERE thread_id = $1`;
        const messageParams: any[] = [sourceThreadId];
        let paramIndex = 2;

        // Apply date filters
        if (options?.messageFilter?.startDate) {
          messageQuery += ` AND COALESCE("createdAtZ", "createdAt") >= $${paramIndex++}`;
          messageParams.push(options.messageFilter.startDate);
        }
        if (options?.messageFilter?.endDate) {
          messageQuery += ` AND COALESCE("createdAtZ", "createdAt") <= $${paramIndex++}`;
          messageParams.push(options.messageFilter.endDate);
        }

        // Apply message ID filter
        if (options?.messageFilter?.messageIds && options.messageFilter.messageIds.length > 0) {
          messageQuery += ` AND id IN (${options.messageFilter.messageIds.map(() => `$${paramIndex++}`).join(', ')})`;
          messageParams.push(...options.messageFilter.messageIds);
        }

        messageQuery += ` ORDER BY "createdAt" ASC`;

        // Apply message limit (from most recent, so we need to reverse order for limit then sort back)
        if (options?.messageLimit && options.messageLimit > 0) {
          // Get messages ordered DESC to get most recent, limited, then we'll reverse
          const limitQuery = `SELECT * FROM (${messageQuery.replace('ORDER BY "createdAt" ASC', 'ORDER BY "createdAt" DESC')} LIMIT $${paramIndex}) AS limited ORDER BY "createdAt" ASC`;
          messageParams.push(options.messageLimit);
          messageQuery = limitQuery;
        }

        const sourceMessages = await t.manyOrNone<Pick<MessageRowFromDB, 'id' | 'createdAt'>>(
          messageQuery,
          messageParams,
        );

        const now = new Date();
        const nowStr = toUtcISOString(now);

        // Determine the last message ID for clone metadata
        const lastMessageId = sourceMessages.length > 0 ? sourceMessages[sourceMessages.length - 1]!.id : undefined;

        // Create clone metadata
        const cloneMetadata: ThreadCloneMetadata = {
          sourceThreadId,
          clonedAt: now,
          ...(lastMessageId && { lastMessageId }),
        };

        // Create the new thread
        const proposedMetadata = {
          ...metadata,
          clone: cloneMetadata,
        };
        const newThread: StorageThreadType = {
          id: newThreadId,
          resourceId: resourceId || sourceResourceId,
          title: title || (sourceThread.title ? `Clone of ${sourceThread.title}` : ''),
          metadata: reincarnateWorkingMemorySnapshotMetadata(proposedMetadata),
          createdAt: now,
          updatedAt: now,
        };

        // Insert the new thread
        await t.none(
          `INSERT INTO ${threadTableName} (
            id,
            "resourceId",
            title,
            metadata,
            "createdAt",
            "createdAtZ",
            "updatedAt",
            "updatedAtZ"
          ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
          [
            newThread.id,
            newThread.resourceId,
            newThread.title,
            newThread.metadata ? toPgJson(newThread.metadata) : null,
            nowStr,
            nowStr,
            nowStr,
            nowStr,
          ],
        );

        // Copy messages under new IDs. content/role/type are read from the source row
        // within SQL and never materialized in the JS heap.
        const messageIdMap: Record<string, string> = {};
        const targetResourceId = resourceId || sourceResourceId;

        for (const sourceMsg of sourceMessages) {
          const newMessageId = crypto.randomUUID();
          messageIdMap[sourceMsg.id] = newMessageId;

          const insertResult = await t.query(
            `INSERT INTO ${messageTableName} (id, thread_id, content, "createdAt", "createdAtZ", role, type, "resourceId")
             SELECT $1, $2, content, "createdAt", "createdAtZ", role, type, $3
             FROM ${messageTableName} WHERE id = $4 AND thread_id = $5`,
            [newMessageId, newThreadId, targetResourceId, sourceMsg.id, sourceThreadId],
          );
          if (insertResult.rowCount !== 1) {
            throw new Error(
              `Failed to copy message ${sourceMsg.id}: expected 1 row copied but got ${insertResult.rowCount}`,
            );
          }
        }

        const generation = await t.one<{ storageGeneration: string }>(
          `SELECT xmin::text AS "storageGeneration" FROM ${threadTableName} WHERE id = $1`,
          [newThreadId],
        );
        return {
          thread: newThread,
          messageIdMap,
          sourceResourceId,
          rollbackReceipt: {
            threadId: newThreadId,
            storageGeneration: generation.storageGeneration,
            clonedMessageIds: Object.values(messageIdMap),
          },
        };
      });
    } catch (error) {
      if (error instanceof MastraError) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'CLONE_THREAD', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { sourceThreadId, newThreadId },
        },
        error,
      );
    }
  }

  async rollbackThreadClone(input: StorageRollbackThreadCloneInput): Promise<StorageRollbackThreadCloneResult> {
    const threadTableName = getTableName({ indexName: TABLE_THREADS, schemaName: getSchemaName(this.#schema) });
    const messageTableName = getTableName({ indexName: TABLE_MESSAGES, schemaName: getSchemaName(this.#schema) });
    const omTableName = getTableName({ indexName: OM_TABLE, schemaName: getSchemaName(this.#schema) });
    try {
      return await this.#db.client.tx(async t => {
        const { thread: receipt, observationalMemory, unverifiedObservationalMemoryRecordId } = input;
        await this.lockThreadLifecycles(t, [receipt.threadId]);
        const threadSnapshot = await t.oneOrNone<{ resourceId: string }>(
          `SELECT "resourceId" FROM ${threadTableName} WHERE id = $1`,
          [receipt.threadId],
        );
        if (!threadSnapshot) return { status: 'conflict', reason: 'thread' };

        // OM advisory locks must be acquired before either the thread row or
        // its messages. delete/retraction paths take the same order, so neither
        // side can hold a row the other needs while waiting on the OM lock.
        //
        // This lock is also the only cycle breaker against a guarded observer
        // write: rollback locks the thread row and then OM rows, while the
        // observer locks the OM row of a not-managed record and then the
        // thread row (see assertCurrentObservationalMemoryGeneration). Any
        // transaction that locks a thread or resource row and then an OM row
        // must hold the OM-resource advisory lock for that row's resource
        // first; dropping it here deadlocks (40P01) against that observer.
        await this.lockObservationalMemoryResources(t, [threadSnapshot.resourceId, observationalMemory?.resourceId]);
        const thread = await t.oneOrNone<{ resourceId: string; storageGeneration: string }>(
          `SELECT "resourceId", xmin::text AS "storageGeneration"
           FROM ${threadTableName} WHERE id = $1 FOR UPDATE`,
          [receipt.threadId],
        );
        if (!thread || thread.storageGeneration !== receipt.storageGeneration) {
          return { status: 'conflict', reason: 'thread' };
        }

        const currentMessages = await t.manyOrNone<{ id: string }>(
          `SELECT id FROM ${messageTableName} WHERE thread_id = $1 ORDER BY id COLLATE "C" FOR UPDATE`,
          [receipt.threadId],
        );
        if (
          !hasSameUniqueStrings(
            receipt.clonedMessageIds,
            currentMessages.map(message => message.id),
          )
        ) {
          return { status: 'conflict', reason: 'messages' };
        }

        if (
          observationalMemory &&
          unverifiedObservationalMemoryRecordId &&
          observationalMemory.recordId !== unverifiedObservationalMemoryRecordId
        ) {
          return { status: 'conflict', reason: 'observational_memory' };
        }
        const schemaName = this.#schema || 'public';
        const omTableExists =
          (await t.oneOrNone<{ tablename: string }>(
            `SELECT tablename FROM pg_tables WHERE schemaname = $1 AND tablename = $2`,
            [schemaName, OM_TABLE],
          )) !== null;

        if (observationalMemory) {
          if (omTableExists) {
            const coordinateRows = await t.manyOrNone<{ id: string; storageGeneration: string }>(
              `SELECT id, xmin::text AS "storageGeneration"
               FROM ${omTableName} WHERE "lookupKey" = $1 ORDER BY ${OM_LOCK_ORDER} FOR UPDATE`,
              [this.getOMKey(observationalMemory.threadId, observationalMemory.resourceId)],
            );
            if (
              !hasSameUniqueStrings(
                [...observationalMemory.priorRecordIds, observationalMemory.recordId],
                coordinateRows.map(row => row.id),
              ) ||
              coordinateRows.find(row => row.id === observationalMemory.recordId)?.storageGeneration !==
                observationalMemory.storageGeneration
            ) {
              return { status: 'conflict', reason: 'observational_memory' };
            }
          }
        } else if (omTableExists) {
          if (unverifiedObservationalMemoryRecordId) {
            const unverified = await t.oneOrNone<{ id: string }>(
              `SELECT id FROM ${omTableName} WHERE id = $1 FOR UPDATE`,
              [unverifiedObservationalMemoryRecordId],
            );
            if (unverified) return { status: 'conflict', reason: 'observational_memory' };
          }
          const threadScopedRecords = await t.manyOrNone<{ id: string }>(
            `SELECT id FROM ${omTableName} WHERE "threadId" = $1 ORDER BY "lookupKey" ASC, ${OM_LOCK_ORDER} FOR UPDATE`,
            [receipt.threadId],
          );
          if (threadScopedRecords.length > 0) return { status: 'conflict', reason: 'observational_memory' };
        }

        if (observationalMemory && omTableExists) {
          const deleted = await t.oneOrNone<{ id: string }>(
            `DELETE FROM ${omTableName}
             WHERE id = $1 AND xmin::text = $2
             RETURNING id`,
            [observationalMemory.recordId, observationalMemory.storageGeneration],
          );
          if (!deleted) return { status: 'conflict', reason: 'observational_memory' };
        }
        await t.none(`DELETE FROM ${messageTableName} WHERE thread_id = $1`, [receipt.threadId]);
        const deletedThread = await t.oneOrNone<{ id: string }>(
          `DELETE FROM ${threadTableName}
           WHERE id = $1 AND xmin::text = $2
           RETURNING id`,
          [receipt.threadId, receipt.storageGeneration],
        );
        if (!deletedThread) throw new ThreadCloneRollbackConflictError('thread');
        return { status: 'rolled_back' };
      });
    } catch (error) {
      if (error instanceof ThreadCloneRollbackConflictError) {
        return { status: 'conflict', reason: error.reason };
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'ROLLBACK_THREAD_CLONE', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId: input.thread.threadId },
        },
        error,
      );
    }
  }

  // ============================================
  // Observational Memory Methods
  // ============================================

  private getOMKey(threadId: string | null, resourceId: string): string {
    return threadId ? `thread:${threadId}` : `resource:${resourceId}`;
  }

  private async lockThreadCloneLifecycle(t: TxClient, threadId: string): Promise<void> {
    await t.none('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [`mastra:thread-clone:${threadId}`]);
  }

  /**
   * PF-5373: share-lock the Harness session row of a lease-fenced deletion
   * and return its judge. The deletion's owner must hold an unexpired lease
   * (by the clock leases are stamped with) on an open session, and every
   * message it deletes must belong to that session's thread; otherwise the
   * judge throws and the transaction rolls back with nothing deleted. The
   * share lock keeps another owner from taking the lease until commit.
   */
  private async lockSessionLeaseFence(
    t: TxClient,
    fence: MessageDeletionSessionLeaseFence,
  ): Promise<(messages: readonly { id: string; threadId: string }[]) => void> {
    const sessionTableName = getTableName({
      indexName: TABLE_HARNESS_SESSIONS,
      schemaName: getSchemaName(this.#schema),
    });
    const row = await t.oneOrNone<{
      owner_id: string | null;
      thread_id: string;
      lease_expires_at: unknown;
      closed_at: unknown;
    }>(
      `SELECT owner_id, thread_id, lease_expires_at, closed_at FROM ${sessionTableName}
       WHERE harness_name = $1 AND id = $2
       FOR SHARE`,
      [fence.harnessName, fence.sessionId],
    );
    return messages => {
      if (row && row.closed_at != null) throw new HarnessStorageSessionClosedError(fence.sessionId);
      const expiresAt = row?.lease_expires_at == null ? 0 : Number(row.lease_expires_at);
      if (!row || row.owner_id !== fence.ownerId || expiresAt <= Date.now()) {
        throw new HarnessStorageLeaseConflictError(fence.sessionId, row?.owner_id ?? '', expiresAt);
      }
      const foreign = messages.find(message => message.threadId !== row.thread_id);
      if (foreign) {
        throw new Error(`Message ${foreign.id} is not in the thread of the fenced session ${fence.sessionId}.`);
      }
    };
  }

  /**
   * Memory mutations acquire locks in this order:
   *
   * 0. a lease-fenced deletion's Harness session row (PF-5373);
   * 1. lexically sorted thread lifecycle/ownership advisory locks;
   * 2. lexically sorted observational-memory resource advisory locks;
   * 3. working-memory advisory locks when applicable;
   * 4. thread/resource rows; and
   * 5. message rows.
   *
   * OM rows have no single place in that row order: a guarded observer write
   * that may stamp a not-managed record locks its OM row before its target
   * thread/resource row, while clone rollback locks the thread row before OM
   * rows. Only the OM-resource advisory lock (2) keeps the two apart. Any
   * transaction that locks a thread or resource row and then an OM row must
   * therefore hold the OM-resource advisory lock for that row's resource
   * first; without it, it deadlocks against the observer write.
   *
   * The advisory key predates its broader ownership role, so it intentionally
   * retains the `thread-clone` prefix for cross-version serialization.
   */
  private async lockThreadLifecycles(t: TxClient, threadIds: Iterable<string>): Promise<void> {
    for (const threadId of sortedUniqueStrings(threadIds)) {
      await this.lockThreadCloneLifecycle(t, threadId);
    }
  }

  private async lockObservationalMemoryResource(t: TxClient, resourceId: string): Promise<void> {
    await t.none('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [
      `mastra:observational-memory:${resourceId}`,
    ]);
  }

  private async lockObservationalMemoryResources(
    t: TxClient,
    resourceIds: Iterable<string | null | undefined>,
  ): Promise<void> {
    for (const resourceId of sortedUniqueStrings(resourceIds)) {
      await this.lockObservationalMemoryResource(t, resourceId);
    }
  }

  private async lockThreadRows(
    t: TxClient,
    threadIds: Iterable<string>,
  ): Promise<Array<{ id: string; resourceId: string }>> {
    const sortedThreadIds = sortedUniqueStrings(threadIds);
    if (sortedThreadIds.length === 0) return [];
    return t.manyOrNone<{ id: string; resourceId: string }>(
      `SELECT id, "resourceId" FROM ${getTableName({
        indexName: TABLE_THREADS,
        schemaName: getSchemaName(this.#schema),
      })}
       WHERE id = ANY($1::text[])
       ORDER BY id COLLATE "C"
       FOR UPDATE`,
      [sortedThreadIds],
    );
  }

  private async lockMessageRows(
    t: TxClient,
    messageTableName: string,
    messageIds: Iterable<string>,
  ): Promise<MessageRowFromDB[]> {
    const sortedMessageIds = sortedUniqueStrings(messageIds);
    if (sortedMessageIds.length === 0) return [];
    return t.manyOrNone<MessageRowFromDB>(
      `SELECT id, content, role, type, "createdAt", "createdAtZ", thread_id AS "threadId", "resourceId"
       FROM ${messageTableName}
       WHERE id = ANY($1::text[])
       ORDER BY id COLLATE "C"
       FOR UPDATE`,
      [sortedMessageIds],
    );
  }

  private async lockWorkingMemoryTarget(t: TxClient, scope: 'thread' | 'resource', id: string): Promise<void> {
    await t.none('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [`mastra:working-memory:${scope}:${id}`]);
  }

  /**
   * A guarded observer write that changed working memory proves its record's
   * observer manages working memory at `scope`. A record marked `null`
   * (created while the observer did not manage it) is stamped after that
   * write, in its transaction and under the OM-resource lock, so a later
   * retraction clears what the write stored and a rejected write stamps
   * nothing. An unmarked (pre-marker) record
   * is left to the caller's policy fallback, and a marked one keeps its scope.
   */
  private async markObservationalMemoryManagingWorkingMemory(
    t: TxClient,
    guard: ObservationalMemoryWriteGuard,
    scope: 'thread' | 'resource',
    current: { config: unknown },
  ): Promise<void> {
    if (!isNotManagedObservationalMemoryConfig(current.config)) return;
    // Only for a `null`-marked record (rare): a conditional update on the
    // stored value, so it does not clobber a concurrent config merge, and
    // updateObservationalMemoryConfig locks the row for its read-modify-write
    // so it cannot drop this stamp either.
    const tableName = getTableName({ indexName: OM_TABLE, schemaName: getSchemaName(this.#schema) });
    await t.none(
      `UPDATE ${tableName}
       SET config = jsonb_set(config::jsonb, '{_managedWorkingMemoryScope}', to_jsonb($2::text))
       WHERE id = $1 AND config::jsonb -> '_managedWorkingMemoryScope' = 'null'::jsonb`,
      [guard.recordId, scope],
    );
  }

  /**
   * Throws unless the guard names the current generation; answers that
   * record's config. `lockRowForStamp` locks the current OM row, only when it
   * is marked not-managed and so may be stamped, before the caller touches
   * its target rows (the OM row -> target row order the later
   * working-memory marker stamp keeps). A marked or pre-marker record is
   * never stamped, so it stays unlocked and unguarded OM writers do not
   * queue behind the write. The engine sets the marker only when it creates
   * a record, and only this write's stamp moves it (`null` -> scope); a
   * direct storage-level config merge that downgrades a marked record to
   * `null` while the write runs takes effect as if it committed after the
   * write, which then stays unstamped. The caller must already hold the
   * OM-resource advisory lock (see lockThreadLifecycles).
   */
  private async assertCurrentObservationalMemoryGeneration(
    t: TxClient,
    guard: ObservationalMemoryWriteGuard,
    options: { lockRowForStamp?: boolean } = {},
  ): Promise<{ config: unknown }> {
    const tableName = getTableName({
      indexName: OM_TABLE,
      schemaName: getSchemaName(this.#schema),
    });
    const readCurrent = async (lockRow: boolean) => {
      const current = await t.oneOrNone<{ id: string; config: unknown }>(
        `SELECT id, config FROM ${tableName}
         WHERE "lookupKey" = $1
         ORDER BY ${OM_GENERATION_ORDER}
         LIMIT 1
         ${lockRow ? 'FOR UPDATE' : ''}`,
        [this.getOMKey(guard.threadId, guard.resourceId)],
      );
      if (!current || current.id !== guard.recordId) {
        throw new ObservationalMemoryGenerationConflictError();
      }
      return current;
    };
    const current = await readCurrent(false);
    if (options.lockRowForStamp && isNotManagedObservationalMemoryConfig(current.config)) {
      return readCurrent(true);
    }
    return current;
  }

  async #getLatestOMRow(client: Pick<TxClient, 'oneOrNone'>, tableName: string, lookupKey: string): Promise<any> {
    return client.oneOrNone(
      `SELECT * FROM ${tableName} WHERE "lookupKey" = $1 ORDER BY ${OM_GENERATION_ORDER} LIMIT 1`,
      [lookupKey],
    );
  }

  /**
   * Verify that a captured OM source-write record still exists in its scope.
   * This intentionally avoids ordering by generationCount: archived records
   * remain valid for delayed transcript writes until their scope is retracted.
   */
  private async assertObservationalMemorySourceRecordExists(
    t: TxClient,
    guard: ObservationalMemorySourceWriteGuard,
    requireUnobserved = false,
  ): Promise<void> {
    const tableName = getTableName({
      indexName: OM_TABLE,
      schemaName: getSchemaName(this.#schema),
    });
    const current = await t.oneOrNone<{
      id: string;
      lastObservedAt?: Date | string | null;
      lastObservedAtZ?: Date | string | null;
      supersededBy?: string | null;
      generationCount?: number | string | null;
      isObserving?: boolean | string | null;
      isReflecting?: boolean | string | null;
      isBufferingObservation?: boolean | string | null;
      isBufferingReflection?: boolean | string | null;
      lastBufferedAtTime?: Date | string | null;
      lastBufferedAtTokens?: number | string | null;
      lastReflectionAt?: Date | string | null;
      lastReflectionAtZ?: Date | string | null;
      bufferedObservationChunks?: unknown;
      bufferedReflection?: string | null;
      activeObservations?: string | null;
    }>(
      `SELECT ${
        requireUnobserved
          ? 'id, "lastObservedAt", "lastObservedAtZ", "supersededBy", "generationCount", "isObserving", "isReflecting", "isBufferingObservation", "isBufferingReflection", "lastBufferedAtTime", "lastBufferedAtTokens", "lastReflectionAt", "lastReflectionAtZ", "bufferedObservationChunks", "bufferedReflection", "activeObservations"'
          : 'id'
      } FROM ${tableName}
       WHERE id = $1
         AND "lookupKey" = $2
         AND "resourceId" = $3
         AND "threadId" IS NOT DISTINCT FROM $4
       LIMIT 1
       ${requireUnobserved ? 'FOR SHARE' : ''}`,
      [guard.recordId, this.getOMKey(guard.threadId, guard.resourceId), guard.resourceId, guard.threadId],
    );
    if (current?.id !== guard.recordId) {
      throw new ObservationalMemorySourceWriteConflictError();
    }
    if (requireUnobserved && hasObservationalMemoryRowActivity(current)) {
      throw new ObservationalMemorySourceWriteConflictError(
        'Observational memory record has already observed or buffered messages.',
      );
    }
  }

  private assertObservationalMemorySourceWriteTarget(
    guard: ObservationalMemorySourceWriteGuard,
    threadId: string,
    resourceId: string,
  ): void {
    if (guard.resourceId !== resourceId || (guard.threadId !== null && guard.threadId !== threadId)) {
      throw new ObservationalMemorySourceWriteConflictError(
        'Observational memory source write guard does not match the target thread.',
      );
    }
  }

  #omTableName(): string {
    return getTableName({ indexName: OM_TABLE, schemaName: getSchemaName(this.#schema) });
  }

  /** Row-locks one OM record by primary key for the rest of the transaction. */
  async #lockOMRow(t: TxClient, tableName: string, id: string): Promise<any> {
    return t.oneOrNone(`SELECT * FROM ${tableName} WHERE id = $1 FOR UPDATE`, [id]);
  }

  /**
   * The live, row-locked record a lifecycle write aimed at `row` lands on: `row` itself while
   * live, otherwise the head of its lookup key (locked, then re-checked — a rollover may retire
   * it between the head read and the lock).
   */
  async #resolveLiveOMRow(t: TxClient, tableName: string, row: any): Promise<any> {
    let current = row;
    for (let hop = 0; current.supersededBy; hop++) {
      const head = hop < OM_MAX_HEAD_HOPS ? await this.#getLatestOMRow(t, tableName, current.lookupKey) : null;
      const locked = head && head.id !== current.id ? await this.#lockOMRow(t, tableName, head.id) : null;
      if (!locked) {
        throw new MastraError({
          id: createStorageErrorId('PG', 'RESOLVE_OBSERVATIONAL_MEMORY_HEAD', 'FAILED'),
          text: `Observational memory record ${row.id} is superseded but no live head was found`,
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id: row.id },
        });
      }
      current = locked;
    }
    return current;
  }

  /**
   * Retire every live row that sorts after its key's canonical head, marking it superseded by
   * the head. Rows retired by older adapter versions (which never set `supersededBy`) become
   * frozen. One statement: the head's ordering key is part of the condition, and a row the
   * statement waits on (a head being retired by a concurrent rollover) is re-checked against
   * `"supersededBy" IS NULL` after that rollover commits.
   */
  async #backfillSupersededBy(tableName: string): Promise<void> {
    await this.#db.client.none(
      `UPDATE ${tableName} AS r SET "supersededBy" = h.id
      FROM (
        SELECT DISTINCT ON ("lookupKey") "lookupKey", id, "generationCount", "createdAt"
        FROM ${tableName}
        WHERE "lookupKey" IN (
          SELECT "lookupKey" FROM ${tableName} WHERE "supersededBy" IS NULL GROUP BY "lookupKey" HAVING COUNT(*) > 1
        )
        ORDER BY "lookupKey", ${OM_GENERATION_ORDER}
      ) AS h
      WHERE r."lookupKey" = h."lookupKey"
        AND r."supersededBy" IS NULL
        AND (
          r."generationCount" < h."generationCount"
          OR (r."generationCount" = h."generationCount" AND r."createdAt" > h."createdAt")
          OR (r."generationCount" = h."generationCount" AND r."createdAt" = h."createdAt" AND r.id > h.id)
        )`,
    );
  }

  /**
   * Create the next generation from the stored (live, row-locked) record and retire the stored
   * record in the same transaction. Carried columns are copied in SQL from the stored row, so
   * nothing round-trips through a client-side timezone conversion. Buffered chunks move to the
   * new generation; the cursor, buffering markers, flags, and counters carry over; buffered
   * reflection state does not.
   */
  async #rollOverOMRow(
    t: TxClient,
    tableName: string,
    storedId: string,
    observations: string,
    tokenCount: number,
    newRecordId: string | undefined,
    snapshotMetadata?: Record<string, unknown>,
  ): Promise<ObservationalMemoryRecord> {
    const id = newRecordId ?? crypto.randomUUID();
    const nowStr = new Date().toISOString();
    // The caller's staged metadata (the durable observation cursor) is newer than the stored copy.
    const inserted = await t.one(
      `INSERT INTO ${tableName} (
        id, "lookupKey", scope, "resourceId", "threadId",
        "activeObservations", "activeObservationsPendingUpdate",
        "originType", config, "generationCount", "lastObservedAt", "lastObservedAtZ", "lastReflectionAt", "lastReflectionAtZ",
        "pendingMessageTokens", "totalTokensObserved", "observationTokenCount", "bufferedObservationChunks",
        "isObserving", "isReflecting", "isBufferingObservation", "isBufferingReflection", "lastBufferedAtTokens", "lastBufferedAtTime",
        "observedTimezone", metadata, "supersededBy", "createdAt", "createdAtZ", "updatedAt", "updatedAtZ"
      )
      SELECT
        $1, "lookupKey", scope, "resourceId", "threadId",
        $2, NULL,
        'reflection', config, "generationCount" + 1, "lastObservedAt", "lastObservedAtZ", $4, $5,
        "pendingMessageTokens", "totalTokensObserved", $3, "bufferedObservationChunks",
        false, false, "isBufferingObservation", false, "lastBufferedAtTokens", "lastBufferedAtTime",
        "observedTimezone",
        CASE
          WHEN $11::jsonb IS NOT NULL THEN
            ((CASE WHEN jsonb_typeof(metadata::jsonb) = 'object' THEN metadata::jsonb ELSE '{}'::jsonb END)
             || $11::jsonb) - '_observingOwners'
          WHEN jsonb_typeof(metadata::jsonb) = 'object' THEN metadata::jsonb - '_observingOwners'
          ELSE metadata
        END,
        NULL, $6, $7, $8, $9
      FROM ${tableName} WHERE id = $10
      RETURNING *`,
      [
        id,
        observations,
        Math.round(tokenCount),
        nowStr,
        nowStr,
        nowStr,
        nowStr,
        nowStr,
        nowStr,
        storedId,
        snapshotMetadata ? JSON.stringify(snapshotMetadata) : null,
      ],
    );

    // Retire the stored record: chunks moved, liveness marker set (never cleared).
    const retired = await t.query(
      `UPDATE ${tableName} SET "supersededBy" = $1, "bufferedObservationChunks" = NULL, "updatedAt" = $2, "updatedAtZ" = $3
      WHERE id = $4 AND "supersededBy" IS NULL`,
      [id, nowStr, nowStr, storedId],
    );
    if (retired.rowCount !== 1) {
      throw new MastraError({
        id: createStorageErrorId('PG', 'CREATE_REFLECTION_GENERATION', 'RETIRE_FAILED'),
        text: `Failed to retire observational memory record ${storedId}`,
        domain: ErrorDomain.STORAGE,
        category: ErrorCategory.THIRD_PARTY,
        details: { id: storedId },
      });
    }
    return this.parseOMRow(inserted);
  }

  private parseOMRow(row: any): ObservationalMemoryRecord {
    // OM is a new table - use timezone-aware columns (*Z) directly (no legacy fallback needed)
    return {
      id: row.id,
      scope: row.scope,
      threadId: row.threadId || null,
      resourceId: row.resourceId,
      createdAt: new Date(row.createdAtZ),
      updatedAt: new Date(row.updatedAtZ),
      lastObservedAt: row.lastObservedAtZ ? new Date(row.lastObservedAtZ) : undefined,
      originType: row.originType || 'initial',
      generationCount: Number(row.generationCount || 0),
      activeObservations: row.activeObservations || '',
      // Handle new chunk-based structure
      bufferedObservationChunks: row.bufferedObservationChunks
        ? typeof row.bufferedObservationChunks === 'string'
          ? JSON.parse(row.bufferedObservationChunks)
          : row.bufferedObservationChunks
        : undefined,
      // Deprecated fields (for backward compatibility)
      bufferedObservations: row.activeObservationsPendingUpdate || undefined,
      bufferedObservationTokens: row.bufferedObservationTokens ? Number(row.bufferedObservationTokens) : undefined,
      bufferedMessageIds: undefined, // Use bufferedObservationChunks instead
      bufferedReflection: row.bufferedReflection || undefined,
      bufferedReflectionTokens: row.bufferedReflectionTokens ? Number(row.bufferedReflectionTokens) : undefined,
      bufferedReflectionInputTokens: row.bufferedReflectionInputTokens
        ? Number(row.bufferedReflectionInputTokens)
        : undefined,
      reflectedObservationLineCount: row.reflectedObservationLineCount
        ? Number(row.reflectedObservationLineCount)
        : undefined,
      totalTokensObserved: Number(row.totalTokensObserved || 0),
      observationTokenCount: Number(row.observationTokenCount || 0),
      pendingMessageTokens: Number(row.pendingMessageTokens || 0),
      isReflecting: Boolean(row.isReflecting),
      isObserving: Boolean(row.isObserving),
      isBufferingObservation: row.isBufferingObservation === true || row.isBufferingObservation === 'true',
      isBufferingReflection: row.isBufferingReflection === true || row.isBufferingReflection === 'true',
      lastBufferedAtTokens:
        typeof row.lastBufferedAtTokens === 'number'
          ? row.lastBufferedAtTokens
          : parseInt(String(row.lastBufferedAtTokens ?? '0'), 10) || 0,
      lastBufferedAtTime: row.lastBufferedAtTime ? utcFromTimestampWithoutTimeZone(row.lastBufferedAtTime) : null,
      config: row.config ? (typeof row.config === 'string' ? JSON.parse(row.config) : row.config) : {},
      metadata: row.metadata ? (typeof row.metadata === 'string' ? JSON.parse(row.metadata) : row.metadata) : undefined,
      observedMessageIds: row.observedMessageIds
        ? typeof row.observedMessageIds === 'string'
          ? JSON.parse(row.observedMessageIds)
          : row.observedMessageIds
        : undefined,
      observedTimezone: row.observedTimezone || undefined,
      supersededBy: row.supersededBy ?? null,
    };
  }

  async getObservationalMemory(threadId: string | null, resourceId: string): Promise<ObservationalMemoryRecord | null> {
    try {
      const lookupKey = this.getOMKey(threadId, resourceId);
      const tableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });
      // The head drives lifecycle writes and their retries; a lagging read replica would hand
      // back a retired head and exhaust them, so read it from the primary.
      const result = await this.#getLatestOMRow(this.#db.client, tableName, lookupKey);
      if (!result) return null;
      return this.parseOMRow(result);
    } catch (error) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'GET_OBSERVATIONAL_MEMORY', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId, resourceId },
        },
        error,
      );
    }
  }

  async getObservationalMemoryForSourceWrite({
    threadId,
    resourceId,
    sourceWriteGuard,
  }: {
    threadId: string;
    resourceId: string;
    sourceWriteGuard: ObservationalMemorySourceWriteGuard;
  }): Promise<ObservationalMemoryRecord> {
    if (
      sourceWriteGuard.resourceId !== resourceId ||
      (sourceWriteGuard.threadId !== null && sourceWriteGuard.threadId !== threadId)
    ) {
      throw new ObservationalMemorySourceWriteConflictError(
        'Observational memory source write guard does not match the requested record scope.',
      );
    }

    const tableName = getTableName({
      indexName: OM_TABLE,
      schemaName: getSchemaName(this.#schema),
    });
    try {
      return await this.#db.client.tx(async t => {
        // Retraction uses the same thread-lifecycle -> resource lock order.
        // Holding these locks while validating the captured row prevents a
        // revoked guard from racing into replacement initialization.
        await this.lockThreadLifecycles(t, [threadId]);
        await this.lockObservationalMemoryResource(t, resourceId);
        await this.assertObservationalMemorySourceRecordExists(t, sourceWriteGuard);
        // Same stable ordering as every other active-record read, so duplicate
        // generations resolve to the record later guarded writes validate.
        const active = await this.#getLatestOMRow(
          t,
          tableName,
          this.getOMKey(sourceWriteGuard.threadId, sourceWriteGuard.resourceId),
        );
        if (!active) {
          throw new ObservationalMemorySourceWriteConflictError();
        }
        return this.parseOMRow(active);
      });
    } catch (error) {
      if (error instanceof ObservationalMemorySourceWriteConflictError) throw error;
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'GET_OBSERVATIONAL_MEMORY_FOR_SOURCE_WRITE', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId, resourceId, recordId: sourceWriteGuard.recordId },
        },
        error,
      );
    }
  }

  async getObservationalMemoryHistory(
    threadId: string | null,
    resourceId: string,
    limit: number = 10,
    options?: ObservationalMemoryHistoryOptions,
  ): Promise<ObservationalMemoryRecord[]> {
    try {
      const lookupKey = this.getOMKey(threadId, resourceId);
      const tableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });

      const conditions = [`"lookupKey" = $1`];
      const params: unknown[] = [lookupKey];
      let paramIndex = 2;

      if (options?.recordId !== undefined) {
        conditions.push(`id = $${paramIndex++}`);
        params.push(options.recordId);
      }
      if (options?.from) {
        conditions.push(`"createdAtZ" >= $${paramIndex}`);
        params.push(options.from.toISOString());
        paramIndex++;
      }
      if (options?.to) {
        conditions.push(`"createdAtZ" <= $${paramIndex}`);
        params.push(options.to.toISOString());
        paramIndex++;
      }

      if (options?.groupId !== undefined) {
        conditions.push(`(strpos("activeObservations", $${paramIndex}) > 0 OR EXISTS (
          SELECT 1 FROM jsonb_array_elements(
            CASE WHEN jsonb_typeof("bufferedObservationChunks") = 'array' THEN "bufferedObservationChunks" ELSE '[]'::jsonb END
          ) AS chunk
          WHERE strpos(chunk->>'observations', $${paramIndex}) > 0
        ))`);
        paramIndex++;
        params.push(`<observation-group id="${options.groupId}"`);
      }
      if (options?.beforeGeneration !== undefined) {
        conditions.push(`"generationCount" < $${paramIndex++}`);
        params.push(options.beforeGeneration);
      }
      if (options?.afterGeneration !== undefined) {
        conditions.push(`"generationCount" > $${paramIndex++}`);
        params.push(options.afterGeneration);
      }
      const order =
        options?.sortDirection === 'ASC' ? `"generationCount" ASC, "createdAt" ASC, id ASC` : OM_GENERATION_ORDER;
      params.push(limit);
      let sql = `SELECT * FROM ${tableName} WHERE ${conditions.join(' AND ')} ORDER BY ${order} LIMIT $${paramIndex}`;
      paramIndex++;

      if (options?.offset != null) {
        params.push(options.offset);
        sql += ` OFFSET $${paramIndex}`;
      }

      const result = await this.#db.readClient.manyOrNone(sql, params);
      if (!result) return [];
      return result.map(row => this.parseOMRow(row));
    } catch (error) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'GET_OBSERVATIONAL_MEMORY_HISTORY', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId, resourceId, limit },
        },
        error,
      );
    }
  }

  async initializeObservationalMemory(input: CreateObservationalMemoryInput): Promise<ObservationalMemoryRecord> {
    // Capture immutable coordinates and serialized config up front so mutable
    // input properties or getters cannot diverge between validation and
    // transactional execution or alias the returned record.
    const scope = input.scope;
    const threadId = input.threadId;
    const resourceId = input.resourceId;
    const rawConfig = input.config;
    const configJson = rawConfig === undefined ? null : toPgJson(rawConfig);
    const config = (configJson === null ? undefined : JSON.parse(configJson)) as Record<string, unknown>;
    const observedTimezone = input.observedTimezone;
    const resetObservedThreadCursor = input.resetObservedThreadCursor === true;
    const explicitFence = snapshotRunFence(input.fence);
    if (
      resetObservedThreadCursor &&
      (scope !== 'thread' || !threadId || threadId.trim().length === 0 || !resourceId || resourceId.trim().length === 0)
    ) {
      throw new ObservationalMemorySourceWriteConflictError(
        'resetObservedThreadCursor requires a thread-scoped observational memory record.',
      );
    }
    const resolvedFence = snapshotRunFence(resolveRunFence(this, explicitFence));
    try {
      const lookupKey = this.getOMKey(threadId, resourceId);
      // Never reused: a write addressed to a cleared record must not land on its successor.
      // The lookup-key lock below keeps concurrent initializers to one record.
      const id = crypto.randomUUID();
      const now = new Date();

      const record: ObservationalMemoryRecord = {
        id,
        scope,
        threadId,
        resourceId,
        createdAt: now,
        updatedAt: now,
        lastObservedAt: undefined,
        originType: 'initial',
        generationCount: 0,
        activeObservations: '',
        totalTokensObserved: 0,
        observationTokenCount: 0,
        pendingMessageTokens: 0,
        isReflecting: false,
        isObserving: false,
        isBufferingObservation: false,
        isBufferingReflection: false,
        lastBufferedAtTokens: 0,
        lastBufferedAtTime: null,
        config,
        observedTimezone,
        supersededBy: null,
      };

      const tableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });
      const threadTableName = getTableName({
        indexName: TABLE_THREADS,
        schemaName: getSchemaName(this.#schema),
      });
      const nowStr = now.toISOString();
      const storedRecord = await this.#db.client.tx(async t => {
        if (resolvedFence) {
          await assertRunFence(t, this.#runFencesTable(), resolvedFence, 'initializeObservationalMemory');
        }
        if (scope === 'thread' && threadId) {
          await this.lockThreadLifecycles(t, [threadId]);
        }
        await this.lockObservationalMemoryResource(t, resourceId);
        // Lock retired OM rows (`supersededBy IS NOT NULL`) BEFORE live rows
        // (`supersededBy IS NULL`) and oldest-first (`generationCount ASC`) to
        // match `#resolveLiveOMRow` even for equal-generation duplicates.
        const existingRows = resetObservedThreadCursor
          ? await t.manyOrNone<any>(
              `SELECT * FROM ${tableName}
               WHERE "lookupKey" = $1
               ORDER BY ${OM_LOCK_ORDER}
               FOR UPDATE`,
              [lookupKey],
            )
          : [];
        if (resetObservedThreadCursor) {
          for (const row of existingRows) {
            if (row.resourceId !== resourceId) {
              throw new ObservationalMemorySourceWriteConflictError(
                'Observational memory record does not belong to the requested resource.',
              );
            }
          }
        }
        let threadRow: { id: string; resourceId: string; title: string; metadata: unknown } | null = null;
        if (scope === 'thread' && threadId) {
          threadRow = await t.oneOrNone<{ id: string; resourceId: string; title: string; metadata: unknown }>(
            `SELECT id, "resourceId", title, metadata FROM ${threadTableName} WHERE id = $1 FOR UPDATE`,
            [threadId],
          );
          if (threadRow?.resourceId && threadRow.resourceId !== resourceId) {
            throw new ObservationalMemorySourceWriteConflictError(
              'Observational memory source-write initialization resource does not own the thread.',
            );
          }
        }
        // Select the head via PostgreSQL's own `OM_GENERATION_ORDER` query on
        // the already-locked rows so head selection never diverges on JS
        // timestamp precision or collation.
        const existing = await this.#getLatestOMRow(t, tableName, lookupKey);
        if (existing !== null) {
          const parsedExisting = this.parseOMRow(existing);
          if (parsedExisting.resourceId !== resourceId) {
            throw new ObservationalMemorySourceWriteConflictError(
              'Observational memory record does not belong to the requested resource.',
            );
          }
          if (!resetObservedThreadCursor) {
            return parsedExisting;
          }
          // Thread-only OM cursor reset: always rotate away from any existing
          // lineage so in-flight sync observers/bufferers targeting the prior
          // record ID cannot commit a stale cursor after backfill. Delete only
          // this thread's OM rows, leaving resource OM and all working memory untouched.
          await t.none(`DELETE FROM ${tableName} WHERE "lookupKey" = $1 AND "resourceId" = $2`, [
            lookupKey,
            resourceId,
          ]);
        }
        if (resetObservedThreadCursor && threadId) {
          // Clear `metadata.mastra.om` (including any stale
          // `lastObservedMessageCursor` left after `om.clear()`) even when no
          // OM row currently exists, while leaving thread working memory untouched.
          if (threadRow !== null) {
            const metadata = parseMetadata(threadRow.metadata);
            const mastra = { ...asRecord(metadata.mastra) };
            if (Object.prototype.hasOwnProperty.call(mastra, 'om')) {
              const om = asRecord(mastra.om);
              const derivedTitle = typeof om.threadTitle === 'string' ? om.threadTitle : undefined;
              const isTitlePinned = om.titlePinned === true;
              delete mastra.om;
              const nextMetadata: Record<string, unknown> = { ...metadata, mastra };
              await t.none(
                `UPDATE ${threadTableName}
                 SET title = $1, metadata = $2, "updatedAt" = $3, "updatedAtZ" = $4
                 WHERE id = $5`,
                [
                  !isTitlePinned && derivedTitle === threadRow.title ? '' : threadRow.title,
                  JSON.stringify(nextMetadata),
                  nowStr,
                  nowStr,
                  threadRow.id,
                ],
              );
            }
          }
          // Strip observation/buffering/activation markers from stored messages
          // on this thread in canonical message-lock order (`ORDER BY id COLLATE "C"`)
          // so step-zero boundary pruning cannot discard older backfilled messages
          // after the prior OM lineage was deleted.
          const messageTableName = getTableName({
            indexName: TABLE_MESSAGES,
            schemaName: getSchemaName(this.#schema),
          });
          const msgRows = await t.manyOrNone<{ id: string; content: unknown }>(
            `SELECT id, content FROM ${messageTableName}
             WHERE thread_id = $1
             ORDER BY id COLLATE "C"
             FOR UPDATE`,
            [threadId],
          );
          for (const msgRow of msgRows) {
            const stripped = stripObservationalMemoryMarkersFromPgContent(msgRow.content);
            if (stripped.changed) {
              await t.none(`UPDATE ${messageTableName} SET content = $1 WHERE id = $2 AND thread_id = $3`, [
                stripped.content,
                msgRow.id,
                threadId,
              ]);
            }
          }
        }
        await t.none(
          `INSERT INTO ${tableName} (
          id, "lookupKey", scope, "resourceId", "threadId",
          "activeObservations", "activeObservationsPendingUpdate",
          "originType", config, "generationCount", "lastObservedAt", "lastObservedAtZ", "lastReflectionAt", "lastReflectionAtZ",
          "pendingMessageTokens", "totalTokensObserved", "observationTokenCount",
          "isObserving", "isReflecting", "isBufferingObservation", "isBufferingReflection", "lastBufferedAtTokens", "lastBufferedAtTime",
          "observedTimezone", "createdAt", "createdAtZ", "updatedAt", "updatedAtZ"
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28)`,
          [
            id,
            lookupKey,
            scope,
            resourceId,
            threadId || null,
            '',
            null,
            'initial',
            configJson,
            0,
            null, // lastObservedAt
            null, // lastObservedAtZ
            null, // lastReflectionAt
            null, // lastReflectionAtZ
            0,
            0,
            0,
            false,
            false,
            false, // isBufferingObservation
            false, // isBufferingReflection
            0, // lastBufferedAtTokens
            null, // lastBufferedAtTime
            observedTimezone || null,
            nowStr, // createdAt
            nowStr, // createdAtZ
            nowStr, // updatedAt
            nowStr, // updatedAtZ
          ],
        );
        return record;
      });

      return storedRecord;
    } catch (error) {
      if (isRunFenceConflictError(error) || error instanceof ObservationalMemorySourceWriteConflictError) throw error;
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'INITIALIZE_OBSERVATIONAL_MEMORY', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId, resourceId },
        },
        error,
      );
    }
  }

  async insertObservationalMemoryRecord(
    record: ObservationalMemoryRecord,
  ): Promise<StorageObservationalMemoryCloneReceipt> {
    try {
      const lookupKey = this.getOMKey(record.threadId, record.resourceId);
      const tableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });
      const lastObservedAtStr = record.lastObservedAt ? record.lastObservedAt.toISOString() : null;
      const lastBufferedAtTimeStr = record.lastBufferedAtTime ? record.lastBufferedAtTime.toISOString() : null;
      return await this.#db.client.tx(async t => {
        await this.lockObservationalMemoryResource(t, record.resourceId);
        const priorRecords = await t.manyOrNone<{ id: string }>(
          `SELECT id FROM ${tableName} WHERE "lookupKey" = $1 ORDER BY ${OM_LOCK_ORDER} FOR UPDATE`,
          [lookupKey],
        );
        const inserted = await t.one<{ storageGeneration: string }>(
          `INSERT INTO ${tableName} (
          id, "lookupKey", scope, "resourceId", "threadId",
          "activeObservations", "activeObservationsPendingUpdate",
          "originType", config, "generationCount", "lastObservedAt", "lastObservedAtZ", "lastReflectionAt", "lastReflectionAtZ",
          "pendingMessageTokens", "totalTokensObserved", "observationTokenCount",
          "observedMessageIds", "bufferedObservationChunks",
          "bufferedReflection", "bufferedReflectionTokens", "bufferedReflectionInputTokens",
          "reflectedObservationLineCount",
          "isObserving", "isReflecting", "isBufferingObservation", "isBufferingReflection",
          "lastBufferedAtTokens", "lastBufferedAtTime",
          "observedTimezone", metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ", "supersededBy"
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36)
        RETURNING xmin::text AS "storageGeneration"`,
          [
            record.id,
            lookupKey,
            record.scope,
            record.resourceId,
            record.threadId || null,
            record.activeObservations || '',
            null,
            record.originType || 'initial',
            record.config ? toPgJson(record.config) : null,
            record.generationCount || 0,
            lastObservedAtStr,
            lastObservedAtStr,
            null, // lastReflectionAt
            null, // lastReflectionAtZ
            record.pendingMessageTokens || 0,
            record.totalTokensObserved || 0,
            record.observationTokenCount || 0,
            record.observedMessageIds ? toPgJson(record.observedMessageIds) : null,
            record.bufferedObservationChunks ? toPgJson(record.bufferedObservationChunks) : null,
            record.bufferedReflection || null,
            record.bufferedReflectionTokens ?? null,
            record.bufferedReflectionInputTokens ?? null,
            record.reflectedObservationLineCount ?? null,
            record.isObserving || false,
            record.isReflecting || false,
            record.isBufferingObservation || false,
            record.isBufferingReflection || false,
            record.lastBufferedAtTokens || 0,
            lastBufferedAtTimeStr,
            record.observedTimezone || null,
            record.metadata ? toPgJson(record.metadata) : null,
            record.createdAt.toISOString(),
            record.createdAt.toISOString(),
            record.updatedAt.toISOString(),
            record.updatedAt.toISOString(),
            record.supersededBy ?? null,
          ],
        );
        return {
          recordId: record.id,
          threadId: record.threadId,
          resourceId: record.resourceId,
          storageGeneration: inserted.storageGeneration,
          priorRecordIds: priorRecords.map(priorRecord => priorRecord.id),
        };
      });
    } catch (error) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'INSERT_OBSERVATIONAL_MEMORY_RECORD', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id: record.id, threadId: record.threadId, resourceId: record.resourceId },
        },
        error,
      );
    }
  }

  async updateActiveObservations(input: UpdateActiveObservationsInput): Promise<void> {
    assertActiveObservationsApplied(await this.commitActiveObservations(input), input.id);
  }

  async commitActiveObservations(input: UpdateActiveObservationsInput): Promise<UpdateActiveObservationsResult> {
    try {
      const tableName = this.#omTableName();
      const nowStr = new Date().toISOString();
      const observedMessageIdsJson = input.observedMessageIds ? toPgJson(input.observedMessageIds) : null;

      const fence = snapshotRunFence(resolveRunFence(this, undefined));
      return await this.#db.client.tx(async t => {
        if (fence) await assertRunFence(t, this.#runFencesTable(), fence, 'commitActiveObservations');
        const writeGuard = input.observationalMemoryWriteGuard;
        if (writeGuard) {
          if (writeGuard.threadId) {
            await this.lockThreadLifecycles(t, [writeGuard.threadId]);
          }
          await this.lockObservationalMemoryResource(t, writeGuard.resourceId);
          const guarded = await this.#lockOMRow(t, tableName, input.id);
          // The guard must name this record and its own scope; the lookup key of
          // a thread-scoped record omits the resource, so check both (PF-6182,
          // PF-6254). Every store refuses a mismatch with the same message.
          if (
            writeGuard.recordId !== input.id ||
            (guarded &&
              (guarded.resourceId !== writeGuard.resourceId ||
                (guarded.threadId ?? null) !== (writeGuard.threadId ?? null)))
          ) {
            throw new MastraError({
              id: createStorageErrorId('PG', 'UPDATE_ACTIVE_OBSERVATIONS', 'GUARD_MISMATCH'),
              text: 'Observational memory guard does not match the active observation record.',
              domain: ErrorDomain.STORAGE,
              category: ErrorCategory.USER,
              details: { id: input.id },
            });
          }
          // A generation that a concurrent reflection retired stays in its
          // lineage: answer `retired` so the caller recomposes on the new head
          // (PF-6182). A cleared record still fails the generation check below.
          if (guarded?.supersededBy) return { applied: false, reason: 'retired' as const };
          await this.assertCurrentObservationalMemoryGeneration(t, writeGuard);
        } else {
          // Acquire the canonical thread-lifecycle -> OM-resource advisory
          // locks before locking the OM row and thread row FOR SHARE so we
          // never deadlock against rollbackThreadClone (which locks thread
          // row -> OM row under the same advisory locks).
          const discovered = await t.oneOrNone<{ threadId: string | null; resourceId: string | null }>(
            `SELECT "threadId", "resourceId" FROM ${tableName} WHERE id = $1`,
            [input.id],
          );
          if (discovered?.threadId) {
            await this.lockThreadLifecycles(t, [discovered.threadId]);
          }
          if (discovered?.resourceId) {
            await this.lockObservationalMemoryResource(t, discovered.resourceId);
          }
        }
        const row = await this.#lockOMRow(t, tableName, input.id);
        if (!row) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'UPDATE_ACTIVE_OBSERVATIONS', 'NOT_FOUND'),
            text: `Observational memory record not found: ${input.id}`,
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.THIRD_PARTY,
            details: { id: input.id },
          });
        }
        if (row.supersededBy) return { applied: false, reason: 'retired' as const };
        if (row.threadId) {
          const threadTableName = getTableName({
            indexName: TABLE_THREADS,
            schemaName: getSchemaName(this.#schema),
          });
          const owningThread = await t.oneOrNone<{ resourceId: string }>(
            `SELECT "resourceId" FROM ${threadTableName} WHERE id = $1 FOR SHARE`,
            [row.threadId],
          );
          if (owningThread && owningThread.resourceId !== row.resourceId) {
            throw new ObservationalMemorySourceWriteConflictError(
              'Thread ownership no longer matches the observational memory record.',
            );
          }
        }
        if (
          input.expectedActiveObservations !== undefined &&
          input.expectedActiveObservations !== (row.activeObservations || '')
        ) {
          return { applied: false, reason: 'conflict' as const };
        }

        // The cursor never moves backward.
        const lastObservedAtStr = maxObservationCursor(row.lastObservedAtZ, input.lastObservedAt)!.toISOString();
        await t.none(
          `UPDATE ${tableName} SET
            "activeObservations" = $1,
            "lastObservedAt" = $2,
            "lastObservedAtZ" = $3,
            "pendingMessageTokens" = 0,
            "observationTokenCount" = $4,
            "totalTokensObserved" = "totalTokensObserved" + $5,
            "observedMessageIds" = $6,
            "updatedAt" = $7,
            "updatedAtZ" = $8
          WHERE id = $9`,
          [
            input.observations,
            lastObservedAtStr,
            lastObservedAtStr,
            Math.round(input.tokenCount),
            Math.round(input.tokenCount),
            observedMessageIdsJson,
            nowStr,
            nowStr,
            input.id,
          ],
        );
        return { applied: true };
      });
    } catch (error) {
      if (
        error instanceof MastraError ||
        error instanceof ObservationalMemorySourceWriteConflictError ||
        isRunFenceConflictError(error)
      ) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'UPDATE_ACTIVE_OBSERVATIONS', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id: input.id },
        },
        error,
      );
    }
  }

  async createReflectionGeneration(input: CreateReflectionGenerationInput): Promise<ObservationalMemoryRecord> {
    try {
      const { currentRecord } = input;
      const lookupKey = this.getOMKey(currentRecord.threadId, currentRecord.resourceId);
      const tableName = this.#omTableName();
      const fence = snapshotRunFence(resolveRunFence(this, undefined));
      // Fork contract: reflection creation runs under the observational-memory
      // resource lock and fails loudly when the guarded generation was removed
      // (retraction/clear) or is no longer current. Upstream's lossless
      // rollover then builds the next generation from the stored, row-locked
      // record and retires it (`supersededBy`) in the same transaction.
      return await this.#db.client.tx(async t => {
        if (fence) await assertRunFence(t, this.#runFencesTable(), fence, 'createReflectionGeneration');
        await this.lockObservationalMemoryResource(t, currentRecord.resourceId);
        const row = await this.#lockOMRow(t, tableName, currentRecord.id);
        if (!row || row.lookupKey !== lookupKey) {
          throw new ObservationalMemoryGenerationConflictError();
        }
        // Concurrent callers reflecting the same record all get the one
        // generation the first caller created: a retired snapshot creates
        // nothing and the caller adopts the live head.
        if (row.supersededBy) return this.parseOMRow(await this.#resolveLiveOMRow(t, tableName, row));
        // A record written before `supersededBy` existed can still trail a
        // newer generation until the startup backfill retires it.
        const latest = await this.#getLatestOMRow(t, tableName, lookupKey);
        if (latest && Number(latest.generationCount) > currentRecord.generationCount) return this.parseOMRow(latest);
        await this.assertCurrentObservationalMemoryGeneration(t, {
          recordId: currentRecord.id,
          threadId: currentRecord.threadId,
          resourceId: currentRecord.resourceId,
        });
        const stored = this.parseOMRow(row);
        const plan = planReflectionGenerationText({
          storedObservations: stored.activeObservations,
          storedObservationTokenCount: stored.observationTokenCount,
          snapshotObservations: currentRecord.activeObservations,
          snapshotObservationTokenCount: currentRecord.observationTokenCount,
          reflection: input.reflection,
          tokenCount: input.tokenCount,
        });
        // The text was rewritten (not only appended to) since the snapshot: the reflection is stale.
        if (!plan) return stored;
        return this.#rollOverOMRow(
          t,
          tableName,
          stored.id,
          plan.observations,
          plan.tokenCount,
          input.newRecordId,
          currentRecord.metadata,
        );
      });
    } catch (error) {
      if (error instanceof MastraError) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'CREATE_REFLECTION_GENERATION', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { currentRecordId: input.currentRecord.id },
        },
        error,
      );
    }
  }

  async setReflectingFlag(id: string, isReflecting: boolean): Promise<void> {
    try {
      const tableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });
      const nowStr = new Date().toISOString();
      const result = await this.#db.client.query(
        `UPDATE ${tableName} SET "isReflecting" = $1, "updatedAt" = $2, "updatedAtZ" = $3 WHERE id = $4`,
        [isReflecting, nowStr, nowStr, id],
      );

      if (result.rowCount === 0) {
        throw new MastraError({
          id: createStorageErrorId('PG', 'SET_REFLECTING_FLAG', 'NOT_FOUND'),
          text: `Observational memory record not found: ${id}`,
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id, isReflecting },
        });
      }
    } catch (error) {
      if (error instanceof MastraError) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'SET_REFLECTING_FLAG', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id, isReflecting },
        },
        error,
      );
    }
  }

  async setObservingFlag(id: string, isObserving: boolean, ownerId?: string): Promise<void> {
    try {
      const tableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });
      const nowStr = new Date().toISOString();
      if (ownerId) {
        await this.#db.client.tx(async t => {
          const row = await t.oneOrNone<{ id: string; metadata: unknown }>(
            `SELECT id, metadata FROM ${tableName} WHERE id = $1 FOR UPDATE`,
            [id],
          );
          if (!row) {
            throw new MastraError({
              id: createStorageErrorId('PG', 'SET_OBSERVING_FLAG', 'NOT_FOUND'),
              text: `Observational memory record not found: ${id}`,
              domain: ErrorDomain.STORAGE,
              category: ErrorCategory.THIRD_PARTY,
              details: { id, isObserving },
            });
          }
          const metadata = parseMetadata(row.metadata);
          const existingOwners = Array.isArray(metadata._observingOwners)
            ? metadata._observingOwners.filter((entry): entry is string => typeof entry === 'string')
            : [];
          const nextOwners = isObserving
            ? existingOwners.includes(ownerId)
              ? existingOwners
              : [...existingOwners, ownerId]
            : existingOwners.filter(entry => entry !== ownerId);
          const nextMetadata = { ...metadata };
          if (nextOwners.length > 0) {
            nextMetadata._observingOwners = nextOwners;
          } else {
            delete nextMetadata._observingOwners;
          }
          const nextIsObserving = isObserving || nextOwners.length > 0;
          await t.none(
            `UPDATE ${tableName} SET "isObserving" = $1, metadata = $2, "updatedAt" = $3, "updatedAtZ" = $4 WHERE id = $5`,
            [nextIsObserving, Object.keys(nextMetadata).length > 0 ? toPgJson(nextMetadata) : null, nowStr, nowStr, id],
          );
        });
        return;
      }

      const result = await this.#db.client.query(
        isObserving
          ? `UPDATE ${tableName} SET "isObserving" = $1, "updatedAt" = $2, "updatedAtZ" = $3 WHERE id = $4`
          : `UPDATE ${tableName}
             SET "isObserving" = $1,
                 metadata = CASE
                   WHEN metadata IS NOT NULL AND jsonb_typeof(metadata::jsonb) = 'object'
                     THEN (metadata::jsonb - '_observingOwners')
                   ELSE metadata
                 END,
                 "updatedAt" = $2,
                 "updatedAtZ" = $3
             WHERE id = $4`,
        [isObserving, nowStr, nowStr, id],
      );

      if (result.rowCount === 0) {
        throw new MastraError({
          id: createStorageErrorId('PG', 'SET_OBSERVING_FLAG', 'NOT_FOUND'),
          text: `Observational memory record not found: ${id}`,
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id, isObserving },
        });
      }
    } catch (error) {
      if (error instanceof MastraError) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'SET_OBSERVING_FLAG', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id, isObserving },
        },
        error,
      );
    }
  }

  async setBufferingObservationFlag(id: string, isBuffering: boolean, lastBufferedAtTokens?: number): Promise<void> {
    try {
      const tableName = this.#omTableName();
      const nowStr = new Date().toISOString();
      await this.#db.client.tx(async t => {
        const row = await this.#lockOMRow(t, tableName, id);
        if (!row) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'SET_BUFFERING_OBSERVATION_FLAG', 'NOT_FOUND'),
            text: `Observational memory record not found: ${id}`,
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.THIRD_PARTY,
            details: { id, isBuffering, lastBufferedAtTokens: lastBufferedAtTokens ?? null },
          });
        }
        // A retired id is redirected to the head.
        const target = await this.#resolveLiveOMRow(t, tableName, row);
        if (lastBufferedAtTokens !== undefined) {
          await t.none(
            `UPDATE ${tableName} SET "isBufferingObservation" = $1, "lastBufferedAtTokens" = $2, "updatedAt" = $3, "updatedAtZ" = $4 WHERE id = $5`,
            [isBuffering, Math.round(lastBufferedAtTokens), nowStr, nowStr, target.id],
          );
        } else {
          await t.none(
            `UPDATE ${tableName} SET "isBufferingObservation" = $1, "updatedAt" = $2, "updatedAtZ" = $3 WHERE id = $4`,
            [isBuffering, nowStr, nowStr, target.id],
          );
        }
      });
    } catch (error) {
      if (error instanceof MastraError) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'SET_BUFFERING_OBSERVATION_FLAG', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id, isBuffering, lastBufferedAtTokens: lastBufferedAtTokens ?? null },
        },
        error,
      );
    }
  }

  async setBufferingReflectionFlag(id: string, isBuffering: boolean): Promise<void> {
    try {
      const tableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });
      const nowStr = new Date().toISOString();
      const result = await this.#db.client.query(
        `UPDATE ${tableName} SET "isBufferingReflection" = $1, "updatedAt" = $2, "updatedAtZ" = $3 WHERE id = $4`,
        [isBuffering, nowStr, nowStr, id],
      );

      if (result.rowCount === 0) {
        throw new MastraError({
          id: createStorageErrorId('PG', 'SET_BUFFERING_REFLECTION_FLAG', 'NOT_FOUND'),
          text: `Observational memory record not found: ${id}`,
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id, isBuffering },
        });
      }
    } catch (error) {
      if (error instanceof MastraError) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'SET_BUFFERING_REFLECTION_FLAG', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id, isBuffering },
        },
        error,
      );
    }
  }

  async clearObservationalMemory(
    threadId: string | null,
    resourceId: string,
    options?: ClearObservationalMemoryOptions,
  ): Promise<void> {
    try {
      const lookupKey = this.getOMKey(threadId, resourceId);
      const tableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });
      await this.#db.client.tx(async t => {
        await this.lockObservationalMemoryResource(t, resourceId);
        await t.none(`SELECT id FROM ${tableName} WHERE "lookupKey" = $1 ORDER BY ${OM_LOCK_ORDER} FOR UPDATE`, [
          lookupKey,
        ]);
        const currentRecord = await t.oneOrNone<{ id: string; resourceId: string }>(
          `SELECT id, "resourceId"
           FROM ${tableName}
           WHERE "lookupKey" = $1
           ORDER BY ${OM_GENERATION_ORDER}
           LIMIT 1`,
          [lookupKey],
        );
        assertObservationalMemoryClearExpectation(currentRecord, resourceId, options);
        await t.none(`DELETE FROM ${tableName} WHERE "lookupKey" = $1`, [lookupKey]);
      });
    } catch (error) {
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'CLEAR_OBSERVATIONAL_MEMORY', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId, resourceId },
        },
        error,
      );
    }
  }

  private async retractObservationalMemoryInTransaction(
    t: TxClient,
    input: RetractObservationalMemoryInput,
  ): Promise<RetractObservationalMemoryResult> {
    const omTableName = getTableName({ indexName: OM_TABLE, schemaName: getSchemaName(this.#schema) });
    const resourceTableName = getTableName({
      indexName: TABLE_RESOURCES,
      schemaName: getSchemaName(this.#schema),
    });
    const threadTableName = getTableName({
      indexName: TABLE_THREADS,
      schemaName: getSchemaName(this.#schema),
    });
    const resourceLookupKey = this.getOMKey(null, input.resourceId);
    const threadLookupKey = this.getOMKey(input.threadId, input.resourceId);

    await this.lockThreadLifecycles(t, [input.threadId]);
    await this.lockObservationalMemoryResource(t, input.resourceId);
    const records = await t.manyOrNone<{
      id: string;
      lookupKey: string;
      scope: string;
      resourceId: string;
      threadId: string | null;
      config: unknown;
      metadata: unknown;
      observedTimezone: string | null;
    }>(
      `SELECT id, "lookupKey", scope, "resourceId", "threadId", config, metadata, "observedTimezone"
       FROM ${omTableName}
       WHERE "lookupKey" IN ($1, $2)
       ORDER BY "lookupKey" ASC, ${OM_LOCK_ORDER}
       FOR UPDATE`,
      [resourceLookupKey, threadLookupKey],
    );

    const sourceWriteSuccessor = input.sourceWriteSuccessor;
    let successorGuard: ObservationalMemorySourceWriteGuard | undefined;
    let successorRecord: (typeof records)[number] | undefined;
    if (sourceWriteSuccessor) {
      if (
        sourceWriteSuccessor.successorRecordId.length === 0 ||
        sourceWriteSuccessor.successorRecordId === sourceWriteSuccessor.predecessor.recordId ||
        sourceWriteSuccessor.predecessor.resourceId !== input.resourceId ||
        (sourceWriteSuccessor.predecessor.threadId !== null &&
          sourceWriteSuccessor.predecessor.threadId !== input.threadId)
      ) {
        throw new ObservationalMemorySourceWriteConflictError(
          'Observational memory source-write successor coordinates are invalid.',
        );
      }

      successorRecord = records.find(record => record.id === sourceWriteSuccessor.successorRecordId);
      if (successorRecord) {
        const predecessor = getSourceWriteSuccessorPredecessor(successorRecord.metadata);
        if (
          !matchesSourceWriteGuardRow(successorRecord, {
            recordId: sourceWriteSuccessor.successorRecordId,
            threadId: sourceWriteSuccessor.predecessor.threadId,
            resourceId: sourceWriteSuccessor.predecessor.resourceId,
          }) ||
          !predecessor ||
          !matchesSourceWriteGuardRow(
            {
              id: predecessor.recordId,
              threadId: predecessor.threadId,
              resourceId: predecessor.resourceId,
            },
            sourceWriteSuccessor.predecessor,
          )
        ) {
          throw new ObservationalMemorySourceWriteConflictError(
            'Observational memory source-write successor provenance does not match.',
          );
        }
        successorGuard = {
          recordId: successorRecord.id,
          threadId: successorRecord.threadId,
          resourceId: successorRecord.resourceId,
        };
      } else {
        const existingId = await t.oneOrNone<{ id: string }>(`SELECT id FROM ${omTableName} WHERE id = $1 LIMIT 1`, [
          sourceWriteSuccessor.successorRecordId,
        ]);
        if (existingId) {
          throw new ObservationalMemorySourceWriteConflictError(
            'The predetermined observational memory successor ID is already in use.',
          );
        }

        const predecessor = records.find(record =>
          matchesSourceWriteGuardRow(record, sourceWriteSuccessor.predecessor),
        );
        if (!predecessor) {
          throw new ObservationalMemorySourceWriteConflictError(
            'The captured observational memory predecessor no longer exists.',
          );
        }
        successorRecord = predecessor;
      }
    }

    if (successorGuard) {
      return {
        clearedScopes: [
          ...(records.some(record => record.lookupKey === resourceLookupKey) ? (['resource'] as const) : []),
          ...(records.some(record => record.lookupKey === threadLookupKey) ? (['thread'] as const) : []),
        ],
        clearedResourceWorkingMemory: false,
        clearedThreadMetadata: false,
        sourceWriteGuard: successorGuard,
      };
    }

    await t.none(`DELETE FROM ${omTableName} WHERE "lookupKey" IN ($1, $2)`, [resourceLookupKey, threadLookupKey]);

    const lookupKeys = new Set(records.map(record => record.lookupKey));
    const resourceRecordManagedWorkingMemoryScopes = getManagedWorkingMemoryScopes(
      records.filter(record => record.lookupKey === resourceLookupKey),
      input.managedWorkingMemoryScope,
    );
    const threadRecordManagedWorkingMemoryScopes = getManagedWorkingMemoryScopes(
      records.filter(record => record.lookupKey === threadLookupKey),
      input.managedWorkingMemoryScope,
    );
    let clearedResourceWorkingMemory = false;
    let clearedThreadMetadata = false;
    if (lookupKeys.size > 0) {
      const now = new Date().toISOString();
      if (
        resourceRecordManagedWorkingMemoryScopes.has('resource') ||
        threadRecordManagedWorkingMemoryScopes.has('resource')
      ) {
        const resource = await t.oneOrNone<{ workingMemory: string | null; metadata: unknown }>(
          `SELECT "workingMemory", metadata FROM ${resourceTableName} WHERE id = $1 FOR UPDATE`,
          [input.resourceId],
        );
        if (resource) {
          const metadata = parseMetadata(resource.metadata);
          if (hasWorkingMemorySnapshotControls(metadata)) {
            const current = readWorkingMemorySnapshot(resource.workingMemory, metadata);
            const next = retractObserverWorkingMemorySnapshot(current);
            clearedResourceWorkingMemory = next.value !== current.value;
            if (next !== current) {
              await t.none(
                `UPDATE ${resourceTableName}
                 SET "workingMemory" = $1, metadata = $2, "updatedAt" = $3, "updatedAtZ" = $4
                 WHERE id = $5`,
                [
                  next.value,
                  JSON.stringify(writeWorkingMemorySnapshotMetadata(metadata, next)),
                  now,
                  now,
                  input.resourceId,
                ],
              );
            }
          } else if (resource.workingMemory !== null) {
            await t.none(
              `UPDATE ${resourceTableName}
               SET "workingMemory" = NULL, "updatedAt" = $1, "updatedAtZ" = $2
               WHERE id = $3`,
              [now, now, input.resourceId],
            );
            clearedResourceWorkingMemory = true;
          }
        }
      }

      const resourceScopeCleared = lookupKeys.has(resourceLookupKey);
      const threadSelector = resourceScopeCleared ? `"resourceId" = $1` : `id = $1 AND "resourceId" = $2`;
      const threadSelectorValues = resourceScopeCleared ? [input.resourceId] : [input.threadId, input.resourceId];
      const workingMemorySelector = `(COALESCE(metadata::jsonb, '{}'::jsonb) ? 'workingMemory'
         OR COALESCE(metadata::jsonb->'mastra', '{}'::jsonb) ? 'workingMemory')`;
      let managedWorkingMemorySelector: string | undefined;
      if (resourceRecordManagedWorkingMemoryScopes.has('thread')) {
        managedWorkingMemorySelector = workingMemorySelector;
      } else if (threadRecordManagedWorkingMemoryScopes.has('thread')) {
        if (resourceScopeCleared) {
          threadSelectorValues.push(input.threadId);
          managedWorkingMemorySelector = `(id = $${threadSelectorValues.length} AND ${workingMemorySelector})`;
        } else {
          managedWorkingMemorySelector = workingMemorySelector;
        }
      }
      const metadataSelector = `(jsonb_typeof(metadata::jsonb->'mastra'->'om') = 'object'
         ${managedWorkingMemorySelector ? `OR ${managedWorkingMemorySelector}` : ''})`;
      const threads = await t.manyOrNone<{ id: string; title: string; metadata: unknown }>(
        `SELECT id, title, metadata FROM ${threadTableName}
         WHERE ${threadSelector} AND ${metadataSelector}
         ORDER BY id
         FOR UPDATE`,
        threadSelectorValues,
      );
      for (const thread of threads) {
        const metadata = parseMetadata(thread.metadata);
        const mastra = { ...asRecord(metadata.mastra) };
        const removedObservationalMemoryMetadata = Object.prototype.hasOwnProperty.call(mastra, 'om');
        const om = asRecord(mastra.om);
        const derivedTitle = typeof om.threadTitle === 'string' ? om.threadTitle : undefined;
        delete mastra.om;
        let nextMetadata: Record<string, unknown> = { ...metadata, mastra };
        let workingMemoryStateChanged = false;

        const clearThreadWorkingMemory =
          resourceRecordManagedWorkingMemoryScopes.has('thread') ||
          (thread.id === input.threadId && threadRecordManagedWorkingMemoryScopes.has('thread'));
        if (clearThreadWorkingMemory) {
          if (hasWorkingMemorySnapshotControls(metadata)) {
            const current = readWorkingMemorySnapshot(
              typeof metadata.workingMemory === 'string' ? metadata.workingMemory : null,
              metadata,
            );
            const next = retractObserverWorkingMemorySnapshot(current);
            if (next !== current) {
              nextMetadata = writeWorkingMemorySnapshotMetadata(nextMetadata, next);
              if (next.value === null) delete nextMetadata.workingMemory;
              else nextMetadata.workingMemory = next.value;
              workingMemoryStateChanged = true;
            }
          } else if (Object.prototype.hasOwnProperty.call(metadata, 'workingMemory')) {
            delete nextMetadata.workingMemory;
            workingMemoryStateChanged = true;
          }
        }

        if (!removedObservationalMemoryMetadata && !workingMemoryStateChanged) continue;
        await t.none(
          `UPDATE ${threadTableName}
           SET title = $1, metadata = $2, "updatedAt" = $3, "updatedAtZ" = $4
          WHERE id = $5`,
          [derivedTitle === thread.title ? '' : thread.title, JSON.stringify(nextMetadata), now, now, thread.id],
        );
        clearedThreadMetadata = true;
      }
    }

    if (sourceWriteSuccessor && successorRecord && !successorGuard) {
      const now = new Date().toISOString();
      const config =
        typeof successorRecord.config === 'string'
          ? successorRecord.config
          : JSON.stringify(successorRecord.config ?? {});
      await t.none(
        `INSERT INTO ${omTableName} (
          id, "lookupKey", scope, "resourceId", "threadId",
          "activeObservations", "activeObservationsPendingUpdate",
          "originType", config, "generationCount", "lastObservedAt", "lastObservedAtZ", "lastReflectionAt", "lastReflectionAtZ",
          "pendingMessageTokens", "totalTokensObserved", "observationTokenCount",
          "isObserving", "isReflecting", "isBufferingObservation", "isBufferingReflection", "lastBufferedAtTokens", "lastBufferedAtTime",
          "observedTimezone", metadata, "createdAt", "createdAtZ", "updatedAt", "updatedAtZ"
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29)`,
        [
          sourceWriteSuccessor.successorRecordId,
          successorRecord.lookupKey,
          successorRecord.scope,
          successorRecord.resourceId,
          successorRecord.threadId,
          '',
          null,
          'initial',
          config,
          0,
          null,
          null,
          null,
          null,
          0,
          0,
          0,
          false,
          false,
          false,
          false,
          0,
          null,
          successorRecord.observedTimezone,
          JSON.stringify({
            [OBSERVATIONAL_MEMORY_SOURCE_WRITE_SUCCESSOR_METADATA_KEY]: {
              predecessor: sourceWriteSuccessor.predecessor,
            },
          }),
          now,
          now,
          now,
          now,
        ],
      );
      successorGuard = {
        recordId: sourceWriteSuccessor.successorRecordId,
        threadId: successorRecord.threadId,
        resourceId: successorRecord.resourceId,
      };
    }

    return {
      clearedScopes: [
        ...(lookupKeys.has(resourceLookupKey) ? (['resource'] as const) : []),
        ...(lookupKeys.has(threadLookupKey) ? (['thread'] as const) : []),
      ],
      clearedResourceWorkingMemory,
      clearedThreadMetadata,
      ...(successorGuard ? { sourceWriteGuard: successorGuard } : {}),
    };
  }

  private async retractObservationalMemoryForMessageRowsInTransaction(
    t: TxClient,
    messages: ReadonlyArray<{ threadId?: string | null; resourceId?: string | null }>,
    conflictId?: string,
    managedWorkingMemoryScope?: 'thread' | 'resource',
  ): Promise<ObservationalMemoryRetractionReceipt[]> {
    const threadIds = sortedUniqueStrings(messages.map(message => message.threadId));
    const lookupKeys = threadIds.map(threadId => this.getOMKey(threadId, ''));
    const omTableName = getTableName({ indexName: OM_TABLE, schemaName: getSchemaName(this.#schema) });
    const readCurrentRecords = async (lockRows: boolean) => {
      if (lookupKeys.length === 0) return new Map<string, { id: string; resourceId: string }>();
      if (lockRows) {
        // Acquire OM row locks in canonical retired-before-live, oldest-first order
        // before selecting the head per lookupKey to match `#resolveLiveOMRow`.
        await t.none(
          `SELECT id
           FROM ${omTableName}
           WHERE "lookupKey" = ANY($1::text[])
           ORDER BY "lookupKey" ASC, ${OM_LOCK_ORDER}
           FOR UPDATE`,
          [lookupKeys],
        );
      }
      const rows = await t.manyOrNone<{
        id: string;
        lookupKey: string;
        resourceId: string;
      }>(
        `SELECT DISTINCT ON ("lookupKey") id, "lookupKey", "resourceId"
         FROM ${omTableName}
         WHERE "lookupKey" = ANY($1::text[])
         ORDER BY "lookupKey" ASC, ${OM_GENERATION_ORDER}`,
        [lookupKeys],
      );
      const current = new Map<string, { id: string; resourceId: string }>();
      for (const row of rows) {
        current.set(row.lookupKey, row);
      }
      return current;
    };

    const discoveredRecords = await readCurrentRecords(false);

    const coordinates = new Map<string, RetractObservationalMemoryInput>();
    for (const message of messages) {
      if (!message.threadId) continue;
      const resourceId = discoveredRecords.get(this.getOMKey(message.threadId, ''))?.resourceId ?? message.resourceId;
      if (!resourceId) continue;
      coordinates.set(`${resourceId}\u0000${message.threadId}`, {
        resourceId,
        threadId: message.threadId,
        ...(managedWorkingMemoryScope ? { managedWorkingMemoryScope } : {}),
      });
    }

    // Acquire the complete OM advisory set before retracting any record. A
    // retraction can lock resource/thread rows, so taking a later OM lock from
    // inside that loop would violate the global advisory-before-row order.
    await this.lockObservationalMemoryResources(
      t,
      [...coordinates.values()].map(input => input.resourceId),
    );

    const lockedRecords = await readCurrentRecords(true);
    if (
      lookupKeys.some(lookupKey => {
        const discovered = discoveredRecords.get(lookupKey);
        const locked = lockedRecords.get(lookupKey);
        return discovered?.id !== locked?.id || discovered?.resourceId !== locked?.resourceId;
      })
    ) {
      throw new MessageMutationConflictError(conflictId ?? threadIds[0] ?? 'unknown');
    }

    const receipts: ObservationalMemoryRetractionReceipt[] = [];
    for (const input of [...coordinates.values()].sort((a, b) =>
      `${a.resourceId}\u0000${a.threadId}`.localeCompare(`${b.resourceId}\u0000${b.threadId}`),
    )) {
      const result = await this.retractObservationalMemoryInTransaction(t, input);
      receipts.push({ input, result });
    }
    return receipts;
  }

  async retractObservationalMemory(input: RetractObservationalMemoryInput): Promise<RetractObservationalMemoryResult> {
    const resourceId = input.resourceId;
    const threadId = input.threadId;
    const managedWorkingMemoryScope = input.managedWorkingMemoryScope;
    const rawSuccessor = input.sourceWriteSuccessor;
    let sourceWriteSuccessor: RetractObservationalMemoryInput['sourceWriteSuccessor'];
    if (rawSuccessor !== undefined) {
      if (rawSuccessor === null || typeof rawSuccessor !== 'object') {
        throw new ObservationalMemorySourceWriteConflictError(
          'Observational memory source-write successor coordinates are invalid.',
        );
      }
      const rawPredecessor = rawSuccessor.predecessor;
      if (rawPredecessor === null || rawPredecessor === undefined || typeof rawPredecessor !== 'object') {
        throw new ObservationalMemorySourceWriteConflictError(
          'Observational memory source-write successor coordinates are invalid.',
        );
      }
      const successorRecordId = rawSuccessor.successorRecordId;
      const predRecordId = rawPredecessor.recordId;
      const predThreadId = rawPredecessor.threadId;
      const predResourceId = rawPredecessor.resourceId;
      if (
        typeof successorRecordId !== 'string' ||
        typeof predRecordId !== 'string' ||
        typeof predResourceId !== 'string' ||
        (predThreadId !== null && typeof predThreadId !== 'string')
      ) {
        throw new ObservationalMemorySourceWriteConflictError(
          'Observational memory source-write successor coordinates are invalid.',
        );
      }
      sourceWriteSuccessor = {
        successorRecordId,
        predecessor: {
          recordId: predRecordId,
          threadId: predThreadId,
          resourceId: predResourceId,
        },
      };
    }
    const explicitFence = snapshotRunFence(input.fence);
    const resolvedFence = snapshotRunFence(resolveRunFence(this, explicitFence));
    const retractionInput: RetractObservationalMemoryInput = {
      resourceId,
      threadId,
      ...(managedWorkingMemoryScope ? { managedWorkingMemoryScope } : {}),
      ...(sourceWriteSuccessor ? { sourceWriteSuccessor } : {}),
    };
    try {
      return await this.#db.client.tx(async t => {
        if (resolvedFence) {
          await assertRunFence(t, this.#runFencesTable(), resolvedFence, 'retractObservationalMemory');
        }
        return this.retractObservationalMemoryInTransaction(t, retractionInput);
      });
    } catch (error) {
      if (isRunFenceConflictError(error) || error instanceof ObservationalMemorySourceWriteConflictError) throw error;
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'RETRACT_OBSERVATIONAL_MEMORY', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { threadId: retractionInput.threadId, resourceId: retractionInput.resourceId },
        },
        error,
      );
    }
  }

  async setPendingMessageTokens(id: string, tokenCount: number): Promise<void> {
    try {
      const tableName = this.#omTableName();
      const nowStr = new Date().toISOString();
      await this.#db.client.tx(async t => {
        const row = await this.#lockOMRow(t, tableName, id);
        if (!row) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'SET_PENDING_MESSAGE_TOKENS', 'NOT_FOUND'),
            text: `Observational memory record not found: ${id}`,
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.THIRD_PARTY,
            details: { id, tokenCount },
          });
        }
        // A retired id is redirected to the head.
        const target = await this.#resolveLiveOMRow(t, tableName, row);
        await t.none(
          `UPDATE ${tableName} SET "pendingMessageTokens" = $1, "updatedAt" = $2, "updatedAtZ" = $3 WHERE id = $4`,
          [Math.round(tokenCount), nowStr, nowStr, target.id],
        );
      });
    } catch (error) {
      if (error instanceof MastraError) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'SET_PENDING_MESSAGE_TOKENS', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id, tokenCount },
        },
        error,
      );
    }
  }

  async updateObservationalMemoryConfig(input: UpdateObservationalMemoryConfigInput): Promise<void> {
    try {
      const tableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });

      // Read-modify-write under the row lock, so a concurrent writer of the
      // same config (a working-memory marker stamp) is not lost.
      await this.#db.client.tx(async t => {
        const selectResult = await t.query(`SELECT config FROM ${tableName} WHERE id = $1 FOR UPDATE`, [input.id]);

        if (selectResult.rowCount === 0) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'UPDATE_OM_CONFIG', 'NOT_FOUND'),
            text: `Observational memory record not found: ${input.id}`,
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.THIRD_PARTY,
            details: { id: input.id },
          });
        }

        const row = selectResult.rows[0];
        const existing: Record<string, unknown> = row.config
          ? typeof row.config === 'string'
            ? JSON.parse(row.config)
            : row.config
          : {};
        const merged = this.deepMergeConfig(existing, input.config);
        const nowStr = new Date().toISOString();

        await t.query(`UPDATE ${tableName} SET config = $1, "updatedAt" = $2, "updatedAtZ" = $3 WHERE id = $4`, [
          toPgJson(merged),
          nowStr,
          nowStr,
          input.id,
        ]);
      });
    } catch (error) {
      if (error instanceof MastraError) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'UPDATE_OM_CONFIG', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id: input.id },
        },
        error,
      );
    }
  }

  // ============================================
  // Async Buffering Methods
  // ============================================

  async updateBufferedObservations(input: UpdateBufferedObservationsInput): Promise<void> {
    await this.appendBufferedObservations(input);
  }

  async appendBufferedObservations(input: UpdateBufferedObservationsInput): Promise<UpdateBufferedObservationsResult> {
    try {
      const tableName = this.#omTableName();
      const nowStr = new Date().toISOString();

      const newChunk: BufferedObservationChunk = {
        id: `ombuf-${globalThis.crypto.randomUUID()}`,
        cycleId: input.chunk.cycleId,
        observations: input.chunk.observations,
        tokenCount: Math.round(input.chunk.tokenCount),
        messageIds: input.chunk.messageIds,
        messageTokens: Math.round(input.chunk.messageTokens ?? 0),
        lastObservedAt: input.chunk.lastObservedAt,
        createdAt: new Date(),
        suggestedContinuation: input.chunk.suggestedContinuation,
        currentTask: input.chunk.currentTask,
        threadTitle: input.chunk.threadTitle,
        extractedValues: input.chunk.extractedValues,
        extractionFailures: input.chunk.extractionFailures,
      };

      const fence = snapshotRunFence(resolveRunFence(this, undefined));
      return await this.#db.client.tx(async t => {
        if (fence) await assertRunFence(t, this.#runFencesTable(), fence, 'appendBufferedObservations');
        // Acquire canonical thread-lifecycle -> OM-resource advisory locks
        // before locking the OM row and thread row FOR SHARE (deadlock breaker
        // against rollbackThreadClone).
        const discovered = await t.oneOrNone<{ threadId: string | null; resourceId: string | null }>(
          `SELECT "threadId", "resourceId" FROM ${tableName} WHERE id = $1`,
          [input.id],
        );
        if (discovered?.threadId) {
          await this.lockThreadLifecycles(t, [discovered.threadId]);
        }
        if (discovered?.resourceId) {
          await this.lockObservationalMemoryResource(t, discovered.resourceId);
        }
        const row = await this.#lockOMRow(t, tableName, input.id);
        if (!row) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'UPDATE_BUFFERED_OBSERVATIONS', 'NOT_FOUND'),
            text: `Observational memory record not found: ${input.id}`,
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.THIRD_PARTY,
            details: { id: input.id },
          });
        }
        // A retired id is redirected to the head.
        const target = this.parseOMRow(await this.#resolveLiveOMRow(t, tableName, row));
        if (target.threadId) {
          const threadTableName = getTableName({
            indexName: TABLE_THREADS,
            schemaName: getSchemaName(this.#schema),
          });
          const owningThread = await t.oneOrNone<{ resourceId: string }>(
            `SELECT "resourceId" FROM ${threadTableName} WHERE id = $1 FOR SHARE`,
            [target.threadId],
          );
          if (owningThread && owningThread.resourceId !== target.resourceId) {
            throw new ObservationalMemorySourceWriteConflictError(
              'Thread ownership no longer matches the observational memory record.',
            );
          }
        }
        const existingChunks = Array.isArray(target.bufferedObservationChunks) ? target.bufferedObservationChunks : [];

        // Skip a retried append (same cycle) and a chunk the cursor already wholly covers.
        if (
          existingChunks.some(existing => existing.cycleId === input.chunk.cycleId) ||
          isBufferedChunkCoveredByCursor(input.chunk.lastObservedAt, target.lastObservedAt)
        ) {
          return { persisted: false, recordId: target.id };
        }

        // lastBufferedAtTime never moves backward (GREATEST ignores NULLs).
        const lastBufferedAtTime = input.lastBufferedAtTime ? input.lastBufferedAtTime.toISOString() : null;
        await t.none(
          `UPDATE ${tableName} SET
            "bufferedObservationChunks" = CASE
              WHEN jsonb_typeof("bufferedObservationChunks") = 'array' THEN "bufferedObservationChunks" || $1::jsonb
              ELSE $1::jsonb
            END,
            "lastBufferedAtTime" = GREATEST("lastBufferedAtTime", $2::timestamp),
            "updatedAt" = $3,
            "updatedAtZ" = $4
          WHERE id = $5`,
          [toPgJson([newChunk]), lastBufferedAtTime, nowStr, nowStr, target.id],
        );
        return { persisted: true, recordId: target.id };
      });
    } catch (error) {
      if (
        error instanceof MastraError ||
        error instanceof ObservationalMemorySourceWriteConflictError ||
        isRunFenceConflictError(error)
      ) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'UPDATE_BUFFERED_OBSERVATIONS', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id: input.id },
        },
        error,
      );
    }
  }

  async swapBufferedToActive(input: SwapBufferedToActiveInput): Promise<SwapBufferedToActiveResult> {
    try {
      const tableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });
      const nowStr = new Date().toISOString();

      const fence = snapshotRunFence(resolveRunFence(this, undefined));
      return await this.#db.client.tx(async t => {
        if (fence) await assertRunFence(t, this.#runFencesTable(), fence, 'swapBufferedToActive');
        // Lock the record: activation is computed from (and written back to) the stored state.
        const record = await this.#lockOMRow(t, tableName, input.id);
        if (!record) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'SWAP_BUFFERED_TO_ACTIVE', 'NOT_FOUND'),
            text: `Observational memory record not found: ${input.id}`,
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.THIRD_PARTY,
            details: { id: input.id },
          });
        }

        const emptyResult: SwapBufferedToActiveResult = {
          chunksActivated: 0,
          messageTokensActivated: 0,
          observationTokensActivated: 0,
          messagesActivated: 0,
          activatedCycleIds: [],
          activatedMessageIds: [],
        };
        // A retired record is frozen: activation reports it and writes nothing.
        if (record.supersededBy) return { ...emptyResult, retired: true };

        // Activation always works on the stored list, so a chunk appended after the caller read
        // the record is never dropped. Caller-provided chunks only override token weights.
        let persistedChunks: BufferedObservationChunk[] = [];
        if (record.bufferedObservationChunks) {
          try {
            const parsed =
              typeof record.bufferedObservationChunks === 'string'
                ? JSON.parse(record.bufferedObservationChunks)
                : record.bufferedObservationChunks;
            persistedChunks = Array.isArray(parsed) ? parsed : [];
          } catch {
            persistedChunks = [];
          }
        }
        const refreshedWeights = new Map(
          (Array.isArray(input.bufferedChunks) ? input.bufferedChunks : []).map(c => [c.id, c.messageTokens]),
        );
        const chunks = persistedChunks.map(c =>
          refreshedWeights.has(c.id) ? { ...c, messageTokens: refreshedWeights.get(c.id)! } : c,
        );

        if (chunks.length === 0) {
          return emptyResult;
        }

        // Calculate target message tokens to activate based on new formula:
        // retentionFloor = threshold * (1 - ratio) represents tokens to keep as raw messages
        // targetMessageTokens = max(0, currentPending - retentionFloor) represents tokens to activate
        const retentionFloor = input.messageTokensThreshold * (1 - input.activationRatio);
        const targetMessageTokens = Math.max(0, input.currentPendingTokens - retentionFloor);

        // Find the closest chunk boundary to the target, biased over (prefer removing
        // slightly more than the target so remaining context lands at or below retentionFloor).
        // Track both best-over and best-under boundaries so we can fall back to under
        // if the over boundary would overshoot by too much.
        let cumulativeMessageTokens = 0;
        let chunksToActivate = 0;
        let bestOverBoundary = 0;
        let bestOverTokens = 0;
        let bestUnderBoundary = 0;
        let bestUnderTokens = 0;

        for (let i = 0; i < chunks.length; i++) {
          cumulativeMessageTokens += chunks[i]!.messageTokens ?? 0;
          const boundary = i + 1;

          if (cumulativeMessageTokens >= targetMessageTokens) {
            // Over or equal — track the closest (lowest) over boundary
            if (bestOverBoundary === 0 || cumulativeMessageTokens < bestOverTokens) {
              bestOverBoundary = boundary;
              bestOverTokens = cumulativeMessageTokens;
            }
          } else if (cumulativeMessageTokens > bestUnderTokens) {
            // Under — track the closest (highest) under boundary

            bestUnderBoundary = boundary;
            bestUnderTokens = cumulativeMessageTokens;
          }
        }

        // Safeguard: if the over boundary would eat into more than 95% of the
        // retention floor, fall back to the best under boundary instead.
        // This prevents edge cases where a large chunk overshoots dramatically.
        // When forceMaxActivation is set (above blockAfter), still prefer the over
        // boundary, but never if it would leave fewer than the smaller of 1000
        // tokens or the retention floor remaining.
        const maxOvershoot = retentionFloor * 0.95;
        const overshoot = bestOverTokens - targetMessageTokens;
        const remainingAfterOver = input.currentPendingTokens - bestOverTokens;
        const remainingAfterUnder = input.currentPendingTokens - bestUnderTokens;
        // When activationRatio ≈ 1.0, retentionFloor is 0 and minRemaining becomes 0 — intentional for "activate everything" configs.
        const minRemaining = Math.min(1000, retentionFloor);

        if (input.forceMaxActivation && bestOverBoundary > 0 && remainingAfterOver >= minRemaining) {
          chunksToActivate = bestOverBoundary;
        } else if (bestOverBoundary > 0 && overshoot <= maxOvershoot && remainingAfterOver >= minRemaining) {
          chunksToActivate = bestOverBoundary;
        } else if (bestUnderBoundary > 0 && remainingAfterUnder >= minRemaining) {
          chunksToActivate = bestUnderBoundary;
        } else if (bestOverBoundary > 0) {
          // All boundaries are over and exceed the safeguard — still activate
          // the closest over boundary (better than nothing)
          chunksToActivate = bestOverBoundary;
        } else {
          chunksToActivate = 1;
        }

        // Split chunks
        const activatedChunks = chunks.slice(0, chunksToActivate);
        const remainingChunks = persistedChunks.slice(chunksToActivate);

        // Combine activated observations
        const activatedContent = activatedChunks.map(c => c.observations).join('\n\n');
        const activatedTokens = Math.round(activatedChunks.reduce((sum, c) => sum + c.tokenCount, 0));
        const activatedMessageTokens = Math.round(activatedChunks.reduce((sum, c) => sum + (c.messageTokens ?? 0), 0));
        const activatedMessageCount = activatedChunks.reduce((sum, c) => sum + c.messageIds.length, 0);
        const activatedCycleIds = activatedChunks.map(c => c.cycleId).filter((id): id is string => !!id);
        const activatedMessageIds = activatedChunks.flatMap(c => c.messageIds ?? []);

        // Derive lastObservedAt from the latest activated chunk, or use provided value
        const latestChunk = activatedChunks[activatedChunks.length - 1];
        const lastObservedAt =
          input.lastObservedAt ?? (latestChunk?.lastObservedAt ? new Date(latestChunk.lastObservedAt) : new Date());
        // The stored cursor never moves backward (a sync observation may already be past this chunk).
        const lastObservedAtStr = maxObservationCursor(record.lastObservedAtZ, lastObservedAt)!.toISOString();

        // NOTE: We intentionally do NOT add message IDs to observedMessageIds during buffered activation.
        // Buffered chunks represent observations of messages as they were at buffering time.
        // With streaming, messages grow after buffering, so we rely on lastObservedAt for filtering.
        // New content after lastObservedAt will be picked up in subsequent observations.

        // Atomic conditional update — the WHERE clause ensures chunks haven't already
        // been swapped by a concurrent run. If another run cleared the chunks first,
        // this UPDATE matches 0 rows and we return early with chunksActivated: 0.
        // Include message boundary delimiter for cache stability.
        const boundary = `\n\n--- message boundary (${lastObservedAt.toISOString()}) ---\n\n`;
        const updateResult = await t.query(
          `UPDATE ${tableName} SET
          "activeObservations" = CASE
            WHEN "activeObservations" IS NOT NULL AND "activeObservations" != ''
            THEN "activeObservations" || $10 || $1
            ELSE $1
          END,
          "observationTokenCount" = COALESCE("observationTokenCount", 0) + $2,
          "pendingMessageTokens" = GREATEST(0, COALESCE("pendingMessageTokens", 0) - $3),
          "bufferedObservationChunks" = $4,
          "lastObservedAt" = $5,
          "lastObservedAtZ" = $6,
          "updatedAt" = $7,
          "updatedAtZ" = $8
        WHERE id = $9
          AND "supersededBy" IS NULL
          AND "bufferedObservationChunks" IS NOT NULL
          AND "bufferedObservationChunks"::text != '[]'`,
          [
            activatedContent,
            activatedTokens,
            activatedMessageTokens,
            remainingChunks.length > 0 ? toPgJson(remainingChunks) : null,
            lastObservedAtStr,
            lastObservedAtStr,
            nowStr,
            nowStr,
            input.id,
            boundary,
          ],
        );

        if (updateResult.rowCount === 0) {
          return emptyResult;
        }

        // Use hints from the most recent activated chunk only — stale hints from older chunks are discarded
        const latestChunkHints = activatedChunks[activatedChunks.length - 1];

        return {
          chunksActivated: activatedChunks.length,
          messageTokensActivated: activatedMessageTokens,
          observationTokensActivated: activatedTokens,
          messagesActivated: activatedMessageCount,
          activatedCycleIds,
          activatedMessageIds,
          observations: activatedContent,
          perChunk: activatedChunks.map(c => ({
            cycleId: c.cycleId ?? '',
            messageTokens: c.messageTokens ?? 0,
            observationTokens: c.tokenCount,
            messageCount: c.messageIds.length,
            observations: c.observations,
          })),
          suggestedContinuation: latestChunkHints?.suggestedContinuation ?? undefined,
          currentTask: latestChunkHints?.currentTask ?? undefined,
        };
      });
    } catch (error) {
      if (
        error instanceof MastraError ||
        error instanceof ObservationalMemorySourceWriteConflictError ||
        isRunFenceConflictError(error)
      ) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'SWAP_BUFFERED_TO_ACTIVE', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id: input.id },
        },
        error,
      );
    }
  }

  async updateBufferedReflection(input: UpdateBufferedReflectionInput): Promise<void> {
    try {
      const tableName = getTableName({
        indexName: OM_TABLE,
        schemaName: getSchemaName(this.#schema),
      });
      const nowStr = new Date().toISOString();

      // Append reflection to existing buffered content
      const result = await this.#fenced(undefined, 'updateBufferedReflection', q =>
        q.query(
          `UPDATE ${tableName} SET
          "bufferedReflection" = CASE 
            WHEN "bufferedReflection" IS NOT NULL AND "bufferedReflection" != '' 
            THEN "bufferedReflection" || E'\\n\\n' || $1
            ELSE $1
          END,
          "bufferedReflectionTokens" = COALESCE("bufferedReflectionTokens", 0) + $2,
          "bufferedReflectionInputTokens" = COALESCE("bufferedReflectionInputTokens", 0) + $3,
          "reflectedObservationLineCount" = $4,
          "updatedAt" = $5,
          "updatedAtZ" = $6
        WHERE id = $7`,
          [
            input.reflection,
            Math.round(input.tokenCount),
            Math.round(input.inputTokenCount),
            input.reflectedObservationLineCount,
            nowStr,
            nowStr,
            input.id,
          ],
        ),
      );

      if (result.rowCount === 0) {
        throw new MastraError({
          id: createStorageErrorId('PG', 'UPDATE_BUFFERED_REFLECTION', 'NOT_FOUND'),
          text: `Observational memory record not found: ${input.id}`,
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id: input.id },
        });
      }
    } catch (error) {
      if (
        error instanceof MastraError ||
        error instanceof ObservationalMemorySourceWriteConflictError ||
        isRunFenceConflictError(error)
      ) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'UPDATE_BUFFERED_REFLECTION', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id: input.id },
        },
        error,
      );
    }
  }

  async swapBufferedReflectionToActive(input: SwapBufferedReflectionToActiveInput): Promise<ObservationalMemoryRecord> {
    try {
      const { currentRecord } = input;
      const tableName = this.#omTableName();
      const fence = snapshotRunFence(resolveRunFence(this, undefined));

      // Serialize buffered reflection rollovers under the same OM-resource
      // advisory lock used by `createReflectionGeneration`, cursor reset,
      // retraction, and conditional thread erasure so rollovers cannot insert
      // unlocked successors while those lifecycle operations hold the lock.
      return await this.#db.client.tx(async t => {
        if (fence) await assertRunFence(t, this.#runFencesTable(), fence, 'swapBufferedReflectionToActive');
        await this.lockObservationalMemoryResource(t, currentRecord.resourceId);
        const row = await this.#lockOMRow(t, tableName, currentRecord.id);
        if (!row) return currentRecord;
        // A retired snapshot creates nothing; the caller adopts the head.
        if (row.supersededBy) return this.parseOMRow(await this.#resolveLiveOMRow(t, tableName, row));
        const stored = this.parseOMRow(row);

        const bufferedReflection = stored.bufferedReflection || '';
        if (!bufferedReflection) {
          throw new MastraError({
            id: createStorageErrorId('PG', 'SWAP_BUFFERED_REFLECTION_TO_ACTIVE', 'NO_CONTENT'),
            text: 'No buffered reflection to swap',
            domain: ErrorDomain.STORAGE,
            category: ErrorCategory.USER,
            details: { id: currentRecord.id },
          });
        }
        // Only appends may have happened since the caller's snapshot; a rewrite invalidates the
        // reflected line count.
        if (!isAppendOnlySince(stored.activeObservations, currentRecord.activeObservations)) {
          return stored;
        }
        // A concurrent writer may have extended the buffer and the reflected line count.
        if (!isBufferedReflectionUnchangedSince(stored, currentRecord)) return stored;

        // Split current activeObservations by the recorded boundary.
        // Lines 0..reflectedLineCount were reflected on → replaced by bufferedReflection.
        // Lines after reflectedLineCount were added after reflection started → kept as-is.
        const reflectedLineCount = stored.reflectedObservationLineCount ?? 0;
        const unreflectedContent = (stored.activeObservations || '')
          .split('\n')
          .slice(reflectedLineCount)
          .join('\n')
          .trim();
        const newObservations = unreflectedContent
          ? `${bufferedReflection}\n\n${unreflectedContent}`
          : bufferedReflection;
        // tokenCount is computed by the processor from its snapshot; add tokens appended since.
        const tokenCount =
          input.tokenCount +
          Math.max(0, (stored.observationTokenCount ?? 0) - (currentRecord.observationTokenCount ?? 0));

        const newRecord = await this.#rollOverOMRow(
          t,
          tableName,
          stored.id,
          newObservations,
          tokenCount,
          input.newRecordId,
        );

        // Clear buffered reflection state on the retired record.
        const nowStr = new Date().toISOString();
        await t.none(
          `UPDATE ${tableName} SET
          "bufferedReflection" = NULL,
          "bufferedReflectionTokens" = NULL,
          "bufferedReflectionInputTokens" = NULL,
          "reflectedObservationLineCount" = NULL,
          "updatedAt" = $1,
          "updatedAtZ" = $2
        WHERE id = $3`,
          [nowStr, nowStr, stored.id],
        );
        return withBufferedReflectionVerified(newRecord, currentRecord);
      });
    } catch (error) {
      if (
        error instanceof MastraError ||
        error instanceof ObservationalMemorySourceWriteConflictError ||
        isRunFenceConflictError(error)
      ) {
        throw error;
      }
      throw new MastraError(
        {
          id: createStorageErrorId('PG', 'SWAP_BUFFERED_REFLECTION_TO_ACTIVE', 'FAILED'),
          domain: ErrorDomain.STORAGE,
          category: ErrorCategory.THIRD_PARTY,
          details: { id: input.currentRecord.id },
        },
        error,
      );
    }
  }
}
