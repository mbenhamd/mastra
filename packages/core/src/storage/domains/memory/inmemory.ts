import { withBufferedReflectionVerified } from '@internal/core/memory';
import { MessageList } from '../../../agent/message-list';
import type { MastraDBMessage, StorageThreadType } from '../../../memory/types';
import { normalizePerPage, calculatePagination } from '../../base';
import { matchesRunFence, resolveRunFence, RunFenceConflictError } from '../../run-fencing';
import type { RunFence } from '../../run-fencing';
import type {
  StorageMessageType,
  StorageResourceType,
  ThreadOrderBy,
  ThreadSortDirection,
  StorageListMessagesInput,
  StorageListMessagesByResourceIdInput,
  StorageListMessagesOutput,
  StorageListThreadsInput,
  StorageListThreadsOutput,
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
  UpdateActiveObservationsResult,
  UpdateBufferedObservationsInput,
  UpdateBufferedObservationsResult,
  UpdateBufferedReflectionInput,
  SwapBufferedToActiveInput,
  SwapBufferedToActiveResult,
  SwapBufferedReflectionToActiveInput,
  CreateReflectionGenerationInput,
  ObservationalMemoryWriteGuard,
  ObservationalMemorySourceWriteGuard,
  ObservationalMemorySourceWriteSuccessor,
  MessageDeletionSessionLeaseFence,
  ObservationalMemoryRetractionReceipt,
  RetractObservationalMemoryInput,
  RetractObservationalMemoryResult,
  ConditionalThreadErasureInput,
  ConditionalThreadErasureResult,
  UpdateObservationalMemoryConfigInput,
  ApplyWorkingMemoryUpdateInput,
  WorkingMemorySnapshot,
  WorkingMemorySnapshotInput,
  StorageThreadToResourceWorkingMemoryTransitionPreparation,
  StorageTransitionThreadToResourceWorkingMemoryInput,
  StorageTransitionThreadToResourceWorkingMemoryOutput,
  StorageMutateThreadWithWorkingMemoryInput,
  StorageMutateThreadWithWorkingMemoryOutput,
} from '../../types';
import {
  filterByDateRange,
  jsonValueEquals,
  safelyParseJSON,
  storageMessageMatchesMetadataFilter,
  validateStorageMetadataFilter,
} from '../../utils';
import { HarnessStorageLeaseConflictError, HarnessStorageSessionClosedError } from '../harness/base';
import { inMemoryHarnessSessionKey } from '../inmemory-db';
import type { InMemoryDB } from '../inmemory-db';
import {
  assertObservationalMemoryClearExpectation,
  MemoryStorage,
  ObservationalMemorySourceWriteConflictError,
} from './base';
import type { EmptyThreadRollbackCondition, PendingSignalEnqueueResult } from './base';
import {
  assertActiveObservationsApplied,
  compareObservationalMemoryHeadOrder,
  isAppendOnlySince,
  isBufferedChunkCoveredByCursor,
  isBufferedReflectionUnchangedSince,
  maxObservationCursor,
  planReflectionGenerationText,
} from './observational-memory-lifecycle';
import {
  assertNotQueueThreadId,
  isQueueThreadId,
  pendingQueueThreadId,
  queuedQueueThreadId,
  takenQueueThreadId,
} from './queue-thread';

import {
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
  WorkingMemoryValidationError,
} from './working-memory-snapshot';

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function cloneResourceMetadataBoundary(
  metadata: Record<string, unknown> | undefined,
  freezeWorkingMemoryControl = false,
): Record<string, unknown> | undefined {
  // Same isolation as thread metadata: callers must not be able to mutate
  // stored resource metadata through a returned nested object.
  return cloneThreadMetadataBoundary(metadata, freezeWorkingMemoryControl);
}

function cloneThreadMetadataBoundary(
  metadata: Record<string, unknown> | undefined,
  freezeWorkingMemoryControl = false,
): Record<string, unknown> | undefined {
  if (metadata === undefined) return undefined;
  const clone = cloneMemoryBoundaryValue(metadata);
  if (!isRecord(metadata.mastra)) return clone;
  const mastra = cloneMemoryBoundaryValue({ ...metadata.mastra });
  if (Object.prototype.hasOwnProperty.call(metadata.mastra, 'workingMemory')) {
    const control = structuredClone(metadata.mastra.workingMemory);
    mastra.workingMemory = freezeWorkingMemoryControl ? freezeMemoryBoundaryValue(control) : control;
  }
  clone.mastra = mastra;
  return clone;
}

function cloneThreadBoundary(thread: StorageThreadType, freezeWorkingMemoryControl = true): StorageThreadType {
  return {
    ...thread,
    metadata: cloneThreadMetadataBoundary(thread.metadata, freezeWorkingMemoryControl),
    createdAt: new Date(thread.createdAt),
    updatedAt: new Date(thread.updatedAt),
  };
}

function cloneResourceBoundary(resource: StorageResourceType, freezeWorkingMemoryControl = true): StorageResourceType {
  return {
    ...resource,
    metadata: cloneResourceMetadataBoundary(resource.metadata, freezeWorkingMemoryControl),
    createdAt: new Date(resource.createdAt),
    updatedAt: new Date(resource.updatedAt),
  };
}

function isPlainBoundaryObject(value: object): boolean {
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function cloneMemoryBoundaryValue<T>(value: T, seen = new WeakMap<object, unknown>()): T {
  if (typeof value !== 'object' || value === null) return value;
  const cached = seen.get(value);
  if (cached !== undefined) return cached as T;
  if (value instanceof Date) return new Date(value.getTime()) as T;
  if (value instanceof RegExp) {
    const clone = new RegExp(value.source, value.flags);
    clone.lastIndex = value.lastIndex;
    seen.set(value, clone);
    return clone as T;
  }
  if (value instanceof Map) {
    const clone = new Map();
    seen.set(value, clone);
    for (const [k, v] of value.entries()) {
      clone.set(cloneMemoryBoundaryValue(k, seen), cloneMemoryBoundaryValue(v, seen));
    }
    return clone as T;
  }
  if (value instanceof Set) {
    const clone = new Set();
    seen.set(value, clone);
    for (const item of value.values()) {
      clone.add(cloneMemoryBoundaryValue(item, seen));
    }
    return clone as T;
  }
  if (typeof Buffer !== 'undefined' && Buffer.isBuffer(value)) {
    const clone = Buffer.from(value);
    seen.set(value, clone);
    return clone as T;
  }
  if (ArrayBuffer.isView(value)) {
    const copy = value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength);
    const Ctor = value.constructor as new (buf: ArrayBufferLike) => unknown;
    const clone = new Ctor(copy);
    seen.set(value, clone);
    return clone as T;
  }
  if (value instanceof ArrayBuffer) {
    const clone = value.slice(0);
    seen.set(value, clone);
    return clone as T;
  }
  if (Array.isArray(value)) {
    const clone: unknown[] = [];
    seen.set(value, clone);
    for (const nested of value) clone.push(cloneMemoryBoundaryValue(nested, seen));
    return clone as T;
  }
  // In-memory boundary containers are JSON-like, but can hold live model instances and callbacks.
  // Keep those opaque runtime values usable while isolating every mutable plain data container around them.
  if (!isPlainBoundaryObject(value)) return value;

  const clone = Object.create(Object.getPrototypeOf(value)) as Record<string, unknown>;
  seen.set(value, clone);
  for (const key of Object.keys(value)) {
    Object.defineProperty(clone, key, {
      configurable: true,
      enumerable: true,
      writable: true,
      value: cloneMemoryBoundaryValue((value as Record<string, unknown>)[key], seen),
    });
  }
  return clone as T;
}

function freezeMemoryBoundaryValue<T>(value: T, seen = new WeakSet<object>()): T {
  if (typeof value !== 'object' || value === null || seen.has(value)) return value;
  if (!Array.isArray(value) && !(value instanceof Date) && !isPlainBoundaryObject(value)) return value;

  seen.add(value);
  for (const nested of Object.values(value)) freezeMemoryBoundaryValue(nested, seen);
  return Object.freeze(value);
}

function cloneObservationalMemoryBoundary(record: ObservationalMemoryRecord, freeze = true): ObservationalMemoryRecord {
  const clone = cloneMemoryBoundaryValue(record);
  return freeze ? freezeMemoryBoundaryValue(clone) : clone;
}

function preserveGovernedThreadMetadata(
  current: Record<string, unknown> | undefined,
  proposed: Record<string, unknown> | undefined,
  next: Record<string, unknown>,
): Record<string, unknown> {
  const currentValue = typeof current?.workingMemory === 'string' ? current.workingMemory : null;
  assertWorkingMemorySnapshotUnchanged({
    currentValue,
    currentMetadata: current,
    proposedValue: proposed?.workingMemory,
    proposedValueProvided: proposed !== undefined && Object.prototype.hasOwnProperty.call(proposed, 'workingMemory'),
    proposedMetadata: proposed,
  });
  if (!current || !hasWorkingMemorySnapshotControls(current)) return next;

  const preserved = preserveWorkingMemorySnapshotControls(current, next);
  if (current !== undefined && Object.prototype.hasOwnProperty.call(current, 'workingMemory')) {
    preserved.workingMemory = current.workingMemory;
  } else {
    delete preserved.workingMemory;
  }
  return preserved;
}

function replaceThreadMetadataPreservingWorkingMemory(
  current: Record<string, unknown> | undefined,
  proposed: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (current === undefined && proposed === undefined) return undefined;
  const next = proposed ?? {};
  return preserveGovernedThreadMetadata(current, proposed, next);
}

function mergeThreadMetadataPreservingWorkingMemory(
  current: Record<string, unknown> | undefined,
  update: Record<string, unknown>,
): Record<string, unknown> {
  const existing = current ?? {};
  const merged = { ...existing, ...update };
  const existingMastra = isRecord(existing.mastra) ? existing.mastra : {};
  const updateMastra = isRecord(update.mastra) ? update.mastra : {};
  if (Object.keys(existingMastra).length > 0 || Object.keys(updateMastra).length > 0) {
    merged.mastra = { ...existingMastra, ...updateMastra };
  }
  return preserveGovernedThreadMetadata(current, update, merged);
}

function mergeObservationalThreadMetadata(
  current: Record<string, unknown> | undefined,
  update: Record<string, unknown>,
): Record<string, unknown> {
  const existing = current ?? {};
  const existingMastra = isRecord(existing.mastra) ? existing.mastra : {};
  const updateMastra = isRecord(update.mastra) ? update.mastra : {};
  if (!Object.prototype.hasOwnProperty.call(updateMastra, 'om')) return existing;
  return { ...existing, mastra: { ...existingMastra, om: updateMastra.om } };
}

function isObservationalMemoryMarkerPart(part: unknown): boolean {
  if (typeof part !== 'object' || part === null) return false;
  const type = (part as { type?: unknown }).type;
  if (typeof type !== 'string') return false;
  return (
    type === 'data-om-activation' || type.startsWith('data-om-observation-') || type.startsWith('data-om-buffering-')
  );
}

function stripObservationalMemoryMarkersFromContent(rawContent: string): { changed: boolean; content: string } {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawContent);
  } catch {
    return { changed: false, content: rawContent };
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    return { changed: false, content: rawContent };
  }
  const parts = (parsed as { parts?: unknown }).parts;
  if (!Array.isArray(parts)) {
    return { changed: false, content: rawContent };
  }
  const filtered = parts.filter(part => !isObservationalMemoryMarkerPart(part));
  if (filtered.length === parts.length) {
    return { changed: false, content: rawContent };
  }
  return {
    changed: true,
    content: JSON.stringify({ ...(parsed as Record<string, unknown>), parts: filtered }),
  };
}

function hasObservationalMemoryActivity(record: ObservationalMemoryRecord): boolean {
  return (
    record.lastObservedAt !== undefined ||
    record.supersededBy != null ||
    record.generationCount > 0 ||
    record.isObserving === true ||
    record.isReflecting === true ||
    record.isBufferingObservation === true ||
    record.isBufferingReflection === true ||
    record.lastBufferedAtTime != null ||
    (record.lastBufferedAtTokens ?? 0) > 0 ||
    (Array.isArray(record.bufferedObservationChunks) && record.bufferedObservationChunks.length > 0) ||
    (typeof record.bufferedReflection === 'string' && record.bufferedReflection.length > 0) ||
    record.activeObservations.length > 0
  );
}

/**
 * The working-memory scopes the retracted records manage. A record with no
 * marker at all (written before the marker existed) counts as `fallback` when
 * the caller's policy names one; an explicit `null` marker means the observer
 * did not manage working memory and is never overridden.
 */
function getManagedWorkingMemoryScopes(
  records: readonly ObservationalMemoryRecord[],
  fallback?: 'thread' | 'resource',
): Set<'thread' | 'resource'> {
  const scopes = new Set<'thread' | 'resource'>();
  for (const record of records) {
    const config: unknown = record.config;
    // Only a readable config object without the marker key is a pre-marker
    // record the policy fallback may reach (as in PG).
    if (typeof config !== 'object' || config === null || Array.isArray(config)) continue;
    const marked = (config as Record<string, unknown>)._managedWorkingMemoryScope;
    const scope =
      marked === 'thread' || marked === 'resource'
        ? marked
        : Object.prototype.hasOwnProperty.call(config, '_managedWorkingMemoryScope')
          ? undefined
          : fallback;
    if (scope) scopes.add(scope);
  }
  return scopes;
}

function removeObservationalMemoryMetadata(
  metadata: Record<string, unknown> | undefined,
  clearWorkingMemory: boolean,
): {
  metadata: Record<string, unknown>;
  removed: boolean;
  derivedTitle?: string;
} {
  const current = metadata ?? {};
  const cleaned = { ...current };
  let removed = false;
  if (clearWorkingMemory && Object.prototype.hasOwnProperty.call(cleaned, 'workingMemory')) {
    delete cleaned.workingMemory;
    removed = true;
  }

  if (!isRecord(current.mastra) || !isRecord(current.mastra.om)) {
    return { metadata: cleaned, removed };
  }

  const om = current.mastra.om;
  const mastra = { ...current.mastra };
  const derivedTitle = typeof om.threadTitle === 'string' ? om.threadTitle : undefined;
  delete mastra.om;
  return {
    metadata: { ...cleaned, mastra },
    removed: true,
    ...(derivedTitle === undefined ? {} : { derivedTitle }),
  };
}

const OBSERVATIONAL_MEMORY_SOURCE_WRITE_SUCCESSOR_METADATA_KEY = 'sourceWriteSuccessor';

function getSourceWriteSuccessorPredecessor(
  record: ObservationalMemoryRecord,
): ObservationalMemorySourceWriteGuard | undefined {
  const metadata = isRecord(record.metadata) ? record.metadata : undefined;
  const successor = metadata?.[OBSERVATIONAL_MEMORY_SOURCE_WRITE_SUCCESSOR_METADATA_KEY];
  if (!isRecord(successor) || !isRecord(successor.predecessor)) return undefined;
  const predecessor = successor.predecessor;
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

function matchesSourceWriteGuard(
  record: ObservationalMemoryRecord,
  guard: ObservationalMemorySourceWriteGuard,
): boolean {
  return record.id === guard.recordId && record.threadId === guard.threadId && record.resourceId === guard.resourceId;
}

function matchesSourceWriteGuardValues(
  left: ObservationalMemorySourceWriteGuard,
  right: ObservationalMemorySourceWriteGuard,
): boolean {
  return left.recordId === right.recordId && left.threadId === right.threadId && left.resourceId === right.resourceId;
}

function matchesSourceWriteSuccessor(
  record: ObservationalMemoryRecord,
  successor: ObservationalMemorySourceWriteSuccessor,
  input: RetractObservationalMemoryInput,
): boolean {
  const predecessor = getSourceWriteSuccessorPredecessor(record);
  return (
    record.id === successor.successorRecordId &&
    record.threadId === successor.predecessor.threadId &&
    record.resourceId === input.resourceId &&
    predecessor !== undefined &&
    matchesSourceWriteGuardValues(predecessor, successor.predecessor)
  );
}

const utf8Encoder = new TextEncoder();

function compareUtf8Bytes(left: string, right: string): number {
  if (left === right) return 0;
  const a = utf8Encoder.encode(left);
  const b = utf8Encoder.encode(right);
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    if (a[i]! !== b[i]!) return a[i]! - b[i]!;
  }
  return a.length - b.length;
}

function serializeTimestampKey(value: Date | string | undefined | null): string | null {
  if (value === undefined || value === null) return null;
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? 'Invalid Date' : String(value.getTime());
  return String(value);
}

function snapshotRunFence(fence: RunFence | undefined): RunFence | undefined {
  return fence ? { runId: fence.runId, generation: fence.generation, ownerId: fence.ownerId } : undefined;
}

function snapshotFenceCeiling(
  ceiling: { runId: string; maxGeneration: number } | undefined,
): { runId: string; maxGeneration: number } | undefined {
  return ceiling ? { runId: ceiling.runId, maxGeneration: ceiling.maxGeneration } : undefined;
}

/**
 * Pure structural snapshot of own enumerable data properties without ever
 * invoking `toJSON()` or prototype getters. Used for reentrancy verification.
 */
function snapshotOwnData(value: unknown, seen = new WeakMap<object, unknown>()): unknown {
  if (value === null || typeof value !== 'object') return value;
  const cached = seen.get(value);
  if (cached !== undefined) return cached;
  if (value instanceof Date) return new Date(value.getTime());
  if (Array.isArray(value)) {
    const copy: unknown[] = [];
    seen.set(value, copy);
    for (let i = 0; i < value.length; i++) {
      const desc = Object.getOwnPropertyDescriptor(value, i);
      copy.push(desc && 'value' in desc ? snapshotOwnData(desc.value, seen) : undefined);
    }
    return copy;
  }
  const copy: Record<string, unknown> = Object.create(null);
  seen.set(value, copy);
  for (const key of Object.keys(value)) {
    const desc = Object.getOwnPropertyDescriptor(value, key);
    if (desc && 'value' in desc) {
      copy[key] = snapshotOwnData(desc.value, seen);
    } else if (desc) {
      copy[key] = desc.get;
    }
  }
  return copy;
}

function ownDataEquals(left: unknown, right: unknown, seen = new WeakMap<object, WeakSet<object>>()): boolean {
  if (Object.is(left, right)) return true;
  if (left === null || right === null || typeof left !== 'object' || typeof right !== 'object') return false;
  if (left instanceof Date || right instanceof Date) {
    return left instanceof Date && right instanceof Date && Object.is(left.getTime(), right.getTime());
  }
  const seenRight = seen.get(left);
  if (seenRight?.has(right)) return true;
  if (seenRight) seenRight.add(right);
  else seen.set(left, new WeakSet([right]));

  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) return false;
    for (let i = 0; i < left.length; i++) {
      const lDesc = Object.getOwnPropertyDescriptor(left, i);
      const rDesc = Object.getOwnPropertyDescriptor(right, i);
      const lVal = lDesc && 'value' in lDesc ? lDesc.value : undefined;
      const rVal = rDesc && 'value' in rDesc ? rDesc.value : undefined;
      if (!ownDataEquals(lVal, rVal, seen)) return false;
    }
    return true;
  }

  const leftKeys = Object.keys(left);
  const rightKeys = Object.keys(right);
  if (leftKeys.length !== rightKeys.length) return false;
  for (const key of leftKeys) {
    if (!Object.prototype.hasOwnProperty.call(right, key)) return false;
    const lDesc = Object.getOwnPropertyDescriptor(left, key);
    const rDesc = Object.getOwnPropertyDescriptor(right, key);
    const lVal = lDesc && 'value' in lDesc ? lDesc.value : lDesc?.get;
    const rVal = rDesc && 'value' in rDesc ? rDesc.value : rDesc?.get;
    if (!ownDataEquals(lVal, rVal, seen)) return false;
  }
  return true;
}

function cloneOmConfigBoundary(config: Record<string, unknown> | undefined): Record<string, unknown> {
  if (config === null || typeof config !== 'object') return config as unknown as Record<string, unknown>;
  if (Array.isArray(config)) return cloneMemoryBoundaryValue(config);
  const copy: Record<string, unknown> = {};
  for (const key of Object.keys(config)) {
    copy[key] = cloneMemoryBoundaryValue(config[key]);
  }
  return copy;
}

type MessageRow = InMemoryDB['messages'] extends Map<string, infer Row> ? Row : never;

function compareSignalRows(a: MessageRow, b: MessageRow): number {
  const byCreatedAt = new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime();
  if (byCreatedAt !== 0) return byCreatedAt;
  return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

function toStorageMessage(message: MastraDBMessage): StorageMessageType {
  return {
    id: message.id,
    thread_id: message.threadId || '',
    content: JSON.stringify(message.content),
    role: message.role || 'user',
    type: message.type || 'text',
    createdAt: message.createdAt,
    resourceId: message.resourceId || null,
  };
}

export class InMemoryMemory extends MemoryStorage {
  override readonly supportsPartialThreadUpdate: boolean = true;
  readonly supportsObservationalMemory = true;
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
  readonly supportsObservationalMemoryHistorySearch = true;
  override readonly supportsPendingSignals: boolean = true;
  private db: InMemoryDB;

  constructor({ db }: { db: InMemoryDB }) {
    super();
    this.db = db;
  }

  override get pendingSignalsSharedAcrossProcesses(): boolean {
    return false;
  }

  private withMemoryStateRollback<T>(enabled: boolean, operation: () => T): T {
    if (!enabled) return operation();

    const threads = new Map([...this.db.threads].map(([key, value]) => [key, cloneThreadBoundary(value, true)]));
    const messages = new Map([...this.db.messages].map(([key, value]) => [key, cloneMemoryBoundaryValue(value)]));
    const resources = new Map([...this.db.resources].map(([key, value]) => [key, cloneResourceBoundary(value, true)]));
    const observationalMemory = new Map(
      [...this.db.observationalMemory].map(([key, value]) => [
        key,
        value.map(record => cloneObservationalMemoryBoundary(record, false)),
      ]),
    );
    const signalRunIds = new Map(this.db.signalRunIds);
    const threadGenerations = new Map(this.db.memoryThreadGenerations);
    const observationalGenerations = new Map(this.db.memoryObservationalGenerations);
    const restore = <K, V>(target: Map<K, V>, snapshot: Map<K, V>) => {
      target.clear();
      for (const [key, value] of snapshot) target.set(key, value);
    };

    try {
      return operation();
    } catch (error) {
      restore(this.db.signalRunIds, signalRunIds);
      restore(this.db.threads, threads);
      restore(this.db.messages, messages);
      restore(this.db.resources, resources);
      restore(this.db.observationalMemory, observationalMemory);
      restore(this.db.memoryThreadGenerations, threadGenerations);
      restore(this.db.memoryObservationalGenerations, observationalGenerations);
      throw error;
    }
  }

  async dangerouslyClearAll(): Promise<void> {
    this.db.threads.clear();
    this.db.messages.clear();
    this.db.signalRunIds.clear();
    this.db.resources.clear();
    this.db.observationalMemory.clear();
    this.db.memoryThreadGenerations.clear();
    this.db.memoryObservationalGenerations.clear();
    this.db.runFences.clear();
  }

  // Fence checks and the writes they guard run without awaiting in between,
  // which makes each fenced write atomic on the single JS thread.

  supportsRunFencing(): boolean {
    return true;
  }

  private assertFence(explicit: RunFence | undefined, operation: string): void {
    const fence = resolveRunFence(this, explicit);
    if (fence && !matchesRunFence(this.db.runFences.get(fence.runId), fence)) {
      throw new RunFenceConflictError(fence, operation);
    }
  }

  private assertFenceCeiling(
    ceiling: { runId: string; maxGeneration: number } | undefined,
    resolvedFence: RunFence | undefined,
    operation: string,
  ): void {
    if (!ceiling) return;
    if (
      typeof ceiling.runId !== 'string' ||
      ceiling.runId.trim().length === 0 ||
      !Number.isSafeInteger(ceiling.maxGeneration) ||
      ceiling.maxGeneration < 1
    ) {
      throw new RunFenceConflictError(
        { runId: ceiling.runId ?? '', generation: ceiling.maxGeneration, ownerId: '' },
        operation,
      );
    }
    if (resolvedFence && resolvedFence.runId === ceiling.runId && resolvedFence.generation > ceiling.maxGeneration) {
      throw new RunFenceConflictError(resolvedFence, operation);
    }
    const current = this.db.runFences.get(ceiling.runId);
    if (current && current.generation > ceiling.maxGeneration) {
      throw new RunFenceConflictError(
        { runId: ceiling.runId, generation: ceiling.maxGeneration, ownerId: '' },
        operation,
      );
    }
  }

  async raiseRunFence(fence: RunFence): Promise<boolean> {
    const current = this.db.runFences.get(fence.runId);
    if (!current || current.generation < fence.generation) {
      this.db.runFences.set(fence.runId, { generation: fence.generation, ownerId: fence.ownerId });
      return true;
    }
    return matchesRunFence(current, fence);
  }

  // This store has no retention, so there is no `retiredAt` to set; retiring
  // only reports whether `fence` is still current.
  async retireRunFence(fence: RunFence): Promise<boolean> {
    return matchesRunFence(this.db.runFences.get(fence.runId), fence);
  }

  private rotateThreadGeneration(threadId: string): string {
    const generation = crypto.randomUUID();
    this.db.memoryThreadGenerations.set(threadId, generation);
    return generation;
  }

  private rotateObservationalMemoryGeneration(recordId: string): string {
    const generation = crypto.randomUUID();
    this.db.memoryObservationalGenerations.set(recordId, generation);
    return generation;
  }

  private forgetObservationalMemoryGenerations(records: readonly ObservationalMemoryRecord[]): void {
    for (const record of records) this.db.memoryObservationalGenerations.delete(record.id);
  }

  async getThreadById({
    threadId,
    resourceId,
  }: {
    threadId: string;
    resourceId?: string;
  }): Promise<StorageThreadType | null> {
    const thread = this.db.threads.get(threadId);
    if (!thread || (resourceId !== undefined && thread.resourceId !== resourceId)) return null;
    return cloneThreadBoundary(thread);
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
    this.assertFence(fence, 'saveThread');
    const current = this.db.threads.get(thread.id);
    if (ifNotExists && current) {
      if (creationReceipt) {
        creationReceipt.created = false;
        creationReceipt.status = 'existing';
      }
      return cloneThreadBoundary(current);
    }
    if (observationalMemorySourceWriteGuard) {
      this.assertSourceWriteGuardForThread(observationalMemorySourceWriteGuard, thread.id, thread.resourceId);
      if (current && current.resourceId !== observationalMemorySourceWriteGuard.resourceId) {
        throw new ObservationalMemorySourceWriteConflictError();
      }
    }
    if (current) {
      assertGovernedThreadResourceUnchanged({
        currentResourceId: current.resourceId,
        currentMetadata: current.metadata,
        proposedResourceId: thread.resourceId,
      });
    }
    const proposedMetadata = replaceThreadMetadataPreservingWorkingMemory(current?.metadata, thread.metadata);
    const metadata = hasWorkingMemorySnapshotControls(current?.metadata)
      ? proposedMetadata
      : reincarnateWorkingMemorySnapshotMetadata(proposedMetadata);
    const stored = cloneThreadBoundary({ ...thread, metadata }, true);
    this.db.threads.set(thread.id, stored);
    this.rotateThreadGeneration(thread.id);
    if (creationReceipt) {
      creationReceipt.created = !current;
      creationReceipt.status = !current ? 'created' : 'existing';
    }
    return cloneThreadBoundary(stored);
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
    this.assertFence(fence, 'updateThread');
    const thread = this.db.threads.get(id);

    if (!thread) {
      throw new Error(`Thread with id ${id} not found`);
    }
    if (observationalMemorySourceWriteGuard) {
      this.assertSourceWriteGuardForThread(observationalMemorySourceWriteGuard, id, thread.resourceId);
    }

    const mergedMetadata =
      metadata === undefined ? thread.metadata : mergeThreadMetadataPreservingWorkingMemory(thread.metadata, metadata);
    const nextMetadata = hasWorkingMemorySnapshotControls(thread.metadata)
      ? mergedMetadata
      : reincarnateWorkingMemorySnapshotMetadata(mergedMetadata);
    const updated = cloneThreadBoundary(
      {
        ...thread,
        ...(title === undefined ? {} : { title }),
        ...(metadata === undefined ? {} : { metadata: nextMetadata }),
        updatedAt: new Date(),
      },
      true,
    );
    this.db.threads.set(id, updated);
    this.rotateThreadGeneration(id);
    return cloneThreadBoundary(updated);
  }

  private deleteThreadSignals(threadId: string): void {
    this.db.signalRunIds.delete(threadId);
    const queues = new Set([
      pendingQueueThreadId(threadId),
      takenQueueThreadId(threadId),
      queuedQueueThreadId(threadId),
    ]);
    this.db.messages.forEach((message, id) => {
      if (queues.has(message.thread_id)) this.db.messages.delete(id);
    });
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
    this.assertFence(fence, 'deleteThread');
    if (isQueueThreadId(threadId)) return;
    const thread = this.db.threads.get(threadId);
    if (onlyIfEmptyForRun) {
      if (!thread) return;
      if (thread.resourceId !== onlyIfEmptyForRun.resourceId) return;
      if (
        onlyIfEmptyForRun.createdAt !== undefined &&
        new Date(thread.createdAt).getTime() !== onlyIfEmptyForRun.createdAt.getTime()
      ) {
        return;
      }
      if (
        onlyIfEmptyForRun.updatedAt !== undefined &&
        new Date(thread.updatedAt).getTime() !== onlyIfEmptyForRun.updatedAt.getTime()
      ) {
        return;
      }
      if (onlyIfEmptyForRun.title !== undefined && (thread.title ?? '') !== onlyIfEmptyForRun.title) {
        return;
      }
      if (
        onlyIfEmptyForRun.metadata !== undefined &&
        !jsonValueEquals(thread.metadata ?? {}, onlyIfEmptyForRun.metadata)
      ) {
        return;
      }
      const currentSignalRun = this.db.signalRunIds.get(threadId) ?? null;
      if (currentSignalRun !== null && currentSignalRun !== onlyIfEmptyForRun.runId) return;
      const ownedThreadIds = new Set([
        threadId,
        pendingQueueThreadId(threadId),
        takenQueueThreadId(threadId),
        queuedQueueThreadId(threadId),
      ]);
      for (const msg of this.db.messages.values()) {
        if (ownedThreadIds.has(msg.thread_id)) return;
      }
      this.withMemoryStateRollback(true, () => {
        this.db.signalRunIds.delete(threadId);
        this.db.threads.delete(threadId);
        this.db.memoryThreadGenerations.delete(threadId);
      });
      return;
    }
    let committedRetraction: ObservationalMemoryRetractionReceipt | undefined;

    this.withMemoryStateRollback(true, () => {
      this.deleteThreadSignals(threadId);
      this.db.threads.delete(threadId);
      this.db.memoryThreadGenerations.delete(threadId);

      this.db.messages.forEach((msg, key) => {
        if (msg.thread_id === threadId) {
          this.db.messages.delete(key);
        }
      });

      const coordinate = thread?.resourceId
        ? { resourceId: thread.resourceId, threadId }
        : this.resolveObservationalMemoryRetractionInput(threadId);
      const input = coordinate
        ? { ...coordinate, ...(managedWorkingMemoryScope ? { managedWorkingMemoryScope } : {}) }
        : undefined;
      if (input) {
        const result = this.retractObservationalMemoryState(input);
        committedRetraction = { input, result };
      }
    });

    if (committedRetraction) observationalMemoryRetractions?.push(committedRetraction);
  }

  override async eraseThreadConditionally(
    input: ConditionalThreadErasureInput,
  ): Promise<ConditionalThreadErasureResult> {
    // Capture immutable coordinates up front so a reentrant `decide` callback
    // cannot swap targets mid-operation.
    const threadId = input.threadId;
    const resourceId = input.resourceId;
    const explicitFence = snapshotRunFence(input.fence);
    const fenceCeiling = snapshotFenceCeiling(input.fenceCeiling);
    const decide = input.decide;
    assertNotQueueThreadId(threadId, 'eraseThreadConditionally');

    if (!threadId || threadId.trim().length === 0) {
      throw new Error('Conditional thread erasure requires a non-empty threadId.');
    }
    if (!resourceId || resourceId.trim().length === 0) {
      throw new Error('Conditional thread erasure requires a non-empty resourceId.');
    }
    // Snapshot the resolved fence by value so a reentrant `decide` callback
    // cannot mutate an ambient RunFence object to defeat post-callback validation.
    const resolvedFence = snapshotRunFence(resolveRunFence(this, explicitFence));
    if (resolvedFence && !matchesRunFence(this.db.runFences.get(resolvedFence.runId), resolvedFence)) {
      throw new RunFenceConflictError(resolvedFence, 'eraseThreadConditionally');
    }
    this.assertFenceCeiling(fenceCeiling, resolvedFence, 'eraseThreadConditionally');

    return this.withMemoryStateRollback(true, () => {
      const threadKey = this.getObservationalMemoryKey(threadId, resourceId);
      const resourceKey = this.getObservationalMemoryKey(null, resourceId);
      const omRecords = this.db.observationalMemory.get(threadKey) ?? [];
      const resourceOmRecords = this.db.observationalMemory.get(resourceKey) ?? [];
      for (const omRecord of omRecords) {
        if (omRecord.resourceId !== resourceId) {
          throw new ObservationalMemorySourceWriteConflictError(
            'Observational memory thread owner does not match resourceId.',
          );
        }
      }

      const rawThread = this.db.threads.get(threadId);
      if (rawThread && rawThread.resourceId !== resourceId) {
        throw new ObservationalMemorySourceWriteConflictError('Thread owner does not match resourceId.');
      }
      const rawResource = this.db.resources.get(resourceId);
      const initialThreadGeneration = this.db.memoryThreadGenerations.get(threadId);
      const initialThreadData = rawThread ? snapshotOwnData(rawThread) : null;
      const initialResourceData = rawResource ? snapshotOwnData(rawResource) : null;
      const snapshotOmList = (records: readonly ObservationalMemoryRecord[]) => ({
        data: snapshotOwnData(records),
        entries: records.map(record => ({
          ref: record,
          id: record.id,
          generation: this.db.memoryObservationalGenerations.get(record.id),
        })),
      });
      const initialOmSnapshot = snapshotOmList(omRecords);
      const initialResourceOmSnapshot = snapshotOmList(resourceOmRecords);

      const lockedMessages = [...this.db.messages.values()]
        .filter(message => message.thread_id === threadId)
        .sort((left, right) => compareUtf8Bytes(left.id, right.id));
      const lockedMessageIds = new Set(lockedMessages.map(message => message.id));
      const initialMessageSnapshots = lockedMessages.map(message => ({
        ref: message,
        id: message.id,
        threadId: message.thread_id,
        resourceId: message.resourceId ?? null,
        role: message.role,
        type: message.type,
        createdAt: serializeTimestampKey(message.createdAt),
        content: snapshotOwnData(message.content),
      }));

      const snapshotMessages = lockedMessages.map(message => {
        let parsed: unknown;
        if (typeof message.content === 'string') {
          try {
            parsed = JSON.parse(message.content);
          } catch {
            parsed = undefined;
          }
        } else {
          parsed = cloneMemoryBoundaryValue(message.content);
        }
        return {
          id: message.id,
          rawContent: cloneMemoryBoundaryValue(message.content),
          content: parsed,
          resourceId: message.resourceId ?? null,
        };
      });

      const decision = decide({
        thread: rawThread ? cloneThreadBoundary(rawThread) : null,
        rawThreadMetadata: rawThread ? cloneMemoryBoundaryValue(rawThread.metadata) : undefined,
        messages: snapshotMessages,
        observationalMemory: {
          exists: omRecords.length > 0,
          hasObservedCursor: omRecords.some(record => record.lastObservedAt !== undefined),
        },
      });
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
      // Materialize all decision fields once before final revalidation so
      // property getters on `decision` cannot mutate state or fences afterwards.
      const decisionAction = decision.action;
      const decisionDeleteMessageIds = decision.deleteMessageIds;
      const decisionRetractOm = decision.retractObservationalMemory === true;
      const decisionManagedWmScope = decision.managedWorkingMemoryScope;
      if (decisionAction !== 'noop' && decisionAction !== 'delete-messages' && decisionAction !== 'erase-thread') {
        throw new Error(`Conditional thread erasure received invalid action "${String(decisionAction)}".`);
      }
      if (
        decisionDeleteMessageIds !== undefined &&
        (!Array.isArray(decisionDeleteMessageIds) || decisionDeleteMessageIds.some(id => typeof id !== 'string'))
      ) {
        throw new Error('Conditional thread erasure deleteMessageIds must be an array of strings.');
      }
      const deleteMessageIds = [...new Set(decisionDeleteMessageIds ?? [])];

      // Revalidate locked state (using pure own-data equality with zero `toJSON`
      // invocations), then verify the captured resolved fence and ceiling LAST
      // before any mutation executes.
      const currentOmRecords = this.db.observationalMemory.get(threadKey) ?? [];
      const currentResourceOmRecords = this.db.observationalMemory.get(resourceKey) ?? [];
      const currentThread = this.db.threads.get(threadId);
      const currentResource = this.db.resources.get(resourceId);
      const currentMessages = [...this.db.messages.values()]
        .filter(message => message.thread_id === threadId)
        .sort((left, right) => compareUtf8Bytes(left.id, right.id));
      const omListUnchanged = (
        current: readonly ObservationalMemoryRecord[],
        snap: ReturnType<typeof snapshotOmList>,
      ) =>
        current.length === snap.entries.length &&
        current.every((record, idx) => {
          const entry = snap.entries[idx]!;
          return (
            record === entry.ref &&
            record.id === entry.id &&
            this.db.memoryObservationalGenerations.get(record.id) === entry.generation
          );
        }) &&
        ownDataEquals(current, snap.data);
      const omUnchanged = omListUnchanged(currentOmRecords, initialOmSnapshot);
      const resourceOmUnchanged = omListUnchanged(currentResourceOmRecords, initialResourceOmSnapshot);
      const threadUnchanged =
        currentThread === rawThread &&
        this.db.memoryThreadGenerations.get(threadId) === initialThreadGeneration &&
        ownDataEquals(currentThread ?? null, initialThreadData);
      const resourceUnchanged =
        currentResource === rawResource && ownDataEquals(currentResource ?? null, initialResourceData);
      const messagesUnchanged =
        currentMessages.length === initialMessageSnapshots.length &&
        currentMessages.every((message, idx) => {
          const snap = initialMessageSnapshots[idx]!;
          return (
            message === snap.ref &&
            message.id === snap.id &&
            message.thread_id === snap.threadId &&
            (message.resourceId ?? null) === snap.resourceId &&
            message.role === snap.role &&
            message.type === snap.type &&
            serializeTimestampKey(message.createdAt) === snap.createdAt &&
            ownDataEquals(message.content, snap.content)
          );
        });
      if (resolvedFence && !matchesRunFence(this.db.runFences.get(resolvedFence.runId), resolvedFence)) {
        throw new RunFenceConflictError(resolvedFence, 'eraseThreadConditionally');
      }
      this.assertFenceCeiling(fenceCeiling, resolvedFence, 'eraseThreadConditionally');
      if (!threadUnchanged || !resourceUnchanged || !omUnchanged || !resourceOmUnchanged || !messagesUnchanged) {
        throw new ObservationalMemorySourceWriteConflictError(
          'Thread state changed reentrantly during conditional thread erasure.',
        );
      }

      for (const messageId of deleteMessageIds) {
        if (!lockedMessageIds.has(messageId)) {
          throw new Error(`Conditional thread erasure requested deletion of unknown message "${messageId}".`);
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
        if (decisionRetractOm) {
          const retraction = this.retractObservationalMemoryState({
            resourceId,
            threadId,
            ...(decisionManagedWmScope ? { managedWorkingMemoryScope: decisionManagedWmScope } : {}),
          });
          clearedScopes = retraction.clearedScopes;
          clearedResourceWorkingMemory = retraction.clearedResourceWorkingMemory;
          clearedThreadMetadata = retraction.clearedThreadMetadata;
          // Re-verify fences after retraction inside the rollback scope so
          // metadata getters invoked during retraction cannot advance fences.
          if (resolvedFence && !matchesRunFence(this.db.runFences.get(resolvedFence.runId), resolvedFence)) {
            throw new RunFenceConflictError(resolvedFence, 'eraseThreadConditionally');
          }
          this.assertFenceCeiling(fenceCeiling, resolvedFence, 'eraseThreadConditionally');
        }
        for (const messageId of deleteMessageIds) {
          this.db.messages.delete(messageId);
        }
        if (deleteMessageIds.length > 0 && rawThread) {
          this.rotateThreadGeneration(threadId);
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

      if (lockedMessages.length > 0 && deleteMessageIds.length !== lockedMessages.length) {
        throw new Error('Cannot erase thread while non-deleted messages remain.');
      }

      let clearedScopes: Array<'resource' | 'thread'> = [];
      let clearedResourceWorkingMemory = false;
      let clearedThreadMetadata = false;
      if (decisionRetractOm) {
        const retraction = this.retractObservationalMemoryState({
          resourceId,
          threadId,
          ...(decisionManagedWmScope ? { managedWorkingMemoryScope: decisionManagedWmScope } : {}),
        });
        clearedScopes = retraction.clearedScopes;
        clearedResourceWorkingMemory = retraction.clearedResourceWorkingMemory;
        clearedThreadMetadata = retraction.clearedThreadMetadata;
        if (resolvedFence && !matchesRunFence(this.db.runFences.get(resolvedFence.runId), resolvedFence)) {
          throw new RunFenceConflictError(resolvedFence, 'eraseThreadConditionally');
        }
        this.assertFenceCeiling(fenceCeiling, resolvedFence, 'eraseThreadConditionally');
      } else if (omRecords.length > 0) {
        this.forgetObservationalMemoryGenerations(omRecords);
        this.db.observationalMemory.delete(threadKey);
        clearedScopes = ['thread'];
      }

      for (const messageId of deleteMessageIds) {
        this.db.messages.delete(messageId);
      }
      this.deleteThreadSignals(threadId);
      const deletedThread = rawThread !== undefined;
      if (deletedThread) {
        this.db.threads.delete(threadId);
        this.db.memoryThreadGenerations.delete(threadId);
      }
      return {
        deletedThread,
        deletedMessageIds: deleteMessageIds,
        clearedScopes,
        clearedResourceWorkingMemory,
        clearedThreadMetadata,
      };
    });
  }

  async listMessages({
    threadId,
    resourceId: optionalResourceId,
    include,
    filter,
    perPage: perPageInput,
    page = 0,
    orderBy,
  }: StorageListMessagesInput): Promise<StorageListMessagesOutput> {
    const metadataFilter = validateStorageMetadataFilter(filter?.metadata);
    // Normalize threadId to array
    const threadIds = Array.isArray(threadId) ? threadId : [threadId];

    if (threadIds.length === 0 || threadIds.some(id => !id.trim())) {
      throw new Error('threadId must be a non-empty string or array of non-empty strings');
    }
    for (const id of threadIds) assertNotQueueThreadId(id, 'listMessages');

    const threadIdSet = new Set(threadIds);

    const { field, direction } = this.parseOrderBy(orderBy, 'ASC');

    // Normalize perPage for query (false → MAX_SAFE_INTEGER, 0 → 0, undefined → 40)
    const perPage = normalizePerPage(perPageInput, 40);

    if (page < 0) {
      throw new Error('page must be >= 0');
    }

    // Prevent unreasonably large page values that could cause performance issues
    const maxOffset = Number.MAX_SAFE_INTEGER / 2;
    if (page * perPage > maxOffset) {
      throw new Error('page value too large');
    }

    // Calculate offset from page
    const { offset, perPage: perPageForResponse } = calculatePagination(page, perPageInput, perPage);

    // When perPage is 0 with no includes, there's nothing to return.
    if (perPage === 0 && (!include || include.length === 0)) {
      return { messages: [], total: 0, page, perPage: perPageForResponse, hasMore: false };
    }

    // Step 1: Get messages matching threadId(s) and optionally resourceId
    let threadMessages = Array.from(this.db.messages.values()).filter(msg => {
      // Message must be in one of the specified threads
      if (threadIdSet && !threadIdSet.has(msg.thread_id)) return false;
      // If optionalResourceId provided, message must match it
      if (optionalResourceId && msg.resourceId !== optionalResourceId) return false;
      return true;
    });

    // Apply date filtering
    threadMessages = filterByDateRange(threadMessages, (msg: any) => new Date(msg.createdAt), filter?.dateRange);
    threadMessages = threadMessages.filter(message =>
      storageMessageMatchesMetadataFilter(message.content, metadataFilter),
    );

    // Sort thread messages before pagination
    threadMessages.sort((a: any, b: any) => {
      const isDateField = field === 'createdAt' || field === 'updatedAt';
      const aValue = isDateField ? new Date(a[field]).getTime() : a[field];
      const bValue = isDateField ? new Date(b[field]).getTime() : b[field];

      if (typeof aValue === 'number' && typeof bValue === 'number') {
        return direction === 'ASC' ? aValue - bValue : bValue - aValue;
      }
      return direction === 'ASC'
        ? String(aValue).localeCompare(String(bValue))
        : String(bValue).localeCompare(String(aValue));
    });

    // Get total count of thread messages (for pagination metadata). When
    // perPage is 0, the count query is skipped so the response total is 0.
    const totalThreadMessages = perPage === 0 ? 0 : threadMessages.length;

    // Apply pagination to thread messages. When perPage is 0, skip the main
    // pagination entirely so only included messages are returned.
    const paginatedThreadMessages = perPage === 0 ? [] : threadMessages.slice(offset, offset + perPage);

    // Convert paginated thread messages to MastraDBMessage
    const messages: MastraDBMessage[] = [];
    const messageIds = new Set<string>();

    for (const msg of paginatedThreadMessages) {
      const convertedMessage = this.parseStoredMessage(msg);
      messages.push(convertedMessage);
      messageIds.add(msg.id);
    }

    // Step 2: Add included messages with context (if any), excluding duplicates.
    // The main filter above treats an empty resourceId as "no resource scope", so the
    // include lookup is given the same meaning instead of scoping to the empty string.
    for (const message of this.resolveIncludedMessages({ include, resourceId: optionalResourceId || undefined })) {
      if (messageIds.has(message.id)) continue;
      messages.push(this.parseStoredMessage(message));
      messageIds.add(message.id);
    }

    // Sort all messages (paginated + included) for final output
    messages.sort((a: any, b: any) => {
      const isDateField = field === 'createdAt' || field === 'updatedAt';
      const aValue = isDateField ? new Date(a[field]).getTime() : a[field];
      const bValue = isDateField ? new Date(b[field]).getTime() : b[field];

      if (typeof aValue === 'number' && typeof bValue === 'number') {
        return direction === 'ASC' ? aValue - bValue : bValue - aValue;
      }
      return direction === 'ASC'
        ? String(aValue).localeCompare(String(bValue))
        : String(bValue).localeCompare(String(aValue));
    });

    // Calculate hasMore
    let hasMore;
    if (perPage === 0) {
      // perPage=0 fast path skips pagination entirely
      hasMore = false;
    } else if (metadataFilter) {
      hasMore = offset + paginatedThreadMessages.length < totalThreadMessages;
    } else if (include && include.length > 0) {
      // Include can return matching messages beyond the pagination window, so there are no
      // more pages once every matching message has been returned. Included messages that
      // don't match the query aren't part of the total, so they don't count.
      const matchingIds = new Set(threadMessages.map(m => m.id));
      const allMatchingReturned = messages.filter(m => matchingIds.has(m.id)).length >= totalThreadMessages;
      hasMore = !allMatchingReturned && offset + perPage < totalThreadMessages;
    } else {
      // Standard pagination: check if there are more pages
      hasMore = offset + perPage < totalThreadMessages;
    }

    return {
      messages,
      total: totalThreadMessages,
      page,
      perPage: perPageForResponse,
      hasMore,
    };
  }

  /**
   * Resolves `include` entries to their target message plus the requested context window.
   * The thread is discovered from the target message itself so cross-thread includes work,
   * but the resource scope of the query is always honoured: when a `resourceId` is given,
   * neither the target nor its neighbours may belong to another resource.
   */
  private resolveIncludedMessages({
    include,
    resourceId,
  }: {
    include: StorageListMessagesInput['include'];
    resourceId?: string;
  }): StorageMessageType[] {
    if (!include || include.length === 0) return [];

    const resolved: StorageMessageType[] = [];
    const resolvedIds = new Set<string>();
    const hasResourceScope = resourceId !== undefined;

    for (const includeItem of include) {
      // Found by message id, so without a resource scope a queued row named here is returned as stored.
      const targetMessage = this.db.messages.get(includeItem.id);
      if (!targetMessage) continue;
      if (hasResourceScope && targetMessage.resourceId !== resourceId) continue;

      const contextWindow = Array.from(this.db.messages.values())
        .filter(
          msg => msg.thread_id === targetMessage.thread_id && (!hasResourceScope || msg.resourceId === resourceId),
        )
        .sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime());

      const targetIndex = contextWindow.findIndex(msg => msg.id === includeItem.id);
      if (targetIndex === -1) continue;

      const startIndex = Math.max(0, targetIndex - (includeItem.withPreviousMessages ?? 0));
      const endIndex = targetIndex + (includeItem.withNextMessages ?? 0) + 1;

      for (const message of contextWindow.slice(startIndex, endIndex)) {
        if (resolvedIds.has(message.id)) continue;
        resolved.push(message);
        resolvedIds.add(message.id);
      }
    }

    return resolved;
  }

  async listMessagesByResourceId({
    resourceId,
    include,
    filter,
    perPage: perPageInput,
    page = 0,
    orderBy,
  }: StorageListMessagesByResourceIdInput): Promise<StorageListMessagesOutput> {
    const metadataFilter = validateStorageMetadataFilter(filter?.metadata);
    const { field, direction } = this.parseOrderBy(orderBy, 'ASC');

    // Normalize perPage for query (false → MAX_SAFE_INTEGER, 0 → 0, undefined → 40)
    const perPage = normalizePerPage(perPageInput, 40);

    if (page < 0) {
      throw new Error('page must be >= 0');
    }

    // Prevent unreasonably large page values that could cause performance issues
    const maxOffset = Number.MAX_SAFE_INTEGER / 2;
    if (page * perPage > maxOffset) {
      throw new Error('page value too large');
    }

    const { offset, perPage: perPageForResponse } = calculatePagination(page, perPageInput, perPage);

    // Get all messages matching the resourceId (across all threads)
    let messages = Array.from(this.db.messages.values()).filter(msg => msg.resourceId === resourceId);

    // Apply date filtering
    messages = filterByDateRange(messages, (msg: any) => new Date(msg.createdAt), filter?.dateRange);
    messages = messages.filter(message => storageMessageMatchesMetadataFilter(message.content, metadataFilter));

    // Sort messages
    messages.sort((a: any, b: any) => {
      const isDateField = field === 'createdAt' || field === 'updatedAt';
      const aValue = isDateField ? new Date(a[field]).getTime() : a[field];
      const bValue = isDateField ? new Date(b[field]).getTime() : b[field];

      if (typeof aValue === 'number' && typeof bValue === 'number') {
        return direction === 'ASC' ? aValue - bValue : bValue - aValue;
      }
      return direction === 'ASC'
        ? String(aValue).localeCompare(String(bValue))
        : String(bValue).localeCompare(String(aValue));
    });

    // Get total count for pagination
    const total = messages.length;

    // Apply pagination
    const paginatedMessages = messages.slice(offset, offset + perPage);

    const hasMore = offset + paginatedMessages.length < total;

    // Add included messages with context, excluding duplicates. The include lookup is
    // scoped to this resource, so it can never pull in another resource's messages.
    const paginatedIds = new Set(paginatedMessages.map(m => m.id));
    const includedMessages = this.resolveIncludedMessages({ include, resourceId }).filter(
      message => !paginatedIds.has(message.id),
    );

    const list = new MessageList().add(
      [...paginatedMessages, ...includedMessages].map(m => this.parseStoredMessage(m)),
      'memory',
    );

    // Sort all messages (paginated + included) for final output
    const finalMessages = list.get.all.db();
    finalMessages.sort((a: any, b: any) => {
      const isDateField = field === 'createdAt' || field === 'updatedAt';
      const aValue = isDateField ? new Date(a[field]).getTime() : a[field];
      const bValue = isDateField ? new Date(b[field]).getTime() : b[field];

      if (typeof aValue === 'number' && typeof bValue === 'number') {
        return direction === 'ASC' ? aValue - bValue : bValue - aValue;
      }
      return direction === 'ASC'
        ? String(aValue).localeCompare(String(bValue))
        : String(bValue).localeCompare(String(aValue));
    });

    return {
      messages: finalMessages,
      total,
      page,
      perPage: perPageForResponse,
      hasMore,
    };
  }

  protected parseStoredMessage(message: StorageMessageType): MastraDBMessage {
    const { resourceId, content, role, thread_id, createdAt, ...rest } = message;

    // Parse content using safelyParseJSON utility
    let parsedContent = safelyParseJSON(content);

    // If the result is a plain string (V1 format), wrap it in V2 structure
    if (typeof parsedContent === 'string') {
      parsedContent = {
        format: 2,
        content: parsedContent,
        parts: [{ type: 'text', text: parsedContent }],
      };
    }

    return {
      ...rest,
      threadId: thread_id,
      ...(message.resourceId && { resourceId: message.resourceId }),
      content: parsedContent,
      role: role as MastraDBMessage['role'],
      createdAt: new Date(createdAt),
    } satisfies MastraDBMessage;
  }

  async listMessagesById({ messageIds }: { messageIds: string[] }): Promise<{ messages: MastraDBMessage[] }> {
    // Queued rows come back too, with their reserved `threadId`; no read by id filters them.
    const rawMessages = messageIds
      .map(id => this.db.messages.get(id))
      .filter((message): message is MessageRow => !!message);

    const list = new MessageList().add(
      rawMessages.map(m => this.parseStoredMessage(m)),
      'memory',
    );
    return { messages: list.get.all.db() };
  }

  async saveMessages(args: {
    messages: MastraDBMessage[];
    observationalMemorySourceWriteGuard?: ObservationalMemorySourceWriteGuard;
    requireUnobservedObservationalMemory?: boolean;
    fence?: RunFence;
  }): Promise<{ messages: MastraDBMessage[] }> {
    // Snapshot options, fence, guard, and serialized message payloads up front
    // so getters or content `toJSON()` hooks cannot mutate state, advance the
    // run fence, or trigger observation between validation and persistence, and
    // so serialization failures never leave partial writes behind.
    const rawMessages = Array.from(args.messages);
    const explicitFence = snapshotRunFence(args.fence);
    const rawGuard = args.observationalMemorySourceWriteGuard;
    const sourceWriteGuard = rawGuard
      ? { recordId: rawGuard.recordId, threadId: rawGuard.threadId, resourceId: rawGuard.resourceId }
      : undefined;
    const requireUnobserved = args.requireUnobservedObservationalMemory === true;
    if (requireUnobserved && !sourceWriteGuard) {
      throw new ObservationalMemorySourceWriteConflictError(
        'requireUnobservedObservationalMemory requires an observationalMemorySourceWriteGuard.',
      );
    }

    const prepared: Array<{
      storageMessage: StorageMessageType;
      returnMessage: MastraDBMessage;
      threadId: string | undefined;
      resourceId: string | null | undefined;
    }> = [];
    for (const message of rawMessages) {
      const id = message.id;
      const threadId = message.threadId;
      assertNotQueueThreadId(threadId, 'saveMessages');
      const resourceId = message.resourceId;
      const role = message.role;
      const type = message.type;
      const createdAt = new Date(message.createdAt);
      // Simulate error handling for testing - check before saving
      if (id === 'error-message' || resourceId === null) {
        throw new Error('Simulated error for testing');
      }
      const serializedContent = JSON.stringify(message.content);
      const parsedContent = serializedContent === undefined ? undefined : JSON.parse(serializedContent);
      prepared.push({
        storageMessage: {
          id,
          thread_id: threadId || '',
          content: serializedContent,
          role: role || 'user',
          type: type || 'text',
          createdAt,
          resourceId: resourceId || null,
        },
        returnMessage: {
          ...message,
          id,
          threadId,
          ...(resourceId !== undefined ? { resourceId } : {}),
          role,
          type,
          createdAt: new Date(createdAt.getTime()),
          content: parsedContent,
        },
        threadId,
        resourceId,
      });
    }

    // Validate fence and guard synchronously right before mutating state so
    // nothing in message serialization or option getters can invalidate them.
    this.assertFence(explicitFence, 'saveMessages');

    // Keep this validation synchronous with the mutation below. The source
    // fence authorizes an existing record, including archived generations;
    // it intentionally does not require the record to remain current.
    if (sourceWriteGuard) {
      const record = this.findObservationalMemoryRecordById(sourceWriteGuard.recordId);
      if (
        !record ||
        record.threadId !== sourceWriteGuard.threadId ||
        record.resourceId !== sourceWriteGuard.resourceId ||
        prepared.some(item => item.resourceId !== sourceWriteGuard.resourceId) ||
        (sourceWriteGuard.threadId !== null && prepared.some(item => item.threadId !== sourceWriteGuard.threadId)) ||
        prepared.some(item => {
          if (!item.threadId) return true;
          const thread = this.db.threads.get(item.threadId);
          return !thread || thread.resourceId !== sourceWriteGuard.resourceId;
        })
      ) {
        throw new ObservationalMemorySourceWriteConflictError();
      }
      if (requireUnobserved && hasObservationalMemoryActivity(record)) {
        throw new ObservationalMemorySourceWriteConflictError(
          'Observational memory record has already observed or buffered messages.',
        );
      }
    }

    // Update thread timestamps for each unique threadId
    const threadIds = new Set(prepared.map(item => item.threadId).filter((id): id is string => Boolean(id)));
    for (const threadId of threadIds) {
      const thread = this.db.threads.get(threadId);
      if (thread) {
        thread.updatedAt = new Date();
        this.rotateThreadGeneration(threadId);
      }
    }

    for (const item of prepared) {
      this.db.messages.set(item.storageMessage.id, item.storageMessage);
    }

    const list = new MessageList().add(
      prepared.map(item => item.returnMessage),
      'memory',
    );
    return { messages: list.get.all.db() };
  }

  async updateMessages(args: {
    messages: (Partial<MastraDBMessage> & { id: string })[];
    retractObservationalMemory?: boolean;
    managedWorkingMemoryScope?: 'thread' | 'resource';
    observationalMemoryRetractions?: ObservationalMemoryRetractionReceipt[];
    observationalMemorySourceWriteGuard?: ObservationalMemorySourceWriteGuard;
    replaceContent?: boolean;
    fence?: RunFence;
  }): Promise<MastraDBMessage[]> {
    // Snapshot options, fence, guard, and update payloads (including JSON
    // serialization of `content`) up front so getters or `toJSON()` hooks
    // cannot mutate or delete stored rows between validation and write.
    const explicitFence = snapshotRunFence(args.fence);
    const rawGuard = args.observationalMemorySourceWriteGuard;
    const sourceWriteGuard = rawGuard
      ? { recordId: rawGuard.recordId, threadId: rawGuard.threadId, resourceId: rawGuard.resourceId }
      : undefined;
    const retractOm = args.retractObservationalMemory === true;
    const replaceContent = args.replaceContent === true;
    const managedWorkingMemoryScope = args.managedWorkingMemoryScope;
    if (sourceWriteGuard && retractOm) {
      throw new ObservationalMemorySourceWriteConflictError(
        'updateMessages cannot combine observationalMemorySourceWriteGuard with retractObservationalMemory.',
      );
    }

    type PreparedUpdate = {
      id: string;
      threadId?: string;
      resourceId?: string | null;
      role?: MastraDBMessage['role'];
      type?: string;
      createdAt?: Date;
      hasContent: boolean;
      content?: unknown;
    };
    const updatesById = new Map<string, PreparedUpdate>();
    for (const message of Array.from(args.messages)) {
      const id = message.id;
      const threadId = message.threadId;
      assertNotQueueThreadId(threadId, 'updateMessages');
      const resourceId = message.resourceId;
      const role = message.role;
      const type = message.type;
      const createdAt = message.createdAt !== undefined ? new Date(message.createdAt) : undefined;
      const rawContent = message.content;
      const hasContent = rawContent !== undefined;
      let content: unknown;
      if (hasContent) {
        const serialized = JSON.stringify(rawContent);
        content = serialized === undefined ? undefined : JSON.parse(serialized);
      }
      updatesById.set(id, {
        id,
        ...(threadId !== undefined ? { threadId } : {}),
        ...(resourceId !== undefined ? { resourceId } : {}),
        ...(role !== undefined ? { role } : {}),
        ...(type !== undefined ? { type } : {}),
        ...(createdAt !== undefined ? { createdAt } : {}),
        hasContent,
        content,
      });
    }
    const canonicalUpdates = [...updatesById.values()];

    this.assertFence(explicitFence, 'updateMessages');
    if (sourceWriteGuard) {
      const record = this.findObservationalMemoryRecordById(sourceWriteGuard.recordId);
      if (
        !record ||
        record.threadId !== sourceWriteGuard.threadId ||
        record.resourceId !== sourceWriteGuard.resourceId
      ) {
        throw new ObservationalMemorySourceWriteConflictError();
      }
      for (const update of canonicalUpdates) {
        const storageMsg = this.db.messages.get(update.id);
        if (!storageMsg || isQueueThreadId(storageMsg.thread_id)) continue;
        // Validate BOTH original row ownership and destination scope against the guard.
        const origThread = storageMsg.thread_id ? this.db.threads.get(storageMsg.thread_id) : undefined;
        const threadlessSameThreadInPlace =
          !origThread &&
          sourceWriteGuard.threadId !== null &&
          storageMsg.thread_id === sourceWriteGuard.threadId &&
          (update.threadId === undefined || update.threadId === storageMsg.thread_id);
        if (
          (!origThread && !threadlessSameThreadInPlace) ||
          (origThread && origThread.resourceId !== sourceWriteGuard.resourceId) ||
          (sourceWriteGuard.threadId !== null && storageMsg.thread_id !== sourceWriteGuard.threadId) ||
          (storageMsg.resourceId !== undefined &&
            storageMsg.resourceId !== null &&
            storageMsg.resourceId !== sourceWriteGuard.resourceId)
        ) {
          throw new ObservationalMemorySourceWriteConflictError();
        }
        const targetThreadId = update.threadId ?? storageMsg.thread_id;
        const targetResourceId = update.resourceId ?? storageMsg.resourceId;
        const targetThread = targetThreadId ? this.db.threads.get(targetThreadId) : undefined;
        if (
          (!targetThread && !threadlessSameThreadInPlace) ||
          (targetThread && targetThread.resourceId !== sourceWriteGuard.resourceId) ||
          (sourceWriteGuard.threadId !== null && targetThreadId !== sourceWriteGuard.threadId) ||
          (targetResourceId !== undefined &&
            targetResourceId !== null &&
            targetResourceId !== sourceWriteGuard.resourceId)
        ) {
          throw new ObservationalMemorySourceWriteConflictError();
        }
      }
    }
    const committedRetractions: ObservationalMemoryRetractionReceipt[] = [];
    const updatedMessages = this.withMemoryStateRollback(retractOm, () => {
      const retractionCoordinates: RetractObservationalMemoryInput[] = [];
      if (retractOm) {
        const coordinates = new Map<string, RetractObservationalMemoryInput>();
        const addCoordinate = (resourceId: string | undefined, threadId: string | undefined) => {
          if (!resourceId || !threadId) return;
          coordinates.set(`${resourceId}\u0000${threadId}`, {
            resourceId,
            threadId,
            ...(managedWorkingMemoryScope ? { managedWorkingMemoryScope } : {}),
          });
        };
        for (const update of canonicalUpdates) {
          const message = this.db.messages.get(update.id);
          if (!message?.thread_id || isQueueThreadId(message.thread_id)) continue;
          const source = this.resolveObservationalMemoryRetractionInput(
            message.thread_id,
            message.resourceId ?? undefined,
          );
          addCoordinate(source?.resourceId, source?.threadId);

          const destinationThreadId = update.threadId ?? message.thread_id;
          const destination = this.resolveObservationalMemoryRetractionInput(
            destinationThreadId,
            update.resourceId ??
              (destinationThreadId === message.thread_id ? (message.resourceId ?? undefined) : undefined),
          );
          addCoordinate(destination?.resourceId, destination?.threadId);
        }
        retractionCoordinates.push(
          ...[...coordinates.values()].sort((a, b) =>
            `${a.resourceId}\u0000${a.threadId}`.localeCompare(`${b.resourceId}\u0000${b.threadId}`),
          ),
        );
      }

      const mutationResults: MastraDBMessage[] = [];
      for (const update of canonicalUpdates) {
        const storageMsg = this.db.messages.get(update.id);
        if (!storageMsg || isQueueThreadId(storageMsg.thread_id)) continue;

        // Track old threadId for possible move
        const oldThreadId = storageMsg.thread_id;
        const newThreadId = update.threadId || oldThreadId;
        let threadIdChanged = false;
        if (update.threadId && update.threadId !== oldThreadId) {
          threadIdChanged = true;
        }

        // Update fields
        if (update.role !== undefined) storageMsg.role = update.role;
        if (update.type !== undefined) storageMsg.type = update.type;
        if (update.createdAt !== undefined) storageMsg.createdAt = new Date(update.createdAt);
        if (update.resourceId !== undefined) storageMsg.resourceId = update.resourceId;
        // Replace content wholesale only when explicitly requested (e.g.
        // MessageHistory persistence-filtered updates); ordinary edits merge
        // into existing content so stored metadata like `mastra.sealed` survives.
        if (update.hasContent) {
          if (replaceContent) {
            storageMsg.content = JSON.stringify(update.content);
          } else {
            const oldContent = safelyParseJSON(storageMsg.content);
            let newContent = update.content;
            if (
              typeof newContent === 'object' &&
              newContent !== null &&
              typeof oldContent === 'object' &&
              oldContent !== null
            ) {
              const merged: Record<string, unknown> = {
                ...(oldContent as Record<string, unknown>),
                ...(newContent as Record<string, unknown>),
              };
              if ((oldContent as { metadata?: unknown }).metadata && (newContent as { metadata?: unknown }).metadata) {
                merged.metadata = {
                  ...((oldContent as { metadata: Record<string, unknown> }).metadata ?? {}),
                  ...((newContent as { metadata: Record<string, unknown> }).metadata ?? {}),
                };
              }
              newContent = merged;
            }
            storageMsg.content = JSON.stringify(newContent);
          }
        }
        // Handle threadId change
        if (threadIdChanged) {
          storageMsg.thread_id = newThreadId;
          // Update updatedAt for both threads, ensuring strictly greater and not equal
          const base = Date.now();
          let oldThreadNewTime: number | undefined;
          const oldThread = this.db.threads.get(oldThreadId);
          if (oldThread) {
            const prev = new Date(oldThread.updatedAt).getTime();
            oldThreadNewTime = Math.max(base, prev + 1);
            oldThread.updatedAt = new Date(oldThreadNewTime);
            this.rotateThreadGeneration(oldThreadId);
          }
          const newThread = this.db.threads.get(newThreadId);
          if (newThread) {
            const prev = new Date(newThread.updatedAt).getTime();
            let newThreadNewTime = Math.max(base + 1, prev + 1);
            if (oldThreadNewTime !== undefined && newThreadNewTime <= oldThreadNewTime) {
              newThreadNewTime = oldThreadNewTime + 1;
            }
            newThread.updatedAt = new Date(newThreadNewTime);
            this.rotateThreadGeneration(newThreadId);
          }
        } else {
          // Only update the thread's updatedAt if not a move
          const thread = this.db.threads.get(oldThreadId);
          if (thread) {
            const prev = new Date(thread.updatedAt).getTime();
            let newTime = Date.now();
            if (newTime <= prev) newTime = prev + 1;
            thread.updatedAt = new Date(newTime);
            this.rotateThreadGeneration(oldThreadId);
          }
        }
        // Save the updated message
        this.db.messages.set(update.id, storageMsg);
        // Return as MastraDBMessage
        mutationResults.push({
          id: storageMsg.id,
          threadId: storageMsg.thread_id,
          content: safelyParseJSON(storageMsg.content),
          role: storageMsg.role === 'user' || storageMsg.role === 'assistant' ? storageMsg.role : 'user',
          type: storageMsg.type,
          createdAt: new Date(storageMsg.createdAt),
          resourceId: storageMsg.resourceId === null ? undefined : storageMsg.resourceId,
        });
      }

      for (const input of retractionCoordinates) {
        const result = this.retractObservationalMemoryState(input);
        committedRetractions.push({ input, result });
      }
      return mutationResults;
    });
    args.observationalMemoryRetractions?.push(...committedRetractions);
    return updatedMessages;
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
    this.assertFence(options?.fence, 'deleteMessages');
    if (!messageIds || messageIds.length === 0) {
      return;
    }
    // PF-5373: judged in the same synchronous section as the deletion.
    if (options?.sessionLeaseFence) this.assertHoldsSessionLease(options.sessionLeaseFence, messageIds);

    const committedRetractions: ObservationalMemoryRetractionReceipt[] = [];
    this.withMemoryStateRollback(options?.retractObservationalMemory === true, () => {
      const retractionCoordinates: RetractObservationalMemoryInput[] = [];
      if (options?.retractObservationalMemory) {
        const coordinates = new Map<string, { resourceId: string; threadId: string }>();
        for (const messageId of messageIds) {
          const message = this.db.messages.get(messageId);
          if (!message?.thread_id || isQueueThreadId(message.thread_id)) continue;
          const input = this.resolveObservationalMemoryRetractionInput(
            message.thread_id,
            message.resourceId ?? undefined,
          );
          if (!input) continue;
          coordinates.set(`${input.resourceId}\u0000${input.threadId}`, {
            ...input,
            ...(options.managedWorkingMemoryScope
              ? { managedWorkingMemoryScope: options.managedWorkingMemoryScope }
              : {}),
          });
        }
        retractionCoordinates.push(
          ...[...coordinates.values()].sort((a, b) =>
            `${a.resourceId}\u0000${a.threadId}`.localeCompare(`${b.resourceId}\u0000${b.threadId}`),
          ),
        );
      }

      // Collect thread IDs to update
      const threadIds = new Set<string>();

      for (const messageId of messageIds) {
        const message = this.db.messages.get(messageId);
        if (message && isQueueThreadId(message.thread_id)) continue;
        if (message && message.thread_id) {
          threadIds.add(message.thread_id);
        }
        // Delete the message
        this.db.messages.delete(messageId);
      }

      // Update thread timestamps
      const now = new Date();
      for (const threadId of threadIds) {
        const thread = this.db.threads.get(threadId);
        if (thread) {
          thread.updatedAt = now;
          this.rotateThreadGeneration(threadId);
        }
      }

      for (const input of retractionCoordinates) {
        const result = this.retractObservationalMemoryState(input);
        committedRetractions.push({ input, result });
      }
    });
    options?.observationalMemoryRetractions?.push(...committedRetractions);
  }

  /**
   * The deletion's owner must still hold an unexpired lease on the Harness
   * session kept in this db (PF-5373), and every message it deletes must be in
   * that session's thread. A closed session has no lease holder.
   */
  private assertHoldsSessionLease(fence: MessageDeletionSessionLeaseFence, messageIds: readonly string[]): void {
    const session = this.db.harnessSessions.get(inMemoryHarnessSessionKey(fence.harnessName, fence.sessionId));
    if (session?.closedAt !== undefined) throw new HarnessStorageSessionClosedError(fence.sessionId);
    if (
      session === undefined ||
      session.ownerId !== fence.ownerId ||
      session.leaseExpiresAt === undefined ||
      session.leaseExpiresAt <= Date.now()
    ) {
      throw new HarnessStorageLeaseConflictError(fence.sessionId, session?.ownerId ?? '', session?.leaseExpiresAt ?? 0);
    }
    for (const messageId of messageIds) {
      const message = this.db.messages.get(messageId);
      if (message !== undefined && message.thread_id !== session.threadId) {
        throw new Error(`Message ${messageId} is not in the thread of the fenced session ${fence.sessionId}.`);
      }
    }
  }

  async listThreads(args: StorageListThreadsInput): Promise<StorageListThreadsOutput> {
    const { page = 0, perPage: perPageInput, orderBy, filter } = args;
    const { field, direction } = this.parseOrderBy(orderBy);

    // Validate pagination input before normalization
    // This ensures page === 0 when perPageInput === false
    this.validatePaginationInput(page, perPageInput ?? 100);

    const perPage = normalizePerPage(perPageInput, 100);

    // Start with all threads
    let threads = Array.from(this.db.threads.values());

    // Apply resourceId filter if provided
    if (filter?.resourceId) {
      threads = threads.filter((t: any) => t.resourceId === filter.resourceId);
    }

    if (filter?.updatedBefore) {
      if (!(filter.updatedBefore instanceof Date) || Number.isNaN(filter.updatedBefore.getTime())) {
        throw new TypeError('updatedBefore must be a valid Date.');
      }
      const updatedBefore = filter.updatedBefore.getTime();
      threads = threads.filter(thread => new Date(thread.updatedAt).getTime() < updatedBefore);
    }

    // Validate metadata keys before filtering
    this.validateMetadataKeys(filter?.metadata);

    // Apply metadata filter if provided (AND logic - all key-value pairs must match)
    if (filter?.metadata && Object.keys(filter.metadata).length > 0) {
      threads = threads.filter(thread => {
        if (!thread.metadata) return false;
        return Object.entries(filter.metadata!).every(([key, value]) => jsonValueEquals(thread.metadata![key], value));
      });
    }

    const sortedThreads = this.sortThreads(threads, field, direction);
    const clonedThreads = sortedThreads.map(thread => cloneThreadBoundary(thread));

    const { offset, perPage: perPageForResponse } = calculatePagination(page, perPageInput, perPage);

    return {
      threads: clonedThreads.slice(offset, offset + perPage),
      total: clonedThreads.length,
      page,
      perPage: perPageForResponse,
      hasMore: offset + perPage < clonedThreads.length,
    };
  }

  async getResourceById({ resourceId }: { resourceId: string }): Promise<StorageResourceType | null> {
    const resource = this.db.resources.get(resourceId);
    return resource ? cloneResourceBoundary(resource) : null;
  }

  async saveResource({ resource }: { resource: StorageResourceType }): Promise<StorageResourceType> {
    const current = this.db.resources.get(resource.id);
    assertWorkingMemorySnapshotUnchanged({
      currentValue: current?.workingMemory,
      currentMetadata: current?.metadata,
      proposedValue: resource.workingMemory,
      proposedValueProvided: Object.prototype.hasOwnProperty.call(resource, 'workingMemory'),
      proposedMetadata: resource.metadata,
    });
    const stored = cloneResourceBoundary(
      current && hasWorkingMemorySnapshotControls(current.metadata)
        ? {
            ...resource,
            workingMemory: current.workingMemory,
            metadata: preserveWorkingMemorySnapshotControls(current.metadata, resource.metadata ?? {}),
          }
        : {
            ...resource,
            metadata: reincarnateWorkingMemorySnapshotMetadata(resource.metadata),
          },
      true,
    );
    this.db.resources.set(resource.id, stored);
    return cloneResourceBoundary(stored);
  }

  async updateResource(args: {
    resourceId: string;
    workingMemory?: string;
    metadata?: Record<string, unknown>;
    fence?: RunFence;
  }): Promise<StorageResourceType> {
    return this.updateResourceState(args);
  }

  /** The synchronous body of updateResource, so a caller can pair it with other state changes atomically. */
  private updateResourceState({
    resourceId,
    workingMemory,
    metadata,
    fence,
  }: {
    resourceId: string;
    workingMemory?: string;
    metadata?: Record<string, unknown>;
    fence?: RunFence;
  }): StorageResourceType {
    this.assertFence(fence, 'updateResource');
    const current = this.db.resources.get(resourceId);

    assertWorkingMemorySnapshotUnchanged({
      currentValue: current?.workingMemory,
      currentMetadata: current?.metadata,
      proposedValue: workingMemory,
      proposedValueProvided: workingMemory !== undefined,
      proposedMetadata: metadata,
    });

    let resource = current;

    if (!resource) {
      // Create new resource if it doesn't exist
      resource = {
        id: resourceId,
        workingMemory,
        metadata: reincarnateWorkingMemorySnapshotMetadata(metadata) ?? {},
        createdAt: new Date(),
        updatedAt: new Date(),
      };
    } else {
      const mergedMetadata = {
        ...resource.metadata,
        ...metadata,
      };
      resource = {
        ...resource,
        workingMemory:
          hasWorkingMemorySnapshotControls(resource.metadata) || workingMemory === undefined
            ? resource.workingMemory
            : workingMemory,
        metadata: hasWorkingMemorySnapshotControls(resource.metadata)
          ? preserveWorkingMemorySnapshotControls(resource.metadata, mergedMetadata)
          : reincarnateWorkingMemorySnapshotMetadata(mergedMetadata),
        updatedAt: new Date(),
      };
    }

    const stored = cloneResourceBoundary(resource, true);
    this.db.resources.set(resourceId, stored);
    return cloneResourceBoundary(stored);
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
    const current = this.db.observationalMemory.get(
      this.getObservationalMemoryKey(guard.threadId, guard.resourceId),
    )?.[0];
    if (current?.id !== guard.recordId) {
      throw new Error('Observational memory generation is no longer current.');
    }
    const resource = this.db.resources.get(resourceId);
    assertWorkingMemorySnapshotUnchanged({
      currentValue: resource?.workingMemory,
      currentMetadata: resource?.metadata,
      proposedValue: workingMemory,
      proposedValueProvided: true,
      proposedMetadata: undefined,
    });
    // The write and the stamp land together in one synchronous step, with no
    // await between them, so a concurrent retraction sees both or neither.
    // Like the PG adapter, this guarded write is its own storage operation and
    // deliberately does not dispatch through `updateResource`: an override may
    // await before writing, which would split the write from its stamp. The
    // check above is the only way updateResourceState can throw, so no
    // rollback snapshot is needed.
    const updated = this.updateResourceState({ resourceId, workingMemory });
    if ((resource?.workingMemory ?? null) !== workingMemory) {
      this.markObservationalMemoryManagingWorkingMemory(guard, 'resource');
    }
    return updated;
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
    const thread = this.db.threads.get(id);
    if (!thread || thread.resourceId !== guard.resourceId) {
      throw new Error('Observational memory guard does not match the target thread resource.');
    }
    const current = this.db.observationalMemory.get(
      this.getObservationalMemoryKey(guard.threadId, guard.resourceId),
    )?.[0];
    if (current?.id !== guard.recordId) {
      throw new Error('Observational memory generation is no longer current.');
    }
    return this.updateThread({
      id,
      title,
      metadata: mergeObservationalThreadMetadata(thread.metadata, metadata),
    });
  }

  async getWorkingMemorySnapshot(input: WorkingMemorySnapshotInput): Promise<WorkingMemorySnapshot> {
    if (input.scope === 'resource') {
      const resource = this.db.resources.get(input.resourceId);
      return readWorkingMemorySnapshot(resource?.workingMemory, resource?.metadata);
    }

    const thread = this.db.threads.get(input.threadId);
    if (!thread || thread.resourceId !== input.resourceId) {
      throw new WorkingMemoryValidationError('Working-memory thread was not found in the requested resource.');
    }
    const value = typeof thread.metadata?.workingMemory === 'string' ? thread.metadata.workingMemory : null;
    return readWorkingMemorySnapshot(value, thread.metadata);
  }

  async prepareThreadToResourceWorkingMemoryTransition({
    threadId,
    resourceId,
  }: {
    threadId: string;
    resourceId: string;
  }): Promise<StorageThreadToResourceWorkingMemoryTransitionPreparation> {
    const thread = this.db.threads.get(threadId);
    if (thread && thread.resourceId !== resourceId) {
      throw new WorkingMemoryValidationError('Working-memory thread does not belong to the requested resource.');
    }
    const threadValue = typeof thread?.metadata?.workingMemory === 'string' ? thread.metadata.workingMemory : null;
    const resource = this.db.resources.get(resourceId);
    return {
      threadId,
      resourceId,
      sourceThread: {
        snapshot: readWorkingMemorySnapshot(threadValue, thread?.metadata),
        workingMemoryIncarnation: readWorkingMemoryIncarnation(thread?.metadata),
      },
      destinationResource: {
        snapshot: readWorkingMemorySnapshot(resource?.workingMemory, resource?.metadata),
        workingMemoryIncarnation: readWorkingMemoryIncarnation(resource?.metadata),
      },
    };
  }

  async applyWorkingMemoryUpdate(input: ApplyWorkingMemoryUpdateInput): Promise<WorkingMemorySnapshot> {
    return this.withMemoryStateRollback(true, () => {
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
        const currentGeneration = this.db.observationalMemory.get(
          this.getObservationalMemoryKey(guard.threadId, guard.resourceId),
        )?.[0];
        if (currentGeneration?.id !== guard.recordId) {
          throw new WorkingMemoryValidationError('Observational memory generation is no longer current.');
        }
      }

      const now = new Date();
      if (input.scope === 'resource') {
        const resource = this.db.resources.get(input.resourceId);
        const current = readWorkingMemorySnapshot(resource?.workingMemory, resource?.metadata);
        const next = applyWorkingMemorySnapshotUpdate(current, input, now.toISOString());
        if (next === current) return current;
        this.db.resources.set(
          input.resourceId,
          cloneResourceBoundary(
            {
              id: input.resourceId,
              ...(next.value === null ? {} : { workingMemory: next.value }),
              metadata: writeWorkingMemorySnapshotMetadata(resource?.metadata, next),
              createdAt: resource?.createdAt ?? now,
              updatedAt: now,
            },
            true,
          ),
        );
        if (input.observationalMemoryGuard) {
          this.markObservationalMemoryManagingWorkingMemory(input.observationalMemoryGuard, 'resource');
        }
        return next;
      }

      const thread = this.db.threads.get(input.threadId);
      if (!thread || thread.resourceId !== input.resourceId) {
        throw new WorkingMemoryValidationError('Working-memory thread was not found in the requested resource.');
      }
      const currentValue = typeof thread.metadata?.workingMemory === 'string' ? thread.metadata.workingMemory : null;
      const current = readWorkingMemorySnapshot(currentValue, thread.metadata);
      const next = applyWorkingMemorySnapshotUpdate(current, input, now.toISOString());
      if (next === current) return current;
      const metadata = writeWorkingMemorySnapshotMetadata(thread.metadata, next);
      if (next.value === null) delete metadata.workingMemory;
      else metadata.workingMemory = next.value;
      this.db.threads.set(input.threadId, cloneThreadBoundary({ ...thread, metadata, updatedAt: now }, true));
      this.rotateThreadGeneration(input.threadId);
      if (input.observationalMemoryGuard) {
        this.markObservationalMemoryManagingWorkingMemory(input.observationalMemoryGuard, 'thread');
      }
      return next;
    });
  }

  /**
   * A guarded observer write that changed working memory proves its record's
   * observer manages working memory at `scope`: a record marked `null`
   * (created while it did not) is stamped after that write, so a later
   * retraction clears what the write stored. The record is replaced, not
   * mutated, so a rolled-back write restores the unstamped record. An unmarked
   * (pre-marker) record is left to the caller's policy fallback.
   *
   * Unlike PG, where the stamp's UPDATE changes the OM row's storage generation
   * (xmin) so a later thread-clone rollback reports an `observational_memory`
   * conflict, this does not rotate `memoryObservationalGenerations`: the same
   * rollback succeeds here. Both are acceptable, since working memory was
   * written after the clone, and the stamp happens once per `null` record.
   */
  private markObservationalMemoryManagingWorkingMemory(
    guard: ObservationalMemoryWriteGuard,
    scope: 'thread' | 'resource',
  ): void {
    const key = this.getObservationalMemoryKey(guard.threadId, guard.resourceId);
    const records = this.db.observationalMemory.get(key);
    const current = records?.[0];
    if (!records || current?.id !== guard.recordId || current.config?._managedWorkingMemoryScope !== null) return;
    this.db.observationalMemory.set(key, [
      { ...current, config: { ...current.config, _managedWorkingMemoryScope: scope } },
      ...records.slice(1),
    ]);
  }

  async mutateThreadWithWorkingMemory(
    input: StorageMutateThreadWithWorkingMemoryInput,
  ): Promise<StorageMutateThreadWithWorkingMemoryOutput> {
    this.assertFence(undefined, 'mutateThreadWithWorkingMemory');
    return this.withMemoryStateRollback(true, () => {
      const threadId = input.mutation.type === 'save' ? input.mutation.thread.id : input.mutation.id;
      const currentThread = this.db.threads.get(threadId);
      if (input.mutation.type === 'update' && !currentThread) {
        throw new Error(`Thread with id ${threadId} not found`);
      }
      if (input.mutation.type === 'save' && input.ifNotExists && currentThread) {
        if (input.creationReceipt) {
          input.creationReceipt.created = false;
          input.creationReceipt.status = 'existing';
        }
        return { thread: cloneThreadBoundary(currentThread) };
      }

      const proposedMetadata =
        input.mutation.type === 'save' ? input.mutation.thread.metadata : input.mutation.metadata;
      assertThreadWorkingMemoryRemoved(proposedMetadata);

      const resourceId = input.mutation.type === 'save' ? input.mutation.thread.resourceId : currentThread!.resourceId;
      if (input.observationalMemorySourceWriteGuard) {
        this.assertSourceWriteGuardForThread(input.observationalMemorySourceWriteGuard, threadId, resourceId);
        if (currentThread && currentThread.resourceId !== input.observationalMemorySourceWriteGuard.resourceId) {
          throw new ObservationalMemorySourceWriteConflictError(
            'The guarded thread owner changed before the source write could be committed.',
          );
        }
      }
      if (input.mutation.type === 'save' && currentThread) {
        assertGovernedThreadResourceUnchanged({
          currentResourceId: currentThread.resourceId,
          currentMetadata: currentThread.metadata,
          proposedResourceId: resourceId,
        });
      }
      if (input.workingMemory.type === 'observer-update' && input.workingMemory.resourceId !== resourceId) {
        throw new WorkingMemoryValidationError('Working-memory update does not match the mutated thread resource.');
      }

      let workingMemory: WorkingMemorySnapshot | undefined;
      let currentWorkingMemory: WorkingMemorySnapshot | undefined;
      if (input.workingMemory.type === 'require-ungoverned') {
        assertThreadWorkingMemoryIsUngoverned(currentThread?.metadata);
      } else {
        const currentValue =
          typeof currentThread?.metadata?.workingMemory === 'string' ? currentThread.metadata.workingMemory : null;
        currentWorkingMemory = readWorkingMemorySnapshot(currentValue, currentThread?.metadata);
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
          ? preserveWorkingMemorySnapshotControls(currentThread?.metadata, input.mutation.thread.metadata ?? {})
          : input.mutation.metadata === undefined
            ? (currentThread!.metadata ?? {})
            : mergeThreadMetadataPreservingWorkingMemory(currentThread!.metadata, input.mutation.metadata);
      let metadata: Record<string, unknown>;
      if (input.workingMemory.type === 'require-ungoverned') {
        metadata = stripThreadWorkingMemoryMetadata(baseMetadata) ?? {};
      } else {
        metadata =
          workingMemory !== currentWorkingMemory || hasWorkingMemorySnapshotControls(currentThread?.metadata)
            ? writeWorkingMemorySnapshotMetadata(baseMetadata, workingMemory!)
            : { ...baseMetadata };
        if (workingMemory!.value === null) delete metadata.workingMemory;
        else metadata.workingMemory = workingMemory!.value;
      }

      const thread =
        input.mutation.type === 'save'
          ? cloneThreadBoundary({ ...input.mutation.thread, metadata }, true)
          : cloneThreadBoundary(
              {
                ...currentThread!,
                ...(input.mutation.title === undefined ? {} : { title: input.mutation.title }),
                metadata,
                updatedAt: new Date(),
              },
              true,
            );
      this.db.threads.set(threadId, thread);
      this.rotateThreadGeneration(threadId);
      if (input.mutation.type === 'save' && input.creationReceipt) {
        input.creationReceipt.created = !currentThread;
        input.creationReceipt.status = !currentThread ? 'created' : 'existing';
      }
      return {
        thread: cloneThreadBoundary(thread),
        ...(workingMemory === undefined ? {} : { workingMemory: structuredClone(workingMemory) }),
      };
    });
  }

  async transitionThreadToResourceWorkingMemory(
    input: StorageTransitionThreadToResourceWorkingMemoryInput,
  ): Promise<StorageTransitionThreadToResourceWorkingMemoryOutput> {
    this.assertFence(undefined, 'transitionThreadToResourceWorkingMemory');
    return this.withMemoryStateRollback(true, () => {
      const threadId = input.mutation.type === 'save' ? input.mutation.thread.id : input.mutation.id;
      const resourceId = input.mutation.type === 'save' ? input.mutation.thread.resourceId : input.mutation.resourceId;
      if (input.preparation.threadId !== threadId || input.preparation.resourceId !== resourceId) {
        throw new WorkingMemoryValidationError('Working-memory transition preparation does not match its target.');
      }
      const proposedMetadata =
        input.mutation.type === 'save' ? input.mutation.thread.metadata : input.mutation.metadata;
      assertThreadWorkingMemoryRemoved(proposedMetadata);

      const currentThread = this.db.threads.get(threadId);
      if (input.mutation.type === 'update' && !currentThread) {
        throw new Error(`Thread with id ${threadId} not found`);
      }
      if (input.mutation.type === 'save' && input.ifNotExists && currentThread) {
        if (input.creationReceipt) {
          input.creationReceipt.created = false;
          input.creationReceipt.status = 'existing';
        }
        return {
          thread: cloneThreadBoundary(currentThread),
          workingMemory: structuredClone(input.preparation.destinationResource.snapshot),
        };
      }
      if (input.observationalMemorySourceWriteGuard) {
        this.assertSourceWriteGuardForThread(input.observationalMemorySourceWriteGuard, threadId, resourceId);
      }
      if (currentThread && currentThread.resourceId !== resourceId) {
        throw new WorkingMemoryValidationError('Working-memory thread does not belong to the requested resource.');
      }
      const currentThreadValue =
        typeof currentThread?.metadata?.workingMemory === 'string' ? currentThread.metadata.workingMemory : null;
      const currentThreadSnapshot = readWorkingMemorySnapshot(currentThreadValue, currentThread?.metadata);
      assertWorkingMemoryTransitionParticipant(
        currentThreadSnapshot,
        readWorkingMemoryIncarnation(currentThread?.metadata),
        input.preparation.sourceThread,
      );

      const now = new Date();
      const currentResource = this.db.resources.get(resourceId);
      const current = readWorkingMemorySnapshot(currentResource?.workingMemory, currentResource?.metadata);
      assertWorkingMemoryTransitionParticipant(
        current,
        readWorkingMemoryIncarnation(currentResource?.metadata),
        input.preparation.destinationResource,
      );
      const next = applyWorkingMemorySnapshotUpdate(
        current,
        {
          value: input.value,
          expectedRevision: input.preparation.destinationResource.snapshot.revision,
          source: 'observer',
          ...(input.maxDataBytes === undefined ? {} : { maxDataBytes: input.maxDataBytes }),
        },
        now.toISOString(),
      );
      const resource = cloneResourceBoundary(
        {
          id: resourceId,
          workingMemory: next.value ?? undefined,
          metadata: writeWorkingMemorySnapshotMetadata(currentResource?.metadata, next),
          createdAt: currentResource?.createdAt ?? now,
          updatedAt: now,
        },
        true,
      );
      const thread =
        input.mutation.type === 'save'
          ? cloneThreadBoundary(input.mutation.thread, true)
          : cloneThreadBoundary(
              {
                ...currentThread!,
                ...(input.mutation.title === undefined ? {} : { title: input.mutation.title }),
                metadata: mergeThreadMetadataForWorkingMemoryTransition(
                  currentThread!.metadata,
                  input.mutation.metadata,
                ),
                updatedAt: now,
              },
              true,
            );
      this.db.resources.set(resource.id, resource);
      this.db.threads.set(thread.id, thread);
      this.rotateThreadGeneration(thread.id);
      if (input.mutation.type === 'save' && input.creationReceipt) {
        input.creationReceipt.created = !currentThread;
        input.creationReceipt.status = !currentThread ? 'created' : 'existing';
      }
      return {
        thread: cloneThreadBoundary(thread),
        workingMemory: structuredClone(next),
      };
    });
  }

  async deleteResource({
    resourceId,
    observationalMemoryRecordIds,
  }: {
    resourceId: string;
    observationalMemoryRecordIds?: string[];
  }): Promise<void> {
    const resourceObservationalMemoryKey = this.getObservationalMemoryKey(null, resourceId);
    const erasedRecordIds = (this.db.observationalMemory.get(resourceObservationalMemoryKey) ?? []).map(
      record => record.id,
    );
    this.db.resources.delete(resourceId);
    // Resource erasure must not orphan the resource-scoped observational
    // memory record (thread-scoped records stay with their threads, which
    // deleteResource deliberately preserves).
    this.db.observationalMemory.delete(resourceObservationalMemoryKey);
    for (const recordId of erasedRecordIds) this.db.memoryObservationalGenerations.delete(recordId);
    observationalMemoryRecordIds?.push(...erasedRecordIds);
  }

  async copyThread(args: StorageCloneThreadInput): Promise<StorageCopyThreadOutput> {
    const { sourceThreadId, newThreadId: providedThreadId, resourceId, title, metadata, options } = args;

    // Get the source thread
    const sourceThread = this.db.threads.get(sourceThreadId);
    if (!sourceThread) {
      throw new Error(`Source thread with id ${sourceThreadId} not found`);
    }
    const sourceResourceId = sourceThread.resourceId;

    // Use provided ID or generate a new one
    const newThreadId = providedThreadId || crypto.randomUUID();
    assertNotQueueThreadId(newThreadId, 'copyThread');

    // Check if the new thread ID already exists
    if (this.db.threads.has(newThreadId)) {
      throw new Error(`Thread with id ${newThreadId} already exists`);
    }

    // Get messages from the source thread
    let sourceMessages = Array.from(this.db.messages.values())
      .filter(msg => msg.thread_id === sourceThreadId)
      .sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime());

    // Apply message filters if provided
    if (options?.messageFilter) {
      const { startDate, endDate, messageIds } = options.messageFilter;

      if (messageIds && messageIds.length > 0) {
        const messageIdSet = new Set(messageIds);
        sourceMessages = sourceMessages.filter(msg => messageIdSet.has(msg.id));
      }

      if (startDate) {
        sourceMessages = sourceMessages.filter(msg => new Date(msg.createdAt) >= startDate);
      }

      if (endDate) {
        sourceMessages = sourceMessages.filter(msg => new Date(msg.createdAt) <= endDate);
      }
    }

    // Apply message limit (take from the end to get most recent)
    if (options?.messageLimit && options.messageLimit > 0 && sourceMessages.length > options.messageLimit) {
      sourceMessages = sourceMessages.slice(-options.messageLimit);
    }

    const now = new Date();

    // Determine the last message ID for clone metadata
    const lastMessageId = sourceMessages.length > 0 ? sourceMessages[sourceMessages.length - 1]!.id : undefined;

    // Create clone metadata
    const cloneMetadata: ThreadCloneMetadata = {
      sourceThreadId,
      clonedAt: now,
      ...(lastMessageId && { lastMessageId }),
    };

    // Create the new thread
    const newThread: StorageThreadType = {
      id: newThreadId,
      resourceId: resourceId || sourceResourceId,
      title: title || (sourceThread.title ? `Clone of ${sourceThread.title}` : undefined),
      metadata: reincarnateWorkingMemorySnapshotMetadata({
        ...metadata,
        clone: cloneMetadata,
      }),
      createdAt: now,
      updatedAt: now,
    };

    return this.withMemoryStateRollback(true, () => {
      // Save the new thread
      const storedThread = cloneThreadBoundary(newThread, true);
      this.db.threads.set(newThreadId, storedThread);

      // Copy raw storage rows under new IDs; payloads are never parsed here.
      const messageIdMap: Record<string, string> = {};
      const targetResourceId = resourceId || sourceResourceId;
      for (const sourceMsg of sourceMessages) {
        const newMessageId = crypto.randomUUID();
        messageIdMap[sourceMsg.id] = newMessageId;

        this.db.messages.set(newMessageId, {
          id: newMessageId,
          thread_id: newThreadId,
          content: sourceMsg.content,
          role: sourceMsg.role,
          type: sourceMsg.type,
          createdAt: new Date(sourceMsg.createdAt),
          resourceId: targetResourceId,
        });
      }

      const clonedMessageIds = Object.values(messageIdMap);
      return {
        thread: cloneThreadBoundary(storedThread, true),
        messageIdMap,
        sourceResourceId,
        rollbackReceipt: {
          threadId: newThreadId,
          storageGeneration: this.rotateThreadGeneration(newThreadId),
          clonedMessageIds,
        },
      };
    });
  }

  async rollbackThreadClone(input: StorageRollbackThreadCloneInput): Promise<StorageRollbackThreadCloneResult> {
    return this.withMemoryStateRollback(true, () => {
      const { thread: receipt, observationalMemory, unverifiedObservationalMemoryRecordId } = input;
      if (
        !this.db.threads.has(receipt.threadId) ||
        this.db.memoryThreadGenerations.get(receipt.threadId) !== receipt.storageGeneration
      ) {
        return { status: 'conflict', reason: 'thread' };
      }

      const expectedMessageIds = [...receipt.clonedMessageIds].sort();
      const currentMessageIds = [...this.db.messages.values()]
        .filter(message => message.thread_id === receipt.threadId)
        .map(message => message.id)
        .sort();
      if (
        expectedMessageIds.length !== currentMessageIds.length ||
        expectedMessageIds.some((messageId, index) => messageId !== currentMessageIds[index])
      ) {
        return { status: 'conflict', reason: 'messages' };
      }

      if (unverifiedObservationalMemoryRecordId && !observationalMemory) {
        if (this.findObservationalMemoryRecordById(unverifiedObservationalMemoryRecordId)) {
          return { status: 'conflict', reason: 'observational_memory' };
        }
      }

      if (observationalMemory) {
        if (
          unverifiedObservationalMemoryRecordId &&
          observationalMemory.recordId !== unverifiedObservationalMemoryRecordId
        ) {
          return { status: 'conflict', reason: 'observational_memory' };
        }
        const key = this.getObservationalMemoryKey(observationalMemory.threadId, observationalMemory.resourceId);
        const currentRecords = this.db.observationalMemory.get(key) ?? [];
        const expectedRecordIds = [...observationalMemory.priorRecordIds, observationalMemory.recordId].sort();
        const currentRecordIds = currentRecords.map(record => record.id).sort();
        if (
          expectedRecordIds.length !== currentRecordIds.length ||
          expectedRecordIds.some((recordId, index) => recordId !== currentRecordIds[index]) ||
          this.db.memoryObservationalGenerations.get(observationalMemory.recordId) !==
            observationalMemory.storageGeneration
        ) {
          return { status: 'conflict', reason: 'observational_memory' };
        }
      } else {
        const threadRecords = this.db.observationalMemory.get(
          this.getObservationalMemoryKey(receipt.threadId, this.db.threads.get(receipt.threadId)!.resourceId),
        );
        if (threadRecords?.length) return { status: 'conflict', reason: 'observational_memory' };
      }

      if (observationalMemory) {
        const key = this.getObservationalMemoryKey(observationalMemory.threadId, observationalMemory.resourceId);
        const remaining = (this.db.observationalMemory.get(key) ?? []).filter(
          record => record.id !== observationalMemory.recordId,
        );
        if (remaining.length > 0) this.db.observationalMemory.set(key, remaining);
        else this.db.observationalMemory.delete(key);
        this.db.memoryObservationalGenerations.delete(observationalMemory.recordId);
      }
      for (const messageId of expectedMessageIds) this.db.messages.delete(messageId);
      this.db.threads.delete(receipt.threadId);
      this.db.memoryThreadGenerations.delete(receipt.threadId);
      return { status: 'rolled_back' };
    });
  }

  // ============================================
  // Pending Agent Signals
  // Each method checks and writes without awaiting in between, so concurrent
  // calls are serialized on the single JS thread.
  // ============================================

  async setSignalRun({ threadId, runId }: { threadId: string; runId: string }): Promise<void> {
    assertNotQueueThreadId(threadId, 'setSignalRun');
    // A delayed preparation opening can outlive the claim that issued it while a later execution reuses the public id.
    const fence = resolveRunFence(this, undefined);
    if (fence?.runId === runId) this.assertFence(fence, 'setSignalRun');
    if (!this.db.threads.has(threadId)) return;
    const previous = this.db.signalRunIds.get(threadId);
    if (previous !== runId) this.releaseQueuedRows(threadId);
    this.db.signalRunIds.set(threadId, runId);
  }

  async getSignalRun({ threadId }: { threadId: string }): Promise<string | null> {
    assertNotQueueThreadId(threadId, 'getSignalRun');
    if (!this.db.threads.has(threadId)) return null;
    return this.db.signalRunIds.get(threadId) ?? null;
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
    if (!message.threadId) throw new Error('Thread ID is required');
    if (!message.resourceId) throw new Error('Resource ID is required');
    assertNotQueueThreadId(message.threadId, 'enqueuePendingSignal');

    if (toRunId !== undefined) {
      const thread = this.db.threads.get(message.threadId);
      if (!thread || thread.resourceId !== message.resourceId) return 'thread-not-found';
      if (this.db.signalRunIds.get(message.threadId) !== toRunId) return 'run-closed';
    }
    if (this.db.messages.has(message.id)) return 'accepted';

    this.db.messages.set(message.id, {
      ...toStorageMessage(message),
      thread_id:
        queued && this.db.signalRunIds.has(message.threadId)
          ? queuedQueueThreadId(message.threadId)
          : pendingQueueThreadId(message.threadId),
      resourceId: null,
    });
    return 'accepted';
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
    if (!this.db.threads.has(threadId) || this.db.signalRunIds.get(threadId) !== runId) return [];

    // Taken rows belong to the thread, not to a run. A second live run taking on this thread is a
    // bug outside storage; this does not guard against it. Rows of a run that ended without its
    // close come back here, consumed ones included, instead of staying out of reach.
    const pendingThreadId = pendingQueueThreadId(threadId);
    const takenThreadId = takenQueueThreadId(threadId);
    const consumed = new Set(consumedIds);
    const claimed: MessageRow[] = [];
    for (const row of this.signalRowsOf(threadId)) {
      if (row.thread_id === pendingThreadId) row.thread_id = takenThreadId;
      if (!consumed.has(row.id)) claimed.push(row);
    }
    return this.toSignalMessages(threadId, claimed);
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
    // A deadline close can outlive the claim that issued it. A later execution may reuse the public id.
    const fence = resolveRunFence(this, undefined);
    if (fence?.runId === runId) this.assertFence(fence, 'closeSignalRun');
    // Taken rows belong to the thread. Only its signal run gives them back to pending; a later
    // close of an earlier run deletes what that run consumed. A second live run taking on this
    // thread is a bug outside storage; this does not guard against it. The delete goes by id;
    // ids are assumed unique.
    const current = this.db.signalRunIds.get(threadId) === runId;
    const pendingThreadId = pendingQueueThreadId(threadId);
    const takenThreadId = takenQueueThreadId(threadId);
    const consumed = new Set(consumedIds);
    for (const row of this.signalRowsOf(threadId)) {
      if (row.thread_id !== takenThreadId) continue;
      if (consumed.has(row.id)) this.db.messages.delete(row.id);
      else if (current) row.thread_id = pendingThreadId;
    }
    if (current) {
      this.releaseQueuedRows(threadId);
      this.db.signalRunIds.delete(threadId);
    }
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
    const signalRunId = this.db.signalRunIds.get(threadId);
    if (forRunId !== undefined && signalRunId !== undefined && signalRunId !== forRunId) return [];
    const cancellable = new Set([pendingQueueThreadId(threadId), queuedQueueThreadId(threadId)]);
    const cancelled: string[] = [];
    for (const id of ids) {
      const row = this.db.messages.get(id);
      if (!row || !cancellable.has(row.thread_id)) continue;
      this.db.messages.delete(id);
      cancelled.push(id);
    }
    return cancelled;
  }

  async listPendingSignals({ threadId }: { threadId: string }): Promise<MastraDBMessage[]> {
    assertNotQueueThreadId(threadId, 'listPendingSignals');
    const queuedThreadId = queuedQueueThreadId(threadId);
    return this.toSignalMessages(
      threadId,
      Array.from(this.db.messages.values()).filter(
        row => row.thread_id === pendingQueueThreadId(threadId) || row.thread_id === queuedThreadId,
      ),
    );
  }

  /** Moves the thread's queued rows to pending. */
  private releaseQueuedRows(threadId: string): void {
    const queuedThreadId = queuedQueueThreadId(threadId);
    const pendingThreadId = pendingQueueThreadId(threadId);
    for (const row of this.db.messages.values()) {
      if (row.thread_id === queuedThreadId) row.thread_id = pendingThreadId;
    }
  }

  /** The rows under the thread's pending and taken ids. */
  private signalRowsOf(threadId: string): MessageRow[] {
    const pendingThreadId = pendingQueueThreadId(threadId);
    const takenThreadId = takenQueueThreadId(threadId);
    return Array.from(this.db.messages.values()).filter(
      row => row.thread_id === pendingThreadId || row.thread_id === takenThreadId,
    );
  }

  /** Rows as the thread's messages, carrying the thread's current resource. */
  private toSignalMessages(threadId: string, rows: MessageRow[]): MastraDBMessage[] {
    const resourceId = this.db.threads.get(threadId)?.resourceId;
    return rows.sort(compareSignalRows).map(row => {
      const { resourceId: _stored, ...message } = this.parseStoredMessage(row);
      return { ...message, threadId, ...(resourceId && { resourceId }) };
    });
  }

  private sortThreads(threads: any[], field: ThreadOrderBy, direction: ThreadSortDirection): any[] {
    return threads.sort((a, b) => {
      const isDateField = field === 'createdAt' || field === 'updatedAt';
      const aValue = isDateField ? new Date(a[field]).getTime() : a[field];
      const bValue = isDateField ? new Date(b[field]).getTime() : b[field];

      if (typeof aValue === 'number' && typeof bValue === 'number') {
        const difference = direction === 'ASC' ? aValue - bValue : bValue - aValue;
        if (difference !== 0) return difference;
        const idOrder = a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
        return direction === 'ASC' ? idOrder : -idOrder;
      }
      return direction === 'ASC'
        ? String(aValue).localeCompare(String(bValue))
        : String(bValue).localeCompare(String(aValue));
    });
  }

  // ============================================
  // Observational Memory Implementation
  // ============================================

  private getObservationalMemoryKey(threadId: string | null, resourceId: string): string {
    if (threadId) {
      return `thread:${threadId}`;
    }
    return `resource:${resourceId}`;
  }

  private resolveObservationalMemoryRetractionInput(
    threadId: string,
    fallbackResourceId?: string,
  ): RetractObservationalMemoryInput | null {
    const threadRecords = this.db.observationalMemory.get(this.getObservationalMemoryKey(threadId, '')) ?? [];
    const resourceId = threadRecords[0]?.resourceId ?? fallbackResourceId ?? this.db.threads.get(threadId)?.resourceId;
    return resourceId ? { resourceId, threadId } : null;
  }

  async getObservationalMemory(threadId: string | null, resourceId: string): Promise<ObservationalMemoryRecord | null> {
    return this.getObservationalMemoryHead(this.getObservationalMemoryKey(threadId, resourceId));
  }

  /** Head generation for a lookup key, by the canonical order (generationCount DESC, createdAt ASC, id ASC). */
  private getObservationalMemoryHead(key: string): ObservationalMemoryRecord | null {
    const records = this.db.observationalMemory.get(key);
    const head = this.getStoredObservationalMemoryHeadFrom(records);
    return head ? cloneObservationalMemoryBoundary(head) : null;
  }

  /** Stored (uncloned) head generation for a lookup key; internal lifecycle writes only. */
  private getStoredObservationalMemoryHead(key: string): ObservationalMemoryRecord | null {
    return this.getStoredObservationalMemoryHeadFrom(this.db.observationalMemory.get(key));
  }

  private getStoredObservationalMemoryHeadFrom(
    records: readonly ObservationalMemoryRecord[] | undefined,
  ): ObservationalMemoryRecord | null {
    if (!records?.length) return null;
    return records.reduce((head, record) => (compareObservationalMemoryHeadOrder(record, head) < 0 ? record : head));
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

    const records = this.db.observationalMemory.get(
      this.getObservationalMemoryKey(sourceWriteGuard.threadId, sourceWriteGuard.resourceId),
    );
    const captured = records?.find(record => record.id === sourceWriteGuard.recordId);
    if (!captured || captured.threadId !== sourceWriteGuard.threadId || captured.resourceId !== resourceId) {
      throw new ObservationalMemorySourceWriteConflictError();
    }

    const active = this.getStoredObservationalMemoryHeadFrom(records);
    if (!active) {
      throw new ObservationalMemorySourceWriteConflictError();
    }
    return cloneObservationalMemoryBoundary(active);
  }

  /**
   * Resolve a record id to the stored live record lifecycle writes should target: the record
   * itself while live, otherwise the head of its lookup key. Returns null when the id does not exist.
   */
  private resolveLiveObservationalMemoryRecord(id: string): ObservationalMemoryRecord | null {
    const record = this.findObservationalMemoryRecordById(id);
    if (!record || !record.supersededBy) return record;
    return this.getStoredObservationalMemoryHead(this.getObservationalMemoryKey(record.threadId, record.resourceId));
  }

  async getObservationalMemoryHistory(
    threadId: string | null,
    resourceId: string,
    limit?: number,
    options?: ObservationalMemoryHistoryOptions,
  ): Promise<ObservationalMemoryRecord[]> {
    const key = this.getObservationalMemoryKey(threadId, resourceId);
    let records = this.db.observationalMemory.get(key) ?? [];

    if (options?.recordId !== undefined) {
      records = records.filter(r => r.id === options.recordId);
    }
    if (options?.from) {
      records = records.filter(r => r.createdAt >= options.from!);
    }
    if (options?.to) {
      records = records.filter(r => r.createdAt <= options.to!);
    }
    if (options?.groupId !== undefined) {
      const prefix = `<observation-group id="${options.groupId}"`;
      records = records.filter(
        r =>
          r.activeObservations.includes(prefix) ||
          (Array.isArray(r.bufferedObservationChunks) &&
            r.bufferedObservationChunks.some(chunk => chunk.observations?.includes(prefix))),
      );
    }
    if (options?.beforeGeneration !== undefined) {
      records = records.filter(r => r.generationCount < options.beforeGeneration!);
    }
    if (options?.afterGeneration !== undefined) {
      records = records.filter(r => r.generationCount > options.afterGeneration!);
    }
    const direction = options?.sortDirection === 'ASC' ? 1 : -1;
    records = [...records].sort(
      (a, b) =>
        direction * (a.generationCount - b.generationCount) ||
        a.createdAt.getTime() - b.createdAt.getTime() ||
        a.id.localeCompare(b.id),
    );
    if (options?.offset != null) {
      records = records.slice(options.offset);
    }

    const selected = limit != null ? records.slice(0, limit) : records;
    return selected.map(record => cloneObservationalMemoryBoundary(record));
  }

  async initializeObservationalMemory(input: CreateObservationalMemoryInput): Promise<ObservationalMemoryRecord> {
    const threadId = input.threadId;
    const resourceId = input.resourceId;
    const scope = input.scope;
    // Clone config into a plain object before fence validation so getters and
    // non-plain class instances cannot mutate the fence or alias stored config.
    const config = cloneOmConfigBoundary(input.config);
    const observedTimezone = input.observedTimezone;
    const resetObservedThreadCursor = input.resetObservedThreadCursor === true;
    const explicitFence = snapshotRunFence(input.fence);
    this.assertFence(explicitFence, 'initializeObservationalMemory');
    if (
      resetObservedThreadCursor &&
      (scope !== 'thread' || !threadId || threadId.trim().length === 0 || !resourceId || resourceId.trim().length === 0)
    ) {
      throw new ObservationalMemorySourceWriteConflictError(
        'resetObservedThreadCursor requires a thread-scoped observational memory record.',
      );
    }
    return this.withMemoryStateRollback(resetObservedThreadCursor, () => {
      if (scope === 'thread' && threadId) {
        const thread = this.db.threads.get(threadId);
        if (thread?.resourceId && thread.resourceId !== resourceId) {
          throw new ObservationalMemorySourceWriteConflictError(
            'Observational memory source-write initialization resource does not own the thread.',
          );
        }
      }
      const key = this.getObservationalMemoryKey(threadId, resourceId);
      const existingRecords = this.db.observationalMemory.get(key) ?? [];
      if (resetObservedThreadCursor === true) {
        for (const existingRecord of existingRecords) {
          if (existingRecord.resourceId !== resourceId) {
            throw new ObservationalMemorySourceWriteConflictError(
              'Observational memory record does not belong to the requested resource.',
            );
          }
        }
      }
      const existingHead = this.getObservationalMemoryHead(key);
      if (existingHead) {
        if (existingHead.resourceId !== resourceId) {
          throw new ObservationalMemorySourceWriteConflictError(
            'Observational memory record does not belong to the requested resource.',
          );
        }
        if (!resetObservedThreadCursor) {
          return existingHead;
        }
        // Thread-only OM cursor reset: always rotate away from any existing
        // lineage so in-flight sync observers/bufferers targeting the prior
        // record ID cannot commit a stale cursor after backfill. Delete only
        // this thread's OM rows, leaving resource OM and all working memory intact.
        this.forgetObservationalMemoryGenerations(existingRecords);
        this.db.observationalMemory.delete(key);
      }
      if (resetObservedThreadCursor && threadId) {
        // Clear `metadata.mastra.om` (including any stale
        // `lastObservedMessageCursor` left after `om.clear()`) even when no OM
        // row currently exists, while leaving thread working memory untouched.
        const thread = this.db.threads.get(threadId);
        if (thread) {
          const isTitlePinned =
            isRecord(thread.metadata) &&
            isRecord(thread.metadata.mastra) &&
            isRecord(thread.metadata.mastra.om) &&
            thread.metadata.mastra.om.titlePinned === true;
          const cleaned = removeObservationalMemoryMetadata(thread.metadata, false);
          if (cleaned.removed) {
            this.db.threads.set(threadId, {
              ...thread,
              title: !isTitlePinned && cleaned.derivedTitle === thread.title ? '' : thread.title,
              metadata: cleaned.metadata,
              updatedAt: new Date(),
            });
            this.rotateThreadGeneration(threadId);
          }
        }
        // Strip observation/buffering/activation markers from stored messages
        // on this thread so step-zero boundary pruning cannot discard older
        // backfilled messages after the prior OM lineage was deleted.
        for (const msg of this.db.messages.values()) {
          if (msg.thread_id !== threadId) continue;
          const stripped = stripObservationalMemoryMarkersFromContent(msg.content);
          if (stripped.changed) {
            msg.content = stripped.content;
          }
        }
      }
      const now = new Date();

      const record: ObservationalMemoryRecord = {
        // Never reused: a write addressed to a cleared record must not land on its successor.
        id: crypto.randomUUID(),
        scope,
        threadId,
        resourceId,
        // Timestamps at top level
        createdAt: now,
        updatedAt: now,
        // lastObservedAt starts undefined - all messages are "unobserved" initially
        // This ensures historical data (like LongMemEval fixtures) works correctly
        lastObservedAt: undefined,
        originType: 'initial',
        generationCount: 0,
        supersededBy: null,
        activeObservations: '',
        // Buffering (for async observation/reflection)
        bufferedObservations: undefined,
        bufferedReflection: undefined,
        // Message tracking
        // Note: Message ID tracking removed in favor of cursor-based lastObservedAt
        // Token tracking
        totalTokensObserved: 0,
        observationTokenCount: 0,
        pendingMessageTokens: 0,
        // State flags
        isReflecting: false,
        isObserving: false,
        isBufferingObservation: false,
        isBufferingReflection: false,
        lastBufferedAtTokens: 0,
        lastBufferedAtTime: null,
        // Configuration
        config,
        // Timezone used for observation date formatting
        observedTimezone,
        // Extensible metadata (optional)
        metadata: {},
      };

      const stored = cloneObservationalMemoryBoundary(record, false);

      // Add as first record (most recent)
      const existing = this.db.observationalMemory.get(key) ?? [];
      this.db.observationalMemory.set(key, [stored, ...existing]);
      this.rotateObservationalMemoryGeneration(stored.id);

      return cloneObservationalMemoryBoundary(stored);
    });
  }

  async insertObservationalMemoryRecord(
    record: ObservationalMemoryRecord,
  ): Promise<StorageObservationalMemoryCloneReceipt> {
    const stored = cloneObservationalMemoryBoundary(record, false);
    const key = this.getObservationalMemoryKey(stored.threadId, stored.resourceId);
    // Every stored record reports liveness explicitly (`null` = live), like the other adapters.
    stored.supersededBy ??= null;
    const existing = this.db.observationalMemory.get(key) ?? [];
    const priorRecordIds = existing.map(existingRecord => existingRecord.id);
    // Insert in order by generationCount descending (newest first)
    let inserted = false;
    for (let i = 0; i < existing.length; i++) {
      if (stored.generationCount >= existing[i]!.generationCount) {
        existing.splice(i, 0, stored);
        inserted = true;
        break;
      }
    }
    if (!inserted) existing.push(stored);
    this.db.observationalMemory.set(key, existing);
    return {
      recordId: stored.id,
      threadId: stored.threadId,
      resourceId: stored.resourceId,
      storageGeneration: this.rotateObservationalMemoryGeneration(stored.id),
      priorRecordIds,
    };
  }

  async updateActiveObservations(input: UpdateActiveObservationsInput): Promise<void> {
    assertActiveObservationsApplied(await this.commitActiveObservations(input), input.id);
  }

  async commitActiveObservations(input: UpdateActiveObservationsInput): Promise<UpdateActiveObservationsResult> {
    this.assertFence(undefined, 'commitActiveObservations');
    const { id, observations, tokenCount, lastObservedAt, observedMessageIds, observationalMemoryWriteGuard } = input;
    const record = this.findObservationalMemoryRecordById(id);
    if (!record) {
      throw new Error(`Observational memory record not found: ${id}`);
    }
    if (observationalMemoryWriteGuard) {
      if (
        observationalMemoryWriteGuard.recordId !== id ||
        observationalMemoryWriteGuard.resourceId !== record.resourceId ||
        observationalMemoryWriteGuard.threadId !== record.threadId
      ) {
        throw new Error('Observational memory guard does not match the active observation record.');
      }
      // A generation that a concurrent reflection retired stays in this
      // lineage: answer `retired` so the caller recomposes on the new head
      // (PF-6182), instead of failing the observation.
      if (record.supersededBy) return { applied: false, reason: 'retired' };
      const current = this.db.observationalMemory.get(
        this.getObservationalMemoryKey(
          observationalMemoryWriteGuard.threadId,
          observationalMemoryWriteGuard.resourceId,
        ),
      )?.[0];
      if (current?.id !== observationalMemoryWriteGuard.recordId) {
        throw new Error('Observational memory generation is no longer current.');
      }
    }
    if (record.supersededBy) {
      return { applied: false, reason: 'retired' };
    }
    if (record.threadId !== null) {
      const owningThread = this.db.threads.get(record.threadId);
      if (owningThread && owningThread.resourceId !== record.resourceId) {
        throw new ObservationalMemorySourceWriteConflictError(
          'Thread ownership no longer matches the observational memory record.',
        );
      }
    }
    if (
      input.expectedActiveObservations !== undefined &&
      input.expectedActiveObservations !== record.activeObservations
    ) {
      return { applied: false, reason: 'conflict' };
    }

    record.activeObservations = observations;
    record.observationTokenCount = tokenCount;
    record.totalTokensObserved += tokenCount;
    // Reset pending tokens since we've now observed them
    record.pendingMessageTokens = 0;

    // Update timestamps (top-level, not in metadata). The cursor never moves backward.
    record.lastObservedAt = maxObservationCursor(record.lastObservedAt, lastObservedAt);
    record.updatedAt = new Date();

    // Store observed message IDs as safeguard against re-observation
    if (observedMessageIds) {
      record.observedMessageIds = [...observedMessageIds];
    }
    this.rotateObservationalMemoryGeneration(record.id);
    return { applied: true };
  }

  async updateBufferedObservations(input: UpdateBufferedObservationsInput): Promise<void> {
    await this.appendBufferedObservations(input);
  }

  async appendBufferedObservations(input: UpdateBufferedObservationsInput): Promise<UpdateBufferedObservationsResult> {
    this.assertFence(undefined, 'appendBufferedObservations');
    const { id, chunk } = input;
    if (!this.findObservationalMemoryRecordById(id)) {
      throw new Error(`Observational memory record not found: ${id}`);
    }
    // A superseded id is redirected to the head generation.
    const record = this.resolveLiveObservationalMemoryRecord(id)!;
    if (record.threadId !== null) {
      const owningThread = this.db.threads.get(record.threadId);
      if (owningThread && owningThread.resourceId !== record.resourceId) {
        throw new ObservationalMemorySourceWriteConflictError(
          'Thread ownership no longer matches the observational memory record.',
        );
      }
    }

    const existingChunks = Array.isArray(record.bufferedObservationChunks) ? record.bufferedObservationChunks : [];
    if (
      existingChunks.some(existing => existing.cycleId === chunk.cycleId) ||
      isBufferedChunkCoveredByCursor(chunk.lastObservedAt, record.lastObservedAt)
    ) {
      return { persisted: false, recordId: record.id };
    }

    // Create a new chunk with generated id and timestamp
    const newChunk: BufferedObservationChunk = cloneMemoryBoundaryValue({
      id: `ombuf-${crypto.randomUUID()}`,
      cycleId: chunk.cycleId,
      observations: chunk.observations,
      tokenCount: chunk.tokenCount,
      messageIds: chunk.messageIds,
      messageTokens: chunk.messageTokens,
      lastObservedAt: chunk.lastObservedAt,
      createdAt: new Date(),
      suggestedContinuation: chunk.suggestedContinuation,
      currentTask: chunk.currentTask,
      threadTitle: chunk.threadTitle,
      extractedValues: chunk.extractedValues,
      extractionFailures: chunk.extractionFailures,
    });

    // Add chunk to the array
    record.bufferedObservationChunks = [...existingChunks, newChunk];

    if (input.lastBufferedAtTime) {
      record.lastBufferedAtTime = maxObservationCursor(record.lastBufferedAtTime, input.lastBufferedAtTime) ?? null;
    }

    record.updatedAt = new Date();
    this.rotateObservationalMemoryGeneration(record.id);
    return { persisted: true, recordId: record.id };
  }

  async swapBufferedToActive(input: SwapBufferedToActiveInput): Promise<SwapBufferedToActiveResult> {
    this.assertFence(undefined, 'swapBufferedToActive');
    const { id, activationRatio, lastObservedAt } = input;
    const record = this.findObservationalMemoryRecordById(id);
    if (!record) {
      throw new Error(`Observational memory record not found: ${id}`);
    }
    const emptyResult: SwapBufferedToActiveResult = {
      chunksActivated: 0,
      messageTokensActivated: 0,
      observationTokensActivated: 0,
      messagesActivated: 0,
      activatedCycleIds: [],
      activatedMessageIds: [],
    };
    if (record.supersededBy) {
      return { ...emptyResult, retired: true };
    }

    // Activation always works on the stored list, so a chunk appended after the caller read
    // the record is never dropped. Caller-provided refreshed chunks only override token weights.
    const persistedChunks = Array.isArray(record.bufferedObservationChunks) ? record.bufferedObservationChunks : [];
    const refreshedWeights = new Map(
      (Array.isArray(input.bufferedChunks) ? input.bufferedChunks : []).map(c => [c.id, c.messageTokens]),
    );
    const chunks = persistedChunks.map(c =>
      refreshedWeights.has(c.id) ? { ...c, messageTokens: refreshedWeights.get(c.id)! } : c,
    );
    if (chunks.length === 0) {
      return emptyResult;
    }

    // Calculate target: how many message tokens to remove so that
    // (1 - activationRatio) * threshold worth of raw messages remain.
    // e.g., ratio=0.8, threshold=5000, pending=6000 → remove 6000 - 1000 = 5000
    const retentionFloor = input.messageTokensThreshold * (1 - activationRatio);
    const targetMessageTokens = Math.max(0, input.currentPendingTokens - retentionFloor);

    // Find the closest chunk boundary to the target, biased over (prefer removing
    // slightly more than the target so remaining context lands at or below retentionFloor).
    // Track both best-over and best-under boundaries so we can fall back to under
    // if the over boundary would overshoot by too much.
    let cumulativeMessageTokens = 0;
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

    let chunksToActivate: number;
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
    const activatedChunks = chunks.slice(0, chunksToActivate);
    const remainingChunks = persistedChunks.slice(chunksToActivate);

    // Combine activated chunks into content
    const activatedContent = activatedChunks.map(c => c.observations).join('\n\n');
    const activatedTokens = activatedChunks.reduce((sum, c) => sum + c.tokenCount, 0);
    const activatedMessageTokens = activatedChunks.reduce((sum, c) => sum + (c.messageTokens ?? 0), 0);
    const activatedMessageCount = activatedChunks.reduce((sum, c) => sum + c.messageIds.length, 0);
    const activatedCycleIds = activatedChunks.map(c => c.cycleId).filter((id): id is string => !!id);
    const activatedMessageIds = activatedChunks.flatMap(c => c.messageIds);

    // Derive lastObservedAt from the latest activated chunk, or use provided value
    const latestChunk = activatedChunks[activatedChunks.length - 1];
    const derivedLastObservedAt = lastObservedAt
      ? new Date(lastObservedAt)
      : latestChunk?.lastObservedAt
        ? new Date(latestChunk.lastObservedAt)
        : new Date();

    // Append activated content to active observations with message boundary for cache stability
    if (record.activeObservations) {
      const boundary = `\n\n--- message boundary (${derivedLastObservedAt.toISOString()}) ---\n\n`;
      record.activeObservations = `${record.activeObservations}${boundary}${activatedContent}`;
    } else {
      record.activeObservations = activatedContent;
    }

    // Update observation token count
    record.observationTokenCount = (record.observationTokenCount ?? 0) + activatedTokens;

    // Decrement pending message tokens (clamped to zero)
    record.pendingMessageTokens = Math.max(0, (record.pendingMessageTokens ?? 0) - activatedMessageTokens);

    // NOTE: We intentionally do NOT add activatedMessageIds to record.observedMessageIds.
    // observedMessageIds is used by getUnobservedMessages to filter future messages.
    // Since AI SDK may reuse message IDs for new content, adding them here would
    // permanently block new content from being observed. Instead, we return
    // activatedMessageIds so the caller can remove them from messageList directly.

    // Update buffered state with remaining chunks
    record.bufferedObservationChunks = remainingChunks.length > 0 ? remainingChunks : undefined;

    // Update timestamps. The cursor never moves backward.
    record.lastObservedAt = maxObservationCursor(record.lastObservedAt, derivedLastObservedAt);
    record.updatedAt = new Date();
    this.rotateObservationalMemoryGeneration(record.id);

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
  }

  async createReflectionGeneration(input: CreateReflectionGenerationInput): Promise<ObservationalMemoryRecord> {
    this.assertFence(undefined, 'createReflectionGeneration');
    const { currentRecord } = input;
    const stored = this.findObservationalMemoryRecordById(currentRecord.id);
    // An erased or cleared generation fails closed instead of reporting success.
    if (!stored) throw new Error('Observational memory generation is no longer current.');
    if (stored.supersededBy) {
      const live = this.resolveLiveObservationalMemoryRecord(stored.id);
      return live ? cloneObservationalMemoryBoundary(live) : currentRecord;
    }
    const storedKey = this.getObservationalMemoryKey(stored.threadId, stored.resourceId);
    if (this.getStoredObservationalMemoryHead(storedKey)?.id !== stored.id) {
      throw new Error('Observational memory generation is no longer current.');
    }
    const plan = planReflectionGenerationText({
      storedObservations: stored.activeObservations,
      storedObservationTokenCount: stored.observationTokenCount,
      snapshotObservations: currentRecord.activeObservations,
      snapshotObservationTokenCount: currentRecord.observationTokenCount,
      reflection: input.reflection,
      tokenCount: input.tokenCount,
    });
    if (!plan) return cloneObservationalMemoryBoundary(stored);
    return this.rollOverObservationalMemory(
      stored,
      plan.observations,
      plan.tokenCount,
      input.newRecordId,
      input.currentRecord.metadata,
    );
  }

  /**
   * Create the next generation from the stored record and retire the stored record in one
   * synchronous step. Buffered chunks move to the new generation; buffering state, flags,
   * counters, and the cursor carry over; buffered reflection state does not.
   */
  private rollOverObservationalMemory(
    stored: ObservationalMemoryRecord,
    observations: string,
    tokenCount: number,
    newRecordId?: string,
    snapshotMetadata?: Record<string, unknown>,
  ): ObservationalMemoryRecord {
    const key = this.getObservationalMemoryKey(stored.threadId, stored.resourceId);
    const now = new Date();
    const chunks = Array.isArray(stored.bufferedObservationChunks) ? stored.bufferedObservationChunks : [];

    const newRecord: ObservationalMemoryRecord = {
      id: newRecordId ?? crypto.randomUUID(),
      scope: stored.scope,
      threadId: stored.threadId,
      resourceId: stored.resourceId,
      // Timestamps at top level
      createdAt: now,
      updatedAt: now,
      // Carried verbatim: inventing a cursor here would mark unobserved messages (and moved chunks) as observed.
      lastObservedAt: stored.lastObservedAt,
      originType: 'reflection',
      generationCount: stored.generationCount + 1,
      supersededBy: null,
      activeObservations: observations,
      bufferedObservationChunks: chunks.length > 0 ? [...chunks] : undefined,
      config: stored.config,
      totalTokensObserved: stored.totalTokensObserved,
      observationTokenCount: tokenCount,
      pendingMessageTokens: stored.pendingMessageTokens ?? 0,
      isReflecting: false,
      isObserving: false,
      isBufferingObservation: stored.isBufferingObservation ?? false,
      isBufferingReflection: false,
      lastBufferedAtTokens: stored.lastBufferedAtTokens ?? 0,
      lastBufferedAtTime: stored.lastBufferedAtTime ?? null,
      // Timezone used for observation date formatting
      observedTimezone: stored.observedTimezone,
      // Extensible metadata (optional): drop per-record observer ownership
      // leases because reflection starts a fresh generation with isObserving=false.
      metadata: (() => {
        const copied = cloneMemoryBoundaryValue({ ...(stored.metadata ?? {}), ...(snapshotMetadata ?? {}) });
        delete copied._observingOwners;
        return copied;
      })(),
    };

    // Retire the stored record: chunks moved, liveness marker set (never cleared).
    stored.bufferedObservationChunks = undefined;
    stored.supersededBy = newRecord.id;
    stored.updatedAt = now;
    this.rotateObservationalMemoryGeneration(stored.id);

    const storedNext = cloneObservationalMemoryBoundary(newRecord, false);

    // Add as first record (most recent)
    const existing = this.db.observationalMemory.get(key) ?? [];
    this.db.observationalMemory.set(key, [storedNext, ...existing]);
    this.rotateObservationalMemoryGeneration(storedNext.id);

    return cloneObservationalMemoryBoundary(storedNext);
  }

  async updateBufferedReflection(input: UpdateBufferedReflectionInput): Promise<void> {
    this.assertFence(undefined, 'updateBufferedReflection');
    const { id, reflection, tokenCount, inputTokenCount, reflectedObservationLineCount } = input;
    const record = this.findObservationalMemoryRecordById(id);
    if (!record) {
      throw new Error(`Observational memory record not found: ${id}`);
    }

    const existing = record.bufferedReflection || '';
    record.bufferedReflection = existing ? `${existing}\n\n${reflection}` : reflection;
    record.bufferedReflectionTokens = (record.bufferedReflectionTokens || 0) + tokenCount;
    record.bufferedReflectionInputTokens = (record.bufferedReflectionInputTokens || 0) + inputTokenCount;
    record.reflectedObservationLineCount = reflectedObservationLineCount;
    record.updatedAt = new Date();
    this.rotateObservationalMemoryGeneration(record.id);
  }

  async swapBufferedReflectionToActive(input: SwapBufferedReflectionToActiveInput): Promise<ObservationalMemoryRecord> {
    this.assertFence(undefined, 'swapBufferedReflectionToActive');
    const { currentRecord } = input;
    const record = this.findObservationalMemoryRecordById(currentRecord.id);
    if (!record) return currentRecord;
    if (record.supersededBy) {
      const live = this.resolveLiveObservationalMemoryRecord(record.id);
      return live ? cloneObservationalMemoryBoundary(live) : currentRecord;
    }

    if (!record.bufferedReflection) {
      throw new Error('No buffered reflection to swap');
    }
    // Only appends may have happened since the caller's snapshot; a rewrite invalidates
    // the reflected line count.
    if (!isAppendOnlySince(record.activeObservations, currentRecord.activeObservations)) {
      return cloneObservationalMemoryBoundary(record);
    }
    // The swap must consume the buffer and reflected line count the caller read; another
    // writer may have extended both since, which the activated text alone cannot reveal.
    if (!isBufferedReflectionUnchangedSince(record, currentRecord)) {
      return cloneObservationalMemoryBoundary(record);
    }

    const bufferedReflection = record.bufferedReflection;
    const reflectedLineCount = record.reflectedObservationLineCount ?? 0;

    // Split current activeObservations by the boundary line count.
    // Lines 0..reflectedLineCount were reflected on → replaced by bufferedReflection.
    // Lines after reflectedLineCount were added after reflection started → kept as-is.
    const currentObservations = record.activeObservations ?? '';
    const allLines = currentObservations.split('\n');
    const unreflectedLines = allLines.slice(reflectedLineCount);
    const unreflectedContent = unreflectedLines.join('\n').trim();

    // New activeObservations = bufferedReflection + unreflected observations
    const newObservations = unreflectedContent ? `${bufferedReflection}\n\n${unreflectedContent}` : bufferedReflection;

    // tokenCount is computed by the processor from its snapshot; add tokens appended since.
    const tokenCount =
      input.tokenCount + Math.max(0, (record.observationTokenCount ?? 0) - (currentRecord.observationTokenCount ?? 0));
    const newRecord = this.rollOverObservationalMemory(
      record,
      newObservations,
      tokenCount,
      input.newRecordId,
      currentRecord.metadata,
    );
    // Mark the successor before clearing the retired record: a caller holding the live stored
    // record (as getObservationalMemory returns it) passes that same object as currentRecord.
    const result = withBufferedReflectionVerified(newRecord, currentRecord);

    // Clear buffered state on old record
    record.bufferedReflection = undefined;
    record.bufferedReflectionTokens = undefined;
    record.bufferedReflectionInputTokens = undefined;
    record.reflectedObservationLineCount = undefined;
    this.rotateObservationalMemoryGeneration(record.id);

    return result;
  }

  async setReflectingFlag(id: string, isReflecting: boolean): Promise<void> {
    const record = this.findObservationalMemoryRecordById(id);
    if (!record) {
      throw new Error(`Observational memory record not found: ${id}`);
    }

    record.isReflecting = isReflecting;
    record.updatedAt = new Date();
    this.rotateObservationalMemoryGeneration(record.id);
  }

  async setObservingFlag(id: string, isObserving: boolean, ownerId?: string): Promise<void> {
    const record = this.findObservationalMemoryRecordById(id);
    if (!record) {
      throw new Error(`Observational memory record not found: ${id}`);
    }

    if (ownerId) {
      const meta = isRecord(record.metadata) ? { ...record.metadata } : {};
      const existingOwners = Array.isArray(meta._observingOwners)
        ? meta._observingOwners.filter((entry): entry is string => typeof entry === 'string')
        : [];
      const nextOwners = isObserving
        ? existingOwners.includes(ownerId)
          ? existingOwners
          : [...existingOwners, ownerId]
        : existingOwners.filter(entry => entry !== ownerId);
      if (nextOwners.length > 0) {
        meta._observingOwners = nextOwners;
        record.metadata = meta;
        record.isObserving = true;
      } else {
        delete meta._observingOwners;
        record.metadata = Object.keys(meta).length > 0 ? meta : undefined;
        record.isObserving = false;
      }
    } else {
      if (!isObserving && isRecord(record.metadata) && '_observingOwners' in record.metadata) {
        const meta = { ...record.metadata };
        delete meta._observingOwners;
        record.metadata = Object.keys(meta).length > 0 ? meta : undefined;
      }
      record.isObserving = isObserving;
    }
    record.updatedAt = new Date();
    this.rotateObservationalMemoryGeneration(record.id);
  }

  async setBufferingObservationFlag(id: string, isBuffering: boolean, lastBufferedAtTokens?: number): Promise<void> {
    const record = this.resolveLiveObservationalMemoryRecord(id);
    if (!record) {
      throw new Error(`Observational memory record not found: ${id}`);
    }

    record.isBufferingObservation = isBuffering;
    if (lastBufferedAtTokens !== undefined) {
      record.lastBufferedAtTokens = lastBufferedAtTokens;
    }
    record.updatedAt = new Date();
    this.rotateObservationalMemoryGeneration(record.id);
  }

  async setBufferingReflectionFlag(id: string, isBuffering: boolean): Promise<void> {
    const record = this.findObservationalMemoryRecordById(id);
    if (!record) {
      throw new Error(`Observational memory record not found: ${id}`);
    }

    record.isBufferingReflection = isBuffering;
    record.updatedAt = new Date();
    this.rotateObservationalMemoryGeneration(record.id);
  }

  async clearObservationalMemory(
    threadId: string | null,
    resourceId: string,
    options?: ClearObservationalMemoryOptions,
  ): Promise<void> {
    const key = this.getObservationalMemoryKey(threadId, resourceId);
    const records = this.db.observationalMemory.get(key) ?? [];
    assertObservationalMemoryClearExpectation(records[0] ?? null, resourceId, options);
    this.forgetObservationalMemoryGenerations(records);
    this.db.observationalMemory.delete(key);
  }

  private retractObservationalMemoryState(input: RetractObservationalMemoryInput): RetractObservationalMemoryResult {
    const resourceKey = this.getObservationalMemoryKey(null, input.resourceId);
    const threadKey = this.getObservationalMemoryKey(input.threadId, input.resourceId);
    const resourceRecords = this.db.observationalMemory.get(resourceKey) ?? [];
    const threadRecords = this.db.observationalMemory.get(threadKey) ?? [];
    const clearedScopes: Array<'resource' | 'thread'> = [];
    if (resourceRecords.length > 0) clearedScopes.push('resource');
    if (threadRecords.length > 0) clearedScopes.push('thread');

    const sourceWriteSuccessor = input.sourceWriteSuccessor;
    let successorRecord: ObservationalMemoryRecord | undefined;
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

      const scopedRecords = [...resourceRecords, ...threadRecords];
      const existingSuccessor = this.findObservationalMemoryRecordById(sourceWriteSuccessor.successorRecordId);
      if (existingSuccessor) {
        if (
          !scopedRecords.includes(existingSuccessor) ||
          !matchesSourceWriteSuccessor(existingSuccessor, sourceWriteSuccessor, input)
        ) {
          throw new ObservationalMemorySourceWriteConflictError(
            'Observational memory source-write successor provenance does not match.',
          );
        }
        return {
          clearedScopes,
          clearedResourceWorkingMemory: false,
          clearedThreadMetadata: false,
          sourceWriteGuard: {
            recordId: existingSuccessor.id,
            threadId: existingSuccessor.threadId,
            resourceId: existingSuccessor.resourceId,
          },
        };
      }

      const predecessorRecord = scopedRecords.find(record =>
        matchesSourceWriteGuard(record, sourceWriteSuccessor.predecessor),
      );
      if (!predecessorRecord) {
        throw new ObservationalMemorySourceWriteConflictError(
          'The captured observational memory predecessor no longer exists.',
        );
      }
      successorRecord = {
        id: sourceWriteSuccessor.successorRecordId,
        scope: predecessorRecord.scope,
        threadId: predecessorRecord.threadId,
        resourceId: predecessorRecord.resourceId,
        createdAt: new Date(),
        updatedAt: new Date(),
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
        config: cloneMemoryBoundaryValue(predecessorRecord.config),
        metadata: {
          [OBSERVATIONAL_MEMORY_SOURCE_WRITE_SUCCESSOR_METADATA_KEY]: {
            predecessor: cloneMemoryBoundaryValue(sourceWriteSuccessor.predecessor),
          },
        },
        observedTimezone: predecessorRecord.observedTimezone,
      };
    }

    this.forgetObservationalMemoryGenerations(resourceRecords);
    this.forgetObservationalMemoryGenerations(threadRecords);
    this.db.observationalMemory.delete(resourceKey);
    this.db.observationalMemory.delete(threadKey);

    if (successorRecord) {
      const successorKey = this.getObservationalMemoryKey(successorRecord.threadId, successorRecord.resourceId);
      this.db.observationalMemory.set(successorKey, [cloneObservationalMemoryBoundary(successorRecord, false)]);
      this.rotateObservationalMemoryGeneration(successorRecord.id);
    }

    const resourceManagedWorkingMemoryScopes = getManagedWorkingMemoryScopes(
      resourceRecords,
      input.managedWorkingMemoryScope,
    );
    const threadManagedWorkingMemoryScopes = getManagedWorkingMemoryScopes(
      threadRecords,
      input.managedWorkingMemoryScope,
    );
    const resource = this.db.resources.get(input.resourceId);
    let clearedResourceWorkingMemory = false;
    if (
      resource &&
      (resourceManagedWorkingMemoryScopes.has('resource') || threadManagedWorkingMemoryScopes.has('resource')) &&
      (resource.workingMemory !== undefined || hasWorkingMemorySnapshotControls(resource.metadata))
    ) {
      if (hasWorkingMemorySnapshotControls(resource.metadata)) {
        const current = readWorkingMemorySnapshot(resource.workingMemory, resource.metadata);
        const next = retractObserverWorkingMemorySnapshot(current);
        clearedResourceWorkingMemory = next.value !== current.value;
        if (next !== current) {
          this.db.resources.set(input.resourceId, {
            ...resource,
            workingMemory: next.value ?? undefined,
            metadata: writeWorkingMemorySnapshotMetadata(resource.metadata, next),
            updatedAt: new Date(),
          });
        }
      } else {
        clearedResourceWorkingMemory = true;
        this.db.resources.set(input.resourceId, {
          ...resource,
          workingMemory: undefined,
          updatedAt: new Date(),
        });
      }
    }

    let clearedThreadMetadata = false;
    const threads =
      resourceRecords.length > 0
        ? [...this.db.threads.values()].filter(thread => thread.resourceId === input.resourceId)
        : threadRecords.length > 0
          ? [this.db.threads.get(input.threadId)].filter((thread): thread is StorageThreadType => thread !== undefined)
          : [];
    for (const thread of threads) {
      const clearWorkingMemory =
        resourceManagedWorkingMemoryScopes.has('thread') ||
        (thread.id === input.threadId && threadManagedWorkingMemoryScopes.has('thread'));
      const hasControls = clearWorkingMemory && hasWorkingMemorySnapshotControls(thread.metadata);
      const cleaned = removeObservationalMemoryMetadata(thread.metadata, clearWorkingMemory && !hasControls);
      let metadata = cleaned.metadata;
      let workingMemoryStateChanged = false;
      if (hasControls) {
        const currentValue = typeof thread.metadata?.workingMemory === 'string' ? thread.metadata.workingMemory : null;
        const current = readWorkingMemorySnapshot(currentValue, thread.metadata);
        const next = retractObserverWorkingMemorySnapshot(current);
        workingMemoryStateChanged = next !== current;
        metadata = writeWorkingMemorySnapshotMetadata(metadata, next);
        if (next.value === null) delete metadata.workingMemory;
        else metadata.workingMemory = next.value;
      }
      if (!cleaned.removed && !workingMemoryStateChanged) continue;
      clearedThreadMetadata = true;
      this.db.threads.set(thread.id, {
        ...thread,
        title: cleaned.derivedTitle === thread.title ? '' : thread.title,
        metadata,
        updatedAt: new Date(),
      });
      this.rotateThreadGeneration(thread.id);
    }

    return {
      clearedScopes,
      clearedResourceWorkingMemory,
      clearedThreadMetadata,
      ...(successorRecord
        ? {
            sourceWriteGuard: {
              recordId: successorRecord.id,
              threadId: successorRecord.threadId,
              resourceId: successorRecord.resourceId,
            },
          }
        : {}),
    };
  }

  async retractObservationalMemory(input: RetractObservationalMemoryInput): Promise<RetractObservationalMemoryResult> {
    const resourceId = input.resourceId;
    const threadId = input.threadId;
    const managedWorkingMemoryScope = input.managedWorkingMemoryScope;
    const rawSuccessor = input.sourceWriteSuccessor;
    let sourceWriteSuccessor: ObservationalMemorySourceWriteSuccessor | undefined;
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
    const assertCurrentFence = () => {
      if (resolvedFence && !matchesRunFence(this.db.runFences.get(resolvedFence.runId), resolvedFence)) {
        throw new RunFenceConflictError(resolvedFence, 'retractObservationalMemory');
      }
    };
    assertCurrentFence();
    return this.withMemoryStateRollback(true, () => {
      const result = this.retractObservationalMemoryState({
        resourceId,
        threadId,
        ...(managedWorkingMemoryScope ? { managedWorkingMemoryScope } : {}),
        ...(sourceWriteSuccessor ? { sourceWriteSuccessor } : {}),
      });
      assertCurrentFence();
      return result;
    });
  }

  async setPendingMessageTokens(id: string, tokenCount: number): Promise<void> {
    const record = this.resolveLiveObservationalMemoryRecord(id);
    if (!record) {
      throw new Error(`Observational memory record not found: ${id}`);
    }

    record.pendingMessageTokens = tokenCount;
    record.updatedAt = new Date();
    this.rotateObservationalMemoryGeneration(record.id);
  }

  async updateObservationalMemoryConfig(input: UpdateObservationalMemoryConfigInput): Promise<void> {
    const record = this.findObservationalMemoryRecordById(input.id);
    if (!record) {
      throw new Error(`Observational memory record not found: ${input.id}`);
    }

    record.config = cloneMemoryBoundaryValue(
      this.deepMergeConfig(record.config as Record<string, unknown>, cloneMemoryBoundaryValue(input.config)),
    );
    record.updatedAt = new Date();
    this.rotateObservationalMemoryGeneration(record.id);
  }

  /**
   * Helper to find an observational memory record by ID across all keys
   */
  private findObservationalMemoryRecordById(id: string): ObservationalMemoryRecord | null {
    for (const records of this.db.observationalMemory.values()) {
      const record = records.find(r => r.id === id);
      if (record) return record;
    }
    return null;
  }

  private assertSourceWriteGuardForThread(
    guard: ObservationalMemorySourceWriteGuard,
    threadId: string,
    resourceId: string,
  ): void {
    if (guard.resourceId !== resourceId || (guard.threadId !== null && guard.threadId !== threadId)) {
      throw new ObservationalMemorySourceWriteConflictError(
        'Observational memory source write guard does not match the target thread.',
      );
    }
    const record = this.findObservationalMemoryRecordById(guard.recordId);
    if (!record || record.threadId !== guard.threadId || record.resourceId !== guard.resourceId) {
      throw new ObservationalMemorySourceWriteConflictError();
    }
  }
}
