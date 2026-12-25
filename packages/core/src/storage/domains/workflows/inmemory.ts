import { randomUUID } from 'node:crypto';
import type {
  StepResult,
  WorkflowRunStatus,
  WorkflowRunState,
  WorkflowTerminalDestinationReceiptRecord,
  WorkflowTerminalEffectRecord,
  WorkflowTerminalSnapshotRecord,
  WorkflowTerminalizationRecord,
} from '../../../workflows';
import {
  applyWorkflowTerminalParentContinuationPatch,
  copyWorkflowTerminalParentContinuationContract,
  WorkflowTerminalContinuationStoredStateError,
} from '../../../workflows/terminal-continuation';
import {
  materializeWorkflowTerminalCanonicalJsonObject,
  validateWorkflowTerminalRecoveryParentFrameGraphBinding,
} from '../../../workflows/terminal-recovery';
import { normalizePerPage } from '../../base';
import { matchesRunFence, resolveRunFence, RunFenceConflictError } from '../../run-fencing';
import type {
  ClaimRunOwnershipInput,
  ClaimRunOwnershipResult,
  RenewRunOwnershipInput,
  RenewRunOwnershipResult,
  RunFence,
  RunOwnershipRecord,
} from '../../run-fencing';
import type {
  AdvanceWorkflowTerminalizationInput,
  AdvanceWorkflowTerminalizationResult,
  ClaimWorkflowTerminalizationInput,
  ClaimWorkflowTerminalizationResult,
  DeleteCompletedWorkflowTerminalizationsInput,
  DeleteCompletedWorkflowTerminalizationsResult,
  GetWorkflowTerminalizationInput,
  GetWorkflowTerminalizationResult,
  GetWorkflowRunTerminalStatusInput,
  GetWorkflowRunTerminalStatusResult,
  GetWorkflowTerminalEffectForDispatchInput,
  GetWorkflowTerminalEffectForDispatchResult,
  GetWorkflowTerminalDestinationReceiptInput,
  GetWorkflowTerminalDestinationReceiptResult,
  GetWorkflowTerminalParentContextInput,
  GetWorkflowTerminalParentContextResult,
  GetWorkflowTerminalContinuationPlanInput,
  GetWorkflowTerminalContinuationPlanResult,
  PersistWorkflowTerminalStateInput,
  PersistWorkflowTerminalStateResult,
  PrepareWorkflowTerminalEffectInput,
  PrepareWorkflowTerminalEffectResult,
  ReserveWorkflowTerminalDestinationReceiptInput,
  ReserveWorkflowTerminalDestinationReceiptResult,
  ApplyWorkflowTerminalParentEffectInput,
  ApplyWorkflowTerminalParentEffectResult,
  BindWorkflowNestedRunOwnershipInput,
  BindWorkflowNestedRunOwnershipResult,
  AdmitWorkflowNestedRunInput,
  AdmitWorkflowNestedRunResult,
  AdmitWorkflowResumeInput,
  AdmitWorkflowResumeResult,
  ConsumeWorkflowResumeResult,
  ConsumeWorkflowResumeResultInput,
  FinalizeWorkflowResumeInput,
  FinalizeWorkflowResumeResult,
  PersistWorkflowStepUpdateInput,
  PersistWorkflowStepUpdateResult,
  DeleteWorkflowRunIfGenerationInput,
  DeleteWorkflowRunIfGenerationResult,
  CreateWorkflowSnapshotIfAbsentInput,
  CreateWorkflowSnapshotIfAbsentResult,
  PersistWorkflowTerminalRecoveryAncestryInput,
  PersistWorkflowTerminalRecoveryAncestryResult,
  GetWorkflowTerminalRecoveryAncestryResult,
  ReleaseWorkflowTerminalizationInput,
  ReleaseWorkflowTerminalizationResult,
  RollbackWorkflowResumeInput,
  RollbackWorkflowResumeResult,
  StorageWorkflowRun,
  WorkflowRun,
  WorkflowRunMetadata,
  WorkflowRuns,
  StorageListWorkflowRunsInput,
  UpdateWorkflowStateOptions,
  WorkflowTerminalContinuationPlanRecord,
  WorkflowTerminalizationCapabilities,
  WorkflowResumeCapabilities,
  WorkflowSnapshotHandoffCapabilities,
  WorkflowSnapshotHandoffCanonicalState,
  WorkflowSnapshotHandoffRecord,
  ClaimWorkflowSnapshotHandoffInput,
  ClaimWorkflowSnapshotHandoffResult,
  TransitionWorkflowSnapshotHandoffInput,
  TransitionWorkflowSnapshotHandoffResult,
  CompleteWorkflowSnapshotHandoffInput,
  CompleteWorkflowSnapshotHandoffResult,
  ReleaseWorkflowSnapshotHandoffInput,
  ReleaseWorkflowSnapshotHandoffResult,
  ListWorkflowSnapshotHandoffsInput,
  ListWorkflowSnapshotHandoffsResult,
  DeleteWorkflowRunClosureInput,
  DeleteWorkflowRunClosureResult,
  CancelWorkflowRunForErasureInput,
  CancelWorkflowRunForErasureResult,
  ListWorkflowRunClosuresByResourceInput,
  ListWorkflowRunClosuresByResourceResult,
  ListWorkflowRunsByThreadForErasureInput,
  ListWorkflowRunsByThreadForErasureResult,
  WorkflowRunThreadErasureEntry,
  WorkflowRunThreadErasureRows,
  WorkflowRunClosureEntry,
  WorkflowExecutionState,
  UpdateWorkflowResultsResult,
} from '../../types';
import { STALE_EXECUTION_RESULT, matchesExpectedWorkflowStatus, matchesExpectedWorkflowState } from '../../types';
import {
  createEmptyWorkflowSnapshot,
  isEmptyWorkflowSnapshot,
  mergeStepResult,
  mergeWorkflowStepResult,
  validateWorkflowSnapshotTimestampForFinalState,
} from '../../workflow-snapshot';
import {
  WorkflowSnapshotHandoffFenceError,
  WorkflowStaleSnapshotPersistError,
  compareWorkflowSnapshotHandoffCursors,
  isWorkflowSnapshotHandoffReleasable,
  isWorkflowSnapshotHandoffRetainedOutcome,
  materializeWorkflowSnapshotHandoffSnapshot,
  pinWorkflowCasGuardValue,
  validateWorkflowSnapshotHandoffClaimGeneration,
  validateWorkflowSnapshotHandoffFence,
  validateWorkflowSnapshotHandoffIdentity,
  validateWorkflowSnapshotHandoffLimit,
  workflowSnapshotHandoffCanonicalStatesEqual,
  workflowSnapshotHandoffSnapshotsEqual,
  compareWorkflowRunClosureCursors,
  isSettledWorkflowRunStatus,
  validateWorkflowRunClosureIdentity,
  captureWorkflowRunClosureListInput,
  captureWorkflowRunThreadErasureListInput,
  classifyWorkflowSnapshotThreadErasure,
  classifyWorkflowTerminalEnvelopeThreadErasure,
  isWorkflowSnapshotThreadErasureContentFree,
  WORKFLOW_SNAPSHOT_THREAD_ERASURE_LOOP_WORKFLOWS,
  workflowRunThreadErasureSharedRunIds,
} from '../../workflow-snapshot-handoff';
import type { WorkflowThreadErasureRowClass } from '../../workflow-snapshot-handoff';
import type { InMemoryDB, WorkflowTerminalParentRevisionState } from '../inmemory-db';
import { WorkflowsStorage } from './base';
import {
  applyStateColumnsWrite,
  latestStepResults,
  materializeState,
  materializeWorkflowRun,
  pickStateKeys,
  stateBaseOf,
  stateColumnsWrite,
  summarizeStepResult,
  unusedStateEntries,
} from './journal';
import type {
  StateRef,
  StateVersion,
  StoredStateColumns,
  StoredWorkflowRun,
  StoredWorkflowRunHeader,
  WorkflowRunAppendHeader,
  WorkflowRunAppendResult,
  WorkflowRunEntry,
  WorkflowRunHeader,
} from './journal';
import {
  admitWorkflowResumeRecord,
  consumeWorkflowResumeResultRecord,
  finalizeWorkflowResumeRecord,
  persistWorkflowStepUpdateRecord,
  rollbackWorkflowResumeRecord,
} from './resume';
import { getSnapshotMemoryInfo } from './snapshot-memory-info';
import type { StatePatchOp } from './state-patch';
import {
  advanceWorkflowTerminalizationRecord,
  bindWorkflowNestedRunOwnershipRecord,
  captureWorkflowRunIdentity,
  captureWorkflowNestedRunAdmissionInput,
  claimWorkflowTerminalizationRecord,
  copyWorkflowTerminalizationRecord,
  copyWorkflowTerminalEffectRecord,
  copyWorkflowTerminalDestinationReceiptRecord,
  copyWorkflowTerminalContinuationPlanRecord,
  copyWorkflowTerminalRecoveryAncestryRecord,
  createWorkflowTerminalRecoveryAncestryRecord,
  getWorkflowTerminalDestinationReceiptRecord,
  getWorkflowTerminalEffectForDispatchRecord,
  getWorkflowTerminalContinuationPlanRecord,
  getWorkflowTerminalSnapshotRecordHash,
  materializeWorkflowTerminalEffectDescriptor,
  materializeWorkflowTerminalEffectKind,
  observeWorkflowTerminalizationRecord,
  observeWorkflowTerminalEffectRecord,
  observeWorkflowTerminalContinuationPlanRecord,
  persistWorkflowTerminalStateRecord,
  prepareWorkflowTerminalEffectRecord,
  reserveWorkflowTerminalDestinationReceiptRecord,
  prepareWorkflowTerminalParentApplicationRecords,
  finalizeWorkflowTerminalParentApplicationRecords,
  releaseWorkflowTerminalizationRecord,
  validateWorkflowTerminalizationClaim,
  validateWorkflowTerminalEffectIntegrity,
  validateWorkflowTerminalEffectJournalLink,
  validateWorkflowTerminalDestinationReceiptIntegrity,
  validateWorkflowTerminalizationFence,
  validateWorkflowTerminalizationRunIdentity,
  validateWorkflowTerminalizationIdentity,
  validateWorkflowNestedRunOwnershipInput,
  validateWorkflowNestedRunInitialSnapshot,
  inspectWorkflowNestedRunRetainedSnapshot,
  validateWorkflowRunSnapshotShape,
  validateWorkflowTerminalSnapshotJournalLink,
  validateWorkflowTerminalEffectRecoveryLink,
  validateWorkflowTerminalRecoveryAncestryRecord,
  sameWorkflowTerminalRecoveryAncestry,
  WORKFLOW_TERMINAL_PARENT_APPLICATION_CONSUMER_ID,
} from './terminalization';

/**
 * Deep-clone in-memory workflow state.
 *
 * We previously used `JSON.parse(JSON.stringify(x))` here, but the agent loop
 * and workflow engine legitimately place values in step results that don't
 * survive JSON round-tripping:
 * - `Date` instances (e.g. `response.timestamp`) — JSON turns them into ISO
 *   strings, downstream consumers that do `.getTime()` then break.
 * - Explicitly-`undefined` properties (e.g. `headers`, `providerMetadata`,
 *   `usage.{cacheRead, cacheWrite, reasoning}`) — JSON drops keys with
 *   `undefined` values, breaking snapshot assertions that include them.
 * - `Error` instances (e.g. tool execution failures, AssertionErrors from
 *   inside `tool.execute`) — JSON strips `message`/`name`/`stack` (non-
 *   enumerable). `structuredClone` isn't enough either — it preserves the
 *   Error type but drops subclass-specific enumerable props (`actual`,
 *   `expected`, `operator`).
 *
 * The custom walk below preserves all of that. It also handles builtins with
 * internal slots explicitly — `Map`, `Set`, `RegExp`, `URL`, `ArrayBuffer`,
 * typed arrays, and `DataView` — because cloning them via `Object.create(proto)`
 * would produce a value that passes `instanceof` but whose methods throw (the
 * internal slots were never initialized). Null-prototype dictionaries keep
 * their null prototype.
 */
/** @internal Exported for testing only. */
export function cloneRunData<T>(value: T): T {
  return deepCloneForRun(value, new Map()) as T;
}

/**
 * A storage v2 run's state (or state patch) as stored: its JSON form, as the SQL stores keep it, so
 * every store loads the same state (the evented engine diffs against it as JSON).
 */
function storedJson<T>(state: T): T {
  return JSON.parse(JSON.stringify(state));
}

/**
 * A storage v2 run's header as stored. Its request context is kept as JSON, like the SQL stores
 * keep it: request contexts can hold live objects (a chat thread referencing this store, say), which
 * every later write and read would otherwise copy.
 */
function storedRunHeader({ requestContext, ...header }: WorkflowRunHeader): WorkflowRunHeader {
  return { ...cloneRunData(header), ...(requestContext && { requestContext: storedJson(requestContext) }) };
}

/**
 * A structural copy that never invokes a caller accessor: data properties are copied
 * recursively, accessors are copied as accessors. An accessor read on the copy
 * then mutates the copy, never the stored row.
 */
function detachedErasureCopy(value: unknown, seen = new Map<object, unknown>()): unknown {
  if (value === null || typeof value !== 'object') return value;
  const known = seen.get(value);
  if (known !== undefined) return known;
  // Collections are copied entry by entry through the same memo, so their
  // entries are detached too and references shared with the rest of the
  // payload stay shared.
  if (value instanceof Map) {
    const map = new Map<unknown, unknown>();
    seen.set(value, map);
    for (const [key, entry] of value) map.set(detachedErasureCopy(key, seen), detachedErasureCopy(entry, seen));
    return map;
  }
  if (value instanceof Set) {
    const set = new Set<unknown>();
    seen.set(value, set);
    for (const entry of value) set.add(detachedErasureCopy(entry, seen));
    return set;
  }
  // An error keeps its prototype; its own fields are detached through the
  // same memo (a `cause` shared with the payload stays shared). V8's lazy
  // `stack` accessor is recognized by identity, read on the error itself,
  // and kept as data.
  if (value instanceof Error) {
    const error: object = Object.create(Object.getPrototypeOf(value));
    seen.set(value, error);
    // Every own key, symbols included (an SDK error's brand is one).
    const descriptors = Object.getOwnPropertyDescriptors(value);
    for (const name of Reflect.ownKeys(descriptors)) {
      const descriptor = descriptors[name as keyof typeof descriptors] as PropertyDescriptor;
      if (!('value' in descriptor) && descriptor.get && descriptor.get !== NATIVE_ERROR_STACK_GET) {
        // A caller accessor is copied as an accessor and read later, on the copy.
        Object.defineProperty(error, name, { ...descriptor, configurable: true });
        continue;
      }
      let field: unknown;
      try {
        // V8's recognized lazy `stack` accessor needs the real error to read.
        field = 'value' in descriptor ? descriptor.value : (value as unknown as Record<PropertyKey, unknown>)[name];
      } catch {
        continue;
      }
      Object.defineProperty(error, name, {
        value: detachedErasureCopy(field, seen),
        writable: true,
        enumerable: descriptor.enumerable ?? false,
        configurable: true,
      });
    }
    return error;
  }
  // Other built-ins keep their payload in internal slots that a prototype
  // shell would lose: copy them with cloneRunData, as an ordinary persist
  // does, so an accessor run on the detached copy can only change the copy.
  if (
    value instanceof Date ||
    value instanceof RegExp ||
    value instanceof URL ||
    value instanceof ArrayBuffer ||
    ArrayBuffer.isView(value)
  ) {
    const copy = cloneRunData(value);
    seen.set(value, copy);
    return copy;
  }
  const copy: object = Array.isArray(value) ? [] : Object.create(Object.getPrototypeOf(value));
  seen.set(value, copy);
  const descriptors = Object.getOwnPropertyDescriptors(value);
  // Every own key, symbols included, through the same memo.
  for (const key of Reflect.ownKeys(descriptors)) {
    const descriptor = (descriptors as Record<PropertyKey, PropertyDescriptor>)[key]!;
    if ('value' in descriptor) descriptor.value = detachedErasureCopy(descriptor.value, seen);
  }
  Object.defineProperties(copy, descriptors);
  return copy;
}

/** Reads a field once on a detached copy; an accessor that throws yields `undefined`. */
function readErasureField(owner: object, name: string): unknown {
  try {
    return (owner as Record<string, unknown>)[name];
  } catch {
    return undefined;
  }
}

/**
 * A run selected for erasure is stored and checked as plain data. Its
 * top-level fields, own or inherited, are read once on a detached copy with
 * `status` first and pinned, so no caller accessor runs inside a fenced
 * check-then-write and a later read sees the value that was checked. The
 * fields are then copied with cloneRunData, so every payload keeps what an
 * ordinary persist keeps (binary data, dates, maps, errors with their stack,
 * fields set to `undefined`).
 */
function plainErasureSnapshot<T>(value: T): T {
  const copy = detachedErasureCopy(value);
  if (copy === null || typeof copy !== 'object' || Array.isArray(copy)) return cloneRunData(copy) as T;
  const record = copy as Record<string, unknown>;
  const status = readErasureField(record, 'status');
  try {
    Object.defineProperty(record, 'status', { value: status, writable: true, enumerable: true, configurable: true });
  } catch {
    // A non-configurable own accessor stays; `status` below is still the value read.
  }
  // Then each other top-level field once, including one the status accessor
  // introduced; an accessor that throws leaves its field out. Own fields keep
  // their enumerability (non-enumerable own data included, symbols too);
  // inherited enumerable fields become own enumerable ones. Fields are
  // defined, never assigned, so a `__proto__` key stays a field.
  const fields: Record<string, unknown> = {};
  const names = new Map<PropertyKey, boolean>();
  const own = Object.getOwnPropertyDescriptors(record);
  for (const name of Reflect.ownKeys(own)) {
    const descriptor = (own as Record<PropertyKey, PropertyDescriptor>)[name]!;
    if (descriptor.enumerable || 'value' in descriptor) names.set(name, descriptor.enumerable ?? false);
  }
  for (
    let level: object | null = Object.getPrototypeOf(record);
    level && level !== Object.prototype;
    level = Object.getPrototypeOf(level)
  ) {
    // Every inherited enumerable key, symbols included.
    const inherited = Object.getOwnPropertyDescriptors(level);
    for (const name of Reflect.ownKeys(inherited)) {
      const descriptor = (inherited as Record<PropertyKey, PropertyDescriptor>)[name]!;
      if (descriptor.enumerable && !names.has(name)) names.set(name, true);
    }
  }
  names.delete('status');
  for (const [name, enumerable] of names) {
    let field: unknown;
    try {
      field = (record as Record<PropertyKey, unknown>)[name];
    } catch {
      continue;
    }
    Object.defineProperty(fields, name, { value: field, writable: true, enumerable, configurable: true });
  }
  // Non-enumerable own accessors are kept as accessors and never run, as
  // cloneRunData keeps them on an ordinary persist.
  const accessors = Object.getOwnPropertyDescriptors(record);
  for (const name of Reflect.ownKeys(accessors)) {
    const descriptor = (accessors as Record<PropertyKey, PropertyDescriptor>)[name]!;
    if (name === 'status' || descriptor.enumerable || 'value' in descriptor) continue;
    Object.defineProperty(fields, name, { ...descriptor, configurable: true });
  }
  Object.defineProperty(fields, 'status', { value: status, writable: true, enumerable: true, configurable: true });
  // One clone memo for the whole snapshot, so references shared between
  // fields (symbol-keyed ones included) stay shared.
  const memo = new Map<object, unknown>();
  const plain = deepCloneForRun(fields, memo) as Record<PropertyKey, unknown>;
  for (const key of Object.getOwnPropertySymbols(fields)) {
    if (Object.prototype.hasOwnProperty.call(plain, key)) continue;
    const descriptor = Object.getOwnPropertyDescriptor(fields, key)!;
    Object.defineProperty(plain, key, { ...descriptor, value: deepCloneForRun(descriptor.value, memo) });
  }
  return plain as T;
}

// JSON.stringify serializes an enumerable getter's return value as a fresh
// projection, not a reference. When the getter returns an object that was
// already cloned — a sibling serialized earlier in enumeration order that the
// getter may since have mutated — the cached clone would diverge from the
// durable projection. Re-clone under a copy of `seen` minus that entry so
// ancestor back-references still terminate. Rescoping is bounded to one
// generation: inside a rescoped clone, seen hits return the cached clone, so
// crafted getter cycles cannot regress forever.
function cloneEnumerableGetterResult(
  raw: unknown,
  owner: object,
  seen: Map<object, unknown>,
  skipErrorToJSONProbe: boolean,
  getterRescope: boolean,
): unknown {
  if (raw !== null && typeof raw === 'object') {
    const cached = seen.get(raw);
    if (cached !== undefined) {
      if (!getterRescope || raw === owner) return cached;
      const rescoped = new Map(seen);
      rescoped.delete(raw);
      return deepCloneForRun(raw, rescoped, skipErrorToJSONProbe, false);
    }
  }
  return deepCloneForRun(raw, seen, skipErrorToJSONProbe, getterRescope);
}

const TERMINAL_PARENT_STATUSES = ['success', 'failed', 'canceled', 'tripwire', 'bailed', 'skipped'] as const;
type TerminalParentStatus = (typeof TERMINAL_PARENT_STATUSES)[number];

// Consistency re-check loops retry when caller-controlled serialization
// (toJSON/getters) reentrantly changed the source record. Honest reentrancy
// converges on the first retry; a caller that mutates on every clone is
// degenerate, so the loop is bounded instead of spinning forever.
const WORKFLOW_REENTRANT_ATTEMPT_LIMIT = 3;

function throwIfWorkflowReentrantAttemptsExhausted(attempt: number): void {
  if (attempt >= WORKFLOW_REENTRANT_ATTEMPT_LIMIT) {
    throw new TypeError(
      `Workflow storage operation did not converge after ${attempt} attempts; input serialization mutated shared state on every retry`,
    );
  }
}

function isTerminalParentStatus(value: unknown): value is TerminalParentStatus {
  return typeof value === 'string' && TERMINAL_PARENT_STATUSES.includes(value as TerminalParentStatus);
}

// V8 exposes Error.stack as a lazy native accessor backed by internal slots a
// prototype-only clone lacks — invoking it on the clone yields undefined. The
// getter is shared across instances, so identity comparison detects it; the
// memoizing native read is safe to perform on the source.
const NATIVE_ERROR_STACK_GET = Object.getOwnPropertyDescriptor(new Error(), 'stack')?.get;

function materializeTerminalSnapshot(snapshot: WorkflowRunState): WorkflowRunState {
  const materialized = cloneRunData(snapshot);
  const runId = materialized.runId;
  const status = materialized.status;
  // The canonical snapshot is data, not an executable wrapper. Flatten its
  // top-level prototype so inherited accessors cannot change journal evidence
  // after validation; nested values keep cloneRunData's richer semantics.
  Object.setPrototypeOf(materialized, Object.prototype);
  Object.defineProperties(materialized, {
    runId: { configurable: true, enumerable: true, writable: true, value: runId },
    status: { configurable: true, enumerable: true, writable: true, value: status },
  });
  return materialized;
}

function deepCloneForRun(
  value: unknown,
  seen: Map<object, unknown>,
  skipErrorToJSONProbe = false,
  getterRescope = true,
): unknown {
  if (value === null || typeof value !== 'object') return value;
  const cached = seen.get(value as object);
  if (cached !== undefined) return cached;

  if (value instanceof Date) {
    return new Date(value.getTime());
  }

  if (value instanceof RegExp) {
    return new RegExp(value.source, value.flags);
  }

  if (value instanceof URL) {
    return new URL(value.href);
  }

  if (value instanceof Map) {
    const out = new Map();
    seen.set(value, out);
    for (const [k, v] of value) {
      out.set(
        deepCloneForRun(k, seen, skipErrorToJSONProbe, getterRescope),
        deepCloneForRun(v, seen, skipErrorToJSONProbe, getterRescope),
      );
    }
    return out;
  }

  if (value instanceof Set) {
    const out = new Set();
    seen.set(value, out);
    for (const v of value) {
      out.add(deepCloneForRun(v, seen, skipErrorToJSONProbe, getterRescope));
    }
    return out;
  }

  if (value instanceof ArrayBuffer) {
    return value.slice(0);
  }

  // Typed arrays and DataView — `Object.create(proto)` would yield a shell with
  // no backing buffer, so rebuild against a fresh copy of the underlying bytes.
  if (ArrayBuffer.isView(value)) {
    if (value instanceof DataView) {
      return new DataView(value.buffer.slice(value.byteOffset, value.byteOffset + value.byteLength));
    }
    const typed = value as unknown as Uint8Array;
    return new (typed.constructor as Uint8ArrayConstructor)(typed);
  }

  if (value instanceof Error) {
    // Construct a real Error shell and set its prototype so `[[ErrorData]]`
    // survives `structuredClone` while `instanceof` and subclass prototypes
    // keep working without invoking subclass constructors that may have
    // non-standard signatures (AssertionError expects an options object).
    // Clear the synthetic `stack` so only `value`'s own properties and their
    // exact enumerability (including `message`) are preserved.
    const out = Object.setPrototypeOf(new Error(), Object.getPrototypeOf(value)) as Error;
    delete out.stack;
    // Register in `seen` BEFORE recursing so cycles (incl. self-referential
    // `cause`) terminate.
    seen.set(value, out);
    const outRecord = out as unknown as Record<PropertyKey, unknown>;
    // Copy every own property through a fresh per-key descriptor so a getter
    // that reconfigures or deletes a later key is observed exactly as
    // JSON.stringify's per-key GetOwnProperty observes it. Enumerable getters
    // resolve inline via `get.call(source)`: JSON.stringify invokes them
    // once through a live `Get` on the source in enumeration order, so
    // resolving against the source reproduces sibling-getter reads, mutation
    // order, and deletion semantics exactly — including accessors the source
    // declared non-configurable. This is safe on the load path because every
    // stored value passed through this clone and therefore carries no
    // enumerable getters of its own. The resolved value installs as a data
    // property: a live enumerable accessor left on the stored clone would
    // re-resolve on every later observation while durable adapters persist
    // the resolved value once. Non-enumerable accessors are copied verbatim
    // as toJSON/method backing and never invoked.
    for (const key of Reflect.ownKeys(value)) {
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (!descriptor) continue;
      if (!('value' in descriptor)) {
        if (key === 'stack' && descriptor.get !== undefined && descriptor.get === NATIVE_ERROR_STACK_GET) {
          // The native stack accessor cannot run on the clone (missing
          // internal slots); resolve the source value and store it as data.
          Object.defineProperty(outRecord, 'stack', {
            configurable: true,
            writable: true,
            enumerable: descriptor.enumerable,
            value: (value as Error).stack,
          });
          continue;
        }
        if (descriptor.enumerable && typeof descriptor.get === 'function') {
          const resolved = cloneEnumerableGetterResult(
            descriptor.get.call(value),
            value,
            seen,
            skipErrorToJSONProbe,
            getterRescope,
          );
          Object.defineProperty(outRecord, key, {
            configurable: true,
            writable: true,
            enumerable: true,
            value: resolved,
          });
          continue;
        }
        Object.defineProperty(outRecord, key, descriptor);
        continue;
      }
      if (key === 'cause' && descriptor.value === undefined) continue;
      const cloned =
        key === 'message' || key === 'name' || key === 'stack'
          ? descriptor.value
          : deepCloneForRun(descriptor.value, seen, skipErrorToJSONProbe, getterRescope);
      Object.defineProperty(outRecord, key, {
        configurable: true,
        writable: true,
        enumerable: descriptor.enumerable,
        value: cloned,
      });
    }
    // For `stack`, defer to the Error's own `toJSON` if present — that's how
    // producers signal whether they want stack persisted (e.g. step-executor
    // wraps via `getErrorFromUnknown(err, { serializeStack: false })` so the
    // attached toJSON omits stack from the JSON form). We only honour
    // toJSON's stack signal here, not its other fields, to avoid pulling in
    // subclass extras like Chai AssertionError.toJSON's name/ok/stack that
    // the agent-loop snapshot tests don't expect. Invoke it on a throwaway
    // clone so a counting or self-mutating serializer neither corrupts the
    // stored row nor shifts the durable projection on later serializations.
    // Detect toJSON by descriptor, never by property access: `out` may be the
    // record destined for the store, and invoking a verbatim-copied accessor
    // here would let it mutate the clone that becomes stored state. The walk
    // covers subclass prototype serializers — an Error subtype whose
    // prototype toJSON omits stack must suppress it just like an own one.
    let toJSONHolder: object | null = outRecord;
    let toJSONDescriptor: PropertyDescriptor | undefined;
    while (
      toJSONHolder !== null &&
      (toJSONDescriptor = Object.getOwnPropertyDescriptor(toJSONHolder, 'toJSON')) === undefined
    ) {
      toJSONHolder = Object.getPrototypeOf(toJSONHolder);
    }
    const hasToJSONSerializer =
      toJSONDescriptor !== undefined &&
      (typeof toJSONDescriptor.value === 'function' || typeof toJSONDescriptor.get === 'function');
    if (!skipErrorToJSONProbe && Object.getOwnPropertyDescriptor(out, 'stack') !== undefined && hasToJSONSerializer) {
      try {
        const probe = deepCloneForRun(out, new Map(), true) as Record<PropertyKey, unknown>;
        const probeToJSON = probe.toJSON;
        const serialized = typeof probeToJSON === 'function' ? probeToJSON.call(probe) : undefined;
        if (serialized && typeof serialized === 'object' && !('stack' in serialized)) {
          delete outRecord.stack;
        }
      } catch {
        // Defensive: if toJSON throws, fall back to default behaviour.
      }
    }
    return out;
  }

  if (Array.isArray(value)) {
    const out: unknown[] = new Array(value.length);
    seen.set(value, out);
    for (let i = 0; i < value.length; i++) {
      out[i] = deepCloneForRun(value[i], seen, skipErrorToJSONProbe, getterRescope);
    }
    return out;
  }

  // Preserve the prototype so class instances stay recognizable to consumers
  // (e.g. `DefaultStepResult` in the agent loop, anything that uses `instanceof`
  // or Vitest's snapshot serializer which prints the class name) and so
  // null-prototype dictionaries (`Object.create(null)`) keep their null proto
  // rather than silently becoming plain `{}`. Builtins with internal slots
  // (Map/Set/RegExp/typed arrays/Date/Error) are handled explicitly above, so
  // the only objects reaching here are plain objects and plain data-holder
  // class instances — `Object.create(proto)` + an own-property copy reproduces
  // those faithfully.
  const proto = Object.getPrototypeOf(value);
  const out: Record<string, unknown> =
    proto === Object.prototype ? {} : (Object.create(proto) as Record<string, unknown>);
  seen.set(value, out);
  // `Object.keys` includes keys whose value is `undefined`, so explicitly-undefined
  // properties are preserved (unlike a JSON round-trip). Define each key as an
  // own data property instead of assigning through the destination prototype:
  // assignment to `__proto__` would otherwise invoke Object.prototype's legacy
  // setter and silently lose the workflow step slot during a clone.
  // Non-enumerable own props are copied too — preserving the source
  // enumerability — because a copied `toJSON` may read backing fields that sit
  // off the JSON surface, and durable adapters stringify the full source.
  // Each key's descriptor is fetched live so a getter that reconfigures or
  // deletes a later key is observed exactly as JSON.stringify's per-key
  // GetOwnProperty observes it. Enumerable getters resolve inline via
  // `get.call(source)`: JSON.stringify invokes them once through a live `Get`
  // on the source in enumeration order, so resolving against the source
  // reproduces sibling-getter reads, mutation order, and deletion semantics
  // exactly — including accessors the source declared non-configurable. This
  // is safe on the load path because every stored value passed through this
  // clone and therefore carries no enumerable getters of its own. The
  // resolved value installs as a data property: a live enumerable accessor
  // left on the stored clone would re-resolve on every later observation
  // while durable adapters persist the resolved value once. Non-enumerable
  // accessors are copied verbatim as toJSON/method backing and never invoked.
  for (const key of Reflect.ownKeys(value as object)) {
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    if (!descriptor) continue;
    if (!('value' in descriptor)) {
      if (descriptor.enumerable && typeof descriptor.get === 'function') {
        const resolved = cloneEnumerableGetterResult(
          descriptor.get.call(value),
          value,
          seen,
          skipErrorToJSONProbe,
          getterRescope,
        );
        Object.defineProperty(out, key, {
          configurable: true,
          writable: true,
          enumerable: true,
          value: resolved,
        });
        continue;
      }
      Object.defineProperty(out, key, descriptor);
      continue;
    }
    Object.defineProperty(out, key, {
      configurable: true,
      writable: true,
      enumerable: descriptor.enumerable,
      value: deepCloneForRun(descriptor.value, seen, skipErrorToJSONProbe, getterRescope),
    });
  }
  return out;
}

function storedHeader(
  record: { header: WorkflowRunHeader; lastSeq: number; runToken?: string; startStateSeq: number } & StoredStateColumns,
): StoredWorkflowRunHeader {
  return {
    header: cloneRunData(record.header),
    lastSeq: record.lastSeq,
    runToken: record.runToken,
    startStateSeq: record.startStateSeq,
    stateSeq: record.stateSeq,
    statePatchCount: record.statePatchCount,
    statePatchBytes: record.statePatchBytes,
    stateBytes: record.stateBytes,
  };
}

/**
 * A snapshot reduced to what `listWorkflowRuns({ summary: true })` returns: `status` and
 * `timestamp` when set, and `parentWorkflow` only when both of its IDs are non-empty strings.
 * A missing snapshot reduces to `{}`.
 */
function summarySnapshot(snapshot: unknown): WorkflowRunState {
  const source = (snapshot !== null && typeof snapshot === 'object' ? snapshot : {}) as Partial<WorkflowRunState>;
  const { status, timestamp, parentWorkflow } = source;
  const summary: Record<string, unknown> = {};

  if (status !== undefined && status !== null) {
    summary.status = status;
  }

  if (timestamp !== undefined && timestamp !== null) {
    summary.timestamp = timestamp;
  }

  const workflowId = parentWorkflow?.workflowId;
  const runId = parentWorkflow?.runId;
  if (typeof workflowId === 'string' && workflowId !== '' && typeof runId === 'string' && runId !== '') {
    summary.parentWorkflow = { workflowId, runId };
  }

  return summary as unknown as WorkflowRunState;
}

export class WorkflowsInMemory extends WorkflowsStorage {
  private db: InMemoryDB;

  constructor({ db }: { db: InMemoryDB }) {
    super();
    this.db = db;
  }

  supportsConcurrentUpdates(): boolean {
    return true;
  }

  supportsWorkflowTerminalizationJournal(): boolean {
    return true;
  }

  getWorkflowTerminalizationCapabilities(): WorkflowTerminalizationCapabilities {
    return {
      journalVersion: 1,
      producerOutboxVersion: 1,
      destinationReceiptVersion: 1,
      parentApplicationVersion: 1,
      recoveryVersion: 1,
    };
  }

  getWorkflowResumeCapabilities(): WorkflowResumeCapabilities {
    return {
      atomicResumeVersion: 1,
      fencedStepUpdateVersion: 1,
      retainedCancelRequestVersion: 1,
      generationDeleteVersion: 1,
      createIfAbsentVersion: 1,
    };
  }

  getWorkflowSnapshotHandoffCapabilities(): WorkflowSnapshotHandoffCapabilities {
    return {
      handoffVersion: 1,
      recoveryVersion: 1,
      releaseVersion: 1,
      closureDeleteVersion: 1,
      closureDeleteRetainFenceVersion: 1,
      closureCancelVersion: 1,
      threadErasureListVersion: 1,
    };
  }

  private getWorkflowSnapshotHandoff(workflowName: string, runId: string): WorkflowSnapshotHandoffRecord | undefined {
    return this.db.workflowSnapshotHandoffs.get(this.getWorkflowKey(workflowName, runId));
  }

  private assertWorkflowSnapshotHandoffAvailable(workflowName: string, runId: string): void {
    const handoff = this.getWorkflowSnapshotHandoff(workflowName, runId);
    // A released row records a past claim; it no longer fences the run.
    if (handoff && handoff.releasedAt === undefined) {
      throw new WorkflowSnapshotHandoffFenceError({
        workflowName,
        runId,
        handoffStatus: handoff.status,
      });
    }
  }

  // Snapshot writes must check the fence immediately before mutating: cloning
  // or materializing run data can invoke caller getters/toJSON that reenter
  // this adapter, so an assert placed earlier in the method could be bypassed
  // by a handoff claimed in between.
  private setWorkflowRunRecord(workflowName: string, runId: string, record: StorageWorkflowRun): void {
    this.assertWorkflowSnapshotHandoffAvailable(workflowName, runId);
    this.db.workflows.set(this.getWorkflowKey(workflowName, runId), record);
  }

  private deleteWorkflowRunRecord(workflowName: string, runId: string): boolean {
    this.assertWorkflowSnapshotHandoffAvailable(workflowName, runId);
    return this.db.workflows.delete(this.getWorkflowKey(workflowName, runId));
  }

  private copyWorkflowSnapshotHandoff(record: WorkflowSnapshotHandoffRecord): WorkflowSnapshotHandoffRecord {
    return cloneRunData(record);
  }

  private getWorkflowSnapshotHandoffCanonicalStateFrom(
    run: StorageWorkflowRun | undefined,
  ): WorkflowSnapshotHandoffCanonicalState {
    if (!run) return { kind: 'absent' };
    const snapshot = typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot;
    if (!snapshot || typeof snapshot !== 'object' || Array.isArray(snapshot)) {
      throw new TypeError('Workflow snapshot handoff canonical snapshot is invalid');
    }
    // Materialize a clone, not the stored object: a stored snapshot's own
    // toJSON/getters can mutate the row mid-serialization, which would make
    // the observed canonical state disagree with the row left behind.
    return {
      kind: 'present',
      ...(run.resourceId === undefined ? {} : { resourceId: run.resourceId }),
      snapshot: materializeWorkflowSnapshotHandoffSnapshot(cloneRunData(snapshot)),
    };
  }

  private applyWorkflowResumeMutation(
    workflowName: string,
    runId: string,
    resourceId: string | undefined,
    mutate: (snapshot: WorkflowRunState | undefined) => { status: string; snapshot?: WorkflowRunState },
    operation: string,
  ) {
    const key = this.getWorkflowKey(workflowName, runId);
    for (let attempt = 1; ; attempt++) {
      const existing = this.db.workflows.get(key);
      this.assertWorkflowSnapshotHandoffAvailable(workflowName, runId);
      // Cloning the stored snapshot and computing the mutation can invoke
      // caller toJSON/getters that reenter these maps. Re-read the source row
      // afterwards and restart if a reentrant write changed it mid-computation.
      const existingSnapshot = existing?.snapshot
        ? cloneRunData(typeof existing.snapshot === 'string' ? JSON.parse(existing.snapshot) : existing.snapshot)
        : undefined;
      const result = mutate(existingSnapshot);
      const { snapshot: updatedSnapshot, ...publicResult } = result;
      // Clone before the final source check: cloning invokes caller
      // toJSON/getters, so no caller code may run between the check and the
      // map write. The clone preserves prototypes, so `resourceId` can reach
      // an inherited getter — capture it before the check as well.
      // The erasure fence: a resume admission, rollback, finalization or step
      // update that would give a cancelled or settled-selected run another
      // status is refused before anything is written; such a run's snapshot
      // is stored as plain data, so the checked status is the stored one.
      const revision = this.db.workflowTerminalParentRevisions.get(key);
      const storedSnapshot = updatedSnapshot
        ? revision?.erasureCancelled
          ? plainErasureSnapshot(updatedSnapshot)
          : cloneRunData(updatedSnapshot)
        : undefined;
      const storedResourceId = storedSnapshot?.resourceId;
      const fencedStatus = revision?.erasureCancelled && storedSnapshot ? storedSnapshot.status : undefined;
      if (this.db.workflows.get(key) !== existing) {
        throwIfWorkflowReentrantAttemptsExhausted(attempt);
        continue;
      }
      // A stale execution's resume admission, rollback, finalization or
      // receipt consumption is a fenced workflow write like any other
      // (PF-6182). Checked here, after the last caller code, so no reentrant
      // claim can land between the check and the write.
      this.assertFence(undefined, runId, operation);
      if (revision?.erasureCancelled && storedSnapshot && fencedStatus !== revision.terminalStatus) {
        throw new WorkflowStaleSnapshotPersistError({ workflowName, runId });
      }
      if (storedSnapshot && existing) {
        this.setWorkflowRunRecord(workflowName, runId, {
          ...existing,
          resourceId: existing.resourceId ?? resourceId ?? storedResourceId,
          snapshot: storedSnapshot,
          updatedAt: new Date(),
        });
        this.bumpParentRevision(key);
      }
      this.assertWorkflowSnapshotHandoffAvailable(workflowName, runId);
      return publicResult;
    }
  }

  async admitWorkflowResume(input: AdmitWorkflowResumeInput): Promise<AdmitWorkflowResumeResult> {
    // Capture CAS/identity fields first: scalars before any serialization so
    // guard-internal toJSON/getters cannot retarget them, and the object
    // guard by reference so it is pinned before payload getters fire. Each
    // named read fires that field's own accessor exactly once.
    const {
      workflowName,
      runId,
      resumeOperationHash,
      executionGeneration,
      lifecycleResumeAttempt,
      nextLifecycleResumeAttempt,
      lifecycleStepStates: rawLifecycleStepStates,
      resourceId,
      replaceRequestContext,
    } = input;
    const lifecycleStepStates = pinWorkflowCasGuardValue(rawLifecycleStepStates);
    // Payload fields last: their getters may run arbitrary caller code now
    // that every expectation is pinned.
    const { requestContext, operationReplayContext } = input;
    const frozenInput: AdmitWorkflowResumeInput = {
      workflowName,
      runId,
      resumeOperationHash,
      executionGeneration,
      lifecycleResumeAttempt,
      // Object-valued guards are pinned to their JSON projection: the caller's
      // retained reference could otherwise mutate the fence contents while
      // caller serialization runs inside the mutation loop.
      lifecycleStepStates,
      nextLifecycleResumeAttempt,
      resourceId,
      requestContext,
      replaceRequestContext,
      operationReplayContext,
    };
    return this.applyWorkflowResumeMutation(
      workflowName,
      runId,
      resourceId,
      snapshot => admitWorkflowResumeRecord(snapshot, frozenInput, Date.now(), cloneRunData),
      'admitWorkflowResume',
    ) as AdmitWorkflowResumeResult;
  }

  async rollbackWorkflowResume(input: RollbackWorkflowResumeInput): Promise<RollbackWorkflowResumeResult> {
    // Capture every field before pinning the object-valued guard: scalar CAS
    // fields must be read before guard serialization runs caller code, and the
    // guard itself must be pinned before any other caller code could mutate
    // its contents. Rollback inputs carry no payload fields, so one ordered
    // destructure covers both.
    const {
      workflowName,
      runId,
      resumeOperationHash,
      executionGeneration,
      lifecycleResumeAttempt,
      lifecycleStepStates: rawLifecycleStepStates,
      resourceId,
    } = input;
    const lifecycleStepStates = pinWorkflowCasGuardValue(rawLifecycleStepStates);
    const frozenInput: RollbackWorkflowResumeInput = {
      workflowName,
      runId,
      resumeOperationHash,
      executionGeneration,
      lifecycleResumeAttempt,
      lifecycleStepStates,
      resourceId,
    };
    return this.applyWorkflowResumeMutation(
      workflowName,
      runId,
      resourceId,
      snapshot => rollbackWorkflowResumeRecord(snapshot, frozenInput, Date.now(), cloneRunData),
      'rollbackWorkflowResume',
    ) as RollbackWorkflowResumeResult;
  }

  async finalizeWorkflowResume(input: FinalizeWorkflowResumeInput): Promise<FinalizeWorkflowResumeResult> {
    // Capture CAS/identity fields first: scalars before any serialization so
    // guard-internal toJSON/getters cannot retarget them, and the object
    // guard by reference so it is pinned before payload getters fire.
    const {
      workflowName,
      runId,
      resumeOperationHash,
      executionGeneration,
      lifecycleResumeAttempt,
      lifecycleStepStates: rawLifecycleStepStates,
      resourceId,
      shouldPersistSnapshot,
      receiptKey,
    } = input;
    const lifecycleStepStates = pinWorkflowCasGuardValue(rawLifecycleStepStates);
    // Payload fields last: their getters fire only after every expectation
    // is pinned.
    const { snapshot, result } = input;
    const frozenInput: FinalizeWorkflowResumeInput = {
      workflowName,
      runId,
      resumeOperationHash,
      executionGeneration,
      lifecycleResumeAttempt,
      lifecycleStepStates,
      resourceId,
      shouldPersistSnapshot,
      receiptKey,
      snapshot,
      result,
    };
    return this.applyWorkflowResumeMutation(
      workflowName,
      runId,
      resourceId,
      snapshot => finalizeWorkflowResumeRecord(snapshot, frozenInput, Date.now(), cloneRunData),
      'finalizeWorkflowResume',
    ) as FinalizeWorkflowResumeResult;
  }

  async consumeWorkflowResumeResult(input: ConsumeWorkflowResumeResultInput): Promise<ConsumeWorkflowResumeResult> {
    const {
      workflowName,
      runId,
      resumeOperationHash,
      executionGeneration,
      lifecycleResumeAttempt,
      receiptKey,
      consumerId,
    } = input;
    const frozenInput: ConsumeWorkflowResumeResultInput = {
      workflowName,
      runId,
      resumeOperationHash,
      executionGeneration,
      lifecycleResumeAttempt,
      receiptKey,
      consumerId,
    };
    return this.applyWorkflowResumeMutation(
      workflowName,
      runId,
      undefined,
      snapshot => consumeWorkflowResumeResultRecord(snapshot, frozenInput, Date.now(), cloneRunData),
      'consumeWorkflowResumeResult',
    ) as ConsumeWorkflowResumeResult;
  }

  async createWorkflowSnapshotIfAbsent({
    workflowName,
    runId,
    resourceId,
    snapshot,
  }: CreateWorkflowSnapshotIfAbsentInput): Promise<CreateWorkflowSnapshotIfAbsentResult> {
    if (this.db.workflows.has(this.getWorkflowKey(workflowName, runId))) return { status: 'exists' };
    // persistWorkflowSnapshot writes before its first await, so nothing can insert in between.
    await this.persistWorkflowSnapshot({ workflowName, runId, resourceId, snapshot });
    return { status: 'created' };
  }

  async deleteWorkflowRunIfGeneration({
    workflowName,
    runId,
    expectedExecutionGeneration,
  }: DeleteWorkflowRunIfGenerationInput): Promise<DeleteWorkflowRunIfGenerationResult> {
    // The ambient RunFence still applies, as on deleteWorkflowRunById: a superseded owner's
    // cleanup is refused even while the row keeps the same execution generation.
    this.assertFence(undefined, runId, 'deleteWorkflowRunIfGeneration');
    // Read, compare and delete without yielding, so no claim can land between them.
    const key = this.getWorkflowKey(workflowName, runId);
    const run = this.db.workflows.get(key);
    if (!run) return { status: 'missing' };
    const snapshot = typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot;
    const currentExecutionGeneration = snapshot?.executionGeneration;
    if (currentExecutionGeneration !== undefined && currentExecutionGeneration !== expectedExecutionGeneration) {
      return { status: 'stale' };
    }
    if (this.deleteWorkflowRunRecord(workflowName, runId)) this.bumpParentRevision(key);
    return { status: 'deleted' };
  }

  async persistWorkflowStepUpdate(input: PersistWorkflowStepUpdateInput): Promise<PersistWorkflowStepUpdateResult> {
    // Pin every field in one ordered capture: CAS/identity fields before the
    // payload `snapshot` so its getter cannot retarget an expectation — each
    // input property's getter fires exactly once and a spread would re-read
    // them all.
    const {
      workflowName,
      runId,
      resourceId,
      expectedResumeOperationHash,
      expectedExecutionGeneration,
      expectedLifecycleResumeAttempt,
      retainExistingLifecycleOutbox,
      lifecycleEvents,
      snapshot,
    } = input;
    const frozenInput: PersistWorkflowStepUpdateInput = {
      workflowName,
      runId,
      resourceId,
      expectedResumeOperationHash,
      expectedExecutionGeneration,
      expectedLifecycleResumeAttempt,
      retainExistingLifecycleOutbox,
      lifecycleEvents,
      snapshot,
    };
    // Fork fence fix (PF-5928): a stale execution's late step write is refused like every other
    // fenced workflow write.
    this.assertFence(undefined, runId, 'persistWorkflowStepUpdate');
    const key = this.getWorkflowKey(workflowName, runId);
    for (let attempt = 1; ; attempt++) {
      const existing = this.db.workflows.get(key);
      this.assertWorkflowSnapshotHandoffAvailable(workflowName, runId);
      // Cloning the stored snapshot and merging the update can both invoke
      // caller toJSON/getters that reenter these maps. Re-read the source row
      // afterwards and restart if a reentrant write changed it mid-computation.
      const existingSnapshot = existing?.snapshot
        ? cloneRunData(typeof existing.snapshot === 'string' ? JSON.parse(existing.snapshot) : existing.snapshot)
        : undefined;
      const outcome = persistWorkflowStepUpdateRecord(existingSnapshot, frozenInput, cloneRunData);
      const { snapshot, ...result } = outcome;
      // Clone before the final source check so no caller code runs between
      // the check and the map write. The clone preserves prototypes, so
      // `resourceId` can reach an inherited getter — capture it first.
      const storedSnapshot = snapshot ? cloneRunData(snapshot) : undefined;
      const storedResourceId = storedSnapshot?.resourceId;
      if (this.db.workflows.get(key) !== existing) {
        throwIfWorkflowReentrantAttemptsExhausted(attempt);
        continue;
      }
      if (storedSnapshot) {
        const now = new Date();
        this.setWorkflowRunRecord(workflowName, runId, {
          workflow_name: workflowName,
          run_id: runId,
          resourceId: existing?.resourceId ?? storedResourceId ?? resourceId,
          snapshot: storedSnapshot,
          createdAt: existing?.createdAt ?? now,
          updatedAt: now,
        });
        this.bumpParentRevision(key);
      }
      this.assertWorkflowSnapshotHandoffAvailable(workflowName, runId);
      return result;
    }
  }

  async persistWorkflowTerminalRecoveryAncestry(
    input: PersistWorkflowTerminalRecoveryAncestryInput,
  ): Promise<PersistWorkflowTerminalRecoveryAncestryResult> {
    const operation = {
      workflowName: input.workflowName,
      runId: input.runId,
      ancestry: input.ancestry,
    };
    const key = this.getWorkflowKey(operation.workflowName, operation.runId);
    const desired = createWorkflowTerminalRecoveryAncestryRecord(
      operation.workflowName,
      operation.runId,
      operation.ancestry,
      Date.now(),
    );
    const existing = this.db.workflowTerminalRecoveryAncestries.get(key);
    if (existing) {
      validateWorkflowTerminalRecoveryAncestryRecord(existing, {
        workflowName: operation.workflowName,
        runId: operation.runId,
        now: Date.now(),
      });
      return sameWorkflowTerminalRecoveryAncestry(existing, desired)
        ? { status: 'already_persisted', record: copyWorkflowTerminalRecoveryAncestryRecord(existing) }
        : { status: 'ancestry_conflict' };
    }
    // A run whose kept parent revision outlived its snapshot was deleted or
    // had its closure erased; a late writer must not recreate terminal rows
    // for it. A child that has never been persisted has no revision yet.
    const childRun = this.db.workflows.get(key);
    const childGeneration = this.db.workflowTerminalParentRevisions.get(key)?.generation;
    if (childGeneration !== undefined && !childRun) {
      return { status: 'missing_run' };
    }
    // What each parent looked like when checked: re-verified right before the
    // commit, since reading a parent's graph can run caller code (a getter)
    // that cancels or rewrites the parent in between.
    const checkedParents: { key: string; run: StorageWorkflowRun | undefined; generation: number | undefined }[] = [];
    for (const frame of desired.ancestry) {
      const parentKey = this.getWorkflowKey(frame.parentWorkflowName, frame.parentRunId);
      const parentRevision = this.db.workflowTerminalParentRevisions.get(parentKey);
      checkedParents.push({
        key: parentKey,
        run: this.db.workflows.get(parentKey),
        generation: parentRevision?.generation,
      });
      if (parentRevision?.terminalStatus) {
        throw new TypeError('Workflow terminal recovery ancestry parent evidence is unavailable');
      }
      const parentJournal = this.db.workflowTerminalizations.get(parentKey);
      const parentRun = this.db.workflows.get(parentKey);
      const parentSnapshot = parentRun?.snapshot;
      const parentStatus = parentSnapshot && typeof parentSnapshot !== 'string' ? parentSnapshot.status : undefined;
      if (isTerminalParentStatus(parentStatus)) {
        this.latchParentTerminalStatus(parentKey, parentStatus);
        throw new TypeError('Workflow terminal recovery ancestry parent evidence is unavailable');
      }
      if (!parentJournal && (!parentRun || parentStatus === undefined)) {
        throw new TypeError('Workflow terminal recovery ancestry parent evidence is unavailable');
      }
      if (!parentSnapshot || typeof parentSnapshot === 'string') {
        throw new TypeError('Workflow terminal recovery ancestry parent graph is unavailable');
      }
      validateWorkflowTerminalRecoveryParentFrameGraphBinding(frame, parentSnapshot.serializedStepGraph);
    }
    const immediate = desired.ancestry[0];
    if (immediate) {
      const parentKey = this.getWorkflowKey(immediate.parentWorkflowName, immediate.parentRunId);
      const parentRecovery = this.db.workflowTerminalRecoveryAncestries.get(parentKey);
      const expectedTailHash = createWorkflowTerminalRecoveryAncestryRecord(
        immediate.parentWorkflowName,
        immediate.parentRunId,
        desired.ancestry.slice(1),
        desired.createdAt,
      ).ancestryHash;
      const retainedTailHash = createWorkflowTerminalRecoveryAncestryRecord(
        immediate.parentWorkflowName,
        immediate.parentRunId,
        parentRecovery?.ancestry ?? [],
        desired.createdAt,
      ).ancestryHash;
      if (expectedTailHash !== retainedTailHash) {
        return { status: 'ancestry_conflict' };
      }
    }
    const storedRecord = copyWorkflowTerminalRecoveryAncestryRecord(desired);
    const returnedRecord = copyWorkflowTerminalRecoveryAncestryRecord(desired);
    for (const checked of checkedParents) {
      const revision = this.db.workflowTerminalParentRevisions.get(checked.key);
      if (
        this.db.workflows.get(checked.key) !== checked.run ||
        revision?.generation !== checked.generation ||
        revision?.terminalStatus
      ) {
        throw new TypeError('Workflow terminal recovery ancestry parent evidence is unavailable');
      }
    }
    // A parent getter can erase and reuse the child identity too. Do not
    // attach this old admission to a different lifetime under the same key.
    if (
      this.db.workflows.get(key) !== childRun ||
      this.db.workflowTerminalParentRevisions.get(key)?.generation !== childGeneration
    ) {
      return { status: 'missing_run' };
    }
    this.db.workflowTerminalRecoveryAncestries.set(key, storedRecord);
    return { status: 'persisted', record: returnedRecord };
  }

  async getWorkflowTerminalRecoveryAncestry(
    input: GetWorkflowTerminalizationInput,
  ): Promise<GetWorkflowTerminalRecoveryAncestryResult> {
    const key = this.getWorkflowKey(input.workflowName, input.runId);
    const existing = this.db.workflowTerminalRecoveryAncestries.get(key);
    if (existing) {
      validateWorkflowTerminalRecoveryAncestryRecord(existing, {
        workflowName: input.workflowName,
        runId: input.runId,
        now: Date.now(),
      });
      return { status: 'found', record: copyWorkflowTerminalRecoveryAncestryRecord(existing) };
    }
    return { status: 'missing_ancestry' };
  }

  private getTerminalizationKey(workflowName: string, runId: string): string {
    return this.getWorkflowKey(workflowName, runId);
  }

  private getTerminalEffectKey(workflowName: string, runId: string, kind: string): string {
    return JSON.stringify([workflowName, runId, kind]);
  }

  private getTerminalDestinationReceipt(
    effect: WorkflowTerminalEffectRecord,
    consumerId: string,
  ): WorkflowTerminalDestinationReceiptRecord | undefined {
    const matches = this.db.workflowTerminalDestinationReceipts.findMatches(effect, consumerId);
    if (matches.length > 1) {
      throw new TypeError('Conflicting workflow terminal destination receipt storage');
    }
    return matches[0];
  }

  private resolveTerminalDestinationReceiptPreflight(
    operation: ReserveWorkflowTerminalDestinationReceiptInput | GetWorkflowTerminalDestinationReceiptInput,
    now: number,
  ):
    | { status: 'missing_run' }
    | {
        status: 'found';
        journalKey: string;
        journal: WorkflowTerminalizationRecord | undefined;
        effect: WorkflowTerminalEffectRecord | undefined;
        receipt: WorkflowTerminalDestinationReceiptRecord | undefined;
      } {
    validateWorkflowTerminalizationFence(operation);
    validateWorkflowTerminalizationRunIdentity(operation);
    validateWorkflowTerminalizationIdentity(operation.consumerId, 'consumerId', 256);
    const journalKey = this.getTerminalizationKey(operation.workflowName, operation.runId);
    const workflowKey = this.getWorkflowKey(operation.workflowName, operation.runId);
    const journal = this.db.workflowTerminalizations.get(journalKey);
    if (!journal && !this.db.workflows.has(workflowKey)) return { status: 'missing_run' };
    const effect = this.db.workflowTerminalEffects.get(
      this.getTerminalEffectKey(operation.workflowName, operation.runId, operation.effectKind),
    );
    if (effect && journal) {
      validateWorkflowTerminalEffectIntegrity(effect);
      validateWorkflowTerminalEffectJournalLink(effect, journal, operation.workflowName, operation.runId);
    }
    const receipt = effect ? this.getTerminalDestinationReceipt(effect, operation.consumerId) : undefined;
    if (effect && receipt) {
      validateWorkflowTerminalDestinationReceiptIntegrity(receipt, effect, now);
      if (receipt.consumerId !== operation.consumerId) {
        throw new TypeError('Conflicting workflow terminal destination receipt storage');
      }
    }
    return { status: 'found', journalKey, journal, effect, receipt };
  }

  private getTerminalContinuationPlan(
    effect: WorkflowTerminalEffectRecord,
    receipt: WorkflowTerminalDestinationReceiptRecord,
  ): WorkflowTerminalContinuationPlanRecord | undefined {
    const matches: WorkflowTerminalContinuationPlanRecord[] = [];
    for (const [physicalKey, plan] of this.db.workflowTerminalContinuationPlans) {
      if (
        physicalKey === receipt.receiptKey ||
        plan.receiptKey === receipt.receiptKey ||
        (plan.effectKey === effect.effectKey && plan.consumerId === WORKFLOW_TERMINAL_PARENT_APPLICATION_CONSUMER_ID)
      ) {
        matches.push(plan);
      }
    }
    if (matches.length > 1) {
      throw new TypeError('Conflicting workflow terminal continuation plan storage');
    }
    return matches[0];
  }

  private getParentRevision(key: string): string {
    const existing = this.db.workflowTerminalParentRevisions.get(key);
    if (existing) return `mem:v1:${existing.generation}`;
    const snapshot = this.db.workflows.get(key)?.snapshot;
    const status = snapshot && typeof snapshot !== 'string' ? snapshot.status : undefined;
    const revision: WorkflowTerminalParentRevisionState = {
      generation: 1,
      terminalStatus: isTerminalParentStatus(status) ? status : null,
    };
    this.db.workflowTerminalParentRevisions.set(key, revision);
    return `mem:v1:${revision.generation}`;
  }

  private bumpParentRevision(key: string): void {
    for (let attempt = 1; ; attempt++) {
      const run = this.db.workflows.get(key);
      const snapshot = run?.snapshot;
      const status = snapshot && typeof snapshot !== 'string' ? snapshot.status : undefined;
      if (this.db.workflows.get(key) !== run) {
        throwIfWorkflowReentrantAttemptsExhausted(attempt);
        continue;
      }
      // A status getter can cancel or replace this row. Advance the latest
      // revision only after the status and row lifetime have been checked.
      const existing = this.db.workflowTerminalParentRevisions.get(key);
      const generation = (existing?.generation ?? 0) + 1;
      if (!Number.isSafeInteger(generation)) throw new TypeError('Workflow parent revision exhausted');
      this.db.workflowTerminalParentRevisions.set(key, {
        ...existing,
        generation,
        terminalStatus: existing?.terminalStatus ?? (isTerminalParentStatus(status) ? status : null),
      });
      return;
    }
  }

  private latchParentTerminalStatus(key: string, terminalStatus: TerminalParentStatus): void {
    const existing = this.db.workflowTerminalParentRevisions.get(key);
    if (existing?.terminalStatus) {
      if (existing.terminalStatus !== terminalStatus) {
        throw new TypeError('Workflow parent terminal marker conflicts with authoritative terminal status');
      }
      return;
    }
    const generation = (existing?.generation ?? 0) + 1;
    if (!Number.isSafeInteger(generation)) throw new TypeError('Workflow parent revision exhausted');
    this.db.workflowTerminalParentRevisions.set(key, {
      ...existing,
      generation,
      terminalStatus,
    });
  }

  /**
   * Cleanup is child-first. A completed ancestor remains recovery evidence
   * while any recursively linked child lacks a completed terminal journal.
   * Corrupt or missing descendant journals fail closed as pending.
   */
  private hasPendingTerminalDependents(workflowName: string, runId: string): boolean {
    const childrenByParent = new Map<string, Set<string>>();
    const addChild = (parentKey: string, childKey: string): void => {
      const children = childrenByParent.get(parentKey);
      if (children) children.add(childKey);
      else childrenByParent.set(parentKey, new Set([childKey]));
    };
    for (const effect of this.db.workflowTerminalEffects.values()) {
      if (effect.kind !== 'parent-workflow-step-end') continue;
      addChild(
        JSON.stringify([effect.parentWorkflowName, effect.parentRunId]),
        JSON.stringify([effect.workflowName, effect.runId]),
      );
    }
    for (const ancestryRecord of this.db.workflowTerminalRecoveryAncestries.values()) {
      const immediate = ancestryRecord.ancestry[0];
      if (!immediate) continue;
      addChild(
        JSON.stringify([immediate.parentWorkflowName, immediate.parentRunId]),
        JSON.stringify([ancestryRecord.workflowName, ancestryRecord.runId]),
      );
    }

    const rootIdentity = JSON.stringify([workflowName, runId]);
    const identities = new Set([rootIdentity]);
    const queue = [rootIdentity];
    for (let cursor = 0; cursor < queue.length; cursor++) {
      for (const childKey of childrenByParent.get(queue[cursor]!) ?? []) {
        if (identities.has(childKey)) continue;
        if (identities.size >= 100_000) return true;
        identities.add(childKey);
        queue.push(childKey);
      }
    }

    for (const identity of identities) {
      if (identity !== rootIdentity) {
        const journal = this.db.workflowTerminalizations.get(identity);
        if (!journal || journal.phase !== 'complete') return true;
      }
    }
    return false;
  }

  async claimWorkflowTerminalization(
    input: ClaimWorkflowTerminalizationInput,
  ): Promise<ClaimWorkflowTerminalizationResult> {
    const operation: ClaimWorkflowTerminalizationInput = {
      workflowName: input.workflowName,
      runId: input.runId,
      eventKey: input.eventKey,
      terminalStatus: input.terminalStatus,
      ownerId: input.ownerId,
      leaseMs: input.leaseMs,
      claimToken: input.claimToken,
      claimGeneration: input.claimGeneration,
    };
    validateWorkflowTerminalizationClaim(operation);
    const key = this.getTerminalizationKey(operation.workflowName, operation.runId);
    const existing = this.db.workflowTerminalizations.get(key);
    if (!existing && !this.db.workflows.has(this.getWorkflowKey(operation.workflowName, operation.runId))) {
      return { status: 'missing_run' };
    }
    const result = claimWorkflowTerminalizationRecord(existing, operation, Date.now(), randomUUID());
    if (result.status === 'acquired' || result.status === 'renewed') {
      this.latchParentTerminalStatus(key, result.record.terminalStatus);
      this.db.workflowTerminalizations.set(key, copyWorkflowTerminalizationRecord(result.record));
      return result;
    }
    return 'record' in result
      ? { status: result.status, record: observeWorkflowTerminalizationRecord(result.record) }
      : result;
  }

  async getWorkflowTerminalization(input: GetWorkflowTerminalizationInput): Promise<GetWorkflowTerminalizationResult> {
    const operation: GetWorkflowTerminalizationInput = {
      workflowName: input.workflowName,
      runId: input.runId,
    };
    const record = this.db.workflowTerminalizations.get(
      this.getTerminalizationKey(operation.workflowName, operation.runId),
    );
    if (record) return { status: 'found', record: observeWorkflowTerminalizationRecord(record) };
    return this.db.workflows.has(this.getWorkflowKey(operation.workflowName, operation.runId))
      ? { status: 'missing_record' }
      : { status: 'missing_run' };
  }

  async getWorkflowRunTerminalStatus(
    input: GetWorkflowRunTerminalStatusInput,
  ): Promise<GetWorkflowRunTerminalStatusResult> {
    const operation = captureWorkflowRunIdentity(input);
    const key = this.getWorkflowKey(operation.workflowName, operation.runId);
    const terminalStatus: unknown = this.db.workflowTerminalParentRevisions.get(key)?.terminalStatus;
    if (terminalStatus !== null && terminalStatus !== undefined) {
      if (!isTerminalParentStatus(terminalStatus)) throw new TypeError('Invalid workflow parent terminal status');
      return { status: 'terminal', terminalStatus };
    }
    const stored = this.db.workflows.get(key);
    if (!stored?.snapshot) return { status: 'missing_run' };
    const snapshot = typeof stored.snapshot === 'string' ? JSON.parse(stored.snapshot) : stored.snapshot;
    if (isTerminalParentStatus(snapshot.status)) {
      this.latchParentTerminalStatus(key, snapshot.status);
      return { status: 'terminal', terminalStatus: snapshot.status };
    }
    if (!['running', 'suspended', 'waiting', 'pending', 'paused'].includes(snapshot.status)) {
      throw new TypeError('Invalid workflow run status');
    }
    return { status: 'nonterminal' };
  }

  async advanceWorkflowTerminalization(
    input: AdvanceWorkflowTerminalizationInput,
  ): Promise<AdvanceWorkflowTerminalizationResult> {
    const operation: AdvanceWorkflowTerminalizationInput = {
      workflowName: input.workflowName,
      runId: input.runId,
      ownerId: input.ownerId,
      claimToken: input.claimToken,
      claimGeneration: input.claimGeneration,
      expectedPhase: input.expectedPhase,
      nextPhase: input.nextPhase,
      leaseMs: input.leaseMs,
    };
    validateWorkflowTerminalizationFence(operation);
    const key = this.getTerminalizationKey(operation.workflowName, operation.runId);
    const existing = this.db.workflowTerminalizations.get(key);
    if (!existing && !this.db.workflows.has(this.getWorkflowKey(operation.workflowName, operation.runId))) {
      return { status: 'missing_run' };
    }
    const result = advanceWorkflowTerminalizationRecord(existing, operation, Date.now());
    if (result.status === 'advanced') {
      this.db.workflowTerminalizations.set(key, copyWorkflowTerminalizationRecord(result.record));
    }
    return 'record' in result
      ? { status: result.status, record: observeWorkflowTerminalizationRecord(result.record) }
      : result;
  }

  async releaseWorkflowTerminalization(
    input: ReleaseWorkflowTerminalizationInput,
  ): Promise<ReleaseWorkflowTerminalizationResult> {
    const operation: ReleaseWorkflowTerminalizationInput = {
      workflowName: input.workflowName,
      runId: input.runId,
      ownerId: input.ownerId,
      claimToken: input.claimToken,
      claimGeneration: input.claimGeneration,
    };
    validateWorkflowTerminalizationFence(operation);
    const key = this.getTerminalizationKey(operation.workflowName, operation.runId);
    const existing = this.db.workflowTerminalizations.get(key);
    if (!existing && !this.db.workflows.has(this.getWorkflowKey(operation.workflowName, operation.runId))) {
      return { status: 'missing_run' };
    }
    const result = releaseWorkflowTerminalizationRecord(existing, operation, Date.now());
    if (result.status === 'released') {
      this.db.workflowTerminalizations.set(key, copyWorkflowTerminalizationRecord(result.record));
    }
    return 'record' in result
      ? { status: result.status, record: observeWorkflowTerminalizationRecord(result.record) }
      : result;
  }

  async deleteCompletedWorkflowTerminalizations(
    input: DeleteCompletedWorkflowTerminalizationsInput,
  ): Promise<DeleteCompletedWorkflowTerminalizationsResult> {
    const operation: DeleteCompletedWorkflowTerminalizationsInput = {
      workflowName: input.workflowName,
      runId: input.runId,
      olderThan: input.olderThan,
    };
    const olderThan = operation.olderThan.getTime();
    if (Number.isNaN(olderThan)) throw new TypeError('olderThan must be a valid Date');

    const key = this.getTerminalizationKey(operation.workflowName, operation.runId);
    const record = this.db.workflowTerminalizations.get(key);
    if (!record) {
      return this.db.workflows.has(this.getWorkflowKey(operation.workflowName, operation.runId))
        ? { status: 'deleted', count: 0 }
        : { status: 'missing_run', count: 0 };
    }
    if (
      record.phase === 'complete' &&
      record.completedAt !== undefined &&
      record.completedAt < olderThan &&
      !this.hasPendingTerminalDependents(operation.workflowName, operation.runId)
    ) {
      this.latchParentTerminalStatus(key, record.terminalStatus);
      // Delete leaf evidence first and the owning journal last. This mirrors
      // durable adapters and prevents future dependent evidence from outliving
      // its recovery root if a new validation step throws.
      for (const [planKey, plan] of this.db.workflowTerminalContinuationPlans) {
        if (plan.workflowName === operation.workflowName && plan.runId === operation.runId) {
          this.db.workflowTerminalContinuationPlans.delete(planKey);
        }
      }
      for (const [receiptKey, receipt] of this.db.workflowTerminalDestinationReceipts) {
        if (receipt.workflowName === operation.workflowName && receipt.runId === operation.runId) {
          this.db.workflowTerminalDestinationReceipts.delete(receiptKey);
        }
      }
      this.db.workflowTerminalEffects.delete(
        this.getTerminalEffectKey(operation.workflowName, operation.runId, 'parent-workflow-step-end'),
      );
      this.db.workflowTerminalEffects.delete(
        this.getTerminalEffectKey(operation.workflowName, operation.runId, 'workflow-finish'),
      );
      this.db.workflowTerminalSnapshots.delete(key);
      this.db.workflowTerminalRecoveryAncestries.delete(key);
      this.db.workflowTerminalizations.delete(key);
      return { status: 'deleted', count: 1 };
    }
    return { status: 'deleted', count: 0 };
  }

  async persistWorkflowTerminalState(
    input: PersistWorkflowTerminalStateInput,
  ): Promise<PersistWorkflowTerminalStateResult> {
    // Read the operation envelope exactly once. Accessor-backed inputs must not
    // be able to point the journal lookup and snapshot write at different runs.
    const operation: PersistWorkflowTerminalStateInput = {
      workflowName: input.workflowName,
      runId: input.runId,
      ownerId: input.ownerId,
      claimToken: input.claimToken,
      claimGeneration: input.claimGeneration,
      snapshot: input.snapshot,
      recoveryEnvelope: input.recoveryEnvelope,
      resourceId: input.resourceId,
      leaseMs: input.leaseMs,
    };
    validateWorkflowTerminalizationFence(operation);
    const journalKey = this.getTerminalizationKey(operation.workflowName, operation.runId);
    const workflowKey = this.getWorkflowKey(operation.workflowName, operation.runId);
    const existingJournal = this.db.workflowTerminalizations.get(journalKey);
    const existingRun = this.db.workflows.get(workflowKey);
    if (!existingJournal && !existingRun) return { status: 'missing_run' };
    const result = persistWorkflowTerminalStateRecord(
      existingJournal,
      this.db.workflowTerminalRecoveryAncestries.get(journalKey),
      operation,
      Date.now(),
      materializeTerminalSnapshot,
    );
    if (result.status === 'advanced') {
      if (!existingRun) return { status: 'missing_run' };
      this.assertWorkflowSnapshotHandoffAvailable(operation.workflowName, operation.runId);
      const resourceId = operation.resourceId ?? existingRun.resourceId;
      if (resourceId !== undefined) {
        validateWorkflowTerminalizationIdentity(resourceId, 'resourceId', 512);
      }
      const now = new Date(result.record.updatedAt);
      if (this.db.workflowTerminalSnapshots.has(journalKey)) {
        throw new TypeError('Workflow terminal state already retained');
      }
      const retained: WorkflowTerminalSnapshotRecord = {
        version: 1,
        workflowName: operation.workflowName,
        runId: operation.runId,
        ...(resourceId === undefined ? {} : { resourceId }),
        terminalStatus: result.record.terminalStatus,
        envelopeHash: result.recovery.envelopeHash,
        recordHash: getWorkflowTerminalSnapshotRecordHash({
          version: 1,
          workflowName: operation.workflowName,
          runId: operation.runId,
          ...(resourceId === undefined ? {} : { resourceId }),
          terminalStatus: result.record.terminalStatus,
          envelopeHash: result.recovery.envelopeHash,
          createdAt: result.record.updatedAt,
        }),
        envelope: result.recovery.envelope,
        createdAt: result.record.updatedAt,
      };
      this.setWorkflowRunRecord(operation.workflowName, operation.runId, {
        ...existingRun,
        resourceId,
        snapshot: result.snapshot,
        updatedAt: now,
      });
      this.bumpParentRevision(workflowKey);
      this.db.workflowTerminalSnapshots.set(journalKey, retained);
      this.db.workflowTerminalizations.set(journalKey, copyWorkflowTerminalizationRecord(result.record));
      return { status: 'persisted', record: observeWorkflowTerminalizationRecord(result.record) };
    }
    return 'record' in result
      ? { status: result.status, record: observeWorkflowTerminalizationRecord(result.record) }
      : result;
  }

  async prepareWorkflowTerminalEffect(
    input: PrepareWorkflowTerminalEffectInput,
  ): Promise<PrepareWorkflowTerminalEffectResult> {
    const operation: PrepareWorkflowTerminalEffectInput = {
      workflowName: input.workflowName,
      runId: input.runId,
      ownerId: input.ownerId,
      claimToken: input.claimToken,
      claimGeneration: input.claimGeneration,
      expectedPhase: input.expectedPhase,
      effect: materializeWorkflowTerminalEffectDescriptor(input.effect),
      leaseMs: input.leaseMs,
    };
    validateWorkflowTerminalizationFence(operation);
    const journalKey = this.getTerminalizationKey(operation.workflowName, operation.runId);
    const workflowKey = this.getWorkflowKey(operation.workflowName, operation.runId);
    const effectKey = this.getTerminalEffectKey(operation.workflowName, operation.runId, operation.effect.kind);
    const existingJournal = this.db.workflowTerminalizations.get(journalKey);
    if (!existingJournal && !this.db.workflows.has(workflowKey)) return { status: 'missing_run' };
    const existingEffect = this.db.workflowTerminalEffects.get(effectKey);
    const retained = this.db.workflowTerminalSnapshots.get(journalKey);
    if (existingEffect && existingJournal) {
      if (existingEffect.kind !== operation.effect.kind) {
        throw new TypeError('Invalid workflow terminal effect kind');
      }
      validateWorkflowTerminalEffectIntegrity(existingEffect);
      validateWorkflowTerminalEffectJournalLink(
        existingEffect,
        existingJournal,
        operation.workflowName,
        operation.runId,
      );
    }
    const result = prepareWorkflowTerminalEffectRecord(
      existingJournal,
      existingEffect,
      retained,
      operation,
      Date.now(),
    );
    if (result.status === 'prepared' || result.status === 'already_prepared') {
      if (!retained) return { status: 'missing_terminal_state' };
      validateWorkflowTerminalSnapshotJournalLink(retained, result.record, operation.workflowName, operation.runId);
      validateWorkflowTerminalEffectRecoveryLink(result.effect, retained);
    }
    if (result.status === 'prepared') {
      this.db.workflowTerminalEffects.set(effectKey, copyWorkflowTerminalEffectRecord(result.effect));
      this.db.workflowTerminalizations.set(journalKey, copyWorkflowTerminalizationRecord(result.record));
      return { status: result.status, effect: copyWorkflowTerminalEffectRecord(result.effect) };
    }
    if (result.status === 'already_prepared') {
      if (operation.leaseMs !== undefined) {
        this.db.workflowTerminalizations.set(journalKey, copyWorkflowTerminalizationRecord(result.record));
      }
      return { status: result.status, effect: copyWorkflowTerminalEffectRecord(result.effect) };
    }
    if (result.status === 'effect_conflict') {
      return {
        status: result.status,
        effect: observeWorkflowTerminalEffectRecord(result.effect),
        record: observeWorkflowTerminalizationRecord(result.record),
      };
    }
    return 'record' in result
      ? { status: result.status, record: observeWorkflowTerminalizationRecord(result.record) }
      : result;
  }

  async getWorkflowTerminalEffectForDispatch(
    input: GetWorkflowTerminalEffectForDispatchInput,
  ): Promise<GetWorkflowTerminalEffectForDispatchResult> {
    const operation: GetWorkflowTerminalEffectForDispatchInput = {
      workflowName: input.workflowName,
      runId: input.runId,
      ownerId: input.ownerId,
      claimToken: input.claimToken,
      claimGeneration: input.claimGeneration,
      kind: materializeWorkflowTerminalEffectKind(input.kind),
    };
    validateWorkflowTerminalizationFence(operation);
    validateWorkflowTerminalizationRunIdentity(operation);
    const journalKey = this.getTerminalizationKey(operation.workflowName, operation.runId);
    const workflowKey = this.getWorkflowKey(operation.workflowName, operation.runId);
    const existingJournal = this.db.workflowTerminalizations.get(journalKey);
    if (!existingJournal && !this.db.workflows.has(workflowKey)) return { status: 'missing_run' };
    const existingEffect = this.db.workflowTerminalEffects.get(
      this.getTerminalEffectKey(operation.workflowName, operation.runId, operation.kind),
    );
    if (existingEffect && existingJournal) {
      if (existingEffect.kind !== operation.kind) {
        throw new TypeError('Invalid workflow terminal effect kind');
      }
      validateWorkflowTerminalEffectIntegrity(existingEffect);
      validateWorkflowTerminalEffectJournalLink(
        existingEffect,
        existingJournal,
        operation.workflowName,
        operation.runId,
      );
    }
    const result = getWorkflowTerminalEffectForDispatchRecord(existingJournal, existingEffect, operation, Date.now());
    const retained = result.status === 'found' ? this.db.workflowTerminalSnapshots.get(journalKey) : undefined;
    if (result.status === 'found' && !retained) return { status: 'missing_terminal_state' };
    if (result.status === 'found') {
      validateWorkflowTerminalSnapshotJournalLink(retained!, existingJournal!, operation.workflowName, operation.runId);
      validateWorkflowTerminalEffectRecoveryLink(result.effect, retained!);
    }
    return 'record' in result
      ? { status: result.status, record: observeWorkflowTerminalizationRecord(result.record) }
      : result.status === 'found'
        ? { ...result, recovery: cloneRunData(retained!) }
        : result;
  }

  async reserveWorkflowTerminalDestinationReceipt(
    input: ReserveWorkflowTerminalDestinationReceiptInput,
  ): Promise<ReserveWorkflowTerminalDestinationReceiptResult> {
    const operation: ReserveWorkflowTerminalDestinationReceiptInput = {
      workflowName: input.workflowName,
      runId: input.runId,
      ownerId: input.ownerId,
      claimToken: input.claimToken,
      claimGeneration: input.claimGeneration,
      effectKind: materializeWorkflowTerminalEffectKind(input.effectKind),
      consumerId: input.consumerId,
    };
    const now = Date.now();
    const preflight = this.resolveTerminalDestinationReceiptPreflight(operation, now);
    if (preflight.status === 'missing_run') return preflight;
    const { journalKey, journal, effect, receipt: existingReceipt } = preflight;
    const existingReceiptCount = effect ? this.db.workflowTerminalDestinationReceipts.countForEffect(effect) : 0;
    const result = reserveWorkflowTerminalDestinationReceiptRecord(
      journal,
      effect,
      existingReceipt,
      existingReceiptCount,
      operation,
      now,
    );
    if (result.status === 'reserved' || result.status === 'already_exists') {
      const retained = this.db.workflowTerminalSnapshots.get(journalKey);
      if (!retained) return { status: 'missing_terminal_state' };
      validateWorkflowTerminalSnapshotJournalLink(retained, journal!, operation.workflowName, operation.runId);
      validateWorkflowTerminalEffectRecoveryLink(effect!, retained);
      if (result.status === 'reserved') {
        this.db.workflowTerminalDestinationReceipts.set(
          JSON.stringify([result.receipt.effectKey, result.receipt.consumerId]),
          copyWorkflowTerminalDestinationReceiptRecord(result.receipt),
        );
      }
      return { status: result.status, receipt: copyWorkflowTerminalDestinationReceiptRecord(result.receipt) };
    }
    return 'record' in result
      ? { status: result.status, record: observeWorkflowTerminalizationRecord(result.record) }
      : result;
  }

  async getWorkflowTerminalDestinationReceipt(
    input: GetWorkflowTerminalDestinationReceiptInput,
  ): Promise<GetWorkflowTerminalDestinationReceiptResult> {
    const operation: GetWorkflowTerminalDestinationReceiptInput = {
      workflowName: input.workflowName,
      runId: input.runId,
      ownerId: input.ownerId,
      claimToken: input.claimToken,
      claimGeneration: input.claimGeneration,
      effectKind: materializeWorkflowTerminalEffectKind(input.effectKind),
      consumerId: input.consumerId,
    };
    const now = Date.now();
    const preflight = this.resolveTerminalDestinationReceiptPreflight(operation, now);
    if (preflight.status === 'missing_run') return preflight;
    const { journalKey, journal, effect, receipt } = preflight;
    const result = getWorkflowTerminalDestinationReceiptRecord(journal, effect, receipt, operation, now);
    if (result.status === 'found') {
      const retained = this.db.workflowTerminalSnapshots.get(journalKey);
      if (!retained) return { status: 'missing_terminal_state' };
      validateWorkflowTerminalSnapshotJournalLink(retained, journal!, operation.workflowName, operation.runId);
      validateWorkflowTerminalEffectRecoveryLink(effect!, retained);
      return { status: 'found', receipt: copyWorkflowTerminalDestinationReceiptRecord(result.receipt) };
    }
    return 'record' in result
      ? { status: result.status, record: observeWorkflowTerminalizationRecord(result.record) }
      : result;
  }

  async getWorkflowTerminalParentContext(
    input: GetWorkflowTerminalParentContextInput,
  ): Promise<GetWorkflowTerminalParentContextResult> {
    const operation = {
      workflowName: input.workflowName,
      runId: input.runId,
      ownerId: input.ownerId,
      claimToken: input.claimToken,
      claimGeneration: input.claimGeneration,
      kind: 'parent-workflow-step-end' as const,
    };
    validateWorkflowTerminalizationRunIdentity(operation);
    validateWorkflowTerminalizationFence(operation);
    const journalKey = this.getTerminalizationKey(operation.workflowName, operation.runId);
    const childKey = this.getWorkflowKey(operation.workflowName, operation.runId);
    const journal = this.db.workflowTerminalizations.get(journalKey);
    if (!journal && !this.db.workflows.has(childKey)) return { status: 'missing_run' };
    const effect = this.db.workflowTerminalEffects.get(
      this.getTerminalEffectKey(operation.workflowName, operation.runId, operation.kind),
    );
    const result = getWorkflowTerminalEffectForDispatchRecord(journal, effect, operation, Date.now());
    if (result.status !== 'found') {
      return 'record' in result
        ? { status: result.status, record: observeWorkflowTerminalizationRecord(result.record) }
        : result;
    }
    if (result.effect.kind !== 'parent-workflow-step-end') return { status: 'missing_effect' };
    if (journal?.phase !== 'parent_outbox_pending') {
      return journal
        ? { status: 'phase_conflict', record: observeWorkflowTerminalizationRecord(journal) }
        : { status: 'missing_record' };
    }
    validateWorkflowTerminalEffectJournalLink(result.effect, journal, operation.workflowName, operation.runId);
    const retained = this.db.workflowTerminalSnapshots.get(journalKey);
    if (!retained) return { status: 'missing_terminal_state' };
    validateWorkflowTerminalSnapshotJournalLink(retained, journal, operation.workflowName, operation.runId);
    validateWorkflowTerminalEffectRecoveryLink(result.effect, retained);
    const parentKey = this.getWorkflowKey(result.effect.parentWorkflowName, result.effect.parentRunId);
    const parent = this.db.workflows.get(parentKey);
    if (!parent?.snapshot) return { status: 'missing_parent' };
    const snapshot = typeof parent.snapshot === 'string' ? JSON.parse(parent.snapshot) : parent.snapshot;
    const parentStatus = this.db.workflowTerminalParentRevisions.get(parentKey)?.terminalStatus;
    const snapshotTerminalStatus = isTerminalParentStatus(snapshot.status) ? snapshot.status : undefined;
    if (parentStatus && parentStatus !== snapshotTerminalStatus) return { status: 'parent_conflict' };
    if (!parentStatus && snapshotTerminalStatus) {
      this.latchParentTerminalStatus(parentKey, snapshotTerminalStatus);
    }
    return {
      status: 'found',
      effect: copyWorkflowTerminalEffectRecord(result.effect) as Extract<
        WorkflowTerminalEffectRecord,
        { kind: 'parent-workflow-step-end' }
      >,
      retainedChild: cloneRunData(retained),
      parentWorkflowName: result.effect.parentWorkflowName,
      parentRunId: result.effect.parentRunId,
      revision: this.getParentRevision(parentKey),
      snapshot: cloneRunData(snapshot),
    };
  }

  async getWorkflowTerminalContinuationPlan(
    input: GetWorkflowTerminalContinuationPlanInput,
  ): Promise<GetWorkflowTerminalContinuationPlanResult> {
    const operation: GetWorkflowTerminalContinuationPlanInput = {
      workflowName: input.workflowName,
      runId: input.runId,
      ownerId: input.ownerId,
      claimToken: input.claimToken,
      claimGeneration: input.claimGeneration,
    };
    validateWorkflowTerminalizationRunIdentity(operation);
    validateWorkflowTerminalizationFence(operation);
    const journalKey = this.getTerminalizationKey(operation.workflowName, operation.runId);
    const workflowKey = this.getWorkflowKey(operation.workflowName, operation.runId);
    const journal = this.db.workflowTerminalizations.get(journalKey);
    if (!journal && !this.db.workflows.has(workflowKey)) return { status: 'missing_run' };
    const now = Date.now();
    const effect = this.db.workflowTerminalEffects.get(
      this.getTerminalEffectKey(operation.workflowName, operation.runId, 'parent-workflow-step-end'),
    );
    const receipt =
      effect?.kind === 'parent-workflow-step-end'
        ? this.getTerminalDestinationReceipt(effect, WORKFLOW_TERMINAL_PARENT_APPLICATION_CONSUMER_ID)
        : undefined;
    const plan =
      effect?.kind === 'parent-workflow-step-end' && receipt
        ? this.getTerminalContinuationPlan(effect, receipt)
        : undefined;
    const result = getWorkflowTerminalContinuationPlanRecord(journal, effect, receipt, plan, operation, now);
    return 'record' in result
      ? { status: result.status, record: observeWorkflowTerminalizationRecord(result.record) }
      : result;
  }

  async applyWorkflowTerminalParentEffect(
    input: ApplyWorkflowTerminalParentEffectInput,
  ): Promise<ApplyWorkflowTerminalParentEffectResult> {
    let contract: ApplyWorkflowTerminalParentEffectInput['contract'];
    try {
      contract = copyWorkflowTerminalParentContinuationContract(input.contract);
    } catch {
      return { status: 'invalid_contract' };
    }
    const operation: ApplyWorkflowTerminalParentEffectInput = {
      workflowName: input.workflowName,
      runId: input.runId,
      ownerId: input.ownerId,
      claimToken: input.claimToken,
      claimGeneration: input.claimGeneration,
      contract,
    };
    validateWorkflowTerminalizationRunIdentity(operation);
    validateWorkflowTerminalizationFence(operation);
    const journalKey = this.getTerminalizationKey(operation.workflowName, operation.runId);
    const childRunKey = this.getWorkflowKey(operation.workflowName, operation.runId);
    const journal = this.db.workflowTerminalizations.get(journalKey);
    if (!journal && !this.db.workflows.has(childRunKey)) return { status: 'missing_run' };
    const now = Date.now();
    const effect = this.db.workflowTerminalEffects.get(
      this.getTerminalEffectKey(operation.workflowName, operation.runId, 'parent-workflow-step-end'),
    );
    const receipt = effect
      ? this.getTerminalDestinationReceipt(effect, WORKFLOW_TERMINAL_PARENT_APPLICATION_CONSUMER_ID)
      : undefined;
    const existingPlan = effect && receipt ? this.getTerminalContinuationPlan(effect, receipt) : undefined;
    const prepared = prepareWorkflowTerminalParentApplicationRecords(
      journal,
      effect,
      receipt,
      existingPlan,
      operation,
      now,
    );
    if (prepared.status === 'contract_conflict') {
      return { status: prepared.status, plan: observeWorkflowTerminalContinuationPlanRecord(prepared.plan) };
    }
    if ('record' in prepared) {
      return { status: prepared.status, record: observeWorkflowTerminalizationRecord(prepared.record) };
    }
    if (!('journal' in prepared)) return { status: prepared.status };
    if (prepared.status === 'already_applied' || prepared.status === 'already_quarantined') {
      return { status: prepared.status, plan: copyWorkflowTerminalContinuationPlanRecord(prepared.plan) };
    }
    if (!effect || effect.kind !== 'parent-workflow-step-end') {
      throw new TypeError('Parent application became ready without a parent effect');
    }

    const retained = this.db.workflowTerminalSnapshots.get(journalKey);
    if (!retained) return { status: 'missing_child_terminal_state' };
    try {
      validateWorkflowTerminalSnapshotJournalLink(retained, prepared.journal, operation.workflowName, operation.runId);
      validateWorkflowTerminalEffectRecoveryLink(effect, retained);
    } catch {
      return { status: 'corrupt_child_terminal_state' };
    }
    const parentKey = this.getWorkflowKey(effect.parentWorkflowName, effect.parentRunId);
    const parentRun = this.db.workflows.get(parentKey);
    if (!parentRun?.snapshot) return { status: 'missing_parent' };
    let parentSnapshot: WorkflowRunState;
    try {
      parentSnapshot = cloneRunData(
        typeof parentRun.snapshot === 'string' ? JSON.parse(parentRun.snapshot) : parentRun.snapshot,
      );
    } catch {
      return { status: 'corrupt_parent_state' };
    }

    const storedParentRevision = this.db.workflowTerminalParentRevisions.get(parentKey);
    if (storedParentRevision === undefined) return { status: 'corrupt_parent_state' };
    if (`mem:v1:${storedParentRevision.generation}` !== operation.contract.expectedParentRevision) {
      return { status: 'parent_conflict' };
    }
    const snapshotTerminalStatus = isTerminalParentStatus(parentSnapshot.status) ? parentSnapshot.status : undefined;
    const terminalNoop = operation.contract.action.kind === 'noop' && operation.contract.patch.kind === 'none';
    if (storedParentRevision.terminalStatus !== null || snapshotTerminalStatus !== undefined) {
      if (
        storedParentRevision.terminalStatus === null ||
        snapshotTerminalStatus === undefined ||
        storedParentRevision.terminalStatus !== snapshotTerminalStatus ||
        !terminalNoop
      ) {
        return { status: 'parent_conflict' };
      }
    }
    const storageTimestamp = now;
    let patchTimestamp: number;
    try {
      patchTimestamp = validateWorkflowSnapshotTimestampForFinalState(parentSnapshot.timestamp, storageTimestamp);
    } catch {
      return { status: 'corrupt_parent_state' };
    }
    let patchedParent: WorkflowRunState;
    try {
      patchedParent = applyWorkflowTerminalParentContinuationPatch({
        contract: prepared.plan.contract,
        effect,
        parentRevision: operation.contract.expectedParentRevision,
        parentWorkflowName: effect.parentWorkflowName,
        parentSnapshot,
        retainedChild: retained,
        storageTimestamp: patchTimestamp,
        executionMode: 'continuous',
      });
    } catch (error) {
      if (error instanceof WorkflowTerminalContinuationStoredStateError) {
        return {
          status: error.state === 'child' ? 'corrupt_child_terminal_state' : 'corrupt_parent_state',
        };
      }
      return { status: 'invalid_contract' };
    }
    const finalized = finalizeWorkflowTerminalParentApplicationRecords(
      prepared.journal,
      prepared.receipt,
      prepared.plan,
      storageTimestamp,
    );
    if (finalized.status === 'applied' && finalized.plan.contract.patch.kind !== 'none') {
      this.setWorkflowRunRecord(effect.parentWorkflowName, effect.parentRunId, {
        ...parentRun,
        snapshot: patchedParent,
        updatedAt: new Date(storageTimestamp),
      });
      this.bumpParentRevision(parentKey);
    }
    const receiptStorageKey = JSON.stringify([effect.effectKey, WORKFLOW_TERMINAL_PARENT_APPLICATION_CONSUMER_ID]);
    this.db.workflowTerminalDestinationReceipts.set(
      receiptStorageKey,
      copyWorkflowTerminalDestinationReceiptRecord(finalized.receipt),
    );
    this.db.workflowTerminalContinuationPlans.set(
      finalized.receipt.receiptKey,
      copyWorkflowTerminalContinuationPlanRecord(finalized.plan),
    );
    this.db.workflowTerminalizations.set(journalKey, copyWorkflowTerminalizationRecord(finalized.journal));
    return { status: finalized.status, plan: copyWorkflowTerminalContinuationPlanRecord(finalized.plan) };
  }

  async claimWorkflowSnapshotHandoff(
    input: ClaimWorkflowSnapshotHandoffInput,
  ): Promise<ClaimWorkflowSnapshotHandoffResult> {
    // Capture every input field before invoking caller serialization
    // (toJSON/getters) so a mutated input object cannot redirect the write or
    // swap the expected state mid-call. `input.snapshot` is read only after
    // the expectation is fully materialized: its getter may run arbitrary
    // caller code that must not be able to rewrite the expected state.
    const { workflowName, runId, mutationFence, resourceId, expectedCanonical: rawExpectedCanonical } = input;
    validateWorkflowSnapshotHandoffFence(mutationFence);
    validateWorkflowSnapshotHandoffIdentity(
      workflowName,
      runId,
      resourceId,
      rawExpectedCanonical.kind === 'present' ? rawExpectedCanonical.resourceId : undefined,
    );
    const expectedCanonical: WorkflowSnapshotHandoffCanonicalState =
      rawExpectedCanonical.kind === 'present'
        ? {
            kind: 'present' as const,
            resourceId: rawExpectedCanonical.resourceId,
            snapshot: materializeWorkflowSnapshotHandoffSnapshot(rawExpectedCanonical.snapshot),
          }
        : { kind: 'absent' };
    const materializedSnapshot = materializeWorkflowSnapshotHandoffSnapshot(input.snapshot);
    const key = this.getWorkflowKey(workflowName, runId);
    // Reading the canonical state materializes the stored snapshot, which can
    // invoke caller toJSON/getters and reenter these maps. Re-read both source
    // records after materialization and restart if a reentrant write changed
    // either one mid-read so the comparison and the claim stay consistent.
    let observedCanonical: WorkflowSnapshotHandoffCanonicalState;
    let existing: WorkflowSnapshotHandoffRecord | undefined;
    let canonicalMatches: boolean;
    for (let attempt = 1; ; attempt++) {
      const run = this.db.workflows.get(key);
      existing = this.db.workflowSnapshotHandoffs.get(key);
      observedCanonical = this.getWorkflowSnapshotHandoffCanonicalStateFrom(run);
      canonicalMatches = workflowSnapshotHandoffCanonicalStatesEqual(expectedCanonical, observedCanonical);
      if (this.db.workflows.get(key) === run && this.db.workflowSnapshotHandoffs.get(key) === existing) break;
      throwIfWorkflowReentrantAttemptsExhausted(attempt);
    }
    // From here to the map write no caller code may run: every comparison uses
    // already-materialized (plain JSON) values.
    if (!canonicalMatches) {
      return { status: 'conflict', observedCanonical };
    }
    if (existing?.releasedAt !== undefined && isWorkflowSnapshotHandoffRetainedOutcome(existing, mutationFence)) {
      return { status: 'completed', record: this.copyWorkflowSnapshotHandoff(existing) };
    }
    if (existing && existing.releasedAt === undefined) {
      const same =
        existing.mutationFence === mutationFence &&
        existing.resourceId === resourceId &&
        workflowSnapshotHandoffSnapshotsEqual(existing.snapshot, materializedSnapshot);
      if (existing.status === 'completed' && existing.mutationFence !== mutationFence) {
        return { status: 'conflict', record: this.copyWorkflowSnapshotHandoff(existing) };
      }
      return {
        status: existing.status === 'completed' ? 'completed' : same ? 'existing' : 'conflict',
        record: this.copyWorkflowSnapshotHandoff(existing),
      };
    }
    // A released row is claimed again in place, under the next generation.
    const now = Date.now();
    const record: WorkflowSnapshotHandoffRecord = {
      version: 1,
      workflowName,
      runId,
      status: 'pending',
      ...(resourceId === undefined ? {} : { resourceId }),
      snapshot: materializedSnapshot,
      mutationFence,
      createdAt: now,
      updatedAt: now,
      // A run whose closure was erased starts above the erased claims, so a
      // release from the erased lifetime cannot match this claim.
      claimGeneration: existing
        ? existing.claimGeneration + 1
        : (this.db.workflowTerminalParentRevisions.get(key)?.handoffClaimGenerationHwm ?? 0) + 1,
    };
    this.db.workflowSnapshotHandoffs.set(key, record);
    return { status: 'created', record: this.copyWorkflowSnapshotHandoff(record) };
  }

  async transitionWorkflowSnapshotHandoff(
    input: TransitionWorkflowSnapshotHandoffInput,
  ): Promise<TransitionWorkflowSnapshotHandoffResult> {
    // `input.snapshot` is read only after the expectation is fully
    // materialized so its getter cannot rewrite the expected state mid-capture.
    const {
      workflowName,
      runId,
      mutationFence,
      resourceId,
      expectedResourceId,
      expectedSnapshot: rawExpectedSnapshot,
    } = input;
    validateWorkflowSnapshotHandoffFence(mutationFence);
    validateWorkflowSnapshotHandoffIdentity(workflowName, runId, resourceId, expectedResourceId);
    const expectedSnapshot = materializeWorkflowSnapshotHandoffSnapshot(rawExpectedSnapshot);
    const materializedSnapshot = materializeWorkflowSnapshotHandoffSnapshot(input.snapshot);
    const key = this.getWorkflowKey(workflowName, runId);
    const existing = this.db.workflowSnapshotHandoffs.get(key);
    if (!existing) return { status: 'missing' };
    if (existing.status === 'completed') {
      return existing.mutationFence === mutationFence
        ? { status: 'completed', record: this.copyWorkflowSnapshotHandoff(existing) }
        : { status: 'conflict', record: this.copyWorkflowSnapshotHandoff(existing) };
    }
    // A released pending claim was given up by its holder; it takes no further steps.
    const expectedMatches =
      existing.releasedAt === undefined &&
      existing.mutationFence === mutationFence &&
      existing.resourceId === expectedResourceId &&
      workflowSnapshotHandoffSnapshotsEqual(existing.snapshot, expectedSnapshot);
    if (!expectedMatches) return { status: 'conflict', record: this.copyWorkflowSnapshotHandoff(existing) };
    const sameReplacement =
      existing.resourceId === resourceId &&
      workflowSnapshotHandoffSnapshotsEqual(existing.snapshot, materializedSnapshot);
    if (sameReplacement) return { status: 'existing', record: this.copyWorkflowSnapshotHandoff(existing) };
    const updated: WorkflowSnapshotHandoffRecord = {
      ...existing,
      ...(resourceId === undefined ? { resourceId: undefined } : { resourceId }),
      snapshot: materializedSnapshot,
      updatedAt: Date.now(),
    };
    this.db.workflowSnapshotHandoffs.set(key, updated);
    return { status: 'transitioned', record: this.copyWorkflowSnapshotHandoff(updated) };
  }

  async completeWorkflowSnapshotHandoff(
    input: CompleteWorkflowSnapshotHandoffInput,
  ): Promise<CompleteWorkflowSnapshotHandoffResult> {
    // `input.snapshot` is read only after the expectation is fully
    // materialized so its getter cannot rewrite the expected state mid-capture.
    const {
      workflowName,
      runId,
      mutationFence,
      resourceId,
      expectedResourceId,
      expectedSnapshot: rawExpectedSnapshot,
    } = input;
    validateWorkflowSnapshotHandoffFence(mutationFence);
    validateWorkflowSnapshotHandoffIdentity(workflowName, runId, resourceId, expectedResourceId);
    const expectedSnapshot = materializeWorkflowSnapshotHandoffSnapshot(rawExpectedSnapshot);
    const materializedSnapshot = materializeWorkflowSnapshotHandoffSnapshot(input.snapshot);
    const key = this.getWorkflowKey(workflowName, runId);
    const existing = this.db.workflowSnapshotHandoffs.get(key);
    if (!existing) return { status: 'missing' };
    if (existing.status === 'completed') {
      return existing.mutationFence === mutationFence
        ? { status: 'already_completed', record: this.copyWorkflowSnapshotHandoff(existing) }
        : { status: 'conflict', record: this.copyWorkflowSnapshotHandoff(existing) };
    }
    // A released pending claim was given up by its holder; it takes no further steps.
    const expectedMatches =
      existing.releasedAt === undefined &&
      existing.mutationFence === mutationFence &&
      existing.resourceId === expectedResourceId &&
      workflowSnapshotHandoffSnapshotsEqual(existing.snapshot, expectedSnapshot);
    if (!expectedMatches) return { status: 'conflict', record: this.copyWorkflowSnapshotHandoff(existing) };
    const now = Date.now();
    const completed: WorkflowSnapshotHandoffRecord = {
      ...existing,
      status: 'completed',
      ...(resourceId === undefined ? { resourceId: undefined } : { resourceId }),
      snapshot: materializedSnapshot,
      updatedAt: now,
      completedAt: now,
    };
    this.db.workflowSnapshotHandoffs.set(key, completed);
    return { status: 'completed', record: this.copyWorkflowSnapshotHandoff(completed) };
  }

  async releaseWorkflowSnapshotHandoff(
    input: ReleaseWorkflowSnapshotHandoffInput,
  ): Promise<ReleaseWorkflowSnapshotHandoffResult> {
    const { workflowName, runId, expectedClaimGeneration, mutationFence, deleteRun } = input;
    validateWorkflowSnapshotHandoffClaimGeneration(expectedClaimGeneration);
    if (mutationFence !== undefined) validateWorkflowSnapshotHandoffFence(mutationFence);
    validateWorkflowSnapshotHandoffIdentity(workflowName, runId);
    const key = this.getWorkflowKey(workflowName, runId);
    const existing = this.db.workflowSnapshotHandoffs.get(key);
    if (!existing) return { status: 'missing' };
    if (!isWorkflowSnapshotHandoffReleasable(existing, expectedClaimGeneration, mutationFence)) {
      return { status: 'conflict', record: this.copyWorkflowSnapshotHandoff(existing) };
    }
    let record = existing;
    let status: 'released' | 'already_released' = 'already_released';
    if (existing.releasedAt === undefined) {
      const now = Date.now();
      record = { ...existing, updatedAt: Math.max(existing.updatedAt, now), releasedAt: now };
      this.db.workflowSnapshotHandoffs.set(key, record);
      status = 'released';
    }
    // Only the call that releases the claim deletes the run: a retried release
    // may arrive after native writes the release allowed, which must survive.
    let runDeleted = false;
    if (deleteRun === true && status === 'released' && this.deleteWorkflowRunRecord(workflowName, runId)) {
      // Keep the tombstone revision, as deleteWorkflowRunById does.
      this.bumpParentRevision(key);
      runDeleted = true;
    }
    return { status, record: this.copyWorkflowSnapshotHandoff(record), runDeleted };
  }

  async listWorkflowSnapshotHandoffs(
    input: ListWorkflowSnapshotHandoffsInput = {},
  ): Promise<ListWorkflowSnapshotHandoffsResult> {
    const limit = validateWorkflowSnapshotHandoffLimit(input.limit);
    const after = input.after;
    const records = [...this.db.workflowSnapshotHandoffs.values()]
      .filter(
        record =>
          record.releasedAt === undefined &&
          (input.workflowName === undefined || record.workflowName === input.workflowName) &&
          (input.status === undefined || record.status === input.status),
      )
      .sort(compareWorkflowSnapshotHandoffCursors)
      .filter(record => !after || compareWorkflowSnapshotHandoffCursors(record, after) > 0);
    const page = records.slice(0, limit);
    const hasMore = records.length > limit;
    const last = page.at(-1);
    return {
      records: page.map(record => this.copyWorkflowSnapshotHandoff(record)),
      hasMore,
      ...(hasMore && last
        ? { nextCursor: { updatedAt: last.updatedAt, workflowName: last.workflowName, runId: last.runId } }
        : {}),
    };
  }

  async deleteWorkflowRunClosure(input: DeleteWorkflowRunClosureInput): Promise<DeleteWorkflowRunClosureResult> {
    const { workflowName, runId, expectedResourceId, retainHandoffFence } = input;
    validateWorkflowRunClosureIdentity(workflowName, runId, expectedResourceId);
    if (retainHandoffFence !== undefined) validateWorkflowSnapshotHandoffFence(retainHandoffFence);
    const key = this.getWorkflowKey(workflowName, runId);
    const belongsToRun = (record: { workflowName: string; runId: string }) =>
      record.workflowName === workflowName && record.runId === runId;
    // Reading the stored snapshot's status can invoke a caller getter that
    // reenters these maps. Read it first and restart if the run changed; from
    // the captures below to the last delete no caller code runs, so no other
    // call interleaves between the checks and the deletes.
    let run: StorageWorkflowRun | undefined;
    let runStatus: unknown;
    for (let attempt = 1; ; attempt++) {
      run = this.db.workflows.get(key);
      const snapshot = run ? (typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot) : undefined;
      runStatus = snapshot?.status;
      if (this.db.workflows.get(key) === run) break;
      throwIfWorkflowReentrantAttemptsExhausted(attempt);
    }
    const handoff = this.db.workflowSnapshotHandoffs.get(key);
    const journal = this.db.workflowTerminalizations.get(key);
    const terminalSnapshot = this.db.workflowTerminalSnapshots.get(key);
    const effectKeys = [...this.db.workflowTerminalEffects]
      .filter(([, effect]) => belongsToRun(effect))
      .map(([k]) => k);
    const receiptKeys = [...this.db.workflowTerminalDestinationReceipts]
      .filter(([, receipt]) => belongsToRun(receipt))
      .map(([k]) => k);
    const planKeys = [...this.db.workflowTerminalContinuationPlans]
      .filter(([, plan]) => belongsToRun(plan))
      .map(([k]) => k);
    const hasAncestry = this.db.workflowTerminalRecoveryAncestries.has(key);
    const terminalRows =
      (journal ? 1 : 0) +
      (terminalSnapshot ? 1 : 0) +
      (hasAncestry ? 1 : 0) +
      effectKeys.length +
      receiptKeys.length +
      planKeys.length;
    if (!run && !handoff && terminalRows === 0) return { status: 'missing' };

    const owners = [run, handoff, terminalSnapshot].filter(row => row !== undefined);
    if (owners.length === 0 || owners.some(row => row.resourceId !== expectedResourceId)) {
      return { status: 'resource_mismatch' };
    }
    if (handoff && handoff.status === 'pending' && handoff.releasedAt === undefined) return { status: 'fenced' };
    if (run && !isSettledWorkflowRunStatus(runStatus)) return { status: 'active' };
    if (
      journal &&
      journal.phase !== 'complete' &&
      journal.ownerId !== undefined &&
      (journal.leaseExpiresAt ?? 0) > Date.now()
    ) {
      return { status: 'active' };
    }
    // A nested child that has not completed its terminal journal still needs
    // this run's parent state; erase children first.
    if (this.hasPendingTerminalDependents(workflowName, runId)) return { status: 'active' };

    // A completed, unreleased handoff under the caller's retain fence stays as
    // the run's absence fence, with a content-free snapshot.
    const retained =
      handoff !== undefined &&
      retainHandoffFence !== undefined &&
      handoff.status === 'completed' &&
      handoff.releasedAt === undefined &&
      handoff.mutationFence === retainHandoffFence
        ? handoff
        : undefined;
    const neutralize = retained !== undefined && !isEmptyWorkflowSnapshot(retained.snapshot, runId);
    // Nothing left to erase only once the kept revision carries no terminal
    // latch either; otherwise the cleanup below still clears it.
    const latchedRevision = this.db.workflowTerminalParentRevisions.get(key);
    const latched =
      latchedRevision !== undefined &&
      (latchedRevision.terminalStatus !== null || latchedRevision.erasureCancelled === true);
    if (retained && !run && terminalRows === 0 && !neutralize && !latched) {
      return { status: 'missing', retainedFence: true };
    }

    // Leaves first and the journal last, as completed-journal cleanup does.
    for (const planKey of planKeys) this.db.workflowTerminalContinuationPlans.delete(planKey);
    for (const receiptKey of receiptKeys) this.db.workflowTerminalDestinationReceipts.delete(receiptKey);
    for (const effectKey of effectKeys) this.db.workflowTerminalEffects.delete(effectKey);
    this.db.workflowTerminalSnapshots.delete(key);
    this.db.workflowTerminalRecoveryAncestries.delete(key);
    this.db.workflowTerminalizations.delete(key);
    if (retained) {
      if (neutralize) {
        this.db.workflowSnapshotHandoffs.set(key, {
          ...retained,
          snapshot: createEmptyWorkflowSnapshot(runId),
          updatedAt: Date.now(),
        });
      }
    } else {
      this.db.workflowSnapshotHandoffs.delete(key);
    }
    const snapshotDeleted = this.db.workflows.delete(key);
    if (handoff && !retained) {
      // Keep the erased claim history's high-water mark on the kept revision.
      const revision = this.db.workflowTerminalParentRevisions.get(key) ?? {
        generation: 1,
        terminalStatus: null,
      };
      this.db.workflowTerminalParentRevisions.set(key, {
        ...revision,
        handoffClaimGenerationHwm: Math.max(revision.handoffClaimGenerationHwm ?? 0, handoff.claimGeneration),
      });
    }
    // Keep the parent revision as the content-free run-id reuse fence and
    // bump it, as deleteWorkflowRunById does, so a recreated run cannot make
    // an older parent context current again.
    if (snapshotDeleted) this.bumpParentRevision(key);
    // The erased lifetime's terminal latch must not carry over: a reused run
    // id starts running again. The generation still moves forward.
    const kept = this.db.workflowTerminalParentRevisions.get(key);
    if (kept && (kept.terminalStatus !== null || kept.erasureCancelled)) {
      const { erasureCancelled: _erasureCancelled, ...unlatched } = kept;
      this.db.workflowTerminalParentRevisions.set(key, {
        ...unlatched,
        generation: snapshotDeleted ? kept.generation : kept.generation + 1,
        terminalStatus: null,
      });
    }
    return {
      status: 'deleted',
      removed: { snapshot: snapshotDeleted, handoff: handoff !== undefined && !retained, terminalRows },
      ...(retained ? { retainedFence: true } : {}),
    };
  }

  async cancelWorkflowRunForErasure(
    input: CancelWorkflowRunForErasureInput,
  ): Promise<CancelWorkflowRunForErasureResult> {
    const { workflowName, runId, expectedResourceId } = input;
    validateWorkflowRunClosureIdentity(workflowName, runId, expectedResourceId);
    const key = this.getWorkflowKey(workflowName, runId);
    // As in deleteWorkflowRunClosure: read the stored status first and restart
    // if a reentrant getter changed the run. From the captures below to the
    // write no caller code runs, so no other call interleaves.
    let run: StorageWorkflowRun | undefined;
    let runStatus: unknown;
    let canonical: WorkflowRunState | undefined;
    for (let attempt = 1; ; attempt++) {
      run = this.db.workflows.get(key);
      const snapshot = run ? (typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot) : undefined;
      // Read the status from plain data made on a detached copy: an accessor
      // then runs once on the copy, never on the stored row, so a refusal
      // leaves the run unchanged and a selected run keeps the checked value.
      canonical = snapshot && typeof snapshot === 'object' ? plainErasureSnapshot(snapshot) : undefined;
      runStatus = canonical?.status;
      if (this.db.workflows.get(key) === run) break;
      throwIfWorkflowReentrantAttemptsExhausted(attempt);
    }
    if (!run) return { status: 'missing' };
    const handoff = this.db.workflowSnapshotHandoffs.get(key);
    const terminalSnapshot = this.db.workflowTerminalSnapshots.get(key);
    const owners = [run, handoff, terminalSnapshot].filter(row => row !== undefined);
    if (owners.some(row => row.resourceId !== expectedResourceId)) return { status: 'resource_mismatch' };
    // The fence persistWorkflowSnapshot enforces: any unreleased handoff.
    if (handoff && handoff.releasedAt === undefined) return { status: 'fenced' };
    if (this.db.workflowTerminalizations.has(key)) return { status: 'journaled' };
    if (this.hasPendingTerminalDependents(workflowName, runId)) return { status: 'active' };
    if (isSettledWorkflowRunStatus(runStatus)) {
      // Erasure also selects already-settled runs. Keep their payload, but
      // arm the late-write fence the PostgreSQL latch enforces, so a queued
      // write cannot reopen them before closure deletion: the revision exists
      // and is latched to the checked status before it is marked.
      if (!isTerminalParentStatus(runStatus)) return { status: 'settled' };
      const existing = this.db.workflowTerminalParentRevisions.get(key);
      // A latch that disagrees with the settled status, with no journal and
      // no pending child left: an ordinary write reopened the run and it
      // settled again differently (this store allows that, PostgreSQL does
      // not). The checked status is the run's settlement, so the latch moves.
      const generation =
        existing === undefined ? 1 : existing.generation + (existing.terminalStatus === runStatus ? 0 : 1);
      if (!Number.isSafeInteger(generation)) throw new TypeError('Workflow parent revision exhausted');
      // Pin the checked status as data on the stored snapshot, so the closure
      // delete reads the settled status this answer latches. Nothing else in
      // the stored snapshot changes (its fields, accessors and shared
      // references stay as an ordinary persist left them); only a snapshot
      // whose status cannot be redefined is replaced by the checked copy. The
      // row wrapper is replaced either way, so a write that read the row
      // before this selection restarts and meets the fence.
      let selectedSnapshot = run.snapshot;
      if (selectedSnapshot !== null && typeof selectedSnapshot === 'object') {
        try {
          Object.defineProperty(selectedSnapshot, 'status', {
            value: runStatus,
            writable: true,
            enumerable: true,
            configurable: true,
          });
        } catch {
          if (canonical) selectedSnapshot = canonical;
        }
      }
      this.setWorkflowRunRecord(workflowName, runId, { ...run, snapshot: selectedSnapshot });
      this.db.workflowTerminalParentRevisions.set(key, {
        ...existing,
        generation,
        terminalStatus: runStatus,
        erasureCancelled: true,
      });
      return { status: 'settled' };
    }
    // A latched terminal status with an unsettled snapshot, no journal and no
    // pending dependent: in this store an ordinary write reopened the run
    // after it settled (the latch outlives such a write here, unlike in the
    // PostgreSQL store, which refuses the reopen). Nothing is left to settle
    // it, so it is cancelled like any other unsettled run, and the latch moves
    // to `canceled`.
    this.setWorkflowRunRecord(workflowName, runId, {
      ...run,
      snapshot: { ...createEmptyWorkflowSnapshot(runId), status: 'canceled' },
      updatedAt: new Date(),
    });
    this.bumpParentRevision(key);
    const latched = this.db.workflowTerminalParentRevisions.get(key);
    if (latched) {
      this.db.workflowTerminalParentRevisions.set(key, {
        ...latched,
        terminalStatus: 'canceled',
        erasureCancelled: true,
      });
    }
    return { status: 'cancelled' };
  }

  async listWorkflowRunClosuresByResource(
    input: ListWorkflowRunClosuresByResourceInput,
  ): Promise<ListWorkflowRunClosuresByResourceResult> {
    const { resourceId, after, limit } = captureWorkflowRunClosureListInput(input);
    const entries = new Map<string, WorkflowRunClosureEntry>();
    const entryFor = (workflowName: string, runId: string): WorkflowRunClosureEntry => {
      const key = this.getWorkflowKey(workflowName, runId);
      let entry = entries.get(key);
      if (!entry) {
        entry = { workflowName, runId, snapshot: false, terminalSnapshot: false };
        entries.set(key, entry);
      }
      return entry;
    };
    for (const run of this.db.workflows.values()) {
      if (run.resourceId === resourceId) entryFor(run.workflow_name, run.run_id).snapshot = true;
    }
    for (const record of this.db.workflowTerminalSnapshots.values()) {
      if (record.resourceId === resourceId) entryFor(record.workflowName, record.runId).terminalSnapshot = true;
    }
    for (const record of this.db.workflowSnapshotHandoffs.values()) {
      if (record.resourceId === resourceId) {
        entryFor(record.workflowName, record.runId).handoff = {
          status: record.status,
          released: record.releasedAt !== undefined,
        };
      }
    }
    const ordered = [...entries.values()]
      .sort(compareWorkflowRunClosureCursors)
      .filter(entry => !after || compareWorkflowRunClosureCursors(entry, after) > 0);
    const closures = ordered.slice(0, limit);
    const hasMore = ordered.length > limit;
    const last = closures.at(-1);
    return {
      status: 'listed',
      closures,
      hasMore,
      ...(hasMore && last ? { nextCursor: { workflowName: last.workflowName, runId: last.runId } } : {}),
    };
  }

  async listWorkflowRunsByThreadForErasure(
    input: ListWorkflowRunsByThreadForErasureInput,
  ): Promise<ListWorkflowRunsByThreadForErasureResult> {
    const { resourceId, threadId, after, limit, includeUnattributed } = captureWorkflowRunThreadErasureListInput(input);
    type Candidate = {
      workflowName: string;
      runId: string;
      rows: WorkflowRunThreadErasureRows;
      matched: boolean;
      anyThread: boolean;
      canonical?: { snapshot: unknown; createdAt: Date; updatedAt: Date };
    };
    const candidates = new Map<string, Candidate>();
    const candidateFor = (workflowName: string, runId: string): Candidate | undefined => {
      if (after && compareWorkflowRunClosureCursors({ workflowName, runId }, after) <= 0) return undefined;
      const key = this.getWorkflowKey(workflowName, runId);
      let candidate = candidates.get(key);
      if (!candidate) {
        candidate = {
          workflowName,
          runId,
          rows: { snapshot: 'absent', handoff: 'absent', terminalSnapshot: 'absent' },
          matched: false,
          anyThread: false,
        };
        candidates.set(key, candidate);
      }
      return candidate;
    };
    const note = (
      candidate: Candidate,
      row: keyof WorkflowRunThreadErasureRows,
      attribution: WorkflowThreadErasureRowClass,
    ) => {
      candidate.rows[row] = attribution;
      if (attribution === 'thread' || attribution === 'mixed') candidate.matched = true;
      if (attribution !== 'unattributed') candidate.anyThread = true;
    };
    // Every row that can hold a copy of the run's data is read, each as a
    // detached copy (as a database would read it back), so a live object
    // graph is never walked in place.
    for (const run of this.db.workflows.values()) {
      if (run.resourceId !== resourceId) continue;
      const candidate = candidateFor(run.workflow_name, run.run_id);
      if (!candidate) continue;
      const snapshot: unknown = cloneRunData(
        typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot,
      );
      candidate.canonical = { snapshot, createdAt: new Date(run.createdAt), updatedAt: new Date(run.updatedAt) };
      note(candidate, 'snapshot', classifyWorkflowSnapshotThreadErasure(snapshot, threadId, run.workflow_name));
    }
    for (const record of this.db.workflowSnapshotHandoffs.values()) {
      if (record.resourceId !== resourceId) continue;
      const candidate = candidateFor(record.workflowName, record.runId);
      if (!candidate) continue;
      note(
        candidate,
        'handoff',
        classifyWorkflowSnapshotThreadErasure(cloneRunData(record.snapshot), threadId, record.workflowName),
      );
    }
    for (const record of this.db.workflowTerminalSnapshots.values()) {
      if (record.resourceId !== resourceId) continue;
      const candidate = candidateFor(record.workflowName, record.runId);
      if (!candidate) continue;
      note(
        candidate,
        'terminalSnapshot',
        classifyWorkflowTerminalEnvelopeThreadErasure(cloneRunData(record.envelope), threadId),
      );
    }
    // The resource's canonical snapshots by run id, for `sharesRunIdWith`.
    const workflowNamesByRunId = new Map<string, string[]>();
    for (const run of this.db.workflows.values()) {
      if (run.resourceId !== resourceId) continue;
      const names = workflowNamesByRunId.get(run.run_id) ?? [];
      names.push(run.workflow_name);
      workflowNamesByRunId.set(run.run_id, names);
    }
    const loopInfo = (workflowName: string, runId: string) => ({
      loopInternal: WORKFLOW_SNAPSHOT_THREAD_ERASURE_LOOP_WORKFLOWS.includes(workflowName),
      sharesRunIdWith: workflowRunThreadErasureSharedRunIds(workflowName, workflowNamesByRunId.get(runId) ?? []),
    });
    const matches: WorkflowRunThreadErasureEntry[] = [];
    for (const candidate of candidates.values()) {
      const { workflowName, runId, rows } = candidate;
      if (candidate.matched) {
        matches.push({ workflowName, runId, attribution: 'thread', rows, ...loopInfo(workflowName, runId) });
      } else if (includeUnattributed && !candidate.anyThread && candidate.canonical) {
        const { snapshot, createdAt, updatedAt } = candidate.canonical;
        const statusField =
          snapshot !== null && typeof snapshot === 'object'
            ? Object.getOwnPropertyDescriptor(snapshot, 'status')
            : undefined;
        const status = statusField && 'value' in statusField ? statusField.value : undefined;
        matches.push({
          workflowName,
          runId,
          attribution: 'unattributed',
          rows,
          ...loopInfo(workflowName, runId),
          ...(typeof status === 'string' ? { status } : {}),
          createdAt,
          updatedAt,
          contentFree:
            rows.handoff === 'absent' &&
            rows.terminalSnapshot === 'absent' &&
            isWorkflowSnapshotThreadErasureContentFree(snapshot),
        });
      }
    }
    matches.sort(compareWorkflowRunClosureCursors);
    const runs = matches.slice(0, limit);
    const hasMore = matches.length > limit;
    const last = runs.at(-1);
    return {
      status: 'listed',
      runs,
      hasMore,
      ...(hasMore && last ? { nextCursor: { workflowName: last.workflowName, runId: last.runId } } : {}),
    };
  }

  supportsRunJournal(): boolean {
    return true;
  }

  supportsAppendHeaderPatch(): boolean {
    return true;
  }

  supportsGuardedSnapshotWrites(): boolean {
    return true;
  }

  supportsExecutionGenerationSnapshotWrites(): boolean {
    return true;
  }

  async dangerouslyClearAll(): Promise<void> {
    this.db.workflows.clear();
    this.db.workflowTerminalizations.clear();
    this.db.workflowTerminalEffects.clear();
    this.db.workflowTerminalSnapshots.clear();
    this.db.workflowTerminalRecoveryAncestries.clear();
    this.db.workflowTerminalDestinationReceipts.clear();
    this.db.workflowTerminalContinuationPlans.clear();
    this.db.workflowTerminalParentRevisions.clear();
    this.db.workflowSnapshotHandoffs.clear();
    this.db.workflowRunHeaders.clear();
    this.db.workflowRunEntries.clear();
    this.db.runOwners.clear();
  }

  private getWorkflowKey(workflowName: string, runId: string): string {
    // A delimiter-joined key aliases distinct identities such as
    // (`a-b`, `c`) and (`a`, `b-c`). Preserve the tuple boundary instead.
    return JSON.stringify([workflowName, runId]);
  }

  async bindWorkflowNestedRunOwnership(
    input: BindWorkflowNestedRunOwnershipInput,
  ): Promise<BindWorkflowNestedRunOwnershipResult> {
    const operation = {
      workflowName: input.workflowName,
      runId: input.runId,
      stepId: input.stepId,
      nestedRunId: input.nestedRunId,
      forEachIndex: input.forEachIndex,
      result: input.result,
      requestContext: input.requestContext,
    };
    validateWorkflowNestedRunOwnershipInput(operation);
    const key = this.getWorkflowKey(operation.workflowName, operation.runId);
    for (let attempt = 1; ; attempt++) {
      this.assertFence(undefined, operation.runId, 'bindWorkflowNestedRunOwnership');
      const run = this.db.workflows.get(key);
      this.assertWorkflowSnapshotHandoffAvailable(operation.workflowName, operation.runId);
      if (!run?.snapshot) return { status: 'missing_run' };
      // Cloning the stored snapshot can invoke caller toJSON/getters that
      // reenter these maps. Re-read the source row before writing and restart
      // if a reentrant write changed it mid-computation.
      // A run selected for erasure admits no new nested child: the closure
      // delete could not see a transient child bound now.
      if (this.db.workflowTerminalParentRevisions.get(key)?.erasureCancelled) return { status: 'missing_run' };
      const snapshot = cloneRunData(typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot);
      const ownership = bindWorkflowNestedRunOwnershipRecord(snapshot, operation);
      if (ownership.status === 'ownership_conflict') return ownership;
      // Every copy is made before the checks below: cloning can run caller
      // code that reenters the store, even to select this run for erasure.
      const storedSnapshot = ownership.status === 'bound' ? cloneRunData(ownership.snapshot) : undefined;
      const stepResults = cloneRunData((storedSnapshot ?? ownership.snapshot).context);
      if (this.db.workflows.get(key) !== run) {
        throwIfWorkflowReentrantAttemptsExhausted(attempt);
        continue;
      }
      // Both results, `already_bound` included, are rechecked against the
      // erasure and execution fences: a takeover or erasure landed while
      // cloning refuses the bind before mutating the parent row.
      if (this.db.workflowTerminalParentRevisions.get(key)?.erasureCancelled) return { status: 'missing_run' };
      this.assertFence(undefined, operation.runId, 'bindWorkflowNestedRunOwnership');
      if (!storedSnapshot) return { status: 'already_bound', stepResults };
      this.setWorkflowRunRecord(operation.workflowName, operation.runId, {
        ...run,
        snapshot: storedSnapshot,
        updatedAt: new Date(),
      });
      this.bumpParentRevision(key);
      return { status: 'bound', stepResults };
    }
  }

  async admitWorkflowNestedRun(input: AdmitWorkflowNestedRunInput): Promise<AdmitWorkflowNestedRunResult> {
    const capturedInput = captureWorkflowNestedRunAdmissionInput(input);
    const requestedInitialChildSnapshot = capturedInput.initialChildSnapshot;
    const expectedChildGraphFingerprint = capturedInput.expectedChildGraphFingerprint;
    const initialChildSnapshot = validateWorkflowNestedRunInitialSnapshot(
      requestedInitialChildSnapshot,
      capturedInput.nestedRunId,
      expectedChildGraphFingerprint,
    );
    const operation = {
      workflowName: capturedInput.workflowName,
      runId: capturedInput.runId,
      stepId: capturedInput.stepId,
      nestedWorkflowName: capturedInput.nestedWorkflowName,
      nestedRunId: capturedInput.nestedRunId,
      forEachIndex: capturedInput.forEachIndex,
      result: capturedInput.result,
      requestContext: capturedInput.requestContext,
      recoveryAncestry: capturedInput.recoveryAncestry,
    };
    validateWorkflowNestedRunOwnershipInput(operation);
    validateWorkflowTerminalizationIdentity(operation.nestedWorkflowName, 'nestedWorkflowName', 512);

    const parentKey = this.getWorkflowKey(operation.workflowName, operation.runId);
    const childKey = this.getWorkflowKey(operation.nestedWorkflowName, operation.nestedRunId);
    // Cloning stored snapshots and running the record helpers can invoke
    // caller toJSON/getters that reenter these maps. The loop re-reads the
    // source rows and restarts whenever a reentrant write changed either one
    // mid-computation so ownership binding never overwrites a newer record.
    for (let attempt = 1; ; attempt++) {
      this.assertFence(undefined, operation.runId, 'admitWorkflowNestedRun');
      this.assertFence(undefined, operation.nestedRunId, 'admitWorkflowNestedRun');
      this.assertWorkflowSnapshotHandoffAvailable(operation.workflowName, operation.runId);
      const run = this.db.workflows.get(parentKey);
      if (!run?.snapshot) return { status: 'missing_run' };
      const parentRevision = this.db.workflowTerminalParentRevisions.get(parentKey);
      if (parentRevision?.terminalStatus) return { status: 'parent_terminal' };
      const snapshot = cloneRunData(typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot);
      try {
        validateWorkflowRunSnapshotShape(snapshot, operation.runId, 'Nested workflow parent snapshot');
      } catch {
        return { status: 'parent_snapshot_conflict' };
      }
      if (isTerminalParentStatus(snapshot.status)) {
        this.latchParentTerminalStatus(parentKey, snapshot.status);
        return { status: 'parent_terminal' };
      }
      const recovery = createWorkflowTerminalRecoveryAncestryRecord(
        operation.nestedWorkflowName,
        operation.nestedRunId,
        operation.recoveryAncestry,
        Date.now(),
      );
      const immediate = recovery.ancestry[0];
      const expectedSource =
        immediate &&
        immediate.parentWorkflowName === operation.workflowName &&
        immediate.parentRunId === operation.runId &&
        immediate.source.stepId === operation.stepId &&
        (operation.forEachIndex === undefined
          ? immediate.source.kind === 'step'
          : immediate.source.kind === 'foreach-iteration' &&
            immediate.source.iterationIndex === operation.forEachIndex);
      if (!expectedSource) return { status: 'ancestry_conflict' };
      validateWorkflowTerminalRecoveryParentFrameGraphBinding(immediate, snapshot.serializedStepGraph);

      const parentRecovery = this.db.workflowTerminalRecoveryAncestries.get(parentKey);
      const expectedTailHash = createWorkflowTerminalRecoveryAncestryRecord(
        operation.workflowName,
        operation.runId,
        recovery.ancestry.slice(1),
        recovery.createdAt,
      ).ancestryHash;
      const retainedTailHash = createWorkflowTerminalRecoveryAncestryRecord(
        operation.workflowName,
        operation.runId,
        parentRecovery?.ancestry ?? [],
        recovery.createdAt,
      ).ancestryHash;
      if (expectedTailHash !== retainedTailHash) return { status: 'ancestry_conflict' };

      this.assertWorkflowSnapshotHandoffAvailable(operation.nestedWorkflowName, operation.nestedRunId);
      const childRevision = this.db.workflowTerminalParentRevisions.get(childKey);
      if (childRevision?.terminalStatus) return { status: 'child_terminal' };
      const existingChild = this.db.workflows.get(childKey);
      let existingChildSnapshot: WorkflowRunState | undefined;
      if (existingChild?.snapshot) {
        try {
          existingChildSnapshot = cloneRunData(
            typeof existingChild.snapshot === 'string' ? JSON.parse(existingChild.snapshot) : existingChild.snapshot,
          );
        } catch {
          return { status: 'child_snapshot_conflict' };
        }
        const inspection = inspectWorkflowNestedRunRetainedSnapshot(
          existingChildSnapshot,
          operation.nestedRunId,
          expectedChildGraphFingerprint,
        );
        if (inspection.status === 'conflict') return { status: 'child_snapshot_conflict' };
        if (inspection.status === 'terminal') {
          this.latchParentTerminalStatus(childKey, inspection.terminalStatus);
          return { status: 'child_terminal' };
        }
      }
      const ensureInitialChildSnapshot = (): 'initialized' | 'retained' | 'not_requested' | 'stale' => {
        if (!initialChildSnapshot) return 'not_requested';
        if (existingChildSnapshot) return 'retained';
        const timestamp = new Date(recovery.createdAt);
        const storedChildSnapshot = cloneRunData(initialChildSnapshot.snapshot);
        if (this.db.workflows.get(childKey) !== existingChild) return 'stale';
        this.setWorkflowRunRecord(operation.nestedWorkflowName, operation.nestedRunId, {
          workflow_name: operation.nestedWorkflowName,
          run_id: operation.nestedRunId,
          resourceId: initialChildSnapshot.resourceId ?? existingChild?.resourceId,
          snapshot: storedChildSnapshot,
          createdAt: existingChild?.createdAt ?? timestamp,
          updatedAt: timestamp,
        });
        this.bumpParentRevision(childKey);
        return 'initialized';
      };
      const existingRecovery = this.db.workflowTerminalRecoveryAncestries.get(childKey);
      if (existingRecovery) {
        validateWorkflowTerminalRecoveryAncestryRecord(existingRecovery, {
          workflowName: operation.nestedWorkflowName,
          runId: operation.nestedRunId,
          now: Date.now(),
        });
        if (!sameWorkflowTerminalRecoveryAncestry(existingRecovery, recovery)) {
          return { status: 'ancestry_conflict' };
        }
      }
      const ownership = bindWorkflowNestedRunOwnershipRecord(snapshot, operation);
      if (ownership.status === 'ownership_conflict') return ownership;
      if (ownership.status === 'bound' && existingRecovery) {
        return { status: 'ancestry_conflict' };
      }
      if (ownership.status === 'already_bound' && existingRecovery) {
        // The record helpers and clones above ran caller code; re-read both
        // source rows before initializing the child so a reentrant write
        // cannot make this branch act on stale ownership.
        if (this.db.workflows.get(parentKey) !== run || this.db.workflows.get(childKey) !== existingChild) {
          throwIfWorkflowReentrantAttemptsExhausted(attempt);
          continue;
        }
        // Row identity alone cannot see a handoff claim or execution takeover —
        // both live in separate maps. Re-assert both adjacent to initializing
        // the child so a takeover or handoff landed mid-admission cannot write.
        this.assertFence(undefined, operation.runId, 'admitWorkflowNestedRun');
        this.assertFence(undefined, operation.nestedRunId, 'admitWorkflowNestedRun');
        this.assertWorkflowSnapshotHandoffAvailable(operation.workflowName, operation.runId);
        this.assertWorkflowSnapshotHandoffAvailable(operation.nestedWorkflowName, operation.nestedRunId);
        const childSnapshotState = ensureInitialChildSnapshot();
        if (childSnapshotState === 'stale') {
          throwIfWorkflowReentrantAttemptsExhausted(attempt);
          continue;
        }
        return {
          status: 'already_admitted',
          stepResults: cloneRunData(ownership.snapshot.context),
          recovery: copyWorkflowTerminalRecoveryAncestryRecord(existingRecovery),
          childSnapshotState,
        };
      }
      // A transient nested run can become durable only when it suspends. Its
      // parent owner was bound at initial dispatch, while the child snapshot and
      // recovery ancestry did not exist yet. Promote that matching owner once a
      // retained (or atomically initialized) child snapshot proves the run; do
      // not treat the expected transient -> durable transition as an ancestry
      // conflict.
      if (ownership.status === 'already_bound' && !existingChildSnapshot && !initialChildSnapshot) {
        return { status: 'ancestry_conflict' };
      }
      const storedSnapshot = cloneRunData(ownership.snapshot);
      const storedRecovery = copyWorkflowTerminalRecoveryAncestryRecord(recovery);
      if (this.db.workflows.get(parentKey) !== run || this.db.workflows.get(childKey) !== existingChild) {
        throwIfWorkflowReentrantAttemptsExhausted(attempt);
        continue;
      }
      // Fence both runs against execution takeover and snapshot handoff adjacent
      // to the first mutation: a takeover or handoff claimed while cloning must
      // not leave parent ownership, child ancestry, or initial child snapshot written.
      this.assertFence(undefined, operation.runId, 'admitWorkflowNestedRun');
      this.assertFence(undefined, operation.nestedRunId, 'admitWorkflowNestedRun');
      this.assertWorkflowSnapshotHandoffAvailable(operation.workflowName, operation.runId);
      this.assertWorkflowSnapshotHandoffAvailable(operation.nestedWorkflowName, operation.nestedRunId);
      this.db.workflowTerminalRecoveryAncestries.set(childKey, storedRecovery);
      if (ownership.status === 'bound') {
        this.setWorkflowRunRecord(operation.workflowName, operation.runId, {
          ...run,
          snapshot: storedSnapshot,
          updatedAt: new Date(),
        });
        this.bumpParentRevision(parentKey);
      }
      const childSnapshotState = ensureInitialChildSnapshot();
      if (childSnapshotState === 'stale') {
        throwIfWorkflowReentrantAttemptsExhausted(attempt);
        continue;
      }
      return {
        status: 'admitted',
        stepResults: cloneRunData(storedSnapshot.context),
        recovery: copyWorkflowTerminalRecoveryAncestryRecord(storedRecovery),
        childSnapshotState,
      };
    }
  }

  /**
   * A storage v2 run's state, latest or as of `at`, with its `state-base` resolved recursively.
   * `{}` when the run isn't stored. Not cloned.
   */
  private stateOf(workflowName: string, runId: string, at?: StateVersion): Record<string, any> {
    const key = this.getWorkflowKey(workflowName, runId);
    if (!this.db.workflowRunHeaders.has(key)) return {};
    const entries = this.db.workflowRunEntries.get(key) ?? [];
    const ref = stateBaseOf(entries, at);
    const base = ref ? this.stateOf(ref.workflowName, ref.runId, ref) : undefined;
    return materializeState(entries, { at, base });
  }

  /**
   * Whether a run's state version is still stored: its draft entry, or for a stored version a
   * full state or state base at or below it (a checkpoint drops the old ones unless `stateShared`).
   * A version past the run's `lastSeq` isn't written yet, so a run can only build on state that
   * existed before it, and state bases can't form a loop.
   */
  private hasStateVersion(ref: StateRef): boolean {
    const key = this.getWorkflowKey(ref.workflowName, ref.runId);
    const header = this.db.workflowRunHeaders.get(key);
    if (!header || ref.seq > header.lastSeq) return false;
    return (this.db.workflowRunEntries.get(key) ?? []).some(entry =>
      ref.draft
        ? entry.kind === 'state-draft' && entry.seq === ref.seq
        : (entry.kind === 'state' || entry.kind === 'state-base') && entry.seq <= ref.seq,
    );
  }

  /**
   * Before a run is deleted, store the full state in place of every `state-base` entry built on it,
   * so the runs built on it keep reading the same state.
   */
  private detachStateChildren(workflowName: string, runId: string): void {
    for (const entries of this.db.workflowRunEntries.values()) {
      entries.forEach((entry, i) => {
        if (entry.kind !== 'state-base') return;
        if (entry.base.workflowName !== workflowName || entry.base.runId !== runId) return;
        const state = cloneRunData(this.stateOf(workflowName, runId, entry.base));
        entries[i] = { seq: entry.seq, kind: 'state', state };
      });
    }
  }

  /** A storage v2 run as a v1 row, with its state rebuilt from the entries. Not cloned. */
  private materializedRow(
    key: string,
  ): (StorageWorkflowRun & { snapshot: WorkflowRunState; storageVersion: 2 }) | null {
    const record = this.db.workflowRunHeaders.get(key);
    if (!record) return null;
    const entries = this.db.workflowRunEntries.get(key) ?? [];
    const ref = stateBaseOf(entries);
    const base = ref ? this.stateOf(ref.workflowName, ref.runId, ref) : undefined;
    return {
      workflow_name: record.workflow_name,
      run_id: record.run_id,
      resourceId: record.resourceId,
      snapshot: materializeWorkflowRun(record.header, entries, base),
      createdAt: record.createdAt,
      updatedAt: record.updatedAt,
      storageVersion: 2,
    };
  }

  /** v1 rows, then v2 rows, optionally narrowed before v2 state is rebuilt. */
  private allRows(
    include: (row: { workflow_name: string; run_id: string }) => boolean = () => true,
  ): Array<StorageWorkflowRun & { storageVersion?: 2 }> {
    const rows: Array<StorageWorkflowRun & { storageVersion?: 2 }> = Array.from(this.db.workflows.values()).filter(
      include,
    );
    for (const [key, record] of this.db.workflowRunHeaders) {
      if (include(record)) rows.push(this.materializedRow(key)!);
    }
    return rows;
  }

  // Every ownership operation and fenced write below checks and writes without
  // awaiting in between, which makes each one atomic on the single JS thread.

  supportsRunFencing(): boolean {
    return true;
  }

  private ownershipRecord(runId: string): RunOwnershipRecord | null {
    const owner = this.db.runOwners.get(runId);
    if (!owner) return null;
    return {
      runId,
      generation: owner.generation,
      ownerId: owner.ownerId,
      leaseExpiresAt: owner.leaseExpiresAt ? new Date(owner.leaseExpiresAt) : null,
      live: !!owner.leaseExpiresAt && owner.leaseExpiresAt.getTime() > Date.now(),
      updatedAt: new Date(owner.updatedAt),
    };
  }

  private assertFence(explicit: RunFence | undefined, runId: string, operation: string): void {
    const fence = resolveRunFence(this, explicit, runId);
    if (fence && !matchesRunFence(this.db.runOwners.get(fence.runId), fence)) {
      throw new RunFenceConflictError(fence, operation);
    }
  }

  async claimRunOwnership({
    runId,
    ownerId,
    leaseMs,
    force,
    expectedGeneration,
  }: ClaimRunOwnershipInput): Promise<ClaimRunOwnershipResult> {
    const current = this.ownershipRecord(runId);
    if (expectedGeneration !== undefined && (current?.generation ?? 0) !== expectedGeneration) {
      return { acquired: false, record: current };
    }
    if (current?.live && !force) {
      return { acquired: false, record: current };
    }
    const now = Date.now();
    this.db.runOwners.set(runId, {
      generation: current ? current.generation + 1 : Math.max(1, now),
      ownerId,
      leaseExpiresAt: new Date(now + leaseMs),
      updatedAt: new Date(now),
    });
    return { acquired: true, record: this.ownershipRecord(runId)! };
  }

  async renewRunOwnership({ leaseMs, ...fence }: RenewRunOwnershipInput): Promise<RenewRunOwnershipResult> {
    const owner = this.db.runOwners.get(fence.runId);
    if (!owner?.leaseExpiresAt || !matchesRunFence(owner, fence)) {
      return { renewed: false, record: this.ownershipRecord(fence.runId) };
    }
    const now = Date.now();
    owner.leaseExpiresAt = new Date(now + leaseMs);
    owner.updatedAt = new Date(now);
    return { renewed: true, record: this.ownershipRecord(fence.runId)! };
  }

  async releaseRunOwnership(fence: RunFence): Promise<boolean> {
    const owner = this.db.runOwners.get(fence.runId);
    if (!owner || !matchesRunFence(owner, fence)) return false;
    owner.leaseExpiresAt = null;
    owner.updatedAt = new Date();
    return true;
  }

  async getRunOwnership({ runId }: { runId: string }): Promise<RunOwnershipRecord | null> {
    return this.ownershipRecord(runId);
  }

  /** Reads every record in one pass, so the batch sees a single moment of the store. */
  async getRunOwnerships({ runIds }: { runIds: string[] }): Promise<Map<string, RunOwnershipRecord>> {
    const records = new Map<string, RunOwnershipRecord>();
    for (const runId of runIds) {
      const record = this.ownershipRecord(runId);
      if (record) {
        records.set(runId, record);
      }
    }

    return records;
  }

  /**
   * Merges one step's result into a v1 run's snapshot and returns the run's step results.
   * Moves the run's `updatedAt`.
   */
  async updateWorkflowResults({
    workflowName,
    runId,
    stepId,
    result,
    requestContext,
    executionGeneration,
    state,
    fence,
  }: {
    workflowName: string;
    runId: string;
    stepId: string;
    result: StepResult<any, any, any, any>;
    requestContext: Record<string, any>;
    executionGeneration?: string;
    state?: Record<string, any>;
    fence?: RunFence;
  }): Promise<UpdateWorkflowResultsResult> {
    this.assertFence(fence, runId, 'updateWorkflowResults');
    const key = this.getWorkflowKey(workflowName, runId);
    for (let attempt = 1; ; attempt++) {
      const run = this.db.workflows.get(key);
      this.assertWorkflowSnapshotHandoffAvailable(workflowName, runId);

      if (!run) {
        if (this.db.workflowRunHeaders.has(key)) {
          throw new Error(`updateWorkflowResults does not support storage v2 runs (run ${runId})`);
        }
        return {};
      }

      if (!run.snapshot) {
        const snapshot = createEmptyWorkflowSnapshot(run.run_id);
        this.setWorkflowRunRecord(workflowName, runId, {
          ...run,
          snapshot,
        });
        throwIfWorkflowReentrantAttemptsExhausted(attempt);
        continue;
      }

      // Merge into a clone, never the live stored object: merging can invoke
      // caller getters and a fence assert at write time must not leave the
      // stored snapshot partially mutated.
      const working = cloneRunData(
        typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot,
      ) as WorkflowRunState;

      if (!working || !working?.context) {
        throw new Error(`Snapshot not found for runId ${runId}`);
      }
      // Compare-and-set guards run before any merge: a delayed result write
      // from a deleted execution lifetime must not merge into the snapshot a
      // reopened lifetime installed under the same runId (PF-4385 tombstone
      // reopen). The stale sentinel — not the `{}` missing-record fallback —
      // tells the caller its execution lifetime ended so it stops rather than
      // advancing with an inline result. Mirrors the updateWorkflowState guard.
      if (
        !matchesExpectedWorkflowState(working, {
          expectedExecutionGeneration: executionGeneration,
        })
      ) {
        return STALE_EXECUTION_RESULT;
      }

      mergeWorkflowStepResult({ snapshot: working, stepId, result, requestContext, state });
      // Clone before the final source check so no caller code runs between
      // the check and the map write; restart if a reentrant write changed the
      // source row so the CAS merge never overwrites a newer record.
      const revision = this.db.workflowTerminalParentRevisions.get(key);
      // A run selected for erasure is checked and stored as plain data, so no
      // retained accessor runs between the check and the map write.
      const storedSnapshot = revision?.erasureCancelled ? plainErasureSnapshot(working) : cloneRunData(working);
      const returnedContext = revision?.erasureCancelled ? cloneRunData(storedSnapshot.context) : undefined;
      const snapshotStatus = revision?.erasureCancelled ? storedSnapshot.status : undefined;
      if (this.db.workflows.get(key) !== run) {
        throwIfWorkflowReentrantAttemptsExhausted(attempt);
        continue;
      }
      if (revision?.erasureCancelled && snapshotStatus !== revision.terminalStatus) {
        throw new WorkflowStaleSnapshotPersistError({ workflowName, runId });
      }

      this.setWorkflowRunRecord(workflowName, runId, {
        ...run,
        snapshot: storedSnapshot,
        updatedAt: new Date(),
      });
      this.bumpParentRevision(key);

      return revision?.erasureCancelled ? returnedContext! : cloneRunData(storedSnapshot.context);
    }
  }

  /**
   * Patches a run's state, v1 or storage v2. With `opts.expectedStatus`, only when the stored
   * status matches. Returns the updated snapshot, or undefined when nothing was written. A write
   * moves the run's `updatedAt`.
   */
  async updateWorkflowState({
    workflowName,
    runId,
    opts,
    fence,
    storageVersion,
  }: {
    workflowName: string;
    runId: string;
    opts: UpdateWorkflowStateOptions;
    fence?: RunFence;
    storageVersion?: 1 | 2;
  }): Promise<WorkflowRunState | undefined> {
    this.assertFence(fence, runId, 'updateWorkflowState');
    const key = this.getWorkflowKey(workflowName, runId);
    // Pin the CAS fields and state options once: getters on `opts` would
    // otherwise re-run per retry and could hand each attempt different
    // expectations. Scalar guards are read before `expectedStatus` is pinned —
    // its serialization runs caller code that could otherwise retarget them —
    // and payload fields are copied through descriptors afterwards so their
    // getters fire exactly once and the guard accessors are never re-read.
    const expectedExecutionGeneration = opts.expectedExecutionGeneration;
    const expectedLifecycleResumeAttempt = opts.expectedLifecycleResumeAttempt;
    const expectedCancelRequest = pinWorkflowCasGuardValue(opts.expectedCancelRequest);
    const expectedStatus = pinWorkflowCasGuardValue(opts.expectedStatus);
    const finalState = opts.finalState;
    const stateOptions: Record<PropertyKey, unknown> = {};
    for (const key of Reflect.ownKeys(opts)) {
      if (
        key === 'expectedStatus' ||
        key === 'expectedExecutionGeneration' ||
        key === 'expectedLifecycleResumeAttempt' ||
        key === 'expectedCancelRequest' ||
        key === 'finalState'
      ) {
        continue;
      }
      const descriptor = Object.getOwnPropertyDescriptor(opts, key);
      if (!descriptor?.enumerable) continue;
      Object.defineProperty(stateOptions, key, {
        configurable: true,
        writable: true,
        enumerable: true,
        value: 'value' in descriptor ? descriptor.value : descriptor.get?.call(opts),
      });
    }
    // Materialize nested patch values ONCE outside the storage-v1 retry loop so:
    // 1) storage-v1 evaluates caller getters exactly once (even across reentrant retries), and
    // 2) any synchronous ownership transfer triggered by a patch getter is caught before commit.
    const clonedPatch = cloneRunData(stateOptions);
    this.assertFence(fence, runId, 'updateWorkflowState');
    const record = storageVersion === 1 ? undefined : this.db.workflowRunHeaders.get(key);
    if (record) {
      if (
        !matchesExpectedWorkflowState(record.header, {
          expectedStatus,
          expectedExecutionGeneration,
          expectedLifecycleResumeAttempt,
          expectedCancelRequest,
        })
      )
        return;
      if (this.db.workflowRunHeaders.get(key) !== record) return;
      record.header = { ...record.header, ...clonedPatch };
      record.updatedAt = new Date();
      return cloneRunData(this.materializedRow(key)!.snapshot);
    }
    if (storageVersion === 2) return;
    for (let attempt = 1; ; attempt++) {
      const run = this.db.workflows.get(key);
      this.assertWorkflowSnapshotHandoffAvailable(workflowName, runId);

      if (!run) {
        return;
      }

      if (!run.snapshot) {
        const snapshot = createEmptyWorkflowSnapshot(run.run_id);
        this.setWorkflowRunRecord(workflowName, runId, {
          ...run,
          snapshot,
        });
        throwIfWorkflowReentrantAttemptsExhausted(attempt);
        continue;
      }

      // Work on a clone: a fence assert at write time must not leave a
      // partially merged live object behind.
      const working = cloneRunData(
        typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot,
      ) as WorkflowRunState;

      if (!working || !working?.context) {
        throw new Error(`Snapshot not found for runId ${runId}`);
      }
      // Compare-and-set guards run before any mutation: a mismatch makes
      // the whole update a no-op, including the terminal `finalState` replacement.
      if (
        !matchesExpectedWorkflowState(working, {
          expectedStatus,
          expectedExecutionGeneration,
          expectedLifecycleResumeAttempt,
          expectedCancelRequest,
        })
      ) {
        return;
      }

      const existingTimestamp = working.timestamp;
      let nextSnapshot: WorkflowRunState = { ...working, ...clonedPatch };
      if (finalState !== undefined) {
        const storageTimestamp = Date.now();
        const finalTimestamp = validateWorkflowSnapshotTimestampForFinalState(existingTimestamp, storageTimestamp);
        const canonicalFinalState = materializeWorkflowTerminalCanonicalJsonObject(finalState, 'finalState');
        nextSnapshot.context = {
          ...nextSnapshot.context,
          __state: cloneRunData(canonicalFinalState) as never,
        } as unknown as WorkflowRunState['context'];
        nextSnapshot.value = cloneRunData(canonicalFinalState) as WorkflowRunState['value'];
        nextSnapshot.timestamp = finalTimestamp;
      }
      const revision = this.db.workflowTerminalParentRevisions.get(key);
      const storedSnapshot = revision?.erasureCancelled
        ? plainErasureSnapshot(nextSnapshot)
        : cloneRunData(nextSnapshot);
      const snapshotStatus = revision?.erasureCancelled ? storedSnapshot.status : undefined;
      // Reassert run ownership right at the commit boundary in case any getter on `opts`,
      // `finalState`, or the stored snapshot synchronously transferred ownership.
      this.assertFence(fence, runId, 'updateWorkflowState');
      // Caller code above may reenter this map; restart if the source row
      // changed so the CAS merge never overwrites a newer record.
      if (this.db.workflows.get(key) !== run) {
        throwIfWorkflowReentrantAttemptsExhausted(attempt);
        continue;
      }
      // A late state update must respect the same erasure-only terminal
      // fence as a snapshot persist, without reopening the canceled row.
      if (revision?.erasureCancelled && snapshotStatus !== revision.terminalStatus) {
        throw new WorkflowStaleSnapshotPersistError({ workflowName, runId });
      }
      this.setWorkflowRunRecord(workflowName, runId, {
        ...run,
        snapshot: storedSnapshot,
        updatedAt: new Date(),
      });
      this.bumpParentRevision(key);

      return cloneRunData(storedSnapshot);
    }
  }

  async loadWorkflowRunHeader({
    workflowName,
    runId,
  }: {
    workflowName: string;
    runId: string;
  }): Promise<StoredWorkflowRunHeader | null> {
    const record = this.db.workflowRunHeaders.get(this.getWorkflowKey(workflowName, runId));
    if (!record) return null;
    return { ...storedHeader(record), ...(record.resourceId !== undefined && { resourceId: record.resourceId }) };
  }

  async loadWorkflowRun({
    workflowName,
    runId,
    successfulSteps,
  }: {
    workflowName: string;
    runId: string;
    successfulSteps: 'full' | 'summary';
  }): Promise<StoredWorkflowRun | null> {
    const key = this.getWorkflowKey(workflowName, runId);
    const record = this.db.workflowRunHeaders.get(key);
    if (!record) return null;

    const latest: Map<string, any> = latestStepResults(this.db.workflowRunEntries.get(key) ?? []);

    const steps: StoredWorkflowRun['steps'] = {};
    const summarizedStepIds: string[] = [];
    for (const [stepId, result] of latest) {
      // `input` is the run's input, not a step result.
      if (successfulSteps === 'summary' && stepId !== 'input' && result?.status === 'success') {
        // Clone only the summary, never the data the summary leaves out.
        steps[stepId] = cloneRunData(summarizeStepResult(result));
        summarizedStepIds.push(stepId);
      } else {
        steps[stepId] = cloneRunData(result);
      }
    }
    return {
      ...storedHeader(record),
      state: cloneRunData(this.stateOf(workflowName, runId)),
      steps,
      summarizedStepIds,
    };
  }

  async loadWorkflowRunSteps({
    workflowName,
    runId,
    stepIds,
    upToSeq,
    expectedLastSeq,
    expectedRunToken,
  }: {
    workflowName: string;
    runId: string;
    stepIds: string[];
    upToSeq?: number;
    expectedLastSeq?: number;
    expectedRunToken?: string;
  }): Promise<Record<string, StepResult<any, any, any, any>> | null> {
    const key = this.getWorkflowKey(workflowName, runId);
    const record = this.db.workflowRunHeaders.get(key);
    if (
      !record ||
      (expectedLastSeq !== undefined && record.lastSeq !== expectedLastSeq) ||
      (expectedRunToken !== undefined && record.runToken !== expectedRunToken)
    )
      return null;
    let entries = this.db.workflowRunEntries.get(key) ?? [];
    if (upToSeq !== undefined) entries = entries.filter(entry => entry.seq <= upToSeq);
    const steps = Object.fromEntries(latestStepResults(entries, new Set(stepIds)));
    return cloneRunData(steps as Record<string, StepResult<any, any, any, any>>);
  }

  /** One method body with no awaits, so no write lands between the header and the step read. */
  async loadWorkflowRunStep({
    workflowName,
    runId,
    stepId,
  }: {
    workflowName: string;
    runId: string;
    stepId: string;
  }): Promise<(StoredWorkflowRunHeader & { steps: Record<string, StepResult<any, any, any, any>> }) | null> {
    const key = this.getWorkflowKey(workflowName, runId);
    const record = this.db.workflowRunHeaders.get(key);
    if (!record) return null;
    const steps = Object.fromEntries(latestStepResults(this.db.workflowRunEntries.get(key) ?? [], new Set([stepId])));
    return {
      ...storedHeader(record),
      ...(record.resourceId !== undefined && { resourceId: record.resourceId }),
      steps: cloneRunData(steps as Record<string, StepResult<any, any, any, any>>),
    };
  }

  /**
   * Patches a storage v2 run's header. With `opts.expectedStatus`, only when the stored status
   * matches. Returns the updated header, or undefined when the run isn't stored or the status
   * didn't match. A write moves the run's `updatedAt`.
   */
  async updateWorkflowRunHeader({
    workflowName,
    runId,
    opts,
    fence,
  }: {
    workflowName: string;
    runId: string;
    opts: UpdateWorkflowStateOptions;
    fence?: RunFence;
  }): Promise<StoredWorkflowRunHeader | undefined> {
    this.assertFence(fence, runId, 'updateWorkflowRunHeader');
    const key = this.getWorkflowKey(workflowName, runId);
    const record = this.db.workflowRunHeaders.get(key);
    if (!record) return;
    const {
      expectedStatus,
      expectedExecutionGeneration,
      expectedLifecycleResumeAttempt,
      expectedCancelRequest,
      ...patch
    } = opts;
    const pinnedExpectedCancelRequest = pinWorkflowCasGuardValue(expectedCancelRequest);
    const pinnedExpectedStatus = pinWorkflowCasGuardValue(expectedStatus);
    const clonedPatch = cloneRunData(patch);
    // Re-assert fence and verify live header after materializing all caller getters (including
    // nested `expectedCancelRequest` properties) and nested patch values.
    this.assertFence(fence, runId, 'updateWorkflowRunHeader');
    const liveRecord = this.db.workflowRunHeaders.get(key);
    if (!liveRecord || liveRecord !== record) return;
    if (
      !matchesExpectedWorkflowState(liveRecord.header, {
        expectedStatus: pinnedExpectedStatus,
        expectedExecutionGeneration,
        expectedLifecycleResumeAttempt,
        expectedCancelRequest: pinnedExpectedCancelRequest,
      })
    )
      return;
    liveRecord.header = { ...liveRecord.header, ...clonedPatch };
    liveRecord.updatedAt = new Date();
    return storedHeader(liveRecord);
  }

  async writeWorkflowRunCheckpoint(args: {
    workflowName: string;
    runId: string;
    resourceId?: string;
    header: WorkflowRunHeader;
    steps: Record<string, StepResult<any, any, any, any>>;
    state?: Record<string, any>;
    stateBase?: StateRef;
    statePatch?: StatePatchOp[];
    fence?: RunFence;
    expectedStatus?: WorkflowRunStatus | WorkflowRunStatus[];
  }): Promise<{ lastSeq: number; runToken?: string } | null> {
    this.assertFence(args.fence, args.runId, 'writeWorkflowRunCheckpoint');
    const record = this.writeRunEntries({ ...args, append: false });
    return record && { lastSeq: record.lastSeq, runToken: record.runToken };
  }

  async appendWorkflowRunEntries(
    args: {
      workflowName: string;
      runId: string;
      steps: Record<string, StepResult<any, any, any, any>>;
      stepPatches?: Record<string, StatePatchOp[]>;
      state?: Record<string, any>;
      statePatch?: StatePatchOp[];
      startStateSeq?: number;
      fence?: RunFence;
      expectedStatus?: WorkflowRunStatus | WorkflowRunStatus[];
    } & WorkflowRunAppendHeader,
  ): Promise<WorkflowRunAppendResult | null> {
    this.assertFence(args.fence, args.runId, 'appendWorkflowRunEntries');
    const { headerPatch, ...write } = args;
    if (headerPatch && write.header) throw new Error('A header patch applies to header-less appends');
    const record = this.writeRunEntries({ ...write, append: true });
    if (!record) return null;
    const { lastSeq, runToken } = record;
    // Applied before the next await, so no other write lands between the append and the patch.
    let patched: Pick<WorkflowRunAppendResult, 'headerApplied' | 'header'> = {};
    if (headerPatch) {
      const { expectedStatus, ...patch } = headerPatch;
      const headerApplied = matchesExpectedWorkflowStatus(record.header.status, expectedStatus);
      if (headerApplied) record.header = { ...record.header, ...cloneRunData(patch) };
      patched = { headerApplied, header: cloneRunData(record.header) };
    }
    if (!write.header) {
      await this.checkpointStateIfDue({ workflowName: args.workflowName, runId: args.runId, columns: { ...record } });
    }
    return { lastSeq, runToken, ...patched };
  }

  async mergeWorkflowRunStepResult({
    workflowName,
    runId,
    stepId,
    result,
    requestContext,
    statePatch,
    fence,
  }: {
    workflowName: string;
    runId: string;
    stepId: string;
    result: StepResult<any, any, any, any>;
    requestContext?: Record<string, any>;
    statePatch?: StatePatchOp[];
    fence?: RunFence;
  }): Promise<{ lastSeq: number; result: StepResult<any, any, any, any> } | null> {
    this.assertFence(fence, runId, 'mergeWorkflowRunStepResult');
    const key = this.getWorkflowKey(workflowName, runId);
    if (!this.db.workflowRunHeaders.has(key)) return null;
    const existing = latestStepResults(this.db.workflowRunEntries.get(key) ?? [], new Set([stepId])).get(stepId) as
      | StepResult<any, any, any, any>
      | undefined;
    const merged = cloneRunData(mergeStepResult(existing, result));
    // Reads and writes without awaiting in between, so concurrent merges into one step serialize.
    const record = this.writeRunEntries({
      workflowName,
      runId,
      steps: { [stepId]: merged },
      statePatch,
      requestContext,
      append: true,
    })!;
    const { lastSeq } = record;
    await this.checkpointStateIfDue({ workflowName, runId, columns: { ...record } });
    return { lastSeq, result: cloneRunData(merged) };
  }

  async loadWorkflowRunState({
    workflowName,
    runId,
    seq,
    keys,
  }: {
    workflowName: string;
    runId: string;
    seq?: number;
    keys?: string[];
  }): Promise<Record<string, any> | null> {
    if (!this.db.workflowRunHeaders.has(this.getWorkflowKey(workflowName, runId))) return null;
    const state = this.stateOf(workflowName, runId, seq === undefined ? undefined : { seq });
    // Clone only the picked keys, never the ones left out.
    return cloneRunData(pickStateKeys(state, keys));
  }

  protected async writeStateCheckpoint({
    workflowName,
    runId,
    stateSeq,
    state,
  }: {
    workflowName: string;
    runId: string;
    stateSeq: number;
    state: Record<string, any>;
  }): Promise<void> {
    const key = this.getWorkflowKey(workflowName, runId);
    const record = this.db.workflowRunHeaders.get(key);
    if (record?.stateSeq !== stateSeq) return;
    const seq = ++record.lastSeq;
    const entries = this.db.workflowRunEntries.get(key) ?? [];
    entries.push({ seq, kind: 'state', state: storedJson(state) });
    this.db.workflowRunEntries.set(key, entries);
    Object.assign(record, applyStateColumnsWrite(record, stateColumnsWrite({ state }, false), seq));
  }

  async appendWorkflowRunStateDraft(
    args: { workflowName: string; runId: string } & (
      | { on: StateVersion; ops: StatePatchOp[] }
      | { state: Record<string, any> }
    ),
  ): Promise<{ seq: number }> {
    this.assertFence(undefined, args.runId, 'appendWorkflowRunStateDraft');
    const key = this.getWorkflowKey(args.workflowName, args.runId);
    const record = this.db.workflowRunHeaders.get(key);
    if (!record) throw new Error(`Storage v2 run ${args.workflowName}/${args.runId} is not stored`);
    const seq = ++record.lastSeq;
    record.stateShared = true;
    const entries = this.db.workflowRunEntries.get(key) ?? [];
    entries.push(
      'state' in args
        ? { seq, kind: 'state-draft', state: storedJson(args.state) }
        : { seq, kind: 'state-draft', on: { ...args.on }, ops: storedJson(args.ops) },
    );
    this.db.workflowRunEntries.set(key, entries);
    return { seq };
  }

  async dropUnusedStateEntries({
    workflowName,
    runId,
    expectedLastSeq,
    expectedRunToken,
    protectDraftSeqs,
  }: {
    workflowName: string;
    runId: string;
    expectedLastSeq: number;
    expectedRunToken?: string;
    protectDraftSeqs?: readonly number[];
  }): Promise<void> {
    const key = this.getWorkflowKey(workflowName, runId);
    const record = this.db.workflowRunHeaders.get(key);
    if (!record || record.lastSeq !== expectedLastSeq) return;
    if (expectedRunToken !== undefined && record.runToken !== expectedRunToken) return;
    // A protected draft counts as referenced: its child's linking write may not have landed yet.
    const refs: StateVersion[] = (protectDraftSeqs ?? []).map(seq => ({ seq, draft: true }));
    for (const entries of this.db.workflowRunEntries.values()) {
      for (const entry of entries) {
        if (entry.kind === 'state-base' && entry.base.workflowName === workflowName && entry.base.runId === runId) {
          refs.push(entry.base);
        }
      }
    }
    const entries = this.db.workflowRunEntries.get(key) ?? [];
    const unused = new Set(unusedStateEntries(entries, record.startStateSeq, refs));
    if (unused.size)
      this.db.workflowRunEntries.set(
        key,
        entries.filter(entry => !unused.has(entry.seq)),
      );
  }

  /**
   * Writes the header (or with none, merges `requestContext` into the stored one) and one entry per
   * step and step patch, then the state, state base or state patch. A checkpoint first drops the old
   * step entries and starts the state over (`{}` when it carries none). It drops the old state
   * entries too, unless another run's state builds on this run's (`stateShared`), which can name an
   * earlier version. Returns the stored record. Writes nothing, returning null, without a header
   * when the run isn't stored, or when the stored run's status doesn't match `expectedStatus`.
   * Throws when the state base isn't stored.
   */
  private writeRunEntries({
    workflowName,
    runId,
    resourceId,
    header,
    requestContext,
    steps,
    stepPatches,
    state,
    stateBase,
    statePatch,
    startStateSeq,
    expectedStatus,
    append,
  }: {
    workflowName: string;
    runId: string;
    steps: Record<string, StepResult<any, any, any, any>>;
    stepPatches?: Record<string, StatePatchOp[]>;
    state?: Record<string, any>;
    stateBase?: StateRef;
    statePatch?: StatePatchOp[];
    startStateSeq?: number;
    expectedStatus?: WorkflowRunStatus | WorkflowRunStatus[];
    append: boolean;
  } & WorkflowRunAppendHeader) {
    validateWorkflowSnapshotHandoffIdentity(workflowName, runId, resourceId);
    const key = this.getWorkflowKey(workflowName, runId);
    const existing = this.db.workflowRunHeaders.get(key);
    if (!existing && !header) return null;
    if (existing && !matchesExpectedWorkflowStatus(existing.header.status, expectedStatus)) return null;
    if (state === undefined && stateBase !== undefined && !this.hasStateVersion(stateBase)) {
      throw new Error(
        `Workflow run ${workflowName}/${runId} builds on state version ${stateBase.seq} of ${stateBase.workflowName}/${stateBase.runId}, which is not stored`,
      );
    }
    const now = new Date();
    let seq = existing?.lastSeq ?? 0;
    const previous = this.db.workflowRunEntries.get(key) ?? [];
    // An appended step entry replaces the step's earlier entries, so they are deleted; it keeps the
    // step's first-write position as `firstSeq`.
    const firstSeqs = new Map<string, number>();
    const kept: WorkflowRunEntry[] = append
      ? previous.filter(entry => {
          if ((entry.kind !== 'step' && entry.kind !== 'step-patch') || !Object.hasOwn(steps, entry.stepId))
            return true;
          if (entry.kind === 'step') {
            firstSeqs.set(entry.stepId, Math.min(entry.firstSeq ?? entry.seq, firstSeqs.get(entry.stepId) ?? Infinity));
          }
          return false;
        })
      : existing?.stateShared
        ? previous.filter(entry => entry.kind !== 'step' && entry.kind !== 'step-patch')
        : [];
    // Build the new entries, the header and the state columns before storing any of them: cloning a
    // step result or serializing the state or a patch can throw, and a throw must not leave the
    // journal holding entries the header doesn't count, whose sequence numbers the next append
    // would hand out again.
    const added: WorkflowRunEntry[] = [];
    for (const [stepId, result] of Object.entries(steps)) {
      const firstSeq = firstSeqs.get(stepId);
      added.push({
        seq: ++seq,
        kind: 'step',
        stepId,
        result: cloneRunData(result),
        ...(firstSeq !== undefined && { firstSeq }),
      });
    }
    for (const [stepId, ops] of Object.entries(stepPatches ?? {})) {
      added.push({ seq: ++seq, kind: 'step-patch', stepId, ops: cloneRunData(ops) });
    }
    let sharedBase: ReturnType<InMemoryDB['workflowRunHeaders']['get']>;
    if (state !== undefined) {
      added.push({ seq: ++seq, kind: 'state', state: storedJson(state) });
    } else if (stateBase !== undefined) {
      added.push({ seq: ++seq, kind: 'state-base', base: { ...stateBase } });
      sharedBase = this.db.workflowRunHeaders.get(this.getWorkflowKey(stateBase.workflowName, stateBase.runId));
    } else if (!append) {
      added.push({ seq: ++seq, kind: 'state', state: {} });
    }
    if (state === undefined && statePatch !== undefined) {
      added.push({ seq: ++seq, kind: 'state-patch', ops: storedJson(statePatch) });
    }
    const storedHeader = header
      ? storedRunHeader(header)
      : {
          ...existing!.header,
          ...(requestContext && {
            requestContext: { ...existing!.header.requestContext, ...storedJson(requestContext) },
          }),
        };
    const stateColumns = applyStateColumnsWrite(
      existing,
      stateColumnsWrite({ state, stateBase, statePatch }, !append),
      seq,
    );
    const runToken = existing?.runToken ?? randomUUID();
    const record = {
      workflow_name: workflowName,
      run_id: runId,
      resourceId: resourceId ?? existing?.resourceId,
      header: storedHeader,
      lastSeq: seq,
      runToken,
      // A checkpoint's state entries come last, so its start state is the state as of its last entry.
      startStateSeq: append ? (startStateSeq ?? existing?.startStateSeq ?? 0) : seq,
      stateShared: existing?.stateShared,
      createdAt: existing?.createdAt ?? now,
      updatedAt: now,
      ...stateColumns,
    };
    kept.push(...added);
    if (sharedBase) sharedBase.stateShared = true;
    this.db.workflowRunHeaders.set(key, record);
    this.db.workflowRunEntries.set(key, kept);
    return record;
  }

  async persistWorkflowSnapshot({
    workflowName,
    runId,
    resourceId,
    snapshot,
    createdAt,
    updatedAt,
    expectedExecutionGeneration,
    fence,
    expectedStatus,
  }: {
    workflowName: string;
    runId: string;
    resourceId?: string;
    snapshot: WorkflowRunState;
    createdAt?: Date;
    updatedAt?: Date;
    expectedExecutionGeneration?: string;
    fence?: RunFence;
    expectedStatus?: WorkflowRunStatus | WorkflowRunStatus[];
  }): Promise<boolean> {
    this.assertFence(fence, runId, 'persistWorkflowSnapshot');
    validateWorkflowSnapshotHandoffIdentity(workflowName, runId, resourceId);
    const key = this.getWorkflowKey(workflowName, runId);
    const now = new Date();
    for (let attempt = 1; ; attempt++) {
      const existing = this.db.workflows.get(key);
      this.assertWorkflowSnapshotHandoffAvailable(workflowName, runId);
      if (existing?.snapshot && !matchesExpectedWorkflowStatus(this.snapshotStatus(existing), expectedStatus)) {
        return false;
      }
      // A generation-guarded persist must not resurrect a deleted run or
      // overwrite the reopened lifetime's row: the guard fails closed on a
      // missing record as well as on a generation mismatch.
      if (expectedExecutionGeneration !== undefined) {
        const storedSnapshot =
          existing?.snapshot === undefined
            ? undefined
            : typeof existing.snapshot === 'string'
              ? (JSON.parse(existing.snapshot) as WorkflowRunState)
              : existing.snapshot;
        const guardedSnapshot = this.db.workflowTerminalParentRevisions.get(key)?.erasureCancelled
          ? plainErasureSnapshot(storedSnapshot)
          : storedSnapshot;
        if (guardedSnapshot?.executionGeneration !== expectedExecutionGeneration) {
          throw new WorkflowStaleSnapshotPersistError({ workflowName, runId });
        }
      }
      // Cloning the caller snapshot and reading an inherited status getter
      // can reenter this map; restart if either changed the row so a persisted
      // snapshot never silently overwrites a newer record.
      const revision = this.db.workflowTerminalParentRevisions.get(key);
      const clonedSnapshot = revision?.erasureCancelled ? plainErasureSnapshot(snapshot) : cloneRunData(snapshot);
      const snapshotStatus = revision?.erasureCancelled ? clonedSnapshot?.status : undefined;
      if (this.db.workflows.get(key) !== existing) {
        throwIfWorkflowReentrantAttemptsExhausted(attempt);
        continue;
      }
      // An erasure cancel's `canceled` latch refuses a snapshot whose status
      // disagrees, before anything is written, as the PostgreSQL store's
      // parent revision bump refuses it: a queued engine write cannot reopen
      // a cancelled run.
      if (revision?.erasureCancelled && snapshotStatus !== revision.terminalStatus) {
        throw new WorkflowStaleSnapshotPersistError({ workflowName, runId });
      }
      const data: StorageWorkflowRun = {
        workflow_name: workflowName,
        run_id: runId,
        // A re-persist without a resourceId (e.g. resume) must not erase a
        // previously-set value. Matches the persistent stores' COALESCE upserts.
        resourceId: resourceId ?? existing?.resourceId,
        snapshot: clonedSnapshot,
        // Preserve the original creation time when re-persisting an existing run; only set it
        // on first insert. Otherwise listWorkflowRuns ordering and date filters drift to the
        // last activity time. Matches the persistent stores (pg/mysql/mongodb/libsql).
        createdAt: createdAt ?? existing?.createdAt ?? now,
        updatedAt: updatedAt ?? now,
      };

      this.setWorkflowRunRecord(workflowName, runId, data);
      this.bumpParentRevision(key);
      return true;
    }
  }

  async loadWorkflowRunStatus({
    workflowName,
    runId,
  }: {
    workflowName: string;
    runId: string;
  }): Promise<WorkflowRunStatus | null> {
    const key = this.getWorkflowKey(workflowName, runId);
    // Looks in both stores, storage v2 first, as `loadWorkflowSnapshot` does.
    const record = this.db.workflowRunHeaders.get(key);
    if (record) return record.header.status ?? null;
    const run = this.db.workflows.get(key);
    return run?.snapshot ? (this.snapshotStatus(run) ?? null) : null;
  }

  private snapshotStatus(run: StorageWorkflowRun): WorkflowRunStatus | undefined {
    const snapshot = typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot;
    return snapshot?.status;
  }

  async loadWorkflowSnapshot({
    workflowName,
    runId,
    storageVersion,
  }: {
    workflowName: string;
    runId: string;
    storageVersion?: 1 | 2;
  }): Promise<WorkflowRunState | null> {
    const key = this.getWorkflowKey(workflowName, runId);
    const v2 = storageVersion === 1 ? null : this.materializedRow(key);
    if (v2) {
      return cloneRunData(v2.snapshot);
    }
    const run = storageVersion === 2 ? undefined : this.db.workflows.get(key);

    if (!run) {
      return null;
    }

    const snapshot = typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot;
    // Return a deep copy to prevent mutation
    return snapshot ? cloneRunData(snapshot) : null;
  }

  async getWorkflowExecutionState({
    workflowName,
    runId,
  }: {
    workflowName: string;
    runId: string;
  }): Promise<WorkflowExecutionState | null> {
    const key = this.getWorkflowKey(workflowName, runId);
    const stored = this.db.workflows.get(key);
    const storedSnapshot = stored
      ? typeof stored.snapshot === 'string'
        ? JSON.parse(stored.snapshot)
        : stored.snapshot
      : this.db.workflowRunHeaders.get(key)?.header;
    if (!storedSnapshot) return null;
    // Ordinary lifecycle reads avoid cloning the full state. For an erased
    // lifetime, retained authority getters must receive a clone so they cannot
    // mutate the live canceled snapshot.
    const snapshot = this.db.workflowTerminalParentRevisions.get(key)?.erasureCancelled
      ? plainErasureSnapshot(storedSnapshot)
      : storedSnapshot;
    return {
      status: snapshot.status,
      ...(snapshot.executionGeneration === undefined ? {} : { executionGeneration: snapshot.executionGeneration }),
      ...(snapshot.cancelRequest === undefined ? {} : { cancelRequest: cloneRunData(snapshot.cancelRequest) }),
    };
  }

  /**
   * Lists v1 and v2 runs, newest first. With `summary`, each returned snapshot keeps only its
   * status, timestamp and parent run, and the stored snapshot is not cloned.
   */
  async listWorkflowRuns({
    workflowName,
    fromDate,
    toDate,
    perPage,
    page,
    resourceId,
    threadId,
    status,
    summary,
  }: StorageListWorkflowRunsInput = {}): Promise<WorkflowRuns> {
    if (page !== undefined && page < 0) {
      throw new Error('page must be >= 0');
    }

    let runs = this.allRows(row => !workflowName || row.workflow_name === workflowName);

    if (status) {
      runs = runs.filter((run: any) => {
        let snapshot: WorkflowRunState | string = run?.snapshot!;

        if (!snapshot) {
          return false;
        }

        if (typeof snapshot === 'string') {
          try {
            snapshot = JSON.parse(snapshot) as WorkflowRunState;
          } catch {
            return false;
          }
        } else {
          snapshot = cloneRunData(snapshot) as WorkflowRunState;
        }

        return snapshot.status === status;
      });
    }

    if (fromDate && toDate) {
      runs = runs.filter(
        (run: any) =>
          new Date(run.createdAt).getTime() >= fromDate.getTime() &&
          new Date(run.createdAt).getTime() <= toDate.getTime(),
      );
    } else if (fromDate) {
      runs = runs.filter((run: any) => new Date(run.createdAt).getTime() >= fromDate.getTime());
    } else if (toDate) {
      runs = runs.filter((run: any) => new Date(run.createdAt).getTime() <= toDate.getTime());
    }
    if (resourceId) runs = runs.filter((run: any) => run.resourceId === resourceId);
    if (threadId) {
      runs = runs.filter((run: any) => {
        let snapshot: WorkflowRunState | string = run?.snapshot!;

        if (!snapshot) {
          return false;
        }

        if (typeof snapshot === 'string') {
          try {
            snapshot = JSON.parse(snapshot) as WorkflowRunState;
          } catch {
            return false;
          }
        }

        return getSnapshotMemoryInfo(snapshot)?.threadId === threadId;
      });
    }

    const total = runs.length;

    // Sort by createdAt descending, breaking equal-timestamp ties in favor of storage v2
    // to match findWorkflowRunById's precedence.
    runs.sort((a: any, b: any) => {
      const delta = new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime();
      if (delta !== 0) return delta;
      return (b.storageVersion ?? 1) - (a.storageVersion ?? 1);
    });

    // Apply pagination
    if (perPage !== undefined && page !== undefined) {
      // Use MAX_SAFE_INTEGER as default to maintain "no pagination" behavior when undefined
      const normalizedPerPage = normalizePerPage(perPage, Number.MAX_SAFE_INTEGER);
      const offset = page * normalizedPerPage;
      const start = offset;
      const end = start + normalizedPerPage;
      runs = runs.slice(start, end);
    }

    const parsedRuns = runs.map((run: any) => {
      // A parsed string is already a copy; a stored object is cloned unless summary mode reduces
      // it. The reduction comes last because the status and thread filters read the full snapshot.
      let snapshot = typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : run.snapshot;
      if (summary) {
        snapshot = summarySnapshot(snapshot);
      } else if (typeof run.snapshot !== 'string') {
        snapshot = cloneRunData(snapshot);
      }

      return {
        ...run,
        snapshot,
        createdAt: new Date(run.createdAt),
        updatedAt: new Date(run.updatedAt),
        runId: run.run_id,
        workflowName: run.workflow_name,
        resourceId: run.resourceId,
      };
    });

    return { runs: parsedRuns as WorkflowRun[], total };
  }

  private findWorkflowRunById({
    runId,
    workflowName,
    storageVersion,
    metadataOnly,
  }: {
    runId: string;
    workflowName?: string;
    storageVersion?: 1 | 2;
    metadataOnly?: boolean;
  }): WorkflowRun | null {
    let run: StorageWorkflowRun | undefined;
    let newestCreatedAt = Number.NEGATIVE_INFINITY;
    for (const candidate of storageVersion === 2 ? [] : this.db.workflows.values()) {
      if (candidate.run_id !== runId || (workflowName && candidate.workflow_name !== workflowName)) continue;

      const createdAt = new Date(candidate.createdAt).getTime();
      const sortableCreatedAt = Number.isFinite(createdAt) ? createdAt : Number.NEGATIVE_INFINITY;
      if (!run || sortableCreatedAt >= newestCreatedAt) {
        run = candidate;
        newestCreatedAt = sortableCreatedAt;
      }
    }

    if (storageVersion !== 1) {
      for (const [key, record] of this.db.workflowRunHeaders) {
        if (record.run_id !== runId || (workflowName && record.workflow_name !== workflowName)) continue;
        const createdAt = new Date(record.createdAt).getTime();
        if (!run || createdAt >= newestCreatedAt) {
          run = metadataOnly
            ? { ...record, snapshot: { status: record.header.status } as WorkflowRunState }
            : this.materializedRow(key)!;
          newestCreatedAt = createdAt;
        }
      }
    }
    if (!run) return null;

    return {
      ...run,
      createdAt: new Date(run.createdAt),
      updatedAt: new Date(run.updatedAt),
      runId: run.run_id,
      workflowName: run.workflow_name,
      resourceId: run.resourceId,
    };
  }

  async getWorkflowRunById(args: {
    runId: string;
    workflowName?: string;
    storageVersion?: 1 | 2;
  }): Promise<WorkflowRun | null> {
    const run = this.findWorkflowRunById(args);
    if (!run) return null;
    return {
      ...run,
      snapshot: typeof run.snapshot === 'string' ? JSON.parse(run.snapshot) : cloneRunData(run.snapshot),
    };
  }

  async getWorkflowRunMetadata(args: { runId: string; workflowName?: string }): Promise<WorkflowRunMetadata | null> {
    const run = this.findWorkflowRunById({ ...args, metadataOnly: true });
    if (!run) return null;
    if (run.snapshot && typeof run.snapshot === 'object') {
      const field = Object.getOwnPropertyDescriptor(run.snapshot, 'status');
      // An inherited or accessor-backed status may write through its receiver.
      if (!field || !('value' in field)) run.snapshot = cloneRunData(run.snapshot);
    }
    return this.projectWorkflowRunMetadata(run);
  }

  supportsGuardedRunDeletes(): boolean {
    return true;
  }

  supportsExecutionGenerationDeletes(): boolean {
    return true;
  }

  async deleteWorkflowRunById({
    runId,
    workflowName,
    storageVersion,
    fence,
    expectedStatus,
    expectedGuardedOnlySnapshotId,
    expectedExecutionGeneration,
  }: {
    runId: string;
    workflowName: string;
    storageVersion?: 1 | 2;
    fence?: RunFence;
    expectedStatus?: WorkflowRunStatus | WorkflowRunStatus[];
    expectedGuardedOnlySnapshotId?: string;
    expectedExecutionGeneration?: string;
  }): Promise<void> {
    const materializedExpectedStatus = Array.isArray(expectedStatus) ? [...expectedStatus] : expectedStatus;
    this.assertFence(fence, runId, 'deleteWorkflowRunById');
    const key = this.getWorkflowKey(workflowName, runId);
    if (
      materializedExpectedStatus !== undefined ||
      expectedGuardedOnlySnapshotId !== undefined ||
      expectedExecutionGeneration !== undefined
    ) {
      const checkDeleteGuards = () => {
        const storedV1 = this.db.workflows.get(key);
        const storedV2 = this.db.workflowRunHeaders.get(key);
        const header = storageVersion === 1 ? undefined : storedV2?.header;
        const stored = storageVersion === 2 ? undefined : storedV1?.snapshot;
        const snapshot = typeof stored === 'string' ? (JSON.parse(stored) as WorkflowRunState) : stored;
        const headerStatus = header?.status;
        const headerGeneration = header?.executionGeneration;
        const headerGuardedId = header?.guardedOnlySnapshotId;
        const snapshotStatus = snapshot?.status;
        const snapshotGeneration = snapshot?.executionGeneration;
        const snapshotGuardedId = snapshot?.guardedOnlySnapshotId;
        const candidates = [
          header
            ? { status: headerStatus, executionGeneration: headerGeneration, guardedOnlySnapshotId: headerGuardedId }
            : undefined,
          snapshot
            ? {
                status: snapshotStatus,
                executionGeneration: snapshotGeneration,
                guardedOnlySnapshotId: snapshotGuardedId,
              }
            : undefined,
        ];
        for (const record of candidates) {
          if (!record) continue;
          if (
            materializedExpectedStatus !== undefined &&
            !matchesExpectedWorkflowStatus(record.status, materializedExpectedStatus)
          ) {
            return {
              ok: false,
              storedV1,
              storedV2,
              header,
              stored,
              headerStatus,
              headerGeneration,
              headerGuardedId,
              snapshotStatus,
              snapshotGeneration,
              snapshotGuardedId,
            };
          }
          if (expectedExecutionGeneration !== undefined && record.executionGeneration !== expectedExecutionGeneration) {
            return {
              ok: false,
              storedV1,
              storedV2,
              header,
              stored,
              headerStatus,
              headerGeneration,
              headerGuardedId,
              snapshotStatus,
              snapshotGeneration,
              snapshotGuardedId,
            };
          }
          if (
            expectedGuardedOnlySnapshotId !== undefined &&
            record.guardedOnlySnapshotId !== expectedGuardedOnlySnapshotId
          ) {
            return {
              ok: false,
              storedV1,
              storedV2,
              header,
              stored,
              headerStatus,
              headerGeneration,
              headerGuardedId,
              snapshotStatus,
              snapshotGeneration,
              snapshotGuardedId,
            };
          }
        }
        return {
          ok: true,
          storedV1,
          storedV2,
          header,
          stored,
          headerStatus,
          headerGeneration,
          headerGuardedId,
          snapshotStatus,
          snapshotGeneration,
          snapshotGuardedId,
        };
      };
      const first = checkDeleteGuards();
      if (!first.ok) return;
      // Re-assert fence, record identity, and guarded property values in case any caller accessor
      // mutated a row, header/snapshot field in place, or ownership synchronously during evaluation.
      this.assertFence(fence, runId, 'deleteWorkflowRunById');
      const second = checkDeleteGuards();
      if (
        !second.ok ||
        (storageVersion !== 2 &&
          (second.storedV1 !== first.storedV1 ||
            second.stored !== first.stored ||
            second.snapshotStatus !== first.snapshotStatus ||
            second.snapshotGeneration !== first.snapshotGeneration ||
            second.snapshotGuardedId !== first.snapshotGuardedId)) ||
        (storageVersion !== 1 &&
          (second.storedV2 !== first.storedV2 ||
            second.header !== first.header ||
            second.headerStatus !== first.headerStatus ||
            second.headerGeneration !== first.headerGeneration ||
            second.headerGuardedId !== first.headerGuardedId))
      ) {
        return;
      }
      // Verify live map entries, their live nested snapshot/header references, and the fence once
      // more AFTER the second guard read completed, in case an accessor replaced a row, swapped
      // `storedV2.header` / `storedV1.snapshot` in place, or revoked ownership during evaluation.
      this.assertFence(fence, runId, 'deleteWorkflowRunById');
      const liveV1 = storageVersion === 2 ? undefined : this.db.workflows.get(key);
      const liveV2 = storageVersion === 1 ? undefined : this.db.workflowRunHeaders.get(key);
      if (
        (storageVersion !== 2 && (liveV1 !== second.storedV1 || liveV1?.snapshot !== second.stored)) ||
        (storageVersion !== 1 && (liveV2 !== second.storedV2 || liveV2?.header !== second.header))
      ) {
        return;
      }
    }
    if (storageVersion !== 2 && this.deleteWorkflowRunRecord(workflowName, runId)) this.bumpParentRevision(key);
    if (storageVersion === 1) return;
    this.detachStateChildren(workflowName, runId);
    this.db.workflowRunHeaders.delete(key);
    this.db.workflowRunEntries.delete(key);
  }
}
