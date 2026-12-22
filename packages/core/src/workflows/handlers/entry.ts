import type { ActorSignal } from '../../auth/ee';
import type { RequestContext } from '../../di';
import { getErrorFromUnknown } from '../../error';
import type { SerializedError } from '../../error';
import type { PubSub } from '../../events/pubsub';
import { SpanType, createObservabilityContext, resolveObservabilityContext } from '../../observability';
import type { ObservabilityContext } from '../../observability';
import { WORKFLOW_LIFECYCLE_OUTBOX_LIMIT } from '../../storage/domains/workflows/resume';
import { WORKFLOW_RUN_STATUSES } from '../../storage/domains/workflows/run-statuses';
import type { PersistWorkflowStepUpdateResult } from '../../storage/types';
import { WorkflowCancelRequestedError } from '../cancel-request';
import { WORKFLOW_CANCELLED_SYMBOL } from '../constants';
import type { DefaultExecutionEngine } from '../default';
import { workflowChildTermination as workflowTermination } from '../execution-outcome';
import {
  publishWorkflowLifecycleEvent,
  requireWorkflowExecutionGeneration,
  workflowLifecycleEventsAreSuppressed,
} from '../lifecycle-events';
import type { WorkflowLifecycleEvent } from '../lifecycle-events';
import { isNestedResultStatus } from '../nested-run-recovery';
import type { RunJournal } from '../run-journal';
import type {
  EntryExecutionResult,
  ExecutionContext,
  OutputWriter,
  RestartExecutionParams,
  SerializedStepFlowEntry,
  StepFailure,
  StepFlowEntry,
  StepResult,
  TimeTravelExecutionParams,
  WorkflowOptions,
  WorkflowRunStatus,
  WorkflowRunState,
} from '../types';
import { getSingleStepEntryId, isSingleStepEntry } from '../utils';
import { getControlFlowIdentityAttributes, getControlFlowSpanName } from './control-flow';
import { admitStepResultPublication } from './step';

function publishStepEvent(
  engine: DefaultExecutionEngine,
  pubsub: PubSub,
  ...args: Parameters<PubSub['publish']>
): Promise<void> {
  return engine.options.emitStepEvents === false ? Promise.resolve() : pubsub.publish(...args);
}

type LifecyclePayloadKey = 'output' | 'suspendPayload' | 'error';

type LifecyclePayloadBaseline = {
  type: WorkflowLifecycleEvent['type'];
  stepId: string;
  stepCallId: string;
  stepAttempt: number;
  payloadKey: LifecyclePayloadKey;
  eventHasPayload: boolean;
  eventPayload: unknown;
  contextHasPayload: boolean;
  contextPayload: unknown;
};

export function cloneLifecyclePayload(value: unknown, seen: WeakMap<object, object> = new WeakMap()): unknown {
  if (value === null || typeof value !== 'object') return value;

  const prior = seen.get(value);
  if (prior) return prior;

  const retainClone = (clone: object) => {
    seen.set(value, clone);
    return clone;
  };
  if (value instanceof Date) return retainClone(new Date(value.getTime()));
  if (value instanceof RegExp) return retainClone(new RegExp(value.source, value.flags));
  if (value instanceof URL) return retainClone(new URL(value.href));
  if (value instanceof ArrayBuffer) return retainClone(value.slice(0));
  if (ArrayBuffer.isView(value)) {
    const buffer = new ArrayBuffer(value.byteLength);
    new Uint8Array(buffer).set(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
    if (value instanceof DataView) return retainClone(new DataView(buffer));
    const View = value.constructor as new (buffer: ArrayBuffer) => ArrayBufferView;
    return retainClone(new View(buffer));
  }
  if (value instanceof Map) {
    const clone = new Map();
    seen.set(value, clone);
    for (const [key, entryValue] of value) {
      clone.set(cloneLifecyclePayload(key, seen), cloneLifecyclePayload(entryValue, seen));
    }
    return clone;
  }
  if (value instanceof Set) {
    const clone = new Set();
    seen.set(value, clone);
    for (const entryValue of value) clone.add(cloneLifecyclePayload(entryValue, seen));
    return clone;
  }
  if (value instanceof Error) {
    const clone = new Error() as Error & Record<string, unknown>;
    delete clone.stack;
    Object.setPrototypeOf(clone, Object.getPrototypeOf(value));
    seen.set(value, clone);
    for (const key of Reflect.ownKeys(value)) {
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (!descriptor) continue;
      if (key === 'stack') {
        // Node's native Error stack accessor produces a new stack for the clone.
        // Materialize this one property so the original stack remains stable.
        Object.defineProperty(clone, key, {
          configurable: descriptor.configurable,
          enumerable: descriptor.enumerable,
          writable: true,
          value: cloneLifecyclePayload(Reflect.get(value, key), seen),
        });
      } else if ('value' in descriptor) {
        Object.defineProperty(clone, key, {
          ...descriptor,
          value: cloneLifecyclePayload(descriptor.value, seen),
          writable: true,
        });
      } else {
        Object.defineProperty(clone, key, descriptor);
      }
    }
    return clone;
  }
  if (Array.isArray(value)) {
    const clone: unknown[] = [];
    seen.set(value, clone);
    for (const entryValue of value) clone.push(cloneLifecyclePayload(entryValue, seen));
    return clone;
  }

  const clone = Object.create(Object.getPrototypeOf(value)) as Record<string, unknown>;
  seen.set(value, clone);
  for (const key of Object.keys(value)) {
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    if (!descriptor) continue;
    if ('value' in descriptor) {
      Object.defineProperty(clone, key, {
        configurable: true,
        enumerable: true,
        writable: true,
        value: cloneLifecyclePayload(descriptor.value, seen),
      });
    } else {
      Object.defineProperty(clone, key, descriptor);
    }
  }
  return clone;
}

function getErrorPropertyDescriptor(error: Error, key: 'name' | 'message'): PropertyDescriptor | undefined {
  let target: object | null = error;
  while (target) {
    const descriptor = Object.getOwnPropertyDescriptor(target, key);
    if (descriptor) return descriptor;
    target = Object.getPrototypeOf(target);
  }
  return undefined;
}

function errorPropertyDescriptorsEqual(
  left: PropertyDescriptor | undefined,
  right: PropertyDescriptor | undefined,
): boolean {
  if (!left || !right) return left === right;
  if ('value' in left || 'value' in right) {
    return 'value' in left && 'value' in right && Object.is(left.value, right.value);
  }
  return left.get === right.get && left.set === right.set;
}

function lifecyclePayloadKey(event: WorkflowLifecycleEvent): LifecyclePayloadKey | undefined {
  if (event.type === 'step.completed') return 'output';
  if (event.type === 'step.suspended') return 'suspendPayload';
  if (event.type === 'step.failed') return 'error';
  return undefined;
}

function captureLifecyclePayloadBaseline(snapshot: WorkflowRunState): LifecyclePayloadBaseline[] {
  return (snapshot.lifecycleOutbox ?? []).flatMap(event => {
    if (!('stepId' in event)) return [];
    const payloadKey = lifecyclePayloadKey(event);
    if (!payloadKey) return [];
    const eventRecord = event as unknown as Record<string, unknown>;
    const stepResult = snapshot.context?.[event.stepId] as Record<string, unknown> | undefined;
    return [
      {
        type: event.type,
        stepId: event.stepId,
        stepCallId: event.stepCallId,
        stepAttempt: event.stepAttempt,
        payloadKey,
        eventHasPayload: Object.hasOwn(event, payloadKey),
        eventPayload: cloneLifecyclePayload(eventRecord[payloadKey]),
        contextHasPayload: stepResult ? Object.hasOwn(stepResult, payloadKey) : false,
        contextPayload: cloneLifecyclePayload(stepResult?.[payloadKey]),
      },
    ];
  });
}

function lifecyclePayloadEquals(left: unknown, right: unknown, seen: WeakMap<object, object> = new WeakMap()): boolean {
  if (Object.is(left, right)) return true;
  if (left === null || right === null || typeof left !== 'object' || typeof right !== 'object') return false;

  const prior = seen.get(left);
  if (prior) return prior === right;
  seen.set(left, right);

  if (left instanceof Date || right instanceof Date) {
    return left instanceof Date && right instanceof Date && left.getTime() === right.getTime();
  }
  if (left instanceof RegExp || right instanceof RegExp) {
    return (
      left instanceof RegExp && right instanceof RegExp && left.source === right.source && left.flags === right.flags
    );
  }
  if (left instanceof URL || right instanceof URL) {
    return left instanceof URL && right instanceof URL && left.href === right.href;
  }
  if (left instanceof Map || right instanceof Map) {
    if (!(left instanceof Map) || !(right instanceof Map) || left.size !== right.size) return false;
    const leftEntries = [...left.entries()];
    const rightEntries = [...right.entries()];
    return leftEntries.every(
      ([key, value], index) =>
        lifecyclePayloadEquals(key, rightEntries[index]?.[0], seen) &&
        lifecyclePayloadEquals(value, rightEntries[index]?.[1], seen),
    );
  }
  if (left instanceof Set || right instanceof Set) {
    if (!(left instanceof Set) || !(right instanceof Set) || left.size !== right.size) return false;
    const rightValues = [...right.values()];
    return [...left.values()].every((value, index) => lifecyclePayloadEquals(value, rightValues[index], seen));
  }
  if (left instanceof ArrayBuffer || right instanceof ArrayBuffer) {
    if (!(left instanceof ArrayBuffer) || !(right instanceof ArrayBuffer) || left.byteLength !== right.byteLength) {
      return false;
    }
    return new Uint8Array(left).every((value, index) => value === new Uint8Array(right)[index]);
  }
  if (ArrayBuffer.isView(left) || ArrayBuffer.isView(right)) {
    if (!ArrayBuffer.isView(left) || !ArrayBuffer.isView(right) || left.byteLength !== right.byteLength) return false;
    const leftBytes = new Uint8Array(left.buffer, left.byteOffset, left.byteLength);
    const rightBytes = new Uint8Array(right.buffer, right.byteOffset, right.byteLength);
    return leftBytes.every((value, index) => value === rightBytes[index]);
  }
  if (left instanceof Error || right instanceof Error) {
    if (!(left instanceof Error) || !(right instanceof Error)) return false;
    if (Object.getPrototypeOf(left) !== Object.getPrototypeOf(right)) return false;
    if (
      !errorPropertyDescriptorsEqual(
        getErrorPropertyDescriptor(left, 'name'),
        getErrorPropertyDescriptor(right, 'name'),
      ) ||
      !errorPropertyDescriptorsEqual(
        getErrorPropertyDescriptor(left, 'message'),
        getErrorPropertyDescriptor(right, 'message'),
      ) ||
      Reflect.get(left, 'stack') !== Reflect.get(right, 'stack')
    ) {
      return false;
    }

    const leftKeys = Reflect.ownKeys(left);
    const rightKeys = Reflect.ownKeys(right);
    if (leftKeys.length !== rightKeys.length || leftKeys.some(key => !rightKeys.includes(key))) return false;
    return leftKeys.every(key => {
      const leftDescriptor = Object.getOwnPropertyDescriptor(left, key);
      const rightDescriptor = Object.getOwnPropertyDescriptor(right, key);
      if (!leftDescriptor || !rightDescriptor) return false;
      if (leftDescriptor.enumerable !== rightDescriptor.enumerable) return false;
      // The clone intentionally materializes the native stack accessor. Its
      // value was compared above, so the descriptor representation is not
      // evidence that lifecycle data changed.
      if (key === 'stack') return true;
      if ('value' in leftDescriptor || 'value' in rightDescriptor) {
        return (
          'value' in leftDescriptor &&
          'value' in rightDescriptor &&
          lifecyclePayloadEquals(leftDescriptor.value, rightDescriptor.value, seen)
        );
      }
      return leftDescriptor.get === rightDescriptor.get && leftDescriptor.set === rightDescriptor.set;
    });
  }
  if (Array.isArray(left) || Array.isArray(right)) {
    return (
      Array.isArray(left) &&
      Array.isArray(right) &&
      left.length === right.length &&
      left.every((value, index) => lifecyclePayloadEquals(value, right[index], seen))
    );
  }

  const leftRecord = left as Record<string, unknown>;
  const rightRecord = right as Record<string, unknown>;
  const leftPrototype = Object.getPrototypeOf(left);
  const rightPrototype = Object.getPrototypeOf(right);
  const supportedRecordPrototype = (prototype: object | null) => prototype === null || prototype === Object.prototype;
  if (
    leftPrototype !== rightPrototype &&
    (!supportedRecordPrototype(leftPrototype) || !supportedRecordPrototype(rightPrototype))
  ) {
    return false;
  }
  const leftKeys = Object.keys(leftRecord);
  const rightKeys = Object.keys(rightRecord);
  return (
    leftKeys.length === rightKeys.length &&
    leftKeys.every(
      key => Object.hasOwn(rightRecord, key) && lifecyclePayloadEquals(leftRecord[key], rightRecord[key], seen),
    )
  );
}

/**
 * A canonical step event without its payload. A storage v2 run calls `pruneSnapshot` only once it
 * finished, so a payload published before that would carry what the hook may remove.
 */
function omitLifecyclePayload(event: WorkflowLifecycleEvent): WorkflowLifecycleEvent {
  const payloadKey = lifecyclePayloadKey(event);
  return payloadKey ? ({ ...event, [payloadKey]: undefined } as WorkflowLifecycleEvent) : event;
}

function getPrunedLifecycleEvents(
  snapshot: WorkflowRunState,
  baseline: LifecyclePayloadBaseline[],
): WorkflowLifecycleEvent[] | undefined {
  if (!snapshot.lifecycleOutbox?.length) return undefined;
  return snapshot.lifecycleOutbox.map(event => {
    if (!('stepId' in event)) return event;
    const stepResult = snapshot.context?.[event.stepId] as Record<string, unknown> | undefined;
    const prunedPayload = (key: LifecyclePayloadKey) => {
      const original = baseline.find(
        candidate =>
          candidate.type === event.type &&
          candidate.stepId === event.stepId &&
          candidate.stepCallId === event.stepCallId &&
          candidate.stepAttempt === event.stepAttempt &&
          candidate.payloadKey === key,
      );
      const eventRecord = event as unknown as Record<string, unknown>;
      const eventHasPayload = Object.hasOwn(event, key);
      const contextHasPayload = stepResult ? Object.hasOwn(stepResult, key) : false;
      if (!original) return eventHasPayload ? eventRecord[key] : undefined;
      const eventWasExplicitlyPruned =
        eventHasPayload !== original.eventHasPayload ||
        !lifecyclePayloadEquals(eventRecord[key], original.eventPayload);
      const contextWasExplicitlyPruned =
        contextHasPayload !== original.contextHasPayload ||
        !lifecyclePayloadEquals(stepResult?.[key], original.contextPayload);
      if (contextWasExplicitlyPruned) {
        // A copied/serialized outbox can change representation without being
        // redacted. It must never restore data removed from the step context.
        // If both projections were changed differently, omit the payload:
        // neither projection is evidence that the other's removed data is safe.
        if (eventWasExplicitlyPruned && !lifecyclePayloadEquals(eventRecord[key], stepResult?.[key])) return undefined;
        return contextHasPayload ? stepResult?.[key] : undefined;
      }
      if (eventWasExplicitlyPruned) return eventHasPayload ? eventRecord[key] : undefined;
      return eventHasPayload ? eventRecord[key] : undefined;
    };
    if (event.type === 'step.completed') {
      const { output: _output, ...identity } = event;
      return { ...identity, output: prunedPayload('output') };
    }
    if (event.type === 'step.suspended') {
      const { suspendPayload: _suspendPayload, ...identity } = event;
      return { ...identity, suspendPayload: prunedPayload('suspendPayload') };
    }
    if (event.type === 'step.failed') {
      const { error: _error, ...identity } = event;
      const prunedError = prunedPayload('error');
      const error =
        prunedError instanceof Error
          ? getErrorFromUnknown(prunedError, { serializeStack: false }).toJSON()
          : prunedError;
      return { ...identity, error };
    }
    return event;
  });
}

/**
 * After resuming a single step within a parallel or conditional block, check whether
 * all relevant branch steps are now complete and build the appropriate block-level result.
 *
 * For parallel blocks every step must complete; for conditional blocks only the steps
 * that were actually executed (have entries in stepResults) are considered.
 */
function buildResumedBlockResult(
  entrySteps: StepFlowEntry[],
  stepResults: Record<string, StepResult<any, any, any, any>>,
  executionContext: ExecutionContext,
  opts?: { onlyExecutedSteps?: boolean },
): any {
  const stepsToCheck = opts?.onlyExecutedSteps
    ? entrySteps.filter(s => isSingleStepEntry(s) && stepResults[getSingleStepEntryId(s)] !== undefined)
    : entrySteps;

  const allComplete = stepsToCheck.every(s => {
    if (isSingleStepEntry(s)) {
      const r = stepResults[getSingleStepEntryId(s)];
      return r && r.status === 'success';
    }
    return true;
  });

  let result: any;
  if (allComplete) {
    result = {
      status: 'success',
      output: entrySteps.reduce((acc: Record<string, any>, s) => {
        if (isSingleStepEntry(s)) {
          const id = getSingleStepEntryId(s);
          const r = stepResults[id];
          if (r && r.status === 'success') {
            acc[id] = r.output;
          }
        }
        return acc;
      }, {}),
    };
  } else {
    // Check for failed steps before assuming suspended
    const failedStep = stepsToCheck.find(
      s => isSingleStepEntry(s) && stepResults[getSingleStepEntryId(s)]?.status === 'failed',
    );
    if (failedStep && isSingleStepEntry(failedStep)) {
      const failedResult = stepResults[getSingleStepEntryId(failedStep)] as StepFailure<any, any, any, any> | undefined;
      result = {
        status: 'failed',
        error: failedResult?.error ?? new Error('Workflow step failed after resume'),
        tripwire: failedResult?.tripwire,
      };
    } else {
      const stillSuspended = entrySteps.find(
        s => isSingleStepEntry(s) && stepResults[getSingleStepEntryId(s)]?.status === 'suspended',
      );
      const suspendData =
        stillSuspended && isSingleStepEntry(stillSuspended)
          ? stepResults[getSingleStepEntryId(stillSuspended)]?.suspendPayload
          : {};
      result = {
        status: 'suspended',
        payload: suspendData,
        suspendPayload: suspendData,
        suspendedAt: Date.now(),
      };
    }
  }

  if (result.status === 'suspended') {
    entrySteps.forEach((s, stepIndex) => {
      if (isSingleStepEntry(s) && stepResults[getSingleStepEntryId(s)]?.status === 'suspended') {
        executionContext.suspendedPaths[getSingleStepEntryId(s)] = [...executionContext.executionPath, stepIndex];
      }
    });
  }

  return result;
}

function getResumeStepPrevOutput({
  isResumedStep,
  stepId,
  stepResults,
  prevOutput,
}: {
  isResumedStep: boolean;
  stepId: string;
  stepResults: Record<string, StepResult<any, any, any, any>>;
  prevOutput: any;
}) {
  if (!isResumedStep) {
    return prevOutput;
  }

  const stepResult = stepResults[stepId];
  return stepResult && Object.prototype.hasOwnProperty.call(stepResult, 'payload') ? stepResult.payload : prevOutput;
}

export interface PersistStepUpdateParams {
  workflowId: string;
  runId: string;
  resourceId?: string;
  stepResults: Record<string, StepResult<any, any, any, any>>;
  serializedStepGraph: SerializedStepFlowEntry[];
  executionContext: ExecutionContext;
  workflowStatus: WorkflowRunStatus;
  result?: Record<string, any>;
  error?: SerializedError;
  requestContext: RequestContext;
  /**
   * Tracing context for span continuity during suspend/resume.
   * When provided, this will be persisted to the snapshot for use on resume.
   */
  tracingContext?: {
    traceId?: string;
    spanId?: string;
    parentSpanId?: string;
  };
  /**
   * Phase suffix appended to the durable operation ID to prevent duplicate
   * step IDs when persistStepUpdate is called multiple times for the same
   * execution path (e.g. 'start' before execution, 'entry-end' after).
   *
   * Every call site must pass a phase that is unique among the persists that
   * can run for one execution path in a single execution; otherwise replay
   * engines (Inngest) see duplicate step IDs. Optional only for backward
   * compatibility with external callers.
   */
  phase?: string;
  /** Canonical lifecycle events that must commit with this snapshot or not at all. */
  lifecycleEvents?: WorkflowLifecycleEvent[];
  /**
   * Persist the `running` update even if the last persisted status was `suspended`.
   * Used when a resumed step starts, so its resume data survives a crash mid-step.
   */
  recordResumedStepStart?: boolean;
  /**
   * Persist a resumed parallel/conditional block's `running` completion even when the last persisted
   * status is still `suspended`. A payload-free resume of a nested run re-enters the parent block
   * while the parent's snapshot is left `suspended` on purpose; this flag is set only once the block
   * has completed successfully, so the completion checkpoint lands without the nested re-entry itself
   * flipping the parent back to `running`.
   */
  recordResumedEntryCompletion?: boolean;
  /**
   * Storage v2: set by a step's start write, which can be in flight together with the start writes
   * of other steps of a parallel or branch block. Only these steps' results are written, and no
   * other write in flight may name them. Unset, the write sends every change.
   */
  stepIds?: string[];
  /**
   * Storage v2: set by a running foreach's progress write. The foreach's result differs from the
   * one it last wrote only by these indices' `metadata.foreachProgress` entries, so the journal can
   * send just those (see `RunJournal.write`).
   */
  foreachItems?: { stepId: string; indices: readonly number[] };
  /**
   * Storage v2: the journal of the execution this write belongs to, set by the engine's own writes,
   * which aren't made from one of the execution's entries. Unset, the write uses the journal of the
   * execution it is made from (see `getRunJournal`).
   */
  journal?: RunJournal;
  /**
   * Storage v2: set by the engine's last write of an execution. When the run finished, this write
   * prunes it (see `DefaultExecutionEngine.prunesLastWrite`).
   */
  lastWrite?: boolean;
  /**
   * Storage v2: the step results as the persistence predicate must see them (evicted results as
   * stubs), captured by the engine before it hydrated `stepResults` for the last write's prune.
   * Unset, the predicate sees `stepResults`.
   */
  predicateStepResults?: Record<string, StepResult<any, any, any, any>>;
}

// Every status but `canceled`, so only a persisted cancellation rejects the write.
// Terminal statuses stay writable because restart and time travel re-run finished runs.
const NOT_CANCELED_STATUSES = WORKFLOW_RUN_STATUSES.filter(
  (status): status is Exclude<WorkflowRunStatus, 'canceled'> => status !== 'canceled',
);

export async function isWorkflowRunCanceled(
  engine: DefaultExecutionEngine,
  workflowId: string,
  runId: string,
): Promise<boolean> {
  // These runs are never stored, so the read could only miss.
  if (engine.options?.localCancellationOnly) return false;
  try {
    const workflowsStore = await engine.mastra?.getStorage()?.getStore('workflows');
    const status = await workflowsStore?.loadWorkflowRunStatus({ workflowName: workflowId, runId });
    return status === 'canceled';
  } catch {
    return false;
  }
}

/** The run snapshot a step update stores, before `pruneSnapshot`. */
function buildStepSnapshot(engine: DefaultExecutionEngine, params: PersistStepUpdateParams): WorkflowRunState {
  const {
    runId,
    executionContext,
    workflowStatus,
    stepResults,
    serializedStepGraph,
    result,
    error,
    requestContext,
    tracingContext,
    lifecycleEvents,
  } = params;
  // Fork (PF-6182): the stored copy keeps only what the workflow's bound allows. Storage v2 writes this
  // snapshot without `pruneSnapshot` (which bounds it on v1) until the run finished.
  const bound = engine.options?.persistedRequestContext;
  const serializedRequestContext = engine.serializeRequestContext(requestContext);
  const requestContextObj = bound ? bound(serializedRequestContext) : serializedRequestContext;

  return {
    runId,
    parentWorkflow: executionContext.parentWorkflow,
    executionGeneration: executionContext.executionGeneration,
    lifecycleResumeAttempt: executionContext.lifecycleResumeAttempt,
    lifecycleStepStates: executionContext.lifecycleStepStates,
    status: workflowStatus,
    value: executionContext.state,
    context: stepResults as any,
    activePaths: executionContext.executionPath,
    stepExecutionPath: executionContext.stepExecutionPath,
    activeStepsPath: executionContext.activeStepsPath,
    serializedStepGraph,
    suspendedPaths: executionContext.suspendedPaths,
    waitingPaths: {},
    resumeLabels: executionContext.resumeLabels,
    result,
    error,
    requestContext: requestContextObj,
    timestamp: Date.now(),
    // Persist tracing context for span continuity on resume
    tracingContext,
    ...(lifecycleEvents && lifecycleEvents.length > 0 ? { lifecycleOutbox: lifecycleEvents } : {}),
  };
}

/**
 * What `pruneSnapshot` leaves of a finished storage v2 run. The hook gets its own copy, as on v1,
 * because the run's result still reads the live state and step results. A step result the hook didn't
 * change is returned as the original object, which the journal doesn't store again.
 */
function pruneFinishedSnapshot(
  prune: NonNullable<WorkflowOptions['pruneSnapshot']>,
  snapshot: WorkflowRunState,
  workflowStatus: WorkflowRunStatus,
): WorkflowRunState {
  const pruned = prune({ snapshot: cloneLifecyclePayload(snapshot) as WorkflowRunState, workflowStatus });
  const context = { ...pruned.context };
  for (const stepId of Object.keys(context)) {
    const original = snapshot.context[stepId];
    if (original !== undefined && storesTheSame(context[stepId], original)) context[stepId] = original;
  }
  return { ...pruned, context };
}

function storesTheSame(a: unknown, b: unknown): boolean {
  try {
    return JSON.stringify(a) === JSON.stringify(b);
  } catch {
    return false;
  }
}

export function prepareStepSnapshot(engine: DefaultExecutionEngine, params: PersistStepUpdateParams) {
  const { workflowStatus, lifecycleEvents } = params;
  const snapshot = buildStepSnapshot(engine, params);

  const lifecyclePayloadBaseline = engine.options?.pruneSnapshot ? captureLifecyclePayloadBaseline(snapshot) : [];
  const snapshotToPersist = engine.options?.pruneSnapshot
    ? engine.options.pruneSnapshot({ snapshot: cloneLifecyclePayload(snapshot) as WorkflowRunState, workflowStatus })
    : snapshot;
  const prunedLifecycleEvents = engine.options?.pruneSnapshot
    ? getPrunedLifecycleEvents(snapshotToPersist, lifecyclePayloadBaseline)
    : lifecycleEvents;
  const snapshotForPersistence = (() => {
    if (!lifecycleEvents?.length) return snapshotToPersist;
    const { lifecycleOutbox: _lifecycleOutbox, ...withoutUnprunedOutbox } = snapshotToPersist;
    return prunedLifecycleEvents?.length
      ? { ...withoutUnprunedOutbox, lifecycleOutbox: prunedLifecycleEvents }
      : withoutUnprunedOutbox;
  })();

  return { snapshot, snapshotForPersistence, prunedLifecycleEvents };
}

/**
 * Reads durable authority at a boundary that has no other check. Returns true
 * when the lineage must not continue into the boundary: another owner settled
 * it or a successor replaced it, or a cancel request targets this exact
 * lineage, in which case the run is also aborted.
 */
async function stopForDurableAuthority(
  engine: DefaultExecutionEngine,
  params: {
    workflowId: string;
    runId: string;
    executionContext: ExecutionContext;
    abortController: AbortController;
  },
): Promise<boolean> {
  const { executionContext } = params;
  if (executionContext.transientExecution || executionContext.executionGeneration === undefined) return false;
  const { disposition, cancelRequest } = await engine.readExecutionAuthority({
    workflowId: params.workflowId,
    runId: params.runId,
    executionGeneration: executionContext.executionGeneration,
    lifecycleResumeAttempt: executionContext.lifecycleResumeAttempt,
  });
  if (cancelRequest) params.abortController.abort(new WorkflowCancelRequestedError(cancelRequest));
  return disposition !== undefined || cancelRequest !== undefined;
}

export async function persistStepUpdate(
  engine: DefaultExecutionEngine,
  params: PersistStepUpdateParams,
): Promise<PersistWorkflowStepUpdateResult | void> {
  const {
    workflowId,
    runId,
    resourceId,
    stepResults,
    executionContext,
    workflowStatus,
    phase,
    lifecycleEvents,
    recordResumedStepStart,
    recordResumedEntryCompletion,
    stepIds,
    foreachItems,
  } = params;

  // A transient run is a per-execution decision. The workflow-level callback
  // may still describe the durable fallback used by explicit/custom run IDs,
  // so do not consult it for this execution.
  if (executionContext.transientExecution) {
    return;
  }

  const operationId = `workflow.${workflowId}.run.${runId}.path.${JSON.stringify(executionContext.executionPath)}.stepUpdate${phase ? `.${phase}` : ''}`;

  // A run-scoped override (e.g. the transient per-chunk runs of a workflow used as an
  // agent output processor, #19605) wins over the workflow-wide option and is always
  // evaluated durably because callers may provide an arbitrary predicate.
  const runPersistenceOverride = engine.getRunPersistenceOverride(runId);
  const persistencePredicate = runPersistenceOverride ?? engine.options?.shouldPersistSnapshot;
  const evaluateBeforeDurableOperation =
    engine.options?.evaluatePersistencePredicateBeforeDurableOperation && !runPersistenceOverride;

  const predicateStepResults = params.predicateStepResults ?? stepResults;
  if (
    evaluateBeforeDurableOperation &&
    !persistencePredicate?.({ stepResults: predicateStepResults, workflowStatus })
  ) {
    return;
  }

  const write = async (): Promise<PersistWorkflowStepUpdateResult | void> => {
    if (
      !evaluateBeforeDurableOperation &&
      !persistencePredicate?.({ stepResults: predicateStepResults, workflowStatus })
    ) {
      return;
    }

    // Guard: never overwrite a `suspended` / `paused` snapshot with a later
    // `running` update from the same run. During resume the loop transitions
    // suspended → running mid-execution, and any step-update write would
    // otherwise clobber the suspend record before the resume actually
    // completes. The engine tracks its own last-persisted status for this
    // run (process-local) so we don't need an extra storage read per step.
    if (workflowStatus === 'running' && !recordResumedStepStart && !recordResumedEntryCompletion) {
      const lastPersisted = engine.getLastPersistedStatus(runId);
      if (lastPersisted === 'suspended' || lastPersisted === 'paused') {
        return;
      }
    }

    // A run canceled from another process must not be overwritten. Storage v2 stores and v1 stores
    // that support it reject the write atomically; other v1 stores get a status read first.
    const guardCancellation = workflowStatus !== 'canceled' && engine.honorsStoredCancellation(runId);
    const journal = params.journal ?? engine.getRunJournal(runId);
    if (journal) {
      const prune =
        params.lastWrite && engine.prunesLastWrite(journal, workflowStatus) ? engine.options.pruneSnapshot : undefined;
      // The hook reads every result, so the evicted ones are loaded first. A pruned copy of a stub
      // isn't a stub, and writing it would replace the stored result with its summary.
      if (prune) await journal.hydrate(stepResults);
      // The step entries of this write are its durable evidence, so it stores no lifecycle outbox.
      const snapshot = buildStepSnapshot(engine, { ...params, lifecycleEvents: undefined });
      const written = await journal.write({
        resourceId,
        snapshot: prune ? pruneFinishedSnapshot(prune, snapshot, workflowStatus) : snapshot,
        stepIds,
        foreachItems,
        ...(guardCancellation ? { expectedStatus: NOT_CANCELED_STATUSES } : {}),
      });
      // Not recorded as this engine's last persisted status: another owner wrote `canceled`, and
      // `readExecutionAuthority` must keep telling that apart from this engine's own write.
      if (!written) return { status: 'finalized', disposition: 'canceled' };
      engine.setLastPersistedStatus(runId, workflowStatus);
      return {
        status: 'persisted',
        ...(lifecycleEvents?.length
          ? {
              acceptedEvents: engine.options?.pruneSnapshot
                ? lifecycleEvents.map(omitLifecyclePayload)
                : lifecycleEvents,
            }
          : {}),
      };
    }
    const endsLoopIteration =
      executionContext.parentWorkflow?.iterationCount !== undefined && isNestedResultStatus(workflowStatus);
    // The row of an ended iteration stays `running`, so a policy that declines `running` doesn't get
    // it either. A run that needs its result stored has an override.
    if (
      endsLoopIteration &&
      !runPersistenceOverride &&
      !persistencePredicate?.({ stepResults: predicateStepResults, workflowStatus: 'running' })
    ) {
      return;
    }
    const {
      snapshot,
      snapshotForPersistence: preparedSnapshot,
      prunedLifecycleEvents,
    } = prepareStepSnapshot(engine, params);
    const snapshotForPersistence: WorkflowRunState = endsLoopIteration
      ? {
          ...preparedSnapshot,
          status: 'running',
          endedIteration: { status: workflowStatus, executionGeneration: executionContext.executionGeneration },
        }
      : preparedSnapshot;
    const workflowsStore = await engine.mastra?.getStorage()?.getStore('workflows');
    const resumeCapabilities = workflowsStore?.getWorkflowResumeCapabilities();
    if (
      workflowsStore &&
      executionContext.resumeOperationHash !== undefined &&
      (resumeCapabilities?.atomicResumeVersion !== 1 || resumeCapabilities.fencedStepUpdateVersion !== 1)
    ) {
      throw new Error(
        `Workflow storage for ${workflowId}/${runId} does not support atomic resume admission and fenced resumed step updates`,
      );
    }
    if (workflowsStore && resumeCapabilities?.fencedStepUpdateVersion !== 1) {
      // Compatibility path for custom adapters which do not implement the
      // storage-locked step mutation. Capability-enabled adapters keep every
      // write, including ordinary default resumes, behind that mutation lock.
      const authoritativeSnapshot = await workflowsStore.loadWorkflowSnapshot({ workflowName: workflowId, runId });
      if (
        authoritativeSnapshot &&
        authoritativeSnapshot.executionGeneration !== executionContext.executionGeneration &&
        authoritativeSnapshot.executionGeneration !== undefined &&
        executionContext.executionGeneration !== undefined
      ) {
        return { status: 'stale_execution', disposition: 'superseded' };
      }
      if (
        authoritativeSnapshot &&
        (authoritativeSnapshot.status === 'success' ||
          authoritativeSnapshot.status === 'failed' ||
          authoritativeSnapshot.status === 'canceled' ||
          authoritativeSnapshot.status === 'tripwire' ||
          authoritativeSnapshot.status === 'bailed' ||
          authoritativeSnapshot.status === 'skipped')
      ) {
        return { status: 'finalized', disposition: authoritativeSnapshot.status };
      }
      const authoritativeMetadata = authoritativeSnapshot
        ? Object.fromEntries(
            Object.entries(authoritativeSnapshot).filter(
              ([key]) =>
                !(key in snapshotForPersistence) && (!engine.options?.pruneSnapshot || key !== 'lifecycleOutbox'),
            ),
          )
        : {};
      const legacyLifecycleOutbox = engine.options?.pruneSnapshot
        ? prunedLifecycleEvents
        : prunedLifecycleEvents?.length
          ? [...(authoritativeSnapshot?.lifecycleOutbox ?? []), ...prunedLifecycleEvents].slice(
              -WORKFLOW_LIFECYCLE_OUTBOX_LIMIT,
            )
          : authoritativeSnapshot?.lifecycleOutbox;
      const atomicGuard = guardCancellation && !!workflowsStore.supportsGuardedSnapshotWrites?.();
      const written = await workflowsStore.persistWorkflowSnapshot({
        ...(atomicGuard ? { expectedStatus: NOT_CANCELED_STATUSES } : {}),
        workflowName: workflowId,
        runId,
        resourceId,
        snapshot: {
          ...snapshotForPersistence,
          ...authoritativeMetadata,
          resourceId: authoritativeSnapshot?.resourceId ?? resourceId,
          resumeCheckpoint: authoritativeSnapshot?.resumeCheckpoint,
          resumeResultReceipt: authoritativeSnapshot?.resumeResultReceipt,
          resumeRollbackReceipt: authoritativeSnapshot?.resumeRollbackReceipt,
          executionGeneration: snapshot.executionGeneration,
          lifecycleResumeAttempt: snapshot.lifecycleResumeAttempt,
          lifecycleStepStates: snapshot.lifecycleStepStates,
          ...(lifecycleEvents?.length ? { lifecycleOutbox: legacyLifecycleOutbox } : {}),
        },
      });
      if (atomicGuard && written === false) {
        return { status: 'finalized', disposition: 'canceled' };
      }
      engine.setLastPersistedStatus(runId, workflowStatus);
      return {
        status: 'persisted',
        ...(lifecycleEvents?.length ? { acceptedEvents: prunedLifecycleEvents ?? [] } : {}),
      };
    }

    const stepUpdate = {
      workflowName: workflowId,
      runId,
      resourceId,
      expectedResumeOperationHash: executionContext.resumeOperationHash,
      expectedExecutionGeneration: executionContext.executionGeneration,
      expectedLifecycleResumeAttempt: executionContext.lifecycleResumeAttempt,
      snapshot: snapshotForPersistence,
      lifecycleEvents: prunedLifecycleEvents,
      retainExistingLifecycleOutbox: engine.options?.pruneSnapshot === undefined,
    };
    let persisted = await workflowsStore?.persistWorkflowStepUpdate(stepUpdate);
    // A lifetime-bound step update never recreates a missing row (PF-4385 tombstone). A run
    // whose persistence predicate rejects both `pending` and `running` (for example a
    // suspended-only workflow) was never admitted with a row, so its first persisted state
    // creates it. That applies only to the run's first admission (`Run.start`) that this
    // engine has never persisted: a resume, restart or time travel (even in a fresh process),
    // or a run whose row this engine wrote and that was since deleted, stays fenced (PF-6186).
    if (
      persisted?.status === 'missing_run' &&
      executionContext.firstAdmission === true &&
      engine.getLastPersistedStatus(runId) === undefined &&
      !persistencePredicate?.({ stepResults: {}, workflowStatus: 'pending' }) &&
      !persistencePredicate?.({ stepResults, workflowStatus: 'running' })
    ) {
      persisted = await workflowsStore?.persistWorkflowStepUpdate({
        ...stepUpdate,
        expectedExecutionGeneration: undefined,
        expectedLifecycleResumeAttempt: undefined,
      });
    }
    if (persisted?.status === 'unsupported') {
      throw new Error(`Workflow storage for ${workflowId}/${runId} does not support fenced workflow step updates`);
    }
    if (persisted?.status === 'invalid_snapshot') {
      throw new Error(`Workflow storage rejected an invalid step snapshot for ${workflowId}/${runId}`);
    }
    if (persisted?.status === 'persisted') {
      engine.setLastPersistedStatus(runId, workflowStatus);
      if (lifecycleEvents?.length && persisted.acceptedEvents === undefined) {
        return { ...persisted, acceptedEvents: prunedLifecycleEvents ?? [] };
      }
    }
    return persisted;
  };

  return engine.wrapDurableOperation(operationId, () =>
    // Engines that replay memoized durable operations (Inngest) record each write as its own
    // durable step, so only the in-process engine needs writes kept in call order.
    engine.requiresDurableContextSerialization() ? write() : engine.serializeSnapshotWrite(runId, write),
  );
}

export interface ExecuteEntryParams extends ObservabilityContext {
  workflowId: string;
  runId: string;
  resourceId?: string;
  entry: StepFlowEntry;
  prevStep: StepFlowEntry;
  serializedStepGraph: SerializedStepFlowEntry[];
  stepResults: Record<string, StepResult<any, any, any, any>>;
  restart?: RestartExecutionParams;
  timeTravel?: TimeTravelExecutionParams;
  resume?: {
    steps: string[];
    stepResults: Record<string, StepResult<any, any, any, any>>;
    resumePayload: any;
    resumePath: number[];
    forEachIndex?: number;
  };
  executionContext: ExecutionContext;
  pubsub: PubSub;
  abortController: AbortController;
  requestContext: RequestContext;
  actor?: ActorSignal;
  outputWriter?: OutputWriter;
  disableScorers?: boolean;
  perStep?: boolean;
}

export async function executeEntry(
  engine: DefaultExecutionEngine,
  params: ExecuteEntryParams,
): Promise<EntryExecutionResult> {
  const { entry, resume, executionContext, workflowId, runId } = params;
  if (!resume?.resumePath?.length || (entry.type !== 'parallel' && entry.type !== 'conditional'))
    return executeEntryBody(engine, params);

  // Resume selects the suspended branch directly; it does not re-evaluate conditions
  // or re-run completed branches. This invocation still owns a new block execution.
  const context = resolveObservabilityContext(params);
  const operationId = `workflow.${workflowId}.run.${runId}.${entry.type}.${executionContext.executionPath.join('-')}.resume.span`;
  const span = await engine.createChildSpan({
    parentSpan: context.tracingContext.currentSpan,
    operationId: `${operationId}.start`,
    options: {
      type: entry.type === 'parallel' ? SpanType.WORKFLOW_PARALLEL : SpanType.WORKFLOW_CONDITIONAL,
      name: getControlFlowSpanName(entry, `${entry.type}: resumed branch`),
      outcome: null,
      attributes: getControlFlowIdentityAttributes(entry),
      tracingPolicy: engine.options?.tracingPolicy,
    },
    executionContext,
  });
  try {
    const result = await executeEntryBody(engine, { ...params, ...createObservabilityContext({ currentSpan: span }) });
    const settled = result.result;
    const termination = workflowTermination(settled, params.abortController.signal);
    if (settled.status === 'failed')
      await engine.errorChildSpan({
        span,
        operationId: `${operationId}.error`,
        errorOptions: { ...termination, error: getErrorFromUnknown(settled.error) },
      });
    else await engine.endChildSpan({ span, operationId: `${operationId}.end`, endOptions: termination });
    return result;
  } catch (error) {
    await engine.errorChildSpan({
      span,
      operationId: `${operationId}.error`,
      errorOptions: { ...workflowTermination({ status: 'failed', error }), error: getErrorFromUnknown(error) },
    });
    throw error;
  }
}

async function executeEntryBody(
  engine: DefaultExecutionEngine,
  params: ExecuteEntryParams,
): Promise<EntryExecutionResult> {
  const {
    workflowId,
    runId,
    resourceId,
    entry: rawEntry,
    prevStep,
    serializedStepGraph,
    stepResults,
    restart,
    timeTravel,
    resume,
    executionContext,
    pubsub,
    abortController,
    requestContext,
    actor,
    outputWriter,
    disableScorers,
    perStep,
    ...rest
  } = params;
  const observabilityContext = resolveObservabilityContext(rest);
  const suppressLifecycleEvents = workflowLifecycleEventsAreSuppressed(pubsub);

  const entry = rawEntry;

  const prevOutput = engine.getStepOutput(stepResults, prevStep);
  let execResults: any;
  let entryRequestContext: Record<string, any> | undefined;
  // Set by a resumed parallel/conditional block once it has completed successfully. The block's
  // `running` completion write may then land even though the last persisted status is still
  // `suspended` — e.g. a payload-free resume of a nested run re-enters the parent block while
  // leaving the parent snapshot `suspended` on purpose (issue #31873).
  let resumedEntryCompleted = false;
  // Canonical events that wait for this entry's own write, which stores what they announce.
  let entryEvents: WorkflowLifecycleEvent[] = [];

  if (isSingleStepEntry(entry)) {
    // The engine dispatches by step type: a plain `step` runs as-is, while the
    // declarative `agent` / `tool` / `mapping` variants each have their own
    // execute method that resolves and runs the step. Resume bookkeeping keys
    // off the entry id and is shared across all single-step kinds.
    const stepId = getSingleStepEntryId(entry);
    const isResumedStep = resume?.steps?.includes(stepId) ?? false;
    // On crash-restart the running snapshot preserved this step's own payload
    // (pruneRunningHistory exempts active steps), while terminal predecessors may
    // have had fields like messageListState pruned. Prefer the step's recorded
    // payload over the predecessor's pruned output. See #22636.
    const isRestartedActiveStep = Boolean(restart?.activeStepsPath?.[stepId]);
    if (!isResumedStep) {
      executionContext.stepExecutionPath?.push(stepId);
    }
    const stepPrevOutput = getResumeStepPrevOutput({
      isResumedStep: isResumedStep || isRestartedActiveStep,
      stepId,
      stepResults,
      prevOutput,
    });
    const singleStepParams = {
      workflowId,
      runId,
      resourceId,
      stepResults,
      executionContext,
      timeTravel,
      restart,
      resume,
      prevOutput: stepPrevOutput,
      ...observabilityContext,
      pubsub,
      abortController,
      requestContext,
      actor,
      outputWriter,
      disableScorers,
      serializedStepGraph,
      perStep,
    };
    const stepExecResult =
      entry.type === 'step'
        ? await engine.executeStep({ ...singleStepParams, step: entry.step })
        : entry.type === 'agent'
          ? await engine.executeAgent({ ...singleStepParams, entry })
          : entry.type === 'tool'
            ? await engine.executeTool({ ...singleStepParams, entry })
            : entry.type === 'classifier'
              ? await engine.executeClassifier({ ...singleStepParams, entry })
              : await engine.executeMapping({ ...singleStepParams, entry });

    // Extract result and apply context changes
    execResults = stepExecResult.result;
    engine.applyMutableContext(executionContext, stepExecResult.mutableContext);
    Object.assign(stepResults, stepExecResult.stepResults);
    entryRequestContext = stepExecResult.requestContext;
  } else if (resume?.resumePath?.length && entry.type === 'parallel') {
    const idx = resume.resumePath.shift();
    const resumedStepResult = await executeEntry(engine, {
      workflowId,
      runId,
      resourceId,
      entry: entry.steps[idx!]!,
      prevStep,
      serializedStepGraph,
      stepResults,
      resume,
      executionContext: {
        transientExecution: executionContext.transientExecution,
        executionGeneration: executionContext.executionGeneration,
        lifecycleResumeAttempt: executionContext.lifecycleResumeAttempt,
        lifecycleStepStates: executionContext.lifecycleStepStates,
        workflowId,
        runId,
        parentWorkflow: executionContext.parentWorkflow,
        executionPath: [...executionContext.executionPath, idx!],
        stepExecutionPath: executionContext.stepExecutionPath ? [...executionContext.stepExecutionPath] : undefined,
        suspendedPaths: executionContext.suspendedPaths,
        resumeLabels: executionContext.resumeLabels,
        retryConfig: executionContext.retryConfig,
        activeStepsPath: executionContext.activeStepsPath,
        state: executionContext.state,
      },
      ...observabilityContext,
      pubsub,
      abortController,
      requestContext,
      actor,
      outputWriter,
      disableScorers,
      perStep,
    });

    // Apply context changes from resumed step
    engine.applyMutableContext(executionContext, resumedStepResult.mutableContext);
    Object.assign(stepResults, resumedStepResult.stepResults);

    execResults = buildResumedBlockResult(entry.steps, stepResults, executionContext);

    // Keep the resumed step's context for the shared entry tail below. Returning the
    // block's result here used to skip that tail, so the resumed block never persisted
    // its own completion and a restart replayed it (issue #31873).
    entryRequestContext = resumedStepResult.requestContext;
    resumedEntryCompleted = execResults.status === 'success';
  } else if (entry.type === 'parallel') {
    execResults = await engine.executeParallel({
      workflowId,
      runId,
      resourceId,
      entry,
      prevStep,
      stepResults,
      serializedStepGraph,
      timeTravel,
      restart,
      resume,
      executionContext,
      ...observabilityContext,
      pubsub,
      abortController,
      requestContext,
      outputWriter,
      disableScorers,
      perStep,
    });
  } else if (resume?.resumePath?.length && entry.type === 'conditional') {
    // Resume-aware handling for conditional entries: skip condition re-evaluation
    // and go directly to the branch step identified by the resume path.
    // This mirrors the parallel resume handling above.
    const idx = resume.resumePath.shift();
    const branchStep = entry.steps[idx!]!;

    let branchResult: EntryExecutionResult;

    if (branchStep.type !== 'step' || engine.getRunJournal(runId)) {
      // Through executeEntry for nested block types (parallel, conditional, etc.). Storage v2 takes a
      // plain step this way too, like a resumed parallel branch, so its result is written when it ends.
      branchResult = await executeEntry(engine, {
        workflowId,
        runId,
        resourceId,
        entry: branchStep,
        prevStep,
        serializedStepGraph,
        stepResults,
        resume,
        executionContext: {
          transientExecution: executionContext.transientExecution,
          executionGeneration: executionContext.executionGeneration,
          lifecycleResumeAttempt: executionContext.lifecycleResumeAttempt,
          lifecycleStepStates: executionContext.lifecycleStepStates,
          workflowId,
          runId,
          parentWorkflow: executionContext.parentWorkflow,
          executionPath: [...executionContext.executionPath, idx!],
          stepExecutionPath: executionContext.stepExecutionPath ? [...executionContext.stepExecutionPath] : undefined,
          suspendedPaths: executionContext.suspendedPaths,
          resumeLabels: executionContext.resumeLabels,
          retryConfig: executionContext.retryConfig,
          activeStepsPath: executionContext.activeStepsPath,
          state: executionContext.state,
        },
        ...observabilityContext,
        pubsub,
        abortController,
        requestContext,
        actor,
        outputWriter,
        disableScorers,
        perStep,
      });
    } else {
      const resumePrevOutput = getResumeStepPrevOutput({
        isResumedStep: true,
        stepId: branchStep.step.id,
        stepResults,
        prevOutput,
      });

      branchResult = await engine.executeStep({
        workflowId,
        runId,
        resourceId,
        step: branchStep.step,
        prevOutput: resumePrevOutput,
        stepResults,
        serializedStepGraph,
        resume,
        restart,
        timeTravel,
        executionContext: {
          transientExecution: executionContext.transientExecution,
          executionGeneration: executionContext.executionGeneration,
          lifecycleResumeAttempt: executionContext.lifecycleResumeAttempt,
          lifecycleStepStates: executionContext.lifecycleStepStates,
          workflowId,
          runId,
          parentWorkflow: executionContext.parentWorkflow,
          executionPath: [...executionContext.executionPath, idx!],
          stepExecutionPath: executionContext.stepExecutionPath ? [...executionContext.stepExecutionPath] : undefined,
          suspendedPaths: executionContext.suspendedPaths,
          resumeLabels: executionContext.resumeLabels,
          retryConfig: executionContext.retryConfig,
          activeStepsPath: executionContext.activeStepsPath,
          state: executionContext.state,
        },
        ...observabilityContext,
        pubsub,
        abortController,
        requestContext,
        actor,
        outputWriter,
        disableScorers,
        perStep,
      });
    }

    // Apply context changes from resumed step
    engine.applyMutableContext(executionContext, branchResult.mutableContext);
    Object.assign(stepResults, branchResult.stepResults);

    // For conditionals, only check steps that were actually executed (have results).
    // Branches whose conditions were false during initial execution should be ignored.
    execResults = buildResumedBlockResult(entry.steps, stepResults, executionContext, { onlyExecutedSteps: true });

    // Same as the parallel resume branch above: fall through to the shared entry tail
    // so the resumed block persists its own completion (issue #31873).
    entryRequestContext = branchResult.requestContext;
    resumedEntryCompleted = execResults.status === 'success';
  } else if (entry.type === 'conditional') {
    execResults = await engine.executeConditional({
      workflowId,
      runId,
      resourceId,
      entry,
      prevOutput,
      stepResults,
      serializedStepGraph,
      timeTravel,
      restart,
      resume,
      executionContext,
      ...observabilityContext,
      pubsub,
      abortController,
      requestContext,
      actor,
      outputWriter,
      disableScorers,
      perStep,
    });
  } else if (entry.type === 'loop') {
    execResults = await engine.executeLoop({
      workflowId,
      runId,
      resourceId,
      entry,
      prevStep,
      prevOutput,
      stepResults,
      timeTravel,
      restart,
      resume,
      executionContext,
      ...observabilityContext,
      pubsub,
      abortController,
      requestContext,
      actor,
      outputWriter,
      disableScorers,
      serializedStepGraph,
      perStep,
    });
  } else if (entry.type === 'foreach') {
    const foreachStepId = getSingleStepEntryId(entry.step);
    const foreachPrevOutput = getResumeStepPrevOutput({
      isResumedStep: resume?.steps?.includes(foreachStepId) ?? false,
      stepId: foreachStepId,
      stepResults,
      prevOutput,
    });

    execResults = await engine.executeForeach({
      workflowId,
      runId,
      resourceId,
      entry,
      prevStep,
      prevOutput: foreachPrevOutput,
      stepResults,
      timeTravel,
      restart,
      resume,
      executionContext,
      ...observabilityContext,
      pubsub,
      abortController,
      requestContext,
      actor,
      outputWriter,
      disableScorers,
      serializedStepGraph,
      perStep,
      deferItemEvents: events => {
        entryEvents.push(...events);
      },
    });
  } else if (entry.type === 'sleep') {
    executionContext.stepExecutionPath?.push(entry.id);
    const startedAt = Date.now();
    if (!suppressLifecycleEvents) {
      const sleepWaitingOperationId = `workflow.${workflowId}.run.${runId}.sleep.${entry.id}.waiting_ev`;
      await engine.wrapDurableOperation(sleepWaitingOperationId, async () => {
        await publishStepEvent(engine, pubsub, `workflow.events.v2.${runId}`, {
          type: 'watch',
          runId,
          data: {
            type: 'workflow-step-waiting',
            payload: {
              id: entry.id,
              payload: prevOutput,
              startedAt,
              status: 'waiting',
            },
          },
        });
      });
    }

    stepResults[entry.id] = {
      status: 'waiting',
      payload: prevOutput,
      startedAt,
    };
    executionContext.activeStepsPath[entry.id] = executionContext.executionPath;

    if (!executionContext.transientExecution) {
      await engine.persistStepUpdate({
        workflowId,
        runId,
        resourceId,
        serializedStepGraph,
        stepResults,
        executionContext,
        workflowStatus: 'waiting',
        requestContext,
        phase: 'sleep-waiting',
      });
    }

    // A lineage that another owner settled, or that a cancel request
    // targets, does not start the sleep or its dynamic duration function.
    const sleepStopped = await stopForDurableAuthority(engine, {
      workflowId,
      runId,
      executionContext,
      abortController,
    });

    if (!sleepStopped)
      await engine.executeSleep({
        workflowId,
        runId,
        entry,
        prevStep,
        prevOutput,
        stepResults,
        serializedStepGraph,
        resume,
        executionContext,
        ...observabilityContext,
        pubsub,
        abortController,
        requestContext,
        outputWriter,
      });

    delete executionContext.activeStepsPath[entry.id];

    // An abort during the sleep must not be overwritten by a success terminal
    // for the sleep entry; upstream fix, kept behind the fork's transient and
    // lifecycle-suppression guards.
    if (sleepStopped || abortController?.signal?.aborted) {
      execResults = { status: 'canceled' };
    } else {
      if (!executionContext.transientExecution) {
        await engine.persistStepUpdate({
          workflowId,
          runId,
          resourceId,
          serializedStepGraph,
          stepResults,
          executionContext,
          workflowStatus: 'running',
          requestContext,
          phase: 'sleep-resumed',
        });
      }

      const endedAt = Date.now();
      const stepInfo = {
        payload: prevOutput,
        startedAt,
        endedAt,
      };

      execResults = { ...stepInfo, status: 'success', output: prevOutput };
      stepResults[entry.id] = { ...stepInfo, status: 'success', output: prevOutput };

      if (!suppressLifecycleEvents) {
        const sleepResultOperationId = `workflow.${workflowId}.run.${runId}.sleep.${entry.id}.result_ev`;
        await engine.wrapDurableOperation(sleepResultOperationId, async () => {
          await publishStepEvent(engine, pubsub, `workflow.events.v2.${runId}`, {
            type: 'watch',
            runId,
            data: {
              type: 'workflow-step-result',
              payload: {
                id: entry.id,
                endedAt,
                status: 'success',
                output: prevOutput,
              },
            },
          });

          await publishStepEvent(engine, pubsub, `workflow.events.v2.${runId}`, {
            type: 'watch',
            runId,
            data: {
              type: 'workflow-step-finish',
              payload: {
                id: entry.id,
                metadata: {},
              },
            },
          });
        });
      }
    }
  } else if (entry.type === 'sleepUntil') {
    executionContext.stepExecutionPath?.push(entry.id);
    const startedAt = Date.now();
    if (!suppressLifecycleEvents) {
      const sleepUntilWaitingOperationId = `workflow.${workflowId}.run.${runId}.sleepUntil.${entry.id}.waiting_ev`;
      await engine.wrapDurableOperation(sleepUntilWaitingOperationId, async () => {
        await publishStepEvent(engine, pubsub, `workflow.events.v2.${runId}`, {
          type: 'watch',
          runId,
          data: {
            type: 'workflow-step-waiting',
            payload: {
              id: entry.id,
              payload: prevOutput,
              startedAt,
              status: 'waiting',
            },
          },
        });
      });
    }

    stepResults[entry.id] = {
      status: 'waiting',
      payload: prevOutput,
      startedAt,
    };
    executionContext.activeStepsPath[entry.id] = executionContext.executionPath;

    if (!executionContext.transientExecution) {
      await engine.persistStepUpdate({
        workflowId,
        runId,
        resourceId,
        serializedStepGraph,
        stepResults,
        executionContext,
        workflowStatus: 'waiting',
        requestContext,
        phase: 'sleep-until-waiting',
      });
    }

    // A lineage that another owner settled, or that a cancel request
    // targets, does not start the sleep or its dynamic duration function.
    const sleepStopped = await stopForDurableAuthority(engine, {
      workflowId,
      runId,
      executionContext,
      abortController,
    });

    if (!sleepStopped)
      await engine.executeSleepUntil({
        workflowId,
        runId,
        entry,
        prevStep,
        prevOutput,
        stepResults,
        serializedStepGraph,
        resume,
        executionContext,
        ...observabilityContext,
        pubsub,
        abortController,
        requestContext,
        outputWriter,
      });

    delete executionContext.activeStepsPath[entry.id];

    // An abort during the sleep must not be overwritten by a success terminal
    // for the sleep entry; upstream fix, kept behind the fork's transient and
    // lifecycle-suppression guards.
    if (sleepStopped || abortController?.signal?.aborted) {
      execResults = { status: 'canceled' };
    } else {
      if (!executionContext.transientExecution) {
        await engine.persistStepUpdate({
          workflowId,
          runId,
          resourceId,
          serializedStepGraph,
          stepResults,
          executionContext,
          workflowStatus: 'running',
          requestContext,
          phase: 'sleep-until-resumed',
        });
      }

      const endedAt = Date.now();
      const stepInfo = {
        payload: prevOutput,
        startedAt,
        endedAt,
      };

      execResults = { ...stepInfo, status: 'success', output: prevOutput };
      stepResults[entry.id] = { ...stepInfo, status: 'success', output: prevOutput };

      if (!suppressLifecycleEvents) {
        const sleepUntilResultOperationId = `workflow.${workflowId}.run.${runId}.sleepUntil.${entry.id}.result_ev`;
        await engine.wrapDurableOperation(sleepUntilResultOperationId, async () => {
          await publishStepEvent(engine, pubsub, `workflow.events.v2.${runId}`, {
            type: 'watch',
            runId,
            data: {
              type: 'workflow-step-result',
              payload: {
                id: entry.id,
                endedAt,
                status: 'success',
                output: prevOutput,
              },
            },
          });

          await publishStepEvent(engine, pubsub, `workflow.events.v2.${runId}`, {
            type: 'watch',
            runId,
            data: {
              type: 'workflow-step-finish',
              payload: {
                id: entry.id,
                metadata: {},
              },
            },
          });
        });
      }
    }
  }

  if (isSingleStepEntry(entry)) {
    stepResults[getSingleStepEntryId(entry)] = execResults;
  } else if (entry.type === 'loop' || entry.type === 'foreach') {
    stepResults[getSingleStepEntryId(entry.step)] = execResults;
  }

  if (abortController?.signal?.aborted) {
    execResults = {
      ...execResults,
      // Upstream #24684: only an explicit cancellation is terminal. The fork's durable cancel
      // request (WorkflowCancelRequestedError) is explicit too; any other abort is an executor
      // interruption that the engine leaves restartable.
      status:
        abortController.signal.reason === WORKFLOW_CANCELLED_SYMBOL ||
        abortController.signal.reason instanceof WorkflowCancelRequestedError
          ? 'canceled'
          : 'waiting',
    };
  }

  let persistOutcome: PersistWorkflowStepUpdateResult | void = undefined;
  if (!executionContext.transientExecution) {
    const isCompositeChild = executionContext.foreachIndex !== undefined || executionContext.executionPath.length > 1;
    // Upstream #24684: an executor-aborted entry persists the restart-compatible `waiting`
    // status (lineage-fenced like every entry write) so startup recovery can resume it.
    const workflowStatus =
      !isCompositeChild &&
      (execResults.status === 'suspended' || execResults.status === 'paused' || execResults.status === 'waiting')
        ? execResults.status
        : 'running';
    const entryWrite: PersistStepUpdateParams = {
      workflowId,
      runId,
      resourceId,
      serializedStepGraph,
      stepResults,
      executionContext,
      workflowStatus,
      requestContext,
      phase: 'entry-result',
      recordResumedEntryCompletion: resumedEntryCompleted && execResults.status === 'success',
      ...(entryEvents.length > 0 ? { lifecycleEvents: entryEvents } : {}),
    };
    persistOutcome = await engine.persistStepUpdate(entryWrite);
    if (entryEvents.length > 0) {
      const publication = await admitStepResultPublication(engine, entryWrite, persistOutcome);
      entryEvents = publication.blocked ? [] : (publication.canonicalEvents ?? entryEvents);
    }
    if (persistOutcome?.status === 'protected_state' && workflowStatus === 'running') {
      const executionGeneration = requireWorkflowExecutionGeneration(
        executionContext.executionGeneration,
        `Workflow entry ${workflowId}/${runId}`,
      );
      const disposition = await engine.getAuthoritativeExecutionDisposition({
        workflowId,
        runId,
        executionGeneration,
      });
      if (!disposition) persistOutcome = undefined;
    }
    const matchesLocallyPersistedResult = engine.getLastPersistedStatus(runId) === workflowStatus;
    const repeatsLocalTerminal =
      persistOutcome?.status === 'finalized' &&
      (persistOutcome.disposition === undefined || persistOutcome.disposition === workflowStatus);
    const repeatsLocalResumeResult =
      persistOutcome?.status === 'stale_execution' &&
      persistOutcome.disposition === undefined &&
      (workflowStatus === 'suspended' || workflowStatus === 'paused');
    if (matchesLocallyPersistedResult && (repeatsLocalTerminal || repeatsLocalResumeResult)) {
      // A single-step entry persists once in executeStep and again here. The
      // fence rejects that second write after the first one has already saved
      // this engine's terminal or resumed-suspend result. It is not a remote
      // disposition and must not turn the local result into cancellation.
      persistOutcome = undefined;
    } else if (persistOutcome && persistOutcome.status !== 'persisted') {
      execResults = { ...execResults, status: 'canceled', endedAt: Date.now() };
    }
  }

  if (entryEvents.length > 0) {
    const executionGeneration = requireWorkflowExecutionGeneration(
      executionContext.executionGeneration,
      `Workflow entry ${workflowId}/${runId}`,
    );
    for (const event of entryEvents) {
      await publishWorkflowLifecycleEvent({ pubsub, workflowId, runId, executionGeneration, event });
    }
  }

  if (
    !suppressLifecycleEvents &&
    execResults.status === 'canceled' &&
    !(persistOutcome && persistOutcome.status !== 'persisted')
  ) {
    await publishStepEvent(engine, pubsub, `workflow.events.v2.${runId}`, {
      type: 'watch',
      runId,
      data: { type: 'workflow-canceled', payload: {} },
    });
  }

  return {
    result: execResults,
    stepResults,
    persistOutcome,
    mutableContext: engine.buildMutableContext(executionContext),
    // Serialize requestContext only for engines that restore it from serialized
    // results (Inngest memoization). The default engine keeps the original
    // reference and never reads this field, so serializing here would be pure
    // per-entry overhead — RequestContext.toJSON() probes every stored value
    // with JSON.stringify.
    requestContext:
      entryRequestContext ??
      (engine.requiresDurableContextSerialization() ? engine.serializeRequestContext(requestContext) : undefined),
  };
}
