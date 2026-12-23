import { createHash } from 'node:crypto';
import EventEmitter from 'node:events';
import {
  carryEndedSegment,
  endFailedIteration,
  participateInDurableExecution,
  publishProducedRunEnd,
  retrySettledDurableExecution,
  stopAbandonedDurableExecution,
  settleEventedDurableExecution,
} from '../../../agent/durable/evented-execution';
import {
  DurableExecutionFenceError,
  EXECUTION_SUPERSEDED_ERROR_ID,
  getExecutionClaimScope,
  isStorageFencedExecution,
} from '../../../agent/durable/execution-fence';
import { currentRunFenceScope } from '../../../agent/durable/run-fence-scope';
import type { ActorSignal, RequireFGAOptions } from '../../../auth/ee';
import { MastraFGAPermissions, getWorkflowFGAResourceId, requireFGA } from '../../../auth/ee';
import { ErrorCategory, ErrorDomain, MastraError, getErrorFromUnknown } from '../../../error';
import { EventProcessor } from '../../../events/processor';
import { PublisherQueueLimitError } from '../../../events/publisher-queue-limit-error';
import type { PubSub } from '../../../events/pubsub';
import { reachesOtherProcesses } from '../../../events/reach';
import type { Event, EventCallback } from '../../../events/types';
import type { Mastra } from '../../../mastra';
import type { TracingContext } from '../../../observability';
import { SpanType, getWorkflowResumeTracingContext } from '../../../observability';
import { RequestContext } from '../../../request-context/';
import type { WorkflowsStorage } from '../../../storage/domains/workflows/base';
import {
  coverNestedRun,
  isRunFenceConflictError,
  matchesRunFence,
  resolveRunFence,
  RunFenceConflictError,
} from '../../../storage/run-fencing';
import type { RunFence } from '../../../storage/run-fencing';
import { isStaleExecutionResult } from '../../../storage/types';
import type {
  GetWorkflowRunTerminalStatusResult,
  STALE_EXECUTION_RESULT,
  UpdateWorkflowResultsResult,
  UpdateWorkflowStateOptions,
} from '../../../storage/types';
import {
  WorkflowStaleSnapshotPersistError,
  isWorkflowStaleSnapshotPersistError,
} from '../../../storage/workflow-snapshot-handoff';
import { assertWorkflowStepGuard, isWorkflowStepConflictError } from '../../../storage/workflow-step-guard';
import type { StepExecutionStrategy } from '../../../worker/types';
import { getEntryId, getEntryRetries, getEntrySchemas, getEntryWorkflow } from '../../../workflows/step-entry';
import type {
  NestedWorkflowParent,
  RestartExecutionParams,
  SingleStepEntry,
  StepFlowEntry,
  StepResult,
  StepSuccess,
  TimeTravelExecutionParams,
  WorkflowRunState,
  WorkflowRunStatus,
  WorkflowStateTracingContext,
} from '../../../workflows/types';
import type { Workflow } from '../../../workflows/workflow';
import { workflowTermination, completeWorkflowSpan } from '../../execution-outcome';
import {
  getOrCreateWorkflowStepLifecycleState,
  getWorkflowLifecycleTopic,
  mergeWorkflowStepLifecycleStates,
  publishWorkflowLifecycleEvent,
  requireWorkflowExecutionGeneration,
} from '../../lifecycle-events';
import { claimWorkflowRestart } from '../../restart-claim';
import { hydrateStepResults, isStepResultStub } from '../../run-journal';
import { createRunStorage } from '../../run-storage';
import type { HeaderPatchResult, RunStorage } from '../../run-storage';
import { computeScheduleDefinitionHash } from '../../scheduler/definition-hash';
import type { ScheduledWorkflowTrigger } from '../../scheduler/types';
import { WORKFLOW_TERMINAL_FOREACH_RUN_KEY, createWorkflowTerminalGraphFingerprint } from '../../terminal-continuation';
import {
  canonicalPlannerInteger,
  canonicalPlannerPath,
  canonicalPlannerStructuralString,
} from '../../terminal-continuation/planning-view';
import { materializeWorkflowTerminalRecoveryAncestry } from '../../terminal-recovery';
import type { WorkflowTerminalRecoveryAncestryV1 } from '../../terminal-recovery';
import {
  applyPortableStateDelta,
  createRestartExecutionParams,
  createTimeTravelExecutionParams,
  getSingleStepEntryId,
  getStepIds,
  isSingleStepEntry,
  omitPriorCompletionFields,
  resolveForeachConcurrency,
  validateStepResumeData,
} from '../../utils';
import {
  getPersistedRequestContext,
  isNonRedeliverable,
  markNonRedeliverable,
  RunFailure,
  resolveCurrentState,
  restoreLiveRequestContext,
  runExpectsPersistedRow,
} from '../helpers';
import { createEventedResumeLabels, mergeEventedResumeLabels, normalizeEventedResumeLabels } from '../resume-label';
import { StepExecutor } from '../step-executor';
import { finishedOccurrence } from './finished-occurrence';
import {
  aggregateEventedForeachSuspensions,
  assertValidEventedForeachSuspensionResults,
  isEventedForeachSuspensionResult,
  restoreEventedForeachSuspensionPayloads,
  stripEventedForeachStreamStateForPropagation,
} from './foreach-suspension';
import {
  evaluateLoopCondition,
  failedLoopStep,
  isQueuedForeachIteration,
  processWorkflowForEach,
  processWorkflowLoop,
} from './loop';
import { processWorkflowConditional, processWorkflowParallel } from './parallel';
import { resolveCompletedRestartEntry } from './restart';
import { routeStepRun } from './routing';
import type { LeafEntry } from './routing';
import { hasRunEnded, isPastLastEntry, isRunEndingEvent, samePath, UNENDED_RUN_STATUSES } from './run-status';
import { processWorkflowSleep, processWorkflowSleepUntil, processWorkflowWaitForEvent } from './sleep';
import {
  currentStorageVersion,
  hydrateEventData,
  outsideStorageScope,
  runInStorageScope,
  scopedPubSub,
  scopedRunStorage,
  STEP_MESSAGES,
  storageVersionOf,
  storedResults,
} from './storage-scope';
import { endedPaused, getNestedWorkflow, getStepId, isExecutableStep, toStepExecutionParentWorkflow } from './utils';

export type ProcessorArgs = {
  eventId?: string;
  activeStepsPath: Record<string, number[]>;
  workflow: Workflow;
  workflowId: string;
  runId: string;
  executionPath: number[];
  stepResults: Record<string, StepResult<any, any, any, any>>;
  resumeSteps: string[];
  prevResult: StepResult<any, any, any, any>;
  requestContext: Record<string, any>;
  /**
   * Caller identity for the run. Serialized alongside `requestContext` on
   * every re-published step event so tools/steps observe `context.actor`
   * across the whole event chain, mirroring the default engine.
   */
  actor?: ActorSignal;
  timeTravel?: TimeTravelExecutionParams;
  restart?: RestartExecutionParams;
  resumeData?: any;
  /** Original public resume label, retained while routing through nested workflow boundaries. */
  resumeLabel?: string;
  /** Set only by `Run._restart` when replaying an accepted resume (PF-7806). */
  replayedByRestart?: boolean;
  parentWorkflow?: ParentWorkflow;
  parentContext?: {
    workflowId: string;
    input: any;
    /** Storage v2 only: see {@link ParentWorkflow.startedBy}. */
    startedBy?: string;
  };
  retryCount?: number;
  perStep?: boolean;
  format?: 'legacy' | 'vnext';
  state?: Record<string, any>;
  outputOptions?: {
    includeState?: boolean;
    includeResumeLabels?: boolean;
  };
  forEachIndex?: number;
  nestedRunId?: string; // runId of nested workflow when reporting back to parent
  /** A new nested run whose pending policy requires an initial snapshot. */
  initializeSnapshot?: boolean;
  /**
   * Resource the run is attributed to. Carried on the `workflow.start` event
   * for schedule-fired runs (which have no pre-existing snapshot to derive it
   * from) so the persisted run snapshot records the schedule's `resourceId`,
   * or inherited by a newly initialized nested run.
   */
  resourceId?: string;
  /** Registration generation held by the event currently being dispatched. */
  internalWorkflowRegistrationGeneration?: number;
  /** Public execution lineage; never substitute the registry generation above. */
  executionGeneration?: string;
  lifecycleResumeAttempt?: number;
  lifecycleStepStates?: Record<string, { stepCallId: string; stepAttempt: number }>;
  /** The fan-out producer durably reserved this branch attempt before dispatch. */
  lifecycleStepAttemptReserved?: boolean;
  /** Producer-side attempt baselines captured before dispatch mutates durable state. */
  lifecycleIncomingStepStates?: Record<string, { stepCallId: string; stepAttempt: number }>;
  lifecycleAttemptBaselineCaptured?: boolean;
  /** Complete logical suspension set for a multi-branch transition. */
  suspendedStepIds?: string[];
  lifecycleStartKind?: 'start' | 'resume';
  /**
   * Set by the start of an execution that stores a guarded-only running record, to the id that
   * record carries; its suspend deletes the record only while it still carries this id.
   */
  guardedOnlySnapshotId?: string;
};

type StoredParentWorkflow = Omit<ParentWorkflow, 'stepResults' | 'input' | 'parentWorkflow' | 'startedBy'> &
  NestedWorkflowParent & { parentWorkflow?: StoredParentWorkflow };

export type ParentWorkflow = {
  workflowId: string;
  runId: string;
  executionGeneration: string;
  lifecycleResumeAttempt: number;
  lifecycleStepStates: Record<string, { stepCallId: string; stepAttempt: number }>;
  executionPath: number[];
  resume: boolean;
  /** Not carried on storage v2: the parent's dispatches load its step results. */
  stepResults?: Record<string, StepResult<any, any, any, any>>;
  /**
   * Storage v2 only: the occurrence stamp of the nested step (`stepResults[stepId]`) when the
   * descriptor dropped its step results, so the hand-back is guarded against it as on v1.
   */
  startedBy?: string;
  parentWorkflow?: ParentWorkflow;
  timeTravel?: TimeTravelExecutionParams;
  restart?: RestartExecutionParams;
  stepId: string;
  activeStepsPath: Record<string, number[]>;
  resumeSteps: string[];
  resumeData: any;
  input: any;
  /** The parent execution's {@link ProcessorArgs.guardedOnlySnapshotId}, handed back when the child reports. */
  guardedOnlySnapshotId?: string;
  parentContext?: {
    workflowId: string;
    input: any;
  };
  /** Data-only child-to-root identity captured before nested execution starts. */
  recoveryAncestry?: WorkflowTerminalRecoveryAncestryV1;
  /** Whether this parent transition is represented by a durable workflow snapshot. */
  shouldPersistSnapshot?: boolean;
};

function parentWorkflowLifecycleExecution(parentWorkflow: ParentWorkflow) {
  return {
    executionGeneration: requireWorkflowExecutionGeneration(
      parentWorkflow.executionGeneration,
      `Nested parent workflow ${parentWorkflow.workflowId}/${parentWorkflow.runId}`,
    ),
    lifecycleResumeAttempt: parentWorkflow.lifecycleResumeAttempt,
    lifecycleStepStates: parentWorkflow.lifecycleStepStates,
  };
}

function resolveWorkflowStepPath(workflow: Workflow, executionPath: number[] | undefined) {
  if (!Array.isArray(executionPath) || executionPath.length === 0) return undefined;

  let entry = workflow.stepGraph[executionPath[0]!];
  if (entry?.type === 'parallel' || entry?.type === 'conditional') {
    if (executionPath.length !== 2) return undefined;
    entry = entry.steps[executionPath[1]!];
  } else if (executionPath.length !== 1) {
    return undefined;
  }

  if (entry === undefined || !isExecutableStep(entry)) return undefined;
  return entry;
}

function pathsEqual(left: readonly number[], right: readonly number[]): boolean {
  return left.length === right.length && left.every((value, index) => value === right[index]);
}

/**
 * Recover one already-reserved active attempt from durable lifecycle state.
 *
 * Cancellation cleanup must still work after a deployment removes the
 * workflow definition. In that case the persisted coordinate is the only
 * authority available, so accept it only when the coordinate is canonical,
 * its deterministic call id matches, and exactly one retained attempt matches
 * the active step/path.
 */
function resolvePersistedActiveStepLifecycleIdentity(params: {
  workflow?: Workflow;
  workflowId: string;
  runId: string;
  executionGeneration: string;
  activeStepId: unknown;
  executionPath: unknown;
  lifecycleStepStates: Record<string, { stepCallId: string; stepAttempt: number }>;
  stepResult: unknown;
}): { stepId: string; stepCallId: string; stepAttempt: number } | undefined {
  let stepId: string;
  let executionPath: number[];
  try {
    stepId = canonicalPlannerStructuralString(params.activeStepId, 'activeStepId', 512);
    executionPath = canonicalPlannerPath(params.executionPath, `activeStepsPath.${stepId}`);
  } catch {
    return undefined;
  }

  let registeredEntry: StepFlowEntry | undefined;
  if (params.workflow) {
    registeredEntry = params.workflow.stepGraph[executionPath[0]!];
    if (registeredEntry?.type === 'parallel' || registeredEntry?.type === 'conditional') {
      if (executionPath.length !== 2) return undefined;
      registeredEntry = registeredEntry.steps[executionPath[1]!];
    } else if (registeredEntry?.type === 'foreach') {
      if (executionPath.length !== 2) return undefined;
    } else if (executionPath.length !== 1) {
      return undefined;
    }
    if (!registeredEntry || !isExecutableStep(registeredEntry) || getStepIds(registeredEntry)[0] !== stepId) {
      return undefined;
    }
  }

  const rawIterationCount =
    params.stepResult !== null && typeof params.stepResult === 'object'
      ? (params.stepResult as { metadata?: { iterationCount?: unknown } }).metadata?.iterationCount
      : undefined;
  let currentIterationCount: number | undefined;
  if (rawIterationCount !== undefined) {
    try {
      currentIterationCount = canonicalPlannerInteger(rawIterationCount, `context.${stepId}.metadata.iterationCount`);
    } catch {
      return undefined;
    }
  }

  const matches: Array<{ stepId: string; stepCallId: string; stepAttempt: number }> = [];
  for (const [coordinateKey, retainedState] of Object.entries(params.lifecycleStepStates)) {
    // Canonical coordinates are short JSON tuples. Bound parsing so corrupt
    // persisted state cannot turn terminal cleanup into unbounded work.
    if (coordinateKey.length > 4_096) continue;

    let coordinate: unknown;
    try {
      coordinate = JSON.parse(coordinateKey);
    } catch {
      continue;
    }
    if (!Array.isArray(coordinate) || coordinate.length !== 4) continue;

    let coordinateStepId: string;
    let coordinatePath: number[];
    let foreachIndex: number | undefined;
    let iterationCount: number | undefined;
    try {
      coordinateStepId = canonicalPlannerStructuralString(coordinate[0], 'lifecycleStepCoordinate.stepId', 512);
      coordinatePath = canonicalPlannerPath(coordinate[1], 'lifecycleStepCoordinate.executionPath');
      foreachIndex =
        coordinate[2] === null
          ? undefined
          : canonicalPlannerInteger(coordinate[2], 'lifecycleStepCoordinate.foreachIndex');
      iterationCount =
        coordinate[3] === null
          ? undefined
          : canonicalPlannerInteger(coordinate[3], 'lifecycleStepCoordinate.iterationCount');
    } catch {
      continue;
    }
    if (coordinateStepId !== stepId || !pathsEqual(coordinatePath, executionPath)) continue;
    if (foreachIndex !== undefined && foreachIndex !== executionPath[1]) continue;

    if (registeredEntry) {
      const expectedForeachIndex = registeredEntry.type === 'foreach' ? executionPath[1] : undefined;
      const expectedIterationCount =
        registeredEntry.type === 'loop' ? (currentIterationCount ?? 0) : currentIterationCount;
      if (foreachIndex !== expectedForeachIndex || iterationCount !== expectedIterationCount) continue;
    } else if (currentIterationCount !== undefined && iterationCount !== currentIterationCount) {
      continue;
    }

    const expectedStates: Record<string, { stepCallId: string; stepAttempt: number }> = {};
    const expected = getOrCreateWorkflowStepLifecycleState({
      workflowId: params.workflowId,
      runId: params.runId,
      executionGeneration: params.executionGeneration,
      stepId,
      executionPath,
      foreachIndex,
      iterationCount,
      states: expectedStates,
    });
    if (
      expected.key !== coordinateKey ||
      retainedState === null ||
      typeof retainedState !== 'object' ||
      retainedState.stepCallId !== expected.state.stepCallId ||
      !Number.isSafeInteger(retainedState.stepAttempt) ||
      retainedState.stepAttempt < 1
    ) {
      continue;
    }
    matches.push({ stepId, stepCallId: retainedState.stepCallId, stepAttempt: retainedState.stepAttempt });
  }

  return matches.length === 1 ? matches[0] : undefined;
}

type NestedWorkflowRunCoordinate = {
  parentWorkflowId: string;
  parentRunId: string;
  nestedWorkflowId: string;
  stepId: string;
  executionPath: number[];
  loopIteration?: number;
};

type OwnEnumerableDataObservation = { status: 'missing' } | { status: 'found'; value: unknown };

function observeOwnEnumerableData(value: unknown, key: PropertyKey): OwnEnumerableDataObservation {
  if (value === null || typeof value !== 'object') return { status: 'missing' };
  const descriptor = Object.getOwnPropertyDescriptor(value, key);
  return descriptor?.enumerable && 'value' in descriptor
    ? { status: 'found', value: descriptor.value }
    : { status: 'missing' };
}

function ownEnumerableDataValue(value: unknown, key: PropertyKey): unknown {
  const observation = observeOwnEnumerableData(value, key);
  return observation.status === 'found' ? observation.value : undefined;
}

function materializeNestedWorkflowRunCoordinate(input: NestedWorkflowRunCoordinate): NestedWorkflowRunCoordinate {
  const parentWorkflowId = canonicalPlannerStructuralString(input.parentWorkflowId, 'parentWorkflowId', 512);
  const parentRunId = canonicalPlannerStructuralString(input.parentRunId, 'parentRunId', 512);
  const nestedWorkflowId = canonicalPlannerStructuralString(input.nestedWorkflowId, 'nestedWorkflowId', 512);
  const stepId = canonicalPlannerStructuralString(input.stepId, 'stepId', 512);
  const executionPath = canonicalPlannerPath(input.executionPath, 'executionPath');
  const loopIteration =
    input.loopIteration === undefined ? undefined : canonicalPlannerInteger(input.loopIteration, 'loopIteration');
  return {
    parentWorkflowId,
    parentRunId,
    nestedWorkflowId,
    stepId,
    executionPath,
    ...(loopIteration === undefined ? {} : { loopIteration }),
  };
}

function createNestedWorkflowRunIdFromCoordinate(input: NestedWorkflowRunCoordinate): string {
  const digest = createHash('sha256')
    .update('mastra.evented.nested-workflow-run.v1\0', 'utf8')
    .update(
      JSON.stringify([
        input.parentWorkflowId,
        input.parentRunId,
        input.nestedWorkflowId,
        input.stepId,
        input.executionPath,
        input.loopIteration ?? null,
      ]),
      'utf8',
    )
    .digest('hex');
  return `wfn:v1:${digest}`;
}

/** @internal Resolves scalar or per-iteration nested ownership for restart/time travel. */
export function resolveNestedWorkflowOwnedRunId({
  metadata,
  isForEach,
  forEachIndex,
}: {
  metadata: Record<string, any> | undefined;
  isForEach: boolean;
  forEachIndex?: number;
}): string | undefined {
  if (isForEach) {
    if (forEachIndex === undefined) return undefined;
    const canonicalForEachIndex = canonicalPlannerInteger(forEachIndex, 'forEachIndex');
    const workflowMetadata = ownEnumerableDataValue(metadata, '__workflow_meta');
    const iterationRuns = ownEnumerableDataValue(workflowMetadata, WORKFLOW_TERMINAL_FOREACH_RUN_KEY);
    const owned = observeOwnEnumerableData(iterationRuns, String(canonicalForEachIndex));
    if (owned.status === 'missing') return undefined;
    if (typeof owned.value !== 'string') throw new TypeError('ownedNestedRunId must be a string');
    return canonicalPlannerStructuralString(owned.value, 'ownedNestedRunId', 512);
  }
  const owned = observeOwnEnumerableData(metadata, 'nestedRunId');
  if (owned.status === 'missing') return undefined;
  if (typeof owned.value !== 'string') throw new TypeError('ownedNestedRunId must be a string');
  return canonicalPlannerStructuralString(owned.value, 'ownedNestedRunId', 512);
}

/** @internal Reads loop identity only from durable own data metadata. */
export function resolveNestedWorkflowLoopIteration(metadata: Record<string, any> | undefined): number {
  const iteration = ownEnumerableDataValue(metadata, 'iterationCount');
  return iteration === undefined ? 0 : canonicalPlannerInteger(iteration, 'loopIteration');
}

/** @internal Stable across broker redelivery for one exact nested execution coordinate. */
export function createNestedWorkflowRunId(input: NestedWorkflowRunCoordinate): string {
  return createNestedWorkflowRunIdFromCoordinate(materializeNestedWorkflowRunCoordinate(input));
}

/** @internal Restart/time travel reuse retained ownership; only a missing owner falls back to the stable coordinate. */
export function resolveNestedWorkflowDispatchRunId(
  input: Parameters<typeof createNestedWorkflowRunId>[0] & { ownedRunId?: string },
): string {
  const coordinate = materializeNestedWorkflowRunCoordinate(input);
  return input.ownedRunId === undefined
    ? createNestedWorkflowRunIdFromCoordinate(coordinate)
    : canonicalPlannerStructuralString(input.ownedRunId, 'ownedRunId', 512);
}

/** @internal Stable lineage for one child dispatch within a parent execution. */
export function createNestedWorkflowExecutionGeneration(
  input: NestedWorkflowRunCoordinate & {
    parentExecutionGeneration: string;
    nestedRunId: string;
  },
): string {
  const coordinate = materializeNestedWorkflowRunCoordinate(input);
  const parentExecutionGeneration = requireWorkflowExecutionGeneration(
    input.parentExecutionGeneration,
    `Nested workflow ${coordinate.nestedWorkflowId}/${input.nestedRunId}`,
  );
  const nestedRunId = canonicalPlannerStructuralString(input.nestedRunId, 'nestedRunId', 512);
  const digest = createHash('sha256')
    .update('mastra.evented.nested-workflow-execution.v1\0', 'utf8')
    .update(
      JSON.stringify([
        coordinate.parentWorkflowId,
        coordinate.parentRunId,
        parentExecutionGeneration,
        coordinate.nestedWorkflowId,
        coordinate.stepId,
        coordinate.executionPath,
        coordinate.loopIteration ?? null,
        nestedRunId,
      ]),
      'utf8',
    )
    .digest('hex');
  return `wfeg:v1:${digest}`;
}

/**
 * A foreach step stores its per-iteration state in a shape that layers on top
 * of {@link StepResult}: the `payload` is the input array and `output` is the
 * (partial) array of iteration results, with any per-iteration `suspendPayload`
 * shape flowing through. This helper narrows the union so call sites that
 * specifically consume foreach state don't need `as any`, while keeping the
 * per-iteration item shape untyped (it varies by inner step).
 */
type ForeachIterationResult = null | {
  status?: string;
  output?: unknown;
  suspendPayload?: any;
  [key: string]: unknown;
};
type ForeachStepResult = {
  output?: ForeachIterationResult[];
  payload?: unknown[];
  status?: string;
  startedAt?: number;
  [key: string]: unknown;
};

function isResumedRunningRecord(result: unknown): boolean {
  return (
    !!result &&
    typeof result === 'object' &&
    (result as { status?: string }).status === 'running' &&
    // resumedAt, not resumePayload: an undefined resumePayload key is dropped
    // by stores that serialize the record.
    (result as { resumedAt?: unknown }).resumedAt !== undefined
  );
}

function readForeachResult(
  stepResults: Record<string, StepResult<any, any, any, any>>,
  id: string,
): ForeachStepResult | undefined {
  const result = stepResults[id] as (StepResult<any, any, any, any> & ForeachStepResult) | undefined;
  return result;
}

/**
 * A step conflict's stored steps with the run's state in `__state`, where the evented engine keeps
 * it: a storage v1 snapshot already has it there, a v2 run keeps its state in `value`.
 */
function storedContext(snapshot: WorkflowRunState | undefined): Record<string, any> | undefined {
  if (!snapshot || currentStorageVersion() !== 2) return snapshot?.context;
  return { ...snapshot.context, __state: snapshot.value };
}

/** Broadcast topic carrying cancellation to every processor that may be executing the run's steps. */
const WORKFLOW_CONTROL_TOPIC = 'workflow.control';
const WORKFLOW_CONTROL_ABORT = 'workflow.control.abort';

/**
 * Control-path state taken by `#dispatch` before its state load for a
 * `workflow.step.run`, and `storedRun`, the snapshot that load read (`null`
 * when the run has none).
 */
type ControlAtDispatch = { ready?: boolean; missedAborts?: number; storedRun?: WorkflowRunState | null };

/**
 * A fenced step message's run load, started while its delivery verifies ownership (see
 * `#prefetchRun`), with the control state taken before it. Passed down to that delivery's dispatch
 * only, so no other load reuses it.
 */
type PrefetchedRun = { control: ControlAtDispatch; run: Promise<WorkflowRunState | null | undefined> };

/** A `workflow.fail` still to publish. `failRun` overrides the run of the event that failed. */
type FailureRun = Omit<ProcessorArgs, 'workflow'>;

/**
 * A terminal outcome that `onWorkflowTerminal` or the `workflows-finish` publication failed to deliver, or whose
 * cleanup failed after it was delivered. Its event is redelivered without spending the delivery budget, so a stored or
 * reported outcome is never replaced by a compensating failure.
 */
class WorkflowTerminalDeliveryError extends Error {}

export class WorkflowEventProcessor extends EventProcessor {
  /**
   * Maximum number of source-event deliveries that may enter workflow
   * dispatch. The transport owns the durable delivery count through
   * `Event.deliveryAttempt`; do not mirror it in process-local state.
   */
  private static readonly DEFAULT_MAX_DELIVERY_ATTEMPTS = 3;
  private static readonly TERMINALIZABLE_RUN_STATUSES = new Set<WorkflowRunState['status']>([
    'running',
    'waiting',
    'pending',
    'suspended',
  ]);
  private static readonly TERMINAL_CHILD_RUN_STATUSES = new Set<WorkflowRunState['status']>([
    'success',
    'failed',
    'canceled',
    'tripwire',
    'bailed',
    'skipped',
  ]);
  private stepExecutor: StepExecutor;
  private stepExecutionStrategy?: StepExecutionStrategy;
  // Map of runId -> AbortController for active workflow runs
  private abortControllers: Map<string, AbortController> = new Map();
  private controllerGenerations = new WeakMap<AbortController, Map<string, number>>();
  // Controllers aborted by a workflow.cancel this processor is already ending. A step that
  // unwinds on one of these must not publish a second workflow.cancel (and so a second workflow.end).
  private cancelHandledControllers: WeakSet<AbortController> = new WeakSet();
  // Map of child runId -> parent runId for tracking nested workflows
  private parentChildRelationships: Map<string, string> = new Map();
  // This processor's single ungrouped subscription to WORKFLOW_CONTROL_TOPIC,
  // opened on its first step and held for the processor's lifetime. See
  // ensureControlSubscription. `isReady` flips once subscribe() resolved;
  // from then on every abort is either delivered or counted in
  // missedControlAborts.
  private controlSubscription?: {
    pubsub: PubSub;
    ready: Promise<boolean>;
    isReady: boolean;
  };
  // Count of broadcast aborts that arrived for a run with no step in flight on
  // this processor — possibly because a step's event was already past the
  // dispatch guard's state load but not yet retained. A step whose dispatch saw
  // a different count re-checks storage.
  private missedControlAborts = 0;
  // Number of in-flight steps on this processor per run (counting a nested
  // step against its ancestor runs too). See retainRunsForStep.
  private stepRunRefs: Map<string, number> = new Map();
  // Controllers aborted by a control-topic abort from another processor. This
  // processor never finalizes those runs, so it drops them once its steps
  // release them; otherwise a later restart of the same runId would pick up an
  // already-aborted controller.
  private controlAbortedControllers: WeakSet<AbortController> = new WeakSet();
  // The transport can deliver the same event to a different process. Track only this
  // delivery's successful compensating publication until the enclosing fence settles it.
  #publishedFailures = new WeakSet<Event>();
  // Bounded per-process tracking for (a) v1 runs whose terminal state persisted
  // before `workflow.end` handoff publish failed, (b) `workflow.end` processing
  // attempts when `onWorkflowTerminal` is configured (so terminal delivery
  // retries don't burn the budget), and (c) deterministic non-redeliverable
  // failures whose terminal `workflow.fail` publish failed and must not re-run
  // user callbacks on redelivery.
  #unhandedEndedRuns = new Set<string>();
  #terminalCallbackAttempts = new Map<string, number>();
  #pendingNonRedeliverableFailures = new Map<string, { error: Error; failRun?: FailureRun }>();
  private static readonly MAX_IN_PROCESS_FAILURE_TRACKERS = 2048;
  private static readonly TERMINAL_CALLBACK_EXHAUSTED_SENTINEL = -1;
  // Runs whose workflow.start this processor handled. Their abort controller and
  // parent link belong to the start path and live until cleanupRun; for other
  // runs, the step path drops both once its last step releases the run.
  private startedRuns: Set<string> = new Set();
  private runFormats: Map<string, 'legacy' | 'vnext' | undefined> = new Map();

  // How long after a run reaches a terminal state before its
  // `workflow.events.v2.<runId>` topic is cleared from the pubsub. Exact
  // indexed replay extends this delay to its declared retention horizon so a
  // terminal timer cannot erase history before a restartable subscriber's
  // advertised window closes. 0 explicitly disables timer-based cleanup.
  private readonly topicCleanupDelayMs: number;
  private static readonly DEFAULT_TOPIC_CLEANUP_DELAY_MS = 30_000;

  // Pending per-execution topic cleanup timers. Workflow id and execution
  // generation are both part of the key because run ids are not globally
  // unique and an older generation retains its own exact lifecycle log.
  private readonly pendingTopicCleanups = new Map<string, ReturnType<typeof setTimeout>>();

  // Statuses under which a run is still (or again) writing to its watch
  // topic. If the run was restarted via timeTravel/restart after its terminal
  // end, deletion must be skipped — the new execution reschedules cleanup
  // when it reaches its own terminal state.
  private static readonly ACTIVE_RUN_STATUSES: ReadonlySet<string> = new Set([
    'running',
    'pending',
    'waiting',
    'suspended',
    'paused',
  ]);

  private readonly onWorkflowTerminal?: (event: Pick<Event, 'type' | 'runId' | 'data'>) => Promise<void>;

  constructor({
    mastra,
    stepExecutionStrategy,
    topicCleanupDelayMs,
    onWorkflowTerminal,
  }: {
    mastra: Mastra;
    stepExecutionStrategy?: StepExecutionStrategy;
    topicCleanupDelayMs?: number;
    onWorkflowTerminal?: (event: Pick<Event, 'type' | 'runId' | 'data'>) => Promise<void>;
  }) {
    super({ mastra });
    this.onWorkflowTerminal = onWorkflowTerminal;
    this.stepExecutor = new StepExecutor({ mastra });
    this.stepExecutionStrategy = stepExecutionStrategy;
    this.topicCleanupDelayMs = topicCleanupDelayMs ?? WorkflowEventProcessor.DEFAULT_TOPIC_CLEANUP_DELAY_MS;
  }

  /**
   * Schedule deletion of a finished run's `workflow.events.v2.<runId>` topic.
   *
   * Per-run watch topics are written by every step of a run; on transports
   * that retain messages (e.g. Redis Streams) they would otherwise live
   * forever once the run ends. Deletion is delayed so subscribers still
   * draining the terminal `workflow-finish` event aren't cut off, and
   * fire-and-forget because topic cleanup must never affect run completion.
   *
   * Best-effort by design: if the process exits before the timer fires, the
   * transport-level idle TTL (e.g. `streamIdleTtlMs`) is the backstop.
   *
   * A finished run can be re-executed under the same runId (`timeTravel`,
   * `restart`), so deletion is double-guarded: a restart processed by this
   * process cancels the pending timer directly, and when the timer fires we
   * re-check the run's persisted status — a restart may have been picked up
   * by a different worker process — and skip deletion while the run is
   * active again.
   */
  private scheduleRunTopicCleanup(workflowId: string, runId: string, executionGeneration: string): void {
    if (this.topicCleanupDelayMs <= 0) return;
    const cleanupKey = this.runTopicCleanupKey(workflowId, runId, executionGeneration);
    this.cancelRunTopicCleanup(workflowId, runId, executionGeneration);
    // Event processors may be constructed before their owning Mastra instance
    // is registered. Resolve the transport capability here, when the terminal
    // event is actually processed, rather than capturing a possibly absent or
    // stale pubsub during construction.
    const cleanupDelayMs = Math.max(this.topicCleanupDelayMs, this.mastra?.pubsub.indexedReplay?.retentionMs ?? 0);
    const storageVersion = currentStorageVersion();
    const timer = outsideStorageScope(() =>
      setTimeout(() => {
        this.pendingTopicCleanups.delete(cleanupKey);
        void this.clearRunTopicUnlessActive(workflowId, runId, executionGeneration, storageVersion);
      }, cleanupDelayMs),
    );
    // Don't let a pending cleanup timer keep a short-lived process alive.
    timer.unref?.();
    this.pendingTopicCleanups.set(cleanupKey, timer);
  }

  private runTopicCleanupKey(workflowId: string, runId: string, executionGeneration: string): string {
    return JSON.stringify([workflowId, runId, executionGeneration]);
  }

  private cancelRunTopicCleanup(workflowId: string, runId: string, executionGeneration: string): void {
    const cleanupKey = this.runTopicCleanupKey(workflowId, runId, executionGeneration);
    const timer = this.pendingTopicCleanups.get(cleanupKey);
    if (timer !== undefined) {
      clearTimeout(timer);
      this.pendingTopicCleanups.delete(cleanupKey);
    }
  }

  /** Publishes `workflows` events tagged with, and trimmed for, the dispatch's storage version. */
  get #pubsub() {
    return scopedPubSub(this.mastra.pubsub);
  }

  /** A run's storage, on the dispatch's storage version (nested runs take their parent's). */
  #runStorage(
    workflowName: string,
    runId: string,
    executionGeneration?: string,
    storageVersion = currentStorageVersion(),
  ): RunStorage {
    const runStorage = createRunStorage({
      storageVersion,
      workflowName,
      runId,
      getStore: async () => {
        const store = await this.mastra?.getStorage()?.getStore('workflows');
        if (!store || storageVersion !== 1 || !executionGeneration) return store;
        // RunStorage v1 funnels step, foreach and state writes through updateWorkflowResults.
        // Fence the write itself, including writes made by the loop and sleep helpers. A stale
        // sentinel must stop dispatch before RunStorage can patch the header or advance a step.
        const update: WorkflowsStorage['updateWorkflowResults'] = async write => {
          const result = await store.updateWorkflowResults({ ...write, executionGeneration });
          if (isStaleExecutionResult(result)) throw new WorkflowStaleSnapshotPersistError({ workflowName, runId });
          return result;
        };
        return new Proxy(store, {
          get(target, prop) {
            if (prop === 'updateWorkflowResults') return update;
            const value = Reflect.get(target, prop, target);
            return typeof value === 'function' ? value.bind(target) : value;
          },
        });
      },
    });
    return scopedRunStorage(runId, runStorage);
  }

  /**
   * Deletes the snapshot row of an opted-out (`!shouldPersist`) run after its
   * terminal publications (upstream #27355), but only while the row still
   * belongs to the execution generation that ended. The delete is deferred one
   * pubsub hop past terminal admission and is driven by event data, so a
   * redelivered or late cleanup must never remove the row of a newer
   * generation that has since claimed the same runId (fork lifecycle lineage).
   * A row without a recorded generation predates lineage and keeps upstream's
   * #22209 cleanup. Best-effort: a storage failure must not abort completion.
   * A store advertising `generationDeleteVersion: 1` compares and deletes in
   * one atomic step, so a claim can never land between them. Other stores keep
   * the read-then-delete fallback, whose residual window is a claim landing in
   * between (the newer generation then rewrites its row on its next persist).
   */
  private async deleteDeclinedSnapshotIfCurrent(
    workflowsStore: WorkflowsStorage | undefined,
    workflowId: string,
    runId: string,
    executionGeneration: string,
  ): Promise<void> {
    if (!workflowsStore) return;
    try {
      if (workflowsStore.getWorkflowResumeCapabilities().generationDeleteVersion === 1) {
        const { status } = await workflowsStore.deleteWorkflowRunIfGeneration({
          workflowName: workflowId,
          runId,
          expectedExecutionGeneration: executionGeneration,
        });
        if (status !== 'unsupported') {
          if (status === 'stale') {
            this.mastra.getLogger()?.debug?.('Skipped declined snapshot cleanup owned by a newer execution', {
              workflowId,
              runId,
              executionGeneration,
            });
          }
          return;
        }
      }
      const snapshot = await workflowsStore.loadWorkflowSnapshot({ workflowName: workflowId, runId });
      if (!snapshot) return;
      const currentExecutionGeneration = typeof snapshot === 'string' ? undefined : snapshot.executionGeneration;
      if (currentExecutionGeneration !== undefined && currentExecutionGeneration !== executionGeneration) {
        this.mastra.getLogger()?.debug?.('Skipped declined snapshot cleanup owned by a newer execution', {
          workflowId,
          runId,
          executionGeneration,
          currentExecutionGeneration,
        });
        return;
      }
      await workflowsStore.deleteWorkflowRunById({ runId, workflowName: workflowId });
    } catch (e) {
      // A superseded worker must not announce cleanup for the new owner's run.
      if (isRunFenceConflictError(e)) throw e;
      this.mastra.getLogger()?.warn('Failed to clean up workflow snapshot', { workflowId, runId, error: e });
    }
  }

  private async clearRunTopicUnlessActive(
    workflowId: string,
    runId: string,
    executionGeneration: string,
    storageVersion: 1 | 2,
  ): Promise<void> {
    try {
      // Without a storage backend there is no way to observe a cross-process
      // restart, so we delete unconditionally — the in-process timer
      // cancellation in processWorkflowStart still covers same-process
      // restarts. The status check below is also not atomic with the delete:
      // a restart persisting `running` between the read and the DEL can still
      // lose its topic. That window is milliseconds (vs. the full cleanup
      // delay without this guard) and self-heals — persistent transports
      // recover subscribers on the next publish (e.g. Redis NOGROUP
      // recreation). Closing it fully would require distributed locking,
      // which best-effort topic cleanup does not justify.
      const workflowsStore = await this.mastra.getStorage()?.getStore('workflows');
      if (workflowsStore) {
        const snapshot = await this.#runStorage(workflowId, runId, undefined, storageVersion).loadHeader();
        const status = typeof snapshot === 'string' ? undefined : snapshot?.status;
        const currentExecutionGeneration = typeof snapshot === 'string' ? undefined : snapshot?.executionGeneration;
        // An older generation never owns deletion of the runId-scoped watch
        // topic after a newer execution has taken over, even if that newer
        // execution has already become terminal. Its own retention timer owns
        // shared-topic cleanup. The old generation may still clear its exact,
        // generation-scoped lifecycle log after its retention horizon.
        if (currentExecutionGeneration && currentExecutionGeneration !== executionGeneration) {
          await this.mastra.pubsub.clearTopic(getWorkflowLifecycleTopic({ workflowId, runId, executionGeneration }));
          return;
        }
        // Run was restarted (possibly by another worker process) after the
        // terminal end that scheduled this cleanup: it is writing to its
        // topic again, and its own terminal end will reschedule deletion.
        if (status && WorkflowEventProcessor.ACTIVE_RUN_STATUSES.has(status)) return;
      }
      await Promise.all([
        this.mastra.pubsub.clearTopic(`workflow.events.v2.${runId}`),
        this.mastra.pubsub.clearTopic(getWorkflowLifecycleTopic({ workflowId, runId, executionGeneration })),
      ]);
    } catch (err) {
      this.mastra.getLogger()?.warn('Failed to clear workflow events topic', { workflowId, runId, error: err });
    }
  }

  /**
   * Get or create an AbortController for a workflow run
   */
  private getOrCreateAbortController(
    runId: string,
    requestContext?: ProcessorArgs['requestContext'],
    parentWorkflow?: ParentWorkflow,
  ): AbortController {
    const generation = currentRunFenceScope()?.generationFor?.(runId);
    let controller = this.abortControllers.get(runId);
    const previous = controller && this.controllerGenerations.get(controller);
    const context = new RequestContext<unknown>(Object.entries(requestContext ?? {}));
    const claim = getExecutionClaimScope(context, runId, parentWorkflow)?.claim;
    const generations = new Map<string, number>();
    if (generation !== undefined) generations.set(runId, generation);
    // Independent nested claims have their own generation counter. Capture the
    // ancestor's claim separately so its cancellation targets this attachment.
    for (let parent = parentWorkflow; parent?.runId; parent = parent.parentWorkflow) {
      const claim = getExecutionClaimScope(context, parent.runId, parent.parentWorkflow)?.claim;
      if (claim?.generation !== undefined) generations.set(parent.runId, claim.generation);
    }
    if (claim?.agentId && [...generations].some(([id, generation]) => generation < (previous?.get(id) ?? generation))) {
      throw new DurableExecutionFenceError(EXECUTION_SUPERSEDED_ERROR_ID, {
        runId,
        agentId: claim.agentId,
        executionId: claim.executionId,
      });
    }
    if (
      !controller ||
      (generations.size > 0 &&
        (previous?.size !== generations.size ||
          [...generations].some(([id, generation]) => previous?.get(id) !== generation)))
    ) {
      controller = new AbortController();
      this.abortControllers.set(runId, controller);
      this.controllerGenerations.set(controller, generations);
    }
    return controller;
  }

  /**
   * Cancel a workflow run and all its nested child workflows
   */
  private cancelRunAndChildren(runId: string, generation?: number, cancellationRunId = runId): void {
    // Abort only the execution that issued the cancellation, not a successor.
    const controller = this.abortControllers.get(runId);
    if (
      controller &&
      (generation === undefined || this.controllerGenerations.get(controller)?.get(cancellationRunId) === generation)
    ) {
      controller.abort();
    }

    // Find and cancel all child workflows
    for (const [childRunId, parentRunId] of this.parentChildRelationships.entries()) {
      if (parentRunId === runId) {
        this.cancelRunAndChildren(childRunId, generation, cancellationRunId);
      }
    }
  }

  /**
   * Handle an abort for `runId` received on its control topic.
   *
   * The processor that consumed `workflow.cancel` already aborted its own
   * controllers and is finalizing the run, so the run's own controller here is
   * marked cancel-handled: the step unwinds without publishing a second
   * `workflow.cancel`. Nested runs are aborted unhandled, exactly as
   * {@link cancelRunAndChildren} does locally, so each publishes its own
   * cancel and settles canceled. Idempotent: a redelivered or self-echoed
   * abort finds the controllers already aborted.
   */
  private abortRunFromControl(runId: string, generation?: number): void {
    // Every processor hears every broadcast abort; only one executing a step
    // of this run (or of a nested run) has something to abort. Leaving other
    // controllers alone keeps a stale aborted one from outliving the run here.
    if (!this.stepRunRefs.has(runId)) {
      this.missedControlAborts++;
      return;
    }
    const own = this.abortControllers.get(runId);
    if (
      own &&
      !own.signal.aborted &&
      (generation === undefined || this.controllerGenerations.get(own)?.get(runId) === generation)
    ) {
      this.cancelHandledControllers.add(own);
    }
    const visit = (id: string) => {
      const controller = this.abortControllers.get(id);
      if (
        controller &&
        !controller.signal.aborted &&
        (generation === undefined || this.controllerGenerations.get(controller)?.get(runId) === generation)
      ) {
        this.controlAbortedControllers.add(controller);
        controller.abort();
      }
      for (const [childRunId, parentRunId] of this.parentChildRelationships.entries()) {
        if (parentRunId === id) visit(childRunId);
      }
    };
    visit(runId);
  }

  /**
   * Make sure this processor listens on {@link WORKFLOW_CONTROL_TOPIC}.
   *
   * `workflow.cancel` is consumed by one processor of the consumer group, but
   * the step it must abort can be running on any replica, so the cancelling
   * processor broadcasts an abort that every processor receives and matches
   * against the runs it is executing. One ungrouped subscription per
   * processor, opened by its first step and kept for its lifetime: transports
   * share one reader/subscription per topic per process, so the cost does not
   * grow with runs or steps. `latest`: aborts from before the subscription
   * belong to runs this processor was not executing; the window before it is
   * ready is covered by {@link abortRunsCanceledInStorage}.
   *
   * A failed subscribe is not fatal — the step falls back to the storage
   * re-check and the next step retries the subscribe.
   */
  private async ensureControlSubscription(): Promise<void> {
    const pubsub = this.mastra.pubsub;
    if (typeof pubsub?.subscribe !== 'function') return;
    if (this.controlSubscription?.pubsub !== pubsub) {
      const cb: EventCallback = (event, ack) => {
        if (event?.type === WORKFLOW_CONTROL_ABORT && event.runId)
          this.abortRunFromControl(event.runId, event.data?.generation);
        // Ack every delivery so durable transports don't keep it pending.
        void ack?.().catch(() => {});
      };
      const ready = pubsub.subscribe(WORKFLOW_CONTROL_TOPIC, cb, { startFrom: 'latest' }).then(
        () => true,
        err => {
          this.mastra
            .getLogger()
            ?.warn('Failed to subscribe to workflow control topic; remote cancel will not reach this step', {
              error: err,
            });
          if (this.controlSubscription?.ready === ready) this.controlSubscription = undefined;
          return false;
        },
      );
      const subscription = { pubsub, ready, isReady: false };
      void ready.then(ok => {
        subscription.isReady = ok;
      });
      this.controlSubscription = subscription;
    }
    await this.controlSubscription.ready;
  }

  /**
   * Whether an abort broadcast published from now on reaches this processor:
   * delivered to {@link abortRunFromControl}, which aborts it or counts it in
   * {@link missedControlAborts}. Taken by {@link #dispatch} before its state
   * load, so a step whose event passed the guard while this was false
   * re-checks storage: a cancel landing in between was never delivered.
   */
  private isControlSubscriptionReady(): boolean {
    return this.controlSubscription?.pubsub === this.mastra.pubsub && this.controlSubscription.isReady;
  }

  /**
   * Abort the step's runs if a cancel was persisted for any of them (`runIds`:
   * the step's run and its ancestors) before this processor could hear its
   * broadcast — between the dispatch guard's state load and the step's
   * controller being registered (counted in {@link missedControlAborts}), or
   * before the control subscription was ready when the step was dispatched.
   * Only called in those windows:
   * each call is a full snapshot read per run.
   * `EventedRun.cancel` persists `canceled` before publishing `workflow.cancel`,
   * so the processor handling that event finalizes the run, as with a
   * broadcast abort.
   */
  private async abortRunsCanceledInStorage(runIds: { workflowId: string; runId: string }[]): Promise<void> {
    // A failed read throws so the step event is retried rather than run unchecked.
    const states = await Promise.all(runIds.map(({ workflowId, runId }) => this.loadData({ workflowId, runId })));
    // Ancestors last, so a cancelled parent's walk sees the nested runs' controllers.
    for (let i = states.length - 1; i >= 0; i--) {
      if (states[i]?.status === 'canceled') {
        const runId = runIds[i]!.runId;
        this.abortRunFromControl(runId, currentRunFenceScope()?.generationFor?.(runId));
        return;
      }
    }
  }

  /**
   * Count an in-flight step against `runIds` (its run and its ancestors).
   *
   * @returns A release function that must be called when the step finishes.
   */
  private retainRunsForStep(runIds: string[]): () => void {
    const retained = [...new Set(runIds)];
    for (const runId of retained) this.stepRunRefs.set(runId, (this.stepRunRefs.get(runId) ?? 0) + 1);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      for (const runId of retained) {
        const refs = (this.stepRunRefs.get(runId) ?? 1) - 1;
        if (refs > 0) {
          this.stepRunRefs.set(runId, refs);
          continue;
        }
        this.stepRunRefs.delete(runId);
        if (!this.startedRuns.has(runId)) {
          // This processor may never see the run's workflow.end, so nothing
          // else would clean up what the step path recorded for it.
          this.abortControllers.delete(runId);
          this.parentChildRelationships.delete(runId);
        } else {
          // A controller aborted by another processor's cancel is not cleaned
          // up here by cleanupRun; drop it so a restart of the runId gets a
          // fresh one.
          const controller = this.abortControllers.get(runId);
          if (controller && this.controlAbortedControllers.has(controller)) {
            this.abortControllers.delete(runId);
          }
        }
      }
    };
  }

  /**
   * Clean up abort controller and relationships when a workflow completes.
   * Also cleans up any orphaned child entries that reference this run as parent.
   */
  private cleanupRun(runId: string): void {
    const generation = currentRunFenceScope()?.generationFor?.(runId);
    const controller = this.abortControllers.get(runId);
    if (controller && generation !== undefined && this.controllerGenerations.get(controller)?.get(runId) !== generation)
      return;
    this.abortControllers.delete(runId);
    this.startedRuns.delete(runId);
    this.parentChildRelationships.delete(runId);
    this.runFormats.delete(runId);

    // Clean up any orphaned child entries pointing to this run as their parent
    for (const [childRunId, parentRunId] of this.parentChildRelationships.entries()) {
      if (parentRunId === runId) {
        this.parentChildRelationships.delete(childRunId);
      }
    }
  }

  /**
   * Resolves the tracing context for a run, walking up the parent chain so a
   * nested workflow run (e.g. `agentic-execution` inside `agentic-loop`)
   * inherits its parent's parent span. `EventedRun.start` records the context
   * on Mastra keyed by runId; nested runs are only registered against their
   * parent.
   */
  private resolveRunTracingContext(runId: string): TracingContext | undefined {
    const seen = new Set<string>();
    let current: string | undefined = runId;
    while (current && !seen.has(current)) {
      seen.add(current);
      const ctx = this.mastra.__getRunTracingContext?.(current);
      if (ctx) return ctx;
      current = this.parentChildRelationships.get(current);
    }
    return undefined;
  }

  private endRunSpans(args: ProcessorArgs, status: WorkflowRunStatus) {
    const failure = args.prevResult?.status === 'failed' ? args.prevResult : undefined;
    const termination =
      failure && args.workflow?.options?.isOwnershipLostError?.(failure.error)
        ? { outcome: 'interrupted' as const, stopReason: null, stopReasonContext: null }
        : workflowTermination({
            status,
            error: failure?.error,
            tripwire: failure?.tripwire,
          });
    const root = this.mastra.__getRunTracingContext?.(args.runId)?.currentSpan;
    if (root?.type === SpanType.WORKFLOW_RUN && root.entityId === args.workflowId) {
      completeWorkflowSpan(
        root,
        failure && termination.outcome !== 'interrupted'
          ? { error: { ...termination, error: getErrorFromUnknown(failure?.error), endTree: true } }
          : {
              end: {
                ...termination,
                output: args.prevResult?.status === 'success' ? args.prevResult.output : undefined,
                endTree: true,
              },
            },
      );
      this.mastra.__unregisterRunTracingContext?.(args.runId);
    }
  }

  /**
   * The evented engine holds the live span on Mastra (since it can't ride pubsub
   * events), so we resolve it via runId here.
   */
  private resolveSuspendTracingContext(runId: string): WorkflowStateTracingContext | undefined {
    return getWorkflowResumeTracingContext(this.resolveRunTracingContext(runId)?.currentSpan);
  }

  /**
   * The workflow's `pruneSnapshot` option. Storage v2 runs prune only once they `finished`, and only
   * for a workflow that sets `storageVersion: 2` itself, as on the default engine: until then their
   * later steps load earlier results from storage, so pruning a stored result would change what
   * those steps read.
   */
  #pruneSnapshotOf(workflow: Workflow | undefined, finished = false) {
    if (currentStorageVersion() !== 2) return workflow?.options?.pruneSnapshot;
    return finished && workflow?.options?.storageVersion === 2 ? workflow.options.pruneSnapshot : undefined;
  }

  /** Whether this run's step writes carry start/completion guards. */
  #guardsSteps(store: WorkflowsStorage | undefined): store is WorkflowsStorage {
    return !!store?.supportsWorkflowStepGuards?.();
  }

  /**
   * Whether this worker runs a fresh top-level start. The caller wrote the run `pending` and settles a start whose
   * dispatch publish rejected by moving it from `pending` to `failed` with a compare-and-set; this moves it from
   * `pending` to `running` the same way, recording the start event, so a start is either run here or settled failed
   * by its caller, never both. A broker can store a start and still reject its publish, or deliver it twice.
   *
   * A delivery of the start that took the run (an unacked redelivery, or a second copy of the event) runs it again
   * only while no step has a result: then the first delivery got no further than writing the run. A run that went
   * past its start, ended, or was taken by another start event is dropped. A run that isn't stored has nothing to
   * race on and runs. On a store whose header updates are not atomic (`supportsConcurrentUpdates()` is false) there
   * is no compare-and-set: only a run already ended or canceled is dropped.
   * @param eventId - The delivered `workflow.start` event's id
   */
  async #admitStart(workflowId: string, runId: string, eventId: string, executionGeneration: string): Promise<boolean> {
    const store = await this.mastra.getStorage()?.getStore('workflows');
    if (!store) return true;
    const runStorage = this.#runStorage(workflowId, runId);
    const atomic = store.supportsConcurrentUpdates();
    if (
      atomic &&
      (await runStorage.updateHeader({
        status: 'running',
        expectedStatus: 'pending',
        expectedExecutionGeneration: executionGeneration,
        startEventId: eventId,
      }))
    ) {
      return true;
    }
    const header = await runStorage.loadHeader();
    if (!header) return true;
    if (header.executionGeneration && header.executionGeneration !== executionGeneration) return false;
    if (!atomic) return header.status === 'pending' || header.status === 'running';
    if (header.status === 'running' && header.startEventId === eventId) {
      const stored = await runStorage.loadForResume({ wait: false });
      const started = Object.keys(stored?.context ?? {}).some(id => id !== 'input' && id !== '__state');
      if (!started) return true;
    }
    this.mastra.getLogger()?.debug('Dropping a workflow start: the run was settled, ended or already started', {
      workflowId,
      runId,
      eventId,
      storedStatus: header.status,
    });
    return false;
  }

  /**
   * Applies the workflow's `pruneSnapshot` option to an already-persisted snapshot.
   *
   * The evented engine persists suspensions via merge operations
   * (`updateWorkflowResults` + `updateWorkflowState`) rather than writing a full
   * snapshot object, so the prune hook can't intercept the write itself. Instead,
   * after the merge completes, we load the merged snapshot, prune it, and
   * re-persist the full row. No-op when the workflow has no `pruneSnapshot` option.
   */
  private async pruneAndRepersistSnapshot({
    workflow,
    workflowId,
    runId,
    expectedExecutionGeneration,
    terminalHandoff = false,
    finished = false,
    fence,
  }: {
    workflow: Workflow | undefined;
    workflowId: string;
    runId: string;
    expectedExecutionGeneration?: string;
    terminalHandoff?: boolean;
    /** Set when the run finished (see `#pruneSnapshotOf`). */
    finished?: boolean;
    /** The ownership claim the write must still hold, so a stale delivery can't rewrite the run. */
    fence?: RunFence;
  }): Promise<boolean> {
    const pruneSnapshot = this.#pruneSnapshotOf(workflow, finished);
    if (!pruneSnapshot && !terminalHandoff) return true;
    // A finished storage v2 run prunes exactly once: the hook's write replaces the results it read,
    // so running it again (a redelivered `workflow.end`) would hand it its own output.
    const pruneOnce = finished && !!pruneSnapshot && currentStorageVersion() === 2;
    let guarded = false;
    try {
      const workflowsStore = await this.mastra.getStorage()?.getStore('workflows');
      guarded = this.#guardsSteps(workflowsStore);
      if (!workflowsStore || (!pruneSnapshot && !guarded)) return true;
      const runStorage = this.#runStorage(workflowId, runId);
      const snapshot = await runStorage.loadFull();
      if (!snapshot) return true;
      if (pruneOnce && snapshot.prunedAtSeq !== undefined) return true;
      let pruned: WorkflowRunState;
      try {
        pruned = pruneSnapshot ? pruneSnapshot({ snapshot, workflowStatus: snapshot.status }) : snapshot;
      } catch (error) {
        this.mastra.getLogger()?.warn?.(`Failed to prune workflow snapshot for run ${runId}: ${error}`);
        return true;
      }
      // In the same write as the pruned results; a drive that re-runs the run writes fresh headers,
      // clearing it, so its own finish prunes again.
      if (pruneOnce) pruned = { ...pruned, prunedAtSeq: runStorage.storedState(snapshot)?.seq ?? snapshot.timestamp };
      if (terminalHandoff && guarded) {
        for (const result of Object.values(pruned.context)) {
          if (result?.metadata?.startedBy) {
            result.metadata = { ...result.metadata, __continuationStarted: true };
          }
        }
      }
      const persisted = {
        ...pruned,
        executionGeneration: snapshot.executionGeneration,
        lifecycleResumeAttempt: snapshot.lifecycleResumeAttempt,
        lifecycleStepStates: snapshot.lifecycleStepStates,
      };
      if (currentStorageVersion() === 1 && expectedExecutionGeneration) {
        return (
          (await workflowsStore.persistWorkflowSnapshot({
            workflowName: workflowId,
            runId,
            snapshot: persisted,
            fence,
            expectedExecutionGeneration,
          })) !== false
        );
      }
      return runStorage.writeSnapshot(persisted, guarded ? undefined : await runStorage.loadResourceId(), { fence });
    } catch (error) {
      if (isWorkflowStaleSnapshotPersistError(error)) {
        // The re-persist CAS lost to a delete/reopen between the snapshot read
        // and the write: the reopened lifetime owns the row now, so this
        // handler must stop rather than publish the stale suspension.
        return false;
      }
      // Pruning is a size optimization — never fail the suspension over it.
      this.mastra.getLogger()?.warn?.(`Failed to prune workflow snapshot for run ${runId}: ${error}`);
      return true;
    }
  }

  /**
   * Applies the workflow's `pruneSnapshot` hook to a single completed step
   * result before it is written by `updateWorkflowResults`, so the prune rides
   * the same atomic merge write instead of a second full-row read-modify-write.
   *
   * The merge write bypasses the prune hook, so a completed step would keep its
   * full `payload`/`output` — for the durable loop, the whole iteration state
   * (`accumulatedSteps`/`messageListState`) — and the stored row (which every
   * merge re-reads and re-serializes) grows with each step until the process
   * OOMs (COR-1431). Returns `storedResult` unchanged when the workflow has no
   * `pruneSnapshot` option. The hook needs the surrounding run context
   * (`activeStepsPath`, `activePaths`, `serializedStepGraph`) to decide what a
   * restart still reads, so it is invoked with a complete running snapshot built
   * from the in-flight run state.
   *
   * Live execution keeps the FULL result (the caller stores `storedResult` in
   * its in-memory `stepResults`); only the persisted record is pruned, matching
   * the default engine, which treats its in-memory `stepResults` as truth.
   */
  private pruneStepResultForPersist({
    workflow,
    runId,
    state,
    stepId,
    storedResult,
    stepResults,
    executionPath,
    activeStepsPath,
  }: {
    workflow: Workflow | undefined;
    runId: string;
    state: Record<string, any> | undefined;
    stepId: string;
    storedResult: StepResult<any, any, any, any>;
    stepResults: Record<string, StepResult<any, any, any, any>> | undefined;
    executionPath: number[];
    activeStepsPath: Record<string, number[]>;
  }): StepResult<any, any, any, any> {
    const pruneSnapshot = this.#pruneSnapshotOf(workflow);
    if (!pruneSnapshot) return storedResult;
    try {
      const snapshot: WorkflowRunState = {
        runId,
        status: 'running',
        value: state ?? {},
        context: { ...(stepResults ?? {}), [stepId]: storedResult } as WorkflowRunState['context'],
        serializedStepGraph: workflow?.serializedStepGraph ?? [],
        activePaths: executionPath,
        activeStepsPath,
        suspendedPaths: {},
        resumeLabels: {},
        waitingPaths: {},
        timestamp: Date.now(),
      };
      const pruned = pruneSnapshot({ snapshot, workflowStatus: 'running' });
      return (pruned?.context?.[stepId] as StepResult<any, any, any, any>) ?? storedResult;
    } catch (error) {
      // Pruning is a size optimization — never fail the step over it.
      this.mastra.getLogger()?.warn?.(`Failed to prune step result for step ${stepId}: ${error}`);
      return storedResult;
    }
  }

  private serializeParentWorkflow(parent: ParentWorkflow): StoredParentWorkflow {
    // A restored continuation gets the step results of its time, so the stamp of this time is dropped.
    const {
      stepResults: _,
      input: __,
      guardedOnlySnapshotId: ___,
      startedBy: ____,
      stepGraph: _____,
      parentWorkflow,
      ...continuation
    } = parent as ParentWorkflow & { stepGraph?: unknown };
    return {
      ...continuation,
      parentWorkflow: parentWorkflow ? this.serializeParentWorkflow(parentWorkflow) : undefined,
    };
  }

  async restoreParentWorkflow(parent: NestedWorkflowParent): Promise<ParentWorkflow> {
    if (!('executionPath' in parent)) {
      throw new Error(`Missing continuation for parent workflow ${parent.workflowId}`);
    }
    // A continuation stored by a worker that kept the descriptor stamp would otherwise pair a stamp
    // from before the suspension with the fresh step results below.
    const { startedBy: _storedStamp, ...continuation } = parent as StoredParentWorkflow & { startedBy?: string };
    const live =
      this.#resolveLiveWorkflow(continuation as ParentWorkflow) ?? this.#tryResolveWorkflow(parent.workflowId);
    if (!live) {
      throw new Error(`Cannot restore parent workflow ${parent.workflowId} for nested resume`);
    }
    const workflowsStore = await this.mastra.getStorage()?.getStore('workflows');
    const snapshot = await workflowsStore?.loadWorkflowSnapshot({
      workflowName: parent.workflowId,
      runId: parent.runId,
    });
    if (!snapshot || typeof snapshot === 'string') {
      throw new Error(`Cannot load parent workflow ${parent.workflowId} for nested resume`);
    }
    return {
      ...continuation,
      stepResults: snapshot.context,
      input: {
        status: 'success',
        output: snapshot.context[parent.stepId]?.payload,
      },
      parentWorkflow: continuation.parentWorkflow
        ? await this.restoreParentWorkflow(continuation.parentWorkflow)
        : undefined,
    };
  }

  __registerMastra(mastra: Mastra) {
    super.__registerMastra(mastra);
    this.stepExecutor.__registerMastra(mastra);
  }

  /**
   * Resolves a workflow by id without throwing. Searches first by the
   * workflow's `.id` (the value that ends up on event payloads) and then
   * falls back to the registration key in `Mastra.workflows`. Returns
   * `undefined` if neither lookup succeeds — callers decide how to handle
   * the missing case (e.g. terminal failure vs. cleanup pass-through) so
   * we don't throw inside `#dispatch` and trigger infinite event retries.
   */
  #tryResolveWorkflow(workflowId: string): Workflow | undefined {
    try {
      return this.mastra.getWorkflowById(workflowId) as Workflow;
    } catch {
      return undefined;
    }
  }

  /**
   * Returns true when an `updateWorkflowResults` write was fenced by an
   * execution-generation mismatch: the stored snapshot belongs to a different
   * execution lifetime (PF-4385 tombstone reopen), so this handler is stale and
   * must stop before advancing `stepResults` or publishing further events.
   * Distinct from the `{}` missing-record fallback, which is a normal
   * no-storage / persistence-opt-out path that keeps the inline result.
   */
  #isStaleResultWrite(
    result: UpdateWorkflowResultsResult | undefined,
    context: { workflowId: string; runId: string; stepId: string },
  ): result is typeof STALE_EXECUTION_RESULT {
    if (!isStaleExecutionResult(result)) return false;
    this.mastra
      .getLogger()
      ?.debug?.('WorkflowEventProcessor: stopping stale-lifetime handler after fenced result write', context);
    return true;
  }

  /**
   * Returns true when an `updateWorkflowResults` write fell back to the `{}`
   * missing-record result: no snapshot row exists for this run. Transient
   * nested executions legitimately have no persisted row, so a subsequent
   * `updateWorkflowState` returning `undefined` on that path is the ordinary
   * persistence opt-out — not a stale generation — and must not halt the
   * handler. Top-level evented runs always persist their initial record in
   * `EventedRun.start`, so a missing row there means the run was deleted.
   */
  #isMissingRecordResult(result: UpdateWorkflowResultsResult | undefined): boolean {
    return result !== undefined && !isStaleExecutionResult(result) && Object.keys(result).length === 0;
  }

  /**
   * Resolves the live, in-process workflow instance described by
   * `{ workflowId, runId, parentWorkflow }`. Run-scoped internal registrations
   * win (closure-bound instances like `agentic-loop`). When a parent
   * descriptor exists the target is a *nested* workflow — possibly
   * closure-bound and never publicly registered — so descent from the parent
   * descriptor is authoritative: a miss propagates instead of degrading to an
   * id lookup, because dispatch relies on failing loudly when a descriptor no
   * longer matches this worker's topology (cf. the stale-build fence below).
   * Only descriptors without a parent are resolved via the public registry.
   *
   * Misses come in two modes: `getNestedWorkflow` *throws* when the ancestor
   * chain root isn't in any registry, and returns `null` when the chain
   * resolves but the `executionPath` doesn't land on a workflow-bearing
   * entry. Call sites that can degrade gracefully (see `processWorkflowEnd`)
   * must handle both.
   *
   * Note: `parentWorkflow` must be the descriptor of the *parent* of the
   * workflow being resolved — `getNestedWorkflow` descends one level from the
   * descriptor it's given (and into the loop *body* for `loop`/`foreach`
   * entries), so calling it on the target's own descriptor would resolve one
   * level too deep. To resolve the workflow a `ParentWorkflow` descriptor
   * itself refers to, pass the descriptor's fields (its `parentWorkflow` is
   * the grandparent, whose descent lands back on the descriptor's workflow).
   */
  /** The live workflow `parentWorkflow` describes, by grandparent descent, else by id. */
  #resolveLiveParentWorkflow(parentWorkflow: ParentWorkflow): Workflow | undefined {
    try {
      const live = this.#resolveLiveWorkflow(parentWorkflow);
      if (live) return live;
    } catch {
      // Registry lookups throw when the ancestor chain root isn't registered
      // on this worker; fall through to resolving it by id.
    }
    return this.#tryResolveWorkflow(parentWorkflow.workflowId);
  }

  #resolveLiveWorkflow({
    workflowId,
    runId,
    parentWorkflow,
  }: {
    workflowId: string;
    runId: string;
    parentWorkflow?: ParentWorkflow;
  }): Workflow | null | undefined {
    if (this.mastra.__hasInternalWorkflow(workflowId, runId)) {
      return this.mastra.__getInternalWorkflow(workflowId, runId);
    }
    if (parentWorkflow) {
      return getNestedWorkflow(this.mastra, parentWorkflow);
    }
    return this.#tryResolveWorkflow(workflowId);
  }

  /**
   * Stale-build fence for scheduled fires (#19169).
   *
   * A `workflow.start` published by the scheduler carries no step graph —
   * only a workflow id, which this process resolves against its *own*
   * registry. When the scheduler cannot keep the fire local (scheduler-only
   * topology) the event reaches every consumer on the shared topic, so a
   * straggler from a previous deploy could execute an outdated graph and
   * skip steps the current build added (e.g. a gate enforcing a disable).
   *
   * The scheduler stamps `scheduleDefinitionHash` from the schedule row.
   * If our locally registered definition hashes differently, we refuse the
   * fire and record a failed trigger so the mismatch is visible in schedule
   * history rather than silently doing nothing.
   *
   * Fails open when the event carries no hash (imperative/legacy schedules
   * and all non-scheduled runs) or when our own graph can't be hashed.
   *
   * @returns `true` to proceed with execution, `false` to abandon the fire.
   */
  async #ensureScheduledDefinitionMatches(data: unknown, workflow: Workflow): Promise<boolean> {
    const expected = (data as { scheduleDefinitionHash?: unknown } | undefined)?.scheduleDefinitionHash;
    if (typeof expected !== 'string' || !expected) return true;

    const localHash = computeScheduleDefinitionHash(workflow.serializedStepGraph);
    if (!localHash || localHash === expected) return true;

    const { workflowId, runId } = data as { workflowId: string; runId: string };
    this.mastra
      .getLogger()
      ?.error?.(
        'Refusing scheduled workflow fire: local definition does not match the schedule row. This instance is running a different build of the workflow.',
        { workflowId, runId, expectedDefinitionHash: expected, localDefinitionHash: localHash },
      );

    try {
      const schedulesStore = await this.mastra.getStorage()?.getStore('schedules');
      // The scheduler derives runId as `sched_<scheduleId>_<scheduledFireAt>`.
      const match = /^sched_(.+)_(\d+)$/.exec(runId);
      if (schedulesStore && match) {
        await schedulesStore.recordTrigger({
          scheduleId: match[1]!,
          runId,
          scheduledFireAt: Number(match[2]),
          actualFireAt: Date.now(),
          outcome: 'failed',
          error: `Stale workflow definition on consuming instance (expected ${expected}, local ${localHash})`,
          triggerKind: 'schedule-fire',
        });
      }
    } catch (err) {
      // History is diagnostic — never let it resurrect a refused fire.
      this.mastra.getLogger()?.warn?.('Failed to record stale-definition schedule trigger', { runId, error: err });
    }

    return false;
  }

  async #runScheduledDefaultWorkflow(
    workflow: Workflow,
    workflowData: Omit<ProcessorArgs, 'workflow'> & { initialState?: Record<string, any> },
    trigger: ScheduledWorkflowTrigger,
    currentState: WorkflowRunState | null | undefined,
  ): Promise<void> {
    const { runId, resourceId, prevResult, initialState, requestContext } = workflowData;
    const logger = this.mastra.getLogger();

    // The claim id is the run id and `createRun` persists a snapshot, so an
    // existing snapshot means this fire was already started (redelivery).
    if (currentState) {
      logger?.debug?.('Scheduled workflow run already exists for claim, skipping', {
        scheduleId: trigger.scheduleId,
        runId,
      });
      return;
    }

    // Errors before the run exists propagate so the delivery is retried.
    const run = await workflow.createRun({ runId, resourceId });

    // From here on the run exists and a redelivery would be skipped, so record
    // the failure instead of rethrowing (which would publish `workflow.fail`
    // for a run the evented engine does not own).
    try {
      await run.start({
        inputData: prevResult?.status === 'success' ? prevResult.output : undefined,
        initialState,
        requestContext: new RequestContext(Object.entries(requestContext ?? {})),
      });
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      logger?.error?.('Scheduled workflow run threw', { scheduleId: trigger.scheduleId, runId, error: err });
      try {
        const schedulesStore = await this.mastra.getStorage()?.getStore('schedules');
        await schedulesStore?.recordTrigger({
          scheduleId: trigger.scheduleId,
          runId,
          scheduledFireAt: trigger.scheduledFireAt,
          actualFireAt: Date.now(),
          outcome: 'failed',
          error: message,
          triggerKind: trigger.triggerKind,
        });
      } catch (recordErr) {
        // History is diagnostic — never let it turn a handled fire into a retry.
        logger?.warn?.('Failed to record failed schedule trigger', { runId, error: recordErr });
      }
    }
  }

  /**
   * A sleep's completion event could not be published after retries. Fail the run so callers
   * waiting on it hear back instead of hanging on a sleep that will never wake.
   */
  #failSleepCompletion(args: Omit<ProcessorArgs, 'workflow'>, error: unknown) {
    const logger = this.mastra.getLogger();
    logger?.error('Failed to publish workflow sleep completion; failing the run', {
      workflowId: args.workflowId,
      runId: args.runId,
      error,
    });
    void this.errorWorkflow(args, getErrorFromUnknown(error)).catch(failError =>
      logger?.error('Failed to publish workflow.fail after sleep completion failure', {
        workflowId: args.workflowId,
        runId: args.runId,
        error: failError,
      }),
    );
  }

  private async errorWorkflow(
    {
      parentWorkflow,
      workflowId,
      runId,
      resumeSteps,
      stepResults,
      resumeData,
      requestContext,
      actor,
      executionGeneration: suppliedExecutionGeneration,
      lifecycleResumeAttempt = 0,
      lifecycleStepStates = {},
    }: Omit<ProcessorArgs, 'workflow'>,
    e: Error,
  ) {
    const executionGeneration = requireWorkflowExecutionGeneration(
      suppliedExecutionGeneration,
      `Evented workflow error ${workflowId}/${runId}`,
    );
    await this.#pubsub.publish('workflows', {
      type: 'workflow.fail',
      runId,
      data: {
        executionGeneration,
        lifecycleResumeAttempt,
        lifecycleStepStates,
        workflowId,
        runId,
        executionPath: [],
        resumeSteps,
        stepResults,
        prevResult: { status: 'failed', error: getErrorFromUnknown(e).toJSON() },
        requestContext,
        actor,
        resumeData,
        activeStepsPath: {},
        parentWorkflow: parentWorkflow,
      },
    });
  }

  protected async processWorkflowCancel({ workflowId, runId, prevResult, ...args }: ProcessorArgs) {
    const generation = currentRunFenceScope()?.generationFor?.(runId);

    const currentState = await this.#runStorage(workflowId, runId).loadFull();

    if (!currentState) {
      this.mastra.getLogger()?.warn('Canceling workflow without loaded state', { workflowId, runId });
    }

    const executionGeneration = requireWorkflowExecutionGeneration(
      args.executionGeneration,
      `Evented workflow cancellation ${workflowId}/${runId}`,
    );
    const lifecycleStepStates = mergeWorkflowStepLifecycleStates(
      args.lifecycleStepStates,
      currentState?.executionGeneration === executionGeneration ? currentState.lifecycleStepStates : undefined,
    );
    const activeStepsPath = currentState?.activeStepsPath ?? args.activeStepsPath;
    // A cancel event may be processed by a different worker than the one
    // running the step. Close each active coordinate represented by the
    // persisted activeStepsPath when cancellation observes it. Admission vs.
    // cancel linearization and multiple concurrent foreach coordinates for one
    // step id require the storage-atomic PF-2013 contract; this legacy map
    // cannot prove either invariant. The executing worker may publish the same
    // semantic events after observing its abort, and deterministic IDs make
    // that at-least-once duplicate idempotent for consumers.
    const persistedLifecycleStepStates =
      currentState?.executionGeneration === executionGeneration
        ? (currentState.lifecycleStepStates ?? lifecycleStepStates)
        : lifecycleStepStates;
    const activeStepIdentities: Array<{ stepId: string; stepCallId: string; stepAttempt: number }> = [];
    for (const [activeStepId, executionPath] of Object.entries(activeStepsPath ?? {})) {
      const identity = resolvePersistedActiveStepLifecycleIdentity({
        workflow: args.workflow,
        workflowId,
        runId,
        executionGeneration,
        activeStepId,
        executionPath,
        lifecycleStepStates: persistedLifecycleStepStates,
        stepResult: currentState?.context?.[activeStepId],
      });
      if (!identity) continue;
      activeStepIdentities.push(identity);
    }

    //call end workflow with status of canceled to indicate the workflow was canceled
    await this.endWorkflow(
      {
        workflowId,
        runId,
        prevResult,
        ...args,
        executionGeneration,
        lifecycleStepStates,
      },
      'canceled',
      async () => {
        // Cancellation side effects (remote abort broadcast, local abort, and
        // step-canceled lifecycle events) must follow terminal admission so a
        // losing or duplicate cancel never emits events or aborts another run.
        const controller = this.abortControllers.get(runId);
        if (
          controller &&
          (generation === undefined || this.controllerGenerations.get(controller)?.get(runId) === generation)
        )
          this.cancelHandledControllers.add(controller);
        await this.#pubsub.publish(WORKFLOW_CONTROL_TOPIC, {
          type: WORKFLOW_CONTROL_ABORT,
          runId,
          data: generation === undefined ? {} : { generation },
        });
        this.cancelRunAndChildren(runId, generation);
        for (const identity of activeStepIdentities) {
          await publishWorkflowLifecycleEvent({
            pubsub: this.mastra.pubsub,
            workflowId,
            runId,
            executionGeneration,
            event: { type: 'step.canceled', ...identity },
          });
          await publishWorkflowLifecycleEvent({
            pubsub: this.mastra.pubsub,
            workflowId,
            runId,
            executionGeneration,
            event: { type: 'step.finished', ...identity, status: 'canceled' },
          });
        }
      },
    );
  }

  protected async processWorkflowStart({
    workflow,
    parentWorkflow,
    workflowId,
    runId,
    resumeSteps,
    prevResult,
    resumeData,
    resumeLabel,
    replayedByRestart,
    timeTravel,
    restart,
    executionPath,
    stepResults,
    requestContext,
    actor,
    perStep,
    format,
    state,
    outputOptions,
    forEachIndex,
    initializeSnapshot,
    resourceId: eventResourceId,
    executionGeneration: suppliedExecutionGeneration,
    lifecycleResumeAttempt = 0,
    lifecycleStepStates = {},
    lifecycleStartKind = 'start',
    eventId,
  }: ProcessorArgs & { initialState?: Record<string, any> }) {
    const executionGeneration = requireWorkflowExecutionGeneration(
      suppliedExecutionGeneration,
      `Evented workflow start ${workflowId}/${runId}`,
    );
    // Use initialState from event data if provided, otherwise use state from ProcessorArgs
    let initialState = (arguments[0] as any).initialState ?? state ?? {};
    let completed = restart && resolveCompletedRestartEntry(workflow.stepGraph, restart, initialState);
    // PF-6640 sync: the fork persists every finished loop iteration as a `success`
    // body record (processWorkflowLoop's next-iteration write), so for a loop a
    // saved success is only a completed entry when the loop decided to stop.
    // Use the committed decision when one was saved (#28054), otherwise decide
    // from the saved output; an unfinished loop restarts through the normal path.
    const completedEntry = completed ? workflow.stepGraph[restart!.activePaths[0] ?? 0] : undefined;
    if (completed && completedEntry?.type === 'loop') {
      const saved = restart!.stepResults[getEntryId(completedEntry.step)]!;
      const condition =
        saved.metadata?.loopCondition ??
        (await evaluateLoopCondition(
          {
            workflowId,
            runId,
            executionPath: restart!.activePaths,
            stepResults: restart!.stepResults,
            activeStepsPath: restart!.activeStepsPath,
            resumeSteps: [],
            requestContext,
            actor,
            state: completed.state,
            prevResult: saved,
          } as Omit<ProcessorArgs, 'workflow'>,
          completedEntry,
          this.stepExecutor,
          saved,
        ));
      if ((completedEntry.loopType === 'dountil') !== !!condition) completed = undefined;
    }
    let successorActiveStepsPath: Record<string, number[]> | undefined;
    if (completed) {
      stepResults = completed.stepResults;
      initialState = completed.state;
      const successor = workflow.stepGraph[completed.executionPath[0]!];
      const captured = workflow.stepGraph[restart!.activePaths[0] ?? 0]!;
      if (
        successor &&
        (isSingleStepEntry(successor) ||
          successor.type === 'loop' ||
          successor.type === 'sleep' ||
          successor.type === 'sleepUntil' ||
          successor.type === 'parallel' ||
          successor.type === 'conditional') &&
        getStepIds(successor).some(id => getStepIds(captured).includes(id))
      ) {
        // Reusing an ID would overwrite the only completed-boundary record.
        // Atomically checkpoint the successor's inputs and cursor instead.
        const ids = getStepIds(successor);
        const isContainer = successor.type === 'parallel' || successor.type === 'conditional';
        // Conditions may read the completed result via getStepResult. Decide the
        // route before replacing those records, and retain it across recovery.
        const conditionalRoute =
          successor.type === 'conditional'
            ? {
                index: completed.executionPath[0]!,
                branches: await this.stepExecutor.evaluateConditions({
                  workflowId,
                  runId,
                  step: successor,
                  stepResults: stepResults ?? {},
                  state: initialState,
                  requestContext: new RequestContext(Object.entries(requestContext ?? {})),
                  actor,
                  input: completed.output,
                }),
              }
            : undefined;
        successorActiveStepsPath = {};
        stepResults = { ...stepResults };
        for (const [branchIndex, id] of ids.entries()) {
          stepResults[id] = {
            status: 'running',
            payload: completed.output,
            startedAt: Date.now(),
            metadata: {
              startedBy: eventId,
              // The successor delivery receives its own ID from pubsub when published.
              __restartPending: true,
              ...(conditionalRoute ? { __restartConditional: conditionalRoute } : {}),
            },
          };
          if (isContainer) successorActiveStepsPath[id] = [...completed.executionPath, branchIndex];
        }
        const collisionIndex = ids.findIndex(id => getStepIds(captured).includes(id));
        executionPath = isContainer ? [...completed.executionPath, collisionIndex] : completed.executionPath;
        restart = { ...restart!, activePaths: executionPath, activeStepsPath: successorActiveStepsPath };
      }
    }
    // Preserve resourceId from an existing snapshot if present (resume /
    // timeTravel / restart keep their original attribution); otherwise fall
    // back to the resourceId carried on the event, which is how schedule-fired
    // runs — that have no pre-existing snapshot — get attributed.
    const runStorage = this.#runStorage(workflow.id, runId);
    // The process that started the run saved its resume tracing context with the run record. This
    // worker may have no live span for the run, so a suspend here can only save what it carries over.
    // Both read the same row and nothing is written between them, so they don't wait on each other.
    const [storedResourceId, header] = await Promise.all([runStorage.loadResourceId(), runStorage.loadHeader()]);
    const resourceId = storedResourceId ?? eventResourceId;
    const tracingContext = header?.tracingContext;

    // Check shouldPersistSnapshot option - default to true if not specified
    // This is particularly important for resume: if shouldPersist returns false for 'running',
    // we shouldn't overwrite the existing 'suspended' status with 'running'.
    // A storage v2 run is always stored while it runs: its steps load from it. (`EventedRun.start`
    // stores a top-level run regardless; this stores a nested one.)
    const persistRequested =
      workflow?.options?.shouldPersistSnapshot?.({
        stepResults: stepResults ?? {},
        workflowStatus: 'running',
      }) ?? true;
    const shouldPersist = currentStorageVersion() === 2 || persistRequested;

    // Guarded execution requires a durable run row even when optional snapshots are disabled. A
    // resume keeps the row it resumes; a nested run started after one inherits the resume and has none.
    const guardsSteps = this.#guardsSteps(await this.mastra.getStorage()?.getStore('workflows'));
    const requiresGuardedSnapshot = guardsSteps && !restart && (!header || (!timeTravel && !resumeSteps?.length));

    // A resume or time travel event is applied once. Delivered again, it must not rewrite the run
    // from its own data, which would undo the progress made since. Only the latest applied event
    // sends its first step event again, and only while the step it targets is still as that event
    // wrote it; the guards then decide.
    const targetId = timeTravel ? timeTravel.steps?.[0] : resumeSteps?.[0];
    const trigger =
      guardsSteps &&
      !restart &&
      !!eventId &&
      !!targetId &&
      getStepId(workflow, executionPath ?? [0]) === targetId &&
      (!!timeTravel || !!resumeSteps?.length);
    // The target as this event writes it: a resume finds its step suspended. A storage v2 resume
    // event carries no step results, so the occurrence it expected is kept with the run.
    const writtenStatus = timeTravel ? timeTravel.stepResults?.[targetId!]?.status : 'suspended';
    const appliedTriggerEventIds = header?.appliedTriggerEventIds ?? [];
    // A top-level resume or time travel applies to a stored run. Found missing, the run finished and
    // its snapshot was declined and deleted: this is a late copy of the event, not a run to recreate.
    // (A nested run started after a parent resume inherits the resume and has no run stored yet.)
    if (trigger && !header && !parentWorkflow) {
      this.mastra.getLogger()?.debug('Ignoring a repeated workflow trigger: the run is no longer stored', {
        workflowId,
        runId,
        eventId,
      });
      return;
    }
    const alreadyApplied = trigger && !!header && appliedTriggerEventIds.includes(eventId);
    if (alreadyApplied) {
      const latest = appliedTriggerEventIds.at(-1) === eventId;
      const stored = latest ? (await runStorage.loadStep(targetId!))?.context?.[targetId!] : undefined;
      if (
        !latest ||
        header.status !== 'running' ||
        stored?.status !== writtenStatus ||
        stored?.metadata?.startedBy !== header.appliedTriggerTargetStartedBy
      ) {
        this.mastra.getLogger()?.debug('Ignoring a repeated workflow trigger: the run already went past it', {
          workflowId,
          runId,
          eventId,
          storedStatus: header.status,
        });
        return;
      }
    }

    const resolvedFormat = format ?? this.runFormats.get(runId);
    // Preserve resourceId from an existing snapshot if present (resume /
    // timeTravel / restart keep their original attribution); otherwise fall
    // back to the resourceId carried on the event, which is how schedule-fired
    // runs — that have no pre-existing snapshot — get attributed.
    const workflowsStore = await this.mastra.getStorage()?.getStore('workflows');
    const terminalRecoveryEnabled =
      currentStorageVersion() === 1 && workflowsStore?.getWorkflowTerminalizationCapabilities().recoveryVersion === 1;
    const existingRun = terminalRecoveryEnabled
      ? await workflowsStore?.getWorkflowRunById({ runId, workflowName: workflow.id })
      : undefined;
    const retainedRunSnapshot = existingRun
      ? typeof existingRun.snapshot === 'string'
        ? (JSON.parse(existingRun.snapshot) as WorkflowRunState)
        : existingRun.snapshot
      : undefined;
    const serializedStepGraph = retainedRunSnapshot?.serializedStepGraph ?? workflow.serializedStepGraph;
    if (
      terminalRecoveryEnabled &&
      retainedRunSnapshot &&
      createWorkflowTerminalGraphFingerprint(serializedStepGraph) !==
        createWorkflowTerminalGraphFingerprint(workflow.serializedStepGraph)
    ) {
      throw new MastraError({
        id: 'MASTRA_WORKFLOW_TERMINAL_RECOVERY_GRAPH_CONFLICT',
        text: 'Workflow graph does not match the retained recovery snapshot',
        domain: ErrorDomain.MASTRA_WORKFLOW,
        category: ErrorCategory.SYSTEM,
      });
    }
    const shouldInitializeSnapshot = shouldPersist || initializeSnapshot === true || !!timeTravel;
    const guardedOnlySnapshotId =
      !persistRequested && !alreadyApplied && (requiresGuardedSnapshot || shouldInitializeSnapshot)
        ? globalThis.crypto.randomUUID()
        : undefined;
    const initialWorkflowSnapshot: WorkflowRunState | undefined =
      shouldInitializeSnapshot || requiresGuardedSnapshot
        ? {
            // Upstream #25389: a restarted run keeps its restart routing in the running
            // snapshot, so a crash right after the restart start can be restarted again.
            activePaths: restart ? (executionPath ?? restart.activePaths) : [],
            suspendedPaths: {},
            resumeLabels: {},
            waitingPaths: {},
            activeStepsPath: restart?.activeStepsPath ?? {},
            parentWorkflow: parentWorkflow
              ? { ...this.serializeParentWorkflow(parentWorkflow), foreachIndex: forEachIndex }
              : undefined,
            serializedStepGraph,
            requestContext: getPersistedRequestContext(requestContext, workflow),
            ...(tracingContext ? { tracingContext } : {}),
            guardedOnlySnapshot: !persistRequested,
            ...(guardedOnlySnapshotId && { guardedOnlySnapshotId }),
            ...(trigger
              ? {
                  appliedTriggerEventIds: [...appliedTriggerEventIds, eventId!],
                  appliedTriggerTargetStartedBy: (timeTravel?.stepResults ?? stepResults)?.[targetId!]?.metadata
                    ?.startedBy,
                }
              : header?.appliedTriggerEventIds && { appliedTriggerEventIds: header.appliedTriggerEventIds }),
            // Kept, or recorded for a start whose run wasn't stored before it (a scheduled fire), so a repeated delivery
            // of this start is recognized (see `#admitStart`).
            ...(header?.startEventId
              ? { startEventId: header.startEventId }
              : !parentWorkflow &&
                !restart &&
                !timeTravel &&
                !resumeSteps?.length &&
                eventId && { startEventId: eventId }),

            timestamp: Date.now(),
            runId,
            executionGeneration,
            lifecycleResumeAttempt,
            lifecycleStepStates,
            context: {
              ...(stepResults ?? {
                input: prevResult?.status === 'success' ? prevResult.output : undefined,
              }),
              __state: initialState,
            },
            status: 'running',
            value: initialState,
          }
        : undefined;
    const initialWorkflowSnapshotToPersist = initialWorkflowSnapshot
      ? {
          ...(this.#pruneSnapshotOf(workflow)
            ? workflow.options.pruneSnapshot!({
                snapshot: initialWorkflowSnapshot,
                workflowStatus: initialWorkflowSnapshot.status,
              })
            : initialWorkflowSnapshot),
          executionGeneration,
          lifecycleResumeAttempt,
          lifecycleStepStates,
        }
      : undefined;
    const retainedChildEvidence =
      parentWorkflow && terminalRecoveryEnabled && !shouldInitializeSnapshot && workflowsStore
        ? await Promise.all([
            workflowsStore.loadWorkflowSnapshot({ workflowName: workflow.id, runId }),
            workflowsStore.getWorkflowTerminalization({ workflowName: workflow.id, runId }),
            workflowsStore.getWorkflowTerminalRecoveryAncestry({ workflowName: workflow.id, runId }),
          ])
        : undefined;
    const persistedChildSnapshot = retainedChildEvidence?.[0];
    const retainedChildTerminalization = retainedChildEvidence?.[1];
    const retainedChildRecovery = retainedChildEvidence?.[2];
    // Storage capability alone must not opt transient workflows into persistence.
    // A nested run participates in recovery only when this transition is durable
    // or an earlier durable snapshot proves that this is a replay/resume.
    const terminalRecoveryActive =
      terminalRecoveryEnabled &&
      (shouldInitializeSnapshot ||
        (persistedChildSnapshot !== null && persistedChildSnapshot !== undefined) ||
        retainedChildTerminalization?.status === 'found' ||
        retainedChildRecovery?.status === 'found');
    // Missing means an older/internal producer did not declare the boundary, so
    // remain fail-closed. A declared transient parent and transient child can run
    // entirely in-process even when the configured store supports recovery.
    const parentRequiresDurableEvidence =
      parentWorkflow !== undefined &&
      (parentWorkflow.shouldPersistSnapshot !== false || shouldInitializeSnapshot || terminalRecoveryActive);

    const isReopenedExecution = Boolean(timeTravel || parentWorkflow?.timeTravel || restart || parentWorkflow?.restart);
    let parentSnapshot: WorkflowRunState | null | undefined;
    let parentTerminalStatus: GetWorkflowRunTerminalStatusResult | undefined;
    let parentForEachIndex: number | undefined;
    let recoveryAncestry: WorkflowTerminalRecoveryAncestryV1 | undefined;
    let childSnapshotEnsuredByAdmission = false;
    let reopenedParentBypassedLatch = false;
    if (
      parentWorkflow &&
      workflowsStore &&
      currentStorageVersion() === 1 &&
      (shouldInitializeSnapshot || terminalRecoveryActive || parentRequiresDurableEvidence)
    ) {
      [parentSnapshot, parentTerminalStatus] = await Promise.all([
        workflowsStore.loadWorkflowSnapshot({
          workflowName: parentWorkflow.workflowId,
          runId: parentWorkflow.runId,
        }),
        terminalRecoveryEnabled
          ? workflowsStore.getWorkflowRunTerminalStatus({
              workflowName: parentWorkflow.workflowId,
              runId: parentWorkflow.runId,
            })
          : Promise.resolve(undefined),
      ]);
      const parentLiveForReopen =
        isReopenedExecution &&
        parentSnapshot !== null &&
        parentSnapshot !== undefined &&
        !WorkflowEventProcessor.TERMINAL_CHILD_RUN_STATUSES.has(parentSnapshot.status) &&
        (!parentSnapshot.executionGeneration ||
          parentSnapshot.executionGeneration === parentWorkflow.executionGeneration);
      if (parentTerminalStatus?.status === 'terminal') {
        if (!parentLiveForReopen) return;
        reopenedParentBypassedLatch = true;
      }
      if (terminalRecoveryEnabled && parentTerminalStatus?.status === 'unsupported') {
        throw new MastraError({
          id: 'MASTRA_WORKFLOW_TERMINAL_RECOVERY_ADMISSION_UNAVAILABLE',
          text: 'Workflow storage does not expose durable parent terminal status',
          domain: ErrorDomain.MASTRA_WORKFLOW,
          category: ErrorCategory.SYSTEM,
        });
      }
      if (parentSnapshot) {
        if (WorkflowEventProcessor.TERMINAL_CHILD_RUN_STATUSES.has(parentSnapshot.status)) return;
        const parentEntry =
          this.#resolveLiveParentWorkflow(parentWorkflow)?.stepGraph[parentWorkflow.executionPath[0]!] ??
          (parentWorkflow as { stepGraph?: Array<{ type?: string }> }).stepGraph?.[parentWorkflow.executionPath[0]!] ??
          parentSnapshot.serializedStepGraph?.[parentWorkflow.executionPath[0]!];
        parentForEachIndex =
          parentEntry?.type === 'foreach' ? (forEachIndex ?? parentWorkflow.executionPath[1]) : undefined;
        const source =
          parentForEachIndex === undefined
            ? {
                kind: 'step' as const,
                stepId: parentWorkflow.stepId,
                executionPath: parentWorkflow.executionPath,
              }
            : {
                kind: 'foreach-iteration' as const,
                stepId: parentWorkflow.stepId,
                containerPath: [parentWorkflow.executionPath[0]!],
                iterationIndex: parentForEachIndex,
              };
        if (terminalRecoveryActive) {
          const retained =
            retainedChildRecovery ??
            (await workflowsStore.getWorkflowTerminalRecoveryAncestry({
              workflowName: workflow.id,
              runId,
            }));
          recoveryAncestry =
            retained.status === 'found'
              ? retained.record.ancestry
              : materializeWorkflowTerminalRecoveryAncestry([
                  {
                    version: 1,
                    childWorkflowName: workflow.id,
                    childRunId: runId,
                    parentWorkflowName: parentWorkflow.workflowId,
                    parentRunId: parentWorkflow.runId,
                    parentGraphFingerprint: createWorkflowTerminalGraphFingerprint(parentSnapshot.serializedStepGraph),
                    source,
                    inputPointer: { kind: 'parent-source-payload', stepId: parentWorkflow.stepId },
                    resultPointer: { kind: 'retained-terminal-result', workflowName: workflow.id, runId },
                    resumeMetadata: {
                      wasResume: parentWorkflow.resume === true,
                      resumeSteps: parentWorkflow.resumeSteps ?? [],
                    },
                  },
                  // A redelivered start in this process sees the ancestry this handler
                  // already stored on the (shared) event: drop that own frame, never chain it twice.
                  ...(parentWorkflow.recoveryAncestry?.[0]?.childWorkflowName === workflow.id &&
                  parentWorkflow.recoveryAncestry[0].childRunId === runId
                    ? parentWorkflow.recoveryAncestry.slice(1)
                    : (parentWorkflow.recoveryAncestry ?? [])),
                ]);
          parentWorkflow.recoveryAncestry = recoveryAncestry;
        }
      } else if (terminalRecoveryEnabled && parentRequiresDurableEvidence) {
        throw new MastraError({
          id: 'MASTRA_WORKFLOW_TERMINAL_RECOVERY_PARENT_MISSING',
          text: 'Nested workflow recovery parent evidence is missing',
          domain: ErrorDomain.MASTRA_WORKFLOW,
          category: ErrorCategory.SYSTEM,
        });
      }
    }

    if (parentWorkflow?.runId) {
      // Register nested-run fence coverage before admission, ownership binding, or the first
      // child header/snapshot write so every parent and child write carries the parent claim.
      coverNestedRun(parentWorkflow.runId, runId);
    }

    if (parentWorkflow && parentSnapshot && workflowsStore && (shouldInitializeSnapshot || terminalRecoveryActive)) {
      const existing = parentSnapshot.context?.[workflowId] as any;
      const existingMetadata = existing?.metadata ?? {};
      const existingWorkflowMetadata = existingMetadata.__workflow_meta ?? {};
      const nestedRunMetadata =
        parentForEachIndex === undefined
          ? { ...existingMetadata, nestedRunId: runId }
          : {
              ...existingMetadata,
              foreachNestedRunIds: {
                ...(existingMetadata.foreachNestedRunIds ?? {}),
                [parentForEachIndex]: runId,
              },
              __workflow_meta: {
                ...existingWorkflowMetadata,
                [WORKFLOW_TERMINAL_FOREACH_RUN_KEY]: {
                  ...(existingWorkflowMetadata[WORKFLOW_TERMINAL_FOREACH_RUN_KEY] ?? {}),
                  [String(parentForEachIndex)]: runId,
                },
              },
            };
      const parentResult = {
        startedAt: existing?.startedAt ?? Date.now(),
        status: 'running' as const,
        payload: existing?.payload ?? parentWorkflow.input?.output ?? {},
        ...(existing ?? {}), // preserve anything else (suspendPayload, etc.)
        ...(parentForEachIndex !== undefined
          ? {
              metadata: {
                ...existingMetadata,
                foreachNestedRunIds: {
                  ...(existingMetadata.foreachNestedRunIds ?? {}),
                  [parentForEachIndex]: runId,
                },
              },
            }
          : {}),
        // A child start does not own queued siblings from this potentially stale snapshot (upstream #26368).
        ...(parentForEachIndex !== undefined && Array.isArray(existing?.output)
          ? { output: existing.output.map((value: unknown) => (isQueuedForeachIteration(value) ? null : value)) }
          : {}),
      };
      let fallbackOwnershipBinding = !terminalRecoveryActive || reopenedParentBypassedLatch;
      if (terminalRecoveryActive && !reopenedParentBypassedLatch) {
        if (!recoveryAncestry) {
          throw new MastraError({
            id: 'MASTRA_WORKFLOW_TERMINAL_RECOVERY_ANCESTRY_UNAVAILABLE',
            text: 'Nested workflow recovery ancestry could not be retained',
            domain: ErrorDomain.MASTRA_WORKFLOW,
            category: ErrorCategory.SYSTEM,
          });
        }
        const admission = await workflowsStore.admitWorkflowNestedRun({
          workflowName: parentWorkflow.workflowId,
          runId: parentWorkflow.runId,
          stepId: parentWorkflow.stepId,
          nestedWorkflowName: workflow.id,
          nestedRunId: runId,
          expectedChildGraphFingerprint: createWorkflowTerminalGraphFingerprint(serializedStepGraph),
          forEachIndex: parentForEachIndex,
          result: parentResult,
          requestContext: getPersistedRequestContext(requestContext, workflow),
          recoveryAncestry,
          ...(initialWorkflowSnapshotToPersist
            ? {
                initialChildSnapshot: {
                  snapshot: initialWorkflowSnapshotToPersist,
                  // A stored run without a resource reads back `null` (PG); it carries no identity.
                  ...(resourceId == null ? {} : { resourceId }),
                },
              }
            : {}),
        });
        if (admission.status === 'parent_terminal' || admission.status === 'child_terminal') {
          // A time-travel or restart reopening a previously completed/failed run
          // can still observe the prior lifetime's terminal latch on the store
          // even though the parent (and child) snapshots were explicitly reopened
          // to `running` under the new execution generation.
          const parentLiveForReopen =
            isReopenedExecution &&
            !WorkflowEventProcessor.TERMINAL_CHILD_RUN_STATUSES.has(parentSnapshot.status) &&
            (!parentSnapshot.executionGeneration ||
              parentSnapshot.executionGeneration === parentWorkflow.executionGeneration);
          if (!parentLiveForReopen) return;
          fallbackOwnershipBinding = true;
        } else if (admission.status !== 'admitted' && admission.status !== 'already_admitted') {
          throw new MastraError({
            id:
              admission.status === 'ownership_conflict'
                ? 'MASTRA_WORKFLOW_NESTED_RUN_OWNERSHIP_CONFLICT'
                : admission.status === 'ancestry_conflict'
                  ? 'MASTRA_WORKFLOW_TERMINAL_RECOVERY_ANCESTRY_CONFLICT'
                  : admission.status === 'child_snapshot_conflict'
                    ? 'MASTRA_WORKFLOW_NESTED_RUN_CHILD_SNAPSHOT_CONFLICT'
                    : admission.status === 'parent_snapshot_conflict'
                      ? 'MASTRA_WORKFLOW_NESTED_RUN_PARENT_SNAPSHOT_CONFLICT'
                      : 'MASTRA_WORKFLOW_TERMINAL_RECOVERY_ADMISSION_UNAVAILABLE',
            text: 'Nested workflow recovery admission could not be retained',
            domain: ErrorDomain.MASTRA_WORKFLOW,
            category: ErrorCategory.SYSTEM,
          });
        } else {
          if (initialWorkflowSnapshotToPersist) {
            if (admission.childSnapshotState === 'not_requested') {
              throw new MastraError({
                id: 'MASTRA_WORKFLOW_NESTED_RUN_INITIALIZATION_UNAVAILABLE',
                text: 'Nested workflow initial snapshot was not retained with durable admission',
                domain: ErrorDomain.MASTRA_WORKFLOW,
                category: ErrorCategory.SYSTEM,
              });
            }
            // Time travel / restart re-entering an already-admitted child retains
            // the old child snapshot inside `admitWorkflowNestedRun`; only a newly
            // initialized snapshot (or a normal start/resume) satisfies the write.
            childSnapshotEnsuredByAdmission =
              admission.childSnapshotState === 'initialized' || (!timeTravel && !restart);
          }
          if (admission.status === 'already_admitted') {
            const [retainedChild, childTerminalization] = await Promise.all([
              workflowsStore.loadWorkflowSnapshot({ workflowName: workflow.id, runId }),
              retainedChildTerminalization ??
                workflowsStore.getWorkflowTerminalization({ workflowName: workflow.id, runId }),
            ]);
            if (
              !timeTravel &&
              ((retainedChild && WorkflowEventProcessor.TERMINAL_CHILD_RUN_STATUSES.has(retainedChild.status)) ||
                childTerminalization.status === 'found')
            ) {
              return;
            }
            if (!retainedChild && !timeTravel) {
              throw new MastraError({
                id: 'MASTRA_WORKFLOW_NESTED_RUN_RETAINED_SNAPSHOT_MISSING',
                text: 'Nested workflow retained recovery ancestry has no durable child snapshot',
                domain: ErrorDomain.MASTRA_WORKFLOW,
                category: ErrorCategory.SYSTEM,
              });
            }
          }
        }
      }
      if (fallbackOwnershipBinding) {
        const ownership = await workflowsStore.bindWorkflowNestedRunOwnership({
          workflowName: parentWorkflow.workflowId,
          runId: parentWorkflow.runId,
          stepId: parentWorkflow.stepId,
          nestedRunId: runId,
          forEachIndex: parentForEachIndex,
          result: parentResult,
          requestContext: getPersistedRequestContext(requestContext, workflow),
        });
        if (ownership.status === 'unsupported') {
          const ownershipFallbackWrite = await workflowsStore.updateWorkflowResults({
            workflowName: parentWorkflow.workflowId,
            runId: parentWorkflow.runId,
            stepId: parentWorkflow.stepId,
            result: { ...parentResult, metadata: nestedRunMetadata },
            requestContext: getPersistedRequestContext(requestContext, workflow),
            executionGeneration: parentWorkflow.executionGeneration,
          });
          if (
            this.#isStaleResultWrite(ownershipFallbackWrite, {
              workflowId: parentWorkflow.workflowId,
              runId: parentWorkflow.runId,
              stepId: parentWorkflow.stepId,
            })
          ) {
            return;
          }
        } else if (ownership.status !== 'bound' && ownership.status !== 'already_bound') {
          throw new MastraError({
            id: 'MASTRA_WORKFLOW_NESTED_RUN_OWNERSHIP_CONFLICT',
            text: 'Nested workflow run ownership conflicts with retained evidence',
            domain: ErrorDomain.MASTRA_WORKFLOW,
            category: ErrorCategory.SYSTEM,
          });
        }
      }
    }

    if (
      parentWorkflow &&
      workflowsStore &&
      terminalRecoveryEnabled &&
      !terminalRecoveryActive &&
      parentRequiresDurableEvidence
    ) {
      const currentParentTerminalStatus = await workflowsStore.getWorkflowRunTerminalStatus({
        workflowName: parentWorkflow.workflowId,
        runId: parentWorkflow.runId,
      });
      if (currentParentTerminalStatus.status === 'terminal') return;
      if (currentParentTerminalStatus.status !== 'nonterminal') {
        throw new MastraError({
          id:
            currentParentTerminalStatus.status === 'missing_run'
              ? 'MASTRA_WORKFLOW_TERMINAL_RECOVERY_PARENT_MISSING'
              : 'MASTRA_WORKFLOW_TERMINAL_RECOVERY_ADMISSION_UNAVAILABLE',
          text: 'Nested workflow recovery parent evidence is unavailable',
          domain: ErrorDomain.MASTRA_WORKFLOW,
          category: ErrorCategory.SYSTEM,
        });
      }
    }

    const guardedResume =
      lifecycleStartKind === 'resume' && !parentWorkflow && workflowsStore?.supportsConcurrentUpdates();
    const nestedResumeClaim = lifecycleStartKind === 'resume' && Boolean(parentWorkflow) && Boolean(workflowsStore);
    if (!alreadyApplied && nestedResumeClaim && workflowsStore) {
      // A nested resume is published directly by its parent without a prior
      // `Run.resume()` header claim, while `admitWorkflowNestedRun()` retains
      // the existing suspended child row untouched. Advance the child header
      // atomically from `suspended` (previous resume attempt) to `running`
      // (this resume attempt) so subsequent leaf step reservations match.
      const childRunStorage = this.#runStorage(workflow.id, runId);
      const claimed = await childRunStorage.updateHeader({
        status: 'running',
        executionGeneration,
        lifecycleResumeAttempt,
        lifecycleStepStates,
        ...(shouldInitializeSnapshot
          ? {
              activePaths: [],
              suspendedPaths: {},
              resumeLabels: {},
              waitingPaths: {},
              activeStepsPath: {},
            }
          : {}),
        expectedStatus: ['suspended', 'running'],
        expectedExecutionGeneration: executionGeneration,
        expectedLifecycleResumeAttempt: Math.max(0, lifecycleResumeAttempt - 1),
      });
      if (!claimed) {
        const current = await childRunStorage.loadHeader();
        if (current && WorkflowEventProcessor.TERMINAL_CHILD_RUN_STATUSES.has(current.status)) {
          return;
        }
        if (
          current?.executionGeneration &&
          (current.executionGeneration !== executionGeneration ||
            (current.lifecycleResumeAttempt ?? 0) !== lifecycleResumeAttempt)
        ) {
          await this.publishSupersededAdmission(workflow.id, runId, executionGeneration, lifecycleResumeAttempt);
          return;
        }
      }
      childSnapshotEnsuredByAdmission = true;
    }
    if (!alreadyApplied && guardedResume && workflowsStore) {
      // The publisher already claimed this suspension. Recheck that exact claim
      // after parent admission and never replace its snapshot with an unguarded
      // running payload: cancellation may have committed while dispatch waited.
      const currentClaim = await this.#runStorage(workflow.id, runId).updateHeader({
        status: 'running',
        ...(trigger
          ? {
              appliedTriggerEventIds: [...appliedTriggerEventIds, eventId!],
              appliedTriggerTargetStartedBy: initialWorkflowSnapshot?.appliedTriggerTargetStartedBy,
            }
          : {}),
        expectedStatus: 'running',
        expectedExecutionGeneration: executionGeneration,
        expectedLifecycleResumeAttempt: lifecycleResumeAttempt,
        ...(shouldInitializeSnapshot
          ? {
              activePaths: [],
              suspendedPaths: {},
              resumeLabels: {},
              waitingPaths: {},
              activeStepsPath: {},
              lifecycleStepStates,
            }
          : {}),
      });
      if (!currentClaim) {
        await this.publishSupersededAdmission(workflow.id, runId, executionGeneration, lifecycleResumeAttempt);
        return;
      }
    }

    // PF-6182: a restart was claimed by `Run.restart` before it was dispatched.
    // Its running snapshot is written as a lifetime-bound step update under
    // that claim, which never recreates a run deleted since the claim (for
    // example by account erasure); a first start still creates its row below.
    const fencedRestart =
      currentStorageVersion() === 1 &&
      !!restart &&
      !parentWorkflow &&
      shouldPersist &&
      !childSnapshotEnsuredByAdmission &&
      !!workflowsStore &&
      workflowsStore.getWorkflowResumeCapabilities()?.fencedStepUpdateVersion === 1;
    if (fencedRestart && workflowsStore) {
      const written = await workflowsStore.persistWorkflowStepUpdate({
        workflowName: workflow.id,
        runId,
        resourceId,
        expectedExecutionGeneration: executionGeneration,
        expectedLifecycleResumeAttempt: lifecycleResumeAttempt,
        snapshot: initialWorkflowSnapshotToPersist!,
      });
      if (written.status !== 'persisted') {
        await this.publishSupersededAdmission(workflow.id, runId, executionGeneration, lifecycleResumeAttempt);
        return;
      }
    }

    // A child resumed directly leaves the step of every ancestor that runs it suspended. Each
    // hand-back up the chain completes its step under the stamp kept there, which the guard only
    // accepts on a running record. These are writes to the ancestors' runs, so they do not depend
    // on whether this run stores its own. They come before that write, which marks the resume as
    // applied, so a redelivery cannot skip them. A foreach level is skipped: its hand-back merges.
    if (guardsSteps && parentWorkflow && resumeSteps?.length && !restart) {
      for (
        let parent: ParentWorkflow | undefined = parentWorkflow, stepId = workflowId;
        parent;
        stepId = parent.workflowId, parent = parent.parentWorkflow
      ) {
        const parentIsForeach =
          this.#resolveLiveParentWorkflow(parent)?.stepGraph[parent.executionPath[0]!]?.type === 'foreach';
        const parentStorage = this.#runStorage(parent.workflowId, parent.runId, parent.executionGeneration);
        const existing = parentIsForeach ? undefined : (await parentStorage.loadStep(stepId))?.context?.[stepId];
        if (existing?.status === 'suspended') {
          await parentStorage.writeStepResult({
            stepId,
            result: { ...existing, status: 'running' },
            requestContext: getPersistedRequestContext(requestContext, workflow),
          });
        }
      }
    }

    if (
      !alreadyApplied &&
      !guardedResume &&
      !fencedRestart &&
      !childSnapshotEnsuredByAdmission &&
      initialWorkflowSnapshotToPersist
    ) {
      const written = await runStorage.writeSnapshot(
        initialWorkflowSnapshotToPersist,
        resourceId,
        trigger
          ? { expectedLastTriggerEventId: appliedTriggerEventIds.at(-1) ?? null, storedRun: header ?? undefined }
          : undefined,
      );
      if (!written) return;
    }
    if (currentStorageVersion() === 2) {
      if (parentWorkflow) {
        const parentStorage = this.#runStorage(parentWorkflow.workflowId, parentWorkflow.runId);
        const parentIsForeach =
          this.#resolveLiveParentWorkflow(parentWorkflow)?.stepGraph[parentWorkflow.executionPath[0]!]?.type ===
          'foreach';
        const parentSnap = await parentStorage.loadStep(workflowId);
        const existing = parentSnap?.context?.[workflowId] as any;
        // Every foreach child start carries only its own index, so the write must merge with the
        // stored result: v2 would otherwise drop the sibling run ids restart relies on.
        const writeParentStep = parentIsForeach
          ? parentStorage.mergeStepResult.bind(parentStorage)
          : parentStorage.writeStepResult.bind(parentStorage);
        await writeParentStep({
          stepId: workflowId,
          result: {
            startedAt: existing?.startedAt ?? Date.now(),
            status: 'running',
            payload: existing?.payload ?? parentWorkflow.input?.output ?? {},
            ...(existing ?? {}), // preserve anything else (suspendPayload, etc.)
            // A child start does not own queued siblings from this potentially stale snapshot.
            ...(parentIsForeach && Array.isArray(existing?.output)
              ? { output: existing.output.map((value: unknown) => (isQueuedForeachIteration(value) ? null : value)) }
              : {}),
            metadata: {
              ...(existing?.metadata ?? {}),
              nestedRunId: runId,
              ...(parentIsForeach ? { foreachNestedRunIds: { [parentWorkflow.executionPath[1]!]: runId } } : {}),
            },
          },
          requestContext: getPersistedRequestContext(requestContext, workflow),
        });
      }
    }

    // The run is now admitted (or readmitted through time travel/restart), so
    // cancel any terminal-topic cleanup before the first new watch event is
    // published. Delaying this until after durable parent admission keeps a
    // rejected stale child start from leaving cleanup state behind.
    this.cancelRunTopicCleanup(workflowId, runId, executionGeneration);

    // Announce the run only after durable nested admission succeeds. A stale
    // child start rejected by a terminal parent must remain invisible to
    // stream/watch consumers because no child execution will follow it.
    await this.mastra.pubsub.publish(`workflow.events.v2.${runId}`, {
      type: 'watch',
      runId,
      data: {
        type: 'workflow-start',
        payload: {
          runId,
        },
      },
    });

    await publishWorkflowLifecycleEvent({
      pubsub: this.mastra.pubsub,
      workflowId,
      runId,
      executionGeneration,
      event:
        lifecycleStartKind === 'resume'
          ? { type: 'workflow.resumed', resumeAttempt: lifecycleResumeAttempt, resumeData }
          : {
              type: 'workflow.started',
              resumeAttempt: lifecycleResumeAttempt,
              input: prevResult?.status === 'success' ? prevResult.output : undefined,
            },
    });

    // Create process-local execution state only after durable parent admission
    // succeeds, so a rejected child cannot leave abort or relationship debris.
    this.runFormats.set(runId, resolvedFormat);
    this.startedRuns.add(runId);
    this.getOrCreateAbortController(runId, requestContext, parentWorkflow);
    if (parentWorkflow?.runId) {
      this.parentChildRelationships.set(runId, parentWorkflow.runId);
    }

    // Keep the captured cursor until the successor records its own input. A crash
    // between this snapshot and dispatch must revisit the same completed boundary.
    if (completed) {
      executionPath = completed.executionPath;
      prevResult = { status: 'success', output: completed.output } as StepResult<any, any, any, any>;
      restart = undefined;
      resumeSteps = [];
      resumeData = undefined;
      replayedByRestart = undefined;
      timeTravel = undefined;
    }
    const startExecutionPath = executionPath ?? [0];
    await this.#pubsub.publish('workflows', {
      type: 'workflow.step.run',
      runId,
      data: {
        parentWorkflow,
        workflowId,
        runId,
        executionGeneration,
        lifecycleResumeAttempt,
        lifecycleStepStates,
        executionPath: startExecutionPath,
        resumeSteps,
        stepResults: {
          ...(stepResults ?? {
            input: prevResult?.status === 'success' ? prevResult.output : undefined,
          }),
          __state: initialState,
        },
        prevResult,
        timeTravel,
        restart,
        requestContext,
        actor,
        resumeData,
        resumeLabel,
        ...(replayedByRestart ? { replayedByRestart } : {}),
        activeStepsPath: successorActiveStepsPath ?? restart?.activeStepsPath ?? {},
        perStep,
        state: initialState,
        outputOptions,
        guardedOnlySnapshotId,
        forEachIndex,
      },
    });
  }

  /**
   * PF-6182: an admission whose claim no longer holds (the run was deleted, for
   * example by account erasure, or another generation took it over) runs
   * nothing. Settle this generation's caller with the default engine's
   * superseded outcome instead of leaving `restart()`/`resume()` waiting on a
   * finish event that would never arrive.
   */
  private async publishSupersededAdmission(
    workflowId: string,
    runId: string,
    executionGeneration: string,
    lifecycleResumeAttempt: number,
  ): Promise<void> {
    await this.mastra.pubsub.publish('workflows-finish', {
      type: 'workflow.superseded',
      runId,
      data: { workflowId, runId, executionGeneration, lifecycleResumeAttempt },
    });
  }

  protected async endWorkflow(
    args: ProcessorArgs,
    status: 'success' | 'failed' | 'canceled' | 'paused' = 'success',
    admission?: (() => Promise<void>) | boolean,
  ) {
    const {
      workflowId,
      runId,
      prevResult,
      perStep,
      workflow,
      stepResults,
      activeStepsPath,
      executionPath,
      parentWorkflow,
      state,
      executionGeneration: suppliedExecutionGeneration,
      lifecycleResumeAttempt = 0,
    } = args;
    const pausesRun = typeof admission === 'boolean' ? admission : !!perStep;
    const afterTerminalAdmission = typeof admission === 'function' ? admission : undefined;
    const runStorage = this.#runStorage(workflowId, runId);
    const executionGeneration = requireWorkflowExecutionGeneration(
      suppliedExecutionGeneration,
      `Evented workflow finish ${workflowId}/${runId}`,
    );
    const workflowsStore = await this.mastra.getStorage()?.getStore('workflows');
    const normalizedPrevResult = prevResult ?? ({ status } as StepResult<any, any, any, any>);

    // Check shouldPersistSnapshot option - default to true if not specified
    const finalStatus = pausesRun && status === 'success' ? 'paused' : status;
    const endHandoffKey = JSON.stringify([workflowId, runId, executionGeneration, finalStatus]);
    const shouldPersist =
      workflow?.options?.shouldPersistSnapshot?.({
        stepResults: stepResults ?? {},
        workflowStatus: finalStatus,
      }) ?? true;
    const authoritativeState =
      currentStorageVersion() === 1
        ? await workflowsStore?.loadWorkflowSnapshot({
            workflowName: workflowId,
            runId,
          })
        : undefined;
    // `EventedRun.cancel()` persists `status: 'canceled'` (without `result`) so
    // callers and concurrent declined-suspend cleanup observe the cancellation
    // immediately; the worker's `workflow.cancel` still admits the terminal
    // lifecycle/result transition once and writes `result.status = 'canceled'`.
    const isPendingCancelHeader =
      finalStatus === 'canceled' &&
      authoritativeState?.status === 'canceled' &&
      authoritativeState.executionGeneration === executionGeneration &&
      (authoritativeState.result as { status?: string } | undefined)?.status !== 'canceled';
    if (
      authoritativeState &&
      !isPendingCancelHeader &&
      ((authoritativeState.executionGeneration !== undefined &&
        authoritativeState.executionGeneration !== executionGeneration) ||
        WorkflowEventProcessor.TERMINAL_CHILD_RUN_STATUSES.has(authoritativeState.status))
    ) {
      // If a previous delivery in this process committed the terminal state but
      // failed while publishing the `workflow.end` handoff, retry that handoff
      // without re-emitting lifecycle events.
      if (
        this.#unhandedEndedRuns.has(endHandoffKey) &&
        authoritativeState.executionGeneration === executionGeneration &&
        authoritativeState.status === finalStatus
      ) {
        await this.#pubsub.publish('workflows', {
          type: 'workflow.end',
          runId,
          data: {
            ...args,
            prevResult: normalizedPrevResult,
            workflow: undefined,
            workflowStatus: finalStatus,
            deleteSnapshotAfterEnd: !shouldPersist && finalStatus !== 'paused',
          },
        });
        this.#unhandedEndedRuns.delete(endHandoffKey);
        return;
      }
      // A different generation or an already-terminal transition owns this
      // run now. Do not let a delayed step/end delivery replace that outcome
      // or publish a contradictory lifecycle terminal. The guarded update
      // below also rejects transitions that race this observation.
      this.mastra.getLogger()?.debug?.('Evented workflow finish lost durable terminal ownership', {
        workflowId,
        runId,
        requestedStatus: finalStatus,
        currentStatus: authoritativeState.status,
        currentExecutionGeneration: authoritativeState.executionGeneration,
        incomingExecutionGeneration: executionGeneration,
      });
      // When the durable terminal IS the requested outcome on this same
      // lineage — e.g. a cancellation admitted mid-claim before the adopting
      // run's own cancel event arrives — no finish event was ever published
      // for it (the row was written by a direct state update, not through
      // here). Awaiting executions subscribe to workflows-finish by
      // runId/workflowId alone, so republish the same workflow.end payload;
      // without it restart()/timeTravel() hang on a run that is already
      // durably terminal. A terminal written through this method always
      // persists its result, so a matching result means the finish event was
      // already published — republishing then would duplicate the terminal
      // sequence for a delayed or duplicated delivery.
      if (
        authoritativeState.executionGeneration === executionGeneration &&
        authoritativeState.status === finalStatus &&
        (authoritativeState.result as { status?: string } | undefined)?.status !== finalStatus
      ) {
        await this.mastra.pubsub.publish('workflows-finish', {
          type: 'workflow.end',
          runId,
          data: {
            ...args,
            prevResult: normalizedPrevResult,
            workflow: undefined,
            state: resolveCurrentState({ stepResults, state }),
          },
        });
      }
      // Upstream #28054 (PF-6640 sync): a worker can die after a nested run
      // committed its terminal but before its parent continued. A redelivered
      // child step.end then lands here; hand the committed outcome to the parent
      // again (never the child's own terminal sequence). Only on stores with
      // occurrence step guards, whose parent completion and successor start
      // guards absorb a continuation that was already delivered.
      if (
        parentWorkflow &&
        finalStatus === 'success' &&
        authoritativeState.executionGeneration === executionGeneration &&
        authoritativeState.status === finalStatus &&
        workflowsStore?.supportsWorkflowStepGuards()
      ) {
        await this.#continueParentAfterNestedEnd(
          { ...args, prevResult: normalizedPrevResult },
          resolveCurrentState({ stepResults, state }),
        );
      }
      return;
    }
    const finalState = resolveCurrentState({ stepResults, state });
    const exactFinalStateEnabled =
      currentStorageVersion() === 1 && workflowsStore?.getWorkflowTerminalizationCapabilities().recoveryVersion === 1;

    let terminalAdmission = true;
    const concurrentCas = workflowsStore?.supportsConcurrentUpdates() ?? false;

    if (shouldPersist && currentStorageVersion() === 2) {
      terminalAdmission = await this.#writeRunEnd('endWorkflow', args, runStorage, {
        status: finalStatus,
        result: normalizedPrevResult,
        activePaths: executionPath,
        activeStepsPath,
        expectedExecutionGeneration: executionGeneration,
        expectedLifecycleResumeAttempt: lifecycleResumeAttempt,
      });
    } else if (shouldPersist && workflowsStore) {
      const updated = await workflowsStore.updateWorkflowState({
        workflowName: workflowId,
        runId,
        opts: {
          status: finalStatus,
          executionGeneration,
          lifecycleResumeAttempt,
          lifecycleStepStates: args.lifecycleStepStates,
          result: normalizedPrevResult,
          ...(finalStatus === 'paused' || !exactFinalStateEnabled ? {} : { finalState }),
          activePaths: executionPath,
          activeStepsPath: activeStepsPath,
          ...(concurrentCas
            ? {
                expectedStatus: isPendingCancelHeader
                  ? (['canceled'] as const)
                  : [...Array.from(WorkflowEventProcessor.TERMINALIZABLE_RUN_STATUSES), 'paused'],
                expectedExecutionGeneration: executionGeneration,
                expectedLifecycleResumeAttempt: lifecycleResumeAttempt,
              }
            : {}),
        },
      });
      terminalAdmission =
        !concurrentCas ||
        updated !== undefined ||
        (!authoritativeState && !runExpectsPersistedRow(workflow, parentWorkflow, stepResults));
    } else if (!shouldPersist && finalStatus !== 'paused') {
      // The run reached a terminal state its workflow opted not to persist
      // (e.g. the durable agentic loop, the internal `executionWorkflow`
      // inside `agentic-loop`, or the notification dispatcher). A row may
      // still exist from an earlier phase — 'pending' at nested-run start,
      // 'suspended' before a resume, or the 'running' record every run writes
      // at start — and without the terminal update it would leak forever as a
      // stale record byte-identical to a genuinely orphaned run, polluting
      // `listActiveRuns()` / `recoverActiveRuns()` (issue #22209). Terminal
      // runs can't be resumed, so the row is dropped, but only after the
      // terminal publications succeed (upstream #27355: `deleteSnapshotAfterEnd`
      // on the workflow.end handoff, deleted in processWorkflowEnd).
      // Storage has no atomic compare-and-delete contract. This branch keeps
      // the historical opt-out cleanup behavior; concurrent ownership cannot
      // be claimed from the delete result.
      terminalAdmission = true;
    }

    if (!terminalAdmission) {
      this.mastra.getLogger()?.debug?.('Evented workflow terminal admission lost', {
        workflowId,
        runId,
        requestedStatus: finalStatus,
        executionGeneration,
      });
      return;
    }

    await afterTerminalAdmission?.();

    this.endRunSpans(args, finalStatus);
    if (finalStatus === 'paused') {
      await this.mastra.pubsub.publish(`workflow.events.v2.${runId}`, {
        type: 'watch',
        runId,
        data: {
          type: 'workflow-paused',
          payload: {},
        },
      });
    }

    await this.#pubsub.publish(`workflow.events.v2.${runId}`, {
      type: 'watch',
      runId,
      data: {
        type: 'workflow-finish',
        payload: {
          runId,
          // `workflowStatus` is the RUN's status. For a perStep pause the last
          // step result is 'success' but the workflow itself is 'paused' — the
          // stream terminal (RunOutput#normalizeTerminal adopts this status as
          // the canonical terminal) must report the pause, not the step.
          workflowStatus: finalStatus === 'paused' ? 'paused' : normalizedPrevResult.status,
          ...(finalStatus !== 'paused' && normalizedPrevResult.status === 'success'
            ? { finalWorkflowResult: normalizedPrevResult.output }
            : {}),
        },
      },
    });

    if (finalStatus !== 'paused') {
      const terminalError = (normalizedPrevResult as { error?: unknown }).error;
      if (finalStatus === 'canceled') {
        await publishWorkflowLifecycleEvent({
          pubsub: this.mastra.pubsub,
          workflowId,
          runId,
          executionGeneration,
          event: { type: 'workflow.canceled', resumeAttempt: lifecycleResumeAttempt },
        });
      } else if (finalStatus === 'failed') {
        await publishWorkflowLifecycleEvent({
          pubsub: this.mastra.pubsub,
          workflowId,
          runId,
          executionGeneration,
          event: { type: 'workflow.failed', resumeAttempt: lifecycleResumeAttempt, error: terminalError },
        });
      }
      await publishWorkflowLifecycleEvent({
        pubsub: this.mastra.pubsub,
        workflowId,
        runId,
        executionGeneration,
        event: {
          type: 'workflow.finished',
          resumeAttempt: lifecycleResumeAttempt,
          status: finalStatus,
          result: finalStatus === 'success' ? (normalizedPrevResult as { output?: unknown }).output : undefined,
          error: terminalError,
        },
      });
    }

    try {
      await this.#pubsub.publish('workflows', {
        type: 'workflow.end',
        runId,
        data: {
          ...args,
          prevResult: normalizedPrevResult,
          workflow: undefined,
          // The run status this end stored; the run's caller reports it as is.
          workflowStatus: finalStatus,
          deleteSnapshotAfterEnd: !shouldPersist && finalStatus !== 'paused',
        },
      });
      this.#unhandedEndedRuns.delete(endHandoffKey);
    } catch (error) {
      if (currentStorageVersion() === 1) {
        if (this.#unhandedEndedRuns.size >= WorkflowEventProcessor.MAX_IN_PROCESS_FAILURE_TRACKERS) {
          const oldest = this.#unhandedEndedRuns.values().next().value;
          if (oldest !== undefined) this.#unhandedEndedRuns.delete(oldest);
        }
        this.#unhandedEndedRuns.add(endHandoffKey);
      }
      throw error;
    }
  }

  /**
   * Hand a finished nested run's result to its parent: the parent loop decides
   * its next iteration, any other parent step receives `workflow.step.end`.
   */
  async #continueParentAfterNestedEnd(args: ProcessorArgs, finalState: Record<string, any>) {
    return this.#handNestedSuccessToParent({
      ...args,
      parentWorkflow: args.parentWorkflow!,
      nestedRunId: args.runId,
      state: finalState,
    });
  }

  /**
   * Stores a run's end only while the run has not ended, so a late or second end can't replace
   * the first one. Returns true when the end is to be published: it was stored, the run is not
   * stored (as before), or the run already ended the same way at the same path, which is this end
   * handled again after its worker stopped before publishing it. Returns false, after logging, for
   * any other refusal: the run ended another way, or it was reopened (time travel writes `running`
   * on an ended run) between the write and the read, and an old end must not replace it.
   */
  async #writeRunEnd(
    handler: 'endWorkflow' | 'processWorkflowFail',
    {
      workflowId,
      runId,
      executionPath,
      eventId,
    }: Pick<ProcessorArgs, 'workflowId' | 'runId' | 'executionPath' | 'eventId'>,
    runStorage: RunStorage,
    end: UpdateWorkflowStateOptions & { status: WorkflowRunStatus },
  ): Promise<boolean> {
    // A canceled run is stored as canceled before its end is written.
    const expectedStatus =
      end.status === 'canceled' ? [...UNENDED_RUN_STATUSES, 'canceled' as const] : UNENDED_RUN_STATUSES;
    if (await runStorage.updateHeader({ ...end, expectedStatus })) return true;

    const stored = await runStorage.loadHeader();
    if (!stored) return true;
    if (end.expectedExecutionGeneration !== undefined && stored.executionGeneration !== end.expectedExecutionGeneration)
      return false;
    if (
      end.expectedLifecycleResumeAttempt !== undefined &&
      (stored.lifecycleResumeAttempt ?? 0) !== end.expectedLifecycleResumeAttempt
    )
      return false;
    if (hasRunEnded(stored) && stored.status === end.status && samePath(stored.activePaths, executionPath)) return true;

    this.mastra.getLogger()?.warn('Dropping a workflow end: the run already ended or was reopened', {
      handler,
      workflowId,
      runId,
      eventId,
      executionPath,
      status: end.status,
      storedStatus: stored.status,
      storedActivePaths: stored.activePaths,
    });
    return false;
  }

  /**
   * Publishes `event` to `workflows-finish`, unless `toTopic` is false. A `terminal` event is reported to
   * `onWorkflowTerminal` first; when that callback is configured, a failure of either step throws
   * {@link WorkflowTerminalDeliveryError}.
   */
  private async publishFinishEvent(event: Pick<Event, 'type' | 'runId' | 'data'>, terminal = false, toTopic = true) {
    if (!terminal || !this.onWorkflowTerminal) {
      return toTopic ? this.#publishToFinishTopic(event) : undefined;
    }
    try {
      await this.onWorkflowTerminal(event);
    } catch (cause) {
      throw new WorkflowTerminalDeliveryError('Workflow terminal callback failed', { cause });
    }
    if (!toTopic) return;
    try {
      await this.#publishToFinishTopic(event);
    } catch (cause) {
      // Keeps the publish error's message for callers that await the handler directly, such as tests or subclasses.
      throw new WorkflowTerminalDeliveryError(
        `Workflow finish publication failed: ${getErrorFromUnknown(cause).message}`,
        { cause },
      );
    }
  }

  /**
   * Whether a run of `workflow` publishes its outcome to `workflows-finish`: a nested run of a workflow that sets
   * `publishNestedFinish: false` doesn't. A workflow this worker can't resolve publishes.
   */
  #publishesFinish(workflow: Workflow | undefined, parentWorkflow: ParentWorkflow | undefined): boolean {
    return !parentWorkflow || workflow?.options?.publishNestedFinish !== false;
  }

  /**
   * Runs the cleanup that follows a terminal outcome `publishFinishEvent` already delivered. When `delivered` and
   * `onWorkflowTerminal` is set, a failure throws {@link WorkflowTerminalDeliveryError}: the callback and
   * `workflows-finish` already saw the outcome, so spending the delivery budget would end in a contradicting
   * `workflow.fail`. These retries are uncapped, so a deterministic cleanup bug would retry indefinitely. That is
   * accepted because the realistic failures here are transient broker publishes, and a lost fence is bounded: the
   * next delivery fails the fence check before the callback and spends the budget.
   */
  async #afterTerminalDelivery(delivered: boolean, cleanup: () => Promise<void>) {
    if (!delivered || !this.onWorkflowTerminal) {
      return cleanup();
    }
    try {
      await cleanup();
    } catch (cause) {
      if (cause instanceof WorkflowTerminalDeliveryError) throw cause;
      // Keeps the cleanup error's message for callers that await the handler directly, such as tests or subclasses.
      throw new WorkflowTerminalDeliveryError(
        `Workflow terminal cleanup failed: ${getErrorFromUnknown(cause).message}`,
        { cause },
      );
    }
  }

  /**
   * Publishes `event` to `workflows-finish`, waiting out a full publisher queue. A result too large to ever fit is
   * replaced by a compact `workflow.publish-failed` notification.
   */
  async #publishToFinishTopic(event: Pick<Event, 'type' | 'runId' | 'data'>) {
    for (;;) {
      try {
        await this.#pubsub.publish('workflows-finish', event);
        return;
      } catch (error) {
        if (!(error instanceof PublisherQueueLimitError)) {
          throw error;
        }
        if (error.waitForCapacity) {
          await error.waitForCapacity();
          continue;
        }
        // Only permanently oversized results need a compact notification. If
        // the broker stays stalled, even this notification cannot be delivered.
        const notification = {
          type: 'workflow.publish-failed',
          runId: event.runId,
          data: {
            message: error.message,
            executionGeneration: event.data.executionGeneration,
            lifecycleResumeAttempt: event.data.lifecycleResumeAttempt,
            workflowId: event.data.workflowId,
            runId: event.runId,
            requestContext: event.data.requestContext,
            finishPendingCleanup: event.data.finishPendingCleanup,
          },
        };
        for (;;) {
          try {
            await this.#pubsub.publish('workflows-finish', notification);
            return;
          } catch (notificationError) {
            if (!(notificationError instanceof PublisherQueueLimitError) || !notificationError.waitForCapacity) {
              throw notificationError;
            }
            await notificationError.waitForCapacity();
          }
        }
      }
    }
  }

  /** Throws unless this execution still owns `runId`; returns the fence the run's writes should carry. */
  private async assertCurrentRunFence(runId: string): Promise<RunFence | undefined> {
    const fence = await this.currentRunFence(runId);
    const store = await this.mastra.getStorage()?.getStore('workflows');
    if (fence && store && !matchesRunFence(await store.getRunOwnership({ runId: fence.runId }), fence)) {
      throw new RunFenceConflictError(fence, 'finalize workflow');
    }
    return fence;
  }

  /** The claim this execution holds on `runId`, if the store fences runs at all. */
  private async currentRunFence(runId: string): Promise<RunFence | undefined> {
    const store = await this.mastra.getStorage()?.getStore('workflows');
    return store ? resolveRunFence(store, undefined, runId) : undefined;
  }

  protected async processWorkflowEnd(args: ProcessorArgs & { deleteSnapshotAfterEnd?: boolean }) {
    const internalWorkflow = this.mastra.__hasInternalWorkflow(args.workflowId, args.runId)
      ? this.mastra.__getInternalWorkflow(args.workflowId, args.runId)
      : undefined;
    // Keep cleanup intent local to this serialized handoff, not downstream notifications.
    const { deleteSnapshotAfterEnd, ...finishArgs } = args;
    const {
      resumeSteps,
      prevResult,
      resumeData,
      parentWorkflow,
      activeStepsPath,
      requestContext,
      actor,
      runId,
      timeTravel,
      perStep,
      stepResults,
      state,
      workflowId,
    } = args;
    const paused = endedPaused(args);
    // Check ownership before pruning: a redelivered `workflow.end` that lost the run to a newer
    // execution must not rewrite that execution's checkpoint.
    const fence = await this.assertCurrentRunFence(runId);

    // workflow.end durably carries the full result, so the snapshot no longer
    // needs to retain the terminal step's unpruned continuation input.
    if (deleteSnapshotAfterEnd !== true && !paused) {
      let workflow: Workflow | undefined = args.workflow;
      if (!workflow) {
        try {
          workflow = this.#resolveLiveWorkflow(args) ?? undefined;
        } catch {
          workflow = this.#tryResolveWorkflow(workflowId);
        }
      }
      const pruned = await this.pruneAndRepersistSnapshot({
        workflow,
        workflowId,
        runId,
        expectedExecutionGeneration: args.executionGeneration,
        // Nested completion still has to transfer ownership to its parent loop.
        terminalHandoff: !parentWorkflow,
        finished: true,
        fence,
      });
      if (!pruned) return;
    }

    // Extract final state from stepResults or args
    const finalState = resolveCurrentState({ stepResults, state });

    this.endRunSpans(args, paused ? 'paused' : (args.prevResult?.status ?? 'pending'));

    // Clean up abort controller and parent-child tracking
    this.cleanupRun(runId);

    // A per-step run publishes `workflow.end` while merely paused — it will
    // keep writing to its watch topic when the next step executes, so only
    // truly terminal runs get their topic cleared.
    if (!paused) {
      this.scheduleRunTopicCleanup(
        workflowId,
        runId,
        requireWorkflowExecutionGeneration(args.executionGeneration, 'Evented cleanup'),
      );
    }

    let loopFailure: RunFailure | undefined;
    if (parentWorkflow) {
      // The prune above awaited storage and the user hook; an execution that lost the run during
      // it had its checkpoint rejected by the store's fence, but nothing fences this publish.
      // Re-check, so a superseded execution can't continue the parent with its stale result: the
      // new owner's own end hands off.
      await this.assertCurrentRunFence(runId);
      await this.#handNestedSuccessToParent({
        parentWorkflow,
        nestedRunId: runId,
        prevResult,
        state: finalState,
        resumeSteps,
        resumeData,
        activeStepsPath,
        requestContext,
        actor,
        timeTravel,
        perStep,
      }).catch(error => {
        // The child succeeded: finish it below, then let handle() fail the loop's run.
        if (!(error instanceof RunFailure)) throw error;
        loopFailure = error;
      });
    }

    const publishesFinish = this.#publishesFinish(args.workflow, parentWorkflow);
    try {
      await this.publishFinishEvent(
        {
          type: 'workflow.end',
          runId,
          data: {
            ...finishArgs,
            workflow: undefined,
            state: finalState,
            finishPendingCleanup: deleteSnapshotAfterEnd === true && !loopFailure,
          },
        },
        !paused,
        publishesFinish,
      );

      await this.#afterTerminalDelivery(!paused, async () => {
        await this.assertCurrentRunFence(runId);
        // A loop failure still to report keeps the snapshot, accepting that a declined one can outlive the run.
        if (deleteSnapshotAfterEnd === true && !loopFailure) {
          // Declined terminal snapshots must not outlive completed runs (#22209),
          // but remain recoverable until parent/loop and finish publications succeed.
          try {
            if (currentStorageVersion() === 2) await this.#runStorage(workflowId, runId).delete();
            else
              await this.deleteDeclinedSnapshotIfCurrent(
                await this.mastra.getStorage()?.getStore('workflows'),
                workflowId,
                runId,
                requireWorkflowExecutionGeneration(args.executionGeneration, 'Evented cleanup'),
              );
          } catch (e) {
            if (isRunFenceConflictError(e)) throw e;
            this.mastra.getLogger()?.warn('Failed to clean up workflow snapshot', { workflowId, runId, error: e });
          }
          await this.publishFinishEvent(
            {
              type: 'workflow.finish-cleanup-complete',
              runId,
              data: {
                workflowId,
                requestContext,
                executionGeneration: args.executionGeneration,
                lifecycleResumeAttempt: args.lifecycleResumeAttempt,
              },
            },
            false,
            publishesFinish,
          );
        }

        await this.assertCurrentRunFence(runId);
        // A successor may have replaced the registration while finish was published.
        if (
          internalWorkflow &&
          this.mastra.__hasInternalWorkflow(args.workflowId, runId) &&
          this.mastra.__getInternalWorkflow(args.workflowId, runId) === internalWorkflow
        ) {
          if (args.internalWorkflowRegistrationGeneration !== undefined)
            this.mastra.__unregisterInternalWorkflow(
              args.workflowId,
              runId,
              args.internalWorkflowRegistrationGeneration,
            );
        }
      });
    } catch (error) {
      // Report the loop failure even if finishing the child failed: a redelivery of this
      // workflow.end would evaluate the loop condition again.
      throw loopFailure ?? error;
    }
    if (loopFailure) throw loopFailure;
  }

  /** Hands a nested run's successful result to the parent step that runs it. */
  async #handNestedSuccessToParent({
    parentWorkflow,
    nestedRunId,
    prevResult,
    state,
    resumeSteps,
    resumeData,
    activeStepsPath,
    requestContext,
    actor,
    timeTravel,
    perStep,
    outputOptions,
  }: Pick<
    ProcessorArgs,
    | 'prevResult'
    | 'resumeSteps'
    | 'resumeData'
    | 'activeStepsPath'
    | 'requestContext'
    | 'actor'
    | 'timeTravel'
    | 'perStep'
    | 'outputOptions'
  > & {
    parentWorkflow: ParentWorkflow;
    nestedRunId: string;
    state: Record<string, any>;
  }) {
    // get the step from the parent workflow and process it if it's a loop.
    // The descriptor carries no step graph: a serializing pubsub (Redis
    // Streams etc.) would strip the loop `condition` function from any copy
    // (#23111), so resolve the live loop-owning workflow from the registry.
    // When grandparent descent misses (either mode — see #resolveLiveWorkflow),
    // degrade to a public-registry lookup by the loop owner's id: the same
    // resolution the 2-level case (no grandparent) already uses. If both miss,
    // the parent's next event fails dispatch on the same lookup anyway.
    const liveParentWorkflow = this.#resolveLiveParentWorkflow(parentWorkflow);
    const step = liveParentWorkflow?.stepGraph?.[parentWorkflow.executionPath[0]!];
    if (liveParentWorkflow && step?.type === 'loop') {
      const parentStorage = this.#runStorage(parentWorkflow.workflowId, parentWorkflow.runId);
      // This runs the parent's loop here instead of through the parent's dispatch, so it has to
      // drop a child end (a late or repeated one) that reaches a parent that already ended, before
      // the loop condition runs again.
      const parentHeader = await parentStorage.loadHeader();
      if (hasRunEnded(parentHeader)) {
        this.mastra.getLogger()?.warn('Dropping a nested loop iteration end: the parent run already ended', {
          ...parentWorkflowLifecycleExecution(parentWorkflow),
          workflowId: parentWorkflow.workflowId,
          runId: parentWorkflow.runId,
          nestedRunId,
          executionPath: parentWorkflow.executionPath,
          storedStatus: parentHeader.status,
        });
        return;
      }
      // The nested run's final state replaces the parent's: the parent's
      // `__state` predates this iteration and would win over `state`.
      // (On storage v2 the descriptor doesn't carry the parent's step results.)
      const parentSteps = parentWorkflow.stepResults ?? (await parentStorage.loadFull())?.context;
      const loopStepResults: Record<string, any> = { ...parentSteps, __state: state };
      // pick workflow information from parentWorkflow as the workflow end being processed here is actually a step in the parentWorkflow
      await this.#processLoop(
        {
          workflow: liveParentWorkflow,
          ...parentWorkflowLifecycleExecution(parentWorkflow),
          workflowId: parentWorkflow.workflowId,
          prevResult,
          runId: parentWorkflow.runId,
          executionPath: parentWorkflow.executionPath,
          stepResults: loopStepResults,
          state,
          activeStepsPath: parentWorkflow.activeStepsPath,
          resumeSteps: parentWorkflow.resumeSteps,
          resumeData: parentWorkflow.resumeData,
          parentWorkflow: parentWorkflow.parentWorkflow,
          requestContext,
          actor,
          guardedOnlySnapshotId: parentWorkflow.guardedOnlySnapshotId,
          retryCount: 0,
        },
        step,
        prevResult,
        // The child completes the loop leaf under the occurrence stored for it, which a restart or a
        // resume re-drives as well; otherwise the leaf stays 'running' and the next iteration is stale.
        // On storage v2 the descriptor carries the occurrence the child ran for, while the loaded
        // results hold the stored one, which a later iteration may have replaced.
        parentWorkflow.startedBy ?? loopStepResults[getEntryId(step.step)]?.metadata?.startedBy,
      );
      return;
    }
    await this.#pubsub.publish('workflows', {
      type: 'workflow.step.end',
      runId: parentWorkflow.runId, // Use parent's runId for event routing
      data: {
        ...parentWorkflowLifecycleExecution(parentWorkflow),
        workflowId: parentWorkflow.workflowId,
        runId: parentWorkflow.runId,
        executionPath: parentWorkflow.executionPath,
        resumeSteps,
        stepResults: parentWorkflow.stepResults,
        prevResult,
        resumeData,
        activeStepsPath,
        parentWorkflow: parentWorkflow.parentWorkflow,
        parentContext: parentWorkflow,
        requestContext,
        actor,
        timeTravel,
        perStep,
        state,
        ...(outputOptions ? { outputOptions } : {}),
        guardedOnlySnapshotId: parentWorkflow.guardedOnlySnapshotId,
        nestedRunId, // Pass nested workflow's runId for step retrieval
      },
    });
  }

  protected async processWorkflowSuspend(args: ProcessorArgs) {
    this.endRunSpans(args, 'suspended');
    const {
      workflow,
      executionPath,
      resumeSteps,
      prevResult,
      resumeData,
      parentWorkflow,
      activeStepsPath,
      runId,
      requestContext,
      actor,
      timeTravel,
      restart,
      stepResults,
      state,
      outputOptions,
      guardedOnlySnapshotId,
    } = args;

    // Extract final state from stepResults or args
    const finalState = resolveCurrentState({ stepResults, state });

    // Decide before the suspension is announced: a caller that hears of it can resume the run at
    // once and set it running again. A stored suspension sets the run suspended before this event
    // is published, so a row still running here, stored only for the guards, holds no suspension
    // stored since the run last started. A run that was itself restarted, resumed or time-travelled
    // may hold one stored before that, under a header its caller set running, so it keeps its row.
    // A nested run started fresh after its parent resumed carries the parent's resume, whose target
    // is not one of its own steps; on a store with step guards its row exists only for the guards.
    // Only the record this execution stored is deleted, identified by the id its events carry.
    const runStorage = this.#runStorage(args.workflowId, runId);
    let cleanupSnapshotId: string | undefined;
    if (guardedOnlySnapshotId !== undefined && !restart) {
      try {
        const inheritedResume =
          !!parentWorkflow &&
          !timeTravel &&
          !!resumeSteps?.length &&
          !workflow?.stepGraph.some(entry => getStepIds(entry).includes(resumeSteps[0]!));
        const cleansUp =
          (!timeTravel && !resumeSteps?.length) ||
          (inheritedResume && this.#guardsSteps(await this.mastra.getStorage()?.getStore('workflows')));
        const header = cleansUp ? await runStorage.loadHeader() : undefined;
        // Never delete a resumable snapshot.
        if (
          header?.guardedOnlySnapshot === true &&
          header.status === 'running' &&
          header.guardedOnlySnapshotId === guardedOnlySnapshotId
        ) {
          cleanupSnapshotId = guardedOnlySnapshotId;
        }
      } catch (error) {
        this.mastra
          .getLogger()
          ?.warn('Failed to read workflow snapshot for cleanup', { workflowId: args.workflowId, runId, error });
      }
    }

    // TODO: if there are still active paths don't end the workflow yet
    // handle nested workflow
    if (parentWorkflow) {
      // When propagating a suspend up to the parent, the parent stores this result under
      // the nested-workflow step's id, so the path we hand up must be the path *within
      // this workflow* to the suspended step (the parent / `execute()` re-prepends the
      // step id). Prepend the id of the step that suspended here, unless the path already
      // starts with it (the deepest level — the step that called `suspend()` directly —
      // already includes its own id via the executor's `path: [step.id]`).
      const existingPath: string[] = prevResult.suspendPayload?.__workflow_meta?.path ?? [];
      const suspendedStepId = workflow && executionPath ? (getStepId(workflow, executionPath) ?? undefined) : undefined;
      const propagatedPath =
        suspendedStepId && existingPath[0] !== suspendedStepId ? [suspendedStepId, ...existingPath] : existingPath;

      const nestedResumeLabels = prevResult.suspendPayload?.__workflow_meta?.resumeLabels ?? {};
      let resumeLabels;
      try {
        resumeLabels = mergeEventedResumeLabels(undefined, nestedResumeLabels, target => ({
          stepId: parentWorkflow.stepId,
          ...(target.foreachIndex !== undefined ? { foreachIndex: target.foreachIndex } : {}),
        }));
      } catch (error) {
        return this.errorWorkflow(args, getErrorFromUnknown(error));
      }

      const nestedMeta = prevResult.suspendPayload?.__workflow_meta ?? {};
      const { foreachOutput: nestedForeachOutput, ...nestedMetaWithoutForeachOutput } = nestedMeta;
      const propagatedForeachOutput = stripEventedForeachStreamStateForPropagation(nestedForeachOutput);

      await this.#pubsub.publish('workflows', {
        type: 'workflow.step.end',
        runId: parentWorkflow.runId, // Use parent's runId for event routing
        data: {
          workflowId: parentWorkflow.workflowId,
          runId: parentWorkflow.runId,
          ...parentWorkflowLifecycleExecution(parentWorkflow),
          executionPath: parentWorkflow.executionPath,
          resumeSteps,
          stepResults: parentWorkflow.stepResults,
          prevResult: {
            ...prevResult,
            suspendPayload: {
              ...prevResult.suspendPayload,
              __workflow_meta: {
                // keep resumeLabels / foreachIndex etc. — only the runId and path change as we propagate up
                ...nestedMetaWithoutForeachOutput,
                ...(propagatedForeachOutput ? { foreachOutput: propagatedForeachOutput } : {}),
                resumeLabels: Object.keys(resumeLabels).length > 0 ? resumeLabels : undefined,
                runId: runId,
                path: propagatedPath,
              },
            },
          },
          timeTravel,
          restart,
          resumeData,
          activeStepsPath,
          requestContext,
          actor,
          parentWorkflow: parentWorkflow.parentWorkflow,
          parentContext: parentWorkflow,
          state: finalState,
          outputOptions,
          guardedOnlySnapshotId: parentWorkflow.guardedOnlySnapshotId,
          nestedRunId: runId, // Pass nested workflow's runId for step retrieval
        },
      });
    }

    const suspendedStepId = workflow && executionPath ? (getStepId(workflow, executionPath) ?? undefined) : undefined;
    const suspendedStepIds = args.suspendedStepIds ?? (suspendedStepId ? [suspendedStepId] : []);
    await publishWorkflowLifecycleEvent({
      pubsub: this.mastra.pubsub,
      workflowId: args.workflowId,
      runId,
      executionGeneration: requireWorkflowExecutionGeneration(
        args.executionGeneration,
        `Evented workflow suspend ${args.workflowId}/${runId}`,
      ),
      event: {
        type: 'workflow.suspended',
        resumeAttempt: args.lifecycleResumeAttempt ?? 0,
        suspendedStepIds,
      },
    });

    // The run's suspension is saved by now: every path that publishes workflow.suspend for a
    // top-level run writes its suspended header first. A failure here must not redeliver this
    // event, which would announce the saved suspension again.
    const onSuspendPersisted = parentWorkflow ? undefined : workflow?.options?.onSuspendPersisted;
    if (onSuspendPersisted) {
      try {
        await onSuspendPersisted({
          runId,
          pubsub: this.stepExecutor.getStepPubsub(),
          requestContext: new RequestContext(Object.entries(requestContext ?? {})),
          result: prevResult,
          mastra: this.mastra,
        });
      } catch (error) {
        this.mastra.getLogger()?.error('onSuspendPersisted failed', { workflowId: args.workflowId, runId, error });
      }
    }

    await this.publishFinishEvent(
      {
        type: 'workflow.suspend',
        runId,
        data: { ...args, workflow: undefined, state: finalState },
      },
      false,
      this.#publishesFinish(workflow, parentWorkflow),
    );

    // Retain recovery records until suspend propagation succeeds. Once it is published, a cancel can
    // replace the record with a canceled one, and a newer execution can store the run id again; both
    // are kept. The delete goes through only while the stored run is still running and still carries
    // the id this execution gave its guarded-only record; a store that can't check that atomically
    // keeps it, as does a record stored without an id.
    if (cleanupSnapshotId !== undefined) {
      try {
        await runStorage.delete({ expectedStatus: 'running', expectedGuardedOnlySnapshotId: cleanupSnapshotId });
      } catch (error) {
        this.mastra
          .getLogger()
          ?.warn('Failed to clean up workflow snapshot', { workflowId: args.workflowId, runId, error });
      }
    }

    // Suspension is non-terminal. Keep run-scoped ownership registered so
    // workflow events remain local to this Mastra instance until a resumed run
    // reaches success or failure (cross-process workflow ownership, PF-1723).
  }

  protected async processWorkflowFail(args: ProcessorArgs) {
    this.endRunSpans(args, 'failed');
    const {
      workflowId,
      runId,
      resumeSteps,
      prevResult,
      resumeData,
      parentWorkflow,
      activeStepsPath,
      requestContext,
      actor,
      timeTravel,
      restart,
      stepResults,
      state,
      outputOptions,
      workflow,
      executionPath,
    } = args;

    // Extract final state from stepResults or args
    const finalState = resolveCurrentState({ stepResults, state });

    const workflowsStore = await this.mastra.getStorage()?.getStore('workflows');
    const exactFinalStateEnabled =
      currentStorageVersion() === 1 && workflowsStore?.getWorkflowTerminalizationCapabilities().recoveryVersion === 1;
    const executionGeneration = requireWorkflowExecutionGeneration(
      args.executionGeneration,
      `Evented workflow failure ${workflowId}/${runId}`,
    );

    const runStorage = this.#runStorage(workflowId, runId);

    // Check shouldPersistSnapshot option - default to true if not specified
    const shouldPersist =
      workflow?.options?.shouldPersistSnapshot?.({
        stepResults: stepResults ?? {},
        workflowStatus: 'failed',
      }) ?? true;

    let terminalAdmission = true;
    const concurrentCas = workflowsStore?.supportsConcurrentUpdates() ?? false;
    // Upstream #26418: when another execution took over the run it drives the run from the
    // stored snapshot; this execution neither marks it failed, deletes it, nor publishes a
    // terminal result (fail closed on terminal admission).
    const ownershipLost = workflow?.options?.isOwnershipLostError?.((prevResult as any)?.error);
    if (ownershipLost) {
      terminalAdmission = false;
    } else if (shouldPersist && currentStorageVersion() === 2) {
      terminalAdmission = await this.#writeRunEnd('processWorkflowFail', args, runStorage, {
        status: 'failed',
        error: (prevResult as any).error,
        activePaths: executionPath,
        activeStepsPath,
        expectedExecutionGeneration: executionGeneration,
        expectedLifecycleResumeAttempt: args.lifecycleResumeAttempt ?? 0,
      });
      if (terminalAdmission)
        await this.pruneAndRepersistSnapshot({
          workflow,
          workflowId,
          runId,
          finished: true,
          fence: await this.currentRunFence(runId),
        });
    } else if (shouldPersist && workflowsStore) {
      const updated = await workflowsStore.updateWorkflowState({
        workflowName: workflowId,
        runId,
        opts: {
          status: 'failed',
          error: (prevResult as any).error,
          ...(exactFinalStateEnabled ? { finalState } : {}),
          activePaths: executionPath,
          activeStepsPath: activeStepsPath,
          ...(concurrentCas
            ? {
                expectedStatus: [...Array.from(WorkflowEventProcessor.TERMINALIZABLE_RUN_STATUSES), 'paused'],
                expectedExecutionGeneration: executionGeneration,
                expectedLifecycleResumeAttempt: args.lifecycleResumeAttempt ?? 0,
              }
            : {}),
        },
      });
      terminalAdmission = !concurrentCas || updated !== undefined;
    } else if (!shouldPersist) {
      // Mirrors endWorkflow: a run whose workflow opted out of persisting the
      // terminal 'failed' status would otherwise leak its earlier-phase
      // ('running'/'pending'/'suspended') snapshot row forever (issue #22209).
      // The row is deleted after every terminal publication (upstream #27355).
      // There is no atomic compare-and-delete contract. Preserve this legacy
      // opt-out cleanup branch without claiming concurrent ownership.
      terminalAdmission = true;
    }

    if (!terminalAdmission && !ownershipLost) {
      this.mastra.getLogger()?.debug?.('Evented workflow failure lost durable terminal admission', {
        workflowId,
        runId,
        executionGeneration,
      });
      return;
    }

    // An execution that lost the run (upstream #26418) still ends its own segment: it tells a
    // parent and its local caller (whose finish callback ignores another execution's result,
    // see EventedExecutionEngine) that it stopped, but it writes nothing, publishes no lifecycle
    // transition for the lineage now owned elsewhere, and leaves the run's local state and
    // topics to the owner. Without this the lost caller's start() never settles.
    if (!ownershipLost) {
      // Terminal ownership is admitted before cleanup or publication.
      this.cleanupRun(runId);

      // 'failed' is terminal: the run stops writing to its watch topic. Arm
      // cleanup only after the terminal snapshot update (or nested-row delete)
      // completes, so a short test delay or slow store can't make the timer read
      // the previous active status and incorrectly skip deletion.
      this.scheduleRunTopicCleanup(workflowId, runId, executionGeneration);
    }

    // handle nested workflow
    if (parentWorkflow) {
      await this.#pubsub.publish('workflows', {
        type: 'workflow.step.end',
        runId: parentWorkflow.runId, // Use parent's runId for event routing
        data: {
          workflowId: parentWorkflow.workflowId,
          runId: parentWorkflow.runId,
          ...parentWorkflowLifecycleExecution(parentWorkflow),
          executionPath: parentWorkflow.executionPath,
          resumeSteps,
          stepResults: parentWorkflow.stepResults,
          prevResult,
          timeTravel,
          restart,
          resumeData,
          activeStepsPath,
          requestContext,
          actor,
          parentWorkflow: parentWorkflow.parentWorkflow,
          parentContext: parentWorkflow,
          state: finalState,
          outputOptions,
          guardedOnlySnapshotId: parentWorkflow.guardedOnlySnapshotId,
          nestedRunId: runId, // Pass nested workflow's runId for step retrieval
        },
      });
    }

    const workflowError = (prevResult as { error?: unknown }).error;
    const publishesFinish = this.#publishesFinish(workflow, parentWorkflow);
    const failFinishEvent: Pick<Event, 'type' | 'runId' | 'data'> = {
      type: 'workflow.fail',
      runId,
      data: {
        ...args,
        workflow: undefined,
        state: finalState,
        finishPendingCleanup: !ownershipLost && !shouldPersist,
      },
    };
    const reportTerminal = !ownershipLost && !!this.onWorkflowTerminal;
    if (reportTerminal) {
      try {
        await this.onWorkflowTerminal!(failFinishEvent);
      } catch (cause) {
        throw new WorkflowTerminalDeliveryError('Workflow terminal callback failed', { cause });
      }
    }

    const publishFailureOutcome = async () => {
      if (!ownershipLost) {
        await publishWorkflowLifecycleEvent({
          pubsub: this.mastra.pubsub,
          workflowId,
          runId,
          executionGeneration,
          event: { type: 'workflow.failed', resumeAttempt: args.lifecycleResumeAttempt ?? 0, error: workflowError },
        });
        await publishWorkflowLifecycleEvent({
          pubsub: this.mastra.pubsub,
          workflowId,
          runId,
          executionGeneration,
          event: {
            type: 'workflow.finished',
            resumeAttempt: args.lifecycleResumeAttempt ?? 0,
            status: 'failed',
            error: workflowError,
          },
        });
      }

      // Report the failure on the run's watch topic like the default engine does, so
      // stream consumers (and RunOutput's workflow-finish status) see the failed step.
      // A terminal recovery replay can fail a run from its recovery envelope with a
      // workflow descriptor that carries no step graph (fork terminal recovery);
      // there is no step to report on the watch topic then.
      const failedStepId = workflow?.stepGraph ? getStepId(workflow, executionPath ?? []) : null;
      if (
        !ownershipLost &&
        failedStepId &&
        prevResult?.status === 'failed' &&
        workflow?.options?.emitStepEvents !== false
      ) {
        await this.mastra.pubsub.publish(`workflow.events.v2.${runId}`, {
          type: 'watch',
          runId,
          data: {
            type: 'workflow-step-result',
            payload: { id: failedStepId, ...prevResult },
          },
        });
      }

      if (publishesFinish) {
        await this.#publishToFinishTopic(failFinishEvent);
      }
    };

    if (reportTerminal) {
      try {
        await publishFailureOutcome();
      } catch (cause) {
        throw new WorkflowTerminalDeliveryError(
          `Workflow finish publication failed: ${getErrorFromUnknown(cause).message}`,
          { cause },
        );
      }
    } else {
      await publishFailureOutcome();
    }

    await this.#afterTerminalDelivery(!ownershipLost, async () => {
      if (!ownershipLost && !shouldPersist) {
        // As with successful runs, cleanup must wait for every terminal publication.
        try {
          if (currentStorageVersion() === 2) await runStorage.delete();
          else await this.deleteDeclinedSnapshotIfCurrent(workflowsStore, workflowId, runId, executionGeneration);
        } catch (e) {
          this.mastra.getLogger()?.warn('Failed to clean up workflow snapshot', { workflowId, runId, error: e });
        }
        await this.publishFinishEvent(
          {
            type: 'workflow.finish-cleanup-complete',
            runId,
            data: {
              workflowId,
              requestContext,
              executionGeneration: args.executionGeneration,
              lifecycleResumeAttempt: args.lifecycleResumeAttempt,
            },
          },
          false,
          publishesFinish,
        );
      }

      // Clean up run-scoped internal workflow registrations (e.g. execution-workflow)
      // now that all events for this run have been processed.
      if (this.mastra.__hasInternalWorkflow(args.workflowId, runId)) {
        if (args.internalWorkflowRegistrationGeneration !== undefined)
          this.mastra.__unregisterInternalWorkflow(args.workflowId, runId, args.internalWorkflowRegistrationGeneration);
      }
    });
  }

  /**
   * Handles a `workflow.step.run` event: routes control entries (parallel,
   * conditional, foreach, sleep) to their dispatchers, ends the run past its
   * last entry, and runs a leaf step unless the stored run shows that
   * occurrence already finished.
   */
  protected async processWorkflowStepRun(args: ProcessorArgs, control: ControlAtDispatch = {}) {
    const {
      workflow,
      workflowId,
      runId,
      executionPath,
      stepResults,
      activeStepsPath,
      resumeSteps,
      timeTravel,
      restart,
      prevResult,
      resumeData,
      resumeLabel,
      replayedByRestart,
      parentWorkflow,
      requestContext,
      actor,
      perStep,
      state,
      outputOptions,
      guardedOnlySnapshotId,
      forEachIndex,
      executionGeneration: suppliedExecutionGeneration,
      lifecycleResumeAttempt = 0,
      lifecycleStepStates = {},
    } = args;
    const executionGeneration = requireWorkflowExecutionGeneration(
      suppliedExecutionGeneration,
      `Evented workflow step ${workflowId}/${runId}`,
    );
    const lifecycleExecution = { executionGeneration, lifecycleResumeAttempt, lifecycleStepStates };
    const workflowsStore = await this.mastra?.getStorage()?.getStore('workflows');
    // Get current state from stepResults.__state or from passed state
    const currentState = resolveCurrentState({ stepResults, state });
    const stepGraph: StepFlowEntry[] = workflow.stepGraph;

    if (!executionPath?.length) {
      return this.errorWorkflow(
        {
          ...lifecycleExecution,
          workflowId,
          runId,
          executionPath,
          stepResults,
          activeStepsPath,
          resumeSteps,
          prevResult,
          resumeData,
          resumeLabel,
          parentWorkflow,
          requestContext,
          actor,
        },
        new MastraError({
          id: 'MASTRA_WORKFLOW',
          text: `Execution path is empty: ${JSON.stringify(executionPath)}`,
          domain: ErrorDomain.MASTRA_WORKFLOW,
          category: ErrorCategory.SYSTEM,
        }),
      );
    }

    const rawStep: StepFlowEntry | undefined = stepGraph[executionPath[0]!];
    const route = routeStepRun(stepGraph, { executionPath, restart });

    // A branch index with no branch behind it fails the run like a missing entry.
    if (!rawStep || route.kind === 'missing') {
      // If we're past the last step, end the workflow successfully
      if (isPastLastEntry(stepGraph, executionPath)) {
        return this.endWorkflow({
          ...lifecycleExecution,
          workflow,
          parentWorkflow,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          stepResults,
          prevResult,
          activeStepsPath,
          requestContext,
          actor,
          // Use currentState (resolved from stepResults.__state and state) instead of
          // the possibly-undefined state parameter, to ensure final state is preserved
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        });
      }
      return this.errorWorkflow(
        {
          ...lifecycleExecution,
          workflowId,
          runId,
          executionPath,
          stepResults,
          activeStepsPath,
          resumeSteps,
          prevResult,
          resumeData,
          parentWorkflow,
          requestContext,
          actor,
        },
        new MastraError({
          id: 'MASTRA_WORKFLOW',
          text: `Step not found in step graph: ${JSON.stringify(executionPath)}`,
          domain: ErrorDomain.MASTRA_WORKFLOW,
          category: ErrorCategory.SYSTEM,
        }),
      );
    }

    // Control entries have no guarded leaf start. Their durable step.run event
    // already holds the full input, so retire the predecessor without changing state.
    if (executionPath.length === 1 && (!isExecutableStep(rawStep) || rawStep.type === 'foreach') && !restart) {
      const previousEventId = prevResult.metadata?.startedBy;
      const previous =
        previousEventId &&
        Object.entries(stepResults ?? {}).find(
          ([, result]) => result?.status === 'success' && result.metadata?.startedBy === previousEventId,
        );
      const workflowsStore = await this.mastra.getStorage()?.getStore('workflows');
      if (previous && this.#guardsSteps(workflowsStore) && currentStorageVersion() === 2) {
        // Without a result, the store marks its own stored one, which may be held here as a stub.
        await this.#runStorage(workflowId, runId, executionGeneration).writeStepResult({
          stepId: previous[0],
          requestContext: {},
          completionGuard: { eventId: previousEventId, pruneOnly: true },
        });
      } else if (previous && workflowsStore?.supportsWorkflowStepGuards()) {
        const retireWrite = await workflowsStore.updateWorkflowResults({
          workflowName: workflowId,
          runId,
          stepId: previous[0],
          // Fork (PF-6125, upstream #28054/COR-1431 deferred): completed step results are
          // never pruned on the merge write (the fork reads them back), so retiring the
          // predecessor keeps its record.
          result: previous[1],
          requestContext: {},
          executionGeneration: lifecycleExecution.executionGeneration,
          completionGuard: { eventId: previousEventId, pruneOnly: true },
        });
        if (this.#isStaleResultWrite(retireWrite, { workflowId, runId, stepId: previous[0] })) {
          return;
        }
      }
    }

    // Keep the raw declarative entry. Control structures are routed below; a
    // declarative single entry (agent / tool / mapping) is interpreted by its own
    // per-type handler, and plain steps run through `runLeafStep`.
    let step: StepFlowEntry = rawStep;

    // routeStepRun decides whether this delivery runs a leaf or goes to its entry's dispatcher.
    if (route.kind === 'leaf') {
      step = route.leaf;
    } else if (step.type === 'parallel') {
      return processWorkflowParallel(
        {
          ...lifecycleExecution,
          workflow,
          workflowId,
          runId,
          executionPath,
          stepResults,
          activeStepsPath,
          resumeSteps,
          restart,
          timeTravel,
          prevResult,
          resumeData,
          ...(replayedByRestart ? { replayedByRestart } : {}),
          parentWorkflow,
          requestContext,
          actor,
          perStep,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        },
        {
          pubsub: this.#pubsub,
          runStorage: this.#runStorage(workflowId, runId),
          workflowsStore,
          step,
        },
      );
    } else if (step?.type === 'conditional') {
      return processWorkflowConditional(
        {
          ...lifecycleExecution,
          workflow,
          workflowId,
          runId,
          executionPath,
          stepResults,
          activeStepsPath,
          resumeSteps,
          restart,
          timeTravel,
          prevResult,
          resumeData,
          ...(replayedByRestart ? { replayedByRestart } : {}),
          parentWorkflow,
          requestContext,
          actor,
          perStep,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        },
        {
          pubsub: this.#pubsub,
          runStorage: this.#runStorage(workflowId, runId),
          workflowsStore,
          stepExecutor: this.stepExecutor,
          step,
        },
      );
    } else if (step?.type === 'sleep') {
      return processWorkflowSleep(
        {
          ...lifecycleExecution,
          workflow,
          workflowId,
          runId,
          executionPath,
          stepResults,
          activeStepsPath,
          resumeSteps,
          timeTravel,
          restart,
          prevResult,
          resumeData,
          parentWorkflow,
          requestContext,
          actor,
          perStep,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        },
        {
          pubsub: this.#pubsub,
          stepExecutor: this.stepExecutor,
          runStorage: this.#runStorage(workflowId, runId, executionGeneration),
          step,
          onPublishError: error =>
            this.#failSleepCompletion(
              {
                ...lifecycleExecution,
                workflowId,
                runId,
                executionPath,
                stepResults,
                activeStepsPath,
                resumeSteps,
                prevResult,
                resumeData,
                parentWorkflow,
                requestContext,
                actor,
              },
              error,
            ),
        },
      );
    } else if (step?.type === 'sleepUntil') {
      return processWorkflowSleepUntil(
        {
          ...lifecycleExecution,
          workflow,
          workflowId,
          runId,
          executionPath,
          stepResults,
          activeStepsPath,
          resumeSteps,
          timeTravel,
          restart,
          prevResult,
          resumeData,
          parentWorkflow,
          requestContext,
          actor,
          perStep,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        },
        {
          pubsub: this.#pubsub,
          stepExecutor: this.stepExecutor,
          runStorage: this.#runStorage(workflowId, runId, executionGeneration),
          step,
          onPublishError: error =>
            this.#failSleepCompletion(
              {
                ...lifecycleExecution,
                workflowId,
                runId,
                executionPath,
                stepResults,
                activeStepsPath,
                resumeSteps,
                prevResult,
                resumeData,
                parentWorkflow,
                requestContext,
                actor,
              },
              error,
            ),
        },
      );
    } else if (step?.type === 'foreach') {
      return processWorkflowForEach(
        {
          ...lifecycleExecution,
          workflow,
          workflowId,
          runId,
          executionPath,
          stepResults,
          activeStepsPath,
          resumeSteps,
          timeTravel,
          restart,
          prevResult,
          resumeData,
          resumeLabel,
          ...(replayedByRestart ? { replayedByRestart } : {}),
          parentWorkflow,
          requestContext,
          actor,
          perStep,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
          forEachIndex,
        },
        {
          pubsub: this.#pubsub,
          runStorage: this.#runStorage(workflowId, runId, executionGeneration),
          step,
          isResumeTarget: resumeSteps?.[0] === getEntryId(step.step),
        },
      );
    }

    // Control structures (sleep / sleepUntil / parallel / conditional) already
    // returned above; what remains is a leaf: a plain `step`, a declarative
    // `agent` / `tool` / `mapping` entry, or a `loop` / `foreach` body.
    const leaf = step as LeafEntry;

    // Nothing serializes two deliveries of this occurrence. Deliveries that read the same saved
    // result can both continue the run from it. The extra chain can run the next step a second time
    // and ends at the first step whose check finds that step finished and the run past it.
    const store = await this.#finishedCheckStore(workflow);
    const finished = store ? await this.#finishedOccurrence(args, leaf, { store, snapshot: control.storedRun }) : 'run';

    if (finished === 'drop') {
      this.mastra
        .getLogger()
        ?.debug('Dropping a delivery of a step occurrence that already finished', { workflowId, runId, executionPath });
      return;
    }

    // The step saved its result, but nothing took the run past it: a worker stopped between
    // the save and the next step's message. Continue from the saved result without running it.
    if (finished !== 'run') {
      this.mastra.getLogger()?.debug('Continuing a workflow run from a step occurrence that already finished', {
        workflowId,
        runId,
        executionPath,
      });
      return this.processWorkflowStepEnd(finished);
    }

    // runLeafStep's parameter type predates classifier entries, which it runs like any single step.
    return this.runLeafStep(
      {
        ...args,
        step: leaf as Extract<StepFlowEntry, { type: 'step' | 'agent' | 'tool' | 'mapping' | 'loop' | 'foreach' }>,
      },
      control,
    );
  }

  /**
   * The workflows store when the finished-step check applies to `workflow`'s
   * deliveries: the store supports run fencing, and the workflow is not a
   * processor workflow and keeps `autoRestartActiveRuns`. Otherwise
   * `undefined`, and every delivery of its steps runs the step.
   */
  async #finishedCheckStore(workflow: Workflow | undefined): Promise<WorkflowsStorage | undefined> {
    if (!workflow || workflow.type === 'processor' || workflow.options?.autoRestartActiveRuns === false) {
      return undefined;
    }

    try {
      const store = await this.mastra.getStorage()?.getStore('workflows');
      return store && (await store.supportsRunFencing()) ? store : undefined;
    } catch (error) {
      // A store that probes its backend rejects until a probe succeeds. Running the step is what
      // this delivery did before the check existed; the next delivery asks again.
      this.mastra.getLogger()?.warn('Running a step without the finished-step check: run fencing probe failed', {
        workflowId: workflow.id,
        error,
      });
      return undefined;
    }
  }

  /**
   * What the stored run says about the leaf occurrence this `workflow.step.run`
   * delivers: `'drop'` when it finished and the run went on without it,
   * `'continue'` when it finished and the run still has to continue from its
   * saved result, and `'run'` otherwise. Deliveries of control entries
   * (parallel, conditional and foreach dispatch, sleeps) and of workflows the
   * check does not apply to get `'run'`.
   */
  async #finishedDelivery(event: Event): Promise<'run' | 'drop' | 'continue'> {
    const data = event.data as Omit<ProcessorArgs, 'workflow'> | undefined;
    if (!data?.workflowId || !data.executionPath?.length) {
      return 'run';
    }

    const workflow = this.#resolveLiveWorkflow(data) ?? undefined;
    const store = await this.#finishedCheckStore(workflow);
    if (!workflow || !store) {
      return 'run';
    }

    const route = routeStepRun(workflow.stepGraph, data);
    if (route.kind !== 'leaf') {
      return 'run';
    }

    // An exhausted delivery is never dispatched to the step guards, which would otherwise reject a
    // finished occurrence, so this decides from the records they stamped as well. A saved result the
    // run still has to continue from comes back as 'continue', and the dispatch then hands it to the
    // guards like any delivery.
    const decision = await this.#finishedOccurrence({ ...data, workflow, eventId: event.id }, route.leaf, {
      store,
      deferToGuards: false,
    });
    return typeof decision === 'string' ? decision : 'continue';
  }

  /**
   * Whether `runLeafStep` guards the start of the step `args` delivers with the
   * store's workflow step guards: any delivery but a restart, of a step other
   * than a foreach item.
   */
  #guardsStepStart(
    store: WorkflowsStorage | undefined,
    args: Pick<ProcessorArgs, 'eventId' | 'restart'>,
    step: StepFlowEntry,
  ): boolean {
    return !!store?.supportsWorkflowStepGuards?.() && !!args.eventId && !args.restart && step.type !== 'foreach';
  }

  /**
   * Checks whether the stored run shows the occurrence already finished.
   * Returns `'run'` when the step still has to run, `'drop'` when the delivery
   * is a duplicate, or the step end arguments that continue the run from the
   * saved result. See {@link finishedOccurrence}.
   *
   * `store` is the one {@link #finishedCheckStore} returned, and `snapshot` the
   * run's snapshot when the caller already read it for this delivery; without
   * it the check reads the run. A resume of the step and time travel run it
   * again on purpose and skip the check. With `deferToGuards` (the default),
   * records the store's step guards stamped are left to those guards on the
   * deliveries they arbitrate.
   *
   * It calls the workflow's `shouldPersistSnapshot` once more per leaf
   * delivery, with the arguments `runLeafStep` passes it (the delivery's step
   * results and `workflowStatus: 'running'`), and runs the step when that
   * declines running snapshots.
   */
  async #finishedOccurrence(
    args: ProcessorArgs,
    step: LeafEntry,
    {
      store,
      snapshot: loaded,
      deferToGuards = true,
    }: { store: WorkflowsStorage; snapshot?: WorkflowRunState | null; deferToGuards?: boolean },
  ): Promise<'run' | 'drop' | ProcessorArgs> {
    const leafId = getEntryId(step.type === 'loop' || step.type === 'foreach' ? step.step : step);
    if (args.timeTravel || args.resumeSteps?.[0] === leafId) {
      return 'run';
    }

    // Without running snapshots the stored active path lags behind the run, so it can't tell a
    // step the run went past from one it still has to continue from.
    const persistsRunning =
      args.workflow.options?.shouldPersistSnapshot?.({
        stepResults: args.stepResults ?? {},
        workflowStatus: 'running',
      }) ?? true;
    if (!persistsRunning) {
      return 'run';
    }

    const snapshot =
      loaded !== undefined
        ? loaded
        : await store.loadWorkflowSnapshot({ workflowName: args.workflowId, runId: args.runId });
    const entry = args.executionPath.length > 1 ? args.workflow.stepGraph[args.executionPath[0]!] : undefined;
    const siblings =
      entry?.type === 'parallel' || entry?.type === 'conditional'
        ? entry.steps.flatMap((branch, idx) =>
            idx !== args.executionPath[1] && isSingleStepEntry(branch) ? [getSingleStepEntryId(branch)] : [],
          )
        : undefined;
    const outcome = finishedOccurrence({
      step,
      executionPath: args.executionPath,
      stepResults: args.stepResults,
      restart: args.restart,
      snapshot,
      stepGuards: store.supportsWorkflowStepGuards(),
      guarded: deferToGuards && this.#guardsStepStart(store, args, step),
      siblings,
    });
    if (outcome === 'run' || outcome === 'drop') {
      return outcome;
    }

    // The step end that continues the run reads the stored results, state and request context,
    // the same values the step end its worker never handled would have read. finishedOccurrence
    // only returns a saved result it read from a snapshot, so the snapshot is there.
    const { context, requestContext } = snapshot!;
    return {
      ...args,
      stepResults: { ...args.stepResults, ...context },
      prevResult: outcome.continueFrom,
      state: context.__state ?? resolveCurrentState({ stepResults: args.stepResults, state: args.state }),
      requestContext: restoreLiveRequestContext(requestContext, args.requestContext),
    };
  }

  /** Evaluates the loop condition after an iteration, then starts the next one or leaves the loop. */
  async #processLoop(
    args: ProcessorArgs,
    step: Extract<StepFlowEntry, { type: 'loop' }>,
    result: StepResult<any, any, any, any>,
    startedBy?: string,
  ) {
    try {
      return await this.#advanceLoop(args, step, result, startedBy);
    } catch (error) {
      if (!isNonRedeliverable(error)) throw error;
      // The condition threw, now or on an earlier delivery. End the loop step as failed in the
      // loop's run: with a nested-workflow body the event being handled is the child's
      // workflow.end, and the child itself succeeded.
      const conditionError = error as Error;
      const failed = failedLoopStep(result, conditionError);
      const bodyState = resolveCurrentState({ stepResult: result, stepResults: args.stepResults, state: args.state });
      try {
        await this.#pubsub.publish('workflows', {
          type: 'workflow.step.end',
          runId: args.runId,
          data: {
            executionGeneration: args.executionGeneration,
            lifecycleResumeAttempt: args.lifecycleResumeAttempt,
            lifecycleStepStates: args.lifecycleStepStates,
            parentWorkflow: args.parentWorkflow,
            workflowId: args.workflowId,
            runId: args.runId,
            executionPath: args.executionPath,
            resumeSteps: args.resumeSteps,
            stepResults: args.stepResults,
            // Step end prefers prevResult.__state over the stored state, which predates the body.
            prevResult: { ...failed, __state: bodyState } as typeof failed & { __state: Record<string, any> },
            activeStepsPath: args.activeStepsPath,
            requestContext: args.requestContext,
            actor: args.actor,
            state: bodyState,
            outputOptions: args.outputOptions,
            guardedOnlySnapshotId: args.guardedOnlySnapshotId,
          },
        });
      } catch (publishError) {
        this.mastra.getLogger()?.error('Failed to publish the failed loop step; failing the loop run directly', {
          workflowId: args.workflowId,
          runId: args.runId,
          error: publishError,
        });
        await this.#recordFailedLoopStep(args, getEntryId(step.step), failed, bodyState);
        const { workflow: _workflow, ...run } = args;
        // handle() then publishes this run's workflow.fail, at the loop step.
        throw markNonRedeliverable(
          new RunFailure(conditionError, {
            ...run,
            // processWorkflowFail reads the final state from stepResults.__state first.
            stepResults: { ...run.stepResults, [getEntryId(step.step)]: failed, __state: bodyState as any },
            prevResult: failed,
            state: bodyState,
          }),
        );
      }
    }
  }

  /**
   * Records a loop step that failed while its step end could not be published. Otherwise the
   * step stays `running` under the failed run, unless a guarded delivery committed the failure.
   */
  async #recordFailedLoopStep(
    args: ProcessorArgs,
    leafId: string,
    failed: StepResult<any, any, any, any>,
    state: Record<string, any>,
  ) {
    try {
      const runStorage = this.#runStorage(args.workflowId, args.runId, args.executionGeneration);
      const snapshot = await runStorage.loadStep(leafId);
      // Only replace a running record, so a committed failure or a finished result stays.
      // Read-then-write: without step guards this cannot tell iterations apart reliably.
      if (snapshot?.context[leafId]?.status !== 'running') return;
      await runStorage.writeStepResult({
        stepId: leafId,
        result: failed,
        requestContext: getPersistedRequestContext(args.requestContext, args.workflow),
        state,
      });
    } catch (error) {
      // Best effort: the run still fails through RunFailure.
      this.mastra
        .getLogger()
        ?.warn('Failed to record the failed loop step', { workflowId: args.workflowId, runId: args.runId, error });
    }
  }

  async #advanceLoop(
    args: ProcessorArgs,
    step: Extract<StepFlowEntry, { type: 'loop' }>,
    result: StepResult<any, any, any, any>,
    startedBy?: string,
  ) {
    const leafId = getEntryId(step.step);
    const store = await this.mastra.getStorage()?.getStore('workflows');
    let stepResult = result;
    let replayedIterationCount: number | undefined;
    const guarded = startedBy && this.#guardsSteps(store);
    if (guarded) {
      try {
        // Read-only preflight reuses a committed decision without evaluating it again.
        // The transactional completion guard below still arbitrates concurrent writers.
        const snapshot = await store.loadWorkflowSnapshot({ workflowName: args.workflowId, runId: args.runId });
        assertWorkflowStepGuard({ snapshot, stepId: leafId, completionGuard: { eventId: startedBy } });
        let loopCondition = result.metadata?.loopCondition;
        if (loopCondition === undefined) {
          try {
            loopCondition = await evaluateLoopCondition(args, step, this.stepExecutor, result);
          } catch (conditionError) {
            if (!isNonRedeliverable(conditionError)) throw conditionError;
            // Commit the failure under this occurrence before reporting it, so any later
            // delivery replays it instead of running the condition or the body again.
            const failed = failedLoopStep(result, conditionError as Error);
            await this.#runStorage(args.workflowId, args.runId, args.executionGeneration).writeStepResult({
              stepId: leafId,
              result: { ...failed, metadata: { ...failed.metadata, startedBy } },
              requestContext: getPersistedRequestContext(args.requestContext, args.workflow),
              // The step end that follows adopts this snapshot's state, so keep the body's updates.
              state: resolveCurrentState({ stepResult: result, stepResults: args.stepResults, state: args.state }),
              completionGuard: { eventId: startedBy },
            });
            throw conditionError;
          }
        }
        stepResult = { ...result, metadata: { ...result.metadata, startedBy, loopCondition } };
        await this.#runStorage(args.workflowId, args.runId, args.executionGeneration).writeStepResult({
          stepId: leafId,
          result: stepResult,
          requestContext: getPersistedRequestContext(args.requestContext, args.workflow),
          state: resolveCurrentState({ stepResult, stepResults: args.stepResults, state: args.state }),
          completionGuard: { eventId: startedBy },
        });
        // The committed result is now the body's record; on storage v2 the next iteration's
        // count is written over it, so it must not fall back to the running record.
        args = { ...args, stepResults: { ...args.stepResults, [leafId]: stepResult } };
      } catch (error) {
        if (!isWorkflowStepConflictError(error) || error.reason !== 'completed' || !error.storedResult) throw error;
        // A non-retryable failure is the condition that threw on an earlier delivery: report it
        // again only if the run has not ended. Any other failure is a body attempt another copy
        // saved, and that copy's own delivery retries or fails the run.
        if (error.storedResult.status === 'failed') {
          if (error.storedSnapshot?.status !== 'running' || !error.storedResult.nonRetryable) return;
          throw markNonRedeliverable(getErrorFromUnknown(error.storedResult.error, { serializeStack: false }));
        }
        stepResult = error.storedResult;
        // A stored count means an earlier delivery of this same completion already ran the loop's
        // continuation, so replaying it reports the count it stored instead of advancing it again.
        const storedCount = error.storedResult.metadata?.iterationCount;
        replayedIterationCount = typeof storedCount === 'number' ? storedCount : undefined;
        const stored = storedContext(error.storedSnapshot);
        args = {
          ...args,
          stepResults: stored ?? args.stepResults,
          state: stored?.__state ?? args.state,
          requestContext: restoreLiveRequestContext(error.storedRequestContext, args.requestContext),
        };
      }
    }
    return processWorkflowLoop(
      { ...args, prevResult: stepResult },
      {
        pubsub: this.#pubsub,
        runStorage: this.#runStorage(args.workflowId, args.runId, args.executionGeneration),
        stepExecutor: this.stepExecutor,
        step,
        stepResult,
        savedCondition: guarded ? stepResult.metadata?.loopCondition : undefined,
        replayedIterationCount,
      },
    );
  }

  /**
   * Nested dispatch publishes workflow.start/workflow.resume directly, bypassing
   * Workflow.execute and its authorization gate. Require workflows:execute on
   * the child workflow resource before any parent step record is written.
   * False means errorWorkflow has settled the parent or the delivery was already
   * handled and must be dropped instead of failed.
   */
  async #authorizeNestedDispatch({
    args,
    workflow,
    fgaProvider,
    nestedWorkflowStep,
    nestedRunId,
    canDropRunningDenial,
    iterationIndex,
    continueRedelivery,
  }: {
    args: ProcessorArgs;
    workflow: Workflow;
    fgaProvider: RequireFGAOptions['fgaProvider'];
    nestedWorkflowStep: Workflow;
    nestedRunId: string;
    canDropRunningDenial: boolean;
    iterationIndex: number | undefined;
    continueRedelivery: () => Promise<boolean>;
  }): Promise<boolean> {
    const workflowsStore = await this.mastra?.getStorage()?.getStore('workflows');
    const parentRun = await workflowsStore?.getWorkflowRunById({ runId: args.runId, workflowName: workflow.id });
    const rc = new RequestContext(Object.entries(args.requestContext ?? {}));
    try {
      await requireFGA({
        fgaProvider,
        user: rc.get('user'),
        resource: { type: 'workflow', id: getWorkflowFGAResourceId(nestedWorkflowStep.id) },
        permission: MastraFGAPermissions.WORKFLOWS_EXECUTE,
        requestContext: rc,
        actor: args.actor,
        context: { resourceId: parentRun?.resourceId },
        metadata: { workflowId: nestedWorkflowStep.id, runId: nestedRunId, resourceId: parentRun?.resourceId },
      });
    } catch (error) {
      // A concurrent delivery may have finished while authorization was pending.
      if (await continueRedelivery()) return false;
      if (workflowsStore) {
        const snapshot = await workflowsStore.loadWorkflowSnapshot({ workflowName: workflow.id, runId: args.runId });
        const leaf = snapshot?.context[nestedWorkflowStep.id];
        if (args.eventId && leaf?.metadata?.authorizedEventIds?.includes(args.eventId)) return false;
        // Foreach pre-writes running before authorization; only the child's start
        // handler records an iteration's run ID. A single start owns its running leaf.
        const claimed =
          iterationIndex !== undefined
            ? !!leaf?.metadata?.foreachNestedRunIds?.[iterationIndex]
            : leaf?.status === 'running';
        // If the authorized delivery crashed, leave its child for recovery.
        if (canDropRunningDenial && claimed) return false;
      }
      await this.errorWorkflow(args, getErrorFromUnknown(error));
      return false;
    }
    // Another delivery may have denied the parent while authorization was pending.
    if (await continueRedelivery()) return false;
    return true;
  }

  /**
   * Shared leaf-step runner. Executes a single leaf entry - a plain `step`, a
   * declarative `agent` / `tool` / `mapping` entry, or a `loop` / `foreach`
   * body - and emits its lifecycle events (`workflow.step.end`, retries,
   * suspend, cancel). The per-kind interpretation happens in the step
   * executor's dispatch; here entries are only inspected via the `step-entry`
   * accessors.
   */
  protected async runLeafStep(
    args: ProcessorArgs & {
      step: Extract<StepFlowEntry, { type: 'step' | 'agent' | 'tool' | 'mapping' | 'loop' | 'foreach' }>;
    },
    control: ControlAtDispatch = {},
  ) {
    const {
      workflow,
      workflowId,
      runId,
      executionPath,
      stepResults,
      activeStepsPath,
      resumeSteps,
      timeTravel,
      restart,
      prevResult,
      resumeData,
      resumeLabel,
      replayedByRestart,
      parentWorkflow,
      retryCount = 0,
      perStep,
      state,
      outputOptions,
      guardedOnlySnapshotId,
      forEachIndex,
      executionGeneration: suppliedExecutionGeneration,
      lifecycleResumeAttempt = 0,
      lifecycleStepStates = {},
      lifecycleStepAttemptReserved = false,
      lifecycleIncomingStepStates,
      lifecycleAttemptBaselineCaptured = false,
      step,
      actor,
    } = args;
    let requestContext = args.requestContext;
    const executionGeneration = requireWorkflowExecutionGeneration(
      suppliedExecutionGeneration,
      `Evented workflow step ${workflowId}/${runId}`,
    );
    const lifecycleExecution = { executionGeneration, lifecycleResumeAttempt, lifecycleStepStates };
    const workflowsStore = await this.mastra?.getStorage()?.getStore('workflows');
    const streamFormat = this.runFormats.get(runId);
    let currentState = resolveCurrentState({ stepResults, state });
    // The leaf entry this run executes: top-level entries are already
    // SingleStepEntry-shaped; `loop` / `foreach` carry their body in `step.step`.
    // It stays a declarative entry - the step executor interprets it per kind.
    const leaf: SingleStepEntry = step.type === 'loop' || step.type === 'foreach' ? step.step : step;
    const leafId = getEntryId(leaf);

    if (!isExecutableStep(step)) {
      return this.errorWorkflow(
        {
          ...lifecycleExecution,
          workflowId,
          runId,
          executionPath,
          stepResults,
          activeStepsPath,
          resumeSteps,
          prevResult,
          resumeData,
          parentWorkflow,
          requestContext,
          actor,
        },
        new MastraError({
          id: 'MASTRA_WORKFLOW',
          text: `Step is not executable: ${step?.type} -- ${JSON.stringify(executionPath)}`,
          domain: ErrorDomain.MASTRA_WORKFLOW,
          category: ErrorCategory.SYSTEM,
        }),
      );
    }

    const nestedWorkflowStep = getEntryWorkflow(leaf);
    const guardStart = this.#guardsStepStart(workflowsStore, args, step);
    const isResumeTarget = (resumeSteps?.length ?? 0) > 0 && resumeSteps?.[0] === leafId;
    const isResumedEntry = isResumeTarget || timeTravel?.stepResults?.[leafId]?.status === 'suspended';
    const ownershipStepResult = ownEnumerableDataValue(stepResults, leafId);
    const ownershipMetadataValue = ownEnumerableDataValue(ownershipStepResult, 'metadata');
    const ownershipMetadata =
      ownershipMetadataValue !== null && typeof ownershipMetadataValue === 'object'
        ? (ownershipMetadataValue as Record<string, any>)
        : undefined;
    const ownershipIndex = forEachIndex ?? executionPath[1];
    const getOwnedNestedRunId = () =>
      resolveNestedWorkflowOwnedRunId({
        metadata: ownershipMetadata,
        isForEach: step.type === 'foreach',
        forEachIndex: ownershipIndex,
      });
    const loopIteration = step.type === 'loop' ? resolveNestedWorkflowLoopIteration(ownershipMetadata) : undefined;
    const nestedRunCoordinate = {
      parentWorkflowId: workflowId,
      parentRunId: runId,
      nestedWorkflowId: leafId,
      stepId: leafId,
      executionPath,
      ...(loopIteration === undefined ? {} : { loopIteration }),
    };
    let nestedRunId = '';
    let authorizedEventId: string | undefined;
    let nestedDispatch: 'resume-single' | 'resume-many' | 'time-travel' | 'restart' | 'start' = 'start';
    if (nestedWorkflowStep) {
      const continueRedelivery = async () => {
        if (restart || step.type === 'foreach' || !workflowsStore) return false;
        // Without step guards a resumed or time-travelled delivery keeps the behavior it always had.
        if ((timeTravel || resumeSteps?.length) && !this.#guardsSteps(workflowsStore)) return false;
        // Redeliveries that cannot execute a child must not make a new authorization decision.
        const snapshot = await workflowsStore.loadWorkflowSnapshot({ workflowName: workflowId, runId });
        if (hasRunEnded(snapshot)) return true;
        // A nested run its parent resumes keeps its own header suspended until a step claims it.
        if (!isResumedEntry && snapshot?.status === 'suspended' && snapshot.context[leafId]?.status === 'suspended')
          return true;
        if (guardStart) {
          try {
            assertWorkflowStepGuard({
              snapshot,
              stepId: leafId,
              startGuard: {
                eventId: args.eventId!,
                expectedStartedBy: stepResults[leafId]?.metadata?.startedBy,
                ...(isResumedEntry ? { resumeClaim: true } : {}),
              },
            });
          } catch (error) {
            if (!isWorkflowStepConflictError(error) || error.reason !== 'completed') throw error;
            if (error.storedResult?.status === 'success') {
              const stored = storedContext(error.storedSnapshot);
              const continuation = {
                ...args,
                stepResults: { ...stepResults, ...stored },
                requestContext: restoreLiveRequestContext(error.storedRequestContext, requestContext),
                state: stored?.__state ?? currentState,
                prevResult: error.storedResult,
              };
              if (step.type === 'loop') await this.#processLoop(continuation, step, error.storedResult, args.eventId);
              else await this.processWorkflowStepEnd(continuation);
              return true;
            }
          }
        }
        return false;
      };
      if (await continueRedelivery()) return;
      // Classify once so authorization uses the dispatch's child run ID before
      // the parent's running record or resume claim can be written.
      if (resumeSteps?.length && resumeSteps[0] === leafId) {
        // Resume the child run identified by the suspension payload.
        nestedDispatch = resumeSteps.length === 1 ? 'resume-single' : 'resume-many';
        const storedStepResult = stepResults[leafId] as any;
        const stepData =
          step.type === 'foreach' && executionPath[1] !== undefined
            ? storedStepResult?.output?.[executionPath[1]]
            : storedStepResult;
        nestedRunId = stepData?.suspendPayload?.__workflow_meta?.runId;
      } else if (timeTravel && timeTravel.steps?.length > 1 && timeTravel.steps[0] === leafId) {
        // Time travel reuses the recorded child run, or creates one if absent.
        // A foreach's iterations use their own id. Time-travel params keep a foreach's shared
        // `nestedRunId` only for a stored single-item foreach without per-iteration ids, and
        // that id names item 0's child, so no other iteration may reuse it.
        nestedDispatch = 'time-travel';
        const recordedMetadata = stepResults[leafId]?.metadata;
        nestedRunId = resolveNestedWorkflowDispatchRunId({
          ...nestedRunCoordinate,
          ownedRunId:
            getOwnedNestedRunId() ??
            (step.type === 'foreach'
              ? (recordedMetadata?.foreachNestedRunIds?.[executionPath[1]!] ??
                (recordedMetadata?.foreachNestedRunIds || executionPath[1] !== 0
                  ? undefined
                  : recordedMetadata?.nestedRunId))
              : undefined),
        });
      } else if (restart && !!restart.activeStepsPath?.[leafId]) {
        // Restart reuses the iteration's or step's child run, if recorded.
        nestedDispatch = 'restart';
        nestedRunId = resolveNestedWorkflowDispatchRunId({
          ...nestedRunCoordinate,
          ownedRunId:
            getOwnedNestedRunId() ??
            (step.type === 'foreach'
              ? stepResults[leafId]?.metadata?.foreachNestedRunIds?.[executionPath[1]!]
              : undefined),
        });
      } else {
        nestedDispatch = 'start';
        nestedRunId = createNestedWorkflowRunId(nestedRunCoordinate);
      }
      const fgaProvider = this.mastra.getServer()?.fga;
      if (fgaProvider && !nestedWorkflowStep.isInternal) {
        // Nested evented dispatch bypasses Workflow.execute, including its FGA gate.
        const authorized = await this.#authorizeNestedDispatch({
          args,
          workflow,
          fgaProvider,
          nestedWorkflowStep,
          nestedRunId,
          canDropRunningDenial: nestedDispatch === 'start',
          iterationIndex: step.type === 'foreach' ? executionPath[1] : undefined,
          continueRedelivery,
        });
        if (!authorized) return;
        authorizedEventId = args.eventId;
      }
    }

    activeStepsPath[leafId] = executionPath;

    const { key: lifecycleStepKey, state: lifecycleStepState } = getOrCreateWorkflowStepLifecycleState({
      workflowId,
      runId,
      executionGeneration,
      stepId: leafId,
      executionPath,
      foreachIndex: step.type === 'foreach' ? executionPath[1] : forEachIndex,
      iterationCount:
        step.type === 'loop'
          ? (stepResults[leafId]?.metadata?.iterationCount ?? 0)
          : stepResults[leafId]?.metadata?.iterationCount,
      states: lifecycleStepStates,
    });
    // Every producer carries the attempt baseline that existed before this
    // semantic step dispatch. The first delivery advances N -> N+1. A broker
    // redelivery sees durable N+1 while still carrying N, so it reuses the
    // same lifecycle identity even when the transport exposes no delivery
    // ordinal. Explicit retry/resume producers carry the current N+1 baseline
    // and therefore reserve the next semantic attempt normally.
    const incomingStepAttempt = lifecycleAttemptBaselineCaptured
      ? (lifecycleIncomingStepStates?.[lifecycleStepKey]?.stepAttempt ?? 0)
      : undefined;
    const retainedRedeliveryAttempt =
      incomingStepAttempt !== undefined && lifecycleStepState.stepAttempt > incomingStepAttempt;
    if (lifecycleStepAttemptReserved) {
      if (lifecycleStepState.stepAttempt < 1) {
        throw new Error(`Workflow lifecycle attempt for ${leafId} was marked reserved without an ordinal`);
      }
    } else if (!retainedRedeliveryAttempt) {
      lifecycleStepState.stepAttempt += 1;
    }

    const isResumedStep = resumeSteps?.[0] === leafId && stepResults[leafId]?.status === 'suspended';
    const runStorage = this.#runStorage(workflowId, runId, executionGeneration);

    // Record "this step is running, with this input" BEFORE executing it —
    // mirroring the default engine's `persistStepUpdate` phase:'start' contract
    // (handlers/step.ts). After a crash the persisted snapshot is the only
    // source of truth: without this write a mid-step crash leaves a snapshot
    // claiming nothing was ever running (`activePaths: []`, no running record),
    // `createRestartExecutionParams` then publishes an empty execution path and
    // recovery dies with "Execution path is empty" (#22636). The running
    // record's `payload` is also what restart re-enters the step with (the
    // restart branches read the active step's own recorded payload), so it must
    // carry the exact input — captured while terminal predecessors may already
    // have had heavy fields pruned from their outputs.
    const shouldPersistRunning =
      workflow?.options?.shouldPersistSnapshot?.({
        stepResults: stepResults ?? {},
        workflowStatus: 'running',
      }) ?? true;
    const concurrentCas = workflowsStore?.supportsConcurrentUpdates() ?? false;
    let completedResult: StepResult<any, any, any, any> | undefined;
    // A step can commit before its continuation is published. Reclaim the
    // saved continuation without executing the completed occurrence again.
    const reclaimCompleted = (error: unknown): StepResult<any, any, any, any> => {
      if (
        !isWorkflowStepConflictError(error) ||
        error.reason !== 'completed' ||
        (error.storedResult?.status !== 'success' && error.storedResult?.status !== 'failed')
      ) {
        throw error;
      }
      requestContext = restoreLiveRequestContext(error.storedRequestContext, requestContext);
      const stored = storedContext(error.storedSnapshot);
      currentState = stored?.__state ?? currentState;
      Object.assign(stepResults, stored);
      return error.storedResult;
    };
    if (shouldPersistRunning || guardStart) {
      // The run's routing state once the step is recorded running.
      // `expectedStatus` makes this a compare-and-set: the row is 'running' on
      // the normal path (written by processWorkflowStart for both start and
      // resume), and if a concurrent sibling already committed a suspension
      // this write no-ops instead of clobbering it.
      // `activePaths` carries the FULL execution path of the running leaf —
      // the same shape the default engine persists (handlers/entry.ts) and the
      // shape restart routing expects: `createRestartExecutionParams` feeds it
      // back as the workflow.start executionPath, and parallel/conditional
      // restart routing keeps it at the same depth instead of re-appending.
      // A step write below carries it, so storage v2 applies both in one store write;
      // without that write (or when the write is refused) it is written on its own.
      const runningClaim: UpdateWorkflowStateOptions = {
        ...(concurrentCas
          ? {
              expectedExecutionGeneration: executionGeneration,
              expectedLifecycleResumeAttempt: lifecycleResumeAttempt,
            }
          : {
              executionGeneration,
              lifecycleResumeAttempt,
            }),
        lifecycleStepStates,
        status: 'running',
        activePaths: executionPath,
        activeStepsPath,
        expectedStatus: 'running',
      };
      let claim: HeaderPatchResult | undefined;
      // A resumed step skips this generic write (it is claimed separately
      // below, keeping a suspended or running record whole): its suspendPayload is
      // the richer resume artifact (stream state, nested-run ids) and a
      // redelivered step.run must not clobber it. Same for a step timeTravel
      // resumes into. Foreach iterations are also skipped — the aggregate
      // foreach record is maintained at step-end, and a per-iteration overwrite
      // here would clobber sibling iterations' results.
      // Record first, then routing state: if the process dies between the two
      // writes recovery still routes through the old path, whereas the reverse
      // order would point restart at a step whose input was never recorded.
      // A storage v2 store that supports it makes both in one write.
      if (!isResumedEntry && step.type !== 'foreach') {
        // Redelivery guard: a `step.run` redelivered (at-least-once transport)
        // after the step suspended must not clobber the stored 'suspended'
        // record — its suspendPayload is the resume artifact (stream state,
        // nested-run ids). Both conditions matter: a suspended leaf record
        // alone is NOT proof of a spurious delivery — after a resume, a loop
        // re-entry (dountil around a suspending nested workflow, bug #5650)
        // publishes a fresh non-resume `step.run` while the leaf record still
        // reads 'suspended' (e.g. a foreach resume leaves it as-is). What discriminates the spurious case is the RUN being
        // parked too: no legitimate non-resume delivery for a suspended leaf
        // exists while the whole run sits in 'suspended'. Read-then-write
        // narrows the race window rather than closing it — closing it needs
        // an expectedStatus compare-and-set on `updateWorkflowResults` across
        // all storage adapters. Read again rather than reusing the dispatch's snapshot, so a
        // suspension saved since then is seen. A v2 run reads only its header and this step.
        const snapshot = await runStorage.loadStep(leafId);
        if (snapshot?.status === 'suspended' && (snapshot.context as any)?.[leafId]?.status === 'suspended') {
          return;
        }
        const previousEventId = prevResult.metadata?.startedBy;
        const previousStep =
          guardStart && executionPath.length === 1 && previousEventId
            ? Object.entries(stepResults ?? {}).find(
                ([id, result]) =>
                  id !== leafId && result?.status === 'success' && result.metadata?.startedBy === previousEventId,
              )
            : undefined;
        const runningRecord = {
          ...omitPriorCompletionFields((stepResults?.[leafId] ?? {}) as Record<string, unknown>),
          payload: prevResult.status === 'success' ? prevResult.output : undefined,
          startedAt: Date.now(),
          status: 'running' as const,
          ...(guardStart || authorizedEventId
            ? {
                metadata: {
                  ...(guardStart
                    ? {
                        ...stepResults[leafId]?.metadata,
                        startedBy: args.eventId,
                        __restartPending: undefined,
                        __continuationStarted: undefined,
                        loopCondition: undefined,
                      }
                    : {}),
                  // Carry only authorization occurrences, not stale routing metadata.
                  ...(authorizedEventId
                    ? {
                        authorizedEventIds: [
                          ...new Set([
                            ...(snapshot?.context[leafId]?.metadata?.authorizedEventIds ?? []),
                            authorizedEventId,
                          ]),
                        ],
                      }
                    : {}),
                },
              }
            : {}),
        };
        // Name the new child run before it exists. Otherwise a loop leaf keeps the
        // previous iteration's finished child here until the new child starts, and a
        // restart in that gap would reuse the finished child's result.
        const runningResult =
          nestedWorkflowStep && nestedDispatch === 'start'
            ? {
                ...runningRecord,
                metadata: { ...(runningRecord.metadata as Record<string, unknown> | undefined), nestedRunId },
              }
            : runningRecord;
        // On storage v2 the store marks the predecessor from its own stored result, so a stub of it
        // here isn't loaded first.
        const continuedStep = currentStorageVersion() === 2 ? previousStep : undefined;
        const retiredStep = continuedStep ? undefined : previousStep;
        try {
          const written = await runStorage.writeStepResult({
            stepId: leafId,
            result: runningResult,
            requestContext: getPersistedRequestContext(requestContext, workflow),
            headerPatch: runningClaim,
            ...(guardStart
              ? {
                  ...(continuedStep && { continued: { stepId: continuedStep[0], eventId: previousEventId } }),
                  startGuard: {
                    eventId: args.eventId!,
                    expectedStartedBy: stepResults[leafId]?.metadata?.startedBy,
                    ...(retiredStep && {
                      previousStep: {
                        stepId: retiredStep[0],
                        eventId: previousEventId,
                        result: retiredStep[1],
                      },
                    }),
                  },
                }
              : {}),
          });
          claim = written?.header;
        } catch (error) {
          completedResult = reclaimCompleted(error);
        }
        if (guardStart && !completedResult) {
          stepResults[leafId] = { ...stepResults[leafId], ...runningResult };
        }
      } else if (step.type !== 'foreach' && (guardStart || (isResumeTarget && authorizedEventId))) {
        // Foreach is excluded on purpose: its resume fans out one step.run per
        // iteration against the shared aggregate record, each with its own
        // resume data, and the aggregate must stay 'suspended' until step-end
        // collects the iterations. Claiming it here would let the first
        // iteration flip it to 'running' with a single iteration's payload.
        // Mark the resumed step running and keep its resume data next to the
        // suspendPayload, so restart() after a crash mid-resume can re-enter
        // the step with the same resume data instead of re-suspending it
        // (#25365). With step guards the claim is guarded and stamps this
        // delivery, whatever the stored status: a retry finds its own failed
        // attempt. A repeated resume finds the step already claimed and is
        // refused before the step runs. A distinct second resume event loads
        // the claimed occurrence as its expected one, so only the trigger check
        // in the start handler stops it (COR-1666). Without step guards (PF-2216,
        // PF-7806), a resumed step keeps its suspended record without writing
        // resumePayload ahead of execution; only FGA `authorizedEventIds`
        // bookkeeping is persisted so a denied redelivery still sees the grant.
        const snapshot = await runStorage.loadStep(leafId);
        const storedResult = (snapshot?.context as any)?.[leafId];
        const suspended = storedResult?.status === 'suspended';
        if (guardStart || suspended) {
          // The nested run's start clears its suspendedPaths before the inner
          // step claims the resume, so keep them here for restart.
          const nestedRunId =
            guardStart && suspended && getEntryWorkflow(leaf) ? storedResult.metadata?.nestedRunId : undefined;
          const resumedNestedPaths =
            guardStart && isResumeTarget && nestedRunId
              ? (await this.#runStorage(leafId, nestedRunId).loadHeader())?.suspendedPaths
              : undefined;
          // A live record (suspended, or running under a same-ID redelivery) keeps its resume
          // artifacts; only a finished attempt's completion fields are dropped.
          const base =
            suspended || storedResult?.status === 'running'
              ? storedResult
              : omitPriorCompletionFields(storedResult ?? {});
          const claimed = {
            ...base,
            ...(guardStart
              ? {
                  status: 'running' as const,
                  ...(isResumeTarget ? { resumePayload: resumeData, resumedAt: Date.now() } : {}),
                }
              : {}),
            ...(guardStart || authorizedEventId
              ? {
                  metadata: {
                    ...base.metadata,
                    ...(guardStart
                      ? {
                          startedBy: args.eventId,
                          __restartPending: undefined,
                          __continuationStarted: undefined,
                          loopCondition: undefined,
                        }
                      : {}),
                    ...(authorizedEventId
                      ? {
                          authorizedEventIds: [
                            ...new Set([...(base.metadata?.authorizedEventIds ?? []), authorizedEventId]),
                          ],
                        }
                      : {}),
                  },
                }
              : {}),
            // For a nested workflow step, the inner steps the caller resumed,
            // so restart can target them instead of guessing.
            ...(guardStart && isResumeTarget && resumeSteps!.length > 1
              ? { resumedNestedSteps: resumeSteps!.slice(1) }
              : {}),
            ...(resumedNestedPaths ? { resumedNestedPaths } : {}),
          };
          try {
            const written = await runStorage.writeStepResult({
              stepId: leafId,
              result: claimed,
              requestContext: getPersistedRequestContext(requestContext, workflow),
              headerPatch: runningClaim,
              ...(guardStart
                ? {
                    startGuard: {
                      eventId: args.eventId!,
                      expectedStartedBy: stepResults[leafId]?.metadata?.startedBy,
                      resumeClaim: true,
                    },
                  }
                : {}),
            });
            claim = written?.header;
          } catch (error) {
            completedResult = reclaimCompleted(error);
          }
          // Only the stamp: the step still reads its suspend data from the suspended record, and
          // a nested child started below hands back under this delivery.
          if (guardStart && !completedResult && stepResults[leafId]) {
            stepResults[leafId] = { ...stepResults[leafId], metadata: claimed.metadata };
          }
        }
      }
      if (completedResult?.status === 'success') {
        const continuation = { ...args, stepResults, requestContext, state: currentState, prevResult: completedResult };
        return step.type === 'loop'
          ? this.#processLoop(continuation, step, completedResult, args.eventId)
          : this.processWorkflowStepEnd(continuation);
      }
      if (!claim) {
        const claimed = await runStorage.updateHeader(runningClaim);
        claim = { applied: !!claimed, stored: claimed ?? (await runStorage.loadHeader()) };
      }
      // The run ended after this delivery was dispatched: its step must not run. A canceled run
      // is left to the cancel check that aborts its steps.
      const stored = claim.applied ? undefined : claim.stored;
      if (
        stored?.executionGeneration &&
        (stored.executionGeneration !== executionGeneration ||
          (stored.lifecycleResumeAttempt ?? 0) !== lifecycleResumeAttempt)
      )
        return;
      if (hasRunEnded(stored) && stored.status !== 'canceled') {
        this.mastra.getLogger()?.warn('Not running a step: the run already ended', {
          type: 'workflow.step.run',
          workflowId,
          runId,
          eventId: args.eventId,
          executionPath,
          storedStatus: stored.status,
        });
        return;
      }
    } else if (workflowsStore) {
      // Make the executing coordinate visible before entering user code even
      // when running snapshots are declined and step guards are inactive.
      const reservation = await runStorage.updateHeader({
        ...(concurrentCas
          ? {
              expectedExecutionGeneration: executionGeneration,
              expectedLifecycleResumeAttempt: lifecycleResumeAttempt,
            }
          : {
              executionGeneration,
              lifecycleResumeAttempt,
            }),
        lifecycleStepStates,
        activeStepsPath,
      });
      if (!reservation && concurrentCas) {
        const current = await runStorage.loadHeader();
        if (
          current?.executionGeneration &&
          (current.executionGeneration !== executionGeneration ||
            (current.lifecycleResumeAttempt ?? 0) !== lifecycleResumeAttempt)
        )
          return;
      }
    }

    await publishWorkflowLifecycleEvent({
      pubsub: this.mastra.pubsub,
      workflowId,
      runId,
      executionGeneration,
      event:
        retryCount > 0
          ? {
              type: 'step.retrying',
              stepId: leafId,
              stepCallId: lifecycleStepState.stepCallId,
              stepAttempt: lifecycleStepState.stepAttempt,
            }
          : isResumedStep
            ? {
                type: 'step.resumed',
                stepId: leafId,
                stepCallId: lifecycleStepState.stepCallId,
                stepAttempt: lifecycleStepState.stepAttempt,
                resumeData,
              }
            : {
                type: 'step.started',
                stepId: leafId,
                stepCallId: lifecycleStepState.stepCallId,
                stepAttempt: lifecycleStepState.stepAttempt,
                input: prevResult?.status === 'success' ? prevResult.output : undefined,
              },
    });

    // Authorization bookkeeping, not progress, and deliberately outside the
    // `shouldPersistRunning` gate above: the child-start handler that records
    // `foreachNestedRunIds` is itself gated on that policy, so it cannot carry
    // this. Written regardless because a missing record makes a denied
    // redelivery fail an already-authorized parent.
    // (Compare `#claimRun` in workflows/workflow.ts, which trades the opposite way.)
    if (step.type === 'foreach' && workflowsStore && authorizedEventId) {
      const storedResult = (await runStorage.loadSteps([leafId]))[leafId] ?? stepResults[leafId];
      await runStorage.mergeStepResult({
        stepId: leafId,
        requestContext: getPersistedRequestContext(requestContext, workflow),
        result: {
          ...(storedResult ?? {
            status: 'running',
            startedAt: Date.now(),
            payload: prevResult.status === 'success' ? prevResult.output : undefined,
          }),
          metadata: {
            ...storedResult?.metadata,
            authorizedEventIds: [
              ...new Set([...(storedResult?.metadata?.authorizedEventIds ?? []), authorizedEventId]),
            ],
          },
        },
      });
    }

    // Run nested workflow - only a plain `step` entry can wrap a live Workflow
    if (nestedWorkflowStep) {
      const nestedWorkflow = nestedWorkflowStep;
      const parentShouldPersistSnapshot =
        workflow.options?.shouldPersistSnapshot?.({
          stepResults,
          workflowStatus: 'running',
        }) ?? true;
      if (nestedRunId) {
        coverNestedRun(runId, nestedRunId);
      }
      // PF-7806: when recovery replays an accepted resume after the nested run already moved
      // past the resumed step (e.g. an approved tool finished before the crash), continue or
      // adopt the nested run via `restart` instead of failing or hanging on a settled item.
      // Gated on `replayedByRestart` so a live/redelivered resume never takes over a running child.
      if (replayedByRestart && (nestedDispatch === 'resume-single' || nestedDispatch === 'resume-many')) {
        const moved = nestedRunId ? await this.#runStorage(leafId, nestedRunId).loadFull() : null;
        if (moved && moved.status !== 'suspended') {
          if (nestedDispatch === 'resume-single') {
            nestedDispatch = 'restart';
          } else {
            const target = resumeSteps?.[1] ? (moved.context?.[resumeSteps[1]] as any) : undefined;
            const item =
              forEachIndex !== undefined && Array.isArray(target?.output) ? target.output[forEachIndex] : undefined;
            const settled =
              target && (target.status !== 'suspended' || (item != null && !isEventedForeachSuspensionResult(item)));
            if (settled) {
              nestedDispatch = 'restart';
            }
          }
        }
      }
      // Handle resume with only nested workflow ID specified (auto-detect suspended inner step)
      if (nestedDispatch === 'resume-single') {
        if (!nestedRunId) {
          return this.errorWorkflow(
            {
              ...lifecycleExecution,
              workflowId,
              runId,
              executionPath,
              stepResults,
              activeStepsPath,
              resumeSteps,
              prevResult,
              resumeData,
              parentWorkflow,
              requestContext,
              actor,
            },
            new MastraError({
              id: 'MASTRA_WORKFLOW',
              text: `Nested workflow run id not found for auto-detection: ${JSON.stringify(stepResults)}`,
              domain: ErrorDomain.MASTRA_WORKFLOW,
              category: ErrorCategory.SYSTEM,
            }),
          );
        }

        const snapshot = await this.#runStorage(leafId, nestedRunId).loadFull();

        let nestedResumeLabels;
        try {
          nestedResumeLabels = normalizeEventedResumeLabels(snapshot?.resumeLabels ?? {});
        } catch (error) {
          return this.errorWorkflow(
            {
              ...lifecycleExecution,
              workflowId,
              runId,
              executionPath,
              stepResults,
              activeStepsPath,
              resumeSteps,
              prevResult,
              resumeData,
              parentWorkflow,
              requestContext,
            },
            getErrorFromUnknown(error),
          );
        }
        const hasNestedResumeLabel =
          resumeLabel !== undefined && Object.prototype.hasOwnProperty.call(nestedResumeLabels, resumeLabel);
        const nestedResumeLabel = hasNestedResumeLabel ? nestedResumeLabels[resumeLabel!] : undefined;
        const isValidNestedResumeLabel =
          nestedResumeLabel !== null &&
          typeof nestedResumeLabel === 'object' &&
          typeof nestedResumeLabel.stepId === 'string' &&
          nestedResumeLabel.stepId.length > 0 &&
          (nestedResumeLabel.foreachIndex === undefined ||
            (Number.isInteger(nestedResumeLabel.foreachIndex) && nestedResumeLabel.foreachIndex >= 0));

        // A label selects the exact suspended inner step. Without one, retain the
        // established single-step auto-detection behavior.
        const suspendedStepId = isValidNestedResumeLabel
          ? nestedResumeLabel.stepId
          : resumeLabel === undefined
            ? Object.keys(snapshot?.suspendedPaths ?? {})?.[0]
            : undefined;
        const hasNestedExecutionPath =
          suspendedStepId !== undefined &&
          Object.prototype.hasOwnProperty.call(snapshot?.suspendedPaths ?? {}, suspendedStepId);
        const nestedExecutionPath = hasNestedExecutionPath ? snapshot?.suspendedPaths?.[suspendedStepId] : undefined;
        const nestedResumeEntry = resolveWorkflowStepPath(nestedWorkflow, nestedExecutionPath);
        const nestedResumeStepId = nestedResumeEntry ? getStepIds(nestedResumeEntry)[0] : undefined;
        const nestedForEachResult =
          nestedResumeLabel?.stepId !== undefined ? (snapshot?.context?.[nestedResumeLabel.stepId] as any) : undefined;
        const isValidNestedForEachTarget =
          resumeLabel === undefined ||
          nestedResumeEntry?.type !== 'foreach' ||
          (nestedResumeLabel?.foreachIndex !== undefined &&
            Array.isArray(nestedForEachResult?.output) &&
            nestedResumeLabel.foreachIndex < nestedForEachResult.output.length &&
            isEventedForeachSuspensionResult(nestedForEachResult.output[nestedResumeLabel.foreachIndex]));
        const isValidNestedExecutionPath =
          Array.isArray(nestedExecutionPath) &&
          nestedExecutionPath.every(index => Number.isInteger(index) && index >= 0) &&
          nestedResumeStepId === suspendedStepId &&
          isValidNestedForEachTarget;
        if (snapshot?.status !== 'suspended' || !suspendedStepId || !isValidNestedExecutionPath) {
          return this.errorWorkflow(
            {
              ...lifecycleExecution,
              workflowId,
              runId,
              executionPath,
              stepResults,
              activeStepsPath,
              resumeSteps,
              prevResult,
              resumeData,
              parentWorkflow,
              requestContext,
              actor,
            },
            new MastraError({
              id: 'MASTRA_WORKFLOW',
              text: 'No matching suspended step found in nested workflow',
              domain: ErrorDomain.MASTRA_WORKFLOW,
              category: ErrorCategory.SYSTEM,
            }),
          );
        }

        const nestedStepResults = snapshot?.context;
        const nestedLifecycleExecution = {
          executionGeneration: requireWorkflowExecutionGeneration(
            snapshot.executionGeneration,
            `Nested workflow resume ${leafId}/${nestedRunId}`,
          ),
          lifecycleResumeAttempt: (snapshot.lifecycleResumeAttempt ?? 0) + 1,
          lifecycleStepStates: snapshot.lifecycleStepStates ?? {},
        };
        // The resumed inner step's input is the output of the step that ran before it
        // inside the nested workflow (i.e. the suspended step's stored payload), not the
        // input to the nested-workflow step itself.
        // Use the stored payload even when it is `null` or `undefined`: that is the input the step ran with.
        const suspendedStepResult = nestedStepResults?.[suspendedStepId] as StepResult<any, any, any, any> | undefined;
        const nestedPrevResult = {
          status: 'success' as const,
          output: suspendedStepResult ? suspendedStepResult.payload : (prevResult as any)?.output,
        };

        await this.#pubsub.publish('workflows', {
          type: 'workflow.resume',
          runId,
          data: {
            ...nestedLifecycleExecution,
            workflowId: leafId,
            parentWorkflow: {
              stepId: leafId,
              workflowId,
              runId,
              ...lifecycleExecution,
              executionPath,
              resumeSteps,
              stepResults,
              input: prevResult,
              parentWorkflow,
              activeStepsPath,
              resumeData,
              resume: true,
              recoveryAncestry: parentWorkflow?.recoveryAncestry ?? [],
              shouldPersistSnapshot: parentShouldPersistSnapshot,
              guardedOnlySnapshotId,
            },
            executionPath: nestedExecutionPath as any,
            runId: nestedRunId,
            resumeSteps: [suspendedStepId], // Resume the auto-detected inner step
            stepResults: nestedStepResults,
            prevResult: nestedPrevResult,
            resumeData,
            resumeLabel,
            ...(replayedByRestart ? { replayedByRestart } : {}),
            forEachIndex: nestedResumeLabel?.foreachIndex ?? forEachIndex,
            activeStepsPath,
            requestContext,
            actor,
            perStep,
            state: currentState,
            outputOptions,
            guardedOnlySnapshotId,
          },
        });
      } else if (nestedDispatch === 'resume-many') {
        if (!nestedRunId) {
          return this.errorWorkflow(
            {
              ...lifecycleExecution,
              workflowId,
              runId,
              executionPath,
              stepResults,
              activeStepsPath,
              resumeSteps,
              prevResult,
              resumeData,
              parentWorkflow,
              requestContext,
              actor,
            },
            new MastraError({
              id: 'MASTRA_WORKFLOW',
              text: `Nested workflow run id not found: ${JSON.stringify(stepResults)}`,
              domain: ErrorDomain.MASTRA_WORKFLOW,
              category: ErrorCategory.SYSTEM,
            }),
          );
        }

        const snapshot = await this.#runStorage(leafId, nestedRunId).loadFull();

        const nestedStepResults = snapshot?.context;
        const nestedSteps = resumeSteps.slice(1);
        const inFlightStep = nestedStepResults?.[nestedSteps[0]!] as { status?: string; output?: unknown } | undefined;
        // A foreach item that already finished has nothing left to resume; its replay would never end.
        const isSettledForeachItem =
          forEachIndex !== undefined &&
          Array.isArray(inFlightStep?.output) &&
          inFlightStep.output[forEachIndex] != null &&
          !isEventedForeachSuspensionResult(inFlightStep.output[forEachIndex]);
        const isInFlightNestedResume =
          snapshot?.status === 'running' && inFlightStep?.status === 'suspended' && !isSettledForeachItem;
        const activeNestedPath = isInFlightNestedResume
          ? (snapshot?.activeStepsPath?.[nestedSteps[0]!] ??
            (snapshot?.activePaths?.length ? snapshot.activePaths : undefined))
          : undefined;
        // A running foreach item is recorded at [entry, item], but a resume addresses the foreach at
        // [entry] and names the item apart.
        const isActiveForeachItem =
          activeNestedPath?.length === 2 && nestedWorkflow.stepGraph[activeNestedPath[0]!]?.type === 'foreach';
        const nestedExecutionPath =
          snapshot?.suspendedPaths?.[nestedSteps[0]!] ??
          (isActiveForeachItem ? activeNestedPath.slice(0, 1) : activeNestedPath);
        const nestedResumeEntry = resolveWorkflowStepPath(nestedWorkflow, nestedExecutionPath);
        const nestedResumeLeaf: SingleStepEntry | undefined =
          nestedResumeEntry === undefined
            ? undefined
            : nestedResumeEntry.type === 'loop' || nestedResumeEntry.type === 'foreach'
              ? nestedResumeEntry.step
              : (nestedResumeEntry as SingleStepEntry);
        const canDescendIntoNestedStep = nestedResumeLeaf !== undefined && getEntryWorkflow(nestedResumeLeaf) !== null;
        const hasSuspendedPath =
          Object.prototype.hasOwnProperty.call(snapshot?.suspendedPaths ?? {}, nestedSteps[0]!) ||
          isInFlightNestedResume;
        const isValidNestedExecutionPath =
          (snapshot?.status === 'suspended' || isInFlightNestedResume) &&
          hasSuspendedPath &&
          Array.isArray(nestedExecutionPath) &&
          nestedExecutionPath.every(index => Number.isInteger(index) && index >= 0) &&
          (nestedResumeLeaf ? getEntryId(nestedResumeLeaf) : undefined) === nestedSteps[0] &&
          (nestedSteps.length === 1 || canDescendIntoNestedStep);
        if (!isValidNestedExecutionPath) {
          return this.errorWorkflow(
            {
              ...lifecycleExecution,
              workflowId,
              runId,
              executionPath,
              stepResults,
              activeStepsPath,
              resumeSteps,
              prevResult,
              resumeData,
              parentWorkflow,
              requestContext,
            },
            new MastraError({
              id: 'MASTRA_WORKFLOW',
              text: 'No matching suspended step found in nested workflow',
              domain: ErrorDomain.MASTRA_WORKFLOW,
              category: ErrorCategory.SYSTEM,
            }),
          );
        }
        const nestedLifecycleExecution = {
          executionGeneration: requireWorkflowExecutionGeneration(
            snapshot.executionGeneration,
            `Nested workflow resume ${leafId}/${nestedRunId}`,
          ),
          lifecycleResumeAttempt: (snapshot.lifecycleResumeAttempt ?? 0) + 1,
          lifecycleStepStates: snapshot.lifecycleStepStates ?? {},
        };
        // The step the nested workflow resumes into receives the output of the step that
        // ran before it (its stored payload), not the input to the nested-workflow step.
        // Use the stored payload even when it is `null` or `undefined`: that is the input the step ran with.
        const resumedStepResult = nestedStepResults?.[nestedSteps[0]!] as StepResult<any, any, any, any> | undefined;
        const nestedPrevResult = {
          status: 'success' as const,
          output: resumedStepResult ? resumedStepResult.payload : (prevResult as any)?.output,
        };

        await this.#pubsub.publish('workflows', {
          type: 'workflow.resume',
          runId,
          data: {
            ...nestedLifecycleExecution,
            workflowId: leafId,
            parentWorkflow: {
              stepId: leafId,
              workflowId,
              runId,
              ...lifecycleExecution,
              executionPath,
              resumeSteps,
              stepResults,
              input: prevResult,
              parentWorkflow,
              activeStepsPath,
              resumeData,
              resume: true,
              recoveryAncestry: parentWorkflow?.recoveryAncestry ?? [],
              shouldPersistSnapshot: parentShouldPersistSnapshot,
              guardedOnlySnapshotId,
            },
            executionPath: nestedExecutionPath,
            runId: nestedRunId,
            resumeSteps: nestedSteps,
            stepResults: nestedStepResults,
            prevResult: nestedPrevResult,
            resumeData,
            resumeLabel,
            ...(replayedByRestart ? { replayedByRestart } : {}),
            forEachIndex,
            activeStepsPath,
            requestContext,
            actor,
            perStep,
            state: currentState,
            outputOptions,
            guardedOnlySnapshotId,
          },
        });
      } else if (nestedDispatch === 'time-travel' && timeTravel) {
        // Without a stored child snapshot, the child replays the input the parent gives it,
        // kept as is when null or undefined (#29424).
        const snapshot =
          (await this.#runStorage(leafId, nestedRunId).loadFull()) ??
          ({
            context: { input: prevResult.status === 'success' ? prevResult.output : undefined },
          } as WorkflowRunState);

        const timeTravelParams = createTimeTravelExecutionParams({
          steps: timeTravel.steps.slice(1),
          inputData: timeTravel.inputData,
          resumeData: timeTravel.resumeData,
          context: (timeTravel.nestedStepResults?.[leafId] ?? {}) as any,
          nestedStepsContext: (timeTravel.nestedStepResults ?? {}) as any,
          snapshot,
          graph: nestedWorkflow.buildExecutionGraph(),
          perStep,
        });

        const nestedPrevStepId = getStepId(nestedWorkflow, timeTravelParams.executionPath);
        const nestedPrevResult = timeTravelParams.stepResults[nestedPrevStepId ?? 'input'];
        const nestedLifecycleExecution = {
          executionGeneration: createNestedWorkflowExecutionGeneration({
            ...nestedRunCoordinate,
            parentExecutionGeneration: executionGeneration,
            nestedRunId,
          }),
          lifecycleResumeAttempt: 0,
          lifecycleStepStates: {},
        };

        // Fork lifecycle (L32): time travel reusing an existing child row
        // derives a fresh nested generation; adopt it via CAS before
        // publishing workflow.start so dispatch does not drop it as stale.
        if (
          workflowsStore &&
          snapshot.status !== undefined &&
          snapshot.executionGeneration !== nestedLifecycleExecution.executionGeneration
        ) {
          await claimWorkflowRestart({
            runStorage: this.#runStorage(leafId, nestedRunId),
            workflowsStore,
            snapshot,
            lifecycleExecution: nestedLifecycleExecution,
            workflowId: leafId,
            runId: nestedRunId,
          });
        }

        await this.#pubsub.publish('workflows', {
          type: 'workflow.start',
          runId,
          data: {
            ...nestedLifecycleExecution,
            workflowId: leafId,
            parentWorkflow: {
              stepId: leafId,
              workflowId,
              runId,
              ...lifecycleExecution,
              executionPath,
              resumeSteps,
              stepResults,
              timeTravel,
              input: prevResult,
              parentWorkflow,
              activeStepsPath,
              resumeData,
              resume: false,
              recoveryAncestry: parentWorkflow?.recoveryAncestry ?? [],
              shouldPersistSnapshot: parentShouldPersistSnapshot,
              guardedOnlySnapshotId,
            },
            executionPath: timeTravelParams.executionPath,
            runId: nestedRunId,
            stepResults: timeTravelParams.stepResults,
            prevResult: { status: 'success', output: nestedPrevResult?.payload },
            timeTravel: timeTravelParams,
            activeStepsPath,
            requestContext,
            actor,
            perStep,
            state: currentState,
            outputOptions,
            guardedOnlySnapshotId,
          },
        });
      } else if (nestedDispatch === 'restart') {
        const snapshot =
          (await this.#runStorage(leafId, nestedRunId).loadFull()) ?? ({ context: {} } as WorkflowRunState);

        // The nested run finished, but the process died before this step recorded
        // its outcome. A finished run cannot be restarted, so hand its stored
        // outcome up as the run itself would have (#20225 does the same on the
        // default engine). Only a run started for this step's path qualifies: a
        // foreach iteration can fall back to a sibling iteration's run id.
        // Fork: a row that records no parent qualifies under the run ID derived from this step's own
        // coordinate, which no sibling shares.
        const recordedParent = snapshot.parentWorkflow as StoredParentWorkflow | undefined;
        const ranForThisStep = recordedParent
          ? recordedParent.runId === runId &&
            recordedParent.executionPath?.length === executionPath.length &&
            recordedParent.executionPath.every((index, depth) => index === executionPath[depth])
          : nestedRunId === createNestedWorkflowRunId(nestedRunCoordinate);
        const storedResult = snapshot.result as StepResult<any, any, any, any> | undefined;
        const finishedResult: StepSuccess<any, any, any, any> | undefined =
          snapshot.status !== 'success'
            ? undefined
            : storedResult?.status === 'success'
              ? storedResult
              : {
                  status: 'success',
                  output: snapshot.result,
                  payload: undefined,
                  startedAt: snapshot.timestamp,
                  endedAt: snapshot.timestamp,
                };
        if (ranForThisStep && (finishedResult || snapshot.status === 'failed' || snapshot.status === 'tripwire')) {
          const parentContext: ParentWorkflow = {
            ...lifecycleExecution,
            shouldPersistSnapshot: parentShouldPersistSnapshot,
            recoveryAncestry: parentWorkflow?.recoveryAncestry ?? [],
            stepId: leafId,
            workflowId,
            runId,
            executionPath,
            resume: false,
            resumeSteps,
            stepResults,
            restart,
            input: prevResult,
            parentWorkflow,
            activeStepsPath,
            resumeData,
            guardedOnlySnapshotId,
          };
          const nestedState = (snapshot.context as Record<string, any>)?.__state ?? snapshot.value ?? currentState;
          if (finishedResult) {
            await this.#handNestedSuccessToParent({
              parentWorkflow: parentContext,
              nestedRunId,
              prevResult: finishedResult,
              state: nestedState,
              resumeSteps,
              resumeData,
              activeStepsPath,
              requestContext,
              actor,
              timeTravel,
              perStep,
              outputOptions,
            });
            return;
          }
          // Hand up the failed step's own record, which keeps the step's error as thrown.
          const failedStepId = getStepId(nestedWorkflow, snapshot.activePaths ?? []);
          const failedStep = failedStepId ? (snapshot.context as Record<string, any>)[failedStepId] : undefined;
          const rawError =
            failedStep?.status === 'failed' ? failedStep.error : (snapshot.error ?? snapshot.tripwire?.reason);
          const normalizedError = getErrorFromUnknown(rawError, { serializeStack: false }).toJSON();
          await this.#pubsub.publish('workflows', {
            type: 'workflow.step.end',
            runId,
            data: {
              ...lifecycleExecution,
              workflowId,
              runId,
              executionPath,
              resumeSteps,
              stepResults,
              prevResult:
                failedStep?.status === 'failed'
                  ? { ...failedStep, error: normalizedError }
                  : {
                      status: 'failed',
                      error: normalizedError,
                      ...(snapshot.tripwire ? { tripwire: snapshot.tripwire } : {}),
                    },
              timeTravel,
              restart,
              resumeData,
              activeStepsPath,
              requestContext,
              actor,
              parentWorkflow,
              parentContext,
              state: nestedState,
              outputOptions,
              guardedOnlySnapshotId,
              nestedRunId,
            },
          });
          return;
        }

        // The process died mid-resume before the nested run's suspended step
        // claimed the resume (nested run still suspended, or running with no
        // step running yet). Restarting it would re-suspend the step and drop
        // the resume data, so resume it with the data recorded on the parent.
        const nestedContext = (snapshot.context ?? {}) as Record<string, any>;
        const recordedNestedSteps = (stepResults[leafId] as any)?.resumedNestedSteps as string[] | undefined;
        const nestedSuspendedPaths: Record<string, number[]> = {
          ...((stepResults[leafId] as any)?.resumedNestedPaths ?? {}),
          ...(snapshot.suspendedPaths ?? {}),
        };
        const suspendedNestedStepId = recordedNestedSteps?.length
          ? nestedContext[recordedNestedSteps[0]!]?.status === 'suspended'
            ? recordedNestedSteps[0]
            : undefined
          : (Object.keys(nestedSuspendedPaths).find(id => nestedContext[id]?.status === 'suspended') ??
            Object.keys(nestedContext).find(id => nestedContext[id]?.status === 'suspended'));
        const nestedResumeSteps = recordedNestedSteps?.length ? recordedNestedSteps : [suspendedNestedStepId!];
        const nestedHasRunningStep = Object.values(nestedContext).some(result => result?.status === 'running');
        if (
          isResumedRunningRecord(stepResults[leafId]) &&
          suspendedNestedStepId &&
          (snapshot.status === 'suspended' || (snapshot.status === 'running' && !nestedHasRunningStep))
        ) {
          const nestedResumeData = (stepResults[leafId] as any).resumePayload;
          await this.#pubsub.publish('workflows', {
            type: 'workflow.resume',
            runId,
            data: {
              workflowId: leafId,
              executionGeneration: requireWorkflowExecutionGeneration(
                snapshot.executionGeneration,
                'Restarted nested resume',
              ),
              lifecycleResumeAttempt:
                (snapshot.lifecycleResumeAttempt ?? 0) + (snapshot.status === 'suspended' ? 1 : 0),
              lifecycleStepStates: snapshot.lifecycleStepStates ?? {},
              actor,
              parentWorkflow: {
                ...lifecycleExecution,
                resume: true,
                recoveryAncestry: parentWorkflow?.recoveryAncestry ?? [],
                shouldPersistSnapshot: parentShouldPersistSnapshot,
                stepId: leafId,
                workflowId,
                runId,
                executionPath,
                resumeSteps: [leafId, ...nestedResumeSteps],
                stepResults,
                input: prevResult,
                parentWorkflow,
                activeStepsPath,
                resumeData: nestedResumeData,
                guardedOnlySnapshotId,
              },
              executionPath: (nestedSuspendedPaths[suspendedNestedStepId] ??
                snapshot.activeStepsPath?.[suspendedNestedStepId]) as any,
              runId: nestedRunId,
              resumeSteps: nestedResumeSteps,
              stepResults: nestedContext,
              prevResult: {
                status: 'success',
                output: nestedContext[suspendedNestedStepId]
                  ? nestedContext[suspendedNestedStepId].payload
                  : (prevResult as any)?.output,
              },
              resumeData: nestedResumeData,
              activeStepsPath,
              requestContext,
              timeTravel,
              restart,
              perStep,
              state: snapshot.value ?? currentState,
              outputOptions,
              guardedOnlySnapshotId,
            },
          });
          return;
        }

        const restartParams = createRestartExecutionParams({ snapshot, graph: nestedWorkflow.buildExecutionGraph() });

        // Upstream #25389: a nested run restarted before its first step resumes from its input.
        const nestedPrevStepId = getStepId(nestedWorkflow, restartParams.activePaths);
        const nestedPrevResult =
          restartParams.stepResults[restartParams.isPreFirstStepRestart ? 'input' : (nestedPrevStepId ?? 'input')];
        const nestedLifecycleExecution = {
          executionGeneration: createNestedWorkflowExecutionGeneration({
            ...nestedRunCoordinate,
            parentExecutionGeneration: executionGeneration,
            nestedRunId,
          }),
          lifecycleResumeAttempt: 0,
          lifecycleStepStates: {},
        };

        // Fork lifecycle (L32): the restarted parent derives a fresh nested generation, but the
        // nested row still carries the crashed lifetime's. Adopt the new generation with the same
        // compare-and-set a top-level restart uses before dispatching, or the dispatcher drops the
        // nested start as a stale generation and the parent restart never settles. A lost claim
        // (another lifetime took the nested run) throws WORKFLOW_RESTART_NOT_CLAIMED.
        if (
          workflowsStore &&
          snapshot.status !== undefined &&
          snapshot.executionGeneration !== nestedLifecycleExecution.executionGeneration
        ) {
          await claimWorkflowRestart({
            runStorage: this.#runStorage(leafId, nestedRunId),
            workflowsStore,
            snapshot,
            lifecycleExecution: nestedLifecycleExecution,
            workflowId: leafId,
            runId: nestedRunId,
          });
        }

        await this.#pubsub.publish('workflows', {
          type: 'workflow.start',
          runId,
          data: {
            ...nestedLifecycleExecution,
            workflowId: leafId,
            parentWorkflow: {
              stepId: leafId,
              workflowId,
              runId,
              ...lifecycleExecution,
              executionPath,
              resumeSteps,
              stepResults,
              restart,
              input: prevResult,
              parentWorkflow,
              activeStepsPath,
              resumeData,
              resume: false,
              recoveryAncestry: parentWorkflow?.recoveryAncestry ?? [],
              shouldPersistSnapshot: parentShouldPersistSnapshot,
              guardedOnlySnapshotId,
            },
            executionPath: restartParams.activePaths,
            runId: nestedRunId,
            stepResults: restartParams.stepResults,
            prevResult: {
              status: 'success',
              output: restartParams.isPreFirstStepRestart ? nestedPrevResult : nestedPrevResult?.payload,
            },
            restart: restartParams,
            activeStepsPath: restartParams.activeStepsPath,
            requestContext,
            actor,
            perStep,
            state: restartParams.state,
            outputOptions,
            guardedOnlySnapshotId,
          },
        });
      } else if (nestedDispatch === 'start') {
        const shouldPersist =
          nestedWorkflow?.options?.shouldPersistSnapshot?.({
            stepResults: {},
            workflowStatus: 'pending',
          }) ?? true;
        const usesAtomicNestedAdmission =
          currentStorageVersion() === 1 &&
          workflowsStore?.getWorkflowTerminalizationCapabilities().recoveryVersion === 1;
        const parentResourceId = await runStorage.loadResourceId();
        const nestedLifecycleExecution = {
          executionGeneration: createNestedWorkflowExecutionGeneration({
            ...nestedRunCoordinate,
            parentExecutionGeneration: executionGeneration,
            nestedRunId,
          }),
          lifecycleResumeAttempt: 0,
          lifecycleStepStates: {},
        };

        // Recovery-capable stores initialize the child with its real input and
        // state atomically alongside parent ownership in processWorkflowStart.
        // Pre-writing an empty pending row makes that admission retain the stub
        // as the replay winner, permanently dropping `context.input`. Legacy
        // stores still need the established pending-row bootstrap.
        if (shouldPersist && !usesAtomicNestedAdmission) {
          const pendingSnapshot: WorkflowRunState = {
            runId: nestedRunId,
            ...nestedLifecycleExecution,
            status: 'pending',
            value: {},
            context: {} as WorkflowRunState['context'],
            activePaths: [],
            serializedStepGraph: nestedWorkflow.serializedStepGraph,
            activeStepsPath: {},
            suspendedPaths: {},
            resumeLabels: {},
            waitingPaths: {},
            result: undefined,
            error: undefined,
            timestamp: Date.now(),
          };
          const pruneSnapshot = this.#pruneSnapshotOf(nestedWorkflow);
          await this.#runStorage(nestedWorkflow.id, nestedRunId).writeSnapshot(
            pruneSnapshot ? pruneSnapshot({ snapshot: pendingSnapshot, workflowStatus: 'pending' }) : pendingSnapshot,
            parentResourceId,
          );
        }

        await this.#pubsub.publish('workflows', {
          type: 'workflow.start',
          runId,
          data: {
            ...nestedLifecycleExecution,
            workflowId: leafId,
            parentWorkflow: {
              stepId: leafId,
              workflowId,
              runId,
              ...lifecycleExecution,
              executionPath,
              resumeSteps,
              stepResults,
              input: prevResult,
              parentWorkflow,
              activeStepsPath,
              resumeData,
              resume: false,
              recoveryAncestry: parentWorkflow?.recoveryAncestry ?? [],
              shouldPersistSnapshot: parentShouldPersistSnapshot,
              guardedOnlySnapshotId,
            },
            executionPath: [0],
            runId: nestedRunId,
            resumeSteps,
            prevResult,
            resumeData,
            activeStepsPath,
            requestContext,
            actor,
            perStep,
            state: currentState,
            outputOptions,
            initializeSnapshot: shouldPersist,
            resourceId: parentResourceId,
            guardedOnlySnapshotId,
          },
        });
      }

      return;
    }

    // `emitStepEvents: false` suppresses step-lifecycle watch events (the
    // durable agent loop sets it — #21529). Run-level events (start / finish /
    // suspend) and the `workflows` routing topic are never gated.
    if (isSingleStepEntry(step) && workflow.options.emitStepEvents !== false) {
      await this.#pubsub.publish(`workflow.events.v2.${runId}`, {
        type: 'watch',
        runId,
        data: {
          type: 'workflow-step-start',
          payload: {
            id: leafId,
            stepCallId: lifecycleStepState.stepCallId,
            stepAttempt: lifecycleStepState.stepAttempt,
            startedAt: Date.now(),
            payload: prevResult.status === 'success' ? prevResult.output : undefined,
            status: 'running',
          },
        },
      });
    }

    const ee = new EventEmitter();
    ee.on('watch', async (event: any) => {
      await this.#pubsub.publish(`workflow.events.v2.${runId}`, {
        type: 'watch',
        runId,
        data: event,
      });
    });
    const rc = new RequestContext();
    for (const [key, value] of Object.entries(requestContext)) {
      rc.set(key, value);
    }
    const { resumeData: timeTravelResumeData, validationError: timeTravelResumeValidationError } =
      await validateStepResumeData({
        resumeData: timeTravel?.stepResults[leafId]?.status === 'suspended' ? timeTravel?.resumeData : undefined,
        step: getEntrySchemas(leaf, this.mastra),
      });

    const isTimeTravelResume = timeTravel?.stepResults[leafId]?.status === 'suspended';
    const isExplicitResume = resumeSteps?.[0] === leafId;
    let resumeDataToUse;
    if (isTimeTravelResume && !timeTravelResumeValidationError) {
      resumeDataToUse = timeTravelResumeData;
    } else if (isTimeTravelResume && timeTravelResumeValidationError) {
      this.mastra.getLogger()?.warn('Time travel resume data validation failed', {
        stepId: leafId,
        error: timeTravelResumeValidationError.message,
      });
    } else if (isExplicitResume) {
      resumeDataToUse = resumeData;
    } else if (restart?.activeStepsPath?.[leafId] && isResumedRunningRecord(stepResults?.[leafId])) {
      // The process died while this step was running a resume: re-enter it
      // with the resume data recorded when the resume started.
      resumeDataToUse = (stepResults[leafId] as any).resumePayload;
    }

    // Get the abort controller for this workflow run
    const abortController = this.getOrCreateAbortController(runId, requestContext, parentWorkflow);

    let stepResult: StepResult<any, any, any, any>;

    // Make remote cancellation of this run, or of any ancestor run, reach the
    // step. Ancestry is recorded from the event so cancelling a parent reaches
    // this nested run even when this processor never saw its workflow.start.
    let releaseControl: (() => void) | undefined;
    if (!completedResult) {
      const controlRuns = [{ workflowId, runId }];
      let child = runId;
      for (let parent = parentWorkflow; parent?.runId; parent = parent.parentWorkflow) {
        this.parentChildRelationships.set(child, parent.runId);
        controlRuns.push({ workflowId: parent.workflowId, runId: parent.runId });
        child = parent.runId;
      }
      releaseControl = this.retainRunsForStep(controlRuns.map(r => r.runId));
      try {
        await this.ensureControlSubscription();
        const recheck = !control.ready || control.missedAborts !== this.missedControlAborts;
        if (recheck) await this.abortRunsCanceledInStorage(controlRuns);
      } catch (err) {
        releaseControl();
        throw err;
      }
      // This run's own cancel already landed and was finalized elsewhere: skip the
      // step body. An ancestor-only abort leaves the controller unhandled, so the
      // body is skipped too and the post-step branch publishes this run's workflow.cancel.
      if (abortController.signal.aborted && this.cancelHandledControllers.has(abortController)) {
        releaseControl();
        return;
      }
    }

    try {
      if (completedResult) {
        stepResult = completedResult;
      } else if (abortController.signal.aborted) {
        stepResult = { status: 'canceled' };
      } else if (this.stepExecutionStrategy) {
        // A strategy can send the step results to another process as JSON, where a stub reads as a
        // result without its output, so it gets them loaded.
        const sentStepResults =
          currentStorageVersion() === 2
            ? await storedResults(this.#runStorage(workflowId, runId), runId, stepResults)
            : stepResults;
        stepResult = await this.stepExecutionStrategy.executeStep({
          workflowId,
          runId,
          stepId: leafId,
          executionPath,
          parentWorkflow: toStepExecutionParentWorkflow(parentWorkflow),
          stepResults: sentStepResults,
          state: currentState,
          requestContext: Object.fromEntries(rc.entries()),
          actor,
          input: (prevResult as any)?.output,
          resumeData: resumeDataToUse,
          retryCount,
          foreachIdx: step.type === 'foreach' ? executionPath[1] : undefined,
          format: streamFormat,
          perStep,
          validateInputs: workflow.options.validateInputs,
          storageVersion: currentStorageVersion(),
          abortSignal: abortController.signal,
        });
      } else {
        stepResult = await this.stepExecutor.execute({
          workflowId,
          entry: leaf,
          runId,
          parentWorkflow: toStepExecutionParentWorkflow(parentWorkflow),
          stepResults,
          state: currentState,
          requestContext: rc,
          actor,
          input: (prevResult as any)?.output,
          resumeData: resumeDataToUse,
          retryCount,
          foreachIdx: step.type === 'foreach' ? executionPath[1] : undefined,
          validateInputs: workflow.options.validateInputs,
          abortController,
          format: streamFormat,
          perStep,
          // Non-serializable parent span for span nesting; held on Mastra by
          // `EventedRun.start` since it can't ride pubsub events. Walk the parent
          // chain so nested workflow runs inherit it.
          tracingContext: this.resolveRunTracingContext(runId),
          tracingPolicy: workflow.options?.tracingPolicy,
        });
      }
    } finally {
      releaseControl?.();
    }
    requestContext = Object.fromEntries(rc.entries());
    if (guardStart) {
      stepResult.metadata = { ...stepResult.metadata, startedBy: args.eventId };
    }

    const authoritativeStateAfterExecution = await runStorage.loadHeader();
    if (
      authoritativeStateAfterExecution &&
      ((authoritativeStateAfterExecution.executionGeneration !== undefined &&
        authoritativeStateAfterExecution.executionGeneration !== executionGeneration) ||
        WorkflowEventProcessor.TERMINAL_CHILD_RUN_STATUSES.has(authoritativeStateAfterExecution.status))
    ) {
      // User code can outlive a remote cancellation because abort delivery is
      // cooperative and may be owned by another process. Re-read the durable
      // tuple after the await and suppress every non-authoritative completion
      // event. A cancel worker that observed this persisted coordinate closes
      // it; PF-2013 owns atomic admission/cancel ordering and concurrent
      // same-step foreach coordinates.
      this.mastra.getLogger()?.debug?.('Evented workflow step completion lost durable terminal ownership', {
        workflowId,
        runId,
        stepId: leafId,
        currentStatus: authoritativeStateAfterExecution.status,
        currentExecutionGeneration: authoritativeStateAfterExecution.executionGeneration,
        incomingExecutionGeneration: executionGeneration,
      });
      this.cleanupRun(runId);
      // PF-5928 (fork L32 generations x upstream restart): a newer generation (a restart or
      // recover, possibly in another process) owns the run, so this execution writes and
      // publishes nothing for it. Its own top-level caller still has to settle; tell only the
      // caller of this generation, which reports the default engine's superseded outcome.
      // A same-generation terminal row is settled by the handler that terminalized it.
      if (
        !parentWorkflow &&
        authoritativeStateAfterExecution.executionGeneration !== undefined &&
        authoritativeStateAfterExecution.executionGeneration !== executionGeneration
      ) {
        await this.mastra.pubsub.publish('workflows-finish', {
          type: 'workflow.superseded',
          runId,
          data: { workflowId, runId, ...lifecycleExecution, requestContext },
        });
      }
      return;
    }

    if (abortController?.signal?.aborted) {
      if (this.cancelHandledControllers.has(abortController)) return;
      // Extract updated state from step result
      const updatedState = (stepResult as any).__state ?? currentState;
      const canceledIdentity = {
        stepId: leafId,
        stepCallId: lifecycleStepState.stepCallId,
        stepAttempt: lifecycleStepState.stepAttempt,
      };
      await publishWorkflowLifecycleEvent({
        pubsub: this.mastra.pubsub,
        workflowId,
        runId,
        executionGeneration,
        event: { type: 'step.canceled', ...canceledIdentity },
      });
      await publishWorkflowLifecycleEvent({
        pubsub: this.mastra.pubsub,
        workflowId,
        runId,
        executionGeneration,
        event: { type: 'step.finished', ...canceledIdentity, status: 'canceled' },
      });
      //cancel the workflow
      return this.#pubsub.publish('workflows', {
        type: 'workflow.cancel',
        runId,
        data: {
          ...lifecycleExecution,
          parentWorkflow,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          timeTravel,
          stepResults: {
            ...stepResults,
            [leafId]: stepResult,
            __state: updatedState,
          },
          prevResult: { ...stepResult, status: 'canceled' }, //set the status to canceled to indicate the workflow was canceled
          activeStepsPath,
          requestContext,
          actor,
          perStep,
          state: updatedState,
          outputOptions,
          guardedOnlySnapshotId,
        },
      });
    }

    // @ts-expect-error - bailed status not in type
    if (stepResult.status === 'bailed') {
      // @ts-expect-error - bailed status not in type
      stepResult.status = 'success';
      const updatedState = (stepResult as any).__state ?? currentState;

      // A bail skips workflow.step.end (publishing it would advance the graph), so nothing else
      // persists this leaf: write its completed result and state, or the stored run keeps the
      // leaf 'running' and the finish prune, which reloads from storage, never sees its output.
      // Known and left as is (COR-1667): the result is saved as a plain success, so a delivery of
      // this event that arrives after this write and before the run ends continues to the next step.
      const bailWrite = await this.#runStorage(workflowId, runId, executionGeneration).writeStepResult({
        stepId: leafId,
        result: stepResult,
        requestContext: getPersistedRequestContext(requestContext, workflow),
        state: updatedState,
        ...(guardStart ? { completionGuard: { eventId: args.eventId! } } : {}),
      });

      if (
        this.#isMissingRecordResult(bailWrite?.results) &&
        runExpectsPersistedRow(workflow, parentWorkflow, stepResults)
      )
        return;
      const bailedIdentity = {
        stepId: leafId,
        stepCallId: lifecycleStepState.stepCallId,
        stepAttempt: lifecycleStepState.stepAttempt,
      };
      await publishWorkflowLifecycleEvent({
        pubsub: this.mastra.pubsub,
        workflowId,
        runId,
        executionGeneration,
        event: { type: 'step.completed', ...bailedIdentity, output: (stepResult as any).output },
      });
      await publishWorkflowLifecycleEvent({
        pubsub: this.mastra.pubsub,
        workflowId,
        runId,
        executionGeneration,
        event: { type: 'step.finished', ...bailedIdentity, status: 'success' },
      });
      // A bail ends this run, so it doesn't pause it.
      await this.endWorkflow(
        {
          ...lifecycleExecution,
          workflow,
          resumeData,
          parentWorkflow,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          stepResults: {
            ...stepResults,
            [leafId]: stepResult,
            __state: updatedState,
          },
          prevResult: stepResult,
          activeStepsPath,
          requestContext,
          actor,
          perStep,
          state: updatedState,
          outputOptions,
          guardedOnlySnapshotId,
        },
        'success',
        false,
      );
      return;
    }

    // Only a parallel or conditional branch's step end keeps its setState() delta, to merge it with
    // its siblings' (#22319); `__state` already carries it.
    const entry = workflow.stepGraph[executionPath[0]!];
    if ((entry?.type !== 'parallel' && entry?.type !== 'conditional') || executionPath.length === 1) {
      const { __stateDelta: _stateDelta, ...result } = stepResult as StepResult<any, any, any, any> & {
        __stateDelta?: Record<string, any>;
      };
      stepResult = result as typeof stepResult;
    }

    if (stepResult.status === 'failed') {
      const retries = getEntryRetries(leaf) ?? workflow.retryConfig.attempts ?? 0;
      if (retryCount >= retries || stepResult.nonRetryable) {
        await this.#pubsub.publish('workflows', {
          type: 'workflow.step.end',
          runId,
          data: {
            ...lifecycleExecution,
            parentWorkflow,
            workflowId,
            runId,
            executionPath,
            resumeSteps,
            stepResults,
            prevResult: stepResult,
            activeStepsPath,
            requestContext,
            actor,
            state: currentState,
            outputOptions,
            guardedOnlySnapshotId,
          },
        });
        return;
      }
      if (guardStart && !completedResult) {
        await runStorage.writeStepResult({
          stepId: leafId,
          result: stepResult,
          requestContext: getPersistedRequestContext(requestContext, workflow),
          completionGuard: { eventId: args.eventId! },
        });
      }
      // The retry's claim expects this attempt's stamp. For a resumed step the retry gets the
      // suspended record in memory, with that stamp: the stored record of the failed attempt has no
      // suspend fields, and the retry reads its suspend data from the record it is handed.
      if (guardStart) {
        stepResults[leafId] = isResumedEntry
          ? { ...stepResults[leafId]!, metadata: { ...stepResults[leafId]?.metadata, startedBy: args.eventId } }
          : stepResult;
      }
      // Wait `retryConfig.delay` before the next attempt, as the default
      // engine does (#29389). Waiting here rather than in a detached timer
      // keeps this delivery unacked until the retry is published, so a worker
      // that dies mid-delay gets the event redelivered instead of dropping the
      // retry. On stores with step guards, a broker redelivery during the wait
      // gets a `completed` conflict on the saved failed attempt, waits again and
      // publishes a second retry. Without step guards it runs the attempt again.
      // A run canceled meanwhile drops the retry at dispatch.
      const retryDelay = workflow.retryConfig.delay ?? 0;
      if (retryDelay > 0) {
        await new Promise(resolve => setTimeout(resolve, retryDelay));
      }
      return this.#pubsub.publish('workflows', {
        type: 'workflow.step.run',
        runId,
        data: {
          ...lifecycleExecution,
          parentWorkflow,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          stepResults,
          timeTravel,
          restart,
          prevResult,
          activeStepsPath,
          requestContext,
          actor,
          retryCount: retryCount + 1,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
          resumeData,
          perStep,
        },
      });
    }

    if (step.type === 'loop' && stepResult.status === 'suspended') {
      // The loop body suspended — we can't evaluate the loop condition yet (there's no
      // output). Propagate the suspend like any other step; the body re-runs on resume,
      // at which point processWorkflowLoop evaluates the condition with its output.
      const updatedState = (stepResult as any).__state ?? currentState;
      const suspendedStepResult = {
        ...stepResult,
        // A suspended body has not completed the current iteration yet.
        // Preserve the number of previously completed iterations so the
        // resumed body evaluates its condition at the same count instead
        // of resetting to one (or incrementing twice). This must be present
        // on both stepResults and prevResult because the step-end processor
        // persists prevResult before it builds the suspended snapshot.
        metadata: {
          ...stepResult.metadata,
          iterationCount: stepResults[leafId]?.metadata?.iterationCount ?? 0,
        },
      };
      await this.#pubsub.publish('workflows', {
        type: 'workflow.step.end',
        runId,
        data: {
          ...lifecycleExecution,
          parentWorkflow,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          timeTravel,
          restart,
          stepResults: {
            ...stepResults,
            [leafId]: suspendedStepResult,
            __state: updatedState,
          },
          prevResult: suspendedStepResult,
          activeStepsPath,
          requestContext,
          actor,
          perStep,
          state: updatedState,
          outputOptions,
          guardedOnlySnapshotId,
        },
      });
      return;
    }

    if (step.type === 'loop') {
      //timeTravel is not passed to the processWorkflowLoop function becuase the step already ran the first time
      // with whatever information it needs from timeTravel, subsequent loop runs use the previous loop run result as it's input.
      await this.#processLoop(
        {
          ...lifecycleExecution,
          workflow,
          workflowId,
          prevResult: stepResult,
          runId,
          executionPath,
          stepResults,
          activeStepsPath,
          resumeSteps,
          resumeData,
          parentWorkflow,
          requestContext,
          actor,
          retryCount,
          perStep,
          guardedOnlySnapshotId,
        },
        step,
        stepResult,
        // A resume or restart re-drives the stored occurrence, so it completes under that one.
        guardStart
          ? args.eventId
          : !timeTravel && (restart || resumeSteps?.length)
            ? stepResults[leafId]?.metadata?.startedBy
            : undefined,
      );
    } else {
      // Extract updated state from step result
      const updatedState = (stepResult as any).__state ?? currentState;

      await this.#pubsub.publish('workflows', {
        type: 'workflow.step.end',
        runId,
        data: {
          ...lifecycleExecution,
          parentWorkflow,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          timeTravel, //timeTravel is passed in as workflow.step.end ends the step, not the workflow, the timeTravel info is passed to the next step to run.
          restart,
          stepResults: {
            ...stepResults,
            [leafId]: stepResult,
            __state: updatedState,
          },
          prevResult: stepResult,
          activeStepsPath,
          requestContext,
          actor,
          perStep,
          state: updatedState,
          outputOptions,
          guardedOnlySnapshotId,
          forEachIndex,
        },
      });
    }
  }

  /**
   * Aggregate the results of all branches of a `parallel` / `conditional` entry once
   * every branch has reached a terminal state (`success` / `skipped`) or `suspended`.
   *
   * This runs once per branch completion. It only acts when every branch is accounted
   * for; otherwise it returns and lets a later branch finish the aggregation. Because
   * `stepResults` is the snapshot returned by the caller's `updateWorkflowResults`
   * call — which grows monotonically per branch — only the branch whose write landed
   * last observes the full set, so exactly one branch emits (no double emit).
   *
   * - if any branch is still suspended → re-emit `workflow.suspend` with the full set
   *   of suspended paths and persist the workflow state. This both fixes the race where
   *   each branch would overwrite `suspendedPaths` on its own, and lets the workflow
   *   stay suspended while only some branches have been resumed.
   * - otherwise → emit `workflow.step.end` for the parallel/conditional entry with the
   *   merged branch outputs (the existing behaviour).
   */
  protected async aggregateBranchResults({
    workflow,
    workflowId,
    runId,
    branchEntry,
    branchExecutionPath,
    latestBranchResult,
    resumeSteps,
    timeTravel,
    restart,
    parentWorkflow,
    stepResults,
    activeStepsPath,
    requestContext,
    actor,
    state,
    outputOptions,
    executionGeneration,
    lifecycleResumeAttempt,
    lifecycleStepStates,
    guardedOnlySnapshotId,
  }: {
    workflow: Workflow;
    workflowId: string;
    runId: string;
    branchEntry: Extract<StepFlowEntry, { type: 'parallel' | 'conditional' }>;
    branchExecutionPath: number[];
    /**
     * The in-flight result of the branch that just finished (i.e. the one at
     * `branchExecutionPath`). Used for that branch's output so non-JSON values (e.g.
     * `Date`) survive — the copy in `stepResults` has been round-tripped through storage
     * serialization. Other branches' outputs unavoidably come from `stepResults`.
     */
    latestBranchResult?: StepResult<any, any, any, any>;
    resumeSteps: string[];
    timeTravel?: TimeTravelExecutionParams;
    restart?: RestartExecutionParams;
    parentWorkflow?: ParentWorkflow;
    stepResults: Record<string, any>;
    activeStepsPath: Record<string, number[]>;
    requestContext: Record<string, any>;
    actor?: ActorSignal;
    state: Record<string, any>;
    outputOptions?: { includeState?: boolean; includeResumeLabels?: boolean };
    executionGeneration: string;
    lifecycleResumeAttempt: number;
    lifecycleStepStates: Record<string, { stepCallId: string; stepAttempt: number }>;
    guardedOnlySnapshotId?: string;
  }) {
    const lifecycleExecution = { executionGeneration, lifecycleResumeAttempt, lifecycleStepStates };
    const baseState = resolveCurrentState({ stepResults, state });
    // Merge each branch's setState() delta key-by-key on top of the resolved
    // state so sibling branches' updates aren't lost to last-writer-wins on
    // full state snapshots (#22319).
    const currentState = { ...baseState };
    const parentIdx = branchExecutionPath[0]!;
    const finishedBranchIdx = branchExecutionPath.length > 1 ? branchExecutionPath[1]! : undefined;

    let suspendedCount = 0;
    let skippedCount = 0;
    const allResults: Record<string, any> = {};
    const suspendedPaths: Record<string, number[]> = {};
    let resumeLabels = createEventedResumeLabels();
    const suspendedBranches: { idx: number; result: any }[] = [];

    try {
      for (const [idx, branch] of branchEntry.steps.entries()) {
        if (!isSingleStepEntry(branch)) continue;
        const branchId = getSingleStepEntryId(branch);
        const res = stepResults?.[branchId] as any;
        if (!res || !res.status) continue; // branch not finished yet
        const stateDelta =
          idx === finishedBranchIdx && (latestBranchResult as any)?.__stateDelta
            ? (latestBranchResult as any).__stateDelta
            : res.__stateDelta;
        if (stateDelta) {
          applyPortableStateDelta(currentState, stateDelta);
        }
        if (res.status === 'success') {
          // For the branch that just completed, prefer its in-flight result so structured
          // values (Date, Map, ...) aren't flattened by the storage round-trip.
          const output =
            idx === finishedBranchIdx && latestBranchResult?.status === 'success'
              ? (latestBranchResult as any).output
              : res.output;
          allResults[branchId] = output;
        } else if (res.status === 'skipped') {
          skippedCount++;
        } else if (res.status === 'suspended') {
          suspendedCount++;
          suspendedBranches.push({
            idx,
            result: idx === finishedBranchIdx && latestBranchResult?.status === 'suspended' ? latestBranchResult : res,
          });
          suspendedPaths[branchId] = [parentIdx, idx];
          resumeLabels = mergeEventedResumeLabels(resumeLabels, res.suspendPayload?.__workflow_meta?.resumeLabels);
        }
        // failed / canceled branches short-circuit the workflow before reaching here
      }
    } catch (error) {
      return this.errorWorkflow(
        {
          ...lifecycleExecution,
          workflowId,
          runId,
          executionPath: branchExecutionPath,
          resumeSteps,
          stepResults,
          prevResult: latestBranchResult ?? ({ status: 'failed' } as any),
          activeStepsPath,
          requestContext,
          timeTravel,
          restart,
          parentWorkflow,
          state: currentState,
          outputOptions,
        },
        getErrorFromUnknown(error),
      );
    }

    const finishedCount = Object.keys(allResults).length + skippedCount + suspendedCount;
    if (finishedCount < branchEntry.steps.length) {
      return; // wait for the remaining branches to finish
    }

    const workflowsStore = await this.mastra.getStorage()?.getStore('workflows');
    const runStorage = this.#runStorage(workflow.id, runId, executionGeneration);
    if (suspendedCount > 0) {
      const shouldPersist =
        workflow?.options?.shouldPersistSnapshot?.({
          stepResults: stepResults ?? {},
          workflowStatus: 'suspended',
        }) ?? true;
      if (shouldPersist) {
        const stateWrite =
          currentStorageVersion() === 2
            ? await runStorage
                .writeState({
                  state: currentState,
                  requestContext: getPersistedRequestContext(requestContext, workflow),
                })
                .then(() => undefined)
            : await workflowsStore?.updateWorkflowResults({
                workflowName: workflow.id,
                runId,
                stepId: '__state',
                result: currentState as any,
                state: currentState,
                requestContext: getPersistedRequestContext(requestContext, workflow),
                executionGeneration: lifecycleExecution.executionGeneration,
              });
        if (this.#isStaleResultWrite(stateWrite, { workflowId: workflow.id, runId, stepId: '__state' })) {
          return;
        }
        const suspendTracingContext = workflow.__getResumeTracingContext() ?? this.resolveSuspendTracingContext(runId);
        const suspendedState = workflowsStore
          ? await runStorage.updateHeader({
              status: 'suspended',
              ...lifecycleExecution,
              // CAS against the same generation the result write above was
              // fenced on: a delete+reopen between them must not let this stale
              // suspension overwrite the reopened run's state.
              expectedExecutionGeneration: lifecycleExecution.executionGeneration,
              result: { status: 'suspended' } as any,
              suspendedPaths,
              resumeLabels,
              ...(suspendTracingContext ? { tracingContext: suspendTracingContext } : {}),
            })
          : undefined;
        // A guard miss (or a run record already gone) means the reopened
        // lifetime owns the row — stop before pruning or publishing. A `{}`
        // result write means no row ever existed: only a run whose own
        // persistence decision opted out legitimately takes that path —
        // a run whose row disappeared stops here as well.
        if (
          workflowsStore !== undefined &&
          !suspendedState &&
          !(this.#isMissingRecordResult(stateWrite) && !runExpectsPersistedRow(workflow, parentWorkflow, stepResults))
        ) {
          return;
        }
        const pruned = await this.pruneAndRepersistSnapshot({
          workflow,
          workflowId,
          runId,
          expectedExecutionGeneration: lifecycleExecution.executionGeneration,
        });
        if (!pruned) return;
      }
      // Hand a parent workflow a branch that is still suspended (the one that just
      // finished if it suspended, else the first), with its suspend() payload and every
      // suspended branch's resume labels.
      const reportedBranch =
        suspendedBranches.find(branch => branch.idx === finishedBranchIdx) ?? suspendedBranches[0]!;
      const reportedResult = reportedBranch.result;
      await this.#pubsub.publish('workflows', {
        type: 'workflow.suspend',
        runId,
        data: {
          ...lifecycleExecution,
          workflowId,
          runId,
          executionPath: [parentIdx, reportedBranch.idx],
          resumeSteps,
          parentWorkflow,
          stepResults: { ...stepResults, __state: currentState },
          prevResult: {
            ...reportedResult,
            suspendPayload: {
              ...reportedResult.suspendPayload,
              __workflow_meta: {
                ...(reportedResult.suspendPayload?.__workflow_meta ?? {}),
                resumeLabels: Object.keys(resumeLabels).length > 0 ? resumeLabels : undefined,
              },
            },
          },
          activeStepsPath,
          requestContext,
          actor,
          timeTravel,
          restart,
          state: currentState,
          outputOptions,
          suspendedStepIds: Object.keys(suspendedPaths),
          guardedOnlySnapshotId,
        },
      });
      return;
    }

    // All branches finished: record the merged state (branches skip recording their
    // full state), drop the internal per-branch deltas and forward the merged state
    // so downstream steps resolve it from stepResults.__state.
    // Fork PF-4387: the merged-state write is fenced to this execution lifetime like every
    // other evented result write; a stale write stops this handler.
    const mergedStateWrite =
      currentStorageVersion() === 2
        ? await runStorage
            .writeState({ state: currentState, requestContext: getPersistedRequestContext(requestContext, workflow) })
            .then(() => undefined)
        : await workflowsStore?.updateWorkflowResults({
            workflowName: workflow.id,
            runId,
            stepId: '__state',
            result: currentState as any,
            state: currentState,
            requestContext: getPersistedRequestContext(requestContext, workflow),
            executionGeneration: lifecycleExecution.executionGeneration,
          });
    if (this.#isStaleResultWrite(mergedStateWrite, { workflowId: workflow.id, runId, stepId: '__state' })) {
      return;
    }
    const cleanedStepResults: Record<string, any> = { ...stepResults, __state: currentState };
    for (const [key, res] of Object.entries(cleanedStepResults)) {
      if (res && typeof res === 'object' && '__stateDelta' in res) {
        const { __stateDelta: _removedDelta, ...cleanRes } = res;
        cleanedStepResults[key] = cleanRes;
      }
    }

    await this.#pubsub.publish('workflows', {
      type: 'workflow.step.end',
      runId,
      data: {
        ...lifecycleExecution,
        parentWorkflow,
        workflowId,
        runId,
        executionPath: branchExecutionPath.slice(0, -1),
        resumeSteps,
        stepResults: cleanedStepResults,
        prevResult: { status: 'success', output: allResults },
        activeStepsPath,
        requestContext,
        actor,
        timeTravel,
        restart,
        state: currentState,
        outputOptions,
        guardedOnlySnapshotId,
      },
    });
  }

  protected async processWorkflowStepEnd({
    workflow,
    workflowId,
    runId,
    executionPath,
    resumeSteps,
    timeTravel,
    restart,
    prevResult,
    parentWorkflow,
    stepResults,
    activeStepsPath,
    parentContext,
    requestContext,
    actor,
    perStep,
    resumeData,
    state,
    outputOptions,
    guardedOnlySnapshotId,
    forEachIndex,
    nestedRunId,
    executionGeneration: suppliedExecutionGeneration,
    lifecycleResumeAttempt = 0,
    lifecycleStepStates = {},
  }: ProcessorArgs) {
    const executionGeneration = requireWorkflowExecutionGeneration(
      suppliedExecutionGeneration,
      `Evented workflow step result ${workflowId}/${runId}`,
    );
    const lifecycleExecution = { executionGeneration, lifecycleResumeAttempt, lifecycleStepStates };
    // Extract state from prevResult if it was updated by the step
    // For nested workflow completion (parentContext present), prefer the passed state
    // as it contains the nested workflow's updated state
    let currentState = parentContext
      ? (state ?? (prevResult as any)?.__state ?? stepResults?.__state ?? {})
      : ((prevResult as any)?.__state ?? stepResults?.__state ?? state ?? {});

    // Create a clean version of prevResult without __state for storing
    const { __state: _removedState, __stateDelta: extractedStateDelta, ...cleanPrevResult } = prevResult as any;

    const rawStep = workflow.stepGraph[executionPath[0]!];

    // For branches of a parallel/conditional entry, keep the setState() delta on
    // the stored branch result so aggregateBranchResults can merge sibling
    // updates key-by-key instead of last-writer-wins on full snapshots (#22319).
    // For all other steps the delta is redundant with __state and is dropped.
    const isParallelBranch =
      (rawStep?.type === 'parallel' || rawStep?.type === 'conditional') && executionPath.length > 1;
    const branchStateDelta = isParallelBranch ? (extractedStateDelta as Record<string, any> | undefined) : undefined;
    prevResult = cleanPrevResult as typeof prevResult;

    // The just-finished entry. Keep it raw (declarative agent / tool / mapping
    // entries are not materialized); we only need its id and type here.
    let step: StepFlowEntry | undefined = rawStep;

    if ((step?.type === 'parallel' || step?.type === 'conditional') && executionPath.length > 1) {
      step = step.steps[executionPath[1]!];
    }

    if (!step) {
      return this.errorWorkflow(
        {
          ...lifecycleExecution,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          prevResult,
          stepResults,
          activeStepsPath,
          requestContext,
          actor,
        },
        new MastraError({
          id: 'MASTRA_WORKFLOW',
          text: `Step not found: ${JSON.stringify(executionPath)}`,
          domain: ErrorDomain.MASTRA_WORKFLOW,
          category: ErrorCategory.SYSTEM,
        }),
      );
    }

    // The finished step's id. Works for plain steps, declarative agent/tool/mapping
    // entries (their own id) and loop/foreach bodies (the wrapped step's id).
    const stepId = getStepIds(step)[0]!;

    // This execution no longer owns the run, and another may be driving it from
    // the stored snapshot: fail without merging the step result into that row.
    if (prevResult.status === 'failed' && workflow.options?.isOwnershipLostError?.(prevResult.error)) {
      await this.#pubsub.publish('workflows', {
        type: 'workflow.fail',
        runId,
        data: {
          // Fork lifecycle (L32): every dispatched event carries its lifetime; a fail without it
          // is rejected by the dispatcher and the lost execution's run never settles.
          ...lifecycleExecution,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          parentWorkflow,
          stepResults: { ...stepResults, [stepId]: prevResult, __state: currentState },
          timeTravel,
          restart,
          prevResult,
          activeStepsPath,
          requestContext,
          actor,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        },
      });
      return;
    }

    const runStorage = this.#runStorage(workflow.id, runId, executionGeneration);

    const workflowsStore = await this.mastra.getStorage()?.getStore('workflows');
    const isSleep = step.type === 'sleep' || step.type === 'sleepUntil';
    const sleepSnapshot = isSleep ? await runStorage.loadStep(stepId) : undefined;
    const savedSleep = sleepSnapshot?.context[stepId];
    if (savedSleep && savedSleep.startedAt !== prevResult.startedAt) {
      // A newer attempt of this sleep (restart/time travel) replaced the one whose timer fired.
      this.mastra.getLogger()?.debug('Ignoring completion of a superseded sleep', {
        workflowId: workflow.id,
        runId,
        stepId,
        firedStartedAt: prevResult.startedAt,
        currentStartedAt: savedSleep.startedAt,
      });
      return;
    }
    const completedSleep = savedSleep?.status === 'success' ? savedSleep : undefined;
    if (sleepSnapshot && sleepSnapshot.status !== 'running') {
      // The final sleep may have stored success before publishing workflow.end.
      if (!completedSleep || !isRunEndingEvent('workflow.step.end', executionPath, sleepSnapshot, workflow.stepGraph)) {
        // The run was cancelled, failed, or suspended while the timer was pending.
        this.mastra.getLogger()?.debug('Ignoring sleep completion for a run that is no longer running', {
          workflowId: workflow.id,
          runId,
          stepId,
          runStatus: sleepSnapshot.status,
        });
        return;
      }
    }
    if (completedSleep) prevResult = completedSleep;

    let publishStepLifecycle: (() => Promise<void>) | undefined;
    if (isExecutableStep(step)) {
      // Lifecycle events describe durable completion: emitting them before the
      // fenced result writes below lets a stale-lifetime handler announce a
      // step the reopened run never executed. Gate the publications on the
      // same generation the writes CAS against — a persisted generation that
      // already moved on means every later fenced write would be rejected, so
      // this delivery stops before publishing anything. Snapshots that cannot
      // prove a generation (missing row, pre-generation storage) keep the
      // legacy ordering; the write fences below still halt the race window.
      if (workflowsStore !== undefined && executionGeneration !== undefined) {
        const fenceState = await workflowsStore.getWorkflowExecutionState({
          workflowName: workflowId,
          runId,
        });
        if (
          fenceState !== null &&
          fenceState !== undefined &&
          fenceState.executionGeneration !== undefined &&
          fenceState.executionGeneration !== executionGeneration
        ) {
          return;
        }
      }
      const { state: lifecycleStepState } = getOrCreateWorkflowStepLifecycleState({
        workflowId,
        runId,
        executionGeneration,
        stepId,
        executionPath,
        foreachIndex: step.type === 'foreach' ? executionPath[1] : forEachIndex,
        iterationCount:
          step.type === 'loop'
            ? (stepResults[stepId]?.metadata?.iterationCount ?? 0)
            : stepResults[stepId]?.metadata?.iterationCount,
        states: lifecycleStepStates,
      });
      if (lifecycleStepState.stepAttempt < 1) lifecycleStepState.stepAttempt = 1;
      const identity = {
        stepId,
        stepCallId: lifecycleStepState.stepCallId,
        stepAttempt: lifecycleStepState.stepAttempt,
      };

      // Deferred until the step's generation-fenced result write lands: the
      // preflight above is only a read, so a delete/reopen between it and the
      // CAS write would otherwise still announce completion for a step the
      // reopened lifetime never executed. Invoke this only after a fenced
      // write succeeds (or legitimately falls back to `{}`/no-store).
      publishStepLifecycle = async () => {
        if (prevResult.status === 'suspended') {
          await publishWorkflowLifecycleEvent({
            pubsub: this.mastra.pubsub,
            workflowId,
            runId,
            executionGeneration,
            event: { type: 'step.suspended', ...identity, suspendPayload: prevResult.suspendPayload },
          });
        } else if (prevResult.status === 'failed') {
          await publishWorkflowLifecycleEvent({
            pubsub: this.mastra.pubsub,
            workflowId,
            runId,
            executionGeneration,
            event: { type: 'step.failed', ...identity, error: prevResult.error },
          });
          await publishWorkflowLifecycleEvent({
            pubsub: this.mastra.pubsub,
            workflowId,
            runId,
            executionGeneration,
            event: { type: 'step.finished', ...identity, status: 'failed' },
          });
        } else if (prevResult.status === 'success' || (prevResult as any).status === 'bailed') {
          await publishWorkflowLifecycleEvent({
            pubsub: this.mastra.pubsub,
            workflowId,
            runId,
            executionGeneration,
            event: { type: 'step.completed', ...identity, output: (prevResult as any).output },
          });
          await publishWorkflowLifecycleEvent({
            pubsub: this.mastra.pubsub,
            workflowId,
            runId,
            executionGeneration,
            event: { type: 'step.finished', ...identity, status: 'success' },
          });
        }
      };
    }

    if (step.type === 'foreach') {
      const snapshot = await runStorage.loadStep(getEntryId(step.step));

      const currentIdx = executionPath[1];
      const snapshotContext = snapshot?.context as Record<string, ForeachStepResult> | undefined;
      const existingStepResult = snapshotContext?.[getEntryId(step.step)];
      const currentResult = existingStepResult?.output?.slice();
      // Preserve the original payload (the input array) from the existing step result
      const originalPayload = existingStepResult?.payload;

      let newResult = prevResult;
      let storageResult: StepResult<any, any, any, any> | undefined;
      if (currentIdx !== undefined) {
        // Check for bail - short circuit foreach execution
        // @ts-expect-error - bailed status not in type
        if (prevResult.status === 'bailed') {
          const bailedResult = {
            status: 'success' as const,
            output: (prevResult as any).output,
            startedAt: existingStepResult?.startedAt ?? Date.now(),
            endedAt: Date.now(),
            payload: originalPayload,
          };

          // Store final result
          const bailWrite =
            currentStorageVersion() === 2
              ? (
                  await runStorage.writeStepResult({
                    stepId: getEntryId(step.step),
                    result: bailedResult,
                    requestContext: getPersistedRequestContext(requestContext, workflow),
                  })
                )?.results
              : await workflowsStore?.updateWorkflowResults({
                  workflowName: workflow.id,
                  runId,
                  stepId: getEntryId(step.step),
                  result: bailedResult as any,
                  requestContext: getPersistedRequestContext(requestContext, workflow),
                  executionGeneration: lifecycleExecution.executionGeneration,
                });
          if (this.#isStaleResultWrite(bailWrite, { workflowId: workflow.id, runId, stepId: getEntryId(step.step) })) {
            return;
          }
          if (this.#isMissingRecordResult(bailWrite) && runExpectsPersistedRow(workflow, parentWorkflow, stepResults)) {
            return;
          }
          await publishStepLifecycle?.();

          // End workflow with bail result
          return this.endWorkflow({
            ...lifecycleExecution,
            workflow,
            parentWorkflow,
            workflowId,
            runId,
            executionPath: [executionPath[0]!],
            resumeSteps,
            stepResults: { ...stepResults, [getEntryId(step.step)]: bailedResult },
            prevResult: bailedResult,
            activeStepsPath,
            requestContext,
            actor,
            perStep,
            state: currentState,
            outputOptions,
            guardedOnlySnapshotId,
          });
        }

        // For foreach, store the full suspended result so its resume state is preserved.
        // Completed iterations keep the public output array shape.
        const iterationResult =
          prevResult.status === 'suspended' || prevResult.status === 'failed' ? prevResult : (prevResult as any).output;
        const existingSuspendPayload = existingStepResult?.suspendPayload as any;
        const iterationSuspendPayload = prevResult.suspendPayload as any;
        // Fork recovery stores only suspended entries in a sparse object while
        // the upstream foreach runner uses an array for ordinary progress. Keep
        // whichever representation is already authoritative and seed a first
        // failure from the iteration payload, which contains all progress made
        // before the failure. Spreading a sparse recovery object as an array
        // throws, while ignoring the iteration payload re-executes completed
        // side effects during time travel.
        const persistedForeachOutput =
          existingSuspendPayload?.__workflow_meta?.foreachOutput ??
          iterationSuspendPayload?.__workflow_meta?.foreachOutput;
        const foreachOutput = Array.isArray(persistedForeachOutput)
          ? [...persistedForeachOutput]
          : persistedForeachOutput && typeof persistedForeachOutput === 'object'
            ? { ...persistedForeachOutput }
            : [];
        if (!Array.isArray(foreachOutput) && Array.isArray(currentResult)) {
          for (let index = 0; index < currentResult.length; index++) {
            if (index === currentIdx || Object.hasOwn(foreachOutput, index) || !(index in currentResult)) continue;
            const output = currentResult[index];
            if (output === null || isEventedForeachSuspensionResult(output)) continue;
            foreachOutput[index] = { status: 'success', output, suspendPayload: {} };
          }
        }
        // Drop `payload`: it holds the whole foreach input array, already stored once on the step (upstream #26553).
        const foreachFailedIndex =
          existingStepResult?.status === 'failed'
            ? (existingStepResult.metadata as StepResult<any, any, any, any>['metadata'])?.foreachFailedIndex
            : prevResult.status === 'failed'
              ? currentIdx
              : undefined;
        // Drop `payload`: it holds the whole foreach input array, which is already stored once on the step.
        const { payload: _payload, ...iterationRecord } = prevResult as any;
        foreachOutput[currentIdx] =
          prevResult.status === 'suspended' ? iterationRecord : { ...iterationRecord, suspendPayload: {} };
        const suspendPayload = {
          ...(existingSuspendPayload ?? iterationSuspendPayload),
          __workflow_meta: {
            ...(existingSuspendPayload?.__workflow_meta ?? iterationSuspendPayload?.__workflow_meta),
            foreachOutput,
          },
        };

        if (currentResult) {
          currentResult[currentIdx] = iterationResult;
          // Merge foreach step-level properties (suspendPayload, resumePayload, suspendedAt, resumedAt)
          // New iteration's resume properties take precedence for resumePayload/resumedAt (most recent resume)
          // Existing step's suspend properties are preserved (first suspend)
          const stillSettling =
            (prevResult.status === 'success' || prevResult.status === 'suspended') &&
            (existingStepResult?.status !== 'failed' || timeTravel)
              ? existingStepResult?.status === 'suspended'
                ? ('suspended' as const)
                : ('running' as const)
              : undefined;
          newResult = {
            ...existingStepResult, // Preserve step-level properties
            ...prevResult, // Get iteration timing info
            // An iteration that finishes after a sibling failed must not mark the foreach successful.
            // Fork: a time-travel retry inherits the previous attempt's failed status; its
            // failures are judged per coordinate from `foreachOutput` below, not this carry.
            // Upstream #26390: a later sibling failure must not replace the recorded failure either.
            ...(existingStepResult?.status === 'failed' && !timeTravel
              ? {
                  status: 'failed' as const,
                  ...('error' in existingStepResult ? { error: existingStepResult.error } : {}),
                }
              : {}),
            // One iteration settling doesn't settle the foreach: the coordinator below writes
            // 'success' or 'suspended' once every iteration has settled. Until then the step stays
            // 'running' with no suspendedAt/endedAt (as in the default engine); an already-suspended
            // aggregate (e.g. while one of several suspended iterations is resumed) stays suspended.
            ...(stillSettling ? { status: stillSettling, endedAt: undefined } : {}),
            startedAt: existingStepResult?.startedAt ?? prevResult.startedAt,
            output: currentResult,
            payload: originalPayload,
            suspendPayload,
            suspendedAt:
              stillSettling === 'running'
                ? undefined
                : (existingStepResult?.suspendedAt ?? (prevResult as any).suspendedAt),
            // Update resume metadata to most recent resume (new iteration takes precedence)
            resumePayload: (prevResult as any).resumePayload ?? existingStepResult?.resumePayload,
            resumedAt: (prevResult as any).resumedAt ?? existingStepResult?.resumedAt,
          } as any;
        } else {
          newResult = { ...prevResult, output: [iterationResult], payload: originalPayload, suspendPayload } as any;
        }
        if (foreachFailedIndex !== undefined) {
          newResult = { ...newResult, metadata: { ...newResult.metadata, foreachFailedIndex } };
        }

        const existingForeachOutput = existingSuspendPayload?.__workflow_meta?.foreachOutput;
        if (existingForeachOutput && typeof existingForeachOutput === 'object') {
          // Only this coordinate completed in this event. The storage merge
          // retains its siblings atomically; copying their earlier results
          // could overwrite a success from a concurrent retry with an old failure.
          // Keep the full result above for the no-storage fallback and first seed.
          const completionOutput = Array.from({ length: currentIdx + 1 }, () => null as unknown);
          completionOutput[currentIdx] = iterationResult;
          storageResult = {
            ...newResult,
            output: completionOutput,
            suspendPayload: {
              ...suspendPayload,
              __workflow_meta: {
                ...suspendPayload.__workflow_meta,
                foreachOutput: { [currentIdx]: foreachOutput[currentIdx] },
              },
            },
          } as any;
        }
      }
      // Persist (and thread forward) any state changes made inside the foreach body,
      // in the same write as the iteration result. Each iteration is a separate event
      // in the evented engine, so unless we write the updated state back here, the
      // next iteration / the step after the foreach would re-read the stale `__state`
      // from storage instead of `state` (see resolveCurrentState's priority order).
      // This is what makes setState() inside a foreach body propagate across iterations.
      const newStepResults = (
        await runStorage.mergeStepResult({
          stepId: getEntryId(step.step),
          result: {
            ...(storageResult ?? newResult),
            // Only the coordinator owns queued markers; null leaves persisted siblings unchanged.
            ...(!storageResult && 'output' in newResult && Array.isArray(newResult.output)
              ? { output: newResult.output.map(value => (isQueuedForeachIteration(value) ? null : value)) }
              : {}),
          },
          requestContext: getPersistedRequestContext(requestContext, workflow),
          state: currentState,
        })
      )?.results;
      if (this.#isStaleResultWrite(newStepResults, { workflowId: workflow.id, runId, stepId: getEntryId(step.step) })) {
        return;
      }
      // Same missing-row halt as the ordinary step path below: only a run
      // whose own persistence decision opted out may continue on `{}` —
      // for any other run the row was deleted and iteration events must stop.
      if (
        this.#isMissingRecordResult(newStepResults) &&
        runExpectsPersistedRow(workflow, parentWorkflow, stepResults)
      ) {
        return;
      }

      await publishStepLifecycle?.();

      // Same fallback as the regular step path: when no run record was
      // persisted (shouldPersistSnapshot opted out of running) the store
      // returns `{}`, and when there's no storage at all newStepResults is
      // undefined. In both cases preserve the inline stepResults instead of
      // discarding everything but the foreach step's result.
      // On storage v2 the write returns only the foreach step's merged result.
      const mergedForeachStepResults =
        !newStepResults || Object.keys(newStepResults).length === 0
          ? { ...(stepResults ?? {}), [getEntryId(step.step)]: newResult }
          : currentStorageVersion() === 2
            ? { ...stepResults, ...newStepResults }
            : newStepResults;
      stepResults = { ...mergedForeachStepResults, __state: currentState };

      // For foreach iterations, check if all iterations are complete before emitting events
      // This prevents emitting workflow.suspend when only some concurrent iterations have finished
      if (currentIdx !== undefined) {
        const foreachResult = readForeachResult(stepResults, getEntryId(step.step));
        const iterationResults: ForeachIterationResult[] = foreachResult?.output ?? [];
        const targetLen = foreachResult?.payload?.length ?? 0;
        let durableIterationResults: unknown[];

        try {
          assertValidEventedForeachSuspensionResults(iterationResults);
          durableIterationResults = restoreEventedForeachSuspensionPayloads(
            iterationResults,
            (foreachResult?.suspendPayload as { __workflow_meta?: { foreachOutput?: unknown } } | undefined)
              ?.__workflow_meta?.foreachOutput,
            [currentIdx],
          );
        } catch (error) {
          return this.errorWorkflow(
            {
              ...lifecycleExecution,
              workflowId,
              runId,
              executionPath,
              resumeSteps,
              stepResults,
              prevResult,
              activeStepsPath,
              requestContext,
              timeTravel,
              restart,
              parentWorkflow,
              perStep,
              state: currentState,
              outputOptions,
              forEachIndex,
              nestedRunId,
            },
            getErrorFromUnknown(error),
          );
        }

        // Count iterations by status - pending iterations appear as null in stepResults after
        // storage merge (pending markers are converted to null by the storage layer).
        const pendingCount = iterationResults.filter((r: any) => r === null).length;
        const suspendedCount = iterationResults.filter(isEventedForeachSuspensionResult).length;
        const iterationsStarted = iterationResults.length;

        // Emit per-iteration progress event
        const completedCount = iterationResults.filter(
          (r: any) => r !== null && !isQueuedForeachIteration(r) && !isEventedForeachSuspensionResult(r),
        ).length;
        const iterationStatus =
          prevResult.status === 'suspended'
            ? ('suspended' as const)
            : prevResult.status === 'success'
              ? ('success' as const)
              : ('failed' as const);

        if (workflow.options.emitStepEvents !== false) {
          await this.#pubsub.publish(`workflow.events.v2.${runId}`, {
            type: 'watch',
            runId,
            data: {
              type: 'workflow-step-progress',
              payload: {
                id: getEntryId(step.step),
                completedCount,
                totalCount: targetLen,
                currentIndex: currentIdx,
                iterationStatus,
                ...(prevResult.status === 'success' ? { iterationOutput: (prevResult as any).output } : {}),
              },
            },
          });
        }

        const persistedForeachOutput = (
          foreachResult?.suspendPayload as { __workflow_meta?: { foreachOutput?: unknown } } | undefined
        )?.__workflow_meta?.foreachOutput;
        // A queued retry retains its previous attempt's failure until it runs.
        // Only failures from admitted coordinates can fail the current attempt.
        const failedIteration = Object.entries(
          persistedForeachOutput && typeof persistedForeachOutput === 'object' ? persistedForeachOutput : {},
        ).find(
          ([index, result]) =>
            result?.status === 'failed' && !isQueuedForeachIteration(iterationResults[Number(index)]),
        )?.[1] as StepResult<any, any, any, any> | undefined;

        // Once any iteration fails, do not start another coordinate. Already
        // admitted siblings still own real side effects, so wait for all of
        // them to settle and persist their progress before terminalizing. The
        // durable failure envelope then remains available to time travel.
        if (failedIteration) {
          if (pendingCount > 0) return;
          // A time-travel retry keeps its aggregate `running` while it settles (fork);
          // the run fails with this coordinate, so the foreach entry fails with it (#26390).
          const foreachId = getEntryId(step.step);
          const aggregate = stepResults[foreachId] as StepResult<any, any, any, any> | undefined;
          if (aggregate && aggregate.status !== 'failed') {
            stepResults = {
              ...stepResults,
              [foreachId]: {
                ...aggregate,
                status: 'failed',
                error: failedIteration.status === 'failed' ? failedIteration.error : undefined,
                endedAt: Date.now(),
              } as StepResult<any, any, any, any>,
            };
          }
          await this.#pubsub.publish('workflows', {
            type: 'workflow.fail',
            runId,
            data: {
              ...lifecycleExecution,
              workflowId,
              runId,
              executionPath,
              resumeSteps,
              parentWorkflow,
              stepResults,
              timeTravel,
              restart,
              prevResult: failedIteration,
              activeStepsPath,
              requestContext,
              actor,
              state: currentState,
              outputOptions,
              guardedOnlySnapshotId,
            },
          });
          return;
        }

        if (pendingCount > 0) {
          // There are still pending (null) iterations - concurrent execution in progress
          // Wait for them to complete
          return;
        }

        // Check if there are more iterations to start before deciding to suspend
        // This handles partial concurrency: don't suspend until all iterations have been started
        const foreachConcurrency = resolveForeachConcurrency(step.opts, {
          inputData: foreachResult!.payload,
          getInitData: () => (stepResults as any)?.input,
          requestContext: new RequestContext(Object.entries(requestContext ?? {}) as any),
        });
        if (
          (iterationsStarted < targetLen && suspendedCount < foreachConcurrency) ||
          iterationResults.some(isQueuedForeachIteration)
        ) {
          // More iterations need to be started - call processWorkflowForEach to continue
          await processWorkflowForEach(
            {
              ...lifecycleExecution,
              workflow,
              workflowId,
              prevResult: { status: 'success', output: foreachResult!.payload } as any,
              runId,
              executionPath: [executionPath[0]!],
              stepResults,
              activeStepsPath,
              resumeSteps,
              timeTravel,
              restart,
              resumeData: undefined, // Don't pass resumeData when starting new iterations
              parentWorkflow,
              requestContext,
              actor,
              perStep,
              state: currentState,
              outputOptions,
              guardedOnlySnapshotId,
            },
            {
              pubsub: this.#pubsub,
              runStorage: this.#runStorage(workflowId, runId, executionGeneration),
              step,
            },
          );
          return;
        }

        if (suspendedCount > 0) {
          // Some iterations are suspended - emit workflow suspend
          // suspendedPaths maps stepId -> executionPath, using the step ID (not stepId[index])
          const suspendedPaths: Record<string, number[]> = {
            [getEntryId(step.step)]: [executionPath[0]!],
          };

          // Materialize all per-iteration payloads for targeted resume while
          // retaining the first suspension as the user-facing step payload.
          let suspension: ReturnType<typeof aggregateEventedForeachSuspensions>;
          try {
            suspension = aggregateEventedForeachSuspensions(durableIterationResults);
          } catch (error) {
            return this.errorWorkflow(
              {
                ...lifecycleExecution,
                workflowId,
                runId,
                executionPath,
                resumeSteps,
                stepResults,
                prevResult,
                activeStepsPath,
                requestContext,
                timeTravel,
                restart,
                parentWorkflow,
                perStep,
                state: currentState,
                outputOptions,
                forEachIndex,
                nestedRunId,
              },
              getErrorFromUnknown(error),
            );
          }
          if (!suspension) return;

          const aggregateExecutionPath = [executionPath[0]!, suspension.firstSuspendedIndex];

          // Create the aggregated foreach step suspend result.
          // Preserve non-__workflow_meta keys (e.g. __streamState stashed by the agent loop's
          // tool-call-step) from a suspended iteration so callers reading the step-level
          // suspendPayload still see that state. The agent-loop snapshot reader only inspects
          // step.suspendPayload, not the nested per-iteration payloads, so without this spread
          // __streamState would be lost on resume.
          const foreachSuspendResult = {
            status: 'suspended' as const,
            output: iterationResults,
            payload: foreachResult!.payload,
            suspendedAt: Date.now(),
            startedAt: foreachResult!.startedAt ?? Date.now(),
            // A suspended step hasn't ended; drop any endedAt merged in from a finished iteration.
            endedAt: undefined,
            suspendPayload: {
              ...suspension.firstSuspendPayload,
              __workflow_meta: {
                ...(suspension.firstSuspendPayload?.__workflow_meta ?? {}),
                foreachIndex: suspension.firstSuspendedIndex,
                resumeLabels: suspension.resumeLabels,
                foreachOutput: suspension.foreachOutput,
              },
            },
          };

          // Update the step result with aggregated suspend status
          const foreachSuspendWrite =
            currentStorageVersion() === 2
              ? (
                  await runStorage.mergeStepResult({
                    stepId: getEntryId(step.step),
                    result: foreachSuspendResult,
                    requestContext: getPersistedRequestContext(requestContext, workflow),
                  })
                )?.results
              : await workflowsStore?.updateWorkflowResults({
                  workflowName: workflow.id,
                  runId,
                  stepId: getEntryId(step.step),
                  result: foreachSuspendResult as any,
                  requestContext: getPersistedRequestContext(requestContext, workflow),
                  executionGeneration: lifecycleExecution.executionGeneration,
                });
          if (
            this.#isStaleResultWrite(foreachSuspendWrite, {
              workflowId: workflow.id,
              runId,
              stepId: getEntryId(step.step),
            })
          ) {
            return;
          }
          if (
            this.#isMissingRecordResult(foreachSuspendWrite) &&
            runExpectsPersistedRow(workflow, parentWorkflow, stepResults)
          ) {
            return;
          }

          // Check shouldPersistSnapshot option - default to true if not specified
          const shouldPersist =
            workflow?.options?.shouldPersistSnapshot?.({
              stepResults: stepResults ?? {},
              workflowStatus: 'suspended',
            }) ?? true;

          if (shouldPersist) {
            // Persist state to snapshot context before suspending
            const foreachStateWrite =
              currentStorageVersion() === 2
                ? await runStorage
                    .writeState({
                      state: currentState,
                      requestContext: getPersistedRequestContext(requestContext, workflow),
                    })
                    .then(() => undefined)
                : await workflowsStore?.updateWorkflowResults({
                    workflowName: workflow.id,
                    runId,
                    stepId: '__state',
                    result: currentState as any,
                    state: currentState,
                    requestContext: getPersistedRequestContext(requestContext, workflow),
                    executionGeneration: lifecycleExecution.executionGeneration,
                  });
            if (this.#isStaleResultWrite(foreachStateWrite, { workflowId: workflow.id, runId, stepId: '__state' })) {
              return;
            }

            const suspendTracingContext =
              workflow.__getResumeTracingContext() ?? this.resolveSuspendTracingContext(runId);
            const suspendedState = workflowsStore
              ? await runStorage.updateHeader({
                  status: 'suspended',
                  ...lifecycleExecution,
                  // Same stale-generation guard as the fenced result writes: a
                  // reopen between them must not inherit this suspension.
                  expectedExecutionGeneration: lifecycleExecution.executionGeneration,
                  result: foreachSuspendResult,
                  suspendedPaths,
                  resumeLabels: suspension.resumeLabels,
                  activePaths: aggregateExecutionPath,
                  activeStepsPath,
                  ...(suspendTracingContext ? { tracingContext: suspendTracingContext } : {}),
                })
              : undefined;
            // `undefined` conflates a stale-generation CAS miss with a
            // missing row; the `{}` result-write fallback proves the row was
            // never persisted, which is legitimate only when this run's own
            // persistence decision opted out.
            if (
              workflowsStore !== undefined &&
              !suspendedState &&
              !(
                this.#isMissingRecordResult(foreachStateWrite) &&
                !runExpectsPersistedRow(workflow, parentWorkflow, stepResults)
              )
            ) {
              return;
            }
            const pruned = await this.pruneAndRepersistSnapshot({
              workflow,
              workflowId,
              runId,
              expectedExecutionGeneration: lifecycleExecution.executionGeneration,
            });
            if (!pruned) return;
          }

          await this.#pubsub.publish('workflows', {
            type: 'workflow.suspend',
            runId,
            data: {
              ...lifecycleExecution,
              workflowId,
              runId,
              executionPath: [executionPath[0]!],
              resumeSteps,
              parentWorkflow,
              stepResults: { ...stepResults, [getEntryId(step.step)]: foreachSuspendResult },
              prevResult: foreachSuspendResult,
              activeStepsPath,
              requestContext,
              actor,
              timeTravel,
              restart,
              state: currentState,
              outputOptions,
              guardedOnlySnapshotId,
            },
          });

          return;
        }

        // All iterations succeeded - call processWorkflowForEach to advance to next step
        await processWorkflowForEach(
          {
            ...lifecycleExecution,
            workflow,
            workflowId,
            prevResult: { status: 'success', output: foreachResult!.payload } as any,
            runId,
            executionPath: [executionPath[0]!],
            stepResults,
            activeStepsPath,
            resumeSteps,
            timeTravel,
            restart,
            resumeData: undefined,
            parentWorkflow,
            requestContext,
            actor,
            perStep,
            state: currentState,
            outputOptions,
            guardedOnlySnapshotId,
          },
          {
            pubsub: this.#pubsub,
            runStorage: this.#runStorage(workflowId, runId, executionGeneration),
            step,
          },
        );
        return;
      }
    } else if (completedSleep) {
      stepResults = { ...stepResults, [stepId]: completedSleep };
      delete activeStepsPath[stepId];
    } else if (isExecutableStep(step) || isSleep) {
      // clear from activeStepsPath
      delete activeStepsPath[stepId];

      // handle nested workflow
      if (parentContext) {
        const priorMetadata = stepResults[stepId]?.metadata ?? {};
        prevResult = stepResults[stepId] = {
          ...prevResult,
          // On storage v2 the descriptor doesn't carry the input: the nested run's start stored it.
          payload: (parentContext.input ? parentContext.input.output : stepResults[stepId]?.payload) ?? {},
          // Store nestedRunId in metadata for getWorkflowRunById retrieval
          ...(nestedRunId && {
            metadata: {
              ...priorMetadata,
              ...(prevResult as any).metadata,
              startedBy: stepResults[stepId]?.metadata?.startedBy,
              nestedRunId,
            },
          }),
        };
      }

      // For branches of a parallel/conditional entry, persist the setState()
      // delta on the stored branch result so aggregateBranchResults can merge
      // sibling updates key-by-key instead of last-writer-wins on full state
      // snapshots (#22319). The delta is stripped again before results are
      // surfaced to users.
      let storedResult = branchStateDelta ? { ...prevResult, __stateDelta: branchStateDelta } : prevResult;

      // Upstream COR-1431 also prunes the completed step's result here through the
      // workflow's `pruneSnapshot` hook. Not adopted (deferred to PF-6125): the fork reads the stored step
      // result back (for example the agentic loop's iteration output), and a pruned
      // result fails those runs ("resolved an iteration ... without iteration output").
      const startedBy = stepResults[stepId]?.metadata?.startedBy ?? prevResult?.metadata?.startedBy;
      const guardCompletion =
        startedBy && this.#guardsSteps(await this.mastra.getStorage()?.getStore('workflows')) && !restart;
      // Top-level continuations retain their full input until a guarded successor
      // starts, a control entry receives its durable event, or workflow.end runs.
      const retainContinuation = executionPath.length === 1 && (guardCompletion || isSleep);
      const persistedResult =
        isParallelBranch || retainContinuation
          ? storedResult
          : this.pruneStepResultForPersist({
              workflow,
              runId,
              state: currentState,
              stepId,
              storedResult,
              stepResults,
              executionPath,
              activeStepsPath,
            });

      // Record the workflow state in the same write as a sequential step's result, so a
      // restart after this point resumes with the state this step produced. Branches of a
      // parallel/conditional entry skip it: their full state would clobber sibling updates;
      // aggregateBranchResults records the merged state instead.
      let newStepResults: UpdateWorkflowResultsResult | undefined;
      try {
        const written = await runStorage.writeStepResult({
          stepId,
          result: guardCompletion
            ? { ...persistedResult, metadata: { ...persistedResult.metadata, startedBy } }
            : persistedResult,
          requestContext: getPersistedRequestContext(requestContext, workflow),
          state: isParallelBranch ? undefined : currentState,
          ...(guardCompletion ? { completionGuard: { eventId: startedBy } } : {}),
        });
        newStepResults = written?.results;
        if (currentStorageVersion() === 2 && newStepResults && Object.keys(newStepResults).length > 0) {
          // v2 returns only this step's result. A branch reads its siblings as of its own write, as
          // v1's write returns them: of two branches finishing together, exactly one sees both.
          let siblings: Record<string, StepResult<any, any, any, any>> = {};
          let laterSiblings: string[] = [];
          if (isParallelBranch && (rawStep?.type === 'parallel' || rawStep?.type === 'conditional')) {
            const siblingIds = rawStep.steps
              .filter(isSingleStepEntry)
              .map(getSingleStepEntryId)
              .filter(id => id !== stepId);
            siblings = await runStorage.loadSteps(siblingIds, { upToSeq: written!.seq });
            // A sibling missing as of this write but stored now wrote after it: that write replaced
            // its older entries, and the sibling reads this branch's result as of its own write. It
            // is unfinished here, not whatever stale copy this event carries. Only a carried copy
            // past `running` could be mistaken for its result, so only those need the extra read.
            const missing = siblingIds.filter(
              id => !siblings[id] && stepResults[id] && stepResults[id].status !== 'running',
            );
            if (missing.length) laterSiblings = Object.keys(await runStorage.loadSteps(missing));
          }
          newStepResults = { ...stepResults, ...siblings, ...newStepResults };
          for (const id of laterSiblings) delete newStepResults[id];
        }
      } catch (error) {
        if (!isWorkflowStepConflictError(error) || error.reason !== 'completed') throw error;
        // Another copy of this step saved a failed attempt. Its own delivery retries or fails the
        // run, so a copy that did not fail publishes nothing.
        if (error.storedResult?.status === 'failed' && prevResult?.status !== 'failed') return;
        // Only the committed winner's values may drive a reclaimed continuation.
        newStepResults = storedContext(error.storedSnapshot);
        storedResult = error.storedResult!;
        prevResult = storedResult;
        requestContext = restoreLiveRequestContext(error.storedRequestContext, requestContext);
        currentState = newStepResults?.__state ?? currentState;
      }
      // A stale-lifetime rejection is NOT the missing-record fallback: the run
      // this handler serves moved to a different execution lifetime, so stop
      // before advancing stepResults or publishing any further event.
      if (this.#isStaleResultWrite(newStepResults, { workflowId: workflow.id, runId, stepId })) {
        return;
      }

      // When the Mastra has no storage configured, workflowsStore is undefined
      // and updateWorkflowResults returns undefined. A run whose own
      // shouldPersistSnapshot opted out (a transient nested execution) may
      // also legitimately have no row, so `{}` keeps the inline result there.
      // For a top-level evented run the initial row always exists
      // (EventedRun.start persists it regardless of shouldPersistSnapshot),
      // and for a nested run whose child opted in the row exists as well —
      // in both cases `{}` means the row was deleted or fenced out, so stop
      // instead of advancing a deleted run's events.
      if (!newStepResults || Object.keys(newStepResults).length === 0) {
        if (newStepResults !== undefined && runExpectsPersistedRow(workflow, parentWorkflow, stepResults)) {
          return;
        }
        stepResults = { ...(stepResults ?? {}), [stepId]: storedResult };
      } else {
        stepResults = { ...newStepResults, [stepId]: storedResult };
      }

      // The step's fenced result write landed (or legitimately fell back) —
      // lifecycle events may now announce it durably.
      await publishStepLifecycle?.();
    }

    // Update stepResults with current state
    stepResults = { ...stepResults, __state: currentState };

    if (!prevResult?.status || prevResult.status === 'failed') {
      await this.#pubsub.publish('workflows', {
        type: 'workflow.fail',
        runId,
        data: {
          ...lifecycleExecution,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          parentWorkflow,
          stepResults,
          timeTravel,
          restart,
          prevResult,
          activeStepsPath,
          requestContext,
          actor,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        },
      });

      return;
    } else if (prevResult.status === 'suspended') {
      // Emit the per-step suspended watch event (fires per branch even inside a parallel/conditional)
      if (workflow.options.emitStepEvents !== false) {
        await this.#pubsub.publish(`workflow.events.v2.${runId}`, {
          type: 'watch',
          runId,
          data: {
            type: 'workflow-step-suspended',
            payload: {
              id: stepId,
              // Strip completion fields of the step's *previous* run (a stale
              // `output` would otherwise re-publish state blobs), then re-add
              // the fields describing the current suspension.
              ...omitPriorCompletionFields(prevResult),
              suspendedAt: Date.now(),
              suspendPayload: prevResult.suspendPayload,
              ...(prevResult.suspendOutput !== undefined ? { suspendOutput: prevResult.suspendOutput } : {}),
            },
          },
        });
      }

      const parentEntry = workflow.stepGraph[executionPath[0]!];
      if ((parentEntry?.type === 'parallel' || parentEntry?.type === 'conditional') && executionPath.length > 1) {
        // A branch of a parallel/conditional suspended. Wait for all sibling branches and
        // aggregate their suspended paths into a single workflow.suspend so resume() can
        // target any of them (each branch publishing its own workflow.suspend would
        // otherwise race and clobber suspendedPaths).
        await this.aggregateBranchResults({
          ...lifecycleExecution,
          workflow,
          workflowId,
          runId,
          branchEntry: parentEntry,
          branchExecutionPath: executionPath,
          latestBranchResult: prevResult,
          resumeSteps,
          timeTravel,
          restart,
          parentWorkflow,
          stepResults,
          activeStepsPath,
          requestContext,
          actor,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        });
        return;
      }

      const suspendedPaths: Record<string, number[]> = {};
      const suspendedStepId = getStepId(workflow, executionPath);
      if (suspendedStepId) {
        suspendedPaths[suspendedStepId] = executionPath;
      }

      // Extract resume labels from suspend payload metadata
      let resumeLabels;
      try {
        resumeLabels = normalizeEventedResumeLabels(prevResult.suspendPayload?.__workflow_meta?.resumeLabels ?? {});
      } catch (error) {
        return this.errorWorkflow(
          {
            ...lifecycleExecution,
            workflowId,
            runId,
            executionPath,
            resumeSteps,
            stepResults,
            prevResult,
            activeStepsPath,
            requestContext,
            timeTravel,
            restart,
            parentWorkflow,
            perStep,
            state: currentState,
            outputOptions,
            forEachIndex,
            nestedRunId,
          },
          getErrorFromUnknown(error),
        );
      }

      // Check shouldPersistSnapshot option - default to true if not specified
      const shouldPersist =
        workflow?.options?.shouldPersistSnapshot?.({
          stepResults: stepResults ?? {},
          workflowStatus: 'suspended',
        }) ?? true;

      if (shouldPersist) {
        // Persist state to snapshot context before suspending
        // We use a special '__state' key to store state at the context level
        const suspendStateWrite =
          currentStorageVersion() === 2
            ? await runStorage
                .writeState({
                  state: currentState,
                  requestContext: getPersistedRequestContext(requestContext, workflow),
                })
                .then(() => undefined)
            : await workflowsStore?.updateWorkflowResults({
                workflowName: workflow.id,
                runId,
                stepId: '__state',
                result: currentState as any,
                state: currentState,
                requestContext: getPersistedRequestContext(requestContext, workflow),
                executionGeneration: lifecycleExecution.executionGeneration,
              });
        if (this.#isStaleResultWrite(suspendStateWrite, { workflowId: workflow.id, runId, stepId: '__state' })) {
          return;
        }

        const suspendTracingContext = workflow.__getResumeTracingContext() ?? this.resolveSuspendTracingContext(runId);
        const suspendedState = workflowsStore
          ? await runStorage.updateHeader({
              status: 'suspended',
              ...lifecycleExecution,
              // CAS against the generation the result writes above were fenced
              // on — a reopen between them must not inherit this suspension.
              expectedExecutionGeneration: lifecycleExecution.executionGeneration,
              result: prevResult,
              suspendedPaths,
              resumeLabels,
              activePaths: executionPath,
              activeStepsPath,
              ...(suspendTracingContext ? { tracingContext: suspendTracingContext } : {}),
            })
          : undefined;
        // Same missing-row discrimination: `undefined` is a stale CAS miss
        // for persisted runs, but the ordinary opt-out when this run's own
        // persistence decision fell back to `{}`.
        if (
          workflowsStore !== undefined &&
          !suspendedState &&
          !(
            this.#isMissingRecordResult(suspendStateWrite) &&
            !runExpectsPersistedRow(workflow, parentWorkflow, stepResults)
          )
        ) {
          return;
        }
        const pruned = await this.pruneAndRepersistSnapshot({
          workflow,
          workflowId,
          runId,
          expectedExecutionGeneration: lifecycleExecution.executionGeneration,
        });
        if (!pruned) return;
      }

      await this.#pubsub.publish('workflows', {
        type: 'workflow.suspend',
        runId,
        data: {
          ...lifecycleExecution,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          parentWorkflow,
          stepResults,
          prevResult,
          activeStepsPath,
          requestContext,
          actor,
          timeTravel,
          restart,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
        },
      });

      return;
    }

    if ((isSingleStepEntry(step) || isSleep) && workflow.options.emitStepEvents !== false) {
      await this.#pubsub.publish(`workflow.events.v2.${runId}`, {
        type: 'watch',
        runId,
        data: {
          type: 'workflow-step-result',
          payload: {
            id: stepId,
            // Strip completion fields of the step's *previous* run (stale
            // suspend state, errors), then re-add this run's own result.
            ...omitPriorCompletionFields(prevResult),
            ...('output' in prevResult ? { output: prevResult.output } : {}),
            ...('endedAt' in prevResult && prevResult.endedAt !== undefined ? { endedAt: prevResult.endedAt } : {}),
          },
        },
      });

      if (prevResult.status === 'success') {
        await this.#pubsub.publish(`workflow.events.v2.${runId}`, {
          type: 'watch',
          runId,
          data: {
            type: 'workflow-step-finish',
            payload: {
              id: stepId,
              metadata: {},
            },
          },
        });
      }
    }

    // Re-resolve the top-level entry at this path to drive next-step routing
    // (parallel/conditional aggregation, foreach re-run, or advancing the index).
    const rawNextStep = workflow.stepGraph[executionPath[0]!];
    step = rawNextStep;
    if (perStep && !isSleep) {
      if (parentWorkflow && executionPath[0]! < workflow.stepGraph.length - 1) {
        const { endedAt, output, status, ...nestedPrevResult } = prevResult as StepSuccess<any, any, any, any>;
        await this.endWorkflow({
          ...lifecycleExecution,
          workflow,
          parentWorkflow,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          stepResults,
          prevResult: { ...nestedPrevResult, status: 'paused' },
          activeStepsPath,
          requestContext,
          actor,
          perStep,
        });
      } else {
        await this.endWorkflow({
          ...lifecycleExecution,
          workflow,
          parentWorkflow,
          workflowId,
          runId,
          executionPath,
          resumeSteps,
          stepResults,
          prevResult,
          activeStepsPath,
          requestContext,
          actor,
          perStep,
        });
      }
    } else if ((step?.type === 'parallel' || step?.type === 'conditional') && executionPath.length > 1) {
      await this.aggregateBranchResults({
        ...lifecycleExecution,
        workflow,
        workflowId,
        runId,
        branchEntry: step,
        branchExecutionPath: executionPath,
        latestBranchResult: prevResult,
        resumeSteps,
        timeTravel,
        restart,
        parentWorkflow,
        stepResults,
        activeStepsPath,
        requestContext,
        actor,
        state: currentState,
        outputOptions,
        guardedOnlySnapshotId,
      });
    } else if (step?.type === 'foreach') {
      // Get the original array from the foreach step's stored payload
      const foreachStepResult = readForeachResult(stepResults, getEntryId(step.step));
      const originalArray = foreachStepResult?.payload;
      await this.#pubsub.publish('workflows', {
        type: 'workflow.step.run',
        runId,
        data: {
          ...lifecycleExecution,
          workflowId,
          runId,
          executionPath: executionPath.slice(0, -1),
          resumeSteps,
          parentWorkflow,
          stepResults,
          prevResult: { ...prevResult, output: originalArray },
          activeStepsPath,
          requestContext,
          actor,
          timeTravel,
          restart,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
          forEachIndex,
        },
      });
    } else if (executionPath[0]! >= workflow.stepGraph.length - 1) {
      await this.endWorkflow({
        ...lifecycleExecution,
        workflow,
        parentWorkflow,
        workflowId,
        runId,
        executionPath,
        resumeSteps,
        stepResults,
        prevResult,
        activeStepsPath,
        requestContext,
        actor,
        state: currentState,
        outputOptions,
        guardedOnlySnapshotId,
      });
    } else {
      const nextExecutionPath = executionPath.slice(0, -1).concat([executionPath[executionPath.length - 1]! + 1]);
      await this.#pubsub.publish('workflows', {
        type: 'workflow.step.run',
        runId,
        data: {
          ...lifecycleExecution,
          workflowId,
          runId,
          executionPath: nextExecutionPath,
          resumeSteps,
          parentWorkflow,
          stepResults,
          prevResult,
          activeStepsPath,
          requestContext,
          actor,
          timeTravel,
          restart,
          state: currentState,
          outputOptions,
          guardedOnlySnapshotId,
          ...(isSleep ? { perStep, resumeData } : {}),
        },
      });
    }
  }

  async loadData({
    workflowId,
    runId,
  }: {
    workflowId: string;
    runId: string;
  }): Promise<WorkflowRunState | null | undefined> {
    // Not through RunStorage: the run's storage version isn't known yet (a scheduled
    // default-engine run can be storage v2), so this searches both.
    const workflowsStore = await this.mastra.getStorage()?.getStore('workflows');
    const snapshot = await workflowsStore?.loadWorkflowSnapshot({
      workflowName: workflowId,
      runId,
    });

    return snapshot;
  }

  /**
   * Result of handling a single workflow event.
   *
   * - `ok: true` — event was processed; the transport should ack.
   * - `ok: false, retry: true` — transient failure, the transport should
   *   nack/redeliver (or, for HTTP push, return 5xx so the broker retries).
   * - `ok: false, retry: false` — terminal/poison failure, the transport
   *   should acknowledge the event without redelivery.
   */
  async handle(event: Event): Promise<{ ok: true } | { ok: false; retry: boolean }> {
    if (!reachesOtherProcesses(this.mastra.pubsub)) return this.#handle(event);
    const context = new RequestContext<unknown>(Object.entries(event.data?.requestContext ?? {}));
    if (!isStorageFencedExecution(context, event.runId, event.data?.parentWorkflow)) {
      await carryEndedSegment(this.mastra, event);
      const result = await this.#handle(event);
      if (result.ok) {
        endFailedIteration(this.mastra, event);
        // No settle runs for a claim without run fencing, and the starting process that settles it may be gone, so a
        // produced stream ends here, with the failure part nothing else in this process writes. The thread lease stays
        // with the starting process, which releases it, or lets it expire. A failure the dispatch dropped because the
        // run was already canceled ends nothing: the cancellation is the stream's end. Only a produced run's stored
        // status is read for that, within the end's bound, so other workflows never wait on storage here.
        await publishProducedRunEnd(this.mastra, event, { writeFailure: true, unlessCanceled: true });
      }
      return result;
    }
    try {
      if (await retrySettledDurableExecution(this.mastra, event)) return { ok: true };
      const prefetched = this.#prefetchRun(event);
      const execute = async () => {
        const result = await this.#handle(event, prefetched);
        if (result.ok) {
          endFailedIteration(this.mastra, event);
          await settleEventedDurableExecution(this.mastra, event);
        }
        // No delivery is left to settle an abandoned root terminal, so stop renewing its claim.
        else if (!result.retry)
          await stopAbandonedDurableExecution(this.mastra, event, this.#publishedFailures.has(event));
        return result;
      };
      return await participateInDurableExecution(this.mastra, event, execute);
    } catch (error) {
      if (error instanceof DurableExecutionFenceError && error.id === EXECUTION_SUPERSEDED_ERROR_ID)
        return { ok: true };
      this.mastra.getLogger()?.warn('WorkflowEventProcessor.handle: durable execution delivery failed', { error });
      return { ok: false, retry: true };
    }
  }

  /**
   * Starts a step message's run load before its delivery verifies the run's ownership, so the two
   * overlap; the delivery's dispatch takes the load instead of reading again. The load only reads,
   * and it starts after the event was published, so it sees every write made before the publish.
   */
  #prefetchRun(event: Event): PrefetchedRun | undefined {
    if (!STEP_MESSAGES.has(event.type) || !event.data?.workflowId) return undefined;
    // Taken before the load starts, as the dispatch would: see isControlSubscriptionReady.
    const control = this.#controlAtDispatch(event.type);
    const storageVersion = storageVersionOf(event.data);
    const run = runInStorageScope(storageVersion, () => this.#loadRun(event.type, event.data, storageVersion));
    // A delivery that never dispatches drops the load, failed or not.
    run.catch(() => {});
    return { control, run };
  }

  #controlAtDispatch(type: string): ControlAtDispatch {
    return type === 'workflow.step.run'
      ? { ready: this.isControlSubscriptionReady(), missedAborts: this.missedControlAborts }
      : {};
  }

  /**
   * Deliveries one event gets before its run fails: the transport's
   * `maxDeliveryAttempts` when it is a finite number of at least 1, else
   * `DEFAULT_MAX_DELIVERY_ATTEMPTS`.
   */
  get #maxDeliveryAttempts(): number {
    const cap = this.mastra.pubsub.__rawBus().maxDeliveryAttempts;
    return typeof cap === 'number' && Number.isFinite(cap) && cap >= 1
      ? Math.floor(cap)
      : WorkflowEventProcessor.DEFAULT_MAX_DELIVERY_ATTEMPTS;
  }

  /**
   * Dispatches one delivery of `event` within its delivery budget. A delivery
   * past the budget (`#maxDeliveryAttempts`) is not dispatched: it fails the run, unless
   * the run already ended on a store with step guards, or it is a
   * `workflow.step.run` of a step that already finished, which is dropped or,
   * when the run still has to continue from the step's saved result,
   * dispatched once more to continue it. With `onWorkflowTerminal` set, a
   * `workflow.end` or `workflow.fail` delivery that failed in the callback, the
   * finish publication, or the cleanup after them is retried without spending
   * the budget.
   */
  async #handle(event: Event, prefetched?: PrefetchedRun): Promise<{ ok: true } | { ok: false; retry: boolean }> {
    const data = event.data as { workflowId?: unknown; runId?: unknown; executionGeneration?: unknown } | undefined;
    const workflowId = typeof data?.workflowId === 'string' ? data.workflowId : undefined;
    const runId = typeof data?.runId === 'string' ? data.runId : undefined;
    const internalEventGeneration =
      workflowId !== undefined && runId !== undefined
        ? this.mastra.__beginInternalWorkflowEvent(workflowId, runId)
        : undefined;
    let terminalEventHandled = false;
    const deliveryAttempt = this.#getDeliveryAttempt(event);
    const tracksTerminalCallbackAttempts = event.type === 'workflow.end' && !!this.onWorkflowTerminal;
    const terminalCallbackKey = tracksTerminalCallbackAttempts
      ? (event.id ?? JSON.stringify([workflowId ?? '', runId ?? '', data?.executionGeneration ?? '']))
      : undefined;
    try {
      if (typeof data?.executionGeneration !== 'string' || data.executionGeneration.length === 0) {
        this.mastra.getLogger()?.error('WorkflowEventProcessor.handle: dropping event without execution generation', {
          type: event.type,
          runId: event.runId,
          deliveryAttempt,
        });
        return { ok: false, retry: false };
      }

      if (terminalCallbackKey !== undefined) {
        if (
          this.#terminalCallbackAttempts.get(terminalCallbackKey) ===
          WorkflowEventProcessor.TERMINAL_CALLBACK_EXHAUSTED_SENTINEL
        ) {
          return { ok: false, retry: false };
        }
      }

      // If an earlier delivery of this event hit a deterministic
      // non-redeliverable failure and only failed to publish `workflow.fail`,
      // retry terminalization directly without re-running user callbacks.
      if (event.id && this.#pendingNonRedeliverableFailures.has(event.id)) {
        const pending = this.#pendingNonRedeliverableFailures.get(event.id)!;
        const result = await this.#publishTerminalFailure(event, deliveryAttempt, pending.error, pending.failRun);
        if (!result.retry) this.#pendingNonRedeliverableFailures.delete(event.id);
        return result;
      }

      // Once the transport-owned source budget is exhausted, later deliveries
      // may retry terminal failure publication only. This remains true when a
      // different worker or a new process receives the event because the broker
      // carries `deliveryAttempt` with the logical event.
      if (
        event.type !== 'workflow.fail' &&
        !tracksTerminalCallbackAttempts &&
        deliveryAttempt > this.#maxDeliveryAttempts
      ) {
        const decision =
          event.type === 'workflow.step.run'
            ? await runInStorageScope(storageVersionOf(event.data), () => this.#finishedDelivery(event))
            : 'run';
        if (decision === 'drop') return { ok: true };
        if (decision === 'run')
          return await this.#publishTerminalFailure(
            event,
            deliveryAttempt,
            new MastraError({
              id: 'MASTRA_WORKFLOW_EVENT_DELIVERY_EXHAUSTED',
              text: `Workflow event delivery budget exhausted for ${event.type}`,
              domain: ErrorDomain.MASTRA_WORKFLOW,
              category: ErrorCategory.SYSTEM,
            }),
          );
      }

      terminalEventHandled = (await this.#dispatch(event, prefetched, internalEventGeneration)) ?? false;
      if (terminalCallbackKey !== undefined) this.#terminalCallbackAttempts.delete(terminalCallbackKey);
      return { ok: true };
    } catch (err) {
      // Upstream #28054: a delivery the occurrence guard rejects as stale or already
      // completed is a duplicate; acknowledge it without rerunning or failing the run.
      if (err instanceof WorkflowTerminalDeliveryError) {
        // Neither spends nor resets the count, so processing failures between delivery failures still exhaust it.
        this.mastra
          .getLogger()
          ?.warn('Retrying workflow terminal delivery after a terminal delivery or cleanup failure', {
            type: event.type,
            runId: event.runId,
            error: err.cause,
          });
        return { ok: false, retry: true };
      }
      if (isWorkflowStaleSnapshotPersistError(err)) return { ok: true };
      if (isWorkflowStepConflictError(err) && (err.reason === 'stale' || err.reason === 'completed')) {
        return { ok: true };
      }
      const missingSnapshot = isWorkflowStepConflictError(err) && err.reason === 'missing';
      if (missingSnapshot && deliveryAttempt > 1) {
        // Nothing survives deletion to distinguish terminal cleanup from a lost live row.
        // Redelivery acknowledges either case; a first delivery must still fail the caller.
        this.mastra.getLogger()?.warn('Ignoring redelivered workflow step without a snapshot', {
          type: event.type,
          runId: event.runId,
          deliveryAttempt,
        });
        return { ok: true };
      }
      // Deterministic failures (e.g. a throwing user callback) would fail the
      // same way on every redelivery, so fail them on the first attempt (upstream #28215).
      let effectiveAttempt = deliveryAttempt;
      if (terminalCallbackKey !== undefined) {
        const nextAttempts = (this.#terminalCallbackAttempts.get(terminalCallbackKey) ?? 0) + 1;
        if (
          !this.#terminalCallbackAttempts.has(terminalCallbackKey) &&
          this.#terminalCallbackAttempts.size >= WorkflowEventProcessor.MAX_IN_PROCESS_FAILURE_TRACKERS
        ) {
          const oldest = this.#terminalCallbackAttempts.keys().next().value;
          if (oldest !== undefined) this.#terminalCallbackAttempts.delete(oldest);
        }
        this.#terminalCallbackAttempts.set(terminalCallbackKey, nextAttempts);
        effectiveAttempt = nextAttempts;
      }
      const nonRedeliverable = isNonRedeliverable(err);
      const exhausted = missingSnapshot || effectiveAttempt >= this.#maxDeliveryAttempts || nonRedeliverable;
      this.mastra.getLogger()?.error('WorkflowEventProcessor.handle: error processing event', {
        type: event.type,
        runId: event.runId,
        deliveryAttempt,
        maxDeliveryAttempts: this.#maxDeliveryAttempts,
        phase: exhausted ? 'terminalizing' : 'source-retry',
        error: err,
      });

      // A terminal event must never recursively publish another
      // `workflow.fail`. Keep asking the transport to redeliver the existing
      // event so terminalization can recover when its dependency does.
      if (event.type === 'workflow.fail') {
        return { ok: false, retry: true };
      }

      if (!exhausted) {
        return { ok: false, retry: true };
      }

      const terminalError = getErrorFromUnknown(err instanceof RunFailure ? err.error : err);
      const failRun = err instanceof RunFailure ? err.run : undefined;
      const result = await this.#publishTerminalFailure(event, deliveryAttempt, terminalError, failRun);
      if (terminalCallbackKey !== undefined && !result.retry) {
        this.#terminalCallbackAttempts.set(
          terminalCallbackKey,
          WorkflowEventProcessor.TERMINAL_CALLBACK_EXHAUSTED_SENTINEL,
        );
      }
      if (nonRedeliverable && result.retry && event.id) {
        if (
          !this.#pendingNonRedeliverableFailures.has(event.id) &&
          this.#pendingNonRedeliverableFailures.size >= WorkflowEventProcessor.MAX_IN_PROCESS_FAILURE_TRACKERS
        ) {
          const oldest = this.#pendingNonRedeliverableFailures.keys().next().value;
          if (oldest !== undefined) this.#pendingNonRedeliverableFailures.delete(oldest);
        }
        this.#pendingNonRedeliverableFailures.set(event.id, { error: terminalError, failRun });
      }
      return result;
    } finally {
      if (internalEventGeneration !== undefined) {
        this.mastra.__endInternalWorkflowEvent(workflowId!, runId!, internalEventGeneration, terminalEventHandled);
      }
    }
  }

  /**
   * Normalize transport delivery metadata without letting malformed values
   * reset the source-execution budget. Missing metadata and Google Pub/Sub's
   * documented `0` sentinel mean "not tracked" and use the first-delivery
   * fallback; other invalid metadata fails closed as exhausted.
   */
  #getDeliveryAttempt(event: Event): number {
    if (event.deliveryAttempt === undefined || event.deliveryAttempt === 0) return 1;
    if (Number.isSafeInteger(event.deliveryAttempt) && event.deliveryAttempt >= 1) {
      return event.deliveryAttempt;
    }

    this.mastra.getLogger()?.warn('WorkflowEventProcessor.handle: invalid deliveryAttempt', {
      type: event.type,
      runId: event.runId,
      deliveryAttempt: event.deliveryAttempt,
      fallback: 'exhausted',
    });
    return this.#maxDeliveryAttempts + 1;
  }

  /**
   * Publish the terminal workflow failure. A publication error remains
   * retryable so the broker retains the source event; later deliveries enter
   * this method directly and never re-run source workflow dispatch.
   */
  async #publishTerminalFailure(
    event: Event,
    deliveryAttempt: number,
    error: Error,
    failRun?: FailureRun,
  ): Promise<{ ok: false; retry: boolean }> {
    const workflowData = failRun ?? (event.data as Omit<ProcessorArgs, 'workflow'> | undefined);
    if (!workflowData?.workflowId || !workflowData.runId) {
      this.mastra
        .getLogger()
        ?.error('WorkflowEventProcessor.handle: cannot terminalize event without workflow identity', {
          type: event.type,
          runId: event.runId,
          deliveryAttempt,
        });
      return { ok: false, retry: false };
    }

    let currentState: WorkflowRunState | null | undefined;
    let hasWorkflowsStore = false;
    try {
      const workflowsStore = await this.mastra.getStorage()?.getStore('workflows');
      if (workflowsStore) {
        hasWorkflowsStore = true;
        currentState = await workflowsStore.loadWorkflowSnapshot({
          workflowName: workflowData.workflowId,
          runId: workflowData.runId,
        });
      }
    } catch (stateError) {
      this.mastra.getLogger()?.error('WorkflowEventProcessor.handle: failed to verify run before terminalization', {
        type: event.type,
        runId: event.runId,
        deliveryAttempt,
        phase: 'terminalization-state-check',
        error: stateError,
      });
      return { ok: false, retry: true };
    }

    // A missing snapshot is not evidence that the delivery is stale. Preserve
    // the broker delivery so a later attempt can observe the snapshot or a
    // downstream durable journal can admit the event. Acknowledging here would
    // discard the only retained copy before either recovery path exists.
    if (hasWorkflowsStore && !currentState) {
      this.mastra.getLogger()?.warn('WorkflowEventProcessor.handle: run snapshot missing before terminalization', {
        type: event.type,
        runId: event.runId,
        deliveryAttempt,
        phase: 'terminalization-state-check',
      });
      return { ok: false, retry: true };
    }

    if (!workflowData.executionGeneration) {
      this.mastra.getLogger()?.error('WorkflowEventProcessor.handle: dropping terminal event without generation', {
        type: event.type,
        runId: event.runId,
        deliveryAttempt,
      });
      return { ok: false, retry: false };
    }

    if (currentState?.executionGeneration && currentState.executionGeneration !== workflowData.executionGeneration) {
      this.mastra.getLogger()?.debug?.('WorkflowEventProcessor.handle: skipping stale terminal generation', {
        type: event.type,
        runId: event.runId,
        deliveryAttempt,
        currentExecutionGeneration: currentState.executionGeneration,
        incomingExecutionGeneration: workflowData.executionGeneration,
      });
      return { ok: false, retry: false };
    }

    // A delayed exhausted delivery must not overwrite a run that completed,
    // failed, or was canceled through a newer event.
    if (currentState && !WorkflowEventProcessor.TERMINALIZABLE_RUN_STATUSES.has(currentState.status)) {
      this.mastra.getLogger()?.debug?.('WorkflowEventProcessor.handle: skipping stale terminal failure', {
        type: event.type,
        runId: event.runId,
        deliveryAttempt,
        runStatus: currentState.status,
      });
      return { ok: false, retry: false };
    }

    try {
      const executionGeneration = requireWorkflowExecutionGeneration(
        workflowData.executionGeneration,
        `Evented workflow terminal failure ${workflowData.workflowId}/${workflowData.runId}`,
      );
      await runInStorageScope(storageVersionOf(event.data), async () => {
        if (failRun) {
          await this.#pubsub.publish('workflows', { type: 'workflow.fail', runId: failRun.runId, data: failRun });
          return;
        }
        await this.errorWorkflow(
          {
            ...workflowData,
            executionGeneration,
            lifecycleResumeAttempt: workflowData.lifecycleResumeAttempt ?? currentState?.lifecycleResumeAttempt ?? 0,
            lifecycleStepStates: mergeWorkflowStepLifecycleStates(
              workflowData.lifecycleStepStates,
              currentState?.executionGeneration === executionGeneration ? currentState.lifecycleStepStates : undefined,
            ),
          },
          error,
        );
      });
      this.#publishedFailures.add(event);
      return { ok: false, retry: false };
    } catch (terminalError) {
      this.mastra
        .getLogger()
        ?.error('WorkflowEventProcessor.handle: failed to publish workflow.fail after retry exhaustion', {
          type: event.type,
          runId: event.runId,
          deliveryAttempt,
          phase: 'terminalization-pending',
          error: terminalError,
        });
      return { ok: false, retry: true };
    }
  }

  /**
   * @deprecated prefer {@link WorkflowEventProcessor.handle}, which returns a
   * structured result instead of relying on an ack callback. Kept as a thin
   * wrapper so existing pull-mode call sites continue to work.
   */
  async process(event: Event, ack?: () => Promise<void>) {
    const result = await this.handle(event);
    if (result.ok || !result.retry) {
      try {
        await ack?.();
      } catch (e) {
        this.mastra.getLogger()?.error('Error acking event', e);
      }
    }
  }

  /**
   * PF-6182: a top-level start or resume dropped before admission (another
   * generation claimed the run, or the run was canceled, for example by
   * account erasure) runs nothing. Its caller still settles, as it does when
   * admission itself refuses it.
   */
  async #settleDroppedAdmission(
    type: string,
    data: Omit<ProcessorArgs, 'workflow'>,
    executionGeneration: string,
  ): Promise<void> {
    if ((type !== 'workflow.start' && type !== 'workflow.resume') || data.parentWorkflow) return;
    await this.publishSupersededAdmission(
      data.workflowId,
      data.runId,
      executionGeneration,
      data.lifecycleResumeAttempt ?? 0,
    );
  }

  async #dispatch(event: Event, prefetched?: PrefetchedRun, internalWorkflowRegistrationGeneration?: number) {
    const storageVersion = storageVersionOf(event.data);
    return runInStorageScope(
      storageVersion,
      () => this.#dispatchInScope(event, storageVersion, prefetched, internalWorkflowRegistrationGeneration),
      data => this.#pastLastEntry(data),
      data => this.#stampedStepIdOf(data),
    );
  }

  /** The step whose stamp a step message with `data` carries (see `#stampedStepId`), resolved here. */
  #stampedStepIdOf(data: Record<string, any>): string | undefined {
    try {
      const workflow = this.#resolveLiveWorkflow(data as ProcessorArgs);
      return workflow ? this.#stampedStepId(workflow, data.executionPath) : undefined;
    } catch {
      return undefined;
    }
  }

  /**
   * The step a step message at `executionPath` claims and completes, whose occurrence stamp the
   * sender keeps on storage v2. None for a foreach: its iterations are not guarded, and the stamp
   * would land on the aggregate record.
   */
  #stampedStepId(workflow: Workflow, executionPath: number[] | undefined): string | undefined {
    if (!executionPath?.length) return undefined;
    let entry = workflow.stepGraph[executionPath[0]!];
    if (entry?.type === 'parallel' || entry?.type === 'conditional') entry = entry.steps[executionPath[1]!];
    if (!entry || entry.type === 'foreach') return undefined;
    return getStepId(workflow, executionPath) ?? undefined;
  }

  /**
   * Puts the stamp the sender of a v2 step message held for its own step back on that step's
   * record, so the step guards compare the sender's stamp with the stored one, as on v1. The
   * record is replaced, not edited: it is shared with the loaded run.
   */
  #restoreSentStamp(workflow: Workflow, workflowData: Omit<ProcessorArgs, 'workflow'>, sentStartedBy: unknown) {
    const sent = sentStartedBy !== undefined ? sentStartedBy : workflowData.parentContext?.startedBy;
    if (sent !== null && typeof sent !== 'string') return;
    const stepId = this.#stampedStepId(workflow, workflowData.executionPath);
    const record = stepId === undefined ? undefined : workflowData.stepResults?.[stepId];
    if (!record || isStepResultStub(record)) return;
    workflowData.stepResults[stepId!] = {
      ...record,
      metadata: { ...record.metadata, startedBy: sent ?? undefined },
    } as StepResult<any, any, any, any>;
  }

  /** Whether a step run with `data` ends its run, or `undefined` when its workflow can't be resolved here. */
  #pastLastEntry(data: Record<string, any>): boolean | undefined {
    try {
      const workflow = this.#resolveLiveWorkflow(data as ProcessorArgs);
      return workflow ? isPastLastEntry(workflow.stepGraph, data.executionPath) : undefined;
    } catch {
      return undefined;
    }
  }

  /**
   * The run as stored. A v2 step message's dispatch loads the run's earlier successful steps as
   * stubs (see `stubStepResult`), and `#hydrateEntrySteps` loads the ones its handler reads.
   */
  async #loadRun(type: string, data: Record<string, any>, storageVersion: 1 | 2) {
    if (STEP_MESSAGES.has(type)) {
      if (storageVersion === 2) {
        const summary = await this.#runStorage(data.workflowId, data.runId).loadForResume({ wait: false });
        if (summary) return summary;
      } else {
        // A step message's handler reads and writes the run through its event's storage version, so
        // the run is in that version's table. Searching only there saves a v2 lookup per delivery.
        return this.#runStorage(data.workflowId, data.runId).loadFull();
      }
    }
    return this.loadData({ workflowId: data.workflowId, runId: data.runId });
  }

  /**
   * Loads the stubbed results of a step message's entry: the steps its handler reads (the step's
   * own result, a foreach's items, a parallel block's branches). A branch's own messages read only
   * that branch: its step end loads its siblings as of its write. Step code reads any other step
   * through `getStepResultAsync`; published events drop stubs, and retiring a predecessor writes
   * the stored result its stub stands for (see `scopedPubSub`, `scopedRunStorage`).
   */
  async #hydrateEntrySteps(
    workflow: Workflow,
    {
      workflowId,
      runId,
      executionPath,
      stepResults,
    }: Pick<ProcessorArgs, 'workflowId' | 'runId' | 'executionPath' | 'stepResults'>,
  ) {
    const [index, branch] = executionPath ?? [];
    const entry = index === undefined ? undefined : workflow.stepGraph[index];
    if (!entry || !stepResults) return;
    const branchEntry =
      (entry.type === 'parallel' || entry.type === 'conditional') && branch !== undefined
        ? entry.steps[branch]
        : undefined;
    const runStorage = this.#runStorage(workflowId, runId);
    await hydrateStepResults(
      { runId, loadSteps: ids => runStorage.loadSteps(ids) },
      stepResults,
      getStepIds(branchEntry ?? entry),
    );
  }

  async #dispatchInScope(
    event: Event,
    storageVersion: 1 | 2,
    prefetched?: PrefetchedRun,
    internalWorkflowRegistrationGeneration?: number,
  ) {
    const { type } = event;
    let { data } = event;

    // Taken before the state load below: see isControlSubscriptionReady.
    const control = prefetched?.control ?? this.#controlAtDispatch(type);

    const currentState = await (prefetched?.run ?? this.#loadRun(type, data, storageVersion));
    if (type === 'workflow.step.run') control.storedRun = currentState ?? null;
    if (storageVersion === 2) {
      data = hydrateEventData(type, data, currentState);
    }
    const { sentStartedBy, ...eventData } = data as Record<string, any>;
    const incomingWorkflowData = { ...(eventData as Omit<ProcessorArgs, 'workflow'>), eventId: event.id };
    const executionGeneration = requireWorkflowExecutionGeneration(
      incomingWorkflowData.executionGeneration,
      `Evented workflow dispatch ${incomingWorkflowData.workflowId}/${incomingWorkflowData.runId}`,
    );
    if (currentState?.executionGeneration && currentState.executionGeneration !== executionGeneration) {
      this.mastra.getLogger()?.debug?.('WorkflowEventProcessor.handle: skipping stale execution generation', {
        type,
        runId: incomingWorkflowData.runId,
        currentExecutionGeneration: currentState.executionGeneration,
        incomingExecutionGeneration: executionGeneration,
      });
      await this.#settleDroppedAdmission(type, incomingWorkflowData, executionGeneration);
      return false;
    }
    const workflowData: Omit<ProcessorArgs, 'workflow'> = {
      ...incomingWorkflowData,
      executionGeneration,
      lifecycleIncomingStepStates: mergeWorkflowStepLifecycleStates(
        incomingWorkflowData.lifecycleStepStates,
        undefined,
      ),
      lifecycleAttemptBaselineCaptured: true,
      lifecycleResumeAttempt: incomingWorkflowData.lifecycleResumeAttempt ?? currentState?.lifecycleResumeAttempt ?? 0,
      lifecycleStepStates: mergeWorkflowStepLifecycleStates(
        incomingWorkflowData.lifecycleStepStates,
        currentState?.executionGeneration === executionGeneration ? currentState.lifecycleStepStates : undefined,
      ),
    };

    // Cancellation is monotonic. A delayed or duplicated cancel delivery must
    // never rewrite a success/failure outcome (or emit a contradictory
    // terminal lifecycle event) after the run has already completed.
    //
    // An already-canceled row is the exception: the durable cancellation may
    // have been recorded by a direct state update (another process, or a
    // cancel that landed mid-claim before this run adopted the lineage), so
    // no workflow.end was ever published for it. Letting the event through to
    // endWorkflow republishes the finish event that awaiting executions —
    // restart()/timeTravel() callers subscribed on workflows-finish — need to
    // resolve, and endWorkflow suppresses every other combination itself.
    if (
      type === 'workflow.cancel' &&
      currentState &&
      WorkflowEventProcessor.TERMINAL_CHILD_RUN_STATUSES.has(currentState.status) &&
      currentState.status !== 'canceled'
    ) {
      return false;
    }

    if (currentState?.status === 'canceled' && type !== 'workflow.end' && type !== 'workflow.cancel') {
      await this.#settleDroppedAdmission(type, incomingWorkflowData, executionGeneration);
      return false;
    }

    if (type.startsWith('workflow.user-event.')) {
      const userEventWorkflow = this.#tryResolveWorkflow(workflowData.workflowId);
      if (!userEventWorkflow) {
        // Workflow no longer registered (e.g. deleted from code). Treat as a
        // terminal failure rather than throwing — otherwise the transport
        // would redeliver this event indefinitely.
        await this.errorWorkflow(
          workflowData,
          new MastraError({
            id: 'MASTRA_WORKFLOW',
            text: `Workflow not found: ${workflowData.workflowId}`,
            domain: ErrorDomain.MASTRA_WORKFLOW,
            category: ErrorCategory.SYSTEM,
          }),
        );
        return false;
      }
      await processWorkflowWaitForEvent(
        {
          ...workflowData,
          workflow: userEventWorkflow,
        },
        {
          pubsub: this.#pubsub,
          eventName: type.split('.').slice(2).join('.'),
          currentState: currentState!,
        },
      );
      return false;
    }

    const workflow = this.#resolveLiveWorkflow(workflowData);

    // A step event that reaches a run that already ended, e.g. reclaimed by the broker from a
    // worker that stopped before acking it, must not advance the run.
    if (
      (type === 'workflow.step.end' || type === 'workflow.step.run') &&
      hasRunEnded(currentState) &&
      !isRunEndingEvent(type, workflowData.executionPath, currentState, workflow?.stepGraph)
    ) {
      this.mastra.getLogger()?.warn('Dropping a step event: the run already ended', {
        type,
        workflowId: workflowData.workflowId,
        runId: workflowData.runId,
        eventId: event.id,
        executionPath: workflowData.executionPath,
        storedStatus: currentState.status,
        storedActivePaths: currentState.activePaths,
        deliveryAttempt: event.deliveryAttempt,
      });
      return;
    }

    if (!workflow) {
      // For terminal/cleanup events (`workflow.fail`, `workflow.end`,
      // `workflow.cancel`), we deliberately keep dispatching with
      // `workflow=undefined` so the processors can finish their cleanup work
      // (persist final state, notify parent workflow, publish to
      // workflows-finish). Republishing `workflow.fail` here would loop
      // forever because the redelivered event would hit this same branch.
      if (type === 'workflow.fail' || type === 'workflow.end' || type === 'workflow.cancel') {
        // fall through to switch below with workflow=undefined
      } else {
        await this.errorWorkflow(
          workflowData,
          new MastraError({
            id: 'MASTRA_WORKFLOW',
            text: `Workflow not found: ${workflowData.workflowId}`,
            domain: ErrorDomain.MASTRA_WORKFLOW,
            category: ErrorCategory.SYSTEM,
          }),
        );
        return false;
      }
    }

    if (type === 'workflow.start' && workflow && !(await this.#ensureScheduledDefinitionMatches(data, workflow))) {
      return false;
    }

    // Scheduled fires for default-engine workflows run in-process, the same way
    // a direct `run.start()` does. This must happen before the watch publish
    // below: the default engine streams on its own run-scoped pubsub, so an
    // evented `workflow-start` here would never be followed by a finish event.
    const scheduleTrigger = (data as { scheduleTrigger?: ScheduledWorkflowTrigger } | undefined)?.scheduleTrigger;
    if (
      type === 'workflow.start' &&
      workflow?.engineType === 'default' &&
      !workflowData.parentWorkflow &&
      scheduleTrigger
    ) {
      await this.#runScheduledDefaultWorkflow(workflow, workflowData, scheduleTrigger, currentState);
      return false;
    }

    // Before anything of the start is seen: a start the caller already settled as failed is dropped whole.
    if (
      type === 'workflow.start' &&
      workflow &&
      !workflowData.parentWorkflow &&
      !workflowData.restart &&
      !workflowData.timeTravel &&
      !(await this.#admitStart(workflowData.workflowId, workflowData.runId, event.id, executionGeneration))
    ) {
      return false;
    }

    // For the cleanup-path events (`workflow.fail`/`workflow.end`/
    // `workflow.cancel`) we may have fallen through above with no resolved
    // workflow. The processors for those events tolerate `workflow=undefined`
    // (they rely on optional chaining / persisted state), so we cast here to
    // avoid widening the shared `ProcessorArgs.workflow` type across the
    // hundreds of usage sites in this file.
    const workflowArg = workflow as Workflow;

    if (storageVersion === 2 && workflow && STEP_MESSAGES.has(type)) {
      await this.#hydrateEntrySteps(workflow, workflowData);
      this.#restoreSentStamp(workflow, workflowData, sentStartedBy);
    }

    switch (type) {
      case 'workflow.cancel':
        await this.processWorkflowCancel({
          workflow: workflowArg,
          ...workflowData,
        });
        break;
      case 'workflow.start':
        await this.processWorkflowStart({
          workflow: workflowArg,
          ...workflowData,
          lifecycleStartKind: 'start',
        });
        break;
      case 'workflow.resume':
        await this.processWorkflowStart({
          workflow: workflowArg,
          ...workflowData,
          lifecycleStartKind: 'resume',
        });
        break;
      case 'workflow.end':
        await this.processWorkflowEnd({
          workflow: workflowArg,
          ...workflowData,
          internalWorkflowRegistrationGeneration,
        });
        break;
      case 'workflow.step.end':
        await this.processWorkflowStepEnd({
          workflow: workflowArg,
          ...workflowData,
        });
        break;
      case 'workflow.step.run':
        await this.processWorkflowStepRun(
          {
            workflow: workflowArg,
            ...workflowData,
          },
          control,
        );
        break;
      case 'workflow.suspend':
        await this.processWorkflowSuspend({
          workflow: workflowArg,
          ...workflowData,
        });
        break;
      case 'workflow.fail':
        await this.processWorkflowFail({
          workflow: workflowArg,
          ...workflowData,
          internalWorkflowRegistrationGeneration,
        });
        break;
      default:
        break;
    }
    return type === 'workflow.end' || type === 'workflow.fail';
  }
}
