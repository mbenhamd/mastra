import type { StepResult, WorkflowRunState } from '../workflows';

// NOTE: This merge logic is duplicated in stores/convex/src/server/workflow-snapshot.ts
// for the Convex server runtime. Keep both copies in sync.
const PENDING_MARKER_KEY = '__mastra_pending__';
const FOREACH_QUEUED_MARKER_KEY = '__mastra_foreach_queued__';

function isPendingMarker(val: unknown): boolean {
  return (
    val !== null &&
    typeof val === 'object' &&
    Object.prototype.hasOwnProperty.call(val, PENDING_MARKER_KEY) &&
    (val as Record<string, unknown>)[PENDING_MARKER_KEY] === true &&
    Object.keys(val).length === 1
  );
}

// Suspended forEach iteration results may come from multiple engines. Treat
// StepResult-shaped suspended entries as resettable without relying only on
// evented __workflow_meta, but avoid matching plain user outputs with only
// status/payload fields.
function isSuspendedStepResult(val: unknown): boolean {
  const result = val as Record<string, unknown> | null;

  return (
    val !== null &&
    typeof val === 'object' &&
    'status' in val &&
    result?.status === 'suspended' &&
    ('suspendPayload' in val || 'suspendedAt' in val)
  );
}

function canResetWithPendingMarker(val: unknown, iterationResult: unknown): boolean {
  if (val == null || isPendingMarker(val)) {
    return true;
  }

  // A queued slot may also carry the nested child run id a restart reuses (upstream #26368).
  if (
    isRecord(val) &&
    Object.hasOwn(val, FOREACH_QUEUED_MARKER_KEY) &&
    val[FOREACH_QUEUED_MARKER_KEY] === true &&
    Object.keys(val).every(
      key => key === FOREACH_QUEUED_MARKER_KEY || (key === 'nestedRunId' && typeof val.nestedRunId === 'string'),
    )
  ) {
    return true;
  }

  // Public outputs may themselves contain status: 'failed'. Only engine-owned
  // iteration progress can authorize resetting a failed coordinate.
  return isSuspendedStepResult(val) || (isRecord(iterationResult) && iterationResult.status === 'failed');
}

function isRecord(value: unknown): value is Record<string, any> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function mergeForeachProgress(
  existingResult: Record<string, any>,
  incomingResult: Record<string, any>,
  stepOutput: unknown[],
): Record<string, any> | undefined {
  const existingMeta = existingResult.suspendPayload?.__workflow_meta;
  const incomingMeta = incomingResult.suspendPayload?.__workflow_meta;
  const existingOutput = existingMeta?.foreachOutput;
  const incomingOutput = incomingMeta?.foreachOutput;
  if (
    (!Array.isArray(existingOutput) && !isRecord(existingOutput)) ||
    (!Array.isArray(incomingOutput) && !isRecord(incomingOutput))
  ) {
    return undefined;
  }

  const mergedOutput: Record<string, any> = Array.isArray(existingOutput)
    ? existingOutput.slice()
    : { ...existingOutput };
  if (Array.isArray(existingOutput) && Array.isArray(incomingOutput)) {
    mergedOutput.length = Math.max(mergedOutput.length, incomingOutput.length);
  }
  for (const [index, incoming] of Object.entries(incomingOutput)) {
    // Sparse arrays acquire null placeholders when serialized by a store.
    if (incoming == null) continue;
    const existing = mergedOutput[index];
    const isRetrySuspension =
      existing?.status === 'failed' &&
      existingResult.output[index] === null &&
      isSuspendedStepResult(incomingResult.output[index]);
    // A copied suspension from a stale sibling write must not replace a
    // terminal coordinate. An admitted failed retry can explicitly suspend again.
    if (isSuspendedStepResult(incoming) && existing && !isSuspendedStepResult(existing) && !isRetrySuspension) continue;
    mergedOutput[index] = incoming;
  }
  for (const [index, iteration] of Object.entries(mergedOutput)) {
    // Propagated maps contain only the remaining suspensions. A completed
    // public output retires its old suspension; pending/queued outputs do not.
    if (isSuspendedStepResult(iteration) && !canResetWithPendingMarker(stepOutput[Number(index)], undefined)) {
      delete mergedOutput[index];
    }
  }
  return {
    ...existingResult.suspendPayload,
    ...incomingResult.suspendPayload,
    __workflow_meta: {
      ...existingMeta,
      ...incomingMeta,
      foreachOutput: mergedOutput,
    },
  };
}

/**
 * Whether `snapshot` is exactly `createEmptyWorkflowSnapshot(runId)` apart from
 * its (numeric) `timestamp`: the content-free snapshot a retained fence
 * handoff keeps.
 */
export function isEmptyWorkflowSnapshot(snapshot: unknown, runId: string): boolean {
  if (snapshot === null || typeof snapshot !== 'object') return false;
  const { timestamp, ...rest } = snapshot as Record<string, unknown>;
  // A handoff accepts any JSON object, so the excluded timestamp must itself
  // carry no content.
  if (typeof timestamp !== 'number' || !Number.isFinite(timestamp)) return false;
  const { timestamp: _emptyTimestamp, ...empty } = createEmptyWorkflowSnapshot(runId) as unknown as Record<
    string,
    unknown
  >;
  const keys = Object.keys(empty);
  return (
    Object.keys(rest).length === keys.length &&
    keys.every(key => Object.hasOwn(rest, key) && JSON.stringify(rest[key]) === JSON.stringify(empty[key]))
  );
}

export function createEmptyWorkflowSnapshot(runId: string): WorkflowRunState {
  return {
    context: {},
    activePaths: [],
    activeStepsPath: {},
    timestamp: Date.now(),
    suspendedPaths: {},
    resumeLabels: {},
    serializedStepGraph: [],
    value: {},
    waitingPaths: {},
    status: 'pending',
    runId,
  } as WorkflowRunState;
}

/** @internal Preserves a valid logical workflow clock across a storage-clock final-state write. */
export function validateWorkflowSnapshotTimestampForFinalState(timestamp: unknown, now: number): number {
  if (!Number.isSafeInteger(timestamp) || (timestamp as number) < 0 || !Number.isSafeInteger(now) || now < 0) {
    throw new TypeError('Workflow snapshot and storage timestamps must be non-negative safe integers');
  }
  return Math.max(timestamp as number, now);
}

/**
 * A step's stored result with a new write of it merged in: per element when both outputs are
 * arrays (foreach iterations written one at a time, or pending markers resetting elements),
 * otherwise the new result. A failed foreach keeps its first failure. Foreach child run ids from
 * both are kept.
 */
export function mergeStepResult(
  existingResult: StepResult<any, any, any, any> | undefined,
  result: StepResult<any, any, any, any>,
): StepResult<any, any, any, any> {
  const failedResult = existingResult?.status === 'failed' ? existingResult : undefined;
  let merged = result;
  if (
    existingResult &&
    typeof existingResult === 'object' &&
    'output' in existingResult &&
    Array.isArray(existingResult.output) &&
    result &&
    typeof result === 'object' &&
    'output' in result &&
    Array.isArray(result.output)
  ) {
    const existingOutput = existingResult.output as unknown[];
    const newOutput = result.output as unknown[];
    const mergedOutput = [...existingOutput];
    const hasPendingMarker = newOutput.some(isPendingMarker);
    for (let i = 0; i < Math.max(existingOutput.length, newOutput.length); i++) {
      if (i < newOutput.length) {
        const newVal = newOutput[i];
        if (isPendingMarker(newVal)) {
          if (
            i >= existingOutput.length ||
            canResetWithPendingMarker(
              existingOutput[i],
              existingResult.suspendPayload?.__workflow_meta?.foreachOutput?.[i],
            )
          ) {
            mergedOutput[i] = null;
          }
        } else if (newVal !== null && newVal !== undefined && !hasPendingMarker) {
          mergedOutput[i] = newVal;
        } else if (i >= existingOutput.length) {
          mergedOutput[i] = null;
        }
      }
    }
    merged = {
      ...existingResult,
      // Pending-marker writes are reset commands built from an earlier snapshot,
      // so keep existing step-level fields and ignore sibling values they carry.
      ...(hasPendingMarker ? {} : (result as any)),
      output: mergedOutput,
    };
    if (!hasPendingMarker) {
      const mergedSuspendPayload = mergeForeachProgress(existingResult, result as any, mergedOutput);
      if (mergedSuspendPayload) merged.suspendPayload = mergedSuspendPayload;
    }
    // A failed foreach stays failed with its first failure. Siblings settling from a read taken
    // before the failure landed would otherwise flip it back to running, and a later failure
    // would replace the error (and the failed index) the run fails with. Once all retried items
    // succeed and the foreach itself settles as `success`, allow the completion write to win.
    if (failedResult && result.status !== 'success') {
      const failedIndex = failedResult.metadata?.foreachFailedIndex;
      merged = {
        ...merged,
        status: 'failed',
        error: failedResult.error,
        endedAt: failedResult.endedAt,
        ...(failedIndex !== undefined ? { metadata: { ...merged.metadata, foreachFailedIndex: failedIndex } } : {}),
      } as StepResult<any, any, any, any>;
    }
  }

  // Concurrent child starts and completions carry partial/stale foreach metadata.
  // Preserve the durable identity of every sibling, not just the last writer's child.
  if (existingResult?.metadata?.foreachNestedRunIds || result.metadata?.foreachNestedRunIds) {
    merged = {
      ...merged,
      metadata: {
        ...merged.metadata,
        foreachNestedRunIds: {
          ...existingResult?.metadata?.foreachNestedRunIds,
          ...merged.metadata?.foreachNestedRunIds,
        },
      },
    };
  }
  return merged;
}

/**
 * Merges `result` into `snapshot` in place and returns `snapshot.context` itself, not a copy: the
 * SQL stores only write the snapshot, so a store that hands the context out must copy it.
 */
export function mergeWorkflowStepResult({
  snapshot,
  stepId,
  result,
  requestContext,
  state,
}: {
  snapshot: WorkflowRunState;
  stepId: string;
  result: StepResult<any, any, any, any>;
  requestContext: Record<string, any>;
  state?: Record<string, any>;
}): Record<string, StepResult<any, any, any, any>> {
  if (!snapshot?.context) {
    throw new Error(`Snapshot context not found for runId ${snapshot?.runId}`);
  }

  const existingDescriptor = Object.getOwnPropertyDescriptor(snapshot.context, stepId);
  const existingResult =
    existingDescriptor?.enumerable && 'value' in existingDescriptor ? existingDescriptor.value : undefined;
  Object.defineProperty(snapshot.context, stepId, {
    configurable: true,
    enumerable: true,
    writable: true,
    value: mergeStepResult(existingResult, result),
  });

  if (state !== undefined) {
    (snapshot.context as Record<string, unknown>).__state = state;
  }

  snapshot.requestContext = { ...snapshot.requestContext, ...requestContext };
  return snapshot.context;
}
