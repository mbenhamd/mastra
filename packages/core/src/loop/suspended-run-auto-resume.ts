/**
 * The `autoResumeSuspendedTools` a suspended agentic-loop run executed its latest segment with: the value persisted
 * with its most recent suspension. A resume can override the run's setting, so a resume in another process (or after
 * a restart) that leaves the option out keeps the latest one, not the one the first parked tool call recorded.
 * (#30190)
 *
 * Each tool call that suspends persists the segment's value in its own suspend payload, with its `suspendedAt`.
 * Tool calls that suspend side by side keep one record each, under `__workflow_meta.foreachOutput` or as the step's
 * `output`. The step's own suspend payload mirrors only the first suspended call, so a step with per-call records is
 * read through those records. A per-call record is read through its own payload first: on the evented engine its
 * `output` can hold stale copies of its siblings' records from before it was resumed. A snapshot written before the
 * value was persisted has none, and this returns `undefined`.
 */
export function findLatestSuspendedAutoResume(snapshot: unknown): boolean | undefined {
  let latest: { at: number; value: boolean } | undefined;
  /** Records the values persisted at or under `entry`; whether it found one. */
  const visit = (entry: unknown, isToolCall: boolean): boolean => {
    if (!isRecord(entry) || entry.status !== 'suspended') return false;
    const suspendPayload = isRecord(entry.suspendPayload) ? entry.suspendPayload : undefined;
    const value = suspendPayload?.__autoResumeSuspendedTools;
    const record = () => {
      if (typeof value !== 'boolean') return false;
      const at = typeof entry.suspendedAt === 'number' ? entry.suspendedAt : 0;
      if (!latest || at >= latest.at) latest = { at, value };
      return true;
    };
    if (isToolCall) return record();
    const meta = isRecord(suspendPayload?.__workflow_meta) ? suspendPayload.__workflow_meta : undefined;
    const perCall = Array.isArray(meta?.foreachOutput)
      ? meta.foreachOutput
      : isRecord(meta?.foreachOutput)
        ? Object.values(meta.foreachOutput)
        : Array.isArray(entry.output)
          ? entry.output
          : undefined;
    let hasSuspendedPerCall = false;
    let found = false;
    for (const call of perCall ?? []) {
      if (isRecord(call) && call.status === 'suspended') hasSuspendedPerCall = true;
      found = visit(call, true) || found;
    }
    // The step's own payload is read only when there are no suspended per-call records (on the evented engine,
    // the step-level payload can still mirror an earlier sibling after that sibling has finished).
    return found || (!hasSuspendedPerCall && record());
  };
  const context = isRecord(snapshot) && isRecord(snapshot.context) ? snapshot.context : undefined;
  for (const step of Object.values(context ?? {})) visit(step, false);
  return latest?.value;
}

export interface SuspendedAutoResumeEntry {
  toolCallId: string;
  token: string;
}

/**
 * Per-call suspension fingerprints (`toolCallId`, `suspendedAt`, persisted `__autoResumeSuspendedTools`)
 * currently parked in `snapshot`. Used to distinguish untouched pending siblings from a newer suspension
 * persisted by another segment or host. (#30190)
 */
export function listSuspendedAutoResumeEntries(snapshot: unknown): SuspendedAutoResumeEntry[] {
  const entries: SuspendedAutoResumeEntry[] = [];
  const resumeLabels = isRecord(snapshot) && isRecord(snapshot.resumeLabels) ? snapshot.resumeLabels : undefined;
  const findLabelForStep = (stepKey: string): string | undefined => {
    if (!resumeLabels) return undefined;
    const matching = Object.entries(resumeLabels).filter(([, target]) => isRecord(target) && target.stepId === stepKey);
    return matching.length === 1 ? matching[0]![0] : undefined;
  };
  const visit = (entry: unknown, isToolCall: boolean, fallbackId: string): boolean => {
    if (!isRecord(entry) || entry.status !== 'suspended') return false;
    const suspendPayload = isRecord(entry.suspendPayload) ? entry.suspendPayload : undefined;
    const meta = isRecord(suspendPayload?.__workflow_meta) ? suspendPayload.__workflow_meta : undefined;
    const perCall = Array.isArray(meta?.foreachOutput)
      ? meta.foreachOutput
      : isRecord(meta?.foreachOutput)
        ? Object.values(meta.foreachOutput)
        : Array.isArray(entry.output)
          ? entry.output
          : undefined;
    const record = () => {
      const approval = isRecord(suspendPayload?.requireToolApproval) ? suspendPayload.requireToolApproval : undefined;
      const toolCallId =
        (typeof approval?.toolCallId === 'string' && approval.toolCallId) ||
        (typeof suspendPayload?.toolCallId === 'string' && suspendPayload.toolCallId) ||
        fallbackId;
      const at = typeof entry.suspendedAt === 'number' ? entry.suspendedAt : 0;
      const value = suspendPayload?.__autoResumeSuspendedTools;
      const valueStr = typeof value === 'boolean' ? String(value) : '';
      entries.push({ toolCallId, token: `${toolCallId}\0${at}\0${valueStr}` });
      return true;
    };
    if (isToolCall) return record();
    let found = false;
    for (let i = 0; i < (perCall?.length ?? 0); i += 1) {
      found = visit(perCall![i], true, `${fallbackId}:${i}`) || found;
    }
    return found || record();
  };
  const context = isRecord(snapshot) && isRecord(snapshot.context) ? snapshot.context : undefined;
  for (const [stepKey, step] of Object.entries(context ?? {})) {
    visit(step, false, findLabelForStep(stepKey) ?? stepKey);
  }
  return entries;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}
