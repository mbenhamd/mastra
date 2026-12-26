import type { MastraDBMessage } from '../../agent/message-list';
import { resolveSuspendedToolRunId } from '../../agent/utils';

type ResumeSource = 'framework' | 'model';

type SuspendedToolCandidate = {
  toolCallId?: string;
  toolName: string;
  runId: string;
  type: 'approval' | 'suspension';
};

type InternalSuspendedToolCandidate = SuspendedToolCandidate & {
  originRunId?: string;
  hasDelegatedRunId: boolean;
};

export type ResolveSuspendedToolRunIdOptions = {
  toolCallId: string;
  toolName: string;
  resumeSource: ResumeSource;
  modelSuppliedSuspendedToolCallId?: unknown;
  modelSuppliedSuspendedToolRunId?: unknown;
  expectedOriginRunId?: string;
  expectedType?: 'approval' | 'suspension';
  requireDelegatedRunId?: boolean;
  suspendData?: unknown;
  messages: ReadonlyArray<MastraDBMessage>;
};

export type ResolvedSuspendedToolIdentity = SuspendedToolCandidate;

function toPublicIdentity(candidate: InternalSuspendedToolCandidate): ResolvedSuspendedToolIdentity {
  return {
    toolCallId: candidate.toolCallId,
    toolName: candidate.toolName,
    runId: candidate.runId,
    type: candidate.type,
  };
}

/**
 * The suspend data a tool-call step received, when it belongs to that tool call; otherwise
 * `undefined`. A foreach item can be handed a sibling call's payload, which would make a fresh
 * call look resumed (skipping its approval) or route it into the sibling's delegated run.
 * Every payload a tool-call step suspends with names its call, as `toolCallId` or as
 * `requireToolApproval.toolCallId`.
 */
export function ownToolCallSuspendData(suspendData: unknown, toolCallId: string): unknown {
  if (!suspendData || typeof suspendData !== 'object') return undefined;
  const payload = suspendData as { toolCallId?: unknown; requireToolApproval?: unknown };
  const approval = payload.requireToolApproval as { toolCallId?: unknown } | undefined;
  const ownerId =
    typeof payload.toolCallId === 'string'
      ? payload.toolCallId
      : approval && typeof approval === 'object' && typeof approval.toolCallId === 'string'
        ? approval.toolCallId
        : undefined;
  return ownerId === toolCallId ? suspendData : undefined;
}

function candidateFromEntry(
  entry: unknown,
  fallbackToolCallId: string | undefined,
  fallbackType: SuspendedToolCandidate['type'],
  fromMetadata: boolean,
): InternalSuspendedToolCandidate | undefined {
  if (!entry || typeof entry !== 'object') return undefined;

  const value = entry as Record<string, unknown>;
  const type = value.type === 'approval' || value.type === 'suspension' ? value.type : fallbackType;
  const toolName =
    typeof value.parentToolName === 'string'
      ? value.parentToolName
      : typeof value.toolName === 'string'
        ? value.toolName
        : undefined;
  if (!toolName) return undefined;

  // Approval metadata stores the outer resumable run in `runId`. Only a
  // delegated approval has an inner run that a generated tool may resume.
  const runId = resolveSuspendedToolRunId(
    type === 'approval' ? value.delegatedRunId : (value.delegatedRunId ?? value.runId),
  );
  if (!runId) return undefined;

  const originRunId =
    typeof value.originRunId === 'string'
      ? value.originRunId
      : (fromMetadata || type === 'approval' || typeof value.delegatedRunId === 'string') &&
          typeof value.runId === 'string'
        ? value.runId
        : undefined;

  const hasDelegatedRunId =
    (typeof value.delegatedRunId === 'string' && value.delegatedRunId.length > 0) ||
    (!fromMetadata &&
      type === 'suspension' &&
      typeof value.originRunId === 'string' &&
      value.originRunId.length > 0 &&
      typeof value.runId === 'string' &&
      value.runId.length > 0 &&
      value.runId !== value.originRunId);

  return {
    toolCallId: typeof value.toolCallId === 'string' ? value.toolCallId : fallbackToolCallId,
    toolName,
    runId,
    type,
    ...(originRunId ? { originRunId } : {}),
    hasDelegatedRunId,
  };
}

function collectCandidates(messages: ReadonlyArray<MastraDBMessage>): InternalSuspendedToolCandidate[] {
  const candidates: InternalSuspendedToolCandidate[] = [];

  for (const message of [...messages].reverse()) {
    if (message.role !== 'assistant') continue;

    const metadata = message.content.metadata as
      | {
          suspendedTools?: Record<string, unknown>;
          pendingToolApprovals?: Record<string, unknown>;
        }
      | undefined;

    for (const [key, entry] of Object.entries(metadata?.suspendedTools ?? {})) {
      const candidate = candidateFromEntry(entry, key, 'suspension', true);
      if (candidate) candidates.push(candidate);
    }
    for (const [key, entry] of Object.entries(metadata?.pendingToolApprovals ?? {})) {
      const candidate = candidateFromEntry(entry, key, 'approval', true);
      if (candidate) candidates.push(candidate);
    }

    for (const part of message.content.parts ?? []) {
      if (
        (part.type !== 'data-tool-call-suspended' && part.type !== 'data-tool-call-approval') ||
        (part.data as { resumed?: boolean }).resumed
      ) {
        continue;
      }
      const candidate = candidateFromEntry(
        part.data,
        undefined,
        part.type === 'data-tool-call-approval' ? 'approval' : 'suspension',
        false,
      );
      if (candidate) candidates.push(candidate);
    }
  }

  return candidates;
}

function deduplicateCandidates(candidates: InternalSuspendedToolCandidate[]): InternalSuspendedToolCandidate[] {
  return candidates.filter(
    (candidate, index) =>
      candidates.findIndex(
        other =>
          other.toolCallId === candidate.toolCallId &&
          other.toolName === candidate.toolName &&
          other.runId === candidate.runId &&
          other.type === candidate.type,
      ) === index,
  );
}

function uniqueCandidate<T>(candidates: T[]): T | undefined {
  return candidates.length === 1 ? candidates[0] : undefined;
}

/**
 * Resolves delegated run identity only from framework-persisted suspension state.
 * Model-driven resumes identify an original suspended tool call; the framework
 * derives its delegated run ID from the matching persisted suspension.
 */
export function resolveFrameworkSuspendedToolIdentity({
  toolCallId,
  toolName,
  resumeSource,
  modelSuppliedSuspendedToolCallId,
  modelSuppliedSuspendedToolRunId,
  expectedOriginRunId,
  expectedType,
  requireDelegatedRunId,
  suspendData,
  messages,
}: ResolveSuspendedToolRunIdOptions): ResolvedSuspendedToolIdentity | undefined {
  const suspendPayloadRunId = resolveSuspendedToolRunId(
    suspendData && typeof suspendData === 'object'
      ? (suspendData as { suspendedToolRunId?: unknown }).suspendedToolRunId
      : undefined,
  );
  if (resumeSource === 'framework' && suspendPayloadRunId) {
    const suspendPayload = suspendData as { type?: unknown; requireToolApproval?: unknown };
    // Legacy delegated approvals omitted `type`, but their framework-owned approval marker was persisted.
    const type = suspendPayload.type === 'approval' || suspendPayload.requireToolApproval ? 'approval' : 'suspension';
    if (expectedType && type !== expectedType) return undefined;
    return {
      toolCallId,
      toolName,
      runId: suspendPayloadRunId,
      type,
    };
  }

  const candidates = deduplicateCandidates(
    collectCandidates(messages).filter(
      candidate =>
        candidate.toolName === toolName &&
        (!expectedType || candidate.type === expectedType) &&
        (!requireDelegatedRunId ||
          (candidate.hasDelegatedRunId && (!expectedOriginRunId || candidate.runId !== expectedOriginRunId))) &&
        (!expectedOriginRunId || !candidate.originRunId || candidate.originRunId === expectedOriginRunId),
    ),
  );

  if (resumeSource === 'framework') {
    // Single-target routing: only the framework-targeted call may resolve. Never fall back to a
    // unique same-tool sibling — validating one entry while routing another retires the wrong
    // metadata and resumes the wrong run. Envelope-free legacy fallback is removed; callers must
    // authenticate the exact entry before routing.
    const matched = uniqueCandidate(candidates.filter(candidate => candidate.toolCallId === toolCallId));
    return matched ? toPublicIdentity(matched) : undefined;
  }

  const suspendedToolCallId = resolveSuspendedToolRunId(modelSuppliedSuspendedToolCallId)?.trim();
  if (!suspendedToolCallId) return undefined;

  const modelRunIdClaim = resolveSuspendedToolRunId(modelSuppliedSuspendedToolRunId);
  const matchingSuspension = uniqueCandidate(
    candidates.filter(
      candidate =>
        candidate.type === 'suspension' &&
        candidate.toolCallId === suspendedToolCallId &&
        (!modelRunIdClaim || candidate.runId === modelRunIdClaim),
    ),
  );
  if (!matchingSuspension) return undefined;

  return toPublicIdentity(matchingSuspension);
}

export function resolveFrameworkSuspendedToolRunId(options: ResolveSuspendedToolRunIdOptions): string | undefined {
  return resolveFrameworkSuspendedToolIdentity(options)?.runId;
}
