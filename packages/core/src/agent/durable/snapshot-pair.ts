import type { AgentRunToolCall } from '../agent';
import { stableStringify } from '../message-list/cache/stable-stringify';
import { DurableStepIds } from './constants';
import type { DurableAgenticWorkflowInput } from './types';

export function getDurableWorkflowInput(snapshot: any): DurableAgenticWorkflowInput | undefined {
  const input = snapshot?.context?.input as DurableAgenticWorkflowInput | undefined;
  return input?.__workflowKind === 'durable-agent' ? input : undefined;
}

/**
 * Ownership/routing agreement for the shared durable pair check.
 *
 * The native engine dispatches nested resumes from the suspension-routing
 * identity (`context[AGENTIC_EXECUTION].suspendPayload.__workflow_meta.runId`),
 * while resume/rehydration/listing fetch the row named by the owned identity
 * (`context[AGENTIC_EXECUTION].metadata.nestedRunId`). When owned metadata is
 * present and names a different run, both identities must name the same run:
 * a contradictory or invalid routing identity rejects the pair before engine
 * dispatch — it is never rewritten and never falls back to another row. The
 * legacy/default case without owned metadata (or a same-ID owner) keeps the
 * existing lookup with no routing contract.
 */
export function durableNestedRoutingIsConsistent(runId: string, outerSnapshot: any): boolean {
  const step = outerSnapshot?.context?.[DurableStepIds.AGENTIC_EXECUTION];
  const metadata = step && typeof step === 'object' ? (step as { metadata?: unknown }).metadata : undefined;
  if (!metadata || typeof metadata !== 'object' || !('nestedRunId' in metadata)) return true;
  const owned = (metadata as { nestedRunId?: unknown }).nestedRunId;
  if (typeof owned !== 'string' || owned.length === 0) return false;
  if (owned === runId) return true;
  const routing = (step as { suspendPayload?: unknown }).suspendPayload as { __workflow_meta?: unknown } | undefined;
  const routingRunId =
    routing && typeof routing === 'object'
      ? (routing.__workflow_meta as { runId?: unknown } | undefined)?.runId
      : undefined;
  if (typeof routingRunId !== 'string' || routingRunId.length === 0) return false;
  return routingRunId === owned;
}

function findDurableResumeLabel(
  snapshot: any,
  stepId: string,
  call?: { foreachIndex: number; toolCallId?: unknown },
): string | undefined {
  const matchingLabels = Object.entries(snapshot?.resumeLabels ?? {}).filter(
    ([, target]) => (target as { stepId?: string } | undefined)?.stepId === stepId,
  );
  if (matchingLabels.length === 1) return matchingLabels[0]![0];
  if (!call) return undefined;
  const byIndex = matchingLabels.filter(
    ([, target]) => (target as { foreachIndex?: number } | undefined)?.foreachIndex === call.foreachIndex,
  );
  if (byIndex.length === 1) return byIndex[0]![0];
  if (byIndex.length > 1) return undefined;
  const byId = matchingLabels.filter(
    ([label, target]) =>
      (target as { foreachIndex?: number } | undefined)?.foreachIndex === undefined && label === call.toolCallId,
  );
  return byId.length === 1 ? byId[0]![0] : undefined;
}

function getNestedViewSuspendedToolCalls(
  snapshot: any,
  nestedSnapshot: any,
): { toolCalls: AgentRunToolCall[]; hasLabelConflict: boolean } | undefined {
  const stepId = DurableStepIds.AGENTIC_EXECUTION;
  const step = snapshot?.context?.[stepId];
  if (step?.status !== 'suspended') return undefined;
  const labels = Object.entries(snapshot?.resumeLabels ?? {}).filter(
    ([, target]) => (target as { stepId?: string } | undefined)?.stepId === stepId,
  );
  if (labels.length < 2) return undefined;
  const meta = (step.suspendPayload as { __workflow_meta?: { foreachOutput?: unknown } } | undefined)?.__workflow_meta;
  if (Array.isArray(meta?.foreachOutput)) return undefined;

  const conflict = { toolCalls: [], hasLabelConflict: true };
  const nested = getDurableSuspendedToolCalls(nestedSnapshot);
  if (nested.hasLabelConflict) return conflict;
  const nestedIds = nested.toolCalls.map(call => call.toolCallId);
  const labelIds = labels.map(([label]) => label);
  if (
    nestedIds.length !== labelIds.length ||
    new Set(nestedIds).size !== nestedIds.length ||
    labelIds.some(label => !nestedIds.includes(label))
  ) {
    return conflict;
  }
  const outerCallId = (step.suspendPayload as { toolCallId?: unknown } | undefined)?.toolCallId;
  if (outerCallId !== undefined && !labelIds.includes(outerCallId as string)) return conflict;
  for (const stepKey in snapshot.context) {
    if (stepKey !== stepId && snapshot.context[stepKey]?.status === 'suspended') return conflict;
  }
  return nested;
}

/**
 * The suspended tool calls a durable snapshot records, keyed by their resume labels.
 */
export function getDurableSuspendedToolCalls(
  snapshot: any,
  nestedSnapshot?: any,
): { toolCalls: AgentRunToolCall[]; hasLabelConflict: boolean } {
  const nestedView = nestedSnapshot ? getNestedViewSuspendedToolCalls(snapshot, nestedSnapshot) : undefined;
  if (nestedView) return nestedView;
  const toolCalls: AgentRunToolCall[] = [];
  let hasLabelConflict = false;
  for (const stepId in snapshot?.context) {
    const step = snapshot.context[stepId];
    if (step?.status !== 'suspended') continue;
    const stepPayload = step.suspendPayload;
    if (!stepPayload || typeof stepPayload !== 'object') continue;

    // A foreach step that suspended several parallel calls records each call's
    // own payload in its foreach output; the step payload is only the first one.
    const foreachOutput = (stepPayload as { __workflow_meta?: { foreachOutput?: unknown } }).__workflow_meta
      ?.foreachOutput;
    const suspendedCalls = Array.isArray(foreachOutput)
      ? foreachOutput.flatMap((entry, foreachIndex) =>
          entry?.status === 'suspended' && entry.suspendPayload && typeof entry.suspendPayload === 'object'
            ? [{ payload: entry.suspendPayload, foreachIndex }]
            : [],
        )
      : [];
    const calls =
      suspendedCalls.length > 1
        ? suspendedCalls.map(call => ({ ...call, parallel: true }))
        : [{ payload: stepPayload, foreachIndex: 0, parallel: false }];

    for (const { payload, foreachIndex, parallel } of calls) {
      const approval = payload.requireToolApproval ?? (payload.type === 'approval' ? payload : undefined);
      const suspension = payload.toolCallSuspended || payload.type === 'suspension';
      if (!approval && !suspension) continue;
      const callIdentity = approval ?? payload;
      const resumeLabel = findDurableResumeLabel(
        snapshot,
        stepId,
        parallel ? { foreachIndex, toolCallId: callIdentity.toolCallId } : undefined,
      );
      if (!resumeLabel || (callIdentity.toolCallId && callIdentity.toolCallId !== resumeLabel)) {
        hasLabelConflict = true;
        continue;
      }
      if (approval) {
        toolCalls.push({
          toolCallId: resumeLabel,
          toolName: approval.toolName,
          args: approval.args,
          requiresApproval: true,
        });
      } else {
        toolCalls.push({
          toolCallId: resumeLabel,
          toolName: payload.toolName,
          requiresApproval: false,
          suspendPayload: payload.toolCallSuspended,
        });
      }
    }
  }
  return { toolCalls, hasLabelConflict };
}

export function durableSnapshotPairIsConsistent(
  runId: string,
  outerRun: any,
  outerSnapshot: any,
  nestedRun: any,
  nestedSnapshot: any,
): boolean {
  if (!durableNestedRoutingIsConsistent(runId, outerSnapshot)) return false;
  if (!nestedRun || nestedSnapshot?.status !== 'suspended') return false;
  const outerInput = getDurableWorkflowInput(outerSnapshot);
  const nestedInput = getDurableWorkflowInput(nestedSnapshot);
  if (!outerInput || !nestedInput) return false;
  if (
    outerInput.runId !== runId ||
    nestedInput.runId !== runId ||
    outerInput.agentId !== nestedInput.agentId ||
    (outerRun.resourceId && nestedRun.resourceId && outerRun.resourceId !== nestedRun.resourceId)
  ) {
    return false;
  }
  const outerCalls = getDurableSuspendedToolCalls(outerSnapshot, nestedSnapshot);
  const nestedCalls = getDurableSuspendedToolCalls(nestedSnapshot);
  if (outerCalls.hasLabelConflict || nestedCalls.hasLabelConflict) return false;
  if (stableStringify(outerCalls.toolCalls) !== stableStringify(nestedCalls.toolCalls)) return false;

  const ownerValues = (input: DurableAgenticWorkflowInput, row: any) => ({
    threadIds: [input.state?.threadId, input.messageListState?.memoryInfo?.threadId].filter(
      (value): value is string => typeof value === 'string' && value.length > 0,
    ),
    resourceIds: [row?.resourceId, input.state?.resourceId, input.messageListState?.memoryInfo?.resourceId].filter(
      (value): value is string => typeof value === 'string' && value.length > 0,
    ),
  });
  const outerOwner = ownerValues(outerInput, outerRun);
  const nestedOwner = ownerValues(nestedInput, nestedRun);
  if (new Set([...outerOwner.threadIds, ...nestedOwner.threadIds]).size > 1) return false;
  if (new Set([...outerOwner.resourceIds, ...nestedOwner.resourceIds]).size > 1) return false;

  const includeToolsMetadata = nestedInput.toolsMetadata !== undefined;
  const recoveryContract = (input: DurableAgenticWorkflowInput) => ({
    runtimeBindingId: input.runtimeBindingId,
    versions: input.versions,
    hasProcessors: input.hasProcessors,
    runtimeBindings: input.runtimeBindings,
    runtimeResolution: input.runtimeResolution,
    ...(includeToolsMetadata ? { toolsMetadata: input.toolsMetadata } : {}),
    modelConfig: input.modelConfig,
    modelList: input.modelList,
    options: input.options,
    requestContextEntries: input.requestContextEntries,
    requiredRequestContextCapabilities: input.requiredRequestContextCapabilities,
  });
  return stableStringify(recoveryContract(outerInput)) === stableStringify(recoveryContract(nestedInput));
}

export function resolveNestedExecutionRunId(runId: string, snapshot: any): string | undefined {
  const nestedRunId = snapshot?.context?.[DurableStepIds.AGENTIC_EXECUTION]?.metadata?.nestedRunId;
  return typeof nestedRunId === 'string' && nestedRunId.length > 0 && nestedRunId !== runId ? nestedRunId : undefined;
}
