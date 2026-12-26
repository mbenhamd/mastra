import { compactDurableStepContent } from '@internal/core/durable';
import { z } from 'zod';
import { MastraFGAPermissions } from '../../../../auth/ee';
import type { PubSub } from '../../../../events/pubsub';
import { agentLoopTermination, executionFailureTermination } from '../../../../loop/shared/execution-outcome';
import {
  commitToolResult,
  computeModelOutputProviderMetadata,
} from '../../../../loop/shared/steps/tool-result-commit-core';
import { TOOL_CALL_TERMINAL_FINISH_REASONS } from '../../../../loop/shared/terminal-finish-reasons';
import {
  outputProcessorsAllowTerminalToolResult,
  resolveTerminalToolResult,
} from '../../../../loop/shared/terminal-tool-result';
import { takeEndRunAfterStep } from '../../../../loop/shared/tool-ended-run';
import { getAbortReason, isMastraTimeoutError, MastraTimeoutError } from '../../../../loop/timeout';
import type { Mastra } from '../../../../mastra';
import type { SpanType, ExportedSpan, SpanTermination } from '../../../../observability';
import { getSpanErrorOrigin, setSpanErrorOrigin } from '../../../../observability/error-count';
import { extractUsageMetrics } from '../../../../observability/usage';
import { persistProcessorDataChunk } from '../../../../stream/base/output';
import { ChunkFrom } from '../../../../stream/types';
import {
  resolveRunToolPayloadTransform,
  toolPayloadTransformAllowsTerminalToolResult,
  withToolPayloadTransformProviderMetadata,
} from '../../../../tools/payload-transform';
import { PUBSUB_SYMBOL } from '../../../../workflows/constants';
import { createStep } from '../../../../workflows/workflow';
import { MessageList } from '../../../message-list';
import { ensureRemoteAbortListener } from '../../abort-transport';
import { DurableStepIds } from '../../constants';
import { assertExecutionOwned, isExecutionFenceError } from '../../execution-fence';
import { authorizeDurableMemory, getDurableMemoryAuthorizationChecks } from '../../memory-fga';
import { getBoundRunRegistryEntry, getReusableRunRegistryEntry, getRunRegistryEntry } from '../../run-registry';
import { liveSegmentSpan, segmentAgentSpan, segmentOwnsStep, segmentSpanData } from '../../segment-spans';
import { emitChunkEvent } from '../../stream-adapter';
import type {
  DurableAgenticWorkflowInput,
  DurableLLMStepOutput,
  DurableToolCallOutput,
  DurableAgenticExecutionOutput,
  SerializableDurableState,
} from '../../types';
import { leavesOutputProcessorsToCaller } from '../../utils/call-output-processors';
import { rebuildRunToolsFromMastra, resolveRuntimeDependencies } from '../../utils/resolve-runtime';
import { readMessageListState, storeMessageListState } from '../shared/message-list-state';
import { retireToolMetadataEntries } from '../shared/retire-tool-metadata';
import { loadRunConstants } from '../shared/run-constants';
import { responseRecordSchema } from '../shared/schemas';
import { toolCallsRunSideBySide } from '../shared/tool-call-concurrency';

/**
 * Input schema for the durable LLM mapping step.
 * This combines the LLM execution output with tool call results.
 */
const durableLLMMappingInputSchema = z.object({
  llmOutput: z.any(), // DurableLLMStepOutput
  toolResults: z.array(z.any()), // DurableToolCallOutput[]
  runId: z.string(),
  agentId: z.string(),
  messageId: z.string(),
  state: z.any(), // SerializableDurableState
});

/**
 * Output schema for the durable LLM mapping step
 */
const durableLLMMappingOutputSchema = z.object({
  // Absent when the run keeps the transcript in workflow state.
  messageListState: z.any().optional(),
  messageId: z.string(),
  stepResult: z.any(),
  toolResults: z.array(z.any()),
  output: z.object({
    text: z.string().optional(),
    toolCalls: z.array(z.any()).optional(),
    usage: z.any(),
    steps: z.array(z.any()),
    content: z.array(z.any()).optional(),
  }),
  state: z.any(),
  delegationBailed: z.boolean().optional(),
  tracingDelegationFailure: z.custom<SpanTermination>().optional(),
  tracingTermination: z.custom<SpanTermination>().optional(),
  deadlineTimeout: z.object({ timeoutType: z.literal('total'), timeoutMs: z.number() }).optional(),
  runAborted: z.boolean().optional(),
  threadTripwire: z.boolean().optional(),
  processorRetryCount: z.number().optional(),
  processorRetryFeedback: z.string().optional(),
  releasedToolResultIds: z.array(z.string()).optional(),
  deferredStepFinishChunk: z.any().optional(),
  terminalToolResult: z.any().optional(),
  modelEntryId: z.string().optional(),
  modelSpanData: z.any().optional(),
  responseRecoveryConsumed: z.boolean().optional(),
  recoveryToolCeiling: z.array(z.string()).optional(),
  completionStartTime: z.coerce.date().optional(),
  timeToFirstTokenMs: z.number().optional(),
  response: responseRecordSchema.optional(),
  suspensionReportedUsage: z.boolean().optional(),
});

/**
 * Create a durable LLM mapping step.
 *
 * This step:
 * 1. Takes the LLM execution output and tool call results
 * 2. Updates the message list with tool results
 * 3. Combines everything into the final iteration output
 *
 * This is the "merge" step that combines parallel tool call results
 * back into a single coherent state.
 */
export function createDurableLLMMappingStep() {
  return createStep({
    id: DurableStepIds.LLM_MAPPING,
    inputSchema: durableLLMMappingInputSchema,
    outputSchema: durableLLMMappingOutputSchema,
    execute: async params => {
      const { inputData, mastra, requestContext, getInitData } = params;
      const {
        llmOutput,
        toolResults,
        runId: _runId,
        agentId: _agentId,
        messageId,
        state,
      } = inputData as {
        llmOutput: DurableLLMStepOutput;
        toolResults: DurableToolCallOutput[];
        runId: string;
        agentId: string;
        messageId: string;
        state: SerializableDurableState;
      };
      const durableInitData = getInitData() as DurableAgenticWorkflowInput;
      let registryEntry = getReusableRunRegistryEntry(_runId, durableInitData.runtimeBindingId, mastra);

      // 1. Deserialize message list.
      // Reuse the run's existing MessageList when the in-process registry has
      // one so external consumers holding a reference to it keep seeing state
      // updates.
      const pubsub = (params as any)[PUBSUB_SYMBOL] as PubSub | undefined;
      // Fork: only a bound run hears bound aborts here; an unbound run listens from its model and tool steps.
      if (pubsub && durableInitData.runtimeBindingId) {
        try {
          await ensureRemoteAbortListener(
            pubsub,
            _runId,
            durableInitData.runtimeBindingId,
            mastra as Mastra | undefined,
            undefined,
            durableInitData.agentId,
          );
        } catch (error) {
          (mastra as Mastra | undefined)?.getLogger?.()?.warn?.('Failed to subscribe to cross-process abort requests', {
            runId: _runId,
            error: error instanceof Error ? error.message : String(error),
          });
        }
        registryEntry = getReusableRunRegistryEntry(_runId, durableInitData.runtimeBindingId, mastra);
      }
      type CapturedTerminalBackgroundPart = {
        messageId?: string;
        restore: (list: MessageList) => boolean;
        restoreAs: (list: MessageList, targetToolCallId: string, targetMessageId?: string) => boolean;
        appendStandalone: (list: MessageList, targetToolCallId: string) => void;
        taskId: string;
      };
      const terminalBackgroundKey = (callId: string, taskId: string) => `${callId}\0${taskId}`;
      const terminalBackgroundParts = new Map<string, CapturedTerminalBackgroundPart[]>();
      const captureTerminalBackgroundParts = () => {
        for (const message of registryEntry?.messageList?.get.all.db() ?? []) {
          for (const part of message.content.parts) {
            if (part.type !== 'tool-invocation') continue;
            const backgroundTask = part.providerMetadata?.mastra?.backgroundTask;
            if (
              backgroundTask &&
              typeof backgroundTask === 'object' &&
              'taskId' in backgroundTask &&
              typeof backgroundTask.taskId === 'string' &&
              (backgroundTask.status === 'completed' || backgroundTask.status === 'failed') &&
              toolResults.some(
                result =>
                  (result.toolCallId === part.toolInvocation.toolCallId ||
                    result.resumeTargetToolCallId === part.toolInvocation.toolCallId) &&
                  (
                    result.providerMetadata as
                      | { mastra?: { backgroundTask?: { taskId?: string; status?: string } } }
                      | undefined
                  )?.mastra?.backgroundTask?.taskId === backgroundTask.taskId &&
                  (result.providerMetadata as { mastra?: { backgroundTask?: { status?: string } } } | undefined)?.mastra
                    ?.backgroundTask?.status === 'running',
              )
            ) {
              const capturedToolCallId = part.toolInvocation.toolCallId;
              const capturedMessageId = message.id;
              const capturedTaskId = backgroundTask.taskId;
              const backgroundTaskEntry = (
                message.content.metadata?.backgroundTasks as Record<string, unknown> | undefined
              )?.[capturedToolCallId];
              const entry: CapturedTerminalBackgroundPart = {
                messageId: capturedMessageId,
                restore: list =>
                  list.updateToolInvocation(
                    part,
                    {
                      mode: 'stream',
                      ...(backgroundTaskEntry
                        ? { backgroundTasks: { [capturedToolCallId]: backgroundTaskEntry } }
                        : {}),
                    },
                    capturedMessageId !== undefined ? { messageId: capturedMessageId } : undefined,
                  ),
                restoreAs: (list, targetToolCallId, targetMessageId) =>
                  list.updateToolInvocation(
                    {
                      ...part,
                      toolInvocation: {
                        ...part.toolInvocation,
                        toolCallId: targetToolCallId,
                      },
                    },
                    {
                      mode: 'stream',
                      ...(backgroundTaskEntry ? { backgroundTasks: { [targetToolCallId]: backgroundTaskEntry } } : {}),
                    },
                    targetMessageId !== undefined ? { messageId: targetMessageId } : undefined,
                  ),
                appendStandalone: (list, targetToolCallId) => {
                  list.add(
                    [
                      {
                        id: crypto.randomUUID(),
                        role: 'assistant' as const,
                        createdAt: new Date(),
                        content: {
                          format: 2 as const,
                          parts: [
                            {
                              ...part,
                              toolInvocation: {
                                ...part.toolInvocation,
                                toolCallId: targetToolCallId,
                              },
                            },
                          ],
                          metadata: {
                            mode: 'stream',
                            ...(backgroundTaskEntry
                              ? { backgroundTasks: { [targetToolCallId]: backgroundTaskEntry } }
                              : {}),
                          },
                        },
                      },
                    ],
                    'response',
                    { merge: false },
                  );
                },
                taskId: capturedTaskId,
              };
              const key = terminalBackgroundKey(capturedToolCallId, capturedTaskId);
              const existing = terminalBackgroundParts.get(key) ?? [];
              const existingIndex = existing.findIndex(item => item.messageId === capturedMessageId);
              if (existingIndex >= 0) {
                existing[existingIndex] = entry;
              } else {
                existing.push(entry);
              }
              terminalBackgroundParts.set(key, existing);
            }
          }
        }
      };
      captureTerminalBackgroundParts();
      const snapshot = await readMessageListState(params, llmOutput);
      // Hydration may yield while a background task completes. Capture the live
      // terminal part again before deserializing the older workflow snapshot.
      captureTerminalBackgroundParts();
      const messageList = (
        registryEntry?.messageList ??
        new MessageList({
          threadId: state.threadId,
          resourceId: state.resourceId,
        })
      ).deserialize(snapshot);
      // Deserializing the pre-tool snapshot can resurrect suspendedTools / pendingToolApprovals
      // that an authenticated tool-call resume/decline already retired. Re-apply those retirements
      // before restoring terminal background results or committing step outputs.
      for (const toolResult of toolResults) {
        for (const retired of toolResult.retiredToolMetadata ?? []) {
          const { changedMessages } = retireToolMetadataEntries(messageList, retired);
          for (const changed of changedMessages) {
            messageList.markForResave(changed);
          }
        }
      }
      for (const entries of terminalBackgroundParts.values()) {
        for (const { restore } of entries) {
          restore(messageList);
        }
      }

      if (llmOutput.stepResult.signalPreempted) {
        const preemptedDeadlineTimeout = llmOutput.deadlineTimeout;
        const preemptedRunAborted = llmOutput.stepResult.reason === 'abort';
        return {
          ...(await storeMessageListState(params, messageList.serialize())),
          messageId,
          stepResult: llmOutput.stepResult,
          toolResults: [],
          output: {
            text: '',
            toolCalls: [],
            usage: { inputTokens: undefined, outputTokens: undefined, totalTokens: undefined },
            steps: [],
          },
          state,
          ...(llmOutput.modelSpanData !== undefined ? { modelSpanData: llmOutput.modelSpanData } : {}),
          ...(llmOutput.responseRecoveryConsumed ? { responseRecoveryConsumed: true } : {}),
          ...(llmOutput.recoveryToolCeiling ? { recoveryToolCeiling: llmOutput.recoveryToolCeiling } : {}),
          ...(llmOutput.tracingTermination ? { tracingTermination: llmOutput.tracingTermination } : {}),
          ...(preemptedDeadlineTimeout ? { deadlineTimeout: preemptedDeadlineTimeout } : {}),
          ...(preemptedRunAborted ? { runAborted: true } : {}),
          ...(llmOutput.completionStartTime ? { completionStartTime: llmOutput.completionStartTime } : {}),
          ...(llmOutput.timeToFirstTokenMs !== undefined ? { timeToFirstTokenMs: llmOutput.timeToFirstTokenMs } : {}),
        } satisfies DurableAgenticExecutionOutput;
      }

      // A declined approval has no `result` but is fully resolved: persist it as `output-denied`
      // with the approval decision (rather than as a successful `result`) so it round-trips on
      // recall. Mirrors the non-durable llm-mapping-step.
      const isDeniedApproval = (toolResult: { approval?: { approved?: boolean } }) =>
        toolResult?.approval?.approved === false;
      const persistInvocation = (
        part: Parameters<typeof messageList.updateToolInvocation>[0],
        targetMessageId?: string,
      ) => {
        const updated =
          targetMessageId !== undefined
            ? messageList.updateToolInvocation(part, undefined, { messageId: targetMessageId })
            : messageList.updateToolInvocation(part);
        if (updated) return;
        const msg = {
          id: crypto.randomUUID(),
          role: 'assistant' as const,
          content: { format: 2 as const, parts: [part] },
          createdAt: new Date(),
        };
        if (targetMessageId !== undefined) {
          messageList.add(msg, 'response', { merge: false });
        } else {
          messageList.add(msg, 'response');
        }
      };

      // A pending client-side / HITL call: no result, no error, not provider-executed and
      // not a resolved denial. The client answers it on a follow-up request, so it must
      // stay in `call` state, must not appear as a tool result anywhere, and must end the
      // turn — the durable counterpart of the non-durable llm-mapping-step's
      // `hasPendingHITL` (issue #23295).
      //
      // Aborted calls also lack a result/error but were cancelled, not awaiting input,
      // so they must not count as a HITL suspension (mirrors the non-durable predicate's
      // `!tc.aborted`). Tripwire-blocked calls (`resultBlocked`) are resolved by policy,
      // not awaiting a client answer; keep the existing continuation decision.
      const isPendingClientCall = (toolResult: (typeof toolResults)[number]) =>
        toolResult.result === undefined &&
        !toolResult.error &&
        !toolResult.aborted &&
        !toolResult.resultBlocked &&
        !toolResult.providerExecuted &&
        !isDeniedApproval(toolResult) &&
        !toolResult.serverExecuted;

      // 2. Add tool results to message list
      // Look up tools from the in-process registry for toModelOutput support
      const registryModel = registryEntry?.model as { __metadataOnly?: boolean } | undefined;
      const needsRuntimeHydration =
        !registryEntry ||
        registryEntry.isPlaceholder === true ||
        !registryModel ||
        registryModel.__metadataOnly === true;
      // Fork (PF-11637): only tool results need the run's tools here (toModelOutput, terminal delivery).
      // A step without them hydrates nothing, so a worker that cannot list the input processors still
      // finishes, and the goal step rebuilds the output processors itself (upstream).
      let resolvedRuntime: Awaited<ReturnType<typeof resolveRuntimeDependencies>> | undefined;
      if (toolResults.length > 0 && needsRuntimeHydration && mastra) {
        resolvedRuntime = await resolveRuntimeDependencies({
          mastra: mastra as Mastra,
          runId: _runId,
          agentId: _agentId,
          input: {
            ...durableInitData,
            ...(await loadRunConstants(params, durableInitData)),
            messageListState: snapshot,
          },
          requestContext,
          logger: (mastra as Mastra).getLogger?.(),
        });
        registryEntry = getReusableRunRegistryEntry(_runId, durableInitData.runtimeBindingId, mastra);
      }
      const registryTools = registryEntry?.tools ?? resolvedRuntime?.tools;
      const effectiveOutputProcessors = registryEntry?.outputProcessors ?? resolvedRuntime?.outputProcessors;
      const runAbortSignal =
        getBoundRunRegistryEntry(_runId, durableInitData.runtimeBindingId, mastra)?.abortSignal ??
        registryEntry?.abortSignal;

      // Rebuild the MODEL_STEP span early so MAPPING child spans can nest under it
      let stepSpan:
        | ReturnType<
            NonNullable<
              ReturnType<NonNullable<NonNullable<Mastra['observability']>['getSelectedInstance']>>
            >['rebuildSpan']
          >
        | undefined;
      let suspensionReportedUsage = false;
      if (llmOutput.stepSpanData) {
        try {
          const initData = getInitData() as DurableAgenticWorkflowInput;
          const reg = getRunRegistryEntry(_runId, mastra);
          const segment = segmentSpanData(requestContext, _runId, initData, reg);
          if (segmentOwnsStep(segment, llmOutput.stepSpanData)) {
            const observability = mastra?.observability?.getSelectedInstance({ requestContext });
            const stepSpanData = llmOutput.stepSpanData as ExportedSpan<SpanType.MODEL_STEP>;
            stepSpan = liveSegmentSpan(stepSpanData, reg?.openStepSpan) ?? observability?.rebuildSpan(stepSpanData);
          } else {
            // A suspension ended the step. It reported no usage when the tool calls ran side by side.
            suspensionReportedUsage = !toolCallsRunSideBySide({
              options: initData.options,
              toolsMetadata: (await loadRunConstants(params, initData)).toolsMetadata,
              toolCalls: llmOutput.toolCalls,
            });
          }
        } catch {
          // Span bookkeeping must never break the merge step.
        }
      }

      const restoreTerminalBackgroundResult = (
        toolResult: DurableToolCallOutput,
        backgroundTask: { taskId?: string; status?: string } | undefined,
      ): boolean => {
        if (backgroundTask?.status !== 'running' || !backgroundTask.taskId) return false;
        captureTerminalBackgroundParts();
        const taskId = backgroundTask.taskId;
        const primaryEntries = terminalBackgroundParts.get(terminalBackgroundKey(toolResult.toolCallId, taskId)) ?? [];
        const targetId =
          toolResult.resumeTargetToolCallId &&
          (toolResult.resumeTargetToolCallId !== toolResult.toolCallId ||
            (toolResult.resumeTargetMessageId !== undefined && toolResult.resumeTargetMessageId !== messageId))
            ? toolResult.resumeTargetToolCallId
            : undefined;
        const targetEntries =
          targetId !== undefined ? (terminalBackgroundParts.get(terminalBackgroundKey(targetId, taskId)) ?? []) : [];
        const allCaptured = [...primaryEntries, ...targetEntries];
        if (allCaptured.length === 0) return false;

        const restoredEntries = new Set<CapturedTerminalBackgroundPart>();
        for (const entry of allCaptured) {
          if (entry.restore(messageList)) {
            restoredEntries.add(entry);
          }
        }
        const representative = allCaptured[0]!;
        const primaryRestoredOnCurrent = primaryEntries.some(
          entry => restoredEntries.has(entry) && entry.messageId === messageId,
        );
        if (!primaryRestoredOnCurrent) {
          const updatedCurrent = representative.restoreAs(messageList, toolResult.toolCallId, messageId);
          // When primary and target share the same toolCallId, a restored entry on
          // `resumeTargetMessageId` must not suppress recording the missing current call.
          const primaryRestoredElsewhere = primaryEntries.some(
            entry =>
              restoredEntries.has(entry) &&
              (toolResult.resumeTargetMessageId === undefined || entry.messageId !== toolResult.resumeTargetMessageId),
          );
          if (!updatedCurrent && !primaryRestoredElsewhere) {
            // The live fallback message UUID wasn't in the pre-tool snapshot and the current
            // message didn't match either: append an unmerged standalone assistant message so
            // the completed result is never dropped or merged onto an unrelated turn.
            representative.appendStandalone(messageList, toolResult.toolCallId);
          }
        }
        if (targetId !== undefined) {
          const targetRestored = targetEntries.some(
            entry =>
              restoredEntries.has(entry) &&
              (toolResult.resumeTargetMessageId === undefined || entry.messageId === toolResult.resumeTargetMessageId),
          );
          if (!targetRestored) {
            const updatedTarget = representative.restoreAs(messageList, targetId, toolResult.resumeTargetMessageId);
            if (!updatedTarget && toolResult.resumeTargetMessageId !== undefined) {
              representative.appendStandalone(messageList, targetId);
            }
          }
        }
        return true;
      };

      if (toolResults.length > 0) {
        const runStopped = toolResults.some(result => result.deadlineTimeout || result.runAborted);
        for (const toolResult of toolResults) {
          const backgroundTask = (
            toolResult.providerMetadata as
              | { mastra?: { backgroundTask?: { taskId?: string; status?: string } } }
              | undefined
          )?.mastra?.backgroundTask;
          if (restoreTerminalBackgroundResult(toolResult, backgroundTask)) {
            continue;
          }
          if (toolResult.mappingError) {
            // Cancellation of this call or a sibling takes precedence over a mapping failure.
            if (runStopped) continue;
            const mappingError = new Error(toolResult.mappingError.message);
            mappingError.name = toolResult.mappingError.name;
            mappingError.stack = toolResult.mappingError.stack;
            const origin = getSpanErrorOrigin(toolResult.mappingError);
            if (origin) setSpanErrorOrigin(mappingError, origin);
            throw mappingError;
          }

          // Only executed calls carry a cancellation notice. An aborted call with
          // no result must not be recorded as a fabricated successful output.
          if (toolResult.aborted && toolResult.result === undefined) {
            continue;
          }

          // A processToolResult processor blocked this result via tripwire at
          // tool-call time: a tripwire chunk was emitted instead of the
          // tool-result, and no result crossed the boundary. Leave the
          // invocation incomplete, mirroring the main loop's tripwire handling
          // (commit and emission both skipped).
          if (toolResult.resultBlocked) {
            continue;
          }

          // Provider-executed results are already committed by llm-execution's
          // buildMessagesFromChunks when the result arrives in-stream; committing
          // here again would overwrite that entry with the serialized copy (and
          // clobber the providerMetadata captured from the live stream chunk).
          // A deferred provider result (no output yet) has nothing to commit.
          // Mirrors the non-durable llm-mapping-step's providerExecuted gate.
          if (toolResult.providerExecuted) {
            continue;
          }

          if (isDeniedApproval(toolResult)) {
            const deniedToolCallId = toolResult.resumeTargetToolCallId ?? toolResult.toolCallId;
            const hasDistinctDeniedTarget =
              deniedToolCallId !== toolResult.toolCallId ||
              (toolResult.resumeTargetMessageId !== undefined && toolResult.resumeTargetMessageId !== messageId);
            commitToolResult({
              messageList,
              outcome: {
                kind: 'denied',
                approval: {
                  id: toolResult.approval!.id,
                  approved: false,
                  reason: toolResult.approval!.reason,
                },
              },
              toolCallId: deniedToolCallId,
              messageId: toolResult.resumeTargetMessageId,
              toolName: toolResult.toolName,
              toolArgs: toolResult.args,
              fallbackAppend: true,
            });
            if (hasDistinctDeniedTarget) {
              persistInvocation(
                {
                  type: 'tool-invocation' as const,
                  toolInvocation: {
                    state: 'result' as const,
                    toolCallId: toolResult.toolCallId,
                    toolName: toolResult.toolName,
                    args: toolResult.args,
                    result: toolResult.approval?.reason ?? 'Tool call was not approved by the user',
                  },
                },
                toolResult.resumeTargetMessageId !== undefined && toolResult.resumeTargetMessageId !== messageId
                  ? messageId
                  : undefined,
              );
            }
            continue;
          }

          // Recording a pending call as a `result` would overwrite the invocation with an
          // undefined value and feed the model a fabricated tool output on the next turn.
          if (isPendingClientCall(toolResult)) {
            continue;
          }

          // Compute toModelOutput for successful tool results (Bug 9 parity).
          // Start from the existing providerMetadata so tools without a mapper
          // preserve their metadata. Results that already carry a mapped output
          // from tool-call.ts (`modelOutputComputed`) are not recomputed: the
          // serialization boundary is why tool-call maps eagerly, and this step
          // only covers results that crossed the boundary unmapped (background
          // completion, provider fallback).
          let providerMetadata: Record<string, unknown> | undefined = toolResult.providerMetadata as
            | Record<string, unknown>
            | undefined;
          if (
            !toolResult.error &&
            !toolResult.aborted &&
            toolResult.disposition !== 'denied' &&
            toolResult.result != null &&
            !toolResult.providerExecuted &&
            !toolResult.modelOutputComputed
          ) {
            providerMetadata = await computeModelOutputProviderMetadata({
              tool: registryTools?.[toolResult.toolName] as
                | { toModelOutput?: (output: unknown) => unknown }
                | undefined,
              toolName: toolResult.toolName,
              toolCallId: toolResult.toolCallId,
              result: toolResult.result,
              existingProviderMetadata: toolResult.providerMetadata as Record<string, unknown> | undefined,
              parentSpan: stepSpan,
            });
          }

          const resolvedToolCallId = toolResult.resumeTargetToolCallId ?? toolResult.toolCallId;
          // Layer the tool-payload-transform metadata captured at emission time
          // on top (L18b). The tool-call step's messageList is a local copy, so
          // the chunk-level metadata travels on the output record and is merged
          // into the persisted providerMetadata here — matching the main loop's
          // llm-mapping, which reads it off the live chunk. Without it,
          // transcript-target transforms would not apply to the persisted
          // args/result on recall.
          if (toolResult.transformMetadata) {
            providerMetadata = withToolPayloadTransformProviderMetadata(
              providerMetadata,
              toolResult.transformMetadata,
            ) as Record<string, unknown> | undefined;
          }

          // A mapper may have yielded while a background result settled.
          if (restoreTerminalBackgroundResult(toolResult, backgroundTask)) {
            continue;
          }

          // A tool error must be recorded as `output-error` with the message in
          // `errorText` so the transcript/adapters read it as a failure rather than
          // a normal result. Successful results keep `state: 'result'` + `result`.
          // The approval decision for an approved approval-gated tool is preserved
          // so it round-trips on recall as `approval: { approved: true }`.
          const hasDistinctCommitTarget =
            resolvedToolCallId !== toolResult.toolCallId ||
            (toolResult.resumeTargetMessageId !== undefined && toolResult.resumeTargetMessageId !== messageId);
          commitToolResult({
            messageList,
            outcome: toolResult.error
              ? { kind: 'error', errorText: toolResult.error.message }
              : { kind: 'result', result: toolResult.result },
            toolCallId: resolvedToolCallId,
            messageId: toolResult.resumeTargetMessageId,
            toolName: toolResult.toolName,
            toolArgs: toolResult.args,
            approval: toolResult.approval,
            providerMetadata: providerMetadata as any,
            fallbackAppend: true,
          });
          if (hasDistinctCommitTarget) {
            persistInvocation(
              {
                type: 'tool-invocation' as const,
                toolInvocation: {
                  ...(toolResult.error
                    ? { state: 'output-error' as const, errorText: toolResult.error.message }
                    : { state: 'result' as const, result: toolResult.result }),
                  toolCallId: toolResult.toolCallId,
                  toolName: toolResult.toolName,
                  args: toolResult.args,
                },
                ...(providerMetadata ? { providerMetadata: providerMetadata as any } : {}),
              },
              toolResult.resumeTargetMessageId !== undefined && toolResult.resumeTargetMessageId !== messageId
                ? messageId
                : undefined,
            );
          }
        }
      }

      // 2a. Persist processor-emitted data-* chunks (#19375 parity port).
      // The tool-call step's messageList is a local copy whose mutations don't
      // cross the step boundary, so non-transient data-* chunks emitted by
      // output processors during tool execution travel on the output record
      // and are committed here, into the messageList that gets serialized and
      // flushed to memory. Runs for every entry — including aborted/blocked/
      // provider-executed calls skipped by the commit loop above — because in
      // the main loop persistence happens at emission time, before any
      // tripwire or abort can intervene.
      for (const toolResult of toolResults) {
        for (const part of toolResult.processorDataParts ?? []) {
          persistProcessorDataChunk(messageList, part.messageId ?? messageId, part);
        }
      }

      // 2b. Sync the updated messageList back to the in-process registry.
      // The durable workflow deserializes a fresh MessageList on every step,
      // so updates (output-denied, tool results) are invisible to other
      // steps that read from the registry — in particular tool-call.ts's
      // doFlush() which persists messages before suspension. Without this
      // sync, a declined tool's output-denied state would never reach memory
      // if the workflow re-suspends on a subsequent iteration.
      if (registryEntry) {
        registryEntry.messageList = messageList;
      }

      // 3. Determine if we should continue
      // When tool errors occur, always continue the agentic loop so the model
      // can see the error messages (already added to messageList above) and
      // self-correct. This matches the regular agent's behaviour where both
      // ToolNotFoundError and generic tool execution errors are recoverable.
      //
      // Durable runs tools first (the tool-call foreach is unconditional), so
      // this override IS its tool-error recovery path: a step that finished
      // with `stop` (which durable otherwise treats as terminal) whose tool
      // result errored still continues. It does not trump `error`, `length`
      // or `content-filter`, matching the main loop: asking again repeats the
      // failure, truncation, or refusal (#29518). Both sides are pinned by
      // malformed-tool-args-terminal-finish.scenario.test.ts.
      const recoverFromToolErrors =
        toolResults.some(r => r.error !== undefined) &&
        !TOOL_CALL_TERMINAL_FINISH_REASONS.has(llmOutput.stepResult.reason);
      // A total deadline or abort from either the model step or a tool call, possibly on another
      // worker, stops the run without draining signals or starting another model call.
      const deadlineTimeout = llmOutput.deadlineTimeout ?? toolResults.find(r => r?.deadlineTimeout)?.deadlineTimeout;
      const runAborted = llmOutput.stepResult.reason === 'abort' || toolResults.some(r => r?.runAborted === true);
      const runStopped = runAborted || deadlineTimeout !== undefined;

      // A pending client call ends the turn so the client can answer it. Without this the
      // loop re-invoked the model on a result nobody produced.
      const hasPendingHITL = toolResults.some(isPendingClientCall);
      const tripwire = toolResults.find(r => r.tripwire)?.tripwire;
      // A tool finished the run's work (a channel reply marked final). Like a bail, it arrives on the
      // tool-call output, or on this step's own context in-process. Its post is out, so a failed
      // call beside it isn't worth another model call.
      const endedHere = takeEndRunAfterStep(requestContext);
      const toolEndedRun = endedHere || toolResults.some(r => r?.endsRun === true);
      const isContinued =
        runStopped || hasPendingHITL || toolEndedRun
          ? false
          : recoverFromToolErrors
            ? true
            : llmOutput.stepResult.isContinued;

      // Check if any delegation hook called ctx.bail(). The primary channel
      // is the tool-call step's serializable output: the hook writes the flag
      // by-reference to the RequestContext the tool was built with, which the
      // tool-call step consumes in-process and carries as `delegationBailed`
      // on its output — the only channel that survives the evented engine's
      // per-step RequestContext rehydration (G3). The requestContext read is
      // kept as a fallback for same-process paths where the flag lands on
      // this step's own instance.
      let delegationBailed = toolResults.some(r => r?.delegationBailed === true);
      if (requestContext?.get('__mastra_delegationBailed')) {
        delegationBailed = true;
        requestContext.set('__mastra_delegationBailed', false);
      }
      // Keep the first failure, so a later bail with no failure can't hide it.
      const tracingDelegationFailure = toolResults.find(r => r?.tracingDelegationFailure)?.tracingDelegationFailure;

      // When the live registry policy is absent and the serialized shadow is also absent
      // (e.g. a legacy snapshot predating `options.transform`), still check agent/Mastra-level
      // transforms so cold workers cannot bypass a redacting policy. Never consult fallbacks
      // when `options.transform` is defined: a per-call redacting policy must fail closed.
      const fallbackToolPayloadTransform =
        !registryEntry?.toolPayloadTransform && durableInitData.options?.transform === undefined && mastra
          ? resolveRunToolPayloadTransform({
              agentTransform: (() => {
                try {
                  return (mastra.getAgentById?.(_agentId) as any)?.getToolPayloadTransform?.();
                } catch {
                  return undefined;
                }
              })(),
              mastra: mastra as any,
            })
          : undefined;

      // Terminal delivery bypasses the model, so fail closed whenever the run
      // stopped, any call aborted, or a processor/payload transform could
      // otherwise redact/block the tool result. Those policies retain the
      // ordinary model continuation path.
      const terminalDeliveryIsSafe =
        !runStopped &&
        !toolResults.some(r => r?.aborted === true) &&
        !leavesOutputProcessorsToCaller(durableInitData.options, registryEntry, requestContext, _runId) &&
        outputProcessorsAllowTerminalToolResult(effectiveOutputProcessors) &&
        toolPayloadTransformAllowsTerminalToolResult(
          registryEntry?.toolPayloadTransform ?? fallbackToolPayloadTransform,
          durableInitData.options?.transform !== undefined,
        ) &&
        llmOutput.stepResult.reason !== 'tripwire' &&
        // Terminal delivery replaces the ordinary assistant answer. A mixed
        // text+tool step has already streamed that text, so bypassing the next
        // model iteration would make live and persisted output disagree.
        !(typeof llmOutput.text === 'string' && llmOutput.text.length > 0);
      const terminalToolResult = terminalDeliveryIsSafe
        ? await resolveTerminalToolResult({
            calls: toolResults,
            tools: registryTools as any,
            runId: _runId,
            abortSignal: runAbortSignal,
            onPolicyFailure: error =>
              (mastra as Mastra | undefined)
                ?.getLogger?.()
                ?.warn?.(`[DurableAgent][TerminalToolResult] ${error.message}`, { runId: _runId }),
          })
        : undefined;

      // 4. Carry the deferred step-finish after tool-result chunks have been
      // emitted. The loop predicate adds step content and emits it after resolving
      // continuation policy, avoiding duplicate tool results in persisted snapshots
      // (#26348). Fork: a terminal result rides in the step-finish payload so the
      // finalizer's authoritative terminal step-finish can be verified against
      // its envelope (tool-result -> terminal-result -> step-finish).
      const deferredChunk = llmOutput.deferredStepFinishChunk as any;
      const deferredStepFinishChunk = deferredChunk
        ? {
            ...deferredChunk,
            payload: {
              ...deferredChunk.payload,
              stepResult: {
                ...deferredChunk.payload?.stepResult,
                isContinued,
              },
              ...(terminalToolResult ? { terminalToolResult } : {}),
            },
          }
        : undefined;

      // 5. Build the output
      const serializedMessageList = messageList.serialize();
      // This step and its tool results are complete; a total deadline from here on saves up to this point.
      // A copy, since the serialized state shares parts with the live list the next step appends to.
      // JSON rather than structuredClone: message metadata can hold callbacks, which have no place in memory.
      // Only runs with a total deadline read it, so others skip the copy.
      if (registryEntry?.timeoutTotalMs) {
        registryEntry.completedStepsState = JSON.parse(JSON.stringify(serializedMessageList));
        registryEntry.settledToolResults = undefined;
      }
      const output: DurableAgenticExecutionOutput = {
        ...(await storeMessageListState(params, serializedMessageList)),
        messageId,
        stepResult: {
          ...llmOutput.stepResult,
          isContinued,
        },
        toolResults,
        output: {
          text: llmOutput.text,
          toolCalls: llmOutput.toolCalls,
          usage: llmOutput.stepResult.totalUsage ?? {
            inputTokens: undefined,
            outputTokens: undefined,
            totalTokens: undefined,
          },
          steps: [], // Steps are accumulated at the loop level
          // Recorded on the step record; stopWhen reads it, and the deferred
          // step-finish chunk returns it as stream.steps content.
          content: compactDurableStepContent(
            messageList.get.response.aiV5.modelContent(
              -1,
              llmOutput.toolCalls.map(call => call.toolCallId),
            ),
            toolResults,
          ),
        },
        state: {
          ...state,
          threadExists: state.threadExists,
        },
        processorRetryCount: llmOutput.processorRetryCount,
        processorRetryFeedback: llmOutput.processorRetryFeedback,
        modelEntryId: llmOutput.modelEntryId,
        modelSpanData: llmOutput.modelSpanData,
        responseRecoveryConsumed: llmOutput.responseRecoveryConsumed,
        ...(llmOutput.recoveryToolCeiling ? { recoveryToolCeiling: llmOutput.recoveryToolCeiling } : {}),
        releasedToolResultIds: llmOutput.releasedToolResultIds,
        delegationBailed,
        tracingDelegationFailure,
        tracingTermination: llmOutput.tracingTermination,
        ...(suspensionReportedUsage ? { suspensionReportedUsage } : {}),
        ...(deadlineTimeout ? { deadlineTimeout } : {}),
        ...(runAborted ? { runAborted } : {}),
        // The model step or a tool call of this iteration closed the produced thread stream with a tripwire part.
        ...(llmOutput.threadTripwire || toolResults.some(result => result?.threadTripwire === true)
          ? { threadTripwire: true }
          : {}),
        deferredStepFinishChunk,
        ...(terminalToolResult ? { terminalToolResult } : {}),
        completionStartTime: llmOutput.completionStartTime,
        timeToFirstTokenMs: llmOutput.timeToFirstTokenMs,
        response: llmOutput.response,
      };

      // Close the MODEL_STEP span for tool-calling iterations: the LLM step defers it so
      // tool calls can nest under it, and the tools have now run. No-ops without tool calls.
      // The span was already rebuilt earlier so MAPPING child spans could nest under it.
      if (stepSpan) {
        try {
          const pendingPayload = llmOutput.stepFinishPayload as any;
          const signal = runAbortSignal ?? params.abortSignal;
          const abortReason = getAbortReason(signal);
          // A late run abort does not change completed tool work. Only calls
          // that actually observed cancellation (or failed pre-dispatch due to
          // cancellation/deadline) interrupt this logical step.
          const interrupted = toolResults.some(
            result =>
              result.aborted ||
              (result.mappingError !== undefined && runStopped) ||
              (result.error !== undefined && (result.runAborted === true || result.deadlineTimeout !== undefined)),
          );
          const termination = interrupted
            ? isMastraTimeoutError(abortReason)
              ? executionFailureTermination(abortReason)
              : deadlineTimeout
                ? executionFailureTermination(
                    new MastraTimeoutError({
                      timeoutType: deadlineTimeout.timeoutType,
                      timeoutMs: deadlineTimeout.timeoutMs,
                    }),
                  )
                : agentLoopTermination({ finishReason: 'abort' })
            : agentLoopTermination({
                stopCause: 'model_finished',
                finishReason: tripwire ? 'tripwire' : llmOutput.stepResult.reason,
                tripwire,
              });
          stepSpan.end({
            ...termination,
            ...(interrupted ? { outcome: 'interrupted' as const } : {}),
            output: {
              text: llmOutput.text,
              toolCalls: llmOutput.toolCalls,
            },
            attributes: {
              usage: extractUsageMetrics(pendingPayload?.output?.usage, pendingPayload?.metadata?.providerMetadata),
              finishReason: pendingPayload?.stepResult?.reason,
              isContinued: pendingPayload?.stepResult?.isContinued,
            },
          });
        } catch (error) {
          // Span bookkeeping must never break the merge step.
          mastra?.getLogger?.()?.warn?.(`[DurableAgent] Failed to close model_step span: ${error}`);
        }
      }

      // savePerStep: persist this step before the loop continues, like the regular agent's
      // onStepFinish. The final step is saved by finalize-run. Observational memory saves on its
      // own, and a save here would corrupt its bookkeeping (same exclusion as finalize-run).
      if (
        isContinued &&
        state.savePerStep &&
        !state.observationalMemory &&
        !state.memoryConfig?.readOnly &&
        state.threadId &&
        state.resourceId
      ) {
        // Reusable bound read (fork): authorization must use this execution's own entry, never an
        // untrusted unbound worker placeholder.
        const authorizationEntry = getReusableRunRegistryEntry(_runId, durableInitData.runtimeBindingId, mastra);
        const authorizationRequestContext = authorizationEntry?.requestContext ?? requestContext;
        const authorizeMemory = (permission: Parameters<typeof authorizeDurableMemory>[1]['permission']) =>
          authorizeDurableMemory(getDurableMemoryAuthorizationChecks(authorizationEntry), {
            mastra: mastra as Mastra | undefined,
            user: authorizationRequestContext?.get('user'),
            threadId: state.threadId!,
            resourceId: state.resourceId!,
            agentId: _agentId,
            requestContext: authorizationRequestContext,
            permission,
            actor: (getInitData?.() as DurableAgenticWorkflowInput | undefined)?.options?.actor,
          });
        await authorizeMemory(MastraFGAPermissions.MEMORY_WRITE);
        if (!state.threadExists) await authorizeMemory(MastraFGAPermissions.MEMORY_READ);
        try {
          // Re-read the entry: tool-call may have rebuilt the save queue into it. A connect()
          // worker in another process has none until something rebuilds it.
          // Bound read: a reused caller runId must not borrow another execution's queue.
          const boundEntry = getReusableRunRegistryEntry(_runId, durableInitData.runtimeBindingId, mastra);
          let saveQueueManager = boundEntry?.saveQueueManager;
          let memory = boundEntry?.memory;
          if (!saveQueueManager && mastra) {
            const rebuilt = await rebuildRunToolsFromMastra({
              mastra: mastra as Mastra,
              runId: _runId,
              runtimeBindingId: durableInitData.runtimeBindingId,
              agentId: _agentId,
              agentVersionId: getInitData<DurableAgenticWorkflowInput>()?.agentVersionId,
              state,
              toolsMetadata: (await loadRunConstants(params, durableInitData)).toolsMetadata ?? [],
              // The transcript may ride in workflow state rather than the
              // iteration input (#26221); the rebuild needs its memoryInfo
              // (observational-memory source write guard) either way.
              messageListState: await readMessageListState(params, durableInitData),
              requestContextEntries: durableInitData.requestContextEntries,
              options: (getInitData?.() as DurableAgenticWorkflowInput | undefined)?.options,
              requestContext,
              restoreTrace: {
                caller: 'mapping',
                reason: 'save-queue-missing',
                parent: async () => {
                  if (!mastra?.observability?.getSelectedInstance({ requestContext })) return undefined;
                  const initData = getInitData<DurableAgenticWorkflowInput>();
                  const { agentSpanData } = await loadRunConstants(params, initData);
                  return segmentAgentSpan(
                    mastra as Mastra | undefined,
                    requestContext,
                    _runId,
                    { ...initData, agentSpanData },
                    getRunRegistryEntry(_runId, mastra as Mastra | undefined),
                  );
                },
              },
            });
            saveQueueManager = rebuilt?.saveQueueManager;
            memory = rebuilt?.memory;
          }
          if (saveQueueManager) {
            if (!state.threadExists && memory) {
              const thread = await memory.getThreadById?.({ threadId: state.threadId });
              if (!thread) {
                await memory.createThread?.({
                  threadId: state.threadId,
                  resourceId: state.resourceId,
                  memoryConfig: state.memoryConfig,
                });
              }
              output.state = { ...output.state, threadExists: true };
            }
            await saveQueueManager.flushMessages(messageList, state.threadId, state.memoryConfig, {
              beforePersist: () =>
                assertExecutionOwned({ runId: _runId, agentId: _agentId, requestContext, mastra: mastra as Mastra }),
            });
          }
        } catch (error) {
          if (isExecutionFenceError(error)) throw error;
          mastra?.getLogger?.()?.warn?.(`[DurableAgent] Failed to save step: ${error}`);
        }
      }

      return output;
    },
  });
}
