import type { StepResult, ToolSet } from '@internal/ai-sdk-v5';
import { z } from 'zod/v4';
import { sanitizeToolName } from '../../../agent/message-list/utils/tool-name';
import { TripWire } from '../../../agent/trip-wire';
import { createObservabilityContext } from '../../../observability';
import {
  ProcessorRunner,
  outputProcessorsSupportStream,
  outputProcessorsSupportToolResult,
} from '../../../processors/runner';
import { DefaultStepResult } from '../../../stream/aisdk/v5/output-helpers';
import { safeEnqueue } from '../../../stream/base';
import type { ChunkType, ProviderMetadata, TripwirePayload } from '../../../stream/types';
import { ChunkFrom } from '../../../stream/types';
import {
  toolPayloadTransformAllowsTerminalToolResult,
  transformToolPayloadForTargets,
  withToolPayloadTransformMetadata,
  withToolPayloadTransformProviderMetadata,
} from '../../../tools/payload-transform';
import { findProviderToolByName } from '../../../tools/provider-tool-utils';
import type { ModelFacingValidationError } from '../../../tools/validation';
import { createStep } from '../../../workflows/workflow';
import { readScoped, writeScoped } from '../../run-scope-access';
import type { RunScopeContext } from '../../run-scope-access';
import {
  DELEGATION_BAILED_KEY,
  DELEGATION_FAILURE_KEY,
  STEP_CONTENT_KEY,
  STEP_TOOLS_KEY,
  TOOL_PAYLOAD_TRANSFORM_KEY,
} from '../../run-scope-keys';
import { takeDelegationFailure } from '../../shared/delegation-outcome';
import { readToolResultFromMessageList } from '../../shared/read-tool-result';
import { readStepContent, stepWasRolledBack } from '../../shared/step-content';
import {
  computeModelOutputProviderMetadata,
  hasToolResultProcessor,
  readModelOutput,
  resolveModelOutputAfterToolResultProcessors,
  snapshotToolResult,
  withToolResultStatusProviderMetadata,
} from '../../shared/steps/tool-result-commit-core';
import { TOOL_CALL_TERMINAL_FINISH_REASONS } from '../../shared/terminal-finish-reasons';
import { outputProcessorsAllowTerminalToolResult, resolveTerminalToolResult } from '../../shared/terminal-tool-result';
import { takeEndRunAfterStep } from '../../shared/tool-ended-run';
import type { OuterLLMRun } from '../../types';
import { deserializeToolError, getSubAgentErrorResult } from '../errors';
import { llmIterationOutputSchema, toolCallOutputSchema } from '../schema';
import { persistDeniedApproval } from './persist-denied-approval';
import { processAndEnqueueOutputChunk } from './process-output-chunk';

export function createLLMMappingStep<Tools extends ToolSet = ToolSet, OUTPUT = undefined>(
  { models, _internal, ...rest }: OuterLLMRun<Tools, OUTPUT>,
  llmExecutionStep: any,
) {
  const scopeCtx: RunScopeContext = { mastra: rest.mastra, runId: rest.runId, _internal };
  /**
   * Output processor handling for tool-result and tool-error chunks.
   *
   * LLM-generated chunks (text-delta, tool-call, etc.) are processed through output processors
   * in the Inner MastraModelOutput (llm-execution-step.ts). However, tool-result and tool-error
   * chunks are created HERE after tool execution completes, so they would bypass the output
   * processor pipeline if we just enqueued them directly.
   *
   * To ensure output processors receive ALL chunk types (including tool-result), we create
   * a ProcessorRunner here that uses the SAME processorStates map as the Inner MastraModelOutput.
   * This ensures:
   * 1. Processors see tool-result chunks in processOutputStream
   * 2. Processor state (streamParts, customState) is shared across all chunks
   * 3. Blocking/tripwire works correctly for tool results
   *
   * The same runner also dispatches processToolResult, so it exists whenever any
   * processor implements either hook. Chunks go through processPart only when a
   * processor implements processOutputStream; a processor with only
   * processToolResult must still run.
   */
  const processorsSupportStream = outputProcessorsSupportStream(rest.outputProcessors);
  const processorsSupportToolResult = outputProcessorsSupportToolResult(rest.outputProcessors);
  const processorRunner =
    (processorsSupportStream || processorsSupportToolResult) && rest.logger
      ? new ProcessorRunner({
          inputProcessors: [],
          outputProcessors: rest.outputProcessors,
          logger: rest.logger,
          agentName: 'LLMMappingStep',
          processorStates: rest.processorStates,
          agent: rest.agent,
        })
      : undefined;

  // Build observability context from modelSpanTracker if tracing context is available
  const observabilityContext = createObservabilityContext(rest.modelSpanTracker?.getTracingContext());

  // Create a ProcessorStreamWriter from outputWriter so processOutputStream can emit custom chunks
  const streamWriter = rest.outputWriter
    ? { custom: async (data: { type: string }) => rest.outputWriter(data as ChunkType<OUTPUT>) }
    : undefined;
  // Set when this step publishes a tripwire or aborts the run, which ends the run's stream (see endAtStoppedBatch).
  let publishedTripwire = false;
  let abortedRun = false;
  // The first failure publishing a decline restored from an earlier version's snapshot (an output
  // processor or `onChunk` failed on it; see processDeniedApproval). The step maps the batch's other
  // settled calls first, then fails the run with it. An envelope, so a reasonless rejection counts.
  let restoredDeclineFailure: { error: unknown } | undefined;
  // The tripwire of the first decline restored from an earlier version's snapshot that an output
  // processor blocked (see processDeniedApproval). Held, not published, while the batch's other settled
  // calls are mapped; then the run ends with it (see endAtHeldRestoredDeclineTripwire).
  let heldRestoredDeclineTripwire: TripwirePayload | undefined;
  // Helper function to process a chunk through output processors and enqueue it.
  // Returns the processed chunk, or null if the chunk was blocked by a processor.
  // With `holdTripwire`, a block hands its tripwire to that callback instead of publishing it.
  async function processAndEnqueueChunk(
    chunk: ChunkType<OUTPUT>,
    terminalResolutionState: { toolResultBlocked: boolean },
    holdTripwire?: (tripwire: TripwirePayload) => void,
  ): Promise<ChunkType<OUTPUT> | null> {
    // The call settles with this terminal, whatever the processors make of the chunk: the run's output
    // records it first, out of band (see `MastraModelOutput._recordSettledToolCall`).
    if (chunk.type === 'tool-result' || chunk.type === 'tool-error' || chunk.type === 'tool-output-denied') {
      rest.streamState?.recordSettledToolCall?.(chunk.payload.toolCallId, chunk.payload.toolName, chunk.type);
    }
    return processAndEnqueueOutputChunk(chunk, {
      runner: processorsSupportStream ? processorRunner : undefined,
      processorStates: rest.processorStates,
      observabilityContext,
      requestContext: rest.requestContext,
      messageList: rest.messageList,
      streamWriter,
      controller: rest.controller,
      onBlocked: tripwire => {
        terminalResolutionState.toolResultBlocked = true;
        if (holdTripwire) holdTripwire(tripwire);
        else publishedTripwire = true;
      },
      holdTripwire: holdTripwire !== undefined,
    });
  }

  /**
   * Run processToolResult on all output processors that implement it.
   *
   * Fires after tool.execute() returns and before the tool-result chunk is enqueued
   * to streaming clients / fed to the next LLM call. Symmetric with processOutputStep
   * (which fires before tool execution).
   *
   * Returns true on success (caller proceeds with chunk emission). Returns false on
   * tripwire (caller should emit a tripwire chunk and stop).
   */
  async function runToolResultProcessors(args: {
    chunk: ChunkType<OUTPUT> & {
      payload: { toolCallId: string; toolName: string; args?: unknown; result?: unknown; providerExecuted?: boolean };
    };
    stepNumber: number;
    steps: Array<StepResult<ToolSet>>;
    modelOutput?: unknown;
  }): Promise<{ ok: true; ran: boolean } | { ok: false; tripwire: TripWire }> {
    if (!processorRunner || !processorsSupportToolResult) {
      return { ok: true, ran: false };
    }
    const { chunk, stepNumber, steps, modelOutput } = args;
    try {
      await processorRunner.runProcessToolResult({
        steps,
        messages: rest.messageList.get.all.db(),
        messageList: rest.messageList,
        stepNumber,
        toolName: chunk.payload.toolName,
        toolCallId: chunk.payload.toolCallId,
        toolArgs: chunk.payload.args,
        result: chunk.payload.result,
        modelOutput,
        providerExecuted: chunk.payload.providerExecuted,
        ...observabilityContext,
        requestContext: rest.requestContext,
        retryCount: 0,
        writer: streamWriter,
        abortSignal: rest.options?.abortSignal,
      });

      // Sync any processor mutation back into the chunk so streaming clients see
      // the post-processor value, not the raw tool return. Rely on the shared
      // newest-matching-invocation pending stop (matching unscoped processor
      // writes) rather than hard-filtering by `initialResult.messageId`, which
      // can differ after signal interjection rotation, message merging, or OM sealing.
      const postProcessorResult = readToolResultFromMessageList(rest.messageList, chunk.payload.toolCallId);
      if (postProcessorResult !== undefined && postProcessorResult !== chunk.payload.result) {
        (chunk.payload as { result: unknown }).result = postProcessorResult;
      }
      return { ok: true, ran: true };
    } catch (error) {
      if (error instanceof TripWire) {
        return { ok: false, tripwire: error };
      }
      throw error;
    }
  }

  /**
   * Emit a tripwire chunk to the stream so MastraModelOutput captures it as the
   * step result. Mirrors the tripwire emission in processAndEnqueueChunk.
   */
  function emitTripwireChunk(tripwire: TripWire): void {
    publishedTripwire = true;
    safeEnqueue(rest.controller, {
      type: 'tripwire',
      payload: {
        reason: tripwire.message || 'Tool result blocked by processor',
        retry: tripwire.options?.retry,
        metadata: tripwire.options?.metadata,
        processorId: tripwire.processorId,
      },
    } as ChunkType<OUTPUT>);
  }

  const mappingStep = createStep({
    id: 'llmExecutionMappingStep',
    inputSchema: z.array(toolCallOutputSchema),
    outputSchema: llmIterationOutputSchema,
    execute: async ({ inputData, getStepResultAsync, bail }) => {
      const terminalResolutionState = { toolResultBlocked: false };
      const initialResult = await getStepResultAsync(llmExecutionStep);
      // A tool finished the run's work (a channel reply marked final). Taken on every path
      // out of this step, so a request context reused by a later run carries no stale mark.
      const toolEndedRun = takeEndRunAfterStep(rest.requestContext);
      // A processToolResult abort is terminal for the run: stop processing the
      // remaining tool results and end the loop instead of calling the model again.
      const bailOnToolResultTripwire = (tripwire: TripWire) => {
        emitTripwireChunk(tripwire);
        initialResult.stepResult.reason = 'tripwire';
        initialResult.stepResult.isContinued = false;
        refreshLatestStepResult();
        return bail({
          ...initialResult,
          messages: {
            all: rest.messageList.get.all.aiV5.model(),
            user: rest.messageList.get.input.aiV5.model(),
            nonUser: rest.messageList.get.response.aiV5.model(),
          },
        });
      };

      /**
       * llm-execution-step creates the latest StepResult before local tools run.
       * Once this mapping step persists their result, error, or denial on the
       * MessageList, rebuild that result so the next processInputStep call sees
       * the completed tool interaction through the documented StepResult
       * `toolCalls`/`toolResults` accessors.
       */
      const refreshLatestStepResult = () => {
        const steps = initialResult?.output?.steps;
        if (!Array.isArray(steps) || steps.length === 0) return;

        const latestStep = steps.at(-1);
        // A rolled-back retry attempt has no parts left to re-extract.
        if (!latestStep || stepWasRolledBack(latestStep)) return;
        const refreshedContent = readStepContent(
          rest.messageList,
          steps,
          steps.length - 1,
          readScoped(scopeCtx, STEP_CONTENT_KEY, 'stepContent'),
        );
        // A list that no longer holds this step's parts (a durable run rebuilds it) must
        // not wipe the content already captured. Content a processor removed on purpose
        // is still read as empty from the step's own location.
        if (!refreshedContent) return;

        steps[steps.length - 1] = new DefaultStepResult({
          content: refreshedContent,
          finishReason: latestStep.finishReason,
          providerMetadata: latestStep.providerMetadata,
          request: latestStep.request,
          response: {
            ...latestStep.response,
            messages: rest.messageList.get.response.aiV5.model(),
          },
          tripwire: latestStep.tripwire,
          usage: latestStep.usage,
          warnings: latestStep.warnings,
        });
      };

      /**
       * Compute toModelOutput for a successful tool call and return providerMetadata
       * with the result stored at mastra.modelOutput.
       *
       * Looks up the tool from dynamically loaded tools (`_internal.stepTools`, e.g. via
       * ToolSearchProcessor) first, then falls back to the agent's static tool definitions.
       *
       * When toModelOutput is defined, the transform runs under a MAPPING child span so
       * traces can distinguish "never invoked" from "ran no-op" from "ran transforming."
       */
      function resolveMappingTool(toolName: string) {
        return ((
          readScoped(scopeCtx, STEP_TOOLS_KEY, 'stepTools') as
            | Record<string, { toModelOutput?: (output: unknown) => unknown }>
            | undefined
        )?.[toolName] ?? rest.tools?.[toolName]) as { toModelOutput?: (output: unknown) => unknown } | undefined;
      }

      async function getProviderMetadataWithModelOutput(toolCall: {
        toolName: string;
        toolCallId?: string;
        result?: unknown;
        validationError?: ModelFacingValidationError;
        providerMetadata?: Record<string, unknown>;
      }) {
        return computeModelOutputProviderMetadata({
          tool: resolveMappingTool(toolCall.toolName),
          toolName: toolCall.toolName,
          toolCallId: toolCall.toolCallId,
          result: toolCall.result,
          validationError: toolCall.validationError,
          existingProviderMetadata: toolCall.providerMetadata,
          parentSpan: observabilityContext?.tracingContext?.currentSpan,
        });
      }

      /**
       * Classify the final recorded result with the executed tool's own
       * `resultStatus`. The tool is resolved with the same ladder the
       * tool-call step executes it with (key, provider name, then id).
       */
      function classifyRecordedToolResult(
        toolName: string,
        result: unknown,
        providerMetadata: Record<string, unknown> | undefined,
      ) {
        const findTool = (tools: ToolSet | undefined) =>
          tools?.[toolName] ??
          findProviderToolByName(tools, toolName) ??
          Object.values(tools ?? {}).find(candidate => (candidate as { id?: unknown })?.id === toolName);
        const stepTools = readScoped(scopeCtx, STEP_TOOLS_KEY, 'stepTools') as ToolSet | undefined;
        const tool = (findTool(stepTools) ?? findTool(rest.tools as ToolSet | undefined)) as
          | { resultStatus?: (output: unknown) => unknown }
          | undefined;
        return withToolResultStatusProviderMetadata({ tool, result, providerMetadata });
      }

      async function transformToolChunk(
        chunk: ChunkType<OUTPUT>,
        toolCall: {
          toolName: string;
          toolCallId: string;
          args?: unknown;
          result?: unknown;
          error?: unknown;
          providerMetadata?: Record<string, unknown>;
        },
        phase: 'input-available' | 'output-available' | 'error' | 'approval',
      ): Promise<ChunkType<OUTPUT>> {
        const stepTools = readScoped(scopeCtx, STEP_TOOLS_KEY, 'stepTools') as ToolSet | undefined;
        const tool =
          stepTools?.[toolCall.toolName] ||
          findProviderToolByName(stepTools, toolCall.toolName) ||
          Object.values(stepTools || {}).find((t: any) => `id` in t && t.id === toolCall.toolName) ||
          rest.tools?.[toolCall.toolName] ||
          findProviderToolByName(rest.tools, toolCall.toolName) ||
          Object.values(rest.tools || {}).find((t: any) => `id` in t && t.id === toolCall.toolName);
        const source = {
          policy: readScoped(scopeCtx, TOOL_PAYLOAD_TRANSFORM_KEY, 'toolPayloadTransform'),
          toolTransform: (tool as { transform?: unknown } | undefined)?.transform as any,
        };
        const inputTransform = await transformToolPayloadForTargets(
          {
            phase: 'input-available',
            toolName: toolCall.toolName,
            toolCallId: toolCall.toolCallId,
            input: toolCall.args,
            providerMetadata: toolCall.providerMetadata,
          },
          source,
          rest.logger,
        );
        const transform =
          phase === 'input-available'
            ? undefined
            : await transformToolPayloadForTargets(
                {
                  phase,
                  toolName: toolCall.toolName,
                  toolCallId: toolCall.toolCallId,
                  input: toolCall.args,
                  output: toolCall.result,
                  error: toolCall.error,
                  providerMetadata: toolCall.providerMetadata,
                },
                source,
                rest.logger,
              );

        return withToolPayloadTransformMetadata(withToolPayloadTransformMetadata(chunk, inputTransform), transform);
      }

      /**
       * Run processToolResult for one resolved tool call, then settle the model
       * output a processor may have rewritten (or re-mapped from a rewritten
       * result) so the commit, the stream chunk and the next prompt all carry it.
       */
      async function runToolResultProcessorsForCall(
        chunk: ChunkType<OUTPUT>,
        toolCall: {
          toolName: string;
          toolCallId: string;
          providerExecuted?: boolean;
          aborted?: boolean;
          validationError?: ModelFacingValidationError;
        },
        providerMetadata: Record<string, unknown> | undefined,
        stepNumber: number,
        steps: Array<StepResult<ToolSet>>,
      ): Promise<
        { ok: true; providerMetadata: Record<string, unknown> | undefined } | { ok: false; tripwire: TripWire }
      > {
        const payload = (chunk as { payload: { result?: unknown; providerMetadata?: unknown } }).payload;
        const resultBeforeProcessors = payload.result;
        const mappingTool = resolveMappingTool(toolCall.toolName);
        const resultSnapshotBeforeProcessors =
          mappingTool?.toModelOutput && hasToolResultProcessor(rest.outputProcessors)
            ? snapshotToolResult(resultBeforeProcessors)
            : undefined;
        const trResult = await runToolResultProcessors({
          chunk: chunk as ChunkType<OUTPUT> & {
            payload: {
              toolCallId: string;
              toolName: string;
              args?: unknown;
              result?: unknown;
              providerExecuted?: boolean;
            };
          },
          stepNumber,
          steps,
          modelOutput: readModelOutput(providerMetadata),
        });
        if (!trResult.ok) return trResult;
        if (toolCall.providerExecuted || toolCall.aborted) return { ok: true, providerMetadata };

        const mapped = trResult.ran
          ? await resolveModelOutputAfterToolResultProcessors({
              messageList: rest.messageList,
              tool: mappingTool,
              toolName: toolCall.toolName,
              toolCallId: toolCall.toolCallId,
              resultBeforeProcessors,
              resultSnapshotBeforeProcessors,
              providerMetadata,
              // Read from the live result by the tool-call step, beside the result.
              validationError: toolCall.validationError,
              parentSpan: observabilityContext?.tracingContext?.currentSpan,
            })
          : providerMetadata;
        // Classify the recorded, post-processor result for Harness receipts.
        const resolved = classifyRecordedToolResult(toolCall.toolName, payload.result, mapped);
        if (resolved !== providerMetadata) payload.providerMetadata = resolved;
        return { ok: true, providerMetadata: resolved };
      }

      // A declined approval has no `result` but is fully resolved — it must not be mistaken for a
      // pending HITL/deferred tool call (which would otherwise suspend or stall the loop).
      const isDeniedApproval = (toolCall: { approval?: { approved?: boolean } }) =>
        toolCall?.approval?.approved === false;
      // A declined approval has no `result`: persist it as `output-denied` with the approval
      // decision. The tool-call step published the terminal `tool-output-denied` chunk when it
      // resolved the decline (#20880), and returned the input transform metadata it computed in
      // the call's `providerMetadata`. Persist that as is: the transform does not run again here,
      // where a resume after the rest of the batch parked may no longer have the same policy.
      // Never invoke toModelOutput or output-phase transforms that expect the tool's output schema.
      const generateMessageId = () => _internal?.generateId?.() ?? crypto.randomUUID();
      const processDeniedApproval = async (toolCall: z.infer<typeof toolCallOutputSchema>) => {
        if (toolCall.declinePublished) {
          persistDeniedApproval(
            rest.messageList,
            toolCall,
            toolCall.providerMetadata as ProviderMetadata | undefined,
            generateMessageId,
            initialResult.messageId,
          );
          return;
        }
        // A decline without the mark comes from a batch that suspended before the tool-call step
        // published declines, and is restored from that snapshot without running the step again.
        // Nothing published it: transform, publish and persist it here, once. The run's output
        // records the call first, out of band (`recordRestoredDecline`), so a consumer that tracks the
        // run's calls can end a call that the run's earlier segment answered without publishing. The
        // record is not on the chunk: a processor or stream transform may replace or drop the chunk,
        // and cannot add the record to another call.
        //
        // An output processor that fails on the decline leaves it unpublished and unrecorded, like a
        // fresh decline (see the tool-call step's publishDeclinedApproval). The batch's other settled
        // calls are still mapped, published and recorded once; then the run fails with the error
        // (`restoredDeclineFailure`). An `onChunk` that fails on the published decline fails the run
        // the same way, after the decline is recorded. One that blocks the decline keeps it private and
        // holds its tripwire, as the tool-call step does for a fresh decline: the other settled calls are
        // mapped, then the run ends with that tripwire (`heldRestoredDeclineTripwire`), so no later
        // model step or tool runs.
        const chunk = await transformToolChunk(
          {
            type: 'tool-output-denied',
            runId: rest.runId,
            from: ChunkFrom.AGENT,
            payload: {
              toolCallId: toolCall.toolCallId,
              toolName: toolCall.toolName,
              args: structuredClone(toolCall.args),
              approval: { id: toolCall.approval!.id, approved: false as const, reason: toolCall.approval!.reason },
            },
          },
          toolCall,
          'input-available',
        );
        const providerMetadata = withToolPayloadTransformProviderMetadata(
          toolCall.providerMetadata as ProviderMetadata | undefined,
          structuredClone(chunk.metadata),
        ) as ProviderMetadata | undefined;
        rest.streamState?.recordRestoredDecline?.(toolCall.toolCallId);
        let processed: ChunkType<OUTPUT> | null;
        try {
          processed = await processAndEnqueueChunk(chunk, terminalResolutionState, tripwire => {
            heldRestoredDeclineTripwire ??= tripwire;
          });
        } catch (error) {
          restoredDeclineFailure ??= { error };
          return;
        }
        persistDeniedApproval(rest.messageList, toolCall, providerMetadata, generateMessageId, initialResult.messageId);
        if (!processed) return;
        try {
          await rest.options?.onChunk?.(processed);
        } catch (error) {
          restoredDeclineFailure ??= { error };
        }
      };
      const persistResolvedToolCall = (
        toolCall: z.infer<typeof toolCallOutputSchema>,
        resolvedPart: Parameters<typeof rest.messageList.updateToolInvocation>[0],
      ) => {
        const persistPart = (
          part: Parameters<typeof rest.messageList.updateToolInvocation>[0],
          replaceArgs = false,
          targetMessageId?: string,
        ) => {
          const updateOpts =
            replaceArgs || targetMessageId !== undefined
              ? {
                  ...(replaceArgs ? { replaceArgs: true } : {}),
                  ...(targetMessageId !== undefined ? { messageId: targetMessageId } : {}),
                }
              : undefined;
          const updated = updateOpts
            ? rest.messageList.updateToolInvocation(part, undefined, updateOpts)
            : rest.messageList.updateToolInvocation(part);
          if (!updated) {
            const fallbackMsg = {
              id: _internal?.generateId?.() ?? crypto.randomUUID(),
              role: 'assistant' as const,
              content: { format: 2 as const, parts: [part] },
              createdAt: new Date(),
            };
            if (targetMessageId !== undefined) {
              rest.messageList.add(fallbackMsg, 'response', { merge: false });
            } else {
              rest.messageList.add(fallbackMsg, 'response');
            }
          }
        };
        const resolvedToolCallId = toolCall.resumeTargetToolCallId ?? toolCall.toolCallId;
        const resolvedTargetMessageId = toolCall.resumeTargetMessageId;
        const hasDistinctTarget =
          resolvedToolCallId !== toolCall.toolCallId ||
          (resolvedTargetMessageId !== undefined && resolvedTargetMessageId !== initialResult.messageId);
        const runningBgTask = (
          resolvedPart.providerMetadata as
            | { mastra?: { backgroundTask?: { taskId?: string; status?: string } } }
            | undefined
        )?.mastra?.backgroundTask;
        // Recheck immediately before persisting a 'running' background placeholder:
        // a fast task may have already settled into messageList while output mapping ran.
        const isAlreadyTerminalInMessageList = (callId: string, scopedMessageId?: string): boolean => {
          if (runningBgTask?.status !== 'running' || !runningBgTask.taskId) return false;
          for (const msg of rest.messageList.get.all.db()) {
            if (msg.role !== 'assistant' || !msg.content?.parts) continue;
            if (scopedMessageId !== undefined && msg.id !== scopedMessageId) continue;
            for (const part of msg.content.parts) {
              if (part.type !== 'tool-invocation' || part.toolInvocation?.toolCallId !== callId) continue;
              const bg = (
                part.providerMetadata as { mastra?: { backgroundTask?: { taskId?: string; status?: string } } }
              )?.mastra?.backgroundTask;
              if (bg?.taskId === runningBgTask.taskId && (bg.status === 'completed' || bg.status === 'failed')) {
                return true;
              }
            }
          }
          return false;
        };
        const hasVerifiedApprovedArgs = toolCall.approvedArgs !== undefined;
        if (!isAlreadyTerminalInMessageList(resolvedToolCallId, resolvedTargetMessageId)) {
          persistPart(
            {
              ...resolvedPart,
              toolInvocation: {
                ...resolvedPart.toolInvocation,
                toolCallId: resolvedToolCallId,
                ...(hasVerifiedApprovedArgs ? { args: toolCall.approvedArgs } : {}),
              },
            },
            hasVerifiedApprovedArgs,
            resolvedTargetMessageId,
          );
        }

        if (hasDistinctTarget) {
          const currentMessageScope =
            resolvedTargetMessageId !== undefined && resolvedTargetMessageId !== initialResult.messageId
              ? initialResult.messageId
              : undefined;
          if (!isAlreadyTerminalInMessageList(toolCall.toolCallId, currentMessageScope)) {
            const { approval: _approval, ...syntheticInvocation } = resolvedPart.toolInvocation;
            persistPart(
              {
                ...resolvedPart,
                toolInvocation: {
                  ...syntheticInvocation,
                  toolCallId: toolCall.toolCallId,
                },
              },
              false,
              currentMessageScope,
            );
          }
        }
      };

      // A restored decline an output processor blocked ends the run once the batch's other settled calls are
      // mapped, as a fresh decline that was blocked does (see endAtStoppedBatch): with its held tripwire,
      // unless a settled call's own processing already ended the stream with one. The iteration stops there,
      // so no later model step or tool runs.
      const endAtHeldRestoredDeclineTripwire = (tripwire: TripwirePayload) => {
        if (!publishedTripwire) {
          publishedTripwire = true;
          safeEnqueue(rest.controller, { type: 'tripwire', payload: tripwire } as ChunkType<OUTPUT>);
        }
        initialResult.stepResult.reason = 'tripwire';
        initialResult.stepResult.isContinued = false;
        refreshLatestStepResult();
        return bail({
          ...initialResult,
          messages: {
            all: rest.messageList.get.all.aiV5.model(),
            user: rest.messageList.get.input.aiV5.model(),
            nonUser: rest.messageList.get.response.aiV5.model(),
          },
        });
      };

      if (
        inputData?.some(
          toolCall =>
            toolCall.aborted ||
            (toolCall?.result === undefined && !toolCall.providerExecuted && !isDeniedApproval(toolCall)),
        )
      ) {
        const errorResults = inputData.filter(toolCall => toolCall?.error && !toolCall.providerExecuted);
        const abortedResults = inputData.filter(
          toolCall => toolCall?.aborted && toolCall.abortError && !toolCall.providerExecuted,
        );

        // Request-aborted tools remain incomplete in model history, but their
        // actual cancellation error is still authoritative for live stream and
        // Harness consumers. Emit that terminal without calling
        // persistResolvedToolCall or allowing another model iteration.
        for (const toolCall of abortedResults) {
          const reifiedError = deserializeToolError(toolCall.abortError);
          const chunk = await transformToolChunk(
            {
              type: 'tool-error',
              runId: rest.runId,
              from: ChunkFrom.AGENT,
              payload: {
                error: reifiedError,
                args: toolCall.args,
                toolCallId: toolCall.toolCallId,
                toolName: toolCall.toolName,
                providerMetadata: toolCall.providerMetadata as ProviderMetadata | undefined,
              },
            },
            { ...toolCall, error: reifiedError },
            'error',
          );
          const processed = await processAndEnqueueChunk(chunk, terminalResolutionState);
          if (processed) await rest.options?.onChunk?.(processed);
        }

        if (errorResults?.length) {
          for (const toolCall of errorResults) {
            // `toolCall.error` arrives as the plain {name,message,stack} the workflow step
            // serializes (Error instances become `{}` over the pubsub bus). Reify here so
            // chunk consumers see a real Error with name/message/stack intact.
            const reifiedError = deserializeToolError(toolCall.error);
            const subAgentResult = getSubAgentErrorResult(reifiedError);
            const chunk = await transformToolChunk(
              {
                type: 'tool-error',
                runId: rest.runId,
                from: ChunkFrom.AGENT,
                payload: {
                  error: reifiedError,
                  args: toolCall.args,
                  toolCallId: toolCall.toolCallId,
                  toolName: toolCall.toolName,
                  providerMetadata: toolCall.providerMetadata as ProviderMetadata | undefined,
                },
              },
              { ...toolCall, error: reifiedError },
              'error',
            );
            const processed = await processAndEnqueueChunk(chunk, terminalResolutionState);
            if (processed) await rest.options?.onChunk?.(processed);

            persistResolvedToolCall(toolCall, {
              type: 'tool-invocation' as const,
              toolInvocation: {
                state: 'output-error' as const,
                toolCallId: toolCall.toolCallId,
                toolName: sanitizeToolName(toolCall.toolName),
                args: toolCall.args,
                // Use the already-reified Error rather than `toolCall.error` (which is the
                // plain {name,message,stack} shape after the pubsub JSON round-trip).
                // Without reification the `instanceof Error` check below falls through to
                // `safeStringify`, dumping the whole stringified payload into the history.
                // A failed sub-agent's structured result rides along so the model can
                // read what the delegate produced before it failed.
                // Nullish, not truthy (upstream commitToolResult): an empty failure-hook
                // replacement text must survive the commit.
                errorText: reifiedError.message ?? 'Tool execution failed',
                ...(subAgentResult != null ? { result: subAgentResult } : {}),
                // Preserve the approval decision for an approved approval-gated tool that then
                // threw, so the decision round-trips on recall.
                ...(toolCall.approval ? { approval: toolCall.approval } : {}),
              },
              ...(withToolPayloadTransformProviderMetadata(
                toolCall.providerMetadata as ProviderMetadata,
                chunk.metadata,
              )
                ? {
                    providerMetadata: withToolPayloadTransformProviderMetadata(
                      toolCall.providerMetadata as ProviderMetadata,
                      chunk.metadata,
                    ) as ProviderMetadata,
                  }
                : {}),
            });
          }
        }

        // When tool errors occur, continue the agentic loop so the model can see the
        // error and self-correct (e.g., retry with different args, or respond to the user).
        // The error messages are already added to the messageList above, so the model
        // will see them on the next turn. This handles both tool-not-found errors
        // (hallucinated tool names) and tool execution errors (tool throws).
        //
        // A decline is resolved even though it has no result. Persist every denial
        // before either the error-recovery return or the pending-HITL bail path.
        for (const toolCall of inputData.filter(isDeniedApproval)) {
          await processDeniedApproval(toolCall);
        }

        // Check for pending HITL tool calls (tools with no result and no error).
        // In mixed turns with errors and pending HITL tools,
        // the HITL suspension path should take priority over continuing the loop.
        const hasPendingHITL = inputData.some(
          tc => tc.result === undefined && !tc.error && !tc.aborted && !tc.providerExecuted && !isDeniedApproval(tc),
        );

        // Flush every tool call that already resolved in this step, whatever happens next.
        // Two paths depend on this: a mixed turn (one valid tool + one hallucinated) where
        // the loop continues, and a mixed turn where a client-side/HITL tool is still pending
        // and the turn ends below. In the latter case the resolved results must still be
        // streamed and committed before bailing — otherwise a completed server-side tool is
        // silently dropped: no tool-result chunk reaches the client (which then waits forever
        // for the call to leave `input-available`) and history persists it in `call` state as
        // if it never ran (issue #21637). Cancellation notices are also results;
        // denied approvals have no `result` and are handled separately.
        const successfulResults = inputData.filter(tc => tc.result !== undefined);
        if (successfulResults.length) {
          const stepNumber = (initialResult?.output?.steps?.length ?? 0) as number;
          const steps = (initialResult?.output?.steps ?? []) as Array<StepResult<ToolSet>>;
          for (const toolCall of successfulResults) {
            // Compute modelOutput before emitting the chunk so consumers (e.g. harness)
            // can access it on the chunk's providerMetadata.mastra.modelOutput.
            // getProviderMetadataWithModelOutput already returns the fully-merged providerMetadata.
            const mappedProviderMetadata =
              !toolCall.providerExecuted && !toolCall.aborted
                ? await getProviderMetadataWithModelOutput(toolCall)
                : undefined;
            const chunkProviderMetadata = (mappedProviderMetadata ?? toolCall.providerMetadata) as
              | ProviderMetadata
              | undefined;
            const chunk = await transformToolChunk(
              {
                type: 'tool-result',
                runId: rest.runId,
                from: ChunkFrom.AGENT,
                payload: {
                  args: toolCall.args,
                  toolCallId: toolCall.toolCallId,
                  toolName: toolCall.toolName,
                  result: toolCall.result,
                  providerMetadata: chunkProviderMetadata,
                  providerExecuted: toolCall.providerExecuted,
                },
              },
              toolCall,
              'output-available',
            );

            // Run processToolResult BEFORE the raw result is committed to messageList.
            // This honors the documented "before the result is added to the message
            // list" guarantee — on tripwire the raw value never reaches history.
            // A processor that redacts via messageList.updateToolInvocation has its
            // value synced back into chunk.payload.result, which the commit below uses.
            const trResult = await runToolResultProcessorsForCall(
              chunk,
              toolCall,
              mappedProviderMetadata,
              stepNumber,
              steps,
            );
            if (!trResult.ok) {
              return bailOnToolResultTripwire(trResult.tripwire);
            }
            const recordedProviderMetadata = trResult.providerMetadata;

            if (!toolCall.providerExecuted) {
              // Update tool invocations from state:'call' to state:'result' for successful client tools.
              // Provider-executed tools are handled by llm-execution-step.
              persistResolvedToolCall(toolCall, {
                type: 'tool-invocation' as const,
                toolInvocation: {
                  state: 'result' as const,
                  toolCallId: toolCall.toolCallId,
                  toolName: sanitizeToolName(toolCall.toolName),
                  args: toolCall.args,
                  result: (chunk as { payload: { result: unknown } }).payload.result,
                  // Preserve the approval decision for an approved approval-gated tool in a mixed
                  // turn (one tool errored, another approved) so it round-trips on recall too.
                  ...(toolCall.approval ? { approval: toolCall.approval } : {}),
                },
                ...(withToolPayloadTransformProviderMetadata(recordedProviderMetadata, chunk.metadata)
                  ? {
                      providerMetadata: withToolPayloadTransformProviderMetadata(
                        recordedProviderMetadata,
                        chunk.metadata,
                      ) as ProviderMetadata,
                    }
                  : {}),
              });
            }

            const processed = await processAndEnqueueChunk(chunk, terminalResolutionState);
            if (processed) await rest.options?.onChunk?.(processed);
          }
        }

        const hasAbortedRequestTool =
          Boolean(rest.options?.abortSignal?.aborted) && inputData.some(toolCall => toolCall.aborted);
        // A request abort keeps its own ending below.
        if (heldRestoredDeclineTripwire && !hasAbortedRequestTool) {
          return endAtHeldRestoredDeclineTripwire(heldRestoredDeclineTripwire);
        }
        const recoversFromToolErrors = errorResults?.length > 0 && !hasPendingHITL && !hasAbortedRequestTool;

        // A delegation hook may bail on a failed delegation (e.g. the sub-agent threw). Consume
        // the flag whether or not the loop continues, so a reused RequestContext doesn't carry
        // it into the caller's next run (#29518).
        if (recoversFromToolErrors && rest.requestContext?.get('__mastra_delegationBailed')) {
          writeScoped(scopeCtx, DELEGATION_BAILED_KEY, '_delegationBailed', true);
          rest.requestContext.set('__mastra_delegationBailed', false);
          const cause = takeDelegationFailure(rest.requestContext);
          if (cause) rest.tracingScope?.set(DELEGATION_FAILURE_KEY, cause);
        }

        // A tool that ended the run already posted its answer, so a failed call beside it isn't
        // worth another model call.
        // A response that ended on an error, the output limit, or a content filter stays ended:
        // asking again repeats it, even when its tool calls failed (#29518).
        if (
          recoversFromToolErrors &&
          !toolEndedRun &&
          !TOOL_CALL_TERMINAL_FINISH_REASONS.has(initialResult.stepResult.reason)
        ) {
          // Continue the loop — the error messages are already in the messageList,
          // so the model will see them and can retry with correct tool names. A bail
          // consumed above still stops the loop instead of retrying.
          initialResult.stepResult.isContinued = true;
          initialResult.stepResult.reason = 'tool-calls';
          refreshLatestStepResult();
          return {
            ...initialResult,
            messages: {
              all: rest.messageList.get.all.aiV5.model(),
              user: rest.messageList.get.input.aiV5.model(),
              nonUser: rest.messageList.get.response.aiV5.model(),
            },
          };
        }

        // A request abort is terminal even if a sibling error or processor had
        // already prepared a retry. Without an aborted request tool, preserve the
        // existing processor-retry contract.
        if (toolEndedRun || hasAbortedRequestTool || initialResult.stepResult.reason !== 'retry') {
          initialResult.stepResult.isContinued = false;
        }

        // A cancellation notice records the outcome without making the aborted run continue.
        if (rest.options?.abortSignal?.aborted && inputData.some(tc => tc.aborted)) {
          abortedRun = true;
          initialResult.stepResult.reason = 'abort';
          initialResult.stepResult.isContinued = false;
          await rest.options?.onAbort?.({ steps: initialResult.output?.steps ?? [], text: '' });
          safeEnqueue(rest.controller, { type: 'abort', runId: rest.runId, from: ChunkFrom.AGENT, payload: {} });
        }

        // Update messages field to include any error messages we added to messageList
        refreshLatestStepResult();
        return bail({
          ...initialResult,
          messages: {
            all: rest.messageList.get.all.aiV5.model(),
            user: rest.messageList.get.input.aiV5.model(),
            nonUser: rest.messageList.get.response.aiV5.model(),
          },
        });
      }

      if (inputData?.length) {
        const stepNumberForToolResults = (initialResult?.output?.steps?.length ?? 0) as number;
        const stepsForToolResults = (initialResult?.output?.steps ?? []) as Array<StepResult<ToolSet>>;
        for (const toolCall of inputData) {
          // A declined approval has no step `result`: persist it as `output-denied`. The
          // tool-call step already published its terminal `tool-output-denied` chunk.
          if (isDeniedApproval(toolCall)) {
            await processDeniedApproval(toolCall);
            continue;
          }

          // No result yet — skip emitting a chunk. For deferred provider-executed tools
          // (e.g. Anthropic web_search), the result arrives in a later step and is handled
          // by processOutputStream's 'tool-result' case in llm-execution-step.
          if (toolCall.result === undefined) continue;

          // Compute modelOutput before emitting the chunk so consumers (e.g. harness)
          // can access it on the chunk's providerMetadata.mastra.modelOutput.
          // getProviderMetadataWithModelOutput already returns the fully-merged providerMetadata.
          const mappedProviderMetadata =
            !toolCall.providerExecuted && !toolCall.aborted
              ? await getProviderMetadataWithModelOutput(toolCall)
              : undefined;
          const chunkProviderMetadata = (mappedProviderMetadata ?? toolCall.providerMetadata) as
            | ProviderMetadata
            | undefined;

          const chunk = await transformToolChunk(
            {
              type: 'tool-result',
              runId: rest.runId,
              from: ChunkFrom.AGENT,
              payload: {
                args: toolCall.args,
                toolCallId: toolCall.toolCallId,
                toolName: toolCall.toolName,
                result: toolCall.result,
                providerMetadata: chunkProviderMetadata,
                providerExecuted: toolCall.providerExecuted,
              },
            },
            toolCall,
            'output-available',
          );

          // Run processToolResult BEFORE the raw result is committed to messageList.
          // This honors the documented "before the result is added to the message list"
          // guarantee — on tripwire the raw value never reaches history. A processor
          // that redacts via messageList.updateToolInvocation has its value synced
          // back into chunk.payload.result, which the commit below uses.
          const trResult = await runToolResultProcessorsForCall(
            chunk,
            toolCall,
            mappedProviderMetadata,
            stepNumberForToolResults,
            stepsForToolResults,
          );
          if (!trResult.ok) {
            return bailOnToolResultTripwire(trResult.tripwire);
          }
          const recordedProviderMetadata = trResult.providerMetadata;

          // Provider-executed tools are handled by llm-execution-step; for client-executed
          // tools we patch state:'call' -> state:'result' here after processors have run.
          // The approval decision for an approved approval-gated tool is preserved so it
          // round-trips on recall as `approval: { approved: true }`.
          if (!toolCall.providerExecuted) {
            persistResolvedToolCall(toolCall, {
              type: 'tool-invocation' as const,
              toolInvocation: {
                state: 'result' as const,
                toolCallId: toolCall.toolCallId,
                toolName: sanitizeToolName(toolCall.toolName),
                args: toolCall.args,
                result: (chunk as { payload: { result: unknown } }).payload.result,
                // Preserve the approval decision for an approved approval-gated tool so it
                // round-trips on recall as `approval: { approved: true }`.
                ...(toolCall.approval ? { approval: toolCall.approval } : {}),
              },
              ...(withToolPayloadTransformProviderMetadata(recordedProviderMetadata, chunk.metadata)
                ? {
                    providerMetadata: withToolPayloadTransformProviderMetadata(
                      recordedProviderMetadata,
                      chunk.metadata,
                    ) as ProviderMetadata,
                  }
                : {}),
            });
          }

          const processed = await processAndEnqueueChunk(chunk, terminalResolutionState);
          if (processed) await rest.options?.onChunk?.(processed);
        }

        // Check if any delegation hook called ctx.bail() — signal the loop to stop.
        // The bail flag is communicated via requestContext because Zod output validation
        // strips unknown fields (like _bailed) from the tool result object.
        if (rest.requestContext?.get('__mastra_delegationBailed')) {
          writeScoped(scopeCtx, DELEGATION_BAILED_KEY, '_delegationBailed', true);
          rest.requestContext.set('__mastra_delegationBailed', false);
          const cause = takeDelegationFailure(rest.requestContext);
          if (cause) rest.tracingScope?.set(DELEGATION_FAILURE_KEY, cause);
        }

        if (heldRestoredDeclineTripwire) return endAtHeldRestoredDeclineTripwire(heldRestoredDeclineTripwire);

        if (toolEndedRun) initialResult.stepResult.isContinued = false;

        const stepTools = readScoped(scopeCtx, STEP_TOOLS_KEY, 'stepTools') as ToolSet | undefined;
        const toolPayloadTransform = readScoped(scopeCtx, TOOL_PAYLOAD_TRANSFORM_KEY, 'toolPayloadTransform');
        const terminalDeliveryIsSafe =
          outputProcessorsAllowTerminalToolResult(rest.outputProcessors) &&
          toolPayloadTransformAllowsTerminalToolResult(toolPayloadTransform) &&
          // A terminal envelope replaces the ordinary assistant answer. If the
          // provider already streamed user-visible text in this run, stopping
          // here would make live delivery (preamble + terminal value) disagree
          // with persisted/materialized output (terminal value only).
          !(typeof initialResult.output?.text === 'string' && initialResult.output.text.length > 0);
        const terminalToolResult =
          toolEndedRun ||
          rest.options?.abortSignal?.aborted ||
          terminalResolutionState.toolResultBlocked ||
          !terminalDeliveryIsSafe
            ? undefined
            : await resolveTerminalToolResult({
                calls: inputData,
                tools: stepTools,
                fallbackTools: rest.tools,
                runId: rest.runId,
                abortSignal: rest.options?.abortSignal,
                onPolicyFailure: error =>
                  rest.logger?.warn?.(`[TerminalToolResult] ${error.message}`, { runId: rest.runId }),
              });

        refreshLatestStepResult();
        return {
          ...initialResult,
          ...(terminalToolResult ? { terminalToolResult } : {}),
          messages: {
            all: rest.messageList.get.all.aiV5.model(),
            user: rest.messageList.get.input.aiV5.model(),
            nonUser: rest.messageList.get.response.aiV5.model(),
          },
        };
      }

      // Fallback: if inputData is empty or undefined, return initialResult as-is
      return initialResult;
    },
  });

  type MappingStepParams = Parameters<typeof mappingStep.execute>[0];
  type MappedIteration = z.infer<typeof llmIterationOutputSchema>;

  /**
   * An output processor blocked a decline of this batch, or failed on it, and the tool-call step
   * stopped the batch there (see its publishDeclinedApproval). The calls of the batch that settled
   * are mapped as usual, so one that ran is published, processed and recorded once: the calls
   * before the decline, and any after it that had already started (work the LLM step started
   * eagerly, which the tool-call step adopts). A call after it that never started is not mapped.
   * Then the run ends with the decline's tripwire, or fails with the error of its failed publication
   * (`declineFailure`: a processor's, which left the decline unpublished, or the caller's `onChunk`, on
   * a decline already published). The decline itself is not mapped again. A settled call whose own
   * processing already ended the run, or a request abort, keeps that ending.
   */
  async function endAtStoppedBatch(
    params: MappingStepParams,
    stoppedAt: number,
  ): Promise<{ ended: Awaited<ReturnType<MappingStepParams['bail']>> } | { failed: { error: unknown } }> {
    const stoppedBy = params.inputData[stoppedAt]!;
    const settled = params.inputData.filter(
      (toolCall, index) =>
        index < stoppedAt ||
        (index > stoppedAt && ('result' in toolCall || toolCall.error !== undefined || toolCall.aborted === true)),
    );
    const rawFailure = stoppedBy.declineFailure;
    const failure =
      rawFailure === undefined
        ? undefined
        : {
            ...rawFailure,
            error: rawFailure.serializedError ? deserializeToolError(rawFailure.error) : rawFailure.error,
          };
    if (failure !== undefined && settled.length === 0) return { failed: failure };
    let bailedWith: MappedIteration | undefined;
    const mapped = await mappingStep.execute({
      ...params,
      inputData: settled,
      bail: (result: MappedIteration) => {
        bailedWith = result;
        return undefined as unknown as ReturnType<MappingStepParams['bail']>;
      },
    });
    const iteration = (bailedWith ?? mapped) as MappedIteration;
    const endedBy = iteration.stepResult.reason;
    if (endedBy === 'tripwire' || endedBy === 'abort') return { ended: params.bail(iteration) };
    if (failure !== undefined) {
      if (!publishedTripwire) return { failed: failure };
      // A settled call's own processing already ended the stream with its tripwire; the
      // run keeps that ending, and the decline's failure is logged rather than lost.
      logLateDeclineFailure(stoppedBy.toolCallId, failure.error);
    }
    if (!publishedTripwire) {
      safeEnqueue(rest.controller, { type: 'tripwire', payload: stoppedBy.declineBlocked! } as ChunkType<OUTPUT>);
    }
    const { terminalToolResult: _terminalToolResult, ...ended } = iteration;
    return {
      ended: params.bail({
        ...ended,
        stepResult: { ...iteration.stepResult, reason: 'tripwire', isContinued: false },
        messages: {
          all: rest.messageList.get.all.aiV5.model(),
          user: rest.messageList.get.input.aiV5.model(),
          nonUser: rest.messageList.get.response.aiV5.model(),
        },
      }),
    };
  }

  function logLateDeclineFailure(toolCallId: string | undefined, error: unknown) {
    rest.logger?.error?.('Publishing a declined tool call failed after the run had already ended or failed', {
      runId: rest.runId,
      toolCallId,
      error,
    });
  }

  return {
    ...mappingStep,
    execute: async (params: MappingStepParams) => {
      publishedTripwire = false;
      abortedRun = false;
      restoredDeclineFailure = undefined;
      heldRestoredDeclineTripwire = undefined;
      const stoppedAt =
        params.inputData?.findIndex(
          toolCall => toolCall.declineBlocked !== undefined || toolCall.declineFailure !== undefined,
        ) ?? -1;
      const stopped = stoppedAt < 0 ? undefined : await endAtStoppedBatch(params, stoppedAt);
      const result =
        stopped === undefined ? await mappingStep.execute(params) : 'ended' in stopped ? stopped.ended : undefined;
      // The iteration has written its tool results; what follows belongs to the next one.
      const located = readScoped(scopeCtx, STEP_CONTENT_KEY, 'stepContent');
      if (located) rest.messageList.closeStepContent(located.location);
      // A failed decline publication fails the run once the batch's settled calls are mapped: the
      // stopped batch's own failure first, else a restored decline's. A tripwire a settled call's
      // processing published already ended the run; a restored decline's failure is then logged.
      const failure = stopped && 'failed' in stopped ? stopped.failed : undefined;
      // Written by the mapping awaited above (processDeniedApproval), not by this function.
      const restoredFailure = restoredDeclineFailure as { error: unknown } | undefined;
      if (restoredFailure !== undefined) {
        if (failure === undefined && !publishedTripwire && !abortedRun) throw restoredFailure.error;
        logLateDeclineFailure(undefined, restoredFailure.error);
      }
      if (failure !== undefined) throw failure.error;
      return result;
    },
  };
}
