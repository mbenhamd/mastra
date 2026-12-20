import { ReadableStream } from 'node:stream/web';
import type { ToolSet } from '@internal/ai-sdk-v5';
import { beginGoalActivity, stopGoalActivity } from '../../agent/goal';
import type { MastraDBMessage } from '../../agent/message-list';
import { addWriterDataPart } from '../../agent/message-list/processor-writes';
import { readToolSurfaceFence } from '../../agent/tool-surface-fence';
import { getErrorFromUnknown } from '../../error';
import { validateModelTimeoutSettings } from '../../llm/model/model-settings';
import { ConsoleLogger } from '../../logger';
import { createObservabilityContext } from '../../observability';
import { ProcessorRunner, outputProcessorsSupportStream } from '../../processors/runner';
import type { ProcessorState } from '../../processors/runner';
import { RequestContext } from '../../request-context';
import { safeClose, safeEnqueue } from '../../stream/base';
import { getChunkProducedAt, stampChunkProducedAt } from '../../stream/base/produced-at';
import { claimProcessorOutput } from '../../stream/base/tool-terminal-source';
import type { ChunkType } from '../../stream/types';
import { ChunkFrom, isDataChunk } from '../../stream/types';
import { retainToolHookBinding } from '../../tools/tool-hooks';
import type { CoreTool } from '../../tools/types';
import { refreshStepToolsForCaller } from '../../utils';
import { hydrateRunScopeFromInternal } from '../hydrate-run-scope';
import { readScoped, writeScoped } from '../run-scope-access';
import {
  CONTINUATION_STOP_CAUSE_KEY,
  EAGER_TOOL_EXECUTION_KEY,
  STEP_TOOLS_KEY,
  STEP_USAGE_KEY,
} from '../run-scope-keys';
import { createTerminalToolResultPartId, materializeTerminalToolResult } from '../shared/terminal-tool-result';
import { TOOL_ABORT_GRACE_MS, TOOL_SETTLE_MARGIN_MS } from '../shared/tool-abort-grace';
import { findSuspendedEagerCalls } from '../suspended-stream-state';
import { createTimeoutAbortSignal, isMastraTimeoutError, settledOrElapsed } from '../timeout';
import type { LoopRun } from '../types';
import { AGENTIC_EXECUTION_WORKFLOW_ID } from './agentic-execution';
import { EagerToolExecutionCoordinator } from './agentic-execution/eager-tool-execution';
import { REQUIRE_TOOL_APPROVAL_FALLBACK_KEY } from './agentic-execution/tool-approval-verdict';
import { createAgenticLoopWorkflow } from './agentic-loop';

export function workflowLoopStream<Tools extends ToolSet = ToolSet, OUTPUT = undefined>(
  {
    resumeContext,
    requireToolApproval,
    models,
    toolChoice,
    modelSettings,
    _internal,
    messageId,
    runId,
    messageList,
    startTimestamp,
    streamState,
    agentId,
    toolCallId,
    toolCallConcurrency,
    streamPublisher,
    ...rest
  }: LoopRun<Tools, OUTPUT>,
  finalization?: { register: (cleanup: () => Promise<void>) => void },
) {
  let finishQueued = false;
  let terminalErrorReported = false;
  const reportTerminalTracingError = (error: unknown) => {
    if (finishQueued || terminalErrorReported) return;
    terminalErrorReported = true;
    try {
      rest.onTracingTerminalError?.(getErrorFromUnknown(error));
    } catch {
      // Optional tracing must not replace the stream's original failure.
    }
  };
  const loopSource = {
    start: async (streamController: ReadableStreamDefaultController<ChunkType<OUTPUT>>) => {
      let totalTimeoutSignal: AbortSignal | undefined;
      const pendingSuspensionChunks: ChunkType<OUTPUT>[] = [];
      const emitEnqueuedChunk = (chunk: ChunkType<OUTPUT>) => {
        streamController.enqueue(chunk);
        try {
          let tracingChunk = chunk;
          if (
            rest.modelSpanTracker?.recordChunk &&
            (chunk.type === 'tool-call-approval' || chunk.type === 'tool-call-suspended')
          ) {
            // Close the suspended step once with its usage, without exposing billing data
            // to stream consumers, processors or replay subscribers (PF-5349).
            const scopeCtx = { mastra: rest.mastra, runId, _internal };
            const usage = readScoped(scopeCtx, STEP_USAGE_KEY, 'stepUsage');
            if (usage) {
              tracingChunk = { ...chunk, payload: { ...chunk.payload, usage } } as ChunkType<OUTPUT>;
              writeScoped(scopeCtx, STEP_USAGE_KEY, 'stepUsage', undefined);
            }
          }
          rest.modelSpanTracker?.recordChunk?.(tracingChunk);
        } catch {
          // Optional tracing must not prevent accepted output from reaching the caller.
        }
        streamPublisher?.publish(chunk, messageList);
      };
      const flushPendingSuspensionChunks = () => {
        if (pendingSuspensionChunks.length === 0) return;
        const pending = pendingSuspensionChunks.splice(0, pendingSuspensionChunks.length);
        for (const pendingChunk of pending) {
          emitEnqueuedChunk(pendingChunk);
        }
      };
      // Stamp and trace chunks when the loop produces them; consumers may read them much later.
      const controller: ReadableStreamDefaultController<ChunkType<OUTPUT>> = {
        enqueue: (chunk: ChunkType<OUTPUT>) => {
          // The total deadline ends the run with a timeout error after the tool grace window.
          // Steps that notice the abort inside that window must not end it as a caller abort first.
          // A timeout carried in from the caller's signal (a parent run's deadline) is a caller abort.
          if (
            chunk.type === 'abort' &&
            isMastraTimeoutError(totalTimeoutSignal?.reason) &&
            totalTimeoutSignal?.reason !== rest.options?.abortSignal?.reason
          ) {
            return;
          }
          if (getChunkProducedAt(chunk) === undefined) stampChunkProducedAt(chunk, Date.now());
          // Hold suspension/approval chunks until the workflow settles as `suspended` so
          // consumers reacting to the chunk (restart restore, `listSuspendedRuns`, immediate
          // resume or abort) always see the persisted suspended workflow snapshot. On failure,
          // flush them before surfacing the error so controllers still observe and cancel them.
          if (chunk.type === 'tool-call-approval' || chunk.type === 'tool-call-suspended') {
            pendingSuspensionChunks.push(chunk);
            return;
          }
          emitEnqueuedChunk(chunk);
        },
        close: () => {
          try {
            streamController.close();
          } finally {
            void streamPublisher?.close();
          }
        },
        error: reason => {
          try {
            streamController.error(reason);
          } finally {
            void streamPublisher?.fail(reason);
          }
        },
        get desiredSize() {
          return streamController.desiredSize;
        },
      };
      // Normalize requestContext so data-chunk processors and the agentic loop share the same instance
      const requestContext = rest.requestContext ?? new RequestContext();

      // Create a ProcessorRunner for chunks routed through outputWriter (data-* custom
      // chunks plus lifecycle chunks like step-finish) so they go through output processors.
      // Share the loop's processorStates map so these chunks see the same per-processor state
      // that the main model-output stream path populates; otherwise the runner would build an
      // isolated empty state map and break state continuity across the step lifecycle.
      const hasOutputStreamProcessors = outputProcessorsSupportStream(rest.outputProcessors);
      const dataChunkProcessorStates = hasOutputStreamProcessors
        ? (rest.processorStates ?? new Map<string, ProcessorState>())
        : undefined;
      const dataChunkProcessorRunner = hasOutputStreamProcessors
        ? new ProcessorRunner({
            outputProcessors: rest.outputProcessors,
            logger: rest.logger || new ConsoleLogger({ level: 'error' }),
            agentName: agentId || 'unknown',
            agent: rest.agent,
            processorStates: dataChunkProcessorStates,
          })
        : undefined;

      const terminalWriterAuthority = Symbol('terminal-tool-result-writer');
      const outputWriter = async (
        chunk: ChunkType<OUTPUT>,
        options?: { messageId?: string; terminalAuthority?: symbol },
      ) => {
        const isTerminalDataPart = chunk.type === 'data-terminal-tool-result';
        const hasTerminalAuthority = options?.terminalAuthority === terminalWriterAuthority;
        if (isTerminalDataPart && !hasTerminalAuthority) {
          throw new TypeError('data-terminal-tool-result is reserved for framework terminal delivery');
        }
        if (hasTerminalAuthority && chunk.type === 'step-finish') {
          safeEnqueue(controller, chunk);
          return;
        }

        const responseMessageId = options?.messageId ?? messageId;
        // ProcessorStreamWriter so output processors can emit custom chunks back to the stream
        const dataChunkStreamWriter = {
          custom: async (
            data: { type: string; data?: unknown; transient?: boolean },
            writerOptions?: { messageId?: string },
          ) => {
            if (data.type === 'data-terminal-tool-result') {
              throw new TypeError('data-terminal-tool-result is reserved for framework terminal delivery');
            }
            const emittedMessageId = writerOptions?.messageId ?? responseMessageId;
            if (isDataChunk(data) && emittedMessageId && !data.transient) {
              // Persistence failures must not drop the frame from the stream —
              // delivery to the client takes priority over saving to memory.
              try {
                addWriterDataPart(messageList, {
                  id: emittedMessageId,
                  role: 'assistant',
                  content: {
                    format: 2,
                    parts: [{ type: data.type as `data-${string}`, data: data.data }],
                  },
                  createdAt: new Date(),
                  threadId: _internal?.threadId,
                  resourceId: _internal?.resourceId,
                });
              } catch (persistError) {
                rest.logger?.warn('Failed to persist data chunk to message list; streaming it anyway', {
                  chunkType: data.type,
                  error: persistError,
                });
              }
            }
            safeEnqueue(controller, data as ChunkType<OUTPUT>);
          },
        };

        const enqueueTripwire = (
          reason: string | undefined,
          tripwireOptions: { retry?: unknown; metadata?: unknown } | undefined,
          processorId: string | undefined,
        ) => {
          safeEnqueue(controller, {
            type: 'tripwire',
            runId,
            from: ChunkFrom.AGENT,
            payload: {
              reason: reason || 'Output processor blocked content',
              retry: tripwireOptions?.retry,
              metadata: tripwireOptions?.metadata,
              processorId,
            },
          } as ChunkType<OUTPUT>);
        };

        // Whether a part the processors put out here goes out: a tool terminal only once, for an occurrence of the
        // run that entered these processors (shared with the run's other output paths), so one a processor kept
        // from another run, made up, or already put out does not (see `claimProcessorOutput`). This writer binds no
        // part it is given: a tool terminal written to it is no occurrence of the run.
        const claims = (part: ChunkType<OUTPUT>) => claimProcessorOutput(part, dataChunkProcessorStates!);

        // Emit parts a processor stashed for reprocessing (e.g. the non-text part
        // that triggered a BatchPartsProcessor flush). Leaving them stashed lets
        // them leak into the next step — after a retried mid-stream error that
        // surfaces a stray step-finish on an already-consumed step output.
        const drainReprocessed = async () => {
          const reprocessed = await dataChunkProcessorRunner!.drainReprocessParts(
            dataChunkProcessorStates! as Map<string, ProcessorState<OUTPUT>>,
            undefined,
            requestContext,
            messageList,
            0,
            dataChunkStreamWriter,
          );
          for (const r of reprocessed) {
            if (r.blocked) {
              enqueueTripwire(r.reason, r.tripwireOptions, r.processorId);
              return;
            }
            if (r.part == null) continue;
            const part = r.part as ChunkType<OUTPUT>;
            if (!claims(part)) continue;
            if (isDataChunk(part)) {
              await dataChunkStreamWriter.custom(part as { type: string; data?: unknown; transient?: boolean });
            } else {
              safeEnqueue(controller, part);
            }
          }
        };

        // Handle data-* chunks (custom data chunks from writer.custom())
        // These need to be persisted to storage, not just streamed
        // Transient chunks are streamed to the client but not saved to the DB
        if (isDataChunk(chunk)) {
          // Run data-* chunks through output processors before persisting
          let processedChunk: ChunkType<OUTPUT> = chunk;
          if (isTerminalDataPart) {
            processedChunk = {
              ...chunk,
              data: materializeTerminalToolResult(chunk.data),
            } as ChunkType<OUTPUT>;
          } else if (dataChunkProcessorRunner) {
            const {
              part: processed,
              blocked,
              reason,
              tripwireOptions,
              processorId,
            } = await dataChunkProcessorRunner.processPart(
              chunk,
              dataChunkProcessorStates! as Map<string, ProcessorState<OUTPUT>>,
              undefined, // observabilityContext
              requestContext,
              messageList,
              0,
              dataChunkStreamWriter,
            );

            if (blocked) {
              enqueueTripwire(reason, tripwireOptions, processorId);
              return;
            }

            if (processed && claims(processed as ChunkType<OUTPUT>)) {
              processedChunk = processed as ChunkType<OUTPUT>;
            } else {
              await drainReprocessed();
              return;
            }
          }

          if (!isTerminalDataPart && processedChunk.type === 'data-terminal-tool-result') {
            throw new TypeError('Output processors cannot create reserved terminal tool-result parts');
          }

          if (isTerminalDataPart) {
            // Terminal data is a transaction candidate, not an ordinary custom
            // part. The outer MastraModelOutput stages it until matching
            // step/FINISH authority and final persistence have succeeded.
            safeEnqueue(controller, processedChunk);
            return;
          }

          // If a processor rewrote the chunk to a non-data type, skip persistence
          if (
            isDataChunk(processedChunk) &&
            responseMessageId &&
            !('transient' in processedChunk && processedChunk.transient)
          ) {
            const dataPart = {
              type: processedChunk.type as `data-${string}`,
              ...('id' in processedChunk && typeof processedChunk.id === 'string' ? { id: processedChunk.id } : {}),
              data: 'data' in processedChunk ? processedChunk.data : undefined,
            };
            const message: MastraDBMessage = {
              id: responseMessageId,
              role: 'assistant',
              content: {
                format: 2,
                parts: [dataPart],
              },
              createdAt: new Date(),
              threadId: _internal?.threadId,
              resourceId: _internal?.resourceId,
            };
            // Persistence failures must not drop the frame from the stream —
            // delivery to the client takes priority over saving to memory.
            try {
              addWriterDataPart(messageList, message);
            } catch (persistError) {
              rest.logger?.warn('Failed to persist data chunk to message list; streaming it anyway', {
                chunkType: processedChunk.type,
                error: persistError,
              });
            }
          }

          safeEnqueue(controller, processedChunk);
          if (dataChunkProcessorRunner) await drainReprocessed();
          return;
        }

        // Non data-* chunks injected via this writer (e.g. `tool-output` from
        // sub-agents delegated through the `agents:` option, or
        // `workflow-step-output` from workflow tools) bypass the LLM's own
        // processor pipeline. Route them through configured output processors
        // here so users can filter/redact nested chunks via processOutputStream.
        if (dataChunkProcessorRunner) {
          const {
            part: processed,
            blocked,
            reason,
            tripwireOptions,
            processorId,
          } = await dataChunkProcessorRunner.processPart(
            chunk,
            dataChunkProcessorStates! as Map<string, ProcessorState<OUTPUT>>,
            undefined,
            requestContext,
            messageList,
            0,
            dataChunkStreamWriter,
          );

          if (blocked) {
            enqueueTripwire(reason, tripwireOptions, processorId);
            return;
          }

          if (processed && claims(processed as ChunkType<OUTPUT>))
            safeEnqueue(controller, processed as ChunkType<OUTPUT>);
          await drainReprocessed();
          return;
        }

        safeEnqueue(controller, chunk);
      };

      // Bound the whole run (every loop iteration, tool call and retry) by composing the
      // caller's abort signal with modelSettings.timeout.totalMs. Everything downstream
      // reads `options.abortSignal`, so injecting here covers the entire agentic loop.
      const timeout = validateModelTimeoutSettings(modelSettings?.timeout);
      const {
        signal: timeoutSignal,
        timeoutPromise: totalTimeoutPromise,
        cleanup: cleanupTotalTimeout,
      } = createTimeoutAbortSignal({
        parentSignal: rest.options?.abortSignal,
        timeoutMs: timeout?.totalMs,
        timeoutType: 'total',
      });
      totalTimeoutSignal = timeoutSignal;

      // A run-owned signal linked to the caller's. Callers often reuse one long-lived signal
      // across many runs, so run internals listen here rather than on the caller's signal;
      // the single link back is removed in the `finally` below. Tools and sub-agents still
      // receive the caller's signal unchanged through `options.abortSignal`.
      const upstreamAbortSignal = totalTimeoutPromise ? totalTimeoutSignal : rest.options?.abortSignal;
      const runAbortController = upstreamAbortSignal ? new AbortController() : undefined;
      const onUpstreamAbort = () => runAbortController?.abort(upstreamAbortSignal?.reason);
      if (upstreamAbortSignal?.aborted) {
        onUpstreamAbort();
      } else {
        upstreamAbortSignal?.addEventListener('abort', onUpstreamAbort, { once: true });
      }

      const restWithTimeoutSignal = {
        ...(totalTimeoutPromise ? { ...rest, options: { ...rest.options, abortSignal: totalTimeoutSignal } } : rest),
        runAbortSignal: runAbortController?.signal,
      };

      const agenticLoopWorkflow = createAgenticLoopWorkflow<Tools, OUTPUT>({
        resumeContext,
        messageId: messageId,
        models,
        _internal,
        modelSettings,
        toolChoice,
        controller,
        outputWriter,
        runId,
        messageList,
        startTimestamp,
        streamState,
        agentId,
        requireToolApproval,
        toolCallConcurrency,
        ...restWithTimeoutSignal,
      });

      // Register as internal so the evented engine's event processor can
      // resolve `agentic-loop` by id via __hasInternalWorkflow/getWorkflowById.
      // Scope by runId so concurrent/nested agent invocations (parent + sub-agent
      // each owning their own agentic-loop instance with distinct controller and
      // agentId closures) don't clobber each other in the global id-keyed registry.
      // __registerInternalWorkflow also calls __registerMastra under the hood.
      // The returned registration generation guards the unregister below against
      // clearing a newer registration for the same runId.
      const agenticLoopWorkflowRegistration = rest.mastra?.__registerInternalWorkflow(agenticLoopWorkflow, runId);
      if (rest.mastra) {
        // Hydrate the RunScope from the bootstrap `_internal` bag. Done right
        // after registration so the scope is the single source of truth for
        // non-serializable state by the time any step runs. The scope's
        // refcount is owned by the internal-workflow registration above —
        // no separate release needed here.
        hydrateRunScopeFromInternal(rest.mastra, runId, _internal);
        // A scope kept alive across suspension still holds the previous request's step tools,
        // which close over that request's requestContext. Rebuild them for this call, so the
        // suspended call never runs with the previous caller's context. The processors do not run
        // again before the call resumes, so the tools they added are rebuilt, not dropped (#27544).
        const runScope = rest.mastra.__getRunScope(runId);
        const previousStepTools = resumeContext ? runScope?.get(STEP_TOOLS_KEY) : undefined;
        if (previousStepTools) {
          const stepTools = refreshStepToolsForCaller(previousStepTools, rest.tools ?? {}, requestContext);
          // Keep the suspending segment's hooks on the resuming caller's executors.
          for (const [name, tool] of Object.entries(stepTools)) {
            stepTools[name] = retainToolHookBinding(
              name,
              tool as unknown as CoreTool,
              previousStepTools[name] as unknown as CoreTool,
            ) as unknown as (typeof stepTools)[string];
          }
          runScope!.set(STEP_TOOLS_KEY, stepTools);
        }
        // A batch that parked carries how its calls that ran eagerly settled before their iterations
        // adopted them: an output, or the suspension a body asked for. A process that does not hold the
        // coordinator that ran them (a resume on another host) hands these to the iterations, so the
        // calls do not run again.
        if (resumeContext && runScope && runScope.get(EAGER_TOOL_EXECUTION_KEY) === undefined) {
          const settled = findSuspendedEagerCalls(resumeContext.snapshot);
          if (settled.length > 0) {
            const restored = new EagerToolExecutionCoordinator(() => 1);
            restored.restoreSettled(settled);
            runScope.set(EAGER_TOOL_EXECUTION_KEY, restored);
          }
        }
      }

      // Once the run reaches a terminal state its snapshot rows are no longer
      // needed for resume. Delete both the agentic-loop row and the nested
      // execution workflow's row (persisted under the same runId) — otherwise
      // the nested row leaks as a stale "pending"/"suspended" record in
      // workflow snapshot storage for every completed agent run.
      // Best-effort: a cleanup failure must never turn a finished run into a
      // stream error (a stale row is preferable to a broken stream).
      const deleteRunSnapshots = async () => {
        const workflowsStore = await rest.mastra?.getStorage()?.getStore('workflows');
        const executionRunIds = new Set([runId]);
        try {
          const storedLoopRun = await workflowsStore?.getWorkflowRunById({
            runId,
            workflowName: agenticLoopWorkflow.id,
          });
          const rawSnapshot = storedLoopRun?.snapshot;
          const snapshot =
            typeof rawSnapshot === 'string'
              ? (JSON.parse(rawSnapshot) as Record<string, any>)
              : (rawSnapshot as Record<string, any> | undefined);
          const executionStep = snapshot?.context?.[AGENTIC_EXECUTION_WORKFLOW_ID];
          const nestedRunId =
            executionStep?.metadata?.nestedRunId ??
            executionStep?.suspendPayload?.__workflow_meta?.runId ??
            snapshot?.result?.suspendPayload?.__workflow_meta?.runId;
          if (typeof nestedRunId === 'string' && nestedRunId.length > 0) {
            executionRunIds.add(nestedRunId);
          }
        } catch (error) {
          rest.logger?.warn('Failed to resolve nested agent workflow snapshot during terminal cleanup', {
            runId,
            error,
          });
        }

        // The exact snapshot targets are independent, but every deletion must
        // settle before terminal completion passes this cleanup barrier.
        await Promise.all([
          (async () => {
            try {
              await agenticLoopWorkflow.deleteWorkflowRunById(runId);
            } catch (error) {
              rest.logger?.warn('Failed to delete agentic-loop snapshot after terminal state', { runId, error });
            }
          })(),
          ...Array.from(executionRunIds, async executionRunId => {
            try {
              await workflowsStore?.deleteWorkflowRunById({
                runId: executionRunId,
                workflowName: AGENTIC_EXECUTION_WORKFLOW_ID,
              });
            } catch (error) {
              rest.logger?.warn('Failed to delete nested agent execution snapshot after terminal state', {
                runId,
                executionRunId,
                error,
              });
            }
          }),
        ]);
      };

      // Keep the run-scoped registration alive only when the run suspends — a
      // later resume on the same runId must still resolve this instance. Every
      // other exit (success, failure, or a throw before completion) must drop
      // it via the `finally` below, otherwise a stale workflow holding the old
      // stream/controller closures leaks under this runId.
      let keepRegisteredForResume = false;
      try {
        const toolSurfaceFence = readToolSurfaceFence(requestContext, runId);
        const initialData = {
          messageId: messageId,
          messages: {
            all: messageList.get.all.aiV5.model(),
            user: messageList.get.input.aiV5.model(),
            nonUser: [],
          },
          output: {
            steps: [],
            usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
          },
          metadata: {},
          stepResult: {
            reason: 'undefined',
            warnings: [],
            isContinued: true,
            totalUsage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
          },
          ...(toolSurfaceFence ? { toolSurfaceFence: [...toolSurfaceFence.allowedNames] } : {}),
        };

        if (!resumeContext) {
          safeEnqueue(controller, {
            type: 'start',
            runId,
            from: ChunkFrom.AGENT,
            payload: {
              id: agentId,
              messageId,
            },
          });
        }

        const run = await agenticLoopWorkflow.createRun({
          runId,
          resourceId: _internal?.resourceId,
        });

        if (typeof requireToolApproval === 'function') {
          // Store the function so the tool-call-step can evaluate it per call. RequestContext.toJSON()
          // strips non-serializable values, so the function never reaches the persisted snapshot; the
          // stand-in does, so calls that start after a resume without the function still need approval.
          requestContext.set('__mastra_requireToolApproval', requireToolApproval);
          requestContext.set(REQUIRE_TOOL_APPROVAL_FALLBACK_KEY, true);
        } else if (requireToolApproval) {
          requestContext.set('__mastra_requireToolApproval', true);
          requestContext.delete(REQUIRE_TOOL_APPROVAL_FALLBACK_KEY);
        } else {
          // Clear any value left over from a prior call so a reused RequestContext can't leak a
          // stale function/`true` into a call where approval is no longer required.
          requestContext.delete('__mastra_requireToolApproval');
          requestContext.delete(REQUIRE_TOOL_APPROVAL_FALLBACK_KEY);
        }

        if (rest.goal) {
          await beginGoalActivity({
            mastra: rest.mastra,
            agentId,
            resourceId: _internal?.resourceId,
            threadId: _internal?.threadId,
            runId,
            requestContext,
            now: _internal?.now,
          });
        }

        await resumeContext?.claim?.start?.();

        const executionPromise = resumeContext?.claim?.snapshot
          ? run.resumeClaimed({
              resumeData: resumeContext.resumeData,
              ...createObservabilityContext(rest.modelSpanTracker?.getTracingContext()),
              requestContext,
              actor: rest.actor,
              label: toolCallId,
              claimedSnapshot: resumeContext.claim.snapshot,
              onExecutionStarted: resumeContext.claim.onExecutionStarted,
            })
          : resumeContext
            ? run.resume({
                resumeData: resumeContext.resumeData,
                ...createObservabilityContext(rest.modelSpanTracker?.getTracingContext()),
                requestContext,
                actor: rest.actor,
                label: toolCallId,
              })
            : run.start({
                inputData: initialData,
                ...createObservabilityContext(rest.modelSpanTracker?.getTracingContext()),
                requestContext,
                actor: rest.actor,
              });

        let executionResult: Awaited<typeof executionPromise>;
        try {
          if (totalTimeoutPromise) {
            // The abort signal alone can't guarantee the run settles, so race the budget
            // and let the timeout win. The losing branch is never observed by callers.
            executionPromise.catch(() => {});
            executionResult = await Promise.race([executionPromise, totalTimeoutPromise]);
          } else {
            executionResult = await executionPromise;
          }
        } catch (err) {
          flushPendingSuspensionChunks();
          if (!isMastraTimeoutError(err)) throw err;

          const error = getErrorFromUnknown(err, {
            fallbackMessage: 'Agent execution timed out',
          });
          // A tool still running when the deadline aborted it records its result (or the abort notice)
          // within the grace window. Wait that long, no longer, so memory saves the step it finishes.
          await settledOrElapsed(executionPromise, TOOL_ABORT_GRACE_MS + TOOL_SETTLE_MARGIN_MS);

          safeEnqueue(controller, {
            type: 'error',
            runId,
            from: ChunkFrom.AGENT,
            payload: { error },
          });

          try {
            await rest.options?.onError?.({ error });
          } finally {
            reportTerminalTracingError(error);
          }
          await deleteRunSnapshots();
          safeClose(controller);
          return;
        }

        if (executionResult.status !== 'success') {
          if (executionResult.status === 'failed') {
            flushPendingSuspensionChunks();
            const error = getErrorFromUnknown(executionResult.error, {
              fallbackMessage: 'Unknown error in agent workflow stream',
            });

            safeEnqueue(controller, {
              type: 'error',
              runId,
              from: ChunkFrom.AGENT,
              payload: { error },
            });

            try {
              await rest.options?.onError?.({ error });
            } finally {
              reportTerminalTracingError(error);
            }
          }

          if (executionResult.status !== 'suspended') {
            await deleteRunSnapshots();
          } else {
            keepRegisteredForResume = true;
            flushPendingSuspensionChunks();
          }

          safeClose(controller);
          return;
        }

        // The recovery tool ceiling is loop-internal state (PF-5349), not run output.
        const { recoveryToolCeiling: _recoveryToolCeiling, ...runResult } = executionResult.result;

        if (executionResult.result.terminalToolResult) {
          const terminalToolResult = materializeTerminalToolResult(executionResult.result.terminalToolResult);
          const terminalStepCount = executionResult.result.output.steps.length;
          await outputWriter(
            // Boundary cast: see stream-adapter's data-terminal-tool-result note.
            {
              type: 'data-terminal-tool-result',
              id: createTerminalToolResultPartId(runId, terminalStepCount),
              data: terminalToolResult,
            } as unknown as Parameters<typeof outputWriter>[0],
            {
              terminalAuthority: terminalWriterAuthority,
            },
          );
          await outputWriter(
            {
              type: 'step-finish',
              runId,
              from: ChunkFrom.AGENT,
              payload: {
                ...runResult,
                terminalToolResult,
              },
            } as ChunkType<OUTPUT>,
            { terminalAuthority: terminalWriterAuthority },
          );
        }

        // Enqueuing finish does not await the agent's final memory save. Hand successful
        // cleanup to the output's awaited finish lifecycle; bails retain immediate cleanup.
        if (finalization && executionResult.result.stepResult.reason !== 'tripwire' && !upstreamAbortSignal?.aborted) {
          finalization.register(deleteRunSnapshots);
        } else {
          await deleteRunSnapshots();
        }

        // Always emit finish chunk, even for abort (tripwire) cases
        // This ensures the stream properly completes and all promises are resolved
        // The tripwire/abort status is communicated through the stepResult.reason
        const stopCause = rest.tracingScope?.get(CONTINUATION_STOP_CAUSE_KEY);
        finishQueued = safeEnqueue(controller, {
          type: 'finish',
          runId,
          from: ChunkFrom.AGENT,
          payload: {
            ...runResult,
            stepResult: {
              ...executionResult.result.stepResult,
              // @ts-expect-error - runtime reason can be 'tripwire' | 'retry' from processors, but zod schema infers as string
              reason: executionResult.result.stepResult.reason,
            },
            ...(stopCause ? { stopCause } : {}),
          },
        });

        safeClose(controller);
      } finally {
        // The run is over, so close any output stream processor span still open, e.g. one
        // opened by a tool result resumed after approval when no step follows it.
        dataChunkProcessorRunner?.endStreamProcessorSpans(dataChunkProcessorStates!);
        upstreamAbortSignal?.removeEventListener('abort', onUpstreamAbort);
        cleanupTotalTimeout();
        await stopGoalActivity({ agentId, runId, now: _internal?.now });
        await resumeContext?.claim?.release();
        if (!keepRegisteredForResume) {
          rest.mastra?.__unregisterInternalWorkflow(agenticLoopWorkflow.id, runId, agenticLoopWorkflowRegistration);
        }
      }
    },
  };

  // A rejected `start` would error the stream at once, and erroring a ReadableStream discards every
  // chunk still queued for a reader that has not caught up (e.g. one that began reading late). Hold
  // the failure until `pull` runs, which only happens once the queue is empty.
  let failure: { error: unknown } | undefined;
  return new ReadableStream<ChunkType<OUTPUT>>({
    start: async streamController => {
      try {
        await loopSource.start(streamController);
      } catch (error) {
        // Also cover throws before the workflow returns a result. If finish was
        // queued, its consumer still owns finalization after draining the queue.
        reportTerminalTracingError(error);
        failure = { error };
        void streamPublisher?.fail(error);
      }
    },
    pull: streamController => {
      if (failure) streamController.error(failure.error);
    },
  });
}
