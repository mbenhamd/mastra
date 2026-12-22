import type { MessageList } from '../../../agent/message-list';
import type { TripWireOptions } from '../../../agent/trip-wire';
import type { ObservabilityContext } from '../../../observability';
import type { ProcessorState, ProcessorStreamWriter } from '../../../processors';
import type { ProcessorRunner } from '../../../processors/runner';
import type { RequestContext } from '../../../request-context';
import {
  bindToolTerminalSource,
  claimProcessorOutput,
  toolTerminalIdentity,
} from '../../../stream/base/tool-terminal-source';
import type { ChunkType } from '../../../stream/types';

export interface ProcessChunkDeps<OUTPUT = undefined> {
  /**
   * Pre-built runner sharing the run's processor states. `undefined` means no
   * output processors are configured (main: none passed to the loop; durable:
   * registry entry is empty after a process hop, so the live processor
   * instances are unavailable) — the chunk is emitted unprocessed.
   */
  runner: ProcessorRunner | undefined;
  processorStates: Map<string, ProcessorState<OUTPUT>> | undefined;
  observabilityContext?: ObservabilityContext;
  requestContext?: RequestContext;
  messageList?: MessageList;
  /** Writer for processor-emitted custom chunks (routed to the engine's stream). */
  streamWriter?: ProcessorStreamWriter;
  /** The run's abort signal, so a processor waiting on I/O for a chunk can stop when the run is cancelled. */
  abortSignal?: AbortSignal;
  /**
   * Engine emission hook: main enqueues on the request-scoped stream
   * controller; durable publishes via pubsub (no-op when pubsub is absent).
   */
  emitChunk: (chunk: ChunkType<OUTPUT>) => void | Promise<void>;
  /**
   * Optional processor-error mapper. When omitted, processor errors propagate
   * and fail the step. The mapper may throw an engine-specific error, suppress
   * the chunk by returning `null`, or return a replacement chunk. A replacement
   * is emitted unless a processed chunk already reached the stream.
   */
  onProcessorError?: (error: unknown, originalChunk: ChunkType<OUTPUT>) => ChunkType<OUTPUT> | null;
  /**
   * Durable-only: the finish chunk that normally tears down stream-processor
   * spans never reaches this pipeline, so spans opened for this chunk are
   * ended right after processing. Main's spans end via the finish chunk in
   * the inner stream pipeline that shares the same processor states.
   */
  endSpansAfterProcessing?: boolean;
  /**
   * The chunk was written to a stream writer (a processor hook's or a
   * processor-injected tool's `writer.custom` / `writer.write`), not produced
   * by the run. A tool terminal in it is no occurrence of the run, so it is not
   * bound: what the processors put out for it is withheld, as the regular
   * loop's output writer withholds it.
   */
  written?: boolean;
}

/**
 * Shared per-chunk output-processor pipeline: run a
 * tool-shaped chunk through the run's output processors, emit the processed
 * chunk (or a tripwire when blocked), then drain any parts a processor
 * stashed for reprocessing (e.g. the non-text part that triggered a
 * BatchPartsProcessor flush), pushing each back through the whole chain.
 *
 * Returns the processed chunk, or `null` if a processor blocked it (a
 * tripwire chunk is emitted instead), dropped it, or put out a part in its
 * place that was withheld (see the last adjudication).
 *
 * Adjudications:
 * - `drainReprocessParts` (previously main-only, added a month after the
 *   durable engine forked): stashed parts were silently dropped on the
 *   durable engine; both engines now drain.
 * - Error policy stays per-engine via `onProcessorError` (see the hook doc).
 * - A tool result, tool error or decline is bound to the call it came from
 *   before the processors see it, as an occurrence of their run (the run's
 *   processor state map), as `processAndEnqueueOutputChunk` binds the regular
 *   loop's: the part a processor returns, and each part it reprocesses, goes
 *   out only once it is claimed for that occurrence (see
 *   `claimProcessorOutput`). A part naming another call, tool or outcome, one
 *   made up or kept from another run, and a second part for one occurrence are
 *   withheld, as if the processor had dropped them. A chunk `written` to a
 *   stream writer is not bound. With no processors the chunk goes out as the
 *   producer made it.
 */
export async function processAndEmitChunk<OUTPUT = undefined>(
  chunk: ChunkType<OUTPUT>,
  deps: ProcessChunkDeps<OUTPUT>,
): Promise<ChunkType<OUTPUT> | null> {
  const { runner, processorStates } = deps;

  if (!runner || !processorStates) {
    await deps.emitChunk(chunk);
    return chunk;
  }

  const identity = deps.written ? undefined : toolTerminalIdentity(chunk);
  if (identity) bindToolTerminalSource(chunk, identity, processorStates);

  const emitTripwire = async (reason?: string, opts?: TripWireOptions<unknown>, processorId?: string) => {
    await deps.emitChunk({
      type: 'tripwire',
      payload: {
        reason: reason || 'Output processor blocked content',
        retry: opts?.retry,
        metadata: opts?.metadata,
        processorId,
      },
    } as ChunkType<OUTPUT>);
  };

  let emitted: ChunkType<OUTPUT> | null = null;
  // Durable tool-shaped chunks own their stream-processor spans. Since the
  // producer-side pipeline shares processor states with the consumer stream,
  // a model-stream span may still be open here (tool execution can overlap
  // the step's stream); joining it would let concurrent tool results write
  // into one span. Close it first so this chunk opens and ends its own span.
  if (deps.endSpansAfterProcessing) {
    runner.endStreamProcessorSpans(processorStates);
  }
  try {
    const {
      part: processed,
      blocked,
      reason,
      tripwireOptions,
      processorId,
    } = await runner.processPart(
      chunk,
      processorStates,
      deps.observabilityContext,
      deps.requestContext,
      deps.messageList,
      0,
      deps.streamWriter,
      deps.abortSignal,
    );

    if (blocked) {
      // Emit a tripwire chunk so downstream knows about the block
      await emitTripwire(reason, tripwireOptions, processorId);
      return null;
    }

    if (processed && claimProcessorOutput(processed, processorStates)) {
      await deps.emitChunk(processed);
      emitted = processed;
    }

    // Emit any parts a processor stashed for reprocessing, pushing each back
    // through the whole chain so it gets downstream processing.
    const reprocessed = await runner.drainReprocessParts(
      processorStates,
      deps.observabilityContext,
      deps.requestContext,
      deps.messageList,
      0,
      deps.streamWriter,
      deps.abortSignal,
    );
    for (const r of reprocessed) {
      if (r.blocked) {
        await emitTripwire(r.reason, r.tripwireOptions, r.processorId);
        return emitted;
      }
      if (r.part != null && claimProcessorOutput(r.part, processorStates)) {
        await deps.emitChunk(r.part);
      }
    }

    return emitted;
  } catch (error) {
    if (!deps.onProcessorError) {
      throw error;
    }
    const fallback = deps.onProcessorError(error, chunk);
    if (emitted) {
      // The processed chunk already reached the stream — don't emit again.
      return emitted;
    }
    if (fallback != null) {
      await deps.emitChunk(fallback);
    }
    return fallback;
  } finally {
    if (deps.endSpansAfterProcessing) {
      runner.endStreamProcessorSpans(processorStates);
    }
  }
}
