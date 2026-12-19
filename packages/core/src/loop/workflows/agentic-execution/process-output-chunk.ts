import type { MessageList } from '../../../agent/message-list';
import type { ObservabilityContext } from '../../../observability';
import type { ProcessorState, ProcessorStreamWriter } from '../../../processors';
import type { ProcessorRunner } from '../../../processors/runner';
import type { RequestContext } from '../../../request-context';
import { safeEnqueue } from '../../../stream/base';
import type { ChunkType } from '../../../stream/types';

/**
 * Publish a chunk a workflow step created itself (a tool result, tool error or declined
 * approval) through the run's output stream processors, as the model's own chunks are.
 *
 * Returns the part the processors accepted, or null when they filtered it out or blocked it;
 * a block publishes a tripwire chunk instead and calls `onBlocked`. A processor error
 * propagates: the unprocessed part is never published in its place.
 */
export async function processAndEnqueueOutputChunk<OUTPUT>(
  chunk: ChunkType<OUTPUT>,
  {
    runner,
    processorStates,
    observabilityContext,
    requestContext,
    messageList,
    streamWriter,
    controller,
    onBlocked,
  }: {
    /** Absent when no output processor implements `processOutputStream`. */
    runner: ProcessorRunner | undefined;
    processorStates: Map<string, ProcessorState> | undefined;
    observabilityContext?: ObservabilityContext;
    requestContext?: RequestContext;
    messageList?: MessageList;
    streamWriter?: ProcessorStreamWriter;
    controller: ReadableStreamDefaultController<any>;
    onBlocked?: () => void;
  },
): Promise<ChunkType<OUTPUT> | null> {
  if (!runner || !processorStates) {
    safeEnqueue(controller, chunk);
    return chunk;
  }
  const states = processorStates as Map<string, ProcessorState<OUTPUT>>;
  const {
    part: processed,
    blocked,
    reason,
    tripwireOptions,
    processorId,
  } = await runner.processPart(chunk, states, observabilityContext, requestContext, messageList, 0, streamWriter);

  const enqueueTripwire = (r?: string, opts?: { retry?: boolean; metadata?: unknown }, pid?: string) => {
    safeEnqueue(controller, {
      type: 'tripwire',
      payload: {
        reason: r || 'Output processor blocked content',
        retry: opts?.retry,
        metadata: opts?.metadata,
        processorId: pid,
      },
    } as ChunkType<OUTPUT>);
  };

  if (blocked) {
    // Emit a tripwire chunk so downstream knows about the abort
    onBlocked?.();
    enqueueTripwire(reason, tripwireOptions, processorId);
    return null;
  }

  if (processed) {
    safeEnqueue(controller, processed as ChunkType<OUTPUT>);
  }

  // Emit any parts a processor stashed for reprocessing (e.g. the non-text
  // part that triggered a BatchPartsProcessor flush), pushing each back
  // through the whole chain so it gets downstream processing.
  const reprocessed = await runner.drainReprocessParts(
    states,
    observabilityContext,
    requestContext,
    messageList,
    0,
    streamWriter,
  );
  for (const r of reprocessed) {
    if (r.blocked) {
      onBlocked?.();
      enqueueTripwire(r.reason, r.tripwireOptions, r.processorId);
      return processed ? (processed as ChunkType<OUTPUT>) : null;
    }
    if (r.part != null) {
      safeEnqueue(controller, r.part as ChunkType<OUTPUT>);
    }
  }

  return processed ? (processed as ChunkType<OUTPUT>) : null;
}
