import type { MessageList } from '../../../agent/message-list';
import type { ObservabilityContext } from '../../../observability';
import type { ProcessorState, ProcessorStreamWriter } from '../../../processors';
import type { ProcessorRunner } from '../../../processors/runner';
import type { RequestContext } from '../../../request-context';
import { safeEnqueue } from '../../../stream/base';
import {
  bindToolTerminalSource,
  carryToolTerminalSource,
  claimProcessorOutput,
  toolTerminalIdentity,
} from '../../../stream/base/tool-terminal-source';
import type { ChunkType, TripwirePayload } from '../../../stream/types';

/**
 * Publish a chunk a workflow step created itself (a tool result, tool error or declined
 * approval) through the run's output stream processors, as the model's own chunks are.
 *
 * Returns the part the processors accepted, or null when they filtered it out or blocked it;
 * a block publishes a tripwire chunk instead and calls `onBlocked` with it. With `holdTripwire`
 * the caller publishes that tripwire itself. A processor error propagates: the unprocessed part is
 * never published in its place.
 *
 * A tool result, tool error or decline is bound to the call it came from first (see
 * `tool-terminal-source`), as an occurrence of these processors' run, and so is the part a processor
 * returns in its place, or reprocesses for it. A processor may change what such a part says (its
 * result, error or reason) or drop it, but not whose terminal it is: a part that names another call,
 * another tool or another outcome than the terminal it came from is withheld, as if the processor had
 * dropped it, so it neither ends a call nor reaches the run's records. So is a tool terminal a
 * processor made from no part it was given here, or kept from another run, and a second part for one
 * occurrence (see `claimProcessorOutput`).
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
    holdTripwire,
  }: {
    /** Absent when no output processor implements `processOutputStream`. */
    runner: ProcessorRunner | undefined;
    processorStates: Map<string, ProcessorState> | undefined;
    observabilityContext?: ObservabilityContext;
    requestContext?: RequestContext;
    messageList?: MessageList;
    streamWriter?: ProcessorStreamWriter;
    controller: ReadableStreamDefaultController<any>;
    onBlocked?: (tripwire: TripwirePayload) => void;
    /** Leave the tripwire to the caller, which publishes it once the calls before this chunk are published. */
    holdTripwire?: boolean;
  },
): Promise<ChunkType<OUTPUT> | null> {
  const identity = toolTerminalIdentity(chunk);
  if (identity) bindToolTerminalSource(chunk, identity, processorStates);
  if (!runner || !processorStates) {
    safeEnqueue(controller, chunk);
    return chunk;
  }
  const states = processorStates as Map<string, ProcessorState<OUTPUT>>;
  const {
    part: returned,
    blocked,
    reason,
    tripwireOptions,
    processorId,
  } = await runner.processPart(chunk, states, observabilityContext, requestContext, messageList, 0, streamWriter);

  const enqueueTripwire = (r?: string, opts?: { retry?: boolean; metadata?: unknown }, pid?: string) => {
    const tripwire: TripwirePayload = {
      reason: r || 'Output processor blocked content',
      retry: opts?.retry,
      metadata: opts?.metadata,
      processorId: pid,
    };
    onBlocked?.(tripwire);
    if (!holdTripwire) safeEnqueue(controller, { type: 'tripwire', payload: tripwire } as ChunkType<OUTPUT>);
  };

  if (blocked) {
    // Emit a tripwire chunk so downstream knows about the abort
    enqueueTripwire(reason, tripwireOptions, processorId);
    return null;
  }

  carryToolTerminalSource(chunk, returned);
  const processed = claimProcessorOutput(returned, states) ? returned : null;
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
      enqueueTripwire(r.reason, r.tripwireOptions, r.processorId);
      return processed ? (processed as ChunkType<OUTPUT>) : null;
    }
    if (r.part != null && claimProcessorOutput(r.part, states)) {
      safeEnqueue(controller, r.part as ChunkType<OUTPUT>);
    }
  }

  return processed ? (processed as ChunkType<OUTPUT>) : null;
}
