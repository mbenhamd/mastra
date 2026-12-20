---
'@mastra/core': patch
'@mastra/server': patch
---

Fixed a declined approval call staying open when another approval in the same batch suspended the run. The tool-call step now publishes the call's `tool-output-denied` chunk as soon as the decline settles it, and the mapping step only records the decline. Each declined call gets exactly one `tool-output-denied` chunk in both the regular and evented loops.

That early chunk passes through the agent's output processors, as before: a processor can replace, drop or block it, and a processor error fails the step instead of publishing the raw chunk. A processor that edits the chunk in place no longer changes the decision and arguments the run records or the model reads.

An agent network keeps a sub-agent's decline reason in the sub-agent's result when the network suspends again for another approval in the same batch.

Harness sessions now end a declined call only once. A repeated `tool-output-denied` for a call that has already ended, or one for a call the run never started, no longer emits a second `tool_end`, counts the call again or adds a receipt. A later call that reuses the id still ends normally.

A declined call whose resumed run could not register now keeps its decline, also when another approval in the batch suspends the run again or an earlier call used the same id. Its `tool_end` output is the decline reason with `isError: false`, and the completed run output carries its error receipt. Before, the call ended as an unavailable result with `isError: true` and no receipt.

A stale `tool-output-denied` from another run no longer ends or clears a call that reuses its id, and a decline for a parked call ends it only once its resume was accepted.

A Harness sub-agent's completion is verified only against tool results its own run produced. Output processors and stream transforms can still change what a result, error or decline says, or drop it. A tool terminal that leaves an output processor or a stream transform counts only as the one result it was made from, checked at each processor step against the part that step was given, also at each step of a processor workflow the caller creates, and in the regular, durable and evented engines alike. One that is put out a second time, kept from another run (also as a shallow copy such as `{ ...part }`), made up, missing its call id, or moved to another call, tool or terminal type no longer ends a call, reaches the run's `toolResults` or counts as a receipt, and stream transforms no longer emit it. The run keeps its own copy of each tool result, taken when it accepts the result, and what a stream transform puts out, and what a thread stream replays to later readers, is a copy taken as the part goes out, so a stream transform that changes a part after putting it out changes nothing the run reports. An output processor that changes a tool result in place after returning it can still keep a Harness session from ending that call or recording its receipt, but does not make the result count for another call. These copies keep a typed array's bytes and its other own properties, except that a typed array of more than 4096 elements (a 2 MiB `Buffer`, say) keeps only its symbol-keyed ones, so copying it costs no more than copying its bytes. These checks do not cover a tool terminal that a tool or processor writes into the stream directly with `writer.custom`.

When a run fails on a model error, an output processor that turns the error into anything but an error chunk with an `Error` (a tool result, say), by returning a new part or by changing the part in place, no longer changes what the run puts out: the original error goes out, as in the durable engine.

The server's pending-resume snapshot for a Harness session no longer exposes the storage-only `failedResumeConsumptionUnknown` mark.
