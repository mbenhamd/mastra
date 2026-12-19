---
'@mastra/core': patch
---

Fixed a declined approval call staying open when another approval in the same batch suspended the run. The tool-call step now publishes the call's `tool-output-denied` chunk as soon as the decline settles it, and the mapping step only records the decline. Each declined call gets exactly one `tool-output-denied` chunk in both the regular and evented loops.

That early chunk passes through the agent's output processors, as before: a processor can replace, drop or block it, and a processor error fails the step instead of publishing the raw chunk. A processor that edits the chunk in place no longer changes the decision and arguments the run records or the model reads.

An agent network keeps a sub-agent's decline reason in the sub-agent's result when the network suspends again for another approval in the same batch.

Harness sessions now end a declined call only once. A repeated `tool-output-denied` for a call that has already ended, or one for a call the run never started, no longer emits a second `tool_end`, counts the call again or adds a receipt. A later call that reuses the id still ends normally.

A declined call whose resumed run could not register now keeps its decline, also when another approval in the batch suspends the run again or an earlier call used the same id. Its `tool_end` output is the decline reason with `isError: false`, and the completed run output carries its error receipt. Before, the call ended as an unavailable result with `isError: true` and no receipt.

A stale `tool-output-denied` from another run no longer ends or clears a call that reuses its id, and a decline for a parked call ends it only once its resume was accepted.
