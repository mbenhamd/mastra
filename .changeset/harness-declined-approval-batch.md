---
'@mastra/core': patch
---

Fixed a declined approval call staying open when another approval in the same batch suspended the run. The tool-call step now publishes the call's `tool-output-denied` chunk as soon as the decline settles it, and the mapping step only records the decline. Each declined call gets exactly one `tool-output-denied` chunk in both the regular and evented loops.

Harness sessions now end a declined call only once. A repeated `tool-output-denied` for a call that has already ended, or one for a call the run never started, no longer emits a second `tool_end`, counts the call again or adds a receipt. A later call that reuses the id still ends normally.

A declined call whose resumed run could not register now keeps its decline. Its `tool_end` output is the decline reason with `isError: false`, and the completed run output carries its error receipt. Before, the call ended as an unavailable result with `isError: true` and no receipt.
