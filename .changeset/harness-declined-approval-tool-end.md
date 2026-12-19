---
'@mastra/core': patch
---

Fixed Harness sessions leaving a declined approval call open. A declined approval now ends its call with a `tool-output-denied` chunk, which the session did not handle, so the call's `tool_start` never got a `tool_end`. The session now ends the call with one `tool_end` whose output is the decline reason, as it did when the decline arrived as a tool result.
