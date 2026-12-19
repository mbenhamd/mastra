---
'@mastra/core': patch
---

Fixed Harness sessions leaving a declined approval call open. A declined approval now ends its call with a `tool-output-denied` chunk, which the session did not handle, so the call's `tool_start` never got a `tool_end`. The session now ends the call with one `tool_end` whose output is the decline reason.

A declined call's run tool receipt is now an error, because the tool never ran. A delegated run can no longer cite a declined call as evidence of success. A subagent whose only tool call was declined must report `blocked` rather than `completed`.
