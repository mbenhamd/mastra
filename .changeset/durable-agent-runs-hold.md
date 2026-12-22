---
'@mastra/core': patch
---

Fixed durable agent runs that used the wrong user, hung, or lost callbacks when they were resumed, recovered or aborted:

- **Resume:** Resuming a run without a request context no longer reuses the auth token, signed-in user, roles or permissions that server authentication set on the request that started it, including for dynamic default options and authorization. A `user` value your app sets on the request context itself is still carried over, so pass a request context on resume when you authorize with one. Resume data that doesn't match the suspended tool's `resumeSchema` is rejected right away and the run stays suspended, so you can resume it again with corrected data.
- **Scorers:** Goal and task-completion scorers receive the run's full request context again while the run is live. The auth token is never included.
- **Recovery:** `recover()` calls the agent's default `onFinish`, `onError` and `onAbort` callbacks. A run that stopped before its first restartable checkpoint is reported as such instead of failing with a generic error, and a total timeout that passes while recovery starts is saved.
- **Run IDs:** Two Mastra instances with separate storage can use the same run ID in one process. Instances that share a workflow store still refuse it, including when both start the run at the same time.
- **Abort:** Tool calls no longer wait for a slow abort subscription when their run stops, and finished runs release their abort subscription. A total timeout that ends a model stream is logged and traced as an error.
- **Tracing:** Resumed and recovered runs continue the trace of the original run, and an unsampled run stays unsampled when it is resumed.
- **Tools and processors:** The agent's `tools` function runs before memory is resolved, so memory can depend on what it writes to the request context. Tool chunks are marked as final when no output processor handles stream chunks, and a processor that returns something other than messages fails with a clear error instead of emptying the conversation. Output processors receive the agent on resumed and observed streams.
- **Read-only memory:** A finished background task no longer starts a new turn on a thread the run may only read.
- **Startup:** Models, instructions, workspace, memory and processors are resolved in parallel where they don't depend on each other. An agent with `storageVersion: 2` warns when its storage can only keep version 1 runs.
