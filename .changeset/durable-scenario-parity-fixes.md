---
'@mastra/core': patch
'@mastra/observability': patch
---

Fixed durable and evented agents where they still differed from regular agents after the latest upstream sync:

- **Rejected input:** A message that an input processor blocks in `processInput` is no longer saved to memory by durable agents.
- **Default callbacks:** `onFinish`, `onStepFinish`, `onChunk`, `onError` and `onAbort` from an agent's `defaultOptions` are called for durable streams. A callback in the call options still replaces the default one.
- **Request details:** `output.request` and the `request` passed to `onFinish` hold the model request when this process runs the steps.
- **Resume:** A resumed run keeps its `autoResumeSuspendedTools` setting, and a new message no longer starts a turn on a parked run that is being resumed. A deferred background tool can suspend again after the process that started it resumed the run.
- **Observe:** `observe()` returns the messages of a run that a worker in another process executes.
- **Signals:** A run no longer hangs when a queued signal carries an `onDelivered` callback, and a queued signal can interrupt the retry of a failed attachment download.
- **Tracing:** Resumed durable runs record their input, the run span lists its available tools, and a run on a worker in another process ends each span once. A model call that a queued signal replaced is reported as interrupted, and a step cut short by the caller is reported as aborted.
