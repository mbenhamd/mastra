---
'@mastra/core': patch
'@mastra/observability': patch
---

Fixed durable and evented agents where they still differed from regular agents after the latest upstream sync:

- **Rejected input:** A message that an input processor blocks in `processInput` is no longer saved to memory or sent to live scorers by durable agents, and ends the durable loop immediately (skipping background-task checks, goal evaluation, `isTaskComplete`, `onIterationComplete`, and signal-drain continuations) so queued follow-up signals start a fresh turn and rejected text is never sent to a model or persisted in score storage.
- **Default callbacks:** `onFinish`, `onStepFinish`, `onChunk`, `onError`, `onAbort` and `onSuspended` from an agent's `defaultOptions` are called for durable streams. A callback in the call options still replaces the default one.
- **Request details:** `output.request` and the `request` passed to `onFinish` hold the model request when this process runs the steps.
- **Resume & delegation:** A resumed run keeps its `autoResumeSuspendedTools` setting across warm, cross-host, and `untilIdle` resumes (overrides on a parallel sibling that completes without re-suspending are preserved in-process while its remaining siblings stay parked), a new message no longer starts a turn on a parked run that is being resumed, a deferred background tool can suspend again after the process that started it resumed the run, `recoverResume()` requires a `suspended` snapshot, and cancelled sub-agent delegations report `success: false` for both `'abort'` and `'aborted'` finish reasons.
- **Observe:** `observe()` returns the messages of a run that a worker in another process executes.
- **Signals:** A run no longer hangs when a queued signal carries an `onDelivered` callback, and a queued signal can interrupt the retry of a failed attachment download.
- **Tracing:** Resumed durable runs record their input, the run span lists its available tools, and a run on a worker in another process ends each span once. A model call that a queued signal replaced is reported as interrupted, and a step cut short by the caller is reported as interrupted with `finishReason: 'abort'`.
