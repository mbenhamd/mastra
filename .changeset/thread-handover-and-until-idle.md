---
'@mastra/core': patch
---

Fixed agent threads losing messages or stopping when a run or a signal moves between processes, and fixed `streamUntilIdle` continuations that failed or used the wrong thread.

**Signals and threads**

- A message sent with `queueSignal` to a thread that another process is running now waits for that run to end instead of joining it.
- An unheld queued signal whose drained forward fails to publish is put back at the front of the local queue (and deduplicated on same-id retry) instead of being dropped.
- A signal that could not be saved is saved when it is delivered again.
- A message handled by a thread owner in another process now runs with the sender's request context. Auth tokens are still never sent.
- A recovered run no longer fails to start, waits for the thread, or loses its suspended approval when the execution it replaced finishes.
- Fire-and-forget follow-up drains now catch rejections so a failed follow-up does not end the Node process with an unhandled rejection.

**`streamUntilIdle` and `resumeStreamUntilIdle`**

- Continuations of a run started with `scopes` no longer fail with a scope conflict.
- `resumeStreamUntilIdle` continues on the run's own thread when the agent's default thread has changed since, and accepts a `runId` from `defaultOptions`.
- Aborting or starting a new until-idle turn now also stops continuations and discards superseded parked runs via `abortRunStream`.
