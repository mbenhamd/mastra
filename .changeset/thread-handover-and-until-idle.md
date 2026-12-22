---
'@mastra/core': patch
---

Fixed agent threads losing messages or stopping when a run or a signal moves between processes, and fixed `streamUntilIdle` continuations that failed or used the wrong thread.

**Signals and threads**

- A message sent with `queueSignal` to a thread that another process is running now waits for that run to end instead of joining it.
- A queued signal is no longer dropped when handing it to another process fails. It goes back to the front of the queue.
- A signal that could not be saved is saved when it is delivered again.
- A message handled by a thread owner in another process now runs with the sender's request context. Auth tokens are still never sent.
- A recovered run no longer fails to start, or waits for the thread, while the execution it replaced is still finishing.
- A queued follow-up that fails to start no longer ends the Node process with an unhandled rejection.

**`streamUntilIdle` and `resumeStreamUntilIdle`**

- Continuations of a run started with `scopes` no longer fail with a scope conflict.
- `resumeStreamUntilIdle` continues on the run's own thread when the agent's default thread has changed since, and accepts a `runId` from `defaultOptions`.
- Aborting now also stops a continuation that starts after the abort.
