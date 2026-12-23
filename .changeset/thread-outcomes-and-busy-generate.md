---
'@mastra/core': patch
---

Fixed agent threads that lost messages, showed the wrong end of a run, or stopped between runs, and made `agent.generate()` take its turn on a busy thread.

**`generate()` on a busy thread**

- `agent.generate()` on a thread with a run in progress now waits for that run to end, as `agent.stream()` does. Two concurrent calls no longer interleave their messages. Read-only and threadless calls do not wait.
- As with `agent.stream()`, a suspended `agent.generate()` (waiting on tool approval or `suspend()`) now parks on its thread and holds its thread lease until resumed (`resumeGenerate()`, `approveToolCallGenerate()`, `declineToolCallGenerate()`, or `resumeStream()`), aborted (`abortRunStream()`), or expired by the suspended-run TTL. While parked, signals sent to the thread route to the parked run, and runs started from another process abort with an empty result until the parked run is resumed or aborted.
- Resuming a suspended run with `resumeGenerate()`, `approveToolCallGenerate()`, or `declineToolCallGenerate()` now registers the resumed turn on the thread runtime so completion releases the thread lease and drains queued input (and a re-suspension remains tracked).
- This also applies to a tool that calls `generate()` on the thread of the run it belongs to: that call now waits for its own run. Give the inner call a different thread, no thread, or read-only memory.
- As with `agent.stream()`, a `runId` can be in use by only one call at a time: a second `generate()` with memory and the `runId` of a call still in progress fails with `is already reserved`.
- As with `agent.stream()`, the `abortSignal` a tool receives follows the caller's signal while the run is in progress, and no longer after the run has ended.
- The built-in guard processors (`ModerationProcessor`, `PIIDetector`, `LanguageDetector`, `PromptInjectionDetector` and `SystemPromptScrubber`) no longer pass the reserved thread and resource ids of the request context to their internal model call, so they never wait for the run they guard.

**Signals and threads**

- A chat that is reopened with `subscribeToThread({ withRunStatus: true })` now learns how the thread's last run ended, or that it is waiting for an answer, even when the run ended in another process.
- A message sent right after a run ended starts its own run instead of being handed to the run that already answered.
- Input sent before a run started is acknowledged with what happened to it, and is no longer reported as delivered when its run never took it.
- A notification delivered to a run that fails before its first model step is delivered again instead of being recorded as handled.
- Queued messages start once the run before them has released the thread, also when that run ended in another process.
- A signal that was handed to another process is not run a second time when its sender retries it.
- For agents without memory, the parts of an ended run are dropped from the thread's replay after a short delay. The run's start and outcome stay.
- State signals from signal providers, such as `TimeSignalProvider`, now see the messages your configured processors changed.

**Suspended runs**

- Snapshots of suspended runs are smaller: the conversation state was stored twice.
- Resuming a run that was not suspended reports `details.timedOut` when the wait for the suspension ran out, so a channel can keep its approval card answerable.

**Other fixes**

- `streamUntilIdle({ messages })` now fails with the same clear error as `stream({ messages })`.
- An execution engine that gets registered while a call's messages are read is now used for that call.
- A sub-agent that borrowed its parent's memory no longer passes it on to its own sub-agents. Give those sub-agents memory of their own if they need it.
- Resolving dynamic skills now creates a `skill_action` span named `skill:resolve`.
