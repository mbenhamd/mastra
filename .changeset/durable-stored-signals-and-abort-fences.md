---
'@mastra/core': patch
---

Fixed durable and evented agents losing messages sent to a running thread, running overlapping `generate()` calls on one thread, and running a tool that was approved after its run was aborted.

**Messages sent to a running thread**

- A worker taking over a thread can receive queued messages even if it hosted an earlier turn. Retrying an answered message through the worker that answered it no longer looks like a queue transfer. Workers must still be connected to pass in-memory messages to each other.
- A message sent to a thread while an `EventedAgent` run is in progress is now stored with that run when the storage supports it, as it already was for an `Agent` with `durable.executionEngine: 'evented'`. The run reads it at its next step, also when another process executes that step. For an `EventedAgent`, that process must have prepared, resumed or recovered the run itself. A `DurableAgent` on the default engine still keeps these messages in the memory of its process.
- With stored signals, a message that arrives just as a run ends can now start the next turn. Before, it could be reported as delivered to the ended run and never be read.
- A message sent while a run is still starting is reported as delivered once the run has taken it. If the run fails to start, the message is either kept for the thread's next turn, or `accepted` rejects with an error that says it can be sent again. Before, it could be reported as delivered and dropped, or `accepted` never settled.
- A signal sent with `ifActive.expireWithRun` is now also dropped with its run when the run's messages are stored. A later execution that reuses the same run ID cannot receive it. Older workers skip these messages. Upgrade all workers that read a shared queue before using this option. Before rolling back, let the updated workers finish or cancel any run with these messages pending.
- When a total deadline ends a run before its transcript can be saved, accepted messages remain available to the next turn. If the run closes before a run-scoped message is stored, the sender receives `discard`. A later run reusing the same ID can complete its tool loop after the previous run timed out.
- Aborting a run during preparation no longer lets a delayed write clear the next run's queue or a failed start delete its thread. Waiting for a busy thread can be canceled even if workflow storage stops responding.
- An input processor that sends a message to its own thread must not wait for `accepted` before it returns: the run only takes the message after its input processors finished.

**`generate()` and `stream()` on a busy thread**

- `generate()` on a `DurableAgent` or `EventedAgent` now waits for the run in progress on its thread, as `stream()` and `Agent.generate()` do. Calls without a thread, and calls that only read memory, do not wait. Memory and request context set in the agent's default options count too.
- With a pubsub that shares thread leases between servers, durable and evented runs also wait for a run on another server. A start that still finds another run holding the thread fails instead of running beside it.
- A run that waits for an approval no longer blocks a new turn from the same agent ID. That turn takes the thread over, and the waiting run can still be approved afterwards. A new turn from a different agent ID still waits for the parked run, preserving cross-agent thread serialization. If another turn still holds the thread, a shared worker can refuse the approval with `AGENT_THREAD_LEASE_CONFLICT`. Retry after that turn finishes.
- A tool that calls `generate()` or `stream()` on the thread of the run it belongs to now waits for its own run. Give the inner call a different thread or no thread.

**Approvals after an abort**

- Approving, declining or resuming a run that was aborted while it waited now fails with `AGENT_RESUME_ABORTED_RUN` for `DurableAgent` and `EventedAgent`, and for an `Agent` with `durable.executionEngine` whose run has no thread. Before, the approved tool still ran.
- This also holds on another server that uses the same storage. An `EventedAgent` or `DurableAgent` server that never held the run still reports `DURABLE_AGENT_RESUME_OWNER_MISMATCH` first when it can't tell that the run is its own.
- With in-memory storage, abort cleanup checks the execution generation before deleting stored workflow rows. A newer canceled execution that reused the same ID keeps its rows.
- The abort applies only to the run that was aborted. Reuse its `runId` only after the registry entry and stored run have both been removed. If clearing the old abort then fails, you can retry the start with that ID.
- On storage version 1, in-memory and PostgreSQL stores retain ended evented runs. For those runs, `stream()` and `generate()` with the `runId` of a run that was aborted while it waited fail with `DURABLE_AGENT_RUN_ID_CONFLICT`, instead of waiting forever. Use a new `runId`, or `storageVersion: 2`.
- `abort()` on the handle returned by `stream()`, `resume()` or `observe()` now ends a `DurableAgent` or `EventedAgent` run that waits for an approval, with or without a thread.
