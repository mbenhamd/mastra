---
'@mastra/core': patch
---

Fixed workflow runs on storage v2 and nested, canceled, resumed and scheduled runs that failed or stayed open:

- **Storage v2:** Step events are published only after the step's result is saved, `bail()` ends a run as `success` in storage as well, a run canceled by another process returns `canceled`, and `shouldPersistSnapshot` sees the same step results on every write. Starting a run that another process created at the same moment no longer overwrites it, and a `pruneSnapshot` hook that edits the snapshot it receives no longer changes the run's result.
- **Cancel:** `cancel()` works on runs that were never saved, and calling it again finishes canceling suspended nested runs when an earlier cancel stopped halfway. A run canceled before it started stays canceled: a later `start()` is refused in every process. A run that cancels itself while a step is finishing streams `workflow-canceled` again.
- **Resume:** Resuming a nested run directly now holds the lease of the run it continues, so recovery in another process no longer restarts it. A run taken over by another process rejects with a run ownership conflict instead of returning the new owner's result.
- **Nested runs:** Loops, foreach items and step retries can run the same nested workflow again on storage v2. State changes from nested runs no longer overwrite changes made by steps running beside them, and a state key that a nested run removes is removed from its parent's state too.
- **Foreach:** The `step.failed`, `step.suspended` and `step.finished` events of a foreach item that didn't succeed are published only after its result is saved.
- **Postgres:** Restarting a run that was stored without a `resourceId` no longer fails when it reaches a nested workflow.
- **Agent runs:** Recovering a resumed agent run after a crash no longer runs an approved tool again once the step that ran it was saved. The run continues from its newest step (including under `shouldPersistSnapshot` policies that omit `pending` on storage v2 and `only suspended`/`only suspended and success` on storage v1, and on storage v1 across iterations), and a repeated approval of a finished tool call is refused right away. A resumed run stays readable in storage, with its latest messages, until its final reply is saved. Recovering an evented agent run that stopped inside or after a resumed tool call continues from its saved progress instead of hanging or failing across the resumed iteration.
- **Schedules:** A process that only runs the scheduler now hands scheduled runs to workers in other processes.
- **Zod 3:** Durable agents with tools that end a run no longer fail to load with a Zod 3 peer dependency, and saved tool results refuse infinite numbers as they do with Zod 4.
