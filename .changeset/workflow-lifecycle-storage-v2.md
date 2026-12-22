---
'@mastra/core': patch
---

Fixed workflow runs on storage v2 and nested, canceled, resumed and scheduled runs that failed or stayed open:

- **Storage v2:** Step events are published only after the step's result is saved, `bail()` ends a run as `success` in storage as well, a run canceled by another process returns `canceled`, and `shouldPersistSnapshot` sees the same step results on every write.
- **Cancel:** `cancel()` works on runs that were never saved, and calling it again finishes canceling suspended nested runs when an earlier cancel stopped halfway. A run that cancels itself while a step is finishing streams `workflow-canceled` again.
- **Resume:** Resuming a nested run directly now holds the lease of the run it continues, so recovery in another process no longer restarts it. A run taken over by another process rejects with a run ownership conflict instead of returning the new owner's result.
- **Nested runs:** Loops, foreach items and step retries can run the same nested workflow again on storage v2, and state changes from nested runs no longer overwrite changes made by steps running beside them.
- **Postgres:** Restarting a run that was stored without a `resourceId` no longer fails when it reaches a nested workflow.
- **Agent runs:** A resumed agent run stays readable in storage until its final reply is saved.
- **Schedules:** A process that only runs the scheduler now hands scheduled runs to workers in other processes.
- **Zod 3:** Durable agents with tools that end a run no longer fail to load with a Zod 3 peer dependency.
