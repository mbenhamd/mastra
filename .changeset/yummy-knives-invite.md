---
'@mastra/pg': minor
---

Added a compact PostgreSQL read for `workflows.getWorkflowRunMetadata({ workflowName, runId })`. Checking a run’s status or owner transfers only its metadata across the database connection.
