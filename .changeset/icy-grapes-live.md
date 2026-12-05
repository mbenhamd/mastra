---
'@mastra/core': minor
---

Added `getWorkflowRunMetadata()` to workflow storage. Use `await workflows.getWorkflowRunMetadata({ workflowName, runId })` to read the owner, status, and timestamps for one run.
