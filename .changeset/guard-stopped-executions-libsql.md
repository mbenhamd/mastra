---
'@mastra/libsql': patch
---

Fixed stopped-run cleanup deleting a newer canceled workflow execution with the same run ID in libSQL. A delayed deadline cleanup now checks execution ownership before closing the signal queue for a reused run ID.
