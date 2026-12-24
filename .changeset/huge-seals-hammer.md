---
'@mastra/pg': patch
---

Improved performance when editing multiple messages in PostgreSQL. Edits still commit together and respect existing resource checks. Large edits can now include more than 65,535 distinct message IDs. Edits spanning many threads still require enough PostgreSQL lock capacity for all affected threads.

Fixed `saveMessages` returning an extra `type` field when the caller omitted it.
