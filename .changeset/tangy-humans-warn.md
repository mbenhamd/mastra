---
'@mastra/core': patch
---

Fixed unnecessary serialization of independent tools alongside provider-executed searches. Harness waits now prioritize newly finished workers while preserving result order. Evidence previews indicate omitted details and keep source identifiers exact. Fixed an issue where models could echo internal Harness instructions when recovering from an empty reply after tool use.
