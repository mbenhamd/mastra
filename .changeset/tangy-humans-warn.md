---
'@mastra/core': patch
---

Fixed a bug in the `called` strategy that made independent tools run one at a time when the provider also ran a search.

Harness waits now prioritize results from newly finished workers while keeping the requested order. Evidence previews flag omitted details and show only complete source identifiers. Fixed a bug that could expose internal instructions when Harness retried an empty reply after tool use.
