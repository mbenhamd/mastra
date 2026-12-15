---
'@mastra/core': minor
'@mastra/memory': minor
'@mastra/pg': minor
---

Added run-fence enforcement to `initializeObservationalMemory`, `retractObservationalMemory`, and `deleteThread`, added atomic thread-only OM cursor reset (`resetObservedThreadCursor` + `saveMessages({ requireUnobservedObservationalMemory: true })`), and added `MemoryStorage.eraseThreadConditionally` for atomic, fenced conditional thread/message erasure without raw storage SQL.
