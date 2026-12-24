---
'@mastra/core': patch
---

Fixed a lost message when a replica takes over a thread after observing the previous run accept input. The new run now processes the forwarded message once, in order.

Fixed shutdown on short thread leases. When a tool ignores an abort, followers can now receive the run's interruption before the lease expires.
