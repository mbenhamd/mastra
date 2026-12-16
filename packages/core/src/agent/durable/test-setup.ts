import { afterEach } from 'vitest';

// prepare() intentionally retains a one-time runtime capability until it is
// consumed or explicitly released. Tests use deterministic UUIDs, so clear
// abandoned preparations between isolated cases. Import lazily inside afterEach
// so test files' hoisted vi.unmock(...) calls (e.g. utils/retry-after) run
// before any durable runtime module graph is loaded.
afterEach(async () => {
  const { clearGlobalRunRegistry } = await import('./run-registry');
  clearGlobalRunRegistry();
}, 60_000);
