import { afterEach } from 'vitest';

// prepare() intentionally retains a one-time runtime capability until it is
// consumed or explicitly released. Tests use deterministic UUIDs, so clear
// abandoned preparations between isolated cases.
//
// run-registry.ts publishes its clear function when it loads. Call that instead
// of importing the module: a test file that never loaded it has nothing to
// clear, and one that called vi.resetModules() would load the durable module
// graph again here, under whatever globals and mocks the test left behind.
afterEach(() => {
  const clear = (globalThis as { [key: symbol]: unknown })[Symbol.for('mastra.agent.durable.clearGlobalRunRegistry')];
  if (typeof clear === 'function') clear();
});
