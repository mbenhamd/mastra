export const workerDatabaseName = (worker: number | string) => `mastra_test_w${worker}`;

// Runs in each worker before test files import, so test-utils' TEST_CONFIG and the
// `process.env.DB_URL ||` defaults in test files point at this worker's database.
if (process.env.VITEST_POOL_ID) {
  const database = workerDatabaseName(process.env.VITEST_POOL_ID);
  const rawHost = process.env.POSTGRES_HOST || 'localhost';
  const host = rawHost.includes(':') && !rawHost.startsWith('[') ? `[${rawHost}]` : rawHost;
  const port = process.env.POSTGRES_PORT || '5434';
  const user = encodeURIComponent(process.env.POSTGRES_USER || 'postgres');
  const password = encodeURIComponent(process.env.POSTGRES_PASSWORD || 'postgres');
  process.env.POSTGRES_DB = database;
  process.env.DB_URL = `postgresql://${user}:${password}@${host}:${port}/${database}`;
  process.env.POSTGRES_CONNECTION_STRING = process.env.DB_URL;
  if (process.env.PG_VNEXT_TIMESCALE_URL) {
    const parsed = new URL(process.env.PG_VNEXT_TIMESCALE_URL);
    parsed.pathname = `/${database}`;
    process.env.PG_VNEXT_TIMESCALE_URL = parsed.toString();
  } else {
    const timescalePort = process.env.PG_VNEXT_TIMESCALE_PORT || '5435';
    process.env.PG_VNEXT_TIMESCALE_URL = `postgres://${user}:${password}@${host}:${timescalePort}/${database}`;
  }
}
