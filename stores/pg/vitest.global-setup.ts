import pg from 'pg';
import type { TestProject } from 'vitest/node';

import { workerDatabaseName } from './vitest.setup';

type ServerConfig = {
  url: string;
  extensions: string[];
  optional: boolean;
};

function formatHost(host: string): string {
  return host.includes(':') && !host.startsWith('[') ? `[${host}]` : host;
}

function replaceDatabase(url: string, database: string): string {
  const parsed = new URL(url);
  parsed.pathname = `/${database}`;
  return parsed.toString();
}

function isConnectionRefused(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  if ((error as { code?: unknown }).code === 'ECONNREFUSED') return true;
  const nested = (error as { errors?: unknown }).errors;
  return Array.isArray(nested) && nested.length > 0 && nested.every(isConnectionRefused);
}

function getServers(): ServerConfig[] {
  const host = formatHost(process.env.POSTGRES_HOST || 'localhost');
  const port = process.env.POSTGRES_PORT || '5434';
  const user = encodeURIComponent(process.env.POSTGRES_USER || 'postgres');
  const password = encodeURIComponent(process.env.POSTGRES_PASSWORD || 'postgres');
  const configuredTimescaleUrl = process.env.PG_VNEXT_TIMESCALE_URL;
  const timescalePort = process.env.PG_VNEXT_TIMESCALE_PORT || '5435';

  return [
    {
      url: `postgresql://${user}:${password}@${host}:${port}/postgres`,
      extensions: ['CREATE EXTENSION IF NOT EXISTS vector'],
      optional: false,
    },
    {
      // Fork CI only runs the primary pgvector service (5434); TimescaleDB (5435)
      // is only needed by v-next observability suites. Skip provisioning worker
      // databases on the default Timescale port when nothing is listening there,
      // unless PG_VNEXT_TIMESCALE_URL was explicitly configured.
      url: configuredTimescaleUrl
        ? replaceDatabase(configuredTimescaleUrl, 'postgres')
        : `postgres://${user}:${password}@${host}:${timescalePort}/postgres`,
      extensions: [],
      optional: !configuredTimescaleUrl,
    },
  ];
}

async function dropWorkerDatabases(workers: number, servers: ServerConfig[]) {
  for (const server of servers) {
    const admin = new pg.Client({ connectionString: server.url });
    await admin.connect();
    try {
      for (let worker = 1; worker <= workers; worker++) {
        await admin.query(`DROP DATABASE IF EXISTS ${workerDatabaseName(worker)} WITH (FORCE)`);
      }
    } finally {
      await admin.end();
    }
  }
}

// VITEST_POOL_ID runs 1..maxWorkers. Read the resolved value so --maxWorkers or
// VITEST_MAX_WORKERS can't start a worker that has no database.
export default async function setup(project: TestProject) {
  const workers = project.config.maxWorkers;
  const activeServers: ServerConfig[] = [];

  try {
    for (const server of getServers()) {
      const admin = new pg.Client({ connectionString: server.url });
      try {
        await admin.connect();
      } catch (error) {
        await admin.end().catch(() => {});
        if (server.optional && isConnectionRefused(error)) {
          continue;
        }
        throw error;
      }

      activeServers.push(server);
      try {
        for (let worker = 1; worker <= workers; worker++) {
          const name = workerDatabaseName(worker);
          await admin.query(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`);
          await admin.query(`CREATE DATABASE ${name}`);
          const db = new pg.Client({ connectionString: replaceDatabase(server.url, name) });
          await db.connect();
          try {
            for (const statement of server.extensions) await db.query(statement);
          } finally {
            await db.end();
          }
        }
      } finally {
        await admin.end();
      }
    }
  } catch (error) {
    await dropWorkerDatabases(workers, activeServers).catch(() => {});
    throw error;
  }

  return () => dropWorkerDatabases(workers, activeServers);
}
