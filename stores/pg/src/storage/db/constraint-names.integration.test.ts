import { randomUUID } from 'node:crypto';
import { Pool } from 'pg';
import { expect, it } from 'vitest';
import { exportSchemas, PostgresStore } from '../index';
import { connectionString } from '../test-utils';

it.each(['runtime', 'export'] as const)(
  'keeps the spans primary key distinct from workflow replica identity on %s creation and reopen',
  async creation => {
    const schemaName = `long_${randomUUID().replaceAll('-', '')}`.padEnd(63, 'x');
    const pool = new Pool({ connectionString });
    const ddl = exportSchemas(schemaName);
    try {
      if (creation === 'export') await pool.query(ddl);
      for (const phase of ['initial', 'reopen']) {
        const store = new PostgresStore({
          id: `constraints-${phase}`,
          connectionString,
          schemaName,
          enabledDomains: ['workflows', 'observability'],
        });
        try {
          await store.init();
          const { rows } = await pool.query<{ name: string; relation: string }>(
            `SELECT c.conname AS name, t.relname AS relation
             FROM pg_constraint c
             JOIN pg_class t ON t.oid = c.conrelid
             JOIN pg_index i ON i.indexrelid = c.conindid
             WHERE c.connamespace = $1::regnamespace
               AND ((t.relname = 'mastra_ai_spans' AND c.contype = 'p')
                 OR (t.relname = 'mastra_workflow_snapshot' AND c.contype = 'u' AND i.indisreplident))
             ORDER BY t.relname`,
            [schemaName],
          );
          expect(rows.map(row => row.relation)).toEqual(['mastra_ai_spans', 'mastra_workflow_snapshot']);
          expect(rows[1]!.name).toBe(schemaName);
          expect(rows[0]!.name).not.toBe(rows[1]!.name);
          for (const row of rows) expect(ddl).toContain(`ADD CONSTRAINT ${row.name}\n`);
        } finally {
          await store.close();
        }
      }
    } finally {
      await pool.query(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`).finally(() => pool.end());
    }
  },
  60_000,
);
