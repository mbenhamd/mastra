import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import {
  createMemoryTest,
  createRunFencingTests,
  createSampleMessageV2,
  createSampleThread,
} from '@internal/storage-test-utils';
import { ErrorCategory, ErrorDomain } from '@mastra/core/error';
import type { MastraDBMessage } from '@mastra/core/memory';
import { isRunFenceConflictError, setRunFenceContext, TABLE_MEMORY_RUN_FENCES } from '@mastra/core/storage';
import type {
  MemoryStorage,
  ObservationalMemoryRetractionReceipt,
  RunFence,
  RunFenceScope,
} from '@mastra/core/storage';
import { Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { PostgresStore } from '../../index';
import { connectionString, recordSent, roundTrips, TEST_CONFIG } from '../../test-utils';
import type { Sent } from '../../test-utils';

/** What a statement is, by its SQL: control, fence check, row lock, plain read, or the kind of write. */
function kindOf(sql: string): string {
  if (/^(BEGIN|COMMIT|ROLLBACK)\b/.test(sql)) return sql.split(/\s/)[0]!;
  if (sql.includes(TABLE_MEMORY_RUN_FENCES)) return 'fence';
  if (/^SELECT pg_advisory_xact_lock\b/.test(sql)) return 'advisory';
  if (/^SELECT[\s\S]*\bFOR (UPDATE|SHARE|NO KEY UPDATE)\b/.test(sql)) return 'lock';
  if (/^SELECT\b/.test(sql)) return 'read';
  if (/^INSERT[\s\S]*\bON CONFLICT\b/.test(sql)) return 'upsert';
  // The close settles taken rows (delete and update in one statement); claims and releases move rows.
  if (/^WITH\b[\s\S]*\bdeleted AS\b/.test(sql)) return 'settle';
  if (/^WITH\b/.test(sql)) return 'move';
  return sql.split(/\s/)[0]!.toLowerCase();
}

const kinds = (trips: string[][]) => trips.map(trip => trip.map(kindOf));

/** Every `code` along an error's cause chain. */
function codesOf(error: unknown): unknown[] {
  const codes: unknown[] = [];
  for (let e = error as { code?: unknown; cause?: unknown } | undefined; e; e = e.cause as typeof e) {
    if (e.code !== undefined) codes.push(e.code);
  }
  return codes;
}

// Stands in for the durable runtime's scope, as the run-fencing conformance suite does.
const scopes = new AsyncLocalStorage<RunFenceScope | undefined>();
const fenceContext = setRunFenceContext({ current: () => scopes.getStore(), run: (s, f) => scopes.run(s, f) });

/** Runs `write` in a scope that gives every memory write `fence` and records the conflicts storage reports. */
async function inFenceScope(fence: RunFence, write: () => Promise<unknown>) {
  const conflicts: RunFence[] = [];
  const scope: RunFenceScope = { fenceFor: () => fence, onConflict: f => conflicts.push(f) };
  const error = await fenceContext.run(scope, write).then(
    () => undefined,
    (e: unknown) => e,
  );
  return { error, conflicts };
}

describe.each([
  { mode: 'pipelined', pipeline: true },
  { mode: 'plain', pipeline: false },
])('memory writes on a $mode pool', ({ mode, pipeline }) => {
  const schemaName = `memory_flights_${mode}_${Date.now()}`;
  // A user-supplied pool: the store detects pipelining on the connections it checks out.
  const pool = new Pool({ connectionString, pipeline });
  const failing: { next?: RegExp } = {};
  const sent = recordSent(pool, failing);
  const store = new PostgresStore({ id: `memory-flights-${mode}`, pool, schemaName });
  const threads = `"${schemaName}".mastra_threads`;
  const messagesTable = `"${schemaName}".mastra_messages`;
  let memory: MemoryStorage;

  /**
   * The statement kinds of each round trip on a pipelined pool. On a plain one every statement is a
   * round trip of its own, in the same order, which is what `main` sends; `plain` gives that list
   * where a pipelined flight sends a statement a plain pool never reaches.
   */
  const expectedKinds = (perTrip: string[][], plain = perTrip.flat()) =>
    pipeline ? perTrip : plain.map(kind => [kind]);

  /** Runs `write` and returns the statement kinds of its transaction, by round trip, and its error. */
  const tripsOf = async (write: () => Promise<unknown>) => {
    sent.length = 0;
    const error = await write().then(
      () => undefined,
      (e: unknown) => e,
    );
    return { trips: kinds(roundTrips(sent)), error };
  };

  /** Statements sent outside the transaction of the last call, before its `BEGIN`. */
  const beforeBegin = (statements: Sent[]) => {
    const begin = statements.findLastIndex(statement => statement.sql.startsWith('BEGIN'));
    return statements.slice(0, begin).map(statement => kindOf(statement.sql));
  };

  /** Raises the run's memory fence for `owner-a`, then for `owner-b`: `stale` is a's fence, `current` b's. */
  const takenOver = async () => {
    const runId = `run-${randomUUID()}`;
    const stale = { runId, ownerId: 'owner-a', generation: 1 };
    const current = { runId, ownerId: 'owner-b', generation: 2 };
    await memory.raiseRunFence(stale);
    await memory.raiseRunFence(current);
    return { stale, current };
  };

  const storedThread = async () => {
    const thread = createSampleThread();
    await memory.saveThread({ thread });
    return thread;
  };

  const message = (thread: { id: string; resourceId: string }, createdAt?: Date): MastraDBMessage =>
    createSampleMessageV2({ threadId: thread.id, resourceId: thread.resourceId, createdAt });

  const metadataOf = async (threadId: string) => (await memory.getThreadById({ threadId }))?.metadata;
  const messageIdsOf = async (threadId: string) =>
    (await store.db.manyOrNone<{ id: string }>(`SELECT id FROM ${messagesTable} WHERE thread_id = $1`, [threadId])).map(
      row => row.id,
    );
  const signalRunOf = async (threadId: string) =>
    (
      await store.db.one<{ signalRunId: string | null }>(`SELECT "signalRunId" FROM ${threads} WHERE id = $1`, [
        threadId,
      ])
    ).signalRunId;

  /** A pending signal for `thread`, queued for its signal run. */
  const pendingSignal = async (thread: { id: string; resourceId: string }) => {
    const signal = message(thread);
    await memory.enqueuePendingSignal({ message: signal });
    return signal;
  };

  beforeAll(async () => {
    await store.init();
    memory = (await store.getStore('memory'))!;
  });

  beforeEach(() => {
    sent.length = 0;
    failing.next = undefined;
  });

  afterAll(async () => {
    try {
      await store.db.none(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`);
    } finally {
      await store.close();
      // The store doesn't end a pool it was given.
      await pool.end();
    }
  });

  describe('saveThread', () => {
    // Thread saves wait for BEGIN on both pools. They take the lifecycle and working-memory
    // advisory locks before reading the current owner and metadata under a row lock.
    const saveTrips = (fenced: boolean, end: 'COMMIT' | 'ROLLBACK') => [
      ['BEGIN'],
      ...(fenced ? [['fence']] : []),
      ['advisory'],
      ['advisory'],
      ['lock'],
      ['upsert'],
      [end],
    ];

    it('locks the thread before one upsert without a fence', async () => {
      const thread = createSampleThread();
      sent.length = 0;
      await memory.saveThread({ thread });
      expect(kinds(roundTrips(sent))).toEqual(saveTrips(false, 'COMMIT'));
      expect((await memory.getThreadById({ threadId: thread.id }))?.title).toBe(thread.title);
    });

    it('checks the fence before taking locks and committing the upsert', async () => {
      const { current } = await takenOver();
      const thread = createSampleThread();

      const { trips, error } = await tripsOf(() => memory.saveThread({ thread, fence: current }));

      expect(error).toBeUndefined();
      expect(trips).toEqual(saveTrips(true, 'COMMIT'));
      expect((await memory.getThreadById({ threadId: thread.id }))?.title).toBe(thread.title);
    });

    it("rejects a stale writer's fence and writes nothing", async () => {
      const { stale } = await takenOver();
      const thread = createSampleThread();
      sent.length = 0;

      const { error, conflicts } = await inFenceScope(stale, () => memory.saveThread({ thread }));

      expect(isRunFenceConflictError(error)).toBe(true);
      expect(conflicts).toEqual([stale]);
      expect(kinds(roundTrips(sent))).toEqual([['BEGIN'], ['fence'], ['ROLLBACK']]);
      expect(await memory.getThreadById({ threadId: thread.id })).toBeNull();
    });

    it('rolls back a thread save for another resource', async () => {
      const { current } = await takenOver();
      const thread = await storedThread();

      const { trips, error } = await tripsOf(() =>
        memory.saveThread({ thread: { ...thread, resourceId: 'someone-else', title: 'taken' }, fence: current }),
      );

      expect(String((error as Error)?.message)).toMatch(/belongs to a different resource/);
      expect(trips).toEqual(saveTrips(true, 'ROLLBACK'));
      expect((await memory.getThreadById({ threadId: thread.id }))?.title).toBe(thread.title);
    });

    it('throws the error of a failing upsert and writes nothing', async () => {
      const { current } = await takenOver();
      const thread = createSampleThread();
      failing.next = /^INSERT/;

      const { trips, error } = await tripsOf(() => memory.saveThread({ thread, fence: current }));

      expect(codesOf(error)).toContain('22012');
      expect(codesOf(error)).not.toContain('25P02');
      expect(trips).toEqual(saveTrips(true, 'ROLLBACK'));
      expect(await memory.getThreadById({ threadId: thread.id })).toBeNull();
    });
  });

  describe('updateThreadMetadata', () => {
    const patch = { mastra: { stateSignals: { s: 1 } } };

    it('takes the working-memory lock before the row lock and commits the metadata update', async () => {
      const thread = await storedThread();

      const { trips, error } = await tripsOf(() => memory.updateThreadMetadata({ id: thread.id, update: () => patch }));

      expect(error).toBeUndefined();
      expect(trips).toEqual(expectedKinds([['BEGIN', 'advisory'], ['lock'], ['update', 'COMMIT']]));
      expect(await metadataOf(thread.id)).toEqual({ ...thread.metadata, ...patch });
    });

    it('checks the fence before locking and committing the metadata update', async () => {
      const { current } = await takenOver();
      const thread = await storedThread();

      const { trips, error } = await tripsOf(() =>
        memory.updateThreadMetadata({ id: thread.id, update: () => patch, fence: current }),
      );

      expect(error).toBeUndefined();
      expect(trips).toEqual(expectedKinds([['BEGIN', 'fence'], ['advisory'], ['lock'], ['update', 'COMMIT']]));
      expect(await metadataOf(thread.id)).toEqual({ ...thread.metadata, ...patch });
    });

    it('commits without a write when the update returns nothing', async () => {
      const thread = await storedThread();

      const { trips } = await tripsOf(() => memory.updateThreadMetadata({ id: thread.id, update: () => undefined }));

      expect(trips).toEqual(expectedKinds([['BEGIN', 'advisory'], ['lock'], ['COMMIT']]));
    });

    it('returns null for a thread that is not stored', async () => {
      const { current } = await takenOver();
      let result: unknown = 'unset';

      const { trips } = await tripsOf(async () => {
        result = await memory.updateThreadMetadata({
          id: `thread-${randomUUID()}`,
          update: () => patch,
          fence: current,
        });
      });

      expect(result).toBeNull();
      expect(trips).toEqual(expectedKinds([['BEGIN', 'fence'], ['advisory'], ['lock'], ['COMMIT']]));
    });

    it("reports a stale writer's conflict once before acquiring either lock", async () => {
      const { stale } = await takenOver();
      const thread = await storedThread();
      sent.length = 0;
      const update = vi.fn(() => patch);

      const { error, conflicts } = await inFenceScope(stale, () =>
        memory.updateThreadMetadata({ id: thread.id, update }),
      );

      expect(isRunFenceConflictError(error)).toBe(true);
      expect(conflicts).toEqual([stale]);
      expect(update).not.toHaveBeenCalled();
      expect(kinds(roundTrips(sent))).toEqual(expectedKinds([['BEGIN', 'fence'], ['ROLLBACK']]));
      expect(await metadataOf(thread.id)).toEqual(thread.metadata);
    });

    it('throws the error of a failing update and keeps the stored metadata', async () => {
      const thread = await storedThread();
      failing.next = /^UPDATE/;

      const { trips, error } = await tripsOf(() => memory.updateThreadMetadata({ id: thread.id, update: () => patch }));

      expect(codesOf(error)).toContain('22012');
      expect(trips).toEqual(
        pipeline
          ? [['BEGIN', 'advisory'], ['lock'], ['update', 'COMMIT']]
          : [['BEGIN'], ['advisory'], ['lock'], ['update'], ['ROLLBACK']],
      );
      expect(await metadataOf(thread.id)).toEqual(thread.metadata);
    });
  });

  describe('saveMessages', () => {
    it('returns an omitted or explicit message type as supplied', async () => {
      const thread = await storedThread();
      const untyped = message(thread);
      const typed = { ...message(thread), type: 'text' as const };
      const { messages } = await memory.saveMessages({ messages: [untyped, typed] });

      expect(messages.find(row => row.id === untyped.id)).toStrictEqual(untyped);
      expect(messages.find(row => row.id === typed.id)).toStrictEqual(typed);
      expect(await store.db.one(`SELECT type FROM ${messagesTable} WHERE id = $1`, [untyped.id])).toEqual({
        type: 'v2',
      });
    });

    it('checks the fence before locking and saves without a pre-transaction read', async () => {
      const { current } = await takenOver();
      const thread = await storedThread();
      const messages = [message(thread), message(thread)];

      const { trips, error } = await tripsOf(() => memory.saveMessages({ messages, fence: current }));

      expect(error).toBeUndefined();
      expect(beforeBegin(sent)).toEqual([]);
      expect(trips).toEqual(
        expectedKinds([['BEGIN', 'fence'], ['advisory'], ['lock'], ['upsert', 'update', 'COMMIT']]),
      );
      expect((await messageIdsOf(thread.id)).sort()).toEqual(messages.map(m => m.id).sort());
    });

    it('updates every thread of a save across threads with one statement in the commit flight', async () => {
      // Stored with an old updatedAt so the save's stamp is later on every thread.
      const longAgo = new Date('2020-01-01T00:00:00.000Z');
      const saved = await Promise.all(
        [1, 2, 3].map(async () => {
          const thread = createSampleThread({ date: longAgo });
          await memory.saveThread({ thread });
          return thread;
        }),
      );
      const savedAt = Date.now();

      const { trips, error } = await tripsOf(() => memory.saveMessages({ messages: saved.map(t => message(t)) }));

      expect(error).toBeUndefined();
      expect(beforeBegin(sent)).toEqual([]);
      expect(trips).toEqual(
        expectedKinds([['BEGIN', 'advisory'], ['advisory'], ['advisory'], ['lock'], ['upsert', 'update', 'COMMIT']]),
      );
      for (const thread of saved) {
        const stored = await memory.getThreadById({ threadId: thread.id });
        expect(new Date(stored!.updatedAt).getTime()).toBeGreaterThanOrEqual(savedAt);
      }
    });

    it("rejects a stale writer's fence once and saves nothing", async () => {
      const { stale } = await takenOver();
      const thread = await storedThread();
      const messages = [message(thread)];
      sent.length = 0;

      const { error, conflicts } = await inFenceScope(stale, () => memory.saveMessages({ messages }));

      expect(isRunFenceConflictError(error)).toBe(true);
      expect(conflicts).toEqual([stale]);
      expect(kinds(roundTrips(sent))).toEqual(expectedKinds([['BEGIN', 'fence'], ['ROLLBACK']]));
      expect(await messageIdsOf(thread.id)).toEqual([]);
    });

    it('rolls back once when the row lock fails after the fence passes', async () => {
      const { current } = await takenOver();
      const thread = await storedThread();
      const messages = [message(thread)];
      failing.next = /FOR NO KEY UPDATE/;
      sent.length = 0;

      const { error, conflicts } = await inFenceScope(current, () => memory.saveMessages({ messages }));

      expect(codesOf(error)).toContain('22012');
      expect(conflicts).toEqual([]);
      expect(kinds(roundTrips(sent))).toEqual(
        expectedKinds([['BEGIN', 'fence'], ['advisory'], ['lock'], ['ROLLBACK']]),
      );
      expect(await messageIdsOf(thread.id)).toEqual([]);
    });

    // Without pipelining the save sends one statement at a time, so the threads' updatedAt is taken
    // once the upserts are done, as before flights; with them it is taken when the flight is built.
    it.runIf(!pipeline)('takes the thread updatedAt after an upsert that waited on a row lock', async () => {
      const thread = await storedThread();
      const saved = message(thread);
      await memory.saveMessages({ messages: [saved] });
      const holder = new Pool({ connectionString, max: 1 });
      const lock = await holder.connect();
      try {
        await lock.query('BEGIN');
        await lock.query(`SELECT id FROM ${messagesTable} WHERE id = $1 FOR UPDATE`, [saved.id]);

        const save = memory.saveMessages({ messages: [{ ...saved, content: { ...saved.content, content: 'again' } }] });
        // The save's upsert is waiting on the row lock.
        await vi.waitFor(
          async () =>
            expect(
              await store.db.oneOrNone(
                `SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO "${schemaName}"."mastra_messages"%'`,
              ),
            ).not.toBeNull(),
          { timeout: 5_000, interval: 20 },
        );
        const releasedAt = Date.now();
        await lock.query('COMMIT');
        await save;

        const stored = await memory.getThreadById({ threadId: thread.id });
        expect(new Date(stored!.updatedAt).getTime()).toBeGreaterThanOrEqual(releasedAt);
      } finally {
        lock.release();
        await holder.end();
      }
    });

    // The thread lock is the only existence check, so a missing thread costs no read before BEGIN and
    // still fails with the error the read used to raise.
    it('throws not found for a missing thread at its lock, and saves nothing', async () => {
      const thread = createSampleThread();
      const messages = [message(thread)];

      const { trips, error } = await tripsOf(() => memory.saveMessages({ messages }));

      expect(error).toMatchObject({
        id: 'MASTRA_STORAGE_PG_SAVE_MESSAGES_FAILED',
        domain: ErrorDomain.STORAGE,
        category: ErrorCategory.THIRD_PARTY,
        message: `Thread ${thread.id} not found`,
        details: { threadId: thread.id },
      });
      expect(beforeBegin(sent)).toEqual([]);
      expect(trips).toEqual(expectedKinds([['BEGIN', 'advisory'], ['lock'], ['ROLLBACK']]));
      expect(await messageIdsOf(thread.id)).toEqual([]);
    });

    it('throws not found for a thread deleted while its save waits on the lock, and saves nothing', async () => {
      const thread = await storedThread();
      const messages = [message(thread)];
      const holder = new Pool({ connectionString });
      const lock = await holder.connect();
      try {
        await lock.query('BEGIN');
        await lock.query(`SELECT id FROM ${threads} WHERE id = $1 FOR UPDATE`, [thread.id]);
        const save = memory.saveMessages({ messages }).then(
          () => undefined,
          (e: unknown) => e,
        );
        // The save's thread lock is waiting on the row.
        await vi.waitFor(
          async () =>
            expect(
              await store.db.oneOrNone(
                `SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'SELECT id FROM "${schemaName}"."mastra_threads"%'`,
              ),
            ).not.toBeNull(),
          { timeout: 5_000, interval: 20 },
        );
        await lock.query(`DELETE FROM ${threads} WHERE id = $1`, [thread.id]);
        await lock.query('COMMIT');

        expect(await save).toMatchObject({
          message: `Thread ${thread.id} not found`,
          details: { threadId: thread.id },
        });
        expect(await messageIdsOf(thread.id)).toEqual([]);
      } finally {
        lock.release();
        await holder.end();
      }
    });

    it('throws the error of a failing upsert, not 25P02, and saves nothing', async () => {
      const thread = await storedThread();
      const messages = [message(thread)];
      failing.next = /^INSERT/;

      const { trips, error } = await tripsOf(() => memory.saveMessages({ messages }));

      expect(codesOf(error)).toContain('22012');
      expect(codesOf(error)).not.toContain('25P02');
      expect(trips).toEqual(
        pipeline
          ? [['BEGIN', 'advisory'], ['lock'], ['upsert', 'update', 'COMMIT']]
          : [['BEGIN'], ['advisory'], ['lock'], ['upsert'], ['ROLLBACK']],
      );
      expect(await messageIdsOf(thread.id)).toEqual([]);
    });
  });

  it('does not fill a legacy tool result with arguments from an older call in another thread', async () => {
    const call = message(await storedThread(), new Date('2026-02-01T00:00:00Z'));
    const result = message(await storedThread(), new Date('2026-02-02T00:00:00Z'));
    const tool = { toolName: 'weather', toolCallId: 'call-1' };
    call.role = 'assistant';
    call.content.parts = [
      { type: 'tool-invocation', toolInvocation: { ...tool, state: 'call', args: { city: 'Berlin' } } },
    ];
    await memory.saveMessages({ messages: [call, result] });
    // Older rows stored the tool result as an array without its original arguments.
    await store.db.none(`UPDATE ${messagesTable} SET role = 'tool', type = 'tool-result', content = $1 WHERE id = $2`, [
      JSON.stringify([{ ...tool, type: 'tool-result', result: 'clear' }]),
      result.id,
    ]);

    const { messages } = await memory.listMessagesById({ messageIds: [call.id, result.id] });
    expect(messages.map(row => row.id)).toEqual([call.id, result.id]);
    const part = messages[1]!.content.parts.find(part => part.type === 'tool-invocation');
    expect(part?.toolInvocation.args).toEqual({});
  });

  describe('updateMessages', () => {
    const messageWrites = () => sent.filter(({ sql }) => /^UPDATE\s+\S*mastra_messages"/.test(sql));

    it('reads and updates existing messages among more than 65,535 distinct IDs', async () => {
      const thread = await storedThread();
      const first = message(thread, new Date('2026-02-02T00:00:00Z'));
      const last = message(thread, new Date('2026-02-01T00:00:00Z'));
      await memory.saveMessages({ messages: [first, last] });
      const missing = Array.from({ length: 65_534 }, (_, i) => ({ id: `missing-${i}`, role: 'user' as const }));

      const edits = [
        { id: first.id, role: 'assistant' as const },
        ...missing,
        { id: last.id, role: 'assistant' as const },
      ];
      const updated = await memory.updateMessages({ messages: edits });
      // Memory.updateMessages also looks up the full set of requested IDs outside the write transaction.
      const persisted = await memory.listMessagesById({ messageIds: edits.map(edit => edit.id) });
      expect(updated.map(row => row.id).sort()).toEqual([first.id, last.id].sort());
      expect(updated.every(row => row.role === 'assistant')).toBe(true);
      expect(persisted.messages.map(row => row.id)).toEqual([last.id, first.id]);
      expect(persisted.messages.every(row => row.role === 'assistant')).toBe(true);
    }, 30_000);

    it('batches like edits while preserving omitted fields, merged metadata and the last edit per id', async () => {
      const thread = await storedThread();
      const destination = await storedThread();
      const saved = Array.from({ length: 10 }, () => message(thread));
      for (const row of saved) row.content.metadata = { original: row.id };
      const moved = message(thread);
      const untouched = message(thread);
      await memory.saveMessages({ messages: [...saved, moved, untouched] });

      sent.length = 0;
      const updated = await memory.updateMessages({
        messages: [
          { id: saved[0]!.id, role: 'assistant' },
          ...saved.map(({ id }, index) => ({ id, content: { metadata: { index } } })),
          { id: moved.id, threadId: destination.id, resourceId: destination.resourceId },
          { id: untouched.id },
          { id: randomUUID(), role: 'user' },
        ],
      });

      expect(messageWrites()).toHaveLength(2);
      expect(updated).toHaveLength(12);
      for (const [index, original] of saved.entries()) {
        expect(updated.find(row => row.id === original.id)).toMatchObject({
          role: original.role,
          threadId: thread.id,
          resourceId: thread.resourceId,
          content: { parts: original.content.parts, metadata: { original: original.id, index } },
        });
      }
      expect(await messageIdsOf(destination.id)).toEqual([moved.id]);
      expect(updated.find(row => row.id === untouched.id)?.content).toEqual(untouched.content);
    });

    it('rolls back the batch when the thread timestamp cannot be updated', async () => {
      const thread = await storedThread();
      const saved = [message(thread), message(thread)];
      await memory.saveMessages({ messages: saved });
      failing.next = /^UPDATE\s+\S*mastra_threads"/;
      const { error } = await tripsOf(() =>
        memory.updateMessages({
          messages: saved.map(({ id }) => ({ id, content: { metadata: { changed: true } } })),
        }),
      );
      expect(codesOf(error)).toContain('22012');
      const rows = await memory.listMessagesById({ messageIds: saved.map(row => row.id) });
      expect(rows.messages).toHaveLength(2);
      for (const row of rows.messages) expect(row.content.metadata?.changed).toBeUndefined();
    });

    it('rolls back earlier edits and retractions when PostgreSQL skips one row in a later group', async () => {
      const thread = await storedThread();
      const ids = Array.from({ length: 4 }, () => randomUUID()).sort();
      await memory.saveMessages({ messages: ids.map(id => ({ ...message(thread), id })) });
      // Older messages can have a NULL resource even when their thread has an owner.
      await store.db.none(`UPDATE ${messagesTable} SET "resourceId" = NULL WHERE id = ANY($1::text[])`, [
        ids.slice(0, 2),
      ]);
      const observation = await memory.initializeObservationalMemory({
        threadId: thread.id,
        resourceId: thread.resourceId,
        scope: 'thread',
        config: {},
      });
      const receipts: ObservationalMemoryRetractionReceipt[] = [];
      const edit = () =>
        memory.updateMessages({
          messages: [
            { id: ids[0]!, resourceId: thread.resourceId },
            { id: ids[1]!, resourceId: thread.resourceId },
            { id: ids[2]!, role: 'assistant' },
            { id: ids[3]!, role: 'user' },
          ],
          retractObservationalMemory: true,
          observationalMemoryRetractions: receipts,
        });

      // Only the last row is unchanged. The trigger suppresses its write and RETURNING entry.
      await store.db.none(`CREATE TRIGGER skip_unchanged BEFORE UPDATE ON ${messagesTable}
        FOR EACH ROW EXECUTE FUNCTION suppress_redundant_updates_trigger()`);
      try {
        await expect(edit()).rejects.toMatchObject({ name: 'MessageMutationConflictError', messageId: ids[3] });
      } finally {
        await store.db.none(`DROP TRIGGER skip_unchanged ON ${messagesTable}`);
      }
      expect(receipts).toEqual([]);
      expect((await memory.getObservationalMemory(thread.id, thread.resourceId))?.id).toBe(observation.id);
      const rows = await store.db.manyOrNone(
        `SELECT "resourceId", role FROM ${messagesTable} WHERE id = ANY($1::text[]) ORDER BY id COLLATE "C"`,
        [ids],
      );
      expect(rows.map(row => row.resourceId)).toEqual([null, null, thread.resourceId, thread.resourceId]);
      expect(rows.every(row => row.role === 'user')).toBe(true);

      const updated = await edit();
      expect(updated).toHaveLength(4);
      expect(updated.every(row => row.resourceId === thread.resourceId)).toBe(true);
      expect(updated.find(row => row.id === ids[2])?.role).toBe('assistant');
      expect(receipts).toHaveLength(1);
      expect(await memory.getObservationalMemory(thread.id, thread.resourceId)).toBeNull();
    });

    it('splits a large move at the PostgreSQL bind limit and preserves both ends', async () => {
      const thread = await storedThread();
      const destination = await storedThread();
      // Five fields and three original coordinates per row exceed 65,535 parameters.
      const saved = Array.from({ length: 8192 }, () => message(thread));
      await memory.saveMessages({ messages: saved });
      sent.length = 0;
      const updated = await memory.updateMessages({
        messages: saved.map(({ id }) => ({
          id,
          role: 'assistant' as const,
          type: 'text' as const,
          resourceId: destination.resourceId,
          threadId: destination.id,
          content: { format: 2 as const, parts: [{ type: 'text' as const, text: id }] },
        })),
        replaceContent: true,
      });
      expect(messageWrites()).toHaveLength(2);
      expect(updated).toHaveLength(saved.length);
      expect(await messageIdsOf(thread.id)).toEqual([]);
      for (const row of [updated[0]!, updated.at(-1)!]) {
        expect(row).toMatchObject({
          threadId: destination.id,
          resourceId: destination.resourceId,
          role: 'assistant',
          type: 'text',
          content: { format: 2, parts: [{ type: 'text', text: row.id }] },
        });
      }
    }, 60000);
  });

  describe('pending signals', () => {
    it('setSignalRun on a new run: the lock, then the update and the release with COMMIT', async () => {
      const thread = await storedThread();
      const runId = `run-${randomUUID()}`;

      const { trips, error } = await tripsOf(() => memory.setSignalRun({ threadId: thread.id, runId }));

      expect(error).toBeUndefined();
      expect(trips).toEqual(
        expectedKinds([
          ['BEGIN', 'lock'],
          ['update', 'move', 'COMMIT'],
        ]),
      );
      expect(await signalRunOf(thread.id)).toBe(runId);
    });

    it('setSignalRun on the current run: the update alone with COMMIT', async () => {
      const thread = await storedThread();
      const runId = `run-${randomUUID()}`;
      await memory.setSignalRun({ threadId: thread.id, runId });

      const { trips } = await tripsOf(() => memory.setSignalRun({ threadId: thread.id, runId }));

      expect(trips).toEqual(
        expectedKinds([
          ['BEGIN', 'lock'],
          ['update', 'COMMIT'],
        ]),
      );
    });

    it('setSignalRun on a thread that is not stored writes nothing', async () => {
      const { trips } = await tripsOf(() =>
        memory.setSignalRun({ threadId: `thread-${randomUUID()}`, runId: `run-${randomUUID()}` }),
      );

      expect(trips).toEqual(expectedKinds([['BEGIN', 'lock'], ['COMMIT']]));
    });

    it('claimPendingSignals for the signal run: the lock, then the take and the read with COMMIT', async () => {
      const thread = await storedThread();
      const runId = `run-${randomUUID()}`;
      await memory.setSignalRun({ threadId: thread.id, runId });
      const signal = await pendingSignal(thread);

      let claimed: MastraDBMessage[] = [];
      const { trips, error } = await tripsOf(async () => {
        claimed = await memory.claimPendingSignals({ threadId: thread.id, runId, consumedIds: [] });
      });

      expect(error).toBeUndefined();
      expect(trips).toEqual(
        expectedKinds([
          ['BEGIN', 'lock'],
          ['move', 'read', 'COMMIT'],
        ]),
      );
      expect(claimed.map(m => m.id)).toEqual([signal.id]);
      expect(await memory.listPendingSignals({ threadId: thread.id })).toEqual([]);
    });

    it('claimPendingSignals for another run takes nothing', async () => {
      const thread = await storedThread();
      await memory.setSignalRun({ threadId: thread.id, runId: `run-${randomUUID()}` });
      await pendingSignal(thread);

      const { trips } = await tripsOf(() =>
        memory.claimPendingSignals({ threadId: thread.id, runId: `run-${randomUUID()}`, consumedIds: [] }),
      );

      expect(trips).toEqual(expectedKinds([['BEGIN', 'lock'], ['COMMIT']]));
      expect(await memory.listPendingSignals({ threadId: thread.id })).toHaveLength(1);
    });

    it('throws the error of a failing take and takes nothing', async () => {
      const thread = await storedThread();
      const runId = `run-${randomUUID()}`;
      await memory.setSignalRun({ threadId: thread.id, runId });
      await pendingSignal(thread);
      failing.next = /^WITH/;

      const { trips, error } = await tripsOf(() =>
        memory.claimPendingSignals({ threadId: thread.id, runId, consumedIds: [] }),
      );

      expect(codesOf(error)).toContain('22012');
      expect(codesOf(error)).not.toContain('25P02');
      expect(trips).toEqual(
        pipeline
          ? [
              ['BEGIN', 'lock'],
              ['move', 'read', 'COMMIT'],
            ]
          : [['BEGIN'], ['lock'], ['move'], ['ROLLBACK']],
      );
      expect(await memory.listPendingSignals({ threadId: thread.id })).toHaveLength(1);
    });

    it('closeSignalRun of the signal run: the lock, then settle, release and clear with COMMIT', async () => {
      const thread = await storedThread();
      const runId = `run-${randomUUID()}`;
      await memory.setSignalRun({ threadId: thread.id, runId });
      const consumed = await pendingSignal(thread);
      const kept = await pendingSignal(thread);
      await memory.claimPendingSignals({ threadId: thread.id, runId, consumedIds: [] });

      const { trips, error } = await tripsOf(() =>
        memory.closeSignalRun({ threadId: thread.id, runId, consumedIds: [consumed.id] }),
      );

      expect(error).toBeUndefined();
      expect(trips).toEqual(
        expectedKinds([
          ['BEGIN', 'lock'],
          ['settle', 'move', 'update', 'COMMIT'],
        ]),
      );
      expect(await signalRunOf(thread.id)).toBeNull();
      expect((await memory.listPendingSignals({ threadId: thread.id })).map(m => m.id)).toEqual([kept.id]);
    });

    it('closeSignalRun of an earlier run settles only what it consumed', async () => {
      const thread = await storedThread();
      const runId = `run-${randomUUID()}`;
      await memory.setSignalRun({ threadId: thread.id, runId });

      const { trips } = await tripsOf(() =>
        memory.closeSignalRun({ threadId: thread.id, runId: `run-${randomUUID()}`, consumedIds: [] }),
      );

      expect(trips).toEqual(
        expectedKinds([
          ['BEGIN', 'lock'],
          ['settle', 'COMMIT'],
        ]),
      );
      expect(await signalRunOf(thread.id)).toBe(runId);
    });

    // The settle is first in the commit flight, so the statements behind it fail with 25P02 on a
    // pipelined pool; the method must throw the settle's own error.
    it('throws the error of a failing settle, not 25P02, and changes nothing', async () => {
      const thread = await storedThread();
      const runId = `run-${randomUUID()}`;
      await memory.setSignalRun({ threadId: thread.id, runId });
      const consumed = await pendingSignal(thread);
      await memory.claimPendingSignals({ threadId: thread.id, runId, consumedIds: [] });
      failing.next = /^WITH/;

      const { trips, error } = await tripsOf(() =>
        memory.closeSignalRun({ threadId: thread.id, runId, consumedIds: [consumed.id] }),
      );

      expect(codesOf(error)).toContain('22012');
      expect(codesOf(error)).not.toContain('25P02');
      expect(trips).toEqual(
        pipeline
          ? [
              ['BEGIN', 'lock'],
              ['settle', 'move', 'update', 'COMMIT'],
            ]
          : [['BEGIN'], ['lock'], ['settle'], ['ROLLBACK']],
      );
      expect(await signalRunOf(thread.id)).toBe(runId);
      expect(await messageIdsOf(`mastra-queue:taken:${thread.id}`)).toEqual([consumed.id]);
    });

    it('throws the error of a failing clear and keeps the signal run', async () => {
      const thread = await storedThread();
      const runId = `run-${randomUUID()}`;
      await memory.setSignalRun({ threadId: thread.id, runId });
      failing.next = /^UPDATE/;

      const { trips, error } = await tripsOf(() =>
        memory.closeSignalRun({ threadId: thread.id, runId, consumedIds: [] }),
      );

      expect(codesOf(error)).toContain('22012');
      expect(trips).toEqual(
        pipeline
          ? [
              ['BEGIN', 'lock'],
              ['settle', 'move', 'update', 'COMMIT'],
            ]
          : [['BEGIN'], ['lock'], ['settle'], ['move'], ['update'], ['ROLLBACK']],
      );
      expect(await signalRunOf(thread.id)).toBe(runId);
    });
  });
});

// CI runs no job with PG_TEST_PIPELINE, so the shared memory and run fencing suites run here once
// more on pipelined connections. The other files cover the plain ones.
describe('Postgres memory conformance on pipelined connections', () => {
  const schemaName = `memory_flights_conformance_${Date.now()}`;
  const config = { ...TEST_CONFIG, pipeline: true, schemaName } as typeof TEST_CONFIG;
  const storage = new PostgresStore({ ...config, id: 'memory-flights-conformance' });

  beforeAll(async () => {
    await storage.init();
    const client = await storage.pool.connect();
    client.release();
    expect(client.pipeline).toBe(true);
  });

  afterAll(async () => {
    try {
      await storage.db.none(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`);
    } finally {
      await storage.close();
    }
  });

  createMemoryTest({ storage });
  createRunFencingTests({ storage });
});

/**
 * The methods that pass `readOnlyUntilBegin` promise that nothing they send before `BEGIN` is
 * confirmed writes; the client can't check it. Behind a `BEGIN` the server refuses, what was sent
 * runs outside any transaction, so a write there would persist while the method reports failure.
 */
describe('memory writes behind a BEGIN the server refuses, on a pipelined pool', () => {
  const schemaName = `memory_flights_failed_begin_${Date.now()}`;
  const setupStore = new PostgresStore({ id: 'memory-flights-failed-begin-setup', connectionString, schemaName });
  let setup: MemoryStorage;
  // A live session does not refuse a plain BEGIN, so the failing pool sends one the server rejects.
  const brokenBegin = 'BEGIN ISOLATION LEVEL no_such_level';

  /**
   * A pipelined pool of one connection that sends `brokenBegin` for every `BEGIN` and records the
   * other statements its connection is asked to send. `pid` is that connection's backend.
   */
  const failingStore = () => {
    const pool = new Pool({ connectionString, pipeline: true, max: 1 });
    const sent: string[] = [];
    const backend: { pid?: number; brokenBegins: number } = { brokenBegins: 0 };
    pool.on('connect', client => {
      client.on('error', () => undefined);
      backend.pid = (client as unknown as { processID: number }).processID;
      const query = client.query.bind(client) as (...args: unknown[]) => unknown;
      (client as { query: unknown }).query = (...args: unknown[]) => {
        if (typeof args[0] === 'string' && /^BEGIN\b/.test(args[0])) {
          backend.brokenBegins++;
          return query(brokenBegin, ...args.slice(1));
        }
        // Only what follows the refused BEGIN: a pool statement before the transaction says nothing about it.
        if (backend.brokenBegins > 0) sent.push(typeof args[0] === 'string' ? args[0].trim() : '');
        return query(...args);
      };
    });
    const store = new PostgresStore({ id: 'memory-flights-failed-begin', pool, schemaName, disableInit: true });
    return { pool, store, sent, backend };
  };

  /** Every row of the schema's memory tables, to compare before and after. */
  const storedRows = async () =>
    setupStore.db.one(
      `SELECT
         (SELECT json_agg(t ORDER BY t.id) FROM "${schemaName}".mastra_threads t) AS threads,
         (SELECT json_agg(m ORDER BY m.id) FROM "${schemaName}".mastra_messages m) AS messages,
         (SELECT json_agg(f ORDER BY f."runId") FROM "${schemaName}".${TABLE_MEMORY_RUN_FENCES} f) AS fences`,
    );

  /** A stored thread with a signal run, a pending signal, and a raised memory fence. */
  const prepared = async () => {
    const thread = createSampleThread();
    await setup.saveThread({ thread });
    const runId = `run-${randomUUID()}`;
    await setup.setSignalRun({ threadId: thread.id, runId });
    await setup.enqueuePendingSignal({
      message: createSampleMessageV2({ threadId: thread.id, resourceId: thread.resourceId }),
    });
    const fence = { runId, ownerId: 'owner', generation: 1 };
    await setup.raiseRunFence(fence);
    return { thread, runId, fence };
  };

  beforeAll(async () => {
    await setupStore.init();
    setup = (await setupStore.getStore('memory'))!;
  });

  afterAll(async () => {
    try {
      await setupStore.db.none(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`);
    } finally {
      await setupStore.close();
    }
  });

  type Write = (m: MemoryStorage, run: Awaited<ReturnType<typeof prepared>>) => Promise<unknown>;
  const promised: [string, Write][] = [
    [
      'a thread metadata update',
      (m, { thread, fence }) => m.updateThreadMetadata({ id: thread.id, update: () => ({ changed: true }), fence }),
    ],
    [
      'a message save',
      (m, { thread, fence }) =>
        m.saveMessages({
          messages: [createSampleMessageV2({ threadId: thread.id, resourceId: thread.resourceId })],
          fence,
        }),
    ],
    ['a new signal run', (m, { thread }) => m.setSignalRun({ threadId: thread.id, runId: `run-${randomUUID()}` })],
    [
      'a claim of pending signals',
      (m, { thread, runId }) => m.claimPendingSignals({ threadId: thread.id, runId, consumedIds: [] }),
    ],
    [
      'a close of the signal run',
      (m, { thread, runId }) => m.closeSignalRun({ threadId: thread.id, runId, consumedIds: [] }),
    ],
  ];

  const checkRefusedBegin = async (write: Write, mode: 'serial' | 'pipelined') => {
    const run = await prepared();
    const { pool, store, sent, backend } = failingStore();
    try {
      const before = await storedRows();
      const memory = (await store.getStore('memory'))!;
      await expect(write(memory, run)).rejects.toThrow();
      // A live backend got the refused BEGIN, so the write failed there and not on connecting.
      expect(backend.pid).toBeGreaterThan(0);
      expect(backend.brokenBegins).toBe(1);
      // The failed BEGIN destroys the connection; the server runs what it already received before
      // its backend exits, so once the backend is gone, every statement sent behind BEGIN has run.
      await vi.waitFor(
        async () =>
          expect(
            (await setupStore.db.oneOrNone('SELECT 1 FROM pg_stat_activity WHERE pid = $1', [backend.pid])) ?? null,
          ).toBeNull(),
        { timeout: 5_000, interval: 20 },
      );
      expect(await storedRows()).toEqual(before);
      if (mode === 'serial') {
        expect(sent).toEqual([]);
      } else {
        expect(sent.some(sql => /^SELECT\b[\s\S]*\bFOR (UPDATE|SHARE|NO KEY UPDATE)\b/.test(sql))).toBe(true);
        for (const sql of sent) expect(sql).toMatch(/^SELECT\b/);
      }
    } finally {
      await pool.end();
    }
  };

  it('sends nothing behind a refused BEGIN for a fenced thread save', async () => {
    await checkRefusedBegin(
      (m, { thread, fence }) => m.saveThread({ thread: { ...thread, title: 'changed' }, fence }),
      'serial',
    );
  });

  it.each(promised)('%s sends only SELECTs behind BEGIN and writes nothing', async (_, write) => {
    await checkRefusedBegin(write, 'pipelined');
  });
});
