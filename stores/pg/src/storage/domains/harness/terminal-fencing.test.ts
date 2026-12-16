import { randomUUID } from 'node:crypto';

import { createSampleSessionRecord } from '@internal/storage-test-utils';
import {
  HarnessStorageLeaseConflictError,
  HarnessStorageSessionClosedError,
  HarnessTerminalHandoffFencedError,
  HarnessTerminalHandoffIdentityConflictError,
  TABLE_HARNESS_MESSAGE_RESULTS,
  TABLE_HARNESS_SESSIONS,
  TABLE_HARNESS_TERMINAL_ADMISSIONS,
  TABLE_HARNESS_TERMINAL_TOMBSTONES,
  harnessTerminalGrantTombstoneId,
} from '@mastra/core/storage';
import type {
  AgentSignalResultEvidence,
  HarnessStorage,
  HarnessTerminalAdmissionInput,
  SessionRecord,
} from '@mastra/core/storage';
import { Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import { EXPORTED_FENCE_AUTHORITY, EXPORTED_FENCE_EXPIRES_AT } from '../../exported-fence';
import { PostgresStore } from '../../index';
import { TEST_CONFIG } from '../../test-utils';

vi.setConfig({ testTimeout: 60_000, hookTimeout: 60_000 });

const HARNESS = 'default';
const INTERRUPTED = { code: 'harness.run_interrupted', message: 'interrupted on adoption' };

function terminalStore(id: string, schemaName: string, extra: Record<string, unknown> = {}) {
  return new PostgresStore({
    ...TEST_CONFIG,
    id,
    schemaName,
    enabledDomains: ['harness'],
    sessionRecordProjection: { enabled: true },
    terminalHandoff: { enabled: true },
    ...extra,
  });
}

async function createNativeSession(
  harness: HarnessStorage,
  id: string,
  ownerId = `owner-${id}`,
  ttlMs = 60_000,
): Promise<SessionRecord> {
  const record = createSampleSessionRecord({
    id,
    harnessName: HARNESS,
    resourceId: `resource-${id}`,
    threadId: `thread-${id}`,
  });
  const result = await harness.createOrLoadActiveSession(record, { initialLease: { ownerId, ttlMs } });
  if (!result.created) throw new Error(`expected a fresh session for ${id}`);
  return (await harness.loadSession({ harnessName: HARNESS, sessionId: id }))!;
}

function admissionFor(session: SessionRecord, tag: string): HarnessTerminalAdmissionInput {
  return {
    harnessName: HARNESS,
    sessionId: session.id,
    resourceId: session.resourceId,
    threadId: session.threadId,
    sessionIncarnation: session.sessionIncarnation!,
    admissionId: `admission-${tag}`,
    admissionHash: `admission-hash-${tag}`,
    signalId: `signal-${tag}`,
    runId: `run-${tag}`,
    executionGrant: { key: `grant-${tag}`, generation: 1 },
    finalizerId: 'doxa.chat',
    finalizerVersion: '1',
    seed: { admissionId: `admission-${tag}` },
    createdAt: Date.now(),
  };
}

function pendingEvidence(input: HarnessTerminalAdmissionInput): AgentSignalResultEvidence {
  return {
    status: 'pending',
    signalId: input.signalId,
    runId: input.runId,
    operationKind: 'message',
    admissionId: input.admissionId,
    admissionHash: input.admissionHash,
    harnessName: input.harnessName,
    sessionId: input.sessionId,
    resourceId: input.resourceId,
    threadId: input.threadId,
    createdAt: Date.now(),
    updatedAt: Date.now(),
  };
}

function revocation(input: HarnessTerminalAdmissionInput) {
  return {
    harnessName: input.harnessName,
    sessionId: input.sessionId,
    admissionId: input.admissionId,
    executionGrant: input.executionGrant,
    reason: { code: 'doxa.turn_released', message: 'released before admission' },
  };
}

async function tombstoneNullability(store: PostgresStore, schemaName: string) {
  const rows = await store.db.manyOrNone<{ column_name: string; is_nullable: string }>(
    `SELECT column_name, is_nullable FROM information_schema.columns
      WHERE table_schema = $1 AND table_name = $2 AND column_name IN ('session_incarnation', 'admission_hash')
      ORDER BY column_name`,
    [schemaName, TABLE_HARNESS_TERMINAL_TOMBSTONES],
  );
  return Object.fromEntries(rows.map(row => [row.column_name, row.is_nullable]));
}

async function makeTombstoneIdentityRequired(store: PostgresStore, schemaName: string) {
  await store.db.none(
    `ALTER TABLE "${schemaName}"."${TABLE_HARNESS_TERMINAL_TOMBSTONES}"
       ALTER COLUMN session_incarnation SET NOT NULL,
       ALTER COLUMN admission_hash SET NOT NULL`,
  );
}

describe('HarnessPG pre-admission grant revocation', () => {
  const schemaName = `pf4981_revoke_${randomUUID().replaceAll('-', '_')}`;
  const store = terminalStore('pg-harness-revoke-store', schemaName);
  const harness = () => store.stores.harness!;
  const extraSchemas: string[] = [];

  beforeAll(async () => {
    await store.init();
  });

  beforeEach(async () => {
    await harness().dangerouslyClearAll();
  });

  afterAll(async () => {
    for (const extra of [schemaName, ...extraSchemas]) {
      await store.db.none(`DROP SCHEMA IF EXISTS "${extra}" CASCADE`).catch(() => {});
    }
    await store.close();
  });

  it('fences a never-admitted grant with an identity-less tombstone; the late admission is cancelled', async () => {
    expect(harness().supportsTerminalGrantRevocation).toBe(true);
    const session = await createNativeSession(harness(), 'revoke-first');
    const input = admissionFor(session, 'revoke-first');

    const revoked = await harness().revokeTerminalGrant({ ...revocation(input), revokedAt: 1_700_000_000_000 });
    expect(revoked).toMatchObject({ status: 'revoked', revokedAt: 1_700_000_000_000 });
    await expect(harness().revokeTerminalGrant(revocation(input))).resolves.toEqual({
      ...revoked,
      status: 'duplicate',
    });
    const row = await store.db.one<Record<string, unknown>>(
      `SELECT session_id, session_incarnation, admission_id, admission_hash, reason_json
         FROM "${schemaName}"."${TABLE_HARNESS_TERMINAL_TOMBSTONES}" WHERE id = $1`,
      [revoked.tombstoneId],
    );
    expect(row).toMatchObject({
      session_id: session.id,
      session_incarnation: null,
      admission_id: input.admissionId,
      admission_hash: null,
    });

    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await expect(
      harness().admitTerminalHandoff(input, { leaseOwner: { ownerId: session.ownerId! } }),
    ).resolves.toMatchObject({ status: 'cancelled' });
    // The lease holder's undispatched reservation was settled in the same transaction.
    await expect(
      harness().loadMessageResultEvidence({
        harnessName: HARNESS,
        sessionId: session.id,
        resourceId: session.resourceId,
        threadId: session.threadId,
        signalId: input.signalId,
      }),
    ).resolves.toMatchObject({ status: 'failed', error: { code: 'harness.terminal_cancelled' } });
    const admissions = await store.db.one<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM "${schemaName}"."${TABLE_HARNESS_TERMINAL_ADMISSIONS}"`,
    );
    expect(admissions.count).toBe('0');
    await expect(
      harness().cancelTerminalHandoff({
        harnessName: HARNESS,
        sessionId: session.id,
        sessionIncarnation: session.sessionIncarnation!,
        admissionId: input.admissionId,
        admissionHash: input.admissionHash,
        executionGrant: input.executionGrant,
        reason: { code: 'cancelled', message: 'stop' },
      }),
    ).resolves.toMatchObject({ status: 'duplicate', tombstoneId: revoked.tombstoneId });
  });

  it('returns an existing admission unchanged and conflicts on a foreign identity', async () => {
    const session = await createNativeSession(harness(), 'admit-first');
    const input = admissionFor(session, 'admit-first');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    const admitted = await harness().admitTerminalHandoff(input);
    expect(admitted.status).toBe('created');

    await expect(harness().revokeTerminalGrant(revocation(input))).resolves.toMatchObject({
      status: 'admitted',
      admission: { id: admitted.admission.id, status: 'pending' },
    });
    const tombstones = await store.db.one<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM "${schemaName}"."${TABLE_HARNESS_TERMINAL_TOMBSTONES}"`,
    );
    expect(tombstones.count).toBe('0');
    await expect(
      harness().revokeTerminalGrant({ ...revocation(input), admissionId: 'admission-foreign' }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffIdentityConflictError);
  });

  it('serializes concurrent revoke and admit of one grant to exactly one winner', async () => {
    const session = await createNativeSession(harness(), 'revoke-race');
    for (let round = 0; round < 12; round++) {
      const input = admissionFor(session, `revoke-race-${round}`);
      await harness().writeMessageResultEvidence(pendingEvidence(input));
      const [revoked, admitted] = await Promise.all([
        harness().revokeTerminalGrant(revocation(input)),
        harness().admitTerminalHandoff(input),
      ]);
      // Either the revocation won (the admission is cancelled and nothing is
      // admitted) or the admission won (the revocation reports it unchanged).
      const outcome = `${revoked.status}/${admitted.status}`;
      expect(['revoked/cancelled', 'admitted/created']).toContain(outcome);
      const stored = await harness().loadTerminalAdmission({
        harnessName: HARNESS,
        sessionId: session.id,
        admissionId: input.admissionId,
        executionGrant: input.executionGrant,
      });
      expect(stored === null).toBe(outcome === 'revoked/cancelled');
    }
  });

  it('serializes with closure export and refuses a session that export handed off', async () => {
    const session = await createNativeSession(harness(), 'handed-off');
    const sessions = `"${schemaName}"."${TABLE_HARNESS_SESSIONS}"`;

    // An export whose REPEATABLE READ snapshot predates the revocation cannot
    // retire the session afterwards: it fails and re-exports with the tombstone.
    let retirementError: unknown;
    await store.db
      .tx(async t => {
        await t.none('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ');
        await t.one(`SELECT id FROM ${sessions} WHERE harness_name = $1 AND id = $2`, [HARNESS, session.id]);
        await harness().revokeTerminalGrant(revocation(admissionFor(session, 'during-export')));
        try {
          await t.none(`UPDATE ${sessions} SET version = version + 1 WHERE harness_name = $1 AND id = $2`, [
            HARNESS,
            session.id,
          ]);
        } catch (error) {
          retirementError = error;
          throw error;
        }
      })
      .catch(() => {});
    expect(retirementError).toMatchObject({ code: '40001' });

    // Once an export retired the session here, its admissions belong to the
    // destination store: a revocation here would fence nothing.
    await store.db.none(
      `UPDATE ${sessions} SET owner_id = $3, lease_expires_at = $4, closed_at = $5
        WHERE harness_name = $1 AND id = $2`,
      [HARNESS, session.id, EXPORTED_FENCE_AUTHORITY, EXPORTED_FENCE_EXPIRES_AT, Date.now()],
    );
    const after = admissionFor(session, 'after-export');
    await expect(harness().revokeTerminalGrant(revocation(after))).rejects.toBeInstanceOf(
      HarnessTerminalHandoffFencedError,
    );
    const tombstones = await store.db.one<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM "${schemaName}"."${TABLE_HARNESS_TERMINAL_TOMBSTONES}" WHERE grant_key = $1`,
      [after.executionGrant.key],
    );
    expect(tombstones.count).toBe('0');
  });

  it.each(['init', 'first use'] as const)(
    'relaxes a legacy NOT NULL tombstone table on %s, and legacy tombstones still fence',
    async path => {
      const legacySchema = `pf4981_legacy_${path === 'init' ? 'init' : 'lazy'}_${randomUUID().slice(0, 8)}`;
      extraSchemas.push(legacySchema);
      const creator = terminalStore(`pg-legacy-creator-${path}`, legacySchema);
      await creator.init();
      const upgraded = terminalStore(`pg-legacy-upgraded-${path}`, legacySchema);
      try {
        const session = await createNativeSession(
          creator.stores.harness!,
          `legacy-${path === 'init' ? 'init' : 'lazy'}`,
        );
        const legacy = admissionFor(session, 'legacy');
        await creator.stores.harness!.cancelTerminalHandoff({
          harnessName: HARNESS,
          sessionId: session.id,
          sessionIncarnation: session.sessionIncarnation!,
          admissionId: legacy.admissionId,
          admissionHash: legacy.admissionHash,
          executionGrant: legacy.executionGrant,
          reason: { code: 'cancelled', message: 'legacy cancel' },
        });
        await makeTombstoneIdentityRequired(creator, legacySchema);
        expect(await tombstoneNullability(creator, legacySchema)).toEqual({
          admission_hash: 'NO',
          session_incarnation: 'NO',
        });

        if (path === 'init') await upgraded.init();
        const harnessUpgraded = upgraded.stores.harness!;
        await expect(
          harnessUpgraded.revokeTerminalGrant(revocation(admissionFor(session, 'fresh'))),
        ).resolves.toMatchObject({ status: 'revoked' });
        expect(await tombstoneNullability(creator, legacySchema)).toEqual({
          admission_hash: 'YES',
          session_incarnation: 'YES',
        });
        await harnessUpgraded.writeMessageResultEvidence(pendingEvidence(legacy));
        await expect(harnessUpgraded.admitTerminalHandoff(legacy)).resolves.toMatchObject({ status: 'cancelled' });
      } finally {
        await upgraded.close();
        await creator.close();
      }
    },
  );

  it('leaves an external-schema tombstone table to the operator migration', async () => {
    const externalSchema = `pf4981_external_${randomUUID().slice(0, 8)}`;
    extraSchemas.push(externalSchema);
    const creator = terminalStore('pg-external-creator', externalSchema);
    await creator.init();
    const external = terminalStore('pg-external-store', externalSchema, { disableInit: true });
    try {
      const session = await createNativeSession(creator.stores.harness!, 'external');
      await makeTombstoneIdentityRequired(creator, externalSchema);
      const input = admissionFor(session, 'external');

      // No runtime DDL: the revocation fails on the constraint and writes nothing.
      await expect(external.stores.harness!.revokeTerminalGrant(revocation(input))).rejects.toThrow();
      expect(await tombstoneNullability(creator, externalSchema)).toEqual({
        admission_hash: 'NO',
        session_incarnation: 'NO',
      });
      const before = await creator.db.one<{ count: string }>(
        `SELECT COUNT(*)::text AS count FROM "${externalSchema}"."${TABLE_HARNESS_TERMINAL_TOMBSTONES}"`,
      );
      expect(before.count).toBe('0');

      // After the operator applies the migration the revocation succeeds.
      await creator.db.none(
        `ALTER TABLE "${externalSchema}"."${TABLE_HARNESS_TERMINAL_TOMBSTONES}"
           ALTER COLUMN session_incarnation DROP NOT NULL,
           ALTER COLUMN admission_hash DROP NOT NULL`,
      );
      await expect(external.stores.harness!.revokeTerminalGrant(revocation(input))).resolves.toMatchObject({
        status: 'revoked',
      });
    } finally {
      await external.close();
      await creator.close();
    }
  });
});

describe('HarnessPG lease-fenced dispatch compare-and-swap', () => {
  const schemaName = `pf4981_dispatch_${randomUUID().replaceAll('-', '_')}`;
  const store = terminalStore('pg-harness-dispatch-lease-store', schemaName);
  const harness = () => store.stores.harness!;

  beforeAll(async () => {
    await store.init();
  });

  beforeEach(async () => {
    await harness().dangerouslyClearAll();
  });

  afterAll(async () => {
    await store.db.none(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`).catch(() => {});
    await store.close();
  });

  function stamp(input: HarnessTerminalAdmissionInput, ownerId: string) {
    return harness().compareAndSwapSignalDispatch({
      harnessName: HARNESS,
      sessionId: input.sessionId,
      resourceId: input.resourceId,
      threadId: input.threadId,
      signalId: input.signalId,
      admissionId: input.admissionId,
      admissionHash: input.admissionHash,
      operationKind: 'message',
      expected: { state: 'reserved' },
      next: {
        state: 'dispatching',
        attemptId: `terminal-dispatch-${ownerId}`,
        claimExpiresAt: Date.now() + 30_000,
        delivery: 'idle',
        runId: input.runId,
      },
      leaseOwner: { ownerId },
      updatedAt: Date.now(),
    });
  }

  async function dispatchState(input: HarnessTerminalAdmissionInput) {
    const evidence = await harness().loadMessageResultEvidence({
      harnessName: HARNESS,
      sessionId: input.sessionId,
      resourceId: input.resourceId,
      threadId: input.threadId,
      signalId: input.signalId,
    });
    return (evidence as AgentSignalResultEvidence).dispatch?.state ?? 'unstamped';
  }

  it('refuses an owner that does not hold the lease, or a closed session, and writes nothing', async () => {
    const session = await createNativeSession(harness(), 'foreign-lease', 'owner-a');
    const input = admissionFor(session, 'foreign-lease');
    await harness().writeMessageResultEvidence(pendingEvidence(input));

    await expect(stamp(input, 'owner-b')).rejects.toMatchObject({
      name: 'HarnessStorageLeaseConflictError',
      heldBy: 'owner-a',
    });
    expect(await dispatchState(input)).toBe('unstamped');
    await expect(stamp(input, 'owner-a')).resolves.toMatchObject({ applied: true });
    expect(await dispatchState(input)).toBe('dispatching');

    const closedSession = await createNativeSession(harness(), 'closed-lease', 'owner-c');
    const closedInput = admissionFor(closedSession, 'closed-lease');
    await harness().writeMessageResultEvidence(pendingEvidence(closedInput));
    await store.db.none(
      `UPDATE "${schemaName}"."${TABLE_HARNESS_SESSIONS}" SET closed_at = $3 WHERE harness_name = $1 AND id = $2`,
      [HARNESS, closedSession.id, Date.now()],
    );
    await expect(stamp(closedInput, 'owner-c')).rejects.toBeInstanceOf(HarnessStorageSessionClosedError);
    expect(await dispatchState(closedInput)).toBe('unstamped');
  });

  it('holds the lease in place until the stamp commits, so an adopter sees the claim', async () => {
    // A lease that lapses untaken still names its owner, so the stamp applies;
    // an adoption racing it waits on the session row until the stamp commits.
    const session = await createNativeSession(harness(), 'lease-wait', 'owner-wait', 50);
    const input = admissionFor(session, 'lease-wait');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await new Promise(resolve => setTimeout(resolve, 100));

    let releaseRow!: () => void;
    const rowReleased = new Promise<void>(resolve => (releaseRow = resolve));
    let rowLocked!: () => void;
    const locked = new Promise<void>(resolve => (rowLocked = resolve));
    let holderPid = 0;
    const holder = store.db.tx(async t => {
      await t.one(
        `SELECT id FROM "${schemaName}"."${TABLE_HARNESS_MESSAGE_RESULTS}"
          WHERE harness_name = $1 AND session_id = $2 AND signal_id = $3 FOR UPDATE`,
        [HARNESS, session.id, input.signalId],
      );
      holderPid = (await t.one<{ pid: number }>('SELECT pg_backend_pid() AS pid')).pid;
      rowLocked();
      await rowReleased;
    });
    await locked;

    const order: string[] = [];
    const stamped = stamp(input, 'owner-wait').then(result => {
      order.push('stamp');
      return result;
    });
    // The backend this test's own lock holder blocks, polled by PID so other
    // sessions on the database cannot satisfy the wait.
    const waitForBlockedBy = async (blockerPid: number): Promise<number> => {
      for (let attempt = 0; attempt < 300; attempt++) {
        const blocked = await store.db.oneOrNone<{ pid: number }>(
          `SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)) LIMIT 1`,
          [blockerPid],
        );
        if (blocked) return blocked.pid;
        await new Promise(resolve => setTimeout(resolve, 10));
      }
      throw new Error(`expected a backend blocked by ${blockerPid}`);
    };
    // The stamp holds the session row and waits on the evidence row.
    const stampPid = await waitForBlockedBy(holderPid);
    const adopted = harness()
      .acquireSessionLease({ sessionId: session.id, ownerId: 'adopter', ttlMs: 60_000 })
      .then(() => order.push('adopt'));
    // The adoption waits on the session row the stamp holds.
    await waitForBlockedBy(stampPid);
    releaseRow();
    await holder;

    await expect(stamped).resolves.toMatchObject({ applied: true });
    await adopted;
    expect(order).toEqual(['stamp', 'adopt']);
    expect(await dispatchState(input)).toBe('dispatching');
    // From here on the stale owner is refused.
    const next = admissionFor(session, 'lease-wait-next');
    await harness().writeMessageResultEvidence(pendingEvidence(next));
    await expect(stamp(next, 'owner-wait')).rejects.toBeInstanceOf(HarnessStorageLeaseConflictError);
  });

  it('lets exactly one of a racing stamp and recovery settlement win, without deadlock', async () => {
    const session = await createNativeSession(harness(), 'stamp-race', 'owner-race');
    for (let round = 0; round < 10; round++) {
      const input = admissionFor(session, `stamp-race-${round}`);
      await harness().writeMessageResultEvidence(pendingEvidence(input));
      const [stamped, settled] = await Promise.all([
        stamp(input, 'owner-race'),
        harness().compareAndSwapSignalTerminal({
          harnessName: HARNESS,
          sessionId: input.sessionId,
          resourceId: input.resourceId,
          threadId: input.threadId,
          signalId: input.signalId,
          admissionId: input.admissionId,
          admissionHash: input.admissionHash,
          operationKind: 'message',
          expected: { state: 'reserved' },
          leaseOwner: { ownerId: 'owner-race' },
          terminal: { status: 'failed', signalId: input.signalId, runId: input.runId, error: INTERRUPTED },
          updatedAt: Date.now(),
        }),
      ]);
      expect([stamped.applied, settled.applied].filter(Boolean)).toHaveLength(1);
      const evidence = await harness().loadMessageResultEvidence({
        harnessName: HARNESS,
        sessionId: input.sessionId,
        resourceId: input.resourceId,
        threadId: input.threadId,
        signalId: input.signalId,
      });
      expect(evidence).toMatchObject(
        stamped.applied ? { status: 'pending' } : { status: 'failed', error: INTERRUPTED },
      );
    }
  });
});

describe('HarnessPG revocation re-checks the admitting owner lease under the session lock', () => {
  const schemaName = `pf6886_owner_live_${randomUUID().replaceAll('-', '_')}`;
  const store = terminalStore('pg-harness-owner-live-store', schemaName);
  const harness = () => store.stores.harness!;
  const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

  beforeAll(async () => {
    await store.init();
  });

  beforeEach(async () => {
    await harness().dangerouslyClearAll();
  });

  afterAll(async () => {
    await store.db.none(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`).catch(() => {});
    await store.close();
  });

  async function tombstoneCount(grantKey: string): Promise<string> {
    const row = await store.db.one<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM "${schemaName}"."${TABLE_HARNESS_TERMINAL_TOMBSTONES}" WHERE grant_key = $1`,
      [grantKey],
    );
    return row.count;
  }

  // Polled by PID so other sessions on the database cannot satisfy the wait.
  async function waitForBlockedBy(blockerPid: number): Promise<number> {
    for (let attempt = 0; attempt < 300; attempt++) {
      const blocked = await store.db.oneOrNone<{ pid: number }>(
        `SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)) LIMIT 1`,
        [blockerPid],
      );
      if (blocked) return blocked.pid;
      await sleep(10);
    }
    throw new Error(`expected a backend blocked by ${blockerPid}`);
  }

  // Holds row locks in a separate transaction until `release()`.
  function holdRowLock(sql: string, args: unknown[]) {
    let release!: () => void;
    const released = new Promise<void>(resolve => (release = resolve));
    let ready!: (pid: number) => void;
    const pid = new Promise<number>(resolve => (ready = resolve));
    const done = store.db.tx(async t => {
      await t.none(sql, args);
      ready((await t.one<{ pid: number }>('SELECT pg_backend_pid() AS pid')).pid);
      await released;
      // Abort, so a held INSERT leaves nothing behind.
      throw new Error('release');
    });
    return { pid, release: () => (release(), done.catch(() => {})) };
  }

  it('refuses with owner_live once a renewal committed before the revocation', async () => {
    const session = await createNativeSession(harness(), 'renew-first', 'owner-a', 200);
    const input = admissionFor(session, 'renew-first');
    await sleep(300);
    // Recovery's plain read saw the lease lapse ...
    const seen = await harness().loadSession({ harnessName: HARNESS, sessionId: session.id });
    expect(seen!.leaseExpiresAt! <= Date.now()).toBe(true);
    // ... and the owner re-acquires and renews before recovery revokes.
    await harness().acquireSessionLease({ sessionId: session.id, ownerId: 'owner-a', ttlMs: 60_000 });
    const renewed = await harness().renewSessionLeaseSubtree({
      rootSessionId: session.id,
      ownerId: 'owner-a',
      ttlMs: 60_000,
    });

    await expect(
      harness().revokeTerminalGrant({ ...revocation(input), requireOwnerLeaseLapsed: { ownerId: 'owner-a' } }),
    ).resolves.toEqual({
      status: 'owner_live',
      grant: input.executionGrant,
      tombstoneId: expect.any(String),
      leaseExpiresAt: renewed.expiresAt,
    });
    expect(await tombstoneCount(input.executionGrant.key)).toBe('0');
  });

  it('tombstones when it holds the session row first and the lease really lapsed; the renewal then fails', async () => {
    const session = await createNativeSession(harness(), 'revoke-first', 'owner-b', 200);
    const input = admissionFor(session, 'revoke-first');
    await sleep(300);

    // Stall the revocation after it locked the session row: its tombstone
    // INSERT waits on an uncommitted row with the same id.
    const tombstoneId = harnessTerminalGrantTombstoneId(input);
    const blocker = holdRowLock(
      `INSERT INTO "${schemaName}"."${TABLE_HARNESS_TERMINAL_TOMBSTONES}"
         (id, harness_name, grant_key, grant_generation, session_id, admission_id, reason_json, created_at)
       VALUES ($1, $2, $3, $4, $5, $6, '{}', 0)`,
      [tombstoneId, HARNESS, input.executionGrant.key, input.executionGrant.generation, session.id, input.admissionId],
    );
    const blockerPid = await blocker.pid;
    const revoked = harness().revokeTerminalGrant({
      ...revocation(input),
      requireOwnerLeaseLapsed: { ownerId: 'owner-b' },
    });
    const revokePid = await waitForBlockedBy(blockerPid);
    const renewal = harness()
      .renewSessionLeaseSubtree({ rootSessionId: session.id, ownerId: 'owner-b', ttlMs: 60_000 })
      .then(
        () => 'renewed',
        error => error,
      );
    // The renewal waits on the session row the revocation holds.
    await waitForBlockedBy(revokePid);
    await blocker.release();

    await expect(revoked).resolves.toMatchObject({ status: 'revoked', tombstoneId });
    expect(await renewal).toBeInstanceOf(HarnessStorageLeaseConflictError);
    expect(await tombstoneCount(input.executionGrant.key)).toBe('1');
  });

  it.each(['renewSessionLeaseSubtree', 'renewSessionLease'] as const)(
    'fails a %s that waited for a connection across expiry once the revocation fenced the lapsed lease',
    async method => {
      // The renewal starts before expiry but cannot reach the session row: the
      // renewing store's only pooled connection is held.
      const renewer = terminalStore(`pg-harness-owner-live-${method}`, schemaName, { max: 1 });
      await renewer.init();
      let held: { release: () => void } | undefined = await renewer.pool.connect();
      try {
        const session = await createNativeSession(harness(), `queued-${method}`, 'owner-d', 1_000);
        const input = admissionFor(session, `queued-${method}`);
        expect(Date.now()).toBeLessThan(session.leaseExpiresAt!);
        const renewal = (
          method === 'renewSessionLeaseSubtree'
            ? renewer.stores.harness!.renewSessionLeaseSubtree({
                rootSessionId: session.id,
                ownerId: 'owner-d',
                ttlMs: 60_000,
              })
            : renewer.stores.harness!.renewSessionLease({ sessionId: session.id, ownerId: 'owner-d', ttlMs: 60_000 })
        ).then(
          () => 'renewed',
          error => error,
        );

        await sleep(Math.max(0, session.leaseExpiresAt! - Date.now()) + 50);
        await expect(
          harness().revokeTerminalGrant({
            ...revocation(input),
            revokedAt: Date.now(),
            requireOwnerLeaseLapsed: { ownerId: 'owner-d' },
          }),
        ).resolves.toMatchObject({ status: 'revoked' });
        held.release();
        held = undefined;

        // The lease the revocation saw lapse stays lapsed.
        expect(await renewal).toBeInstanceOf(HarnessStorageLeaseConflictError);
        const after = await harness().loadSession({ harnessName: HARNESS, sessionId: session.id });
        expect(after!.leaseExpiresAt).toBe(session.leaseExpiresAt);
        expect(await tombstoneCount(input.executionGrant.key)).toBe('1');
      } finally {
        held?.release();
        await renewer.close();
      }
    },
  );

  it('leaves out a lapsed child that a revocation fenced while the subtree renewal paused before it', async () => {
    // Root and child-b lapse together; child-a stays live and is locked first
    // (descendants lock by id), so the renewal pauses after validating the root.
    const root = await createNativeSession(harness(), 'subtree-root', 'owner-e', 1_000);
    const childOf = async (id: string, ttlMs: number) => {
      const record = createSampleSessionRecord({
        id,
        harnessName: HARNESS,
        resourceId: root.resourceId,
        threadId: `thread-${id}`,
        parentSessionId: root.id,
      });
      await harness().createOrLoadActiveSession(record, { initialLease: { ownerId: 'owner-e', ttlMs } });
      return (await harness().loadSession({ harnessName: HARNESS, sessionId: id }))!;
    };
    const childA = await childOf('subtree-child-a', 60_000);
    const childB = await childOf('subtree-child-b', 1_000);
    const input = admissionFor(childB, 'subtree-child-b');

    const blocker = holdRowLock(
      `SELECT id FROM "${schemaName}"."${TABLE_HARNESS_SESSIONS}" WHERE harness_name = $1 AND id = $2 FOR UPDATE`,
      [HARNESS, childA.id],
    );
    const blockerPid = await blocker.pid;
    expect(Date.now()).toBeLessThan(root.leaseExpiresAt!);
    const renewal = harness()
      .renewSessionLeaseSubtree({ rootSessionId: root.id, ownerId: 'owner-e', ttlMs: 60_000 })
      .then(
        () => 'renewed',
        error => error,
      );
    await waitForBlockedBy(blockerPid);

    await sleep(Math.max(0, childB.leaseExpiresAt! - Date.now()) + 50);
    await expect(
      harness().revokeTerminalGrant({
        ...revocation(input),
        revokedAt: Date.now(),
        requireOwnerLeaseLapsed: { ownerId: 'owner-e' },
      }),
    ).resolves.toMatchObject({ status: 'revoked' });
    await blocker.release();

    // The root and the live sibling renew; the fenced child stays lapsed.
    expect(await renewal).toBe('renewed');
    const after = await harness().loadSession({ harnessName: HARNESS, sessionId: childB.id });
    expect(after!.leaseExpiresAt).toBe(childB.leaseExpiresAt);
    expect(await tombstoneCount(input.executionGrant.key)).toBe('1');
    const again = await harness().renewSessionLeaseSubtree({
      rootSessionId: root.id,
      ownerId: 'owner-e',
      ttlMs: 60_000,
    });
    expect(again.renewedDescendantCount).toBe(1);
    expect(again.fencedDescendantIds).toEqual([childB.id]);
    expect((await harness().loadSession({ harnessName: HARNESS, sessionId: childB.id }))!.leaseExpiresAt).toBe(
      childB.leaseExpiresAt,
    );
  });

  async function rootWithLapsedChild(target: HarnessStorage, tag: string, ownerId: string) {
    const root = await createNativeSession(target, `${tag}-root`, ownerId, 60_000);
    const child = createSampleSessionRecord({
      id: `${tag}-child`,
      harnessName: HARNESS,
      resourceId: root.resourceId,
      threadId: `thread-${tag}-child`,
      parentSessionId: root.id,
    });
    await target.createOrLoadActiveSession(child, { initialLease: { ownerId, ttlMs: 200 } });
    await sleep(300);
    return { root, child: (await target.loadSession({ harnessName: HARNESS, sessionId: child.id }))! };
  }

  it('fails a subtree renewal whose fenced child changed owner while the renewal paused', async () => {
    const root = await createNativeSession(harness(), 'owner-move-root', 'owner-i', 60_000);
    const childOf = async (id: string, ttlMs: number) => {
      const record = createSampleSessionRecord({
        id,
        harnessName: HARNESS,
        resourceId: root.resourceId,
        threadId: `thread-${id}`,
        parentSessionId: root.id,
      });
      await harness().createOrLoadActiveSession(record, { initialLease: { ownerId: 'owner-i', ttlMs } });
      return (await harness().loadSession({ harnessName: HARNESS, sessionId: id }))!;
    };
    const childA = await childOf('owner-move-child-a', 60_000);
    const childB = await childOf('owner-move-child-b', 300);

    // The renewal walks the subtree (child-b still owner-i's) and pauses on child-a.
    const blocker = holdRowLock(
      `SELECT id FROM "${schemaName}"."${TABLE_HARNESS_SESSIONS}" WHERE harness_name = $1 AND id = $2 FOR UPDATE`,
      [HARNESS, childA.id],
    );
    const blockerPid = await blocker.pid;
    const renewal = harness()
      .renewSessionLeaseSubtree({ rootSessionId: root.id, ownerId: 'owner-i', ttlMs: 60_000 })
      .then(
        () => 'renewed',
        error => error,
      );
    await waitForBlockedBy(blockerPid);

    // Meanwhile another owner takes the lapsed child-b, lapses, and is fenced.
    await sleep(Math.max(0, childB.leaseExpiresAt! - Date.now()) + 50);
    await harness().acquireSessionLease({ sessionId: childB.id, ownerId: 'owner-x', ttlMs: 200 });
    await sleep(300);
    await expect(
      harness().revokeTerminalGrant({
        ...revocation(admissionFor(childB, 'owner-move-child-b')),
        revokedAt: Date.now(),
        requireOwnerLeaseLapsed: { ownerId: 'owner-x' },
      }),
    ).resolves.toMatchObject({ status: 'revoked' });
    await blocker.release();

    // A foreign-owned descendant still fails the whole pass.
    expect(await renewal).toBeInstanceOf(HarnessStorageLeaseConflictError);
  });

  it('probes the tombstone table the fence query resolves through search_path', async () => {
    const database = `pf6886_sp_${randomUUID().replaceAll('-', '_')}`;
    await store.db.none(`CREATE DATABASE "${database}"`);
    const config = TEST_CONFIG as { host: string; port: number; user: string; password: string };
    const tenant = terminalStore('pg-harness-owner-live-tenant', 'tenant', { database });
    const pool = new Pool({
      host: config.host,
      port: config.port,
      user: config.user,
      password: config.password,
      database,
      options: '-c search_path=tenant,public',
    });
    // Default schema: queries stay unqualified and resolve to tenant's tables.
    const onPath = new PostgresStore({
      id: 'pg-harness-owner-live-search-path',
      pool,
      enabledDomains: ['harness'],
      disableInit: true,
    });
    try {
      await tenant.init();
      await onPath.init();
      const { root, child } = await rootWithLapsedChild(tenant.stores.harness!, 'search-path', 'owner-j');
      await expect(
        tenant.stores.harness!.revokeTerminalGrant({
          ...revocation(admissionFor(child, 'search-path-child')),
          requireOwnerLeaseLapsed: { ownerId: 'owner-j' },
        }),
      ).resolves.toMatchObject({ status: 'revoked' });

      const renewed = await onPath.stores.harness!.renewSessionLeaseSubtree({
        rootSessionId: root.id,
        ownerId: 'owner-j',
        ttlMs: 60_000,
      });
      expect(renewed).toMatchObject({ renewedDescendantCount: 0, fencedDescendantIds: [child.id] });
      expect(
        (await tenant.stores.harness!.loadSession({ harnessName: HARNESS, sessionId: child.id }))!.leaseExpiresAt,
      ).toBe(child.leaseExpiresAt);
    } finally {
      await onPath.close().catch(() => {});
      await pool.end().catch(() => {});
      await tenant.close().catch(() => {});
      await store.db.none(`DROP DATABASE IF EXISTS "${database}" WITH (FORCE)`).catch(() => {});
    }
  });

  it('leaves the whole subtree below a fenced child out of the renewal', async () => {
    const { root, child } = await rootWithLapsedChild(harness(), 'fenced-subtree', 'owner-k');
    const grandchild = createSampleSessionRecord({
      id: 'fenced-subtree-grandchild',
      harnessName: HARNESS,
      resourceId: root.resourceId,
      threadId: 'thread-fenced-subtree-grandchild',
      parentSessionId: child.id,
    });
    await harness().createOrLoadActiveSession(grandchild, { initialLease: { ownerId: 'owner-k', ttlMs: 60_000 } });
    const grandchildExpiry = (await harness().loadSession({ harnessName: HARNESS, sessionId: grandchild.id }))!
      .leaseExpiresAt;
    await expect(
      harness().revokeTerminalGrant({
        ...revocation(admissionFor(child, 'fenced-subtree-child')),
        requireOwnerLeaseLapsed: { ownerId: 'owner-k' },
      }),
    ).resolves.toMatchObject({ status: 'revoked' });

    for (let pass = 0; pass < 2; pass++) {
      const renewed = await harness().renewSessionLeaseSubtree({
        rootSessionId: root.id,
        ownerId: 'owner-k',
        ttlMs: 60_000,
      });
      expect(renewed).toMatchObject({ renewedDescendantCount: 0, fencedDescendantIds: [child.id, grandchild.id] });
      expect((await harness().loadSession({ harnessName: HARNESS, sessionId: grandchild.id }))!.leaseExpiresAt).toBe(
        grandchildExpiry,
      );
    }
  });

  it('does not let a handoff-disabled instance re-adopt a child an enabled instance fenced', async () => {
    const disabled = terminalStore('pg-harness-owner-live-disabled', schemaName, {
      terminalHandoff: { enabled: false },
    });
    await disabled.init();
    try {
      const { root, child } = await rootWithLapsedChild(harness(), 'disabled', 'owner-g');
      const input = admissionFor(child, 'disabled-child');
      await expect(
        harness().revokeTerminalGrant({ ...revocation(input), requireOwnerLeaseLapsed: { ownerId: 'owner-g' } }),
      ).resolves.toMatchObject({ status: 'revoked' });

      const renewed = await disabled.stores.harness!.renewSessionLeaseSubtree({
        rootSessionId: root.id,
        ownerId: 'owner-g',
        ttlMs: 60_000,
      });
      expect(renewed.renewedDescendantCount).toBe(0);
      expect(renewed.fencedDescendantIds).toEqual([child.id]);
      expect((await harness().loadSession({ harnessName: HARNESS, sessionId: child.id }))!.leaseExpiresAt).toBe(
        child.leaseExpiresAt,
      );
    } finally {
      await disabled.close();
    }
  });

  it('re-adopts a lapsed child on a fresh single-connection store without deadlocking on lazy setup', async () => {
    const freshSchema = `pf6886_fresh_${randomUUID().replaceAll('-', '_')}`;
    const fresh = terminalStore('pg-harness-owner-live-fresh', freshSchema, { max: 1 });
    await fresh.init();
    try {
      const { root, child } = await rootWithLapsedChild(fresh.stores.harness!, 'fresh', 'owner-h');
      const renewal = fresh.stores.harness!.renewSessionLeaseSubtree({
        rootSessionId: root.id,
        ownerId: 'owner-h',
        ttlMs: 60_000,
      });
      const outcome = await Promise.race([renewal, sleep(5_000).then(() => 'timed out' as const)]);
      expect(outcome).toMatchObject({ renewedDescendantCount: 1 });
      expect(
        (await fresh.stores.harness!.loadSession({ harnessName: HARNESS, sessionId: child.id }))!.leaseExpiresAt,
      ).toBeGreaterThan(Date.now());
    } finally {
      // Bounded: on a hung renewal the store cannot close and its locks hold.
      await Promise.race([fresh.close(), sleep(1_000)]);
      await Promise.race([
        store.db.none(`DROP SCHEMA IF EXISTS "${freshSchema}" CASCADE`).catch(() => {}),
        sleep(1_000),
      ]);
    }
  });

  it.each(['renewSessionLeaseSubtree', 'renewSessionLease'] as const)(
    'lets %s proceed past a FOR KEY SHARE holder on the session row',
    async method => {
      const session = await createNativeSession(harness(), `key-share-${method}`, 'owner-f', 60_000);
      const blocker = holdRowLock(
        `SELECT id FROM "${schemaName}"."${TABLE_HARNESS_SESSIONS}" WHERE harness_name = $1 AND id = $2 FOR KEY SHARE`,
        [HARNESS, session.id],
      );
      await blocker.pid;
      try {
        const renewal =
          method === 'renewSessionLeaseSubtree'
            ? harness().renewSessionLeaseSubtree({ rootSessionId: session.id, ownerId: 'owner-f', ttlMs: 90_000 })
            : harness().renewSessionLease({ sessionId: session.id, ownerId: 'owner-f', ttlMs: 90_000 });
        const outcome = await Promise.race([renewal.then(() => 'renewed'), sleep(2_000).then(() => 'blocked')]);
        expect(outcome).toBe('renewed');
        await renewal;
      } finally {
        await blocker.release();
      }
    },
  );

  it('refuses with owner_live when a renewal begun before expiry commits while the revocation waits', async () => {
    // The race: the renewal checks the lease before expiry and stalls, recovery
    // reads the old expiry after it passed, and the renewal commits before the
    // revocation reaches the session row.
    const session = await createNativeSession(harness(), 'renew-stalled', 'owner-c', 1_000);
    const child = createSampleSessionRecord({
      id: 'renew-stalled-child',
      harnessName: HARNESS,
      resourceId: session.resourceId,
      threadId: 'thread-renew-stalled-child',
      parentSessionId: session.id,
    });
    await harness().createOrLoadActiveSession(child, { initialLease: { ownerId: 'owner-c', ttlMs: 60_000 } });
    const input = admissionFor(session, 'renew-stalled');

    // The renewal locks the root FOR UPDATE, passes its expiry check and stalls
    // on the child row this transaction holds.
    const blocker = holdRowLock(
      `SELECT id FROM "${schemaName}"."${TABLE_HARNESS_SESSIONS}" WHERE harness_name = $1 AND id = $2 FOR UPDATE`,
      [HARNESS, child.id],
    );
    const blockerPid = await blocker.pid;
    const renewal = harness().renewSessionLeaseSubtree({
      rootSessionId: session.id,
      ownerId: 'owner-c',
      ttlMs: 60_000,
    });
    const renewalPid = await waitForBlockedBy(blockerPid);

    await sleep(Math.max(0, session.leaseExpiresAt! - Date.now()) + 50);
    const seen = await harness().loadSession({ harnessName: HARNESS, sessionId: session.id });
    expect(seen!.leaseExpiresAt).toBe(session.leaseExpiresAt);
    expect(seen!.leaseExpiresAt! <= Date.now()).toBe(true);

    const revoked = harness().revokeTerminalGrant({
      ...revocation(input),
      revokedAt: Date.now(),
      requireOwnerLeaseLapsed: { ownerId: 'owner-c' },
    });
    // The revocation waits on the root row the renewal holds.
    await waitForBlockedBy(renewalPid);
    await blocker.release();

    const renewed = await renewal;
    await expect(revoked).resolves.toMatchObject({ status: 'owner_live', leaseExpiresAt: renewed.expiresAt });
    expect(await tombstoneCount(input.executionGrant.key)).toBe('0');
  });
});
