import { randomUUID } from 'node:crypto';

import { createSampleSessionRecord } from '@internal/storage-test-utils';
import {
  HARNESS_TERMINAL_ERROR_MESSAGE_NOT_RETAINED,
  HarnessStorageSessionNotFoundError,
  HarnessTerminalHandoffClaimConflictError,
  HarnessTerminalHandoffFencedError,
  HarnessTerminalHandoffIdentityConflictError,
  HarnessTerminalHandoffUnsupportedError,
  HarnessTerminalHandoffValidationError,
  TABLE_HARNESS_SESSION_PROJECTION_FENCES,
  TABLE_HARNESS_SESSIONS,
  TABLE_HARNESS_SESSION_PROJECTION_INTENTS,
  TABLE_HARNESS_SESSION_PROJECTION_PRESSURE,
  TABLE_HARNESS_TERMINAL_ADMISSIONS,
  TABLE_HARNESS_TERMINAL_INTENTS,
  TABLE_HARNESS_TERMINAL_TOMBSTONES,
  canonicalHarnessTerminalResult,
  harnessTerminalAdmissionId,
  harnessTerminalIntentId,
} from '@mastra/core/storage';
import type {
  AgentSignalResultEvidence,
  HarnessStorage,
  HarnessTerminalAdmissionInput,
  HarnessTerminalClaimIdentity,
  HarnessTerminalIntent,
  SessionRecord,
} from '@mastra/core/storage';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import { PostgresStore } from '../../index';
import { TEST_CONFIG } from '../../test-utils';

vi.setConfig({ testTimeout: 60_000, hookTimeout: 60_000 });

const HARNESS = 'default';

function terminalStore(
  id: string,
  schemaName: string,
  terminalHandoff?: Record<string, unknown>,
  sessionRecordProjection: Record<string, unknown> = { enabled: true },
) {
  return new PostgresStore({
    ...TEST_CONFIG,
    id,
    schemaName,
    enabledDomains: ['harness'],
    sessionRecordProjection,
    terminalHandoff: { enabled: true, ...terminalHandoff },
  });
}

async function createNativeSession(
  harness: HarnessStorage,
  id: string,
  overrides: Partial<SessionRecord> = {},
): Promise<SessionRecord> {
  const record = createSampleSessionRecord({
    id,
    harnessName: HARNESS,
    resourceId: `resource-${id}`,
    threadId: `thread-${id}`,
    ...overrides,
  });
  const result = await harness.createOrLoadActiveSession(record, {
    initialLease: { ownerId: `owner-${id}`, ttlMs: 60_000 },
  });
  if (!result.created) throw new Error(`expected a fresh session for ${id}`);
  const loaded = await harness.loadSession({ harnessName: HARNESS, sessionId: id });
  if (!loaded?.sessionIncarnation) {
    throw new Error('expected a storage-assigned session incarnation on the native path');
  }
  return loaded;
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
    seed: { admissionId: `admission-${tag}`, mode: 'build' },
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

function commitInput(input: HarnessTerminalAdmissionInput, tag: string) {
  return {
    admission: input,
    resultEvidence: {
      ...pendingEvidence(input),
      status: 'completed' as const,
      runId: input.runId,
      result: { text: `provider output ${tag}` },
      updatedAt: Date.now(),
    },
    terminalResult: { status: 'completed' as const, runId: input.runId, completedAt: Date.now() },
    projection: {
      projectionKind: 'chat.summary',
      projectionId: `summary-${tag}`,
      payload: { text: `done ${tag}` },
    },
  };
}

function claimIdentityOf(intent: HarnessTerminalIntent, consumerId: string): HarnessTerminalClaimIdentity {
  return {
    harnessName: intent.harnessName,
    intentId: intent.id,
    sessionId: intent.sessionId,
    sessionIncarnation: intent.sessionIncarnation,
    revision: intent.revision,
    payloadHash: intent.projection.payloadHash,
    claimId: intent.claimId!,
    consumerId,
  };
}

async function claimFirst(
  harness: HarnessStorage,
  consumerId: string,
  now: number,
  leaseMs = 60_000,
): Promise<HarnessTerminalIntent> {
  const claimed = await harness.claimTerminalIntents({ harnessName: HARNESS, consumerId, limit: 1, now, leaseMs });
  if (claimed.intents.length !== 1)
    throw new Error(`expected exactly one claimable intent, got ${claimed.intents.length}`);
  return claimed.intents[0]!;
}

describe('HarnessPG native terminal handoff', () => {
  const schemaName = `pf4276_terminal_${randomUUID().replaceAll('-', '_')}`;
  const store = terminalStore('pg-harness-terminal-test-store', schemaName, { maxAttempts: 2 });

  const harness = () => store.stores.harness!;
  const rowCount = async (table: string) => {
    const row = await store.db.one<{ count: string }>(`SELECT COUNT(*)::text AS count FROM "${schemaName}"."${table}"`);
    return Number(row.count);
  };
  // A projection-disabled store never creates its outbox tables — report 0 for
  // a missing relation so the assertion covers both "no table" and "no rows".
  const optionalRowCount = async (table: string) => {
    const reg = await store.db.one<{ reg: string | null }>(`SELECT to_regclass($1)::text AS reg`, [
      `${schemaName}.${table}`,
    ]);
    return reg.reg === null ? 0 : rowCount(table);
  };

  beforeAll(async () => {
    await store.init();
  });

  beforeEach(async () => {
    await store.stores.harness!.dangerouslyClearAll();
  });

  afterAll(async () => {
    await store.db.none(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`).catch(() => {});
    await store.close();
  });

  it('threads the PostgresStore terminalHandoff option into the adapter bounds', async () => {
    const bounded = terminalStore('pg-harness-terminal-bounded-store', schemaName, {
      maxAttempts: 1,
      maxPendingIntents: 8,
      claimLeaseMs: 5_000,
    });
    await bounded.init();
    try {
      const bh = bounded.stores.harness!;
      expect(bh.supportsTerminalHandoff).toBe(true);
      const session = await createNativeSession(bh, 'bounded-session');
      const input = admissionFor(session, 'bounded');
      await bh.writeMessageResultEvidence(pendingEvidence(input));
      await bh.admitTerminalHandoff(input);
      const committed = await bh.commitTerminalHandoff(commitInput(input, 'bounded'));
      expect(committed.status).toBe('committed');

      const claimed = await claimFirst(bh, 'worker-a', Date.now());
      // maxAttempts: 1 must reach the adapter — a single failure dead-letters.
      const failed = await bh.failTerminalIntent({
        ...claimIdentityOf(claimed, 'worker-a'),
        error: { code: 'delivery_failed', message: 'sink unavailable' },
        now: Date.now(),
      });
      expect(failed.status).toBe('dead');
      await expect(bh.getTerminalQueuePressure({ harnessName: HARNESS })).resolves.toEqual({
        pendingIntents: 0,
        pendingBytes: 0,
      });
    } finally {
      await bounded.close();
    }
  });

  it('commits canonical evidence, the exact delivery intent, and the terminal winner atomically', async () => {
    const session = await createNativeSession(harness(), 'session-commit');
    const input = admissionFor(session, 'commit');
    await harness().writeMessageResultEvidence(pendingEvidence(input));

    const admitted = await harness().admitTerminalHandoff(input);
    expect(admitted.status).toBe('created');
    expect(admitted.admission.id).toBe(harnessTerminalAdmissionId(input));

    const args = commitInput(input, 'commit');
    const committed = await harness().commitTerminalHandoff(args);
    expect(committed.status).toBe('committed');
    expect(committed.intent?.id).toBe(harnessTerminalIntentId(harnessTerminalAdmissionId(input)));
    expect(committed.intent?.projection.payloadJson).toBe('{"text":"done commit"}');
    expect(committed.admission.status).toBe('committed');

    await expect(
      harness().loadMessageResultEvidence({
        harnessName: HARNESS,
        sessionId: session.id,
        resourceId: session.resourceId,
        threadId: session.threadId,
        signalId: input.signalId,
      }),
    ).resolves.toMatchObject({ status: 'completed', result: { text: 'provider output commit' } });

    const pressure = await harness().getTerminalQueuePressure({ harnessName: HARNESS });
    expect(pressure.pendingIntents).toBe(1);
    expect(pressure.pendingBytes).toBe(committed.intent!.projection.payloadBytes);

    // A lost commit acknowledgement retries the identical commit and must
    // not produce a second intent or double-counted pressure.
    const replay = await harness().commitTerminalHandoff(args);
    expect(replay.status).toBe('duplicate');
    expect(replay.intent?.id).toBe(committed.intent!.id);
    expect(await rowCount(TABLE_HARNESS_TERMINAL_INTENTS)).toBe(1);
    await expect(harness().getTerminalQueuePressure({ harnessName: HARNESS })).resolves.toEqual(pressure);

    // A raced committer whose finalizer bytes diverge from the sealed winner
    // is still the same operation — every durable identity field matched — so
    // the durable receipt replays instead of reporting an identity conflict.
    // (Cross-process finalizers are nondeterministic: terminalResult's
    // caller-side completedAt alone differs per committer.)
    const raced = await harness().commitTerminalHandoff({
      ...args,
      projection: { projectionKind: 'chat.summary', projectionId: 'summary-commit', payload: { text: 'other' } },
    });
    expect(raced.status).toBe('duplicate');
    expect(raced.intent?.id).toBe(committed.intent!.id);
    await expect(harness().getTerminalQueuePressure({ harnessName: HARNESS })).resolves.toEqual(pressure);

    // A replay that mutates a durable identity field under the same grant is
    // a conflict, not a race artifact — the sealed winner is never rewritten.
    await expect(
      harness().commitTerminalHandoff({
        ...args,
        resultEvidence: { ...args.resultEvidence, admissionHash: 'hash-other' },
      }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffIdentityConflictError);
  });

  it('serializes concurrent duplicate admits to exactly one winner', async () => {
    const session = await createNativeSession(harness(), 'session-admit-race');
    const input = admissionFor(session, 'admit-race');
    await harness().writeMessageResultEvidence(pendingEvidence(input));

    const outcomes = await Promise.allSettled([
      harness().admitTerminalHandoff(input),
      harness().admitTerminalHandoff({ ...input }),
    ]);
    const receipts = outcomes.map(o => (o.status === 'fulfilled' ? o.value.status : `rejected:${String(o.reason)}`));
    expect(receipts.sort()).toEqual(['created', 'duplicate']);
    expect(await rowCount(TABLE_HARNESS_TERMINAL_ADMISSIONS)).toBe(1);
  });

  it('rejects a replayed admit that mutates identity under the same grant', async () => {
    const session = await createNativeSession(harness(), 'session-identity');
    const input = admissionFor(session, 'identity');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);

    // Same grant + session -> same admission row id, different payload.
    await expect(
      harness().admitTerminalHandoff({ ...input, runId: 'run-other', signalId: 'signal-other' }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffIdentityConflictError);
    expect(await rowCount(TABLE_HARNESS_TERMINAL_ADMISSIONS)).toBe(1);
  });

  it('conflicts a second grant admitted to the same session run', async () => {
    const session = await createNativeSession(harness(), 'session-run-admit');
    const first = admissionFor(session, 'run-admit-a');
    // A different grant aiming at the same (session, incarnation, run) —
    // recovery resolves admissions by that tuple, so two rows would make the
    // LIMIT 1 probe nondeterministic.
    const second = { ...admissionFor(session, 'run-admit-b'), runId: first.runId };
    await harness().writeMessageResultEvidence(pendingEvidence(first));
    await harness().writeMessageResultEvidence(pendingEvidence(second));

    await expect(harness().admitTerminalHandoff(first)).resolves.toMatchObject({ status: 'created' });
    await expect(harness().admitTerminalHandoff(second)).resolves.toMatchObject({
      status: 'conflict',
      admission: expect.objectContaining({ admissionId: first.admissionId, runId: first.runId }),
    });
    expect(await rowCount(TABLE_HARNESS_TERMINAL_ADMISSIONS)).toBe(1);

    // The run still resolves deterministically to the first admission.
    await expect(
      harness().loadTerminalAdmissionByRun({
        harnessName: HARNESS,
        sessionId: session.id,
        sessionIncarnation: session.sessionIncarnation!,
        runId: first.runId,
      }),
    ).resolves.toMatchObject({ admissionId: first.admissionId });
  });

  it('rejects a terminal result bound to a different run before writing any rows', async () => {
    const session = await createNativeSession(harness(), 'session-run-result');
    const input = admissionFor(session, 'run-result');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);

    // The intent's top-level runId comes from the admission; a result naming
    // another run would persist two disagreeing run identities.
    await expect(
      harness().commitTerminalHandoff({
        ...commitInput(input, 'run-result'),
        terminalResult: { status: 'completed', runId: 'run-other', completedAt: Date.now() },
      }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffValidationError);
    expect(await rowCount(TABLE_HARNESS_TERMINAL_INTENTS)).toBe(0);

    // The admission is untouched — a correctly bound retry still commits.
    await expect(
      harness().loadPendingTerminalAdmission({
        harnessName: HARNESS,
        sessionId: session.id,
        sessionIncarnation: session.sessionIncarnation!,
        runId: input.runId,
      }),
    ).resolves.toMatchObject({ status: 'pending' });
    await expect(harness().commitTerminalHandoff(commitInput(input, 'run-result'))).resolves.toMatchObject({
      status: 'committed',
    });
  });

  it('keeps an absent-row cancellation tombstone that fences late admission and commit', async () => {
    const session = await createNativeSession(harness(), 'session-tombstone');
    const input = admissionFor(session, 'tombstone');

    const cancelled = await harness().cancelTerminalHandoff({
      harnessName: HARNESS,
      sessionId: session.id,
      sessionIncarnation: session.sessionIncarnation!,
      admissionId: input.admissionId,
      admissionHash: input.admissionHash,
      executionGrant: input.executionGrant,
      reason: { code: 'cancelled', message: 'user cancelled' },
      cancelledAt: Date.now(),
    });
    expect(cancelled.status).toBe('cancelled');
    expect(await rowCount(TABLE_HARNESS_TERMINAL_TOMBSTONES)).toBe(1);

    // Late admission cannot revive the cancelled grant.
    await expect(harness().admitTerminalHandoff(input)).resolves.toMatchObject({ status: 'cancelled' });
    expect(await rowCount(TABLE_HARNESS_TERMINAL_ADMISSIONS)).toBe(0);

    // A commit replay for the tombstoned grant also fails closed.
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await expect(harness().commitTerminalHandoff(commitInput(input, 'tombstone'))).rejects.toBeInstanceOf(
      HarnessTerminalHandoffFencedError,
    );
    expect(await rowCount(TABLE_HARNESS_TERMINAL_INTENTS)).toBe(0);
  });

  it('lets a pending cancel win and keeps the commit fenced afterwards', async () => {
    const session = await createNativeSession(harness(), 'session-cancel-pending');
    const input = admissionFor(session, 'cancel-pending');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);

    const cancelled = await harness().cancelTerminalHandoff({
      harnessName: HARNESS,
      sessionId: session.id,
      sessionIncarnation: session.sessionIncarnation!,
      admissionId: input.admissionId,
      admissionHash: input.admissionHash,
      executionGrant: input.executionGrant,
      reason: { code: 'cancelled', message: 'user cancelled' },
    });
    expect(cancelled.status).toBe('cancelled');
    expect(cancelled.admission?.status).toBe('cancelled');

    const committed = await harness().commitTerminalHandoff(commitInput(input, 'cancel-pending'));
    expect(committed.status).toBe('cancelled');
    expect(await rowCount(TABLE_HARNESS_TERMINAL_INTENTS)).toBe(0);
    await expect(
      harness().loadMessageResultEvidence({
        harnessName: HARNESS,
        sessionId: session.id,
        resourceId: session.resourceId,
        threadId: session.threadId,
        signalId: input.signalId,
      }),
    ).resolves.toMatchObject({ status: 'pending' });
  });

  it('lets a committed winner survive a late cancel', async () => {
    const session = await createNativeSession(harness(), 'session-cancel-late');
    const input = admissionFor(session, 'cancel-late');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);
    await harness().commitTerminalHandoff(commitInput(input, 'cancel-late'));

    const cancelled = await harness().cancelTerminalHandoff({
      harnessName: HARNESS,
      sessionId: session.id,
      sessionIncarnation: session.sessionIncarnation!,
      admissionId: input.admissionId,
      admissionHash: input.admissionHash,
      executionGrant: input.executionGrant,
      reason: { code: 'cancelled', message: 'too late' },
    });
    expect(cancelled.status).toBe('committed');
    expect(cancelled.admission?.status).toBe('committed');
    expect(await rowCount(TABLE_HARNESS_TERMINAL_INTENTS)).toBe(1);
  });

  it('reports a fenced admission truthfully when its cancel still tombstones', async () => {
    const session = await createNativeSession(harness(), 'session-cancel-fenced');
    const input = admissionFor(session, 'cancel-fenced');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);

    // Deleting the session fences the stored row before the cancel lands.
    await harness().deleteSession({
      harnessName: HARNESS,
      sessionId: session.id,
      ifVersion: session.version,
      expectedResourceId: session.resourceId,
      expectedThreadId: session.threadId,
      expectedCreatedAt: session.createdAt,
    });

    const cancelled = await harness().cancelTerminalHandoff({
      harnessName: HARNESS,
      sessionId: session.id,
      sessionIncarnation: session.sessionIncarnation!,
      admissionId: input.admissionId,
      admissionHash: input.admissionHash,
      executionGrant: input.executionGrant,
      reason: { code: 'cancelled', message: 'stale incarnation' },
    });
    // The receipt must report the stored row's status — the cancel wrote its
    // tombstone, but the fenced admission was never transitioned.
    expect(cancelled.status).toBe('fenced');
    expect(cancelled.admission?.status).toBe('fenced');
    expect(await rowCount(TABLE_HARNESS_TERMINAL_TOMBSTONES)).toBe(1);

    // A second cancel sees the prior tombstone and still reports fenced.
    const again = await harness().cancelTerminalHandoff({
      harnessName: HARNESS,
      sessionId: session.id,
      sessionIncarnation: session.sessionIncarnation!,
      admissionId: input.admissionId,
      admissionHash: input.admissionHash,
      executionGrant: input.executionGrant,
      reason: { code: 'cancelled', message: 'stale incarnation' },
    });
    expect(again.status).toBe('duplicate');
    expect(again.admission?.status).toBe('fenced');
  });

  it('resolves a concurrent commit-vs-cancel race to exactly one terminal outcome', async () => {
    const session = await createNativeSession(harness(), 'session-race');
    const input = admissionFor(session, 'race');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);

    const [commitOutcome, cancelOutcome] = await Promise.allSettled([
      harness().commitTerminalHandoff(commitInput(input, 'race')),
      harness().cancelTerminalHandoff({
        harnessName: HARNESS,
        sessionId: session.id,
        sessionIncarnation: session.sessionIncarnation!,
        admissionId: input.admissionId,
        admissionHash: input.admissionHash,
        executionGrant: input.executionGrant,
        reason: { code: 'cancelled', message: 'raced' },
      }),
    ]);
    expect(commitOutcome.status).toBe('fulfilled');
    expect(cancelOutcome.status).toBe('fulfilled');

    const commitStatus = commitOutcome.status === 'fulfilled' ? commitOutcome.value.status : 'threw';
    const cancelStatus = cancelOutcome.status === 'fulfilled' ? cancelOutcome.value.status : 'threw';
    const stored = await harness().loadTerminalAdmission({
      harnessName: HARNESS,
      sessionId: session.id,
      admissionId: input.admissionId,
      executionGrant: input.executionGrant,
    });
    const intents = await rowCount(TABLE_HARNESS_TERMINAL_INTENTS);
    const evidence = await harness().loadMessageResultEvidence({
      harnessName: HARNESS,
      sessionId: session.id,
      resourceId: session.resourceId,
      threadId: session.threadId,
      signalId: input.signalId,
    });

    if (commitStatus === 'committed') {
      // Commit won the grant lock first: cancel must observe the winner and
      // the result+intent pair must both be durable.
      expect(cancelStatus).toBe('committed');
      expect(stored?.status).toBe('committed');
      expect(intents).toBe(1);
      expect(evidence).toMatchObject({ status: 'completed' });
    } else {
      // Cancel won: the tombstone fences the commit and no half-state is
      // observable — no intent, pending evidence, cancelled admission.
      expect(commitStatus).toBe('cancelled');
      expect(cancelStatus).toBe('cancelled');
      expect(stored?.status).toBe('cancelled');
      expect(intents).toBe(0);
      expect(evidence).toMatchObject({ status: 'pending' });
      expect(await rowCount(TABLE_HARNESS_TERMINAL_TOMBSTONES)).toBe(1);
    }
  });

  it('rolls back cleanly when canonical evidence is missing, then recovers on retry', async () => {
    const session = await createNativeSession(harness(), 'session-rollback');
    const input = admissionFor(session, 'rollback');
    await harness().admitTerminalHandoff(input);

    // No pending evidence row was written: the commit must fail without
    // leaving an intent, pressure, or a mutated admission behind.
    await expect(harness().commitTerminalHandoff(commitInput(input, 'rollback'))).rejects.toBeInstanceOf(
      HarnessTerminalHandoffValidationError,
    );
    await expect(
      harness().loadTerminalAdmission({
        harnessName: HARNESS,
        sessionId: session.id,
        admissionId: input.admissionId,
        executionGrant: input.executionGrant,
      }),
    ).resolves.toMatchObject({ status: 'pending' });
    expect(await rowCount(TABLE_HARNESS_TERMINAL_INTENTS)).toBe(0);
    await expect(harness().getTerminalQueuePressure({ harnessName: HARNESS })).resolves.toEqual({
      pendingIntents: 0,
      pendingBytes: 0,
    });

    // The durable pending admission survives the failed commit and a legal
    // retry succeeds once the canonical evidence lands.
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    const retried = await harness().commitTerminalHandoff(commitInput(input, 'rollback'));
    expect(retried.status).toBe('committed');
  });

  it('fences a stale session incarnation after delete and recreate', async () => {
    const session = await createNativeSession(harness(), 'session-incarnation');
    const input = admissionFor(session, 'incarnation');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);

    await harness().deleteSession({
      harnessName: HARNESS,
      sessionId: session.id,
      ifVersion: session.version,
      expectedResourceId: session.resourceId,
      expectedThreadId: session.threadId,
      expectedCreatedAt: session.createdAt,
    });

    // Recreation mints a fresh incarnation through the native path.
    const recreated = await createNativeSession(harness(), 'session-incarnation');
    expect(recreated.sessionIncarnation).not.toBe(session.sessionIncarnation);

    // The deletion fenced the stale admission row.
    await expect(
      harness().loadTerminalAdmission({
        harnessName: HARNESS,
        sessionId: session.id,
        admissionId: input.admissionId,
        executionGrant: input.executionGrant,
      }),
    ).resolves.toMatchObject({ status: 'fenced' });

    await expect(harness().commitTerminalHandoff(commitInput(input, 'incarnation'))).rejects.toBeInstanceOf(
      HarnessTerminalHandoffFencedError,
    );
    await expect(harness().admitTerminalHandoff(input)).resolves.toMatchObject({ status: 'fenced' });

    // The new incarnation accepts fresh work.
    const fresh = admissionFor(recreated, 'incarnation-fresh');
    await harness().writeMessageResultEvidence(pendingEvidence(fresh));
    await expect(harness().admitTerminalHandoff(fresh)).resolves.toMatchObject({ status: 'created' });
  });

  it('fences a grant tombstone across scopes', async () => {
    const sessionA = await createNativeSession(harness(), 'session-scope-a');
    const sessionB = await createNativeSession(harness(), 'session-scope-b');
    const grant = { key: 'grant-shared', generation: 1 };
    const inputA = { ...admissionFor(sessionA, 'scope-a'), executionGrant: grant };

    await harness().cancelTerminalHandoff({
      harnessName: HARNESS,
      sessionId: sessionA.id,
      sessionIncarnation: sessionA.sessionIncarnation!,
      admissionId: inputA.admissionId,
      admissionHash: inputA.admissionHash,
      executionGrant: grant,
      reason: { code: 'cancelled', message: 'grant revoked' },
    });

    // The tombstone is grant-scoped: replaying the grant under a different
    // session/incarnation still observes the durable fence.
    const inputB = { ...admissionFor(sessionB, 'scope-b'), executionGrant: grant };
    await expect(harness().admitTerminalHandoff(inputB)).resolves.toMatchObject({ status: 'cancelled' });
    expect(await rowCount(TABLE_HARNESS_TERMINAL_ADMISSIONS)).toBe(0);
  });

  it('lets only the live claim holder ack; an expired claim cannot settle the winner', async () => {
    const session = await createNativeSession(harness(), 'session-claim');
    const input = admissionFor(session, 'claim');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);
    await harness().commitTerminalHandoff(commitInput(input, 'claim'));

    const t0 = Date.now();
    const first = await harness().claimTerminalIntents({
      harnessName: HARNESS,
      consumerId: 'worker-a',
      limit: 1,
      now: t0,
      leaseMs: 1_000,
    });
    expect(first.intents).toHaveLength(1);
    const expired = first.intents[0]!;

    // The lease lapses; a second consumer takes over the same intent.
    const second = await harness().claimTerminalIntents({
      harnessName: HARNESS,
      consumerId: 'worker-b',
      limit: 1,
      now: t0 + 2_000,
    });
    expect(second.intents).toHaveLength(1);
    const reclaimed = second.intents[0]!;
    expect(reclaimed.id).toBe(expired.id);
    expect(reclaimed.claimId).not.toBe(expired.claimId);

    // The stale claim cannot ack, fail, or renew — the late loser cannot
    // settle the winner's delivery.
    await expect(
      harness().ackTerminalIntent({ ...claimIdentityOf(expired, 'worker-a'), now: t0 + 2_500 }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffClaimConflictError);
    await expect(
      harness().renewTerminalIntent({ ...claimIdentityOf(expired, 'worker-a'), now: t0 + 2_500, leaseMs: 5_000 }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffClaimConflictError);
    await expect(
      harness().failTerminalIntent({
        ...claimIdentityOf(expired, 'worker-a'),
        error: { code: 'x', message: 'x' },
        now: t0 + 2_500,
      }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffClaimConflictError);

    // The live claim renews and acks, draining pressure exactly once.
    const renewed = await harness().renewTerminalIntent({
      ...claimIdentityOf(reclaimed, 'worker-b'),
      now: t0 + 2_100,
      leaseMs: 5_000,
    });
    expect(renewed.status).toBe('renewed');
    expect(renewed.intent.claimExpiresAt).toBe(t0 + 2_100 + 5_000);

    const acked = await harness().ackTerminalIntent({
      ...claimIdentityOf(reclaimed, 'worker-b'),
      now: t0 + 2_200,
    });
    expect(acked.status).toBe('acked');
    await expect(harness().getTerminalQueuePressure({ harnessName: HARNESS })).resolves.toEqual({
      pendingIntents: 0,
      pendingBytes: 0,
    });

    // A duplicate ack on the settled intent is a replay, not an error.
    const replay = await harness().ackTerminalIntent({
      ...claimIdentityOf(reclaimed, 'worker-b'),
      now: t0 + 2_300,
    });
    expect(replay.status).toBe('duplicate');
  });

  // PF-7631: a wake turn's intent (its own finalizer id) and a message turn's
  // intent in one session are claimed and acked independently. Neither kind's
  // unsettled intent holds the other kind's delivery.
  it('claims and acks two finalizer kinds in one session independently', async () => {
    const session = await createNativeSession(harness(), 'session-kinds');
    const message = admissionFor(session, 'kinds-message');
    const wake: HarnessTerminalAdmissionInput = {
      ...admissionFor(session, 'kinds-wake'),
      admissionId: 'harness-wake:notice-kinds',
      executionGrant: { key: 'harness-wake:notice-kinds', generation: 1 },
      finalizerId: 'doxa.chat-wake',
      seed: { origin: 'wake', wakeNoticeId: 'notice-kinds' },
    };
    const laterMessage = admissionFor(session, 'kinds-message-2');
    // Session order: message (rev 1), wake (rev 2), message (rev 3).
    for (const [input, tag] of [
      [message, 'kinds-message'],
      [wake, 'kinds-wake'],
      [laterMessage, 'kinds-message-2'],
    ] as const) {
      await harness().writeMessageResultEvidence(pendingEvidence(input));
      await harness().admitTerminalHandoff(input);
      await expect(harness().commitTerminalHandoff(commitInput(input, tag))).resolves.toMatchObject({
        status: 'committed',
      });
    }
    const now = Date.now();

    // The wake consumer gets the wake intent although the earlier message
    // intent is still pending.
    const wakeClaim = await harness().claimTerminalIntents({
      harnessName: HARNESS,
      consumerId: 'wake-worker',
      limit: 10,
      now,
      finalizerIds: ['doxa.chat-wake'],
    });
    expect(wakeClaim.intents.map(intent => intent.admissionId)).toEqual(['harness-wake:notice-kinds']);

    // The message consumer gets only message intents, in session order: the
    // first one now, and the later one is not held by the still-claimed wake.
    const first = await harness().claimTerminalIntents({
      harnessName: HARNESS,
      consumerId: 'message-worker',
      limit: 10,
      now,
      finalizerIds: ['doxa.chat'],
    });
    expect(first.intents.map(intent => intent.admissionId)).toEqual(['admission-kinds-message']);
    await expect(
      harness().ackTerminalIntent({ ...claimIdentityOf(first.intents[0]!, 'message-worker'), now: now + 1 }),
    ).resolves.toMatchObject({ status: 'acked' });
    const second = await harness().claimTerminalIntents({
      harnessName: HARNESS,
      consumerId: 'message-worker',
      limit: 10,
      now: now + 2,
      finalizerIds: ['doxa.chat'],
    });
    expect(second.intents.map(intent => intent.admissionId)).toEqual(['admission-kinds-message-2']);
    await expect(
      harness().ackTerminalIntent({ ...claimIdentityOf(second.intents[0]!, 'message-worker'), now: now + 3 }),
    ).resolves.toMatchObject({ status: 'acked' });

    // The wake intent is still held by its own claim and acks on its own.
    await expect(
      harness().ackTerminalIntent({ ...claimIdentityOf(wakeClaim.intents[0]!, 'wake-worker'), now: now + 4 }),
    ).resolves.toMatchObject({ status: 'acked' });
    await expect(harness().getTerminalQueuePressure({ harnessName: HARNESS })).resolves.toEqual({
      pendingIntents: 0,
      pendingBytes: 0,
    });
    await expect(
      harness().claimTerminalIntents({
        harnessName: HARNESS,
        consumerId: 'message-worker',
        limit: 1,
        now,
        finalizerIds: [],
      }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffValidationError);
  });

  it('binds claim settlement to the consumer that minted the claim', async () => {
    const session = await createNativeSession(harness(), 'session-consumer');
    const input = admissionFor(session, 'consumer');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);
    await harness().commitTerminalHandoff(commitInput(input, 'consumer'));

    const t0 = Date.now();
    const claimed = await claimFirst(harness(), 'worker-a', t0);
    expect(claimed.consumerId).toBe('worker-a');

    // The claim id is durable evidence a stale caller can replay — but the
    // lease belongs to the consumer that minted it, so the same claim id
    // under another consumer cannot renew, ack, or fail the intent.
    await expect(
      harness().ackTerminalIntent({ ...claimIdentityOf(claimed, 'worker-b'), now: t0 + 10 }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffClaimConflictError);
    await expect(
      harness().renewTerminalIntent({ ...claimIdentityOf(claimed, 'worker-b'), now: t0 + 10, leaseMs: 5_000 }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffClaimConflictError);
    await expect(
      harness().failTerminalIntent({
        ...claimIdentityOf(claimed, 'worker-b'),
        error: { code: 'x', message: 'x' },
        now: t0 + 10,
      }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffClaimConflictError);

    // The owning consumer still settles, and the claim clears its consumer.
    const acked = await harness().ackTerminalIntent({
      ...claimIdentityOf(claimed, 'worker-a'),
      now: t0 + 20,
    });
    expect(acked.status).toBe('acked');
    expect(acked.intent.consumerId).toBeUndefined();
  });

  it('requeues a failed claim with backoff and dead-letters at maxAttempts', async () => {
    const session = await createNativeSession(harness(), 'session-retry');
    const input = admissionFor(session, 'retry');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);
    await harness().commitTerminalHandoff(commitInput(input, 'retry'));

    const t0 = Date.now();
    const first = await claimFirst(harness(), 'worker-a', t0);

    const failed = await harness().failTerminalIntent({
      ...claimIdentityOf(first, 'worker-a'),
      error: { code: 'delivery_failed', message: 'sink unavailable' },
      now: t0 + 10,
    });
    expect(failed.status).toBe('failed');
    expect(failed.intent.nextAttemptAt).toBeGreaterThan(t0 + 10);

    // Not yet due: the retry is invisible until nextAttemptAt.
    await expect(
      harness().claimTerminalIntents({ harnessName: HARNESS, consumerId: 'worker-a', limit: 1, now: t0 + 11 }),
    ).resolves.toMatchObject({ intents: [] });

    const second = await claimFirst(harness(), 'worker-a', failed.intent.nextAttemptAt! + 1);
    expect(second.attempts).toBe(2);

    const dead = await harness().failTerminalIntent({
      ...claimIdentityOf(second, 'worker-a'),
      error: { code: 'delivery_failed', message: 'still down' },
      now: failed.intent.nextAttemptAt! + 2,
    });
    expect(dead.status).toBe('dead');
    await expect(harness().getTerminalQueuePressure({ harnessName: HARNESS })).resolves.toEqual({
      pendingIntents: 0,
      pendingBytes: 0,
    });

    // Dead intents never reappear on the claim path.
    await expect(
      harness().claimTerminalIntents({
        harnessName: HARNESS,
        consumerId: 'worker-a',
        limit: 1,
        now: failed.intent.nextAttemptAt! + 3_000,
      }),
    ).resolves.toMatchObject({ intents: [] });
  });

  it('counts pending admissions and undelivered intents per finalizer id@version for the drain', async () => {
    const session = await createNativeSession(harness(), 'session-drain-count');
    const v1 = { harnessName: HARNESS, finalizerId: 'doxa.chat', finalizerVersion: '1' };
    const v2 = { ...v1, finalizerVersion: '2' };
    const settled = admissionFor(session, 'drain-settled');
    const turns = [settled, admissionFor(session, 'drain-waiting'), { ...admissionFor(session, 'drain-next'), ...v2 }];
    for (const input of turns) {
      await harness().writeMessageResultEvidence(pendingEvidence(input));
      await harness().admitTerminalHandoff(input);
    }
    await expect(harness().countPendingTerminalAdmissions(v1)).resolves.toBe(2);
    await expect(harness().countPendingTerminalAdmissions(v2)).resolves.toBe(1);
    await expect(harness().countPendingTerminalAdmissions({ ...v1, harnessName: 'other' })).resolves.toBe(0);
    await expect(harness().countUndeliveredTerminalIntents(v1)).resolves.toBe(0);

    await harness().commitTerminalHandoff(commitInput(settled, 'drain-settled'));
    // The committed admission leaves the admission count; its intent is still
    // owed to a consumer while pending, claimed or retryably failed.
    await expect(harness().countPendingTerminalAdmissions(v1)).resolves.toBe(1);
    await expect(harness().countUndeliveredTerminalIntents(v1)).resolves.toBe(1);
    await expect(harness().countUndeliveredTerminalIntents(v2)).resolves.toBe(0);

    const t0 = Date.now();
    const first = await claimFirst(harness(), 'worker-a', t0);
    await expect(harness().countUndeliveredTerminalIntents(v1)).resolves.toBe(1);
    const failed = await harness().failTerminalIntent({
      ...claimIdentityOf(first, 'worker-a'),
      error: { code: 'delivery_failed', message: 'sink unavailable' },
      now: t0 + 10,
    });
    expect(failed.status).toBe('failed');
    await expect(harness().countUndeliveredTerminalIntents(v1)).resolves.toBe(1);
    const second = await claimFirst(harness(), 'worker-a', failed.intent.nextAttemptAt! + 1);
    const dead = await harness().failTerminalIntent({
      ...claimIdentityOf(second, 'worker-a'),
      error: { code: 'delivery_failed', message: 'still down' },
      now: failed.intent.nextAttemptAt! + 2,
    });
    // A dead intent is no longer deliverable; the operator handles it apart.
    expect(dead.status).toBe('dead');
    await expect(harness().countUndeliveredTerminalIntents(v1)).resolves.toBe(0);

    await expect(harness().countUndeliveredTerminalIntents({ ...v1, finalizerId: '' })).rejects.toBeInstanceOf(
      HarnessTerminalHandoffValidationError,
    );
  });

  it('drops staged output when a cancelled turn settles its pending row', async () => {
    const session = await createNativeSession(harness(), 'session-staged-cancel');
    const input = admissionFor(session, 'staged-cancel');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);
    await harness().stageTerminalCompletion({ identity: input, result: { text: 'cancelled reply' } });
    await harness().cancelTerminalHandoff({
      harnessName: HARNESS,
      sessionId: session.id,
      sessionIncarnation: session.sessionIncarnation!,
      admissionId: input.admissionId,
      admissionHash: input.admissionHash,
      executionGrant: input.executionGrant,
      reason: { code: 'harness.terminal_cancelled', message: 'cancelled' },
      cancelledAt: Date.now(),
    });
    const scope = {
      harnessName: HARNESS,
      sessionId: session.id,
      resourceId: session.resourceId,
      threadId: session.threadId,
      signalId: input.signalId,
    };
    const settled = await harness().compareAndSwapSignalTerminal({
      ...scope,
      admissionId: input.admissionId,
      admissionHash: input.admissionHash,
      operationKind: 'message',
      expected: { state: 'reserved' },
      leaseOwner: { ownerId: session.ownerId! },
      terminal: {
        status: 'failed',
        signalId: input.signalId,
        runId: input.runId,
        error: { code: 'harness.terminal_cancelled', message: 'cancelled' },
      },
      updatedAt: Date.now(),
    });
    expect(settled).toMatchObject({ applied: true, evidence: { status: 'failed' } });
    expect(settled.evidence).not.toHaveProperty('stagedResult');
    const stored = await harness().loadMessageResultEvidence(scope);
    expect(stored).toMatchObject({ status: 'failed' });
    expect(stored).not.toHaveProperty('stagedResult');
  });

  it('stages a completed output on the pending row so recovery commits it as completed, never interrupted', async () => {
    const session = await createNativeSession(harness(), 'session-staged');
    const input = admissionFor(session, 'staged');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);
    expect(harness().supportsTerminalCompletionStaging).toBe(true);
    const output = { text: 'final answer', finishReason: 'stop' };
    const identity = { ...input, executionGrant: input.executionGrant };
    await expect(harness().stageTerminalCompletion({ identity, result: output })).resolves.toEqual({
      status: 'staged',
    });
    const scope = {
      harnessName: HARNESS,
      sessionId: session.id,
      resourceId: session.resourceId,
      threadId: session.threadId,
      signalId: input.signalId,
    };
    await expect(harness().loadMessageResultEvidence(scope)).resolves.toMatchObject({
      status: 'pending',
      stagedResult: output,
    });
    // Accounting and its pending-run fence round-trip in the same native
    // session save, with no marker mixed into the public token counters.
    await harness().saveSession(
      {
        ...session,
        tokenUsage: { promptTokens: 8, completionTokens: 5, totalTokens: 13 },
        accountedTerminalRunIds: [input.runId],
      },
      { ownerId: session.ownerId, ifVersion: session.version },
    );
    const accounted = await harness().loadSession({ harnessName: HARNESS, sessionId: session.id });
    expect(accounted?.tokenUsage).toEqual({ promptTokens: 8, completionTokens: 5, totalTokens: 13 });
    expect(accounted?.accountedTerminalRunIds).toEqual([input.runId]);
    // A pending rewrite of the row keeps the staged output.
    await expect(harness().writeMessageResultEvidence(pendingEvidence(input))).resolves.toMatchObject({
      applied: true,
      evidence: { status: 'pending', stagedResult: output },
    });
    await expect(harness().loadMessageResultEvidence(scope)).resolves.toMatchObject({ stagedResult: output });

    // Recovery may not interrupt a turn whose finished output is staged.
    const interrupted = commitInput(input, 'staged');
    await expect(
      harness().commitTerminalHandoff({
        ...interrupted,
        resultEvidence: {
          ...pendingEvidence(input),
          status: 'failed',
          error: { code: 'harness.run_interrupted', message: 'interrupted' },
        },
        terminalResult: {
          status: 'aborted',
          runId: input.runId,
          completedAt: Date.now(),
          error: { code: 'harness.run_interrupted', message: 'interrupted' },
        },
        recovery: { expectedDispatch: null, leaseOwner: { ownerId: `owner-${session.id}` } },
      }),
    ).resolves.toMatchObject({ status: 'conflict' });

    // It commits as completed with the staged output.
    const committed = await harness().commitTerminalHandoff({
      ...interrupted,
      resultEvidence: { ...interrupted.resultEvidence, result: output },
      recovery: { expectedDispatch: null, leaseOwner: { ownerId: `owner-${session.id}` } },
    });
    expect(committed.status).toBe('committed');
    await expect(harness().loadMessageResultEvidence(scope)).resolves.toMatchObject({
      status: 'completed',
      result: output,
    });
    await expect(harness().stageTerminalCompletion({ identity, result: output })).resolves.toEqual({
      status: 'not_pending',
    });
    // A committed output without a run summary remains discoverable after
    // its owner dies; a persisted summary acknowledges its publication.
    const recoveryInput = { ...scope, now: Date.now() + 61_000, limit: 10 };
    await expect(harness().listPendingMessageAdmissions(recoveryInput)).resolves.toMatchObject({
      items: [{ evidence: { status: 'completed', result: output } }],
    });
    await expect(harness().listRecoverableSessions(recoveryInput)).resolves.toMatchObject({
      items: [{ sessionId: session.id, pendingMessageAdmission: true }],
    });
    const completedAt = Date.now();
    await harness().saveRunSummary({
      summary: {
        harnessName: HARNESS,
        runId: input.runId,
        sessionId: session.id,
        resourceId: session.resourceId,
        threadId: session.threadId,
        agentId: 'default',
        modeId: 'default',
        modelId: 'openai/gpt-4o-mini',
        status: 'completed',
        finishReason: 'stop',
        reconstructed: true,
        completedAt,
        usage: { promptTokens: 8, completionTokens: 5, totalTokens: 13 },
        createdAt: completedAt,
      },
    });
    await expect(harness().listPendingMessageAdmissions(recoveryInput)).resolves.toMatchObject({ items: [] });
    await expect(harness().listRecoverableSessions(recoveryInput)).resolves.toMatchObject({ items: [] });
  });

  it('enforces the configured pending-intent bound across sessions', async () => {
    const bounded = terminalStore('pg-harness-terminal-capacity-store', schemaName, {
      maxPendingIntents: 1,
      maxPendingBytes: 1024 * 1024,
    });
    await bounded.init();
    try {
      const bh = bounded.stores.harness!;
      const sessionA = await createNativeSession(bh, 'session-cap-a');
      const inputA = admissionFor(sessionA, 'cap-a');
      await bh.writeMessageResultEvidence(pendingEvidence(inputA));
      await bh.admitTerminalHandoff(inputA);
      await bh.commitTerminalHandoff(commitInput(inputA, 'cap-a'));

      const sessionB = await createNativeSession(bh, 'session-cap-b');
      const inputB = admissionFor(sessionB, 'cap-b');
      await bh.writeMessageResultEvidence(pendingEvidence(inputB));
      await bh.admitTerminalHandoff(inputB);
      // The single pending intent fills the configured capacity; the second
      // commit is rejected before it can enqueue another delivery intent.
      await expect(bh.commitTerminalHandoff(commitInput(inputB, 'cap-b'))).rejects.toBeInstanceOf(
        HarnessTerminalHandoffValidationError,
      );
      // The rejected commit leaves the admission pending and recoverable.
      await expect(
        bh.loadTerminalAdmission({
          harnessName: HARNESS,
          sessionId: sessionB.id,
          admissionId: inputB.admissionId,
          executionGrant: inputB.executionGrant,
        }),
      ).resolves.toMatchObject({ status: 'pending' });
    } finally {
      await bounded.close();
    }
  });

  it('fences pending deliveries for a deleted session without rewriting the winner', async () => {
    const session = await createNativeSession(harness(), 'session-fence');
    const input = admissionFor(session, 'fence');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);
    const committed = await harness().commitTerminalHandoff(commitInput(input, 'fence'));
    expect(committed.status).toBe('committed');

    await harness().fenceTerminalHandoffsForSession({
      harnessName: HARNESS,
      sessionId: session.id,
      sessionIncarnation: session.sessionIncarnation!,
    });

    // The committed admission remains the canonical winner; only the pending
    // delivery intent is fenced and its pressure released.
    await expect(
      harness().loadTerminalAdmission({
        harnessName: HARNESS,
        sessionId: session.id,
        admissionId: input.admissionId,
        executionGrant: input.executionGrant,
      }),
    ).resolves.toMatchObject({ status: 'committed' });
    await expect(
      harness().loadTerminalIntent({ harnessName: HARNESS, intentId: committed.intent!.id }),
    ).resolves.toMatchObject({ status: 'fenced' });
    await expect(harness().getTerminalQueuePressure({ harnessName: HARNESS })).resolves.toEqual({
      pendingIntents: 0,
      pendingBytes: 0,
    });

    // A fenced intent answers 'fenced' rather than acking or retrying.
    const fencedAck = await harness().ackTerminalIntent({
      harnessName: HARNESS,
      intentId: committed.intent!.id,
      sessionId: session.id,
      sessionIncarnation: session.sessionIncarnation!,
      revision: committed.intent!.revision,
      payloadHash: committed.intent!.projection.payloadHash,
      claimId: 'claim-any',
      consumerId: 'worker-a',
      now: Date.now(),
    });
    expect(fencedAck.status).toBe('fenced');
    await expect(
      harness().claimTerminalIntents({ harnessName: HARNESS, consumerId: 'worker-a', limit: 1 }),
    ).resolves.toMatchObject({ intents: [] });
  });

  it('mints session incarnations when only terminal handoff is enabled', async () => {
    const terminalOnly = terminalStore('pg-harness-terminal-only-store', schemaName, {}, { enabled: false });
    await terminalOnly.init();
    try {
      const th = terminalOnly.stores.harness!;
      const session = await createNativeSession(th, 'terminal-only-session');
      expect(session.sessionIncarnation).toEqual(expect.any(String));

      // An update that omits the incarnation preserves the minted fence.
      await th.saveSession(
        { ...session, sessionIncarnation: undefined },
        { ownerId: session.ownerId, ifVersion: session.version },
      );
      const reloaded = await th.loadSession({ harnessName: HARNESS, sessionId: session.id });
      expect(reloaded?.sessionIncarnation).toBe(session.sessionIncarnation);

      const input = admissionFor(reloaded!, 'terminal-only');
      await th.writeMessageResultEvidence(pendingEvidence(input));
      await expect(th.admitTerminalHandoff(input)).resolves.toMatchObject({ status: 'created' });
      await expect(th.commitTerminalHandoff(commitInput(input, 'terminal-only'))).resolves.toMatchObject({
        status: 'committed',
      });

      // The incarnation exists for terminal fencing, but a projection-disabled
      // store must not enqueue session-record projection intents, fences, or
      // capacity reservations — nothing would ever drain them.
      expect(await optionalRowCount(TABLE_HARNESS_SESSION_PROJECTION_INTENTS)).toBe(0);
      expect(await optionalRowCount(TABLE_HARNESS_SESSION_PROJECTION_FENCES)).toBe(0);
      expect(await optionalRowCount(TABLE_HARNESS_SESSION_PROJECTION_PRESSURE)).toBe(0);
    } finally {
      await terminalOnly.close();
    }
  });

  it('mints an incarnation when a legacy NULL-incarnation row is loaded or updated', async () => {
    const terminalOnly = terminalStore('pg-harness-terminal-legacy-store', schemaName, {}, { enabled: false });
    await terminalOnly.init();
    try {
      const th = terminalOnly.stores.harness!;
      const session = await createNativeSession(th, 'legacy-upgrade-session');
      // Simulate a row written before terminal handoff existed.
      await terminalOnly.db.none(
        `UPDATE "${schemaName}"."${TABLE_HARNESS_SESSIONS}" SET session_incarnation = NULL WHERE id = $1`,
        [session.id],
      );
      // Loading repairs the legacy row and returns the persisted incarnation.
      const legacy = await th.loadSession({ harnessName: HARNESS, sessionId: session.id });
      expect(legacy?.sessionIncarnation).toEqual(expect.any(String));
      // The mint is persisted once: every later reader sees the same winner.
      const reread = await th.loadSession({ harnessName: HARNESS, sessionId: session.id });
      expect(reread?.sessionIncarnation).toBe(legacy?.sessionIncarnation);
      const byThread = await th.loadSessionByThread({
        harnessName: HARNESS,
        threadId: session.threadId,
        resourceId: session.resourceId,
      });
      expect(byThread?.sessionIncarnation).toBe(legacy?.sessionIncarnation);

      // An update that omits the incarnation keeps the minted fence.
      await th.saveSession(
        { ...legacy!, sessionIncarnation: undefined },
        { ownerId: legacy!.ownerId, ifVersion: legacy!.version },
      );
      const reloaded = await th.loadSession({ harnessName: HARNESS, sessionId: session.id });
      expect(reloaded?.sessionIncarnation).toBe(legacy?.sessionIncarnation);
    } finally {
      await terminalOnly.close();
    }
  });

  it('repairs a legacy NULL-incarnation row on the create-or-load rehydration path', async () => {
    const terminalOnly = terminalStore(
      'pg-harness-terminal-legacy-create-load-store',
      schemaName,
      {},
      { enabled: false },
    );
    await terminalOnly.init();
    try {
      const th = terminalOnly.stores.harness!;
      const session = await createNativeSession(th, 'legacy-create-load-session');
      // Simulate a row written before terminal handoff existed.
      await terminalOnly.db.none(
        `UPDATE "${schemaName}"."${TABLE_HARNESS_SESSIONS}" SET session_incarnation = NULL WHERE id = $1`,
        [session.id],
      );

      // The Harness.sessions.create(...) rehydration path resolves the
      // existing owner by (resource, thread) — it must repair the legacy row
      // before returning, or every terminal message fences in
      // _prepareTerminalIdentity.
      const rehydrated = await th.createOrLoadActiveSession(
        createSampleSessionRecord({
          id: 'legacy-create-load-other',
          harnessName: HARNESS,
          resourceId: session.resourceId,
          threadId: session.threadId,
        }),
        { initialLease: { ownerId: 'owner-other', ttlMs: 60_000 } },
      );
      expect(rehydrated.created).toBe(false);
      expect(rehydrated.record.id).toBe(session.id);
      expect(rehydrated.record.sessionIncarnation).toEqual(expect.any(String));

      // The mint is persisted once: a fresh load sees the same winner.
      const reread = await th.loadSession({ harnessName: HARNESS, sessionId: session.id });
      expect(reread?.sessionIncarnation).toBe(rehydrated.record.sessionIncarnation);

      // Terminal handoff works on the repaired identity — the admission the
      // hydrated record drives is created, not fenced.
      const input = admissionFor(reread!, 'legacy-create-load');
      await th.writeMessageResultEvidence(pendingEvidence(input));
      await expect(th.admitTerminalHandoff(input)).resolves.toMatchObject({ status: 'created' });
    } finally {
      await terminalOnly.close();
    }
  });

  it('mints an incarnation on the first update of a legacy row before any load repairs it', async () => {
    const terminalOnly = terminalStore('pg-harness-terminal-legacy-save-store', schemaName, {}, { enabled: false });
    await terminalOnly.init();
    try {
      const th = terminalOnly.stores.harness!;
      const session = await createNativeSession(th, 'legacy-save-session');
      // Simulate a row written before terminal handoff existed, observed by a
      // caller record that also lacks the incarnation.
      await terminalOnly.db.none(
        `UPDATE "${schemaName}"."${TABLE_HARNESS_SESSIONS}" SET session_incarnation = NULL WHERE id = $1`,
        [session.id],
      );
      await th.saveSession(
        { ...session, sessionIncarnation: undefined },
        { ownerId: session.ownerId, ifVersion: session.version },
      );
      const upgraded = await th.loadSession({ harnessName: HARNESS, sessionId: session.id });
      expect(upgraded?.sessionIncarnation).toEqual(expect.any(String));

      // A later update that omits the incarnation keeps the minted fence.
      await th.saveSession(
        { ...upgraded!, sessionIncarnation: undefined },
        { ownerId: upgraded!.ownerId, ifVersion: upgraded!.version },
      );
      const reloaded = await th.loadSession({ harnessName: HARNESS, sessionId: session.id });
      expect(reloaded?.sessionIncarnation).toBe(upgraded?.sessionIncarnation);
    } finally {
      await terminalOnly.close();
    }
  });

  it('namespaces delivery intents by the durable admission identity across sessions', async () => {
    const first = await createNativeSession(harness(), 'session-intent-a');
    const second = await createNativeSession(harness(), 'session-intent-b');

    // Both sessions reuse the same caller admissionId under different grants —
    // the durable admission record id scopes the intent, so they cannot collide.
    const inputs = [first, second].map((session, i) => ({
      ...admissionFor(session, `shared-${i}`),
      admissionId: 'shared-caller-admission',
      admissionHash: `shared-hash-${i}`,
      signalId: `signal-shared-${i}`,
      runId: `run-shared-${i}`,
    }));
    const committedIds: string[] = [];
    for (const input of inputs) {
      await harness().writeMessageResultEvidence(pendingEvidence(input));
      await harness().admitTerminalHandoff(input);
      const committed = await harness().commitTerminalHandoff(commitInput(input, `shared-${input.sessionId}`));
      expect(committed.status).toBe('committed');
      committedIds.push(committed.intent!.id);
      expect(committed.intent!.id).toBe(harnessTerminalIntentId(harnessTerminalAdmissionId(input)));
    }
    expect(new Set(committedIds).size).toBe(2);
    await expect(harness().getTerminalQueuePressure({ harnessName: HARNESS })).resolves.toMatchObject({
      pendingIntents: 2,
    });
  });

  it('binds a grant generation to one admission across sessions', async () => {
    const first = await createNativeSession(harness(), 'session-bind-a');
    const second = await createNativeSession(harness(), 'session-bind-b');

    const winner = admissionFor(first, 'bind');
    await expect(harness().admitTerminalHandoff(winner)).resolves.toMatchObject({ status: 'created' });

    // The same grant admitted under a different session conflicts rather than
    // creating a second competing admission for the grant.
    const competing = {
      ...admissionFor(second, 'bind-competing'),
      executionGrant: winner.executionGrant,
    };
    const conflict = await harness().admitTerminalHandoff(competing);
    expect(conflict.status).toBe('conflict');
    expect(conflict.admission.id).toBe(harnessTerminalAdmissionId(winner));
  });

  it('resolves a committed grant winner across sessions before cancelling', async () => {
    const first = await createNativeSession(harness(), 'session-cancel-a');
    const second = await createNativeSession(harness(), 'session-cancel-b');

    const winner = admissionFor(first, 'cancel-winner');
    await harness().writeMessageResultEvidence(pendingEvidence(winner));
    await harness().admitTerminalHandoff(winner);
    const committed = await harness().commitTerminalHandoff(commitInput(winner, 'cancel-winner'));
    expect(committed.status).toBe('committed');

    // Cancelling the same grant under another session must not tombstone over
    // the committed winner — the grant-scoped resolution validates the caller's
    // claimed identity and fails closed instead.
    await expect(
      harness().cancelTerminalHandoff({
        harnessName: HARNESS,
        sessionId: second.id,
        sessionIncarnation: second.sessionIncarnation!,
        admissionId: 'admission-other',
        admissionHash: 'admission-hash-other',
        executionGrant: winner.executionGrant,
        reason: { code: 'cancelled', message: 'stale cancel' },
      }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffIdentityConflictError);
    await expect(
      harness().loadTerminalAdmission({
        harnessName: HARNESS,
        sessionId: first.id,
        admissionId: winner.admissionId,
        executionGrant: winner.executionGrant,
      }),
    ).resolves.toMatchObject({ status: 'committed' });
    await expect(harness().getTerminalQueuePressure({ harnessName: HARNESS })).resolves.toMatchObject({
      pendingIntents: 1,
    });
  });

  it('rejects a fenced admission on commit', async () => {
    const session = await createNativeSession(harness(), 'session-fenced-commit');
    const input = admissionFor(session, 'fenced-commit');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);

    await harness().fenceTerminalHandoffsForSession({
      harnessName: HARNESS,
      sessionId: session.id,
      sessionIncarnation: session.sessionIncarnation!,
    });

    await expect(harness().commitTerminalHandoff(commitInput(input, 'fenced-commit'))).rejects.toBeInstanceOf(
      HarnessTerminalHandoffFencedError,
    );
  });

  it('resolves a pending admission by run id for suspended-resume settlement', async () => {
    const first = await createNativeSession(harness(), 'session-resume-a');
    const second = await createNativeSession(harness(), 'session-resume-b');
    const input = admissionFor(first, 'resume-probe');
    const other = { ...admissionFor(second, 'resume-other'), runId: input.runId };

    await harness().admitTerminalHandoff(input);
    await harness().admitTerminalHandoff(other);

    // The probe is scoped by session — a second session holding the same runId
    // must not leak into the suspended run's settlement path.
    await expect(
      harness().loadPendingTerminalAdmission({
        harnessName: HARNESS,
        sessionId: first.id,
        runId: input.runId,
        sessionIncarnation: first.sessionIncarnation!,
      }),
    ).resolves.toMatchObject({ id: harnessTerminalAdmissionId(input), status: 'pending' });
    await expect(
      harness().loadPendingTerminalAdmission({
        harnessName: HARNESS,
        sessionId: second.id,
        runId: input.runId,
        sessionIncarnation: second.sessionIncarnation!,
      }),
    ).resolves.toMatchObject({ id: harnessTerminalAdmissionId(other), status: 'pending' });
    await expect(
      harness().loadPendingTerminalAdmission({
        harnessName: HARNESS,
        sessionId: first.id,
        runId: 'run-unknown',
        sessionIncarnation: first.sessionIncarnation!,
      }),
    ).resolves.toBeNull();

    // Once committed the admission is no longer pending — the probe goes quiet
    // so a late resume replay cannot re-settle the winner.
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().commitTerminalHandoff(commitInput(input, 'resume-probe'));
    await expect(
      harness().loadPendingTerminalAdmission({
        harnessName: HARNESS,
        sessionId: first.id,
        runId: input.runId,
        sessionIncarnation: first.sessionIncarnation!,
      }),
    ).resolves.toBeNull();
  });

  it('loads a terminal admission by run across pending and committed statuses', async () => {
    const session = await createNativeSession(harness(), 'by-run-session');
    const input = admissionFor(session, 'by-run');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);

    const byRun = {
      harnessName: HARNESS,
      sessionId: session.id,
      runId: input.runId,
      sessionIncarnation: input.sessionIncarnation,
    };
    // The settlement-retry probe must see the row in ANY status: a commit that
    // sealed before the caller's bookkeeping finished is 'committed', not
    // 'pending', and still owns the run.
    await expect(harness().loadTerminalAdmissionByRun(byRun)).resolves.toMatchObject({
      id: harnessTerminalAdmissionId(input),
      status: 'pending',
    });

    await harness().commitTerminalHandoff(commitInput(input, 'by-run'));
    await expect(harness().loadPendingTerminalAdmission(byRun)).resolves.toBeNull();
    await expect(harness().loadTerminalAdmissionByRun(byRun)).resolves.toMatchObject({
      id: harnessTerminalAdmissionId(input),
      status: 'committed',
    });
    await expect(harness().loadTerminalAdmissionByRun({ ...byRun, runId: 'run-unknown' })).resolves.toBeNull();
    // A run id is only deterministic within its session incarnation — a
    // deleted-then-recreated session id must never resolve the prior
    // incarnation's admission.
    await expect(
      harness().loadTerminalAdmissionByRun({ ...byRun, sessionIncarnation: 'other-incarnation' }),
    ).resolves.toBeNull();
    await expect(
      harness().loadPendingTerminalAdmission({ ...byRun, sessionIncarnation: 'other-incarnation' }),
    ).resolves.toBeNull();
  });

  it('replays an identical commit when the result payload holds a Date', async () => {
    const session = await createNativeSession(harness(), 'date-session');
    const input = admissionFor(session, 'date');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);

    // Postgres persists the evidence via JSON.stringify — a live Date becomes
    // an ISO string in the row. The replay compare must normalize the incoming
    // value to its persisted form or an identical lost-ack retry falsely
    // conflicts on `{} !== "2026-…"`.
    const args = {
      ...commitInput(input, 'date'),
      resultEvidence: {
        ...pendingEvidence(input),
        status: 'completed' as const,
        runId: input.runId,
        result: { text: 'provider output date', generatedAt: new Date('2026-09-20T12:00:00.000Z') },
        updatedAt: Date.now(),
      },
    };
    const committed = await harness().commitTerminalHandoff(args);
    expect(committed.status).toBe('committed');

    const replay = await harness().commitTerminalHandoff({
      ...args,
      resultEvidence: {
        ...args.resultEvidence,
        result: { text: 'provider output date', generatedAt: new Date('2026-09-20T12:00:00.000Z') },
      },
    });
    expect(replay.status).toBe('duplicate');
    expect(replay.intent?.id).toBe(committed.intent!.id);

    // A raced committer whose result payload differs from the sealed winner
    // replays the durable receipt — same admission, grant, signal, and run —
    // rather than reporting an identity conflict. The durable identity fields
    // still gate the replay: mutating one conflicts instead of overwriting.
    const raced = await harness().commitTerminalHandoff({
      ...args,
      resultEvidence: {
        ...args.resultEvidence,
        result: { text: 'provider output date', generatedAt: new Date('2026-09-21T12:00:00.000Z') },
      },
    });
    expect(raced.status).toBe('duplicate');
    expect(raced.intent?.id).toBe(committed.intent!.id);
    await expect(
      harness().commitTerminalHandoff({
        ...args,
        resultEvidence: {
          ...args.resultEvidence,
          signalId: 'signal-other',
        },
      }),
    ).rejects.toBeInstanceOf(HarnessTerminalHandoffIdentityConflictError);
  });

  it('lets only one worker claim the terminal message dispatch compare-and-swap', async () => {
    const session = await createNativeSession(harness(), 'session-dispatch-cas');
    const input = admissionFor(session, 'dispatch-cas');
    // The native terminal path reserves a pending message row, then stamps the
    // dispatch marker through the CAS so two workers cannot both send.
    await harness().writeMessageResultEvidence(pendingEvidence(input));

    const claim = (worker: string) => ({
      harnessName: HARNESS,
      sessionId: session.id,
      resourceId: session.resourceId,
      threadId: session.threadId,
      signalId: input.signalId,
      admissionId: input.admissionId,
      admissionHash: input.admissionHash,
      operationKind: 'message' as const,
      expected: { state: 'reserved' as const },
      next: {
        state: 'dispatching' as const,
        attemptId: `terminal-dispatch-${worker}`,
        claimExpiresAt: Date.now() + 60_000,
        delivery: 'idle' as const,
        runId: input.runId,
      },
      updatedAt: Date.now(),
    });

    const [first, second] = await Promise.all([
      harness().compareAndSwapSignalDispatch(claim('a')),
      harness().compareAndSwapSignalDispatch(claim('b')),
    ]);
    expect([first, second].filter(result => result.applied)).toHaveLength(1);
    const loser = first.applied ? second : first;
    expect(loser.applied).toBe(false);
    // The loser observes the durable winner's dispatch marker, not a send.
    expect(loser.evidence).toMatchObject({ status: 'pending', operationKind: 'message' });
    expect(loser.evidence.dispatch?.state).toBe('dispatching');
  });

  it('rejects admissions inserted after an incarnation fence, even while the session stays live', async () => {
    const session = await createNativeSession(harness(), 'session-fence-later');
    await harness().fenceTerminalHandoffsForSession({
      harnessName: HARNESS,
      sessionId: session.id,
      sessionIncarnation: session.sessionIncarnation!,
    });

    // The fence must cover admissions inserted after the sweep — the session
    // row still reports the fenced incarnation, so only the durable marker
    // can reject this admission.
    const input = admissionFor(session, 'fence-later');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await expect(harness().admitTerminalHandoff(input)).resolves.toMatchObject({ status: 'fenced' });
    expect(await rowCount(TABLE_HARNESS_TERMINAL_ADMISSIONS)).toBe(0);
  });

  it('preserves committed terminal evidence across session deletion for the committed retry', async () => {
    const session = await createNativeSession(harness(), 'session-delete-evidence');
    const input = admissionFor(session, 'delete-evidence');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);
    const committed = await harness().commitTerminalHandoff(commitInput(input, 'delete-evidence'));
    expect(committed.status).toBe('committed');
    // A delivery worker holds a claim on the intent when the session is deleted.
    const claimed = await claimFirst(harness(), 'delivery-worker-1', Date.now());
    // A revoked grant of the session leaves a tombstone; its reason message is not kept.
    await harness().revokeTerminalGrant({
      harnessName: HARNESS,
      sessionId: session.id,
      admissionId: 'admission-revoked',
      executionGrant: { key: 'grant-revoked-delete-evidence', generation: 1 },
      reason: { code: 'harness.terminal_cancelled', message: 'private revoke note' },
    });

    await harness().deleteSession({
      harnessName: HARNESS,
      sessionId: session.id,
      ifVersion: session.version,
      expectedResourceId: session.resourceId,
      expectedThreadId: session.threadId,
      expectedCreatedAt: session.createdAt,
    });

    // The canonical evidence row is the durable source a committed retry
    // replays; deleting the session must not remove it.
    await expect(
      harness().loadMessageResultEvidence({
        harnessName: HARNESS,
        sessionId: session.id,
        resourceId: session.resourceId,
        threadId: session.threadId,
        signalId: input.signalId,
      }),
    ).resolves.toMatchObject({ status: 'completed' });

    // A committed retry still resolves the durable winner even though the
    // session row is gone.
    const replay = await harness().commitTerminalHandoff(commitInput(input, 'delete-evidence'));
    expect(replay.status).toBe('duplicate');
    expect(replay.intent?.id).toBe(committed.intent!.id);

    // PF-5309: what stays is content-free. No retained row (admission, intent,
    // message result) still holds the provider output, the projection payload
    // or the admission seed, while identity, status and hashes still resolve
    // the committed replay above and refuse a late admission.
    for (const table of [
      TABLE_HARNESS_TERMINAL_ADMISSIONS,
      TABLE_HARNESS_TERMINAL_INTENTS,
      'mastra_harness_message_results',
    ]) {
      const content = await store.db.one<{ count: string }>(
        `SELECT COUNT(*)::text AS count FROM "${schemaName}"."${table}" t
          WHERE row_to_json(t)::text LIKE '%provider output delete-evidence%'
             OR row_to_json(t)::text LIKE '%done delete-evidence%'
             OR row_to_json(t)::text LIKE '%\\"mode\\":\\"build\\"%'
             OR row_to_json(t)::text LIKE '%"mode":"build"%'`,
      );
      expect({ table, count: Number(content.count) }).toEqual({ table, count: 0 });
    }
    await expect(
      harness().loadTerminalAdmission({
        harnessName: HARNESS,
        sessionId: session.id,
        admissionId: input.admissionId,
        executionGrant: input.executionGrant,
      }),
    ).resolves.toMatchObject({ status: 'committed', seed: null, seedHash: committed.admission.seedHash });
    await expect(
      harness().loadMessageResultEvidence({
        harnessName: HARNESS,
        sessionId: session.id,
        resourceId: session.resourceId,
        threadId: session.threadId,
        signalId: input.signalId,
      }),
    ).resolves.toMatchObject({ status: 'completed', erased: true });
    await expect(harness().admitTerminalHandoff(input)).resolves.toMatchObject({ status: 'fenced' });
    // The late acknowledgement of the claimed intent resolves as fenced: the
    // payload hash it validates is kept.
    await expect(harness().ackTerminalIntent(claimIdentityOf(claimed, 'delivery-worker-1'))).resolves.toMatchObject({
      status: 'fenced',
    });
    const claimedConsumer = await store.db.one<{ consumer_id: string | null }>(
      `SELECT consumer_id FROM "${schemaName}"."${TABLE_HARNESS_TERMINAL_INTENTS}" WHERE id = $1`,
      [claimed.id],
    );
    expect(claimedConsumer.consumer_id).toBeNull();
    const tombstoneNote = await store.db.one<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM "${schemaName}"."${TABLE_HARNESS_TERMINAL_TOMBSTONES}"
        WHERE reason_json LIKE '%private revoke note%'`,
    );
    expect(Number(tombstoneNote.count)).toBe(0);

    // Evidence bound to a committed admission also survives the per-signal
    // tombstone cleanup that post-delete bookkeeping runs.
    await harness().deleteOperationAdmissionTombstonesForSession({
      harnessName: HARNESS,
      sessionId: session.id,
      resourceId: session.resourceId,
      threadId: session.threadId,
      signalId: input.signalId,
    });
    await expect(
      harness().loadMessageResultEvidence({
        harnessName: HARNESS,
        sessionId: session.id,
        resourceId: session.resourceId,
        threadId: session.threadId,
        signalId: input.signalId,
      }),
    ).resolves.toMatchObject({ status: 'completed' });
  });

  it('deletes a session whose terminal rows hold NUL text or extra fields, keeping only allowed metadata (PF-5309)', async () => {
    const remaining = async (sessionId: string) =>
      JSON.stringify(
        await store.db.any(
          `SELECT a.terminal_result_json AS admission_result, a.projection_json AS admission_projection,
                  i.terminal_result_json AS intent_result, i.projection_json AS intent_projection
             FROM "${schemaName}"."${TABLE_HARNESS_TERMINAL_ADMISSIONS}" a
             JOIN "${schemaName}"."${TABLE_HARNESS_TERMINAL_INTENTS}" i ON i.session_id = a.session_id AND i.admission_id = a.admission_id
            WHERE a.session_id = $1`,
          [sessionId],
        ),
      );
    for (const mode of ['nul-payload', 'nul-error', 'extra-field', 'malformed-error'] as const) {
      const session = await createNativeSession(harness(), `session-redact-${mode}`);
      const input = admissionFor(session, `redact-${mode}`);
      await harness().writeMessageResultEvidence(pendingEvidence(input));
      await harness().admitTerminalHandoff(input);
      const base = commitInput(input, `redact-${mode}`);
      const committed = await harness().commitTerminalHandoff({
        ...base,
        ...(mode === 'nul-payload'
          ? { projection: { ...base.projection, payload: { text: 'private\u0000payload' } } }
          : {}),
        ...(mode === 'nul-error'
          ? {
              resultEvidence: {
                ...pendingEvidence(input),
                status: 'failed' as const,
                error: { code: 'harness.message_failed', message: 'failed' },
                updatedAt: Date.now(),
              },
              terminalResult: {
                status: 'failed' as const,
                runId: input.runId,
                completedAt: Date.now(),
                error: { code: 'provider.error', message: 'private\u0000error' },
              },
            }
          : {}),
        ...(mode === 'extra-field'
          ? {
              terminalResult: {
                ...base.terminalResult,
                providerOutput: 'private output',
              } as typeof base.terminalResult,
            }
          : {}),
      });
      expect(committed.status).toBe('committed');
      // The private text really is stored before the delete.
      if (mode !== 'malformed-error') expect(await remaining(session.id)).toContain('private');
      if (mode === 'malformed-error') {
        // A stored result whose error is not an object (written outside the API).
        for (const table of [TABLE_HARNESS_TERMINAL_ADMISSIONS, TABLE_HARNESS_TERMINAL_INTENTS]) {
          await store.db.none(
            `UPDATE "${schemaName}"."${table}"
                SET terminal_result_json = '{"status":"completed","runId":"run","completedAt":1,"error":null,"note":"private"}'
              WHERE session_id = $1`,
            [session.id],
          );
        }
      }

      // The delete succeeds (no jsonb cast can reject the stored text) and
      // keeps only the allowed metadata.
      await harness().deleteSession({
        harnessName: HARNESS,
        sessionId: session.id,
        ifVersion: session.version,
        expectedResourceId: session.resourceId,
        expectedThreadId: session.threadId,
        expectedCreatedAt: session.createdAt,
      });
      const left = await remaining(session.id);
      expect(left).not.toContain('private');
      expect(left).toContain(committed.intent!.projection.payloadHash);
      if (mode === 'nul-error') expect(left).toContain('provider.error');
    }
  });

  it('refuses late message-result writes for a deleted session (PF-5374)', async () => {
    const session = await createNativeSession(harness(), 'session-late-write');
    // A pending row the session wrote under another thread scope survives the
    // delete (the delete removes only the current scope's uncommitted rows).
    const retained = {
      ...pendingEvidence(admissionFor(session, 'late-write')),
      threadId: 'thread-late-write-other',
    };
    await harness().writeMessageResultEvidence(retained);
    await harness().deleteSession({
      harnessName: HARNESS,
      sessionId: session.id,
      ifVersion: session.version,
      expectedResourceId: session.resourceId,
      expectedThreadId: session.threadId,
      expectedCreatedAt: session.createdAt,
    });
    const load = (row: AgentSignalResultEvidence) =>
      harness().loadMessageResultEvidence({
        harnessName: HARNESS,
        sessionId: row.sessionId,
        resourceId: row.resourceId,
        threadId: row.threadId,
        signalId: row.signalId,
      });
    await expect(load(retained)).resolves.toMatchObject({ status: 'pending' });
    const swap = {
      harnessName: HARNESS,
      sessionId: retained.sessionId,
      resourceId: retained.resourceId,
      threadId: retained.threadId,
      signalId: retained.signalId,
      admissionId: retained.admissionId!,
      admissionHash: retained.admissionHash!,
      operationKind: 'message' as const,
      expected: { state: 'reserved' as const },
      updatedAt: Date.now(),
    };

    // Completing the kept row with content is refused...
    await expect(
      harness().writeMessageResultEvidence({
        ...retained,
        status: 'completed',
        result: { text: 'late provider output' },
        updatedAt: Date.now(),
      }),
    ).rejects.toBeInstanceOf(HarnessStorageSessionNotFoundError);
    await expect(
      harness().compareAndSwapSignalTerminal({
        ...swap,
        terminal: {
          status: 'completed',
          signalId: retained.signalId,
          runId: retained.runId!,
          result: { text: 'late provider output' },
        },
      }),
    ).rejects.toBeInstanceOf(HarnessStorageSessionNotFoundError);
    await expect(
      harness().compareAndSwapSignalDispatch({
        ...swap,
        next: {
          state: 'dispatching',
          attemptId: 'late-attempt',
          claimExpiresAt: Date.now() + 60_000,
          delivery: 'idle',
          runId: retained.runId!,
        },
      }),
    ).rejects.toBeInstanceOf(HarnessStorageSessionNotFoundError);
    // ...and so is a fresh row.
    const fresh = pendingEvidence(admissionFor(session, 'late-write-fresh'));
    await expect(harness().writeMessageResultEvidence(fresh)).rejects.toBeInstanceOf(
      HarnessStorageSessionNotFoundError,
    );

    const kept = await load(retained);
    expect(kept).toMatchObject({ status: 'pending' });
    expect(kept).not.toHaveProperty('dispatch');
    await expect(load(fresh)).resolves.toBeNull();
    const rows = await store.db.any(
      `SELECT result, error FROM "${schemaName}"."mastra_harness_message_results" WHERE session_id = $1`,
      [session.id],
    );
    expect(JSON.stringify(rows)).not.toContain('late provider output');
  });

  it("erases a failed terminal's error message and its delivery error, keeping the result valid (PF-5374)", async () => {
    const session = await createNativeSession(harness(), 'session-failed-erase');
    const input = admissionFor(session, 'failed-erase');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);
    const error = { code: 'provider_failed', message: 'private provider error' };
    const committed = await harness().commitTerminalHandoff({
      admission: input,
      resultEvidence: { ...pendingEvidence(input), status: 'failed', error, updatedAt: Date.now() },
      terminalResult: { status: 'failed', runId: input.runId, completedAt: Date.now(), error },
      projection: { projectionKind: 'chat.summary', projectionId: 'summary-failed-erase', payload: {} },
    });
    expect(committed.status).toBe('committed');
    // A delivery attempt failed with its own private error.
    const claimed = await claimFirst(harness(), 'delivery-worker-1', Date.now());
    await harness().failTerminalIntent({
      ...claimIdentityOf(claimed, 'delivery-worker-1'),
      error: { code: 'delivery_failed', message: 'private delivery error' },
      now: Date.now(),
    });
    const stored = async () =>
      store.db.many<{ terminal_result_json: string; last_error_json: string | null }>(
        `SELECT terminal_result_json, NULL AS last_error_json
           FROM "${schemaName}"."${TABLE_HARNESS_TERMINAL_ADMISSIONS}" WHERE session_id = $1
         UNION ALL
         SELECT terminal_result_json, last_error_json
           FROM "${schemaName}"."${TABLE_HARNESS_TERMINAL_INTENTS}" WHERE session_id = $1`,
        [session.id],
      );
    expect(JSON.stringify(await stored())).toContain('private delivery error');

    await harness().deleteSession({
      harnessName: HARNESS,
      sessionId: session.id,
      ifVersion: session.version,
      expectedResourceId: session.resourceId,
      expectedThreadId: session.threadId,
      expectedCreatedAt: session.createdAt,
    });

    const rows = await stored();
    expect(rows).toHaveLength(2);
    expect(JSON.stringify(rows)).not.toContain('private');
    for (const row of rows) {
      expect(row.last_error_json).toBeNull();
      const result = JSON.parse(row.terminal_result_json);
      // The code stays, the message does not, and the result stays valid.
      expect(result.error).toEqual({ code: 'provider_failed', message: HARNESS_TERMINAL_ERROR_MESSAGE_NOT_RETAINED });
      expect(() => canonicalHarnessTerminalResult(result)).not.toThrow();
    }
  });

  it("deletes a session whose intent stores a literal 'null' terminal result (PF-5374)", async () => {
    const session = await createNativeSession(harness(), 'session-null-result');
    const input = admissionFor(session, 'null-result');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);
    expect((await harness().commitTerminalHandoff(commitInput(input, 'null-result'))).status).toBe('committed');
    // Written by an unreleased build, or outside the API.
    await store.db.none(
      `UPDATE "${schemaName}"."${TABLE_HARNESS_TERMINAL_INTENTS}"
          SET terminal_result_json = 'null', projection_json = 'null'
        WHERE session_id = $1`,
      [session.id],
    );

    await expect(
      harness().deleteSession({
        harnessName: HARNESS,
        sessionId: session.id,
        ifVersion: session.version,
        expectedResourceId: session.resourceId,
        expectedThreadId: session.threadId,
        expectedCreatedAt: session.createdAt,
      }),
    ).resolves.toBeUndefined();
    await expect(harness().loadSession({ harnessName: HARNESS, sessionId: session.id })).resolves.toBeNull();
    const intents = await store.db.many<{ terminal_result_json: string; status: string }>(
      `SELECT terminal_result_json, status FROM "${schemaName}"."${TABLE_HARNESS_TERMINAL_INTENTS}" WHERE session_id = $1`,
      [session.id],
    );
    expect(intents).toEqual([{ terminal_result_json: 'null', status: 'fenced' }]);
  });

  it("erases a deleted session id's results kept under another thread scope (PF-5309)", async () => {
    const session = await createNativeSession(harness(), 'session-other-scope');
    await harness().writeMessageResultEvidence({
      harnessName: HARNESS,
      sessionId: session.id,
      resourceId: session.resourceId,
      threadId: 'thread-other-scope',
      signalId: 'signal-other-scope',
      runId: 'run-other-scope',
      status: 'completed',
      result: { text: 'other scope secret' },
      createdAt: Date.now(),
      updatedAt: Date.now(),
    });
    await harness().deleteSession({
      harnessName: HARNESS,
      sessionId: session.id,
      ifVersion: session.version,
      expectedResourceId: session.resourceId,
      expectedThreadId: session.threadId,
      expectedCreatedAt: session.createdAt,
    });
    const kept = await harness().loadMessageResultEvidence({
      harnessName: HARNESS,
      sessionId: session.id,
      resourceId: session.resourceId,
      threadId: 'thread-other-scope',
      signalId: 'signal-other-scope',
    });
    expect(kept).toMatchObject({ status: 'completed', erased: true });
    expect(JSON.stringify(kept)).not.toContain('other scope secret');
  });

  it('round-trips the erased marker of a completed message result (PF-5309)', async () => {
    const session = await createNativeSession(harness(), 'session-erased-roundtrip');
    const input = admissionFor(session, 'erased-roundtrip');
    await harness().writeMessageResultEvidence({
      ...pendingEvidence(input),
      status: 'completed',
      runId: input.runId,
      result: undefined,
      erased: true,
    });
    await expect(
      harness().loadMessageResultEvidence({
        harnessName: HARNESS,
        sessionId: session.id,
        resourceId: session.resourceId,
        threadId: session.threadId,
        signalId: input.signalId,
      }),
    ).resolves.toMatchObject({ status: 'completed', erased: true });
    // An erased completion never stores a result, and a completed record that
    // merely carries the marker code as an error is not read back as erased.
    const both = admissionFor(session, 'erased-with-result');
    await harness().writeMessageResultEvidence({
      ...pendingEvidence(both),
      status: 'completed',
      runId: both.runId,
      result: { text: 'must not be stored' },
      erased: true,
    });
    const stored = await store.db.one<{ result: unknown }>(
      `SELECT result FROM "${schemaName}"."mastra_harness_message_results" WHERE signal_id = $1`,
      [both.signalId],
    );
    expect(stored.result).toBeNull();
    const lookalike = admissionFor(session, 'erased-lookalike');
    await harness().writeMessageResultEvidence({
      ...pendingEvidence(lookalike),
      status: 'completed',
      runId: lookalike.runId,
      result: { text: 'real result' },
      error: { code: 'harness.message_result_erased', message: 'not erased' },
    } as AgentSignalResultEvidence);
    await expect(
      harness().loadMessageResultEvidence({
        harnessName: HARNESS,
        sessionId: session.id,
        resourceId: session.resourceId,
        threadId: session.threadId,
        signalId: lookalike.signalId,
      }),
    ).resolves.toMatchObject({ status: 'completed', result: { text: 'real result' } });
  });

  it('re-acknowledges an intent acked before its session was deleted as a duplicate (PF-5309)', async () => {
    const session = await createNativeSession(harness(), 'session-delete-acked');
    const input = admissionFor(session, 'delete-acked');
    await harness().writeMessageResultEvidence(pendingEvidence(input));
    await harness().admitTerminalHandoff(input);
    expect((await harness().commitTerminalHandoff(commitInput(input, 'delete-acked'))).status).toBe('committed');
    const claimed = await claimFirst(harness(), 'delivery-worker-1', Date.now());
    const identity = claimIdentityOf(claimed, 'delivery-worker-1');
    await expect(harness().ackTerminalIntent(identity)).resolves.toMatchObject({ status: 'acked' });

    await harness().deleteSession({
      harnessName: HARNESS,
      sessionId: session.id,
      ifVersion: session.version,
      expectedResourceId: session.resourceId,
      expectedThreadId: session.threadId,
      expectedCreatedAt: session.createdAt,
    });

    // A consumer retrying its lost ack still gets the duplicate receipt.
    await expect(harness().ackTerminalIntent(identity)).resolves.toMatchObject({ status: 'duplicate' });
  });

  it('reports terminal handoff as unsupported and rejects terminal operations when disabled', async () => {
    const disabledStore = terminalStore('pg-harness-terminal-disabled-store', schemaName, { enabled: false });
    await disabledStore.init();
    try {
      const disabled = disabledStore.stores.harness!;
      expect(disabled.supportsTerminalHandoff).toBe(false);
      const input = admissionFor(
        { id: 'disabled-session', resourceId: 'r', threadId: 't', sessionIncarnation: 'inc' } as SessionRecord,
        'disabled',
      );
      const expected = HarnessTerminalHandoffUnsupportedError;
      await expect(disabled.admitTerminalHandoff(input)).rejects.toBeInstanceOf(expected);
      await expect(
        disabled.loadTerminalAdmission({
          harnessName: HARNESS,
          sessionId: input.sessionId,
          admissionId: input.admissionId,
          executionGrant: input.executionGrant,
        }),
      ).rejects.toBeInstanceOf(expected);
      await expect(
        disabled.loadPendingTerminalAdmission({
          harnessName: HARNESS,
          sessionId: input.sessionId,
          runId: input.runId,
          sessionIncarnation: input.sessionIncarnation,
        }),
      ).rejects.toBeInstanceOf(expected);
      await expect(
        disabled.loadTerminalAdmissionByRun({
          harnessName: HARNESS,
          sessionId: input.sessionId,
          runId: input.runId,
          sessionIncarnation: input.sessionIncarnation,
        }),
      ).rejects.toBeInstanceOf(expected);
      await expect(disabled.commitTerminalHandoff(commitInput(input, 'disabled'))).rejects.toBeInstanceOf(expected);
      await expect(
        disabled.loadTerminalIntent({
          harnessName: HARNESS,
          intentId: harnessTerminalIntentId(harnessTerminalAdmissionId(input)),
        }),
      ).rejects.toBeInstanceOf(expected);
      await expect(
        disabled.claimTerminalIntents({ harnessName: HARNESS, consumerId: 'w-1', limit: 1, now: Date.now() }),
      ).rejects.toBeInstanceOf(expected);
      await expect(disabled.getTerminalQueuePressure({ harnessName: HARNESS })).rejects.toBeInstanceOf(expected);
    } finally {
      await disabledStore.close();
    }
  });
});
