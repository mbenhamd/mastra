import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import type { MemoryStorage, RunFence, RunFenceScope } from '@mastra/core/storage';
import {
  isRunFenceConflictError,
  ObservationalMemorySourceWriteConflictError,
  setRunFenceContext,
} from '@mastra/core/storage';
import { Pool } from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { PostgresStore } from '../../index';
import { connectionString, TEST_CONFIG } from '../../test-utils';

describe('PostgreSQL MemoryPG PF-4802 fenced OM init/retraction/deleteThread and conditional thread erasure', () => {
  const schemaName = `pf4802_mem_${Date.now()}_${Math.floor(Math.random() * 1e6)}`;
  const scopes = new AsyncLocalStorage<RunFenceScope | undefined>();
  const fenceContext = setRunFenceContext({ current: () => scopes.getStore(), run: (s, f) => scopes.run(s, f) });
  const inFence = <T>(store: object, fence: RunFence, fn: () => T): T =>
    fenceContext.run({ fenceFor: target => (target === store ? fence : undefined) }, fn);

  let storeA: PostgresStore;
  let storeB: PostgresStore;
  let memoryA: MemoryStorage;
  let memoryB: MemoryStorage;
  let pool: Pool;

  beforeAll(async () => {
    pool = new Pool({ connectionString });
    storeA = new PostgresStore({ ...TEST_CONFIG, id: 'pf4802-mem-a', schemaName });
    storeB = new PostgresStore({ ...TEST_CONFIG, id: 'pf4802-mem-b', schemaName });
    await storeA.init();
    await storeB.init();
    memoryA = (await storeA.getStore('memory'))!;
    memoryB = (await storeB.getStore('memory'))!;
  });

  afterAll(async () => {
    await Promise.all([storeA, storeB].map(store => store?.close().catch(() => {})));
    await pool.query(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`);
    await pool.end();
  });

  it('rejects stale run fences in initializeObservationalMemory, retractObservationalMemory, and deleteThread', async () => {
    const runId = `run-${randomUUID()}`;
    const fenceA: RunFence = { runId, generation: 1, ownerId: 'owner-a' };
    const fenceB: RunFence = { runId, generation: 2, ownerId: 'owner-b' };
    const resourceId = `res-${randomUUID()}`;
    const threadId = `thr-${randomUUID()}`;

    expect(await memoryA.raiseRunFence(fenceA)).toBe(true);
    await memoryA.saveThread({
      thread: { id: threadId, resourceId, title: 'seed', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
      fence: fenceA,
    });
    const omRecord = await inFence(memoryA, fenceA, () =>
      memoryA.initializeObservationalMemory({ threadId, resourceId, scope: 'thread', config: {} }),
    );
    expect(omRecord.threadId).toBe(threadId);

    // Owner B takes over the fence.
    expect(await memoryB.raiseRunFence(fenceB)).toBe(true);

    // Stale initializeObservationalMemory (ambient & explicit) fails with RunFenceConflictError.
    const initErr = await inFence(memoryA, fenceA, () =>
      memoryA.initializeObservationalMemory({
        threadId: `thr-stale-${randomUUID()}`,
        resourceId,
        scope: 'thread',
        config: {},
      }),
    ).catch((e: unknown) => e);
    expect(isRunFenceConflictError(initErr)).toBe(true);

    // Stale retractObservationalMemory fails with RunFenceConflictError and leaves OM intact.
    const retractErr = await inFence(memoryA, fenceA, () =>
      memoryA.retractObservationalMemory({ threadId, resourceId }),
    ).catch((e: unknown) => e);
    expect(isRunFenceConflictError(retractErr)).toBe(true);
    await expect(memoryB.getObservationalMemory(threadId, resourceId)).resolves.toMatchObject({ id: omRecord.id });

    // Stale deleteThread fails with RunFenceConflictError and leaves thread intact.
    const deleteErr = await inFence(memoryA, fenceA, () => memoryA.deleteThread({ threadId })).catch((e: unknown) => e);
    expect(isRunFenceConflictError(deleteErr)).toBe(true);
    await expect(memoryB.getThreadById({ threadId })).resolves.toMatchObject({ id: threadId });

    // Current fenceB succeeds.
    await memoryB.deleteThread({ threadId, fence: fenceB });
    await expect(memoryB.getThreadById({ threadId })).resolves.toBeNull();
  });

  it('atomically resets observed thread OM cursor while preserving resource WM, resource OM, and thread WM, and enforces requireUnobserved', async () => {
    const runId = `run-${randomUUID()}`;
    const fenceA: RunFence = { runId, generation: 1, ownerId: 'owner-a' };
    const fenceB: RunFence = { runId, generation: 2, ownerId: 'owner-b' };
    const resourceId = `res-${randomUUID()}`;
    const threadId = `thr-${randomUUID()}`;

    await memoryA.raiseRunFence(fenceA);
    await memoryA.saveResource({
      resource: {
        id: resourceId,
        workingMemory: '# Resource WM\n- Fact from another thread',
        metadata: {},
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    });
    const resourceOm = await memoryA.initializeObservationalMemory({
      threadId: null,
      resourceId,
      scope: 'resource',
      config: { _managedWorkingMemoryScope: 'resource' },
    });
    await memoryA.saveThread({
      thread: {
        id: threadId,
        resourceId,
        title: 'Derived Title',
        metadata: {
          workingMemory: '# Thread WM\n- Keep me',
          mastra: { om: { threadTitle: 'Derived Title' } },
        },
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    });
    const observedOm = await memoryA.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: { _managedWorkingMemoryScope: 'resource' },
    });
    await memoryA.updateActiveObservations({
      id: observedOm.id,
      observations: 'Observed newer native turn',
      tokenCount: 12,
      lastObservedAt: new Date('2026-10-01T12:00:00Z'),
    });
    const beforeReset = await memoryA.getObservationalMemory(threadId, resourceId);
    expect(beforeReset?.lastObservedAt).toBeInstanceOf(Date);

    // Atomic cursor reset under fenceA replaces the thread OM record without touching resource WM/OM or thread WM.
    const freshOm = await inFence(memoryA, fenceA, () =>
      memoryA.initializeObservationalMemory({
        threadId,
        resourceId,
        scope: 'thread',
        config: { _managedWorkingMemoryScope: 'resource' },
        resetObservedThreadCursor: true,
      }),
    );
    expect(freshOm.id).not.toBe(observedOm.id);
    expect(freshOm.lastObservedAt).toBeUndefined();
    await expect(memoryA.getObservationalMemory(threadId, resourceId)).resolves.toMatchObject({
      id: freshOm.id,
      lastObservedAt: undefined,
    });
    await expect(memoryA.getResourceById({ resourceId })).resolves.toMatchObject({
      workingMemory: '# Resource WM\n- Fact from another thread',
    });
    await expect(memoryA.getObservationalMemory(null, resourceId)).resolves.toMatchObject({ id: resourceOm.id });
    const threadAfterReset = await memoryA.getThreadById({ threadId });
    expect(threadAfterReset?.title).toBe('');
    expect(threadAfterReset?.metadata?.workingMemory).toBe('# Thread WM\n- Keep me');
    expect((threadAfterReset?.metadata?.mastra as Record<string, unknown> | undefined)?.om).toBeUndefined();

    // Concurrent observation before saveMessages triggers ObservationalMemorySourceWriteConflictError when requireUnobservedObservationalMemory is true.
    await memoryB.updateActiveObservations({
      id: freshOm.id,
      observations: 'Concurrent observer advanced cursor',
      tokenCount: 8,
      lastObservedAt: new Date('2026-10-01T13:00:00Z'),
    });
    await expect(
      memoryA.saveMessages({
        messages: [
          {
            id: `msg-${randomUUID()}`,
            threadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: new Date('2026-09-01T00:00:00Z'),
            content: { format: 2, parts: [{ type: 'text', text: 'legacy message' }] },
          },
        ],
        observationalMemorySourceWriteGuard: {
          recordId: freshOm.id,
          threadId,
          resourceId,
        },
        requireUnobservedObservationalMemory: true,
        fence: fenceA,
      }),
    ).rejects.toThrow(ObservationalMemorySourceWriteConflictError);

    // Stale fenceA cannot reset the cursor once fenceB takes over.
    await memoryB.raiseRunFence(fenceB);
    const staleResetErr = await memoryA
      .initializeObservationalMemory({
        threadId,
        resourceId,
        scope: 'thread',
        config: {},
        resetObservedThreadCursor: true,
        fence: fenceA,
      })
      .catch((e: unknown) => e);
    expect(isRunFenceConflictError(staleResetErr)).toBe(true);
    await expect(memoryB.getObservationalMemory(threadId, resourceId)).resolves.toMatchObject({ id: freshOm.id });
  });

  it('executes eraseThreadConditionally atomically across delete-messages, contaminated OM retraction, ceiling, and full thread erasure', async () => {
    expect(memoryA.supportsConditionalThreadErasure).toBe(true);
    const runId = `seed:${randomUUID()}`;
    const fence1: RunFence = { runId, generation: 1, ownerId: 'owner-1' };
    const fence2: RunFence = { runId, generation: 2, ownerId: 'owner-2' };
    const resourceId = `res-${randomUUID()}`;
    const threadId = `thr-${randomUUID()}`;

    await memoryA.raiseRunFence(fence1);
    await memoryA.saveResource({
      resource: {
        id: resourceId,
        workingMemory: '# Keep Resource WM',
        metadata: {},
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    });
    await memoryA.saveThread({
      thread: {
        id: threadId,
        resourceId,
        title: 'Imported',
        metadata: { papersflowImportedContinuation: { version: 1, seedExecutionFence: '1' } },
        createdAt: new Date(),
        updatedAt: new Date(),
      },
      fence: fence1,
    });
    const om = await memoryA.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: { _managedWorkingMemoryScope: 'resource' },
      fence: fence1,
    });
    const seedMsgId = `seed-${randomUUID()}`;
    const nativeMsgId = `native-${randomUUID()}`;
    await memoryA.saveMessages({
      messages: [
        {
          id: seedMsgId,
          threadId,
          resourceId,
          role: 'user',
          type: 'v2',
          createdAt: new Date('2026-01-01T00:00:00Z'),
          content: { format: 2, parts: [{ type: 'text', text: 'seeded' }], metadata: { papersflowImportedSeed: true } },
        },
        {
          id: nativeMsgId,
          threadId,
          resourceId,
          role: 'user',
          type: 'v2',
          createdAt: new Date('2026-01-02T00:00:00Z'),
          content: { format: 2, parts: [{ type: 'text', text: 'native' }] },
        },
      ],
      fence: fence1,
    });

    // Wrong resourceId is rejected before decide runs.
    await expect(
      memoryA.eraseThreadConditionally({
        threadId,
        resourceId: 'wrong-resource',
        fence: fence1,
        decide: () => ({ action: 'noop' }),
      }),
    ).rejects.toThrow(ObservationalMemorySourceWriteConflictError);

    // Full erase-thread refuses when non-deleted messages remain.
    await expect(
      memoryA.eraseThreadConditionally({
        threadId,
        resourceId,
        fence: fence1,
        decide: () => ({ action: 'erase-thread', deleteMessageIds: [seedMsgId] }),
      }),
    ).rejects.toThrow(/non-deleted messages remain/);

    // Selective delete-messages keeps native message, thread row, OM, and resource WM intact.
    const selective = await memoryA.eraseThreadConditionally({
      threadId,
      resourceId,
      fence: fence1,
      decide: ({ messages, observationalMemory }) => {
        expect(observationalMemory).toEqual({ exists: true, hasObservedCursor: false });
        return {
          action: 'delete-messages',
          deleteMessageIds: messages.filter(m => m.id === seedMsgId).map(m => m.id),
        };
      },
    });
    expect(selective).toEqual({
      deletedThread: false,
      deletedMessageIds: [seedMsgId],
      clearedScopes: [],
      clearedResourceWorkingMemory: false,
      clearedThreadMetadata: false,
    });
    expect((await memoryA.listMessages({ threadId })).messages.map(m => m.id)).toEqual([nativeMsgId]);
    await expect(memoryA.getObservationalMemory(threadId, resourceId)).resolves.toMatchObject({ id: om.id });
    await expect(memoryA.getResourceById({ resourceId })).resolves.toMatchObject({
      workingMemory: '# Keep Resource WM',
    });

    // Advance OM cursor and verify snapshot exposes hasObservedCursor: true + fenceCeiling blocks once fence2 rises.
    await memoryA.updateActiveObservations({
      id: om.id,
      observations: 'Observed',
      tokenCount: 5,
      lastObservedAt: new Date('2026-01-03T00:00:00Z'),
    });
    await memoryB.raiseRunFence(fence2);
    const ceilingErr = await memoryA
      .eraseThreadConditionally({
        threadId,
        resourceId,
        fenceCeiling: { runId, maxGeneration: 1 },
        decide: () => ({ action: 'erase-thread', deleteMessageIds: [nativeMsgId] }),
      })
      .catch((e: unknown) => e);
    expect(isRunFenceConflictError(ceilingErr)).toBe(true);

    // Caller error inside decide propagates unwrapped and rolls back cleanly.
    await expect(
      memoryB.eraseThreadConditionally({
        threadId,
        resourceId,
        fence: fence2,
        decide: ({ observationalMemory }) => {
          expect(observationalMemory).toEqual({ exists: true, hasObservedCursor: true });
          throw new Error('doxa_imported_thread_seed_recovery_superseded');
        },
      }),
    ).rejects.toThrow('doxa_imported_thread_seed_recovery_superseded');
    await expect(memoryB.getThreadById({ threadId })).resolves.not.toBeNull();

    // Full erase-thread under fence2 deletes remaining message, thread OM, and thread row while preserving resource WM.
    const erased = await memoryB.eraseThreadConditionally({
      threadId,
      resourceId,
      fence: fence2,
      decide: ({ messages }) => ({ action: 'erase-thread', deleteMessageIds: messages.map(m => m.id) }),
    });
    expect(erased).toEqual({
      deletedThread: true,
      deletedMessageIds: [nativeMsgId],
      clearedScopes: ['thread'],
      clearedResourceWorkingMemory: false,
      clearedThreadMetadata: false,
    });
    await expect(memoryB.getThreadById({ threadId })).resolves.toBeNull();
    await expect(memoryB.getObservationalMemory(threadId, resourceId)).resolves.toBeNull();
    await expect(memoryB.getResourceById({ resourceId })).resolves.toMatchObject({
      workingMemory: '# Keep Resource WM',
    });
  });

  it('rejects empty threadId, async/invalid decide results, fences working-memory thread mutations, and serializes missing-row fenceCeiling with raiseRunFence', async () => {
    expect(memoryA.supportsFencedThreadLifecycle).toBe(true);
    const resourceId = `res-hard-${randomUUID()}`;
    const threadId = `thr-hard-${randomUUID()}`;
    const resourceOm = await memoryA.initializeObservationalMemory({
      threadId: null,
      resourceId,
      scope: 'resource',
      config: {},
    });

    await expect(
      memoryA.eraseThreadConditionally({
        threadId: '',
        resourceId,
        decide: () => ({ action: 'erase-thread', deleteMessageIds: [] }),
      }),
    ).rejects.toThrow(/non-empty threadId/);
    await expect(memoryA.getObservationalMemory(null, resourceId)).resolves.toMatchObject({ id: resourceOm.id });

    await memoryA.saveThread({
      thread: { id: threadId, resourceId, title: 'Keep', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
    });
    await expect(
      memoryA.eraseThreadConditionally({
        threadId,
        resourceId,
        decide: (async () => ({ action: 'noop' })) as unknown as () => { action: 'noop' },
      }),
    ).rejects.toThrow(/synchronously return a decision object/);
    await expect(
      memoryA.eraseThreadConditionally({
        threadId,
        resourceId,
        decide: () => ({ action: 'invalid' as 'noop' }),
      }),
    ).rejects.toThrow(/invalid action/);
    // Invalid decide return throws unwrapped Error (matching InMemory parity), and empty fenceCeiling.runId is rejected.
    const invalidDecisionErr = await memoryA
      .eraseThreadConditionally({
        threadId,
        resourceId,
        decide: () => ({ action: 'invalid' as 'noop' }),
      })
      .catch((e: unknown) => e);
    expect(invalidDecisionErr).toBeInstanceOf(Error);
    expect((invalidDecisionErr as Error).name).toBe('Error');
    expect((invalidDecisionErr as Error).message).toMatch(/invalid action/);

    const emptyCeilingErr = await memoryA
      .eraseThreadConditionally({
        threadId,
        resourceId,
        fenceCeiling: { runId: '  ', maxGeneration: 1 },
        decide: () => ({ action: 'noop' }),
      })
      .catch((e: unknown) => e);
    expect(isRunFenceConflictError(emptyCeilingErr)).toBe(true);

    // Mutable input getters on initializeObservationalMemory cannot diverge after initial validation.
    const mutableThreadId = `thr-mut-input-${randomUUID()}`;
    let reads = 0;
    const mutableInput = {
      get threadId() {
        reads += 1;
        return reads === 1 ? mutableThreadId : '';
      },
      resourceId,
      scope: 'thread' as const,
      config: {},
      resetObservedThreadCursor: true,
    };
    const stableOm = await memoryA.initializeObservationalMemory(mutableInput);
    expect(stableOm.threadId).toBe(mutableThreadId);
    expect(reads).toBe(1);
    expect(memoryA.supportsObservationalMemoryThreadCursorReset).toBe(true);

    await expect(memoryA.getThreadById({ threadId })).resolves.not.toBeNull();

    // Unrelated runId on fenceCeiling does not compare against a different fence's generation.
    const runA = `run-a-${randomUUID()}`;
    const runB = `run-b-${randomUUID()}`;
    const fenceRunA: RunFence = { runId: runA, generation: 5, ownerId: 'owner-a' };
    await memoryA.raiseRunFence(fenceRunA);
    await expect(
      memoryA.eraseThreadConditionally({
        threadId,
        resourceId,
        fence: fenceRunA,
        fenceCeiling: { runId: runB, maxGeneration: 1 },
        decide: () => ({ action: 'noop' }),
      }),
    ).resolves.toMatchObject({ deletedThread: false });

    // Ambient run fence blocks stale mutateThreadWithWorkingMemory.
    const runWm = `run-wm-${randomUUID()}`;
    const fenceWm1: RunFence = { runId: runWm, generation: 1, ownerId: 'owner-1' };
    const fenceWm2: RunFence = { runId: runWm, generation: 2, ownerId: 'owner-2' };
    await memoryA.raiseRunFence(fenceWm1);
    await memoryB.raiseRunFence(fenceWm2);
    const wmErr = await inFence(memoryA, fenceWm1, () =>
      memoryA.mutateThreadWithWorkingMemory({
        mutation: {
          type: 'save',
          thread: {
            id: `thr-wm-${randomUUID()}`,
            resourceId,
            title: 'stale',
            metadata: {},
            createdAt: new Date(),
            updatedAt: new Date(),
          },
        },
        workingMemory: { type: 'require-ungoverned' },
      }),
    ).catch((e: unknown) => e);
    expect(isRunFenceConflictError(wmErr)).toBe(true);

    // Missing-row fenceCeiling serializes with concurrent raiseRunFence via advisory lock.
    const missingRunId = `run-missing-${randomUUID()}`;
    const blocker = await pool.connect();
    try {
      await blocker.query('BEGIN');
      await blocker.query(`SELECT 1 FROM "${schemaName}"."mastra_threads" WHERE id = $1 FOR UPDATE`, [threadId]);

      let raiseSettled = false;
      const erasurePromise = memoryA.eraseThreadConditionally({
        threadId,
        resourceId,
        fenceCeiling: { runId: missingRunId, maxGeneration: 1 },
        decide: () => ({ action: 'noop' }),
      });

      // Wait until erasure holds the missing-row fence advisory lock and blocks on the thread row lock.
      const deadline = Date.now() + 5000;
      let blockedOnThread = false;
      while (Date.now() < deadline) {
        const { rows } = await pool.query<{ count: string }>(
          `SELECT count(*)::text AS count FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%mastra_threads%'`,
        );
        if (Number(rows[0]?.count ?? 0) > 0) {
          blockedOnThread = true;
          break;
        }
        await new Promise(resolve => setTimeout(resolve, 20));
      }
      expect(blockedOnThread).toBe(true);

      const raisePromise = memoryB
        .raiseRunFence({ runId: missingRunId, generation: 2, ownerId: 'owner-2' })
        .finally(() => {
          raiseSettled = true;
        });

      await new Promise(resolve => setTimeout(resolve, 100));
      // raiseRunFence must stay blocked until eraseThreadConditionally commits.
      expect(raiseSettled).toBe(false);

      await blocker.query('ROLLBACK');
      await expect(erasurePromise).resolves.toMatchObject({ deletedThread: false });
      await expect(raisePromise).resolves.toBe(true);
    } finally {
      await blocker.query('ROLLBACK').catch(() => {});
      blocker.release();
    }

    // Buffered chunks and in-progress observation flags are treated as observation activity in PG.
    const actThreadId = `thr-pg-activity-${randomUUID()}`;
    const actNow = new Date();
    await memoryA.saveThread({
      thread: {
        id: actThreadId,
        resourceId,
        title: 'PG Activity',
        metadata: {},
        createdAt: actNow,
        updatedAt: actNow,
      },
    });
    const actOm1 = await memoryA.initializeObservationalMemory({
      threadId: actThreadId,
      resourceId,
      scope: 'thread',
      config: {},
    });
    await memoryA.setObservingFlag(actOm1.id, true);
    await expect(
      memoryA.saveMessages({
        messages: [
          {
            id: `msg-pg-obs-${randomUUID()}`,
            threadId: actThreadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: new Date(actNow.getTime() - 10_000),
            content: { format: 2, parts: [{ type: 'text', text: 'pg observing backfill' }] },
          },
        ],
        observationalMemorySourceWriteGuard: { recordId: actOm1.id, threadId: actThreadId, resourceId },
        requireUnobservedObservationalMemory: true,
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);

    const actOm2 = await memoryA.initializeObservationalMemory({
      threadId: actThreadId,
      resourceId,
      scope: 'thread',
      config: {},
      resetObservedThreadCursor: true,
    });
    expect(actOm2.id).not.toBe(actOm1.id);

    await memoryA.appendBufferedObservations({
      id: actOm2.id,
      chunk: {
        cycleId: `cyc-${randomUUID()}`,
        observations: 'PG buffered obs',
        tokenCount: 4,
        messageIds: ['m1'],
        messageTokens: 8,
        lastObservedAt: actNow,
      },
      lastBufferedAtTime: actNow,
    });
    await expect(
      memoryA.saveMessages({
        messages: [
          {
            id: `msg-pg-buf-${randomUUID()}`,
            threadId: actThreadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: new Date(actNow.getTime() - 10_000),
            content: { format: 2, parts: [{ type: 'text', text: 'pg buffered backfill' }] },
          },
        ],
        observationalMemorySourceWriteGuard: { recordId: actOm2.id, threadId: actThreadId, resourceId },
        requireUnobservedObservationalMemory: true,
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);

    const actOm3 = await memoryA.initializeObservationalMemory({
      threadId: actThreadId,
      resourceId,
      scope: 'thread',
      config: {},
      resetObservedThreadCursor: true,
    });
    expect(actOm3.id).not.toBe(actOm2.id);
    expect(actOm3.bufferedObservationChunks ?? []).toHaveLength(0);

    // retractObservationalMemory single-reads managedWorkingMemoryScope and snapshots sourceWriteSuccessor.
    let scopeReads = 0;
    let successorReads = 0;
    const successorId = `succ-${randomUUID()}`;
    const retractResult = await memoryA.retractObservationalMemory({
      resourceId,
      threadId: actThreadId,
      get managedWorkingMemoryScope() {
        scopeReads += 1;
        return undefined;
      },
      get sourceWriteSuccessor() {
        successorReads += 1;
        return {
          successorRecordId: successorId,
          predecessor: { recordId: actOm3.id, threadId: actThreadId, resourceId },
        };
      },
    });
    expect(scopeReads).toBe(1);
    expect(successorReads).toBe(1);
    expect(retractResult.sourceWriteGuard?.recordId).toBe(successorId);

    // Malformed sourceWriteSuccessor (null predecessor) fails closed without deleting OM.
    await expect(
      memoryA.retractObservationalMemory({
        resourceId,
        threadId: actThreadId,
        sourceWriteSuccessor: { successorRecordId: 'bad-pg-succ', predecessor: null as any },
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);
    expect((await memoryA.getObservationalMemory(actThreadId, resourceId))?.id).toBe(successorId);

    // resetObservedThreadCursor rotates even a pristine record and strips OM markers from stored messages in PG.
    const markerMsgId = `msg-pg-marker-${randomUUID()}`;
    await memoryA.saveMessages({
      messages: [
        {
          id: markerMsgId,
          threadId: actThreadId,
          resourceId,
          role: 'assistant',
          type: 'v2',
          createdAt: actNow,
          content: {
            format: 2,
            parts: [
              { type: 'text', text: 'PG assistant text' },
              {
                type: 'data-om-observation-end',
                data: { cycleId: 'c-pg', operationType: 'observation', recordId: successorId },
              } as any,
            ],
          },
        },
      ],
    });
    const rotatedOm = await memoryA.initializeObservationalMemory({
      threadId: actThreadId,
      resourceId,
      scope: 'thread',
      config: {},
      resetObservedThreadCursor: true,
    });
    expect(rotatedOm.id).not.toBe(successorId);
    const cleanedPgMsgs = await memoryA.listMessagesById({ messageIds: [markerMsgId] });
    expect(cleanedPgMsgs.messages[0]?.content.parts).toEqual([{ type: 'text', text: 'PG assistant text' }]);

    // Unrelated table whose name matches unescaped LIKE wildcard (`memoryxmessages2`) is untouched by erasure.
    await pool.query(`CREATE TABLE "${schemaName}"."memoryxmessages2" (id text primary key, note text)`);
    await pool.query(`INSERT INTO "${schemaName}"."memoryxmessages2" (id, note) VALUES ('keep-1', 'unrelated')`);
    const wildThreadId = `thr-wild-${randomUUID()}`;
    await memoryA.saveThread({
      thread: { id: wildThreadId, resourceId, title: 'Wild', metadata: {}, createdAt: actNow, updatedAt: actNow },
    });
    await expect(
      memoryA.eraseThreadConditionally({
        threadId: wildThreadId,
        resourceId,
        decide: () => ({ action: 'erase-thread', deleteMessageIds: [] }),
      }),
    ).resolves.toMatchObject({ deletedThread: true });
    const wildRows = await pool.query<{ id: string }>(`SELECT id FROM "${schemaName}"."memoryxmessages2"`);
    expect(wildRows.rows).toEqual([{ id: 'keep-1' }]);

    // Concurrent setObservingFlag owners in PG do not clear each other's activity flag.
    await memoryA.setObservingFlag(rotatedOm.id, true, 'pg-owner-a');
    await memoryB.setObservingFlag(rotatedOm.id, true, 'pg-owner-b');
    await memoryB.setObservingFlag(rotatedOm.id, false, 'pg-owner-b');
    expect((await memoryA.getObservationalMemory(actThreadId, resourceId))?.isObserving).toBe(true);
    await memoryA.setObservingFlag(rotatedOm.id, false, 'pg-owner-a');
    expect((await memoryA.getObservationalMemory(actThreadId, resourceId))?.isObserving).toBe(false);

    // Guarded updateMessages in PG rejects moving a message from another thread into the guarded thread.
    const foreignThreadId = `thr-foreign-${randomUUID()}`;
    const foreignMsgId = `msg-foreign-${randomUUID()}`;
    await memoryA.saveThread({
      thread: { id: foreignThreadId, resourceId, title: 'Foreign', metadata: {}, createdAt: actNow, updatedAt: actNow },
    });
    await memoryA.saveMessages({
      messages: [
        {
          id: foreignMsgId,
          threadId: foreignThreadId,
          resourceId,
          role: 'user',
          type: 'v2',
          createdAt: actNow,
          content: { format: 2, parts: [{ type: 'text', text: 'foreign msg' }] },
        },
      ],
    });
    await expect(
      memoryA.updateMessages({
        messages: [{ id: foreignMsgId, threadId: actThreadId, resourceId }],
        observationalMemorySourceWriteGuard: { recordId: rotatedOm.id, threadId: actThreadId, resourceId },
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);

    // resetObservedThreadCursor clears thread metadata.mastra.om in PG even when no OM row exists.
    const noOmThreadId = `thr-no-om-meta-${randomUUID()}`;
    await memoryA.saveThread({
      thread: {
        id: noOmThreadId,
        resourceId,
        title: 'Stale OM Title',
        metadata: {
          mastra: {
            om: {
              threadTitle: 'Stale OM Title',
              lastObservedMessageCursor: { id: 'old-msg', createdAt: actNow.toISOString() },
            },
          },
        },
        createdAt: actNow,
        updatedAt: actNow,
      },
    });
    await memoryA.initializeObservationalMemory({
      threadId: noOmThreadId,
      resourceId,
      scope: 'thread',
      config: {},
      resetObservedThreadCursor: true,
    });
    const cleanedNoOmThread = await memoryA.getThreadById({ threadId: noOmThreadId });
    expect((cleanedNoOmThread?.metadata as any)?.mastra?.om).toBeUndefined();

    // Ordinary typed updateMessages in PG preserves content.metadata (such as mastra.sealed);
    // wholesale replacement happens only when replaceContent=true.
    const metaMsgId = `msg-pg-meta-${randomUUID()}`;
    await memoryA.saveMessages({
      messages: [
        {
          id: metaMsgId,
          threadId: actThreadId,
          resourceId,
          role: 'assistant',
          type: 'v2',
          createdAt: actNow,
          content: {
            format: 2,
            parts: [{ type: 'text', text: 'original' }],
            metadata: { mastra: { sealed: true }, providerMetadata: { drop: 'me' } },
          },
        },
      ],
    });
    await memoryA.updateMessages({
      messages: [{ id: metaMsgId, content: { format: 2, parts: [{ type: 'text', text: 'edited' }] } }],
    });
    const afterNormalPgEdit = (await memoryA.listMessagesById({ messageIds: [metaMsgId] })).messages[0];
    expect((afterNormalPgEdit?.content.metadata as any)?.mastra?.sealed).toBe(true);
    expect((afterNormalPgEdit?.content.metadata as any)?.providerMetadata).toEqual({ drop: 'me' });

    await memoryA.updateMessages({
      messages: [{ id: metaMsgId, content: { format: 2, parts: [{ type: 'text', text: 'filtered' }] } }],
      replaceContent: true,
    });
    const afterReplacePg = (await memoryA.listMessagesById({ messageIds: [metaMsgId] })).messages[0];
    expect(afterReplacePg?.content.metadata).toBeUndefined();

    // Reflection rollover in PG drops _observingOwners so a subsequent observer release clears isObserving.
    const pgReflOm = await memoryA.getObservationalMemory(noOmThreadId, resourceId);
    expect(pgReflOm).not.toBeNull();
    await memoryA.setObservingFlag(pgReflOm!.id, true, 'pg-obs-1');
    const pgReflGen = await memoryA.createReflectionGeneration({
      currentRecord: pgReflOm!,
      reflection: 'pg reflection',
      tokenCount: 12,
    });
    expect(pgReflGen.isObserving).toBe(false);
    expect((pgReflGen.metadata as any)?._observingOwners).toBeUndefined();
    await memoryA.setObservingFlag(pgReflGen.id, true, 'pg-obs-2');
    await memoryA.setObservingFlag(pgReflGen.id, false, 'pg-obs-2');
    expect((await memoryA.getObservationalMemory(noOmThreadId, resourceId))?.isObserving).toBe(false);

    // updateMessages rejects unsupported raw snake_case columns (e.g. thread_id) to prevent guard bypass.
    await expect(
      memoryA.updateMessages({
        messages: [{ id: metaMsgId, thread_id: foreignThreadId } as any],
        observationalMemorySourceWriteGuard: { recordId: rotatedOm.id, threadId: actThreadId, resourceId },
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);

    // resetObservedThreadCursor preserves title when metadata.mastra.om.titlePinned is true.
    const pinnedThreadId = `thr-pinned-${randomUUID()}`;
    await memoryA.saveThread({
      thread: {
        id: pinnedThreadId,
        resourceId,
        title: 'User Pinned Title',
        metadata: {
          mastra: {
            om: {
              threadTitle: 'User Pinned Title',
              titlePinned: true,
            },
          },
        },
        createdAt: actNow,
        updatedAt: actNow,
      },
    });
    const pinnedOm = await memoryA.initializeObservationalMemory({
      threadId: pinnedThreadId,
      resourceId,
      scope: 'thread',
      config: {},
      resetObservedThreadCursor: true,
    });
    const afterPinnedReset = await memoryA.getThreadById({ threadId: pinnedThreadId });
    expect(afterPinnedReset?.title).toBe('User Pinned Title');
    expect((afterPinnedReset?.metadata as any)?.mastra?.om).toBeUndefined();

    // requireUnobservedObservationalMemory rejects a record with bufferedReflection populated.
    await memoryA.updateBufferedReflection({
      id: pinnedOm.id,
      reflection: 'Buffered PG reflection',
      tokenCount: 5,
      inputTokenCount: 10,
      reflectedObservationLineCount: 1,
    });
    await expect(
      memoryA.saveMessages({
        messages: [
          {
            id: `msg-pg-bufrefl-${randomUUID()}`,
            threadId: pinnedThreadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: actNow,
            content: { format: 2, parts: [{ type: 'text', text: 'blocked by bufferedReflection' }] },
          },
        ],
        observationalMemorySourceWriteGuard: { recordId: pinnedOm.id, threadId: pinnedThreadId, resourceId },
        requireUnobservedObservationalMemory: true,
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);

    // eraseThreadConditionally delete-messages removes matching vectors in the same transaction.
    await pool.query(
      `CREATE TABLE IF NOT EXISTS "${schemaName}"."memory_messages_testvec" (id text primary key, metadata jsonb)`,
    );
    const vecKeepId = `msg-vec-keep-${randomUUID()}`;
    const vecDropId = `msg-vec-drop-${randomUUID()}`;
    const vecThreadId = `thr-vec-${randomUUID()}`;
    await memoryA.saveThread({
      thread: { id: vecThreadId, resourceId, title: 'Vec', metadata: {}, createdAt: actNow, updatedAt: actNow },
    });
    await memoryA.saveMessages({
      messages: [vecKeepId, vecDropId].map(id => ({
        id,
        threadId: vecThreadId,
        resourceId,
        role: 'user' as const,
        type: 'v2' as const,
        createdAt: actNow,
        content: { format: 2, parts: [{ type: 'text', text: id }] },
      })),
    });
    await pool.query(
      `INSERT INTO "${schemaName}"."memory_messages_testvec" (id, metadata) VALUES ($1, $2::jsonb), ($3, $4::jsonb)`,
      ['v-keep', JSON.stringify({ message_id: vecKeepId }), 'v-drop', JSON.stringify({ message_id: vecDropId })],
    );
    await expect(
      memoryA.eraseThreadConditionally({
        threadId: vecThreadId,
        resourceId,
        decide: () => ({ action: 'delete-messages', deleteMessageIds: [vecDropId] }),
      }),
    ).resolves.toMatchObject({ deletedThread: false, deletedMessageIds: [vecDropId] });
    const remainingVecs = await pool.query<{ id: string }>(
      `SELECT id FROM "${schemaName}"."memory_messages_testvec" ORDER BY id`,
    );
    expect(remainingVecs.rows).toEqual([{ id: 'v-keep' }]);
  });
});
