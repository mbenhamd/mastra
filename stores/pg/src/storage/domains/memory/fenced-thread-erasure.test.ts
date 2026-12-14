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

    // Concurrent observation before saveMessages triggers ObservationalMemorySourceWriteConflictError when requireUnobserved is true.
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
          requireUnobserved: true,
        },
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
});
