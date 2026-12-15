/**
 * A cycle that started before its record was cleared must not commit into the record created
 * afterwards. Clearing (`om.clear`, `Memory.deleteThread`) deletes every generation of the
 * thread/resource; if the thread is used again, a new, unrelated record takes its place. The
 * cycle's observations come from the cleared messages, so committing them there would bring
 * deleted content back.
 */
import { randomUUID } from 'node:crypto';

import type { MastraDBMessage } from '@mastra/core/agent';
import { MessageList } from '@mastra/core/agent';
import { InMemoryDB, InMemoryMemory, ObservationalMemorySourceWriteConflictError } from '@mastra/core/storage';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { BufferingCoordinator } from '../buffering-coordinator';
import { ObservationTurn } from '../observation-turn/index';
import { ObservationalMemory } from '../observational-memory';

const DELETED_FACT = 'DELETED_PRIVATE_FACT_41c2';

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>(r => {
    resolve = r;
  });
  return { promise, resolve };
}

describe('a cycle that spans a clear', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  for (const scope of ['thread', 'resource'] as const) {
    for (const operation of ['buffer', 'observe'] as const) {
      if (scope === 'resource' && operation === 'buffer') continue;
      for (const generation of [0, 1]) {
        it(`${scope} ${operation} started on generation ${generation} does not commit into the recreated record`, async () => {
          const storage = new InMemoryMemory({ db: new InMemoryDB() });
          const threadId = randomUUID();
          const resourceId = randomUUID();
          const t0 = new Date(Date.now() - 60_000);
          await storage.saveThread({
            thread: { id: threadId, resourceId, title: 'old', createdAt: t0, updatedAt: t0 },
          });
          const om = new ObservationalMemory({
            storage,
            scope,
            observation: {
              model: 'openai/gpt-4o-mini',
              messageTokens: 1000,
              bufferTokens: scope === 'thread' ? 200 : false,
            },
            reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
          });

          const initial = await om.getOrCreateRecord(threadId, resourceId);
          await storage.updateActiveObservations({
            id: initial.id,
            observations: 'OLD_CONTEXT',
            tokenCount: 10,
            lastObservedAt: t0,
          });
          if (generation === 1) {
            await storage.createReflectionGeneration({
              currentRecord: structuredClone(await storage.getObservationalMemory(initial.threadId, resourceId))!,
              reflection: 'OLD_REFLECTED_CONTEXT',
              tokenCount: 10,
            });
          }
          const origin = (await storage.getObservationalMemory(initial.threadId, resourceId))!;
          expect(origin.generationCount).toBe(generation);

          const entered = deferred();
          const gate = deferred();
          vi.spyOn(om.observer, 'call').mockImplementation(async () => {
            entered.resolve();
            await gate.promise;
            return { observations: DELETED_FACT } as any;
          });
          vi.spyOn(om.observer, 'callMultiThread').mockImplementation(async () => {
            entered.resolve();
            await gate.promise;
            return { results: new Map([[threadId, { observations: DELETED_FACT }]]) } as any;
          });

          const messages: MastraDBMessage[] = [
            {
              id: `msg-${randomUUID()}`,
              role: 'user',
              type: 'text',
              threadId,
              resourceId,
              createdAt: new Date(t0.getTime() + 1000),
              content: { format: 2, parts: [{ type: 'text', text: `${DELETED_FACT} ${'words '.repeat(1500)}` }] },
            },
          ];
          await storage.saveMessages({ messages });
          const opts = { threadId, resourceId, record: origin, messages };
          const running = (operation === 'buffer' ? om.buffer(opts) : om.observe(opts)).catch(error => ({
            error: String(error),
          }));
          await entered.promise;

          await om.clear(threadId, resourceId);
          await storage.deleteThread({ threadId });
          await storage.saveThread({
            thread: { id: threadId, resourceId, title: 'new', createdAt: new Date(), updatedAt: new Date() },
          });
          const recreated = await om.getOrCreateRecord(threadId, resourceId);

          gate.resolve();
          const result = await running;
          // The caller must not drop the source messages from context or mark the cycle complete.
          expect(result).toMatchObject(operation === 'buffer' ? { buffered: false } : { observed: false });

          const head = (await storage.getObservationalMemory(recreated.threadId, resourceId))!;
          expect(head.id).toBe(recreated.id);
          expect(head.bufferedObservationChunks ?? []).toHaveLength(0);
          expect(head.activeObservations).toBe('');
          expect(JSON.stringify(head)).not.toContain(DELETED_FACT);
          // Generation ids are never reused, so a write addressed to a cleared record can't land.
          expect(recreated.id).not.toBe(origin.id);
          expect(recreated.id).not.toBe(initial.id);
        });
      }
    }
  }

  it('a buffered chunk is not appended to a record created between its persist check and its commit slot', async () => {
    const storage = new InMemoryMemory({ db: new InMemoryDB() });
    const threadId = randomUUID();
    const resourceId = randomUUID();
    const t0 = new Date(Date.now() - 60_000);
    await storage.saveThread({ thread: { id: threadId, resourceId, title: 'old', createdAt: t0, updatedAt: t0 } });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 1000, bufferTokens: 200 },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const origin = await om.getOrCreateRecord(threadId, resourceId);

    // The first head read after the Observer returns is the persist check. Let it see the
    // original record, then clear and recreate before the append's commit slot runs.
    const read = storage.getObservationalMemory.bind(storage);
    let recreated: Awaited<ReturnType<typeof om.getOrCreateRecord>> | undefined;
    vi.spyOn(om.observer, 'call').mockImplementation(async () => {
      vi.spyOn(storage, 'getObservationalMemory').mockImplementation(async (t, r) => {
        const head = await read(t, r);
        if (!recreated) {
          vi.mocked(storage.getObservationalMemory).mockRestore();
          await om.clear(threadId, resourceId);
          recreated = await om.getOrCreateRecord(threadId, resourceId);
        }
        return head;
      });
      return { observations: DELETED_FACT } as any;
    });

    const messages: MastraDBMessage[] = [
      {
        id: `msg-${randomUUID()}`,
        role: 'user',
        type: 'text',
        threadId,
        resourceId,
        createdAt: new Date(t0.getTime() + 1000),
        content: { format: 2, parts: [{ type: 'text', text: `${DELETED_FACT} ${'words '.repeat(1500)}` }] },
      },
    ];
    await storage.saveMessages({ messages });
    await om.buffer({ threadId, resourceId, record: origin, messages }).catch(() => undefined);

    expect(recreated).toBeDefined();
    const head = (await storage.getObservationalMemory(threadId, resourceId))!;
    expect(head.id).toBe(recreated!.id);
    expect(head.bufferedObservationChunks ?? []).toHaveLength(0);
    expect(JSON.stringify(head)).not.toContain(DELETED_FACT);
  });

  it('resetObservedThreadCursor clears in-process BufferingCoordinator cursors so backfilled older messages are buffered', async () => {
    const storage = new InMemoryMemory({ db: new InMemoryDB() });
    const threadId = randomUUID();
    const resourceId = randomUUID();
    const tNative = new Date('2026-10-02T00:00:00Z');
    const tBackfill = new Date('2026-09-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'mixed', createdAt: tNative, updatedAt: tNative },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: {
        model: 'openai/gpt-4o-mini',
        messageTokens: 1000,
        bufferTokens: 50,
      },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });

    const initial = await om.getOrCreateRecord(threadId, resourceId);
    await storage.updateActiveObservations({
      id: initial.id,
      observations: 'OLD_OBSERVATION',
      tokenCount: 10,
      lastObservedAt: tNative,
    });

    const lockKey = om.buffering.getLockKey(threadId, resourceId);
    const obsBufKey = om.buffering.getObservationBufferKey(lockKey);
    const genBefore = BufferingCoordinator.getResetGeneration(obsBufKey);
    BufferingCoordinator.lastBufferedAtTime.set(obsBufKey, new Date('2026-10-03T00:00:00Z'));

    const reset = await om.getOrCreateRecord(threadId, resourceId, undefined, { resetObservedThreadCursor: true });
    expect(reset.id).not.toBe(initial.id);
    expect(BufferingCoordinator.lastBufferedAtTime.has(obsBufKey)).toBe(false);
    expect(BufferingCoordinator.getResetGeneration(obsBufKey)).toBe(genBefore + 1);

    // Backfill an older message (before the old 2026-10-03 buffer cursor) and confirm om.buffer sees it.
    const backfilledMsg: MastraDBMessage = {
      id: `backfill-${randomUUID()}`,
      role: 'user',
      type: 'text',
      threadId,
      resourceId,
      createdAt: tBackfill,
      content: { format: 2, parts: [{ type: 'text', text: `BACKFILL_FACT ${'alpha '.repeat(80)}` }] },
    };
    await storage.saveMessages({ messages: [backfilledMsg] });

    const observedPrompts: string[] = [];
    vi.spyOn(om.observer, 'call').mockImplementation(async (...args: unknown[]) => {
      observedPrompts.push(JSON.stringify(args));
      return { observations: 'OBSERVED_BACKFILL_FACT' } as any;
    });

    await om.buffer({ threadId, resourceId, record: reset, skipMinimumTokenCheck: true });
    expect(observedPrompts.length).toBeGreaterThanOrEqual(1);
    expect(observedPrompts[0]).toContain('BACKFILL_FACT');
  });

  it('ObservationTurn never adopts a replacement guard attached to MessageList after retraction', async () => {
    const storage = new InMemoryMemory({ db: new InMemoryDB() });
    const threadId = randomUUID();
    const resourceId = randomUUID();
    const now = new Date();
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'retract-turn', createdAt: now, updatedAt: now },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      sourceWriteFencing: 'required',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 1000, bufferTokens: false },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });

    const original = await om.getOrCreateRecord(threadId, resourceId);
    const originalGuard = {
      recordId: original.id,
      threadId,
      resourceId,
    };
    const messageList = new MessageList({
      threadId,
      resourceId,
      observationalMemorySourceWriteGuard: originalGuard,
    });
    const turn = new ObservationTurn({
      om,
      threadId,
      resourceId,
      messageList,
    });
    await turn.start();

    // Retract original record and attach a replacement guard for a new record to the same MessageList.
    await storage.retractObservationalMemory({ threadId, resourceId });
    const replacement = await om.getOrCreateRecord(threadId, resourceId);
    expect(replacement.id).not.toBe(original.id);
    messageList.setObservationalMemorySourceWriteGuard({
      recordId: replacement.id,
      threadId,
      resourceId,
    });

    // The active turn MUST stick to its original recordId and reject on refresh / persistence.
    expect(turn.sourceWriteGuard?.recordId).toBe(original.id);
    await expect(turn.refreshRecord()).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);
  });

  it('queued unguarded async buffering aborts across resetObservedThreadCursor without writing to the new record', async () => {
    const storage = new InMemoryMemory({ db: new InMemoryDB() });
    const threadId = randomUUID();
    const resourceId = randomUUID();
    const t0 = new Date('2026-10-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'queued-buffer', createdAt: t0, updatedAt: t0 },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 1000, bufferTokens: 20 },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });

    const initial = await om.getOrCreateRecord(threadId, resourceId);
    await storage.updateActiveObservations({
      id: initial.id,
      observations: 'PRE_RESET',
      tokenCount: 5,
      lastObservedAt: t0,
    });

    const lockKey = om.buffering.getLockKey(threadId, resourceId);
    const obsBufKey = om.buffering.getObservationBufferKey(lockKey);
    const gate = deferred();
    BufferingCoordinator.asyncBufferingOps.set(obsBufKey, gate.promise);

    const observerSpy = vi.spyOn(om.observer, 'call').mockResolvedValue({ observations: 'STALE_QUEUED' } as any);
    const queuedMessages: MastraDBMessage[] = [
      {
        id: `queued-${randomUUID()}`,
        role: 'user',
        type: 'text',
        threadId,
        resourceId,
        createdAt: new Date(t0.getTime() + 5_000),
        content: { format: 2, parts: [{ type: 'text', text: `STALE_QUEUED ${'word '.repeat(60)}` }] },
      },
    ];
    // Queue an unguarded async buffer operation behind the gate.
    const queuedOp = (om as any).runAsyncBufferedObservation(initial, threadId, queuedMessages, obsBufKey);

    // Reset cursor while queuedOp is waiting on existingOp.
    const reset = await om.getOrCreateRecord(threadId, resourceId, undefined, { resetObservedThreadCursor: true });
    expect(reset.id).not.toBe(initial.id);

    // Release gate and wait for queuedOp to finish.
    BufferingCoordinator.asyncBufferingOps.delete(obsBufKey);
    gate.resolve();
    await queuedOp;

    expect(observerSpy).not.toHaveBeenCalled();
    const head = (await storage.getObservationalMemory(threadId, resourceId))!;
    expect(head.id).toBe(reset.id);
    expect(head.bufferedObservationChunks ?? []).toHaveLength(0);
    expect(BufferingCoordinator.lastBufferedAtTime.has(obsBufKey)).toBe(false);
  });

  it('queued unguarded om.buffer() aborts across resetObservedThreadCursor without writing to the replacement record', async () => {
    const storage = new InMemoryMemory({ db: new InMemoryDB() });
    const threadId = randomUUID();
    const resourceId = randomUUID();
    const t0 = new Date('2026-10-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'queued-om-buffer', createdAt: t0, updatedAt: t0 },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 1000, bufferTokens: 20 },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });

    const initial = await om.getOrCreateRecord(threadId, resourceId);
    await storage.updateActiveObservations({
      id: initial.id,
      observations: 'PRE_RESET',
      tokenCount: 5,
      lastObservedAt: t0,
    });

    const lockKey = om.buffering.getLockKey(threadId, resourceId);
    const obsBufKey = om.buffering.getObservationBufferKey(lockKey);
    const gate = deferred();
    BufferingCoordinator.asyncBufferingOps.set(obsBufKey, gate.promise);

    const observerSpy = vi.spyOn(om.observer, 'call').mockResolvedValue({ observations: 'STALE_BUFFER_CALL' } as any);
    const preResetMessages: MastraDBMessage[] = [
      {
        id: `pre-reset-${randomUUID()}`,
        role: 'user',
        type: 'text',
        threadId,
        resourceId,
        createdAt: new Date(t0.getTime() + 5_000),
        content: { format: 2, parts: [{ type: 'text', text: `STALE_BUFFER_CALL ${'word '.repeat(60)}` }] },
      },
    ];
    const bufferPromise = om.buffer({
      threadId,
      resourceId,
      record: initial,
      messages: preResetMessages,
      skipMinimumTokenCheck: true,
    });

    const reset = await om.getOrCreateRecord(threadId, resourceId, undefined, { resetObservedThreadCursor: true });
    expect(reset.id).not.toBe(initial.id);

    gate.resolve();
    const res = await bufferPromise;
    expect(res.buffered).toBe(false);
    expect(observerSpy).not.toHaveBeenCalled();

    const head = (await storage.getObservationalMemory(threadId, resourceId))!;
    expect(head.id).toBe(reset.id);
    expect(head.bufferedObservationChunks ?? []).toHaveLength(0);
  });

  it('unguarded om.buffer() does not resurrect a concurrently erased thread or message via marker persistence', async () => {
    const db = new InMemoryDB();
    const threadId = `erase-race-${randomUUID()}`;
    const resourceId = `res-${randomUUID()}`;
    const readPaused = deferred();
    const resumeRead = deferred();

    class PausedStore extends InMemoryMemory {
      override async listMessagesById(args: { messageIds: string[] }) {
        const result = await super.listMessagesById(args);
        readPaused.resolve();
        await resumeRead.promise;
        return result;
      }
    }

    const storage = new PausedStore({ db });
    const owner = new InMemoryMemory({ db });
    const now = new Date('2026-04-15T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'Original', metadata: {}, createdAt: now, updatedAt: now },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 1000, bufferTokens: 20 },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const record = await om.getOrCreateRecord(threadId, resourceId);
    const msg: MastraDBMessage = {
      id: `msg-${randomUUID()}`,
      threadId,
      resourceId,
      role: 'assistant',
      type: 'v2',
      createdAt: now,
      content: { format: 2, parts: [{ type: 'text', text: 'Chat content with some text. '.repeat(20) }] },
    };
    await storage.saveMessages({ messages: [msg] });
    vi.spyOn(om.observer, 'call').mockResolvedValue({ observations: 'observed' } as any);

    const work = om.buffer({ threadId, resourceId, messages: [msg], record, skipMinimumTokenCheck: true });
    await readPaused.promise;

    const erased = await owner.eraseThreadConditionally({
      threadId,
      resourceId,
      decide: snapshot => ({
        action: 'erase-thread',
        deleteMessageIds: snapshot.messages.map(m => m.id),
      }),
    });
    expect(erased.deletedThread).toBe(true);
    expect(await owner.getThreadById({ threadId })).toBeNull();

    resumeRead.resolve();
    const result = await work;
    expect(result.buffered).toBe(false);
    expect(await owner.getThreadById({ threadId })).toBeNull();
    expect((await owner.listMessages({ threadId })).messages).toHaveLength(0);
  });

  it('ignores stale BufferingCoordinator.lastBufferedAtTime when another process resets the OM record', async () => {
    const storage = new InMemoryMemory({ db: new InMemoryDB() });
    const threadId = `xproc-${randomUUID()}`;
    const resourceId = `res-${randomUUID()}`;
    const t0 = new Date('2026-10-01T00:00:00Z');
    const tLegacy = new Date('2026-09-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'Cross-process reset', metadata: {}, createdAt: t0, updatedAt: t0 },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 1000, bufferTokens: 20 },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const oldRecord = await om.getOrCreateRecord(threadId, resourceId);
    const lockKey = om.buffering.getLockKey(threadId, resourceId);
    const obsBufKey = om.buffering.getObservationBufferKey(lockKey);
    // Simulate this process caching lastBufferedAtTime for oldRecord.id
    BufferingCoordinator.setLastBufferedAtTime(obsBufKey, new Date(t0.getTime() + 10_000), oldRecord.id);
    await storage.updateActiveObservations({
      id: oldRecord.id,
      observations: 'Old process obs',
      tokenCount: 5,
      lastObservedAt: t0,
    });
    // Simulate ANOTHER process resetting directly in storage (without touching local BufferingCoordinator).
    const resetRecord = await storage.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: {},
      resetObservedThreadCursor: true,
    });
    expect(resetRecord.id).not.toBe(oldRecord.id);

    const legacyMsg: MastraDBMessage = {
      id: `legacy-xproc-${randomUUID()}`,
      threadId,
      resourceId,
      role: 'user',
      type: 'v2',
      createdAt: tLegacy,
      content: { format: 2, parts: [{ type: 'text', text: `XPROC_FACT ${'padding '.repeat(40)}` }] },
    };
    await storage.saveMessages({ messages: [legacyMsg] });

    const observedPrompts: string[] = [];
    vi.spyOn(om.observer, 'call').mockImplementation(async (...args: unknown[]) => {
      observedPrompts.push(JSON.stringify(args));
      return { observations: 'OBSERVED_XPROC_FACT' } as any;
    });

    await om.buffer({ threadId, resourceId, record: resetRecord, skipMinimumTokenCheck: true });
    expect(observedPrompts.length).toBeGreaterThanOrEqual(1);
    expect(observedPrompts[0]).toContain('XPROC_FACT');
  });

  it('prevents delayed marker writes from resurrecting erased threads (even without candidate resourceId) or selectively deleted messages', async () => {
    const db = new InMemoryDB();
    const threadId = `selective-${randomUUID()}`;
    const resourceId = `res-${randomUUID()}`;
    const readPaused = deferred();
    const resumeRead = deferred();

    class PausedStore extends InMemoryMemory {
      override async listMessagesById(args: { messageIds: string[] }) {
        const result = await super.listMessagesById(args);
        readPaused.resolve();
        await resumeRead.promise;
        return result;
      }
    }

    const storage = new PausedStore({ db });
    const owner = new InMemoryMemory({ db });
    const now = new Date('2026-04-15T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'Selective', metadata: {}, createdAt: now, updatedAt: now },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 1000, bufferTokens: 20 },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const record = await om.getOrCreateRecord(threadId, resourceId);
    const msgId = `msg-sel-${randomUUID()}`;
    await storage.saveMessages({
      messages: [
        {
          id: msgId,
          threadId,
          resourceId,
          role: 'assistant',
          type: 'v2',
          createdAt: now,
          content: { format: 2, parts: [{ type: 'text', text: 'Selective content '.repeat(25) }] },
        },
      ],
    });
    vi.spyOn(om.observer, 'call').mockResolvedValue({ observations: 'obs' } as any);

    // Candidate lacks optional resourceId; erase selectively (preserving OM record!).
    const candidateWithoutResource: MastraDBMessage = {
      id: msgId,
      threadId,
      role: 'assistant',
      type: 'v2',
      createdAt: now,
      content: { format: 2, parts: [{ type: 'text', text: 'Selective content '.repeat(25) }] },
    };
    const work = om.buffer({
      threadId,
      resourceId,
      messages: [candidateWithoutResource],
      record,
      skipMinimumTokenCheck: true,
    });
    await readPaused.promise;

    const selectiveErase = await owner.eraseThreadConditionally({
      threadId,
      resourceId,
      decide: () => ({
        action: 'delete-messages',
        deleteMessageIds: [msgId],
        retractObservationalMemory: false,
      }),
    });
    expect(selectiveErase.deletedMessageIds).toEqual([msgId]);
    expect(selectiveErase.deletedThread).toBe(false);

    resumeRead.resolve();
    await work;
    expect((await owner.listMessages({ threadId })).messages).toHaveLength(0);
  });

  it('marks sync observe() in progress so concurrent requireUnobserved backfill rejects and reset fences it out', async () => {
    const storage = new InMemoryMemory({ db: new InMemoryDB() });
    const threadId = `sync-obs-${randomUUID()}`;
    const resourceId = `res-${randomUUID()}`;
    const now = new Date('2026-10-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'SyncObs', metadata: {}, createdAt: now, updatedAt: now },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 20, bufferTokens: false },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const initial = await om.getOrCreateRecord(threadId, resourceId);
    await storage.saveMessages({
      messages: [
        {
          id: `native-${randomUUID()}`,
          threadId,
          resourceId,
          role: 'user',
          type: 'v2',
          createdAt: now,
          content: { format: 2, parts: [{ type: 'text', text: 'Trigger sync observe '.repeat(25) }] },
        },
      ],
    });

    const observerStarted = deferred();
    const finishObserver = deferred();
    vi.spyOn(om.observer, 'call').mockImplementation(async () => {
      observerStarted.resolve();
      await finishObserver.promise;
      return { observations: 'STALE_SYNC_OBS' } as any;
    });

    const observePromise = om.observe({ threadId, resourceId, force: true });
    await observerStarted.promise;

    // While sync observe is in flight, requireUnobserved backfill against initial.id MUST reject.
    await expect(
      storage.saveMessages({
        messages: [
          {
            id: `backfill-${randomUUID()}`,
            threadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: new Date(now.getTime() - 60_000),
            content: { format: 2, parts: [{ type: 'text', text: 'older legacy turn' }] },
          },
        ],
        observationalMemorySourceWriteGuard: { recordId: initial.id, threadId, resourceId },
        requireUnobservedObservationalMemory: true,
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);

    // Resetting the thread cursor rotates away from initial.id so the in-flight observer cannot commit.
    const reset = await om.getOrCreateRecord(threadId, resourceId, undefined, { resetObservedThreadCursor: true });
    expect(reset.id).not.toBe(initial.id);

    finishObserver.resolve();
    const observeResult = await observePromise;
    expect(observeResult.observed).toBe(false);
    const afterHead = await storage.getObservationalMemory(threadId, resourceId);
    expect(afterHead?.id).toBe(reset.id);
    expect(afterHead?.lastObservedAt).toBeUndefined();
  });

  it('prevents unguarded sync observe() from landing an obsolete end marker after a post-commit cursor reset', async () => {
    const db = new InMemoryDB();
    const threadId = `sync-end-marker-${randomUUID()}`;
    const resourceId = `res-${randomUUID()}`;
    const now = new Date('2026-10-01T00:00:00Z');
    const commitDone = deferred();
    const allowEndMarker = deferred();

    class PostCommitPauseStore extends InMemoryMemory {
      override async commitActiveObservations(input: any) {
        const res = await super.commitActiveObservations(input);
        commitDone.resolve();
        await allowEndMarker.promise;
        return res;
      }
    }

    const storage = new PostCommitPauseStore({ db });
    const owner = new InMemoryMemory({ db });
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'SyncMarker', metadata: {}, createdAt: now, updatedAt: now },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 20, bufferTokens: false },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const msgId = `assist-sync-${randomUUID()}`;
    await storage.saveMessages({
      messages: [
        {
          id: msgId,
          threadId,
          resourceId,
          role: 'assistant',
          type: 'v2',
          createdAt: now,
          content: { format: 2, parts: [{ type: 'text', text: 'Assistant content '.repeat(25) }] },
        },
      ],
    });
    vi.spyOn(om.observer, 'call').mockResolvedValue({ observations: 'OBS_BEFORE_RESET' } as any);

    const observePromise = om.observe({ threadId, resourceId, force: true });
    await commitDone.promise;

    // Reset cursor right after commitActiveObservations and before emitEndMarkers runs.
    const reset = await owner.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: {},
      resetObservedThreadCursor: true,
    });
    expect(reset.lastObservedAt).toBeUndefined();

    allowEndMarker.resolve();
    await observePromise;

    // Surviving assistant message MUST NOT contain an obsolete observation end marker.
    const stored = (await owner.listMessagesById({ messageIds: [msgId] })).messages[0];
    expect(stored?.content.parts.some((p: any) => p?.type === 'data-om-observation-end')).toBe(false);
  });

  it('rejects explicit sourceWriteGuard when thread ownership transferred to another resource', async () => {
    const db = new InMemoryDB();
    const storage = new InMemoryMemory({ db });
    const threadId = `xfer-${randomUUID()}`;
    const oldRes = `res-old-${randomUUID()}`;
    const newRes = `res-new-${randomUUID()}`;
    const now = new Date('2026-10-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId: oldRes, title: 'Transfer', metadata: {}, createdAt: now, updatedAt: now },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 20, bufferTokens: false },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const record = await om.getOrCreateRecord(threadId, oldRes);
    const explicitGuard = { recordId: record.id, threadId, resourceId: oldRes };

    // Transfer the thread row directly (matching PG updateThreadResourceId) while keeping the old OM record.
    db.threads.set(threadId, {
      ...db.threads.get(threadId)!,
      resourceId: newRes,
    });
    await storage.saveMessages({
      messages: [
        {
          id: `msg-new-owner-${randomUUID()}`,
          threadId,
          resourceId: newRes,
          role: 'assistant',
          type: 'v2',
          createdAt: now,
          content: { format: 2, parts: [{ type: 'text', text: 'New owner secret '.repeat(25) }] },
        },
      ],
    });
    const callSpy = vi.spyOn(om.observer, 'call').mockResolvedValue({ observations: 'LEAKED' } as any);

    await expect(
      om.observe({ threadId, resourceId: oldRes, sourceWriteGuard: explicitGuard, force: true }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);
    expect(callSpy).not.toHaveBeenCalled();
  });

  it('fences initially absent thread so erasure mid-observe cannot be recreated by failed markers', async () => {
    const db = new InMemoryDB();
    const storage = new InMemoryMemory({ db });
    const owner = new InMemoryMemory({ db });
    const threadId = `absent-thr-${randomUUID()}`;
    const resourceId = `res-${randomUUID()}`;
    const now = new Date('2026-10-01T00:00:00Z');
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 20, bufferTokens: false },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const observerStarted = deferred();
    const allowObserverFinish = deferred();
    vi.spyOn(om.observer, 'call').mockImplementation(async () => {
      observerStarted.resolve();
      await allowObserverFinish.promise;
      return { observations: 'OBS_ON_ERASED_ABSENT_THREAD' } as any;
    });

    const msgList = new MessageList({ threadId, resourceId });
    msgList.add(
      {
        id: `live-assist-${randomUUID()}`,
        threadId,
        resourceId,
        role: 'assistant',
        type: 'v2',
        createdAt: now,
        content: { format: 2, parts: [{ type: 'text', text: 'Live assistant content '.repeat(25) }] },
      },
      'response',
    );

    const observePromise = om.observe({
      threadId,
      resourceId,
      messages: msgList.get.all.db(),
      messageList: msgList,
      force: true,
    });
    await observerStarted.promise;

    // Live start marker created the thread; erase thread + OM completely while observer is in flight.
    expect(await owner.getThreadById({ threadId })).not.toBeNull();
    await owner.eraseThreadConditionally({
      threadId,
      resourceId,
      decide: ({ messages }) => ({ action: 'erase-thread', deleteMessageIds: messages.map(m => m.id) }),
    });
    expect(await owner.getThreadById({ threadId })).toBeNull();

    allowObserverFinish.resolve();
    await observePromise;

    // Failed marker persistence MUST NOT recreate the erased thread!
    expect(await owner.getThreadById({ threadId })).toBeNull();
    expect((await owner.listMessages({ threadId })).messages).toHaveLength(0);
  });

  it('does not attach completion marker or resurrect a selectively deleted memory message in sync observe', async () => {
    const db = new InMemoryDB();
    const storage = new InMemoryMemory({ db });
    const owner = new InMemoryMemory({ db });
    const threadId = `sel-sync-${randomUUID()}`;
    const resourceId = `res-${randomUUID()}`;
    const now = new Date('2026-10-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'SelSync', metadata: {}, createdAt: now, updatedAt: now },
    });
    const msgId = `mem-assist-${randomUUID()}`;
    const storedMsg: MastraDBMessage = {
      id: msgId,
      threadId,
      resourceId,
      role: 'assistant',
      type: 'v2',
      createdAt: now,
      content: { format: 2, parts: [{ type: 'text', text: 'Stored assistant content '.repeat(25) }] },
    };
    await storage.saveMessages({ messages: [storedMsg] });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 20, bufferTokens: false },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const observerStarted = deferred();
    const allowObserverFinish = deferred();
    vi.spyOn(om.observer, 'call').mockImplementation(async () => {
      observerStarted.resolve();
      await allowObserverFinish.promise;
      return { observations: 'OBS_AFTER_SELECTIVE_DELETE' } as any;
    });

    const msgList = new MessageList({ threadId, resourceId });
    msgList.add(storedMsg, 'memory');

    const observePromise = om.observe({
      threadId,
      resourceId,
      messages: msgList.get.all.db(),
      messageList: msgList,
      force: true,
    });
    await observerStarted.promise;

    // Selectively delete the message while keeping OM record intact.
    await owner.eraseThreadConditionally({
      threadId,
      resourceId,
      decide: () => ({ action: 'delete-messages', deleteMessageIds: [msgId], retractObservationalMemory: false }),
    });
    expect((await owner.listMessages({ threadId })).messages).toHaveLength(0);

    allowObserverFinish.resolve();
    await observePromise;

    // Neither marker attachment nor updateExistingOnly seal persistence may resurrect the deleted message.
    const liveMsg = msgList.get.all.db()[0]!;
    expect(liveMsg.content.parts.some((p: any) => p?.type === 'data-om-observation-end')).toBe(false);
    om.sealMessagesForBuffering([liveMsg]);
    await om.persistMessages([liveMsg], threadId, resourceId, undefined, { updateExistingOnly: true });
    expect((await owner.listMessages({ threadId })).messages).toHaveLength(0);
  });

  it('aborts buffer() before sealing when another process resets OM directly in storage', async () => {
    const db = new InMemoryDB();
    const storage = new InMemoryMemory({ db });
    const otherProcessStorage = new InMemoryMemory({ db });
    const threadId = `xproc-reset-${randomUUID()}`;
    const resourceId = `res-${randomUUID()}`;
    const now = new Date('2026-10-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'XProc', metadata: {}, createdAt: now, updatedAt: now },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 1000, bufferTokens: 20 },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const record = await om.getOrCreateRecord(threadId, resourceId);
    const liveMsg: MastraDBMessage = {
      id: `live-unsealed-${randomUUID()}`,
      threadId,
      resourceId,
      role: 'assistant',
      type: 'v2',
      createdAt: now,
      content: { format: 2, parts: [{ type: 'text', text: 'Unsaved content '.repeat(30) }] },
    };

    // Simulate a cross-process storage reset during token counting (bypassing in-process BufferingCoordinator!).
    const origCount = om.tokenCounter.countMessagesAsync.bind(om.tokenCounter);
    let resetDone = false;
    vi.spyOn(om.tokenCounter, 'countMessagesAsync').mockImplementation(async msgs => {
      const tokens = await origCount(msgs);
      if (!resetDone) {
        resetDone = true;
        await otherProcessStorage.initializeObservationalMemory({
          threadId,
          resourceId,
          scope: 'thread',
          config: {},
          resetObservedThreadCursor: true,
        });
      }
      return tokens;
    });
    const beforeBuffer = vi.fn(async () => {});
    const res = await om.buffer({
      threadId,
      resourceId,
      messages: [liveMsg],
      record,
      beforeBuffer,
      skipMinimumTokenCheck: true,
    });
    expect(res.buffered).toBe(false);
    expect(beforeBuffer).not.toHaveBeenCalled();
    expect((liveMsg.content.metadata as any)?.mastra?.sealed).toBeUndefined();
  });

  it('rejects explicit sourceWriteGuard when requested resourceId differs from guard resourceId', async () => {
    const db = new InMemoryDB();
    const storage = new InMemoryMemory({ db });
    const resA = `res-a-${randomUUID()}`;
    const resB = `res-b-${randomUUID()}`;
    const threadId = `thr-mismatch-${randomUUID()}`;
    const now = new Date('2026-10-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId: resB, title: 'ResB', metadata: {}, createdAt: now, updatedAt: now },
    });
    await storage.saveMessages({
      messages: [
        {
          id: `msg-res-b-${randomUUID()}`,
          threadId,
          resourceId: resB,
          role: 'user',
          type: 'v2',
          createdAt: now,
          content: { format: 2, parts: [{ type: 'text', text: 'Resource B secret '.repeat(25) }] },
        },
      ],
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'resource',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 20, bufferTokens: false },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const recordA = await om.getOrCreateRecord(threadId, resA);
    const callSpy = vi.spyOn(om.observer, 'call').mockResolvedValue({ observations: 'LEAK' } as any);

    await expect(
      om.observe({
        threadId,
        resourceId: resB,
        sourceWriteGuard: { recordId: recordA.id, threadId: null, resourceId: resA },
        force: true,
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);
    expect(callSpy).not.toHaveBeenCalled();
  });

  it('does not resurrect a live response message selectively deleted after its start marker persisted it', async () => {
    const db = new InMemoryDB();
    const storage = new InMemoryMemory({ db });
    const owner = new InMemoryMemory({ db });
    const threadId = `live-sel-${randomUUID()}`;
    const resourceId = `res-${randomUUID()}`;
    const now = new Date('2026-10-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'LiveSel', metadata: {}, createdAt: now, updatedAt: now },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 20, bufferTokens: false },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const observerStarted = deferred();
    const allowObserverFinish = deferred();
    vi.spyOn(om.observer, 'call').mockImplementation(async () => {
      observerStarted.resolve();
      await allowObserverFinish.promise;
      return { observations: 'OBS_LIVE_DELETED' } as any;
    });

    const msgId = `live-resp-${randomUUID()}`;
    const msgList = new MessageList({ threadId, resourceId });
    msgList.add(
      {
        id: msgId,
        threadId,
        resourceId,
        role: 'assistant',
        type: 'v2',
        createdAt: now,
        content: { format: 2, parts: [{ type: 'text', text: 'Live response content '.repeat(25) }] },
      },
      'response',
    );

    const observePromise = om.observe({
      threadId,
      resourceId,
      messages: msgList.get.all.db(),
      messageList: msgList,
      force: true,
    });
    await observerStarted.promise;

    // Start marker persisted the live response; now selectively delete it while keeping OM intact.
    expect((await owner.listMessages({ threadId })).messages.map(m => m.id)).toEqual([msgId]);
    await owner.eraseThreadConditionally({
      threadId,
      resourceId,
      decide: () => ({ action: 'delete-messages', deleteMessageIds: [msgId], retractObservationalMemory: false }),
    });
    expect((await owner.listMessages({ threadId })).messages).toHaveLength(0);

    allowObserverFinish.resolve();
    await observePromise;

    // End marker MUST NOT resurrect the deleted response row or attach an end marker in memory.
    expect((await owner.listMessages({ threadId })).messages).toHaveLength(0);
    expect(msgList.get.all.db()[0]!.content.parts.some((p: any) => p?.type === 'data-om-observation-end')).toBe(false);
  });

  it('rejects commitActiveObservations when thread ownership transfers mid-observation with user-only messages', async () => {
    const db = new InMemoryDB();
    const storage = new InMemoryMemory({ db });
    const threadId = `mid-xfer-${randomUUID()}`;
    const oldRes = `res-old-${randomUUID()}`;
    const newRes = `res-new-${randomUUID()}`;
    const now = new Date('2026-10-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId: oldRes, title: 'MidXfer', metadata: {}, createdAt: now, updatedAt: now },
    });
    await storage.saveMessages({
      messages: [
        {
          id: `user-only-${randomUUID()}`,
          threadId,
          resourceId: oldRes,
          role: 'user',
          type: 'v2',
          createdAt: now,
          content: { format: 2, parts: [{ type: 'text', text: 'User only content '.repeat(25) }] },
        },
      ],
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 20, bufferTokens: false },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const record = await om.getOrCreateRecord(threadId, oldRes);
    const observerStarted = deferred();
    const allowObserverFinish = deferred();
    vi.spyOn(om.observer, 'call').mockImplementation(async () => {
      observerStarted.resolve();
      await allowObserverFinish.promise;
      return { observations: 'SHOULD_NOT_COMMIT' } as any;
    });

    const observePromise = om.observe({
      threadId,
      resourceId: oldRes,
      sourceWriteGuard: { recordId: record.id, threadId, resourceId: oldRes },
      force: true,
    });
    await observerStarted.promise;

    // Transfer thread ownership while observer is in flight (preserving old OM record).
    db.threads.set(threadId, { ...db.threads.get(threadId)!, resourceId: newRes });

    allowObserverFinish.resolve();
    await expect(observePromise).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);
    const afterRecord = await storage.getObservationalMemory(threadId, oldRes);
    expect(afterRecord?.activeObservations ?? '').not.toContain('SHOULD_NOT_COMMIT');
  });

  it('persists unsaved messages in triggerAsyncBuffering while keeping memoryMessageIds update-only', async () => {
    const db = new InMemoryDB();
    const storage = new InMemoryMemory({ db });
    const threadId = `trig-unsaved-${randomUUID()}`;
    const resourceId = `res-${randomUUID()}`;
    const now = new Date('2026-10-01T00:00:00Z');
    await storage.saveThread({
      thread: { id: threadId, resourceId, title: 'TrigUnsaved', metadata: {}, createdAt: now, updatedAt: now },
    });
    const om = new ObservationalMemory({
      storage,
      scope: 'thread',
      observation: { model: 'openai/gpt-4o-mini', messageTokens: 1000, bufferTokens: 20 },
      reflection: { model: 'openai/gpt-4o-mini', observationTokens: 2000 },
    });
    const record = await om.getOrCreateRecord(threadId, resourceId);
    const existingMemoryMsg: MastraDBMessage = {
      id: `existing-mem-${randomUUID()}`,
      threadId,
      resourceId,
      role: 'user',
      type: 'v2',
      createdAt: new Date(now.getTime() - 1000),
      content: { format: 2, parts: [{ type: 'text', text: 'Existing memory message '.repeat(25) }] },
    };
    await storage.saveMessages({ messages: [existingMemoryMsg] });
    const observerSpy = vi.spyOn(om.observer, 'call').mockResolvedValue({ observations: 'BUFFERED_UNSAVED' } as any);

    const unsavedMsg: MastraDBMessage = {
      id: `unsaved-${randomUUID()}`,
      threadId,
      resourceId,
      role: 'user',
      type: 'v2',
      createdAt: now,
      content: { format: 2, parts: [{ type: 'text', text: 'Unsaved message content '.repeat(25) }] },
    };
    const deletedMemoryMsg: MastraDBMessage = {
      id: `deleted-mem-${randomUUID()}`,
      threadId,
      resourceId,
      role: 'assistant',
      type: 'v2',
      createdAt: new Date(now.getTime() + 1000),
      content: { format: 2, parts: [{ type: 'text', text: 'Deleted memory message '.repeat(25) }] },
    };

    const triggered = await om.triggerAsyncBuffering({
      threadId,
      resourceId,
      record,
      pendingTokens: 500,
      unbufferedPendingTokens: 500,
      unobservedMessages: [existingMemoryMsg, unsavedMsg, deletedMemoryMsg],
      threshold: 1000,
      memoryMessageIds: new Set([existingMemoryMsg.id, deletedMemoryMsg.id]),
    });
    expect(triggered).toBe(true);
    await om.waitForBuffering(threadId, resourceId, 5000);

    const stored = (await storage.listMessages({ threadId })).messages;
    expect(stored.map(m => m.id).sort()).toEqual([existingMemoryMsg.id, unsavedMsg.id].sort());
    for (const msg of stored) {
      expect((msg.content.metadata as any)?.mastra?.sealed).toBe(true);
    }
    expect((deletedMemoryMsg.content.metadata as any)?.mastra?.sealed).toBeUndefined();
    const observedPrompt = JSON.stringify(observerSpy.mock.calls[0] ?? []);
    expect(observedPrompt).not.toContain('Deleted memory message');
  });
});
