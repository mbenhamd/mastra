import { AsyncLocalStorage } from 'node:async_hooks';
import { describe, expect, it, beforeEach } from 'vitest';
import type { MastraDBMessage } from '../../../memory/types';
import { setRunFenceContext } from '../../run-fencing';
import type { RunFence, RunFenceScope } from '../../run-fencing';
import { InMemoryDB } from '../inmemory-db';
import { ObservationalMemorySourceWriteConflictError } from './base';
import { InMemoryMemory } from './inmemory';

// This mirrors createMessagesListIncludeResourceScopeTest in @internal/storage-test-utils.
// @mastra/core cannot depend on that package, because it would make the workspace
// dependency graph circular, so the same contract is asserted here by hand.

const makeMessage = ({
  id,
  threadId,
  resourceId,
  text,
  minute,
}: {
  id: string;
  threadId: string;
  resourceId: string;
  text: string;
  minute: number;
}): MastraDBMessage =>
  ({
    id,
    threadId,
    resourceId,
    role: 'user',
    type: 'text',
    createdAt: new Date(Date.UTC(2024, 0, 1, 0, minute)),
    content: { format: 2, parts: [{ type: 'text', text }] },
  }) as MastraDBMessage;

describe('InMemoryMemory listMessages include resource scope', () => {
  let store: InMemoryMemory;

  beforeEach(async () => {
    store = new InMemoryMemory({ db: new InMemoryDB() });
    await store.saveMessages({
      messages: [
        // resource-a owns thread-a1 and thread-a2.
        makeMessage({ id: 'a1', threadId: 'thread-a1', resourceId: 'resource-a', text: 'a first', minute: 0 }),
        makeMessage({ id: 'a2', threadId: 'thread-a1', resourceId: 'resource-a', text: 'a target', minute: 1 }),
        makeMessage({ id: 'a3', threadId: 'thread-a1', resourceId: 'resource-a', text: 'a last', minute: 2 }),
        makeMessage({ id: 'a4', threadId: 'thread-a2', resourceId: 'resource-a', text: 'a other thread', minute: 3 }),
        // resource-b owns thread-b1.
        makeMessage({ id: 'b1', threadId: 'thread-b1', resourceId: 'resource-b', text: 'b message', minute: 4 }),
      ],
    });
  });

  it('does not return messages owned by another resource', async () => {
    const result = await store.listMessages({
      threadId: 'thread-b1',
      resourceId: 'resource-b',
      include: [{ id: 'a2', withPreviousMessages: 2, withNextMessages: 2 }],
    });

    expect(result.messages.map(message => message.id)).toEqual(['b1']);
  });

  it.each([
    ['still returns a cross-thread include from the same resource', 'thread-a2', 'resource-a', 'a4'],
    ['keeps an empty resourceId in listMessages unscoped, like its main query', 'thread-b1', '', 'b1'],
  ] as const)('%s', async (_title, threadId, resourceId, value) => {
    const result = await store.listMessages({
      threadId,
      resourceId,
      include: [{ id: 'a2', withPreviousMessages: 1, withNextMessages: 1 }],
    });

    expect(result.messages.map(message => message.id)).toEqual(['a1', 'a2', 'a3', value]);
  });

  it('does not return another resource on the semantic recall fast path', async () => {
    const result = await store.listMessages({
      threadId: 'thread-b1',
      resourceId: 'resource-b',
      perPage: 0,
      include: [{ id: 'a2', withPreviousMessages: 2, withNextMessages: 2 }],
    });

    expect(result.messages).toEqual([]);
  });

  it('keeps cross-resource includes when no resourceId is given', async () => {
    const result = await store.listMessages({
      threadId: 'thread-b1',
      include: [{ id: 'a2', withPreviousMessages: 1, withNextMessages: 1 }],
    });

    expect(result.messages.map(message => message.id)).toEqual(['a1', 'a2', 'a3', 'b1']);
  });

  it('reads the context window from the thread that owns the target message', async () => {
    // The include entry names a thread that the target message does not belong to.
    // The window must still come from the target message's own thread.
    const result = await store.listMessages({
      threadId: 'thread-a2',
      resourceId: 'resource-a',
      include: [{ id: 'a2', threadId: 'thread-b1', withPreviousMessages: 1, withNextMessages: 1 }],
    });

    expect(result.messages.map(message => message.id)).toEqual(['a1', 'a2', 'a3', 'a4']);
  });

  it('does not return messages owned by another resource from listMessagesByResourceId', async () => {
    const result = await store.listMessagesByResourceId({
      resourceId: 'resource-b',
      include: [{ id: 'a2', withPreviousMessages: 2, withNextMessages: 2 }],
    });

    expect(result.messages.map(message => message.id)).toEqual(['b1']);
  });

  it('does not return another resource from listMessagesByResourceId on the fast path', async () => {
    const result = await store.listMessagesByResourceId({
      resourceId: 'resource-b',
      perPage: 0,
      include: [{ id: 'a2', withPreviousMessages: 2, withNextMessages: 2 }],
    });

    expect(result.messages).toEqual([]);
  });

  it('returns the include context window from listMessagesByResourceId', async () => {
    const result = await store.listMessagesByResourceId({
      resourceId: 'resource-a',
      perPage: 0,
      include: [{ id: 'a2', withPreviousMessages: 1, withNextMessages: 1 }],
    });

    expect(result.messages.map(message => message.id)).toEqual(['a1', 'a2', 'a3']);
  });

  it('treats an empty resourceId in listMessagesByResourceId as a real scope', async () => {
    // The main query of listMessagesByResourceId compares the resourceId exactly, so an
    // empty string selects nothing. The include lookup must not be looser than that.
    const result = await store.listMessagesByResourceId({
      resourceId: '',
      include: [{ id: 'a2', withPreviousMessages: 2, withNextMessages: 2 }],
    });

    expect(result.messages).toEqual([]);
  });
});

describe('InMemoryMemory observational-memory clear ownership', () => {
  it('rejects a stale owner coordinate without deleting the current thread record', async () => {
    const memory = new InMemoryMemory({ db: new InMemoryDB() });
    const threadId = 'clear-owner-thread';
    const resourceId = 'clear-owner-current';
    const record = await memory.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: {},
    });

    await expect(memory.clearObservationalMemory(threadId, 'clear-owner-stale')).rejects.toThrow(
      /resource.*does not own/i,
    );
    await expect(memory.getObservationalMemory(threadId, resourceId)).resolves.toMatchObject({ id: record.id });
  });

  it('rejects a recreated record with the same owner when its identity changed', async () => {
    const memory = new InMemoryMemory({ db: new InMemoryDB() });
    const threadId = 'clear-incarnation-thread';
    const resourceId = 'clear-incarnation-resource';
    const prior = await memory.initializeObservationalMemory({ threadId, resourceId, scope: 'thread', config: {} });
    await memory.clearObservationalMemory(threadId, resourceId);
    const current = await memory.initializeObservationalMemory({ threadId, resourceId, scope: 'thread', config: {} });

    await expect(memory.clearObservationalMemory(threadId, resourceId, { expectedRecordId: prior.id })).rejects.toThrow(
      /record changed/i,
    );
    await expect(memory.getObservationalMemory(threadId, resourceId)).resolves.toMatchObject({ id: current.id });
  });
});

describe('InMemoryMemory listMessages hasMore with include and a date filter', () => {
  let store: InMemoryMemory;
  const ids = Array.from({ length: 10 }, (_, minute) => `m${minute}`);
  // The filter keeps m4..m9; m0..m3 are outside it.
  const dateRange = { start: new Date(Date.UTC(2024, 0, 1, 0, 4)) };

  beforeEach(async () => {
    store = new InMemoryMemory({ db: new InMemoryDB() });
    await store.saveMessages({
      messages: ids.map((id, minute) =>
        makeMessage({ id, threadId: 'thread-1', resourceId: 'resource-1', text: id, minute }),
      ),
    });
  });

  it('reports more pages when include adds messages from outside the filter', async () => {
    const result = await store.listMessages({
      threadId: 'thread-1',
      perPage: 2,
      page: 0,
      filter: { dateRange },
      include: ['m0', 'm1', 'm2', 'm3'].map(id => ({ id })),
    });

    expect(result.total).toBe(6);
    expect(result.messages.map(message => message.id)).toEqual(['m0', 'm1', 'm2', 'm3', 'm4', 'm5']);
    expect(result.hasMore).toBe(true);
  });

  it('reports no more pages on the last page when include adds a message from outside the filter', async () => {
    const result = await store.listMessages({
      threadId: 'thread-1',
      perPage: 2,
      page: 2,
      filter: { dateRange },
      include: [{ id: 'm0' }],
    });

    expect(result.total).toBe(6);
    expect(result.messages.map(message => message.id)).toEqual(['m0', 'm8', 'm9']);
    expect(result.hasMore).toBe(false);
  });

  it('reports no more pages when include returns every filtered message', async () => {
    const result = await store.listMessages({
      threadId: 'thread-1',
      perPage: 2,
      page: 0,
      filter: { dateRange },
      include: ['m6', 'm7', 'm8', 'm9'].map(id => ({ id })),
    });

    expect(result.messages.map(message => message.id)).toEqual(['m4', 'm5', 'm6', 'm7', 'm8', 'm9']);
    expect(result.hasMore).toBe(false);
  });
});

describe('InMemoryMemory updateThread partial updates', () => {
  it('leaves the stored title alone when only metadata is provided', async () => {
    const memory = new InMemoryMemory({ db: new InMemoryDB() });
    await memory.saveThread({
      thread: {
        id: 'thread-1',
        resourceId: 'resource-1',
        title: 'Generated title',
        metadata: { a: 1 },
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    });

    const updated = await memory.updateThread({ id: 'thread-1', metadata: { b: 2 } });

    expect(updated.title).toBe('Generated title');
    expect(updated.metadata).toEqual({ a: 1, b: 2 });
  });
});

describe('InMemoryMemory thread storage boundaries', () => {
  it('isolates nested clone metadata across clone ingress, clone results, and reads', async () => {
    class RuntimeHandle {
      readonly id = 'live-runtime';
    }

    const db = new InMemoryDB();
    const memory = new InMemoryMemory({ db });
    const createdAt = new Date('2026-01-01T00:00:00.000Z');
    const runtimeHandle = new RuntimeHandle();
    const cloneMetadata = {
      cloneOptions: {
        labels: ['persisted'],
        runtimeHandle,
      },
    };
    await memory.saveThread({
      thread: {
        id: 'metadata-source',
        resourceId: 'metadata-resource',
        createdAt,
        updatedAt: createdAt,
      },
    });
    const clone = await memory.cloneThread({
      sourceThreadId: 'metadata-source',
      newThreadId: 'metadata-clone',
      metadata: cloneMetadata,
    });

    cloneMetadata.cloneOptions.labels.push('caller-input-mutation');
    const returnedCloneOptions = clone.thread.metadata?.cloneOptions as {
      labels: string[];
      runtimeHandle: RuntimeHandle;
    };
    expect(returnedCloneOptions.labels).toEqual(['persisted']);
    expect(returnedCloneOptions.runtimeHandle).toBe(runtimeHandle);

    returnedCloneOptions.labels.push('clone-result-mutation');
    const fetched = await memory.getThreadById({ threadId: 'metadata-clone' });
    if (!fetched) throw new Error('Expected cloned thread.');
    const fetchedCloneOptions = fetched.metadata?.cloneOptions as { labels: string[] };
    expect(fetchedCloneOptions.labels).toEqual(['persisted']);

    fetchedCloneOptions.labels.push('getter-mutation');
    await expect(memory.getThreadById({ threadId: 'metadata-clone' })).resolves.toMatchObject({
      metadata: { cloneOptions: { labels: ['persisted'] } },
    });
  });

  it('keeps cloned governed metadata separate from caller and persisted objects', async () => {
    const db = new InMemoryDB();
    const memory = new InMemoryMemory({ db });
    const createdAt = new Date('2026-01-01T00:00:00.000Z');
    await memory.saveThread({
      thread: {
        id: 'source-thread',
        resourceId: 'source-resource',
        title: 'Source',
        createdAt,
        updatedAt: createdAt,
      },
    });
    const workingMemoryControl = {
      revision: 1,
      protectedPaths: ['/profile/name'],
      provenance: {
        '/profile/name': {
          source: 'owner',
          revision: 1,
          updatedAt: '2026-01-01T00:00:00.000Z',
        },
      },
    };

    const clone = await memory.cloneThread({
      sourceThreadId: 'source-thread',
      newThreadId: 'cloned-thread',
      metadata: {
        workingMemory: '{"profile":{"name":"Ada"}}',
        mastra: { workingMemory: workingMemoryControl },
      },
    });
    const stored = db.threads.get('cloned-thread');
    if (!stored) throw new Error('Expected cloned thread to be persisted.');
    const returnedControl = (clone.thread.metadata?.mastra as Record<string, unknown>)
      .workingMemory as typeof workingMemoryControl;
    const storedControl = (stored.metadata?.mastra as Record<string, unknown>)
      .workingMemory as typeof workingMemoryControl;

    expect(clone.thread).not.toBe(stored);
    expect(clone.thread.metadata).not.toBe(stored.metadata);
    expect(returnedControl).not.toBe(storedControl);
    workingMemoryControl.revision = 99;
    workingMemoryControl.protectedPaths.push('/tampered');
    expect(storedControl).toMatchObject({ revision: 1, protectedPaths: ['/profile/name'] });
    expect(() => returnedControl.protectedPaths.push('/caller-mutation')).toThrow(TypeError);
    await expect(memory.getThreadById({ threadId: 'cloned-thread' })).resolves.toMatchObject({
      metadata: {
        mastra: {
          workingMemory: { revision: 1, protectedPaths: ['/profile/name'] },
        },
      },
    });
  });

  it('freezes cyclic controls without overflowing before validation rejects them', async () => {
    const db = new InMemoryDB();
    const memory = new InMemoryMemory({ db });
    const createdAt = new Date('2026-01-01T00:00:00.000Z');
    const cyclicControl = () => {
      const provenance: Record<string, unknown> = {};
      provenance['/invalid'] = provenance;
      return { revision: 1, protectedPaths: [], provenance };
    };

    const thread = await memory.saveThread({
      thread: {
        id: 'cyclic-control-thread',
        resourceId: 'cyclic-control-resource',
        metadata: { mastra: { workingMemory: cyclicControl() } },
        createdAt,
        updatedAt: createdAt,
      },
    });
    const resource = await memory.saveResource({
      resource: {
        id: 'cyclic-control-resource',
        metadata: { mastra: { workingMemory: cyclicControl() } },
        createdAt,
        updatedAt: createdAt,
      },
    });

    expect(Object.isFrozen((thread.metadata?.mastra as Record<string, unknown>).workingMemory)).toBe(true);
    expect(Object.isFrozen((resource.metadata?.mastra as Record<string, unknown>).workingMemory)).toBe(true);
    await expect(
      memory.getWorkingMemorySnapshot({
        scope: 'thread',
        resourceId: 'cyclic-control-resource',
        threadId: 'cyclic-control-thread',
      }),
    ).rejects.toThrow('Stored working-memory controls are invalid.');
    await expect(
      memory.getWorkingMemorySnapshot({ scope: 'resource', resourceId: 'cyclic-control-resource' }),
    ).rejects.toThrow('Stored working-memory controls are invalid.');
  });

  it('keeps metadata undefined unless existing governed controls must be preserved', async () => {
    const db = new InMemoryDB();
    const memory = new InMemoryMemory({ db });
    const createdAt = new Date('2026-01-01T00:00:00.000Z');
    const thread = {
      id: 'shape-thread',
      resourceId: 'shape-resource',
      title: 'No metadata',
      createdAt,
      updatedAt: createdAt,
    };

    const saved = await memory.saveThread({ thread });

    expect(saved.metadata).toBeUndefined();
    expect(db.threads.get(thread.id)?.metadata).toBeUndefined();
    await expect(memory.getThreadById({ threadId: thread.id })).resolves.toMatchObject({ metadata: undefined });

    const governed = await memory.applyWorkingMemoryUpdate({
      scope: 'thread',
      resourceId: thread.resourceId,
      threadId: thread.id,
      value: '{"preference":"concise"}',
      expectedRevision: 0,
      source: 'owner',
      protectPaths: ['/preference'],
    });
    const resaved = await memory.saveThread({
      thread: { ...thread, updatedAt: new Date('2026-01-02T00:00:00.000Z') },
    });

    expect(resaved.metadata).toMatchObject({
      workingMemory: '{"preference":"concise"}',
      mastra: { workingMemory: { revision: 1, protectedPaths: ['/preference'] } },
    });
    await expect(
      memory.getWorkingMemorySnapshot({ scope: 'thread', resourceId: thread.resourceId, threadId: thread.id }),
    ).resolves.toEqual(governed);
  });
});

describe('InMemoryMemory swapBufferedReflectionToActive under a takeover', () => {
  const scopes = new AsyncLocalStorage<RunFenceScope | undefined>();
  const context = setRunFenceContext({ current: () => scopes.getStore(), run: (s, f) => scopes.run(s, f) });
  const inFence = <T>(fence: RunFence, fn: () => T): T => context.run({ fenceFor: () => fence }, fn);
  const bufferReflection = (memory: InMemoryMemory, id: string, reflection: string) =>
    memory.updateBufferedReflection({
      id,
      reflection,
      tokenCount: 1,
      inputTokenCount: 1,
      reflectedObservationLineCount: 0,
    });

  it('keeps a reflection the new owner buffers while a superseded swap is in flight', async () => {
    const memory = new InMemoryMemory({ db: new InMemoryDB() });
    const fenceA = { runId: 'run-1', generation: 1, ownerId: 'owner-a' };
    const fenceB = { runId: 'run-1', generation: 2, ownerId: 'owner-b' };
    await memory.raiseRunFence(fenceA);
    const record = await memory.initializeObservationalMemory({
      threadId: null,
      resourceId: 'resource-1',
      scope: 'resource',
      config: { observationThreshold: 5000, reflectionThreshold: 40000 },
    });
    await inFence(fenceA, () => bufferReflection(memory, record.id, 'a reflection'));

    // Start A's swap, then take over and buffer as B before the swap settles.
    const swap = inFence(fenceA, () => memory.swapBufferedReflectionToActive({ currentRecord: record, tokenCount: 1 }));
    const takeover = memory.raiseRunFence(fenceB);
    const write = inFence(fenceB, () => bufferReflection(memory, record.id, 'b reflection'));
    await Promise.all([swap, takeover, write]);

    const history = await memory.getObservationalMemoryHistory(null, 'resource-1');
    expect(history.find(r => r.id === record.id)?.bufferedReflection).toBe('b reflection');
  });
});

describe('InMemoryMemory PF-4802 fenced OM initialization, retraction, deleteThread, and conditional erasure', () => {
  const scopes = new AsyncLocalStorage<RunFenceScope | undefined>();
  const context = setRunFenceContext({ current: () => scopes.getStore(), run: (s, f) => scopes.run(s, f) });
  const inFence = <T>(fence: RunFence, fn: () => T): T => context.run({ fenceFor: () => fence }, fn);

  it('fences initializeObservationalMemory, retractObservationalMemory, and deleteThread under stale fences', async () => {
    const memory = new InMemoryMemory({ db: new InMemoryDB() });
    const fenceA: RunFence = { runId: 'run-fenced-ops', generation: 1, ownerId: 'owner-a' };
    const fenceB: RunFence = { runId: 'run-fenced-ops', generation: 2, ownerId: 'owner-b' };
    await memory.raiseRunFence(fenceA);

    const threadId = 'thread-fenced-ops';
    const resourceId = 'resource-fenced-ops';
    await memory.saveThread({
      thread: { id: threadId, resourceId, title: 'seed', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
      fence: fenceA,
    });
    const record = await inFence(fenceA, () =>
      memory.initializeObservationalMemory({ threadId, resourceId, scope: 'thread', config: {} }),
    );
    expect(record.threadId).toBe(threadId);

    await memory.raiseRunFence(fenceB);

    await expect(
      inFence(fenceA, () =>
        memory.initializeObservationalMemory({
          threadId: 'thread-stale-init',
          resourceId,
          scope: 'thread',
          config: {},
        }),
      ),
    ).rejects.toThrow(/Rejected initializeObservationalMemory/);
    await expect(memory.getObservationalMemory('thread-stale-init', resourceId)).resolves.toBeNull();

    await expect(inFence(fenceA, () => memory.retractObservationalMemory({ threadId, resourceId }))).rejects.toThrow(
      /Rejected retractObservationalMemory/,
    );
    await expect(memory.getObservationalMemory(threadId, resourceId)).resolves.toMatchObject({ id: record.id });

    await expect(inFence(fenceA, () => memory.deleteThread({ threadId }))).rejects.toThrow(/Rejected deleteThread/);
    await expect(memory.getThreadById({ threadId })).resolves.toMatchObject({ id: threadId });
  });

  it('resets observed thread OM cursor atomically without touching resource WM or resource OM and enforces requireUnobserved', async () => {
    const memory = new InMemoryMemory({ db: new InMemoryDB() });
    const resourceId = 'resource-cursor-reset';
    const threadId = 'thread-cursor-reset';
    await memory.saveResource({
      resource: {
        id: resourceId,
        workingMemory: '# User\n- Prefers concise answers',
        metadata: {},
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    });
    const resourceOm = await memory.initializeObservationalMemory({
      threadId: null,
      resourceId,
      scope: 'resource',
      config: { _managedWorkingMemoryScope: 'resource' },
    });
    await memory.saveThread({
      thread: {
        id: threadId,
        resourceId,
        title: 'Derived Title',
        metadata: { workingMemory: '# Thread Notes', mastra: { om: { threadTitle: 'Derived Title' } } },
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    });
    const initialThreadOm = await memory.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: { _managedWorkingMemoryScope: 'resource' },
    });
    await memory.updateActiveObservations({
      id: initialThreadOm.id,
      observations: 'Observed native turn',
      tokenCount: 10,
      lastObservedAt: new Date('2026-10-01T12:00:00Z'),
    });

    const resetOm = await memory.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: { _managedWorkingMemoryScope: 'resource' },
      resetObservedThreadCursor: true,
    });
    expect(resetOm.id).not.toBe(initialThreadOm.id);
    expect(resetOm.lastObservedAt).toBeUndefined();

    // Resource WM, resource OM, and thread WM stay intact; only thread mastra.om is cleared.
    await expect(memory.getResourceById({ resourceId })).resolves.toMatchObject({
      workingMemory: '# User\n- Prefers concise answers',
    });
    await expect(memory.getObservationalMemory(null, resourceId)).resolves.toMatchObject({ id: resourceOm.id });
    const updatedThread = await memory.getThreadById({ threadId });
    expect(updatedThread?.metadata?.workingMemory).toBe('# Thread Notes');
    expect((updatedThread?.metadata?.mastra as Record<string, unknown> | undefined)?.om).toBeUndefined();

    // saveMessages with requireUnobservedObservationalMemory rejects writes once a concurrent observer advances lastObservedAt.
    const guard = { recordId: resetOm.id, threadId, resourceId };
    await memory.updateActiveObservations({
      id: resetOm.id,
      observations: 'Concurrent observer advanced cursor',
      tokenCount: 5,
      lastObservedAt: new Date('2026-10-01T13:00:00Z'),
    });
    await expect(
      memory.saveMessages({
        messages: [
          {
            id: 'msg-late',
            threadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: new Date('2026-09-01T00:00:00Z'),
            content: { format: 2, parts: [{ type: 'text', text: 'older imported message' }] },
          },
        ],
        observationalMemorySourceWriteGuard: guard,
        requireUnobservedObservationalMemory: true,
      }),
    ).rejects.toThrow(/already observed/);
  });

  it('supports atomic fenced eraseThreadConditionally with delete-messages, erase-thread, ceiling, and rollback', async () => {
    const memory = new InMemoryMemory({ db: new InMemoryDB() });
    const resourceId = 'resource-cond-erase';
    const threadId = 'thread-cond-erase';
    const runId = 'seed:cond-erase';
    const fence1: RunFence = { runId, generation: 1, ownerId: 'owner-1' };
    const fence2: RunFence = { runId, generation: 2, ownerId: 'owner-2' };
    await memory.raiseRunFence(fence1);
    await memory.saveResource({
      resource: {
        id: resourceId,
        workingMemory: '# Global WM',
        metadata: {},
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    });
    await memory.saveThread({
      thread: {
        id: threadId,
        resourceId,
        title: 'Imported',
        metadata: { papersflowImportedContinuation: { version: 1 } },
        createdAt: new Date(),
        updatedAt: new Date(),
      },
      fence: fence1,
    });
    await memory.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: { _managedWorkingMemoryScope: 'resource' },
      fence: fence1,
    });
    await memory.saveMessages({
      messages: [
        {
          id: 'seed-1',
          threadId,
          resourceId,
          role: 'user',
          type: 'v2',
          createdAt: new Date('2026-01-01T00:00:00Z'),
          content: { format: 2, parts: [{ type: 'text', text: 'seeded' }], metadata: { seeded: true } },
        },
        {
          id: 'native-1',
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

    // Rejects erase-thread if non-deleted messages remain.
    await expect(
      memory.eraseThreadConditionally({
        threadId,
        resourceId,
        fence: fence1,
        decide: () => ({ action: 'erase-thread', deleteMessageIds: ['seed-1'] }),
      }),
    ).rejects.toThrow(/non-deleted messages remain/);

    // Selective delete-messages keeps native-1, thread, OM, and resource WM.
    const selective = await memory.eraseThreadConditionally({
      threadId,
      resourceId,
      fence: fence1,
      decide: ({ messages }) => ({
        action: 'delete-messages',
        deleteMessageIds: messages.filter(m => m.id === 'seed-1').map(m => m.id),
      }),
    });
    expect(selective).toMatchObject({ deletedThread: false, deletedMessageIds: ['seed-1'], clearedScopes: [] });
    expect((await memory.listMessages({ threadId })).messages.map(m => m.id)).toEqual(['native-1']);
    await expect(memory.getThreadById({ threadId })).resolves.not.toBeNull();
    await expect(memory.getResourceById({ resourceId })).resolves.toMatchObject({ workingMemory: '# Global WM' });

    // Ceiling blocks once generation moves past maxGeneration.
    await memory.raiseRunFence(fence2);
    await expect(
      memory.eraseThreadConditionally({
        threadId,
        resourceId,
        fenceCeiling: { runId, maxGeneration: 1 },
        decide: () => ({ action: 'erase-thread', deleteMessageIds: ['native-1'] }),
      }),
    ).rejects.toThrow(/Rejected eraseThreadConditionally/);

    // Decide error rolls back without deleting anything.
    await expect(
      memory.eraseThreadConditionally({
        threadId,
        resourceId,
        fence: fence2,
        decide: () => {
          throw new Error('custom_provenance_abort');
        },
      }),
    ).rejects.toThrow('custom_provenance_abort');
    await expect(memory.getThreadById({ threadId })).resolves.not.toBeNull();

    // Full erase-thread deletes remaining message, thread OM, and thread row while preserving resource WM.
    const erased = await memory.eraseThreadConditionally({
      threadId,
      resourceId,
      fence: fence2,
      decide: ({ messages }) => ({ action: 'erase-thread', deleteMessageIds: messages.map(m => m.id) }),
    });
    expect(erased).toMatchObject({
      deletedThread: true,
      deletedMessageIds: ['native-1'],
      clearedScopes: ['thread'],
      clearedResourceWorkingMemory: false,
    });
    await expect(memory.getThreadById({ threadId })).resolves.toBeNull();
    await expect(memory.getObservationalMemory(threadId, resourceId)).resolves.toBeNull();
    await expect(memory.getResourceById({ resourceId })).resolves.toMatchObject({ workingMemory: '# Global WM' });
  });

  it('rejects empty threadId, async/invalid decide actions, enforces ambient fence on working-memory thread mutations, and rolls back in-memory cursor reset', async () => {
    const memory = new InMemoryMemory({ db: new InMemoryDB() });
    const resourceId = 'res-hardening';
    const threadId = 'thr-hardening';
    const resourceOm = await memory.initializeObservationalMemory({
      threadId: null,
      resourceId,
      scope: 'resource',
      config: {},
    });

    // Empty threadId must never touch resource-scoped OM.
    await expect(
      memory.eraseThreadConditionally({
        threadId: '',
        resourceId,
        decide: () => ({ action: 'erase-thread', deleteMessageIds: [] }),
      }),
    ).rejects.toThrow(/non-empty threadId/);
    await expect(memory.getObservationalMemory(null, resourceId)).resolves.toMatchObject({ id: resourceOm.id });

    // Async decide returning a Promise and invalid action names must fail closed without erasing an empty thread.
    await memory.saveThread({
      thread: { id: threadId, resourceId, title: 'Keep', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
    });
    await expect(
      memory.eraseThreadConditionally({
        threadId,
        resourceId,
        decide: (async () => ({ action: 'noop' })) as unknown as () => { action: 'noop' },
      }),
    ).rejects.toThrow(/synchronously return a decision object/);
    await expect(
      memory.eraseThreadConditionally({
        threadId,
        resourceId,
        decide: () => ({ action: 'bogus' as 'noop' }),
      }),
    ).rejects.toThrow(/invalid action/);
    await expect(memory.getThreadById({ threadId })).resolves.not.toBeNull();

    // Unrelated runId on fenceCeiling must not compare against a different fence's generation.
    const fenceRunA: RunFence = { runId: 'run-a', generation: 5, ownerId: 'owner-a' };
    await memory.raiseRunFence(fenceRunA);
    await expect(
      memory.eraseThreadConditionally({
        threadId,
        resourceId,
        fence: fenceRunA,
        fenceCeiling: { runId: 'run-b', maxGeneration: 1 },
        decide: () => ({ action: 'noop' }),
      }),
    ).resolves.toMatchObject({ deletedThread: false });

    // Managed working-memory thread mutation honors ambient run fencing.
    const staleFence: RunFence = { runId: 'run-wm', generation: 1, ownerId: 'owner-1' };
    const liveFence: RunFence = { runId: 'run-wm', generation: 2, ownerId: 'owner-2' };
    await memory.raiseRunFence(staleFence);
    await memory.raiseRunFence(liveFence);
    await expect(
      inFence(staleFence, () =>
        memory.mutateThreadWithWorkingMemory({
          mutation: {
            type: 'save',
            thread: {
              id: 'thr-wm',
              resourceId,
              title: 'stale',
              metadata: {},
              createdAt: new Date(),
              updatedAt: new Date(),
            },
          },
          workingMemory: { type: 'require-ungoverned' },
        }),
      ),
    ).rejects.toThrow(/Rejected mutateThreadWithWorkingMemory/);
    await expect(memory.getThreadById({ threadId: 'thr-wm' })).resolves.toBeNull();

    // Cursor reset rolls back completely if cloning config throws.
    const threadOm = await memory.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: {},
    });
    await memory.updateActiveObservations({
      id: threadOm.id,
      observations: 'keep me on rollback',
      tokenCount: 4,
      lastObservedAt: new Date('2026-10-01T12:00:00Z'),
    });
    const throwingConfig = {};
    Object.defineProperty(throwingConfig, 'boom', {
      enumerable: true,
      get() {
        throw new Error('config_clone_boom');
      },
    });
    await expect(
      memory.initializeObservationalMemory({
        threadId,
        resourceId,
        scope: 'thread',
        config: throwingConfig,
        resetObservedThreadCursor: true,
      }),
    ).rejects.toThrow('config_clone_boom');
    await expect(memory.getObservationalMemory(threadId, resourceId)).resolves.toMatchObject({
      id: threadOm.id,
      activeObservations: 'keep me on rollback',
    });

    // Mutating input.threadId inside decide must never redirect deletion to another thread.
    const threadX = 'thr-x-immutable';
    const threadY = 'thr-y-immutable';
    await memory.saveThread({
      thread: { id: threadX, resourceId, title: 'X', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
    });
    await memory.saveThread({
      thread: { id: threadY, resourceId, title: 'Y', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
    });
    const mutableInput = {
      threadId: threadX,
      resourceId,
      decide: () => {
        mutableInput.threadId = threadY;
        return { action: 'erase-thread' as const, deleteMessageIds: [] };
      },
    };
    await memory.eraseThreadConditionally(mutableInput);
    await expect(memory.getThreadById({ threadId: threadX })).resolves.toBeNull();
    await expect(memory.getThreadById({ threadId: threadY })).resolves.toMatchObject({ id: threadY });

    // Reentrant raiseRunFence inside decide must invalidate an already-checked fence before mutation.
    const runReent = 'run-reent';
    const reentFence1: RunFence = { runId: runReent, generation: 1, ownerId: 'owner-1' };
    const reentFence2: RunFence = { runId: runReent, generation: 2, ownerId: 'owner-2' };
    await memory.raiseRunFence(reentFence1);
    await expect(
      memory.eraseThreadConditionally({
        threadId: threadY,
        resourceId,
        fence: reentFence1,
        decide: () => {
          void memory.raiseRunFence(reentFence2);
          return { action: 'erase-thread', deleteMessageIds: [] };
        },
      }),
    ).rejects.toThrow(/Rejected eraseThreadConditionally/);
    await expect(memory.getThreadById({ threadId: threadY })).resolves.toMatchObject({ id: threadY });

    // Rejecting async decide must not emit unhandledRejection.
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on('unhandledRejection', onUnhandled);
    try {
      await expect(
        memory.eraseThreadConditionally({
          threadId: threadY,
          resourceId,
          decide: (async () => {
            throw new Error('async_boom');
          }) as unknown as () => { action: 'noop' },
        }),
      ).rejects.toThrow(/synchronously return a decision object/);
      await new Promise(resolve => setImmediate(resolve));
      expect(unhandled).toEqual([]);
    } finally {
      process.off('unhandledRejection', onUnhandled);
    }

    // Cursor reset checks ownership across ALL generations even when the head is unobserved gen-0.
    const mixedThreadId = 'thr-mixed-om';
    await memory.initializeObservationalMemory({
      threadId: mixedThreadId,
      resourceId,
      scope: 'thread',
      config: {},
    });
    await memory.insertObservationalMemoryRecord({
      id: 'foreign-gen',
      scope: 'thread',
      threadId: mixedThreadId,
      resourceId: 'other-resource',
      createdAt: new Date(Date.now() + 1000),
      updatedAt: new Date(Date.now() + 1000),
      originType: 'initial',
      generationCount: 0,
      activeObservations: '',
      totalTokensObserved: 0,
      observationTokenCount: 0,
      pendingMessageTokens: 0,
      isReflecting: false,
      isObserving: false,
      isBufferingObservation: false,
      isBufferingReflection: false,
      lastBufferedAtTokens: 0,
      lastBufferedAtTime: null,
      config: {},
      supersededBy: null,
    });
    await expect(
      memory.initializeObservationalMemory({
        threadId: mixedThreadId,
        resourceId,
        scope: 'thread',
        config: {},
        resetObservedThreadCursor: true,
      }),
    ).rejects.toThrow(/does not belong to the requested resource/);

    // Same-ID OM mutation during decide is detected and rolled back cleanly.
    const omMutThread = 'thr-om-mut';
    await memory.saveThread({
      thread: { id: omMutThread, resourceId, title: 'OM', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
    });
    const omMutRecord = await memory.initializeObservationalMemory({
      threadId: omMutThread,
      resourceId,
      scope: 'thread',
      config: {},
    });
    await expect(
      memory.eraseThreadConditionally({
        threadId: omMutThread,
        resourceId,
        decide: () => {
          void memory.commitActiveObservations({
            id: omMutRecord.id,
            observations: 'reentrant observation',
            tokenCount: 5,
            lastObservedAt: new Date('2026-10-02T00:00:00Z'),
          });
          return { action: 'erase-thread', deleteMessageIds: [] };
        },
      }),
    ).rejects.toThrow(/changed reentrantly/);
    await expect(memory.getObservationalMemory(omMutThread, resourceId)).resolves.toMatchObject({
      id: omMutRecord.id,
      activeObservations: '',
      lastObservedAt: undefined,
    });

    // Getter on decision object raising the fence is caught by post-materialization fence revalidation.
    const runGetter = 'run-getter';
    const getterFence1: RunFence = { runId: runGetter, generation: 1, ownerId: 'owner-1' };
    const getterFence2: RunFence = { runId: runGetter, generation: 2, ownerId: 'owner-2' };
    await memory.raiseRunFence(getterFence1);
    await expect(
      memory.eraseThreadConditionally({
        threadId: omMutThread,
        resourceId,
        fence: getterFence1,
        decide: () => ({
          action: 'erase-thread',
          get deleteMessageIds() {
            void memory.raiseRunFence(getterFence2);
            return [];
          },
        }),
      }),
    ).rejects.toThrow(/Rejected eraseThreadConditionally/);
    await expect(memory.getThreadById({ threadId: omMutThread })).resolves.toMatchObject({ id: omMutThread });

    // After rollback, OM records (including on unrelated threads) stay unfrozen so later observation commits succeed.
    const unrelatedThread = 'thr-unrelated-om';
    const unrelatedOm = await memory.initializeObservationalMemory({
      threadId: unrelatedThread,
      resourceId,
      scope: 'thread',
      config: {},
    });
    await expect(
      memory.eraseThreadConditionally({
        threadId: omMutThread,
        resourceId,
        decide: () => {
          throw new Error('force-rollback');
        },
      }),
    ).rejects.toThrow('force-rollback');
    await expect(
      memory.commitActiveObservations({
        id: unrelatedOm.id,
        observations: 'post-rollback observation succeeds',
        tokenCount: 4,
        lastObservedAt: new Date('2026-10-03T00:00:00Z'),
      }),
    ).resolves.toMatchObject({ applied: true });
    await expect(
      memory.commitActiveObservations({
        id: omMutRecord.id,
        observations: 'target thread observation succeeds too',
        tokenCount: 4,
        lastObservedAt: new Date('2026-10-03T00:00:00Z'),
      }),
    ).resolves.toMatchObject({ applied: true });

    // Mutating a shared ambient RunFence object inside decide cannot defeat fence revalidation.
    const ambientStorage = new AsyncLocalStorage<RunFenceScope | undefined>();
    const ambientContext = setRunFenceContext({
      current: () => ambientStorage.getStore(),
      run: (scope, fn) => ambientStorage.run(scope, fn),
    });
    const ambientRunId = 'run-ambient-mutable';
    const mutableAmbientFence = { runId: ambientRunId, generation: 1, ownerId: 'owner-1' };
    await memory.raiseRunFence({ ...mutableAmbientFence });
    await expect(
      ambientContext.run({ fenceFor: () => mutableAmbientFence }, () =>
        memory.eraseThreadConditionally({
          threadId: omMutThread,
          resourceId,
          decide: () => {
            void memory.raiseRunFence({ runId: ambientRunId, generation: 2, ownerId: 'owner-2' });
            mutableAmbientFence.generation = 2;
            mutableAmbientFence.ownerId = 'owner-2';
            return { action: 'erase-thread', deleteMessageIds: [] };
          },
        }),
      ),
    ).rejects.toThrow(/Rejected eraseThreadConditionally/);

    // Reentrant resource-OM mutation and date-only orphaned message update during decide are detected.
    const resOm = await memory.initializeObservationalMemory({
      threadId: null,
      resourceId,
      scope: 'resource',
      config: {},
    });
    await expect(
      memory.eraseThreadConditionally({
        threadId: omMutThread,
        resourceId,
        decide: () => {
          void memory.commitActiveObservations({
            id: resOm.id,
            observations: 'reentrant resource om',
            tokenCount: 3,
            lastObservedAt: new Date('2026-10-04T00:00:00Z'),
          });
          return { action: 'delete-messages', deleteMessageIds: [], retractObservationalMemory: true };
        },
      }),
    ).rejects.toThrow(/changed reentrantly/);

    const orphanThread = 'thr-orphan-date-mut';
    const orphanMsgId = 'msg-orphan-date';
    await memory.saveMessages({
      messages: [makeMessage({ id: orphanMsgId, threadId: orphanThread, resourceId, text: 'orphan', minute: 1 })],
    });
    await expect(
      memory.eraseThreadConditionally({
        threadId: orphanThread,
        resourceId,
        decide: () => {
          void memory.saveMessages({
            messages: [makeMessage({ id: orphanMsgId, threadId: orphanThread, resourceId, text: 'orphan', minute: 9 })],
          });
          return { action: 'delete-messages', deleteMessageIds: [orphanMsgId] };
        },
      }),
    ).rejects.toThrow(/changed reentrantly/);

    // Empty fenceCeiling.runId is rejected.
    await expect(
      memory.eraseThreadConditionally({
        threadId: omMutThread,
        resourceId,
        fenceCeiling: { runId: '   ', maxGeneration: 1 },
        decide: () => ({ action: 'noop' }),
      }),
    ).rejects.toThrow(/Rejected eraseThreadConditionally/);

    // Stored object with custom toJSON side effects cannot mutate fences during final revalidation.
    const toJsonThread = 'thr-tojson-reval';
    const toJsonRunId = 'run-tojson';
    const toJsonFence1: RunFence = { runId: toJsonRunId, generation: 1, ownerId: 'owner-1' };
    const toJsonFence2: RunFence = { runId: toJsonRunId, generation: 2, ownerId: 'owner-2' };
    await memory.raiseRunFence(toJsonFence1);
    let toJsonInvoked = false;
    await memory.saveThread({
      thread: {
        id: toJsonThread,
        resourceId,
        title: 'toJSON',
        metadata: {
          tricky: {
            toJSON() {
              toJsonInvoked = true;
              void memory.raiseRunFence(toJsonFence2);
              return {};
            },
          },
        },
        createdAt: new Date(),
        updatedAt: new Date(),
      },
      fence: toJsonFence1,
    });
    await memory.eraseThreadConditionally({
      threadId: toJsonThread,
      resourceId,
      fence: toJsonFence1,
      decide: () => ({ action: 'noop' }),
    });
    expect(toJsonInvoked).toBe(false);

    // initializeObservationalMemory evaluates input.fence getter only once.
    const singleReadThread = 'thr-single-fence-read';
    const staleResetFence: RunFence = { runId: toJsonRunId, generation: 1, ownerId: 'owner-1' };
    const liveResetFence: RunFence = { runId: toJsonRunId, generation: 2, ownerId: 'owner-2' };
    await memory.raiseRunFence(liveResetFence);
    let fenceReads = 0;
    await expect(
      memory.initializeObservationalMemory({
        threadId: singleReadThread,
        resourceId,
        scope: 'thread',
        config: {},
        resetObservedThreadCursor: true,
        get fence() {
          fenceReads += 1;
          return fenceReads === 1 ? staleResetFence : liveResetFence;
        },
      }),
    ).rejects.toThrow(/Rejected initializeObservationalMemory/);
    expect(fenceReads).toBe(1);

    // Non-plain mutable config instances do not alias stored OM config, and retractObservationalMemory
    // snapshots coordinates before fence validation so getters cannot advance ownership after check.
    class MutableConfig {
      _managedWorkingMemoryScope: 'resource' | null = null;
    }
    const cfgInstance = new MutableConfig();
    const nonPlainThread = 'thr-nonplain-cfg';
    await memory.initializeObservationalMemory({
      threadId: nonPlainThread,
      resourceId,
      scope: 'thread',
      config: cfgInstance as unknown as Record<string, unknown>,
    });
    cfgInstance._managedWorkingMemoryScope = 'resource';
    const storedCfgOm = await memory.getObservationalMemory(nonPlainThread, resourceId);
    expect(storedCfgOm?.config?._managedWorkingMemoryScope).toBeNull();

    const retractRunId = 'run-retract-getter';
    const retractFence1: RunFence = { runId: retractRunId, generation: 1, ownerId: 'owner-1' };
    const retractFence2: RunFence = { runId: retractRunId, generation: 2, ownerId: 'owner-2' };
    await memory.raiseRunFence(retractFence1);
    await expect(
      memory.retractObservationalMemory({
        get resourceId() {
          void memory.raiseRunFence(retractFence2);
          return resourceId;
        },
        threadId: nonPlainThread,
        fence: retractFence1,
      }),
    ).rejects.toThrow(/Rejected retractObservationalMemory/);
    await expect(memory.getObservationalMemory(nonPlainThread, resourceId)).resolves.not.toBeNull();
  });

  it('treats buffered chunks and in-progress observation flags as activity for requireUnobservedObservationalMemory and resetObservedThreadCursor', async () => {
    const memory = new InMemoryMemory({ db: new InMemoryDB() });
    const resourceId = 'res-activity';
    const threadId = 'thr-activity';
    const now = new Date('2026-10-01T00:00:00Z');
    await memory.saveThread({
      thread: { id: threadId, resourceId, title: 'Activity', metadata: {}, createdAt: now, updatedAt: now },
    });

    const om1 = await memory.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: {},
    });
    await memory.setObservingFlag(om1.id, true);
    await expect(
      memory.saveMessages({
        messages: [
          {
            id: 'msg-while-observing',
            threadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: new Date(now.getTime() - 10_000),
            content: { format: 2, parts: [{ type: 'text', text: 'backfill while observing' }] },
          },
        ],
        observationalMemorySourceWriteGuard: { recordId: om1.id, threadId, resourceId },
        requireUnobservedObservationalMemory: true,
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);

    // resetObservedThreadCursor replaces the in-progress record even though lastObservedAt is still undefined.
    const om2 = await memory.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: {},
      resetObservedThreadCursor: true,
    });
    expect(om2.id).not.toBe(om1.id);
    expect(om2.isObserving).toBe(false);

    // Appending a buffered chunk (still lastObservedAt=undefined) also triggers both checks.
    await memory.appendBufferedObservations({
      id: om2.id,
      chunk: {
        cycleId: 'cyc-buffered-1',
        observations: 'Buffered summary',
        tokenCount: 5,
        messageIds: ['m1'],
        messageTokens: 10,
        lastObservedAt: now,
      },
      lastBufferedAtTime: now,
    });
    await expect(
      memory.saveMessages({
        messages: [
          {
            id: 'msg-while-buffered',
            threadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: new Date(now.getTime() - 10_000),
            content: { format: 2, parts: [{ type: 'text', text: 'backfill while buffered' }] },
          },
        ],
        observationalMemorySourceWriteGuard: { recordId: om2.id, threadId, resourceId },
        requireUnobservedObservationalMemory: true,
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);

    const om3 = await memory.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: {},
      resetObservedThreadCursor: true,
    });
    expect(om3.id).not.toBe(om2.id);
    expect(om3.bufferedObservationChunks ?? []).toHaveLength(0);
    expect(om3.lastBufferedAtTime).toBeNull();

    // resetObservedThreadCursor rotates even a pristine record and strips OM markers from stored messages.
    await memory.saveMessages({
      messages: [
        {
          id: 'msg-with-om-marker',
          threadId,
          resourceId,
          role: 'assistant',
          type: 'v2',
          createdAt: now,
          content: {
            format: 2,
            parts: [
              { type: 'text', text: 'Keep this reply' },
              {
                type: 'data-om-observation-end',
                data: { cycleId: 'c1', operationType: 'observation', recordId: om3.id },
              } as any,
              { type: 'data-om-activation', data: { cycleId: 'c1' } } as any,
            ],
          },
        },
      ],
    });
    const om4 = await memory.initializeObservationalMemory({
      threadId,
      resourceId,
      scope: 'thread',
      config: {},
      resetObservedThreadCursor: true,
    });
    expect(om4.id).not.toBe(om3.id);
    const cleanedMsgs = await memory.listMessagesById({ messageIds: ['msg-with-om-marker'] });
    expect(cleanedMsgs.messages[0]?.content.parts).toEqual([{ type: 'text', text: 'Keep this reply' }]);

    // Malformed sourceWriteSuccessor (missing/null predecessor) fails closed without retracting OM.
    await expect(
      memory.retractObservationalMemory({
        resourceId,
        threadId,
        sourceWriteSuccessor: { successorRecordId: 'bad-succ', predecessor: null as any },
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);
    expect((await memory.getObservationalMemory(threadId, resourceId))?.id).toBe(om4.id);

    // saveMessages is atomic against toJSON reentrancy and serialization failures.
    const toJsonThrowMsg = {
      id: 'msg-atomic-2',
      threadId,
      resourceId,
      role: 'user' as const,
      type: 'v2' as const,
      createdAt: now,
      content: {
        format: 2 as const,
        parts: [{ type: 'text' as const, text: 'boom' }],
        toJSON() {
          throw new Error('serialize_boom');
        },
      },
    };
    const threadBeforeAtomic = await memory.getThreadById({ threadId });
    await expect(
      memory.saveMessages({
        messages: [
          {
            id: 'msg-atomic-1',
            threadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: now,
            content: { format: 2, parts: [{ type: 'text', text: 'should roll back' }] },
          },
          toJsonThrowMsg as any,
        ],
        observationalMemorySourceWriteGuard: { recordId: om4.id, threadId, resourceId },
        requireUnobservedObservationalMemory: true,
      }),
    ).rejects.toThrow('serialize_boom');
    expect((await memory.listMessagesById({ messageIds: ['msg-atomic-1'] })).messages).toHaveLength(0);
    expect((await memory.getThreadById({ threadId }))?.updatedAt.getTime()).toBe(
      threadBeforeAtomic?.updatedAt.getTime(),
    );

    // eraseThreadConditionally rollback clones Map metadata so callback mutations do not persist on throw.
    const mapThread = 'thr-map-rollback';
    const metaMap = new Map<string, string>([['k', 'original']]);
    await memory.saveThread({
      thread: {
        id: mapThread,
        resourceId,
        title: 'MapMeta',
        metadata: { tags: metaMap },
        createdAt: now,
        updatedAt: now,
      },
    });
    await expect(
      memory.eraseThreadConditionally({
        threadId: mapThread,
        resourceId,
        decide: snapshot => {
          (snapshot.thread?.metadata?.tags as Map<string, string>).set('k', 'mutated');
          throw new Error('abort_after_map_mutation');
        },
      }),
    ).rejects.toThrow('abort_after_map_mutation');
    const restoredMapThread = await memory.getThreadById({ threadId: mapThread });
    expect((restoredMapThread?.metadata?.tags as Map<string, string>).get('k')).toBe('original');

    // Concurrent setObservingFlag owners do not clear each other's activity flag.
    await memory.setObservingFlag(om4.id, true, 'obs-owner-a');
    await memory.setObservingFlag(om4.id, true, 'obs-owner-b');
    await memory.setObservingFlag(om4.id, false, 'obs-owner-b');
    expect((await memory.getObservationalMemory(threadId, resourceId))?.isObserving).toBe(true);
    await memory.setObservingFlag(om4.id, false, 'obs-owner-a');
    expect((await memory.getObservationalMemory(threadId, resourceId))?.isObserving).toBe(false);

    // Guarded updateMessages rejects moving a message out of another thread.
    const otherThread = 'thr-other-owner';
    await memory.saveThread({
      thread: { id: otherThread, resourceId, title: 'Other', metadata: {}, createdAt: now, updatedAt: now },
    });
    await memory.saveMessages({
      messages: [
        {
          id: 'msg-from-other-thread',
          threadId: otherThread,
          resourceId,
          role: 'user',
          type: 'v2',
          createdAt: now,
          content: { format: 2, parts: [{ type: 'text', text: 'belongs to other thread' }] },
        },
      ],
    });
    await expect(
      memory.updateMessages({
        messages: [{ id: 'msg-from-other-thread', threadId, resourceId }],
        observationalMemorySourceWriteGuard: { recordId: om4.id, threadId, resourceId },
      }),
    ).rejects.toBeInstanceOf(ObservationalMemorySourceWriteConflictError);

    // resetObservedThreadCursor clears thread metadata.mastra.om even when no OM row exists.
    const clearedOmThread = 'thr-cleared-om-meta';
    await memory.saveThread({
      thread: {
        id: clearedOmThread,
        resourceId,
        title: 'Derived title',
        metadata: {
          mastra: {
            om: { threadTitle: 'Derived title', lastObservedMessageCursor: { id: 'm1', createdAt: now.toISOString() } },
          },
        },
        createdAt: now,
        updatedAt: now,
      },
    });
    await memory.initializeObservationalMemory({
      threadId: clearedOmThread,
      resourceId,
      scope: 'thread',
      config: {},
      resetObservedThreadCursor: true,
    });
    const clearedMetaThread = await memory.getThreadById({ threadId: clearedOmThread });
    expect((clearedMetaThread?.metadata as any)?.mastra?.om).toBeUndefined();

    // Ordinary typed updateMessages preserves stored content.metadata (such as
    // mastra.sealed); wholesale replacement happens only when replaceContent=true.
    const metaMsgId = 'msg-preserve-meta';
    await memory.saveMessages({
      messages: [
        {
          id: metaMsgId,
          threadId,
          resourceId,
          role: 'assistant',
          type: 'v2',
          createdAt: now,
          content: {
            format: 2,
            parts: [{ type: 'text', text: 'original' }],
            metadata: { mastra: { sealed: true }, providerMetadata: { secret: 'strip-me' } },
          },
        },
      ],
    });
    await memory.updateMessages({
      messages: [{ id: metaMsgId, content: { format: 2, parts: [{ type: 'text', text: 'edited' }] } }],
    });
    const afterNormalEdit = (await memory.listMessagesById({ messageIds: [metaMsgId] })).messages[0];
    expect((afterNormalEdit?.content.metadata as any)?.mastra?.sealed).toBe(true);
    expect((afterNormalEdit?.content.metadata as any)?.providerMetadata).toEqual({ secret: 'strip-me' });

    await memory.updateMessages({
      messages: [{ id: metaMsgId, content: { format: 2, parts: [{ type: 'text', text: 'filtered' }] } }],
      replaceContent: true,
    });
    const afterReplace = (await memory.listMessagesById({ messageIds: [metaMsgId] })).messages[0];
    expect(afterReplace?.content.metadata).toBeUndefined();

    // Reflection rollover strips transient _observingOwners from the new generation's metadata.
    const reflOm = await memory.initializeObservationalMemory({
      threadId: clearedOmThread,
      resourceId,
      scope: 'thread',
      config: {},
    });
    await memory.setObservingFlag(reflOm.id, true, 'active-observer-1');
    const reflGen = await memory.createReflectionGeneration({
      currentRecord: reflOm,
      reflection: 'reflected obs',
      tokenCount: 10,
    });
    expect(reflGen.isObserving).toBe(false);
    expect((reflGen.metadata as any)?._observingOwners).toBeUndefined();
    await memory.setObservingFlag(reflGen.id, true, 'next-observer-2');
    await memory.setObservingFlag(reflGen.id, false, 'next-observer-2');
    expect((await memory.getObservationalMemory(clearedOmThread, resourceId))?.isObserving).toBe(false);
  });
});

describe('InMemoryMemory swapBufferedReflectionToActive bufferedReflectionVerified', () => {
  const resourceId = 'resource-1';

  async function setup() {
    const memory = new InMemoryMemory({ db: new InMemoryDB() });
    const initial = await memory.initializeObservationalMemory({
      threadId: null,
      resourceId,
      scope: 'resource',
      config: { observationThreshold: 5000, reflectionThreshold: 40000 },
    });
    await memory.updateBufferedReflection({
      id: initial.id,
      reflection: 'a reflection',
      tokenCount: 1,
      inputTokenCount: 1,
      reflectedObservationLineCount: 0,
    });
    const live = await memory.getObservationalMemory(null, resourceId);
    if (!live) throw new Error('expected an observational memory head');
    return { memory, live };
  }

  async function expectReadsUnmarked(memory: InMemoryMemory) {
    const head = await memory.getObservationalMemory(null, resourceId);
    expect(head?.bufferedReflectionVerified).toBeUndefined();
    const history = await memory.getObservationalMemoryHistory(null, resourceId);
    expect(history.length).toBe(2);
    for (const record of history) {
      expect(record.bufferedReflectionVerified).toBeUndefined();
    }
  }

  it('marks the successor when the caller passes the live stored record', async () => {
    const { memory, live } = await setup();
    // Fork boundary cloning: getObservationalMemory returns a clone, not the live internal row.
    expect(await memory.getObservationalMemory(null, resourceId)).toEqual(live);
    const storedLive = (memory as any).getStoredObservationalMemoryHead(
      (memory as any).getObservationalMemoryKey(null, resourceId),
    );
    expect(storedLive).toEqual(live);

    const next = await memory.swapBufferedReflectionToActive({ currentRecord: storedLive, tokenCount: 1 });

    expect(next.id).not.toBe(live.id);
    expect(next.activeObservations).toBe('a reflection');
    expect(next.bufferedReflectionVerified).toBe(true);
    await expectReadsUnmarked(memory);
    const retired = (await memory.getObservationalMemoryHistory(null, resourceId)).find(r => r.id === live.id);
    expect(retired?.supersededBy).toBe(next.id);
    expect(retired?.bufferedReflection).toBeUndefined();
    expect(retired?.reflectedObservationLineCount).toBeUndefined();
  });

  it('marks the successor when the caller passes a copied snapshot with its buffered reflection', async () => {
    const { memory, live } = await setup();
    const snapshot = structuredClone(live);

    const next = await memory.swapBufferedReflectionToActive({ currentRecord: snapshot, tokenCount: 1 });

    expect(next.id).not.toBe(live.id);
    expect(next.bufferedReflectionVerified).toBe(true);
    await expectReadsUnmarked(memory);
  });

  it('leaves the successor unmarked when the snapshot carries no buffered reflection', async () => {
    const { memory, live } = await setup();
    const { bufferedReflection: _omitted, ...unchecked } = structuredClone(live);

    const next = await memory.swapBufferedReflectionToActive({ currentRecord: unchecked, tokenCount: 1 });

    expect(next.id).not.toBe(live.id);
    expect(next.activeObservations).toBe('a reflection');
    expect(next.bufferedReflectionVerified).toBeUndefined();
    await expectReadsUnmarked(memory);
  });

  it('leaves the head unmarked when a retry targets the superseded record', async () => {
    const { memory, live } = await setup();
    const snapshot = structuredClone(live);
    const next = await memory.swapBufferedReflectionToActive({ currentRecord: snapshot, tokenCount: 1 });

    const again = await memory.swapBufferedReflectionToActive({ currentRecord: snapshot, tokenCount: 1 });

    expect(again.id).toBe(next.id);
    expect(again.bufferedReflectionVerified).toBeUndefined();
    await expectReadsUnmarked(memory);
  });
});

describe('InMemoryMemory listThreads ties on the sort field', () => {
  it.each([
    {
      direction: 'ASC' as const,
      pages: [
        ['a', 'b'],
        ['c', 'd'],
      ],
    },
    {
      direction: 'DESC' as const,
      pages: [
        ['d', 'c'],
        ['b', 'a'],
      ],
    },
  ])('pages threads with the same createdAt in id order ($direction)', async ({ direction, pages }) => {
    const memory = new InMemoryMemory({ db: new InMemoryDB() });
    const createdAt = new Date('2026-01-01T00:00:00.000Z');
    for (const id of ['d', 'b', 'a', 'c']) {
      await memory.saveThread({ thread: { id, resourceId: 'resource', title: id, createdAt, updatedAt: createdAt } });
    }

    const read = async (page: number) =>
      (
        await memory.listThreads({
          filter: { resourceId: 'resource' },
          page,
          perPage: 2,
          orderBy: { field: 'createdAt', direction },
        })
      ).threads.map(thread => thread.id);

    expect([await read(0), await read(1)]).toEqual(pages);
  });
});
