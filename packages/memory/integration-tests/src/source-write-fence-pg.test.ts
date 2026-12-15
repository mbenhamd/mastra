import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { Memory } from '@mastra/memory';
import { PostgresStore } from '@mastra/pg';
import { $ } from 'execa';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

const __dirname = fileURLToPath(import.meta.url);
const connectionString = process.env.DB_URL || 'postgres://postgres:password@localhost:5434/mastra';

/**
 * PF-4233: a legitimate execution-derived thread write that carries managed
 * working memory must still succeed after an ordinary reflection advanced the
 * OM generation. The captured source-write guard names the record that was
 * active when the execution started; reflection archives (but retains) it, so
 * it stays a valid source fence. Only erasure (retraction) revokes it.
 */
describe('source-write fence with managed working memory on PostgreSQL', () => {
  const schemaName = `pf4233_wm_${Date.now()}`;
  let store: PostgresStore;

  beforeAll(async () => {
    if (!process.env.DB_URL) {
      await $({ cwd: join(__dirname, '..'), stdio: 'inherit', detached: true })`docker compose up -d postgres --wait`;
    }
    store = new PostgresStore({ id: 'pf4233-wm', connectionString, schemaName });
    await store.init();
  });

  afterAll(async () => {
    await store?.db.none(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`).catch(() => undefined);
    await store?.close();
  });

  const createMemory = (workingMemoryScope: 'thread' | 'resource') =>
    new Memory({
      storage: store,
      options: {
        lastMessages: false,
        workingMemory: { enabled: true, scope: workingMemoryScope },
        observationalMemory: {
          scope: 'thread',
          sourceWriteFencing: 'required',
          model: new MockLanguageModelV2({}) as never,
        },
      },
    });

  it.each(['thread', 'resource'] as const)(
    'accepts a guarded %s working-memory thread update after reflection advances the generation',
    async workingMemoryScope => {
      const memory = createMemory(workingMemoryScope);
      const memoryStore = (await store.getStore('memory'))!;
      const threadId = `thread-${randomUUID()}`;
      const resourceId = `resource-${randomUUID()}`;

      const guard = (await memory.prepareObservationalMemorySourceWriteGuard(threadId, resourceId))!;
      expect(guard).toMatchObject({ threadId, resourceId });
      await memory.saveThread({
        thread: { id: threadId, resourceId, title: '', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
        observationalMemorySourceWriteGuard: guard,
      });

      // An ordinary reflection archives the captured record and activates a new generation.
      const captured = (await memoryStore.getObservationalMemory(threadId, resourceId))!;
      expect(captured.id).toBe(guard.recordId);
      await memoryStore.createReflectionGeneration({ currentRecord: captured, reflection: 'reflected', tokenCount: 1 });
      expect((await memoryStore.getObservationalMemory(threadId, resourceId))!.id).not.toBe(guard.recordId);

      // A late, legitimate title/metadata write of the same execution carries managed working memory.
      await memory.updateThread({
        id: threadId,
        title: 'generated title',
        metadata: { workingMemory: '# Notes\n- still valid' },
        observationalMemorySourceWriteGuard: guard,
      });

      await expect(memory.getThreadById({ threadId })).resolves.toMatchObject({ title: 'generated title' });
      await expect(memory.getWorkingMemory({ threadId, resourceId })).resolves.toContain('still valid');
    },
  );

  it('accepts the thread working-memory update when its first thread lookup misses (lagging read)', async () => {
    const memory = createMemory('thread');
    const memoryStore = (await store.getStore('memory'))!;
    const threadId = `thread-${randomUUID()}`;
    const resourceId = `resource-${randomUUID()}`;

    const guard = (await memory.prepareObservationalMemorySourceWriteGuard(threadId, resourceId))!;
    await memory.saveThread({
      thread: { id: threadId, resourceId, title: '', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
      observationalMemorySourceWriteGuard: guard,
    });
    const captured = (await memoryStore.getObservationalMemory(threadId, resourceId))!;
    await memoryStore.createReflectionGeneration({ currentRecord: captured, reflection: 'reflected', tokenCount: 1 });

    // PG reads threads through its read client; a lagging replica (or a thread created
    // concurrently by another writer) makes the first lookup miss. That routes the update
    // through the non-revisioned fallback, which must still honor source-fence semantics.
    const getThreadById = memoryStore.getThreadById.bind(memoryStore);
    let lookups = 0;
    memoryStore.getThreadById = async args => (lookups++ === 0 ? null : getThreadById(args));
    try {
      await memory.updateThread({
        id: threadId,
        title: 'generated title',
        metadata: { workingMemory: '# Notes\n- lagging read still valid' },
        observationalMemorySourceWriteGuard: guard,
      });
    } finally {
      memoryStore.getThreadById = getThreadById;
    }

    await expect(memory.getWorkingMemory({ threadId, resourceId })).resolves.toContain('lagging read still valid');
  });

  it('still rejects the same write once the captured scope was erased', async () => {
    const memory = createMemory('thread');
    const memoryStore = (await store.getStore('memory'))!;
    const threadId = `thread-${randomUUID()}`;
    const resourceId = `resource-${randomUUID()}`;

    const guard = (await memory.prepareObservationalMemorySourceWriteGuard(threadId, resourceId))!;
    await memory.saveThread({
      thread: { id: threadId, resourceId, title: '', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
      observationalMemorySourceWriteGuard: guard,
    });
    await memoryStore.retractObservationalMemory({ resourceId, threadId });

    await expect(
      memory.updateThread({
        id: threadId,
        title: 'erased title',
        metadata: { workingMemory: '# Notes\n- must not land' },
        observationalMemorySourceWriteGuard: guard,
      }),
    ).rejects.toThrow();
    await expect(memory.getThreadById({ threadId })).resolves.toMatchObject({ title: '' });
  });

  it('atomically resets an observed thread OM cursor without clearing resource working memory and rejects concurrent observation', async () => {
    const memory = createMemory('resource');
    const memoryStore = (await store.getStore('memory'))!;
    const threadId = `thread-${randomUUID()}`;
    const resourceId = `resource-${randomUUID()}`;

    await memoryStore.saveResource({
      resource: {
        id: resourceId,
        workingMemory: '# Global Notes\n- Preserve across thread cursor reset',
        metadata: {},
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    });
    const firstGuard = (await memory.prepareObservationalMemorySourceWriteGuard(threadId, resourceId))!;
    await memory.saveThread({
      thread: { id: threadId, resourceId, title: '', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
      observationalMemorySourceWriteGuard: firstGuard,
    });
    await memoryStore.updateActiveObservations({
      id: firstGuard.recordId,
      observations: 'Observed native turn',
      tokenCount: 10,
      lastObservedAt: new Date('2026-10-01T12:00:00Z'),
    });

    const resetGuard = (await memory.prepareObservationalMemorySourceWriteGuard(threadId, resourceId, {
      resetObservedThreadCursor: true,
    }))!;
    expect(resetGuard.recordId).not.toBe(firstGuard.recordId);
    expect(resetGuard).toEqual({ recordId: resetGuard.recordId, threadId, resourceId });
    await expect(memoryStore.getObservationalMemory(threadId, resourceId)).resolves.toMatchObject({
      id: resetGuard.recordId,
      lastObservedAt: undefined,
    });
    await expect(memoryStore.getResourceById({ resourceId })).resolves.toMatchObject({
      workingMemory: '# Global Notes\n- Preserve across thread cursor reset',
    });

    // If an observer advances the fresh record before saveMessages, requireUnobservedObservationalMemory rejects the write.
    await memoryStore.updateActiveObservations({
      id: resetGuard.recordId,
      observations: 'Concurrent observation',
      tokenCount: 5,
      lastObservedAt: new Date('2026-10-01T13:00:00Z'),
    });
    await expect(
      memory.saveMessages({
        messages: [
          {
            id: `msg-${randomUUID()}`,
            threadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: new Date('2026-09-01T00:00:00Z'),
            content: { format: 2, parts: [{ type: 'text', text: 'backfilled message' }] },
          },
        ],
        memoryConfig: { semanticRecall: false },
        observationalMemorySourceWriteGuard: resetGuard,
        requireUnobservedObservationalMemory: true,
      }),
    ).rejects.toThrow();
  });

  it('allows reusing a reset guard across backfill and an observation-triggering turn, clears in-process buffer cursors, and rejects unsupported adapters', async () => {
    const { Agent } = await import('@mastra/core/agent');
    const { RequestContext } = await import('@mastra/core/request-context');
    const { ObservationalMemorySourceWriteConflictError } = await import('@mastra/core/storage');

    let observerCalls = 0;
    const observerObservationText =
      '<observations>Date: 2026-10-01\n* User backfilled prior context about alpha protocol.</observations>';
    const observerModel = new MockLanguageModelV2({
      doGenerate: async () => {
        observerCalls += 1;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          finishReason: 'stop',
          usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 },
          content: [{ type: 'text', text: observerObservationText }],
          warnings: [],
        };
      },
      doStream: async () => {
        observerCalls += 1;
        return {
          stream: new ReadableStream({
            start(controller) {
              controller.enqueue({ type: 'stream-start', warnings: [] });
              controller.enqueue({ type: 'text-start', id: 'obs-1' });
              controller.enqueue({ type: 'text-delta', id: 'obs-1', delta: observerObservationText });
              controller.enqueue({ type: 'text-end', id: 'obs-1' });
              controller.enqueue({
                type: 'finish',
                finishReason: 'stop',
                usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 },
              });
              controller.close();
            },
          }),
          rawCall: { rawPrompt: null, rawSettings: {} },
        };
      },
    });
    const actorModel = new MockLanguageModelV2({
      doGenerate: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        finishReason: 'stop',
        usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
        content: [{ type: 'text', text: 'Acknowledged alpha protocol.' }],
        warnings: [],
      }),
      doStream: async () => ({
        stream: new ReadableStream({
          start(controller) {
            controller.enqueue({ type: 'stream-start', warnings: [] });
            controller.enqueue({ type: 'text-start', id: 'text-1' });
            controller.enqueue({ type: 'text-delta', id: 'text-1', delta: 'Acknowledged alpha protocol.' });
            controller.enqueue({ type: 'text-end', id: 'text-1' });
            controller.enqueue({
              type: 'finish',
              finishReason: 'stop',
              usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
            });
            controller.close();
          },
        }),
        rawCall: { rawPrompt: null, rawSettings: {} },
      }),
    });

    const memory = new Memory({
      storage: store,
      options: {
        lastMessages: false,
        workingMemory: { enabled: true, scope: 'resource' },
        observationalMemory: {
          scope: 'thread',
          sourceWriteFencing: 'required',
          model: observerModel as never,
          observation: {
            messageTokens: 15,
            bufferTokens: false,
          },
          reflection: {
            observationTokens: 10_000,
          },
        },
      },
    });
    const memoryStore = (await store.getStore('memory'))!;
    const threadId = `thread-reuse-turn-${randomUUID()}`;
    const resourceId = `resource-reuse-turn-${randomUUID()}`;

    const initialGuard = (await memory.prepareObservationalMemorySourceWriteGuard(threadId, resourceId))!;
    await memory.saveThread({
      thread: { id: threadId, resourceId, title: '', metadata: {}, createdAt: new Date(), updatedAt: new Date() },
      observationalMemorySourceWriteGuard: initialGuard,
    });
    await memoryStore.updateActiveObservations({
      id: initialGuard.recordId,
      observations: 'Old observed state',
      tokenCount: 5,
      lastObservedAt: new Date('2026-10-01T12:00:00Z'),
    });

    const resetGuard = (await memory.prepareObservationalMemorySourceWriteGuard(threadId, resourceId, {
      resetObservedThreadCursor: true,
    }))!;
    expect(resetGuard).toEqual({ recordId: resetGuard.recordId, threadId, resourceId });

    // Backfill messages that exceed the observation threshold (15 tokens) under requireUnobservedObservationalMemory.
    await memory.saveMessages({
      messages: [
        {
          id: `backfill-1-${randomUUID()}`,
          threadId,
          resourceId,
          role: 'user',
          type: 'v2',
          createdAt: new Date('2026-09-01T00:00:00Z'),
          content: {
            format: 2,
            parts: [
              {
                type: 'text',
                text: 'Backfilled historical turn discussing the alpha protocol architecture, milestones, and verification steps in full detail.',
              },
            ],
          },
        },
      ],
      memoryConfig: { semanticRecall: false },
      observationalMemorySourceWriteGuard: resetGuard,
      requireUnobservedObservationalMemory: true,
    });

    // Reuse the SAME resetGuard directly on an agent turn whose own observer sets lastObservedAt.
    const agent = new Agent({
      id: 'reuse-reset-guard-agent',
      name: 'Reuse Reset Guard Agent',
      instructions: 'Respond concisely.',
      model: actorModel as never,
      memory,
    });
    const requestContext = new RequestContext();
    const result = await agent.generate('Continue from the alpha protocol history.', {
      memory: { thread: threadId, resource: resourceId },
      observationalMemorySourceWriteGuard: resetGuard,
      requestContext,
    });
    expect(result.text).toContain('Acknowledged alpha protocol.');
    expect(observerCalls).toBeGreaterThanOrEqual(1);

    const storedAfterTurn = await memoryStore.listMessages({ threadId, resourceId, perPage: false });
    expect(storedAfterTurn.messages.some(m => m.role === 'assistant')).toBe(true);
    const omAfterTurn = await memoryStore.getObservationalMemory(threadId, resourceId);
    expect(omAfterTurn?.lastObservedAt).toBeInstanceOf(Date);

    // Storage adapter without supportsObservationalMemoryThreadCursorReset rejects both reset and requireUnobserved.
    const unsupportedMemoryStore = Object.assign(Object.create(memoryStore), {
      supportsObservationalMemorySourceWriteGuards: true,
      supportsObservationalMemoryThreadCursorReset: false,
    });
    const unsupportedStorage = Object.assign(Object.create(store), {
      getStore: async (domain: string) =>
        domain === 'memory' ? unsupportedMemoryStore : store.getStore(domain as any),
    });
    const unsupportedMemory = new Memory({
      storage: unsupportedStorage,
      options: {
        lastMessages: false,
        observationalMemory: {
          scope: 'thread',
          sourceWriteFencing: 'required',
          model: observerModel as never,
        },
      },
    });
    await expect(
      unsupportedMemory.prepareObservationalMemorySourceWriteGuard(threadId, resourceId, {
        resetObservedThreadCursor: true,
      }),
    ).rejects.toThrow(ObservationalMemorySourceWriteConflictError);
    await expect(
      unsupportedMemory.saveMessages({
        messages: [
          {
            id: `unsupported-msg-${randomUUID()}`,
            threadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: new Date(),
            content: { format: 2, parts: [{ type: 'text', text: 'should reject' }] },
          },
        ],
        observationalMemorySourceWriteGuard: resetGuard,
        requireUnobservedObservationalMemory: true,
      }),
    ).rejects.toThrow(ObservationalMemorySourceWriteConflictError);

    // Requesting resetObservedThreadCursor when sourceWriteFencing is not 'required' fails closed instead of silently returning undefined.
    const defaultFencingMemory = new Memory({
      storage: store,
      options: {
        lastMessages: false,
        observationalMemory: {
          scope: 'thread',
          model: observerModel as never,
        },
      },
    });
    await expect(
      defaultFencingMemory.prepareObservationalMemorySourceWriteGuard(threadId, resourceId, {
        resetObservedThreadCursor: true,
      }),
    ).rejects.toThrow(ObservationalMemorySourceWriteConflictError);

    // Memory.saveMessages snapshots observationalMemorySourceWriteGuard before awaiting getMemoryStore().
    const mutableGuard = { ...resetGuard };
    const swappedGuard = await memory.prepareObservationalMemorySourceWriteGuard(threadId, resourceId, {
      resetObservedThreadCursor: true,
    });
    expect(swappedGuard?.recordId).not.toBe(mutableGuard.recordId);
    const originalGetStore = store.getStore.bind(store);
    const delayedStore = Object.assign(Object.create(store), {
      getStore: async (domain: string) => {
        if (domain === 'memory') {
          mutableGuard.recordId = swappedGuard!.recordId;
        }
        return originalGetStore(domain as any);
      },
    });
    const delayedMemory = new Memory({
      storage: delayedStore,
      options: {
        lastMessages: false,
        observationalMemory: {
          scope: 'thread',
          sourceWriteFencing: 'required',
          model: observerModel as never,
        },
      },
    });
    await expect(
      delayedMemory.saveMessages({
        messages: [
          {
            id: `mutated-guard-${randomUUID()}`,
            threadId,
            resourceId,
            role: 'user',
            type: 'v2',
            createdAt: new Date(),
            content: { format: 2, parts: [{ type: 'text', text: 'must use original snapshotted recordId' }] },
          },
        ],
        observationalMemorySourceWriteGuard: mutableGuard,
      }),
    ).rejects.toThrow(ObservationalMemorySourceWriteConflictError);
  });
});
