/**
 * Harness v1 — `Session.listMessages()` (§4.2, §4.4).
 *
 * Covers:
 *   - empty thread returns `[]`
 *   - text / thinking / tool_call / tool_result parts map through the
 *     shared converter (spec §11.1) into the public `HarnessMessage` shape
 *   - chronological order (oldest-first) is preserved both for unbounded
 *     and limited reads
 *   - `limit` caps to the most recent N messages while keeping
 *     chronological order
 *   - rejects invalid `limit` values
 *   - graceful empty result when memory storage isn't configured
 *   - throws once the session is closed
 */
import { describe, expect, it, vi } from 'vitest';

import type { MastraDBMessage } from '../../agent/types';

import { setupHarness } from './__test-utils__';
import { HarnessValidationError } from './errors';
import { createHarnessOperatorThreadController } from './harness';

async function seedMessages(harness: ReturnType<typeof setupHarness>['harness'], messages: MastraDBMessage[]) {
  const memory = await harness._internalTryGetMemoryStorage();
  if (!memory) throw new Error('test setup expected memory storage');
  await memory.saveMessages({ messages });
}

function makeUserMessage(
  id: string,
  threadId: string,
  resourceId: string,
  text: string,
  createdAt: Date,
): MastraDBMessage {
  return {
    id,
    role: 'user',
    threadId,
    resourceId,
    createdAt,
    content: {
      format: 2,
      parts: [{ type: 'text', text }],
    },
  } as MastraDBMessage;
}

function makeAssistantWithToolCall(
  id: string,
  threadId: string,
  resourceId: string,
  text: string,
  toolCallId: string,
  toolName: string,
  args: unknown,
  result: unknown,
  createdAt: Date,
): MastraDBMessage {
  return {
    id,
    role: 'assistant',
    threadId,
    resourceId,
    createdAt,
    content: {
      format: 2,
      parts: [
        { type: 'text', text },
        {
          type: 'tool-invocation',
          toolInvocation: {
            state: 'result',
            toolCallId,
            toolName,
            args,
            result,
          },
        },
      ],
    },
  } as MastraDBMessage;
}

function makeAssistantMessage(
  id: string,
  threadId: string,
  resourceId: string,
  text: string,
  createdAt: Date,
  metadata?: Record<string, unknown>,
): MastraDBMessage {
  return {
    id,
    role: 'assistant',
    threadId,
    resourceId,
    createdAt,
    content: {
      format: 2,
      parts: [{ type: 'text', text }],
      ...(metadata ? { metadata } : {}),
    },
  } as MastraDBMessage;
}

describe('Session.listMessages', () => {
  it('returns [] when the thread has no messages', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-empty',
      title: 't',
    });

    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-empty' });
    const messages = await session.listMessages();
    expect(messages).toEqual([]);
  });

  it('maps text content into the HarnessMessage partition', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-text',
      title: 't',
    });
    await seedMessages(harness, [
      makeUserMessage('m1', 'thread-text', 'r1', 'hello', new Date('2026-05-10T00:00:00Z')),
    ]);

    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-text' });
    const messages = await session.listMessages();

    expect(messages).toHaveLength(1);
    expect(messages[0]).toMatchObject({
      id: 'm1',
      role: 'user',
      content: [{ type: 'text', text: 'hello' }],
    });
  });

  it('splits a tool-invocation into separate tool_call + tool_result parts', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-tools',
      title: 't',
    });
    await seedMessages(harness, [
      makeAssistantWithToolCall(
        'm1',
        'thread-tools',
        'r1',
        'thinking...',
        'tc-1',
        'echo',
        { value: 'hi' },
        { ok: true, echoed: 'hi' },
        new Date('2026-05-10T00:00:01Z'),
      ),
    ]);

    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-tools' });
    const [msg] = await session.listMessages();

    expect(msg!.role).toBe('assistant');
    expect(msg!.content).toEqual([
      { type: 'text', text: 'thinking...' },
      { type: 'tool_call', id: 'tc-1', name: 'echo', args: { value: 'hi' } },
      { type: 'tool_result', id: 'tc-1', name: 'echo', result: { ok: true, echoed: 'hi' }, isError: false },
    ]);
  });

  it('returns messages oldest-first', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-order',
      title: 't',
    });
    await seedMessages(harness, [
      makeUserMessage('m1', 'thread-order', 'r1', 'first', new Date('2026-05-10T00:00:00Z')),
      makeUserMessage('m2', 'thread-order', 'r1', 'second', new Date('2026-05-10T00:00:10Z')),
      makeUserMessage('m3', 'thread-order', 'r1', 'third', new Date('2026-05-10T00:00:20Z')),
    ]);

    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-order' });
    const messages = await session.listMessages();
    expect(messages.map(m => m.id)).toEqual(['m1', 'm2', 'm3']);
  });

  it('limit caps to the most recent N messages, still oldest-first', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-limit',
      title: 't',
    });
    await seedMessages(harness, [
      makeUserMessage('m1', 'thread-limit', 'r1', 'first', new Date('2026-05-10T00:00:00Z')),
      makeUserMessage('m2', 'thread-limit', 'r1', 'second', new Date('2026-05-10T00:00:10Z')),
      makeUserMessage('m3', 'thread-limit', 'r1', 'third', new Date('2026-05-10T00:00:20Z')),
      makeUserMessage('m4', 'thread-limit', 'r1', 'fourth', new Date('2026-05-10T00:00:30Z')),
    ]);

    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-limit' });
    const messages = await session.listMessages({ limit: 2 });
    expect(messages.map(m => m.id)).toEqual(['m3', 'm4']);
  });

  it('hides framework feedback from unlimited history while preserving identical ordinary text', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-feedback-unlimited',
      title: 't',
    });
    await seedMessages(harness, [
      makeUserMessage('m1', 'thread-feedback-unlimited', 'r1', 'start', new Date('2026-05-10T00:00:00Z')),
      makeAssistantMessage(
        'hidden-1',
        'thread-feedback-unlimited',
        'r1',
        'Continue the review.',
        new Date('2026-05-10T00:00:01Z'),
        { completionResult: { suppressFeedback: true }, iterationFeedback: true },
      ),
      makeAssistantMessage(
        'ordinary',
        'thread-feedback-unlimited',
        'r1',
        'Continue the review.',
        new Date('2026-05-10T00:00:02Z'),
      ),
      makeAssistantMessage(
        'hidden-2',
        'thread-feedback-unlimited',
        'r1',
        'Another internal nudge.',
        new Date('2026-05-10T00:00:03Z'),
        { completionResult: { passed: false } },
      ),
      makeAssistantMessage('m2', 'thread-feedback-unlimited', 'r1', 'done', new Date('2026-05-10T00:00:04Z')),
    ]);

    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-feedback-unlimited' });
    expect((await session.listMessages()).map(m => m.id)).toEqual(['m1', 'ordinary', 'm2']);

    const memory = await harness._internalTryGetMemoryStorage();
    if (!memory) throw new Error('test setup expected memory storage');
    const raw = await memory.listMessages({ threadId: 'thread-feedback-unlimited', resourceId: 'r1', perPage: false });
    expect(raw.messages.map(message => message.id)).toEqual(['m1', 'hidden-1', 'ordinary', 'hidden-2', 'm2']);
  });

  it('limit counts contiguous caller-visible messages across hidden rows at the newest edge', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-feedback-limit',
      title: 't',
    });
    await seedMessages(harness, [
      makeAssistantMessage('visible-1', 'thread-feedback-limit', 'r1', 'first', new Date('2026-05-10T00:00:00Z')),
      makeAssistantMessage('hidden-1', 'thread-feedback-limit', 'r1', 'nudge one', new Date('2026-05-10T00:00:01Z'), {
        completionResult: { suppressFeedback: true },
      }),
      makeAssistantMessage('visible-2', 'thread-feedback-limit', 'r1', 'second', new Date('2026-05-10T00:00:02Z')),
      makeAssistantMessage('hidden-2', 'thread-feedback-limit', 'r1', 'nudge two', new Date('2026-05-10T00:00:03Z'), {
        completionResult: { suppressFeedback: true },
      }),
      makeAssistantMessage('hidden-3', 'thread-feedback-limit', 'r1', 'nudge three', new Date('2026-05-10T00:00:04Z'), {
        completionResult: { suppressFeedback: true },
      }),
      makeAssistantMessage('hidden-4', 'thread-feedback-limit', 'r1', 'nudge four', new Date('2026-05-10T00:00:05Z'), {
        completionResult: { suppressFeedback: true },
      }),
    ]);

    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-feedback-limit' });
    expect((await session.listMessages({ limit: 2 })).map(m => m.id)).toEqual(['visible-1', 'visible-2']);
  });

  it.each([
    ['append feedback', ['answer-a', 'answer-b']],
    ['append reply', ['answer-b', 'answer-c']],
    ['delete feedback', ['answer-a', 'answer-b']],
    ['delete reply', ['answer-z', 'answer-a']],
  ] as const)('returns one consistent recent history window across a simultaneous %s', async (change, expected) => {
    const { harness } = setupHarness();
    try {
      const session = await harness.session({ resourceId: 'r1', threadId: { fresh: true } });
      const { threadId } = session;
      const hidden = { completionResult: { suppressFeedback: true } };
      await seedMessages(harness, [
        makeAssistantMessage('answer-z', threadId, 'r1', 'older', new Date(500)),
        makeAssistantMessage('answer-a', threadId, 'r1', 'first', new Date(1000)),
        makeAssistantMessage('answer-b', threadId, 'r1', 'second', new Date(2000)),
        makeAssistantMessage('note-a', threadId, 'r1', 'retry', new Date(3000), hidden),
      ]);

      const memory = await harness._internalTryGetMemoryStorage();
      if (!memory) throw new Error('test setup expected memory storage');
      const read = memory.listMessages.bind(memory);
      vi.spyOn(memory, 'listMessages').mockImplementationOnce(async input => {
        const firstPage = await read(input);
        if (change === 'append feedback') {
          await seedMessages(harness, [
            makeAssistantMessage('note-b', threadId, 'r1', 'retry', new Date(4000), hidden),
          ]);
        } else if (change === 'append reply') {
          await seedMessages(harness, [makeAssistantMessage('answer-c', threadId, 'r1', 'new', new Date(4000))]);
        } else {
          await memory.deleteMessages([change === 'delete feedback' ? 'note-a' : 'answer-b']);
        }
        return firstPage;
      });

      expect((await session.listMessages({ limit: 2 })).map(m => m.id)).toEqual(expected);
    } finally {
      await harness.shutdown();
    }
  });

  it('finds an answer beneath many simultaneous notes without a query for every note', async () => {
    const { harness } = setupHarness();
    try {
      const session = await harness.session({ resourceId: 'r1', threadId: { fresh: true } });
      const { threadId } = session;
      await seedMessages(harness, [
        makeAssistantMessage('answer', threadId, 'r1', 'visible', new Date(1000)),
        ...Array.from({ length: 200 }, (_, index) =>
          makeAssistantMessage(`note-${index}`, threadId, 'r1', 'retry', new Date(2000), {
            completionResult: { suppressFeedback: true },
          }),
        ),
      ]);
      const memory = await harness._internalTryGetMemoryStorage();
      if (!memory) throw new Error('test setup expected memory storage');
      const reads = vi.spyOn(memory, 'listMessages');
      expect((await session.listMessages({ limit: 1 })).map(m => m.id)).toEqual(['answer']);
      expect(reads.mock.calls.length).toBeLessThanOrEqual(10);
      expect(reads.mock.calls.every(([input]) => typeof input.perPage === 'number')).toBe(true);
    } finally {
      await harness.shutdown();
    }
  });

  it('uses one bounded descending read when the requested window is already visible', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-single-read',
      title: 't',
    });
    await seedMessages(harness, [
      makeUserMessage('m1', 'thread-single-read', 'r1', 'first', new Date(1000)),
      makeUserMessage('m2', 'thread-single-read', 'r1', 'second', new Date(2000)),
    ]);

    const memory = await harness._internalTryGetMemoryStorage();
    if (!memory) throw new Error('test setup expected memory storage');
    const reads = vi.spyOn(memory, 'listMessages');
    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-single-read' });

    expect((await session.listMessages({ limit: 2 })).map(m => m.id)).toEqual(['m1', 'm2']);
    expect(reads).toHaveBeenCalledTimes(1);
    expect(reads).toHaveBeenCalledWith(
      expect.objectContaining({
        perPage: 2,
        page: 0,
        includeTotal: false,
        orderBy: { field: 'createdAt', direction: 'DESC' },
      }),
    );
  });

  it('fails closed when storage repeatedly returns a clamped short page with hasMore', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-clamped',
      title: 't',
    });
    await seedMessages(harness, [
      makeUserMessage('m1', 'thread-clamped', 'r1', 'first', new Date(1000)),
      makeUserMessage('m2', 'thread-clamped', 'r1', 'second', new Date(2000)),
    ]);

    const memory = await harness._internalTryGetMemoryStorage();
    if (!memory) throw new Error('test setup expected memory storage');
    const read = memory.listMessages.bind(memory);
    vi.spyOn(memory, 'listMessages').mockImplementation(async input => {
      const result = await read(input);
      return { ...result, messages: result.messages.slice(0, 1), hasMore: true };
    });
    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-clamped' });

    await expect(session.listMessages({ limit: 2 })).rejects.toThrow(/inconsistent short message pages/);
    expect(memory.listMessages).toHaveBeenCalledTimes(2);
  });

  it('propagates storage failures from the bounded history read', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-storage-error',
      title: 't',
    });
    const memory = await harness._internalTryGetMemoryStorage();
    if (!memory) throw new Error('test setup expected memory storage');
    vi.spyOn(memory, 'listMessages').mockRejectedValue(new Error('storage unavailable'));
    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-storage-error' });

    await expect(session.listMessages({ limit: 1 })).rejects.toThrow('storage unavailable');
  });

  it('keeps user metadata and passed reports and stops when every remaining row is internal', async () => {
    const { harness } = setupHarness();
    try {
      const session = await harness.session({ resourceId: 'r1', threadId: { fresh: true } });
      const { threadId } = session;
      const user = makeUserMessage('user', threadId, 'r1', 'my own feedback', new Date(1000));
      user.content.metadata = { completionResult: { suppressFeedback: true, passed: false } };
      await seedMessages(harness, [
        makeAssistantMessage('hidden', threadId, 'r1', 'retry', new Date(3000), {
          completionResult: { passed: false },
        }),
      ]);
      expect(await session.listMessages({ limit: 1 })).toEqual([]);
      expect((await session.getActivityTimeline({ limit: 1 })).entries).toEqual([]);

      await seedMessages(harness, [
        user,
        makeAssistantMessage('answer', threadId, 'r1', 'done', new Date(2000), { completionResult: { passed: true } }),
      ]);
      expect((await session.listMessages({ limit: 2 })).map(m => m.id)).toEqual(['user', 'answer']);
    } finally {
      await harness.shutdown();
    }
  });

  it('filters messages by the session resource when thread ids overlap', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-shared',
      title: 't',
    });
    await seedMessages(harness, [
      makeUserMessage('m-r1', 'thread-shared', 'r1', 'visible', new Date('2026-05-10T00:00:00Z')),
      makeUserMessage('m-r2', 'thread-shared', 'r2', 'hidden', new Date('2026-05-10T00:00:10Z')),
    ]);

    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-shared' });

    expect((await session.listMessages()).map(m => m.id)).toEqual(['m-r1']);
    expect((await session.listMessages({ limit: 2 })).map(m => m.id)).toEqual(['m-r1']);
  });

  it('limit === 0 returns []', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-zero',
      title: 't',
    });
    await seedMessages(harness, [makeUserMessage('m1', 'thread-zero', 'r1', 'hi', new Date('2026-05-10T00:00:00Z'))]);

    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-zero' });
    expect(await session.listMessages({ limit: 0 })).toEqual([]);
  });

  it.each([-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1])(
    'rejects invalid limit (%s)',
    async (bad: number) => {
      const { harness } = setupHarness();
      await createHarnessOperatorThreadController(harness).create({
        resourceId: 'r1',
        threadId: 'thread-bad',
        title: 't',
      });
      const session = await harness.session({ resourceId: 'r1', threadId: 'thread-bad' });

      await expect(session.listMessages({ limit: bad })).rejects.toBeInstanceOf(HarnessValidationError);
    },
  );

  it('throws once the session is closed', async () => {
    const { harness } = setupHarness();
    await createHarnessOperatorThreadController(harness).create({
      resourceId: 'r1',
      threadId: 'thread-closed',
      title: 't',
    });
    const session = await harness.session({ resourceId: 'r1', threadId: 'thread-closed' });
    await session.close();

    await expect(session.listMessages()).rejects.toThrow(/is closed/);
  });
});
