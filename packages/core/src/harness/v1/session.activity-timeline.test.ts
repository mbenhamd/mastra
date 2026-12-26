/**
 * §5.1b.4 / §5.6 / §10.6 — `Session.getActivityTimeline()` end-to-end over the
 * REAL gather path (memory thread log + record goal/pending), proving the stub is
 * replaced. Entry-building/ordering/cursor detail is covered by the pure
 * activity-timeline.test.ts; here we verify the session wiring.
 */

import { describe, expect, it, vi } from 'vitest';

import type { MastraDBMessage } from '../../agent/types';

import { setupHarness } from './__test-utils__';

async function seed(harness: ReturnType<typeof setupHarness>['harness'], messages: MastraDBMessage[]) {
  const memory = await harness._internalTryGetMemoryStorage();
  if (!memory) throw new Error('test setup expected memory storage');
  await memory.saveMessages({ messages });
}

function userMessage(id: string, threadId: string, resourceId: string, text: string, createdAt: Date): MastraDBMessage {
  return {
    id,
    role: 'user',
    threadId,
    resourceId,
    createdAt,
    content: { format: 2, parts: [{ type: 'text', text }] },
  } as MastraDBMessage;
}

function assistantMessage(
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

describe('Session.getActivityTimeline() — session wiring (§5.1b.4)', () => {
  it('projects the durable thread log into message entries (stub is gone)', async () => {
    const { harness } = setupHarness();
    const session = await harness.session({ resourceId: 'u1', threadId: { fresh: true } });
    try {
      await seed(harness, [
        userMessage('m1', session.threadId, 'u1', 'first', new Date(1000)),
        userMessage('m2', session.threadId, 'u1', 'second', new Date(2000)),
      ]);

      const tl = await session.getActivityTimeline();
      expect(tl.sessionId).toBe(session.id);
      expect(tl.threadId).toBe(session.threadId);
      expect(tl.includeDescendants).toBe(false);
      const summaries = tl.entries.filter(e => e.kind === 'message').map(e => e.summary);
      expect(summaries).toContain('first');
      expect(summaries).toContain('second');
      // Ordered ascending by occurredAt.
      const times = tl.entries.map(e => e.occurredAt);
      expect(times).toEqual([...times].sort((a, b) => a - b));
    } finally {
      await harness.shutdown();
    }
  });

  it('includes a goal entry from the session record', async () => {
    const { harness } = setupHarness();
    const session = await harness.session({ resourceId: 'u1', threadId: { fresh: true } });
    try {
      await session.setGoal({ objective: 'finish the audit', judgeModel: 'openai/gpt-4o-mini' });
      const tl = await session.getActivityTimeline();
      const goal = tl.entries.find(e => e.kind === 'goal');
      expect(goal).toBeDefined();
      expect(goal!.summary).toBe('finish the audit');
      expect(goal!.actor?.kind).toBe('goal');
    } finally {
      await harness.shutdown();
    }
  });

  it('paginates with a forward cursor over the real log', async () => {
    const { harness } = setupHarness();
    const session = await harness.session({ resourceId: 'u1', threadId: { fresh: true } });
    try {
      await seed(harness, [
        userMessage('m1', session.threadId, 'u1', 'a', new Date(1000)),
        userMessage('m2', session.threadId, 'u1', 'b', new Date(2000)),
        userMessage('m3', session.threadId, 'u1', 'c', new Date(3000)),
      ]);
      const first = await session.getActivityTimeline({ limit: 2 });
      expect(first.entries).toHaveLength(2);
      expect(first.truncated).toBe(true);
      const second = await session.getActivityTimeline({ cursor: first.nextCursor, limit: 2 });
      expect(second.entries).toHaveLength(1);
      expect(second.truncated).toBe(false);
    } finally {
      await harness.shutdown();
    }
  });

  it('reads at most `limit + 1` messages per thread instead of the whole log (P6.3), and still paginates correctly', async () => {
    const { harness } = setupHarness();
    const session = await harness.session({ resourceId: 'u1', threadId: { fresh: true } });
    try {
      const memory = await harness._internalTryGetMemoryStorage();
      if (!memory) throw new Error('test setup expected memory storage');
      // 50 messages — far more than the page limit below.
      await seed(
        harness,
        Array.from({ length: 50 }, (_, i) =>
          userMessage(`m${i}`, session.threadId, 'u1', `msg-${i}`, new Date(1000 + i)),
        ),
      );

      const listSpy = vi.spyOn(memory, 'listMessages');
      const first = await session.getActivityTimeline({ limit: 5 });

      // The bounded read: perPage is `limit + 1` (NOT `false`), ordered ascending.
      expect(listSpy).toHaveBeenCalled();
      const args = listSpy.mock.calls[0]![0] as {
        perPage?: number | false;
        orderBy?: { field?: string; direction?: string };
        filter?: unknown;
      };
      expect(args.perPage).toBe(6);
      expect(args.orderBy).toEqual({ field: 'createdAt', direction: 'ASC' });
      expect(args.filter).toBeUndefined(); // no cursor on the first page

      // Output is still correct: first page is the 5 oldest, truncated, with a cursor.
      expect(first.entries).toHaveLength(5);
      expect(first.entries.map(e => e.summary)).toEqual(['msg-0', 'msg-1', 'msg-2', 'msg-3', 'msg-4']);
      expect(first.truncated).toBe(true);

      // The next page reads with an inclusive dateRange lower bound from the cursor.
      listSpy.mockClear();
      const second = await session.getActivityTimeline({ cursor: first.nextCursor, limit: 5 });
      const args2 = listSpy.mock.calls[0]![0] as {
        perPage?: number | false;
        filter?: { dateRange?: { start?: Date } };
      };
      expect(args2.perPage).toBe(6);
      expect(args2.filter?.dateRange?.start).toBeInstanceOf(Date);
      expect(second.entries.map(e => e.summary)).toEqual(['msg-5', 'msg-6', 'msg-7', 'msg-8', 'msg-9']);
    } finally {
      await harness.shutdown();
    }
  });

  it('does not lose entries when a same-timestamp run exceeds the bounded read (PR #200 P2)', async () => {
    const { harness } = setupHarness();
    const session = await harness.session({ resourceId: 'u1', threadId: { fresh: true } });
    try {
      // 12 messages share ONE timestamp (storage orders only by createdAt; the
      // timeline tiebreaks by entryId) + 2 later messages.
      await seed(harness, [
        ...Array.from({ length: 12 }, (_, i) =>
          userMessage(`same-${String(i).padStart(2, '0')}`, session.threadId, 'u1', `same-${i}`, new Date(5000)),
        ),
        userMessage('later-0', session.threadId, 'u1', 'later-0', new Date(6000)),
        userMessage('later-1', session.threadId, 'u1', 'later-1', new Date(7000)),
      ]);

      // Walk ALL pages with limit 5; the union must be exactly the 14 entries,
      // no duplicates, no skips — even though every page boundary lands inside
      // the same-timestamp run.
      const seen: string[] = [];
      let cursor: string | undefined;
      for (let guard = 0; guard < 10; guard++) {
        const page = await session.getActivityTimeline({ limit: 5, ...(cursor ? { cursor } : {}) });
        seen.push(...page.entries.map(e => e.summary as string));
        if (!page.truncated || !page.nextCursor) break;
        cursor = page.nextCursor;
      }
      expect(seen).toHaveLength(14);
      expect(new Set(seen).size).toBe(14);
      expect(seen.slice(12)).toEqual(['later-0', 'later-1']);
    } finally {
      await harness.shutdown();
    }
  });

  it('never counts hidden entries against the cursor when a timestamp spans many pages', async () => {
    const { harness } = setupHarness();
    const session = await harness.session({ resourceId: 'u1', threadId: { fresh: true } });
    try {
      await seed(harness, [
        ...Array.from({ length: 10 }, (_, i) =>
          assistantMessage(`t${i}`, session.threadId, 'u1', `answer-${i}`, new Date(1000), {
            completionResult: { suppressFeedback: i % 3 !== 0 },
          }),
        ),
        userMessage('end', session.threadId, 'u1', 'follow-up', new Date(2000)),
        assistantMessage('retry', session.threadId, 'u1', 'hidden', new Date(3000), {
          completionResult: { passed: false },
        }),
      ]);
      const first = await session.getActivityTimeline({ limit: 2 });
      expect(first.entries.map(e => e.summary)).toEqual(['answer-0', 'answer-3']);
      const second = await session.getActivityTimeline({ limit: 2, cursor: first.nextCursor });
      expect(second.entries.map(e => e.summary)).toEqual(['answer-6', 'answer-9']);
      const last = await session.getActivityTimeline({ limit: 2, cursor: second.nextCursor });
      expect(last.entries.map(e => e.summary)).toEqual(['follow-up']);
      expect(last.truncated).toBe(false);
    } finally {
      await harness.shutdown();
    }
  });

  it.each([
    ['distinct', 200],
    ['shared', 200],
    ['distinct', 1200],
    ['shared', 1200],
  ] as const)('bounds storage calls across %s timestamps with %i hidden rows', async (timestamps, hiddenCount) => {
    const { harness } = setupHarness();
    const session = await harness.session({ resourceId: 'u1', threadId: { fresh: true } });
    try {
      await seed(harness, [
        ...Array.from({ length: hiddenCount }, (_, i) =>
          assistantMessage(
            `hidden-${i}`,
            session.threadId,
            'u1',
            `retry-${i}`,
            new Date(timestamps === 'shared' ? 1000 : 1000 + i),
            {
              completionResult: { suppressFeedback: true },
            },
          ),
        ),
        userMessage('visible-1', session.threadId, 'u1', 'visible answer', new Date(3000)),
        userMessage('visible-2', session.threadId, 'u1', 'next answer', new Date(4000)),
      ]);

      const memory = await harness._internalTryGetMemoryStorage();
      if (!memory) throw new Error('test setup expected memory storage');
      const listSpy = vi.spyOn(memory, 'listMessages');

      const first = await session.getActivityTimeline({ limit: 1 });

      expect(first.entries.map(entry => entry.summary)).toEqual(['visible answer']);
      expect(first.truncated).toBe(true);
      expect(listSpy).toHaveBeenCalled();
      expect(listSpy.mock.calls.length).toBeLessThan(20);
      for (const [args] of listSpy.mock.calls) {
        expect(args.includeTotal).toBe(false);
        expect(args.perPage).toBeLessThanOrEqual(501);
      }
      const last = await session.getActivityTimeline({ limit: 1, cursor: first.nextCursor });
      expect(last.entries.map(entry => entry.summary)).toEqual(['next answer']);
      expect(last.truncated).toBe(false);
    } finally {
      await harness.shutdown();
    }
  });

  it('completes tied visible entries after crossing hidden rows, then continues beyond that timestamp', async () => {
    const { harness } = setupHarness();
    const session = await harness.session({ resourceId: 'u1', threadId: { fresh: true } });
    try {
      await seed(harness, [
        ...Array.from({ length: 5 }, (_, i) =>
          assistantMessage(`skip-${i}`, session.threadId, 'u1', 'internal', new Date(500 + i), {
            completionResult: { suppressFeedback: true },
          }),
        ),
        ...['d', 'c', 'b', 'a'].map(id => userMessage(id, session.threadId, 'u1', id, new Date(1000))),
        userMessage('z', session.threadId, 'u1', 'last', new Date(2000)),
      ]);
      let cursor: string | undefined;
      for (const summary of ['a', 'b', 'c', 'd', 'last']) {
        const page = await session.getActivityTimeline({ limit: 1, cursor });
        expect(page.entries.map(entry => entry.summary)).toEqual([summary]);
        expect(page.truncated).toBe(summary !== 'last');
        cursor = page.nextCursor;
      }
    } finally {
      await harness.shutdown();
    }
  });

  it('does not silently end the timeline when storage clamps the expanded window', async () => {
    const { harness } = setupHarness();
    const session = await harness.session({ resourceId: 'u1', threadId: { fresh: true } });
    try {
      await seed(harness, [
        ...[1, 2, 3].map(i =>
          assistantMessage(`skip-${i}`, session.threadId, 'u1', 'internal', new Date(i), {
            completionResult: { suppressFeedback: true },
          }),
        ),
        userMessage('end', session.threadId, 'u1', 'not hidden', new Date(500)),
      ]);
      const memory = (await harness._internalTryGetMemoryStorage())!;
      const list = memory.listMessages.bind(memory);
      vi.spyOn(memory, 'listMessages').mockImplementation(args => list({ ...args, perPage: 2 }));
      await expect(session.getActivityTimeline({ limit: 1 })).rejects.toThrow(/short message page/);
    } finally {
      await harness.shutdown();
    }
  });

  it('omits framework feedback from timeline pages while retaining ordinary identical text', async () => {
    const { harness } = setupHarness();
    const session = await harness.session({ resourceId: 'u1', threadId: { fresh: true } });
    try {
      await seed(harness, [
        userMessage('m1', session.threadId, 'u1', 'start', new Date(1000)),
        assistantMessage('hidden-1', session.threadId, 'u1', 'Continue the review.', new Date(2000), {
          completionResult: { suppressFeedback: true },
          iterationFeedback: true,
        }),
        assistantMessage('ordinary', session.threadId, 'u1', 'Continue the review.', new Date(3000)),
        assistantMessage('hidden-2', session.threadId, 'u1', 'internal nudge', new Date(4000), {
          completionResult: { passed: false },
        }),
        assistantMessage('m2', session.threadId, 'u1', 'done', new Date(5000)),
      ]);

      const summaries: string[] = [];
      let cursor: string | undefined;
      for (let guard = 0; guard < 10; guard++) {
        const page = await session.getActivityTimeline({ limit: 1, ...(cursor ? { cursor } : {}) });
        summaries.push(...page.entries.filter(entry => entry.kind === 'message').map(entry => entry.summary ?? ''));
        if (!page.truncated || !page.nextCursor) break;
        cursor = page.nextCursor;
      }

      expect(summaries).toEqual(['start', 'Continue the review.', 'done']);
    } finally {
      await harness.shutdown();
    }
  });
});
