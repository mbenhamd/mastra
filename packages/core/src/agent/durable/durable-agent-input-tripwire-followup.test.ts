import { convertArrayToReadableStream, MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { describe, expect, it, vi } from 'vitest';

import { EventEmitterPubSub } from '../../events/event-emitter';
import type { Event } from '../../events/types';
import { Mastra } from '../../mastra';
import { MockMemory } from '../../memory/mock';
import { InMemoryStore } from '../../storage';
import { Agent } from '../agent';
import { agentThreadStreamRuntime } from '../thread-stream-runtime';

/**
 * PubSub that acknowledges `publish()` immediately and delivers to subscribers
 * after a short delay (like UnixSocketPubSub / brokered transports), exposing
 * the window where a follow-up signal arrives after `processInput` trips but
 * before the rejected run's completion reaches the thread runtime.
 */
class AckBeforeDeliverPubSub extends EventEmitterPubSub {
  readonly #pendingTimers = new Set<ReturnType<typeof setTimeout>>();

  constructor(private readonly delayMs: number) {
    super();
  }

  override async publish(topic: string, event: Omit<Event, 'id' | 'createdAt'>): Promise<void> {
    const timer = setTimeout(() => {
      this.#pendingTimers.delete(timer);
      void super.publish(topic, event);
    }, this.delayMs);
    timer.unref?.();
    this.#pendingTimers.add(timer);
  }

  override async close(): Promise<void> {
    for (const timer of this.#pendingTimers) clearTimeout(timer);
    this.#pendingTimers.clear();
    await super.close();
  }
}

describe('durable agent input tripwire follow-up signals', () => {
  it.each(['default', 'evented'] as const)(
    'starts a fresh turn for a follow-up queued during processInput rejection on %s engine without leaking rejected text or dropping the follow-up',
    async executionEngine => {
      const pubsub = new AckBeforeDeliverPubSub(25);
      const storage = new InMemoryStore();
      const memory = new MockMemory({ storage });
      const threadId = `tripwire-followup-${executionEngine}`;
      const resourceId = 'tripwire-user';
      await memory.createThread({ threadId, resourceId });

      const seenPrompts: string[] = [];
      const model = new MockLanguageModelV2({
        doStream: async ({ prompt }: any) => {
          seenPrompts.push(JSON.stringify(prompt));
          return {
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              { type: 'text-start', id: 't1' },
              { type: 'text-delta', id: 't1', delta: 'FOLLOWUP_REPLY_OK' },
              { type: 'text-end', id: 't1' },
              { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
            ]),
          };
        },
      });

      let rejectedTriggered!: () => void;
      const rejectionStarted = new Promise<void>(resolve => {
        rejectedTriggered = resolve;
      });

      const agent = new Agent({
        id: `tripwire-followup-agent-${executionEngine}`,
        name: `tripwire-followup-agent-${executionEngine}`,
        instructions: 'Answer clearly.',
        model,
        memory,
        inputProcessors: [
          {
            id: 'block-secret',
            processInput: ({ messages, abort }) => {
              if (JSON.stringify(messages).includes('SECRET_REJECTED_TEXT')) {
                rejectedTriggered();
                abort('Policy violation');
              }
              return messages;
            },
          },
        ],
      });

      const mastra = new Mastra({
        agents: { a: agent },
        durable: { executionEngine },
        storage,
        pubsub,
        logger: false,
      });

      try {
        if (executionEngine === 'evented') {
          await mastra.startWorkers();
        }
        const registered = mastra.getAgent('a');

        const rejectedStream = await registered.stream('SECRET_REJECTED_TEXT', {
          memory: { thread: threadId, resource: resourceId },
        });
        const drainRejected = rejectedStream.consumeStream();

        await rejectionStarted;
        // Enqueue a follow-up right as processInput rejects, while the ack-before-deliver
        // pubsub has not yet delivered the rejected run's completion to the thread runtime.
        const followup = registered.sendSignal(
          { type: 'user-message', contents: 'ALLOWED_FOLLOWUP_TEXT' },
          {
            resourceId,
            threadId,
            ifActive: { behavior: 'deliver' },
            ifIdle: { behavior: 'wake' },
          },
        );
        await followup.accepted;
        await drainRejected;

        const memStore = (await storage.getStore('memory'))!;
        await vi.waitFor(
          async () => {
            expect(agentThreadStreamRuntime.getActiveThreadRunId({ resourceId, threadId }, pubsub)).toBeUndefined();
            const stored = (await memStore.listMessages({ threadId, perPage: false })).messages;
            const serialized = JSON.stringify(stored);
            expect(serialized).toContain('ALLOWED_FOLLOWUP_TEXT');
            expect(serialized).toContain('FOLLOWUP_REPLY_OK');
          },
          { timeout: 10_000 },
        );

        // The rejected text must never have reached the model or persisted memory.
        expect(seenPrompts.length).toBe(1);
        expect(seenPrompts.some(p => p.includes('SECRET_REJECTED_TEXT'))).toBe(false);
        expect(seenPrompts.some(p => p.includes('ALLOWED_FOLLOWUP_TEXT'))).toBe(true);

        const stored = (await memStore.listMessages({ threadId, perPage: false })).messages;
        expect(JSON.stringify(stored)).not.toContain('SECRET_REJECTED_TEXT');
      } finally {
        await mastra.shutdown().catch(() => {});
        await pubsub.close().catch(() => {});
      }
    },
    20_000,
  );
});
