import { convertArrayToReadableStream, MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { describe, expect, it, vi } from 'vitest';

import { createScorer } from '../../evals';
import { EventEmitterPubSub } from '../../events/event-emitter';
import type { Event } from '../../events/types';
import { Mastra } from '../../mastra';
import { MockMemory } from '../../memory/mock';
import { InMemoryStore } from '../../storage';
import { Agent } from '../agent';
import { agentThreadStreamRuntime } from '../thread-stream-runtime';
import { AGENT_STREAM_TOPIC, AgentStreamEventTypes } from './constants';
import { takeRunScorerInstances } from './run-registry';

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

type ContinuationMode = 'none' | 'goal' | 'isTaskComplete' | 'onIterationComplete';

function createTripwireTestHarness(options: {
  executionEngine: 'default' | 'evented';
  mode: ContinuationMode;
  pubsub: EventEmitterPubSub;
  suffix: string;
}) {
  const { executionEngine, mode, pubsub, suffix } = options;
  const storage = new InMemoryStore();
  const memory = new MockMemory({ storage });
  const threadId = `tripwire-${mode}-${executionEngine}-${suffix}`;
  const resourceId = 'tripwire-user';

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

  const goalScorerRun = vi.fn(async () =>
    seenPrompts.length === 0
      ? { score: 0, reason: 'Objective not yet satisfied' }
      : { score: 1, reason: 'Objective satisfied' },
  );
  const taskScorerRun = vi.fn(async () =>
    seenPrompts.length === 0 ? { score: 0, reason: 'Task incomplete; retry' } : { score: 1, reason: 'Task complete' },
  );
  const onIterationComplete = vi.fn(async () =>
    seenPrompts.length === 0
      ? { continue: true as const, feedback: 'Keep working until answered.' }
      : { continue: false as const },
  );

  const agent = new Agent({
    id: `tripwire-agent-${mode}-${executionEngine}-${suffix}`,
    name: `tripwire-agent-${mode}-${executionEngine}-${suffix}`,
    instructions: 'Answer clearly.',
    model,
    memory,
    ...(mode === 'goal'
      ? {
          goal: {
            judge: 'mock-judge',
            maxRuns: 5,
            scorer: {
              id: 'tripwire-goal-scorer',
              name: 'Tripwire Goal Scorer',
              run: goalScorerRun,
            } as any,
          },
        }
      : {}),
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

  const runOptions = () => ({
    maxSteps: 3,
    memory: { thread: threadId, resource: resourceId },
    ...(mode === 'isTaskComplete'
      ? {
          isTaskComplete: {
            scorers: [
              {
                id: 'tripwire-task-scorer',
                name: 'Tripwire Task Scorer',
                run: taskScorerRun,
              } as any,
            ],
            maxAttempts: 2,
          },
        }
      : {}),
    ...(mode === 'onIterationComplete' ? { onIterationComplete } : {}),
  });

  return {
    storage,
    memory,
    threadId,
    resourceId,
    seenPrompts,
    rejectionStarted,
    goalScorerRun,
    taskScorerRun,
    onIterationComplete,
    mastra,
    runOptions,
  };
}

describe('durable agent input tripwire follow-up signals', () => {
  it.each([
    ['default', 'goal'],
    ['evented', 'goal'],
    ['default', 'isTaskComplete'],
    ['evented', 'isTaskComplete'],
    ['default', 'onIterationComplete'],
    ['evented', 'onIterationComplete'],
  ] as const)(
    'ends immediately on processInput rejection without invoking %s engine %s continuation or calling the model',
    async (executionEngine, mode) => {
      const pubsub = new EventEmitterPubSub();
      const harness = createTripwireTestHarness({ executionEngine, mode, pubsub, suffix: 'solo' });

      try {
        await harness.memory.createThread({ threadId: harness.threadId, resourceId: harness.resourceId });
        if (executionEngine === 'evented') {
          await harness.mastra.startWorkers();
        }
        const registered = harness.mastra.getAgent('a');
        if (mode === 'goal') {
          const setResult = await registered.setObjective('Finish the user task', {
            threadId: harness.threadId,
            resourceId: harness.resourceId,
          });
          expect(setResult?.status).toBe('active');
        }

        const rejectedStream = await registered.stream('SECRET_REJECTED_TEXT', harness.runOptions());
        let markFinished!: () => void;
        const workflowFinished = new Promise<void>(resolve => {
          markFinished = resolve;
        });
        const streamTopic = AGENT_STREAM_TOPIC(rejectedStream.runId);
        const onStreamEvent = async (event: Event) => {
          if (event.type === AgentStreamEventTypes.FINISH) {
            markFinished();
          }
        };
        await harness.mastra.pubsub.subscribeWithReplay(streamTopic, onStreamEvent);
        try {
          await rejectedStream.consumeStream();
          await workflowFinished;
        } finally {
          await harness.mastra.pubsub.unsubscribe(streamTopic, onStreamEvent).catch(() => {});
        }

        expect(harness.seenPrompts).toHaveLength(0);
        expect(harness.goalScorerRun).not.toHaveBeenCalled();
        expect(harness.taskScorerRun).not.toHaveBeenCalled();
        expect(harness.onIterationComplete).not.toHaveBeenCalled();

        const memStore = (await harness.storage.getStore('memory'))!;
        const stored = (await memStore.listMessages({ threadId: harness.threadId, perPage: false })).messages;
        expect(JSON.stringify(stored)).not.toContain('SECRET_REJECTED_TEXT');
      } finally {
        await harness.mastra.shutdown().catch(() => {});
        await pubsub.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each([
    ['default', 'none'],
    ['default', 'goal'],
    ['default', 'isTaskComplete'],
    ['default', 'onIterationComplete'],
    ['evented', 'goal'],
  ] as const)(
    'starts a fresh turn for a follow-up queued during processInput rejection on %s engine (mode: %s) without leaking rejected text or dropping the follow-up',
    async (executionEngine, mode) => {
      const pubsub = new AckBeforeDeliverPubSub(25);
      const harness = createTripwireTestHarness({ executionEngine, mode, pubsub, suffix: 'followup' });

      try {
        await harness.memory.createThread({ threadId: harness.threadId, resourceId: harness.resourceId });
        if (executionEngine === 'evented') {
          await harness.mastra.startWorkers();
        }
        const registered = harness.mastra.getAgent('a');
        if (mode === 'goal') {
          const setResult = await registered.setObjective('Finish the user task', {
            threadId: harness.threadId,
            resourceId: harness.resourceId,
          });
          expect(setResult?.status).toBe('active');
        }

        const rejectedStream = await registered.stream('SECRET_REJECTED_TEXT', harness.runOptions());
        const drainRejected = rejectedStream.consumeStream();

        await harness.rejectionStarted;
        // Enqueue a follow-up right as processInput rejects, while the ack-before-deliver
        // pubsub has not yet delivered the rejected run's completion to the thread runtime.
        const followup = registered.sendSignal(
          { type: 'user-message', contents: 'ALLOWED_FOLLOWUP_TEXT' },
          {
            resourceId: harness.resourceId,
            threadId: harness.threadId,
            ifActive: { behavior: 'deliver' },
            ifIdle: { behavior: 'wake' },
          },
        );
        await followup.accepted;
        await drainRejected;

        const memStore = (await harness.storage.getStore('memory'))!;
        await vi.waitFor(
          async () => {
            expect(
              agentThreadStreamRuntime.getActiveThreadRunId(
                { resourceId: harness.resourceId, threadId: harness.threadId },
                harness.mastra.pubsub,
              ),
            ).toBeUndefined();
            const stored = (await memStore.listMessages({ threadId: harness.threadId, perPage: false })).messages;
            const serialized = JSON.stringify(stored);
            expect(serialized).toContain('ALLOWED_FOLLOWUP_TEXT');
            expect(serialized).toContain('FOLLOWUP_REPLY_OK');
          },
          { timeout: 10_000 },
        );

        // The rejected text must never have reached the model or persisted memory.
        expect(harness.seenPrompts).toHaveLength(1);
        expect(harness.seenPrompts.some(p => p.includes('SECRET_REJECTED_TEXT'))).toBe(false);
        expect(harness.seenPrompts.some(p => p.includes('ALLOWED_FOLLOWUP_TEXT'))).toBe(true);

        const stored = (await memStore.listMessages({ threadId: harness.threadId, perPage: false })).messages;
        expect(JSON.stringify(stored)).not.toContain('SECRET_REJECTED_TEXT');
      } finally {
        await harness.mastra.shutdown().catch(() => {});
        await pubsub.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each(['default', 'evented'] as const)(
    'skips live scorers and score persistence on processInput rejection on %s engine while scoring accepted and output-tripwire runs',
    async executionEngine => {
      const pubsub = new EventEmitterPubSub();
      const storage = new InMemoryStore();
      const memory = new MockMemory({ storage });
      const resourceId = 'tripwire-scorer-user';
      const scorerCalls: string[] = [];

      const auditScorer = createScorer({
        id: `tripwire-audit-scorer-${executionEngine}`,
        name: `Tripwire Audit Scorer ${executionEngine}`,
        description: 'Records every run input handed to live scoring',
      }).generateScore(({ run }) => {
        scorerCalls.push(JSON.stringify(run.input));
        return 1;
      });

      const model = new MockLanguageModelV2({
        doStream: async ({ prompt }: any) => {
          const isOutputTripwire = JSON.stringify(prompt).includes('TRIGGER_OUTPUT_TRIPWIRE');
          return {
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              { type: 'text-start', id: 't1' },
              { type: 'text-delta', id: 't1', delta: isOutputTripwire ? 'BLOCK_OUTPUT_RESULT' : 'ACCEPTED_REPLY' },
              { type: 'text-end', id: 't1' },
              { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
            ]),
          };
        },
      });

      const agent = new Agent({
        id: `tripwire-scorer-agent-${executionEngine}`,
        name: `tripwire-scorer-agent-${executionEngine}`,
        instructions: 'Answer clearly.',
        model,
        memory,
        scorers: {
          audit: { scorer: auditScorer, sampling: { type: 'ratio', rate: 1 } },
        },
        inputProcessors: [
          {
            id: 'block-secret-scorer',
            processInput: ({ messages, abort }) => {
              if (JSON.stringify(messages).includes('SECRET_SCORER_REJECTED_TEXT')) {
                abort('Policy violation');
              }
              return messages;
            },
          },
        ],
        outputProcessors: [
          {
            id: 'block-output-result',
            processOutputResult: ({ messages, abort }) => {
              if (JSON.stringify(messages).includes('BLOCK_OUTPUT_RESULT')) {
                abort('Output policy violation');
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

      const waitForWorkflowFinish = async (runId: string, stream: Awaited<ReturnType<typeof agent.stream>>) => {
        let markFinished!: () => void;
        const workflowFinished = new Promise<void>(resolve => {
          markFinished = resolve;
        });
        const streamTopic = AGENT_STREAM_TOPIC(runId);
        const onStreamEvent = async (event: Event) => {
          if (event.type === AgentStreamEventTypes.FINISH) {
            markFinished();
          }
        };
        await mastra.pubsub.subscribeWithReplay(streamTopic, onStreamEvent);
        try {
          await stream.consumeStream();
          await workflowFinished;
        } finally {
          await mastra.pubsub.unsubscribe(streamTopic, onStreamEvent).catch(() => {});
        }
      };

      try {
        if (executionEngine === 'evented') {
          await mastra.startWorkers();
        }
        const registered = mastra.getAgent('a');
        const scoresStore = (await storage.getStore('scores'))!;

        // 1. Rejected input: live scorer must never run, nothing saved in scores, parked scorer instances released.
        const rejectedThread = `tripwire-scorer-rejected-${executionEngine}`;
        await memory.createThread({ threadId: rejectedThread, resourceId });
        const rejectedStream = await registered.stream('SECRET_SCORER_REJECTED_TEXT', {
          memory: { thread: rejectedThread, resource: resourceId },
        });
        await waitForWorkflowFinish(rejectedStream.runId, rejectedStream);
        // Allow any fire-and-forget scorer map + setImmediate hook to settle.
        await new Promise(resolve => setTimeout(resolve, 100));

        expect(scorerCalls).toHaveLength(0);
        expect(
          (await scoresStore.listScoresByRunId({ runId: rejectedStream.runId, pagination: { page: 0, perPage: 20 } }))
            .scores,
        ).toHaveLength(0);
        expect(takeRunScorerInstances(rejectedStream.runId, mastra)).toBeUndefined();

        // 2. Control: accepted input runs the live scorer and persists a score row.
        const acceptedThread = `tripwire-scorer-accepted-${executionEngine}`;
        await memory.createThread({ threadId: acceptedThread, resourceId });
        const acceptedStream = await registered.stream('ALLOWED_SCORER_TEXT', {
          memory: { thread: acceptedThread, resource: resourceId },
        });
        await waitForWorkflowFinish(acceptedStream.runId, acceptedStream);

        await vi.waitFor(
          async () => {
            expect(scorerCalls.some(c => c.includes('ALLOWED_SCORER_TEXT'))).toBe(true);
            expect(
              (
                await scoresStore.listScoresByRunId({
                  runId: acceptedStream.runId,
                  pagination: { page: 0, perPage: 20 },
                })
              ).scores.length,
            ).toBeGreaterThan(0);
          },
          { timeout: 10_000 },
        );

        // 3. Control: a later-stage processOutputResult tripwire still invokes live scorers.
        const outputTripwireThread = `tripwire-scorer-output-${executionEngine}`;
        await memory.createThread({ threadId: outputTripwireThread, resourceId });
        const outputTripwireStream = await registered.stream('TRIGGER_OUTPUT_TRIPWIRE', {
          memory: { thread: outputTripwireThread, resource: resourceId },
        });
        await waitForWorkflowFinish(outputTripwireStream.runId, outputTripwireStream);

        await vi.waitFor(
          async () => {
            expect(scorerCalls.some(c => c.includes('TRIGGER_OUTPUT_TRIPWIRE'))).toBe(true);
          },
          { timeout: 10_000 },
        );

        // Rejected input must never have appeared in any scorer invocation or persisted score row.
        expect(scorerCalls.some(c => c.includes('SECRET_SCORER_REJECTED_TEXT'))).toBe(false);
        expect(
          (await scoresStore.listScoresByRunId({ runId: rejectedStream.runId, pagination: { page: 0, perPage: 20 } }))
            .scores,
        ).toHaveLength(0);
      } finally {
        await mastra.shutdown().catch(() => {});
        await pubsub.close().catch(() => {});
      }
    },
    20_000,
  );
});
