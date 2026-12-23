import { convertArrayToReadableStream, MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';

import { EventEmitterPubSub } from '../../events/event-emitter';
import { Mastra } from '../../mastra';
import { MockMemory } from '../../memory/mock';
import { RequestContext } from '../../request-context';
import { InMemoryStore } from '../../storage';
import { createTool } from '../../tools';
import { Agent } from '../agent';
import { AgentThreadStreamRuntime, agentThreadStreamRuntime } from '../thread-stream-runtime';
import { agentInOtherProcess } from './other-process-agent';

const usage = { inputTokens: 1, outputTokens: 1, totalTokens: 2 };
const thread = { resourceId: 'res-gen', threadId: 'thread-gen' };
const memory = { resource: thread.resourceId, thread: thread.threadId };
const threadKey = `${thread.resourceId}\u0000${thread.threadId}`;

function makeAgent(
  kind: 'approval' | 'suspend',
  options: {
    pubsub?: EventEmitterPubSub;
    storage?: InMemoryStore;
    agentOverrides?: Record<string, unknown>;
    twoTools?: boolean;
    toolDelayMs?: number;
  } = {},
) {
  const prompts: string[] = [];
  let toolRuns = 0;
  const nextStep = (prompt: unknown[]) => {
    const serialized = JSON.stringify(prompt);
    prompts.push(serialized);
    const last = prompt.at(-1) as { role?: string } | undefined;
    const hasC1 = serialized.includes('"c1"') && serialized.includes('"tool-result"');
    const hasC2 = serialized.includes('"c2"') && serialized.includes('"tool-result"');
    if (last?.role === 'user' && serialized.includes('NEEDTOOL') && !hasC1) return 'call-c1';
    if (options.twoTools && serialized.includes('NEEDTOOL') && hasC1 && !hasC2) return 'call-c2';
    return `reply ${prompts.length}`;
  };
  const model = new MockLanguageModelV2({
    doGenerate: async ({ prompt }: any) => {
      const action = nextStep(prompt);
      if (action === 'call-c1' || action === 'call-c2') {
        const toolCallId = action === 'call-c1' ? 'c1' : 'c2';
        return {
          content: [{ type: 'tool-call' as const, toolCallId, toolName: 'work', input: '{}' }],
          finishReason: 'tool-calls' as const,
          usage,
          warnings: [],
        };
      }
      return {
        content: [{ type: 'text' as const, text: action }],
        finishReason: 'stop' as const,
        usage,
        warnings: [],
      };
    },
    doStream: async ({ prompt }: any) => {
      const action = nextStep(prompt);
      const parts: any[] =
        action === 'call-c1' || action === 'call-c2'
          ? [
              {
                type: 'tool-call',
                toolCallId: action === 'call-c1' ? 'c1' : 'c2',
                toolName: 'work',
                input: '{}',
              },
              { type: 'finish', finishReason: 'tool-calls', usage },
            ]
          : [
              { type: 'text-start', id: 't' },
              { type: 'text-delta', id: 't', delta: action },
              { type: 'text-end', id: 't' },
              { type: 'finish', finishReason: 'stop', usage },
            ];
      return {
        stream: convertArrayToReadableStream([{ type: 'stream-start', warnings: [] }, ...parts]),
      };
    },
  });
  const work = createTool({
    id: 'work',
    description: 'work tool',
    inputSchema: z.object({}),
    ...(kind === 'approval' ? { requireApproval: true } : { suspendSchema: z.any(), resumeSchema: z.any() }),
    execute: async (_input: any, ctx: any) => {
      if (kind === 'suspend' && !ctx?.agent?.resumeData) return ctx.agent.suspend({ question: 'continue?' });
      toolRuns++;
      if (options.toolDelayMs) await new Promise(resolve => setTimeout(resolve, options.toolDelayMs));
      return { done: true };
    },
  } as any);
  const storage = options.storage ?? new InMemoryStore();
  const pubsub = options.pubsub ?? new EventEmitterPubSub();
  const mastra = new Mastra({
    agents: {
      a: new Agent({
        id: 'gen-lifecycle-agent',
        name: 'gen-lifecycle-agent',
        instructions: 'Answer briefly.',
        model,
        memory: new MockMemory({ storage }),
        tools: { work },
        ...(options.agentOverrides ?? {}),
      }),
    },
    storage,
    pubsub,
    logger: false,
  });
  return { agent: mastra.getAgent('a'), prompts, pubsub, storage, work, getToolRuns: () => toolRuns };
}

function createCountingAbortController() {
  const controller = new AbortController();
  const liveListeners = new Set<EventListenerOrEventListenerObject>();
  const add = controller.signal.addEventListener.bind(controller.signal);
  const remove = controller.signal.removeEventListener.bind(controller.signal);
  controller.signal.addEventListener = ((type: any, listener: any, opts: any) => {
    liveListeners.add(listener);
    return add(type, listener, opts);
  }) as typeof controller.signal.addEventListener;
  controller.signal.removeEventListener = ((type: any, listener: any, opts: any) => {
    liveListeners.delete(listener);
    return remove(type, listener, opts);
  }) as typeof controller.signal.removeEventListener;
  return { controller, liveListeners };
}

describe('generate() thread lifecycle, resumeGenerate(), and early-failure cleanup', () => {
  beforeEach(() => {
    agentThreadStreamRuntime.resetForTests();
  });

  afterEach(() => {
    vi.restoreAllMocks();
    agentThreadStreamRuntime.resetForTests();
  });

  it.each([
    { kind: 'approval' as const, resumeMode: 'approve' as const },
    { kind: 'approval' as const, resumeMode: 'decline' as const },
    { kind: 'suspend' as const, resumeMode: 'resume' as const },
  ])(
    'releases the parked thread after $kind $resumeMode via resumeGenerate() in the same process',
    async ({ kind, resumeMode }) => {
      const { agent, prompts, pubsub } = makeAgent(kind);
      const suspended = await agent.generate('NEEDTOOL', { memory });
      expect(suspended.finishReason).toBe('suspended');
      const runId = suspended.runId;

      await vi.waitFor(() => {
        expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, agent.getPubSub())).toBe(runId);
      });

      const resumed =
        resumeMode === 'approve'
          ? await agent.approveToolCallGenerate({ runId, toolCallId: 'c1' })
          : resumeMode === 'decline'
            ? await agent.declineToolCallGenerate({ runId, toolCallId: 'c1', reason: 'not now' })
            : await agent.resumeGenerate({ answer: 'yes' }, { runId, toolCallId: 'c1' });
      expect(resumed.finishReason).toBe('stop');

      await vi.waitFor(() => {
        expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, agent.getPubSub())).toBeUndefined();
      });

      const beforeSignal = prompts.length;
      const signalHandle = agent.sendSignal(
        { type: 'user-message', contents: 'AFTER_SIGNAL' },
        { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
      );
      const signalAccepted = await signalHandle.accepted;
      expect(signalAccepted.action).toBe('wake');
      await vi.waitFor(() => {
        expect(prompts.slice(beforeSignal).some(p => p.includes('AFTER_SIGNAL'))).toBe(true);
      });
      await vi.waitFor(() => {
        expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, agent.getPubSub())).toBeUndefined();
      });

      const beforeQueue = prompts.length;
      const queued = await agent.queueMessage({ contents: 'AFTER_QUEUE' }, thread).accepted;
      expect(queued.action).toBe('wake');
      await vi.waitFor(() => {
        expect(prompts.slice(beforeQueue).some(p => p.includes('AFTER_QUEUE'))).toBe(true);
      });
    },
  );

  it.each([
    { kind: 'approval' as const, resumeMode: 'approve' as const },
    { kind: 'approval' as const, resumeMode: 'decline' as const },
    { kind: 'suspend' as const, resumeMode: 'resume' as const },
  ])(
    'releases the thread lease after $kind $resumeMode via resumeGenerate() so another process can run',
    async ({ kind, resumeMode }) => {
      const pubsub = new EventEmitterPubSub();
      const { agent, prompts } = makeAgent(kind, { pubsub });
      const suspended = await agent.generate('NEEDTOOL', { memory });
      expect(suspended.finishReason).toBe('suspended');
      const runId = suspended.runId;

      await vi.waitFor(async () => {
        expect(await pubsub.getLeaseOwner(threadKey)).toBeTruthy();
      });

      const resumed =
        resumeMode === 'approve'
          ? await agent.approveToolCallGenerate({ runId, toolCallId: 'c1' })
          : resumeMode === 'decline'
            ? await agent.declineToolCallGenerate({ runId, toolCallId: 'c1', reason: 'nope' })
            : await agent.resumeGenerate({ answer: 'yes' }, { runId, toolCallId: 'c1' });
      expect(resumed.finishReason).toBe('stop');

      await vi.waitFor(async () => {
        expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
      });

      const otherRuntime = new AgentThreadStreamRuntime();
      const other = agentInOtherProcess(agent, otherRuntime);
      try {
        const streamed = await other.agent.stream('FROM_OTHER_STREAM', { memory });
        const streamedText = await streamed.text;
        expect(streamedText).toMatch(/^reply \d+$/);
        expect(await streamed.finishReason).toBe('stop');

        await vi.waitFor(async () => {
          expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
        });

        const generated = await other.agent.generate('FROM_OTHER_GENERATE', { memory });
        expect(generated.text).toMatch(/^reply \d+$/);
        expect(generated.finishReason).toBe('stop');

        await vi.waitFor(async () => {
          expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
        });

        const beforeSignal = prompts.length;
        const sent = other.agent.sendSignal(
          { type: 'user-message', contents: 'FROM_OTHER_SIGNAL' },
          { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
        );
        expect((await sent.accepted).action).toBe('wake');
        await vi.waitFor(() => {
          expect(prompts.slice(beforeSignal).some(p => p.includes('FROM_OTHER_SIGNAL'))).toBe(true);
        });
      } finally {
        other.restore();
      }
    },
  );

  it('tracks a re-suspension through resumeGenerate() and releases the thread once the final resume completes', async () => {
    const pubsub = new EventEmitterPubSub();
    const { agent, prompts } = makeAgent('approval', { pubsub, twoTools: true });
    const first = await agent.generate('NEEDTOOL', { memory });
    expect(first.finishReason).toBe('suspended');

    const second = await agent.approveToolCallGenerate({ runId: first.runId, toolCallId: 'c1' });
    expect(second.finishReason).toBe('suspended');
    await vi.waitFor(() => {
      expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, agent.getPubSub())).toBe(first.runId);
    });

    const final = await agent.approveToolCallGenerate({ runId: first.runId, toolCallId: 'c2' });
    expect(final.finishReason).toBe('stop');
    await vi.waitFor(async () => {
      expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, agent.getPubSub())).toBeUndefined();
      expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
    });

    const before = prompts.length;
    const followUp = agent.sendSignal(
      { type: 'user-message', contents: 'AFTER_TWO_APPROVALS' },
      { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
    );
    expect((await followUp.accepted).action).toBe('wake');
    await vi.waitFor(() => {
      expect(prompts.slice(before).some(p => p.includes('AFTER_TWO_APPROVALS'))).toBe(true);
    });
  });

  it('preserves tool-surface fence cleanup across generate() and approveToolCallGenerate() with controller context', async () => {
    const { agent, work } = makeAgent('approval');
    const requestContext = new RequestContext<any>();
    requestContext.set('controller', { state: {}, tag: 'gen-fence' });
    const opts = { memory, requestContext, toolsetsMode: 'replace' as const, toolsets: { s: { work } } };

    const first = await agent.generate('NEEDTOOL', opts);
    expect(first.finishReason).toBe('suspended');

    const resumed = await agent.approveToolCallGenerate({ ...opts, runId: first.runId, toolCallId: 'c1' });
    expect(resumed.finishReason).toBe('stop');

    const next = await agent.generate('AGAIN', opts);
    expect(next.finishReason).toBe('stop');
  });

  it.each([
    { method: 'generate' as const, failureKind: 'processor' as const },
    { method: 'generate' as const, failureKind: 'resolver' as const },
    { method: 'stream' as const, failureKind: 'processor' as const },
    { method: 'stream' as const, failureKind: 'resolver' as const },
  ])(
    'cleans up prepared run and caller abort listener when threadless $method() fails early ($failureKind)',
    async ({ method, failureKind }) => {
      const boom = () => {
        throw new Error('early failure');
      };
      const { agent } = makeAgent('approval', {
        agentOverrides:
          failureKind === 'processor'
            ? { inputProcessors: [{ id: 'boom-proc', processInput: boom }] }
            : { inputProcessors: () => boom() },
      });
      const { controller, liveListeners } = createCountingAbortController();
      const runId = `threadless-leak-${method}-${failureKind}`;

      await expect(async () => {
        if (method === 'generate') {
          await agent.generate('hello', { runId, abortSignal: controller.signal });
        } else {
          const out = await agent.stream('hello', { runId, abortSignal: controller.signal });
          await out.consumeStream();
        }
      }).rejects.toThrow(/early failure|Input processor error/);

      expect(liveListeners.size).toBe(0);
      expect(agent.abortRunStream(runId)).toBe(false);
    },
  );

  it.each(['user-message', 'system-reminder'] as const)(
    'keeps signal admission for %s after a tool call has started even when stopWhen throws before step-finish',
    async signalType => {
      let toolRuns = 0;
      const charge = createTool({
        id: 'charge',
        description: 'side-effect tool',
        inputSchema: z.object({}),
        execute: async () => {
          toolRuns++;
          return { charged: true };
        },
      });
      const model = new MockLanguageModelV2({
        doStream: async ({ prompt }: any) => {
          const last = prompt.at(-1) as { role?: string } | undefined;
          const parts: any[] =
            last?.role !== 'tool'
              ? [
                  { type: 'tool-call', toolCallId: 'c-stopwhen', toolName: 'charge', input: '{}' },
                  { type: 'finish', finishReason: 'tool-calls', usage },
                ]
              : [
                  { type: 'text-start', id: 't' },
                  { type: 'text-delta', id: 't', delta: 'done' },
                  { type: 'text-end', id: 't' },
                  { type: 'finish', finishReason: 'stop', usage },
                ];
          return {
            stream: convertArrayToReadableStream([{ type: 'stream-start', warnings: [] }, ...parts]),
          };
        },
      });
      const pubsub = new EventEmitterPubSub();
      const storage = new InMemoryStore();
      const mastra = new Mastra({
        agents: {
          a: new Agent({
            id: 'stopwhen-tool-agent',
            name: 'stopwhen-tool-agent',
            instructions: 'Use charge.',
            model,
            memory: new MockMemory({ storage }),
            tools: { charge },
          }),
        },
        storage,
        pubsub,
        logger: false,
      });
      const agent = mastra.getAgent('a');

      let attempt = 0;
      const sendOnce = async () => {
        attempt++;
        const currentAttempt = attempt;
        const handle = agent.sendSignal(
          { id: `sig-stopwhen-once-${signalType}`, type: signalType, contents: 'charge now' },
          {
            ...thread,
            ifIdle: {
              behavior: 'wake',
              streamOptions: {
                stopWhen: () => {
                  if (currentAttempt === 1) throw new Error('stopWhen boom');
                  return false;
                },
              },
            },
          },
        );
        const accepted = await handle.accepted;
        if (accepted.action === 'wake' && accepted.output) {
          await accepted.output._waitUntilFinished().catch(() => {});
        }
        return accepted;
      };

      const first = await sendOnce();
      expect(first.action).toBe('wake');
      expect(first.output?.status).toBe('failed');
      expect(first.output?._hasStartedToolCall()).toBe(true);
      expect(toolRuns).toBe(1);

      await vi.waitFor(async () => {
        expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, agent.getPubSub())).toBeUndefined();
        expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
      });

      const retry = await sendOnce();
      expect(retry.runId).toBe(first.runId);
      expect(retry.action).toBe('deliver');
      await new Promise(resolve => setTimeout(resolve, 60));
      expect(toolRuns).toBe(1);
    },
  );

  it.each([
    { first: 'generate' as const, resume: 'generate' as const, subscribed: false },
    { first: 'generate' as const, resume: 'generate' as const, subscribed: true },
    { first: 'stream' as const, resume: 'generate' as const, subscribed: false },
    { first: 'stream' as const, resume: 'generate' as const, subscribed: true },
    { first: 'generate' as const, resume: 'stream' as const, subscribed: false },
    { first: 'generate' as const, resume: 'stream' as const, subscribed: true },
    { first: 'stream' as const, resume: 'stream' as const, subscribed: false },
    { first: 'stream' as const, resume: 'stream' as const, subscribed: true },
  ])(
    'approves a $first()-parked run from another runtime via $resume (subscribed=$subscribed) with a slow tool and retires the parking runtime',
    async ({ first, resume, subscribed }) => {
      const pubsub = new EventEmitterPubSub();
      const firstSide = makeAgent('approval', { pubsub });
      const secondSide = makeAgent('approval', { pubsub, storage: firstSide.storage, toolDelayMs: 150 });
      const otherRuntime = new AgentThreadStreamRuntime();
      const other = agentInOtherProcess(secondSide.agent, otherRuntime);
      let subscription: Awaited<ReturnType<typeof secondSide.agent.subscribeToThread>> | undefined;
      try {
        if (subscribed) {
          subscription = await other.agent.subscribeToThread(thread);
          void (async () => {
            try {
              for await (const _chunk of subscription!.stream) {
                void _chunk;
              }
            } catch {
              // ignore teardown
            }
          })();
        }

        let runId: string;
        if (first === 'generate') {
          const res = await firstSide.agent.generate('NEEDTOOL', { memory });
          expect(res.finishReason).toBe('suspended');
          runId = res.runId;
        } else {
          const s = await firstSide.agent.stream('NEEDTOOL', { memory });
          await s.consumeStream();
          expect(await s.finishReason).toBe('suspended');
          runId = s.runId;
        }

        await vi.waitFor(async () => {
          expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, firstSide.agent.getPubSub())).toBe(runId);
          expect(await pubsub.getLeaseOwner(threadKey)).toBeTruthy();
        });

        let finishReason: string | undefined;
        let text: string;
        if (resume === 'generate') {
          const resumed = await other.agent.approveToolCallGenerate({ runId, toolCallId: 'c1' });
          finishReason = resumed.finishReason;
          text = resumed.text;
        } else {
          const resumed = await other.agent.approveToolCall({ runId, toolCallId: 'c1' });
          await resumed.consumeStream();
          finishReason = await resumed.finishReason;
          text = await resumed.text;
        }

        expect(finishReason).toBe('stop');
        expect(text).toMatch(/^reply \d+$/);
        expect(secondSide.getToolRuns()).toBe(1);

        await vi.waitFor(async () => {
          expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
          expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, firstSide.agent.getPubSub())).toBeUndefined();
          expect(otherRuntime.getActiveThreadRunId(thread, secondSide.agent.getPubSub())).toBeUndefined();
        });

        // A follow-up signal sent on the parking runtime immediately wakes and reaches the model.
        const beforeFollowUp = firstSide.prompts.length;
        const followUp = firstSide.agent.sendSignal(
          { type: 'user-message', contents: 'AFTER_CROSS_PROCESS_APPROVE' },
          { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
        );
        expect((await followUp.accepted).action).toBe('wake');
        await vi.waitFor(() => {
          expect(firstSide.prompts.slice(beforeFollowUp).some(p => p.includes('AFTER_CROSS_PROCESS_APPROVE'))).toBe(
            true,
          );
        });
      } finally {
        subscription?.unsubscribe();
        other.restore();
      }
    },
  );

  it.each(['generate', 'stream'] as const)(
    'cancels a busy-thread wait in %s() when caller abortSignal fires and cleans up listeners',
    async method => {
      let releaseFirst!: () => void;
      const gate = new Promise<void>(resolve => {
        releaseFirst = resolve;
      });
      const blockingModel = new MockLanguageModelV2({
        doGenerate: async () => {
          await gate;
          return {
            content: [{ type: 'text' as const, text: 'first done' }],
            finishReason: 'stop' as const,
            usage,
            warnings: [],
          };
        },
        doStream: async () => {
          await gate;
          return {
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              { type: 'text-start', id: 't' },
              { type: 'text-delta', id: 't', delta: 'first done' },
              { type: 'text-end', id: 't' },
              { type: 'finish', finishReason: 'stop', usage },
            ]),
          };
        },
      });
      const pubsub = new EventEmitterPubSub();
      const storage = new InMemoryStore();
      const mastra = new Mastra({
        agents: {
          a: new Agent({
            id: 'busy-abort-agent',
            name: 'busy-abort-agent',
            instructions: 'Wait.',
            model: blockingModel,
            memory: new MockMemory({ storage }),
          }),
        },
        storage,
        pubsub,
        logger: false,
      });
      const agent = mastra.getAgent('a');

      const first = await agent.stream('hold thread', { memory });
      const firstDone = first.consumeStream();
      await vi.waitFor(() => {
        expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, agent.getPubSub())).toBe(first.runId);
      });

      const { controller, liveListeners } = createCountingAbortController();
      const waitingCall =
        method === 'generate'
          ? agent.generate('waiting caller', { memory, abortSignal: controller.signal })
          : agent.stream('waiting caller', { memory, abortSignal: controller.signal });

      setTimeout(() => controller.abort(new Error('caller cancelled wait')), 40);
      await expect(waitingCall).rejects.toThrow('caller cancelled wait');
      expect(liveListeners.size).toBe(0);

      releaseFirst();
      await firstDone;
      await vi.waitFor(async () => {
        expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, agent.getPubSub())).toBeUndefined();
        expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
      });

      const after = await agent.generate('after cancel', { memory });
      expect(after.finishReason).toBe('stop');
      expect(after.text).toBe('first done');
    },
  );

  it('removes abort listeners after a busy-thread wait resolves normally', async () => {
    let releaseFirst!: () => void;
    const gate = new Promise<void>(resolve => {
      releaseFirst = resolve;
    });
    let calls = 0;
    const model = new MockLanguageModelV2({
      doGenerate: async () => {
        calls++;
        if (calls === 1) await gate;
        return {
          content: [{ type: 'text' as const, text: `reply-${calls}` }],
          finishReason: 'stop' as const,
          usage,
          warnings: [],
        };
      },
      doStream: async () => {
        calls++;
        if (calls === 1) await gate;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'text-start', id: 't' },
            { type: 'text-delta', id: 't', delta: `reply-${calls}` },
            { type: 'text-end', id: 't' },
            { type: 'finish', finishReason: 'stop', usage },
          ]),
        };
      },
    });
    const pubsub = new EventEmitterPubSub();
    const storage = new InMemoryStore();
    const mastra = new Mastra({
      agents: {
        a: new Agent({
          id: 'busy-normal-agent',
          name: 'busy-normal-agent',
          instructions: 'Wait.',
          model,
          memory: new MockMemory({ storage }),
        }),
      },
      storage,
      pubsub,
      logger: false,
    });
    const agent = mastra.getAgent('a');

    const first = await agent.stream('hold thread', { memory });
    const firstDone = first.consumeStream();
    await vi.waitFor(() => {
      expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, agent.getPubSub())).toBe(first.runId);
    });

    const { controller, liveListeners } = createCountingAbortController();
    const waiting = agent.generate('second turn', { memory, abortSignal: controller.signal });
    setTimeout(() => releaseFirst(), 30);

    await firstDone;
    const second = await waiting;
    expect(second.finishReason).toBe('stop');
    expect(second.text).toBe('reply-2');
    await vi.waitFor(() => {
      expect(liveListeners.size).toBe(0);
    });
  });
});
