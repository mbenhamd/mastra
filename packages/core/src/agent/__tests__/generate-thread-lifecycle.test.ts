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
    agentOverrides?: Record<string, unknown>;
    twoTools?: boolean;
  } = {},
) {
  const prompts: string[] = [];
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
      return { done: true };
    },
  } as any);
  const storage = new InMemoryStore();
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
  return { agent: mastra.getAgent('a'), prompts, pubsub, work };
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
});
