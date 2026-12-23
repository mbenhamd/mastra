import { AsyncLocalStorage } from 'node:async_hooks';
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
    twoApprovalsInOneStep?: boolean;
    toolDelayMs?: number;
    modelDelayMs?: number;
    firstModelGate?: Promise<void>;
    onFirstModelEntered?: () => void;
  } = {},
) {
  const prompts: string[] = [];
  let toolRuns = 0;
  let firstModelGated = false;
  const waitFirstModel = async () => {
    if (!firstModelGated && options.firstModelGate) {
      firstModelGated = true;
      options.onFirstModelEntered?.();
      await options.firstModelGate;
    }
  };
  const nextStep = (prompt: unknown[]) => {
    const serialized = JSON.stringify(prompt);
    prompts.push(serialized);
    const last = prompt.at(-1) as { role?: string } | undefined;
    const hasC1 = serialized.includes('"c1"') && serialized.includes('"tool-result"');
    const hasC2 = serialized.includes('"c2"') && serialized.includes('"tool-result"');
    if (last?.role === 'user' && JSON.stringify(last).includes('NEEDTOOL') && !hasC1) {
      return options.twoApprovalsInOneStep ? 'call-c1-c2' : 'call-c1';
    }
    if (options.twoTools && last?.role !== 'user' && serialized.includes('NEEDTOOL') && hasC1 && !hasC2) {
      return 'call-c2';
    }
    return `reply ${prompts.length}`;
  };
  const model = new MockLanguageModelV2({
    doGenerate: async ({ prompt }: any) => {
      await waitFirstModel();
      if (options.modelDelayMs) await new Promise(resolve => setTimeout(resolve, options.modelDelayMs));
      const action = nextStep(prompt);
      if (action === 'call-c1-c2') {
        return {
          content: [
            { type: 'tool-call' as const, toolCallId: 'c1', toolName: 'work', input: '{}' },
            { type: 'tool-call' as const, toolCallId: 'c2', toolName: 'work', input: '{}' },
          ],
          finishReason: 'tool-calls' as const,
          usage,
          warnings: [],
        };
      }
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
      await waitFirstModel();
      if (options.modelDelayMs) await new Promise(resolve => setTimeout(resolve, options.modelDelayMs));
      const action = nextStep(prompt);
      const parts: any[] =
        action === 'call-c1-c2'
          ? [
              { type: 'tool-call', toolCallId: 'c1', toolName: 'work', input: '{}' },
              { type: 'tool-call', toolCallId: 'c2', toolName: 'work', input: '{}' },
              { type: 'finish', finishReason: 'tool-calls', usage },
            ]
          : action === 'call-c1' || action === 'call-c2'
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

function createCrossProcessPubSub() {
  const pubsub = new EventEmitterPubSub();
  const wrappedCallbacks = new WeakMap<Function, Function>();
  const originalSubscribe = pubsub.subscribe.bind(pubsub);
  const originalUnsubscribe = pubsub.unsubscribe.bind(pubsub);
  pubsub.subscribe = ((topic: string, cb: any) => {
    const runInSubscriberContext = AsyncLocalStorage.snapshot();
    const wrapped = (...args: any[]) => runInSubscriberContext(() => cb(...args));
    wrappedCallbacks.set(cb, wrapped);
    return originalSubscribe(topic, wrapped as any);
  }) as typeof pubsub.subscribe;
  pubsub.unsubscribe = ((topic: string, cb: any) => {
    const wrapped = wrappedCallbacks.get(cb) ?? cb;
    return originalUnsubscribe(topic, wrapped as any);
  }) as typeof pubsub.unsubscribe;
  return pubsub;
}

function agentsInOtherProcesses<T extends Agent<any, any, any, any>>(
  entries: ReadonlyArray<readonly [T, AgentThreadStreamRuntime]>,
) {
  const runningIn = new AsyncLocalStorage<AgentThreadStreamRuntime>();
  const spies = Object.entries(Object.getOwnPropertyDescriptors(AgentThreadStreamRuntime.prototype)).flatMap(
    ([name, { value: method }]) =>
      typeof method === 'function' && name !== 'constructor'
        ? vi
            .spyOn(agentThreadStreamRuntime as any, name)
            .mockImplementation((...args: unknown[]) =>
              method.apply(runningIn.getStore() ?? agentThreadStreamRuntime, args),
            )
        : [],
  );
  const forwardedMethods = new Set<PropertyKey>([
    'stream',
    'generate',
    'resumeStream',
    'approveToolCall',
    'declineToolCall',
    'resumeGenerate',
    'approveToolCallGenerate',
    'declineToolCallGenerate',
    'sendSignal',
    'queueMessage',
    'subscribeToThread',
  ]);
  const agents = entries.map(
    ([agent, runtime]) =>
      new Proxy(agent, {
        get(target, property) {
          const value: any = Reflect.get(target, property, target);
          if (forwardedMethods.has(property)) {
            return (...args: unknown[]) => runningIn.run(runtime, () => value.apply(target, args));
          }
          return typeof value === 'function' ? value.bind(target) : value;
        },
      }),
  );
  return { agents, restore: () => spies.forEach(spy => spy.mockRestore()) };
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

  it.each(['generate', 'stream'] as const)(
    'returns a second %s approval to the original parking runtime after another runtime handled the first (A -> B -> A)',
    async mode => {
      const pubsub = new EventEmitterPubSub();
      const firstSide = makeAgent('approval', { pubsub, twoTools: true });
      const secondSide = makeAgent('approval', { pubsub, storage: firstSide.storage, twoTools: true });
      const otherRuntime = new AgentThreadStreamRuntime();
      const other = agentInOtherProcess(secondSide.agent, otherRuntime);
      try {
        let runId: string;
        if (mode === 'generate') {
          const res = await firstSide.agent.generate('NEEDTOOL', { memory });
          expect(res.finishReason).toBe('suspended');
          runId = res.runId;
        } else {
          const s = await firstSide.agent.stream('NEEDTOOL', { memory });
          await s.consumeStream();
          expect(await s.finishReason).toBe('suspended');
          runId = s.runId;
        }

        // First approval goes to B and re-parks on c2.
        if (mode === 'generate') {
          const step2 = await other.agent.approveToolCallGenerate({ runId, toolCallId: 'c1' });
          expect(step2.finishReason).toBe('suspended');
        } else {
          const step2 = await other.agent.approveToolCall({ runId, toolCallId: 'c1' });
          await step2.consumeStream();
          expect(await step2.finishReason).toBe('suspended');
        }
        expect(secondSide.getToolRuns()).toBe(1);

        // Second approval returns to A (which still holds the stale parked record with registeredElsewhere).
        if (mode === 'generate') {
          const final = await firstSide.agent.approveToolCallGenerate({ runId, toolCallId: 'c2' });
          expect(final.finishReason).toBe('stop');
          expect(final.text).toMatch(/^reply \d+$/);
        } else {
          const final = await firstSide.agent.approveToolCall({ runId, toolCallId: 'c2' });
          await final.consumeStream();
          expect(await final.finishReason).toBe('stop');
          expect(await final.text).toMatch(/^reply \d+$/);
        }
        expect(firstSide.getToolRuns()).toBe(1);

        await vi.waitFor(async () => {
          expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
          expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, firstSide.agent.getPubSub())).toBeUndefined();
          expect(otherRuntime.getActiveThreadRunId(thread, secondSide.agent.getPubSub())).toBeUndefined();
        });

        const beforeFollowUp = firstSide.prompts.length;
        const followUp = firstSide.agent.sendSignal(
          { type: 'user-message', contents: 'AFTER_ABA_APPROVAL' },
          { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
        );
        expect((await followUp.accepted).action).toBe('wake');
        await vi.waitFor(() => {
          expect(firstSide.prompts.slice(beforeFollowUp).some(p => p.includes('AFTER_ABA_APPROVAL'))).toBe(true);
        });
      } finally {
        other.restore();
      }
    },
  );

  it.each(['abortRunStream', 'abortThreadStream'] as const)(
    'forwards %s from the parking runtime to the remote runtime executing a resumed approval',
    async abortMethod => {
      const pubsub = new EventEmitterPubSub();
      const firstSide = makeAgent('approval', { pubsub });
      let toolStarted!: () => void;
      const toolRunning = new Promise<void>(resolve => {
        toolStarted = resolve;
      });
      let toolSawAbort = false;
      const slowAbortableTool = createTool({
        id: 'work',
        description: 'abortable work tool',
        inputSchema: z.object({}),
        requireApproval: true,
        execute: async (_input: any, ctx: any) => {
          toolStarted();
          await new Promise<void>(resolve => {
            const sig: AbortSignal | undefined = ctx?.abortSignal;
            if (sig?.aborted) {
              toolSawAbort = true;
              resolve();
              return;
            }
            const onAbort = () => {
              toolSawAbort = true;
              resolve();
            };
            sig?.addEventListener('abort', onAbort, { once: true });
            setTimeout(resolve, 4_000);
          });
          return { done: !toolSawAbort };
        },
      } as any);
      const secondSide = makeAgent('approval', {
        pubsub,
        storage: firstSide.storage,
        agentOverrides: { tools: { work: slowAbortableTool } },
      });
      const otherRuntime = new AgentThreadStreamRuntime();
      const other = agentInOtherProcess(secondSide.agent, otherRuntime);
      try {
        const parked = await firstSide.agent.generate('NEEDTOOL', { memory });
        expect(parked.finishReason).toBe('suspended');
        const runId = parked.runId;

        const resumedPromise = other.agent.approveToolCall({ runId, toolCallId: 'c1' }).then(async s => {
          await s.consumeStream();
          return { finishReason: await s.finishReason };
        });

        await toolRunning;
        // Wait for A to observe B's `run-registered` (setting registeredElsewhere).
        await vi.waitFor(async () => {
          expect(agentThreadStreamRuntime.isRunParked(runId, firstSide.agent.getPubSub())).toBe(false);
        });

        const stopped =
          abortMethod === 'abortRunStream'
            ? firstSide.agent.abortRunStream(runId)
            : firstSide.agent.abortThreadStream(thread);
        expect(stopped).toBe(true);

        const resumedOutcome = await resumedPromise;
        expect(toolSawAbort).toBe(true);
        expect(resumedOutcome.finishReason).not.toBe('stop');

        await vi.waitFor(async () => {
          expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
          expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, firstSide.agent.getPubSub())).toBeUndefined();
          expect(otherRuntime.getActiveThreadRunId(thread, secondSide.agent.getPubSub())).toBeUndefined();
        });
      } finally {
        other.restore();
      }
    },
  );

  it('allows retrying a generate approval after an earlier wait behind another turn was aborted', async () => {
    let releaseSecondTurn!: () => void;
    const secondTurnGate = new Promise<void>(resolve => {
      releaseSecondTurn = resolve;
    });
    let secondTurnEntered!: () => void;
    const secondTurnRunning = new Promise<void>(resolve => {
      secondTurnEntered = resolve;
    });
    let toolRuns = 0;
    const model = new MockLanguageModelV2({
      doGenerate: async ({ prompt }: any) => {
        const text = JSON.stringify(prompt);
        const hasResult = text.includes('"tool-result"');
        if (text.includes('TURN_Y') && !hasResult) {
          secondTurnEntered();
          await secondTurnGate;
          return {
            content: [{ type: 'tool-call' as const, toolCallId: 'cy', toolName: 'work', input: '{}' }],
            finishReason: 'tool-calls' as const,
            usage,
            warnings: [],
          };
        }
        if (text.includes('TURN_X') && !hasResult) {
          return {
            content: [{ type: 'tool-call' as const, toolCallId: 'cx', toolName: 'work', input: '{}' }],
            finishReason: 'tool-calls' as const,
            usage,
            warnings: [],
          };
        }
        return {
          content: [{ type: 'text' as const, text: 'resumed ok' }],
          finishReason: 'stop' as const,
          usage,
          warnings: [],
        };
      },
      doStream: async ({ prompt }: any) => {
        const text = JSON.stringify(prompt);
        const hasResult = text.includes('"tool-result"');
        if (text.includes('TURN_Y') && !hasResult) {
          secondTurnEntered();
          await secondTurnGate;
          return {
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              { type: 'tool-call', toolCallId: 'cy', toolName: 'work', input: '{}' },
              { type: 'finish', finishReason: 'tool-calls', usage },
            ]),
          };
        }
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'text-start', id: 't' },
            { type: 'text-delta', id: 't', delta: 'resumed ok' },
            { type: 'text-end', id: 't' },
            { type: 'finish', finishReason: 'stop', usage },
          ]),
        };
      },
    });
    const work = createTool({
      id: 'work',
      description: 'work',
      inputSchema: z.object({}),
      requireApproval: true,
      execute: async () => {
        toolRuns++;
        return { ok: true };
      },
    });
    const pubsub = new EventEmitterPubSub();
    const storage = new InMemoryStore();
    const mastra = new Mastra({
      agents: {
        a: new Agent({
          id: 'retry-after-abort-agent',
          name: 'retry-after-abort-agent',
          instructions: 'Work.',
          model,
          memory: new MockMemory({ storage }),
          tools: { work },
        }),
      },
      storage,
      pubsub,
      logger: false,
    });
    const agent = mastra.getAgent('a');

    // Park run X on approval.
    const runX = await agent.generate('TURN_X', { memory });
    expect(runX.finishReason).toBe('suspended');

    // Start turn Y on the same thread; it holds the thread while running, then parks on approval.
    const runYPromise = agent.stream('TURN_Y', { memory }).then(async s => {
      await s.consumeStream();
      return s;
    });
    await secondTurnRunning;

    // Attempt to approve X while Y is running, and abort the wait.
    const controller = new AbortController();
    const abortedApprove = agent.approveToolCallGenerate({
      runId: runX.runId,
      toolCallId: 'cx',
      abortSignal: controller.signal,
    });
    setTimeout(() => controller.abort(new Error('cancel wait')), 30);
    await expect(abortedApprove).rejects.toThrow('cancel wait');

    // Let Y park on its own approval.
    releaseSecondTurn();
    const runY = await runYPromise;
    expect(await runY.finishReason).toBe('suspended');

    // Retry approving X: must rotate past parked Y, clear any stale rejection error, and complete cleanly.
    const retried = await agent.approveToolCallGenerate({ runId: runX.runId, toolCallId: 'cx' });
    expect(retried.finishReason).toBe('stop');
    expect(retried.text).toBe('resumed ok');
    expect(toolRuns).toBe(1);
  });

  it('does not hang approveToolCall() on a subscribed runtime when run-suspended lags behind storage', async () => {
    const pubsub = new EventEmitterPubSub();
    const originalPublish = pubsub.publish.bind(pubsub);
    pubsub.publish = (async (topic: string, event: any) => {
      if (event?.data?.type === 'run-suspended') {
        await new Promise(resolve => setTimeout(resolve, 400));
      }
      return originalPublish(topic, event);
    }) as typeof pubsub.publish;

    const firstSide = makeAgent('approval', { pubsub });
    const secondSide = makeAgent('approval', { pubsub, storage: firstSide.storage });
    const otherRuntime = new AgentThreadStreamRuntime();
    const other = agentInOtherProcess(secondSide.agent, otherRuntime);
    let subscription: Awaited<ReturnType<typeof secondSide.agent.subscribeToThread>> | undefined;
    try {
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

      const parked = await firstSide.agent.generate('NEEDTOOL', { memory });
      expect(parked.finishReason).toBe('suspended');

      // Immediately approve via stream() on subscribed B even while run-suspended is delayed.
      const resumed = await other.agent.approveToolCall({ runId: parked.runId, toolCallId: 'c1' });
      await resumed.consumeStream();
      expect(await resumed.finishReason).toBe('stop');
      expect(await resumed.text).toMatch(/^reply \d+$/);
      expect(secondSide.getToolRuns()).toBe(1);

      await vi.waitFor(async () => {
        expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
      });
    } finally {
      subscription?.unsubscribe();
      other.restore();
    }
  });

  it('drains input queued on the parking runtime after another runtime finishes the resumed run', async () => {
    const pubsub = createCrossProcessPubSub();
    const firstSide = makeAgent('approval', { pubsub });
    const secondSide = makeAgent('approval', { pubsub, storage: firstSide.storage });
    const otherRuntime = new AgentThreadStreamRuntime();
    const other = agentInOtherProcess(secondSide.agent, otherRuntime);
    try {
      const parked = await firstSide.agent.generate('NEEDTOOL', { memory });
      expect(parked.finishReason).toBe('suspended');

      // Queue user input on A while the run is parked on A (before B resumes it).
      const queued = firstSide.agent.sendSignal(
        { type: 'user-message', contents: 'QUEUED_BEFORE_REMOTE_RESUME' },
        { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
      );
      expect((await queued.accepted).action).toBe('deliver');

      // Approve and finish on B.
      const resumed = await other.agent.approveToolCallGenerate({ runId: parked.runId, toolCallId: 'c1' });
      expect(resumed.finishReason).toBe('stop');

      // A must drain its queued input once B finishes and releases the lease.
      await vi.waitFor(
        () => {
          expect(firstSide.prompts.some(p => p.includes('QUEUED_BEFORE_REMOTE_RESUME'))).toBe(true);
        },
        { timeout: 5_000 },
      );

      await vi.waitFor(async () => {
        expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
      });
    } finally {
      other.restore();
    }
  });

  it.each(['abortRunStream', 'abortThreadStream'] as const)(
    'cancels a run parked again on B when %s is called on A and refuses late approvals on A and C',
    async abortMethod => {
      const pubsub = createCrossProcessPubSub();
      const sideA = makeAgent('approval', { pubsub, twoTools: true });
      const sideB = makeAgent('approval', { pubsub, storage: sideA.storage, twoTools: true });
      const sideC = makeAgent('approval', { pubsub, storage: sideA.storage, twoTools: true });
      const runtimeB = new AgentThreadStreamRuntime();
      const otherB = agentInOtherProcess(sideB.agent, runtimeB);
      try {
        const parked = await sideA.agent.generate('NEEDTOOL', { memory });
        expect(parked.finishReason).toBe('suspended');
        const runId = parked.runId;

        // B approves c1 and re-parks on c2.
        const step2 = await otherB.agent.approveToolCallGenerate({ runId, toolCallId: 'c1' });
        expect(step2.finishReason).toBe('suspended');
        expect(sideB.getToolRuns()).toBe(1);

        // Wait until A has observed B's registration (registeredElsewhere) and B holds the parked approval.
        await vi.waitFor(() => {
          expect(agentThreadStreamRuntime.isRunParked(runId, sideA.agent.getPubSub())).toBe(false);
          expect(runtimeB.isRunParked(runId, sideB.agent.getPubSub())).toBe(true);
        });

        const stopped =
          abortMethod === 'abortRunStream' ? sideA.agent.abortRunStream(runId) : sideA.agent.abortThreadStream(thread);
        expect(stopped).toBe(true);

        // Both runtimes must retire, lease must be freed, and storage snapshot must be deleted.
        await vi.waitFor(async () => {
          expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
          expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, sideA.agent.getPubSub())).toBeUndefined();
          expect(runtimeB.getActiveThreadRunId(thread, sideB.agent.getPubSub())).toBeUndefined();
          const workflowsStore = await sideA.storage.getStore('workflows');
          const snap = await workflowsStore?.getWorkflowRunById({
            runId,
            workflowName: 'agentic-loop',
          });
          expect(snap).toBeNull();
        });

        // Late approvals on A, B, and a third instance C must all fail without running tool c2.
        await expect(sideA.agent.approveToolCallGenerate({ runId, toolCallId: 'c2' })).rejects.toThrow();
        await expect(otherB.agent.approveToolCallGenerate({ runId, toolCallId: 'c2' })).rejects.toThrow();
        await expect(sideC.agent.approveToolCallGenerate({ runId, toolCallId: 'c2' })).rejects.toThrow();
        expect(sideA.getToolRuns()).toBe(0);
        expect(sideB.getToolRuns()).toBe(1);
        expect(sideC.getToolRuns()).toBe(0);
      } finally {
        otherB.restore();
      }
    },
  );

  it.each(['executing', 'parkedOnB'] as const)(
    'stops an in-process durable run from A via abortRunStream while B is %s',
    async stateOnB => {
      const pubsub = createCrossProcessPubSub();
      const storage = new InMemoryStore();
      let toolStarted!: () => void;
      const toolRunning = new Promise<void>(resolve => {
        toolStarted = resolve;
      });
      let releaseTool!: () => void;
      const toolGate = new Promise<void>(resolve => {
        releaseTool = resolve;
      });
      let toolRuns = 0;
      const makeDurableSide = () => {
        const mem = new MockMemory({ storage });
        mem.getInputProcessors = async () => [];
        mem.getOutputProcessors = async () => [];
        const model = new MockLanguageModelV2({
          doStream: async ({ prompt }: any) => {
            const serialized = JSON.stringify(prompt);
            const hasC1 = serialized.includes('"c1"') && serialized.includes('"tool-result"');
            const hasC2 = serialized.includes('"c2"') && serialized.includes('"tool-result"');
            const parts: any[] = !hasC1
              ? [
                  { type: 'tool-call', toolCallId: 'c1', toolName: 'work', input: '{}' },
                  { type: 'finish', finishReason: 'tool-calls', usage },
                ]
              : !hasC2
                ? [
                    { type: 'tool-call', toolCallId: 'c2', toolName: 'work', input: '{}' },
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
        const work = createTool({
          id: 'work',
          description: 'durable approval tool',
          inputSchema: z.object({}),
          requireApproval: true,
          execute: async (_input: any, ctx: any) => {
            toolRuns++;
            toolStarted();
            if (stateOnB === 'executing') {
              await new Promise<void>(resolve => {
                const sig: AbortSignal | undefined = ctx?.abortSignal;
                if (sig?.aborted) {
                  resolve();
                  return;
                }
                sig?.addEventListener('abort', () => resolve(), { once: true });
                void toolGate.then(resolve);
              });
            }
            return { ok: true };
          },
        } as any);
        const mastra = new Mastra({
          agents: {
            a: new Agent({
              id: 'durable-abort-agent',
              name: 'durable-abort-agent',
              instructions: 'Use work.',
              model,
              memory: mem,
              tools: { work },
            }),
          },
          durable: { executionEngine: 'default' as const },
          storage,
          pubsub,
          logger: false,
        });
        return { agent: mastra.getAgent('a'), mastra };
      };

      const sideA = makeDurableSide();
      const sideB = makeDurableSide();
      const runtimeB = new AgentThreadStreamRuntime();
      const otherB = agentInOtherProcess(sideB.agent, runtimeB);
      try {
        const first = await sideA.agent.stream('NEEDTOOL', { memory });
        for await (const part of first.fullStream) {
          if (part.type === 'tool-call-approval') break;
        }
        const runId = first.runId;
        await vi.waitFor(() => {
          expect(agentThreadStreamRuntime.isRunParked(runId, sideA.agent.getPubSub())).toBe(true);
        });

        const resumedStream = await otherB.agent.approveToolCall({ runId, toolCallId: 'c1' });
        const consumedB = (async () => {
          const parts: string[] = [];
          for await (const part of resumedStream.fullStream) {
            parts.push(part.type);
            if (
              stateOnB === 'parkedOnB' &&
              part.type === 'tool-call-approval' &&
              (part as any).payload?.toolCallId === 'c2'
            ) {
              break;
            }
          }
          return parts;
        })();

        if (stateOnB === 'executing') {
          await toolRunning;
          await vi.waitFor(() => {
            expect(agentThreadStreamRuntime.isRunParked(runId, sideA.agent.getPubSub())).toBe(false);
          });
        } else {
          await consumedB;
          await vi.waitFor(() => {
            expect(agentThreadStreamRuntime.isRunParked(runId, sideA.agent.getPubSub())).toBe(false);
            expect(runtimeB.isRunParked(runId, sideB.agent.getPubSub())).toBe(true);
          });
        }

        expect(sideA.agent.abortRunStream(runId)).toBe(true);
        if (stateOnB === 'executing') {
          releaseTool();
          await consumedB;
        }

        await vi.waitFor(
          async () => {
            expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
            const workflowsStore = await storage.getStore('workflows');
            const snap = await workflowsStore?.getWorkflowRunById({
              runId,
              workflowName: 'durable-agentic-loop',
            });
            expect(snap).toBeNull();
          },
          { timeout: 5_000 },
        );

        const runsBeforeLate = toolRuns;
        await expect(otherB.agent.approveToolCall({ runId, toolCallId: 'c2' })).rejects.toThrow();
        expect(toolRuns).toBe(runsBeforeLate);
      } finally {
        releaseTool();
        otherB.restore();
        await Promise.all([sideA.mastra.shutdown().catch(() => {}), sideB.mastra.shutdown().catch(() => {})]);
      }
    },
  );

  it.each(['A', 'B'] as const)(
    'answers a message sent on %s while B is taking over an approval exactly once',
    async senderSide => {
      const pubsub = createCrossProcessPubSub();
      const sideA = makeAgent('approval', { pubsub });
      const sideB = makeAgent('approval', { pubsub, storage: sideA.storage, toolDelayMs: 60 });
      const runtimeB = new AgentThreadStreamRuntime();
      const otherB = agentInOtherProcess(sideB.agent, runtimeB);

      // Hold B's `run-registered` publication briefly so we can send input during the
      // exact takeover window (after B reserved X, before A receives B's `run-registered`).
      let enteredReg!: () => void;
      const hitReg = new Promise<void>(resolve => {
        enteredReg = resolve;
      });
      let releaseReg!: () => void;
      const regGate = new Promise<void>(resolve => {
        releaseReg = resolve;
      });
      let parkedRunId: string | undefined;
      let heldOnce = false;
      const originalPublish = pubsub.publish.bind(pubsub);
      pubsub.publish = (async (topic: string, event: any) => {
        if (!heldOnce && parkedRunId && event?.data?.type === 'run-registered' && event?.data?.runId === parkedRunId) {
          heldOnce = true;
          enteredReg();
          await regGate;
        }
        return originalPublish(topic, event);
      }) as typeof pubsub.publish;

      try {
        const parked = await sideA.agent.generate('NEEDTOOL', { memory });
        expect(parked.finishReason).toBe('suspended');
        parkedRunId = parked.runId;

        const approvalPromise = otherB.agent.approveToolCallGenerate({ runId: parked.runId, toolCallId: 'c1' });
        await hitReg;

        const tag = `TAKEOVER_ONCE_${senderSide}`;
        const targetAgent = senderSide === 'A' ? sideA.agent : otherB.agent;
        const sent = targetAgent.sendSignal(
          { type: 'user-message', contents: tag },
          { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
        );
        expect((await sent.accepted).action).toBe('deliver');

        releaseReg();
        const resumed = await approvalPromise;
        expect(resumed.finishReason).toBe('stop');

        // Give A time to finish retiring and confirm no duplicate turn runs on A.
        await vi.waitFor(async () => {
          expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
          expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, sideA.agent.getPubSub())).toBeUndefined();
        });
        await new Promise(resolve => setTimeout(resolve, 150));

        const answersA = sideA.prompts.filter(p => p.includes(tag)).length;
        const answersB = sideB.prompts.filter(p => p.includes(tag)).length;
        expect(answersA + answersB).toBe(1);
      } finally {
        releaseReg();
        otherB.restore();
      }
    },
  );

  it.each(['abortRunStream', 'abortThreadStream'] as const)(
    'falls back locally and cleans up storage immediately when %s is called on A after B dies and its lease lapses',
    async abortMethod => {
      const pubsub = createCrossProcessPubSub();
      const sideA = makeAgent('approval', { pubsub, twoTools: true });
      const sideB = makeAgent('approval', { pubsub, storage: sideA.storage, twoTools: true });
      const sideC = makeAgent('approval', { pubsub, storage: sideA.storage, twoTools: true });
      const runtimeB = new AgentThreadStreamRuntime();
      const runtimeC = new AgentThreadStreamRuntime();
      const others = agentsInOtherProcesses([
        [sideB.agent, runtimeB],
        [sideC.agent, runtimeC],
      ]);
      const [agentB, agentC] = others.agents;
      const publishedAbortRequests: unknown[] = [];
      let trackAborts = false;
      const originalPublish = pubsub.publish.bind(pubsub);
      pubsub.publish = (async (topic: string, event: any) => {
        if (trackAborts && event?.data?.type === 'run-abort-requested') {
          publishedAbortRequests.push(event.data);
        }
        return originalPublish(topic, event);
      }) as typeof pubsub.publish;
      try {
        const parked = await sideA.agent.generate('NEEDTOOL', { memory });
        expect(parked.finishReason).toBe('suspended');
        const runId = parked.runId;

        const step2 = await agentB!.approveToolCallGenerate({ runId, toolCallId: 'c1' });
        expect(step2.finishReason).toBe('suspended');

        await vi.waitFor(() => {
          expect(agentThreadStreamRuntime.isRunParked(runId, sideA.agent.getPubSub())).toBe(false);
        });

        // Genuinely kill B (stop its renewal timers and subscriptions) and lapse its lease.
        const ownerB = await pubsub.getLeaseOwner(threadKey);
        expect(ownerB).toBeTruthy();
        runtimeB.resetForTests(sideB.agent.getPubSub());
        await pubsub.releaseLease(threadKey, ownerB!);
        expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
        trackAborts = true;

        const t0 = Date.now();
        const stopped =
          abortMethod === 'abortRunStream' ? sideA.agent.abortRunStream(runId) : sideA.agent.abortThreadStream(thread);
        expect(stopped).toBe(true);

        // Immediately send a new message on A without waiting — Stop must still close the
        // stored run quickly and answer the message without a lease-TTL stall.
        const before = sideA.prompts.length;
        const wake = sideA.agent.sendSignal(
          { type: 'user-message', contents: 'AFTER_DEAD_B_STOP' },
          { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
        );
        await wake.accepted;

        await vi.waitFor(
          async () => {
            expect(sideA.prompts.slice(before).some(p => p.includes('AFTER_DEAD_B_STOP'))).toBe(true);
            const workflowsStore = await sideA.storage.getStore('workflows');
            const snap = await workflowsStore?.getWorkflowRunById({
              runId,
              workflowName: 'agentic-loop',
            });
            expect(snap).toBeNull();
          },
          { timeout: 5_000 },
        );
        expect(Date.now() - t0).toBeLessThan(3_000);
        // Proves local fallback ran rather than forwarding to a live B.
        expect(publishedAbortRequests).toEqual([]);

        // Late approval on a third instance C must be refused and never run the tool.
        const runsBeforeLate = sideC.getToolRuns();
        await expect(agentC!.approveToolCallGenerate({ runId, toolCallId: 'c2' })).rejects.toThrow();
        expect(sideC.getToolRuns()).toBe(runsBeforeLate);
      } finally {
        runtimeB.resetForTests(sideB.agent.getPubSub());
        runtimeC.resetForTests(sideC.agent.getPubSub());
        others.restore();
      }
    },
  );

  it('rejects a remote busy-thread wait immediately when aborted while subscribe() is still pending and unsubscribes once it settles', async () => {
    const pubsub = createCrossProcessPubSub();
    const sideA = makeAgent('approval', { pubsub });
    const sideB = makeAgent('approval', { pubsub, storage: sideA.storage });
    const runtimeB = new AgentThreadStreamRuntime();
    const otherB = agentInOtherProcess(sideB.agent, runtimeB);

    let subStarted!: () => void;
    const subEntered = new Promise<void>(resolve => {
      subStarted = resolve;
    });
    let releaseSub!: () => void;
    const subGate = new Promise<void>(resolve => {
      releaseSub = resolve;
    });
    let holdNextSub = false;
    let unsubCount = 0;
    const origSubscribe = pubsub.subscribe.bind(pubsub);
    const origUnsubscribe = pubsub.unsubscribe.bind(pubsub);
    pubsub.subscribe = (async (topic: string, cb: any) => {
      if (holdNextSub) {
        holdNextSub = false;
        subStarted();
        await subGate;
      }
      return origSubscribe(topic, cb);
    }) as typeof pubsub.subscribe;
    pubsub.unsubscribe = (async (topic: string, cb: any) => {
      unsubCount++;
      return origUnsubscribe(topic, cb);
    }) as typeof pubsub.unsubscribe;

    let subB: Awaited<ReturnType<typeof sideB.agent.subscribeToThread>> | undefined;
    try {
      subB = await otherB.agent.subscribeToThread(thread);
      void (async () => {
        try {
          for await (const _chunk of subB!.stream) {
            void _chunk;
          }
        } catch {
          // ignore
        }
      })();

      // Park a run on A so B observes it as a remote active run.
      const parked = await sideA.agent.generate('NEEDTOOL', { memory });
      expect(parked.finishReason).toBe('suspended');
      await vi.waitFor(() => {
        expect(runtimeB.getActiveThreadRunId(thread, sideB.agent.getPubSub())).toBe(parked.runId);
      });

      // Now hold the next subscribe() on B (the remote wait subscription) and abort while it is pending.
      holdNextSub = true;
      const controller = new AbortController();
      const unsubBefore = unsubCount;
      const waitingTurn = otherB.agent.generate('WAIT_REMOTE', { memory, abortSignal: controller.signal });
      await subEntered;

      const t0 = Date.now();
      controller.abort(new Error('abort during pending subscribe'));
      await expect(waitingTurn).rejects.toThrow('abort during pending subscribe');
      expect(Date.now() - t0).toBeLessThan(200);

      // Once the held subscribe() finally resolves, the late subscription must be torn down.
      releaseSub();
      await vi.waitFor(() => {
        expect(unsubCount).toBeGreaterThan(unsubBefore);
      });
    } finally {
      releaseSub();
      subB?.unsubscribe();
      otherB.restore();
    }
  });

  it.each(['both-admit-async', 'b-admits-before-a-sees-enqueue'] as const)(
    'answers a message sent from a subscribed third instance C while B is taking over an approval exactly once (%s)',
    async raceMode => {
      const pubsub = createCrossProcessPubSub();
      const sideA = makeAgent('approval', { pubsub });
      const sideB = makeAgent('approval', { pubsub, storage: sideA.storage, toolDelayMs: 60 });
      const sideC = makeAgent('approval', { pubsub, storage: sideA.storage });
      const runtimeB = new AgentThreadStreamRuntime();
      const runtimeC = new AgentThreadStreamRuntime();
      const others = agentsInOtherProcesses([
        [sideB.agent, runtimeB],
        [sideC.agent, runtimeC],
      ]);
      const [agentB, agentC] = others.agents;

      let enteredReg!: () => void;
      const hitReg = new Promise<void>(resolve => {
        enteredReg = resolve;
      });
      let releaseReg!: () => void;
      const regGate = new Promise<void>(resolve => {
        releaseReg = resolve;
      });
      let parkedRunId: string | undefined;
      let heldOnce = false;
      let delayAdmissions = false;
      const delayedDeliveries: Array<() => void> = [];
      let aControlCallback: ((event: any, ack?: any) => any) | undefined;
      let capturingAControl = false;
      let heldAEnqueue: (() => void) | undefined;
      let releaseAEnqueue!: () => void;
      const aSawBAdmission = new Promise<void>(resolve => {
        releaseAEnqueue = resolve;
      });
      const origSubscribe = pubsub.subscribe.bind(pubsub);
      pubsub.subscribe = (async (topic: string, cb: any) => {
        if (raceMode === 'b-admits-before-a-sees-enqueue' && topic.startsWith('agent.thread-stream.')) {
          if (capturingAControl && !aControlCallback) aControlCallback = cb;
          const wrapped = (event: any, ack?: any) => {
            if (cb === aControlCallback && event?.data?.type === 'signal-enqueued' && parkedRunId && !heldAEnqueue) {
              // Defer A's signal-enqueued until B's user-message-admitted has already
              // reached A while A has no pending thread work.
              heldAEnqueue = () => cb(event, ack);
              void aSawBAdmission.then(() => heldAEnqueue?.());
              return;
            }
            const res = cb(event, ack);
            if (cb === aControlCallback && event?.data?.type === 'user-message-admitted' && heldAEnqueue) {
              releaseAEnqueue();
            }
            return res;
          };
          return origSubscribe(topic, wrapped);
        }
        return origSubscribe(topic, cb);
      }) as typeof pubsub.subscribe;

      const originalPublish = pubsub.publish.bind(pubsub);
      pubsub.publish = (async (topic: string, event: any) => {
        if (!heldOnce && parkedRunId && event?.data?.type === 'run-registered' && event?.data?.runId === parkedRunId) {
          heldOnce = true;
          enteredReg();
          await regGate;
        }
        if (raceMode === 'both-admit-async' && delayAdmissions && event?.data?.type === 'user-message-admitted') {
          // Deliver admissions asynchronously after both A and B finish admitting
          // signal-enqueued, reproducing the cross-process dual-admission race.
          await new Promise<void>(resolve => {
            delayedDeliveries.push(resolve);
            if (delayedDeliveries.length >= 2) {
              const pending = delayedDeliveries.splice(0);
              setTimeout(() => pending.forEach(fn => fn()), 10);
            }
          });
        }
        return originalPublish(topic, event);
      }) as typeof pubsub.publish;

      let subC: Awaited<ReturnType<typeof sideC.agent.subscribeToThread>> | undefined;
      try {
        subC = await agentC!.subscribeToThread(thread);
        void (async () => {
          try {
            for await (const _chunk of subC!.stream) {
              void _chunk;
            }
          } catch {
            // ignore
          }
        })();

        capturingAControl = true;
        const parked = await sideA.agent.generate('NEEDTOOL', { memory });
        capturingAControl = false;
        expect(parked.finishReason).toBe('suspended');
        parkedRunId = parked.runId;

        await vi.waitFor(() => {
          expect(runtimeC.getActiveThreadRunId(thread, sideC.agent.getPubSub())).toBe(parked.runId);
        });

        const approvalPromise = agentB!.approveToolCallGenerate({ runId: parked.runId, toolCallId: 'c1' });
        await hitReg;

        delayAdmissions = true;
        const tag = `TAKEOVER_FROM_SUBSCRIBED_C_${raceMode}`;
        const sent = agentC!.sendSignal(
          { type: 'user-message', contents: tag },
          { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
        );
        expect((await sent.accepted).action).toBe('deliver');
        if (raceMode === 'both-admit-async') {
          await new Promise(resolve => setTimeout(resolve, 30));
          delayedDeliveries.splice(0).forEach(fn => fn());
        } else {
          await aSawBAdmission;
          await new Promise(resolve => setTimeout(resolve, 20));
        }

        releaseReg();
        const resumed = await approvalPromise;
        expect(resumed.finishReason).toBe('stop');

        await vi.waitFor(async () => {
          expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
          expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, sideA.agent.getPubSub())).toBeUndefined();
        });
        await new Promise(resolve => setTimeout(resolve, 150));

        const totalAnswers =
          sideA.prompts.filter(p => p.includes(tag)).length +
          sideB.prompts.filter(p => p.includes(tag)).length +
          sideC.prompts.filter(p => p.includes(tag)).length;
        expect(totalAnswers).toBe(1);
      } finally {
        releaseAEnqueue();
        delayedDeliveries.splice(0).forEach(fn => fn());
        releaseReg();
        subC?.unsubscribe();
        runtimeB.resetForTests(sideB.agent.getPubSub());
        runtimeC.resetForTests(sideC.agent.getPubSub());
        others.restore();
      }
    },
  );

  it('drains input queued on A behind a parked run after B moves on with a new turn', async () => {
    const pubsub = createCrossProcessPubSub();
    const sideA = makeAgent('approval', { pubsub, twoTools: true });
    const sideB = makeAgent('approval', { pubsub, storage: sideA.storage, twoTools: true });
    const runtimeB = new AgentThreadStreamRuntime();
    const otherB = agentInOtherProcess(sideB.agent, runtimeB);
    try {
      const parked = await sideA.agent.generate('NEEDTOOL', { memory });
      expect(parked.finishReason).toBe('suspended');

      // Queue input on A while X is parked on A.
      const queued = sideA.agent.sendSignal(
        { type: 'user-message', contents: 'QUEUED_BEFORE_B_MOVED_ON' },
        { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
      );
      expect((await queued.accepted).action).toBe('deliver');

      // B approves c1 and re-parks X on c2, then B moves on and runs a fresh turn Y.
      const step2 = await otherB.agent.approveToolCallGenerate({ runId: parked.runId, toolCallId: 'c1' });
      expect(step2.finishReason).toBe('suspended');

      const turnY = await otherB.agent.stream('FRESH_TURN_ON_B', { memory });
      await turnY.consumeStream();
      expect(await turnY.finishReason).toBe('stop');

      // A's superseded slot must release AND drain its queued input once Y releases the lease.
      await vi.waitFor(
        () => {
          expect(sideA.prompts.some(p => p.includes('QUEUED_BEFORE_B_MOVED_ON'))).toBe(true);
        },
        { timeout: 5_000 },
      );
      await vi.waitFor(async () => {
        expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
      });
    } finally {
      otherB.restore();
    }
  });

  it('delivers input queued on A behind a parked run after localOnly abortThreadStream while B still holds the run', async () => {
    const pubsub = createCrossProcessPubSub();
    const sideA = makeAgent('approval', { pubsub, twoTools: true });
    const sideB = makeAgent('approval', { pubsub, storage: sideA.storage, twoTools: true });
    const runtimeB = new AgentThreadStreamRuntime();
    const otherB = agentInOtherProcess(sideB.agent, runtimeB);
    try {
      const parked = await sideA.agent.generate('NEEDTOOL', { memory });
      expect(parked.finishReason).toBe('suspended');

      const tag = 'QUEUED_BEFORE_LOCAL_ONLY_STOP';
      const queued = sideA.agent.sendSignal(
        { type: 'user-message', contents: tag },
        { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
      );
      expect((await queued.accepted).action).toBe('deliver');

      // B approves c1 and re-parks X on c2.
      const step2 = await otherB.agent.approveToolCallGenerate({ runId: parked.runId, toolCallId: 'c1' });
      expect(step2.finishReason).toBe('suspended');

      // localOnly stop on A releases A's superseded slot and forwards queued work to B's parked run.
      expect(sideA.agent.abortThreadStream({ ...thread, localOnly: true })).toBe(true);
      await vi.waitFor(() => {
        expect(agentThreadStreamRuntime.getActiveThreadRunId(thread, sideA.agent.getPubSub())).toBeUndefined();
      });

      // When B completes X, the forwarded input must be answered once.
      const step3 = await otherB.agent.approveToolCallGenerate({ runId: parked.runId, toolCallId: 'c2' });
      expect(step3.finishReason).toBe('stop');

      await vi.waitFor(
        () => {
          const total =
            sideA.prompts.filter(p => p.includes(tag)).length + sideB.prompts.filter(p => p.includes(tag)).length;
          expect(total).toBe(1);
        },
        { timeout: 5_000 },
      );
      await vi.waitFor(async () => {
        expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
      });
    } finally {
      otherB.restore();
    }
  });

  it.each(['a-id-first', 'b-id-first'] as const)(
    'keeps a subscribed C message admitted live by B when X re-parks on B before A admission arrives (%s)',
    async idOrder => {
      const pubsub = createCrossProcessPubSub();
      const sideA = makeAgent('approval', { pubsub, twoApprovalsInOneStep: true });
      const sideB = makeAgent('approval', {
        pubsub,
        storage: sideA.storage,
        twoApprovalsInOneStep: true,
        toolDelayMs: 60,
      });
      const sideC = makeAgent('approval', { pubsub, storage: sideA.storage, twoApprovalsInOneStep: true });
      // Creating one fresh runtime and pairing it with the default singleton exercises both sourceId orders.
      const extraRuntime = new AgentThreadStreamRuntime();
      const runtimeC = new AgentThreadStreamRuntime();
      const others =
        idOrder === 'a-id-first'
          ? agentsInOtherProcesses([
              [sideB.agent, extraRuntime],
              [sideC.agent, runtimeC],
            ])
          : agentsInOtherProcesses([
              [sideA.agent, extraRuntime],
              [sideC.agent, runtimeC],
            ]);
      const agentA = idOrder === 'a-id-first' ? sideA.agent : others.agents[0]!;
      const agentB = idOrder === 'a-id-first' ? others.agents[0]! : sideB.agent;
      const agentC = others.agents[1]!;
      const runtimeA = idOrder === 'a-id-first' ? agentThreadStreamRuntime : extraRuntime;
      const runtimeB = idOrder === 'a-id-first' ? extraRuntime : agentThreadStreamRuntime;

      let enteredReg!: () => void;
      const hitReg = new Promise<void>(resolve => {
        enteredReg = resolve;
      });
      let releaseReg!: () => void;
      const regGate = new Promise<void>(resolve => {
        releaseReg = resolve;
      });
      let releaseParkedAdmission!: () => void;
      const parkedAdmissionGate = new Promise<void>(resolve => {
        releaseParkedAdmission = resolve;
      });
      let parkedRunId: string | undefined;
      let heldReg = false;
      let sawParkedAdmission = false;
      const originalPublish = pubsub.publish.bind(pubsub);
      pubsub.publish = (async (topic: string, event: any) => {
        if (!heldReg && parkedRunId && event?.data?.type === 'run-registered' && event?.data?.runId === parkedRunId) {
          heldReg = true;
          enteredReg();
          await regGate;
        }
        if (event?.data?.type === 'user-message-admitted' && event?.data?.fromParked === true) {
          sawParkedAdmission = true;
          await parkedAdmissionGate;
        }
        return originalPublish(topic, event);
      }) as typeof pubsub.publish;

      let subC: Awaited<ReturnType<typeof sideC.agent.subscribeToThread>> | undefined;
      try {
        subC = await agentC.subscribeToThread(thread);
        void (async () => {
          try {
            for await (const _chunk of subC!.stream) {
              void _chunk;
            }
          } catch {
            // ignore
          }
        })();

        const parked = await agentA.generate('NEEDTOOL', { memory });
        expect(parked.finishReason).toBe('suspended');
        parkedRunId = parked.runId;

        await vi.waitFor(() => {
          expect(runtimeC.getActiveThreadRunId(thread, sideC.agent.getPubSub())).toBe(parked.runId);
        });

        const step2Promise = agentB.approveToolCallGenerate({ runId: parked.runId, toolCallId: 'c1' });
        await hitReg;

        const tag = `REPARKED_B_DELAYED_A_ADMISSION_${idOrder}`;
        const sent = agentC.sendSignal(
          { type: 'user-message', contents: tag },
          { ...thread, ifActive: { behavior: 'deliver' }, ifIdle: { behavior: 'wake' } },
        );
        expect((await sent.accepted).action).toBe('deliver');
        await vi.waitFor(() => {
          expect(sawParkedAdmission).toBe(true);
        });

        // Let B finish c1 and re-park on c2 BEFORE A's fromParked admission reaches B.
        releaseReg();
        const step2 = await step2Promise;
        expect(step2.finishReason).toBe('suspended');
        await vi.waitFor(() => {
          expect(runtimeB.isRunParked(parked.runId, sideB.agent.getPubSub())).toBe(true);
        });

        // Now deliver A's delayed fromParked admission while B is suspended on c2.
        releaseParkedAdmission();
        await new Promise(resolve => setTimeout(resolve, 30));

        // Finish X on B; the message B admitted live must still be answered strictly once.
        const step3 = await agentB.approveToolCallGenerate({ runId: parked.runId, toolCallId: 'c2' });
        expect(step3.finishReason).toBe('stop');

        await vi.waitFor(
          async () => {
            expect(await pubsub.getLeaseOwner(threadKey)).toBeUndefined();
            expect(runtimeA.getActiveThreadRunId(thread, sideA.agent.getPubSub())).toBeUndefined();
            const totalAnswers =
              sideA.prompts.filter(p => p.includes(tag)).length +
              sideB.prompts.filter(p => p.includes(tag)).length +
              sideC.prompts.filter(p => p.includes(tag)).length;
            expect(totalAnswers).toBe(1);
          },
          { timeout: 5_000 },
        );
        await new Promise(resolve => setTimeout(resolve, 150));
        const finalAnswers =
          sideA.prompts.filter(p => p.includes(tag)).length +
          sideB.prompts.filter(p => p.includes(tag)).length +
          sideC.prompts.filter(p => p.includes(tag)).length;
        expect(finalAnswers).toBe(1);
      } finally {
        releaseParkedAdmission();
        releaseReg();
        subC?.unsubscribe();
        extraRuntime.resetForTests(sideA.agent.getPubSub());
        extraRuntime.resetForTests(sideB.agent.getPubSub());
        runtimeC.resetForTests(sideC.agent.getPubSub());
        others.restore();
      }
    },
  );

  it.each([
    { first: 'generate' as const, second: 'generate' as const },
    { first: 'generate' as const, second: 'stream' as const },
    { first: 'stream' as const, second: 'generate' as const },
    { first: 'stream' as const, second: 'stream' as const },
  ])(
    'wakes a waiting $second turn when the running $first turn parks on approval',
    async ({ first, second }) => {
      let firstEntered!: () => void;
      const firstModelStarted = new Promise<void>(resolve => {
        firstEntered = resolve;
      });
      let releaseFirstModel!: () => void;
      const firstModelGate = new Promise<void>(resolve => {
        releaseFirstModel = resolve;
      });
      const { agent } = makeAgent('approval', {
        firstModelGate,
        onFirstModelEntered: firstEntered,
      });

      const originalWait = agentThreadStreamRuntime.waitForThreadRunReservation.bind(agentThreadStreamRuntime);
      let waiterRegistered!: () => void;
      const secondWaiting = new Promise<void>(resolve => {
        waiterRegistered = resolve;
      });
      const waitSpy = vi
        .spyOn(agentThreadStreamRuntime, 'waitForThreadRunReservation')
        .mockImplementation((...args) => {
          const pending = originalWait(...args);
          // Let waitForThreadRunReservation advance past control.ready into #waitForReservationRelease.
          setTimeout(waiterRegistered, 15);
          return pending;
        });

      try {
        const firstPromise =
          first === 'generate'
            ? agent.generate('NEEDTOOL', { memory })
            : agent.stream('NEEDTOOL', { memory }).then(async out => {
                await out.consumeStream();
                return { finishReason: await out.finishReason };
              });

        await firstModelStarted;

        const secondPromise =
          second === 'generate'
            ? agent.generate('SECOND_TURN_WHILE_FIRST_PARKS', { memory })
            : agent.stream('SECOND_TURN_WHILE_FIRST_PARKS', { memory }).then(async out => {
                await out.consumeStream();
                return { finishReason: await out.finishReason };
              });

        // Establish the reservation waiter before permitting the first turn to park.
        await secondWaiting;
        releaseFirstModel();

        const [firstResult, secondResult] = await Promise.all([firstPromise, secondPromise]);
        expect(firstResult.finishReason).toBe('suspended');
        expect(secondResult.finishReason).toBe('stop');
      } finally {
        releaseFirstModel();
        waitSpy.mockRestore();
      }
    },
    10_000,
  );
});
