import { Agent } from '@mastra/core/agent';
import { AgentController, SessionStartupCancelledError } from '@mastra/core/agent-controller';
import type { AgentControllerEvent } from '@mastra/core/agent-controller';
import { Mastra } from '@mastra/core/mastra';
import { MastraLanguageModelV2Mock } from '@mastra/core/test-utils/llm-mock';
import { createTool } from '@mastra/core/tools';
import { Workspace } from '@mastra/core/workspace';
import { LibSQLStore } from '@mastra/libsql';
import { describe, it, expect, vi } from 'vitest';
import z from 'zod';

import { renderJsonResult } from './format.js';
import { runMC } from './run-mc.js';
import type { ResolutionPolicy } from './types.js';

// These tests exercise prompt runs, which do not construct a goal manager.
vi.mock('../goal-manager.js', () => ({ GoalManager: vi.fn() }));

vi.setConfig({ testTimeout: 30_000 });

function textStream(text: string, finishReason: 'stop' | 'tool-calls' = 'stop') {
  return new ReadableStream({
    start(controller) {
      controller.enqueue({ type: 'stream-start', warnings: [] });
      controller.enqueue({ type: 'response-metadata', id: 'id-1', modelId: 'mock', timestamp: new Date(0) });
      controller.enqueue({ type: 'text-start', id: 'text-1' });
      controller.enqueue({ type: 'text-delta', id: 'text-1', delta: text });
      controller.enqueue({ type: 'text-end', id: 'text-1' });
      controller.enqueue({
        type: 'finish',
        finishReason,
        usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
      });
      controller.close();
    },
  });
}

function toolCallStream() {
  return new ReadableStream({
    start(controller) {
      controller.enqueue({ type: 'stream-start', warnings: [] });
      controller.enqueue({ type: 'response-metadata', id: 'id-0', modelId: 'mock', timestamp: new Date(0) });
      controller.enqueue({
        type: 'tool-call',
        toolCallId: 'call-1',
        toolName: 'readFile',
        input: '{"path":"test.txt"}',
        providerExecuted: false,
      });
      controller.enqueue({
        type: 'finish',
        finishReason: 'tool-calls',
        usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
      });
      controller.close();
    },
  });
}

interface HarnessOptions {
  doStream: () => Promise<{ stream: ReadableStream }>;
  withReadFileTool?: boolean;
  readFileNeedsApproval?: boolean;
}

async function makeHarness(opts: HarnessOptions) {
  const storage = new LibSQLStore({ id: 'test-store', url: ':memory:' });

  const tools: Record<string, ReturnType<typeof createTool>> = {};
  if (opts.withReadFileTool) {
    tools.readFile = createTool({
      id: 'readFile',
      description: 'Read a file',
      inputSchema: z.object({ path: z.string() }),
      ...(opts.readFileNeedsApproval ? { requireApproval: true } : {}),
      execute: async () => ({ content: 'file contents' }),
    });
  }

  const agent = new Agent({
    id: 'test-agent',
    name: 'Test Agent',
    instructions: 'You answer questions.',
    model: new MastraLanguageModelV2Mock({ doStream: opts.doStream }) as any,
    tools,
  });

  const mastra = new Mastra({ agents: { 'test-agent': agent }, logger: false, storage });
  const registeredAgent = mastra.getAgent('test-agent');

  const controller = new AgentController({
    id: 'test-controller',
    storage,
    workspace: new Workspace({ name: 'test-workspace', skills: ['/tmp/test-skills'] }),
    modes: [
      {
        id: 'default',
        name: 'Default',
        description: 'default',
        defaultModelId: 'test',
        metadata: { default: true },
        instructions: 'You answer questions.',
      },
      {
        id: 'build',
        name: 'Build',
        description: 'build',
        defaultModelId: 'test',
        instructions: 'You answer questions.',
      },
    ],
    initialState: { yolo: false },
  });
  (controller as any).getAgentForMode = () => registeredAgent;

  await controller.init();
  const session = await controller.createSession({ id: `s-${Math.random()}`, ownerId: 'test-owner' });
  await session.thread.create();

  return { controller, session };
}

type GoalEvaluationEvent = Extract<AgentControllerEvent, { type: 'goal_evaluation' }>;

function goalEvaluationEvent(overrides: Partial<GoalEvaluationEvent['payload']> = {}): GoalEvaluationEvent {
  return {
    type: 'goal_evaluation',
    payload: {
      objective: 'finish the task',
      iteration: 1,
      maxRuns: 5,
      passed: true,
      status: 'done',
      results: [],
      reason: 'goal complete',
      duration: 0,
      timedOut: false,
      maxRunsReached: false,
      suppressFeedback: false,
      ...overrides,
    },
  };
}

interface FakeGoalHarnessOptions {
  signal?: AbortSignal;
  timeoutMs?: number;
  maxTurns?: number;
  abortEvent?: AgentControllerEvent;
  policy?: ResolutionPolicy;
  model?: string;
  availableModels?: Promise<Array<{ id: string; hasApiKey: boolean; apiKeyEnvVar?: string }>>;
  modelSwitch?: Promise<void>;
  thinkingLevel?: 'high';
  thread?: { id?: string; continueLatest?: boolean };
  threadList?: Promise<Array<{ id: string; updatedAt: Date }>>;
  pack?: { id: string; resolve: () => any; onApplied?: () => void };
  /** Settles the first thread.setSetting call (the pack activation). */
  firstSetSetting?: Promise<void>;
  /** Run a plain prompt instead of a goal. */
  promptOnly?: boolean;
}

function makeFakeGoalHarness(options: FakeGoalHarnessOptions = {}) {
  let listener: ((event: AgentControllerEvent) => void) | undefined;
  let resolveStarted!: () => void;
  const started = new Promise<void>(resolve => {
    resolveStarted = resolve;
  });
  const objectiveRecord = {
    id: 'goal-1',
    objective: 'finish the task',
    status: 'active' as const,
    runsUsed: 0,
    maxRuns: 5,
    judgeModelId: 'mock-judge',
    startedAt: Date.now(),
    updatedAt: Date.now(),
  };
  const fakeAgent = {
    getObjective: vi.fn().mockResolvedValue(objectiveRecord),
  };
  const unsubscribe = vi.fn();
  // Core tracks parked tools in displayState and starts a fresh run when one
  // is answered; runMC reads the former and waits for the latter's agent_start.
  const pendingSuspensions = new Map<string, Extract<AgentControllerEvent, { type: 'tool_suspended' }>>();
  const resumedRunStarts: Array<() => void> = [];
  const emit = (event: AgentControllerEvent) => {
    if (event.type === 'tool_suspended') pendingSuspensions.set(event.toolCallId, event);
    listener?.(event);
    if (event.type === 'agent_start') resumedRunStarts.splice(0).forEach(resolve => resolve());
  };
  const controller = {
    getCurrentAgent: vi.fn(() => fakeAgent),
    setResourceId: vi.fn(),
    listAvailableModels: vi.fn(
      () => options.availableModels ?? Promise.resolve([{ id: options.model ?? 'mock-model', hasApiKey: true }]),
    ),
  };
  const session = {
    subscribe: vi.fn((handler: (event: AgentControllerEvent) => void) => {
      listener = handler;
      return unsubscribe;
    }),
    sendSignal: vi.fn(() => {
      resolveStarted();
      return { accepted: Promise.resolve() };
    }),
    sendMessage: vi.fn(),
    abort: vi.fn(() => {
      if (options.abortEvent) listener?.(options.abortEvent);
    }),
    respondToToolApproval: vi.fn(),
    respondToToolSuspension: vi.fn(({ toolCallId }: { toolCallId: string }) => {
      if (!pendingSuspensions.delete(toolCallId)) return Promise.resolve();
      return new Promise<void>(resolve => resumedRunStarts.push(resolve));
    }),
    displayState: {
      get: vi.fn(() => ({ pendingSuspensions })),
    },
    identity: {
      getResourceId: vi.fn(() => 'resource-1'),
    },
    model: {
      switch: vi.fn(() => options.modelSwitch ?? Promise.resolve()),
    },
    state: {
      set: vi.fn().mockResolvedValue(undefined),
    },
    thread: {
      getId: vi.fn(() => 'thread-1'),
      getById: vi.fn().mockResolvedValue({ id: 'thread-1' }),
      create: vi.fn(),
      list: vi.fn(() => options.threadList ?? Promise.resolve([])),
      switch: vi.fn().mockResolvedValue(undefined),
      setSetting: vi.fn(() =>
        options.firstSetSetting && session.thread.setSetting.mock.calls.length === 1
          ? options.firstSetSetting
          : Promise.resolve(),
      ),
    },
    mode: {
      get: vi.fn(() => 'build'),
    },
    subagents: {
      model: { set: vi.fn().mockResolvedValue(undefined) },
    },
  };
  const goalManager = {
    setGoal: vi.fn().mockResolvedValue(objectiveRecord),
    saveToThread: vi.fn().mockResolvedValue(undefined),
  };
  const run = runMC({
    controller: controller as any,
    session: session as any,
    ...(options.promptOnly
      ? { prompt: 'What is 2+2?' }
      : {
          goal: {
            objective: objectiveRecord.objective,
            judgeModelId: objectiveRecord.judgeModelId,
            maxRuns: objectiveRecord.maxRuns,
            goalManager: goalManager as any,
          },
        }),
    ...(options.signal ? { signal: options.signal } : {}),
    ...(options.timeoutMs !== undefined ? { timeoutMs: options.timeoutMs } : {}),
    ...(options.maxTurns !== undefined ? { maxTurns: options.maxTurns } : {}),
    ...(options.policy ? { policy: options.policy } : {}),
    ...(options.model ? { model: options.model } : {}),
    ...(options.thinkingLevel ? { thinkingLevel: options.thinkingLevel } : {}),
    ...(options.thread ? { thread: options.thread } : {}),
    ...(options.pack ? { pack: options.pack } : {}),
  });

  return {
    run,
    started,
    controller,
    fakeAgent,
    session,
    unsubscribe,
    emit,
  };
}

async function expectResultPending(result: Promise<unknown>) {
  let settled = false;
  void result.then(() => {
    settled = true;
  });
  await Promise.resolve();
  expect(settled).toBe(false);
}

describe('runMC', () => {
  it('keeps independent harnesses from seeing each other’s threads', async () => {
    const first = await makeHarness({ doStream: async () => ({ stream: textStream('First answer.') }) });
    const second = await makeHarness({ doStream: async () => ({ stream: textStream('Second answer.') }) });

    const firstThreads = await first.session.thread.list({ allResources: true });
    const secondThreads = await second.session.thread.list({ allResources: true });

    expect(firstThreads.map(thread => thread.id)).toContain(first.session.thread.getId());
    expect(firstThreads.map(thread => thread.id)).not.toContain(second.session.thread.getId());
    expect(secondThreads.map(thread => thread.id)).toContain(second.session.thread.getId());
    expect(secondThreads.map(thread => thread.id)).not.toContain(first.session.thread.getId());
  });

  it('resolves the final result when awaited without iterating', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('The answer is 4.') }),
    });

    const run = runMC({ controller, session, prompt: 'What is 2+2?' });
    const result = await run.result;

    expect(result.status).toBe('completed');
    expect(result.exitCode).toBe(0);
    expect(result.text).toBe('The answer is 4.');
    expect(result.usage).toEqual({ inputTokens: 10, outputTokens: 20, totalTokens: 30 });
    expect(result.threadId).toBeTruthy();
  });

  it('reports cumulative usage across tool and answer steps without including earlier runs', async () => {
    let calls = 0;
    const { controller, session } = await makeHarness({
      withReadFileTool: true,
      doStream: async () => ({ stream: calls++ === 0 ? toolCallStream() : textStream('Done.') }),
    });

    const result = await runMC({ controller, session, prompt: 'Read the file and summarize it.' }).result;
    expect(result.status).toBe('completed');
    expect(result.toolResults).toHaveLength(1);
    expect(result.usage).toEqual({ inputTokens: 20, outputTokens: 40, totalTokens: 60 });

    const nextResult = await runMC({
      controller,
      session,
      prompt: 'Anything else?',
      thread: { id: result.threadId },
    }).result;
    expect(nextResult.status).toBe('completed');
    expect(nextResult.usage).toEqual({ inputTokens: 10, outputTokens: 20, totalTokens: 30 });
  });

  it('creates a fresh thread when no thread option is provided', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('Fresh answer.') }),
    });
    const initialThreadId = session.thread.getId();

    const result = await runMC({ controller, session, prompt: 'Start fresh' }).result;

    expect(initialThreadId).toBeTruthy();
    expect(result.threadId).toBeTruthy();
    expect(result.threadId).not.toBe(initialThreadId);
  });

  it('applies the current mode default before sending a fresh prompt when mode is omitted', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('Pack-selected answer.') }),
    });
    const [packModel] = await controller.listAvailableModels();
    expect(packModel).toBeDefined();
    vi.spyOn(controller, 'listAvailableModels').mockResolvedValue([{ ...packModel!, hasApiKey: true }]);
    session.model.set({ modelId: 'openai/gpt-5.5' });
    const originalSendMessage = session.sendMessage.bind(session);
    let modelIdAtSend: string | undefined;
    vi.spyOn(session, 'sendMessage').mockImplementation(async input => {
      modelIdAtSend = session.model.get();
      return originalSendMessage(input);
    });

    const result = await runMC({
      controller,
      session,
      prompt: 'Use the selected pack',
      modeDefaults: { default: packModel!.id },
    }).result;

    expect(result.status).toBe('completed');
    expect(modelIdAtSend).toBe(packModel!.id);
  });

  it('preserves a restored thread model when mode is omitted', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('Restored answer.') }),
    });
    const restoredThreadId = session.thread.getId()!;
    await session.model.switch('anthropic/restored-model');
    await session.thread.create();

    const [packModel] = await controller.listAvailableModels();
    expect(packModel).toBeDefined();
    vi.spyOn(controller, 'listAvailableModels').mockResolvedValue([{ ...packModel!, hasApiKey: true }]);
    const originalSendMessage = session.sendMessage.bind(session);
    let modelIdAtSend: string | undefined;
    vi.spyOn(session, 'sendMessage').mockImplementation(async input => {
      modelIdAtSend = session.model.get();
      return originalSendMessage(input);
    });

    const result = await runMC({
      controller,
      session,
      prompt: 'Continue with the restored model',
      thread: { id: restoredThreadId },
      modeDefaults: { default: 'does-not-exist/default' },
    }).result;

    expect(result.status).toBe('completed');
    expect(modelIdAtSend).toBe('anthropic/restored-model');
  });

  it('applies an explicit model after restoring a thread', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('Explicit answer.') }),
    });
    const restoredThreadId = session.thread.getId()!;
    await session.model.switch('anthropic/restored-model');
    await session.thread.create();

    const [explicitModel] = await controller.listAvailableModels();
    expect(explicitModel).toBeDefined();
    vi.spyOn(controller, 'listAvailableModels').mockResolvedValue([{ ...explicitModel!, hasApiKey: true }]);
    const originalSendMessage = session.sendMessage.bind(session);
    let modelIdAtSend: string | undefined;
    vi.spyOn(session, 'sendMessage').mockImplementation(async input => {
      modelIdAtSend = session.model.get();
      return originalSendMessage(input);
    });

    const result = await runMC({
      controller,
      session,
      prompt: 'Override the restored model',
      thread: { id: restoredThreadId },
      model: explicitModel!.id,
    }).result;

    expect(result.status).toBe('completed');
    expect(modelIdAtSend).toBe(explicitModel!.id);
  });

  it('validates a Codex fast selection against its canonical catalog row', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('Fast answer.') }),
    });
    vi.spyOn(controller, 'listAvailableModels').mockResolvedValue([
      { id: 'openai/gpt-6.2-sol', provider: 'openai', modelName: 'gpt-6.2-sol', hasApiKey: true },
    ]);

    const result = await runMC({ controller, session, prompt: 'Hello', model: 'openai/gpt-6.2-sol:fast' }).result;

    expect(result.status).toBe('completed');
    expect(session.model.get()).toBe('openai/gpt-6.2-sol:fast');
  });

  it('applies an explicit mode and its model after restoring a thread', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('Alternate answer.') }),
    });
    const restoredThreadId = session.thread.getId()!;
    await session.model.switch('anthropic/restored-model');
    await session.thread.create();

    const [alternateModel] = await controller.listAvailableModels();
    expect(alternateModel).toBeDefined();
    vi.spyOn(controller, 'listAvailableModels').mockResolvedValue([{ ...alternateModel!, hasApiKey: true }]);
    const originalSendMessage = session.sendMessage.bind(session);
    let modeIdAtSend: string | undefined;
    let modelIdAtSend: string | undefined;
    vi.spyOn(session, 'sendMessage').mockImplementation(async input => {
      modeIdAtSend = session.mode.get();
      modelIdAtSend = session.model.get();
      return originalSendMessage(input);
    });

    const result = await runMC({
      controller,
      session,
      prompt: 'Switch the restored thread mode',
      thread: { id: restoredThreadId },
      mode: 'build',
      modeDefaults: { build: alternateModel!.id },
    }).result;

    expect(result.status).toBe('completed');
    expect(modeIdAtSend).toBe('build');
    expect(modelIdAtSend).toBe(alternateModel!.id);
  });

  it('applies a pack to the session: mode model, thread metadata, subagent models, and route', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('Packed answer.') }),
    });
    const [packModel] = await controller.listAvailableModels();
    expect(packModel).toBeDefined();
    vi.spyOn(controller, 'listAvailableModels').mockResolvedValue([{ ...packModel!, hasApiKey: true }]);
    let modelIdAtSend: string | undefined;
    const originalSendMessage = session.sendMessage.bind(session);
    vi.spyOn(session, 'sendMessage').mockImplementation(async input => {
      modelIdAtSend = session.model.get();
      return originalSendMessage(input);
    });

    const selection = {
      modelId: packModel!.id,
      subagentModels: {
        explore: 'test/explore-model',
        plan: 'test/plan-model',
        execute: 'test/execute-model',
      },
      modelRoute: {
        entries: [{ id: 'custom:Test', label: 'Test', modelId: packModel!.id, memoryModelId: 'test/memory-model' }],
      },
    };
    const onApplied = vi.fn();

    const result = await runMC({
      controller,
      session,
      prompt: 'Use the pack',
      pack: {
        id: 'custom:Test',
        resolve: () => selection,
        onApplied,
      },
    }).result;

    expect(result.status).toBe('completed');
    expect(modelIdAtSend).toBe(packModel!.id);
    expect(onApplied).toHaveBeenCalledTimes(1);
    const threads = await session.thread.list();
    const thread = threads.find(t => t.id === result.threadId);
    expect((thread?.metadata as Record<string, unknown> | undefined)?.activeModelPackId).toBe('custom:Test');
    expect(session.subagents.model.get({ agentType: 'explore' })).toBe('test/explore-model');
    expect(session.subagents.model.get({ agentType: 'plan' })).toBe('test/plan-model');
    expect(session.subagents.model.get({ agentType: 'execute' })).toBe('test/execute-model');
    const state = session.state.get() as Record<string, unknown>;
    expect(state.modelRoute).toEqual({
      entries: [{ id: 'custom:Test', label: 'Test', modelId: packModel!.id, memoryModelId: 'test/memory-model' }],
    });
  });

  it('lets an explicit model override the pack model while the pack still applies', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('Overridden answer.') }),
    });
    const [packModel] = await controller.listAvailableModels();
    expect(packModel).toBeDefined();
    const explicitModel = { ...packModel!, id: 'test/explicit-model', hasApiKey: true };
    vi.spyOn(controller, 'listAvailableModels').mockResolvedValue([{ ...packModel!, hasApiKey: true }, explicitModel]);
    let modelIdAtSend: string | undefined;
    const originalSendMessage = session.sendMessage.bind(session);
    vi.spyOn(session, 'sendMessage').mockImplementation(async input => {
      modelIdAtSend = session.model.get();
      return originalSendMessage(input);
    });

    const result = await runMC({
      controller,
      session,
      prompt: 'Override the pack model',
      model: explicitModel.id,
      pack: {
        id: 'custom:Test',
        resolve: () => ({ modelId: packModel!.id, subagentModels: {}, modelRoute: { entries: [] } }),
      },
    }).result;

    expect(result.status).toBe('completed');
    expect(modelIdAtSend).toBe(explicitModel.id);
    const threads = await session.thread.list();
    const thread = threads.find(t => t.id === result.threadId);
    expect((thread?.metadata as Record<string, unknown> | undefined)?.activeModelPackId).toBe('custom:Test');
  });

  it('lets a pack override a restored thread model', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('Pack overrides restore.') }),
    });
    const restoredThreadId = session.thread.getId()!;
    await session.model.switch('anthropic/restored-model');
    await session.thread.create();

    const [packModel] = await controller.listAvailableModels();
    expect(packModel).toBeDefined();
    vi.spyOn(controller, 'listAvailableModels').mockResolvedValue([{ ...packModel!, hasApiKey: true }]);
    let modelIdAtSend: string | undefined;
    const originalSendMessage = session.sendMessage.bind(session);
    vi.spyOn(session, 'sendMessage').mockImplementation(async input => {
      modelIdAtSend = session.model.get();
      return originalSendMessage(input);
    });

    const result = await runMC({
      controller,
      session,
      prompt: 'Use the pack on the restored thread',
      thread: { id: restoredThreadId },
      pack: {
        id: 'custom:Test',
        resolve: () => ({ modelId: packModel!.id, subagentModels: {}, modelRoute: { entries: [] } }),
      },
    }).result;

    expect(result.status).toBe('completed');
    expect(result.threadId).toBe(restoredThreadId);
    expect(modelIdAtSend).toBe(packModel!.id);
    const threads = await session.thread.list();
    const thread = threads.find(t => t.id === restoredThreadId);
    expect((thread?.metadata as Record<string, unknown> | undefined)?.activeModelPackId).toBe('custom:Test');
  });

  it('resolves the pack against the mode a resumed thread restores', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('Resumed mode answer.') }),
    });
    const restoredThreadId = session.thread.getId()!;
    // Pin the thread to a non-startup mode, then move on so the resume
    // restores that mode during the run. Modes persist across thread.create,
    // so switch the fresh thread back explicitly.
    await session.mode.switch({ modeId: 'build' });
    await session.thread.create();
    await session.mode.switch({ modeId: 'default' });
    expect(session.mode.get()).toBe('default');

    const [packModel] = await controller.listAvailableModels();
    expect(packModel).toBeDefined();
    vi.spyOn(controller, 'listAvailableModels').mockResolvedValue([{ ...packModel!, hasApiKey: true }]);
    let modeSeenByResolve: string | undefined;

    const result = await runMC({
      controller,
      session,
      prompt: 'Pack on a resumed build thread',
      thread: { id: restoredThreadId },
      pack: {
        id: 'custom:Test',
        resolve: modeId => {
          modeSeenByResolve = modeId;
          return { modelId: packModel!.id, subagentModels: {}, modelRoute: { entries: [] } };
        },
      },
    }).result;

    expect(result.status).toBe('completed');
    expect(modeSeenByResolve).toBe('build');
  });

  it('fails without sending when the pack has no model for the selected mode', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('Should never be sent.') }),
    });
    const sendMessage = vi.spyOn(session, 'sendMessage');
    const onApplied = vi.fn();

    const result = await runMC({
      controller,
      session,
      prompt: 'Pack missing this mode',
      pack: {
        id: 'custom:Test',
        resolve: () => undefined,
        onApplied,
      },
    }).result;

    expect(result.status).toBe('error');
    expect(result.error?.message).toContain('custom:Test');
    expect(sendMessage).not.toHaveBeenCalled();
    expect(onApplied).not.toHaveBeenCalled();
  });

  it('yields controller events while iterating, then resolves', async () => {
    const { controller, session } = await makeHarness({ doStream: async () => ({ stream: textStream('Hi there') }) });

    const run = runMC({ controller, session, prompt: 'Greet me' });
    const types: string[] = [];
    for await (const event of run) {
      types.push(event.type);
    }
    const result = await run.result;

    expect(types).toContain('agent_start');
    expect(types).toContain('agent_end');
    expect(result.status).toBe('completed');
    expect(result.text).toBe('Hi there');
  });

  it('applies a tool approval policy and records tool calls', async () => {
    let call = 0;
    const { controller, session } = await makeHarness({
      withReadFileTool: true,
      readFileNeedsApproval: true,
      doStream: async () => {
        call++;
        return { stream: call === 1 ? toolCallStream() : textStream('Done reading') };
      },
    });

    const approvals: string[] = [];
    const policy: ResolutionPolicy = {
      onToolApproval: event => {
        approvals.push(event.toolName);
        return 'approve';
      },
      onSuspension: () => ({ resumeData: 'Yes' }),
    };

    const run = runMC({ controller, session, prompt: 'Read test.txt', policy });
    const result = await run.result;

    expect(result.status).toBe('completed');
    expect(approvals).toContain('readFile');
    expect(result.toolCalls.map(c => c.name)).toContain('readFile');
  });

  it('reports a cancelled startup as aborted without a startup error', async () => {
    const { controller, session } = await makeHarness({ doStream: async () => ({ stream: textStream('unused') }) });
    vi.spyOn(session, 'sendMessage').mockRejectedValueOnce(new SessionStartupCancelledError());

    const result = await runMC({ controller, session, prompt: 'Cancelled startup' }).result;

    expect(result.status).toBe('aborted');
    expect(result.exitCode).toBe(1);
    expect(result.error).toBeUndefined();
  });

  it.each([
    new DOMException('The operation was aborted.', 'AbortError'),
    Object.assign(new Error('MCP transport aborted during handshake'), { name: 'AbortError' }),
  ])('reports an unrelated startup AbortError as a failure: $message', async error => {
    const { controller, session } = await makeHarness({ doStream: async () => ({ stream: textStream('unused') }) });
    vi.spyOn(session, 'sendMessage').mockRejectedValueOnce(error);
    const result = await runMC({ controller, session, prompt: 'Transport failed' }).result;
    expect(result.status).toBe('error');
    expect(result.error?.message).toContain(error.message);
  });

  it('returns status "aborted" with exit code 1 when aborted', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => {
        await new Promise(r => setTimeout(r, 500));
        return { stream: textStream('too late') };
      },
    });

    const run = runMC({ controller, session, prompt: 'Slow task' });
    run.abort();
    const result = await run.result;

    expect(result.status).toBe('aborted');
    expect(result.exitCode).toBe(1);
  });

  it('returns status "aborted" when an external signal is already aborted', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => {
        await new Promise(r => setTimeout(r, 500));
        return { stream: textStream('too late') };
      },
    });

    const result = await runMC({ controller, session, prompt: 'Slow', signal: AbortSignal.abort() }).result;
    expect(result.status).toBe('aborted');
  });

  it('returns status "timeout" with exit code 2 when the timeout elapses', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => {
        await new Promise(r => setTimeout(r, 1000));
        return { stream: textStream('too late') };
      },
    });

    const run = runMC({ controller, session, prompt: 'Slow task', timeoutMs: 50 });
    const result = await run.result;

    expect(result.status).toBe('timeout');
    expect(result.exitCode).toBe(2);
  });

  it('returns a structured error result for an unknown model without mutating the session', async () => {
    const { controller, session } = await makeHarness({ doStream: async () => ({ stream: textStream('unused') }) });
    const initialResourceId = session.identity.getResourceId();
    const initialThreadId = session.thread.getId();
    const initialThreadIds = (await session.thread.list()).map(thread => thread.id);
    const initialModeId = session.mode.get();

    const result = await runMC({
      controller,
      session,
      prompt: 'x',
      resourceId: 'different-resource',
      mode: 'build',
      model: 'does-not-exist/model',
    }).result;

    expect(result.status).toBe('error');
    expect(result.exitCode).toBe(1);
    expect(result.error?.message).toMatch(/Unknown model/);
    expect(session.identity.getResourceId()).toBe(initialResourceId);
    expect(session.thread.getId()).toBe(initialThreadId);
    expect((await session.thread.list()).map(thread => thread.id)).toEqual(initialThreadIds);
    expect(session.mode.get()).toBe(initialModeId);
  });

  it('returns a structured error result when thread resolution fails', async () => {
    const { controller, session } = await makeHarness({ doStream: async () => ({ stream: textStream('unused') }) });

    const result = await runMC({
      controller,
      session,
      prompt: 'x',
      thread: { id: 'no-such-thread-or-title' },
    }).result;

    expect(result.status).toBe('error');
    expect(result.error?.message).toMatch(/No thread found/);
  });

  it('returns status "max_turns" with exit code 1 when the turn cap is hit mid-task', async () => {
    // First turn is a tool call, so the agent still has work to do when the
    // single-turn cap forces an abort. Later turns would produce text, but the
    // cap should stop the run before then.
    let call = 0;
    const { controller, session } = await makeHarness({
      withReadFileTool: true,
      doStream: async () => {
        call++;
        return { stream: call === 1 ? toolCallStream() : textStream('summary') };
      },
    });

    const run = runMC({ controller, session, prompt: 'Read then summarize', maxTurns: 1 });
    const result = await run.result;

    expect(result.status).toBe('max_turns');
    expect(result.exitCode).toBe(1);
  });

  it('completes normally when the run finishes within the turn cap', async () => {
    const { controller, session } = await makeHarness({
      doStream: async () => ({ stream: textStream('All done') }),
    });

    // Generous cap the single-turn run never reaches.
    const result = await runMC({ controller, session, prompt: 'One shot', maxTurns: 5 }).result;

    expect(result.status).toBe('completed');
    expect(result.exitCode).toBe(0);
    expect(result.text).toBe('All done');
  });

  describe('goal terminal settlement', () => {
    it('settles an explicit abort exactly once without waiting for agent_end', async () => {
      const harness = makeFakeGoalHarness({ abortEvent: goalEvaluationEvent() });
      await harness.started;
      expect(harness.fakeAgent.getObjective).toHaveBeenCalledWith({
        resourceId: 'resource-1',
        threadId: 'thread-1',
      });

      harness.run.abort();
      const result = await harness.run.result;

      expect(result.status).toBe('aborted');
      expect(result.exitCode).toBe(1);
      expect(harness.session.abort).toHaveBeenCalledTimes(1);
      harness.emit(goalEvaluationEvent());
      expect(await harness.run.result).toBe(result);
      expect(harness.unsubscribe).toHaveBeenCalledTimes(1);
    });

    it('settles an already-aborted external signal before starting goal work', async () => {
      const harness = makeFakeGoalHarness({ signal: AbortSignal.abort() });

      const result = await harness.run.result;

      expect(result.status).toBe('aborted');
      expect(harness.session.abort).toHaveBeenCalledTimes(1);
      expect(harness.session.sendSignal).not.toHaveBeenCalled();
      expect(harness.session.subscribe).not.toHaveBeenCalled();
      expect(harness.unsubscribe).not.toHaveBeenCalled();
    });

    it('settles an in-flight external abort exactly once', async () => {
      const abortController = new AbortController();
      const harness = makeFakeGoalHarness({
        signal: abortController.signal,
        abortEvent: goalEvaluationEvent(),
      });
      await harness.started;

      abortController.abort();
      const result = await harness.run.result;

      expect(result.status).toBe('aborted');
      expect(harness.session.abort).toHaveBeenCalledTimes(1);
      harness.emit(goalEvaluationEvent({ status: 'paused' }));
      expect(await harness.run.result).toBe(result);
      expect(harness.unsubscribe).toHaveBeenCalledTimes(1);
    });

    it('does not mutate setup after abort settles during a deferred model lookup', async () => {
      const abortController = new AbortController();
      let resolveModels!: (models: Array<{ id: string; hasApiKey: boolean }>) => void;
      const availableModels = new Promise<Array<{ id: string; hasApiKey: boolean }>>(resolve => {
        resolveModels = resolve;
      });
      const harness = makeFakeGoalHarness({
        signal: abortController.signal,
        model: 'mock-model',
        availableModels,
      });

      expect(harness.controller.listAvailableModels).toHaveBeenCalledTimes(1);
      abortController.abort();
      const result = await harness.run.result;
      resolveModels([{ id: 'mock-model', hasApiKey: true }]);
      await Promise.resolve();
      await Promise.resolve();

      expect(result.status).toBe('aborted');
      expect(harness.session.model.switch).not.toHaveBeenCalled();
      expect(harness.session.subscribe).not.toHaveBeenCalled();
      expect(harness.session.sendSignal).not.toHaveBeenCalled();
    });

    it('does not continue setup after abort settles during a model switch', async () => {
      const abortController = new AbortController();
      let resolveSwitch!: () => void;
      const modelSwitch = new Promise<void>(resolve => {
        resolveSwitch = resolve;
      });
      const harness = makeFakeGoalHarness({
        signal: abortController.signal,
        model: 'mock-model',
        modelSwitch,
        thinkingLevel: 'high',
      });
      await vi.waitFor(() => expect(harness.session.model.switch).toHaveBeenCalledTimes(1));

      abortController.abort();
      const result = await harness.run.result;
      resolveSwitch();
      await Promise.resolve();
      await Promise.resolve();

      expect(result.status).toBe('aborted');
      expect(harness.session.state.set).not.toHaveBeenCalled();
      expect(harness.session.subscribe).not.toHaveBeenCalled();
      expect(harness.session.sendSignal).not.toHaveBeenCalled();
    });

    it('does not continue pack setup after abort settles during a pack write', async () => {
      const abortController = new AbortController();
      let resolveFirstWrite!: () => void;
      const firstSetSetting = new Promise<void>(resolve => {
        resolveFirstWrite = resolve;
      });
      const onApplied = vi.fn();
      const harness = makeFakeGoalHarness({
        signal: abortController.signal,
        firstSetSetting,
        pack: {
          id: 'custom:Test',
          resolve: () => ({
            modelId: 'mock-model',
            subagentModels: { explore: 'test/explore-model' },
            modelRoute: { entries: [] },
          }),
          onApplied,
        },
      });
      await vi.waitFor(() => expect(harness.session.thread.setSetting).toHaveBeenCalledTimes(1));

      abortController.abort();
      const result = await harness.run.result;
      resolveFirstWrite();
      await new Promise(resolve => setTimeout(resolve, 0));

      expect(result.status).toBe('aborted');
      expect(harness.session.thread.setSetting).toHaveBeenCalledTimes(1);
      expect(harness.session.subagents.model.set).not.toHaveBeenCalled();
      expect(harness.session.state.set).not.toHaveBeenCalled();
      expect(harness.session.model.switch).not.toHaveBeenCalled();
      expect(onApplied).not.toHaveBeenCalled();
      expect(harness.session.sendSignal).not.toHaveBeenCalled();
    });

    for (const interruption of ['abort', 'timeout'] as const) {
      it(`settles a prompt-only run on ${interruption} during a pack write and stops setup`, async () => {
        const abortController = new AbortController();
        let resolveFirstWrite!: () => void;
        const firstSetSetting = new Promise<void>(resolve => {
          resolveFirstWrite = resolve;
        });
        const harness = makeFakeGoalHarness({
          promptOnly: true,
          signal: abortController.signal,
          ...(interruption === 'timeout' ? { timeoutMs: 5 } : {}),
          firstSetSetting,
          pack: {
            id: 'custom:Test',
            resolve: () => ({
              modelId: 'mock-model',
              subagentModels: { explore: 'test/explore-model' },
              modelRoute: { entries: [] },
            }),
          },
        });
        await vi.waitFor(() => expect(harness.session.thread.setSetting).toHaveBeenCalledTimes(1));

        if (interruption === 'abort') abortController.abort();
        const result = await harness.run.result;
        resolveFirstWrite();
        await new Promise(resolve => setTimeout(resolve, 0));

        expect(result.status).toBe(interruption === 'abort' ? 'aborted' : 'timeout');
        expect(harness.session.thread.setSetting).toHaveBeenCalledTimes(1);
        expect(harness.session.subagents.model.set).not.toHaveBeenCalled();
        expect(harness.session.model.switch).not.toHaveBeenCalled();
        expect(harness.session.sendMessage).not.toHaveBeenCalled();
      });
    }

    it('does not switch threads after abort settles during a deferred thread lookup', async () => {
      const abortController = new AbortController();
      let resolveThreads!: (threads: Array<{ id: string; updatedAt: Date }>) => void;
      const threadList = new Promise<Array<{ id: string; updatedAt: Date }>>(resolve => {
        resolveThreads = resolve;
      });
      const harness = makeFakeGoalHarness({
        signal: abortController.signal,
        thread: { continueLatest: true },
        threadList,
      });

      expect(harness.session.thread.list).toHaveBeenCalledTimes(1);
      abortController.abort();
      const result = await harness.run.result;
      resolveThreads([{ id: 'newest-thread', updatedAt: new Date() }]);
      await Promise.resolve();
      await Promise.resolve();

      expect(result.status).toBe('aborted');
      expect(harness.session.thread.switch).not.toHaveBeenCalled();
      expect(harness.session.sendSignal).not.toHaveBeenCalled();
    });

    it('keeps maxTurns precedence when abort races a terminal goal evaluation', async () => {
      const harness = makeFakeGoalHarness({
        maxTurns: 1,
        abortEvent: goalEvaluationEvent(),
      });
      await harness.started;

      harness.emit({
        type: 'message_end',
        message: {
          id: 'assistant-1',
          role: 'assistant',
          content: {
            format: 2,
            parts: [],
            metadata: { stopReason: 'tool_use' },
          },
          createdAt: new Date(),
        },
      });
      const result = await harness.run.result;

      expect(result.status).toBe('max_turns');
      expect(result.exitCode).toBe(1);
      expect(harness.session.abort).toHaveBeenCalledTimes(1);
      expect(harness.unsubscribe).toHaveBeenCalledTimes(1);
    });

    it('settles agent_end error even when no error event was emitted first', async () => {
      const harness = makeFakeGoalHarness();
      await harness.started;

      harness.emit({ type: 'agent_end', reason: 'error' });
      const result = await harness.run.result;

      expect(result.status).toBe('error');
      expect(result.finishReason).toBe('error');
      expect(result.error).toEqual({
        name: 'Error',
        message: 'Agent run ended with an error before reporting details.',
      });
      // Human mode prints result.error.message, while JSON mode serializes the
      // same structured diagnostic.
      expect(`Error: ${result.error!.message}\n`).toBe(
        'Error: Agent run ended with an error before reporting details.\n',
      );
      expect(JSON.parse(renderJsonResult(result))).toMatchObject({
        status: 'error',
        error: {
          name: 'Error',
          message: 'Agent run ended with an error before reporting details.',
        },
      });
      harness.emit(goalEvaluationEvent());
      expect(await harness.run.result).toBe(result);
      expect(harness.unsubscribe).toHaveBeenCalledTimes(1);
    });

    it('maps a waitingForUser goal evaluation to a paused headless result', async () => {
      const harness = makeFakeGoalHarness();
      await harness.started;
      const event = goalEvaluationEvent({
        passed: false,
        status: 'active',
        waitingForUser: true,
        reason: 'Need the user to choose a direction.',
      });

      harness.emit(event);
      await expectResultPending(harness.run.result);
      harness.emit({ type: 'agent_end', reason: 'complete' });
      const result = await harness.run.result;

      expect(result).toMatchObject({
        status: 'paused',
        reason: 'Need the user to choose a direction.',
        goalEvent: event,
      });
      expect(harness.unsubscribe).toHaveBeenCalledTimes(1);
    });

    it('defensively maps maxRunsReached with an active Core status to paused', async () => {
      const harness = makeFakeGoalHarness();
      await harness.started;
      const event = goalEvaluationEvent({
        passed: false,
        status: 'active',
        maxRunsReached: true,
        reason: 'Evaluation budget exhausted.',
      });

      harness.emit(event);
      await expectResultPending(harness.run.result);
      harness.emit({ type: 'agent_end', reason: 'complete' });
      const result = await harness.run.result;

      expect(result).toMatchObject({
        status: 'paused',
        reason: 'Evaluation budget exhausted.',
        goalEvent: event,
      });
      expect(harness.unsubscribe).toHaveBeenCalledTimes(1);
    });

    it('keeps timeout precedence when abort races a terminal goal evaluation', async () => {
      const harness = makeFakeGoalHarness({
        timeoutMs: 25,
        abortEvent: goalEvaluationEvent(),
      });
      await harness.started;

      const result = await harness.run.result;

      expect(result.status).toBe('timeout');
      expect(result.exitCode).toBe(2);
      expect(harness.session.abort).toHaveBeenCalledTimes(1);
      expect(harness.unsubscribe).toHaveBeenCalledTimes(1);
    });

    it('waits through pending evaluation and complete agent_end for a terminal goal evaluation', async () => {
      const harness = makeFakeGoalHarness();
      await harness.started;

      harness.emit({ type: 'agent_start' });
      harness.emit(goalEvaluationEvent({ pending: true }));
      harness.emit({ type: 'agent_end', reason: 'complete' });
      await expectResultPending(harness.run.result);

      harness.emit(goalEvaluationEvent({ reason: 'Completed after agent_end.' }));
      const result = await harness.run.result;

      expect(result).toMatchObject({
        status: 'done',
        finishReason: 'complete',
        reason: 'Completed after agent_end.',
      });
    });

    it('waits for the resumed agent_end when terminal goal evaluation arrives first', async () => {
      const policy: ResolutionPolicy = {
        onToolApproval: () => 'approve',
        onSuspension: () => ({ resumeData: { answer: 'continue' } }),
      };
      const harness = makeFakeGoalHarness({ policy });
      await harness.started;

      harness.emit({
        type: 'tool_suspended',
        toolCallId: 'call-1',
        toolName: 'ask_user',
        args: {},
        suspendPayload: { question: 'Continue?' },
      });
      harness.emit({ type: 'agent_end', reason: 'suspended' });
      await expectResultPending(harness.run.result);
      // runMC resumes the parked tool on a later task (upstream #26883).
      await vi.waitFor(() =>
        expect(harness.session.respondToToolSuspension).toHaveBeenCalledWith({
          toolCallId: 'call-1',
          resumeData: { answer: 'continue' },
        }),
      );
      await expectResultPending(harness.run.result);

      const terminalEvaluation = goalEvaluationEvent();
      harness.emit({ type: 'agent_start' });
      harness.emit({ type: 'agent_end', reason: 'complete' });
      await expectResultPending(harness.run.result);

      // Core opens a fresh controller run when the goal chunk follows a model
      // finish. The prior complete boundary must not authorize this evaluation.
      harness.emit({ type: 'agent_start' });
      harness.emit(terminalEvaluation);
      await expectResultPending(harness.run.result);

      harness.emit({ type: 'agent_end', reason: 'complete' });
      const result = await harness.run.result;

      expect(result).toMatchObject({
        status: 'done',
        finishReason: 'complete',
        goalEvent: terminalEvaluation,
      });
      harness.emit(goalEvaluationEvent({ status: 'paused' }));
      harness.emit({ type: 'agent_end', reason: 'complete' });
      expect(await harness.run.result).toBe(result);
      expect(harness.unsubscribe).toHaveBeenCalledTimes(1);
    });
  });

  it('does not call process.exit', async () => {
    const exitSpy = vi.spyOn(process, 'exit').mockImplementation((() => undefined) as never);
    try {
      const { controller, session } = await makeHarness({ doStream: async () => ({ stream: textStream('ok') }) });

      await runMC({ controller, session, prompt: 'hi' }).result;

      expect(exitSpy).not.toHaveBeenCalled();
    } finally {
      exitSpy.mockRestore();
    }
  });
});
