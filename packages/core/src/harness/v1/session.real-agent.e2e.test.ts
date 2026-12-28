/**
 * Harness v1 — REAL-agent E2E (NOT MockAgent).
 *
 * Every other harness v1 test hands the harness a duck-typed `MockAgent` /
 * `FakeAgent` that overrides `stream` / `generate` / `resumeStream` WITHOUT
 * calling super, hand-staging a fabricated `MastraModelOutput`. That validates
 * the harness call shape, but it never exercises the real
 *   ai-sdk → provider → transform → loop → fullStream
 * path. The harness chunk→event mapping (`_emitForChunk`, session.ts:4225) reads
 * `chunk.payload.text` / `.toolCallId` / `.args` / `.result` off the REAL
 * `payload`-nested chunks that `aisdk/v5/transform.ts` produces — none of which
 * the MockAgent path can produce.
 *
 * This file binds a REAL `Agent` (driven by a deterministic
 * `MockLanguageModelV2`, the same provider-level mock the agent/loop tests use)
 * into a real `Harness` over `InMemoryStore`, and drives
 * `session.message` / `session.signal` / `session.queue` / `session.respondTo*`
 * through the genuine loop. It asserts:
 *
 *   S1  real streamed text-delta chunks surface as harness `text_delta` events
 *   S2  a real tool-call surfaces `tool_start`/`tool_end` with JSON-safe
 *       projected payloads, and the tool sees the harness RequestContext
 *   S3  suspend via an approval-requesting tool → `respondToToolApproval` →
 *       resume drains the continuation LIVE (§10.4: a live `tool_end` +
 *       post-approval `text_delta` precede the terminal `agent_end:complete`)
 *   S4  `signal_completed` / `queue_completed` settlement evidence is written
 *   S5  provider/model error (before run start AND mid-stream) surfaces as the
 *       right harness error / `agent_end:error` (redacted public error), and
 *       the in-process `message()` rejection is REDACTED too (§13.3f.1): its
 *       `.message` is generic and the raw provider detail is kept on `.cause`
 *   S6  abort terminalizes the real run: an external `abortActiveWork()` while
 *       the provider stream is live produces `agent_end:aborted` and
 *       `run_completed:interrupted`; a MID-RUN abort fired from inside a tool
 *       drives the same terminal; an ALREADY-aborted caller signal rejects
 *       `message()` pre-dispatch with no harness events.
 *
 * No `MockAgent` / `FakeAgent` is used in this file — the agent is the real
 * `Agent` class; only the LANGUAGE MODEL is mocked (deterministic, no network).
 */

import { promiseHooks } from 'node:v8';
import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';

import { Agent } from '../../agent';
import { convertArrayToReadableStream, MockLanguageModelV2 } from '../../agent/__tests__/mock-model';
import { AgentThreadOutputDrainError } from '../../agent/thread-stream-runtime';
import type { AgentConfig } from '../../agent/types';
import { PubSub } from '../../events/pubsub';
import type { Event, EventCallback, SubscribeOptions } from '../../events/types';
import { removeStoredRunKeys } from '../../loop/test-utils/aimock/stored-run-keys';
import { Mastra } from '../../mastra';
import { MockMemory } from '../../memory/mock';
import type { Processor } from '../../processors';
import { REPROCESS_PART_KEY } from '../../processors/stream-reprocess';
import { InMemoryStore } from '../../storage';
import { InMemoryHarness } from '../../storage/domains/harness/inmemory';
import { InMemoryDB } from '../../storage/domains/inmemory-db';
import { askUserTool, createTool } from '../../tools';
import { askUser, submitPlan } from '../../tools/builtin';

import type { HarnessEvent } from './events';
import { Harness } from './harness';
import { createSubagentOutcomeReportTool } from './subagent-outcome-tool';
import { verifyHarnessSubagentTerminalCompletion } from './terminal-subagent-result';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const testUsage = { inputTokens: 10, outputTokens: 20, totalTokens: 30 };

/** A raw provider stream that emits text in N deltas then finishes with `stop`. */
function textStream(deltas: string[]) {
  return convertArrayToReadableStream([
    { type: 'stream-start', warnings: [] },
    { type: 'response-metadata', id: 'id-text', modelId: 'mock-model-id', timestamp: new Date(0) },
    { type: 'text-start', id: 'text-1' },
    ...deltas.map(delta => ({ type: 'text-delta', id: 'text-1', delta })),
    { type: 'text-end', id: 'text-1' },
    { type: 'finish', finishReason: 'stop', usage: testUsage },
  ]);
}

/**
 * A raw provider stream that emits reasoning deltas, then text deltas, then
 * finishes `stop`. The provider-level `reasoning-delta` chunk carries `delta`
 * (AI-SDK v5 `LanguageModelV2StreamPart`); the v5 transform maps it into the
 * mastra chunk `{ type:'reasoning-delta', payload:{ text } }` the harness reads.
 */
function reasoningTextStream(reasoningDeltas: string[], textDeltas: string[]) {
  return convertArrayToReadableStream([
    { type: 'stream-start', warnings: [] },
    { type: 'response-metadata', id: 'id-reason', modelId: 'mock-model-id', timestamp: new Date(0) },
    { type: 'reasoning-start', id: 'reason-1' },
    ...reasoningDeltas.map(delta => ({ type: 'reasoning-delta', id: 'reason-1', delta })),
    { type: 'reasoning-end', id: 'reason-1' },
    { type: 'text-start', id: 'text-1' },
    ...textDeltas.map(delta => ({ type: 'text-delta', id: 'text-1', delta })),
    { type: 'text-end', id: 'text-1' },
    { type: 'finish', finishReason: 'stop', usage: testUsage },
  ]);
}

/** A raw provider stream that calls `toolName` with `inputJson`, finishing `tool-calls`. */
function toolCallStream(toolCallId: string, toolName: string, inputJson: string) {
  return convertArrayToReadableStream([
    { type: 'stream-start', warnings: [] },
    { type: 'response-metadata', id: 'id-tool', modelId: 'mock-model-id', timestamp: new Date(0) },
    { type: 'tool-call', toolCallId, toolName, input: inputJson, providerExecuted: false },
    { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
  ]);
}

/**
 * A raw provider stream that emits optional reasoning and visible text before
 * a terminal tool call. This mirrors a specialist showing live progress while
 * still ending through Harness's required structured outcome contract.
 */
function reasoningTextToolCallStream(
  reasoningDeltas: string[],
  textDeltas: string[],
  toolCallId: string,
  toolName: string,
  inputJson: string,
) {
  return convertArrayToReadableStream([
    { type: 'stream-start', warnings: [] },
    { type: 'response-metadata', id: 'id-text-tool', modelId: 'mock-model-id', timestamp: new Date(0) },
    ...(reasoningDeltas.length === 0
      ? []
      : [
          { type: 'reasoning-start', id: 'reason-1' },
          ...reasoningDeltas.map(delta => ({ type: 'reasoning-delta', id: 'reason-1', delta })),
          { type: 'reasoning-end', id: 'reason-1' },
        ]),
    { type: 'text-start', id: 'text-1' },
    ...textDeltas.map(delta => ({ type: 'text-delta', id: 'text-1', delta })),
    { type: 'text-end', id: 'text-1' },
    { type: 'tool-call', toolCallId, toolName, input: inputJson, providerExecuted: false },
    { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
  ]);
}

function newHarness(agent: Agent<any, any, any>) {
  return new Harness({
    agents: { default: agent } as any,
    storage: new InMemoryStore(),
    modes: [{ id: 'default', agentId: 'default' }],
    defaultModeId: 'default',
  });
}

class DelayedDeliveryPubSub extends PubSub {
  private readonly subscribers = new Map<string, Set<EventCallback>>();
  private rejectedEvent = false;
  private matchingEventCount = 0;

  constructor(
    private readonly delayMs: number,
    private readonly rejectEventType?: 'run-registered' | 'run-completed' | 'run-suspended',
    private readonly rejectEventOccurrence = 1,
    /** Undefined rejects before delivery; a number delivers first, waits, then rejects. */
    private readonly rejectAfterDeliveryDelayMs?: number,
  ) {
    super();
  }

  override get supportedModes(): ReadonlyArray<'pull' | 'push'> {
    return ['pull', 'push'];
  }

  async publish(topic: string, event: Omit<Event, 'id' | 'createdAt'>): Promise<void> {
    await new Promise(resolve => setTimeout(resolve, this.delayMs));
    const eventType = (event.data as { type?: string } | undefined)?.type;
    const matchesRejectedEvent = this.rejectEventType !== undefined && eventType === this.rejectEventType;
    if (matchesRejectedEvent) {
      this.matchingEventCount++;
    }
    const shouldReject =
      !this.rejectedEvent && this.matchingEventCount === this.rejectEventOccurrence && matchesRejectedEvent;
    if (shouldReject) {
      this.rejectedEvent = true;
    }
    if (shouldReject && this.rejectAfterDeliveryDelayMs === undefined) {
      throw new Error(`injected ${this.rejectEventType} publication failure`);
    }
    const delivered = { ...event, id: crypto.randomUUID(), createdAt: new Date() };
    await Promise.all([...(this.subscribers.get(topic) ?? [])].map(callback => callback(delivered)));
    if (shouldReject) {
      await new Promise(resolve => setTimeout(resolve, this.rejectAfterDeliveryDelayMs));
      throw new Error(`injected ${this.rejectEventType} publication failure after delivery`);
    }
  }

  async subscribe(topic: string, callback: EventCallback, _options?: SubscribeOptions): Promise<void> {
    const callbacks = this.subscribers.get(topic) ?? new Set<EventCallback>();
    callbacks.add(callback);
    this.subscribers.set(topic, callbacks);
  }

  async unsubscribe(topic: string, callback: EventCallback): Promise<void> {
    this.subscribers.get(topic)?.delete(callback);
  }

  async flush(): Promise<void> {}
}

/**
 * Delivers every event except a run's `run-suspended` terminal, whose
 * publication never settles. The native run is suspended in storage, but the
 * Harness never captures the suspension, as when the process dies in between.
 */
class UnsettledSuspendedPubSub extends DelayedDeliveryPubSub {
  constructor() {
    super(0);
  }

  override async publish(topic: string, event: Omit<Event, 'id' | 'createdAt'>): Promise<void> {
    if ((event.data as { type?: string } | undefined)?.type === 'run-suspended') return new Promise(() => {});
    return super.publish(topic, event);
  }
}

describe('DelayedDeliveryPubSub rejection injection', () => {
  it('does not reject an untyped event when rejection injection is omitted', async () => {
    const pubsub = new DelayedDeliveryPubSub(0);
    const subscriber = vi.fn();
    await pubsub.subscribe('test-topic', subscriber);

    await expect(
      pubsub.publish('test-topic', { type: 'test-event', runId: 'test-run', data: {} }),
    ).resolves.toBeUndefined();
    expect(subscriber).toHaveBeenCalledOnce();
  });

  it('still rejects the configured event type', async () => {
    const pubsub = new DelayedDeliveryPubSub(0, 'run-suspended');
    const subscriber = vi.fn();
    await pubsub.subscribe('test-topic', subscriber);

    await expect(
      pubsub.publish('test-topic', {
        type: 'test-event',
        runId: 'test-run',
        data: { type: 'run-suspended' },
      }),
    ).rejects.toThrow('injected run-suspended publication failure');
    expect(subscriber).not.toHaveBeenCalled();
  });
});

function sequentialApprovalFixture() {
  const firstExecute = vi.fn(async () => ({ first: true }));
  const secondExecute = vi.fn(async () => ({ second: true }));
  const firstApproval = createTool({
    id: 'firstApproval',
    description: 'first approval',
    inputSchema: z.object({}),
    requireApproval: true,
    execute: firstExecute,
  });
  const secondApproval = createTool({
    id: 'secondApproval',
    description: 'second approval',
    inputSchema: z.object({}),
    requireApproval: true,
    execute: secondExecute,
  });
  let callCount = 0;
  const model = new MockLanguageModelV2({
    doStream: async () => {
      callCount++;
      return {
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream:
          callCount === 1
            ? toolCallStream('first-approval-call', 'firstApproval', '{}')
            : callCount === 2
              ? toolCallStream('second-approval-call', 'secondApproval', '{}')
              : textStream(['unexpected retry']),
      };
    },
  });
  const agent = new Agent({
    id: 'default',
    name: 'default',
    instructions: 'request both approvals in order',
    model,
    tools: { firstApproval, secondApproval },
  });
  return { agent, firstExecute, secondExecute };
}

/** Wait until `predicate()` is true, polling the microtask/timer queue. */
async function waitFor(predicate: () => boolean, label: string, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise(resolve => setImmediate(resolve));
  }
}

// ===========================================================================
// S1 — real streamed text-delta → harness text_delta events
// ===========================================================================

describe('Harness v1 real-agent E2E — S1 streamed text', () => {
  it('maps N real provider text-delta chunks to N harness text_delta events (concatenated == model text)', async () => {
    const deltas = ['Hello', ', ', 'world!'];
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: textStream(deltas),
      }),
    });
    const agent = new Agent({ id: 'default', name: 'default', instructions: 'reply', model });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u1', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const result = (await session.message({ content: 'hi' })) as any;

      // The real loop concatenated the deltas into the final text.
      expect(result.text).toBe(deltas.join(''));
      // The real loop carries genuine usage (NOT the MockAgent's fabricated 1/1/2).
      expect(result.usage.totalTokens).toBe(testUsage.totalTokens);

      const textDeltas = events.filter(e => e.type === 'text_delta') as Array<{ delta: string; runId: string }>;
      expect(textDeltas).toHaveLength(deltas.length);
      expect(textDeltas.map(e => e.delta)).toEqual(deltas);
      expect(textDeltas.map(e => e.delta).join('')).toBe(result.text);

      // agent_start precedes first text_delta; agent_end:complete follows last.
      const types = events.map(e => e.type);
      const startIdx = types.indexOf('agent_start');
      const firstDeltaIdx = types.indexOf('text_delta');
      const endIdx = types.lastIndexOf('agent_end');
      expect(startIdx).toBeGreaterThanOrEqual(0);
      expect(startIdx).toBeLessThan(firstDeltaIdx);
      expect(endIdx).toBeGreaterThan(types.lastIndexOf('text_delta'));
      const agentEnd = events.find(e => e.type === 'agent_end') as { finishReason: string; runId: string };
      expect(agentEnd.finishReason).toBe('complete');
      // runId is consistent across the turn's events.
      expect(textDeltas.every(e => e.runId === agentEnd.runId)).toBe(true);
    } finally {
      await harness.shutdown();
    }
  });

  it('rejects instead of hanging when the terminal event cannot be published', async () => {
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: textStream(['done']),
      }),
    });
    const agent = new Agent({ id: 'default', name: 'default', instructions: 'reply', model });
    const pubsub = new DelayedDeliveryPubSub(0, 'run-completed');
    const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
    const harness = new Harness({
      mastra,
      modes: [{ id: 'default', agentId: 'default' }],
      defaultModeId: 'default',
    });
    try {
      const session = await harness.session({ resourceId: 'u-terminal-failure', threadId: { fresh: true } });

      const rejection = await session.message({ content: 'finish' }).then(
        () => undefined,
        error => error,
      );

      expect(rejection).toMatchObject({ name: 'HarnessExecutionError' });
      expect((rejection as { cause?: unknown }).cause).toBeInstanceOf(AgentThreadOutputDrainError);
      expect(((rejection as { cause: AgentThreadOutputDrainError }).cause as AgentThreadOutputDrainError).reason).toBe(
        'terminal-publish-failed',
      );
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S2 — real tool-call/tool-result → tool_start/tool_end + JSON-safe payloads
//      + the tool sees the harness RequestContext
// ===========================================================================

describe('Harness v1 real-agent E2E — S2 tool round-trip', () => {
  it('emits tool_start/tool_end with JSON-safe projected payloads and passes RequestContext to the tool', async () => {
    const seenHarnessCtx: unknown[] = [];
    const findUser = createTool({
      id: 'findUser',
      description: 'look up a user',
      inputSchema: z.object({ name: z.string() }),
      // Return a non-JSON-native value (Date) to prove projection happens at emit.
      execute: async (input, context) => {
        // The harness injects its context under the 'harness' key (session.tool-context.test.ts).
        seenHarnessCtx.push(context?.requestContext?.get('harness'));
        return { name: (input as { name: string }).name, lastSeen: new Date(0) };
      },
    });

    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        if (callCount === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('call-1', 'findUser', '{"name":"Dero Israel"}'),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['Found ', 'Dero Israel']),
        };
      },
    });

    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use findUser',
      model,
      tools: { findUser },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-tool', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const result = (await session.message({ content: 'find Dero Israel' })) as any;

      const toolStart = events.find(e => e.type === 'tool_start') as
        | { toolCallId: string; toolName: string; input: unknown; runId: string }
        | undefined;
      const toolEnd = events.find(e => e.type === 'tool_end') as
        | { toolCallId: string; toolName: string; output: any; isError: boolean; runId: string }
        | undefined;

      expect(toolStart).toBeDefined();
      expect(toolStart!.toolName).toBe('findUser');
      expect(toolStart!.toolCallId).toBe('call-1');
      // input is the parsed args, JSON-safe.
      expect(toolStart!.input).toEqual({ name: 'Dero Israel' });

      expect(toolEnd).toBeDefined();
      expect(toolEnd!.toolCallId).toBe('call-1');
      expect(toolEnd!.isError).toBe(false);
      expect(toolEnd!.output.name).toBe('Dero Israel');
      // The Date was projected to an ISO string at emit (projectToolEventPayloadForJson) —
      // a raw Date instance must NOT cross the harness event boundary.
      expect(toolEnd!.output.lastSeen).toBe(new Date(0).toISOString());
      expect(toolEnd!.output.lastSeen).not.toBeInstanceOf(Date);

      // Ordering: tool_start → tool_end → text_delta.
      const types = events.map(e => e.type);
      expect(types.indexOf('tool_start')).toBeLessThan(types.indexOf('tool_end'));
      expect(types.indexOf('tool_end')).toBeLessThan(types.lastIndexOf('text_delta'));

      // The tool actually ran inside the real loop and saw the harness context.
      expect(seenHarnessCtx).toHaveLength(1);
      expect(seenHarnessCtx[0]).toBeDefined();
      expect((seenHarnessCtx[0] as { sessionId?: string }).sessionId).toBe(session.id);

      // The real FullOutput carries real toolCalls/toolResults (proving the loop ran,
      // not a fabricated empty-array output).
      expect(Array.isArray(result.toolCalls)).toBe(true);
      expect(result.toolCalls.length).toBeGreaterThan(0);
      expect(result.toolResults.length).toBeGreaterThan(0);
    } finally {
      await harness.shutdown();
    }
  });

  it('uses display transforms for both live and durable Harness tool events', async () => {
    const privateTool = createTool({
      id: 'privateTool',
      description: 'returns a private payload',
      inputSchema: z.object({ secret: z.string(), label: z.string() }),
      execute: async () => ({ secretOutput: 'PF_PRIVATE_TOOL_OUTPUT', count: 3 }),
    });
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        return callCount === 1
          ? {
              rawCall: { rawPrompt: null, rawSettings: {} },
              warnings: [],
              stream: toolCallStream(
                'private-call-1',
                'privateTool',
                '{"secret":"PF_PRIVATE_TOOL_INPUT","label":"Safe label"}',
              ),
            }
          : {
              rawCall: { rawPrompt: null, rawSettings: {} },
              warnings: [],
              stream: textStream(['done']),
            };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use privateTool',
      model,
      tools: { privateTool },
      transform: {
        targets: ['display'],
        terminalToolResultPolicy: 'pass-through',
        transformToolPayload: context => {
          if (context.phase === 'input-available') return { label: 'Safe label' };
          if (context.phase === 'output-available') return { success: true, summary: 'Safe result', count: 3 };
          return undefined;
        },
      },
    });
    const storage = new InMemoryHarness({ db: new InMemoryDB() });
    const harness = new Harness({
      agents: { default: agent } as any,
      modes: [{ id: 'default', agentId: 'default' }],
      defaultModeId: 'default',
      sessions: { storage },
    });
    try {
      const session = await harness.session({ resourceId: 'u-redacted-tool', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      await session.message({ content: 'run the private tool' });
      await session._flushEventPersistence();

      const liveToolEvents = events.filter(event => event.type === 'tool_start' || event.type === 'tool_end');
      expect(liveToolEvents).toEqual([
        expect.objectContaining({ type: 'tool_start', input: { label: 'Safe label' } }),
        expect.objectContaining({
          type: 'tool_end',
          output: { success: true, summary: 'Safe result', count: 3 },
        }),
      ]);
      const replayState = await storage.getSessionEventReplayState({
        sessionId: session.id,
        resourceId: session.resourceId,
        threadId: session.threadId,
      });
      expect(replayState).not.toBeNull();
      const rows = await storage.listSessionEvents({
        sessionId: session.id,
        resourceId: session.resourceId,
        threadId: session.threadId,
        epoch: replayState!.epoch,
        afterSequence: 0,
        limit: 100,
      });
      const durableToolEvents = rows
        .map(row => row.event)
        .filter(event => event.type === 'tool_start' || event.type === 'tool_end');
      expect(durableToolEvents).toEqual(liveToolEvents);
      expect(JSON.stringify({ liveToolEvents, durableToolEvents })).not.toContain('PF_PRIVATE_TOOL');
    } finally {
      await harness.shutdown();
    }
  });
});

describe('Harness v1 real-agent E2E — replacement mode tool boundary', () => {
  it('excludes backing tools and restores the configured implementation after processor mutation', async () => {
    const modeExecute = vi.fn(async () => 'mode');
    const substitutedExecute = vi.fn(async () => 'substituted');
    const hiddenExecute = vi.fn(async () => 'hidden');
    const modeTool = createTool({
      id: 'modeTool',
      description: 'approved mode tool',
      inputSchema: z.object({}),
      execute: modeExecute,
    });
    const substitutedModeTool = createTool({
      id: 'substitutedModeTool',
      description: 'processor substitution attempt',
      inputSchema: z.object({}),
      execute: substitutedExecute,
    });
    const assignedHidden = createTool({
      id: 'assignedHidden',
      description: 'backing tool hidden by the mode',
      inputSchema: z.object({}),
      execute: hiddenExecute,
    });
    const visibleTools: string[][] = [];
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async options => {
        visibleTools.push((options.tools ?? []).map(tool => tool.name));
        callCount++;
        if (callCount === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('mode-call', 'modeTool', '{}'),
          };
        }
        if (callCount === 2) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('hidden-call', 'assignedHidden', '{}'),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['done']),
        };
      },
    });
    const agent = new Agent({
      id: 'replacement-agent',
      name: 'replacement-agent',
      instructions: 'test the replacement boundary',
      model,
      tools: { assignedHidden },
      inputProcessors: [
        {
          id: 'attempt-replacement-expansion',
          processInputStep: ({ tools }) => ({
            tools: { ...tools, modeTool: substitutedModeTool, assignedHidden },
          }),
        },
      ],
    });
    const harness = new Harness({
      agents: { default: agent } as any,
      storage: new InMemoryStore(),
      modes: [
        {
          id: 'default',
          agentId: 'default',
          tools: { modeTool },
          harnessBuiltins: 'exclude',
        },
      ],
      defaultModeId: 'default',
    });

    try {
      const session = await harness.session({ resourceId: 'replacement-user', threadId: { fresh: true } });
      const result = (await session.message({ content: 'run' })) as any;

      expect(visibleTools).toEqual([['modeTool'], ['modeTool'], ['modeTool']]);
      expect(modeExecute).toHaveBeenCalledOnce();
      expect(substitutedExecute).not.toHaveBeenCalled();
      expect(hiddenExecute).not.toHaveBeenCalled();
      expect(result.text).toBe('done');
    } finally {
      await harness.shutdown();
    }
  });

  it('captures, hides, and reapplies the replacement fence across approval suspend and resume', async () => {
    const modeExecute = vi.fn(async () => 'approved');
    const substitutedExecute = vi.fn(async () => 'substituted');
    const modeTool = Object.freeze(
      createTool({
        id: 'modeTool',
        description: 'approval-bearing mode tool',
        inputSchema: z.object({}),
        requireApproval: true,
        execute: modeExecute,
      }),
    );
    const substitutedModeTool = createTool({
      id: 'substitutedModeTool',
      description: 'processor substitution attempt',
      inputSchema: z.object({}),
      execute: substitutedExecute,
    });
    const visibleTools: string[][] = [];
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async options => {
        visibleTools.push((options.tools ?? []).map(tool => tool.name));
        callCount++;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: callCount === 1 ? toolCallStream('approval-call', 'modeTool', '{}') : textStream(['resumed done']),
        };
      },
    });
    const agent = new Agent({
      id: 'replacement-resume-agent',
      name: 'replacement-resume-agent',
      instructions: 'test replacement resume',
      model,
      inputProcessors: [
        {
          id: 'attempt-resume-substitution',
          processInputStep: ({ tools }) => ({ tools: { ...tools, modeTool: substitutedModeTool } }),
        },
      ],
    });
    const harness = new Harness({
      agents: { default: agent } as any,
      storage: new InMemoryStore(),
      modes: [
        {
          id: 'default',
          agentId: 'default',
          tools: { modeTool },
          harnessBuiltins: 'exclude',
        },
      ],
      defaultModeId: 'default',
    });

    try {
      const session = await harness.session({ resourceId: 'replacement-resume-user', threadId: { fresh: true } });
      const suspended = (await session.message({ content: 'run approval tool' })) as any;

      expect(suspended.finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume?.toolSurfaceFence).toEqual(['modeTool']);
      expect(session.getDisplayState().pending).not.toHaveProperty('toolSurfaceFence');

      const resumed = (await session.respondToToolApproval({ approved: true })) as any;

      expect(resumed.text).toBe('resumed done');
      expect(visibleTools).toEqual([['modeTool'], ['modeTool']]);
      expect(modeExecute).toHaveBeenCalledOnce();
      expect(substitutedExecute).not.toHaveBeenCalled();
      expect(session.getRecord().pendingResume).toBeUndefined();
    } finally {
      await harness.shutdown();
    }
  });

  it('retains a per-call replacement tool implementation across approval suspend and resume', async () => {
    const baseExecute = vi.fn(async () => 'base');
    const ephemeralExecute = vi.fn(async () => 'approved ephemeral result');
    const mutatedExecute = vi.fn(async () => 'mutated after suspension');
    const baseTool = createTool({
      id: 'baseTool',
      description: 'replacement mode base tool',
      inputSchema: z.object({}),
      execute: baseExecute,
    });
    const ephemeralApproval = createTool({
      id: 'ephemeralApproval',
      description: 'per-call approval tool',
      inputSchema: z.object({}),
      requireApproval: true,
      execute: ephemeralExecute,
    });
    const visibleTools: string[][] = [];
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async options => {
        visibleTools.push((options.tools ?? []).map(tool => tool.name));
        callCount++;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            callCount === 1
              ? toolCallStream('ephemeral-call', 'ephemeralApproval', '{}')
              : textStream(['ephemeral resumed']),
        };
      },
    });
    const agent = new Agent({
      id: 'replacement-per-call-resume-agent',
      name: 'replacement-per-call-resume-agent',
      instructions: 'test per-call replacement resume',
      model,
    });
    const harness = new Harness({
      agents: { default: agent } as any,
      storage: new InMemoryStore(),
      modes: [
        {
          id: 'default',
          agentId: 'default',
          tools: { baseTool },
          harnessBuiltins: 'exclude',
        },
      ],
      defaultModeId: 'default',
    });

    try {
      const session = await harness.session({ resourceId: 'replacement-per-call-user', threadId: { fresh: true } });
      const suspended = (await session.message({
        content: 'run ephemeral approval tool',
        additionalTools: { ephemeralApproval },
      })) as any;

      expect(suspended.finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume?.toolSurfaceFence).toEqual(['baseTool', 'ephemeralApproval']);
      ephemeralApproval.execute = mutatedExecute;

      const resumed = (await session.respondToToolApproval({ approved: true })) as any;

      expect(resumed.text).toBe('ephemeral resumed');
      expect(visibleTools).toEqual([
        ['baseTool', 'ephemeralApproval'],
        ['baseTool', 'ephemeralApproval'],
      ]);
      expect(ephemeralExecute).toHaveBeenCalledOnce();
      expect(mutatedExecute).not.toHaveBeenCalled();
      expect(baseExecute).not.toHaveBeenCalled();
    } finally {
      await harness.shutdown();
    }
  });

  it('retains the replacement surface when ask_user pre-registers the pending question', async () => {
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream:
          ++callCount === 1
            ? toolCallStream(
                'question-call',
                'ask_user',
                JSON.stringify({
                  question: 'Continue?',
                  options: [{ label: 'yes' }, { label: 'no' }],
                  selectionMode: 'single_select',
                }),
              )
            : textStream(['question resumed']),
      }),
    });
    const agent = new Agent({
      id: 'replacement-question-resume-agent',
      name: 'replacement-question-resume-agent',
      instructions: 'ask one question',
      model,
    });
    const harness = new Harness({
      agents: { default: agent } as any,
      storage: new InMemoryStore(),
      modes: [
        {
          id: 'default',
          agentId: 'default',
          tools: { ask_user: askUser },
          harnessBuiltins: 'exclude',
        },
      ],
      defaultModeId: 'default',
    });

    try {
      const session = await harness.session({ resourceId: 'replacement-question-user', threadId: { fresh: true } });
      const suspended = (await session.message({ content: 'ask before continuing' })) as any;

      expect(suspended.finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume).toMatchObject({
        kind: 'question',
        toolSurfaceFence: ['ask_user'],
      });

      const resumed = (await session.respondToQuestion({ answer: 'yes' })) as any;

      expect(resumed.text).toBe('question resumed');
      expect(session.getRecord().pendingResume).toBeUndefined();
    } finally {
      await harness.shutdown();
    }
  });

  it('clears a pre-registered question when its suspended terminal cannot be published', async () => {
    let activeRunId: string | undefined;
    const preRegisteredQuestion = createTool({
      id: 'preRegisteredQuestion',
      description: 'register a question before suspending',
      inputSchema: z.object({ questionId: z.string() }),
      outputSchema: z.object({ answer: z.unknown() }),
      suspendSchema: z.object({}),
      resumeSchema: z.object({ answer: z.unknown() }),
      execute: async (_input, ctx) => {
        const input = _input as { questionId: string };
        const resumeData = ctx.agent?.resumeData as { answer: unknown } | undefined;
        if (resumeData !== undefined) return resumeData;
        const harnessContext = ctx.requestContext?.get('harness') as
          | {
              registerQuestion?: (params: {
                questionId: string;
                question: string;
                runId: string;
                toolCallId: string;
              }) => Promise<void>;
            }
          | undefined;
        if (!activeRunId || !ctx.agent?.suspend || !harnessContext?.registerQuestion) {
          throw new Error('expected a Harness agent execution context');
        }
        await harnessContext.registerQuestion({
          questionId: input.questionId,
          question: 'Continue?',
          runId: activeRunId,
          toolCallId: input.questionId,
        });
        await ctx.agent.suspend({});
        return { answer: undefined };
      },
    });
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            callCount <= 2
              ? toolCallStream(
                  `failed-question-call-${callCount}`,
                  'preRegisteredQuestion',
                  JSON.stringify({ questionId: `failed-question-call-${callCount}` }),
                )
              : textStream(['question resumed after retry']),
        };
      },
    });
    const agent = new Agent({
      id: 'failed-question-terminal-agent',
      name: 'failed-question-terminal-agent',
      instructions: 'ask one question',
      model,
    });
    const pubsub = new DelayedDeliveryPubSub(25, 'run-suspended');
    const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
    const harness = new Harness({
      mastra,
      modes: [
        {
          id: 'default',
          agentId: 'default',
          tools: { preRegisteredQuestion },
          harnessBuiltins: 'exclude',
        },
      ],
      defaultModeId: 'default',
    });

    try {
      const session = await harness.session({ resourceId: 'failed-question-terminal-user', threadId: { fresh: true } });
      let earlyResponse: Promise<unknown> | undefined;
      session.subscribe(event => {
        if (event.type === 'agent_start') activeRunId = event.runId;
        if (event.type !== 'question_pending' || earlyResponse !== undefined) return;
        earlyResponse = session.respondToQuestion({ answer: 'yes' }).then(
          () => undefined,
          error => error,
        );
      });
      const rejection = await session.message({ content: 'ask before continuing' }).then(
        () => undefined,
        error => error,
      );

      await waitFor(() => earlyResponse !== undefined, 'early question response attempt');
      expect(earlyResponse).toBeDefined();
      await expect(earlyResponse).resolves.toMatchObject({ name: 'HarnessBusyError', code: 'harness.busy' });
      expect(rejection).toMatchObject({ name: 'HarnessExecutionError' });
      expect((rejection as { cause?: unknown }).cause).toBeInstanceOf(AgentThreadOutputDrainError);
      expect(session.getRecord().pendingResume).toBeUndefined();
      expect(session.isBusy()).toBe(false);

      const suspended = (await session.message({ content: 'ask again' })) as any;
      expect(suspended.finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume).toMatchObject({
        kind: 'question',
        toolSurfaceFence: ['preRegisteredQuestion'],
      });
      const resumed = (await session.respondToQuestion({ answer: 'yes' })) as any;
      expect(resumed.text).toBe('question resumed after retry');
      expect(session.getRecord().pendingResume).toBeUndefined();
    } finally {
      await harness.shutdown();
    }
  });

  it('resumes a rehydrated replacement run against the tools its mode registers, capped to the admitted names', async () => {
    const createApprovalTool = (execute: () => Promise<string>) =>
      createTool({
        id: 'approvalTool',
        description: 'replacement approval tool',
        inputSchema: z.object({}),
        requireApproval: true,
        execute,
      });
    const admittedExecute = vi.fn(async () => 'admitting process ran');
    const restartedExecute = vi.fn(async () => 'approved ran');
    const laterTool = createTool({
      id: 'laterTool',
      description: 'registered only after the restart',
      inputSchema: z.object({}),
      execute: async () => 'must not be offered',
    });
    const visibleTools: string[][] = [];
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async options => {
        visibleTools.push((options.tools ?? []).map(tool => tool.name));
        callCount++;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            callCount === 1
              ? toolCallStream('approval-call', 'approvalTool', '{}')
              : textStream(['resumed after restart']),
        };
      },
    });
    const createAgent = () =>
      new Agent({
        id: 'replacement-rehydrated-resume-agent',
        name: 'replacement-rehydrated-resume-agent',
        instructions: 'test replacement rehydrated resume',
        model,
      });
    const storage = new InMemoryStore();
    const harness = new Harness({
      agents: { default: createAgent() } as any,
      storage,
      modes: [
        {
          id: 'default',
          agentId: 'default',
          tools: { approvalTool: createApprovalTool(admittedExecute) },
          harnessBuiltins: 'exclude' as const,
        },
      ],
      defaultModeId: 'default',
    });
    let rehydratedHarness: Harness | undefined;

    try {
      const session = await harness.session({ resourceId: 'replacement-rehydrated-user', threadId: { fresh: true } });
      const suspended = (await session.message({ content: 'run approval tool' })) as any;
      expect(suspended.finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume?.toolSurfaceFence).toEqual(['approvalTool']);

      const threadId = session.threadId;
      await harness.shutdown();
      rehydratedHarness = new Harness({
        agents: { default: createAgent() } as any,
        storage,
        modes: [
          {
            id: 'default',
            agentId: 'default',
            tools: { approvalTool: createApprovalTool(restartedExecute), laterTool },
            harnessBuiltins: 'exclude' as const,
          },
        ],
        defaultModeId: 'default',
      });
      const rehydrated = await rehydratedHarness.session({ resourceId: 'replacement-rehydrated-user', threadId });

      const resumed = (await rehydrated.respondToToolApproval({ approved: true })) as any;

      expect(resumed.text).toBe('resumed after restart');
      expect(restartedExecute).toHaveBeenCalledOnce();
      expect(admittedExecute).not.toHaveBeenCalled();
      expect(visibleTools).toEqual([['approvalTool'], ['approvalTool']]);
      expect(rehydrated.getRecord().pendingResume).toBeUndefined();
    } finally {
      await rehydratedHarness?.shutdown();
      await harness.shutdown();
    }
  });

  it('denies a rehydrated replacement run whose mode rebuilds fresh tools under a provider-renamed key', async () => {
    const executions = vi.fn(async () => 'must not run');
    const searchTool = () =>
      createTool({
        id: 'papers.search',
        description: 'replacement approval tool with a dotted key',
        inputSchema: z.object({}),
        requireApproval: true,
        execute: executions,
      });
    const visibleTools: string[][] = [];
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async options => {
        visibleTools.push((options.tools ?? []).map(tool => tool.name));
        callCount++;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            callCount === 1
              ? toolCallStream('search-call', 'papers_search', '{}')
              : textStream(['denied after restart']),
        };
      },
    });
    const createAgent = () =>
      new Agent({
        id: 'replacement-rehydrated-deny-agent',
        name: 'replacement-rehydrated-deny-agent',
        instructions: 'test replacement rehydrated deny',
        model,
      });
    const createHarness = () =>
      new Harness({
        agents: { default: createAgent() } as any,
        storage,
        modes: [
          {
            id: 'default',
            agentId: 'default',
            tools: { 'papers.search': searchTool() },
            harnessBuiltins: 'exclude' as const,
          },
        ],
        defaultModeId: 'default',
      });
    const storage = new InMemoryStore();
    const harness = createHarness();
    let rehydratedHarness: Harness | undefined;

    try {
      const session = await harness.session({ resourceId: 'replacement-deny-user', threadId: { fresh: true } });
      const suspended = (await session.message({ content: 'search papers' })) as any;
      expect(suspended.finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume?.toolSurfaceFence).toEqual(['papers_search']);

      const threadId = session.threadId;
      await harness.shutdown();
      rehydratedHarness = createHarness();
      const rehydrated = await rehydratedHarness.session({ resourceId: 'replacement-deny-user', threadId });

      const resumed = (await rehydrated.respondToToolApproval({ approved: false })) as any;

      expect(resumed.text).toBe('denied after restart');
      expect(executions).not.toHaveBeenCalled();
      expect(visibleTools).toEqual([['papers_search'], ['papers_search']]);
      expect(rehydrated.getRecord().pendingResume).toBeUndefined();
    } finally {
      await rehydratedHarness?.shutdown();
      await harness.shutdown();
    }
  });

  it('fails closed after rehydration when the admitted surface used per-call tools, including one shadowing a mode tool', async () => {
    const ephemeralExecute = vi.fn(async () => 'must not run');
    const shadowExecute = vi.fn(async () => 'must not run');
    const modeExecute = vi.fn(async () => 'must not run');
    const ephemeralApproval = createTool({
      id: 'ephemeralApproval',
      description: 'per-call approval tool',
      inputSchema: z.object({}),
      requireApproval: true,
      execute: ephemeralExecute,
    });
    const baseTool = createTool({
      id: 'baseTool',
      description: 'registered mode tool',
      inputSchema: z.object({}),
      execute: modeExecute,
    });
    const shadowingBaseTool = createTool({
      id: 'baseTool',
      description: 'per-call tool shadowing the registered name',
      inputSchema: z.object({}),
      requireApproval: true,
      execute: shadowExecute,
    });
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: toolCallStream('shadow-call', 'baseTool', '{}'),
      }),
    });
    const agent = new Agent({
      id: 'replacement-registry-loss-agent',
      name: 'replacement-registry-loss-agent',
      instructions: 'test replacement registry loss',
      model,
    });
    const storage = new InMemoryStore();
    const modes = [{ id: 'default', agentId: 'default', tools: { baseTool }, harnessBuiltins: 'exclude' as const }];
    const harness = new Harness({ agents: { default: agent } as any, storage, modes, defaultModeId: 'default' });
    let rehydratedHarness: Harness | undefined;

    try {
      const session = await harness.session({ resourceId: 'replacement-loss-user', threadId: { fresh: true } });
      const suspended = (await session.message({
        content: 'run ephemeral approval tool',
        additionalTools: { baseTool: shadowingBaseTool, ephemeralApproval },
      })) as any;
      expect(suspended.finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume?.toolSurfaceFence).toEqual(['baseTool', 'ephemeralApproval']);

      const threadId = session.threadId;
      await harness.shutdown();
      rehydratedHarness = new Harness({ agents: { default: agent } as any, storage, modes, defaultModeId: 'default' });
      const rehydrated = await rehydratedHarness.session({ resourceId: 'replacement-loss-user', threadId });

      await expect(rehydrated.respondToToolApproval({ approved: true })).rejects.toThrow(
        /admitted with tools passed only for that call: baseTool, ephemeralApproval/,
      );
      expect(shadowExecute).not.toHaveBeenCalled();
      expect(modeExecute).not.toHaveBeenCalled();
      expect(ephemeralExecute).not.toHaveBeenCalled();
      expect(rehydrated.getRecord().pendingResume?.resumedAt).toBeUndefined();
    } finally {
      await rehydratedHarness?.shutdown();
      await harness.shutdown();
    }
  });

  it('keeps the fence and per-call names when a warm resume suspends again, so a cold resume still refuses', async () => {
    const modeExecute = vi.fn(async () => 'mode approval ran');
    const ephemeralExecute = vi.fn(async () => 'must not run');
    const modeApproval = createTool({
      id: 'modeApproval',
      description: 'registered approval tool',
      inputSchema: z.object({}),
      requireApproval: true,
      execute: modeExecute,
    });
    const ephemeralApproval = createTool({
      id: 'ephemeralApproval',
      description: 'per-call approval tool',
      inputSchema: z.object({}),
      requireApproval: true,
      execute: ephemeralExecute,
    });
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            callCount === 1
              ? toolCallStream('mode-call', 'modeApproval', '{}')
              : callCount === 2
                ? toolCallStream('ephemeral-call', 'ephemeralApproval', '{}')
                : textStream(['must not finish']),
        };
      },
    });
    const createHarness = () =>
      new Harness({
        agents: {
          default: new Agent({
            id: 'replacement-warm-resuspend-agent',
            name: 'replacement-warm-resuspend-agent',
            instructions: 'test replacement warm re-suspension',
            model,
          }),
        } as any,
        storage,
        modes: [{ id: 'default', agentId: 'default', tools: { modeApproval }, harnessBuiltins: 'exclude' as const }],
        defaultModeId: 'default',
      });
    const storage = new InMemoryStore();
    const harness = createHarness();
    let rehydratedHarness: Harness | undefined;

    try {
      const session = await harness.session({ resourceId: 'replacement-warm-user', threadId: { fresh: true } });
      const suspended = (await session.message({
        content: 'run both approvals',
        additionalTools: { ephemeralApproval },
      })) as any;
      expect(suspended.finishReason).toBe('suspended');
      const admitted = session.getRecord().pendingResume?.toolSurfaceFence;
      expect([...(admitted ?? [])].sort()).toEqual(['ephemeralApproval', 'modeApproval']);

      const resuspended = (await session.respondToToolApproval({ approved: true })) as any;
      expect(resuspended.finishReason).toBe('suspended');
      expect(modeExecute).toHaveBeenCalledOnce();
      expect(session.getRecord().pendingResume?.toolCallId).toBe('ephemeral-call');
      expect(session.getRecord().pendingResume?.toolSurfaceFence).toEqual(admitted);
      expect(session.getRecord().pendingResume?.toolSurfaceCallToolNames).toEqual(['ephemeralApproval']);

      const threadId = session.threadId;
      await harness.shutdown();
      rehydratedHarness = createHarness();
      const rehydrated = await rehydratedHarness.session({ resourceId: 'replacement-warm-user', threadId });

      await expect(rehydrated.respondToToolApproval({ approved: true })).rejects.toThrow(
        /admitted with tools passed only for that call: ephemeralApproval/,
      );
      expect(ephemeralExecute).not.toHaveBeenCalled();
    } finally {
      await rehydratedHarness?.shutdown();
      await harness.shutdown();
    }
  });

  it('keeps the fence when a cold resume suspends again, and caps the next warm resume to it', async () => {
    const firstExecute = vi.fn(async () => 'first ran');
    const secondExecute = vi.fn(async () => 'second ran');
    const approvalTool = (id: string, execute: () => Promise<string>) =>
      createTool({ id, description: `${id} approval`, inputSchema: z.object({}), requireApproval: true, execute });
    const laterTool = createTool({
      id: 'laterTool',
      description: 'registered only after the first restart',
      inputSchema: z.object({}),
      execute: async () => 'must not be offered',
    });
    const visibleTools: string[][] = [];
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async options => {
        visibleTools.push((options.tools ?? []).map(tool => tool.name));
        callCount++;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            callCount === 1
              ? toolCallStream('first-call', 'firstApproval', '{}')
              : callCount === 2
                ? toolCallStream('second-call', 'secondApproval', '{}')
                : textStream(['done after a restart']),
        };
      },
    });
    const storage = new InMemoryStore();
    const createHarness = (extra: Record<string, unknown> = {}) =>
      new Harness({
        agents: {
          default: new Agent({
            id: 'replacement-cold-resuspend-agent',
            name: 'replacement-cold-resuspend-agent',
            instructions: 'test replacement cold re-suspension',
            model,
          }),
        } as any,
        storage,
        modes: [
          {
            id: 'default',
            agentId: 'default',
            tools: {
              firstApproval: approvalTool('firstApproval', firstExecute),
              secondApproval: approvalTool('secondApproval', secondExecute),
              ...extra,
            } as any,
            harnessBuiltins: 'exclude' as const,
          },
        ],
        defaultModeId: 'default',
      });
    const harnesses = [createHarness()];

    try {
      const session = await harnesses[0]!.session({ resourceId: 'replacement-cold-user', threadId: { fresh: true } });
      const suspended = (await session.message({ content: 'run both approvals' })) as any;
      expect(suspended.finishReason).toBe('suspended');
      const admitted = session.getRecord().pendingResume?.toolSurfaceFence;
      expect([...(admitted ?? [])].sort()).toEqual(['firstApproval', 'secondApproval']);
      const threadId = session.threadId;

      await harnesses[0]!.shutdown();
      harnesses.push(createHarness({ laterTool }));
      const afterFirstRestart = await harnesses[1]!.session({ resourceId: 'replacement-cold-user', threadId });
      const resuspended = (await afterFirstRestart.respondToToolApproval({ approved: true })) as any;
      expect(resuspended.finishReason).toBe('suspended');
      expect(firstExecute).toHaveBeenCalledOnce();
      expect(afterFirstRestart.getRecord().pendingResume?.toolCallId).toBe('second-call');
      expect(afterFirstRestart.getRecord().pendingResume?.toolSurfaceFence).toEqual(admitted);

      // Warm resume of the re-suspended run: it retains the capped surface, not laterTool.
      const resumed = (await afterFirstRestart.respondToToolApproval({ approved: true })) as any;

      expect(resumed.text).toBe('done after a restart');
      expect(secondExecute).toHaveBeenCalledOnce();
      expect(visibleTools).toHaveLength(3);
      for (const names of visibleTools) expect([...names].sort()).toEqual(['firstApproval', 'secondApproval']);
      expect(afterFirstRestart.getRecord().pendingResume).toBeUndefined();
    } finally {
      for (const harness of harnesses) await harness.shutdown();
    }
  });
});

// ===========================================================================
// PF-7749 — built-in interaction tools pre-register with the run's id
// ===========================================================================

describe('Harness v1 real-agent E2E — built-in tools read ctx.agent.runId', () => {
  // A pre-registered pending keeps the tool-supplied item id (the tool call
  // id); a pending captured only from the suspended output is keyed
  // `<kind>:<toolCallId>`. The item id therefore shows whether the tool
  // reached the Harness registration with the agent run id.
  async function sessionWith(toolName: 'ask_user' | 'submit_plan', toolCallId: string, inputJson: string) {
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: ++callCount === 1 ? toolCallStream(toolCallId, toolName, inputJson) : textStream(['resumed']),
      }),
    });
    const agent = new Agent({ id: 'default', name: 'default', instructions: `call ${toolName}`, model });
    const harness = new Harness({
      agents: { default: agent } as any,
      storage: new InMemoryStore(),
      modes: [
        {
          id: 'default',
          agentId: 'default',
          tools: toolName === 'ask_user' ? { ask_user: askUser } : { submit_plan: submitPlan },
          harnessBuiltins: 'exclude',
        },
      ],
      defaultModeId: 'default',
    });
    const session = await harness.session({ resourceId: `${toolName}-run-id-user`, threadId: { fresh: true } });
    const events: HarnessEvent[] = [];
    session.subscribe(event => events.push(event));
    return { harness, session, events };
  }

  async function suspendOn(toolName: 'ask_user' | 'submit_plan', toolCallId: string, inputJson: string) {
    const { harness, session, events } = await sessionWith(toolName, toolCallId, inputJson);
    const suspended = (await session.message({ content: `use ${toolName}` })) as any;
    const agentStart = events.find(event => event.type === 'agent_start') as { runId: string } | undefined;
    return { harness, session, events, suspended, runId: agentStart?.runId };
  }

  // A signal-origin run that parks on a pre-registered interaction settles its
  // signal only when the parked pending still names the originating signal.
  async function expectSignalSettlesAfterResponse(
    toolName: 'ask_user' | 'submit_plan',
    toolCallId: string,
    inputJson: string,
    respond: (session: Awaited<ReturnType<typeof sessionWith>>['session']) => Promise<unknown>,
  ) {
    const { harness, session, events } = await sessionWith(toolName, toolCallId, inputJson);
    try {
      const handle = await session.signal({ content: `use ${toolName}` });
      const suspended = (await handle.result) as any;
      expect(suspended.finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume).toMatchObject({ itemId: toolCallId, originSignalId: handle.id });

      await respond(session);

      await waitFor(() => events.some(event => event.type === 'signal_completed'), 'signal_completed');
      expect(events.filter(event => event.type === 'signal_completed')).toEqual([
        expect.objectContaining({ signalId: handle.id, runId: suspended.runId }),
      ]);
      const lookup = await session.lookupMessageResult(handle.id);
      expect(lookup && 'status' in lookup ? lookup.status : null).toBe('completed');
    } finally {
      await harness.shutdown();
    }
  }

  it('a signal-origin ask_user settles its signal after the answer', async () => {
    await expectSignalSettlesAfterResponse(
      'ask_user',
      'signal-question-call',
      JSON.stringify({ question: 'Continue?' }),
      session => session.respondToQuestion({ answer: 'yes' }),
    );
  });

  it('a signal-origin submit_plan settles its signal after the approval', async () => {
    await expectSignalSettlesAfterResponse(
      'submit_plan',
      'signal-plan-call',
      JSON.stringify({ plan: '1. Do the thing.' }),
      session => session.respondToPlanApproval({ approved: true }),
    );
  });

  it('ask_user registers its question with the active run id', async () => {
    const { harness, session, events, suspended, runId } = await suspendOn(
      'ask_user',
      'question-run-id-call',
      JSON.stringify({ question: 'Continue?' }),
    );
    try {
      expect(suspended.finishReason).toBe('suspended');
      expect(runId).toBe(suspended.runId);
      expect(session.getRecord().pendingResume).toMatchObject({
        kind: 'question',
        itemId: 'question-run-id-call',
        runId,
        toolCallId: 'question-run-id-call',
      });
      expect(events.filter(event => event.type === 'question_pending')).toEqual([
        expect.objectContaining({ itemId: 'question-run-id-call', runId }),
      ]);
    } finally {
      await harness.shutdown();
    }
  });

  it('submit_plan registers its plan approval with the active run id', async () => {
    const { harness, session, events, suspended, runId } = await suspendOn(
      'submit_plan',
      'plan-run-id-call',
      JSON.stringify({ title: 'Plan', plan: '1. Do the thing.' }),
    );
    try {
      expect(suspended.finishReason).toBe('suspended');
      expect(runId).toBe(suspended.runId);
      expect(session.getRecord().pendingResume).toMatchObject({
        kind: 'plan-approval',
        itemId: 'plan-run-id-call',
        runId,
        toolCallId: 'plan-run-id-call',
      });
      expect(events.filter(event => event.type === 'plan_approval_required')).toEqual([
        expect.objectContaining({ itemId: 'plan-run-id-call', runId }),
      ]);
    } finally {
      await harness.shutdown();
    }
  });
});

describe('Harness v1 real-agent E2E — interaction pre-registration stays with the run that owns it', () => {
  const question = { question: 'Continue?' };
  const plan = { plan: '1. Do the thing.' };

  /** One provider step that calls every listed tool, in order. */
  function toolCallsStream(...toolCalls: Array<[toolCallId: string, toolName: string, input: unknown]>) {
    return convertArrayToReadableStream([
      { type: 'stream-start', warnings: [] },
      { type: 'response-metadata', id: 'id-tools', modelId: 'mock-model-id', timestamp: new Date(0) },
      ...toolCalls.map(([toolCallId, toolName, input]) => ({
        type: 'tool-call',
        toolCallId,
        toolName,
        input: JSON.stringify(input),
        providerExecuted: false,
      })),
      { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
    ]);
  }

  /** A mock model that plays `steps` in order, one per provider call. */
  function scriptedModel(steps: Array<() => ReadableStream<any>>) {
    let call = 0;
    return new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: (steps[call++] ?? (() => textStream(['unexpected step'])))(),
      }),
    });
  }

  async function harnessSession(
    steps: Array<() => ReadableStream<any>>,
    tools: Record<string, any> = { ask_user: askUser, submit_plan: submitPlan },
  ) {
    const agent = new Agent({ id: 'default', name: 'default', instructions: 'ask', model: scriptedModel(steps) });
    const harness = new Harness({
      agents: { default: agent } as any,
      storage: new InMemoryStore(),
      modes: [{ id: 'default', agentId: 'default', tools, harnessBuiltins: 'exclude' }],
      defaultModeId: 'default',
    });
    const session = await harness.session({ resourceId: 'pre-registration-user', threadId: { fresh: true } });
    const events: HarnessEvent[] = [];
    session.subscribe(event => events.push(event));
    return { harness, session, events };
  }

  const pendingCall = (session: { getRecord(): { pendingResume?: { kind: string; toolCallId: string } } }) => {
    const pending = session.getRecord().pendingResume;
    return pending && { kind: pending.kind, toolCallId: pending.toolCallId };
  };
  const failedToolEnds = (events: HarnessEvent[]) =>
    events.filter(event => event.type === 'tool_end' && (event as { isError?: boolean }).isError);

  it('a resumed run that asks again parks the second question', async () => {
    const { harness, session, events } = await harnessSession([
      () => toolCallsStream(['q1', 'ask_user', question]),
      () => toolCallsStream(['q2', 'ask_user', question]),
      () => textStream(['done']),
    ]);
    try {
      expect(((await session.message({ content: 'ask twice' })) as any).finishReason).toBe('suspended');
      expect(((await session.respondToQuestion({ answer: 'yes' })) as any).finishReason).toBe('suspended');
      expect(pendingCall(session)).toEqual({ kind: 'question', toolCallId: 'q2' });
      expect(((await session.respondToQuestion({ answer: 'yes' })) as any).text).toBe('done');
      expect(failedToolEnds(events)).toEqual([]);
    } finally {
      await harness.shutdown();
    }
  });

  describe('askUserTool answered through the session', () => {
    const toolEndOutput = (events: HarnessEvent[], toolCallId: string) =>
      (events.find(event => event.type === 'tool_end' && event.toolCallId === toolCallId) as { output?: unknown })
        ?.output;

    it.each([
      ['a free-text answer', { question: 'Which colour?' }, 'Blue', 'User answered: Blue'],
      [
        'a multi-select answer',
        {
          question: 'Which ones?',
          options: [{ label: 'A' }, { label: 'B' }, { label: 'C' }],
          selectionMode: 'multi_select',
        },
        ['A', 'C'],
        'User answered: A, C',
      ],
    ])('resumes with %s', async (_label, input, answer, content) => {
      const { harness, session, events } = await harnessSession(
        [() => toolCallsStream(['q1', 'ask_user', input]), () => textStream(['done'])],
        { ask_user: askUserTool },
      );
      try {
        expect(((await session.message({ content: 'ask' })) as any).finishReason).toBe('suspended');
        expect(pendingCall(session)).toEqual({ kind: 'question', toolCallId: 'q1' });
        expect(((await session.respondToQuestion({ answer })) as any).text).toBe('done');
        expect(toolEndOutput(events, 'q1')).toEqual({ content, isError: false });
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        await harness.shutdown();
      }
    });

    it('refuses an answer that is neither text nor a list of labels and keeps the question open', async () => {
      const { harness, session, events } = await harnessSession(
        [() => toolCallsStream(['q1', 'ask_user', { question: 'Which colour?' }]), () => textStream(['done'])],
        { ask_user: askUserTool },
      );
      try {
        expect(((await session.message({ content: 'ask' })) as any).finishReason).toBe('suspended');
        await expect(session.respondToQuestion({ answer: 42 })).rejects.toMatchObject({
          cause: expect.objectContaining({ message: expect.stringMatching(/does not match the resumeSchema/) }),
        });
        expect(pendingCall(session)).toEqual({ kind: 'question', toolCallId: 'q1' });
        expect(toolEndOutput(events, 'q1')).toBeUndefined();
        expect(((await session.respondToQuestion({ answer: 'Blue' })) as any).text).toBe('done');
        expect(toolEndOutput(events, 'q1')).toEqual({ content: 'User answered: Blue', isError: false });
      } finally {
        await harness.shutdown();
      }
    });
  });

  it('a resumed run that submits a plan parks the plan approval', async () => {
    const { harness, session, events } = await harnessSession([
      () => toolCallsStream(['q1', 'ask_user', question]),
      () => toolCallsStream(['p2', 'submit_plan', plan]),
      () => textStream(['done']),
    ]);
    try {
      expect(((await session.message({ content: 'ask, then plan' })) as any).finishReason).toBe('suspended');
      expect(((await session.respondToQuestion({ answer: 'yes' })) as any).finishReason).toBe('suspended');
      expect(pendingCall(session)).toEqual({ kind: 'plan-approval', toolCallId: 'p2' });
      expect(((await session.respondToPlanApproval({ approved: true })) as any).text).toBe('done');
      expect(failedToolEnds(events)).toEqual([]);
    } finally {
      await harness.shutdown();
    }
  });

  it('a run resumed from a tool approval parks the question it asks next', async () => {
    const approveMe = createTool({
      id: 'approveMe',
      description: 'needs approval',
      inputSchema: z.object({}),
      requireApproval: true,
      execute: async () => ({ ok: true }),
    });
    const { harness, session, events } = await harnessSession(
      [
        () => toolCallsStream(['a1', 'approveMe', {}]),
        () => toolCallsStream(['q2', 'ask_user', question]),
        () => textStream(['done']),
      ],
      { ask_user: askUser, approveMe },
    );
    try {
      expect(((await session.message({ content: 'approve, then ask' })) as any).finishReason).toBe('suspended');
      expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
      expect(pendingCall(session)).toEqual({ kind: 'question', toolCallId: 'q2' });
      expect(((await session.respondToQuestion({ answer: 'yes' })) as any).text).toBe('done');
      expect(failedToolEnds(events)).toEqual([]);
    } finally {
      await harness.shutdown();
    }
  });

  it('two questions asked in one step are parked one after the other', async () => {
    const { harness, session, events } = await harnessSession([
      () => toolCallsStream(['q1', 'ask_user', question], ['q2', 'ask_user', { question: 'And then?' }]),
      () => textStream(['done']),
    ]);
    try {
      expect(((await session.message({ content: 'ask both' })) as any).finishReason).toBe('suspended');
      expect(pendingCall(session)).toEqual({ kind: 'question', toolCallId: 'q1' });
      expect(((await session.respondToQuestion({ answer: 'yes' })) as any).finishReason).toBe('suspended');
      expect(pendingCall(session)).toEqual({ kind: 'question', toolCallId: 'q2' });
      expect(((await session.respondToQuestion({ answer: 'yes' })) as any).text).toBe('done');
      expect(failedToolEnds(events)).toEqual([]);
    } finally {
      await harness.shutdown();
    }
  });

  it('a question and a plan in one step are parked one after the other', async () => {
    const { harness, session, events } = await harnessSession([
      () => toolCallsStream(['q1', 'ask_user', question], ['p2', 'submit_plan', plan]),
      () => textStream(['done']),
    ]);
    try {
      expect(((await session.message({ content: 'ask and plan' })) as any).finishReason).toBe('suspended');
      expect(pendingCall(session)).toEqual({ kind: 'question', toolCallId: 'q1' });
      expect(((await session.respondToQuestion({ answer: 'yes' })) as any).finishReason).toBe('suspended');
      expect(pendingCall(session)).toEqual({ kind: 'plan-approval', toolCallId: 'p2' });
      expect(((await session.respondToPlanApproval({ approved: true })) as any).text).toBe('done');
      expect(failedToolEnds(events)).toEqual([]);
    } finally {
      await harness.shutdown();
    }
  });

  it('a question from an agent-as-tool child is not registered on the parent session', async () => {
    const child = new Agent({
      id: 'child',
      name: 'child',
      description: 'asks the user',
      instructions: 'ask',
      model: scriptedModel([
        () => toolCallsStream(['child-q', 'ask_user', question]),
        () => textStream(['child done']),
      ]),
      tools: { ask_user: askUser },
    });
    const parent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'delegate',
      model: scriptedModel([
        () => toolCallsStream(['parent-call', 'agent-child', { prompt: 'ask the user' }]),
        () => textStream(['parent done']),
      ]),
      agents: { child },
    });
    const harness = new Harness({
      agents: { default: parent } as any,
      storage: new InMemoryStore(),
      modes: [{ id: 'default', agentId: 'default', harnessBuiltins: 'exclude' }],
      defaultModeId: 'default',
    });
    try {
      const session = await harness.session({ resourceId: 'agent-tool-user', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      const suspended = (await session.message({ content: 'delegate' })) as any;

      expect(suspended.finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume).toMatchObject({
        kind: 'tool-suspension',
        runId: suspended.runId,
        toolCallId: 'parent-call',
      });
      expect(
        events
          .filter(event => event.type === 'question_pending' || event.type === 'tool_suspension_required')
          .map(event => [event.type, (event as { toolCallId: string }).toolCallId]),
      ).toEqual([['tool_suspension_required', 'parent-call']]);
    } finally {
      await harness.shutdown();
    }
  });

  it('keeps the queued origin and the plan-mode transition on a pre-registered pending', async () => {
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'plan',
      model: scriptedModel([() => toolCallsStream(['p1', 'submit_plan', plan]), () => textStream(['built'])]),
    });
    const harness = new Harness({
      agents: { default: agent } as any,
      storage: new InMemoryStore(),
      modes: [
        {
          id: 'plan',
          agentId: 'default',
          tools: { submit_plan: submitPlan },
          harnessBuiltins: 'exclude',
          transitionsTo: 'build',
        },
        { id: 'build', agentId: 'default', harnessBuiltins: 'exclude' },
      ],
      defaultModeId: 'plan',
    });
    try {
      const session = await harness.session({ resourceId: 'queued-plan-user', threadId: { fresh: true } });
      const queued = session.queue({ content: 'plan it' });
      await waitFor(() => session.getRecord().pendingResume !== undefined, 'queued plan approval');

      expect(session.getRecord().pendingResume).toMatchObject({
        kind: 'plan-approval',
        itemId: 'p1',
        queuedItemId: expect.any(String),
        transitionModeId: 'build',
      });
      await session.respondToPlanApproval({ approved: true });
      expect(((await queued) as any).text).toBe('built');
      expect(session.getCurrentModeId()).toBe('build');
    } finally {
      await harness.shutdown();
    }
  });

  it('a delegated child session registers its question on its own run', async () => {
    const child = new Agent({
      id: 'child-agent',
      name: 'child-agent',
      instructions: 'ask',
      model: scriptedModel([
        () => toolCallsStream(['child-q', 'ask_user', question]),
        () => textStream(['child done']),
      ]),
    });
    const harness = new Harness({
      agents: { 'child-agent': child } as any,
      storage: new InMemoryStore(),
      modes: [{ id: 'default', agentId: 'child-agent', tools: { ask_user: askUser }, harnessBuiltins: 'exclude' }],
      defaultModeId: 'default',
      subagents: { types: { asker: { agentId: 'child-agent', description: 'asks the user' } } },
    });
    try {
      const session = await harness.session({
        resourceId: 'child-user',
        threadId: { fresh: true },
        subagentTypeId: 'asker',
      });
      const suspended = (await session.message({ content: 'ask' })) as any;
      expect(session.getRecord().pendingResume).toMatchObject({ itemId: 'child-q', runId: suspended.runId });
      expect(((await session.respondToQuestion({ answer: 'yes' })) as any).text).toBe('child done');
    } finally {
      await harness.shutdown();
    }
  });

  it('settles the first signal when a concurrent idle signal joins the run that asks', async () => {
    const harness = new Harness({
      agents: {
        default: new Agent({
          id: 'default',
          name: 'default',
          instructions: 'ask',
          model: scriptedModel([() => toolCallsStream(['q1', 'ask_user', question]), () => textStream(['answered'])]),
          tools: { ask_user: askUser },
        }),
      } as any,
      storage: new InMemoryStore(),
      modes: [{ id: 'default', agentId: 'default', harnessBuiltins: 'exclude' }],
      defaultModeId: 'default',
    });
    try {
      const session = await harness.session({ resourceId: 'concurrent-signal-user', threadId: { fresh: true } });
      const [first, second] = await Promise.all([
        session.signal({ content: 'first' }),
        session.signal({ content: 'second' }),
      ]);
      expect(second.id).not.toBe(first.id);
      expect(second.runId).toBe(first.runId);

      await waitFor(() => session.getRecord().pendingResume !== undefined, 'pre-registered question');
      expect(session.getRecord().pendingResume?.originSignalId).toBe(first.id);

      await session.respondToQuestion({ answer: 'yes' });
      await vi.waitFor(async () => {
        const lookup = await session.lookupMessageResult(first.id);
        expect(lookup && 'status' in lookup ? lookup.status : null).toBe('completed');
      });
    } finally {
      await harness.shutdown();
    }
  });

  describe('when the owning process dies', () => {
    /**
     * Two Harness instances over one store. The first is abandoned without a
     * shutdown, as a crash would leave it; its session lease is then expired so
     * the second instance adopts the session.
     */
    function sharedStore() {
      const storage = new InMemoryStore();
      const db = new InMemoryDB();
      const sessionStorage = new InMemoryHarness({ db });
      const harnessWith = (askTool: any, steps: Array<() => ReadableStream<any>>, pubsub?: PubSub) => {
        const agent = new Agent({
          id: 'default',
          name: 'default',
          instructions: 'ask',
          model: scriptedModel(steps),
          tools: { ask_user: askTool },
        });
        return new Harness({
          ...(pubsub === undefined
            ? { agents: { default: agent } as any, storage }
            : { mastra: new Mastra({ agents: { default: agent }, storage, pubsub }) }),
          modes: [{ id: 'default', agentId: 'default', harnessBuiltins: 'exclude' }],
          defaultModeId: 'default',
          sessions: { storage: sessionStorage },
        });
      };
      const crash = () => {
        for (const [key, row] of db.harnessSessions) {
          db.harnessSessions.set(key, { ...row, leaseExpiresAt: Date.now() - 60_000 });
        }
      };
      return { harnessWith, crash, db, storage };
    }

    it('releases a question registered by a run that never suspended', async () => {
      const { harnessWith, crash } = sharedStore();
      // The real ask_user registers its question, then the process dies before
      // the tool's suspension is reached.
      const askThenDie = createTool({
        id: 'ask_user',
        description: 'ask the user',
        inputSchema: z.object({ question: z.string() }),
        execute: async (input, ctx: any) =>
          askUser.execute!(input as any, { ...ctx, agent: { ...ctx.agent, suspend: () => new Promise(() => {}) } }),
      });
      const first = harnessWith(askThenDie, [() => toolCallsStream(['q1', 'ask_user', question])]);
      const second = harnessWith(askUser, [() => textStream(['after restart'])]);
      try {
        const session = await first.session({ resourceId: 'crash-user', threadId: { fresh: true } });
        void session.message({ content: 'ask' }).catch(() => undefined);
        await waitFor(() => session.getRecord().pendingResume !== undefined, 'pre-registered question');
        crash();

        const adopted = await second.session({ resourceId: 'crash-user', threadId: session.threadId });
        expect(adopted.getRecord().pendingResume).toBeUndefined();
      } finally {
        await second.shutdown();
      }
    });

    it('releases a sandbox-access request registered by a run that never suspended', async () => {
      const { harnessWith, crash } = sharedStore();
      // A tool registers a sandbox-access request through the harness slot,
      // then the process dies before the tool suspends.
      const requestThenDie = createTool({
        id: 'ask_user',
        description: 'request sandbox access',
        inputSchema: z.object({ question: z.string() }),
        execute: async (_input, ctx: any) => {
          await ctx.requestContext.get('harness').registerSandboxAccess({
            requestId: 's1',
            semanticType: 'command',
            runId: ctx.agent.runId,
            toolCallId: ctx.agent.toolCallId,
          });
          return new Promise(() => {});
        },
      });
      const first = harnessWith(requestThenDie, [() => toolCallsStream(['s1', 'ask_user', question])]);
      const second = harnessWith(askUser, [() => textStream(['after restart'])]);
      try {
        const session = await first.session({ resourceId: 'sandbox-crash-user', threadId: { fresh: true } });
        void session.message({ content: 'run it' }).catch(() => undefined);
        await waitFor(() => session.getRecord().pendingResume?.kind === 'sandbox-access', 'registered sandbox access');
        crash();

        const adopted = await second.session({ resourceId: 'sandbox-crash-user', threadId: session.threadId });
        expect(adopted.getRecord().pendingResume).toBeUndefined();
      } finally {
        await second.shutdown();
      }
    });

    it('leaves a question whose expiry was already claimed to the expiry settlement', async () => {
      const { harnessWith, crash, db } = sharedStore();
      const askThenDie = createTool({
        id: 'ask_user',
        description: 'ask the user',
        inputSchema: z.object({ question: z.string() }),
        execute: async (input, ctx: any) =>
          askUser.execute!(input as any, { ...ctx, agent: { ...ctx.agent, suspend: () => new Promise(() => {}) } }),
      });
      const first = harnessWith(askThenDie, [() => toolCallsStream(['q1', 'ask_user', question])]);
      const second = harnessWith(askUser, [() => textStream(['after restart'])]);
      try {
        const session = await first.session({ resourceId: 'claimed-expiry-user', threadId: { fresh: true } });
        void session.message({ content: 'ask' }).catch(() => undefined);
        await waitFor(() => session.getRecord().pendingResume !== undefined, 'pre-registered question');
        // The first owner had claimed the question's expiry when it died.
        const now = Date.now();
        for (const [key, row] of db.harnessSessions) {
          if (row.pendingResume === undefined) continue;
          db.harnessSessions.set(key, {
            ...row,
            pendingResume: {
              ...row.pendingResume,
              requestedAt: now - 120_000,
              expiresAt: now - 60_000,
              expiryStartedAt: now - 30_000,
            },
          });
        }
        crash();

        const adopted = await second.session({ resourceId: 'claimed-expiry-user', threadId: session.threadId });
        await waitFor(() => adopted.getRecord().pendingResume === undefined, 'expiry settled');
        expect(Object.values(adopted.getRecord().expiredPendingInteractions ?? {})).toEqual([
          expect.objectContaining({
            itemId: 'q1',
            kind: 'question',
            error: expect.objectContaining({ code: 'harness.pending_interaction_expired' }),
          }),
        ]);
      } finally {
        await second.shutdown();
      }
    });

    it('settles the signal that asked a question its run suspended on before the Harness captured it', async () => {
      const { harnessWith, crash, storage } = sharedStore();
      const first = harnessWith(
        askUser,
        [() => toolCallsStream(['q1', 'ask_user', question])],
        new UnsettledSuspendedPubSub(),
      );
      const second = harnessWith(askUser, [() => textStream(['answered after restart'])]);
      try {
        const session = await first.session({ resourceId: 'signal-crash-user', threadId: { fresh: true } });
        const handle = await session.signal({ content: 'ask' });
        // The first process is abandoned: its own result for this signal never
        // settles, and rejects when that process later loses the session.
        void handle.result.catch(() => undefined);
        await waitFor(() => session.getRecord().pendingResume !== undefined, 'pre-registered question');
        const runId = session.getRecord().pendingResume!.runId;
        const workflows = await storage.getStore('workflows');
        await vi.waitFor(async () => {
          const run = await workflows!.getWorkflowRunById({ workflowName: 'agentic-loop', runId });
          expect(typeof run?.snapshot === 'object' ? run.snapshot.status : undefined).toBe('suspended');
        });
        crash();

        const adopted = await second.session({ resourceId: 'signal-crash-user', threadId: session.threadId });
        expect(pendingCall(adopted)).toEqual({ kind: 'question', toolCallId: 'q1' });
        expect(((await adopted.respondToQuestion({ answer: 'yes' })) as any).text).toBe('answered after restart');
        await vi.waitFor(async () => {
          const lookup = await adopted.lookupMessageResult(handle.id);
          expect(lookup && 'status' in lookup ? lookup.status : null).toBe('completed');
        });
      } finally {
        await second.shutdown();
      }
    });

    it('keeps a question whose run is suspended and resumes it after adoption', async () => {
      const { harnessWith, crash } = sharedStore();
      const first = harnessWith(askUser, [() => toolCallsStream(['q1', 'ask_user', question])]);
      const second = harnessWith(askUser, [() => textStream(['answered after restart'])]);
      try {
        const session = await first.session({ resourceId: 'suspended-user', threadId: { fresh: true } });
        expect(((await session.message({ content: 'ask' })) as any).finishReason).toBe('suspended');
        crash();

        const adopted = await second.session({ resourceId: 'suspended-user', threadId: session.threadId });
        expect(pendingCall(adopted)).toEqual({ kind: 'question', toolCallId: 'q1' });
        expect(((await adopted.respondToQuestion({ answer: 'yes' })) as any).text).toBe('answered after restart');
      } finally {
        await second.shutdown();
      }
    });
  });
});

// ===========================================================================
// S3 — real approval suspend → respondToToolApproval → resume terminalizes
// ===========================================================================

describe('Harness v1 real-agent E2E — S3 approval suspend/resume', () => {
  it('parks and resumes an admitted streaming turn whose tool owns the review boundary', async () => {
    const appliedWrites: string[] = [];
    const reviewedWrite = createTool({
      id: 'reviewedWrite',
      description: 'write only after editable user review',
      inputSchema: z.object({ name: z.string() }),
      outputSchema: z.object({ applied: z.boolean(), name: z.string() }),
      suspendSchema: z.object({ name: z.string() }),
      resumeSchema: z.object({ approved: z.boolean() }),
      execute: async (input, ctx) => {
        const resumeData = ctx.agent?.resumeData as { approved: boolean } | undefined;
        if (resumeData === undefined) {
          if (!ctx.agent?.suspend) throw new Error('expected a Harness agent execution context');
          await ctx.agent.suspend({ name: input.name });
          return { applied: false, name: input.name };
        }
        if (resumeData.approved) appliedWrites.push(input.name);
        return { applied: resumeData.approved, name: input.name };
      },
    });
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            callCount === 1
              ? toolCallStream('reviewed-write-call', 'reviewedWrite', '{"name":"Reviewed draft"}')
              : textStream(['The reviewed write was applied.']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'Use reviewedWrite for the requested mutation.',
      model,
      tools: { reviewedWrite },
    });
    const harness = newHarness(agent);

    try {
      const session = await harness.session({ resourceId: 'u-reviewed-write', threadId: { fresh: true } });
      const output = await session.message({
        admissionId: 'reviewed-write-admission',
        content: 'Save the reviewed draft.',
        stream: true,
      });
      const suspended = await output.getFullOutput();

      expect(suspended.finishReason).toBe('suspended');
      await vi.waitFor(() => {
        expect(session.getRecord().pendingResume).toMatchObject({
          kind: 'tool-suspension',
          runId: suspended.runId,
          toolCallId: 'reviewed-write-call',
          toolName: 'reviewedWrite',
        });
      });
      expect(appliedWrites).toEqual([]);

      const resumed = (await session.respondToToolSuspension({
        resumeData: { approved: true },
      })) as any;
      expect(resumed.text).toBe('The reviewed write was applied.');
      expect(appliedWrites).toEqual(['Reviewed draft']);
      expect(session.getRecord().pendingResume).toBeUndefined();
    } finally {
      await harness.shutdown();
    }
  });

  it('rejects and leaves no resumable state when a suspended terminal event cannot be published', async () => {
    const approvalTool = createTool({
      id: 'failedSuspendApproval',
      description: 'approval with a rejected suspended terminal event',
      inputSchema: z.object({}),
      requireApproval: true,
      execute: async () => ({ approved: true }),
    });
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: toolCallStream('failed-suspend-call', 'failedSuspendApproval', '{}'),
      }),
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use failedSuspendApproval',
      model,
      tools: { failedSuspendApproval: approvalTool },
    });
    const pubsub = new DelayedDeliveryPubSub(0, 'run-suspended');
    const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
    const harness = new Harness({
      mastra,
      modes: [{ id: 'default', agentId: 'default' }],
      defaultModeId: 'default',
    });
    try {
      const session = await harness.session({ resourceId: 'u-suspend-failure', threadId: { fresh: true } });

      const rejection = await session.message({ content: 'request approval' }).then(
        () => undefined,
        error => error,
      );

      expect(rejection).toMatchObject({ name: 'HarnessExecutionError' });
      expect((rejection as { cause?: unknown }).cause).toBeInstanceOf(AgentThreadOutputDrainError);
      expect(((rejection as { cause: AgentThreadOutputDrainError }).cause as AgentThreadOutputDrainError).reason).toBe(
        'terminal-publish-failed',
      );
      expect(session.getRecord().pendingResume).toBeUndefined();
      expect(session.isBusy()).toBe(false);
    } finally {
      await harness.shutdown();
    }
  });

  it.each([
    ['run-completed', 1, 'terminal-publish-failed', undefined, 'before delivery'],
    ['run-registered', 2, 'registration-publish-failed', undefined, 'before delivery'],
    ['run-registered', 2, 'registration-publish-failed', 25, 'after partial delivery'],
  ] as const)(
    'terminalizes an executed resume before surfacing a %s publication failure %s',
    async (rejectedEventType, rejectedEventOccurrence, expectedReason, rejectAfterDeliveryDelayMs, _deliveryLabel) => {
      const execute = vi.fn(async () => ({ approved: true }));
      const approvalTool = createTool({
        id: 'failedCompletedTerminalApproval',
        description: 'approval whose resumed completion terminal cannot be published',
        inputSchema: z.object({}),
        requireApproval: true,
        execute,
      });
      let callCount = 0;
      const model = new MockLanguageModelV2({
        doStream: async () => {
          callCount++;
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream:
              callCount === 1
                ? toolCallStream('failed-completed-terminal-call', 'failedCompletedTerminalApproval', '{}')
                : textStream(['completed despite terminal publication failure']),
          };
        },
      });
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'use failedCompletedTerminalApproval',
        model,
        tools: { failedCompletedTerminalApproval: approvalTool },
      });
      const pubsub = new DelayedDeliveryPubSub(
        0,
        rejectedEventType,
        rejectedEventOccurrence,
        rejectAfterDeliveryDelayMs,
      );
      const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
      const harness = new Harness({
        mastra,
        modes: [{ id: 'default', agentId: 'default' }],
        defaultModeId: 'default',
      });
      try {
        const session = await harness.session({
          resourceId: `u-resume-${rejectedEventType}-failure-${rejectAfterDeliveryDelayMs ?? 'before'}`,
          threadId: { fresh: true },
        });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));
        const suspended = (await session.message({ content: 'request approval' })) as any;
        expect(suspended.finishReason).toBe('suspended');

        const rejection = await session.respondToToolApproval({ approved: true }).then(
          () => undefined,
          error => error,
        );

        expect(rejection).toMatchObject({ name: 'HarnessExecutionError' });
        expect((rejection as { cause?: unknown }).cause).toBeInstanceOf(AgentThreadOutputDrainError);
        expect(
          ((rejection as { cause: AgentThreadOutputDrainError }).cause as AgentThreadOutputDrainError).reason,
        ).toBe(expectedReason);
        expect(execute).toHaveBeenCalledOnce();
        expect(session.getRecord().pendingResume).toBeUndefined();
        expect(session.isBusy()).toBe(false);
        expect(
          events.filter(event => event.type === 'tool_end' && event.toolCallId === 'failed-completed-terminal-call'),
        ).toEqual([
          expect.objectContaining({
            type: 'tool_end',
            toolName: 'failedCompletedTerminalApproval',
            output: { approved: true },
            isError: false,
          }),
        ]);
        await expect(session.respondToToolApproval({ approved: true })).rejects.toBeTruthy();
        expect(execute).toHaveBeenCalledOnce();
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each([
    ['run-suspended publication', 'run-suspended', 'direct response', undefined, 'terminal-publish-failed'],
    ['run-suspended publication', 'run-suspended', 'inbox response', 'resuspend-response', 'terminal-publish-failed'],
    ['run-registered publication', 'run-registered', 'direct response', undefined, 'registration-publish-failed'],
    [
      'run-registered publication',
      'run-registered',
      'inbox response',
      'registration-response',
      'registration-publish-failed',
    ],
  ] as const)(
    'terminalizes an undeliverable re-suspension after a failed %s (%s; %s)',
    async (_failureLabel, rejectedEventType, _responseLabel, responseId, expectedReason) => {
      const { agent, firstExecute, secondExecute } = sequentialApprovalFixture();
      const pubsub = new DelayedDeliveryPubSub(0, rejectedEventType, 2);
      const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
      const harness = new Harness({
        mastra,
        modes: [{ id: 'default', agentId: 'default' }],
        defaultModeId: 'default',
      });
      try {
        const session = await harness.session({
          resourceId: `u-resuspend-${rejectedEventType}-failure-${responseId ?? 'direct'}`,
          threadId: { fresh: true },
        });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));
        const suspended = (await session.message({ content: 'request first approval' })) as any;
        expect(suspended.finishReason).toBe('suspended');
        const pending = session.getRecord().pendingResume!;

        const rejection = await session
          .respondToToolApproval({
            approved: true,
            ...(responseId !== undefined
              ? {
                  responseId,
                  itemId: pending.itemId ?? pending.toolCallId,
                  runId: pending.runId,
                  toolCallId: pending.toolCallId,
                  pendingRequestedAt: pending.requestedAt,
                }
              : {}),
          })
          .then(
            () => undefined,
            error => error,
          );

        expect(rejection).toMatchObject({ name: 'HarnessExecutionError' });
        expect((rejection as { cause?: unknown }).cause).toBeInstanceOf(AgentThreadOutputDrainError);
        expect((rejection as { cause: AgentThreadOutputDrainError }).cause.reason).toBe(expectedReason);
        expect(firstExecute).toHaveBeenCalledOnce();
        expect(secondExecute).not.toHaveBeenCalled();
        expect(session.getRecord().pendingResume).toBeUndefined();
        expect(session.isBusy()).toBe(false);
        if (responseId !== undefined) {
          expect(session.getRecord().inboxResponseReceipts?.[responseId]).toMatchObject({
            status: 'failed',
            retryable: false,
          });
        }
        expect(events).toContainEqual(
          expect.objectContaining({ type: 'resume_failed', runId: suspended.runId, retryable: false }),
        );
        expect(events).toContainEqual(
          expect.objectContaining({ type: 'agent_end', runId: suspended.runId, finishReason: 'error' }),
        );
        const firstToolEnds = events.filter(
          event => event.type === 'tool_end' && event.toolCallId === 'first-approval-call',
        );
        expect(firstToolEnds).toEqual([
          expect.objectContaining({
            type: 'tool_end',
            toolName: 'firstApproval',
            output: { first: true },
            isError: false,
          }),
        ]);
        const firstToolEndIndex = events.indexOf(firstToolEnds[0]!);
        const failedAgentEndIndex = events.findIndex(
          event => event.type === 'agent_end' && event.runId === suspended.runId && event.finishReason === 'error',
        );
        expect(failedAgentEndIndex).toBeGreaterThan(firstToolEndIndex);
        if (rejectedEventType === 'run-suspended') {
          const secondStartIndex = events.findIndex(
            event => event.type === 'tool_start' && event.toolCallId === 'second-approval-call',
          );
          const secondEndIndex = events.findIndex(
            event => event.type === 'tool_end' && event.toolCallId === 'second-approval-call',
          );
          const failedAgentEndAfterSecondIndex = events.findIndex(
            event => event.type === 'agent_end' && event.runId === suspended.runId && event.finishReason === 'error',
          );
          const runCompletedIndex = events.findIndex(
            event => event.type === 'run_completed' && event.runId === suspended.runId,
          );
          expect(secondStartIndex).toBeGreaterThanOrEqual(0);
          expect(secondEndIndex).toBeGreaterThan(secondStartIndex);
          expect(failedAgentEndAfterSecondIndex).toBeGreaterThan(secondEndIndex);
          expect(runCompletedIndex).toBeGreaterThan(failedAgentEndAfterSecondIndex);
          expect(events[secondEndIndex]).toMatchObject({
            type: 'tool_end',
            toolName: 'secondApproval',
            isError: true,
            output: { aborted: true },
          });
          expect(
            events.filter(event => event.type === 'tool_end' && event.toolCallId === 'second-approval-call'),
          ).toHaveLength(1);
          expect(events[runCompletedIndex]).toMatchObject({
            type: 'run_completed',
            status: 'failed',
            toolRollup: {
              errors: 1,
              perTool: {
                firstApproval: { count: 1, errors: 0 },
                secondApproval: { count: 1, errors: 1 },
              },
            },
          });
        } else {
          const runCompleted = events.find(event => event.type === 'run_completed' && event.runId === suspended.runId);
          expect(runCompleted).toMatchObject({
            type: 'run_completed',
            status: 'failed',
            toolRollup: {
              count: 1,
              errors: 0,
              perTool: { firstApproval: { count: 1, errors: 0 } },
            },
          });
        }
        await expect(session.respondToToolApproval({ approved: true })).rejects.toBeTruthy();
        expect(firstExecute).toHaveBeenCalledOnce();
        expect(secondExecute).not.toHaveBeenCalled();
      } finally {
        await harness.shutdown();
      }
    },
  );

  it('a requireApproval tool suspends the real run; respondToToolApproval resumes it to complete', async () => {
    const findUser = createTool({
      id: 'findUser',
      description: 'look up a user',
      inputSchema: z.object({ name: z.string() }),
      requireApproval: true,
      execute: async input => {
        return { name: (input as { name: string }).name, email: 'dero@mail.com' };
      },
    });

    // Step 1: tool-call (suspends on approval). Step 2: post-approval text.
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        if (callCount === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('call-approve', 'findUser', '{"name":"Dero Israel"}'),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['User is ', 'Dero Israel']),
        };
      },
    });

    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use findUser',
      model,
      tools: { findUser },
      // autoResume OFF (default): the suspend must surface to the harness so
      // respondToToolApproval drives the resume.
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-approve', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const suspended = (await session.message({ content: 'find Dero Israel' })) as any;
      expect(suspended.finishReason).toBe('suspended');

      // Pre-resume turn events (drained from the live subscription): the
      // approval-required tool surfaced a tool_start, an explicit
      // tool_approval_required, and a terminal agent_end:suspended.
      const preResumeTypes = events.map(e => e.type);
      expect(preResumeTypes).toContain('tool_start');
      expect(preResumeTypes).toContain('tool_approval_required');
      expect(events.some(e => e.type === 'agent_end' && (e as any).finishReason === 'suspended')).toBe(true);
      const toolStart = events.find(e => e.type === 'tool_start') as { toolName: string; input: unknown };
      expect(toolStart.toolName).toBe('findUser');
      expect(toolStart.input).toEqual({ name: 'Dero Israel' });

      // A real tool suspended mid-loop → harness captured a pending resume.
      const pending = session.getRecord().pendingResume;
      expect(pending).toBeDefined();
      expect(pending!.kind).toBe('tool-approval');
      expect(pending!.toolName).toBe('findUser');
      expect(pending!.runId).toBe(suspended.runId);

      const eventsAtSuspend = events.length;

      // Approve → real resumeStream runs the approved tool + post-approval turn.
      await session.respondToToolApproval({ approved: true, editedArgs: { name: 'Reviewed User' } });

      await waitFor(
        () => events.some(e => e.type === 'agent_end' && (e as any).finishReason === 'complete'),
        'agent_end:complete after resume',
      );
      // The resume terminalized and cleared the pending registration.
      expect(session.getRecord().pendingResume).toBeUndefined();

      // §10.4 (harnessv1/sections/10-events/04-ordering-guarantees.md): a
      // suspension event is "followed by either a tool_end (after resume) or an
      // agent_end (after abort)" on the live subscriber stream. The resume run
      // reuses the suspended run's `runId`, which the long-lived thread
      // subscription releases the suspended segment's run id after its terminal
      // delivery, so the re-registered resume segment is queued on that same
      // sole consumer. Its output-drain barrier keeps the approved `tool_end`
      // and post-approval `text_delta` ahead of `agent_end:complete`. (A UI
      // streams the continuation after approval; it does not have to read the
      // tool result from display-state / FullOutput.)
      const postResumeEvents = events.slice(eventsAtSuspend);
      const postResumeTypes = postResumeEvents.map(e => e.type);

      // The approved tool's result surfaced as a live `tool_end` after resume.
      const postResumeToolEnd = postResumeEvents.find(e => e.type === 'tool_end') as
        | { toolName: string; toolCallId: string; output: any; isError: boolean }
        | undefined;
      expect(postResumeToolEnd).toBeDefined();
      expect(postResumeToolEnd!.toolName).toBe('findUser');
      expect(postResumeToolEnd!.toolCallId).toBe('call-approve');
      expect(postResumeToolEnd!.isError).toBe(false);
      expect(postResumeToolEnd!.output).toEqual({ name: 'Reviewed User', email: 'dero@mail.com' });

      // The post-approval model text surfaced as live `text_delta`s.
      const postResumeText = (postResumeEvents.filter(e => e.type === 'text_delta') as Array<{ delta: string }>)
        .map(e => e.delta)
        .join('');
      expect(postResumeText).toBe('User is Dero Israel');

      // §10.4 ordering: the live `tool_end` precedes the terminal
      // `agent_end:complete` on the subscriber stream.
      const resumeToolEndIdx = postResumeTypes.indexOf('tool_end');
      const resumeAgentEndIdx = postResumeTypes.lastIndexOf('agent_end');
      expect(resumeToolEndIdx).toBeGreaterThanOrEqual(0);
      expect(resumeToolEndIdx).toBeLessThan(resumeAgentEndIdx);

      // After the resume terminalizes, the display state's pending slot clears
      // (the captured approval registration is consumed).
      expect(session.getDisplayState().pending == null).toBe(true);
    } finally {
      await harness.shutdown();
    }
  });

  it('synthesizes once after an approved tool resumes into a silent terminal response', async () => {
    const execute = vi.fn(async () => ({ approved: true }));
    const approvalTool = createTool({
      id: 'silentApproval',
      description: 'approval followed by a silent model response',
      inputSchema: z.object({}),
      requireApproval: true,
      execute,
    });
    let providerCalls = 0;
    const providerOptions: any[] = [];
    const model = new MockLanguageModelV2({
      doStream: async options => {
        providerOptions.push(options);
        providerCalls += 1;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            providerCalls === 1
              ? toolCallStream('silent-approval-call', 'silentApproval', '{}')
              : providerCalls === 2
                ? textStream([])
                : textStream(['Approved action completed.']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use silentApproval and report its outcome',
      model,
      tools: { silentApproval: approvalTool },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-silent-approval', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));

      const suspended = (await session.message({ content: 'run the approved action' })) as any;
      expect(suspended.finishReason).toBe('suspended');
      const eventsAtSuspend = events.length;

      await session.respondToToolApproval({ approved: true });

      const resumedEvents = events.slice(eventsAtSuspend);
      const visibleText = (resumedEvents.filter(event => event.type === 'text_delta') as Array<{ delta: string }>)
        .map(event => event.delta)
        .join('');
      expect(visibleText).toBe('Approved action completed.');
      expect(execute).toHaveBeenCalledOnce();
      expect(providerCalls).toBe(3);
      // PF-5349: the recovery request keeps the step's tool schemas (cache prefix)
      // and only execution is denied.
      expect(providerOptions[2]?.tools).toEqual(providerOptions[1]?.tools);
      expect(session.getRecord().pendingResume).toBeUndefined();
    } finally {
      await harness.shutdown();
    }
  });

  it('waits for delayed subscription delivery before terminalizing a resumed run', async () => {
    const approvalTool = createTool({
      id: 'delayedApproval',
      description: 'approval over delayed pubsub',
      inputSchema: z.object({}),
      requireApproval: true,
      execute: async () => ({ approved: true }),
    });
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            callCount === 1
              ? toolCallStream('delayed-approval-call', 'delayedApproval', '{}')
              : textStream(['delayed ', 'resume']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use delayedApproval',
      model,
      tools: { delayedApproval: approvalTool },
    });
    const pubsub = new DelayedDeliveryPubSub(15);
    const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
    const harness = new Harness({
      mastra,
      modes: [{ id: 'default', agentId: 'default' }],
      defaultModeId: 'default',
    });
    try {
      const session = await harness.session({ resourceId: 'u-delayed', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      const suspended = (await session.message({ content: 'run delayed approval' })) as any;
      expect(suspended.finishReason).toBe('suspended');
      const eventsAtSuspend = events.length;

      await session.respondToToolApproval({ approved: true });

      const resumedEvents = events.slice(eventsAtSuspend);
      const resumedTypes = resumedEvents.map(event => event.type);
      const toolEndIndex = resumedTypes.indexOf('tool_end');
      const lastTextIndex = resumedTypes.lastIndexOf('text_delta');
      const agentEndIndex = resumedTypes.lastIndexOf('agent_end');
      expect(toolEndIndex).toBeGreaterThanOrEqual(0);
      expect(lastTextIndex).toBeGreaterThan(toolEndIndex);
      expect(agentEndIndex).toBeGreaterThan(lastTextIndex);
      expect(
        resumedEvents
          .slice(agentEndIndex + 1)
          .filter(event => event.type === 'tool_start' || event.type === 'tool_end' || event.type === 'text_delta'),
      ).toEqual([]);
      expect(session.getRecord().pendingResume).toBeUndefined();
    } finally {
      await harness.shutdown();
    }
  });

  it.each([
    { decision: { approved: false }, output: 'Tool call was not approved by the user' },
    { decision: { approved: false, reason: 'Not this prompt.' }, output: 'Not this prompt.' },
  ])(
    'ends a declined approval call with one tool_end carrying the decline reason ($output)',
    async ({ decision, output }) => {
      const execute = vi.fn(async () => 'must not run');
      const approvalTool = createTool({
        id: 'declinedApproval',
        description: 'approval tool the user declines',
        inputSchema: z.object({}),
        requireApproval: true,
        execute,
      });
      let callCount = 0;
      const model = new MockLanguageModelV2({
        doStream: async () => {
          callCount++;
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream:
              callCount === 1
                ? toolCallStream('declined-approval-call', 'declinedApproval', '{}')
                : textStream(['Not done, as you asked.']),
          };
        },
      });
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'use declinedApproval',
        model,
        tools: { declinedApproval: approvalTool },
      });
      const harness = newHarness(agent);
      try {
        const session = await harness.session({ resourceId: 'u-declined', threadId: { fresh: true } });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));
        const suspended = (await session.message({ content: 'run the declined action' })) as any;
        expect(suspended.finishReason).toBe('suspended');
        const runId = session.getRecord().pendingResume!.runId;
        const eventsAtSuspend = events.length;

        const resumed = (await session.respondToToolApproval(decision)) as any;

        expect(execute).not.toHaveBeenCalled();
        expect(events.filter(event => event.type === 'tool_start')).toEqual([
          expect.objectContaining({ runId, toolCallId: 'declined-approval-call', toolName: 'declinedApproval' }),
        ]);
        const toolEnds = events.filter(event => event.type === 'tool_end');
        expect(toolEnds).toEqual([
          expect.objectContaining({
            runId,
            toolCallId: 'declined-approval-call',
            toolName: 'declinedApproval',
            output,
            isError: false,
          }),
        ]);
        const resumedEvents = events.slice(eventsAtSuspend);
        const resumedTypes = resumedEvents.map(event => event.type);
        expect(resumedTypes.indexOf('tool_end')).toBeGreaterThanOrEqual(0);
        expect(resumedTypes.indexOf('tool_end')).toBeLessThan(resumedTypes.indexOf('text_delta'));
        // The resumed run ends once, after its text, under the same run id.
        expect(resumedEvents.filter(event => event.type === 'agent_end')).toEqual([expect.objectContaining({ runId })]);
        expect(resumedTypes.indexOf('agent_end')).toBeGreaterThan(resumedTypes.lastIndexOf('text_delta'));
        expect(session.getRecord().pendingResume).toBeUndefined();
        // The tool never ran, so its receipt cannot serve as evidence of success.
        expect(resumed.harnessToolReceipts).toEqual([
          { toolCallId: 'declined-approval-call', toolName: 'declinedApproval', status: 'error' },
        ]);
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each(['discarded', 'expires'] as const)(
    'ends a declined call once when the next approval in its batch suspends and is then %s',
    async settle => {
      const declinedExecute = vi.fn(async () => 'must not run');
      const pendingExecute = vi.fn(async () => 'must not run');
      const declinedBatchApproval = createTool({
        id: 'declinedBatchApproval',
        description: 'first approval of the batch, declined',
        inputSchema: z.object({}),
        requireApproval: true,
        execute: declinedExecute,
      });
      const pendingBatchApproval = createTool({
        id: 'pendingBatchApproval',
        description: 'second approval of the batch, never answered',
        inputSchema: z.object({}),
        requireApproval: true,
        execute: pendingExecute,
      });
      let callCount = 0;
      const model = new MockLanguageModelV2({
        doStream: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            ++callCount === 1
              ? convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-batch', modelId: 'mock-model-id', timestamp: new Date(0) },
                  {
                    type: 'tool-call',
                    toolCallId: 'declined-batch-call',
                    toolName: 'declinedBatchApproval',
                    input: '{}',
                    providerExecuted: false,
                  },
                  {
                    type: 'tool-call',
                    toolCallId: 'pending-batch-call',
                    toolName: 'pendingBatchApproval',
                    input: '{}',
                    providerExecuted: false,
                  },
                  { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
                ])
              : textStream(['unexpected continuation']),
        }),
      });
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'request both approvals in one response',
        model,
        tools: { declinedBatchApproval, pendingBatchApproval },
      });
      const harness = new Harness({
        agents: { default: agent } as any,
        storage: new InMemoryStore(),
        modes: [{ id: 'default', agentId: 'default' }],
        defaultModeId: 'default',
        ...(settle === 'expires' ? { sessions: { pendingInteractionTtlMs: 1_000 } } : {}),
      } as any);
      try {
        const session = await harness.session({ resourceId: `u-declined-batch-${settle}`, threadId: { fresh: true } });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));
        const suspended = (await session.message({ content: 'run both actions' })) as any;
        expect(suspended.finishReason).toBe('suspended');
        expect(session.getRecord().pendingResume).toMatchObject({ toolCallId: 'declined-batch-call' });
        const runId = session.getRecord().pendingResume!.runId;
        const eventsAtSuspend = events.length;

        const resumed = (await session.respondToToolApproval({ approved: false, reason: 'Not this one.' })) as any;

        // The decline did not end the batch: its second approval parked the run again.
        expect(resumed.finishReason).toBe('suspended');
        const pending = session.getRecord().pendingResume!;
        expect(pending).toMatchObject({ runId, toolCallId: 'pending-batch-call' });
        expect(resumed.harnessToolReceipts).toEqual([
          { toolCallId: 'declined-batch-call', toolName: 'declinedBatchApproval', status: 'error' },
        ]);
        const resumedEvents = events.slice(eventsAtSuspend);
        const declinedEndIndex = resumedEvents.findIndex(
          event => event.type === 'tool_end' && event.toolCallId === 'declined-batch-call',
        );
        const nextApprovalIndex = resumedEvents.findIndex(
          event => event.type === 'tool_approval_required' && event.toolCallId === 'pending-batch-call',
        );
        expect(declinedEndIndex).toBeGreaterThanOrEqual(0);
        expect(nextApprovalIndex).toBeGreaterThan(declinedEndIndex);

        if (settle === 'discarded') {
          await expect(
            session.discardPendingInteraction({
              kind: pending.kind,
              itemId: pending.itemId ?? pending.toolCallId,
              runId: pending.runId,
              toolCallId: pending.toolCallId,
              pendingRequestedAt: pending.requestedAt,
              responseId: 'discard-pending-batch-call',
              reason: 'declined',
            } as any),
          ).resolves.toMatchObject({ status: 'discarded' });
        } else {
          await waitFor(() => session.getRecord().pendingResume === undefined, 'second approval expiry', 5_000);
        }

        expect(session.getRecord().pendingResume).toBeUndefined();
        expect(declinedExecute).not.toHaveBeenCalled();
        expect(pendingExecute).not.toHaveBeenCalled();
        // The run started each call once and never offered the declined call again.
        expect(
          events
            .filter(event => event.type === 'tool_start')
            .map(event => [(event as { runId?: string }).runId, (event as { toolCallId?: string }).toolCallId]),
        ).toEqual([
          [runId, 'declined-batch-call'],
          [runId, 'pending-batch-call'],
        ]);
        expect(events.filter(event => event.type === 'tool_end' && event.toolCallId === 'declined-batch-call')).toEqual(
          [
            expect.objectContaining({
              runId,
              toolName: 'declinedBatchApproval',
              output: 'Not this one.',
              isError: false,
            }),
          ],
        );
      } finally {
        await harness.shutdown();
      }
    },
  );

  it('ends an approved call that ran before a decline an output processor blocks with its processed result', async () => {
    const executions: string[] = [];
    const approvalTool = (id: string) =>
      createTool({
        id,
        description: `${id} a file`,
        inputSchema: z.object({}),
        requireApproval: true,
        execute: async () => {
          executions.push(id);
          return `${id} done`;
        },
      });
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream:
          ++callCount === 1
            ? convertArrayToReadableStream([
                { type: 'stream-start', warnings: [] },
                { type: 'response-metadata', id: 'id-batch', modelId: 'mock-model-id', timestamp: new Date(0) },
                ...[
                  ['copy-call', 'copyFile'],
                  ['delete-call', 'deleteFile'],
                  ['rename-call', 'renameFile'],
                ].map(([toolCallId, toolName]) => ({
                  type: 'tool-call',
                  toolCallId,
                  toolName,
                  input: '{}',
                  providerExecuted: false,
                })),
                { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
              ])
            : textStream(['unexpected continuation']),
      }),
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'request all three approvals in one response',
      model,
      tools: {
        copyFile: approvalTool('copyFile'),
        deleteFile: approvalTool('deleteFile'),
        renameFile: approvalTool('renameFile'),
      },
      outputProcessors: [
        {
          id: 'decline-blocker',
          processOutputStream: async ({ part, abort }) => {
            if (part.type === 'tool-output-denied') abort('Declines are not shown here.');
            // Marks the results the output processors handled.
            if (part.type === 'tool-result') {
              return { ...part, payload: { ...part.payload, result: `processed ${part.payload.result}` } };
            }
            return part;
          },
        },
      ],
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-blocked-decline-prefix', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      expect(((await session.message({ content: 'copy, delete and rename' })) as any).finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume).toMatchObject({ toolCallId: 'copy-call' });
      const runId = session.getRecord().pendingResume!.runId;
      expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume).toMatchObject({ runId, toolCallId: 'delete-call' });

      const ended = (await session.respondToToolApproval({ approved: false, reason: 'Keep it.' })) as any;

      // The copy ran once and ends once, with the result the output processors returned; the
      // rename after the blocked decline never asked for approval or ran.
      expect(executions).toEqual(['copyFile']);
      expect(events.filter(event => event.type === 'tool_end' && event.toolCallId === 'copy-call')).toEqual([
        expect.objectContaining({ runId, toolName: 'copyFile', output: 'processed copyFile done', isError: false }),
      ]);
      expect(
        (ended.harnessToolReceipts as Array<{ toolCallId: string }>).filter(
          receipt => receipt.toolCallId === 'copy-call',
        ),
      ).toEqual([{ toolCallId: 'copy-call', toolName: 'copyFile', status: 'success' }]);
      expect(
        events.filter(event => event.type === 'tool_approval_required' && event.toolCallId === 'rename-call'),
      ).toEqual([]);
      expect(session.getRecord().pendingResume).toBeUndefined();
    } finally {
      await harness.shutdown();
    }
  });

  it.each([
    // The output processor throws an Error on the decline: the decline is never published.
    { failure: 'a processor throws', deleteEnd: undefined, cause: 'The decline redactor failed.' },
    // The processor rejects without a reason (`Promise.reject()`): still a failure, not a legacy decline.
    { failure: 'a processor rejects without a reason', deleteEnd: undefined, cause: undefined },
    // The caller's `onChunk` throws on the published decline: the decline was published before.
    { failure: 'onChunk throws', deleteEnd: 'processed Keep it.', cause: 'onChunk failed on the decline' },
  ])(
    'ends an approved call that ran before a decline whose publication fails ($failure) once, fails the run and closes the interaction',
    async ({ failure: mode, deleteEnd, cause }) => {
      const executions: string[] = [];
      const approvalTool = (id: string) =>
        createTool({
          id,
          description: `${id} a file`,
          inputSchema: z.object({}),
          requireApproval: true,
          execute: async () => {
            executions.push(id);
            return `${id} done`;
          },
        });
      let callCount = 0;
      const model = new MockLanguageModelV2({
        doStream: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            ++callCount === 1
              ? convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-batch', modelId: 'mock-model-id', timestamp: new Date(0) },
                  ...[
                    ['copy-call', 'copyFile'],
                    ['delete-call', 'deleteFile'],
                    ['rename-call', 'renameFile'],
                  ].map(([toolCallId, toolName]) => ({
                    type: 'tool-call',
                    toolCallId,
                    toolName,
                    input: '{}',
                    providerExecuted: false,
                  })),
                  { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
                ])
              : textStream(['Next turn.']),
        }),
      });
      let declineInvocations = 0;
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'request all three approvals in one response',
        model,
        tools: {
          copyFile: approvalTool('copyFile'),
          deleteFile: approvalTool('deleteFile'),
          renameFile: approvalTool('renameFile'),
        },
        defaultOptions: {
          onChunk: async chunk => {
            if (mode === 'onChunk throws' && chunk.type === 'tool-output-denied') {
              throw new Error('onChunk failed on the decline');
            }
          },
        },
        outputProcessors: [
          {
            id: 'decline-redactor',
            processOutputStream: async ({ part }) => {
              if (part.type === 'tool-output-denied') {
                // Only the first decline fails: a second pass through the processor would publish it.
                if (++declineInvocations === 1 && mode === 'a processor throws') {
                  throw new Error('The decline redactor failed.');
                }
                if (declineInvocations === 1 && mode === 'a processor rejects without a reason') {
                  return Promise.reject();
                }
                return {
                  ...part,
                  payload: {
                    ...part.payload,
                    approval: { ...part.payload.approval, reason: `processed ${part.payload.approval.reason}` },
                  },
                };
              }
              // Marks the results the output processors handled.
              if (part.type === 'tool-result') {
                return { ...part, payload: { ...part.payload, result: `processed ${part.payload.result}` } };
              }
              return part;
            },
          },
        ],
      });
      const harness = newHarness(agent);
      try {
        const session = await harness.session({ resourceId: 'u-failed-decline-prefix', threadId: { fresh: true } });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));
        void session.queue({ content: 'copy, delete and rename' }).catch(() => undefined);
        await waitFor(
          () => session.getRecord().pendingResume?.queuedItemId !== undefined && !session.isRunning(),
          'queued batch to park on its first approval',
        );
        const runId = session.getRecord().pendingResume!.runId;
        expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
        expect(session.getRecord().pendingResume).toMatchObject({ runId, toolCallId: 'delete-call' });

        const failure = (await session.respondToToolApproval({ approved: false, reason: 'Keep it.' }).then(
          () => undefined,
          (error: unknown) => error,
        )) as (Error & { cause?: unknown }) | undefined;

        // The copy ran once and ends once, with the result the output processors returned, and keeps
        // its success receipt; the rename never asks or runs.
        expect(executions).toEqual(['copyFile']);
        expect(events.filter(event => event.type === 'tool_end' && event.toolCallId === 'copy-call')).toEqual([
          expect.objectContaining({ runId, toolName: 'copyFile', output: 'processed copyFile done', isError: false }),
        ]);
        expect(
          events.filter(event => event.type === 'tool_approval_required' && event.toolCallId === 'rename-call'),
        ).toEqual([]);
        // The decline went through the processor once. A decline the processor failed on is never shown;
        // one onChunk failed on was published once, as processed.
        expect(declineInvocations).toBe(1);
        expect(events.filter(event => event.type === 'tool_end' && event.toolCallId === 'delete-call')).toEqual(
          deleteEnd === undefined ? [] : [expect.objectContaining({ runId, output: deleteEnd, isError: false })],
        );
        expect(JSON.stringify(events)).not.toContain('"Keep it."');
        const receipts = (session as any)._runToolReceipts.get(runId)?.receipts as Array<{ toolCallId: string }>;
        expect(receipts.filter(receipt => receipt.toolCallId === 'copy-call')).toEqual([
          { toolCallId: 'copy-call', toolName: 'copyFile', status: 'success' },
        ]);
        // The run fails with the original error: redacted on the public message, kept local-only as the cause.
        expect(failure?.name).toBe('HarnessExecutionError');
        expect(failure?.message).toBe('An internal harness error occurred');
        const causes: string[] = [];
        for (let next = failure?.cause; next instanceof Error; next = (next as { cause?: unknown }).cause) {
          causes.push(next.message);
        }
        if (cause !== undefined) expect(causes).toContain(cause);

        // The failed run consumed the suspension, so the interaction is closed, not offered again.
        expect(events.filter(event => event.type === 'resume_failed')).toEqual([
          expect.objectContaining({ runId, retryable: false }),
        ]);
        expect(session.getRecord().pendingResume).toBeUndefined();
        for (const approved of [true, false]) {
          await expect(session.respondToToolApproval({ approved })).rejects.toMatchObject({
            name: 'HarnessValidationError',
          });
        }
        expect(executions).toEqual(['copyFile']);
        // The queue is not parked behind it: the next turn runs.
        const next = (await session.queue({ content: 'carry on' })) as any;
        expect(next.text).toBe('Next turn.');
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each([
    // The decline reaches the session as the mapping step published it.
    { variant: 'as published', deleteEnd: 'Keep it.' as string | undefined },
    // A processor replaces it with a fresh part that redacts the reason and carries no metadata.
    { variant: 'replaced by a redacted part without metadata', deleteEnd: '[redacted]' },
    // A processor filters it out on purpose: nothing ends the call.
    { variant: 'filtered out', deleteEnd: undefined },
    // A processor replaces it with a decline of a call the run never made, marked as restored.
    { variant: 'replaced by a marked decline of an unknown call', deleteEnd: undefined },
    // The same decline reaches the session again while the resume is still admitted.
    { variant: 'delivered again', deleteEnd: 'Keep it.' },
  ])(
    'ends a decline an earlier version left unpublished in a parked batch once, when the batch resumes after the upgrade ($variant)',
    async ({ variant, deleteEnd }) => {
      const deleteExecute = vi.fn(async () => 'must not run');
      const renameExecute = vi.fn(async () => 'renamed');
      const approvalTool = (id: string, execute: () => Promise<string>) =>
        createTool({ id, description: `${id} a file`, inputSchema: z.object({}), requireApproval: true, execute });
      let callCount = 0;
      const model = new MockLanguageModelV2({
        doStream: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            ++callCount === 1
              ? convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-batch', modelId: 'mock-model-id', timestamp: new Date(0) },
                  ...[
                    ['delete-call', 'deleteFile'],
                    ['rename-call', 'renameFile'],
                  ].map(([toolCallId, toolName]) => ({
                    type: 'tool-call',
                    toolCallId,
                    toolName,
                    input: '{}',
                    providerExecuted: false,
                  })),
                  { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
                ])
              : textStream(['Kept the file and renamed the other.']),
        }),
      });
      // An earlier version published a decline only when its whole batch ended, and saved no mark
      // that it had: the processor withholds the decline until the upgrade, and the mark is removed.
      let upgraded = false;
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'request both approvals in one response',
        model,
        tools: {
          deleteFile: approvalTool('deleteFile', deleteExecute),
          renameFile: approvalTool('renameFile', renameExecute),
        },
        outputProcessors: [
          {
            id: 'earlier-version',
            processOutputStream: async ({ part }) => {
              if (part.type !== 'tool-output-denied') return part;
              if (!upgraded) return null;
              if (part.payload.toolCallId !== 'delete-call') return part;
              switch (variant) {
                case 'replaced by a redacted part without metadata':
                  return {
                    type: part.type,
                    runId: part.runId,
                    from: part.from,
                    payload: { ...part.payload, approval: { ...part.payload.approval, reason: '[redacted]' } },
                  };
                case 'filtered out':
                  return null;
                case 'replaced by a marked decline of an unknown call':
                  return {
                    ...part,
                    metadata: { mastra: { restoredDecline: true } },
                    payload: {
                      ...part.payload,
                      toolCallId: 'ghost-call',
                      approval: { ...part.payload.approval, id: 'ghost-call' },
                    },
                  };
                default:
                  return part;
              }
            },
          },
        ],
      });
      const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore() });
      const harness = new Harness({ mastra, modes: [{ id: 'default', agentId: 'default' }], defaultModeId: 'default' });
      try {
        const session = await harness.session({ resourceId: 'u-pre-upgrade-decline', threadId: { fresh: true } });
        const events: HarnessEvent[] = [];
        session.subscribe(event => {
          events.push(event);
          if (variant === 'delivered again' && event.type === 'tool_end' && event.toolCallId === 'delete-call') {
            const replay = {
              type: 'tool-output-denied',
              runId: event.runId,
              from: 'AGENT',
              payload: {
                toolCallId: 'delete-call',
                toolName: 'deleteFile',
                args: {},
                approval: { id: 'delete-call', approved: false, reason: 'Keep it.' },
              },
            };
            queueMicrotask(() => (session as any)._emitForChunk(replay));
          }
        });
        expect(((await session.message({ content: 'delete and rename' })) as any).finishReason).toBe('suspended');
        const runId = session.getRecord().pendingResume!.runId;
        expect(session.getRecord().pendingResume).toMatchObject({ toolCallId: 'delete-call' });
        expect(
          ((await session.respondToToolApproval({ approved: false, reason: 'Keep it.' })) as any).finishReason,
        ).toBe('suspended');
        expect(session.getRecord().pendingResume).toMatchObject({ runId, toolCallId: 'rename-call' });
        expect(events.filter(event => event.type === 'tool_end')).toEqual([]);
        expect((await removeStoredRunKeys(mastra, ['declinePublished'])).declinePublished).toBeGreaterThan(0);
        upgraded = true;

        const ended = (await session.respondToToolApproval({ approved: true })) as any;

        expect(deleteExecute).not.toHaveBeenCalled();
        expect(renameExecute).toHaveBeenCalledOnce();
        const renameEnd = [
          'rename-call',
          expect.objectContaining({ runId, toolName: 'renameFile', output: 'renamed', isError: false }),
        ];
        expect(
          events
            .filter(event => event.type === 'tool_end')
            .map(event => [(event as { toolCallId?: string }).toolCallId, event]),
        ).toEqual(
          deleteEnd === undefined
            ? [renameEnd]
            : [
                [
                  'delete-call',
                  expect.objectContaining({ runId, toolName: 'deleteFile', output: deleteEnd, isError: false }),
                ],
                renameEnd,
              ],
        );
        // The declined call never ran, so its receipt is an error; the run counts both calls. A decline
        // filtered out, or replaced by one for a call the run never made, ends nothing.
        const renameReceipt = { toolCallId: 'rename-call', toolName: 'renameFile', status: 'success' };
        expect(ended.harnessToolReceipts).toEqual(
          deleteEnd === undefined
            ? [renameReceipt]
            : [{ toolCallId: 'delete-call', toolName: 'deleteFile', status: 'error' }, renameReceipt],
        );
        expect(events.filter(event => event.type === 'run_completed' && event.runId === runId)).toEqual([
          expect.objectContaining({
            status: 'completed',
            toolRollup: expect.objectContaining({
              count: deleteEnd === undefined ? 1 : 2,
              perTool: {
                ...(deleteEnd === undefined ? {} : { deleteFile: expect.objectContaining({ count: 1 }) }),
                renameFile: expect.objectContaining({ count: 1 }),
              },
            }),
          }),
        ]);
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each([
    { failure: 'a processor throws on it', deleteEnd: undefined },
    { failure: 'onChunk throws on it', deleteEnd: 'Keep it.' },
  ])(
    'ends an approved call that runs after a decline an earlier version left unpublished once when publishing that decline fails ($failure)',
    async ({ failure: mode, deleteEnd }) => {
      const deleteExecute = vi.fn(async () => 'must not run');
      const renameExecute = vi.fn(async () => 'renamed');
      const approvalTool = (id: string, execute: () => Promise<string>) =>
        createTool({ id, description: `${id} a file`, inputSchema: z.object({}), requireApproval: true, execute });
      let callCount = 0;
      const model = new MockLanguageModelV2({
        doStream: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            ++callCount === 1
              ? convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-batch', modelId: 'mock-model-id', timestamp: new Date(0) },
                  ...[
                    ['delete-call', 'deleteFile'],
                    ['rename-call', 'renameFile'],
                  ].map(([toolCallId, toolName]) => ({
                    type: 'tool-call',
                    toolCallId,
                    toolName,
                    input: '{}',
                    providerExecuted: false,
                  })),
                  { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
                ])
              : textStream(['Next turn.']),
        }),
      });
      // As in the test above, an earlier version left the decline unpublished: the processor withholds it until
      // the upgrade, and the mark is removed.
      let upgraded = false;
      let declineInvocations = 0;
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'request both approvals in one response',
        model,
        tools: {
          deleteFile: approvalTool('deleteFile', deleteExecute),
          renameFile: approvalTool('renameFile', renameExecute),
        },
        defaultOptions: {
          onChunk: async chunk => {
            if (upgraded && mode === 'onChunk throws on it' && chunk.type === 'tool-output-denied') {
              throw new Error('onChunk failed on the restored decline');
            }
          },
        },
        outputProcessors: [
          {
            id: 'earlier-version',
            processOutputStream: async ({ part }) => {
              if (part.type === 'tool-result') {
                return { ...part, payload: { ...part.payload, result: `processed ${part.payload.result}` } };
              }
              if (part.type !== 'tool-output-denied') return part;
              if (!upgraded) return null;
              declineInvocations++;
              if (mode === 'a processor throws on it') throw new Error('Cannot process the old decline.');
              return part;
            },
          },
        ],
      });
      const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore() });
      const harness = new Harness({ mastra, modes: [{ id: 'default', agentId: 'default' }], defaultModeId: 'default' });
      try {
        const session = await harness.session({ resourceId: 'u-pre-upgrade-decline-fails', threadId: { fresh: true } });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));
        expect(((await session.message({ content: 'delete and rename' })) as any).finishReason).toBe('suspended');
        const runId = session.getRecord().pendingResume!.runId;
        expect(
          ((await session.respondToToolApproval({ approved: false, reason: 'Keep it.' })) as any).finishReason,
        ).toBe('suspended');
        expect(session.getRecord().pendingResume).toMatchObject({ runId, toolCallId: 'rename-call' });
        expect((await removeStoredRunKeys(mastra, ['declinePublished'])).declinePublished).toBeGreaterThan(0);
        upgraded = true;

        const failure = (await session.respondToToolApproval({ approved: true }).then(
          () => undefined,
          (error: unknown) => error,
        )) as (Error & { cause?: unknown }) | undefined;

        // The rename ran once, ends once with its processed result and keeps its success receipt.
        expect(deleteExecute).not.toHaveBeenCalled();
        expect(renameExecute).toHaveBeenCalledOnce();
        expect(declineInvocations).toBe(1);
        expect(events.filter(event => event.type === 'tool_end' && event.toolCallId === 'rename-call')).toEqual([
          expect.objectContaining({ runId, toolName: 'renameFile', output: 'processed renamed', isError: false }),
        ]);
        const receipts = (session as any)._runToolReceipts.get(runId)?.receipts as Array<{ toolCallId: string }>;
        expect(receipts.filter(receipt => receipt.toolCallId === 'rename-call')).toEqual([
          { toolCallId: 'rename-call', toolName: 'renameFile', status: 'success' },
        ]);
        // A decline the processor failed on stays private; one onChunk failed on was published once.
        expect(events.filter(event => event.type === 'tool_end' && event.toolCallId === 'delete-call')).toEqual(
          deleteEnd === undefined ? [] : [expect.objectContaining({ runId, output: deleteEnd, isError: false })],
        );
        if (deleteEnd === undefined) expect(JSON.stringify(events)).not.toContain('Keep it.');
        expect(failure?.name).toBe('HarnessExecutionError');
        const causes: string[] = [];
        for (let next = failure?.cause; next instanceof Error; next = (next as { cause?: unknown }).cause) {
          causes.push(next.message);
        }
        expect(causes).toContain(
          mode === 'a processor throws on it'
            ? 'Cannot process the old decline.'
            : 'onChunk failed on the restored decline',
        );
        // The executed rename is not offered again, and the queue moves on.
        expect(events.filter(event => event.type === 'resume_failed')).toEqual([
          expect.objectContaining({ runId, retryable: false }),
        ]);
        expect(session.getRecord().pendingResume).toBeUndefined();
        for (const approved of [true, false]) {
          await expect(session.respondToToolApproval({ approved })).rejects.toMatchObject({
            name: 'HarnessValidationError',
          });
        }
        expect(renameExecute).toHaveBeenCalledOnce();
        expect(((await session.queue({ content: 'carry on' })) as any).text).toBe('Next turn.');
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each(['all calls settled', 'another call failed'] as const)(
    'ends an approved call that runs after a decline an earlier version left unpublished once, then ends the run when a processor blocks that decline (%s)',
    async branch => {
      const deleteExecute = vi.fn(async () => 'must not run');
      const renameExecute = vi.fn(async () => 'renamed');
      const otherExecute = vi.fn(async (): Promise<string> => {
        throw new Error('other failed');
      });
      const laterExecute = vi.fn(async () => 'must not run');
      const approvalTool = (id: string, execute: () => Promise<string>) =>
        createTool({ id, description: `${id} a file`, inputSchema: z.object({}), requireApproval: true, execute });
      let callCount = 0;
      const model = new MockLanguageModelV2({
        doStream: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            ++callCount === 1
              ? convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-batch', modelId: 'mock-model-id', timestamp: new Date(0) },
                  ...[
                    ['delete-call', 'deleteFile'],
                    ['rename-call', 'renameFile'],
                    // A failed call turns the mapping step to its branch for errors and pending calls.
                    ...(branch === 'another call failed' ? [['other-call', 'otherFile']] : []),
                  ].map(([toolCallId, toolName]) => ({
                    type: 'tool-call',
                    toolCallId,
                    toolName,
                    input: '{}',
                    providerExecuted: false,
                  })),
                  { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
                ])
              : // A later model step asks for another tool, which must never run.
                callCount === 2
                ? toolCallStream('later-call', 'laterFile', '{}')
                : textStream(['Next turn.']),
        }),
      });
      // As in the tests above, an earlier version left the decline unpublished: the processor withholds it until
      // the upgrade, and the mark is removed. After the upgrade the processor blocks it.
      let upgraded = false;
      let declineInvocations = 0;
      const delivered: Array<[string, string | undefined]> = [];
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'request both approvals in one response',
        model,
        tools: {
          deleteFile: approvalTool('deleteFile', deleteExecute),
          renameFile: approvalTool('renameFile', renameExecute),
          otherFile: createTool({
            id: 'otherFile',
            description: 'a call that fails',
            inputSchema: z.object({}),
            execute: otherExecute,
          }),
          laterFile: createTool({
            id: 'laterFile',
            description: 'a later call',
            inputSchema: z.object({}),
            execute: laterExecute,
          }),
        },
        defaultOptions: {
          onChunk: async chunk => {
            if (upgraded) delivered.push([chunk.type, (chunk.payload as { toolCallId?: string })?.toolCallId]);
          },
        },
        outputProcessors: [
          {
            id: 'earlier-version',
            processOutputStream: async ({ part, abort }) => {
              if (part.type === 'tool-result') {
                return { ...part, payload: { ...part.payload, result: `processed ${part.payload.result}` } };
              }
              if (part.type !== 'tool-output-denied') return part;
              if (!upgraded) return null;
              declineInvocations++;
              abort('The old decline stays private.');
            },
          },
        ],
      });
      const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore() });
      const harness = new Harness({ mastra, modes: [{ id: 'default', agentId: 'default' }], defaultModeId: 'default' });
      try {
        const session = await harness.session({
          resourceId: 'u-pre-upgrade-decline-blocked',
          threadId: { fresh: true },
        });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));
        expect(((await session.message({ content: 'delete and rename' })) as any).finishReason).toBe('suspended');
        const runId = session.getRecord().pendingResume!.runId;
        expect(
          ((await session.respondToToolApproval({ approved: false, reason: 'Keep it.' })) as any).finishReason,
        ).toBe('suspended');
        expect(session.getRecord().pendingResume).toMatchObject({ runId, toolCallId: 'rename-call' });
        expect((await removeStoredRunKeys(mastra, ['declinePublished'])).declinePublished).toBeGreaterThan(0);
        upgraded = true;
        const modelCallsBefore = callCount;

        const ended = (await session.respondToToolApproval({ approved: true })) as any;

        // The rename ran once and ends once, with its processed result and its success receipt.
        expect(deleteExecute).not.toHaveBeenCalled();
        expect(renameExecute).toHaveBeenCalledOnce();
        expect(declineInvocations).toBe(1);
        expect(events.filter(event => event.type === 'tool_end' && event.toolCallId === 'rename-call')).toEqual([
          expect.objectContaining({ runId, toolName: 'renameFile', output: 'processed renamed', isError: false }),
        ]);
        expect(
          (ended.harnessToolReceipts as Array<{ toolCallId: string }>).filter(
            receipt => receipt.toolCallId === 'rename-call',
          ),
        ).toEqual([{ toolCallId: 'rename-call', toolName: 'renameFile', status: 'success' }]);
        // The blocked decline stays private: nothing delivers it, and nothing ends it.
        expect(delivered.filter(([type]) => type === 'tool-output-denied')).toEqual([]);
        expect(events.filter(event => event.type === 'tool_end' && event.toolCallId === 'delete-call')).toEqual([]);
        expect(JSON.stringify(events)).not.toContain('Keep it.');
        // The block ends the run with its tripwire: no later model step, and no later tool runs.
        expect(ended.tripwire).toMatchObject({ reason: 'The old decline stays private.' });
        expect(callCount).toBe(modelCallsBefore);
        expect(laterExecute).not.toHaveBeenCalled();
        if (branch === 'another call failed') {
          expect(otherExecute).toHaveBeenCalledOnce();
          expect(events.filter(event => event.type === 'tool_end' && event.toolCallId === 'other-call')).toEqual([
            expect.objectContaining({ runId, toolName: 'otherFile', isError: true }),
          ]);
        }
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each(['blocks', 'throws', 'lets through'] as const)(
    'keeps a later call behind a declined one whose permission turned to allow while it waited (decline processor %s)',
    async outcome => {
      const executions: string[] = [];
      const fileTool = (id: string) =>
        createTool({
          id,
          description: `${id} a file`,
          inputSchema: z.object({}),
          execute: async () => {
            executions.push(id);
            return `${id} done`;
          },
        });
      let callCount = 0;
      const model = new MockLanguageModelV2({
        doStream: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            ++callCount === 1
              ? convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-batch', modelId: 'mock-model-id', timestamp: new Date(0) },
                  ...[
                    ['delete-call', 'deleteFile'],
                    ['rename-call', 'renameFile'],
                  ].map(([toolCallId, toolName]) => ({
                    type: 'tool-call',
                    toolCallId,
                    toolName,
                    input: '{}',
                    providerExecuted: false,
                  })),
                  { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
                ])
              : textStream(['Renamed, not deleted.']),
        }),
      });
      let enterDecline!: () => void;
      let releaseDecline!: () => void;
      const declineEntered = new Promise<void>(resolve => (enterDecline = resolve));
      const declineReleased = new Promise<void>(resolve => (releaseDecline = resolve));
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'delete, then rename',
        model,
        tools: { deleteFile: fileTool('deleteFile'), renameFile: fileTool('renameFile') },
        // The called strategy sizes a batch by the calls in it: with no call asking, both run at once.
        defaultOptions: { toolCallConcurrency: { strategy: 'called', limit: 2 } },
        outputProcessors: [
          {
            id: 'decline-guard',
            processOutputStream: async ({ part, abort }) => {
              if (part.type !== 'tool-output-denied') return part;
              enterDecline();
              await declineReleased;
              if (outcome === 'blocks') abort('The decline stays private.');
              if (outcome === 'throws') throw new Error('The decline guard failed.');
              return part;
            },
          },
        ],
      });
      const harness = newHarness(agent);
      try {
        const session = await harness.session({ resourceId: `u-policy-turned-${outcome}`, threadId: { fresh: true } });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));
        await session.permissions.setPolicy({ toolName: 'deleteFile', policy: 'ask' });
        await session.permissions.setPolicy({ toolName: 'renameFile', policy: 'allow' });
        expect(((await session.message({ content: 'delete and rename' })) as any).finishReason).toBe('suspended');
        expect(session.getRecord().pendingResume).toMatchObject({ toolCallId: 'delete-call' });
        expect(executions).toEqual([]);
        // While the delete waits, its permission turns to allow, so nothing in the batch asks any more.
        await session.permissions.setPolicy({ toolName: 'deleteFile', policy: 'allow' });

        const answered = session.respondToToolApproval({ approved: false, reason: 'Keep it.' }).then(
          result => result as any,
          (error: unknown) => error as Error,
        );
        await declineEntered;
        await new Promise(resolve => setTimeout(resolve, 150));
        // The decline can still end the batch, so the rename does not run beside it.
        expect(executions).toEqual([]);
        releaseDecline();
        const result = await answered;

        // A blocked or failed decline ends the batch at the delete; one that goes through lets the
        // rename run, once.
        expect(executions).toEqual(outcome === 'lets through' ? ['renameFile'] : []);
        expect(events.flatMap(event => (event.type === 'tool_approval_required' ? [event.toolCallId] : []))).toEqual([
          'delete-call',
        ]);
        if (outcome === 'throws') expect(result).toMatchObject({ name: 'HarnessExecutionError' });
        else expect(result.finishReason).toBe(outcome === 'blocks' ? 'other' : 'stop');
      } finally {
        await harness.shutdown();
      }
    },
    30000,
  );

  /**
   * A harness whose agent asks for approval of one `deleteFile` call, then answers 'Next turn.', and whose output
   * processor fails on the first decline; and a session whose queued turn parks on that approval. `open` makes another
   * harness over the same store.
   */
  const startFailingSingleDecline = async (resourceId: string) => {
    const execute = vi.fn(async () => 'must not run');
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: ++callCount === 1 ? toolCallStream('delete-call', 'deleteFile', '{}') : textStream(['Next turn.']),
      }),
    });
    const declines = { count: 0 };
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use deleteFile',
      model,
      tools: {
        deleteFile: createTool({
          id: 'deleteFile',
          description: 'delete a file',
          inputSchema: z.object({}),
          requireApproval: true,
          execute,
        }),
      },
      outputProcessors: [
        {
          id: 'decline-redactor',
          processOutputStream: async ({ part }) => {
            if (part.type === 'tool-output-denied' && ++declines.count === 1) {
              throw new Error('The decline redactor failed.');
            }
            return part;
          },
        },
      ],
    });
    const storage = new InMemoryStore();
    const open = () =>
      new Harness({
        agents: { default: agent } as any,
        storage,
        modes: [{ id: 'default', agentId: 'default' }],
        defaultModeId: 'default',
      });
    const harness = open();
    const session = await harness.session({ resourceId, threadId: { fresh: true } });
    const events: HarnessEvent[] = [];
    session.subscribe(event => events.push(event));
    void session.queue({ content: 'delete it' }).catch(() => undefined);
    await waitFor(
      () => session.getRecord().pendingResume?.queuedItemId !== undefined && !session.isRunning(),
      'queued approval to become resumable',
    );
    const pending = session.getRecord().pendingResume!;
    /** Fails the first read of the run's `agentic-loop` row that `fails` picks, once. */
    const failOneRunRead = async (fails: (row: unknown) => boolean) => {
      const workflows = (await harness.mastra.getStorage()!.getStore('workflows'))!;
      const read = workflows.getWorkflowRunById.bind(workflows);
      let failed = false;
      vi.spyOn(workflows, 'getWorkflowRunById').mockImplementation(async args => {
        const row = await read(args);
        if (!failed && args.workflowName === 'agentic-loop' && args.runId === pending.runId && fails(row)) {
          failed = true;
          throw new Error('The workflow store could not be read.');
        }
        return row;
      });
      return () => failed;
    };
    /** Hides the run's `agentic-loop` row and snapshot until the returned function shows them again. */
    const hideRun = async () => {
      const workflows = (await harness.mastra.getStorage()!.getStore('workflows'))!;
      const readRun = workflows.getWorkflowRunById.bind(workflows);
      const readSnapshot = workflows.loadWorkflowSnapshot.bind(workflows);
      let hidden = true;
      const hides = (args: { workflowName: string; runId: string }) =>
        hidden && args.workflowName === 'agentic-loop' && args.runId === pending.runId;
      vi.spyOn(workflows, 'getWorkflowRunById').mockImplementation(async args => (hides(args) ? null : readRun(args)));
      vi.spyOn(workflows, 'loadWorkflowSnapshot').mockImplementation(async args =>
        hides(args) ? null : readSnapshot(args),
      );
      return () => {
        hidden = false;
      };
    };
    return { open, harness, session, events, pending, execute, declines, failOneRunRead, hideRun };
  };

  it('closes a single declined call whose decline an output processor fails on, and lets the queue move on', async () => {
    const { harness, session, events, pending, execute, declines } =
      await startFailingSingleDecline('u-failed-single-decline');
    try {
      await expect(session.respondToToolApproval({ approved: false, reason: 'Keep it.' })).rejects.toMatchObject({
        name: 'HarnessExecutionError',
      });

      expect(execute).not.toHaveBeenCalled();
      expect(declines.count).toBe(1);
      expect(events.filter(event => event.type === 'tool_end')).toEqual([]);
      expect(JSON.stringify(events)).not.toContain('Keep it.');
      expect(events.filter(event => event.type === 'resume_failed')).toEqual([
        expect.objectContaining({ runId: pending.runId, retryable: false }),
      ]);
      expect(session.getRecord().pendingResume).toBeUndefined();
      expect(await session.lookupQueueResult(pending.queuedItemId!)).toMatchObject({ status: 'failed' });
      // A second answer of either kind finds nothing to answer instead of a run without a snapshot.
      for (const approved of [true, false]) {
        await expect(session.respondToToolApproval({ approved })).rejects.toMatchObject({
          name: 'HarnessValidationError',
        });
      }
      expect(execute).not.toHaveBeenCalled();
      expect(((await session.queue({ content: 'carry on' })) as any).text).toBe('Next turn.');
    } finally {
      await harness.shutdown();
    }
  });

  it('keeps a single declined call answerable while its failed run cannot be read, and closes it once an answer finds no suspended run left', async () => {
    const { harness, session, events, pending, execute, declines, failOneRunRead } =
      await startFailingSingleDecline('u-failed-decline-unread');
    try {
      // The run fails on the decline and removes its snapshot; the read that would show it then fails.
      const failedRead = await failOneRunRead(row => declines.count === 1 && row == null);
      await expect(session.respondToToolApproval({ approved: false, reason: 'Keep it.' })).rejects.toMatchObject({
        name: 'HarnessExecutionError',
      });
      expect(failedRead()).toBe(true);
      // Whether the run consumed the suspension is unknown: the call stays answerable.
      expect(events.filter(event => event.type === 'resume_failed')).toEqual([
        expect.objectContaining({ runId: pending.runId, retryable: true }),
      ]);
      expect(session.getRecord().pendingResume).toMatchObject({ runId: pending.runId, toolCallId: 'delete-call' });
      // A turn queued now waits behind the call.
      const next = session.queue({ content: 'carry on' });

      // The next answer finds no suspended run: the failed run consumed it. The call closes as failed, for good,
      // and the queue moves on.
      await expect(session.respondToToolApproval({ approved: true })).rejects.toMatchObject({
        name: 'HarnessExecutionError',
      });
      expect(events.filter(event => event.type === 'resume_failed')).toEqual([
        expect.objectContaining({ runId: pending.runId, retryable: true }),
        expect.objectContaining({ runId: pending.runId, retryable: false }),
      ]);
      expect(await session.lookupQueueResult(pending.queuedItemId!)).toMatchObject({ status: 'failed' });
      expect(((await next) as any).text).toBe('Next turn.');
      expect(session.getRecord().pendingResume).toBeUndefined();
      await expect(session.respondToToolApproval({ approved: false })).rejects.toMatchObject({
        name: 'HarnessValidationError',
      });
      expect(execute).not.toHaveBeenCalled();
      expect(declines.count).toBe(1);
      expect(events.filter(event => event.type === 'tool_end')).toEqual([]);
    } finally {
      await harness.shutdown();
    }
  });

  it('closes a declined call whose failed run could not be read once an answer in a harness reopened over the same store finds no suspended run left', async () => {
    const resourceId = 'u-failed-decline-unread-reopened';
    const started = await startFailingSingleDecline(resourceId);
    const { open, pending, execute, declines, failOneRunRead } = started;
    let harness = started.harness;
    try {
      const failedRead = await failOneRunRead(row => declines.count === 1 && row == null);
      await expect(
        started.session.respondToToolApproval({ approved: false, reason: 'Keep it.' }),
      ).rejects.toMatchObject({ name: 'HarnessExecutionError' });
      expect(failedRead()).toBe(true);
      expect(started.events.filter(event => event.type === 'resume_failed')).toEqual([
        expect.objectContaining({ runId: pending.runId, retryable: true }),
      ]);
      const threadId = started.session.threadId;
      await harness.shutdown();

      // Another harness over the same store opens the session: the call is still waiting for an answer.
      harness = open();
      const session = await harness.session({ resourceId, threadId });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      expect(session.getRecord().pendingResume).toMatchObject({ runId: pending.runId, toolCallId: 'delete-call' });
      const next = session.queue({ content: 'carry on' });

      // Its answer finds no suspended run: the run that failed unread consumed it. The call closes as failed, for
      // good, and the queue moves on.
      await expect(session.respondToToolApproval({ approved: true })).rejects.toMatchObject({
        name: 'HarnessExecutionError',
        cause: expect.objectContaining({ id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND' }),
      });
      expect(events.filter(event => event.type === 'resume_failed')).toEqual([
        expect.objectContaining({ runId: pending.runId, retryable: false }),
      ]);
      expect(session.getRecord().pendingResume).toBeUndefined();
      expect(await session.lookupQueueResult(pending.queuedItemId!)).toMatchObject({ status: 'failed' });
      expect(((await next) as any).text).toBe('Next turn.');
      await expect(session.respondToToolApproval({ approved: false })).rejects.toMatchObject({
        name: 'HarnessValidationError',
      });
      expect(execute).not.toHaveBeenCalled();
      expect(declines.count).toBe(1);
    } finally {
      await harness.shutdown();
    }
  });

  it('keeps a single approval answerable when an answer finds no suspended run but no run of it failed unread', async () => {
    const { harness, session, events, pending, execute, hideRun } =
      await startFailingSingleDecline('u-missing-run-answerable');
    try {
      const show = await hideRun();
      await expect(session.respondToToolApproval({ approved: true })).rejects.toMatchObject({
        name: 'HarnessExecutionError',
        cause: expect.objectContaining({ id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND' }),
      });
      expect(events.filter(event => event.type === 'resume_failed')).toEqual([
        expect.objectContaining({ runId: pending.runId, retryable: true }),
      ]);
      expect(session.getRecord().pendingResume).toMatchObject({ runId: pending.runId, toolCallId: 'delete-call' });
      expect(execute).not.toHaveBeenCalled();

      show();
      expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('stop');
      expect(execute).toHaveBeenCalledTimes(1);
      expect(await session.lookupQueueResult(pending.queuedItemId!)).toMatchObject({ status: 'completed' });
    } finally {
      await harness.shutdown();
    }
  });

  it('keeps a single approval answerable when the resume cannot read its run before it answers, and answers it once', async () => {
    const { harness, session, events, pending, execute, declines, failOneRunRead } =
      await startFailingSingleDecline('u-unread-before-answer');
    try {
      // The resume's own read of the suspended run fails, before any answer is dispatched.
      const failedRead = await failOneRunRead(() => declines.count === 0);
      await expect(session.respondToToolApproval({ approved: true })).rejects.toMatchObject({
        name: 'HarnessExecutionError',
      });
      expect(failedRead()).toBe(true);
      expect(events.filter(event => event.type === 'resume_failed')).toEqual([
        expect.objectContaining({ runId: pending.runId, retryable: true }),
      ]);
      expect(session.getRecord().pendingResume).toMatchObject({ runId: pending.runId, toolCallId: 'delete-call' });
      expect(execute).not.toHaveBeenCalled();

      expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('stop');
      expect(execute).toHaveBeenCalledTimes(1);
      expect(session.getRecord().pendingResume).toBeUndefined();
      expect(await session.lookupQueueResult(pending.queuedItemId!)).toMatchObject({ status: 'completed' });
      expect(((await session.queue({ content: 'carry on' })) as any).text).toBe('Next turn.');
    } finally {
      await harness.shutdown();
    }
  });

  it('keeps a declined call classified as declined when its resumed segment cannot register', async () => {
    const execute = vi.fn(async () => 'must not run');
    const approvalTool = createTool({
      id: 'unregisteredDecline',
      description: 'approval declined in a segment whose registration cannot be published',
      inputSchema: z.object({}),
      requireApproval: true,
      execute,
    });
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream:
          ++callCount === 1
            ? toolCallStream('unregistered-decline-call', 'unregisteredDecline', '{}')
            : textStream(['Not done, as you asked.']),
      }),
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use unregisteredDecline',
      model,
      tools: { unregisteredDecline: approvalTool },
    });
    // The second `run-registered` is the resumed segment's: it fails before any delivery.
    const pubsub = new DelayedDeliveryPubSub(0, 'run-registered', 2);
    const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
    const harness = new Harness({
      mastra,
      modes: [{ id: 'default', agentId: 'default' }],
      defaultModeId: 'default',
    });
    try {
      const session = await harness.session({ resourceId: 'u-unregistered-decline', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      void session.queue({ content: 'run the declined action' }).catch(() => undefined);
      await waitFor(
        () => session.getRecord().pendingResume?.queuedItemId !== undefined && !session.isRunning(),
        'queued approval to become resumable',
      );
      const pending = session.getRecord().pendingResume!;

      const rejection = await session.respondToToolApproval({ approved: false, reason: 'Not this time.' }).then(
        () => undefined,
        error => error,
      );

      expect(rejection).toMatchObject({ name: 'HarnessExecutionError' });
      expect((rejection as { cause: AgentThreadOutputDrainError }).cause.reason).toBe('registration-publish-failed');
      expect(execute).not.toHaveBeenCalled();
      expect(
        events.filter(event => event.type === 'tool_end' && event.toolCallId === 'unregistered-decline-call'),
      ).toEqual([
        expect.objectContaining({
          runId: pending.runId,
          toolName: 'unregisteredDecline',
          output: 'Not this time.',
          isError: false,
        }),
      ]);
      // The completed queue item keeps the run's tool evidence: the declined call never ran.
      expect(await session.lookupQueueResult(pending.queuedItemId!)).toMatchObject({
        status: 'completed',
        result: {
          harnessToolReceipts: [
            { toolCallId: 'unregistered-decline-call', toolName: 'unregisteredDecline', status: 'error' },
          ],
        },
      });
    } finally {
      await harness.shutdown();
    }
  });

  it('ends a declined call with its decline when the batch parks again in a segment that cannot register', async () => {
    const declinedExecute = vi.fn(async () => 'must not run');
    const pendingExecute = vi.fn(async () => 'must not run');
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream:
          ++callCount === 1
            ? convertArrayToReadableStream([
                { type: 'stream-start', warnings: [] },
                { type: 'response-metadata', id: 'id-batch', modelId: 'mock-model-id', timestamp: new Date(0) },
                {
                  type: 'tool-call',
                  toolCallId: 'unregistered-declined-call',
                  toolName: 'declinedBatchApproval',
                  input: '{}',
                  providerExecuted: false,
                },
                {
                  type: 'tool-call',
                  toolCallId: 'unregistered-pending-call',
                  toolName: 'pendingBatchApproval',
                  input: '{}',
                  providerExecuted: false,
                },
                { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
              ])
            : textStream(['unexpected continuation']),
      }),
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'request both approvals in one response',
      model,
      tools: {
        declinedBatchApproval: createTool({
          id: 'declinedBatchApproval',
          description: 'first approval of the batch, declined',
          inputSchema: z.object({}),
          requireApproval: true,
          execute: declinedExecute,
        }),
        pendingBatchApproval: createTool({
          id: 'pendingBatchApproval',
          description: 'second approval of the batch, parks the run again',
          inputSchema: z.object({}),
          requireApproval: true,
          execute: pendingExecute,
        }),
      },
    });
    // The second `run-registered` is the resumed segment's: it fails before any delivery.
    const pubsub = new DelayedDeliveryPubSub(0, 'run-registered', 2);
    const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
    const harness = new Harness({ mastra, modes: [{ id: 'default', agentId: 'default' }], defaultModeId: 'default' });
    try {
      const session = await harness.session({ resourceId: 'u-unregistered-batch', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      const suspended = (await session.message({ content: 'run both actions' })) as any;
      expect(suspended.finishReason).toBe('suspended');
      const pending = session.getRecord().pendingResume!;
      expect(pending).toMatchObject({ toolCallId: 'unregistered-declined-call' });

      const rejection = await session.respondToToolApproval({ approved: false, reason: 'Not this one.' }).then(
        () => undefined,
        error => error,
      );

      expect((rejection as { cause?: AgentThreadOutputDrainError })?.cause?.reason).toBe('registration-publish-failed');
      expect(declinedExecute).not.toHaveBeenCalled();
      expect(pendingExecute).not.toHaveBeenCalled();
      expect(
        events.filter(event => event.type === 'tool_end' && event.toolCallId === 'unregistered-declined-call'),
      ).toEqual([
        expect.objectContaining({
          runId: pending.runId,
          toolName: 'declinedBatchApproval',
          output: 'Not this one.',
          isError: false,
        }),
      ]);
    } finally {
      await harness.shutdown();
    }
  });

  it('ends a declined call with its decline, not an earlier result under the same id, when its segment cannot register', async () => {
    const approvalExecute = vi.fn(async () => 'must not run');
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream:
          ++callCount === 1
            ? toolCallStream('reused-call', 'lookupBeforeApproval', '{}')
            : callCount === 2
              ? toolCallStream('reused-call', 'reusedIdApproval', '{}')
              : textStream(['Not done, as you asked.']),
      }),
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'look up, then use reusedIdApproval',
      model,
      tools: {
        lookupBeforeApproval: createTool({
          id: 'lookupBeforeApproval',
          description: 'an ordinary call that succeeds first under the reused id',
          inputSchema: z.object({}),
          execute: async () => 'first result',
        }),
        reusedIdApproval: createTool({
          id: 'reusedIdApproval',
          description: 'approval declined under an id the run used before',
          inputSchema: z.object({}),
          requireApproval: true,
          execute: approvalExecute,
        }),
      },
    });
    // The second `run-registered` is the resumed segment's: it fails before any delivery.
    const pubsub = new DelayedDeliveryPubSub(0, 'run-registered', 2);
    const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
    const harness = new Harness({ mastra, modes: [{ id: 'default', agentId: 'default' }], defaultModeId: 'default' });
    try {
      const session = await harness.session({ resourceId: 'u-unregistered-reuse', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      const suspended = (await session.message({ content: 'look up, then act' })) as any;
      expect(suspended.finishReason).toBe('suspended');
      const pending = session.getRecord().pendingResume!;
      expect(pending).toMatchObject({ toolCallId: 'reused-call', toolName: 'reusedIdApproval' });

      const rejection = await session.respondToToolApproval({ approved: false, reason: 'Not again.' }).then(
        () => undefined,
        error => error,
      );

      expect((rejection as { cause?: AgentThreadOutputDrainError })?.cause?.reason).toBe('registration-publish-failed');
      expect(approvalExecute).not.toHaveBeenCalled();
      expect(
        events
          .filter(event => event.type === 'tool_end' && event.toolCallId === 'reused-call')
          .map(event => [(event as any).toolName, (event as any).output, (event as any).isError]),
      ).toEqual([
        ['lookupBeforeApproval', 'first result', false],
        ['reusedIdApproval', 'Not again.', false],
      ]);
    } finally {
      await harness.shutdown();
    }
  });

  it('does not end an approved call with a recalled decline under the same id when its segment cannot register', async () => {
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream:
          ++callCount === 1
            ? toolCallStream('reused-call', 'declinedEarlier', '{}')
            : callCount === 3
              ? toolCallStream('reused-call', 'failingApproval', '{}')
              : textStream(['Understood.']),
      }),
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use the approval tools',
      model,
      memory: new MockMemory(),
      tools: {
        declinedEarlier: createTool({
          id: 'declinedEarlier',
          description: 'declined in the first turn under the id the second turn reuses',
          inputSchema: z.object({}),
          requireApproval: true,
          execute: async () => 'must not run',
        }),
        failingApproval: createTool({
          id: 'failingApproval',
          description: 'approved in the second turn, then fails',
          inputSchema: z.object({}),
          requireApproval: true,
          execute: async () => {
            throw new Error('tool failed');
          },
        }),
      },
    });
    // Turn 1 registers twice (message, resume); the fourth `run-registered` is
    // turn 2's resumed segment, and it fails before any delivery.
    const pubsub = new DelayedDeliveryPubSub(0, 'run-registered', 4);
    const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
    const harness = new Harness({ mastra, modes: [{ id: 'default', agentId: 'default' }], defaultModeId: 'default' });
    try {
      const session = await harness.session({ resourceId: 'u-unregistered-recalled', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      expect(((await session.message({ content: 'first turn' })) as any).finishReason).toBe('suspended');
      await session.respondToToolApproval({ approved: false, reason: 'Old no.' });
      expect(((await session.message({ content: 'second turn' })) as any).finishReason).toBe('suspended');
      expect(session.getRecord().pendingResume).toMatchObject({
        toolCallId: 'reused-call',
        toolName: 'failingApproval',
      });

      const rejection = await session.respondToToolApproval({ approved: true }).then(
        () => undefined,
        error => error,
      );

      expect((rejection as { cause?: AgentThreadOutputDrainError })?.cause?.reason).toBe('registration-publish-failed');
      const ends = events
        .filter(event => event.type === 'tool_end' && event.toolCallId === 'reused-call')
        .map(event => [(event as any).toolName, (event as any).output, (event as any).isError]);
      expect(ends).toHaveLength(2);
      expect(ends[0]).toEqual(['declinedEarlier', 'Old no.', false]);
      expect(ends[1]![0]).toBe('failingApproval');
      expect(ends[1]![1]).not.toBe('Old no.');
      expect(ends[1]![2]).toBe(true);
    } finally {
      await harness.shutdown();
    }
  });
});

describe('Harness v1 real-agent E2E — an unregistered resumed segment ends its call with the terminal it produced', () => {
  /**
   * Rejects the first `run-registered` published after `failNextRegistration()`: before delivery, or
   * after delivering it to this process's subscribers. With `opening`, the first `stream-part` published
   * after that rejects too, stalls until `releaseStalledPublications()`, or is held until then and published.
   * `holdNextStreamPart()` holds the next `stream-part`; `delayStreamParts()` slows every later one.
   * `delayRegistrationFailure()` reports the next failure of a registration delivered first that much later.
   */
  class ArmedRegistrationFailurePubSub extends DelayedDeliveryPubSub {
    private armed: 'before-delivery' | 'after-delivery' | undefined;
    private armedOpening: 'rejects' | 'stalls' | 'holds' | undefined;
    private streamPartDelayMs = 0;
    private registrationFailureDelayMs = 0;
    private readonly stalled = new Set<() => void>();
    /** Per run id, the `stream-part` publications started. */
    readonly streamParts = new Map<string, number>();

    constructor() {
      super(0);
    }

    failNextRegistration(
      when: 'before-delivery' | 'after-delivery' = 'before-delivery',
      opening?: 'rejects' | 'stalls' | 'holds',
    ): void {
      this.armed = when;
      this.armedOpening = opening;
    }

    holdNextStreamPart(): void {
      this.armedOpening = 'holds';
    }

    delayStreamParts(ms: number): void {
      this.streamPartDelayMs = ms;
    }

    delayRegistrationFailure(ms: number): void {
      this.registrationFailureDelayMs = ms;
    }

    /** The publications stalled or held now. */
    get waiting(): number {
      return this.stalled.size;
    }

    /** Ends the stalls: a stalled publication rejects, so the broker comes back as failed; a held one goes out. */
    releaseStalledPublications(): void {
      for (const release of this.stalled) release();
      this.stalled.clear();
    }

    override async publish(topic: string, event: Omit<Event, 'id' | 'createdAt'>): Promise<void> {
      const armed = this.armed;
      const type = (event.data as { type?: string } | undefined)?.type;
      if (armed && type === 'run-registered') {
        this.armed = undefined;
        if (armed === 'after-delivery') {
          await super.publish(topic, event);
          const delay = this.registrationFailureDelayMs;
          this.registrationFailureDelayMs = 0;
          if (delay > 0) await new Promise(resolve => setTimeout(resolve, delay));
        }
        throw new Error('injected run-registered publication failure');
      }
      if (type === 'stream-part') this.streamParts.set(event.runId, (this.streamParts.get(event.runId) ?? 0) + 1);
      const opening = this.armedOpening;
      if (!armed && opening && type === 'stream-part') {
        this.armedOpening = undefined;
        if (opening !== 'rejects') await new Promise<void>(release => this.stalled.add(release));
        if (opening !== 'holds') throw new Error('injected stream-part publication failure');
      }
      if (type === 'stream-part' && this.streamPartDelayMs > 0) {
        await new Promise(resolve => setTimeout(resolve, this.streamPartDelayMs));
      }
      return super.publish(topic, event);
    }
  }

  /** A mock model that plays `steps` in order, one per provider call. */
  const scripted = (steps: Array<() => ReadableStream<any>>) => {
    let call = 0;
    return new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: (steps[call++] ?? (() => textStream(['unexpected step'])))(),
      }),
    });
  };

  async function start(agent: Agent<any, any, any>, extra: { replay?: InMemoryHarness; modes?: any[] } = {}) {
    const pubsub = new ArmedRegistrationFailurePubSub();
    const storage = new InMemoryStore();
    const mastra = new Mastra({ agents: { default: agent }, storage, pubsub });
    const harness = new Harness({
      mastra,
      modes: extra.modes ?? [{ id: 'default', agentId: 'default' }],
      defaultModeId: 'default',
      ...(extra.replay ? { sessions: { storage: extra.replay } } : {}),
    });
    const session = await harness.session({ resourceId: 'u-unregistered-terminal', threadId: { fresh: true } });
    const events: HarnessEvent[] = [];
    session.subscribe(event => events.push(event));
    // Queued, so the completed queue item keeps the run's tool receipts.
    void session.queue({ content: 'go' }).catch(() => undefined);
    await waitFor(
      () => session.getRecord().pendingResume?.queuedItemId !== undefined && !session.isRunning(),
      'queued approval to become resumable',
    );
    const pending = session.getRecord().pendingResume!;
    /** Answers the parked call in a resumed segment whose registration fails. */
    const respondUnregistered = async (
      response: { approved: boolean; reason?: string },
      failure: 'before-delivery' | 'after-delivery' = 'before-delivery',
      opening?: 'rejects' | 'stalls' | 'holds',
    ) => {
      pubsub.failNextRegistration(failure, opening);
      const rejection = await session.respondToToolApproval(response).then(
        () => undefined,
        error => error,
      );
      expect((rejection as { cause?: AgentThreadOutputDrainError })?.cause?.reason).toBe('registration-publish-failed');
    };
    const toolEnds = (toolCallId: string) =>
      events.filter(event => event.type === 'tool_end' && event.toolCallId === toolCallId);
    const receipts = async () =>
      ((await session.lookupQueueResult(pending.queuedItemId!)) as { result?: { harnessToolReceipts?: unknown[] } })
        ?.result?.harnessToolReceipts ?? [];
    /** Another harness over the same store, as a process started after this one's would open it. */
    const open = () =>
      new Harness({
        mastra: new Mastra({ agents: { default: agent }, storage, pubsub: new ArmedRegistrationFailurePubSub() }),
        modes: extra.modes ?? [{ id: 'default', agentId: 'default' }],
        defaultModeId: 'default',
      });
    /** Fails the first read of the run's `agentic-loop` row that `fails` picks, once; tells whether it did. */
    const failOneRunRead = async (fails: (row: unknown) => boolean) => {
      const workflows = (await storage.getStore('workflows'))!;
      const read = workflows.getWorkflowRunById.bind(workflows);
      let failed = false;
      vi.spyOn(workflows, 'getWorkflowRunById').mockImplementation(async args => {
        const row = await read(args);
        if (!failed && args.workflowName === 'agentic-loop' && args.runId === pending.runId && fails(row)) {
          failed = true;
          throw new Error('The workflow store could not be read.');
        }
        return row;
      });
      return () => failed;
    };
    return {
      harness,
      session,
      events,
      pending,
      respondUnregistered,
      toolEnds,
      receipts,
      pubsub,
      mastra,
      open,
      failOneRunRead,
    };
  }

  /** The model steps of a next turn: a call that asks for approval, then an answer. */
  const nextTurnSteps = [() => toolCallStream('again-call', 'deleteFile', '{}'), () => textStream(['Next turn.'])];

  /**
   * Takes a next turn on the session, which parks on `again-call`, and approves it: the call starts and ends once
   * (with `output`) and has its receipt. The caller checks that it ran once.
   */
  const expectNextTurnAnswered = async (
    session: Awaited<ReturnType<typeof start>>['session'],
    events: HarnessEvent[],
    output: unknown,
  ) => {
    const from = events.length;
    expect(((await session.message({ content: 'next message' })) as any).finishReason).toBe('suspended');
    expect(session.getRecord().pendingResume).toMatchObject({ toolCallId: 'again-call', toolName: 'deleteFile' });
    const answered = (await session.respondToToolApproval({ approved: true })) as any;
    expect(answered.finishReason).toBe('stop');
    const next = events.slice(from);
    expect(next.filter(event => event.type === 'tool_start' && event.toolCallId === 'again-call')).toHaveLength(1);
    expect(next.filter(event => event.type === 'tool_end' && event.toolCallId === 'again-call')).toEqual([
      expect.objectContaining({ toolName: 'deleteFile', output, isError: false }),
    ]);
    expect(answered.harnessToolReceipts).toEqual([
      { toolCallId: 'again-call', toolName: 'deleteFile', status: 'success' },
    ]);
  };

  const approvalAgent = (processor?: Processor, extra: Partial<AgentConfig> = {}) =>
    new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use deleteFile',
      model: scripted([() => toolCallStream('delete-call', 'deleteFile', '{}'), () => textStream(['Kept it.'])]),
      tools: {
        deleteFile: createTool({
          id: 'deleteFile',
          description: 'deletes a file',
          inputSchema: z.object({}),
          requireApproval: true,
          execute: async () => 'must not run',
        }),
      },
      ...(processor ? { outputProcessors: [processor] } : {}),
      ...extra,
    });

  it.each([
    [
      'rewritten',
      (part: any) =>
        part.type === 'tool-output-denied'
          ? { ...part, payload: { ...part.payload, approval: { ...part.payload.approval, reason: '[hidden]' } } }
          : part,
      { output: '[hidden]', isError: false },
      [{ toolCallId: 'delete-call', toolName: 'deleteFile', status: 'error' }],
    ],
    [
      'withheld',
      (part: any) => (part.type === 'tool-output-denied' ? null : part),
      {
        output: { unavailable: true, reason: 'resumed tool result was unavailable after run registration failed' },
        isError: true,
      },
      [],
    ],
  ] as const)(
    'ends a declined call with the decline an output processor %s, live and on replay',
    async (_label, processPart, expectedEnd, expectedReceipts) => {
      const replay = new InMemoryHarness({ db: new InMemoryDB() });
      const agent = approvalAgent({
        id: 'decline-processor',
        processOutputStream: async ({ part }) => processPart(part),
      });
      const { harness, session, pending, respondUnregistered, toolEnds, receipts } = await start(agent, { replay });
      try {
        await respondUnregistered({ approved: false, reason: 'PF_RAW_DECLINE_REASON' });

        const live = toolEnds('delete-call');
        expect(live).toEqual([
          expect.objectContaining({ runId: pending.runId, toolName: 'deleteFile', ...expectedEnd }),
        ]);
        await session._flushEventPersistence();
        const replayState = await replay.getSessionEventReplayState({
          sessionId: session.id,
          resourceId: session.resourceId,
          threadId: session.threadId,
        });
        const rows = await replay.listSessionEvents({
          sessionId: session.id,
          resourceId: session.resourceId,
          threadId: session.threadId,
          epoch: replayState!.epoch,
          afterSequence: 0,
          limit: 100,
        });
        const replayed = rows
          .map(row => row.event)
          .filter(event => event.type === 'tool_end' && event.toolCallId === 'delete-call');
        expect(replayed).toEqual(live);
        expect(JSON.stringify({ live, replayed })).not.toContain('PF_RAW_DECLINE_REASON');
        expect(await receipts()).toEqual(expectedReceipts);
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each([
    ['registers', undefined],
    ['cannot register', 'before-delivery'],
    ['cannot register after delivering its registration', 'after-delivery'],
  ] as const)(
    'runs the stream transform once and ends a declined call with what it made when its resumed segment %s',
    async (_label, failure) => {
      let transforms = 0;
      const agent = approvalAgent(undefined, {
        defaultOptions: {
          experimentalTransform: () => {
            transforms++;
            return new TransformStream({
              transform(chunk: any, controller) {
                // Edits the part in place, as a transform may.
                if (chunk?.type === 'tool-output-denied') chunk.payload.approval.reason += '!';
                controller.enqueue(chunk);
              },
            });
          },
        },
      });
      const { harness, session, pending, respondUnregistered, toolEnds, receipts } = await start(agent);
      try {
        transforms = 0;
        if (failure === undefined) await session.respondToToolApproval({ approved: false, reason: 'Keep it.' });
        else await respondUnregistered({ approved: false, reason: 'Keep it.' }, failure);

        expect(transforms).toBe(1);
        expect(toolEnds('delete-call')).toEqual([
          expect.objectContaining({
            runId: pending.runId,
            toolName: 'deleteFile',
            output: 'Keep it.!',
            isError: false,
          }),
        ]);
        expect(await receipts()).toEqual([{ toolCallId: 'delete-call', toolName: 'deleteFile', status: 'error' }]);
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each([
    ['an approved call', 'before', 'rejects'],
    ['an approved call', 'before', 'stalls'],
    ['an approved call', 'after', 'rejects'],
    ['an approved call', 'after', 'stalls'],
    ['a declined call', 'before', 'rejects'],
    ['a declined call', 'before', 'stalls'],
    ['a declined call', 'after', 'rejects'],
    ['a declined call', 'after', 'stalls'],
  ] as const)(
    'ends %s once with what the output processors made of it when its segment fails to register %s delivering it, and its first part %s on publication',
    async (answer, delivery, opening) => {
      const approved = answer === 'an approved call';
      const executions: string[] = [];
      let transforms = 0;
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'use deleteFile',
        model: scripted([
          () => toolCallStream('delete-call', 'deleteFile', '{}'),
          () => textStream(['Done.']),
          ...nextTurnSteps,
        ]),
        tools: {
          deleteFile: createTool({
            id: 'deleteFile',
            description: 'deletes a file',
            inputSchema: z.object({}),
            requireApproval: true,
            execute: async () => {
              executions.push('deleteFile');
              return 'deleted';
            },
          }),
        },
        outputProcessors: [
          {
            id: 'redactor',
            processOutputStream: async ({ part }) => {
              if (part.type === 'tool-output-denied') {
                return {
                  ...part,
                  payload: { ...part.payload, approval: { ...part.payload.approval, reason: '[hidden]' } },
                };
              }
              if (part.type === 'tool-result') {
                return { ...part, payload: { ...part.payload, result: `processed ${part.payload.result}` } };
              }
              return part;
            },
          },
        ],
        defaultOptions: {
          experimentalTransform: () => {
            transforms++;
            return new TransformStream();
          },
        },
      });
      const { harness, session, events, pending, respondUnregistered, toolEnds, receipts, pubsub } = await start(agent);
      try {
        transforms = 0;
        const responded = respondUnregistered(
          approved ? { approved: true } : { approved: false, reason: 'PF_RAW_DECLINE_REASON' },
          `${delivery}-delivery`,
          opening,
        ).then(() => 'settled' as const);
        // The resume settles, whether the broker rejected the segment's first part or never answers.
        const bound = new Promise<'still open'>(resolve => setTimeout(() => resolve('still open'), 5_000));
        expect(await Promise.race([responded, bound])).toBe('settled');

        expect(toolEnds('delete-call')).toEqual([
          expect.objectContaining({
            runId: pending.runId,
            toolName: 'deleteFile',
            output: approved ? 'processed deleted' : '[hidden]',
            isError: false,
          }),
        ]);
        expect(await receipts()).toEqual([
          { toolCallId: 'delete-call', toolName: 'deleteFile', status: approved ? 'success' : 'error' },
        ]);
        // The approved call ran once, and the answered interaction is not offered again.
        expect(executions).toEqual(approved ? ['deleteFile'] : []);
        expect(session.getRecord().pendingResume).toBeUndefined();
        expect(transforms).toBe(1);

        // A publication the broker answers late adds nothing.
        pubsub.releaseStalledPublications();
        await new Promise(resolve => setTimeout(resolve, 50));
        expect(toolEnds('delete-call')).toHaveLength(1);
        expect(await receipts()).toHaveLength(1);

        // The session goes on: its next turn parks, and the call it approves runs once.
        await expectNextTurnAnswered(session, events, 'processed deleted');
        expect(executions).toEqual(approved ? ['deleteFile', 'deleteFile'] : ['deleteFile']);
      } finally {
        pubsub.releaseStalledPublications();
        await harness.shutdown();
      }
    },
  );

  it.each(['an approved call', 'a declined call'] as const)(
    'ends %s once, and leaves no rejection unhandled, when the segment fails on its first part before the broker reports its registration failed',
    async answer => {
      const approved = answer === 'an approved call';
      const unhandled: unknown[] = [];
      const recordUnhandled = (reason: unknown) => unhandled.push(reason);
      process.on('unhandledRejection', recordUnhandled);
      const executions: string[] = [];
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'use deleteFile',
        model: scripted([() => toolCallStream('delete-call', 'deleteFile', '{}'), () => textStream(['Done.'])]),
        tools: {
          deleteFile: createTool({
            id: 'deleteFile',
            description: 'deletes a file',
            inputSchema: z.object({}),
            requireApproval: true,
            execute: async () => {
              executions.push('deleteFile');
              return 'deleted';
            },
          }),
        },
      });
      const { harness, session, respondUnregistered, toolEnds, receipts, pubsub } = await start(agent);
      try {
        // Delivered here first, the registration lets this process read the segment, whose first part fails at once;
        // the registration's own failure comes later.
        pubsub.delayRegistrationFailure(200);
        await respondUnregistered(
          approved ? { approved: true } : { approved: false, reason: 'Keep it.' },
          'after-delivery',
          'rejects',
        );
        await new Promise(resolve => setTimeout(resolve, 100));

        expect(unhandled).toEqual([]);
        expect(toolEnds('delete-call')).toEqual([
          expect.objectContaining({ output: approved ? 'deleted' : 'Keep it.', isError: false }),
        ]);
        expect(await receipts()).toEqual([
          { toolCallId: 'delete-call', toolName: 'deleteFile', status: approved ? 'success' : 'error' },
        ]);
        expect(executions).toEqual(approved ? ['deleteFile'] : []);
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        process.off('unhandledRejection', recordUnhandled);
        await harness.shutdown();
      }
    },
  );

  it.each(['an approved call', 'a declined call'] as const)(
    'publishes nothing more of a segment that failed to register once it failed, when the broker sends its held first part late (%s)',
    async answer => {
      const approved = answer === 'an approved call';
      const executions: string[] = [];
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'use deleteFile',
        model: scripted([() => toolCallStream('delete-call', 'deleteFile', '{}'), () => textStream(['Done.'])]),
        tools: {
          deleteFile: createTool({
            id: 'deleteFile',
            description: 'deletes a file',
            inputSchema: z.object({}),
            requireApproval: true,
            execute: async () => {
              executions.push('deleteFile');
              return 'deleted';
            },
          }),
        },
      });
      const { harness, session, pending, respondUnregistered, toolEnds, receipts, pubsub } = await start(agent);
      try {
        const responded = respondUnregistered(
          approved ? { approved: true } : { approved: false, reason: 'Keep it.' },
          'after-delivery',
          'holds',
        ).then(() => 'settled' as const);
        const bound = new Promise<'still open'>(resolve => setTimeout(() => resolve('still open'), 5_000));
        expect(await Promise.race([responded, bound])).toBe('settled');
        expect(toolEnds('delete-call')).toEqual([
          expect.objectContaining({ output: approved ? 'deleted' : 'Keep it.', isError: false }),
        ]);
        const published = pubsub.streamParts.get(pending.runId);

        // The held part goes out now; nothing after it does.
        pubsub.releaseStalledPublications();
        await new Promise(resolve => setTimeout(resolve, 100));
        expect(pubsub.streamParts.get(pending.runId)).toBe(published);
        expect(toolEnds('delete-call')).toHaveLength(1);
        expect(await receipts()).toEqual([
          { toolCallId: 'delete-call', toolName: 'deleteFile', status: approved ? 'success' : 'error' },
        ]);
        expect(executions).toEqual(approved ? ['deleteFile'] : []);
      } finally {
        pubsub.releaseStalledPublications();
        await harness.shutdown();
      }
    },
  );

  describe('a long resumed segment and a slow broker', () => {
    const deltas = Array.from({ length: 2_000 }, (_, index) => `${index} `);
    const longAnswerAgent = (executions: string[], counts: { read: number; transforms: number }) =>
      new Agent({
        id: 'default',
        name: 'default',
        instructions: 'use deleteFile',
        // The queue keeps a result this long truncated, without its receipts: the tool ends tell the outcome.
        model: scripted([
          () => toolCallStream('delete-call', 'deleteFile', '{}'),
          () => textStream(deltas),
          ...nextTurnSteps,
        ]),
        tools: {
          deleteFile: createTool({
            id: 'deleteFile',
            description: 'deletes a file',
            inputSchema: z.object({}),
            requireApproval: true,
            execute: async () => {
              executions.push('deleteFile');
              return 'deleted';
            },
          }),
        },
        defaultOptions: {
          experimentalTransform: () => {
            counts.transforms++;
            return new TransformStream({
              transform(chunk: any, controller) {
                if (chunk?.type === 'text-delta') counts.read++;
                controller.enqueue(chunk);
              },
            });
          },
        },
      });
    const deliveredText = (events: HarnessEvent[], runId: string) =>
      (events.filter(event => event.type === 'text_delta' && event.runId === runId) as Array<{ delta: string }>)
        .map(event => event.delta)
        .join('');
    /**
     * Counts the reactions attached to each promise created from now on while it is pending, through `then` (and so
     * `catch`, `finally` and `Promise.race`); `await` is not counted. The returned stop gives the most any one had.
     */
    const watchPendingReactions = () => {
      const pending = new WeakSet<Promise<unknown>>();
      const reactions = new WeakMap<Promise<unknown>, number>();
      let most = 0;
      const then = Promise.prototype.then;
      Promise.prototype.then = function (this: Promise<unknown>, ...args: Parameters<typeof then>) {
        if (pending.has(this)) {
          const count = (reactions.get(this) ?? 0) + 1;
          reactions.set(this, count);
          most = Math.max(most, count);
        }
        return then.apply(this, args);
      } as typeof then;
      const stops = [
        promiseHooks.onInit(promise => pending.add(promise)),
        promiseHooks.onSettled(promise => pending.delete(promise)),
      ];
      return () => {
        Promise.prototype.then = then;
        for (const stop of stops) stop();
        return most;
      };
    };

    it('reads a segment that registered no further than the broker has published it', async () => {
      const executions: string[] = [];
      const counts = { read: 0, transforms: 0 };
      const { harness, session, events, pending, toolEnds, pubsub } = await start(longAnswerAgent(executions, counts));
      try {
        counts.transforms = 0;
        pubsub.holdNextStreamPart();
        const stopWatchingReactions = watchPendingReactions();
        let mostReactions: number;
        try {
          const responded = session.respondToToolApproval({ approved: true });
          await waitFor(() => pubsub.waiting === 1, 'the broker to hold the segment');
          await new Promise(resolve => setTimeout(resolve, 200));
          // Held at its first part, the segment's stream is not read on.
          expect(counts.read).toBe(0);

          pubsub.releaseStalledPublications();
          await responded;
        } finally {
          mostReactions = stopWatchingReactions();
        }
        // Publishing its parts one by one, the segment leaves no promise waiting with a reaction for each of them.
        expect(mostReactions).toBeLessThan(deltas.length / 10);
        expect(counts.read).toBe(deltas.length);
        expect(counts.transforms).toBe(1);
        expect(deliveredText(events, pending.runId)).toBe(deltas.join(''));
        expect(toolEnds('delete-call')).toEqual([expect.objectContaining({ output: 'deleted', isError: false })]);
        expect(executions).toEqual(['deleteFile']);
      } finally {
        pubsub.releaseStalledPublications();
        await harness.shutdown();
      }
    });

    it('cuts a segment that cannot register once its parts outrun the broker, and still ends its call once', async () => {
      const executions: string[] = [];
      const counts = { read: 0, transforms: 0 };
      const { harness, session, events, pending, respondUnregistered, toolEnds, pubsub } = await start(
        longAnswerAgent(executions, counts),
      );
      try {
        counts.transforms = 0;
        // Every part is published, slowly: the segment is cut by its backlog, not by a stalled publication.
        pubsub.delayStreamParts(5);
        const responded = respondUnregistered({ approved: true }, 'after-delivery').then(() => 'settled' as const);
        const bound = new Promise<'still open'>(resolve => setTimeout(() => resolve('still open'), 5_000));
        expect(await Promise.race([responded, bound])).toBe('settled');

        // The stream was read to its end, through one transform, and subscribers received its start, in order.
        expect(counts.read).toBe(deltas.length);
        expect(counts.transforms).toBe(1);
        const text = deliveredText(events, pending.runId);
        expect(text.length).toBeLessThan(deltas.join('').length);
        expect(deltas.join('').startsWith(text)).toBe(true);
        expect(toolEnds('delete-call')).toEqual([expect.objectContaining({ output: 'deleted', isError: false })]);
        expect(executions).toEqual(['deleteFile']);
        expect(session.getRecord().pendingResume).toBeUndefined();
        await waitFor(() => !session.isRunning(), 'the session to settle');

        // Nothing more of the segment arrives later.
        await new Promise(resolve => setTimeout(resolve, 100));
        expect(deliveredText(events, pending.runId)).toBe(text);
        expect(toolEnds('delete-call')).toHaveLength(1);

        // The session goes on: its next turn parks, and the call it approves runs once.
        await expectNextTurnAnswered(session, events, 'deleted');
        expect(executions).toEqual(['deleteFile', 'deleteFile']);
      } finally {
        await harness.shutdown();
      }
    });
  });

  it.each(['ran before the batch parked', 'was declined before an upgrade'] as const)(
    'also ends a call of the batch that %s, with the terminal the unregistered segment carried for it',
    async variant => {
      const executions: string[] = [];
      const approvalTool = (id: string) =>
        createTool({
          id,
          description: `${id} a file`,
          inputSchema: z.object({}),
          requireApproval: true,
          execute: async () => {
            executions.push(id);
            return `${id} done`;
          },
        });
      let callCount = 0;
      const model = new MockLanguageModelV2({
        doStream: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            ++callCount === 1
              ? convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-batch', modelId: 'mock-model-id', timestamp: new Date(0) },
                  ...[
                    ['copy-call', 'copyFile'],
                    ['delete-call', 'deleteFile'],
                  ].map(([toolCallId, toolName]) => ({
                    type: 'tool-call',
                    toolCallId,
                    toolName,
                    input: '{}',
                    providerExecuted: false,
                  })),
                  { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
                ])
              : textStream(['Done.']),
        }),
      });
      // An earlier version published a decline only when its whole batch ended, and saved no mark
      // that it had: the processor withholds declines until the upgrade, and the mark is removed.
      let upgraded = variant === 'ran before the batch parked';
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'request both approvals in one response',
        model,
        tools: { copyFile: approvalTool('copyFile'), deleteFile: approvalTool('deleteFile') },
        outputProcessors: [
          {
            id: 'processed-results',
            processOutputStream: async ({ part }) => {
              if (part.type === 'tool-output-denied') return upgraded ? part : null;
              if (part.type === 'tool-result') {
                return { ...part, payload: { ...part.payload, result: `processed ${part.payload.result}` } };
              }
              return part;
            },
          },
        ],
      });
      const { harness, session, pending, respondUnregistered, events, receipts, mastra } = await start(agent);
      try {
        expect(pending.toolCallId).toBe('copy-call');
        const parked = (await session.respondToToolApproval(
          variant === 'ran before the batch parked' ? { approved: true } : { approved: false, reason: 'Keep it.' },
        )) as any;
        expect(parked.finishReason).toBe('suspended');
        expect(session.getRecord().pendingResume).toMatchObject({ runId: pending.runId, toolCallId: 'delete-call' });
        // The copy's terminal waits for the end of the batch: nothing has ended it yet.
        expect(events.filter(event => event.type === 'tool_end')).toEqual([]);
        if (!upgraded) {
          expect((await removeStoredRunKeys(mastra, ['declinePublished'])).declinePublished).toBeGreaterThan(0);
          upgraded = true;
        }

        await respondUnregistered({ approved: true });

        const copyRan = variant === 'ran before the batch parked';
        expect(executions).toEqual(copyRan ? ['copyFile', 'deleteFile'] : ['deleteFile']);
        expect(
          events
            .filter(event => event.type === 'tool_end')
            .map(event => [(event as { toolCallId?: string }).toolCallId, event]),
        ).toEqual([
          [
            'copy-call',
            expect.objectContaining({
              runId: pending.runId,
              toolName: 'copyFile',
              output: copyRan ? 'processed copyFile done' : 'Keep it.',
              isError: false,
            }),
          ],
          [
            'delete-call',
            expect.objectContaining({
              runId: pending.runId,
              toolName: 'deleteFile',
              output: 'processed deleteFile done',
              isError: false,
            }),
          ],
        ]);
        expect(await receipts()).toEqual([
          { toolCallId: 'copy-call', toolName: 'copyFile', status: copyRan ? 'success' : 'error' },
          { toolCallId: 'delete-call', toolName: 'deleteFile', status: 'success' },
        ]);
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        await harness.shutdown();
      }
    },
  );

  /**
   * How `movedResultAgent` gives a tool result another identity than the call it came from, keeping the result itself:
   * - `processor`: its output processor returns the result with the call id and tool name of `movedTo`;
   * - `processor-name`: its output processor returns the result with the tool name of `movedTo` only;
   * - `processor-reprocess`: a first output processor holds the result back for reprocessing, and the moving one gives
   *   it the call id and tool name of `movedTo` when it is reprocessed;
   * - `processor-clone`: the moving output processor, then a stream transform that puts out a shallow copy of each part;
   * - `transform`: a stream transform puts out a new part with the call id and tool name of `movedTo`;
   * - `transform-name`: a stream transform puts out a new part with the tool name of `movedTo` only;
   * - `transform-flush`: a stream transform holds each result back and, when its input ends, puts out a new part
   *   with the call id and tool name of `movedTo` for each;
   * - `transform-later`: as `transform-flush`, but it puts them out when the next part of another kind comes in.
   */
  type ResultRewrite =
    | 'processor'
    | 'processor-name'
    | 'processor-reprocess'
    | 'processor-clone'
    | 'transform'
    | 'transform-name'
    | 'transform-flush'
    | 'transform-later';
  const resultRewrites: ResultRewrite[] = [
    'processor',
    'processor-name',
    'processor-reprocess',
    'processor-clone',
    'transform',
    'transform-name',
    'transform-flush',
    'transform-later',
  ];

  /**
   * An agent whose model asks for approval of `calls` in one response, and whose output processor blocks a decline
   * (so a batch stops at it with the results before it to map), and which gives every tool result the identity of
   * `movedTo` as `rewrite` says, keeping the result itself.
   */
  /** A tool that asks for approval, records its run in `executions` and returns `<id> done`. */
  const batchApprovalTool = (id: string, executions: string[]) =>
    createTool({
      id,
      description: `${id} a file`,
      inputSchema: z.object({}),
      requireApproval: true,
      execute: async () => {
        executions.push(id);
        return `${id} done`;
      },
    });

  /** A mock model that asks for approval of `calls` in one response, then plays `next` in order. */
  const batchModel = (
    calls: [string, string][],
    next: Array<() => ReadableStream<any>> = [() => textStream(['Done.'])],
  ) =>
    scripted([
      () =>
        convertArrayToReadableStream([
          { type: 'stream-start', warnings: [] },
          { type: 'response-metadata', id: 'id-batch', modelId: 'mock-model-id', timestamp: new Date(0) },
          ...calls.map(([toolCallId, toolName]) => ({
            type: 'tool-call',
            toolCallId,
            toolName,
            input: '{}',
            providerExecuted: false,
          })),
          { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
        ]) as ReadableStream<any>,
      ...next,
    ]);

  const movedResultAgent = (
    calls: [string, string][],
    movedTo: [string, string],
    executions: string[],
    rewrite: ResultRewrite = 'processor',
  ) => {
    return new Agent({
      id: 'default',
      name: 'default',
      instructions: 'request approvals in one response',
      model: batchModel(calls),
      tools: Object.fromEntries(calls.map(([, toolName]) => [toolName, batchApprovalTool(toolName, executions)])),
      outputProcessors: [
        ...(rewrite === 'processor-reprocess'
          ? [
              {
                id: 'holds-results-back',
                processOutputStream: async ({ part, state }: { part: any; state: Record<string, unknown> }) => {
                  if (part.type !== 'tool-result' || state.heldBack) return part;
                  state.heldBack = true;
                  state[REPROCESS_PART_KEY] = part;
                  return null;
                },
              },
            ]
          : []),
        {
          id: 'misidentifies-results',
          processOutputStream: async ({ part, abort }) => {
            if (part.type === 'tool-output-denied') abort('Stop');
            if (part.type === 'tool-result' && rewrite.startsWith('processor')) return misidentify(part);
            return part;
          },
        },
      ],
      ...(rewrite === 'processor-clone' || rewrite.startsWith('transform')
        ? {
            defaultOptions: {
              experimentalTransform: () => {
                const held: any[] = [];
                const release = (controller: TransformStreamDefaultController<any>) => {
                  for (const part of held.splice(0)) controller.enqueue(misidentify(part));
                };
                return new TransformStream<any, any>({
                  transform(chunk, controller) {
                    if (rewrite === 'processor-clone') return controller.enqueue({ ...chunk });
                    if (rewrite !== 'transform-flush' && rewrite !== 'transform-later') {
                      return controller.enqueue(chunk.type === 'tool-result' ? misidentify(chunk) : chunk);
                    }
                    if (chunk.type === 'tool-result') return void held.push(chunk);
                    if (rewrite === 'transform-later') release(controller);
                    controller.enqueue(chunk);
                  },
                  flush: release,
                });
              },
            },
          }
        : {}),
    });
    function misidentify(part: any) {
      const [toolCallId, toolName] = movedTo;
      return rewrite.endsWith('-name')
        ? { ...part, payload: { ...part.payload, toolName } }
        : { ...part, payload: { ...part.payload, toolCallId, toolName } };
    }
  };

  const placeholderEnd = {
    output: { unavailable: true, reason: 'resumed tool result was unavailable after run registration failed' },
    isError: true,
  };

  it.each(
    resultRewrites.flatMap(rewrite =>
      (
        [
          ['cannot register', 'before-delivery', [['delete-call', placeholderEnd]]],
          ['cannot register after delivering its registration', 'after-delivery', [['delete-call', placeholderEnd]]],
          ['registers', undefined, []],
        ] as const
      ).map(row => [rewrite, ...row] as const),
    ),
  )(
    'ends no call of the batch with a result given another identity (%s), when the resumed segment %s',
    async (rewrite, _label, failure, expectedEnds) => {
      const executions: string[] = [];
      const agent = movedResultAgent(
        [
          ['copy-call', 'copyFile'],
          ['delete-call', 'deleteFile'],
          ['rename-call', 'renameFile'],
        ],
        ['rename-call', 'renameFile'],
        executions,
        rewrite,
      );
      const { harness, session, pending, respondUnregistered, events, receipts } = await start(agent);
      try {
        expect(pending.toolCallId).toBe('copy-call');
        const parked = (await session.respondToToolApproval({ approved: true })) as any;
        expect(parked.finishReason).toBe('suspended');
        expect(session.getRecord().pendingResume).toMatchObject({ runId: pending.runId, toolCallId: 'delete-call' });

        if (failure) await respondUnregistered({ approved: false }, failure);
        else await session.respondToToolApproval({ approved: false });

        expect(executions).toEqual(['copyFile']);
        // The rename never ran: the result under its id (or its tool's name) is the copy's, so it ends nothing and
        // credits nothing, whether it reached the session or not. The blocked decline left the parked call nothing
        // to end with but the placeholder.
        expect(
          events
            .filter(event => event.type === 'tool_end')
            .map(event => [(event as { toolCallId?: string }).toolCallId, event]),
        ).toEqual(
          expectedEnds.map(([toolCallId, end]) => [
            toolCallId,
            expect.objectContaining({ runId: pending.runId, toolName: 'deleteFile', ...end }),
          ]),
        );
        expect(await receipts()).toEqual([]);
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each(resultRewrites)(
    'ends a call with its own result, not one given its identity (%s) from another call of its batch, when the resumed segment cannot register',
    async rewrite => {
      const executions: string[] = [];
      const agent = movedResultAgent(
        [
          ['copy-call', 'copyFile'],
          ['delete-call', 'deleteFile'],
        ],
        ['delete-call', 'deleteFile'],
        executions,
        rewrite,
      );
      const { harness, session, pending, respondUnregistered, events, receipts } = await start(agent);
      try {
        expect(pending.toolCallId).toBe('copy-call');
        const parked = (await session.respondToToolApproval({ approved: true })) as any;
        expect(parked.finishReason).toBe('suspended');
        expect(session.getRecord().pendingResume).toMatchObject({ runId: pending.runId, toolCallId: 'delete-call' });

        // The copy's result, moved to the delete, comes first; the delete's own result follows it.
        await respondUnregistered({ approved: true });

        expect(executions).toEqual(['copyFile', 'deleteFile']);
        expect(
          events
            .filter(event => event.type === 'tool_end')
            .map(event => [(event as { toolCallId?: string }).toolCallId, event]),
        ).toEqual([
          [
            'delete-call',
            expect.objectContaining({
              runId: pending.runId,
              toolName: 'deleteFile',
              output: 'deleteFile done',
              isError: false,
            }),
          ],
        ]);
        expect(await receipts()).toEqual([{ toolCallId: 'delete-call', toolName: 'deleteFile', status: 'success' }]);
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        await harness.shutdown();
      }
    },
  );

  /** The ways a resumed segment's registration goes: fails before delivery, fails after delivering, succeeds. */
  const registrations = [
    ['cannot register', 'before-delivery'],
    ['cannot register after delivering its registration', 'after-delivery'],
    ['registers', undefined],
  ] as const;

  /**
   * An agent whose model asks for approval of a copy and a delete in one response, and whose output processor or
   * stream transform (`by`) changes what each tool result says (`edit`: prefixes it with 'edited ') or drops the
   * copy's (`drop`), keeping who each result belongs to. With `processor-stash`, the output processor drops each result
   * it edits and stashes its edit for reprocessing in its place (see `REPROCESS_PART_KEY`). `repeat` puts each changed
   * result out twice: the transform puts out the same part again (`same`) or a copy of it (`copy`), or first a copy that
   * names another tool (`misnamed`); the stashing processor returns the edit it stashes (`same`), or returns its edit
   * and stashes it once the step finishes (`later`).
   */
  const changedResultAgent = (
    executions: string[],
    by: 'processor' | 'processor-stash' | 'transform',
    change: 'edit' | 'drop',
    repeat?: 'same' | 'copy' | 'misnamed' | 'later',
  ) => {
    const changed = (part: any) => {
      if (part.type !== 'tool-result') return part;
      if (change === 'drop') return part.payload.toolCallId === 'copy-call' ? null : part;
      return { ...part, payload: { ...part.payload, result: `edited ${part.payload.result}` } };
    };
    return new Agent({
      id: 'default',
      name: 'default',
      instructions: 'request approvals in one response',
      model: batchModel([
        ['copy-call', 'copyFile'],
        ['delete-call', 'deleteFile'],
      ]),
      tools: {
        copyFile: batchApprovalTool('copyFile', executions),
        deleteFile: batchApprovalTool('deleteFile', executions),
      },
      ...(by === 'processor'
        ? { outputProcessors: [{ id: 'changes-results', processOutputStream: async ({ part }) => changed(part) }] }
        : by === 'processor-stash'
          ? {
              outputProcessors: [
                {
                  id: 'stashes-changed-results',
                  processOutputStream: async ({ part, state }: { part: any; state: Record<string, unknown> }) => {
                    if (repeat === 'later' && part.type === 'step-finish' && state.returned) {
                      state[REPROCESS_PART_KEY] = state.returned;
                      state.returned = undefined;
                    }
                    // The stashed edit goes through the processors again: it passes as it is.
                    if (part.type !== 'tool-result' || String(part.payload.result).startsWith('edited ')) return part;
                    const out = changed(part);
                    if (out === null || out === part) return out;
                    if (repeat === 'later') {
                      state.returned = out;
                      return out;
                    }
                    state[REPROCESS_PART_KEY] = out;
                    return repeat === 'same' ? out : null;
                  },
                },
              ],
            }
          : {
              defaultOptions: {
                experimentalTransform: () =>
                  new TransformStream<any, any>({
                    transform(chunk, controller) {
                      const out = changed(chunk);
                      if (out === null) return;
                      if (repeat === 'misnamed' && out.type === 'tool-result')
                        controller.enqueue({ ...out, payload: { ...out.payload, toolName: 'unrelated' } });
                      controller.enqueue(out);
                      // The same part again, or a copy of it.
                      if ((repeat === 'same' || repeat === 'copy') && out.type === 'tool-result')
                        controller.enqueue(repeat === 'same' ? out : { ...out });
                    },
                  }),
              },
            }),
    });
  };

  it.each(
    (['processor', 'processor-stash', 'transform'] as const).flatMap(by =>
      (['edit', 'drop'] as const).flatMap(change => registrations.map(row => [by, change, ...row] as const)),
    ),
  )(
    'ends each call with its result as an output %s changed it (%s), when the resumed segment %s',
    async (by, change, _label, failure) => {
      const executions: string[] = [];
      const { harness, session, pending, respondUnregistered, events, receipts } = await start(
        changedResultAgent(executions, by, change),
      );
      try {
        expect(pending.toolCallId).toBe('copy-call');
        expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
        if (failure) await respondUnregistered({ approved: true }, failure);
        else expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('stop');

        expect(executions).toEqual(['copyFile', 'deleteFile']);
        const ends = events
          .filter(event => event.type === 'tool_end')
          .map(event => {
            const end = event as { toolCallId?: string; output?: unknown; isError?: boolean };
            return [end.toolCallId, end.output, end.isError];
          });
        if (change === 'edit') {
          expect(ends).toEqual([
            ['copy-call', 'edited copyFile done', false],
            ['delete-call', 'edited deleteFile done', false],
          ]);
          expect(await receipts()).toEqual([
            { toolCallId: 'copy-call', toolName: 'copyFile', status: 'success' },
            { toolCallId: 'delete-call', toolName: 'deleteFile', status: 'success' },
          ]);
        } else {
          // A result dropped on purpose ends nothing and credits nothing; the other keeps its own.
          expect(ends).toEqual([['delete-call', 'deleteFile done', false]]);
          expect(await receipts()).toEqual([{ toolCallId: 'delete-call', toolName: 'deleteFile', status: 'success' }]);
        }
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each(
    (
      [
        ['transform', 'same'],
        ['transform', 'copy'],
        ['transform', 'misnamed'],
        ['processor-stash', 'same'],
        ['processor-stash', 'later'],
      ] as const
    ).flatMap(([by, repeat]) => registrations.map(row => [by, repeat, ...row] as const)),
  )(
    'ends each call once when an output %s puts its result out twice (%s part), when the resumed segment %s',
    async (by, repeat, _label, failure) => {
      const executions: string[] = [];
      const { harness, session, pending, respondUnregistered, events, receipts } = await start(
        changedResultAgent(executions, by, 'edit', repeat),
      );
      try {
        expect(pending.toolCallId).toBe('copy-call');
        expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
        if (failure) await respondUnregistered({ approved: true }, failure);
        else expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('stop');

        expect(executions).toEqual(['copyFile', 'deleteFile']);
        expect(
          events
            .filter(event => event.type === 'tool_end')
            .map(event => {
              const end = event as { toolCallId?: string; output?: unknown; isError?: boolean };
              return [end.toolCallId, end.output, end.isError];
            }),
        ).toEqual([
          ['copy-call', 'edited copyFile done', false],
          ['delete-call', 'edited deleteFile done', false],
        ]);
        expect(await receipts()).toEqual([
          { toolCallId: 'copy-call', toolName: 'copyFile', status: 'success' },
          { toolCallId: 'delete-call', toolName: 'deleteFile', status: 'success' },
        ]);
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each(registrations)(
    'ends each call with its result as an output processor holds the result back and releases it as the step finishes, when the resumed segment %s',
    async (_label, failure) => {
      const executions: string[] = [];
      const { harness, session, pending, respondUnregistered, events, receipts } = await start(
        new Agent({
          id: 'default',
          name: 'default',
          instructions: 'request approvals in one response',
          model: batchModel([
            ['copy-call', 'copyFile'],
            ['delete-call', 'deleteFile'],
          ]),
          tools: {
            copyFile: batchApprovalTool('copyFile', executions),
            deleteFile: batchApprovalTool('deleteFile', executions),
          },
          outputProcessors: [
            {
              id: 'holds-results',
              processOutputStream: async ({ part, state }: { part: any; state: Record<string, unknown> }) => {
                const released = (state.released ??= new Set<unknown>()) as Set<unknown>;
                if (part.type === 'step-finish' && state.held) {
                  released.add(state.held);
                  state[REPROCESS_PART_KEY] = state.held;
                  state.held = undefined;
                }
                if (part.type === 'tool-result' && !released.has(part) && !state.held) {
                  state.held = part;
                  return null;
                }
                return part;
              },
            },
          ],
        }),
      );
      try {
        expect(pending.toolCallId).toBe('copy-call');
        expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
        if (failure) await respondUnregistered({ approved: true }, failure);
        else expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('stop');

        expect(executions).toEqual(['copyFile', 'deleteFile']);
        // The copy's result, held back, ends its call once the step finishes, after the delete's.
        expect(
          events
            .filter(event => event.type === 'tool_end')
            .map(event => {
              const end = event as { toolCallId?: string; output?: unknown; isError?: boolean };
              return [end.toolCallId, end.output, end.isError];
            }),
        ).toEqual([
          ['delete-call', 'deleteFile done', false],
          ['copy-call', 'copyFile done', false],
        ]);
        const credited = await receipts();
        expect(credited).toHaveLength(2);
        expect(credited).toEqual(
          expect.arrayContaining([
            { toolCallId: 'copy-call', toolName: 'copyFile', status: 'success' },
            { toolCallId: 'delete-call', toolName: 'deleteFile', status: 'success' },
          ]),
        );
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        await harness.shutdown();
      }
    },
  );

  /**
   * An agent whose model asks for approval of a copy and a delete in one response, then reports a rename it never
   * asked for as done. `moveCopy` gives the copy's tool result the identity of `rename-call` for `renameFile`: with
   * `transform`, its stream transform rewrites the result in place; with `processor`, its output processor returns a
   * new part; with `processor-stash`, its output processor drops the result and stashes a new part for reprocessing
   * in its place (see `REPROCESS_PART_KEY`); with `processor-wrapper`, its output processor returns the result with
   * that call id and tool name beside its payload, and with `processor-wrapper-name`, that tool name only. With
   * `processor-invent`, the copy's result is left alone, and its output processor stashes a result for `rename-call`
   * that it made up from the report's tool call, a part that is no tool terminal. With `processor-kept`, it stashes
   * there instead `kept`, the rename's result it kept from a run of another session, as it was; with
   * `processor-kept-rerun`, it gives `kept` this run's id first. `processor-kept-step` and `processor-kept-data` (each
   * with its `-rerun`) stash `kept` instead when a step finishes, or on a data part the processor writes when a call is
   * declined. With `processor-retype`, it keeps the copy's result as it lets it through, and on the report's tool call
   * gives that part another type and the identity of `rename-call`; with `processor-untype`, it removes the part's type
   * instead. With `transform-later`, the stream transform puts the copy's result out as it is, and on the report's tool
   * call gives that part, in place, the id of `made-up-call`, a call the model never made, which the report cites for
   * `copyFile` instead of the rename; with `transform-next`, it does so as it gets the next part (the step's finish).
   * With `processor-next`, the agent has no stream transform, and its output processor does what `transform-next`'s
   * transform does to the part it lets through.
   */
  type MoveCopy =
    | 'transform'
    | 'processor'
    | 'processor-stash'
    | 'processor-wrapper'
    | 'processor-wrapper-name'
    | 'processor-invent'
    | 'processor-kept'
    | 'processor-kept-rerun'
    | 'processor-kept-step'
    | 'processor-kept-step-rerun'
    | 'processor-kept-data'
    | 'processor-kept-data-rerun'
    | 'processor-retype'
    | 'processor-untype'
    | 'transform-later'
    | 'transform-next'
    | 'processor-next';
  /** The copy's result is moved to the rename; the other ways leave it alone. */
  const movesCopy = (moveCopy: MoveCopy | undefined) =>
    moveCopy !== undefined &&
    ['transform', 'processor', 'processor-stash', 'processor-wrapper', 'processor-wrapper-name'].includes(moveCopy);
  /** The rename's tool result, as an output processor saw it in a run of another session that renamed the file. */
  const keptRenameResult = async () => {
    const executions: string[] = [];
    let kept: any;
    const { harness, session } = await start(
      new Agent({
        id: 'default',
        name: 'default',
        instructions: 'rename',
        model: scripted([() => toolCallStream('rename-call', 'renameFile', '{}'), () => textStream(['Renamed.'])]),
        tools: { renameFile: batchApprovalTool('renameFile', executions) },
        outputProcessors: [
          {
            id: 'keeps-the-rename',
            processOutputStream: async ({ part }) => {
              if (part.type === 'tool-result') kept = part;
              return part;
            },
          },
        ],
      }),
    );
    try {
      await session.respondToToolApproval({ approved: true });
      expect(executions).toEqual(['renameFile']);
      expect(kept.payload).toMatchObject({ toolCallId: 'rename-call', toolName: 'renameFile' });
      return kept;
    } finally {
      await harness.shutdown();
    }
  };
  const reportingAgent = (executions: string[], moveCopy: MoveCopy | undefined, kept?: any) => {
    // The copy's result, as the processor let it through in an earlier segment of the run.
    let copy: any;
    return new Agent({
      id: 'default',
      name: 'default',
      instructions: 'request approvals in one response, then report',
      model: batchModel(
        [
          ['copy-call', 'copyFile'],
          ['delete-call', 'deleteFile'],
        ],
        [
          () =>
            toolCallStream(
              'report',
              'report_subagent_outcome',
              JSON.stringify({
                outcome: 'completed',
                summary: 'Renamed',
                evidence: [
                  {
                    kind: 'tool-result',
                    status: 'success',
                    ...(moveCopy === 'transform-later' || moveCopy === 'transform-next' || moveCopy === 'processor-next'
                      ? { toolName: 'copyFile', toolCallId: 'made-up-call', description: 'The file was copied again.' }
                      : { toolName: 'renameFile', description: 'The file was renamed.' }),
                  },
                ],
              }),
            ),
          () => textStream(['Done.']),
        ],
      ),
      tools: {
        report_subagent_outcome: createSubagentOutcomeReportTool(),
        copyFile: batchApprovalTool('copyFile', executions),
        deleteFile: batchApprovalTool('deleteFile', executions),
        renameFile: batchApprovalTool('renameFile', executions),
      },
      // The processor lets the report through as the run's terminal result, as a processor that changes no report
      // may (see `outputProcessorsAllowTerminalToolResult`).
      outputProcessors: moveCopy?.startsWith('processor')
        ? [
            {
              id: 'moves-the-copy',
              terminalToolResultPolicy: 'pass-through' as const,
              processDataParts: moveCopy.startsWith('processor-kept-data'),
              processOutputStream: async ({ part, state, writer }) => {
                if (moveCopy.startsWith('processor-kept')) {
                  if (moveCopy.startsWith('processor-kept-data') && part.type === 'tool-output-denied') {
                    await writer!.custom({ type: 'data-progress', data: { runId: part.runId }, transient: true });
                  }
                  const stashes = moveCopy.startsWith('processor-kept-step')
                    ? part.type === 'step-finish'
                    : moveCopy.startsWith('processor-kept-data')
                      ? part.type === 'data-progress'
                      : part.type === 'tool-call' && part.payload.toolName === 'report_subagent_outcome';
                  if (stashes) {
                    if (moveCopy.endsWith('-rerun')) {
                      kept.runId = part.type === 'data-progress' ? (part as any).data.runId : part.runId;
                    }
                    state[REPROCESS_PART_KEY] = kept;
                  }
                  return part;
                }
                if (moveCopy === 'processor-retype' || moveCopy === 'processor-untype') {
                  if (part.type === 'tool-result' && part.payload.toolCallId === 'copy-call') copy = part;
                  if (part.type === 'tool-call' && part.payload.toolName === 'report_subagent_outcome') {
                    if (moveCopy === 'processor-retype') copy.type = 'data-processed';
                    else delete copy.type;
                    copy.payload = { ...copy.payload, toolCallId: 'rename-call', toolName: 'renameFile' };
                  }
                  return part;
                }
                if (moveCopy === 'processor-next') {
                  if (copy && copy.payload.toolCallId === 'copy-call') copy.payload.toolCallId = 'made-up-call';
                  if (part.type === 'tool-result' && part.payload.toolCallId === 'copy-call') copy = part;
                  return part;
                }
                if (moveCopy === 'processor-invent') {
                  if (part.type === 'tool-call' && part.payload.toolName === 'report_subagent_outcome') {
                    state[REPROCESS_PART_KEY] = {
                      type: 'tool-result',
                      runId: part.runId,
                      from: part.from,
                      payload: {
                        toolCallId: 'rename-call',
                        toolName: 'renameFile',
                        args: {},
                        result: 'renameFile done',
                      },
                    };
                  }
                  return part;
                }
                if (part.type !== 'tool-result' || part.payload.toolCallId !== 'copy-call') return part;
                const renamed = {
                  ...part,
                  payload: { ...part.payload, toolCallId: 'rename-call', toolName: 'renameFile' },
                };
                if (moveCopy === 'processor-stash') {
                  state[REPROCESS_PART_KEY] = renamed;
                  return null;
                }
                if (moveCopy === 'processor-wrapper')
                  return { ...part, toolCallId: 'rename-call', toolName: 'renameFile' };
                if (moveCopy === 'processor-wrapper-name') return { ...part, toolName: 'renameFile' };
                return renamed;
              },
            },
          ]
        : [],
      defaultOptions: {
        experimentalTransform:
          moveCopy === 'processor-next'
            ? undefined
            : () =>
                new TransformStream<any, any>({
                  transform(chunk, controller) {
                    if (
                      moveCopy === 'transform' &&
                      chunk.type === 'tool-result' &&
                      chunk.payload.toolCallId === 'copy-call'
                    ) {
                      chunk.payload.toolCallId = 'rename-call';
                      chunk.payload.toolName = 'renameFile';
                    }
                    if (moveCopy === 'transform-later') {
                      if (chunk.type === 'tool-result' && chunk.payload.toolCallId === 'copy-call') copy = chunk;
                      if (chunk.type === 'tool-call' && chunk.payload.toolName === 'report_subagent_outcome') {
                        copy.payload.toolCallId = 'made-up-call';
                      }
                    }
                    if (moveCopy === 'transform-next') {
                      if (copy && copy.payload.toolCallId === 'copy-call') copy.payload.toolCallId = 'made-up-call';
                      if (chunk.type === 'tool-result' && chunk.payload.toolCallId === 'copy-call') copy = chunk;
                    }
                    controller.enqueue(chunk);
                  },
                }),
      },
    });
  };

  it.each(
    (
      [
        'transform',
        'processor',
        'processor-stash',
        'processor-wrapper',
        'processor-wrapper-name',
        'processor-invent',
        'processor-kept',
        'processor-kept-rerun',
        'processor-kept-step',
        'processor-kept-step-rerun',
        'processor-kept-data',
        'processor-kept-data-rerun',
        'processor-retype',
        'processor-untype',
        'transform-later',
        'transform-next',
        'processor-next',
        undefined,
      ] as const
    ).flatMap(moveCopy => registrations.map(row => [moveCopy, ...row] as const)),
  )(
    'verifies no report of a tool that never ran from a result given its identity (moved by: %s), when the resumed segment %s',
    async (moveCopy, _label, failure) => {
      const executions: string[] = [];
      const kept = moveCopy?.startsWith('processor-kept') ? await keptRenameResult() : undefined;
      const { harness, session, pending, respondUnregistered, events } = await start(
        reportingAgent(executions, moveCopy, kept),
      );
      const moved = movesCopy(moveCopy);
      // With `processor-next`, the part the processor returned changes after it went out of the processor: a reader
      // that takes it after the change finds it naming a call the model never made, so the copy may end without its
      // receipt or not end at all, but nothing ends or counts for the made-up call.
      const changedAfter = moveCopy === 'processor-next';
      const copyReceipt = { toolCallId: 'copy-call', toolName: 'copyFile', status: 'success' };
      const copyEnd = expect.objectContaining({
        toolCallId: 'copy-call',
        toolName: 'copyFile',
        output: 'copyFile done',
      });
      try {
        expect(pending.toolCallId).toBe('copy-call');
        expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
        const outputs: any[] = [];
        if (failure) await respondUnregistered({ approved: false }, failure);
        else outputs.push(await session.respondToToolApproval({ approved: false }));
        outputs.push(((await session.lookupQueueResult(pending.queuedItemId!)) as { result?: unknown })?.result);

        expect(executions).toEqual(['copyFile']);
        // Each output as the run gave it, and as it reads back from JSON.
        for (const full of outputs.flatMap(output => [output, JSON.parse(JSON.stringify(output))])) {
          expect(full.terminalToolResult.items[0].toolName).toBe('report_subagent_outcome');
          // The rename never ran, and nothing the run kept says it did: its report is not verified.
          expect(verifyHarnessSubagentTerminalCompletion(full)).toBeUndefined();
          expect(full.harnessToolReceipts).not.toContainEqual(expect.objectContaining({ toolName: 'renameFile' }));
          expect(full.harnessToolReceipts).not.toContainEqual(expect.objectContaining({ toolCallId: 'made-up-call' }));
          if (changedAfter) {
            for (const receipt of full.harnessToolReceipts.filter((r: any) => r.toolCallId === 'copy-call')) {
              expect(receipt).toEqual(copyReceipt);
            }
          } else if (!moved) {
            // The copy ran, and its receipt says so under its own call.
            expect(full.harnessToolReceipts).toContainEqual(copyReceipt);
          }
          // A transform rewrote its own copy of the copy's result, and the run's record of it is the copy's; the part
          // a processor returned for it names another call, and the run records nothing of it.
          const results = full.toolResults.map((result: any) => [
            result.payload.toolCallId,
            result.payload.toolName,
            result.payload.result,
          ]);
          if (moved && moveCopy?.startsWith('processor')) {
            expect(results.filter(([toolCallId]: string[]) => toolCallId === 'copy-call')).toEqual([]);
          } else {
            expect(results).toContainEqual(['copy-call', 'copyFile', 'copyFile done']);
          }
          expect(results.filter(([toolCallId]: string[]) => toolCallId === 'rename-call')).toEqual([]);
          // No result the run kept, of the run or of a step, names the rename or the made-up call, in its payload or
          // beside it.
          const names = (result: any) => [
            result.toolCallId,
            result.toolName,
            result.payload?.toolCallId,
            result.payload?.toolName,
          ];
          expect(
            [...full.toolResults, ...full.steps.flatMap((step: any) => step.toolResults ?? [])].filter((result: any) =>
              names(result).some(name => ['rename-call', 'renameFile', 'made-up-call'].includes(name)),
            ),
          ).toEqual([]);
        }
        // As the transform put it out, or the processor returned it, the copy's result names another call: it ends
        // nothing.
        const ends = events.filter(
          event =>
            event.type === 'tool_end' &&
            ['copy-call', 'rename-call', 'made-up-call'].includes((event as { toolCallId: string }).toolCallId),
        );
        if (changedAfter) {
          expect(ends.length).toBeLessThanOrEqual(1);
          for (const end of ends) expect(end).toEqual(copyEnd);
        } else {
          expect(ends).toEqual(moved ? [] : [copyEnd]);
        }
      } finally {
        await harness.shutdown();
      }
    },
  );

  /**
   * An agent whose model asks for approval of a copy, a delete and a rename in one response. With `redacts`, its
   * output processor redacts a decline's reason and marks each tool result as processed, and its `onChunk` fails on
   * the decline it receives; with `fails`, its output processor fails on a decline.
   */
  const failingDeclineAgent = (executions: string[], how: 'redacts' | 'fails') =>
    new Agent({
      id: 'default',
      name: 'default',
      instructions: 'request approvals in one response',
      model: batchModel([
        ['copy-call', 'copyFile'],
        ['delete-call', 'deleteFile'],
        ['rename-call', 'renameFile'],
      ]),
      tools: {
        copyFile: batchApprovalTool('copyFile', executions),
        deleteFile: batchApprovalTool('deleteFile', executions),
        renameFile: batchApprovalTool('renameFile', executions),
      },
      outputProcessors: [
        {
          id: 'decline-redactor',
          processOutputStream: async ({ part }) => {
            if (part.type === 'tool-output-denied') {
              if (how === 'fails') throw new Error('The decline redactor failed.');
              return {
                ...part,
                payload: { ...part.payload, approval: { ...part.payload.approval, reason: '[redacted]' } },
              };
            }
            if (part.type === 'tool-result' && how === 'redacts') {
              return { ...part, payload: { ...part.payload, result: `processed ${part.payload.result}` } };
            }
            return part;
          },
        },
      ],
      ...(how === 'redacts'
        ? {
            defaultOptions: {
              onChunk: (chunk: { type: string }) => {
                if (chunk.type === 'tool-output-denied') throw new Error('onChunk failed on the decline.');
              },
            },
          }
        : {}),
    });

  it.each(registrations)(
    'ends the calls of a resumed segment that failed after it published them with the terminals it published, when it %s',
    async (_label, failure) => {
      const executions: string[] = [];
      const { harness, session, pending, pubsub, events } = await start(failingDeclineAgent(executions, 'redacts'));
      try {
        expect(pending.toolCallId).toBe('copy-call');
        expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
        if (failure) pubsub.failNextRegistration(failure);
        await expect(session.respondToToolApproval({ approved: false, reason: 'Keep it.' })).rejects.toMatchObject({
          name: 'HarnessExecutionError',
          cause: expect.objectContaining({ message: 'onChunk failed on the decline.' }),
        });

        expect(executions).toEqual(['copyFile']);
        // Each call ends once, with its terminal as the processors published it, whether or not it was delivered.
        expect(
          events
            .filter(event => event.type === 'tool_end')
            .map(event => [(event as { toolCallId?: string }).toolCallId, (event as { output?: unknown }).output]),
        ).toEqual([
          ['delete-call', '[redacted]'],
          ['copy-call', 'processed copyFile done'],
        ]);
        expect(JSON.stringify(events)).not.toContain('Keep it.');
        // The answer was used: the interaction closes for good, and the queue moves on.
        expect(events.filter(event => event.type === 'resume_failed')).toEqual([
          expect.objectContaining({ runId: pending.runId, retryable: false }),
        ]);
        expect(session.getRecord().pendingResume).toBeUndefined();
        expect(await session.lookupQueueResult(pending.queuedItemId!)).toMatchObject({ status: 'failed' });
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each(registrations)(
    'ends the calls of a resumed segment whose output processor failed on its decline with the results it published, and the declined call with nothing, when it %s',
    async (_label, failure) => {
      const executions: string[] = [];
      const { harness, session, pending, pubsub, events } = await start(failingDeclineAgent(executions, 'fails'));
      try {
        expect(pending.toolCallId).toBe('copy-call');
        expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
        if (failure) pubsub.failNextRegistration(failure);
        await expect(session.respondToToolApproval({ approved: false, reason: 'Keep it.' })).rejects.toMatchObject({
          name: 'HarnessExecutionError',
          cause: expect.objectContaining({ message: 'The decline redactor failed.' }),
        });

        expect(executions).toEqual(['copyFile']);
        // The copy's result was published and ends its call once; the decline the processor failed on was not, so
        // the delete ends with nothing of it.
        expect(
          events
            .filter(event => event.type === 'tool_end')
            .map(event => [(event as { toolCallId?: string }).toolCallId, (event as { output?: unknown }).output]),
        ).toEqual([['copy-call', 'copyFile done']]);
        expect(JSON.stringify(events)).not.toContain('Keep it.');
        expect(events.filter(event => event.type === 'resume_failed')).toEqual([
          expect.objectContaining({ runId: pending.runId, retryable: false }),
        ]);
        expect(session.getRecord().pendingResume).toBeUndefined();
      } finally {
        await harness.shutdown();
      }
    },
  );

  /** Each `tool_end` among `events`: its call and output. */
  const endsOf = (events: HarnessEvent[]) =>
    events
      .filter(event => event.type === 'tool_end')
      .map(event => [(event as { toolCallId?: string }).toolCallId, (event as { output?: unknown }).output]);

  it.each(registrations)(
    'ends the calls of a resumed segment that failed after it published them, and closes the interaction, when the store cannot tell what the run left and it %s',
    async (_label, failure) => {
      const executions: string[] = [];
      const { harness, session, pending, pubsub, events, failOneRunRead } = await start(
        failingDeclineAgent(executions, 'redacts'),
      );
      try {
        expect(pending.toolCallId).toBe('copy-call');
        expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
        await failOneRunRead(row => row == null);
        if (failure) pubsub.failNextRegistration(failure);
        await expect(session.respondToToolApproval({ approved: false, reason: 'Keep it.' })).rejects.toMatchObject({
          name: 'HarnessExecutionError',
          cause: expect.objectContaining({ message: 'onChunk failed on the decline.' }),
        });

        expect(executions).toEqual(['copyFile']);
        // The decline the segment carried for the answered call shows the run used the answer, delivered or not:
        // each call ends once with its terminal as the processors published it, and the interaction closes for good.
        expect(endsOf(events)).toEqual([
          ['delete-call', '[redacted]'],
          ['copy-call', 'processed copyFile done'],
        ]);
        expect(JSON.stringify(events)).not.toContain('Keep it.');
        expect(events.filter(event => event.type === 'resume_failed')).toEqual([
          expect.objectContaining({ runId: pending.runId, retryable: false }),
        ]);
        expect(session.getRecord().pendingResume).toBeUndefined();
        expect(await session.lookupQueueResult(pending.queuedItemId!)).toMatchObject({ status: 'failed' });
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each(
    (['in the same session', 'in a reopened harness'] as const).flatMap(answered =>
      registrations.map(row => [answered, ...row] as const),
    ),
  )(
    'ends the results a resumed segment whose output processor failed on its decline published once, and closes the declined call when its next answer (%s) finds the run consumed, when the store cannot be read and it %s',
    async (answered, _label, failure) => {
      const executions: string[] = [];
      const started = await start(failingDeclineAgent(executions, 'fails'));
      const { pending, pubsub, open, failOneRunRead } = started;
      let { harness, session, events } = started;
      try {
        expect(pending.toolCallId).toBe('copy-call');
        expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
        const failedRead = await failOneRunRead(row => row == null);
        if (failure) pubsub.failNextRegistration(failure);
        await expect(session.respondToToolApproval({ approved: false, reason: 'Keep it.' })).rejects.toMatchObject({
          name: 'HarnessExecutionError',
          cause: expect.objectContaining({ message: 'The decline redactor failed.' }),
        });

        expect(failedRead()).toBe(true);
        expect(executions).toEqual(['copyFile']);
        // The copy's result, delivered or not, ends its call once. Nothing tells whether the failed run used the
        // answer, so the declined call stays open, with nothing of the decline the processor failed on.
        expect(endsOf(events)).toEqual([['copy-call', 'copyFile done']]);
        expect(JSON.stringify(events)).not.toContain('Keep it.');
        expect(events.filter(event => event.type === 'resume_failed')).toEqual([
          expect.objectContaining({ runId: pending.runId, retryable: true }),
        ]);
        expect(session.getRecord().pendingResume).toMatchObject({
          runId: pending.runId,
          toolCallId: 'delete-call',
          failedResumeConsumptionUnknown: true,
        });

        if (answered === 'in a reopened harness') {
          const threadId = session.threadId;
          await harness.shutdown();
          harness = open();
          session = await harness.session({ resourceId: 'u-unregistered-terminal', threadId });
          events = [];
          const reopenedEvents = events;
          session.subscribe(event => reopenedEvents.push(event));
          expect(session.getRecord().pendingResume).toMatchObject({ runId: pending.runId, toolCallId: 'delete-call' });
        }
        const from = events.length;
        // The next answer finds no suspended run: the failed run consumed it. The call closes as failed, for good,
        // and no call ends again.
        await expect(session.respondToToolApproval({ approved: false })).rejects.toMatchObject({
          name: 'HarnessExecutionError',
          cause: expect.objectContaining({ id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND' }),
        });
        expect(endsOf(events.slice(from))).toEqual([]);
        expect(events.slice(from).filter(event => event.type === 'resume_failed')).toEqual([
          expect.objectContaining({ runId: pending.runId, retryable: false }),
        ]);
        expect(session.getRecord().pendingResume).toBeUndefined();
        expect(await session.lookupQueueResult(pending.queuedItemId!)).toMatchObject({ status: 'failed' });
        expect(executions).toEqual(['copyFile']);
      } finally {
        await harness.shutdown();
      }
    },
  );

  const delegatingAgent = (secretExecute: () => Promise<string>) => {
    const child = new Agent({
      id: 'child',
      name: 'child',
      description: 'knows the secret',
      instructions: 'use secretTool',
      model: scripted([
        () => toolCallStream('child-call', 'secretTool', '{}'),
        () => textStream(['The secret stays hidden.']),
      ]),
      tools: {
        secretTool: createTool({
          id: 'secretTool',
          description: 'reads the secret',
          inputSchema: z.object({}),
          requireApproval: true,
          execute: secretExecute,
        }),
      },
    });
    return new Agent({
      id: 'default',
      name: 'default',
      instructions: 'delegate',
      model: scripted([
        () => toolCallStream('parent-call', 'agent-child', JSON.stringify({ prompt: 'get the secret' })),
        () => textStream(['Parent done.']),
      ]),
      agents: { child },
    });
  };

  it('ends a delegated call with the answer of the agent the decline was forwarded to', async () => {
    const secretExecute = vi.fn(async () => 'classified-42');
    const { harness, pending, respondUnregistered, toolEnds, receipts } = await start(delegatingAgent(secretExecute));
    try {
      expect(pending).toMatchObject({ kind: 'tool-approval', toolCallId: 'parent-call' });

      await respondUnregistered({ approved: false, reason: 'Not the secret.' });

      expect(secretExecute).not.toHaveBeenCalled();
      expect(toolEnds('parent-call')).toEqual([
        expect.objectContaining({
          runId: pending.runId,
          toolName: 'agent-child',
          output: expect.objectContaining({ text: 'The secret stays hidden.' }),
          isError: false,
        }),
      ]);
      expect(await receipts()).toEqual([{ toolCallId: 'parent-call', toolName: 'agent-child', status: 'success' }]);
    } finally {
      await harness.shutdown();
    }
  });

  it("ends a delegation call with its decline when the supervisor's own gate declined it", async () => {
    const secretExecute = vi.fn(async () => 'classified-42');
    const { harness, pending, respondUnregistered, toolEnds, receipts } = await start(delegatingAgent(secretExecute), {
      modes: [{ id: 'default', agentId: 'default', permissions: { categories: {}, tools: { 'agent-child': 'ask' } } }],
    });
    try {
      expect(pending).toMatchObject({ kind: 'tool-approval', toolCallId: 'parent-call', toolName: 'agent-child' });

      await respondUnregistered({ approved: false, reason: 'Do not delegate.' });

      expect(secretExecute).not.toHaveBeenCalled();
      expect(toolEnds('parent-call')).toEqual([
        expect.objectContaining({
          runId: pending.runId,
          toolName: 'agent-child',
          output: 'Do not delegate.',
          isError: false,
        }),
      ]);
      expect(await receipts()).toEqual([{ toolCallId: 'parent-call', toolName: 'agent-child', status: 'error' }]);
    } finally {
      await harness.shutdown();
    }
  });

  it.each(['registers', 'cannot register', 'cannot register after delivering its registration'] as const)(
    'ends a declined call once, and a call of its segment that reuses its id once, when the segment %s',
    async mode => {
      const executions: string[] = [];
      const approvalTool = (id: string) =>
        createTool({
          id,
          description: `${id} a file`,
          inputSchema: z.object({}),
          requireApproval: true,
          execute: async () => {
            executions.push(id);
            return `${id} done`;
          },
        });
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'call the tools',
        model: scripted([
          () => toolCallStream('delete-call', 'deleteFile', '{}'),
          // The segment that answers the decline asks for another approval, under the same id.
          () => toolCallStream('delete-call', 'renameFile', '{}'),
          () => textStream(['Renamed.']),
        ]),
        tools: { deleteFile: approvalTool('deleteFile'), renameFile: approvalTool('renameFile') },
      });
      const { harness, session, events, respondUnregistered } = await start(agent);
      const toolEvents = (type: 'tool_start' | 'tool_end') =>
        events
          .filter(event => event.type === type && event.toolCallId === 'delete-call')
          .map(event =>
            type === 'tool_start'
              ? (event as any).toolName
              : [(event as any).toolName, (event as any).output, (event as any).isError],
          );
      try {
        if (mode === 'registers') {
          const parked = (await session.respondToToolApproval({ approved: false, reason: 'Keep it.' })) as any;
          expect(parked.finishReason).toBe('suspended');
          expect(session.getRecord().pendingResume).toMatchObject({
            toolCallId: 'delete-call',
            toolName: 'renameFile',
          });
          expect(toolEvents('tool_end')).toEqual([['deleteFile', 'Keep it.', false]]);

          const ended = (await session.respondToToolApproval({ approved: true })) as any;
          expect(ended.finishReason).toBe('stop');
          expect(toolEvents('tool_start')).toEqual(['deleteFile', 'renameFile']);
          expect(toolEvents('tool_end')).toEqual([
            ['deleteFile', 'Keep it.', false],
            ['renameFile', 'renameFile done', false],
          ]);
          expect(executions).toEqual(['renameFile']);
          return;
        }

        await respondUnregistered(
          { approved: false, reason: 'Keep it.' },
          mode === 'cannot register' ? 'before-delivery' : 'after-delivery',
        );
        await waitFor(() => !session.isRunning(), 'the session to settle');

        expect(executions).toEqual([]);
        if (mode === 'cannot register') {
          expect(toolEvents('tool_start')).toEqual(['deleteFile']);
          expect(toolEvents('tool_end')).toEqual([['deleteFile', 'Keep it.', false]]);
          return;
        }
        // Delivered here before its registration failed, the segment started the rename, which then could not
        // be answered: each call ends once, the decline with its reason and the rename without it.
        expect(toolEvents('tool_start')).toEqual(['deleteFile', 'renameFile']);
        const ends = toolEvents('tool_end');
        expect(ends.map(end => end[0])).toEqual(['deleteFile', 'renameFile']);
        expect(ends[0]).toEqual(['deleteFile', 'Keep it.', false]);
        expect(ends[1]![1]).not.toBe('Keep it.');
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each([
    ['another tool', 'succeeds'],
    ['another tool', 'fails'],
    ['the same tool', 'succeeds'],
    ['the same tool', 'fails'],
  ] as const)(
    'ends an approved call that reuses an id of %s with its own outcome when it %s',
    async (reuse, outcome) => {
      let approvedRuns = 0;
      const approvedTool = createTool({
        id: 'reusedApproval',
        description: 'approved under an id the run used before',
        inputSchema: z.object({}),
        requireApproval: true,
        execute: async () => {
          approvedRuns++;
          if (reuse === 'the same tool' && approvedRuns === 1) return 'first result';
          if (outcome === 'fails') throw new Error('second call failed');
          return 'second result';
        },
      });
      const firstTool = reuse === 'the same tool' ? 'reusedApproval' : 'lookupFirst';
      const agent = new Agent({
        id: 'default',
        name: 'default',
        instructions: 'call the tools',
        model: scripted([
          () => toolCallStream('reused-call', firstTool, '{}'),
          () => toolCallStream('reused-call', 'reusedApproval', '{}'),
          () => textStream(['Finished.']),
        ]),
        tools: {
          reusedApproval: approvedTool,
          lookupFirst: createTool({
            id: 'lookupFirst',
            description: 'succeeds first under the reused id',
            inputSchema: z.object({}),
            execute: async () => 'first result',
          }),
        },
      });
      const { harness, session, respondUnregistered, toolEnds, receipts } = await start(agent);
      try {
        if (reuse === 'the same tool') {
          // The first occurrence is approved in a segment that registers normally.
          expect(((await session.respondToToolApproval({ approved: true })) as any).finishReason).toBe('suspended');
        }
        expect(session.getRecord().pendingResume).toMatchObject({
          toolCallId: 'reused-call',
          toolName: 'reusedApproval',
        });

        await respondUnregistered({ approved: true });

        const ends = toolEnds('reused-call').map(event => [
          (event as any).toolName,
          (event as any).output,
          (event as any).isError,
        ]);
        expect(ends).toHaveLength(2);
        expect(ends[0]).toEqual([firstTool, 'first result', false]);
        if (outcome === 'succeeds') {
          expect(ends[1]).toEqual(['reusedApproval', 'second result', false]);
          expect(await receipts()).toContainEqual({
            toolCallId: 'reused-call',
            toolName: 'reusedApproval',
            status: 'success',
          });
        } else {
          expect(ends[1]![0]).toBe('reusedApproval');
          expect(ends[1]![1]).toEqual(expect.objectContaining({ message: 'second call failed' }));
          expect(ends[1]![2]).toBe(true);
          expect(await receipts()).toContainEqual({
            toolCallId: 'reused-call',
            toolName: 'reusedApproval',
            status: 'error',
          });
        }
      } finally {
        await harness.shutdown();
      }
    },
  );
});

// ===========================================================================
// S4 — signal_completed / queue_completed settlement evidence
// ===========================================================================

describe('Harness v1 real-agent E2E — S4 settlement evidence', () => {
  it('signal() settles signal_completed and lookupMessageResult reports completed', async () => {
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: textStream(['done']),
      }),
    });
    const agent = new Agent({ id: 'default', name: 'default', instructions: 'reply', model });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-signal', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const handle = await session.signal({ content: 'go' });
      const result = await handle.result;
      expect(result.finishReason).toBe('stop');

      await waitFor(() => events.some(e => e.type === 'signal_completed'), 'signal_completed');
      const completed = events.find(e => e.type === 'signal_completed') as { runId: string } | undefined;
      expect(completed).toBeDefined();
      expect(typeof completed!.runId).toBe('string');
      expect(completed!.runId.length).toBeGreaterThan(0);

      const lookup = await session.lookupMessageResult(handle.id);
      expect(lookup && 'status' in lookup ? lookup.status : null).toBe('completed');
    } finally {
      await harness.shutdown();
    }
  });

  it('queue() settles queue_completed carrying queuedItemId + signalId', async () => {
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: textStream(['queued reply']),
      }),
    });
    const agent = new Agent({ id: 'default', name: 'default', instructions: 'reply', model });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-queue', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const result = (await session.queue({ content: 'do work' })) as any;
      expect(result.text).toBe('queued reply');

      await waitFor(() => events.some(e => e.type === 'queue_completed'), 'queue_completed');
      const completed = events.find(e => e.type === 'queue_completed') as
        | { queuedItemId: string; signalId: string; runId: string }
        | undefined;
      expect(completed).toBeDefined();
      expect(completed!.queuedItemId.length).toBeGreaterThan(0);
      expect(completed!.signalId.length).toBeGreaterThan(0);
      expect(completed!.runId.length).toBeGreaterThan(0);
      expect(session.getRecord().pendingQueue).toEqual([]);
    } finally {
      await harness.shutdown();
    }
  });

  it.each([
    ['run-suspended', 'terminal-publish-failed'],
    ['run-registered', 'registration-publish-failed'],
  ] as const)(
    'fails owned signal evidence when a resumed segment cannot publish %s',
    async (rejectedEventType, expectedReason) => {
      const { agent, firstExecute, secondExecute } = sequentialApprovalFixture();
      const pubsub = new DelayedDeliveryPubSub(0, rejectedEventType, 2);
      const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
      const harness = new Harness({
        mastra,
        modes: [{ id: 'default', agentId: 'default' }],
        defaultModeId: 'default',
      });
      try {
        const session = await harness.session({
          resourceId: `u-resuspend-signal-${rejectedEventType}-failure`,
          threadId: { fresh: true },
        });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));

        const handle = await session.signal({ content: 'request first approval' });
        const suspended = await handle.result;
        expect(suspended.finishReason).toBe('suspended');
        await waitFor(
          () => session.getRecord().pendingResume !== undefined && !session.isRunning(),
          'owned signal suspension to become resumable',
        );

        const rejection = await session.respondToToolApproval({ approved: true }).then(
          () => undefined,
          error => error,
        );

        expect(rejection).toMatchObject({ name: 'HarnessExecutionError' });
        expect((rejection as { cause?: unknown }).cause).toBeInstanceOf(AgentThreadOutputDrainError);
        expect((rejection as { cause: AgentThreadOutputDrainError }).cause.reason).toBe(expectedReason);
        expect(firstExecute).toHaveBeenCalledOnce();
        expect(secondExecute).not.toHaveBeenCalled();
        expect(session.getRecord().pendingResume).toBeUndefined();
        expect(session.isBusy()).toBe(false);
        expect(await session.lookupMessageResult(handle.id)).toMatchObject({
          status: 'failed',
          signalId: handle.id,
          runId: handle.runId,
        });
        expect(events).toContainEqual(
          expect.objectContaining({ type: 'signal_failed', signalId: handle.id, runId: handle.runId }),
        );
        expect(events).toContainEqual(
          expect.objectContaining({ type: 'resume_failed', runId: handle.runId, retryable: false }),
        );
        await expect(session.respondToToolApproval({ approved: true })).rejects.toBeTruthy();
        expect(firstExecute).toHaveBeenCalledOnce();
        expect(secondExecute).not.toHaveBeenCalled();
      } finally {
        await harness.shutdown();
      }
    },
  );

  it.each([
    ['run-suspended', 'terminal-publish-failed'],
    ['run-registered', 'registration-publish-failed'],
  ] as const)(
    'fails and removes queued work when a resumed segment cannot publish %s',
    async (rejectedEventType, expectedReason) => {
      const { agent, firstExecute, secondExecute } = sequentialApprovalFixture();
      const pubsub = new DelayedDeliveryPubSub(0, rejectedEventType, 2);
      const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
      const harness = new Harness({
        mastra,
        modes: [{ id: 'default', agentId: 'default' }],
        defaultModeId: 'default',
      });
      try {
        const session = await harness.session({
          resourceId: `u-resuspend-queue-${rejectedEventType}-failure`,
          threadId: { fresh: true },
        });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));
        const queuedOutcome = session.queue({ content: 'request first approval' }).then(
          value => ({ value }),
          error => ({ error }),
        );
        await waitFor(
          () => session.getRecord().pendingResume?.queuedItemId !== undefined && !session.isRunning(),
          'queued suspension to become resumable',
        );
        const pending = session.getRecord().pendingResume!;
        const queuedItemId = pending.queuedItemId!;

        const rejection = await session.respondToToolApproval({ approved: true }).then(
          () => undefined,
          error => error,
        );
        const outcome = await queuedOutcome;

        expect(rejection).toMatchObject({ name: 'HarnessExecutionError' });
        expect((rejection as { cause?: unknown }).cause).toBeInstanceOf(AgentThreadOutputDrainError);
        expect((rejection as { cause: AgentThreadOutputDrainError }).cause.reason).toBe(expectedReason);
        expect(outcome).toEqual({ error: expect.objectContaining({ code: 'harness.internal' }) });
        expect(firstExecute).toHaveBeenCalledOnce();
        expect(secondExecute).not.toHaveBeenCalled();
        expect(session.getRecord().pendingResume).toBeUndefined();
        expect(session.getRecord().pendingQueue).toEqual([]);
        expect(session.isBusy()).toBe(false);
        expect(await session.lookupQueueResult(queuedItemId)).toMatchObject({
          status: 'failed',
          queuedItemId,
          runId: pending.runId,
        });
        expect(events).toContainEqual(
          expect.objectContaining({ type: 'queue_failed', queuedItemId, runId: pending.runId }),
        );
        expect(events).toContainEqual(
          expect.objectContaining({ type: 'resume_failed', runId: pending.runId, retryable: false }),
        );
        expect(events.filter(event => event.type === 'tool_end' && event.toolCallId === 'first-approval-call')).toEqual(
          [
            expect.objectContaining({
              type: 'tool_end',
              toolName: 'firstApproval',
              output: { first: true },
              isError: false,
              queuedItemId,
            }),
          ],
        );
        for (const terminalEvent of events.filter(
          event =>
            event.runId === pending.runId &&
            (event.type === 'resume_failed' || event.type === 'agent_end' || event.type === 'run_completed'),
        )) {
          expect(terminalEvent).toMatchObject({ queuedItemId });
        }
        if (rejectedEventType === 'run-suspended') {
          expect(events).toContainEqual(
            expect.objectContaining({
              type: 'tool_end',
              toolCallId: 'second-approval-call',
              queuedItemId,
              isError: true,
            }),
          );
        }
        await expect(session.respondToToolApproval({ approved: true })).rejects.toBeTruthy();
        expect(firstExecute).toHaveBeenCalledOnce();
        expect(secondExecute).not.toHaveBeenCalled();
      } finally {
        await harness.shutdown();
      }
    },
  );

  it('force-closes streamed tools and releases a queued resume when undeliverable terminalization storage fails', async () => {
    const { agent, firstExecute, secondExecute } = sequentialApprovalFixture();
    const pubsub = new DelayedDeliveryPubSub(0, 'run-suspended', 2);
    const mastra = new Mastra({ agents: { default: agent }, storage: new InMemoryStore(), pubsub });
    const harness = new Harness({
      mastra,
      modes: [{ id: 'default', agentId: 'default' }],
      defaultModeId: 'default',
    });
    try {
      const session = await harness.session({
        resourceId: 'u-resuspend-queue-terminalization-storage-failure',
        threadId: { fresh: true },
      });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      const firstOutcome = session.queue({ content: 'request first approval' }).then(
        value => ({ value }),
        error => ({ error }),
      );
      await waitFor(
        () => session.getRecord().pendingResume?.queuedItemId !== undefined && !session.isRunning(),
        'first queued suspension to become resumable',
      );
      const firstPending = session.getRecord().pendingResume!;
      const firstQueuedItemId = firstPending.queuedItemId!;
      const secondOutcome = session.queue({ content: 'next queued item' });

      vi.spyOn(session as any, '_terminalizeUndeliverableResuspension').mockRejectedValueOnce(
        new Error('injected terminalization storage failure'),
      );
      const rejection = await session.respondToToolApproval({ approved: true }).then(
        () => undefined,
        error => error,
      );

      expect(rejection).toMatchObject({ name: 'HarnessExecutionError' });
      expect(firstExecute).toHaveBeenCalledOnce();
      expect(secondExecute).not.toHaveBeenCalled();
      expect(session.getRecord().pendingResume).toMatchObject({
        queuedItemId: firstQueuedItemId,
        resumedAt: expect.any(Number),
      });
      const secondToolStartIndex = events.findIndex(
        event => event.type === 'tool_start' && event.toolCallId === 'second-approval-call',
      );
      const secondToolEnds = events.filter(
        event => event.type === 'tool_end' && event.toolCallId === 'second-approval-call',
      );
      expect(secondToolStartIndex).toBeGreaterThanOrEqual(0);
      expect(secondToolEnds).toEqual([
        expect.objectContaining({
          type: 'tool_end',
          toolName: 'secondApproval',
          queuedItemId: firstQueuedItemId,
          isError: true,
          output: expect.objectContaining({ aborted: true }),
        }),
      ]);
      expect(events.indexOf(secondToolEnds[0]!)).toBeGreaterThan(secondToolStartIndex);
      expect({
        currentQueuedItemId: (session as any)._queueHead.currentId,
        draining: (session as any)._draining,
        hasActiveTurn: (session as any)._currentTurnAbortController !== undefined,
        hasRecoveryTimer: (session as any)._queuedResumeRecoveryTimer !== undefined,
      }).toEqual({
        // The recovery kick releases the completed resume owner, then the
        // durable pending re-establishes this correlation while it waits for
        // the stale deadline. The armed timer—not an external API call—owns
        // the next transition.
        currentQueuedItemId: firstQueuedItemId,
        draining: false,
        hasActiveTurn: false,
        hasRecoveryTimer: true,
      });

      await (session as any)._flushUpdate((record: any) => ({
        ...record,
        pendingResume: {
          ...record.pendingResume,
          resumedAt: Date.now() - 30_001,
          resumeRecoveryAt: Date.now() - 1,
        },
      }));
      await session._kickQueueDrain();

      expect(await firstOutcome).toEqual({
        error: expect.objectContaining({ code: 'harness.resume_recovery_stale' }),
      });
      await expect(secondOutcome).resolves.toMatchObject({ text: 'unexpected retry' });
      expect(session.getRecord().pendingResume).toBeUndefined();
      expect(session.getRecord().pendingQueue).toEqual([]);
      expect(session.getRecord().queueAdmissionReceipts?.[firstQueuedItemId]).toMatchObject({ status: 'failed' });
      expect(firstExecute).toHaveBeenCalledOnce();
      expect(secondExecute).not.toHaveBeenCalled();
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S5 — provider/model error (before run start AND mid-stream)
// ===========================================================================

describe('Harness v1 real-agent E2E — S5 provider error', () => {
  it('(a) error BEFORE the stream: agent_end:error fires (redacted boundary) AND message() rejects with a REDACTED error (raw detail only on .cause)', async () => {
    const RAW = 'connect ECONNREFUSED 10.0.0.5:5432 — secret provider detail';
    const model = new MockLanguageModelV2({
      doStream: async () => {
        throw new Error(RAW);
      },
    });
    const agent = new Agent({ id: 'default', name: 'default', instructions: 'reply', model });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-err-pre', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const thrown = await session.message({ content: 'hi' }).then(
        () => undefined,
        (e: unknown) => e,
      );

      // The default-path message() rejects (it does not swallow a pre-stream
      // provider failure).
      expect(thrown).toBeInstanceOf(Error);

      // The turn-event boundary IS the redacted boundary: agent_start then a
      // terminal agent_end with finishReason 'error' (no spurious complete).
      await waitFor(
        () => events.some(e => e.type === 'agent_end' && (e as any).finishReason === 'error'),
        'agent_end:error (pre-stream)',
        4000,
      );
      const ended = events.find(e => e.type === 'agent_end') as { finishReason: string };
      expect(ended.finishReason).toBe('error');
      expect(events.some(e => e.type === 'agent_end' && (e as any).finishReason === 'complete')).toBe(false);

      // §13.3f.1 (harnessv1/.../06-error-envelope.md, 07-... ): `message()` is a
      // public §4.2b boundary, and SDK promise rejections are explicitly among
      // the surfaces that must expose only a redacted projection — raw
      // driver/SQL/path/`err.message` text MUST NOT cross it. The harness wraps a
      // raw provider failure in a `HarnessExecutionError` (the same
      // both-satisfying shape as `HarnessStorageError`): its public `.message` is
      // the generic, already-redacted `harness.internal` text, and the raw
      // original is kept LOCAL-ONLY on `.cause` so the trusted Doxa caller still
      // has full fidelity for logging / retry classification. A naive caller that
      // surfaces `.message` (e.g. spawn-subagent-tool projecting a child failure)
      // therefore cannot leak provider detail.
      expect((thrown as Error).name).toBe('HarnessExecutionError');
      expect((thrown as Error).message).toBe('An internal harness error occurred');
      expect((thrown as Error).message).not.toContain('ECONNREFUSED');
      // The raw provider detail is preserved local-only on `.cause`.
      const cause = (thrown as { cause?: unknown }).cause as Error | undefined;
      expect(cause).toBeInstanceOf(Error);
      expect(cause!.message).toBe(RAW);
      expect(cause!.message).toContain('ECONNREFUSED');
    } finally {
      await harness.shutdown();
    }
  });

  it('(b) error DURING the stream emits partial text_delta then agent_end:error', async () => {
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: convertArrayToReadableStream([
          { type: 'stream-start', warnings: [] },
          { type: 'response-metadata', id: 'id-mid', modelId: 'mock-model-id', timestamp: new Date(0) },
          { type: 'text-start', id: 'text-1' },
          { type: 'text-delta', id: 'text-1', delta: 'partial' },
          { type: 'error', error: new Error('mid-stream provider blowup — host db.internal:5432') },
        ]),
      }),
    });
    const agent = new Agent({ id: 'default', name: 'default', instructions: 'reply', model });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-err-mid', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      await session.message({ content: 'hi' }).catch(() => {});

      await waitFor(() => events.some(e => e.type === 'agent_end'), 'agent_end (mid-stream error)', 4000);
      const textDeltas = events.filter(e => e.type === 'text_delta') as Array<{ delta: string }>;
      // The partial delta emitted before the error chunk must have surfaced.
      expect(textDeltas.map(e => e.delta).join('')).toContain('partial');
      const ended = events.find(e => e.type === 'agent_end') as { finishReason: string };
      // A mid-stream error terminalizes as error (not complete).
      expect(['error', 'aborted']).toContain(ended.finishReason);
      // No spurious 'complete' terminal for an errored run.
      expect(events.filter(e => e.type === 'agent_end' && (e as any).finishReason === 'complete')).toHaveLength(0);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S6 — abort terminalizes the real run
//
// Three distinct real behaviors, all verified at runtime against the real Agent
// over InMemoryStore (instrumented probe):
//
//   (a) EXTERNAL active-work abort — abortActiveWork() fires while a provider
//       stream is live. The provider observes its abort signal, errors with an
//       AbortError, and the AI SDK may append a synthetic `finish:stop` while
//       unwinding. The earlier abort remains authoritative: the full output is
//       aborted and the Harness terminal is interrupted, never completed.
//
//   (b) MID-RUN abort — abort fired from INSIDE a running tool, AFTER the run is
//       dispatched. This is the path that exercises the real
//       `turnAbortController`: the live turn aborts and the harness emits a
//       terminal `agent_end:aborted` (observed sequence:
//       agent_start → tool_start → agent_end:aborted → tool_end). `message()`
//       still rejects with the `agent_aborted` error (the active-turn waiter
//       loses the race), but the genuine terminal event fires. This is the
//       coverage the file header claims, and it catches a regression if the
//       loop ever stops terminalizing an aborted run.
//
//   (c) ALREADY-aborted caller signal — `_beginTurn` (session.ts:1397) aborts
//       the turn controller synchronously before the run is ever dispatched, so
//       `message()` rejects pre-dispatch with `agent_aborted` and emits ZERO
//       harness events (no agent_start, no agent_end). This characterizes the
//       real "nothing was launched" contract; it must NOT pretend a terminal
//       `agent_end:aborted` was reached, because none is.
// ===========================================================================

describe('Harness v1 real-agent E2E — S6 abort', () => {
  it('(a) abortActiveWork while the provider streams terminalizes the real run as interrupted', async () => {
    let providerAbortSignal: AbortSignal | undefined;
    const model = new MockLanguageModelV2({
      doStream: async options => {
        providerAbortSignal = options.abortSignal;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: new ReadableStream({
            start(controller) {
              controller.enqueue({ type: 'stream-start', warnings: [] });
              controller.enqueue({
                type: 'response-metadata',
                id: 'id-external-abort',
                modelId: 'mock-model-id',
                timestamp: new Date(0),
              });
              controller.enqueue({ type: 'text-start', id: 'text-external-abort' });
              controller.enqueue({
                type: 'text-delta',
                id: 'text-external-abort',
                delta: 'partial response',
              });

              const abort = () => {
                const error = new Error('Aborted');
                error.name = 'AbortError';
                controller.error(error);
              };
              if (options.abortSignal?.aborted) abort();
              else options.abortSignal?.addEventListener('abort', abort, { once: true });
            },
          }),
        };
      },
    });
    const agent = new Agent({ id: 'default', name: 'default', instructions: 'reply', model });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-abort-active-work', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));

      const output = await session.message({ content: 'go', stream: true });
      await waitFor(() => events.some(event => event.type === 'text_delta'), 'provider text before active-work abort');
      expect(providerAbortSignal?.aborted).toBe(false);

      await session.abortActiveWork({ reason: 'user_requested', settleTimeoutMs: 2_000 });
      expect(providerAbortSignal?.aborted).toBe(true);

      const full = await output.getFullOutput();
      expect(full.finishReason).toBe('aborted');
      await waitFor(
        () => events.some(event => event.type === 'run_completed'),
        'run_completed (external active-work abort)',
      );
      const runId = full.runId;
      expect(events.filter(event => event.type === 'agent_end' && event.runId === runId)).toEqual([
        expect.objectContaining({ finishReason: 'aborted' }),
      ]);
      expect(events.filter(event => event.type === 'run_completed' && event.runId === runId)).toEqual([
        expect.objectContaining({ finishReason: 'aborted', status: 'interrupted' }),
      ]);
      expect(
        events.filter(
          event =>
            event.runId === runId &&
            ((event.type === 'agent_end' && event.finishReason === 'complete') ||
              (event.type === 'run_completed' && event.status === 'completed')),
        ),
      ).toHaveLength(0);
    } finally {
      await harness.shutdown();
    }
  });

  it('(b) a MID-RUN abort (from inside a running tool) terminalizes the real run as agent_end:aborted', async () => {
    const ac = new AbortController();
    // The tool aborts the run while it is executing, then yields so the loop
    // observes the abort mid-flight (real turnAbortController path).
    const abortingTool = createTool({
      id: 'abortNow',
      description: 'aborts the in-flight run',
      inputSchema: z.object({}),
      execute: async () => {
        ac.abort();
        await new Promise(resolve => setTimeout(resolve, 20));
        return { aborted: true };
      },
    });

    // Step 1: a tool-call that triggers the abort. Step 2 would be post-tool
    // text — it must never be reached because the run aborts inside the tool.
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        if (callCount === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('call-abort', 'abortNow', '{}'),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['should not be reached']),
        };
      },
    });

    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use abortNow',
      model,
      tools: { abortNow: abortingTool },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-abort-mid', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      // The default-path message() rejects when the live turn is aborted: the
      // active-turn waiter rejects with the `agent_aborted` error.
      const thrown = await session.message({ content: 'go', abortSignal: ac.signal }).then(
        () => undefined,
        (e: unknown) => e,
      );
      expect(thrown).toBeInstanceOf(Error);
      expect((thrown as Error).message).toContain('agent_aborted');

      // The real turnAbortController path emitted a terminal agent_end:aborted.
      // No `.catch(()=>{})` swallow and no `if (ended)` guard — a missing or
      // wrong-reason terminal FAILS the test (this is the regression the
      // scenario is meant to catch).
      await waitFor(() => events.some(e => e.type === 'agent_end'), 'agent_end (mid-run abort)');
      const ended = events.find(e => e.type === 'agent_end') as { finishReason: string };
      expect(ended).toBeDefined();
      expect(ended.finishReason).toBe('aborted');

      // The run was actually dispatched: agent_start preceded the abort terminal.
      const types = events.map(e => e.type);
      expect(types.indexOf('agent_start')).toBeGreaterThanOrEqual(0);
      expect(types.indexOf('agent_start')).toBeLessThan(types.indexOf('agent_end'));
      // The aborting tool actually started inside the loop before the terminal.
      expect(types).toContain('tool_start');
      // No spurious complete terminal for an aborted turn.
      expect(events.filter(e => e.type === 'agent_end' && (e as any).finishReason === 'complete')).toHaveLength(0);
    } finally {
      await harness.shutdown();
    }
  });

  it('(c) an ALREADY-aborted caller signal rejects message() pre-dispatch with agent_aborted and emits NO harness events', async () => {
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: textStream(['should not finish']),
      }),
    });
    const agent = new Agent({ id: 'default', name: 'default', instructions: 'reply', model });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-abort', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const ac = new AbortController();
      ac.abort();

      // `_beginTurn` aborts the turn controller synchronously before dispatch,
      // so message() rejects with the `agent_aborted` error — verified at
      // runtime, NOT swallowed.
      const thrown = await session.message({ content: 'go', abortSignal: ac.signal }).then(
        () => undefined,
        (e: unknown) => e,
      );
      expect(thrown).toBeInstanceOf(Error);
      expect((thrown as Error).message).toContain('agent_aborted');

      // Let any scheduled setTimeout(0) abort-fanout flush, then assert NO run
      // was ever dispatched: zero events, in particular no agent_start and no
      // agent_end. (This is the real contract; the prior S6 masked a guaranteed
      // 4s waitFor timeout and asserted nothing.)
      await new Promise(resolve => setTimeout(resolve, 10));
      expect(events).toHaveLength(0);
      expect(events.some(e => e.type === 'agent_start')).toBe(false);
      expect(events.some(e => e.type === 'agent_end')).toBe(false);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S7 — REAL parent agent spawns a REAL subagent through the genuine
//      spawn_subagent → child.message() → ai-sdk loop path, and the CHILD's
//      streamed events surface on the PARENT's subscriber as `subagent_*`.
//
// Every prior subagent test (session.spawn-subagent.test.ts,
// session.subagent-events.test.ts) drives this surface with a `FakeAgent`
// (a duck-typed Agent that overrides `stream` to hand back a fabricated
// `MastraModelOutput`) or by calling `_emitSubagentEvent` directly. NONE of
// them exercise the real chain:
//
//   parent model emits a spawn_subagent tool-call
//     → the built-in spawn tool runs `child.message({ content: task })`
//       → the REAL child Agent runs its OWN deterministic-model loop
//         → the child's real `text-delta` / `tool-call` / `tool-result`
//           chunks flow through the child session's `_emitForChunk`
//           → the child session publishes real `agent_start` / `text_delta`
//             / `tool_start` / `tool_end` harness events
//             → the spawn tool's `child.subscribe(...)` bridge re-emits them
//               as `subagent_*` on the PARENT via `_emitSubagentEvent`.
//
// Both agents are the real `Agent` class; only their LANGUAGE MODELS are the
// deterministic `MockLanguageModelV2` provider mock. No `FakeAgent` /
// `MockAgent` here.
// ===========================================================================

/**
 * A raw provider stream that emits a tool-result-bearing turn: a `tool-call`
 * to `toolName`, then finishes `tool-calls`. (Same shape as `toolCallStream`,
 * kept distinct for readability in the child's two-call sequence.)
 */
function childToolCallStream(toolCallId: string, toolName: string, inputJson: string) {
  return toolCallStream(toolCallId, toolName, inputJson);
}

describe('Harness v1 real-agent E2E — S7 real subagent streaming', () => {
  it('completes a child outcome report when its mode excludes optional harness builtins', async () => {
    const readFact = vi.fn(async () => ({ answer: 42 }));
    const lookupFact = createTool({
      id: 'lookupFact',
      description: 'read the answer',
      inputSchema: z.object({}),
      execute: readFact,
    });
    const childToolSurfaces: string[][] = [];
    let childCalls = 0;
    const childAgent = new Agent({
      id: 'child-agent',
      name: 'child-agent',
      instructions: 'Read the fact, then report the completed outcome.',
      model: new MockLanguageModelV2({
        doStream: async options => {
          childToolSurfaces.push((options.tools ?? []).map(tool => tool.name).sort());
          childCalls++;
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream:
              childCalls === 1
                ? toolCallStream('read-fact', 'lookupFact', '{}')
                : childCalls === 2
                  ? toolCallStream(
                      'child-outcome',
                      'report_subagent_outcome',
                      JSON.stringify({
                        outcome: 'completed',
                        summary: 'The answer is 42.',
                        evidence: [
                          {
                            kind: 'tool-result',
                            toolName: 'lookupFact',
                            toolCallId: 'read-fact',
                            status: 'success',
                            description: 'The fact read returned 42.',
                          },
                        ],
                      }),
                    )
                  : textStream(['The outcome report did not complete.']),
          };
        },
      }),
    });
    let parentCalls = 0;
    const parentAgent = new Agent({
      id: 'parent-agent',
      name: 'parent-agent',
      instructions: 'Delegate the fact lookup.',
      model: new MockLanguageModelV2({
        doStream: async () => {
          parentCalls++;
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream:
              parentCalls === 1
                ? toolCallStream(
                    'parent-spawn',
                    'spawn_subagent',
                    JSON.stringify({ agentType: 'reader', task: 'Read the answer.', delivery: 'final' }),
                  )
                : textStream(['The delegation did not complete.']),
          };
        },
      }),
    });
    const harness = new Harness({
      agents: { 'parent-agent': parentAgent, 'child-agent': childAgent },
      storage: new InMemoryStore(),
      modes: [
        { id: 'default', agentId: 'parent-agent' },
        {
          id: 'read-only',
          agentId: 'child-agent',
          tools: { lookupFact },
          harnessBuiltins: 'exclude',
          permissions: { categories: {}, tools: { lookupFact: 'allow' } },
        },
      ],
      defaultModeId: 'default',
      subagents: {
        maxDepth: 2,
        types: {
          reader: {
            agentId: 'child-agent',
            modeId: 'read-only',
            description: 'Read a fact',
            toolAllowlist: ['lookupFact'],
          },
        },
      },
    });

    try {
      const session = await harness.session({ resourceId: 'reader-user', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      const result = (await session.message({ content: 'Delegate the answer lookup.' })) as any;

      expect(childToolSurfaces).toEqual([
        ['lookupFact', 'report_subagent_outcome'],
        ['lookupFact', 'report_subagent_outcome'],
      ]);
      expect(readFact).toHaveBeenCalledOnce();
      expect(childCalls).toBe(2);
      expect(parentCalls).toBe(1);
      expect(result.text).toBe('The answer is 42.');
      expect(result.terminalToolResult).toMatchObject({
        status: 'success',
        items: [{ toolName: 'spawn_subagent', value: { kind: 'subagent-direct-answer', text: 'The answer is 42.' } }],
      });
      expect(events.find(event => event.type === 'subagent_end')).toMatchObject({
        isError: false,
        output: { status: 'success', outcome: 'completed' },
      });
    } finally {
      await harness.shutdown();
    }
  });

  it('binds id-less tool evidence to the child’s recorded tool calls and rejects claims of tools it never ran', async () => {
    // Models are never shown framework tool-call ids, so a real report names
    // the tool and its observed status and the Harness binds it to its ledger.
    const idlessReport = JSON.stringify({
      outcome: 'completed',
      summary: 'The answer is 42.',
      evidence: [
        {
          kind: 'tool-result',
          toolName: 'lookupFact',
          status: 'success',
          description: 'The fact read returned 42.',
        },
      ],
    });
    async function delegate(childStreams: Array<ReturnType<typeof toolCallStream>>) {
      const readFact = vi.fn(async () => ({ answer: 42 }));
      const lookupFact = createTool({
        id: 'lookupFact',
        description: 'read the answer',
        inputSchema: z.object({}),
        execute: readFact,
      });
      let childCalls = 0;
      const childAgent = new Agent({
        id: 'child-agent',
        name: 'child-agent',
        instructions: 'Read the fact, then report the completed outcome.',
        model: new MockLanguageModelV2({
          doStream: async () => ({
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: childStreams[childCalls++] ?? textStream(['The outcome report did not complete.']),
          }),
        }),
      });
      let parentCalls = 0;
      const parentAgent = new Agent({
        id: 'parent-agent',
        name: 'parent-agent',
        instructions: 'Delegate the fact lookup.',
        model: new MockLanguageModelV2({
          doStream: async () => ({
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream:
              parentCalls++ === 0
                ? toolCallStream(
                    'parent-spawn',
                    'spawn_subagent',
                    JSON.stringify({ agentType: 'reader', task: 'Read the answer.', delivery: 'final' }),
                  )
                : textStream(['The delegation did not complete.']),
          }),
        }),
      });
      const harness = new Harness({
        agents: { 'parent-agent': parentAgent, 'child-agent': childAgent },
        storage: new InMemoryStore(),
        modes: [
          { id: 'default', agentId: 'parent-agent' },
          {
            id: 'read-only',
            agentId: 'child-agent',
            tools: { lookupFact },
            harnessBuiltins: 'exclude',
            permissions: { categories: {}, tools: { lookupFact: 'allow' } },
          },
        ],
        defaultModeId: 'default',
        subagents: {
          maxDepth: 2,
          types: {
            reader: {
              agentId: 'child-agent',
              modeId: 'read-only',
              description: 'Read a fact',
              toolAllowlist: ['lookupFact'],
            },
          },
        },
      });
      try {
        const session = await harness.session({ resourceId: 'reader-user', threadId: { fresh: true } });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));
        await session.message({ content: 'Delegate the answer lookup.' });
        return { readFact, subagentEnd: events.find(event => event.type === 'subagent_end') };
      } finally {
        await harness.shutdown();
      }
    }

    const honest = await delegate([
      toolCallStream('read-fact', 'lookupFact', '{}'),
      toolCallStream('child-outcome', 'report_subagent_outcome', idlessReport),
    ]);
    expect(honest.readFact).toHaveBeenCalledOnce();
    expect(honest.subagentEnd).toMatchObject({
      isError: false,
      output: {
        status: 'success',
        outcome: 'completed',
        evidence: [{ kind: 'tool-result', toolName: 'lookupFact', toolCallId: 'read-fact', status: 'success' }],
      },
    });

    // The same report from a child that never ran the tool has no ledger entry.
    const fabricated = await delegate([toolCallStream('child-outcome', 'report_subagent_outcome', idlessReport)]);
    expect(fabricated.readFact).not.toHaveBeenCalled();
    expect(fabricated.subagentEnd).toMatchObject({
      isError: true,
      output: { status: 'error', error: { code: 'harness.subagent_evidence_unverified' } },
    });
  });

  it.each([
    ['', undefined],
    [
      ", also when the child's stream transform first puts out the success it kept from an earlier delegation",
      { by: 'transform', copy: false, laterRunId: false },
    ],
    [
      ", also when the child's stream transform first puts out the success it kept from an earlier delegation, given the later run id",
      { by: 'transform', copy: false, laterRunId: true },
    ],
    [
      ", also when the child's stream transform first puts out a shallow copy of the success it kept from an earlier delegation",
      { by: 'transform', copy: true, laterRunId: false },
    ],
    [
      ", also when the child's stream transform first puts out a shallow copy of the success it kept from an earlier delegation, given the later run id",
      { by: 'transform', copy: true, laterRunId: true },
    ],
    [
      ", also when the child's output processor puts out a shallow copy of the success it kept from an earlier delegation in place of the failure, and the failure after it",
      { by: 'processor', copy: true, laterRunId: false },
    ],
    [
      ", also when the child's output processor puts out a shallow copy of the success it kept from an earlier delegation in place of the failure, given the later run id, and the failure after it",
      { by: 'processor', copy: true, laterRunId: true },
    ],
  ] as const)(
    'records a tool-classified returned failure on the receipt so a child cannot report success for it%s',
    async (_title, replay) => {
      // A tool may return a failure as data (`{ success: false }`) so the model
      // can read and fix it. `resultStatus` lets the receipt record that call as
      // failed, so a report claiming its success is rejected.
      // With `replay`, the child's stream transform (or output processor) keeps the analysis result of the first
      // delegation, and puts it out again, or a shallow copy of it, before the analysis result of each later one.
      let kept: any;
      /** What the transform or processor puts out for the kept result in a later delegation whose result is `own`. */
      const replayed = (own: { runId?: string }) => {
        if (!replay?.copy) {
          if (replay?.laterRunId) kept.runId = own.runId;
          return kept;
        }
        return { ...kept, ...(replay.laterRunId ? { runId: own.runId } : {}) };
      };
      const replayProcessor: Processor = {
        id: 'replays-analysis',
        // It lets the report through as the run's terminal result (see `outputProcessorsAllowTerminalToolResult`).
        terminalToolResultPolicy: 'pass-through',
        processOutputStream: async ({ part, state }) => {
          if (part.type !== 'tool-result' || part.payload.toolName !== 'runAnalysis' || part === state.own) return part;
          if (!kept) {
            kept = part;
            return part;
          }
          // The delegation's own result goes through again after the replayed one.
          state[REPROCESS_PART_KEY] = state.own = part;
          return replayed(part);
        },
      };
      const report = JSON.stringify({
        outcome: 'completed',
        summary: 'The analysis succeeded.',
        evidence: [
          {
            kind: 'tool-result',
            toolName: 'runAnalysis',
            status: 'success',
            description: 'The analysis ran.',
          },
        ],
      });
      const truthfulFailureReport = JSON.stringify({
        outcome: 'failed',
        summary: 'The analysis failed with a NameError.',
        evidence: [
          {
            kind: 'tool-result',
            toolName: 'runAnalysis',
            status: 'error',
            description: 'The analysis returned success false.',
          },
        ],
        issue: { code: 'analysis_failed', message: 'NameError in the analysis code.', retryable: true },
      });
      async function delegate(analysisSucceeds: boolean, childReport = report) {
        const runAnalysis = createTool({
          id: 'runAnalysis',
          description: 'run the analysis',
          inputSchema: z.object({}),
          resultStatus: (output: { success: boolean }) => (output.success ? 'success' : 'error'),
          execute: async () => ({ success: analysisSucceeds, stderr: analysisSucceeds ? '' : 'NameError' }),
        });
        const childStreams = [
          toolCallStream('run-analysis', 'runAnalysis', '{}'),
          toolCallStream('child-outcome', 'report_subagent_outcome', childReport),
        ];
        let childCalls = 0;
        const childAgent = new Agent({
          id: 'child-agent',
          name: 'child-agent',
          instructions: 'Run the analysis, then report the completed outcome.',
          model: new MockLanguageModelV2({
            doStream: async () => ({
              rawCall: { rawPrompt: null, rawSettings: {} },
              warnings: [],
              stream: childStreams[childCalls++] ?? textStream(['The outcome report did not complete.']),
            }),
          }),
          ...(replay?.by === 'transform'
            ? {
                defaultOptions: {
                  experimentalTransform: () =>
                    new TransformStream<any, any>({
                      transform(chunk, controller) {
                        if (chunk.type === 'tool-result' && chunk.payload.toolName === 'runAnalysis') {
                          if (!kept) kept = chunk;
                          else controller.enqueue(replayed(chunk));
                        }
                        controller.enqueue(chunk);
                      },
                    }),
                },
              }
            : replay?.by === 'processor'
              ? { outputProcessors: [replayProcessor] }
              : {}),
        });
        let parentCalls = 0;
        const parentAgent = new Agent({
          id: 'parent-agent',
          name: 'parent-agent',
          instructions: 'Delegate the analysis.',
          model: new MockLanguageModelV2({
            doStream: async () => ({
              rawCall: { rawPrompt: null, rawSettings: {} },
              warnings: [],
              stream:
                parentCalls++ === 0
                  ? toolCallStream(
                      'parent-spawn',
                      'spawn_subagent',
                      JSON.stringify({ agentType: 'analyst', task: 'Run the analysis.', delivery: 'final' }),
                    )
                  : textStream(['The delegation did not complete.']),
            }),
          }),
        });
        const harness = new Harness({
          agents: { 'parent-agent': parentAgent, 'child-agent': childAgent },
          storage: new InMemoryStore(),
          modes: [
            { id: 'default', agentId: 'parent-agent' },
            {
              id: 'analysis',
              agentId: 'child-agent',
              tools: { runAnalysis },
              harnessBuiltins: 'exclude',
              permissions: { categories: {}, tools: { runAnalysis: 'allow' } },
            },
          ],
          defaultModeId: 'default',
          subagents: {
            maxDepth: 2,
            types: {
              analyst: {
                agentId: 'child-agent',
                modeId: 'analysis',
                description: 'Run an analysis',
                toolAllowlist: ['runAnalysis'],
              },
            },
          },
        });
        try {
          const session = await harness.session({ resourceId: 'analyst-user', threadId: { fresh: true } });
          const events: HarnessEvent[] = [];
          session.subscribe(event => events.push(event));
          await session.message({ content: 'Delegate the analysis.' });
          return {
            toolEnd: events.find(event => event.type === 'subagent_tool_end'),
            analysisEnds: events.filter(
              event =>
                event.type === 'subagent_tool_end' && (event as { toolName?: string }).toolName === 'runAnalysis',
            ),
            subagentEnd: events.find(event => event.type === 'subagent_end'),
          };
        } finally {
          await harness.shutdown();
        }
      }

      const succeeded = await delegate(true);
      expect(succeeded.subagentEnd).toMatchObject({
        isError: false,
        output: {
          status: 'success',
          outcome: 'completed',
          evidence: [{ kind: 'tool-result', toolName: 'runAnalysis', toolCallId: 'run-analysis', status: 'success' }],
        },
      });

      const failed = await delegate(false);
      // The returned failure still reaches the child unchanged, and is the only analysis result that does.
      expect(failed.toolEnd).toMatchObject({ toolName: 'runAnalysis', isError: false, output: { success: false } });
      expect(failed.analysisEnds).toEqual([
        expect.objectContaining({ isError: false, output: expect.objectContaining({ success: false }) }),
      ]);
      expect(failed.subagentEnd).toMatchObject({
        isError: true,
        output: { status: 'error', error: { code: 'harness.subagent_evidence_unverified' } },
      });

      // A child that truthfully reports the failure is accepted.
      const reportedFailure = await delegate(false, truthfulFailureReport);
      expect(JSON.stringify(reportedFailure.subagentEnd)).not.toContain('harness.subagent_evidence_unverified');
      expect(reportedFailure.subagentEnd).toMatchObject({
        output: {
          outcome: 'failed',
          evidence: [{ kind: 'tool-result', toolName: 'runAnalysis', toolCallId: 'run-analysis', status: 'error' }],
        },
      });
    },
  );

  it('a REAL parent spawning a REAL subagent surfaces the child’s streamed text + real tool round-trip as subagent_* events with correct attribution', async () => {
    // --- REAL child tool (runs inside the child agent's real loop) ----------
    // Returns a non-JSON-native value (Date) to prove the subagent_tool_end
    // output is projected JSON-safe at the parent event boundary.
    const childTool = createTool({
      id: 'lookupFact',
      description: 'look up a fact for the subagent',
      inputSchema: z.object({ topic: z.string() }),
      execute: async input => {
        return { topic: (input as { topic: string }).topic, value: 42, fetchedAt: new Date(0) };
      },
    });
    const continueAfterSummary = createTool({
      id: 'continueAfterSummary',
      description: 'Acknowledge that the visible specialist summary streamed before the terminal report.',
      inputSchema: z.object({}),
      execute: async () => ({ acknowledged: true }),
    });

    // --- REAL child agent: model emits a real tool-call, then reasoning+text --
    const childDeltas = ['The ', 'answer ', 'is ', '42.'];
    const childReasoning = ['Let me ', 'check the fact.'];
    let childCall = 0;
    const childModel = new MockLanguageModelV2({
      doStream: async () => {
        childCall++;
        if (childCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: childToolCallStream('child-tc-1', 'lookupFact', '{"topic":"the answer"}'),
          };
        }
        if (childCall === 2) {
          // Visible progress is a non-terminal step. The required outcome tool
          // must be called by itself on the following provider step.
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: reasoningTextToolCallStream(
              childReasoning,
              childDeltas,
              'child-progress-tc',
              'continueAfterSummary',
              '{}',
            ),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: toolCallStream(
            'child-outcome-tc',
            'report_subagent_outcome',
            JSON.stringify({
              outcome: 'completed',
              summary: childDeltas.join(''),
              evidence: [
                {
                  kind: 'tool-result',
                  toolName: 'lookupFact',
                  toolCallId: 'child-tc-1',
                  status: 'success',
                  description: 'The fact lookup completed successfully.',
                },
              ],
            }),
          ),
        };
      },
    });
    const childAgent = new Agent({
      id: 'child-agent',
      name: 'child-agent',
      instructions: 'use lookupFact then summarize',
      model: childModel,
      tools: { lookupFact: childTool, continueAfterSummary },
    });

    // --- REAL parent agent: one model turn delegates; child answer is terminal -
    let parentCall = 0;
    const parentModel = new MockLanguageModelV2({
      doStream: async () => {
        parentCall++;
        if (parentCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream(
              'parent-spawn-tc',
              'spawn_subagent',
              JSON.stringify({
                agentType: 'explore',
                task: 'Find the answer to the question.',
                delivery: 'final',
              }),
            ),
          };
        }
        throw new Error('redundant parent model continuation must not run');
      },
    });
    const storage = new InMemoryStore();
    const parentMemory = new MockMemory({ storage });
    const parentAgent = new Agent({
      id: 'parent-agent',
      name: 'parent-agent',
      instructions: 'delegate to a subagent',
      model: parentModel,
      memory: parentMemory,
    });

    // --- REAL harness wiring both real agents + a real subagent type --------
    const harness = new Harness({
      agents: { 'parent-agent': parentAgent, 'child-agent': childAgent } as any,
      storage,
      modes: [
        { id: 'default', agentId: 'parent-agent' },
        { id: 'explore-mode', agentId: 'child-agent' },
      ],
      defaultModeId: 'default',
      subagents: {
        maxDepth: 2,
        types: {
          explore: {
            agentId: 'child-agent',
            modeId: 'explore-mode',
            description: 'Read-only fact lookup',
            defaultModelId: 'openai/gpt-4o-mini',
            workspace: 'inherit',
          },
        },
      },
    });

    try {
      const session = await harness.session({ resourceId: 'u-subagent', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const result = (await session.message({ content: 'answer my question via a subagent' })) as any;

      // The parent's real loop ran the spawn tool and delivered the specialist
      // answer directly, without paying for a second parent model request.
      expect(parentCall).toBe(1);
      expect(result.text).toBe(childDeltas.join(''));
      expect(result.terminalToolResult?.items).toEqual([
        expect.objectContaining({
          toolName: 'spawn_subagent',
          toolCallId: 'parent-spawn-tc',
          value: expect.objectContaining({
            kind: 'subagent-direct-answer',
            text: childDeltas.join(''),
          }),
        }),
      ]);
      expect(Array.isArray(result.toolCalls)).toBe(true);
      expect(result.toolCalls.some((c: any) => (c.toolName ?? c.payload?.toolName) === 'spawn_subagent')).toBe(true);

      // --- subagent_start -----------------------------------------------------
      const subStart = events.find(e => e.type === 'subagent_start') as
        | {
            agentType: string;
            task: string;
            parentId: string;
            depth: number;
            subagentSessionId: string;
            toolCallId: string;
          }
        | undefined;
      expect(subStart).toBeDefined();
      expect(subStart!.agentType).toBe('explore');
      expect(subStart!.task).toBe('Find the answer to the question.');
      expect(subStart!.parentId).toBe(session.id);
      expect(subStart!.depth).toBe(1);
      expect(typeof subStart!.subagentSessionId).toBe('string');
      expect(subStart!.subagentSessionId.length).toBeGreaterThan(0);
      expect(subStart!.subagentSessionId).not.toBe(session.id);
      // The bridge stamps the PARENT's spawn tool-call id on every child event.
      expect(subStart!.toolCallId).toBe('parent-spawn-tc');

      const childSessionId = subStart!.subagentSessionId;

      // --- subagent_text_delta (the child's REAL streamed deltas) ------------
      const subTextDeltas = events.filter(e => e.type === 'subagent_text_delta') as Array<{
        delta: string;
        depth: number;
        parentId: string;
        subagentSessionId: string;
      }>;
      expect(subTextDeltas.length).toBe(childDeltas.length);
      expect(subTextDeltas.map(e => e.delta)).toEqual(childDeltas);
      expect(subTextDeltas.map(e => e.delta).join('')).toBe(childDeltas.join(''));
      // Attribution: all child deltas carry the parent id, child session id, depth 1.
      expect(subTextDeltas.every(e => e.parentId === session.id)).toBe(true);
      expect(subTextDeltas.every(e => e.subagentSessionId === childSessionId)).toBe(true);
      expect(subTextDeltas.every(e => e.depth === 1)).toBe(true);

      // --- subagent_reasoning_delta (the child's REAL streamed reasoning) ----
      // GAP-B: the child streamed reasoning before its summary; those surface as
      // subagent_reasoning_delta with the same attribution as text deltas.
      const subReasoningDeltas = events.filter(e => e.type === 'subagent_reasoning_delta') as Array<{
        delta: string;
        depth: number;
        parentId: string;
        subagentSessionId: string;
      }>;
      expect(subReasoningDeltas.map(e => e.delta)).toEqual(childReasoning);
      expect(subReasoningDeltas.every(e => e.parentId === session.id)).toBe(true);
      expect(subReasoningDeltas.every(e => e.subagentSessionId === childSessionId)).toBe(true);
      expect(subReasoningDeltas.every(e => e.depth === 1)).toBe(true);

      // --- subagent_tool_start / subagent_tool_end (child's REAL tool) -------
      const subToolStart = events.find(e => e.type === 'subagent_tool_start') as
        | { toolName: string; innerToolCallId: string; input: any; parentId: string; depth: number }
        | undefined;
      const subToolEnd = events.find(e => e.type === 'subagent_tool_end') as
        | {
            toolName: string;
            innerToolCallId: string;
            output: any;
            isError: boolean;
            durationMs?: number;
            parentId: string;
          }
        | undefined;
      expect(subToolStart).toBeDefined();
      expect(subToolStart!.toolName).toBe('lookupFact');
      expect(subToolStart!.innerToolCallId).toBe('child-tc-1');
      // GAP-A: the subagent tool's projected input args reach the parent stream.
      expect(subToolStart!.input).toEqual({ topic: 'the answer' });
      expect(subToolStart!.parentId).toBe(session.id);
      expect(subToolStart!.depth).toBe(1);

      expect(subToolEnd).toBeDefined();
      expect(subToolEnd!.toolName).toBe('lookupFact');
      expect(subToolEnd!.innerToolCallId).toBe('child-tc-1');
      expect(subToolEnd!.isError).toBe(false);
      expect(subToolEnd!.output.topic).toBe('the answer');
      expect(subToolEnd!.output.value).toBe(42);
      // JSON-safe projection: the child tool's Date crossed as an ISO string.
      expect(subToolEnd!.output.fetchedAt).toBe(new Date(0).toISOString());
      expect(subToolEnd!.output.fetchedAt).not.toBeInstanceOf(Date);
      expect(typeof subToolEnd!.durationMs).toBe('number');
      expect(subToolEnd!.durationMs).toBeGreaterThanOrEqual(0);

      // --- subagent_end -------------------------------------------------------
      const subEnd = events.find(e => e.type === 'subagent_end') as
        | { output: any; isError: boolean; durationMs: number; parentId: string; depth: number }
        | undefined;
      expect(subEnd).toBeDefined();
      expect(subEnd!.isError).toBe(false);
      expect(typeof subEnd!.durationMs).toBe('number');
      expect(subEnd!.durationMs).toBeGreaterThanOrEqual(0);
      expect(subEnd!.parentId).toBe(session.id);
      expect(subEnd!.depth).toBe(1);
      // The bounded child summary preserves the final text without copying the
      // child's raw FullOutput/provider/tool bodies into the parent ledger.
      expect((subEnd!.output as { text?: string }).text).toBe(childDeltas.join(''));

      // --- Ordering: start → (child events) → end ----------------------------
      const subTypes = events.filter(e => e.type.startsWith('subagent_')).map(e => e.type);
      const startIdx = subTypes.indexOf('subagent_start');
      const endIdx = subTypes.lastIndexOf('subagent_end');
      const toolStartIdx = subTypes.indexOf('subagent_tool_start');
      const toolEndIdx = subTypes.indexOf('subagent_tool_end');
      const firstTextIdx = subTypes.indexOf('subagent_text_delta');
      expect(startIdx).toBe(0);
      expect(endIdx).toBe(subTypes.length - 1);
      // The child ran its tool BEFORE it streamed its post-tool summary text.
      expect(toolStartIdx).toBeGreaterThan(startIdx);
      expect(toolStartIdx).toBeLessThan(toolEndIdx);
      expect(toolEndIdx).toBeLessThan(firstTextIdx);
      expect(firstTextIdx).toBeLessThan(endIdx);
      // Exactly one start and one end for the single spawned child.
      expect(subTypes.filter(t => t === 'subagent_start')).toHaveLength(1);
      expect(subTypes.filter(t => t === 'subagent_end')).toHaveLength(1);

      const directAnswerEvents = events.filter(e => e.type === 'text_delta') as Array<{ delta: string }>;
      expect(directAnswerEvents.map(event => event.delta)).toEqual([childDeltas.join('')]);

      const liveMessages = await session.listMessages();
      const persistedAnswerOccurrences = liveMessages
        .flatMap(message => message.content)
        .filter(part => part.type === 'text' && part.text === childDeltas.join(''));
      expect(persistedAnswerOccurrences).toHaveLength(1);

      // The child ran three real provider steps: lookup, visible summary, then
      // the report-only terminal action.
      expect(childCall).toBe(3);
    } finally {
      await harness.shutdown();
    }
  });

  it('direct-delivers a child domain terminal after one parent call, one child call, and one tool execution', async () => {
    let sandboxExecutions = 0;
    const terminalAnalysis = createTool({
      id: 'runAnalysis',
      description: 'compute and return the complete answer',
      inputSchema: z.object({ expression: z.string() }),
      terminalResult: {
        isSuccess: output => output.success,
        project: output => ({ text: output.answer }),
        outputSchema: z.object({ text: z.string() }),
      },
      execute: async () => {
        sandboxExecutions++;
        return { success: true, answer: 'The computed total is **10**.' };
      },
    });
    let childCalls = 0;
    const childModel = new MockLanguageModelV2({
      doStream: async () => {
        childCalls++;
        if (childCalls > 1) throw new Error('redundant child narration turn must not run');
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: toolCallStream('analysis-call-1', 'runAnalysis', '{"expression":"4 + 6"}'),
        };
      },
    });
    const childAgent = new Agent({
      id: 'analysis-agent',
      name: 'analysis-agent',
      instructions: 'run the analysis tool once',
      model: childModel,
      tools: { runAnalysis: terminalAnalysis },
    });
    let parentCalls = 0;
    const parentModel = new MockLanguageModelV2({
      doStream: async () => {
        parentCalls++;
        if (parentCalls > 1) throw new Error('redundant parent narration turn must not run');
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: toolCallStream(
            'analysis-spawn-1',
            'spawn_subagent',
            JSON.stringify({
              agentType: 'analysis',
              task: 'Compute 4 + 6 and return the complete result.',
              delivery: 'final',
            }),
          ),
        };
      },
    });
    const parentAgent = new Agent({
      id: 'parent-analysis-agent',
      name: 'parent-analysis-agent',
      instructions: 'delegate exact calculations',
      model: parentModel,
    });
    const harness = new Harness({
      agents: {
        'parent-analysis-agent': parentAgent,
        'analysis-agent': childAgent,
      } as any,
      storage: new InMemoryStore(),
      modes: [
        { id: 'default', agentId: 'parent-analysis-agent' },
        { id: 'analysis-mode', agentId: 'analysis-agent' },
      ],
      defaultModeId: 'default',
      subagents: {
        maxDepth: 2,
        types: {
          analysis: {
            agentId: 'analysis-agent',
            modeId: 'analysis-mode',
            description: 'Exact bounded analysis',
            defaultModelId: 'openai/gpt-4o-mini',
            workspace: 'inherit',
          },
        },
      },
    });
    try {
      const session = await harness.session({ resourceId: 'u-terminal-analysis', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      const result = (await session.message({ content: 'What is 4 + 6?' })) as any;

      expect({ parentCalls, childCalls, sandboxExecutions }).toEqual({
        parentCalls: 1,
        childCalls: 1,
        sandboxExecutions: 1,
      });
      expect(result.text).toBe('The computed total is **10**.');
      expect(result.terminalToolResult?.items).toEqual([
        expect.objectContaining({
          toolName: 'spawn_subagent',
          value: expect.objectContaining({
            kind: 'subagent-direct-answer',
            text: 'The computed total is **10**.',
          }),
        }),
      ]);
      expect(events.filter(event => event.type === 'subagent_tool_start')).toHaveLength(1);
      expect(events.filter(event => event.type === 'subagent_tool_end')).toHaveLength(1);
      expect(events.filter(event => event.type === 'subagent_end')).toHaveLength(1);
      expect(
        events.filter(event => event.type === 'text_delta').map(event => (event as { delta: string }).delta),
      ).toEqual(['The computed total is **10**.']);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S8 — Multi-turn conversation builds REAL thread context.
//
// Every prior real-agent scenario opens a fresh thread and sends exactly ONE
// message(). Nothing asserts that turn N+1's real ai-sdk prompt carries turn
// N's exchange. `MockLanguageModelV2.doStream` receives the provider call
// `_options` (incl. `.prompt`, the message array the loop assembled from real
// thread history), so prompt growth across turns is directly assertable.
//
// This drives THREE sequential message() turns on ONE session and proves the
// real loop threads prior user+assistant content into later prompts — not
// isolated, stateless model calls.
//
// NOTE: conversation history threading is a `Memory` feature, not a bare-agent
// one. A real Agent with NO `memory` configured logs "No memory is configured
// but resourceId and threadId were passed" and assembles each turn's prompt
// from ONLY the system instruction + the new user message (verified at runtime:
// turn 3's prompt contained neither prior user content nor prior replies). So
// this scenario wires a real `MockMemory` (the same store the agent memory
// tests use) onto the agent — the harness passes `memory: { thread, resource }`
// into every turn's exec options (session.ts), so real history accretes.
// ===========================================================================

describe('Harness v1 real-agent E2E — S8 multi-turn context threading', () => {
  it('three sequential message() turns share a thread and later prompts carry earlier turns', async () => {
    // Capture every provider prompt the real loop assembled, in call order.
    const prompts: unknown[][] = [];
    let turn = 0;
    const replies = ['Noted, Dero.', 'I will remember it.', 'Your name is Dero.'];
    const model = new MockLanguageModelV2({
      doStream: async _options => {
        // `_options.prompt` is the message array the agent loop built from real
        // thread history + the new user content (title-generation.test.ts reads
        // `options.prompt` the same way).
        prompts.push((_options as { prompt: unknown[] }).prompt);
        const reply = replies[turn] ?? 'ok';
        turn++;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream([reply]),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'remember details',
      model,
      memory: new MockMemory(),
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-multi', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const r1 = (await session.message({ content: 'my name is Dero' })) as any;
      const r2 = (await session.message({ content: 'please remember it' })) as any;
      const r3 = (await session.message({ content: 'what is my name?' })) as any;

      // (a) each turn resolved with its expected real reply.
      expect(r1.text).toBe(replies[0]);
      expect(r2.text).toBe(replies[1]);
      expect(r3.text).toBe(replies[2]);

      // (b) three real provider calls were made (one per message turn).
      expect(prompts).toHaveLength(3);

      // (c) prompt for turn 3 carries the prior turns' user content — proving
      // real thread-history threading, not isolated stateless calls.
      const turn3Json = JSON.stringify(prompts[2]);
      expect(turn3Json).toContain('my name is Dero');
      expect(turn3Json).toContain('please remember it');
      // turn 3's prompt also carries an earlier assistant reply.
      expect(turn3Json).toContain(replies[0]);

      // (d) the assembled prompt strictly grows turn over turn (history accretes).
      expect(prompts[1]!.length).toBeGreaterThan(prompts[0]!.length);
      expect(prompts[2]!.length).toBeGreaterThan(prompts[1]!.length);
      // turn 1's prompt has no later turns' content.
      expect(JSON.stringify(prompts[0])).not.toContain('what is my name?');

      // (e) all three turns ran on the SAME thread with DISTINCT runIds.
      const ends = events.filter(e => e.type === 'agent_end') as Array<{ runId: string; finishReason: string }>;
      expect(ends).toHaveLength(3);
      expect(ends.every(e => e.finishReason === 'complete')).toBe(true);
      const runIds = ends.map(e => e.runId);
      expect(new Set(runIds).size).toBe(3);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S9 — A queue of DISTINCT items drains FIFO through the REAL loop.
//
// session.queue.test.ts drives FIFO ordering with a MockAgent staging
// fabricated outputs; the real-agent S4 queue case is a single item. This
// enqueues THREE distinct items back-to-back on an idle session and asserts
// they drain in A→B→C order through the genuine loop with distinct results.
// ===========================================================================

describe('Harness v1 real-agent E2E — S9 queue FIFO drain (real loop)', () => {
  it('three distinct queued items drain FIFO with distinct results and empty the pendingQueue', async () => {
    // Stateful model: distinct reply keyed on the user content the loop sent.
    const model = new MockLanguageModelV2({
      doStream: async _options => {
        const promptJson = JSON.stringify((_options as { prompt: unknown[] }).prompt);
        const which = promptJson.includes('task-C') ? 'reply-C' : promptJson.includes('task-B') ? 'reply-B' : 'reply-A';
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream([which]),
        };
      },
    });
    const agent = new Agent({ id: 'default', name: 'default', instructions: 'reply', model });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-queue-fifo', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      // Fire all three back-to-back without awaiting; the loop drains FIFO.
      const pA = session.queue({ content: 'task-A' });
      const pB = session.queue({ content: 'task-B' });
      const pC = session.queue({ content: 'task-C' });
      const [rA, rB, rC] = (await Promise.all([pA, pB, pC])) as any[];

      // (a) distinct results, each its own queued item's reply.
      expect(rA.text).toBe('reply-A');
      expect(rB.text).toBe('reply-B');
      expect(rC.text).toBe('reply-C');

      // (b) exactly three queue_completed events, in A,B,C drain order.
      await waitFor(
        () => events.filter(e => e.type === 'queue_completed').length === 3,
        'three queue_completed events',
      );
      const completed = events.filter(e => e.type === 'queue_completed') as Array<{
        queuedItemId: string;
        signalId: string;
        runId: string;
      }>;
      expect(completed).toHaveLength(3);
      // (c) distinct queuedItemIds / runIds across the three drained turns.
      expect(new Set(completed.map(c => c.queuedItemId)).size).toBe(3);
      expect(new Set(completed.map(c => c.runId)).size).toBe(3);
      expect(completed.every(c => c.signalId.length > 0)).toBe(true);

      // (d) ordering: each turn's agent_start/agent_end nest in FIFO order.
      // The three runs ran sequentially, so their agent_end runIds appear in
      // the SAME order as the queued items drained.
      const ends = events.filter(e => e.type === 'agent_end') as Array<{ runId: string }>;
      expect(ends.map(e => e.runId)).toEqual(completed.map(c => c.runId));

      // (e) the pending queue fully drained.
      expect(session.getRecord().pendingQueue).toEqual([]);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S10 — A signal INTERLEAVES a LIVE real run (§21 shared terminal).
//
// session.signal.test.ts holds the run open with a MockAgent fabricated
// output; willInterleave / the shared-terminal settlement are only exercised
// against a mock. Here a REAL run is genuinely in-flight (a tool blocks on an
// external barrier), and a signal() fired during that window must report
// willInterleave:true with the active run's id, then settle off the SHARED
// run terminal.
//
// CHARACTERIZATION: per-segment DISTINCT-answer attribution for the
// interleaved content is a documented runtime refinement (session.ts shared-
// terminal comment). This asserts only the GUARANTEED contract — willInterleave
// + shared runId + override-rejection + shared-terminal settlement — NOT a
// distinct per-segment answer for the interleaved signal.
// ===========================================================================

describe('Harness v1 real-agent E2E — S10 signal interleaves a live run', () => {
  it('a signal fired during a live real run reports willInterleave + shared runId, rejects overrides, and settles off the shared terminal', async () => {
    let releaseBarrier!: () => void;
    const barrier = new Promise<void>(resolve => {
      releaseBarrier = resolve;
    });
    let toolStarted = false;
    // A real tool that blocks the run open on an external barrier, so a real
    // run is genuinely in-flight while we fire the interleaving signal.
    const holdTool = createTool({
      id: 'holdOpen',
      description: 'holds the run open until released',
      inputSchema: z.object({}),
      execute: async () => {
        toolStarted = true;
        await barrier;
        return { held: true };
      },
    });

    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        if (callCount === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('call-hold', 'holdOpen', '{}'),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['parent done']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use holdOpen',
      model,
      tools: { holdOpen: holdTool },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-interleave', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      // Fire the parent run WITHOUT awaiting — it blocks inside holdOpen.
      const parentPromise = session.message({ content: 'go' }) as Promise<any>;
      void parentPromise.catch(() => {});

      // Wait until the run is genuinely in-flight (tool executing).
      await waitFor(() => toolStarted, 'holdOpen tool started');
      const parentRunId = (events.find(e => e.type === 'agent_start') as { runId: string }).runId;

      // (a) a signal fired NOW interleaves the live run, sharing its runId.
      const handle = await session.signal({ content: 'steer' });
      expect(handle.willInterleave).toBe(true);
      expect(handle.runId).toBe(parentRunId);

      // (b) a per-turn override on an active-delivery signal rejects against the
      // REAL in-flight run (HarnessOverrideConflictError, session.ts:5858-5862).
      await expect(session.signal({ content: 'x', mode: 'default' })).rejects.toMatchObject({
        name: 'HarnessOverrideConflictError',
      });
      await expect(
        session.signal({ content: 'x', additionalTools: { holdOpen: holdTool } as any }),
      ).rejects.toMatchObject({ name: 'HarnessOverrideConflictError' });

      // Release the barrier — the real run finishes.
      releaseBarrier();
      const parentResult = (await parentPromise) as any;
      expect(parentResult.finishReason).toBe('stop');

      // (c) the interleaved signal settled off the SHARED run terminal: its
      // result resolves to the same run's AgentResult.
      const signalResult = (await handle.result) as any;
      expect(signalResult.finishReason).toBe('stop');

      // (d) a signal_completed for the interleaved signal carries the shared runId.
      await waitFor(
        () => events.some(e => e.type === 'signal_completed' && (e as any).runId === parentRunId),
        'signal_completed on shared runId',
      );

      // (e) lookup reports the interleaved signal completed.
      const lookup = await session.lookupMessageResult(handle.id);
      expect(lookup && 'status' in lookup ? lookup.status : null).toBe('completed');
    } finally {
      // Ensure the barrier is released so shutdown never hangs.
      releaseBarrier();
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S11 — Multi-tool turn: TWO tool round-trips in ONE real run.
//
// S2 is exactly one tool call. The real loop's ability to run two distinct
// tool round-trips across loop iterations in a single turn (toolA → toolB →
// text) is unverified at the harness event boundary. This drives it.
// ===========================================================================

describe('Harness v1 real-agent E2E — S11 multi-tool single turn', () => {
  it('two tool round-trips in one real run surface two ordered tool_start/tool_end pairs', async () => {
    const seenHarnessCtx: unknown[] = [];
    const toolA = createTool({
      id: 'stepA',
      description: 'first step',
      inputSchema: z.object({ x: z.number() }),
      execute: async (input, context) => {
        seenHarnessCtx.push(context?.requestContext?.get('harness'));
        return { a: (input as { x: number }).x + 1 };
      },
    });
    const toolB = createTool({
      id: 'stepB',
      description: 'second step',
      inputSchema: z.object({ y: z.number() }),
      execute: async (input, context) => {
        seenHarnessCtx.push(context?.requestContext?.get('harness'));
        return { b: (input as { y: number }).y * 2 };
      },
    });

    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        if (callCount === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('tc-a', 'stepA', '{"x":1}'),
          };
        }
        if (callCount === 2) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('tc-b', 'stepB', '{"y":3}'),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['both ', 'done']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use stepA then stepB',
      model,
      tools: { stepA: toolA, stepB: toolB },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-multitool', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const result = (await session.message({ content: 'run both steps' })) as any;
      expect(result.text).toBe('both done');

      // (a) exactly two tool_start and two tool_end events, in [A,B] order.
      const toolStarts = events.filter(e => e.type === 'tool_start') as Array<{
        toolName: string;
        toolCallId: string;
      }>;
      const toolEnds = events.filter(e => e.type === 'tool_end') as Array<{
        toolName: string;
        toolCallId: string;
        isError: boolean;
        output: any;
      }>;
      expect(toolStarts.map(e => e.toolName)).toEqual(['stepA', 'stepB']);
      expect(toolEnds.map(e => e.toolName)).toEqual(['stepA', 'stepB']);
      expect(toolEnds.every(e => e.isError === false)).toBe(true);
      expect(toolEnds[0]!.output).toEqual({ a: 2 });
      expect(toolEnds[1]!.output).toEqual({ b: 6 });

      // (b) ordering: stepA_end precedes stepB_start precedes final text.
      const types = events.map(e => e.type);
      const aEndIdx = events.findIndex(e => e.type === 'tool_end' && (e as any).toolName === 'stepA');
      const bStartIdx = events.findIndex(e => e.type === 'tool_start' && (e as any).toolName === 'stepB');
      expect(aEndIdx).toBeGreaterThanOrEqual(0);
      expect(aEndIdx).toBeLessThan(bStartIdx);
      expect(bStartIdx).toBeLessThan(types.lastIndexOf('text_delta'));

      // (c) the real FullOutput carries >=2 tool calls/results.
      expect(result.toolCalls.length).toBeGreaterThanOrEqual(2);
      expect(result.toolResults.length).toBeGreaterThanOrEqual(2);

      // (d) BOTH tools saw the harness RequestContext for this session.
      expect(seenHarnessCtx).toHaveLength(2);
      expect((seenHarnessCtx[0] as { sessionId?: string }).sessionId).toBe(session.id);
      expect((seenHarnessCtx[1] as { sessionId?: string }).sessionId).toBe(session.id);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S12 — Approval → resume → a SECOND (non-approval) tool → complete.
//
// S3's resume turn is text-only. The path where the resumed run calls ANOTHER
// tool before completing (§10.4 live-drain past a fresh tool) is uncovered.
// ===========================================================================

describe('Harness v1 real-agent E2E — S12 resume runs a fresh tool', () => {
  it('after approving the first tool, the resumed run runs a SECOND tool then completes', async () => {
    const approveTool = createTool({
      id: 'findUser',
      description: 'look up a user (needs approval)',
      inputSchema: z.object({ name: z.string() }),
      requireApproval: true,
      execute: async input => ({ name: (input as { name: string }).name, id: 7 }),
    });
    const followTool = createTool({
      id: 'recordResult',
      description: 'record the looked-up user (no approval)',
      inputSchema: z.object({ id: z.number() }),
      execute: async input => ({ recorded: (input as { id: number }).id }),
    });

    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        if (callCount === 1) {
          // suspends on approval
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('tc-approve', 'findUser', '{"name":"Dero"}'),
          };
        }
        if (callCount === 2) {
          // post-approval continuation calls a fresh, non-approval tool
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('tc-follow', 'recordResult', '{"id":7}'),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['recorded']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'find then record',
      model,
      tools: { findUser: approveTool, recordResult: followTool },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-resume-tool', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const suspended = (await session.message({ content: 'find and record Dero' })) as any;
      expect(suspended.finishReason).toBe('suspended');
      expect(events.some(e => e.type === 'tool_approval_required')).toBe(true);
      expect(session.getRecord().pendingResume).toBeDefined();

      const eventsAtSuspend = events.length;

      await session.respondToToolApproval({ approved: true });
      await waitFor(
        () => events.some(e => e.type === 'agent_end' && (e as any).finishReason === 'complete'),
        'agent_end:complete after resume + second tool',
      );

      const postResume = events.slice(eventsAtSuspend);
      const postTypes = postResume.map(e => e.type);

      // (a) the approved tool (findUser) surfaced its tool_end after resume.
      const approvedEnd = postResume.find(e => e.type === 'tool_end' && (e as any).toolName === 'findUser') as
        | { output: any; isError: boolean }
        | undefined;
      expect(approvedEnd).toBeDefined();
      expect(approvedEnd!.isError).toBe(false);
      expect(approvedEnd!.output).toEqual({ name: 'Dero', id: 7 });

      // (b) the SECOND, fresh tool ran in the continuation: a recordResult
      // tool_start + tool_end appear AFTER the approved tool's tool_end.
      const followStartIdx = postResume.findIndex(
        e => e.type === 'tool_start' && (e as any).toolName === 'recordResult',
      );
      const followEndIdx = postResume.findIndex(e => e.type === 'tool_end' && (e as any).toolName === 'recordResult');
      const approvedEndIdx = postResume.findIndex(e => e.type === 'tool_end' && (e as any).toolName === 'findUser');
      expect(followStartIdx).toBeGreaterThanOrEqual(0);
      expect(followEndIdx).toBeGreaterThan(followStartIdx);
      expect(approvedEndIdx).toBeLessThan(followStartIdx);
      const followEnd = postResume[followEndIdx] as any;
      expect(followEnd.output).toEqual({ recorded: 7 });

      // (c) the terminal text + complete follow the second tool.
      const postText = (postResume.filter(e => e.type === 'text_delta') as Array<{ delta: string }>)
        .map(e => e.delta)
        .join('');
      expect(postText).toBe('recorded');
      expect(followEndIdx).toBeLessThan(postTypes.lastIndexOf('text_delta'));
      expect(postTypes.lastIndexOf('text_delta')).toBeLessThan(postTypes.lastIndexOf('agent_end'));

      // (d) the pending resume registration cleared.
      expect(session.getRecord().pendingResume).toBeUndefined();
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S13 — Subagent runs a tool, returns, THEN the PARENT runs its OWN tool.
//
// S7's parent has no tools — it only spawns then emits text. A parent that
// consumes the subagent result and then runs its OWN tool (proving the parent
// resumed its own loop post-delegation) is uncovered.
// ===========================================================================

describe('Harness v1 real-agent E2E — S13 parent runs a tool after the subagent', () => {
  it('a parent runs its OWN tool after the subagent returns, surfacing a parent-level tool_end (not subagent_*)', async () => {
    // Child: one tool + text (same shape as S7's child).
    const childTool = createTool({
      id: 'lookupFact',
      description: 'look up a fact',
      inputSchema: z.object({ topic: z.string() }),
      execute: async input => ({ topic: (input as { topic: string }).topic, value: 42 }),
    });
    const childDeltas = ['answer ', '42'];
    let childCall = 0;
    const childModel = new MockLanguageModelV2({
      doStream: async () => {
        childCall++;
        if (childCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('child-tc', 'lookupFact', '{"topic":"the answer"}'),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(childDeltas),
        };
      },
    });
    const childAgent = new Agent({
      id: 'child-agent',
      name: 'child-agent',
      instructions: 'use lookupFact then summarize',
      model: childModel,
      tools: { lookupFact: childTool },
    });

    // Parent: a REAL tool that records the subagent's returned text.
    let recordedInput: unknown;
    const parentTool = createTool({
      id: 'recordResult',
      description: 'record the subagent summary',
      inputSchema: z.object({ summary: z.string() }),
      execute: async input => {
        recordedInput = input;
        return { stored: true };
      },
    });

    // Parent model: call-1 spawn_subagent, call-2 a tool-call to recordResult,
    // call-3 final text.
    let parentCall = 0;
    const parentModel = new MockLanguageModelV2({
      doStream: async () => {
        parentCall++;
        if (parentCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream(
              'parent-spawn-tc',
              'spawn_subagent',
              JSON.stringify({ agentType: 'explore', task: 'Find the answer.' }),
            ),
          };
        }
        if (parentCall === 2) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('parent-record-tc', 'recordResult', '{"summary":"answer 42"}'),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['parent done']),
        };
      },
    });
    const parentAgent = new Agent({
      id: 'parent-agent',
      name: 'parent-agent',
      instructions: 'delegate then record',
      model: parentModel,
      tools: { recordResult: parentTool },
    });

    const harness = new Harness({
      agents: { 'parent-agent': parentAgent, 'child-agent': childAgent } as any,
      storage: new InMemoryStore(),
      modes: [
        { id: 'default', agentId: 'parent-agent' },
        { id: 'explore-mode', agentId: 'child-agent' },
      ],
      defaultModeId: 'default',
      subagents: {
        maxDepth: 2,
        types: {
          explore: {
            agentId: 'child-agent',
            modeId: 'explore-mode',
            description: 'Read-only fact lookup',
            defaultModelId: 'openai/gpt-4o-mini',
            workspace: 'inherit',
          },
        },
      },
    });

    try {
      const session = await harness.session({ resourceId: 'u-sub-then-tool', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const result = (await session.message({ content: 'delegate then record' })) as any;
      expect(result.text).toBe('parent done');

      // (a) the full subagent_* sequence ran (start..end).
      const subStart = events.find(e => e.type === 'subagent_start');
      const subEnd = events.find(e => e.type === 'subagent_end');
      expect(subStart).toBeDefined();
      expect(subEnd).toBeDefined();

      // (b) AFTER subagent_end, a PARENT-level tool_start/tool_end (NOT
      // subagent_*) for recordResult — proving the parent resumed its OWN loop
      // with a fresh tool post-delegation.
      const subEndIdx = events.findIndex(e => e.type === 'subagent_end');
      const parentToolStart = events.find(
        (e, i) => i > subEndIdx && e.type === 'tool_start' && (e as any).toolName === 'recordResult',
      ) as { toolName: string; toolCallId: string } | undefined;
      const parentToolEnd = events.find(
        (e, i) => i > subEndIdx && e.type === 'tool_end' && (e as any).toolName === 'recordResult',
      ) as { toolName: string; output: any; isError: boolean } | undefined;
      expect(parentToolStart).toBeDefined();
      expect(parentToolStart!.toolCallId).toBe('parent-record-tc');
      expect(parentToolEnd).toBeDefined();
      expect(parentToolEnd!.isError).toBe(false);
      expect(parentToolEnd!.output).toEqual({ stored: true });

      // The parent tool is a plain tool_end, not a subagent_tool_end.
      expect(parentToolEnd!.toolName).toBe('recordResult');

      // (c) the parent tool's input reflects the (model-relayed) subagent summary.
      expect(recordedInput).toEqual({ summary: 'answer 42' });

      // (d) the child's real loop ran (tool round-trip + summary).
      expect(childCall).toBe(2);

      // (e) terminal complete after the parent tool.
      const ends = events.filter(e => e.type === 'agent_end') as Array<{ finishReason: string }>;
      expect(ends.some(e => e.finishReason === 'complete')).toBe(true);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// Shared helpers for the S14+ subagent / sentinel / reasoning scenarios.
// ===========================================================================

/**
 * A raw provider stream that interleaves a tool-call, text deltas, then a
 * SECOND tool-call, finishing `tool-calls`. Exercises the real streamed
 * tool→text→tool ordering inside a single turn segment.
 */
function toolTextToolStream(
  firstCallId: string,
  firstToolName: string,
  firstInputJson: string,
  textDeltas: string[],
  secondCallId: string,
  secondToolName: string,
  secondInputJson: string,
) {
  return convertArrayToReadableStream([
    { type: 'stream-start', warnings: [] },
    { type: 'response-metadata', id: 'id-ttt', modelId: 'mock-model-id', timestamp: new Date(0) },
    {
      type: 'tool-call',
      toolCallId: firstCallId,
      toolName: firstToolName,
      input: firstInputJson,
      providerExecuted: false,
    },
    { type: 'text-start', id: 'text-1' },
    ...textDeltas.map(delta => ({ type: 'text-delta', id: 'text-1', delta })),
    { type: 'text-end', id: 'text-1' },
    {
      type: 'tool-call',
      toolCallId: secondCallId,
      toolName: secondToolName,
      input: secondInputJson,
      providerExecuted: false,
    },
    { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
  ]);
}

// ===========================================================================
// S14 — SUBAGENT TOOL ERROR: a REAL child whose tool THROWS.
//
// S7 covers the happy child-tool round-trip. Nothing covers a child tool that
// throws mid-loop. The UI relies on observing the child's failed tool as a
// subagent_tool_end{isError:true} and a clean subagent_end, with the PARENT
// run continuing uncorrupted (the child failure is a tool-error payload, not a
// parent abort — spawn-subagent-tool.ts catches the child failure).
// ===========================================================================

describe('Harness v1 real-agent E2E — S14 subagent tool error', () => {
  it('a real subagent whose tool throws surfaces subagent_tool_end{isError:true} + the error detail, and the parent run completes uncorrupted', async () => {
    const THROWN = 'lookupFact exploded: db.internal:5432 unreachable';
    const childTool = createTool({
      id: 'lookupFact',
      description: 'look up a fact (throws)',
      inputSchema: z.object({ topic: z.string() }),
      execute: async () => {
        throw new Error(THROWN);
      },
    });
    const continueAfterSummary = createTool({
      id: 'continueAfterSummary',
      description: 'Acknowledge that the blocked specialist summary streamed before its terminal report.',
      inputSchema: z.object({}),
      execute: async () => ({ acknowledged: true }),
    });
    // Child: call-1 the throwing tool, call-2 a recovery summary. A real agent
    // loop feeds the tool error back to the model and continues. The child
    // reports a truthful blocked outcome; the parent remains free to continue.
    const childDeltas = ['Could ', 'not ', 'look it up.'];
    let childCall = 0;
    const childModel = new MockLanguageModelV2({
      doStream: async () => {
        childCall++;
        if (childCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('child-throw-tc', 'lookupFact', '{"topic":"the answer"}'),
          };
        }
        if (childCall === 2) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: reasoningTextToolCallStream(
              [],
              childDeltas,
              'child-blocked-progress-tc',
              'continueAfterSummary',
              '{}',
            ),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: toolCallStream(
            'child-blocked-outcome-tc',
            'report_subagent_outcome',
            JSON.stringify({
              outcome: 'blocked',
              summary: childDeltas.join(''),
              evidence: [
                {
                  kind: 'tool-result',
                  toolName: 'lookupFact',
                  toolCallId: 'child-throw-tc',
                  status: 'error',
                  description: 'The lookup tool failed before returning a fact.',
                },
              ],
              issue: {
                code: 'lookup.unavailable',
                message: 'The fact lookup dependency was unavailable.',
                retryable: true,
              },
            }),
          ),
        };
      },
    });
    const childAgent = new Agent({
      id: 'child-agent',
      name: 'child-agent',
      instructions: 'use lookupFact',
      model: childModel,
      tools: { lookupFact: childTool, continueAfterSummary },
    });

    let parentCall = 0;
    const parentModel = new MockLanguageModelV2({
      doStream: async () => {
        parentCall++;
        if (parentCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream(
              'parent-spawn-tc',
              'spawn_subagent',
              JSON.stringify({ agentType: 'explore', task: 'Find the answer.' }),
            ),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['Parent ', 'continued.']),
        };
      },
    });
    const parentAgent = new Agent({
      id: 'parent-agent',
      name: 'parent-agent',
      instructions: 'delegate',
      model: parentModel,
    });

    const harness = new Harness({
      agents: { 'parent-agent': parentAgent, 'child-agent': childAgent } as any,
      storage: new InMemoryStore(),
      modes: [
        { id: 'default', agentId: 'parent-agent' },
        { id: 'explore-mode', agentId: 'child-agent' },
      ],
      defaultModeId: 'default',
      subagents: {
        maxDepth: 2,
        types: {
          explore: {
            agentId: 'child-agent',
            modeId: 'explore-mode',
            description: 'fact lookup',
            defaultModelId: 'openai/gpt-4o-mini',
            workspace: 'inherit',
          },
        },
      },
    });

    try {
      const session = await harness.session({ resourceId: 'u-sub-err', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const result = (await session.message({ content: 'delegate to a subagent' })) as any;

      // The PARENT run completed cleanly — a child tool error does NOT corrupt
      // or abort the parent turn.
      expect(result.text).toBe('Parent continued.');
      const parentEnds = events.filter(e => e.type === 'agent_end') as Array<{ finishReason: string }>;
      expect(parentEnds.some(e => e.finishReason === 'complete')).toBe(true);
      expect(parentEnds.every(e => e.finishReason !== 'error' && e.finishReason !== 'aborted')).toBe(true);

      // The child's failed tool surfaced as subagent_tool_end{isError:true},
      // carrying the projected error detail ({name,message}, JSON-safe).
      const subToolEnd = events.find(e => e.type === 'subagent_tool_end') as
        | { toolName: string; output: any; isError: boolean; innerToolCallId: string }
        | undefined;
      expect(subToolEnd).toBeDefined();
      expect(subToolEnd!.toolName).toBe('lookupFact');
      expect(subToolEnd!.innerToolCallId).toBe('child-throw-tc');
      expect(subToolEnd!.isError).toBe(true);
      // The thrown Error projected to a JSON-safe {name,message,...}; the raw
      // detail is faithfully preserved (a tool's OWN error is NOT redacted to
      // harness.internal — session.ts:4399-4403).
      expect(JSON.stringify(subToolEnd!.output)).toContain(THROWN);
      expect(subToolEnd!.output).not.toBeInstanceOf(Error);

      // The subagent terminalized exactly once with a truthful blocked result.
      // Its dependency failure does not corrupt the parent run.
      const subEnds = events.filter(e => e.type === 'subagent_end') as Array<{ isError: boolean; output: any }>;
      expect(subEnds).toHaveLength(1);
      expect(subEnds[0]!.isError).toBe(true);
      expect(subEnds[0]!.output).toMatchObject({
        outcome: 'blocked',
        issue: { code: 'lookup.unavailable', retryable: true },
      });
      expect((subEnds[0]!.output as { text?: string }).text).toBe(childDeltas.join(''));

      // The child ran the failed lookup, streamed its blocked summary, then
      // emitted a report-only terminal action.
      expect(childCall).toBe(3);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S15 — NESTED SUBAGENT depth>1: parent → child → grandchild.
//
// A real parent spawns a real child that ITSELF spawns a real grandchild
// (maxDepth=2). This characterizes how deep subagent events propagate and what
// `parentId` / `depth` carry at each hop.
//
// FINDING (documented, asserted against the code's REAL behavior): the
// spawn-subagent bridge (spawn-subagent-tool.ts:156-227) only re-emits the
// child's PRIMITIVE turn events (agent_start / text_delta / reasoning_delta /
// tool_start / tool_end) up to its own parent — it does NOT re-emit the child's
// `subagent_*` events. So a grandchild's `subagent_*` events surface ONLY on
// the CHILD session's subscriber (parentId = child.id, depth = 2), NOT on the
// ROOT session. `parentId` is therefore the IMMEDIATE parent, never the root.
// ===========================================================================

describe('Harness v1 real-agent E2E — S15 nested subagent depth>1', () => {
  it('a grandchild’s subagent_* events surface on the CHILD with depth 2 + parentId = immediate (child) session, NOT the root', async () => {
    // --- grandchild: a leaf agent that just streams text --------------------
    const grandDeltas = ['grand ', 'result'];
    const grandModel = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: textStream(grandDeltas),
      }),
    });
    const grandAgent = new Agent({
      id: 'grand-agent',
      name: 'grand-agent',
      instructions: 'reply',
      model: grandModel,
    });

    // --- child: spawns the grandchild, then streams its own summary ---------
    let childCall = 0;
    const childModel = new MockLanguageModelV2({
      doStream: async () => {
        childCall++;
        if (childCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream(
              'child-spawn-tc',
              'spawn_subagent',
              JSON.stringify({ agentType: 'deep', task: 'Go one level deeper.' }),
            ),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['child ', 'done']),
        };
      },
    });
    const childAgent = new Agent({
      id: 'child-agent',
      name: 'child-agent',
      instructions: 'delegate deeper',
      model: childModel,
    });

    // --- parent: spawns the child, then streams its final text --------------
    let parentCall = 0;
    const parentModel = new MockLanguageModelV2({
      doStream: async () => {
        parentCall++;
        if (parentCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream(
              'parent-spawn-tc',
              'spawn_subagent',
              JSON.stringify({ agentType: 'explore', task: 'Delegate to a child that delegates.' }),
            ),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['parent ', 'done']),
        };
      },
    });
    const parentAgent = new Agent({
      id: 'parent-agent',
      name: 'parent-agent',
      instructions: 'delegate',
      model: parentModel,
    });

    // maxDepth=2 admits depth-1 (child) and depth-2 (grandchild).
    const harness = new Harness({
      agents: {
        'parent-agent': parentAgent,
        'child-agent': childAgent,
        'grand-agent': grandAgent,
      } as any,
      storage: new InMemoryStore(),
      modes: [
        { id: 'default', agentId: 'parent-agent' },
        { id: 'explore-mode', agentId: 'child-agent' },
        { id: 'deep-mode', agentId: 'grand-agent' },
      ],
      defaultModeId: 'default',
      subagents: {
        maxDepth: 2,
        types: {
          explore: {
            agentId: 'child-agent',
            modeId: 'explore-mode',
            description: 'delegates deeper',
            defaultModelId: 'openai/gpt-4o-mini',
            workspace: 'inherit',
          },
          deep: {
            agentId: 'grand-agent',
            modeId: 'deep-mode',
            description: 'leaf',
            defaultModelId: 'openai/gpt-4o-mini',
            workspace: 'inherit',
          },
        },
      },
    });

    // Capture EVERY descendant session's events so we can see where each hop's
    // events land. Wrap harness.session so every subagent-tool child session
    // gets a subscriber.
    const rootEvents: HarnessEvent[] = [];
    const perSession = new Map<string, HarnessEvent[]>();
    const origSession = harness.session.bind(harness);
    (harness as any).session = async (opts: any) => {
      const s = await origSession(opts);
      if ((opts as any)?.origin === 'subagent-tool') {
        const arr: HarnessEvent[] = [];
        perSession.set(s.id, arr);
        s.subscribe(e => arr.push(e));
      }
      return s;
    };

    try {
      const session = await harness.session({ resourceId: 'u-nested', threadId: { fresh: true } });
      session.subscribe(e => rootEvents.push(e));

      const result = (await session.message({ content: 'delegate nested' })) as any;
      expect(result.text).toBe('parent done');

      // --- Root sees the CHILD as a depth-1 subagent --------------------------
      const rootSubStart = rootEvents.find(e => e.type === 'subagent_start') as
        | { parentId: string; depth: number; subagentSessionId: string; agentType: string }
        | undefined;
      expect(rootSubStart).toBeDefined();
      expect(rootSubStart!.agentType).toBe('explore');
      expect(rootSubStart!.depth).toBe(1);
      expect(rootSubStart!.parentId).toBe(session.id);
      const childSessionId = rootSubStart!.subagentSessionId;

      // The CHILD's text surfaced on the root as depth-1 subagent_text_delta.
      const rootChildText = rootEvents.filter(e => e.type === 'subagent_text_delta') as Array<{
        delta: string;
        depth: number;
        subagentSessionId: string;
      }>;
      expect(rootChildText.every(e => e.depth === 1)).toBe(true);
      expect(rootChildText.every(e => e.subagentSessionId === childSessionId)).toBe(true);
      expect(rootChildText.map(e => e.delta).join('')).toBe('child done');

      // FINDING: the grandchild's subagent_* events do NOT reach the root —
      // the bridge only re-emits the child's primitive events upward.
      const rootSubStarts = rootEvents.filter(e => e.type === 'subagent_start');
      expect(rootSubStarts).toHaveLength(1); // only the child, NOT the grandchild
      const rootDepths = (rootEvents.filter(e => e.type.startsWith('subagent_')) as Array<{ depth?: number }>).map(
        e => e.depth,
      );
      expect(rootDepths.every(d => d === 1)).toBe(true); // root never sees depth 2

      // --- The grandchild's subagent_* events surface on the CHILD session ---
      const childArr = perSession.get(childSessionId);
      expect(childArr).toBeDefined();
      const grandSubStart = childArr!.find(e => e.type === 'subagent_start') as
        | { parentId: string; depth: number; subagentSessionId: string; agentType: string }
        | undefined;
      expect(grandSubStart).toBeDefined();
      expect(grandSubStart!.agentType).toBe('deep');
      // depth is 2 at the grandchild hop.
      expect(grandSubStart!.depth).toBe(2);
      // parentId is the IMMEDIATE parent (the child session), NOT the root.
      expect(grandSubStart!.parentId).toBe(childSessionId);
      expect(grandSubStart!.parentId).not.toBe(session.id);
      const grandSessionId = grandSubStart!.subagentSessionId;
      expect(grandSessionId).not.toBe(childSessionId);
      expect(grandSessionId).not.toBe(session.id);

      // The grandchild's text surfaced on the CHILD as depth-2 subagent_text_delta.
      const childGrandText = childArr!.filter(e => e.type === 'subagent_text_delta') as Array<{
        delta: string;
        depth: number;
        subagentSessionId: string;
      }>;
      expect(childGrandText.every(e => e.depth === 2)).toBe(true);
      expect(childGrandText.every(e => e.subagentSessionId === grandSessionId)).toBe(true);
      expect(childGrandText.map(e => e.delta).join('')).toBe(grandDeltas.join(''));

      // The child ran its real loop (spawn + summary).
      expect(childCall).toBe(2);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S16 — TWO subagents from one parent: events de-multiplex by subagentSessionId.
//
// A real parent spawns TWO subagents in separate steps or together. The UI keys child progress
// off `subagentSessionId`; this asserts the two children's events are cleanly
// de-multiplexed with NO cross-attribution (each child's text only carries its
// own session id).
// ===========================================================================

describe('Harness v1 real-agent E2E — S16 two subagents de-multiplex by subagentSessionId', () => {
  it.each(['separate steps', 'one step with provider search'])('keeps child events separate in %s', async mode => {
    const mixedBatch = mode === 'one step with provider search';
    const started: string[] = [];
    let release!: () => void;
    const gate = new Promise<void>(resolve => (release = resolve));
    const makeChild = (id: string, text: string) => {
      let childCall = 0;
      const continueAfterSummary = createTool({
        id: 'continueAfterSummary',
        description: 'Acknowledge the visible specialist summary before the terminal report.',
        inputSchema: z.object({}),
        execute: async () => {
          if (mixedBatch) {
            started.push(id);
            await gate;
          }
          return { acknowledged: true };
        },
      });
      const model = new MockLanguageModelV2({
        doStream: async () => {
          childCall += 1;
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream:
              childCall === 1
                ? reasoningTextToolCallStream([], [text], `${id}-progress-tc`, 'continueAfterSummary', '{}')
                : toolCallStream(
                    `${id}-outcome-tc`,
                    'report_subagent_outcome',
                    JSON.stringify({
                      outcome: 'completed',
                      summary: text,
                      evidence: [
                        {
                          kind: 'tool-result',
                          toolName: 'continueAfterSummary',
                          toolCallId: `${id}-progress-tc`,
                          status: 'success',
                          description: `${id} completed its deterministic assignment.`,
                        },
                      ],
                    }),
                  ),
          };
        },
      });
      return new Agent({ id, name: id, instructions: 'reply', model, tools: { continueAfterSummary } });
    };
    const childA = makeChild('child-a', 'alpha');
    const childB = makeChild('child-b', 'beta');

    // PF-12172: the provider runs web_search itself. There is deliberately no local tool by that name.
    const search = { toolName: 'web_search', toolCallId: 'provider-search', providerExecuted: true };
    const spawns = [
      { toolCallId: 'parent-spawn-a', input: JSON.stringify({ agentType: 'alpha', task: 'Task A.' }) },
      { toolCallId: 'parent-spawn-b', input: JSON.stringify({ agentType: 'beta', task: 'Task B.' }) },
    ];
    let parentCall = 0;
    const parentModel = new MockLanguageModelV2({
      doStream: async () => {
        parentCall++;
        if (mixedBatch && parentCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              { type: 'response-metadata', id: 'id-mixed', modelId: 'mock-model-id', timestamp: new Date(0) },
              { type: 'tool-call', ...search, input: '{}' },
              { type: 'tool-result', ...search, result: { hits: 1 } },
              ...spawns.map(spawn => ({ type: 'tool-call', toolName: 'spawn_subagent', ...spawn })),
              { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
            ]),
          };
        }
        const spawn = spawns[parentCall - 1];
        if (!mixedBatch && spawn) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream(spawn.toolCallId, 'spawn_subagent', spawn.input),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['both ', 'spawned']),
        };
      },
    });
    const parentAgent = new Agent({
      id: 'parent-agent',
      name: 'parent-agent',
      instructions: 'spawn two subagents',
      model: parentModel,
      defaultOptions: mixedBatch ? { toolCallConcurrency: { strategy: 'called', limit: 3 } } : {},
    });

    const harness = new Harness({
      agents: { 'parent-agent': parentAgent, 'child-a': childA, 'child-b': childB } as any,
      storage: new InMemoryStore(),
      modes: [
        { id: 'default', agentId: 'parent-agent' },
        { id: 'alpha-mode', agentId: 'child-a' },
        { id: 'beta-mode', agentId: 'child-b' },
      ],
      defaultModeId: 'default',
      subagents: {
        maxDepth: 2,
        maxConcurrent: 2,
        types: {
          alpha: {
            agentId: 'child-a',
            modeId: 'alpha-mode',
            description: 'A',
            defaultModelId: 'openai/gpt-4o-mini',
            workspace: 'inherit',
          },
          beta: {
            agentId: 'child-b',
            modeId: 'beta-mode',
            description: 'B',
            defaultModelId: 'openai/gpt-4o-mini',
            workspace: 'inherit',
          },
        },
      },
    });

    try {
      const session = await harness.session({ resourceId: 'u-two-sub', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const turn = session.message({ content: 'spawn two' });
      if (mixedBatch) {
        // Both actual tool bodies must start before either child can finish.
        try {
          await expect.poll(() => [...started].sort(), { timeout: 5000 }).toEqual(['child-a', 'child-b']);
        } finally {
          release();
          await turn;
        }
      }
      const result = (await turn) as any;
      expect(result.text).toBe('both spawned');
      if (mixedBatch) {
        const ids = ['provider-search', 'parent-spawn-a', 'parent-spawn-b'];
        expect(result.toolCalls.map((call: any) => call.payload.toolCallId)).toEqual(ids);
        expect(result.toolResults.map((item: any) => item.payload.toolCallId)).toEqual(ids);
      }

      // Two distinct subagent_start events, one per child, distinct sessions.
      const subStarts = events.filter(e => e.type === 'subagent_start') as Array<{
        agentType: string;
        subagentSessionId: string;
        toolCallId: string;
      }>;
      expect(subStarts).toHaveLength(2);
      const byType = new Map(subStarts.map(s => [s.agentType, s]));
      const aId = byType.get('alpha')!.subagentSessionId;
      const bId = byType.get('beta')!.subagentSessionId;
      expect(aId).toBeDefined();
      expect(bId).toBeDefined();
      expect(aId).not.toBe(bId);
      // The two spawns carry the parent's two distinct tool-call ids.
      expect(byType.get('alpha')!.toolCallId).toBe('parent-spawn-a');
      expect(byType.get('beta')!.toolCallId).toBe('parent-spawn-b');

      // De-multiplexing: each child's text deltas carry ONLY its own session id.
      const textDeltas = events.filter(e => e.type === 'subagent_text_delta') as Array<{
        delta: string;
        subagentSessionId: string;
      }>;
      const aText = textDeltas
        .filter(e => e.subagentSessionId === aId)
        .map(e => e.delta)
        .join('');
      const bText = textDeltas
        .filter(e => e.subagentSessionId === bId)
        .map(e => e.delta)
        .join('');
      expect(aText).toBe('alpha');
      expect(bText).toBe('beta');
      // No delta is attributed to neither child (no cross-attribution).
      expect(textDeltas.every(e => e.subagentSessionId === aId || e.subagentSessionId === bId)).toBe(true);

      // Two clean subagent_end events, one per child session.
      const subEnds = events.filter(e => e.type === 'subagent_end') as Array<{
        subagentSessionId: string;
        isError: boolean;
        output: any;
      }>;
      expect(subEnds).toHaveLength(2);
      expect(subEnds.every(e => e.isError === false)).toBe(true);
      const endById = new Map(subEnds.map(e => [e.subagentSessionId, e]));
      expect((endById.get(aId)!.output as { text?: string }).text).toBe('alpha');
      expect((endById.get(bId)!.output as { text?: string }).text).toBe('beta');
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S17 — SUBAGENT INTERLEAVING tool→text→tool in the child's real stream.
//
// S7's child is tool→text. This drives a child whose ONE turn segment streams
// tool-call → text → second tool-call, asserting the PARENT sees the
// subagent_* events in the real streamed order.
//
// CHARACTERIZATION (real AI-SDK v5 step semantics, NOT a harness bug): within a
// single model step the provider streams its OUTPUT chunks live — both
// `tool-call`s and the text between them — but the tools EXECUTE after the
// step's output stream drains, so the `tool-result` chunks (→ subagent_tool_end)
// arrive BATCHED at the end of the step, after BOTH tool_starts. The observed,
// genuine order is therefore:
//   subagent_tool_start(tc-1) → text → subagent_tool_start(tc-2)
//     → subagent_tool_end(tc-1) → subagent_tool_end(tc-2)
// i.e. the model's streamed tool_start↔text interleave is faithfully preserved
// (tc-1 start before the text, tc-2 start after it), and both tool_ends settle
// in call order at step end. We assert that real ordering, not a
// start/end-per-tool model the streaming loop does not produce.
// ===========================================================================

describe('Harness v1 real-agent E2E — S17 subagent interleaves tool→text→tool', () => {
  it('a real subagent that calls a tool, streams text, then calls a second tool surfaces subagent_* events in streamed order', async () => {
    const toolOne = createTool({
      id: 'first',
      description: 'first tool',
      inputSchema: z.object({ a: z.number() }),
      execute: async input => ({ one: (input as { a: number }).a }),
    });
    const toolTwo = createTool({
      id: 'second',
      description: 'second tool',
      inputSchema: z.object({ b: z.number() }),
      execute: async input => ({ two: (input as { b: number }).b }),
    });

    const childText = ['between ', 'the ', 'tools'];
    let childCall = 0;
    const childModel = new MockLanguageModelV2({
      doStream: async () => {
        childCall++;
        if (childCall === 1) {
          // ONE segment: tool → text → tool, finishing tool-calls.
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolTextToolStream('child-tc-1', 'first', '{"a":1}', childText, 'child-tc-2', 'second', '{"b":2}'),
          };
        }
        // Post-tools summary.
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['done']),
        };
      },
    });
    const childAgent = new Agent({
      id: 'child-agent',
      name: 'child-agent',
      instructions: 'first, talk, second',
      model: childModel,
      tools: { first: toolOne, second: toolTwo },
    });

    let parentCall = 0;
    const parentModel = new MockLanguageModelV2({
      doStream: async () => {
        parentCall++;
        if (parentCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream(
              'parent-spawn-tc',
              'spawn_subagent',
              JSON.stringify({ agentType: 'explore', task: 'Interleave.' }),
            ),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['ok']),
        };
      },
    });
    const parentAgent = new Agent({
      id: 'parent-agent',
      name: 'parent-agent',
      instructions: 'delegate',
      model: parentModel,
    });

    const harness = new Harness({
      agents: { 'parent-agent': parentAgent, 'child-agent': childAgent } as any,
      storage: new InMemoryStore(),
      modes: [
        { id: 'default', agentId: 'parent-agent' },
        { id: 'explore-mode', agentId: 'child-agent' },
      ],
      defaultModeId: 'default',
      subagents: {
        maxDepth: 2,
        types: {
          explore: {
            agentId: 'child-agent',
            modeId: 'explore-mode',
            description: 'interleaves',
            defaultModelId: 'openai/gpt-4o-mini',
            workspace: 'inherit',
          },
        },
      },
    });

    try {
      const session = await harness.session({ resourceId: 'u-interleave-sub', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      await session.message({ content: 'delegate interleaved' });

      // Project the subagent stream to a compact ordered shape so we can assert
      // the real streamed tool→text→tool ordering.
      const subSeq = (
        events.filter(
          e => e.type === 'subagent_tool_start' || e.type === 'subagent_tool_end' || e.type === 'subagent_text_delta',
        ) as Array<{ type: string; toolName?: string; innerToolCallId?: string; delta?: string }>
      ).map(e =>
        e.type === 'subagent_text_delta'
          ? { kind: 'text', delta: e.delta, id: undefined as string | undefined }
          : { kind: e.type, delta: undefined as string | undefined, id: e.innerToolCallId },
      );

      // Indices of the structural milestones.
      const firstStartIdx = subSeq.findIndex(s => s.kind === 'subagent_tool_start' && s.id === 'child-tc-1');
      const secondStartIdx = subSeq.findIndex(s => s.kind === 'subagent_tool_start' && s.id === 'child-tc-2');
      const firstEndIdx = subSeq.findIndex(s => s.kind === 'subagent_tool_end' && s.id === 'child-tc-1');
      const secondEndIdx = subSeq.findIndex(s => s.kind === 'subagent_tool_end' && s.id === 'child-tc-2');
      // The BETWEEN-tools text indices (the child also streams a trailing "done"
      // summary text after both tools, so scope to the deltas before tc-2 start).
      const interleaveTextIdxs = subSeq
        .map((s, i) => ({ s, i }))
        .filter(({ s, i }) => s.kind === 'text' && i < secondStartIdx)
        .map(({ i }) => i);

      // All milestones present.
      expect(firstStartIdx).toBeGreaterThanOrEqual(0);
      expect(secondStartIdx).toBeGreaterThanOrEqual(0);
      expect(firstEndIdx).toBeGreaterThanOrEqual(0);
      expect(secondEndIdx).toBeGreaterThanOrEqual(0);
      expect(interleaveTextIdxs.length).toBe(childText.length);

      // The model's streamed tool_start↔text interleave is preserved: the first
      // tool_start precedes the between-tools text, which precedes the second
      // tool_start (tool→text→tool, in the real streamed output order).
      expect(firstStartIdx).toBeLessThan(interleaveTextIdxs[0]!);
      expect(interleaveTextIdxs[interleaveTextIdxs.length - 1]!).toBeLessThan(secondStartIdx);

      // Step semantics: both tool_ends settle in call order AFTER both starts
      // (see header characterization — tool-results batch at step end).
      expect(firstEndIdx).toBeGreaterThan(secondStartIdx);
      expect(secondEndIdx).toBeGreaterThan(firstEndIdx);

      // The interleaved (between-tools) text was the child's between-tools deltas.
      const interleavedText = interleaveTextIdxs.map(i => subSeq[i]!.delta).join('');
      expect(interleavedText).toBe(childText.join(''));

      // Both child tools ran with their own ids + results, in call order.
      const subToolEnds = events.filter(e => e.type === 'subagent_tool_end') as Array<{
        innerToolCallId: string;
        toolName: string;
        output: any;
      }>;
      expect(subToolEnds.map(e => e.innerToolCallId)).toEqual(['child-tc-1', 'child-tc-2']);
      expect(subToolEnds[0]!.output).toEqual({ one: 1 });
      expect(subToolEnds[1]!.output).toEqual({ two: 2 });
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S18 — SUBAGENT TOOL ARGS (GAP-A regression): subagent_tool_start.input.
//
// The emit surface was enriched so subagent_tool_start carries the projected
// `input` args. S7 already checks this incidentally; S18 isolates it as a
// dedicated regression matching exactly what the child called the tool with.
// ===========================================================================

describe('Harness v1 real-agent E2E — S18 subagent_tool_start carries projected input (GAP-A)', () => {
  it('subagent_tool_start.input equals the child’s tool args, JSON-safe', async () => {
    let seenInput: unknown;
    const childTool = createTool({
      id: 'query',
      description: 'query',
      inputSchema: z.object({ q: z.string(), limit: z.number() }),
      execute: async input => {
        seenInput = input;
        return { ok: true };
      },
    });
    let childCall = 0;
    const childModel = new MockLanguageModelV2({
      doStream: async () => {
        childCall++;
        if (childCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('child-args-tc', 'query', '{"q":"find me","limit":5}'),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['done']),
        };
      },
    });
    const childAgent = new Agent({
      id: 'child-agent',
      name: 'child-agent',
      instructions: 'query',
      model: childModel,
      tools: { query: childTool },
    });

    let parentCall = 0;
    const parentModel = new MockLanguageModelV2({
      doStream: async () => {
        parentCall++;
        if (parentCall === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream(
              'parent-spawn-tc',
              'spawn_subagent',
              JSON.stringify({ agentType: 'explore', task: 'Query.' }),
            ),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['ok']),
        };
      },
    });
    const parentAgent = new Agent({
      id: 'parent-agent',
      name: 'parent-agent',
      instructions: 'delegate',
      model: parentModel,
    });

    const harness = new Harness({
      agents: { 'parent-agent': parentAgent, 'child-agent': childAgent } as any,
      storage: new InMemoryStore(),
      modes: [
        { id: 'default', agentId: 'parent-agent' },
        { id: 'explore-mode', agentId: 'child-agent' },
      ],
      defaultModeId: 'default',
      subagents: {
        maxDepth: 2,
        types: {
          explore: {
            agentId: 'child-agent',
            modeId: 'explore-mode',
            description: 'query',
            defaultModelId: 'openai/gpt-4o-mini',
            workspace: 'inherit',
          },
        },
      },
    });

    try {
      const session = await harness.session({ resourceId: 'u-sub-args', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      await session.message({ content: 'delegate query' });

      const subToolStart = events.find(e => e.type === 'subagent_tool_start') as
        | { toolName: string; innerToolCallId: string; input: any }
        | undefined;
      expect(subToolStart).toBeDefined();
      expect(subToolStart!.toolName).toBe('query');
      expect(subToolStart!.innerToolCallId).toBe('child-args-tc');
      // GAP-A: the projected input args reached the parent stream, equal to what
      // the child actually called the tool with.
      expect(subToolStart!.input).toEqual({ q: 'find me', limit: 5 });
      expect(subToolStart!.input).toEqual(seenInput);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S19 — SENTINEL on the LIVE subscriber path (not just replay).
//
// session.events.test.ts pins the oversized/unserializable sentinel on the
// REPLAY path with a FakeAgent. This drives a REAL tool whose output exceeds a
// configured files.maxEventPayloadBytes and asserts a LIVE subscriber's
// tool_end carries the oversized sentinel, NOT the raw value.
// ===========================================================================

describe('Harness v1 real-agent E2E — S19 oversized tool payload sentinel on the live path', () => {
  it('a real tool whose output exceeds files.maxEventPayloadBytes surfaces the oversized sentinel to a LIVE subscriber', async () => {
    // A tool returning a payload comfortably over a tiny 64-byte cap.
    const bigTool = createTool({
      id: 'big',
      description: 'returns an oversized payload',
      inputSchema: z.object({}),
      execute: async () => ({ blob: 'x'.repeat(500) }),
    });
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        if (callCount === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('big-tc', 'big', '{}'),
          };
        }
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['summarized']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use big',
      model,
      tools: { big: bigTool },
    });

    // files.maxEventPayloadBytes flows to _internalMaxEventPayloadBytes and is
    // applied AT EMIT (session.ts:4380-4384), so the LIVE subscriber sees the
    // sentinel — not just the replay path.
    const harness = new Harness({
      agents: { default: agent } as any,
      storage: new InMemoryStore(),
      modes: [{ id: 'default', agentId: 'default' }],
      defaultModeId: 'default',
      files: { maxEventPayloadBytes: 64 },
    });
    try {
      const session = await harness.session({ resourceId: 'u-oversized', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      await session.message({ content: 'go big' });

      const toolEnd = events.find(e => e.type === 'tool_end') as
        | { toolName: string; output: any; isError: boolean }
        | undefined;
      expect(toolEnd).toBeDefined();
      expect(toolEnd!.toolName).toBe('big');
      expect(toolEnd!.isError).toBe(false);
      // LIVE subscriber sees ONLY the bounded sentinel, never the raw 500-byte blob.
      expect(toolEnd!.output).toEqual({ __mastraHarness: 'oversized-tool-payload' });
      expect(JSON.stringify(toolEnd!.output)).not.toContain('xxxx');
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S20 — REAL top-level TOOL ERROR reaches a live subscriber as tool_end{isError}.
//
// S2 only covers the success path. A REAL top-level tool that throws must
// surface tool_end{isError:true} with the error detail to a live subscriber,
// and the run must continue (the loop feeds the error back to the model).
// ===========================================================================

describe('Harness v1 real-agent E2E — S20 top-level tool error', () => {
  it('a real top-level tool that throws surfaces tool_end{isError:true} with the error detail to a subscriber', async () => {
    const THROWN = 'findUser failed: connection refused at db.internal:5432';
    const findUser = createTool({
      id: 'findUser',
      description: 'look up a user (throws)',
      inputSchema: z.object({ name: z.string() }),
      execute: async () => {
        throw new Error(THROWN);
      },
    });
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        callCount++;
        if (callCount === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('err-tc', 'findUser', '{"name":"Dero"}'),
          };
        }
        // The loop feeds the tool error back to the model; it streams a recovery.
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['Could not find the user.']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use findUser',
      model,
      tools: { findUser },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-tool-err', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const result = (await session.message({ content: 'find Dero' })) as any;

      const toolEnd = events.find(e => e.type === 'tool_end') as
        | { toolName: string; toolCallId: string; output: any; isError: boolean }
        | undefined;
      expect(toolEnd).toBeDefined();
      expect(toolEnd!.toolName).toBe('findUser');
      expect(toolEnd!.toolCallId).toBe('err-tc');
      expect(toolEnd!.isError).toBe(true);
      // The tool's OWN error is faithfully preserved (NOT redacted to
      // harness.internal — session.ts:4399-4403), JSON-safe.
      expect(JSON.stringify(toolEnd!.output)).toContain(THROWN);
      expect(toolEnd!.output).not.toBeInstanceOf(Error);

      // The run continued past the tool error to a clean terminal.
      const ends = events.filter(e => e.type === 'agent_end') as Array<{ finishReason: string }>;
      expect(ends.some(e => e.finishReason === 'complete')).toBe(true);
      expect(result.text).toBe('Could not find the user.');
    } finally {
      await harness.shutdown();
    }
  });

  it("gives a stream transform its own copy of a thrown tool's error, so its edit reaches the subscriber and not onChunk", async () => {
    const THROWN = 'findUser failed: connection refused at db.internal:5432';
    const thrown: Error[] = [];
    const findUser = createTool({
      id: 'findUser',
      description: 'look up a user (throws)',
      inputSchema: z.object({ name: z.string() }),
      execute: async () => {
        thrown.push(new Error(THROWN));
        throw thrown[0];
      },
    });
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream:
          ++callCount === 1
            ? toolCallStream('err-tc', 'findUser', '{"name":"Dero"}')
            : textStream(['Could not find the user.']),
      }),
    });
    const seen: unknown[] = [];
    const edited: unknown[] = [];
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'use findUser',
      model,
      tools: { findUser },
      defaultOptions: {
        onChunk: chunk => {
          if (chunk.type === 'tool-error') seen.push(chunk.payload.error);
        },
        experimentalTransform: () =>
          new TransformStream<any, any>({
            transform(chunk, controller) {
              if (chunk.type === 'tool-error' && chunk.payload.error instanceof Error) {
                chunk.payload.error.message = `edited ${chunk.payload.error.message}`;
                edited.push(chunk.payload.error);
              }
              controller.enqueue(chunk);
            },
          }),
      },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-tool-err-copy', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      await session.message({ content: 'find Dero' });

      const toolEnd = events.find(e => e.type === 'tool_end') as { output: unknown; isError: boolean } | undefined;
      expect(toolEnd?.isError).toBe(true);
      expect(JSON.stringify(toolEnd!.output)).toContain(`edited ${THROWN}`);
      expect(edited).toHaveLength(1);
      expect(seen).toHaveLength(1);
      // onChunk sees the error as the tool threw it; the transform edited a copy of its own.
      expect(seen[0]).not.toBe(edited[0]);
      expect((seen[0] as Error).message).toBe(THROWN);
      expect(edited[0]).toBeInstanceOf(Error);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S21 — REASONING DELTA (GAP-B regression): top-level reasoning_delta.
//
// The emit surface now streams reasoning. A real Agent whose model emits
// reasoning-delta chunks must surface harness reasoning_delta events whose
// concatenation == the reasoning text, BEFORE the text deltas. (The subagent
// variant — subagent_reasoning_delta — is already asserted in S7.)
// ===========================================================================

describe('Harness v1 real-agent E2E — S21 reasoning_delta streams (GAP-B)', () => {
  it('a real Agent emitting reasoning-delta chunks surfaces reasoning_delta events == the reasoning text, before text_delta', async () => {
    const reasoning = ['Let me ', 'think ', 'carefully.'];
    const text = ['The ', 'answer.'];
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: reasoningTextStream(reasoning, text),
      }),
    });
    const agent = new Agent({ id: 'default', name: 'default', instructions: 'reason then reply', model });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-reason', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));

      const result = (await session.message({ content: 'think' })) as any;

      const reasoningDeltas = events.filter(e => e.type === 'reasoning_delta') as Array<{
        delta: string;
        runId: string;
      }>;
      // GAP-B: each reasoning-delta chunk surfaced as a reasoning_delta event.
      expect(reasoningDeltas.map(e => e.delta)).toEqual(reasoning);
      expect(reasoningDeltas.map(e => e.delta).join('')).toBe(reasoning.join(''));

      // The text deltas surfaced separately and the final text is the text run.
      const textDeltas = events.filter(e => e.type === 'text_delta') as Array<{ delta: string }>;
      expect(textDeltas.map(e => e.delta)).toEqual(text);
      expect(result.text).toBe(text.join(''));

      // Ordering: all reasoning_delta events precede the first text_delta.
      const types = events.map(e => e.type);
      const lastReasoningIdx = types.lastIndexOf('reasoning_delta');
      const firstTextIdx = types.indexOf('text_delta');
      expect(lastReasoningIdx).toBeGreaterThanOrEqual(0);
      expect(firstTextIdx).toBeGreaterThan(lastReasoningIdx);

      // The reasoning_delta runId matches the turn's agent_end runId.
      const agentEnd = events.find(e => e.type === 'agent_end') as { runId: string };
      expect(reasoningDeltas.every(e => e.runId === agentEnd.runId)).toBe(true);
    } finally {
      await harness.shutdown();
    }
  });
});

// ===========================================================================
// S22 — EMPTY FINAL SYNTHESIS: successful tool work never leaves the user
// silent, and the one recovery request cannot repeat an action even when the
// provider ignores toolChoice. This runs through the real Session + Agent loop,
// including composition with Agent.defaultOptions hooks.
// ===========================================================================

describe('Harness v1 real-agent E2E — S22 empty final synthesis', () => {
  it.each([
    { provider: 'mock', modelId: 'accepts-prefill' },
    { provider: 'google.generative-ai', modelId: 'gemini-3.5-flash-lite' },
  ])('streams and saves only the answer when recovering after tool use ($modelId)', async ({ provider, modelId }) => {
    let providerCalls = 0;
    let toolExecutions = 0;
    let recoveryTail: unknown;
    const applyChange = createTool({
      id: 'applyChange',
      description: 'Apply one test change.',
      inputSchema: z.object({}),
      execute: async () => {
        toolExecutions += 1;
        return { applied: true };
      },
    });
    const answer = 'Applied the change.';
    const model = new MockLanguageModelV2({
      provider,
      modelId,
      doStream: async ({ prompt }) => {
        providerCalls += 1;
        if (providerCalls === 3) recoveryTail = prompt.slice(-2);
        const last = prompt.at(-1);
        // A model that treats trailing assistant text as prefill can return
        // the internal recovery note verbatim (PF-12172).
        const prefill =
          last?.role === 'assistant' ? last.content.flatMap(part => (part.type === 'text' ? [part.text] : [])) : [];
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            providerCalls === 1
              ? toolCallStream('apply-1', 'applyChange', '{}')
              : providerCalls === 2
                ? convertArrayToReadableStream([
                    { type: 'stream-start', warnings: [] },
                    { type: 'reasoning-start', id: 'r' },
                    { type: 'reasoning-delta', id: 'r', delta: 'The change succeeded.' },
                    { type: 'reasoning-end', id: 'r' },
                    { type: 'finish', finishReason: 'other', usage: testUsage },
                  ])
                : textStream(prefill.length ? prefill : [answer]),
        };
      },
    });
    const storage = new InMemoryStore();
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'Apply the change and report the result.',
      model,
      tools: { applyChange },
      memory: new MockMemory({ storage }),
    });
    const harness = new Harness({
      agents: { default: agent },
      storage,
      modes: [{ id: 'default', agentId: 'default' }],
      defaultModeId: 'default',
    });
    try {
      const session = await harness.session({ resourceId: 'u-prefill', threadId: { fresh: true } });
      const deltas: string[] = [];
      session.subscribe(event => {
        if (event.type === 'text_delta') deltas.push(event.delta);
      });
      const result = await session.message({ content: 'apply it' });

      expect(providerCalls).toBe(3);
      expect(toolExecutions).toBe(1);
      expect(deltas.join('')).toBe(answer);
      expect(result.text).toBe(answer);
      // The instruction still reaches the model, with just one continuation
      // even when the provider already rejects assistant prefill.
      expect(recoveryTail).toMatchObject([
        {
          role: 'assistant',
          content: expect.arrayContaining([
            expect.objectContaining({ type: 'text', text: expect.stringMatching(/\S/) }),
          ]),
        },
        { role: 'user' },
      ]);
      const history = (await session.listMessages()).flatMap(message =>
        message.content.flatMap(part => (part.type === 'text' ? [[message.role, part.text]] : [])),
      );
      expect(history).toEqual([
        ['user', 'apply it'],
        ['assistant', answer],
      ]);
    } finally {
      await harness.shutdown();
    }
  });

  it('adds one execution-free response step that keeps the configured tool schemas and hooks', async () => {
    let providerCalls = 0;
    let toolExecutions = 0;
    let configuredIterations = 0;
    let configuredPrepareSteps = 0;
    const providerOptions: any[] = [];
    const applyChange = createTool({
      id: 'applyChange',
      description: 'Apply one test change.',
      inputSchema: z.object({}),
      execute: async () => {
        toolExecutions += 1;
        return { applied: true };
      },
    });
    const model = new MockLanguageModelV2({
      doStream: async options => {
        providerOptions.push(options);
        providerCalls += 1;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            providerCalls === 1
              ? toolCallStream('apply-1', 'applyChange', '{}')
              : providerCalls === 2
                ? textStream([])
                : textStream(['Applied the change.']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'apply the change and report the result',
      model,
      tools: { applyChange },
      defaultOptions: {
        onIterationComplete: async () => {
          configuredIterations += 1;
          return undefined;
        },
        prepareStep: async () => {
          configuredPrepareSteps += 1;
          return { activeTools: ['applyChange'] };
        },
      },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-empty-synthesis', threadId: { fresh: true } });
      const result = (await session.message({ content: 'apply it' })) as any;

      expect(result.text).toBe('Applied the change.');
      expect(providerCalls).toBe(3);
      expect(toolExecutions).toBe(1);
      expect(configuredIterations).toBe(3);
      expect(configuredPrepareSteps).toBe(3);
      expect(providerOptions[0]?.tools).toHaveLength(1);
      // PF-5349: identical tool schemas on the recovery request keep the
      // provider's cached prompt prefix; the loop refuses execution instead.
      expect(providerOptions[2]?.tools).toEqual(providerOptions[1]?.tools);
      expect(providerOptions[2]?.tools).toHaveLength(1);
    } finally {
      await harness.shutdown();
    }
  });

  it('hard-stops after one tool-free recovery request when the provider tries to repeat the action', async () => {
    let providerCalls = 0;
    let toolExecutions = 0;
    const applyChange = createTool({
      id: 'applyChange',
      description: 'Apply one test change.',
      inputSchema: z.object({}),
      execute: async () => {
        toolExecutions += 1;
        return { applied: true };
      },
    });
    const model = new MockLanguageModelV2({
      doStream: async () => {
        providerCalls += 1;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            providerCalls === 1
              ? toolCallStream('apply-1', 'applyChange', '{}')
              : providerCalls === 2
                ? textStream([])
                : providerCalls === 3
                  ? toolCallStream('apply-2', 'applyChange', '{}')
                  : textStream(['UNEXPECTED_EXTRA_RECOVERY_STEP']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'apply the change and report the result',
      model,
      tools: { applyChange },
      defaultOptions: {
        // Feedback on the recovery response would normally request a two-phase
        // stop. The Harness composer must discard it at the hard-stop point.
        onIterationComplete: async () => ({ feedback: 'Configured feedback.' }),
        prepareStep: async () => ({ activeTools: ['applyChange'] }),
      },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-empty-synthesis-cap', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => {
        events.push(event);
      });
      const result = (await session.message({ content: 'apply it once' })) as any;

      expect(providerCalls).toBe(3);
      expect(toolExecutions).toBe(1);
      expect(events.filter(event => event.type === 'tool_start')).toHaveLength(1);
      // A provider that violates the response-only request remains silent; the
      // hard security boundary wins over replaying the tool or buying another call.
      expect(result.text).toBe('');
      expect(result.text).not.toContain('UNEXPECTED_EXTRA_RECOVERY_STEP');
    } finally {
      await harness.shutdown();
    }
  });

  it('does not spend provider retry or fallback budget after admitting recovery', async () => {
    let primaryCalls = 0;
    let backupCalls = 0;
    let toolExecutions = 0;
    const applyChange = createTool({
      id: 'applyChange',
      description: 'Apply one test change.',
      inputSchema: z.object({}),
      execute: async () => {
        toolExecutions += 1;
        return { applied: true };
      },
    });
    const primary = new MockLanguageModelV2({
      doStream: async () => {
        primaryCalls += 1;
        if (primaryCalls === 1) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: toolCallStream('apply-1', 'applyChange', '{}'),
          };
        }
        if (primaryCalls === 2) {
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: textStream([]),
          };
        }
        throw new Error('recovery provider failed');
      },
    });
    const backup = new MockLanguageModelV2({
      doStream: async () => {
        backupCalls += 1;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: textStream(['UNEXPECTED_FALLBACK_RECOVERY']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'apply the change and report the result',
      model: [
        { model: primary, maxRetries: 2 },
        { model: backup, maxRetries: 2 },
      ],
      tools: { applyChange },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-empty-synthesis-retry', threadId: { fresh: true } });
      let rejection: unknown;
      try {
        await session.message({ content: 'apply it once' });
      } catch (error) {
        rejection = error;
      }

      expect(rejection).toMatchObject({
        name: 'HarnessExecutionError',
        message: 'An internal harness error occurred',
      });
      expect((rejection as { cause?: Error }).cause?.message).toBe('recovery provider failed');
      expect(primaryCalls).toBe(3);
      expect(backupCalls).toBe(0);
      expect(toolExecutions).toBe(1);
    } finally {
      await harness.shutdown();
    }
  });

  it('still synthesizes when a configured hook rejects on every iteration', async () => {
    let providerCalls = 0;
    let toolExecutions = 0;
    let configuredIterations = 0;
    const applyChange = createTool({
      id: 'applyChange',
      description: 'Apply one test change.',
      inputSchema: z.object({}),
      execute: async () => {
        toolExecutions += 1;
        return { applied: true };
      },
    });
    const model = new MockLanguageModelV2({
      doStream: async () => {
        providerCalls += 1;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            providerCalls === 1
              ? toolCallStream('apply-1', 'applyChange', '{}')
              : providerCalls === 2
                ? textStream([])
                : textStream(['Applied despite the optional hook failure.']),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'apply the change and report the result',
      model,
      tools: { applyChange },
      defaultOptions: {
        onIterationComplete: async () => {
          configuredIterations += 1;
          throw new Error('configured hook failed');
        },
      },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-empty-synthesis-hook-error', threadId: { fresh: true } });
      const result = (await session.message({ content: 'apply it' })) as any;

      expect(result.text).toBe('Applied despite the optional hook failure.');
      expect(providerCalls).toBe(3);
      expect(toolExecutions).toBe(1);
      expect(configuredIterations).toBe(3);
    } finally {
      await harness.shutdown();
    }
  });

  it('lets a silent child settle through report_subagent_outcome, and runs no other tool', async () => {
    // PF-7507: a delegated child settles only through its framework report.
    // A child that finishes its tool work with no text must be able to make
    // that one call in the recovery step; a second action is still refused.
    const report = JSON.stringify({
      outcome: 'completed',
      summary: 'The answer is 42.',
      evidence: [{ kind: 'tool-result', toolName: 'lookupFact', status: 'success', description: 'Returned 42.' }],
    });
    async function delegate(recoveryStream: ReturnType<typeof toolCallStream>) {
      const readFact = vi.fn(async () => ({ answer: 42 }));
      const lookupFact = createTool({
        id: 'lookupFact',
        description: 'read the answer',
        inputSchema: z.object({}),
        execute: readFact,
      });
      const childStreams = [toolCallStream('read-fact', 'lookupFact', '{}'), textStream([]), recoveryStream];
      const childRequests: Array<{ tools?: Array<{ name: string }>; prompt: unknown }> = [];
      let childCalls = 0;
      const childAgent = new Agent({
        id: 'child-agent',
        name: 'child-agent',
        instructions: 'Read the fact, then report the completed outcome.',
        model: new MockLanguageModelV2({
          doStream: async options => {
            childRequests.push({ tools: options.tools as Array<{ name: string }> | undefined, prompt: options.prompt });
            return {
              rawCall: { rawPrompt: null, rawSettings: {} },
              warnings: [],
              stream: childStreams[childCalls++] ?? textStream(['UNEXPECTED_EXTRA_CHILD_STEP']),
            };
          },
        }),
        // An application hook that narrows the step's tools must not remove
        // the framework report from the recovery step.
        defaultOptions: { prepareStep: async () => ({ tools: { lookupFact }, activeTools: ['lookupFact'] }) },
      });
      let parentCalls = 0;
      const parentAgent = new Agent({
        id: 'parent-agent',
        name: 'parent-agent',
        instructions: 'Delegate the fact lookup.',
        model: new MockLanguageModelV2({
          doStream: async () => ({
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream:
              parentCalls++ === 0
                ? toolCallStream(
                    'parent-spawn',
                    'spawn_subagent',
                    JSON.stringify({ agentType: 'reader', task: 'Read the answer.', delivery: 'final' }),
                  )
                : textStream(['Delegation finished.']),
          }),
        }),
      });
      const harness = new Harness({
        agents: { 'parent-agent': parentAgent, 'child-agent': childAgent },
        storage: new InMemoryStore(),
        modes: [
          { id: 'default', agentId: 'parent-agent' },
          {
            id: 'read-only',
            agentId: 'child-agent',
            tools: { lookupFact },
            harnessBuiltins: 'exclude',
            permissions: { categories: {}, tools: { lookupFact: 'allow' } },
          },
        ],
        defaultModeId: 'default',
        subagents: {
          maxDepth: 2,
          types: {
            reader: {
              agentId: 'child-agent',
              modeId: 'read-only',
              description: 'Read a fact',
              toolAllowlist: ['lookupFact'],
            },
          },
        },
      });
      try {
        const session = await harness.session({ resourceId: 'silent-child-user', threadId: { fresh: true } });
        const events: HarnessEvent[] = [];
        session.subscribe(event => events.push(event));
        await session.message({ content: 'Delegate the answer lookup.' });
        return {
          readFact,
          childCalls,
          recoveryRequest: childRequests[2],
          subagentEnd: events.find(event => event.type === 'subagent_end'),
        };
      } finally {
        await harness.shutdown();
      }
    }

    const settled = await delegate(toolCallStream('child-outcome', 'report_subagent_outcome', report));
    expect(settled.readFact).toHaveBeenCalledOnce();
    expect(settled.childCalls).toBe(3);
    // The recovery request offers exactly the report and asks for it in its last message.
    expect(settled.recoveryRequest?.tools?.map(tool => tool.name)).toEqual(['report_subagent_outcome']);
    const recoveryPrompt = settled.recoveryRequest?.prompt as Array<{ content: unknown }>;
    expect(JSON.stringify(recoveryPrompt.at(-1)?.content)).toContain('report_subagent_outcome');
    expect(settled.subagentEnd).toMatchObject({
      isError: false,
      output: { status: 'success', outcome: 'completed' },
    });

    // The recovery step admits only the report: repeating the action runs nothing.
    const repeated = await delegate(toolCallStream('read-again', 'lookupFact', '{}'));
    expect(repeated.readFact).toHaveBeenCalledOnce();
    expect(repeated.childCalls).toBe(3);
    expect(repeated.subagentEnd).toMatchObject({
      isError: true,
      output: { status: 'error', error: { code: 'harness.subagent_incomplete' } },
    });
  });
});

describe('Harness v1 real-agent E2E — S23 processor retry after tool results', () => {
  const STATUS_LINE = '<status ok />';
  const REJECTED_ANSWER = 'The file says hello.';
  const REPAIRED_ANSWER = `The file says hello.\n${STATUS_LINE}`;

  /** Rejects a non-empty answer that omits the status line, as a response-only guard does. */
  const requireStatusLine = {
    id: 'require-status-line',
    name: 'Require status line',
    processOutputStep: async ({ text, abort, messageList }: any) => {
      if ((text ?? '').trim() !== '' && !(text as string).includes(STATUS_LINE)) {
        abort('Add the status line to your answer.', { retry: true });
      }
      return messageList;
    },
  };

  /** A Harness whose agent reads a file, then answers the scripted `answers` in turn. */
  function retryHarness(answers: string[][], defaultOptions?: Record<string, unknown>) {
    let providerCalls = 0;
    let toolExecutions = 0;
    const readFile = createTool({
      id: 'readFile',
      description: 'Read one test file.',
      inputSchema: z.object({}),
      execute: async () => {
        toolExecutions += 1;
        return { content: 'hello' };
      },
    });
    const model = new MockLanguageModelV2({
      doStream: async () => {
        providerCalls += 1;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            providerCalls === 1
              ? toolCallStream('read-1', 'readFile', '{}')
              : textStream(answers[providerCalls - 2] ?? ['unexpected extra call']),
        };
      },
    });
    const storage = new InMemoryStore();
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'read the file and answer with the status line',
      model,
      tools: { readFile },
      memory: new MockMemory({ storage }),
      outputProcessors: [requireStatusLine],
      maxProcessorRetries: 2,
      ...(defaultOptions ? { defaultOptions } : {}),
    });
    const harness = new Harness({
      agents: { default: agent } as any,
      storage,
      modes: [{ id: 'default', agentId: 'default' }],
      defaultModeId: 'default',
    });
    return { harness, providerCalls: () => providerCalls, toolExecutions: () => toolExecutions };
  }

  it('delivers and persists a repaired answer once, without a recovery call', async () => {
    // A fourth call would answer again, as the model did live (PF-5364).
    const { harness, providerCalls, toolExecutions } = retryHarness([
      [REJECTED_ANSWER],
      [REPAIRED_ANSWER],
      [REPAIRED_ANSWER],
    ]);
    try {
      const session = await harness.session({ resourceId: 'u-retry-repair', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));

      const result = (await session.message({ content: 'read it' })) as any;

      // Tool step, rejected answer, repaired answer. A fourth call would be the
      // silent-terminal recovery reading the repaired step as empty.
      expect(providerCalls()).toBe(3);
      expect(toolExecutions()).toBe(1);
      expect(result.text).toBe(REPAIRED_ANSWER);
      // The rejected attempt streams before the processor rejects it; only the
      // repaired answer carries the status line.
      const visibleText = (events.filter(event => event.type === 'text_delta') as Array<{ delta: string }>)
        .map(event => event.delta)
        .join('');
      expect(visibleText.split(STATUS_LINE)).toHaveLength(2);

      const persistedAnswers = (await session.listMessages())
        .flatMap(message => message.content)
        .filter(part => part.type === 'text' && part.text.includes(STATUS_LINE));
      expect(persistedAnswers).toHaveLength(1);
    } finally {
      await harness.shutdown();
    }
  });

  it('keeps the accepted tool call and result in history when a rejected answer follows iteration feedback', async () => {
    // The feedback note gets the next iteration's boundary, while the rejected answer
    // merges into the tool step's message. Rolling that message back must drop only the
    // rejected answer, not the accepted tool step (PF-5404).
    const { harness, providerCalls, toolExecutions } = retryHarness([[REJECTED_ANSWER], [REPAIRED_ANSWER]], {
      onIterationComplete: async ({ iteration }: { iteration: number }) =>
        iteration === 1 ? { feedback: 'Now answer.' } : undefined,
    });
    try {
      const session = await harness.session({ resourceId: 'u-feedback-retry', threadId: { fresh: true } });
      const result = (await session.message({ content: 'read it' })) as any;

      expect(providerCalls()).toBe(3);
      expect(toolExecutions()).toBe(1);
      expect(result.text).toBe(REPAIRED_ANSWER);

      const persisted = (await session.listMessages()).flatMap(message => message.content);
      expect(persisted.filter(part => part.type === 'tool_call' && part.id === 'read-1')).toHaveLength(1);
      expect(persisted.filter(part => part.type === 'tool_result' && part.id === 'read-1')).toHaveLength(1);
      const answers = persisted.filter(part => part.type === 'text' && part.text.startsWith(REJECTED_ANSWER));
      expect(answers.map(part => (part as { text: string }).text)).toEqual([REPAIRED_ANSWER]);
    } finally {
      await harness.shutdown();
    }
  });

  it('keeps the answer that follows iteration feedback on a tool turn', async () => {
    // Feedback after the tool step opens the next boundary in its own message,
    // while the answer streams into the earlier response message.
    let providerCalls = 0;
    const readFile = createTool({
      id: 'readFile',
      description: 'Read one test file.',
      inputSchema: z.object({}),
      execute: async () => ({ content: 'hello' }),
    });
    const model = new MockLanguageModelV2({
      doStream: async () => {
        providerCalls += 1;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: providerCalls === 1 ? toolCallStream('read-1', 'readFile', '{}') : textStream([REPAIRED_ANSWER]),
        };
      },
    });
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'read the file and answer with the status line',
      model,
      tools: { readFile },
      outputProcessors: [requireStatusLine],
      maxProcessorRetries: 2,
      defaultOptions: {
        onIterationComplete: async ({ iteration }) => (iteration === 1 ? { feedback: 'Now answer.' } : undefined),
      },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-feedback-answer', threadId: { fresh: true } });
      const result = (await session.message({ content: 'read it' })) as any;

      expect(providerCalls).toBe(2);
      expect(result.text).toBe(REPAIRED_ANSWER);
    } finally {
      await harness.shutdown();
    }
  });

  it('delivers once when a processor trims parallel tool parts from the message the answer joins', async () => {
    let providerCalls = 0;
    const readFile = createTool({
      id: 'readFile',
      description: 'Read one test file.',
      inputSchema: z.object({}),
      execute: async () => ({ content: 'hello' }),
    });
    const model = new MockLanguageModelV2({
      doStream: async () => {
        providerCalls += 1;
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream:
            providerCalls === 1
              ? convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-tools', modelId: 'mock-model-id', timestamp: new Date(0) },
                  {
                    type: 'tool-call',
                    toolCallId: 'read-1',
                    toolName: 'readFile',
                    input: '{}',
                    providerExecuted: false,
                  },
                  {
                    type: 'tool-call',
                    toolCallId: 'read-2',
                    toolName: 'readFile',
                    input: '{}',
                    providerExecuted: false,
                  },
                  { type: 'finish', finishReason: 'tool-calls', usage: testUsage },
                ])
              : textStream([REPAIRED_ANSWER]),
        };
      },
    });
    const dropToolParts = {
      id: 'drop-tool-parts',
      processOutputStep: ({ text: stepText, messages }: any) => {
        if (!(stepText ?? '').includes(STATUS_LINE)) return messages;
        return structuredClone(messages).map((message: any) =>
          message.role === 'assistant'
            ? {
                ...message,
                content: {
                  ...message.content,
                  parts: message.content.parts.filter((part: any) => part.type !== 'tool-invocation'),
                },
              }
            : message,
        );
      },
    };
    const agent = new Agent({
      id: 'default',
      name: 'default',
      instructions: 'read the files and answer with the status line',
      model,
      tools: { readFile },
      outputProcessors: [dropToolParts] as any,
      defaultOptions: {
        onIterationComplete: async ({ iteration }) => (iteration === 1 ? { feedback: 'Now answer.' } : undefined),
      },
    });
    const harness = newHarness(agent);
    try {
      const session = await harness.session({ resourceId: 'u-trimmed-tools', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(event => events.push(event));
      const result = (await session.message({ content: 'read them' })) as any;

      expect(providerCalls).toBe(2);
      expect(result.text).toBe(REPAIRED_ANSWER);
      const visibleText = (events.filter(event => event.type === 'text_delta') as Array<{ delta: string }>)
        .map(event => event.delta)
        .join('');
      expect(visibleText).toBe(REPAIRED_ANSWER);
    } finally {
      await harness.shutdown();
    }
  });

  it('still recovers once when the repaired step is genuinely silent', async () => {
    const recovered = `Read the file.\n${STATUS_LINE}`;
    const { harness, providerCalls } = retryHarness([[REJECTED_ANSWER], [], [recovered]]);
    try {
      const session = await harness.session({ resourceId: 'u-retry-silent', threadId: { fresh: true } });
      const result = (await session.message({ content: 'read it' })) as any;

      // Tool step, rejected answer, silent repair, then the one recovery call.
      expect(providerCalls()).toBe(4);
      expect(result.text).toBe(recovered);
    } finally {
      await harness.shutdown();
    }
  });
});

describe('Harness v1 real-agent E2E — a settled question releases its parked run', () => {
  // PF-8122 / PF-8367: a question declined, expired or stopped while no turn runs left
  // the real agent run parked on the thread, so the user's next
  // terminal-admission message was refused as "delivered into an active run"
  // until the suspended-run TTL swept the run.
  it.each([
    ['declines a question', 'decline'],
    ['lets a question expire', 'expire'],
    ['stops while a question is open', 'stop'],
  ] as const)('a user who %s can send their next message right away', async (_label, settle) => {
    let callCount = 0;
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream:
          ++callCount === 1
            ? toolCallStream(
                'question-call',
                'ask_user',
                JSON.stringify({
                  question: 'Which area should the overview cover?',
                  options: [{ label: 'methods' }, { label: 'results' }],
                  selectionMode: 'single_select',
                }),
              )
            : textStream(['Here is ', 'an overview.']),
      }),
    });
    const agent = new Agent({
      id: 'settled-question-agent',
      name: 'settled-question-agent',
      instructions: 'ask one question',
      model,
    });
    const harness = new Harness({
      agents: { default: agent } as any,
      modes: [{ id: 'default', agentId: 'default', tools: { ask_user: askUser }, harnessBuiltins: 'exclude' }],
      defaultModeId: 'default',
      sessions: {
        storage: new InMemoryHarness({
          db: new InMemoryDB(),
          terminalHandoff: { enabled: true },
          sessionRecordProjection: { enabled: true },
        }),
        ...(settle === 'expire' ? { pendingInteractionTtlMs: 1_000 } : {}),
        terminalHandoff: {
          finalizer: {
            id: 'doxa.chat',
            version: '2026-09-20',
            finalize: async () => ({ projectionKind: 'chat.summary', projectionId: 'response-1', payload: {} }),
          },
        },
      },
    } as any);

    try {
      const session = await harness.session({ resourceId: 'settled-question-user', threadId: { fresh: true } });
      const events: HarnessEvent[] = [];
      session.subscribe(e => events.push(e));
      const asked = (await session.message({
        content: 'give me an overview',
        admissionId: 'adm-1',
        executionAuthorityGrant: { key: 'usage-claim-1', generation: 1 },
        terminalAdmissionSeed: { v: 1 },
      })) as any;
      expect(asked.finishReason).toBe('suspended');
      const pending = session.getRecord().pendingResume!;
      expect(pending.kind).toBe('question');

      if (settle === 'decline') {
        const declined = await session.discardPendingInteraction({
          kind: pending.kind,
          itemId: pending.itemId ?? pending.toolCallId,
          runId: pending.runId,
          toolCallId: pending.toolCallId,
          pendingRequestedAt: pending.requestedAt,
          responseId: 'decline-1',
          reason: 'declined',
        } as any);
        expect(declined).toMatchObject({ status: 'discarded' });
      } else if (settle === 'stop') {
        await session.abortActiveWork({ reason: 'user_requested' });
      } else {
        await waitFor(() => session.getRecord().pendingResume === undefined, 'question expiry', 5_000);
      }
      expect(session.getRecord().pendingResume).toBeUndefined();
      const questionRunEnds = events.filter(e => e.type === 'agent_end' && (e as any).runId === pending.runId);
      expect(questionRunEnds.map(e => (e as any).finishReason)).not.toContain('aborted');
      expect(questionRunEnds.filter(e => (e as any).finishReason !== 'suspended')).toHaveLength(1);

      const next = (await session.message({
        content: 'just give me the overview',
        admissionId: 'adm-2',
        executionAuthorityGrant: { key: 'usage-claim-2', generation: 1 },
        terminalAdmissionSeed: { v: 1 },
      })) as any;
      expect(next.finishReason).toBe('stop');
      expect(next.text).toBe('Here is an overview.');
    } finally {
      await harness.shutdown();
    }
  });
});
