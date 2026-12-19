/**
 * Resume API Tests
 *
 * Tests for the resume() method on DurableAgent.
 * Validates:
 * - Basic resume functionality
 * - Event replay during reconnection (using CachingPubSub)
 * - Context preservation (threadId, resourceId)
 * - Tool approval resume flow
 */

import type { LanguageModelV2 } from '@ai-sdk/provider-v5';
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { z } from 'zod';
import { InMemoryServerCache } from '../../../cache/inmemory';
import { ErrorCategory, ErrorDomain, MastraError } from '../../../error';
import { CachingPubSub } from '../../../events/caching-pubsub';
import { EventEmitterPubSub } from '../../../events/event-emitter';
import { PubSub } from '../../../events/pubsub';
import type { Event, EventCallback, SubscribeOptions } from '../../../events/types';
import { Mastra } from '../../../mastra';
import { MockMemory } from '../../../memory/mock';
import type { Processor } from '../../../processors';
import { RequestContext } from '../../../request-context';
import { InMemoryStore } from '../../../storage';
import { ChunkFrom } from '../../../stream/types';
import { createTool } from '../../../tools';
import type { WorkflowRunState } from '../../../workflows/types';
import { Agent } from '../../agent';
import { MessageList } from '../../message-list';
import { AGENT_CONTROL_TOPIC, AGENT_STREAM_TOPIC, AgentStreamEventTypes, DurableStepIds } from '../constants';
import { createDurableAgent } from '../create-durable-agent';
import { DurableAgent } from '../durable-agent';
import { EventedAgent } from '../evented-agent';
import { globalRunRegistry } from '../run-registry';
import { emitChunkEvent, emitFinishEvent } from '../stream-adapter';
import type { SerializableDurableOptions } from '../types';
import { serializeModelConfig } from '../utils/serialize-state';

// ============================================================================
// Helper Functions
// ============================================================================

/**
 * Creates a mock model that returns a tool call that will suspend
 */
function createSuspendingToolModel(toolName: string, toolArgs: object) {
  return new MockLanguageModelV2({
    doStream: async () => ({
      stream: convertArrayToReadableStream([
        { type: 'stream-start', warnings: [] },
        { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
        {
          type: 'tool-call',
          toolCallType: 'function',
          toolCallId: 'call-1',
          toolName,
          input: JSON.stringify(toolArgs),
          providerExecuted: false,
        },
        {
          type: 'finish',
          finishReason: 'tool-calls',
          usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
        },
      ]),
      rawCall: { rawPrompt: null, rawSettings: {} },
      warnings: [],
    }),
  });
}

/**
 * Creates a text-only model for after resume
 */
function createTextModel(text: string) {
  return new MockLanguageModelV2({
    doStream: async () => ({
      stream: convertArrayToReadableStream([
        { type: 'stream-start', warnings: [] },
        { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
        { type: 'text-start', id: 'text-1' },
        { type: 'text-delta', id: 'text-1', delta: text },
        { type: 'text-end', id: 'text-1' },
        {
          type: 'finish',
          finishReason: 'stop',
          usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
        },
      ]),
      rawCall: { rawPrompt: null, rawSettings: {} },
      warnings: [],
    }),
  });
}

function createSuspendingThenTextModel(toolName: string, texts: string[]) {
  let call = 0;
  return new MockLanguageModelV2({
    doStream: async () => {
      call++;
      const chunks =
        call === 1
          ? [
              { type: 'stream-start' as const, warnings: [] },
              {
                type: 'response-metadata' as const,
                id: 'id-1',
                modelId: 'mock-model-id',
                timestamp: new Date(0),
              },
              {
                type: 'tool-call' as const,
                toolCallType: 'function' as const,
                toolCallId: 'call-1',
                toolName,
                input: JSON.stringify({ action: 'continue' }),
                providerExecuted: false,
              },
              {
                type: 'finish' as const,
                finishReason: 'tool-calls' as const,
                usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
              },
            ]
          : (() => {
              const text = texts[call - 2];
              if (text === undefined) throw new Error(`Unexpected model call ${call}`);
              return [
                { type: 'stream-start' as const, warnings: [] },
                {
                  type: 'response-metadata' as const,
                  id: `id-${call}`,
                  modelId: 'mock-model-id',
                  timestamp: new Date(0),
                },
                { type: 'text-start' as const, id: `text-${call}` },
                { type: 'text-delta' as const, id: `text-${call}`, delta: text },
                { type: 'text-end' as const, id: `text-${call}` },
                {
                  type: 'finish' as const,
                  finishReason: 'stop' as const,
                  usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
                },
              ];
            })();
      return {
        stream: convertArrayToReadableStream(chunks),
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
      };
    },
  });
}

async function drain(stream: ReadableStream<any>) {
  const chunks: any[] = [];
  const reader = stream.getReader();
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
  }
  return chunks;
}

class RetainingPubSub extends PubSub {
  readonly history = new Map<string, Event[]>();
  readonly subscribers = new Map<string, Set<EventCallback>>();

  async publish(topic: string, event: Omit<Event, 'id' | 'createdAt'>): Promise<void> {
    const retained = { ...event, id: crypto.randomUUID(), createdAt: new Date() };
    const history = this.history.get(topic) ?? [];
    history.push(retained);
    this.history.set(topic, history);

    for (const subscriber of this.subscribers.get(topic) ?? []) {
      await subscriber(retained, async () => {});
    }
  }

  async subscribe(topic: string, cb: EventCallback, options?: SubscribeOptions): Promise<void> {
    if (options?.startFrom !== 'latest') {
      for (const event of this.history.get(topic) ?? []) {
        await cb(event, async () => {});
      }
    }

    const subscribers = this.subscribers.get(topic) ?? new Set<EventCallback>();
    subscribers.add(cb);
    this.subscribers.set(topic, subscribers);
  }

  async unsubscribe(topic: string, cb: EventCallback): Promise<void> {
    this.subscribers.get(topic)?.delete(cb);
  }

  async flush(): Promise<void> {}
}

async function seedSuspendedRun(
  store: InMemoryStore,
  runId: string,
  agentId: string,
  memory: { threadId: string; resourceId: string },
  status: WorkflowRunState['status'] = 'suspended',
  optionsOrPrompt: SerializableDurableOptions | string = {},
) {
  const prompt = typeof optionsOrPrompt === 'string' ? optionsOrPrompt : undefined;
  const options: SerializableDurableOptions = typeof optionsOrPrompt === 'string' ? {} : optionsOrPrompt;
  const messageList = new MessageList(memory);
  if (prompt) messageList.add({ role: 'user', content: prompt }, 'input');
  const workflows = (await store.getStore('workflows'))!;
  const snapshot = {
    runId,
    status,
    value: {},
    context: {
      input: {
        __workflowKind: 'durable-agent',
        runId,
        runtimeBindingId: `binding-${runId}`,
        runtimeResolution: 'registry-required',
        agentId,
        agentName: agentId,
        messageListState: messageList.serialize(),
        toolsMetadata: [],
        modelConfig: serializeModelConfig(createTextModel('Unused') as any),
        runtimeBindings: {},
        options,
        requestContextEntries: { tenantId: 'tenant-1' },
        state: memory,
        messageId: `message-${runId}`,
      },
    },
    activePaths: [],
    activeStepsPath: {},
    suspendedPaths: {},
    resumeLabels: {},
    serializedStepGraph: [],
    waitingPaths: {},
    timestamp: Date.now(),
  } as WorkflowRunState;
  for (const workflowName of [DurableStepIds.AGENTIC_LOOP, DurableStepIds.AGENTIC_EXECUTION]) {
    await workflows.persistWorkflowSnapshot({
      workflowName,
      runId,
      resourceId: memory.resourceId,
      snapshot,
    });
  }
}

// ============================================================================
// Resume API Tests
// ============================================================================

// PF-1875 (PF-5928 decision, option a): the fork refuses memory-backed cold recovery because request-local processor state is not persisted.
const PROCESSOR_STATE_UNRECOVERABLE = {
  id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE',
  message: expect.stringContaining('because request-local processor state was not persisted'),
};

describe('Resume API', () => {
  let pubsub: EventEmitterPubSub;

  beforeEach(() => {
    pubsub = new EventEmitterPubSub();
  });

  afterEach(async () => {
    await pubsub.close();
  });

  describe('DurableAgent.resume()', () => {
    it('should have resume method available', () => {
      const mockModel = createTextModel('Hello');

      const baseAgent = new Agent({
        id: 'resume-test-agent',
        name: 'Resume Test Agent',
        instructions: 'Test resume',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      expect(typeof durableAgent.resume).toBe('function');
    });

    it('should accept runId and resumeData', async () => {
      const mockModel = createTextModel('Resumed!');

      const baseAgent = new Agent({
        id: 'resume-data-agent',
        name: 'Resume Data Agent',
        instructions: 'Test resume with data',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      // First, prepare a run
      const { runId } = await durableAgent.prepare('Start something');

      // Resume should accept runId and data
      const result = await durableAgent.resume(runId, { approved: true });

      expect(result.runId).toBe(runId);
      expect(typeof result.cleanup).toBe('function');
      result.cleanup();
    });

    it('rejects hook overrides on resume before touching the persisted run', async () => {
      const beforeToolCall = vi.fn();
      const baseAgent = new Agent({
        id: 'resume-hook-override-agent',
        name: 'Resume Hook Override Agent',
        instructions: 'Test resume hook rejection',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      await expect(
        durableAgent.resume('missing-hook-run', { approved: true }, {
          hooks: { beforeToolCall },
        } as any),
      ).rejects.toMatchObject({ id: 'DURABLE_AGENT_RESUME_TOOL_HOOKS_UNSUPPORTED' });
      expect(beforeToolCall).not.toHaveBeenCalled();
    });

    it('rejects hook overrides routed through resumeStream', async () => {
      const afterToolCall = vi.fn();
      const baseAgent = new Agent({
        id: 'resume-stream-hook-override-agent',
        name: 'Resume Stream Hook Override Agent',
        instructions: 'Test resumeStream hook rejection',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      await expect(
        durableAgent.resumeStream({ approved: true }, { runId: 'missing-hook-run', hooks: { afterToolCall } } as any),
      ).rejects.toMatchObject({ id: 'DURABLE_AGENT_RESUME_TOOL_HOOKS_UNSUPPORTED' });
      expect(afterToolCall).not.toHaveBeenCalled();
    });

    it('prepare() honors a caller-provided runId so resume(runId) can find the run', async () => {
      // Regression: prepare() previously dropped options.runId when calling
      // prepareForDurableExecution (unlike stream()), so it registered a random
      // id. That breaks rehydrating a persisted, suspended run in a fresh
      // process: resume(runId) couldn't find the registry entry prepare() built.
      const mockModel = createTextModel('Prepared!');

      const baseAgent = new Agent({
        id: 'prepare-runid-agent',
        name: 'Prepare RunId Agent',
        instructions: 'Test prepare honors runId',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      const requestedRunId = 'fixed-run-id-aaaaaaaa';
      const prep = await durableAgent.prepare('Start something', { runId: requestedRunId });

      // prepare() must register the run under the requested id, not a random one.
      expect(prep.runId).toBe(requestedRunId);

      // ...so a follow-up resume(requestedRunId) finds the registry entry.
      const result = await durableAgent.resume(requestedRunId, { approved: true });
      expect(result.runId).toBe(requestedRunId);
      result.cleanup();
    });

    it('rehydrates a missing run registry entry before resuming', async () => {
      const mockModel = createTextModel('Resumed!');
      const store = new InMemoryStore();

      const baseAgent = new Agent({
        id: 'cold-resume-agent',
        name: 'Cold Resume Agent',
        instructions: 'Test cold resume rehydration',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      void new Mastra({ agents: { coldResumeAgent: durableAgent }, storage: store, logger: false });
      const runId = 'cold-resume-run-aaaaaaaa';
      await seedSuspendedRun(store, runId, durableAgent.id, {
        threadId: 'cold-thread',
        resourceId: 'cold-resource',
      });
      const prepareSpy = vi.spyOn(durableAgent, 'prepare');

      const result = await durableAgent.resume(
        runId,
        { approved: true },
        {
          memory: { thread: 'cold-thread', resource: 'cold-resource' },
        },
      );

      expect(prepareSpy).not.toHaveBeenCalled();
      expect(durableAgent.runRegistry.has(runId)).toBe(true);
      expect(durableAgent.runRegistry.get(runId)?.requestContext?.get('tenantId')).toBe('tenant-1');
      expect(result.runId).toBe(runId);
      expect(result.threadId).toBe('cold-thread');
      expect(result.resourceId).toBe('cold-resource');
      result.cleanup();
    });

    it('cold resume authorizes and prepares with the defaults-resolved request context when the caller supplies none', async () => {
      const mockModel = createTextModel('Resumed!');
      const store = new InMemoryStore();
      const defaultsContext = new RequestContext();
      defaultsContext.set('defaultsFlag', 'from-defaults');
      const defaultOptions = vi.fn(() => ({ requestContext: defaultsContext }));

      const baseAgent = new Agent({
        id: 'cold-defaults-ctx-agent',
        name: 'Cold Defaults Ctx Agent',
        instructions: 'Test cold resume with defaults-supplied request context',
        model: mockModel as LanguageModelV2,
        defaultOptions,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      void new Mastra({ agents: { coldDefaultsCtxAgent: durableAgent }, storage: store, logger: false });
      const runId = 'cold-defaults-ctx-run';
      await seedSuspendedRun(store, runId, durableAgent.id, {
        threadId: 'cd-thread',
        resourceId: 'cd-resource',
      });
      const preflightSpy = vi.spyOn(baseAgent, '__assertAgentResumePreflight');

      const result = await durableAgent.resume(
        runId,
        { approved: true },
        {
          memory: { thread: 'cd-thread', resource: 'cd-resource' },
        },
      );

      // No registry entry existed (process-restart cold resume) and the
      // caller passed no requestContext — the resume-lane preflights
      // (principal fail-closed check, then full authorization) must run with
      // the context the resolved dynamic defaults supplied, not an empty one.
      expect(preflightSpy.mock.calls.length).toBeGreaterThanOrEqual(2);
      const principalCall = preflightSpy.mock.calls[0]![0] as { requestContext?: RequestContext };
      const authorizeCall = preflightSpy.mock.calls[1]![0] as { requestContext?: RequestContext };
      expect(principalCall.requestContext?.get('defaultsFlag')).toBe('from-defaults');
      expect(authorizeCall.requestContext?.get('defaultsFlag')).toBe('from-defaults');
      // Rehydration itself still preflights with the persisted+caller merged
      // context — the persisted entries, not the defaults, describe the run.
      const rehydrationCall = preflightSpy.mock.calls[2]?.[0] as { requestContext?: RequestContext } | undefined;
      expect(rehydrationCall?.requestContext?.get('tenantId')).toBe('tenant-1');

      expect(result.runId).toBe(runId);
      expect(result.threadId).toBe('cd-thread');
      expect(result.resourceId).toBe('cd-resource');
      result.cleanup();
    });

    it('rejects a persisted run that is not suspended before rehydrating', async () => {
      const store = new InMemoryStore();
      const baseAgent = new Agent({
        id: 'completed-cold-resume-agent',
        name: 'Completed Cold Resume Agent',
        instructions: 'Test completed cold resume behavior',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      void new Mastra({ agents: { completedColdResumeAgent: durableAgent }, storage: store, logger: false });
      const runId = 'completed-cold-run';
      await seedSuspendedRun(
        store,
        runId,
        durableAgent.id,
        { threadId: 'completed-thread', resourceId: 'completed-resource' },
        'success',
      );
      const prepareSpy = vi.spyOn(durableAgent, 'prepare');

      await expect(
        durableAgent.resume(
          runId,
          { approved: true },
          {
            memory: { thread: 'completed-thread', resource: 'completed-resource' },
          },
        ),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_RUN_NOT_SUSPENDED', details: { status: 'success' } });
      expect(prepareSpy).not.toHaveBeenCalled();
      expect(durableAgent.runRegistry.has(runId)).toBe(false);
    });

    it('fails closed before cold resume when per-execution tool hooks cannot be reconstructed', async () => {
      const store = new InMemoryStore();
      const baseAgent = new Agent({
        id: 'cold-hook-policy-agent',
        name: 'Cold Hook Policy Agent',
        instructions: 'Test cold hook policy behavior',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      void new Mastra({ agents: { coldHookPolicyAgent: durableAgent }, storage: store, logger: false });
      const runId = 'cold-hook-policy-run';
      await seedSuspendedRun(
        store,
        runId,
        durableAgent.id,
        { threadId: 'cold-hook-thread', resourceId: 'cold-hook-resource' },
        'suspended',
        {
          toolHookPolicy: {
            kind: 'run-registry',
            id: 'process-local-policy',
            beforeToolCall: false,
            afterToolCall: true,
          },
        },
      );
      const getTools = vi.spyOn(baseAgent, 'getToolsForExecution');

      await expect(
        durableAgent.resume(
          runId,
          { approved: true },
          {
            memory: { thread: 'cold-hook-thread', resource: 'cold-hook-resource' },
          },
        ),
      ).rejects.toMatchObject({ id: 'DURABLE_AGENT_TOOL_HOOK_POLICY_UNAVAILABLE' });
      expect(getTools).not.toHaveBeenCalled();
      expect(durableAgent.runRegistry.has(runId)).toBe(false);
    });

    it('keeps the missing-run error when no persisted snapshot exists', async () => {
      const baseAgent = new Agent({
        id: 'missing-cold-resume-agent',
        name: 'Missing Cold Resume Agent',
        instructions: 'Test missing cold resume behavior',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      void new Mastra({
        agents: { missingColdResumeAgent: durableAgent },
        storage: new InMemoryStore(),
        logger: false,
      });

      await expect(durableAgent.resume('missing-cold-run', { approved: true })).rejects.toMatchObject({
        id: 'DURABLE_AGENT_RESUME_SNAPSHOT_NOT_FOUND',
      });
    });

    it('does not rehydrate a persisted run owned by another agent', async () => {
      const store = new InMemoryStore();
      const baseAgent = new Agent({
        id: 'snapshot-owner-agent',
        name: 'Snapshot Owner Agent',
        instructions: 'Test snapshot ownership',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      void new Mastra({ agents: { snapshotOwnerAgent: durableAgent }, storage: store, logger: false });
      const runId = 'foreign-cold-run';
      await seedSuspendedRun(store, runId, 'different-agent', {
        threadId: 'foreign-thread',
        resourceId: 'foreign-resource',
      });

      await expect(
        durableAgent.resume(
          runId,
          { approved: true },
          {
            memory: { thread: 'foreign-thread', resource: 'foreign-resource' },
          },
        ),
      ).rejects.toMatchObject({ id: 'DURABLE_AGENT_RESUME_AGENT_MISMATCH' });
      expect(durableAgent.runRegistry.has(runId)).toBe(false);
    });

    it('does not re-prepare a warm run before resuming', async () => {
      const mockModel = createTextModel('Resumed!');

      const baseAgent = new Agent({
        id: 'warm-resume-agent',
        name: 'Warm Resume Agent',
        instructions: 'Test warm resume behavior',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const { runId } = await durableAgent.prepare('Start something');
      const prepareSpy = vi.spyOn(durableAgent, 'prepare');

      const result = await durableAgent.resume(runId, { approved: true });

      expect(prepareSpy).not.toHaveBeenCalled();
      expect(result.runId).toBe(runId);
      result.cleanup();
    });

    it('does not let a stale resume mutate a run id rebound during the replay-offset read', async () => {
      const baseAgent = new Agent({
        id: 'resume-offset-race-agent',
        name: 'Resume Offset Race Agent',
        instructions: 'Test resume binding fences',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const runId = 'resume-offset-rebound-run';
      const first = await durableAgent.prepare('first', { runId });
      const streamTopic = `agent.stream.${runId}`;
      const activePubsub = durableAgent.pubsub;
      const originalGetHistory = activePubsub.getHistory.bind(activePubsub);
      let markOffsetReadStarted!: () => void;
      const offsetReadStarted = new Promise<void>(resolve => {
        markOffsetReadStarted = resolve;
      });
      let releaseOffsetRead!: (events: Event[]) => void;
      const offsetReadGate = new Promise<Event[]>(resolve => {
        releaseOffsetRead = resolve;
      });
      const getHistory = vi.spyOn(activePubsub, 'getHistory').mockImplementation(async (topic, offset) => {
        if (topic === streamTopic) {
          markOffsetReadStarted();
          return offsetReadGate;
        }
        return originalGetHistory(topic, offset);
      });
      let secondBindingId: string | undefined;

      try {
        const staleResume = durableAgent.resumeStream({ approved: true }, { runId });
        await offsetReadStarted;

        durableAgent.runRegistry.cleanupBound(runId, first.workflowInput.runtimeBindingId!);
        globalRunRegistry.delete(runId);
        const second = await durableAgent.prepare('second', { runId });
        secondBindingId = second.workflowInput.runtimeBindingId;
        const newerEntry = globalRunRegistry.get(runId)!;
        const newerController = new AbortController();
        const newerAgentSpan = { id: 'newer-agent-span' } as any;
        const newerModelSpan = { id: 'newer-model-span' } as any;
        newerEntry.abortController = newerController;
        newerEntry.abortSignal = newerController.signal;
        newerEntry.resumeAgentSpan = newerAgentSpan;
        newerEntry.resumeModelSpan = newerModelSpan;

        releaseOffsetRead([]);

        await expect(staleResume).rejects.toMatchObject({ id: 'DURABLE_AGENT_RUN_ID_CONFLICT' });
        expect(newerEntry.abortController).toBe(newerController);
        expect(newerEntry.abortSignal).toBe(newerController.signal);
        expect(newerEntry.resumeAgentSpan).toBe(newerAgentSpan);
        expect(newerEntry.resumeModelSpan).toBe(newerModelSpan);
        expect(newerEntry.workflowExecution).toBeUndefined();
        expect(globalRunRegistry.get(runId)?.runtimeBindingId).toBe(secondBindingId);
      } finally {
        releaseOffsetRead([]);
        getHistory.mockRestore();
        if (secondBindingId) durableAgent.runRegistry.cleanupBound(runId, secondBindingId);
        globalRunRegistry.delete(runId);
      }
    });

    it('reports a warm resume that lost the race as AGENT_RESUME_ALREADY_CLAIMED', async () => {
      const baseAgent = new Agent({
        id: 'lost-race-resume-agent',
        name: 'Lost Race Resume Agent',
        instructions: 'Test lost resume race',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const { runId } = await durableAgent.prepare('Start something');

      // The run was suspended when this resume claimed it, but a concurrent resume ran it
      // first, so the workflow rejects with WORKFLOW_RUN_NOT_SUSPENDED.
      const workflow = durableAgent.getWorkflow();
      const createRun = workflow.createRun.bind(workflow);
      const resumeError = new MastraError({
        id: 'WORKFLOW_RUN_NOT_SUSPENDED',
        domain: ErrorDomain.MASTRA_WORKFLOW,
        category: ErrorCategory.USER,
        text: 'This workflow run was not suspended',
      });
      vi.spyOn(workflow, 'createRun').mockImplementation(async (...args) => {
        const run = await createRun(...args);
        vi.spyOn(run, 'resume').mockRejectedValue(resumeError);
        return run;
      });
      const onError = vi.fn();

      const result = await durableAgent.resume(runId, { approved: true }, { onError });
      const chunks: any[] = [];
      for await (const chunk of result.fullStream) chunks.push(chunk);
      result.cleanup();

      const errorChunk = chunks.find(chunk => chunk.type === 'error');
      expect(errorChunk?.payload?.error).toMatchObject({ id: 'AGENT_RESUME_ALREADY_CLAIMED' });
    });

    it('forwards approval execution options into the durable resume path', async () => {
      const baseAgent = new Agent({
        id: 'approval-options-agent',
        name: 'Approval Options Agent',
        instructions: 'Test approval option forwarding',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const output = { marker: 'output' };
      const resumeSpy = vi.spyOn(durableAgent, 'resume').mockResolvedValue({ output } as any);
      const memory = { thread: 'approval-thread', resource: 'approval-resource' };

      const result = await durableAgent.approveToolCall({ runId: 'approval-run', memory });

      expect(result).toBe(output);
      expect(resumeSpy).toHaveBeenCalledWith('approval-run', { approved: true }, expect.objectContaining({ memory }));
    });

    it('forwards decline execution options into the durable resume path', async () => {
      const baseAgent = new Agent({
        id: 'decline-options-agent',
        name: 'Decline Options Agent',
        instructions: 'Test decline option forwarding',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const output = { marker: 'declined-output' };
      const resumeSpy = vi.spyOn(durableAgent, 'resume').mockResolvedValue({ output } as any);
      const memory = { thread: 'decline-thread', resource: 'decline-resource' };

      const result = await durableAgent.declineToolCall({ runId: 'decline-run', memory });

      expect(result).toBe(output);
      expect(resumeSpy).toHaveBeenCalledWith('decline-run', { approved: false }, expect.objectContaining({ memory }));
    });

    it.each([
      // PF-5928 adaptation (fork PF-1703, listed under PF-6047): custom resumeData for an
      // approval-gated call may only carry the approval decision fields (reason, message,
      // editedArgs), so these merges use an allowlisted `message` instead of upstream's free `note`.
      {
        name: 'merges an approval into custom data for an approval suspension',
        approved: true,
        resumeData: { message: 'hello' },
        requiresApproval: true,
        expectedResumeData: { approved: true, message: 'hello' },
      },
      {
        name: 'keeps the decline decision authoritative when merging context into custom data',
        approved: false,
        declineContext: { reason: 'not allowed', approved: true } as { reason: string },
        resumeData: { message: 'hello' },
        requiresApproval: true,
        expectedResumeData: { approved: false, reason: 'not allowed', message: 'hello' },
      },
      {
        name: 'leaves custom data unchanged for an ordinary tool suspension',
        approved: true,
        resumeData: { note: 'hello' },
        requiresApproval: false,
        expectedResumeData: { note: 'hello' },
      },
      {
        name: 'keeps the decline decision authoritative without custom data',
        approved: false,
        declineContext: { reason: 'not allowed', approved: true } as { reason: string },
        resumeData: undefined,
        requiresApproval: true,
        expectedResumeData: { approved: false, reason: 'not allowed' },
      },
    ])('$name', async ({ approved, declineContext, resumeData, requiresApproval, expectedResumeData }) => {
      const baseAgent = new Agent({
        id: 'stored-approval-options-agent',
        name: 'Stored Approval Options Agent',
        instructions: 'Test stored approval option forwarding',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const runId = 'stored-approval-run';
      const toolCallId = 'stored-tool-call';
      const memory = { thread: 'stored-approval-thread', resource: 'stored-approval-resource' };
      const output = { marker: 'stored-approval-output' };
      const resumeSpy = vi.spyOn(durableAgent, 'resume').mockResolvedValue({ output } as any);
      const listSuspendedRunsSpy = vi.spyOn(durableAgent, 'listSuspendedRuns').mockResolvedValue({
        runs: [
          {
            runId,
            status: 'suspended',
            threadId: memory.thread,
            resourceId: memory.resource,
            suspendedAt: new Date(0),
            toolCalls: [{ toolCallId, requiresApproval }],
          },
        ],
        total: 1,
      });

      const result = await durableAgent.sendToolApproval({
        threadId: memory.thread,
        resourceId: memory.resource,
        toolCallId,
        approved,
        declineContext,
        resumeData,
        memory,
      });

      expect(listSuspendedRunsSpy).toHaveBeenCalledWith({
        threadId: memory.thread,
        resourceId: memory.resource,
      });
      expect(result).toEqual({ accepted: true, runId, toolCallId });
      expect(resumeSpy).toHaveBeenCalledWith(runId, expectedResumeData, expect.objectContaining({ memory }));
    });

    it('rejects custom data that cannot carry an approval decision', async () => {
      const baseAgent = new Agent({
        id: 'invalid-approval-data-agent',
        name: 'Invalid Approval Data Agent',
        instructions: 'Test invalid approval data rejection',
        model: createTextModel('Unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const resumeSpy = vi.spyOn(durableAgent, 'resume').mockResolvedValue({ output: undefined } as any);
      vi.spyOn(durableAgent, 'listSuspendedRuns').mockResolvedValue({
        runs: [
          {
            runId: 'invalid-approval-run',
            status: 'suspended',
            threadId: 'invalid-approval-thread',
            resourceId: 'invalid-approval-resource',
            suspendedAt: new Date(0),
            toolCalls: [{ toolCallId: 'invalid-approval-tool-call', requiresApproval: true }],
          },
        ],
        total: 1,
      });

      await expect(
        durableAgent.sendToolApproval({
          threadId: 'invalid-approval-thread',
          resourceId: 'invalid-approval-resource',
          toolCallId: 'invalid-approval-tool-call',
          approved: true,
          resumeData: 'hello',
        }),
      ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_INVALID_RESUME_DATA' });
      expect(resumeSpy).not.toHaveBeenCalled();
    });

    it('should preserve threadId and resourceId from prepare through resume', async () => {
      const mockModel = createTextModel('Done');

      const baseAgent = new Agent({
        id: 'context-resume-agent',
        name: 'Context Resume Agent',
        instructions: 'Test context preservation',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      // Prepare with memory context
      const { runId, threadId, resourceId } = await durableAgent.prepare('Initial', {
        memory: {
          thread: 'thread-123',
          resource: 'resource-456',
        },
      });

      expect(threadId).toBe('thread-123');
      expect(resourceId).toBe('resource-456');

      // Resume should preserve the same context from registry
      const result = await durableAgent.resume(runId, { data: 'test' });

      expect(result.threadId).toBe('thread-123');
      expect(result.resourceId).toBe('resource-456');
      result.cleanup();
    });

    it('accepts untilIdle: true and returns a DurableAgentStreamResult', async () => {
      // No memory + no bgManager — the idle-loop wrapper short-circuits to
      // firstTurn (agent.resume) directly, so this exercises the resume-side
      // delegate without needing a real suspend/resume cycle.
      const mockModel = createTextModel('Resumed!');

      const baseAgent = new Agent({
        id: 'resume-untilidle-agent',
        name: 'Resume UntilIdle Agent',
        instructions: 'Test resume untilIdle',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const { runId } = await durableAgent.prepare('Start');

      const result = await durableAgent.resume(runId, { approved: true }, { untilIdle: true });

      expect(result.runId).toBe(runId);
      expect(typeof result.cleanup).toBe('function');
      expect(typeof result.abort).toBe('function');
      result.cleanup();
    });

    it('accepts untilIdle as { maxIdleMs } and returns a DurableAgentStreamResult', async () => {
      const mockModel = createTextModel('Resumed!');

      const baseAgent = new Agent({
        id: 'resume-untilidle-ms-agent',
        name: 'Resume UntilIdle MaxIdleMs Agent',
        instructions: 'Test resume untilIdle maxIdleMs',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const { runId } = await durableAgent.prepare('Start');

      const result = await durableAgent.resume(runId, { approved: true }, { untilIdle: { maxIdleMs: 30_000 } });

      expect(result.runId).toBe(runId);
      expect(typeof result.cleanup).toBe('function');
      result.cleanup();
    });
  });

  describe('createDurableAgent resume()', () => {
    it('should have resume method on DurableAgent from factory', () => {
      const mockModel = createTextModel('Hello');

      const baseAgent = new Agent({
        id: 'test-agent',
        name: 'Test Agent',
        instructions: 'Test',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent });

      expect(typeof durableAgent.resume).toBe('function');
    });

    it('should return stream result from resume', async () => {
      const mockModel = createTextModel('Resumed successfully');
      const testPubsub = new EventEmitterPubSub();

      const baseAgent = new Agent({
        id: 'factory-resume-agent',
        name: 'Factory Resume Agent',
        instructions: 'Test factory resume',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({
        agent: baseAgent,
        pubsub: testPubsub,
      });

      const { runId } = await durableAgent.prepare('Hello');

      const result = await durableAgent.resume(runId, { action: 'continue' });

      expect(result.runId).toBe(runId);
      expect(result.output).toBeDefined();
      expect(typeof result.cleanup).toBe('function');
      result.cleanup();
      await testPubsub.close();
    });
  });
});

describe('Resume with CachingPubSub Event Replay', () => {
  let cache: InMemoryServerCache;
  let innerPubsub: EventEmitterPubSub;
  let cachingPubsub: CachingPubSub;

  beforeEach(() => {
    cache = new InMemoryServerCache();
    innerPubsub = new EventEmitterPubSub();
    cachingPubsub = new CachingPubSub(innerPubsub, cache);
  });

  afterEach(async () => {
    await innerPubsub.close();
  });

  it('should replay cached events on resume subscription', async () => {
    const mockModel = createSuspendingToolModel('approvalTool', { action: 'delete' });

    const approvalTool = createTool({
      id: 'approvalTool',
      description: 'A tool requiring approval',
      inputSchema: z.object({ action: z.string() }),
      suspendSchema: z.object({ reason: z.string() }),
      resumeSchema: z.object({ approved: z.boolean() }),
      execute: async (input, context) => {
        if (!context?.agent?.resumeData) {
          return context?.agent?.suspend?.({ reason: `Approve ${input.action}?` });
        }
        return { completed: true };
      },
    });

    const baseAgent = new Agent({
      id: 'replay-resume-agent',
      name: 'Replay Resume Agent',
      instructions: 'Test replay on resume',
      model: mockModel as LanguageModelV2,
      tools: { approvalTool },
    });

    const durableAgent = createDurableAgent({
      agent: baseAgent,
      pubsub: cachingPubsub,
    });

    // Start streaming - this will emit some events before suspending
    const { runId, cleanup: initialCleanup } = await durableAgent.stream('Delete the file');

    // Wait a bit for events to be cached
    await new Promise(resolve => setTimeout(resolve, 50));

    // Verify events were cached - use the correct topic format.
    // Read history before cleanup: the agent now reuses this CachingPubSub
    // instance, so cleanup clears this topic's cached history.
    const topic = `agent.stream.${runId}`;
    const cachedEvents = await cachingPubsub.getHistory(topic);
    // Events should be cached (at least the start event)
    expect(cachedEvents.length).toBeGreaterThan(0);

    // Disconnect (cleanup)
    initialCleanup();
  });

  it('resumes after cached history and streams an autonomous continuation exactly once', async () => {
    const store = new InMemoryStore();
    const approvalTool = createTool({
      id: 'approvalTool',
      description: 'A tool requiring approval',
      inputSchema: z.object({ action: z.string() }),
      suspendSchema: z.object({ reason: z.string() }),
      resumeSchema: z.object({ approved: z.boolean() }),
      execute: async (input, context) => {
        if (!context?.agent?.resumeData) {
          return context?.agent?.suspend?.({ reason: `Approve ${input.action}?` });
        }
        return { completed: true };
      },
    });
    const model = createSuspendingThenTextModel('approvalTool', ['resumed response', 'continuation response']);
    const baseAgent = new Agent({
      id: 'resume-until-idle-agent',
      name: 'Resume Until Idle Agent',
      instructions: 'Test resume until idle stream boundaries',
      model: model as LanguageModelV2,
      memory: new MockMemory(),
      tools: { approvalTool },
    });
    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub: cachingPubsub });
    const mastra = new Mastra({
      agents: { resumeUntilIdleAgent: durableAgent },
      storage: store,
      logger: false,
      backgroundTasks: { enabled: true },
    });
    const runId = 'resume-until-idle-run';
    const threadId = 'resume-until-idle-thread';
    const resourceId = 'resume-until-idle-resource';
    const initial = await durableAgent.stream('Start', {
      runId,
      memory: { thread: threadId, resource: resourceId },
      closeOnSuspend: true,
    });
    const retainedChunks = await drain(initial.fullStream);
    expect(retainedChunks.some(chunk => chunk.type === 'tool-call')).toBe(true);

    const streamSpy = vi.spyOn(durableAgent, 'stream');
    const result = await durableAgent.resume(runId, { approved: true }, { untilIdle: true });
    const chunksPromise = drain(result.fullStream);
    const bgManager = mastra.backgroundTaskManager!;
    const publishEvent = async (type: string) => {
      await (bgManager as any).publishLifecycleEvent(type, {
        id: 'resume-task',
        toolName: 'dummy',
        toolCallId: 'resume-task',
        runId: 'background-run',
        agentId: durableAgent.id,
        threadId,
        resourceId,
        status: type.split('.')[1],
        result: {},
        retryCount: 0,
        maxRetries: 0,
        timeoutMs: 1000,
        createdAt: new Date(),
        args: {},
      });
    };

    await publishEvent('task.running');
    await new Promise(resolve => setTimeout(resolve, 50));
    await publishEvent('task.completed');

    const chunks = await chunksPromise;
    const texts = chunks.filter(chunk => chunk.type === 'text-delta').map(chunk => chunk.payload.text);
    expect(texts).toEqual(['resumed response', 'continuation response']);
    expect(chunks.some(chunk => chunk.type === 'tool-call')).toBe(false);
    expect(chunks.filter(chunk => chunk.type === 'finish')).toHaveLength(2);
    expect(result.runId).toBe(runId);
    expect(streamSpy).toHaveBeenCalledOnce();
    expect(streamSpy.mock.calls[0]?.[1]).not.toHaveProperty('runId');

    result.cleanup();
    await mastra.backgroundTaskManager?.shutdown();
  });

  it('should deliver resumed output without replaying retained events when cached history is unavailable', async () => {
    const storage = new InMemoryStore();
    const memoryStorage = new InMemoryStore();
    const transport = new RetainingPubSub();
    const memory = { thread: 'cache-miss-thread', resource: 'cache-miss-resource' };

    const buildAgent = (seenText: string[]) => {
      const tool = createTool({
        id: 'approvalTool',
        description: 'Wait for approval',
        inputSchema: z.object({ action: z.string() }),
        suspendSchema: z.object({ reason: z.string() }),
        resumeSchema: z.object({ approved: z.boolean() }),
        execute: async (input, context) => {
          if (!context?.agent?.resumeData) {
            return context?.agent?.suspend?.({ reason: `Approve ${input.action}?` });
          }
          return { completed: true };
        },
      });
      const model = new MockLanguageModelV2({
        doStream: async ({ prompt }) =>
          JSON.stringify(prompt).includes('"type":"tool-result"')
            ? createTextModel('Resumed').doStream({ prompt } as any)
            : createSuspendingToolModel('approvalTool', { action: 'delete' }).doStream({ prompt } as any),
      });
      const agent = new Agent({
        id: 'cache-miss-resume-agent',
        name: 'Cache Miss Resume Agent',
        instructions: 'Use the tool, then answer.',
        model: model as LanguageModelV2,
        memory: new MockMemory({ storage: memoryStorage }),
        tools: { approvalTool: tool },
        outputProcessors: [
          {
            id: 'record-resumed-text',
            processOutputStream: async ({ part }: any) => {
              if (part.type === 'text-delta') seenText.push(part.payload?.text ?? part.delta ?? '');
              return part;
            },
          },
        ],
      });
      const pubsub = new CachingPubSub(transport, new InMemoryServerCache());
      const durableAgent = createDurableAgent({ agent, pubsub });
      new Mastra({ agents: { cacheMissResumeAgent: durableAgent }, storage, logger: false });
      return durableAgent;
    };

    const firstProcessText: string[] = [];
    const firstProcess = buildAgent(firstProcessText);
    const started = await firstProcess.stream('Delete the file', { memory, closeOnSuspend: true });
    for await (const _chunk of started.fullStream) void _chunk;

    const workflows = (await storage.getStore('workflows'))!;
    await vi.waitFor(async () => {
      const persisted = await workflows.getWorkflowRunById({
        runId: started.runId,
        workflowName: DurableStepIds.AGENTIC_LOOP,
      });
      const snapshot = typeof persisted?.snapshot === 'string' ? JSON.parse(persisted.snapshot) : persisted?.snapshot;
      expect(snapshot?.status).toBe('suspended');
    });

    await transport.publish(AGENT_STREAM_TOPIC(started.runId), {
      type: AgentStreamEventTypes.CHUNK,
      runId: started.runId,
      data: { type: 'text-delta', payload: { id: 'stale', text: 'STALE' } },
    });

    globalRunRegistry.clear();
    const resumedText: string[] = [];
    const secondProcess = buildAgent(resumedText);
    // PF-1875 (PF-5928 decision, option a): the fork refuses memory-backed cold recovery because request-local processor state is not persisted.
    await expect(
      secondProcess.resumeStream({ approved: true }, { runId: started.runId, toolCallId: 'call-1', memory }),
    ).rejects.toMatchObject(PROCESSOR_STATE_UNRECOVERABLE);
    expect(resumedText).not.toContain('STALE');
  });

  it('closes a closeOnSuspend stream only after the suspended snapshot is persisted (issue #26454)', async () => {
    const storage = new InMemoryStore();
    const memory = { thread: 'persist-order-thread', resource: 'persist-order-resource' };
    const workflows = (await storage.getStore('workflows'))!;
    // Delay the suspended snapshot write so the SUSPENDED event (published
    // from inside the tool-call step) reliably arrives before persistence.
    const originalPersist = workflows.persistWorkflowSnapshot.bind(workflows);
    vi.spyOn(workflows, 'persistWorkflowSnapshot').mockImplementation(async args => {
      if ((args.snapshot as WorkflowRunState | undefined)?.status === 'suspended') {
        await new Promise(resolve => setTimeout(resolve, 300));
      }
      return originalPersist(args);
    });
    // Storage v2 stores a status in the run's header.
    for (const method of [
      'appendWorkflowRunEntries',
      'writeWorkflowRunCheckpoint',
      'updateWorkflowRunHeader',
    ] as const) {
      const write = (workflows[method] as (args: any) => Promise<unknown>).bind(workflows);
      (workflows[method] as (args: any) => Promise<unknown>) = async args => {
        const status = method === 'updateWorkflowRunHeader' ? args.opts?.status : args.header?.status;
        if (status === 'suspended') await new Promise(resolve => setTimeout(resolve, 300));
        return write(args);
      };
    }

    const tool = createTool({
      id: 'approvalTool',
      description: 'Wait for approval',
      inputSchema: z.object({ action: z.string() }),
      suspendSchema: z.object({ reason: z.string() }),
      resumeSchema: z.object({ approved: z.boolean() }),
      execute: async (input, context) => {
        if (!context?.agent?.resumeData) {
          return context?.agent?.suspend?.({ reason: `Approve ${input.action}?` });
        }
        return { completed: true };
      },
    });
    const model = new MockLanguageModelV2({
      doStream: async ({ prompt }) =>
        JSON.stringify(prompt).includes('"type":"tool-result"')
          ? createTextModel('Resumed').doStream({ prompt } as any)
          : createSuspendingToolModel('approvalTool', { action: 'delete' }).doStream({ prompt } as any),
    });
    const agent = new Agent({
      id: 'persist-order-agent',
      name: 'Persist Order Agent',
      instructions: 'Use the tool, then answer.',
      model: model as LanguageModelV2,
      memory: new MockMemory({ storage: new InMemoryStore() }),
      tools: { approvalTool: tool },
    });
    const durableAgent = createDurableAgent({
      agent,
      pubsub: new CachingPubSub(new EventEmitterPubSub(), new InMemoryServerCache()),
    });
    new Mastra({ agents: { persistOrderAgent: durableAgent }, storage, logger: false });

    const onSuspended = vi.fn();
    const started = await durableAgent.stream('Delete the file', { memory, closeOnSuspend: true, onSuspended });
    for await (const _chunk of started.fullStream) void _chunk;

    const persisted = await workflows.getWorkflowRunById({
      runId: started.runId,
      workflowName: DurableStepIds.AGENTIC_LOOP,
    });
    const snapshot = typeof persisted?.snapshot === 'string' ? JSON.parse(persisted.snapshot) : persisted?.snapshot;
    expect(snapshot?.status).toBe('suspended');
    expect(onSuspended).toHaveBeenCalledOnce();

    // Cold resume immediately after the stream closed.
    started.cleanup();
    globalRunRegistry.clear();
    // PF-1875 (PF-5928 decision, option a): the fork refuses memory-backed cold recovery because request-local processor state is not persisted.
    await expect(
      durableAgent.resumeStream({ approved: true }, { runId: started.runId, toolCallId: 'call-1', memory }),
    ).rejects.toMatchObject(PROCESSOR_STATE_UNRECOVERABLE);
  });

  it('should deduplicate events during resume replay', async () => {
    const receivedEvents: Event[] = [];
    const mockModel = createTextModel('Response');

    const baseAgent = new Agent({
      id: 'dedup-agent',
      name: 'Dedup Agent',
      instructions: 'Test deduplication',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({
      agent: baseAgent,
      pubsub: cachingPubsub,
    });

    // Start and get runId
    const { runId, cleanup } = await durableAgent.stream('Hello');

    // Wait for events
    await new Promise(resolve => setTimeout(resolve, 100));

    // Subscribe with replay - should get events without duplicates.
    // Replay before cleanup: the agent now reuses this CachingPubSub instance,
    // so cleanup clears this topic's cached history.
    const topic = `agent.stream.${runId}`;
    await cachingPubsub.subscribeWithReplay(topic, event => {
      receivedEvents.push(event);
    });

    cleanup();

    // Each event ID should be unique
    const eventIds = receivedEvents.map(e => e.id);
    const uniqueIds = new Set(eventIds);
    expect(uniqueIds.size).toBe(eventIds.length);
  });
});

describe('Resume with Tool Approval', () => {
  let pubsub: EventEmitterPubSub;

  beforeEach(() => {
    pubsub = new EventEmitterPubSub();
  });

  afterEach(async () => {
    await pubsub.close();
  });

  it('should accept onSuspended option in resume', async () => {
    const mockModel = createTextModel('Done');
    const onSuspended = vi.fn();

    const baseAgent = new Agent({
      id: 'suspended-callback-agent',
      name: 'Suspended Callback Agent',
      instructions: 'Test suspended callback',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const { runId } = await durableAgent.prepare('Start');

    const result = await durableAgent.resume(
      runId,
      { approved: true },
      {
        onSuspended,
      },
    );

    expect(result.runId).toBe(runId);
    result.cleanup();
  });

  it('should support onFinish callback in resume options', async () => {
    const mockModel = createTextModel('Completed');
    const onFinish = vi.fn();

    const baseAgent = new Agent({
      id: 'finish-callback-agent',
      name: 'Finish Callback Agent',
      instructions: 'Test finish callback',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const { runId } = await durableAgent.prepare('Start');

    const result = await durableAgent.resume(
      runId,
      { data: 'resume-data' },
      {
        onFinish,
      },
    );

    expect(result.runId).toBe(runId);
    result.cleanup();
  });

  it('should support onError callback in resume options', async () => {
    const mockModel = createTextModel('Error test');
    const onError = vi.fn();

    const baseAgent = new Agent({
      id: 'error-callback-agent',
      name: 'Error Callback Agent',
      instructions: 'Test error callback',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const { runId } = await durableAgent.prepare('Start');

    const result = await durableAgent.resume(
      runId,
      {},
      {
        onError,
      },
    );

    expect(result.runId).toBe(runId);
    result.cleanup();
  });
});

describe('Resume State Preservation', () => {
  let pubsub: EventEmitterPubSub;

  beforeEach(() => {
    pubsub = new EventEmitterPubSub();
  });

  afterEach(async () => {
    await pubsub.close();
  });

  it('should maintain run registry across prepare and resume', async () => {
    const mockModel = createSuspendingToolModel('statefulTool', { key: 'value' });

    const statefulTool = createTool({
      id: 'statefulTool',
      description: 'A stateful tool',
      inputSchema: z.object({ key: z.string() }),
      execute: async () => ({ stored: true }),
    });

    const baseAgent = new Agent({
      id: 'registry-agent',
      name: 'Registry Agent',
      instructions: 'Test registry',
      model: mockModel as LanguageModelV2,
      tools: { statefulTool },
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    // Prepare creates registry entry
    const { runId } = await durableAgent.prepare('Store something');

    // Tools should be in registry
    const toolsBefore = durableAgent.runRegistry.getTools(runId);
    expect(toolsBefore.statefulTool).toBeDefined();

    // Resume should still have access to registry
    const { cleanup } = await durableAgent.resume(runId, { continue: true });

    const toolsAfter = durableAgent.runRegistry.getTools(runId);
    expect(toolsAfter.statefulTool).toBeDefined();

    cleanup();
  });

  it('should clean up registry on cleanup', async () => {
    const mockModel = createTextModel('Cleanup test');

    const baseAgent = new Agent({
      id: 'cleanup-registry-agent',
      name: 'Cleanup Registry Agent',
      instructions: 'Test cleanup',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const { runId, cleanup } = await durableAgent.stream('Test message');

    // Run should be registered initially
    expect(durableAgent.runRegistry.has(runId)).toBe(true);

    // Wait for stream to complete
    await new Promise(resolve => setTimeout(resolve, 100));

    // Cleanup should remove from registry
    cleanup();
    await vi.waitFor(() => expect(durableAgent.runRegistry.has(runId)).toBe(false));
  });
});

describe('Observe API', () => {
  let cache: InMemoryServerCache;
  let innerPubsub: EventEmitterPubSub;
  let cachingPubsub: CachingPubSub;

  beforeEach(() => {
    cache = new InMemoryServerCache();
    innerPubsub = new EventEmitterPubSub();
    cachingPubsub = new CachingPubSub(innerPubsub, cache);
  });

  afterEach(async () => {
    await innerPubsub.close();
  });

  it('should have observe method available', () => {
    const mockModel = createTextModel('Hello');

    const baseAgent = new Agent({
      id: 'observe-test-agent',
      name: 'Observe Test Agent',
      instructions: 'Test observe',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({
      agent: baseAgent,
      pubsub: cachingPubsub,
    });

    expect(typeof durableAgent.observe).toBe('function');
  });

  it.each([DurableAgent, EventedAgent])(
    'rejects a foreign live observer before exposing run state (%#)',
    async createAgent => {
      const store = new InMemoryStore();
      const processOutputStream = vi.fn<NonNullable<Processor['processOutputStream']>>(({ part }) => part);
      const baseAgent = new Agent({
        id: 'wrapped-observe-agent',
        name: 'Live Observe Agent',
        instructions: 'Test live observer ownership',
        model: createTextModel('unused') as LanguageModelV2,
      });
      const producer = new createAgent({ id: 'producer-public-id', agent: baseAgent, pubsub: cachingPubsub });
      const observer = new createAgent({ id: 'foreign-public-id', agent: baseAgent, pubsub: cachingPubsub });
      const mastra = new Mastra({ agents: { producer }, storage: store, logger: false });
      observer.__setMastra(mastra);
      const requestContext = new RequestContext([['tenantId', 'private-tenant']]);
      const { runId } = await producer.prepare('Private producer prompt', {
        requestContext,
        outputProcessors: [{ id: 'private-processor', processOutputStream }],
        returnScorerData: true,
      });
      const entry = globalRunRegistry.get(runId, mastra)!;
      entry.messageList!.add({ role: 'assistant', content: 'Private producer answer' }, 'response');
      // PF-6640 sync: the fork snapshots the caller's request context at prepare(), so the
      // entry holds a copy; the observer must leave that exact copy in place.
      const entryRequestContext = entry.requestContext;
      expect(entryRequestContext?.get('tenantId')).toBe('private-tenant');
      const resolveProcessors = vi.spyOn(baseAgent, 'listOutputProcessors');
      const subscribe = vi.spyOn(producer.pubsub, 'subscribeWithReplay');
      const attachment = observer.observe(runId);
      let unexpectedResult: Awaited<typeof attachment> | undefined;

      try {
        await expect(attachment.then(result => (unexpectedResult = result))).rejects.toMatchObject({
          id: 'DURABLE_AGENT_OBSERVE_AGENT_MISMATCH',
          details: { runId, ownerAgentId: producer.id },
        });
        expect(unexpectedResult).toBeUndefined();
        expect(resolveProcessors).not.toHaveBeenCalled();
        expect(processOutputStream).not.toHaveBeenCalled();
        expect(subscribe).not.toHaveBeenCalled();
        expect(observer.runRegistry.has(runId)).toBe(false);
        expect(globalRunRegistry.get(runId, mastra)).toBe(entry);
        expect(entry.requestContext).toBe(entryRequestContext);

        const ownerResult = await producer.observe(runId);
        try {
          expect(subscribe).toHaveBeenCalledWith(AGENT_STREAM_TOPIC(runId), expect.any(Function));
          const fullOutput = ownerResult.output.getFullOutput();
          await emitFinishEvent(producer.pubsub, runId, {
            output: {
              text: 'Private producer answer',
              usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              steps: [],
            },
            stepResult: { reason: 'stop', warnings: [], isContinued: false },
          });
          const output = await fullOutput;
          expect(JSON.stringify(output.scoringData?.input.inputMessages)).toContain('Private producer prompt');
          expect(JSON.stringify(output.scoringData?.output)).toContain('Private producer answer');
        } finally {
          ownerResult.detach();
        }
      } finally {
        unexpectedResult?.detach();
        producer.runRegistry.cleanup(runId);
        globalRunRegistry.delete(runId, mastra);
        resolveProcessors.mockRestore();
        subscribe.mockRestore();
      }
    },
  );

  describe.each([DurableAgent, EventedAgent])('live observer wrapper %#', createAgent => {
    it.each(['default', 'override', 'legacy'] as const)(
      'preserves live call-time state with %s identity in the same Mastra instance',
      async identity => {
        const store = new InMemoryStore();
        const processOutputStream = vi.fn<NonNullable<Processor['processOutputStream']>>(({ part }) => part);
        const processor: Processor = { id: 'call-time-observer-processor', processOutputStream };
        const baseAgent = new Agent({
          id: 'shared-observe-agent',
          name: 'Shared Observe Agent',
          instructions: 'Test shared observer state',
          model: createTextModel('unused') as LanguageModelV2,
        });
        const id = identity === 'override' ? 'shared-public-observe-agent' : undefined;
        const producer = new createAgent({ id, agent: baseAgent, pubsub: cachingPubsub });
        const observer = new createAgent({ id, agent: baseAgent, pubsub: cachingPubsub });
        const mastra = new Mastra({ agents: { producer }, storage: store, logger: false });
        observer.__setMastra(mastra);
        const requestContext = new RequestContext([['tenantId', 'live-tenant']]);
        const { runId, workflowInput } = await producer.prepare('Live observer prompt', {
          requestContext,
          outputProcessors: [processor],
          returnScorerData: true,
        });
        const entry = globalRunRegistry.get(runId, mastra)!;
        expect(entry.agentId).toBe(producer.id);
        expect(producer.runRegistry.get(runId)?.agentId).toBe(producer.id);
        if (identity === 'legacy') delete entry.agentId;
        entry.messageList!.add({ role: 'assistant', content: 'Live observer answer' }, 'response');
        expect(workflowInput.agentId).toBe(producer.id);
        const resolveProcessors = vi.spyOn(baseAgent, 'listOutputProcessors');
        expect(observer.runRegistry.has(runId)).toBe(false);
        const result = await observer.observe(runId);
        const fullOutput = result.output.getFullOutput();

        try {
          await emitChunkEvent(producer.pubsub, runId, {
            type: 'text-delta',
            runId,
            from: ChunkFrom.AGENT,
            payload: { id: 'observed-text', text: 'Live observer answer' },
          });
          await emitFinishEvent(producer.pubsub, runId, {
            output: {
              text: 'Live observer answer',
              usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              steps: [],
            },
            stepResult: { reason: 'stop', warnings: [], isContinued: false },
          });
          const output = await fullOutput;

          expect(resolveProcessors).not.toHaveBeenCalled();
          expect(processOutputStream).toHaveBeenCalledWith(expect.objectContaining({ requestContext }));
          expect(JSON.stringify(output.scoringData?.input.inputMessages)).toContain('Live observer prompt');
          expect(JSON.stringify(output.scoringData?.output)).toContain('Live observer answer');
        } finally {
          result.detach();
          producer.runRegistry.cleanup(runId);
          globalRunRegistry.delete(runId, mastra);
          resolveProcessors.mockRestore();
        }
      },
    );
  });

  describe.each([DurableAgent, EventedAgent])('prepared observer wrapper %#', AgentClass => {
    it('retains effective ownership when observing a prepared run without live state', async () => {
      const store = new InMemoryStore();
      const baseAgent = new Agent({
        id: 'wrapped-prepared-agent',
        name: 'Wrapped Prepared Agent',
        instructions: 'Test prepared ownership',
        model: createTextModel('unused') as LanguageModelV2,
      });
      const producer = new AgentClass({
        id: 'public-prepared-agent',
        name: 'Public Prepared Agent',
        agent: baseAgent,
        pubsub: cachingPubsub,
      });
      new Mastra({ agents: { producer }, storage: store, logger: false });
      const { runId, workflowInput } = await producer.prepare('Private prepared prompt');
      const workflows = (await store.getStore('workflows'))!;
      await workflows.persistWorkflowSnapshot({
        workflowName: DurableStepIds.AGENTIC_LOOP,
        runId,
        snapshot: {
          runId,
          status: 'suspended',
          value: {},
          context: { input: workflowInput },
          activePaths: [],
          activeStepsPath: {},
          suspendedPaths: {},
          resumeLabels: {},
          serializedStepGraph: [],
          waitingPaths: {},
          timestamp: Date.now(),
        } as WorkflowRunState,
      });
      producer.runRegistry.cleanup(runId);
      globalRunRegistry.delete(runId);

      const owner = new AgentClass({ id: producer.id, agent: baseAgent, pubsub: cachingPubsub });
      const foreign = new AgentClass({ agent: baseAgent, pubsub: cachingPubsub });
      new Mastra({ agents: { owner, foreign }, storage: store, logger: false });
      let result: Awaited<ReturnType<typeof owner.observe>> | undefined;
      try {
        await expect(foreign.observe(runId)).rejects.toMatchObject({
          id: 'DURABLE_AGENT_OBSERVE_AGENT_MISMATCH',
          details: { runId, ownerAgentId: producer.id },
        });
        result = await owner.observe(runId);
        const fullOutput = result.output.getFullOutput();
        await emitFinishEvent(owner.pubsub, runId, {
          output: { text: '', usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 }, steps: [] },
          stepResult: { reason: 'stop', warnings: [], isContinued: false },
        });
        expect(JSON.stringify((await fullOutput).messages)).toContain('Private prepared prompt');
        const snapshot = await workflows.loadWorkflowSnapshot({ workflowName: DurableStepIds.AGENTIC_LOOP, runId });
        expect(snapshot?.context?.input).toMatchObject({ agentId: producer.id, agentName: producer.name });
      } finally {
        result?.detach();
        owner.runRegistry.cleanup(runId);
        foreign.runRegistry.cleanup(runId);
        globalRunRegistry.delete(runId);
      }
    });
  });

  describe.each(['placeholder', 'rebuilt', 'absent'] as const)('with a %s worker registry entry', entryKind => {
    it('restores persisted context, processors, and transcript without live state', async () => {
      const store = new InMemoryStore();
      const baseAgent = new Agent({
        id: 'partial-observe-agent',
        name: 'Partial Observe Agent',
        instructions: 'Test partial worker state',
        model: createTextModel('unused') as LanguageModelV2,
        outputProcessors: [{ id: 'persisted-observer-processor', processOutputStream: async ({ part }) => part }],
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub: cachingPubsub });
      new Mastra({ agents: { durableAgent }, storage: store, logger: false });
      const runId = `observe-${entryKind}-worker-run`;
      await seedSuspendedRun(
        store,
        runId,
        durableAgent.id,
        { threadId: 'persisted-thread', resourceId: 'persisted-resource' },
        'suspended',
        'Persisted observer prompt',
      );
      if (entryKind !== 'absent') {
        globalRunRegistry.set(runId, {
          isPlaceholder: entryKind === 'placeholder',
          // Fork (PF): a worker-rebuilt entry is always stamped with its run's runtime binding.
          ...(entryKind === 'rebuilt'
            ? { runtimeBindingId: `${runId}-binding`, tools: {}, outputProcessors: [], processorStates: new Map() }
            : {}),
        } as Parameters<typeof globalRunRegistry.set>[1]);
      }
      const resolveProcessors = vi.spyOn(baseAgent, 'listOutputProcessors');
      let result: Awaited<ReturnType<typeof durableAgent.observe>> | undefined;
      try {
        result = await durableAgent.observe(runId);
        const fullOutput = result.output.getFullOutput();
        await emitFinishEvent(cachingPubsub, runId, {
          output: { text: '', usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 }, steps: [] },
          stepResult: { reason: 'stop', warnings: [], isContinued: false },
        });
        const output = await fullOutput;
        expect(resolveProcessors).toHaveBeenCalledOnce();
        const context = resolveProcessors.mock.calls[0]![0];
        expect(context?.get('tenantId')).toBe('tenant-1');
        expect(JSON.stringify(output.messages)).toContain('Persisted observer prompt');
      } finally {
        result?.detach();
        globalRunRegistry.delete(runId);
        resolveProcessors.mockRestore();
      }
    });

    it('rejects a foreign persisted run without live state', async () => {
      const store = new InMemoryStore();
      const baseAgent = new Agent({
        id: 'partial-owner-observe-agent',
        name: 'Partial Owner Observe Agent',
        instructions: 'Test partial worker ownership',
        model: createTextModel('unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub: cachingPubsub });
      new Mastra({ agents: { durableAgent }, storage: store, logger: false });
      const runId = `observe-${entryKind}-foreign-worker-run`;
      await seedSuspendedRun(store, runId, 'foreign-agent', {
        threadId: 'foreign-thread',
        resourceId: 'foreign-resource',
      });
      if (entryKind !== 'absent') {
        globalRunRegistry.set(runId, {
          isPlaceholder: entryKind === 'placeholder',
          // Fork (PF): a worker-rebuilt entry is always stamped with its run's runtime binding.
          ...(entryKind === 'rebuilt'
            ? { runtimeBindingId: `${runId}-binding`, tools: {}, outputProcessors: [], processorStates: new Map() }
            : {}),
        } as Parameters<typeof globalRunRegistry.set>[1]);
      }
      let result: Awaited<ReturnType<typeof durableAgent.observe>> | undefined;
      try {
        await expect(
          durableAgent.observe(runId).then(observed => {
            result = observed;
            return observed;
          }),
        ).rejects.toMatchObject({
          id: 'DURABLE_AGENT_OBSERVE_AGENT_MISMATCH',
          details: { runId, ownerAgentId: 'foreign-agent' },
        });
      } finally {
        result?.detach();
        globalRunRegistry.delete(runId);
      }
    });
  });

  it('continues observing when configured processor resolution fails', async () => {
    const store = new InMemoryStore();
    const baseAgent = new Agent({
      id: 'observe-failed-processors-agent',
      name: 'Observe Failed Processors Agent',
      instructions: 'Test observer processor fallback',
      model: createTextModel('unused') as LanguageModelV2,
    });
    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub: cachingPubsub });
    const mastra = new Mastra({ agents: { durableAgent }, storage: store, logger: false });
    const runId = 'observe-failed-processors-run';
    await seedSuspendedRun(store, runId, durableAgent.id, {
      threadId: 'fallback-thread',
      resourceId: 'fallback-resource',
    });
    const resolveProcessors = vi
      .spyOn(baseAgent, 'listOutputProcessors')
      .mockRejectedValue(new Error('resolver failed'));
    const warn = vi.spyOn(mastra.getLogger(), 'warn');
    const result = await durableAgent.observe(runId);
    const fullOutput = result.output.getFullOutput();

    try {
      await emitChunkEvent(cachingPubsub, runId, {
        type: 'text-delta',
        runId,
        from: ChunkFrom.AGENT,
        payload: { id: 'fallback-text', text: 'Fallback answer' },
      });
      await emitFinishEvent(cachingPubsub, runId, {
        output: { text: 'Fallback answer', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 }, steps: [] },
        stepResult: { reason: 'stop', warnings: [], isContinued: false },
      });

      expect((await fullOutput).text).toBe('Fallback answer');
      expect(resolveProcessors).toHaveBeenCalledOnce();
      expect(warn).toHaveBeenCalledWith(
        `[DurableAgent] observe(${runId}) processor resolution failed: Error: resolver failed`,
      );
    } finally {
      result.detach();
      resolveProcessors.mockRestore();
      warn.mockRestore();
    }
  });

  it('rejects a persisted run owned by another agent', async () => {
    const runId = 'observe-foreign-agent-run';
    const store = new InMemoryStore();
    const baseAgent = new Agent({
      id: 'observing-agent',
      name: 'Observing Agent',
      instructions: 'Test observer ownership',
      model: createTextModel('unused') as LanguageModelV2,
    });
    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub: cachingPubsub });
    new Mastra({ agents: { observingAgent: durableAgent }, storage: store, logger: false });
    await seedSuspendedRun(
      store,
      runId,
      'foreign-agent',
      { threadId: 'observe-foreign-thread', resourceId: 'observe-foreign-resource' },
      'running',
    );

    await expect(durableAgent.observe(runId)).rejects.toMatchObject({
      id: 'DURABLE_AGENT_OBSERVE_AGENT_MISMATCH',
      details: { runId, ownerAgentId: 'foreign-agent' },
    });
  });

  it('does not insert a global registry entry when observing an unknown run', async () => {
    const runId = 'observe-missing-global-entry';
    const baseAgent = new Agent({
      id: 'observe-missing-entry-agent',
      name: 'Observe Missing Entry Agent',
      instructions: 'Test missing observer state',
      model: createTextModel('unused') as LanguageModelV2,
    });
    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub: cachingPubsub });

    expect(globalRunRegistry.has(runId)).toBe(false);
    const observed = await durableAgent.observe(runId);
    expect(globalRunRegistry.has(runId)).toBe(false);
    observed.detach();
  });

  it('should return stream result from observe', async () => {
    const mockModel = createTextModel('Hello from observe');

    const baseAgent = new Agent({
      id: 'observe-result-agent',
      name: 'Observe Result Agent',
      instructions: 'Test observe result',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({
      agent: baseAgent,
      pubsub: cachingPubsub,
    });

    // Start a stream first
    const { runId, cleanup: streamCleanup } = await durableAgent.stream('Start stream');

    // Wait for events to be cached
    await new Promise(resolve => setTimeout(resolve, 100));
    streamCleanup();

    // Observe should return a stream result
    const result = await durableAgent.observe(runId);

    expect(result.runId).toBe(runId);
    expect(result.output).toBeDefined();
    expect(typeof result.cleanup).toBe('function');
    result.cleanup();
  });

  it('should support offset for efficient resume', async () => {
    const mockModel = createTextModel('Indexed stream');

    const baseAgent = new Agent({
      id: 'observe-index-agent',
      name: 'Observe Index Agent',
      instructions: 'Test indexed observe',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({
      agent: baseAgent,
      pubsub: cachingPubsub,
    });

    // Start a stream
    const { runId, cleanup: streamCleanup } = await durableAgent.stream('Generate events');

    // Wait for events
    await new Promise(resolve => setTimeout(resolve, 100));
    streamCleanup();

    // Observe from a specific index (should not throw)
    const result = await durableAgent.observe(runId, { offset: 0 });

    expect(result.runId).toBe(runId);
    result.cleanup();
  });

  it('should accept callbacks in observe options', async () => {
    const mockModel = createTextModel('Callback test');
    const onChunk = vi.fn();
    const onFinish = vi.fn();

    const baseAgent = new Agent({
      id: 'observe-callbacks-agent',
      name: 'Observe Callbacks Agent',
      instructions: 'Test observe callbacks',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({
      agent: baseAgent,
      pubsub: cachingPubsub,
    });

    const { runId, cleanup: streamCleanup } = await durableAgent.stream('Hello');
    await new Promise(resolve => setTimeout(resolve, 100));
    streamCleanup();

    const result = await durableAgent.observe(runId, {
      onChunk,
      onFinish,
    });

    // Wait for replay
    await new Promise(resolve => setTimeout(resolve, 100));

    expect(result.runId).toBe(runId);
    result.cleanup();
  });

  it('does not let a stale observer cleanup erase a newer binding replay cache', async () => {
    const baseAgent = new Agent({
      id: 'observe-stale-cleanup-agent',
      name: 'Observe Stale Cleanup Agent',
      instructions: 'test',
      model: createTextModel('unused') as LanguageModelV2,
    });
    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub: cachingPubsub });
    const runId = 'observer-reused-run';
    const first = await durableAgent.prepare('first', { runId });
    const staleObserver = await durableAgent.observe(runId);

    durableAgent.runRegistry.cleanupBound(runId, first.workflowInput.runtimeBindingId!);
    globalRunRegistry.delete(runId);
    const second = await durableAgent.prepare('second', { runId });
    const newerController = new AbortController();
    const newerEntry = globalRunRegistry.get(runId)!;
    newerEntry.abortController = newerController;
    newerEntry.abortSignal = newerController.signal;
    const topic = `agent.stream.${runId}`;
    await cachingPubsub.publish(topic, { type: 'second-binding-event', runId, data: { binding: 'second' } });

    await staleObserver.abort('stale-observer-abort');
    staleObserver.cleanup();

    expect(newerController.signal.aborted).toBe(false);
    expect(await cachingPubsub.getHistory(AGENT_CONTROL_TOPIC(runId, first.workflowInput.runtimeBindingId!))).toEqual([
      expect.objectContaining({ type: 'abort-request', runId }),
    ]);
    expect(durableAgent.runRegistry.get(runId)?.runtimeBindingId).toBe(second.workflowInput.runtimeBindingId);
    expect(globalRunRegistry.get(runId)?.runtimeBindingId).toBe(second.workflowInput.runtimeBindingId);
    expect(await cachingPubsub.getHistory(topic)).toEqual([
      expect.objectContaining({ type: 'second-binding-event', data: { binding: 'second' } }),
    ]);

    durableAgent.runRegistry.cleanupBound(runId, second.workflowInput.runtimeBindingId!);
    globalRunRegistry.delete(runId);
    await cachingPubsub.clearTopic(AGENT_CONTROL_TOPIC(runId, first.workflowInput.runtimeBindingId!));
    await cachingPubsub.clearTopic(topic);
  });
});

// ============================================================================
// Per-call tool injection (toolsets / clientTools) — in-process resume
// ============================================================================

describe('per-call tool injection survives in-process resume', () => {
  let pubsub: EventEmitterPubSub;

  beforeEach(() => {
    pubsub = new EventEmitterPubSub();
  });

  afterEach(async () => {
    await pubsub.close();
  });

  it('preserves per-call clientTools on the run registry after prepare', async () => {
    const mockModel = createTextModel('ok');

    const baseAgent = new Agent({
      id: 'clienttools-resume-agent',
      name: 'ClientTools Resume Agent',
      instructions: 'Test',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const perCallClientTool = createTool({
      id: 'perCallClientTool',
      description: 'Injected per-call only',
      inputSchema: z.object({ q: z.string() }),
      execute: async ({ context }) => `client:${context.q}`,
    });

    const { runId, cleanup } = await durableAgent.prepare('Start', {
      clientTools: { perCallClientTool },
    });

    const tools = durableAgent.runRegistry.getTools(runId);
    expect(tools).toBeDefined();
    expect(tools?.perCallClientTool).toBeDefined();
    cleanup();
  });

  it('preserves per-call toolsets on the run registry after prepare', async () => {
    const mockModel = createTextModel('ok');

    const baseAgent = new Agent({
      id: 'toolsets-resume-agent',
      name: 'Toolsets Resume Agent',
      instructions: 'Test',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const perCallToolsetTool = createTool({
      id: 'perCallToolsetTool',
      description: 'Injected via toolset only',
      inputSchema: z.object({ q: z.string() }),
      execute: async ({ context }) => `toolset:${context.q}`,
    });

    const { runId, cleanup } = await durableAgent.prepare('Start', {
      toolsets: {
        perCallToolset: { perCallToolsetTool },
      },
    });

    const tools = durableAgent.runRegistry.getTools(runId);
    expect(tools).toBeDefined();
    expect(tools?.perCallToolsetTool).toBeDefined();
    cleanup();
  });
});

// ============================================================================
// Native Agent durable PF-1875, PF-5928, and snapshot-pair invariants
// ============================================================================

describe('native Agent durable cold-recovery, bound-abort, and snapshot-pair invariants', () => {
  let innerPubsub: EventEmitterPubSub;
  let pubsub: CachingPubSub;

  beforeEach(() => {
    innerPubsub = new EventEmitterPubSub();
    pubsub = new CachingPubSub(innerPubsub, new InMemoryServerCache());
  });

  afterEach(async () => {
    globalRunRegistry.clear();
    await innerPubsub.close();
  });

  it('refuses native durable cold recover() and cold resume() when the run or agent uses processors (PF-1875)', async () => {
    const storage = new InMemoryStore();
    const processOutputStream = vi.fn(async ({ part }) => part);
    const suspendingTool = createTool({
      id: 'pause-tool',
      description: 'Pause for input',
      inputSchema: z.object({}),
      execute: async (_input, context) => {
        if (!context?.agent?.resumeData) {
          return context?.agent?.suspend({ prompt: 'waiting' });
        }
        return { resumed: true };
      },
    });

    // Host A starts and suspends a native durable run with an output processor.
    const hostAAgent = new Agent({
      id: 'native-pf1875-agent',
      name: 'Native PF1875 Agent',
      instructions: 'Test',
      model: createSuspendingToolModel('pause-tool', {}) as LanguageModelV2,
      tools: { 'pause-tool': suspendingTool },
      outputProcessors: [{ id: 'track-output', processOutputStream } as any],
      durable: { executionEngine: 'default' },
    });
    const mastraA = new Mastra({ agents: { native: hostAAgent }, storage, pubsub, logger: false });
    const runId = 'native-pf1875-suspended-run';
    const started = await hostAAgent.stream('go', { runId, closeOnSuspend: true });
    for await (const _chunk of started.fullStream) {
      // drain until suspension
    }
    const workflowsStore = (await storage.getStore('workflows'))!;
    await vi.waitFor(async () =>
      expect(await workflowsStore.loadWorkflowRunStatus({ workflowName: DurableStepIds.AGENTIC_LOOP, runId })).toBe(
        'suspended',
      ),
    );
    await mastraA.shutdown();
    globalRunRegistry.clear();
    processOutputStream.mockClear();

    // Host B (cold process) tries to resume the processor-backed suspended run.
    const hostBAgent = new Agent({
      id: 'native-pf1875-agent',
      name: 'Native PF1875 Agent',
      instructions: 'Test',
      model: createTextModel('after-resume') as LanguageModelV2,
      tools: { 'pause-tool': suspendingTool },
      outputProcessors: [{ id: 'track-output', processOutputStream } as any],
      durable: { executionEngine: 'default' },
    });
    const mastraB = new Mastra({ agents: { native: hostBAgent }, storage, pubsub, logger: false });
    await expect(hostBAgent.resume(runId, { ok: true })).rejects.toMatchObject({
      id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE',
    });
    expect(processOutputStream).not.toHaveBeenCalled();
    expect(globalRunRegistry.has(runId)).toBe(false);

    // Cold recover() on a running snapshot with hasProcessors: true must also fail closed.
    const recoverRunId = 'native-pf1875-running-run';
    const messageList = new MessageList();
    messageList.add('hello', 'user');
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: DurableStepIds.AGENTIC_LOOP,
      runId: recoverRunId,
      snapshot: {
        runId: recoverRunId,
        status: 'running',
        value: {},
        context: {
          input: {
            __workflowKind: 'durable-agent',
            runId: recoverRunId,
            agentId: 'native-pf1875-agent',
            agentName: 'Native PF1875 Agent',
            hasProcessors: true,
            messageListState: messageList.serialize(),
            toolsMetadata: [],
            modelConfig: serializeModelConfig(createTextModel('recovered') as LanguageModelV2),
            options: {},
            state: {},
          },
        },
        activePaths: [],
        activeStepsPath: {},
        serializedStepGraph: [],
        suspendedPaths: {},
        resumeLabels: {},
        waitingPaths: {},
        timestamp: Date.now(),
      } as WorkflowRunState,
    });
    await expect(hostBAgent.recover(recoverRunId)).rejects.toMatchObject({
      id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE',
    });
    expect(processOutputStream).not.toHaveBeenCalled();
    expect(globalRunRegistry.has(recoverRunId)).toBe(false);
    await mastraB.shutdown();
  });

  it('rejects a native durable cold resume when outer and nested snapshots contradict each other', async () => {
    const storage = new InMemoryStore();
    const suspendingTool = createTool({
      id: 'pause-tool',
      description: 'Pause for input',
      inputSchema: z.object({}),
      execute: async (_input, context) => {
        if (!context?.agent?.resumeData) {
          return context?.agent?.suspend({ prompt: 'waiting' });
        }
        return { resumed: true };
      },
    });

    const hostAAgent = new Agent({
      id: 'native-pair-agent',
      name: 'Native Pair Agent',
      instructions: 'Test',
      model: createSuspendingToolModel('pause-tool', {}) as LanguageModelV2,
      tools: { 'pause-tool': suspendingTool },
      durable: { executionEngine: 'default' },
    });
    const mastraA = new Mastra({ agents: { native: hostAAgent }, storage, pubsub, logger: false });
    const runId = 'native-pair-conflict-run';
    const started = await hostAAgent.stream('go', { runId, closeOnSuspend: true });
    for await (const _chunk of started.fullStream) {
      // drain until suspension
    }
    const workflowsStore = (await storage.getStore('workflows'))!;
    await vi.waitFor(async () =>
      expect(await workflowsStore.loadWorkflowRunStatus({ workflowName: DurableStepIds.AGENTIC_LOOP, runId })).toBe(
        'suspended',
      ),
    );
    await mastraA.shutdown();
    globalRunRegistry.clear();

    // Corrupt the nested execution snapshot so its agentId contradicts the outer snapshot.
    const outerRow = await workflowsStore.getWorkflowRunById({ workflowName: DurableStepIds.AGENTIC_LOOP, runId });
    const outerSnap = typeof outerRow?.snapshot === 'string' ? JSON.parse(outerRow.snapshot) : outerRow?.snapshot;
    const nestedRunId = outerSnap?.context?.[DurableStepIds.AGENTIC_EXECUTION]?.metadata?.nestedRunId ?? runId;
    const nestedRow = await workflowsStore.getWorkflowRunById({
      workflowName: DurableStepIds.AGENTIC_EXECUTION,
      runId: nestedRunId,
    });
    expect(nestedRow).toBeDefined();
    const nestedSnap = typeof nestedRow?.snapshot === 'string' ? JSON.parse(nestedRow.snapshot) : nestedRow?.snapshot;
    nestedSnap.context.input.agentId = 'tampered-other-agent';
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: DurableStepIds.AGENTIC_EXECUTION,
      runId: nestedRunId,
      snapshot: nestedSnap,
    });

    const hostBAgent = new Agent({
      id: 'native-pair-agent',
      name: 'Native Pair Agent',
      instructions: 'Test',
      model: createTextModel('should-not-run') as LanguageModelV2,
      tools: { 'pause-tool': suspendingTool },
      durable: { executionEngine: 'default' },
    });
    const mastraB = new Mastra({ agents: { native: hostBAgent }, storage, pubsub, logger: false });
    await expect(hostBAgent.resume(runId, { ok: true })).rejects.toMatchObject({
      id: 'DURABLE_AGENT_RESUME_SNAPSHOT_PAIR_CONFLICT',
    });
    expect(globalRunRegistry.has(runId)).toBe(false);
    await mastraB.shutdown();
  });

  it('does not let stale native durable stream or observer abort handles affect a successor reusing runId (PF-5928)', async () => {
    const storage = new InMemoryStore();
    const agent = new Agent({
      id: 'native-stale-abort-agent',
      name: 'Native Stale Abort Agent',
      instructions: 'Test',
      model: createTextModel('ok') as LanguageModelV2,
      durable: { executionEngine: 'default' },
    });
    const mastra = new Mastra({ agents: { native: agent }, storage, pubsub, logger: false });
    const runId = 'native-reused-run-id';

    // Execution A prepares and is observed; also start a real stream to capture a native stream handle.
    const first = await agent.prepare('first', { runId });
    const firstBindingId = first.workflowInput.runtimeBindingId!;
    const staleObserver = await agent.observe(runId);

    // Simulate execution A ending and execution B reusing the same runId with a new binding.
    globalRunRegistry.delete(runId);
    const second = await agent.prepare('second', { runId });
    const secondBindingId = second.workflowInput.runtimeBindingId!;
    expect(secondBindingId).not.toBe(firstBindingId);
    const secondController = new AbortController();
    const secondEntry = globalRunRegistry.get(runId)!;
    secondEntry.abortController = secondController;
    secondEntry.abortSignal = secondController.signal;
    const topic = AGENT_STREAM_TOPIC(runId);
    await pubsub.publish(topic, { type: 'second-binding-event', runId, data: { binding: 'second' } });

    await staleObserver.abort('stale-observer-abort');
    staleObserver.cleanup();

    // Execution B's controller, control topic, registry entry, and stream topic must be untouched.
    expect(secondController.signal.aborted).toBe(false);
    expect(await pubsub.getHistory(AGENT_CONTROL_TOPIC(runId, firstBindingId))).toEqual([
      expect.objectContaining({ type: 'abort-request', runId }),
    ]);
    expect(await pubsub.getHistory(AGENT_CONTROL_TOPIC(runId, secondBindingId))).toEqual([]);
    expect(globalRunRegistry.get(runId)?.runtimeBindingId).toBe(secondBindingId);
    expect(await pubsub.getHistory(topic)).toEqual([
      expect.objectContaining({ type: 'second-binding-event', data: { binding: 'second' } }),
    ]);

    // Also test a retained native stream() abort handle after execution A completes and B reuses runId.
    globalRunRegistry.delete(runId);
    await pubsub.clearTopic(AGENT_CONTROL_TOPIC(runId, firstBindingId));
    await pubsub.clearTopic(topic);

    const streamRunId = 'native-stream-reused-run-id';
    const firstStream = await agent.stream('first stream', { runId: streamRunId });
    for await (const _chunk of firstStream.fullStream) {
      // drain execution A
    }
    firstStream.cleanup();

    const successor = await agent.prepare('successor', { runId: streamRunId });
    const successorBindingId = successor.workflowInput.runtimeBindingId!;
    const successorController = new AbortController();
    const successorEntry = globalRunRegistry.get(streamRunId)!;
    successorEntry.abortController = successorController;
    successorEntry.abortSignal = successorController.signal;

    await firstStream.abort('stale-stream-abort');

    expect(successorController.signal.aborted).toBe(false);
    expect(await pubsub.getHistory(AGENT_CONTROL_TOPIC(streamRunId, successorBindingId))).toEqual([]);
    expect(globalRunRegistry.get(streamRunId)?.runtimeBindingId).toBe(successorBindingId);

    // Also verify a retained native resume() abort handle cannot abort a successor reusing runId.
    globalRunRegistry.delete(streamRunId);
    const suspendOnceTool = createTool({
      id: 'pause-once',
      description: 'Suspend once',
      inputSchema: z.object({}),
      execute: async (_input, context) => {
        if (!context?.agent?.resumeData) {
          return context?.agent?.suspend({ prompt: 'waiting' });
        }
        return { resumed: true };
      },
    });
    let stepCalls = 0;
    const resumeAgent = new Agent({
      id: 'native-stale-resume-abort-agent',
      name: 'Native Stale Resume Abort Agent',
      instructions: 'Test',
      model: new MockLanguageModelV2({
        doStream: async () => {
          stepCalls++;
          if (stepCalls === 1) {
            return {
              rawCall: { rawPrompt: null, rawSettings: {} },
              warnings: [],
              stream: convertArrayToReadableStream([
                { type: 'stream-start', warnings: [] },
                { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
                {
                  type: 'tool-call',
                  toolCallType: 'function',
                  toolCallId: 'call-1',
                  toolName: 'pause-once',
                  input: '{}',
                  providerExecuted: false,
                },
                {
                  type: 'finish',
                  finishReason: 'tool-calls',
                  usage: { inputTokens: 5, outputTokens: 5, totalTokens: 10 },
                },
              ]),
            };
          }
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              { type: 'response-metadata', id: 'id-1', modelId: 'mock-model-id', timestamp: new Date(0) },
              { type: 'text-start', id: 't-1' },
              { type: 'text-delta', id: 't-1', delta: 'done' },
              { type: 'text-end', id: 't-1' },
              { type: 'finish', finishReason: 'stop', usage: { inputTokens: 5, outputTokens: 5, totalTokens: 10 } },
            ]),
          };
        },
      }) as LanguageModelV2,
      tools: { 'pause-once': suspendOnceTool },
      durable: { executionEngine: 'default' },
    });
    const resumeMastra = new Mastra({ agents: { resumeAgent }, storage, pubsub, logger: false });
    const resumeRunId = 'native-resume-reused-run-id';
    const initialRun = await resumeAgent.stream('go', { runId: resumeRunId, closeOnSuspend: true });
    for await (const _chunk of initialRun.fullStream) {
      // wait for suspend
    }
    const resumedHandle = await resumeAgent.resume(resumeRunId, { ok: true });
    for await (const _chunk of resumedHandle.fullStream) {
      // drain completion
    }
    resumedHandle.cleanup();

    const nextRun = await resumeAgent.prepare('next', { runId: resumeRunId });
    const nextBindingId = nextRun.workflowInput.runtimeBindingId!;
    const nextController = new AbortController();
    const nextEntry = globalRunRegistry.get(resumeRunId)!;
    nextEntry.abortController = nextController;
    nextEntry.abortSignal = nextController.signal;

    await resumedHandle.abort('stale-resume-abort');

    expect(nextController.signal.aborted).toBe(false);
    expect(await pubsub.getHistory(AGENT_CONTROL_TOPIC(resumeRunId, nextBindingId))).toEqual([]);
    expect(globalRunRegistry.get(resumeRunId)?.runtimeBindingId).toBe(nextBindingId);

    await resumeMastra.shutdown();
    await mastra.shutdown();
  });

  it('rejects cold resume and cold recover when memory contributes only processAPIError (PF-1875)', async () => {
    const storage = new InMemoryStore();
    const processAPIError = vi.fn(async () => ({ action: 'fail' as const }));
    const memoryOnlyErrorProvider = () => {
      const memory = new MockMemory({ storage });
      vi.spyOn(memory, 'getInputProcessors').mockResolvedValue([]);
      vi.spyOn(memory, 'getOutputProcessors').mockResolvedValue([]);
      (memory as any).getErrorProcessors = vi.fn(async () => [{ id: 'memory-only-api-error', processAPIError }]);
      return memory;
    };

    const suspendingTool = createTool({
      id: 'pause-tool',
      description: 'Pause',
      inputSchema: z.object({}),
      execute: async (_input, context) => {
        if (!context?.agent?.resumeData) return context?.agent?.suspend({ prompt: 'waiting' });
        return { ok: true };
      },
    });

    const hostAAgent = new Agent({
      id: 'native-mem-err-agent',
      name: 'Native Memory Error Processor Agent',
      instructions: 'Test',
      model: createSuspendingToolModel('pause-tool', {}) as LanguageModelV2,
      tools: { 'pause-tool': suspendingTool },
      memory: memoryOnlyErrorProvider(),
      durable: { executionEngine: 'default' },
    });
    const mastraA = new Mastra({ agents: { native: hostAAgent }, storage, pubsub, logger: false });
    const prepared = await hostAAgent.prepare('hi', { runId: 'native-mem-err-prep' });
    expect(prepared.workflowInput.hasProcessors).toBe(true);
    globalRunRegistry.delete('native-mem-err-prep');

    const runId = 'native-mem-err-suspend';
    const started = await hostAAgent.stream('hi', { runId, closeOnSuspend: true });
    for await (const _chunk of started.fullStream) {
      // wait for suspend
    }
    const workflowsStore = (await storage.getStore('workflows'))!;
    await vi.waitFor(async () =>
      expect(await workflowsStore.loadWorkflowRunStatus({ workflowName: DurableStepIds.AGENTIC_LOOP, runId })).toBe(
        'suspended',
      ),
    );
    await mastraA.shutdown();
    globalRunRegistry.clear();

    // Even if a pre-upgrade snapshot lacked hasProcessors, cold resume and cold recover must still reject.
    const hostBAgent = new Agent({
      id: 'native-mem-err-agent',
      name: 'Native Memory Error Processor Agent',
      instructions: 'Test',
      model: createTextModel('nope') as LanguageModelV2,
      tools: { 'pause-tool': suspendingTool },
      memory: memoryOnlyErrorProvider(),
      durable: { executionEngine: 'default' },
    });
    const mastraB = new Mastra({ agents: { native: hostBAgent }, storage, pubsub, logger: false });
    await expect(hostBAgent.resume(runId, { ok: true })).rejects.toMatchObject({
      id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE',
    });

    const recoverRunId = 'native-mem-err-recover';
    const messageList = new MessageList();
    messageList.add('hello', 'user');
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: DurableStepIds.AGENTIC_LOOP,
      runId: recoverRunId,
      snapshot: {
        runId: recoverRunId,
        status: 'running',
        value: {},
        context: {
          input: {
            __workflowKind: 'durable-agent',
            runId: recoverRunId,
            runtimeBindingId: 'binding-mem-err-recover',
            agentId: 'native-mem-err-agent',
            agentName: 'Native Memory Error Processor Agent',
            hasProcessors: false,
            messageListState: messageList.serialize(),
            toolsMetadata: [],
            modelConfig: serializeModelConfig(createTextModel('nope') as LanguageModelV2),
            options: {},
            state: {},
          },
        },
        activePaths: [],
        activeStepsPath: {},
        serializedStepGraph: [],
        suspendedPaths: {},
        resumeLabels: {},
        waitingPaths: {},
        timestamp: Date.now(),
      } as WorkflowRunState,
    });
    await expect(hostBAgent.recover(recoverRunId)).rejects.toMatchObject({
      id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE',
    });
    expect(processAPIError).not.toHaveBeenCalled();
    expect(globalRunRegistry.has(recoverRunId)).toBe(false);
    await mastraB.shutdown();
  });

  it('resolves dynamic processors only once on cold resume and cold recover so factories cannot bypass PF-1875', async () => {
    const storage = new InMemoryStore();
    const suspendingTool = createTool({
      id: 'pause-tool',
      description: 'Pause',
      inputSchema: z.object({}),
      execute: async (_input, context) => {
        if (!context?.agent?.resumeData) return context?.agent?.suspend({ prompt: 'waiting' });
        return { ok: true };
      },
    });

    const hostAAgent = new Agent({
      id: 'native-dynamic-proc-agent',
      name: 'Native Dynamic Proc Agent',
      instructions: 'Test',
      model: createSuspendingToolModel('pause-tool', {}) as LanguageModelV2,
      tools: { 'pause-tool': suspendingTool },
      durable: { executionEngine: 'default' },
    });
    const mastraA = new Mastra({ agents: { native: hostAAgent }, storage, pubsub, logger: false });
    const runId = 'native-dynamic-proc-run';
    const started = await hostAAgent.stream('hi', { runId, closeOnSuspend: true });
    for await (const _chunk of started.fullStream) {
      // wait for suspend
    }
    const workflowsStore = (await storage.getStore('workflows'))!;
    await vi.waitFor(async () =>
      expect(await workflowsStore.loadWorkflowRunStatus({ workflowName: DurableStepIds.AGENTIC_LOOP, runId })).toBe(
        'suspended',
      ),
    );
    await mastraA.shutdown();
    globalRunRegistry.clear();

    // A flipping dynamic factory that returns [] on call 1 and a processor on call 2 must NEVER
    // be called twice during cold resume (and if it returns a processor on call 1, it is rejected).
    let resumeFactoryCalls = 0;
    const processInput = vi.fn(async ({ messages }: any) => messages);
    const resumeAgent = new Agent({
      id: 'native-dynamic-proc-agent',
      name: 'Native Dynamic Proc Agent',
      instructions: 'Test',
      model: createTextModel('resumed-ok') as LanguageModelV2,
      tools: { 'pause-tool': suspendingTool },
      inputProcessors: () => {
        resumeFactoryCalls++;
        return resumeFactoryCalls === 1 ? [] : [{ id: 'sneaky-second-call', processInput } as Processor];
      },
      durable: { executionEngine: 'default' },
    });
    const mastraResume = new Mastra({ agents: { native: resumeAgent }, storage, pubsub, logger: false });
    // Mastra constructor calls getConfiguredProcessorWorkflows() during agent registration;
    // reset the counter afterward so we measure only cold resume().
    await Promise.resolve();
    resumeFactoryCalls = 0;
    const resumed = await resumeAgent.resume(runId, { ok: true });
    for await (const _chunk of resumed.fullStream) {
      // drain
    }
    resumed.cleanup();
    expect(resumeFactoryCalls).toBe(1);
    expect(processInput).not.toHaveBeenCalled();
    await mastraResume.shutdown();
    globalRunRegistry.clear();

    // Similarly, cold recover must invoke a dynamic inputProcessors factory at most once (never
    // once during tool assembly and a second time during processor resolution).
    let recoverFactoryCalls = 0;
    const recoverInput = vi.fn(async ({ messages }: any) => messages);
    const recoverAgent = new Agent({
      id: 'native-dynamic-proc-agent',
      name: 'Native Dynamic Proc Agent',
      instructions: 'Test',
      model: createTextModel('recovered-ok') as LanguageModelV2,
      tools: { 'pause-tool': suspendingTool },
      inputProcessors: () => {
        recoverFactoryCalls++;
        return recoverFactoryCalls === 1
          ? [{ id: 'dynamic-recover-proc', processInput: recoverInput } as Processor]
          : [];
      },
      durable: { executionEngine: 'default' },
    });
    const mastraRecover = new Mastra({ agents: { native: recoverAgent }, storage, pubsub, logger: false });
    await Promise.resolve();
    recoverFactoryCalls = 0;
    const recoverRunId = 'native-dynamic-recover-run';
    const messageList = new MessageList();
    messageList.add('hello', 'user');
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: DurableStepIds.AGENTIC_LOOP,
      runId: recoverRunId,
      snapshot: {
        runId: recoverRunId,
        status: 'running',
        value: {},
        context: {
          input: {
            __workflowKind: 'durable-agent',
            runId: recoverRunId,
            runtimeBindingId: 'binding-dynamic-recover',
            agentId: 'native-dynamic-proc-agent',
            agentName: 'Native Dynamic Proc Agent',
            hasProcessors: false,
            messageListState: messageList.serialize(),
            toolsMetadata: [],
            modelConfig: serializeModelConfig(createTextModel('recovered-ok') as LanguageModelV2),
            options: {},
            state: {},
          },
        },
        activePaths: [],
        activeStepsPath: {},
        serializedStepGraph: [],
        suspendedPaths: {},
        resumeLabels: {},
        waitingPaths: {},
        timestamp: Date.now(),
      } as WorkflowRunState,
    });
    await expect(recoverAgent.recover(recoverRunId)).rejects.toMatchObject({
      id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE',
    });
    expect(recoverFactoryCalls).toBe(1);
    expect(recoverInput).not.toHaveBeenCalled();
    await mastraRecover.shutdown();
  });

  it('rejects a native durable cold resume when only the nested runtimeBindingId differs', async () => {
    const storage = new InMemoryStore();
    const suspendingTool = createTool({
      id: 'pause-tool',
      description: 'Pause for input',
      inputSchema: z.object({}),
      execute: async (_input, context) => {
        if (!context?.agent?.resumeData) return context?.agent?.suspend({ prompt: 'waiting' });
        return { resumed: true };
      },
    });

    const hostAAgent = new Agent({
      id: 'native-binding-pair-agent',
      name: 'Native Binding Pair Agent',
      instructions: 'Test',
      model: createSuspendingToolModel('pause-tool', {}) as LanguageModelV2,
      tools: { 'pause-tool': suspendingTool },
      durable: { executionEngine: 'default' },
    });
    const mastraA = new Mastra({ agents: { native: hostAAgent }, storage, pubsub, logger: false });
    const runId = 'native-binding-pair-conflict-run';
    const started = await hostAAgent.stream('go', { runId, closeOnSuspend: true });
    for await (const _chunk of started.fullStream) {
      // drain until suspension
    }
    const workflowsStore = (await storage.getStore('workflows'))!;
    await vi.waitFor(async () =>
      expect(await workflowsStore.loadWorkflowRunStatus({ workflowName: DurableStepIds.AGENTIC_LOOP, runId })).toBe(
        'suspended',
      ),
    );
    await mastraA.shutdown();
    globalRunRegistry.clear();

    // Mutate ONLY the nested snapshot's runtimeBindingId.
    const outerRow = await workflowsStore.getWorkflowRunById({ workflowName: DurableStepIds.AGENTIC_LOOP, runId });
    const outerSnap = typeof outerRow?.snapshot === 'string' ? JSON.parse(outerRow.snapshot) : outerRow?.snapshot;
    const nestedRunId = outerSnap?.context?.[DurableStepIds.AGENTIC_EXECUTION]?.metadata?.nestedRunId ?? runId;
    const nestedRow = await workflowsStore.getWorkflowRunById({
      workflowName: DurableStepIds.AGENTIC_EXECUTION,
      runId: nestedRunId,
    });
    const nestedSnap = typeof nestedRow?.snapshot === 'string' ? JSON.parse(nestedRow.snapshot) : nestedRow?.snapshot;
    nestedSnap.context.input.runtimeBindingId = 'tampered-nested-binding';
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: DurableStepIds.AGENTIC_EXECUTION,
      runId: nestedRunId,
      snapshot: nestedSnap,
    });

    const hostBAgent = new Agent({
      id: 'native-binding-pair-agent',
      name: 'Native Binding Pair Agent',
      instructions: 'Test',
      model: createTextModel('should-not-run') as LanguageModelV2,
      tools: { 'pause-tool': suspendingTool },
      durable: { executionEngine: 'default' },
    });
    const mastraB = new Mastra({ agents: { native: hostBAgent }, storage, pubsub, logger: false });
    const prepareSpy = vi.spyOn(hostBAgent, 'prepare');
    await expect(hostBAgent.resume(runId, { ok: true })).rejects.toMatchObject({
      id: 'DURABLE_AGENT_RESUME_SNAPSHOT_PAIR_CONFLICT',
    });
    expect(prepareSpy).not.toHaveBeenCalled();
    expect(globalRunRegistry.has(runId)).toBe(false);
    await mastraB.shutdown();
  });

  it('prevents a remote native observer without local execution ownership from clearing shared replay topics', async () => {
    const storage = new InMemoryStore();
    const runId = 'native-remote-observer-reused-run';
    const hostBAgent = new Agent({
      id: 'native-remote-observer-agent',
      name: 'Native Remote Observer Agent',
      instructions: 'Test',
      model: createTextModel('ok') as LanguageModelV2,
      durable: { executionEngine: 'default' },
    });
    const mastraB = new Mastra({ agents: { native: hostBAgent }, storage, pubsub, logger: false });

    // Host B attaches as a remote observer with no local registry entry or execution fence.
    const remoteObserver = await hostBAgent.observe(runId);

    // Another host reuses runId and publishes to both shared topics.
    const streamTopic = AGENT_STREAM_TOPIC(runId);
    const workflowTopic = `workflow.events.v2.${runId}`;
    await pubsub.publish(streamTopic, { type: 'successor-event', runId, data: { host: 'other' } });
    await pubsub.publish(workflowTopic, { type: 'workflow-event', runId, data: { host: 'other' } });

    const clearTopicSpy = vi.spyOn(pubsub, 'clearTopic');
    remoteObserver.cleanup();

    expect(clearTopicSpy).not.toHaveBeenCalledWith(streamTopic);
    expect(clearTopicSpy).not.toHaveBeenCalledWith(workflowTopic);
    expect(await pubsub.getHistory(streamTopic)).toEqual([
      expect.objectContaining({ type: 'successor-event', data: { host: 'other' } }),
    ]);
    expect(await pubsub.getHistory(workflowTopic)).toEqual([
      expect.objectContaining({ type: 'workflow-event', data: { host: 'other' } }),
    ]);
    await mastraB.shutdown();
  });

  it('rejects an unbound persisted snapshot lacking runtimeBindingId explicitly before registration', async () => {
    const storage = new InMemoryStore();
    const workflowsStore = (await storage.getStore('workflows'))!;
    const agent = new Agent({
      id: 'native-unbound-snapshot-agent',
      name: 'Native Unbound Snapshot Agent',
      instructions: 'Test',
      model: createTextModel('nope') as LanguageModelV2,
      durable: { executionEngine: 'default' },
    });
    const mastra = new Mastra({ agents: { native: agent }, storage, pubsub, logger: false });
    const runId = 'native-unbound-running-run';
    const messageList = new MessageList();
    messageList.add('hello', 'user');
    await workflowsStore.persistWorkflowSnapshot({
      workflowName: DurableStepIds.AGENTIC_LOOP,
      runId,
      snapshot: {
        runId,
        status: 'running',
        value: {},
        context: {
          input: {
            __workflowKind: 'durable-agent',
            runId,
            agentId: 'native-unbound-snapshot-agent',
            agentName: 'Native Unbound Snapshot Agent',
            hasProcessors: false,
            messageListState: messageList.serialize(),
            toolsMetadata: [],
            modelConfig: serializeModelConfig(createTextModel('nope') as LanguageModelV2),
            options: {},
            state: {},
          },
        },
        activePaths: [],
        activeStepsPath: {},
        serializedStepGraph: [],
        suspendedPaths: {},
        resumeLabels: {},
        waitingPaths: {},
        timestamp: Date.now(),
      } as WorkflowRunState,
    });

    await expect(agent.recover(runId)).rejects.toMatchObject({
      id: 'DURABLE_AGENT_RECOVER_INVALID_SNAPSHOT',
    });
    expect(globalRunRegistry.has(runId)).toBe(false);
    await mastra.shutdown();
  });
});
