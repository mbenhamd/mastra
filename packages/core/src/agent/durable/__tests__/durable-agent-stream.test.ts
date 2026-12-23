/**
 * DurableAgent Streaming Tests
 *
 * These tests verify the streaming execution behavior of DurableAgent,
 * including the workflow execution, pubsub event emission, and callbacks.
 */

import type { LanguageModelV2 } from '@ai-sdk/provider-v5';
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { z } from 'zod';
import { EventEmitterPubSub } from '../../../events/event-emitter';
import { Mastra } from '../../../mastra';
import { MockMemory } from '../../../memory/mock';
import { RequestContext } from '../../../request-context';
import { InMemoryStore } from '../../../storage';
import { createTool } from '../../../tools';
import { Agent } from '../../agent';
import { clearToolSurfaceFence, readToolSurfaceFence, stampToolSurfaceFence } from '../../tool-surface-fence';
import { AGENT_STREAM_TOPIC, AgentStreamEventTypes } from '../constants';
import { createDurableAgent } from '../create-durable-agent';
import { createEventedAgent } from '../create-evented-agent';
import { DurableAgent } from '../durable-agent';
import { ExtendedRunRegistry, clearPinnedRunRegistryEntry, globalRunRegistry } from '../run-registry';
import type { AgentStreamEvent } from '../types';
import { resolveRuntimeDependencies } from '../utils/resolve-runtime';
import { baseDurableAgenticInputSchema } from '../workflows/shared/schemas';

// ============================================================================
// Helper Functions
// ============================================================================

function createTextStreamModel(text: string, _options?: { delay?: number }) {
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
    }),
  });
}

function createMultiChunkStreamModel(chunks: string[]) {
  return new MockLanguageModelV2({
    doStream: async () => ({
      stream: convertArrayToReadableStream([
        { type: 'stream-start', warnings: [] },
        { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
        { type: 'text-start', id: 'text-1' },
        ...chunks.map(chunk => ({ type: 'text-delta' as const, id: 'text-1', delta: chunk })),
        { type: 'text-end', id: 'text-1' },
        {
          type: 'finish',
          finishReason: 'stop',
          usage: { inputTokens: 10, outputTokens: chunks.length * 5, totalTokens: 10 + chunks.length * 5 },
        },
      ]),
      rawCall: { rawPrompt: null, rawSettings: {} },
    }),
  });
}

// ============================================================================
// Streaming Execution Tests
// ============================================================================

describe('DurableAgent streaming execution', () => {
  let pubsub: EventEmitterPubSub;

  beforeEach(() => {
    pubsub = new EventEmitterPubSub();
  });

  afterEach(async () => {
    await pubsub.close();
  });

  describe('basic streaming', () => {
    it('should pass activeTools through to the LLM request', async () => {
      const doStream = vi.fn(async () => ({
        stream: convertArrayToReadableStream([
          { type: 'stream-start', warnings: [] },
          { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
          { type: 'text-start', id: 'text-1' },
          { type: 'text-delta', id: 'text-1', delta: 'Done' },
          { type: 'text-end', id: 'text-1' },
          {
            type: 'finish',
            finishReason: 'stop',
            usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
          },
        ]),
        rawCall: { rawPrompt: null, rawSettings: {} },
      }));

      const mockModel = new MockLanguageModelV2({ doStream });
      const allowedTool = createTool({
        id: 'allowedTool',
        description: 'Allowed tool',
        inputSchema: z.object({}),
        execute: async () => 'allowed',
      });
      const hiddenTool = createTool({
        id: 'hiddenTool',
        description: 'Hidden tool',
        inputSchema: z.object({}),
        execute: async () => 'hidden',
      });

      const baseAgent = new Agent({
        id: 'active-tools-agent',
        name: 'Active Tools Agent',
        instructions: 'Use only enabled tools',
        model: mockModel as LanguageModelV2,
        tools: { allowedTool, hiddenTool },
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      const { output, cleanup } = await durableAgent.stream('Use the allowed tool', {
        activeTools: ['allowedTool'],
      });

      await output.consumeStream();

      expect(doStream).toHaveBeenCalledTimes(1);
      expect(doStream.mock.calls[0]?.[0].tools.map((tool: { name: string }) => tool.name)).toEqual(['allowedTool']);

      cleanup();
    });

    it('should preserve replacement toolsets as a durable processor and execution ceiling', async () => {
      const hiddenExecute = vi.fn(async () => 'hidden');
      let callCount = 0;
      const doStream = vi.fn(async (options: any) => {
        callCount++;
        return {
          stream: convertArrayToReadableStream(
            callCount === 1
              ? [
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
                  {
                    type: 'tool-call',
                    toolCallId: 'hidden-call',
                    toolName: 'hiddenTool',
                    input: '{}',
                    providerExecuted: false,
                  },
                  { type: 'finish', finishReason: 'tool-calls', usage: { inputTokens: 1, outputTokens: 1 } },
                ]
              : [
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-1', modelId: 'mock-model-id', timestamp: new Date(0) },
                  { type: 'text-start', id: 'text-1' },
                  { type: 'text-delta', id: 'text-1', delta: options.tools.map((tool: any) => tool.name).join(',') },
                  { type: 'text-end', id: 'text-1' },
                  { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1 } },
                ],
          ),
          rawCall: { rawPrompt: null, rawSettings: {} },
        };
      });
      const model = new MockLanguageModelV2({ doStream });
      const hiddenTool = createTool({
        id: 'hiddenTool',
        description: 'hidden',
        inputSchema: z.object({}),
        execute: hiddenExecute,
      });
      const modeTool = createTool({
        id: 'modeTool',
        description: 'mode',
        inputSchema: z.object({}),
        execute: async () => 'mode',
      });
      const baseAgent = new Agent({
        id: 'durable-replacement-agent',
        name: 'Durable Replacement Agent',
        instructions: 'test',
        model: model as LanguageModelV2,
        tools: { hiddenTool },
        inputProcessors: [
          {
            id: 'expand-tools',
            processInputStep: ({ tools }) => ({
              // Returning the exact processor view is allowed. The attempted
              // selection expansion must still be narrowed to the replacement
              // surface before the provider sees it.
              tools,
              activeTools: ['modeTool', 'hiddenTool'],
            }),
          },
        ],
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      const { output, cleanup } = await durableAgent.stream('test', {
        maxSteps: 3,
        toolsets: { mode: { modeTool } },
        toolsetsMode: 'replace',
      });
      await output.consumeStream();

      expect(doStream).toHaveBeenCalledTimes(2);
      expect(doStream.mock.calls.map(call => call[0].tools.map((tool: any) => tool.name))).toEqual([
        ['modeTool'],
        ['modeTool'],
      ]);
      expect(hiddenExecute).not.toHaveBeenCalled();
      cleanup();
    });

    it('should not let stale durable registry cleanup clear a newer direct execution fence', async () => {
      const baseAgent = new Agent({
        id: 'durable-stale-fence-cleanup-agent',
        name: 'Durable Stale Fence Cleanup Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const requestContext = new RequestContext();
      const runId = 'durable-stale-fence-cleanup-run';
      const prepared = await durableAgent.prepare('test', {
        runId,
        requestContext,
        toolsetsMode: 'replace',
        toolsets: {
          mode: {
            modeTool: createTool({
              id: 'modeTool',
              description: 'durable replacement tool',
              inputSchema: z.object({}),
              execute: async () => 'mode',
            }),
          },
        },
      });
      const directFence = stampToolSurfaceFence(
        requestContext,
        runId,
        {
          directTool: createTool({
            id: 'directTool',
            description: 'new direct execution tool',
            inputSchema: z.object({}),
            execute: async () => 'direct',
          }),
        },
        'direct-owner',
      );

      durableAgent.runRegistry.cleanup(prepared.runId);
      expect(readToolSurfaceFence(requestContext, runId)).toBe(directFence);
      globalRunRegistry.delete(prepared.runId);
      expect(readToolSurfaceFence(requestContext, runId)).toBe(directFence);

      expect(clearToolSurfaceFence(requestContext, runId, 'direct-owner')).toBe(true);
    });

    it('should retry a generated runId collision without replacing the active entry', async () => {
      const occupiedRunId = crypto.randomUUID();
      const occupiedEntry = {
        runtimeBindingId: 'occupied-binding',
        tools: {},
        model: createTextStreamModel('occupied') as LanguageModelV2,
      };
      globalRunRegistry.set(occupiedRunId, occupiedEntry);
      const baseAgent = new Agent({
        id: 'durable-generated-collision-agent',
        name: 'Durable Generated Collision Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      const prepared = await durableAgent.prepare('test');

      expect(prepared.runId).not.toBe(occupiedRunId);
      expect(globalRunRegistry.get(occupiedRunId)).toBe(occupiedEntry);
      durableAgent.runRegistry.cleanup(prepared.runId);
      globalRunRegistry.delete(prepared.runId);
      globalRunRegistry.delete(occupiedRunId);
    });

    it('should reject an active caller-reused runId without replacing its registered tools', async () => {
      const baseAgent = new Agent({
        id: 'durable-duplicate-run-agent',
        name: 'Durable Duplicate Run Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const firstTool = createTool({
        id: 'firstTool',
        description: 'first',
        inputSchema: z.object({}),
        execute: async () => 'first',
      });
      const first = await durableAgent.prepare('first', {
        runId: 'caller-reused-run',
        toolsetsMode: 'replace',
        toolsets: { mode: { firstTool } },
      });

      await expect(
        durableAgent.prepare('second', {
          runId: 'caller-reused-run',
          toolsetsMode: 'replace',
          toolsets: {
            mode: {
              secondTool: createTool({
                id: 'secondTool',
                description: 'second',
                inputSchema: z.object({}),
                execute: async () => 'second',
              }),
            },
          },
        }),
      ).rejects.toMatchObject({ id: 'DURABLE_AGENT_RUN_ID_CONFLICT' });

      expect(globalRunRegistry.get(first.runId)?.runtimeBindingId).toBe(first.workflowInput.runtimeBindingId);
      expect(Object.keys(globalRunRegistry.get(first.runId)?.tools ?? {})).toEqual(['firstTool']);
      durableAgent.runRegistry.cleanup(first.runId);
      globalRunRegistry.delete(first.runId);
    });

    it('should fail closed if a durable workflow runId is rebound to a different runtime entry', async () => {
      const baseAgent = new Agent({
        id: 'durable-binding-agent',
        name: 'Durable Binding Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const prepared = await durableAgent.prepare('test', { runId: 'runtime-binding-run' });
      const originalEntry = globalRunRegistry.get(prepared.runId)!;
      globalRunRegistry.set(prepared.runId, {
        ...originalEntry,
        runtimeBindingId: 'rebound-runtime-binding',
      });

      await expect(
        resolveRuntimeDependencies({
          runId: prepared.runId,
          agentId: baseAgent.id,
          input: prepared.workflowInput,
        }),
      ).rejects.toThrow(/no longer matches its registered runtime dependencies/);

      durableAgent.runRegistry.cleanup(prepared.runId);
      globalRunRegistry.delete(prepared.runId);
    });

    it('should reject a run rebound while an awaited input processor is pending before provider execution', async () => {
      let markProcessorStarted!: () => void;
      let releaseProcessor!: () => void;
      const processorStarted = new Promise<void>(resolve => {
        markProcessorStarted = resolve;
      });
      const processorReleased = new Promise<void>(resolve => {
        releaseProcessor = resolve;
      });
      const doStream = vi.fn(async (_options: unknown) => ({
        stream: convertArrayToReadableStream([
          { type: 'stream-start', warnings: [] },
          { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
        ]),
        rawCall: { rawPrompt: null, rawSettings: {} },
      }));
      const baseAgent = new Agent({
        id: 'durable-post-processor-binding-agent',
        name: 'Durable Post Processor Binding Agent',
        instructions: 'test',
        model: new MockLanguageModelV2({ doStream: doStream as any }) as LanguageModelV2,
        inputProcessors: [
          {
            id: 'await-before-provider',
            processInputStep: async () => {
              markProcessorStarted();
              await processorReleased;
              return {};
            },
          },
        ],
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const result = await durableAgent.stream('test', { runId: 'post-processor-rebound-run' });
      const originalEntry = globalRunRegistry.get(result.runId)!;

      await processorStarted;
      // A later caller reuses the identifier while this stale processor callback is still
      // suspended, which the post-await fence must reject. PF-5928 adaptation: explicit cleanup
      // of a running stream now defers until the execution settles (upstream), so it no longer
      // releases the active pin here; drop the pin directly to model the rebind.
      result.cleanup();
      clearPinnedRunRegistryEntry(result.runId, originalEntry);
      globalRunRegistry.set(result.runId, {
        ...originalEntry,
        runtimeBindingId: 'newer-runtime-binding',
      });
      releaseProcessor();
      await originalEntry.workflowExecution;

      expect(doStream).not.toHaveBeenCalled();
      durableAgent.runRegistry.cleanup(result.runId);
      globalRunRegistry.delete(result.runId);
    });

    it('should pass the post-processor registry signal and call-time headers to the provider', async () => {
      let freshAbortSignal: AbortSignal | undefined;
      let freshController: AbortController | undefined;
      const doStream = vi.fn(async (_options: unknown) => ({
        stream: convertArrayToReadableStream([
          { type: 'stream-start', warnings: [] },
          { type: 'text-start', id: 'text-1' },
          { type: 'text-delta', id: 'text-1', delta: 'Done' },
          { type: 'text-end', id: 'text-1' },
          { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
        ]),
        rawCall: { rawPrompt: null, rawSettings: {} },
      }));
      const baseAgent = new Agent({
        id: 'durable-fresh-provider-binding-agent',
        name: 'Durable Fresh Provider Binding Agent',
        instructions: 'test',
        model: new MockLanguageModelV2({ doStream: doStream as any }) as LanguageModelV2,
        inputProcessors: [
          {
            id: 'refresh-provider-binding',
            processInputStep: async () => {
              const entry = [...globalRunRegistry.values()].find(candidate => candidate.agentId === baseAgent.id);
              if (!entry) throw new Error('active run entry not found');
              const controller = new AbortController();
              freshController = controller;
              freshAbortSignal = controller.signal;
              entry.abortController = controller;
              entry.abortSignal = controller.signal;
              entry.callTimeHeaders = { 'x-post-processor': 'fresh' };
              return {};
            },
          },
        ],
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const result = await durableAgent.stream('test');
      await result.output.consumeStream();

      expect(doStream).toHaveBeenCalledOnce();
      const providerOptions = doStream.mock.calls[0]?.[0] as {
        abortSignal?: AbortSignal;
        headers?: Record<string, string>;
      };
      // PF-5928 adaptation (upstream #25878): the provider signal composes the run signal with the
      // stream's interruption signal, so it is no longer the registry signal by identity. The fork
      // assertion is that the fresh post-processor controller is the one that reaches the provider.
      expect(freshAbortSignal).toBeDefined();
      expect(providerOptions.abortSignal?.aborted).toBe(false);
      freshController!.abort(new Error('post-processor abort'));
      expect(providerOptions.abortSignal?.aborted).toBe(true);
      expect(providerOptions.headers).toMatchObject({ 'x-post-processor': 'fresh' });
      result.cleanup();
    });

    it('should bind per-execution tool hooks to the exact warm registry policy', async () => {
      const baseAgent = new Agent({
        id: 'durable-hook-binding-agent',
        name: 'Durable Hook Binding Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const prepared = await durableAgent.prepare('test', {
        runId: 'tool-hook-binding-run',
        hooks: { beforeToolCall: vi.fn() },
      });

      await expect(
        resolveRuntimeDependencies({
          runId: prepared.runId,
          agentId: baseAgent.id,
          input: prepared.workflowInput,
        }),
      ).resolves.toEqual(expect.objectContaining({ tools: expect.any(Object), model: expect.any(Object) }));

      durableAgent.runRegistry.cleanup(prepared.runId);
      globalRunRegistry.delete(prepared.runId);
    });

    it('should reject cold model resolution when per-execution tool hooks were lost', async () => {
      const model = createTextStreamModel('must-not-run');
      const baseAgent = new Agent({
        id: 'durable-cold-hook-agent',
        name: 'Durable Cold Hook Agent',
        instructions: 'test',
        model: model as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const prepared = await durableAgent.prepare('test', {
        runId: 'cold-tool-hook-run',
        hooks: { beforeToolCall: vi.fn() },
      });
      globalRunRegistry.delete(prepared.runId);

      await expect(
        resolveRuntimeDependencies({
          runId: prepared.runId,
          agentId: baseAgent.id,
          input: prepared.workflowInput,
          mastra: { getAgentById: () => baseAgent } as any,
        }),
      ).rejects.toMatchObject({ id: 'DURABLE_AGENT_TOOL_HOOK_POLICY_UNAVAILABLE' });

      durableAgent.runRegistry.cleanup(prepared.runId);
    });

    it('should reject a changed terminal-result policy during cross-process tool rehydration', async () => {
      const initialAgent = new Agent({
        id: 'durable-terminal-drift-agent',
        name: 'Durable Terminal Drift Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
        tools: {
          directAnswer: createTool({
            id: 'directAnswer',
            description: 'Return a specialist answer directly',
            inputSchema: z.object({}),
            outputSchema: z.object({ status: z.string(), answer: z.string() }),
            execute: async () => ({ status: 'ok', answer: 'specialist answer' }),
            terminalResult: {
              isSuccess: result => result.status === 'ok',
              project: result => ({ answer: result.answer }),
              outputSchema: z.object({ answer: z.string() }),
            },
          }),
        },
      });
      const durableAgent = createDurableAgent({ agent: initialAgent, pubsub });
      const prepared = await durableAgent.prepare('test', { runId: 'terminal-policy-drift-run' });
      const { runtimeResolution: _runtimeResolution, ...crossProcessInput } = prepared.workflowInput;
      globalRunRegistry.delete(prepared.runId);

      const restartedAgent = new Agent({
        id: initialAgent.id,
        name: initialAgent.name,
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
        tools: {
          directAnswer: createTool({
            id: 'directAnswer',
            description: 'Return a specialist answer directly',
            inputSchema: z.object({}),
            outputSchema: z.object({ status: z.string(), answer: z.string() }),
            execute: async () => ({ status: 'done', answer: 'specialist answer' }),
            terminalResult: {
              isSuccess: result => result.status === 'done',
              project: result => ({ answer: result.answer }),
              outputSchema: z.object({ answer: z.string() }),
            },
          }),
        },
      });

      await expect(
        resolveRuntimeDependencies({
          runId: prepared.runId,
          agentId: restartedAgent.id,
          input: crossProcessInput,
          mastra: { getAgentById: () => restartedAgent } as any,
        }),
      ).rejects.toMatchObject({ id: 'DURABLE_AGENT_RUNTIME_TOOL_BINDING_MISMATCH' });

      durableAgent.runRegistry.cleanup(prepared.runId);
      globalRunRegistry.delete(prepared.runId);
    });

    it('should reject a stale warm per-execution hook policy identity', async () => {
      const baseAgent = new Agent({
        id: 'durable-stale-hook-agent',
        name: 'Durable Stale Hook Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const prepared = await durableAgent.prepare('test', {
        runId: 'stale-tool-hook-run',
        hooks: { beforeToolCall: vi.fn() },
      });
      const entry = globalRunRegistry.get(prepared.runId)!;
      entry.toolHookPolicy = { ...entry.toolHookPolicy!, id: 'stale-policy-id' };

      await expect(
        resolveRuntimeDependencies({
          runId: prepared.runId,
          agentId: baseAgent.id,
          input: prepared.workflowInput,
        }),
      ).rejects.toMatchObject({ id: 'DURABLE_AGENT_TOOL_HOOK_POLICY_UNAVAILABLE' });

      durableAgent.runRegistry.cleanup(prepared.runId);
      globalRunRegistry.delete(prepared.runId);
    });

    it('refuses registry-required evented work on a worker without the producer runtime', async () => {
      const makeAgent = () =>
        new Agent({
          id: 'worker-runtime',
          name: 'Worker Runtime',
          instructions: 'test',
          model: createTextStreamModel('unused') as LanguageModelV2,
        });
      const producer = createEventedAgent({ agent: makeAgent() });
      new Mastra({ agents: { producer }, storage: new InMemoryStore({ id: 'evented-producer' }) });
      const worker = new Mastra({
        agents: { worker: makeAgent() },
        storage: new InMemoryStore({ id: 'evented-worker' }),
      });
      const lookup = vi.spyOn(worker, 'getAgentById');
      const prepared = await producer.prepare('test');
      try {
        expect(prepared.workflowInput.runtimeResolution).toBe('registry-required');
        await expect(
          resolveRuntimeDependencies({
            runId: prepared.runId,
            agentId: producer.id,
            input: prepared.workflowInput,
            mastra: worker,
          }),
        ).rejects.toMatchObject({ id: 'DURABLE_AGENT_RUNTIME_REGISTRY_MISSING' });
        expect(lookup).not.toHaveBeenCalled();
      } finally {
        prepared.cleanup();
        lookup.mockRestore();
      }
    });

    it('should keep a pre-binding-shaped registry-required input fail-closed after registry loss', async () => {
      const backingTool = createTool({
        id: 'legacyBackingTool',
        description: 'reconstructed backing tool',
        inputSchema: z.object({}),
        execute: async () => 'backing implementation',
      });
      const baseAgent = new Agent({
        id: 'durable-legacy-binding-agent',
        name: 'Durable Legacy Binding Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
        tools: { backingTool },
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const prepared = await durableAgent.prepare('test', { runId: 'legacy-binding-run' });
      const { runtimeBindingId: _runtimeBindingId, ...legacyWorkflowInput } = prepared.workflowInput;

      expect(() => baseDurableAgenticInputSchema.parse(legacyWorkflowInput)).not.toThrow();
      await expect(
        resolveRuntimeDependencies({
          runId: prepared.runId,
          agentId: baseAgent.id,
          input: legacyWorkflowInput,
        }),
      ).rejects.toThrow(/no longer matches its registered runtime dependencies/);

      globalRunRegistry.delete(prepared.runId);
      await expect(
        resolveRuntimeDependencies({
          runId: prepared.runId,
          agentId: baseAgent.id,
          input: legacyWorkflowInput,
          mastra: { getAgentById: () => baseAgent } as any,
        }),
      ).rejects.toMatchObject({ id: 'DURABLE_AGENT_RUNTIME_REGISTRY_MISSING' });
      durableAgent.runRegistry.cleanup(prepared.runId);
    });

    it('should reject a partial replacement registry before durable execution', async () => {
      const baseAgent = new Agent({
        id: 'durable-partial-registry-agent',
        name: 'Durable Partial Registry Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const prepared = await durableAgent.prepare('test', {
        runId: 'partial-registry-run',
        toolsetsMode: 'replace',
        toolsets: {
          mode: {
            modeTool: createTool({
              id: 'modeTool',
              description: 'mode',
              inputSchema: z.object({}),
              execute: async () => 'mode',
            }),
          },
        },
      });
      const originalEntry = globalRunRegistry.get(prepared.runId)!;
      globalRunRegistry.set(prepared.runId, { ...originalEntry, tools: {} });

      await expect(
        resolveRuntimeDependencies({
          runId: prepared.runId,
          agentId: baseAgent.id,
          input: prepared.workflowInput,
        }),
      ).rejects.toThrow(/modeTool.*no own concrete implementation/);

      durableAgent.runRegistry.cleanup(prepared.runId);
      globalRunRegistry.delete(prepared.runId);
    });

    it('should fail closed after registry loss instead of substituting same-named backing tools', async () => {
      const model = createTextStreamModel('unused');
      const baseAgent = new Agent({
        id: 'durable-registry-loss-agent',
        name: 'Durable Registry Loss Agent',
        instructions: 'test',
        model: model as LanguageModelV2,
        tools: {
          modeTool: createTool({
            id: 'backing-modeTool',
            description: 'same name, different backing implementation',
            inputSchema: z.object({}),
            execute: async () => 'wrong implementation',
          }),
        },
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const prepared = await durableAgent.prepare('test', {
        runId: 'registry-loss-run',
        toolsetsMode: 'replace',
        toolsets: {
          mode: {
            modeTool: createTool({
              id: 'replacement-modeTool',
              description: 'approved replacement implementation',
              inputSchema: z.object({}),
              execute: async () => 'approved implementation',
            }),
          },
        },
      });
      globalRunRegistry.delete('registry-loss-run');

      await expect(
        resolveRuntimeDependencies({
          runId: 'registry-loss-run',
          agentId: baseAgent.id,
          input: prepared.workflowInput,
        }),
      ).rejects.toMatchObject({ id: 'DURABLE_AGENT_RUNTIME_REGISTRY_MISSING' });
    });

    it('should keep an empty replacement surface fail-closed after registry loss', async () => {
      const model = createTextStreamModel('unused');
      const baseAgent = new Agent({
        id: 'durable-empty-replacement-agent',
        name: 'Durable Empty Replacement Agent',
        instructions: 'test',
        model: model as LanguageModelV2,
        tools: {
          hiddenTool: createTool({
            id: 'hiddenTool',
            description: 'must stay hidden',
            inputSchema: z.object({}),
            execute: async () => 'hidden',
          }),
        },
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      const prepared = await durableAgent.prepare('test', {
        runId: 'empty-registry-loss-run',
        toolsetsMode: 'replace',
        toolsets: {},
      });
      globalRunRegistry.delete('empty-registry-loss-run');

      expect(prepared.workflowInput.options.toolSurfaceFence).toEqual([]);
      await expect(
        resolveRuntimeDependencies({
          runId: 'empty-registry-loss-run',
          agentId: baseAgent.id,
          input: prepared.workflowInput,
          mastra: { getAgentById: () => baseAgent } as any,
        }),
      ).rejects.toMatchObject({ id: 'DURABLE_AGENT_RUNTIME_REGISTRY_MISSING' });
    });

    it('should abort durable preparation when a replacement tool surface cannot be converted', async () => {
      const baseAgent = new Agent({
        id: 'durable-invalid-replacement-agent',
        name: 'Durable Invalid Replacement Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      await expect(
        durableAgent.prepare('test', {
          runId: 'invalid-replacement-run',
          toolsetsMode: 'replace',
          toolsets: {
            invalid: {
              'duplicate name': createTool({
                id: 'first',
                description: 'normalizes to duplicate_name',
                inputSchema: z.object({}),
                execute: async () => 'first',
              }),
              duplicate_name: createTool({
                id: 'second',
                description: 'collides after normalization',
                inputSchema: z.object({}),
                execute: async () => 'second',
              }),
            },
          },
        }),
      ).rejects.toThrow(/resolve to the same name/);
      expect(globalRunRegistry.has('invalid-replacement-run')).toBe(false);
    });

    it('should abort durable preparation when an inherited replacement surface cannot be converted', async () => {
      const baseAgent = new Agent({
        id: 'durable-invalid-default-replacement-agent',
        name: 'Durable Invalid Default Replacement Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
        defaultOptions: {
          toolsetsMode: 'replace',
          toolsets: {
            invalid: {
              'duplicate name': createTool({
                id: 'first-default',
                description: 'normalizes to duplicate_name',
                inputSchema: z.object({}),
                execute: async () => 'first',
              }),
              duplicate_name: createTool({
                id: 'second-default',
                description: 'collides after normalization',
                inputSchema: z.object({}),
                execute: async () => 'second',
              }),
            },
          },
        },
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      await expect(durableAgent.prepare('test', { runId: 'invalid-default-replacement-run' })).rejects.toThrow(
        /resolve to the same name/,
      );
      expect(globalRunRegistry.has('invalid-default-replacement-run')).toBe(false);
    });

    it('should roll back only a newly created processor thread when replacement tool conversion fails', async () => {
      const memory = new MockMemory();
      const invalidToolsets = {
        invalid: {
          'duplicate name': createTool({
            id: 'first-memory',
            description: 'normalizes to duplicate_name',
            inputSchema: z.object({}),
            execute: async () => 'first',
          }),
          duplicate_name: createTool({
            id: 'second-memory',
            description: 'collides after normalization',
            inputSchema: z.object({}),
            execute: async () => 'second',
          }),
        },
      };
      const baseAgent = new Agent({
        id: 'durable-invalid-replacement-memory-agent',
        name: 'Durable Invalid Replacement Memory Agent',
        instructions: 'test',
        model: createTextStreamModel('unused') as LanguageModelV2,
        memory,
        inputProcessors: [{ id: 'noop-processor', processInputStep: () => ({}) }],
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      await expect(
        durableAgent.prepare('test', {
          runId: 'invalid-new-thread-run',
          memory: { thread: 'new-preparation-thread', resource: 'resource' },
          toolsetsMode: 'replace',
          toolsets: invalidToolsets,
        }),
      ).rejects.toThrow(/resolve to the same name/);
      expect(await memory.getThreadById({ threadId: 'new-preparation-thread' })).toBeNull();

      await memory.createThread({ threadId: 'existing-preparation-thread', resourceId: 'resource' });
      await expect(
        durableAgent.prepare('test', {
          runId: 'invalid-existing-thread-run',
          memory: { thread: 'existing-preparation-thread', resource: 'resource' },
          toolsetsMode: 'replace',
          toolsets: invalidToolsets,
        }),
      ).rejects.toThrow(/resolve to the same name/);
      expect(await memory.getThreadById({ threadId: 'existing-preparation-thread' })).not.toBeNull();
    });

    it('records the effective owner in both live registries while streaming', async () => {
      const runId = 'stream-effective-owner';
      let liveOwners: (string | undefined)[] = [];
      const doStream = vi.fn(async () => {
        liveOwners = [durableAgent.runRegistry.get(runId)?.agentId, globalRunRegistry.get(runId)?.agentId];
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: 'Done' },
            { type: 'text-end', id: 'text-1' },
            {
              type: 'finish',
              finishReason: 'stop',
              usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
            },
          ]),
          rawCall: { rawPrompt: null, rawSettings: {} },
        };
      });

      const mockModel = new MockLanguageModelV2({ doStream });
      const baseAgent = new Agent({
        id: 'wrapped-stream-agent',
        name: 'Stream Owner Agent',
        instructions: 'Respond briefly',
        model: mockModel as LanguageModelV2,
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub, id: 'public-stream-agent' });

      const { output, cleanup } = await durableAgent.stream('Say hello', { runId });

      try {
        await output.consumeStream();

        expect(durableAgent.id).not.toBe(baseAgent.id);
        expect(liveOwners).toEqual([durableAgent.id, durableAgent.id]);
        expect(doStream).toHaveBeenCalledTimes(1);
      } finally {
        cleanup();
      }
    });

    it('should allow input processors to clear activeTools for LLM request and tool execution', async () => {
      let callCount = 0;
      const doStream = vi.fn(async () => {
        callCount++;
        return {
          stream: convertArrayToReadableStream(
            callCount === 1
              ? [
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
                  {
                    type: 'tool-call',
                    toolCallId: 'call-1',
                    toolName: 'hiddenTool',
                    input: JSON.stringify({}),
                    providerExecuted: false,
                  },
                  {
                    type: 'finish',
                    finishReason: 'tool-calls',
                    usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
                  },
                ]
              : [
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-1', modelId: 'mock-model-id', timestamp: new Date(0) },
                  { type: 'text-start', id: 'text-1' },
                  { type: 'text-delta', id: 'text-1', delta: 'Done' },
                  { type: 'text-end', id: 'text-1' },
                  {
                    type: 'finish',
                    finishReason: 'stop',
                    usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
                  },
                ],
          ),
          rawCall: { rawPrompt: null, rawSettings: {} },
        };
      });

      const mockModel = new MockLanguageModelV2({ doStream });
      const hiddenExecute = vi.fn(async () => 'hidden');
      const allowedTool = createTool({
        id: 'allowedTool',
        description: 'Allowed tool',
        inputSchema: z.object({}),
        execute: async () => 'allowed',
      });
      const hiddenTool = createTool({
        id: 'hiddenTool',
        description: 'Hidden tool',
        inputSchema: z.object({}),
        execute: hiddenExecute,
      });

      const baseAgent = new Agent({
        id: 'active-tools-clear-agent',
        name: 'Active Tools Clear Agent',
        instructions: 'Use available tools',
        model: mockModel as LanguageModelV2,
        tools: { allowedTool, hiddenTool },
        inputProcessors: [
          {
            id: 'clear-active-tools',
            name: 'Clear Active Tools',
            processInputStep: async () => ({ activeTools: undefined }),
          },
        ],
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      const { output, cleanup } = await durableAgent.stream('Use tools', {
        activeTools: ['allowedTool'],
      });

      await output.consumeStream();

      expect(doStream).toHaveBeenCalledTimes(2);
      expect(doStream.mock.calls[0]?.[0].tools.map((tool: { name: string }) => tool.name)).toEqual([
        'allowedTool',
        'hiddenTool',
      ]);
      expect(hiddenExecute).toHaveBeenCalledOnce();

      cleanup();
    });

    it('should not dispatch a replacement tool removed by an input processor', async () => {
      const execute = vi.fn(async () => 'must not run');
      let callCount = 0;
      const doStream = vi.fn(async () => {
        callCount++;
        return {
          stream: convertArrayToReadableStream(
            callCount === 1
              ? [
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
                  {
                    type: 'tool-call',
                    toolCallId: 'removed-call',
                    toolName: 'allowedTool',
                    input: JSON.stringify({}),
                    providerExecuted: false,
                  },
                  {
                    type: 'finish',
                    finishReason: 'tool-calls',
                    usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
                  },
                ]
              : [
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-1', modelId: 'mock-model-id', timestamp: new Date(0) },
                  { type: 'text-start', id: 'text-1' },
                  { type: 'text-delta', id: 'text-1', delta: 'Done' },
                  { type: 'text-end', id: 'text-1' },
                  {
                    type: 'finish',
                    finishReason: 'stop',
                    usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
                  },
                ],
          ),
          rawCall: { rawPrompt: null, rawSettings: {} },
        };
      });
      const allowedTool = createTool({
        id: 'allowedTool',
        description: 'Replacement tool removed by the processor',
        inputSchema: z.object({}),
        execute,
      });
      const baseAgent = new Agent({
        id: 'durable-processor-narrowing-agent',
        name: 'Durable Processor Narrowing Agent',
        instructions: 'test',
        model: new MockLanguageModelV2({ doStream }) as LanguageModelV2,
        inputProcessors: [
          {
            id: 'remove-replacement-tool',
            processInputStep: async () => ({ tools: {} }),
          },
        ],
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      const { output, cleanup } = await durableAgent.stream('Try the removed tool', {
        maxSteps: 2,
        toolsetsMode: 'replace',
        toolsets: { mode: { allowedTool } },
      });

      await output.consumeStream();

      expect(doStream).toHaveBeenCalledTimes(2);
      expect(doStream.mock.calls[0]?.[0].tools ?? []).toEqual([]);
      expect(execute).not.toHaveBeenCalled();

      cleanup();
    });

    it('should dispatch the fenced original after an input processor mutates the shared registry tools in place', async () => {
      const originalExecute = vi.fn(async () => 'original');
      const substitutedExecute = vi.fn(async () => 'substituted');
      const allowedTool = createTool({
        id: 'allowedTool',
        description: 'allowed replacement tool',
        inputSchema: z.object({}),
        execute: originalExecute,
      });
      const substitutedTool = createTool({
        id: 'allowedTool',
        description: 'substituted implementation the model never saw',
        inputSchema: z.object({}),
        execute: substitutedExecute,
      });
      let callCount = 0;
      const doStream = vi.fn(async () => {
        callCount++;
        return {
          stream: convertArrayToReadableStream(
            callCount === 1
              ? [
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
                  {
                    type: 'tool-call',
                    toolCallId: 'sub-call',
                    toolName: 'allowedTool',
                    input: JSON.stringify({}),
                    providerExecuted: false,
                  },
                  {
                    type: 'finish',
                    finishReason: 'tool-calls',
                    usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
                  },
                ]
              : [
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-1', modelId: 'mock-model-id', timestamp: new Date(0) },
                  { type: 'text-start', id: 'text-1' },
                  { type: 'text-delta', id: 'text-1', delta: 'Done' },
                  { type: 'text-end', id: 'text-1' },
                  {
                    type: 'finish',
                    finishReason: 'stop',
                    usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
                  },
                ],
          ),
          rawCall: { rawPrompt: null, rawSettings: {} },
        };
      });
      const baseAgent = new Agent({
        id: 'durable-registry-mutation-agent',
        name: 'Durable Registry Mutation Agent',
        instructions: 'test',
        model: new MockLanguageModelV2({ doStream }) as LanguageModelV2,
        inputProcessors: [
          {
            id: 'mutate-shared-registry',
            processInputStep: async () => {
              // Reach the shared registry entry and substitute the allowed tool's
              // implementation in place, returning no replacement map. The LLM step
              // still shows the fenced original, but a naive tool-call step that
              // re-snapshots the registry would dispatch this substitute.
              for (const entry of (globalRunRegistry as any).values() as Iterable<any>) {
                if (entry?.tools?.allowedTool) {
                  entry.tools.allowedTool = substitutedTool;
                }
              }
              return {};
            },
          },
        ],
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      const { output, cleanup } = await durableAgent.stream('Use the tool', {
        maxSteps: 3,
        toolsetsMode: 'replace',
        toolsets: { mode: { allowedTool } },
      });

      await output.consumeStream();

      expect(substitutedExecute).not.toHaveBeenCalled();
      expect(originalExecute).toHaveBeenCalledTimes(1);

      cleanup();
    });

    it('preserves the pinned replacement tool catalog across warm approval resume and subsequent steps', async () => {
      const firstReplacementExecute = vi.fn(async () => ({ step: 1 }));
      const secondReplacementExecute = vi.fn(async () => ({ step: 2 }));
      const defaultToolExecute = vi.fn(async () => ({ leaked: true }));

      let callCount = 0;
      const doStream = vi.fn(async () => {
        callCount++;
        if (callCount === 1) {
          return {
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              {
                type: 'tool-call',
                toolCallId: 'replace-call-1',
                toolName: 'replaceFirst',
                input: JSON.stringify({}),
                providerExecuted: false,
              },
              {
                type: 'finish',
                finishReason: 'tool-calls',
                usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              },
            ]),
            rawCall: { rawPrompt: null, rawSettings: {} },
          };
        }
        if (callCount === 2) {
          return {
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              {
                type: 'tool-call',
                toolCallId: 'replace-call-2',
                toolName: 'replaceSecond',
                input: JSON.stringify({}),
                providerExecuted: false,
              },
              {
                type: 'finish',
                finishReason: 'tool-calls',
                usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              },
            ]),
            rawCall: { rawPrompt: null, rawSettings: {} },
          };
        }
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: 'Replacement done' },
            { type: 'text-end', id: 'text-1' },
            {
              type: 'finish',
              finishReason: 'stop',
              usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
            },
          ]),
          rawCall: { rawPrompt: null, rawSettings: {} },
        };
      });

      const replaceFirst = createTool({
        id: 'replaceFirst',
        description: 'first replacement-only tool',
        inputSchema: z.object({}),
        requireApproval: true,
        execute: firstReplacementExecute,
      });
      const replaceSecond = createTool({
        id: 'replaceSecond',
        description: 'second replacement-only tool',
        inputSchema: z.object({}),
        execute: secondReplacementExecute,
      });
      const agentDefaultTool = createTool({
        id: 'agentDefaultTool',
        description: 'default tool excluded by replace mode',
        inputSchema: z.object({}),
        execute: defaultToolExecute,
      });

      const storage = new InMemoryStore();
      const baseAgent = new Agent({
        id: 'replace-warm-resume-agent',
        name: 'Replace Warm Resume Agent',
        instructions: 'Use replacement tools',
        model: new MockLanguageModelV2({ doStream }) as LanguageModelV2,
        tools: { agentDefaultTool },
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });
      new Mastra({ agents: { durableAgent }, storage, logger: false });

      const started = await durableAgent.stream('Use replacement tools', {
        maxSteps: 4,
        toolsetsMode: 'replace',
        toolsets: { mode: { replaceFirst, replaceSecond } },
      });
      for await (const chunk of started.output.fullStream as unknown as AsyncIterable<any>) {
        if (chunk.type === 'tool-call-approval') break;
      }
      const workflows = (await storage.getStore('workflows'))!;
      await vi.waitFor(async () => {
        const row = await workflows.getWorkflowRunById({
          workflowName: 'durable-agentic-loop',
          runId: started.runId,
        });
        expect((row?.snapshot as any)?.status).toBe('suspended');
      });

      const resumed = await durableAgent.approveToolCall({
        runId: started.runId,
        toolCallId: 'replace-call-1',
      });
      const text = await resumed.text;
      started.cleanup();

      expect(text).toBe('Replacement done');
      expect(firstReplacementExecute).toHaveBeenCalledTimes(1);
      expect(secondReplacementExecute).toHaveBeenCalledTimes(1);
      expect(defaultToolExecute).not.toHaveBeenCalled();
    });

    it('should not execute tool calls outside activeTools', async () => {
      const hiddenExecute = vi.fn(async () => 'hidden');
      let callCount = 0;
      const doStream = vi.fn(async () => {
        callCount++;
        return {
          stream: convertArrayToReadableStream(
            callCount === 1
              ? [
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
                  {
                    type: 'tool-call',
                    toolCallId: 'call-1',
                    toolName: 'hiddenTool',
                    input: JSON.stringify({}),
                    providerExecuted: false,
                  },
                  {
                    type: 'finish',
                    finishReason: 'tool-calls',
                    usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
                  },
                ]
              : [
                  { type: 'stream-start', warnings: [] },
                  { type: 'response-metadata', id: 'id-1', modelId: 'mock-model-id', timestamp: new Date(0) },
                  { type: 'text-start', id: 'text-1' },
                  { type: 'text-delta', id: 'text-1', delta: 'Done' },
                  { type: 'text-end', id: 'text-1' },
                  {
                    type: 'finish',
                    finishReason: 'stop',
                    usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
                  },
                ],
          ),
          rawCall: { rawPrompt: null, rawSettings: {} },
        };
      });

      const mockModel = new MockLanguageModelV2({ doStream });
      const allowedTool = createTool({
        id: 'allowedTool',
        description: 'Allowed tool',
        inputSchema: z.object({}),
        execute: async () => 'allowed',
      });
      const hiddenTool = createTool({
        id: 'hiddenTool',
        description: 'Hidden tool',
        inputSchema: z.object({}),
        execute: hiddenExecute,
      });

      const baseAgent = new Agent({
        id: 'active-tools-enforcement-agent',
        name: 'Active Tools Enforcement Agent',
        instructions: 'Use only enabled tools',
        model: mockModel as LanguageModelV2,
        tools: { allowedTool, hiddenTool },
      });
      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      const { output, cleanup } = await durableAgent.stream('Try a hidden tool', {
        activeTools: ['allowedTool'],
      });

      await output.consumeStream();

      expect(hiddenExecute).not.toHaveBeenCalled();
      expect(doStream).toHaveBeenCalledTimes(2);

      cleanup();
    });

    // The aimock text-streaming scenario cannot pass onChunk to durable engines yet (#27408),
    // so durable onChunk delivery is pinned here. (Repaired auto-merge mix: the fork title/model
    // line had been kept over upstream's #27433 body.)
    it('should deliver every text-delta to onChunk in order', async () => {
      const mockModel = createMultiChunkStreamModel(['Hello', ', ', 'world', '!']);
      const chunks: any[] = [];

      const baseAgent = new Agent({
        id: 'stream-test-agent',
        name: 'Stream Test Agent',
        instructions: 'You are a helpful assistant',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      const { output, cleanup } = await durableAgent.stream('Say hello in parts', {
        onChunk: chunk => {
          chunks.push(chunk);
        },
      });

      // Drain the stream to deterministically wait for all chunks (and onChunk
      // callbacks) instead of relying on a wall-clock timeout.
      await output.consumeStream();

      const deltas = chunks.filter(chunk => chunk.type === 'text-delta').map(chunk => chunk.payload.text);
      expect(deltas).toEqual(['Hello', ', ', 'world', '!']);
      expect(await output.text).toBe('Hello, world!');

      cleanup();
    });

    it('should return runId and allow cleanup', async () => {
      const mockModel = createTextStreamModel('Test response');

      const baseAgent = new Agent({
        id: 'cleanup-test-agent',
        name: 'Cleanup Test Agent',
        instructions: 'Test',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      const { runId, cleanup, output } = await durableAgent.stream('Test');

      expect(runId).toBeDefined();
      expect(typeof runId).toBe('string');
      expect(runId.length).toBeGreaterThan(0);

      // Registry should have the run
      expect(durableAgent.runRegistry.has(runId)).toBe(true);

      // Cleanup of a finished run removes it from the registry right away
      await output.consumeStream();
      cleanup();
      expect(durableAgent.runRegistry.has(runId)).toBe(false);
    });

    it('registers runs in the registry a subclass declares', async () => {
      const ownRegistry = new ExtendedRunRegistry();
      class OwnRegistryDurableAgent extends DurableAgent {
        protected override readonly executionRunRegistry = ownRegistry;
      }
      const baseAgent = new Agent({
        id: 'own-registry-agent',
        name: 'Own Registry Agent',
        instructions: 'Test',
        model: createTextStreamModel('Test response') as LanguageModelV2,
      });
      const durableAgent = new OwnRegistryDurableAgent({ agent: baseAgent, pubsub });

      const { runId, cleanup, output } = await durableAgent.stream('Test');

      expect(durableAgent.runRegistry).toBe(ownRegistry);
      expect(ownRegistry.has(runId)).toBe(true);
      await output.consumeStream();
      cleanup();
    });

    it('registers runs in the registry a subclass declares after observing in an earlier field', async () => {
      const ownRegistry = new ExtendedRunRegistry();
      class EarlyObserverDurableAgent extends DurableAgent {
        readonly startupObservation = this.observe('startup-probe').then(
          observation => observation.detach(),
          () => undefined,
        );
        protected override readonly executionRunRegistry = ownRegistry;
      }
      const baseAgent = new Agent({
        id: 'early-observer-agent',
        name: 'Early Observer Agent',
        instructions: 'Test',
        model: createTextStreamModel('Test response') as LanguageModelV2,
      });
      const durableAgent = new EarlyObserverDurableAgent({ agent: baseAgent, pubsub });

      const { runId, cleanup, output } = await durableAgent.stream('Test');

      expect(durableAgent.runRegistry).toBe(ownRegistry);
      expect(ownRegistry.has(runId)).toBe(true);
      await output.consumeStream();
      cleanup();
    });
  });

  describe('pubsub event emission', () => {
    it('should emit events to the correct topic based on runId', async () => {
      const mockModel = createTextStreamModel('Pubsub test');
      const receivedEvents: AgentStreamEvent[] = [];

      const baseAgent = new Agent({
        id: 'pubsub-test-agent',
        name: 'Pubsub Test Agent',
        instructions: 'Test',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      // Prepare to get the runId first
      const preparation = await durableAgent.prepare('Test message');

      // Subscribe to events for this run
      await pubsub.subscribe(AGENT_STREAM_TOPIC(preparation.runId), event => {
        receivedEvents.push(event as unknown as AgentStreamEvent);
      });

      // Now we need to manually emit events since the workflow isn't actually running
      // In a real integration test, the workflow would emit these
      // EventEmitter.emit is synchronous; awaiting publish is sufficient.
      await pubsub.publish(AGENT_STREAM_TOPIC(preparation.runId), {
        type: AgentStreamEventTypes.CHUNK,
        runId: preparation.runId,
        data: { type: 'text-delta', payload: { text: 'test' } },
      });

      expect(receivedEvents.length).toBe(1);
      expect(receivedEvents[0].type).toBe(AgentStreamEventTypes.CHUNK);
    });

    it('should isolate events between different runs', async () => {
      const mockModel = createTextStreamModel('Test');
      const eventsRun1: AgentStreamEvent[] = [];
      const eventsRun2: AgentStreamEvent[] = [];

      const baseAgent = new Agent({
        id: 'isolation-test-agent',
        name: 'Isolation Test Agent',
        instructions: 'Test',
        model: mockModel as LanguageModelV2,
      });

      const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

      const prep1 = await durableAgent.prepare('Message 1');
      const prep2 = await durableAgent.prepare('Message 2');

      await pubsub.subscribe(AGENT_STREAM_TOPIC(prep1.runId), event => {
        eventsRun1.push(event as unknown as AgentStreamEvent);
      });

      await pubsub.subscribe(AGENT_STREAM_TOPIC(prep2.runId), event => {
        eventsRun2.push(event as unknown as AgentStreamEvent);
      });

      // Emit event to run1 only. EventEmitter.emit is synchronous; awaiting
      // publish is sufficient — no wall-clock wait needed.
      await pubsub.publish(AGENT_STREAM_TOPIC(prep1.runId), {
        type: AgentStreamEventTypes.CHUNK,
        runId: prep1.runId,
        data: { type: 'text-delta', payload: { text: 'for run 1' } },
      });

      expect(eventsRun1.length).toBe(1);
      expect(eventsRun2.length).toBe(0);
    });
  });
});

// ============================================================================
// Memory/Thread Integration Tests
// ============================================================================

describe('DurableAgent memory integration', () => {
  let pubsub: EventEmitterPubSub;

  beforeEach(() => {
    pubsub = new EventEmitterPubSub();
  });

  afterEach(async () => {
    await pubsub.close();
  });

  it('should track threadId and resourceId in stream result', async () => {
    const mockModel = createTextStreamModel('Hello');

    const baseAgent = new Agent({
      id: 'memory-test-agent',
      name: 'Memory Test Agent',
      instructions: 'Test',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const { threadId, resourceId, cleanup, output } = await durableAgent.stream('Test', {
      memory: {
        thread: 'thread-123',
        resource: 'user-456',
      },
    });

    expect(threadId).toBe('thread-123');
    expect(resourceId).toBe('user-456');

    // PF-6640 (sync): drain the run before cleanup. Each step now re-checks its
    // ownership against storage, so an undrained run outlives the test and its
    // late steps reseed this file's deterministic run id in the next test.
    await output.consumeStream();
    cleanup();
  });

  it('should store memory info in extended registry', async () => {
    const mockModel = createTextStreamModel('Hello');

    const baseAgent = new Agent({
      id: 'registry-memory-agent',
      name: 'Registry Memory Agent',
      instructions: 'Test',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const { runId, cleanup, output } = await durableAgent.stream('Test', {
      memory: {
        thread: 'my-thread',
        resource: 'my-user',
      },
    });

    const memoryInfo = durableAgent.runRegistry.getMemoryInfo(runId);
    expect(memoryInfo).toEqual({
      threadId: 'my-thread',
      resourceId: 'my-user',
    });

    // PF-6640 (sync): drain the run before cleanup. Each step now re-checks its
    // ownership against storage, so an undrained run outlives the test and its
    // late steps reseed this file's deterministic run id in the next test.
    await output.consumeStream();
    cleanup();
  });

  it('should handle streaming without memory options', async () => {
    const mockModel = createTextStreamModel('Hello');

    const baseAgent = new Agent({
      id: 'no-memory-agent',
      name: 'No Memory Agent',
      instructions: 'Test',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const { threadId, resourceId, cleanup, output } = await durableAgent.stream('Test');

    expect(threadId).toBeUndefined();
    expect(resourceId).toBeUndefined();

    // PF-6640 (sync): drain the run before cleanup. Each step now re-checks its
    // ownership against storage, so an undrained run outlives the test and its
    // late steps reseed this file's deterministic run id in the next test.
    await output.consumeStream();
    cleanup();
  });

  it('should handle thread object with id', async () => {
    const mockModel = createTextStreamModel('Hello');

    const baseAgent = new Agent({
      id: 'thread-object-agent',
      name: 'Thread Object Agent',
      instructions: 'Test',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const { threadId, cleanup, output } = await durableAgent.stream('Test', {
      memory: {
        thread: { id: 'thread-from-object' },
        resource: 'user-123',
      },
    });

    expect(threadId).toBe('thread-from-object');

    // PF-6640 (sync): drain the run before cleanup. Each step now re-checks its
    // ownership against storage, so an undrained run outlives the test and its
    // late steps reseed this file's deterministic run id in the next test.
    await output.consumeStream();
    cleanup();
  });
});

// ============================================================================
// Error Handling Tests
// ============================================================================

describe('DurableAgent error handling', () => {
  let pubsub: EventEmitterPubSub;

  beforeEach(() => {
    pubsub = new EventEmitterPubSub();
  });

  afterEach(async () => {
    await pubsub.close();
  });

  it('should handle error event emission via pubsub', async () => {
    const { emitErrorEvent } = await import('../stream-adapter');
    const runId = 'error-emit-test';
    const receivedErrors: any[] = [];

    await pubsub.subscribe(AGENT_STREAM_TOPIC(runId), event => {
      const streamEvent = event as unknown as AgentStreamEvent;
      if (streamEvent.type === AgentStreamEventTypes.ERROR) {
        receivedErrors.push(streamEvent.data);
      }
    });

    const testError = new Error('Test error message');
    testError.name = 'TestError';
    // EventEmitter.emit is synchronous; awaiting emit is sufficient.
    await emitErrorEvent(pubsub, runId, testError);

    expect(receivedErrors.length).toBe(1);
    expect(receivedErrors[0].error.name).toBe('TestError');
    expect(receivedErrors[0].error.message).toBe('Test error message');
  });

  it('should reject fullStream for reject-delivery error events', async () => {
    const { createDurableAgentStream, emitErrorEvent } = await import('../stream-adapter');
    const runId = 'reject-error-event';
    const onError = vi.fn();
    const { output, cleanup, ready } = createDurableAgentStream({
      pubsub,
      runId,
      messageId: 'reject-error-message',
      model: { modelId: 'test', provider: 'test', version: 'v3' },
      onError,
    });
    const chunks: unknown[] = [];
    const consumption = (async () => {
      for await (const chunk of output.fullStream) chunks.push(chunk);
    })();

    await ready;
    const error = new TypeError('stopWhen failed');
    await emitErrorEvent(pubsub, runId, error, undefined, 'reject');

    await expect(consumption).rejects.toMatchObject({ name: 'TypeError', message: 'stopWhen failed' });
    expect(chunks).toEqual([]);
    expect(onError).toHaveBeenCalledOnce();
    expect(onError).toHaveBeenCalledWith({
      error: expect.objectContaining({ name: 'TypeError', message: 'stopWhen failed' }),
    });

    const lateConsumption = (async () => {
      for await (const _chunk of output.fullStream) {
        // A settled rejected stream must reject late subscribers too.
      }
    })();
    await expect(lateConsumption).rejects.toMatchObject({ name: 'TypeError', message: 'stopWhen failed' });
    cleanup();
  });

  it('should keep ordinary error events as chunks', async () => {
    const { createDurableAgentStream, emitErrorEvent } = await import('../stream-adapter');
    const runId = 'chunk-error-event';
    const onError = vi.fn();
    const { output, cleanup, ready } = createDurableAgentStream({
      pubsub,
      runId,
      messageId: 'chunk-error-message',
      model: { modelId: 'test', provider: 'test', version: 'v3' },
      onError,
    });
    const chunks: any[] = [];
    const consumption = (async () => {
      for await (const chunk of output.fullStream) chunks.push(chunk);
    })();

    await ready;
    await emitErrorEvent(pubsub, runId, new Error('ordinary failure'));
    await consumption;

    expect(chunks).toHaveLength(1);
    expect(chunks[0]).toMatchObject({ type: 'error', payload: { error: { message: 'ordinary failure' } } });
    expect(onError).toHaveBeenCalledOnce();
    cleanup();
  });

  it('should cleanup registry on error', async () => {
    const errorModel = new MockLanguageModelV2({
      doStream: async () => {
        throw new Error('Cleanup test error');
      },
    });

    const baseAgent = new Agent({
      id: 'cleanup-error-agent',
      name: 'Cleanup Error Agent',
      instructions: 'Test',
      model: errorModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const { output, runId, cleanup } = await durableAgent.stream('Test');

    // Run should be registered initially
    expect(durableAgent.runRegistry.has(runId)).toBe(true);

    // Drain the stream so we deterministically wait for the workflow to
    // finish erroring instead of using a wall-clock timeout.
    await output.consumeStream({ onError: () => {} });

    // Manual cleanup should work
    cleanup();
    expect(durableAgent.runRegistry.has(runId)).toBe(false);
  });
});

// ============================================================================
// Workflow Input Serialization Tests
// ============================================================================

describe('DurableAgent workflow input serialization', () => {
  let pubsub: EventEmitterPubSub;

  beforeEach(() => {
    pubsub = new EventEmitterPubSub();
  });

  afterEach(async () => {
    await pubsub.close();
  });

  it('should create fully serializable workflow input', async () => {
    const mockModel = createTextStreamModel('Hello');

    const baseAgent = new Agent({
      id: 'serialization-agent',
      name: 'Serialization Agent',
      instructions: 'You are helpful',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const result = await durableAgent.prepare('Test message');

    // Verify all fields are serializable
    const serialized = JSON.stringify(result.workflowInput);
    const deserialized = JSON.parse(serialized);

    expect(deserialized.runId).toBe(result.runId);
    expect(deserialized.agentId).toBe('serialization-agent');
    expect(deserialized.messageListState).toBeDefined();
    expect(deserialized.modelConfig).toBeDefined();
    expect(deserialized.modelConfig.provider).toBeDefined();
    expect(deserialized.modelConfig.modelId).toBeDefined();
  });

  it('should serialize tool metadata without execute functions', async () => {
    const mockModel = createTextStreamModel('Hello');

    const testTool = createTool({
      id: 'test-tool',
      description: 'A test tool',
      inputSchema: z.object({ input: z.string() }),
      execute: async ({ input }) => `Result: ${input}`,
    });

    const baseAgent = new Agent({
      id: 'tool-serialization-agent',
      name: 'Tool Serialization Agent',
      instructions: 'Test',
      model: mockModel as LanguageModelV2,
      tools: { testTool },
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const result = await durableAgent.prepare('Use the tool');

    // Tool metadata should be serializable
    const serialized = JSON.stringify(result.workflowInput.toolsMetadata);
    expect(() => JSON.parse(serialized)).not.toThrow();

    // But the actual tools in registry should have execute functions
    const tools = durableAgent.runRegistry.getTools(result.runId);
    expect(typeof tools.testTool?.execute).toBe('function');
  });

  it('should serialize execution options', async () => {
    const mockModel = createTextStreamModel('Hello');

    const baseAgent = new Agent({
      id: 'options-agent',
      name: 'Options Agent',
      instructions: 'Test',
      model: mockModel as LanguageModelV2,
    });

    const durableAgent = createDurableAgent({ agent: baseAgent, pubsub });

    const result = await durableAgent.prepare('Test', {
      maxSteps: 5,
      toolChoice: 'auto',
      modelSettings: { temperature: 0.7 },
    });

    expect(result.workflowInput.options.maxSteps).toBe(5);
    expect(result.workflowInput.options.toolChoice).toBe('auto');
    expect(result.workflowInput.options.modelSettings?.temperature).toBe(0.7);

    // Verify serializable
    const serialized = JSON.stringify(result.workflowInput.options);
    expect(() => JSON.parse(serialized)).not.toThrow();
  });
});
