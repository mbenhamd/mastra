/**
 * @license Mastra Enterprise License - see ee/LICENSE
 */
import { simulateReadableStream, MockLanguageModelV1 } from '@internal/ai-sdk-v4/test';
import { MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { z } from 'zod';

import { FGADeniedError } from '../../auth/ee/fga-check';
import type { IFGAProvider } from '../../auth/ee/interfaces/fga';
import { EventEmitterPubSub } from '../../events';
import { ConsoleLogger } from '../../logger';
import { Mastra } from '../../mastra';
import { createRunScope } from '../../mastra/run-scope';
import { MockMemory } from '../../memory/mock';
import { MessageHistory } from '../../processors/memory/message-history';
import { MASTRA_RESOURCE_ID_KEY, MASTRA_THREAD_ID_KEY, RequestContext } from '../../request-context';
import { InMemoryStore } from '../../storage';
import { createTool } from '../../tools';
import { Agent } from '../agent';
import { DurableStepIds } from '../durable/constants';
import { createDurableAgent } from '../durable/create-durable-agent';
import { globalRunRegistry } from '../durable/run-registry';

function createMockFGAProvider(authorized = true): IFGAProvider {
  return {
    check: vi.fn().mockResolvedValue(authorized),
    require: authorized
      ? vi.fn().mockResolvedValue(undefined)
      : vi
          .fn()
          .mockRejectedValue(
            new FGADeniedError({ id: 'user-1' }, { type: 'agent', id: 'test-agent' }, 'agents:execute'),
          ),
    filterAccessible: vi.fn(),
  };
}

function createMockMastra(
  fgaProvider?: IFGAProvider,
  getStorage: () => unknown = () => undefined,
  getMemory: () => unknown = () => undefined,
) {
  const runScopes = new Map<string, ReturnType<typeof createRunScope>>();
  const runScopeRefcounts = new Map<string, number>();
  return {
    getServer: () => (fgaProvider ? { fga: fgaProvider } : {}),
    getLogger: () => undefined,
    getMemory,
    getStorage,
    getWorkspace: () => undefined,
    getVersionOverrides: () => undefined,
    generateId: () => 'test-run-id',
    listGateways: () => [],
    __getRunScope: (runId: string) => runScopes.get(runId),
    __createRunScope: (runId: string) => {
      let scope = runScopes.get(runId);
      if (!scope) {
        scope = createRunScope();
        runScopes.set(runId, scope);
      }
      runScopeRefcounts.set(runId, (runScopeRefcounts.get(runId) ?? 0) + 1);
      return scope;
    },
    __releaseRunScope: (runId: string) => {
      const next = (runScopeRefcounts.get(runId) ?? 0) - 1;
      if (next <= 0) {
        runScopeRefcounts.delete(runId);
        runScopes.delete(runId);
      } else {
        runScopeRefcounts.set(runId, next);
      }
    },
    __registerInternalWorkflow: vi.fn(),
    __unregisterInternalWorkflow: vi.fn(),
  } as any;
}

function createMockModel() {
  return new MockLanguageModelV2({
    doGenerate: async () => ({
      rawCall: { rawPrompt: null, rawSettings: {} },
      warnings: [],
      finishReason: 'stop',
      usage: { inputTokens: 5, outputTokens: 10, totalTokens: 15 },
      content: [{ type: 'text', text: 'ok' }],
    }),
  });
}

function createMockLegacyModel() {
  const doGenerate = vi.fn(async () => ({
    rawCall: { rawPrompt: null, rawSettings: {} },
    finishReason: 'stop' as const,
    usage: { promptTokens: 5, completionTokens: 10 },
    text: 'ok',
  }));
  const doStream = vi.fn(async () => ({
    stream: simulateReadableStream({
      chunks: [
        { type: 'text-delta' as const, textDelta: 'ok' },
        {
          type: 'finish' as const,
          finishReason: 'stop' as const,
          usage: { promptTokens: 5, completionTokens: 10 },
        },
      ],
    }),
    rawCall: { rawPrompt: null, rawSettings: {} },
  }));

  return Object.assign(
    new MockLanguageModelV1({
      doGenerate,
      doStream,
    }),
    {
      doGenerateMock: doGenerate,
      doStreamMock: doStream,
    },
  );
}

function createWorkflowRunStorage({
  resourceId,
  snapshot = {
    status: 'suspended',
    context: {
      suspendedStep: {
        status: 'suspended',
        suspendPayload: { __agentId: 'test-agent' },
      },
    },
  },
  loadedSnapshot = snapshot,
}: {
  resourceId?: string;
  snapshot?: unknown;
  loadedSnapshot?: unknown;
}) {
  const workflowsStore = {
    getWorkflowRunById: vi.fn().mockResolvedValue({
      workflowName: 'agentic-loop',
      runId: 'suspended-run-id',
      resourceId,
      snapshot,
    }),
    loadWorkflowSnapshot: vi.fn().mockResolvedValue(loadedSnapshot),
    listWorkflowRuns: vi.fn().mockResolvedValue({ runs: [], total: 0 }),
  };
  const storage = {
    getStore: vi.fn().mockReturnValue(workflowsStore),
  };
  return {
    getStorage: vi.fn(() => storage),
    storage,
    workflowsStore,
  };
}

function expectNoResumeOwnerError(error: unknown) {
  if (error && typeof error === 'object' && 'id' in error) {
    expect((error as { id?: string }).id?.startsWith('AGENT_RESUME_OWNER_')).toBe(false);
  }
}

function expectAgentExecutionRequire(
  fgaProvider: IFGAProvider,
  user: unknown,
  options: { requestContext?: unknown; resourceId?: string; runId?: string } = {},
) {
  expect(fgaProvider.require).toHaveBeenCalledWith(
    user,
    expect.objectContaining({
      resource: { type: 'agent', id: 'test-agent' },
      permission: 'agents:execute',
      context: expect.objectContaining({
        requestContext: options.requestContext ?? expect.any(RequestContext),
        resourceId: options.resourceId,
        metadata: expect.objectContaining({
          agentId: 'test-agent',
          agentName: 'test-agent',
          ...(options.runId === undefined ? {} : { runId: options.runId }),
        }),
      }),
    }),
  );
}

describe('Agent FGA checks', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  describe('generate()', () => {
    it('should call FGA provider check when FGA provider is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      try {
        await agent.generate('test', { requestContext: requestContext as any });
      } catch {
        // Expected to fail due to no real model
      }

      expect(fgaProvider.require).toHaveBeenCalledWith(
        { id: 'user-1', organizationMembershipId: 'om-1' },
        expect.objectContaining({
          resource: { type: 'agent', id: 'test-agent' },
          permission: 'agents:execute',
          context: expect.objectContaining({
            requestContext,
            resourceId: 'resource-a',
            metadata: expect.objectContaining({ agentId: 'test-agent', agentName: 'test-agent' }),
          }),
        }),
      );
    });

    it('should throw FGADeniedError when FGA check fails', async () => {
      const fgaProvider = createMockFGAProvider(false);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(agent.generate('test', { requestContext: requestContext as any })).rejects.toThrow(FGADeniedError);
    });

    it('should reject missing users when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const model = createMockModel();

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });
      (agent as any).__registerMastra(mastra);

      await expect(agent.generate('test')).rejects.toThrow(FGADeniedError);
      expect(fgaProvider.require).not.toHaveBeenCalled();
      expect(model.doGenerateCalls).toHaveLength(0);
    });

    it('should reject missing users before request context schema validation when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const model = createMockModel();

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model,
        requestContextSchema: z.object({ user: z.object({ id: z.string() }) }),
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.generate('test', { requestContext: new RequestContext() as any })).rejects.toThrow(
        FGADeniedError,
      );
      expect(fgaProvider.require).not.toHaveBeenCalled();
      expect(model.doGenerateCalls).toHaveLength(0);
    });

    it('should bypass membership resolution for a tenant-scoped trusted actor', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const model = createMockModel();

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });
      const mastra = new Mastra({
        agents: { testAgent: agent },
        logger: false,
        pubsub: new EventEmitterPubSub(),
        server: { fga: fgaProvider },
      });
      await mastra.startWorkers();

      const requestContext = new RequestContext();
      requestContext.set('organizationId', 'org-1');

      try {
        await agent.generate('test', {
          requestContext: requestContext as any,
          actor: { actorKind: 'system', sourceWorkflow: 'nightly-workflow' },
        });
      } finally {
        await mastra.stopWorkers();
      }

      expect(fgaProvider.require).not.toHaveBeenCalled();
      expect(model.doGenerateCalls).toHaveLength(1);
    });

    it('should not call FGA check when no FGA provider configured', async () => {
      const model = createMockModel();

      // No Mastra is registered, so the agent runs on its ephemeral Mastra,
      // which has no FGA provider — exercising the "FGA not configured" path
      // while still giving the evented loop the pubsub/workers it needs.
      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await agent.generate('test', { requestContext: requestContext as any });

      expect(model.doGenerateCalls).toHaveLength(1);
    });

    it('should still run local calls without a user when no FGA provider is configured', async () => {
      const model = createMockModel();

      // An unattached agent uses the native ephemeral Mastra runtime, which has
      // no FGA provider and exercises the local-call boundary without a partial
      // Mastra test double that cannot own internal workflow registrations.
      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });

      await agent.generate('test');

      expect(model.doGenerateCalls).toHaveLength(1);
    });

    it('should authorize the effective request context from default options', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        defaultOptions: { requestContext: requestContext as any },
      });
      (agent as any).__registerMastra(mastra);

      try {
        await agent.generate('test');
      } catch {
        // Expected to fail due to no real model.
      }

      expect(fgaProvider.require).toHaveBeenCalledWith(
        { id: 'default-user', organizationMembershipId: 'default-om' },
        expect.objectContaining({
          resource: { type: 'agent', id: 'test-agent' },
          permission: 'agents:execute',
          context: expect.objectContaining({
            requestContext: expect.any(RequestContext),
            resourceId: 'resource-a',
            metadata: expect.objectContaining({ agentId: 'test-agent', agentName: 'test-agent' }),
          }),
        }),
      );
      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
    });

    it('should reject default request contexts without users when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel(),
        defaultOptions: { requestContext: new RequestContext() as any },
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.generate('test')).rejects.toThrow(FGADeniedError);
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should reject function default options without users when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel(),
        defaultOptions: () => ({ requestContext: new RequestContext() as any }),
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.generate('test')).rejects.toThrow(FGADeniedError);
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should reject streamUntilIdle before resolving memory when FGA is configured without a user', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const getMemory = vi.fn();
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel(),
        memory: getMemory,
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.streamUntilIdle('test')).rejects.toThrow(FGADeniedError);
      expect(getMemory).not.toHaveBeenCalled();
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should reject stream untilIdle before resolving memory when FGA is configured without a user', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const getMemory = vi.fn();
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel(),
        memory: getMemory,
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.stream('test', { untilIdle: true })).rejects.toThrow(FGADeniedError);
      expect(getMemory).not.toHaveBeenCalled();
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should authorize merged streamUntilIdle options when caller memory overrides defaults', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        defaultOptions: {
          requestContext: requestContext as any,
          memory: { resource: 'default-resource', thread: 'default-thread' },
        },
      });
      (agent as any).__registerMastra(mastra);

      try {
        await agent.streamUntilIdle('test', {
          memory: { resource: 'caller-resource', thread: 'caller-thread' },
        });
      } catch {
        // Expected to fail due to no real model.
      }

      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
      expectAgentExecutionRequire(
        fgaProvider,
        { id: 'default-user', organizationMembershipId: 'default-om' },
        { resourceId: 'caller-resource' },
      );
    });
  });

  describe('agent memory', () => {
    for (const method of ['generate', 'stream'] as const) {
      it(`denies ${method} before reading memory`, async () => {
        const fgaProvider = createMockFGAProvider(true);
        vi.mocked(fgaProvider.require).mockImplementation(async (_user, input) => {
          if (input.permission === 'memory:read') {
            throw new FGADeniedError({ id: 'user-1' }, input.resource, input.permission);
          }
        });
        const memory = new MockMemory();
        const getThreadById = vi.spyOn(memory, 'getThreadById');
        const agent = new Agent({
          id: 'test-agent',
          name: 'test-agent',
          instructions: 'test',
          model: createMockModel(),
          memory,
        });
        new Mastra({ agents: { testAgent: agent }, logger: false, server: { fga: fgaProvider } });
        const requestContext = new RequestContext();
        requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

        await expect(
          agent[method]('test', {
            memory: { thread: 'thread-1', resource: 'resource-1' },
            requestContext: requestContext as any,
          } as any),
        ).rejects.toThrow('FGA authorization denied: user user-1 cannot memory:read on thread:thread-1');

        expect(getThreadById).not.toHaveBeenCalled();
        expect(fgaProvider.require).toHaveBeenCalledWith(
          { id: 'user-1', organizationMembershipId: 'om-1' },
          {
            resource: { type: 'thread', id: 'thread-1' },
            permission: 'memory:read',
            context: {
              requestContext,
              resourceId: 'resource-1',
              metadata: {
                threadId: 'thread-1',
                resourceId: 'resource-1',
                agentId: 'test-agent',
              },
            },
          },
        );
      });
    }

    it('denies writes before creating a memory thread', async () => {
      const fgaProvider = createMockFGAProvider(true);
      vi.mocked(fgaProvider.require).mockImplementation(async (_user, input) => {
        if (input.permission === 'memory:write') {
          throw new FGADeniedError({ id: 'user-1' }, input.resource, input.permission);
        }
      });
      const memory = new MockMemory();
      const createThread = vi.spyOn(memory, 'createThread');
      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel(),
        memory,
      });
      new Mastra({ agents: { testAgent: agent }, logger: false, server: { fga: fgaProvider } });
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      await expect(
        agent.generate('test', {
          memory: { thread: 'thread-1', resource: 'resource-1' },
          requestContext: requestContext as any,
        }),
      ).rejects.toThrow('FGA authorization denied: user user-1 cannot memory:write on thread:thread-1');

      expect(createThread).not.toHaveBeenCalled();
    });

    it('authorizes each memory permission once per run', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const memory = new MockMemory();
      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel(),
        memory,
      });
      new Mastra({ agents: { testAgent: agent }, logger: false, server: { fga: fgaProvider } });
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      await agent.generate('test', {
        memory: { thread: 'thread-1', resource: 'resource-1' },
        requestContext: requestContext as any,
      });

      const memoryPermissions = vi
        .mocked(fgaProvider.require)
        .mock.calls.map(([, input]) => input.permission)
        .filter(permission => permission === 'memory:read' || permission === 'memory:write');
      expect(memoryPermissions).toEqual(['memory:read', 'memory:write']);
    });

    it('does not save the turn at the total deadline without write access', async () => {
      const fgaProvider = createMockFGAProvider(true);
      vi.mocked(fgaProvider.require).mockImplementation(async (_user, input) => {
        if (input.permission === 'memory:write') {
          throw new FGADeniedError({ id: 'user-1' }, input.resource, input.permission);
        }
      });
      const memory = new MockMemory();
      // An existing thread with unchanged metadata is read, not written, before the run.
      await memory.createThread({ threadId: 'thread-1', resourceId: 'resource-1' });
      const hang = createTool({
        id: 'hang',
        description: 'never finishes',
        inputSchema: z.object({}),
        execute: (_input, { abortSignal }) =>
          new Promise(resolve => abortSignal?.addEventListener('abort', () => resolve({ done: true }))),
      });
      const model = new MockLanguageModelV2({
        doGenerate: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          finishReason: 'tool-calls',
          usage: { inputTokens: 5, outputTokens: 10, totalTokens: 15 },
          content: [
            { type: 'tool-call', toolCallType: 'function', toolCallId: 'call_hang', toolName: 'hang', input: '{}' },
          ],
        }),
      });
      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model,
        memory,
        tools: { hang },
      });
      const logs: { level: string; message: string }[] = [];
      class SpyLogger extends ConsoleLogger {
        override child() {
          return this;
        }
        override warn(message: string) {
          logs.push({ level: 'warn', message });
        }
        override error(message: string) {
          logs.push({ level: 'error', message });
        }
      }
      new Mastra({
        agents: { testAgent: agent },
        logger: new SpyLogger(),
        storage: new InMemoryStore(),
        server: { fga: fgaProvider },
      });
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      await expect(
        agent.generate('test', {
          memory: { thread: 'thread-1', resource: 'resource-1' },
          requestContext: requestContext as any,
          modelSettings: { timeout: { totalMs: 300 } },
        } as any),
      ).rejects.toThrow();

      expect(vi.mocked(fgaProvider.require).mock.calls.map(([, input]) => input.permission)).toContain('memory:write');
      // Give a save that slipped through time to land.
      await new Promise(resolve => setTimeout(resolve, 1_500));
      const { messages } = await memory.recall({ threadId: 'thread-1', resourceId: 'resource-1', perPage: false });
      expect(messages).toEqual([]);
      // A denied write is reported as such, not as an output processor failure.
      expect(logs).toContainEqual({
        level: 'warn',
        message: 'Memory write denied at the total deadline, the turn is not saved',
      });
      expect(logs.map(log => log.message)).not.toContain('Output processors failed at the total deadline');
    });

    it('does not save the turn at the total deadline without write access when history has no Memory', async () => {
      const fgaProvider = createMockFGAProvider(true);
      vi.mocked(fgaProvider.require).mockImplementation(async (_user, input) => {
        if (input.permission === 'memory:write') {
          throw new FGADeniedError({ id: 'user-1' }, input.resource, input.permission);
        }
      });
      const store = new InMemoryStore();
      const storage = (await store.getStore('memory'))!;
      const hang = createTool({
        id: 'hang',
        description: 'never finishes',
        inputSchema: z.object({}),
        execute: (_input, { abortSignal }) =>
          new Promise(resolve => abortSignal?.addEventListener('abort', () => resolve({ done: true }))),
      });
      const model = new MockLanguageModelV2({
        doGenerate: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          finishReason: 'tool-calls',
          usage: { inputTokens: 5, outputTokens: 10, totalTokens: 15 },
          content: [
            { type: 'tool-call', toolCallType: 'function', toolCallId: 'call_hang', toolName: 'hang', input: '{}' },
          ],
        }),
      });
      // No Memory instance: the turn is saved only by the MessageHistory output processor.
      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model,
        tools: { hang },
        outputProcessors: [new MessageHistory({ storage })],
      });
      new Mastra({ agents: { testAgent: agent }, logger: false, storage: store, server: { fga: fgaProvider } });
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      await expect(
        agent.generate('test', {
          memory: { thread: 'thread-1', resource: 'resource-1' },
          requestContext: requestContext as any,
          modelSettings: { timeout: { totalMs: 300 } },
        } as any),
      ).rejects.toThrow();

      // Give a save that slipped through time to land.
      await new Promise(resolve => setTimeout(resolve, 1_500));
      const { messages } = await storage.listMessages({ threadId: 'thread-1', perPage: false });
      expect(messages).toEqual([]);
      expect(vi.mocked(fgaProvider.require).mock.calls.map(([, input]) => input.permission)).toContain('memory:write');
    });

    it('does not save the turn at the total deadline without write access to the request context thread', async () => {
      const fgaProvider = createMockFGAProvider(true);
      vi.mocked(fgaProvider.require).mockImplementation(async (_user, input) => {
        if (input.permission === 'memory:write') {
          throw new FGADeniedError({ id: 'user-1' }, input.resource, input.permission);
        }
      });
      const store = new InMemoryStore();
      const storage = (await store.getStore('memory'))!;
      const saveMessages = vi.spyOn(storage, 'saveMessages');
      const hang = createTool({
        id: 'hang',
        description: 'never finishes',
        inputSchema: z.object({}),
        execute: (_input, { abortSignal }) =>
          new Promise(resolve => abortSignal?.addEventListener('abort', () => resolve({ done: true }))),
      });
      const model = new MockLanguageModelV2({
        doGenerate: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          finishReason: 'tool-calls',
          usage: { inputTokens: 5, outputTokens: 10, totalTokens: 15 },
          content: [
            { type: 'tool-call', toolCallType: 'function', toolCallId: 'call_hang', toolName: 'hang', input: '{}' },
          ],
        }),
      });
      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model,
        tools: { hang },
        outputProcessors: [new MessageHistory({ storage })],
      });
      new Mastra({ agents: { testAgent: agent }, logger: false, storage: store, server: { fga: fgaProvider } });
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });
      // No thread option: MessageHistory takes the thread from the request context.
      requestContext.set('MastraMemory', { thread: { id: 'thread-ctx' }, resourceId: 'resource-1' });

      await expect(
        agent.generate('test', {
          requestContext: requestContext as any,
          modelSettings: { timeout: { totalMs: 300 } },
        } as any),
      ).rejects.toThrow();

      // Give a save that slipped through time to land.
      await new Promise(resolve => setTimeout(resolve, 1_500));
      expect(saveMessages).not.toHaveBeenCalled();
      expect(await storage.getThreadById({ threadId: 'thread-ctx' })).toBeNull();
      expect(
        vi
          .mocked(fgaProvider.require)
          .mock.calls.some(([, input]) => input.permission === 'memory:write' && input.resource.id === 'thread-ctx'),
      ).toBe(true);
    });

    it('does not save the turn at the total deadline without write access to the run thread when the request context names another', async () => {
      const fgaProvider = createMockFGAProvider(true);
      vi.mocked(fgaProvider.require).mockImplementation(async (_user, input) => {
        if (input.permission === 'memory:write' && input.resource.id === 'thread-run') {
          throw new FGADeniedError({ id: 'user-1' }, input.resource, input.permission);
        }
      });
      const store = new InMemoryStore();
      const storage = (await store.getStore('memory'))!;
      const saveMessages = vi.spyOn(storage, 'saveMessages');
      const hang = createTool({
        id: 'hang',
        description: 'never finishes',
        inputSchema: z.object({}),
        execute: (_input, { abortSignal }) =>
          new Promise(resolve => abortSignal?.addEventListener('abort', () => resolve({ done: true }))),
      });
      const model = new MockLanguageModelV2({
        doGenerate: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          finishReason: 'tool-calls',
          usage: { inputTokens: 5, outputTokens: 10, totalTokens: 15 },
          content: [
            { type: 'tool-call', toolCallType: 'function', toolCallId: 'call_hang', toolName: 'hang', input: '{}' },
          ],
        }),
      });
      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model,
        tools: { hang },
        outputProcessors: [new MessageHistory({ storage })],
      });
      new Mastra({ agents: { testAgent: agent }, logger: false, storage: store, server: { fga: fgaProvider } });
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });
      // MessageHistory creates the request context's thread, but the rows keep the run's thread.
      requestContext.set('MastraMemory', { thread: { id: 'thread-ctx' }, resourceId: 'resource-1' });

      await expect(
        agent.generate('test', {
          requestContext: requestContext as any,
          memory: { thread: 'thread-run', resource: 'resource-1' },
          modelSettings: { timeout: { totalMs: 300 } },
        } as any),
      ).rejects.toThrow();

      // Give a save that slipped through time to land.
      await new Promise(resolve => setTimeout(resolve, 1_500));
      expect(saveMessages).not.toHaveBeenCalled();
      expect(await storage.listMessages({ threadId: 'thread-run' })).toMatchObject({ messages: [] });
    });

    it('does not save a read-only run at the total deadline when history has no Memory', async () => {
      const fgaProvider = createMockFGAProvider(true);
      vi.mocked(fgaProvider.require).mockImplementation(async (_user, input) => {
        if (input.permission === 'memory:write') {
          throw new FGADeniedError({ id: 'user-1' }, input.resource, input.permission);
        }
      });
      const store = new InMemoryStore();
      const storage = (await store.getStore('memory'))!;
      const saveMessages = vi.spyOn(storage, 'saveMessages');
      const hang = createTool({
        id: 'hang',
        description: 'never finishes',
        inputSchema: z.object({}),
        execute: (_input, { abortSignal }) =>
          new Promise(resolve => abortSignal?.addEventListener('abort', () => resolve({ done: true }))),
      });
      const model = new MockLanguageModelV2({
        doGenerate: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          finishReason: 'tool-calls',
          usage: { inputTokens: 5, outputTokens: 10, totalTokens: 15 },
          content: [
            { type: 'tool-call', toolCallType: 'function', toolCallId: 'call_hang', toolName: 'hang', input: '{}' },
          ],
        }),
      });
      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model,
        tools: { hang },
        outputProcessors: [new MessageHistory({ storage })],
      });
      new Mastra({ agents: { testAgent: agent }, logger: false, storage: store, server: { fga: fgaProvider } });
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      await expect(
        agent.generate('test', {
          requestContext: requestContext as any,
          memory: { thread: 'thread-ro', resource: 'resource-1', options: { readOnly: true } },
          modelSettings: { timeout: { totalMs: 300 } },
        } as any),
      ).rejects.toThrow();

      // Give a save that slipped through time to land.
      await new Promise(resolve => setTimeout(resolve, 1_500));
      expect(saveMessages).not.toHaveBeenCalled();
      expect(await storage.getThreadById({ threadId: 'thread-ro' })).toBeNull();
    });
  });

  describe('stream()', () => {
    it('should call FGA provider check when FGA provider is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      try {
        await agent.stream('test', { requestContext: requestContext as any });
      } catch {
        // Expected to fail due to no real model
      }

      expectAgentExecutionRequire(fgaProvider, { id: 'user-1', organizationMembershipId: 'om-1' }, { requestContext });
    });

    it('should throw FGADeniedError when FGA check fails in stream', async () => {
      const fgaProvider = createMockFGAProvider(false);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(agent.stream('test', { requestContext: requestContext as any })).rejects.toThrow(FGADeniedError);
    });

    it('should reject missing users when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: createMockModel() });
      (agent as any).__registerMastra(mastra);

      await expect(agent.stream('test')).rejects.toThrow(FGADeniedError);
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should still run local calls without a user when no FGA provider is configured', async () => {
      // Keep this on the native ephemeral runtime for the same reason as the
      // generate() coverage above: successful execution owns internal workflows.
      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel(),
      });

      await agent.stream('test');
    });

    it('should authorize the effective request context from default options', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        defaultOptions: { requestContext: requestContext as any },
      });
      (agent as any).__registerMastra(mastra);

      try {
        await agent.stream('test');
      } catch {
        // Expected to fail due to no real model.
      }

      expectAgentExecutionRequire(fgaProvider, { id: 'default-user', organizationMembershipId: 'default-om' });
    });

    it('should reject default request contexts without users when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel(),
        defaultOptions: { requestContext: new RequestContext() as any },
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.stream('test')).rejects.toThrow(FGADeniedError);
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should reject function default options without users when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel(),
        defaultOptions: () => ({}),
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.stream('test')).rejects.toThrow(FGADeniedError);
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });
  });

  describe('generateLegacy()', () => {
    it('should call FGA provider check when FGA provider is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockLegacyModel(),
      });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      await agent.generateLegacy('test', { requestContext: requestContext as any });

      expectAgentExecutionRequire(fgaProvider, { id: 'user-1', organizationMembershipId: 'om-1' }, { requestContext });
    });

    it('should fail closed when FGA is configured and no user is present in requestContext', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const model = createMockLegacyModel();

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });
      (agent as any).__registerMastra(mastra);

      await expect(agent.generateLegacy('test')).rejects.toThrow(FGADeniedError);
      expect(fgaProvider.require).not.toHaveBeenCalled();
      expect(model.doGenerateMock).not.toHaveBeenCalled();
    });

    it('should fail closed before legacy structured output option validation', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const model = createMockLegacyModel();
      const defaultGenerateOptionsLegacy = vi.fn(() => {
        throw new Error('default options should not run');
      });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model,
        defaultGenerateOptionsLegacy,
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.generateLegacy('test', { structuredOutput: { schema: z.object({}) } } as any)).rejects.toThrow(
        FGADeniedError,
      );
      expect(fgaProvider.require).not.toHaveBeenCalled();
      expect(defaultGenerateOptionsLegacy).not.toHaveBeenCalled();
      expect(model.doGenerateMock).not.toHaveBeenCalled();
    });

    it('should reject unsupported structured output before resolving legacy defaults when no preflight is configured', async () => {
      const mastra = createMockMastra();
      const model = createMockLegacyModel();
      const defaultGenerateOptionsLegacy = vi.fn(() => {
        throw new Error('default options should not run');
      });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model,
        defaultGenerateOptionsLegacy,
      });
      (agent as any).__registerMastra(mastra);

      await expect(
        agent.generateLegacy('test', { structuredOutput: { schema: z.object({}) } } as any),
      ).rejects.toMatchObject({
        id: 'AGENT_GENERATE_LEGACY_STRUCTURED_OUTPUT_NOT_SUPPORTED',
      });
      expect(defaultGenerateOptionsLegacy).not.toHaveBeenCalled();
      expect(model.doGenerateMock).not.toHaveBeenCalled();
    });

    it('should throw FGADeniedError when FGA check fails', async () => {
      const fgaProvider = createMockFGAProvider(false);
      const mastra = createMockMastra(fgaProvider);
      const model = createMockLegacyModel();

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(agent.generateLegacy('test', { requestContext: requestContext as any })).rejects.toThrow(
        FGADeniedError,
      );
      expect(model.doGenerateMock).not.toHaveBeenCalled();
    });

    it('should authorize the explicit request context over default legacy options', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const defaultRequestContext = new RequestContext();
      defaultRequestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });
      const explicitRequestContext = new RequestContext();
      explicitRequestContext.set('user', { id: 'explicit-user', organizationMembershipId: 'explicit-om' });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockLegacyModel(),
        defaultGenerateOptionsLegacy: { requestContext: defaultRequestContext as any },
      });
      (agent as any).__registerMastra(mastra);

      await agent.generateLegacy('test', { requestContext: explicitRequestContext as any });

      expectAgentExecutionRequire(
        fgaProvider,
        { id: 'explicit-user', organizationMembershipId: 'explicit-om' },
        { requestContext: explicitRequestContext },
      );
      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
    });

    it('should authorize the effective request context from default legacy options', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockLegacyModel(),
        defaultGenerateOptionsLegacy: { requestContext: requestContext as any },
      });
      (agent as any).__registerMastra(mastra);

      await agent.generateLegacy('test');

      expectAgentExecutionRequire(fgaProvider, { id: 'default-user', organizationMembershipId: 'default-om' });
      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
    });

    it('should still run local legacy calls without a user when no FGA provider is configured', async () => {
      const mastra = createMockMastra();
      const model = createMockLegacyModel();

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });
      (agent as any).__registerMastra(mastra);

      await agent.generateLegacy('test');

      expect(model.doGenerateMock).toHaveBeenCalledTimes(1);
    });

    it('should validate request context schema before local legacy calls without FGA', async () => {
      const mastra = createMockMastra();
      const model = createMockLegacyModel();

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model,
        requestContextSchema: z.object({ allowed: z.literal(true) }),
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.generateLegacy('test')).rejects.toMatchObject({
        id: 'AGENT_REQUEST_CONTEXT_VALIDATION_FAILED',
      });
      expect(model.doGenerateMock).not.toHaveBeenCalled();
    });
  });

  describe('streamLegacy()', () => {
    it('should call FGA provider check when FGA provider is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockLegacyModel(),
      });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      const stream = await agent.streamLegacy('test', { requestContext: requestContext as any });
      await stream.consumeStream();

      expectAgentExecutionRequire(fgaProvider, { id: 'user-1', organizationMembershipId: 'om-1' }, { requestContext });
    });

    it('should fail closed when FGA is configured and no user is present in requestContext', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const model = createMockLegacyModel();

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });
      (agent as any).__registerMastra(mastra);

      await expect(agent.streamLegacy('test')).rejects.toThrow(FGADeniedError);
      expect(fgaProvider.require).not.toHaveBeenCalled();
      expect(model.doStreamMock).not.toHaveBeenCalled();
    });

    it('should throw FGADeniedError when FGA check fails', async () => {
      const fgaProvider = createMockFGAProvider(false);
      const mastra = createMockMastra(fgaProvider);
      const model = createMockLegacyModel();

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(agent.streamLegacy('test', { requestContext: requestContext as any })).rejects.toThrow(
        FGADeniedError,
      );
      expect(model.doStreamMock).not.toHaveBeenCalled();
    });

    it('should authorize the explicit request context over default legacy options', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const defaultRequestContext = new RequestContext();
      defaultRequestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });
      const explicitRequestContext = new RequestContext();
      explicitRequestContext.set('user', { id: 'explicit-user', organizationMembershipId: 'explicit-om' });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockLegacyModel(),
        defaultStreamOptionsLegacy: { requestContext: defaultRequestContext as any },
      });
      (agent as any).__registerMastra(mastra);

      const stream = await agent.streamLegacy('test', { requestContext: explicitRequestContext as any });
      await stream.consumeStream();

      expectAgentExecutionRequire(
        fgaProvider,
        { id: 'explicit-user', organizationMembershipId: 'explicit-om' },
        { requestContext: explicitRequestContext },
      );
      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
    });

    it('should authorize the effective request context from default legacy options', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockLegacyModel(),
        defaultStreamOptionsLegacy: { requestContext: requestContext as any },
      });
      (agent as any).__registerMastra(mastra);

      const stream = await agent.streamLegacy('test');
      await stream.consumeStream();

      expectAgentExecutionRequire(fgaProvider, { id: 'default-user', organizationMembershipId: 'default-om' });
      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
    });

    it('should still run local legacy streams without a user when no FGA provider is configured', async () => {
      const mastra = createMockMastra();
      const model = createMockLegacyModel();

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });
      (agent as any).__registerMastra(mastra);

      const stream = await agent.streamLegacy('test');
      await stream.consumeStream();

      expect(model.doStreamMock).toHaveBeenCalledTimes(1);
    });

    it('should validate request context schema before local legacy streams without FGA', async () => {
      const mastra = createMockMastra();
      const model = createMockLegacyModel();

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model,
        requestContextSchema: z.object({ allowed: z.literal(true) }),
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.streamLegacy('test')).rejects.toMatchObject({
        id: 'AGENT_REQUEST_CONTEXT_VALIDATION_FAILED',
      });
      expect(model.doStreamMock).not.toHaveBeenCalled();
    });
  });

  describe('network()', () => {
    it('should reject missing users when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const model = createMockModel();

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });
      (agent as any).__registerMastra(mastra);

      await expect(agent.network('test')).rejects.toThrow(FGADeniedError);
      expect(fgaProvider.require).not.toHaveBeenCalled();
      expect(model.doGenerateCalls).toHaveLength(0);
    });

    it('should call FGA provider when request context user is provided', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      try {
        await agent.network('test', { requestContext: requestContext as any });
      } catch {
        // Expected to fail due to no real model.
      }

      expect(fgaProvider.require).toHaveBeenCalledWith(
        { id: 'user-1', organizationMembershipId: 'om-1' },
        expect.objectContaining({
          resource: { type: 'agent', id: 'test-agent' },
          permission: 'agents:execute',
          context: expect.objectContaining({
            requestContext,
            resourceId: 'resource-a',
            metadata: expect.objectContaining({ agentId: 'test-agent', agentName: 'test-agent' }),
          }),
        }),
      );
    });

    it('should authorize the effective request context from default network options', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        defaultNetworkOptions: { requestContext: requestContext as any },
      });
      (agent as any).__registerMastra(mastra);

      try {
        await agent.network('test');
      } catch {
        // Expected to fail due to no real model.
      }

      expect(fgaProvider.require).toHaveBeenCalledWith(
        { id: 'default-user', organizationMembershipId: 'default-om' },
        expect.objectContaining({
          resource: { type: 'agent', id: 'test-agent' },
          permission: 'agents:execute',
          context: expect.objectContaining({
            requestContext: expect.any(RequestContext),
            resourceId: 'resource-a',
            metadata: expect.objectContaining({ agentId: 'test-agent', agentName: 'test-agent' }),
          }),
        }),
      );
      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
    });

    it('should fail closed before starting a network run when FGA cannot verify a resource owner', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      await expect(agent.network('test', { requestContext: requestContext as any })).rejects.toMatchObject({
        id: 'AGENT_NETWORK_OWNER_UNVERIFIED',
      });
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should not treat caller-controlled network memory resource as a verified FGA owner', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      await expect(
        agent.network('test', {
          requestContext: requestContext as any,
          memory: { resource: 'caller-controlled-resource', thread: 'thread-a' },
        }),
      ).rejects.toMatchObject({
        id: 'AGENT_NETWORK_OWNER_UNVERIFIED',
      });
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should not use caller-controlled network memory thread when FGA has no trusted context thread', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const getThreadById = vi.fn(async ({ threadId }: { threadId: string }) => {
        if (threadId === 'caller-thread') {
          throw new Error('caller-controlled thread should not be used');
        }
        return null;
      });
      const memory = {
        hasOwnStorage: true,
        __registerMastra: vi.fn(),
        getConfig: vi.fn(() => ({})),
        getThreadById,
        createThread: vi.fn(async ({ threadId, resourceId }: { threadId: string; resourceId: string }) => ({
          id: threadId,
          resourceId,
          title: 'Network Thread',
          metadata: {},
          createdAt: new Date(),
          updatedAt: new Date(),
        })),
        saveMessages: vi.fn(async () => undefined),
        getMergedThreadConfig: vi.fn(() => ({})),
      };

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        memory: memory as any,
      });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      await agent.network('test', {
        requestContext: requestContext as any,
        runId: 'caller-thread',
        memory: { resource: 'resource-a', thread: 'caller-thread' },
      });

      expect(getThreadById).toHaveBeenCalledWith({ threadId: 'test-run-id' });
      expect(getThreadById).not.toHaveBeenCalledWith({ threadId: 'caller-thread' });
    });
  });

  describe('network resume helpers', () => {
    it('should reject missing users in resumeNetwork before loading network resume state', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const getStorage = vi.fn(() => ({
        getStore: vi.fn(() => ({
          loadWorkflowSnapshot: vi.fn(),
        })),
      }));
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      await expect(agent.resumeNetwork({ approved: true }, { runId: 'missing-run-id' })).rejects.toThrow(
        FGADeniedError,
      );
      expect(getStorage).not.toHaveBeenCalled();
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should reject missing users in network approval helpers when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      await expect(agent.approveNetworkToolCall({ runId: 'missing-run-id' })).rejects.toThrow(FGADeniedError);
      await expect(agent.declineNetworkToolCall({ runId: 'missing-run-id' })).rejects.toThrow(FGADeniedError);
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should reject denied network resume users before loading network resume state', async () => {
      const fgaProvider = createMockFGAProvider(false);
      const getStorage = vi.fn(() => ({
        getStore: vi.fn(() => ({
          loadWorkflowSnapshot: vi.fn(),
        })),
      }));
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      await expect(
        agent.resumeNetwork({ approved: true }, { runId: 'missing-run-id', requestContext: requestContext as any }),
      ).rejects.toThrow(FGADeniedError);
      expect(getStorage).not.toHaveBeenCalled();
    });

    it('should reject callers whose resource does not own the suspended network run', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage, workflowsStore } = createWorkflowRunStorage({ resourceId: 'resource-b' });
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      await expect(
        agent.resumeNetwork({ approved: true }, { runId: 'suspended-run-id', requestContext: requestContext as any }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_OWNER_MISMATCH' });
      expect(workflowsStore.getWorkflowRunById).toHaveBeenCalledWith({
        workflowName: 'agent-loop-main-workflow',
        runId: 'suspended-run-id',
      });
    });

    it('should fail closed when FGA is configured and caller resource is missing for an owned network run', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage } = createWorkflowRunStorage({ resourceId: 'resource-b' });
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(
        agent.resumeNetwork({ approved: true }, { runId: 'suspended-run-id', requestContext: requestContext as any }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_OWNER_UNVERIFIED' });
      expect(getStorage).not.toHaveBeenCalled();
    });

    it('should fail closed when FGA is configured and the persisted network run has no owner', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage } = createWorkflowRunStorage({ resourceId: undefined });
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      await expect(
        agent.resumeNetwork({ approved: true }, { runId: 'suspended-run-id', requestContext: requestContext as any }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_PERSISTED_RUN_NO_OWNER' });
    });

    it('should authorize approval helpers with the default network request context', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        defaultNetworkOptions: { requestContext: requestContext as any },
      });
      (agent as any).__registerMastra(mastra);

      try {
        await agent.approveNetworkToolCall({ runId: 'missing-run-id' });
      } catch {
        // Expected to fail after authorization because no suspended network state exists.
      }

      try {
        await agent.declineNetworkToolCall({ runId: 'missing-run-id' });
      } catch {
        // Expected to fail after authorization because no suspended network state exists.
      }

      expect(fgaProvider.require).toHaveBeenCalledTimes(2);
      expect(fgaProvider.require).toHaveBeenCalledWith(
        { id: 'default-user', organizationMembershipId: 'default-om' },
        expect.objectContaining({
          resource: { type: 'agent', id: 'test-agent' },
          permission: 'agents:execute',
          context: expect.objectContaining({
            requestContext: expect.any(RequestContext),
            resourceId: 'resource-a',
            metadata: expect.objectContaining({ agentId: 'test-agent', agentName: 'test-agent' }),
          }),
        }),
      );
      expect(requestContext.has('__mastra_networkToolApprovalResume')).toBe(false);
    });
  });

  describe('listSuspendedRuns()', () => {
    it('requires and authorizes the reserved resource before storage discovery', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage, workflowsStore } = createWorkflowRunStorage({ resourceId: 'resource-a' });
      const mastra = createMockMastra(fgaProvider, getStorage);
      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');
      await expect(agent.listSuspendedRuns({ requestContext })).resolves.toEqual({ runs: [], total: 0 });
      expect(workflowsStore.listWorkflowRuns).toHaveBeenCalledOnce();
      expectAgentExecutionRequire(fgaProvider, { id: 'user-1' }, { resourceId: 'resource-a' });
    });

    it('rejects missing or conflicting reserved resource ids before storage discovery', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage, workflowsStore } = createWorkflowRunStorage({ resourceId: 'resource-a' });
      const mastra = createMockMastra(fgaProvider, getStorage);
      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const missingResource = new RequestContext();
      missingResource.set('user', { id: 'user-1' });
      await expect(agent.listSuspendedRuns({ requestContext: missingResource })).rejects.toMatchObject({
        id: 'AGENT_LIST_SUSPENDED_RUNS_OWNER_UNVERIFIED',
      });

      const conflictingResource = new RequestContext();
      conflictingResource.set('user', { id: 'user-1' });
      conflictingResource.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');
      await expect(
        agent.listSuspendedRuns({ requestContext: conflictingResource, resourceId: 'resource-b' }),
      ).rejects.toMatchObject({ id: 'AGENT_LIST_SUSPENDED_RUNS_OWNER_MISMATCH' });
      expect(workflowsStore.listWorkflowRuns).not.toHaveBeenCalled();
    });
  });

  describe('resumeStream()', () => {
    it('should call FGA provider before loading a persisted snapshot', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      await expect(
        agent.resumeStream({ approved: true }, { runId: 'missing-run-id', requestContext: requestContext as any }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND' });

      expectAgentExecutionRequire(fgaProvider, { id: 'user-1', organizationMembershipId: 'om-1' }, { requestContext });
    });

    it('should reject denied users before loading a persisted snapshot', async () => {
      const fgaProvider = createMockFGAProvider(false);
      const getStorage = vi.fn(() => ({
        getStore: vi.fn(() => ({
          loadWorkflowSnapshot: vi.fn(),
        })),
      }));
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(
        agent.resumeStream({ approved: true }, { runId: 'missing-run-id', requestContext: requestContext as any }),
      ).rejects.toThrow(FGADeniedError);
      expect(getStorage).not.toHaveBeenCalled();
    });

    it('should reject missing users before loading a persisted snapshot when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const getStorage = vi.fn(() => ({
        getStore: vi.fn(() => ({
          loadWorkflowSnapshot: vi.fn(),
        })),
      }));
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      await expect(agent.resumeStream({ approved: true }, { runId: 'missing-run-id' })).rejects.toThrow(FGADeniedError);
      expect(getStorage).not.toHaveBeenCalled();
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should ignore caller-supplied preflight skip markers', async () => {
      const fgaProvider = createMockFGAProvider(false);
      const getStorage = vi.fn(() => ({
        getStore: vi.fn(() => ({
          loadWorkflowSnapshot: vi.fn(),
        })),
      }));
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(
        agent.resumeStream({ approved: true }, {
          runId: 'missing-run-id',
          requestContext: requestContext as any,
          _skipAgentExecutionPreflight: true,
        } as any),
      ).rejects.toThrow(FGADeniedError);
      expect(getStorage).not.toHaveBeenCalled();
    });

    it('should authorize default requestContext before loading a persisted snapshot', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        defaultOptions: { requestContext: requestContext as any },
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.resumeStream({ approved: true }, { runId: 'missing-run-id' })).rejects.toMatchObject({
        id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND',
      });

      expectAgentExecutionRequire(fgaProvider, { id: 'default-user', organizationMembershipId: 'default-om' });
    });

    it('should reject callers whose resource does not own the suspended run', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage } = createWorkflowRunStorage({ resourceId: 'resource-b' });
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      await expect(
        agent.resumeStream({ approved: true }, { runId: 'suspended-run-id', requestContext: requestContext as any }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_OWNER_MISMATCH' });
    });

    it('should reject edited approval recovery from a snapshot owned by another agent', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const snapshot = {
        status: 'suspended',
        resumeLabels: {
          'edited-call': { stepId: 'suspendedStep' },
        },
        context: {
          suspendedStep: {
            status: 'suspended',
            suspendPayload: {
              __agentId: 'foreign-agent',
              __streamState: {
                messageList: {
                  memoryInfo: { threadId: 'thread-a', resourceId: 'resource-a' },
                },
              },
              toolCallSuspended: { reason: 'more input' },
              toolCallResume: {
                version: 1,
                originRunId: 'suspended-run-id',
                stepId: 'toolCallStep',
                type: 'suspension',
                toolCallId: 'edited-call',
                toolName: 'test-tool',
                identityDigest: 'approved-digest',
                approvedArgs: { value: 'private' },
                approvalInputIdentityDigest: 'original-digest',
              },
            },
          },
        },
      };
      const { getStorage } = createWorkflowRunStorage({ resourceId: 'resource-a', snapshot });
      const mastra = createMockMastra(fgaProvider, getStorage);
      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      await expect(
        agent.__getAgenticLoopEditedApprovalResume({
          runId: 'suspended-run-id',
          originRunId: 'suspended-run-id',
          toolCallId: 'edited-call',
          toolName: 'test-tool',
          identityDigest: 'approved-digest',
          requestContext,
          threadId: 'thread-a',
          resourceId: 'resource-a',
        }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_AGENT_MISMATCH' });
    });

    it('should preserve resource-only edited approval ownership checks', async () => {
      const snapshot = {
        status: 'suspended',
        resumeLabels: {
          'edited-call': { stepId: 'suspendedStep' },
        },
        context: {
          suspendedStep: {
            status: 'suspended',
            suspendPayload: {
              __agentId: 'test-agent',
              __streamState: {
                messageList: {
                  memoryInfo: { threadId: 'thread-a', resourceId: 'resource-a' },
                },
              },
              toolCallSuspended: { reason: 'more input' },
              toolCallResume: {
                version: 1,
                originRunId: 'suspended-run-id',
                stepId: 'toolCallStep',
                type: 'suspension',
                toolCallId: 'edited-call',
                toolName: 'test-tool',
                identityDigest: 'approved-digest',
                approvedArgs: { value: 'private' },
                approvalInputIdentityDigest: 'original-digest',
              },
            },
          },
        },
      };
      const { getStorage } = createWorkflowRunStorage({ resourceId: 'resource-a', snapshot });
      const mastra = createMockMastra(undefined, getStorage);
      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);
      const requestContext = new RequestContext();

      await expect(
        agent.__getAgenticLoopEditedApprovalResume({
          runId: 'suspended-run-id',
          originRunId: 'suspended-run-id',
          toolCallId: 'edited-call',
          toolName: 'test-tool',
          identityDigest: 'approved-digest',
          requestContext,
          resourceId: 'resource-a',
        }),
      ).resolves.toEqual({
        approvedArgs: { value: 'private' },
        approvalInputIdentityDigest: 'original-digest',
      });

      await expect(
        agent.__getAgenticLoopEditedApprovalResume({
          runId: 'suspended-run-id',
          originRunId: 'suspended-run-id',
          toolCallId: 'edited-call',
          toolName: 'test-tool',
          identityDigest: 'approved-digest',
          requestContext,
          resourceId: 'resource-b',
        }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_OWNER_MISMATCH' });
    });

    it('should fail closed when FGA is configured and caller resource is missing for an owned run', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage } = createWorkflowRunStorage({ resourceId: 'resource-b' });
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(
        agent.resumeStream({ approved: true }, { runId: 'suspended-run-id', requestContext: requestContext as any }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_OWNER_UNVERIFIED' });
    });

    it('should not trust caller-supplied memory resource as owner proof when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage } = createWorkflowRunStorage({ resourceId: 'resource-b' });
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(
        agent.resumeStream(
          { approved: true },
          {
            runId: 'suspended-run-id',
            requestContext: requestContext as any,
            memory: { resource: 'resource-b' },
          },
        ),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_OWNER_UNVERIFIED' });
    });

    it('should allow non-FGA local resume callers to prove ownership with memory resource', async () => {
      const { getStorage } = createWorkflowRunStorage({ resourceId: 'resource-b' });
      const mastra = createMockMastra(undefined, getStorage);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel() as any,
      });
      (agent as any).__registerMastra(mastra);

      let resumeError: unknown;
      try {
        await agent.resumeGenerate(
          { approved: true },
          {
            runId: 'suspended-run-id',
            memory: { resource: 'resource-b' },
          },
        );
      } catch (error) {
        resumeError = error;
      }

      expectNoResumeOwnerError(resumeError);
    });

    it('should fail closed when FGA is configured and the persisted run has no owner resource', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage } = createWorkflowRunStorage({});
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      await expect(
        agent.resumeStream({ approved: true }, { runId: 'suspended-run-id', requestContext: requestContext as any }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_PERSISTED_RUN_NO_OWNER' });
    });
  });

  describe('resumeStreamUntilIdle()', () => {
    it('should reject resumeStream untilIdle before resolving memory for denied users', async () => {
      const fgaProvider = createMockFGAProvider(false);
      const getMemory = vi.fn();
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        memory: getMemory,
      });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(
        agent.resumeStream(
          { approved: true },
          { runId: 'missing-run-id', requestContext: requestContext as any, untilIdle: true },
        ),
      ).rejects.toThrow(FGADeniedError);
      expect(getMemory).not.toHaveBeenCalled();
    });

    it('should reject denied users before resumeStreamUntilIdle resolves memory', async () => {
      const fgaProvider = createMockFGAProvider(false);
      const getMemory = vi.fn();
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        memory: getMemory,
      });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(
        agent.resumeStreamUntilIdle(
          { approved: true },
          { runId: 'missing-run-id', requestContext: requestContext as any },
        ),
      ).rejects.toThrow(FGADeniedError);
      expect(getMemory).not.toHaveBeenCalled();
    });

    it('should reject missing users before resumeStreamUntilIdle resolves memory when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const getMemory = vi.fn();
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        memory: getMemory,
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.resumeStreamUntilIdle({ approved: true }, { runId: 'missing-run-id' })).rejects.toThrow(
        FGADeniedError,
      );
      expect(getMemory).not.toHaveBeenCalled();
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should only check FGA once for authorized resumeStreamUntilIdle callers', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      await expect(
        agent.resumeStreamUntilIdle(
          { approved: true },
          { runId: 'missing-run-id', requestContext: requestContext as any },
        ),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND' });

      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
      expectAgentExecutionRequire(
        fgaProvider,
        { id: 'user-1', organizationMembershipId: 'om-1' },
        { requestContext, runId: 'missing-run-id' },
      );
    });

    it('should authorize default requestContext before resolving idle memory', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        defaultOptions: { requestContext: requestContext as any },
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.resumeStreamUntilIdle({ approved: true }, { runId: 'missing-run-id' })).rejects.toMatchObject({
        id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND',
      });

      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
      expectAgentExecutionRequire(
        fgaProvider,
        { id: 'default-user', organizationMembershipId: 'default-om' },
        {
          runId: 'missing-run-id',
        },
      );
    });

    it('should authorize merged resumeStreamUntilIdle options when caller memory overrides defaults', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        defaultOptions: {
          requestContext: requestContext as any,
          memory: { resource: 'default-resource', thread: 'default-thread' },
        },
      });
      (agent as any).__registerMastra(mastra);

      await expect(
        agent.resumeStreamUntilIdle(
          { approved: true },
          { runId: 'missing-run-id', memory: { resource: 'caller-resource', thread: 'caller-thread' } },
        ),
      ).rejects.toMatchObject({
        id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND',
      });

      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
      expectAgentExecutionRequire(
        fgaProvider,
        { id: 'default-user', organizationMembershipId: 'default-om' },
        { resourceId: 'caller-resource', runId: 'missing-run-id' },
      );
    });

    it('should enforce run owner checks through resumeStreamUntilIdle', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage } = createWorkflowRunStorage({ resourceId: 'resource-b' });
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      await expect(
        agent.resumeStreamUntilIdle(
          { approved: true },
          { runId: 'suspended-run-id', requestContext: requestContext as any },
        ),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_OWNER_MISMATCH' });
    });
  });

  describe('resumeGenerate()', () => {
    it('should call FGA provider before loading a persisted snapshot', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1', organizationMembershipId: 'om-1' });

      await expect(
        agent.resumeGenerate({ approved: true }, { runId: 'missing-run-id', requestContext: requestContext as any }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND' });

      expectAgentExecutionRequire(
        fgaProvider,
        { id: 'user-1', organizationMembershipId: 'om-1' },
        { requestContext, runId: 'missing-run-id' },
      );
    });

    it('should reject denied users before loading a persisted snapshot', async () => {
      const fgaProvider = createMockFGAProvider(false);
      const getStorage = vi.fn(() => ({
        getStore: vi.fn(() => ({
          loadWorkflowSnapshot: vi.fn(),
        })),
      }));
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });

      await expect(
        agent.resumeGenerate({ approved: true }, { runId: 'missing-run-id', requestContext: requestContext as any }),
      ).rejects.toThrow(FGADeniedError);
      expect(getStorage).not.toHaveBeenCalled();
    });

    it('should reject missing users before loading a persisted snapshot when FGA is configured', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const getStorage = vi.fn(() => ({
        getStore: vi.fn(() => ({
          loadWorkflowSnapshot: vi.fn(),
        })),
      }));
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      await expect(agent.resumeGenerate({ approved: true }, { runId: 'missing-run-id' })).rejects.toThrow(
        FGADeniedError,
      );
      expect(getStorage).not.toHaveBeenCalled();
      expect(fgaProvider.require).not.toHaveBeenCalled();
    });

    it('should authorize default requestContext before loading a persisted snapshot', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const mastra = createMockMastra(fgaProvider);
      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'default-user', organizationMembershipId: 'default-om' });

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: {} as any,
        defaultOptions: { requestContext: requestContext as any },
      });
      (agent as any).__registerMastra(mastra);

      await expect(agent.resumeGenerate({ approved: true }, { runId: 'missing-run-id' })).rejects.toMatchObject({
        id: 'AGENT_RESUME_NO_SNAPSHOT_FOUND',
      });

      expectAgentExecutionRequire(
        fgaProvider,
        { id: 'default-user', organizationMembershipId: 'default-om' },
        {
          runId: 'missing-run-id',
        },
      );
    });

    it('should reject callers whose resource does not own the suspended generate run', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage } = createWorkflowRunStorage({ resourceId: 'resource-b' });
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: {} as any });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      await expect(
        agent.resumeGenerate({ approved: true }, { runId: 'suspended-run-id', requestContext: requestContext as any }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_OWNER_MISMATCH' });
    });

    it('should allow a caller whose resource owns the suspended generate run', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage } = createWorkflowRunStorage({ resourceId: 'resource-a' });
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel() as any,
      });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      let resumeError: unknown;
      try {
        await agent.resumeGenerate(
          { approved: true },
          { runId: 'suspended-run-id', requestContext: requestContext as any },
        );
      } catch (error) {
        resumeError = error;
      }

      expectNoResumeOwnerError(resumeError);
    });

    it('should fall back to loadWorkflowSnapshot when getWorkflowRunById returns a serialized snapshot', async () => {
      const fgaProvider = createMockFGAProvider(true);
      const { getStorage, workflowsStore } = createWorkflowRunStorage({
        resourceId: 'resource-a',
        snapshot: '{"context":{}}',
        loadedSnapshot: {
          status: 'suspended',
          context: {
            suspendedStep: {
              status: 'suspended',
              suspendPayload: { __agentId: 'test-agent' },
            },
          },
        },
      });
      const mastra = createMockMastra(fgaProvider, getStorage);

      const agent = new Agent({
        id: 'test-agent',
        name: 'test-agent',
        instructions: 'test',
        model: createMockModel() as any,
      });
      (agent as any).__registerMastra(mastra);

      const requestContext = new RequestContext();
      requestContext.set('user', { id: 'user-1' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-a');

      let resumeError: unknown;
      try {
        await agent.resumeGenerate(
          { approved: true },
          { runId: 'suspended-run-id', requestContext: requestContext as any },
        );
      } catch (error) {
        resumeError = error;
      }

      expect(workflowsStore.loadWorkflowSnapshot).toHaveBeenCalledWith({
        workflowName: 'agentic-loop',
        runId: 'suspended-run-id',
      });
      expectNoResumeOwnerError(resumeError);
    });
  });
});

describe('DurableAgent FGA checks', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  // DurableAgent overrides stream()/generate() and runs a workflow; it must
  // still enforce agents:execute before execution (regression for the durable
  // bypass). Denial happens before the model runs.
  async function expectDurableDenial(method: 'generate' | 'stream') {
    const fgaProvider = createMockFGAProvider(false);
    const model = createMockModel();
    const pubsub = new EventEmitterPubSub();
    const base = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model });
    const durableAgent = createDurableAgent({ agent: base, pubsub });
    const mastra = new Mastra({ agents: {}, logger: false, pubsub, server: { fga: fgaProvider } });
    (durableAgent as any).__registerMastra(mastra);

    const requestContext = new RequestContext();
    requestContext.set('user', { id: 'user-1' });
    requestContext.set('organizationId', 'org-1');

    try {
      await expect((durableAgent as any)[method]('test', { requestContext: requestContext as any })).rejects.toThrow(
        FGADeniedError,
      );
      expect(fgaProvider.require).toHaveBeenCalled();
      expect(model.doGenerateCalls).toHaveLength(0);
    } finally {
      await mastra.stopWorkers?.();
      await pubsub.close();
    }
  }

  it('generate() denies before durable execution when agents:execute is denied', async () => {
    await expectDurableDenial('generate');
  });

  it('denies before durable memory reads when memory:read is denied', async () => {
    const fgaProvider = createMockFGAProvider(true);
    vi.mocked(fgaProvider.require).mockImplementation(async (_user, input) => {
      if (input.permission === 'memory:read') {
        throw new FGADeniedError({ id: 'user-1' }, input.resource, input.permission);
      }
    });
    const memory = new MockMemory();
    const getThreadById = vi.spyOn(memory, 'getThreadById');
    const pubsub = new EventEmitterPubSub();
    const base = new Agent({
      id: 'test-agent',
      name: 'test-agent',
      instructions: 'test',
      model: createMockModel(),
      memory,
    });
    const durableAgent = createDurableAgent({ agent: base, pubsub });
    const mastra = new Mastra({ agents: {}, logger: false, pubsub, server: { fga: fgaProvider } });
    (durableAgent as any).__registerMastra(mastra);

    const requestContext = new RequestContext();
    requestContext.set('user', { id: 'user-1' });
    requestContext.set('organizationId', 'org-1');
    // PF-5928 adaptation (fork L24 FGA fail-closed): with FGA on, a DurableAgent run must carry a
    // verified thread and resource identity, or it is refused before the memory:read check.
    requestContext.set(MASTRA_THREAD_ID_KEY, 'thread-1');
    requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-1');

    try {
      await expect(
        durableAgent.generate('test', {
          memory: { thread: 'thread-1', resource: 'resource-1' },
          requestContext,
        }),
      ).rejects.toThrow('FGA authorization denied: user user-1 cannot memory:read on thread:thread-1');
      expect(getThreadById).not.toHaveBeenCalled();
      expect(fgaProvider.require).toHaveBeenCalledWith(
        expect.objectContaining({ id: 'user-1' }),
        expect.objectContaining({
          permission: 'memory:read',
          resource: { type: 'thread', id: 'thread-1' },
          context: expect.objectContaining({ metadata: expect.objectContaining({ agentId: 'test-agent' }) }),
        }),
      );
    } finally {
      await mastra.stopWorkers?.();
      await pubsub.close();
    }
  });

  it('stream() denies before durable execution when agents:execute is denied', async () => {
    await expectDurableDenial('stream');
  });

  it('resume() uses only the current call actor for authorization and workflow execution', async () => {
    const requireActor = vi.fn().mockResolvedValue(undefined);
    const requireUser = vi.fn().mockResolvedValue(undefined);
    const fgaProvider = { ...createMockFGAProvider(true), require: requireUser, requireActor };
    const pubsub = new EventEmitterPubSub();
    let defaultActor: { actorKind: 'system'; agentId: string; sourceWorkflow?: string } | undefined = {
      actorKind: 'system',
      agentId: 'default-system-agent',
      sourceWorkflow: 'default-workflow',
    };
    const defaultOptions = vi.fn(() => (defaultActor ? { actor: defaultActor } : {}));
    const base = new Agent({
      id: 'test-agent',
      name: 'test-agent',
      instructions: 'test',
      model: createMockModel(),
      defaultOptions,
    });
    const durableAgent = createDurableAgent({ agent: base, pubsub });
    const mastra = new Mastra({ agents: {}, logger: false, pubsub, server: { fga: fgaProvider } });
    (durableAgent as any).__registerMastra(mastra);

    const user = { id: 'resume-user', organizationMembershipId: 'membership-1' };
    const requestContext = new RequestContext();
    requestContext.set('organizationId', 'org-1');
    requestContext.set('user', user);
    const initialActor = { actorKind: 'system' as const, agentId: 'initial-system-agent' };
    // PF-5928 adaptation (fork PF-1875 over upstream #27379): every durable resume validates the
    // persisted agentic-loop row as the ownership authority, and a second resume of a run whose
    // segment already ran needs that row (#27379). Upstream's hand-written bare `suspended` row has
    // no durable workflow input, so the fork refuses it as not owned. Each resume therefore targets
    // its own prepared run: the assertion about per-call actors is unchanged.
    const runIds: string[] = [];
    for (const _run of [0, 1, 2]) {
      const runContext = new RequestContext(requestContext.entries());
      runIds.push((await durableAgent.prepare('test', { requestContext: runContext, actor: initialActor })).runId);
    }
    const resumeWorkflow = vi.fn(async (_params: any) => ({ status: 'suspended' }));
    vi.spyOn(durableAgent, 'getWorkflow').mockReturnValue({
      createRun: vi.fn().mockResolvedValue({ resume: resumeWorkflow }),
    } as any);
    const results: Array<{ cleanup: () => void }> = [];

    try {
      // Fork contract: preparation itself enforces agents:execute fail-closed,
      // so each prepare() already authorized the initial actor once. Each resume()
      // below then authorizes exactly once with its own per-call actor.
      for (const call of [1, 2, 3]) {
        expect(requireActor).toHaveBeenNthCalledWith(
          call,
          initialActor,
          expect.objectContaining({ resource: { type: 'agent', id: 'test-agent' } }),
        );
      }
      const explicitActor = { actorKind: 'system' as const, agentId: 'resume-system-agent' };
      results.push(await durableAgent.resume(runIds[0], { approved: true }, { actor: explicitActor }));
      await vi.waitFor(() => expect(resumeWorkflow).toHaveBeenCalledTimes(1));
      expect(requireActor).toHaveBeenNthCalledWith(
        4,
        explicitActor,
        expect.objectContaining({ resource: { type: 'agent', id: 'test-agent' } }),
      );
      // Fork contract: public execution options are boundary-snapshotted, so
      // the workflow receives this call's actor by value, not by reference.
      expect(resumeWorkflow.mock.calls[0]?.[0].actor).toEqual(explicitActor);

      const freshDefaultActor = { actorKind: 'system' as const, agentId: 'fresh-default-agent' };
      defaultActor = freshDefaultActor;
      results.push(await durableAgent.resume(runIds[1], { approved: true }));
      await vi.waitFor(() => expect(resumeWorkflow).toHaveBeenCalledTimes(2));
      expect(requireActor).toHaveBeenNthCalledWith(
        5,
        freshDefaultActor,
        expect.objectContaining({ resource: { type: 'agent', id: 'test-agent' } }),
      );
      expect(resumeWorkflow.mock.calls[1]?.[0].actor).toEqual(freshDefaultActor);

      defaultActor = undefined;
      results.push(await durableAgent.resume(runIds[2], { approved: true }));
      await vi.waitFor(() => expect(resumeWorkflow).toHaveBeenCalledTimes(3));
      expect(requireActor).toHaveBeenCalledTimes(5);
      // The third run's own request context (the boundary snapshot carries the run's durable
      // execution mark too) authorizes the user.
      const userCall = requireUser.mock.calls.at(-1)!;
      expect(userCall[0]).toEqual(user);
      expect(userCall[1]).toMatchObject({ resource: { type: 'agent', id: 'test-agent' } });
      expect(userCall[1].context.metadata.runId).toBe(runIds[2]);
      expect(userCall[1].context.requestContext.get('user')).toEqual(user);
      expect(userCall[1].context.requestContext.get('organizationId')).toBe('org-1');
      expect(resumeWorkflow.mock.calls[2]?.[0].actor).toBeUndefined();
    } finally {
      results.forEach(result => result.cleanup());
      for (const runId of runIds) {
        durableAgent.runRegistry.cleanup(runId);
        globalRunRegistry.delete(runId);
      }
      await mastra.stopWorkers?.();
      await pubsub.close();
    }
  });

  it('cold resume fails closed instead of reusing the persisted actor', async () => {
    const requireActor = vi.fn();
    const fgaProvider = { ...createMockFGAProvider(true), requireActor };
    const pubsub = new EventEmitterPubSub();
    const storage = new InMemoryStore();
    const base = new Agent({
      id: 'test-agent',
      name: 'test-agent',
      instructions: 'test',
      model: createMockModel(),
    });
    const durableAgent = createDurableAgent({ agent: base, pubsub });
    const mastra = new Mastra({ agents: {}, logger: false, pubsub, storage, server: { fga: fgaProvider } });
    (durableAgent as any).__registerMastra(mastra);

    const runId = 'cold-resume-persisted-actor';
    const workflowsStore = await storage.getStore('workflows');
    await workflowsStore?.persistWorkflowSnapshot({
      workflowName: DurableStepIds.AGENTIC_LOOP,
      runId,
      snapshot: {
        runId,
        status: 'suspended',
        context: {
          input: {
            __workflowKind: 'durable-agent',
            runId,
            agentId: durableAgent.id,
            options: { actor: { actorKind: 'system', agentId: 'persisted-system-agent' } },
            state: {},
            requestContextEntries: { organizationId: 'org-1' },
          },
        },
      } as any,
    });

    try {
      await expect(durableAgent.resume(runId, { approved: true })).rejects.toThrow(FGADeniedError);
      expect(requireActor).not.toHaveBeenCalled();
      expect(fgaProvider.require).not.toHaveBeenCalled();
    } finally {
      durableAgent.runRegistry.cleanup(runId);
      globalRunRegistry.delete(runId);
      await mastra.stopWorkers?.();
      await pubsub.close();
    }
  });

  it('cold resume authorizes with the defaults-resolved request context but still fails closed on owner verification', async () => {
    const requireActor = vi.fn().mockResolvedValue(undefined);
    const fgaProvider = { ...createMockFGAProvider(true), requireActor };
    const pubsub = new EventEmitterPubSub();
    const defaultsContext = new RequestContext();
    defaultsContext.set('organizationId', 'org-1');
    defaultsContext.set('user', { id: 'defaults-user', organizationMembershipId: 'membership-1' });
    const defaultOptions = vi.fn(() => ({ requestContext: defaultsContext }));
    const base = new Agent({
      id: 'test-agent',
      name: 'test-agent',
      instructions: 'test',
      model: createMockModel(),
      defaultOptions,
    });
    const durableAgent = createDurableAgent({ agent: base, pubsub });
    const mastra = new Mastra({ agents: {}, logger: false, pubsub, server: { fga: fgaProvider } });
    (durableAgent as any).__registerMastra(mastra);

    try {
      // With no explicit and no registry context, the defaults-resolved
      // request context (which carries the authenticated user) is the
      // authorization context, so the principal fail-closed check passes —
      // and the resume then fails closed on the caller's unverified owner
      // ids: a defaults-supplied context never vouches for thread ownership.
      await expect(durableAgent.resume('cold-defaults-ctx-run', { approved: true })).rejects.toMatchObject({
        id: 'AGENT_RESUME_OWNER_UNVERIFIED',
      });
      expect(defaultOptions).toHaveBeenCalled();
      // Fail-closed without ever consulting the provider or storage.
      expect(requireActor).not.toHaveBeenCalled();
      expect(fgaProvider.require).not.toHaveBeenCalled();
    } finally {
      await mastra.stopWorkers?.();
      await pubsub.close();
    }
  });

  it('resume({ untilIdle: true }) authorizes the effective actor exactly once across the whole until-idle resume', async () => {
    const requireActor = vi.fn().mockResolvedValue(undefined);
    const requireUser = vi.fn().mockResolvedValue(undefined);
    const fgaProvider = { ...createMockFGAProvider(true), require: requireUser, requireActor };
    const pubsub = new EventEmitterPubSub();
    const defaultOptions = vi.fn(() => ({}));
    const base = new Agent({
      id: 'test-agent',
      name: 'test-agent',
      instructions: 'test',
      model: createMockModel(),
      defaultOptions,
    });
    const durableAgent = createDurableAgent({ agent: base, pubsub });
    const mastra = new Mastra({ agents: {}, logger: false, pubsub, server: { fga: fgaProvider } });
    (durableAgent as any).__registerMastra(mastra);

    const user = { id: 'until-idle-user', organizationMembershipId: 'membership-1' };
    const requestContext = new RequestContext();
    requestContext.set('organizationId', 'org-1');
    requestContext.set('user', user);
    const initialActor = { actorKind: 'system' as const, agentId: 'initial-system-agent' };
    const { runId } = await durableAgent.prepare('test', { requestContext, actor: initialActor });
    const resumeWorkflow = vi.fn().mockResolvedValue({ status: 'suspended' });
    vi.spyOn(durableAgent, 'getWorkflow').mockReturnValue({
      createRun: vi.fn().mockResolvedValue({ resume: resumeWorkflow }),
    } as any);
    let result: { cleanup: () => void } | undefined;

    try {
      // prepare() authorized the initial actor (fork contract: preparation
      // enforces agents:execute fail-closed).
      expect(requireActor).toHaveBeenCalledTimes(1);
      const authorizeCallsAfterPrepare = requireActor.mock.calls.length;
      const defaultOptionsCallsAfterPrepare = defaultOptions.mock.calls.length;

      const explicitActor = { actorKind: 'system' as const, agentId: 'until-idle-actor' };
      result = await durableAgent.resume(runId, { approved: true }, {
        requestContext,
        actor: explicitActor,
        untilIdle: true,
      } as any);
      await vi.waitFor(() => expect(resumeWorkflow).toHaveBeenCalledTimes(1));

      // The whole until-idle resume — the outer preflight plus the idle
      // wrapper's inner resume() — consults the provider exactly ONCE. The
      // outer authorization is carried to the inner call on the wrapper-owned
      // resolved-defaults lane, so the inner preflight keeps every fail-closed
      // gate but never re-authorizes.
      expect(requireActor).toHaveBeenCalledTimes(authorizeCallsAfterPrepare + 1);
      expect(requireActor).toHaveBeenLastCalledWith(
        explicitActor,
        expect.objectContaining({ resource: { type: 'agent', id: 'test-agent' } }),
      );
      // Dynamic defaults were resolved exactly once for the whole call.
      expect(defaultOptions).toHaveBeenCalledTimes(defaultOptionsCallsAfterPrepare + 1);
      // The workflow segment received this call's actor.
      expect(resumeWorkflow.mock.calls[0]?.[0].actor).toEqual(explicitActor);
    } finally {
      result?.cleanup();
      durableAgent.runRegistry.cleanup(runId);
      globalRunRegistry.delete(runId);
      await mastra.stopWorkers?.();
      await pubsub.close();
    }
  });

  it.each([
    { name: 'generate()', method: 'generate' as const },
    { name: 'stream()', method: 'stream' as const },
    { name: 'stream({ untilIdle: true })', method: 'stream' as const, untilIdle: true },
  ])('$name authorizes the effective default actor exactly once', async ({ method, untilIdle }) => {
    const requireActor = vi
      .fn()
      .mockRejectedValue(new FGADeniedError(null, { type: 'agent', id: 'test-agent' }, 'agents:execute'));
    const fgaProvider = { ...createMockFGAProvider(true), requireActor };
    const model = createMockModel();
    const pubsub = new EventEmitterPubSub();
    const defaultOptions = vi.fn(() => ({
      actor: { actorKind: 'system' as const, agentId: 'default-system-agent' },
    }));
    const base = new Agent({
      id: 'test-agent',
      name: 'test-agent',
      instructions: 'test',
      model,
      defaultOptions,
    });
    const durableAgent = createDurableAgent({ agent: base, pubsub });
    const mastra = new Mastra({ agents: {}, logger: false, pubsub, server: { fga: fgaProvider } });
    (durableAgent as any).__registerMastra(mastra);

    const requestContext = new RequestContext();
    requestContext.set('organizationId', 'org-1');

    try {
      await expect((durableAgent as any)[method]('test', { requestContext, untilIdle })).rejects.toThrow(
        FGADeniedError,
      );
      expect(defaultOptions).toHaveBeenCalledTimes(1);
      expect(requireActor).toHaveBeenCalledWith(
        expect.objectContaining({ agentId: 'default-system-agent' }),
        expect.objectContaining({ resource: { type: 'agent', id: 'test-agent' } }),
      );
      expect(model.doGenerateCalls).toHaveLength(0);
    } finally {
      await mastra.stopWorkers?.();
      await pubsub.close();
    }
  });

  it('forwards trusted resume context and the tool-call label', async () => {
    const pubsub = new EventEmitterPubSub();
    const base = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: createMockModel() });
    const durableAgent = createDurableAgent({ agent: base, pubsub });
    const output = { fullStream: new ReadableStream() };
    const resume = vi.spyOn(durableAgent, 'resume').mockResolvedValue({ output } as any);
    const requestContext = new RequestContext();
    const actor = { actorKind: 'system' as const, agentId: 'approval-agent' };

    try {
      await expect(
        durableAgent.resumeStream({ approved: true }, {
          runId: 'run-1',
          toolCallId: 'tool-call-1',
          requestContext,
          memory: { resource: 'resource-1' },
          actor,
        } as any),
      ).resolves.toBe(output);
      expect(resume).toHaveBeenCalledWith(
        'run-1',
        { approved: true },
        expect.objectContaining({ toolCallId: 'tool-call-1', requestContext, actor }),
      );
    } finally {
      await pubsub.close();
    }
  });

  it.each([
    ['approveToolCallGenerate', true],
    ['declineToolCallGenerate', false],
  ] as const)('%s uses the durable generate resume signature', async (method, approved) => {
    const pubsub = new EventEmitterPubSub();
    const base = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: createMockModel() });
    const durableAgent = createDurableAgent({ agent: base, pubsub });
    const resumeGenerate = vi.spyOn(durableAgent, 'resumeGenerate').mockResolvedValue({ text: 'ok' } as any);

    try {
      await (durableAgent as any)[method]({ runId: 'run-1', toolCallId: 'tool-call-1' });
      // PF-5928 adaptation (upstream): resumeGenerate now takes `(resumeData, { runId, ... })`,
      // matching Agent.resumeGenerate; the positional runId form is deprecated.
      expect(resumeGenerate).toHaveBeenCalledWith(
        { approved },
        expect.objectContaining({ runId: 'run-1', toolCallId: 'tool-call-1' }),
      );
    } finally {
      await pubsub.close();
    }
  });
});

describe('Agent FGA with a real Mastra instance', () => {
  // The agentic loop runs as internal workflows. Its nested iteration workflow
  // used to be FGA-checked as `workflow:executionWorkflow`, so a user granted
  // only `agents:execute` on the agent was denied on every call.
  it('lets a user with only agents:execute on the agent generate a response', async () => {
    const grants = new Set(['user-1:agent:test-agent:agents:execute']);
    const fgaProvider: IFGAProvider = {
      check: vi.fn(),
      require: vi.fn(async (user: any, { resource, permission }: any) => {
        if (!grants.has(`${user?.id}:${resource.type}:${resource.id}:${permission}`)) {
          throw new FGADeniedError(user, resource, permission);
        }
      }),
      filterAccessible: vi.fn(),
    };
    const agent = new Agent({ id: 'test-agent', name: 'test-agent', instructions: 'test', model: createMockModel() });
    const mastra = new Mastra({
      logger: false,
      storage: new InMemoryStore(),
      agents: { agent },
      server: { fga: fgaProvider },
    });

    const requestContext = new RequestContext();
    requestContext.set('user', { id: 'user-1' });
    const result = await mastra.getAgent('agent').generate('hi', { requestContext });

    expect(result.text).toBe('ok');
  });
});
