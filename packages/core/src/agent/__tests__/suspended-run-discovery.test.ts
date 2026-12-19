/**
 * Storage-backed suspended-run discovery.
 *
 * `getActiveThreadRunId()` is backed by an in-memory map, so it returns
 * `undefined` after a server restart or on a different instance. These tests
 * cover the durable path: `agent.listSuspendedRuns()` discovers suspended runs from
 * workflow snapshot storage, and `sendToolApproval()` falls back to it when
 * the in-memory map has no entry — making HITL approvals survive restarts.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';
import type { IFGAProvider } from '../../auth/ee/interfaces/fga';
import { EventEmitterPubSub } from '../../events/event-emitter';
import { Mastra } from '../../mastra';
import { MockMemory } from '../../memory/mock';
import { MASTRA_RESOURCE_ID_KEY, MASTRA_THREAD_ID_KEY, RequestContext } from '../../request-context';
import { getSnapshotMemoryInfo, InMemoryStore } from '../../storage';
import { createTool } from '../../tools';
import type { WorkflowRunState } from '../../workflows/types';
import { Agent } from '../agent';
import { DurableStepIds } from '../durable/constants';
import { createDurableAgent } from '../durable/create-durable-agent';
import { globalRunRegistry } from '../durable/run-registry';
import { agentThreadStreamRuntime } from '../thread-stream-runtime';
import { convertArrayToReadableStream, MockLanguageModelV2 } from './mock-model';

const mockFindUser = vi.fn().mockImplementation(async (data: { name: string }) => {
  return { name: data.name, email: 'dero@mail.com' };
});

function createFindUserTool() {
  return createTool({
    id: 'Find user tool',
    description: 'Returns the name and email of a user',
    inputSchema: z.object({ name: z.string() }),
    requireApproval: true,
    execute: async input => {
      return mockFindUser(input);
    },
  });
}

function createMockModel({
  toolCallOnFirstCall = true,
  toolCallId = 'call-1',
  toolName = 'findUserTool',
}: { toolCallOnFirstCall?: boolean; toolCallId?: string; toolName?: string } = {}) {
  let callCount = 0;
  return new MockLanguageModelV2({
    doStream: async () => {
      callCount++;
      if (toolCallOnFirstCall && callCount === 1) {
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
            {
              type: 'tool-call',
              toolCallId,
              toolName,
              input: '{"name":"Dero Israel"}',
              providerExecuted: false,
            },
            {
              type: 'finish',
              finishReason: 'tool-calls',
              usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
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
          { type: 'text-start', id: 'text-1' },
          { type: 'text-delta', id: 'text-1', delta: 'User found' },
          { type: 'text-end', id: 'text-1' },
          {
            type: 'finish',
            finishReason: 'stop',
            usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
          },
        ]),
      };
    },
  });
}

/**
 * Emits two parallel tool calls on the first model turn, then a final text
 * answer. When both tools require approval the loop forces sequential
 * (concurrency 1) execution, so the calls suspend one at a time.
 */
function createParallelToolCallsModel() {
  let callCount = 0;
  return new MockLanguageModelV2({
    doStream: async () => {
      callCount++;
      if (callCount === 1) {
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
            {
              type: 'tool-call',
              toolCallId: 'call-A',
              toolName: 'toolA',
              input: '{"name":"A"}',
              providerExecuted: false,
            },
            {
              type: 'tool-call',
              toolCallId: 'call-B',
              toolName: 'toolB',
              input: '{"name":"B"}',
              providerExecuted: false,
            },
            {
              type: 'finish',
              finishReason: 'tool-calls',
              usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 },
            },
          ]),
        };
      }
      return {
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
        stream: convertArrayToReadableStream([
          { type: 'stream-start', warnings: [] },
          { type: 'response-metadata', id: 'id-final', modelId: 'mock-model-id', timestamp: new Date(0) },
          { type: 'text-start', id: 'text-1' },
          { type: 'text-delta', id: 'text-1', delta: 'done' },
          { type: 'text-end', id: 'text-1' },
          { type: 'finish', finishReason: 'stop', usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 } },
        ]),
      };
    },
  });
}

function createApprovalTool(id: string) {
  return createTool({
    id,
    description: id,
    inputSchema: z.object({ name: z.string() }),
    requireApproval: true,
    execute: async input => input,
  });
}

/**
 * A model that always delegates by emitting a single tool call to a named
 * sub-agent. Used to build multi-level supervisor → sub-agent chains: each
 * delegating agent re-suspends its own loop when the agent it called suspends.
 */
function createDelegationModel({ toolName, toolCallId }: { toolName: string; toolCallId: string }) {
  return new MockLanguageModelV2({
    doStream: async () => ({
      rawCall: { rawPrompt: null, rawSettings: {} },
      warnings: [],
      stream: convertArrayToReadableStream([
        { type: 'stream-start', warnings: [] },
        { type: 'response-metadata', id: `${toolCallId}-0`, modelId: 'mock-model-id', timestamp: new Date(0) },
        {
          type: 'tool-call',
          toolCallId,
          toolName,
          input: '{"message":"Find Dero Israel"}',
          providerExecuted: false,
        },
        { type: 'finish', finishReason: 'tool-calls', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
      ]),
    }),
  });
}

function createSuspendedSetup({
  storage = new InMemoryStore(),
  toolCallOnFirstCall = true,
  toolCallId,
  fgaProvider,
  requestContextSchema,
}: {
  storage?: InMemoryStore;
  toolCallOnFirstCall?: boolean;
  toolCallId?: string;
  fgaProvider?: IFGAProvider;
  requestContextSchema?: any;
} = {}) {
  const agent = new Agent({
    id: 'user-agent',
    name: 'User Agent',
    instructions: 'You find users.',
    model: createMockModel({ toolCallOnFirstCall, toolCallId }),
    tools: { findUserTool: createFindUserTool() },
    requestContextSchema,
  });

  const mastra = new Mastra({
    agents: { agent },
    logger: false,
    storage,
    server: fgaProvider ? ({ fga: fgaProvider } as any) : undefined,
  });

  return { agent, mastra, storage };
}

function createFGAProvider(): IFGAProvider {
  return {
    check: vi.fn().mockResolvedValue(true),
    require: vi.fn().mockResolvedValue(undefined),
    filterAccessible: vi.fn(),
  };
}

function createToolSuspensionSetup({
  storage,
  toolCallOnFirstCall,
  onResume,
}: {
  storage: InMemoryStore;
  toolCallOnFirstCall: boolean;
  onResume: (resumeData: { name: string }) => void;
}) {
  const askUserTool = createTool({
    id: 'Ask user tool',
    description: 'Asks the user for the name',
    inputSchema: z.object({ name: z.string() }),
    suspendSchema: z.object({ question: z.string() }),
    resumeSchema: z.object({ name: z.string() }),
    execute: async (_input, context) => {
      if (!context?.agent?.resumeData) {
        return await context?.agent?.suspend({ question: 'Which user?' });
      }
      onResume(context.agent.resumeData);
      return { name: context.agent.resumeData.name, email: 'dero@mail.com' };
    },
  });
  const agent = new Agent({
    id: 'suspending-agent',
    name: 'Suspending Agent',
    instructions: 'You find users.',
    model: createMockModel({ toolName: 'askUserTool', toolCallOnFirstCall }),
    tools: { askUserTool },
  });
  const mastra = new Mastra({ agents: { agent }, logger: false, storage });
  return { agent, mastra };
}

async function suspendRun(agent: Agent, threadId: string, resourceId: string) {
  const stream = await agent.stream('Find the user with name - Dero Israel', {
    requireToolApproval: true,
    memory: { thread: threadId, resource: resourceId },
  });

  let toolCallId = '';
  for await (const chunk of stream.fullStream) {
    if (chunk.type === 'tool-call-approval') {
      toolCallId = chunk.payload.toolCallId;
    }
  }
  expect(toolCallId).toBeTruthy();
  return { runId: stream.runId, toolCallId };
}

async function persistConflictingSuspendedStepOwnership(
  storage: InMemoryStore,
  runId: string,
  conflicting: { threadId: string; resourceId: string },
) {
  const workflowsStore = (await storage.getStore('workflows'))!;
  const run = await workflowsStore.getWorkflowRunById({ runId, workflowName: 'agentic-loop' });
  expect(run).not.toBeNull();
  const snapshot = run!.snapshot as WorkflowRunState;
  const suspendedStep = Object.values(snapshot.context).find(step => step?.status === 'suspended');
  expect(suspendedStep?.suspendPayload?.__streamState).toBeDefined();
  const streamState = suspendedStep!.suspendPayload!.__streamState;
  snapshot.context['conflicting-ownership-step'] = {
    ...suspendedStep,
    suspendPayload: {
      ...suspendedStep!.suspendPayload,
      __streamState: {
        ...streamState,
        messageList: {
          ...streamState.messageList,
          memoryInfo: {
            ...streamState.messageList.memoryInfo,
            ...conflicting,
          },
        },
      },
    },
  } as any;
  await workflowsStore.persistWorkflowSnapshot({
    workflowName: 'agentic-loop',
    runId,
    resourceId: run!.resourceId,
    snapshot,
  });
}

afterEach(() => {
  mockFindUser.mockClear();
  vi.restoreAllMocks();
});

// The loop workflows pick their engine from MASTRA_EVENTED_EXECUTION at
// creation time (per stream call), so discovery must work against rows
// persisted by both the default (direct) engine and the evented engine.
describe.each([
  { engine: 'default', evented: false },
  { engine: 'evented', evented: true },
])('suspended-run discovery ($engine engine)', ({ evented }) => {
  beforeAll(() => {
    if (evented) vi.stubEnv('MASTRA_EVENTED_EXECUTION', 'true');
  });

  afterAll(() => {
    if (evented) vi.unstubAllEnvs();
  });

  describe('agent.listSuspendedRuns()', () => {
    it('returns suspended runs with thread, resource, and tool-call info', async () => {
      const { agent } = createSuspendedSetup();
      const { runId, toolCallId } = await suspendRun(agent, 'thread-1', 'resource-1');

      const { runs, total } = await agent.listSuspendedRuns();
      expect(total).toBe(1);
      expect(runs).toHaveLength(1);
      expect(runs[0]).toEqual({
        runId,
        status: 'suspended',
        workflowName: 'agentic-loop',
        threadId: 'thread-1',
        resourceId: 'resource-1',
        suspendedAt: expect.any(Date),
        toolCalls: [
          {
            toolCallId,
            toolName: 'findUserTool',
            args: { name: 'Dero Israel' },
            requiresApproval: true,
          },
        ],
      });
    }, 30000);

    it('filters by threadId and resourceId', async () => {
      const { agent } = createSuspendedSetup();
      const { runId } = await suspendRun(agent, 'thread-1', 'resource-1');

      expect((await agent.listSuspendedRuns({ threadId: 'thread-1' })).runs).toHaveLength(1);
      expect((await agent.listSuspendedRuns({ threadId: 'other-thread' })).runs).toHaveLength(0);
      expect((await agent.listSuspendedRuns({ resourceId: 'resource-1' })).runs).toHaveLength(1);
      expect((await agent.listSuspendedRuns({ resourceId: 'other-resource' })).runs).toHaveLength(0);

      const scoped = await agent.listSuspendedRuns({ threadId: 'thread-1', resourceId: 'resource-1' });
      expect(scoped.runs.map(run => run.runId)).toEqual([runId]);
      expect(scoped.total).toBe(1);
    }, 30000);

    it('pushes the resourceId filter down to the storage query', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      await suspendRun(agent, 'thread-1', 'resource-1');

      const workflowsStore = (await storage.getStore('workflows'))!;
      const listSpy = vi.spyOn(workflowsStore, 'listWorkflowRuns');

      await agent.listSuspendedRuns({ resourceId: 'resource-1' });

      expect(listSpy).toHaveBeenCalledTimes(1);
      expect(listSpy).toHaveBeenCalledWith(
        expect.objectContaining({ workflowName: 'agentic-loop', status: 'suspended', resourceId: 'resource-1' }),
      );
    }, 30000);

    // PF-4402 user decision: the base Agent scans only `agentic-loop`
    // (DurableAgent owns durable discovery and its snapshot-pair fence), so the
    // upstream #22627 threadId push-down is asserted on that single query.
    it('pushes the threadId filter down to the agentic-loop storage query only (#22627)', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      const { runId } = await suspendRun(agent, 'thread-1', 'resource-1');

      const workflowsStore = (await storage.getStore('workflows'))!;
      const listSpy = vi.spyOn(workflowsStore, 'listWorkflowRuns');

      const { runs } = await agent.listSuspendedRuns({ threadId: 'thread-1' });
      expect(runs.map(run => run.runId)).toEqual([runId]);

      expect(listSpy).toHaveBeenCalledTimes(1);
      expect(listSpy).toHaveBeenCalledWith(
        expect.objectContaining({ workflowName: 'agentic-loop', status: 'suspended', threadId: 'thread-1' }),
      );
      expect(listSpy).not.toHaveBeenCalledWith(expect.objectContaining({ workflowName: DurableStepIds.AGENTIC_LOOP }));
    }, 30000);

    it('paginates with perPage/page while keeping total accurate', async () => {
      // The mock model only tool-calls on its first invocation, so suspend each
      // run from a fresh agent sharing the same storage.
      const storage = new InMemoryStore();
      await suspendRun(createSuspendedSetup({ storage }).agent, 'thread-1', 'resource-1');
      await suspendRun(createSuspendedSetup({ storage }).agent, 'thread-2', 'resource-1');
      const { agent } = createSuspendedSetup({ storage });
      await suspendRun(agent, 'thread-3', 'resource-1');
      const workflowsStore = (await storage.getStore('workflows'))!;
      const listWorkflowRuns = vi.spyOn(workflowsStore, 'listWorkflowRuns');

      const pageOne = await agent.listSuspendedRuns({ resourceId: 'resource-1', perPage: 2, page: 0 });
      expect(pageOne.total).toBe(3);
      expect(pageOne.runs).toHaveLength(2);

      const pageTwo = await agent.listSuspendedRuns({ resourceId: 'resource-1', perPage: 2, page: 1 });
      expect(pageTwo.total).toBe(3);
      expect(pageTwo.runs).toHaveLength(1);

      const pageOneIds = pageOne.runs.map(run => run.runId);
      const pageTwoIds = pageTwo.runs.map(run => run.runId);
      expect(new Set([...pageOneIds, ...pageTwoIds]).size).toBe(3);

      // Without both perPage and page, all matching runs are returned.
      expect((await agent.listSuspendedRuns({ resourceId: 'resource-1', perPage: 2 })).runs).toHaveLength(3);
      expect(listWorkflowRuns).toHaveBeenCalledWith(
        expect.objectContaining({
          page: 0,
          perPage: 100,
          resourceId: 'resource-1',
          status: 'suspended',
          workflowName: 'agentic-loop',
        }),
      );
    }, 30000);

    it('scans bounded standard storage pages while filtering and counting', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      const { runId } = await suspendRun(agent, 'thread-1', 'resource-1');
      const workflowsStore = (await storage.getStore('workflows'))!;
      const seedRun = await workflowsStore.getWorkflowRunById({ runId, workflowName: 'agentic-loop' });
      expect(seedRun).not.toBeNull();
      const seedSnapshot = seedRun!.snapshot as WorkflowRunState;
      type StoredRun = Awaited<ReturnType<typeof workflowsStore.listWorkflowRuns>>['runs'][number];

      let timestamp = 0;
      const createRun = (runId: string, snapshot: WorkflowRunState | string, workflowName = 'agentic-loop') => {
        const createdAt = new Date(timestamp++);
        return {
          runId,
          workflowName,
          resourceId: 'resource-1',
          snapshot,
          createdAt,
          updatedAt: createdAt,
        } satisfies StoredRun;
      };
      const snapshotForAgent = (agentId: string) => {
        const snapshot = structuredClone(seedSnapshot);
        for (const key in snapshot.context) {
          const step = snapshot.context[key];
          if (step?.status === 'suspended' && step.suspendPayload) {
            step.suspendPayload.__agentId = agentId;
          }
        }
        return snapshot;
      };
      const unrelatedRuns = Array.from({ length: 100 }, (_, index) =>
        createRun(`other-${index}`, snapshotForAgent('other-agent')),
      );
      const runningSnapshot = structuredClone(seedSnapshot);
      runningSnapshot.status = 'running';
      const regularRuns = [
        ...unrelatedRuns,
        createRun('regular-first', structuredClone(seedSnapshot)),
        createRun('regular-second', JSON.stringify(seedSnapshot)),
        createRun('malformed', '{'),
        createRun('not-suspended', runningSnapshot),
        ...Array.from({ length: 96 }, (_, index) => createRun(`other-late-${index}`, snapshotForAgent('other-agent'))),
        createRun('regular-third', structuredClone(seedSnapshot)),
      ];
      const durableSnapshot = structuredClone(seedSnapshot);
      for (const step of Object.values(durableSnapshot.context)) {
        if (step?.status === 'suspended' && step.suspendPayload) {
          delete step.suspendPayload.__agentId;
          delete step.suspendPayload.__streamState;
        }
      }
      durableSnapshot.context.input = {
        agentId: agent.id,
        messageListState: { memoryInfo: { threadId: 'thread-1', resourceId: 'resource-1' } },
      };
      const durableRuns = [createRun('durable-first', durableSnapshot, DurableStepIds.AGENTIC_LOOP)];
      const runsByWorkflow = new Map([
        ['agentic-loop', regularRuns],
        [DurableStepIds.AGENTIC_LOOP, durableRuns],
      ]);
      const listSpy = vi.spyOn(workflowsStore, 'listWorkflowRuns').mockImplementation(async args => {
        const workflowRuns = runsByWorkflow.get(args?.workflowName!) ?? [];
        const currentPage = args?.page ?? 0;
        const currentPerPage = args?.perPage ?? workflowRuns.length;
        if (typeof currentPerPage !== 'number') throw new Error('expected numeric storage page size');

        return {
          runs: workflowRuns.slice(currentPage * currentPerPage, (currentPage + 1) * currentPerPage),
          total: workflowRuns.length,
        };
      });

      const firstPage = await agent.listSuspendedRuns({ resourceId: 'resource-1', perPage: 1, page: 0 });
      expect(firstPage).toMatchObject({ total: 3, runs: [{ runId: 'regular-first' }] });
      expect(listSpy.mock.calls.map(([args]) => [args?.workflowName, args?.page, args?.perPage])).toEqual([
        ['agentic-loop', 0, 100],
        ['agentic-loop', 1, 100],
        ['agentic-loop', 2, 100],
      ]);
      expect(listSpy).not.toHaveBeenCalledWith(expect.objectContaining({ workflowName: DurableStepIds.AGENTIC_LOOP }));
      expect(listSpy).toHaveBeenCalledWith(
        expect.objectContaining({ status: 'suspended', resourceId: 'resource-1', perPage: 100 }),
      );

      listSpy.mockClear();
      const secondPage = await agent.listSuspendedRuns({
        resourceId: 'resource-1',
        threadId: 'thread-1',
        perPage: 2,
        page: 1,
      });
      expect(secondPage).toMatchObject({
        total: 3,
        runs: [{ runId: 'regular-third' }],
      });
      expect(listSpy.mock.calls.map(([args]) => [args?.workflowName, args?.page, args?.perPage])).toEqual([
        ['agentic-loop', 0, 100],
        ['agentic-loop', 1, 100],
        ['agentic-loop', 2, 100],
      ]);
      expect(listSpy).not.toHaveBeenCalledWith(expect.objectContaining({ workflowName: DurableStepIds.AGENTIC_LOOP }));

      runsByWorkflow.set(
        'agentic-loop',
        Array.from({ length: 100 }, (_, index) => createRun(`exact-multiple-${index}`, structuredClone(seedSnapshot))),
      );
      runsByWorkflow.set(DurableStepIds.AGENTIC_LOOP, []);
      listSpy.mockClear();

      const outOfRangePage = await agent.listSuspendedRuns({ resourceId: 'resource-1', perPage: 10, page: 10 });
      expect(outOfRangePage).toEqual({ runs: [], total: 100 });
      expect(listSpy.mock.calls.map(([args]) => [args?.workflowName, args?.page, args?.perPage])).toEqual([
        ['agentic-loop', 0, 100],
        ['agentic-loop', 1, 100],
      ]);
      expect(listSpy).not.toHaveBeenCalledWith(expect.objectContaining({ workflowName: DurableStepIds.AGENTIC_LOOP }));
    }, 30000);

    it('only returns runs owned by the listing agent', async () => {
      const storage = new InMemoryStore();
      const agentA = new Agent({
        id: 'agent-a',
        name: 'Agent A',
        instructions: 'You find users.',
        model: createMockModel(),
        tools: { findUserTool: createFindUserTool() },
      });
      const agentB = new Agent({
        id: 'agent-b',
        name: 'Agent B',
        instructions: 'You find users.',
        model: createMockModel(),
        tools: { findUserTool: createFindUserTool() },
      });
      new Mastra({ agents: { agentA, agentB }, logger: false, storage });

      // Both agents suspend for the same resource (distinct threads — a thread
      // only allows one active run at a time).
      const { runId: runA } = await suspendRun(agentA, 'thread-a', 'shared-resource');
      const { runId: runB } = await suspendRun(agentB, 'thread-b', 'shared-resource');

      const listedByA = await agentA.listSuspendedRuns({ resourceId: 'shared-resource' });
      expect(listedByA.runs.map(run => run.runId)).toEqual([runA]);
      expect(listedByA.total).toBe(1);

      const listedByB = await agentB.listSuspendedRuns({ resourceId: 'shared-resource' });
      expect(listedByB.runs.map(run => run.runId)).toEqual([runB]);
      expect(listedByB.total).toBe(1);

      await expect(
        agentB.approveToolCall({
          runId: runA,
          memory: { thread: 'thread-a', resource: 'shared-resource' },
        }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_AGENT_MISMATCH' });
      await expect(
        agentA.approveToolCall({
          runId: runA,
          memory: { thread: 'thread-a', resource: 'other-resource' },
        }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_OWNER_MISMATCH' });
    }, 30000);

    it('rejects a foreign run before polling for a requested tool call', async () => {
      const storage = new InMemoryStore();
      const agentA = new Agent({
        id: 'agent-a',
        name: 'Agent A',
        instructions: 'You find users.',
        model: createMockModel(),
        tools: { findUserTool: createFindUserTool() },
      });
      const agentB = new Agent({
        id: 'agent-b',
        name: 'Agent B',
        instructions: 'You find users.',
        model: createMockModel({ toolCallOnFirstCall: false }),
        tools: { findUserTool: createFindUserTool() },
      });
      new Mastra({ agents: { agentA, agentB }, logger: false, storage });

      const { runId } = await suspendRun(agentA, 'thread-a', 'shared-resource');
      const workflowsStore = (await storage.getStore('workflows'))!;
      const loadWorkflowSnapshot = vi.spyOn(workflowsStore, 'loadWorkflowSnapshot');
      const options = {
        runId,
        toolCallId: 'guessed-tool-call',
        memory: { thread: 'thread-a', resource: 'shared-resource' },
      };

      await expect(agentB.resumeStream({ approved: true }, options)).rejects.toMatchObject({
        id: 'AGENT_RESUME_AGENT_MISMATCH',
      });
      expect(loadWorkflowSnapshot).not.toHaveBeenCalled();

      await expect(agentB.resumeGenerate({ approved: true }, options)).rejects.toMatchObject({
        id: 'AGENT_RESUME_AGENT_MISMATCH',
      });
      expect(loadWorkflowSnapshot).not.toHaveBeenCalled();
    }, 30000);

    it('hides snapshots without an owning agent id from every agent (default-deny)', async () => {
      const storage = new InMemoryStore();
      const agentA = new Agent({
        id: 'agent-a',
        name: 'Agent A',
        instructions: 'You find users.',
        model: createMockModel(),
        tools: { findUserTool: createFindUserTool() },
      });
      const agentB = new Agent({
        id: 'agent-b',
        name: 'Agent B',
        instructions: 'You find users.',
        model: createMockModel(),
        tools: { findUserTool: createFindUserTool() },
      });
      new Mastra({ agents: { agentA, agentB }, logger: false, storage });

      const { runId } = await suspendRun(agentA, 'thread-a', 'shared-resource');

      // Simulate a legacy snapshot persisted before __agentId was introduced by
      // stripping it from every suspended step's payload, then re-persisting.
      const workflowsStore = (await storage.getStore('workflows'))!;
      const run = await workflowsStore.getWorkflowRunById({ runId, workflowName: 'agentic-loop' });
      expect(run).not.toBeNull();
      const snapshot = run!.snapshot as WorkflowRunState;
      for (const key in snapshot.context) {
        const step = snapshot.context[key];
        if (step?.status === 'suspended' && step.suspendPayload) {
          delete (step.suspendPayload as Record<string, unknown>).__agentId;
        }
      }
      await workflowsStore.persistWorkflowSnapshot({
        workflowName: 'agentic-loop',
        runId,
        resourceId: 'shared-resource',
        snapshot,
      });

      // A snapshot with no owning agent id must not leak to any agent.
      expect((await agentA.listSuspendedRuns({ resourceId: 'shared-resource' })).total).toBe(0);
      expect((await agentB.listSuspendedRuns({ resourceId: 'shared-resource' })).total).toBe(0);

      await expect(
        agentA.approveToolCall({
          runId,
          memory: { thread: 'thread-a', resource: 'shared-resource' },
        }),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_AGENT_MISMATCH' });
    }, 30000);

    it('fails closed when suspended steps disagree on thread or resource ownership', async () => {
      const { agent, storage } = createSuspendedSetup();
      const { runId } = await suspendRun(agent, 'thread-a', 'resource-a');
      await persistConflictingSuspendedStepOwnership(storage, runId, {
        threadId: 'thread-b',
        resourceId: 'resource-b',
      });

      expect((await agent.listSuspendedRuns()).runs).toHaveLength(0);
      const options = {
        runId,
        memory: { thread: 'thread-a', resource: 'resource-a' },
      };
      await expect(agent.resumeStream({}, options)).rejects.toMatchObject({
        id: 'AGENT_RESUME_SNAPSHOT_OWNER_CONFLICT',
      });
      await expect(agent.resumeGenerate({}, options)).rejects.toMatchObject({
        id: 'AGENT_RESUME_SNAPSHOT_OWNER_CONFLICT',
      });
    }, 30000);

    it('fails closed when one of several suspended tool steps is missing ownership metadata', async () => {
      const { agent, storage } = createSuspendedSetup();
      const { runId } = await suspendRun(agent, 'thread-a', 'resource-a');
      const workflowsStore = (await storage.getStore('workflows'))!;
      const run = await workflowsStore.getWorkflowRunById({ runId, workflowName: 'agentic-loop' });
      const snapshot = run!.snapshot as WorkflowRunState;
      const [stepId, suspendedStep] = Object.entries(snapshot.context).find(
        ([, step]) => step?.status === 'suspended',
      )!;
      const unownedStepId = `${stepId}-unowned`;
      snapshot.context[unownedStepId] = structuredClone(suspendedStep) as any;
      const unownedPayload = snapshot.context[unownedStepId]!.suspendPayload as any;
      delete unownedPayload.__agentId;
      unownedPayload.requireToolApproval.toolCallId = 'unowned-call';
      snapshot.resumeLabels!['unowned-call'] = { stepId: unownedStepId } as any;
      await workflowsStore.persistWorkflowSnapshot({
        workflowName: 'agentic-loop',
        runId,
        resourceId: 'resource-a',
        snapshot,
      });

      expect((await agent.listSuspendedRuns({ resourceId: 'resource-a' })).total).toBe(0);
      await expect(
        agent.resumeStream(
          { approved: true },
          { runId, toolCallId: 'unowned-call', memory: { thread: 'thread-a', resource: 'resource-a' } },
        ),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_AGENT_MISMATCH' });
    }, 30000);

    it('rejects a persisted payload toolCallId that disagrees with its resume label', async () => {
      const { agent, storage } = createSuspendedSetup();
      const { runId } = await suspendRun(agent, 'thread-a', 'resource-a');
      const workflowsStore = (await storage.getStore('workflows'))!;
      const run = await workflowsStore.getWorkflowRunById({ runId, workflowName: 'agentic-loop' });
      const snapshot = run!.snapshot as WorkflowRunState;
      const suspendedStep = Object.values(snapshot.context).find(step => step?.status === 'suspended')!;
      (suspendedStep.suspendPayload as any).requireToolApproval.toolCallId = 'tampered-call';
      await workflowsStore.persistWorkflowSnapshot({
        workflowName: 'agentic-loop',
        runId,
        resourceId: 'resource-a',
        snapshot,
      });

      expect((await agent.listSuspendedRuns({ resourceId: 'resource-a' })).total).toBe(0);
      await expect(
        agent.resumeStream(
          { approved: true },
          { runId, toolCallId: 'tampered-call', memory: { thread: 'thread-a', resource: 'resource-a' } },
        ),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_LABEL_CONFLICT' });
    }, 30000);

    it('fails closed when the workflow row and embedded snapshot disagree on resource ownership', async () => {
      const { agent, storage } = createSuspendedSetup();
      const { runId } = await suspendRun(agent, 'thread-a', 'resource-a');
      const workflowsStore = (await storage.getStore('workflows'))!;
      const run = await workflowsStore.getWorkflowRunById({ runId, workflowName: 'agentic-loop' });
      await workflowsStore.persistWorkflowSnapshot({
        workflowName: 'agentic-loop',
        runId,
        resourceId: 'conflicting-resource',
        snapshot: run!.snapshot,
      });

      expect((await agent.listSuspendedRuns()).runs).toHaveLength(0);
      const options = {
        runId,
        memory: { thread: 'thread-a', resource: 'resource-a' },
      };
      await expect(agent.resumeStream({}, options)).rejects.toMatchObject({
        id: 'AGENT_RESUME_SNAPSHOT_OWNER_CONFLICT',
      });
      await expect(agent.resumeGenerate({}, options)).rejects.toMatchObject({
        id: 'AGENT_RESUME_SNAPSHOT_OWNER_CONFLICT',
      });
    }, 30000);

    it('rejects invalid pagination inputs', async () => {
      const { agent } = createSuspendedSetup();

      await expect(agent.listSuspendedRuns({ perPage: 0 })).rejects.toMatchObject({
        id: 'AGENT_LIST_SUSPENDED_RUNS_INVALID_PER_PAGE',
      });
      await expect(agent.listSuspendedRuns({ perPage: 1.5 })).rejects.toMatchObject({
        id: 'AGENT_LIST_SUSPENDED_RUNS_INVALID_PER_PAGE',
      });
      await expect(agent.listSuspendedRuns({ page: -1 })).rejects.toMatchObject({
        id: 'AGENT_LIST_SUSPENDED_RUNS_INVALID_PAGE',
      });
      await expect(agent.listSuspendedRuns({ page: 0.5 })).rejects.toMatchObject({
        id: 'AGENT_LIST_SUSPENDED_RUNS_INVALID_PAGE',
      });
    }, 30000);

    it('filters by fromDate and toDate', async () => {
      const { agent } = createSuspendedSetup();
      await suspendRun(agent, 'thread-1', 'resource-1');

      const past = new Date(Date.now() - 60_000);
      const future = new Date(Date.now() + 60_000);

      expect((await agent.listSuspendedRuns({ fromDate: past })).runs).toHaveLength(1);
      expect((await agent.listSuspendedRuns({ fromDate: future })).runs).toHaveLength(0);
      expect((await agent.listSuspendedRuns({ toDate: future })).runs).toHaveLength(1);
      expect((await agent.listSuspendedRuns({ toDate: past })).runs).toHaveLength(0);
    }, 30000);

    it('discovers suspend()-style suspensions with their suspend payload', async () => {
      const getUserTool = createTool({
        id: 'Get user tool',
        description: 'Returns a user, suspends to ask for the name',
        inputSchema: z.object({ name: z.string() }),
        suspendSchema: z.object({ message: z.string() }),
        resumeSchema: z.object({ name: z.string() }),
        execute: async (_input, context) => {
          if (!context?.agent?.resumeData) {
            return await context?.agent?.suspend({ message: 'Please provide the name of the user' });
          }
          return { name: context.agent.resumeData.name, email: 'dero@mail.com' };
        },
      });

      const agent = new Agent({
        id: 'suspending-agent',
        name: 'Suspending Agent',
        instructions: 'You find users.',
        model: createMockModel({ toolName: 'getUserTool' }),
        tools: { getUserTool },
      });
      new Mastra({ agents: { agent }, logger: false, storage: new InMemoryStore() });

      const stream = await agent.stream('Find the user', {
        memory: { thread: 'thread-1', resource: 'resource-1' },
      });
      for await (const _chunk of stream.fullStream) {
        // consume until the run suspends
      }

      const { runs } = await agent.listSuspendedRuns({ threadId: 'thread-1' });
      expect(runs).toHaveLength(1);
      expect(runs[0]!.runId).toBe(stream.runId);
      expect(runs[0]!.toolCalls).toEqual([
        expect.objectContaining({
          requiresApproval: false,
          suspendPayload: expect.objectContaining({ message: 'Please provide the name of the user' }),
        }),
      ]);
    }, 30000);

    it('reports the toolCallId for suspend()-parked tool calls', async () => {
      const askUserTool = createTool({
        id: 'Ask user tool',
        description: 'Asks the user for the name',
        inputSchema: z.object({ name: z.string() }),
        suspendSchema: z.object({ question: z.string() }),
        resumeSchema: z.object({ name: z.string() }),
        execute: async (_input, context) => {
          if (!context?.agent?.resumeData) {
            return await context?.agent?.suspend({ question: 'Which user?' });
          }
          return { name: context.agent.resumeData.name, email: 'dero@mail.com' };
        },
      });

      const agent = new Agent({
        id: 'suspending-agent',
        name: 'Suspending Agent',
        instructions: 'You find users.',
        model: createMockModel({ toolName: 'askUserTool' }),
        tools: { askUserTool },
      });
      new Mastra({ agents: { agent }, logger: false, storage: new InMemoryStore() });

      const stream = await agent.stream('Find the user', {
        memory: { thread: 'thread-1', resource: 'resource-1' },
      });
      let suspendedToolCallId = '';
      for await (const chunk of stream.fullStream) {
        if (chunk.type === 'tool-call-suspended') {
          suspendedToolCallId = chunk.payload.toolCallId;
        }
      }
      expect(suspendedToolCallId).toBeTruthy();

      // The id the stream chunk carries must survive into discovery, otherwise
      // sendToolApproval({ toolCallId }) can never match the run it names.
      const { runs } = await agent.listSuspendedRuns({ threadId: 'thread-1' });
      expect(runs).toHaveLength(1);
      expect(runs[0]!.toolCalls).toEqual([
        expect.objectContaining({
          toolCallId: suspendedToolCallId,
          toolName: 'askUserTool',
          requiresApproval: false,
        }),
      ]);
    }, 30000);

    it('recovers the toolCallId from resume labels for suspend()-parked snapshots persisted without one', async () => {
      const askUserTool = createTool({
        id: 'Ask user tool',
        description: 'Asks the user for the name',
        inputSchema: z.object({ name: z.string() }),
        suspendSchema: z.object({ question: z.string() }),
        resumeSchema: z.object({ name: z.string() }),
        execute: async (_input, context) => {
          if (!context?.agent?.resumeData) {
            return await context?.agent?.suspend({ question: 'Which user?' });
          }
          return { name: context.agent.resumeData.name, email: 'dero@mail.com' };
        },
      });

      const storage = new InMemoryStore();
      const agent = new Agent({
        id: 'suspending-agent',
        name: 'Suspending Agent',
        instructions: 'You find users.',
        model: createMockModel({ toolName: 'askUserTool' }),
        tools: { askUserTool },
      });
      new Mastra({ agents: { agent }, logger: false, storage });

      const stream = await agent.stream('Find the user', {
        memory: { thread: 'thread-1', resource: 'resource-1' },
      });
      let suspendedToolCallId = '';
      for await (const chunk of stream.fullStream) {
        if (chunk.type === 'tool-call-suspended') {
          suspendedToolCallId = chunk.payload.toolCallId;
        }
      }
      expect(suspendedToolCallId).toBeTruthy();

      // Simulate a snapshot persisted before the suspend payload carried
      // toolCallId: back then the id only survived as the workflow resume
      // label (resumeLabels[toolCallId] = { stepId }).
      const workflowsStore = (await storage.getStore('workflows'))!;
      const run = await workflowsStore.getWorkflowRunById({ runId: stream.runId, workflowName: 'agentic-loop' });
      expect(run).not.toBeNull();
      const snapshot = run!.snapshot as WorkflowRunState;
      for (const key in snapshot.context) {
        const step = snapshot.context[key];
        if (step?.status === 'suspended' && step.suspendPayload) {
          delete (step.suspendPayload as Record<string, unknown>).toolCallId;
        }
      }
      await workflowsStore.persistWorkflowSnapshot({
        workflowName: 'agentic-loop',
        runId: stream.runId,
        resourceId: 'resource-1',
        snapshot,
      });

      const { runs } = await agent.listSuspendedRuns({ threadId: 'thread-1' });
      expect(runs).toHaveLength(1);
      expect(runs[0]!.toolCalls[0]!.toolCallId).toBe(suspendedToolCallId);
    }, 30000);

    it('returns an empty list once the run is resumed and completes', async () => {
      const { agent } = createSuspendedSetup();
      const { runId, toolCallId } = await suspendRun(agent, 'thread-1', 'resource-1');

      const resumeStream = await agent.approveToolCall({ runId, toolCallId });
      for await (const _chunk of resumeStream.fullStream) {
        // consume
      }

      expect((await agent.listSuspendedRuns()).runs).toHaveLength(0);
    }, 30000);

    it('drains parallel approval-requiring tool calls one suspension at a time', async () => {
      // The model requests two tool calls in the same turn. Because both
      // require approval, the loop runs them sequentially, so each call
      // suspends on its own — discovery always reports exactly the tool call
      // that is currently blocking (and therefore resumable), never a stale or
      // half-executed sibling.
      const agent = new Agent({
        id: 'user-agent',
        name: 'User Agent',
        instructions: 'You call tools.',
        model: createParallelToolCallsModel(),
        tools: { toolA: createApprovalTool('toolA'), toolB: createApprovalTool('toolB') },
      });
      new Mastra({ agents: { agent }, logger: false, storage: new InMemoryStore() });

      const stream = await agent.stream('do both', {
        requireToolApproval: true,
        memory: { thread: 'thread-par', resource: 'resource-par' },
      });
      for await (const _chunk of stream.fullStream) {
        // consume until the first suspension
      }

      // First suspension: only the first tool call is parked and discoverable.
      const first = await agent.listSuspendedRuns({ threadId: 'thread-par' });
      expect(first.runs).toHaveLength(1);
      expect(first.runs[0]!.runId).toBe(stream.runId);
      expect(first.runs[0]!.toolCalls).toEqual([
        { toolCallId: 'call-A', toolName: 'toolA', args: { name: 'A' }, requiresApproval: true },
      ]);

      // Approve the first call; the loop resumes and re-suspends on the second.
      const afterFirst = await agent.approveToolCall({ runId: stream.runId, toolCallId: 'call-A' });
      for await (const _chunk of afterFirst.fullStream) {
        // consume until the next suspension
      }

      const second = await agent.listSuspendedRuns({ threadId: 'thread-par' });
      expect(second.runs).toHaveLength(1);
      expect(second.runs[0]!.runId).toBe(stream.runId);
      expect(second.runs[0]!.toolCalls).toEqual([
        { toolCallId: 'call-B', toolName: 'toolB', args: { name: 'B' }, requiresApproval: true },
      ]);

      // Approve the second call; the run completes and is no longer discoverable.
      const afterSecond = await agent.approveToolCall({ runId: stream.runId, toolCallId: 'call-B' });
      for await (const _chunk of afterSecond.fullStream) {
        // consume to completion
      }

      expect((await agent.listSuspendedRuns({ threadId: 'thread-par' })).runs).toHaveLength(0);
    }, 30000);

    it('scopes nested supervisor/subagent suspensions by threadId to the resumable outer run', async () => {
      const subAgent = new Agent({
        id: 'billing-agent',
        name: 'Billing Agent',
        instructions: 'You handle billing.',
        model: createMockModel(),
        tools: { findUserTool: createFindUserTool() },
      });
      const supervisorModel = new MockLanguageModelV2({
        doStream: async () => ({
          rawCall: { rawPrompt: null, rawSettings: {} },
          warnings: [],
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'sup-0', modelId: 'mock-model-id', timestamp: new Date(0) },
            {
              type: 'tool-call',
              toolCallId: 'sup-call-1',
              toolName: 'agent-billing-agent',
              input: '{"message":"Find Dero Israel"}',
              providerExecuted: false,
            },
            { type: 'finish', finishReason: 'tool-calls', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
          ]),
        }),
      });
      const supervisor = new Agent({
        id: 'support-agent',
        name: 'Support Agent',
        instructions: 'You delegate to billing.',
        model: supervisorModel,
        agents: { 'billing-agent': subAgent },
      });
      new Mastra({ agents: { supervisor, subAgent }, logger: false, storage: new InMemoryStore() });

      const stream = await supervisor.stream('Find the user Dero Israel via billing', {
        memory: { thread: 'thread-1', resource: 'resource-1' },
      });
      for await (const _chunk of stream.fullStream) {
        // consume until suspension
      }

      // Both the supervisor's outer run and the subagent's inner run persist
      // suspended agentic-loop rows, but snapshots carry the owning agent's id:
      // the supervisor only sees its own resumable outer run...
      const allRuns = await supervisor.listSuspendedRuns();
      expect(allRuns.runs.map(run => run.runId)).toEqual([stream.runId]);

      // ...while the subagent sees its inner run.
      const subAgentRuns = await subAgent.listSuspendedRuns();
      expect(subAgentRuns.runs).toHaveLength(1);
      expect(subAgentRuns.runs[0]!.runId).not.toBe(stream.runId);

      const scoped = await supervisor.listSuspendedRuns({ threadId: 'thread-1', resourceId: 'resource-1' });
      expect(scoped.runs.map(run => run.runId)).toEqual([stream.runId]);
      // The outer resumable run retains its own toolCallId, but discloses the
      // actual inner approval target and arguments to the user.
      expect(scoped.runs[0]!.toolCalls).toEqual([
        {
          toolCallId: 'sup-call-1',
          toolName: 'findUserTool',
          args: { name: 'Dero Israel' },
          requiresApproval: true,
        },
      ]);
    }, 30000);

    it('scopes deep (3-level) supervisor → mid → leaf suspensions to each agent owner', async () => {
      // leaf has the real requireApproval tool; mid delegates to leaf;
      // supervisor delegates to mid. A suspension at the leaf bubbles up,
      // re-suspending mid's and the supervisor's delegating tool calls in turn,
      // producing three chained suspended agentic-loop rows.
      const leaf = new Agent({
        id: 'leaf-agent',
        name: 'Leaf Agent',
        instructions: 'You find users.',
        model: createMockModel(),
        tools: { findUserTool: createFindUserTool() },
      });
      const mid = new Agent({
        id: 'mid-agent',
        name: 'Mid Agent',
        instructions: 'You delegate to leaf.',
        model: createDelegationModel({ toolName: 'agent-leaf-agent', toolCallId: 'mid-call-1' }),
        agents: { 'leaf-agent': leaf },
      });
      const supervisor = new Agent({
        id: 'supervisor-agent',
        name: 'Supervisor Agent',
        instructions: 'You delegate to mid.',
        model: createDelegationModel({ toolName: 'agent-mid-agent', toolCallId: 'sup-call-1' }),
        agents: { 'mid-agent': mid },
      });
      new Mastra({ agents: { supervisor, mid, leaf }, logger: false, storage: new InMemoryStore() });

      const stream = await supervisor.stream('Find the user Dero Israel', {
        memory: { thread: 'thread-1', resource: 'resource-1' },
      });
      for await (const _chunk of stream.fullStream) {
        // consume until suspension
      }

      // Each agent in the chain sees only its own suspended run. Every layer
      // discloses the leaf approval target while retaining its layer's resumable
      // toolCallId internally.
      const supervisorRuns = await supervisor.listSuspendedRuns();
      expect(supervisorRuns.runs.map(run => run.runId)).toEqual([stream.runId]);
      expect(supervisorRuns.runs[0]!.toolCalls).toEqual([
        {
          toolCallId: 'sup-call-1',
          toolName: 'findUserTool',
          args: { name: 'Dero Israel' },
          requiresApproval: true,
        },
      ]);

      const midRuns = await mid.listSuspendedRuns();
      expect(midRuns.runs).toHaveLength(1);
      expect(midRuns.runs[0]!.runId).not.toBe(stream.runId);
      expect(midRuns.runs[0]!.toolCalls[0]).toMatchObject({
        toolName: 'findUserTool',
        args: { name: 'Dero Israel' },
      });

      const leafRuns = await leaf.listSuspendedRuns();
      expect(leafRuns.runs).toHaveLength(1);
      expect(leafRuns.runs[0]!.toolCalls).toEqual([
        {
          toolCallId: expect.any(String),
          toolName: 'findUserTool',
          args: { name: 'Dero Israel' },
          requiresApproval: true,
        },
      ]);

      // All three runs are distinct rows.
      const allRunIds = [supervisorRuns.runs[0]!.runId, midRuns.runs[0]!.runId, leafRuns.runs[0]!.runId];
      expect(new Set(allRunIds).size).toBe(3);
    }, 30000);

    it('returns an empty list for a standalone agent (ephemeral in-memory storage)', async () => {
      const agent = new Agent({
        id: 'no-storage-agent',
        name: 'No Storage Agent',
        instructions: 'You find users.',
        model: createMockModel(),
        tools: { findUserTool: createFindUserTool() },
      });

      expect((await agent.listSuspendedRuns()).runs).toEqual([]);
    }, 30000);

    it('validates a required request context before scanning storage', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({
        storage,
        requestContextSchema: z.object({ principal: z.string() }),
      });
      const workflows = (await storage.getStore('workflows'))!;
      const listWorkflowRuns = vi.spyOn(workflows, 'listWorkflowRuns');

      await expect(agent.listSuspendedRuns()).rejects.toMatchObject({
        id: 'AGENT_REQUEST_CONTEXT_VALIDATION_FAILED',
      });
      expect(listWorkflowRuns).not.toHaveBeenCalled();
    });

    it.each(['', '   '])('rejects an empty FGA resource scope before scanning storage (%j)', async resourceId => {
      const storage = new InMemoryStore();
      const fgaProvider = createFGAProvider();
      const { agent } = createSuspendedSetup({ storage, fgaProvider });
      const workflows = (await storage.getStore('workflows'))!;
      const listWorkflowRuns = vi.spyOn(workflows, 'listWorkflowRuns');
      const requestContext = new RequestContext([
        ['user', { id: 'user-1' }],
        [MASTRA_RESOURCE_ID_KEY, resourceId],
      ]);

      await expect(agent.listSuspendedRuns({ requestContext })).rejects.toMatchObject({
        id: 'AGENT_LIST_SUSPENDED_RUNS_OWNER_UNVERIFIED',
      });
      expect(fgaProvider.require).not.toHaveBeenCalled();
      expect(listWorkflowRuns).not.toHaveBeenCalled();
    });
  });

  describe('agent resume fail-closed boundaries', () => {
    it.each(['pending', 'paused'] as const)(
      'rejects a foreign-resource %s row before polling for stream and generate',
      async status => {
        const storage = new InMemoryStore();
        const suspended = await suspendRun(
          createSuspendedSetup({ storage }).agent,
          'thread-owner-b',
          'resource-owner-b',
        );
        const fgaProvider = createFGAProvider();
        const restarted = createSuspendedSetup({ storage, toolCallOnFirstCall: false, fgaProvider });
        const workflows = (await storage.getStore('workflows'))!;
        const persisted = await workflows.getWorkflowRunById({
          workflowName: 'agentic-loop',
          runId: suspended.runId,
        });
        const getWorkflowRunById = vi.spyOn(workflows, 'getWorkflowRunById');
        const loadWorkflowSnapshot = vi.spyOn(workflows, 'loadWorkflowSnapshot');
        const requestContext = new RequestContext([
          ['user', { id: 'user-a' }],
          [MASTRA_RESOURCE_ID_KEY, 'resource-owner-a'],
          [MASTRA_THREAD_ID_KEY, 'thread-owner-a'],
        ]);
        const options = {
          runId: suspended.runId,
          toolCallId: suspended.toolCallId,
          requestContext,
          memory: { thread: 'thread-owner-a', resource: 'resource-owner-a' },
        };

        const resumeCalls = [
          () => restarted.agent.resumeStream({ approved: true }, options),
          () => restarted.agent.resumeGenerate({ approved: true }, options),
        ];
        for (const resume of resumeCalls) {
          getWorkflowRunById.mockResolvedValueOnce({
            ...persisted!,
            snapshot: { ...(persisted!.snapshot as WorkflowRunState), status, context: {} },
          });

          await expect(resume()).rejects.toMatchObject({
            id: 'AGENT_RESUME_OWNER_MISMATCH',
          });
        }

        expect(loadWorkflowSnapshot).not.toHaveBeenCalled();
        expect(mockFindUser).not.toHaveBeenCalled();
      },
    );

    it.each(['pending', 'paused'] as const)('waits for an in-flight %s snapshot to become suspended', async status => {
      const storage = new InMemoryStore();
      const suspended = await suspendRun(
        createSuspendedSetup({ storage }).agent,
        'thread-in-flight',
        'resource-in-flight',
      );
      const restarted = createSuspendedSetup({ storage, toolCallOnFirstCall: false });
      const workflows = (await storage.getStore('workflows'))!;
      const persisted = await workflows.getWorkflowRunById({ workflowName: 'agentic-loop', runId: suspended.runId });
      vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
        ...persisted!,
        snapshot: { ...(persisted!.snapshot as WorkflowRunState), status, context: {} },
      });

      const output = await restarted.agent.resumeStream(
        { approved: true },
        {
          runId: suspended.runId,
          toolCallId: suspended.toolCallId,
          memory: { thread: 'thread-in-flight', resource: 'resource-in-flight' },
        },
      );
      await output.consumeStream();
      await vi.waitFor(() => expect(mockFindUser).toHaveBeenCalledOnce());
    });

    it('stops polling when an in-flight row reaches a terminal status', async () => {
      const storage = new InMemoryStore();
      const suspended = await suspendRun(
        createSuspendedSetup({ storage }).agent,
        'thread-terminal-poll',
        'resource-terminal-poll',
      );
      const restarted = createSuspendedSetup({ storage, toolCallOnFirstCall: false });
      const workflows = (await storage.getStore('workflows'))!;
      const persisted = await workflows.getWorkflowRunById({
        workflowName: 'agentic-loop',
        runId: suspended.runId,
      });
      const pending = {
        ...persisted!,
        snapshot: { ...(persisted!.snapshot as WorkflowRunState), status: 'pending', context: {} },
      };
      const terminal = { ...(persisted!.snapshot as WorkflowRunState), status: 'success' } as WorkflowRunState;
      const getWorkflowRunById = vi.spyOn(workflows, 'getWorkflowRunById');
      const loadWorkflowSnapshot = vi.spyOn(workflows, 'loadWorkflowSnapshot').mockResolvedValue(terminal);
      const options = {
        runId: suspended.runId,
        toolCallId: suspended.toolCallId,
        memory: { thread: 'thread-terminal-poll', resource: 'resource-terminal-poll' },
      };

      const resumeCalls = [
        () => restarted.agent.resumeStream({ approved: true }, options),
        () => restarted.agent.resumeGenerate({ approved: true }, options),
      ];
      for (const resume of resumeCalls) {
        getWorkflowRunById.mockResolvedValueOnce(pending);
        await expect(resume()).rejects.toMatchObject({
          id: 'AGENT_RESUME_RUN_NOT_SUSPENDED',
        });
      }

      expect(loadWorkflowSnapshot).toHaveBeenCalledTimes(2);
      expect(mockFindUser).not.toHaveBeenCalled();
    });

    it('rejects a running snapshot instead of applying approval to a later suspension', async () => {
      const storage = new InMemoryStore();
      const suspended = await suspendRun(createSuspendedSetup({ storage }).agent, 'thread-running', 'resource-running');
      const restarted = createSuspendedSetup({ storage, toolCallOnFirstCall: false });
      const workflows = (await storage.getStore('workflows'))!;
      const persisted = await workflows.getWorkflowRunById({ workflowName: 'agentic-loop', runId: suspended.runId });
      vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
        ...persisted!,
        snapshot: { ...(persisted!.snapshot as WorkflowRunState), status: 'running' },
      });

      await expect(
        restarted.agent.resumeStream(
          { approved: true },
          {
            runId: suspended.runId,
            toolCallId: suspended.toolCallId,
            memory: { thread: 'thread-running', resource: 'resource-running' },
          },
        ),
      ).rejects.toMatchObject({ id: 'AGENT_RESUME_RUN_NOT_SUSPENDED' });
      expect(mockFindUser).not.toHaveBeenCalled();
    });

    it('rejects terminal snapshots even when suspended-looking context remains', async () => {
      const { agent, storage } = createSuspendedSetup();
      const { runId } = await suspendRun(agent, 'thread-terminal', 'resource-terminal');
      const workflows = (await storage.getStore('workflows'))!;
      const run = await workflows.getWorkflowRunById({ workflowName: 'agentic-loop', runId });
      const snapshot = run!.snapshot as WorkflowRunState;
      snapshot.status = 'success';
      await workflows.persistWorkflowSnapshot({
        workflowName: 'agentic-loop',
        runId,
        resourceId: 'resource-terminal',
        snapshot,
      });
      const options = {
        runId,
        memory: { thread: 'thread-terminal', resource: 'resource-terminal' },
      };

      await expect(agent.resumeStream({ approved: true }, options)).rejects.toMatchObject({
        id: 'AGENT_RESUME_RUN_NOT_SUSPENDED',
      });
      await expect(agent.resumeGenerate({ approved: true }, options)).rejects.toMatchObject({
        id: 'AGENT_RESUME_RUN_NOT_SUSPENDED',
      });
      expect(mockFindUser).not.toHaveBeenCalled();
    });

    it('snapshots explicit resume identity before awaiting workflow storage', async () => {
      const storage = new InMemoryStore();
      const suspended = await suspendRun(createSuspendedSetup({ storage }).agent, 'thread-owner-b', 'resource-owner-b');
      const fgaProvider = createFGAProvider();
      const restarted = createSuspendedSetup({ storage, toolCallOnFirstCall: false, fgaProvider });
      const workflows = (await storage.getStore('workflows'))!;
      const getWorkflowRunById = workflows.getWorkflowRunById.bind(workflows);
      let releaseStorage!: () => void;
      const storageGate = new Promise<void>(resolve => {
        releaseStorage = resolve;
      });
      vi.spyOn(workflows, 'getWorkflowRunById').mockImplementationOnce(async args => {
        await storageGate;
        return getWorkflowRunById(args);
      });
      const requestContext = new RequestContext([
        ['user', { id: 'user-a' }],
        [MASTRA_RESOURCE_ID_KEY, 'resource-owner-a'],
        [MASTRA_THREAD_ID_KEY, 'thread-owner-a'],
      ]);
      const memory = { thread: 'thread-owner-a', resource: 'resource-owner-a' };
      const options = {
        runId: suspended.runId,
        toolCallId: suspended.toolCallId,
        get requestContext() {
          return requestContext;
        },
        get memory() {
          return memory;
        },
      };

      const resuming = restarted.agent.resumeStream({ approved: true }, options);
      const rejection = expect(resuming).rejects.toMatchObject({ id: 'AGENT_RESUME_OWNER_MISMATCH' });
      await vi.waitFor(() => expect(fgaProvider.require).toHaveBeenCalledTimes(1));
      requestContext.set('user', { id: 'user-b' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-owner-b');
      requestContext.set(MASTRA_THREAD_ID_KEY, 'thread-owner-b');
      memory.resource = 'resource-owner-b';
      memory.thread = 'thread-owner-b';
      releaseStorage();

      await rejection;
      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
      expect(mockFindUser).not.toHaveBeenCalled();
    });

    it('snapshots a class-instance resume options bag before awaiting workflow storage', async () => {
      const storage = new InMemoryStore();
      const suspended = await suspendRun(createSuspendedSetup({ storage }).agent, 'thread-owner-b', 'resource-owner-b');
      const fgaProvider = createFGAProvider();
      const restarted = createSuspendedSetup({ storage, toolCallOnFirstCall: false, fgaProvider });
      const workflows = (await storage.getStore('workflows'))!;
      const getWorkflowRunById = workflows.getWorkflowRunById.bind(workflows);
      let releaseStorage!: () => void;
      const storageGate = new Promise<void>(resolve => {
        releaseStorage = resolve;
      });
      vi.spyOn(workflows, 'getWorkflowRunById').mockImplementationOnce(async args => {
        await storageGate;
        return getWorkflowRunById(args);
      });
      const requestContext = new RequestContext([
        ['user', { id: 'user-a' }],
        [MASTRA_RESOURCE_ID_KEY, 'resource-owner-a'],
        [MASTRA_THREAD_ID_KEY, 'thread-owner-a'],
      ]);
      const memory = { thread: 'thread-owner-a', resource: 'resource-owner-a' };
      class ResumeOptions {
        constructor(
          readonly runId: string,
          readonly toolCallId: string,
        ) {}

        get requestContext() {
          return requestContext;
        }

        get memory() {
          return memory;
        }
      }
      const options = new ResumeOptions(suspended.runId, suspended.toolCallId);

      const resuming = restarted.agent.resumeStream({ approved: true }, options);
      const rejection = expect(resuming).rejects.toMatchObject({ id: 'AGENT_RESUME_OWNER_MISMATCH' });
      await vi.waitFor(() => expect(fgaProvider.require).toHaveBeenCalledTimes(1));
      requestContext.set('user', { id: 'user-b' });
      requestContext.set(MASTRA_RESOURCE_ID_KEY, 'resource-owner-b');
      requestContext.set(MASTRA_THREAD_ID_KEY, 'thread-owner-b');
      memory.resource = 'resource-owner-b';
      memory.thread = 'thread-owner-b';
      releaseStorage();

      await rejection;
      expect(fgaProvider.require).toHaveBeenCalledTimes(1);
      expect(mockFindUser).not.toHaveBeenCalled();
    });

    it('reauthorizes the exact resume owner immediately before stream execution', async () => {
      const storage = new InMemoryStore();
      const suspended = await suspendRun(createSuspendedSetup({ storage }).agent, 'thread-revoked', 'resource-revoked');
      const fgaProvider = createFGAProvider();
      const revoked = new Error('resume authorization revoked');
      vi.mocked(fgaProvider.require).mockResolvedValueOnce(undefined).mockRejectedValueOnce(revoked);
      const restarted = createSuspendedSetup({ storage, toolCallOnFirstCall: false, fgaProvider });
      const requestContext = new RequestContext([
        ['user', { id: 'user-1' }],
        [MASTRA_RESOURCE_ID_KEY, 'resource-revoked'],
        [MASTRA_THREAD_ID_KEY, 'thread-revoked'],
      ]);

      await expect(
        restarted.agent.resumeStream(
          { approved: true },
          {
            runId: suspended.runId,
            toolCallId: suspended.toolCallId,
            requestContext,
            memory: { thread: 'thread-revoked', resource: 'resource-revoked' },
          },
        ),
      ).rejects.toBe(revoked);
      expect(fgaProvider.require).toHaveBeenCalledTimes(2);
      expect(mockFindUser).not.toHaveBeenCalled();
    });

    it('reauthorizes after waiting for another agent to release the resume thread', async () => {
      const storage = new InMemoryStore();
      const suspended = await suspendRun(createSuspendedSetup({ storage }).agent, 'thread-wait', 'resource-wait');
      const fgaProvider = createFGAProvider();
      const revoked = new Error('resume authorization revoked while waiting');
      vi.mocked(fgaProvider.require).mockResolvedValueOnce(undefined).mockRejectedValueOnce(revoked);
      const restarted = createSuspendedSetup({ storage, toolCallOnFirstCall: false, fgaProvider });
      const blocker = new Agent({
        id: 'resume-thread-blocker',
        name: 'Resume thread blocker',
        instructions: 'Hold the thread while the suspended run waits.',
        model: createMockModel({ toolCallOnFirstCall: false }),
      });
      let releaseBlocker!: () => void;
      const blockerFinished = new Promise<void>(resolve => {
        releaseBlocker = resolve;
      });
      const blockerRunId = `resume-thread-blocker-run-${evented ? 'evented' : 'default'}`;
      const blockerCompletion = agentThreadStreamRuntime.registerRun(
        blocker as any,
        {
          runId: blockerRunId,
          status: 'running',
          fullStream: (async function* () {})(),
          _waitUntilFinished: () => blockerFinished,
        } as any,
        {
          runId: blockerRunId,
          memory: { thread: 'thread-wait', resource: 'resource-wait' },
        } as any,
        restarted.agent.getPubSub(),
      );
      const requestContext = new RequestContext([
        ['user', { id: 'user-1' }],
        [MASTRA_RESOURCE_ID_KEY, 'resource-wait'],
        [MASTRA_THREAD_ID_KEY, 'thread-wait'],
      ]);

      const resuming = restarted.agent.resumeStream(
        { approved: true },
        {
          runId: suspended.runId,
          toolCallId: suspended.toolCallId,
          requestContext,
          memory: { thread: 'thread-wait', resource: 'resource-wait' },
        },
      );
      const rejectedWith = resuming.then(
        () => new Error('Expected the parked resume to be rejected'),
        error => error,
      );
      let blockerReleased = false;
      try {
        await vi.waitFor(() => expect(fgaProvider.require).toHaveBeenCalledTimes(1));
        await new Promise(resolve => setTimeout(resolve, 0));
        expect(fgaProvider.require).toHaveBeenCalledTimes(1);
        expect(mockFindUser).not.toHaveBeenCalled();

        releaseBlocker();
        blockerReleased = true;
        await blockerCompletion;
        expect(await rejectedWith).toBe(revoked);
        expect(fgaProvider.require).toHaveBeenCalledTimes(2);
        expect(mockFindUser).not.toHaveBeenCalled();
      } finally {
        if (!blockerReleased) releaseBlocker();
        await blockerCompletion;
      }
    });

    it('reauthorizes the exact resume owner immediately before generate execution', async () => {
      const storage = new InMemoryStore();
      const suspended = await suspendRun(
        createSuspendedSetup({ storage }).agent,
        'thread-generate',
        'resource-generate',
      );
      const fgaProvider = createFGAProvider();
      const revoked = new Error('resume authorization revoked');
      vi.mocked(fgaProvider.require).mockResolvedValueOnce(undefined).mockRejectedValueOnce(revoked);
      const restarted = createSuspendedSetup({ storage, toolCallOnFirstCall: false, fgaProvider });
      const requestContext = new RequestContext([
        ['user', { id: 'user-1' }],
        [MASTRA_RESOURCE_ID_KEY, 'resource-generate'],
        [MASTRA_THREAD_ID_KEY, 'thread-generate'],
      ]);

      await expect(
        restarted.agent.resumeGenerate(
          { approved: true },
          {
            runId: suspended.runId,
            toolCallId: suspended.toolCallId,
            requestContext,
            memory: { thread: 'thread-generate', resource: 'resource-generate' },
          },
        ),
      ).rejects.toBe(revoked);
      expect(fgaProvider.require).toHaveBeenCalledTimes(2);
      expect(mockFindUser).not.toHaveBeenCalled();
    });
  });

  describe('agent.sendStreamResume() storage fallback', () => {
    it('resumes a second approval on an instance holding the first approval (#28976)', async () => {
      const storage = new InMemoryStore();
      const pubsubA = new EventEmitterPubSub();
      const pubsubB = new EventEmitterPubSub();
      const createAgent = () =>
        new Agent({
          id: 'user-agent',
          name: 'User Agent',
          instructions: 'Call both tools.',
          model: createParallelToolCallsModel(),
          tools: { toolA: createApprovalTool('toolA'), toolB: createApprovalTool('toolB') },
        });
      const agentA = createAgent();
      const agentB = createAgent();
      new Mastra({ agents: { agent: agentA }, logger: false, storage, pubsub: pubsubA });
      new Mastra({ agents: { agent: agentB }, logger: false, storage, pubsub: pubsubB });

      try {
        const memory = { thread: 'thread-cross-instance', resource: 'resource-cross-instance' };
        const stream = await agentA.stream('do both', { memory });
        for await (const _chunk of stream.fullStream) {
          // Park the first approval on A.
        }
        expect((await agentB.listSuspendedRuns({ threadId: memory.thread })).runs[0]?.toolCalls[0]?.toolCallId).toBe(
          'call-A',
        );

        expect(
          await agentB.sendStreamResume({
            threadId: memory.thread,
            resourceId: memory.resource,
            runId: stream.runId,
            toolCallId: 'call-A',
            resumeData: { approved: true },
          }),
        ).toMatchObject({ accepted: true });
        await vi.waitFor(async () => {
          expect((await agentA.listSuspendedRuns({ threadId: memory.thread })).runs[0]?.toolCalls[0]?.toolCallId).toBe(
            'call-B',
          );
        });

        expect(
          await agentA.sendStreamResume({
            threadId: memory.thread,
            resourceId: memory.resource,
            runId: stream.runId,
            toolCallId: 'call-B',
            resumeData: { approved: true },
          }),
        ).toMatchObject({ accepted: true });
        await vi.waitFor(async () => {
          expect((await agentA.listSuspendedRuns({ threadId: memory.thread })).runs).toHaveLength(0);
        });
      } finally {
        await pubsubA.close();
        await pubsubB.close();
      }
    }, 30000);

    it('resumes a tool-suspended run after a simulated restart', async () => {
      const storage = new InMemoryStore();
      const resumedTool = vi.fn();
      const { agent } = createToolSuspensionSetup({ storage, toolCallOnFirstCall: true, onResume: resumedTool });
      const stream = await agent.stream('Find the user', {
        memory: { thread: 'thread-1', resource: 'resource-1' },
      });
      let toolCallId = '';
      for await (const chunk of stream.fullStream) {
        if (chunk.type === 'tool-call-suspended') {
          toolCallId = chunk.payload.toolCallId;
        }
      }
      expect(toolCallId).toBeTruthy();

      const { agent: restartedAgent, mastra } = createToolSuspensionSetup({
        storage,
        toolCallOnFirstCall: false,
        onResume: resumedTool,
      });
      expect(restartedAgent.getActiveThreadRunId({ threadId: 'thread-1', resourceId: 'resource-1' })).toBeUndefined();
      expect((await restartedAgent.listSuspendedRuns({ threadId: 'thread-1', resourceId: 'resource-1' })).runs).toEqual(
        [expect.objectContaining({ runId: stream.runId })],
      );

      const result = await restartedAgent.sendStreamResume({
        threadId: 'thread-1',
        resourceId: 'resource-1',
        runId: stream.runId,
        toolCallId,
        resumeData: { name: 'Dero Israel' },
      });
      expect(result).toEqual({ accepted: true, runId: stream.runId, toolCallId });

      const workflowsStore = (await mastra.getStorage()!.getStore('workflows'))!;
      await vi.waitFor(
        async () => {
          expect(resumedTool).toHaveBeenCalledWith({ name: 'Dero Israel' });
          expect((await workflowsStore.listWorkflowRuns({})).runs).toHaveLength(0);
        },
        { timeout: 10000 },
      );
    }, 30000);

    it('passes authenticated request context through cold FGA discovery and resume', async () => {
      const storage = new InMemoryStore();
      const suspended = await suspendRun(createSuspendedSetup({ storage }).agent, 'thread-1', 'resource-1');
      const fgaProvider = createFGAProvider();
      const restarted = createSuspendedSetup({ storage, toolCallOnFirstCall: false, fgaProvider });
      const requestContext = new RequestContext([
        ['user', { id: 'user-1' }],
        [MASTRA_RESOURCE_ID_KEY, 'resource-1'],
        [MASTRA_THREAD_ID_KEY, 'thread-1'],
      ]);

      await expect(
        restarted.agent.sendStreamResume({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          runId: suspended.runId,
          toolCallId: suspended.toolCallId,
          resumeData: { approved: false },
          streamOptions: { requestContext },
        }),
      ).resolves.toEqual({ accepted: true, runId: suspended.runId, toolCallId: suspended.toolCallId });
      expect(fgaProvider.require).toHaveBeenCalled();
    });

    it('rejects a toolCallId that does not belong to the stored run', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      const { runId } = await suspendRun(agent, 'thread-1', 'resource-1');
      const { agent: restartedAgent } = createSuspendedSetup({ storage, toolCallOnFirstCall: false });

      await expect(
        restartedAgent.sendStreamResume({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          runId,
          toolCallId: 'wrong-tool-call',
          resumeData: { approved: true },
        }),
      ).rejects.toMatchObject({ id: 'AGENT_SEND_STREAM_RESUME_NO_SUSPENDED_THREAD_RUN' });
    }, 30000);
  });

  describe('agent.sendToolApproval() storage fallback', () => {
    it('passes authenticated request context through cold FGA discovery and resume', async () => {
      const storage = new InMemoryStore();
      const suspended = await suspendRun(createSuspendedSetup({ storage }).agent, 'thread-1', 'resource-1');
      const fgaProvider = createFGAProvider();
      const restarted = createSuspendedSetup({ storage, toolCallOnFirstCall: false, fgaProvider });
      const requestContext = new RequestContext([
        ['user', { id: 'user-1' }],
        [MASTRA_RESOURCE_ID_KEY, 'resource-1'],
        [MASTRA_THREAD_ID_KEY, 'thread-1'],
      ]);

      await expect(
        restarted.agent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          toolCallId: suspended.toolCallId,
          approved: false,
          requestContext,
        }),
      ).resolves.toEqual({ accepted: true, runId: suspended.runId, toolCallId: suspended.toolCallId });
      expect(fgaProvider.require).toHaveBeenCalled();
    });

    it('rejects conflicting message and resume-data continuation modes', async () => {
      const { agent } = createSuspendedSetup();
      await expect(
        agent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          toolCallId: 'call-1',
          approved: true,
          messages: [{ role: 'user', content: 'continue' }],
          resumeData: { name: 'Dero Israel' },
        }),
      ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_CONFLICTING_CONTINUATION_INPUT' });
    });

    it('rejects messages when declining a tool call', async () => {
      const { agent } = createSuspendedSetup();
      for (const messages of [[{ role: 'user' as const, content: 'decline this request' }], '']) {
        await expect(
          agent.sendToolApproval({
            threadId: 'thread-1',
            resourceId: 'resource-1',
            toolCallId: 'call-1',
            approved: false,
            messages,
          }),
        ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_MESSAGES_REQUIRE_APPROVAL' });
      }
    });

    it('rejects message continuation when only a persisted suspended run owns the thread', async () => {
      const storage = new InMemoryStore();
      const suspended = await suspendRun(createSuspendedSetup({ storage }).agent, 'thread-1', 'resource-1');
      const { agent: restartedAgent } = createSuspendedSetup({ storage, toolCallOnFirstCall: false });

      await expect(
        restartedAgent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          runId: suspended.runId,
          toolCallId: suspended.toolCallId,
          approved: true,
          messages: [{ role: 'user', content: 'continue' }],
        }),
      ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_MESSAGES_REQUIRE_ACTIVE_RUN' });
      expect((await restartedAgent.listSuspendedRuns({ resourceId: 'resource-1' })).runs).toHaveLength(1);
    }, 30000);

    it('approves a suspended run after a simulated restart (in-memory state lost)', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      const { runId, toolCallId } = await suspendRun(agent, 'thread-1', 'resource-1');

      // Simulate a server restart: a fresh Agent + Mastra process sharing the
      // same storage. The in-memory thread-run map is empty, but the suspended
      // snapshot is still in storage.
      const { agent: restartedAgent, mastra } = createSuspendedSetup({ storage, toolCallOnFirstCall: false });
      expect(restartedAgent.getActiveThreadRunId({ threadId: 'thread-1', resourceId: 'resource-1' })).toBeUndefined();

      const result = await restartedAgent.sendToolApproval({
        threadId: 'thread-1',
        resourceId: 'resource-1',
        toolCallId,
        approved: true,
      });
      expect(result).toEqual({ accepted: true, runId, toolCallId });

      // The resumed run executes the approved tool and runs to completion,
      // leaving no suspended rows behind.
      const workflowsStore = (await mastra.getStorage()!.getStore('workflows'))!;
      await vi.waitFor(
        async () => {
          expect(mockFindUser).toHaveBeenCalledWith(expect.objectContaining({ name: 'Dero Israel' }));
          expect((await workflowsStore.listWorkflowRuns({})).runs).toHaveLength(0);
        },
        { timeout: 10000 },
      );
    }, 30000);

    it('resumes the run named by an explicit runId after a simulated restart', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      const { runId, toolCallId } = await suspendRun(agent, 'thread-1', 'resource-1');

      const { agent: restartedAgent, mastra } = createSuspendedSetup({ storage, toolCallOnFirstCall: false });
      const result = await restartedAgent.sendToolApproval({
        threadId: 'thread-1',
        resourceId: 'resource-1',
        runId,
        toolCallId,
        approved: true,
      });
      expect(result).toEqual({ accepted: true, runId, toolCallId });

      const workflowsStore = (await mastra.getStorage()!.getStore('workflows'))!;
      await vi.waitFor(
        async () => {
          expect(mockFindUser).toHaveBeenCalledWith(expect.objectContaining({ name: 'Dero Israel' }));
          expect((await workflowsStore.listWorkflowRuns({})).runs).toHaveLength(0);
        },
        { timeout: 10000 },
      );
    }, 30000);

    it('does not resume a different suspended run when the explicit runId has ended', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      const ended = await suspendRun(agent, 'thread-1', 'resource-1');
      const approved = await agent.approveToolCall({ runId: ended.runId, toolCallId: ended.toolCallId });
      for await (const _chunk of approved.fullStream) {
        // drain so the run ends
      }
      const { agent: secondAgent } = createSuspendedSetup({ storage });
      const { runId } = await suspendRun(secondAgent, 'thread-1', 'resource-1');
      mockFindUser.mockClear();

      const { agent: restartedAgent } = createSuspendedSetup({ storage, toolCallOnFirstCall: false });
      await expect(
        restartedAgent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          runId: ended.runId,
          approved: true,
        }),
      ).rejects.toThrow();

      expect(mockFindUser).not.toHaveBeenCalled();
      const { runs } = await restartedAgent.listSuspendedRuns({ threadId: 'thread-1', resourceId: 'resource-1' });
      expect(runs.map(run => run.runId)).toEqual([runId]);
    }, 30000);

    it('matches a suspend()-parked run by toolCallId after a simulated restart', async () => {
      const resumedTool = vi.fn();
      const storage = new InMemoryStore();
      const { agent } = createToolSuspensionSetup({ storage, toolCallOnFirstCall: true, onResume: resumedTool });
      const stream = await agent.stream('Find the user', {
        memory: { thread: 'thread-1', resource: 'resource-1' },
      });
      let suspendedToolCallId = '';
      for await (const chunk of stream.fullStream) {
        if (chunk.type === 'tool-call-suspended') {
          suspendedToolCallId = chunk.payload.toolCallId;
        }
      }
      expect(suspendedToolCallId).toBeTruthy();

      // Fresh process: the run must be resolved from storage, and the id taken
      // from the tool-call-suspended chunk has to match the discovered run.
      const { agent: restartedAgent, mastra } = createToolSuspensionSetup({
        storage,
        toolCallOnFirstCall: false,
        onResume: resumedTool,
      });
      expect(restartedAgent.getActiveThreadRunId({ threadId: 'thread-1', resourceId: 'resource-1' })).toBeUndefined();

      const result = await restartedAgent.sendToolApproval({
        threadId: 'thread-1',
        resourceId: 'resource-1',
        toolCallId: suspendedToolCallId,
        approved: true,
        resumeData: { name: 'Dero Israel' },
      });
      expect(result).toEqual({ accepted: true, runId: stream.runId, toolCallId: suspendedToolCallId });

      const workflowsStore = (await mastra.getStorage()!.getStore('workflows'))!;
      await vi.waitFor(
        async () => {
          expect(resumedTool).toHaveBeenCalledWith(expect.objectContaining({ name: 'Dero Israel' }));
          expect((await workflowsStore.listWorkflowRuns({})).runs).toHaveLength(0);
        },
        { timeout: 10000 },
      );
    }, 30000);

    // Fork (PF-1875, kept in PF-5928): sendToolApproval() without custom resumeData only claims approval suspensions
    // (requiresApproval); a generic suspend() whose resumeSchema happens to look like an
    // approval is resumed through resumeStream(), never through the approval API.
    it('does not resume a generic suspension with approval-shaped resume data', async () => {
      const resumedTool = vi.fn();
      const storage = new InMemoryStore();
      const approvalLikeTool = createTool({
        id: 'approval-like-tool',
        description: 'Suspends for an approval-shaped response',
        inputSchema: z.object({}),
        suspendSchema: z.object({ question: z.string() }),
        resumeSchema: z.object({ approved: z.boolean() }),
        execute: async (_input, context) => {
          if (context?.agent?.resumeData === undefined) {
            return await context?.agent?.suspend({ question: 'Continue?' });
          }
          resumedTool(context.agent.resumeData);
          return context.agent.resumeData;
        },
      });
      const agent = new Agent({
        id: 'approval-shaped-suspension-agent',
        name: 'Approval-shaped Suspension Agent',
        instructions: 'Suspend before continuing.',
        model: createMockModel({ toolName: 'approvalLikeTool', toolCallOnFirstCall: true }),
        tools: { approvalLikeTool },
      });
      new Mastra({ agents: { agent }, logger: false, storage });

      const stream = await agent.stream('Continue after approval', {
        memory: { thread: 'thread-1', resource: 'resource-1' },
      });
      let toolCallId = '';
      for await (const chunk of stream.fullStream) {
        if (chunk.type === 'tool-call-suspended') {
          toolCallId = chunk.payload.toolCallId;
        }
      }
      expect(toolCallId).toBeTruthy();

      await expect(
        agent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          toolCallId,
          approved: true,
        }),
      ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_NO_ACTIVE_THREAD_RUN' });
      expect(resumedTool).not.toHaveBeenCalled();
    }, 30000);

    it('declines a suspended run after a simulated restart', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      const { runId } = await suspendRun(agent, 'thread-1', 'resource-1');

      const { agent: restartedAgent, mastra } = createSuspendedSetup({ storage, toolCallOnFirstCall: false });

      const result = await restartedAgent.sendToolApproval({
        threadId: 'thread-1',
        resourceId: 'resource-1',
        approved: false,
      });
      expect(result.runId).toBe(runId);

      const workflowsStore = (await mastra.getStorage()!.getStore('workflows'))!;
      await vi.waitFor(
        async () => {
          const remainingRuns = (await workflowsStore.listWorkflowRuns({})).runs.map(run => ({
            workflowName: run.workflowName,
            runId: run.runId,
            status: run.snapshot.status,
          }));
          expect(remainingRuns).toEqual([]);
        },
        { timeout: 10000 },
      );
      expect(mockFindUser).not.toHaveBeenCalled();
    }, 30000);

    it('throws on ambiguous suspended runs and disambiguates by toolCallId', async () => {
      const storage = new InMemoryStore();
      await suspendRun(createSuspendedSetup({ storage, toolCallId: 'call-a' }).agent, 'thread-1', 'resource-1');
      const second = await suspendRun(
        createSuspendedSetup({ storage, toolCallId: 'call-b' }).agent,
        'thread-1',
        'resource-1',
      );

      // Fresh process: two suspended runs match the thread and no toolCallId
      // is provided, so the fallback cannot pick one.
      const { agent: restartedAgent } = createSuspendedSetup({ storage, toolCallOnFirstCall: false });
      await expect(
        restartedAgent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          approved: true,
        }),
      ).rejects.toMatchObject({
        id: 'AGENT_SEND_TOOL_APPROVAL_AMBIGUOUS_SUSPENDED_CALLS',
      });

      // Passing the toolCallId narrows the match to a single run.
      const result = await restartedAgent.sendToolApproval({
        threadId: 'thread-1',
        resourceId: 'resource-1',
        toolCallId: second.toolCallId,
        approved: true,
      });
      expect(result).toEqual({ accepted: true, runId: second.runId, toolCallId: second.toolCallId });
    }, 30000);

    it('uses exact local approval metadata while storage still describes the previous sequential call', async () => {
      const { agent } = createSuspendedSetup({ toolCallOnFirstCall: false });
      const activeRunId = 'active-sequential-run';
      vi.spyOn(agent, 'getActiveThreadRunId').mockReturnValue(activeRunId);
      vi.spyOn(agent, 'listSuspendedRuns').mockResolvedValue({
        runs: [
          {
            runId: activeRunId,
            workflowName: 'agentic-loop',
            status: 'suspended',
            threadId: 'thread-1',
            resourceId: 'resource-1',
            suspendedAt: new Date(0),
            toolCalls: [{ toolCallId: 'previous-call', requiresApproval: true }],
          },
        ],
        total: 1,
      });
      const resumableSpy = vi.spyOn(agentThreadStreamRuntime, 'getResumableThreadRun').mockReturnValue({
        runId: activeRunId,
        toolCallId: 'next-call',
      });
      const resumeSpy = vi.spyOn(agent, 'sendStreamResume').mockResolvedValue({
        accepted: true,
        runId: activeRunId,
        toolCallId: 'next-call',
      });

      await expect(
        agent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          runId: activeRunId,
          toolCallId: 'next-call',
          approved: true,
        }),
      ).resolves.toEqual({ accepted: true, runId: activeRunId, toolCallId: 'next-call' });
      expect(resumableSpy).toHaveBeenCalledWith(
        {
          threadId: 'thread-1',
          resourceId: 'resource-1',
          runId: activeRunId,
          toolCallId: 'next-call',
          suspensionKind: 'approval',
        },
        expect.anything(),
      );
      expect(resumeSpy).toHaveBeenCalledWith(
        expect.objectContaining({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          runId: activeRunId,
          toolCallId: 'next-call',
          resumeData: { approved: true },
        }),
      );
    });

    it('waits for an exact remote approval occurrence when storage still describes the previous call', async () => {
      const { agent } = createSuspendedSetup({ toolCallOnFirstCall: false });
      const activeRunId = 'remote-sequential-run';
      const staleRun = {
        runId: activeRunId,
        workflowName: 'agentic-loop',
        status: 'suspended' as const,
        threadId: 'thread-1',
        resourceId: 'resource-1',
        suspendedAt: new Date(0),
        toolCalls: [{ toolCallId: 'previous-call', requiresApproval: true }],
      };
      const currentRun = {
        ...staleRun,
        toolCalls: [{ toolCallId: 'next-call', requiresApproval: true }],
      };
      vi.spyOn(agent, 'getActiveThreadRunId').mockReturnValue(activeRunId);
      vi.spyOn(agentThreadStreamRuntime, 'getResumableThreadRun').mockReturnValue(undefined);
      vi.spyOn(agent, 'listSuspendedRuns')
        .mockResolvedValueOnce({ runs: [staleRun], total: 1 })
        .mockResolvedValue({ runs: [currentRun], total: 1 });
      const waitUntilFinished = vi.fn().mockResolvedValue(undefined);
      const resumeSpy = vi.spyOn(agent, 'resumeStream').mockResolvedValue({
        runId: activeRunId,
        _waitUntilFinished: waitUntilFinished,
      } as any);

      await expect(
        agent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          runId: activeRunId,
          toolCallId: 'next-call',
          approved: true,
        }),
      ).resolves.toEqual({ accepted: true, runId: activeRunId, toolCallId: 'next-call' });
      expect(resumeSpy).toHaveBeenCalledWith(
        { approved: true },
        expect.objectContaining({
          runId: activeRunId,
          toolCallId: 'next-call',
          memory: { thread: 'thread-1', resource: 'resource-1' },
        }),
      );
      await vi.waitFor(() => expect(waitUntilFinished).toHaveBeenCalledOnce());
    });

    it('does not reinterpret a generic suspension as an approval occurrence', async () => {
      const { agent } = createSuspendedSetup({ toolCallOnFirstCall: false });
      const activeRunId = 'generic-suspension-run';
      vi.spyOn(agent, 'getActiveThreadRunId').mockReturnValue(activeRunId);
      // Persisted kind wins if local metadata disagrees; never reinterpret an
      // exact generic suspension as approval-shaped resume data.
      vi.spyOn(agentThreadStreamRuntime, 'getResumableThreadRun').mockReturnValue({
        runId: activeRunId,
        toolCallId: 'generic-call',
      });
      vi.spyOn(agent, 'listSuspendedRuns').mockResolvedValue({
        runs: [
          {
            runId: activeRunId,
            workflowName: 'agentic-loop',
            status: 'suspended',
            threadId: 'thread-1',
            resourceId: 'resource-1',
            suspendedAt: new Date(0),
            toolCalls: [{ toolCallId: 'generic-call', requiresApproval: false }],
          },
        ],
        total: 1,
      });
      const resumeSpy = vi.spyOn(agent, 'sendStreamResume');

      await expect(
        agent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          runId: activeRunId,
          toolCallId: 'generic-call',
          approved: true,
        }),
      ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_NO_ACTIVE_THREAD_RUN' });
      expect(resumeSpy).not.toHaveBeenCalled();
    });

    it('rejects a matching toolCallId when the supplied runId names another occurrence', async () => {
      const { agent } = createSuspendedSetup({ toolCallOnFirstCall: false });
      const activeRunId = 'active-exact-run';
      vi.spyOn(agent, 'getActiveThreadRunId').mockReturnValue(activeRunId);
      vi.spyOn(agentThreadStreamRuntime, 'getResumableThreadRun').mockReturnValue({
        runId: activeRunId,
        toolCallId: 'shared-call',
      });
      vi.spyOn(agent, 'listSuspendedRuns').mockResolvedValue({
        runs: [
          {
            runId: activeRunId,
            workflowName: 'agentic-loop',
            status: 'suspended',
            threadId: 'thread-1',
            resourceId: 'resource-1',
            suspendedAt: new Date(0),
            toolCalls: [{ toolCallId: 'shared-call', requiresApproval: true }],
          },
        ],
        total: 1,
      });
      const resumeSpy = vi.spyOn(agent, 'sendStreamResume');

      await expect(
        agent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          runId: 'different-run',
          toolCallId: 'shared-call',
          approved: true,
        }),
      ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_NO_ACTIVE_THREAD_RUN' });
      expect(resumeSpy).not.toHaveBeenCalled();
    });

    it('rejects an exact cold call while another run owns the same thread', async () => {
      const storage = new InMemoryStore();
      const cold = await suspendRun(
        createSuspendedSetup({ storage, toolCallId: 'cold-call' }).agent,
        'thread-1',
        'resource-1',
      );
      const restarted = createSuspendedSetup({ storage, toolCallId: 'warm-call' });
      const warm = await suspendRun(restarted.agent, 'thread-1', 'resource-1');
      expect(restarted.agent.getActiveThreadRunId({ threadId: 'thread-1', resourceId: 'resource-1' })).toBe(warm.runId);

      await expect(
        restarted.agent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          toolCallId: cold.toolCallId,
          approved: false,
        }),
      ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_ACTIVE_RUN_CONFLICT' });
    }, 30000);

    it('rejects duplicate exact ids across warm and cold runs', async () => {
      const storage = new InMemoryStore();
      await suspendRun(createSuspendedSetup({ storage, toolCallId: 'duplicate-call' }).agent, 'thread-1', 'resource-1');
      const restarted = createSuspendedSetup({ storage, toolCallId: 'duplicate-call' });
      await suspendRun(restarted.agent, 'thread-1', 'resource-1');

      await expect(
        restarted.agent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          toolCallId: 'duplicate-call',
          approved: true,
        }),
      ).rejects.toMatchObject({ id: 'AGENT_SEND_TOOL_APPROVAL_AMBIGUOUS_SUSPENDED_CALLS' });
    }, 30000);

    it('throws when no active or suspended run exists for the thread', async () => {
      const { agent } = createSuspendedSetup();

      await expect(
        agent.sendToolApproval({
          threadId: 'thread-without-run',
          resourceId: 'resource-1',
          approved: true,
        }),
      ).rejects.toMatchObject({
        id: 'AGENT_SEND_TOOL_APPROVAL_NO_ACTIVE_THREAD_RUN',
      });
    }, 30000);

    it('surfaces storage failures instead of reporting "no suspended run"', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });

      const workflowsStore = (await storage.getStore('workflows'))!;
      vi.spyOn(workflowsStore, 'listWorkflowRuns').mockRejectedValue(new Error('storage outage'));

      await expect(
        agent.sendToolApproval({
          threadId: 'thread-1',
          resourceId: 'resource-1',
          approved: true,
        }),
      ).rejects.toThrow('storage outage');
    }, 30000);
  });

  /**
   * PF-4402 user decision: the fork keeps base `Agent.listSuspendedRuns` scoped
   * to its own `agentic-loop` workflow (PF-4163). Durable rows are discovered by
   * `DurableAgent.listSuspendedRuns`, which enforces outer/nested snapshot-pair
   * consistency; a bare durable row must not surface through the base Agent.
   * Upstream #22627/#25154 cases below are rewritten to assert that contract,
   * and the payload-shape/legacy-row invariants they guard are asserted on the
   * `agentic-loop` rows the base Agent does own.
   */
  describe('durable-agentic-loop snapshots', () => {
    /**
     * Durable/evented agents persist their agentic-loop snapshot under
     * `durable-agentic-loop` rather than `agentic-loop`. Rather than standing up
     * a full evented agent, these tests move a suspended snapshot to the durable
     * key and delete the legacy row, which is exactly the storage shape a
     * `createEventedAgent()` run leaves behind.
     */
    async function relocateSnapshotToDurableName(
      storage: InMemoryStore,
      runId: string,
      resourceId: string,
      workflowName: string = DurableStepIds.AGENTIC_LOOP,
    ) {
      const workflowsStore = (await storage.getStore('workflows'))!;
      const run = await workflowsStore.getWorkflowRunById({ runId, workflowName: 'agentic-loop' });
      expect(run).not.toBeNull();

      await workflowsStore.persistWorkflowSnapshot({
        workflowName,
        runId,
        resourceId,
        snapshot: run!.snapshot as WorkflowRunState,
      });
      await workflowsStore.deleteWorkflowRunById({ runId, workflowName: 'agentic-loop' });
    }

    // PF-4402 user decision: a bare durable-name row is not base-Agent discovery.
    it('does not surface a bare row persisted under the durable workflow name', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      const { runId } = await suspendRun(agent, 'thread-1', 'resource-1');
      await relocateSnapshotToDurableName(storage, runId, 'resource-1');

      const workflowsStore = (await storage.getStore('workflows'))!;
      const listSpy = vi.spyOn(workflowsStore, 'listWorkflowRuns');
      const { agent: restartedAgent } = createSuspendedSetup({ storage, toolCallOnFirstCall: false });
      const { runs, total } = await restartedAgent.listSuspendedRuns({
        threadId: 'thread-1',
        resourceId: 'resource-1',
      });

      expect(runs).toEqual([]);
      expect(total).toBe(0);
      expect(listSpy).not.toHaveBeenCalledWith(expect.objectContaining({ workflowName: DurableStepIds.AGENTIC_LOOP }));
    }, 30000);

    /**
     * Engine wrappers such as `createInngestAgent()` namespace the loop
     * workflow name (`inngest:durable-agentic-loop`) and advertise it via
     * `durableLoopWorkflowName` on the thread runtime agent (#25154).
     */
    // PF-4402 user decision: an advertised durable loop name is DurableAgent
    // discovery; the base Agent does not scan it even when advertised.
    it('does not scan the loop workflow name advertised by the runtime agent', async () => {
      const namespacedLoop = `inngest:${DurableStepIds.AGENTIC_LOOP}`;
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      const { runId, toolCallId } = await suspendRun(agent, 'thread-1', 'resource-1');
      await relocateSnapshotToDurableName(storage, runId, 'resource-1', namespacedLoop);

      const { agent: restartedAgent } = createSuspendedSetup({ storage, toolCallOnFirstCall: false });

      // Without an advertised name, arbitrary namespaces are not scanned.
      const unadvertised = await restartedAgent.listSuspendedRuns({ resourceId: 'resource-1' });
      expect(unadvertised.runs).toHaveLength(0);

      restartedAgent.__setThreadRuntimeAgent({ durableLoopWorkflowName: namespacedLoop } as unknown as Agent);
      const workflowsStore = (await storage.getStore('workflows'))!;
      const listSpy = vi.spyOn(workflowsStore, 'listWorkflowRuns');
      const { runs, total } = await restartedAgent.listSuspendedRuns({
        threadId: 'thread-1',
        resourceId: 'resource-1',
      });

      expect(total).toBe(0);
      expect(runs).toEqual([]);
      expect(listSpy).not.toHaveBeenCalledWith(expect.objectContaining({ workflowName: namespacedLoop }));
      // The relocated row is intact for DurableAgent discovery.
      expect(await workflowsStore.getWorkflowRunById({ runId, workflowName: namespacedLoop })).toEqual(
        expect.objectContaining({ runId }),
      );
      void toolCallId;
    }, 30000);

    /**
     * The durable tool-call step suspends a directly approval-gated tool with
     * `{ type: 'approval', toolCallId, toolName, args }` rather than the
     * `requireToolApproval` envelope, and must still be reported as requiring
     * approval (#25154).
     */
    // PF-4402 user decision: the approval-payload shape is asserted on an
    // `agentic-loop` row (base-Agent scope); the durable-name copy is ignored.
    it('reports durable approval suspensions as requiring approval', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      const { runId, toolCallId } = await suspendRun(agent, 'thread-1', 'resource-1');

      const workflowsStore = (await storage.getStore('workflows'))!;
      const run = await workflowsStore.getWorkflowRunById({ runId, workflowName: 'agentic-loop' });
      const snapshot = structuredClone(run!.snapshot as WorkflowRunState);
      let rewritten = 0;
      for (const step of Object.values(snapshot.context) as Record<string, any>[]) {
        if (step?.status !== 'suspended') continue;
        const { requireToolApproval: _requireToolApproval, __workflow_meta: _meta, ...rest } = step.suspendPayload;
        step.suspendPayload = {
          ...rest,
          type: 'approval',
          toolCallId,
          toolName: 'findUserTool',
          args: { name: 'Dero Israel' },
        };
        rewritten++;
      }
      expect(rewritten).toBeGreaterThan(0);
      await workflowsStore.persistWorkflowSnapshot({
        workflowName: 'agentic-loop',
        runId,
        resourceId: 'resource-1',
        snapshot,
      });
      await workflowsStore.persistWorkflowSnapshot({
        workflowName: DurableStepIds.AGENTIC_LOOP,
        runId: `${runId}-durable-copy`,
        resourceId: 'resource-1',
        snapshot,
      });

      const { agent: restartedAgent } = createSuspendedSetup({ storage, toolCallOnFirstCall: false });
      const { runs } = await restartedAgent.listSuspendedRuns({ resourceId: 'resource-1' });

      expect(runs).toHaveLength(1);
      expect(runs[0]!.runId).toBe(runId);
      expect(runs[0]!.toolCalls).toContainEqual({
        toolCallId,
        toolName: 'findUserTool',
        args: { name: 'Dero Israel' },
        requiresApproval: true,
      });
    }, 30000);

    /**
     * Durable rows written before the resourceId column was populated (pre
     * #21844 write-side fix) have a NULL column value and carry the resource
     * only inside the snapshot. Since the resourceId filter is now pushed
     * down to storage, such legacy rows are excluded from resource-scoped
     * listings — but an unscoped listing must still surface them via the
     * in-process snapshot fallback.
     */
    // PF-4402 user decision: the legacy NULL-resourceId fallback is asserted on
    // an `agentic-loop` row; a legacy durable-name row stays DurableAgent's.
    it('legacy rows without a resourceId column are still found by unscoped listing', async () => {
      const storage = new InMemoryStore();
      const { agent } = createSuspendedSetup({ storage });
      const { runId, toolCallId } = await suspendRun(agent, 'thread-1', 'resource-1');

      // Rewrite WITHOUT a resourceId — the storage shape real runs left
      // behind before createRun() started passing it. Also leave a legacy
      // durable-name copy, which the base Agent must not surface.
      const workflowsStore = (await storage.getStore('workflows'))!;
      const run = await workflowsStore.getWorkflowRunById({ runId, workflowName: 'agentic-loop' });
      expect(run).not.toBeNull();
      await workflowsStore.deleteWorkflowRunById({ runId, workflowName: 'agentic-loop' });
      await workflowsStore.persistWorkflowSnapshot({
        workflowName: 'agentic-loop',
        runId,
        snapshot: run!.snapshot as WorkflowRunState,
      });
      await workflowsStore.persistWorkflowSnapshot({
        workflowName: DurableStepIds.AGENTIC_LOOP,
        runId: `${runId}-durable-copy`,
        snapshot: run!.snapshot as WorkflowRunState,
      });

      const { agent: restartedAgent } = createSuspendedSetup({ storage, toolCallOnFirstCall: false });

      // Resource-scoped listing relies on the storage column, which is NULL.
      const scoped = await restartedAgent.listSuspendedRuns({ resourceId: 'resource-1' });
      expect(scoped.runs).toHaveLength(0);

      // Unscoped listing still discovers the run and resolves the resource
      // from the snapshot's memory info.
      const unscoped = await restartedAgent.listSuspendedRuns();
      expect(unscoped.runs).toEqual([
        expect.objectContaining({
          runId,
          resourceId: 'resource-1',
          toolCalls: [expect.objectContaining({ toolCallId })],
        }),
      ]);
    }, 30000);
  });
});

/**
 * Drift guard for the threadId storage pushdown (#22627).
 *
 * The pg/libsql `listWorkflowRuns` threadId predicates are frozen SQL copies
 * of `getSnapshotMemoryInfo()`'s extraction paths. These tests run real
 * suspends through both loops and assert the memory info sits at exactly the
 * two documented JSON paths — if a snapshot layout changes, this fails before
 * the SQL predicates silently over-exclude rows.
 */
describe('snapshot path contract for threadId pushdown (#22627)', () => {
  afterEach(() => {
    globalRunRegistry.clear();
  });

  it('agentic-loop: memory info at context.<suspended step>.suspendPayload.__streamState.messageList.memoryInfo', async () => {
    const storage = new InMemoryStore();
    const { agent } = createSuspendedSetup({ storage });
    const { runId } = await suspendRun(agent, 'thread-1', 'resource-1');

    const workflowsStore = (await storage.getStore('workflows'))!;
    const run = await workflowsStore.getWorkflowRunById({ runId, workflowName: 'agentic-loop' });
    expect(run).not.toBeNull();
    const snapshot = run!.snapshot as WorkflowRunState;

    // The exact path the pg/libsql predicates encode for the agentic loop.
    const suspendedMemoryInfos = Object.values(snapshot.context)
      .filter(step => step?.status === 'suspended')
      .map((step: any) => step.suspendPayload?.__streamState?.messageList?.memoryInfo)
      .filter(Boolean);
    expect(suspendedMemoryInfos).toEqual([expect.objectContaining({ threadId: 'thread-1', resourceId: 'resource-1' })]);
    expect(getSnapshotMemoryInfo(snapshot)).toEqual(
      expect.objectContaining({ threadId: 'thread-1', resourceId: 'resource-1' }),
    );
  }, 30000);

  it('durable loop: memory info at context.input.messageListState.memoryInfo', async () => {
    const storage = new InMemoryStore();
    const baseAgent = new Agent({
      id: 'durable-user-agent',
      name: 'Durable User Agent',
      instructions: 'You find users.',
      model: createMockModel(),
      tools: { findUserTool: createFindUserTool() },
    });
    const durableAgent = createDurableAgent({ agent: baseAgent });
    new Mastra({ agents: { durableAgent: durableAgent as any }, logger: false, storage });

    const result: any = await durableAgent.stream('Find the user with name - Dero Israel', {
      memory: { thread: 'durable-thread-1', resource: 'durable-resource-1' },
    });
    let sawApproval = false;
    for await (const chunk of result.fullStream) {
      if (chunk.type === 'tool-call-approval') {
        sawApproval = true;
        break;
      }
    }
    expect(sawApproval).toBe(true);

    // The suspended persist can lag the approval chunk.
    const workflowsStore = (await storage.getStore('workflows'))!;
    let snapshot: WorkflowRunState | undefined;
    await vi.waitFor(
      async () => {
        const run = await workflowsStore.getWorkflowRunById({
          runId: result.runId,
          workflowName: DurableStepIds.AGENTIC_LOOP,
        });
        expect(run).not.toBeNull();
        expect((run!.snapshot as WorkflowRunState).status).toBe('suspended');
        snapshot = run!.snapshot as WorkflowRunState;
      },
      { timeout: 30000 },
    );

    // Durable suspend payloads never carry __streamState, so the fixed input
    // path is the branch of the SQL predicates that must match here.
    for (const step of Object.values(snapshot!.context)) {
      if ((step as any)?.status === 'suspended') {
        expect((step as any).suspendPayload?.__streamState).toBeUndefined();
      }
    }
    const inputMemoryInfo = (snapshot!.context as any).input?.messageListState?.memoryInfo;
    expect(inputMemoryInfo).toEqual(
      expect.objectContaining({ threadId: 'durable-thread-1', resourceId: 'durable-resource-1' }),
    );
    expect(getSnapshotMemoryInfo(snapshot)).toEqual(expect.objectContaining({ threadId: 'durable-thread-1' }));
  }, 60000);
});

describe('aborting a suspended run (#25903)', () => {
  it('abortThreadStream removes the approval-suspended run from listSuspendedRuns', async () => {
    const { agent } = createSuspendedSetup();
    const { runId } = await suspendRun(agent, 'abort-thread', 'abort-resource');
    expect((await agent.listSuspendedRuns({ threadId: 'abort-thread' })).runs.map(r => r.runId)).toContain(runId);

    expect(await agent.abortThreadStream({ threadId: 'abort-thread', resourceId: 'abort-resource' })).toBe(true);

    await vi.waitFor(async () => {
      expect((await agent.listSuspendedRuns({ threadId: 'abort-thread' })).runs).toHaveLength(0);
    });
  });

  it('abortRunStream removes the approval-suspended run from listSuspendedRuns', async () => {
    const { agent } = createSuspendedSetup();
    const { runId } = await suspendRun(agent, 'abort-run', 'abort-resource');

    await agent.abortRunStream(runId);

    await vi.waitFor(async () => {
      expect((await agent.listSuspendedRuns({ threadId: 'abort-run' })).runs).toHaveLength(0);
    });
  });

  async function suspendDurable(threadId: string) {
    const baseAgent = new Agent({
      id: 'durable-abort-agent',
      name: 'Durable Abort Agent',
      instructions: 'You find users.',
      model: createMockModel(),
      tools: { findUserTool: createFindUserTool() },
    });
    const durableAgent: any = createDurableAgent({ agent: baseAgent });
    new Mastra({ agents: { durableAgent }, logger: false, storage: new InMemoryStore() });
    const result: any = await durableAgent.stream('Find the user with name - Dero Israel', {
      requireToolApproval: true,
      memory: { thread: threadId, resource: 'abort-resource' },
    });
    for await (const chunk of result.fullStream) {
      if (chunk.type === 'tool-call-approval') break;
    }
    await vi.waitFor(async () => {
      expect((await durableAgent.listSuspendedRuns({ threadId })).runs.length).toBeGreaterThan(0);
    });
    return { durableAgent, result };
  }

  it('DurableAgent abortThreadStream removes the suspended run', async () => {
    const { durableAgent } = await suspendDurable('durable-abort-thread');
    expect(
      await durableAgent.abortThreadStream({ threadId: 'durable-abort-thread', resourceId: 'abort-resource' }),
    ).toBe(true);
    await vi.waitFor(async () => {
      expect((await durableAgent.listSuspendedRuns({ threadId: 'durable-abort-thread' })).runs).toHaveLength(0);
    });
  }, 30000);

  describe('stale durable handles after a run id is reused (PF-5928)', () => {
    /** Odd model calls request the approval-gated tool; even calls answer with text. */
    function createAlternatingModel() {
      let calls = 0;
      return new MockLanguageModelV2({
        doStream: async () => {
          calls++;
          const toolTurn = calls % 2 === 1;
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: convertArrayToReadableStream(
              toolTurn
                ? [
                    { type: 'stream-start', warnings: [] },
                    { type: 'response-metadata', id: `id-${calls}`, modelId: 'mock-model-id', timestamp: new Date(0) },
                    {
                      type: 'tool-call',
                      toolCallId: `call-${calls}`,
                      toolName: 'findUserTool',
                      input: '{"name":"Dero Israel"}',
                      providerExecuted: false,
                    },
                    {
                      type: 'finish',
                      finishReason: 'tool-calls',
                      usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                    },
                  ]
                : [
                    { type: 'stream-start', warnings: [] },
                    { type: 'response-metadata', id: `id-${calls}`, modelId: 'mock-model-id', timestamp: new Date(0) },
                    { type: 'text-start', id: 't' },
                    { type: 'text-delta', id: 't', delta: 'done' },
                    { type: 'text-end', id: 't' },
                    {
                      type: 'finish',
                      finishReason: 'stop',
                      usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                    },
                  ],
            ),
          };
        },
      });
    }

    async function setup(threadId: string) {
      const baseAgent = new Agent({
        id: 'durable-reuse-agent',
        name: 'Durable Reuse Agent',
        instructions: 'You find users.',
        model: createAlternatingModel(),
        tools: { findUserTool: createFindUserTool() },
      });
      const durableAgent: any = createDurableAgent({ agent: baseAgent });
      const storage = new InMemoryStore();
      new Mastra({ agents: { durableAgent }, logger: false, storage });
      const startParked = async () => {
        const result: any = await durableAgent.stream('Find the user with name - Dero Israel', {
          runId: 'reused-durable-run',
          memory: { thread: threadId, resource: 'abort-resource' },
        });
        for await (const chunk of result.fullStream) {
          if (chunk.type === 'tool-call-approval') break;
        }
        await vi.waitFor(async () => {
          expect((await durableAgent.listSuspendedRuns({ threadId })).runs.map((r: any) => r.runId)).toEqual([
            'reused-durable-run',
          ]);
        });
        return result;
      };
      // Run A: park, approve, finish, and release the resumed segment.
      const first = await startParked();
      const resumed: any = await durableAgent.resume('reused-durable-run', { approved: true });
      for await (const _chunk of resumed.fullStream) {
        // drain to completion
      }
      resumed.cleanup();
      await vi.waitFor(async () => {
        expect((await durableAgent.listSuspendedRuns({ threadId })).runs).toHaveLength(0);
      });
      // Retention erased A's terminal rows, which frees the caller-supplied id.
      const workflowsStore: any = await storage.getStore('workflows');
      await Promise.all(
        [DurableStepIds.AGENTIC_LOOP, DurableStepIds.AGENTIC_EXECUTION].map(workflowName =>
          workflowsStore.deleteWorkflowRunById({ runId: 'reused-durable-run', workflowName }),
        ),
      );
      // Run B reuses the caller-supplied id and parks on its own approval.
      const second = await startParked();
      return { durableAgent, first, second };
    }

    it("an earlier execution's abort() leaves the successor that reused its run id parked", async () => {
      const { durableAgent, first } = await setup('durable-reuse-abort');
      await first.abort();
      await new Promise(resolve => setTimeout(resolve, 200));
      expect(
        (await durableAgent.listSuspendedRuns({ threadId: 'durable-reuse-abort' })).runs.map((r: any) => r.runId),
      ).toEqual(['reused-durable-run']);
    }, 30000);

    it("an earlier execution's cleanup() is a harmless no-op after its run id is reused", async () => {
      const { durableAgent, first, second } = await setup('durable-reuse-cleanup');
      expect(() => first.cleanup()).not.toThrow();
      await new Promise(resolve => setTimeout(resolve, 200));
      expect(
        (await durableAgent.listSuspendedRuns({ threadId: 'durable-reuse-cleanup' })).runs.map((r: any) => r.runId),
      ).toEqual(['reused-durable-run']);
      // The successor's own handle still controls it.
      await second.abort();
      await vi.waitFor(async () => {
        expect((await durableAgent.listSuspendedRuns({ threadId: 'durable-reuse-cleanup' })).runs).toHaveLength(0);
      });
    }, 30000);
  });

  // PF-5928: Stop on an approval-parked run is the decision on it. A tool call that parked AFTER an
  // abort stays resumable (#26871), but an approval sent after a parked run was aborted never runs
  // the tool, even when the abort's best-effort snapshot deletion fails or Stop is pressed again.
  it.each([1, 2])(
    'an approval after a parked abort never runs the tool (%i aborts)',
    async aborts => {
      let executions = 0;
      const tool = createTool({
        id: 'Find user tool',
        description: 'Returns the name and email of a user',
        inputSchema: z.object({ name: z.string() }),
        requireApproval: true,
        execute: async input => {
          executions++;
          return mockFindUser(input);
        },
      });
      let modelCalls = 0;
      const model = createMockModel();
      const doStream = model.doStream.bind(model);
      (model as any).doStream = async (options: any) => {
        modelCalls++;
        return doStream(options);
      };
      const storage = new InMemoryStore();
      const agent = new Agent({
        id: 'abort-then-approve-agent',
        name: 'Abort Then Approve Agent',
        instructions: 'You find users.',
        model,
        tools: { findUserTool: tool },
        memory: new MockMemory({ storage }),
      });
      new Mastra({ agents: { agent }, logger: false, storage });
      const workflowsStore: any = await storage.getStore('workflows');
      vi.spyOn(workflowsStore, 'deleteWorkflowRunById').mockRejectedValue(new Error('storage unavailable'));
      const threadId = 'abort-then-approve-thread';
      const memory = { thread: threadId, resource: 'abort-resource' };
      const output = await agent.stream('Find the user with name - Dero Israel', { memory });
      let toolCallId: string | undefined;
      for await (const chunk of output.fullStream) {
        if (chunk.type === 'tool-call-approval') toolCallId = chunk.payload.toolCallId;
      }
      expect(toolCallId).toBeDefined();
      await vi.waitFor(async () => {
        expect((await agent.listSuspendedRuns({ threadId })).runs.length).toBeGreaterThan(0);
      });
      const callsAtStop = modelCalls;

      // A Stop on a parked run is final: no tombstone timer may expire it, however late the approval.
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      try {
        for (let i = 0; i < aborts; i++) agent.abortRunStream(output.runId);
        vi.advanceTimersByTime(5 * 60 * 1000 + 1);
      } finally {
        vi.useRealTimers();
      }
      const approval = await agent.approveToolCall({ runId: output.runId, toolCallId, memory }).then(
        async resumed => {
          for await (const _chunk of resumed.fullStream) {
            // drain
          }
          return 'resumed';
        },
        () => 'refused',
      );

      expect(approval).toBe('refused');
      expect(executions).toBe(0);
      expect(modelCalls).toBe(callsAtStop);
    },
    30000,
  );

  it("DurableAgent stream result's abort() removes the suspended run", async () => {
    const { durableAgent, result } = await suspendDurable('durable-abort-result');
    result.abort();
    await vi.waitFor(async () => {
      expect((await durableAgent.listSuspendedRuns({ threadId: 'durable-abort-result' })).runs).toHaveLength(0);
    });
  }, 30000);
});
