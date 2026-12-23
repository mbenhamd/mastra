/**
 * Large-snapshot HITL resume (issue #22413).
 *
 * The suspension for an approval-gated tool call is written to the nested
 * `executionWorkflow` row first and only later to the parent `agentic-loop` row
 * that resume hydration reads. Because snapshot write time scales with snapshot
 * size, a client that approved before the parent row carried the suspension could
 * outlast the validation deadline, which wrongly rejected large, genuinely-suspended
 * runs with `AGENT_RESUME_TOOL_CALL_NOT_SUSPENDED`.
 *
 * Fork: a run holds its `tool-call-approval` chunk back until the parent row is
 * stored suspended, however long that write takes, so no client can approve early
 * and the validator's bounded wait never runs out on a genuine approval. These
 * tests pin that, along with rejecting a stale/non-suspended tool call promptly and
 * marking a rejection whose tool call may still suspend.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';
import { Mastra } from '../../mastra';
import { InMemoryStore } from '../../storage';
import { createTool } from '../../tools';
import { Agent } from '../agent';
import { convertArrayToReadableStream, MockLanguageModelV2 } from './mock-model';

const executedCalls: string[] = [];

function createApprovalTool() {
  return createTool({
    id: 'findUserTool',
    description: 'Returns the name and email of a user',
    inputSchema: z.object({ name: z.string() }),
    requireApproval: true,
    execute: async (input: { name: string }) => {
      executedCalls.push(input.name);
      return { name: input.name, email: `${input.name}@mail.com` };
    },
  });
}

/** One approval-gated tool call on the first turn, then a final text answer. */
function createApprovalModel(toolCallId = 'call-1') {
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
              toolCallId,
              toolName: 'findUserTool',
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
          { type: 'finish', finishReason: 'stop', usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30 } },
        ]),
      };
    },
  });
}

/**
 * Delay the durable suspend write of the parent `agentic-loop` row, modeling a
 * large snapshot whose write outlasts the old fixed deadline. The initial
 * `running` persist stays fast, so the run is observably progressing toward
 * suspension while the suspended snapshot write is in flight.
 *
 * Resolves `stored()` to whether that write has landed.
 */
async function delayAgenticLoopSuspendWrite(storage: InMemoryStore, delayMs: number) {
  const workflows = (await storage.getStore('workflows'))!;
  let stored = false;
  const delayed =
    <Args extends { workflowName: string; snapshot?: { status?: string } }, Result>(
      write: (args: Args) => Promise<Result>,
    ) =>
    async (args: Args) => {
      const suspends = args.workflowName === 'agentic-loop' && args.snapshot?.status === 'suspended';
      if (suspends) await new Promise(resolve => setTimeout(resolve, delayMs));
      const result = await write(args);
      if (suspends) stored = true;
      return result;
    };
  // The fork writes a suspended row together with its step's output, in one step update.
  workflows.persistWorkflowStepUpdate = delayed(workflows.persistWorkflowStepUpdate.bind(workflows));
  workflows.persistWorkflowSnapshot = delayed(workflows.persistWorkflowSnapshot.bind(workflows));
  return { stored: () => stored };
}

function createSetup(storage: InMemoryStore, toolCallId?: string) {
  const agent = new Agent({
    id: 'user-agent',
    name: 'User Agent',
    instructions: 'You find users.',
    model: createApprovalModel(toolCallId),
    tools: { findUserTool: createApprovalTool() },
  });
  const mastra = new Mastra({ agents: { agent }, logger: false, storage });
  return { agent, mastra };
}

async function streamToApproval(agent: Agent, prompt = 'Find the user with name - Dero Israel') {
  const stream = await agent.stream(prompt, { memory: { thread: crypto.randomUUID(), resource: crypto.randomUUID() } });
  let toolCallId = '';
  for await (const chunk of stream.fullStream) {
    if (chunk.type === 'tool-call-approval') {
      toolCallId = chunk.payload.toolCallId;
      break;
    }
  }
  return { runId: stream.runId, toolCallId };
}

describe('approveToolCall with a slow-to-persist (large) suspend snapshot (#22413)', () => {
  beforeEach(() => {
    executedCalls.length = 0;
  });

  it('resumes a genuinely-suspended run even when the parent snapshot write outlasts the old 2s deadline', async () => {
    const storage = new InMemoryStore();
    // Must exceed main's combined wait budget (2s in #loadAgenticLoopSnapshotOrThrow +
    // 2s in the old validator poll), otherwise the old code passes by accident.
    const parentRow = await delayAgenticLoopSuspendWrite(storage, 6000);
    const { agent } = createSetup(storage);

    const { runId, toolCallId } = await streamToApproval(agent);
    expect(toolCallId).toBeTruthy();
    // The client learns of the approval only once the row its answer resumes from is stored.
    expect(parentRow.stored()).toBe(true);

    const resumeStream = await agent.approveToolCall({ runId, toolCallId });
    for await (const _chunk of resumeStream.fullStream) {
      // drain
    }

    expect(executedCalls).toContain('Dero Israel');
    const toolResults = await resumeStream.toolResults;
    const result = toolResults?.find((r: any) => r.payload.toolName === 'findUserTool')?.payload;
    expect((result?.result as any)?.name).toBe('Dero Israel');
  }, 30000);

  it('still rejects a stale/non-suspended tool call promptly', async () => {
    const storage = new InMemoryStore();
    const { agent } = createSetup(storage);

    const { runId, toolCallId } = await streamToApproval(agent);
    expect(toolCallId).toBeTruthy();

    const start = Date.now();
    const rejection = await agent.approveToolCall({ runId, toolCallId: 'does-not-exist' }).catch(error => error);
    expect(rejection).toMatchObject({ message: expect.stringMatching(/not suspended/i) });
    // Waiting longer cannot change it, so it isn't marked as a timeout.
    expect(rejection.details).not.toHaveProperty('timedOut');
    // Must not hang to the safety ceiling: a different tool call is suspended, so
    // this is a genuine (fast) rejection.
    expect(Date.now() - start).toBeLessThan(2000);

    expect(executedCalls).not.toContain('Dero Israel');
  }, 30000);

  it('marks a rejection that only timed out waiting for the suspension to persist', async () => {
    const storage = new InMemoryStore();
    const { agent } = createSetup(storage);
    const { runId } = await streamToApproval(agent);

    // The run is parked on one tool call while its execution still works on another that may suspend too. Each
    // snapshot read moves the clock 5s, so the wait for that suspension runs out before it lands.
    const workflows = (await storage.getStore('workflows'))!;
    const load = workflows.loadWorkflowSnapshot.bind(workflows);
    vi.useFakeTimers({ toFake: ['Date'] });
    workflows.loadWorkflowSnapshot = async args => {
      vi.setSystemTime(Date.now() + 5000);
      const snapshot = await load(args);
      return snapshot && args.workflowName === 'executionWorkflow' ? { ...snapshot, status: 'running' } : snapshot;
    };
    try {
      await expect(agent.approveToolCall({ runId, toolCallId: 'call-2' })).rejects.toMatchObject({
        id: 'AGENT_RESUME_TOOL_CALL_NOT_SUSPENDED',
        details: { timedOut: true },
      });
    } finally {
      vi.useRealTimers();
      workflows.loadWorkflowSnapshot = load;
    }
    expect(executedCalls).toEqual([]);
  }, 30000);

  it('control: small-snapshot immediate approval resumes without delay', async () => {
    const storage = new InMemoryStore();
    const { agent } = createSetup(storage);

    const { runId, toolCallId } = await streamToApproval(agent);
    const resumeStream = await agent.approveToolCall({ runId, toolCallId });
    for await (const _chunk of resumeStream.fullStream) {
      // drain
    }

    expect(executedCalls).toContain('Dero Israel');
  }, 30000);
});
