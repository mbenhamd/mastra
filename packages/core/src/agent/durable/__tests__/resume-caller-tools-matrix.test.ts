/**
 * A run started by one caller and approved by another: the approved call runs with the approving
 * caller's context, and the model steps after it are offered the tools the approving caller would get.
 * Each tool source below depends on the caller.
 */
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { Mastra } from '../../../mastra';
import { RequestContext } from '../../../request-context';
import { InMemoryStore } from '../../../storage';
import { createTool } from '../../../tools';
import { Agent } from '../../agent';
import type { ToolsetsInput } from '../../types';
import { DurableStepIds } from '../constants';
import { createDurableAgent } from '../create-durable-agent';
import { createEventedAgent } from '../create-evented-agent';
import { globalRunRegistry } from '../run-registry';

const usage = { inputTokens: 1, outputTokens: 1, totalTokens: 2 };

type Log = { offered: string[][]; ran: string[] };

/**
 * Records `id:caller` when run. A tool built for one caller and run for another records
 * `id:<caller> built for <builtFor>`, the way a real tool closes over its caller (an API client, a token).
 */
function ranAs(id: string, builtFor: string | undefined, context: any) {
  const who = context?.requestContext?.get('who');
  return builtFor === undefined || builtFor === who ? `${id}:${who}` : `${id}:${who} built for ${builtFor}`;
}

function makeMatrixTool(factory: typeof createTool, id: string, log: Log, requireApproval = false, builtFor?: string) {
  return factory({
    id,
    description: id,
    inputSchema: z.object({}),
    requireApproval,
    execute: async (_input, context) => {
      log.ran.push(ranAs(id, builtFor, context));
      return { ok: true };
    },
  });
}

function tool(id: string, log: Log, requireApproval = false, builtFor?: string) {
  return makeMatrixTool(createTool, id, log, requireApproval, builtFor);
}

function createModel(log: Log, callAfterApproval?: string) {
  return new MockLanguageModelV2({
    doStream: async ({ prompt, tools }) => {
      log.offered.push((tools ?? []).map(t => t.name).sort());
      const answers = prompt.filter(message => message.role === 'tool').length;
      // Optionally call a tool the model was not offered, once the approved call has answered.
      const parts =
        callAfterApproval && answers === 1
          ? [
              { type: 'tool-call', toolCallId: 'call-2', toolName: callAfterApproval, input: '{}' },
              { type: 'finish', finishReason: 'tool-calls', usage },
            ]
          : answers > 0
            ? [
                { type: 'text-start', id: 't' },
                { type: 'text-delta', id: 't', delta: 'done' },
                { type: 'text-end', id: 't' },
                { type: 'finish', finishReason: 'stop', usage },
              ]
            : [
                { type: 'tool-call', toolCallId: 'call-1', toolName: 'approve', input: '{}' },
                { type: 'finish', finishReason: 'tool-calls', usage },
              ];
      return {
        stream: convertArrayToReadableStream([{ type: 'stream-start', warnings: [] }, ...parts] as any[]),
        rawCall: { rawPrompt: null, rawSettings: {} },
      };
    },
  });
}

function createRuntime(
  engine: 'default' | 'evented',
  storage: InMemoryStore,
  log: Log,
  recovery = false,
  { withProcessor = true, callAfterApproval }: { withProcessor?: boolean; callAfterApproval?: string } = {},
) {
  const agent = new Agent({
    id: 'matrix-agent',
    name: 'matrix-agent',
    instructions: 'Use your tools.',
    model: createModel(log, callAfterApproval),
    tools: ({ requestContext }) => {
      const who = requestContext.get('who') as string;
      return {
        approve: tool('approve', log, true, who),
        secret: tool('secret', log, false, who),
        [`${who}_agent`]: tool(`${who}_agent`, log),
      };
    },
    defaultOptions: ({ requestContext }) => {
      const who = requestContext.get('who') as string;
      return { toolsets: { defaults: { [`${who}_default`]: tool(`${who}_default`, log) } } };
    },
    inputProcessors: withProcessor
      ? [
          {
            id: 'withhold-secret',
            processInputStep: ({ tools }: { tools?: Record<string, unknown> }) => {
              const { secret: _secret, ...rest } = tools ?? {};
              return { tools: rest };
            },
          },
        ]
      : [],
  });
  const durable =
    engine === 'evented'
      ? createEventedAgent({ agent, ...(recovery ? { durableRequestContextKeys: ['who'] } : {}) })
      : createDurableAgent({
          agent,
          ...(recovery ? { storageVersion: 1 as const, durableRequestContextKeys: ['who'] } : {}),
        });
  new Mastra({
    agents: { matrix: durable as any },
    storage,
    logger: false,
    ...(recovery ? { recovery: { durableAgents: 'auto' as const } } : {}),
  });
  return durable;
}

function caller(who: string) {
  const requestContext = new RequestContext();
  requestContext.set('who', who);
  return requestContext;
}

async function drain(stream: { fullStream: AsyncIterable<any> }) {
  for await (const _chunk of stream.fullStream) {
    // consume
  }
}

describe.each(['default', 'evented'] as const)('resume by another caller (%s)', engine => {
  it.each([
    ['same process', true],
    ['same process', false],
    ['fresh process', true],
    ['fresh process', false],
  ] as const)(
    '%s, resume passes toolsets=%s: later steps offer the approving caller tools',
    async (path, resumeToolsets) => {
      globalRunRegistry.clear();
      const storage = new InMemoryStore();
      const log: Log = { offered: [], ran: [] };
      // PF-1875 (PF-5928 decision, option a): cold recovery refuses agents with configured
      // processors because request-local processor state is not persisted. Exercise the processor
      // path on warm resume and the processor-free path on cold recovery (plus an explicit refusal
      // check below).
      const withProcessor = path === 'same process';
      const starter = createRuntime(engine, storage, log, false, { withProcessor });

      const memory = { thread: 'matrix-thread', resource: 'matrix-resource' };
      const stream = await starter.stream('Go', {
        memory,
        requestContext: caller('alice'),
        toolsets: { start: { alice_call: tool('alice_call', log) } },
      });
      let toolCallId: string | undefined;
      for await (const chunk of stream.fullStream as AsyncIterable<any>) {
        if (chunk.type === 'tool-call-approval') {
          toolCallId = chunk.payload.toolCallId;
          break;
        }
      }
      expect(toolCallId).toBeTruthy();
      const workflows = (await storage.getStore('workflows'))!;
      await vi.waitFor(async () => {
        const run = await workflows.getWorkflowRunById({
          runId: stream.runId,
          workflowName: DurableStepIds.AGENTIC_LOOP,
        });
        expect((run?.snapshot as any)?.status).toBe('suspended');
      });
      expect(log.offered).toEqual([
        ['alice_agent', 'alice_call', 'alice_default', 'approve', ...(withProcessor ? [] : ['secret'])],
      ]);

      if (path === 'same process') {
        const entry = globalRunRegistry.get(stream.runId)!;
        // Released Inngest adapters compare the tool objects by identity when refreshing a warm run.
        expect(entry.requestTools?.approve).toBe(entry.tools.approve);
        expect(entry.requestTools?.secret).toBeDefined();
        expect(entry.tools.secret).toBeUndefined();
      }

      let approver = starter;
      if (path === 'fresh process') {
        globalRunRegistry.clear();
        approver = createRuntime(engine, storage, log, false, { withProcessor });
        // Fork invariant (PF-7205 / DURABLE_AGENT_RESUME_TOOL_BINDING_MISMATCH): cold recovery in
        // a fresh process refuses to resume when the approving caller resolves a different tool
        // surface than the starting caller's persisted tool metadata (and rejects call-time
        // toolsets that died with the original process).
        await expect(
          approver.approveToolCall({
            runId: stream.runId,
            toolCallId: toolCallId!,
            memory,
            requestContext: caller('bob'),
            ...(resumeToolsets ? { toolsets: { resume: { bob_call: tool('bob_call', log) } } } : {}),
          }),
        ).rejects.toMatchObject({ id: 'DURABLE_AGENT_RESUME_TOOL_BINDING_MISMATCH' });
        expect(log.ran).toEqual([]);
        return;
      }
      await drain(
        await approver.approveToolCall({
          runId: stream.runId,
          toolCallId: toolCallId!,
          memory,
          requestContext: caller('bob'),
          ...(resumeToolsets ? { toolsets: { resume: { bob_call: tool('bob_call', log) } } } : {}),
        }),
      );

      // The approved call runs as bob. Later steps offer bob's agent and default tools and the resume's
      // own toolsets only; the starting call's toolsets are not carried over.
      expect(log.ran).toEqual(['approve:bob']);
      expect(log.offered[1]).toEqual([
        'approve',
        'bob_agent',
        ...(resumeToolsets ? ['bob_call'] : []),
        'bob_default',
        ...(withProcessor ? [] : ['secret']),
      ]);
    },
  );

  it('fresh process with configured processors refuses cold resume (PF-1875 / PF-5928)', async () => {
    globalRunRegistry.clear();
    const storage = new InMemoryStore();
    const log: Log = { offered: [], ran: [] };
    const starter = createRuntime(engine, storage, log, false, { withProcessor: true });
    const memory = { thread: 'matrix-thread', resource: 'matrix-resource' };
    const stream = await starter.stream('Go', { memory, requestContext: caller('alice') });
    let toolCallId: string | undefined;
    for await (const chunk of stream.fullStream as AsyncIterable<any>) {
      if (chunk.type === 'tool-call-approval') {
        toolCallId = chunk.payload.toolCallId;
        break;
      }
    }
    expect(toolCallId).toBeTruthy();
    const workflows = (await storage.getStore('workflows'))!;
    await vi.waitFor(async () => {
      const run = await workflows.getWorkflowRunById({
        runId: stream.runId,
        workflowName: DurableStepIds.AGENTIC_LOOP,
      });
      expect((run?.snapshot as any)?.status).toBe('suspended');
    });

    globalRunRegistry.clear();
    const approver = createRuntime(engine, storage, log, false, { withProcessor: true });
    await expect(
      approver.approveToolCall({
        runId: stream.runId,
        toolCallId: toolCallId!,
        memory,
        requestContext: caller('bob'),
      }),
    ).rejects.toMatchObject({ id: 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE' });
    expect(log.ran).toEqual([]);
  });

  it.each([true, false])(
    'same process, processors=%s: a later step cannot call a tool only the earlier caller was given',
    async withProcessor => {
      globalRunRegistry.clear();
      const storage = new InMemoryStore();
      const log: Log = { offered: [], ran: [] };
      const agent = createRuntime(engine, storage, log, false, { withProcessor, callAfterApproval: 'alice_agent' });

      const stream = await agent.stream('Go', { requestContext: caller('alice') });
      let toolCallId: string | undefined;
      for await (const chunk of stream.fullStream as AsyncIterable<any>) {
        if (chunk.type === 'tool-call-approval') {
          toolCallId = chunk.payload.toolCallId;
          break;
        }
      }
      expect(toolCallId).toBeTruthy();

      const errors: string[] = [];
      const resumed = await agent.approveToolCall({
        runId: stream.runId,
        toolCallId: toolCallId!,
        requestContext: caller('bob'),
      });
      for await (const chunk of resumed.fullStream as AsyncIterable<any>) {
        if (chunk.type === 'tool-error') errors.push(String(chunk.payload?.error?.message ?? chunk.payload?.error));
      }

      // Without the processor, nothing withholds `secret`.
      expect(log.offered[1]).toEqual(['approve', 'bob_agent', 'bob_default', ...(withProcessor ? [] : ['secret'])]);
      expect(log.ran).toEqual(['approve:bob']);
      expect(errors.join('\n')).toContain('alice_agent');
    },
  );

  it('same process, resume passes nothing: later steps drop the starting call toolsets', async () => {
    globalRunRegistry.clear();
    const storage = new InMemoryStore();
    const log: Log = { offered: [], ran: [] };
    const agent = createRuntime(engine, storage, log);

    const stream = await agent.stream('Go', {
      requestContext: caller('alice'),
      toolsets: { start: { alice_call: tool('alice_call', log) } },
    });
    let toolCallId: string | undefined;
    for await (const chunk of stream.fullStream as AsyncIterable<any>) {
      if (chunk.type === 'tool-call-approval') {
        toolCallId = chunk.payload.toolCallId;
        break;
      }
    }
    expect(toolCallId).toBeTruthy();

    await drain(await agent.approveToolCall({ runId: stream.runId, toolCallId: toolCallId! }));

    expect(log.offered[1]).toEqual(['alice_agent', 'alice_default', 'approve']);
  });

  it('same process, resume passes only toolsets: later steps offer the resume toolsets', async () => {
    globalRunRegistry.clear();
    const storage = new InMemoryStore();
    const log: Log = { offered: [], ran: [] };
    const agent = createRuntime(engine, storage, log);

    const stream = await agent.stream('Go', {
      requestContext: caller('alice'),
      toolsets: { start: { alice_call: tool('alice_call', log) } },
    });
    let toolCallId: string | undefined;
    for await (const chunk of stream.fullStream as AsyncIterable<any>) {
      if (chunk.type === 'tool-call-approval') {
        toolCallId = chunk.payload.toolCallId;
        break;
      }
    }
    expect(toolCallId).toBeTruthy();

    // The same caller passes new toolsets without a new request context.
    await drain(
      await agent.approveToolCall({
        runId: stream.runId,
        toolCallId: toolCallId!,
        toolsets: { resume: { alice_more: tool('alice_more', log) } },
      }),
    );

    expect(log.offered[1]).toEqual(['alice_agent', 'alice_default', 'alice_more', 'approve']);
  });
});

describe('crash recovery, then resume by another caller', () => {
  it.each([
    { crash: 'before the model step', resumeToolsets: true },
    { crash: 'before the model step', resumeToolsets: false },
    { crash: 'after the model step', resumeToolsets: false },
  ])('crash $crash, resume passes toolsets=$resumeToolsets', async ({ crash, resumeToolsets }) => {
    globalRunRegistry.clear();
    const log: Log = { offered: [], ran: [] };
    const original = new InMemoryStore();
    const workflows = (await original.getStore('workflows'))!;
    const rows = new Map<string, any>();
    let crashRows: any[] | undefined;
    let suspended = false;
    const recordWrite = (args: { workflowName: string; runId: string; resourceId?: string; snapshot: any }) => {
      if (args.snapshot.status === 'suspended') suspended = true;
      if (!suspended) {
        rows.set(`${args.workflowName}:${args.runId}`, {
          workflowName: args.workflowName,
          runId: args.runId,
          ...(args.resourceId === undefined ? {} : { resourceId: args.resourceId }),
          snapshot: structuredClone(args.snapshot),
        });
      }
      // Before the model step: the first checkpoint of the inner execution. After it: the last
      // checkpoint before the run suspends, so recovery resumes at the tool call.
      if (
        (crash === 'after the model step' ? !suspended : !crashRows) &&
        args.workflowName === DurableStepIds.AGENTIC_EXECUTION
      ) {
        crashRows = [...rows.values()].map(row => structuredClone(row));
      }
    };
    const persist = workflows.persistWorkflowSnapshot.bind(workflows);
    workflows.persistWorkflowSnapshot = async args => {
      recordWrite(args);
      return persist(args);
    };
    const createIfAbsent = workflows.createWorkflowSnapshotIfAbsent.bind(workflows);
    workflows.createWorkflowSnapshotIfAbsent = async args => {
      const outcome = await createIfAbsent(args);
      if (outcome.status === 'created') recordWrite(args);
      return outcome;
    };
    const persistStepUpdate = workflows.persistWorkflowStepUpdate.bind(workflows);
    workflows.persistWorkflowStepUpdate = async args => {
      const outcome = await persistStepUpdate(args);
      if (outcome.status === 'persisted') recordWrite(args);
      return outcome;
    };
    const admitNested = workflows.admitWorkflowNestedRun.bind(workflows);
    workflows.admitWorkflowNestedRun = async args => {
      const outcome = await admitNested(args);
      if (outcome.status === 'admitted' || outcome.status === 'already_admitted') {
        const parentRow = await workflows.getWorkflowRunById({ workflowName: args.workflowName, runId: args.runId });
        if (parentRow) {
          recordWrite({
            workflowName: args.workflowName,
            runId: args.runId,
            resourceId: parentRow.resourceId,
            snapshot: parentRow.snapshot,
          });
        }
        const childRow = await workflows.getWorkflowRunById({
          workflowName: args.nestedWorkflowName,
          runId: args.nestedRunId,
        });
        if (childRow) {
          recordWrite({
            workflowName: args.nestedWorkflowName,
            runId: args.nestedRunId,
            resourceId: childRow.resourceId,
            snapshot: childRow.snapshot,
          });
        }
      }
      return outcome;
    };
    const starter = createRuntime('default', original, log, true, { withProcessor: false });
    const memory = { thread: 'matrix-crash-thread', resource: 'matrix-crash-resource' };
    // No call-time toolsets: recovery refuses runs started with them (#25860).
    const stream = await starter.stream('Go', { memory, requestContext: caller('alice') });
    for await (const chunk of stream.fullStream as AsyncIterable<any>) {
      if (chunk.type === 'tool-call-approval') break;
    }
    expect(crashRows?.length).toBeGreaterThan(0);

    // The crashed process is gone; a new one (its own module graph) recovers from what it left.
    log.offered = [];
    vi.resetModules();
    const [
      { Mastra: M },
      { InMemoryStore: Store },
      { Agent: A },
      { createDurableAgent: durableFor },
      { createTool: makeTool },
      { RequestContext: RC },
    ] = await Promise.all([
      import('../../../mastra'),
      import('../../../storage'),
      import('../../agent'),
      import('../create-durable-agent'),
      import('../../../tools'),
      import('../../../request-context'),
    ]);
    const freshTool = (id: string, requireApproval = false, builtFor?: string) =>
      makeMatrixTool(makeTool, id, log, requireApproval, builtFor);
    const recoveringAgent = new A({
      id: 'matrix-agent',
      name: 'matrix-agent',
      instructions: 'Use your tools.',
      model: createModel(log),
      tools: ({ requestContext }: any) => {
        const who = requestContext.get('who') as string;
        return {
          approve: freshTool('approve', true, who),
          secret: freshTool('secret', false, who),
          [`${who}_agent`]: freshTool(`${who}_agent`),
        };
      },
      defaultOptions: ({ requestContext }: any) => {
        const who = requestContext.get('who') as string;
        return { toolsets: { defaults: { [`${who}_default`]: freshTool(`${who}_default`) } } };
      },
      // PF-1875 (PF-5928): cold crash recovery refuses configured inputProcessors.
      inputProcessors: [],
    });
    const recovering = durableFor({
      agent: recoveringAgent,
      storageVersion: 1,
      durableRequestContextKeys: ['who'],
    });
    const storage = new Store();
    new M({ agents: { matrix: recovering as any }, storage, logger: false, recovery: { durableAgents: 'auto' } });
    const recoveredWorkflows = (await storage.getStore('workflows'))!;
    for (const row of crashRows!) await recoveredWorkflows.persistWorkflowSnapshot(row);
    let toolCallId: string | undefined;
    for await (const chunk of (await recovering.recover(stream.runId)).fullStream as AsyncIterable<any>) {
      if (chunk.type === 'tool-call-approval') {
        toolCallId = chunk.payload.toolCallId;
        break;
      }
    }
    expect(toolCallId).toBeTruthy();
    await vi.waitFor(async () => {
      const run = await recoveredWorkflows.getWorkflowRunById({
        runId: stream.runId,
        workflowName: DurableStepIds.AGENTIC_LOOP,
      });
      expect((run?.snapshot as any)?.status).toBe('suspended');
    });
    if (crash === 'before the model step') {
      expect(log.offered[0]).toEqual(['alice_agent', 'alice_default', 'approve', 'secret']);
    }

    const bob = new RC();
    bob.set('who', 'bob');
    await drain(
      await recovering.approveToolCall({
        runId: stream.runId,
        toolCallId: toolCallId!,
        memory,
        requestContext: bob,
        ...(resumeToolsets ? { toolsets: { resume: { bob_call: freshTool('bob_call') } } } : {}),
      }),
    );
    expect(log.ran).toEqual(['approve:bob']);
    // Recovered at the tool call, the next step rebuilds from the saved snapshot, whose ordinary
    // values (like `who` here, unlike the signed-in user) are the starting caller's. Tracked on COR-1660.
    if (crash === 'after the model step') return;
    expect(log.offered.at(-1)).toEqual([
      'approve',
      'bob_agent',
      ...(resumeToolsets ? ['bob_call'] : []),
      'bob_default',
      'secret',
    ]);
  });
});

describe('approving a call to a tool only the starting caller has', () => {
  function adminModel(toolName = 'alice_admin') {
    return new MockLanguageModelV2({
      doStream: async ({ prompt }) => {
        const answered = prompt.some(message => message.role === 'tool');
        const parts = answered
          ? [
              { type: 'text-start', id: 't' },
              { type: 'text-delta', id: 't', delta: 'done' },
              { type: 'text-end', id: 't' },
              { type: 'finish', finishReason: 'stop', usage },
            ]
          : [
              { type: 'tool-call', toolCallId: 'call-1', toolName, input: '{}' },
              { type: 'finish', finishReason: 'tool-calls', usage },
            ];
        return {
          stream: convertArrayToReadableStream([{ type: 'stream-start', warnings: [] }, ...parts] as any[]),
          rawCall: { rawPrompt: null, rawSettings: {} },
        };
      },
    });
  }

  function adminRuntime(engine: 'plain' | 'default' | 'evented', storage: InMemoryStore, log: Log, pending?: string) {
    const agent = new Agent({
      id: 'admin-agent',
      name: 'admin-agent',
      instructions: 'Use your tools.',
      model: adminModel(pending),
      tools: ({ requestContext }) =>
        requestContext.get('who') === 'alice'
          ? { alice_admin: tool('alice_admin', log, true) }
          : { bob_tool: tool('bob_tool', log) },
    });
    const runtime =
      engine === 'plain' ? agent : engine === 'evented' ? createEventedAgent({ agent }) : createDurableAgent({ agent });
    new Mastra({ agents: { admin: runtime as any }, storage, logger: false });
    return runtime;
  }

  async function startThenApprove(
    engine: 'plain' | 'default' | 'evented',
    path: 'same process' | 'fresh process',
    {
      pending,
      startToolsets,
      resumeToolsets,
    }: {
      pending?: string;
      startToolsets?: (log: Log) => ToolsetsInput;
      resumeToolsets?: (log: Log) => ToolsetsInput;
    } = {},
  ) {
    globalRunRegistry.clear();
    const storage = new InMemoryStore();
    const log: Log = { offered: [], ran: [] };
    const starter = adminRuntime(engine, storage, log, pending) as Agent;
    const memory = { thread: 'admin-thread', resource: 'admin-resource' };
    const stream = await starter.stream('Go', {
      memory,
      requestContext: caller('alice'),
      toolsets: startToolsets?.(log),
    });
    let toolCallId: string | undefined;
    for await (const chunk of stream.fullStream as AsyncIterable<any>) {
      if (chunk.type === 'tool-call-approval') {
        toolCallId = chunk.payload.toolCallId;
        break;
      }
    }
    expect(toolCallId).toBeTruthy();
    const workflows = (await storage.getStore('workflows'))!;
    await vi.waitFor(async () => {
      const runs = await Promise.all(
        ['agentic-loop', DurableStepIds.AGENTIC_LOOP].map(workflowName =>
          workflows.getWorkflowRunById({ runId: stream.runId, workflowName }),
        ),
      );
      expect(runs.some(run => (run?.snapshot as any)?.status === 'suspended')).toBe(true);
    });

    let approver = starter;
    if (path === 'fresh process') {
      globalRunRegistry.clear();
      approver = adminRuntime(engine, storage, log, pending) as Agent;
    }
    const errors: string[] = [];
    let resumeRejection: unknown;
    try {
      for await (const chunk of (
        await approver.approveToolCall({
          runId: stream.runId,
          toolCallId: toolCallId!,
          memory,
          requestContext: caller('bob'),
          toolsets: resumeToolsets?.(log),
        })
      ).fullStream as AsyncIterable<any>) {
        if (chunk.type === 'tool-error') errors.push(String(chunk.payload?.error?.message ?? chunk.payload?.error));
      }
    } catch (error) {
      resumeRejection = error;
    }

    return { log, errors, resumeRejection };
  }

  it.each([
    ['plain', 'same process'],
    ['plain', 'fresh process'],
    ['default', 'same process'],
    ['default', 'fresh process'],
    ['evented', 'same process'],
    ['evented', 'fresh process'],
  ] as const)('%s, %s: the call fails instead of running as the starting caller', async (engine, path) => {
    const { log, errors, resumeRejection } = await startThenApprove(engine, path);
    expect(log.ran).toEqual([]);
    if (engine !== 'plain' && path === 'fresh process') {
      // Fork cold-resume fails closed before re-entering the workflow when the approving caller
      // does not have the pending tool (`DURABLE_AGENT_RESUME_TOOL_NOT_FOUND`).
      expect(resumeRejection).toMatchObject({ id: 'DURABLE_AGENT_RESUME_TOOL_NOT_FOUND' });
      return;
    }
    expect(resumeRejection).toBeUndefined();
    expect(errors.join('\n')).toContain('alice_admin');
  });

  // A call-time toolset exists only in the code that passed it, so a resume cannot rebuild the starting
  // call's for the approver. The pending call fails unless the resume passes the toolset again.
  it.each([
    ['plain', 'same process'],
    ['plain', 'fresh process'],
    ['default', 'same process'],
    ['default', 'fresh process'],
    ['evented', 'same process'],
    ['evented', 'fresh process'],
  ] as const)('%s, %s: a pending call-time toolset call fails unless the resume passes it', async (engine, path) => {
    const startToolsets = (log: Log) => ({ start: { start_call: tool('start_call', log, true, 'alice') } });
    const without = await startThenApprove(engine, path, { pending: 'start_call', startToolsets });
    expect(without.log.ran).toEqual([]);
    if (engine !== 'plain' && path === 'fresh process') {
      expect(without.resumeRejection).toMatchObject({ id: 'DURABLE_AGENT_RESUME_TOOL_NOT_FOUND' });
    } else {
      expect(without.resumeRejection).toBeUndefined();
      expect(without.errors.join('\n')).toContain('start_call');
    }

    const withToolsets = await startThenApprove(engine, path, {
      pending: 'start_call',
      startToolsets,
      resumeToolsets: log => ({ start: { start_call: tool('start_call', log, true, 'bob') } }),
    });
    if (engine !== 'plain' && path === 'fresh process') {
      // Fork invariant: call-time toolsets are excluded from cold recovery in a fresh process
      // (`DURABLE_AGENT_RESUME_TOOL_NOT_FOUND` / `DURABLE_AGENT_RESUME_TOOL_BINDING_MISMATCH`).
      expect(withToolsets.resumeRejection).toMatchObject({ id: 'DURABLE_AGENT_RESUME_TOOL_NOT_FOUND' });
      expect(withToolsets.log.ran).toEqual([]);
      return;
    }
    expect(withToolsets.resumeRejection).toBeUndefined();
    expect(withToolsets.errors).toEqual([]);
    expect(withToolsets.log.ran).toEqual(['start_call:bob']);
  });
});

describe.each(['default', 'evented'] as const)('a rejected same-process resume (%s)', engine => {
  it.each(['tool build', 'resume setup'] as const)(
    'preserves the parked call after a failure during %s',
    async failure => {
      globalRunRegistry.clear();
      const log: Log = { offered: [], ran: [] };
      const storage = new InMemoryStore();
      const agent = new Agent({
        id: 'matrix-agent',
        name: 'matrix-agent',
        instructions: 'Use your tools.',
        model: createModel(log),
        tools: ({ requestContext }) => {
          const who = requestContext.get('who') as string;
          if (who === 'unbuildable') throw new Error('tools unavailable');
          if (who === 'no-tool') {
            // Fail the next storage lookup after this caller's empty tool build.
            vi.spyOn(storage, 'getStore').mockRejectedValueOnce(new Error('storage unavailable'));
            return {};
          }
          return { approve: tool('approve', log, true, who) };
        },
      });
      const durable = engine === 'evented' ? createEventedAgent({ agent }) : createDurableAgent({ agent });
      new Mastra({ agents: { matrix: durable as any }, storage, logger: false });

      const stream = await durable.stream('Go', { requestContext: caller('alice') });
      let toolCallId: string | undefined;
      for await (const chunk of stream.fullStream as AsyncIterable<any>) {
        if (chunk.type === 'tool-call-approval') {
          toolCallId = chunk.payload.toolCallId;
          break;
        }
      }
      const workflows = (await storage.getStore('workflows'))!;
      await vi.waitFor(async () => {
        const run = await workflows.getWorkflowRunById({
          runId: stream.runId,
          workflowName: DurableStepIds.AGENTIC_LOOP,
        });
        expect((run?.snapshot as any)?.status).toBe('suspended');
      });

      const buildFailed = failure === 'tool build';
      await expect(
        durable.approveToolCall({
          runId: stream.runId,
          toolCallId: toolCallId!,
          requestContext: caller(buildFailed ? 'unbuildable' : 'no-tool'),
        }),
      ).rejects.toThrow(buildFailed ? 'tools unavailable' : 'storage unavailable');

      expect(log.ran).toEqual([]);

      await drain(
        await durable.approveToolCall({
          runId: stream.runId,
          toolCallId: toolCallId!,
          requestContext: buildFailed ? undefined : caller('bob'),
        }),
      );
      expect(log.ran).toEqual([buildFailed ? 'approve:alice' : 'approve:bob']);
    },
  );

  it('does not leak mutations into the parked requestContext when a tool resolver mutates and throws without an explicit resume context', async () => {
    globalRunRegistry.clear();
    const log: Log = { offered: [], ran: [] };
    const storage = new InMemoryStore();
    let failOnce = false;
    const seenTaints: unknown[] = [];
    const agent = new Agent({
      id: 'matrix-mutating-agent',
      name: 'matrix-mutating-agent',
      instructions: 'Use your tools.',
      model: createModel(log),
      tools: ({ requestContext }) => {
        seenTaints.push(requestContext.get('tainted'));
        if (failOnce) {
          failOnce = false;
          requestContext.set('tainted', 'leaked-from-failed-resume');
          requestContext.set('who', 'corrupted-caller');
          throw new Error('mutating tool build failed');
        }
        const who = requestContext.get('who') as string;
        return { approve: tool('approve', log, true, who) };
      },
    });
    const durable = engine === 'evented' ? createEventedAgent({ agent }) : createDurableAgent({ agent });
    new Mastra({ agents: { matrix: durable as any }, storage, logger: false });

    const stream = await durable.stream('Go', { requestContext: caller('alice') });
    let toolCallId: string | undefined;
    for await (const chunk of stream.fullStream as AsyncIterable<any>) {
      if (chunk.type === 'tool-call-approval') {
        toolCallId = chunk.payload.toolCallId;
        break;
      }
    }
    const workflows = (await storage.getStore('workflows'))!;
    await vi.waitFor(async () => {
      const run = await workflows.getWorkflowRunById({
        runId: stream.runId,
        workflowName: DurableStepIds.AGENTIC_LOOP,
      });
      expect((run?.snapshot as any)?.status).toBe('suspended');
    });

    // Omit options.requestContext so resume falls back to the parked context copy.
    failOnce = true;
    await expect(
      durable.approveToolCall({
        runId: stream.runId,
        toolCallId: toolCallId!,
      }),
    ).rejects.toThrow('mutating tool build failed');

    // Retry without explicit requestContext: parked context must remain untainted.
    await drain(
      await durable.approveToolCall({
        runId: stream.runId,
        toolCallId: toolCallId!,
      }),
    );
    expect(seenTaints).toEqual([undefined, undefined, undefined]);
    expect(log.ran).toEqual(['approve:alice']);
  });
});
