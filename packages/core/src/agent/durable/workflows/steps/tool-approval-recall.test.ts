/**
 * Reproduction for issue #17218 on the DURABLE agent engine.
 *
 * The durable loop keeps its own copy of the tool-call + mapping steps. Before this fix
 * they had the same write-path gap as the non-durable loop: a declined approval was
 * persisted as a plain successful `result` string (no `output-denied`, no `approval`),
 * and an approval dropped the `approval` field — so neither round-tripped on recall.
 *
 * These tests pin the two changed steps directly (deterministic, no workflow engine):
 *   - createDurableToolCallStep: a decline returns `approval { approved: false }` and NO
 *     `result`; an approve returns the tool result tagged with `approval { approved: true }`.
 *   - createDurableLLMMappingStep: a declined tool result persists as `output-denied` with
 *     `approval`; an approved one persists as `result` carrying `approval` — and both
 *     round-trip to the expected AI SDK v6 UI parts.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { Mastra } from '../../../../mastra';
import { PUBSUB_SYMBOL } from '../../../../workflows/constants';
import type { MastraDBMessage } from '../../../message-list';
import { MessageList } from '../../../message-list';
import { SaveQueueManager } from '../../../save-queue';
import { createToolCallIdentityDigest } from '../../../tool-call-identity';
import { ensureRemoteAbortListener } from '../../abort-transport';
import { globalRunRegistry } from '../../run-registry';
import {
  rebuildRunToolsFromMastra,
  resolveRuntimeDependencies,
  toolApprovalRequirement,
} from '../../utils/resolve-runtime';
import { createDurableLLMMappingStep } from './llm-mapping';
import { createDurableToolCallStep } from './tool-call';

vi.mock('../../../../workflows', () => ({
  createStep: (config: unknown) => config,
}));

// Upstream's tool-call step also reads the run deadline from this module; keep the real reader.
vi.mock('../../abort-transport', async () => ({
  ensureRemoteAbortListener: vi.fn().mockResolvedValue(undefined),
  readRunDeadline: (await vi.importActual<typeof import('../../abort-transport')>('../../abort-transport'))
    .readRunDeadline,
}));

vi.mock('../../utils/resolve-runtime', async () => ({
  restoreRequestContext: (
    await vi.importActual<typeof import('../../utils/resolve-runtime')>('../../utils/resolve-runtime')
  ).restoreRequestContext,
  resolveTool: vi.fn(),
  rebuildRunToolsFromMastra: vi.fn().mockResolvedValue({ tools: {} }),
  resolveRuntimeDependencies: vi.fn(),
  toolApprovalRequirement: vi.fn().mockResolvedValue({ required: true, reasons: ['tool-config'] }),
  restoreWorkerApprovalPolicy: (
    await vi.importActual<typeof import('../../utils/resolve-runtime')>('../../utils/resolve-runtime')
  ).restoreWorkerApprovalPolicy,
}));

vi.mock('../../stream-adapter', () => ({
  emitChunkEvent: vi.fn().mockResolvedValue(undefined),
  emitSuspendedEvent: vi.fn().mockResolvedValue(undefined),
}));

vi.mock('../../../../background-tasks/create', () => ({
  createBackgroundTask: vi.fn(),
}));

// Upstream's tool-call step sanitizes arguments through this module (#31614); keep the real helper.
vi.mock('../../../../background-tasks/resolve-config', async () => ({
  resolveBackgroundConfig: vi.fn(),
  sanitizeToolArguments: (
    await vi.importActual<typeof import('../../../../background-tasks/resolve-config')>(
      '../../../../background-tasks/resolve-config',
    )
  ).sanitizeToolArguments,
}));

const { createBackgroundTask } = await import('../../../../background-tasks/create');
const { resolveBackgroundConfig } = await import('../../../../background-tasks/resolve-config');

const RUN_ID = 'run-approval-1';
const RUNTIME_BINDING_ID = 'binding-approval-1';
const AGENT_ID = 'agent-1';
const TOOL_NAME = 'findUserTool';
const TOOL_CALL_ID = 'call-1';
const FRESH_TOOL_CALL_ID = 'call-2';
const SUSPENDED_RUN_ID = 'run-suspended-1';
const THREAD_ID = 'thread-1';
const RESOURCE_ID = 'user-1';
const DECLINE_REASON = 'Tool call was not approved by the user';
const TOOL_ARGS = { name: 'Dero Israel' };
const TOOL_RESULT = { name: 'Dero Israel', email: 'dero@mail.com' };

function mockPubsub() {
  return { publish: vi.fn(), subscribe: vi.fn(), unsubscribe: vi.fn(), flush: vi.fn() };
}

function makeInitData() {
  return {
    runId: RUN_ID,
    runtimeBindingId: RUNTIME_BINDING_ID,
    agentId: AGENT_ID,
    options: { requireToolApproval: true },
    state: { threadId: THREAD_ID, resourceId: RESOURCE_ID, memoryConfig: undefined, threadExists: true },
  };
}

function setupRegistry(execute: (...args: any[]) => any, messageList?: MessageList) {
  globalRunRegistry.set(RUN_ID, {
    runtimeBindingId: RUNTIME_BINDING_ID,
    tools: { [TOOL_NAME]: { execute } },
    requireToolApproval: true,
    model: {} as any,
    ...(messageList ? { messageList } : {}),
  } as any);
}

function seedPendingApprovalMessageList(overrides: Record<string, unknown> = {}) {
  const messageList = new MessageList({ threadId: THREAD_ID, resourceId: RESOURCE_ID });
  messageList.add(
    {
      id: 'msg-pending-approval',
      role: 'assistant',
      content: {
        format: 2,
        parts: [
          {
            type: 'tool-invocation',
            toolInvocation: { state: 'call', toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS },
          },
        ],
        metadata: {
          pendingToolApprovals: {
            [TOOL_CALL_ID]: {
              version: 1,
              originRunId: SUSPENDED_RUN_ID,
              runId: SUSPENDED_RUN_ID,
              iterationCount: 0,
              stepId: 'durable-tool-call',
              type: 'approval',
              approvalSource: 'tool-gate',
              toolCallId: TOOL_CALL_ID,
              toolName: TOOL_NAME,
              args: TOOL_ARGS,
              identityDigest: createToolCallIdentityDigest({
                toolCallId: TOOL_CALL_ID,
                toolName: TOOL_NAME,
                args: TOOL_ARGS,
              }),
              ...overrides,
            },
          },
        },
      },
      createdAt: new Date(),
    },
    'response',
  );
  return messageList;
}

function makeSuspendEnvelope(overrides: Record<string, unknown> = {}) {
  return {
    version: 1,
    type: 'approval',
    approvalSource: 'tool-gate',
    runId: RUN_ID,
    iterationCount: 0,
    stepId: 'durable-tool-call',
    toolCallId: TOOL_CALL_ID,
    toolName: TOOL_NAME,
    args: TOOL_ARGS,
    identityDigest: createToolCallIdentityDigest({
      toolCallId: TOOL_CALL_ID,
      toolName: TOOL_NAME,
      args: TOOL_ARGS,
    }),
    ...overrides,
  };
}

function runToolCallStep(
  resumeData: unknown,
  suspendData: unknown = makeSuspendEnvelope(),
  suspend: ReturnType<typeof vi.fn> = vi.fn(),
  pubsub = mockPubsub(),
) {
  const step = createDurableToolCallStep();
  return (step as any).execute({
    getState: async () => ({}),
    inputData: { toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS },
    mastra: { getLogger: () => undefined },
    suspend,
    resumeData,
    suspendData,
    requestContext: new Map(),
    getInitData: () => makeInitData(),
    [PUBSUB_SYMBOL]: pubsub,
  });
}

function runFreshTurnToolCallStep(argsOverrides: Record<string, unknown> = {}) {
  const step = createDurableToolCallStep();
  return (step as any).execute({
    getState: async () => ({}),
    inputData: {
      toolCallId: FRESH_TOOL_CALL_ID,
      toolName: TOOL_NAME,
      args: {
        ...TOOL_ARGS,
        resumeData: { approved: true },
        suspendedToolCallId: TOOL_CALL_ID,
        suspendedToolRunId: SUSPENDED_RUN_ID,
        ...argsOverrides,
      },
    },
    mastra: { getLogger: () => undefined },
    suspend: vi.fn(),
    resumeData: undefined,
    suspendData: undefined,
    requestContext: new Map(),
    getInitData: () => makeInitData(),
    [PUBSUB_SYMBOL]: mockPubsub(),
  });
}

/**
 * Seed a message list with a pending tool-call (state 'call') exactly like the durable
 * LLM execution step does, so the mapping step's updateToolInvocation can resolve it.
 */
function seedMessageListState() {
  const messageList = new MessageList({ threadId: THREAD_ID, resourceId: RESOURCE_ID });
  const assistantMessage: MastraDBMessage = {
    id: 'msg-1',
    role: 'assistant',
    content: {
      format: 2,
      parts: [
        {
          type: 'tool-invocation',
          toolInvocation: { state: 'call', toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS },
        },
      ],
    },
    createdAt: new Date(),
  };
  messageList.add(assistantMessage, 'response');
  return messageList.serialize();
}

function seedFreshResumeMessageListState() {
  const messageList = new MessageList({ threadId: THREAD_ID, resourceId: RESOURCE_ID });
  messageList.add(
    {
      id: 'msg-resume-calls',
      role: 'assistant',
      content: {
        format: 2,
        parts: [
          {
            type: 'tool-invocation',
            toolInvocation: { state: 'call', toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS },
          },
          {
            type: 'tool-invocation',
            toolInvocation: { state: 'call', toolCallId: FRESH_TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS },
          },
        ],
      },
      createdAt: new Date(),
    },
    'response',
  );
  return messageList.serialize();
}

async function runMappingStep(toolResults: unknown[], messageListState = seedMessageListState()) {
  // The mapping step now resolves tools through the run-scoped binding so it
  // can recover safely in another process. Mirror the workflow fixture by
  // registering that binding and exposing the durable init data to the step.
  setupRegistry(vi.fn());
  const step = createDurableLLMMappingStep();
  const output = await (step as any).execute({
    getState: async () => ({}),
    inputData: {
      llmOutput: {
        messageListState,
        stepResult: {
          isContinued: true,
          reason: 'tool-calls',
          totalUsage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
        },
        text: '',
        toolCalls: [],
      },
      toolResults,
      runId: RUN_ID,
      agentId: AGENT_ID,
      messageId: 'msg-1',
      state: { threadId: THREAD_ID, resourceId: RESOURCE_ID, threadExists: true },
    },
    mastra: { getLogger: () => undefined },
    requestContext: new Map(),
    getInitData: () => makeInitData(),
  });

  const recalled = new MessageList({ threadId: THREAD_ID, resourceId: RESOURCE_ID });
  recalled.deserialize(output.messageListState);

  const storedPart = recalled.get.all
    .db()
    .flatMap((m: MastraDBMessage) => m.content.parts ?? [])
    .find((p: any) => p.type === 'tool-invocation' && p.toolInvocation?.toolCallId === TOOL_CALL_ID) as any;
  const stored = storedPart?.toolInvocation as Record<string, any> | undefined;

  const v6 = recalled.get.all.aiV6
    .ui()
    .flatMap(m => m.parts)
    .find((p: any) => 'toolCallId' in p && p.toolCallId === TOOL_CALL_ID) as Record<string, any> | undefined;

  return { stored, v6, recalled };
}

afterEach(() => {
  if (globalRunRegistry.has(RUN_ID)) {
    globalRunRegistry.delete(RUN_ID);
  }
  vi.clearAllMocks();
});

describe('cold-worker durable approval resume', () => {
  it.each([TOOL_NAME, 'agent-worker'])(
    'restores cold-worker context for %s without persisting the copied transcript',
    async toolName => {
      const messageList = new MessageList({ threadId: THREAD_ID, resourceId: RESOURCE_ID });
      messageList.add('Original parent request', 'input');
      messageList.add(
        {
          id: 'parent-assistant',
          role: 'assistant',
          createdAt: new Date(),
          content: {
            format: 2,
            parts: ['call-1', 'call-2'].map(toolCallId => ({
              type: 'tool-invocation' as const,
              toolInvocation: { state: 'call' as const, toolCallId, toolName, args: TOOL_ARGS },
            })),
          },
        },
        'response',
      );
      const messageListState = messageList.serialize();
      const memory = {
        recall: vi.fn(async () => ({ messages: structuredClone(messageList.get.all.db()) })),
        saveMessages: vi.fn().mockResolvedValue([]),
      };
      const saveQueueManager = new SaveQueueManager({ memory: memory as any });
      const execute = vi.fn(async (_args, context) => {
        expect(JSON.stringify(context.messages)).toContain('Original parent request');
        await context.suspend({}, { requireToolApproval: true });
      });
      expect(globalRunRegistry.has(RUN_ID)).toBe(false);
      for (const toolCallId of ['call-1', 'call-2']) {
        vi.mocked(rebuildRunToolsFromMastra).mockResolvedValueOnce({
          tools: { [toolName]: { execute } },
          memory,
          saveQueueManager,
        } as any);
        const suspend = vi.fn().mockResolvedValue('suspended');
        await (createDurableToolCallStep() as any).execute({
          inputData: { toolCallId, toolName, args: TOOL_ARGS },
          mastra: new Mastra({ logger: false }),
          suspend,
          resumeData: { approved: true },
          // Fork (PF-1703): a resume must present the exact persisted envelope.
          suspendData: {
            version: 1,
            type: 'approval',
            approvalSource: 'tool-gate',
            runId: RUN_ID,
            iterationCount: 0,
            stepId: 'durable-tool-call',
            toolCallId,
            toolName,
            args: TOOL_ARGS,
            identityDigest: createToolCallIdentityDigest({ toolCallId, toolName, args: TOOL_ARGS }),
          },
          requestContext: new Map(),
          getInitData: () => makeInitData(),
          getState: async () => ({ messageListState }),
          getStepResultAsync: async () => undefined,
          [PUBSUB_SYMBOL]: mockPubsub(),
        });
        expect(suspend).toHaveBeenCalledTimes(1);
      }

      expect(execute).toHaveBeenCalledTimes(2);
      // A worker without a registry list persists the new approval through the
      // recalled history (#28050); only that assistant message is written, never
      // the copied replay transcript.
      const saved = memory.saveMessages.mock.calls.flatMap(([{ messages }]) => messages as MastraDBMessage[]);
      expect(saved.map(m => m.role)).toEqual(['assistant', 'assistant']);
      expect(saved.map(m => Object.keys((m.content.metadata as any)?.pendingToolApprovals ?? {}))).toEqual([
        ['call-1'],
        ['call-2'],
      ]);
      // The tool reads the run's conversation from the replayed transcript.
      const conversation = messageList.get.all.db().map(m => m.id);
      for (const [, context] of execute.mock.calls) {
        expect(context.getMessages().map((m: MastraDBMessage) => m.id)).toEqual(conversation);
      }
      expect(globalRunRegistry.has(RUN_ID)).toBe(false);
      expect(messageList.serialize()).toEqual(messageListState);
    },
  );
});

describe('cross-process durable step handoff', () => {
  it('installs the replayed abort listener before a tool-call step uses the run registry', async () => {
    const pubsub = mockPubsub();
    setupRegistry(vi.fn());

    await runToolCallStep({ approved: false }, makeSuspendEnvelope(), vi.fn(), pubsub);

    // The run carries no deadline, so the listener gets none (upstream added the deadline argument).
    expect(ensureRemoteAbortListener).toHaveBeenCalledWith(
      pubsub,
      RUN_ID,
      RUNTIME_BINDING_ID,
      expect.anything(),
      undefined,
      AGENT_ID,
    );
  });

  it('passes the live resume request context when the mapping step rehydrates runtime tools', async () => {
    const pubsub = mockPubsub();
    const requestContext = new Map<string, unknown>([['tenant', 'fresh-tenant']]);
    globalRunRegistry.set(RUN_ID, { isPlaceholder: true } as any);
    vi.mocked(resolveRuntimeDependencies).mockImplementationOnce(async () => {
      setupRegistry(vi.fn());
      return {} as any;
    });

    const step = createDurableLLMMappingStep();
    await (step as any).execute({
      getState: async () => ({}),
      inputData: {
        llmOutput: {
          messageListState: seedMessageListState(),
          stepResult: {
            isContinued: true,
            reason: 'tool-calls',
            totalUsage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
          },
          text: '',
          toolCalls: [],
        },
        // The mapping step hydrates the run's tools only for a step with tool results.
        toolResults: [{ toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS, result: TOOL_RESULT }],
        runId: RUN_ID,
        agentId: AGENT_ID,
        messageId: 'msg-rehydrate',
        state: { threadId: THREAD_ID, resourceId: RESOURCE_ID, threadExists: true },
      },
      mastra: { getLogger: () => undefined },
      requestContext,
      getInitData: () => makeInitData(),
      [PUBSUB_SYMBOL]: pubsub,
    });

    expect(ensureRemoteAbortListener).toHaveBeenCalledWith(
      pubsub,
      RUN_ID,
      RUNTIME_BINDING_ID,
      expect.anything(),
      undefined,
      AGENT_ID,
    );
    expect(resolveRuntimeDependencies).toHaveBeenCalledWith(expect.objectContaining({ runId: RUN_ID, requestContext }));
  });
});

describe('issue #17218 (durable engine): tool-call step records the approval decision', () => {
  it('persists a versioned exact identity envelope for an approval suspension', async () => {
    const suspend = vi.fn();
    setupRegistry(vi.fn().mockResolvedValue(TOOL_RESULT));

    await runToolCallStep(undefined, null, suspend);

    expect(suspend).toHaveBeenCalledWith(
      expect.objectContaining({
        version: 1,
        type: 'approval',
        runId: RUN_ID,
        iterationCount: 0,
        stepId: 'durable-tool-call',
        toolCallId: TOOL_CALL_ID,
        toolName: TOOL_NAME,
        args: TOOL_ARGS,
        identityDigest: createToolCallIdentityDigest({
          toolCallId: TOOL_CALL_ID,
          toolName: TOOL_NAME,
          args: TOOL_ARGS,
        }),
      }),
      { resumeLabel: TOOL_CALL_ID },
    );
  });

  it.each([
    { kind: 'general suspension', options: undefined, type: 'suspension', approvalSource: undefined },
    {
      kind: 'in-tool approval',
      options: { requireToolApproval: true },
      type: 'approval',
      approvalSource: 'tool-execution',
    },
  ])('persists a versioned exact identity envelope for $kind', async ({ options, type, approvalSource }) => {
    const suspend = vi.fn();
    vi.mocked(toolApprovalRequirement).mockResolvedValueOnce({ required: false, reasons: [] });
    setupRegistry(
      vi.fn(async (_args, context) => {
        await context.suspend({ reason: 'wait' }, options);
        return TOOL_RESULT;
      }),
    );

    await runToolCallStep(undefined, null, suspend);

    expect(suspend).toHaveBeenCalledWith(
      expect.objectContaining({
        version: 1,
        type,
        ...(approvalSource ? { approvalSource } : {}),
        runId: RUN_ID,
        iterationCount: 0,
        stepId: 'durable-tool-call',
        toolCallId: TOOL_CALL_ID,
        toolName: TOOL_NAME,
        args: TOOL_ARGS,
        identityDigest: createToolCallIdentityDigest({
          toolCallId: TOOL_CALL_ID,
          toolName: TOOL_NAME,
          args: TOOL_ARGS,
        }),
      }),
      { resumeLabel: TOOL_CALL_ID },
    );
  });

  it('delivers an approved in-tool decision back to the suspended durable tool', async () => {
    const execute = vi.fn(async (_args: unknown, context: any) => ({ resumed: context.resumeData?.approved }));
    vi.mocked(toolApprovalRequirement).mockResolvedValueOnce({ required: false, reasons: [] });
    setupRegistry(execute);

    const result = await runToolCallStep({ approved: true }, makeSuspendEnvelope({ approvalSource: 'tool-execution' }));

    expect(execute).toHaveBeenCalledWith(TOOL_ARGS, expect.objectContaining({ resumeData: { approved: true } }));
    // Upstream's tool-call output also carries execution provenance
    // (`serverExecuted`, `providerMetadata`, `modelOutputComputed`).
    expect(result).toMatchObject({
      toolCallId: TOOL_CALL_ID,
      toolName: TOOL_NAME,
      args: TOOL_ARGS,
      result: { resumed: true },
      approval: { id: TOOL_CALL_ID, approved: true },
    });
  });

  it('decline returns approval { approved: false } with the reason and NO result', async () => {
    const execute = vi.fn().mockResolvedValue(TOOL_RESULT);
    setupRegistry(execute);

    const result = await runToolCallStep({ approved: false });

    // The declined tool must NOT run.
    expect(execute).not.toHaveBeenCalled();
    // It must return the approval decision (not a `result` string) so the mapping step can
    // persist it as `output-denied`.
    expect(result.result).toBeUndefined();
    expect(result.approval).toEqual({ id: TOOL_CALL_ID, approved: false, reason: DECLINE_REASON });
  });

  it('preserves a user-provided decline reason', async () => {
    const execute = vi.fn().mockResolvedValue(TOOL_RESULT);
    setupRegistry(execute);

    const result = await runToolCallStep({ approved: false, reason: 'Not safe' });

    expect(execute).not.toHaveBeenCalled();
    expect(result.approval).toEqual({ id: TOOL_CALL_ID, approved: false, reason: 'Not safe' });
  });

  it.each([{ approved: 'yes' }, {}, { approved: true, injected: 'payload' }])(
    'fails closed for malformed approval resume %#',
    async resumeData => {
      const execute = vi.fn().mockResolvedValue(TOOL_RESULT);
      setupRegistry(execute);

      const result = await runToolCallStep(resumeData);

      expect(execute).not.toHaveBeenCalled();
      expect(result.result).toBeUndefined();
      expect(result.approval).toBeUndefined();
      expect(result.error).toEqual({
        name: 'DurableResumeValidationError',
        message: 'Durable tool resume evidence did not match the suspended tool call',
      });
    },
  );

  it('rejects edited approval arguments on the unsupported durable execution lane', async () => {
    const execute = vi.fn().mockResolvedValue('should not execute');
    setupRegistry(execute);
    const result = await runToolCallStep({ approved: true, editedArgs: { query: 'changed' } });
    expect(result.error).toMatchObject({
      name: 'DurableResumeValidationError',
      message: 'Edited approval arguments are not supported by durable agents',
    });
    expect(execute).not.toHaveBeenCalled();
  });

  it('approve returns the tool result tagged with approval { approved: true }', async () => {
    const execute = vi.fn().mockResolvedValue(TOOL_RESULT);
    setupRegistry(execute);

    const result = await runToolCallStep({ approved: true, reason: 'Reviewed by admin' });

    expect(execute).toHaveBeenCalledTimes(1);
    expect(result.result).toEqual(TOOL_RESULT);
    expect(result.approval).toEqual({ id: TOOL_CALL_ID, approved: true, reason: 'Reviewed by admin' });
  });

  it('authenticates a fresh-turn approval against the exact persisted run and tool-call IDs', async () => {
    const execute = vi.fn().mockResolvedValue(TOOL_RESULT);
    const messageList = seedPendingApprovalMessageList();
    setupRegistry(execute, messageList);

    const result = await runFreshTurnToolCallStep();

    expect(execute).toHaveBeenCalledOnce();
    expect(execute).toHaveBeenCalledWith(TOOL_ARGS, expect.any(Object));
    expect(toolApprovalRequirement).not.toHaveBeenCalled();
    expect(result).toMatchObject({
      toolCallId: FRESH_TOOL_CALL_ID,
      toolName: TOOL_NAME,
      args: TOOL_ARGS,
      resumeTargetToolCallId: TOOL_CALL_ID,
      result: TOOL_RESULT,
      approval: { id: TOOL_CALL_ID, approved: true },
    });
    expect(messageList.get.all.db()[0]?.content.metadata?.pendingToolApprovals).toBeUndefined();
  });

  it.each([
    { label: 'missing original call ID', args: { suspendedToolCallId: undefined }, metadata: {} },
    { label: 'wrong suspended run ID', args: { suspendedToolRunId: 'run-other' }, metadata: {} },
    { label: 'tampered identity digest', args: {}, metadata: { identityDigest: 'tampered-digest' } },
  ])('rejects fresh-turn approval with $label', async ({ args, metadata }) => {
    const execute = vi.fn().mockResolvedValue(TOOL_RESULT);
    setupRegistry(execute, seedPendingApprovalMessageList(metadata));

    const result = await runFreshTurnToolCallStep(args);

    expect(execute).not.toHaveBeenCalled();
    expect(toolApprovalRequirement).not.toHaveBeenCalled();
    expect(result.error).toEqual({
      name: 'DurableResumeValidationError',
      message: 'Durable tool resume evidence did not match the suspended tool call',
    });
  });

  it('carries and restores approval provenance across an ordinary suspension', async () => {
    const suspend = vi.fn();
    setupRegistry(
      vi.fn(async (_args, context) => {
        await context.suspend({ reason: 'need-more-input' });
        return TOOL_RESULT;
      }),
    );

    await runToolCallStep({ approved: true }, makeSuspendEnvelope(), suspend);

    const suspensionEnvelope = suspend.mock.calls.find(call => call[0]?.type === 'suspension')?.[0];
    expect(suspensionEnvelope).toMatchObject({
      type: 'suspension',
      toolCallId: TOOL_CALL_ID,
      approval: { id: TOOL_CALL_ID, approved: true },
    });

    setupRegistry(vi.fn().mockResolvedValue(TOOL_RESULT));
    const resumed = await runToolCallStep({ answer: 'continue' }, suspensionEnvelope);

    expect(resumed.result).toEqual(TOOL_RESULT);
    expect(resumed.approval).toEqual({ id: TOOL_CALL_ID, approved: true });
  });

  it('preserves approval provenance when the dynamic requirement changes before resume', async () => {
    const execute = vi.fn().mockResolvedValue(TOOL_RESULT);
    setupRegistry(execute);
    vi.mocked(toolApprovalRequirement).mockResolvedValueOnce({ required: false, reasons: [] });

    const result = await runToolCallStep({ approved: true });

    expect(execute).toHaveBeenCalledTimes(1);
    expect(toolApprovalRequirement).not.toHaveBeenCalled();
    expect(result.approval).toEqual({ id: TOOL_CALL_ID, approved: true });
  });

  it('passes approved-shaped general suspension data through to the tool', async () => {
    const execute = vi.fn().mockResolvedValue(TOOL_RESULT);
    setupRegistry(execute);
    const resumeData = { approved: false };

    const result = await runToolCallStep(resumeData, makeSuspendEnvelope({ type: 'suspension' }));

    expect(execute).toHaveBeenCalledWith(
      TOOL_ARGS,
      expect.objectContaining({
        resumeData,
      }),
    );
    expect(result.result).toEqual(TOOL_RESULT);
    expect(result.approval).toBeUndefined();
  });

  it.each([
    makeSuspendEnvelope({ toolCallId: 'call-other' }),
    makeSuspendEnvelope({ toolName: 'other-tool' }),
    makeSuspendEnvelope({ type: 'corrupted-approval-marker' }),
    makeSuspendEnvelope({ runId: 'run-other' }),
    makeSuspendEnvelope({ iterationCount: 1 }),
    makeSuspendEnvelope({ stepId: 'other-step' }),
    makeSuspendEnvelope({ identityDigest: 'tampered-digest' }),
    makeSuspendEnvelope({ version: 2 }),
  ])('fails closed for mismatched or unknown durable envelope %#', async suspendData => {
    const execute = vi.fn().mockResolvedValue(TOOL_RESULT);
    setupRegistry(execute);

    const result = await runToolCallStep({ approved: true }, suspendData);

    expect(execute).not.toHaveBeenCalled();
    expect(toolApprovalRequirement).not.toHaveBeenCalled();
    expect(result.approval).toBeUndefined();
    expect(result.error).toMatchObject({ name: 'DurableResumeValidationError' });
  });
});

describe('issue #17218 (durable engine): mapping step round-trips approvals on recall', () => {
  it('resolves both the original pending call and the fresh provider call after auto-resume', async () => {
    const { recalled } = await runMappingStep(
      [
        {
          toolCallId: FRESH_TOOL_CALL_ID,
          resumeTargetToolCallId: TOOL_CALL_ID,
          toolName: TOOL_NAME,
          args: TOOL_ARGS,
          result: TOOL_RESULT,
          approval: { id: TOOL_CALL_ID, approved: true },
        },
      ],
      seedFreshResumeMessageListState(),
    );

    const invocations = recalled.get.all
      .db()
      .flatMap(message => message.content.parts ?? [])
      .filter(part => part.type === 'tool-invocation')
      .map(part => part.toolInvocation);
    expect(invocations.find(invocation => invocation.toolCallId === TOOL_CALL_ID)).toMatchObject({
      state: 'result',
      result: TOOL_RESULT,
      approval: { id: TOOL_CALL_ID, approved: true },
    });
    expect(invocations.find(invocation => invocation.toolCallId === FRESH_TOOL_CALL_ID)).toMatchObject({
      state: 'result',
      result: TOOL_RESULT,
    });
  });

  it('a declined tool result persists as output-denied + approval and recalls as a v6 output-denied part', async () => {
    const { stored, v6 } = await runMappingStep([
      {
        toolCallId: TOOL_CALL_ID,
        toolName: TOOL_NAME,
        args: TOOL_ARGS,
        approval: { id: TOOL_CALL_ID, approved: false, reason: DECLINE_REASON },
      },
    ]);

    // Stored MastraToolInvocation is a denial, not a plain successful result.
    expect(stored).toBeDefined();
    expect(stored?.state).toBe('output-denied');
    expect(stored?.result).toBeUndefined();
    expect(stored?.approval).toMatchObject({ approved: false, reason: DECLINE_REASON });

    // Recalled v6 UI part reflects the denial.
    expect(v6).toBeDefined();
    expect(v6?.state).toBe('output-denied');
    expect(v6?.approval).toMatchObject({ approved: false, reason: DECLINE_REASON });
  });

  it('an approved tool result persists the approval and recalls it on the v6 output-available part', async () => {
    const { stored, v6 } = await runMappingStep([
      {
        toolCallId: TOOL_CALL_ID,
        toolName: TOOL_NAME,
        args: TOOL_ARGS,
        result: TOOL_RESULT,
        approval: { id: TOOL_CALL_ID, approved: true },
      },
    ]);

    expect(stored).toBeDefined();
    expect(stored?.state).toBe('result');
    expect(stored?.result).toEqual(TOOL_RESULT);
    expect(stored?.approval).toMatchObject({ approved: true });

    expect(v6).toBeDefined();
    expect(v6?.state).toBe('output-available');
    expect(v6?.approval).toMatchObject({ approved: true });
  });

  it('an awaited approval-resumed background result carries its grant through mapping and recalls it', async () => {
    // An approved in-tool suspension resumed as an AWAITED background task:
    // the resumed leg must return the grant on the step output (finding: the
    // awaited return kept it only for a fresh `started` dispatch), and the
    // mapping step must persist it so it round-trips on recall — mapping
    // deserializes the pre-tool LLM snapshot and commits approval from
    // `toolResult.approval`, so a grant dropped here is lost on recall.
    const messageList = seedPendingApprovalMessageList();
    setupRegistry(vi.fn().mockResolvedValue(TOOL_RESULT), messageList);
    Object.assign(globalRunRegistry.get(RUN_ID) as object, { backgroundTaskManager: {} as any });

    vi.mocked(resolveBackgroundConfig).mockReturnValue({
      runInBackground: true,
      disposition: 'awaited',
      timeoutMs: 30_000,
      maxRetries: 0,
    } as any);

    let capturedOnResult: any;
    const resume = vi.fn().mockResolvedValue({ id: 'task-resumed-await' });
    const waitForCompletion = vi.fn(async () => {
      await capturedOnResult({
        runId: RUN_ID,
        taskId: 'task-resumed-await',
        toolCallId: TOOL_CALL_ID,
        toolName: TOOL_NAME,
        agentId: AGENT_ID,
        result: TOOL_RESULT,
        status: 'completed',
        startedAt: new Date(),
        completedAt: new Date(),
      });
      return { id: 'task-resumed-await', status: 'completed', result: TOOL_RESULT };
    });
    vi.mocked(createBackgroundTask).mockImplementation((_mgr: any, opts: any) => {
      capturedOnResult = opts.context.onResult;
      return {
        dispatch: vi.fn(),
        resume,
        checkIfExisting: vi.fn().mockResolvedValue(undefined),
        checkIfSuspended: vi.fn().mockResolvedValue(true),
        checkIfRunning: vi.fn().mockResolvedValue(false),
        restart: vi.fn(),
        task: { id: 'task-resumed-await' },
        cancel: vi.fn(),
        waitForCompletion,
      } as any;
    });

    const stepOutput = await runToolCallStep(
      { approved: true, reason: 'Reviewed by admin' },
      makeSuspendEnvelope({ approvalSource: 'tool-execution' }),
    );

    expect(resume).toHaveBeenCalledWith({ approved: true, reason: 'Reviewed by admin' });
    expect(stepOutput.result).toEqual(TOOL_RESULT);
    expect(stepOutput.approval).toEqual({ id: TOOL_CALL_ID, approved: true, reason: 'Reviewed by admin' });

    const { stored, v6 } = await runMappingStep([stepOutput]);
    expect(stored).toBeDefined();
    expect(stored?.state).toBe('result');
    expect(stored?.result).toEqual(TOOL_RESULT);
    expect(stored?.approval).toMatchObject({ approved: true });
    expect(v6).toBeDefined();
    expect(v6?.state).toBe('output-available');
    expect(v6?.approval).toMatchObject({ approved: true });
  });
});
