/**
 * Reproduction for issue #23295 on the DURABLE agent engine.
 *
 * A tool declared without `execute` is answered by the client on a follow-up request, so
 * the durable loop must end the turn at that call — exactly as the non-durable loop does
 * via its `hasPendingHITL` check. Before this fix the mapping step did the opposite:
 *   - it persisted the pending call as `state: 'result'` with `result: undefined`
 *     (MessageList.mergeToolResultIntoPart replaces the part wholesale, so the transcript
 *     recorded a client tool as resolved-with-nothing), and
 *   - it took `isContinued` from the LLM step, which is `true` for any `tool-calls` finish
 *     reason, so the loop re-invoked the model on that fabricated result.
 *
 * These tests pin createDurableLLMMappingStep directly (deterministic, no workflow engine),
 * following tool-approval-recall.test.ts. They also guard the exclusions in the pending
 * predicate: a declined approval and a tool error both arrive with `result === undefined`
 * but are resolved outcomes, not pending calls, and must keep their existing behaviour.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { EventEmitterPubSub } from '../../../../events/event-emitter';
import { captureOutcomeEvents } from '../../../../loop/test-utils/aimock/outcome-test-utils';
import { MastraTimeoutError } from '../../../../loop/timeout';
import { Mastra } from '../../../../mastra';
import { SpanType } from '../../../../observability';
import { PUBSUB_SYMBOL } from '../../../../workflows/constants';
import type { MastraDBMessage } from '../../../message-list';
import { MessageList } from '../../../message-list';
import { globalRunRegistry } from '../../run-registry';
import { createDurableLLMMappingStep } from './llm-mapping';
import { createDurableToolCallStep } from './tool-call';

vi.mock('../../stream-adapter', () => ({
  emitChunkEvent: vi.fn().mockResolvedValue(undefined),
  emitSuspendedEvent: vi.fn().mockResolvedValue(undefined),
}));

const RUN_ID = 'run-pending-client-tool-1';
const RUNTIME_BINDING_ID = 'runtime-binding-1';
const AGENT_ID = 'agent-1';
const TOOL_NAME = 'clientTool';
const TOOL_CALL_ID = 'call-1';
const TOOL_ARGS = { label: 'Done' };
const SERVER_TOOL = 'serverTool';
const SERVER_CALL_ID = 'call-server';
const SERVER_ARGS = { q: 'weather' };
const SERVER_RESULT = { temperature: 21 };
const THREAD_ID = 'thread-1';
const RESOURCE_ID = 'user-1';
const DECLINE_REASON = 'Tool call was not approved by the user';

type SeededCall = { toolCallId: string; toolName: string; args: unknown };

/**
 * Seed a message list with pending tool-calls (state 'call') exactly like the durable LLM
 * execution step does, so the mapping step's updateToolInvocation can resolve them.
 */
function seedMessageListState(calls: SeededCall[]) {
  const messageList = new MessageList({ threadId: THREAD_ID, resourceId: RESOURCE_ID });
  const assistantMessage: MastraDBMessage = {
    id: 'msg-1',
    role: 'assistant',
    content: {
      format: 2,
      parts: calls.map(call => ({
        type: 'tool-invocation' as const,
        toolInvocation: {
          state: 'call' as const,
          toolCallId: call.toolCallId,
          toolName: call.toolName,
          args: call.args,
        },
      })),
    },
    createdAt: new Date(),
  };
  messageList.add(assistantMessage, 'response');
  return messageList.serialize();
}

/**
 * Run the mapping step over `toolResults` for a turn that requested `calls`.
 *
 * `stepResult.isContinued: true` mirrors what the durable LLM execution step produces for
 * a `tool-calls` finish reason — the mapping step is what must override it here.
 */
async function runMappingStep(
  toolResults: unknown[],
  calls: SeededCall[] = [{ toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS }],
  tracing?: { mastra: Mastra; stepSpanData: unknown; abortSignal: AbortSignal },
) {
  const step = createDurableLLMMappingStep();
  const output = await (step as any).execute({
    getState: async () => ({}),
    inputData: {
      llmOutput: {
        stepSpanData: tracing?.stepSpanData,
        messageListState: seedMessageListState(calls),
        stepResult: {
          isContinued: true,
          reason: 'tool-calls',
          totalUsage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
        },
        text: '',
        toolCalls: calls,
      },
      toolResults,
      runId: RUN_ID,
      agentId: AGENT_ID,
      messageId: 'msg-1',
      state: { threadId: THREAD_ID, resourceId: RESOURCE_ID, threadExists: true },
    },
    // Fork (PF-4163): no Mastra means the mapping step does not hydrate runtime dependencies.
    mastra: tracing?.mastra,
    abortSignal: tracing?.abortSignal,
    requestContext: new Map(),
    getInitData: () => ({ runtimeBindingId: RUNTIME_BINDING_ID }),
  });

  const recalled = new MessageList({ threadId: THREAD_ID, resourceId: RESOURCE_ID });
  recalled.deserialize(output.messageListState);

  const stored = (toolCallId: string) =>
    (
      recalled.get.all
        .db()
        .flatMap((m: MastraDBMessage) => m.content.parts ?? [])
        .find((p: any) => p.type === 'tool-invocation' && p.toolInvocation?.toolCallId === toolCallId) as any
    )?.toolInvocation as Record<string, any> | undefined;

  const v6 = (toolCallId: string) =>
    recalled.get.all.aiV6
      .ui()
      .flatMap(m => m.parts)
      .find((p: any) => 'toolCallId' in p && p.toolCallId === toolCallId) as Record<string, any> | undefined;

  return { output, stored, v6 };
}

afterEach(() => {
  if (globalRunRegistry.has(RUN_ID)) {
    globalRunRegistry.delete(RUN_ID);
  }
  vi.clearAllMocks();
});

describe('issue #23295 (durable engine): mapping step stops at a client-executed tool call', () => {
  it('leaves the pending call unanswered and ends the turn', async () => {
    const { output, stored, v6 } = await runMappingStep([
      { toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS, result: undefined },
    ]);

    // The turn ends so the client can answer on a follow-up request, instead of the loop
    // re-invoking the model on a result nobody produced.
    expect(output.stepResult.isContinued).toBe(false);

    // The invocation stays pending rather than being overwritten with an empty result.
    expect(stored(TOOL_CALL_ID)?.state).toBe('call');
    expect(stored(TOOL_CALL_ID)?.result).toBeUndefined();

    // The client sees a call awaiting output, not a completed one.
    expect(v6(TOOL_CALL_ID)?.state).toBe('input-available');
  });

  it('records a resolved call while leaving the pending one unanswered in the same turn', async () => {
    const calls: SeededCall[] = [
      { toolCallId: SERVER_CALL_ID, toolName: SERVER_TOOL, args: SERVER_ARGS },
      { toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS },
    ];

    const { output, stored } = await runMappingStep(
      [
        { toolCallId: SERVER_CALL_ID, toolName: SERVER_TOOL, args: SERVER_ARGS, result: SERVER_RESULT },
        { toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS, result: undefined },
      ],
      calls,
    );

    // The completed server-side call is still committed (issue #21637 parity)...
    expect(stored(SERVER_CALL_ID)?.state).toBe('result');
    expect(stored(SERVER_CALL_ID)?.result).toEqual(SERVER_RESULT);

    // ...while the client-side call stays pending, and the turn ends.
    expect(stored(TOOL_CALL_ID)?.state).toBe('call');
    expect(output.stepResult.isContinued).toBe(false);
  });

  it('records a serialized server tool result when execute returns undefined', async () => {
    const execute = async () => undefined;
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      tools: { [SERVER_TOOL]: { execute } },
      model: {} as any,
    } as any);

    const calls: SeededCall[] = [{ toolCallId: SERVER_CALL_ID, toolName: SERVER_TOOL, args: SERVER_ARGS }];
    const toolCallStep = createDurableToolCallStep();
    const dispatcherOutput = await (toolCallStep as any).execute({
      getState: async () => ({}),
      inputData: { toolCallId: SERVER_CALL_ID, toolName: SERVER_TOOL, args: SERVER_ARGS },
      mastra: undefined,
      suspend: vi.fn(),
      resumeData: undefined,
      requestContext: new Map(),
      getInitData: () => ({
        runId: RUN_ID,
        runtimeBindingId: RUNTIME_BINDING_ID,
        agentId: AGENT_ID,
        options: { requireToolApproval: false },
        toolsMetadata: [],
        messageListState: seedMessageListState(calls),
        state: { threadId: THREAD_ID, resourceId: RESOURCE_ID, threadExists: true },
      }),
    });
    const validated = await (toolCallStep as any).outputSchema['~standard'].validate(dispatcherOutput);
    expect(validated.issues).toBeUndefined();
    const serializedOutput = JSON.parse(JSON.stringify(validated.value));
    expect(serializedOutput.serverExecuted).toBe(true);

    // The mapping step must use the serialized outcome, rather than re-resolving a local tool.
    globalRunRegistry.delete(RUN_ID);
    const { output, stored } = await runMappingStep([serializedOutput], calls);

    expect(stored(SERVER_CALL_ID)?.state).toBe('result');
    expect(output.stepResult.isContinued).toBe(true);
  });

  it('treats a falsy-but-present result as resolved', async () => {
    const { output, stored } = await runMappingStep([
      { toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS, result: null },
    ]);

    // Only `undefined` is pending: a tool that legitimately returns null/0/'' resolved.
    expect(stored(TOOL_CALL_ID)?.state).toBe('result');
    expect(stored(TOOL_CALL_ID)?.result).toBeNull();
    expect(output.stepResult.isContinued).toBe(true);
  });

  it('does not treat a provider-executed call as pending', async () => {
    const { output, stored } = await runMappingStep([
      {
        toolCallId: TOOL_CALL_ID,
        toolName: TOOL_NAME,
        args: TOOL_ARGS,
        result: undefined,
        providerExecuted: true,
      },
    ]);

    // Provider-executed calls are not answered by the client, so they must not stop the turn.
    expect(output.stepResult.isContinued).toBe(true);
    // Durable llm-mapping does not commit provider-executed results: they are committed
    // upstream by llm-execution's buildMessagesFromChunks when the result arrives
    // in-stream (a second commit here would clobber the providerMetadata captured from
    // the live chunk), and a deferred provider call (result still pending) has nothing
    // to commit. The local copy therefore stays in `call` state in this step.
    expect(stored(TOOL_CALL_ID)?.state).toBe('call');
  });

  it('still records a declined approval as output-denied and keeps looping', async () => {
    const { output, stored } = await runMappingStep([
      {
        toolCallId: TOOL_CALL_ID,
        toolName: TOOL_NAME,
        args: TOOL_ARGS,
        approval: { id: TOOL_CALL_ID, approved: false, reason: DECLINE_REASON },
      },
    ]);

    // A denial has no `result` either, but it is resolved rather than pending.
    expect(stored(TOOL_CALL_ID)?.state).toBe('output-denied');
    expect(stored(TOOL_CALL_ID)?.approval).toMatchObject({ approved: false, reason: DECLINE_REASON });
    expect(output.stepResult.isContinued).toBe(true);
  });

  it('still records a tool error as output-error and keeps looping for self-correction', async () => {
    const { output, stored } = await runMappingStep([
      {
        toolCallId: TOOL_CALL_ID,
        toolName: TOOL_NAME,
        args: TOOL_ARGS,
        error: { name: 'ToolNotFoundError', message: 'Tool "nope" not found' },
      },
    ]);

    // An error has no `result` either, but the model must still see it and retry.
    expect(stored(TOOL_CALL_ID)?.state).toBe('output-error');
    expect(stored(TOOL_CALL_ID)?.errorText).toBe('Tool "nope" not found');
    expect(output.stepResult.isContinued).toBe(true);
  });
});

describe('durable step outcomes at a cancellation boundary', () => {
  it.each([false, true])('only interrupts tool work that observed cancellation (aborted=%s)', async aborted => {
    const { observability, ended } = captureOutcomeEvents();
    const mastra = new Mastra({ observability });
    const instance = mastra.observability!.getSelectedInstance({})!;
    const step = instance.startSpan({ name: 'tools', type: SpanType.MODEL_STEP, outcome: null });
    const controller = new AbortController();
    controller.abort(new MastraTimeoutError({ timeoutType: 'total', timeoutMs: 100 }));
    // Fork: a real Mastra makes the mapping step hydrate a run it cannot find, so seed a hydrated entry.
    globalRunRegistry.set(RUN_ID, { runtimeBindingId: RUNTIME_BINDING_ID, model: {} } as any, mastra);
    await runMappingStep(
      [
        {
          toolCallId: TOOL_CALL_ID,
          toolName: TOOL_NAME,
          args: TOOL_ARGS,
          ...(aborted ? { aborted: true } : { result: { accepted: true } }),
        },
      ],
      undefined,
      { mastra, stepSpanData: step.snapshot(), abortSignal: controller.signal },
    );
    expect(ended(SpanType.MODEL_STEP)).toMatchObject([
      aborted ? { outcome: 'interrupted', stopReason: 'timeout' } : { outcome: 'success', stopReason: null },
    ]);
  });
});

describe('durable mapping step when the run stopped while a call settled', () => {
  const mappingError = { name: 'Error', message: 'tool output mapping failed' };

  it.each([
    ['the total deadline', { deadlineTimeout: { timeoutType: 'total' as const, timeoutMs: 100 } }],
    ['abort()', { runAborted: true as const }],
  ])('ends the run as %s instead of the mapping failure', async (_stop, stop) => {
    const { output, stored } = await runMappingStep([
      { toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS, mappingError, ...stop },
    ]);

    expect(output).toMatchObject(stop);
    expect(stored(TOOL_CALL_ID)?.state).toBe('call');
  });

  it.each([
    ['deadline first', { deadlineTimeout: { timeoutType: 'total' as const, timeoutMs: 100 } }, false],
    ['deadline last', { deadlineTimeout: { timeoutType: 'total' as const, timeoutMs: 100 } }, true],
    ['abort first', { runAborted: true as const }, false],
    ['abort last', { runAborted: true as const }, true],
  ])('preserves a sibling stop regardless of result order (%s)', async (_label, stop, mappingFirst) => {
    const calls = [
      { toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS },
      { toolCallId: SERVER_CALL_ID, toolName: SERVER_TOOL, args: SERVER_ARGS },
    ];
    const failed = { ...calls[0], mappingError };
    const stopped = { ...calls[1], aborted: true, ...stop };
    const { output, stored } = await runMappingStep(mappingFirst ? [failed, stopped] : [stopped, failed], calls);

    expect(output).toMatchObject(stop);
    expect(output.stepResult.isContinued).toBe(false);
    expect(stored(TOOL_CALL_ID)?.state).toBe('call');
    expect(stored(SERVER_CALL_ID)?.state).toBe('call');
  });

  it('still fails the run on a mapping failure the run was not stopped during', async () => {
    await expect(
      runMappingStep([{ toolCallId: TOOL_CALL_ID, toolName: TOOL_NAME, args: TOOL_ARGS, mappingError }]),
    ).rejects.toThrow('tool output mapping failed');
  });

  it.each([
    ['runAborted', { runAborted: true as const }],
    ['deadlineTimeout', { deadlineTimeout: { timeoutType: 'total' as const, timeoutMs: 100 } }],
  ])(
    'refuses terminal delivery and forces isContinued: false on serialized %s even with permissive terminal policy',
    async (_label, stop) => {
      const { z } = await import('zod');
      globalRunRegistry.set(RUN_ID, {
        runtimeBindingId: RUNTIME_BINDING_ID,
        tools: {
          [SERVER_TOOL]: {
            id: SERVER_TOOL,
            terminalResult: {
              outputSchema: z.any(),
              isSuccess: () => true,
              project: (r: unknown) => r,
            },
          },
        },
        outputProcessors: [],
        processorStates: new Map(),
      } as any);
      const { output } = await runMappingStep(
        [
          {
            toolCallId: SERVER_CALL_ID,
            toolName: SERVER_TOOL,
            args: SERVER_ARGS,
            result: 'Tool execution was aborted',
            aborted: true,
            ...stop,
          },
        ],
        [{ toolCallId: SERVER_CALL_ID, toolName: SERVER_TOOL, args: SERVER_ARGS }],
      );
      expect(output.terminalToolResult).toBeUndefined();
      expect(output.stepResult.isContinued).toBe(false);
      expect(output).toMatchObject(stop);
    },
  );

  it('rejects aborted calls directly inside resolveTerminalToolResult', async () => {
    const { z } = await import('zod');
    const { resolveTerminalToolResult } = await import('../../../../loop/shared/terminal-tool-result');
    const tools = {
      [SERVER_TOOL]: {
        id: SERVER_TOOL,
        terminalResult: {
          outputSchema: z.any(),
          isSuccess: () => true,
          project: (r: unknown) => r,
        },
      },
    } as any;
    await expect(
      resolveTerminalToolResult({
        calls: [
          {
            toolCallId: SERVER_CALL_ID,
            toolName: SERVER_TOOL,
            result: 'Tool execution was aborted',
            aborted: true,
          },
        ],
        tools,
      }),
    ).resolves.toBeUndefined();
    await expect(
      resolveTerminalToolResult({
        calls: [
          {
            toolCallId: SERVER_CALL_ID,
            toolName: SERVER_TOOL,
            result: 'Tool execution was aborted',
            runAborted: true,
          },
        ],
        tools,
      }),
    ).resolves.toBeUndefined();
    await expect(
      resolveTerminalToolResult({
        calls: [
          {
            toolCallId: SERVER_CALL_ID,
            toolName: SERVER_TOOL,
            result: 'Tool execution was aborted',
            deadlineTimeout: { timeoutType: 'total', timeoutMs: 100 },
          },
        ],
        tools,
      }),
    ).resolves.toBeUndefined();
  });

  it('stops cross-worker continuation on serialized runAborted and preserves total-deadline error bail without calling the model', async () => {
    const { DurableAgenticLoopBuilder } = await import('../durable-loop-builder');
    const { createDurableLLMExecutionStep } = await import('./llm-execution');

    class ExposedBuilder extends DurableAgenticLoopBuilder {
      getPredicate() {
        return this.buildContinuationPredicate();
      }
    }
    const builder = new ExposedBuilder();
    const predicate = builder.getPredicate();
    const baseState = {
      runId: RUN_ID,
      runtimeBindingId: RUNTIME_BINDING_ID,
      agentId: AGENT_ID,
      messageId: 'msg-1',
      iterationCount: 1,
      messageListState: seedMessageListState([
        { toolCallId: SERVER_CALL_ID, toolName: SERVER_TOOL, args: SERVER_ARGS },
      ]),
      accumulatedSteps: [],
      accumulatedUsage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
      lastStepResult: { reason: 'tool-calls', warnings: [], isContinued: true },
      terminalToolResult: {
        status: 'success' as const,
        items: [{ toolName: SERVER_TOOL, toolCallId: SERVER_CALL_ID, status: 'success' as const, value: 'stale' }],
      },
      state: { threadId: THREAD_ID, resourceId: RESOURCE_ID, threadExists: true },
      options: {},
      modelConfig: { provider: 'mock', modelId: 'mock-model' },
    };

    // 1. Serialized runAborted on a worker without a local abortSignal stops immediately as 'abort'.
    const abortState = structuredClone({ ...baseState, runAborted: true });
    const shouldContinueAbort = await predicate({
      inputData: abortState,
      getInitData: () => ({
        runId: RUN_ID,
        runtimeBindingId: RUNTIME_BINDING_ID,
        agentId: AGENT_ID,
        options: {},
        state: baseState.state,
      }),
      getState: async () => ({}),
      setState: async () => {},
      requestContext: new Map(),
    });
    expect(shouldContinueAbort).toBe(false);
    expect(abortState.lastStepResult.reason).toBe('abort');
    expect(abortState.lastStepResult.isContinued).toBe(false);
    expect(abortState.terminalToolResult).toBeUndefined();

    // 2. Serialized deadlineTimeout routes one pass into llm-execution, which bails with fatal 'error'
    //    without invoking the model, and then stops the loop keeping reason 'error'.
    const timeoutState = structuredClone({
      ...baseState,
      deadlineTimeout: { timeoutType: 'total' as const, timeoutMs: 100 },
    });
    const shouldRunFatalBail = await predicate({
      inputData: timeoutState,
      getInitData: () => ({
        runId: RUN_ID,
        runtimeBindingId: RUNTIME_BINDING_ID,
        agentId: AGENT_ID,
        options: {},
        state: baseState.state,
      }),
      getState: async () => ({}),
      setState: async () => {},
      requestContext: new Map(),
    });
    expect(shouldRunFatalBail).toBe(true);

    const doStream = vi.fn(() => {
      throw new Error('model must not be called after serialized deadlineTimeout');
    });
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      model: { doStream, modelId: 'mock-model', provider: 'mock', specificationVersion: 'v2' },
      tools: {},
      outputProcessors: [],
      inputProcessors: [],
      processorStates: new Map(),
    } as any);
    const llmStep = createDurableLLMExecutionStep();
    const bailOut = await (llmStep as any).execute({
      inputData: {
        runId: RUN_ID,
        runtimeBindingId: RUNTIME_BINDING_ID,
        agentId: AGENT_ID,
        messageId: 'msg-1',
        messageListState: baseState.messageListState,
        modelConfig: { provider: 'mock', modelId: 'mock-model' },
        options: {},
        state: baseState.state,
        deadlineTimeout: { timeoutType: 'total', timeoutMs: 100 },
      },
      getState: async () => ({}),
      setState: async () => {},
      requestContext: new Map(),
    });
    expect(doStream).not.toHaveBeenCalled();
    expect(bailOut.stepResult.reason).toBe('error');
    expect(bailOut.stepResult.isContinued).toBe(false);

    timeoutState.lastStepResult = { ...bailOut.stepResult };
    const shouldContinueAfterBail = await predicate({
      inputData: timeoutState,
      getInitData: () => ({
        runId: RUN_ID,
        runtimeBindingId: RUNTIME_BINDING_ID,
        agentId: AGENT_ID,
        options: {},
        state: baseState.state,
      }),
      getState: async () => ({}),
      setState: async () => {},
      requestContext: new Map(),
    });
    expect(shouldContinueAfterBail).toBe(false);
    expect(timeoutState.lastStepResult.reason).toBe('error');

    // 3. llm-execution fatal timeout bail stamps `deadlineTimeout` so mapping carries it cross-worker;
    //    and llm-execution abort (`stepResult.reason === 'abort'`) sets `runAborted: true` in mapping
    //    and stops a cold continuation predicate without draining stored signals.
    expect(bailOut.deadlineTimeout).toEqual({ timeoutType: 'total', timeoutMs: 100 });
    const mappingStep = createDurableLLMMappingStep();
    const mappedTimeout = await (mappingStep as any).execute({
      getState: async () => ({}),
      getInitData: () => ({ runtimeBindingId: RUNTIME_BINDING_ID }),
      inputData: {
        llmOutput: {
          ...bailOut,
          messageListState: baseState.messageListState,
        },
        toolResults: [],
        runId: RUN_ID,
        agentId: AGENT_ID,
        messageId: 'msg-1',
        state: baseState.state,
      },
      requestContext: new Map(),
    });
    expect(mappedTimeout.deadlineTimeout).toEqual({ timeoutType: 'total', timeoutMs: 100 });

    const mappedLlmAbort = await (mappingStep as any).execute({
      getState: async () => ({}),
      getInitData: () => ({ runtimeBindingId: RUNTIME_BINDING_ID }),
      inputData: {
        llmOutput: {
          messageListState: baseState.messageListState,
          stepResult: { reason: 'abort', warnings: [], isContinued: false },
          text: '',
          toolCalls: [],
        },
        toolResults: [],
        runId: RUN_ID,
        agentId: AGENT_ID,
        messageId: 'msg-1',
        state: baseState.state,
      },
      requestContext: new Map(),
    });
    expect(mappedLlmAbort.runAborted).toBe(true);

    // 4. Local total-deadline firing at the predicate stamps `state.deadlineTimeout` before
    //    returning `true` so a cold worker running the next llm-execution still bails.
    const localTimeoutCtrl = new AbortController();
    localTimeoutCtrl.abort(new MastraTimeoutError({ timeoutType: 'total', timeoutMs: 250 }));
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      abortSignal: localTimeoutCtrl.signal,
    } as any);
    const localTimeoutState = structuredClone(baseState);
    const continueForLocalBail = await predicate({
      inputData: localTimeoutState,
      getInitData: () => ({
        runId: RUN_ID,
        runtimeBindingId: RUNTIME_BINDING_ID,
        agentId: AGENT_ID,
        options: {},
        state: baseState.state,
      }),
      getState: async () => ({}),
      setState: async () => {},
      requestContext: new Map(),
    });
    expect(continueForLocalBail).toBe(true);
    expect((localTimeoutState as any).deadlineTimeout).toEqual({ timeoutType: 'total', timeoutMs: 250 });

    // 5. signalPreempted early return in llm-mapping preserves deadlineTimeout & runAborted, and
    //    cold continuation predicate stops without draining queued signals.
    const preemptedTimeoutMap = await (mappingStep as any).execute({
      getState: async () => ({}),
      getInitData: () => ({ runtimeBindingId: RUNTIME_BINDING_ID }),
      inputData: {
        llmOutput: {
          messageListState: baseState.messageListState,
          stepResult: { reason: 'error', warnings: [], isContinued: false, signalPreempted: true },
          text: '',
          toolCalls: [],
          deadlineTimeout: { timeoutType: 'total', timeoutMs: 300 },
        },
        toolResults: [],
        runId: RUN_ID,
        agentId: AGENT_ID,
        messageId: 'msg-1',
        state: baseState.state,
      },
      requestContext: new Map(),
    });
    expect(preemptedTimeoutMap.deadlineTimeout).toEqual({ timeoutType: 'total', timeoutMs: 300 });

    const preemptedAbortMap = await (mappingStep as any).execute({
      getState: async () => ({}),
      getInitData: () => ({ runtimeBindingId: RUNTIME_BINDING_ID }),
      inputData: {
        llmOutput: {
          messageListState: baseState.messageListState,
          stepResult: { reason: 'abort', warnings: [], isContinued: false, signalPreempted: true },
          text: '',
          toolCalls: [],
        },
        toolResults: [],
        runId: RUN_ID,
        agentId: AGENT_ID,
        messageId: 'msg-1',
        state: baseState.state,
      },
      requestContext: new Map(),
    });
    expect(preemptedAbortMap.runAborted).toBe(true);

    // Cold worker with pubsub + queued signal must stop on terminal signalPreempted without draining.
    const drainSpy = vi.fn(async () => [{ id: 'sig-1', text: 'late signal' }]);
    const predicatePubsub = new EventEmitterPubSub();
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      drainPendingSignals: drainSpy,
    } as any);
    const coldPreemptedState = structuredClone({
      ...baseState,
      lastStepResult: { reason: 'other', warnings: [], isContinued: false, signalPreempted: true },
    });
    const shouldContinuePreempted = await predicate({
      inputData: coldPreemptedState,
      getInitData: () => ({
        runId: RUN_ID,
        runtimeBindingId: RUNTIME_BINDING_ID,
        agentId: AGENT_ID,
        options: {},
        state: baseState.state,
      }),
      getState: async () => ({}),
      setState: async () => {},
      requestContext: new Map(),
      [PUBSUB_SYMBOL]: predicatePubsub,
    });
    await predicatePubsub.close();
    expect(shouldContinuePreempted).toBe(false);
    expect(drainSpy).not.toHaveBeenCalled();

    // 6. Total deadline firing during async `stopWhen` stamps `state.deadlineTimeout` and routes
    //    the fatal timeout bail instead of collapsing into an ordinary 'abort'.
    const hookTimeoutCtrl = new AbortController();
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      abortSignal: hookTimeoutCtrl.signal,
      stopWhen: async () => {
        hookTimeoutCtrl.abort(new MastraTimeoutError({ timeoutType: 'total', timeoutMs: 450 }));
        return false;
      },
    } as any);
    const hookTimeoutState = structuredClone({
      ...baseState,
      terminalToolResult: undefined,
      accumulatedSteps: [{ text: '', toolCalls: [], toolResults: [], finishReason: 'tool-calls' }],
    });
    const hookContinue = await predicate({
      inputData: hookTimeoutState,
      getInitData: () => ({
        runId: RUN_ID,
        runtimeBindingId: RUNTIME_BINDING_ID,
        agentId: AGENT_ID,
        options: {},
        state: baseState.state,
      }),
      getState: async () => ({}),
      setState: async () => {},
      requestContext: new Map(),
    });
    expect(hookContinue).toBe(true);
    expect((hookTimeoutState as any).deadlineTimeout).toEqual({ timeoutType: 'total', timeoutMs: 450 });

    // 7. Policy-denied synthetic result skips `toModelOutput` so a strict mapper cannot mask stop flags.
    const throwingMapper = vi.fn(() => {
      throw new Error('toModelOutput must not run on policy-denied synthetic string');
    });
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      tools: { [SERVER_TOOL]: { id: SERVER_TOOL, toModelOutput: throwingMapper } },
      outputProcessors: [],
      processorStates: new Map(),
    } as any);
    const { output: deniedOut } = await runMappingStep(
      [
        {
          toolCallId: SERVER_CALL_ID,
          toolName: SERVER_TOOL,
          args: SERVER_ARGS,
          disposition: 'denied',
          result: 'Tool "serverTool" was denied by the session permission policy.',
          runAborted: true,
        },
      ],
      [{ toolCallId: SERVER_CALL_ID, toolName: SERVER_TOOL, args: SERVER_ARGS }],
    );
    expect(throwingMapper).not.toHaveBeenCalled();
    expect(deniedOut.runAborted).toBe(true);
    expect(deniedOut.stepResult.isContinued).toBe(false);

    // 8. MODEL_STEP span marks interrupted when mappingError occurs under a run abort.
    const { observability: mappingObs, ended: mappingEnded } = captureOutcomeEvents();
    const mappingSpanMastra = new Mastra({ observability: mappingObs });
    const mappingObsInstance = mappingSpanMastra.observability!.getSelectedInstance({})!;
    const mappingStepSpan = mappingObsInstance.startSpan({
      type: SpanType.MODEL_STEP,
      name: 'model-step-mapping-error',
      outcome: null,
    });
    const mappingAbortCtrl = new AbortController();
    mappingAbortCtrl.abort(new Error('aborted during mapping'));
    globalRunRegistry.set(RUN_ID, { runtimeBindingId: RUNTIME_BINDING_ID, model: {} } as any, mappingSpanMastra);
    try {
      await runMappingStep(
        [
          {
            toolCallId: SERVER_CALL_ID,
            toolName: SERVER_TOOL,
            args: SERVER_ARGS,
            mappingError: { name: 'Error', message: 'mapper failed' },
            runAborted: true,
          },
        ],
        [{ toolCallId: SERVER_CALL_ID, toolName: SERVER_TOOL, args: SERVER_ARGS }],
        {
          mastra: mappingSpanMastra,
          stepSpanData: mappingStepSpan.snapshot(),
          abortSignal: mappingAbortCtrl.signal,
        },
      );
      expect(mappingEnded(SpanType.MODEL_STEP)).toMatchObject([{ outcome: 'interrupted' }]);
    } finally {
      globalRunRegistry.delete(RUN_ID, mappingSpanMastra);
    }
  });
});
