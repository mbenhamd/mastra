import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { Mock } from 'vitest';
import { z } from 'zod/v4';
import { MessageList } from '../../../agent/message-list';
import { noopLogger } from '../../../logger';
import { RequestContext } from '../../../request-context';
import { DefaultStepResult } from '../../../stream/aisdk/v5/output-helpers';
import { ToolStream } from '../../../tools/stream';
import { PUBSUB_SYMBOL, STREAM_FORMAT_SYMBOL } from '../../../workflows/constants';
import type { ExecuteFunctionParams } from '../../../workflows/step';
import { createStep } from '../../../workflows/workflow';
import { createLLMMappingStep } from './llm-mapping-step';

vi.mock('../../../workflows/workflow', () => ({
  createStep: (config: unknown) => config,
  Run: class {},
  Workflow: class {},
}));

type ToolCallOutput = {
  toolCallId: string;
  toolName: string;
  args: Record<string, any>;
  result?: any;
  error?: unknown;
  aborted?: boolean;
  providerMetadata?: Record<string, any>;
  providerExecuted?: boolean;
  resumeTargetToolCallId?: string;
  approvedArgs?: Record<string, any>;
  approval?: { id: string; approved: boolean; reason?: string };
  declinePublished?: true;
  declineBlocked?: { reason: string; retry?: boolean; metadata?: unknown; processorId?: string };
  declineFailure?: { error: unknown; serializedError?: true; published: boolean };
};

describe('createLLMMappingStep HITL behavior', () => {
  let controller: { enqueue: Mock };
  let messageList: MessageList;
  let llmExecutionStep: any;
  let bail: Mock;
  let getStepResultAsync: Mock;
  let llmMappingStep: ReturnType<typeof createLLMMappingStep>;

  // Helper function to create properly typed execute params
  const createExecuteParams = (
    inputData: ToolCallOutput[],
  ): ExecuteFunctionParams<{}, ToolCallOutput[], any, any, any> => ({
    runId: 'test-run',
    workflowId: 'test-workflow',
    mastra: {} as any,
    requestContext: new RequestContext(),
    state: {},
    setState: vi.fn(),
    retryCount: 1,
    tracingContext: {} as any,
    getInitData: vi.fn(),
    getStepResult: vi.fn(),
    getStepResultAsync,
    suspend: vi.fn(),
    bail,
    abort: vi.fn(),
    engine: 'default' as any,
    abortSignal: new AbortController().signal,
    writer: new ToolStream({
      prefix: 'tool',
      callId: 'test-call-id',
      name: 'test-tool',
      runId: 'test-run',
    }),
    validateSchemas: false,
    inputData,
    [PUBSUB_SYMBOL]: {} as any,
    [STREAM_FORMAT_SYMBOL]: undefined,
  });

  beforeEach(() => {
    controller = {
      enqueue: vi.fn(),
    };

    messageList = {
      get: {
        all: {
          aiV5: {
            model: () => [],
          },
        },
        input: {
          aiV5: {
            model: () => [],
          },
        },
        response: {
          aiV5: {
            model: () => [],
          },
        },
      },
      add: vi.fn(),
      updateToolInvocation: vi.fn(),
    } as unknown as MessageList;

    llmExecutionStep = createStep({
      id: 'test-llm-execution',
      inputSchema: z.any(),
      outputSchema: z.any(),
      execute: async () => ({
        stepResult: {
          isContinued: true,
          reason: undefined,
        },
        metadata: {},
      }),
    });

    bail = vi.fn(data => data);
    getStepResultAsync = vi.fn(async () => ({
      stepResult: {
        isContinued: true,
        reason: undefined,
      },
      metadata: {},
    }));

    llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: {
          generateId: () => 'test-message-id',
        },
      } as any,
      llmExecutionStep,
    );
  });

  it('should bail when ALL tools have no result (all HITL tools)', async () => {
    // Arrange: Two tools without execute function (HITL)
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'updateSummary',
        args: { summary: 'test' },
        result: undefined,
      },
      {
        toolCallId: 'call-2',
        toolName: 'updateDescription',
        args: { description: 'test' },
        result: undefined,
      },
    ];

    // Act
    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // Assert: Should bail (suspend execution) and NOT emit tool-result chunks
    expect(bail).toHaveBeenCalled();
    expect(controller.enqueue).not.toHaveBeenCalledWith(expect.objectContaining({ type: 'tool-result' }));
    expect(result.stepResult.isContinued).toBe(false);
  });

  it('should continue when ALL tools have results', async () => {
    // Arrange: Two tools with execute functions
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'updateTitle',
        args: { title: 'test' },
        result: { success: true },
      },
      {
        toolCallId: 'call-2',
        toolName: 'updateStatus',
        args: { status: 'active' },
        result: { success: true },
      },
    ];

    // Act
    await llmMappingStep.execute(createExecuteParams(inputData));

    // Assert: Should NOT bail and SHOULD emit tool-result for both tools
    expect(bail).not.toHaveBeenCalled();
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-result',
        payload: expect.objectContaining({
          toolCallId: 'call-1',
          result: { success: true },
        }),
      }),
    );
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-result',
        payload: expect.objectContaining({
          toolCallId: 'call-2',
          result: { success: true },
        }),
      }),
    );
  });

  it('should bail when SOME tools have results and SOME do not (mixed scenario)', async () => {
    // Arrange: One tool with execute, one without (the bug scenario)
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'updateTitle',
        args: { title: 'test' },
        result: { success: true }, // Has result (has execute function)
      },
      {
        toolCallId: 'call-2',
        toolName: 'updateSummary',
        args: { summary: 'test' },
        result: undefined, // No result (HITL, no execute function)
      },
    ];

    // Act
    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // Assert: Should bail (suspend execution) because updateSummary needs HITL
    expect(bail).toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(false);
    // ...but the tool that DID resolve must still be streamed and persisted before bailing,
    // otherwise its result is lost for good (issue #21637).
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'tool-result', payload: expect.objectContaining({ toolCallId: 'call-1' }) }),
    );
    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        toolInvocation: expect.objectContaining({ toolCallId: 'call-1', state: 'result' }),
      }),
    );
    // The still-pending tool must not be recorded or emitted.
    expect(controller.enqueue).not.toHaveBeenCalledWith(
      expect.objectContaining({ payload: expect.objectContaining({ toolCallId: 'call-2' }) }),
    );
    expect(messageList.updateToolInvocation).not.toHaveBeenCalledWith(
      expect.objectContaining({ toolInvocation: expect.objectContaining({ toolCallId: 'call-2' }) }),
    );
  });

  it('should flush a completed server tool result before bailing for a pending client tool (#21637)', async () => {
    // The reporter's scenario: the model calls a server-side tool (createTool with execute)
    // and a client-side tool (forwarded via toolsets, no execute) in the same step. The
    // server tool finishes before the stream closes; its result must reach the client and
    // the message list, or the client waits forever on an `input-available` part that never
    // resolves and history claims the tool never ran.
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-server',
        toolName: 'get_record',
        args: { id: '42' },
        result: { record: { id: '42', name: 'Acme' } },
      },
      {
        toolCallId: 'call-client',
        toolName: 'get_record_status',
        args: { id: '42' },
        result: undefined, // resolved later by the browser
      },
    ];

    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // The completed server tool is streamed as a terminal result...
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-result',
        payload: expect.objectContaining({
          toolCallId: 'call-server',
          toolName: 'get_record',
          result: { record: { id: '42', name: 'Acme' } },
        }),
      }),
    );
    // ...and committed to history so a later turn knows it ran.
    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        toolInvocation: expect.objectContaining({
          toolCallId: 'call-server',
          state: 'result',
          result: { record: { id: '42', name: 'Acme' } },
        }),
      }),
    );
    // The turn still ends so the pending client tool can be resolved by the client.
    expect(bail).toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(false);
  });

  it('should persist output-denied without publishing the decline the tool-call step already published (#20880)', async () => {
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-denied',
        toolName: 'sensitive-op',
        args: { action: 'delete' },
        result: undefined,
        approval: {
          id: 'approval-1',
          approved: false,
          reason: 'Tool call was not approved by the user',
        },
        declinePublished: true,
      },
    ];

    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-invocation',
        toolInvocation: expect.objectContaining({
          state: 'output-denied',
          toolCallId: 'call-denied',
          toolName: 'sensitive-op',
          approval: expect.objectContaining({ approved: false }),
        }),
      }),
    );
    expect(controller.enqueue).not.toHaveBeenCalledWith(expect.objectContaining({ type: 'tool-output-denied' }));
    expect(result.stepResult.isContinued).toBe(true);
  });

  it('publishes once, with its transform metadata, a decline restored without the published mark', async () => {
    // A batch that suspended before the tool-call step published its declines resumes from a
    // snapshot whose decline has no mark: nothing has published that decline yet.
    llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        tools: { 'sensitive-op': { transform: { transcript: { input: () => ({ action: '[redacted]' }) } } } },
        _internal: { generateId: () => 'test-message-id' },
      } as any,
      llmExecutionStep,
    );
    const approval = { id: 'approval-1', approved: false, reason: 'Not now' };
    const inputData: ToolCallOutput[] = [
      { toolCallId: 'call-denied', toolName: 'sensitive-op', args: { action: 'delete' }, approval },
    ];

    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        toolInvocation: expect.objectContaining({
          state: 'output-denied',
          toolCallId: 'call-denied',
          args: { action: 'delete' },
          approval,
        }),
        providerMetadata: {
          mastra: {
            toolPayloadTransform: expect.objectContaining({
              transcript: {
                'input-available': expect.objectContaining({ transformed: { action: '[redacted]' } }),
              },
            }),
          },
        },
      }),
    );
    expect(
      controller.enqueue.mock.calls.map(([chunk]) => chunk).filter(chunk => chunk.type === 'tool-output-denied'),
    ).toEqual([
      expect.objectContaining({
        runId: 'test-run',
        payload: { toolCallId: 'call-denied', toolName: 'sensitive-op', args: { action: 'delete' }, approval },
      }),
    ]);
    expect(result.stepResult.isContinued).toBe(true);
  });

  describe('a batch stopped at a decline a processor blocked', () => {
    const declineTripwire = { reason: 'decline blocked', processorId: 'decline-processor' };
    // A ran after its approval; the processor blocked B's decline, so C never started.
    const stoppedBatch = (): ToolCallOutput[] => [
      {
        toolCallId: 'call-a',
        toolName: 'approved-op',
        args: { n: 1 },
        result: { secret: 'a' },
        approval: { id: 'call-a', approved: true },
      },
      {
        toolCallId: 'call-b',
        toolName: 'sensitive-op',
        args: { n: 2 },
        approval: { id: 'call-b', approved: false, reason: 'No' },
        declinePublished: true,
        declineBlocked: declineTripwire,
      },
      { toolCallId: 'call-c', toolName: 'sensitive-op', args: { n: 3 } },
    ];
    const withOutputProcessor = (
      processOutputStream: (args: { part: any; abort: (reason?: string) => never }) => any,
    ) =>
      createLLMMappingStep(
        {
          models: {} as any,
          controller,
          messageList,
          runId: 'test-run',
          logger: noopLogger,
          processorStates: new Map(),
          outputProcessors: [{ id: 'result-processor', processOutputStream }],
          _internal: { generateId: () => 'test-message-id' },
        } as any,
        llmExecutionStep,
      );
    const enqueued = () => controller.enqueue.mock.calls.map(([chunk]) => chunk);
    const recordedCallIds = () =>
      (messageList.updateToolInvocation as Mock).mock.calls.map(([part]) => [
        part.toolInvocation.toolCallId,
        part.toolInvocation.state,
      ]);

    it('maps the calls before the decline through the processors, then ends the run with its tripwire', async () => {
      const step = withOutputProcessor(({ part }) =>
        part.type === 'tool-result' ? { ...part, payload: { ...part.payload, result: '[redacted]' } } : part,
      );

      await step.execute(createExecuteParams(stoppedBatch()));

      // A is published as the processor returned it, then the decline's tripwire ends the stream.
      expect(enqueued()).toEqual([
        expect.objectContaining({
          type: 'tool-result',
          payload: expect.objectContaining({ toolCallId: 'call-a', result: '[redacted]' }),
        }),
        { type: 'tripwire', payload: declineTripwire },
      ]);
      // A is recorded; the tool-call step recorded B, and C never ran.
      expect(recordedCallIds()).toEqual([['call-a', 'result']]);
      expect(bail).toHaveBeenCalledTimes(1);
      const [ended] = bail.mock.calls[0]!;
      expect(ended.stepResult).toMatchObject({ reason: 'tripwire', isContinued: false });
      expect(ended).not.toHaveProperty('terminalToolResult');
    });

    it('publishes one tripwire when a call before the decline already ended the run', async () => {
      const step = withOutputProcessor(({ part, abort }) =>
        part.type === 'tool-result' ? abort('result blocked') : part,
      );

      await step.execute(createExecuteParams(stoppedBatch()));

      expect(enqueued()).toEqual([
        expect.objectContaining({ type: 'tripwire', payload: expect.objectContaining({ reason: 'result blocked' }) }),
      ]);
      expect(bail).toHaveBeenCalledTimes(1);
      expect(bail.mock.calls[0]![0].stepResult).toMatchObject({ reason: 'tripwire', isContinued: false });
    });

    it('maps a call after the decline that had already started, so the work it did is kept', async () => {
      const step = withOutputProcessor(({ part }) => part);
      const [callA, callB] = stoppedBatch();
      // C started before the batch stopped (eager work the tool-call step adopted) and returned.
      const startedC = { toolCallId: 'call-c', toolName: 'plain-op', args: { n: 3 }, result: { done: 'c' } };

      await step.execute(createExecuteParams([callA!, callB!, startedC]));

      expect(enqueued()).toEqual([
        expect.objectContaining({ type: 'tool-result', payload: expect.objectContaining({ toolCallId: 'call-a' }) }),
        expect.objectContaining({ type: 'tool-result', payload: expect.objectContaining({ toolCallId: 'call-c' }) }),
        { type: 'tripwire', payload: declineTripwire },
      ]);
      expect(recordedCallIds()).toEqual([
        ['call-a', 'result'],
        ['call-c', 'result'],
      ]);
      expect(bail.mock.calls[0]![0].stepResult).toMatchObject({ reason: 'tripwire', isContinued: false });
    });

    describe('when the processor failed on the decline instead', () => {
      const failure = new Error('decline processor failed');
      const failedBatch = (): ToolCallOutput[] =>
        stoppedBatch().map(toolCall =>
          toolCall.toolCallId === 'call-b'
            ? {
                toolCallId: 'call-b',
                toolName: 'sensitive-op',
                args: { n: 2 },
                approval: { id: 'call-b', approved: false, reason: 'No' },
                declineFailure: { error: failure, published: false },
              }
            : toolCall,
        );

      it('maps the calls that ran through the processors once, then fails the run with the error', async () => {
        const step = withOutputProcessor(({ part }) =>
          part.type === 'tool-result' ? { ...part, payload: { ...part.payload, result: '[redacted]' } } : part,
        );

        await expect(step.execute(createExecuteParams(failedBatch()))).rejects.toBe(failure);

        // A is published once, as processed; B's decline and a tripwire never are; C never ran.
        expect(enqueued()).toEqual([
          expect.objectContaining({
            type: 'tool-result',
            payload: expect.objectContaining({ toolCallId: 'call-a', result: '[redacted]' }),
          }),
        ]);
        expect(recordedCallIds()).toEqual([['call-a', 'result']]);
        expect(bail).not.toHaveBeenCalled();
      });

      it('fails the run with the error, publishing and recording nothing, for a single declined call', async () => {
        const step = withOutputProcessor(({ part }) => part);
        const [, callB] = failedBatch();

        await expect(step.execute(createExecuteParams([callB!]))).rejects.toBe(failure);

        expect(enqueued()).toEqual([]);
        expect(recordedCallIds()).toEqual([]);
        expect(messageList.add).not.toHaveBeenCalled();
        expect(bail).not.toHaveBeenCalled();
      });

      it('fails the run, after mapping the calls that ran, for a processor that rejected without a reason', async () => {
        const step = withOutputProcessor(({ part }) => part);
        const batch = failedBatch().map(toolCall =>
          toolCall.toolCallId === 'call-b'
            ? { ...toolCall, declineFailure: { error: undefined, published: false } }
            : toolCall,
        );

        await expect(step.execute(createExecuteParams(batch))).rejects.toBeUndefined();

        // The decline is not mistaken for one an earlier version left unpublished: it is neither
        // published nor recorded, and A is still published and recorded once.
        expect(enqueued()).toEqual([
          expect.objectContaining({ type: 'tool-result', payload: expect.objectContaining({ toolCallId: 'call-a' }) }),
        ]);
        expect(recordedCallIds()).toEqual([['call-a', 'result']]);
        expect(bail).not.toHaveBeenCalled();
      });

      it('maps the calls that ran once, without publishing again a decline onChunk failed on, then fails with its error', async () => {
        const onChunkFailure = new Error('onChunk failed');
        const step = withOutputProcessor(({ part }) =>
          part.type === 'tool-result' ? { ...part, payload: { ...part.payload, result: '[redacted]' } } : part,
        );
        const batch = failedBatch().map(toolCall =>
          toolCall.toolCallId === 'call-b'
            ? {
                ...toolCall,
                declinePublished: true as const,
                declineFailure: { error: onChunkFailure, published: true },
              }
            : toolCall,
        );

        await expect(step.execute(createExecuteParams(batch))).rejects.toBe(onChunkFailure);

        expect(enqueued()).toEqual([
          expect.objectContaining({
            type: 'tool-result',
            payload: expect.objectContaining({ toolCallId: 'call-a', result: '[redacted]' }),
          }),
        ]);
        expect(recordedCallIds()).toEqual([['call-a', 'result']]);
        expect(bail).not.toHaveBeenCalled();
      });

      it('keeps the ending of a call before the decline whose own processing ended the run', async () => {
        const step = withOutputProcessor(({ part, abort }) =>
          part.type === 'tool-result' ? abort('result blocked') : part,
        );

        await step.execute(createExecuteParams(failedBatch()));

        expect(enqueued()).toEqual([
          expect.objectContaining({ type: 'tripwire', payload: expect.objectContaining({ reason: 'result blocked' }) }),
        ]);
        expect(bail).toHaveBeenCalledTimes(1);
        expect(bail.mock.calls[0]![0].stepResult).toMatchObject({ reason: 'tripwire', isContinued: false });
      });
    });
  });

  describe('a decline an earlier version left unpublished, whose publication fails', () => {
    // A was declined before an upgrade and restored without the published mark; B ran after its approval.
    const restoredDecline: ToolCallOutput = {
      toolCallId: 'call-a',
      toolName: 'sensitive-op',
      args: { n: 1 },
      approval: { id: 'call-a', approved: false, reason: 'No' },
    };
    const approvedResult: ToolCallOutput = {
      toolCallId: 'call-b',
      toolName: 'approved-op',
      args: { n: 2 },
      result: 'b done',
      approval: { id: 'call-b', approved: true },
    };
    // A failed call turns the mapping step to its first branch (errors and pending calls).
    const failedCall: ToolCallOutput = {
      toolCallId: 'call-c',
      toolName: 'broken-op',
      args: { n: 3 },
      error: new Error('c failed'),
    };
    const mapper = (
      processOutputStream: (args: { part: any; abort: (reason?: string) => never }) => any,
      onChunk?: (chunk: any) => Promise<void>,
    ) =>
      createLLMMappingStep(
        {
          models: {} as any,
          controller,
          messageList,
          runId: 'test-run',
          logger: noopLogger,
          processorStates: new Map(),
          outputProcessors: [{ id: 'result-processor', processOutputStream }],
          options: onChunk ? { onChunk } : undefined,
          _internal: { generateId: () => 'test-message-id' },
        } as any,
        llmExecutionStep,
      );
    const enqueued = () => controller.enqueue.mock.calls.map(([chunk]) => [chunk.type, chunk.payload?.toolCallId]);
    const recordedCallIds = () =>
      (messageList.updateToolInvocation as Mock).mock.calls.map(([part]) => [
        part.toolInvocation.toolCallId,
        part.toolInvocation.state,
      ]);
    const processorFailure = new Error('cannot process the old decline');
    const throwOnDecline = ({ part }: { part: any }) => {
      if (part.type === 'tool-output-denied') throw processorFailure;
      return part;
    };

    it.each([
      { branch: 'all calls settled', batch: [restoredDecline, approvedResult], expected: [['tool-result', 'call-b']] },
      {
        branch: 'a call failed',
        batch: [restoredDecline, approvedResult, failedCall],
        expected: [
          ['tool-error', 'call-c'],
          ['tool-result', 'call-b'],
        ],
      },
    ])(
      'keeps a decline a processor fails on private, maps the calls that ran, then fails the run ($branch)',
      async ({ batch, expected }) => {
        await expect(mapper(throwOnDecline).execute(createExecuteParams(batch))).rejects.toBe(processorFailure);

        expect(enqueued()).toEqual(expected);
        expect(recordedCallIds()).toEqual(
          expected.map(([type, id]) => [id, type === 'tool-error' ? 'output-error' : 'result']),
        );
        expect(bail).not.toHaveBeenCalled();
      },
    );

    it('fails the run, processing the decline once, for a processor that rejects without a reason', async () => {
      let declines = 0;
      const step = mapper(({ part }) => {
        if (part.type !== 'tool-output-denied') return part;
        return ++declines === 1 ? Promise.reject() : part;
      });

      await expect(step.execute(createExecuteParams([restoredDecline, approvedResult]))).rejects.toBeUndefined();

      expect(declines).toBe(1);
      expect(enqueued()).toEqual([['tool-result', 'call-b']]);
      expect(recordedCallIds()).toEqual([['call-b', 'result']]);
    });

    it('records a decline onChunk fails on once, maps the calls that ran, then fails the run with its error', async () => {
      const onChunkFailure = new Error('onChunk failed');
      const onChunk = vi.fn(async (chunk: { type: string }) => {
        if (chunk.type === 'tool-output-denied') throw onChunkFailure;
      });
      const step = mapper(({ part }) => part, onChunk);

      await expect(step.execute(createExecuteParams([restoredDecline, approvedResult]))).rejects.toBe(onChunkFailure);

      expect(enqueued()).toEqual([
        ['tool-output-denied', 'call-a'],
        ['tool-result', 'call-b'],
      ]);
      expect(recordedCallIds()).toEqual([
        ['call-a', 'output-denied'],
        ['call-b', 'result'],
      ]);
      expect(onChunk.mock.calls.map(([chunk]) => chunk.type)).toEqual(['tool-output-denied', 'tool-result']);
    });

    it.each([
      {
        branch: 'all calls settled',
        batch: [restoredDecline, approvedResult],
        expected: [['tool-result', 'call-b']],
        recorded: [
          ['call-a', 'output-denied'],
          ['call-b', 'result'],
        ],
      },
      {
        branch: 'a call failed',
        batch: [restoredDecline, approvedResult, failedCall],
        expected: [
          ['tool-error', 'call-c'],
          ['tool-result', 'call-b'],
        ],
        recorded: [
          ['call-c', 'output-error'],
          ['call-a', 'output-denied'],
          ['call-b', 'result'],
        ],
      },
    ])(
      'keeps a decline a processor blocks private, maps the calls that ran, then ends the run with its tripwire ($branch)',
      async ({ batch, expected, recorded }) => {
        const onChunk = vi.fn(async (_chunk: { type: string }) => {});
        const step = mapper(
          ({ part, abort }) => (part.type === 'tool-output-denied' ? abort('decline blocked') : part),
          onChunk,
        );

        await step.execute(createExecuteParams(batch));

        // B is published once, ahead of the tripwire that ends the stream; the decline never is.
        expect(enqueued()).toEqual([...expected, ['tripwire', undefined]]);
        expect(controller.enqueue.mock.calls.at(-1)![0].payload).toMatchObject({ reason: 'decline blocked' });
        expect(onChunk.mock.calls.map(([chunk]) => chunk.type)).toEqual(expected.map(([type]) => type));
        expect(recordedCallIds()).toEqual(recorded);
        // The iteration ends the run: no later model step or tool runs.
        expect(bail).toHaveBeenCalledTimes(1);
        const [ended] = bail.mock.calls[0]!;
        expect(ended.stepResult).toMatchObject({ reason: 'tripwire', isContinued: false });
        expect(ended).not.toHaveProperty('terminalToolResult');
      },
    );

    it('publishes one tripwire when a call that ran had already ended the run, and still ends it', async () => {
      const step = mapper(({ part, abort }) =>
        part.type === 'tool-output-denied'
          ? abort('decline blocked')
          : part.type === 'tool-result'
            ? abort('result blocked')
            : part,
      );

      await step.execute(createExecuteParams([restoredDecline, approvedResult]));

      expect(controller.enqueue.mock.calls.map(([chunk]) => [chunk.type, chunk.payload?.reason])).toEqual([
        ['tripwire', 'result blocked'],
      ]);
      expect(bail).toHaveBeenCalledTimes(1);
      expect(bail.mock.calls[0]![0].stepResult).toMatchObject({ reason: 'tripwire', isContinued: false });
    });
  });

  it('should emit tool-error for tools with errors and continue the loop for self-recovery', async () => {
    // Arrange: Tools without results but with errors
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'brokenTool',
        args: { param: 'test' },
        result: undefined,
        error: new Error('Tool execution failed'),
      },
    ];

    // Act
    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // Assert: Should emit tool-error chunk
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-error',
        payload: expect.objectContaining({
          toolCallId: 'call-1',
          error: expect.any(Error),
        }),
      }),
    );
    // Should NOT bail — the agentic loop should continue so the model can see the error and retry
    expect(bail).not.toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(true);
    // Should record the failure as `output-error` with the message in `errorText`,
    // not as a successful `result`, so it stays distinguishable on recall/replay.
    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-invocation',
        toolInvocation: expect.objectContaining({
          state: 'output-error',
          toolCallId: 'call-1',
          toolName: 'brokenTool',
          errorText: 'Tool execution failed',
        }),
      }),
    );
  });

  it('should NOT record a result and should bail when a tool was aborted (no fabricated success)', async () => {
    // An `aborted` tool (cancelled by request abort) has no result/error. It must not be
    // recorded as a result, emit a tool-error, or be mistaken for a pending HITL tool —
    // the loop bails, leaving the call incomplete.
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'slowServerTool',
        args: { q: 'important' },
        result: undefined,
        aborted: true,
      },
    ];

    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // No fabricated success: the message history is never updated with a result for the
    // aborted call (this is what gets persisted, so it is the meaningful assertion).
    expect(messageList.updateToolInvocation).not.toHaveBeenCalled();
    // No result/error chunks emitted for the aborted call.
    expect(controller.enqueue).not.toHaveBeenCalledWith(expect.objectContaining({ type: 'tool-result' }));
    expect(controller.enqueue).not.toHaveBeenCalledWith(expect.objectContaining({ type: 'tool-error' }));
    // The loop ends rather than continuing or suspending for input that will never arrive.
    expect(bail).toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(false);
  });

  it('should not let an aborted tool force a suspend when a real error needs the loop to continue', async () => {
    // An aborted tool is neither a retryable error nor a pending HITL call. Sharing a turn
    // with a genuinely errored tool, it must not be misclassified as pending HITL and
    // suppress the loop continuation that lets the model recover from the real error.
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'aborted-1',
        toolName: 'slowServerTool',
        args: { q: 'important' },
        result: undefined,
        aborted: true,
      },
      {
        toolCallId: 'err-1',
        toolName: 'brokenTool',
        args: { param: 'test' },
        result: undefined,
        error: new Error('Tool execution failed'),
      },
    ];

    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // The real error is surfaced and the loop continues (self-recovery), rather than bailing.
    expect(bail).not.toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(true);
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'tool-error', payload: expect.objectContaining({ toolCallId: 'err-1' }) }),
    );
    // The aborted tool itself is never recorded as a result.
    expect(messageList.updateToolInvocation).not.toHaveBeenCalledWith(
      expect.objectContaining({ toolInvocation: expect.objectContaining({ toolCallId: 'aborted-1' }) }),
    );
  });

  it('should keep a pending client tool suspendable while NOT recording an aborted server tool', async () => {
    // The reporter's scenario: a server tool aborted in the same turn as a pending client
    // (HITL) tool. The client tool must still drive the bail/suspend (so it can resume via
    // addToolOutput), but the aborted server tool must not be recorded as a result.
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'srv-1',
        toolName: 'slowServerTool',
        args: { q: 'important' },
        result: undefined,
        aborted: true,
      },
      {
        toolCallId: 'cli-1',
        toolName: 'clientTool',
        args: { topic: 'x' },
        result: undefined, // pending HITL, resolved later from the browser
      },
    ];

    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // Bail (suspend) so the pending client tool can be resumed.
    expect(bail).toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(false);
    // The aborted server tool is never recorded as a result, and no error/result chunk is emitted.
    expect(messageList.updateToolInvocation).not.toHaveBeenCalled();
    expect(controller.enqueue).not.toHaveBeenCalledWith(expect.objectContaining({ type: 'tool-result' }));
    expect(controller.enqueue).not.toHaveBeenCalledWith(expect.objectContaining({ type: 'tool-error' }));
  });

  it('should continue the agentic loop (not bail) when all errors are tool-not-found', async () => {
    // Arrange: Tool call with ToolNotFoundError (set by tool-call-step when tool name is hallucinated)
    const { ToolNotFoundError } = await import('../errors');
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'creating:view',
        args: { param: 'test' },
        result: undefined,
        error: new ToolNotFoundError(
          'Tool "creating:view" not found. Available tools: view, list. Call tools by their exact name only.',
        ),
      },
    ];

    // Act
    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // Assert: Should NOT bail — the agentic loop should continue so the model can self-correct
    expect(bail).not.toHaveBeenCalled();
    // Should still emit tool-error chunk so the error is visible in the stream
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-error',
        payload: expect.objectContaining({
          toolCallId: 'call-1',
          error: expect.any(Error),
        }),
      }),
    );
    // Should update the tool invocation in the messageList so the model can see it
    expect(messageList.updateToolInvocation).toHaveBeenCalled();
    // isContinued should be true to keep the loop going
    expect(result.stepResult.isContinued).toBe(true);
  });

  it('should sanitize invalid tool names before persisting tool-error history', async () => {
    const { ToolNotFoundError } = await import('../errors');
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: '$FUNCTION_NAME',
        args: { param: 'test' },
        result: undefined,
        error: new ToolNotFoundError('Tool "$FUNCTION_NAME" not found.'),
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-invocation',
        toolInvocation: expect.objectContaining({
          toolCallId: 'call-1',
          toolName: 'unknown_tool',
        }),
      }),
    );
  });

  it('should emit successful tool results alongside tool-not-found errors in the same turn', async () => {
    // Arrange: One valid tool with result + one hallucinated tool-not-found error
    const { ToolNotFoundError } = await import('../errors');
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'existingTool',
        args: { param: 'test' },
        result: { success: true },
      },
      {
        toolCallId: 'call-2',
        toolName: 'creating:view',
        args: { param: 'test' },
        result: undefined,
        error: new ToolNotFoundError(
          'Tool "creating:view" not found. Available tools: existingTool. Call tools by their exact name only.',
        ),
      },
    ];

    // Act
    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // Assert: Should NOT bail — this is a tool-not-found scenario
    expect(bail).not.toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(true);

    // Should emit tool-error for the hallucinated tool
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-error',
        payload: expect.objectContaining({
          toolCallId: 'call-2',
          toolName: 'creating:view',
        }),
      }),
    );

    // Should also emit tool-result for the successful tool
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-result',
        payload: expect.objectContaining({
          toolCallId: 'call-1',
          toolName: 'existingTool',
          result: { success: true },
        }),
      }),
    );

    // Should update both error and result tool invocations in the messageList
    expect(messageList.updateToolInvocation).toHaveBeenCalledTimes(2);
  });

  it('should bail when tool-not-found errors are mixed with pending HITL tools', async () => {
    // Arrange: One hallucinated tool (ToolNotFoundError) + one HITL tool (no result, no error)
    const { ToolNotFoundError } = await import('../errors');
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'creating:view',
        args: { param: 'test' },
        result: undefined,
        error: new ToolNotFoundError('Tool "creating:view" not found.'),
      },
      {
        toolCallId: 'call-2',
        toolName: 'updateSummary',
        args: { summary: 'test' },
        result: undefined, // No result (HITL, no execute function)
      },
    ];

    // Act
    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // Assert: Should bail (suspend) because HITL tool needs human input,
    // even though the other error is a tool-not-found
    expect(bail).toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(false);
  });

  it('should continue when provider-executed tools are mixed with regular tools', async () => {
    // Arrange: One regular tool with result + one provider-executed tool with fallback result
    // This is the scenario from #13125 — after the fix in tool-call-step, provider-executed
    // tools get a non-undefined result, so they should not trigger the bail path
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'get_company_info',
        args: { name: 'test' },
        result: { company: 'Acme' },
      },
      {
        toolCallId: 'call-2',
        toolName: 'web_search_20250305',
        args: { query: 'test' },
        result: { providerExecuted: true, toolName: 'web_search_20250305' },
        providerExecuted: true,
      },
    ];

    // Act
    await llmMappingStep.execute(createExecuteParams(inputData));

    // Assert: Should NOT bail — both tools have results
    expect(bail).not.toHaveBeenCalled();
    // Should emit tool-result for both tools
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-result',
        payload: expect.objectContaining({
          toolCallId: 'call-1',
          result: { company: 'Acme' },
        }),
      }),
    );
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-result',
        payload: expect.objectContaining({
          toolCallId: 'call-2',
          result: { providerExecuted: true, toolName: 'web_search_20250305' },
        }),
      }),
    );
  });

  it('should continue the loop when errors are a mix of tool-not-found and other errors', async () => {
    // Arrange: One tool-not-found error and one execution error
    const { ToolNotFoundError } = await import('../errors');
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'creating:view',
        args: { param: 'test' },
        result: undefined,
        error: new ToolNotFoundError('Tool "creating:view" not found.'),
      },
      {
        toolCallId: 'call-2',
        toolName: 'existingTool',
        args: { param: 'test' },
        result: undefined,
        error: new Error('Execution timeout'),
      },
    ];

    // Act
    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // Assert: Should NOT bail — error messages are in the messageList,
    // the model can see them and self-correct or retry
    expect(bail).not.toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(true);
  });
});

describe('createLLMMappingStep tool execution error self-recovery (issue #9815)', () => {
  let controller: { enqueue: Mock };
  let messageList: MessageList;
  let llmExecutionStep: any;
  let bail: Mock;
  let getStepResultAsync: Mock;
  let llmMappingStep: ReturnType<typeof createLLMMappingStep>;

  const createExecuteParams = (
    inputData: ToolCallOutput[],
  ): ExecuteFunctionParams<{}, ToolCallOutput[], any, any, any> => ({
    runId: 'test-run',
    workflowId: 'test-workflow',
    mastra: {} as any,
    requestContext: new RequestContext(),
    state: {},
    setState: vi.fn(),
    retryCount: 1,
    tracingContext: {} as any,
    getInitData: vi.fn(),
    getStepResult: vi.fn(),
    getStepResultAsync,
    suspend: vi.fn(),
    bail,
    abort: vi.fn(),
    engine: 'default' as any,
    abortSignal: new AbortController().signal,
    writer: new ToolStream({
      prefix: 'tool',
      callId: 'test-call-id',
      name: 'test-tool',
      runId: 'test-run',
    }),
    validateSchemas: false,
    inputData,
    [PUBSUB_SYMBOL]: {} as any,
    [STREAM_FORMAT_SYMBOL]: undefined,
  });

  beforeEach(() => {
    controller = {
      enqueue: vi.fn(),
    };

    messageList = {
      get: {
        all: {
          aiV5: {
            model: () => [],
          },
        },
        input: {
          aiV5: {
            model: () => [],
          },
        },
        response: {
          aiV5: {
            model: () => [],
          },
        },
      },
      add: vi.fn(),
      updateToolInvocation: vi.fn(),
    } as unknown as MessageList;

    llmExecutionStep = createStep({
      id: 'test-llm-execution',
      inputSchema: z.any(),
      outputSchema: z.any(),
      execute: async () => ({
        stepResult: {
          isContinued: true,
          reason: undefined,
        },
        metadata: {},
      }),
    });

    bail = vi.fn(data => data);
    getStepResultAsync = vi.fn(async () => ({
      stepResult: {
        isContinued: true,
        reason: undefined,
      },
      metadata: {},
    }));

    llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: {
          generateId: () => 'test-message-id',
        },
      } as any,
      llmExecutionStep,
    );
  });

  it('should continue the agentic loop when a tool throws an execution error, allowing the model to self-recover', async () => {
    // Issue #9815: When a tool execution fails (e.g., invalid args, runtime error),
    // the error should be returned to the model so it can self-correct,
    // NOT bail and terminate the agentic loop.
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'myTool',
        args: { invalidParam: 'wrong type' },
        result: undefined,
        error: new Error('Invalid arguments: expected "count" to be a number, got string'),
      },
    ];

    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // The error should be emitted as a tool-error chunk
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-error',
        payload: expect.objectContaining({
          toolCallId: 'call-1',
          toolName: 'myTool',
          error: expect.any(Error),
        }),
      }),
    );

    // The error should be updated in the messageList so the model can see it
    expect(messageList.updateToolInvocation).toHaveBeenCalled();

    // CRITICAL: The loop should NOT bail — it should continue so the model can self-correct
    expect(bail).not.toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(true);
  });

  it('should continue the loop when a tool execution error occurs alongside successful tool results', async () => {
    // Mixed scenario: one tool succeeds, one throws at runtime.
    // The model should see both the success and the error, and be allowed to retry.
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'fetchData',
        args: { url: 'https://example.com' },
        result: { data: 'some content' },
      },
      {
        toolCallId: 'call-2',
        toolName: 'processData',
        args: { data: null },
        result: undefined,
        error: new Error('Cannot process null data'),
      },
    ];

    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // Should emit tool-error for the failed tool
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-error',
        payload: expect.objectContaining({
          toolCallId: 'call-2',
          toolName: 'processData',
        }),
      }),
    );

    // Should also emit tool-result for the successful tool
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-result',
        payload: expect.objectContaining({
          toolCallId: 'call-1',
          toolName: 'fetchData',
          result: { data: 'some content' },
        }),
      }),
    );

    // Both error and success tool invocations should be updated in messageList
    expect(messageList.updateToolInvocation).toHaveBeenCalled();

    // Loop should continue for self-recovery
    expect(bail).not.toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(true);
  });

  it('should persist a decline when it occurs alongside a tool execution error', async () => {
    (messageList.updateToolInvocation as Mock).mockImplementation(
      part => part.toolInvocation.toolCallId !== 'call-denied',
    );
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-error',
        toolName: 'failingTool',
        args: {},
        error: new Error('Tool failed'),
      },
      {
        toolCallId: 'call-denied',
        toolName: 'sensitiveTool',
        args: { operation: 'delete' },
        approval: { id: 'approval-denied', approved: false, reason: 'Not safe' },
        declinePublished: true,
      },
    ];

    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        toolInvocation: expect.objectContaining({
          state: 'output-denied',
          toolCallId: 'call-denied',
          approval: { id: 'approval-denied', approved: false, reason: 'Not safe' },
        }),
      }),
    );
    expect(messageList.add).toHaveBeenCalledWith(
      expect.objectContaining({
        role: 'assistant',
        content: expect.objectContaining({
          parts: [
            expect.objectContaining({
              toolInvocation: expect.objectContaining({
                state: 'output-denied',
                toolCallId: 'call-denied',
              }),
            }),
          ],
        }),
      }),
      'response',
    );
    expect(controller.enqueue).not.toHaveBeenCalledWith(expect.objectContaining({ type: 'tool-output-denied' }));
    expect(bail).not.toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(true);
  });

  it('should persist a decline before bailing for another pending HITL call', async () => {
    const callOrder: string[] = [];
    (messageList.updateToolInvocation as Mock).mockImplementation(part => {
      if (part.toolInvocation.toolCallId === 'call-denied') {
        callOrder.push('attempt-denial-update');
        return false;
      }
      return true;
    });
    (messageList.add as Mock).mockImplementation((_message, source) => {
      if (source === 'response') callOrder.push('persist-denial-fallback');
    });
    bail.mockImplementation(data => {
      callOrder.push('bail');
      return data;
    });
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-error',
        toolName: 'failingTool',
        args: {},
        error: new Error('Tool failed'),
      },
      {
        toolCallId: 'call-denied',
        toolName: 'sensitiveTool',
        args: { operation: 'delete' },
        approval: { id: 'approval-denied', approved: false, reason: 'Not safe' },
        declinePublished: true,
      },
      {
        toolCallId: 'call-pending',
        toolName: 'awaitingHuman',
        args: {},
      },
    ];

    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        toolInvocation: expect.objectContaining({
          state: 'output-denied',
          toolCallId: 'call-denied',
          approval: { id: 'approval-denied', approved: false, reason: 'Not safe' },
        }),
      }),
    );
    expect(messageList.add).toHaveBeenCalled();
    expect(bail).toHaveBeenCalled();
    expect(callOrder.indexOf('attempt-denial-update')).toBeGreaterThanOrEqual(0);
    expect(callOrder.indexOf('persist-denial-fallback')).toBeGreaterThan(callOrder.indexOf('attempt-denial-update'));
    expect(callOrder.indexOf('persist-denial-fallback')).toBeLessThan(callOrder.indexOf('bail'));
    expect(result.stepResult.isContinued).toBe(false);
  });

  it('should deny the original approval and resolve its synthetic resume invocation', async () => {
    const toModelOutput = vi.fn(() => {
      throw new Error('must not map a denial as tool output');
    });
    const displayInputTransform = vi.fn(() => ({ token: '[redacted]' }));
    const displayOutputTransform = vi.fn(() => ({ result: '[redacted]' }));
    const transcriptInputTransform = vi.fn(() => ({ token: '[redacted]' }));
    messageList = new MessageList({ threadId: 'test-thread', resourceId: 'test-resource' });
    const updateToolInvocation = vi.spyOn(messageList, 'updateToolInvocation');
    llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        tools: {
          sensitiveTool: {
            toModelOutput,
            transform: {
              display: {
                input: displayInputTransform,
                output: displayOutputTransform,
              },
              transcript: {
                input: transcriptInputTransform,
              },
            },
          },
        },
        _internal: { generateId: () => 'test-message-id' },
      } as any,
      llmExecutionStep,
    );
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'provider-resume-call',
        resumeTargetToolCallId: 'original-pending-call',
        toolName: 'sensitiveTool',
        args: { token: 'PRIVATE-ORIGINAL-TOKEN' },
        approvedArgs: { token: 'PRIVATE-APPROVED-TOKEN' },
        approval: { id: 'approval-original', approved: false, reason: 'Not safe' },
        declinePublished: true,
        // The input transform metadata the tool-call step computed when it published the decline.
        providerMetadata: {
          mastra: {
            toolPayloadTransform: {
              display: { 'input-available': { transformed: { token: '[redacted]' } } },
              transcript: { 'input-available': { transformed: { token: '[redacted]' } } },
            },
          },
        },
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    expect(updateToolInvocation).toHaveBeenNthCalledWith(
      1,
      expect.objectContaining({
        toolInvocation: expect.objectContaining({
          state: 'output-denied',
          toolCallId: 'original-pending-call',
          args: { token: 'PRIVATE-APPROVED-TOKEN' },
          approval: { id: 'approval-original', approved: false, reason: 'Not safe' },
        }),
      }),
      undefined,
      { replaceArgs: true },
    );
    expect(updateToolInvocation).toHaveBeenNthCalledWith(
      2,
      expect.objectContaining({
        toolInvocation: expect.objectContaining({
          state: 'result',
          toolCallId: 'provider-resume-call',
          result: 'Not safe',
        }),
      }),
    );

    const liveToolParts = messageList.get.all
      .db()
      .flatMap(message => message.content.parts ?? [])
      .filter(part => part.type === 'tool-invocation');
    expect(liveToolParts).toHaveLength(2);
    expect(liveToolParts).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          toolInvocation: expect.objectContaining({
            state: 'output-denied',
            toolCallId: 'original-pending-call',
            args: { token: 'PRIVATE-APPROVED-TOKEN' },
          }),
        }),
        expect.objectContaining({
          toolInvocation: expect.objectContaining({
            state: 'result',
            toolCallId: 'provider-resume-call',
            args: { token: 'PRIVATE-ORIGINAL-TOKEN' },
            result: 'Not safe',
          }),
        }),
      ]),
    );

    const serializedToolParts = messageList
      .drainUnsavedMessages()
      .flatMap(message => message.content.parts ?? [])
      .filter(part => part.type === 'tool-invocation');
    expect(serializedToolParts).toHaveLength(2);
    expect(serializedToolParts).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          toolInvocation: expect.objectContaining({
            state: 'output-denied',
            toolCallId: 'original-pending-call',
            args: { token: '[redacted]' },
          }),
        }),
        expect.objectContaining({
          toolInvocation: expect.objectContaining({
            state: 'result',
            toolCallId: 'provider-resume-call',
            args: { token: '[redacted]' },
            result: 'Not safe',
          }),
        }),
      ]),
    );
    // The tool-call step published the decline; this step only persists it, with the transform
    // metadata the step carried, without running any transform again.
    expect(controller.enqueue).not.toHaveBeenCalled();
    expect(displayInputTransform).not.toHaveBeenCalled();
    expect(transcriptInputTransform).not.toHaveBeenCalled();
    expect(displayOutputTransform).not.toHaveBeenCalled();
    expect(toModelOutput).not.toHaveBeenCalled();
  });

  it('should persist an approved model resume on both the original and synthetic calls', async () => {
    messageList = new MessageList({ threadId: 'test-thread', resourceId: 'test-resource' });
    messageList.add(
      {
        id: 'original-message',
        role: 'assistant',
        createdAt: new Date(),
        content: {
          format: 2,
          parts: [
            {
              type: 'tool-invocation',
              toolInvocation: {
                state: 'call',
                toolCallId: 'original-pending-call',
                toolName: 'sensitiveTool',
                args: { operation: 'delete' },
              },
            },
          ],
        },
      },
      'response',
    );
    const updateToolInvocation = vi.spyOn(messageList, 'updateToolInvocation');
    llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: {
          generateId: () => 'test-message-id',
        },
      } as any,
      llmExecutionStep,
    );
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'provider-resume-call',
        resumeTargetToolCallId: 'original-pending-call',
        toolName: 'sensitiveTool',
        args: { operation: 'delete' },
        approvedArgs: { operation: 'archive' },
        result: { deleted: true },
        approval: { id: 'original-pending-call', approved: true, reason: 'Reviewed' },
        providerMetadata: {
          mastra: {
            toolPayloadTransform: {
              transcript: {
                'input-available': { transformed: { operation: 'redacted' } },
              },
            },
          },
        },
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    expect(updateToolInvocation).toHaveBeenNthCalledWith(
      1,
      expect.objectContaining({
        toolInvocation: expect.objectContaining({
          state: 'result',
          toolCallId: 'original-pending-call',
          args: { operation: 'archive' },
          result: { deleted: true },
          approval: { id: 'original-pending-call', approved: true, reason: 'Reviewed' },
        }),
      }),
      undefined,
      { replaceArgs: true },
    );
    expect(updateToolInvocation).toHaveBeenNthCalledWith(
      2,
      expect.objectContaining({
        toolInvocation: expect.objectContaining({
          state: 'result',
          toolCallId: 'provider-resume-call',
          result: { deleted: true },
        }),
      }),
    );
    expect(updateToolInvocation.mock.calls[1]?.[0].toolInvocation).not.toHaveProperty('approval');

    const liveToolPart = messageList.get.all
      .db()
      .flatMap(message => message.content.parts ?? [])
      .find(part => part.type === 'tool-invocation' && part.toolInvocation?.toolCallId === 'original-pending-call');
    expect(liveToolPart).toMatchObject({
      type: 'tool-invocation',
      toolInvocation: {
        state: 'result',
        args: { operation: 'archive' },
      },
    });

    const serializedToolPart = messageList
      .drainUnsavedMessages()
      .flatMap(message => message.content.parts ?? [])
      .find(part => part.type === 'tool-invocation' && part.toolInvocation?.toolCallId === 'original-pending-call');
    expect(serializedToolPart).toMatchObject({
      type: 'tool-invocation',
      toolInvocation: {
        state: 'result',
        args: { operation: 'redacted' },
      },
    });
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-result',
        payload: expect.objectContaining({
          toolCallId: 'provider-resume-call',
          result: { deleted: true },
        }),
      }),
    );
  });

  it.each([
    {
      name: 'original denial update misses',
      successfulUpdateId: 'provider-resume-call',
      fallbackId: 'original-pending-call',
      fallbackState: 'output-denied',
    },
    {
      name: 'synthetic result update misses',
      successfulUpdateId: 'original-pending-call',
      fallbackId: 'provider-resume-call',
      fallbackState: 'result',
    },
  ])('should persist exactly one fallback when the $name', async scenario => {
    (messageList.updateToolInvocation as Mock).mockImplementation(
      part => part.toolInvocation.toolCallId === scenario.successfulUpdateId,
    );
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'provider-resume-call',
        resumeTargetToolCallId: 'original-pending-call',
        toolName: 'sensitiveTool',
        args: { operation: 'delete' },
        approval: { id: 'approval-original', approved: false, reason: 'Not safe' },
        declinePublished: true,
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    expect(messageList.add).toHaveBeenCalledTimes(1);
    const fallbackPart = (messageList.add as Mock).mock.calls[0]?.[0].content.parts[0];
    expect(fallbackPart.toolInvocation).toMatchObject({
      state: scenario.fallbackState,
      toolCallId: scenario.fallbackId,
    });
    if (scenario.fallbackState === 'output-denied') {
      expect(fallbackPart.toolInvocation.approval).toEqual({
        id: 'approval-original',
        approved: false,
        reason: 'Not safe',
      });
    } else {
      expect(fallbackPart.toolInvocation).not.toHaveProperty('approval');
      expect(fallbackPart.toolInvocation.result).toBe('Not safe');
    }
  });

  it('should persist approval provenance when an approved tool throws', async () => {
    const approval = { id: 'call-approved', approved: true };
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-approved',
        toolName: 'approvedTool',
        args: {},
        error: new Error('Tool failed after approval'),
        approval,
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        toolInvocation: expect.objectContaining({
          state: 'output-error',
          toolCallId: 'call-approved',
          approval,
        }),
      }),
    );
  });

  it('should continue the loop when multiple tool execution errors occur in the same turn', async () => {
    // Multiple tools fail in the same turn. The model should see all errors and recover.
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'toolA',
        args: { x: 1 },
        result: undefined,
        error: new Error('Network timeout'),
      },
      {
        toolCallId: 'call-2',
        toolName: 'toolB',
        args: { y: 2 },
        result: undefined,
        error: new TypeError('Cannot read property "foo" of undefined'),
      },
    ];

    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // Both errors should be emitted as tool-error chunks
    expect(controller.enqueue).toHaveBeenCalledTimes(2);

    // Errors should be updated in messageList for the model to see
    expect(messageList.updateToolInvocation).toHaveBeenCalled();

    // Loop should continue — model should see the errors and adapt
    expect(bail).not.toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(true);
  });

  it('should continue and persist provider-executed result when tool-not-found co-occurs with provider-executed tool', async () => {
    // Arrange: One hallucinated tool (ToolNotFoundError) + one provider-executed tool with result
    const { ToolNotFoundError } = await import('../errors');
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'creating:view',
        args: { param: 'test' },
        result: undefined,
        error: new ToolNotFoundError('Tool "creating:view" not found.'),
      },
      {
        toolCallId: 'call-2',
        toolName: 'web_search_20250305',
        args: { query: 'test' },
        result: { providerExecuted: true, toolName: 'web_search_20250305' },
        providerExecuted: true,
      },
    ];

    // Act
    const result = await llmMappingStep.execute(createExecuteParams(inputData));

    // Assert: Should NOT bail — tool-not-found should self-correct
    expect(bail).not.toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(true);

    // Should only update the error tool invocation — provider-executed tools are handled by llm-execution-step
    expect(messageList.updateToolInvocation).toHaveBeenCalledTimes(1);
    const updatedPart = (messageList.updateToolInvocation as ReturnType<typeof vi.fn>).mock.calls[0][0];
    expect(updatedPart.toolInvocation.toolName).toBe('unknown_tool'); // sanitized from 'creating:view'
  });
});

describe('createLLMMappingStep provider-executed tool message filtering', () => {
  let controller: { enqueue: ReturnType<typeof vi.fn> };
  let messageList: MessageList;
  let llmExecutionStep: any;
  let bail: ReturnType<typeof vi.fn>;
  let getStepResultAsync: ReturnType<typeof vi.fn>;
  let llmMappingStep: ReturnType<typeof createLLMMappingStep>;

  const createExecuteParams = (
    inputData: ToolCallOutput[],
  ): ExecuteFunctionParams<{}, ToolCallOutput[], any, any, any> => ({
    runId: 'test-run',
    workflowId: 'test-workflow',
    mastra: {} as any,
    requestContext: new RequestContext(),
    state: {},
    setState: vi.fn(),
    retryCount: 1,
    tracingContext: {} as any,
    getInitData: vi.fn(),
    getStepResult: vi.fn(),
    getStepResultAsync,
    suspend: vi.fn(),
    bail,
    abort: vi.fn(),
    engine: 'default' as any,
    abortSignal: new AbortController().signal,
    writer: new ToolStream({
      prefix: 'tool',
      callId: 'test-call-id',
      name: 'test-tool',
      runId: 'test-run',
    }),
    validateSchemas: false,
    inputData,
    [PUBSUB_SYMBOL]: {} as any,
    [STREAM_FORMAT_SYMBOL]: undefined,
  });

  beforeEach(() => {
    controller = { enqueue: vi.fn() };

    messageList = {
      get: {
        all: { aiV5: { model: () => [] } },
        input: { aiV5: { model: () => [] } },
        response: { aiV5: { model: () => [] } },
      },
      add: vi.fn(),
      updateToolInvocation: vi.fn(),
    } as unknown as MessageList;

    llmExecutionStep = createStep({
      id: 'test-llm-execution',
      inputSchema: z.any(),
      outputSchema: z.any(),
      execute: async () => ({
        stepResult: { isContinued: true, reason: undefined },
        metadata: {},
      }),
    });

    bail = vi.fn(data => data);
    getStepResultAsync = vi.fn(async () => ({
      stepResult: { isContinued: true, reason: undefined },
      metadata: {},
    }));

    llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: {
          generateId: () => 'test-message-id',
        },
      } as any,
      llmExecutionStep,
    );
  });

  it('should only call updateToolInvocation for client-executed tools (provider-executed tools are handled by llm-execution-step)', async () => {
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'get_company_info',
        args: { name: 'test' },
        result: { company: 'Acme' },
      },
      {
        toolCallId: 'call-2',
        toolName: 'web_search_20250305',
        args: { query: 'test' },
        result: { providerExecuted: true, toolName: 'web_search_20250305' },
        providerExecuted: true,
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    // Only one updateToolInvocation call — for the client-executed tool
    expect(messageList.updateToolInvocation).toHaveBeenCalledTimes(1);
    const call = (messageList.updateToolInvocation as ReturnType<typeof vi.fn>).mock.calls[0][0];
    expect(call.toolInvocation.toolName).toBe('get_company_info');
  });

  it('should not call updateToolInvocation when only provider-executed tools are present', async () => {
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'web_search_20250305',
        args: { query: 'test' },
        result: { providerExecuted: true, toolName: 'web_search_20250305' },
        providerExecuted: true,
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    // No updateToolInvocation calls — provider tools are already state:'result' from llm-execution-step
    expect(messageList.updateToolInvocation).not.toHaveBeenCalled();
  });

  it('should emit stream chunks for provider-executed tools even though they are excluded from the client tool-result message', async () => {
    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'get_company_info',
        args: { name: 'test' },
        result: { company: 'Acme' },
      },
      {
        toolCallId: 'call-2',
        toolName: 'web_search_20250305',
        args: { query: 'test' },
        result: { providerExecuted: true, toolName: 'web_search_20250305' },
        providerExecuted: true,
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    // Stream chunks should be emitted for BOTH tools
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-result',
        payload: expect.objectContaining({ toolCallId: 'call-1' }),
      }),
    );
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-result',
        payload: expect.objectContaining({ toolCallId: 'call-2' }),
      }),
    );
  });
});

describe('createLLMMappingStep toModelOutput', () => {
  let controller: { enqueue: Mock };
  let messageList: MessageList;
  let llmExecutionStep: any;
  let bail: Mock;
  let getStepResultAsync: Mock;

  const createExecuteParams = (
    inputData: ToolCallOutput[],
  ): ExecuteFunctionParams<{}, ToolCallOutput[], any, any, any> => ({
    runId: 'test-run',
    workflowId: 'test-workflow',
    mastra: {} as any,
    requestContext: new RequestContext(),
    state: {},
    setState: vi.fn(),
    retryCount: 1,
    tracingContext: {} as any,
    getInitData: vi.fn(),
    getStepResult: vi.fn(),
    getStepResultAsync,
    suspend: vi.fn(),
    bail,
    abort: vi.fn(),
    engine: 'default' as any,
    abortSignal: new AbortController().signal,
    writer: new ToolStream({
      prefix: 'tool',
      callId: 'test-call-id',
      name: 'test-tool',
      runId: 'test-run',
    }),
    validateSchemas: false,
    inputData,
    [PUBSUB_SYMBOL]: {} as any,
    [STREAM_FORMAT_SYMBOL]: undefined,
  });

  beforeEach(() => {
    controller = { enqueue: vi.fn() };

    messageList = {
      get: {
        all: { aiV5: { model: () => [] } },
        input: { aiV5: { model: () => [] } },
        response: { aiV5: { model: () => [] } },
      },
      add: vi.fn(),
      updateToolInvocation: vi.fn(),
    } as unknown as MessageList;

    llmExecutionStep = createStep({
      id: 'test-llm-execution',
      inputSchema: z.any(),
      outputSchema: z.any(),
      execute: async () => ({
        stepResult: { isContinued: true, reason: undefined },
        metadata: {},
      }),
    });

    bail = vi.fn(data => data);
    getStepResultAsync = vi.fn(async () => ({
      stepResult: { isContinued: true, reason: undefined },
      metadata: {},
    }));
  });

  it('should call toModelOutput and store result on providerMetadata.mastra.modelOutput', async () => {
    const toModelOutputMock = vi.fn((output: unknown) => ({
      type: 'text',
      value: `Transformed: ${JSON.stringify(output)}`,
    }));

    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: { generateId: () => 'test-message-id' },
        tools: {
          weather: {
            execute: async () => ({ temperature: 72 }),
            toModelOutput: toModelOutputMock,
            inputSchema: z.object({ city: z.string() }),
          },
        },
      } as any,
      llmExecutionStep,
    );

    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'weather',
        args: { city: 'NYC' },
        result: { temperature: 72, conditions: 'sunny' },
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    // toModelOutput should have been called with the raw result
    expect(toModelOutputMock).toHaveBeenCalledWith({ temperature: 72, conditions: 'sunny' });

    // The tool invocation should be updated with providerMetadata.mastra.modelOutput
    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-invocation',
        toolInvocation: expect.objectContaining({
          toolCallId: 'call-1',
          result: { temperature: 72, conditions: 'sunny' }, // raw result preserved
        }),
        providerMetadata: expect.objectContaining({
          mastra: expect.objectContaining({
            modelOutput: {
              type: 'text',
              value: 'Transformed: {"temperature":72,"conditions":"sunny"}',
            },
          }),
        }),
      }),
    );

    // The emitted tool-result chunk should also carry modelOutput on providerMetadata
    // so harness consumers (e.g. mastracode TUI) can read it without going through the messageList.
    expect(controller.enqueue).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-result',
        payload: expect.objectContaining({
          toolCallId: 'call-1',
          providerMetadata: expect.objectContaining({
            mastra: expect.objectContaining({
              modelOutput: {
                type: 'text',
                value: 'Transformed: {"temperature":72,"conditions":"sunny"}',
              },
            }),
          }),
        }),
      }),
    );
  });

  it('should preserve media parts in toModelOutput', async () => {
    const toModelOutputMock = vi.fn(() => ({
      type: 'content',
      value: [
        { type: 'media', data: 'base64png', mediaType: 'image/png' },
        { type: 'media', data: 'base64pdf', mediaType: 'application/pdf' },
        { type: 'text', text: 'caption' },
      ],
    }));

    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: { generateId: () => 'test-message-id' },
        tools: {
          screenshot: {
            execute: async () => ({ base64: 'abc' }),
            toModelOutput: toModelOutputMock,
            inputSchema: z.object({}),
          },
        },
      } as any,
      llmExecutionStep,
    );

    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'screenshot',
        args: {},
        result: { base64: 'abc' },
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        providerMetadata: expect.objectContaining({
          mastra: expect.objectContaining({
            modelOutput: {
              type: 'content',
              value: [
                { type: 'media', data: 'base64png', mediaType: 'image/png' },
                { type: 'media', data: 'base64pdf', mediaType: 'application/pdf' },
                { type: 'text', text: 'caption' },
              ],
            },
          }),
        }),
      }),
    );
  });

  it('should not throw when toModelOutput returns malformed content entries', async () => {
    const toModelOutputMock = vi.fn(() => ({
      type: 'content',
      value: [null, undefined, 'not-an-object', { type: 'media', data: 'abc', mediaType: 'image/png' }],
    }));

    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: { generateId: () => 'test-message-id' },
        tools: {
          screenshot: {
            execute: async () => ({ base64: 'abc' }),
            toModelOutput: toModelOutputMock,
            inputSchema: z.object({}),
          },
        },
      } as any,
      llmExecutionStep,
    );

    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'screenshot',
        args: {},
        result: { base64: 'abc' },
      },
    ];

    await expect(llmMappingStep.execute(createExecuteParams(inputData))).resolves.not.toThrow();

    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        providerMetadata: expect.objectContaining({
          mastra: expect.objectContaining({
            modelOutput: {
              type: 'content',
              value: [null, undefined, 'not-an-object', { type: 'media', data: 'abc', mediaType: 'image/png' }],
            },
          }),
        }),
      }),
    );
  });

  it('should NOT call toModelOutput for tools without it defined', async () => {
    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: { generateId: () => 'test-message-id' },
        tools: {
          plainTool: {
            execute: async () => ({ done: true }),
            inputSchema: z.object({ input: z.string() }),
          },
        },
      } as any,
      llmExecutionStep,
    );

    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'plainTool',
        args: { input: 'test' },
        result: { done: true },
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    // Tool invocation should be updated without providerMetadata
    expect(messageList.updateToolInvocation).toHaveBeenCalledWith(
      expect.objectContaining({
        type: 'tool-invocation',
        toolInvocation: expect.objectContaining({
          toolCallId: 'call-1',
          result: { done: true },
        }),
      }),
    );

    // providerMetadata should not be set on the part
    const updatedPart = (messageList.updateToolInvocation as Mock).mock.calls[0]![0];
    expect(updatedPart.providerMetadata).toBeUndefined();
  });

  it('should call toModelOutput for mixed tools (only the ones that define it)', async () => {
    const toModelOutputMock = vi.fn((_output: unknown) => ({
      type: 'text',
      value: 'transformed',
    }));

    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: { generateId: () => 'test-message-id' },
        tools: {
          withTransform: {
            execute: async () => ({ data: 'raw' }),
            toModelOutput: toModelOutputMock,
            inputSchema: z.object({}),
          },
          withoutTransform: {
            execute: async () => ({ data: 'raw' }),
            inputSchema: z.object({}),
          },
        },
      } as any,
      llmExecutionStep,
    );

    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'withTransform',
        args: {},
        result: { data: 'raw' },
      },
      {
        toolCallId: 'call-2',
        toolName: 'withoutTransform',
        args: {},
        result: { data: 'raw' },
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    expect(toModelOutputMock).toHaveBeenCalledTimes(1);
    expect(toModelOutputMock).toHaveBeenCalledWith({ data: 'raw' });

    const calls = (messageList.updateToolInvocation as Mock).mock.calls;
    const withTransformPart = calls.find(([p]: [any]) => p.toolInvocation.toolName === 'withTransform')?.[0];
    const withoutTransformPart = calls.find(([p]: [any]) => p.toolInvocation.toolName === 'withoutTransform')?.[0];

    // First tool should have modelOutput
    expect(withTransformPart.providerMetadata?.mastra?.modelOutput).toEqual({
      type: 'text',
      value: 'transformed',
    });

    // Second tool should NOT have providerMetadata
    expect(withoutTransformPart.providerMetadata).toBeUndefined();
  });

  it('should call toModelOutput for tools loaded dynamically via _internal.stepTools (e.g. ToolSearchProcessor)', async () => {
    const toModelOutputMock = vi.fn((_output: unknown) => ({
      type: 'text',
      value: 'summarized',
    }));

    // Simulate ToolSearchProcessor: tools is empty, dynamically loaded tools are in _internal.stepTools
    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: {
          generateId: () => 'test-message-id',
          stepTools: {
            'dynamic-tool': {
              execute: async () => ({ heavy: 'data' }),
              toModelOutput: toModelOutputMock,
              inputSchema: z.object({}),
            },
          },
        },
        tools: {}, // Empty — simulates tools: {} on agent with ToolSearchProcessor
      } as any,
      llmExecutionStep,
    );

    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'dynamic-tool',
        args: {},
        result: { heavy: 'data' },
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    expect(toModelOutputMock).toHaveBeenCalledTimes(1);
    expect(toModelOutputMock).toHaveBeenCalledWith({ heavy: 'data' });

    const calls = (messageList.updateToolInvocation as Mock).mock.calls;
    const dynamicToolPart = calls.find(([p]: [any]) => p.toolInvocation.toolName === 'dynamic-tool')?.[0];
    expect(dynamicToolPart.providerMetadata?.mastra?.modelOutput).toEqual({
      type: 'text',
      value: 'summarized',
    });
  });

  it('should NOT call toModelOutput when tool result is null/undefined', async () => {
    const toModelOutputMock = vi.fn();

    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: { generateId: () => 'test-message-id' },
        tools: {
          hitlTool: {
            toModelOutput: toModelOutputMock,
            inputSchema: z.object({}),
          },
        },
      } as any,
      llmExecutionStep,
    );

    const inputData: ToolCallOutput[] = [
      {
        toolCallId: 'call-1',
        toolName: 'hitlTool',
        args: {},
        result: undefined, // HITL — no result yet
      },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    // toModelOutput should NOT be called for undefined results
    expect(toModelOutputMock).not.toHaveBeenCalled();
  });

  // ---- MAPPING span coverage (issue #15486) ----

  type MockChildSpan = {
    createOptions: any;
    endOptions?: any;
    errorOptions?: any;
    ended: boolean;
    errored: boolean;
    end: Mock;
    error: Mock;
  };

  function createMockParentSpan() {
    const childSpans: MockChildSpan[] = [];
    const parentSpan: any = {
      createChildSpan: vi.fn((opts: any) => {
        const child: MockChildSpan = {
          createOptions: opts,
          ended: false,
          errored: false,
          end: vi.fn(),
          error: vi.fn(),
        };
        child.end = vi.fn((endOpts: any) => {
          child.endOptions = endOpts;
          child.ended = true;
        }) as any;
        child.error = vi.fn((errOpts: any) => {
          child.errorOptions = errOpts;
          child.errored = true;
        }) as any;
        childSpans.push(child);
        return child;
      }),
    };
    return { parentSpan, childSpans };
  }

  it('should emit a MAPPING child span when toModelOutput is defined and runs', async () => {
    const { parentSpan, childSpans } = createMockParentSpan();
    const toModelOutputMock = vi.fn((output: any) => ({ type: 'text', value: output.temperature }));

    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: { generateId: () => 'test-message-id' },
        tools: {
          weather: {
            execute: async () => ({ temperature: 72 }),
            toModelOutput: toModelOutputMock,
            inputSchema: z.object({}),
          },
        },
        modelSpanTracker: {
          getTracingContext: () => ({ currentSpan: parentSpan }),
        },
      } as any,
      llmExecutionStep,
    );

    const inputData: ToolCallOutput[] = [
      { toolCallId: 'call-1', toolName: 'weather', args: {}, result: { temperature: 72 } },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    expect(parentSpan.createChildSpan).toHaveBeenCalledTimes(1);
    expect(childSpans).toHaveLength(1);
    const [span] = childSpans;
    expect(span.createOptions).toMatchObject({
      type: 'mapping',
      name: "tool output mapping: 'weather'",
      entityType: 'tool',
      entityId: 'weather',
      entityName: 'weather',
      input: { temperature: 72 },
      attributes: {
        mappingType: 'toModelOutput',
        toolCallId: 'call-1',
      },
    });
    expect(span.ended).toBe(true);
    expect(span.endOptions).toEqual({ output: { type: 'text', value: 72 } });
    expect(span.errored).toBe(false);
  });

  it('should NOT emit a MAPPING span when the tool has no toModelOutput', async () => {
    const { parentSpan, childSpans } = createMockParentSpan();

    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: { generateId: () => 'test-message-id' },
        tools: {
          plain: {
            execute: async () => ({ temperature: 72 }),
            inputSchema: z.object({}),
          },
        },
        modelSpanTracker: {
          getTracingContext: () => ({ currentSpan: parentSpan }),
        },
      } as any,
      llmExecutionStep,
    );

    const inputData: ToolCallOutput[] = [
      { toolCallId: 'call-1', toolName: 'plain', args: {}, result: { temperature: 72 } },
    ];

    await llmMappingStep.execute(createExecuteParams(inputData));

    expect(parentSpan.createChildSpan).not.toHaveBeenCalled();
    expect(childSpans).toHaveLength(0);
  });

  it('should NOT emit a MAPPING span when tool result is null/undefined even if toModelOutput is defined', async () => {
    const { parentSpan, childSpans } = createMockParentSpan();

    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: { generateId: () => 'test-message-id' },
        tools: {
          hitlTool: {
            toModelOutput: vi.fn(),
            inputSchema: z.object({}),
          },
        },
        modelSpanTracker: {
          getTracingContext: () => ({ currentSpan: parentSpan }),
        },
      } as any,
      llmExecutionStep,
    );

    const inputData: ToolCallOutput[] = [{ toolCallId: 'call-1', toolName: 'hitlTool', args: {}, result: undefined }];

    await llmMappingStep.execute(createExecuteParams(inputData));

    expect(parentSpan.createChildSpan).not.toHaveBeenCalled();
    expect(childSpans).toHaveLength(0);
  });

  it('should mark the MAPPING span as errored and re-throw when toModelOutput throws', async () => {
    const { parentSpan, childSpans } = createMockParentSpan();
    const failure = new Error('transform failed');
    const toModelOutputMock = vi.fn(() => {
      throw failure;
    });

    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'test-run',
        _internal: { generateId: () => 'test-message-id' },
        tools: {
          broken: {
            execute: async () => ({ data: 'raw' }),
            toModelOutput: toModelOutputMock,
            inputSchema: z.object({}),
          },
        },
        modelSpanTracker: {
          getTracingContext: () => ({ currentSpan: parentSpan }),
        },
      } as any,
      llmExecutionStep,
    );

    const inputData: ToolCallOutput[] = [
      { toolCallId: 'call-1', toolName: 'broken', args: {}, result: { data: 'raw' } },
    ];

    // A toModelOutput failure fails the run on every engine.
    await expect(llmMappingStep.execute(createExecuteParams(inputData))).rejects.toBe(failure);

    expect(childSpans).toHaveLength(1);
    const [span] = childSpans;
    expect(span.ended).toBe(false);
    expect(span.errored).toBe(true);
    expect(span.errorOptions).toEqual({ error: failure, endSpan: true });
  });
});

describe('createLLMMappingStep StepResult reconciliation', () => {
  const stepResultTestUsage = {
    inputTokens: 3,
    outputTokens: 10,
    totalTokens: 13,
    reasoningTokens: undefined,
    cachedInputTokens: undefined,
  };

  function createFixture() {
    let resolvedToolPart: Parameters<MessageList['updateToolInvocation']>[0] | undefined;
    const toolCallContent = {
      type: 'tool-call' as const,
      toolCallId: 'call-1',
      toolName: 'localTool',
      input: { value: 'input' },
    };
    const messageList = {
      get: {
        all: { aiV5: { model: () => [] } },
        input: { aiV5: { model: () => [] } },
        response: {
          aiV5: {
            model: () => [],
            modelContent: () => [
              toolCallContent,
              ...(resolvedToolPart
                ? [
                    {
                      type: 'tool-result' as const,
                      toolCallId: 'call-1',
                      toolName: 'localTool',
                      input: { value: 'input' },
                      output: {
                        type: 'json' as const,
                        value:
                          resolvedToolPart.toolInvocation.state === 'output-denied'
                            ? resolvedToolPart.toolInvocation.approval.reason
                            : resolvedToolPart.toolInvocation.result,
                      },
                    },
                  ]
                : []),
            ],
          },
        },
      },
      add: vi.fn(),
      updateToolInvocation: vi.fn(part => {
        resolvedToolPart = part;
        return true;
      }),
    } as unknown as MessageList;

    const provisionalStep = new DefaultStepResult({
      content: [toolCallContent] as any,
      finishReason: 'tool-calls',
      providerMetadata: undefined,
      request: {},
      response: { messages: messageList.get.response.aiV5.model() },
      usage: stepResultTestUsage,
      warnings: [],
    });
    const initialResult = {
      stepResult: { isContinued: true, reason: 'tool-calls' },
      metadata: {},
      output: {
        steps: [provisionalStep],
        text: '',
        usage: stepResultTestUsage,
      },
    };
    const llmExecutionStep = createStep({
      id: 'step-result-llm-execution',
      inputSchema: z.any(),
      outputSchema: z.any(),
      execute: async () => initialResult,
    });
    const controller = { enqueue: vi.fn() };
    const bail = vi.fn(data => data);
    const llmMappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller,
        messageList,
        runId: 'step-result-run',
        _internal: { generateId: () => 'step-result-message' },
      } as any,
      llmExecutionStep,
    );

    const execute = (inputData: ToolCallOutput[]) =>
      llmMappingStep.execute({
        runId: 'step-result-run',
        workflowId: 'step-result-workflow',
        mastra: {} as any,
        requestContext: new RequestContext(),
        state: {},
        setState: vi.fn(),
        retryCount: 0,
        tracingContext: {} as any,
        getInitData: vi.fn(),
        getStepResult: vi.fn(() => initialResult),
        getStepResultAsync: vi.fn(async () => initialResult),
        suspend: vi.fn(),
        bail,
        abort: vi.fn(),
        engine: 'default' as any,
        abortSignal: new AbortController().signal,
        writer: new ToolStream({
          prefix: 'tool',
          callId: 'call-1',
          name: 'localTool',
          runId: 'step-result-run',
        }),
        validateSchemas: false,
        inputData,
        [PUBSUB_SYMBOL]: {} as any,
        [STREAM_FORMAT_SYMBOL]: undefined,
      } as any);

    return { execute };
  }

  it.each([
    {
      label: 'successful local result',
      input: { result: { ok: true } },
    },
    {
      label: 'local execution error',
      input: { error: { name: 'Error', message: 'local tool failed', stack: '' } },
    },
    {
      label: 'approval denial',
      input: {
        approval: { id: 'approval-1', approved: false, reason: 'User denied this call.' },
        declinePublished: true,
      },
    },
  ])('refreshes the latest StepResult after a $label', async ({ input }) => {
    const { execute } = createFixture();

    const result = await execute([
      {
        toolCallId: 'call-1',
        toolName: 'localTool',
        args: { value: 'input' },
        ...input,
      },
    ]);

    expect(result.output.steps).toHaveLength(1);
    expect(result.output.steps[0].toolCalls.map((call: { toolCallId: string }) => call.toolCallId)).toEqual(['call-1']);
    expect(
      result.output.steps[0].toolResults.map((toolResult: { toolCallId: string }) => toolResult.toolCallId),
    ).toEqual(['call-1']);
  });
});

describe('createLLMMappingStep latest-step refresh', () => {
  it('keeps the captured content when the message list no longer holds the step (PF-5364)', async () => {
    // A durable run rebuilds its MessageList, so re-reading the latest step can find nothing.
    const steps = [
      new DefaultStepResult({
        content: [{ type: 'text', text: 'captured answer' }],
        finishReason: 'tool-calls',
        usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
        warnings: [],
        request: {},
        response: { id: 'r', timestamp: new Date(0), modelId: 'm', messages: [] },
        providerMetadata: undefined,
      }),
    ];
    const executionResult = { stepResult: { isContinued: true, reason: undefined }, metadata: {}, output: { steps } };
    const mappingStep = createLLMMappingStep(
      {
        models: {} as any,
        controller: { enqueue: vi.fn() },
        // The rebuilt list never received this step's parts and keeps none of its writes.
        messageList: Object.assign(new MessageList(), { add: vi.fn(), updateToolInvocation: vi.fn(() => true) }),
        runId: 'test-run',
        _internal: { generateId: () => 'test-message-id' },
      } as any,
      createStep({ id: 'test-llm-execution', inputSchema: z.any(), outputSchema: z.any(), execute: async () => ({}) }),
    );

    await mappingStep.execute({
      runId: 'test-run',
      getStepResult: vi.fn(() => executionResult),
      getStepResultAsync: vi.fn(async () => executionResult),
      bail: vi.fn(data => data),
      requestContext: new RequestContext(),
      inputData: [{ toolCallId: 'call-1', toolName: 'failingTool', args: {}, error: new Error('tool failed') }],
    } as any);

    expect(steps[0]!.content).toEqual([{ type: 'text', text: 'captured answer' }]);
  });
});
