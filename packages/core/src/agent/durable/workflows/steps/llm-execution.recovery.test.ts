import { MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { MastraTimeoutError } from '../../../../loop/timeout';
import { RequestContext } from '../../../../request-context';
import { AGENT_RESPONSE_RECOVERY_STEP } from '../../../merge-execution-options';
import { MessageList } from '../../../message-list';
import { globalRunRegistry, registerGlobalRunRegistryEntry } from '../../run-registry';
import * as resolveRuntime from '../../utils/resolve-runtime';
import { createDurableLLMExecutionStep } from './llm-execution';

vi.mock('../../utils/resolve-runtime', () => ({
  resolveRuntimeDependencies: vi.fn(),
  resolveModelFromListEntry: vi.fn(),
}));

afterEach(() => {
  globalRunRegistry.delete('warm-recovery-run');
  globalRunRegistry.delete('cold-recovery-run');
  globalRunRegistry.delete('preempt-abort-store-run');
  globalRunRegistry.delete('preempt-timeout-store-run');
  vi.clearAllMocks();
});

describe('durable response recovery admission', () => {
  it('uses neither provider retries nor fallback models after live admission', async () => {
    const primaryDoStream = vi.fn(async () => {
      throw new Error('recovery provider failed');
    });
    const backupDoStream = vi.fn(async () => {
      throw new Error('fallback provider must not be called');
    });
    const primary = new MockLanguageModelV2({ doStream: primaryDoStream });
    const backup = new MockLanguageModelV2({ doStream: backupDoStream });
    const messageList = new MessageList();

    vi.mocked(resolveRuntime.resolveRuntimeDependencies).mockResolvedValue({
      messageList,
      tools: {},
      model: primary,
      modelList: [
        { id: 'primary', model: primary },
        { id: 'backup', model: backup },
      ],
      inputProcessors: [],
      llmRequestInputProcessors: [],
      outputProcessors: [],
    } as any);
    registerGlobalRunRegistryEntry('warm-recovery-run', {
      runtimeBindingId: 'warm-binding',
      prepareStep: async () => ({
        activeTools: [],
        toolChoice: 'none',
        [AGENT_RESPONSE_RECOVERY_STEP]: true,
      }),
      inputProcessors: [],
      outputProcessors: [],
      errorProcessors: [],
      messageList,
    } as any);

    const result = await (createDurableLLMExecutionStep() as any).execute({
      inputData: {
        __workflowKind: 'durable-agent',
        runId: 'warm-recovery-run',
        runtimeBindingId: 'warm-binding',
        agentId: 'recovery-agent',
        messageListState: messageList.serialize(),
        toolsMetadata: [],
        modelConfig: {
          provider: primary.provider,
          modelId: primary.modelId,
          specificationVersion: primary.specificationVersion,
        },
        modelList: [
          { id: 'primary', config: {}, maxRetries: 2, enabled: true },
          { id: 'backup', config: {}, maxRetries: 2, enabled: true },
        ],
        options: {},
        responseRecovery: { phase: 'reserved', reservedAtIteration: 1 },
        state: {},
        messageId: 'message-1',
        stepIndex: 1,
      },
      mastra: undefined,
      tracingContext: undefined,
      requestContext: new RequestContext(),
      getState: async () => ({}),
      abortSignal: undefined,
    });

    expect(primaryDoStream).toHaveBeenCalledTimes(1);
    expect(backupDoStream).not.toHaveBeenCalled();
    expect(result).toMatchObject({
      text: '',
      toolCalls: [],
      stepResult: { reason: 'error', isContinued: false },
      responseRecoveryConsumed: true,
    });
  });

  it('reuses the model that completed the preceding iteration without reopening fallback', async () => {
    const primaryDoStream = vi.fn(async () => {
      throw new Error('primary provider must not be retried');
    });
    const backupDoStream = vi.fn(async () => ({
      stream: new ReadableStream({
        start(controller) {
          controller.enqueue({ type: 'text-start', id: 'text-1' });
          controller.enqueue({ type: 'text-delta', id: 'text-1', delta: 'Done.' });
          controller.enqueue({ type: 'text-end', id: 'text-1' });
          controller.enqueue({ type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1 } });
          controller.close();
        },
      }),
    }));
    const primary = new MockLanguageModelV2({ doStream: primaryDoStream });
    const backup = new MockLanguageModelV2({ doStream: backupDoStream });
    const messageList = new MessageList();

    vi.mocked(resolveRuntime.resolveRuntimeDependencies).mockResolvedValue({
      messageList,
      tools: {},
      model: primary,
      modelList: [
        { id: 'primary', model: primary },
        { id: 'backup', model: backup },
      ],
      inputProcessors: [],
      llmRequestInputProcessors: [],
      outputProcessors: [],
    } as any);
    registerGlobalRunRegistryEntry('warm-recovery-run', {
      runtimeBindingId: 'warm-binding',
      prepareStep: async () => ({
        activeTools: [],
        toolChoice: 'none',
        [AGENT_RESPONSE_RECOVERY_STEP]: true,
      }),
      inputProcessors: [],
      outputProcessors: [],
      errorProcessors: [],
      messageList,
    } as any);

    const result = await (createDurableLLMExecutionStep() as any).execute({
      inputData: {
        __workflowKind: 'durable-agent',
        runId: 'warm-recovery-run',
        runtimeBindingId: 'warm-binding',
        agentId: 'recovery-agent',
        messageListState: messageList.serialize(),
        toolsMetadata: [],
        modelConfig: {
          provider: primary.provider,
          modelId: primary.modelId,
          specificationVersion: primary.specificationVersion,
        },
        modelList: [
          { id: 'primary', config: {}, maxRetries: 2, enabled: true },
          { id: 'backup', config: {}, maxRetries: 2, enabled: true },
        ],
        options: {},
        responseRecovery: { phase: 'reserved', reservedAtIteration: 1, modelEntryId: 'backup' },
        state: {},
        messageId: 'message-1',
        stepIndex: 1,
      },
      mastra: undefined,
      tracingContext: undefined,
      requestContext: new RequestContext(),
      getState: async () => ({}),
      abortSignal: undefined,
    });

    expect(primaryDoStream).not.toHaveBeenCalled();
    expect(backupDoStream).toHaveBeenCalledTimes(1);
    expect(result).toMatchObject({
      text: 'Done.',
      modelEntryId: 'backup',
      responseRecoveryConsumed: true,
    });
  });

  it('does not treat a serialized reservation as cold-worker provider authorization', async () => {
    const loggerError = vi.fn();
    const doStream = vi.fn(async () => {
      throw new Error('provider must not be called');
    });
    const model = new MockLanguageModelV2({ doStream });
    const messageList = new MessageList();

    vi.mocked(resolveRuntime.resolveRuntimeDependencies).mockResolvedValue({
      messageList,
      tools: {},
      model,
      modelList: undefined,
      inputProcessors: [],
      llmRequestInputProcessors: [],
      outputProcessors: [],
    } as any);

    const result = await (createDurableLLMExecutionStep() as any).execute({
      inputData: {
        __workflowKind: 'durable-agent',
        runId: 'cold-recovery-run',
        agentId: 'recovery-agent',
        messageListState: messageList.serialize(),
        toolsMetadata: [],
        modelConfig: {
          provider: model.provider,
          modelId: model.modelId,
          specificationVersion: model.specificationVersion,
        },
        options: {},
        responseRecovery: { phase: 'reserved', reservedAtIteration: 1 },
        state: {},
        messageId: 'message-1',
        stepIndex: 1,
      },
      mastra: { getLogger: () => ({ error: loggerError, debug: vi.fn() }) },
      tracingContext: undefined,
      requestContext: new RequestContext(),
      getState: async () => ({}),
      abortSignal: undefined,
    });

    expect(doStream).not.toHaveBeenCalled();
    expect(
      loggerError.mock.calls.some(
        ([, details]) =>
          (details as { error?: Error } | undefined)?.error?.message ===
          'Durable response recovery for run "cold-recovery-run" lost its live one-shot admission',
      ),
    ).toBe(true);
    expect(result).toMatchObject({
      text: '',
      toolCalls: [],
      stepResult: { reason: 'error', isContinued: false },
    });
  });

  it('observes cancellation and total deadline arriving during async transcript storage after signal preemption', async () => {
    const runPreemptionWithLateStop = async (runId: string, abortReason: unknown) => {
      let emitSignal: ((signals: Array<{ id: string }>) => void) | undefined;
      const lateAbortController = new AbortController();
      const messageList = new MessageList();
      const model = new MockLanguageModelV2({
        doStream: async ({ abortSignal }) => ({
          stream: new ReadableStream({
            start(controller) {
              // Trigger signal preemption during reasoning before any assistant text is produced.
              queueMicrotask(() => emitSignal?.([{ id: 'queued-sig-1' }]));
              abortSignal?.addEventListener(
                'abort',
                () => {
                  controller.error(abortSignal.reason ?? new Error('preempted'));
                },
                { once: true },
              );
            },
          }),
        }),
      });

      vi.mocked(resolveRuntime.resolveRuntimeDependencies).mockResolvedValue({
        messageList,
        tools: {},
        model,
        modelList: undefined,
        inputProcessors: [],
        llmRequestInputProcessors: [],
        outputProcessors: [],
      } as any);

      const registryEntry: any = {
        runtimeBindingId: `${runId}-binding`,
        // No abortSignal attached at step start — attached mid-step during storeStepTranscript().
        subscribePendingSignals: (cb: (signals: Array<{ id: string }>) => void) => {
          emitSignal = cb;
          return () => {
            emitSignal = undefined;
          };
        },
        inputProcessors: [],
        outputProcessors: [],
        errorProcessors: [],
        messageList,
      };
      registerGlobalRunRegistryEntry(runId, registryEntry);

      return (createDurableLLMExecutionStep() as any).execute({
        inputData: {
          __workflowKind: 'durable-agent',
          runId,
          runtimeBindingId: `${runId}-binding`,
          agentId: 'preempt-agent',
          messageListState: messageList.serialize(),
          toolsMetadata: [],
          modelConfig: {
            provider: model.provider,
            modelId: model.modelId,
            specificationVersion: model.specificationVersion,
          },
          options: {},
          state: {},
          messageId: 'message-1',
          stepIndex: 0,
        },
        mastra: undefined,
        tracingContext: undefined,
        requestContext: new RequestContext(),
        getInitData: () => ({ state: {} }),
        getState: async () => ({ messageListState: messageList.serialize() }),
        setState: async () => {
          // Simulate async transcript storage window where cancellation or total deadline arrives.
          await Promise.resolve();
          registryEntry.abortSignal = lateAbortController.signal;
          lateAbortController.abort(abortReason);
        },
        abortSignal: undefined,
      });
    };

    const abortedResult = await runPreemptionWithLateStop(
      'preempt-abort-store-run',
      new Error('caller cancelled during storeStepTranscript'),
    );
    expect(abortedResult.stepResult).toMatchObject({
      reason: 'abort',
      isContinued: false,
      signalPreempted: true,
    });

    const timeoutResult = await runPreemptionWithLateStop(
      'preempt-timeout-store-run',
      new MastraTimeoutError({ timeoutType: 'total', timeoutMs: 777 }),
    );
    expect(timeoutResult.stepResult).toMatchObject({
      reason: 'error',
      isContinued: false,
      signalPreempted: true,
    });
    expect(timeoutResult.deadlineTimeout).toEqual({ timeoutType: 'total', timeoutMs: 777 });
  });
});
