/**
 * Integration test for the transient-transport-error retry wrapper in OM.
 *
 * Verifies that a transient `terminated`-style failure on the first observer
 * stream call does not kill the actor turn — the wrapper retries and the
 * agent still produces output normally.
 */

import type { MastraDBMessage } from '@mastra/core/agent';
import { Agent } from '@mastra/core/agent';
import { InMemoryStore } from '@mastra/core/storage';
import { createTool } from '@mastra/core/tools';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';

import { Memory } from '../../../index';
import { OmModelExecutionError } from '../error';
import { ObserverRunner } from '../observer-runner';
import { ReflectorRunner } from '../reflector-runner';
import { RETRY_CONFIG } from '../retry';
import { anthropicRateLimit, gatewayUpstreamRateLimit, openAiNoCredits, openAiRateLimit } from './provider-errors';

type StreamPart =
  | { type: 'stream-start'; warnings: unknown[] }
  | { type: 'response-metadata'; id: string; modelId: string; timestamp: Date }
  | { type: 'text-start'; id: string }
  | { type: 'text-delta'; id?: string; delta: string }
  | { type: 'text-end'; id: string }
  | { type: 'tool-call'; toolCallId: string; toolName: string; input: string }
  | {
      type: 'finish';
      finishReason: 'stop' | 'tool-calls';
      usage: { inputTokens: number; outputTokens: number; totalTokens: number };
    };

function createMockActorModel(responseText: string) {
  let callCount = 0;

  return {
    specificationVersion: 'v2' as const,
    provider: 'mock',
    modelId: 'mock-actor-model',
    defaultObjectGenerationMode: undefined,
    supportsImageUrls: false,
    supportedUrls: {},

    async doGenerate() {
      const firstCall = callCount === 0;
      callCount++;
      if (firstCall) {
        return {
          rawCall: { rawPrompt: null, rawSettings: {} },
          finishReason: 'tool-calls' as const,
          usage: { inputTokens: 50, outputTokens: 20, totalTokens: 70 },
          content: [
            {
              type: 'tool-call' as const,
              toolCallId: `call-${Date.now()}`,
              toolName: 'test',
              input: JSON.stringify({ action: 'trigger' }),
            },
          ],
          warnings: [],
        };
      }
      return {
        rawCall: { rawPrompt: null, rawSettings: {} },
        finishReason: 'stop' as const,
        usage: { inputTokens: 100, outputTokens: 50, totalTokens: 150 },
        content: [{ type: 'text' as const, text: responseText }],
        warnings: [],
      };
    },

    async doStream() {
      const firstCall = callCount === 0;
      callCount++;

      const parts: StreamPart[] = firstCall
        ? [
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'r-1', modelId: 'mock-actor-model', timestamp: new Date() },
            {
              type: 'tool-call',
              toolCallId: `call-${Date.now()}`,
              toolName: 'test',
              input: JSON.stringify({ action: 'trigger' }),
            },
            {
              type: 'finish',
              finishReason: 'tool-calls',
              usage: { inputTokens: 50, outputTokens: 20, totalTokens: 70 },
            },
          ]
        : [
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'r-2', modelId: 'mock-actor-model', timestamp: new Date() },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: responseText },
            { type: 'text-end', id: 'text-1' },
            {
              type: 'finish',
              finishReason: 'stop',
              usage: { inputTokens: 100, outputTokens: 50, totalTokens: 150 },
            },
          ];

      const stream = new ReadableStream({
        start(controller) {
          for (const p of parts) controller.enqueue(p);
          controller.close();
        },
      });

      return {
        stream,
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
      };
    },
  };
}

/**
 * Observer model that throws a `terminated`-style undici error a configurable
 * number of times before succeeding. Observer/Reflector calls disable the AI
 * SDK retry layer, so every counted call is exactly one provider attempt.
 *
 * `__observerCallCount` is turn-wide: it spans every observation pass the turn
 * makes, which is more than one in synchronous mode. Assert a per-operation
 * retry budget with `__firstSuccessCall` instead — it pins the attempt on which
 * the first (failing) operation stopped retrying, independent of how many
 * observation passes the turn goes on to run.
 *
 * With `failureMode: 'stream-error'` the model instead emits an
 * OpenRouter-style mid-stream error part ({ code: 502, message, metadata })
 * — the shape OpenRouter injects into the SSE stream when an upstream
 * provider is unavailable. Mid-stream errors bypass the AI SDK's pRetry
 * entirely, so OM's withRetry is the only retry layer.
 */
function createFlakyObserverModel(
  observationsText: string,
  failuresBeforeSuccess: number,
  failureMode: 'throw' | 'stream-error' = 'throw',
) {
  let callCount = 0;
  let observerCallCount = 0;
  let firstSuccessCall = 0;

  function markSuccess() {
    if (firstSuccessCall === 0) firstSuccessCall = callCount;
  }

  function buildSuccessGenerate() {
    return {
      rawCall: { rawPrompt: null, rawSettings: {} },
      finishReason: 'stop' as const,
      usage: { inputTokens: 100, outputTokens: 50, totalTokens: 150 },
      content: [{ type: 'text' as const, text: observationsText }],
      warnings: [],
    };
  }

  return {
    specificationVersion: 'v2' as const,
    provider: 'mock-flaky-observer',
    modelId: 'mock-flaky-observer-model',
    defaultObjectGenerationMode: undefined,
    supportsImageUrls: false,
    supportedUrls: {},

    /** Turn-wide count of provider attempts across every observation pass. */
    get __observerCallCount() {
      return observerCallCount;
    },

    /** 1-based index of the first call that did not fail (0 if none ever did). */
    get __firstSuccessCall() {
      return firstSuccessCall;
    },

    async doGenerate() {
      observerCallCount = ++callCount;
      if (callCount <= failuresBeforeSuccess) {
        if (failureMode === 'stream-error') {
          throw Object.assign(new Error('JSON error injected into SSE stream'), {
            code: 502,
            metadata: { error_type: 'provider_unavailable' },
          });
        }
        throw new TypeError('terminated');
      }
      markSuccess();
      return buildSuccessGenerate();
    },

    async doStream() {
      observerCallCount = ++callCount;
      if (callCount <= failuresBeforeSuccess) {
        if (failureMode === 'stream-error') {
          // OpenRouter mid-stream error: HTTP 200 established, then the raw
          // error object is injected into the SSE stream as an error part.
          const errorParts: unknown[] = [
            { type: 'stream-start', warnings: [] },
            {
              type: 'response-metadata',
              id: 'obs-err',
              modelId: 'mock-flaky-observer-model',
              timestamp: new Date(),
            },
            {
              type: 'error',
              error: {
                code: 502,
                message: 'JSON error injected into SSE stream',
                metadata: { error_type: 'provider_unavailable' },
              },
            },
          ];
          return {
            stream: new ReadableStream({
              start(controller) {
                for (const p of errorParts) controller.enqueue(p);
                controller.close();
              },
            }),
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
          };
        }
        throw new TypeError('terminated');
      }

      markSuccess();
      const parts: StreamPart[] = [
        { type: 'stream-start', warnings: [] },
        { type: 'response-metadata', id: 'obs-1', modelId: 'mock-flaky-observer-model', timestamp: new Date() },
        { type: 'text-start', id: 'text-1' },
        { type: 'text-delta', id: 'text-1', delta: observationsText },
        { type: 'text-end', id: 'text-1' },
        {
          type: 'finish',
          finishReason: 'stop',
          usage: { inputTokens: 100, outputTokens: 50, totalTokens: 150 },
        },
      ];

      const stream = new ReadableStream({
        start(controller) {
          for (const p of parts) controller.enqueue(p);
          controller.close();
        },
      });

      return {
        stream,
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
      };
    },
  };
}

const omTriggerTool = createTool({
  id: 'test',
  description: 'Trigger tool for OM testing',
  inputSchema: z.object({
    action: z.string().optional(),
  }),
  execute: async () => {
    return { success: true, message: 'Tool executed' };
  },
});

const longResponseText = `I understand your request completely. Let me provide you with a comprehensive and detailed response that covers all the important aspects of what you asked about. Here are my thoughts and recommendations based on the information you provided. I hope this detailed explanation helps clarify everything you need to know about the topic at hand. Please let me know if you have any follow-up questions or need additional clarification on any of these points.`;

const observationsText = `<observations>
## What just happened
- 🟢 User greeted and asked for help
</observations>`;

function createReflectorRunner() {
  return new ReflectorRunner({
    reflectionConfig: {
      model: 'mock/model',
      observationTokens: 1_000,
    } as any,
    observationConfig: {
      model: 'mock/model',
      messageTokens: 1_000,
    } as any,
    tokenCounter: {
      countObservations: () => 1,
    } as any,
    storage: {} as any,
    scope: 'thread',
    buffering: {} as any,
    emitDebugEvent: vi.fn(),
    persistMarkerToStorage: vi.fn(),
    persistMarkerToMessage: vi.fn(),
    getCompressionStartLevel: async () => 0,
    resolveModel: async () => ({ model: 'mock/model' as any }),
  });
}

function createThrowingObserverModel(error: () => Error) {
  const model = {
    specificationVersion: 'v2' as const,
    provider: 'mock-failing-observer',
    modelId: 'mock-failing-observer-model',
    supportedUrls: {},
    calls: 0,
    async doGenerate(): Promise<never> {
      model.calls++;
      throw error();
    },
    async doStream(): Promise<never> {
      model.calls++;
      throw error();
    },
  };
  return model;
}

/** An observer that fails with `error` until `recover()` is called, then observes. */
function createRecoveringObserverModel(error: () => Error) {
  const working = createFlakyObserverModel(observationsText, 0);
  const prompts: string[] = [];
  let failing = true;
  const model = {
    ...working,
    calls: 0,
    prompts,
    recover() {
      failing = false;
    },
    async doGenerate(options: { prompt: unknown }) {
      model.calls++;
      if (failing) throw error();
      prompts.push(JSON.stringify(options.prompt));
      return working.doGenerate();
    },
    async doStream(options: { prompt: unknown }) {
      model.calls++;
      if (failing) throw error();
      prompts.push(JSON.stringify(options.prompt));
      return working.doStream();
    },
  };
  return model;
}

function createObserverRunner(maxRetries?: number) {
  return new ObserverRunner({
    observationConfig: {
      model: 'mock/model',
      messageTokens: 1000,
      bufferTokens: false,
      previousObserverTokens: 1000,
      observeAttachments: false,
      ...(maxRetries === undefined ? {} : { maxRetries }),
    } as any,
    observedMessageIds: new Set(),
    resolveModel: async () => ({ model: 'mock/model' as any }),
    tokenCounter: { countMessages: () => 1 } as any,
  });
}

function createMessage(): MastraDBMessage {
  return {
    id: 'message-1',
    threadId: 'thread-1',
    resourceId: 'resource-1',
    role: 'user',
    content: { format: 2, parts: [{ type: 'text', text: 'hello' }] },
    createdAt: new Date(),
  } as MastraDBMessage;
}

describe('OM transient-error retry', { timeout: 30_000 }, () => {
  const originalConfig = { ...RETRY_CONFIG };

  beforeEach(() => {
    // Shrink the schedule so the test stays fast even when retries fire.
    RETRY_CONFIG.maxRetries = 2;
    RETRY_CONFIG.initialDelayMs = 1;
    RETRY_CONFIG.maxDelayMs = 4;
    RETRY_CONFIG.jitter = 0;
    RETRY_CONFIG.timeoutMs = 10_000;
  });

  afterEach(() => {
    vi.useRealTimers();
    Object.assign(RETRY_CONFIG, originalConfig);
  });

  it.each([
    { maxRetries: 0, expectedCalls: 1 },
    { maxRetries: 1, expectedCalls: 2 },
    // undefined falls back to the shared RETRY_CONFIG budget (fork default: 2 retries).
    { maxRetries: undefined, expectedCalls: RETRY_CONFIG.maxRetries + 1 },
  ])('uses $maxRetries retries as $expectedCalls total observer calls', async ({ maxRetries, expectedCalls }) => {
    const observer = createObserverRunner(maxRetries);
    const stream = vi.fn().mockRejectedValue(new TypeError('terminated'));
    vi.spyOn(observer as any, 'createAgent').mockReturnValue({
      id: 'observational-memory-observer',
      stream,
    });

    await expect(observer.call(undefined, [createMessage()])).rejects.toBeInstanceOf(OmModelExecutionError);

    expect(stream).toHaveBeenCalledTimes(expectedCalls);
  });

  it('succeeds on the configured observer retry', async () => {
    const observer = createObserverRunner(1);
    const stream = vi
      .fn()
      .mockRejectedValueOnce(new TypeError('terminated'))
      .mockResolvedValueOnce({
        getFullOutput: async () => ({
          text: observationsText,
          usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
        }),
      });
    vi.spyOn(observer as any, 'createAgent').mockReturnValue({
      id: 'observational-memory-observer',
      stream,
    });

    const result = await observer.call(undefined, [createMessage()]);

    expect(result.observations).toContain('User greeted');
    expect(stream).toHaveBeenCalledTimes(2);
  });

  it('uses the observation retry budget for a transient "terminated" failure', async () => {
    const failuresBeforeSuccess = 1;
    const store = new InMemoryStore();
    const observerModel = createFlakyObserverModel(observationsText, failuresBeforeSuccess);

    const memory = new Memory({
      storage: store,
      options: {
        observationalMemory: {
          enabled: true,
          observation: {
            model: observerModel as any,
            messageTokens: 20,
            maxRetries: 1,
            // Disable async buffering — test the synchronous observation path
            // (the path that previously killed the actor on `terminated`).
            bufferTokens: false,
          },
          reflection: {
            observationTokens: 50_000,
          },
        },
      },
    });

    const agent = new Agent({
      id: 'transient-retry-test-agent',
      name: 'Transient Retry Test Agent',
      instructions: 'You are a helpful assistant. Always use the test tool first.',
      model: createMockActorModel(longResponseText) as any,
      tools: { test: omTriggerTool },
      memory,
    });

    const result = await agent.generate('Hello, I need help.', {
      memory: {
        thread: 'transient-retry-thread',
        resource: 'transient-retry-resource',
      },
    });
    // The actor turn completed normally — no tripwire, no empty text.
    expect(result.tripwire).toBeFalsy();
    expect(result.text).toBe(longResponseText);

    expect(observerModel.__observerCallCount).toBeGreaterThan(failuresBeforeSuccess);
  });

  it('caps a persistent sync observation failure at one three-attempt retry budget', async () => {
    // The model would succeed on its sixth call under the old nested retry
    // behavior. The bounded owner must stop after exactly three provider calls.
    const failuresBeforeSuccess = 5;
    const store = new InMemoryStore();
    const observerModel = createFlakyObserverModel(observationsText, failuresBeforeSuccess);

    const memory = new Memory({
      storage: store,
      options: {
        observationalMemory: {
          enabled: true,
          observation: {
            model: observerModel as any,
            messageTokens: 20,
            // Disable async buffering — test the synchronous observation path
            // (the path that previously killed the actor on `terminated`).
            bufferTokens: false,
          },
          reflection: {
            observationTokens: 50_000,
          },
        },
      },
    });

    const agent = new Agent({
      id: 'transient-retry-test-agent',
      name: 'Transient Retry Test Agent',
      instructions: 'You are a helpful assistant. Always use the test tool first.',
      model: createMockActorModel(longResponseText) as any,
      tools: { test: omTriggerTool },
      memory,
    });

    const result = await agent.generate('Hello, I need help.', {
      memory: {
        thread: 'transient-retry-thread',
        resource: 'transient-retry-resource',
      },
    });
    expect(result.tripwire).toMatchObject({
      processorId: 'observational-memory',
      reason: 'Encountered error during memory observation: terminated',
    });
    expect(observerModel.__observerCallCount).toBe(RETRY_CONFIG.maxRetries + 1);
  });

  it('retries observation on OpenRouter-style mid-stream SSE errors (numeric code 502)', async () => {
    // Mid-stream errors never hit the AI SDK's pRetry (the HTTP request
    // succeeded), so OM's withRetry is the only retry layer. Previously these
    // errors were classified as non-transient and killed the actor turn with
    // "Observational memory observation buffering failed: JSON error injected
    // into SSE stream".
    const failuresBeforeSuccess = 2;
    const store = new InMemoryStore();
    const observerModel = createFlakyObserverModel(observationsText, failuresBeforeSuccess, 'stream-error');

    const memory = new Memory({
      storage: store,
      options: {
        observationalMemory: {
          enabled: true,
          observation: {
            model: observerModel as any,
            messageTokens: 20,
            bufferTokens: false,
            maxRetries: 2,
          },
          reflection: {
            observationTokens: 50_000,
          },
        },
      },
    });

    const agent = new Agent({
      id: 'sse-error-retry-test-agent',
      name: 'SSE Error Retry Test Agent',
      instructions: 'You are a helpful assistant. Always use the test tool first.',
      model: createMockActorModel(longResponseText) as any,
      tools: { test: omTriggerTool },
      memory,
    });

    const result = await agent.generate('Hello, I need help.', {
      memory: {
        thread: 'sse-error-retry-thread',
        resource: 'sse-error-retry-resource',
      },
    });

    // The actor turn completed normally despite mid-stream provider errors.
    expect(result.tripwire).toBeFalsy();
    expect(result.text).toBe(longResponseText);

    // Because the observation survives, this turn runs two logical observation
    // passes, and `__observerCallCount` is turn-wide — it sums both. Spell the
    // passes out rather than hard-coding the total, so that a change in either
    // the retry budget or the number of passes names itself in the failure.
    //   1. the step-boundary threshold observation, which burns its full budget
    //      (2 transient failures, then success on its last permitted attempt);
    //   2. the end-of-turn observation from ObservationTurn.end(), which
    //      synchronous mode runs so single-step chat surfaces still observe.
    // The second pass succeeds first try: the model is only flaky for its first
    // `failuresBeforeSuccess` calls, which pass 1 has already consumed.
    const stepObservationAttempts = RETRY_CONFIG.maxRetries + 1;
    const endOfTurnObservationAttempts = 1;
    expect(observerModel.__observerCallCount).toBe(stepObservationAttempts + endOfTurnObservationAttempts);

    // The retry budget is per-operation, not turn-wide. Pinning the attempt the
    // first operation succeeded on keeps the bound asserted here even if the
    // number of observation passes in a turn changes again.
    expect(observerModel.__firstSuccessCall).toBe(stepObservationAttempts);
  });

  it('gives the reflector one bounded retry owner and disables model-layer retries', async () => {
    vi.useFakeTimers();
    RETRY_CONFIG.initialDelayMs = 1_000;
    RETRY_CONFIG.maxDelayMs = 2_000;
    const reflector = createReflectorRunner();
    const modelSettings: Array<{ maxRetries?: number }> = [];
    let providerAttempts = 0;

    vi.spyOn(reflector as any, 'createAgent').mockReturnValue({
      id: 'observational-memory-reflector',
      stream: async (_prompt: unknown, options: { modelSettings: { maxRetries?: number } }) => {
        providerAttempts++;
        modelSettings.push(options.modelSettings);
        throw new TypeError('terminated');
      },
    });

    const result = reflector.call('existing observations');
    const rejection = result.catch(error => error);

    await vi.advanceTimersByTimeAsync(0);
    expect(providerAttempts).toBe(1);
    await vi.advanceTimersByTimeAsync(999);
    expect(providerAttempts).toBe(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(providerAttempts).toBe(2);
    await vi.advanceTimersByTimeAsync(1_999);
    expect(providerAttempts).toBe(2);
    await vi.advanceTimersByTimeAsync(1);
    expect(await rejection).toMatchObject({ message: 'terminated' });

    expect(providerAttempts).toBe(RETRY_CONFIG.maxRetries + 1);
    expect(modelSettings).toHaveLength(RETRY_CONFIG.maxRetries + 1);
    expect(modelSettings.every(settings => settings.maxRetries === 0)).toBe(true);
  });

  it.each([
    { name: 'an account with no credits left', error: openAiNoCredits, expectedCalls: 1 },
    { name: 'an OpenAI rate limit', error: openAiRateLimit, expectedCalls: 4 },
    { name: 'a rate limit', error: anthropicRateLimit, expectedCalls: 4 },
    { name: 'a gateway rate limit that mentions credits', error: gatewayUpstreamRateLimit, expectedCalls: 4 },
  ])(
    'calls the observer model $expectedCalls time(s) on $name, then fails the turn',
    async ({ error, expectedCalls }) => {
      const observerModel = createThrowingObserverModel(error);
      const memory = new Memory({
        storage: new InMemoryStore(),
        options: {
          observationalMemory: {
            enabled: true,
            observation: { model: observerModel as any, messageTokens: 20, bufferTokens: false, maxRetries: 3 },
            reflection: { observationTokens: 50_000 },
          },
        },
      });

      const agent = new Agent({
        id: 'failing-observer-test-agent',
        name: 'Failing Observer Test Agent',
        instructions: 'You are a helpful assistant. Always use the test tool first.',
        model: createMockActorModel(longResponseText) as any,
        tools: { test: omTriggerTool },
        memory,
      });

      const result = await agent.generate('Hello, I need help.', {
        memory: { thread: 'failing-observer-thread', resource: 'failing-observer-resource' },
      });

      expect(observerModel.calls).toBe(expectedCalls);
      expect(result.tripwire?.reason).toContain(error().message);
    },
  );

  it('keeps the unobserved messages after stopping on an account with no credits, and observes them once it works', async () => {
    const store = new InMemoryStore();
    const observerModel = createRecoveringObserverModel(openAiNoCredits);
    const memory = new Memory({
      storage: store,
      options: {
        observationalMemory: {
          enabled: true,
          observation: { model: observerModel as any, messageTokens: 20, bufferTokens: false, maxRetries: 3 },
          reflection: { observationTokens: 50_000 },
        },
      },
    });
    const agent = new Agent({
      id: 'recovering-observer-test-agent',
      name: 'Recovering Observer Test Agent',
      instructions: 'You are a helpful assistant. Always use the test tool first.',
      model: createMockActorModel(longResponseText) as any,
      tools: { test: omTriggerTool },
      memory,
    });
    const thread = { thread: 'recovering-observer-thread', resource: 'recovering-observer-resource' };
    const memoryStore = (await store.getStore('memory'))!;

    const failed = await agent.generate('First question: what is the capital of France?', { memory: thread });
    expect(failed.tripwire?.reason).toContain(openAiNoCredits().message);
    expect(observerModel.calls).toBe(1);
    const afterFailure = await memoryStore.getObservationalMemory(thread.thread, thread.resource);
    expect(afterFailure?.activeObservations ?? '').toBe('');
    expect(afterFailure?.lastObservedAt).toBeFalsy();

    // Credits are added; the next turn observes the window the failed turn left behind.
    observerModel.recover();
    const next = await agent.generate('Second question.', { memory: thread });
    expect(next.tripwire).toBeFalsy();
    expect(observerModel.prompts.join('\n')).toContain('capital of France');
    const afterRecovery = await memoryStore.getObservationalMemory(thread.thread, thread.resource);
    expect(afterRecovery?.activeObservations).toContain('User greeted');
  });
});
