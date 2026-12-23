import { convertArrayToReadableStream, MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';
import { coreFeatures } from '../../../features';
import { hasFreeFormObject } from '../../../llm/model/free-form-object';
import { modelSupportsStructuredOutput } from '../../../llm/model/provider-registry';
import { ModelRouterLanguageModel } from '../../../llm/model/router';
import { MAX_EXACT_JSON_MEASUREMENT_CODE_UNITS } from '../../../observability/content-free-measurement';
import { getSemanticResponseSchema } from '../../base/schema';
import {
  countStructuredOutputParameters,
  execute,
  anthropicStrictOutputCarries,
  resolveJsonPromptInjection,
  sendsNativeResponseFormat,
  usesOpenAIStrictJsonSchema,
} from './execute';
import { testUsage } from './test-utils';

// The provider retry timing test needs p-retry's real backoff rather than the instant one from the shared test setup.
vi.mock('../../../../node_modules/p-retry', importOriginal => importOriginal());

const inputMessages = [{ role: 'user' as const, content: [{ type: 'text' as const, text: 'Summarize the plan.' }] }];
const schema = z.object({ suggestions: z.array(z.string()).min(1).max(3) });

async function readStream(stream: ReadableStream) {
  const reader = stream.getReader();
  try {
    while (true) {
      const { done } = await reader.read();
      if (done) break;
    }
  } finally {
    reader.releaseLock();
  }
}

describe('execute structured output prompt handling', () => {
  it('resolves automatic prompt injection from tri-state capability data', () => {
    expect(resolveJsonPromptInjection('auto', true)).toBeUndefined();
    expect(resolveJsonPromptInjection('auto', false)).toBe('inline');
    expect(resolveJsonPromptInjection('auto', undefined)).toBe('inline');
    expect(resolveJsonPromptInjection('system', undefined)).toBe('system');
  });

  it('advertises inline JSON prompt injection support', () => {
    expect(coreFeatures.has('json-prompt-injection:inline')).toBe(true);
  });

  it('injects direct structured output schema into the leading system message for boolean and system modes', async () => {
    const capturedPrompts: unknown[] = [];
    const model = new MockLanguageModelV2({
      doStream: async ({ prompt }: any) => {
        capturedPrompts.push(prompt);
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-system', modelId: 'mock-model-id', timestamp: new Date(0) },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: '{"suggestions":["ship"]}' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });

    for (const jsonPromptInjection of [true, 'system'] as const) {
      const stream = execute({
        runId: `test-run-id-${jsonPromptInjection}`,
        model: model as any,
        inputMessages,
        onResult: () => {},
        methodType: 'stream',
        structuredOutput: {
          schema,
          jsonPromptInjection,
        },
      });
      await readStream(stream);
    }

    expect(capturedPrompts).toHaveLength(2);
    for (const capturedPrompt of capturedPrompts) {
      expect((capturedPrompt as any[])[0].role).toBe('system');
      expect(JSON.stringify((capturedPrompt as any[])[0])).toContain('suggestions');
    }
  });

  it('injects direct structured output schema into the latest user message for inline mode', async () => {
    let capturedPrompt: unknown;
    let capturedResponseFormat: unknown;
    const model = new MockLanguageModelV2({
      doStream: async ({ prompt, responseFormat }: any) => {
        capturedPrompt = prompt;
        capturedResponseFormat = responseFormat;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-inline', modelId: 'mock-model-id', timestamp: new Date(0) },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: '{"suggestions":["ship"]}' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });

    const messages = [
      { role: 'system' as const, content: 'Keep this prefix stable.' },
      { role: 'user' as const, content: [{ type: 'text' as const, text: 'First request.' }] },
      { role: 'assistant' as const, content: [{ type: 'text' as const, text: 'First response.' }] },
      { role: 'user' as const, content: [{ type: 'text' as const, text: 'Extract now.' }] },
    ];

    const stream = execute({
      runId: 'test-run-id-inline',
      model: model as any,
      inputMessages: messages,
      onResult: () => {},
      methodType: 'stream',
      structuredOutput: {
        schema,
        jsonPromptInjection: 'inline',
      },
    });

    await readStream(stream);

    expect(capturedResponseFormat).toBeUndefined();
    expect((capturedPrompt as any[])[0]).toEqual(messages[0]);
    expect(JSON.stringify((capturedPrompt as any[])[1])).not.toContain(
      'Return your response as JSON matching this schema',
    );
    expect(JSON.stringify((capturedPrompt as any[])[3])).toContain('Return your response as JSON matching this schema');
    expect(JSON.stringify((capturedPrompt as any[])[3])).toContain('suggestions');
    expect(JSON.stringify((capturedPrompt as any[])[3])).toContain('Extract now.');
  });

  it('adds a user message for inline mode when no user message exists', async () => {
    let capturedPrompt: unknown;
    const model = new MockLanguageModelV2({
      doStream: async ({ prompt }: any) => {
        capturedPrompt = prompt;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-inline-no-user', modelId: 'mock-model-id', timestamp: new Date(0) },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: '{"suggestions":["ship"]}' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });

    const stream = execute({
      runId: 'test-run-id-inline-no-user',
      model: model as any,
      inputMessages: [{ role: 'system' as const, content: 'System only.' }],
      onResult: () => {},
      methodType: 'stream',
      structuredOutput: {
        schema,
        jsonPromptInjection: 'inline',
      },
    });

    await readStream(stream);

    expect((capturedPrompt as any[])[0]).toEqual({ role: 'system', content: 'System only.' });
    expect((capturedPrompt as any[])[1].role).toBe('user');
    expect(JSON.stringify((capturedPrompt as any[])[1])).toContain('Return your response as JSON matching this schema');
  });
  it('does not inject processor schema instructions into the main prompt when useAgent is enabled', async () => {
    let capturedPrompt: unknown;
    const model = new MockLanguageModelV2({
      doStream: async ({ prompt }: any) => {
        capturedPrompt = prompt;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: 'Main agent summary.' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });

    const stream = execute({
      runId: 'test-run-id',
      model: model as any,
      inputMessages,
      onResult: () => {},
      methodType: 'stream',
      structuredOutput: {
        schema,
        model: model as any,
        useAgent: true,
      },
    });

    await readStream(stream);

    expect(capturedPrompt).toEqual(inputMessages);
    expect(JSON.stringify(capturedPrompt)).not.toContain(
      'Your response will be processed by another agent to extract structured data',
    );
  });

  it('injects processor schema instructions into the main prompt when useAgent is disabled', async () => {
    let capturedPrompt: unknown;
    const model = new MockLanguageModelV2({
      doStream: async ({ prompt }: any) => {
        capturedPrompt = prompt;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: 'Main agent summary.' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });

    const stream = execute({
      runId: 'test-run-id',
      model: model as any,
      inputMessages,
      onResult: () => {},
      methodType: 'stream',
      structuredOutput: {
        schema,
        model: model as any,
      },
    });

    await readStream(stream);

    expect(capturedPrompt).not.toEqual(inputMessages);
    const promptJson = JSON.stringify(capturedPrompt);
    expect(promptJson).toContain('Your response will be processed by another agent to extract structured data');
    expect(promptJson).toContain('suggestions');
  });

  it.each([
    [false, false],
    [true, true],
  ])('processor mode with jsonPromptInjection: %s injects schema hint: %s', async (jsonPromptInjection, injects) => {
    let capturedPrompt: unknown;
    const model = new MockLanguageModelV2({
      doStream: async ({ prompt }: any) => {
        capturedPrompt = prompt;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: 'Main agent summary.' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });

    const stream = execute({
      runId: 'test-run-24440',
      model: model as any,
      inputMessages,
      onResult: () => {},
      methodType: 'stream',
      structuredOutput: { schema, model: model as any, jsonPromptInjection },
    });

    await readStream(stream);

    const promptJson = JSON.stringify(capturedPrompt);
    if (injects) {
      expect(promptJson).toContain('Your response will be processed by another agent to extract structured data');
    } else {
      expect(capturedPrompt).toEqual(inputMessages);
      expect(promptJson).not.toContain('suggestions');
    }
  });
});

describe('execute prepared provider request measurements', () => {
  const utf8JsonBytes = (value: unknown) => new TextEncoder().encode(JSON.stringify(value)).byteLength;

  it('reports exact content-free sizes for the final request passed to the provider adapter', async () => {
    let capturedRequest: Record<string, unknown> | undefined;
    let measurement: Record<string, unknown> | undefined;
    const model = new MockLanguageModelV2({
      doStream: async (request: any) => {
        capturedRequest = request;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-sized', modelId: 'mock-model-id', timestamp: new Date(0) },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: '{"suggestions":["ship"]}' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });
    const messages = [
      { role: 'system' as const, content: 'SYSTEM_INSTRUCTION_CANARY' },
      { role: 'user' as const, content: [{ type: 'text' as const, text: 'PROMPT_SECRET_CANARY café' }] },
      { role: 'assistant' as const, content: [{ type: 'text' as const, text: 'MODEL_OUTPUT_CANARY' }] },
      {
        role: 'tool' as const,
        content: [
          {
            type: 'tool-result' as const,
            toolCallId: 'call-1',
            toolName: 'lookup',
            output: { type: 'text' as const, value: 'TOOL_RESULT_CANARY' },
          },
        ],
      },
    ];

    const stream = execute({
      runId: 'test-run-id-sized',
      model: model as any,
      inputMessages: messages,
      tools: {
        lookup: {
          description: 'TOOL_SCHEMA_CANARY',
          inputSchema: z.object({ query: z.string().describe('TOOL_SCHEMA_FIELD_CANARY') }),
          execute: async () => 'unused',
        },
      },
      toolChoice: 'auto',
      providerOptions: {
        azure: { reasoningEffort: 'low', privateDeployment: 'PROVIDER_OPTION_CANARY' },
      },
      modelSettings: { temperature: 0.2 },
      structuredOutput: { schema },
      onPreparedRequest: value => {
        measurement = value as unknown as Record<string, unknown>;
      },
      onResult: () => {},
      methodType: 'stream',
    });

    await readStream(stream);

    expect(capturedRequest).toBeDefined();
    expect(measurement).toMatchObject({
      measurementState: 'measured',
      providerBreakdownState: 'serialized_components_non_additive',
      providerMessageCount: 4,
      providerSystemMessageCount: 1,
      providerUserMessageCount: 1,
      providerAssistantMessageCount: 1,
      providerToolMessageCount: 1,
      providerOtherMessageCount: 0,
      providerToolCount: 1,
      providerResponseSchemaState: 'measured',
      providerReasoningEffortState: 'measured',
      providerReasoningEffort: 'low',
    });
    expect(measurement?.providerRequestBytes).toBe(utf8JsonBytes(capturedRequest));
    expect(measurement?.providerMessageBytes).toBe(utf8JsonBytes(capturedRequest?.prompt));
    expect(measurement?.providerToolSchemaBytes).toBe(utf8JsonBytes(capturedRequest?.tools));
    expect(measurement?.providerResponseSchemaBytes).toBe(
      utf8JsonBytes((capturedRequest?.responseFormat as { schema?: unknown } | undefined)?.schema),
    );
    expect(measurement?.providerSystemMessageBytes).toBe(utf8JsonBytes(messages[0]));
    expect(measurement?.providerUserMessageBytes).toBe(utf8JsonBytes(messages[1]));
    expect(measurement?.providerAssistantMessageBytes).toBe(utf8JsonBytes(messages[2]));
    expect(measurement?.providerToolMessageBytes).toBe(utf8JsonBytes(messages[3]));
    expect(measurement?.providerPreparationMs).toEqual(expect.any(Number));
    expect(measurement?.providerMeasurementMs).toEqual(expect.any(Number));
    expect(measurement?.providerDispatchTimestampMs).toEqual(expect.any(Number));
    expect(JSON.stringify(measurement)).not.toMatch(
      /PROMPT_SECRET_CANARY|SYSTEM_INSTRUCTION_CANARY|MODEL_OUTPUT_CANARY|TOOL_SCHEMA_CANARY|TOOL_RESULT_CANARY/u,
    );
    expect(JSON.stringify(measurement)).not.toContain('PROVIDER_OPTION_CANARY');
  });

  it('labels inline and absent response schemas without success-shaped zeroes', async () => {
    const measurements: Array<Record<string, unknown>> = [];
    const model = new MockLanguageModelV2({
      doStream: async () => ({
        stream: convertArrayToReadableStream([
          { type: 'stream-start', warnings: [] },
          { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
        ]),
        request: { body: '' },
        response: { headers: {} },
        warnings: [] as any[],
      }),
    });

    for (const structuredOutput of [{ schema, jsonPromptInjection: 'inline' as const }, undefined]) {
      const stream = execute({
        runId: `test-run-id-schema-${measurements.length}`,
        model: model as any,
        inputMessages,
        structuredOutput,
        onPreparedRequest: value => measurements.push(value as unknown as Record<string, unknown>),
        onResult: () => {},
        methodType: 'stream',
      });
      await readStream(stream);
    }

    expect(measurements[0]).toMatchObject({
      providerResponseSchemaState: 'inline_in_prompt',
      providerReasoningEffortState: 'provider_default',
    });
    expect(measurements[0]?.providerResponseSchemaBytes).toEqual(expect.any(Number));
    expect(measurements[1]).toMatchObject({ providerResponseSchemaState: 'not_applicable' });
    expect(measurements[1]).not.toHaveProperty('providerResponseSchemaBytes');
  });

  it('retains descriptor-safe reasoning when the provider envelope is too large to measure', async () => {
    const oversizedText = 'x'.repeat(MAX_EXACT_JSON_MEASUREMENT_CODE_UNITS + 1);
    let capturedPrompt: unknown;
    let measurement: Record<string, unknown> | undefined;
    const model = new MockLanguageModelV2({
      doStream: async ({ prompt }: any) => {
        capturedPrompt = prompt;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });

    const stream = execute({
      runId: 'test-run-id-oversized-measurement',
      model: model as any,
      inputMessages: [{ role: 'user', content: [{ type: 'text', text: oversizedText }] }],
      providerOptions: { azure: { reasoningEffort: 'low' } },
      onPreparedRequest: value => {
        measurement = value as unknown as Record<string, unknown>;
      },
      onResult: () => {},
      methodType: 'stream',
    });
    await readStream(stream);

    expect(JSON.stringify(capturedPrompt)).toContain(oversizedText);
    expect(measurement).toMatchObject({
      measurementState: 'unknown',
      providerMessageCount: 1,
      providerUserMessageCount: 1,
      providerToolCount: 0,
      providerToolSchemaState: 'not_applicable',
      providerResponseSchemaState: 'not_applicable',
      providerReasoningEffortState: 'measured',
      providerReasoningEffort: 'low',
    });
    expect(measurement).not.toHaveProperty('providerMessageBytes');
    expect(measurement).not.toHaveProperty('providerRequestBytes');
    expect(JSON.stringify(measurement)).not.toContain(oversizedText);
  });

  it('does not invoke provider-option accessors while classifying reasoning telemetry', async () => {
    let reasoningAccessorReads = 0;
    const azureOptions = Object.defineProperty({}, 'reasoningEffort', {
      enumerable: true,
      get() {
        reasoningAccessorReads += 1;
        return 'low';
      },
    });
    let readsAtDispatch = -1;
    let measurement: Record<string, unknown> | undefined;
    const model = new MockLanguageModelV2({
      doStream: async () => {
        readsAtDispatch = reasoningAccessorReads;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });

    const stream = execute({
      runId: 'test-run-id-provider-accessor',
      model: model as any,
      inputMessages,
      providerOptions: { azure: azureOptions } as any,
      onPreparedRequest: value => {
        measurement = value as unknown as Record<string, unknown>;
      },
      onResult: () => {},
      methodType: 'stream',
    });
    await readStream(stream);

    expect(readsAtDispatch).toBeGreaterThanOrEqual(0);
    expect(reasoningAccessorReads).toBe(readsAtDispatch);
    expect(measurement).toMatchObject({
      measurementState: 'unknown',
      providerReasoningEffortState: 'unknown',
    });
  });

  it('dispatches before measuring or notifying and ignores observability callback failures', async () => {
    const order: string[] = [];
    const doStream = vi.fn(async () => {
      order.push('provider-dispatched');
      return {
        stream: convertArrayToReadableStream([
          { type: 'stream-start', warnings: [] },
          { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
        ]),
        request: { body: '' },
        response: { headers: {} },
        warnings: [] as any[],
      };
    });
    const stream = execute({
      runId: 'test-run-id-callback-error',
      model: new MockLanguageModelV2({ doStream }) as any,
      inputMessages,
      onPreparedRequest: () => {
        order.push('observer-notified');
        throw new Error('observer failed');
      },
      onResult: () => {},
      methodType: 'stream',
    });

    await readStream(stream);
    expect(doStream).toHaveBeenCalledTimes(1);
    expect(order).toEqual(['provider-dispatched', 'observer-notified']);
  });

  it('measures every provider retry and anchors the successful attempt separately', async () => {
    const measurements: Array<Record<string, unknown>> = [];
    const providerRequests: Array<Record<string, unknown>> = [];
    const startedAttempts: number[] = [];
    const failedAttempts: number[] = [];
    let providerCalls = 0;
    const model = new MockLanguageModelV2({
      doStream: async providerRequest => {
        providerCalls += 1;
        const mutableProviderRequest = providerRequest as unknown as Record<string, unknown>;
        providerRequests.push(mutableProviderRequest);
        expect(mutableProviderRequest.adapterMutation).toBeUndefined();
        if (providerCalls === 1) {
          mutableProviderRequest.adapterMutation = 'failed-attempt-only';
          throw new Error('transient provider failure');
        }
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });
    const stream = execute({
      runId: 'test-run-id-provider-retry',
      model: model as any,
      inputMessages,
      modelSettings: { maxRetries: 1 },
      onPreparedRequest: value => measurements.push(value as unknown as Record<string, unknown>),
      onProviderAttemptStart: providerAttempt => startedAttempts.push(providerAttempt),
      onProviderAttemptError: ({ providerAttempt }) => failedAttempts.push(providerAttempt),
      onResult: () => {},
      methodType: 'stream',
    });

    await readStream(stream);

    expect(providerCalls).toBe(2);
    expect(providerRequests[1]).not.toBe(providerRequests[0]);
    expect(startedAttempts).toEqual([1, 2]);
    expect(failedAttempts).toEqual([1]);
    expect(measurements).toHaveLength(2);
    expect(measurements.map(value => value.providerAttempt)).toEqual([1, 2]);
    const firstDispatchTimestampMs = Number(measurements[0]?.providerDispatchTimestampMs);
    const secondDispatchTimestampMs = Number(measurements[1]?.providerDispatchTimestampMs);
    const secondPreparationMs = Number(measurements[1]?.providerPreparationMs);
    const retryDispatchGapMs = secondDispatchTimestampMs - firstDispatchTimestampMs;
    expect(Number(measurements[0]?.providerPreparationMs)).toBeGreaterThanOrEqual(0);
    expect(secondPreparationMs).toBeGreaterThanOrEqual(0);
    expect(retryDispatchGapMs).toBeGreaterThanOrEqual(900);
    expect(secondPreparationMs).toBeLessThan(retryDispatchGapMs / 2);
  });
});

describe('execute compact structuredOutput.instructions (issue #23798)', () => {
  const INLINE_SCHEMA_PREFIX = 'Return your response as JSON matching this schema';
  const SYSTEM_SCHEMA_PREFIX = 'JSON schema:';
  const SENTINEL = '__mastra23798Sentinel';
  const INSTRUCTIONS = 'FIELDS: a,b';
  const sentinelSchema = z.object({
    __mastra23798Sentinel: z.string(),
  });

  function makeCapturingModel() {
    const captured: { prompt?: any } = {};
    const model = new MockLanguageModelV2({
      doStream: async ({ prompt }: any) => {
        captured.prompt = prompt;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-23798', modelId: 'mock-model-id', timestamp: new Date(0) },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: '{"__mastra23798Sentinel":"ok"}' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });
    return { model, captured };
  }

  async function run({ messages, structuredOutput, runId }: { messages: any[]; structuredOutput: any; runId: string }) {
    const { model, captured } = makeCapturingModel();
    const stream = execute({
      runId,
      model: model as any,
      inputMessages: messages,
      onResult: () => {},
      methodType: 'stream',
      structuredOutput,
    });
    await readStream(stream);
    return captured.prompt as any[];
  }

  it('substitutes instructions for the schema dump in the leading system message', async () => {
    const prompt = await run({
      runId: 'test-run-23798-system',
      messages: [
        { role: 'system' as const, content: 'Keep this prefix stable.' },
        { role: 'user' as const, content: [{ type: 'text' as const, text: 'Extract now.' }] },
      ],
      structuredOutput: { schema: sentinelSchema, jsonPromptInjection: 'system', instructions: INSTRUCTIONS },
    });

    expect(prompt[0]).toEqual({ role: 'system', content: `Keep this prefix stable.\n\n${INSTRUCTIONS}` });
    const promptJson = JSON.stringify(prompt);
    expect(promptJson).not.toContain(INLINE_SCHEMA_PREFIX);
    expect(promptJson).not.toContain(SYSTEM_SCHEMA_PREFIX);
    expect(promptJson).not.toContain(SENTINEL);
  });

  it("substitutes instructions when 'auto' resolves to injection on a model without native support", async () => {
    const prompt = await run({
      runId: 'test-run-23798-auto',
      messages: [
        { role: 'system' as const, content: 'Keep this prefix stable.' },
        { role: 'user' as const, content: [{ type: 'text' as const, text: 'Extract now.' }] },
      ],
      structuredOutput: { schema: sentinelSchema, jsonPromptInjection: 'auto', instructions: INSTRUCTIONS },
    });

    // 'auto' resolves to inline injection when capability data says the model has no native
    // structured output, so the compact text lands on the latest user message.
    const promptJson = JSON.stringify(prompt);
    expect(promptJson).toContain(INSTRUCTIONS);
    expect(prompt[0]).toEqual({ role: 'system', content: 'Keep this prefix stable.' });
    expect(promptJson).not.toContain(INLINE_SCHEMA_PREFIX);
    expect(promptJson).not.toContain(SYSTEM_SCHEMA_PREFIX);
    expect(promptJson).not.toContain(SENTINEL);
  });

  it('creates a system message carrying the instructions when none exists', async () => {
    const prompt = await run({
      runId: 'test-run-23798-system-none',
      messages: [{ role: 'user' as const, content: [{ type: 'text' as const, text: 'Extract now.' }] }],
      structuredOutput: { schema: sentinelSchema, jsonPromptInjection: true, instructions: INSTRUCTIONS },
    });

    expect(prompt[0]).toEqual({ role: 'system', content: INSTRUCTIONS });
    expect(prompt[1]).toEqual({ role: 'user', content: [{ type: 'text', text: 'Extract now.' }] });
    const promptJson = JSON.stringify(prompt);
    expect(promptJson).not.toContain(INLINE_SCHEMA_PREFIX);
    expect(promptJson).not.toContain(SYSTEM_SCHEMA_PREFIX);
    expect(promptJson).not.toContain(SENTINEL);
  });

  it('substitutes instructions for the schema dump in the latest user message for inline mode', async () => {
    const messages = [
      { role: 'system' as const, content: 'Keep this prefix stable.' },
      { role: 'user' as const, content: [{ type: 'text' as const, text: 'First request.' }] },
      { role: 'assistant' as const, content: [{ type: 'text' as const, text: 'First response.' }] },
      { role: 'user' as const, content: [{ type: 'text' as const, text: 'Extract now.' }] },
    ];
    const prompt = await run({
      runId: 'test-run-23798-inline',
      messages,
      structuredOutput: { schema: sentinelSchema, jsonPromptInjection: 'inline', instructions: INSTRUCTIONS },
    });

    expect(prompt[0]).toEqual(messages[0]);
    expect(prompt[3].content.at(-1)).toEqual({ type: 'text', text: INSTRUCTIONS });
    const promptJson = JSON.stringify(prompt);
    expect(promptJson).not.toContain(INLINE_SCHEMA_PREFIX);
    expect(promptJson).not.toContain(SYSTEM_SCHEMA_PREFIX);
    expect(promptJson).not.toContain(SENTINEL);
  });

  it('adds a user message carrying the instructions for inline mode when no user message exists', async () => {
    const prompt = await run({
      runId: 'test-run-23798-inline-none',
      messages: [{ role: 'system' as const, content: 'System only.' }],
      structuredOutput: { schema: sentinelSchema, jsonPromptInjection: 'inline', instructions: INSTRUCTIONS },
    });

    expect(prompt[0]).toEqual({ role: 'system', content: 'System only.' });
    expect(prompt[1]).toEqual({ role: 'user', content: [{ type: 'text', text: INSTRUCTIONS }] });
    const promptJson = JSON.stringify(prompt);
    expect(promptJson).not.toContain(INLINE_SCHEMA_PREFIX);
    expect(promptJson).not.toContain(SYSTEM_SCHEMA_PREFIX);
    expect(promptJson).not.toContain(SENTINEL);
  });

  it('falls back to the generated schema instruction for whitespace-only instructions', async () => {
    const messages = [
      { role: 'system' as const, content: 'Keep this prefix stable.' },
      { role: 'user' as const, content: [{ type: 'text' as const, text: 'Extract now.' }] },
    ];
    const withWhitespace = await run({
      runId: 'test-run-23798-blank',
      messages,
      structuredOutput: { schema: sentinelSchema, jsonPromptInjection: 'system', instructions: '   ' },
    });
    const withNone = await run({
      runId: 'test-run-23798-none',
      messages,
      structuredOutput: { schema: sentinelSchema, jsonPromptInjection: 'system' },
    });

    expect(JSON.stringify(withWhitespace)).toBe(JSON.stringify(withNone));
    expect(JSON.stringify(withWhitespace)).toContain(SYSTEM_SCHEMA_PREFIX);
    expect(JSON.stringify(withWhitespace)).toContain(SENTINEL);
  });

  it('does not substitute instructions on the processor path', async () => {
    const { model: structuringModel } = makeCapturingModel();
    const prompt = await run({
      runId: 'test-run-23798-processor',
      messages: [{ role: 'user' as const, content: [{ type: 'text' as const, text: 'Extract now.' }] }],
      structuredOutput: {
        schema: sentinelSchema,
        model: structuringModel as any,
        jsonPromptInjection: 'system',
        instructions: INSTRUCTIONS,
      },
    });

    const promptJson = JSON.stringify(prompt);
    expect(promptJson).toContain('Your response will be processed by another agent to extract structured data');
    expect(promptJson).toContain(SENTINEL);
    expect(promptJson).not.toContain(INSTRUCTIONS);
  });
});

describe('execute sampling-param stripping (issue #23319)', () => {
  function makeCapturingModel(provider: string, modelId: string) {
    const captured: { options?: any } = {};
    const model = new MockLanguageModelV2({
      provider,
      modelId,
      doStream: async (options: any) => {
        captured.options = options;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-strip', modelId, timestamp: new Date(0) },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: 'ok' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });
    return { model, captured };
  }

  async function run(model: MockLanguageModelV2) {
    const stream = execute({
      runId: 'test-run-id-strip',
      model: model as any,
      inputMessages,
      onResult: () => {},
      methodType: 'stream',
      modelSettings: { temperature: 0, topP: 0.5, topK: 10 } as any,
    });
    await readStream(stream);
  }

  it('strips temperature/topP/topK for provider-instance models that reject them', async () => {
    const { model, captured } = makeCapturingModel('openai', 'gpt-5-pro');
    await run(model);
    expect(captured.options.temperature).toBeUndefined();
    expect(captured.options.topP).toBeUndefined();
    expect(captured.options.topK).toBeUndefined();
  });

  it('keeps sampling params for models that support temperature', async () => {
    const { model, captured } = makeCapturingModel('openai', 'gpt-4o');
    await run(model);
    expect(captured.options.temperature).toBe(0);
    expect(captured.options.topP).toBe(0.5);
    expect(captured.options.topK).toBe(10);
  });

  it('keeps sampling params when capability data is unknown', async () => {
    const { model, captured } = makeCapturingModel('mock-provider', 'mock-model-id');
    await run(model);
    expect(captured.options.temperature).toBe(0);
    expect(captured.options.topP).toBe(0.5);
    expect(captured.options.topK).toBe(10);
  });
});

describe('execute OpenAI strict-mode schema preparation (issue #23795)', () => {
  const strictSchema = z.object({
    tags: z.array(z.string()).min(1).max(3),
    nested: z.object({ subject: z.string(), note: z.string().optional() }),
  });

  function makeCapturingModel(provider: string, supportsStructuredOutputs?: boolean) {
    const captured: { options?: any } = {};
    const model = new MockLanguageModelV2({
      provider,
      modelId: 'gpt-4o',
      doStream: async (options: any) => {
        captured.options = options;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'response-metadata', id: 'id-strict', modelId: 'gpt-4o', timestamp: new Date(0) },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: '{"tags":["a"],"nested":{"subject":"s","note":null}}' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });
    if (supportsStructuredOutputs !== undefined) {
      Object.assign(model, { supportsStructuredOutputs });
    }
    return { model, captured };
  }

  async function run(
    model: MockLanguageModelV2,
    options: { providerOptions?: Record<string, any>; jsonPromptInjection?: boolean; schema?: any } = {},
  ) {
    const stream = execute({
      runId: 'test-run-id-strict',
      model: model as any,
      inputMessages,
      onResult: () => {},
      methodType: 'stream',
      providerOptions: options.providerOptions,
      structuredOutput: { schema: options.schema ?? strictSchema, jsonPromptInjection: options.jsonPromptInjection },
    });
    await readStream(stream);
  }

  function expectPreparedSchema(responseFormat: any) {
    expect(responseFormat.type).toBe('json');
    const sentSchema = responseFormat.schema;
    expect(sentSchema.additionalProperties).toBe(false);
    expect(sentSchema.required).toEqual(['tags', 'nested']);
    expect(sentSchema.properties.tags.minItems).toBeUndefined();
    expect(sentSchema.properties.tags.maxItems).toBeUndefined();
    expect(sentSchema.properties.nested.required).toEqual(['subject', 'note']);
    expect(sentSchema.properties.nested.additionalProperties).toBe(false);
  }

  function expectUnpreparedSchema(responseFormat: any) {
    expect(responseFormat.type).toBe('json');
    const sentSchema = responseFormat.schema;
    expect(sentSchema.properties.tags.minItems).toBe(1);
    expect(sentSchema.properties.tags.maxItems).toBe(3);
    expect(sentSchema.properties.nested.required).toEqual(['subject']);
  }

  it('prepares the schema and opts into strict mode for OpenAI models', async () => {
    const { model, captured } = makeCapturingModel('openai.chat');
    await run(model);
    expectPreparedSchema(captured.options.responseFormat);
    expect(captured.options.providerOptions?.openai?.strictJsonSchema).toBe(true);
  });

  // OpenAI strict mode cannot express free-form keys, so a z.record() field is sent non-strict (#25235).
  it('sends schemas with a record field non-strict and unprepared for OpenAI models', async () => {
    const { model, captured } = makeCapturingModel('openai.responses');
    await run(model, { schema: z.object({ summary: z.string(), labels: z.record(z.string(), z.string()) }) });
    const sent = captured.options.responseFormat.schema;
    expect(sent.properties.labels.additionalProperties).toEqual({ type: 'string' });
    expect(captured.options.providerOptions?.openai?.strictJsonSchema).toBe(false);
  });

  it('keeps strict mode for record schemas when the user opts in explicitly', async () => {
    const { model, captured } = makeCapturingModel('openai.responses');
    await run(model, {
      schema: z.object({ labels: z.record(z.string(), z.string()) }),
      providerOptions: { openai: { strictJsonSchema: true } },
    });
    expect(captured.options.providerOptions?.openai?.strictJsonSchema).toBe(true);
  });

  it('honors openaiCompatible.strictJsonSchema: false for openai-compatible record schemas', async () => {
    const { model, captured } = makeCapturingModel('openai-compatible.chat', true);
    await run(model, {
      schema: z.object({ labels: z.record(z.string(), z.string()) }),
      providerOptions: { openaiCompatible: { strictJsonSchema: false } },
    });
    expect(captured.options.responseFormat.schema.properties.labels.additionalProperties).toEqual({ type: 'string' });
    expect(captured.options.providerOptions?.openai).toBeUndefined();
  });

  // openai-compatible sends strict by default, so the schema must be prepared to match.
  it('prepares record schemas for openai-compatible models that keep the strict default', async () => {
    const { model, captured } = makeCapturingModel('openai-compatible.chat', true);
    await run(model, { schema: z.object({ labels: z.record(z.string(), z.string()) }) });
    expect(captured.options.responseFormat.schema.properties.labels.additionalProperties).toBe(false);
    expect(captured.options.providerOptions?.openai).toBeUndefined();
  });

  it('sends schemas with a record inside a tuple non-strict for OpenAI models', async () => {
    const { model, captured } = makeCapturingModel('openai.responses');
    await run(model, { schema: z.object({ pair: z.tuple([z.string(), z.record(z.string(), z.string())]) }) });
    expect(captured.options.providerOptions?.openai?.strictJsonSchema).toBe(false);
  });

  describe('hasFreeFormObject', () => {
    it('ignores a property that is named like a schema keyword', () => {
      const schema = {
        type: 'object',
        additionalProperties: false,
        properties: { additionalProperties: { type: 'boolean' }, propertyNames: { type: 'string' } },
      };
      expect(hasFreeFormObject(schema)).toBe(false);
    });

    it('ignores data keywords that contain schema-like values', () => {
      const schema = {
        type: 'object',
        additionalProperties: false,
        properties: {
          config: {
            type: 'string',
            default: { propertyNames: {} },
            examples: [{ additionalProperties: true }],
            enum: [{ patternProperties: {} }],
          },
        },
      };
      expect(hasFreeFormObject(schema)).toBe(false);
    });

    it('finds free-form objects nested in subschemas', () => {
      const record = { type: 'object', additionalProperties: { type: 'string' } };
      expect(hasFreeFormObject({ type: 'object', properties: { labels: record } })).toBe(true);
      expect(hasFreeFormObject({ type: 'array', items: record })).toBe(true);
      expect(hasFreeFormObject({ anyOf: [{ type: 'null' }, record] })).toBe(true);
      expect(hasFreeFormObject({ $defs: { Labels: record } })).toBe(true);
      expect(hasFreeFormObject({ type: 'array', prefixItems: [{ type: 'string' }, record] })).toBe(true);
    });
  });

  it('prepares the schema for OpenAI-compatible models that send strict json_schema by default', async () => {
    const { model, captured } = makeCapturingModel('azure-foundry.chat', true);
    await run(model);
    expectPreparedSchema(captured.options.responseFormat);
    expect(captured.options.providerOptions?.openai).toBeUndefined();
  });

  it.each([
    ['provider name', { 'azure-foundry': { strictJsonSchema: false } }],
    ['camelCase provider name', { azureFoundry: { strictJsonSchema: false } }],
    ['openaiCompatible', { openaiCompatible: { strictJsonSchema: false } }],
  ])('leaves the schema alone when strict mode is disabled through %s provider options', async (_, providerOptions) => {
    const { model, captured } = makeCapturingModel('azure-foundry.chat', true);
    await run(model, { providerOptions });
    expectUnpreparedSchema(captured.options.responseFormat);
  });

  it('uses the camelCase provider options when they conflict with the raw provider name', async () => {
    const { model, captured } = makeCapturingModel('azure-foundry.chat', true);
    await run(model, {
      providerOptions: { 'azure-foundry': { strictJsonSchema: false }, azureFoundry: { strictJsonSchema: true } },
    });
    expectPreparedSchema(captured.options.responseFormat);
  });

  it('leaves the schema alone for models that do not send a strict json_schema', async () => {
    for (const supportsStructuredOutputs of [undefined, false]) {
      const { model, captured } = makeCapturingModel('azure-foundry.chat', supportsStructuredOutputs);
      await run(model);
      expectUnpreparedSchema(captured.options.responseFormat);
    }
  });

  it('does not prepare the schema when JSON prompt injection replaces the native response format', async () => {
    const { model, captured } = makeCapturingModel('azure-foundry.chat', true);
    await run(model, { jsonPromptInjection: true });
    expect(captured.options.responseFormat).toBeUndefined();
    expect(captured.options.prompt[0].content).toContain('"minItems":1');
  });

  it('decides model-router models by provider id', () => {
    expect(usesOpenAIStrictJsonSchema(new ModelRouterLanguageModel('anthropic/claude-sonnet-4-5'))).toBe(false);
    expect(usesOpenAIStrictJsonSchema(new ModelRouterLanguageModel('openai/gpt-4o'))).toBe(true);
  });

  it('prepares the schema for Azure OpenAI models opted into strict mode without changing the flag (#28593)', async () => {
    const { model, captured } = makeCapturingModel('azure.responses');
    await run(model, { providerOptions: { openai: { strictJsonSchema: true } } });
    expectPreparedSchema(captured.options.responseFormat);
    expect(captured.options.providerOptions).toEqual({ openai: { strictJsonSchema: true } });
  });

  it('leaves the Azure OpenAI default request untouched', async () => {
    const { model, captured } = makeCapturingModel('azure.responses');
    await run(model);
    expectUnpreparedSchema(captured.options.responseFormat);
    expect(captured.options.providerOptions).toBeUndefined();
  });

  // Preparing would turn the record into an object with no keys, so the model could only return {}.
  it('does not empty record fields for Azure OpenAI models in strict mode', async () => {
    const { model, captured } = makeCapturingModel('azure.responses');
    await run(model, {
      providerOptions: { openai: { strictJsonSchema: true } },
      schema: z.object({ labels: z.record(z.string(), z.string()) }),
    });
    expect(captured.options.responseFormat.schema.properties.labels.additionalProperties).toEqual({ type: 'string' });
  });

  // Mirrors where @ai-sdk/azure reads `strictJsonSchema` and its default, so the schema is prepared
  // exactly when the request goes out strict (#28593).
  it.each([
    // AzureOpenAIGateway router models resolve to AI SDK 5 and mirror `azure` over `openai`.
    ['azure-openai', 'v2', undefined, false],
    ['azure-openai', 'v2', { azure: { strictJsonSchema: true } }, true],
    ['azure-openai', 'v2', { openai: { strictJsonSchema: true } }, true],
    ['azure-openai', 'v2', { azure: { strictJsonSchema: false }, openai: { strictJsonSchema: true } }, false],
    // AI SDK 5 models read `openai` only.
    ['azure.responses', 'v2', undefined, false],
    ['azure.responses', 'v2', { openai: { strictJsonSchema: true } }, true],
    ['azure.responses', 'v2', { azure: { strictJsonSchema: true } }, false],
    ['azure.chat', 'v2', { openai: { strictJsonSchema: true } }, true],
    // AI SDK 6+ Responses reads `azure`, falling back to `openai` only when `azure` is absent.
    ['azure.responses', 'v3', undefined, true],
    ['azure.responses', 'v3', { azure: { strictJsonSchema: false } }, false],
    ['azure.responses', 'v3', { openai: { strictJsonSchema: false } }, false],
    ['azure.responses', 'v4', { azure: { parallelToolCalls: false }, openai: { strictJsonSchema: false } }, true],
    // AI SDK 6+ Chat reads `openai` only.
    ['azure.chat', 'v3', undefined, true],
    ['azure.chat', 'v3', { azure: { strictJsonSchema: false } }, true],
    ['azure.chat', 'v3', { openai: { strictJsonSchema: false } }, false],
    // Non-OpenAI models served by @ai-sdk/azure keep their own handling.
    ['azure.deepseek', 'v3', undefined, false],
  ])('%s (%s) with %j sends strict json_schema: %s', (provider, specificationVersion, providerOptions, expected) => {
    expect(usesOpenAIStrictJsonSchema({ provider, specificationVersion }, providerOptions as any)).toBe(expected);
  });

  // Azure rejects a strict json_schema that carries a free-form object, and the AI SDK 6+ Azure models
  // send strict by default, so that combination falls back to non-strict without touching the schema (#29628).
  const recordSchema = z.object({ summary: z.string(), labels: z.record(z.string(), z.string()) });

  // MockLanguageModelV2 defaults to 'v2' (AI SDK 5, which is non-strict by default); AI SDK 6+ Azure
  // models are 'v3' and send strict json_schema unless the request opts out.
  function makeStrictAzureModel(provider: string) {
    const { model, captured } = makeCapturingModel(provider);
    Object.assign(model, { specificationVersion: 'v3' });
    return { model, captured };
  }

  const expectFreeFormLabels = (responseFormat: any) =>
    expect(responseFormat.schema.properties.labels.additionalProperties).toEqual({ type: 'string' });

  it('sends a free-form schema non-strict for strict-by-default Azure Responses models (#29628)', async () => {
    const { model, captured } = makeStrictAzureModel('azure.responses');
    await run(model, { schema: recordSchema });
    expectFreeFormLabels(captured.options.responseFormat);
    // No `azure` record is created: Responses reads `openai` only while `azure` is absent.
    expect(captured.options.providerOptions).toEqual({ openai: { strictJsonSchema: false } });
  });

  it('keeps openai options on Azure Responses models when falling back to non-strict (#29628)', async () => {
    const { model, captured } = makeStrictAzureModel('azure.responses');
    await run(model, {
      schema: recordSchema,
      providerOptions: { openai: { reasoningEffort: 'high', store: false } },
    });
    expectFreeFormLabels(captured.options.responseFormat);
    expect(captured.options.providerOptions).toEqual({
      openai: { reasoningEffort: 'high', store: false, strictJsonSchema: false },
    });
  });

  it('sends a free-form schema non-strict for strict-by-default Azure Chat models (#29628)', async () => {
    const { model, captured } = makeStrictAzureModel('azure.chat');
    await run(model, { schema: recordSchema });
    expectFreeFormLabels(captured.options.responseFormat);
    expect(captured.options.providerOptions).toEqual({ openai: { strictJsonSchema: false } });
  });

  it('keeps unrelated Azure provider options when falling back to non-strict (#29628)', async () => {
    const { model, captured } = makeStrictAzureModel('azure.responses');
    await run(model, { schema: recordSchema, providerOptions: { azure: { parallelToolCalls: false } } });
    expect(captured.options.providerOptions).toEqual({
      azure: { parallelToolCalls: false, strictJsonSchema: false },
    });
  });

  it('honors an explicit azure strictJsonSchema on strict-by-default Azure models (#29628)', async () => {
    const { model, captured } = makeStrictAzureModel('azure.responses');
    await run(model, { schema: recordSchema, providerOptions: { azure: { strictJsonSchema: true } } });
    expect(captured.options.providerOptions).toEqual({ azure: { strictJsonSchema: true } });
    expectFreeFormLabels(captured.options.responseFormat);
  });

  it('honors an explicit openai strictJsonSchema on Azure Chat models (#29628)', async () => {
    const { model, captured } = makeStrictAzureModel('azure.chat');
    await run(model, { schema: recordSchema, providerOptions: { openai: { strictJsonSchema: true } } });
    expect(captured.options.providerOptions).toEqual({ openai: { strictJsonSchema: true } });
  });

  it('leaves AI SDK 5 Azure requests untouched (#29628)', async () => {
    const { model, captured } = makeCapturingModel('azure.responses');
    await run(model, { schema: recordSchema });
    expectFreeFormLabels(captured.options.responseFormat);
    expect(captured.options.providerOptions).toBeUndefined();
  });

  it('does not switch Azure to non-strict when the schema is injected into the prompt (#29628)', async () => {
    const { model, captured } = makeStrictAzureModel('azure.responses');
    await run(model, { schema: recordSchema, jsonPromptInjection: true });
    expect(captured.options.responseFormat).toBeUndefined();
    expect(captured.options.providerOptions).toBeUndefined();
  });

  it('still prepares non-free-form schemas for strict-by-default Azure models (#29628)', async () => {
    const { model, captured } = makeStrictAzureModel('azure.responses');
    await run(model);
    expectPreparedSchema(captured.options.responseFormat);
    expect(captured.options.providerOptions).toBeUndefined();
  });

  // The model reads the `azure` record and ignores `openai` whenever `azure` is present, so the user's
  // `openai.strictJsonSchema` was never in effect and the fallback writes into the key that is read.
  it('resolves an explicit setting through the Azure key precedence (#29628)', async () => {
    const { model, captured } = makeStrictAzureModel('azure.responses');
    await run(model, {
      schema: recordSchema,
      providerOptions: { azure: { parallelToolCalls: false }, openai: { strictJsonSchema: true } },
    });
    expect(captured.options.providerOptions).toEqual({
      azure: { parallelToolCalls: false, strictJsonSchema: false },
      openai: { strictJsonSchema: true },
    });
  });
});

// PF-7309: Anthropic's native output format is strict. It rewrites free-form objects to
// `additionalProperties: false` (so records come back `{}`) and rejects schemas over its
// complexity limits, so those schemas are injected into the prompt instead.
describe('execute Anthropic structured-output fallback (PF-7309)', () => {
  const recordSchema = z.object({ studyId: z.string(), fields: z.record(z.string(), z.string()) });
  async function capture(
    provider: string,
    structuredOutputSchema: any,
    providerOptions?: Record<string, any>,
    { modelId = 'claude-haiku-5-5', jsonPromptInjection }: { modelId?: string; jsonPromptInjection?: 'auto' } = {},
  ) {
    let captured: any;
    const model = new MockLanguageModelV2({
      provider,
      modelId,
      doStream: async (options: any) => {
        captured = options;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: '{}' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });
    await readStream(
      execute({
        runId: 'test-run-id-anthropic',
        model: model as any,
        inputMessages,
        onResult: () => {},
        methodType: 'stream',
        providerOptions,
        structuredOutput: { schema: structuredOutputSchema, jsonPromptInjection },
      }),
    );
    return { options: captured, model };
  }

  function promptText(options: any): string {
    return JSON.stringify(options.prompt);
  }

  // The real-adapter table in agent/__tests__/structured-output-anthropic-fallback.test.ts covers the
  // schema shapes; this covers the model-router provider id and the tool-stripping decision.
  it.each(['anthropic'])(
    'injects a record-bearing schema into the prompt instead of the strict output format (%s)',
    async provider => {
      const { options, model } = await capture(provider, recordSchema);

      expect(options.responseFormat).toBeUndefined();
      expect(promptText(options)).toContain('fields');
      expect(promptText(options)).toContain('additionalProperties');
      expect(sendsNativeResponseFormat({ schema: recordSchema }, model)).toBe(false);
    },
  );

  describe("jsonPromptInjection: 'auto' on an Anthropic model without registered native support", () => {
    const modelId = 'claude-sonnet-4-20250514';
    const unionSchema = z.union([z.record(z.string(), z.string()), z.object({ error: z.boolean() })]);

    it('resolves to prompt injection for this model (precondition)', () => {
      expect(modelSupportsStructuredOutput(`anthropic/${modelId}`)).not.toBe(true);
    });

    it('keeps the native response format when structuredOutputMode is jsonTool', async () => {
      const providerOptions = { anthropic: { structuredOutputMode: 'jsonTool' } };
      const { options, model } = await capture('anthropic.messages', recordSchema, providerOptions, {
        modelId,
        jsonPromptInjection: 'auto',
      });

      expect(options.responseFormat?.type).toBe('json');
      expect(
        sendsNativeResponseFormat({ schema: recordSchema, jsonPromptInjection: 'auto' }, model, providerOptions),
      ).toBe(true);
    });

    it('injects the source schema, with the record branch open', async () => {
      const { options } = await capture('anthropic.messages', unionSchema, undefined, {
        modelId,
        jsonPromptInjection: 'auto',
      });
      const sourceSchema = getSemanticResponseSchema(unionSchema);
      const promptParts = options.prompt.flatMap((message: any) =>
        Array.isArray(message.content) ? message.content.map((part: any) => part.text ?? '') : [message.content],
      );

      expect(options.responseFormat).toBeUndefined();
      expect(sourceSchema?.anyOf?.[0]).toMatchObject({ additionalProperties: { type: 'string' } });
      expect(promptParts.some((part: string) => part.includes(JSON.stringify(sourceSchema)))).toBe(true);
    });
  });

  // A raw JSON Schema object is closed only by an explicit `additionalProperties: false`.
  it('falls back for a raw JSON Schema object that declares properties without additionalProperties', async () => {
    const rawSchema = {
      type: 'object',
      properties: {
        studyId: { type: 'string' },
        fields: { type: 'object', properties: { outcome: { type: 'string' } } },
      },
      required: ['studyId', 'fields'],
    };
    const { options } = await capture('anthropic.messages', rawSchema);

    expect(options.responseFormat).toBeUndefined();
  });

  it('leaves the OpenAI free-form check unchanged for implicitly open objects', () => {
    const schema = { type: 'object', properties: { fields: { type: 'object' } } };
    expect(hasFreeFormObject(schema)).toBe(false);
    expect(anthropicStrictOutputCarries(schema)).toBe(false);
  });

  it('counts optional and union-typed parameters across nested subschemas', () => {
    expect(
      countStructuredOutputParameters({
        type: 'object',
        required: ['a'],
        properties: {
          a: { type: ['string', 'null'] },
          b: { anyOf: [{ type: 'string' }, { type: 'object', properties: { c: { type: 'string' } } }] },
        },
      }),
    ).toEqual({ optional: 2, union: 2 });
  });
});

describe("execute toolChoice 'none' (issue #25908)", () => {
  const tools = {
    lookup: {
      type: 'function',
      description: 'Look something up',
      inputSchema: z.object({ q: z.string() }),
    } as any,
  };

  async function captureCallOptions(structuredOutput?: Parameters<typeof execute>[0]['structuredOutput']) {
    let captured: any;
    const model = new MockLanguageModelV2({
      doStream: async (options: any) => {
        captured = options;
        return {
          stream: convertArrayToReadableStream([
            { type: 'stream-start', warnings: [] },
            { type: 'text-start', id: 'text-1' },
            { type: 'text-delta', id: 'text-1', delta: '{"suggestions":["ship"]}' },
            { type: 'text-end', id: 'text-1' },
            { type: 'finish', finishReason: 'stop', usage: testUsage, providerMetadata: undefined },
          ]),
          request: { body: '' },
          response: { headers: {} },
          warnings: [] as any[],
        };
      },
    });

    await readStream(
      execute({
        runId: 'test-run-id',
        model: model as any,
        inputMessages,
        tools,
        toolChoice: 'none',
        onResult: () => {},
        methodType: 'stream',
        structuredOutput,
      }),
    );
    return captured;
  }

  it('keeps tool definitions so providers retain tool history', async () => {
    const options = await captureCallOptions();

    expect(options.tools?.map((tool: any) => tool.name)).toEqual(['lookup']);
    expect(options.toolChoice).toEqual({ type: 'none' });
  });

  it('strips tools when a structured-output schema is sent with the request (#14459)', async () => {
    const options = await captureCallOptions({ schema });

    expect(options.tools).toBeUndefined();
    expect(options.toolChoice).toEqual({ type: 'none' });
  });

  it('keeps tools when the schema is injected into the prompt instead of sent as a response format', async () => {
    const options = await captureCallOptions({ schema, jsonPromptInjection: true });

    expect(options.responseFormat).toBeUndefined();
    expect(options.tools?.map((tool: any) => tool.name)).toEqual(['lookup']);
    expect(options.toolChoice).toEqual({ type: 'none' });
  });
});
