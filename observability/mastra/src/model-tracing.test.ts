import { ReadableStream } from 'node:stream/web';
import { coreFeatures } from '@mastra/core/features';
import type { ObservabilityExporter, TracingEvent, ExportedSpan, MetricEvent } from '@mastra/core/observability';
import { SpanType, SamplingStrategyType, TracingEventType } from '@mastra/core/observability';
import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest';

import { DefaultObservabilityInstance } from './instances';
import { PricingRegistry } from './metrics/pricing-registry';
import { ModelSpanTracker } from './model-tracing';

/**
 * Simple test exporter for capturing events
 */
class TestExporter implements ObservabilityExporter {
  name = 'test-exporter';
  events: TracingEvent[] = [];
  metricEvents: MetricEvent[] = [];

  async exportTracingEvent(event: TracingEvent): Promise<void> {
    this.events.push(event);
  }

  async onMetricEvent(event: MetricEvent): Promise<void> {
    this.metricEvents.push(event);
  }

  async flush(): Promise<void> {}

  async shutdown(): Promise<void> {
    this.events = [];
    this.metricEvents = [];
  }

  getMetricsByName(name: string) {
    return this.metricEvents.filter(event => event.metric.name === name).map(event => event.metric);
  }

  getSpansByName(name: string) {
    return this.events
      .filter(e => e.type === TracingEventType.SPAN_ENDED && e.exportedSpan.name === name)
      .map(e => e.exportedSpan);
  }

  getSpansByType<T extends SpanType>(type: T): ExportedSpan<T>[] {
    return this.events
      .filter(e => e.type === TracingEventType.SPAN_ENDED && e.exportedSpan.type === type)
      .map(e => e.exportedSpan as ExportedSpan<T>);
  }
}

/**
 * Helper to create a readable stream from an array of chunks
 */
function createMockStream<T>(chunks: T[]): ReadableStream<T> {
  let index = 0;
  return new ReadableStream<T>({
    pull(controller) {
      if (index < chunks.length) {
        controller.enqueue(chunks[index]!);
        index++;
      } else {
        controller.close();
      }
    },
  });
}

/**
 * Helper to consume a stream and return all chunks
 */
async function consumeStream<T>(stream: ReadableStream<T>): Promise<T[]> {
  const chunks: T[] = [];
  const reader = stream.getReader();
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
  }
  return chunks;
}

describe('ModelSpanTracker', () => {
  let testExporter: TestExporter;
  let tracing: DefaultObservabilityInstance;

  beforeEach(() => {
    testExporter = new TestExporter();
    tracing = new DefaultObservabilityInstance({
      serviceName: 'test-tracing',
      name: 'test-instance',
      sampling: { type: SamplingStrategyType.ALWAYS },
      exporters: [testExporter],
    });
  });

  it.each(['total', 'step', 'firstChunk'] as const)('preserves the timeout scope on an open step (%s)', timeoutType => {
    const model = tracing.startSpan({ type: SpanType.MODEL_GENERATION, name: 'generation', outcome: null });
    const tracker = new ModelSpanTracker(model);
    tracker.startStep();
    tracker.startInference();
    tracker.endGeneration({ outcome: 'limit', stopReason: 'timeout', stopReasonContext: { timeoutType } });
    expect(testExporter.getSpansByType(SpanType.MODEL_STEP)).toMatchObject([
      { outcome: timeoutType === 'total' ? 'interrupted' : 'limit', stopReason: 'timeout' },
    ]);
  });

  it('applies a derived generation failure to the generation and its open children', () => {
    const model = tracing.startSpan({ type: SpanType.MODEL_GENERATION, name: 'generation', outcome: null });
    const tracker = new ModelSpanTracker(model);
    tracker.startStep();
    tracker.startInference();
    tracker.recordChunk({
      type: 'text-delta',
      runId: 'run',
      from: 'AGENT',
      payload: { id: 'partial', text: 'partial reply' },
    } as any);
    tracker.reportGenerationError({ error: new Error('provider failed') });
    const [chunk] = testExporter.getSpansByType(SpanType.MODEL_CHUNK);
    const [step] = testExporter.getSpansByType(SpanType.MODEL_STEP);
    expect(chunk?.output).toEqual({ text: 'partial reply' });
    expect(chunk?.endTime!.getTime()).toBeLessThanOrEqual(step!.endTime!.getTime());
    for (const type of [SpanType.MODEL_GENERATION, SpanType.MODEL_STEP, SpanType.MODEL_INFERENCE]) {
      expect(testExporter.getSpansByType(type)).toMatchObject([
        { outcome: 'error', stopReason: 'runtime_error', errorInfo: { message: 'provider failed' } },
      ]);
    }
  });

  it('provider lifecycle chunks leave the logical step to the downstream tracker', async () => {
    const model = tracing.startSpan({ type: SpanType.MODEL_GENERATION, name: 'generation' });
    const tracker = new ModelSpanTracker(model);
    tracker.startStep({ request: {}, messageId: 'owner-message' });
    const chunks = [
      { type: 'step-start', payload: { messageId: 'provider-message' } },
      { type: 'tripwire', payload: { reason: 'Provider extension', processorId: 'provider' } },
    ];
    expect(await consumeStream(tracker.wrapInferenceStream(createMockStream(chunks)))).toEqual(chunks);
    expect(testExporter.getSpansByType(SpanType.MODEL_STEP)).toHaveLength(0);
    expect(tracker.exportCurrentStep()?.attributes).toMatchObject({ messageId: 'owner-message' });
    await consumeStream(tracker.wrapStream(createMockStream(chunks)));
    expect(testExporter.getSpansByType(SpanType.MODEL_STEP)).toHaveLength(1);
  });

  it('keeps the response id when the first provider chunk opens the inference', async () => {
    const model = tracing.startSpan({ type: SpanType.MODEL_GENERATION, name: 'generation' });
    const tracker = new ModelSpanTracker(model);
    tracker.startStep();
    await consumeStream(
      tracker.wrapInferenceStream(createMockStream([{ type: 'response-metadata', payload: { id: 'resp-1' } }])),
    );
    tracker.interruptInference();
    expect(testExporter.getSpansByType(SpanType.MODEL_INFERENCE)[0]?.attributes?.responseId).toBe('resp-1');
  });

  it('forwards every chunk when tracing bookkeeping throws', async () => {
    const model = tracing.startSpan({ type: SpanType.MODEL_GENERATION, name: 'generation' });
    const tracker = new ModelSpanTracker(model);
    tracker.startStep();
    vi.spyOn(tracker, 'updateStep').mockImplementation(() => {
      throw new Error('exporter failed');
    });
    const chunks = [
      { type: 'step-start', payload: { messageId: 'message' } },
      { type: 'text-delta', payload: { id: 'text', text: 'Still delivered' } },
    ];
    expect(await consumeStream(tracker.wrapStream(createMockStream(chunks)))).toEqual(chunks);
  });

  describe('gateway routing', () => {
    it('exports which provider served each step when the model ran through Vercel AI Gateway', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'anthropic/claude-sonnet-5', provider: 'gateway' },
      });
      const tracker = new ModelSpanTracker(modelSpan);
      const routing = { finalProvider: 'anthropic', resolvedProvider: 'bedrock' };

      const chunks = [
        { type: 'step-start', payload: { messageId: 'm1', request: {}, warnings: [] } },
        { type: 'text-delta', payload: { id: 't1', text: 'hi' } },
        {
          type: 'step-finish',
          payload: {
            output: { usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
            stepResult: { reason: 'stop', isContinued: false, warnings: [] },
            metadata: {
              providerMetadata: { gateway: { routing, cost: '0.001' }, anthropic: {} },
              headers: { 'x-vercel-id': 'req_1' },
            },
          },
        },
      ];
      await consumeStream(tracker.wrapStream(createMockStream(chunks)));
      modelSpan.end();

      const [stepSpan] = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpan?.metadata).toEqual({
        headers: { 'x-vercel-id': 'req_1' },
        providerMetadata: { gateway: { routing } },
      });
    });
  });

  describe('provider-reported costs', () => {
    it('sums a BYOK upstream cost across steps, even when the OpenRouter surcharge is zero', () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'openai/gpt-5-nano', provider: 'openrouter' },
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.endGeneration({
        attributes: {},
        stepProviderMetadata: [
          {
            openrouter: {
              usage: { cost: 0, isByok: true, costDetails: { upstreamInferenceCost: 0.00002615 } },
            },
          },
          { openrouter: { usage: { cost: 0.000001, isByok: false } } },
        ],
      });

      const [span] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(span?.attributes?.costContext).toEqual({
        provider: 'openrouter',
        model: 'openai/gpt-5-nano',
        estimatedCost: 0.00002715,
        costUnit: 'USD',
        costMetadata: {
          source: 'provider_reported',
          sdkProvider: 'openrouter',
          sdkCostField: 'openrouter.usage.cost+openrouter.usage.costDetails.upstreamInferenceCost',
          scope: 'query_total',
          reportedStepCount: 2,
        },
      });
    });

    it('uses the exact cost from the shape published provider versions emit, without isByok', () => {
      // Matches the recorded OpenRouter response for a non-BYOK request: cost and
      // upstreamInferenceCost are equal and the provider drops usage.is_byok.
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'openai/gpt-4o-mini', provider: 'openrouter' },
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.endGeneration({
        attributes: {},
        providerMetadata: {
          openrouter: { usage: { cost: 0.0000084, costDetails: { upstreamInferenceCost: 0.0000084 } } },
        },
      });

      const [span] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(span?.attributes?.costContext?.estimatedCost).toBe(0.0000084);
      expect(span?.attributes?.costContext?.costMetadata).toMatchObject({
        source: 'provider_reported',
        sdkCostField: 'openrouter.usage.cost',
      });
    });

    it('does not double-count the non-BYOK upstream cost breakdown', () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'openai/gpt-4o-mini', provider: 'openrouter' },
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.endGeneration({
        attributes: {},
        providerMetadata: {
          openrouter: {
            usage: {
              cost: 0.000003,
              isByok: false,
              costDetails: { upstreamInferenceCost: 0.000003 },
            },
          },
        },
      });

      const [span] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(span?.attributes?.costContext?.estimatedCost).toBe(0.000003);
      expect(span?.attributes?.costContext?.costMetadata).toMatchObject({
        sdkCostField: 'openrouter.usage.cost',
      });
    });
  });

  describe('tool-output pass-through (no spans created)', () => {
    it('should NOT create spans for tool-output chunks (streaming progress)', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      // Simulate streaming chunks from a sub-agent used as a tool
      const toolCallId = 'call_test123';
      const toolName = 'agent-subAgent';
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        // tool-output chunks are streaming progress - no spans created
        {
          type: 'tool-output',
          runId: 'run-1',
          from: 'USER',
          payload: {
            output: { type: 'text-delta', payload: { text: 'Hello ' } },
            toolCallId,
            toolName,
          },
        },
        {
          type: 'tool-output',
          runId: 'run-1',
          from: 'USER',
          payload: {
            output: { type: 'text-delta', payload: { text: 'world!' } },
            toolCallId,
            toolName,
          },
        },
        {
          type: 'tool-output',
          runId: 'run-1',
          from: 'USER',
          payload: {
            output: { type: 'finish', payload: {} },
            toolCallId,
            toolName,
          },
        },
        // tool-result is a point-in-time event with the final result
        {
          type: 'tool-result',
          payload: {
            toolCallId,
            toolName,
            result: { text: 'Hello world!' },
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      // Should have exactly one tool-result span (from the tool-result chunk, not tool-output)
      const toolResultSpans = testExporter.getSpansByName("chunk: 'tool-result'");
      expect(toolResultSpans).toHaveLength(1);

      // Should NOT have any tool-output spans (they are pass-through, no tracing)
      const toolOutputSpans = testExporter.getSpansByName("chunk: 'tool-output'");
      expect(toolOutputSpans).toHaveLength(0);

      // The span should be an event span keyed by metadata only
      const span = toolResultSpans[0]!;
      expect(span.isEvent).toBe(true);
      // toolCallId and toolName are in metadata (tool-result specific fields)
      expect(span.metadata).toMatchObject({ toolCallId, toolName });
      // output is omitted; TOOL_CALL captures the full result payload
      expect(span.output).toBeUndefined();
    });

    it('should pass through tool-output chunks without creating spans', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const toolCallId = 'call_reasoning123';
      const toolName = 'agent-reasoningAgent';
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        // tool-output chunks are pass-through (no spans)
        {
          type: 'tool-output',
          runId: 'run-1',
          from: 'USER',
          payload: {
            output: { type: 'reasoning-delta', payload: { text: 'Let me think...' } },
            toolCallId,
            toolName,
          },
        },
        {
          type: 'tool-output',
          runId: 'run-1',
          from: 'USER',
          payload: {
            output: { type: 'text-delta', payload: { text: 'The answer is 42' } },
            toolCallId,
            toolName,
          },
        },
        {
          type: 'tool-output',
          runId: 'run-1',
          from: 'USER',
          payload: {
            output: { type: 'finish', payload: {} },
            toolCallId,
            toolName,
          },
        },
        // tool-result creates the event span
        {
          type: 'tool-result',
          payload: {
            toolCallId,
            toolName,
            result: { text: 'The answer is 42', reasoning: 'Let me think...' },
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      // No tool-output spans created
      const toolOutputSpans = testExporter.getSpansByName("chunk: 'tool-output'");
      expect(toolOutputSpans).toHaveLength(0);

      // Only tool-result event span
      const toolResultSpans = testExporter.getSpansByName("chunk: 'tool-result'");
      expect(toolResultSpans).toHaveLength(1);
      expect(toolResultSpans[0]!.isEvent).toBe(true);
    });

    it('should create event span for tool-result from workflow tools', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const toolCallId = 'call_workflow123';
      const toolName = 'workflow-myWorkflow';
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        // Workflow streaming output (no spans created)
        {
          type: 'tool-output',
          runId: 'run-1',
          from: 'USER',
          payload: {
            output: { type: 'text-delta', payload: { text: 'Workflow result' } },
            toolCallId,
            toolName,
          },
        },
        {
          type: 'tool-output',
          runId: 'run-1',
          from: 'USER',
          payload: {
            output: { type: 'workflow-finish', payload: { workflowStatus: 'success' } },
            toolCallId,
            toolName,
          },
        },
        // tool-result event span with the final result
        {
          type: 'tool-result',
          payload: {
            toolCallId,
            toolName,
            result: { output: 'Workflow result', status: 'success' },
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      const toolResultSpans = testExporter.getSpansByName("chunk: 'tool-result'");
      expect(toolResultSpans).toHaveLength(1);

      const span = toolResultSpans[0]!;
      expect(span.isEvent).toBe(true);
      // toolCallId and toolName are in metadata
      expect(span.metadata).toMatchObject({ toolCallId, toolName });
      // output is omitted; TOOL_CALL captures the full result payload
      expect(span.output).toBeUndefined();
    });
  });

  describe('tool-result always creates event span', () => {
    it('should always create tool-result event span regardless of prior tool-output chunks', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const toolCallId = 'call_dedupe123';
      const toolName = 'agent-subAgent';
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        // Streaming tool-output chunks (no spans created)
        {
          type: 'tool-output',
          runId: 'run-1',
          from: 'USER',
          payload: {
            output: { type: 'text-delta', payload: { text: 'Streamed content' } },
            toolCallId,
            toolName,
          },
        },
        {
          type: 'tool-output',
          runId: 'run-1',
          from: 'USER',
          payload: {
            output: { type: 'finish', payload: {} },
            toolCallId,
            toolName,
          },
        },
        // tool-result always creates an event span (point-in-time)
        {
          type: 'tool-result',
          payload: {
            args: { prompt: 'test' },
            toolCallId,
            toolName,
            result: { text: 'Streamed content' },
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      // Should have exactly ONE tool-result event span
      const toolResultSpans = testExporter.getSpansByName("chunk: 'tool-result'");
      expect(toolResultSpans).toHaveLength(1);

      // The span should be an event span keyed by metadata only
      const span = toolResultSpans[0]!;
      expect(span.isEvent).toBe(true);
      // toolCallId and toolName are in metadata
      expect(span.metadata).toMatchObject({ toolCallId, toolName });
      // output is omitted; TOOL_CALL captures the full result payload
      expect(span.output).toBeUndefined();
    });
  });

  describe('tool-result payload policy', () => {
    it('should omit tool-result output for locally executed tools', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const toolCallId = 'call_regular123';
      const toolName = 'regularTool';
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        // Non-streaming tool: just a tool-result chunk (no prior tool-output)
        {
          type: 'tool-result',
          payload: {
            args: { input: 'test input', option: true }, // args should be stripped
            toolCallId,
            toolName,
            result: { output: 'tool result' },
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      const toolResultSpans = testExporter.getSpansByName("chunk: 'tool-result'");
      expect(toolResultSpans).toHaveLength(1);

      const span = toolResultSpans[0]!;
      // args should not be in metadata and output is omitted entirely
      expect(span.metadata).not.toHaveProperty('args');
      // toolCallId and toolName should be in metadata
      expect(span.metadata).toMatchObject({ toolCallId, toolName });
      // output is omitted; TOOL_CALL captures the full result payload
      expect(span.output).toBeUndefined();
    });

    it('should keep tool-result output for provider-executed tools', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const toolCallId = 'call_provider123';
      const toolName = 'web_search';
      const result = { output: 'provider result' };
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        {
          type: 'tool-result',
          payload: {
            args: { query: 'mastra' },
            toolCallId,
            toolName,
            providerExecuted: true,
            result,
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      const toolResultSpans = testExporter.getSpansByName("chunk: 'tool-result'");
      expect(toolResultSpans).toHaveLength(1);

      const span = toolResultSpans[0]!;
      expect(span.metadata).not.toHaveProperty('args');
      expect(span.metadata).toMatchObject({ toolCallId, toolName, providerExecuted: true });
      expect(span.output).toEqual(result);
    });

    it('should use toModelOutput value for locally executed tools when available', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const toolCallId = 'call_model_output123';
      const toolName = 'fileTool';
      const modelOutput = 'Summarized file content (base64 stripped)';
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        {
          type: 'tool-result',
          payload: {
            toolCallId,
            toolName,
            result: { rawBase64: 'very-large-base64-string...' },
            providerMetadata: {
              mastra: { modelOutput },
            },
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      const toolResultSpans = testExporter.getSpansByName("chunk: 'tool-result'");
      expect(toolResultSpans).toHaveLength(1);

      const span = toolResultSpans[0]!;
      expect(span.metadata).toMatchObject({ toolCallId, toolName });
      expect(span.output).toBe(modelOutput);
    });
  });

  describe('multiple concurrent tool calls', () => {
    it('should create separate event spans for multiple tool-result chunks', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      // Simulate interleaved streaming from two sub-agents (no spans for tool-output)
      // followed by their tool-result chunks (event spans created)
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        // Interleaved tool-output chunks (pass-through, no spans)
        {
          type: 'tool-output',
          runId: 'run-1',
          from: 'USER',
          payload: {
            output: { type: 'text-delta', payload: { text: 'Agent1: Hello' } },
            toolCallId: 'call_agent1',
            toolName: 'agent-first',
          },
        },
        {
          type: 'tool-output',
          runId: 'run-2',
          from: 'USER',
          payload: {
            output: { type: 'text-delta', payload: { text: 'Agent2: World' } },
            toolCallId: 'call_agent2',
            toolName: 'agent-second',
          },
        },
        // tool-result chunks create event spans
        {
          type: 'tool-result',
          payload: {
            toolCallId: 'call_agent1',
            toolName: 'agent-first',
            result: { text: 'Agent1: Hello' },
          },
        },
        {
          type: 'tool-result',
          payload: {
            toolCallId: 'call_agent2',
            toolName: 'agent-second',
            result: { text: 'Agent2: World' },
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      // Should have two tool-result event spans
      const toolResultSpans = testExporter.getSpansByName("chunk: 'tool-result'");
      expect(toolResultSpans).toHaveLength(2);

      // Should NOT have any tool-output spans (they are pass-through)
      const toolOutputSpans = testExporter.getSpansByName("chunk: 'tool-output'");
      expect(toolOutputSpans).toHaveLength(0);

      // Both should be event spans
      expect(toolResultSpans[0]!.isEvent).toBe(true);
      expect(toolResultSpans[1]!.isEvent).toBe(true);

      // Find spans by toolCallId (now in metadata)
      const agent1Span = toolResultSpans.find(s => (s.metadata as any)?.toolCallId === 'call_agent1');
      const agent2Span = toolResultSpans.find(s => (s.metadata as any)?.toolCallId === 'call_agent2');

      expect(agent1Span).toBeDefined();
      // toolCallId and toolName are in metadata
      expect(agent1Span!.metadata).toMatchObject({
        toolCallId: 'call_agent1',
        toolName: 'agent-first',
      });
      // output is omitted; TOOL_CALL captures the full result payload
      expect(agent1Span!.output).toBeUndefined();

      expect(agent2Span).toBeDefined();
      expect(agent2Span!.metadata).toMatchObject({
        toolCallId: 'call_agent2',
        toolName: 'agent-second',
      });
      expect(agent2Span!.output).toBeUndefined();
    });
  });

  describe('infrastructure chunk filtering', () => {
    it('should NOT create spans for infrastructure chunks (response-metadata, error, abort, etc.)', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      // All these infrastructure chunks should NOT create spans
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        { type: 'response-metadata', payload: { signature: 'test-sig' } },
        { type: 'source', payload: { id: 'src-1', sourceType: 'url', title: 'Test Source' } },
        { type: 'file', payload: { data: 'base64data', mimeType: 'image/png' } },
        { type: 'error', payload: { error: new Error('test error') } },
        { type: 'abort', payload: {} },
        { type: 'tripwire', payload: { reason: 'blocked' } },
        { type: 'watch', payload: {} },
        { type: 'tool-error', payload: { toolCallId: 'tc-1', toolName: 'test', error: 'failed' } },
        { type: 'tool-call-suspended', payload: { toolCallId: 'tc-3', toolName: 'test', args: {} } },
        { type: 'reasoning-signature', payload: { id: 'r-1', signature: 'sig' } },
        { type: 'redacted-reasoning', payload: { id: 'r-2', data: {} } },
        { type: 'step-output', payload: { output: {} } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      // Get all MODEL_CHUNK spans
      const chunkSpans = testExporter.getSpansByType(SpanType.MODEL_CHUNK);

      // Should have NO chunk spans - all infrastructure chunks should be skipped
      expect(chunkSpans).toHaveLength(0);
    });

    it('should NOT create spans for unknown/unrecognized chunk types', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      // Unknown chunk types that might be custom or future additions
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        { type: 'custom-chunk', payload: { data: 'custom data' } },
        { type: 'future-feature', payload: { info: 'new feature' } },
        { type: 'experimental-xyz', payload: {} },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      // Get all MODEL_CHUNK spans
      const chunkSpans = testExporter.getSpansByType(SpanType.MODEL_CHUNK);

      // Should have NO chunk spans - unknown types should be skipped by default
      expect(chunkSpans).toHaveLength(0);
    });

    it('should still create spans for semantic content chunks (text, reasoning, tool-call)', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      // Semantic content chunks that SHOULD create spans
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        // Text content
        { type: 'text-start', payload: { id: 't-1' } },
        { type: 'text-delta', payload: { id: 't-1', text: 'Hello world' } },
        { type: 'text-end', payload: { id: 't-1' } },
        // Reasoning content
        { type: 'reasoning-start', payload: { id: 'r-1' } },
        { type: 'reasoning-delta', payload: { id: 'r-1', text: 'Thinking...' } },
        { type: 'reasoning-end', payload: { id: 'r-1' } },
        // Tool call
        { type: 'tool-call-input-streaming-start', payload: { toolCallId: 'tc-1', toolName: 'myTool' } },
        { type: 'tool-call-delta', payload: { toolCallId: 'tc-1', argsTextDelta: '{"arg": "value"}' } },
        { type: 'tool-call-input-streaming-end', payload: { toolCallId: 'tc-1' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      // Get all MODEL_CHUNK spans
      const chunkSpans = testExporter.getSpansByType(SpanType.MODEL_CHUNK);

      // Should have 3 chunk spans: text, reasoning, tool-call
      expect(chunkSpans).toHaveLength(3);

      const textSpan = chunkSpans.find(s => s.name === "chunk: 'text'");
      const reasoningSpan = chunkSpans.find(s => s.name === "chunk: 'reasoning'");
      const toolCallSpan = chunkSpans.find(s => s.name === "chunk: 'tool-call'");

      expect(textSpan).toBeDefined();
      expect(textSpan!.output).toEqual({ text: 'Hello world' });

      expect(reasoningSpan).toBeDefined();
      expect(reasoningSpan!.output).toEqual({ text: 'Thinking...' });

      expect(toolCallSpan).toBeDefined();
      expect(toolCallSpan!.output).toHaveProperty('toolName', 'myTool');
    });
  });

  describe('tool-call-approval tracing', () => {
    it('should create a span for tool-call-approval chunks', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const toolCallId = 'tc-approval-123';
      const toolName = 'criticalAction';
      const args = { param1: 'value1', param2: 42 };
      const resumeSchema = '{"type":"object","properties":{"approved":{"type":"boolean"}}}';

      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        {
          type: 'tool-call-approval',
          runId: 'run-1',
          from: 'AGENT',
          payload: {
            toolCallId,
            toolName,
            args,
            resumeSchema,
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      // Should have exactly one tool-call-approval chunk span
      const approvalSpans = testExporter.getSpansByName("chunk: 'tool-call-approval'");
      expect(approvalSpans).toHaveLength(1);

      // Verify span attributes
      const span = approvalSpans[0]!;
      expect(span.type).toBe(SpanType.MODEL_CHUNK);
      // MODEL_CHUNK attributes should only contain chunkType and sequenceNumber
      expect(span.attributes).toMatchObject({
        chunkType: 'tool-call-approval',
      });

      // Verify span output contains the full approval payload
      expect(span.output).toEqual({
        toolCallId,
        toolName,
        args,
        resumeSchema,
      });
    });

    it('should handle tool-call-approval without prior step-start', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        // tool-call-approval before step-start - should auto-create step
        {
          type: 'tool-call-approval',
          runId: 'run-1',
          from: 'AGENT',
          payload: {
            toolCallId: 'tc-auto-step',
            toolName: 'autoApprove',
            args: {},
            resumeSchema: '{}',
          },
        },
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);

      modelSpan.end();

      // Should have the approval span and step span
      const approvalSpans = testExporter.getSpansByName("chunk: 'tool-call-approval'");
      expect(approvalSpans).toHaveLength(1);

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
    });
  });

  describe('MODEL_STEP span input extraction', () => {
    it('should extract a shallow message preview from OpenAI-format request body', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const messages = [
        { role: 'system', content: 'You are a helpful assistant.' },
        { role: 'user', content: 'Hello' },
      ];

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: JSON.stringify({
                model: 'gpt-4o',
                messages,
                temperature: 0.7,
                tools: [{ type: 'function', function: { name: 'search' } }],
              }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual(messages);
    });

    it('should prefer final Mastra input messages over provider request body', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const inputMessages = [
        {
          role: 'system',
          content: 'WORKING_MEMORY_SYSTEM_INSTRUCTION:\n<working_memory_data>saved</working_memory_data>',
        },
        { role: 'user', content: [{ type: 'text', text: 'Hello' }] },
      ];

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            inputMessages,
            request: {
              body: JSON.stringify({
                model: 'gpt-4o',
                messages: [{ role: 'user', content: 'Hello' }],
              }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([
        {
          role: 'system',
          content: 'WORKING_MEMORY_SYSTEM_INSTRUCTION:\n<working_memory_data>saved</working_memory_data>',
        },
        { role: 'user', content: 'Hello' },
      ]);
    });

    it('should preserve final Mastra input when a later step-start chunk has only request metadata', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);
      const inputMessages = [
        {
          role: 'system',
          content: 'WORKING_MEMORY_SYSTEM_INSTRUCTION:\n<working_memory_data>saved</working_memory_data>',
        },
        { role: 'user', content: [{ type: 'text', text: 'Hello' }] },
      ];

      tracker.startStep();
      tracker.updateStep({
        messageId: 'msg-1',
        inputMessages,
        request: {
          body: JSON.stringify({
            model: 'gpt-4o',
            messages: [{ role: 'user', content: 'Hello' }],
          }),
        },
      });

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: JSON.stringify({
                model: 'gpt-4o',
                messages: [{ role: 'user', content: 'Hello' }],
              }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([
        {
          role: 'system',
          content: 'WORKING_MEMORY_SYSTEM_INSTRUCTION:\n<working_memory_data>saved</working_memory_data>',
        },
        { role: 'user', content: 'Hello' },
      ]);
    });

    it('should extract a shallow message preview from Google/Gemini-format request body', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const contents = [{ role: 'user', parts: [{ text: 'Hello' }] }];

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: JSON.stringify({
                model: 'gemini-2.0-flash',
                contents,
                generationConfig: { temperature: 0.7 },
              }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([{ role: 'user', content: 'Hello' }]);
    });

    it('should handle undefined request body gracefully', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {},
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      // No body — falls back to the original request object
      expect(stepSpans[0]!.input).toEqual({});
    });

    it('should fall back to original request when body is malformed JSON', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const malformedRequest = { body: '{"incomplete":' };

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: malformedRequest,
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual(malformedRequest);
    });

    it('should handle already-parsed body object', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const messages = [{ role: 'user', content: 'Hello' }];

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: {
                model: 'gpt-4o',
                messages,
              },
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual(messages);
    });

    it('should collapse nested structured message content to a shallow preview', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: JSON.stringify({
                model: 'gpt-4o',
                messages: [
                  {
                    role: 'user',
                    content: [
                      { type: 'text', text: 'Describe this image. ' },
                      { type: 'image', image: 'base64-image' },
                    ],
                  },
                  {
                    role: 'assistant',
                    content: [
                      {
                        type: 'tool-call',
                        toolName: 'analyze_image',
                        args: {
                          nested: {
                            deeper: {
                              value: 'png',
                            },
                          },
                        },
                      },
                    ],
                  },
                ],
              }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([
        { role: 'user', content: 'Describe this image. [image]' },
        { role: 'assistant', content: '[tool: analyze_image]' },
      ]);
    });

    it('should preserve OpenAI tool call names in shallow previews', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: JSON.stringify({
                model: 'gpt-4o',
                messages: [
                  {
                    role: 'assistant',
                    content: null,
                    tool_calls: [
                      {
                        id: 'call_123',
                        type: 'function',
                        function: {
                          name: 'get_weather',
                          arguments: '{"city":"Austin"}',
                        },
                      },
                    ],
                  },
                ],
              }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([{ role: 'assistant', content: '[tool: get_weather]' }]);
    });

    it('should not append object placeholders when optional function call fields are absent', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: JSON.stringify({
                model: 'gpt-4o',
                messages: [
                  {
                    role: 'assistant',
                    content: null,
                    tool_calls: [
                      {
                        id: 'call_123',
                        type: 'function',
                        function: {
                          name: 'get_weather',
                          arguments: '{"city":"Austin"}',
                        },
                      },
                    ],
                  },
                  {
                    role: 'assistant',
                    content: 'Plain response',
                  },
                ],
              }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([
        { role: 'assistant', content: '[tool: get_weather]' },
        { role: 'assistant', content: 'Plain response' },
      ]);
    });

    it('should summarize unrecognized request bodies instead of storing the full parsed object', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: JSON.stringify({
                model: 'gpt-4o',
                prompt: {
                  nested: {
                    data: {
                      value: 'hello',
                    },
                  },
                },
                temperature: 0.7,
              }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual({
        model: 'gpt-4o',
        keys: ['model', 'prompt', 'temperature'],
      });
    });

    it('should update step input when step-start arrives after startStep()', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const messages = [{ role: 'user', content: 'Hello' }];

      // Start step early (no payload), then step-start chunk arrives with request data
      tracker.startStep();

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: JSON.stringify({ model: 'gpt-4o', messages }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Hi!' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual(messages);
    });

    it('should extract messages from AI SDK v5 body.input instead of body.messages', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      // AI SDK v5 uses body.input with {type, text} content parts
      const input = [
        { role: 'system', content: 'You are helpful.' },
        { role: 'user', content: [{ type: 'input_text', text: 'What is the weather?' }] },
      ];

      tracker.startStep();

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: {
                model: 'gpt-4o-mini',
                input,
                tools: [
                  {
                    type: 'function',
                    name: 'weatherTool',
                    parameters: { type: 'object', properties: { location: { type: 'string' } } },
                  },
                ],
                tool_choice: 'auto',
              },
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Let me check.' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      // Should extract messages from body.input, not show keys summary
      expect(stepSpans[0]!.input).toEqual([
        { role: 'system', content: 'You are helpful.' },
        { role: 'user', content: 'What is the weather?' },
      ]);
      // Should NOT contain tool definitions or fallback keys summary
      expect(stepSpans[0]!.input).not.toHaveProperty('tools');
      expect(Array.isArray(stepSpans[0]!.input)).toBe(true);
    });
  });

  describe('step metadata cleanup', () => {
    it('should strip the raw provider response body but keep response headers', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const headers = { 'x-request-id': 'req_1', 'x-ratelimit-remaining-tokens': '1000' };
      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1', request: {} } },
        {
          type: 'step-finish',
          payload: {
            output: {},
            stepResult: { reason: 'stop' },
            metadata: {
              modelMetadata: { modelId: 'gpt-4o-mini', modelProvider: 'openai' },
              request: { body: '{}' },
              body: { id: 'resp_1', output: [{ type: 'message', content: 'x'.repeat(1000) }] },
              headers,
            },
          },
        },
      ];

      await consumeStream(tracker.wrapStream(createMockStream(chunks)));
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      const metadata = stepSpans[0]!.metadata as Record<string, unknown>;
      expect(metadata).not.toHaveProperty('body');
      expect(metadata).not.toHaveProperty('request');
      expect(metadata.headers).toEqual(headers);
      expect(metadata.modelMetadata).toEqual({ modelId: 'gpt-4o-mini', modelProvider: 'openai' });
    });
  });

  describe('tool-result preview in step input', () => {
    it('should show transformed tool-result providerOptions from final inputMessages', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1', request: {} } },
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {},
            inputMessages: [
              {
                role: 'tool',
                content: [
                  {
                    type: 'tool-result',
                    toolCallId: 'call_123',
                    toolName: 'readFile',
                    output: { type: 'text', value: 'Summarized file content' },
                    providerOptions: {
                      mastra: { modelOutput: { type: 'text', value: 'Summarized file content' } },
                    },
                  },
                ],
              },
            ],
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([{ role: 'tool', content: 'Summarized file content' }]);
    });

    it('should show modelOutput content when available', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: JSON.stringify({
                messages: [
                  {
                    role: 'tool',
                    content: [
                      {
                        type: 'tool-result',
                        toolCallId: 'call_123',
                        toolName: 'readFile',
                        result: { rawBase64: 'very-large-base64-string...' },
                        providerMetadata: {
                          mastra: { modelOutput: 'Summarized file content' },
                        },
                      },
                    ],
                  },
                ],
              }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Got it.' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([{ role: 'tool', content: 'Summarized file content' }]);
    });

    it('should not expose raw result when modelOutput is absent', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: JSON.stringify({
                messages: [
                  {
                    role: 'tool',
                    content: [
                      {
                        type: 'tool-result',
                        toolCallId: 'call_789',
                        toolName: 'readFile',
                        result: { rawBase64: 'sensitive-data-here' },
                      },
                    ],
                  },
                ],
              }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Done.' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([{ role: 'tool', content: '[tool-result: readFile]' }]);
    });

    it('should not expose raw result from final inputMessages when transformed output is absent', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1', request: {} } },
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {},
            inputMessages: [
              {
                role: 'tool',
                content: [
                  {
                    type: 'tool-result',
                    toolCallId: 'call_789',
                    toolName: 'readFile',
                    result: { rawBase64: 'sensitive-data-here' },
                  },
                ],
              },
            ],
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([{ role: 'tool', content: '[tool-result: readFile]' }]);
    });

    it('should not expose unmarked output from final inputMessages', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1', request: {} } },
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {},
            inputMessages: [
              {
                role: 'tool',
                content: [
                  {
                    type: 'tool-result',
                    toolCallId: 'call_789',
                    toolName: 'readFile',
                    output: { type: 'json', value: { rawBase64: 'sensitive-data-here' } },
                  },
                ],
              },
            ],
          },
        },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([{ role: 'tool', content: '[tool-result: readFile]' }]);
    });

    it('should fall back to [tool-result: toolName] when result is absent', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        {
          type: 'step-start',
          payload: {
            messageId: 'msg-1',
            request: {
              body: JSON.stringify({
                messages: [
                  {
                    role: 'tool',
                    content: [
                      {
                        type: 'tool-result',
                        toolCallId: 'call_456',
                        toolName: 'someTool',
                      },
                    ],
                  },
                ],
              }),
            },
          },
        },
        { type: 'text-delta', payload: { text: 'Ok.' } },
        { type: 'step-finish', payload: { output: {}, stepResult: { reason: 'stop' }, metadata: {} } },
      ];

      const stream = createMockStream(chunks);
      const wrappedStream = tracker.wrapStream(stream);
      await consumeStream(wrappedStream);
      modelSpan.end();

      const stepSpans = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpans).toHaveLength(1);
      expect(stepSpans[0]!.input).toEqual([{ role: 'tool', content: '[tool-result: someTool]' }]);
    });
  });

  describe('MODEL_INFERENCE span', () => {
    beforeEach(() => {
      // Guarantee the feature is enabled regardless of nested-describe ordering
      coreFeatures.add('model-inference-span');
    });

    it('creates a MODEL_INFERENCE span as a child of MODEL_STEP, with processed chunks parented under the step', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'gpt-test', provider: 'test', streaming: true },
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        { type: 'text-delta', payload: { text: 'hello' } },
        {
          type: 'step-finish',
          payload: {
            output: { usage: { totalTokens: 10 } },
            stepResult: { reason: 'stop', warnings: [] },
            metadata: {},
          },
        },
      ];

      const stream = createMockStream(chunks);
      await consumeStream(tracker.wrapStream(stream));
      modelSpan.end();

      const [stepSpan] = testExporter.getSpansByType(SpanType.MODEL_STEP);
      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      const chunkSpans = testExporter.getSpansByType(SpanType.MODEL_CHUNK);

      expect(stepSpan).toBeDefined();
      expect(inferenceSpan).toBeDefined();
      expect(inferenceSpan!.parentSpanId).toBe(stepSpan!.id);
      expect(inferenceSpan!.attributes).toMatchObject({
        stepIndex: 0,
        model: 'gpt-test',
        provider: 'test',
        streaming: true,
        finishReason: 'stop',
      });

      expect(chunkSpans.length).toBeGreaterThan(0);
      for (const chunk of chunkSpans) {
        expect(chunk.parentSpanId).toBe(testExporter.getSpansByType(SpanType.MODEL_STEP)[0]!.id);
      }
    });

    it('duplicates usage and finishReason onto MODEL_INFERENCE and MODEL_STEP', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'gpt-test', provider: 'test', streaming: true },
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        { type: 'text-delta', payload: { text: 'hi' } },
        {
          type: 'step-finish',
          payload: {
            output: { usage: { promptTokens: 4, completionTokens: 6, totalTokens: 10 } },
            stepResult: { reason: 'stop', warnings: [], isContinued: false },
            metadata: {},
          },
        },
      ];

      await consumeStream(tracker.wrapStream(createMockStream(chunks)));
      modelSpan.end();

      const [stepSpan] = testExporter.getSpansByType(SpanType.MODEL_STEP);
      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);

      expect(stepSpan!.attributes).toMatchObject({ finishReason: 'stop' });
      expect(stepSpan!.attributes!.usage).toBeDefined();
      expect(inferenceSpan!.attributes).toMatchObject({ finishReason: 'stop' });
      expect(inferenceSpan!.attributes!.usage).toBeDefined();
    });

    it('strips step-finish step history from MODEL_STEP and MODEL_INFERENCE outputs', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'gpt-test', provider: 'test', streaming: true },
      });

      const tracker = new ModelSpanTracker(modelSpan);

      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        { type: 'text-delta', payload: { text: 'hi' } },
        {
          type: 'step-finish',
          payload: {
            output: {
              text: 'hi',
              usage: { promptTokens: 4, completionTokens: 6, totalTokens: 10 },
              steps: [{ request: { body: 'large request' } }],
              object: { steps: ['domain step'] },
            },
            stepResult: { reason: 'stop', warnings: [], isContinued: false },
            metadata: {
              providerMetadata: { provider: { noisy: true } },
              experimental_providerMetadata: { provider: { legacy: true } },
              keep: 'metadata',
            },
          },
        },
      ];

      await consumeStream(tracker.wrapStream(createMockStream(chunks)));
      modelSpan.end();

      const [stepSpan] = testExporter.getSpansByType(SpanType.MODEL_STEP);
      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);

      expect(stepSpan!.output).toEqual({ text: 'hi', object: { steps: ['domain step'] } });
      expect(inferenceSpan!.output).toEqual({ text: 'hi', object: { steps: ['domain step'] } });
      expect(stepSpan!.metadata).toEqual({ keep: 'metadata' });
    });

    it('preserves the provider response model on MODEL_INFERENCE', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'requested-model', provider: 'test', streaming: true },
      });

      const tracker = new ModelSpanTracker(modelSpan);
      tracker.setDeferStepClose(true);

      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        { type: 'text-delta', payload: { text: 'hi' } },
        {
          type: 'step-finish',
          payload: {
            output: { usage: { totalTokens: 5 } },
            stepResult: { reason: 'tool-calls', warnings: [], isContinued: true },
            metadata: { modelId: 'provider/selected-model' },
          },
        },
      ];

      await consumeStream(tracker.wrapStream(createMockStream(chunks)));

      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      expect(inferenceSpan).toBeDefined();
      expect(inferenceSpan!.attributes!.model).toBe('requested-model');
      expect(inferenceSpan!.attributes!.responseModel).toBe('provider/selected-model');

      modelSpan.end();
    });

    it.each([
      { reason: 'error' as const, outcome: 'error', errorName: 'ProviderInferenceError' },
      { reason: 'abort' as const, outcome: 'abort', errorName: 'AbortError' },
    ])(
      'exports terminal provider $reason finishes as errored inference spans',
      async ({ reason, outcome, errorName }) => {
        vi.useFakeTimers();
        try {
          const providerFinishedAt = new Date('2026-08-21T10:00:00.000Z');
          vi.setSystemTime(providerFinishedAt);
          const modelSpan = tracing.startSpan({
            type: SpanType.MODEL_GENERATION,
            name: 'test-generation',
          });
          const tracker = new ModelSpanTracker(modelSpan);
          tracker.startStep();
          tracker.startInference();

          await consumeStream(
            tracker.wrapStream(
              createMockStream([
                {
                  type: 'finish',
                  payload: {
                    output: {
                      usage: { inputTokens: 2, outputTokens: 1, totalTokens: 3 },
                      rawError: 'SENSITIVE_PROVIDER_ERROR',
                    },
                    stepResult: { reason, warnings: [], isContinued: false },
                    metadata: {},
                  },
                },
              ]),
            ),
          );
          vi.setSystemTime(new Date(providerFinishedAt.getTime() + 5_000));
          tracker.endInference();
          modelSpan.end();

          const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
          expect(inferenceSpan?.attributes).toMatchObject({
            finishReason: reason,
            providerOutcome: outcome,
            usage: { inputTokens: 2, outputTokens: 1 },
          });
          expect(inferenceSpan?.errorInfo).toMatchObject({
            name: errorName,
            message: reason === 'abort' ? 'Provider inference aborted' : 'Provider inference failed',
          });
          expect(inferenceSpan?.endTime).toEqual(providerFinishedAt);
          expect(inferenceSpan?.output).toBeUndefined();
          expect(JSON.stringify(inferenceSpan)).not.toContain('SENSITIVE_PROVIDER_ERROR');
        } finally {
          vi.useRealTimers();
        }
      },
    );

    it('exports a direct abort without provider finish as an errored inference', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'direct-abort-generation',
      });
      const tracker = new ModelSpanTracker(modelSpan);
      tracker.startStep();
      tracker.startInference();

      await consumeStream(
        tracker.wrapStream(
          createMockStream([
            { type: 'text-delta', payload: { text: 'partial' } },
            { type: 'abort', payload: { reason: 'cancelled' } },
          ]),
        ),
      );
      tracker.endGeneration();

      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      expect(inferenceSpan?.attributes).toMatchObject({
        finishReason: 'abort',
        providerOutcome: 'abort',
        providerUsageState: 'provider_not_reported',
      });
      expect(inferenceSpan?.errorInfo).toMatchObject({
        name: 'AbortError',
        message: 'Provider inference aborted',
      });
    });

    it('preserves a completed provider inference when a downstream tripwire closes the step', async () => {
      vi.useFakeTimers();
      try {
        const providerFinishedAt = new Date('2026-08-21T11:00:00.000Z');
        vi.setSystemTime(providerFinishedAt);
        const modelSpan = tracing.startSpan({
          type: SpanType.MODEL_GENERATION,
          name: 'downstream-tripwire-generation',
        });
        const tracker = new ModelSpanTracker(modelSpan);
        tracker.startStep();
        tracker.startInference();

        await consumeStream(
          tracker.wrapStream(
            createMockStream([
              {
                type: 'finish',
                payload: {
                  output: { usage: { inputTokens: 2, outputTokens: 1, totalTokens: 3 } },
                  stepResult: { reason: 'stop', warnings: [], isContinued: false },
                  metadata: {},
                },
              },
            ]),
          ),
        );
        vi.setSystemTime(new Date(providerFinishedAt.getTime() + 5_000));
        tracker.endStep({ attributes: { finishReason: 'tripwire', isContinued: false } });
        tracker.endGeneration({ attributes: { finishReason: 'tripwire' } });

        const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
        expect(inferenceSpan?.attributes).toMatchObject({
          finishReason: 'stop',
          providerOutcome: 'success',
          providerUsageState: 'reported',
        });
        expect(inferenceSpan?.errorInfo).toBeUndefined();
        expect(inferenceSpan?.endTime).toEqual(providerFinishedAt);

        const [stepSpan] = testExporter.getSpansByType(SpanType.MODEL_STEP);
        expect(inferenceSpan?.outcome).toBe('success');
        expect(stepSpan).toMatchObject({
          outcome: 'blocked',
          stopReason: 'guardrail',
          attributes: { finishReason: 'tripwire' },
        });
        const [generationSpan] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
        expect(generationSpan?.attributes).toMatchObject({
          finishReason: 'tripwire',
          providerSucceededInferenceCount: 1,
          providerErrorInferenceCount: 0,
          providerAbortedInferenceCount: 0,
        });
      } finally {
        vi.useRealTimers();
      }
    });

    it.each(['step', 'generation'] as const)(
      'preserves a pending successful inference when reporting a downstream %s error',
      async failureScope => {
        const modelSpan = tracing.startSpan({
          type: SpanType.MODEL_GENERATION,
          name: `downstream-${failureScope}-error-generation`,
        });
        const tracker = new ModelSpanTracker(modelSpan);
        tracker.startStep();
        tracker.startInference();

        await consumeStream(
          tracker.wrapStream(
            createMockStream([
              {
                type: 'finish',
                payload: {
                  output: { usage: { inputTokens: 2, outputTokens: 1, totalTokens: 3 } },
                  stepResult: { reason: 'stop', warnings: [], isContinued: false },
                  metadata: {},
                },
              },
            ]),
          ),
        );

        const downstreamError = new Error(`downstream ${failureScope} failed`);
        if (failureScope === 'step') {
          tracker.reportStepError({ error: downstreamError });
          tracker.endGeneration({ attributes: { finishReason: 'error' } });
        } else {
          tracker.reportGenerationError({ error: downstreamError });
        }

        const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
        expect(inferenceSpan?.attributes).toMatchObject({
          finishReason: 'stop',
          providerOutcome: 'success',
          providerUsageState: 'reported',
        });
        expect(inferenceSpan?.errorInfo).toBeUndefined();

        const [generationSpan] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
        expect(generationSpan?.attributes).toMatchObject({
          providerSucceededInferenceCount: 1,
          providerErrorInferenceCount: 0,
          providerAbortedInferenceCount: 0,
        });
        const [stepSpan] = testExporter.getSpansByType(SpanType.MODEL_STEP);
        expect(stepSpan?.errorInfo).toMatchObject({ message: downstreamError.message });
        if (failureScope === 'generation') {
          expect(generationSpan?.errorInfo).toMatchObject({ message: downstreamError.message });
        }
      },
    );

    it('passes through accessor and proxy response metadata without invoking hooks or attributing it', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });
      const tracker = new ModelSpanTracker(modelSpan);
      const metadataHookCalls: string[] = [];
      const accessorMetadata = Object.defineProperties(
        {},
        {
          id: {
            enumerable: true,
            get() {
              metadataHookCalls.push('accessor:id');
              return 'unsafe-accessor-id';
            },
          },
          modelId: {
            enumerable: true,
            get() {
              metadataHookCalls.push('accessor:modelId');
              return 'unsafe-accessor-model';
            },
          },
        },
      );
      const proxyMetadata = new Proxy(
        { id: 'unsafe-proxy-id', modelId: 'unsafe-proxy-model' },
        {
          get(target, key, receiver) {
            metadataHookCalls.push(`proxy:get:${String(key)}`);
            return Reflect.get(target, key, receiver);
          },
          getOwnPropertyDescriptor(target, key) {
            metadataHookCalls.push(`proxy:descriptor:${String(key)}`);
            return Reflect.getOwnPropertyDescriptor(target, key);
          },
          ownKeys(target) {
            metadataHookCalls.push('proxy:ownKeys');
            return Reflect.ownKeys(target);
          },
        },
      );

      tracker.startStep();
      tracker.startInference();
      const forwarded = await consumeStream(
        tracker.wrapStream(
          createMockStream([
            { type: 'response-metadata', payload: accessorMetadata },
            { type: 'response-metadata', payload: proxyMetadata },
            { type: 'text-delta', payload: { text: 'safe output' } },
            {
              type: 'step-finish',
              payload: {
                output: { usage: { inputTokens: 2, outputTokens: 1, totalTokens: 3 } },
                stepResult: { reason: 'stop', warnings: [], isContinued: false },
                metadata: {},
              },
            },
          ]),
        ),
      );
      modelSpan.end();

      expect(forwarded).toHaveLength(4);
      expect(metadataHookCalls).toEqual([]);
      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      // Not a contradiction with the 'preserves the provider response model on
      // MODEL_INFERENCE' case above: responseId/responseModel are attributed only when the
      // response identity is recorded explicitly (recordResponseMetadata /
      // recordInferenceFinish), when a response-metadata chunk exposes them as own *data*
      // properties, or when step-finish metadata reports a modelId. Here the chunk fields
      // are accessors/proxies (rejected, and never invoked) and the step-finish metadata is
      // empty, so neither attribute may appear.
      expect(inferenceSpan?.attributes).not.toHaveProperty('responseId');
      expect(inferenceSpan?.attributes).not.toHaveProperty('responseModel');
    });

    it('records first-content time independently for every provider inference', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'gpt-test', provider: 'test', streaming: true },
      });
      const tracker = new ModelSpanTracker(modelSpan);
      const finish = {
        type: 'step-finish',
        payload: {
          output: { usage: { totalTokens: 1 } },
          stepResult: { reason: 'tool-calls', warnings: [] },
          metadata: {},
        },
      } as const;

      tracker.startStep();
      tracker.startInference();
      await consumeStream(
        tracker.wrapStream(
          createMockStream([
            {
              type: 'tool-call',
              payload: { toolCallId: 'tool-first', toolName: 'search', args: { query: 'x' } },
            },
            finish,
          ]),
        ),
      );
      await new Promise(resolve => setTimeout(resolve, 15));
      tracker.startStep();
      tracker.startInference();
      await consumeStream(
        tracker.wrapStream(createMockStream([{ type: 'text-delta', payload: { text: 'second' } }, finish])),
      );
      modelSpan.end();

      const inferenceSpans = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      expect(inferenceSpans).toHaveLength(2);
      for (const inferenceSpan of inferenceSpans) {
        const completionStartTime = inferenceSpan.attributes!.completionStartTime;
        expect(completionStartTime).toBeInstanceOf(Date);
        expect((completionStartTime as Date).getTime()).toBeGreaterThanOrEqual(
          new Date(inferenceSpan.startTime).getTime(),
        );
      }
      expect((inferenceSpans[1]!.attributes!.completionStartTime as Date).getTime()).toBeGreaterThan(
        (inferenceSpans[0]!.attributes!.completionStartTime as Date).getTime(),
      );
    });

    it('keeps the provider response model when the model call comes through the raw provider stream', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'requested-model', provider: 'test', streaming: true },
      });

      const tracker = new ModelSpanTracker(modelSpan);
      tracker.startStep();
      tracker.startInference({ request: {}, modelId: 'requested-model', provider: 'gateway' });

      // Core 1.82 wraps the raw provider stream: the serving model arrives in an
      // earlier `response-metadata` chunk, while the raw `finish` chunk carries no
      // model id, so the inference must remember the model it was told about.
      const providerChunks = [
        { type: 'response-metadata', payload: { id: 'resp-1', modelId: 'provider/served-model' } },
        { type: 'text-delta', payload: { text: 'hi' } },
        {
          type: 'finish',
          payload: {
            output: { usage: { totalTokens: 5 } },
            stepResult: { reason: 'stop' },
            metadata: { providerMetadata: {} },
          },
        },
      ];
      await consumeStream(tracker.wrapInferenceStream(createMockStream(providerChunks)));

      const processedChunks = [
        {
          type: 'step-finish',
          payload: {
            output: { usage: { totalTokens: 5 } },
            stepResult: { reason: 'stop', warnings: [] },
            metadata: { modelId: 'requested-model', provider: 'gateway' },
          },
        },
      ];
      await consumeStream(tracker.wrapStream(createMockStream(processedChunks)));

      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      expect(inferenceSpan).toBeDefined();
      expect(inferenceSpan!.attributes!.model).toBe('requested-model');
      expect(inferenceSpan!.attributes!.responseModel).toBe('provider/served-model');

      modelSpan.end();
    });

    it('applies inference context (parameters / providerOptions / availableTools / tools / toolChoice / responseFormat) set via setInferenceContext', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'gpt-test', provider: 'test', streaming: true },
      });

      const tracker = new ModelSpanTracker(modelSpan);
      tracker.setInferenceContext({
        parameters: { temperature: 0.7, maxOutputTokens: 1024 },
        providerOptions: { anthropic: { cacheControl: { type: 'ephemeral' } } },
        availableTools: ['weather', 'calculator'],
        tools: [{ type: 'function', name: 'weather', description: 'Get weather', parameters: { type: 'object' } }],
        toolChoice: 'auto',
        responseFormat: 'json_schema',
      });

      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        { type: 'text-delta', payload: { text: 'hi' } },
        {
          type: 'step-finish',
          payload: {
            output: { usage: { totalTokens: 5 } },
            stepResult: { reason: 'stop', warnings: [] },
            metadata: {},
          },
        },
      ];

      await consumeStream(tracker.wrapStream(createMockStream(chunks)));
      modelSpan.end();

      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      expect(inferenceSpan).toBeDefined();
      expect(inferenceSpan!.attributes).toMatchObject({
        parameters: { temperature: 0.7, maxOutputTokens: 1024 },
        providerOptions: { anthropic: { cacheControl: { type: 'ephemeral' } } },
        availableTools: ['weather', 'calculator'],
        tools: [{ type: 'function', name: 'weather', description: 'Get weather', parameters: { type: 'object' } }],
        toolChoice: 'auto',
        responseFormat: 'json_schema',
      });
    });

    describe('feature-flag fallback for older @mastra/core', () => {
      afterEach(() => {
        // Restore the flag for subsequent tests in the suite
        coreFeatures.add('model-inference-span');
      });

      it('falls back to parenting chunks under MODEL_STEP when feature flag is absent', async () => {
        // Simulate an older @mastra/core that predates the model-inference-span feature
        coreFeatures.delete('model-inference-span');

        const modelSpan = tracing.startSpan({
          type: SpanType.MODEL_GENERATION,
          name: 'test-generation',
        });

        const tracker = new ModelSpanTracker(modelSpan);

        const chunks = [
          { type: 'step-start', payload: { messageId: 'msg-1' } },
          { type: 'text-delta', payload: { text: 'hi' } },
          {
            type: 'step-finish',
            payload: {
              output: { usage: { totalTokens: 5 } },
              stepResult: { reason: 'stop', warnings: [] },
              metadata: {},
            },
          },
        ];

        await consumeStream(tracker.wrapStream(createMockStream(chunks)));
        modelSpan.end();

        // No MODEL_INFERENCE span is created
        const inferenceSpans = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
        expect(inferenceSpans).toHaveLength(0);

        // Chunks parent under MODEL_STEP (pre-MODEL_INFERENCE behavior)
        const [stepSpan] = testExporter.getSpansByType(SpanType.MODEL_STEP);
        const chunkSpans = testExporter.getSpansByType(SpanType.MODEL_CHUNK);
        expect(stepSpan).toBeDefined();
        expect(chunkSpans.length).toBeGreaterThan(0);
        for (const chunk of chunkSpans) {
          expect(chunk.parentSpanId).toBe(stepSpan!.id);
        }
      });
    });

    it('does not open MODEL_INFERENCE from startStep — only MODEL_STEP starts', () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'gpt-test', provider: 'test' },
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.startStep({ messageId: 'msg-1', request: {} });

      // No MODEL_INFERENCE has been emitted yet — the inference span only
      // opens via startInference() / first chunk arrival, so processor work
      // between startStep and the model call is excluded from its duration.
      const liveInferenceStarts = testExporter.events.filter(
        e => e.type === TracingEventType.SPAN_STARTED && e.exportedSpan.type === SpanType.MODEL_INFERENCE,
      );
      expect(liveInferenceStarts).toHaveLength(0);
    });

    it('startInference() opens MODEL_INFERENCE with the latest setInferenceContext snapshot', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'gpt-test', provider: 'test' },
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.startStep();
      // Simulate input processors mutating the tool set after startStep
      tracker.setInferenceContext({
        availableTools: ['searchDocs', 'lookupOrder'],
        toolChoice: 'required',
      });
      tracker.startInference();
      tracker.recordPreparedRequest({
        providerAttempt: 1,
        measurementState: 'measured',
        providerBreakdownState: 'serialized_components_non_additive',
        providerMessageCount: 2,
        providerMessageBytes: 101,
        providerSystemMessageCount: 1,
        providerSystemMessageBytes: 45,
        providerUserMessageCount: 1,
        providerUserMessageBytes: 54,
        providerAssistantMessageCount: 0,
        providerAssistantMessageBytes: 0,
        providerToolMessageCount: 0,
        providerToolMessageBytes: 0,
        providerOtherMessageCount: 0,
        providerOtherMessageBytes: 0,
        providerInstructionBytes: 45,
        providerToolCount: 2,
        providerToolSchemaBytes: 88,
        providerToolSchemaState: 'measured',
        providerResponseSchemaState: 'not_applicable',
        providerReasoningEffortState: 'provider_default',
        providerRequestBytes: 233,
        providerPreparationMs: 4,
        providerMeasurementMs: 1,
        providerDispatchTimestampMs: 1_700_000_000_000,
      });

      const chunks = [
        { type: 'text-delta', payload: { text: 'ok' } },
        {
          type: 'step-finish',
          payload: { output: {}, stepResult: { reason: 'stop', warnings: [] }, metadata: {} },
        },
      ];
      await consumeStream(tracker.wrapStream(createMockStream(chunks)));
      modelSpan.end();

      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      const [generationSpan] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(inferenceSpan).toBeDefined();
      expect(inferenceSpan!.attributes?.availableTools).toEqual(['searchDocs', 'lookupOrder']);
      expect(inferenceSpan!.attributes?.toolChoice).toEqual('required');
      expect(inferenceSpan!.attributes).toMatchObject({
        measurementState: 'measured',
        providerBreakdownState: 'serialized_components_non_additive',
        providerMessageBytes: 101,
        providerToolSchemaBytes: 88,
        providerRequestBytes: 233,
      });
      expect(generationSpan!.attributes).toMatchObject({
        providerAggregateMeasurementState: 'measured',
        providerBreakdownState: 'serialized_components_non_additive',
        providerInferenceCount: 1,
        providerMeasuredInferenceCount: 1,
        providerUnknownInferenceCount: 0,
        providerMessageCountTotal: 2,
        providerMessageBytesTotal: 101,
        providerSystemMessageCountTotal: 1,
        providerSystemMessageBytesTotal: 45,
        providerUserMessageCountTotal: 1,
        providerUserMessageBytesTotal: 54,
        providerAssistantMessageCountTotal: 0,
        providerAssistantMessageBytesTotal: 0,
        providerToolMessageCountTotal: 0,
        providerToolMessageBytesTotal: 0,
        providerOtherMessageCountTotal: 0,
        providerOtherMessageBytesTotal: 0,
        providerInstructionBytesTotal: 45,
        providerToolCountTotal: 2,
        providerToolSchemaBytesTotal: 88,
        providerResponseSchemaBytesTotal: 0,
        providerRequestBytesTotal: 233,
        providerPreparationMsTotal: 4,
        providerMeasurementMsTotal: 1,
      });
    });

    it('keeps tool-result request growth and provider usage availability explicit across two inferences', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.startStep();
      tracker.startInference();
      tracker.recordPreparedRequest({
        providerAttempt: 1,
        measurementState: 'measured',
        providerBreakdownState: 'serialized_components_non_additive',
        providerMessageCount: 1,
        providerMessageBytes: 20,
        providerSystemMessageCount: 0,
        providerSystemMessageBytes: 0,
        providerUserMessageCount: 1,
        providerUserMessageBytes: 20,
        providerAssistantMessageCount: 0,
        providerAssistantMessageBytes: 0,
        providerToolMessageCount: 0,
        providerToolMessageBytes: 0,
        providerOtherMessageCount: 0,
        providerOtherMessageBytes: 0,
        providerInstructionBytes: 0,
        providerToolCount: 0,
        providerToolSchemaState: 'not_applicable',
        providerResponseSchemaState: 'not_applicable',
        providerReasoningEffortState: 'provider_default',
        providerRequestBytes: 42,
        providerPreparationMs: 2,
        providerMeasurementMs: 1,
        providerDispatchTimestampMs: 100,
      });
      await consumeStream(
        tracker.wrapStream(
          createMockStream([
            {
              type: 'step-finish',
              payload: {
                output: { usage: { inputTokens: 8, outputTokens: 2 } },
                stepResult: { reason: 'tool-calls', warnings: [] },
                metadata: {},
              },
            },
          ]),
        ),
      );

      tracker.startStep();
      tracker.startInference();
      tracker.recordPreparedRequest({
        providerAttempt: 1,
        measurementState: 'unknown',
        providerBreakdownState: 'serialized_components_non_additive',
        providerMessageCount: 3,
        providerMessageBytes: 50,
        providerSystemMessageCount: 1,
        providerSystemMessageBytes: 15,
        providerUserMessageCount: 1,
        providerUserMessageBytes: 25,
        providerAssistantMessageCount: 0,
        providerAssistantMessageBytes: 0,
        providerToolMessageCount: 1,
        providerToolMessageBytes: 10,
        providerOtherMessageCount: 0,
        providerOtherMessageBytes: 0,
        providerInstructionBytes: 15,
        providerToolCount: 1,
        providerToolSchemaState: 'unknown',
        providerResponseSchemaState: 'not_applicable',
        providerReasoningEffortState: 'provider_default',
        providerPreparationMs: 3,
        providerMeasurementMs: 1,
        providerDispatchTimestampMs: 200,
      });
      await consumeStream(
        tracker.wrapStream(
          createMockStream([
            {
              type: 'step-finish',
              payload: {
                output: {},
                stepResult: { reason: 'stop', warnings: [] },
                metadata: {},
              },
            },
          ]),
        ),
      );

      // A durable accumulator may present numeric totals even when one provider
      // omitted usage. The per-inference state must keep the turn conservative.
      tracker.endGeneration({
        attributes: {},
        usage: { inputTokens: 8, outputTokens: 2, totalTokens: 10 },
      });

      const inferenceSpans = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      expect(inferenceSpans).toHaveLength(2);
      expect(inferenceSpans[0]!.attributes).toMatchObject({
        providerUsageState: 'reported',
        providerCacheReadUsageState: 'provider_not_reported',
        providerReasoningUsageState: 'provider_not_reported',
      });
      expect(inferenceSpans[1]!.attributes).toMatchObject({
        providerUsageState: 'provider_not_reported',
        providerMessageCount: 3,
        providerToolMessageCount: 1,
        providerToolMessageBytes: 10,
      });

      const [generationSpan] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(generationSpan!.attributes).toMatchObject({
        providerAggregateMeasurementState: 'partial',
        providerBreakdownState: 'serialized_components_non_additive',
        providerInferenceCount: 2,
        providerMeasuredInferenceCount: 1,
        providerUnknownInferenceCount: 1,
        providerMessageCountTotal: 4,
        providerMessageBytesTotal: 70,
        providerSystemMessageCountTotal: 1,
        providerSystemMessageBytesTotal: 15,
        providerUserMessageCountTotal: 2,
        providerUserMessageBytesTotal: 45,
        providerAssistantMessageCountTotal: 0,
        providerAssistantMessageBytesTotal: 0,
        providerToolMessageCountTotal: 1,
        providerToolMessageBytesTotal: 10,
        providerOtherMessageCountTotal: 0,
        providerOtherMessageBytesTotal: 0,
        providerInstructionBytesTotal: 15,
        providerToolCountTotal: 1,
        providerResponseSchemaBytesTotal: 0,
        providerPreparationMsTotal: 5,
        providerMeasurementMsTotal: 2,
        providerUsageState: 'provider_not_reported',
      });
      expect(generationSpan!.attributes!.providerToolSchemaBytesTotal).toBeUndefined();
      expect(generationSpan!.attributes!.providerRequestBytesTotal).toBeUndefined();
    });

    it('keeps retry attempts as distinct provider inference spans', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'retry-generation',
      });
      const tracker = new ModelSpanTracker(modelSpan);
      const requestMetrics = {
        measurementState: 'measured' as const,
        providerBreakdownState: 'serialized_components_non_additive' as const,
        providerMessageCount: 1,
        providerMessageBytes: 20,
        providerSystemMessageCount: 0,
        providerSystemMessageBytes: 0,
        providerUserMessageCount: 1,
        providerUserMessageBytes: 20,
        providerAssistantMessageCount: 0,
        providerAssistantMessageBytes: 0,
        providerToolMessageCount: 0,
        providerToolMessageBytes: 0,
        providerOtherMessageCount: 0,
        providerOtherMessageBytes: 0,
        providerInstructionBytes: 0,
        providerToolCount: 0,
        providerToolSchemaState: 'not_applicable' as const,
        providerResponseSchemaState: 'not_applicable' as const,
        providerReasoningEffortState: 'measured' as const,
        providerReasoningEffort: 'low' as const,
        providerRequestBytes: 42,
        providerMeasurementMs: 1,
      };

      tracker.startStep();
      tracker.startInference();
      tracker.recordPreparedRequest({
        ...requestMetrics,
        providerAttempt: 1,
        providerPreparationMs: 3,
        providerDispatchTimestampMs: 100,
      });
      tracker.reportInferenceError({ error: new Error('retryable provider failure') });
      tracker.startInference(undefined, 2);
      tracker.recordPreparedRequest({
        ...requestMetrics,
        providerAttempt: 2,
        providerPreparationMs: 0,
        providerDispatchTimestampMs: 200,
      });
      await consumeStream(
        tracker.wrapStream(
          createMockStream([
            { type: 'text-delta', payload: { text: 'ok' } },
            {
              type: 'step-finish',
              payload: {
                output: { usage: { inputTokens: 9, outputTokens: 2 } },
                stepResult: { reason: 'stop', warnings: [] },
                metadata: {},
              },
            },
          ]),
        ),
      );
      tracker.endGeneration({ usage: { inputTokens: 9, outputTokens: 2, totalTokens: 11 } });

      const inferenceSpans = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      expect(inferenceSpans).toHaveLength(2);
      expect(inferenceSpans[0]).toMatchObject({
        attributes: {
          providerAttempt: 1,
          providerUsageState: 'provider_not_reported',
        },
        errorInfo: expect.any(Object),
      });
      expect(inferenceSpans[1]).toMatchObject({
        attributes: {
          providerAttempt: 2,
          providerReasoningEffort: 'low',
          providerUsageState: 'reported',
        },
      });
      const [generationSpan] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(generationSpan?.attributes).toMatchObject({
        providerAggregateMeasurementState: 'measured',
        providerInferenceCount: 2,
        providerMessageBytesTotal: 40,
        providerPreparationMsTotal: 3,
        providerUsageState: 'provider_not_reported',
      });
    });

    it('continues a validated prepared-request aggregate after a durable span rebuild', () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'rebuilt-generation',
        attributes: {
          providerAggregateMeasurementState: 'measured',
          providerBreakdownState: 'serialized_components_non_additive',
          providerInferenceCount: 1,
          providerMeasuredInferenceCount: 1,
          providerUnknownInferenceCount: 0,
          providerMessageCountTotal: 1,
          providerMessageBytesTotal: 20,
          providerSystemMessageCountTotal: 0,
          providerSystemMessageBytesTotal: 0,
          providerUserMessageCountTotal: 1,
          providerUserMessageBytesTotal: 20,
          providerAssistantMessageCountTotal: 0,
          providerAssistantMessageBytesTotal: 0,
          providerToolMessageCountTotal: 0,
          providerToolMessageBytesTotal: 0,
          providerOtherMessageCountTotal: 0,
          providerOtherMessageBytesTotal: 0,
          providerInstructionBytesTotal: 0,
          providerToolCountTotal: 0,
          providerToolSchemaBytesTotal: 0,
          providerResponseSchemaBytesTotal: 0,
          providerRequestBytesTotal: 42,
          providerPreparationMsTotal: 2,
          providerMeasurementMsTotal: 1,
        },
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.startStep();
      tracker.startInference();
      tracker.recordPreparedRequest({
        providerAttempt: 1,
        measurementState: 'measured',
        providerBreakdownState: 'serialized_components_non_additive',
        providerMessageCount: 3,
        providerMessageBytes: 60,
        providerSystemMessageCount: 1,
        providerSystemMessageBytes: 10,
        providerUserMessageCount: 1,
        providerUserMessageBytes: 20,
        providerAssistantMessageCount: 0,
        providerAssistantMessageBytes: 0,
        providerToolMessageCount: 1,
        providerToolMessageBytes: 30,
        providerOtherMessageCount: 0,
        providerOtherMessageBytes: 0,
        providerInstructionBytes: 10,
        providerToolCount: 1,
        providerToolSchemaBytes: 15,
        providerToolSchemaState: 'measured',
        providerResponseSchemaState: 'not_applicable',
        providerReasoningEffortState: 'provider_default',
        providerRequestBytes: 90,
        providerPreparationMs: 3,
        providerMeasurementMs: 1,
        providerDispatchTimestampMs: 200,
      });
      tracker.reportGenerationError({ error: new Error('after rebuild') });

      const [generationSpan] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(generationSpan?.attributes).toMatchObject({
        providerAggregateMeasurementState: 'measured',
        providerInferenceCount: 2,
        providerMeasuredInferenceCount: 2,
        providerUnknownInferenceCount: 0,
        providerMessageCountTotal: 4,
        providerMessageBytesTotal: 80,
        providerToolMessageCountTotal: 1,
        providerToolMessageBytesTotal: 30,
        providerToolCountTotal: 1,
        providerToolSchemaBytesTotal: 15,
        providerRequestBytesTotal: 132,
        providerPreparationMsTotal: 5,
        providerMeasurementMsTotal: 2,
      });
    });

    it('restores only prepared-request aggregate fields from a durable generation span', () => {
      const staleUsage = { inputTokens: 1, outputTokens: 1, totalTokens: 2 };
      const freshUsage = { inputTokens: 7, outputTokens: 3, totalTokens: 10 };
      const aggregateAttributes = {
        providerAggregateMeasurementState: 'measured' as const,
        providerBreakdownState: 'serialized_components_non_additive' as const,
        providerInferenceCount: 1,
        providerMeasuredInferenceCount: 1,
        providerUnknownInferenceCount: 0,
      };

      const successfulSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'rebuilt-successful-generation',
        attributes: {
          ...aggregateAttributes,
          finishReason: 'stale-finish',
          usage: staleUsage,
        },
      });
      new ModelSpanTracker(successfulSpan).endGeneration({
        attributes: { finishReason: 'stop' },
        usage: freshUsage,
      });

      const failedSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'rebuilt-failed-generation',
        attributes: {
          ...aggregateAttributes,
          finishReason: 'stale-finish',
          usage: staleUsage,
        },
      });
      new ModelSpanTracker(failedSpan).reportGenerationError({
        error: new Error('fresh failure'),
        attributes: { usage: freshUsage },
      });

      const [successfulGeneration, failedGeneration] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(successfulGeneration?.attributes).toMatchObject({
        finishReason: 'stop',
        usage: { inputTokens: 7, outputTokens: 3 },
      });
      expect(failedGeneration?.attributes).toMatchObject({
        finishReason: 'error',
        usage: { inputTokens: 7, outputTokens: 3 },
      });
    });

    it('derives provider usage state when a durable span restores a malformed value', () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'rebuilt-generation-with-malformed-usage-state',
        attributes: {
          providerAggregateMeasurementState: 'unknown',
          providerBreakdownState: 'serialized_components_non_additive',
          providerInferenceCount: 1,
          providerMeasuredInferenceCount: 0,
          providerUnknownInferenceCount: 1,
          providerUsageState: 'bogus' as never,
        },
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.endGeneration();

      const [generationSpan] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(generationSpan?.attributes!.providerUsageState).toBe('provider_not_reported');
    });

    it('retains prepared-request evidence and missing-usage state when provider inference errors', () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.startStep();
      tracker.startInference();
      tracker.recordPreparedRequest({
        providerAttempt: 1,
        measurementState: 'measured',
        providerBreakdownState: 'serialized_components_non_additive',
        providerMessageCount: 1,
        providerMessageBytes: 20,
        providerSystemMessageCount: 0,
        providerSystemMessageBytes: 0,
        providerUserMessageCount: 1,
        providerUserMessageBytes: 20,
        providerAssistantMessageCount: 0,
        providerAssistantMessageBytes: 0,
        providerToolMessageCount: 0,
        providerToolMessageBytes: 0,
        providerOtherMessageCount: 0,
        providerOtherMessageBytes: 0,
        providerInstructionBytes: 0,
        providerToolCount: 0,
        providerToolSchemaState: 'not_applicable',
        providerResponseSchemaState: 'not_applicable',
        providerReasoningEffortState: 'provider_default',
        providerRequestBytes: 42,
        providerPreparationMs: 2,
        providerMeasurementMs: 1,
        providerDispatchTimestampMs: 100,
      });
      tracker.reportGenerationError({ error: new Error('provider unavailable') });

      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      const [generationSpan] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(inferenceSpan?.attributes).toMatchObject({
        providerUsageState: 'provider_not_reported',
        providerMessageBytes: 20,
      });
      expect(generationSpan?.attributes).toMatchObject({
        providerAggregateMeasurementState: 'measured',
        providerInferenceCount: 1,
        providerRequestBytesTotal: 42,
        providerUsageState: 'provider_not_reported',
      });
    });

    it('marks provider usage not applicable when generation fails before inference starts', () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.startStep();
      tracker.reportGenerationError({ error: new Error('input processor failed') });

      const [generationSpan] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(generationSpan?.attributes).toMatchObject({
        providerAggregateMeasurementState: 'not_applicable',
        providerInferenceCount: 0,
        providerUsageState: 'not_applicable',
      });
    });

    it('does not invoke extra provider-usage accessors while classifying missing usage', () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });
      const tracker = new ModelSpanTracker(modelSpan);
      const usage = Object.defineProperty({}, 'totalTokens', {
        enumerable: true,
        get() {
          throw new Error('provider usage accessor must not run');
        },
      });

      expect(() => tracker.endGeneration({ usage: usage as never })).not.toThrow();

      const [generationSpan] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(generationSpan?.attributes).toMatchObject({
        providerAggregateMeasurementState: 'not_applicable',
        providerInferenceCount: 0,
        providerUsageState: 'not_applicable',
      });
    });

    it('does not erase reported provider usage when a later callback fails', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.startStep();
      tracker.startInference();
      await consumeStream(
        tracker.wrapStream(
          createMockStream([
            {
              type: 'step-finish',
              payload: {
                output: { usage: { inputTokens: 5, outputTokens: 2 } },
                stepResult: { reason: 'stop', warnings: [] },
                metadata: {},
              },
            },
          ]),
        ),
      );
      tracker.reportGenerationError({ error: new Error('onFinish callback failed') });

      const [generationSpan] = testExporter.getSpansByType(SpanType.MODEL_GENERATION);
      expect(generationSpan?.attributes!.providerUsageState).toBe('reported');
    });

    it('startInference(payload) records the prompt the call received as the span input', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'gpt-test', provider: 'test' },
      });
      const tracker = new ModelSpanTracker(modelSpan);
      const inputMessages: NonNullable<Parameters<ModelSpanTracker['startInference']>[0]>['inputMessages'] = [
        { role: 'system', content: 'Be brief.' },
        { role: 'user', content: [{ type: 'text', text: 'Weather in Paris?' }] },
      ];

      tracker.startStep();
      tracker.startInference({ request: {}, inputMessages, messageId: 'msg-1' });

      const chunks = [
        { type: 'text-delta', payload: { text: 'ok' } },
        {
          type: 'step-finish',
          payload: { output: {}, stepResult: { reason: 'stop', warnings: [] }, metadata: {} },
        },
      ];
      await consumeStream(tracker.wrapStream(createMockStream(chunks)));
      modelSpan.end();

      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      expect(inferenceSpan!.input).toEqual([
        { role: 'system', content: 'Be brief.' },
        { role: 'user', content: 'Weather in Paris?' },
      ]);
    });

    it('MODEL_INFERENCE.startTime excludes work between startStep and startInference', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'gpt-test', provider: 'test' },
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.startStep();
      const stepStartedAt = Date.now();
      // Simulate processor work between startStep and the model call
      await new Promise(resolve => setTimeout(resolve, 50));
      const beforeInference = Date.now();
      tracker.startInference();

      await consumeStream(
        tracker.wrapStream(
          createMockStream([
            { type: 'text-delta', payload: { text: 'ok' } },
            {
              type: 'step-finish',
              payload: { output: {}, stepResult: { reason: 'stop', warnings: [] }, metadata: {} },
            },
          ]),
        ),
      );
      modelSpan.end();

      const [stepSpan] = testExporter.getSpansByType(SpanType.MODEL_STEP);
      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);

      const stepStart = new Date(stepSpan!.startTime).getTime();
      const inferenceStart = new Date(inferenceSpan!.startTime).getTime();

      expect(stepStart).toBeGreaterThanOrEqual(stepStartedAt - 5);
      expect(inferenceStart).toBeGreaterThanOrEqual(beforeInference - 5);
      // MODEL_INFERENCE started at least ~50ms after MODEL_STEP (the simulated processor work).
      expect(inferenceStart - stepStart).toBeGreaterThanOrEqual(40);
    });

    it('chunk-arrival auto-creates MODEL_INFERENCE when caller did not call startInference', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
        attributes: { model: 'gpt-test', provider: 'test' },
      });
      const tracker = new ModelSpanTracker(modelSpan);

      tracker.startStep();
      // Caller forgets startInference() — chunk handlers should auto-create it
      // while processed chunks remain children of MODEL_STEP.
      await consumeStream(
        tracker.wrapStream(
          createMockStream([
            { type: 'text-delta', payload: { text: 'ok' } },
            {
              type: 'step-finish',
              payload: { output: {}, stepResult: { reason: 'stop', warnings: [] }, metadata: {} },
            },
          ]),
        ),
      );
      modelSpan.end();

      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      const chunkSpans = testExporter.getSpansByType(SpanType.MODEL_CHUNK);
      expect(inferenceSpan).toBeDefined();
      expect(chunkSpans.length).toBeGreaterThan(0);
      for (const chunk of chunkSpans) {
        expect(chunk.parentSpanId).toBe(testExporter.getSpansByType(SpanType.MODEL_STEP)[0]!.id);
      }
    });

    it('closes MODEL_INFERENCE on step-finish even when step-close is deferred (durable mode)', async () => {
      const modelSpan = tracing.startSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'test-generation',
      });

      const tracker = new ModelSpanTracker(modelSpan);
      tracker.setDeferStepClose(true);

      const chunks = [
        { type: 'step-start', payload: { messageId: 'msg-1' } },
        { type: 'text-delta', payload: { text: 'hi' } },
        {
          type: 'step-finish',
          payload: {
            output: { usage: { totalTokens: 5 } },
            stepResult: { reason: 'tool-calls', warnings: [], isContinued: true },
            metadata: {},
          },
        },
      ];

      await consumeStream(tracker.wrapStream(createMockStream(chunks)));

      // Inference span should already be closed even though the step is still
      // open waiting for tool execution under it.
      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      expect(inferenceSpan).toBeDefined();
      expect(inferenceSpan!.attributes).toMatchObject({ finishReason: 'tool-calls' });

      const stepSpansBefore = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(stepSpansBefore).toHaveLength(0);

      modelSpan.end();
    });

    describe('Service tier costs', () => {
      function outputCost(
        provider: string,
        model: string,
        stepProviderMetadata: NonNullable<Parameters<ModelSpanTracker['endGeneration']>[0]>['stepProviderMetadata'],
      ) {
        onTestFinished(() => {
          vi.restoreAllMocks();
        });
        vi.spyOn(PricingRegistry, 'getGlobal').mockReturnValue(
          PricingRegistry.fromModelsDev({
            anthropic: {
              models: {
                'claude-opus-5-5': {
                  cost: { input: 4, output: 20 },
                  experimental: { modes: { fast: { cost: { input: 8, output: 40 } } } },
                },
              },
            },
            openai: {
              models: {
                'gpt-5-mini': {
                  cost: { input: 0.25, output: 2 },
                  experimental: { modes: { flex: { cost: { input: 0.125, output: 1 } } } },
                },
              },
            },
          }),
        );
        const modelSpan = tracing.startSpan({ type: SpanType.MODEL_GENERATION, name: 'test-generation' });
        new ModelSpanTracker(modelSpan).endGeneration({
          attributes: { model, provider },
          usage: { inputTokens: 1_000, outputTokens: 100 },
          stepProviderMetadata,
        });
        return testExporter.getMetricsByName('mastra_model_total_output_tokens').at(-1)?.costContext?.estimatedCost;
      }

      it('prices the generation at the fast price when every call ran in Anthropic fast mode', () => {
        const fast = { anthropic: { usage: { speed: 'fast' } } };
        expect(outputCost('anthropic', 'claude-opus-5-5', [fast, fast])).toBeCloseTo(100 * 40e-6, 12);
      });

      it('prices the generation at the flex price when every call ran in the OpenAI flex tier', () => {
        const flex = { openai: { serviceTier: 'flex' } };
        expect(outputCost('openai', 'gpt-5-mini', [flex, flex])).toBeCloseTo(100 * 1e-6, 12);
      });

      it('keeps the standard price when the calls ran in different tiers', () => {
        const speeds = [{ anthropic: { usage: { speed: 'fast' } } }, { anthropic: { usage: { speed: 'standard' } } }];
        expect(outputCost('anthropic', 'claude-opus-5-5', speeds)).toBeCloseTo(100 * 20e-6, 12);
        const tiers = [{ openai: { serviceTier: 'flex' } }, { openai: { serviceTier: 'default' } }];
        expect(outputCost('openai', 'gpt-5-mini', tiers)).toBeCloseTo(100 * 2e-6, 12);
      });
    });

    describe('Gateway provider costs', () => {
      function endGeneration(options: Parameters<ModelSpanTracker['endGeneration']>[0]) {
        const modelSpan = tracing.startSpan({
          type: SpanType.MODEL_GENERATION,
          name: 'test-generation',
        });

        new ModelSpanTracker(modelSpan).endGeneration(options);
        return testExporter.getSpansByType(SpanType.MODEL_GENERATION)[0]!;
      }

      it('aggregates numeric and numeric-string Gateway costs from every completed step', () => {
        const span = endGeneration({
          attributes: { model: 'anthropic/claude-haiku-4.5', provider: 'gateway' },
          usage: { inputTokens: 100, outputTokens: 50 },
          stepProviderMetadata: [{ gateway: { cost: '0.0012' } }, { gateway: { cost: 0.0008 } }],
        });

        expect(span.attributes!.costContext).toEqual({
          estimatedCost: 0.002,
          costUnit: 'USD',
          costMetadata: {
            source: 'provider_reported',
            sdkProvider: 'vercel_ai_gateway',
            sdkCostField: 'gateway.cost',
            scope: 'query_total',
            reportedStepCount: 2,
          },
        });
      });

      it('preserves an explicit zero cost reported by the Gateway', () => {
        const span = endGeneration({
          attributes: { model: 'anthropic/claude-haiku-4.5', provider: 'gateway' },
          usage: { inputTokens: 100, outputTokens: 50 },
          stepProviderMetadata: [{ gateway: { cost: 0 } }],
        });

        expect(span.attributes!.costContext?.estimatedCost).toBe(0);
      });

      it('falls back to pricing estimates when the aggregate Gateway cost is non-finite', () => {
        onTestFinished(() => {
          vi.restoreAllMocks();
        });
        vi.spyOn(PricingRegistry, 'getGlobal').mockReturnValue(
          PricingRegistry.fromModelsDev({
            vercel: { models: { 'claude-haiku-4-5': { cost: { input: 1, output: 5 } } } },
          }),
        );
        const span = endGeneration({
          attributes: { model: 'anthropic/claude-haiku-4.5', provider: 'gateway' },
          usage: { inputTokens: 100, outputTokens: 50 },
          stepProviderMetadata: [{ gateway: { cost: Number.MAX_VALUE } }, { gateway: { cost: Number.MAX_VALUE } }],
        });

        expect(span.attributes!.costContext).toBeUndefined();
        expect(testExporter.getMetricsByName('mastra_model_total_input_tokens')[0]?.costContext).toMatchObject({
          provider: 'vercel',
          model: 'claude-haiku-4-5',
          estimatedCost: expect.any(Number),
          costMetadata: { pricing_id: expect.any(String) },
        });
      });

      it.each([-0.0008, 'invalid-cost', NaN, Infinity])(
        'falls back to pricing estimates when any Gateway step has invalid reported cost %p',
        cost => {
          const span = endGeneration({
            attributes: { model: 'anthropic/claude-haiku-4.5', provider: 'gateway' },
            usage: { inputTokens: 100, outputTokens: 50 },
            stepProviderMetadata: [{ gateway: { cost: '0.0012' } }, { gateway: { cost } }],
          });

          expect(span.attributes!.costContext).toBeUndefined();
        },
      );

      it('does not report a partial Gateway cost when a completed step has no metadata', () => {
        const span = endGeneration({
          attributes: { model: 'anthropic/claude-haiku-4.5', provider: 'gateway' },
          usage: { inputTokens: 100, outputTokens: 50 },
          stepProviderMetadata: [{ gateway: { cost: '0.0012' } }, undefined],
        });

        expect(span.attributes!.costContext).toBeUndefined();
      });

      it('does not use final-step provider metadata without per-step metadata', () => {
        const span = endGeneration({
          attributes: { model: 'anthropic/claude-haiku-4.5', provider: 'gateway' },
          usage: { inputTokens: 100, outputTokens: 50 },
          providerMetadata: { gateway: { cost: '0.0012' } },
        });

        expect(span.attributes!.costContext).toBeUndefined();
      });

      it('does not overwrite caller-supplied cost context', () => {
        const span = endGeneration({
          attributes: {
            model: 'claude-sonnet-4-6',
            provider: '@anthropic-ai/claude-agent-sdk',
            costContext: {
              provider: 'anthropic',
              model: 'claude-sonnet-4-6',
              estimatedCost: 0.0123,
              costUnit: 'USD',
              costMetadata: { source: 'sdk_estimate' },
            },
          },
          usage: { inputTokens: 15, outputTokens: 4 },
          stepProviderMetadata: [{ gateway: { cost: '0.9999' } }],
        });

        expect(span.attributes!.costContext).toEqual({
          provider: 'anthropic',
          model: 'claude-sonnet-4-6',
          estimatedCost: 0.0123,
          costUnit: 'USD',
          costMetadata: { source: 'sdk_estimate' },
        });
      });
    });
  });

  describe('provider evidence trust boundary and double-wrapper dedupe', () => {
    // Regression coverage for three defects an earlier review reproduced by hand and that no
    // test detected. Each asserts the exact falsifier that review named.

    it('keeps producer times but exports only accepted content when processors clone chunks', async () => {
      vi.useFakeTimers({ toFake: ['Date'] });
      onTestFinished(() => {
        vi.useRealTimers();
      });
      vi.setSystemTime(1000);
      const model = tracing.startSpan({ type: SpanType.MODEL_GENERATION, name: 'generation' });
      const tracker = new ModelSpanTracker(model);
      tracker.startStep();
      tracker.startInference({ request: {}, modelId: 'requested', provider: 'gateway' }, 1);
      const chunks = [
        { type: 'text-start', payload: { id: 'reply' } },
        { type: 'text-delta', payload: { id: 'reply', text: 'private' } },
        { type: 'text-end', payload: { id: 'reply' } },
        { type: 'tool-result', payload: { toolCallId: 'lookup', toolName: 'search', providerExecuted: true } },
        {
          type: 'finish',
          payload: { stepResult: { reason: 'stop' }, output: { usage: { inputTokens: 2 }, text: 'private' } },
        },
      ];
      chunks.forEach((chunk, index) => tracker.recordInferenceChunkTimestamp(chunk, new Date(1010 + index)));
      vi.setSystemTime(2000);
      await consumeStream(tracker.wrapInferenceStream(createMockStream(chunks)));
      expect(testExporter.getSpansByType(SpanType.MODEL_CHUNK)).toHaveLength(0);
      const accepted = structuredClone(chunks.slice(0, 4));
      accepted[1]!.payload.text = 'filtered';
      await consumeStream(
        tracker.wrapStream(
          createMockStream([
            ...accepted,
            {
              type: 'step-finish',
              payload: { stepResult: { reason: 'stop' }, output: { usage: { inputTokens: 500 } } },
            },
          ]),
        ),
      );
      tracker.endGeneration();

      const [inference] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      const [step] = testExporter.getSpansByType(SpanType.MODEL_STEP);
      expect(inference).toMatchObject({
        endTime: new Date(1014),
        timeToFirstTokenMs: 10,
        output: { text: 'filtered' },
        attributes: { providerAttempt: 1, providerOutcome: 'success', usage: { inputTokens: 2 } },
      });
      expect(testExporter.getSpansByType(SpanType.MODEL_CHUNK)).toMatchObject([
        { startTime: new Date(1010), endTime: new Date(1012), parentSpanId: step!.id, output: { text: 'filtered' } },
        { startTime: new Date(1013), parentSpanId: step!.id, metadata: { toolCallId: 'lookup' } },
      ]);
      expect(JSON.stringify(testExporter.events)).not.toContain('private');
    });

    it('emits one tool-result event when a processor replaces the chunk between wrappers', async () => {
      const modelSpan = tracing.startSpan({ type: SpanType.MODEL_GENERATION, name: 'test-generation' });
      const tracker = new ModelSpanTracker(modelSpan);
      const toolCallId = 'call_clone_1';

      const inner = tracker.wrapStream(
        createMockStream([
          { type: 'step-start', payload: { messageId: 'msg-1' } },
          { type: 'tool-result', payload: { toolCallId, toolName: 'echo', result: { ok: true } } },
        ]),
      );

      // Output processors may return a REPLACEMENT object rather than the one they were given
      // (stream/base/output.ts enqueues the processed part; the backpressure processor clones
      // every part). A dedupe keyed on object identity does not survive that, so the outer
      // wrapper would emit a second span for the same event.
      const cloning = new TransformStream({
        transform(chunk: any, controller: any) {
          controller.enqueue(JSON.parse(JSON.stringify(chunk)));
        },
      });
      await consumeStream(tracker.wrapStepStream(inner.pipeThrough(cloning)));
      modelSpan.end();

      expect(testExporter.getSpansByName("chunk: 'tool-result'")).toHaveLength(1);
    });

    it('still emits a tool-result the provider stream never saw', async () => {
      // The guard must not over-suppress: a client-executed tool result only ever appears
      // downstream, so the outer wrapper is its only observer.
      const modelSpan = tracing.startSpan({ type: SpanType.MODEL_GENERATION, name: 'test-generation' });
      const tracker = new ModelSpanTracker(modelSpan);

      const inner = tracker.wrapStream(createMockStream([{ type: 'step-start', payload: { messageId: 'msg-1' } }]));
      const injecting = new TransformStream({
        transform(chunk: any, controller: any) {
          controller.enqueue(chunk);
        },
        flush(controller: any) {
          controller.enqueue({
            type: 'tool-result',
            payload: { toolCallId: 'call_client_1', toolName: 'clientTool', result: { ok: true } },
          });
        },
      });
      await consumeStream(tracker.wrapStepStream(inner.pipeThrough(injecting)));
      modelSpan.end();

      expect(testExporter.getSpansByName("chunk: 'tool-result'")).toHaveLength(1);
    });

    it('ignores providerMetadata a processor added after the provider boundary', async () => {
      const modelSpan = tracing.startSpan({ type: SpanType.MODEL_GENERATION, name: 'test-generation' });
      const tracker = new ModelSpanTracker(modelSpan);
      tracker.startStep();
      tracker.startInference();

      // Provider evidence is captured pre-processor: four input tokens and NO providerMetadata.
      // Its absence is authoritative - anything appearing later crossed the provider boundary.
      tracker.recordInferenceFinish({
        stepResult: { reason: 'stop', warnings: [], isContinued: false },
        output: { usage: { inputTokens: 4, outputTokens: 1 } },
        metadata: {},
      } as any);

      // A downstream output processor then fabricates provider metadata. Trusting it would let
      // extractUsageMetrics apply Anthropic cache-token adjustments to forged numbers, turning
      // an input count of 4 into 1004.
      await consumeStream(
        tracker.wrapStream(
          createMockStream([
            {
              type: 'step-finish',
              payload: {
                output: { usage: { inputTokens: 4, outputTokens: 1 } },
                stepResult: { reason: 'stop', warnings: [], isContinued: false },
                metadata: { providerMetadata: { anthropic: { cacheReadInputTokens: 1000 } } },
              },
            },
          ]),
        ),
      );
      modelSpan.end();

      const [inferenceSpan] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
      expect(inferenceSpan).toBeDefined();
      expect((inferenceSpan!.attributes as any).usage.inputTokens).toBe(4);
    });
  });

  describe('time to first chunk', () => {
    let now: number;

    beforeEach(() => {
      coreFeatures.add('model-inference-span');
      // Fake only the clock; real timers let the stream yield between chunks.
      vi.useFakeTimers({ toFake: ['Date'] });
      now = Date.parse('2026-01-01T00:00:00Z');
      vi.setSystemTime(now);
    });

    afterEach(() => {
      vi.useRealTimers();
    });

    /** Each chunk arrives `gapMs` after the previous one was processed, so spans get distinct clocks. */
    function tickingStream<T>(chunks: T[], gapMs: number): ReadableStream<T> {
      let index = 0;
      return new ReadableStream<T>({
        async pull(controller) {
          if (index < chunks.length) {
            await new Promise(resolve => setTimeout(resolve, 0));
            vi.setSystemTime((now += gapMs));
            controller.enqueue(chunks[index++]!);
          } else {
            controller.close();
          }
        },
      });
    }

    const stepFinish = (reason: string) => ({
      type: 'step-finish',
      payload: { output: { usage: {} }, stepResult: { reason, warnings: [] }, metadata: {} },
    });
    const clockOf = (span: { attributes?: { completionStartTime?: Date } } | undefined) =>
      span?.attributes?.completionStartTime?.getTime();

    function startRun() {
      const agentSpan = tracing.startSpan({ type: SpanType.AGENT_RUN, name: 'agent run' });
      const modelSpan = agentSpan.createChildSpan({
        type: SpanType.MODEL_GENERATION,
        name: 'generation',
        attributes: { model: 'gpt-test', provider: 'test', streaming: true },
      });
      return { agentSpan, modelSpan };
    }

    it('copies the first chunk clock to the step, generation and agent run; later steps keep their own', async () => {
      const t0 = now;
      const { agentSpan, modelSpan } = startRun();
      const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });

      await consumeStream(
        tracker.wrapStream(
          tickingStream(
            [
              { type: 'step-start', payload: {} }, // +100
              { type: 'text-delta', payload: { text: 'a' } }, // +200 first chunk of step 0
              { type: 'text-delta', payload: { text: 'b' } }, // +300
              stepFinish('tool-calls'), // +400
              { type: 'step-start', payload: {} }, // +500
              { type: 'text-delta', payload: { text: 'c' } }, // +600 first chunk of step 1
              stepFinish('stop'), // +700
            ],
            100,
          ),
        ),
      );
      tracker.endGeneration();
      agentSpan.end();

      expect(testExporter.getSpansByType(SpanType.MODEL_INFERENCE).map(clockOf)).toEqual([t0 + 200, t0 + 600]);
      expect(testExporter.getSpansByType(SpanType.MODEL_STEP).map(clockOf)).toEqual([t0 + 200, t0 + 600]);
      expect(clockOf(testExporter.getSpansByType(SpanType.MODEL_GENERATION)[0])).toBe(t0 + 200);
      expect(clockOf(testExporter.getSpansByType(SpanType.AGENT_RUN)[0])).toBe(t0 + 200);
    });

    it('gives each step its own clock when the installed core has no inference spans', async () => {
      coreFeatures.delete('model-inference-span');
      const t0 = now;
      const { agentSpan, modelSpan } = startRun();
      const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });

      await consumeStream(
        tracker.wrapStream(
          tickingStream(
            [
              { type: 'step-start', payload: {} }, // +100
              { type: 'text-delta', payload: { text: 'a' } }, // +200 first chunk of step 0
              stepFinish('tool-calls'), // +300
              { type: 'step-start', payload: {} }, // +400
              { type: 'text-delta', payload: { text: 'b' } }, // +500 first chunk of step 1
              stepFinish('stop'), // +600
            ],
            100,
          ),
        ),
      );
      tracker.endGeneration();
      agentSpan.end();

      expect(testExporter.getSpansByType(SpanType.MODEL_INFERENCE)).toHaveLength(0);
      expect(testExporter.getSpansByType(SpanType.MODEL_STEP).map(clockOf)).toEqual([t0 + 200, t0 + 500]);
      expect(clockOf(testExporter.getSpansByType(SpanType.AGENT_RUN)[0])).toBe(t0 + 200);
    });

    it('counts a whole tool-call chunk as the first chunk', async () => {
      const t0 = now;
      const { agentSpan, modelSpan } = startRun();
      const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });

      await consumeStream(
        tracker.wrapStream(
          tickingStream(
            [
              { type: 'step-start', payload: {} },
              { type: 'tool-call', payload: { toolCallId: 'c1', toolName: 'weather', args: {} } },
              stepFinish('tool-calls'),
            ],
            100,
          ),
        ),
      );
      tracker.endGeneration();
      agentSpan.end();

      expect(clockOf(testExporter.getSpansByType(SpanType.MODEL_INFERENCE)[0])).toBe(t0 + 200);
      expect(clockOf(testExporter.getSpansByType(SpanType.AGENT_RUN)[0])).toBe(t0 + 200);
    });

    it('ignores a tool-call the agent replays before the model call', async () => {
      const t0 = now;
      const { agentSpan, modelSpan } = startRun();
      const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });

      await consumeStream(
        tracker.wrapStream(
          tickingStream(
            [
              // +100 replayed background task on resume, no model call yet
              {
                type: 'tool-call',
                from: 'AGENT',
                payload: { toolCallId: 'bg-1', toolName: 'research', args: {} },
              },
              { type: 'step-start', payload: {} }, // +200
              { type: 'text-delta', payload: { text: 'a' } }, // +300 first provider chunk
              stepFinish('stop'), // +400
            ],
            100,
          ),
        ),
      );
      tracker.endGeneration();
      agentSpan.end();

      // The replayed chunk opens no early step, so the model call keeps one step and one inference.
      expect(testExporter.getSpansByType(SpanType.MODEL_STEP)).toHaveLength(1);
      expect(testExporter.getSpansByType(SpanType.MODEL_INFERENCE).map(clockOf)).toEqual([t0 + 300]);
      expect(clockOf(testExporter.getSpansByType(SpanType.AGENT_RUN)[0])).toBe(t0 + 300);
    });

    it('never writes to an agent run it was not given', async () => {
      const { agentSpan, modelSpan } = startRun();
      const tracker = new ModelSpanTracker(modelSpan);

      await consumeStream(
        tracker.wrapStream(
          tickingStream(
            [{ type: 'step-start', payload: {} }, { type: 'text-delta', payload: { text: 'a' } }, stepFinish('stop')],
            100,
          ),
        ),
      );
      tracker.endGeneration();
      agentSpan.end();

      expect(clockOf(testExporter.getSpansByType(SpanType.MODEL_GENERATION)[0])).toBeDefined();
      expect(testExporter.getSpansByType(SpanType.AGENT_RUN)[0]!.attributes).not.toHaveProperty('completionStartTime');
    });

    it('sets nothing when no provider chunk arrived', async () => {
      const { agentSpan, modelSpan } = startRun();
      const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });
      await consumeStream(
        tracker.wrapStream(tickingStream([{ type: 'step-start', payload: {} }, stepFinish('stop')], 100)),
      );
      tracker.endGeneration();
      agentSpan.end();

      for (const type of [
        SpanType.MODEL_INFERENCE,
        SpanType.MODEL_STEP,
        SpanType.MODEL_GENERATION,
        SpanType.AGENT_RUN,
      ] as const) {
        expect(clockOf(testExporter.getSpansByType(type)[0])).toBeUndefined();
      }
    });

    describe('time to first token', () => {
      const ttftAttributeOf = (span: { attributes?: { timeToFirstTokenMs?: number } } | undefined) =>
        span?.attributes?.timeToFirstTokenMs;
      const ttftOf = (type: SpanType) => testExporter.getSpansByType(type).map(span => span.timeToFirstTokenMs);
      const advance = (ms: number) => vi.setSystemTime((now += ms));

      it('measures once on the inference and copies the first number up the chain', async () => {
        const t0 = now;
        const { agentSpan, modelSpan } = startRun();
        const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });
        tracker.startStep();
        advance(50);
        tracker.startInference(); // +50, after input processors

        await consumeStream(
          tracker.wrapStream(
            tickingStream(
              [
                { type: 'step-start', payload: {} }, // +150
                { type: 'text-delta', payload: { text: 'a' } }, // +250 first chunk of step 0
                stepFinish('tool-calls'), // +350
                { type: 'step-start', payload: {} }, // +450 opens step 1 and its inference
                { type: 'text-delta', payload: { text: 'b' } }, // +550 first chunk of step 1
                stepFinish('stop'), // +650
              ],
              100,
            ),
          ),
        );
        tracker.endGeneration();
        agentSpan.end();

        const inferences = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
        expect(inferences.map(span => span.startTime.getTime())).toEqual([t0 + 50, t0 + 450]);
        expect(inferences.map(ttftAttributeOf)).toEqual([200, 100]);
        expect(testExporter.getSpansByType(SpanType.MODEL_STEP).map(ttftAttributeOf)).toEqual([200, 100]);
        expect(ttftAttributeOf(testExporter.getSpansByType(SpanType.MODEL_GENERATION)[0])).toBe(200);
        expect(ttftAttributeOf(testExporter.getSpansByType(SpanType.AGENT_RUN)[0])).toBe(200);

        expect(ttftOf(SpanType.MODEL_INFERENCE)).toEqual([200, 100]);
        expect(ttftOf(SpanType.MODEL_STEP)).toEqual([200, 100]);
        expect(ttftOf(SpanType.MODEL_GENERATION)).toEqual([200]);
        expect(ttftOf(SpanType.AGENT_RUN)).toEqual([200]);
        // Time to first chunk counts from each span's own start, so it is never shorter.
        expect(testExporter.getSpansByType(SpanType.MODEL_STEP).map(clockOf)).toEqual([t0 + 250, t0 + 550]);
        expect(clockOf(testExporter.getSpansByType(SpanType.AGENT_RUN)[0])! - t0).toBe(250);
      });

      it('measures from the inference that streamed the first chunk, not one interrupted before it', async () => {
        const t0 = now;
        const { agentSpan, modelSpan } = startRun();
        const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });
        tracker.startStep();
        advance(50);
        tracker.startInference(); // +50, preempted before any chunk
        advance(50);
        tracker.interruptInference(); // +100
        advance(20);
        tracker.startInference(); // +120, the replacement request

        await consumeStream(
          tracker.wrapStream(
            tickingStream(
              [
                { type: 'step-start', payload: {} }, // +220
                { type: 'text-delta', payload: { text: 'a' } }, // +320 first chunk
                stepFinish('stop'), // +420
              ],
              100,
            ),
          ),
        );
        tracker.endGeneration();
        agentSpan.end();

        expect(testExporter.getSpansByType(SpanType.MODEL_INFERENCE).map(span => span.startTime.getTime())).toEqual([
          t0 + 50,
          t0 + 120,
        ]);
        for (const type of [SpanType.MODEL_STEP, SpanType.MODEL_GENERATION, SpanType.AGENT_RUN] as const) {
          expect(ttftAttributeOf(testExporter.getSpansByType(type)[0])).toBe(200);
          expect(ttftOf(type)).toEqual([200]);
        }
        expect(ttftOf(SpanType.MODEL_INFERENCE)).toEqual([undefined, 200]);
      });

      it('takes neither clock from a chunk the agent emits outside the model response', async () => {
        const { agentSpan, modelSpan } = startRun();
        const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });

        await consumeStream(
          tracker.wrapStream(
            tickingStream(
              [
                // A resumed leg reports a finished tool before any model call.
                {
                  type: 'tool-result',
                  from: 'AGENT',
                  payload: { toolCallId: 'c1', toolName: 'weather', result: { tempC: 21 } },
                },
              ],
              100,
            ),
          ),
        );
        tracker.endGeneration();
        agentSpan.end();

        const chain = [SpanType.MODEL_STEP, SpanType.MODEL_GENERATION, SpanType.AGENT_RUN];
        const events = testExporter.events.filter(event => chain.includes(event.exportedSpan.type));
        expect(new Set(events.map(event => event.exportedSpan.type))).toEqual(new Set(chain));
        for (const { exportedSpan } of events) {
          expect(exportedSpan.attributes).not.toHaveProperty('timeToFirstTokenMs');
          expect(exportedSpan.attributes).not.toHaveProperty('completionStartTime');
        }
      });

      it('keeps the first generation clock on the agent run across generations', async () => {
        const { agentSpan, modelSpan } = startRun();
        const stream = () =>
          tickingStream(
            [{ type: 'step-start', payload: {} }, { type: 'text-delta', payload: { text: 'a' } }, stepFinish('stop')],
            100,
          );
        const first = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });
        await consumeStream(first.wrapStream(stream())); // inference +100, chunk +200
        first.endGeneration();

        const secondSpan = agentSpan.createChildSpan({
          type: SpanType.MODEL_GENERATION,
          name: 'generation 2',
          attributes: { model: 'gpt-test', provider: 'test', streaming: true },
        });
        const second = new ModelSpanTracker(secondSpan, { agentRunSpan: agentSpan });
        await consumeStream(second.wrapStream(stream())); // inference +400, chunk +500
        second.endGeneration();
        agentSpan.end();

        expect(testExporter.getSpansByType(SpanType.MODEL_GENERATION).map(ttftAttributeOf)).toEqual([100, 100]);
        expect(ttftAttributeOf(testExporter.getSpansByType(SpanType.AGENT_RUN)[0])).toBe(100);
        expect(ttftOf(SpanType.AGENT_RUN)).toEqual([100]);
      });

      it('carries a value passed to endGeneration when a fresh tracker ends the generation', () => {
        const t0 = now;
        const { agentSpan, modelSpan } = startRun();
        advance(300);
        new ModelSpanTracker(modelSpan).endGeneration({
          attributes: { timeToFirstTokenMs: 150, completionStartTime: new Date(t0 + 250) },
        });
        agentSpan.end();

        expect(ttftOf(SpanType.MODEL_GENERATION)).toEqual([150]);
      });

      it('never writes to an agent run it was not given', async () => {
        const { agentSpan, modelSpan } = startRun();
        const tracker = new ModelSpanTracker(modelSpan);

        await consumeStream(
          tracker.wrapStream(
            tickingStream(
              [{ type: 'step-start', payload: {} }, { type: 'text-delta', payload: { text: 'a' } }, stepFinish('stop')],
              100,
            ),
          ),
        );
        tracker.endGeneration();
        agentSpan.end();

        expect(ttftOf(SpanType.MODEL_GENERATION)).toEqual([100]);
        const agentRun = testExporter.getSpansByType(SpanType.AGENT_RUN)[0]!;
        expect(agentRun.attributes).not.toHaveProperty('timeToFirstTokenMs');
        expect(agentRun).not.toHaveProperty('timeToFirstTokenMs');
      });

      it('exports none when no chunk streamed or the installed core has no inference spans', async () => {
        const run = async (chunks: Parameters<typeof tickingStream>[0]) => {
          const { agentSpan, modelSpan } = startRun();
          const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });
          await consumeStream(tracker.wrapStream(tickingStream(chunks, 100)));
          tracker.endGeneration();
          agentSpan.end();
        };
        await run([{ type: 'step-start', payload: {} }, stepFinish('stop')]);
        coreFeatures.delete('model-inference-span');
        // A chunk still sets the first-chunk clock; only the token time needs an inference span.
        await run([
          { type: 'step-start', payload: {} },
          { type: 'text-delta', payload: { text: 'a' } },
          stepFinish('stop'),
        ]);

        expect(testExporter.getSpansByType(SpanType.MODEL_INFERENCE)).toHaveLength(1);
        for (const type of [
          SpanType.MODEL_INFERENCE,
          SpanType.MODEL_STEP,
          SpanType.MODEL_GENERATION,
          SpanType.AGENT_RUN,
        ]) {
          for (const span of testExporter.getSpansByType(type)) {
            expect(span.attributes).not.toHaveProperty('timeToFirstTokenMs');
            expect(span).not.toHaveProperty('timeToFirstTokenMs');
          }
        }
        expect(testExporter.getSpansByType(SpanType.MODEL_STEP).map(clockOf)).toEqual([undefined, expect.any(Number)]);
      });

      it("never pairs a span's earlier chunk clock with a later step's token time", async () => {
        // A rebuilt generation saved before the number existed carries only the clock.
        const { agentSpan, modelSpan } = startRun();
        modelSpan.update({ attributes: { completionStartTime: new Date(now - 5_000) } });
        const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });
        await consumeStream(
          tracker.wrapStream(
            tickingStream(
              [{ type: 'step-start', payload: {} }, { type: 'text-delta', payload: { text: 'a' } }, stepFinish('stop')],
              100,
            ),
          ),
        );
        tracker.endGeneration();
        agentSpan.end();

        expect(ttftOf(SpanType.MODEL_STEP)).toEqual([100]);
        expect(ttftOf(SpanType.AGENT_RUN)).toEqual([100]);
        expect(ttftOf(SpanType.MODEL_GENERATION)).toEqual([undefined]);
      });

      it("keeps the inference's own values when it is interrupted after its first chunk", async () => {
        const { agentSpan, modelSpan } = startRun();
        const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });
        tracker.startStep();
        tracker.startInference();
        await consumeStream(
          tracker.wrapStream(
            tickingStream(
              [
                { type: 'step-start', payload: {} },
                { type: 'text-delta', payload: { text: 'a' } },
              ],
              100,
            ),
          ),
        );
        tracker.interruptInference();
        tracker.endGeneration();
        agentSpan.end();

        const [inference] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
        expect(inference?.attributes?.finishReason).toBe('interrupted');
        expect(inference?.timeToFirstTokenMs).toBe(200);
        expect(clockOf(inference)).toBe(now);
      });

      it("keeps the inference's own values when the generation fails after its first chunk", async () => {
        const { agentSpan, modelSpan } = startRun();
        const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });
        tracker.startStep();
        tracker.startInference();
        await consumeStream(
          tracker.wrapStream(
            tickingStream(
              [
                { type: 'step-start', payload: {} },
                { type: 'text-delta', payload: { text: 'a' } },
              ],
              100,
            ),
          ),
        );
        tracker.reportGenerationError({ error: new Error('provider closed the stream') });
        agentSpan.end();

        const [inference] = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
        expect(inference?.errorInfo?.message).toBe('provider closed the stream');
        expect(inference?.timeToFirstTokenMs).toBe(200);
        expect(clockOf(inference)).toBe(now);
        expect(ttftOf(SpanType.MODEL_GENERATION)).toEqual([200]);
      });

      it('gives a fallback attempt its own inference, model label and value', async () => {
        const { agentSpan, modelSpan } = startRun();
        const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });
        tracker.startStep();
        tracker.startInference({ request: {}, modelId: 'acme-large', provider: 'acme' });
        advance(500);
        tracker.failInference(new Error('acme-large is unavailable')); // +500 fails, no chunk
        tracker.startInference({ request: {}, modelId: 'globex-mini', provider: 'globex' }); // takes over
        await consumeStream(
          tracker.wrapStream(
            tickingStream(
              [{ type: 'step-start', payload: {} }, { type: 'text-delta', payload: { text: 'a' } }, stepFinish('stop')],
              100,
            ),
          ),
        );
        tracker.endGeneration();
        agentSpan.end();

        const inferences = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
        expect(
          inferences.map(span => [span.attributes?.model, span.errorInfo?.message, span.timeToFirstTokenMs]),
        ).toEqual([
          ['acme-large', 'acme-large is unavailable', undefined],
          ['globex-mini', undefined, 200],
        ]);
        expect(inferences[0]).toMatchObject({ outcome: 'error', stopReason: 'model_error' });
        expect(inferences[1]).toMatchObject({ outcome: 'success' });
        for (const type of [SpanType.MODEL_STEP, SpanType.MODEL_GENERATION, SpanType.AGENT_RUN]) {
          expect(ttftOf(type)).toEqual([200]);
        }
        expect(testExporter.getSpansByType(SpanType.MODEL_STEP)[0]?.attributes?.model).toBe('globex-mini');
      });

      it('closes an attempt its caller left open before the next model takes over', async () => {
        const { agentSpan, modelSpan } = startRun();
        const tracker = new ModelSpanTracker(modelSpan, { agentRunSpan: agentSpan });
        tracker.startStep();
        tracker.startInference({ request: {}, modelId: 'acme-large', provider: 'acme' });
        tracker.startInference({ request: {}, modelId: 'globex-mini', provider: 'globex' });
        await consumeStream(
          tracker.wrapStream(
            tickingStream(
              [{ type: 'step-start', payload: {} }, { type: 'text-delta', payload: { text: 'a' } }, stepFinish('stop')],
              100,
            ),
          ),
        );
        tracker.endGeneration();
        agentSpan.end();

        const inferences = testExporter.getSpansByType(SpanType.MODEL_INFERENCE);
        expect(inferences.map(span => [span.attributes?.model, span.errorInfo?.message])).toEqual([
          ['acme-large', 'Model call ended without a result before the next attempt started'],
          ['globex-mini', undefined],
        ]);
      });
    });
  });
});
