import { convertArrayToReadableStream, MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { describe, expect, it, vi } from 'vitest';
import { isProcessorWorkflow } from '../../processors';
import type { OutputProcessor, Processor } from '../../processors';
import { Agent } from '../agent';

function createModel(chunks: number) {
  return new MockLanguageModelV2({
    doStream: async () => ({
      warnings: [],
      stream: convertArrayToReadableStream([
        { type: 'stream-start', warnings: [] },
        { type: 'text-start', id: 'text' },
        ...Array.from({ length: chunks }, () => ({ type: 'text-delta' as const, id: 'text', delta: 'x' })),
        { type: 'text-end', id: 'text' },
        {
          type: 'finish',
          finishReason: 'stop',
          usage: { inputTokens: 1, outputTokens: chunks, totalTokens: chunks + 1 },
        },
      ]),
    }),
  });
}

function createProcessors(streamHooks: 'all' | 'one' | 'none') {
  const stream = vi.fn<NonNullable<Processor['processOutputStream']>>(async ({ part }) => part);
  const finals = Array.from({ length: 6 }, () =>
    vi.fn<NonNullable<Processor['processOutputResult']>>(({ messages }) => messages),
  );
  const outputProcessors: OutputProcessor[] = [
    ...(streamHooks === 'one' ? [{ id: 'stream', processOutputStream: stream }] : []),
    ...finals.map((processOutputResult, i) => ({
      id: `final-${i}`,
      processOutputResult,
      ...(streamHooks === 'all' ? { processOutputStream: stream } : {}),
    })),
  ];
  return { stream, finals, outputProcessors };
}

function createAgent(chunks: number, outputProcessors: OutputProcessor[]) {
  return new Agent({
    id: 'stream-execution',
    name: 'stream-execution',
    instructions: 'test',
    model: createModel(chunks),
    outputProcessors,
  });
}

describe('generated stream processor execution', () => {
  // Processors that have the same phases share one generated workflow.
  it.each([
    { chunks: 1, streamHooks: 'all' },
    { chunks: 100, streamHooks: 'all' },
    { chunks: 1, streamHooks: 'none' },
    { chunks: 100, streamHooks: 'none' },
  ] as const)('avoids workflow execution for $chunks deltas (stream hooks: $streamHooks)', async testCase => {
    const { chunks, streamHooks } = testCase;
    const { stream, finals, outputProcessors } = createProcessors(streamHooks);
    const agent = createAgent(chunks, outputProcessors);
    const processors = await agent.listResolvedOutputProcessors();
    expect(processors).toHaveLength(1);
    const workflow = processors[0]!;
    if (!isProcessorWorkflow(workflow)) throw new Error('Expected generated workflow');
    const createRun = vi.spyOn(workflow, 'createRun');
    const finalSteps = finals.map((_, i) => vi.spyOn(workflow.steps[`processor:final-${i}`]!, 'execute'));
    vi.spyOn(agent, 'listResolvedOutputProcessors').mockResolvedValue(processors);
    const output = await agent.stream('test');
    await output.consumeStream();
    expect(await output.text).toBe('x'.repeat(chunks));
    const readers = streamHooks === 'all' ? finals.length : 0;
    expect(stream.mock.calls.filter(([{ part }]) => part.type === 'text-delta')).toHaveLength(readers * chunks);
    expect(stream.mock.calls.filter(([{ part }]) => part.type === 'finish')).toHaveLength(readers);
    for (const final of finals) expect(final).toHaveBeenCalledTimes(1);
    for (const step of finalSteps) {
      const phases = step.mock.calls.map(([{ inputData }]) => inputData.phase);
      expect(phases.filter(phase => phase !== 'outputStream')).toEqual(['outputResult']);
      if (streamHooks === 'none') expect(phases).toEqual(['outputResult']);
    }
    // One run for the result phase, however many deltas streamed.
    expect(createRun).toHaveBeenCalledTimes(1);
    expect(createRun.mock.calls[0]![0]?.tracingPolicy).toBeUndefined();
  });

  // A generated workflow would run every processor in a phase that any of them has, so these stay separate.
  it.each([1, 100])('runs processors whose phases differ without a generated workflow (%i deltas)', async chunks => {
    const { stream, finals, outputProcessors } = createProcessors('one');
    const agent = createAgent(chunks, outputProcessors);
    const processors = await agent.listResolvedOutputProcessors();
    expect(processors.map(processor => processor.id)).toEqual(outputProcessors.map(processor => processor.id));
    expect(processors.some(isProcessorWorkflow)).toBe(false);
    const output = await agent.stream('test');
    await output.consumeStream();
    expect(await output.text).toBe('x'.repeat(chunks));
    expect(stream.mock.calls.filter(([{ part }]) => part.type === 'text-delta')).toHaveLength(chunks);
    expect(stream.mock.calls.filter(([{ part }]) => part.type === 'finish')).toHaveLength(1);
    for (const final of finals) expect(final).toHaveBeenCalledTimes(1);
  });
});
