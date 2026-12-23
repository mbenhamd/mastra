/**
 * A guard processor runs inside a run that holds its thread, and calls its own detection agent with that run's request
 * context. The reserved IDs in there name the held thread, so the detection call must not take its turn on it: it would
 * wait for the run that waits for it.
 */
import { convertArrayToReadableStream, MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { MockMemory } from '../../memory/mock';
import {
  LanguageDetector,
  ModerationProcessor,
  PIIDetector,
  PromptInjectionDetector,
  SystemPromptScrubber,
} from '../../processors';
import { MASTRA_RESOURCE_ID_KEY, MASTRA_THREAD_ID_KEY, RequestContext } from '../../request-context';
import { Agent } from '../agent';
import { agentThreadStreamRuntime } from '../thread-stream-runtime';

const usage = { inputTokens: 1, outputTokens: 1, totalTokens: 2 };
const threadId = 'guarded-thread';
const resourceId = 'guarded-user';

function answering(text: string) {
  return new MockLanguageModelV2({
    doGenerate: async () => ({
      content: [{ type: 'text', text }],
      finishReason: 'stop',
      usage,
      warnings: [],
    }),
    doStream: async () => ({
      stream: convertArrayToReadableStream([
        { type: 'stream-start', warnings: [] },
        { type: 'text-start', id: 't' },
        { type: 'text-delta', id: 't', delta: text },
        { type: 'text-end', id: 't' },
        { type: 'finish', finishReason: 'stop', usage },
      ]),
    }),
  });
}

const guards = {
  ModerationProcessor: (model: MockLanguageModelV2) => ({
    inputProcessors: [new ModerationProcessor({ model, errorStrategy: 'strict' })],
  }),
  PIIDetector: (model: MockLanguageModelV2) => ({
    inputProcessors: [new PIIDetector({ model, errorStrategy: 'strict' })],
  }),
  LanguageDetector: (model: MockLanguageModelV2) => ({
    inputProcessors: [new LanguageDetector({ model, targetLanguages: ['English'], errorStrategy: 'strict' })],
  }),
  PromptInjectionDetector: (model: MockLanguageModelV2) => ({
    inputProcessors: [new PromptInjectionDetector({ model, errorStrategy: 'strict' })],
  }),
  SystemPromptScrubber: (model: MockLanguageModelV2) => ({
    outputProcessors: [new SystemPromptScrubber({ model, errorStrategy: 'strict' })],
  }),
};
const verdicts: Record<keyof typeof guards, unknown> = {
  ModerationProcessor: { category_scores: null, reason: null },
  PIIDetector: { categories: null, detections: null, redacted_content: null },
  LanguageDetector: { iso_code: 'en', confidence: 0.99, translated_text: null },
  PromptInjectionDetector: { categories: null, reason: null, rewritten_content: null },
  SystemPromptScrubber: { detections: null, reason: null, redacted_content: null },
};

describe('a guard processor on a thread-bound run', () => {
  afterEach(() => {
    agentThreadStreamRuntime.resetForTests();
  });

  for (const name of Object.keys(guards) as (keyof typeof guards)[]) {
    it.each(['generate', 'stream'] as const)(`${name} does not block %s() on the run's own thread`, async method => {
      const detection = answering(JSON.stringify(verdicts[name]));
      // Without a Mastra instance both agents run their threads on the default pubsub, so the detection call would see
      // the thread its guard's run holds.
      const agent = new Agent({
        id: 'guarded-agent',
        name: 'guarded-agent',
        instructions: 'Answer.',
        model: answering('This is the answer to the question.'),
        memory: new MockMemory(),
        ...guards[name](detection),
      });
      const requestContext = new RequestContext();
      requestContext.set(MASTRA_THREAD_ID_KEY, threadId);
      requestContext.set(MASTRA_RESOURCE_ID_KEY, resourceId);

      const run = async () => {
        const question = 'What is the answer to this question?';
        if (method === 'generate') return (await agent.generate(question, { requestContext })).text;
        return (await agent.stream(question, { requestContext })).text;
      };
      const answered = vi.fn();
      void run().then(answered, answered);
      await vi.waitFor(() => expect(answered).toHaveBeenCalled(), { timeout: 5_000 });

      expect(answered).toHaveBeenCalledWith('This is the answer to the question.');
      expect(detection.doGenerateCalls.length + detection.doStreamCalls.length).toBeGreaterThan(0);
      // The guarded run itself still used the thread the context named.
      expect(requestContext.get(MASTRA_THREAD_ID_KEY)).toBe(threadId);
      expect((await (await agent.getMemory())!.recall({ threadId, resourceId })).messages.length).toBeGreaterThan(0);
    });
  }
});
