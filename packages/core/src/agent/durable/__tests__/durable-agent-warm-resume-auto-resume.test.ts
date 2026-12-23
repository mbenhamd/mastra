import { convertArrayToReadableStream, MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';

import { EventEmitterPubSub } from '../../../events/event-emitter';
import { Mastra } from '../../../mastra';
import { MockMemory } from '../../../memory/mock';
import { InMemoryStore } from '../../../storage';
import { createTool } from '../../../tools';
import { Agent } from '../../agent';
import { createDurableAgent } from '../create-durable-agent';
import { createEventedAgent } from '../create-evented-agent';

type RunnerKind = 'durable' | 'evented' | 'native-default';

async function drainStream(stream: AsyncIterable<any>): Promise<any[]> {
  const chunks: any[] = [];
  for await (const chunk of stream) chunks.push(chunk);
  return chunks;
}

describe('durable warm resume preserves run autoResumeSuspendedTools setting', () => {
  it.each([
    ['durable', true, false],
    ['durable', false, true],
    ['evented', true, false],
    ['evented', false, true],
    ['native-default', true, false],
    ['native-default', false, true],
  ] as const)(
    '%s keeps run autoResumeSuspendedTools=%s (despite default=%s) across first warm resume, tool rebuild, and follow-up',
    async (kind: RunnerKind, defaultAutoResume: boolean, runAutoResume: boolean) => {
      const pubsub = new EventEmitterPubSub();
      const storage = new InMemoryStore();
      const memory = new MockMemory({ storage });
      const threadId = `warm-autoresume-${kind}-${defaultAutoResume}-${runAutoResume}`;
      const resourceId = 'warm-autoresume-user';
      await memory.createThread({ threadId, resourceId });

      const seenToolsByCall: Array<Record<string, any>> = [];
      let modelCall = 0;

      const askTool = createTool({
        id: 'ask_step',
        description: 'Ask user a question and suspend for the answer',
        inputSchema: z.object({ step: z.string() }),
        suspendSchema: z.object({ step: z.string() }),
        resumeSchema: z.object({ answer: z.string() }),
        outputSchema: z.object({ step: z.string(), answer: z.string() }),
        execute: async (input, context) => {
          const resumeData = context?.agent?.resumeData as { answer?: string } | undefined;
          if (!resumeData?.answer) {
            return context?.agent?.suspend({ step: input.step });
          }
          return { step: input.step, answer: resumeData.answer };
        },
      });

      const model = new MockLanguageModelV2({
        doStream: async ({ tools }: any) => {
          modelCall += 1;
          const toolMap: Record<string, any> = {};
          for (const t of tools ?? []) {
            if (t?.name) toolMap[t.name] = t;
          }
          seenToolsByCall.push(toolMap);

          if (modelCall === 1) {
            return {
              stream: convertArrayToReadableStream([
                { type: 'stream-start', warnings: [] },
                {
                  type: 'tool-call',
                  toolCallId: 'call-step-1',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'one' }),
                },
                {
                  type: 'finish',
                  finishReason: 'tool-calls',
                  usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                },
              ]),
            };
          }
          if (modelCall === 2) {
            return {
              stream: convertArrayToReadableStream([
                { type: 'stream-start', warnings: [] },
                {
                  type: 'tool-call',
                  toolCallId: 'call-step-2',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'two' }),
                },
                {
                  type: 'finish',
                  finishReason: 'tool-calls',
                  usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                },
              ]),
            };
          }
          return {
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              { type: 'text-start', id: 't3' },
              { type: 'text-delta', id: 't3', delta: 'FOLLOWUP_CONSUMED' },
              { type: 'text-end', id: 't3' },
              { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
            ]),
          };
        },
      });

      const baseAgent = new Agent({
        id: `warm-autoresume-agent-${kind}-${defaultAutoResume}-${runAutoResume}`,
        name: 'Warm AutoResume Agent',
        instructions: 'Ask two questions in sequence.',
        model,
        memory,
        tools: { ask_step: askTool },
        defaultOptions: { autoResumeSuspendedTools: defaultAutoResume },
        ...(kind === 'native-default' ? { durable: { executionEngine: 'default' as const } } : {}),
      });

      const agent: any =
        kind === 'native-default'
          ? baseAgent
          : kind === 'durable'
            ? createDurableAgent({ agent: baseAgent, pubsub })
            : createEventedAgent({ agent: baseAgent, pubsub });

      const mastra = new Mastra({
        agents: { a: agent },
        storage,
        pubsub,
        logger: false,
      });

      try {
        if (kind === 'evented') {
          await mastra.startWorkers();
        }
        const registered: any = mastra.getAgent('a');

        // Start via generate() with an explicit run-level override opposite to defaultOptions.
        const gen = await registered.generate('Start two-step flow', {
          memory: { thread: threadId, resource: resourceId },
          maxSteps: 5,
          autoResumeSuspendedTools: runAutoResume,
        });
        expect(gen.finishReason).toBe('suspended');
        const runId = gen.runId as string;

        // First warm resume omits autoResumeSuspendedTools; it must keep the run's original setting.
        const resumed = await registered.resumeStream(
          { answer: 'first-answer' },
          {
            runId,
            toolCallId: 'call-step-1',
            memory: { thread: threadId, resource: resourceId },
          },
        );
        const resumedOutput = resumed.output ?? resumed;
        const resumedChunks = await drainStream(resumedOutput.fullStream);
        resumed.cleanup?.();
        expect(resumedChunks.some(c => c.type === 'tool-call-suspended')).toBe(true);

        // Verify the rebuilt tool schema passed to model call 2 reflects runAutoResume, not defaultAutoResume.
        expect(seenToolsByCall.length).toBeGreaterThanOrEqual(2);
        const step2SchemaProps = seenToolsByCall[1]?.ask_step?.inputSchema?.properties ?? {};
        expect('suspendedToolCallId' in step2SchemaProps).toBe(runAutoResume);

        // Send a follow-up message on the thread while step 2 is suspended.
        const send = registered.sendMessage('Here is my answer to step two', {
          resourceId,
          threadId,
        });
        await send.accepted;

        if (runAutoResume) {
          // Run setting is true -> follow-up must wake/continue the thread and reach model call 3.
          await vi.waitFor(
            () => {
              expect(modelCall).toBe(3);
            },
            { timeout: 10_000 },
          );
        } else {
          // Run setting is false -> parked suspension must NOT be auto-resumed by the follow-up.
          await new Promise(resolve => setTimeout(resolve, 150));
          expect(modelCall).toBe(2);
          const wfStore = (await storage.getStore('workflows'))!;
          const snap = await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId });
          expect(snap?.status).toBe('suspended');
        }
      } finally {
        await mastra.shutdown().catch(() => {});
        await pubsub.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each([
    ['default', false, true, false],
    ['default', true, false, true],
    ['evented', false, true, false],
    ['evented', true, false, true],
  ] as const)(
    'native-%s returning warm host A keeps host B override (%s -> %s -> omitted keeps %s) on tool schema and persisted suspension',
    async (executionEngine, defaultAutoResume, initialAutoResume, overrideAutoResume) => {
      const storage = new InMemoryStore();
      const pubsubA = new EventEmitterPubSub();
      const pubsubB = new EventEmitterPubSub();
      const agentId = `warm-aba-${executionEngine}-${initialAutoResume}-${overrideAutoResume}`;

      const seenToolsByCall: Array<Record<string, any>> = [];
      let modelCall = 0;

      const askTool = createTool({
        id: 'ask_step',
        description: 'Ask user a question and suspend for the answer',
        inputSchema: z.object({ step: z.string() }),
        suspendSchema: z.object({ step: z.string() }),
        resumeSchema: z.object({ answer: z.string() }),
        outputSchema: z.object({ step: z.string(), answer: z.string() }),
        execute: async (input, context) => {
          const resumeData = context?.agent?.resumeData as { answer?: string } | undefined;
          if (!resumeData?.answer) {
            return context?.agent?.suspend({ step: input.step });
          }
          return { step: input.step, answer: resumeData.answer };
        },
      });

      const makeModel = () =>
        new MockLanguageModelV2({
          doStream: async ({ tools }: any) => {
            modelCall += 1;
            const toolMap: Record<string, any> = {};
            for (const t of tools ?? []) {
              if (t?.name) toolMap[t.name] = t;
            }
            seenToolsByCall.push(toolMap);
            return {
              stream: convertArrayToReadableStream([
                { type: 'stream-start', warnings: [] },
                {
                  type: 'tool-call',
                  toolCallId: `call-step-${modelCall}`,
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: `step-${modelCall}` }),
                },
                {
                  type: 'finish',
                  finishReason: 'tool-calls',
                  usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                },
              ]),
            };
          },
        });

      const makeHost = (pubsub: EventEmitterPubSub) => {
        const agent = new Agent({
          id: agentId,
          name: 'Warm ABA Agent',
          instructions: 'Ask questions in sequence.',
          model: makeModel(),
          tools: { ask_step: askTool },
          defaultOptions: { autoResumeSuspendedTools: defaultAutoResume },
          durable: { executionEngine },
        });
        return new Mastra({ agents: { a: agent }, storage, pubsub, logger: false });
      };

      const mastraA = makeHost(pubsubA);
      const mastraB = makeHost(pubsubB);

      try {
        if (executionEngine === 'evented') {
          await mastraA.startWorkers();
          await mastraB.startWorkers();
        }
        const agentA = mastraA.getAgent('a');
        const agentB = mastraB.getAgent('a');

        // 1. Host A starts with initialAutoResume and suspends on call-step-1.
        const gen1 = await agentA.generate('Start three-step flow', {
          maxSteps: 5,
          autoResumeSuspendedTools: initialAutoResume,
        });
        expect(gen1.finishReason).toBe('suspended');
        const runId = gen1.runId as string;

        // 2. Host B resumes call-step-1 with overrideAutoResume and suspends on call-step-2.
        const res2 = await agentB.resumeGenerate(
          { answer: 'answer-1' },
          {
            runId,
            toolCallId: 'call-step-1',
            autoResumeSuspendedTools: overrideAutoResume,
          },
        );
        expect(res2.finishReason).toBe('suspended');

        // 3. Returning warm Host A resumes call-step-2 WITHOUT specifying autoResumeSuspendedTools.
        // It must read Host B's newer persisted suspension setting instead of its own stale warm entry.
        const res3 = await agentA.resumeGenerate(
          { answer: 'answer-2' },
          {
            runId,
            toolCallId: 'call-step-2',
          },
        );
        expect(res3.finishReason).toBe('suspended');

        expect(seenToolsByCall).toHaveLength(3);
        const step3SchemaProps = seenToolsByCall[2]?.ask_step?.inputSchema?.properties ?? {};
        expect('suspendedToolCallId' in step3SchemaProps).toBe(overrideAutoResume);

        const wfStore = (await storage.getStore('workflows'))!;
        const snap = await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId });
        const serializedSnap = JSON.stringify(snap);
        expect(serializedSnap).toContain(`"__autoResumeSuspendedTools":${overrideAutoResume}`);
        expect(serializedSnap).not.toContain(`"__autoResumeSuspendedTools":${initialAutoResume}`);
      } finally {
        await mastraA.shutdown().catch(() => {});
        await mastraB.shutdown().catch(() => {});
        await pubsubA.close().catch(() => {});
        await pubsubB.close().catch(() => {});
      }
    },
    20_000,
  );
});
