import { convertArrayToReadableStream, MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';

import { EventEmitterPubSub } from '../../../events/event-emitter';
import { Mastra } from '../../../mastra';
import { MockMemory } from '../../../memory/mock';
import { InMemoryStore } from '../../../storage';
import { createTool } from '../../../tools';
import { Agent } from '../../agent';
import { agentThreadStreamRuntime } from '../../thread-stream-runtime';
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

  it.each([
    ['durable', true, false, false],
    ['durable', false, true, false],
    ['evented', true, false, false],
    ['evented', false, true, false],
    ['native-default', true, false, false],
    ['native-default', false, true, false],
    ['native-evented', true, false, false],
    ['native-evented', false, true, false],
    ['durable', true, false, true],
    ['durable', false, true, true],
    ['evented', true, false, true],
    ['evented', false, true, true],
    ['native-default', true, false, true],
    ['native-default', false, true, true],
    ['native-evented', true, false, true],
    ['native-evented', false, true, true],
  ] as const)(
    '%s keeps same-process parallel sibling resume override (%s -> %s, rejectedRetry=%s) when first sibling finishes without re-suspending',
    async (kind, initialAutoResume, overrideAutoResume, withRejectedRetry) => {
      const pubsub = new EventEmitterPubSub();
      const storage = new InMemoryStore();
      const memory = new MockMemory({ storage });
      const threadId = `warm-sibling-override-${kind}-${initialAutoResume}-${overrideAutoResume}-${withRejectedRetry}`;
      const resourceId = 'warm-sibling-override-user';
      await memory.createThread({ threadId, resourceId });

      const seenToolsByCall: Array<Record<string, any>> = [];
      let modelCall = 0;

      // Omit suspendSchema so both sibling tool calls suspend in parallel (toolCallConcurrency > 1).
      const askTool = createTool({
        id: 'ask_step',
        description: 'Ask user a question and suspend for the answer',
        inputSchema: z.object({ step: z.string() }),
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
            // Emit two parallel tool calls that both suspend simultaneously.
            return {
              stream: convertArrayToReadableStream([
                { type: 'stream-start', warnings: [] },
                {
                  type: 'tool-call',
                  toolCallId: 'call-q1',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q1' }),
                },
                {
                  type: 'tool-call',
                  toolCallId: 'call-q2',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q2' }),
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
                  toolCallId: 'call-q3',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q3' }),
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
        id: `warm-sibling-agent-${kind}-${initialAutoResume}-${overrideAutoResume}-${withRejectedRetry}`,
        name: 'Warm Sibling Agent',
        instructions: 'Ask two parallel questions then a third.',
        model,
        memory,
        tools: { ask_step: askTool },
        defaultOptions: { autoResumeSuspendedTools: initialAutoResume },
        ...(kind === 'native-default'
          ? { durable: { executionEngine: 'default' as const } }
          : kind === 'native-evented'
            ? { durable: { executionEngine: 'evented' as const } }
            : {}),
      });

      const agent: any =
        kind === 'native-default' || kind === 'native-evented'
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
        if (kind === 'evented' || kind === 'native-evented') {
          await mastra.startWorkers();
        }
        const registered: any = mastra.getAgent('a');

        const gen = await registered.generate('Ask two questions', {
          memory: { thread: threadId, resource: resourceId },
          maxSteps: 5,
          autoResumeSuspendedTools: initialAutoResume,
        });
        expect(gen.finishReason).toBe('suspended');
        const runId = gen.runId as string;

        const wfStore = (await storage.getStore('workflows'))!;
        const readLabels = async () =>
          Object.keys(
            (await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId }))?.resumeLabels ?? {},
          ).sort();
        expect(await readLabels()).toEqual(['call-q1', 'call-q2']);

        // Answer Q1 with an explicit override; Q1 finishes without re-suspending while Q2 stays suspended.
        const res1 = await registered.resumeStream(
          { answer: 'a1' },
          {
            runId,
            toolCallId: 'call-q1',
            memory: { thread: threadId, resource: resourceId },
            autoResumeSuspendedTools: overrideAutoResume,
          },
        );
        const res1Chunks = await drainStream((res1.output ?? res1).fullStream);
        expect(res1Chunks.filter(c => c.type === 'error')).toEqual([]);
        await vi.waitFor(async () => expect(await readLabels()).toEqual(['call-q2']), { timeout: 10_000 });

        if (withRejectedRetry) {
          // A rejected Q2 attempt advances the claim generation without modifying the parked sibling;
          // Q1's override must remain intact for the valid retry.
          await expect(
            registered.resumeGenerate(
              { answer: 123 as any },
              {
                runId,
                toolCallId: 'call-q2',
                memory: { thread: threadId, resource: resourceId },
              },
            ),
          ).rejects.toThrow();
          expect(await readLabels()).toEqual(['call-q2']);
        }

        // Answer Q2 omitting autoResumeSuspendedTools; must preserve Q1's override rather than Q2's older snapshot value.
        const res2 = await registered.resumeGenerate(
          { answer: 'a2' },
          {
            runId,
            toolCallId: 'call-q2',
            memory: { thread: threadId, resource: resourceId },
          },
        );
        expect(res2.finishReason).toBe('suspended');

        expect(seenToolsByCall.length).toBeGreaterThanOrEqual(2);
        const step2SchemaProps = seenToolsByCall[1]?.ask_step?.inputSchema?.properties ?? {};
        expect('suspendedToolCallId' in step2SchemaProps).toBe(overrideAutoResume);

        const snap = await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId });
        const serializedSnap = JSON.stringify(snap);
        expect(serializedSnap).toContain(`"__autoResumeSuspendedTools":${overrideAutoResume}`);
      } finally {
        await mastra.shutdown().catch(() => {});
        await pubsub.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each([
    ['durable', true, false],
    ['durable', false, true],
    ['evented', true, false],
    ['evented', false, true],
    ['native-default', true, false],
    ['native-default', false, true],
    ['native-evented', true, false],
    ['native-evented', false, true],
  ] as const)(
    '%s keeps sibling override (%s -> %s) when Q1 re-suspends with override, finishes omitted, and Q2 resumes omitted',
    async (kind, initialAutoResume, overrideAutoResume) => {
      const pubsub = new EventEmitterPubSub();
      const storage = new InMemoryStore();
      const memory = new MockMemory({ storage });
      const threadId = `warm-sibling-resuspend-${kind}-${initialAutoResume}-${overrideAutoResume}`;
      const resourceId = 'warm-sibling-resuspend-user';
      await memory.createThread({ threadId, resourceId });

      const seenToolsByCall: Array<Record<string, any>> = [];
      let modelCall = 0;

      // Omit suspendSchema so both sibling tool calls suspend in parallel (toolCallConcurrency > 1).
      const askTool = createTool({
        id: 'ask_step',
        description: 'Ask user a question and optionally request clarification before completing',
        inputSchema: z.object({ step: z.string() }),
        resumeSchema: z.object({ answer: z.string() }),
        outputSchema: z.object({ step: z.string(), answer: z.string() }),
        execute: async (input, context) => {
          const resumeData = context?.agent?.resumeData as { answer?: string } | undefined;
          if (!resumeData?.answer) {
            return context?.agent?.suspend({ step: input.step, stage: 'initial' });
          }
          if (resumeData.answer === 'clarify') {
            return context?.agent?.suspend({ step: input.step, stage: 'clarify' });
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
                  toolCallId: 'call-q1',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q1' }),
                },
                {
                  type: 'tool-call',
                  toolCallId: 'call-q2',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q2' }),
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
              {
                type: 'tool-call',
                toolCallId: 'call-q3',
                toolName: 'ask_step',
                input: JSON.stringify({ step: 'q3' }),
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

      const baseAgent = new Agent({
        id: `warm-sibling-resuspend-agent-${kind}-${initialAutoResume}-${overrideAutoResume}`,
        name: 'Warm Sibling Resuspend Agent',
        instructions: 'Ask two parallel questions then a third.',
        model,
        memory,
        tools: { ask_step: askTool },
        defaultOptions: { autoResumeSuspendedTools: initialAutoResume },
        ...(kind === 'native-default'
          ? { durable: { executionEngine: 'default' as const } }
          : kind === 'native-evented'
            ? { durable: { executionEngine: 'evented' as const } }
            : {}),
      });

      const agent: any =
        kind === 'native-default' || kind === 'native-evented'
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
        if (kind === 'evented' || kind === 'native-evented') {
          await mastra.startWorkers();
        }
        const registered: any = mastra.getAgent('a');

        const gen = await registered.generate('Ask two questions', {
          memory: { thread: threadId, resource: resourceId },
          maxSteps: 5,
          autoResumeSuspendedTools: initialAutoResume,
        });
        expect(gen.finishReason).toBe('suspended');
        const runId = gen.runId as string;

        const wfStore = (await storage.getStore('workflows'))!;
        const readLabels = async () =>
          Object.keys(
            (await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId }))?.resumeLabels ?? {},
          ).sort();
        expect(await readLabels()).toEqual(['call-q1', 'call-q2']);

        // 1. Resume Q1 with overrideAutoResume; Q1 suspends again for clarification, persisting overrideAutoResume.
        const resClarify = await registered.resumeStream(
          { answer: 'clarify' },
          {
            runId,
            toolCallId: 'call-q1',
            memory: { thread: threadId, resource: resourceId },
            autoResumeSuspendedTools: overrideAutoResume,
          },
        );
        const clarifyChunks = await drainStream((resClarify.output ?? resClarify).fullStream);
        expect(clarifyChunks.filter(c => c.type === 'error')).toEqual([]);
        await vi.waitFor(async () => expect(await readLabels()).toEqual(['call-q1', 'call-q2']), { timeout: 10_000 });

        // 2. Finish Q1 omitting autoResumeSuspendedTools; Q2 stays parked with its older initialAutoResume.
        const resFinishQ1 = await registered.resumeStream(
          { answer: 'final-a1' },
          {
            runId,
            toolCallId: 'call-q1',
            memory: { thread: threadId, resource: resourceId },
          },
        );
        const finishQ1Chunks = await drainStream((resFinishQ1.output ?? resFinishQ1).fullStream);
        expect(finishQ1Chunks.filter(c => c.type === 'error')).toEqual([]);
        await vi.waitFor(async () => expect(await readLabels()).toEqual(['call-q2']), { timeout: 10_000 });

        // 3. Resume Q2 omitting autoResumeSuspendedTools; must still keep Q1's overrideAutoResume.
        const resQ2 = await registered.resumeGenerate(
          { answer: 'a2' },
          {
            runId,
            toolCallId: 'call-q2',
            memory: { thread: threadId, resource: resourceId },
          },
        );
        expect(resQ2.finishReason).toBe('suspended');

        expect(seenToolsByCall.length).toBeGreaterThanOrEqual(2);
        const step2SchemaProps = seenToolsByCall[1]?.ask_step?.inputSchema?.properties ?? {};
        expect('suspendedToolCallId' in step2SchemaProps).toBe(overrideAutoResume);

        const snap = await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId });
        const serializedSnap = JSON.stringify(snap);
        expect(serializedSnap).toContain(`"__autoResumeSuspendedTools":${overrideAutoResume}`);
      } finally {
        await mastra.shutdown().catch(() => {});
        await pubsub.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each([
    ['default', true, false, true],
    ['default', false, true, true],
    ['evented', true, false, true],
    ['evented', false, true, true],
    ['default', true, false, false],
    ['default', false, true, false],
    ['evented', true, false, false],
    ['evented', false, true, false],
  ] as const)(
    'native-%s returning warm host A drops its own earlier resume override (%s) once host B overrides (%s) (fenced=%s)',
    async (executionEngine, overrideA, overrideB, fenced) => {
      const storage = new InMemoryStore();
      if (!fenced) {
        const wfStore = (await storage.getStore('workflows')) as any;
        wfStore.supportsRunFencing = () => false;
      }
      const pubsubA = new EventEmitterPubSub();
      const pubsubB = new EventEmitterPubSub();
      const agentId = `warm-aaba-${executionEngine}-${overrideA}-${overrideB}-${fenced}`;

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
          name: 'Warm AABA Agent',
          instructions: 'Ask questions in sequence.',
          model: makeModel(),
          tools: { ask_step: askTool },
          defaultOptions: { autoResumeSuspendedTools: overrideA },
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

        const gen1 = await agentA.generate('Start four-step flow', {
          maxSteps: 5,
          autoResumeSuspendedTools: overrideA,
        });
        expect(gen1.finishReason).toBe('suspended');
        const runId = gen1.runId as string;

        // Host A explicitly overrides on resume #1 (sets warm entry.autoResumeSuspendedTools = overrideA).
        const resA1 = await agentA.resumeGenerate(
          { answer: 'answer-1' },
          {
            runId,
            toolCallId: 'call-step-1',
            autoResumeSuspendedTools: overrideA,
          },
        );
        expect(resA1.finishReason).toBe('suspended');

        // Host B overrides to overrideB on resume #2.
        const resB2 = await agentB.resumeGenerate(
          { answer: 'answer-2' },
          {
            runId,
            toolCallId: 'call-step-2',
            autoResumeSuspendedTools: overrideB,
          },
        );
        expect(resB2.finishReason).toBe('suspended');

        // Returning Host A resumes #3 omitting autoResumeSuspendedTools; must drop its stale overrideA and keep overrideB.
        const resA3 = await agentA.resumeGenerate(
          { answer: 'answer-3' },
          {
            runId,
            toolCallId: 'call-step-3',
          },
        );
        expect(resA3.finishReason).toBe('suspended');

        expect(seenToolsByCall).toHaveLength(4);
        const step4SchemaProps = seenToolsByCall[3]?.ask_step?.inputSchema?.properties ?? {};
        expect('suspendedToolCallId' in step4SchemaProps).toBe(overrideB);

        const wfStore = (await storage.getStore('workflows'))!;
        const snap = await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId });
        const serializedSnap = JSON.stringify(snap);
        expect(serializedSnap).toContain(`"__autoResumeSuspendedTools":${overrideB}`);
        expect(serializedSnap).not.toContain(`"__autoResumeSuspendedTools":${overrideA}`);
      } finally {
        await mastraA.shutdown().catch(() => {});
        await mastraB.shutdown().catch(() => {});
        await pubsubA.close().catch(() => {});
        await pubsubB.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each([
    ['default', false, true],
    ['default', true, false],
    ['evented', false, true],
    ['evented', true, false],
  ] as const)(
    'native-%s returning warm host A does not resurrect stale override (%s) after Q1 re-suspends on A and host B finishes Q1 with %s',
    async (executionEngine, initialAndB, overrideA) => {
      const storage = new InMemoryStore();
      const pubsubA = new EventEmitterPubSub();
      const pubsubB = new EventEmitterPubSub();
      const agentId = `warm-2sib-resusp-aba-${executionEngine}-${initialAndB}-${overrideA}`;

      const seenToolsByCall: Array<Record<string, any>> = [];
      let modelCall = 0;

      const askTool = createTool({
        id: 'ask_step',
        description: 'Ask a question with optional clarification',
        inputSchema: z.object({ step: z.string() }),
        resumeSchema: z.object({ answer: z.string() }),
        outputSchema: z.object({ step: z.string(), answer: z.string() }),
        execute: async (input, context) => {
          const resumeData = context?.agent?.resumeData as { answer?: string } | undefined;
          if (!resumeData?.answer) return context?.agent?.suspend({ step: input.step, stage: 'initial' });
          if (resumeData.answer === 'clarify') return context?.agent?.suspend({ step: input.step, stage: 'clarify' });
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
            if (modelCall === 1) {
              return {
                stream: convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  {
                    type: 'tool-call',
                    toolCallId: 'call-q1',
                    toolName: 'ask_step',
                    input: JSON.stringify({ step: 'q1' }),
                  },
                  {
                    type: 'tool-call',
                    toolCallId: 'call-q2',
                    toolName: 'ask_step',
                    input: JSON.stringify({ step: 'q2' }),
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
                {
                  type: 'tool-call',
                  toolCallId: 'call-q3',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q3' }),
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
          name: 'Warm 2Sib Resuspend ABA',
          instructions: 'Ask parallel questions.',
          model: makeModel(),
          tools: { ask_step: askTool },
          defaultOptions: { autoResumeSuspendedTools: overrideA },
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
        const wfStore = (await storage.getStore('workflows'))!;
        const readLabels = async (runId: string) =>
          Object.keys(
            (await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId }))?.resumeLabels ?? {},
          ).sort();

        const gen = await agentA.generate('Ask two questions', {
          maxSteps: 5,
          autoResumeSuspendedTools: initialAndB,
        });
        expect(gen.finishReason).toBe('suspended');
        const runId = gen.runId as string;
        expect(await readLabels(runId)).toEqual(['call-q1', 'call-q2']);

        // Host A resumes Q1 with overrideA and Q1 re-suspends (must NOT leave { Q2 } committed on A).
        const resA = await agentA.resumeStream(
          { answer: 'clarify' },
          { runId, toolCallId: 'call-q1', autoResumeSuspendedTools: overrideA },
        );
        await drainStream(resA.fullStream);
        await vi.waitFor(async () => expect(await readLabels(runId)).toEqual(['call-q1', 'call-q2']), {
          timeout: 10_000,
        });

        // Host B completes Q1 with initialAndB, leaving only Q2 parked.
        const resB = await agentB.resumeStream(
          { answer: 'b-done' },
          { runId, toolCallId: 'call-q1', autoResumeSuspendedTools: initialAndB },
        );
        await drainStream(resB.fullStream);
        await vi.waitFor(async () => expect(await readLabels(runId)).toEqual(['call-q2']), { timeout: 10_000 });

        // Returning warm Host A resumes Q2 omitted; must use initialAndB, NOT stale overrideA.
        const resA2 = await agentA.resumeGenerate({ answer: 'a-q2' }, { runId, toolCallId: 'call-q2' });
        expect(resA2.finishReason).toBe('suspended');
        const step2SchemaProps = seenToolsByCall[1]?.ask_step?.inputSchema?.properties ?? {};
        expect('suspendedToolCallId' in step2SchemaProps).toBe(initialAndB);
      } finally {
        await mastraA.shutdown().catch(() => {});
        await mastraB.shutdown().catch(() => {});
        await pubsubA.close().catch(() => {});
        await pubsubB.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each([
    ['default', false, true],
    ['default', true, false],
    ['evented', false, true],
    ['evented', true, false],
  ] as const)(
    'native-%s returning warm host A does not resurrect stale override (%s) across 3 parallel siblings when host B resolves Q2 with %s',
    async (executionEngine, initialAndB, overrideA) => {
      const storage = new InMemoryStore();
      const pubsubA = new EventEmitterPubSub();
      const pubsubB = new EventEmitterPubSub();
      const agentId = `warm-3sib-aba-${executionEngine}-${initialAndB}-${overrideA}`;

      const seenToolsByCall: Array<Record<string, any>> = [];
      let modelCall = 0;

      const askTool = createTool({
        id: 'ask_step',
        description: 'Ask a question',
        inputSchema: z.object({ step: z.string() }),
        resumeSchema: z.object({ answer: z.string() }),
        outputSchema: z.object({ step: z.string(), answer: z.string() }),
        execute: async (input, context) => {
          const resumeData = context?.agent?.resumeData as { answer?: string } | undefined;
          if (!resumeData?.answer) return context?.agent?.suspend({ step: input.step });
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
            if (modelCall === 1) {
              return {
                stream: convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  {
                    type: 'tool-call',
                    toolCallId: 'call-q1',
                    toolName: 'ask_step',
                    input: JSON.stringify({ step: 'q1' }),
                  },
                  {
                    type: 'tool-call',
                    toolCallId: 'call-q2',
                    toolName: 'ask_step',
                    input: JSON.stringify({ step: 'q2' }),
                  },
                  {
                    type: 'tool-call',
                    toolCallId: 'call-q3',
                    toolName: 'ask_step',
                    input: JSON.stringify({ step: 'q3' }),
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
                {
                  type: 'tool-call',
                  toolCallId: 'call-q4',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q4' }),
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
          name: 'Warm 3Sib ABA',
          instructions: 'Ask three parallel questions.',
          model: makeModel(),
          tools: { ask_step: askTool },
          defaultOptions: { autoResumeSuspendedTools: overrideA },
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
        const wfStore = (await storage.getStore('workflows'))!;
        const readLabels = async (runId: string) =>
          Object.keys(
            (await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId }))?.resumeLabels ?? {},
          ).sort();

        const gen = await agentA.generate('Ask three questions', {
          maxSteps: 5,
          autoResumeSuspendedTools: initialAndB,
        });
        expect(gen.finishReason).toBe('suspended');
        const runId = gen.runId as string;
        expect(await readLabels(runId)).toEqual(['call-q1', 'call-q2', 'call-q3']);

        // Host A finishes Q1 with overrideA, recording pending siblings { Q2, Q3 }.
        const resA1 = await agentA.resumeStream(
          { answer: 'a1' },
          { runId, toolCallId: 'call-q1', autoResumeSuspendedTools: overrideA },
        );
        await drainStream(resA1.fullStream);
        await vi.waitFor(async () => expect(await readLabels(runId)).toEqual(['call-q2', 'call-q3']), {
          timeout: 10_000,
        });

        // Host B finishes Q2 with initialAndB, leaving only { Q3 } (strict subset of { Q2, Q3 }).
        const resB2 = await agentB.resumeStream(
          { answer: 'b2' },
          { runId, toolCallId: 'call-q2', autoResumeSuspendedTools: initialAndB },
        );
        await drainStream(resB2.fullStream);
        await vi.waitFor(async () => expect(await readLabels(runId)).toEqual(['call-q3']), { timeout: 10_000 });

        // Returning warm Host A resumes Q3 omitted; exact set mismatch must prevent resurrecting stale overrideA.
        const resA3 = await agentA.resumeGenerate({ answer: 'a3' }, { runId, toolCallId: 'call-q3' });
        expect(resA3.finishReason).toBe('suspended');
        const step2SchemaProps = seenToolsByCall[1]?.ask_step?.inputSchema?.properties ?? {};
        expect('suspendedToolCallId' in step2SchemaProps).toBe(initialAndB);
      } finally {
        await mastraA.shutdown().catch(() => {});
        await mastraB.shutdown().catch(() => {});
        await pubsubA.close().catch(() => {});
        await pubsubB.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each([
    ['durable', true, false],
    ['durable', false, true],
    ['evented', true, false],
    ['evented', false, true],
    ['native-default', true, false],
    ['native-default', false, true],
    ['native-evented', true, false],
    ['native-evented', false, true],
  ] as const)(
    '%s preserves sibling override (%s -> %s) when final sibling Q2 fails after pre-dispatch publish and is retried omitted',
    async (kind, initialAutoResume, overrideAutoResume) => {
      const pubsub = new EventEmitterPubSub();
      const storage = new InMemoryStore();
      const memory = new MockMemory({ storage });
      const threadId = `warm-late-fail-${kind}-${initialAutoResume}-${overrideAutoResume}`;
      const resourceId = 'warm-late-fail-user';
      await memory.createThread({ threadId, resourceId });

      const seenToolsByCall: Array<Record<string, any>> = [];
      let modelCall = 0;

      const askTool = createTool({
        id: 'ask_step',
        description: 'Ask a question',
        inputSchema: z.object({ step: z.string() }),
        resumeSchema: z.object({ answer: z.string() }),
        outputSchema: z.object({ step: z.string(), answer: z.string() }),
        execute: async (input, context) => {
          const resumeData = context?.agent?.resumeData as { answer?: string } | undefined;
          if (!resumeData?.answer) return context?.agent?.suspend({ step: input.step });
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
                  toolCallId: 'call-q1',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q1' }),
                },
                {
                  type: 'tool-call',
                  toolCallId: 'call-q2',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q2' }),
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
              {
                type: 'tool-call',
                toolCallId: 'call-q3',
                toolName: 'ask_step',
                input: JSON.stringify({ step: 'q3' }),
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

      const baseAgent = new Agent({
        id: `warm-late-fail-agent-${kind}-${initialAutoResume}-${overrideAutoResume}`,
        name: 'Warm Late Fail Agent',
        instructions: 'Ask parallel questions.',
        model,
        memory,
        tools: { ask_step: askTool },
        defaultOptions: { autoResumeSuspendedTools: initialAutoResume },
        ...(kind === 'native-default'
          ? { durable: { executionEngine: 'default' as const } }
          : kind === 'native-evented'
            ? { durable: { executionEngine: 'evented' as const } }
            : {}),
      });

      const agent: any =
        kind === 'native-default' || kind === 'native-evented'
          ? baseAgent
          : kind === 'durable'
            ? createDurableAgent({ agent: baseAgent, pubsub })
            : createEventedAgent({ agent: baseAgent, pubsub });

      const mastra = new Mastra({ agents: { a: agent }, storage, pubsub, logger: false });

      try {
        if (kind === 'evented' || kind === 'native-evented') {
          await mastra.startWorkers();
        }
        const registered: any = mastra.getAgent('a');
        const wfStore = (await storage.getStore('workflows'))!;
        const readLabels = async (runId: string) =>
          Object.keys(
            (await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId }))?.resumeLabels ?? {},
          ).sort();

        const gen = await registered.generate('Ask two questions', {
          memory: { thread: threadId, resource: resourceId },
          maxSteps: 5,
          autoResumeSuspendedTools: initialAutoResume,
        });
        expect(gen.finishReason).toBe('suspended');
        const runId = gen.runId as string;
        expect(await readLabels(runId)).toEqual(['call-q1', 'call-q2']);

        const res1 = await registered.resumeStream(
          { answer: 'a1' },
          {
            runId,
            toolCallId: 'call-q1',
            memory: { thread: threadId, resource: resourceId },
            autoResumeSuspendedTools: overrideAutoResume,
          },
        );
        await drainStream((res1.output ?? res1).fullStream);
        await vi.waitFor(async () => expect(await readLabels(runId)).toEqual(['call-q2']), { timeout: 10_000 });

        // Inject a one-shot failure in `continueRun` (runs in threadRegistration AFTER pre-dispatch publish).
        const origContinue = agentThreadStreamRuntime.continueRun;
        let injected = false;
        agentThreadStreamRuntime.continueRun = function (...args: any[]) {
          if (!injected) {
            injected = true;
            throw new Error('transient post-publish thread registration failure');
          }
          return (origContinue as any).apply(this, args);
        };
        try {
          const failedQ2 = await registered.resumeStream(
            { answer: 'a2-fail' },
            {
              runId,
              toolCallId: 'call-q2',
              memory: { thread: threadId, resource: resourceId },
            },
          );
          await drainStream((failedQ2.output ?? failedQ2).fullStream).catch(() => {});
        } catch {
          // Expected transient failure.
        } finally {
          agentThreadStreamRuntime.continueRun = origContinue;
        }
        expect(injected).toBe(true);
        expect(await readLabels(runId)).toEqual(['call-q2']);

        // Retry Q2 omitted once the rejected attempt settles its execution claim: must still preserve Q1's overrideAutoResume.
        let res2: any;
        await vi.waitFor(
          async () => {
            res2 = await registered.resumeGenerate(
              { answer: 'a2' },
              {
                runId,
                toolCallId: 'call-q2',
                memory: { thread: threadId, resource: resourceId },
              },
            );
          },
          { timeout: 10_000 },
        );
        expect(res2.finishReason).toBe('suspended');
        const step2SchemaProps = seenToolsByCall[1]?.ask_step?.inputSchema?.properties ?? {};
        expect('suspendedToolCallId' in step2SchemaProps).toBe(overrideAutoResume);
      } finally {
        await mastra.shutdown().catch(() => {});
        await pubsub.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each([
    ['default', false, true],
    ['default', true, false],
    ['evented', false, true],
    ['evented', true, false],
  ] as const)(
    'native-%s warm resumeStream({ untilIdle: true }) omitted keeps run autoResumeSuspendedTools=%s (despite default=%s) on background follow-up turn',
    async (executionEngine, defaultAutoResume, runAutoResume) => {
      const storage = new InMemoryStore();
      const pubsub = new EventEmitterPubSub();
      const memory = new MockMemory({
        storage,
        options: { lastMessages: false, semanticRecall: false, workingMemory: { enabled: false } },
      } as any);
      const threadId = `warm-untilidle-followup-${executionEngine}-${defaultAutoResume}-${runAutoResume}`;
      const resourceId = 'warm-untilidle-user';
      await memory.createThread({ threadId, resourceId });

      const seenSchemas: boolean[] = [];
      let modelCall = 0;

      const askTool = createTool({
        id: 'ask_step',
        description: 'Ask a question',
        inputSchema: z.object({ step: z.string() }),
        resumeSchema: z.object({ answer: z.string() }),
        outputSchema: z.object({ step: z.string(), answer: z.string() }),
        execute: async (input, context) => {
          const resumeData = context?.agent?.resumeData as { answer?: string } | undefined;
          if (!resumeData?.answer) return context?.agent?.suspend({ step: input.step });
          return { step: input.step, answer: resumeData.answer };
        },
      });

      const slowTool = createTool({
        id: 'slow_bg',
        description: 'Slow background task',
        inputSchema: z.object({ label: z.string() }),
        background: { enabled: true },
        execute: async () => {
          await new Promise(resolve => setTimeout(resolve, 250));
          return { done: true };
        },
      } as any);

      const model = new MockLanguageModelV2({
        doStream: async ({ tools }: any) => {
          modelCall += 1;
          const askEntry = (tools ?? []).find((t: any) => t?.name === 'ask_step');
          seenSchemas.push('suspendedToolCallId' in (askEntry?.inputSchema?.properties ?? {}));
          if (modelCall === 1) {
            return {
              stream: convertArrayToReadableStream([
                { type: 'stream-start', warnings: [] },
                {
                  type: 'tool-call',
                  toolCallId: 'call-ask-1',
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
                  toolCallId: 'call-bg-1',
                  toolName: 'slow_bg',
                  input: JSON.stringify({ label: 'work' }),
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
              { type: 'text-start', id: 't-done' },
              { type: 'text-delta', id: 't-done', delta: 'DONE' },
              { type: 'text-end', id: 't-done' },
              { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
            ]),
          };
        },
      });

      const agent = new Agent({
        id: `warm-untilidle-agent-${executionEngine}-${defaultAutoResume}-${runAutoResume}`,
        name: 'Warm UntilIdle Agent',
        instructions: 'Ask then run background work.',
        model,
        memory,
        tools: { ask_step: askTool, slow_bg: slowTool },
        backgroundTasks: { tools: { slow_bg: true } },
        defaultOptions: { autoResumeSuspendedTools: defaultAutoResume },
        durable: { executionEngine },
      } as any);

      const mastra = new Mastra({
        agents: { a: agent },
        storage,
        pubsub,
        logger: false,
        backgroundTasks: { enabled: true },
      } as any);

      try {
        if (executionEngine === 'evented') {
          await mastra.startWorkers();
        }
        const registered = mastra.getAgent('a');

        const gen = await registered.generate('Start flow', {
          memory: { thread: threadId, resource: resourceId },
          maxSteps: 5,
          autoResumeSuspendedTools: runAutoResume,
        });
        expect(gen.finishReason).toBe('suspended');
        const runId = gen.runId as string;

        const resumed = await registered.resumeStream(
          { answer: 'go' },
          {
            runId,
            toolCallId: 'call-ask-1',
            memory: { thread: threadId, resource: resourceId },
            untilIdle: true,
          },
        );
        const resumedChunks = await drainStream(resumed.fullStream);

        // Verify the background task completed AND triggered the follow-up continuation turn (call >= 4),
        // and that EVERY turn (including the follow-up continuation) saw runAutoResume, not defaultAutoResume.
        expect(resumedChunks.some(c => c.type === 'background-task-completed')).toBe(true);
        expect(seenSchemas.length).toBeGreaterThanOrEqual(4);
        expect(seenSchemas.every(flag => flag === runAutoResume)).toBe(true);
      } finally {
        await mastra.backgroundTaskManager?.shutdown().catch(() => {});
        await mastra.shutdown().catch(() => {});
        await pubsub.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each([
    ['durable', true, false],
    ['durable', false, true],
    ['evented', true, false],
    ['evented', false, true],
    ['native-default', true, false],
    ['native-default', false, true],
    ['native-evented', true, false],
    ['native-evented', false, true],
  ] as const)(
    '%s preserves Q1 sibling override (%s -> %s) even when the post-Q1 snapshot verification read throws once',
    async (kind, initialAutoResume, overrideAutoResume) => {
      const pubsub = new EventEmitterPubSub();
      const storage = new InMemoryStore();
      const memory = new MockMemory({ storage });
      const threadId = `warm-postq1-read-fail-${kind}-${initialAutoResume}-${overrideAutoResume}`;
      const resourceId = 'warm-postq1-read-fail-user';
      await memory.createThread({ threadId, resourceId });

      const seenToolsByCall: Array<Record<string, any>> = [];
      let modelCall = 0;

      const askTool = createTool({
        id: 'ask_step',
        description: 'Ask a question',
        inputSchema: z.object({ step: z.string() }),
        resumeSchema: z.object({ answer: z.string() }),
        outputSchema: z.object({ step: z.string(), answer: z.string() }),
        execute: async (input, context) => {
          const resumeData = context?.agent?.resumeData as { answer?: string } | undefined;
          if (!resumeData?.answer) return context?.agent?.suspend({ step: input.step });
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
                  toolCallId: 'call-q1',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q1' }),
                },
                {
                  type: 'tool-call',
                  toolCallId: 'call-q2',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q2' }),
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
              {
                type: 'tool-call',
                toolCallId: 'call-q3',
                toolName: 'ask_step',
                input: JSON.stringify({ step: 'q3' }),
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

      const baseAgent = new Agent({
        id: `warm-postq1-read-agent-${kind}-${initialAutoResume}-${overrideAutoResume}`,
        name: 'Warm Post-Q1 Read Fail Agent',
        instructions: 'Ask parallel questions.',
        model,
        memory,
        tools: { ask_step: askTool },
        defaultOptions: { autoResumeSuspendedTools: initialAutoResume },
        ...(kind === 'native-default'
          ? { durable: { executionEngine: 'default' as const } }
          : kind === 'native-evented'
            ? { durable: { executionEngine: 'evented' as const } }
            : {}),
      });

      const agent: any =
        kind === 'native-default' || kind === 'native-evented'
          ? baseAgent
          : kind === 'durable'
            ? createDurableAgent({ agent: baseAgent, pubsub })
            : createEventedAgent({ agent: baseAgent, pubsub });

      const mastra = new Mastra({ agents: { a: agent }, storage, pubsub, logger: false });

      try {
        if (kind === 'evented' || kind === 'native-evented') {
          await mastra.startWorkers();
        }
        const registered: any = mastra.getAgent('a');
        const wfStore = (await storage.getStore('workflows'))!;
        const origLoad = wfStore.loadWorkflowSnapshot.bind(wfStore);
        const readLabels = async (runId: string) =>
          Object.keys((await origLoad({ workflowName: 'durable-agentic-loop', runId }))?.resumeLabels ?? {}).sort();

        const gen = await registered.generate('Ask two questions', {
          memory: { thread: threadId, resource: resourceId },
          maxSteps: 5,
          autoResumeSuspendedTools: initialAutoResume,
        });
        expect(gen.finishReason).toBe('suspended');
        const runId = gen.runId as string;
        expect(await readLabels(runId)).toEqual(['call-q1', 'call-q2']);

        // Fail the first loadWorkflowSnapshot call once only Q2 remains parked (the post-Q1 verification read).
        let failedOnce = false;
        (wfStore as any).loadWorkflowSnapshot = async (...args: any[]) => {
          const snap = await origLoad(...args);
          const keys = Object.keys(snap?.resumeLabels ?? {});
          if (!failedOnce && snap?.status === 'suspended' && keys.length === 1 && keys[0] === 'call-q2') {
            failedOnce = true;
            throw new Error('transient post-Q1 snapshot verification read failure');
          }
          return snap;
        };

        try {
          const res1 = await registered.resumeStream(
            { answer: 'a1' },
            {
              runId,
              toolCallId: 'call-q1',
              memory: { thread: threadId, resource: resourceId },
              autoResumeSuspendedTools: overrideAutoResume,
            },
          );
          await drainStream((res1.output ?? res1).fullStream);
          await vi.waitFor(async () => expect(await readLabels(runId)).toEqual(['call-q2']), { timeout: 10_000 });
        } finally {
          (wfStore as any).loadWorkflowSnapshot = origLoad;
        }
        expect(failedOnce).toBe(true);

        const res2 = await registered.resumeGenerate(
          { answer: 'a2' },
          {
            runId,
            toolCallId: 'call-q2',
            memory: { thread: threadId, resource: resourceId },
          },
        );
        expect(res2.finishReason).toBe('suspended');
        const step2SchemaProps = seenToolsByCall[1]?.ask_step?.inputSchema?.properties ?? {};
        expect('suspendedToolCallId' in step2SchemaProps).toBe(overrideAutoResume);
      } finally {
        await mastra.shutdown().catch(() => {});
        await pubsub.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each(['default', 'evented'] as const)(
    'native-%s clears stale entry and carried autoResumeSuspendedTools when default-omitted run returns to host A after B finishes re-suspended Q1',
    async executionEngine => {
      const storage = new InMemoryStore();
      const pubsubA = new EventEmitterPubSub();
      const pubsubB = new EventEmitterPubSub();
      const agentId = `warm-omitted-default-clear-${executionEngine}`;

      const seenToolsByCall: Array<Record<string, any>> = [];
      let modelCall = 0;

      const askTool = createTool({
        id: 'ask_step',
        description: 'Ask a question with optional clarification',
        inputSchema: z.object({ step: z.string() }),
        resumeSchema: z.object({ answer: z.string() }),
        outputSchema: z.object({ step: z.string(), answer: z.string() }),
        execute: async (input, context) => {
          const resumeData = context?.agent?.resumeData as { answer?: string } | undefined;
          if (!resumeData?.answer) return context?.agent?.suspend({ step: input.step, stage: 'initial' });
          if (resumeData.answer === 'clarify') return context?.agent?.suspend({ step: input.step, stage: 'clarify' });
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
            if (modelCall === 1) {
              return {
                stream: convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  {
                    type: 'tool-call',
                    toolCallId: 'call-q1',
                    toolName: 'ask_step',
                    input: JSON.stringify({ step: 'q1' }),
                  },
                  {
                    type: 'tool-call',
                    toolCallId: 'call-q2',
                    toolName: 'ask_step',
                    input: JSON.stringify({ step: 'q2' }),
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
                {
                  type: 'tool-call',
                  toolCallId: 'call-q3',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q3' }),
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

      // Omit autoResumeSuspendedTools on both defaultOptions and initial start (standard Mastra default).
      const makeHost = (pubsub: EventEmitterPubSub) => {
        const agent = new Agent({
          id: agentId,
          name: 'Warm Omitted Default Agent',
          instructions: 'Ask parallel questions.',
          model: makeModel(),
          tools: { ask_step: askTool },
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
        const wfStore = (await storage.getStore('workflows'))!;
        const readLabels = async (runId: string) =>
          Object.keys(
            (await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId }))?.resumeLabels ?? {},
          ).sort();

        const gen = await agentA.generate('Ask two questions', { maxSteps: 5 });
        expect(gen.finishReason).toBe('suspended');
        const runId = gen.runId as string;
        expect(await readLabels(runId)).toEqual(['call-q1', 'call-q2']);

        // Host A sets autoResumeSuspendedTools=true and Q1 re-suspends (populates entry & carried key on A).
        const resA = await agentA.resumeStream(
          { answer: 'clarify' },
          { runId, toolCallId: 'call-q1', autoResumeSuspendedTools: true },
        );
        await drainStream(resA.fullStream);
        await vi.waitFor(async () => expect(await readLabels(runId)).toEqual(['call-q1', 'call-q2']), {
          timeout: 10_000,
        });

        // Host B finishes Q1 with autoResumeSuspendedTools=false, leaving only Q2 (which has no __autoResumeSuspendedTools).
        const resB = await agentB.resumeStream(
          { answer: 'b-done' },
          { runId, toolCallId: 'call-q1', autoResumeSuspendedTools: false },
        );
        await drainStream(resB.fullStream);
        await vi.waitFor(async () => expect(await readLabels(runId)).toEqual(['call-q2']), { timeout: 10_000 });

        // Returning warm Host A resumes Q2 omitted: resolves undefined and MUST clear stale carried & entry `true`.
        const resA2 = await agentA.resumeGenerate({ answer: 'a-q2' }, { runId, toolCallId: 'call-q2' });
        expect(resA2.finishReason).toBe('suspended');
        const step2SchemaProps = seenToolsByCall[1]?.ask_step?.inputSchema?.properties ?? {};
        expect('suspendedToolCallId' in step2SchemaProps).toBe(false);

        const snap = await wfStore.loadWorkflowSnapshot({ workflowName: 'durable-agentic-loop', runId });
        expect(JSON.stringify(snap)).not.toContain('"__autoResumeSuspendedTools":true');
      } finally {
        await mastraA.shutdown().catch(() => {});
        await mastraB.shutdown().catch(() => {});
        await pubsubA.close().catch(() => {});
        await pubsubB.close().catch(() => {});
      }
    },
    20_000,
  );

  it.each([
    [false, true, true],
    [true, false, true],
    [false, true, false],
    [true, false, false],
  ] as const)(
    'native-default storage v2 does not revive stale override (%s -> %s, fenced=%s) when a storage outage fails both post-Q1 verification reads after Q1 re-suspends',
    async (initialAndB, overrideA, fenced) => {
      const storage = new InMemoryStore();
      const wfStore = (await storage.getStore('workflows')) as any;
      if (!fenced) {
        wfStore.supportsRunFencing = () => false;
      }
      const pubsubA = new EventEmitterPubSub();
      const pubsubB = new EventEmitterPubSub();
      const agentId = `warm-v2-outage-${initialAndB}-${overrideA}-${fenced}`;

      const seenToolsByCall: Array<Record<string, any>> = [];
      let modelCall = 0;

      const askTool = createTool({
        id: 'ask_step',
        description: 'Ask a question with optional clarification',
        inputSchema: z.object({ step: z.string() }),
        resumeSchema: z.object({ answer: z.string() }),
        outputSchema: z.object({ step: z.string(), answer: z.string() }),
        execute: async (input, context) => {
          const resumeData = context?.agent?.resumeData as { answer?: string } | undefined;
          if (!resumeData?.answer) return context?.agent?.suspend({ step: input.step, stage: 'initial' });
          if (resumeData.answer === 'clarify') return context?.agent?.suspend({ step: input.step, stage: 'clarify' });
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
            if (modelCall === 1) {
              return {
                stream: convertArrayToReadableStream([
                  { type: 'stream-start', warnings: [] },
                  {
                    type: 'tool-call',
                    toolCallId: 'call-q1',
                    toolName: 'ask_step',
                    input: JSON.stringify({ step: 'q1' }),
                  },
                  {
                    type: 'tool-call',
                    toolCallId: 'call-q2',
                    toolName: 'ask_step',
                    input: JSON.stringify({ step: 'q2' }),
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
                {
                  type: 'tool-call',
                  toolCallId: 'call-q3',
                  toolName: 'ask_step',
                  input: JSON.stringify({ step: 'q3' }),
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
          name: 'Warm V2 Outage Agent',
          instructions: 'Ask parallel questions.',
          model: makeModel(),
          tools: { ask_step: askTool },
          defaultOptions: { autoResumeSuspendedTools: overrideA },
          durable: { executionEngine: 'default', storageVersion: 'v2' },
        });
        return new Mastra({ agents: { a: agent }, storage, pubsub, logger: false });
      };

      const mastraA = makeHost(pubsubA);
      const mastraB = makeHost(pubsubB);

      try {
        const agentA = mastraA.getAgent('a');
        const agentB = mastraB.getAgent('a');
        const origLoad = wfStore.loadWorkflowSnapshot.bind(wfStore);
        const origLoadSteps = wfStore.loadWorkflowRunSteps.bind(wfStore);
        const readLabels = async (runId: string) =>
          Object.keys((await origLoad({ workflowName: 'durable-agentic-loop', runId }))?.resumeLabels ?? {}).sort();

        const gen = await agentA.generate('Ask two questions', {
          maxSteps: 5,
          autoResumeSuspendedTools: initialAndB,
        });
        expect(gen.finishReason).toBe('suspended');
        const runId = gen.runId as string;
        expect(await readLabels(runId)).toEqual(['call-q1', 'call-q2']);

        // Simulate a storage v2 outage hitting both post-Q1 snapshot verification AND step loading
        // right after Q1 re-suspends with overrideA: residentStepResults must see both Q1 and Q2 parked
        // in memory and refuse to commit { Q2 } as pending siblings.
        let snapshotOutageHit = false;
        let stepReadAttemptedDuringOutage = false;
        wfStore.loadWorkflowSnapshot = async (arg: any) => {
          const snap = await origLoad(arg);
          const flags = new Set(
            [...JSON.stringify(snap ?? {}).matchAll(/"__autoResumeSuspendedTools":(true|false)/g)].map(m => m[1]),
          );
          if (
            arg?.runId === runId &&
            snap?.status === 'suspended' &&
            flags.size === 2 &&
            Object.keys(snap.resumeLabels ?? {}).length === 2
          ) {
            snapshotOutageHit = true;
            throw new Error('storage outage on snapshot verification');
          }
          return snap;
        };
        wfStore.loadWorkflowRunSteps = async (arg: any) => {
          if (snapshotOutageHit && arg?.runId === runId) {
            stepReadAttemptedDuringOutage = true;
            throw new Error('storage outage on step load');
          }
          return origLoadSteps(arg);
        };

        try {
          const resA = await agentA.resumeStream(
            { answer: 'clarify' },
            { runId, toolCallId: 'call-q1', autoResumeSuspendedTools: overrideA },
          );
          await drainStream(resA.fullStream);
        } finally {
          wfStore.loadWorkflowSnapshot = origLoad;
          wfStore.loadWorkflowRunSteps = origLoadSteps;
        }
        expect(snapshotOutageHit).toBe(true);
        expect(stepReadAttemptedDuringOutage).toBe(false);
        expect(await readLabels(runId)).toEqual(['call-q1', 'call-q2']);

        // Host B finishes Q1 with initialAndB, leaving only Q2 parked.
        const resB = await agentB.resumeStream(
          { answer: 'b-done' },
          { runId, toolCallId: 'call-q1', autoResumeSuspendedTools: initialAndB },
        );
        await drainStream(resB.fullStream);
        await vi.waitFor(async () => expect(await readLabels(runId)).toEqual(['call-q2']), { timeout: 10_000 });

        // Returning Host A resumes Q2 omitted: must use initialAndB, NOT stale overrideA.
        const resA2 = await agentA.resumeGenerate({ answer: 'a-q2' }, { runId, toolCallId: 'call-q2' });
        expect(resA2.finishReason).toBe('suspended');
        const step2SchemaProps = seenToolsByCall[1]?.ask_step?.inputSchema?.properties ?? {};
        expect('suspendedToolCallId' in step2SchemaProps).toBe(initialAndB);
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
