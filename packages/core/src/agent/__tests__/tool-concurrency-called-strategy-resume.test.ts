import { convertArrayToReadableStream, MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { describe, expect, it } from 'vitest';
import { z } from 'zod/v4';
import { Mastra } from '../../mastra';
import { RequestContext } from '../../request-context';
import { InMemoryStore } from '../../storage';
import { createTool } from '../../tools';
import { delay } from '../../utils';
import { Agent } from '../agent';
import { TOOL_PERMISSION_POLICY_KEY } from '../tool-permission-prefilter';
import type { ToolPermissionPolicy } from '../tool-permission-prefilter';

/**
 * Resuming a batch of suspended tool calls under the 'called' strategy must keep the
 * concurrency map-tool-calls computed for that batch. On resume that step is skipped
 * (it completed before the suspension), so the foreach used to fall back to the
 * conservative limit of 1 and ran the resumed siblings one at a time.
 *
 * Related: https://github.com/mastra-ai/mastra/issues/24581
 */

const TOOL_NAMES = ['ask-1', 'ask-2', 'ask-3'];

function supervisorModel(toolNames: string[] = TOOL_NAMES) {
  let call = 0;
  return new MockLanguageModelV2({
    doStream: async () => {
      call += 1;
      const chunks =
        call === 1
          ? toolNames.map((toolName, i) => ({
              type: 'tool-call' as const,
              toolCallType: 'function' as const,
              toolCallId: `call-${i}`,
              toolName,
              input: JSON.stringify({ q: `q${i}` }),
            }))
          : [
              { type: 'text-start', id: 't' },
              { type: 'text-delta', id: 't', delta: 'done' },
              { type: 'text-end', id: 't' },
            ];
      return {
        stream: convertArrayToReadableStream([
          { type: 'stream-start', warnings: [] },
          { type: 'response-metadata', id: `r${call}`, modelId: 'm', timestamp: new Date(0) },
          ...chunks,
          {
            type: 'finish',
            finishReason: call === 1 ? 'tool-calls' : 'stop',
            usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
          },
        ] as any),
        rawCall: { rawPrompt: null, rawSettings: {} },
        warnings: [],
      };
    },
  });
}

describe("toolCallConcurrency strategy: 'called' across resume (#24581)", () => {
  it('resumes all suspended sibling calls concurrently with the recomputed limit', async () => {
    const tracker = { running: 0, peak: 0, resumed: 0 };
    let ask1Resuspended = false;

    // Like sub-agent delegation tools: no suspend schema, but they suspend at runtime.
    const askTool = (id: string) =>
      createTool({
        id,
        description: id,
        inputSchema: z.object({ q: z.string() }),
        execute: async (_input, context) => {
          if (!context?.agent?.resumeData) {
            return await context?.agent?.suspend({ question: id });
          }
          // ask-1 asks a follow-up question once; its siblings must still run.
          if (id === 'ask-1' && !ask1Resuspended) {
            ask1Resuspended = true;
            await delay(10);
            return await context?.agent?.suspend({ question: `${id} follow-up` });
          }
          tracker.running++;
          tracker.resumed++;
          tracker.peak = Math.max(tracker.peak, tracker.running);
          await delay(50);
          tracker.running--;
          return { ok: true };
        },
      });

    // Registered but never called: forces the conservative construction-time limit of 1.
    const registeredSuspendTool = createTool({
      id: 'confirm',
      description: 'confirm',
      inputSchema: z.object({ q: z.string() }),
      suspendSchema: z.object({ question: z.string() }),
      resumeSchema: z.object({ answer: z.string() }),
      execute: async () => ({ ok: true }),
    });

    const agent = new Agent({
      id: 'supervisor',
      name: 'supervisor',
      instructions: 'x',
      model: supervisorModel(),
      tools: {
        'ask-1': askTool('ask-1'),
        'ask-2': askTool('ask-2'),
        'ask-3': askTool('ask-3'),
        confirm: registeredSuspendTool,
      },
    });
    new Mastra({ agents: { agent }, logger: false, storage: new InMemoryStore() });

    const toolCallConcurrency = { limit: 3, strategy: 'called' as const };
    const stream = await agent.stream('go', { toolCallConcurrency });
    const suspended: string[] = [];
    for await (const chunk of stream.fullStream) {
      if (chunk.type === 'tool-call-suspended') suspended.push(chunk.payload.toolCallId);
    }
    expect(suspended).toHaveLength(3);

    // PF-5928 adaptation (fork PF-1875, coordinator waiver): a resume of a run with several
    // suspended calls must name the exact toolCallId, so upstream's id-less batch resume (and its
    // `peak === 2` sibling concurrency) is refused. Concurrent batch resume is a known difference;
    // each sibling is resumed by its toolCallId to completion instead.
    await expect(
      agent.resumeStream({ answer: 'yes' }, { runId: stream.runId, toolCallConcurrency }),
    ).rejects.toMatchObject({ id: 'AGENT_RESUME_AMBIGUOUS_TOOL_CALL' });
    expect(tracker.resumed).toBe(0);

    const resumeCall = async (toolCallId: string) => {
      const resumed = await agent.resumeStream(
        { answer: 'yes' },
        { runId: stream.runId, toolCallId, toolCallConcurrency },
      );
      const resuspended: string[] = [];
      for await (const chunk of resumed.fullStream) {
        if (chunk.type === 'tool-call-suspended') resuspended.push(chunk.payload.toolCallId);
      }
      return resuspended;
    };
    // ask-1 asks a follow-up question once, then completes on its second resume.
    expect(await resumeCall('call-0')).toContain('call-0');
    expect(await resumeCall('call-0')).not.toContain('call-0');
    await resumeCall('call-1');
    await resumeCall('call-2');

    expect(tracker.resumed).toBe(3);
  });

  it('keeps a resumed batch serial when it called a suspend-schema tool', async () => {
    const tracker = { running: 0, peak: 0, resumed: 0 };
    const track = async () => {
      tracker.running++;
      tracker.resumed++;
      tracker.peak = Math.max(tracker.peak, tracker.running);
      await delay(50);
      tracker.running--;
      return { ok: true };
    };

    const askTool = (id: string) =>
      createTool({
        id,
        description: id,
        inputSchema: z.object({ q: z.string() }),
        execute: async (_input, context) => {
          if (!context?.agent?.resumeData) {
            return await context?.agent?.suspend({ question: id });
          }
          return track();
        },
      });

    const gateTool = createTool({
      id: 'gate',
      description: 'gate',
      inputSchema: z.object({ q: z.string() }),
      suspendSchema: z.object({ question: z.string() }),
      resumeSchema: z.object({ answer: z.string() }),
      execute: async (_input, context) => {
        if (!context?.agent?.resumeData) {
          return await context?.agent?.suspend({ question: 'gate' });
        }
        return track();
      },
    });

    const agent = new Agent({
      id: 'supervisor',
      name: 'supervisor',
      instructions: 'x',
      model: supervisorModel(['gate', 'ask-1', 'ask-2']),
      tools: { gate: gateTool, 'ask-1': askTool('ask-1'), 'ask-2': askTool('ask-2') },
    });
    new Mastra({ agents: { agent }, logger: false, storage: new InMemoryStore() });

    const toolCallConcurrency = { limit: 3, strategy: 'called' as const };
    const stream = await agent.stream('go', { toolCallConcurrency });
    const suspended: string[] = [];
    for await (const chunk of stream.fullStream) {
      if (chunk.type === 'tool-call-suspended') suspended.push(chunk.payload.toolCallId);
    }
    expect(suspended.length).toBeGreaterThan(0);

    // Resume until every call has completed; no pass may run calls in parallel.
    for (let i = 0; i < 3 && tracker.resumed < 3; i++) {
      const resumed = await agent.resumeStream({ answer: 'yes' }, { runId: stream.runId, toolCallConcurrency });
      for await (const _ of resumed.fullStream) {
        /* drain */
      }
    }

    expect(tracker.resumed).toBe(3);
    expect(tracker.peak).toBe(1);
  });
});

describe('a resumed approval batch whose permission rule changed while it waited', () => {
  // B asks only because of a session permission rule; C is allowed. The rule turns to allow while
  // B waits, so nothing in the batch asks any more and the 'called' limit alone would run B and C
  // together. The answer to B still decides the batch: its decline can end it, so C stays behind.
  it.each(['blocks', 'throws'] as const)(
    'does not run the next call beside a declined one (decline processor %s)',
    async outcome => {
      const executions = { b: 0, c: 0 };
      const tool = (id: 'b' | 'c') =>
        createTool({
          id: `tool-${id}`,
          description: id,
          inputSchema: z.object({ q: z.string() }),
          execute: async () => {
            executions[id] += 1;
            return { ok: true };
          },
        });
      const agent = new Agent({
        id: `permission-flip-${outcome}`,
        name: 'permission flip',
        instructions: 'x',
        model: supervisorModel(['tool-b', 'tool-c']),
        tools: { 'tool-b': tool('b'), 'tool-c': tool('c') },
      });
      new Mastra({ agents: { agent }, logger: false, storage: new InMemoryStore() });
      const withPolicy = (policy: ToolPermissionPolicy) => {
        const requestContext = new RequestContext();
        requestContext.set(TOOL_PERMISSION_POLICY_KEY, policy);
        return requestContext;
      };
      const toolCallConcurrency = { limit: 2, strategy: 'called' as const };

      const stream = await agent.stream('go', {
        toolCallConcurrency,
        requestContext: withPolicy(toolName => (toolName === 'tool-b' ? 'ask' : 'allow')),
      });
      const approvals: string[] = [];
      for await (const chunk of stream.fullStream) {
        if (chunk.type === 'tool-call-approval') approvals.push(chunk.payload.toolCallId);
      }
      expect(approvals).toEqual(['call-0']);
      expect(executions).toEqual({ b: 0, c: 0 });

      let entered!: () => void;
      const processorEntered = new Promise<void>(resolve => (entered = resolve));
      let release!: () => void;
      const processorReleased = new Promise<void>(resolve => (release = resolve));
      const outputProcessors = [
        {
          id: 'decline-guard',
          processOutputStream: async ({ part, abort }: any) => {
            if (part.type !== 'tool-output-denied') return part;
            entered();
            await processorReleased;
            if (outcome === 'throws') throw new Error('decline guard failed');
            abort('decline blocked');
          },
        },
      ];
      const resumed = await agent.resumeStream(
        { approved: false, reason: 'not now' },
        {
          runId: stream.runId,
          toolCallId: 'call-0',
          toolCallConcurrency,
          outputProcessors,
          requestContext: withPolicy(() => 'allow'),
        },
      );
      const chunks: any[] = [];
      const drained = (async () => {
        for await (const chunk of resumed.fullStream) chunks.push(chunk);
      })();
      await processorEntered;
      await delay(50);
      expect(executions).toEqual({ b: 0, c: 0 });
      release();
      await drained;

      expect(executions).toEqual({ b: 0, c: 0 });
      expect(chunks.filter(chunk => chunk.type === 'tool-output-denied')).toEqual([]);
      expect(chunks.filter(chunk => chunk.type === 'tool-result')).toEqual([]);
      if (outcome === 'blocks') {
        expect(chunks.filter(chunk => chunk.type === 'tripwire').map(chunk => chunk.payload.reason)).toEqual([
          'decline blocked',
        ]);
      } else {
        expect(
          chunks.filter(chunk => chunk.type === 'error').map(chunk => String(chunk.payload?.error?.message ?? '')),
        ).toEqual([expect.stringContaining('decline guard failed')]);
      }
    },
    30000,
  );
});
