/** Approving a call again after it finished, while the run already waits for the answer to a later one. */
import { describe, expect, it } from 'vitest';
import { z } from 'zod/v4';
import { Mastra } from '../../mastra';
import { InMemoryStore } from '../../storage';
import { createTool } from '../../tools';
import { Agent } from '../agent';
import { convertArrayToReadableStream, MockLanguageModelV2 } from './mock-model';

describe('repeated approval of a finished tool call', () => {
  it('is refused at once and leaves the waiting call alone', async () => {
    const executed: string[] = [];
    const storage = new InMemoryStore();
    const agent = new Agent({
      id: 'paying-agent',
      name: 'paying-agent',
      instructions: 'Use your tools.',
      model: new MockLanguageModelV2({
        doStream: async ({ prompt }) => {
          const answered = prompt.filter(message => message.role === 'tool').length;
          const asksForTool = answered < 2;
          return {
            rawCall: { rawPrompt: null, rawSettings: {} },
            warnings: [],
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              { type: 'response-metadata', id: `r${answered}`, modelId: 'mock-model-id', timestamp: new Date(0) },
              ...(asksForTool
                ? ([{ type: 'tool-call', toolCallId: `call-${answered + 1}`, toolName: 'pay', input: '{}' }] as const)
                : ([
                    { type: 'text-start', id: 't' },
                    { type: 'text-delta', id: 't', delta: 'done' },
                    { type: 'text-end', id: 't' },
                  ] as const)),
              {
                type: 'finish',
                finishReason: asksForTool ? 'tool-calls' : 'stop',
                usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              },
            ]),
          };
        },
      }),
      tools: {
        pay: createTool({
          id: 'pay',
          description: 'Needs approval',
          inputSchema: z.object({}),
          requireApproval: true,
          execute: async (_input, context) => {
            executed.push(context.agent!.toolCallId);
            return { ok: true };
          },
        }),
      },
    });
    void new Mastra({ agents: { payingAgent: agent }, logger: false, storage });

    const first = await agent.stream('go');
    const { runId } = first;
    await first.consumeStream();
    await (await agent.approveToolCall({ runId, toolCallId: 'call-1' })).consumeStream();

    // The caller polls for up to 2 s when it takes the call for one that is about to park.
    const askedAt = performance.now();
    await expect(agent.approveToolCall({ runId, toolCallId: 'call-1' })).rejects.toMatchObject({
      id: 'AGENT_RESUME_TOOL_CALL_NOT_SUSPENDED',
    });
    expect(performance.now() - askedAt).toBeLessThan(1_000);
    expect(executed).toEqual(['call-1']);

    const last = await agent.approveToolCall({ runId, toolCallId: 'call-2' });
    await expect(last.text).resolves.toContain('done');
    expect(executed).toEqual(['call-1', 'call-2']);

    // Nothing of a finished run stays behind.
    const workflows = (await storage.getStore('workflows'))!;
    await expect.poll(async () => (await workflows.listWorkflowRuns()).runs).toEqual([]);
  });
});
