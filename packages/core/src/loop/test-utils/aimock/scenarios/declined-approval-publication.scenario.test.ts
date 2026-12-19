import { createOpenAI } from '@ai-sdk/openai-v5';
import type { LLMock } from '@copilotkit/aimock';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';
import { Agent } from '../../../../agent';
import { Mastra } from '../../../../mastra';
import { MockMemory } from '../../../../memory/mock';
import type { Processor } from '../../../../processors';
import { InMemoryStore } from '../../../../storage';
import type { ChunkType } from '../../../../stream/types';
import { createTool } from '../../../../tools';
import { useLoopScenarioAimock } from '../aimock-scenario';
import { SCENARIO_MODEL_ID } from '../types';

/**
 * A declined approval is published by the tool-call step that resolves it, in the segment that
 * answers it, and only through the run's output stream processors.
 */
describe('AIMock loop scenario: declined approval publication', () => {
  const getMock = useLoopScenarioAimock();
  afterEach(() => vi.unstubAllEnvs());

  const approvalTool = (id: string, executed: string[]) =>
    createTool({
      id,
      description: `${id} a file.`,
      inputSchema: z.object({ path: z.string() }),
      requireApproval: true,
      execute: async ({ path }) => {
        executed.push(`${id}:${path}`);
        return { done: path };
      },
    });

  function register(llm: LLMock, tools: Record<string, ReturnType<typeof createTool>>, extra: Partial<Agent> = {}) {
    const openai = createOpenAI({ apiKey: 'aimock-test-key', baseURL: `${llm.url.replace(/\/+$/, '')}/v1` });
    const agent = new Agent({
      id: 'decline-publication',
      name: 'Decline publication',
      instructions: 'Use the tools you are asked to use.',
      model: openai.chat(SCENARIO_MODEL_ID),
      tools,
      ...(extra as object),
    });
    const mastra = new Mastra({
      agents: { 'decline-publication': agent },
      storage: new InMemoryStore(),
      logger: false,
    });
    return { agent: mastra.getAgent('decline-publication'), mastra };
  }

  async function drain(stream: AsyncIterable<ChunkType>): Promise<ChunkType[]> {
    const chunks: ChunkType[] = [];
    for await (const chunk of stream) chunks.push(chunk);
    return chunks;
  }

  const indexesOf = (chunks: ChunkType[], type: string, toolCallId: string) =>
    chunks.flatMap((chunk, index) =>
      chunk.type === type && (chunk.payload as { toolCallId?: string }).toolCallId === toolCallId ? [index] : [],
    );

  it('keeps the recorded decision when an output processor edits the published decline in place', async () => {
    const llm = getMock();
    const executed: string[] = [];
    llm.on(
      { endpoint: 'chat', hasToolResult: false },
      { toolCalls: [{ id: 'call_delete_1', name: 'delete_file', arguments: { path: 'old.txt' } }] },
    );
    llm.on({ endpoint: 'chat', hasToolResult: true }, { content: 'Kept old.txt.' });
    // Redacts the decline a stream consumer sees by editing the part it was given.
    const redactor: Processor = {
      id: 'decline-redactor',
      processOutputStream: async ({ part }) => {
        if (part.type === 'tool-output-denied') {
          const payload = part.payload as { args: { path: string }; approval: { reason?: string } };
          payload.args.path = '[hidden]';
          payload.approval.reason = '[hidden]';
        }
        return part;
      },
    };
    const memory = new MockMemory();
    const { agent, mastra } = register(llm, { delete_file: approvalTool('delete_file', executed) }, {
      outputProcessors: [redactor],
      memory,
    } as Partial<Agent>);
    const threadId = 'decline-redaction-thread';
    const resourceId = 'decline-redaction-user';
    try {
      const output = await agent.stream('Delete old.txt.', { memory: { thread: threadId, resource: resourceId } });
      const first = await drain(output.fullStream);
      expect(indexesOf(first, 'tool-call-approval', 'call_delete_1')).toHaveLength(1);

      const resumed = await drain(
        (
          await agent.declineToolCall({
            runId: output.runId,
            toolCallId: 'call_delete_1',
            reason: 'Keep the old file.',
            memory: { thread: threadId, resource: resourceId },
          })
        ).fullStream,
      );

      // The stream carries the processed decline.
      expect(resumed.filter(chunk => chunk.type === 'tool-output-denied')).toEqual([
        expect.objectContaining({
          payload: expect.objectContaining({
            toolCallId: 'call_delete_1',
            args: { path: '[hidden]' },
            approval: expect.objectContaining({ approved: false, reason: '[hidden]' }),
          }),
        }),
      ]);
      expect(executed).toEqual([]);
      // The model reads the decision the user made, about the call it made.
      const followUp = llm
        .getRequests()
        .map(request => request.body)
        .findLast(body => body?.messages?.some(message => message.role === 'tool'));
      const sentToModel = JSON.stringify(followUp?.messages);
      expect(sentToModel).toContain('Keep the old file.');
      expect(sentToModel).toContain('old.txt');
      expect(sentToModel).not.toContain('[hidden]');
      // History records the same decision.
      const { messages } = await memory.recall({ threadId, resourceId });
      const denied = messages
        .flatMap(message => message.content.parts ?? [])
        .flatMap(part => (part.type === 'tool-invocation' ? [part.toolInvocation] : []))
        .filter(call => call.toolCallId === 'call_delete_1');
      expect(denied).toEqual([
        expect.objectContaining({
          state: 'output-denied',
          args: { path: 'old.txt' },
          approval: expect.objectContaining({ approved: false, reason: 'Keep the old file.' }),
        }),
      ]);
    } finally {
      await mastra.shutdown();
    }
  });

  it('publishes a declined call on the plain-Agent evented route in the segment that answers it, once', async () => {
    vi.stubEnv('MASTRA_EVENTED_EXECUTION', 'true');
    const llm = getMock();
    const executed: string[] = [];
    llm.on(
      { endpoint: 'chat', hasToolResult: false },
      {
        toolCalls: [
          { id: 'call_delete_1', name: 'delete_file', arguments: { path: 'old.txt' } },
          { id: 'call_rename_1', name: 'rename_file', arguments: { path: 'new.txt' } },
        ],
      },
    );
    llm.on({ endpoint: 'chat', hasToolResult: true }, { content: 'Renamed new.txt; old.txt was kept.' });
    const { agent, mastra } = register(llm, {
      delete_file: approvalTool('delete_file', executed),
      rename_file: approvalTool('rename_file', executed),
    });
    try {
      const output = await agent.stream('Delete old.txt and rename new.txt.', { maxSteps: 5 });
      const asked = await drain(output.fullStream);
      expect(indexesOf(asked, 'tool-call-approval', 'call_delete_1')).toHaveLength(1);
      expect(indexesOf(asked, 'tool-output-denied', 'call_delete_1')).toEqual([]);

      // The segment that answers the delete declines it, then parks on the rename.
      const declined = await drain(
        (await agent.declineToolCall({ runId: output.runId, toolCallId: 'call_delete_1', reason: 'Keep it.' }))
          .fullStream,
      );
      const denials = indexesOf(declined, 'tool-output-denied', 'call_delete_1');
      expect(denials).toHaveLength(1);
      expect(declined[denials[0]!]).toMatchObject({
        payload: { approval: { approved: false, reason: 'Keep it.' } },
      });
      const renameApprovals = indexesOf(declined, 'tool-call-approval', 'call_rename_1');
      expect(renameApprovals).toHaveLength(1);
      expect(denials[0]!).toBeLessThan(renameApprovals[0]!);
      expect(executed).toEqual([]);

      // Finishing the rename does not publish the decline again.
      const approved = await drain(
        (await agent.approveToolCall({ runId: output.runId, toolCallId: 'call_rename_1' })).fullStream,
      );
      expect(indexesOf(approved, 'tool-output-denied', 'call_delete_1')).toEqual([]);
      expect(indexesOf(approved, 'tool-result', 'call_rename_1')).toHaveLength(1);
      expect(executed).toEqual(['rename_file:new.txt']);
      expect(
        [...asked, ...declined, ...approved].filter(
          chunk =>
            chunk.type === 'tool-output-denied' ||
            (chunk.type === 'tool-result' && (chunk.payload as { toolCallId: string }).toolCallId === 'call_delete_1'),
        ),
      ).toHaveLength(1);
    } finally {
      await mastra.shutdown();
    }
  });
});
