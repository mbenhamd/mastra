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
import { removeStoredRunKeys } from '../stored-run-keys';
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

  const routes = [
    { route: 'default', evented: false },
    { route: 'plain-Agent evented', evented: true },
  ];

  const answerBatch = (llm: LLMock, followUp: string) => {
    llm.on(
      { endpoint: 'chat', hasToolResult: false },
      {
        toolCalls: [
          { id: 'call_delete_1', name: 'delete_file', arguments: { path: 'old.txt' } },
          { id: 'call_rename_1', name: 'rename_file', arguments: { path: 'new.txt' } },
        ],
      },
    );
    llm.on({ endpoint: 'chat', hasToolResult: true }, { content: followUp });
  };

  // Resolves once the run's resumed segment has ended without suspending: its terminal path
  // releases the run-scoped loop registration, which a suspended run keeps for the next resume.
  const settled = (mastra: Mastra, runId: string) =>
    vi.waitFor(() => expect(mastra.__hasInternalWorkflow('agentic-loop', runId)).toBe(false), {
      timeout: 5_000,
      interval: 10,
    });

  const recalledCalls = async (memory: MockMemory, threadId: string, resourceId: string) => {
    const { messages } = await memory.recall({ threadId, resourceId });
    return {
      calls: messages
        .flatMap(message => message.content.parts ?? [])
        .flatMap(part => (part.type === 'tool-invocation' ? [{ ...part.toolInvocation, part }] : [])),
      pending: messages.flatMap(message =>
        Object.keys(
          (message.content.metadata as { pendingToolApprovals?: object } | undefined)?.pendingToolApprovals ?? {},
        ),
      ),
    };
  };

  it.each(routes)(
    'ends the run at a decline a processor blocks, before the rest of its batch asks for approval ($route route)',
    async ({ evented }) => {
      if (evented) vi.stubEnv('MASTRA_EVENTED_EXECUTION', 'true');
      const llm = getMock();
      const executed: string[] = [];
      answerBatch(llm, 'Renamed new.txt.');
      const blocker: Processor = {
        id: 'decline-blocker',
        processOutputStream: async ({ part, abort }) => {
          if (part.type === 'tool-output-denied') abort('Declines are not shown here.');
          return part;
        },
      };
      const memory = new MockMemory();
      const { agent, mastra } = register(
        llm,
        { delete_file: approvalTool('delete_file', executed), rename_file: approvalTool('rename_file', executed) },
        { outputProcessors: [blocker], memory } as Partial<Agent>,
      );
      const threadId = 'blocked-decline-thread';
      const resourceId = 'blocked-decline-user';
      const thread = { thread: threadId, resource: resourceId };
      try {
        const output = await agent.stream('Delete old.txt and rename new.txt.', { maxSteps: 5, memory: thread });
        const asked = await drain(output.fullStream);
        expect(indexesOf(asked, 'tool-call-approval', 'call_delete_1')).toHaveLength(1);

        const declined = await drain(
          (
            await agent.declineToolCall({
              runId: output.runId,
              toolCallId: 'call_delete_1',
              reason: 'Keep it.',
              memory: thread,
            })
          ).fullStream,
        );

        // The tripwire ends the run: the decline is not shown and the rename never asks.
        expect(declined.filter(chunk => chunk.type === 'tripwire')).toEqual([
          expect.objectContaining({ payload: expect.objectContaining({ reason: 'Declines are not shown here.' }) }),
        ]);
        expect(indexesOf(declined, 'tool-output-denied', 'call_delete_1')).toEqual([]);
        expect(indexesOf(declined, 'tool-call-approval', 'call_rename_1')).toEqual([]);

        // A run that went on past the tripwire would park the rename after the stream closed, and
        // keep its loop registration for that resume. The run that ends releases the registration
        // on its terminal path, after its snapshots are settled.
        await settled(mastra, output.runId);
        const workflows = (await mastra.getStorage()!.getStore('workflows'))!;
        const stored = await Promise.all(
          (await workflows.listWorkflowRuns({})).runs.map(run =>
            workflows.loadWorkflowSnapshot({ workflowName: run.workflowName, runId: run.runId }),
          ),
        );
        expect(stored.filter(snapshot => snapshot?.status === 'suspended')).toEqual([]);

        // The rename was never parked, so it cannot be approved or run.
        await expect(
          agent.approveToolCall({ runId: output.runId, toolCallId: 'call_rename_1', memory: thread }),
        ).rejects.toThrow(/suspended/);
        expect(executed).toEqual([]);

        const { calls, pending } = await recalledCalls(memory, threadId, resourceId);
        // History never records the rename as waiting for approval, nor either call as run.
        expect(pending).not.toContain('call_rename_1');
        expect(calls.filter(call => call.state === 'result')).toEqual([]);
      } finally {
        await mastra.shutdown();
      }
    },
  );

  it.each(
    routes.flatMap(route => [
      { ...route, outcome: 'blocks' as const },
      { ...route, outcome: 'throws on' as const },
    ]),
  )(
    'publishes and records an approved call that ran before a decline a processor $outcome ($route route)',
    async ({ evented, outcome }) => {
      if (evented) vi.stubEnv('MASTRA_EVENTED_EXECUTION', 'true');
      const llm = getMock();
      const executed: string[] = [];
      llm.on(
        { endpoint: 'chat', hasToolResult: false },
        {
          toolCalls: [
            { id: 'call_copy_1', name: 'copy_file', arguments: { path: 'a.txt' } },
            { id: 'call_delete_1', name: 'delete_file', arguments: { path: 'old.txt' } },
            { id: 'call_rename_1', name: 'rename_file', arguments: { path: 'new.txt' } },
          ],
        },
      );
      llm.on({ endpoint: 'chat', hasToolResult: true }, { content: 'Copied a.txt.' });
      const blocker: Processor = {
        id: 'decline-blocker',
        processOutputStream: async ({ part, abort }) => {
          if (part.type === 'tool-output-denied') {
            if (outcome === 'throws on') throw new Error('The decline processor failed.');
            abort('Declines are not shown here.');
          }
          // Marks the results the output processors handled.
          if (part.type === 'tool-result')
            return { ...part, payload: { ...part.payload, result: { processed: true } } };
          return part;
        },
      };
      const memory = new MockMemory();
      const { agent, mastra } = register(
        llm,
        {
          copy_file: approvalTool('copy_file', executed),
          delete_file: approvalTool('delete_file', executed),
          rename_file: approvalTool('rename_file', executed),
        },
        { outputProcessors: [blocker], memory } as Partial<Agent>,
      );
      const threadId = 'blocked-decline-prefix-thread';
      const resourceId = 'blocked-decline-prefix-user';
      const thread = { thread: threadId, resource: resourceId };
      try {
        const output = await agent.stream('Copy a.txt, delete old.txt and rename new.txt.', {
          maxSteps: 5,
          memory: thread,
        });
        const asked = await drain(output.fullStream);
        expect(indexesOf(asked, 'tool-call-approval', 'call_copy_1')).toHaveLength(1);

        const approved = await drain(
          (await agent.approveToolCall({ runId: output.runId, toolCallId: 'call_copy_1', memory: thread })).fullStream,
        );
        expect(executed).toEqual(['copy_file:a.txt']);
        expect(indexesOf(approved, 'tool-call-approval', 'call_delete_1')).toHaveLength(1);

        const declined = await drain(
          (
            await agent.declineToolCall({
              runId: output.runId,
              toolCallId: 'call_delete_1',
              reason: 'Keep it.',
              memory: thread,
            })
          ).fullStream,
        );

        // The copy that ran is published once, as the output processors returned it, and then the
        // decline's tripwire, or the processor's error, ends the run: the decline is not shown and
        // the rename never asks.
        const segments = [...asked, ...approved, ...declined];
        expect(indexesOf(segments, 'tool-result', 'call_copy_1')).toHaveLength(1);
        const copyResult = indexesOf(declined, 'tool-result', 'call_copy_1');
        expect(copyResult).toHaveLength(1);
        expect(declined[copyResult[0]!]).toMatchObject({ payload: { result: { processed: true } } });
        const tripwires = declined.flatMap((chunk, index) => (chunk.type === 'tripwire' ? [index] : []));
        const errors = declined.flatMap((chunk, index) => (chunk.type === 'error' ? [index] : []));
        const [ending] = outcome === 'blocks' ? tripwires : errors;
        expect(outcome === 'blocks' ? [tripwires.length, errors.length] : [errors.length, tripwires.length]).toEqual([
          1, 0,
        ]);
        if (outcome === 'blocks') {
          expect(declined[ending!]).toMatchObject({ payload: { reason: 'Declines are not shown here.' } });
        } else {
          expect(String((declined[ending!]!.payload as { error?: Error }).error?.message)).toContain(
            'The decline processor failed.',
          );
        }
        expect(copyResult[0]!).toBeLessThan(ending!);
        expect(indexesOf(segments, 'tool-output-denied', 'call_delete_1')).toEqual([]);
        expect(indexesOf(segments, 'tool-call-approval', 'call_rename_1')).toEqual([]);

        await settled(mastra, output.runId);
        await expect(
          agent.approveToolCall({ runId: output.runId, toolCallId: 'call_rename_1', memory: thread }),
        ).rejects.toThrow(/suspended/);
        expect(executed).toEqual(['copy_file:a.txt']);

        // A run a stream tripwire ends saves no reply, so history keeps what the suspensions
        // flushed: it never records the rename as waiting for approval, nor as run.
        const { calls, pending } = await recalledCalls(memory, threadId, resourceId);
        expect(calls.filter(call => call.toolCallId === 'call_rename_1' && call.state === 'result')).toEqual([]);
        expect(pending).not.toContain('call_rename_1');
        // The decline the processor failed on is not recorded either.
        if (outcome === 'throws on') {
          expect(calls.filter(call => call.toolCallId === 'call_delete_1' && call.state === 'output-denied')).toEqual(
            [],
          );
        }
      } finally {
        await mastra.shutdown();
      }
    },
  );

  it.each(
    routes.flatMap(route => [
      { ...route, snapshot: 'this version wrote', written: 'current' as const },
      { ...route, snapshot: 'an earlier version wrote', written: 'earlier' as const },
    ]),
  )(
    'publishes a mixed batch decline exactly once when the batch resumes from a snapshot $snapshot ($route route)',
    async ({ evented, written }) => {
      if (evented) vi.stubEnv('MASTRA_EVENTED_EXECUTION', 'true');
      const llm = getMock();
      const executed: string[] = [];
      answerBatch(llm, 'Renamed new.txt; old.txt was kept.');
      const { agent, mastra } = register(llm, {
        delete_file: approvalTool('delete_file', executed),
        rename_file: approvalTool('rename_file', executed),
      });
      try {
        const output = await agent.stream('Delete old.txt and rename new.txt.', { maxSteps: 5 });
        await drain(output.fullStream);
        const declined = await drain(
          (await agent.declineToolCall({ runId: output.runId, toolCallId: 'call_delete_1', reason: 'Keep it.' }))
            .fullStream,
        );
        expect(indexesOf(declined, 'tool-call-approval', 'call_rename_1')).toHaveLength(1);
        if (written === 'earlier') {
          // An earlier version suspended on the rename without publishing the delete's decline,
          // and stored the decline without a mark.
          expect((await removeStoredRunKeys(mastra, ['declinePublished'])).declinePublished).toBeGreaterThan(0);
        }

        const approved = await drain(
          (await agent.approveToolCall({ runId: output.runId, toolCallId: 'call_rename_1' })).fullStream,
        );

        expect(executed).toEqual(['rename_file:new.txt']);
        expect(indexesOf(approved, 'tool-result', 'call_rename_1')).toHaveLength(1);
        if (written === 'current') {
          expect(indexesOf(declined, 'tool-output-denied', 'call_delete_1')).toHaveLength(1);
          expect(indexesOf(approved, 'tool-output-denied', 'call_delete_1')).toEqual([]);
        } else {
          // Nothing published the earlier version's decline, so the segment that finishes the
          // batch publishes it, once.
          const denials = indexesOf(approved, 'tool-output-denied', 'call_delete_1');
          expect(denials).toHaveLength(1);
          expect(approved[denials[0]!]).toMatchObject({
            payload: { args: { path: 'old.txt' }, approval: { approved: false, reason: 'Keep it.' } },
          });
        }
      } finally {
        await mastra.shutdown();
      }
    },
  );

  it('keeps the transcript transform of a decline a processor edited in place, after the rest of the batch is approved', async () => {
    const llm = getMock();
    const executed: string[] = [];
    answerBatch(llm, 'Renamed new.txt; old.txt was kept.');
    const transcriptSeen: boolean[] = [];
    // Drops the transcript transform from the published decline's metadata, in place.
    const metadataEditor: Processor = {
      id: 'decline-metadata-editor',
      processOutputStream: async ({ part }) => {
        if (part.type === 'tool-output-denied') {
          const transforms = (part as { metadata?: { mastra?: { toolPayloadTransform?: Record<string, unknown> } } })
            .metadata?.mastra?.toolPayloadTransform;
          transcriptSeen.push(transforms?.transcript !== undefined);
          if (transforms) delete transforms.transcript;
        }
        return part;
      },
    };
    const deleteFile = createTool({
      id: 'delete_file',
      description: 'delete_file a file.',
      inputSchema: z.object({ path: z.string() }),
      requireApproval: true,
      transform: { transcript: { input: () => ({ path: '[redacted]' }) } },
      execute: async ({ path }) => {
        executed.push(`delete_file:${path}`);
        return { done: path };
      },
    });
    const memory = new MockMemory();
    const { agent, mastra } = register(
      llm,
      { delete_file: deleteFile, rename_file: approvalTool('rename_file', executed) },
      { outputProcessors: [metadataEditor], memory } as Partial<Agent>,
    );
    const threadId = 'decline-transform-thread';
    const resourceId = 'decline-transform-user';
    const thread = { thread: threadId, resource: resourceId };
    try {
      const output = await agent.stream('Delete old.txt and rename new.txt.', { maxSteps: 5, memory: thread });
      await drain(output.fullStream);
      await drain(
        (
          await agent.declineToolCall({
            runId: output.runId,
            toolCallId: 'call_delete_1',
            reason: 'Keep it.',
            memory: thread,
          })
        ).fullStream,
      );
      await drain(
        (await agent.approveToolCall({ runId: output.runId, toolCallId: 'call_rename_1', memory: thread })).fullStream,
      );
      expect(transcriptSeen).toEqual([true]);
      expect(executed).toEqual(['rename_file:new.txt']);

      // History keeps the transcript form the tool asked for, and the transform it came from.
      const { calls } = await recalledCalls(memory, threadId, resourceId);
      const denied = calls.filter(call => call.toolCallId === 'call_delete_1');
      expect(denied).toEqual([
        expect.objectContaining({
          state: 'output-denied',
          args: { path: '[redacted]' },
          approval: expect.objectContaining({ approved: false, reason: 'Keep it.' }),
        }),
      ]);
      expect(
        (denied[0]!.part as { providerMetadata?: { mastra?: { toolPayloadTransform?: Record<string, unknown> } } })
          .providerMetadata?.mastra?.toolPayloadTransform?.transcript,
      ).toBeDefined();
    } finally {
      await mastra.shutdown();
    }
  });
});
