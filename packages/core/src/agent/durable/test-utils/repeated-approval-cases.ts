/**
 * Shared cases for an agent run that waits for an approval in more than one loop iteration. The
 * iterations of the default engine use one nested row, so run them against every store: Postgres never
 * reopens a storage v1 run it stored as ended.
 */
import type { LanguageModelV2StreamPart } from '@ai-sdk/provider-v5';
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { describe, expect, it, onTestFinished, vi } from 'vitest';
import { z } from 'zod/v4';
import { Mastra } from '../../../mastra';
import type { MastraCompositeStore } from '../../../storage';
import { createTool } from '../../../tools';
import type { ShouldPersistSnapshotFn } from '../../../workflows/types';
import { Agent } from '../../agent';
import { createDurableAgent } from '../create-durable-agent';
import { createEventedAgent } from '../create-evented-agent';

const usage = { inputTokens: 1, outputTokens: 1, totalTokens: 2 };
const calls = ['a', 'b', 'c'];

/** Reads a stream up to the approval it asks for, or to its end. */
async function read(stream: AsyncIterable<any>): Promise<string> {
  for await (const chunk of stream) {
    if (chunk.type === 'error') throw chunk.payload.error;
    if (chunk.type === 'tool-call-approval') return `asks for ${chunk.payload.toolCallId}`;
    if (chunk.type === 'finish') return chunk.payload.output.text;
  }
  return 'ended without an answer';
}

export function describeRepeatedApprovalCases({
  createStorage,
}: {
  createStorage: () => Promise<MastraCompositeStore>;
}) {
  describe.each([
    { kind: 'durable', storageVersion: 1 },
    { kind: 'durable', storageVersion: 2 },
    { kind: 'evented', storageVersion: 1 },
    { kind: 'evented', storageVersion: 2 },
  ] as const)('$kind agent on storage v$storageVersion', ({ kind, storageVersion }) => {
    async function setup(shouldPersistSnapshot?: ShouldPersistSnapshotFn, requireApproval = true) {
      const executed: string[] = [];
      const agent = new Agent({
        id: 'paying-agent',
        name: 'paying-agent',
        instructions: 'Pay.',
        // Calls the tool once per iteration, and answers after the last call.
        model: new MockLanguageModelV2({
          doStream: async ({ prompt }) => {
            const next = calls[prompt.filter(message => message.role === 'tool').length];
            const turn: LanguageModelV2StreamPart[] = next
              ? [
                  { type: 'tool-call', toolCallId: next, toolName: 'pay', input: '{}' },
                  { type: 'finish', finishReason: 'tool-calls', usage },
                ]
              : [
                  { type: 'text-start', id: 'text' },
                  { type: 'text-delta', id: 'text', delta: 'done' },
                  { type: 'text-end', id: 'text' },
                  { type: 'finish', finishReason: 'stop', usage },
                ];
            return { stream: convertArrayToReadableStream([{ type: 'stream-start', warnings: [] }, ...turn]) };
          },
        }),
        tools: {
          pay: createTool({
            id: 'pay',
            description: 'Needs approval',
            inputSchema: z.object({}),
            requireApproval,
            execute: async (_input, context) => {
              executed.push(context.agent!.toolCallId);
              return { ok: true };
            },
          }),
        },
      });
      const durable = (kind === 'durable' ? createDurableAgent : createEventedAgent)({
        agent,
        storageVersion,
        cleanupTimeoutMs: 10,
        ...(shouldPersistSnapshot ? { shouldPersistSnapshot } : {}),
      });
      const mastra = new Mastra({ logger: false, storage: await createStorage(), agents: { agent: durable as any } });
      onTestFinished(() => mastra.shutdown());
      if (kind === 'evented') await mastra.startWorkers();

      return async (runId: string) => {
        // An id is refused until the run that used it before is cleaned up.
        const started = await vi.waitFor(() => durable.stream('Pay', { runId }), { timeout: 10_000 });
        const seen = [await read(started.fullStream as AsyncIterable<any>)];
        if (requireApproval) {
          for (const toolCallId of calls) {
            const approved = await durable.approveToolCall({ runId, toolCallId });
            seen.push(await read(approved.fullStream as AsyncIterable<any>));
          }
        }
        return { seen, executed: executed.splice(0) };
      };
    }
    const once = { seen: ['asks for a', 'asks for b', 'asks for c', 'done'], executed: calls };

    it('runs a call approved in each iteration once, also when the run id is used again', async () => {
      const payAll = await setup();
      const runId = `repeated-approval-${kind}-${storageVersion}`;
      expect(await payAll(runId)).toEqual(once);
      expect(await payAll(runId)).toEqual(once);
    }, 60_000);

    // Evented agents ignore the policy.
    it.runIf(kind === 'durable').each<[string, ShouldPersistSnapshotFn]>([
      ['every status', () => true],
      ['every status but running', ({ workflowStatus }) => workflowStatus !== 'running'],
      ['only suspended', ({ workflowStatus }) => workflowStatus === 'suspended'],
      [
        'only suspended and success',
        ({ workflowStatus }) => workflowStatus === 'suspended' || workflowStatus === 'success',
      ],
    ])(
      'runs a call approved in each iteration once when the policy stores %s',
      async (name, policy) => {
        const payAll = await setup(policy);
        expect(await payAll(`repeated-approval-${name.replaceAll(' ', '-')}-${storageVersion}`)).toEqual(once);
      },
      60_000,
    );

    it.runIf(kind === 'durable' && storageVersion === 2)(
      'completes multiple non-approval iterations when the policy stores only success',
      async () => {
        const payAll = await setup(({ workflowStatus }) => workflowStatus === 'success', false);
        expect(await payAll(`repeated-no-approval-only-success-v${storageVersion}`)).toEqual({
          seen: ['done'],
          executed: calls,
        });
      },
      60_000,
    );
  });
}
