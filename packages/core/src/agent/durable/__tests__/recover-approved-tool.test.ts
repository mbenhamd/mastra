/**
 * Recovery of a run whose process stopped after a tool was approved.
 *
 * An approved tool that finished must not run again, and an answer must only ever reach the call it
 * was given for. On storage v1 the loop's own row stays at the suspension it was resumed from
 * (PF-2216), so the row its iterations share has to say how far the run got.
 */
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { afterEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import { DurableStepIds } from '../constants';
import { createGate, createRestartScenario, findRow, loadGraph } from './restart-harness';
import type { CoreGraph } from './restart-harness';

type Call = { id: string; tool: 'pay' | 'note' };

/** One model turn per entry: the calls it makes, or none for the final answer. */
type Turns = Call[][];

const pay = (id: string): Call => ({ id, tool: 'pay' });
const note = (id: string): Call => ({ id, tool: 'note' });

/** Where the first process stops: inside a tool call, before a model turn, or inside the final answer. */
type StopIn = { call: string } | { turn: number } | 'final answer';

const kinds = ['durable', 'evented'] as const;
const storageVersions = [1, 2] as const;
const engines = kinds.flatMap(kind => storageVersions.map(storageVersion => ({ kind, storageVersion })));

let runs = 0;

function approvalScenario({
  kind,
  storageVersion,
  turns,
  stopIn,
  hold,
  onRecoveredChunk,
}: {
  kind: (typeof kinds)[number];
  storageVersion: (typeof storageVersions)[number];
  turns: Turns;
  stopIn?: StopIn;
  hold?: Parameters<typeof createRestartScenario>[0]['hold'];
  onRecoveredChunk?: Parameters<typeof createRestartScenario>[0]['onRecoveredChunk'];
}) {
  const runId = `recover-approved-${++runs}`;
  const gate = createGate();
  /** `<process>:<tool call>` for every tool execution, in order. */
  const executed: string[] = [];
  const storages = new Map<number, InstanceType<CoreGraph['InMemoryStore']>>();
  const build = ({ core, generation, storage }: { core: CoreGraph; generation: number; storage: any }) => {
    storages.set(generation, storage);
    const execute = async (_input: unknown, context: any) => {
      const id = context?.agent?.toolCallId as string;
      executed.push(`${generation}:${id}`);
      if (generation === 1 && typeof stopIn === 'object' && stopIn.call === id) await gate.wait();
      return { ok: true };
    };
    return new core.Agent({
      id: 'paying-agent',
      name: 'paying-agent',
      instructions: 'Use your tools.',
      model: new MockLanguageModelV2({
        doStream: async ({ prompt }) => {
          const answered = prompt.filter(message => message.role === 'tool').length;
          const turn = turns[answered];
          if (
            generation === 1 &&
            ((!turn && stopIn === 'final answer') ||
              (typeof stopIn === 'object' && 'turn' in stopIn && stopIn.turn === answered))
          ) {
            await gate.wait();
          }
          return {
            stream: convertArrayToReadableStream([
              { type: 'stream-start', warnings: [] },
              { type: 'response-metadata', id: `r-${answered}`, modelId: 'mock-model-id', timestamp: new Date(0) },
              ...(turn
                ? turn.map(call => ({ type: 'tool-call', toolCallId: call.id, toolName: call.tool, input: '{}' }))
                : [
                    { type: 'text-start', id: 't' },
                    { type: 'text-delta', id: 't', delta: 'done' },
                    { type: 'text-end', id: 't' },
                  ]),
              {
                type: 'finish',
                finishReason: turn ? 'tool-calls' : 'stop',
                usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              },
            ] as any[]),
            rawCall: { rawPrompt: null, rawSettings: {} },
          };
        },
      }),
      tools: {
        pay: core.createTool({
          id: 'pay',
          description: 'Needs approval',
          inputSchema: z.object({}),
          requireApproval: true,
          execute,
        }),
        note: core.createTool({ id: 'note', description: 'Runs at once', inputSchema: z.object({}), execute }),
      },
    });
  };
  const scenario = createRestartScenario({
    kind,
    runId,
    storageVersion,
    build,
    ...(hold ? { hold } : {}),
    ...(onRecoveredChunk ? { onRecoveredChunk } : {}),
  });
  /** The run's row of `workflowName`, as process `generation` has it stored now. */
  const stored = async (generation: number, workflowName: string) => {
    const workflows = await storages.get(generation)?.getStore('workflows');
    return workflows?.loadWorkflowSnapshot({ workflowName, runId });
  };
  /** The run's tool calls, as a process that only has the first one's storage reads them. */
  const observedToolCalls = async () => {
    const core = await loadGraph();
    const storage = storages.get(1)!;
    const agent = core.createDurableAgent({ agent: build({ core, generation: 0, storage }), storageVersion });
    void new core.Mastra({ logger: false, storage, agents: { [agent.id]: agent as any } });
    const observed = await agent.observe(runId);
    try {
      return observed.output.messageList.get.all
        .db()
        .flatMap(message => message.content.parts)
        .flatMap(part => (part.type === 'tool-invocation' ? [part.toolInvocation.toolCallId] : []));
    } finally {
      observed.cleanup();
    }
  };
  return { runId, gate, executed, scenario, stored, observedToolCalls };
}

/** Reads a stream until it asks for an approval, or ends. */
async function untilApprovalNeeded(stream: AsyncIterable<{ type: string }>) {
  for await (const chunk of stream) if (chunk.type === 'tool-call-approval') return;
}

describe('recovery after an approved tool', () => {
  let stop: (() => Promise<void>) | undefined;
  afterEach(() => stop?.());

  const start = (options: Parameters<typeof approvalScenario>[0]) => {
    const started = approvalScenario(options);
    stop = async () => {
      started.gate.release();
      await started.scenario.stop();
    };
    return started;
  };

  for (const engine of engines) {
    const name = `${engine.kind}, storage v${engine.storageVersion}`;

    it(`does not run the tool again when the final answer was cut off [${name}]`, async () => {
      const { runId, gate, executed, scenario } = start({ ...engine, turns: [[pay('a')]], stopIn: 'final answer' });
      const original = await scenario.start(async ({ agent }) => {
        await untilApprovalNeeded((await agent.stream('go', { runId })).fullStream);
        void agent.approveToolCall({ runId, toolCallId: 'a' });
      });
      await gate.reached;
      const recovered = await scenario.restart(await original.checkpoint());

      expect(executed).toEqual(['1:a']);
      expect(recovered.text).toBe('done');
      expect(recovered.streamErrors).toEqual([]);
    }, 30_000);

    it(`goes on from the iteration that was cut off, not from the approval [${name}]`, async () => {
      const { runId, gate, executed, scenario } = start({
        ...engine,
        turns: [[pay('a')], [note('b')], [note('c')]],
        stopIn: { call: 'c' },
      });
      const original = await scenario.start(async ({ agent }) => {
        await untilApprovalNeeded((await agent.stream('go', { runId })).fullStream);
        void agent.approveToolCall({ runId, toolCallId: 'a' });
      });
      await gate.reached;
      const recovered = await scenario.restart(await original.checkpoint());

      expect(executed).toEqual(['1:a', '1:b', '1:c', '2:c']);
      expect(recovered.text).toBe('done');
      expect(recovered.streamErrors).toEqual([]);
    }, 30_000);

    it(`runs neither of two approved tools again [${name}]`, async () => {
      const { runId, gate, executed, scenario } = start({
        ...engine,
        turns: [[note('n')], [pay('a')], [pay('b')]],
        stopIn: 'final answer',
      });
      const original = await scenario.start(async ({ agent }) => {
        await untilApprovalNeeded((await agent.stream('go', { runId })).fullStream);
        await untilApprovalNeeded((await agent.approveToolCall({ runId, toolCallId: 'a' })).fullStream);
        void agent.approveToolCall({ runId, toolCallId: 'b' });
      });
      await gate.reached;
      const recovered = await scenario.restart(await original.checkpoint());

      expect(executed).toEqual(['1:n', '1:a', '1:b']);
      expect(recovered.text).toBe('done');
      expect(recovered.streamErrors).toEqual([]);
    }, 30_000);

    it(`runs again only the call that was cut off in a turn with two approvals [${name}]`, async () => {
      const { runId, gate, executed, scenario } = start({
        ...engine,
        turns: [[pay('a'), pay('b')]],
        stopIn: { call: 'b' },
      });
      const original = await scenario.start(async ({ agent }) => {
        await untilApprovalNeeded((await agent.stream('go', { runId })).fullStream);
        await untilApprovalNeeded((await agent.approveToolCall({ runId, toolCallId: 'a' })).fullStream);
        void agent.approveToolCall({ runId, toolCallId: 'b' });
      });
      await gate.reached;
      const recovered = await scenario.restart(await original.checkpoint());

      expect(executed).toEqual(['1:a', '1:b', '2:b']);
      expect(recovered.text).toBe('done');
      expect(recovered.streamErrors).toEqual([]);
    }, 30_000);
  }

  // Each iteration of the default engine writes over the row of the one before.
  for (const storageVersion of storageVersions)
    it(`gives another process the newest iteration's transcript [storage v${storageVersion}]`, async () => {
      const { runId, gate, scenario, observedToolCalls } = start({
        kind: 'durable',
        storageVersion,
        turns: [[pay('a')], [note('b')]],
        stopIn: 'final answer',
      });
      await scenario.start(async ({ agent }) => {
        await untilApprovalNeeded((await agent.stream('go', { runId })).fullStream);
        void agent.approveToolCall({ runId, toolCallId: 'a' });
      });
      await gate.reached;

      expect(await observedToolCalls()).toEqual(['a', 'b']);
    }, 30_000);

  // Storage v1 only: a v2 restart needs a gate checkpoint (see restart-harness).
  for (const { title, turns } of [
    { title: 'the next iteration', turns: [[pay('a')], [pay('b')]] },
    { title: 'the same iteration', turns: [[pay('a'), pay('b')]] },
  ])
    it(`waits for the approval of a call in ${title}, wherever the process stopped`, async () => {
      const { runId, executed, scenario, stored } = start({ kind: 'durable', storageVersion: 1, turns });
      const original = await scenario.start(async ({ agent }) => {
        await untilApprovalNeeded((await agent.stream('go', { runId })).fullStream);
        await untilApprovalNeeded((await agent.approveToolCall({ runId, toolCallId: 'a' })).fullStream);
      });
      await original.settled;
      await expect.poll(() => stored(1, DurableStepIds.AGENTIC_LOOP)).toMatchObject({ status: 'suspended' });

      // The loop's own row says `running`, but still names the call that was already approved.
      const afterApproval = original.checkpoints.filter(checkpoint => {
        const loop = findRow(checkpoint, DurableStepIds.AGENTIC_LOOP, runId)?.snapshot;
        return loop?.status === 'running' && loop.resumeLabels?.a;
      });
      expect(afterApproval.length).toBeGreaterThan(3);

      let generation = 1;
      for (const checkpoint of afterApproval) {
        generation++;
        executed.length = 0;
        // The recovered stream stays open while the run waits for the answer, so watch the stored run.
        void scenario.restart(checkpoint).catch(() => {});
        await expect
          .poll(() => stored(generation, DurableStepIds.AGENTIC_LOOP), { timeout: 5_000 })
          .toMatchObject({ status: 'suspended', resumeLabels: { b: {} } });

        const iteration = findRow(checkpoint, DurableStepIds.AGENTIC_EXECUTION, runId)!.snapshot;
        // Until the approved call's own iteration stores what it did, a recovery can't know it ran.
        const approvedCallIsUnsettled = !!iteration.resumeLabels?.a;
        expect(executed).toEqual(approvedCallIsUnsettled ? [`${generation}:a`] : []);
      }
    }, 60_000);

  // R2-2: evented recovery when a crash lands after the approved tool finished (same iteration).
  for (const storageVersion of storageVersions)
    it(`recovers an evented run that crashed after an approved tool finished [storage v${storageVersion}]`, async () => {
      let approvedB = false;
      const v2Cut = createGate();
      const { runId, executed, scenario } = start({
        kind: 'evented',
        storageVersion,
        turns: [[pay('a')], [pay('b')]],
        // On v1, cut inside the nested iteration once `durable-tool-call` saved `a`'s success
        // while the parent loop still holds the accepted resume for `a`.
        ...(storageVersion === 1
          ? {
              hold: {
                workflowName: DurableStepIds.AGENTIC_EXECUTION,
                when: snapshot =>
                  snapshot.status === 'running' &&
                  (snapshot.context?.[DurableStepIds.TOOL_CALL] as any)?.status === 'success',
              },
            }
          : {}),
        onRecoveredChunk: (chunk, graph) => {
          if (!approvedB && chunk.type === 'tool-call-approval' && chunk.payload?.toolCallId === 'b') {
            approvedB = true;
            void (graph as any).agent.approveToolCall({ runId, toolCallId: 'b' });
          }
        },
      });
      const original = await scenario.start(async ({ agent, workflows }) => {
        if (storageVersion === 2) {
          let held = false;
          const origMerge = workflows.mergeWorkflowRunStepResult.bind(workflows);
          workflows.mergeWorkflowRunStepResult = async (input: any) => {
            const res = await origMerge(input);
            if (
              !held &&
              input?.workflowName === DurableStepIds.AGENTIC_EXECUTION &&
              input?.stepId === DurableStepIds.TOOL_CALL &&
              input?.result?.status === 'success'
            ) {
              held = true;
              await v2Cut.wait();
            }
            return res;
          };
          for (const method of ['appendWorkflowRunEntries', 'appendWorkflowRunEntriesContinuing'] as const) {
            const origWrite = workflows[method].bind(workflows);
            workflows[method] = async (input: any) => {
              const res = await origWrite(input);
              if (
                !held &&
                input?.workflowName === DurableStepIds.AGENTIC_EXECUTION &&
                input?.steps?.[DurableStepIds.TOOL_CALL]?.status === 'success'
              ) {
                held = true;
                await v2Cut.wait();
              }
              return res;
            };
          }
        }
        await untilApprovalNeeded((await agent.stream('go', { runId })).fullStream);
        void agent.approveToolCall({ runId, toolCallId: 'a' });
      });
      try {
        await (storageVersion === 1 ? original.held : v2Cut.reached);
        const recovered = await scenario.restart(await original.checkpoint());
        expect(approvedB).toBe(true);
        expect(recovered.streamErrors).toEqual([]);
        expect(recovered.text).toBe('done');
        expect(executed).toEqual(['1:a', '2:b']);
      } finally {
        v2Cut.release();
      }
    }, 30_000);

  // R2-3: storage v1 recovery between iterations preserves `__workflowKind` so the next approval succeeds.
  it('approves a call after storage v1 recovery between iterations', async () => {
    let approvedB = false;
    const { runId, executed, scenario } = start({
      kind: 'durable',
      storageVersion: 1,
      turns: [[note('n')], [pay('b')]],
      // Cut late in iteration 1: a step's pruned output is stored and becomes the next iteration's input.
      hold: {
        workflowName: DurableStepIds.AGENTIC_EXECUTION,
        when: snapshot =>
          snapshot.status === 'running' &&
          (snapshot.context?.[DurableStepIds.IS_TASK_COMPLETE] as any)?.status === 'success',
      },
      onRecoveredChunk: (chunk, graph) => {
        if (!approvedB && chunk.type === 'tool-call-approval' && chunk.payload?.toolCallId === 'b') {
          approvedB = true;
          void (graph as any).agent.approveToolCall({ runId, toolCallId: 'b' });
        }
      },
    });
    const original = await scenario.start(async ({ agent }) => {
      void agent.stream('go', { runId });
    });
    await original.held;
    const recovered = await scenario.restart(await original.checkpoint());
    expect(approvedB).toBe(true);
    expect(recovered.streamErrors).toEqual([]);
    expect(recovered.text).toBe('done');
    expect(executed).toEqual(['1:n', '2:b']);
  }, 30_000);
});
