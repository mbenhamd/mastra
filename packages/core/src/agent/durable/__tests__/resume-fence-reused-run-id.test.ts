/**
 * An abort refuses a later answer to the suspension it stopped. The refusal names that execution, so a later run that
 * reuses the caller-supplied run id stays resumable and keeps its snapshot.
 */
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { afterEach, assert, beforeEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';
import { EventEmitterPubSub } from '../../../events/event-emitter';
import { Mastra } from '../../../mastra';
import { MockMemory } from '../../../memory/mock';
import { RequestContext } from '../../../request-context';
import { InMemoryStore } from '../../../storage';
import { RunFenceConflictError } from '../../../storage/run-fencing';
import { createTool } from '../../../tools';
import { Agent } from '../../agent';
import { subscribeToAbortRequests } from '../../streams/abort-transport';
import { AGENT_STREAM_TOPIC } from '../../streams/constants';
import { agentThreadStreamRuntime } from '../../thread-stream-runtime';
import { ensureRemoteAbortListener, requestBoundAcknowledgedAbort } from '../abort-transport';
import { AgentControlEventTypes, AgentStreamEventTypes, DurableStepIds } from '../constants';
import { DurableAgent } from '../durable-agent';
import { EventedAgent } from '../evented-agent';
import { ExecutionFence, resolveLeaseProvider, setExecutionClaim } from '../execution-fence';
import { deleteRunRegistryEntry, getRunRegistryEntry, setRunRegistryEntry } from '../run-registry';
import { createDurableAgentStream } from '../stream-adapter';

const TOOL_CALL_ID = 'call-1';
const MEMORY = { resource: 'customer', thread: 'transfers' };

/** Repeatable pseudo-random numbers in [0, 1) (mulberry32). */
function seededRandom(seed: number) {
  let state = seed;
  return () => {
    state = (state + 0x6d2b79f5) | 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4294967296;
  };
}

/** Asks for the gated tool with the amount of the user's request, then answers once its result is in the prompt. */
function approvalModel() {
  return new MockLanguageModelV2({
    doStream: async ({ prompt }) => ({
      rawCall: { rawPrompt: null, rawSettings: {} },
      warnings: [],
      stream: convertArrayToReadableStream([
        { type: 'stream-start', warnings: [] },
        { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
        ...(prompt.some(message => message.role === 'tool')
          ? [
              { type: 'text-start' as const, id: 'text-1' },
              { type: 'text-delta' as const, id: 'text-1', delta: 'done' },
              { type: 'text-end' as const, id: 'text-1' },
              {
                type: 'finish' as const,
                finishReason: 'stop' as const,
                usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              },
            ]
          : [
              {
                type: 'tool-call' as const,
                toolCallId: TOOL_CALL_ID,
                toolName: 'transfer',
                input: JSON.stringify({ amount: Number(/Transfer (\d+)/.exec(JSON.stringify(prompt))![1]) }),
              },
              {
                type: 'finish' as const,
                finishReason: 'tool-calls' as const,
                usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              },
            ]),
      ]),
    }),
  });
}

/** Counts across engines: they share one process, and a late timer of a run finds the next one by its id. */
let tests = 0;

const ENGINES = ['native-default', 'native-evented', 'durable', 'evented'] as const;

describe.each(ENGINES.flatMap(engine => ([1, 2] as const).map(storageVersion => [engine, storageVersion] as const)))(
  'resume fence and reused run ids [%s, storage v%i]',
  (engine, storageVersion) => {
    let pubsub: EventEmitterPubSub;
    let storage: InMemoryStore;
    let mastra: Mastra;
    let agent: Agent<any, any, any>;
    let transfers: number[];
    let runId: string;

    /** An agent on its own server: its own bus, the shared storage. With `memory` its runs can be on a thread. */
    function createServer(
      bus: EventEmitterPubSub,
      {
        memory = false,
        hideMemoryStorage = false,
        processors = false,
        model,
        recovery,
        store = storage,
      }: {
        memory?: boolean;
        hideMemoryStorage?: boolean;
        processors?: boolean;
        model?: any;
        recovery?: { durableAgents: 'auto' | 'off' };
        store?: InMemoryStore;
      } = {},
    ) {
      const transfer = createTool({
        id: 'transfer',
        description: 'Transfer an approved amount',
        inputSchema: z.object({ amount: z.number() }),
        requireApproval: true,
        execute: async ({ amount }) => {
          transfers.push(amount);
          return { transferred: amount };
        },
      });
      const memoryInstance = memory ? new MockMemory({ storage: store, options: { lastMessages: false } }) : undefined;
      if (memoryInstance && hideMemoryStorage) {
        Object.defineProperty(memoryInstance, '_storage', {
          value: (memoryInstance as any)._storage,
          enumerable: false,
          writable: true,
          configurable: true,
        });
      }
      const config = {
        id: 'teller',
        name: 'Teller',
        instructions: 'Transfer money once approved.',
        model: model ?? approvalModel(),
        tools: { transfer },
        // Without history no memory processor needs state of this process, so another server can resume its runs.
        ...(memoryInstance ? { memory: memoryInstance } : {}),
        ...(processors ? { inputProcessors: [{ id: 'passes', processInputStep: () => undefined }] } : {}),
      };
      const served: Agent<any, any, any> =
        engine === 'durable'
          ? new DurableAgent({ agent: new Agent(config), pubsub: bus, storageVersion })
          : engine === 'evented'
            ? new EventedAgent({ agent: new Agent(config), pubsub: bus, storageVersion })
            : new Agent({
                ...config,
                durable: { executionEngine: engine === 'native-evented' ? 'evented' : 'default', storageVersion },
              });
      return {
        agent: served,
        mastra: new Mastra({
          agents: { teller: served },
          storage: store,
          pubsub: bus,
          ...(recovery ? { recovery } : {}),
          logger: false,
        }),
      };
    }

    beforeEach(() => {
      pubsub = new EventEmitterPubSub();
      storage = new InMemoryStore();
      transfers = [];
      // Tests get the same generated ids each time, so only their run ids keep a late timer of one out of the next.
      runId = `caller-supplied-run-${++tests}`;
      ({ agent, mastra } = createServer(pubsub));
    });

    afterEach(async () => {
      await mastra.shutdown();
      await pubsub.close();
    });

    /** Runs `use` with a second server over the same storage, as another process of the deployment is. */
    async function onOtherServer(
      use: (other: ReturnType<typeof createServer>) => Promise<void>,
      options?: Parameters<typeof createServer>[1],
    ) {
      const bus = new EventEmitterPubSub();
      const other = createServer(bus, options);
      try {
        await use(other);
      } finally {
        await other.mastra.shutdown();
        await bus.close();
      }
    }

    async function streamToApproval(on = agent, options: { memory?: typeof MEMORY } = {}, amount = 5) {
      const run = await on.stream(`Transfer ${amount}`, { runId, ...options });
      let asked = false;
      for await (const chunk of run.fullStream) {
        if (chunk.type !== 'tool-call-approval') continue;
        asked = true;
        break;
      }
      expect(asked).toBe(true);
      return run as typeof run & { cleanup?: () => void; abort: () => Promise<void> };
    }

    async function approve(on = agent, options: { memory?: typeof MEMORY } = {}) {
      const resumed = await on.approveToolCall({ runId, toolCallId: TOOL_CALL_ID, ...options });
      const types: string[] = [];
      for await (const chunk of resumed.fullStream) types.push(chunk.type);
      return types;
    }

    const storedRun = async () =>
      (await storage.getStore('workflows'))!.getWorkflowRunById({
        runId,
        workflowName: DurableStepIds.AGENTIC_LOOP,
      });

    async function storedStatus(): Promise<string | undefined> {
      const snapshot = (await storedRun())?.snapshot;
      return (typeof snapshot === 'string' ? JSON.parse(snapshot) : snapshot)?.status;
    }

    /** The approval prompt shows before the suspension is stored. */
    const suspensionStored = () => vi.waitFor(async () => expect(await storedStatus()).toBe('suspended'));

    /** An id can be used again once no stored run has it. An aborted run may have stayed, canceled. */
    async function dropStoredRun() {
      const workflows = (await storage.getStore('workflows'))!;
      for (const workflowName of [DurableStepIds.AGENTIC_LOOP, DurableStepIds.AGENTIC_EXECUTION]) {
        await workflows.deleteWorkflowRunById({ runId, workflowName });
      }
    }

    /** The error id an approval was refused with, or the chunks of the run it resumed. */
    const answerOf = (approving: Promise<string[]>) => approving.catch((error: { id?: string }) => error.id ?? error);

    it('refuses the approval of an aborted run and drops its snapshot', async () => {
      const run = await streamToApproval();

      expect(agent.abortRunStream(runId)).toBe(true);

      await expect(approve()).rejects.toMatchObject({ id: 'AGENT_RESUME_ABORTED_RUN' });
      await expect(approve()).rejects.toMatchObject({ id: 'AGENT_RESUME_ABORTED_RUN' });
      expect(transfers).toEqual([]);
      expect(await storedRun()).toBeFalsy();
      run.cleanup?.();
    });

    it.skipIf(engine !== 'durable' || storageVersion !== 1)(
      'does not delete a replacement canceled execution row created during stopped-run cleanup',
      async () => {
        const run = await streamToApproval();
        expect(agent.abortRunStream(runId)).toBe(true);
        await vi.waitFor(async () => {
          await expect(storedRun()).resolves.toMatchObject({ snapshot: { status: 'canceled' } });
        });

        const workflows = await storage.getStore('workflows');
        assert.isDefined(workflows);
        const oldExecution = await workflows.getWorkflowRunById({
          workflowName: DurableStepIds.AGENTIC_EXECUTION,
          runId,
        });
        assert.isDefined(oldExecution);
        const oldSnapshot =
          typeof oldExecution.snapshot === 'string' ? JSON.parse(oldExecution.snapshot) : oldExecution.snapshot;
        const oldInput = oldSnapshot.context?.input ?? {};
        const oldBindingId = oldInput.runtimeBindingId;
        expect(oldBindingId).toBeTypeOf('string');
        const oldExecutionGeneration = oldSnapshot.executionGeneration;
        expect(oldExecutionGeneration).toBeTypeOf('string');

        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_EXECUTION,
          runId,
          resourceId: oldExecution.resourceId,
          snapshot: {
            ...oldSnapshot,
            status: 'canceled',
          },
        });

        const originalDelete = workflows.deleteWorkflowRunById.bind(workflows);
        let replacementPersisted = false;
        const deleteSpy = vi.spyOn(workflows, 'deleteWorkflowRunById').mockImplementation(async args => {
          if (!replacementPersisted && args.workflowName === DurableStepIds.AGENTIC_EXECUTION && args.runId === runId) {
            replacementPersisted = true;
            await workflows.persistWorkflowSnapshot({
              workflowName: DurableStepIds.AGENTIC_EXECUTION,
              runId,
              resourceId: oldExecution.resourceId,
              snapshot: {
                ...oldSnapshot,
                status: 'canceled',
                executionGeneration: `${oldExecutionGeneration}-replacement`,
                context: {
                  ...oldSnapshot.context,
                  input: {
                    ...oldInput,
                    runtimeBindingId: `${oldBindingId}-replacement`,
                  },
                },
              },
            });
          }
          return originalDelete(args);
        });

        try {
          await expect(approve()).rejects.toMatchObject({ id: 'AGENT_RESUME_ABORTED_RUN' });
        } finally {
          deleteSpy.mockRestore();
        }

        expect(replacementPersisted).toBe(true);
        await expect(
          workflows.getWorkflowRunById({
            workflowName: DurableStepIds.AGENTIC_EXECUTION,
            runId,
          }),
        ).resolves.toMatchObject({
          snapshot: {
            status: 'canceled',
            executionGeneration: `${oldExecutionGeneration}-replacement`,
          },
        });
        run.cleanup?.();
      },
    );

    // With storage v1 an evented run needs its iterations admitted by the store, which never admits one under the id of
    // a run it saw canceled.
    const cannotReuse = storageVersion === 1 && (engine === 'native-evented' || engine === 'evented');

    describe.runIf(cannotReuse).each([
      ['without memory', {}],
      ['on a thread', { memory: MEMORY }],
    ])('a run %s that takes the id of an aborted run', (_kind, memory) => {
      it.each(['the same server', 'another server'])('is refused on %s', async where => {
        ({ agent, mastra } = createServer(pubsub, { memory: true }));
        const stopped = await streamToApproval(agent, memory);
        await suspensionStored();
        await stopped.abort();
        expect(await answerOf(approve(agent, memory))).toBe('AGENT_RESUME_ABORTED_RUN');
        stopped.cleanup?.();

        const start = async (on: typeof agent) =>
          expect(await on.stream('Transfer 5', { runId, ...memory }).catch(error => error)).toMatchObject({
            id: 'DURABLE_AGENT_RUN_ID_CONFLICT',
          });
        if (where === 'another server') await onOtherServer(other => start(other.agent), { memory: true });
        else await start(agent);

        // Nothing is left of either run, and the thread takes the next one.
        expect((await (await storage.getStore('workflows'))!.listWorkflowRuns({})).runs).toEqual([]);
        runId = `${runId}-next`;
        const next = await streamToApproval(agent, memory);
        expect(await answerOf(approve(agent, memory))).toContain('finish');
        expect(transfers).toEqual([5]);
        next.cleanup?.();
      });
    });

    it('leaves no stored row of an aborted run, so its id can be told apart from one in use', async () => {
      const stopped = await streamToApproval();
      await suspensionStored();
      agent.abortRunStream(runId);
      await expect(approve()).rejects.toMatchObject({ id: 'AGENT_RESUME_ABORTED_RUN' });
      stopped.cleanup?.();

      expect((await (await storage.getStore('workflows'))!.listWorkflowRuns({})).runs).toEqual([]);
    });

    it.skipIf(cannotReuse).each(['stream', 'generate'] as const)(
      'allows a retry after topic deletion fails during %s startup',
      async method => {
        const stopped = await streamToApproval();
        await suspensionStored();
        // Publish the abort after the reader releases its topic. Once storage forgets the
        // canceled run, the next start has to clear that old abort before it can read.
        stopped.cleanup?.();
        await stopped.abort();
        expect(await storedStatus()).toBe('canceled');
        await dropStoredRun();

        const bus = agent.__getStreamBus()!.forRun(agent.__usesSharedRunLog()).pubsub;
        const clear = vi.spyOn(bus, 'clearTopicOrThrow').mockRejectedValueOnce(new Error('topic unavailable'));
        try {
          await expect(agent[method]('Transfer 7', { runId })).rejects.toThrow('topic unavailable');
          expect(clear).toHaveBeenCalledTimes(1);
          const later = await streamToApproval(agent, {}, 7);
          expect(clear).toHaveBeenCalledTimes(2);
          expect(await approve()).toContain('finish');
          expect(transfers).toEqual([7]);
          later.cleanup?.();
        } finally {
          clear.mockRestore();
        }
      },
    );

    it.skipIf(cannotReuse)('resumes a later run that reuses the id of an aborted run', async () => {
      const stopped = await streamToApproval();
      agent.abortRunStream(runId);
      await expect(approve()).rejects.toMatchObject({ id: 'AGENT_RESUME_ABORTED_RUN' });
      stopped.cleanup?.();

      const later = await streamToApproval();
      expect(await approve()).toContain('finish');

      expect(transfers).toEqual([5]);
      later.cleanup?.();
    });

    it.skipIf(cannotReuse)('leaves a run alone that reuses the id on another server', async () => {
      const stopped = await streamToApproval();
      agent.abortRunStream(runId);
      await expect(approve()).rejects.toMatchObject({ id: 'AGENT_RESUME_ABORTED_RUN' });
      stopped.cleanup?.();

      const otherBus = new EventEmitterPubSub();
      const other = createServer(otherBus);
      try {
        const later = await streamToApproval(other.agent);
        const refusal = await approve().then(
          () => undefined,
          error => error,
        );
        expect(refusal?.id).not.toBe('AGENT_RESUME_ABORTED_RUN');
        if (refusal) {
          expect(await storedRun()).toBeTruthy();
          expect(await approve(other.agent)).toContain('finish');
        }
        expect(transfers).toEqual([5]);
        later.cleanup?.();
      } finally {
        await other.mastra.shutdown();
        await otherBus.close();
      }
    });

    it('does not run the approved tool when the run is aborted while its resume is setting up', async () => {
      const run = await streamToApproval();

      const approving = approve();
      agent.abortRunStream(runId);

      // The resume was accepted before the abort, so it either ends as aborted or is refused.
      const outcome = await approving.catch((error: { id?: string }) => error.id);
      if (Array.isArray(outcome)) expect(outcome).not.toContain('tool-result');
      else expect(outcome).toBe('AGENT_RESUME_ABORTED_RUN');
      expect(transfers).toEqual([]);
      run.cleanup?.();
    });

    it('resumes a run whose id was aborted before any run used it', async () => {
      agent.abortRunStream(runId);

      const run = await streamToApproval();
      expect(await approve()).toContain('finish');

      expect(transfers).toEqual([5]);
      run.cleanup?.();
    });

    const isWrapper = engine === 'durable' || engine === 'evented';
    type ParkedRun = Awaited<ReturnType<typeof streamToApproval>>;
    const stops: Array<[string, (run: ParkedRun) => unknown]> = [
      ["the run's abort()", run => run.abort()],
      ["observe()'s abort()", async () => (await agent.observe(runId)).abort()],
      ['the server route', () => agent.__abortRunAcknowledged(runId)],
    ];

    describe.each(['without memory', 'on a thread'] as const)('a run %s', kind => {
      const memory = kind === 'on a thread' ? { memory: MEMORY } : {};
      // The thread that knows a run is parked drops its stored run with the abort, and other aborts leave it canceled.
      const stoppedInStorage = kind === 'on a thread' ? ['canceled', undefined] : ['canceled'];

      beforeEach(() => {
        ({ agent, mastra } = createServer(pubsub, { memory: true }));
      });

      it.each(stops)('is stopped for every server once %s settles', async (_how, stop) => {
        const run = await streamToApproval(agent, memory);
        await suspensionStored();

        await stop(run);

        // Storage has the abort, so another server refuses the approval too.
        expect(stoppedInStorage).toContain(await storedStatus());
        await onOtherServer(async other => expect(await answerOf(approve(other.agent, memory))).toBeTypeOf('string'), {
          memory: true,
        });
        expect(await answerOf(approve(agent, memory))).toBe('AGENT_RESUME_ABORTED_RUN');
        expect(transfers).toEqual([]);
        run.cleanup?.();
      });

      it("refuses an approval sent before the run's abort() settled", async () => {
        const run = await streamToApproval(agent, memory);
        await suspensionStored();

        const stopping = run.abort();
        const answer = answerOf(approve(agent, memory));
        await stopping;

        expect(await answer).toBe('AGENT_RESUME_ABORTED_RUN');
        expect(transfers).toEqual([]);
        run.cleanup?.();
      });

      it('is stopped for every server by abortRunStream(), which does not wait for storage', async () => {
        const run = await streamToApproval(agent, memory);
        await suspensionStored();

        expect(agent.abortRunStream(runId)).toBe(true);

        await vi.waitFor(async () => expect(stoppedInStorage).toContain(await storedStatus()));
        await onOtherServer(async other => expect(await answerOf(approve(other.agent, memory))).toBeTypeOf('string'), {
          memory: true,
        });
        expect(transfers).toEqual([]);
        run.cleanup?.();
      });

      it.each(stops.slice(0, 2))(
        'is stopped by %s even when the stop request reaches no other server',
        async (_how, stop) => {
          const run = await streamToApproval(agent, memory);
          await suspensionStored();
          const publish = vi.spyOn(pubsub, 'publish').mockRejectedValue(new Error('broker unavailable'));

          // The wrappers report the failed request once the run is stopped here.
          await Promise.resolve(stop(run)).catch(error => expect(error.message).toBe('broker unavailable'));
          publish.mockRestore();

          expect(stoppedInStorage).toContain(await storedStatus());
          expect(await answerOf(approve(agent, memory))).toBe('AGENT_RESUME_ABORTED_RUN');
          expect(transfers).toEqual([]);
          run.cleanup?.();
        },
      );

      it("is stopped by observe()'s abort() on a server that never ran it", async () => {
        const run = await streamToApproval(agent, memory);
        await suspensionStored();

        await onOtherServer(async other => (await other.agent.observe(runId)).abort(), { memory: true });

        expect(await storedStatus()).toBe('canceled');
        expect(await answerOf(approve(agent, memory))).toBe('AGENT_RESUME_ABORTED_RUN');
        expect(transfers).toEqual([]);
        run.cleanup?.();
      });

      it.skipIf(cannotReuse)(
        'leaves a later run with its id alone, whichever handle aborts the ended one',
        async () => {
          const stopped = await streamToApproval(agent, memory);
          await suspensionStored();
          const observed = await agent.observe(runId);
          // Its state left this process, as a finished stream's does after a while, before anyone aborted it.
          stopped.cleanup?.();
          await stopped.abort();
          expect(await answerOf(approve(agent, memory))).toBeTypeOf('string');
          await dropStoredRun();

          const later = await streamToApproval(agent, memory);
          await suspensionStored();
          await stopped.abort();
          await observed.abort();

          expect(await storedStatus()).toBe('suspended');
          expect(await answerOf(approve(agent, memory))).toContain('finish');
          expect(transfers).toEqual([5]);
          later.cleanup?.();
        },
      );

      it.skipIf(cannotReuse)(
        'keeps the run another server started with its id while its refusal was in progress',
        async () => {
          const stopped = await streamToApproval(agent, memory);
          await suspensionStored();
          await stopped.abort();
          expect(await answerOf(approve(agent, memory))).toBe('AGENT_RESUME_ABORTED_RUN');
          stopped.cleanup?.();

          const workflows = (await storage.getStore('workflows'))!;
          await onOtherServer(
            async other => {
              // The refusal of a second approval reads the stored run it is about to clean up only after the new run
              // is stored: each of its reads in turn is the one that waits for it.
              for (const heldRead of [1, 2, 3]) {
                let reads = 0;
                let later: ParkedRun | undefined;
                const read = vi.spyOn(workflows, 'getWorkflowRunById').mockImplementation(async function (args) {
                  if (args.workflowName === DurableStepIds.AGENTIC_LOOP && ++reads === heldRead) {
                    read.mockRestore();
                    later = await streamToApproval(other.agent, memory);
                    await suspensionStored();
                  }
                  return Object.getPrototypeOf(workflows).getWorkflowRunById.call(workflows, args);
                });
                const refused = await answerOf(approve(agent, memory));
                read.mockRestore();
                if (!later) {
                  expect(refused).toBeTypeOf('string');
                  continue;
                }
                // Either the approval was refused and left the new run as it was, or it named the new run and answered it.
                if (typeof refused === 'string') {
                  expect(await storedStatus()).toBe('suspended');
                  expect(await answerOf(approve(other.agent, memory))).toContain('finish');
                } else expect(refused).toContain('finish');
                expect(transfers).toEqual([5]);
                transfers.length = 0;
                later.cleanup?.();
              }
            },
            { memory: true },
          );
        },
      );

      it.skipIf(cannotReuse)(
        'keeps the run another server started with its id when storage fails to name it',
        async () => {
          const stopped = await streamToApproval(agent, memory);
          await suspensionStored();
          await stopped.abort();
          expect(await answerOf(approve(agent, memory))).toBe('AGENT_RESUME_ABORTED_RUN');
          stopped.cleanup?.();

          const workflows = (await storage.getStore('workflows'))!;
          await onOtherServer(
            async other => {
              const later = await streamToApproval(other.agent, memory);
              await suspensionStored();
              for (const failures of [1, 2]) {
                const read = vi.spyOn(workflows, 'getWorkflowRunById');
                for (let i = 0; i < failures; i++) read.mockRejectedValueOnce(new Error('storage unavailable'));
                expect(await answerOf(approve(agent, memory))).not.toContain('finish');
                read.mockRestore();
                expect(await storedStatus()).toBe('suspended');
              }
              expect(await answerOf(approve(other.agent, memory))).toContain('finish');
              expect(transfers).toEqual([5]);
              later.cleanup?.();
            },
            { memory: true },
          );
        },
      );
    });

    // A message can start a run on another bus than its agent's, which is also where the run is aborted.
    it.skipIf(isWrapper)('refuses the approval of an aborted run that has a bus of its own', async () => {
      ({ agent, mastra } = createServer(pubsub, { memory: true }));
      const bus = new EventEmitterPubSub();
      const sent = agent.sendSignal(
        { type: 'user', contents: 'Transfer 5' },
        {
          resourceId: MEMORY.resource,
          threadId: MEMORY.thread,
          ifIdle: { streamOptions: { runId, _pubsub: bus } as object },
        },
      );
      const accepted = await sent.accepted;
      expect(accepted).toMatchObject({ action: 'wake', runId });
      await suspensionStored();

      expect(agent.abortRunStream(runId)).toBe(true);

      expect(await answerOf(approve(agent, { memory: MEMORY }))).toBe('AGENT_RESUME_ABORTED_RUN');
      expect(transfers).toEqual([]);
      await bus.close();
    });

    it.skipIf(cannotReuse).each(Array.from({ length: 12 }, (_, seed) => seed))(
      'keeps every abort to its own run and pays each run at most once, whatever the order of events [seed %i]',
      async seed => {
        const random = seededRandom(seed);
        const pick = <T>(choices: readonly T[]) => choices[Math.floor(random() * choices.length)]!;
        const memory = pick([{}, { memory: MEMORY }]);
        ({ agent, mastra } = createServer(pubsub, { memory: true }));
        await onOtherServer(
          async other => {
            const servers = [agent, other.agent];
            // A native agent that keeps an ended run under the id can't answer another server's run with it.
            const answering = (on: typeof agent) => (isWrapper ? pick(servers) : on);
            const history: string[] = [];
            const endedHandles: Array<() => Promise<unknown>> = [];
            const stopped = new Set<number>();
            const hosts = new Set<typeof agent>();
            let started = 0;

            for (let turn = 0; turn < 4; turn++) {
              // Each run asks for an amount of its own, which tells whose tool ran.
              const amount = ++started;
              const server = pick(servers);
              history.push(`start ${amount} on server ${servers.indexOf(server)}`);
              await dropStoredRun();
              const run = await streamToApproval(server, memory, amount);
              await suspensionStored();
              hosts.add(server);
              const handles = [() => run.abort(), () => server.__abortRunAcknowledged(runId)];
              // A server that still has an ended run under the id observes that one.
              for (const observer of servers.filter(each => each === server || !hosts.has(each))) {
                const observed = await observer.observe(runId).catch(() => undefined);
                if (observed) handles.push(async () => observed.abort());
              }

              let parked = true;
              while (parked) {
                const step = pick(['approve', 'abort', 'approve and abort', 'abort an ended run', 'release'] as const);
                history.push(step);
                if (step === 'release') run.cleanup?.();
                if (step === 'abort an ended run' && endedHandles.length) await pick(endedHandles)();
                if (step === 'approve') {
                  const answer = await answerOf(approve(answering(server), memory));
                  // Refused by a server that can't resume it, or it paid.
                  if (typeof answer !== 'string') parked = false;
                  expect(
                    transfers.filter(paid => paid === amount),
                    history.join(),
                  ).toHaveLength(parked ? 0 : 1);
                  if (parked) expect(await storedStatus(), history.join()).toBe('suspended');
                }
                if (step === 'abort') {
                  await pick(handles)();
                  stopped.add(amount);
                  parked = false;
                }
                if (step === 'approve and abort') {
                  const racing = [() => answerOf(approve(answering(server), memory)), pick(handles)];
                  if (random() < 0.5) racing.reverse();
                  await Promise.all(racing.map(act => act()));
                  if (!transfers.includes(amount)) stopped.add(amount);
                  parked = false;
                }
              }
              const paid = [...transfers];
              for (const late of servers) await answerOf(approve(late, memory));
              expect(transfers, history.join()).toEqual(paid);
              run.cleanup?.();
              await new Promise(resolve => setTimeout(resolve, 20));
              endedHandles.push(() => run.abort(), ...handles.slice(2));
            }
            expect(new Set(transfers).size, history.join()).toBe(transfers.length);
            expect(
              transfers.filter(amount => stopped.has(amount)),
              history.join(),
            ).toEqual([]);
          },
          { memory: true },
        );
      },
      30_000,
    );

    it.runIf(isWrapper)('tells only a caller that proves the thread that another server aborted the run', async () => {
      ({ agent, mastra } = createServer(pubsub, { memory: true }));
      const run = await streamToApproval(agent, { memory: MEMORY });
      await suspensionStored();
      await onOtherServer(
        async other => {
          const strangers = [{}, { memory: { ...MEMORY, resource: 'somebody-else' } }];
          for (const stranger of strangers) {
            expect(await answerOf(approve(other.agent, stranger))).toBe('DURABLE_AGENT_RESUME_OWNER_MISMATCH');
          }
          await agent.__abortRunAcknowledged(runId);
          expect(await storedStatus()).toBe('canceled');
          for (const stranger of strangers) {
            expect(await answerOf(approve(other.agent, stranger))).toBe('DURABLE_AGENT_RESUME_OWNER_MISMATCH');
          }
          expect(await answerOf(approve(other.agent, { memory: MEMORY }))).toBe('AGENT_RESUME_ABORTED_RUN');
        },
        { memory: true },
      );
      run.cleanup?.();
    });

    it.runIf(isWrapper)('refuses a cold resume of an aborted run with processors as it does a live one', async () => {
      ({ agent, mastra } = createServer(pubsub, { memory: true, processors: true }));
      const run = await streamToApproval(agent, { memory: MEMORY });
      await suspensionStored();
      await onOtherServer(
        async other => {
          const unrecoverable = 'DURABLE_AGENT_RESUME_PROCESSOR_STATE_UNRECOVERABLE';
          expect(await answerOf(approve(other.agent, { memory: MEMORY }))).toBe(unrecoverable);
          await agent.__abortRunAcknowledged(runId);
          expect(await storedStatus()).toBe('canceled');
          expect(await answerOf(approve(other.agent, { memory: MEMORY }))).toBe(unrecoverable);
        },
        { memory: true, processors: true },
      );
      run.cleanup?.();
    });

    it.runIf(engine === 'durable' && storageVersion === 2)(
      'waits for a shared abort terminal before deleting a canceled run',
      async () => {
        const stopped = await streamToApproval();
        await suspensionStored();
        const runPubSub = agent.pubsub;
        const publish = runPubSub.publish.bind(runPubSub);
        let releaseTerminal!: () => void;
        const terminalGate = new Promise<void>(resolve => {
          releaseTerminal = resolve;
        });
        let terminalStarted = false;
        const publishSpy = vi.spyOn(runPubSub, 'publish').mockImplementation(async (topic, event, options) => {
          if (event.type === 'abort' && !terminalStarted) {
            terminalStarted = true;
            await terminalGate;
          }
          return publish(topic, event, options);
        });
        let refusalSettled = false;
        try {
          const stopping = stopped.abort();
          await vi.waitFor(() => expect(terminalStarted).toBe(true));

          const refusal = answerOf(approve()).then(answer => {
            refusalSettled = true;
            return answer;
          });
          await new Promise(resolve => setTimeout(resolve, 20));
          expect(refusalSettled).toBe(false);

          releaseTerminal();
          await stopping;
          expect(await refusal).toBe('AGENT_RESUME_ABORTED_RUN');
          expect(await storedRun()).toBeFalsy();
        } finally {
          releaseTerminal();
          publishSpy.mockRestore();
          stopped.cleanup?.();
        }
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 2)(
      'does not delete a parked run from deleteStoppedRun after another worker resumes it to running',
      async () => {
        const parked = await streamToApproval();
        await suspensionStored();
        const workflows = (await storage.getStore('workflows'))!;
        const stored = await workflows.getWorkflowRunById({ workflowName: DurableStepIds.AGENTIC_LOOP, runId });
        const snap = typeof stored?.snapshot === 'string' ? JSON.parse(stored.snapshot) : stored?.snapshot;
        const runtimeBindingId = snap?.context?.input?.runtimeBindingId as string;
        expect(runtimeBindingId).toBeTruthy();

        // Simulate another worker claiming and resuming the parked run to `running`.
        await workflows.updateWorkflowState({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          opts: { status: 'running' },
        });

        const deleted = await (agent as any).executionEngine.deleteStoppedRun(runId, runtimeBindingId, {
          guardedOnly: false,
        });
        expect(deleted).toBe(false);
        expect(await workflows.loadWorkflowRunStatus({ workflowName: DurableStepIds.AGENTIC_LOOP, runId })).toBe(
          'running',
        );
        parked.cleanup?.();
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 2)(
      'waits for a winning abort publication even when concurrent refusal read suspended before cancel',
      async () => {
        const stopped = await streamToApproval();
        await suspensionStored();
        const runPubSub = pubsub;
        const publish = runPubSub.publish.bind(runPubSub);
        let releaseTerminal!: () => void;
        const terminalGate = new Promise<void>(resolve => {
          releaseTerminal = resolve;
        });
        let terminalStarted = false;
        const publishSpy = vi.spyOn(runPubSub, 'publish').mockImplementation(async (topic, event: any, options) => {
          if (event?.type === 'abort' && !terminalStarted) {
            terminalStarted = true;
            await terminalGate;
          }
          return publish(topic, event, options);
        });

        // Hold the refusal's cancelParkedRun until the winning abort has already transitioned the row
        // to canceled and is mid-way through publishing its abort terminal.
        const engineRef = (agent as any).executionEngine;
        const origCancel = engineRef.cancelParkedRun.bind(engineRef);
        let cancelCalls = 0;
        let refusalEnteredCancel!: () => void;
        const refusalAtCancel = new Promise<void>(resolve => {
          refusalEnteredCancel = resolve;
        });
        let releaseRefusalCancel!: () => void;
        const refusalCancelGate = new Promise<void>(resolve => {
          releaseRefusalCancel = resolve;
        });
        const cancelSpy = vi.spyOn(engineRef, 'cancelParkedRun').mockImplementation(async (...args: any[]) => {
          cancelCalls++;
          if (cancelCalls === 2) {
            refusalEnteredCancel();
            await refusalCancelGate;
          }
          return origCancel(...args);
        });

        let refusalSettled = false;
        try {
          // Winning abort cancels the row and blocks inside terminal publish.
          const stopping = stopped.abort();
          await vi.waitFor(() => expect(terminalStarted).toBe(true));

          // Simulate a concurrent refusal whose initial loadRunSnapshot read 'suspended' right before cancel.
          const origLoad = engineRef.loadRunSnapshot.bind(engineRef);
          const loadSpy = vi.spyOn(engineRef, 'loadRunSnapshot').mockImplementationOnce(async (id: string) => {
            const snap = await origLoad(id);
            return snap ? { ...snap, status: 'suspended' } : snap;
          });

          const refusal = answerOf(approve()).then(answer => {
            refusalSettled = true;
            return answer;
          });
          await refusalAtCancel;
          releaseRefusalCancel();
          await new Promise(resolve => setTimeout(resolve, 30));
          // Refusal must NOT delete the canceled row or return before the winning abort finishes publishing.
          expect(refusalSettled).toBe(false);
          expect(await storedStatus()).toBe('canceled');

          releaseTerminal();
          await stopping;
          expect(await refusal).toBe('AGENT_RESUME_ABORTED_RUN');
          expect(await storedRun()).toBeFalsy();
          loadSpy.mockRestore();
        } finally {
          releaseRefusalCancel();
          releaseTerminal();
          cancelSpy.mockRestore();
          publishSpy.mockRestore();
          stopped.cleanup?.();
        }
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 2)(
      'retains a canceled row in deleteStoppedRun when the storage adapter lacks atomic status or execution-generation delete guards',
      async () => {
        const parked = await streamToApproval();
        await suspensionStored();
        const workflows = (await storage.getStore('workflows'))!;
        const stored = await workflows.getWorkflowRunById({ workflowName: DurableStepIds.AGENTIC_LOOP, runId });
        const snap = typeof stored?.snapshot === 'string' ? JSON.parse(stored.snapshot) : stored?.snapshot;
        const runtimeBindingId = snap?.context?.input?.runtimeBindingId as string;
        expect(runtimeBindingId).toBeTruthy();

        await workflows.updateWorkflowState({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          opts: { status: 'canceled' },
        });

        const guardedSpy = vi.spyOn(workflows, 'supportsGuardedRunDeletes').mockReturnValue(false);
        try {
          expect(
            await (agent as any).executionEngine.deleteStoppedRun(runId, runtimeBindingId, { guardedOnly: false }),
          ).toBe(false);
          expect(await workflows.loadWorkflowRunStatus({ workflowName: DurableStepIds.AGENTIC_LOOP, runId })).toBe(
            'canceled',
          );
        } finally {
          guardedSpy.mockRestore();
        }

        const genSpy = vi.spyOn(workflows, 'supportsExecutionGenerationDeletes').mockReturnValue(false);
        try {
          expect(
            await (agent as any).executionEngine.deleteStoppedRun(runId, runtimeBindingId, { guardedOnly: false }),
          ).toBe(false);
          expect(await workflows.loadWorkflowRunStatus({ workflowName: DurableStepIds.AGENTIC_LOOP, runId })).toBe(
            'canceled',
          );
        } finally {
          genSpy.mockRestore();
          parked.cleanup?.();
        }
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 2)(
      'delays direct abort cleanup behind a winning fenced refusal terminal publication (reverse-order race)',
      async () => {
        const stopped = await streamToApproval();
        await suspensionStored();
        const runPubSub = pubsub;
        const publish = runPubSub.publish.bind(runPubSub);
        let releaseTerminal!: () => void;
        const terminalGate = new Promise<void>(resolve => {
          releaseTerminal = resolve;
        });
        let terminalStarted = false;
        const publishSpy = vi.spyOn(runPubSub, 'publish').mockImplementation(async (topic, event: any, options) => {
          if (event?.type === 'abort' && !terminalStarted) {
            terminalStarted = true;
            await terminalGate;
          }
          return publish(topic, event, options);
        });

        const engineRef = (agent as any).executionEngine;
        const origCancel = engineRef.cancelParkedRun.bind(engineRef);
        let cancelCount = 0;
        let firstCancelEntered!: () => void;
        const atFirstCancel = new Promise<void>(resolve => {
          firstCancelEntered = resolve;
        });
        let releaseFirstCancel!: () => void;
        const firstCancelGate = new Promise<void>(resolve => {
          releaseFirstCancel = resolve;
        });
        const cancelSpy = vi.spyOn(engineRef, 'cancelParkedRun').mockImplementation(async (...args: any[]) => {
          cancelCount++;
          if (cancelCount === 1) {
            firstCancelEntered();
            await firstCancelGate;
          }
          return origCancel(...args);
        });

        try {
          // Direct abort starts first, fences the run, and pauses BEFORE its storage cancelParkedRun.
          const stopping = stopped.abort();
          await atFirstCancel;

          // Concurrent fenced refusal wins cancelParkedRun and blocks inside its abort terminal publication.
          const refusal = answerOf(approve());
          await vi.waitFor(() => expect(terminalStarted).toBe(true));

          // Release the paused direct abort so it proceeds into #deleteAbortedSuspendedRun / deleteStoppedRun.
          releaseFirstCancel();
          await new Promise(resolve => setTimeout(resolve, 40));

          // Direct abort MUST NOT delete the canceled row while the winning refusal's terminal publication is pending.
          expect(await storedStatus()).toBe('canceled');

          releaseTerminal();
          await stopping;
          expect(await refusal).toBe('AGENT_RESUME_ABORTED_RUN');
          expect(await storedRun()).toBeFalsy();
        } finally {
          releaseFirstCancel();
          releaseTerminal();
          cancelSpy.mockRestore();
          publishSpy.mockRestore();
          stopped.cleanup?.();
        }
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 2)(
      'delays thread-bound direct abort deletion behind a winning fenced refusal terminal publication (agent.ts:14228 path)',
      async () => {
        const threadScope = { memory: { thread: `t-bound-race-${crypto.randomUUID()}`, resource: 'r-bound-race' } };
        const stopped = await streamToApproval(agent, threadScope);
        await suspensionStored();
        const runPubSub = pubsub;
        const publish = runPubSub.publish.bind(runPubSub);
        let releaseTerminal!: () => void;
        const terminalGate = new Promise<void>(resolve => {
          releaseTerminal = resolve;
        });
        let terminalStarted = false;
        const publishSpy = vi.spyOn(runPubSub, 'publish').mockImplementation(async (topic, event: any, options) => {
          if (event?.type === 'abort' && !terminalStarted) {
            terminalStarted = true;
            await terminalGate;
          }
          return publish(topic, event, options);
        });

        const engineRef = (agent as any).executionEngine;
        const origCancel = engineRef.cancelParkedRun.bind(engineRef);
        let cancelCount = 0;
        let firstCancelEntered!: () => void;
        const atFirstCancel = new Promise<void>(resolve => {
          firstCancelEntered = resolve;
        });
        let releaseFirstCancel!: () => void;
        const firstCancelGate = new Promise<void>(resolve => {
          releaseFirstCancel = resolve;
        });
        const cancelSpy = vi.spyOn(engineRef, 'cancelParkedRun').mockImplementation(async (...args: any[]) => {
          cancelCount++;
          if (cancelCount === 1) {
            firstCancelEntered();
            await firstCancelGate;
          }
          return origCancel(...args);
        });

        try {
          // Thread-bound direct abort enters #deleteAbortedSuspendedRun -> #deleteStoppedRun -> deleteStoppedRun -> cancelParkedRun.
          const stopping = stopped.abort();
          await atFirstCancel;

          // Concurrent fenced refusal enters cancelFencedSuspendedRun, wins cancelParkedRun, and stalls publishing abort terminal.
          const refusal = answerOf(approve(agent, threadScope));
          await vi.waitFor(() => expect(terminalStarted).toBe(true));

          // Direct abort resumes inside deleteStoppedRun, sees canceled row, and must wait at beforeDelete barrier.
          releaseFirstCancel();
          await new Promise(resolve => setTimeout(resolve, 40));
          expect(await storedStatus()).toBe('canceled');

          releaseTerminal();
          await stopping;
          expect(await refusal).toBe('AGENT_RESUME_ABORTED_RUN');
          expect(await storedRun()).toBeFalsy();
        } finally {
          releaseFirstCancel();
          releaseTerminal();
          cancelSpy.mockRestore();
          publishSpy.mockRestore();
          stopped.cleanup?.();
        }
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 1)(
      'does not let a non-concurrent cancelParkedRun overwrite a replacement suspended run with stale executionGeneration',
      async () => {
        const parkedA = await streamToApproval();
        await suspensionStored();
        const workflows = (await storage.getStore('workflows'))!;
        const rawA = (await storedRun())?.snapshot;
        const snapA = typeof rawA === 'string' ? JSON.parse(rawA) : rawA;
        expect(snapA?.status).toBe('suspended');
        const bindingA = (snapA?.context?.input as { runtimeBindingId?: string } | undefined)?.runtimeBindingId!;
        expect(bindingA).toBeTruthy();

        const concurrentSpy = vi.spyOn(workflows, 'supportsConcurrentUpdates').mockReturnValue(false);
        const origPersist = workflows.persistWorkflowSnapshot.bind(workflows);
        let readCompleted!: () => void;
        const atPersist = new Promise<void>(resolve => {
          readCompleted = resolve;
        });
        let releasePersist!: () => void;
        const persistGate = new Promise<void>(resolve => {
          releasePersist = resolve;
        });
        let intercepted = false;
        const persistSpy = vi.spyOn(workflows, 'persistWorkflowSnapshot').mockImplementation(async args => {
          if (!intercepted && args.runId === runId && args.snapshot.status === 'canceled') {
            intercepted = true;
            readCompleted();
            await persistGate;
          }
          return origPersist(args);
        });

        try {
          const cancelA = (agent as any).executionEngine.cancelParkedRun(runId, bindingA);
          await atPersist;

          // Replace suspended A with suspended B (new executionGeneration and runtimeBindingId) before A's persist lands.
          await origPersist({
            workflowName: DurableStepIds.AGENTIC_LOOP,
            runId,
            snapshot: {
              ...snapA!,
              status: 'suspended',
              executionGeneration: 'wfeg:replacement-b',
              context: {
                ...snapA!.context,
                input: { ...(snapA!.context.input as Record<string, unknown>), runtimeBindingId: 'binding-b' },
              },
            },
          });

          releasePersist();
          expect(await cancelA).toBe(false);

          // Replacement suspended B must remain intact and NOT overwritten with canceled A.
          const rawAfter = (await storedRun())?.snapshot;
          const after = typeof rawAfter === 'string' ? JSON.parse(rawAfter) : rawAfter;
          expect(after?.status).toBe('suspended');
          expect(after?.executionGeneration).toBe('wfeg:replacement-b');
        } finally {
          releasePersist();
          persistSpy.mockRestore();
          concurrentSpy.mockRestore();
          parkedA.cleanup?.();
        }
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 1)(
      'fails closed on a non-concurrent store that supports guarded writes and generation deletes but not generation-guarded snapshot writes (P1 #5)',
      async () => {
        const parkedA = await streamToApproval();
        await suspensionStored();
        const workflows = (await storage.getStore('workflows'))!;
        const rawA = (await storedRun())?.snapshot;
        const snapA = typeof rawA === 'string' ? JSON.parse(rawA) : rawA;
        const bindingA = (snapA?.context?.input as { runtimeBindingId?: string } | undefined)?.runtimeBindingId!;

        const concurrentSpy = vi.spyOn(workflows, 'supportsConcurrentUpdates').mockReturnValue(false);
        const genWriteSpy = vi.spyOn(workflows, 'supportsExecutionGenerationSnapshotWrites').mockReturnValue(false);
        const persistSpy = vi.spyOn(workflows, 'persistWorkflowSnapshot');
        try {
          expect(workflows.supportsGuardedSnapshotWrites()).toBe(true);
          expect(workflows.supportsExecutionGenerationDeletes()).toBe(true);
          expect(await (agent as any).executionEngine.cancelParkedRun(runId, bindingA)).toBe(false);
          // Even when the caller supplies no runtimeBindingId, a bound stored snapshot must STILL
          // enforce execution-generation snapshot write support on non-concurrent stores.
          expect(await (agent as any).executionEngine.cancelParkedRun(runId, undefined)).toBe(false);
          expect(persistSpy).not.toHaveBeenCalled();
          expect(await storedStatus()).toBe('suspended');
          // Acknowledged abort must NOT report success while storage refuses cancellation and keeps the run suspended.
          expect(await agent.__abortRunAcknowledged(runId)).toBe(false);
          expect(await storedStatus()).toBe('suspended');

          // A transient failure, SyntaxError, malformed snapshot, or foreign agent's snapshot on the
          // initial binding read on an unheld server must fail closed without invoking `cancelParkedRun`
          // or requesting remote abort.
          await onOtherServer(async other => {
            const cancelParkedSpy = vi.spyOn((other.agent as any).executionEngine, 'cancelParkedRun');
            const otherPublishSpy = vi.spyOn(other.agent.getPubSub()!, 'publish');
            try {
              const getRunErrSpy = vi
                .spyOn(workflows, 'getWorkflowRunById')
                .mockRejectedValueOnce(new Error('transient binding read failure'));
              try {
                expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
              } finally {
                getRunErrSpy.mockRestore();
              }

              const getRunSyntaxSpy = vi
                .spyOn(workflows, 'getWorkflowRunById')
                .mockRejectedValueOnce(new SyntaxError('unexpected token in stored snapshot'));
              try {
                expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
              } finally {
                getRunSyntaxSpy.mockRestore();
              }

              const getRunMalformedSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
                runId,
                workflowName: DurableStepIds.AGENTIC_LOOP,
                snapshot: '{malformed-json',
              } as any);
              try {
                expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
              } finally {
                getRunMalformedSpy.mockRestore();
              }

              // Structurally malformed snapshot objects (missing durable workflow input or empty binding)
              // must also fail closed without falling through to unbound cancellation.
              const getRunMissingInputSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
                runId,
                workflowName: DurableStepIds.AGENTIC_LOOP,
                snapshot: { status: 'suspended', context: {} },
              } as any);
              try {
                expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
              } finally {
                getRunMissingInputSpy.mockRestore();
              }

              const getRunEmptyBindingSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
                runId,
                workflowName: DurableStepIds.AGENTIC_LOOP,
                snapshot: {
                  status: 'suspended',
                  context: {
                    input: { __workflowKind: 'durable-agent', runId, agentId: 'teller', runtimeBindingId: '' },
                  },
                },
              } as any);
              try {
                expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
              } finally {
                getRunEmptyBindingSpy.mockRestore();
              }

              // Truncated durable inputs missing required execution identity (`runId`/`agentId`)
              // or naming a different `runId` must also fail closed without unbound cancellation.
              const getRunTruncatedInputSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
                runId,
                workflowName: DurableStepIds.AGENTIC_LOOP,
                snapshot: {
                  status: 'suspended',
                  context: { input: { __workflowKind: 'durable-agent' } },
                },
              } as any);
              try {
                expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
              } finally {
                getRunTruncatedInputSpy.mockRestore();
              }

              const getRunWrongRunIdSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
                runId,
                workflowName: DurableStepIds.AGENTIC_LOOP,
                snapshot: {
                  status: 'suspended',
                  context: { input: { __workflowKind: 'durable-agent', runId: 'different-run-id', agentId: 'teller' } },
                },
              } as any);
              try {
                expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
              } finally {
                getRunWrongRunIdSpy.mockRestore();
              }

              // Snapshots belonging to a different agent (both bound and legacy-unbound) must fail
              // closed without requesting cancellation or remote abort.
              const getRunForeignBoundSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
                runId,
                workflowName: DurableStepIds.AGENTIC_LOOP,
                snapshot: {
                  status: 'suspended',
                  context: {
                    input: {
                      __workflowKind: 'durable-agent',
                      runId,
                      agentId: 'other-agent',
                      runtimeBindingId: 'foreign-binding-id',
                    },
                  },
                },
              } as any);
              try {
                expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
              } finally {
                getRunForeignBoundSpy.mockRestore();
              }

              const getRunForeignUnboundSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
                runId,
                workflowName: DurableStepIds.AGENTIC_LOOP,
                snapshot: {
                  status: 'suspended',
                  context: { input: { __workflowKind: 'durable-agent', runId, agentId: 'other-agent' } },
                },
              } as any);
              try {
                expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
              } finally {
                getRunForeignUnboundSpy.mockRestore();
              }

              expect(cancelParkedSpy).not.toHaveBeenCalled();
              expect(otherPublishSpy).not.toHaveBeenCalled();
              expect(persistSpy).not.toHaveBeenCalled();
              expect(await storedStatus()).toBe('suspended');
            } finally {
              otherPublishSpy.mockRestore();
              cancelParkedSpy.mockRestore();
            }
          });

          // Acknowledged abort must ALSO fail closed (not trust the parked abort listener) when the
          // follow-up snapshot verification read throws a storage error while the row stays suspended.
          const loadSpy = vi
            .spyOn((agent as any).executionEngine, 'loadRunSnapshot')
            .mockRejectedValueOnce(new Error('transient snapshot read failure'));
          try {
            expect(await agent.__abortRunAcknowledged(runId)).toBe(false);
            expect(await storedStatus()).toBe('suspended');
          } finally {
            loadSpy.mockRestore();
          }
        } finally {
          persistSpy.mockRestore();
          genWriteSpy.mockRestore();
          concurrentSpy.mockRestore();
          parkedA.cleanup?.();
        }
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 2)(
      'coalesces concurrent fenced refusals without deadlocking (P1 #1)',
      async () => {
        const threadScope = { memory: { thread: `t-concurrent-refusal-${crypto.randomUUID()}`, resource: 'r-conc' } };
        const stopped = await streamToApproval(agent, threadScope);
        await suspensionStored();
        const workflows = (await storage.getStore('workflows'))!;

        // Abort the parked run and keep its canceled row + fence so both concurrent approvals enter cancelFencedSuspendedRun.
        const guardedSpy = vi.spyOn(workflows, 'supportsGuardedRunDeletes').mockReturnValue(false);
        await stopped.abort();
        guardedSpy.mockRestore();
        expect(await storedStatus()).toBe('canceled');

        const [first, second] = await Promise.all([
          answerOf(approve(agent, threadScope)),
          answerOf(approve(agent, threadScope)),
        ]);
        expect(first).toBe('AGENT_RESUME_ABORTED_RUN');
        expect(second).toBe('AGENT_RESUME_ABORTED_RUN');
        expect(await storedRun()).toBeFalsy();
        stopped.cleanup?.();
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 2)(
      'prevents a late fenced refusal from publishing an abort terminal after direct deletion starts (P1 #2)',
      async () => {
        const threadScope = { memory: { thread: `t-late-pub-${crypto.randomUUID()}`, resource: 'r-late-pub' } };
        const stopped = await streamToApproval(agent, threadScope);
        await suspensionStored();
        const workflows = (await storage.getStore('workflows'))!;

        const origDelete = workflows.deleteWorkflowRunById.bind(workflows);
        let atLoopDelete!: () => void;
        const loopDeleteEntered = new Promise<void>(resolve => {
          atLoopDelete = resolve;
        });
        let releaseLoopDelete!: () => void;
        const loopDeleteGate = new Promise<void>(resolve => {
          releaseLoopDelete = resolve;
        });
        let deleteCompleted = false;
        const deleteSpy = vi.spyOn(workflows, 'deleteWorkflowRunById').mockImplementation(async args => {
          if (args.workflowName === DurableStepIds.AGENTIC_LOOP && args.runId === runId && !deleteCompleted) {
            atLoopDelete();
            await loopDeleteGate;
            await origDelete(args);
            deleteCompleted = true;
            return;
          }
          return origDelete(args);
        });

        let abortPublishedAfterDelete = false;
        const origPublish = pubsub.publish.bind(pubsub);
        const publishSpy = vi.spyOn(pubsub, 'publish').mockImplementation(async (topic, event: any, options) => {
          if (event?.type === 'abort' && deleteCompleted) {
            abortPublishedAfterDelete = true;
          }
          return origPublish(topic, event, options);
        });

        try {
          // Direct abort cancels the loop row and pauses inside deleteWorkflowRunById (holding #inFlightStoppedDeletes).
          const stopping = stopped.abort();
          await loopDeleteEntered;

          // Late fenced refusal arrives while direct delete is already executing.
          const lateRefusal = answerOf(approve(agent, threadScope));
          await new Promise(resolve => setTimeout(resolve, 40));

          // Release deletion: the loop row disappears, and the late refusal must see it gone and NOT publish an abort.
          releaseLoopDelete();
          await stopping;
          expect(await lateRefusal).toBe('AGENT_RESUME_ABORTED_RUN');
          expect(abortPublishedAfterDelete).toBe(false);
          expect(await storedRun()).toBeFalsy();
        } finally {
          releaseLoopDelete();
          deleteSpy.mockRestore();
          publishSpy.mockRestore();
          stopped.cleanup?.();
        }
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 2)(
      'prevents a delayed initial loadRunSnapshot in cancelFencedSuspendedRun from publishing abort onto a reused runId after direct deletion completes',
      async () => {
        const threadScope = { memory: { thread: `t-delayed-snap-${crypto.randomUUID()}`, resource: 'r-delayed-snap' } };
        const stopped = await streamToApproval(agent, threadScope);
        await suspensionStored();
        const workflows = (await storage.getStore('workflows'))!;
        const engineRef = (agent as any).executionEngine;

        // Pause direct deletion after cancellation so a concurrent fenced refusal can capture
        // canceled A from its initial loadRunSnapshot, then withhold returning that snapshot
        // until direct deletion finishes and execution B reuses the same public runId.
        const origDelete = workflows.deleteWorkflowRunById.bind(workflows);
        let atLoopDelete!: () => void;
        const loopDeleteEntered = new Promise<void>(resolve => {
          atLoopDelete = resolve;
        });
        let releaseLoopDelete!: () => void;
        const loopDeleteGate = new Promise<void>(resolve => {
          releaseLoopDelete = resolve;
        });
        let deleteCompleted = false;
        const deleteSpy = vi.spyOn(workflows, 'deleteWorkflowRunById').mockImplementation(async args => {
          if (args.workflowName === DurableStepIds.AGENTIC_LOOP && args.runId === runId && !deleteCompleted) {
            atLoopDelete();
            await loopDeleteGate;
            await origDelete(args);
            deleteCompleted = true;
            return;
          }
          return origDelete(args);
        });

        const origLoad = engineRef.loadRunSnapshot.bind(engineRef);
        let snapshotCaptured!: () => void;
        const capturedInitialCanceled = new Promise<void>(resolve => {
          snapshotCaptured = resolve;
        });
        let releaseDelayedSnapshot!: () => void;
        const delayedSnapshotGate = new Promise<void>(resolve => {
          releaseDelayedSnapshot = resolve;
        });
        let delayedOnce = false;
        const loadSpy = vi.spyOn(engineRef, 'loadRunSnapshot').mockImplementation(async (id: string) => {
          const snap = await origLoad(id);
          if (!delayedOnce && id === runId && snap?.status === 'canceled') {
            delayedOnce = true;
            snapshotCaptured();
            await delayedSnapshotGate;
          }
          return snap;
        });

        let abortPublishedAfterReuse = false;
        let reusedStarted = false;
        const origPublish = pubsub.publish.bind(pubsub);
        const publishSpy = vi.spyOn(pubsub, 'publish').mockImplementation(async (topic, event: any, options) => {
          if (event?.type === 'abort' && reusedStarted) {
            abortPublishedAfterReuse = true;
          }
          return origPublish(topic, event, options);
        });

        let successor: Awaited<ReturnType<typeof streamToApproval>> | undefined;
        try {
          const stopping = stopped.abort();
          await loopDeleteEntered;

          // Fenced refusal reads canceled A, then pauses before returning that snapshot.
          const delayedRefusal = answerOf(approve(agent, threadScope));
          await capturedInitialCanceled;

          // Complete direct deletion so the deletion barrier disappears and storage is empty.
          releaseLoopDelete();
          await stopping;
          expect(await storedRun()).toBeFalsy();

          // Start a brand-new execution B reusing the exact same public runId.
          reusedStarted = true;
          successor = await streamToApproval(agent, threadScope);
          await suspensionStored();

          // Now release A's delayed initial snapshot read: cancelFencedSuspendedRun must revalidate
          // storage + rebinding and NOT publish A's abort onto B's run topic.
          releaseDelayedSnapshot();
          expect(await delayedRefusal).toBe('AGENT_RESUME_ABORTED_RUN');
          expect(abortPublishedAfterReuse).toBe(false);
          expect(await storedStatus()).toBe('suspended');
          const successorResumed = await approve(agent, threadScope);
          expect(successorResumed).toContain('tool-result');
          expect(transfers).toEqual([5]);
        } finally {
          releaseLoopDelete();
          releaseDelayedSnapshot();
          deleteSpy.mockRestore();
          loadSpy.mockRestore();
          publishSpy.mockRestore();
          stopped.cleanup?.();
          successor?.cleanup?.();
        }
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 2)(
      'does not abort a replacement execution B when unheld __abortRunAcknowledged cleanup settles after A is replaced',
      async () => {
        const parkedA = await streamToApproval();
        await suspensionStored();
        const engineRef = (agent as any).executionEngine;
        const origLoad = engineRef.loadRunSnapshot.bind(engineRef);
        const origCancel = engineRef.cancelParkedRun.bind(engineRef);

        // Hold unheld __abortRunAcknowledged inside its post-cancel verification loadRunSnapshot
        // while A finishes (approved) and replacement execution B registers on the same public runId.
        let atVerificationRead!: () => void;
        const verificationEntered = new Promise<void>(resolve => {
          atVerificationRead = resolve;
        });
        let releaseVerificationRead!: () => void;
        const verificationGate = new Promise<void>(resolve => {
          releaseVerificationRead = resolve;
        });
        let cancelOnce = true;
        const cancelSpy = vi.spyOn(engineRef, 'cancelParkedRun').mockImplementation(async (...args: any[]) => {
          if (cancelOnce) {
            cancelOnce = false;
            // Simulate cancelParkedRun losing to A's concurrent resume/completion.
            return false;
          }
          return origCancel(...args);
        });
        let holdVerifyOnce = true;
        const loadSpy = vi.spyOn(engineRef, 'loadRunSnapshot').mockImplementation(async (id: string) => {
          if (holdVerifyOnce && !cancelOnce && id === runId) {
            holdVerifyOnce = false;
            atVerificationRead();
            await verificationGate;
          }
          return origLoad(id);
        });

        let successorB: Awaited<ReturnType<typeof streamToApproval>> | undefined;
        try {
          const ackAbortA = agent.__abortRunAcknowledged(runId);
          await verificationEntered;

          // Complete A on another server (so A finishes and releases its workflow rows cleanly)
          // and register replacement execution B's live controller on `agent` under the same `runId`
          // while A's unheld verification read is still pending.
          const bController = new AbortController();
          await onOtherServer(async other => {
            expect(await approve(other.agent)).toContain('tool-result');
            (agent as any).executionRunRegistry.register(runId, {
              abortController: bController,
              runtimeBindingId: 'replacement-b-binding',
            });
            successorB = await streamToApproval(other.agent, {}, 9);
            await suspensionStored();

            // Release A's delayed verification read so A's unheld __abortRunAcknowledged runs its finally cleanup.
            releaseVerificationRead();
            await ackAbortA;

            // B's controller must NOT have been aborted by A's delayed finally cleanup, and B resumes cleanly.
            expect(bController.signal.aborted).toBe(false);
            expect(await approve(other.agent)).toContain('tool-result');
          });
          expect(transfers).toEqual([5, 9]);
        } finally {
          releaseVerificationRead();
          (agent as any).executionRunRegistry.cleanup(runId);
          cancelSpy.mockRestore();
          loadSpy.mockRestore();
          parkedA.cleanup?.();
          successorB?.cleanup?.();
        }
      },
    );

    it.runIf(storageVersion === 2).each(['async-reject', 'sync-throw'] as const)(
      'unblocks a same-agent contender after a cold partial resume parks with sibling suspended when post-resume snapshot load fails (%s)',
      async failureMode => {
        const threadScope = {
          memory: {
            thread: `t-cold-partial-${engine}-${failureMode}-${crypto.randomUUID()}`,
            resource: 'r-cold-partial',
          },
        };
        const twoSuspendModel = () =>
          new MockLanguageModelV2({
            doStream: async ({ prompt }) => ({
              rawCall: { rawPrompt: null, rawSettings: {} },
              warnings: [],
              stream: convertArrayToReadableStream([
                { type: 'stream-start', warnings: [] },
                { type: 'response-metadata', id: 'id-0', modelId: 'mock-model-id', timestamp: new Date(0) },
                ...(prompt.some(message => message.role === 'tool')
                  ? [
                      { type: 'text-start' as const, id: 'text-1' },
                      { type: 'text-delta' as const, id: 'text-1', delta: 'done' },
                      { type: 'text-end' as const, id: 'text-1' },
                      {
                        type: 'finish' as const,
                        finishReason: 'stop' as const,
                        usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                      },
                    ]
                  : [
                      {
                        type: 'tool-call' as const,
                        toolCallId: 'call-q1',
                        toolName: 'ask_step',
                        input: JSON.stringify({ step: 'q1' }),
                      },
                      {
                        type: 'tool-call' as const,
                        toolCallId: 'call-q2',
                        toolName: 'ask_step',
                        input: JSON.stringify({ step: 'q2' }),
                      },
                      {
                        type: 'finish' as const,
                        finishReason: 'tool-calls' as const,
                        usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                      },
                    ]),
              ]),
            }),
          });
        let q1Resumed = false;
        const makeTwoSuspendServer = (bus: EventEmitterPubSub) => {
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
              if (input.step === 'q1') q1Resumed = true;
              return { step: input.step, answer: resumeData.answer };
            },
          });
          // Hide live InMemoryStore table maps from runtime-binding fingerprinting (like an external DB).
          const mem = new MockMemory({ storage, options: { lastMessages: false } });
          Object.defineProperty(mem, '_storage', {
            value: (mem as any)._storage,
            enumerable: false,
            writable: true,
            configurable: true,
          });
          const config = {
            id: 'two-tool-teller',
            name: 'Two Tool Teller',
            instructions: 'Ask two parallel questions.',
            model: twoSuspendModel(),
            tools: { ask_step: askTool },
            memory: mem,
          };
          const served: Agent<any, any, any> =
            engine === 'durable'
              ? new DurableAgent({ agent: new Agent(config), pubsub: bus, storageVersion })
              : engine === 'evented'
                ? new EventedAgent({ agent: new Agent(config), pubsub: bus, storageVersion })
                : new Agent({
                    ...config,
                    durable: { executionEngine: engine === 'native-evented' ? 'evented' : 'default', storageVersion },
                  });
          return {
            agent: served,
            mastra: new Mastra({ agents: { teller: served }, storage, pubsub: bus, logger: false }),
          };
        };

        const busA = new EventEmitterPubSub();
        const busB = new EventEmitterPubSub();
        const serverA = makeTwoSuspendServer(busA);
        const serverB = makeTwoSuspendServer(busB);
        const isEventedEngine = engine === 'native-evented' || engine === 'evented';
        const workflows = (await storage.getStore('workflows'))!;
        let serverAClosed = false;
        let coldResumed: any;
        let loadSpy: ReturnType<typeof vi.spyOn> | undefined;
        try {
          if (isEventedEngine) {
            await serverA.mastra.startWorkers();
          }
          const gen = await serverA.agent.generate('Ask two questions', {
            runId,
            ...threadScope,
            maxSteps: 5,
          });
          expect(gen.finishReason).toBe('suspended');
          const initialSnap = await workflows.loadWorkflowSnapshot({
            workflowName: DurableStepIds.AGENTIC_LOOP,
            runId,
          });
          expect(Object.keys(initialSnap?.resumeLabels ?? {}).sort()).toEqual(['call-q1', 'call-q2']);

          // Simulate host A shutting down so host B starts truly cold with no in-process registry or local suspension metadata.
          if (isEventedEngine) {
            await serverA.mastra.stopWorkers();
          }
          await serverA.mastra.shutdown();
          await busA.close();
          serverAClosed = true;
          (serverA.agent as any).executionRunRegistry?.cleanup?.(runId);

          if (isEventedEngine) {
            await serverB.mastra.startWorkers();
          }

          // Force post-resume outer snapshot read to fail (either via synchronous throw or rejected
          // promise) so BOTH `Agent.resume()` and `DurableAgent.resume()` (on BOTH default and evented
          // engines) must recover remaining sibling `call-q2` from `result.resumeLabels`.
          const origLoadSnapshot = workflows.loadWorkflowSnapshot.bind(workflows);
          let failAfterFirstExec = false;
          loadSpy = vi.spyOn(workflows, 'loadWorkflowSnapshot').mockImplementation(args => {
            if (
              q1Resumed &&
              !failAfterFirstExec &&
              args.workflowName === DurableStepIds.AGENTIC_LOOP &&
              args.runId === runId
            ) {
              failAfterFirstExec = true;
              if (failureMode === 'sync-throw') {
                throw new Error('synchronous post-resume snapshot outage');
              }
              return Promise.reject(new Error('transient post-resume snapshot outage'));
            }
            return origLoadSnapshot(args);
          });

          // Cold host B resumes only `call-q1` with `closeOnSuspend: false`:
          // no prior local suspension metadata, open stream, no second `tool-call-suspended`.
          coldResumed = await (serverB.agent as any).resumeStream(
            { answer: 'a1' },
            { runId, toolCallId: 'call-q1', closeOnSuspend: false, ...threadScope },
          );
          await vi.waitFor(() => {
            expect(q1Resumed).toBe(true);
            expect(failAfterFirstExec).toBe(true);
            expect(agentThreadStreamRuntime.isRunParked(runId, serverB.agent.getPubSub())).toBe(true);
          });

          // A contending same-agent turn on cold host B must rotate immediately without waiting for `call-q2`.
          await agentThreadStreamRuntime.waitForThreadRunReservation(
            { runId: `contender-cold-b-${engine}-${failureMode}`, ...threadScope },
            serverB.agent.getPubSub(),
            serverB.agent.id,
            serverB.agent,
          );
          expect(
            agentThreadStreamRuntime.getActiveThreadRunId(
              { resourceId: threadScope.memory.resource, threadId: threadScope.memory.thread },
              serverB.agent.getPubSub(),
            ),
          ).toBe(`contender-cold-b-${engine}-${failureMode}`);
          agentThreadStreamRuntime.releaseThreadRunReservation(
            `contender-cold-b-${engine}-${failureMode}`,
            serverB.agent.getPubSub(),
          );
        } finally {
          loadSpy?.mockRestore();
          coldResumed?.cleanup?.();
          if (isEventedEngine) {
            await serverB.mastra.stopWorkers().catch(() => {});
          }
          await serverB.mastra.shutdown();
          await busB.close();
          if (!serverAClosed) {
            if (isEventedEngine) {
              await serverA.mastra.stopWorkers().catch(() => {});
            }
            await serverA.mastra.shutdown();
            await busA.close();
          }
        }
      },
    );

    it.runIf((engine === 'native-default' || engine === 'durable') && storageVersion === 2)(
      'does not let a sibling agent in the same Mastra instance abort, fence, or publish against another agent’s local run',
      async () => {
        const sharedBus = new EventEmitterPubSub();
        const makeSibling = (id: string) => {
          const transfer = createTool({
            id: 'transfer',
            description: 'Transfer an approved amount',
            inputSchema: z.object({ amount: z.number() }),
            requireApproval: true,
            execute: async ({ amount }) => {
              transfers.push(amount);
              return { transferred: amount };
            },
          });
          const cfg = {
            id,
            name: id,
            instructions: 'Transfer money once approved.',
            model: approvalModel(),
            tools: { transfer },
            memory: new MockMemory({ storage, options: { lastMessages: false } }),
          };
          return engine === 'durable'
            ? new DurableAgent({ agent: new Agent(cfg), pubsub: sharedBus, storageVersion })
            : new Agent({ ...cfg, durable: { executionEngine: 'default', storageVersion } });
        };
        const agentA = makeSibling('sibling-agent-a');
        const agentB = makeSibling('sibling-agent-b');
        const sharedMastra = new Mastra({
          agents: { agentA, agentB },
          storage,
          pubsub: sharedBus,
          logger: false,
        });
        let runB: any;
        const cancelSpyA = vi.spyOn((agentA as any).executionEngine, 'cancelParkedRun');
        const publishSpy = vi.spyOn(sharedBus, 'publish');
        try {
          runB = await streamToApproval(agentB, { memory: MEMORY }, 11);
          await suspensionStored();
          const regB = getRunRegistryEntry(runId, sharedMastra);
          expect(regB?.agentId).toBe('sibling-agent-b');
          expect(regB?.abortController?.signal.aborted).toBe(false);
          publishSpy.mockClear();

          // Sibling agentA shares the same Mastra instance (shared globalRunRegistry and thread runtime):
          // its acknowledged abort MUST fail closed without touching agentB's controller, fence, row, or pubsub.
          expect(await agentA.__abortRunAcknowledged(runId)).toBe(false);
          expect(regB?.abortController?.signal.aborted).toBe(false);
          expect(cancelSpyA).not.toHaveBeenCalled();
          expect(publishSpy).not.toHaveBeenCalled();
          expect(await storedStatus()).toBe('suspended');

          // Also verify a worker-seeded placeholder in `globalRunRegistry` (both WITH `agentId` stamped
          // and WITHOUT `agentId`, as from an older worker): sibling agentA must validate ownership
          // before fencing or capturing/aborting its controller.
          const placeholderRunId = `${runId}-worker-placeholder`;
          const workflows = (await storage.getStore('workflows'))!;
          await workflows.persistWorkflowSnapshot({
            workflowName: DurableStepIds.AGENTIC_LOOP,
            runId: placeholderRunId,
            snapshot: {
              runId: placeholderRunId,
              status: 'running',
              executionGeneration: 'gen-worker-b',
              value: {},
              context: {
                input: {
                  __workflowKind: 'durable-agent',
                  runId: placeholderRunId,
                  agentId: 'sibling-agent-b',
                  runtimeBindingId: 'worker-binding-b',
                },
              },
              serializedStepGraph: [],
              activePaths: [],
              activeStepsPath: {},
              suspendedPaths: {},
              resumeLabels: {},
              waitingPaths: {},
              timestamp: Date.now(),
            } as any,
          });
          // Unattributed placeholder (no `agentId`): must validate storage and fail closed for agentA.
          await ensureRemoteAbortListener(sharedBus, placeholderRunId, 'worker-binding-b', sharedMastra);
          const placeholderEntry = getRunRegistryEntry(placeholderRunId, sharedMastra);
          expect(placeholderEntry?.isPlaceholder).toBe(true);
          expect(placeholderEntry?.agentId).toBeUndefined();
          expect(placeholderEntry?.abortController?.signal.aborted).toBe(false);
          publishSpy.mockClear();
          expect(await agentA.__abortRunAcknowledged(placeholderRunId)).toBe(false);
          expect(placeholderEntry?.abortController?.signal.aborted).toBe(false);
          expect(agentThreadStreamRuntime.hasResumeFence(placeholderRunId, sharedBus)).toBe(false);
          expect(publishSpy).not.toHaveBeenCalled();
          deleteRunRegistryEntry(placeholderRunId, sharedMastra);

          // Stamped placeholder (with `agentId: 'sibling-agent-b'`): rejected synchronously without storage.
          await ensureRemoteAbortListener(
            sharedBus,
            placeholderRunId,
            'worker-binding-b',
            sharedMastra,
            undefined,
            'sibling-agent-b',
          );
          const stampedEntry = getRunRegistryEntry(placeholderRunId, sharedMastra);
          expect(stampedEntry?.agentId).toBe('sibling-agent-b');
          expect(await agentA.__abortRunAcknowledged(placeholderRunId)).toBe(false);
          expect(stampedEntry?.abortController?.signal.aborted).toBe(false);
          deleteRunRegistryEntry(placeholderRunId, sharedMastra);

          // Unattributed non-placeholder entry when configured storage returns no record: fails closed.
          const unrecordedRunId = `${runId}-unrecorded`;
          const unrecordedCtrl = new AbortController();
          setRunRegistryEntry(
            unrecordedRunId,
            { abortController: unrecordedCtrl, abortSignal: unrecordedCtrl.signal } as any,
            sharedMastra,
          );
          expect(await agentA.__abortRunAcknowledged(unrecordedRunId)).toBe(false);
          expect(unrecordedCtrl.signal.aborted).toBe(false);
          deleteRunRegistryEntry(unrecordedRunId, sharedMastra);

          // Ownership prevalidation paused on storage read while replacement B (same agent or unattributed,
          // different binding) takes over globalRunRegistry: must fail closed and never adopt/abort B's controller.
          const prevalidateRunId = `${runId}-prevalidate-race`;
          await workflows.persistWorkflowSnapshot({
            workflowName: DurableStepIds.AGENTIC_LOOP,
            runId: prevalidateRunId,
            snapshot: {
              runId: prevalidateRunId,
              status: 'running',
              executionGeneration: 'gen-preval-a',
              value: {},
              context: {
                input: {
                  __workflowKind: 'durable-agent',
                  runId: prevalidateRunId,
                  agentId: 'sibling-agent-a',
                  runtimeBindingId: 'binding-preval-a',
                },
              },
              serializedStepGraph: [],
              activePaths: [],
              activeStepsPath: {},
              suspendedPaths: {},
              resumeLabels: {},
              waitingPaths: {},
              timestamp: Date.now(),
            } as any,
          });
          for (const replacementCase of [
            { label: 'same-agent new binding', agentId: 'sibling-agent-a', runtimeBindingId: 'binding-preval-b' },
            { label: 'unattributed new binding', agentId: undefined, runtimeBindingId: 'binding-preval-unattr' },
          ] as const) {
            const ctrlA = new AbortController();
            const ctrlB = new AbortController();
            setRunRegistryEntry(
              prevalidateRunId,
              {
                isPlaceholder: true,
                runtimeBindingId: 'binding-preval-a',
                abortController: ctrlA,
                abortSignal: ctrlA.signal,
              } as any,
              sharedMastra,
            );
            const origGetRun = workflows.getWorkflowRunById.bind(workflows);
            let atRead!: () => void;
            const readEntered = new Promise<void>(resolve => {
              atRead = resolve;
            });
            let releaseRead!: () => void;
            const readGate = new Promise<void>(resolve => {
              releaseRead = resolve;
            });
            const readSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockImplementation(async args => {
              if (args.runId === prevalidateRunId) {
                atRead();
                await readGate;
              }
              return origGetRun(args);
            });
            try {
              const ackPromise = agentA.__abortRunAcknowledged(prevalidateRunId);
              await readEntered;
              // Replace A with B while storage validation is in flight.
              deleteRunRegistryEntry(prevalidateRunId, sharedMastra);
              setRunRegistryEntry(
                prevalidateRunId,
                {
                  ...(replacementCase.agentId ? { agentId: replacementCase.agentId } : {}),
                  runtimeBindingId: replacementCase.runtimeBindingId,
                  abortController: ctrlB,
                  abortSignal: ctrlB.signal,
                } as any,
                sharedMastra,
              );
              releaseRead();
              expect(await ackPromise, replacementCase.label).toBe(false);
              expect(ctrlB.signal.aborted, replacementCase.label).toBe(false);
            } finally {
              releaseRead();
              readSpy.mockRestore();
              deleteRunRegistryEntry(prevalidateRunId, sharedMastra);
            }
          }

          // Unbound ownership prevalidation paused on storage read while A releases its reservation and
          // same-agent B reserves + prepares the same runId: must detect the new reservation token /
          // prepared run and fail closed without aborting B's preparation.
          const unboundResRunId = `${runId}-unbound-res-race`;
          const resThread = { resource: 'customer', thread: `res-race-${unboundResRunId}` };
          const agentABus = agentA.getPubSub()!;
          await workflows.persistWorkflowSnapshot({
            workflowName: DurableStepIds.AGENTIC_LOOP,
            runId: unboundResRunId,
            snapshot: {
              runId: unboundResRunId,
              status: 'running',
              executionGeneration: 'gen-unbound-res-a',
              value: {},
              context: {
                input: {
                  __workflowKind: 'durable-agent',
                  runId: unboundResRunId,
                  agentId: 'sibling-agent-a',
                },
              },
              serializedStepGraph: [],
              activePaths: [],
              activeStepsPath: {},
              suspendedPaths: {},
              resumeLabels: {},
              waitingPaths: {},
              timestamp: Date.now(),
            } as any,
          });
          const ctrlUnboundA = new AbortController();
          setRunRegistryEntry(
            unboundResRunId,
            {
              isPlaceholder: true,
              abortController: ctrlUnboundA,
              abortSignal: ctrlUnboundA.signal,
            } as any,
            sharedMastra,
          );
          const releaseResA = agentThreadStreamRuntime.reserveRun(
            { runId: unboundResRunId, memory: resThread } as any,
            agentABus,
            'sibling-agent-a',
          );
          let releaseResB: (() => void) | undefined;
          let prepSignalB: AbortSignal | undefined;
          const origGetRunRes = workflows.getWorkflowRunById.bind(workflows);
          let atUnboundResRead!: () => void;
          const unboundResReadEntered = new Promise<void>(resolve => {
            atUnboundResRead = resolve;
          });
          let releaseUnboundResRead!: () => void;
          const unboundResReadGate = new Promise<void>(resolve => {
            releaseUnboundResRead = resolve;
          });
          const unboundResReadSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockImplementation(async args => {
            if (args.runId === unboundResRunId) {
              atUnboundResRead();
              await unboundResReadGate;
            }
            return origGetRunRes(args);
          });
          try {
            const ackPromise = agentA.__abortRunAcknowledged(unboundResRunId);
            await unboundResReadEntered;
            // Release A's reservation and install same-agent B's fresh reservation + preparation.
            releaseResA?.();
            releaseResB = agentThreadStreamRuntime.reserveRun(
              { runId: unboundResRunId, memory: resThread } as any,
              agentABus,
              'sibling-agent-a',
            );
            const prepB = agentThreadStreamRuntime.prepareRunOptions(
              { runId: unboundResRunId, memory: resThread } as any,
              agentABus,
              undefined,
              undefined,
              'sibling-agent-a',
            );
            prepSignalB = prepB.abortSignal;
            releaseUnboundResRead();
            expect(await ackPromise).toBe(false);
            expect(prepSignalB?.aborted).toBe(false);
          } finally {
            releaseUnboundResRead();
            unboundResReadSpy.mockRestore();
            releaseResA?.();
            releaseResB?.();
            deleteRunRegistryEntry(unboundResRunId, sharedMastra);
          }

          // Direct idle-wake (`sendSignal` with explicitly reused `runId`) arriving while unbound A's
          // ownership prevalidation is paused on storage read and B awaits its thread lease: B's direct
          // idle-wake reservation mints a unique reservation token so A detects the new reservation and
          // fails closed without releasing or aborting B.
          const idleWakeRunId = `${runId}-unbound-idle-wake-race`;
          const idleWakeThreadId = `idle-wake-race-${idleWakeRunId}`;
          await workflows.persistWorkflowSnapshot({
            workflowName: DurableStepIds.AGENTIC_LOOP,
            runId: idleWakeRunId,
            snapshot: {
              runId: idleWakeRunId,
              status: 'running',
              executionGeneration: 'gen-unbound-idle-a',
              value: {},
              context: {
                input: {
                  __workflowKind: 'durable-agent',
                  runId: idleWakeRunId,
                  agentId: 'sibling-agent-a',
                },
              },
              serializedStepGraph: [],
              activePaths: [],
              activeStepsPath: {},
              suspendedPaths: {},
              resumeLabels: {},
              waitingPaths: {},
              timestamp: Date.now(),
            } as any,
          });
          const ctrlIdleA = new AbortController();
          setRunRegistryEntry(
            idleWakeRunId,
            {
              isPlaceholder: true,
              abortController: ctrlIdleA,
              abortSignal: ctrlIdleA.signal,
            } as any,
            sharedMastra,
          );
          const origGetRunIdle = workflows.getWorkflowRunById.bind(workflows);
          let atIdleRead!: () => void;
          const idleReadEntered = new Promise<void>(resolve => {
            atIdleRead = resolve;
          });
          let releaseIdleRead!: () => void;
          const idleReadGate = new Promise<void>(resolve => {
            releaseIdleRead = resolve;
          });
          const idleReadSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockImplementation(async args => {
            if (args.runId === idleWakeRunId) {
              atIdleRead();
              await idleReadGate;
            }
            return origGetRunIdle(args);
          });
          const rawAgentABus = agentABus.__rawBus();
          const origAcquireLease = rawAgentABus.acquireLease.bind(rawAgentABus);
          let atIdleLease!: () => void;
          const idleLeaseEntered = new Promise<void>(resolve => {
            atIdleLease = resolve;
          });
          let releaseIdleLease!: () => void;
          const idleLeaseGate = new Promise<void>(resolve => {
            releaseIdleLease = resolve;
          });
          let holdIdleLease = true;
          const acquireLeaseSpy = vi.spyOn(rawAgentABus, 'acquireLease').mockImplementation(async (k, owner, ttl) => {
            if (holdIdleLease && k.includes(idleWakeThreadId)) {
              holdIdleLease = false;
              atIdleLease();
              await idleLeaseGate;
            }
            return origAcquireLease(k, owner, ttl);
          });
          const origAgentAStream = agentA.stream.bind(agentA);
          let wokenRunStarted = false;
          const streamSpy = vi.spyOn(agentA, 'stream').mockImplementation(async (msg: any, opts?: any) => {
            if (opts?.runId === idleWakeRunId) {
              wokenRunStarted = true;
              throw new Error('stop-woken-stream-after-admission');
            }
            return origAgentAStream(msg, opts);
          });
          let idleSignalAccepted: Promise<unknown> | undefined;
          try {
            const ackIdlePromise = agentA.__abortRunAcknowledged(idleWakeRunId);
            await idleReadEntered;

            // While A is paused reading storage, B calls sendSignal with the explicitly reused runId,
            // creating a direct idle-wake reservation and pausing on acquireLease.
            const sentIdle = agentA.sendSignal(
              { type: 'user', contents: 'Transfer 29' },
              {
                resourceId: 'customer',
                threadId: idleWakeThreadId,
                ifIdle: { streamOptions: { runId: idleWakeRunId } },
              },
            );
            idleSignalAccepted = sentIdle.accepted.catch(() => {});
            await idleLeaseEntered;

            // Prevalidation must detect B's direct idle-wake reservation token and return false
            // WITHOUT releasing B's reservation or marking idleWakeRunId aborted.
            releaseIdleRead();
            expect(await ackIdlePromise).toBe(false);
            expect(agentThreadStreamRuntime.isRunAborted(idleWakeRunId, agentABus)).toBe(false);
            expect(
              agentThreadStreamRuntime.getLocalRunIdentityToken(idleWakeRunId, agentABus).reservationToken,
            ).toBeDefined();

            releaseIdleLease();
            await idleSignalAccepted;
            expect(wokenRunStarted).toBe(true);
          } finally {
            releaseIdleRead();
            releaseIdleLease();
            await idleSignalAccepted;
            streamSpy.mockRestore();
            acquireLeaseSpy.mockRestore();
            idleReadSpy.mockRestore();
            agentThreadStreamRuntime.releaseThreadRunReservation(idleWakeRunId, agentABus);
            deleteRunRegistryEntry(idleWakeRunId, sharedMastra);
          }

          // Registered owner A (threadRunsById) must NOT mask a coexisting foreign threadless preparation
          // from sibling B (preparedRunsById): agentA's acknowledged abort must validate EVERY locally
          // affected owner before mutating either record.
          const coexistingRunId = `${runId}-coexisting-owners`;
          const coexistingThread = { resource: 'customer', thread: `coexist-${coexistingRunId}` };
          const runCoexistA = await agentA.stream('Transfer 19', {
            runId: coexistingRunId,
            memory: coexistingThread,
          });
          let prepCoexistB: { abortSignal?: AbortSignal } | undefined;
          try {
            for await (const chunk of runCoexistA.fullStream) {
              if (chunk.type === 'tool-call-approval') break;
            }
            expect(agentThreadStreamRuntime.hasThreadRun(coexistingRunId, agentABus)).toBe(true);
            prepCoexistB = agentThreadStreamRuntime.prepareRunOptions(
              { runId: coexistingRunId } as any,
              agentABus,
              undefined,
              undefined,
              'sibling-agent-b',
            );
            expect(
              agentThreadStreamRuntime.hasForeignLocalRunOwner(coexistingRunId, 'sibling-agent-a', agentABus),
            ).toBe(true);
            expect(await agentA.__abortRunAcknowledged(coexistingRunId)).toBe(false);
            expect(prepCoexistB.abortSignal?.aborted).toBe(false);
          } finally {
            agentThreadStreamRuntime.abortRun(coexistingRunId, agentABus, { expectedAgentId: 'sibling-agent-b' });
            (runCoexistA as any)?.cleanup?.();
          }

          // Production threadless resumes (both approveToolCall -> agent.ts:16834 and approveToolCallGenerate ->
          // agent.ts:2161): a plain sibling agent sharing the same Mastra bus pauses inside #execute right after
          // prepareRunOptions (which omits abortHandoff on resumes) with no memory/thread; sibling durable agentA
          // sharing the bus must not abort its prepared signal.
          let pausePlainInstructions = false;
          let atResumePrep!: () => void;
          let resumePrepEntered = new Promise<void>(resolve => {
            atResumePrep = resolve;
          });
          let releaseResumePrep!: () => void;
          let resumePrepGate = new Promise<void>(resolve => {
            releaseResumePrep = resolve;
          });
          const plainTransfer = createTool({
            id: 'transfer',
            description: 'Transfer an approved amount',
            inputSchema: z.object({ amount: z.number() }),
            requireApproval: true,
            execute: async ({ amount }) => {
              transfers.push(amount);
              return { transferred: amount };
            },
          });
          const plainModel = new MockLanguageModelV2({
            doStream: approvalModel().doStream,
            doGenerate: async () => ({
              rawCall: { rawPrompt: null, rawSettings: {} },
              finishReason: 'stop',
              usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              content: [{ type: 'text', text: 'done' }],
              warnings: [],
            }),
          });
          const plainAgentB = new Agent({
            id: 'sibling-plain-agent-b',
            name: 'Sibling Plain Agent B',
            instructions: async () => {
              if (pausePlainInstructions) {
                pausePlainInstructions = false;
                atResumePrep();
                await resumePrepGate;
              }
              return 'Transfer money once approved.';
            },
            model: plainModel,
            tools: { transfer: plainTransfer },
          });
          sharedMastra.addAgent(plainAgentB, 'plainAgentB');
          for (const [mode, amount] of [
            ['stream', 13],
            ['generate', 17],
          ] as const) {
            const threadlessRunId = `${runId}-threadless-resume-${mode}`;
            resumePrepEntered = new Promise<void>(resolve => {
              atResumePrep = resolve;
            });
            resumePrepGate = new Promise<void>(resolve => {
              releaseResumePrep = resolve;
            });
            const threadlessStart = await plainAgentB.stream(`Transfer ${amount}`, { runId: threadlessRunId });
            try {
              let sawApproval = false;
              for await (const chunk of threadlessStart.fullStream) {
                if (chunk.type === 'tool-call-approval') sawApproval = true;
              }
              expect(sawApproval).toBe(true);
              let resumePreparedSignal: AbortSignal | undefined;
              const origPrepare = agentThreadStreamRuntime.prepareRunOptions.bind(agentThreadStreamRuntime);
              const prepareSpy = vi
                .spyOn(agentThreadStreamRuntime, 'prepareRunOptions')
                .mockImplementation((opts, bus, handoffAgent, cleanupAbortedRun, ownerAgentId) => {
                  const res = origPrepare(opts, bus, handoffAgent, cleanupAbortedRun, ownerAgentId);
                  if (opts.runId === threadlessRunId) resumePreparedSignal = res.abortSignal;
                  return res;
                });
              try {
                pausePlainInstructions = true;
                const resumePromise =
                  mode === 'stream'
                    ? plainAgentB.approveToolCall({ runId: threadlessRunId, toolCallId: TOOL_CALL_ID })
                    : plainAgentB.approveToolCallGenerate({ runId: threadlessRunId, toolCallId: TOOL_CALL_ID });
                await Promise.race([
                  resumePrepEntered,
                  resumePromise.then(
                    () => {
                      throw new Error(`plainAgentB threadless ${mode} resume settled before instructions gate`);
                    },
                    err => {
                      throw err;
                    },
                  ),
                ]);
                const plainBus = plainAgentB.getPubSub()!;
                expect(resumePreparedSignal, mode).toBeDefined();
                expect(resumePreparedSignal?.aborted, mode).toBe(false);
                expect(agentThreadStreamRuntime.getThreadRunAgentId(threadlessRunId, plainBus), mode).toBe(
                  'sibling-plain-agent-b',
                );
                if (engine === 'native-default') {
                  expect(agentA.getPubSub(), mode).toBe(plainBus);
                }

                // Sibling durable agentA sharing the exact same bus tries acknowledged abort while
                // plainAgentB's threadless resume is prepared (also exercise direct runtime abortRun
                // with expectedAgentId on plainBus so both durable & native-default cover the exact bus).
                expect(await agentA.__abortRunAcknowledged(threadlessRunId), mode).toBe(false);
                expect(
                  agentThreadStreamRuntime.abortRun(threadlessRunId, plainBus, {
                    expectedAgentId: 'sibling-agent-a',
                  }),
                  mode,
                ).toBe(false);
                expect(resumePreparedSignal?.aborted, mode).toBe(false);

                releaseResumePrep();
                const resumed = await resumePromise;
                expect(await resumed.text, mode).toContain('done');
                expect(transfers, mode).toContain(amount);
              } finally {
                pausePlainInstructions = false;
                releaseResumePrep();
                prepareSpy.mockRestore();
              }
            } finally {
              (threadlessStart as any)?.cleanup?.();
            }
          }

          // Agent B's parked run remains completely live and approves cleanly (exact ordered transfers, no duplicates).
          expect(await answerOf(approve(agentB, { memory: MEMORY }))).toContain('finish');
          expect(transfers).toEqual([13, 17, 11]);
        } finally {
          publishSpy.mockRestore();
          cancelSpyA.mockRestore();
          runB?.cleanup?.();
          await sharedMastra.shutdown();
          await sharedBus.close();
        }
      },
    );

    it.runIf(engine === 'native-default' && storageVersion === 2)(
      'guards legacy unbound strict cancellation against non-concurrent foreign replacement and post-cancel foreign running replacement',
      async () => {
        const workflows = (await storage.getStore('workflows'))!;
        const legacySnapA = (generation?: string) => ({
          runId,
          status: 'suspended' as const,
          ...(generation !== undefined ? { executionGeneration: generation } : {}),
          value: {},
          context: {
            input: { __workflowKind: 'durable-agent', runId, agentId: 'teller' },
          },
          serializedStepGraph: [],
          activePaths: [],
          activeStepsPath: {},
          suspendedPaths: {},
          resumeLabels: {},
          waitingPaths: {},
          timestamp: Date.now(),
        });
        const foreignSuspendedB = () => ({
          runId,
          status: 'suspended' as const,
          executionGeneration: 'gen-foreign-b',
          value: {},
          context: {
            input: { __workflowKind: 'durable-agent', runId, agentId: 'other-agent' },
          },
          serializedStepGraph: [],
          activePaths: [],
          activeStepsPath: {},
          suspendedPaths: {},
          resumeLabels: {},
          waitingPaths: {},
          timestamp: Date.now(),
        });

        // 1. Non-concurrent store WITHOUT execution-generation snapshot write support refuses legacy
        // unbound strict cancellation (expectedAgentId set) without calling persistWorkflowSnapshot.
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          snapshot: legacySnapA('gen-legacy-a') as any,
        });
        const concurrentSpy = vi.spyOn(workflows, 'supportsConcurrentUpdates').mockReturnValue(false);
        const genWriteSpy = vi.spyOn(workflows, 'supportsExecutionGenerationSnapshotWrites').mockReturnValue(false);
        const persistSpy = vi.spyOn(workflows, 'persistWorkflowSnapshot');
        try {
          expect(
            await (agent as any).executionEngine.cancelParkedRun(runId, undefined, {
              expectedAgentId: 'teller',
              expectedExecutionGeneration: 'gen-legacy-a',
              requireUnbound: true,
            }),
          ).toBe(false);
          expect(persistSpy).not.toHaveBeenCalled();
          expect(await storedStatus()).toBe('suspended');
        } finally {
          persistSpy.mockRestore();
          genWriteSpy.mockRestore();
          concurrentSpy.mockRestore();
        }

        // 2. Non-concurrent store WITH execution-generation snapshot write support: pause legacy A's
        // persistWorkflowSnapshot, replace with foreign suspended B, and assert stale A cannot overwrite B.
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          snapshot: legacySnapA('gen-legacy-a-2') as any,
        });
        const concurrentSpy2 = vi.spyOn(workflows, 'supportsConcurrentUpdates').mockReturnValue(false);
        const origPersist = workflows.persistWorkflowSnapshot.bind(workflows);
        let atPersist!: () => void;
        const persistEntered = new Promise<void>(resolve => {
          atPersist = resolve;
        });
        let releasePersist!: () => void;
        const persistGate = new Promise<void>(resolve => {
          releasePersist = resolve;
        });
        let holdFirst = true;
        const delayedPersistSpy = vi.spyOn(workflows, 'persistWorkflowSnapshot').mockImplementation(async args => {
          if (holdFirst && args.runId === runId && args.snapshot.status === 'canceled') {
            holdFirst = false;
            atPersist();
            await persistGate;
          }
          return origPersist(args);
        });
        try {
          const cancelA = (agent as any).executionEngine.cancelParkedRun(runId, undefined, {
            expectedAgentId: 'teller',
            expectedExecutionGeneration: 'gen-legacy-a-2',
            requireUnbound: true,
          });
          await persistEntered;
          await origPersist({
            workflowName: DurableStepIds.AGENTIC_LOOP,
            runId,
            snapshot: foreignSuspendedB() as any,
          });
          releasePersist();
          expect(await cancelA).toBe(false);
          const after = await workflows.loadWorkflowSnapshot({
            workflowName: DurableStepIds.AGENTIC_LOOP,
            runId,
          });
          expect(after?.status).toBe('suspended');
          expect((after?.context as any)?.input?.agentId).toBe('other-agent');
        } finally {
          releasePersist();
          delayedPersistSpy.mockRestore();
          concurrentSpy2.mockRestore();
        }

        // 2b. Initial strict read sees legacy unbound A, then same-agent BOUND B replaces A BEFORE
        // `#cancelParkedRow` reads storage: strict cancellation must NOT adopt B's generation or cancel B.
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          snapshot: {
            ...legacySnapA('gen-bound-b'),
            context: {
              input: {
                __workflowKind: 'durable-agent',
                runId,
                agentId: 'teller',
                runtimeBindingId: 'bound-replacement-b',
              },
            },
          } as any,
        });
        await onOtherServer(async other => {
          const getRunOnceSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
            runId,
            workflowName: DurableStepIds.AGENTIC_LOOP,
            snapshot: legacySnapA('gen-legacy-a-2b'),
          } as any);
          try {
            expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
            const after = await workflows.loadWorkflowSnapshot({
              workflowName: DurableStepIds.AGENTIC_LOOP,
              runId,
            });
            expect(after?.status).toBe('suspended');
            expect((after?.context as any)?.input?.runtimeBindingId).toBe('bound-replacement-b');
          } finally {
            getRunOnceSpy.mockRestore();
          }
        });

        // 2c. Initial strict read sees generationless legacy unbound A, then same-agent generation-bearing
        // unbound B replaces A before `#cancelParkedRow`: must fail closed and leave B suspended.
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          snapshot: legacySnapA('gen-unbound-b-2c') as any,
        });
        expect(
          await (agent as any).executionEngine.cancelParkedRun(runId, undefined, {
            expectedAgentId: 'teller',
            requireUnbound: true,
          }),
        ).toBe(false);
        await onOtherServer(async other => {
          const getRunOnceSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
            runId,
            workflowName: DurableStepIds.AGENTIC_LOOP,
            snapshot: legacySnapA(undefined),
          } as any);
          try {
            expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
            const after = await workflows.loadWorkflowSnapshot({
              workflowName: DurableStepIds.AGENTIC_LOOP,
              runId,
            });
            expect(after?.status).toBe('suspended');
            expect(after?.executionGeneration).toBe('gen-unbound-b-2c');
          } finally {
            getRunOnceSpy.mockRestore();
          }
        });

        // 3. Initial strict read sees legacy unbound A, then storage transitions to RUNNING foreign B
        // before cancellation/verification: __abortRunAcknowledged MUST NOT issue a bare-runId remote abort.
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          snapshot: {
            ...foreignSuspendedB(),
            status: 'running',
          } as any,
        });
        await onOtherServer(async other => {
          let foreignListenerCalled = false;
          const unsubForeign = await subscribeToAbortRequests(other.agent.getPubSub()!, runId, () => {
            foreignListenerCalled = true;
          });
          const getRunOnceSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce({
            runId,
            workflowName: DurableStepIds.AGENTIC_LOOP,
            snapshot: legacySnapA('gen-legacy-a-3'),
          } as any);
          try {
            expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
            expect(foreignListenerCalled).toBe(false);
          } finally {
            getRunOnceSpy.mockRestore();
            await unsubForeign();
          }
        });

        // 3b. Running stored legacy unbound A (same agent, valid generation, no runtimeBindingId):
        // cancellation loses to running A, and exact remote targeting cannot be established over the bare
        // runId topic, so __abortRunAcknowledged MUST fail closed without publishing an identity-free abort.
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          snapshot: {
            ...legacySnapA('gen-legacy-running-3b'),
            status: 'running',
          } as any,
        });
        await onOtherServer(async other => {
          let unboundListenerCalled = false;
          const unsubUnbound = await subscribeToAbortRequests(other.agent.getPubSub()!, runId, () => {
            unboundListenerCalled = true;
          });
          const publishSpy = vi.spyOn(other.agent.getPubSub()!, 'publish');
          try {
            expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
            expect(unboundListenerCalled).toBe(false);
            expect(
              publishSpy.mock.calls.filter(([, ev]) => ev?.type === AgentControlEventTypes.ABORT_REQUEST),
            ).toHaveLength(0);
          } finally {
            publishSpy.mockRestore();
            await unsubUnbound();
          }
        });

        // 3c. Initial strict read sees NO stored row (`stored: false`), then foreign unbound B appears in
        // storage with a live listener BEFORE cancelParkedExecution runs: must fail closed without publishing
        // a bare-runId remote abort against B — both when unheld AND when the caller holds a bindingless
        // local thread reservation (`held === true`, `wasParked === false`).
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          snapshot: {
            ...foreignSuspendedB(),
            status: 'running',
          } as any,
        });
        await onOtherServer(async other => {
          let foreignListenerCalled = false;
          const unsubForeign = await subscribeToAbortRequests(other.agent.getPubSub()!, runId, () => {
            foreignListenerCalled = true;
          });
          const publishSpy = vi.spyOn(other.agent.getPubSub()!, 'publish');
          const getRunOnceSpy = vi.spyOn(workflows, 'getWorkflowRunById').mockResolvedValueOnce(null);
          try {
            expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
            expect(foreignListenerCalled).toBe(false);
            expect(
              publishSpy.mock.calls.filter(([, ev]) => ev?.type === AgentControlEventTypes.ABORT_REQUEST),
            ).toHaveLength(0);
          } finally {
            getRunOnceSpy.mockRestore();
            publishSpy.mockRestore();
            await unsubForeign();
          }

          // Held bindingless local reservation variant (`held === true`, `wasParked === false`):
          let foreignHeldListenerCalled = false;
          const unsubForeignHeld = await subscribeToAbortRequests(other.agent.getPubSub()!, runId, () => {
            foreignHeldListenerCalled = true;
          });
          const publishHeldSpy = vi.spyOn(other.agent.getPubSub()!, 'publish');
          const releaseLocalRes = agentThreadStreamRuntime.reserveRun(
            { runId, memory: { resource: 'customer', thread: `held-bare-${runId}` } } as any,
            other.agent.getPubSub()!,
            other.agent.id,
          );
          try {
            expect(await other.agent.__abortRunAcknowledged(runId)).toBe(false);
            expect(foreignHeldListenerCalled).toBe(false);
            expect(
              publishHeldSpy.mock.calls.filter(([, ev]) => ev?.type === AgentControlEventTypes.ABORT_REQUEST),
            ).toHaveLength(0);
          } finally {
            releaseLocalRes?.();
            publishHeldSpy.mockRestore();
            await unsubForeignHeld();
          }
        });

        // 4. Successful legacy unbound cancellation followed by foreign replacement before cleanup/remote-abort:
        // must NOT publish terminal announcement on B's run topic, must NOT release B's listener, and must NOT
        // send a bare-runId remote abort to B.
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          snapshot: legacySnapA('gen-legacy-a-4') as any,
        });
        await onOtherServer(async other => {
          let foreignListenerCalled = false;
          const unsubForeign = await subscribeToAbortRequests(other.agent.getPubSub()!, runId, () => {
            foreignListenerCalled = true;
          });
          const publishSpy = vi.spyOn(other.agent.getPubSub()!, 'publish');
          // Replace storage row with foreign running B right after cancelParkedRun commits (during signal close).
          const closeSpy = vi.spyOn(other.agent as any, 'closeParkedStoredSignals').mockImplementation(async () => {
            await workflows.persistWorkflowSnapshot({
              workflowName: DurableStepIds.AGENTIC_LOOP,
              runId,
              snapshot: { ...foreignSuspendedB(), status: 'running' } as any,
            });
            return true;
          });
          try {
            expect(await other.agent.__abortRunAcknowledged(runId)).toBe(true);
            expect(foreignListenerCalled).toBe(false);
            expect(publishSpy).not.toHaveBeenCalled();
          } finally {
            closeSpy.mockRestore();
            publishSpy.mockRestore();
            await unsubForeign();
          }
        });

        // 5. Real worker placeholder seeded via `ensureRemoteAbortListener` (already holding an
        // AbortController and unbound listener) for legacy unbound A: while A's announceCanceledRun
        // terminal publication is blocked, replacement B calls `ensureRemoteAbortListener` with its
        // bound runtimeBindingId AND attaches an actual run-stream reader (minGeneration: 9).
        // B must receive a fresh entry, fresh AbortController, and fresh bound listener (never inheriting
        // A's controller or unbound listener); A's delayed ABORT carries A's captured generation so B's
        // reader drops it; and A's finally + listener cleanup must neither abort B's controller nor detach B's listener.
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          snapshot: legacySnapA('gen-legacy-a-5') as any,
        });
        await onOtherServer(async other => {
          const otherBus = other.agent.getPubSub()!;
          const rawOtherBus = otherBus.__rawBus();
          const origPublish = rawOtherBus.publish.bind(rawOtherBus);
          // Seed A's real worker placeholder through ensureRemoteAbortListener itself (with controller + unbound listener).
          await ensureRemoteAbortListener(otherBus, runId, undefined, other.mastra);
          const placeholderA = getRunRegistryEntry(runId, other.mastra);
          expect(placeholderA?.isPlaceholder).toBe(true);
          expect(placeholderA?.abortController).toBeDefined();
          expect(placeholderA?.remoteAbortListener).toBeDefined();
          const controllerA = placeholderA?.abortController;
          const listenerA = placeholderA?.remoteAbortListener;

          let atAbortPublish!: () => void;
          const abortPublishEntered = new Promise<void>(resolve => {
            atAbortPublish = resolve;
          });
          let releaseAbortPublish!: () => void;
          const abortPublishGate = new Promise<void>(resolve => {
            releaseAbortPublish = resolve;
          });
          let publishedAbortGeneration: unknown;
          let holdOnce = true;
          const publishSpy = vi.spyOn(rawOtherBus, 'publish').mockImplementation(async (topic, event, options) => {
            if (holdOnce && topic === AGENT_STREAM_TOPIC(runId) && event?.type === AgentStreamEventTypes.ABORT) {
              holdOnce = false;
              publishedAbortGeneration = (event as { generation?: unknown }).generation;
              atAbortPublish();
              await abortPublishGate;
            }
            return origPublish(topic, event, options);
          });
          let readerBCleanup: (() => void) | undefined;
          try {
            const ackPromise = other.agent.__abortRunAcknowledged(runId);
            await abortPublishEntered;
            expect(typeof publishedAbortGeneration).toBe('number');
            expect(publishedAbortGeneration as number).toBeLessThan(9);

            // While A's terminal publication is in flight, replacement B installs its bound abort listener
            // over A's populated worker placeholder AND opens B's actual run-stream reader (minGeneration: 9).
            await ensureRemoteAbortListener(
              otherBus,
              runId,
              'binding-replacement-b-5',
              other.mastra,
              undefined,
              'other-agent',
            );
            const entryB = getRunRegistryEntry(runId, other.mastra);
            expect(entryB).toBeDefined();
            expect(entryB).not.toBe(placeholderA);
            expect(entryB?.runtimeBindingId).toBe('binding-replacement-b-5');
            expect(entryB?.abortController).toBeDefined();
            expect(entryB?.abortController).not.toBe(controllerA);
            expect(entryB?.remoteAbortListener).toBeDefined();
            expect(entryB?.remoteAbortListener).not.toBe(listenerA);
            expect(entryB?.abortController?.signal.aborted).toBe(false);

            let readerBAborted = false;
            const readerB = createDurableAgentStream({
              pubsub: otherBus,
              runId,
              minGeneration: 9,
              messageId: 'msg-reader-b-5',
              model: { modelId: 'test', provider: 'test', version: 'v3' },
              onAbort: () => {
                readerBAborted = true;
              },
            });
            readerBCleanup = readerB.cleanup;
            await readerB.ready;
            const readerBChunks: any[] = [];
            const readerBConsume = (async () => {
              for await (const chunk of readerB.output.fullStream) readerBChunks.push(chunk);
            })();

            // Release A's delayed ABORT publication while B's reader is live.
            releaseAbortPublish();
            expect(await ackPromise).toBe(true);

            // Publish B's own chunk + finish at generation 9: B's reader MUST still be open and receive them!
            await origPublish(AGENT_STREAM_TOPIC(runId), {
              type: AgentStreamEventTypes.CHUNK,
              runId,
              generation: 9,
              data: { type: 'text-delta', runId, from: 'AGENT', payload: { id: 't1', text: 'alive-B' } },
            } as any);
            await origPublish(AGENT_STREAM_TOPIC(runId), {
              type: AgentStreamEventTypes.FINISH,
              runId,
              generation: 9,
              data: {
                stepResult: { reason: 'stop', warnings: [], isContinued: false },
                output: {
                  usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                  steps: [],
                  text: 'alive-B',
                },
              },
            } as any);
            await readerBConsume;
            expect(readerBAborted).toBe(false);
            expect(readerBChunks.some(c => c.type === 'abort')).toBe(false);
            expect(readerBChunks.some(c => c.type === 'text-delta' && c.payload?.text === 'alive-B')).toBe(true);

            // Replacement B's fresh controller and bound listener must still be intact and responsive after A's cleanup.
            expect(getRunRegistryEntry(runId, other.mastra)).toBe(entryB);
            expect(entryB?.remoteAbortListener).toBeDefined();
            expect(entryB?.abortController?.signal.aborted).toBe(false);
            expect(await requestBoundAcknowledgedAbort(otherBus, runId, 'binding-replacement-b-5')).toBe(true);
            expect(entryB?.abortController?.signal.aborted).toBe(true);
          } finally {
            releaseAbortPublish();
            publishSpy.mockRestore();
            readerBCleanup?.();
            getRunRegistryEntry(runId, other.mastra)?.cleanup?.();
            deleteRunRegistryEntry(runId, other.mastra);
          }
        });

        // 6. Sequential legacy unbound executions sharing `runId` with distinct persisted executionGenerations
        // on the same agent instance must NOT deduplicate away the second execution's ABORT terminal.
        const seqRunId = `${runId}-seq-unbound-terminals`;
        await onOtherServer(async other => {
          const otherBus = other.agent.getPubSub()!;
          const rawOtherBus = otherBus.__rawBus();
          const publishedAborts: Array<{ topic: string; generation?: number }> = [];
          const origPublish = rawOtherBus.publish.bind(rawOtherBus);
          const publishSpy = vi.spyOn(rawOtherBus, 'publish').mockImplementation(async (topic, event, options) => {
            if (topic === AGENT_STREAM_TOPIC(seqRunId) && event?.type === AgentStreamEventTypes.ABORT) {
              publishedAborts.push({ topic, generation: (event as { generation?: number }).generation });
            }
            return origPublish(topic, event, options);
          });
          try {
            await workflows.persistWorkflowSnapshot({
              workflowName: DurableStepIds.AGENTIC_LOOP,
              runId: seqRunId,
              snapshot: {
                ...legacySnapA('gen-seq-1'),
                runId: seqRunId,
                context: { input: { __workflowKind: 'durable-agent', runId: seqRunId, agentId: 'teller' } },
              } as any,
            });
            expect(await other.agent.__abortRunAcknowledged(seqRunId)).toBe(true);
            expect(publishedAborts).toHaveLength(1);

            await workflows.persistWorkflowSnapshot({
              workflowName: DurableStepIds.AGENTIC_LOOP,
              runId: seqRunId,
              snapshot: {
                ...legacySnapA('gen-seq-2'),
                runId: seqRunId,
                context: { input: { __workflowKind: 'durable-agent', runId: seqRunId, agentId: 'teller' } },
              } as any,
            });
            expect(await other.agent.__abortRunAcknowledged(seqRunId)).toBe(true);
            expect(publishedAborts).toHaveLength(2);
          } finally {
            publishSpy.mockRestore();
          }
        });
      },
    );

    it.runIf((engine === 'native-default' || engine === 'durable' || engine === 'evented') && storageVersion === 2)(
      'releases a continued stored-watcher thread record when another server cancels storage without delivering a terminal to the original reader',
      async () => {
        const workflows = (await storage.getStore('workflows'))!;
        const lostResumeRunId = `${runId}-lost-resume-stored-watcher`;
        const lostResumeThread = { resource: 'customer', thread: `lost-resume-${lostResumeRunId}` };
        await onOtherServer(
          async serverA => {
            const firstRun = await serverA.agent.stream('Transfer 21', {
              runId: lostResumeRunId,
              memory: lostResumeThread,
              closeOnSuspend: false,
            });
            try {
              // Keep consuming `firstRun.fullStream` without breaking so the original owning
              // reader (`closeOnSuspend: false`) stays actively subscribed across suspension.
              let sawFirstApproval!: () => void;
              const firstApprovalSeen = new Promise<void>(resolve => {
                sawFirstApproval = resolve;
              });
              let afterApproval = false;
              const firstRunPostApprovalChunks: any[] = [];
              let firstRunSettled = false;
              const firstRunConsumed = (async () => {
                for await (const chunk of firstRun.fullStream) {
                  if (afterApproval) {
                    firstRunPostApprovalChunks.push(chunk);
                  } else if (chunk.type === 'tool-call-approval') {
                    afterApproval = true;
                    sawFirstApproval();
                  }
                }
              })().finally(() => {
                firstRunSettled = true;
              });
              await firstApprovalSeen;
              await vi.waitFor(async () => {
                const snap = await workflows.loadWorkflowSnapshot({
                  workflowName: DurableStepIds.AGENTIC_LOOP,
                  runId: lostResumeRunId,
                });
                expect(snap?.status).toBe('suspended');
                expect(agentThreadStreamRuntime.isRunParked(lostResumeRunId, serverA.agent.getPubSub())).toBe(true);
              });

              // Pause right after `continueRun` unparks the local thread record (before `run.resume` hits storage),
              // cancel storage directly as if another server canceled it without delivering any terminal to serverA.
              const origContinue = agentThreadStreamRuntime.continueRun.bind(agentThreadStreamRuntime);
              let continued = false;
              const continueSpy = vi
                .spyOn(agentThreadStreamRuntime, 'continueRun')
                .mockImplementation((ag, out, opts, bus, claim) => {
                  const ok = origContinue(ag, out, opts, bus, claim);
                  if (out.runId === lostResumeRunId) continued = ok;
                  return ok;
                });
              const workflow = (serverA.agent as any).getWorkflow();
              const origCreateRun = workflow.createRun.bind(workflow);
              let canceledDirectly = false;
              const createRunSpy = vi.spyOn(workflow, 'createRun').mockImplementation(async (args: any) => {
                if (!canceledDirectly && args?.runId === lostResumeRunId) {
                  canceledDirectly = true;
                  const updated = await workflows.updateWorkflowState({
                    workflowName: DurableStepIds.AGENTIC_LOOP,
                    runId: lostResumeRunId,
                    opts: { status: 'canceled', expectedStatus: 'suspended' },
                  });
                  expect(updated?.status).toBe('canceled');
                }
                return origCreateRun(args);
              });
              try {
                const resumed = await serverA.agent.approveToolCall({
                  runId: lostResumeRunId,
                  toolCallId: TOOL_CALL_ID,
                  memory: lostResumeThread,
                });
                // Consume the resumed segment; it must end with an error/abort because storage was canceled.
                const resumedTypes: string[] = [];
                let resumedErr: unknown;
                try {
                  for await (const chunk of resumed.fullStream) {
                    resumedTypes.push(chunk.type);
                  }
                } catch (err) {
                  resumedErr = err;
                }
                expect(
                  resumedErr !== undefined || resumedTypes.includes('error') || resumedTypes.includes('abort'),
                ).toBe(true);
                expect(continued).toBe(true);
                expect(canceledDirectly).toBe(true);

                // The local thread record AND the original owning reader must BOTH settle immediately
                // BEFORE `firstRun.cleanup()` is ever called, despite no cancellation terminal arriving.
                await vi.waitFor(() => {
                  expect(firstRunSettled).toBe(true);
                  expect(
                    agentThreadStreamRuntime.getActiveThreadRunId(
                      { resourceId: lostResumeThread.resource, threadId: lostResumeThread.thread },
                      serverA.agent.getPubSub(),
                    ),
                  ).toBeUndefined();
                  expect(agentThreadStreamRuntime.hasThreadRun(lostResumeRunId, serverA.agent.getPubSub())).toBe(false);
                });
                await firstRunConsumed;

                // Even BEFORE `firstRun.cleanup()` is called, the thread must immediately accept a fresh turn.
                const nextTurnRunId = `${lostResumeRunId}-next-turn`;
                const nextTurn = await serverA.agent.stream('Transfer 23', {
                  runId: nextTurnRunId,
                  memory: lostResumeThread,
                });
                try {
                  const nextTurnTypes: string[] = [];
                  for await (const chunk of nextTurn.fullStream) {
                    nextTurnTypes.push(chunk.type);
                    if (chunk.type === 'tool-call-approval') break;
                  }
                  expect(nextTurnTypes).toContain('tool-call-approval');
                } finally {
                  await serverA.agent.__abortRunAcknowledged(nextTurnRunId).catch(() => {});
                  (nextTurn as any).cleanup?.();
                }

                // STILL WITHOUT calling `firstRun.cleanup()`, delete the canceled workflow rows and reuse
                // the EXACT SAME `lostResumeRunId` on serverA: the successor must start cleanly, and the
                // detached original reader must receive ZERO events from the higher-generation successor!
                await workflows.deleteWorkflowRunClosure({
                  workflowName: DurableStepIds.AGENTIC_LOOP,
                  runId: lostResumeRunId,
                  expectedResourceId: lostResumeThread.resource,
                });
                await workflows.deleteWorkflowRunById({
                  workflowName: DurableStepIds.AGENTIC_EXECUTION,
                  runId: lostResumeRunId,
                });
                await workflows.deleteWorkflowRunById({
                  workflowName: DurableStepIds.AGENTIC_LOOP,
                  runId: lostResumeRunId,
                });
                const rerun = await serverA.agent.stream('Transfer 22', {
                  runId: lostResumeRunId,
                  memory: lostResumeThread,
                });
                try {
                  const rerunTypes: string[] = [];
                  for await (const chunk of rerun.fullStream) {
                    rerunTypes.push(
                      chunk.type === 'error' ? `error:${(chunk as any).payload?.error?.message}` : chunk.type,
                    );
                    if (chunk.type === 'tool-call-approval') {
                      break;
                    }
                  }
                  expect(rerunTypes).toContain('tool-call-approval');
                  expect(firstRunPostApprovalChunks).toHaveLength(0);
                } finally {
                  await serverA.agent.__abortRunAcknowledged(lostResumeRunId).catch(() => {});
                  (rerun as any).cleanup?.();
                }
              } finally {
                createRunSpy.mockRestore();
                continueSpy.mockRestore();
              }
            } finally {
              (firstRun as any).cleanup?.();
            }
          },
          { memory: true },
        );
      },
    );

    it.runIf((engine === 'native-default' || engine === 'durable' || engine === 'evented') && storageVersion === 2)(
      'retries and reconciles lost-resume cancellation cleanup across transient snapshot read failures',
      async () => {
        const workflows = (await storage.getStore('workflows'))!;
        const lostResumeRunId = `${runId}-lost-resume-outage`;
        await onOtherServer(
          async serverA => {
            // Transient snapshot read failures during lost-resume cancellation check:
            // (a) 1 failure -> immediate retry confirms cancellation and detaches reader immediately;
            // (b) 3 failures -> sustained outage reconciles in the background once storage recovers;
            // (c) 10 failures -> exceeds any fixed retry count; capped backoff + thread-access nudge
            //     still reconciles once storage recovers, AND a user `onError` callback awaiting the
            //     original stream's completion does not deadlock cancellation teardown.
            for (const outageFailures of [1, 3, 10] as const) {
              const retryLostRunId = `${lostResumeRunId}-snap-outage-${outageFailures}`;
              const retryLostThread = { resource: 'customer', thread: `lost-outage-${outageFailures}-${runId}` };
              const run1 = await serverA.agent.stream('Transfer 25', {
                runId: retryLostRunId,
                memory: retryLostThread,
                closeOnSuspend: false,
              });
              try {
                let sawApproval1!: () => void;
                const approval1Seen = new Promise<void>(resolve => {
                  sawApproval1 = resolve;
                });
                let run1Settled = false;
                const run1Consumed = (async () => {
                  for await (const chunk of run1.fullStream) {
                    if (chunk.type === 'tool-call-approval') sawApproval1();
                  }
                })().finally(() => {
                  run1Settled = true;
                });
                await approval1Seen;
                await vi.waitFor(async () => {
                  const snap = await workflows.loadWorkflowSnapshot({
                    workflowName: DurableStepIds.AGENTIC_LOOP,
                    runId: retryLostRunId,
                  });
                  expect(snap?.status).toBe('suspended');
                  expect(agentThreadStreamRuntime.isRunParked(retryLostRunId, serverA.agent.getPubSub())).toBe(true);
                });

                const workflow = (serverA.agent as any).getWorkflow();
                const origCreateRun = workflow.createRun.bind(workflow);
                const origLoadSnap = workflows.loadWorkflowSnapshot.bind(workflows);
                let canceledInStorage = false;
                let remainingLoadFailures = outageFailures;
                const createRunSpy = vi.spyOn(workflow, 'createRun').mockImplementation(async (args: any) => {
                  if (!canceledInStorage && args?.runId === retryLostRunId) {
                    canceledInStorage = true;
                    const updated = await workflows.updateWorkflowState({
                      workflowName: DurableStepIds.AGENTIC_LOOP,
                      runId: retryLostRunId,
                      opts: { status: 'canceled', expectedStatus: 'suspended' },
                    });
                    expect(updated?.status).toBe('canceled');
                  }
                  return origCreateRun(args);
                });
                const loadSnapSpy = vi.spyOn(workflows, 'loadWorkflowSnapshot').mockImplementation(async args => {
                  if (canceledInStorage && args.runId === retryLostRunId && remainingLoadFailures > 0) {
                    remainingLoadFailures -= 1;
                    throw new Error('transient lost-resume snapshot outage');
                  }
                  return origLoadSnap(args);
                });
                let onErrorSawRun1Settled = false;
                try {
                  const resumed = await serverA.agent.approveToolCall({
                    runId: retryLostRunId,
                    toolCallId: TOOL_CALL_ID,
                    memory: retryLostThread,
                    // For outageFailures === 1, await `run1Consumed` directly inside user `onError`
                    // to verify teardown runs before user `onError` (no circular deadlock!).
                    ...(outageFailures === 1
                      ? {
                          onError: async () => {
                            await run1Consumed;
                            onErrorSawRun1Settled = true;
                          },
                        }
                      : {}),
                  });
                  try {
                    for await (const _chunk of resumed.fullStream) {
                      // drain resumed segment error/abort
                    }
                  } catch {
                    // expected rejection/error on lost resume
                  }
                  expect(canceledInStorage).toBe(true);

                  // For the 10-failure outage case, simulate subsequent thread access nudging
                  // reconciliation across all 10 transient failures so storage recovery clears the
                  // thread promptly even well past any fixed retry schedule.
                  if (outageFailures === 10) {
                    await vi.waitFor(
                      () => {
                        agentThreadStreamRuntime.getThreadState(
                          { resourceId: retryLostThread.resource, threadId: retryLostThread.thread },
                          serverA.agent.getPubSub(),
                        );
                        expect(remainingLoadFailures).toBe(0);
                        expect(run1Settled).toBe(true);
                        expect(
                          agentThreadStreamRuntime.getActiveThreadRunId(
                            { resourceId: retryLostThread.resource, threadId: retryLostThread.thread },
                            serverA.agent.getPubSub(),
                          ),
                        ).toBeUndefined();
                        expect(agentThreadStreamRuntime.hasThreadRun(retryLostRunId, serverA.agent.getPubSub())).toBe(
                          false,
                        );
                      },
                      { timeout: 5_000 },
                    );
                  } else {
                    await vi.waitFor(
                      () => {
                        expect(remainingLoadFailures).toBe(0);
                        expect(run1Settled).toBe(true);
                        if (outageFailures === 1) expect(onErrorSawRun1Settled).toBe(true);
                        expect(
                          agentThreadStreamRuntime.getActiveThreadRunId(
                            { resourceId: retryLostThread.resource, threadId: retryLostThread.thread },
                            serverA.agent.getPubSub(),
                          ),
                        ).toBeUndefined();
                        expect(agentThreadStreamRuntime.hasThreadRun(retryLostRunId, serverA.agent.getPubSub())).toBe(
                          false,
                        );
                      },
                      { timeout: 5_000 },
                    );
                  }
                  await run1Consumed;
                } finally {
                  loadSnapSpy.mockRestore();
                  createRunSpy.mockRestore();
                }
              } finally {
                (run1 as any).cleanup?.();
              }
            }
          },
          { memory: true },
        );
      },
    );

    it.runIf((engine === 'native-default' || engine === 'durable' || engine === 'evented') && storageVersion === 2)(
      'detaches both initial and intermediate continued readers on lost resume after partial approval',
      async () => {
        const workflows = (await storage.getStore('workflows'))!;
        const lostResumeRunId = `${runId}-lost-resume-partial`;
        // Start -> successful partial resume (continues with closeOnSuspend: false) -> suspend ->
        // losing resume: BOTH the initial reader AND the intermediate resumed reader must settle
        // BEFORE manual cleanup and receive ZERO events from a same-ID successor!
        const partialRunId = `${lostResumeRunId}-intermediate-readers`;
        const partialThread = { resource: 'customer', thread: `partial-lost-${runId}` };
        const twoToolModel = () =>
          new MockLanguageModelV2({
            doStream: async ({ prompt }) => ({
              rawCall: { rawPrompt: null, rawSettings: {} },
              warnings: [],
              stream: convertArrayToReadableStream([
                { type: 'stream-start', warnings: [] },
                { type: 'response-metadata', id: 'id-two', modelId: 'mock-model-id', timestamp: new Date(0) },
                ...(prompt.some(m => m.role === 'tool')
                  ? [
                      { type: 'text-start' as const, id: 't-done' },
                      { type: 'text-delta' as const, id: 't-done', delta: 'all-done' },
                      { type: 'text-end' as const, id: 't-done' },
                      {
                        type: 'finish' as const,
                        finishReason: 'stop' as const,
                        usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                      },
                    ]
                  : [
                      {
                        type: 'tool-call' as const,
                        toolCallId: 'call-a',
                        toolName: 'ask_step',
                        input: JSON.stringify({ step: 'a' }),
                      },
                      {
                        type: 'tool-call' as const,
                        toolCallId: 'call-b',
                        toolName: 'ask_step',
                        input: JSON.stringify({ step: 'b' }),
                      },
                      {
                        type: 'finish' as const,
                        finishReason: 'tool-calls' as const,
                        usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                      },
                    ]),
              ]),
            }),
          });
        const partialBus = new EventEmitterPubSub();
        const partialConfig = {
          id: 'teller',
          name: 'Teller',
          instructions: 'Ask two parallel questions.',
          model: twoToolModel(),
          memory: new MockMemory({ storage, options: { lastMessages: false } }),
          tools: {
            ask_step: createTool({
              id: 'ask_step',
              description: 'Ask a question and suspend for the answer',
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
            }),
          },
        };
        const partialAgent: any =
          engine === 'durable'
            ? new DurableAgent({ agent: new Agent(partialConfig), pubsub: partialBus, storageVersion })
            : engine === 'evented'
              ? new EventedAgent({ agent: new Agent(partialConfig), pubsub: partialBus, storageVersion })
              : new Agent({
                  ...partialConfig,
                  durable: { executionEngine: 'default', storageVersion },
                });
        const partialMastra = new Mastra({
          storage,
          pubsub: partialBus,
          agents: { teller: partialAgent },
          logger: false,
        });
        if (engine === 'evented') {
          await partialMastra.startWorkers();
        }
        try {
          const startRun = await partialAgent.stream('Ask a and b', {
            runId: partialRunId,
            memory: partialThread,
            closeOnSuspend: false,
          });
          let sawStartSuspended!: () => void;
          const startSuspendedSeen = new Promise<void>(resolve => {
            sawStartSuspended = resolve;
          });
          let startSuspended = false;
          const startPostChunks: any[] = [];
          let startSettled = false;
          const startConsumed = (async () => {
            for await (const chunk of startRun.fullStream) {
              if (startSuspended) {
                startPostChunks.push(chunk);
              } else if (chunk.type === 'tool-call-suspended') {
                sawStartSuspended();
              }
            }
          })().finally(() => {
            startSettled = true;
          });
          await startSuspendedSeen;
          await vi.waitFor(async () => {
            const snap = await workflows.loadWorkflowSnapshot({
              workflowName: DurableStepIds.AGENTIC_LOOP,
              runId: partialRunId,
            });
            expect(snap?.status).toBe('suspended');
            expect(Object.keys(snap?.resumeLabels ?? {}).sort()).toEqual(['call-a', 'call-b']);
            expect(agentThreadStreamRuntime.isRunParked(partialRunId, partialAgent.getPubSub())).toBe(true);
          });
          startSuspended = true;

          // Resume only call-a with closeOnSuspend: false so the intermediate resumed reader
          // ALSO stays open while call-b remains suspended!
          const intermediateRun = await partialAgent.resumeStream(
            { answer: 'alpha' },
            {
              runId: partialRunId,
              toolCallId: 'call-a',
              memory: partialThread,
              closeOnSuspend: false,
            },
          );
          let sawIntermediateToolResult!: () => void;
          const intermediateToolResultSeen = new Promise<void>(resolve => {
            sawIntermediateToolResult = resolve;
          });
          let afterIntermediateToolResult = false;
          const intermediatePostChunks: any[] = [];
          let intermediateSettled = false;
          const intermediateConsumed = (async () => {
            for await (const chunk of intermediateRun.fullStream) {
              if (afterIntermediateToolResult) {
                intermediatePostChunks.push(chunk);
              } else if (chunk.type === 'tool-result') {
                afterIntermediateToolResult = true;
                sawIntermediateToolResult();
              }
            }
          })().finally(() => {
            intermediateSettled = true;
          });
          await intermediateToolResultSeen;
          await vi.waitFor(() =>
            expect(agentThreadStreamRuntime.isRunParked(partialRunId, partialAgent.getPubSub())).toBe(true),
          );

          // Now cancel storage directly when resuming call-b (no terminal delivered to either reader).
          const partialWf = partialAgent.getWorkflow();
          const origPartialCreate = partialWf.createRun.bind(partialWf);
          let canceledPartial = false;
          const createPartialSpy = vi.spyOn(partialWf, 'createRun').mockImplementation(async (args: any) => {
            if (!canceledPartial && args?.runId === partialRunId) {
              canceledPartial = true;
              const updated = await workflows.updateWorkflowState({
                workflowName: DurableStepIds.AGENTIC_LOOP,
                runId: partialRunId,
                opts: { status: 'canceled', expectedStatus: 'suspended' },
              });
              expect(updated?.status).toBe('canceled');
            }
            return origPartialCreate(args);
          });
          try {
            const losingRun = await partialAgent.resumeStream(
              { answer: 'beta' },
              {
                runId: partialRunId,
                toolCallId: 'call-b',
                memory: partialThread,
              },
            );
            try {
              for await (const _chunk of losingRun.fullStream) {
                // drain losing segment error/abort
              }
            } catch {
              // expected abort/error
            }
            expect(canceledPartial).toBe(true);

            // BEFORE calling either `startRun.cleanup()` or `intermediateRun.cleanup()`, BOTH
            // readers must settle and the thread must be released!
            await vi.waitFor(() => {
              expect(startSettled).toBe(true);
              expect(intermediateSettled).toBe(true);
              expect(agentThreadStreamRuntime.hasThreadRun(partialRunId, partialAgent.getPubSub())).toBe(false);
            });
            await Promise.all([startConsumed, intermediateConsumed]);

            const startChunksBeforeRerun = startPostChunks.length;
            const intermediateChunksBeforeRerun = intermediatePostChunks.length;
            // STILL WITHOUT calling cleanup() on startRun or intermediateRun, delete the canceled
            // rows and start a same-ID successor: neither old reader may receive any successor event!
            await workflows.deleteWorkflowRunClosure({
              workflowName: DurableStepIds.AGENTIC_LOOP,
              runId: partialRunId,
              expectedResourceId: partialThread.resource,
            });
            await workflows.deleteWorkflowRunById({
              workflowName: DurableStepIds.AGENTIC_EXECUTION,
              runId: partialRunId,
            });
            await workflows.deleteWorkflowRunById({
              workflowName: DurableStepIds.AGENTIC_LOOP,
              runId: partialRunId,
            });
            const partialRerun = await partialAgent.stream('Ask a and b again', {
              runId: partialRunId,
              memory: partialThread,
            });
            try {
              const rerunTypes: string[] = [];
              for await (const chunk of partialRerun.fullStream) {
                rerunTypes.push(chunk.type);
                if (chunk.type === 'tool-call-suspended') break;
              }
              expect(rerunTypes).toContain('tool-call-suspended');
              expect(startPostChunks.length).toBe(startChunksBeforeRerun);
              expect(intermediatePostChunks.length).toBe(intermediateChunksBeforeRerun);
            } finally {
              await partialAgent.__abortRunAcknowledged(partialRunId).catch(() => {});
              partialRerun.cleanup?.();
            }
          } finally {
            createPartialSpy.mockRestore();
            startRun.cleanup?.();
            intermediateRun.cleanup?.();
          }
        } finally {
          if (engine === 'evented') {
            await partialMastra.stopWorkers();
          }
          await partialMastra.shutdown();
          await partialBus.close();
        }
      },
    );

    it.runIf((engine === 'native-default' || engine === 'durable' || engine === 'evented') && storageVersion === 2)(
      'carries earlier terminateReaders across parked re-registration and preserves rollback',
      async () => {
        const workflows = (await storage.getStore('workflows'))!;
        const reregRunId = `${runId}-rereg-terminate-readers`;
        const reregThread = { resource: 'customer', thread: `rereg-readers-${runId}` };
        const reregBus = new EventEmitterPubSub();
        const serverA = createServer(reregBus, { memory: true });
        try {
          if (engine === 'evented') {
            await serverA.mastra.startWorkers();
          }
          const startRun = await serverA.agent.stream('Transfer 51', {
            runId: reregRunId,
            memory: reregThread,
            closeOnSuspend: false,
          });
          let sawApproval!: () => void;
          const approvalSeen = new Promise<void>(resolve => {
            sawApproval = resolve;
          });
          let afterApproval = false;
          const startPostChunks: any[] = [];
          let startSettled = false;
          const startConsumed = (async () => {
            for await (const chunk of startRun.fullStream) {
              if (afterApproval) {
                startPostChunks.push(chunk);
              } else if (chunk.type === 'tool-call-approval') {
                afterApproval = true;
                sawApproval();
              }
            }
          })().finally(() => {
            startSettled = true;
          });
          try {
            await approvalSeen;
            await vi.waitFor(async () => {
              const snap = await workflows.loadWorkflowSnapshot({
                workflowName: DurableStepIds.AGENTIC_LOOP,
                runId: reregRunId,
              });
              expect(snap?.status).toBe('suspended');
              expect(agentThreadStreamRuntime.isRunParked(reregRunId, serverA.agent.getPubSub())).toBe(true);
            });

            // Simulate a parked lease renewal loss clearing `continuation` so the subsequent
            // resume cannot continue in place and must re-register a replacement record.
            const continueSpy = vi.spyOn(agentThreadStreamRuntime, 'continueRun').mockReturnValue(false);
            const registerSpy = vi.spyOn(agentThreadStreamRuntime, 'registerRun');
            const origPublish = reregBus.publish.bind(reregBus);
            let failFirstReregPublish = true;
            const failPubSpy = vi.spyOn(reregBus, 'publish').mockImplementation(async (topic, event, opts) => {
              if (failFirstReregPublish && (event as any)?.type === 'run-registered') {
                failFirstReregPublish = false;
                throw new Error('transient run-registered publish failure');
              }
              return origPublish(topic, event, opts);
            });

            try {
              // 1. A failed re-registration must roll back to the parked record without detaching `startRun`.
              let failedResume: any;
              try {
                failedResume = await serverA.agent.approveToolCall({
                  runId: reregRunId,
                  toolCallId: TOOL_CALL_ID,
                  memory: reregThread,
                });
                for await (const _chunk of failedResume.fullStream) {
                  // drain failed re-registration error
                }
              } catch {
                // expected registration failure
              } finally {
                await failedResume?._waitUntilFinished?.().catch(() => {});
                failedResume?.cleanup?.();
              }
              expect(failFirstReregPublish).toBe(false);
              expect(registerSpy).toHaveBeenCalled();
              expect(startSettled).toBe(false);
              await vi.waitFor(async () => {
                expect(agentThreadStreamRuntime.isRunParked(reregRunId, serverA.agent.getPubSub())).toBe(true);
                const ownership = await workflows.getRunOwnership({ runId: reregRunId });
                expect(!ownership || !ownership.live).toBe(true);
              });
            } finally {
              failPubSpy.mockRestore();
            }

            // 2. Now allow re-registration to succeed, then cancel storage without delivering a
            // terminal to `startRun` AND inject a 3-failure gated snapshot outage while a user
            // `onError` callback awaits `startConsumed`: the replacement record and its carried-over
            // `terminateReaders` MUST stay pinned and thread-blocking (`getThreadState() === 'active'`)
            // across the outage until storage recovers, detaching `startRun`, unblocking `onError`
            // without deadlocking, freeing the thread, and delivering ZERO successor events!
            const wf = (serverA.agent as any).getWorkflow();
            const origCreate = wf.createRun.bind(wf);
            const origLoadSnapRereg = workflows.loadWorkflowSnapshot.bind(workflows);
            let canceledAfterRereg = false;
            let remainingReregOutages = 3;
            let losingResumeReturned = false;
            let reconcilerOutageCalls = 0;
            let atReconcilerOutage!: () => void;
            const reconcilerOutageEntered = new Promise<void>(resolve => {
              atReconcilerOutage = resolve;
            });
            let releaseReconcilerOutage!: () => void;
            const reconcilerOutageGate = new Promise<void>(resolve => {
              releaseReconcilerOutage = resolve;
            });
            const cancelSpy = vi.spyOn(wf, 'createRun').mockImplementation(async (args: any) => {
              if (!canceledAfterRereg && args?.runId === reregRunId) {
                canceledAfterRereg = true;
                const updated = await workflows.updateWorkflowState({
                  workflowName: DurableStepIds.AGENTIC_LOOP,
                  runId: reregRunId,
                  opts: { status: 'canceled', expectedStatus: 'suspended' },
                });
                expect(updated?.status).toBe('canceled');
              }
              return origCreate(args);
            });
            const loadReregOutageSpy = vi.spyOn(workflows, 'loadWorkflowSnapshot').mockImplementation(async args => {
              if (canceledAfterRereg && args.runId === reregRunId && remainingReregOutages > 0) {
                const slot = remainingReregOutages;
                remainingReregOutages -= 1;
                if (slot === 1) {
                  // Hold the 3rd outage read (fired by the background reconciler) so we can assert
                  // deterministically that `getThreadState()` keeps the thread `'active'` while
                  // the losing output is already failed/closed and reconciliation is still pending!
                  reconcilerOutageCalls += 1;
                  atReconcilerOutage();
                  await reconcilerOutageGate;
                } else if (losingResumeReturned) {
                  reconcilerOutageCalls += 1;
                }
                throw new Error('transient snapshot outage after forced re-registration');
              }
              return origLoadSnapRereg(args);
            });
            let onErrorUnblockedAfterStartSettled = false;
            try {
              const losingReregResume = await serverA.agent.approveToolCall({
                runId: reregRunId,
                toolCallId: TOOL_CALL_ID,
                memory: reregThread,
                onError: async () => {
                  await startConsumed;
                  onErrorUnblockedAfterStartSettled = true;
                },
              });
              try {
                for await (const _chunk of losingReregResume.fullStream) {
                  // drain losing resume error/abort
                }
              } catch {
                // expected
              }
              losingResumeReturned = true;
              expect(canceledAfterRereg).toBe(true);

              // Wait until the background reconciler enters its gated outage read, then prove
              // `getThreadState()` does NOT drop the active thread slot while reconciliation holds
              // the re-registered record.
              await reconcilerOutageEntered;
              expect(reconcilerOutageCalls).toBeGreaterThanOrEqual(1);
              expect(startSettled).toBe(false);
              expect(onErrorUnblockedAfterStartSettled).toBe(false);
              expect(
                agentThreadStreamRuntime.getThreadState(
                  { resourceId: reregThread.resource, threadId: reregThread.thread },
                  serverA.agent.getPubSub(),
                ),
              ).toBe('active');
              expect(
                agentThreadStreamRuntime.getActiveThreadRunId(
                  { resourceId: reregThread.resource, threadId: reregThread.thread },
                  serverA.agent.getPubSub(),
                ),
              ).toBe(reregRunId);

              // Release the gated outage read so storage recovers on the next reconciler tick.
              releaseReconcilerOutage();

              await vi.waitFor(
                () => {
                  expect(remainingReregOutages).toBe(0);
                  expect(startSettled).toBe(true);
                  expect(onErrorUnblockedAfterStartSettled).toBe(true);
                  expect(
                    agentThreadStreamRuntime.getThreadState(
                      { resourceId: reregThread.resource, threadId: reregThread.thread },
                      serverA.agent.getPubSub(),
                    ),
                  ).toBe('idle');
                  expect(agentThreadStreamRuntime.hasThreadRun(reregRunId, serverA.agent.getPubSub())).toBe(false);
                },
                { timeout: 5_000 },
              );
              await startConsumed;

              const chunksBeforeSuccessor = startPostChunks.length;
              await workflows.deleteWorkflowRunClosure({
                workflowName: DurableStepIds.AGENTIC_LOOP,
                runId: reregRunId,
                expectedResourceId: reregThread.resource,
              });
              await workflows.deleteWorkflowRunById({
                workflowName: DurableStepIds.AGENTIC_EXECUTION,
                runId: reregRunId,
              });
              await workflows.deleteWorkflowRunById({
                workflowName: DurableStepIds.AGENTIC_LOOP,
                runId: reregRunId,
              });
              const successor = await serverA.agent.stream('Transfer 52', {
                runId: reregRunId,
                memory: reregThread,
              });
              try {
                const types: string[] = [];
                for await (const chunk of successor.fullStream) {
                  types.push(chunk.type);
                  if (chunk.type === 'tool-call-approval') break;
                }
                expect(types).toContain('tool-call-approval');
                expect(startPostChunks.length).toBe(chunksBeforeSuccessor);
              } finally {
                await serverA.agent.__abortRunAcknowledged(reregRunId).catch(() => {});
                (successor as any).cleanup?.();
              }
            } finally {
              releaseReconcilerOutage();
              loadReregOutageSpy.mockRestore();
              cancelSpy.mockRestore();
              continueSpy.mockRestore();
              registerSpy.mockRestore();
            }
          } finally {
            (startRun as any).cleanup?.();
            if (engine === 'evented') {
              await serverA.mastra.stopWorkers();
            }
          }
        } finally {
          await serverA.mastra.shutdown();
          await reregBus.close();
        }
      },
    );

    it.runIf((engine === 'native-default' || engine === 'durable' || engine === 'evented') && storageVersion === 1)(
      'detaches recovered reader on lost resume before caller cleanup with zero successor events',
      async () => {
        const workflows = (await storage.getStore('workflows'))!;
        const lostResumeRunId = `${runId}-lost-resume-recovered`;
        await onOtherServer(
          async _serverA => {
            // Recovery -> suspend -> losing resume: simulate a crash mid-model-call on a separate
            // process so `serverB.agent.recover()` genuinely restarts from the `running` snapshot
            // via `#setupRecoveredStream` (`continuation: 'across-suspension'` + `terminateReader`),
            // parks on `tool-call-approval`, and then loses its subsequent resume to storage
            // cancellation — settling BEFORE caller cleanup with ZERO successor events!
            const recoveredRunId = `${lostResumeRunId}-recovered-reader`;
            const recoveredThread = { resource: 'customer', thread: `recovered-lost-${runId}` };
            const crashBus = new EventEmitterPubSub();
            let atCrashModel!: () => void;
            const crashModelEntered = new Promise<void>(resolve => {
              atCrashModel = resolve;
            });
            let releaseCrashModel!: () => void;
            const crashModelGate = new Promise<void>(resolve => {
              releaseCrashModel = resolve;
            });
            const crashModel = new MockLanguageModelV2({
              doStream: async () => {
                atCrashModel();
                await crashModelGate;
                throw new Error('simulated process crash');
              },
            });
            const { agent: crashAgent, mastra: crashMastra } = createServer(crashBus, {
              memory: true,
              hideMemoryStorage: true,
              model: crashModel,
              recovery: { durableAgents: 'auto' },
            });
            let crashRun: any;
            try {
              if (engine === 'evented') {
                await crashMastra.startWorkers();
              }
              crashRun = await crashAgent.stream('Transfer 41', {
                runId: recoveredRunId,
                memory: recoveredThread,
              });
              await crashModelEntered;
              // Snapshot is now `running` in storage; capture loop + nested execution snapshots before
              // letting the crashed model fail and shutting down the crashed server.
              let runningSnap: any;
              await vi.waitFor(async () => {
                runningSnap = await workflows.loadWorkflowSnapshot({
                  workflowName: DurableStepIds.AGENTIC_LOOP,
                  runId: recoveredRunId,
                });
                expect(runningSnap?.status).toBe('running');
              });
              const runningNestedSnap = await workflows.loadWorkflowSnapshot({
                workflowName: DurableStepIds.AGENTIC_EXECUTION,
                runId: recoveredRunId,
              });
              releaseCrashModel();
              crashRun.cleanup?.();
              if (engine === 'evented') {
                await crashMastra.stopWorkers();
              }
              await crashMastra.shutdown();
              await crashBus.close();
              const seededOwner = await workflows.getRunOwnership({ runId: recoveredRunId });
              if (seededOwner) {
                await workflows.releaseRunOwnership({
                  runId: recoveredRunId,
                  generation: seededOwner.generation,
                  ownerId: seededOwner.ownerId,
                });
              }
              // Restore the captured `running` snapshot(s) and strip any failure terminalization
              // marker written while tearing down the simulated crashed process.
              await workflows.deleteWorkflowRunClosure({
                workflowName: DurableStepIds.AGENTIC_LOOP,
                runId: recoveredRunId,
                expectedResourceId: recoveredThread.resource,
              });
              const terminalRevisions: Map<string, unknown> | undefined = (workflows as any).db
                ?.workflowTerminalParentRevisions;
              if (terminalRevisions) {
                for (const key of [...terminalRevisions.keys()]) {
                  if (key.includes(recoveredRunId)) terminalRevisions.delete(key);
                }
              }
              await workflows.persistWorkflowSnapshot({
                workflowName: DurableStepIds.AGENTIC_LOOP,
                runId: recoveredRunId,
                resourceId: recoveredThread.resource,
                snapshot: runningSnap as any,
              });
              if (runningNestedSnap) {
                await workflows.persistWorkflowSnapshot({
                  workflowName: DurableStepIds.AGENTIC_EXECUTION,
                  runId: recoveredRunId,
                  resourceId: recoveredThread.resource,
                  snapshot: runningNestedSnap as any,
                });
              }
            } finally {
              releaseCrashModel();
              crashRun?.cleanup?.();
            }
            await onOtherServer(
              async serverB => {
                if (engine === 'evented') {
                  await serverB.mastra.startWorkers();
                }
                const recovered = await (serverB.agent as any).recover(recoveredRunId, { closeOnSuspend: false });
                let sawRecoveredApproval!: () => void;
                const recoveredApprovalSeen = new Promise<void>(resolve => {
                  sawRecoveredApproval = resolve;
                });
                let afterRecoveredApproval = false;
                const recoveredPostChunks: any[] = [];
                let recoveredSettled = false;
                const recoveredConsumed = (async () => {
                  for await (const chunk of recovered.fullStream) {
                    if (afterRecoveredApproval) {
                      recoveredPostChunks.push(chunk);
                    } else if (chunk.type === 'tool-call-approval') {
                      afterRecoveredApproval = true;
                      sawRecoveredApproval();
                    }
                  }
                })().finally(() => {
                  recoveredSettled = true;
                });
                try {
                  await recoveredApprovalSeen;
                  await vi.waitFor(async () => {
                    const snap = await workflows.loadWorkflowSnapshot({
                      workflowName: DurableStepIds.AGENTIC_LOOP,
                      runId: recoveredRunId,
                    });
                    expect(snap?.status).toBe('suspended');
                    expect(agentThreadStreamRuntime.isRunParked(recoveredRunId, serverB.agent.getPubSub())).toBe(true);
                  });

                  const recWf = (serverB.agent as any).getWorkflow();
                  const origRecCreate = recWf.createRun.bind(recWf);
                  let canceledRec = false;
                  const recCreateSpy = vi.spyOn(recWf, 'createRun').mockImplementation(async (args: any) => {
                    if (!canceledRec && args?.runId === recoveredRunId) {
                      canceledRec = true;
                      const updated = await workflows.updateWorkflowState({
                        workflowName: DurableStepIds.AGENTIC_LOOP,
                        runId: recoveredRunId,
                        opts: { status: 'canceled', expectedStatus: 'suspended' },
                      });
                      expect(updated?.status).toBe('canceled');
                    }
                    return origRecCreate(args);
                  });
                  try {
                    const losingRecResume = await serverB.agent.approveToolCall({
                      runId: recoveredRunId,
                      toolCallId: TOOL_CALL_ID,
                      memory: recoveredThread,
                    });
                    try {
                      for await (const _chunk of losingRecResume.fullStream) {
                        // drain error/abort
                      }
                    } catch {
                      // expected
                    }
                    expect(canceledRec).toBe(true);

                    // BEFORE calling `recovered.cleanup()`, the recovered reader must settle and free the thread!
                    await vi.waitFor(() => {
                      expect(recoveredSettled).toBe(true);
                      expect(agentThreadStreamRuntime.hasThreadRun(recoveredRunId, serverB.agent.getPubSub())).toBe(
                        false,
                      );
                    });
                    await recoveredConsumed;

                    // STILL WITHOUT calling `recovered.cleanup()`, delete canceled rows and reuse
                    // `recoveredRunId` on serverB: `recoveredPostChunks` must receive 0 successor events!
                    await workflows.deleteWorkflowRunClosure({
                      workflowName: DurableStepIds.AGENTIC_LOOP,
                      runId: recoveredRunId,
                      expectedResourceId: recoveredThread.resource,
                    });
                    await workflows.deleteWorkflowRunById({
                      workflowName: DurableStepIds.AGENTIC_EXECUTION,
                      runId: recoveredRunId,
                    });
                    await workflows.deleteWorkflowRunById({
                      workflowName: DurableStepIds.AGENTIC_LOOP,
                      runId: recoveredRunId,
                    });
                    if (engine === 'evented') {
                      // Evented storage intentionally retires spent runIds (`isRunIdSpent`), so
                      // verify both (1) the detached recovered reader ignores any subsequent chunk
                      // on `AGENT_STREAM_TOPIC(recoveredRunId)` and (2) `recoveredThread` is free
                      // for a successor run before `recovered.cleanup()` is called.
                      const serverBPubSub = serverB.agent.getPubSub();
                      expect(serverBPubSub).toBeDefined();
                      await serverBPubSub!.publish(AGENT_STREAM_TOPIC(recoveredRunId), {
                        id: 'post-detach-probe',
                        type: AgentStreamEventTypes.CHUNK,
                        runId: recoveredRunId,
                        data: {
                          type: 'text-delta',
                          runId: recoveredRunId,
                          from: 'AGENT',
                          payload: { id: 'probe', text: 'must-not-reach-detached-recovered-reader' },
                        },
                        createdAt: new Date(),
                      });
                      const nextRunId = `${recoveredRunId}-successor`;
                      const recRerun = await serverB.agent.stream('Transfer 42', {
                        runId: nextRunId,
                        memory: recoveredThread,
                      });
                      try {
                        const recRerunTypes: string[] = [];
                        for await (const chunk of recRerun.fullStream) {
                          recRerunTypes.push(chunk.type);
                          if (chunk.type === 'tool-call-approval') break;
                        }
                        expect(recRerunTypes).toContain('tool-call-approval');
                        expect(recoveredPostChunks).toHaveLength(0);
                      } finally {
                        await serverB.agent.__abortRunAcknowledged(nextRunId).catch(() => {});
                        (recRerun as any).cleanup?.();
                      }
                    } else {
                      const recRerun = await serverB.agent.stream('Transfer 42', {
                        runId: recoveredRunId,
                        memory: recoveredThread,
                      });
                      try {
                        const recRerunTypes: string[] = [];
                        for await (const chunk of recRerun.fullStream) {
                          recRerunTypes.push(chunk.type);
                          if (chunk.type === 'tool-call-approval') break;
                        }
                        expect(recRerunTypes).toContain('tool-call-approval');
                        expect(recoveredPostChunks).toHaveLength(0);
                      } finally {
                        await serverB.agent.__abortRunAcknowledged(recoveredRunId).catch(() => {});
                        (recRerun as any).cleanup?.();
                      }
                    }
                  } finally {
                    recCreateSpy.mockRestore();
                  }
                } finally {
                  recovered.cleanup?.();
                  if (engine === 'evented') {
                    await serverB.mastra.stopWorkers();
                  }
                }
              },
              { memory: true, hideMemoryStorage: true },
            );
          },
          { memory: true },
        );
      },
    );

    it.runIf(engine === 'native-evented' && storageVersion === 2)(
      'protects replacement stored signal queue and produced thread target on real evented legacy unbound cancellation',
      async () => {
        const workflows = (await storage.getStore('workflows'))!;
        const memoryStore = (await storage.getStore('memory'))!;
        const threadA = `thread-signal-a-${runId}`;
        const threadB = `thread-signal-b-${runId}`;
        await memoryStore.saveThread({
          thread: {
            id: threadA,
            resourceId: 'customer',
            title: 'A',
            metadata: {},
            createdAt: new Date(),
            updatedAt: new Date(),
          },
        });
        await memoryStore.saveThread({
          thread: {
            id: threadB,
            resourceId: 'customer',
            title: 'B',
            metadata: {},
            createdAt: new Date(),
            updatedAt: new Date(),
          },
        });
        await memoryStore.setSignalRun({ threadId: threadB, runId });
        await memoryStore.enqueuePendingSignal({
          toRunId: runId,
          message: {
            id: `sig-b-${runId}`,
            role: 'signal',
            threadId: threadB,
            resourceId: 'customer',
            createdAt: new Date(),
            content: { format: 2, parts: [{ type: 'text', text: 'still active for B' }] },
          } as any,
        });

        const legacySnapA = {
          runId,
          status: 'suspended' as const,
          executionGeneration: 'gen-evented-legacy-a',
          value: {},
          context: {
            input: {
              __workflowKind: 'durable-agent',
              runId,
              agentId: 'teller',
              signalsStored: true,
              state: { threadId: threadA, resourceId: 'customer' },
            },
          },
          serializedStepGraph: [],
          activePaths: [],
          activeStepsPath: {},
          suspendedPaths: {},
          resumeLabels: {},
          waitingPaths: {},
          timestamp: Date.now(),
        };

        const replacementClaimCtx = new RequestContext();
        setExecutionClaim(replacementClaimCtx, runId, {
          executionId: 'exec-b-produced',
          generation: 9,
          threadStream: {
            streamId: 'stream-b-produced',
            mode: 'produced',
            resourceId: 'customer',
            threadId: threadB,
          },
        });
        const replacementSnapB = {
          runId,
          status: 'suspended' as const,
          executionGeneration: 'gen-evented-replacement-b',
          value: {},
          requestContext: Object.fromEntries(replacementClaimCtx.entries()),
          context: {
            input: {
              __workflowKind: 'durable-agent',
              runId,
              agentId: 'teller',
              runtimeBindingId: 'binding-evented-b',
              signalsStored: true,
              state: { threadId: threadB, resourceId: 'customer' },
            },
          },
          serializedStepGraph: [],
          activePaths: [],
          activeStepsPath: {},
          suspendedPaths: {},
          resumeLabels: {},
          waitingPaths: {},
          timestamp: Date.now(),
        };

        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId,
          snapshot: legacySnapA as any,
        });

        await onOtherServer(
          async other => {
            // Do NOT mock closeParkedStoredSignals: exercise the REAL evented closeParkedStoredSignalRun!
            // Swap in replacement B immediately after updateWorkflowState cancels A, before signal closure reads storage.
            const origUpdate = workflows.updateWorkflowState.bind(workflows);
            let swapped = false;
            const updateSpy = vi.spyOn(workflows, 'updateWorkflowState').mockImplementation(async args => {
              const res = await origUpdate(args);
              if (!swapped && args.runId === runId && res?.status === 'canceled') {
                swapped = true;
                await workflows.persistWorkflowSnapshot({
                  workflowName: DurableStepIds.AGENTIC_LOOP,
                  runId,
                  snapshot: replacementSnapB as any,
                });
              }
              return res;
            });
            const closeSignalSpy = vi.spyOn(memoryStore, 'closeSignalRun');
            const producedEndSpy = vi.spyOn(agentThreadStreamRuntime, 'publishProducedEnd');
            try {
              expect(await other.agent.__abortRunAcknowledged(runId)).toBe(true);
              expect(swapped).toBe(true);
              // B's active signal queue must NOT have been closed by A's canceled signal closure.
              expect(closeSignalSpy).not.toHaveBeenCalled();
              expect(await memoryStore.getSignalRun({ threadId: threadB })).toBe(runId);
              expect((await memoryStore.listPendingSignals({ threadId: threadB })).map(m => m.id)).toContain(
                `sig-b-${runId}`,
              );
              // B's produced thread stream must NOT receive A's canceled terminal.
              expect(producedEndSpy).not.toHaveBeenCalled();
            } finally {
              producedEndSpy.mockRestore();
              closeSignalSpy.mockRestore();
              updateSpy.mockRestore();
            }
          },
          { memory: true },
        );

        // Part B: With a cross-process bus (`#producesThreadStream(false) === true`), cancel legacy A
        // carrying produced claim `stream-a-produced` (gen 1) and pause its produced thread write while
        // replacement B installs a higher-generation produced claim `stream-b-produced` (gen 9) and a live
        // registry listener. Assert A's terminal ends ONLY `stream-a-produced`, NEVER `stream-b-produced`,
        // and leaves B's registry listener intact.
        const producedRunId = `${runId}-produced-target`;
        const crossProcessBus = new EventEmitterPubSub();
        Object.defineProperty(crossProcessBus, 'deliversAcrossProcesses', { value: true });
        const crossServer = createServer(crossProcessBus, { memory: true });
        const claimCtxA = new RequestContext();
        setExecutionClaim(claimCtxA, producedRunId, {
          executionId: 'exec-a-produced',
          generation: 1,
          threadStream: {
            streamId: 'stream-a-produced',
            mode: 'produced',
            resourceId: 'customer',
            threadId: threadA,
          },
        });
        const claimCtxB = new RequestContext();
        setExecutionClaim(claimCtxB, producedRunId, {
          executionId: 'exec-b-produced',
          generation: 9,
          threadStream: {
            streamId: 'stream-b-produced',
            mode: 'produced',
            resourceId: 'customer',
            threadId: threadB,
          },
        });
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId: producedRunId,
          snapshot: {
            ...legacySnapA,
            runId: producedRunId,
            executionGeneration: 'gen-evented-produced-a',
            requestContext: Object.fromEntries(claimCtxA.entries()),
            context: {
              input: {
                __workflowKind: 'durable-agent',
                runId: producedRunId,
                agentId: 'teller',
              },
            },
          } as any,
        });
        const origCrossPublish = crossProcessBus.publish.bind(crossProcessBus);
        const origPublishProducedEnd = agentThreadStreamRuntime.publishProducedEnd.bind(agentThreadStreamRuntime);
        let atProducedWrite!: () => void;
        const producedWriteEntered = new Promise<void>(resolve => {
          atProducedWrite = resolve;
        });
        let releaseProducedWrite!: () => void;
        const producedWriteGate = new Promise<void>(resolve => {
          releaseProducedWrite = resolve;
        });
        let holdProducedPublish = true;
        const endedStreamIds: string[] = [];
        const publishSpy = vi.spyOn(crossProcessBus, 'publish').mockImplementation(async (topic, event, options) => {
          if (
            holdProducedPublish &&
            topic === AGENT_STREAM_TOPIC(producedRunId) &&
            event?.type === AgentStreamEventTypes.ABORT
          ) {
            holdProducedPublish = false;
            atProducedWrite();
            await producedWriteGate;
          }
          return origCrossPublish(topic, event, options);
        });
        const endSpy = vi
          .spyOn(agentThreadStreamRuntime, 'publishProducedEnd')
          .mockImplementation(async (bus, target, payload) => {
            if (payload.runId === producedRunId) endedStreamIds.push(payload.streamId);
            return origPublishProducedEnd(bus, target, payload);
          });
        try {
          const ackPromise = crossServer.agent.__abortRunAcknowledged(producedRunId);
          await producedWriteEntered;

          // Replace storage with higher-generation produced B and install B's live listener while A's terminal is blocked.
          await workflows.persistWorkflowSnapshot({
            workflowName: DurableStepIds.AGENTIC_LOOP,
            runId: producedRunId,
            snapshot: {
              ...replacementSnapB,
              runId: producedRunId,
              requestContext: Object.fromEntries(claimCtxB.entries()),
              context: {
                input: {
                  __workflowKind: 'durable-agent',
                  runId: producedRunId,
                  agentId: 'teller',
                  runtimeBindingId: 'binding-produced-b',
                },
              },
            } as any,
          });
          await ensureRemoteAbortListener(
            crossProcessBus,
            producedRunId,
            'binding-produced-b',
            crossServer.mastra,
            undefined,
            'teller',
          );

          releaseProducedWrite();
          expect(await ackPromise).toBe(true);
          expect(endedStreamIds).toEqual(['stream-a-produced']);
          expect(await requestBoundAcknowledgedAbort(crossProcessBus, producedRunId, 'binding-produced-b')).toBe(true);
        } finally {
          releaseProducedWrite();
          endSpy.mockRestore();
          publishSpy.mockRestore();
          getRunRegistryEntry(producedRunId, crossServer.mastra)?.cleanup?.();
          deleteRunRegistryEntry(producedRunId, crossServer.mastra);
          await crossServer.mastra.shutdown();
          await crossProcessBus.close();
        }

        // Part C: Test ACTUAL EventedAgent production startup ordering (`stream()` and `generate()`):
        // Pause A's real `closeSignalRun` AFTER `beforeClose` succeeds, let A's claim release and A's
        // canceled snapshot be deleted, then start replacement B via REAL `EventedAgent.stream()`.
        // Pause B right AFTER `memoryStore.setSignalRun` commits (BEFORE `prepareForDurableExecution` returns
        // to `durable-agent.ts:5180`) and release A's delayed `closeSignalRun`.
        // Because B now raises the memory fence BEFORE opening the signal marker, A's delayed `closeSignalRun`
        // must fail atomically via RunFenceConflictError without clearing B's `signalRunIds` marker.
        const fencedCloseRunId = `${runId}-fenced-signal-close`;
        await memoryStore.setSignalRun({ threadId: threadA, runId: fencedCloseRunId });
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId: fencedCloseRunId,
          resourceId: 'customer',
          snapshot: {
            ...legacySnapA,
            runId: fencedCloseRunId,
            executionGeneration: 'gen-evented-fenced-a',
            context: {
              input: {
                __workflowKind: 'durable-agent',
                runId: fencedCloseRunId,
                agentId: 'teller',
                signalsStored: true,
                state: { threadId: threadA, resourceId: 'customer' },
              },
            },
          } as any,
        });
        await onOtherServer(
          async other => {
            const eventedBusB = new EventEmitterPubSub();
            const eventedB = new EventedAgent({
              agent: new Agent({
                id: 'teller',
                name: 'Teller',
                instructions: 'Transfer money once approved.',
                model: approvalModel(),
                memory: new MockMemory({ storage, options: { lastMessages: false } }),
              }),
              pubsub: eventedBusB,
              storageVersion,
            });
            const mastraB = new Mastra({
              storage,
              pubsub: eventedBusB,
              agents: { teller: eventedB },
              logger: false,
            });

            const origClose = memoryStore.closeSignalRun.bind(memoryStore);
            const origSetSignalRun = memoryStore.setSignalRun.bind(memoryStore);
            let atCloseSignal!: () => void;
            const closeSignalEntered = new Promise<void>(resolve => {
              atCloseSignal = resolve;
            });
            let releaseCloseSignal!: () => void;
            const closeSignalGate = new Promise<void>(resolve => {
              releaseCloseSignal = resolve;
            });
            let atSetSignalRunB!: () => void;
            const setSignalRunBEntered = new Promise<void>(resolve => {
              atSetSignalRunB = resolve;
            });
            let releaseSetSignalRunB!: () => void;
            const setSignalRunBGate = new Promise<void>(resolve => {
              releaseSetSignalRunB = resolve;
            });
            let closeSpyRejected = false;
            const closeSpy = vi.spyOn(memoryStore, 'closeSignalRun').mockImplementation(async args => {
              if (args.runId === fencedCloseRunId) {
                atCloseSignal();
                await closeSignalGate;
              }
              try {
                return await origClose(args);
              } catch (err) {
                closeSpyRejected = true;
                throw err;
              }
            });
            let pauseSetSignalRunB = false;
            const setSignalSpy = vi.spyOn(memoryStore, 'setSignalRun').mockImplementation(async args => {
              const res = await origSetSignalRun(args);
              if (pauseSetSignalRunB && args.runId === fencedCloseRunId && args.threadId === threadA) {
                pauseSetSignalRunB = false;
                atSetSignalRunB();
                await setSignalRunBGate;
              }
              return res;
            });
            let streamBPromise: Promise<any> | undefined;
            try {
              const ackPromise = other.agent.__abortRunAcknowledged(fencedCloseRunId);
              await closeSignalEntered;

              // Simulate A's workflow claim lapsing/releasing and A's canceled row being freed while
              // A's `closeSignalRun` write is still in flight in memory storage.
              const ownerA = await workflows.getRunOwnership({ runId: fencedCloseRunId });
              expect(ownerA).toBeTruthy();
              await workflows.releaseRunOwnership({
                runId: fencedCloseRunId,
                generation: ownerA!.generation,
                ownerId: ownerA!.ownerId,
              });
              await workflows.deleteWorkflowRunClosure({
                workflowName: DurableStepIds.AGENTIC_LOOP,
                runId: fencedCloseRunId,
                expectedResourceId: 'customer',
              });
              await workflows.deleteWorkflowRunById({
                workflowName: DurableStepIds.AGENTIC_LOOP,
                runId: fencedCloseRunId,
              });

              // Start replacement B via REAL EventedAgent.stream() and pause right AFTER `setSignalRun`
              // commits (still inside `prepareForDurableExecution`, BEFORE `durable-agent.ts:5180`).
              pauseSetSignalRunB = true;
              streamBPromise = eventedB.stream('Transfer 42', {
                runId: fencedCloseRunId,
                memory: { resource: 'customer', thread: threadA },
              });
              await setSignalRunBEntered;

              // Release A's delayed `closeSignalRun` while B is paused inside `setSignalRun`:
              // B MUST already have raised the memory fence before calling `setSignalRun`, so A's close
              // fails atomically with RunFenceConflictError and leaves B's `signalRunIds` marker intact!
              releaseCloseSignal();
              expect(await ackPromise).toBe(true);
              expect(closeSpyRejected).toBe(true);
              expect(await memoryStore.getSignalRun({ threadId: threadA })).toBe(fencedCloseRunId);

              releaseSetSignalRunB();
              const streamB = await streamBPromise;
              await eventedB.__abortRunAcknowledged(fencedCloseRunId).catch(() => {});
              streamB?.cleanup?.();

              // Also verify EventedAgent.generate() raises the memory fence BEFORE calling `setSignalRun`.
              const genOrderRunId = `${runId}-gen-fence-order`;
              const opsOrder: string[] = [];
              const origRaise = memoryStore.raiseRunFence.bind(memoryStore);
              const raiseSpy = vi.spyOn(memoryStore, 'raiseRunFence').mockImplementation(async fence => {
                if (fence.runId === genOrderRunId) opsOrder.push('raiseRunFence');
                return origRaise(fence);
              });
              const setGenSpy = vi.spyOn(memoryStore, 'setSignalRun').mockImplementation(async args => {
                if (args.runId === genOrderRunId) opsOrder.push('setSignalRun');
                return origSetSignalRun(args);
              });
              try {
                const genPromise = eventedB.generate('Transfer 43', {
                  runId: genOrderRunId,
                  memory: { resource: 'customer', thread: threadA },
                });
                await vi.waitFor(() => expect(opsOrder).toContain('setSignalRun'));
                expect(opsOrder.indexOf('raiseRunFence')).toBeGreaterThanOrEqual(0);
                expect(opsOrder.indexOf('raiseRunFence')).toBeLessThan(opsOrder.indexOf('setSignalRun'));
                await eventedB.__abortRunAcknowledged(genOrderRunId).catch(() => {});
                await genPromise.catch(() => {});
              } finally {
                raiseSpy.mockRestore();
                setGenSpy.mockRestore();
              }

              // Also verify that if an initial memory-store resolution rejects (e.g. during claimExecution
              // coverMemory) and the subsequent signal-store lookup succeeds, the resolved store is STILL
              // fenced via raiseRunFence strictly BEFORE setSignalRun — on both native Agent.stream() and
              // EventedAgent prepare()+stream() (reused prepared execution).
              for (const variant of ['native-stream', 'evented-reused-prepare'] as const) {
                const retryFenceRunId = `${runId}-retry-fence-${variant}`;
                const retryOps: string[] = [];
                const origGetStore = storage.getStore;
                let failFirstMemoryLookup = true;
                let restoreGetStore: (() => void) | undefined;
                const retryRaiseSpy = vi.spyOn(memoryStore, 'raiseRunFence').mockImplementation(async fence => {
                  if (fence.runId === retryFenceRunId) retryOps.push('raiseRunFence');
                  return origRaise(fence);
                });
                const retrySetSpy = vi.spyOn(memoryStore, 'setSignalRun').mockImplementation(async args => {
                  if (args.runId === retryFenceRunId) retryOps.push('setSignalRun');
                  return origSetSignalRun(args);
                });
                let retryStream: any;
                try {
                  if (variant === 'native-stream') {
                    storage.getStore = (async (domain: any) => {
                      if (domain === 'memory' && failFirstMemoryLookup) {
                        failFirstMemoryLookup = false;
                        throw new Error('transient memory store lookup failure');
                      }
                      return origGetStore.call(storage, domain);
                    }) as typeof storage.getStore;
                    restoreGetStore = () => {
                      storage.getStore = origGetStore;
                    };
                    retryStream = await other.agent.stream('Transfer 44', {
                      runId: retryFenceRunId,
                      memory: { resource: 'customer', thread: threadA },
                    });
                  } else {
                    // Use a stateless wrapper (no vi.spyOn `.mock.calls` mutation) installed BEFORE
                    // prepare() so the prepared-execution integrity fingerprint stays identical across
                    // prepare() and stream(); flip the failure flag on only for stream().
                    failFirstMemoryLookup = false;
                    storage.getStore = (async (domain: any) => {
                      if (domain === 'memory' && failFirstMemoryLookup) {
                        failFirstMemoryLookup = false;
                        throw new Error('transient memory store lookup failure');
                      }
                      return origGetStore.call(storage, domain);
                    }) as typeof storage.getStore;
                    restoreGetStore = () => {
                      storage.getStore = origGetStore;
                    };
                    await eventedB.prepare('Transfer 45', {
                      runId: retryFenceRunId,
                      memory: { resource: 'customer', thread: threadA },
                    });
                    failFirstMemoryLookup = true;
                    retryStream = await eventedB.stream('Transfer 45', {
                      runId: retryFenceRunId,
                      memory: { resource: 'customer', thread: threadA },
                    });
                  }
                  expect(failFirstMemoryLookup).toBe(false);
                  expect(retryOps.indexOf('raiseRunFence')).toBeGreaterThanOrEqual(0);
                  expect(retryOps.indexOf('setSignalRun')).toBeGreaterThan(retryOps.indexOf('raiseRunFence'));
                } finally {
                  if (variant === 'native-stream') {
                    await other.agent.__abortRunAcknowledged(retryFenceRunId).catch(() => {});
                  } else {
                    await eventedB.__abortRunAcknowledged(retryFenceRunId).catch(() => {});
                  }
                  retryStream?.cleanup?.();
                  restoreGetStore?.();
                  retryRaiseSpy.mockRestore();
                  retrySetSpy.mockRestore();
                }
              }
            } finally {
              releaseCloseSignal();
              releaseSetSignalRunB();
              await streamBPromise?.then(s => s?.cleanup?.()).catch(() => {});
              setSignalSpy.mockRestore();
              closeSpy.mockRestore();
              await mastraB.shutdown();
              await eventedBusB.close();
            }
          },
          { memory: true },
        );

        // Part D: Rejected signal close after replacement B already reused `runId`, claimed gen N,
        // parked, and released workflow ownership (`live: false`): A's `closeParkedStoredSignalRun`
        // acquires gen N+1, reads B's snapshot under the fence, declines the close WITHOUT reporting
        // gen N+1 to `onClaimGeneration`, and suppresses A's ABORT terminal so B's gen-N reader stays open.
        const rejectedGenRunId = `${runId}-rejected-signal-close-gen`;
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId: rejectedGenRunId,
          snapshot: {
            ...legacySnapA,
            runId: rejectedGenRunId,
            executionGeneration: 'gen-evented-rejected-a',
            context: {
              input: {
                __workflowKind: 'durable-agent',
                runId: rejectedGenRunId,
                agentId: 'teller',
                runtimeBindingId: 'binding-rejected-a',
                signalsStored: true,
                state: { threadId: threadA, resourceId: 'customer' },
              },
            },
          } as any,
        });
        await onOtherServer(
          async other => {
            const otherBus = other.agent.getPubSub()!;
            const rawOtherBus = otherBus.__rawBus();
            const origPublish = rawOtherBus.publish.bind(rawOtherBus);
            const origClaim = workflows.claimRunOwnership.bind(workflows);
            let atSignalClaim!: () => void;
            const signalClaimEntered = new Promise<void>(resolve => {
              atSignalClaim = resolve;
            });
            let releaseSignalClaim!: () => void;
            const signalClaimGate = new Promise<void>(resolve => {
              releaseSignalClaim = resolve;
            });
            let holdFirstClaim = true;
            const claimSpy = vi.spyOn(workflows, 'claimRunOwnership').mockImplementation(async args => {
              if (holdFirstClaim && args.runId === rejectedGenRunId) {
                holdFirstClaim = false;
                atSignalClaim();
                await signalClaimGate;
              }
              return origClaim(args);
            });
            const publishedAborts: unknown[] = [];
            const publishSpy = vi.spyOn(rawOtherBus, 'publish').mockImplementation(async (topic, event, options) => {
              if (topic === AGENT_STREAM_TOPIC(rejectedGenRunId) && event?.type === AgentStreamEventTypes.ABORT) {
                publishedAborts.push(event);
              }
              return origPublish(topic, event, options);
            });
            let readerBCleanup: (() => void) | undefined;
            try {
              const ackPromise = (other.agent as any).cancelParkedExecution(rejectedGenRunId, 'binding-rejected-a', {
                strictIdentity: { expectedAgentId: 'teller' },
              });
              await signalClaimEntered;

              // While A is paused right before `ExecutionFence.claim` in `closeParkedStoredSignalRun`,
              // replacement B claims gen N, persists parked B, releases workflow ownership (live: false),
              // and attaches B's run-stream reader at minGeneration = gen N.
              const fenceB = await ExecutionFence.claim({
                leaseProvider: resolveLeaseProvider(otherBus),
                workflowsStore: workflows,
                agentId: 'teller',
                runId: rejectedGenRunId,
                mode: 'acquire',
              });
              const genB = fenceB.generation!;
              expect(genB).toBeGreaterThanOrEqual(1);
              await workflows.persistWorkflowSnapshot({
                workflowName: DurableStepIds.AGENTIC_LOOP,
                runId: rejectedGenRunId,
                snapshot: {
                  ...replacementSnapB,
                  runId: rejectedGenRunId,
                  context: {
                    input: {
                      __workflowKind: 'durable-agent',
                      runId: rejectedGenRunId,
                      agentId: 'teller',
                      runtimeBindingId: 'binding-rejected-b',
                      signalsStored: true,
                      state: { threadId: threadB, resourceId: 'customer' },
                    },
                  },
                } as any,
              });
              await fenceB.settle(async () => {});

              let readerBAborted = false;
              const readerB = createDurableAgentStream({
                pubsub: otherBus,
                runId: rejectedGenRunId,
                minGeneration: genB,
                messageId: 'msg-reader-b-rejected-gen',
                model: { modelId: 'test', provider: 'test', version: 'v3' },
                onAbort: () => {
                  readerBAborted = true;
                },
              });
              readerBCleanup = readerB.cleanup;
              await readerB.ready;
              const readerBChunks: any[] = [];
              const readerBConsume = (async () => {
                for await (const chunk of readerB.output.fullStream) readerBChunks.push(chunk);
              })();

              // Release A: A acquires genB + 1, sees B's snapshot under the fence, declines close,
              // and MUST suppress A's ABORT terminal instead of emitting genB + 1 to B's reader!
              releaseSignalClaim();
              expect(await ackPromise).toBe(true);
              expect(publishedAborts).toHaveLength(0);

              // B's reader at genB must stay open and receive B's own chunk + finish!
              await origPublish(AGENT_STREAM_TOPIC(rejectedGenRunId), {
                type: AgentStreamEventTypes.CHUNK,
                runId: rejectedGenRunId,
                generation: genB,
                data: {
                  type: 'text-delta',
                  runId: rejectedGenRunId,
                  from: 'AGENT',
                  payload: { id: 't1', text: 'B-ok' },
                },
              } as any);
              await origPublish(AGENT_STREAM_TOPIC(rejectedGenRunId), {
                type: AgentStreamEventTypes.FINISH,
                runId: rejectedGenRunId,
                generation: genB,
                data: {
                  stepResult: { reason: 'stop', warnings: [], isContinued: false },
                  output: {
                    usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
                    steps: [],
                    text: 'B-ok',
                  },
                },
              } as any);
              await readerBConsume;
              expect(readerBAborted).toBe(false);
              expect(readerBChunks.some(c => c.type === 'abort')).toBe(false);
              expect(readerBChunks.some(c => c.type === 'text-delta' && c.payload?.text === 'B-ok')).toBe(true);
            } finally {
              releaseSignalClaim();
              claimSpy.mockRestore();
              publishSpy.mockRestore();
              readerBCleanup?.();
            }
          },
          { memory: true },
        );

        // Part E: Transient snapshot read failure during `closeParkedStoredSignalRun` MUST NOT be
        // misclassified as replacement (`onIdentityMismatch`): cancellation must still publish A's
        // ABORT terminal to A's followers and detach A's remote abort listener.
        const transientSnapRunId = `${runId}-transient-snap-read`;
        await workflows.persistWorkflowSnapshot({
          workflowName: DurableStepIds.AGENTIC_LOOP,
          runId: transientSnapRunId,
          snapshot: {
            ...legacySnapA,
            runId: transientSnapRunId,
            executionGeneration: 'gen-evented-transient-a',
            context: {
              input: {
                __workflowKind: 'durable-agent',
                runId: transientSnapRunId,
                agentId: 'teller',
                runtimeBindingId: 'binding-transient-a',
                signalsStored: true,
                state: { threadId: threadA, resourceId: 'customer' },
              },
            },
          } as any,
        });
        await onOtherServer(
          async other => {
            const otherBus = other.agent.getPubSub()!;
            await ensureRemoteAbortListener(
              otherBus,
              transientSnapRunId,
              'binding-transient-a',
              other.mastra,
              undefined,
              'teller',
            );
            let readerAAborted = false;
            const readerA = createDurableAgentStream({
              pubsub: otherBus,
              runId: transientSnapRunId,
              messageId: 'msg-reader-a-transient',
              model: { modelId: 'test', provider: 'test', version: 'v3' },
              onAbort: () => {
                readerAAborted = true;
              },
            });
            await readerA.ready;
            const readerAChunks: any[] = [];
            const readerAConsume = (async () => {
              for await (const chunk of readerA.output.fullStream) readerAChunks.push(chunk);
            })();

            const origLoadSnap = workflows.loadWorkflowSnapshot.bind(workflows);
            let cancelCommitted = false;
            const origUpdate = workflows.updateWorkflowState.bind(workflows);
            const updateSpy = vi.spyOn(workflows, 'updateWorkflowState').mockImplementation(async args => {
              const res = await origUpdate(args);
              if (args.runId === transientSnapRunId && res?.status === 'canceled') cancelCommitted = true;
              return res;
            });
            let loadFailuresDuringSignalClose = 0;
            const loadSpy = vi.spyOn(workflows, 'loadWorkflowSnapshot').mockImplementation(async args => {
              if (cancelCommitted && args.runId === transientSnapRunId) {
                loadFailuresDuringSignalClose += 1;
                throw new Error('transient snapshot storage outage');
              }
              return origLoadSnap(args);
            });
            try {
              expect(
                await (other.agent as any).cancelParkedExecution(transientSnapRunId, 'binding-transient-a', {
                  strictIdentity: { expectedAgentId: 'teller' },
                }),
              ).toBe(true);
              expect(cancelCommitted).toBe(true);
              expect(loadFailuresDuringSignalClose).toBeGreaterThanOrEqual(2);
              await readerAConsume;
              expect(readerAAborted).toBe(true);
              expect(readerAChunks.some(c => c.type === 'abort')).toBe(true);
              // A's remote abort listener must also have been cleaned up (not skipped by false mismatch).
              expect(await requestBoundAcknowledgedAbort(otherBus, transientSnapRunId, 'binding-transient-a')).toBe(
                false,
              );
            } finally {
              loadSpy.mockRestore();
              updateSpy.mockRestore();
              readerA.cleanup();
              getRunRegistryEntry(transientSnapRunId, other.mastra)?.cleanup?.();
              deleteRunRegistryEntry(transientSnapRunId, other.mastra);
            }
          },
          { memory: true },
        );

        // Part F: Delayed unstarted signal cleanup (`closeUnstartedSignalRun`) across lease expiry
        // and same-ID takeover — covering BOTH `onPreparationAbortCleanup(closeMarker)` AND the
        // `prepareInScope` catch-block rollback path. Both must carry A's captured RunFence even
        // after A's lease/fence settles, so storage rejects A's stale close via RunFenceConflictError
        // and leaves B's `signalRunIds` marker and taken signal row completely intact.
        for (const mode of ['abort-cleanup', 'prepare-catch'] as const) {
          const stalePrepRunId = `${runId}-stale-prep-${mode}`;
          const stalePrepThread = `thread-stale-prep-${mode}-${runId}`;
          await memoryStore.saveThread({
            thread: {
              id: stalePrepThread,
              resourceId: 'customer',
              title: `stale-${mode}`,
              metadata: {},
              createdAt: new Date(),
              updatedAt: new Date(),
            },
          });
          const prepBusA = new EventEmitterPubSub();
          let atProcessorA!: () => void;
          const processorAEntered = new Promise<void>(resolve => {
            atProcessorA = resolve;
          });
          let releaseProcessorA!: () => void;
          const processorAGate = new Promise<void>(resolve => {
            releaseProcessorA = resolve;
          });
          const eventedA = new EventedAgent({
            agent: new Agent({
              id: 'teller',
              name: 'Teller',
              instructions: 'Transfer money once approved.',
              model: approvalModel(),
              memory: new MockMemory({ storage, options: { lastMessages: false } }),
              inputProcessors: [
                {
                  id: `pause-prep-${mode}`,
                  processInput: async ({ messages }) => {
                    atProcessorA();
                    await processorAGate;
                    if (mode === 'prepare-catch') throw new Error('simulated preparation failure');
                    return messages;
                  },
                },
              ],
            }),
            pubsub: prepBusA,
            storageVersion,
          });
          const mastraA = new Mastra({
            storage,
            pubsub: prepBusA,
            agents: { teller: eventedA },
            logger: false,
          });

          const origClose = memoryStore.closeSignalRun.bind(memoryStore);
          let atStaleClose!: () => void;
          const staleCloseEntered = new Promise<void>(resolve => {
            atStaleClose = resolve;
          });
          let releaseStaleClose!: () => void;
          const staleCloseGate = new Promise<void>(resolve => {
            releaseStaleClose = resolve;
          });
          let holdFirstStaleClose = true;
          let staleCloseError: unknown;
          const closeSpy = vi.spyOn(memoryStore, 'closeSignalRun').mockImplementation(async args => {
            if (holdFirstStaleClose && args.runId === stalePrepRunId && args.threadId === stalePrepThread) {
              holdFirstStaleClose = false;
              atStaleClose();
              await staleCloseGate;
            }
            try {
              return await origClose(args);
            } catch (err) {
              if (args.runId === stalePrepRunId && args.threadId === stalePrepThread) staleCloseError = err;
              throw err;
            }
          });
          let streamAPromise: Promise<any> | undefined;
          let fenceB: ExecutionFence | undefined;
          try {
            streamAPromise = eventedA.stream('Transfer 55', {
              runId: stalePrepRunId,
              memory: { resource: 'customer', thread: stalePrepThread },
            });
            await processorAEntered;
            expect(await memoryStore.getSignalRun({ threadId: stalePrepThread })).toBe(stalePrepRunId);

            if (mode === 'abort-cleanup') {
              // Abort A while A is paused in preparation -> triggers onPreparationAbortCleanup(closeMarker).
              void eventedA.__abortRunAcknowledged(stalePrepRunId).catch(() => {});
              await staleCloseEntered;
            } else {
              // Let A's input processor throw -> triggers prepareInScope catch-block closeUnstartedSignalRun.
              releaseProcessorA();
              await staleCloseEntered;
            }

            // Simulate A's workflow lease expiring while A's `closeSignalRun` is still in flight,
            // then replacement B takes over the same `stalePrepRunId` on `stalePrepThread`, raises
            // the memory fence, sets `signalRunIds`, and claims a taken signal row.
            const ownerA = await workflows.getRunOwnership({ runId: stalePrepRunId });
            expect(ownerA).toBeTruthy();
            await workflows.releaseRunOwnership({
              runId: stalePrepRunId,
              generation: ownerA!.generation,
              ownerId: ownerA!.ownerId,
            });
            fenceB = await ExecutionFence.claim({
              leaseProvider: resolveLeaseProvider(prepBusA),
              workflowsStore: workflows,
              agentId: 'teller',
              runId: stalePrepRunId,
              mode: 'acquire',
            });
            await fenceB.coverMemory(memoryStore);
            await memoryStore.setSignalRun({ threadId: stalePrepThread, runId: stalePrepRunId });
            const takenSignalId = `taken-by-b-${mode}-${runId}`;
            await memoryStore.enqueuePendingSignal({
              toRunId: stalePrepRunId,
              message: {
                id: takenSignalId,
                role: 'signal',
                threadId: stalePrepThread,
                resourceId: 'customer',
                createdAt: new Date(),
                content: { format: 2, parts: [{ type: 'text', text: 'taken by B' }] },
              } as any,
            });
            const claimedByB = await memoryStore.claimPendingSignals({
              threadId: stalePrepThread,
              runId: stalePrepRunId,
              consumedIds: [],
            });
            expect(claimedByB.map(m => m.id)).toContain(takenSignalId);

            // Release A's delayed `closeSignalRun`: it MUST carry A's captured RunFence and fail
            // atomically with RunFenceConflictError, leaving B's marker and taken row untouched!
            releaseStaleClose();
            releaseProcessorA();
            await streamAPromise.then(s => s?.cleanup?.()).catch(() => {});

            expect(staleCloseError).toBeInstanceOf(RunFenceConflictError);
            expect(await memoryStore.getSignalRun({ threadId: stalePrepThread })).toBe(stalePrepRunId);
            // B's taken row must NOT have been returned to pending!
            expect((await memoryStore.listPendingSignals({ threadId: stalePrepThread })).map(m => m.id)).not.toContain(
              takenSignalId,
            );
            expect(
              (
                await memoryStore.claimPendingSignals({
                  threadId: stalePrepThread,
                  runId: stalePrepRunId,
                  consumedIds: [],
                })
              ).map(m => m.id),
            ).toContain(takenSignalId);
          } finally {
            releaseStaleClose();
            releaseProcessorA();
            await streamAPromise?.then(s => s?.cleanup?.()).catch(() => {});
            await fenceB?.settle(async () => {}).catch(() => {});
            closeSpy.mockRestore();
            await mastraA.shutdown();
            await prepBusA.close();
          }
        }

        // Part G: Delayed `setSignalRun` opening outliving its lease across same-ID takeover and
        // completion: A raises its memory fence, then stalls right before `setSignalRun` commits.
        // A's workflow lease expires, B takes over the same `runId`, raises the fence, opens its
        // signal marker, and completes (closing the marker to `null`). When A's delayed
        // `setSignalRun` executes, it MUST reject atomically with `RunFenceConflictError` and
        // MUST NOT reopen the closed marker!
        const staleOpenRunId = `${runId}-stale-open-set-signal`;
        const staleOpenThread = `thread-stale-open-${runId}`;
        await memoryStore.saveThread({
          thread: {
            id: staleOpenThread,
            resourceId: 'customer',
            title: 'stale-open',
            metadata: {},
            createdAt: new Date(),
            updatedAt: new Date(),
          },
        });
        const openBusA = new EventEmitterPubSub();
        const openEventedA = new EventedAgent({
          agent: new Agent({
            id: 'teller',
            name: 'Teller',
            instructions: 'Transfer money once approved.',
            model: approvalModel(),
            memory: new MockMemory({ storage, options: { lastMessages: false } }),
          }),
          pubsub: openBusA,
          storageVersion,
        });
        const openMastraA = new Mastra({
          storage,
          pubsub: openBusA,
          agents: { teller: openEventedA },
          logger: false,
        });
        const origSetSignalRunForG = memoryStore.setSignalRun.bind(memoryStore);
        let atStaleSetSignal!: () => void;
        const staleSetSignalEntered = new Promise<void>(resolve => {
          atStaleSetSignal = resolve;
        });
        let releaseStaleSetSignal!: () => void;
        const staleSetSignalGate = new Promise<void>(resolve => {
          releaseStaleSetSignal = resolve;
        });
        let holdFirstStaleSet = true;
        let staleSetError: unknown;
        const staleSetSpy = vi.spyOn(memoryStore, 'setSignalRun').mockImplementation(async args => {
          if (holdFirstStaleSet && args.runId === staleOpenRunId && args.threadId === staleOpenThread) {
            holdFirstStaleSet = false;
            atStaleSetSignal();
            await staleSetSignalGate;
            try {
              return await origSetSignalRunForG(args);
            } catch (err) {
              staleSetError = err;
              throw err;
            }
          }
          return origSetSignalRunForG(args);
        });
        let openStreamAPromise: Promise<any> | undefined;
        let fenceBForG: ExecutionFence | undefined;
        try {
          openStreamAPromise = openEventedA.stream('Transfer 66', {
            runId: staleOpenRunId,
            memory: { resource: 'customer', thread: staleOpenThread },
          });
          await staleSetSignalEntered;

          // Simulate A's workflow claim expiring while A's `setSignalRun` is paused before mutation.
          const ownerA = await workflows.getRunOwnership({ runId: staleOpenRunId });
          expect(ownerA).toBeTruthy();
          await workflows.releaseRunOwnership({
            runId: staleOpenRunId,
            generation: ownerA!.generation,
            ownerId: ownerA!.ownerId,
          });

          // Replacement B claims the same `runId`, raises the memory fence, opens its marker, and
          // completes (closing the marker back to `null`).
          fenceBForG = await ExecutionFence.claim({
            leaseProvider: resolveLeaseProvider(openBusA),
            workflowsStore: workflows,
            agentId: 'teller',
            runId: staleOpenRunId,
            mode: 'acquire',
          });
          await fenceBForG.coverMemory(memoryStore);
          await fenceBForG.run(async () => {
            await memoryStore.setSignalRun({ threadId: staleOpenThread, runId: staleOpenRunId });
            await memoryStore.closeSignalRun({ threadId: staleOpenThread, runId: staleOpenRunId, consumedIds: [] });
          });
          await fenceBForG.settle(async () => {});
          expect(await memoryStore.getSignalRun({ threadId: staleOpenThread })).toBeNull();

          // Release A's delayed `setSignalRun`: it MUST fail atomically with RunFenceConflictError
          // and MUST NOT reopen the closed signal marker!
          releaseStaleSetSignal();
          await expect(openStreamAPromise).rejects.toThrow();
          expect(staleSetError).toBeInstanceOf(RunFenceConflictError);
          expect(await memoryStore.getSignalRun({ threadId: staleOpenThread })).toBeNull();
        } finally {
          releaseStaleSetSignal();
          await openStreamAPromise?.then(s => s?.cleanup?.()).catch(() => {});
          await fenceBForG?.settle(async () => {}).catch(() => {});
          staleSetSpy.mockRestore();
          await openMastraA.shutdown();
          await openBusA.close();
        }

        // Part H: Stale preparation rollback after creating a missing thread MUST NOT delete the
        // thread or destroy a remote successor's data or pending signals across:
        // (1) fence-conflict after B raises memory fence,
        // (2) generic-error after B raises memory fence & saves a message,
        // (3) generic-error after B claims workflows gen-2 BEFORE B calls coverMemory (workflows verify),
        // (4) concurrent other runIdB enqueuing a pending signal on the thread right before atomic delete,
        // (5) concurrent same-timestamp metadata change on the thread right before atomic delete,
        // (6) concurrent thread creation race before A's `ifNotExists` insert-only receipt,
        // (7) production `Memory` with `workingMemory: { enabled: true }` rolling back an untouched empty thread,
        // (8) production `Memory` with `workingMemory: { enabled: true }` preserving a concurrent writer's thread,
        // (9) in-place mutation of `requestContext.get('MastraMemory').thread.metadata` + same-timestamp save by an input processor,
        // (10) pre-fence thread lookup deleted by an older generation before the successor raises the memory fence.
        const { Memory: ProdMemory } = await import('../../../../../memory/src');
        for (const failureKind of [
          'fence-conflict',
          'generic-error',
          'workflows-superseded-before-cover-memory',
          'other-run-pending-signal',
          'same-timestamp-metadata-change',
          'concurrent-creation-receipt',
          'working-memory-rollback',
          'working-memory-concurrent-create',
          'in-place-mutated-thread-metadata',
          'pre-fence-deleted-before-cover-memory',
        ] as const) {
          const rollbackRunId = `${runId}-missing-thread-rollback-${failureKind}`;
          const rollbackThread = `thread-missing-rollback-${failureKind}-${runId}`;
          const rollbackBusA = new EventEmitterPubSub();
          const usesProdWorkingMemory =
            failureKind === 'working-memory-rollback' || failureKind === 'working-memory-concurrent-create';
          const rollbackMemory = usesProdWorkingMemory
            ? new ProdMemory({
                storage,
                options: { lastMessages: false, workingMemory: { enabled: true } },
              })
            : new MockMemory({ storage, options: { lastMessages: false } });
          const rollbackEventedA = new EventedAgent({
            agent: new Agent({
              id: 'teller',
              name: 'Teller',
              instructions: 'Transfer money once approved.',
              model: approvalModel(),
              memory: rollbackMemory,
              ...(failureKind === 'in-place-mutated-thread-metadata'
                ? {
                    inputProcessors: [
                      {
                        id: 'mutate-thread-in-place-and-fail',
                        processInput: async ({ requestContext: rc }: any) => {
                          const mastraMem = rc?.get('MastraMemory') as { thread?: any } | undefined;
                          if (mastraMem?.thread) {
                            // Mutate the exposed thread object in-place AND persist the same-timestamp
                            // metadata change before failing: rollback must compare the immutable
                            // post-creation snapshot and preserve the modified row.
                            mastraMem.thread.metadata = {
                              ...(mastraMem.thread.metadata ?? {}),
                              processorSaved: true,
                            };
                            await memoryStore.saveThread({ thread: { ...mastraMem.thread } });
                          }
                          throw new Error('simulated processor failure after same-timestamp metadata save');
                        },
                      },
                    ],
                  }
                : {}),
            }),
            pubsub: rollbackBusA,
            storageVersion,
          });
          const rollbackMastraA = new Mastra({
            storage,
            pubsub: rollbackBusA,
            agents: { teller: rollbackEventedA },
            logger: false,
          });
          const origSetForH = memoryStore.setSignalRun.bind(memoryStore);
          const origSaveForH = memoryStore.saveThread.bind(memoryStore);
          const origRaiseForH = memoryStore.raiseRunFence.bind(memoryStore);
          const deleteSpyH = vi.spyOn(memoryStore, 'deleteThread');
          let atSetH!: () => void;
          const setEnteredH = new Promise<void>(resolve => {
            atSetH = resolve;
          });
          let releaseSetH!: () => void;
          const setGateH = new Promise<void>(resolve => {
            releaseSetH = resolve;
          });
          let holdFirstH = true;
          let injectedConcurrentCreate = false;
          let deletedBeforeRaise = false;
          const saveSpyH = vi.spyOn(memoryStore, 'saveThread').mockImplementation(async args => {
            if (
              (failureKind === 'concurrent-creation-receipt' || failureKind === 'working-memory-concurrent-create') &&
              !injectedConcurrentCreate &&
              args.thread.id === rollbackThread &&
              args.ifNotExists
            ) {
              injectedConcurrentCreate = true;
              // Simulate B creating the thread after A's `getThreadById` returned `null` and right
              // before A's atomic `ifNotExists` insert runs!
              await origSaveForH({
                thread: {
                  id: rollbackThread,
                  resourceId: 'customer',
                  title: 'created-by-concurrent-B',
                  metadata: { creator: 'B' },
                  createdAt: new Date(args.thread.createdAt),
                  updatedAt: new Date(args.thread.updatedAt),
                },
              });
            }
            return origSaveForH(args);
          });
          const raiseSpyH = vi.spyOn(memoryStore, 'raiseRunFence').mockImplementation(async fence => {
            if (
              failureKind === 'pre-fence-deleted-before-cover-memory' &&
              !deletedBeforeRaise &&
              fence.runId === rollbackRunId
            ) {
              deletedBeforeRaise = true;
              // Simulate gen-1 deleting the thread right after gen-2's pre-fence `resolveMemoryAndThread`
              // lookup saw it and immediately before gen-2 raises `memory_run_fences`!
              await memoryStore.deleteThread({ threadId: rollbackThread });
            }
            return origRaiseForH(fence);
          });
          const setSpyH = vi.spyOn(memoryStore, 'setSignalRun').mockImplementation(async args => {
            if (
              failureKind !== 'pre-fence-deleted-before-cover-memory' &&
              failureKind !== 'in-place-mutated-thread-metadata' &&
              holdFirstH &&
              args.runId === rollbackRunId &&
              args.threadId === rollbackThread
            ) {
              holdFirstH = false;
              atSetH();
              await setGateH;
              if (failureKind !== 'fence-conflict') {
                throw new Error(`simulated transient failure during setSignalRun (${failureKind})`);
              }
            }
            return origSetForH(args);
          });
          let streamAH: Promise<any> | undefined;
          let fenceBH: ExecutionFence | undefined;
          try {
            if (failureKind === 'pre-fence-deleted-before-cover-memory') {
              // Seed an empty thread that gen-2 observes pre-fence in `resolveMemoryAndThread`,
              // then delete it immediately before `raiseRunFence` commits: gen-2 MUST discard the
              // stale pre-fence lookup, recreate the thread post-fence, and open the signal run!
              await origSaveForH({
                thread: {
                  id: rollbackThread,
                  resourceId: 'customer',
                  title: 'stale-gen1-thread',
                  metadata: {},
                  createdAt: new Date(),
                  updatedAt: new Date(),
                },
              });
              const streamPreFence = await rollbackEventedA.stream('Transfer 77', {
                runId: rollbackRunId,
                memory: { resource: 'customer', thread: rollbackThread },
              });
              try {
                expect(deletedBeforeRaise).toBe(true);
                expect(await memoryStore.getThreadById({ threadId: rollbackThread })).not.toBeNull();
                expect(await memoryStore.getSignalRun({ threadId: rollbackThread })).toBe(rollbackRunId);
              } finally {
                await Promise.resolve(streamPreFence.abort()).catch(() => {});
                await Promise.resolve(streamPreFence.cleanup?.()).catch(() => {});
              }
              continue;
            }

            if (failureKind === 'in-place-mutated-thread-metadata') {
              expect(await memoryStore.getThreadById({ threadId: rollbackThread })).toBeNull();
              await expect(
                rollbackEventedA.stream('Transfer 77', {
                  runId: rollbackRunId,
                  memory: { resource: 'customer', thread: rollbackThread },
                }),
              ).rejects.toThrow(/Input processor error|simulated processor failure/);
              expect(deleteSpyH).toHaveBeenCalledWith(
                expect.objectContaining({
                  threadId: rollbackThread,
                  onlyIfEmptyForRun: expect.objectContaining({
                    runId: rollbackRunId,
                    resourceId: 'customer',
                  }),
                }),
              );
              const preserved = await memoryStore.getThreadById({ threadId: rollbackThread });
              expect(preserved).not.toBeNull();
              expect(preserved?.metadata).toMatchObject({ processorSaved: true });
              continue;
            }

            // Note: `rollbackThread` does NOT exist yet, so A enters creation!
            expect(await memoryStore.getThreadById({ threadId: rollbackThread })).toBeNull();
            streamAH = rollbackEventedA.stream('Transfer 77', {
              runId: rollbackRunId,
              memory: { resource: 'customer', thread: rollbackThread },
            });
            await setEnteredH;
            const createdRow = await memoryStore.getThreadById({ threadId: rollbackThread });
            expect(createdRow).not.toBeNull();

            const successorMsgId = `msg-b-${failureKind}-${crypto.randomUUID()}`;
            const otherRunSignalId = `sig-other-${failureKind}-${crypto.randomUUID()}`;
            if (failureKind === 'other-run-pending-signal') {
              // Another writer (with a different runId, so A's workflows/memory fence stays valid!)
              // enqueues a pending signal on the thread right before A's atomic rollback executes.
              await memoryStore.enqueuePendingSignal({
                message: {
                  id: otherRunSignalId,
                  role: 'signal',
                  threadId: rollbackThread,
                  resourceId: 'customer',
                  createdAt: new Date(),
                  content: { format: 2, parts: [{ type: 'text', text: 'OTHER_WRITER_PENDING_SIGNAL' }] },
                } as any,
              });
            } else if (failureKind === 'same-timestamp-metadata-change') {
              // Another writer updates metadata while keeping the EXACT same `createdAt` & `updatedAt`.
              await origSaveForH({
                thread: {
                  ...createdRow!,
                  metadata: { ...(createdRow!.metadata ?? {}), writtenByOther: true },
                },
              });
            } else if (
              failureKind === 'concurrent-creation-receipt' ||
              failureKind === 'working-memory-concurrent-create'
            ) {
              // B already created the thread before A's `ifNotExists` insert; verify B's title survived.
              expect(createdRow?.title).toBe('created-by-concurrent-B');
            } else if (failureKind === 'working-memory-rollback') {
              // Untouched newly created empty thread with production workingMemory enabled MUST roll back!
            } else {
              // Remote B takes over the same runId in workflows.
              const ownerAH = await workflows.getRunOwnership({ runId: rollbackRunId });
              expect(ownerAH).toBeTruthy();
              await workflows.releaseRunOwnership({
                runId: rollbackRunId,
                generation: ownerAH!.generation,
                ownerId: ownerAH!.ownerId,
              });
              fenceBH = await ExecutionFence.claim({
                leaseProvider: resolveLeaseProvider(rollbackBusA),
                workflowsStore: workflows,
                agentId: 'teller',
                runId: rollbackRunId,
                mode: 'acquire',
              });
              if (failureKind !== 'workflows-superseded-before-cover-memory') {
                await fenceBH.coverMemory(memoryStore);
                await fenceBH.run(async () => {
                  await memoryStore.saveMessages({
                    messages: [
                      {
                        id: successorMsgId,
                        role: 'assistant',
                        threadId: rollbackThread,
                        resourceId: 'customer',
                        createdAt: new Date(),
                        content: { format: 2, parts: [{ type: 'text', text: 'SUCCESSOR_B_SAVED_DATA' }] },
                      },
                    ],
                  });
                });
                await fenceBH.settle(async () => {});
              }
            }

            // Release A: preparation fails and enters rollback, which MUST preserve B's thread & data/signals
            // (or delete the untouched empty thread in `working-memory-rollback`)!
            releaseSetH();
            await expect(streamAH).rejects.toThrow();
            if (
              failureKind === 'other-run-pending-signal' ||
              failureKind === 'same-timestamp-metadata-change' ||
              failureKind === 'working-memory-rollback'
            ) {
              // Prove atomic storage rejection/deletion ran (rather than rollback being skipped).
              expect(deleteSpyH).toHaveBeenCalledWith(
                expect.objectContaining({
                  threadId: rollbackThread,
                  onlyIfEmptyForRun: expect.objectContaining({
                    runId: rollbackRunId,
                    resourceId: 'customer',
                  }),
                }),
              );
            } else {
              expect(deleteSpyH).not.toHaveBeenCalled();
            }
            const afterRollbackThread = await memoryStore.getThreadById({ threadId: rollbackThread });
            if (failureKind === 'working-memory-rollback') {
              expect(afterRollbackThread).toBeNull();
            } else {
              expect(afterRollbackThread).not.toBeNull();
              if (failureKind === 'other-run-pending-signal') {
                const pendingAfterRollback = await memoryStore.listPendingSignals({ threadId: rollbackThread });
                expect(pendingAfterRollback.map(m => m.id)).toContain(otherRunSignalId);
              } else if (failureKind === 'same-timestamp-metadata-change') {
                expect(afterRollbackThread?.metadata).toMatchObject({ writtenByOther: true });
              } else if (
                failureKind === 'concurrent-creation-receipt' ||
                failureKind === 'working-memory-concurrent-create'
              ) {
                expect(afterRollbackThread?.title).toBe('created-by-concurrent-B');
                expect(afterRollbackThread?.metadata).toMatchObject({ creator: 'B' });
              } else if (failureKind !== 'workflows-superseded-before-cover-memory') {
                const savedAfterRollback = await memoryStore.listMessages({ threadId: rollbackThread });
                expect(savedAfterRollback.messages.map(m => m.id)).toContain(successorMsgId);
              }
            }
          } finally {
            releaseSetH();
            await streamAH?.then(s => s?.cleanup?.()).catch(() => {});
            await fenceBH?.settle(async () => {}).catch(() => {});
            saveSpyH.mockRestore();
            raiseSpyH.mockRestore();
            setSpyH.mockRestore();
            deleteSpyH.mockRestore();
            await rollbackMastraA.shutdown();
            await rollbackBusA.close();
          }
        }

        // Part H2: Managed working-memory (`metadata: { workingMemory }`) insert-only `ifNotExists`
        // + `creationReceipt` across both resource-scoped (`transitionThreadToResourceWorkingMemory`)
        // and thread-scoped (`mutateThreadWithWorkingMemory`) production `Memory`, verifying conflict
        // receipts and preservation of winning thread and resource working memory.
        {
          const resWmMemory = new ProdMemory({
            storage,
            options: { lastMessages: false, workingMemory: { enabled: true, scope: 'resource' } },
          });
          const resWmThread = `thread-managed-res-wm-${runId}`;
          const resWmResource = `resource-managed-res-wm-${runId}`;
          const rWin: { created: boolean; status?: 'created' | 'existing' } = { created: false };
          await resWmMemory.createThread({
            threadId: resWmThread,
            resourceId: resWmResource,
            title: 'winner-res-wm',
            metadata: { workingMemory: '# WINNER_RES_WM' },
            ifNotExists: true,
            creationReceipt: rWin,
          });
          expect(rWin).toEqual({ created: true, status: 'created' });
          expect((await memoryStore.getResourceById({ resourceId: resWmResource }))?.workingMemory).toBe(
            '# WINNER_RES_WM',
          );
          // Simulate cross-process conflict hitting `transitionThreadToResourceWorkingMemory` directly:
          const prepConflict = await memoryStore.prepareThreadToResourceWorkingMemoryTransition({
            threadId: resWmThread,
            resourceId: resWmResource,
          });
          const rLose: { created: boolean; status?: 'created' | 'existing' } = { created: true };
          const transConflict = await memoryStore.transitionThreadToResourceWorkingMemory({
            mutation: {
              type: 'save',
              thread: {
                id: resWmThread,
                resourceId: resWmResource,
                title: 'loser-overwrite',
                metadata: {},
                createdAt: new Date(),
                updatedAt: new Date(),
              },
            },
            value: '# LOSER_OVERWRITE_WM',
            preparation: prepConflict,
            ifNotExists: true,
            creationReceipt: rLose,
          });
          expect(rLose).toEqual({ created: false, status: 'existing' });
          expect(transConflict.thread.title).toBe('winner-res-wm');
          expect((await memoryStore.getResourceById({ resourceId: resWmResource }))?.workingMemory).toBe(
            '# WINNER_RES_WM',
          );

          const threadWmMemory = new ProdMemory({
            storage,
            options: { lastMessages: false, workingMemory: { enabled: true, scope: 'thread' } },
          });
          const threadWmId = `thread-managed-thread-wm-${runId}`;
          const tWin: { created: boolean; status?: 'created' | 'existing' } = { created: false };
          await threadWmMemory.createThread({
            threadId: threadWmId,
            resourceId: resWmResource,
            title: 'winner-thread-wm',
            metadata: { workingMemory: '# WINNER_THREAD_WM' },
            ifNotExists: true,
            creationReceipt: tWin,
          });
          expect(tWin).toEqual({ created: true, status: 'created' });
          const tLose: { created: boolean; status?: 'created' | 'existing' } = { created: true };
          const mutConflict = await memoryStore.mutateThreadWithWorkingMemory({
            mutation: {
              type: 'save',
              thread: {
                id: threadWmId,
                resourceId: resWmResource,
                title: 'loser-thread-overwrite',
                metadata: {},
                createdAt: new Date(),
                updatedAt: new Date(),
              },
            },
            workingMemory: {
              type: 'observer-update',
              resourceId: resWmResource,
              value: '# LOSER_THREAD_WM',
              expectedRevision: 0,
            },
            ifNotExists: true,
            creationReceipt: tLose,
          });
          expect(tLose).toEqual({ created: false, status: 'existing' });
          expect(mutConflict.thread.title).toBe('winner-thread-wm');
          expect(mutConflict.thread.metadata?.workingMemory).toBe('# WINNER_THREAD_WM');

          // Non-revisioned fallback adapters:
          // (1) Unsupported adapter (ignores `ifNotExists`/`creationReceipt`): must still persist
          //     initial working memory while leaving `created === false` and `status === undefined`.
          const makeNonRevisionedStorage = (
            mode: 'unsupported' | 'legacy-boolean-conflict' | 'non-revisioned-created',
          ) => {
            const backing = new InMemoryStore();
            const backingMemPromise = backing.getStore('memory');
            return {
              backing,
              storage: new Proxy(backing, {
                get(target, prop, receiver) {
                  if (prop === 'getStore') {
                    return async (domain: string) => {
                      const store = (await target.getStore(domain as any)) as any;
                      if (domain !== 'memory' || !store) return store;
                      return new Proxy(store, {
                        get(mTarget, mProp, mReceiver) {
                          if (mProp === 'supportsRevisionedWorkingMemory') return false;
                          if (mProp === 'getThreadById' && mode === 'legacy-boolean-conflict') {
                            let seenFirst = false;
                            return async (args: any) => {
                              // Simulate a concurrent creator winning between initial read and atomic saveThread:
                              if (!seenFirst) {
                                seenFirst = true;
                                return null;
                              }
                              return mTarget.getThreadById(args);
                            };
                          }
                          if (mProp === 'saveThread') {
                            return async (args: any) => {
                              if (mode === 'unsupported') {
                                // Ignore `ifNotExists` and leave `creationReceipt` untouched.
                                return mTarget.saveThread({ thread: args.thread });
                              }
                              if (mode === 'legacy-boolean-conflict') {
                                // Legacy boolean-only adapter reports conflict via `created = false` without `status`.
                                if (args.creationReceipt) args.creationReceipt.created = false;
                                return (await mTarget.getThreadById({ threadId: args.thread.id })) ?? args.thread;
                              }
                              return mTarget.saveThread(args);
                            };
                          }
                          const value = Reflect.get(mTarget, mProp, mReceiver);
                          return typeof value === 'function' ? value.bind(mTarget) : value;
                        },
                      });
                    };
                  }
                  const value = Reflect.get(target, prop, receiver);
                  return typeof value === 'function' ? value.bind(target) : value;
                },
              }),
              backingMemPromise,
            };
          };

          // (1) Unsupported adapter (resource-scoped): persists initial WM, keeps created=false.
          const unsupported = makeNonRevisionedStorage('unsupported');
          const unsupportedMem = new ProdMemory({
            storage: unsupported.storage,
            options: { lastMessages: false, workingMemory: { enabled: true, scope: 'resource' } },
          });
          const unsupportedReceipt: { created: boolean; status?: 'created' | 'existing' } = { created: false };
          await unsupportedMem.createThread({
            threadId: `thread-unsupported-${runId}`,
            resourceId: `res-unsupported-${runId}`,
            title: 'unsupported-wm',
            metadata: { workingMemory: '# UNSUPPORTED_INITIAL_WM' },
            ifNotExists: true,
            creationReceipt: unsupportedReceipt,
          });
          expect(unsupportedReceipt.created).toBe(false);
          expect(unsupportedReceipt.status).toBeUndefined();
          expect(
            (await (await unsupported.backingMemPromise)!.getResourceById({ resourceId: `res-unsupported-${runId}` }))
              ?.workingMemory,
          ).toBe('# UNSUPPORTED_INITIAL_WM');

          // (2) Legacy boolean-only conflict adapter (resource-scoped): must NOT overwrite winner WM.
          const legacyConflict = makeNonRevisionedStorage('legacy-boolean-conflict');
          const legacyBackingMem = (await legacyConflict.backingMemPromise)!;
          const legacyThreadId = `thread-legacy-conflict-${runId}`;
          const legacyResId = `res-legacy-conflict-${runId}`;
          await legacyBackingMem.saveThread({
            thread: {
              id: legacyThreadId,
              resourceId: legacyResId,
              title: 'winner-legacy',
              metadata: {},
              createdAt: new Date(),
              updatedAt: new Date(),
            },
          });
          await legacyBackingMem.saveResource({
            resource: {
              id: legacyResId,
              workingMemory: '# WINNER_LEGACY_WM',
              metadata: {},
              createdAt: new Date(),
              updatedAt: new Date(),
            },
          });
          const legacyMem = new ProdMemory({
            storage: legacyConflict.storage,
            options: { lastMessages: false, workingMemory: { enabled: true, scope: 'resource' } },
          });
          const legacyReceipt: { created: boolean; status?: 'created' | 'existing' } = { created: true };
          await legacyMem.createThread({
            threadId: legacyThreadId,
            resourceId: legacyResId,
            title: 'loser-legacy',
            metadata: { workingMemory: '# LOSER_LEGACY_WM' },
            ifNotExists: true,
            creationReceipt: legacyReceipt,
          });
          expect(legacyReceipt.created).toBe(false);
          expect(legacyReceipt.status).toBeUndefined();
          expect((await legacyBackingMem.getResourceById({ resourceId: legacyResId }))?.workingMemory).toBe(
            '# WINNER_LEGACY_WM',
          );

          // (3) Non-revisioned thread-scoped adapter (LibSQL shape): persists initial WM AND clears
          //     `created` to `false` before the non-atomic reread so rollback cannot capture a racer's write.
          const nonRevThread = makeNonRevisionedStorage('non-revisioned-created');
          const nonRevThreadMem = new ProdMemory({
            storage: nonRevThread.storage,
            options: { lastMessages: false, workingMemory: { enabled: true, scope: 'thread' } },
          });
          const nonRevThreadId = `thread-nonrev-thread-${runId}`;
          const nonRevReceipt: { created: boolean; status?: 'created' | 'existing' } = { created: false };
          const nonRevSaved = await nonRevThreadMem.createThread({
            threadId: nonRevThreadId,
            resourceId: `res-nonrev-${runId}`,
            title: 'nonrev-thread-wm',
            metadata: { workingMemory: '# NONREV_THREAD_WM' },
            ifNotExists: true,
            creationReceipt: nonRevReceipt,
          });
          expect(nonRevSaved.metadata?.workingMemory).toBe('# NONREV_THREAD_WM');
          expect(nonRevReceipt.status).toBe('created');
          expect(nonRevReceipt.created).toBe(false);
        }
      },
    );
  },
);
