import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import type { LanguageModelV2 } from '@ai-sdk/provider-v5';
import { MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';

import { EventEmitterPubSub } from '../../../events/event-emitter';
import type { PubSub } from '../../../events/pubsub';
import { UnixSocketPubSub } from '../../../events/unix-socket-pubsub';
import { Mastra } from '../../../mastra';
import { MockMemory } from '../../../memory/mock';
import { InMemoryStore } from '../../../storage';
import { createTool } from '../../../tools';
import { Agent } from '../../agent';
import { subscribeToAbortRequests } from '../../streams/abort-transport';
import { agentThreadStreamRuntime } from '../../thread-stream-runtime';
import { ensureRemoteAbortListener, requestAcknowledgedAbort, requestBoundAcknowledgedAbort } from '../abort-transport';
import { AGENT_CONTROL_TOPIC, AgentControlEventTypes, DurableStepIds } from '../constants';
import { createDurableAgent } from '../create-durable-agent';
import { createEventedAgent } from '../create-evented-agent';
import { globalRunRegistry } from '../run-registry';
import type { RunRegistryEntry } from '../types';

/**
 * `requestAcknowledgedAbort` lets a process that does not own a run (e.g. the
 * server that received POST /runs/:runId/abort) tell whether the abort reached
 * the process executing it. See #28495.
 */
const transports: Array<{ name: string; setup: () => Promise<{ owner: PubSub; requester: PubSub }> }> = [
  {
    name: 'EventEmitterPubSub',
    setup: async () => {
      const pubsub = new EventEmitterPubSub();
      return { owner: pubsub, requester: pubsub };
    },
  },
  {
    name: 'UnixSocketPubSub',
    setup: async () => {
      const dir = await mkdtemp(join(tmpdir(), 'mastra-abort-ack-'));
      const socketPath = join(dir, 'events.sock');
      const owner = new UnixSocketPubSub(socketPath);
      const requester = new UnixSocketPubSub(socketPath);
      cleanups.push(async () => {
        await Promise.allSettled([requester.close(), owner.close()]);
        await rm(dir, { recursive: true, force: true });
      });
      return { owner, requester };
    },
  },
];

const cleanups: Array<() => Promise<void>> = [];

afterEach(async () => {
  vi.restoreAllMocks();
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

describe.each(transports)('requestAcknowledgedAbort over $name', ({ setup }) => {
  it('resolves true once the process executing the run applies the abort', async () => {
    const { owner, requester } = await setup();
    const runId = `acked-run-${globalThis.crypto.randomUUID()}`;
    const entry = { isPlaceholder: true } as RunRegistryEntry;
    globalRunRegistry.set(runId, entry);
    cleanups.push(async () => {
      entry.cleanup?.();
      globalRunRegistry.delete(runId);
    });
    await ensureRemoteAbortListener(owner, runId);

    await expect(requestAcknowledgedAbort(requester, runId)).resolves.toBe(true);
    expect(entry.abortSignal!.aborted).toBe(true);
  });

  it('resolves false when no process is executing the run', async () => {
    const { requester } = await setup();
    const runId = `orphaned-run-${globalThis.crypto.randomUUID()}`;

    await expect(requestAcknowledgedAbort(requester, runId, 300)).resolves.toBe(false);
  });

  it('rejects when the abort request cannot be published', async () => {
    const { requester } = await setup();
    vi.spyOn(requester, 'publish').mockRejectedValue(new Error('pubsub down'));

    await expect(requestAcknowledgedAbort(requester, 'any-run', 300)).rejects.toThrow('pubsub down');
  });

  it.each(['subscribe', 'publish'] as const)(
    'resolves false within the deadline when %s stalls, and unsubscribes once it settles',
    async method => {
      const { requester } = await setup();
      const original = requester[method].bind(requester) as (...args: unknown[]) => Promise<void>;
      let release!: () => void;
      const stalled = new Promise<void>(resolve => {
        release = resolve;
      });
      vi.spyOn(requester, method).mockImplementation(async (...args: unknown[]) => {
        await stalled;
        return original(...args);
      });
      const unsubscribe = vi.spyOn(requester, 'unsubscribe');
      const publishSpy = method === 'subscribe' ? vi.spyOn(requester, 'publish') : undefined;

      const result = await Promise.race([
        requestAcknowledgedAbort(requester, `stalled-run-${globalThis.crypto.randomUUID()}`, 200),
        new Promise<'hung'>(resolve => setTimeout(() => resolve('hung'), 1_000)),
      ]);
      expect(result).toBe(false);

      release();
      await vi.waitFor(() => expect(unsubscribe).toHaveBeenCalledTimes(1));
      if (publishSpy) {
        await new Promise(resolve => setTimeout(resolve, 25));
        expect(publishSpy).not.toHaveBeenCalled();
      }
    },
  );

  it('does not publish a bound abort request after the deadline when subscribe stalls', async () => {
    const { requester } = await setup();
    const original = requester.subscribe.bind(requester);
    let release!: () => void;
    const stalled = new Promise<void>(resolve => {
      release = resolve;
    });
    vi.spyOn(requester, 'subscribe').mockImplementation(async (...args) => {
      await stalled;
      return original(...args);
    });
    const publishSpy = vi.spyOn(requester, 'publish');
    const unsubscribe = vi.spyOn(requester, 'unsubscribe');

    const result = await requestBoundAcknowledgedAbort(
      requester,
      `stalled-bound-run-${globalThis.crypto.randomUUID()}`,
      'binding-stalled',
      150,
    );
    expect(result).toBe(false);

    release();
    await vi.waitFor(() => expect(unsubscribe).toHaveBeenCalledTimes(1));
    await new Promise(resolve => setTimeout(resolve, 25));
    expect(publishSpy).not.toHaveBeenCalled();
  });
});

/**
 * The server's run abort route answers with `__abortRunAcknowledged`. Only a
 * close this process performs, or the executor's answer, may confirm an abort.
 */
describe('DurableAgent.__abortRunAcknowledged', () => {
  const createAgent = (pubsub: PubSub) =>
    createDurableAgent({
      agent: new Agent({
        id: 'abort-ack-agent',
        name: 'Abort Ack Agent',
        instructions: 'Test',
        model: 'openai/gpt-4o',
      }),
      pubsub,
    });

  it('does not confirm a run this process only holds a registry entry for', async () => {
    // An evented run keeps its registry entry on the process that started it
    // while another process executes the steps. Here that executor is gone.
    const pubsub = new EventEmitterPubSub();
    const runId = `registry-only-run-${globalThis.crypto.randomUUID()}`;
    const controller = new AbortController();
    globalRunRegistry.set(runId, { abortController: controller, abortSignal: controller.signal } as RunRegistryEntry);
    cleanups.push(async () => {
      globalRunRegistry.delete(runId);
    });

    await expect(createAgent(pubsub).__abortRunAcknowledged(runId)).resolves.toBe(false);
    // The local controller is still flipped.
    expect(controller.signal.aborted).toBe(true);
  });

  it('confirms through an executor that drops its listener on the first abort request', async () => {
    const pubsub = new EventEmitterPubSub();
    const runId = `remote-run-${globalThis.crypto.randomUUID()}`;
    const publish = vi.spyOn(pubsub, 'publish');
    // The executing process unwinds as soon as it is told to abort, which tears
    // down its abort listener: it can answer exactly one request.
    let unsubscribe: (() => Promise<void>) | undefined;
    unsubscribe = await subscribeToAbortRequests(pubsub, runId, () => {
      void unsubscribe?.();
      unsubscribe = undefined;
    });
    cleanups.push(async () => {
      await unsubscribe?.();
    });

    await expect(createAgent(pubsub).__abortRunAcknowledged(runId)).resolves.toBe(true);
    const abortRequests = publish.mock.calls.filter(
      ([topic, event]) => topic === AGENT_CONTROL_TOPIC(runId) && event.type === AgentControlEventTypes.ABORT_REQUEST,
    );
    expect(abortRequests).toHaveLength(1);
  });

  // The durable, threaded and evented-with-thread owner cases are in
  // durable-agent-abort.test.ts. This one runs here because, on main, a run
  // started after a threadless run of the other agent kind in the same process
  // never reaches the model.
  it('confirms a threadless evented run executing in this process', async () => {
    const pubsub = new EventEmitterPubSub();
    cleanups.push(() => pubsub.close());
    let streaming: () => void;
    const modelCalled = new Promise<void>(resolve => {
      streaming = resolve;
    });
    // Holds the response open until the run is aborted.
    const model = new MockLanguageModelV2({
      doStream: async ({ abortSignal }: { abortSignal?: AbortSignal }) => {
        streaming();
        return {
          stream: new ReadableStream({
            start(controller) {
              controller.enqueue({ type: 'stream-start', warnings: [] });
              controller.enqueue({ type: 'text-start', id: 'text-1' });
              abortSignal?.addEventListener(
                'abort',
                () => {
                  const err = new Error('Aborted');
                  err.name = 'AbortError';
                  controller.error(err);
                },
                { once: true },
              );
            },
          }),
          rawCall: { rawPrompt: null, rawSettings: {} },
        };
      },
    });
    const agent = createEventedAgent({
      agent: new Agent({
        id: 'abort-ack-evented-agent',
        name: 'Abort Ack Evented Agent',
        instructions: 'Test',
        model: model as LanguageModelV2,
      }),
      pubsub,
    });

    let abortPayload: { steps: { finishReason?: string }[] } | undefined;
    const { output, runId, cleanup } = await agent.stream('Go', {
      onAbort: data => {
        abortPayload = data;
      },
    });
    cleanups.push(async () => cleanup());

    await modelCalled;
    await expect(agent.__abortRunAcknowledged(runId)).resolves.toBe(true);
    await output.consumeStream();
    expect(abortPayload?.steps.at(-1)?.finishReason).toBe('abort');
  });

  it('does not trigger an unhandled rejection when DurableAgent control-topic abort publication rejects during __abortRunAcknowledged', async () => {
    const pubsub = new EventEmitterPubSub();
    cleanups.push(() => pubsub.close());
    const storage = new InMemoryStore();
    const approveTool = createTool({
      id: 'needs-approval-abort-ack',
      description: 'Requires approval before running',
      inputSchema: z.object({ value: z.string() }),
      outputSchema: z.object({ ok: z.boolean() }),
      requireApproval: true,
      execute: async () => ({ ok: true }),
    });
    const parkedModel = new MockLanguageModelV2({
      doStream: async () => ({
        stream: new ReadableStream({
          start(controller) {
            controller.enqueue({ type: 'stream-start', warnings: [] });
            controller.enqueue({
              type: 'response-metadata',
              id: 'id-0',
              modelId: 'mock-model-id',
              timestamp: new Date(0),
            });
            controller.enqueue({
              type: 'tool-call',
              toolCallId: 'tc-abort-reject-1',
              toolName: 'needsApproval',
              input: JSON.stringify({ value: 'v1' }),
            });
            controller.enqueue({
              type: 'finish',
              finishReason: 'tool-calls',
              usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
            });
            controller.close();
          },
        }),
        rawCall: { rawPrompt: null, rawSettings: {} },
      }),
    });
    const memoryInstance = new MockMemory({ storage, options: { lastMessages: false } });
    const parkedAgent = createDurableAgent({
      agent: new Agent({
        id: 'abort-ack-reject-parked-agent',
        name: 'Abort Ack Reject Parked Agent',
        instructions: 'Test',
        model: parkedModel as LanguageModelV2,
        tools: { needsApproval: approveTool },
        memory: memoryInstance,
      }),
      pubsub,
    });

    let atPrepInstructions!: () => void;
    const enteredPrepInstructions = new Promise<void>(resolve => {
      atPrepInstructions = resolve;
    });
    let releasePrepInstructions!: () => void;
    const prepInstructionsGate = new Promise<void>(resolve => {
      releasePrepInstructions = resolve;
    });
    const preparingAgent = createDurableAgent({
      agent: new Agent({
        id: 'abort-ack-reject-preparing-agent',
        name: 'Abort Ack Reject Preparing Agent',
        instructions: async () => {
          atPrepInstructions();
          await prepInstructionsGate;
          return 'Test';
        },
        model: parkedModel as LanguageModelV2,
        memory: memoryInstance,
      }),
      pubsub,
    });
    const mastra = new Mastra({
      storage,
      pubsub,
      agents: { parkedAgent, preparingAgent },
      logger: false,
    });
    cleanups.push(() => mastra.shutdown());

    let rejectedAbortPublishCount = 0;
    const origPublish = pubsub.publish.bind(pubsub);
    const publishSpy = vi.spyOn(pubsub, 'publish').mockImplementation(async (topic, event, options) => {
      if (topic.startsWith('agent.control.') && event?.type === AgentControlEventTypes.ABORT_REQUEST) {
        rejectedAbortPublishCount += 1;
        throw new Error('control topic publish failed');
      }
      return origPublish(topic, event, options);
    });
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on('unhandledRejection', onUnhandled);
    try {
      // 1. Parked threaded DurableAgent run (`held === true`, `wasParked === true`, bound):
      // `notifyBestEffortBoundRemoteAbort` invokes `DurableAgent.requestBoundRemoteAbort`,
      // which rethrows on publish failure; the detached call must catch it cleanly.
      const parkedRun = await parkedAgent.stream('Go', {
        memory: {
          resource: 'abort-reject-res',
          thread: `abort-reject-parked-${crypto.randomUUID()}`,
        },
      });
      cleanups.push(async () => parkedRun.cleanup());
      let sawApproval = false;
      for await (const chunk of parkedRun.fullStream) {
        if (chunk.type === 'tool-call-approval') {
          sawApproval = true;
          break;
        }
      }
      expect(sawApproval).toBe(true);
      const workflowsStore = await storage.getStore('workflows');
      await vi.waitFor(async () => {
        const stored = await workflowsStore?.getWorkflowRunById({
          runId: parkedRun.runId,
          workflowName: DurableStepIds.AGENTIC_LOOP,
        });
        const status =
          stored && typeof stored.snapshot === 'object' && stored.snapshot
            ? (stored.snapshot as { status?: string }).status
            : undefined;
        expect(status).toBe('suspended');
        expect(agentThreadStreamRuntime.isRunParked(parkedRun.runId, parkedAgent.getPubSub())).toBe(true);
      });

      await expect(parkedAgent.__abortRunAcknowledged(parkedRun.runId)).resolves.toBe(true);
      await new Promise(resolve => setTimeout(resolve, 25));
      expect(rejectedAbortPublishCount).toBe(1);
      expect(unhandled).toHaveLength(0);
      const storedParked = await workflowsStore?.getWorkflowRunById({
        runId: parkedRun.runId,
        workflowName: DurableStepIds.AGENTIC_LOOP,
      });
      const storedStatus =
        storedParked && typeof storedParked.snapshot === 'object' && storedParked.snapshot
          ? (storedParked.snapshot as { status?: string }).status
          : undefined;
      expect(storedStatus).toBe('canceled');

      // 2. Preparing threaded DurableAgent run on a storage-backed Mastra instance (`held === true`,
      // `wasParked === false`, bindingless): must fail closed on bare-runId ABORT_REQUEST publication
      // so a remote unbound replacement reusing the runId cannot be aborted before storage validation.
      const prepRunId = `abort-reject-prep-${crypto.randomUUID()}`;
      const prepPromise = preparingAgent.stream('Go', {
        runId: prepRunId,
        memory: {
          resource: 'abort-reject-res',
          thread: `abort-reject-prep-thread-${crypto.randomUUID()}`,
        },
      });
      prepPromise.catch(() => {});
      await enteredPrepInstructions;

      await expect(preparingAgent.__abortRunAcknowledged(prepRunId)).resolves.toBe(true);
      releasePrepInstructions();
      await prepPromise.then(res => res.cleanup()).catch(() => {});
      await new Promise(resolve => setTimeout(resolve, 25));
      expect(rejectedAbortPublishCount).toBe(1);
      expect(unhandled).toHaveLength(0);

      // 3. Preparing threaded DurableAgent run WITHOUT storage (`held === true`, `wasParked === false`,
      // bindingless): uses the bindingless control-topic fallback with rejection handling rather than
      // invoking `DurableAgent.requestBoundRemoteAbort(runId, undefined)` or leaking an unhandled rejection.
      let atNoStoragePrep!: () => void;
      const enteredNoStoragePrep = new Promise<void>(resolve => {
        atNoStoragePrep = resolve;
      });
      let releaseNoStoragePrep!: () => void;
      const noStoragePrepGate = new Promise<void>(resolve => {
        releaseNoStoragePrep = resolve;
      });
      const preparingAgentNoStorage = createDurableAgent({
        agent: new Agent({
          id: 'abort-ack-reject-preparing-nostorage',
          name: 'Abort Ack Reject Preparing NoStorage',
          instructions: async () => {
            atNoStoragePrep();
            await noStoragePrepGate;
            return 'Test';
          },
          model: parkedModel as LanguageModelV2,
          memory: memoryInstance,
        }),
        pubsub,
      });
      try {
        const noStorageRunId = `abort-reject-prep-nostorage-${crypto.randomUUID()}`;
        const noStoragePromise = preparingAgentNoStorage.stream('Go', {
          runId: noStorageRunId,
          memory: {
            resource: 'abort-reject-res',
            thread: `abort-reject-prep-nostorage-thread-${crypto.randomUUID()}`,
          },
        });
        noStoragePromise.catch(() => {});
        await enteredNoStoragePrep;

        await expect(preparingAgentNoStorage.__abortRunAcknowledged(noStorageRunId)).resolves.toBe(true);
        releaseNoStoragePrep();
        await noStoragePromise.then(res => res.cleanup()).catch(() => {});
        await new Promise(resolve => setTimeout(resolve, 25));
        expect(rejectedAbortPublishCount).toBe(2);
        expect(unhandled).toHaveLength(0);
      } finally {
        releaseNoStoragePrep();
      }
    } finally {
      releasePrepInstructions();
      process.off('unhandledRejection', onUnhandled);
      publishSpy.mockRestore();
    }
  });
});
