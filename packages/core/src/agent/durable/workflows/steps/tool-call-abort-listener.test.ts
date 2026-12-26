/**
 * Durable tool-call: the step subscribes to cross-process abort requests, and retries the
 * subscription when an earlier step in the run failed to subscribe.
 */

import { afterEach, describe, expect, it, vi } from 'vitest';
import { BackgroundTaskManager } from '../../../../background-tasks/manager';
import { EventEmitterPubSub } from '../../../../events/event-emitter';
import { MastraTimeoutError } from '../../../../loop/timeout';
import { Mastra } from '../../../../mastra';
import { MockStore } from '../../../../storage';
import { PUBSUB_SYMBOL } from '../../../../workflows/constants';
import { MessageList } from '../../../message-list';
import { ensureRemoteAbortListener, publishAbortRequest, RUN_DEADLINE_KEY } from '../../abort-transport';
import { globalRunRegistry } from '../../run-registry';
import type { RunRegistryEntry } from '../../types';
import { createDurableToolCallStep } from './tool-call';

vi.mock('../../stream-adapter', () => ({
  emitChunkEvent: vi.fn().mockResolvedValue(undefined),
  emitSuspendedEvent: vi.fn().mockResolvedValue(undefined),
}));

const RUN_ID = 'run-tool-call-abort-listener';

afterEach(() => {
  globalRunRegistry.delete(RUN_ID);
});

describe('durable tool-call remote abort listener', () => {
  it('retries the subscription when an earlier step failed to subscribe', async () => {
    const pubsub = new EventEmitterPubSub();
    const started = Promise.withResolvers<void>();
    let toolSignal: AbortSignal | undefined;
    const entry = {
      tools: {
        wait: {
          id: 'wait',
          execute: async (_args: unknown, { abortSignal }: { abortSignal?: AbortSignal }) => {
            toolSignal = abortSignal;
            started.resolve();
            await new Promise<void>(resolve => {
              if (abortSignal?.aborted) return resolve();
              abortSignal?.addEventListener('abort', () => resolve(), { once: true });
              setTimeout(resolve, 2000);
            });
            return 'done';
          },
        },
      },
      model: {},
      saveQueueManager: {},
      outputProcessors: [],
      processorStates: new Map(),
    } as unknown as RunRegistryEntry;
    globalRunRegistry.set(RUN_ID, entry);

    // An earlier step's subscribe failed: the entry has a controller but no listener.
    const subscribe = pubsub.subscribe.bind(pubsub);
    const failing = vi.spyOn(pubsub, 'subscribe').mockRejectedValueOnce(new Error('pubsub down'));
    await expect(ensureRemoteAbortListener(pubsub, RUN_ID)).rejects.toThrow('pubsub down');
    expect(entry.abortSignal).toBeDefined();
    expect(entry.remoteAbortListener).toBeUndefined();
    failing.mockImplementation(subscribe);

    try {
      const step = createDurableToolCallStep();
      const running = (step as any).execute({
        inputData: { toolCallId: 'call-wait', toolName: 'wait', args: {} },
        mastra: { getLogger: () => undefined, listTools: () => ({}) },
        suspend: vi.fn(),
        resumeData: undefined,
        requestContext: new Map(),
        getState: async () => ({}),
        getInitData: () => ({
          runId: RUN_ID,
          agentId: 'waiter',
          options: { requireToolApproval: false },
          state: { threadId: 'thread-1', resourceId: 'user-1', memoryConfig: undefined, threadExists: false },
        }),
        [PUBSUB_SYMBOL]: pubsub,
      });
      await started.promise;
      await publishAbortRequest(pubsub, RUN_ID);
      await vi.waitFor(() => expect(toolSignal?.aborted).toBe(true), { timeout: 1000 });
      await running.catch(() => {});
    } finally {
      await pubsub.close();
    }
  });

  it('marks a call whose toModelOutput throws after the deadline stopped it', async () => {
    const controller = new AbortController();
    const entry = {
      tools: {
        wait: {
          id: 'wait',
          execute: async (_args: unknown, { abortSignal }: { abortSignal?: AbortSignal }) => {
            // The deadline lands while the tool is still running; it resolves anyway.
            controller.abort(new MastraTimeoutError({ timeoutType: 'total', timeoutMs: 100 }));
            expect(abortSignal?.aborted).toBe(true);
            return 'done';
          },
          toModelOutput: () => {
            throw new Error('tool output mapping failed');
          },
        },
      },
      model: {},
      saveQueueManager: {},
      outputProcessors: [],
      processorStates: new Map(),
      abortController: controller,
      abortSignal: controller.signal,
    } as unknown as RunRegistryEntry;
    globalRunRegistry.set(RUN_ID, entry);

    const step = createDurableToolCallStep();
    const output = await (step as any).execute({
      inputData: { toolCallId: 'call-wait', toolName: 'wait', args: {} },
      mastra: { getLogger: () => undefined, listTools: () => ({}) },
      suspend: vi.fn(),
      resumeData: undefined,
      requestContext: new Map(),
      getState: async () => ({}),
      getInitData: () => ({
        runId: RUN_ID,
        agentId: 'waiter',
        options: { requireToolApproval: false },
        state: { threadId: 'thread-1', resourceId: 'user-1', memoryConfig: undefined, threadExists: false },
      }),
    });

    expect(output.mappingError?.message).toBe('tool output mapping failed');
    expect(output.deadlineTimeout).toEqual({ timeoutType: 'total', timeoutMs: 100 });
  });

  describe.each(['foreground', 'background'])('%s dispatch after a run stops', mode => {
    it.each(['deadline', 'abort', 'running', 'deadline-during', 'abort-during', 'failure'])(
      'preserves tool outcomes before and during execution (%s)',
      async stop => {
        const pubsub = new EventEmitterPubSub();
        const mastra = new Mastra({ logger: false, storage: new MockStore() });
        const manager = new BackgroundTaskManager({ enabled: true });
        await mastra.startWorkers();
        manager.__registerMastra(mastra);
        await manager.init(pubsub);
        const controller = new AbortController();
        if (stop === 'abort') controller.abort(new Error('Aborted'));
        const execute = vi.fn(async () => {
          if (stop === 'failure') throw new Error('background execution failed');
          if (stop === 'deadline-during') {
            controller.abort(new MastraTimeoutError({ timeoutType: 'total', timeoutMs: 100 }));
          } else if (stop === 'abort-during') {
            controller.abort(new Error('Aborted'));
          }
          return 'done';
        });
        const entry = {
          tools: {
            wait: {
              id: 'wait',
              execute,
              backgroundConfig: { enabled: mode === 'background', defaultDisposition: 'awaited' },
            },
          },
          model: {},
          outputProcessors: [],
          processorStates: new Map(),
          messageList: new MessageList({ threadId: 'thread-1', resourceId: 'user-1' }),
          abortController: controller,
          abortSignal: controller.signal,
          backgroundTaskManager: manager,
        } as unknown as RunRegistryEntry;
        globalRunRegistry.set(RUN_ID, entry);
        // Exercise the carried-deadline boundary, not a manually pre-aborted timeout signal.
        const requestContext = new Map([
          [RUN_DEADLINE_KEY, { at: Date.now() + (stop === 'deadline' ? -5000 : 60000), timeoutMs: 100 }],
        ]);
        try {
          const output = await (createDurableToolCallStep() as any)
            .execute({
              inputData: { toolCallId: 'call-wait', toolName: 'wait', args: {} },
              mastra,
              suspend: vi.fn(),
              requestContext,
              getInitData: () => ({
                runId: RUN_ID,
                agentId: 'waiter',
                options: { requireToolApproval: false },
                state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: false },
              }),
              getState: async () => ({}),
              [PUBSUB_SYMBOL]: pubsub,
            })
            .catch((error: unknown) => error);
          const { tasks } = await manager.listTasks({});
          if (stop === 'running') {
            expect(output).not.toBeInstanceOf(Error);
            expect(output.result).toBe('done');
            expect(output.aborted).not.toBe(true);
            expect(output.deadlineTimeout).toBeUndefined();
            expect(execute).toHaveBeenCalledTimes(1);
            if (mode === 'background') {
              expect(tasks).toHaveLength(1);
              expect(tasks[0]?.status).toBe('completed');
            } else {
              expect(tasks).toHaveLength(0);
            }
          } else if (stop === 'failure') {
            expect(execute).toHaveBeenCalledTimes(1);
            if (mode === 'background') {
              expect(output).toBeInstanceOf(Error);
              expect(output.message).toBe('background execution failed');
            } else {
              expect(output.error?.message).toContain('background execution failed');
            }
          } else {
            const started = stop.endsWith('-during');
            expect(execute).toHaveBeenCalledTimes(started ? 1 : 0);
            expect(tasks).toHaveLength(started && mode === 'background' ? 1 : 0);
            expect(output).not.toBeInstanceOf(Error);
            if (!started || mode === 'background') expect(output.aborted).toBe(true);
            if (stop.startsWith('deadline')) {
              expect(output.deadlineTimeout).toEqual({ timeoutType: 'total', timeoutMs: 100 });
            } else {
              expect(output.runAborted).toBe(true);
            }
          }
        } finally {
          globalRunRegistry.delete(RUN_ID);
          await manager.shutdown();
          await pubsub.close();
          await mastra.stopWorkers();
        }
      },
    );
  });

  describe('approval cancellation race windows', () => {
    it('returns serialized abort flags when cancelled during a rejecting beforeApproval hook', async () => {
      const pubsub = new EventEmitterPubSub();
      const abortController = new AbortController();
      const entry = {
        runtimeBindingId: 'binding-approval-abort',
        abortController,
        abortSignal: abortController.signal,
        tools: {
          gated: {
            id: 'gated',
            requireApproval: true,
            beforeApproval: async () => {
              abortController.abort(new Error('cancelled during beforeApproval'));
              return { action: 'reject', output: { rejected: true } };
            },
            execute: vi.fn(),
          },
        },
        model: {},
        saveQueueManager: {},
        outputProcessors: [],
        processorStates: new Map(),
      } as unknown as RunRegistryEntry;
      globalRunRegistry.set(RUN_ID, entry);

      try {
        const step = createDurableToolCallStep();
        const suspend = vi.fn();
        const output = await (step as any).execute({
          inputData: { toolCallId: 'call-before-approval', toolName: 'gated', args: {} },
          suspend,
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-approval-abort',
            agentId: 'agent-1',
            options: { requireToolApproval: true },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(suspend).not.toHaveBeenCalled();
        expect(output.aborted).toBe(true);
        expect(output.runAborted).toBe(true);
      } finally {
        globalRunRegistry.delete(RUN_ID);
        await pubsub.close();
      }
    });

    it('reconciles persisted pending approval metadata and does not suspend when cancelled during approval flush', async () => {
      const pubsub = new EventEmitterPubSub();
      const abortController = new AbortController();
      const messageList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
      messageList.add(
        {
          id: 'assistant-msg-approval',
          role: 'assistant',
          createdAt: new Date(),
          content: {
            format: 2,
            parts: [
              {
                type: 'tool-invocation',
                toolInvocation: { state: 'call', toolCallId: 'call-flush-abort', toolName: 'gatedFlush', args: {} },
              },
            ],
          },
        },
        'response',
      );
      const flushedSnapshots: Array<Record<string, any> | undefined> = [];
      let flushCount = 0;
      const saveQueueManager = {
        flushMessages: vi.fn(async (list: MessageList) => {
          flushCount += 1;
          const msg = list.get.all.db().find(m => m.id === 'assistant-msg-approval');
          flushedSnapshots.push(structuredClone(msg?.content?.metadata as Record<string, any> | undefined));
          // Cancel the run while the pre-suspension flush is settling:
          if (flushCount === 1) {
            abortController.abort(new Error('cancelled during approval flush'));
          }
        }),
      };
      const entry = {
        runtimeBindingId: 'binding-flush-abort',
        abortController,
        abortSignal: abortController.signal,
        messageList,
        saveQueueManager,
        tools: {
          gatedFlush: {
            id: 'gatedFlush',
            requireApproval: true,
            execute: vi.fn(),
          },
        },
        model: {},
        outputProcessors: [],
        processorStates: new Map(),
      } as unknown as RunRegistryEntry;
      globalRunRegistry.set(RUN_ID, entry);

      try {
        const step = createDurableToolCallStep();
        const suspend = vi.fn();
        const output = await (step as any).execute({
          inputData: { toolCallId: 'call-flush-abort', toolName: 'gatedFlush', args: {} },
          suspend,
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-flush-abort',
            agentId: 'agent-1',
            options: { requireToolApproval: true },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(suspend).not.toHaveBeenCalled();
        expect(output.aborted).toBe(true);
        expect(output.runAborted).toBe(true);
        // First flush wrote pendingToolApprovals; reconciliation flush cleared it!
        expect(flushCount).toBe(2);
        expect(flushedSnapshots[0]?.pendingToolApprovals?.['call-flush-abort']).toBeDefined();
        expect(flushedSnapshots[1]?.pendingToolApprovals).toBeUndefined();
      } finally {
        globalRunRegistry.delete(RUN_ID);
        await pubsub.close();
      }
    });

    it('identity-scoped approval reconciliation preserves another run’s reused toolCallId metadata', async () => {
      const pubsub = new EventEmitterPubSub();
      const abortController = new AbortController();
      const sharedToolCallId = 'call-reused-id';
      const messageList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
      // Earlier run's persisted assistant message using the SAME toolCallId:
      messageList.add(
        {
          id: 'assistant-msg-earlier-run',
          role: 'assistant',
          createdAt: new Date(Date.now() - 10_000),
          content: {
            format: 2,
            parts: [
              {
                type: 'tool-invocation',
                toolInvocation: { state: 'call', toolCallId: sharedToolCallId, toolName: 'gatedReused', args: {} },
              },
            ],
            metadata: {
              pendingToolApprovals: {
                [sharedToolCallId]: {
                  version: 1,
                  originRunId: 'earlier-run-id',
                  runId: 'earlier-run-id',
                  toolCallId: sharedToolCallId,
                  toolName: 'gatedReused',
                  type: 'approval',
                  identityDigest: 'earlier-digest',
                },
              },
            },
          },
        },
        'memory',
      );
      // Separate turns with a user message so MessageList keeps both assistant messages distinct.
      messageList.add(
        {
          id: 'user-msg-turn-2',
          role: 'user',
          createdAt: new Date(Date.now() - 5_000),
          content: { format: 2, parts: [{ type: 'text', text: 'next turn' }] },
        },
        'memory',
      );
      // Current run's new assistant message reusing the same toolCallId:
      messageList.add(
        {
          id: 'assistant-msg-current-run',
          role: 'assistant',
          createdAt: new Date(),
          content: {
            format: 2,
            parts: [
              {
                type: 'tool-invocation',
                toolInvocation: { state: 'call', toolCallId: sharedToolCallId, toolName: 'gatedReused', args: {} },
              },
            ],
          },
        },
        'response',
      );

      let flushCount = 0;
      const saveQueueManager = {
        flushMessages: vi.fn(async () => {
          flushCount += 1;
          if (flushCount === 1) {
            abortController.abort(new Error('cancelled during reused-id approval flush'));
          }
        }),
      };
      globalRunRegistry.set(RUN_ID, {
        runtimeBindingId: 'binding-reused-id',
        abortController,
        abortSignal: abortController.signal,
        messageList,
        saveQueueManager,
        tools: { gatedReused: { id: 'gatedReused', requireApproval: true, execute: vi.fn() } },
        model: {},
        outputProcessors: [],
        processorStates: new Map(),
      } as unknown as RunRegistryEntry);

      try {
        const step = createDurableToolCallStep();
        const suspend = vi.fn();
        const output = await (step as any).execute({
          inputData: { toolCallId: sharedToolCallId, toolName: 'gatedReused', args: {} },
          suspend,
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-reused-id',
            agentId: 'agent-1',
            options: { requireToolApproval: true },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(suspend).not.toHaveBeenCalled();
        expect(output.aborted).toBe(true);
        expect(output.runAborted).toBe(true);
        const earlierMsg = messageList.get.all.db().find(m => m.id === 'assistant-msg-earlier-run');
        const currentMsg = messageList.get.all.db().find(m => m.id === 'assistant-msg-current-run');
        // Earlier run's approval MUST survive untouched; current run's approval MUST be removed.
        expect((earlierMsg?.content?.metadata as any)?.pendingToolApprovals?.[sharedToolCallId]?.originRunId).toBe(
          'earlier-run-id',
        );
        expect((currentMsg?.content?.metadata as any)?.pendingToolApprovals).toBeUndefined();
      } finally {
        globalRunRegistry.delete(RUN_ID);
        await pubsub.close();
      }
    });

    it('reconciles in-execution requireToolApproval metadata and does not suspend when cancelled during flush', async () => {
      const pubsub = new EventEmitterPubSub();
      const abortController = new AbortController();
      const messageList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
      messageList.add(
        {
          id: 'assistant-msg-in-exec-approval',
          role: 'assistant',
          createdAt: new Date(),
          content: {
            format: 2,
            parts: [
              {
                type: 'tool-invocation',
                toolInvocation: { state: 'call', toolCallId: 'call-in-exec', toolName: 'inExecApproval', args: {} },
              },
            ],
          },
        },
        'response',
      );
      let flushCount = 0;
      const flushedSnapshots: Array<Record<string, any> | undefined> = [];
      const saveQueueManager = {
        flushMessages: vi.fn(async (list: MessageList) => {
          flushCount += 1;
          const msg = list.get.all.db().find(m => m.id === 'assistant-msg-in-exec-approval');
          flushedSnapshots.push(structuredClone(msg?.content?.metadata as Record<string, any> | undefined));
          if (flushCount === 1) {
            abortController.abort(new Error('cancelled during in-exec approval flush'));
          }
        }),
      };
      globalRunRegistry.set(RUN_ID, {
        runtimeBindingId: 'binding-in-exec-abort',
        abortController,
        abortSignal: abortController.signal,
        messageList,
        saveQueueManager,
        tools: {
          inExecApproval: {
            id: 'inExecApproval',
            execute: async (_args: unknown, ctx: any) => {
              return await ctx.suspend({ reason: 'need confirm' }, { requireToolApproval: true });
            },
          },
        },
        model: {},
        outputProcessors: [],
        processorStates: new Map(),
      } as unknown as RunRegistryEntry);

      try {
        const step = createDurableToolCallStep();
        const suspend = vi.fn();
        const output = await (step as any).execute({
          inputData: { toolCallId: 'call-in-exec', toolName: 'inExecApproval', args: {} },
          suspend,
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-in-exec-abort',
            agentId: 'agent-1',
            options: { requireToolApproval: false },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(suspend).not.toHaveBeenCalled();
        expect(output.aborted).toBe(true);
        expect(output.runAborted).toBe(true);
        expect(flushCount).toBe(2);
        expect(flushedSnapshots[0]?.pendingToolApprovals?.['call-in-exec']).toBeDefined();
        expect(flushedSnapshots[1]?.pendingToolApprovals).toBeUndefined();
      } finally {
        globalRunRegistry.delete(RUN_ID);
        await pubsub.close();
      }
    });

    it('serializes runAborted on policy-denied and processor-tripwire returns when cancelled in flight', async () => {
      const pubsub = new EventEmitterPubSub();
      const abortController = new AbortController();
      const { TripWire } = await import('../../../trip-wire');
      const tripwireMsgList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
      tripwireMsgList.add(
        {
          id: 'assistant-msg-tripwire',
          role: 'assistant',
          createdAt: new Date(),
          content: {
            format: 2,
            parts: [
              {
                type: 'tool-invocation',
                toolInvocation: { state: 'call', toolCallId: 'call-tripwire-abort', toolName: 'blockedTool', args: {} },
              },
            ],
          },
        },
        'response',
      );
      globalRunRegistry.set(RUN_ID, {
        runtimeBindingId: 'binding-tripwire-abort',
        abortController,
        abortSignal: abortController.signal,
        messageList: tripwireMsgList,
        tools: {
          blockedTool: {
            id: 'blockedTool',
            execute: async () => ({ value: 'ok' }),
          },
        },
        model: {},
        saveQueueManager: {},
        outputProcessors: [
          {
            id: 'abort-then-tripwire',
            processToolResult: async () => {
              abortController.abort(new Error('cancelled during processToolResult'));
              throw new TripWire('blocked by processor');
            },
          },
        ],
        processorStates: new Map(),
      } as unknown as RunRegistryEntry);

      try {
        const step = createDurableToolCallStep();
        const output = await (step as any).execute({
          inputData: { toolCallId: 'call-tripwire-abort', toolName: 'blockedTool', args: {} },
          suspend: vi.fn(),
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-tripwire-abort',
            agentId: 'agent-1',
            options: { requireToolApproval: false },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(output.resultBlocked).toBe(true);
        expect(output.tripwire?.reason).toBe('blocked by processor');
        expect(output.runAborted).toBe(true);

        // Policy-denied resume: cancelling while removing prior approval metadata MUST still
        // serialize `runAborted: true` while preserving `disposition: 'denied'`.
        const denyAbortController = new AbortController();
        const denyMsgList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
        denyMsgList.add(
          {
            id: 'assistant-msg-deny-resume',
            role: 'assistant',
            createdAt: new Date(),
            content: {
              format: 2,
              parts: [
                {
                  type: 'tool-invocation',
                  toolInvocation: { state: 'call', toolCallId: 'call-deny-abort', toolName: 'deniedTool', args: {} },
                },
              ],
            },
          },
          'response',
        );
        const { TOOL_PERMISSION_POLICY_KEY } = await import('../../../tool-permission-prefilter');
        let denyFlushCount = 0;
        globalRunRegistry.set(RUN_ID, {
          runtimeBindingId: 'binding-deny-abort',
          abortController: denyAbortController,
          abortSignal: denyAbortController.signal,
          messageList: denyMsgList,
          saveQueueManager: {
            flushMessages: vi.fn(async () => {
              denyFlushCount += 1;
              if (denyFlushCount === 2) {
                denyAbortController.abort(new Error('cancelled during denied resume metadata removal'));
              }
            }),
          },
          tools: { deniedTool: { id: 'deniedTool', requireApproval: true, execute: vi.fn() } },
          model: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry);
        let capturedSuspendPayload: any;
        await (step as any).execute({
          inputData: { toolCallId: 'call-deny-abort', toolName: 'deniedTool', args: {} },
          suspend: vi.fn(payload => {
            capturedSuspendPayload = payload;
          }),
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-deny-abort',
            agentId: 'agent-1',
            options: { requireToolApproval: true },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({ messageListState: denyMsgList.serialize() }),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(capturedSuspendPayload).toBeDefined();
        const denyReqCtx = new Map<string, unknown>([[TOOL_PERMISSION_POLICY_KEY, () => 'deny']]);
        const denyOut = await (step as any).execute({
          inputData: { toolCallId: 'call-deny-abort', toolName: 'deniedTool', args: {} },
          suspend: vi.fn(),
          resumeData: { approved: true, toolCallId: 'call-deny-abort' },
          suspendData: capturedSuspendPayload,
          requestContext: denyReqCtx,
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-deny-abort',
            agentId: 'agent-1',
            options: { requireToolApproval: true },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({ messageListState: denyMsgList.serialize() }),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(denyOut.disposition).toBe('denied');
        expect(denyOut.runAborted).toBe(true);
      } finally {
        globalRunRegistry.delete(RUN_ID);
        await pubsub.close();
      }
    });
  });
});
