/**
 * Durable tool-call: the step subscribes to cross-process abort requests, and retries the
 * subscription when an earlier step in the run failed to subscribe.
 */

import { afterEach, describe, expect, it, vi } from 'vitest';
import { BackgroundTaskManager } from '../../../../background-tasks/manager';
import {
  suspendEnvelope,
  suspendedToolRunIdFromSuspendData,
  toolSuspendPayload,
} from '../../../../background-tasks/workflow-id';
import { EventEmitterPubSub } from '../../../../events/event-emitter';
import { readToolResultFromMessageList } from '../../../../loop/shared/read-tool-result';
import { applyBackgroundToolResult } from '../../../../loop/shared/steps/background-task-result-core';
import { commitToolResult } from '../../../../loop/shared/steps/tool-result-commit-core';
import { MastraTimeoutError } from '../../../../loop/timeout';
import { persistDeniedApproval } from '../../../../loop/workflows/agentic-execution/persist-denied-approval';
import { Mastra } from '../../../../mastra';
import { RequestContext } from '../../../../request-context';
import { MockStore } from '../../../../storage';
import { RunFenceConflictError } from '../../../../storage/run-fencing';
import { createTool } from '../../../../tools/tool';
import { makeCoreTool } from '../../../../utils';
import { PUBSUB_SYMBOL } from '../../../../workflows/constants';
import { Agent } from '../../../agent';
import { MessageList } from '../../../message-list';
import { createToolCallIdentityDigest } from '../../../tool-call-identity';
import { ensureRemoteAbortListener, publishAbortRequest, RUN_DEADLINE_KEY } from '../../abort-transport';
import { globalRunRegistry } from '../../run-registry';
import { emitChunkEvent } from '../../stream-adapter';
import type { RunRegistryEntry } from '../../types';
import { createDurableLLMMappingStep } from './llm-mapping';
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

    it('settles in-execution suspend abort cleanly even when toolAbortSignal was initially absent, retaining flushed data parts and removing orphaned pendingSuspensionEvents', async () => {
      const pubsub = new EventEmitterPubSub();
      const abortController = new AbortController();
      const messageList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
      messageList.add(
        {
          id: 'assistant-msg-stale-sig',
          role: 'assistant',
          createdAt: new Date(),
          content: {
            format: 2,
            parts: [
              {
                type: 'tool-invocation',
                toolInvocation: { state: 'call', toolCallId: 'call-stale-sig', toolName: 'lateAbortSuspend', args: {} },
              },
            ],
          },
        },
        'response',
      );
      const pendingSuspensionEvents: Array<() => Promise<void>> = [];
      let queuedBeforeAbort = 0;
      const origPush = pendingSuspensionEvents.push.bind(pendingSuspensionEvents);
      pendingSuspensionEvents.push = (...items: Array<() => Promise<void>>) => {
        const len = origPush(...items);
        queuedBeforeAbort += items.length;
        // Abort RIGHT AFTER the first suspension event closure is queued into pendingSuspensionEvents,
        // so `dropQueuedPendingSuspensionEvents()` must actively splice it back out.
        if (queuedBeforeAbort === 1) {
          (entry as any).abortController = abortController;
          (entry as any).abortSignal = abortController.signal;
          abortController.abort(new Error('late live abort after queuing suspension callback'));
        }
        return len;
      };
      const entry = {
        runtimeBindingId: 'binding-stale-sig',
        // No abortSignal at step start so captured `toolAbortSignal` is undefined; armed mid-step!
        messageList,
        pendingSuspensionEvents,
        saveQueueManager: {
          flushMessages: vi.fn(async () => {}),
        },
        tools: {
          lateAbortSuspend: {
            id: 'lateAbortSuspend',
            execute: async (_args: unknown, ctx: any) => {
              await ctx.outputWriter?.({ type: 'data-progress', data: { step: 'before-suspend' } });
              return await ctx.suspend({ reason: 'need confirm' }, { requireToolApproval: true });
            },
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
          inputData: { toolCallId: 'call-stale-sig', toolName: 'lateAbortSuspend', args: {} },
          suspend,
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-stale-sig',
            agentId: 'agent-1',
            options: { requireToolApproval: false },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(suspend).not.toHaveBeenCalled();
        expect(queuedBeforeAbort).toBeGreaterThan(0);
        expect(output.error).toBeUndefined();
        expect(output.aborted).toBe(true);
        expect(output.runAborted).toBe(true);
        // Retained flushed non-transient data-* part must survive cancellation after successful flush.
        expect(output.processorDataParts).toEqual([
          expect.objectContaining({ type: 'data-progress', data: { step: 'before-suspend' } }),
        ]);
        expect(pendingSuspensionEvents).toHaveLength(0);
      } finally {
        globalRunRegistry.delete(RUN_ID);
        await pubsub.close();
      }
    });

    it('observes cancellation during live awaited background ctx.suspend() without parking workflow', async () => {
      const pubsub = new EventEmitterPubSub();
      const abortController = new AbortController();
      const mastra = new Mastra({ logger: false, storage: new MockStore() });
      const manager = new BackgroundTaskManager({ enabled: true });
      await mastra.startWorkers();
      manager.__registerMastra(mastra);
      await manager.init(pubsub);

      const messageList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
      messageList.add(
        {
          id: 'msg-live-bg-susp',
          role: 'assistant',
          createdAt: new Date(),
          content: {
            format: 2,
            parts: [
              {
                type: 'tool-invocation',
                toolInvocation: { state: 'call', toolCallId: 'call-live-bg-susp', toolName: 'liveBgSusp', args: {} },
              },
            ],
          },
        },
        'response',
      );
      let sawSuspendMetadata = false;
      let executeCount = 0;
      const entry = {
        runtimeBindingId: 'binding-live-bg-susp',
        messageList,
        backgroundTaskManager: manager,
        backgroundTasksConfig: { enabled: true },
        saveQueueManager: {
          flushMessages: vi.fn(async () => {
            const msg = messageList.get.all.db().find(m => m.id === 'msg-live-bg-susp');
            // Trigger cancellation ONLY during the suspension flush (not the initial onExecution flush):
            if (!sawSuspendMetadata && (msg?.content.metadata as any)?.suspendedTools?.['call-live-bg-susp']) {
              sawSuspendMetadata = true;
              (entry as any).abortController = abortController;
              (entry as any).abortSignal = abortController.signal;
              abortController.abort(new Error('cancelled during live awaited bg suspend'));
            }
          }),
        },
        tools: {
          liveBgSusp: makeCoreTool(
            createTool({
              id: 'liveBgSusp',
              description: 'Awaited background tool that suspends during execution',
              execute: async (_args: unknown, ctx: any) => {
                executeCount += 1;
                return await ctx.agent.suspend({ reason: 'live-awaited-pause' });
              },
            }),
            {
              name: 'liveBgSusp',
              model: undefined,
            },
          ),
        },
        model: {},
        outputProcessors: [],
        processorStates: new Map(),
      } as unknown as RunRegistryEntry;
      (entry.tools as any).liveBgSusp.backgroundConfig = {
        enabled: true,
        defaultDisposition: 'awaited',
        maxRetries: 2,
      };
      globalRunRegistry.set(RUN_ID, entry, mastra);

      try {
        const step = createDurableToolCallStep();
        const suspend = vi.fn();
        const output = await (step as any).execute({
          inputData: { toolCallId: 'call-live-bg-susp', toolName: 'liveBgSusp', args: {} },
          suspend,
          mastra,
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-live-bg-susp',
            agentId: 'agent-1',
            options: { requireToolApproval: false },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(sawSuspendMetadata).toBe(true);
        // Awaited cancellation during suspend must be non-retryable even with maxRetries: 2.
        expect(executeCount).toBe(1);
        expect(suspend).not.toHaveBeenCalled();
        expect(output.error).toBeUndefined();
        expect(output.aborted).toBe(true);
        expect(output.runAborted).toBe(true);
        // Written suspension metadata was rolled back on abort.
        const msg = messageList.get.all.db().find(m => m.id === 'msg-live-bg-susp');
        expect((msg?.content.metadata as any)?.suspendedTools).toBeUndefined();
      } finally {
        globalRunRegistry.delete(RUN_ID, mastra);
        await manager.shutdown();
        await pubsub.close();
        await mastra.stopWorkers();
      }
    });

    it('retains non-transient processorDataParts when cancellation settles while pre-suspension flush is still in flight', async () => {
      const pubsub = new EventEmitterPubSub();
      const abortController = new AbortController();
      const messageList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
      messageList.add(
        {
          id: 'msg-slow-flush',
          role: 'assistant',
          createdAt: new Date(),
          content: {
            format: 2,
            parts: [
              {
                type: 'tool-invocation',
                toolInvocation: { state: 'call', toolCallId: 'call-slow-flush', toolName: 'slowFlushTool', args: {} },
              },
            ],
          },
        },
        'response',
      );
      const releaseFlush = Promise.withResolvers<void>();
      globalRunRegistry.set(RUN_ID, {
        runtimeBindingId: 'binding-slow-flush',
        abortController,
        abortSignal: abortController.signal,
        messageList,
        saveQueueManager: {
          flushMessages: vi.fn(async () => {
            // Abort immediately while storage flush remains stalled beyond execute-tool-core's 250ms grace.
            abortController.abort(new Error('cancelled during stalled pre-suspension flush'));
            await releaseFlush.promise;
          }),
        },
        tools: {
          slowFlushTool: {
            id: 'slowFlushTool',
            execute: async (_args: unknown, ctx: any) => {
              await ctx.outputWriter?.({ type: 'data-progress', data: { step: 'in-flight-flush' } });
              return await ctx.suspend({ reason: 'pause' });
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
          inputData: { toolCallId: 'call-slow-flush', toolName: 'slowFlushTool', args: {} },
          suspend,
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-slow-flush',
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
        expect(output.processorDataParts).toEqual([
          expect.objectContaining({ type: 'data-progress', data: { step: 'in-flight-flush' } }),
        ]);
      } finally {
        releaseFlush.resolve();
        globalRunRegistry.delete(RUN_ID);
        await pubsub.close();
      }
    });

    it('preserves result and serializes late deadlineTimeout on awaited completion and deferred background dispatch', async () => {
      const pubsub = new EventEmitterPubSub();
      const mastra = new Mastra({ logger: false, storage: new MockStore() });
      const manager = new BackgroundTaskManager({ enabled: true });
      await mastra.startWorkers();
      manager.__registerMastra(mastra);
      await manager.init(pubsub);

      // 1) Awaited completion where total deadline fires during onResult flush:
      const awaitedAbort = new AbortController();
      const awaitedList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
      awaitedList.add(
        {
          id: 'msg-bg-awaited-late',
          role: 'assistant',
          createdAt: new Date(),
          content: {
            format: 2,
            parts: [
              {
                type: 'tool-invocation',
                toolInvocation: {
                  state: 'call',
                  toolCallId: 'call-bg-awaited-late',
                  toolName: 'awaitedLate',
                  args: {},
                },
              },
            ],
          },
        },
        'response',
      );
      let sawAwaitedResultFlush = false;
      const awaitedEntry = {
        runtimeBindingId: 'binding-bg-awaited-late',
        messageList: awaitedList,
        backgroundTaskManager: manager,
        backgroundTasksConfig: { enabled: true },
        saveQueueManager: {
          flushMessages: vi.fn(async () => {
            const msg = awaitedList.get.all.db().find(m => m.id === 'msg-bg-awaited-late');
            const invPart = msg?.content.parts?.find(
              (p: any) => p?.type === 'tool-invocation' && p.toolInvocation?.toolCallId === 'call-bg-awaited-late',
            ) as any;
            // Fire total deadline ONLY during onResult reconciliation flush (after result is applied, not onExecution):
            if (!sawAwaitedResultFlush && invPart?.toolInvocation?.state === 'result') {
              sawAwaitedResultFlush = true;
              (awaitedEntry as any).abortSignal = awaitedAbort.signal;
              awaitedAbort.abort(new MastraTimeoutError({ timeoutType: 'total', timeoutMs: 888 }));
            }
          }),
        },
        tools: {
          awaitedLate: {
            id: 'awaitedLate',
            backgroundConfig: { enabled: true, defaultDisposition: 'awaited' as const },
            execute: async () => ({ ok: true }),
          },
        },
        model: {},
        outputProcessors: [],
        processorStates: new Map(),
      } as unknown as RunRegistryEntry;
      globalRunRegistry.set(RUN_ID, awaitedEntry, mastra);

      // 2) Deferred dispatch where total deadline fires DURING dispatch (not pre-aborted):
      const deferredAbort = new AbortController();
      let sawDeferredDispatch = false;
      const origPublish = pubsub.publish.bind(pubsub);
      const publishSpy = vi.spyOn(pubsub, 'publish').mockImplementation(async (topic, event) => {
        const res = await origPublish(topic, event);
        if (
          !sawDeferredDispatch &&
          (event as any)?.type === 'task.dispatch' &&
          (event as any)?.data?.toolCallId === 'call-bg-deferred-late'
        ) {
          sawDeferredDispatch = true;
          deferredAbort.abort(new MastraTimeoutError({ timeoutType: 'total', timeoutMs: 999 }));
        }
        return res;
      });
      try {
        const step = createDurableToolCallStep();
        const awaitedOut = await (step as any).execute({
          inputData: { toolCallId: 'call-bg-awaited-late', toolName: 'awaitedLate', args: {} },
          suspend: vi.fn(),
          mastra,
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-bg-awaited-late',
            agentId: 'agent-1',
            options: { requireToolApproval: false },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(sawAwaitedResultFlush).toBe(true);
        expect(awaitedOut.result).toEqual({ ok: true });
        expect(awaitedOut.deadlineTimeout).toEqual({ timeoutType: 'total', timeoutMs: 888 });

        globalRunRegistry.set(
          RUN_ID,
          {
            runtimeBindingId: 'binding-bg-deferred-late',
            abortController: deferredAbort,
            abortSignal: deferredAbort.signal,
            backgroundTaskManager: manager,
            backgroundTasksConfig: { enabled: true },
            saveQueueManager: { flushMessages: vi.fn(async () => {}) },
            tools: {
              deferredLate: {
                id: 'deferredLate',
                backgroundConfig: { enabled: true, defaultDisposition: 'deferred' as const },
                execute: async () => 'done',
              },
            },
            model: {},
            outputProcessors: [],
            processorStates: new Map(),
          } as unknown as RunRegistryEntry,
          mastra,
        );
        const deferredOut = await (step as any).execute({
          inputData: { toolCallId: 'call-bg-deferred-late', toolName: 'deferredLate', args: {} },
          suspend: vi.fn(),
          mastra,
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-bg-deferred-late',
            agentId: 'agent-1',
            options: { requireToolApproval: false },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(sawDeferredDispatch).toBe(true);
        expect(deferredOut.aborted).toBeUndefined();
        expect(deferredOut.providerMetadata?.mastra?.backgroundTask?.status).toBe('running');
        expect(deferredOut.deadlineTimeout).toEqual({ timeoutType: 'total', timeoutMs: 999 });
      } finally {
        publishSpy.mockRestore();
        globalRunRegistry.delete(RUN_ID, mastra);
        await manager.shutdown();
        await pubsub.close();
        await mastra.stopWorkers();
      }
    });

    it('isolates pre-execution delegation approval, metadata mutation, workflow recall, and fresh-turn cleanup across reused toolCallIds', async () => {
      const pubsub = new EventEmitterPubSub();
      const sharedCallId = 'call-reused-cross-run';
      const args = { prompt: 'run fresh' };
      const digest = createToolCallIdentityDigest({
        toolCallId: sharedCallId,
        toolName: 'agent-sub',
        args,
      });

      // 1) Pre-execution approval gate (`tool-gate`) on `agent-sub` must dispatch fresh and NOT
      //    pick up a foreign run's pending delegated approval sharing the same toolCallId/toolName.
      const executedArgs: any[] = [];
      const gateList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
      gateList.add(
        {
          id: 'msg-foreign-delegation',
          role: 'assistant',
          createdAt: new Date(1000),
          content: {
            format: 2,
            metadata: {
              pendingToolApprovals: {
                [sharedCallId]: {
                  version: 1,
                  originRunId: 'run-foreign',
                  runId: 'run-foreign',
                  delegatedRunId: 'inner-foreign-run',
                  stepId: 'durable-tool-call',
                  toolCallId: sharedCallId,
                  toolName: 'innerTool',
                  parentToolName: 'agent-sub',
                  type: 'approval',
                },
              },
            },
            parts: [
              {
                type: 'tool-invocation',
                toolInvocation: { state: 'call', toolCallId: sharedCallId, toolName: 'agent-sub', args },
              },
            ],
          },
        },
        'memory',
      );
      gateList.add(
        {
          id: 'msg-current-delegation',
          role: 'assistant',
          createdAt: new Date(2000),
          content: {
            format: 2,
            metadata: {
              pendingToolApprovals: {
                [sharedCallId]: {
                  version: 1,
                  originRunId: RUN_ID,
                  runId: RUN_ID,
                  stepId: 'durable-tool-call',
                  toolCallId: sharedCallId,
                  toolName: 'agent-sub',
                  identityDigest: digest,
                  type: 'approval',
                  approvalSource: 'tool-gate',
                },
              },
            },
            parts: [
              {
                type: 'tool-invocation',
                toolInvocation: { state: 'call', toolCallId: sharedCallId, toolName: 'agent-sub', args },
              },
            ],
          },
        },
        'memory',
      );

      globalRunRegistry.set(RUN_ID, {
        runtimeBindingId: 'binding-reused-gate',
        messageList: gateList,
        saveQueueManager: { flushMessages: vi.fn(async () => {}) },
        tools: {
          'agent-sub': {
            id: 'agent-sub',
            execute: async (receivedArgs: any) => {
              executedArgs.push(receivedArgs);
              return 'fresh-dispatch-ok';
            },
          },
        },
        model: {},
        outputProcessors: [],
        processorStates: new Map(),
      } as unknown as RunRegistryEntry);

      try {
        const step = createDurableToolCallStep();
        const out = await (step as any).execute({
          inputData: { toolCallId: sharedCallId, toolName: 'agent-sub', args },
          resumeData: { approved: true },
          suspendData: {
            version: 1,
            type: 'approval',
            approvalSource: 'tool-gate',
            runId: RUN_ID,
            iterationCount: 0,
            stepId: 'durable-tool-call',
            toolCallId: sharedCallId,
            toolName: 'agent-sub',
            args,
            identityDigest: digest,
          },
          suspend: vi.fn(),
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-reused-gate',
            agentId: 'agent-1',
            options: { requireToolApproval: true },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(out.result).toBe('fresh-dispatch-ok');
        expect(executedArgs).toHaveLength(1);
        expect(executedArgs[0].suspendedToolRunId).toBeUndefined();
        // Foreign approval stays intact while current run's approval was removed.
        const foreignMsg = gateList.get.all.db().find(m => m.id === 'msg-foreign-delegation');
        const currentMsg = gateList.get.all.db().find(m => m.id === 'msg-current-delegation');
        expect((foreignMsg?.content.metadata as any)?.pendingToolApprovals?.[sharedCallId]?.delegatedRunId).toBe(
          'inner-foreign-run',
        );
        expect((currentMsg?.content.metadata as any)?.pendingToolApprovals).toBeUndefined();

        // 2) addToolMetadata fallback must mutate the selected current-run message even when a
        //    newer foreign message with the same toolCallId sorts after it, and rollback clears only current.
        const fallbackList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
        fallbackList.add(
          {
            id: 'msg-current-older-ts',
            role: 'assistant',
            createdAt: new Date(1000),
            content: {
              format: 2,
              parts: [
                {
                  type: 'tool-invocation',
                  toolInvocation: { state: 'call', toolCallId: sharedCallId, toolName: 'gatedTool', args: {} },
                },
              ],
            },
          },
          'memory',
        );
        fallbackList.add(
          {
            id: 'msg-foreign-newer-ts',
            role: 'assistant',
            createdAt: new Date(5000),
            content: {
              format: 2,
              metadata: {
                pendingToolApprovals: {
                  [sharedCallId]: {
                    version: 1,
                    originRunId: 'run-foreign',
                    runId: 'run-foreign',
                    toolCallId: sharedCallId,
                    toolName: 'gatedTool',
                    type: 'approval',
                  },
                },
              },
              parts: [
                {
                  type: 'tool-invocation',
                  toolInvocation: { state: 'call', toolCallId: sharedCallId, toolName: 'gatedTool', args: {} },
                },
              ],
            },
          },
          'memory',
        );
        const abortFallback = new AbortController();
        let seenCurrentWrite = false;
        globalRunRegistry.set(RUN_ID, {
          runtimeBindingId: 'binding-fallback-order',
          messageList: fallbackList,
          saveQueueManager: {
            flushMessages: vi.fn(async () => {
              if (!seenCurrentWrite) {
                const cur = fallbackList.get.all.db().find(m => m.id === 'msg-current-older-ts');
                const foreign = fallbackList.get.all.db().find(m => m.id === 'msg-foreign-newer-ts');
                seenCurrentWrite =
                  (cur?.content.metadata as any)?.pendingToolApprovals?.[sharedCallId]?.originRunId === RUN_ID;
                expect((foreign?.content.metadata as any)?.pendingToolApprovals?.[sharedCallId]?.originRunId).toBe(
                  'run-foreign',
                );
                // Trigger abort after flush so clearWrittenToolMetadata must roll back ONLY current.
                (globalRunRegistry.get(RUN_ID) as any).abortSignal = abortFallback.signal;
                abortFallback.abort(new Error('abort after fallback write'));
              }
            }),
          },
          tools: {
            gatedTool: { id: 'gatedTool', execute: async () => 'ok' },
          },
          model: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry);
        const fallbackOut = await (step as any).execute({
          inputData: { toolCallId: sharedCallId, toolName: 'gatedTool', args: {} },
          suspend: vi.fn(),
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-fallback-order',
            agentId: 'agent-1',
            options: { requireToolApproval: true },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(seenCurrentWrite).toBe(true);
        expect(fallbackOut.aborted).toBe(true);
        expect(
          (fallbackList.get.all.db().find(m => m.id === 'msg-current-older-ts')?.content.metadata as any)
            ?.pendingToolApprovals,
        ).toBeUndefined();
        expect(
          (fallbackList.get.all.db().find(m => m.id === 'msg-foreign-newer-ts')?.content.metadata as any)
            ?.pendingToolApprovals?.[sharedCallId]?.originRunId,
        ).toBe('run-foreign');

        // 3) Workflow resume on run-2 when local messageList holds only foreign run-1's message
        //    must still recall run-2's message from memory and clear run-2's pending approval.
        const staleWorkerList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
        staleWorkerList.add(
          {
            id: 'msg-run-1-only',
            role: 'assistant',
            createdAt: new Date(1000),
            content: {
              format: 2,
              metadata: {
                pendingToolApprovals: {
                  [sharedCallId]: {
                    version: 1,
                    originRunId: 'run-1',
                    runId: 'run-1',
                    toolCallId: sharedCallId,
                    toolName: 'gatedTool',
                    type: 'approval',
                  },
                },
              },
              parts: [
                {
                  type: 'tool-invocation',
                  toolInvocation: { state: 'call', toolCallId: sharedCallId, toolName: 'gatedTool', args: {} },
                },
              ],
            },
          },
          'memory',
        );
        const run2Digest = createToolCallIdentityDigest({
          toolCallId: sharedCallId,
          toolName: 'gatedTool',
          args: {},
        });
        const recalledRun2Msg = {
          id: 'msg-run-2-recalled',
          role: 'assistant' as const,
          createdAt: new Date(2000),
          content: {
            format: 2 as const,
            metadata: {
              pendingToolApprovals: {
                [sharedCallId]: {
                  version: 1,
                  originRunId: RUN_ID,
                  runId: RUN_ID,
                  stepId: 'durable-tool-call',
                  toolCallId: sharedCallId,
                  toolName: 'gatedTool',
                  identityDigest: run2Digest,
                  type: 'approval',
                  approvalSource: 'tool-gate',
                },
              },
            },
            parts: [
              {
                type: 'tool-invocation' as const,
                toolInvocation: { state: 'call' as const, toolCallId: sharedCallId, toolName: 'gatedTool', args: {} },
              },
            ],
          },
        };
        const recallSpy = vi.fn(async () => ({ messages: [recalledRun2Msg] }));
        globalRunRegistry.set(RUN_ID, {
          runtimeBindingId: 'binding-recall-foreign',
          messageList: staleWorkerList,
          memory: { recall: recallSpy },
          saveQueueManager: { flushMessages: vi.fn(async () => {}) },
          tools: { gatedTool: { id: 'gatedTool', execute: async () => 'recalled-ok' } },
          model: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry);
        const recallOut = await (step as any).execute({
          inputData: { toolCallId: sharedCallId, toolName: 'gatedTool', args: {} },
          resumeData: { approved: true },
          suspendData: {
            version: 1,
            type: 'approval',
            approvalSource: 'tool-gate',
            runId: RUN_ID,
            iterationCount: 0,
            stepId: 'durable-tool-call',
            toolCallId: sharedCallId,
            toolName: 'gatedTool',
            args: {},
            identityDigest: run2Digest,
          },
          suspend: vi.fn(),
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-recall-foreign',
            agentId: 'agent-1',
            options: { requireToolApproval: true },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(recallSpy).toHaveBeenCalledTimes(1);
        expect(recallOut.result).toBe('recalled-ok');
        expect(
          (staleWorkerList.get.all.db().find(m => m.id === 'msg-run-2-recalled')?.content.metadata as any)
            ?.pendingToolApprovals,
        ).toBeUndefined();
        expect(
          (staleWorkerList.get.all.db().find(m => m.id === 'msg-run-1-only')?.content.metadata as any)
            ?.pendingToolApprovals?.[sharedCallId]?.originRunId,
        ).toBe('run-1');

        // 4) Fresh-turn resume with two stored plain-tool suspensions sharing suspendedToolCallId
        //    clears the authenticated latest original suspension (not the fresh provider call ID).
        const freshTurnArgs = { q: 'x' };
        const freshTurnDigest = createToolCallIdentityDigest({
          toolCallId: sharedCallId,
          toolName: 'plainSuspTool',
          args: freshTurnArgs,
        });
        const freshList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
        freshList.add(
          {
            id: 'msg-plain-run-a',
            role: 'assistant',
            createdAt: new Date(1000),
            content: {
              format: 2,
              metadata: {
                suspendedTools: {
                  [sharedCallId]: {
                    version: 1,
                    originRunId: 'run-plain-a',
                    runId: 'run-plain-a',
                    iterationCount: 0,
                    stepId: 'durable-tool-call',
                    toolCallId: sharedCallId,
                    toolName: 'plainSuspTool',
                    identityDigest: freshTurnDigest,
                    type: 'suspension',
                  },
                },
              },
              parts: [
                {
                  type: 'tool-invocation',
                  toolInvocation: {
                    state: 'call',
                    toolCallId: sharedCallId,
                    toolName: 'plainSuspTool',
                    args: freshTurnArgs,
                  },
                },
              ],
            },
          },
          'memory',
        );
        freshList.add(
          {
            id: 'msg-plain-run-b',
            role: 'assistant',
            createdAt: new Date(2000),
            content: {
              format: 2,
              metadata: {
                suspendedTools: {
                  [sharedCallId]: {
                    version: 1,
                    originRunId: 'run-plain-b',
                    runId: 'run-plain-b',
                    iterationCount: 0,
                    stepId: 'durable-tool-call',
                    toolCallId: sharedCallId,
                    toolName: 'plainSuspTool',
                    identityDigest: freshTurnDigest,
                    type: 'suspension',
                  },
                },
              },
              parts: [
                {
                  type: 'tool-invocation',
                  toolInvocation: {
                    state: 'call',
                    toolCallId: sharedCallId,
                    toolName: 'plainSuspTool',
                    args: freshTurnArgs,
                  },
                },
              ],
            },
          },
          'memory',
        );
        globalRunRegistry.set(RUN_ID, {
          runtimeBindingId: 'binding-fresh-turn-plain',
          messageList: freshList,
          saveQueueManager: { flushMessages: vi.fn(async () => {}) },
          tools: {
            plainSuspTool: { id: 'plainSuspTool', execute: async () => 'resumed-plain-ok' },
          },
          model: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry);
        const freshOut = await (step as any).execute({
          inputData: {
            toolCallId: 'new-provider-call-id',
            toolName: 'plainSuspTool',
            args: { ...freshTurnArgs, suspendedToolCallId: sharedCallId, resumeData: { answer: 'yes' } },
          },
          suspend: vi.fn(),
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-fresh-turn-plain',
            agentId: 'agent-1',
            options: { requireToolApproval: false },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(freshOut.result).toBe('resumed-plain-ok');
        expect(
          (freshList.get.all.db().find(m => m.id === 'msg-plain-run-b')?.content.metadata as any)?.suspendedTools,
        ).toBeUndefined();
        expect(
          (freshList.get.all.db().find(m => m.id === 'msg-plain-run-a')?.content.metadata as any)?.suspendedTools?.[
            sharedCallId
          ]?.originRunId,
        ).toBe('run-plain-a');

        // 5) Delegated fresh-turn resume authenticated by outer originRunId with distinct
        //    delegatedRunId resolves and routes to the inner delegatedRunId (never executes fresh).
        const delArgs = { prompt: 'continue child' };
        const delDigest = createToolCallIdentityDigest({
          toolCallId: 'call-delegated-outer',
          toolName: 'agent-child',
          args: delArgs,
        });
        const delegatedList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
        delegatedList.add(
          {
            id: 'msg-delegated-outer',
            role: 'assistant',
            createdAt: new Date(1000),
            content: {
              format: 2,
              metadata: {
                suspendedTools: {
                  'call-delegated-outer': {
                    version: 1,
                    originRunId: 'outer-parent-run',
                    runId: 'outer-parent-run',
                    delegatedRunId: 'inner-child-run',
                    iterationCount: 0,
                    stepId: 'durable-tool-call',
                    toolCallId: 'call-delegated-outer',
                    toolName: 'agent-child',
                    identityDigest: delDigest,
                    type: 'suspension',
                  },
                },
              },
              parts: [
                {
                  type: 'tool-invocation',
                  toolInvocation: {
                    state: 'call',
                    toolCallId: 'call-delegated-outer',
                    toolName: 'agent-child',
                    args: delArgs,
                  },
                },
              ],
            },
          },
          'memory',
        );
        const childCalls: any[] = [];
        globalRunRegistry.set(RUN_ID, {
          runtimeBindingId: 'binding-delegated-outer',
          messageList: delegatedList,
          saveQueueManager: { flushMessages: vi.fn(async () => {}) },
          tools: {
            'agent-child': {
              id: 'agent-child',
              execute: async (received: any) => {
                childCalls.push(received);
                return 'resumed-child-ok';
              },
            },
          },
          model: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry);
        const delOut = await (step as any).execute({
          inputData: {
            toolCallId: 'fresh-delegated-call-id',
            toolName: 'agent-child',
            args: {
              ...delArgs,
              suspendedToolCallId: 'call-delegated-outer',
              suspendedToolRunId: 'outer-parent-run',
              resumeData: { step: 2 },
            },
          },
          suspend: vi.fn(),
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-delegated-outer',
            agentId: 'agent-1',
            options: { requireToolApproval: false },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(delOut.result).toBe('resumed-child-ok');
        expect(childCalls).toHaveLength(1);
        expect(childCalls[0].suspendedToolRunId).toBe('inner-child-run');
        expect(
          (delegatedList.get.all.db().find(m => m.id === 'msg-delegated-outer')?.content.metadata as any)
            ?.suspendedTools,
        ).toBeUndefined();

        // 6) Cancellation after approval cleanup (during onInputAvailable) preserves approvalGrant & resumeTarget.
        const postCleanupAbort = new AbortController();
        const postCleanupDigest = createToolCallIdentityDigest({
          toolCallId: 'call-approved-abort',
          toolName: 'approvedAbortTool',
          args: {},
        });
        const postCleanupList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
        postCleanupList.add(
          {
            id: 'msg-approved-abort',
            role: 'assistant',
            createdAt: new Date(1000),
            content: {
              format: 2,
              metadata: {
                pendingToolApprovals: {
                  'call-approved-abort': {
                    version: 1,
                    originRunId: RUN_ID,
                    runId: RUN_ID,
                    stepId: 'durable-tool-call',
                    toolCallId: 'call-approved-abort',
                    toolName: 'approvedAbortTool',
                    identityDigest: postCleanupDigest,
                    type: 'approval',
                    approvalSource: 'tool-gate',
                  },
                },
              },
              parts: [
                {
                  type: 'tool-invocation',
                  toolInvocation: {
                    state: 'call',
                    toolCallId: 'call-approved-abort',
                    toolName: 'approvedAbortTool',
                    args: {},
                  },
                },
              ],
            },
          },
          'memory',
        );
        globalRunRegistry.set(RUN_ID, {
          runtimeBindingId: 'binding-approved-abort',
          abortController: postCleanupAbort,
          abortSignal: postCleanupAbort.signal,
          messageList: postCleanupList,
          saveQueueManager: { flushMessages: vi.fn(async () => {}) },
          tools: {
            approvedAbortTool: {
              id: 'approvedAbortTool',
              onInputAvailable: async () => {
                postCleanupAbort.abort(new Error('cancelled after approval cleanup'));
              },
              execute: async () => 'must-not-run',
            },
          },
          model: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry);
        const approvedAbortOut = await (step as any).execute({
          inputData: { toolCallId: 'call-approved-abort', toolName: 'approvedAbortTool', args: {} },
          resumeData: { approved: true, reason: 'confirmed' },
          suspendData: {
            version: 1,
            type: 'approval',
            approvalSource: 'tool-gate',
            runId: RUN_ID,
            iterationCount: 0,
            stepId: 'durable-tool-call',
            toolCallId: 'call-approved-abort',
            toolName: 'approvedAbortTool',
            args: {},
            identityDigest: postCleanupDigest,
          },
          suspend: vi.fn(),
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-approved-abort',
            agentId: 'agent-1',
            options: { requireToolApproval: true },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(approvedAbortOut.aborted).toBe(true);
        expect(approvedAbortOut.runAborted).toBe(true);
        expect(approvedAbortOut.approval).toEqual({ id: 'call-approved-abort', approved: true, reason: 'confirmed' });

        // 7) Execution-fence conflict (`RunFenceConflictError`) thrown during tool execution under
        //    pre-attached abort (`outcome.status === 'aborted'`), mid-step abort (`outcome.status === 'error'`),
        //    and `toModelOutput` mapping must rethrow instead of being swallowed or serialized.
        const fence = { runId: RUN_ID, generation: 1, ownerId: 'old-exec' };
        const preAttachedFenceAbort = new AbortController();
        globalRunRegistry.set(RUN_ID, {
          runtimeBindingId: 'binding-fence-aborted',
          abortController: preAttachedFenceAbort,
          abortSignal: preAttachedFenceAbort.signal,
          tools: {
            fenceAbortedTool: {
              id: 'fenceAbortedTool',
              execute: async () => {
                preAttachedFenceAbort.abort(new Error('concurrent abort'));
                throw new RunFenceConflictError(fence, 'saveMessages');
              },
            },
          },
          model: {},
          saveQueueManager: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry);
        await expect(
          (step as any).execute({
            inputData: { toolCallId: 'call-fence-aborted', toolName: 'fenceAbortedTool', args: {} },
            suspend: vi.fn(),
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-fence-aborted',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => ({}),
            [PUBSUB_SYMBOL]: pubsub,
          }),
        ).rejects.toThrow(RunFenceConflictError);

        const midStepFenceAbort = new AbortController();
        globalRunRegistry.set(RUN_ID, {
          runtimeBindingId: 'binding-fence-rethrow',
          tools: {
            fenceConflictTool: {
              id: 'fenceConflictTool',
              execute: async () => {
                (globalRunRegistry.get(RUN_ID) as any).abortSignal = midStepFenceAbort.signal;
                midStepFenceAbort.abort(new Error('concurrent abort'));
                throw new RunFenceConflictError(fence, 'saveMessages');
              },
            },
          },
          model: {},
          saveQueueManager: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry);
        await expect(
          (step as any).execute({
            inputData: { toolCallId: 'call-fence-rethrow', toolName: 'fenceConflictTool', args: {} },
            suspend: vi.fn(),
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-fence-rethrow',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => ({}),
            [PUBSUB_SYMBOL]: pubsub,
          }),
        ).rejects.toThrow(RunFenceConflictError);
        globalRunRegistry.set(RUN_ID, {
          runtimeBindingId: 'binding-fence-mapping',
          tools: {
            fenceMappingTool: {
              id: 'fenceMappingTool',
              execute: async () => ({ ok: true }),
              toModelOutput: () => {
                throw new RunFenceConflictError(fence, 'mapOutput');
              },
            },
          },
          model: {},
          saveQueueManager: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry);
        await expect(
          (step as any).execute({
            inputData: { toolCallId: 'call-fence-mapping', toolName: 'fenceMappingTool', args: {} },
            suspend: vi.fn(),
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-fence-mapping',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => ({}),
            [PUBSUB_SYMBOL]: pubsub,
          }),
        ).rejects.toThrow(RunFenceConflictError);

        // 8) Authenticated delegated `resume(runId, undefined)` resolves `suspendedToolRunId`
        //    instead of failing with DurableResumeValidationError.
        const undefResumeArgs = { prompt: 'continue with undefined payload' };
        const undefResumeDigest = createToolCallIdentityDigest({
          toolCallId: 'call-delegated-undef',
          toolName: 'agent-child',
          args: undefResumeArgs,
        });
        const undefReceived: any[] = [];
        globalRunRegistry.set(RUN_ID, {
          runtimeBindingId: 'binding-delegated-undef',
          saveQueueManager: { flushMessages: vi.fn(async () => {}) },
          tools: {
            'agent-child': {
              id: 'agent-child',
              execute: async (received: any) => {
                undefReceived.push(received);
                return 'resumed-undef-ok';
              },
            },
          },
          model: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry);
        const undefOut = await (step as any).execute({
          inputData: { toolCallId: 'call-delegated-undef', toolName: 'agent-child', args: undefResumeArgs },
          resumeData: undefined,
          suspendData: {
            version: 1,
            type: 'suspension',
            originRunId: RUN_ID,
            runId: RUN_ID,
            suspendedToolRunId: 'inner-undef-child-run',
            iterationCount: 0,
            stepId: 'durable-tool-call',
            toolCallId: 'call-delegated-undef',
            toolName: 'agent-child',
            args: undefResumeArgs,
            identityDigest: undefResumeDigest,
          },
          suspend: vi.fn(),
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-delegated-undef',
            agentId: 'agent-1',
            options: { requireToolApproval: false },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(undefOut.error).toBeUndefined();
        expect(undefOut.result).toBe('resumed-undef-ok');
        expect(undefReceived).toHaveLength(1);
        expect(undefReceived[0].suspendedToolRunId).toBe('inner-undef-child-run');

        // 9) Fresh-turn delegated resume dispatched via background task preserves authenticated
        //    `suspendedToolRunId` and `resumeData` instead of executing fresh.
        const bgMastra = new Mastra({ logger: false, storage: new MockStore() });
        const bgMgr = new BackgroundTaskManager({ enabled: true });
        await bgMastra.startWorkers();
        bgMgr.__registerMastra(bgMastra);
        await bgMgr.init(pubsub);
        try {
          const bgDelArgs = { prompt: 'resume child via bg' };
          const bgDelDigest = createToolCallIdentityDigest({
            toolCallId: 'call-bg-delegated',
            toolName: 'agent-bg-child',
            args: bgDelArgs,
          });
          const bgDelList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          bgDelList.add(
            {
              id: 'msg-bg-delegated',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                metadata: {
                  suspendedTools: {
                    'call-bg-delegated': {
                      version: 1,
                      originRunId: 'outer-bg-parent',
                      runId: 'outer-bg-parent',
                      delegatedRunId: 'inner-bg-child-run',
                      iterationCount: 0,
                      stepId: 'durable-tool-call',
                      toolCallId: 'call-bg-delegated',
                      toolName: 'agent-bg-child',
                      identityDigest: bgDelDigest,
                      type: 'suspension',
                    },
                  },
                },
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-bg-delegated',
                      toolName: 'agent-bg-child',
                      args: bgDelArgs,
                    },
                  },
                ],
              },
            },
            'memory',
          );
          const bgChildCalls: Array<{ args: any; ctx: any }> = [];
          globalRunRegistry.set(
            RUN_ID,
            {
              runtimeBindingId: 'binding-bg-delegated',
              messageList: bgDelList,
              backgroundTaskManager: bgMgr,
              backgroundTasksConfig: { enabled: true },
              saveQueueManager: { flushMessages: vi.fn(async () => {}) },
              tools: {
                'agent-bg-child': {
                  id: 'agent-bg-child',
                  backgroundConfig: { enabled: true, defaultDisposition: 'awaited' as const },
                  execute: async (receivedArgs: any, receivedCtx: any) => {
                    bgChildCalls.push({ args: receivedArgs, ctx: receivedCtx });
                    return 'resumed-bg-child-ok';
                  },
                },
              },
              model: {},
              outputProcessors: [],
              processorStates: new Map(),
            } as unknown as RunRegistryEntry,
            bgMastra,
          );
          const bgDelOut = await (step as any).execute({
            inputData: {
              toolCallId: 'fresh-bg-delegated-call',
              toolName: 'agent-bg-child',
              args: {
                ...bgDelArgs,
                suspendedToolCallId: 'call-bg-delegated',
                // Supply the child delegatedRunId (matching auto-resume-system-message prompt):
                suspendedToolRunId: 'inner-bg-child-run',
                resumeData: { approved: 'bg-yes' },
              },
            },
            suspend: vi.fn(),
            mastra: bgMastra,
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-bg-delegated',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => ({}),
            [PUBSUB_SYMBOL]: pubsub,
          });
          expect(bgDelOut.result).toBe('resumed-bg-child-ok');
          expect(bgDelOut.resumeTargetToolCallId).toBe('call-bg-delegated');
          expect(bgChildCalls).toHaveLength(1);
          expect(bgChildCalls[0].args.suspendedToolRunId).toBe('inner-bg-child-run');
          expect(bgChildCalls[0].ctx.suspendedToolRunId).toBe('inner-bg-child-run');
          expect(bgChildCalls[0].ctx.resumeData).toEqual({ approved: 'bg-yes' });

          // 10) Awaited background task throwing RunFenceConflictError must persist error.id,
          //     suppress tool-error chunk/history writes, and rethrow the fence error (no retry).
          let bgFenceAttempts = 0;
          const bgFenceList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          bgFenceList.add(
            {
              id: 'msg-bg-fence',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: { state: 'call', toolCallId: 'call-bg-fence', toolName: 'bgFenceTool', args: {} },
                  },
                ],
              },
            },
            'response',
          );
          const bgFenceTool = makeCoreTool(
            createTool({
              id: 'bgFenceTool',
              description: 'Awaited bg tool that hits RunFenceConflictError',
              execute: async () => {
                bgFenceAttempts += 1;
                throw new RunFenceConflictError(fence, 'bgWrite');
              },
            }),
            { name: 'bgFenceTool', model: undefined },
          ) as any;
          bgFenceTool.backgroundConfig = { enabled: true, defaultDisposition: 'awaited', maxRetries: 2 };
          globalRunRegistry.set(
            RUN_ID,
            {
              runtimeBindingId: 'binding-bg-fence',
              messageList: bgFenceList,
              backgroundTaskManager: bgMgr,
              backgroundTasksConfig: { enabled: true },
              saveQueueManager: { flushMessages: vi.fn(async () => {}) },
              tools: { bgFenceTool },
              model: {},
              outputProcessors: [],
              processorStates: new Map(),
            } as unknown as RunRegistryEntry,
            bgMastra,
          );
          const emitChunkMock = vi.mocked(emitChunkEvent);
          emitChunkMock.mockClear();
          await expect(
            (step as any).execute({
              inputData: { toolCallId: 'call-bg-fence', toolName: 'bgFenceTool', args: {} },
              suspend: vi.fn(),
              mastra: bgMastra,
              requestContext: new Map(),
              getInitData: () => ({
                runId: RUN_ID,
                runtimeBindingId: 'binding-bg-fence',
                agentId: 'agent-1',
                options: { requireToolApproval: false },
                state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
              }),
              getState: async () => ({}),
              [PUBSUB_SYMBOL]: pubsub,
            }),
          ).rejects.toMatchObject({ id: 'STORAGE_RUN_FENCE_CONFLICT' });
          expect(bgFenceAttempts).toBe(1);
          // onChunk must have suppressed emitting any tool-error chunk for the fenced failure:
          const emittedToolErrors = emitChunkMock.mock.calls.filter(
            ([, , chunk]) => (chunk as { type?: string } | undefined)?.type === 'tool-error',
          );
          expect(emittedToolErrors).toHaveLength(0);
          // onResult must have suppressed writing a tool-error into messageList:
          const bgFencePart = bgFenceList.get.all
            .db()
            .find(m => m.id === 'msg-bg-fence')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          expect(bgFencePart?.toolInvocation?.state).toBe('call');

          // 11) Resumable workflow-* tool with outer-only suspendedTools (no delegatedRunId)
          //     fails closed with DurableResumeValidationError without removing original metadata,
          //     while the real Agent-generated workflow-* wrapper resumes (not restarts) on resume(undefined).
          const wfArgs = { inputData: { step: 1 } };
          const wfDigest = createToolCallIdentityDigest({
            toolCallId: 'call-wf-outer-only',
            toolName: 'workflow-child',
            args: wfArgs,
          });
          const wfList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          wfList.add(
            {
              id: 'msg-wf-outer-only',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                metadata: {
                  suspendedTools: {
                    'call-wf-outer-only': {
                      version: 1,
                      originRunId: RUN_ID,
                      runId: RUN_ID,
                      iterationCount: 0,
                      stepId: 'durable-tool-call',
                      toolCallId: 'call-wf-outer-only',
                      toolName: 'workflow-child',
                      identityDigest: wfDigest,
                      type: 'suspension',
                    },
                  },
                },
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-wf-outer-only',
                      toolName: 'workflow-child',
                      args: wfArgs,
                    },
                  },
                ],
              },
            },
            'memory',
          );
          const wfStartSpy = vi.fn(async () => ({ status: 'success', result: 'wf-restarted-wrong' }));
          const wfResumeSpy = vi.fn(async () => ({ status: 'success', result: 'wf-resumed-ok' }));
          const wfCreatedRunIds: string[] = [];
          const stubChildWorkflow = {
            id: 'child',
            description: 'Child workflow',
            createRun: vi.fn(async ({ runId: childRunId }: { runId: string }) => {
              wfCreatedRunIds.push(childRunId);
              return {
                runId: childRunId,
                start: wfStartSpy,
                resume: wfResumeSpy,
                cancel: vi.fn(async () => {}),
              };
            }),
          };
          const wfStubModel = { modelId: 'test-model', provider: 'test' } as any;
          const wfParentAgent = new Agent({
            id: 'wf-parent-agent',
            name: 'wf-parent-agent',
            instructions: 'test',
            model: wfStubModel,
            workflows: { child: stubChildWorkflow as any },
          });
          const generatedWorkflowTools = await (wfParentAgent as any).listWorkflowTools({
            runId: RUN_ID,
            requestContext: new RequestContext(),
            methodType: 'generate',
            getModel: async () => wfStubModel,
            getMemory: async () => undefined,
          });
          globalRunRegistry.set(RUN_ID, {
            runtimeBindingId: 'binding-wf-delegated',
            messageList: wfList,
            saveQueueManager: { flushMessages: vi.fn(async () => {}) },
            tools: generatedWorkflowTools,
            model: {},
            outputProcessors: [],
            processorStates: new Map(),
          } as unknown as RunRegistryEntry);
          const wfOuterOnlyOut = await (step as any).execute({
            inputData: { toolCallId: 'call-wf-outer-only', toolName: 'workflow-child', args: wfArgs },
            resumeData: undefined,
            suspendData: {
              version: 1,
              type: 'suspension',
              originRunId: RUN_ID,
              runId: RUN_ID,
              iterationCount: 0,
              stepId: 'durable-tool-call',
              toolCallId: 'call-wf-outer-only',
              toolName: 'workflow-child',
              args: wfArgs,
              identityDigest: wfDigest,
            },
            suspend: vi.fn(),
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-wf-delegated',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => ({}),
            [PUBSUB_SYMBOL]: pubsub,
          });
          expect(wfOuterOnlyOut.error?.name).toBe('DurableResumeValidationError');
          expect(wfStartSpy).not.toHaveBeenCalled();
          expect(wfResumeSpy).not.toHaveBeenCalled();
          expect(
            (wfList.get.all.db().find(m => m.id === 'msg-wf-outer-only')?.content.metadata as any)?.suspendedTools?.[
              'call-wf-outer-only'
            ],
          ).toBeDefined();

          const wfUndefOut = await (step as any).execute({
            inputData: { toolCallId: 'call-wf-outer-only', toolName: 'workflow-child', args: wfArgs },
            resumeData: undefined,
            suspendData: {
              version: 1,
              type: 'suspension',
              originRunId: RUN_ID,
              runId: RUN_ID,
              suspendedToolRunId: 'inner-wf-child-run',
              iterationCount: 0,
              stepId: 'durable-tool-call',
              toolCallId: 'call-wf-outer-only',
              toolName: 'workflow-child',
              args: wfArgs,
              identityDigest: wfDigest,
            },
            suspend: vi.fn(),
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-wf-delegated',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => ({}),
            [PUBSUB_SYMBOL]: pubsub,
          });
          expect(wfUndefOut.error).toBeUndefined();
          expect(wfUndefOut.result).toEqual({ runId: 'inner-wf-child-run', result: 'wf-resumed-ok' });
          expect(wfStartSpy).not.toHaveBeenCalled();
          expect(wfResumeSpy).toHaveBeenCalledTimes(1);
          expect(wfCreatedRunIds).toEqual(['inner-wf-child-run']);

          // 12) Malformed fresh-turn record missing runId/originRunId (delegatedRunId only)
          //     must fail closed instead of matching undefined === undefined.
          const malformedDigest = createToolCallIdentityDigest({
            toolCallId: 'call-malformed-deleg',
            toolName: 'agent-malformed',
            args: { prompt: 'hi' },
          });
          const malformedList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          malformedList.add(
            {
              id: 'msg-malformed-deleg',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                metadata: {
                  suspendedTools: {
                    'call-malformed-deleg': {
                      version: 1,
                      delegatedRunId: 'inner-malformed',
                      iterationCount: 0,
                      stepId: 'durable-tool-call',
                      toolCallId: 'call-malformed-deleg',
                      toolName: 'agent-malformed',
                      identityDigest: malformedDigest,
                      type: 'suspension',
                    },
                  },
                },
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-malformed-deleg',
                      toolName: 'agent-malformed',
                      args: { prompt: 'hi' },
                    },
                  },
                ],
              },
            },
            'memory',
          );
          const malformedExecSpy = vi.fn(async () => 'should-not-run');
          globalRunRegistry.set(RUN_ID, {
            runtimeBindingId: 'binding-malformed-deleg',
            messageList: malformedList,
            saveQueueManager: { flushMessages: vi.fn(async () => {}) },
            tools: { 'agent-malformed': { id: 'agent-malformed', execute: malformedExecSpy } },
            model: {},
            outputProcessors: [],
            processorStates: new Map(),
          } as unknown as RunRegistryEntry);
          const malformedOut = await (step as any).execute({
            inputData: {
              toolCallId: 'call-malformed-new',
              toolName: 'agent-malformed',
              args: {
                prompt: 'hi',
                suspendedToolCallId: 'call-malformed-deleg',
                suspendedToolRunId: 'inner-malformed',
                resumeData: { ok: true },
              },
            },
            suspend: vi.fn(),
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-malformed-deleg',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => ({}),
            [PUBSUB_SYMBOL]: pubsub,
          });
          expect(malformedOut.error?.name).toBe('DurableResumeValidationError');
          expect(malformedExecSpy).not.toHaveBeenCalled();

          // 13) Deferred fresh-turn background resume:
          //     (a) second-suspend bg resume(taskId, undefined) must NOT replay outer resumeData
          //         or outer suspendedToolRunId, and must deliver the second suspension's payload;
          //     (b) deferred completion must settle BOTH the fresh-turn toolCallId AND the
          //         original resumeTargetToolCallId (metadataToolCallId) in messageList.
          const bgDefArgs = { prompt: 'multi-step-bg' };
          const bgDefDigest = createToolCallIdentityDigest({
            toolCallId: 'call-orig-deferred',
            toolName: 'agent-deferred-bg',
            args: bgDefArgs,
          });
          const bgDefList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          bgDefList.add(
            {
              id: 'msg-orig-deferred',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                metadata: {
                  suspendedTools: {
                    'call-orig-deferred': {
                      version: 1,
                      originRunId: 'prior-run-deferred',
                      runId: 'prior-run-deferred',
                      delegatedRunId: 'inner-deferred-1',
                      iterationCount: 0,
                      stepId: 'durable-tool-call',
                      toolCallId: 'call-orig-deferred',
                      toolName: 'agent-deferred-bg',
                      identityDigest: bgDefDigest,
                      suspendPayload: { prompt: 'initial-prompt' },
                      type: 'suspension',
                    },
                  },
                },
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-orig-deferred',
                      toolName: 'agent-deferred-bg',
                      args: bgDefArgs,
                    },
                  },
                ],
              },
            },
            'memory',
          );
          bgDefList.add(
            {
              id: 'msg-user-deferred',
              role: 'user',
              createdAt: new Date(1500),
              content: { format: 2, parts: [{ type: 'text', text: 'please continue' }] },
            },
            'input',
          );
          bgDefList.add(
            {
              id: 'msg-new-deferred',
              role: 'assistant',
              createdAt: new Date(2000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-new-deferred',
                      toolName: 'agent-deferred-bg',
                      args: bgDefArgs,
                    },
                  },
                ],
              },
            },
            'response',
          );
          const bgDefAttempts: Array<{
            args: any;
            resumeData: unknown;
            suspendPayload: unknown;
            suspendedToolRunId: unknown;
          }> = [];
          const bgDefTool = {
            id: 'agent-deferred-bg',
            backgroundConfig: { enabled: true, defaultDisposition: 'deferred' as const },
            execute: async (receivedArgs: any, ctx: any) => {
              bgDefAttempts.push({
                args: receivedArgs,
                resumeData: ctx?.resumeData,
                suspendPayload: ctx?.suspendPayload,
                suspendedToolRunId: ctx?.suspendedToolRunId,
              });
              if (bgDefAttempts.length === 1) {
                await ctx?.suspend?.({ step: 'second-pause' });
                return undefined;
              }
              return 'deferred-second-resume-done';
            },
          };
          globalRunRegistry.set(
            RUN_ID,
            {
              runtimeBindingId: 'binding-deferred-bg',
              messageList: bgDefList,
              backgroundTaskManager: bgMgr,
              backgroundTasksConfig: { enabled: true },
              saveQueueManager: { flushMessages: vi.fn(async () => {}) },
              tools: { 'agent-deferred-bg': bgDefTool },
              model: {},
              outputProcessors: [],
              processorStates: new Map(),
            } as unknown as RunRegistryEntry,
            bgMastra,
          );
          const bgDefStepOut = await (step as any).execute({
            inputData: {
              toolCallId: 'call-new-deferred',
              toolName: 'agent-deferred-bg',
              args: {
                ...bgDefArgs,
                suspendedToolCallId: 'call-orig-deferred',
                suspendedToolRunId: 'inner-deferred-1',
                resumeData: { answer: 'first-answer' },
              },
            },
            suspend: vi.fn(),
            mastra: bgMastra,
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-deferred-bg',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => ({}),
            [PUBSUB_SYMBOL]: pubsub,
          });
          expect(bgDefStepOut.resumeTargetToolCallId).toBe('call-orig-deferred');
          const bgDefTaskId = (bgDefStepOut.providerMetadata as any)?.mastra?.backgroundTask?.taskId as string;
          expect(bgDefTaskId).toBeTruthy();

          // Wait until attempt 1 has persisted its second suspension:
          await vi.waitFor(
            async () => {
              const t = await bgMgr.getTask(bgDefTaskId);
              expect(t?.status).toBe('suspended');
            },
            { timeout: 3000 },
          );
          expect(bgDefAttempts).toHaveLength(1);
          expect(bgDefAttempts[0]).toMatchObject({
            resumeData: { answer: 'first-answer' },
            suspendPayload: { prompt: 'initial-prompt' },
            suspendedToolRunId: 'inner-deferred-1',
          });

          // Simulate llm-mapping writing the 'running' placeholder onto both IDs before completion:
          for (const id of ['call-orig-deferred', 'call-new-deferred']) {
            bgDefList.updateToolInvocation({
              type: 'tool-invocation',
              toolInvocation: {
                state: 'result',
                toolCallId: id,
                toolName: 'agent-deferred-bg',
                args: bgDefArgs,
                result: { status: 'running', taskId: bgDefTaskId },
              },
              providerMetadata: {
                mastra: { backgroundTask: { taskId: bgDefTaskId, status: 'running' } },
              } as any,
            });
          }

          // Resume the suspended background task with undefined payload:
          await bgMgr.resume(bgDefTaskId, undefined);
          await vi.waitFor(
            async () => {
              const t = await bgMgr.getTask(bgDefTaskId);
              expect(t?.status).toBe('completed');
            },
            { timeout: 3000 },
          );
          expect(bgDefAttempts).toHaveLength(2);
          // Attempt 2 must NOT replay outer resumeData or outer suspendedToolRunId:
          expect(bgDefAttempts[1].resumeData).toBeUndefined();
          expect(bgDefAttempts[1].suspendPayload).toEqual({ step: 'second-pause' });
          expect(bgDefAttempts[1].suspendedToolRunId).toBeUndefined();
          expect(bgDefAttempts[1].args.suspendedToolRunId).toBeUndefined();

          // Both the fresh-turn invocation AND original resumeTargetToolCallId must be settled:
          await vi.waitFor(
            () => {
              const origPart = bgDefList.get.all
                .db()
                .find(m => m.id === 'msg-orig-deferred')
                ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
              const newPart = bgDefList.get.all
                .db()
                .find(m => m.id === 'msg-new-deferred')
                ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
              expect(origPart?.providerMetadata?.mastra?.backgroundTask?.status).toBe('completed');
              expect(origPart?.toolInvocation?.result).toBe('deferred-second-resume-done');
              expect(newPart?.providerMetadata?.mastra?.backgroundTask?.status).toBe('completed');
              expect(newPart?.toolInvocation?.result).toBe('deferred-second-resume-done');
            },
            { timeout: 3000 },
          );

          // 14) Real Agent.listWorkflowTools workflow-* wrapper running in background must persist
          //     its child runId across multiple suspensions (including payload-free resume(undefined))
          //     and call run.resume() instead of restarting run.start().
          let bgWfResumeCount = 0;
          const bgWfStartSpy = vi.fn(async () => ({
            status: 'suspended',
            suspended: [['step-1']],
            suspendPayload: { ask: 'wf-first' },
            steps: { 'step-1': { status: 'suspended', suspendPayload: { ask: 'wf-first' } } },
          }));
          const bgWfResumePayloads: unknown[] = [];
          const bgWfResumeSpy = vi.fn(async ({ resumeData: rd }: { resumeData?: unknown }) => {
            bgWfResumeCount += 1;
            bgWfResumePayloads.push(rd);
            if (bgWfResumeCount === 1) {
              return {
                status: 'suspended',
                suspended: [['step-2']],
                suspendPayload: { ask: 'wf-second' },
                steps: { 'step-2': { status: 'suspended', suspendPayload: { ask: 'wf-second' } } },
              };
            }
            return { status: 'success', result: 'wf-bg-completed' };
          });
          const bgWfCreatedRunIds: string[] = [];
          const bgChildWorkflow = {
            id: 'bgchild',
            description: 'Background child workflow',
            steps: { 'step-1': {}, 'step-2': {} },
            createRun: vi.fn(async ({ runId: childRunId }: { runId: string }) => {
              bgWfCreatedRunIds.push(childRunId);
              return {
                runId: childRunId,
                start: bgWfStartSpy,
                resume: bgWfResumeSpy,
                cancel: vi.fn(async () => {}),
              };
            }),
          };
          const bgWfAgent = new Agent({
            id: 'bg-wf-agent',
            name: 'bg-wf-agent',
            instructions: 'test',
            model: wfStubModel,
            workflows: { bgchild: bgChildWorkflow as any },
          });
          const bgWfTools = await (bgWfAgent as any).listWorkflowTools({
            runId: RUN_ID,
            requestContext: new RequestContext(),
            methodType: 'generate',
            getModel: async () => wfStubModel,
            getMemory: async () => undefined,
          });
          (bgWfTools['workflow-bgchild'] as any).backgroundConfig = {
            enabled: true,
            defaultDisposition: 'deferred',
          };
          const bgWfList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          bgWfList.add(
            {
              id: 'msg-bg-wf',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-bg-wf',
                      toolName: 'workflow-bgchild',
                      args: { inputData: { x: 1 } },
                    },
                  },
                ],
              },
            },
            'response',
          );
          globalRunRegistry.set(
            RUN_ID,
            {
              runtimeBindingId: 'binding-bg-wf',
              messageList: bgWfList,
              backgroundTaskManager: bgMgr,
              backgroundTasksConfig: { enabled: true },
              saveQueueManager: { flushMessages: vi.fn(async () => {}) },
              tools: bgWfTools,
              model: wfStubModel,
              outputProcessors: [],
              processorStates: new Map(),
            } as unknown as RunRegistryEntry,
            bgMastra,
          );
          const bgWfOut = await (step as any).execute({
            inputData: {
              toolCallId: 'call-bg-wf',
              toolName: 'workflow-bgchild',
              args: { inputData: { x: 1 } },
            },
            suspend: vi.fn(),
            mastra: bgMastra,
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-bg-wf',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => ({}),
            [PUBSUB_SYMBOL]: pubsub,
          });
          const bgWfTaskId = (bgWfOut.providerMetadata as any)?.mastra?.backgroundTask?.taskId as string;
          expect(bgWfTaskId).toBeTruthy();
          await vi.waitFor(async () => expect((await bgMgr.getTask(bgWfTaskId))?.status).toBe('suspended'), {
            timeout: 3000,
          });
          expect(bgWfStartSpy).toHaveBeenCalledTimes(1);
          expect(bgWfCreatedRunIds).toHaveLength(1);
          const originalChildRunId = bgWfCreatedRunIds[0]!;

          // First resume with payload -> resumes the SAME child run ID and suspends a second time:
          await bgMgr.resume(bgWfTaskId, { step1: 'yes' });
          await vi.waitFor(
            async () => {
              const t = await bgMgr.getTask(bgWfTaskId);
              expect(t?.status).toBe('suspended');
              expect(bgWfResumeCount).toBe(1);
            },
            { timeout: 3000 },
          );
          expect(bgWfStartSpy).toHaveBeenCalledTimes(1);
          expect(bgWfCreatedRunIds).toEqual([originalChildRunId, originalChildRunId]);

          // Second resume with undefined payload -> STILL resumes the SAME child run ID (no restart!):
          await bgMgr.resume(bgWfTaskId, undefined);
          await vi.waitFor(async () => expect((await bgMgr.getTask(bgWfTaskId))?.status).toBe('completed'), {
            timeout: 3000,
          });
          expect(bgWfStartSpy).toHaveBeenCalledTimes(1);
          expect(bgWfResumeSpy).toHaveBeenCalledTimes(2);
          expect(bgWfResumePayloads).toEqual([{ step1: 'yes' }, undefined]);
          expect(bgWfCreatedRunIds).toEqual([originalChildRunId, originalChildRunId, originalChildRunId]);

          // 15) Target-bound background settlement, idempotency without primary, and detached
          //     pre-resume snapshot retirement through the actual durable llm-mapping step.
          const boundList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          boundList.add(
            {
              id: 'msg-auth-orig',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                metadata: {
                  suspendedTools: {
                    'call-shared-target': {
                      version: 1,
                      originRunId: 'prior-run-bound',
                      runId: 'prior-run-bound',
                      toolCallId: 'call-shared-target',
                      toolName: 'boundTool',
                      type: 'suspension',
                    },
                  },
                },
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-shared-target',
                      toolName: 'boundTool',
                      args: {},
                    },
                  },
                  {
                    type: 'data-tool-call-suspended',
                    data: {
                      version: 1,
                      originRunId: 'prior-run-bound',
                      runId: 'prior-run-bound',
                      toolCallId: 'call-shared-target',
                      toolName: 'boundTool',
                      type: 'suspension',
                    },
                  } as any,
                ],
              },
            },
            'memory',
          );
          boundList.add(
            {
              id: 'msg-user-between',
              role: 'user',
              createdAt: new Date(1500),
              content: { format: 2, parts: [{ type: 'text', text: 'next' }] },
            },
            'input',
          );
          // A newer unrelated dispatch reusing the same call ID with a DIFFERENT taskId:
          boundList.add(
            {
              id: 'msg-newer-unrelated',
              role: 'assistant',
              createdAt: new Date(2000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'result',
                      toolCallId: 'call-shared-target',
                      toolName: 'boundTool',
                      args: {},
                      result: { status: 'running', taskId: 'unrelated-task-999' },
                    },
                    providerMetadata: {
                      mastra: { backgroundTask: { taskId: 'unrelated-task-999', status: 'running' } },
                    } as any,
                  },
                ],
              },
            },
            'memory',
          );
          const boundFlush = vi.fn(async () => {});
          // Target-only settlement (primary call-fresh-999 is not in boundList yet, e.g. cross-worker):
          await applyBackgroundToolResult({
            params: {
              status: 'completed',
              result: 'auth-target-settled',
              toolCallId: 'call-fresh-999',
              toolName: 'boundTool',
              runId: RUN_ID,
              taskId: 'task-bound-1',
            },
            currentRunId: RUN_ID,
            hasResumeData: true,
            args: {},
            messageList: boundList,
            baseProviderMetadata: undefined,
            resumeTargetToolCallId: 'call-shared-target',
            resumeTargetMessageId: 'msg-auth-orig',
            flush: boundFlush,
          });
          expect(boundFlush).toHaveBeenCalledTimes(1);
          // Authenticated original message settled; newer unrelated dispatch untouched!
          const authOrigPart = boundList.get.all
            .db()
            .find(m => m.id === 'msg-auth-orig')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          const unrelatedPart = boundList.get.all
            .db()
            .find(m => m.id === 'msg-newer-unrelated')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          expect(authOrigPart?.providerMetadata?.mastra?.backgroundTask).toEqual({
            taskId: 'task-bound-1',
            status: 'completed',
          });
          expect(authOrigPart?.toolInvocation?.result).toBe('auth-target-settled');
          expect(unrelatedPart?.providerMetadata?.mastra?.backgroundTask).toEqual({
            taskId: 'unrelated-task-999',
            status: 'running',
          });

          // Redelivery with target already settled and primary absent must be a no-op (idempotent):
          await applyBackgroundToolResult({
            params: {
              status: 'completed',
              result: 'auth-target-settled',
              toolCallId: 'call-fresh-999',
              toolName: 'boundTool',
              runId: RUN_ID,
              taskId: 'task-bound-1',
            },
            currentRunId: RUN_ID,
            hasResumeData: true,
            args: {},
            messageList: boundList,
            baseProviderMetadata: undefined,
            resumeTargetToolCallId: 'call-shared-target',
            resumeTargetMessageId: 'msg-auth-orig',
            flush: boundFlush,
          });
          expect(boundFlush).toHaveBeenCalledTimes(1);

          // Now run actual durable llm-mapping with a detached pre-resume snapshot that STILL has
          // suspendedTools['call-shared-target'] and call-fresh-999 in state:'call', while
          // registryEntry.messageList only had the target (`call-shared-target`) settled:
          const preResumeSnapshotList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          preResumeSnapshotList.add(
            {
              id: 'msg-auth-orig',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                metadata: {
                  suspendedTools: {
                    'call-shared-target': {
                      version: 1,
                      originRunId: 'prior-run-bound',
                      runId: 'prior-run-bound',
                      toolCallId: 'call-shared-target',
                      toolName: 'boundTool',
                      type: 'suspension',
                    },
                  },
                },
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-shared-target',
                      toolName: 'boundTool',
                      args: {},
                    },
                  },
                  {
                    type: 'data-tool-call-suspended',
                    data: {
                      version: 1,
                      originRunId: 'prior-run-bound',
                      runId: 'prior-run-bound',
                      toolCallId: 'call-shared-target',
                      toolName: 'boundTool',
                      type: 'suspension',
                    },
                  } as any,
                ],
              },
            },
            'memory',
          );
          preResumeSnapshotList.add(
            {
              id: 'msg-user-fresh',
              role: 'user',
              createdAt: new Date(1500),
              content: { format: 2, parts: [{ type: 'text', text: 'resume now' }] },
            },
            'input',
          );
          preResumeSnapshotList.add(
            {
              id: 'msg-fresh-turn',
              role: 'assistant',
              createdAt: new Date(2000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-fresh-999',
                      toolName: 'boundTool',
                      args: {},
                    },
                  },
                ],
              },
            },
            'response',
          );
          const preResumeSnapshot = preResumeSnapshotList.serialize();
          globalRunRegistry.set(
            RUN_ID,
            {
              runtimeBindingId: 'binding-mapping-bound',
              messageList: boundList,
              saveQueueManager: { flushMessages: vi.fn(async () => {}) },
              tools: { boundTool: { id: 'boundTool' } },
              model: wfStubModel,
              outputProcessors: [],
              processorStates: new Map(),
            } as unknown as RunRegistryEntry,
            bgMastra,
          );
          const mappingStep = createDurableLLMMappingStep();
          const mappingStateStore: Record<string, unknown> = { messageListState: preResumeSnapshot };
          await (mappingStep as any).execute({
            inputData: {
              runId: RUN_ID,
              agentId: 'agent-1',
              messageId: 'msg-fresh-turn',
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
              llmOutput: {
                messageListState: preResumeSnapshot,
                stepResult: { reason: 'tool-calls', isContinued: true },
                toolCalls: [{ toolCallId: 'call-fresh-999', toolName: 'boundTool', args: {} }],
                usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              },
              toolResults: [
                {
                  toolCallId: 'call-fresh-999',
                  toolName: 'boundTool',
                  args: {},
                  resumeTargetToolCallId: 'call-shared-target',
                  resumeTargetMessageId: 'msg-auth-orig',
                  retiredToolMetadata: [
                    {
                      type: 'suspension',
                      toolCallId: 'call-shared-target',
                      toolName: 'boundTool',
                      originRunId: 'prior-run-bound',
                    },
                  ],
                  result: { status: 'running', taskId: 'task-bound-1' },
                  providerMetadata: {
                    mastra: { backgroundTask: { taskId: 'task-bound-1', status: 'running' } },
                  },
                },
              ],
            },
            mastra: bgMastra,
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-mapping-bound',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => mappingStateStore,
            setState: async (next: Record<string, unknown>) => {
              Object.assign(mappingStateStore, next);
            },
            [PUBSUB_SYMBOL]: pubsub,
          });
          // Detached snapshot's suspendedTools must be retired and data part marked resumed: true!
          const mappedOrigMsg = boundList.get.all.db().find(m => m.id === 'msg-auth-orig');
          expect((mappedOrigMsg?.content.metadata as any)?.suspendedTools).toBeUndefined();
          const mappedSuspendedPart = mappedOrigMsg?.content.parts?.find(
            (p: any) => p?.type === 'data-tool-call-suspended',
          ) as any;
          expect(mappedSuspendedPart?.data?.resumed).toBe(true);
          // BOTH call-shared-target AND call-fresh-999 must be completed (never overwritten to 'running'):
          const mappedOrigTool = mappedOrigMsg?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          const mappedFreshTool = boundList.get.all
            .db()
            .find(m => m.id === 'msg-fresh-turn')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          expect(mappedOrigTool?.providerMetadata?.mastra?.backgroundTask?.status).toBe('completed');
          expect(mappedOrigTool?.toolInvocation?.result).toBe('auth-target-settled');
          expect(mappedFreshTool?.providerMetadata?.mastra?.backgroundTask?.status).toBe('completed');
          expect(mappedFreshTool?.toolInvocation?.result).toBe('auth-target-settled');

          // 16) Verify:
          //     (a) foreign-primary-only list never overwrites the unrelated task's invocation;
          //     (b) authenticated target carrying prior background task T1 is settled by fresh-turn task T2;
          //     (c) normal 'running' placeholder commit in llm-mapping scopes to resumeTargetMessageId
          //         and preserves a newer unrelated dispatch reusing the same call ID;
          //     (d) suspendEnvelope preserves primitive & array payloads beside bridged child runId;
          //     (e) fresh-turn resume reusing the original toolCallId retains resumeTargetMessageId.
          const foreignOnlyList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          foreignOnlyList.add(
            {
              id: 'msg-foreign-only',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'result',
                      toolCallId: 'call-reused-primary',
                      toolName: 'boundTool',
                      args: {},
                      result: 'keep-foreign-result',
                    },
                    providerMetadata: {
                      mastra: { backgroundTask: { taskId: 'foreign-task-1', status: 'completed' } },
                    } as any,
                  },
                ],
              },
            },
            'memory',
          );
          await applyBackgroundToolResult({
            params: {
              status: 'completed',
              result: 'new-task-result',
              toolCallId: 'call-reused-primary',
              toolName: 'boundTool',
              runId: RUN_ID,
              taskId: 'new-task-2',
            },
            currentRunId: RUN_ID,
            hasResumeData: false,
            args: {},
            messageList: foreignOnlyList,
            baseProviderMetadata: undefined,
            flush: vi.fn(async () => {}),
          });
          const untouchedForeign = foreignOnlyList.get.all
            .db()
            .find(m => m.id === 'msg-foreign-only')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          expect(untouchedForeign?.providerMetadata?.mastra?.backgroundTask?.taskId).toBe('foreign-task-1');
          expect(untouchedForeign?.toolInvocation?.result).toBe('keep-foreign-result');
          const standaloneNewTask = foreignOnlyList.get.all
            .db()
            .filter(m => m.id !== 'msg-foreign-only')
            .flatMap(m => m.content.parts ?? [])
            .find((p: any) => p?.providerMetadata?.mastra?.backgroundTask?.taskId === 'new-task-2') as any;
          expect(standaloneNewTask?.toolInvocation?.result).toBe('new-task-result');

          // Also verify an unrelated completed synchronous invocation (no backgroundTask) is never overwritten:
          const syncOnlyList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          syncOnlyList.add(
            {
              id: 'msg-sync-prior',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'result',
                      toolCallId: 'call-reused-sync',
                      toolName: 'boundTool',
                      args: {},
                      result: 'keep-sync-result',
                    },
                  },
                ],
              },
            },
            'memory',
          );
          await applyBackgroundToolResult({
            params: {
              status: 'completed',
              result: 'bg-task-new-result',
              toolCallId: 'call-reused-sync',
              toolName: 'boundTool',
              runId: RUN_ID,
              taskId: 'bg-task-sync-clash',
            },
            currentRunId: RUN_ID,
            hasResumeData: false,
            args: {},
            messageList: syncOnlyList,
            baseProviderMetadata: undefined,
            flush: vi.fn(async () => {}),
          });
          const untouchedSync = syncOnlyList.get.all
            .db()
            .find(m => m.id === 'msg-sync-prior')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          expect(untouchedSync?.toolInvocation?.result).toBe('keep-sync-result');
          expect(untouchedSync?.providerMetadata?.mastra?.backgroundTask).toBeUndefined();
          const appendedBgSync = syncOnlyList.get.all
            .db()
            .filter(m => m.id !== 'msg-sync-prior')
            .flatMap(m => m.content.parts ?? [])
            .find((p: any) => p?.providerMetadata?.mastra?.backgroundTask?.taskId === 'bg-task-sync-clash') as any;
          expect(appendedBgSync?.toolInvocation?.result).toBe('bg-task-new-result');

          // (b) Authenticated target with prior suspended task T1 settled by new fresh-turn task T2:
          const t1t2List = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          t1t2List.add(
            {
              id: 'msg-t1-orig',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'result',
                      toolCallId: 'call-t1',
                      toolName: 'boundTool',
                      args: {},
                      result: { status: 'running', taskId: 'T1' },
                    },
                    providerMetadata: {
                      mastra: { backgroundTask: { taskId: 'T1', status: 'running' } },
                    } as any,
                  },
                ],
              },
            },
            'memory',
          );
          t1t2List.add(
            {
              id: 'msg-t2-user',
              role: 'user',
              createdAt: new Date(1500),
              content: { format: 2, parts: [{ type: 'text', text: 'resume' }] },
            },
            'input',
          );
          t1t2List.add(
            {
              id: 'msg-t2-new',
              role: 'assistant',
              createdAt: new Date(2000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-t2',
                      toolName: 'boundTool',
                      args: {},
                    },
                  },
                ],
              },
            },
            'response',
          );
          await applyBackgroundToolResult({
            params: {
              status: 'completed',
              result: 't2-settled',
              toolCallId: 'call-t2',
              toolName: 'boundTool',
              runId: RUN_ID,
              taskId: 'T2',
            },
            currentRunId: RUN_ID,
            hasResumeData: true,
            args: {},
            messageList: t1t2List,
            baseProviderMetadata: undefined,
            resumeTargetToolCallId: 'call-t1',
            resumeTargetMessageId: 'msg-t1-orig',
            flush: vi.fn(async () => {}),
          });
          const settledT1 = t1t2List.get.all
            .db()
            .find(m => m.id === 'msg-t1-orig')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          expect(settledT1?.providerMetadata?.mastra?.backgroundTask).toEqual({ taskId: 'T2', status: 'completed' });
          expect(settledT1?.toolInvocation?.result).toBe('t2-settled');

          // (c) Normal 'running' placeholder commit in llm-mapping with newer unrelated message in snapshot:
          const runningSnapList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          runningSnapList.add(
            {
              id: 'msg-auth-still-running',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-shared-running',
                      toolName: 'boundTool',
                      args: {},
                    },
                  },
                ],
              },
            },
            'memory',
          );
          runningSnapList.add(
            {
              id: 'msg-u1',
              role: 'user',
              createdAt: new Date(1200),
              content: { format: 2, parts: [{ type: 'text', text: 'turn 2' }] },
            },
            'input',
          );
          runningSnapList.add(
            {
              id: 'msg-unrelated-newer-running',
              role: 'assistant',
              createdAt: new Date(1500),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'result',
                      toolCallId: 'call-shared-running',
                      toolName: 'boundTool',
                      args: {},
                      result: 'keep-newer-unrelated',
                    },
                    providerMetadata: {
                      mastra: { backgroundTask: { taskId: 'unrelated-task-777', status: 'completed' } },
                    } as any,
                  },
                ],
              },
            },
            'memory',
          );
          runningSnapList.add(
            {
              id: 'msg-u2',
              role: 'user',
              createdAt: new Date(1800),
              content: { format: 2, parts: [{ type: 'text', text: 'turn 3' }] },
            },
            'input',
          );
          runningSnapList.add(
            {
              id: 'msg-fresh-still-running',
              role: 'assistant',
              createdAt: new Date(2000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-shared-running',
                      toolName: 'boundTool',
                      args: {},
                    },
                  },
                ],
              },
            },
            'response',
          );
          const runningSnap = runningSnapList.serialize();
          const runningLiveList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          globalRunRegistry.set(
            RUN_ID,
            {
              runtimeBindingId: 'binding-mapping-running',
              messageList: runningLiveList,
              saveQueueManager: { flushMessages: vi.fn(async () => {}) },
              tools: { boundTool: { id: 'boundTool' } },
              model: wfStubModel,
              outputProcessors: [],
              processorStates: new Map(),
            } as unknown as RunRegistryEntry,
            bgMastra,
          );
          const runningStateStore: Record<string, unknown> = { messageListState: runningSnap };
          await (mappingStep as any).execute({
            inputData: {
              runId: RUN_ID,
              agentId: 'agent-1',
              messageId: 'msg-fresh-still-running',
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
              llmOutput: {
                messageListState: runningSnap,
                stepResult: { reason: 'tool-calls', isContinued: true },
                toolCalls: [{ toolCallId: 'call-shared-running', toolName: 'boundTool', args: {} }],
                usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              },
              toolResults: [
                {
                  toolCallId: 'call-shared-running',
                  toolName: 'boundTool',
                  args: {},
                  resumeTargetToolCallId: 'call-shared-running',
                  resumeTargetMessageId: 'msg-auth-still-running',
                  result: { status: 'running', taskId: 'task-running-new' },
                  providerMetadata: {
                    mastra: { backgroundTask: { taskId: 'task-running-new', status: 'running' } },
                  },
                },
              ],
            },
            mastra: bgMastra,
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-mapping-running',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => runningStateStore,
            setState: async (next: Record<string, unknown>) => {
              Object.assign(runningStateStore, next);
            },
            [PUBSUB_SYMBOL]: pubsub,
          });
          const mappedAuthRunning = runningLiveList.get.all
            .db()
            .find(m => m.id === 'msg-auth-still-running')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          const mappedUnrelatedRunning = runningLiveList.get.all
            .db()
            .find(m => m.id === 'msg-unrelated-newer-running')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          const mappedFreshRunning = runningLiveList.get.all
            .db()
            .find(m => m.id === 'msg-fresh-still-running')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          expect(mappedAuthRunning?.providerMetadata?.mastra?.backgroundTask).toEqual({
            taskId: 'task-running-new',
            status: 'running',
          });
          expect(mappedFreshRunning?.providerMetadata?.mastra?.backgroundTask).toEqual({
            taskId: 'task-running-new',
            status: 'running',
          });
          expect(mappedUnrelatedRunning?.providerMetadata?.mastra?.backgroundTask).toEqual({
            taskId: 'unrelated-task-777',
            status: 'completed',
          });
          expect(mappedUnrelatedRunning?.toolInvocation?.result).toBe('keep-newer-unrelated');

          // (d) suspendEnvelope preserves primitive & array payloads alongside bridged child runId:
          const primEnv = suspendEnvelope('confirm-step', { ownerId: 'w1', startedAt: 10 }, 'child-wf-run-1');
          expect(toolSuspendPayload(primEnv)).toBe('confirm-step');
          expect(suspendedToolRunIdFromSuspendData(primEnv)).toBe('child-wf-run-1');
          const arrEnv = suspendEnvelope(['item-1', 'item-2'], { ownerId: 'w1', startedAt: 11 }, 'child-wf-run-2');
          expect(toolSuspendPayload(arrEnv)).toEqual(['item-1', 'item-2']);
          expect(suspendedToolRunIdFromSuspendData(arrEnv)).toBe('child-wf-run-2');
          const userKeyEnv = suspendEnvelope(
            { suspendedToolRunId: 'user-value', ok: true },
            { ownerId: 'w1', startedAt: 12 },
            'child-wf-run-3',
          );
          expect(toolSuspendPayload(userKeyEnv)).toEqual({ suspendedToolRunId: 'user-value', ok: true });
          expect(suspendedToolRunIdFromSuspendData(userKeyEnv)).toBe('child-wf-run-3');

          // (e) Real durable tool-call step on a same-toolCallId fresh-turn resume retains
          //     resumeTargetMessageId, and same-toolCallId T1->T2 settles both messages cleanly;
          //     plus llm-mapping restores a fallback-UUID terminal result onto the current message,
          //     readToolResultFromMessageList stops at a pending current call, and non-durable
          //     persistDeniedApproval scopes same-toolCallId distinct-message declines.
          const sameIdArgs = { q: 'same-id' };
          const sameIdDigest = createToolCallIdentityDigest({
            toolCallId: 'call-same-fresh',
            toolName: 'sameIdTool',
            args: sameIdArgs,
          });
          const sameIdList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          sameIdList.add(
            {
              id: 'msg-same-orig',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                metadata: {
                  suspendedTools: {
                    'call-same-fresh': {
                      version: 1,
                      originRunId: 'prior-run-same',
                      runId: 'prior-run-same',
                      iterationCount: 0,
                      stepId: 'durable-tool-call',
                      toolCallId: 'call-same-fresh',
                      toolName: 'sameIdTool',
                      identityDigest: sameIdDigest,
                      type: 'suspension',
                    },
                  },
                },
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'result',
                      toolCallId: 'call-same-fresh',
                      toolName: 'sameIdTool',
                      args: sameIdArgs,
                      result: { status: 'running', taskId: 'T1-same' },
                    },
                    providerMetadata: {
                      mastra: { backgroundTask: { taskId: 'T1-same', status: 'running' } },
                    } as any,
                  },
                ],
              },
            },
            'memory',
          );
          sameIdList.add(
            {
              id: 'msg-same-user',
              role: 'user',
              createdAt: new Date(1500),
              content: { format: 2, parts: [{ type: 'text', text: 'go' }] },
            },
            'input',
          );
          sameIdList.add(
            {
              id: 'msg-same-new',
              role: 'assistant',
              createdAt: new Date(2000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-same-fresh',
                      toolName: 'sameIdTool',
                      args: sameIdArgs,
                    },
                  },
                ],
              },
            },
            'response',
          );
          // Pending current call must stop readToolResultFromMessageList from reading the older turn's result:
          expect(readToolResultFromMessageList(sameIdList, 'call-same-fresh')).toBeUndefined();

          globalRunRegistry.set(RUN_ID, {
            runtimeBindingId: 'binding-same-fresh',
            messageList: sameIdList,
            saveQueueManager: { flushMessages: vi.fn(async () => {}) },
            tools: { sameIdTool: { id: 'sameIdTool', execute: async () => 'same-id-sync-done' } },
            model: wfStubModel,
            outputProcessors: [],
            processorStates: new Map(),
          } as unknown as RunRegistryEntry);
          const sameIdStepOut = await (step as any).execute({
            inputData: {
              toolCallId: 'call-same-fresh',
              toolName: 'sameIdTool',
              args: {
                ...sameIdArgs,
                suspendedToolCallId: 'call-same-fresh',
                suspendedToolRunId: 'prior-run-same',
                resumeData: { ok: true },
              },
            },
            suspend: vi.fn(),
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-same-fresh',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => ({}),
            [PUBSUB_SYMBOL]: pubsub,
          });
          expect(sameIdStepOut.resumeTargetToolCallId).toBe('call-same-fresh');
          expect(sameIdStepOut.resumeTargetMessageId).toBe('msg-same-orig');

          // Same-toolCallId T1->T2 background settlement resolves BOTH msg-same-orig and msg-same-new:
          await applyBackgroundToolResult({
            params: {
              status: 'completed',
              result: 't2-same-settled',
              toolCallId: 'call-same-fresh',
              toolName: 'sameIdTool',
              runId: RUN_ID,
              taskId: 'T2-same',
            },
            currentRunId: RUN_ID,
            hasResumeData: true,
            args: sameIdArgs,
            messageList: sameIdList,
            baseProviderMetadata: undefined,
            resumeTargetToolCallId: 'call-same-fresh',
            resumeTargetMessageId: 'msg-same-orig',
            flush: vi.fn(async () => {}),
          });
          const sameOrigSettled = sameIdList.get.all
            .db()
            .find(m => m.id === 'msg-same-orig')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          const sameNewSettled = sameIdList.get.all
            .db()
            .find(m => m.id === 'msg-same-new')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          expect(sameOrigSettled?.providerMetadata?.mastra?.backgroundTask).toEqual({
            taskId: 'T2-same',
            status: 'completed',
          });
          expect(sameNewSettled?.providerMetadata?.mastra?.backgroundTask).toEqual({
            taskId: 'T2-same',
            status: 'completed',
          });

          // llm-mapping restores a fallback-UUID terminal part (absent from pre-tool snapshot) onto current messageId:
          const fbSnapList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          fbSnapList.add(
            {
              id: 'msg-fb-current',
              role: 'assistant',
              createdAt: new Date(2000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-fb-uuid',
                      toolName: 'boundTool',
                      args: {},
                    },
                  },
                ],
              },
            },
            'response',
          );
          const fbLiveList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          fbLiveList.add(
            {
              id: 'msg-ephemeral-fallback-uuid',
              role: 'assistant',
              createdAt: new Date(2500),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'result',
                      toolCallId: 'call-fb-uuid',
                      toolName: 'boundTool',
                      args: {},
                      result: 'fallback-uuid-completed',
                    },
                    providerMetadata: {
                      mastra: { backgroundTask: { taskId: 'task-fb-uuid', status: 'completed' } },
                    } as any,
                  },
                ],
              },
            },
            'response',
            { merge: false },
          );
          const fbSnap = fbSnapList.serialize();
          globalRunRegistry.set(
            RUN_ID,
            {
              runtimeBindingId: 'binding-fb-uuid',
              messageList: fbLiveList,
              saveQueueManager: { flushMessages: vi.fn(async () => {}) },
              tools: { boundTool: { id: 'boundTool' } },
              model: wfStubModel,
              outputProcessors: [],
              processorStates: new Map(),
            } as unknown as RunRegistryEntry,
            bgMastra,
          );
          const fbStateStore: Record<string, unknown> = { messageListState: fbSnap };
          await (mappingStep as any).execute({
            inputData: {
              runId: RUN_ID,
              agentId: 'agent-1',
              messageId: 'msg-fb-current',
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
              llmOutput: {
                messageListState: fbSnap,
                stepResult: { reason: 'tool-calls', isContinued: true },
                toolCalls: [{ toolCallId: 'call-fb-uuid', toolName: 'boundTool', args: {} }],
                usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
              },
              toolResults: [
                {
                  toolCallId: 'call-fb-uuid',
                  toolName: 'boundTool',
                  args: {},
                  result: { status: 'running', taskId: 'task-fb-uuid' },
                  providerMetadata: {
                    mastra: { backgroundTask: { taskId: 'task-fb-uuid', status: 'running' } },
                  },
                },
              ],
            },
            mastra: bgMastra,
            requestContext: new Map(),
            getInitData: () => ({
              runId: RUN_ID,
              runtimeBindingId: 'binding-fb-uuid',
              agentId: 'agent-1',
              options: { requireToolApproval: false },
              state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
            }),
            getState: async () => fbStateStore,
            setState: async (next: Record<string, unknown>) => {
              Object.assign(fbStateStore, next);
            },
            [PUBSUB_SYMBOL]: pubsub,
          });
          const fbRestoredPart = fbLiveList.get.all
            .db()
            .find(m => m.id === 'msg-fb-current')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          expect(fbRestoredPart?.providerMetadata?.mastra?.backgroundTask).toEqual({
            taskId: 'task-fb-uuid',
            status: 'completed',
          });
          expect(fbRestoredPart?.toolInvocation?.result).toBe('fallback-uuid-completed');

          // Non-durable persistDeniedApproval scopes same-toolCallId distinct-message declines cleanly:
          const deniedList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          deniedList.add(
            {
              id: 'msg-denied-orig',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-denied-same',
                      toolName: 'sensitiveTool',
                      args: { x: 1 },
                    },
                  },
                ],
              },
            },
            'memory',
          );
          deniedList.add(
            {
              id: 'msg-denied-user',
              role: 'user',
              createdAt: new Date(1500),
              content: { format: 2, parts: [{ type: 'text', text: 'no' }] },
            },
            'input',
          );
          deniedList.add(
            {
              id: 'msg-denied-new',
              role: 'assistant',
              createdAt: new Date(2000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-denied-same',
                      toolName: 'sensitiveTool',
                      args: { x: 1 },
                    },
                  },
                ],
              },
            },
            'response',
          );
          persistDeniedApproval(
            deniedList,
            {
              toolCallId: 'call-denied-same',
              toolName: 'sensitiveTool',
              args: { x: 1 },
              resumeTargetToolCallId: 'call-denied-same',
              resumeTargetMessageId: 'msg-denied-orig',
              approval: { id: 'call-denied-same', approved: false, reason: 'User rejected' },
            },
            undefined,
            () => 'generated-denied-id',
            'msg-denied-new',
          );
          const origDeniedPart = deniedList.get.all
            .db()
            .find(m => m.id === 'msg-denied-orig')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          const newDeniedPart = deniedList.get.all
            .db()
            .find(m => m.id === 'msg-denied-new')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          expect(origDeniedPart?.toolInvocation?.state).toBe('output-denied');
          expect(newDeniedPart?.toolInvocation?.state).toBe('result');
          expect(newDeniedPart?.toolInvocation?.result).toBe('User rejected');

          // Scoped commitToolResult denied fallback preserves decision without merging onto unrelated message:
          const scopedDeniedList = new MessageList({ threadId: 'thread-1', resourceId: 'user-1' });
          scopedDeniedList.add(
            {
              id: 'msg-other-call',
              role: 'assistant',
              createdAt: new Date(1000),
              content: {
                format: 2,
                parts: [
                  {
                    type: 'tool-invocation',
                    toolInvocation: {
                      state: 'call',
                      toolCallId: 'call-missing-denied',
                      toolName: 'sensitiveTool',
                      args: {},
                    },
                  },
                ],
              },
            },
            'memory',
          );
          const deniedUpdated = commitToolResult({
            messageList: scopedDeniedList,
            outcome: {
              kind: 'denied',
              approval: { id: 'call-missing-denied', approved: false, reason: 'Denied on trimmed msg' },
            },
            toolCallId: 'call-missing-denied',
            messageId: 'msg-trimmed-away',
            toolName: 'sensitiveTool',
            toolArgs: {},
            fallbackAppend: true,
          });
          expect(deniedUpdated).toBe(false);
          const untouchedOther = scopedDeniedList.get.all
            .db()
            .find(m => m.id === 'msg-other-call')
            ?.content.parts?.find((p: any) => p?.type === 'tool-invocation') as any;
          expect(untouchedOther?.toolInvocation?.state).toBe('call');
          const fallbackDenied = scopedDeniedList.get.all
            .db()
            .filter(m => m.id !== 'msg-other-call')
            .flatMap(m => m.content.parts ?? [])
            .find((p: any) => p?.type === 'tool-invocation') as any;
          expect(fallbackDenied?.toolInvocation?.state).toBe('output-denied');
          expect(fallbackDenied?.toolInvocation?.approval?.reason).toBe('Denied on trimmed msg');
        } finally {
          globalRunRegistry.delete(RUN_ID, bgMastra);
          await bgMgr.shutdown();
          await bgMastra.stopWorkers();
        }
      } finally {
        globalRunRegistry.delete(RUN_ID);
        await pubsub.close();
      }
    });

    it('returns aborted result instead of throwing when an awaited background task is already suspended on cancellation', async () => {
      const pubsub = new EventEmitterPubSub();
      const abortController = new AbortController();
      const mastra = new Mastra({ logger: false, storage: new MockStore() });
      const manager = new BackgroundTaskManager({ enabled: true });
      await mastra.startWorkers();
      manager.__registerMastra(mastra);
      await manager.init(pubsub);
      const bgTool = {
        id: 'bgSuspendTool',
        backgroundConfig: { enabled: true, defaultDisposition: 'awaited' as const },
        execute: async (_args: unknown, ctx: any) => {
          await new Promise<void>(resolve => {
            if (ctx?.abortSignal?.aborted) return resolve();
            ctx?.abortSignal?.addEventListener('abort', () => resolve(), { once: true });
            setTimeout(resolve, 2000);
          });
          return 'done';
        },
      };
      globalRunRegistry.set(
        RUN_ID,
        {
          runtimeBindingId: 'binding-bg-susp-abort',
          abortController,
          abortSignal: abortController.signal,
          backgroundTaskManager: manager,
          backgroundTasksConfig: { enabled: true },
          tools: { bgSuspendTool: bgTool },
          model: {},
          saveQueueManager: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry,
        mastra,
      );

      // Stub manager wait to return an already-suspended task while the run aborts before toolOptions.suspend:
      const waitSpy = vi.spyOn(manager, 'waitForNextTask').mockImplementationOnce(async () => {
        abortController.abort(new Error('cancelled while awaiting suspended bg task'));
        return {
          id: 'bg-task-susp-1',
          status: 'suspended',
          toolCallId: 'call-bg-susp-abort',
          toolName: 'bgSuspendTool',
          suspendPayload: { reason: 'bg-paused' },
        } as any;
      });
      try {
        const step = createDurableToolCallStep();
        const suspend = vi.fn();
        const output = await (step as any).execute({
          inputData: { toolCallId: 'call-bg-susp-abort', toolName: 'bgSuspendTool', args: {} },
          suspend,
          mastra,
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-bg-susp-abort',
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
      } finally {
        waitSpy.mockRestore();
        globalRunRegistry.delete(RUN_ID, mastra);
        await manager.shutdown();
        await pubsub.close();
        await mastra.stopWorkers();
      }
    });

    it('serializes runAborted on unknown-tool error and client-tool onInputAvailable returns', async () => {
      const pubsub = new EventEmitterPubSub();
      const abortController = new AbortController();
      globalRunRegistry.set(RUN_ID, {
        runtimeBindingId: 'binding-early-err-abort',
        abortController,
        abortSignal: abortController.signal,
        tools: {
          clientOnly: {
            id: 'clientOnly',
            onInputAvailable: async () => {
              abortController.abort(new Error('cancelled during onInputAvailable'));
            },
          },
        },
        model: {},
        saveQueueManager: {},
        outputProcessors: [
          {
            id: 'abort-on-error-chunk',
            processOutputStream: async ({ part }: any) => {
              abortController.abort(new Error('cancelled while publishing unknown-tool error'));
              return part;
            },
          },
        ],
        processorStates: new Map(),
      } as unknown as RunRegistryEntry);

      try {
        const step = createDurableToolCallStep();
        const unknownOut = await (step as any).execute({
          inputData: { toolCallId: 'call-unknown', toolName: 'missingTool', args: {} },
          suspend: vi.fn(),
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-early-err-abort',
            agentId: 'agent-1',
            options: { requireToolApproval: false },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(unknownOut.error?.name).toBe('ToolNotFoundError');
        expect(unknownOut.runAborted).toBe(true);

        const clientCtrl = new AbortController();
        globalRunRegistry.set(RUN_ID, {
          runtimeBindingId: 'binding-client-abort',
          abortController: clientCtrl,
          abortSignal: clientCtrl.signal,
          tools: {
            clientOnly: {
              id: 'clientOnly',
              onInputAvailable: async () => {
                clientCtrl.abort(new Error('cancelled during onInputAvailable'));
              },
            },
          },
          model: {},
          saveQueueManager: {},
          outputProcessors: [],
          processorStates: new Map(),
        } as unknown as RunRegistryEntry);
        const clientOut = await (step as any).execute({
          inputData: { toolCallId: 'call-client', toolName: 'clientOnly', args: {} },
          suspend: vi.fn(),
          requestContext: new Map(),
          getInitData: () => ({
            runId: RUN_ID,
            runtimeBindingId: 'binding-client-abort',
            agentId: 'agent-1',
            options: { requireToolApproval: false },
            state: { threadId: 'thread-1', resourceId: 'user-1', threadExists: true },
          }),
          getState: async () => ({}),
          [PUBSUB_SYMBOL]: pubsub,
        });
        expect(clientOut.result).toBeUndefined();
        expect(clientOut.runAborted).toBe(true);
      } finally {
        globalRunRegistry.delete(RUN_ID);
        await pubsub.close();
      }
    });
  });
});
