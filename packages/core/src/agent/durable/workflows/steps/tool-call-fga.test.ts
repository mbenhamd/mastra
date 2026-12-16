import { describe, expect, it, vi } from 'vitest';
import type { IFGAProvider } from '../../../../auth/ee/interfaces/fga';
import { MessageList } from '../../../message-list';
import { globalRunRegistry } from '../../run-registry';
import * as resolveRuntime from '../../utils/resolve-runtime';
import { createDurableToolCallStep } from './tool-call';

vi.mock('../../utils/resolve-runtime', async () => ({
  restoreRequestContext: (
    await vi.importActual<typeof import('../../utils/resolve-runtime')>('../../utils/resolve-runtime')
  ).restoreRequestContext,
  resolveTool: vi.fn(),
  toolApprovalRequirement: vi.fn().mockResolvedValue({ required: false, reasons: [] }),
  rebuildRunToolsFromMastra: vi.fn().mockResolvedValue(undefined),
  restoreWorkerApprovalPolicy: (
    await vi.importActual<typeof import('../../utils/resolve-runtime')>('../../utils/resolve-runtime')
  ).restoreWorkerApprovalPolicy,
}));

const RUNTIME_BINDING_ID = 'durable-tool-fga-binding';
const toolApprovalRequirement = vi.mocked(resolveRuntime.toolApprovalRequirement);

function makeParams(runId: string, overrides: Record<string, any> = {}) {
  return {
    getState: async () => ({}),
    inputData: {
      toolCallId: 'call-1',
      toolName: 'secureTool',
      args: { query: 'mastra' },
    },
    mastra: { getLogger: () => undefined },
    suspend: vi.fn(),
    getInitData: () => ({
      runId,
      runtimeBindingId: RUNTIME_BINDING_ID,
      agentId: 'agent-1',
      options: {},
      state: {},
    }),
    ...overrides,
  };
}

describe('durable tool-call FGA error propagation', () => {
  it('re-throws FGADeniedError instead of serializing it as a recoverable tool error', async () => {
    const runId = 'durable-tool-fga-run';
    const denial = new Error('access denied');
    denial.name = 'FGADeniedError';
    const execute = vi.fn().mockRejectedValue(denial);
    globalRunRegistry.set(runId, { runtimeBindingId: RUNTIME_BINDING_ID, tools: { secureTool: { execute } } } as any);

    try {
      await expect((createDurableToolCallStep() as any).execute(makeParams(runId))).rejects.toThrow('access denied');
    } finally {
      globalRunRegistry.delete(runId);
    }
  });

  it('serializes non-FGA errors as recoverable tool errors', async () => {
    const runId = 'durable-tool-generic-error-run';
    const execute = vi.fn().mockRejectedValue(new Error('boom'));
    globalRunRegistry.set(runId, { runtimeBindingId: RUNTIME_BINDING_ID, tools: { secureTool: { execute } } } as any);

    try {
      const result = await (createDurableToolCallStep() as any).execute(makeParams(runId));
      expect(result.error).toMatchObject({ name: 'Error', message: 'boom' });
    } finally {
      globalRunRegistry.delete(runId);
    }
  });

  it('denies suspension-time message flushing before storage', async () => {
    const runId = 'durable-tool-memory-write-denied';
    const denial = new Error('memory write denied');
    denial.name = 'FGADeniedError';
    const require = vi.fn().mockRejectedValue(denial);
    const fgaProvider: IFGAProvider = {
      check: vi.fn(),
      require,
      filterAccessible: vi.fn(),
    };
    const flushMessages = vi.fn();
    const actor = { actorKind: 'user' } as const;
    const messageList = new MessageList({ threadId: 'thread-1', resourceId: 'resource-1' });
    messageList.add({ role: 'assistant', content: 'approval required' }, 'response');
    toolApprovalRequirement.mockResolvedValueOnce({ required: true, reasons: [] });
    globalRunRegistry.set(runId, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      tools: { secureTool: { execute: vi.fn() } },
      saveQueueManager: { flushMessages },
      memory: {},
      messageList,
    } as any);

    try {
      await expect(
        (createDurableToolCallStep() as any).execute(
          makeParams(runId, {
            mastra: { getLogger: () => undefined, getServer: () => ({ fga: fgaProvider }) },
            getInitData: () => ({
              runId,
              runtimeBindingId: RUNTIME_BINDING_ID,
              agentId: 'agent-1',
              options: { actor },
              requestContextEntries: { user: { id: 'user-1' }, organizationId: 'org-1' },
              state: { threadId: 'thread-1', resourceId: 'resource-1', threadExists: true },
            }),
          }),
        ),
      ).rejects.toBe(denial);

      expect(flushMessages).not.toHaveBeenCalled();
      expect(require).toHaveBeenCalledWith(
        { id: 'user-1' },
        expect.objectContaining({
          permission: 'memory:write',
          resource: { type: 'thread', id: 'thread-1' },
          context: expect.objectContaining({
            metadata: expect.objectContaining({ agentId: 'agent-1' }),
          }),
        }),
      );
    } finally {
      globalRunRegistry.delete(runId);
    }
  });

  it('denies suspension-time message flushing for a system actor before storage', async () => {
    const runId = 'durable-tool-memory-write-denied-system-actor';
    const denial = new Error('memory write denied');
    denial.name = 'FGADeniedError';
    const requireActor = vi.fn().mockRejectedValue(denial);
    const fgaProvider: IFGAProvider = {
      check: vi.fn(),
      require: vi.fn(),
      requireActor,
      filterAccessible: vi.fn(),
    };
    const flushMessages = vi.fn();
    const actor = { actorKind: 'system' } as const;
    const messageList = new MessageList({ threadId: 'thread-1', resourceId: 'resource-1' });
    messageList.add({ role: 'assistant', content: 'approval required' }, 'response');
    toolApprovalRequirement.mockResolvedValueOnce({ required: true, reasons: [] });
    globalRunRegistry.set(runId, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      tools: { secureTool: { execute: vi.fn() } },
      saveQueueManager: { flushMessages },
      memory: {},
      messageList,
    } as any);

    try {
      await expect(
        (createDurableToolCallStep() as any).execute(
          makeParams(runId, {
            mastra: { getLogger: () => undefined, getServer: () => ({ fga: fgaProvider }) },
            getInitData: () => ({
              runId,
              runtimeBindingId: RUNTIME_BINDING_ID,
              agentId: 'agent-1',
              options: { actor },
              requestContextEntries: { organizationId: 'org-1' },
              state: { threadId: 'thread-1', resourceId: 'resource-1', threadExists: true },
            }),
          }),
        ),
      ).rejects.toBe(denial);

      expect(flushMessages).not.toHaveBeenCalled();
      expect(requireActor).toHaveBeenCalledWith(
        actor,
        expect.objectContaining({
          permission: 'memory:write',
          resource: { type: 'thread', id: 'thread-1' },
          context: expect.objectContaining({
            metadata: expect.objectContaining({ agentId: 'agent-1' }),
          }),
        }),
      );
    } finally {
      globalRunRegistry.delete(runId);
    }
  });
});
