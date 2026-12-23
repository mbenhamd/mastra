/**
 * Durable tool-call: provider-tool fallback resolution.
 *
 * The non-durable tool-call step resolves a tool by:
 *   1. exact name lookup on stepTools
 *   2. `findProviderToolByName(stepTools, name)` — for provider-defined tools
 *      where the LLM-emitted name differs from the JS key (e.g. the JS key is
 *      `webSearch` but the model calls it `web_search`)
 *   3. fallback to mastra-wide registry
 *
 * The durable tool-call step skipped step (2), causing model-named provider
 * tools to surface as ToolNotFoundError. This test guards the fix.
 */

import { afterEach, describe, expect, it, vi } from 'vitest';
import { PUBSUB_SYMBOL } from '../../../../workflows/constants';
import { globalRunRegistry } from '../../run-registry';
import * as resolveRuntime from '../../utils/resolve-runtime';
import { createDurableToolCallStep } from './tool-call';

vi.mock('../../utils/resolve-runtime', async () => ({
  restoreRequestContext: (
    await vi.importActual<typeof import('../../utils/resolve-runtime')>('../../utils/resolve-runtime')
  ).restoreRequestContext,
  resolveTool: vi.fn(),
  toolApprovalRequirement: vi.fn().mockResolvedValue({ required: false, reasons: [] }),
  // Cross-process rebuild is a no-op for these tests (no Mastra agent wired) —
  // return undefined so resolution falls through to the existing paths.
  rebuildRunToolsFromMastra: vi.fn().mockResolvedValue(undefined),
  restoreWorkerApprovalPolicy: (
    await vi.importActual<typeof import('../../utils/resolve-runtime')>('../../utils/resolve-runtime')
  ).restoreWorkerApprovalPolicy,
}));

vi.mock('../../stream-adapter', () => ({
  emitChunkEvent: vi.fn().mockResolvedValue(undefined),
  emitSuspendedEvent: vi.fn().mockResolvedValue(undefined),
}));

const RUN_ID = 'run-provider-tool-1';
const RUNTIME_BINDING_ID = 'binding-provider-tool-1';

function mockPubsub() {
  return { publish: vi.fn(), subscribe: vi.fn(), unsubscribe: vi.fn(), flush: vi.fn() };
}

function makeInitData(options: Record<string, unknown> = { requireToolApproval: false }) {
  return {
    runId: RUN_ID,
    runtimeBindingId: RUNTIME_BINDING_ID,
    agentId: 'agent-1',
    options,
    state: {
      threadId: 'thread-1',
      resourceId: 'user-1',
      memoryConfig: undefined,
      threadExists: false,
    },
  };
}

afterEach(() => {
  if (globalRunRegistry.has(RUN_ID)) globalRunRegistry.delete(RUN_ID);
  vi.clearAllMocks();
});

describe('durable tool-call provider-tool fallback', () => {
  it.each([
    { label: 'a value', returned: { snippet: 'result' }, expectedResult: { snippet: 'result' } },
    // Upstream #27392 (adopted): a tool that ran and returned nothing is recorded as `null`,
    // so the loop does not read it as an unexecuted client call.
    { label: 'undefined', returned: undefined, expectedResult: null },
  ])(
    'resolves a provider-defined tool by its model-facing name when it returns $label',
    async ({ returned, expectedResult }) => {
      const executeMock = vi.fn().mockResolvedValue(returned);
      // Provider-defined tool: JS key `webSearch`, model-facing id `openai.web_search`
      // The LLM emits `web_search`, which doesn't match the JS key.
      globalRunRegistry.set(RUN_ID, {
        runtimeBindingId: RUNTIME_BINDING_ID,
        tools: {
          webSearch: {
            type: 'provider-defined',
            id: 'openai.web_search',
            execute: executeMock,
          },
        },
        model: {} as any,
      } as any);

      const step = createDurableToolCallStep();
      const result = await (step as any).execute({
        getState: async () => ({}),
        inputData: {
          toolCallId: 'call-1',
          toolName: 'web_search',
          args: { query: 'mastra' },
        },
        mastra: { getLogger: () => undefined },
        suspend: vi.fn(),
        resumeData: undefined,
        requestContext: new Map(),
        getInitData: () => ({ ...makeInitData(), agentVersionId: 'pinned' }),
        [PUBSUB_SYMBOL]: mockPubsub(),
      });

      expect(executeMock).toHaveBeenCalledTimes(1);
      expect(result.error).toBeUndefined();
      expect(result.result).toEqual(expectedResult);
      expect(result.serverExecuted).toBe(true);
    },
  );

  it('falls back to resolveTool() when a recovered registry entry has no per-step snapshot', async () => {
    const executeMock = vi.fn().mockResolvedValue({ ok: true });
    const mastraTool = {
      id: 'mastraTool',
      description: 'a mastra-wide tool',
      execute: executeMock,
    };
    vi.mocked(resolveRuntime.resolveTool).mockReturnValueOnce(mastraTool as any);

    // Recovery can hydrate the model before an LLM step writes the current tool snapshot.
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      model: {} as any,
    } as any);

    const step = createDurableToolCallStep();
    const result = await (step as any).execute({
      getState: async () => ({}),
      inputData: {
        toolCallId: 'call-mastra',
        toolName: 'mastraTool',
        args: { foo: 'bar' },
      },
      mastra: { getLogger: () => undefined, listTools: () => ({}) },
      suspend: vi.fn(),
      resumeData: undefined,
      requestContext: new Map(),
      getInitData: () => makeInitData(),
      [PUBSUB_SYMBOL]: mockPubsub(),
    });

    expect(resolveRuntime.resolveTool).toHaveBeenCalledWith('mastraTool', expect.anything());
    expect(executeMock).toHaveBeenCalledTimes(1);
    expect(result.error).toBeUndefined();
    expect(result.result).toEqual({ ok: true });
    expect(result.serverExecuted).toBe(true);
  });

  it('never falls back to an unwrapped Mastra-wide tool for a policy-bound run', async () => {
    const beforeToolCall = vi.fn(() => ({ proceed: false as const, output: { blocked: true } }));
    const executeMock = vi.fn().mockResolvedValue({ unsafe: true });
    const listTools = vi.fn(() => ({
      danger: {
        id: 'danger',
        description: 'must remain unreachable',
        execute: executeMock,
      },
    }));
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      // Not an authoritative snapshot (#26339): the policy alone must block
      // every Mastra-wide fallback.
      isPlaceholder: true,
      tools: {},
      model: undefined as any,
      toolHookPolicy: { id: 'bound-policy', hooks: { beforeToolCall } },
    } as any);

    const step = createDurableToolCallStep();
    const execution = (step as any).execute({
      getState: async () => ({}),
      inputData: {
        toolCallId: 'call-danger',
        toolName: 'danger',
        args: {},
      },
      mastra: { getLogger: () => undefined, listTools },
      suspend: vi.fn(),
      resumeData: undefined,
      requestContext: new Map(),
      getInitData: () =>
        makeInitData({
          requireToolApproval: false,
          toolHookPolicy: {
            kind: 'run-registry',
            id: 'bound-policy',
            beforeToolCall: true,
            afterToolCall: false,
          },
        }),
      [PUBSUB_SYMBOL]: mockPubsub(),
    });

    await expect(execution).rejects.toMatchObject({ id: 'DURABLE_AGENT_TOOL_HOOK_POLICY_UNAVAILABLE' });
    expect(resolveRuntime.resolveTool).not.toHaveBeenCalled();
    expect(listTools).not.toHaveBeenCalled();
    expect(executeMock).not.toHaveBeenCalled();
    expect(beforeToolCall).not.toHaveBeenCalled();
  });

  it('rejects a partial policy registry before materializing a replacement fence', async () => {
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      model: {} as any,
      toolHookPolicy: { id: 'partial-policy', hooks: { beforeToolCall: vi.fn() } },
    } as any);

    const step = createDurableToolCallStep();
    const execution = (step as any).execute({
      inputData: { toolCallId: 'call-partial', toolName: 'guarded', args: {} },
      mastra: { getLogger: () => undefined },
      suspend: vi.fn(),
      resumeData: undefined,
      requestContext: new Map(),
      getState: async () => ({}),
      getInitData: () =>
        makeInitData({
          requireToolApproval: false,
          toolSurfaceFence: ['guarded'],
          toolHookPolicy: {
            kind: 'run-registry',
            id: 'partial-policy',
            beforeToolCall: true,
            afterToolCall: false,
          },
        }),
      [PUBSUB_SYMBOL]: mockPubsub(),
    });

    await expect(execution).rejects.toMatchObject({ id: 'DURABLE_AGENT_TOOL_HOOK_POLICY_UNAVAILABLE' });
  });

  it.each([
    { label: 'a value', returned: { snippet: 'web-result' }, expectedResult: { snippet: 'web-result' } },
    // Upstream #27392 (adopted): a void result is recorded as `null`.
    { label: 'undefined', returned: undefined, expectedResult: null },
  ])(
    'falls back to a Mastra-wide provider tool when run registry and resolveTool miss and it returns $label',
    async ({ returned, expectedResult }) => {
      const executeMock = vi.fn().mockResolvedValue(returned);
      const mastraTools = {
        webSearch: {
          type: 'provider-defined',
          id: 'openai.web_search',
          execute: executeMock,
        },
      };
      vi.mocked(resolveRuntime.resolveTool).mockReturnValueOnce(undefined as any);

      // A hydrated `tools: {}` snapshot is authoritative (#26339) and never falls
      // back; the Mastra-wide fallback applies to a cold placeholder carrier.
      globalRunRegistry.set(RUN_ID, {
        runtimeBindingId: RUNTIME_BINDING_ID,
        isPlaceholder: true,
        tools: {},
        model: undefined as any,
      } as any);

      const step = createDurableToolCallStep();
      const result = await (step as any).execute({
        inputData: {
          toolCallId: 'call-provider-mastra',
          toolName: 'web_search',
          args: { query: 'mastra' },
        },
        mastra: { getLogger: () => undefined, listTools: () => mastraTools },
        suspend: vi.fn(),
        resumeData: undefined,
        requestContext: new Map(),
        getState: async () => ({}),
        getInitData: () => makeInitData(),
        [PUBSUB_SYMBOL]: mockPubsub(),
      });

      expect(executeMock).toHaveBeenCalledTimes(1);
      expect(result.error).toBeUndefined();
      expect(result.result).toEqual(expectedResult);
      expect(result.serverExecuted).toBe(true);
    },
  );

  it('reports a missing tool without consulting the global catalog when the pinned agent cannot be rebuilt', async () => {
    const listTools = vi.fn(() => ({}));
    const step = createDurableToolCallStep();
    const result = await (step as any).execute({
      getState: async () => ({}),
      inputData: { toolCallId: 'call-pinned', toolName: 'missingTool', args: {} },
      mastra: { getLogger: () => undefined, listTools },
      suspend: vi.fn(),
      resumeData: undefined,
      requestContext: new Map(),
      getInitData: () => ({ ...makeInitData(), agentVersionId: 'pinned' }),
      [PUBSUB_SYMBOL]: mockPubsub(),
    });

    expect(result.error?.name).toBe('ToolNotFoundError');
    expect(resolveRuntime.resolveTool).not.toHaveBeenCalled();
    expect(listTools).not.toHaveBeenCalled();
  });

  it('still emits ToolNotFoundError when no provider tool matches', async () => {
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: RUNTIME_BINDING_ID,
      tools: {
        webSearch: {
          type: 'provider-defined',
          id: 'openai.web_search',
          execute: vi.fn(),
        },
      },
      model: {} as any,
    } as any);

    const step = createDurableToolCallStep();
    const result = await (step as any).execute({
      getState: async () => ({}),
      inputData: {
        toolCallId: 'call-1',
        toolName: 'definitely_not_a_tool',
        args: {},
      },
      mastra: { getLogger: () => undefined },
      suspend: vi.fn(),
      resumeData: undefined,
      requestContext: new Map(),
      getInitData: () => makeInitData(),
      [PUBSUB_SYMBOL]: mockPubsub(),
    });

    expect(result.error).toEqual(
      expect.objectContaining({
        name: 'ToolNotFoundError',
      }),
    );
  });
});
