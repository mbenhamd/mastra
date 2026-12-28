import { describe, expect, it, vi } from 'vitest';
import { RequestContext } from '../../../request-context';
import {
  effectiveToolSetRequiresSequentialExecution,
  normalizeToolCallConcurrency,
  resolveCalledBatchToolCallConcurrency,
  resolveEmittedToolCallConcurrency,
  resolveConfiguredToolCallConcurrency,
  resolveToolCallConcurrency,
} from './tool-call-concurrency';

describe('tool call concurrency resolution', () => {
  const safeTool = {};
  const approvalTool = { requireApproval: true };
  const dynamicApprovalTool = { needsApprovalFn: () => false };
  const rawAiSdkApprovalTool = { needsApproval: () => false };
  const suspendTool = { hasSuspendSchema: true };

  it('requires sequential execution when global approval is enabled', () => {
    expect(
      effectiveToolSetRequiresSequentialExecution({
        requireToolApproval: true,
        tools: {
          safe: safeTool,
        },
        activeTools: ['safe'],
      }),
    ).toBe(true);
  });

  it('requires sequential execution when global approval is a function', () => {
    // A function policy can only be evaluated per call once args are known, so before
    // execution we conservatively force sequential to avoid approval suspensions racing.
    expect(
      effectiveToolSetRequiresSequentialExecution({
        requireToolApproval: () => false,
        tools: {
          safe: safeTool,
        },
        activeTools: ['safe'],
      }),
    ).toBe(true);
  });

  it('scans all current tools when activeTools is undefined', () => {
    expect(
      effectiveToolSetRequiresSequentialExecution({
        tools: {
          safe: safeTool,
          approval: approvalTool,
        },
        activeTools: undefined,
      }),
    ).toBe(true);
  });

  it('scans no tools when activeTools is empty', () => {
    expect(
      effectiveToolSetRequiresSequentialExecution({
        tools: {
          approval: approvalTool,
        },
        activeTools: [],
      }),
    ).toBe(false);
  });

  it('ignores inactive approval and suspension tools', () => {
    expect(
      effectiveToolSetRequiresSequentialExecution({
        tools: {
          safe: safeTool,
          approval: approvalTool,
          suspend: suspendTool,
        },
        activeTools: ['safe'],
      }),
    ).toBe(false);
  });

  it('requires sequential execution when a dynamic approval tool is active', () => {
    expect(
      effectiveToolSetRequiresSequentialExecution({
        tools: {
          safe: safeTool,
          dynamicApproval: dynamicApprovalTool,
        },
        activeTools: ['dynamicApproval'],
      }),
    ).toBe(true);
  });

  it('requires sequential execution when a raw AI SDK approval tool is active', () => {
    expect(
      effectiveToolSetRequiresSequentialExecution({
        tools: {
          safe: safeTool,
          rawApproval: rawAiSdkApprovalTool,
        },
        activeTools: ['rawApproval'],
      }),
    ).toBe(true);
  });

  it('keeps parallel tool calls concurrent when unrelated available tools can suspend', () => {
    expect(
      resolveToolCallConcurrency({
        tools: {
          subagent: safeTool,
          ask_user: suspendTool,
          submit_plan: suspendTool,
        },
        activeTools: ['subagent'],
        configuredConcurrency: 4,
      }),
    ).toBe(4);
  });

  it('ignores unknown active tool names', () => {
    expect(
      effectiveToolSetRequiresSequentialExecution({
        tools: {
          safe: safeTool,
        },
        activeTools: ['missing'],
      }),
    ).toBe(false);
  });

  it('uses the configured concurrency when the effective tool set is safe', () => {
    expect(
      resolveToolCallConcurrency({
        tools: {
          safe: safeTool,
          approval: approvalTool,
        },
        activeTools: ['safe'],
        configuredConcurrency: 4,
      }),
    ).toBe(4);
  });

  it('serializes an effective tool surface containing a permission-policy ask', () => {
    expect(
      resolveToolCallConcurrency({
        tools: {
          read: safeTool,
          write: safeTool,
        },
        activeTools: ['read', 'write'],
        permissionPolicy: toolName => (toolName === 'write' ? 'ask' : 'allow'),
        configuredConcurrency: 4,
      }),
    ).toBe(1);
  });

  it('keeps an all-allow permission-policy surface concurrent', () => {
    expect(
      resolveToolCallConcurrency({
        tools: {
          firstRead: safeTool,
          secondRead: safeTool,
        },
        activeTools: ['firstRead', 'secondRead'],
        permissionPolicy: () => 'allow',
        configuredConcurrency: 4,
      }),
    ).toBe(4);
  });

  it('fails conservatively to sequential execution when the permission policy throws', () => {
    expect(
      resolveToolCallConcurrency({
        tools: { read: safeTool },
        activeTools: ['read'],
        permissionPolicy: () => {
          throw new Error('policy unavailable');
        },
        configuredConcurrency: 4,
      }),
    ).toBe(1);
  });

  it('honors configured concurrency of one for safe tools', () => {
    expect(
      resolveToolCallConcurrency({
        tools: {
          safe: safeTool,
        },
        activeTools: ['safe'],
        configuredConcurrency: 1,
      }),
    ).toBe(1);
  });

  it('normalizes invalid configured concurrency to the default', () => {
    expect(resolveConfiguredToolCallConcurrency(undefined)).toBe(10);
    expect(resolveConfiguredToolCallConcurrency(0)).toBe(10);
    expect(resolveConfiguredToolCallConcurrency(-1)).toBe(10);
    expect(resolveConfiguredToolCallConcurrency(3)).toBe(3);
  });

  it('normalizes the object form and defaults the strategy to available', () => {
    expect(normalizeToolCallConcurrency(5)).toEqual({ limit: 5, strategy: 'available' });
    expect(normalizeToolCallConcurrency(undefined)).toEqual({ limit: 10, strategy: 'available' });
    expect(normalizeToolCallConcurrency({ limit: 8 })).toEqual({ limit: 8, strategy: 'available' });
    expect(normalizeToolCallConcurrency({ limit: 8, strategy: 'called' })).toEqual({ limit: 8, strategy: 'called' });
    expect(normalizeToolCallConcurrency({ limit: 0, strategy: 'called' })).toEqual({ limit: 10, strategy: 'called' });
  });

  describe("strategy: 'called'", () => {
    it.each([
      ['parallelizes a pure-safe batch even when an approval tool is available', 'safe', 4],
      ['serializes a batch that actually called an approval tool', 'approval', 1],
    ] as const)('%s', (_title, value, expected) => {
      expect(
        resolveToolCallConcurrency({
          tools: {
            safe: safeTool,
            approval: approvalTool,
          },
          activeTools: ['safe', 'approval'],
          configuredConcurrency: 4,
          strategy: 'called',
          calledToolNames: [value],
        }),
      ).toBe(expected);
    });

    it('serializes a batch that actually called a suspend tool', () => {
      expect(
        resolveToolCallConcurrency({
          tools: {
            safe: safeTool,
            suspend: suspendTool,
          },
          activeTools: ['safe', 'suspend'],
          configuredConcurrency: 4,
          strategy: 'called',
          calledToolNames: ['safe', 'suspend'],
        }),
      ).toBe(1);
    });

    it('serializes a called suspend tool emitted by its id rather than its registry key', () => {
      expect(
        resolveToolCallConcurrency({
          tools: {
            safe: safeTool,
            renamedSuspend: { ...suspendTool, id: 'suspend-by-id' },
          },
          configuredConcurrency: 4,
          strategy: 'called',
          calledToolNames: ['safe', 'suspend-by-id'],
        }),
      ).toBe(1);
    });

    it('serializes a called tool whose needsApprovalFn has not been evaluated', () => {
      const fnPolicyTool = { needsApprovalFn: vi.fn(async () => false) };
      expect(
        resolveToolCallConcurrency({
          tools: { safe: safeTool, fnPolicy: fnPolicyTool },
          configuredConcurrency: 4,
          strategy: 'called',
          calledToolNames: ['safe', 'fnPolicy'],
        }),
      ).toBe(1);
      expect(fnPolicyTool.needsApprovalFn).not.toHaveBeenCalled();
    });

    it('still forces sequential when run-wide requireToolApproval is set', () => {
      expect(
        resolveToolCallConcurrency({
          requireToolApproval: true,
          tools: {
            safe: safeTool,
          },
          activeTools: ['safe'],
          configuredConcurrency: 4,
          strategy: 'called',
          calledToolNames: ['safe'],
        }),
      ).toBe(1);
    });

    it('does not force sequential when no called tool names are provided', () => {
      expect(
        effectiveToolSetRequiresSequentialExecution({
          tools: {
            safe: safeTool,
            approval: approvalTool,
          },
          activeTools: ['safe', 'approval'],
          strategy: 'called',
        }),
      ).toBe(false);
    });
  });

  describe('called-batch concurrency (the tool-call step wiring)', () => {
    const tools = {
      search: safeTool,
      spawn: safeTool,
      approval: approvalTool,
      suspending: suspendTool,
      dynamic: dynamicApprovalTool,
    };

    it('keeps a safe called batch parallel even when ask/suspend tools are registered', () => {
      // The old wiring scanned the whole active set, so any surface exposing an
      // approval-family tool ran EVERY batch sequentially — including pure
      // search fan-outs and multi-spawn subagent batches that never touched an
      // approval tool.
      expect(
        resolveCalledBatchToolCallConcurrency({
          toolCalls: [{ toolName: 'search' }, { toolName: 'spawn' }, { toolName: 'search' }],
          tools,
          configuredConcurrency: 10,
        }),
      ).toBe(10);
    });

    it('serializes when the batch actually calls an approval tool', () => {
      expect(
        resolveCalledBatchToolCallConcurrency({
          toolCalls: [{ toolName: 'search' }, { toolName: 'approval' }],
          tools,
          configuredConcurrency: 10,
        }),
      ).toBe(1);
    });

    it('serializes when the batch calls a suspend-capable tool', () => {
      expect(
        resolveCalledBatchToolCallConcurrency({
          toolCalls: [{ toolName: 'suspending' }, { toolName: 'search' }],
          tools,
          configuredConcurrency: 10,
        }),
      ).toBe(1);
    });

    it('serializes when the batch calls a dynamically-approving tool', () => {
      expect(
        resolveCalledBatchToolCallConcurrency({
          toolCalls: [{ toolName: 'dynamic' }],
          tools,
          configuredConcurrency: 10,
        }),
      ).toBe(1);
    });

    it('serializes when a permission policy marks a called tool ask', () => {
      expect(
        resolveCalledBatchToolCallConcurrency({
          toolCalls: [{ toolName: 'search' }, { toolName: 'spawn' }],
          tools,
          permissionPolicy: toolName => (toolName === 'spawn' ? 'ask' : 'allow'),
          configuredConcurrency: 10,
        }),
      ).toBe(1);
    });

    it('stays sequential under a global function-valued approval policy', () => {
      expect(
        resolveCalledBatchToolCallConcurrency({
          toolCalls: [{ toolName: 'search' }],
          tools,
          requireToolApproval: () => false,
          configuredConcurrency: 10,
        }),
      ).toBe(1);
    });

    it('ignores hallucinated tool names and non-string entries', () => {
      expect(
        resolveCalledBatchToolCallConcurrency({
          toolCalls: [{ toolName: 'search' }, { toolName: 'no_such_tool' }, { toolName: 42 }, {}],
          tools,
          configuredConcurrency: 10,
        }),
      ).toBe(10);
    });
  });
});

describe('resolveEmittedToolCallConcurrency', () => {
  const base = { configuredConcurrency: 5 };
  const dynamicTool = (result: boolean | (() => never)) => ({
    // Mirrors an MCP tool built from a function policy: static flag plus the real policy.
    requireApproval: true,
    needsApprovalFn: vi.fn(async () => (typeof result === 'function' ? result() : result)),
  });

  it('runs a batch in parallel when a function policy returns false (#24232)', async () => {
    const tool = dynamicTool(false);
    const concurrency = await resolveEmittedToolCallConcurrency({
      ...base,
      strategy: 'called',
      tools: { dyn: tool, safe: {} } as any,
      toolCalls: [
        { toolName: 'dyn', args: { value: 1 } },
        { toolName: 'safe', args: {} },
      ],
    });
    expect(concurrency).toBe(5);
    expect(tool.needsApprovalFn).toHaveBeenCalledWith({ value: 1 }, expect.anything());
  });

  it('resolves called tools by id like the tool-call step', async () => {
    const concurrency = await resolveEmittedToolCallConcurrency({
      ...base,
      strategy: 'called',
      tools: { key: { id: 'aliased', requireApproval: true } } as any,
      toolCalls: [{ toolName: 'aliased', args: {} }],
    });
    expect(concurrency).toBe(1);
  });

  it('forces sequential when a called tool cannot be resolved', async () => {
    const concurrency = await resolveEmittedToolCallConcurrency({
      ...base,
      strategy: 'called',
      tools: { safe: {} } as any,
      toolCalls: [{ toolName: 'unknown', args: {} }],
    });
    expect(concurrency).toBe(1);
  });

  it('only exempts an unregistered provider-executed call under the called strategy', async () => {
    const search = { toolName: 'web_search', providerExecuted: true };
    const batch = {
      strategy: 'called' as const,
      configuredConcurrency: 2,
      tools: { read: {} },
      toolCalls: [search, { toolName: 'read' }, { toolName: 'read' }],
    };
    await expect(resolveEmittedToolCallConcurrency(batch)).resolves.toBe(2);
    await expect(resolveEmittedToolCallConcurrency({ ...batch, strategy: 'available' })).resolves.toBe(1);
    await expect(
      resolveEmittedToolCallConcurrency({
        ...batch,
        toolCalls: [...batch.toolCalls, { toolName: 'missing', providerExecuted: false }],
      }),
    ).resolves.toBe(1);
    await expect(
      resolveEmittedToolCallConcurrency({
        ...batch,
        permissionPolicy: name => (name === 'web_search' ? 'ask' : 'allow'),
      }),
    ).resolves.toBe(1);
    await expect(
      resolveEmittedToolCallConcurrency({ ...batch, tools: { ...batch.tools, web_search: { requireApproval: true } } }),
    ).resolves.toBe(1);
    await expect(
      resolveEmittedToolCallConcurrency({ ...batch, tools: { read: { hasSuspendSchema: true } } }),
    ).resolves.toBe(1);
  });

  it('forces sequential when a function policy returns true', async () => {
    const concurrency = await resolveEmittedToolCallConcurrency({
      ...base,
      strategy: 'called',
      tools: { dyn: dynamicTool(true), safe: {} } as any,
      toolCalls: [
        { toolName: 'dyn', args: {} },
        { toolName: 'safe', args: {} },
      ],
    });
    expect(concurrency).toBe(1);
  });

  it('forces sequential when a function policy throws', async () => {
    const concurrency = await resolveEmittedToolCallConcurrency({
      ...base,
      strategy: 'called',
      tools: {
        dyn: dynamicTool(() => {
          throw new Error('boom');
        }),
      } as any,
      toolCalls: [{ toolName: 'dyn', args: {} }],
    });
    expect(concurrency).toBe(1);
  });

  it('forces sequential for static approval and suspend tools', async () => {
    for (const tool of [{ requireApproval: true }, { hasSuspendSchema: true }]) {
      const concurrency = await resolveEmittedToolCallConcurrency({
        ...base,
        strategy: 'called',
        tools: { t: tool, safe: {} } as any,
        toolCalls: [
          { toolName: 't', args: {} },
          { toolName: 'safe', args: {} },
        ],
      });
      expect(concurrency).toBe(1);
    }
  });

  it('evaluates a run-wide function policy per call with args and request context', async () => {
    const requestContext = new RequestContext();
    requestContext.set('tenant', 'acme');
    const policy = vi.fn(({ toolName }: { toolName: string }) => toolName === 'danger');

    await expect(
      resolveEmittedToolCallConcurrency({
        ...base,
        strategy: 'called',
        requireToolApproval: policy,
        tools: { a: {}, b: {}, danger: {} } as any,
        toolCalls: [
          { toolName: 'a', args: { x: 1 } },
          { toolName: 'b', args: {} },
        ],
        requestContext,
      }),
    ).resolves.toBe(5);
    expect(policy).toHaveBeenCalledWith(
      expect.objectContaining({ toolName: 'a', args: { x: 1 }, requestContext: { tenant: 'acme' } }),
    );

    await expect(
      resolveEmittedToolCallConcurrency({
        ...base,
        strategy: 'called',
        requireToolApproval: policy,
        tools: { a: {}, danger: {} } as any,
        toolCalls: [
          { toolName: 'a', args: {} },
          { toolName: 'danger', args: {} },
        ],
      }),
    ).resolves.toBe(1);
  });

  describe("default 'available' strategy", () => {
    it('runs in parallel when called function policies return false (#24232)', async () => {
      const tool = dynamicTool(false);
      const verdicts = new Map<string, boolean>();
      const concurrency = await resolveEmittedToolCallConcurrency({
        ...base,
        tools: { dyn: tool, uncalledDyn: dynamicTool(true), safe: {} } as any,
        toolCalls: [
          { toolCallId: 'c1', toolName: 'dyn', args: {} },
          { toolCallId: 'c2', toolName: 'safe', args: {} },
        ],
        approvalVerdicts: verdicts,
      });
      expect(concurrency).toBe(5);
      expect(tool.needsApprovalFn).toHaveBeenCalledTimes(1);
      expect(verdicts).toEqual(
        new Map([
          ['c1', false],
          ['c2', false],
        ]),
      );
    });

    it('forces sequential when a called function policy returns true', async () => {
      const concurrency = await resolveEmittedToolCallConcurrency({
        ...base,
        tools: { dyn: dynamicTool(true), safe: {} } as any,
        toolCalls: [
          { toolName: 'dyn', args: {} },
          { toolName: 'safe', args: {} },
        ],
      });
      expect(concurrency).toBe(1);
    });

    it('evaluates a run-wide function policy per call', async () => {
      const policy = vi.fn(({ toolName }: { toolName: string }) => toolName === 'danger');
      const tools = { a: {}, b: {}, danger: {} } as any;
      await expect(
        resolveEmittedToolCallConcurrency({
          ...base,
          requireToolApproval: policy,
          tools,
          toolCalls: [
            { toolName: 'a', args: {} },
            { toolName: 'b', args: {} },
          ],
        }),
      ).resolves.toBe(5);
      await expect(
        resolveEmittedToolCallConcurrency({
          ...base,
          requireToolApproval: policy,
          tools,
          toolCalls: [
            { toolName: 'a', args: {} },
            { toolName: 'danger', args: {} },
          ],
        }),
      ).resolves.toBe(1);
    });

    it('still forces sequential for an uncalled static approval or suspend tool without evaluating policies', async () => {
      for (const staticTool of [{ requireApproval: true }, { hasSuspendSchema: true }]) {
        const tool = dynamicTool(false);
        const concurrency = await resolveEmittedToolCallConcurrency({
          ...base,
          tools: { dyn: tool, staticTool, safe: {} } as any,
          toolCalls: [{ toolName: 'dyn', args: {} }],
        });
        expect(concurrency).toBe(1);
        expect(tool.needsApprovalFn).not.toHaveBeenCalled();
      }
    });

    it('still forces sequential when run-wide requireToolApproval is true', async () => {
      const concurrency = await resolveEmittedToolCallConcurrency({
        ...base,
        requireToolApproval: true,
        tools: { safe: {} } as any,
        toolCalls: [{ toolName: 'safe', args: {} }],
      });
      expect(concurrency).toBe(1);
    });

    it('ignores inactive static approval tools', async () => {
      const concurrency = await resolveEmittedToolCallConcurrency({
        ...base,
        tools: { dyn: dynamicTool(false), staticTool: { requireApproval: true } } as any,
        activeTools: ['dyn'],
        toolCalls: [{ toolName: 'dyn', args: {} }],
      });
      expect(concurrency).toBe(5);
    });
  });
});
