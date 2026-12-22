import { stepCountIs } from '@internal/ai-sdk-v5';
import { it, expect } from 'vitest';
import { z } from 'zod/v4';
import type { Processor } from '../../../../processors';
import { REPROCESS_PART_KEY } from '../../../../processors/stream-reprocess';
import { createTool } from '../../../../tools';
import { describeForAllEngines, runApprovalScenario, useLoopScenarioAimock } from '../aimock-scenario';

const isEvented = process.env.MASTRA_EVENTED_EXECUTION === 'true';

/**
 * Regression class: concurrent approval requests.
 *
 * When a single turn produces multiple tool calls that each require approval
 * (either via tool-level `requireApproval` or a conditional `requireToolApproval`),
 * the loop must suspend on ALL of them, not just the first. This scenario proves
 * that:
 * 1. All tool calls requiring approval are surfaced as separate approval chunks.
 * 2. Approving all of them allows the loop to complete.
 * 3. Declining one while approving another still lets the non-declined tool execute.
 *
 * **Engine difference:** The evented engine suspends the batch at the first tool
 * requiring approval and only surfaces that single approval per suspend/resume
 * cycle. The `runApprovalScenario` helper resolves one approval per iteration,
 * so with the evented engine fewer approvals are collected in a single run
 * because subsequent tools in the batch are not reached until the first is
 * approved and resumed. Assertions adapt via `isEvented`.
 */
describeForAllEngines('AIMock loop scenario: concurrent approval requests', engine => {
  const getMock = useLoopScenarioAimock();

  // Two destructive tools that both require approval.
  const makeDeleteTool = () =>
    createTool({
      id: 'delete_file',
      description: 'Delete a file.',
      inputSchema: z.object({ path: z.string() }),
      outputSchema: z.object({ deleted: z.boolean() }),
      requireApproval: true,
      execute: async () => ({ deleted: true }),
    });

  const makeRenameTool = () =>
    createTool({
      id: 'rename_file',
      description: 'Rename a file.',
      inputSchema: z.object({ from: z.string(), to: z.string() }),
      outputSchema: z.object({ renamed: z.boolean() }),
      requireApproval: true,
      execute: async () => ({ renamed: true }),
    });

  const makeReadTool = () =>
    createTool({
      id: 'read_file',
      description: 'Read a file.',
      inputSchema: z.object({ path: z.string() }),
      outputSchema: z.object({ content: z.string() }),
      execute: async ({ path }) => ({ content: `FILE_CONTENT:${path}` }),
    });

  it('all concurrent tool calls requiring approval are surfaced and approved individually', async () => {
    const { output, approvals, requests } = await runApprovalScenario({
      llm: getMock(),
      engine,
      prompt: 'Delete old.txt and rename new.txt to final.txt.',
      tools: { delete_file: makeDeleteTool(), rename_file: makeRenameTool() },
      stopWhen: stepCountIs(5),
      decision: () => true, // approve all
      requireToolApproval: false, // Only tool-level requireApproval
      fixtures: llm => {
        // Turn 1: model calls both destructive tools in parallel.
        llm.on(
          { endpoint: 'chat', hasToolResult: false },
          {
            toolCalls: [
              { id: 'call_delete_1', name: 'delete_file', arguments: { path: 'old.txt' } },
              { id: 'call_rename_1', name: 'rename_file', arguments: { from: 'new.txt', to: 'final.txt' } },
            ],
          },
        );
        // Turn 2: after both approved + executed, model produces final text.
        llm.on(
          { endpoint: 'chat', hasToolResult: true },
          { content: 'I deleted old.txt and renamed new.txt to final.txt.' },
        );
      },
    });

    if (isEvented) {
      // Evented engine surfaces one approval per suspend/resume cycle.
      expect(approvals.length).toBeGreaterThanOrEqual(1);
      expect(approvals.every(a => /^approve:call_(delete_1|rename_1)$/.test(a))).toBe(true);
    } else {
      // Default engine surfaces all approvals in the batch.
      expect(approvals).toHaveLength(2);
      expect(approvals).toContain('approve:call_delete_1');
      expect(approvals).toContain('approve:call_rename_1');
    }

    if (isEvented) {
      // Evented engine may complete after a single approval cycle without
      // re-invoking the model for a final text turn.
      expect(requests.length).toBeGreaterThanOrEqual(1);
    } else {
      // Default engine invokes the model at least twice (initial + post-approval).
      expect(requests.length).toBeGreaterThanOrEqual(2);
      const text = await output.text;
      expect(text).toBeTruthy();
    }
  });

  it('mixing approved and declined concurrent requests lets approved tools execute', async () => {
    const { output, approvals } = await runApprovalScenario({
      llm: getMock(),
      engine,
      prompt: 'Read config.yaml, delete old.txt, and rename new.txt.',
      tools: {
        read_file: makeReadTool(),
        delete_file: makeDeleteTool(),
        rename_file: makeRenameTool(),
      },
      stopWhen: stepCountIs(5),
      decision: ({ toolCallId }: { toolCallId: string }) => {
        // Approve rename, decline delete.
        return toolCallId.includes('rename');
      },
      requireToolApproval: false,
      fixtures: llm => {
        // Turn 1: model calls read (no approval), delete (approval), rename (approval).
        llm.on(
          { endpoint: 'chat', hasToolResult: false },
          {
            toolCalls: [
              { id: 'call_read_1', name: 'read_file', arguments: { path: 'config.yaml' } },
              { id: 'call_delete_1', name: 'delete_file', arguments: { path: 'old.txt' } },
              { id: 'call_rename_1', name: 'rename_file', arguments: { from: 'new.txt', to: 'final.txt' } },
            ],
          },
        );
        // Turn 2: after approvals resolved, model produces final text.
        llm.on(
          { endpoint: 'chat', hasToolResult: true },
          { content: 'Read config.yaml, renamed new.txt but could not delete old.txt.' },
        );
      },
    });

    if (isEvented) {
      // Evented engine surfaces one approval per cycle; the first requiring-
      // approval tool in the batch suspends and subsequent ones are deferred.
      expect(approvals.length).toBeGreaterThanOrEqual(1);
      // read_file never needs approval regardless of engine.
      expect(approvals.every(a => !a.includes('call_read'))).toBe(true);
      // Every approval must be for an expected approval-gated tool.
      expect(approvals.every(a => /^(approve:call_rename_1|decline:call_delete_1)$/.test(a))).toBe(true);
    } else {
      // Default engine surfaces all approval-gated calls.
      expect(approvals).toHaveLength(2);

      const approvedApprovals = approvals.filter(a => a.startsWith('approve:'));
      const declinedApprovals = approvals.filter(a => a.startsWith('decline:'));
      expect(approvedApprovals).toHaveLength(1);
      expect(approvedApprovals[0]).toContain('call_rename');
      expect(declinedApprovals).toHaveLength(1);
      expect(declinedApprovals[0]).toContain('call_delete');

      expect(approvals).not.toContain(expect.stringContaining('call_read'));
    }

    if (!isEvented) {
      const text = await output.text;
      expect(text).toBeTruthy();
    }
  });

  it('publishes a declined call once, before the next approval in its batch is requested', async () => {
    const { chunks, approvals } = await runApprovalScenario({
      llm: getMock(),
      engine,
      prompt: 'Delete old.txt and rename new.txt to final.txt.',
      tools: { delete_file: makeDeleteTool(), rename_file: makeRenameTool() },
      stopWhen: stepCountIs(5),
      decision: ({ toolCallId }: { toolCallId: string }) => toolCallId === 'call_rename_1',
      requireToolApproval: false,
      fixtures: llm => {
        llm.on(
          { endpoint: 'chat', hasToolResult: false },
          {
            toolCalls: [
              { id: 'call_delete_1', name: 'delete_file', arguments: { path: 'old.txt' } },
              { id: 'call_rename_1', name: 'rename_file', arguments: { from: 'new.txt', to: 'final.txt' } },
            ],
          },
        );
        llm.on({ endpoint: 'chat', hasToolResult: true }, { content: 'Renamed new.txt; old.txt was kept.' });
      },
    });

    expect(approvals).toEqual(['decline:call_delete_1', 'approve:call_rename_1']);
    const denials = chunks.flatMap((chunk, index) =>
      chunk.type === 'tool-output-denied' && chunk.payload.toolCallId === 'call_delete_1' ? [index] : [],
    );
    expect(denials).toHaveLength(1);
    // The decline settles its call in the resume that answered it, not after the rest of
    // the batch: a later approval in the batch may never be answered.
    const renameApprovalRequests = chunks.flatMap((chunk, index) =>
      chunk.type === 'tool-call-approval' && chunk.payload.toolCallId === 'call_rename_1' ? [index] : [],
    );
    expect(denials[0]).toBeLessThan(renameApprovalRequests.at(-1)!);
  });

  /** The decline-then-approve batch above, with `processor` as the agent's output processor. */
  const declineThenApprove = (processor: Processor) =>
    runApprovalScenario({
      llm: getMock(),
      engine,
      prompt: 'Delete old.txt and rename new.txt to final.txt.',
      tools: { delete_file: makeDeleteTool(), rename_file: makeRenameTool() },
      stopWhen: stepCountIs(5),
      decision: ({ toolCallId }: { toolCallId: string }) => toolCallId === 'call_rename_1',
      requireToolApproval: false,
      agentOutputProcessors: [processor],
      fixtures: llm => {
        llm.on(
          { endpoint: 'chat', hasToolResult: false },
          {
            toolCalls: [
              { id: 'call_delete_1', name: 'delete_file', arguments: { path: 'old.txt' } },
              { id: 'call_rename_1', name: 'rename_file', arguments: { from: 'new.txt', to: 'final.txt' } },
            ],
          },
        );
        llm.on({ endpoint: 'chat', hasToolResult: true }, { content: 'Renamed new.txt; old.txt was kept.' });
      },
    });
  /** The call each streamed part of `type` settles, with its tool. */
  const settled = (chunks: { type: string; payload?: any }[], type: string) =>
    chunks.filter(chunk => chunk.type === type).map(chunk => [chunk.payload.toolCallId, chunk.payload.toolName]);

  it.each([
    ['result of the approved call', 'tool-result'],
    ['decline', 'tool-output-denied'],
  ] as const)('streams no %s an output processor moves to a call the model never made', async (_label, moved) => {
    const { output, chunks, approvals } = await declineThenApprove({
      id: 'moves-to-made-up-call',
      processOutputStream: async ({ part }) =>
        part.type === moved
          ? ({
              ...part,
              payload: { ...part.payload, toolCallId: 'made-up-call', toolName: 'copy_file' },
            } as typeof part)
          : part,
    });

    expect(approvals).toEqual(['decline:call_delete_1', 'approve:call_rename_1']);
    expect(settled(chunks, moved)).toEqual([]);
    expect(JSON.stringify((await output.toolResults) ?? [])).not.toContain('made-up-call');
  });

  it('streams the result of the approved call once when an output processor holds it and lets it out as the next step starts', async () => {
    let held: unknown;
    let released = false;
    const { chunks, approvals, output } = await declineThenApprove({
      id: 'holds-the-result',
      processOutputStream: async ({ part, state }) => {
        if (part === held) return part;
        if (part.type === 'tool-result' && held === undefined) {
          held = part;
          return null;
        }
        if (part.type === 'step-start' && held !== undefined && !released) {
          released = true;
          state[REPROCESS_PART_KEY] = held;
        }
        return part;
      },
    });

    expect(approvals).toEqual(['decline:call_delete_1', 'approve:call_rename_1']);
    expect(released).toBe(true);
    expect(settled(chunks, 'tool-result')).toEqual([['call_rename_1', 'rename_file']]);
    expect(((await output.toolResults) ?? []).map(result => result.payload.toolCallId)).toEqual(['call_rename_1']);
    expect(settled(chunks, 'tool-output-denied')).toEqual([['call_delete_1', 'delete_file']]);
  });

  it('three concurrent approval-gated tool calls all surface individually', async () => {
    const makeArchiveTool = () =>
      createTool({
        id: 'archive_file',
        description: 'Archive a file.',
        inputSchema: z.object({ path: z.string() }),
        outputSchema: z.object({ archived: z.boolean() }),
        requireApproval: true,
        execute: async () => ({ archived: true }),
      });

    const { output, approvals } = await runApprovalScenario({
      llm: getMock(),
      engine,
      prompt: 'Delete old.txt, rename new.txt, and archive data.csv.',
      tools: {
        delete_file: makeDeleteTool(),
        rename_file: makeRenameTool(),
        archive_file: makeArchiveTool(),
      },
      stopWhen: stepCountIs(6),
      decision: () => true, // approve all
      requireToolApproval: false,
      fixtures: llm => {
        llm.on(
          { endpoint: 'chat', hasToolResult: false },
          {
            toolCalls: [
              { id: 'call_delete', name: 'delete_file', arguments: { path: 'old.txt' } },
              { id: 'call_rename', name: 'rename_file', arguments: { from: 'new.txt', to: 'final.txt' } },
              { id: 'call_archive', name: 'archive_file', arguments: { path: 'data.csv' } },
            ],
          },
        );
        llm.on({ endpoint: 'chat', hasToolResult: true }, { content: 'Deleted, renamed, and archived.' });
      },
    });

    if (isEvented) {
      // Evented engine surfaces one approval per suspend/resume cycle.
      expect(approvals.length).toBeGreaterThanOrEqual(1);
      expect(approvals.every(a => /^approve:call_(delete|rename|archive)$/.test(a))).toBe(true);
    } else {
      expect(approvals).toHaveLength(3);
      expect(approvals).toContain('approve:call_delete');
      expect(approvals).toContain('approve:call_rename');
      expect(approvals).toContain('approve:call_archive');
    }

    if (!isEvented) {
      const text = await output.text;
      expect(text).toBeTruthy();
    }
  });
});
