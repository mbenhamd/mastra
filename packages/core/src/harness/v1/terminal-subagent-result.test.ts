import { describe, expect, it } from 'vitest';

import { createSubagentOutcomeReportTool } from './subagent-outcome-tool';
import {
  HARNESS_SUBAGENT_OUTCOME_REPORT_KIND,
  HARNESS_SUBAGENT_OUTCOME_REPORT_TOOL_ID,
  MAX_HARNESS_SUBAGENT_DIRECT_ANSWER_BYTES,
  harnessSubagentOutcomeReportSchema,
  harnessSubagentResultSummarySchema,
  parseHarnessSubagentOutcomeReport,
  parseHarnessTerminalToolResultArtifacts,
  parseHarnessTerminalToolResultText,
  projectHarnessSpawnSubagentResult,
  projectHarnessSubagentOutcomeReceipts,
  summarizeHarnessSubagentEventResult,
  summarizeHarnessSubagentResult,
  verifyHarnessSubagentOutcomeReport,
  verifyHarnessSubagentTerminalCompletion,
  withHarnessSubagentToolReceipts,
} from './terminal-subagent-result';

function outcomeReport(
  outcome: 'completed' | 'blocked' | 'failed' = 'completed',
  overrides: Record<string, unknown> = {},
) {
  return {
    kind: HARNESS_SUBAGENT_OUTCOME_REPORT_KIND,
    outcome,
    summary:
      outcome === 'completed' ? 'Verified the requested source change.' : 'The requested work could not complete.',
    evidence: [
      {
        kind: 'tool-result',
        toolName: 'compile_latex',
        toolCallId: 'compile-1',
        status: outcome === 'completed' ? 'success' : 'error',
        description: outcome === 'completed' ? 'Compilation succeeded.' : 'The compiler service was unavailable.',
      },
    ],
    ...(outcome === 'completed'
      ? {}
      : {
          issue: {
            code: outcome === 'blocked' ? 'compiler.unavailable' : 'task.failed',
            message: outcome === 'blocked' ? 'Compiler service unavailable.' : 'Task failed.',
            retryable: outcome === 'blocked',
          },
        }),
    ...overrides,
  };
}

function outcomeEnvelope(report: unknown) {
  return {
    status: 'success',
    items: [
      {
        toolName: HARNESS_SUBAGENT_OUTCOME_REPORT_TOOL_ID,
        toolCallId: 'tc-outcome',
        status: 'success',
        value: report,
      },
    ],
  };
}

describe('Harness subagent outcome terminal contract', () => {
  it('accepts only the exact framework-owned terminal envelope', () => {
    const report = outcomeReport();

    expect(parseHarnessSubagentOutcomeReport(outcomeEnvelope(report))).toEqual(report);
    expect(parseHarnessSubagentOutcomeReport({ terminalToolResult: outcomeEnvelope(report) })).toEqual(report);

    expect(parseHarnessSubagentOutcomeReport(report)).toBeUndefined();
    expect(parseHarnessSubagentOutcomeReport({ nested: outcomeEnvelope(report) })).toBeUndefined();
    expect(
      parseHarnessSubagentOutcomeReport({
        ...outcomeEnvelope(report),
        unrelated: true,
      }),
    ).toBeUndefined();
    expect(
      parseHarnessSubagentOutcomeReport({
        status: 'success',
        items: [
          ...outcomeEnvelope(report).items,
          {
            toolName: 'another_tool',
            toolCallId: 'tc-extra',
            status: 'success',
            value: {},
          },
        ],
      }),
    ).toBeUndefined();
  });

  it('rejects semantic contradictions and evidence without the required receipt identity', () => {
    expect(
      parseHarnessSubagentOutcomeReport(
        outcomeEnvelope(
          outcomeReport('completed', {
            issue: { code: 'unexpected', message: 'Completed cannot carry an issue.', retryable: false },
          }),
        ),
      ),
    ).toBeUndefined();
    expect(
      parseHarnessSubagentOutcomeReport(
        outcomeEnvelope(
          outcomeReport('blocked', {
            issue: undefined,
          }),
        ),
      ),
    ).toBeUndefined();
    expect(
      parseHarnessSubagentOutcomeReport(
        outcomeEnvelope(
          outcomeReport('completed', {
            evidence: [{ kind: 'tool-result', toolName: 'compile_latex', description: 'Missing receipt fields.' }],
          }),
        ),
      ),
    ).toBeUndefined();
  });

  it('rejects reports whose individually valid fields exceed the aggregate terminal byte budget', () => {
    const oversized = outcomeReport('completed', {
      summary: 's'.repeat(48 * 1024),
      evidence: Array.from({ length: 24 }, (_, index) => ({
        kind: 'source',
        description: `evidence-${index}-${'d'.repeat(2_000)}`,
        reference: `source-${index}-${'r'.repeat(2_000)}`,
      })),
    });

    expect(harnessSubagentOutcomeReportSchema.safeParse(oversized).success).toBe(false);
    expect(parseHarnessSubagentOutcomeReport(outcomeEnvelope(oversized))).toBeUndefined();
  });

  it('compacts event evidence separately from the richer parent result', () => {
    const report = outcomeReport('completed', {
      summary: 's'.repeat(40 * 1024),
      evidence: Array.from({ length: 4 }, (_, index) => ({
        kind: 'source',
        description: `evidence-${index}-${'d'.repeat(2_000)}`,
        reference: `source-${index}-${'r'.repeat(2_000)}`,
      })),
    });
    const parentResult = summarizeHarnessSubagentResult({
      finishReason: 'tool-calls',
      terminalToolResult: outcomeEnvelope(report),
    });
    const eventResult = summarizeHarnessSubagentEventResult(parentResult);

    expect(parentResult.evidence).toHaveLength(4);
    expect(eventResult.evidence).toHaveLength(1);
    expect(eventResult.evidenceTruncated).toBe(true);
    expect(new TextEncoder().encode(JSON.stringify(eventResult)).byteLength).toBeLessThanOrEqual(8 * 1024);
  });

  describe('evidence previews', () => {
    // PF-12172: clipping either URL would identify a different source shared by both workers.
    it('never turns a long reference into a different source', () => {
      const prefix = 'https://papers.example/'.padEnd(256, 'a');
      const source = { kind: 'source', description: 'Results, section 2' };
      for (const suffix of ['', '/methods', '/appendix']) {
        const evidence = [{ ...source, reference: prefix + suffix }];
        const full = summarizeHarnessSubagentResult({
          terminalToolResult: outcomeEnvelope(outcomeReport('completed', { evidence })),
        });
        const preview = summarizeHarnessSubagentEventResult(full);

        expect(preview.evidence).toEqual(suffix === '' ? evidence : [source]);
        expect(preview.evidenceTruncated).toBe(suffix === '' ? undefined : true);
        expect(full.evidence).toEqual(evidence);
      }
    });

    it('keeps an exact source reference when the first one cannot fit', () => {
      const long = { kind: 'source', description: 'Paper A', reference: 'https://papers.example/'.padEnd(300, 'a') };
      const paper = { kind: 'source', description: 'Paper B', reference: 'doi:10.1234/abc' };
      const analysis = { kind: 'analysis', description: 'Compared the methods' };
      const later = { kind: 'source', description: 'Paper C', reference: 'doi:10.1234/def' };
      for (const [evidence, expected] of [
        [[long, analysis, paper, later], paper],
        [[analysis, paper], analysis],
        [[paper, later], paper],
        [[long, analysis], { kind: 'source', description: 'Paper A' }],
      ] as const) {
        const full = summarizeHarnessSubagentResult({
          terminalToolResult: outcomeEnvelope(outcomeReport('completed', { evidence })),
        });
        const preview = summarizeHarnessSubagentEventResult(full);

        expect(preview.evidence).toEqual([expected]);
        expect(preview.evidenceTruncated).toBe(true);
        expect(full.evidence).toEqual(evidence);
      }
    });

    it('keeps the actionable issue and the exact source when JSON escaping consumes the event budget', () => {
      const labels = (count: number) =>
        JSON.stringify(Array.from({ length: count }, (_, i) => String.fromCharCode(65 + (i % 26))));
      const evidence = [
        { kind: 'source', description: 'First reading', reference: 'https://example.org/a/'.padEnd(300, 'a') },
        { kind: 'source', description: labels(63), reference: 'https://example.org/b/'.padEnd(256, 'b') },
      ];
      const issue = { code: 'missing_source', message: labels(127), retryable: true };
      const summary = labels(948);
      const full = summarizeHarnessSubagentResult({
        finishReason: 'tool-calls',
        terminalToolResult: outcomeEnvelope(outcomeReport('blocked', { summary, issue, evidence })),
      });
      const event = summarizeHarnessSubagentEventResult(full);

      expect(event).toMatchObject({
        status: 'error',
        outcome: 'blocked',
        issue,
        textTruncated: true,
        evidenceTruncated: true,
        evidence: [evidence[1]],
      });
      expect(event.text.startsWith('["A","B"')).toBe(true);
      expect(Buffer.byteLength(JSON.stringify(event))).toBeLessThanOrEqual(4 * 1024);
      expect(summarizeHarnessSubagentEventResult(event)).toEqual(event);
      expect(full).toMatchObject({ text: summary, textTruncated: false, issue, evidence });
    });

    it('keeps an exact receipt ahead of a source stripped of its identifier', () => {
      const receipt = { toolName: 'read_paper', toolCallId: 'read-17', status: 'success' as const };
      const tool = { kind: 'tool-result', description: 'Checked the methods', ...receipt };
      const source = { kind: 'source', description: 'Paper A', reference: 'https://example.org/'.padEnd(300, 'a') };
      const full = summarizeHarnessSubagentResult(
        withHarnessSubagentToolReceipts(
          {
            terminalToolResult: outcomeEnvelope(outcomeReport('completed', { evidence: [source, tool] })),
          },
          [receipt],
        ),
      );
      expect(summarizeHarnessSubagentEventResult(full)).toMatchObject({ evidence: [tool], evidenceTruncated: true });
      expect(full.evidence).toEqual([source, tool]);
    });

    it.each(['界'.repeat(1_024), '\u0001'.repeat(1_024)])(
      'never shortens an oversized receipt ID into a different call',
      toolCallId => {
        const receipt = { toolName: 'read_paper', toolCallId, status: 'success' as const };
        const tool = { kind: 'tool-result', description: 'Checked the methods', ...receipt };
        const source = { kind: 'source', description: 'Appendix', reference: 'doi:10.1234/abc' };
        const full = summarizeHarnessSubagentResult(
          withHarnessSubagentToolReceipts(
            {
              terminalToolResult: outcomeEnvelope(outcomeReport('completed', { evidence: [tool, source] })),
            },
            [receipt],
          ),
        );
        expect(summarizeHarnessSubagentEventResult(full)).toMatchObject({
          evidence: [source],
          evidenceTruncated: true,
        });
        expect(full.evidence).toEqual([tool, source]);
      },
    );

    function escapedMetadataSummary(text: string, message = '\u0002'.repeat(512)) {
      const code = '\u0001'.repeat(256);
      const issue = { code, message, retryable: true };
      const source = { kind: 'source', description: '\u0003'.repeat(256), reference: 'doi:10.1234/abc' };
      const full = summarizeHarnessSubagentResult({
        finishReason: code,
        terminalToolResult: outcomeEnvelope(outcomeReport('blocked', { summary: text, issue, evidence: [source] })),
      });
      return { code, issue, source, full };
    }

    it.each(['Supply the original paper', 'Supply the original paper to check its methods.'])(
      'keeps actionable messages after dropping oversized evidence: %s',
      message => {
        const { code, issue, source, full } = escapedMetadataSummary('X', message);
        const event = summarizeHarnessSubagentEventResult({ ...full, finishReason: 'tool-calls' });

        expect(event).toMatchObject({
          issue,
          error: { code, message, messageTruncated: false },
          evidence: [],
          evidenceTruncated: true,
          text: 'X',
          textTruncated: false,
        });
        expect(harnessSubagentResultSummarySchema.safeParse(event).success).toBe(true);
        expect(Buffer.byteLength(JSON.stringify(event))).toBeLessThanOrEqual(4 * 1024);
        expect(summarizeHarnessSubagentEventResult(event)).toEqual(event);
        expect(full).toMatchObject({ issue, evidence: [source] });
      },
    );

    it('keeps actionable issue details before evidence even when the evidence fits with markers', () => {
      const issue = {
        code: 'missing_source',
        message: 'Supply the original paper' + '\u0002'.repeat(480),
        retryable: true,
      };
      const source = { kind: 'source', description: '\u0003'.repeat(256), reference: 'doi:10.1234/abc' };
      const full = summarizeHarnessSubagentResult({
        finishReason: 'tool-calls',
        terminalToolResult: outcomeEnvelope(outcomeReport('blocked', { summary: 'X', issue, evidence: [source] })),
      });
      const event = summarizeHarnessSubagentEventResult(full);

      expect(event).toMatchObject({
        issue,
        error: { code: issue.code, messageTruncated: true },
        evidence: [],
        evidenceTruncated: true,
        finishReason: 'tool-calls',
        text: 'X',
        textTruncated: false,
      });
      expect(harnessSubagentResultSummarySchema.safeParse(event).success).toBe(true);
      expect(Buffer.byteLength(JSON.stringify(event))).toBeLessThanOrEqual(4 * 1024);
      expect(summarizeHarnessSubagentEventResult(event)).toEqual(event);
      expect(full).toMatchObject({
        issue,
        error: { message: issue.message, messageTruncated: false },
        evidence: [source],
      });
    });

    it.each(['tool-calls', '\u0001'.repeat(256)])(
      'retains a complete issue and a short reference before an oversized transport label (case %#)',
      finishReason => {
        const issue = {
          code: 'missing_source',
          message: 'Supply the original paper' + '\u0002'.repeat(480),
          retryable: true,
        };
        const source = { kind: 'source', description: 'Paper A', reference: 'doi:10.1234/abc' };
        const full = summarizeHarnessSubagentResult({
          finishReason,
          terminalToolResult: outcomeEnvelope(outcomeReport('blocked', { summary: 'X', issue, evidence: [source] })),
        });
        const event = summarizeHarnessSubagentEventResult(full);

        expect(event).toMatchObject({
          issue,
          error: { code: issue.code, messageTruncated: true },
          evidence: [source],
          finishReason:
            finishReason === 'tool-calls' ? finishReason : expect.stringContaining('[truncated by Harness]'),
          text: 'X',
          textTruncated: false,
        });
        expect(event.evidenceTruncated).toBeUndefined();
        expect(harnessSubagentResultSummarySchema.safeParse(event).success).toBe(true);
        expect(Buffer.byteLength(JSON.stringify(event))).toBeLessThanOrEqual(4 * 1024);
        expect(summarizeHarnessSubagentEventResult(event)).toEqual(event);
        expect(full).toMatchObject({
          issue,
          finishReason,
          error: { message: issue.message, messageTruncated: false },
          evidence: [source],
        });
      },
    );

    it.each([true, false])('keeps a fitting source beside a blocked issue (large evidence first %s)', largeFirst => {
      const issue = {
        code: 'missing_source',
        message: 'Supply the original paper' + '\u0002'.repeat(480),
        retryable: true,
      };
      const large = { kind: 'source', description: '\u0003'.repeat(256), reference: 'doi:10.1234/abc' };
      const small = { kind: 'source', description: 'Paper B', reference: 'doi:10.1234/def' };
      const evidence = largeFirst ? [large, small] : [small, large];
      const full = summarizeHarnessSubagentResult({
        finishReason: 'tool-calls',
        terminalToolResult: outcomeEnvelope(outcomeReport('blocked', { summary: 'X', issue, evidence })),
      });

      const event = summarizeHarnessSubagentEventResult(full);
      expect(event).toMatchObject({
        status: 'error',
        outcome: 'blocked',
        issue,
        evidence: [small],
        evidenceTruncated: true,
        text: 'X',
        textTruncated: false,
      });
      expect(harnessSubagentResultSummarySchema.safeParse(event).success).toBe(true);
      expect(Buffer.byteLength(JSON.stringify(event))).toBeLessThanOrEqual(4 * 1024);
      expect(summarizeHarnessSubagentEventResult(event)).toEqual(event);
      expect(full.evidence).toEqual(evidence);
    });

    it('never trades a short summary for evidence at adjacent escaped-metadata boundaries', () => {
      const text = 'Read section two.';
      const source = { kind: 'source' as const, description: 'a'.repeat(257), reference: 'doi:10.1234/abc' };
      const { full } = escapedMetadataSummary(text);
      let retained = 0;
      for (let length = 1; length <= 512; length++) {
        const message = 'x'.repeat(length);
        const summary = {
          ...full,
          finishReason: 'tool-calls',
          issue: { ...full.issue!, message },
          error: { ...full.error!, message },
          evidence: [source],
        };
        const event = summarizeHarnessSubagentEventResult(summary);
        if (event.evidence?.length) retained++;
        expect(event).toMatchObject({ text, textTruncated: false, issue: summary.issue, evidenceTruncated: true });
        expect(harnessSubagentResultSummarySchema.safeParse(event).success).toBe(true);
        expect(Buffer.byteLength(JSON.stringify(event))).toBeLessThanOrEqual(4 * 1024);
        expect(summarizeHarnessSubagentEventResult(event)).toEqual(event);
        expect(summary.evidence[0]?.description).toHaveLength(257);
      }
      expect(retained).toBeGreaterThan(0);
      expect(retained).toBeLessThan(512);
    });

    it.each(['X', 'Read section two before proceeding.'])(
      'keeps the complete summary "%s" when metadata shrinks',
      text => {
        const { full } = escapedMetadataSummary(text);
        for (const textTruncated of [false, true]) {
          const event = summarizeHarnessSubagentEventResult({ ...full, textTruncated });
          expect(event).toMatchObject({ text, textTruncated, error: { messageTruncated: true } });
          expect(Buffer.byteLength(JSON.stringify(event))).toBeLessThanOrEqual(4 * 1024);
        }
      },
    );

    it('accounts for the extra byte in false at the serialized preview limit', () => {
      const { full } = escapedMetadataSummary('X');
      const metadata = { ...summarizeHarnessSubagentEventResult(full), text: '', textTruncated: false };
      const text = 'a'.repeat(4 * 1024 - Buffer.byteLength(JSON.stringify(metadata)));
      const exact = summarizeHarnessSubagentEventResult({ ...full, text });
      expect(exact).toMatchObject({ text, textTruncated: false });
      expect(Buffer.byteLength(JSON.stringify(exact))).toBe(4 * 1024);

      const over = summarizeHarnessSubagentEventResult({ ...full, text: text + 'b' });
      expect(over.textTruncated).toBe(true);
      expect(over.text).not.toBe(text + 'b');
      expect(Buffer.byteLength(JSON.stringify(over))).toBeLessThanOrEqual(4 * 1024);
    });

    it('preserves the error and a readable prefix even when escaped metadata fills the preview', () => {
      const text = 'Read section two. ' + '📖'.repeat(1_200);
      const { code, issue, source, full } = escapedMetadataSummary(text);
      const event = summarizeHarnessSubagentEventResult(full);

      expect(harnessSubagentResultSummarySchema.safeParse(event).success).toBe(true);
      expect(event).toMatchObject({
        status: 'error',
        outcome: 'blocked',
        issue: { code, retryable: true, message: expect.stringContaining('[truncated by Harness]') },
        finishReason: expect.stringContaining('[truncated by Harness]'),
        error: { code, messageTruncated: true },
        textTruncated: true,
        evidenceTruncated: true,
      });
      expect(event.text).toContain('Read section two.');
      expect(event.text).not.toContain('\ufffd');
      expect(Buffer.byteLength(JSON.stringify(event))).toBeLessThanOrEqual(4 * 1024);
      expect(summarizeHarnessSubagentEventResult(event)).toEqual(event);
      expect(full).toMatchObject({ text, issue, evidence: [source] });
    });

    it('signals a shortened description even when the only source still fits', () => {
      const source = { kind: 'source', reference: 'doi:10.1234/abc', description: 'a'.repeat(255) };
      const full = summarizeHarnessSubagentResult({
        terminalToolResult: outcomeEnvelope(
          outcomeReport('completed', { evidence: [{ ...source, description: source.description + '📖' }] }),
        ),
      });
      const preview = summarizeHarnessSubagentEventResult(full);

      expect(preview.evidence).toEqual([source]);
      expect(preview.evidenceTruncated).toBe(true);
      expect(summarizeHarnessSubagentEventResult(preview).evidenceTruncated).toBe(true);
    });

    it.each([false, true])('keeps only receipts with exact tool names (another receipt available: %s)', another => {
      const name = 'é'.repeat(128);
      const large = { toolName: name + 'x', toolCallId: 'original', status: 'success' as const };
      const small = { toolName: name, toolCallId: 'other', status: 'success' as const };
      const receipts = another ? [large, small] : [large];
      const evidence = receipts.map(receipt => ({ ...receipt, kind: 'tool-result', description: 'Read the paper' }));
      const full = summarizeHarnessSubagentResult(
        withHarnessSubagentToolReceipts(
          { terminalToolResult: outcomeEnvelope(outcomeReport('completed', { evidence })) },
          receipts,
        ),
      );
      const preview = summarizeHarnessSubagentEventResult(full);

      expect(preview.evidence).toEqual(another ? [evidence[1]] : []);
      expect(preview.evidenceTruncated).toBe(true);
      expect(harnessSubagentResultSummarySchema.safeParse(preview).success).toBe(true);
      expect(full.evidence).toEqual(evidence);
    });
  });

  it('projects completed reports as success and blocked reports as explicit error outcomes', () => {
    const completed = summarizeHarnessSubagentResult({
      // A successful terminal tool ends the provider step with tool-calls on
      // both loop engines. The framework-owned report, not that transport
      // reason, is the semantic completion authority.
      finishReason: 'tool-calls',
      text: 'Provider prose must not replace the report.',
      terminalToolResult: outcomeEnvelope(outcomeReport()),
      toolResults: [{ toolCallId: 'compile-1', toolName: 'compile_latex', result: { ok: true }, isError: false }],
    });
    expect(completed).toMatchObject({
      status: 'success',
      outcome: 'completed',
      text: 'Verified the requested source change.',
      finishReason: 'tool-calls',
    });

    const blocked = summarizeHarnessSubagentResult({
      finishReason: 'stop',
      terminalToolResult: outcomeEnvelope(outcomeReport('blocked')),
      toolResults: [
        { toolCallId: 'compile-1', toolName: 'compile_latex', result: { code: 'unavailable' }, isError: true },
      ],
    });
    expect(blocked).toMatchObject({
      status: 'error',
      outcome: 'blocked',
      error: {
        code: 'compiler.unavailable',
        message: 'Compiler service unavailable.',
      },
    });
  });

  it('accepts a receipt-verified domain terminal tool as completed without a report turn', () => {
    const artifact = {
      kind: 'generated-image',
      artifactId: 'python-plot-1',
      attachmentId: 'python-plot-1',
      sessionId: 'child-session-1',
      mimeType: 'image/png',
      sha256: 'a'.repeat(64),
      bytes: 1_024,
      title: 'Computed chart',
    };
    const terminalToolResult = {
      status: 'success',
      items: [
        {
          toolName: 'run_python_analysis',
          toolCallId: 'python-1',
          status: 'success',
          value: { text: 'Computed the requested analysis.', artifacts: [artifact] },
        },
      ],
    };
    const rawResult = withHarnessSubagentToolReceipts(
      {
        finishReason: 'tool-calls',
        terminalToolResult,
        text: '',
      },
      [{ toolCallId: 'python-1', toolName: 'run_python_analysis', status: 'success' }],
    );

    expect(parseHarnessTerminalToolResultText(terminalToolResult)).toBe('Computed the requested analysis.');
    expect(parseHarnessTerminalToolResultArtifacts(terminalToolResult)).toEqual([artifact]);
    expect(verifyHarnessSubagentTerminalCompletion(rawResult)).toMatchObject({
      outcome: 'completed',
      summary: 'Computed the requested analysis.',
      evidence: [
        {
          kind: 'tool-result',
          toolName: 'run_python_analysis',
          toolCallId: 'python-1',
          status: 'success',
        },
      ],
    });
    const summary = summarizeHarnessSubagentResult(rawResult);
    expect(summary).toMatchObject({
      status: 'success',
      outcome: 'completed',
      text: 'Computed the requested analysis.',
      finishReason: 'tool-calls',
      artifacts: [artifact],
    });
    expect(summarizeHarnessSubagentEventResult(summary)).not.toHaveProperty('artifacts');
    expect(
      projectHarnessSpawnSubagentResult({
        subagentSessionId: 'child-session-1',
        result: summary,
      }),
    ).toEqual({
      kind: 'subagent-direct-answer',
      subagentSessionId: 'child-session-1',
      text: 'Computed the requested analysis.',
      artifacts: [artifact],
    });
  });

  it('proves every framework-observed call of a multi-call direct delivery, terminal call first', () => {
    const terminalToolResult = {
      status: 'success',
      items: [
        {
          toolName: 'run_python_analysis',
          toolCallId: 'python-3',
          status: 'success',
          value: { text: 'Profiled the dataset.' },
        },
      ],
    };
    const rawResult = withHarnessSubagentToolReceipts({ finishReason: 'tool-calls', terminalToolResult }, [
      { toolCallId: 'python-1', toolName: 'run_python_analysis', status: 'success' },
      { toolCallId: 'python-2', toolName: 'run_python_analysis', status: 'success' },
      { toolCallId: 'python-3', toolName: 'run_python_analysis', status: 'success' },
    ]);

    const completion = verifyHarnessSubagentTerminalCompletion(rawResult);
    expect(completion?.outcome).toBe('completed');
    expect(completion?.evidence.map(item => [item.toolCallId, item.status])).toEqual([
      ['python-3', 'success'],
      ['python-1', 'success'],
      ['python-2', 'success'],
    ]);
    expect(
      summarizeHarnessSubagentResult(rawResult, { includeEarlierReceipts: true }).evidence?.map(
        item => item.toolCallId,
      ),
    ).toEqual(['python-3', 'python-1', 'python-2']);
    expect(summarizeHarnessSubagentResult(rawResult).evidence?.map(item => item.toolCallId)).toEqual(['python-3']);
  });

  it('adds no fallback-only, ambiguous or out-of-schema call to direct-delivery evidence, and keeps a failed call as an error', () => {
    const terminalToolResult = {
      status: 'success',
      items: [
        {
          toolName: 'run_python_analysis',
          toolCallId: 'python-final',
          status: 'success',
          value: { text: 'Profiled the dataset.' },
        },
      ],
    };
    const rawResult = withHarnessSubagentToolReceipts(
      {
        finishReason: 'tool-calls',
        terminalToolResult,
        toolResults: [{ toolCallId: 'provider-only', toolName: 'run_python_analysis', result: { success: true } }],
      },
      [
        { toolCallId: 'python-failed', toolName: 'run_python_analysis', status: 'error' },
        { toolCallId: 'python-ambiguous', toolName: 'run_python_analysis', status: 'success' },
        { toolCallId: 'python-ambiguous', toolName: 'run_python_analysis', status: 'error' },
        { toolCallId: 'x'.repeat(1_025), toolName: 'run_python_analysis', status: 'success' },
        { toolCallId: 'python-final', toolName: 'run_python_analysis', status: 'success' },
      ],
    );

    expect(
      verifyHarnessSubagentTerminalCompletion(rawResult)?.evidence.map(item => [item.toolCallId, item.status]),
    ).toEqual([
      ['python-final', 'success'],
      ['python-failed', 'error'],
    ]);
  });

  it('keeps a near-limit direct delivery valid by leaving out only the earlier receipts that do not fit the report', () => {
    const answer = 'a'.repeat(47 * 1024);
    const terminalToolResult = {
      status: 'success',
      items: [
        {
          toolName: 'run_python_analysis',
          toolCallId: 'python-final',
          status: 'success',
          value: { text: answer },
        },
      ],
    };
    const earlier = Array.from({ length: 23 }, (_, index) => ({
      toolCallId: `${String(index).padStart(2, '0')}${'x'.repeat(1_022)}`,
      toolName: 'run_python_analysis',
      status: 'success' as const,
    }));
    const rawResult = withHarnessSubagentToolReceipts({ finishReason: 'tool-calls', terminalToolResult }, [
      ...earlier,
      { toolCallId: 'python-short', toolName: 'run_python_analysis', status: 'success' },
      { toolCallId: 'python-final', toolName: 'run_python_analysis', status: 'success' },
    ]);

    const completion = verifyHarnessSubagentTerminalCompletion(rawResult);
    expect(completion?.outcome).toBe('completed');
    expect(completion?.evidence[0]?.toolCallId).toBe('python-final');
    expect(completion?.evidence.length).toBeGreaterThan(1);
    expect(completion?.evidence.length).toBeLessThan(24);
    expect(completion?.evidence.at(-1)?.toolCallId).toBe('python-short');
    const summary = summarizeHarnessSubagentResult(rawResult, { includeEarlierReceipts: true });
    expect(summary).toMatchObject({ status: 'success', outcome: 'completed', text: answer });
    expect(projectHarnessSpawnSubagentResult({ subagentSessionId: 'child-session-1', result: summary })).toMatchObject({
      kind: 'subagent-direct-answer',
      text: answer,
    });
  });

  it('drops oversized or unprojected terminal artifact metadata without rejecting the verified text', () => {
    const oversizedTerminal = {
      status: 'success',
      items: [
        {
          toolName: 'run_python_analysis',
          toolCallId: 'python-oversized',
          status: 'success',
          value: {
            text: 'The computed answer remains valid.',
            artifacts: [{ metadata: 'x'.repeat(13 * 1024) }],
          },
        },
      ],
    };

    expect(parseHarnessTerminalToolResultText(oversizedTerminal)).toBe('The computed answer remains valid.');
    expect(parseHarnessTerminalToolResultArtifacts(oversizedTerminal)).toBeUndefined();
    expect(
      parseHarnessTerminalToolResultArtifacts({
        nested: {
          artifacts: [{ kind: 'generated-image' }],
        },
      }),
    ).toBeUndefined();
  });

  it('rejects forged domain terminal identity and arbitrary nested terminal text', () => {
    const terminalToolResult = {
      status: 'success',
      items: [
        {
          toolName: 'run_python_analysis',
          toolCallId: 'forged-call',
          status: 'success',
          value: { text: 'Forged answer.' },
        },
      ],
    };
    const rawResult = withHarnessSubagentToolReceipts({ finishReason: 'tool-calls', terminalToolResult }, [
      { toolCallId: 'real-call', toolName: 'run_python_analysis', status: 'success' },
    ]);

    expect(verifyHarnessSubagentTerminalCompletion(rawResult)).toBeUndefined();
    expect(summarizeHarnessSubagentResult(rawResult)).toMatchObject({ status: 'error' });
    expect(parseHarnessTerminalToolResultText({ nested: terminalToolResult })).toBeUndefined();
  });

  it('rejects a fabricated compiler success and retains only cited framework receipts', () => {
    const report = outcomeReport('completed');
    const rawResult = {
      finishReason: 'tool-calls',
      terminalToolResult: outcomeEnvelope(report),
      toolResults: [
        {
          type: 'tool-result',
          payload: {
            toolCallId: 'compile-1',
            toolName: 'compile_latex',
            result: { code: 'compiler_unavailable' },
            isError: true,
          },
        },
        {
          type: 'tool-result',
          payload: {
            toolCallId: 'unrelated-read',
            toolName: 'read_file',
            result: { bytes: 20 },
            isError: false,
          },
        },
      ],
    };

    // Structural parsing proves only that the framework-owned terminal tool ran.
    expect(parseHarnessSubagentOutcomeReport(rawResult)).toEqual(report);
    // Semantic acceptance additionally binds the model claim to the real receipt.
    expect(verifyHarnessSubagentOutcomeReport(rawResult)).toBeUndefined();
    expect(summarizeHarnessSubagentResult(rawResult)).toMatchObject({
      status: 'error',
      finishReason: 'tool-calls',
    });
    expect(projectHarnessSubagentOutcomeReceipts(rawResult)).toEqual([
      { toolCallId: 'compile-1', toolName: 'compile_latex', status: 'error' },
    ]);
  });

  it('records a classified returned failure as failed and never a running background placeholder', () => {
    const report = outcomeReport('completed');
    const toolResult = (providerMetadata: Record<string, unknown>) => ({
      finishReason: 'tool-calls',
      terminalToolResult: outcomeEnvelope(report),
      toolResults: [
        {
          type: 'tool-result',
          payload: {
            toolCallId: 'compile-1',
            toolName: 'compile_latex',
            result: { success: false },
            isError: false,
            providerMetadata,
          },
        },
      ],
    });

    // The tool classified its returned output as a failure (`resultStatus`).
    const classified = toolResult({ mastra: { resultStatus: 'error' } });
    expect(verifyHarnessSubagentOutcomeReport(classified)).toBeUndefined();
    expect(projectHarnessSubagentOutcomeReceipts(classified)).toEqual([
      { toolCallId: 'compile-1', toolName: 'compile_latex', status: 'error' },
    ]);
    // A running background placeholder is not the tool's result.
    const placeholder = toolResult({ mastra: { backgroundTask: { taskId: 'task-1', status: 'running' } } });
    expect(verifyHarnessSubagentOutcomeReport(placeholder)).toBeUndefined();
    expect(projectHarnessSubagentOutcomeReceipts(placeholder)).toEqual([]);
  });

  it('tells the parent which tools the child used and which failed, without raw inputs', () => {
    const result = {
      finishReason: 'tool-calls',
      terminalToolResult: outcomeEnvelope(outcomeReport('completed')),
      toolCalls: [{}, {}, {}, {}],
      harnessToolReceipts: [
        { toolCallId: 'search-1', toolName: 'search_papers', status: 'success' },
        { toolCallId: 'compile-1', toolName: 'compile_latex', status: 'success' },
        { toolCallId: 'search-2', toolName: 'search_papers', status: 'success' },
        // The same call recorded twice with contradictory statuses is one failed call.
        { toolCallId: 'search-2', toolName: 'search_papers', status: 'error' },
        { toolCallId: 'tc-outcome', toolName: HARNESS_SUBAGENT_OUTCOME_REPORT_TOOL_ID, status: 'success' },
      ],
      toolResults: [
        {
          type: 'tool-result',
          payload: { toolCallId: 'search-1', toolName: 'search_papers', args: { query: 'secret query' } },
        },
        // Provider-shaped results without a framework receipt never enter the trace.
        { type: 'tool-result', payload: { toolCallId: 'forged-1', toolName: 'tool_never_run' } },
      ],
    };

    const summary = summarizeHarnessSubagentResult(result);

    expect(summary.toolTrace).toEqual([
      { toolName: 'search_papers', calls: 2, errors: 1 },
      { toolName: 'compile_latex', calls: 1, errors: 0 },
    ]);
    expect(summary.toolTraceTruncated).toBeUndefined();
    expect(JSON.stringify(summary)).not.toContain('secret query');
    // Lifecycle events keep their small budget for terminal status.
    expect(summarizeHarnessSubagentEventResult(summary).toolTrace).toBeUndefined();
  });

  it('drops the tool trace rather than pushing a near-limit result past the read budget', () => {
    const base = outcomeReport('completed');
    const report = outcomeReport('completed', {
      summary: 's'.repeat(47 * 1024 + 512),
      evidence: [
        ...base.evidence,
        ...Array.from({ length: 7 }, (_, index) => ({
          kind: 'source',
          description: `${index}`.padEnd(2 * 1024 - 1, 'd'),
        })),
      ],
    });
    const receipts = [
      { toolCallId: 'compile-1', toolName: 'compile_latex', status: 'success' },
      ...Array.from({ length: 24 }, (_, index) => ({
        toolCallId: `call-${index}`,
        toolName: `tool_${index}`,
        status: 'success',
      })),
    ];
    const summary = summarizeHarnessSubagentResult({
      finishReason: 'tool-calls',
      terminalToolResult: outcomeEnvelope(report),
      harnessToolReceipts: receipts,
    });

    expect(summary.outcome).toBe('completed');
    // No room for the trace, but the flag still fits the 64 KiB envelope, so the
    // parent is told entries were dropped instead of reading "no tools ran".
    expect(summary.toolTrace).toBeUndefined();
    expect(summary.toolTraceTruncated).toBe(true);
    expect(harnessSubagentResultSummarySchema.safeParse(summary).success).toBe(true);
    expect(new TextEncoder().encode(JSON.stringify(summary)).byteLength).toBeLessThanOrEqual(
      MAX_HARNESS_SUBAGENT_DIRECT_ANSWER_BYTES,
    );
  });

  it('lists at most 24 tools and flags the rest, and flags an overflowed receipt ledger', () => {
    const manyTools = summarizeHarnessSubagentResult({
      finishReason: 'tool-calls',
      harnessToolReceipts: Array.from({ length: 30 }, (_, index) => ({
        toolCallId: `call-${index}`,
        toolName: `t${index}`,
        status: 'success',
      })),
    });
    expect(manyTools.toolTrace).toHaveLength(24);
    expect(manyTools.toolTraceTruncated).toBe(true);

    const overflowed = summarizeHarnessSubagentResult({
      finishReason: 'tool-calls',
      harnessToolReceipts: [{ toolCallId: 'call-1', toolName: 'search_papers', status: 'success' }],
      harnessToolReceiptsOverflow: true,
    });
    expect(overflowed.toolTrace).toEqual([{ toolName: 'search_papers', calls: 1, errors: 0 }]);
    expect(overflowed.toolTraceTruncated).toBe(true);
  });

  it('keeps a near-limit budget-exhausted partial result inside the read and event budgets', () => {
    const encoder = new TextEncoder();
    const summary = summarizeHarnessSubagentResult(
      {
        finishReason: 'tool-calls',
        // Newlines double under JSON escaping: the worst case for the envelope.
        text: '\n'.repeat(60 * 1024),
        steps: Array.from({ length: 40 }, () => ({})),
        totalUsage: { inputTokens: 900_000, outputTokens: 100_000, totalTokens: 1_000_000 },
        harnessToolReceipts: Array.from({ length: 24 }, (_, index) => ({
          toolCallId: `call-${index}`,
          toolName: `${index}_${'t'.repeat(120)}`,
          status: 'success',
        })),
      },
      {
        isError: true,
        error: { code: 'harness.subagent_budget_exhausted', message: 'Reached its step budget.' },
        budgetExhausted: { budget: 'steps', limit: 40, used: 40 },
      },
    );

    expect(summary).toMatchObject({
      status: 'error',
      textTruncated: true,
      budgetExhausted: { budget: 'steps', limit: 40, used: 40 },
      error: { code: 'harness.subagent_budget_exhausted' },
    });
    expect(harnessSubagentResultSummarySchema.safeParse(summary).success).toBe(true);
    // Room stays free for the settlement and plan-task view wrapping the summary.
    expect(encoder.encode(JSON.stringify(summary)).byteLength).toBeLessThanOrEqual(60 * 1024);

    const event = summarizeHarnessSubagentEventResult(summary);
    expect(event.budgetExhausted).toEqual({ budget: 'steps', limit: 40, used: 40 });
    expect(event.usage).toEqual({ inputTokens: 900_000, outputTokens: 100_000, totalTokens: 1_000_000 });
    expect(event.toolTrace).toBeUndefined();
    expect(encoder.encode(JSON.stringify(event)).byteLength).toBeLessThanOrEqual(4 * 1024);
  });

  it('trims a large tool trace within its byte budget and says so', () => {
    const receipts = Array.from({ length: 40 }, (_, index) => ({
      toolCallId: `call-${index}`,
      toolName: `${index}_${'t'.repeat(250)}`,
      status: 'success',
    }));
    const summary = summarizeHarnessSubagentResult({
      finishReason: 'tool-calls',
      terminalToolResult: outcomeEnvelope(outcomeReport('completed')),
      harnessToolReceipts: receipts,
    });

    expect(summary.toolTraceTruncated).toBe(true);
    expect(summary.toolTrace?.length).toBeGreaterThan(0);
    expect(new TextEncoder().encode(JSON.stringify(summary.toolTrace)).byteLength).toBeLessThanOrEqual(2 * 1024);
    expect(harnessSubagentResultSummarySchema.safeParse(summary).success).toBe(true);
  });

  it('lets the framework receipt for a call override an earlier run tool result', () => {
    // An awaited background completion is streamed before processToolResult,
    // then recorded again after it; the framework receipt holds the recorded status.
    const report = outcomeReport('failed');
    const result = {
      finishReason: 'tool-calls',
      terminalToolResult: outcomeEnvelope(report),
      harnessToolReceipts: [{ toolCallId: 'compile-1', toolName: 'compile_latex', status: 'error' }],
      toolResults: [
        {
          type: 'tool-result',
          payload: { toolCallId: 'compile-1', toolName: 'compile_latex', result: { success: true }, isError: false },
        },
      ],
    };

    expect(verifyHarnessSubagentOutcomeReport(result)).toMatchObject({ outcome: 'failed' });
    expect(projectHarnessSubagentOutcomeReceipts(result)).toEqual([
      { toolCallId: 'compile-1', toolName: 'compile_latex', status: 'error' },
    ]);
  });

  it('credits a run tool result to the call and tool its payload names, and no record that names others or is no tool result', () => {
    const claims = [
      { kind: 'tool-result', toolName: 'renameFile', status: 'success', description: 'The file was renamed.' },
      {
        kind: 'tool-result',
        toolName: 'renameFile',
        toolCallId: 'rename-call',
        status: 'success',
        description: 'The file was renamed.',
      },
    ];
    // The run's result with `recorded` among its tool results or a step's, as returned and as stored.
    const resultsWith = (recorded: Record<string, unknown>) =>
      claims.flatMap(claim =>
        [{ toolResults: [recorded] }, { steps: [{ toolResults: [recorded] }] }].flatMap(records => {
          const result = {
            finishReason: 'tool-calls',
            terminalToolResult: outcomeEnvelope(outcomeReport('completed', { evidence: [claim] })),
            ...records,
          };
          return [
            { claim, result },
            { claim, result: JSON.parse(JSON.stringify(result)) as unknown },
          ];
        }),
      );
    const chunk = (toolCallId: string, toolName: string, type = 'tool-result') => ({
      type,
      payload: { toolCallId, toolName, result: 'done', isError: false },
    });

    // The copy's result, naming the rename's call or tool beside its payload, is evidence of neither.
    for (const moved of [
      { ...chunk('copy-call', 'copyFile'), toolCallId: 'rename-call', toolName: 'renameFile' },
      { ...chunk('copy-call', 'copyFile'), toolName: 'renameFile' },
      { ...chunk('rename-call', 'renameFile'), toolCallId: 'copy-call' },
    ]) {
      for (const { result } of resultsWith(moved)) expect(verifyHarnessSubagentOutcomeReport(result)).toBeUndefined();
    }
    // A tool error or a decline for the rename is no success, with its payload or without one.
    for (const failed of [
      chunk('rename-call', 'renameFile', 'tool-error'),
      chunk('rename-call', 'renameFile', 'tool-output-denied'),
      { type: 'tool-error', toolCallId: 'rename-call', toolName: 'renameFile' },
      { type: 'tool-output-denied', toolCallId: 'rename-call', toolName: 'renameFile', status: 'success' },
    ]) {
      for (const { result } of resultsWith(failed)) expect(verifyHarnessSubagentOutcomeReport(result)).toBeUndefined();
    }
    // A record that is no tool result is no evidence: a chunk of another type naming the rename, the rename's result
    // given another type or with its type removed, or a receipt beside a chunk's fields.
    const { type: _type, ...untyped } = chunk('rename-call', 'renameFile');
    for (const other of [
      chunk('rename-call', 'renameFile', 'data-processed'),
      chunk('rename-call', 'renameFile', 'tool-call'),
      untyped,
      { ...untyped, toolCallId: 'rename-call', toolName: 'renameFile', status: 'success' },
      { runId: 'run-1', toolCallId: 'rename-call', toolName: 'renameFile', status: 'success' },
      { from: 'AGENT', toolCallId: 'rename-call', toolName: 'renameFile', status: 'success' },
    ]) {
      for (const { result } of resultsWith(other)) expect(verifyHarnessSubagentOutcomeReport(result)).toBeUndefined();
    }
    // The rename's own result, with its payload or without one, and a receipt for it, are.
    for (const recorded of [
      chunk('rename-call', 'renameFile'),
      { ...chunk('rename-call', 'renameFile'), toolCallId: 'rename-call', toolName: 'renameFile' },
      { type: 'tool-result', toolCallId: 'rename-call', toolName: 'renameFile', result: 'done' },
      { toolCallId: 'rename-call', toolName: 'renameFile', status: 'success' },
    ]) {
      for (const { claim, result } of resultsWith(recorded)) {
        expect(verifyHarnessSubagentOutcomeReport(result)?.evidence).toEqual([{ ...claim, toolCallId: 'rename-call' }]);
      }
    }
  });

  it('binds id-less tool evidence to distinct recorded calls with the claimed name and status', () => {
    const pythonClaim = {
      kind: 'tool-result',
      toolName: 'run_python_analysis',
      status: 'success',
      description: 'The sandbox computed the mean.',
    };
    const resultFor = (evidence: unknown[], receipts: Parameters<typeof withHarnessSubagentToolReceipts>[1]) =>
      withHarnessSubagentToolReceipts(
        { finishReason: 'tool-calls', terminalToolResult: outcomeEnvelope(outcomeReport('completed', { evidence })) },
        receipts,
      );
    const ranOnce = [
      { toolCallId: 'call_read', toolName: 'read_file', status: 'success' as const },
      { toolCallId: 'call_py', toolName: 'run_python_analysis', status: 'success' as const },
    ];

    const honest = resultFor([pythonClaim], ranOnce);
    expect(verifyHarnessSubagentOutcomeReport(honest)?.evidence).toEqual([{ ...pythonClaim, toolCallId: 'call_py' }]);
    expect(projectHarnessSubagentOutcomeReceipts(honest)).toEqual([ranOnce[1]]);
    expect(summarizeHarnessSubagentResult(honest)).toMatchObject({
      status: 'success',
      outcome: 'completed',
      evidence: [{ toolName: 'run_python_analysis', toolCallId: 'call_py', status: 'success' }],
    });
    // The compacted projection keeps enough of the ledger to re-verify.
    expect(
      verifyHarnessSubagentOutcomeReport({
        finishReason: 'tool-calls',
        terminalToolResult: outcomeEnvelope(outcomeReport('completed', { evidence: [pythonClaim] })),
        toolResults: { items: projectHarnessSubagentOutcomeReceipts(honest), verificationOnly: true },
      })?.evidence,
    ).toEqual([{ ...pythonClaim, toolCallId: 'call_py' }]);

    const rejected = {
      // The child never ran the tool it names.
      neverRan: resultFor([pythonClaim], [ranOnce[0]!]),
      // The only recorded call failed, so a success claim is fabricated.
      failedRun: resultFor(
        [pythonClaim],
        [{ toolCallId: 'call_py', toolName: 'run_python_analysis', status: 'error' }],
      ),
      // An id that is not in the ledger, such as a sandbox request id.
      unknownId: resultFor([{ ...pythonClaim, toolCallId: 'sandbox-request-7' }], ranOnce),
      // A bound id must still satisfy the report schema's id limit.
      oversizedLedgerId: resultFor(
        [pythonClaim],
        [{ toolCallId: 'x'.repeat(1_025), toolName: 'run_python_analysis', status: 'success' }],
      ),
      // A call whose recorded receipts disagree is never bound by name.
      ambiguousCall: resultFor(
        [pythonClaim],
        [
          { toolCallId: 'call_py', toolName: 'run_python_analysis', status: 'success' },
          { toolCallId: 'call_py', toolName: 'run_python_analysis', status: 'error' },
        ],
      ),
    };
    for (const [name, rawResult] of Object.entries(rejected)) {
      expect(verifyHarnessSubagentOutcomeReport(rawResult), name).toBeUndefined();
      expect(summarizeHarnessSubagentResult(rawResult), name).toMatchObject({ status: 'error' });
    }
  });

  // PF-7506: every citation shape of id-less and id-cited tool-result evidence.
  // A second description of a recorded receipt re-binds to it; a claim with no
  // recorded call of that name and status behind it still rejects the report.
  describe('binds each tool-result citation shape to the receipt ledger', () => {
    const claim = (toolName: string, status: 'success' | 'error' = 'success', toolCallId?: string) => ({
      kind: 'tool-result',
      toolName,
      status,
      description: `Observed ${toolName} (${status}).`,
      ...(toolCallId === undefined ? {} : { toolCallId }),
    });
    type Receipts = Parameters<typeof withHarnessSubagentToolReceipts>[1];
    const resultFor = (evidence: unknown[], receipts: Receipts) =>
      withHarnessSubagentToolReceipts(
        { finishReason: 'tool-calls', terminalToolResult: outcomeEnvelope(outcomeReport('completed', { evidence })) },
        receipts,
      );
    const ok = (toolCallId: string, toolName: string) => ({ toolCallId, toolName, status: 'success' as const });
    const failed = (toolCallId: string, toolName: string) => ({ toolCallId, toolName, status: 'error' as const });
    // The observed PF-7506 child: one search, one read, the read cited twice.
    const searchThenRead = [ok('call_search', 'search_papers'), ok('call_read', 'read_paper_content')];
    const readTwice = [ok('call_read_1', 'read_paper_content'), ok('call_read_2', 'read_paper_content')];

    it.each([
      ['one id-less claim, one matching call', [claim('read_paper_content')], searchThenRead, ['call_read']],
      [
        'the same call described twice without ids (PF-7506)',
        [claim('read_paper_content'), claim('read_paper_content')],
        searchThenRead,
        ['call_read', 'call_read'],
      ],
      [
        'a call cited by id, then described again without an id',
        [claim('read_paper_content', 'success', 'call_read'), claim('read_paper_content')],
        searchThenRead,
        ['call_read', 'call_read'],
      ],
      [
        'two id-less claims, two matching calls: distinct calls in execution order',
        [claim('read_paper_content'), claim('read_paper_content')],
        readTwice,
        ['call_read_1', 'call_read_2'],
      ],
      [
        'three id-less claims, two matching calls: the extra one re-binds to the first',
        [claim('read_paper_content'), claim('read_paper_content'), claim('read_paper_content')],
        readTwice,
        ['call_read_1', 'call_read_2', 'call_read_1'],
      ],
      [
        'different tools, each cited once without an id',
        [claim('search_papers'), claim('read_paper_content')],
        searchThenRead,
        ['call_search', 'call_read'],
      ],
      [
        'a failed call cited as failed beside a successful one',
        [claim('read_paper_content'), claim('search_papers', 'error'), claim('search_papers', 'error')],
        [ok('call_read', 'read_paper_content'), failed('call_search', 'search_papers')],
        ['call_read', 'call_search', 'call_search'],
      ],
      [
        'an id-less claim before an id-cited one on the same tool: the id-less claim takes the other call',
        [claim('read_paper_content'), claim('read_paper_content', 'success', 'call_read_1')],
        readTwice,
        ['call_read_2', 'call_read_1'],
      ],
      [
        'the same call cited twice by id',
        [claim('read_paper_content', 'success', 'call_read'), claim('read_paper_content', 'success', 'call_read')],
        searchThenRead,
        ['call_read', 'call_read'],
      ],
      [
        'an id-less claim beside a call whose receipts disagree: it binds the unambiguous call',
        [claim('read_paper_content')],
        [
          ok('call_mixed', 'read_paper_content'),
          failed('call_mixed', 'read_paper_content'),
          ok('call_read', 'read_paper_content'),
        ],
        ['call_read'],
      ],
    ] as const)('accepts %s', (_name, evidence, receipts, boundIds) => {
      const rawResult = resultFor([...evidence], [...receipts]);
      const verified = verifyHarnessSubagentOutcomeReport(rawResult);
      expect(verified?.evidence.map(item => item.toolCallId)).toEqual(boundIds);
      expect(summarizeHarnessSubagentResult(rawResult)).toMatchObject({ status: 'success', outcome: 'completed' });
      // The compacted ledger holds each cited receipt once and re-verifies.
      const projected = projectHarnessSubagentOutcomeReceipts(rawResult);
      expect(projected.map(receipt => receipt.toolCallId)).toEqual(
        receipts.map(receipt => receipt.toolCallId).filter(id => boundIds.includes(id)),
      );
      expect(
        verifyHarnessSubagentOutcomeReport({
          finishReason: 'tool-calls',
          terminalToolResult: outcomeEnvelope(outcomeReport('completed', { evidence: [...evidence] })),
          toolResults: { items: projected, verificationOnly: true },
        })?.evidence.map(item => item.toolCallId),
      ).toEqual(boundIds);
    });

    // Never-called tools, unknown ids, a success claim on a failed call and a
    // call with disagreeing receipts alone are rejected in the table above.
    it.each([
      [
        'a re-cited receipt beside a claim with no call behind it',
        [claim('read_paper_content'), claim('read_paper_content'), claim('verify_text_against_sources')],
        searchThenRead,
      ],
      [
        'a failure claim whose only matching call succeeded',
        [claim('read_paper_content'), claim('read_paper_content', 'error')],
        searchThenRead,
      ],
      ['an id-cited claim with the wrong tool name', [claim('search_papers', 'success', 'call_read')], searchThenRead],
      [
        'an id-cited claim with the wrong status',
        [claim('search_papers'), claim('read_paper_content', 'error', 'call_read')],
        searchThenRead,
      ],
      [
        're-citing when the only other matching call has disagreeing receipts',
        [claim('read_paper_content', 'success', 'call_read'), claim('read_paper_content', 'error')],
        [
          ok('call_read', 'read_paper_content'),
          ok('call_mixed', 'read_paper_content'),
          failed('call_mixed', 'read_paper_content'),
        ],
      ],
    ] as const)('rejects %s', (_name, evidence, receipts) => {
      const rawResult = resultFor([...evidence], [...receipts]);
      expect(verifyHarnessSubagentOutcomeReport(rawResult)).toBeUndefined();
      expect(summarizeHarnessSubagentResult(rawResult)).toMatchObject({ status: 'error' });
    });
  });

  it('verifies failed tool evidence from bounded Harness stream receipts omitted by FullOutput.toolResults', () => {
    const report = outcomeReport('blocked');
    const rawResult = withHarnessSubagentToolReceipts(
      {
        finishReason: 'tool-calls',
        terminalToolResult: outcomeEnvelope(report),
        // Mastra's current FullOutput omits locally thrown tool failures here.
        toolResults: [],
      },
      [{ toolCallId: 'compile-1', toolName: 'compile_latex', status: 'error' }],
    );

    expect(verifyHarnessSubagentOutcomeReport(rawResult)).toEqual(report);
    expect(projectHarnessSubagentOutcomeReceipts(rawResult)).toEqual([
      { toolCallId: 'compile-1', toolName: 'compile_latex', status: 'error' },
    ]);
    expect(summarizeHarnessSubagentResult(rawResult)).toMatchObject({
      status: 'error',
      outcome: 'blocked',
      issue: { code: 'compiler.unavailable' },
    });
  });

  it('fails closed when framework receipt capture overflows', () => {
    const rawResult = withHarnessSubagentToolReceipts(
      {
        finishReason: 'tool-calls',
        terminalToolResult: outcomeEnvelope(outcomeReport()),
        toolResults: [],
      },
      [{ toolCallId: 'compile-1', toolName: 'compile_latex', status: 'success' }],
      true,
    );

    expect(verifyHarnessSubagentOutcomeReport(rawResult)).toBeUndefined();
    expect(projectHarnessSubagentOutcomeReceipts(rawResult)).toEqual([]);
  });

  it('replaces provider-shaped reserved receipt fields with framework state', () => {
    const rawResult = withHarnessSubagentToolReceipts(
      {
        finishReason: 'tool-calls',
        terminalToolResult: outcomeEnvelope(outcomeReport()),
        toolResults: [],
        harnessToolReceipts: [{ toolCallId: 'compile-1', toolName: 'compile_latex', status: 'success' }],
        harnessToolReceiptsOverflow: true,
      },
      [],
    ) as Record<string, unknown>;

    expect(rawResult).not.toHaveProperty('harnessToolReceipts');
    expect(rawResult).not.toHaveProperty('harnessToolReceiptsOverflow');
    expect(verifyHarnessSubagentOutcomeReport(rawResult)).toBeUndefined();
  });

  it('executes as a terminal tool with the same validated value used by recovery', async () => {
    const tool = createSubagentOutcomeReportTool();
    const input = {
      outcome: 'completed' as const,
      summary: 'Source and compilation were verified.',
      evidence: [
        {
          kind: 'source' as const,
          description: 'The edited source was re-read.',
          reference: 'chapters/results.tex',
        },
      ],
    };

    const output = await tool.execute!(input, {} as never);
    expect(output).toEqual({ kind: HARNESS_SUBAGENT_OUTCOME_REPORT_KIND, ...input });
    expect(await tool.terminalResult!.isSuccess(output as never, {} as never)).toBe(true);
    expect(await tool.terminalResult!.project!(output as never, {} as never)).toEqual(output);
  });

  it('rejects blocked tool execution without a durable issue', async () => {
    const tool = createSubagentOutcomeReportTool();
    const output = await tool.execute!(
      {
        outcome: 'blocked',
        summary: 'Compiler unavailable.',
        evidence: [{ kind: 'analysis', description: 'The dependency did not respond.' }],
      } as never,
      {} as never,
    );

    expect(output).toMatchObject({ error: true });
  });
});
