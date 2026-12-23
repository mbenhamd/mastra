import { describe, expect, it, vi } from 'vitest';

vi.mock('zod', async () => {
  const zodV3 = await import('zod/v3');
  return { ...zodV3, default: zodV3.default };
});

import {
  HARNESS_SUBAGENT_DIRECT_ANSWER_KIND,
  harnessSubagentDirectAnswerSchema,
  parseHarnessTerminalToolResultArtifacts,
} from './terminal-subagent-result';

const answerWith = (artifact: unknown) => ({
  kind: HARNESS_SUBAGENT_DIRECT_ANSWER_KIND,
  subagentSessionId: 'session-1',
  text: 'Finished.',
  artifacts: [artifact],
});

describe('subagent terminal artifacts with the supported Zod 3 peer', () => {
  it.each([
    ['Infinity', Infinity],
    ['-Infinity', -Infinity],
    ['a nested Infinity', { rows: [1, { total: Infinity }] }],
    ['NaN', NaN],
  ])('rejects %s, which JSON would store as null', (_name, artifact) => {
    expect(harnessSubagentDirectAnswerSchema.safeParse(answerWith(artifact)).success).toBe(false);
  });

  it.each([
    ['a function', () => 'late'],
    ['undefined', undefined],
    ['a bigint', 1n],
  ])('rejects %s, which JSON cannot hold', (_name, artifact) => {
    expect(harnessSubagentDirectAnswerSchema.safeParse(answerWith({ artifact })).success).toBe(false);
  });

  it.each([['report.pdf'], [0], [-1.5], [false], [null], [{ rows: [1, { total: 2.5, note: null }] }]])(
    'keeps %j as it is',
    artifact => {
      expect(harnessSubagentDirectAnswerSchema.parse(answerWith(artifact))).toEqual(answerWith(artifact));
    },
  );

  it('reads the artifacts of a domain terminal tool result', () => {
    const artifacts = [{ path: 'report.pdf', pages: 3 }];

    expect(
      parseHarnessTerminalToolResultArtifacts({
        status: 'success',
        items: [
          {
            toolName: 'publish_report',
            toolCallId: 'call-1',
            status: 'success',
            value: { text: 'Published.', artifacts },
          },
        ],
      }),
    ).toEqual(artifacts);
  });
});
