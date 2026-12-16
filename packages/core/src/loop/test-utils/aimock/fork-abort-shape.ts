import { expect } from 'vitest';

/**
 * Fork PF-2246: an abort that wins at a step boundary ends the run with finishReason 'abort' and no
 * abort chunk; an abort that cuts a model stream ends 'aborted' with exactly one abort chunk. Upstream
 * scenarios expect only the second shape (PF-11637 sync).
 */
export async function expectStopped(
  output: { finishReason: Promise<unknown> | unknown },
  chunks: Array<{ type: string }> | undefined,
): Promise<'aborted' | 'abort'> {
  const reason = await output.finishReason;
  expect(['aborted', 'abort']).toContain(reason);
  expect(chunks?.filter(chunk => chunk.type === 'abort')).toHaveLength(reason === 'aborted' ? 1 : 0);
  return reason as 'aborted' | 'abort';
}
