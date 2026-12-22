import { describe, expect, it, vi } from 'vitest';

vi.mock('zod', async () => {
  const zodV3 = await import('zod/v3');
  return { ...zodV3, default: zodV3.default };
});

import { terminalToolResultSchema } from './schemas';

const resultWith = (value: unknown) => ({
  status: 'success',
  items: [{ toolName: 'finish', toolCallId: 'call-1', status: 'success', value }],
});

describe('terminalToolResultSchema with the supported Zod 3 peer', () => {
  it.each([
    ['Infinity', Infinity],
    ['-Infinity', -Infinity],
    ['a nested Infinity', { rows: [1, { total: Infinity }] }],
    ['NaN', NaN],
  ])('rejects %s, which JSON would store as null', (_name, value) => {
    expect(terminalToolResultSchema.safeParse(resultWith(value)).success).toBe(false);
  });

  it.each([[0], [-1.5], [Number.MAX_VALUE], [Number.MIN_VALUE], [{ rows: [1, { total: 2.5, note: null }] }]])(
    'keeps %j as it is',
    value => {
      expect(terminalToolResultSchema.parse(resultWith(value))).toEqual(resultWith(value));
    },
  );
});
