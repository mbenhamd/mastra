import { safeStringify } from '@mastra/core/utils';
import { describe, expect, it } from 'vitest';
import type { SerializedStreamChunk } from './serialize';
import { serializeStreamChunk } from './serialize';

function expectJson(result: ReturnType<typeof serializeStreamChunk>): string {
  expect(result.ok).toBe(true);
  return (result as { ok: true; json: string }).json;
}

describe('serializeStreamChunk', () => {
  it('serializes plain JSON values', () => {
    const result = serializeStreamChunk({ type: 'workflow-finish', payload: { workflowStatus: 'success' } });
    expect(expectJson(result)).toBe(
      JSON.stringify({ type: 'workflow-finish', payload: { workflowStatus: 'success' } }),
    );
  });

  it('serializes BigInt values as strings', () => {
    const chunk = { type: 'workflow-step-result', payload: { output: { count: 42n } } };
    const json = expectJson(serializeStreamChunk(chunk));
    expect(JSON.parse(json)).toEqual({ type: 'workflow-step-result', payload: { output: { count: '42' } } });
  });

  it('serializes circular references as "[Circular]"', () => {
    const payload: Record<string, unknown> = { id: 'step' };
    payload.self = payload;
    const json = expectJson(serializeStreamChunk({ type: 'workflow-step-result', payload }));
    expect(JSON.parse(json)).toEqual({ type: 'workflow-step-result', payload: { id: 'step', self: '[Circular]' } });
  });

  it('returns the error when the chunk cannot be serialized at all', () => {
    const chunk = {
      type: 'workflow-step-result',
      toJSON() {
        throw new Error('boom from toJSON');
      },
    };
    const result = serializeStreamChunk(chunk);
    expect(result.ok).toBe(false);
    expect((result as { ok: false; error: Error }).error.message).toBe('boom from toJSON');
  });

  describe('when a chunk carries an Error in its payload', () => {
    class NotFoundError extends Error {
      constructor(ref: string) {
        super(`Knowledge page "${ref}" not found.`);
        this.name = 'NotFoundError';
      }
    }

    it('keeps the error message, which JSON would drop', () => {
      const chunk = {
        type: 'tool-error',
        payload: { toolCallId: 'c1', toolName: 'knowledge_read', error: new NotFoundError('site:mastra#pricing') },
      };
      const json = expectJson(serializeStreamChunk(chunk));
      expect(JSON.parse(json).payload.error).toEqual({
        name: 'NotFoundError',
        message: 'Knowledge page "site:mastra#pricing" not found.',
      });
    });

    it('keeps the message of an error rebuilt by the agent loop, whose name is an own field', () => {
      // deserializeToolError assigns `name`, so the old wire shape was `{ "name": "Error" }`.
      const error = new Error('Knowledge page "site:mastra#pricing-tiers" not found.');
      error.name = 'Error';
      const json = expectJson(serializeStreamChunk({ type: 'tool-error', payload: { toolCallId: 'c1', error } }));
      expect(JSON.parse(json).payload.error).toEqual({
        name: 'Error',
        message: 'Knowledge page "site:mastra#pricing-tiers" not found.',
      });
    });

    it('sends no stack and leaves the original chunk untouched', () => {
      const error = new Error('boom');
      const chunk = { type: 'error', payload: { error } };
      const json = expectJson(serializeStreamChunk(chunk));
      expect(JSON.parse(json).payload.error).toEqual({ message: 'boom' });
      expect(chunk.payload.error).toBe(error);
    });

    it('sends no stack for an error that already arrives as a plain object, such as a replayed one', () => {
      const json = expectJson(
        serializeStreamChunk({
          type: 'error',
          payload: {
            error: { id: 'TEST_ERROR', name: 'ProviderError', message: 'Provider unavailable', stack: 'at x' },
          },
        }),
      );
      expect(JSON.parse(json).payload.error).toEqual({
        id: 'TEST_ERROR',
        name: 'ProviderError',
        message: 'Provider unavailable',
      });
    });

    describe('when the error class curates its own JSON', () => {
      class ProviderError extends Error {
        requestBodyValues = { apiKey: 'sk-live-secret' };
        constructor() {
          super('provider said no');
          this.name = 'ProviderError';
        }
        toJSON() {
          return { name: this.name, message: this.message };
        }
      }

      it('sends only what its toJSON sends, plus the message', () => {
        const json = expectJson(serializeStreamChunk({ type: 'error', payload: { error: new ProviderError() } }));
        expect(JSON.parse(json).payload.error).toEqual({ name: 'ProviderError', message: 'provider said no' });
        expect(json).not.toContain('sk-live-secret');
      });

      it('keeps the codes and cause a MastraError-style toJSON sends, without a stack', () => {
        class CodedError extends Error {
          toJSON() {
            return { message: this.message, code: 'KNOWLEDGE_PAGE_NOT_FOUND', cause: { id: 'INNER' }, stack: 'at x' };
          }
        }
        const json = expectJson(serializeStreamChunk({ type: 'error', payload: { error: new CodedError('inner') } }));
        expect(JSON.parse(json).payload.error).toEqual({
          message: 'inner',
          code: 'KNOWLEDGE_PAGE_NOT_FOUND',
          cause: { id: 'INNER' },
        });
      });
    });
  });
});

describe('serializeStreamChunk fast-path equivalence with the replacer-based safe path', () => {
  /**
   * Verbatim copy of the previous `serializeStreamChunk` implementation
   * (always `safeStringify`, replacer mode). The fast-path implementation must
   * produce byte-identical results — same `ok` flag, same `json` string, same
   * error message — for every input class below.
   */
  function referenceSerialize(chunk: unknown): SerializedStreamChunk {
    try {
      return { ok: true, json: safeStringify(chunk) };
    } catch (error) {
      return { ok: false, error: error instanceof Error ? error : new Error(String(error)) };
    }
  }

  const circular: Record<string, unknown> = { type: 'workflow-step-result', id: 'c1' };
  circular.self = circular;

  const circularThroughArray: { type: string; items: unknown[] } = { type: 'workflow-step-result', items: [] };
  circularThroughArray.items.push(circularThroughArray);

  const sharedRef = { reused: true };

  const DEEP_LEVELS = 2000;
  const veryDeep: Record<string, unknown> = { depth: 0 };
  let cursor = veryDeep;
  for (let i = 1; i <= DEEP_LEVELS; i++) {
    const child: Record<string, unknown> = { depth: i };
    cursor.child = child;
    cursor = child;
  }

  const throwingGetter: Record<string, unknown> = { type: 'workflow-step-result' };
  Object.defineProperty(throwingGetter, 'bad', {
    enumerable: true,
    get() {
      throw new Error('boom from getter');
    },
  });

  // eslint-disable-next-line no-sparse-arrays
  const sparseArray = [1, , 3];

  const cases: Array<[name: string, chunk: unknown]> = [
    ['plain flat object', { type: 'text-delta', payload: { id: 'msg_1', text: 'hello world' } }],
    [
      'nested object with arrays',
      {
        type: 'step-finish',
        payload: {
          output: { steps: [{ n: 1 }, { n: 2, nested: { deep: [true, null] } }], usage: { inputTokens: 10 } },
        },
      },
    ],
    ['unicode, separators, emoji, control chars', { text: 'héllo \u2028\u2029 “quotes” \\ " \n\t 🚀 \u0000 end' }],
    ['lone surrogate', { text: '\uD800' }],
    ['Date object (built-in toJSON)', { at: new Date('2026-08-01T12:34:56.789Z') }],
    ['undefined root', undefined],
    ['null root', null],
    ['string root', 'chunk'],
    ['number root', 42],
    ['boolean root', false],
    ['function root', () => 1],
    ['symbol root', Symbol('root')],
    ['undefined properties', { a: undefined, b: 1, c: undefined }],
    ['function and symbol properties', { fn: () => 1, sym: Symbol('s'), keep: true }],
    ['NaN, Infinity, -Infinity, -0', { nan: NaN, inf: Infinity, ninf: -Infinity, nzero: -0 }],
    ['sparse array', sparseArray],
    ['custom toJSON object', { custom: { toJSON: () => ({ replaced: true }) } }],
    ['toJSON returning undefined', { custom: { toJSON: () => undefined } }],
    ['toJSON at root', { toJSON: () => 'flattened' }],
    ['toJSON returning BigInt (fast path throws, fallback converts)', { v: { toJSON: () => 10n } }],
    ['Map and Set (serialize as empty objects)', { map: new Map([['k', 'v']]), set: new Set([1, 2]) }],
    ['shared non-circular reference (not [Circular])', { first: sharedRef, second: sharedRef }],
    [`very deep nesting (${DEEP_LEVELS} levels)`, veryDeep],
    ['circular reference', circular],
    ['circular reference through array', circularThroughArray],
    ['BigInt property', { count: 42n }],
    ['BigInt root', 42n],
    ['BigInt values nested in array', { values: [1n, 2n, 3n] }],
  ];

  it.each(cases)('%s: byte-identical to the safe path', (_name, chunk) => {
    const actual = serializeStreamChunk(chunk);
    const expected = referenceSerialize(chunk);

    expect(actual.ok).toBe(expected.ok);
    if (expected.ok) {
      expect((actual as { ok: true; json: string }).json).toBe(expected.json);
    }
  });

  it('reports the same error as the safe path for a throwing toJSON', () => {
    const chunk = {
      type: 'workflow-step-result',
      toJSON() {
        throw new Error('boom from toJSON');
      },
    };

    const actual = serializeStreamChunk(chunk);
    const expected = referenceSerialize(chunk);

    expect(actual.ok).toBe(false);
    expect(expected.ok).toBe(false);
    expect((actual as { ok: false; error: Error }).error.message).toBe(
      (expected as { ok: false; error: Error }).error.message,
    );
  });

  it('reports the same error as the safe path for a throwing getter', () => {
    const actual = serializeStreamChunk(throwingGetter);
    const expected = referenceSerialize(throwingGetter);

    expect(actual.ok).toBe(false);
    expect(expected.ok).toBe(false);
    expect((actual as { ok: false; error: Error }).error.message).toBe('boom from getter');
    expect((expected as { ok: false; error: Error }).error.message).toBe('boom from getter');
  });
});
