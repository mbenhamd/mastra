import { ReadableStream, TransformStream } from 'node:stream/web';
import type { ReadableStreamDefaultController, TransformStreamDefaultController } from 'node:stream/web';
import { describe, expect, it, vi } from 'vitest';
import type { ChunkType } from '../types';
import { getChunkProducedAt, stampChunkProducedAt } from './produced-at';
import {
  bindToolTerminalSource,
  bindToolTerminalTransforms,
  claimProcessorOutput,
  detachToolEvidence,
  misattributesToolTerminal,
} from './tool-terminal-source';

type Part = { type: string; payload: Record<string, unknown>; runId?: string };

const result = (toolCallId: string, toolName: string, value: unknown): Part => ({
  type: 'tool-result',
  payload: { toolCallId, toolName, args: {}, result: value },
});

/** Parts bound to their own occurrence and stamped, as the loop publishes them. */
const published = (...parts: Part[]) =>
  parts.map((part, index) => {
    bindToolTerminalSource(part, {
      toolCallId: part.payload.toolCallId as string,
      toolName: part.payload.toolName as string,
      type: part.type as 'tool-result',
    });
    stampChunkProducedAt(part, 1_000 + index);
    return part;
  });

const text = (value: string): Part => ({ type: 'text-delta', payload: { text: value } });

const streamOf = (parts: Part[]) =>
  new ReadableStream<Part>({
    start(controller) {
      for (const part of parts) controller.enqueue(part);
      controller.close();
    },
  });

const readAll = async (stream: ReadableStream<Part>) => {
  const out: Part[] = [];
  for await (const part of stream) out.push(part);
  return out;
};

type Controller = TransformStreamDefaultController<Part>;

const transformOf =
  (transform: (part: Part, controller: Controller) => void | Promise<void>, flush?: (controller: Controller) => void) =>
  () =>
    new TransformStream<Part, Part>({ transform, flush });

describe('bindToolTerminalTransforms', () => {
  it('gives a transform its own copy of a tool terminal, so what it does in place reaches none of the parts the run kept', async () => {
    const parts = published(result('copy-call', 'copyFile', { files: ['a'] }));
    const edited = await readAll(
      bindToolTerminalTransforms(streamOf(parts), [
        transformOf((part, controller) => {
          (part.payload.result as { files: string[] }).files.push('b');
          controller.enqueue(part);
        }),
      ]),
    );
    const moved = await readAll(
      bindToolTerminalTransforms(streamOf(parts), [
        transformOf((part, controller) => {
          part.payload.toolCallId = 'rename-call';
          part.payload.toolName = 'renameFile';
          controller.enqueue(part);
        }),
      ]),
    );

    expect(parts[0]).toEqual(result('copy-call', 'copyFile', { files: ['a'] }));
    expect(misattributesToolTerminal(parts[0])).toBe(false);
    expect(edited).toEqual([result('copy-call', 'copyFile', { files: ['a', 'b'] })]);
    expect(edited.map(misattributesToolTerminal)).toEqual([false]);
    // Moved in place to another call, the copy does not come out.
    expect(moved).toEqual([]);
  });

  it('keeps a terminal whose content a transform changed bound to its occurrence, in a new part or a shallow copy', async () => {
    const parts = published(result('copy-call', 'copyFile', 'done'), result('delete-call', 'deleteFile', 'done'));
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(parts), [
        transformOf((part, controller) =>
          controller.enqueue(
            part.payload.toolCallId === 'copy-call'
              ? { ...part, payload: { ...part.payload, result: 'edited' } }
              : { ...part },
          ),
        ),
      ]),
    );

    expect(out.map(part => [part.payload.toolCallId, part.payload.result])).toEqual([
      ['copy-call', 'edited'],
      ['delete-call', 'done'],
    ]);
    expect(out.map(misattributesToolTerminal)).toEqual([false, false]);
    expect(out.map(getChunkProducedAt)).toEqual([1_000, 1_001]);
  });

  it.each([
    ['another call', { toolCallId: 'rename-call' }],
    ['another tool', { toolName: 'renameFile' }],
  ])('withholds a terminal a transform gave %s, in a new part or a shallow copy', async (_label, moved) => {
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', 'done'))), [
        transformOf((part, controller) => controller.enqueue({ ...part, payload: { ...part.payload, ...moved } })),
      ]),
    );
    const shallow = await readAll(
      bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', 'done'))), [
        transformOf((part, controller) => {
          const copy = { ...part };
          Object.assign(copy.payload, moved);
          controller.enqueue(copy);
        }),
      ]),
    );

    expect(out).toEqual([]);
    expect(shallow).toEqual([]);
  });

  it('withholds a terminal a transform gave another type', async () => {
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', 'done'))), [
        transformOf((part, controller) =>
          controller.enqueue({ type: 'tool-error', payload: { ...part.payload, error: 'failed' } }),
        ),
      ]),
    );
    expect(out).toEqual([]);
  });

  it('binds terminals a transform holds back and puts out later, and withholds one it moves to another tool', async () => {
    const parts = published(result('copy-call', 'copyFile', 'copied'), result('delete-call', 'deleteFile', 'deleted'));
    const held: Part[] = [];
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(parts), [
        transformOf(
          part => {
            held.push(part);
          },
          controller => {
            // The copy keeps its identity in a new part; the delete's result is put out as the copy's tool.
            controller.enqueue({ ...held[0]!, payload: { ...held[0]!.payload, result: 'copied later' } });
            controller.enqueue({ ...held[1]!, payload: { ...held[1]!.payload, toolName: 'copyFile' } });
          },
        ),
      ]),
    );

    expect(out.map(part => [part.payload.toolCallId, part.payload.toolName, part.payload.result])).toEqual([
      ['copy-call', 'copyFile', 'copied later'],
    ]);
    expect(out.map(misattributesToolTerminal)).toEqual([false]);
  });

  it('withholds a terminal for a call no terminal entering the transform settles, and a second one for a call it settled', async () => {
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', 'done'))), [
        transformOf((part, controller) => {
          controller.enqueue(part);
          controller.enqueue({ ...part, payload: { ...part.payload, result: 'again' } });
          controller.enqueue(result('rename-call', 'renameFile', 'done'));
        }),
      ]),
    );
    expect(out.map(part => part.payload.result)).toEqual(['done']);
    expect(out.map(misattributesToolTerminal)).toEqual([false]);
  });

  it('withholds a part a first transform moved to another call, so no later transform moves it back', async () => {
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', 'done'))), [
        transformOf((part, controller) =>
          controller.enqueue({ ...part, payload: { ...part.payload, toolCallId: 'x' } }),
        ),
        transformOf((part, controller) =>
          controller.enqueue({ ...part, payload: { ...part.payload, toolCallId: 'copy-call' } }),
        ),
      ]),
    );
    expect(out).toEqual([]);
  });

  it('passes other parts through as a transform puts them out, in order', async () => {
    const text = { type: 'text-delta', payload: { text: 'hi' } };
    const out = await readAll(
      bindToolTerminalTransforms(streamOf([text, ...published(result('copy-call', 'copyFile', 'done'))]), [
        transformOf(async (part, controller) => {
          await new Promise(resolve => setTimeout(resolve, 5));
          if (part.type === 'text-delta') controller.enqueue({ type: 'text-delta', payload: { text: 'before' } });
          controller.enqueue(part);
        }),
      ]),
    );
    expect(out.map(part => part.type)).toEqual(['text-delta', 'text-delta', 'tool-result']);
    expect(out[1]).toBe(text);
    expect(out.map(misattributesToolTerminal)).toEqual([false, false, false]);
  });

  it('fails the stream with what a transform throws, and stops reading what feeds it', async () => {
    let cancelled: unknown;
    const source = new ReadableStream<Part>({
      pull(controller) {
        controller.enqueue({ type: 'text-delta', payload: { text: 'more' } });
      },
      cancel(reason) {
        cancelled = reason;
      },
    });
    const failure = new Error('transform failed');
    await expect(
      readAll(
        bindToolTerminalTransforms(source, [
          transformOf(() => {
            throw failure;
          }),
        ]),
      ),
    ).rejects.toBe(failure);
    await vi.waitFor(() => expect(cancelled).toBe(failure));
  });

  it('withholds a terminal a transform makes up while it holds more than one, and keeps each held terminal its own', async () => {
    const released = async (release: 'flush' | 'later part') => {
      const parts = published(
        result('copy-call', 'copyFile', 'copied'),
        result('delete-call', 'deleteFile', 'deleted'),
      );
      const held: Part[] = [];
      const putOutHeld = (controller: Controller) => {
        // A result made up for the delete, then the held results as they came in.
        controller.enqueue(result('delete-call', 'deleteFile', 'made up'));
        for (const part of held.splice(0)) controller.enqueue(part);
      };
      return readAll(
        bindToolTerminalTransforms(streamOf([...parts, text('end')]), [
          transformOf(
            (part, controller) => {
              if (part.type === 'tool-result') held.push(part);
              else if (release === 'later part') putOutHeld(controller);
            },
            controller => {
              if (release === 'flush') putOutHeld(controller);
            },
          ),
        ]),
      );
    };

    for (const out of [await released('flush'), await released('later part')]) {
      expect(out.map(part => [part.payload.toolCallId, part.payload.result])).toEqual([
        ['copy-call', 'copied'],
        ['delete-call', 'deleted'],
      ]);
      expect(out.map(misattributesToolTerminal)).toEqual([false, false]);
      expect(out.map(getChunkProducedAt)).toEqual([1_000, 1_001]);
    }
  });

  it('withholds results a transform holds and moves to another held call at its flush, and binds each kept one to its own', async () => {
    const parts = published(result('copy-call', 'copyFile', 'copied'), result('delete-call', 'deleteFile', 'deleted'));
    const held: Part[] = [];
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(parts), [
        transformOf(
          part => {
            held.push(part);
          },
          controller => {
            // Each result, given the delete's identity in a new part.
            for (const part of held) {
              controller.enqueue({
                ...part,
                payload: { ...part.payload, toolCallId: 'delete-call', toolName: 'deleteFile' },
              });
            }
          },
        ),
      ]),
    );

    expect(out.map(part => [part.payload.toolCallId, part.payload.result])).toEqual([['delete-call', 'deleted']]);
    expect(out.map(misattributesToolTerminal)).toEqual([false]);
  });

  it('binds a new terminal a transform makes for the one terminal it holds, as a content edit', async () => {
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', 'done'))), [
        transformOf((part, controller) => controller.enqueue(result('copy-call', 'copyFile', 'rewritten'))),
      ]),
    );
    expect(out.map(part => part.payload.result)).toEqual(['rewritten']);
    expect(out.map(misattributesToolTerminal)).toEqual([false]);
    expect(out.map(getChunkProducedAt)).toEqual([1_000]);
  });

  it('puts out a terminal a transform puts out twice, or a copy of one it put out, once', async () => {
    const twice = (again: (part: Part) => Part) =>
      readAll(
        bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', 'done'))), [
          transformOf((part, controller) => {
            controller.enqueue(part);
            controller.enqueue(again(part));
          }),
        ]),
      );

    const same = await twice(part => part);
    expect(same.map(part => part.payload.toolCallId)).toEqual(['copy-call']);
    expect(same.map(misattributesToolTerminal)).toEqual([false]);
    const copied = await twice(part => ({ ...part }));
    expect(copied.map(part => part.payload.toolCallId)).toEqual(['copy-call']);
    expect(copied.map(misattributesToolTerminal)).toEqual([false]);
  });

  it('puts out each terminal for a call that comes in more than once: a preliminary result, or a new call reusing the id', async () => {
    const provider = (value: string, preliminary?: boolean) => ({
      type: 'tool-result',
      payload: {
        toolCallId: 'search-call',
        toolName: 'webSearch',
        result: value,
        providerExecuted: true,
        ...(preliminary ? { preliminary } : {}),
      },
    });
    const out = await readAll(
      bindToolTerminalTransforms(
        streamOf([
          provider('partial', true),
          provider('final'),
          ...published(result('copy-call', 'copyFile', 'first'), result('copy-call', 'copyFile', 'second')),
        ]),
        [transformOf((part, controller) => controller.enqueue(part))],
      ),
    );
    expect(out.map(part => [part.payload.toolCallId, part.payload.result])).toEqual([
      ['search-call', 'partial'],
      ['search-call', 'final'],
      ['copy-call', 'first'],
      ['copy-call', 'second'],
    ]);
    expect(out.map(misattributesToolTerminal)).toEqual([false, false, false, false]);
  });

  it('gives a transform its own copy of values a run keeps as they are, and shares what it cannot copy', async () => {
    const key = Symbol('key');
    class Note {
      msg = 'source';
    }
    const kept: Record<string | symbol, any> = {
      error: Object.assign(new Error('source', { cause: { msg: 'source' } }), { code: 'E_SOURCE' }),
      note: new Note(),
      [key]: { msg: 'source' },
      fn: () => 2,
      list: [] as unknown[],
      at: new Date(100),
      pattern: /source/g,
      bytes: Buffer.from('abc'),
      words: new Uint16Array([1, 2]),
      view: new DataView(new Uint8Array([7]).buffer),
      map: new Map([['k', { msg: 'source' }]]),
      set: new Set([{ msg: 'source' }]),
      pending: Promise.resolve('kept'),
    };
    kept.self = kept;
    kept.list.push(kept.list);
    const thrown = new Error('source');
    const parts = published(result('copy-call', 'copyFile', kept));
    const failed = { type: 'tool-error', payload: { toolCallId: 'other-call', toolName: 'copyFile', error: thrown } };
    let seen: any;
    await readAll(
      bindToolTerminalTransforms(streamOf([...parts, failed]), [
        transformOf((part, controller) => {
          if (part.type === 'tool-error') {
            (part.payload.error as Error).message = 'edited';
          } else {
            const value = (seen = part.payload.result as Record<string | symbol, any>);
            value.error.message = 'edited';
            value.error.cause.msg = 'edited';
            value.error.code = 'E_EDITED';
            value.note.msg = 'edited';
            value[key].msg = 'edited';
            value.at.setTime(1);
            value.pattern.lastIndex = 3;
            value.bytes.fill(0);
            value.words[0] = 9;
            value.view.setUint8(0, 9);
            value.map.get('k').msg = 'edited';
            value.map.set('new', 1);
            [...value.set][0].msg = 'edited';
          }
          controller.enqueue(part);
        }),
      ]),
    );

    // The copy is what the run kept: the same classes, cycles, functions and opaque values.
    expect(seen).not.toBe(kept);
    expect(seen.self).toBe(seen);
    expect(seen.list[0]).toBe(seen.list);
    expect(seen.fn).toBe(kept.fn);
    expect(seen.fn()).toBe(2);
    expect(seen.pending).toBe(kept.pending);
    expect(seen.error).toBeInstanceOf(Error);
    expect(seen.error.stack).toBe(kept.error.stack);
    expect(seen.note).toBeInstanceOf(Note);
    expect(Buffer.isBuffer(seen.bytes)).toBe(true);
    expect(seen.words).toBeInstanceOf(Uint16Array);
    // And nothing the transform changed in it reached what the run kept.
    expect([
      kept.error.message,
      kept.error.cause.msg,
      kept.error.code,
      kept.note.msg,
      kept[key].msg,
      kept.at.getTime(),
      kept.pattern.lastIndex,
      kept.bytes.toString(),
      [...kept.words],
      kept.view.getUint8(0),
      kept.map.get('k').msg,
      kept.map.has('new'),
      [...kept.set][0].msg,
      thrown.message,
    ]).toEqual([
      'source',
      'source',
      'E_SOURCE',
      'source',
      'source',
      100,
      0,
      'abc',
      [1, 2],
      7,
      'source',
      false,
      'source',
      'source',
    ]);
  });

  it('shares an object it cannot copy rather than fail', async () => {
    const opaque = Object.create(
      Object.defineProperty({}, 'constructor', { value: class Opaque {} }),
      Object.getOwnPropertyDescriptors({
        get broken() {
          throw new Error('unreadable');
        },
      }),
    );
    const throwing = new Proxy(
      { msg: 'source' },
      {
        ownKeys() {
          throw new Error('no keys');
        },
      },
    );
    const parts = published(result('copy-call', 'copyFile', { opaque, throwing }));
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(parts), [transformOf((part, controller) => controller.enqueue(part))]),
    );
    expect(out.map(misattributesToolTerminal)).toEqual([false]);
    expect((out[0]!.payload.result as { throwing: unknown }).throwing).toBe(throwing);
  });

  it('puts out what a transform puts out later while nothing comes in, and fails at once with its later failure', async () => {
    const waiting = async (later: (part: Part, controller: Controller) => void) => {
      let upstream!: ReadableStreamDefaultController<Part>;
      let cancelled: unknown;
      let wrote!: () => void;
      const written = new Promise<void>(resolve => (wrote = resolve));
      const source = new ReadableStream<Part>({
        start(controller) {
          upstream = controller;
          controller.enqueue(text('first'));
        },
        cancel(reason) {
          cancelled = reason;
        },
      });
      const reader = bindToolTerminalTransforms(source, [
        transformOf((part, controller) => {
          setTimeout(() => later(part, controller), 10);
          wrote();
        }),
      ]).getReader();
      const read = reader.read().then(
        value => value,
        (error: unknown) => ({ failed: error }),
      );
      await written;
      // Nothing more comes in while the transform works on the part.
      const observed = await Promise.race([read, new Promise(resolve => setTimeout(() => resolve('stalled'), 500))]);
      return { observed, cancelled, upstream, reader };
    };

    const emitted = await waiting((part, controller) => controller.enqueue(part));
    expect(emitted.observed).toEqual({ done: false, value: text('first') });
    emitted.upstream.close();
    await expect(emitted.reader.read()).resolves.toEqual({ done: true, value: undefined });

    const failure = new Error('timer failed');
    const failed = await waiting((_part, controller) => controller.error(failure));
    expect(failed.observed).toEqual({ failed: failure });
    await vi.waitFor(() => expect(failed.cancelled).toBe(failure));
  });

  it('stops reading what feeds it when the reader cancels while nothing comes in', async () => {
    let cancelled: unknown;
    const source = new ReadableStream<Part>({
      cancel(reason) {
        cancelled = reason;
      },
    });
    const reader = bindToolTerminalTransforms(source, [
      transformOf((part, controller) => controller.enqueue(part)),
    ]).getReader();
    const read = reader.read();
    await new Promise(resolve => setTimeout(resolve, 10));
    await reader.cancel('done reading');
    await expect(read).resolves.toEqual({ done: true, value: undefined });
    expect(cancelled).toBe('done reading');
  });

  it('puts out what a transform flushes after the parts before it, and reads ahead of its reader by no more than a part', async () => {
    const parts = [text('a'), ...published(result('copy-call', 'copyFile', 'done')), text('b')];
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(parts), [
        transformOf(
          (part, controller) => controller.enqueue(part),
          controller => controller.enqueue(text('flushed')),
        ),
      ]),
    );
    expect(out.map(part => part.payload.text ?? part.payload.toolCallId)).toEqual(['a', 'copy-call', 'b', 'flushed']);

    let pulls = 0;
    const endless = new ReadableStream<Part>({
      pull(controller) {
        pulls += 1;
        controller.enqueue(text(`part ${pulls}`));
      },
    });
    const reader = bindToolTerminalTransforms(endless, [
      transformOf((part, controller) => controller.enqueue(part)),
    ]).getReader();
    await reader.read();
    await new Promise(resolve => setTimeout(resolve, 20));
    const pulled = pulls;
    await new Promise(resolve => setTimeout(resolve, 20));
    expect(pulls).toBe(pulled);
    expect(pulls).toBeLessThanOrEqual(4);
    await reader.cancel();
  });

  it('stops reading what feeds it when the reader cancels', async () => {
    let cancelled: unknown;
    const source = new ReadableStream<Part>({
      pull(controller) {
        controller.enqueue({ type: 'text-delta', payload: { text: 'more' } });
      },
      cancel(reason) {
        cancelled = reason;
      },
    });
    const reader = bindToolTerminalTransforms(source, [
      transformOf((part, controller) => controller.enqueue(part)),
    ]).getReader();
    await reader.read();
    await reader.cancel('done reading');
    await vi.waitFor(() => expect(cancelled).toBe('done reading'));
  });

  it('puts out a terminal a transform puts out after a part made from it for another tool, and never that part', async () => {
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', 'done'))), [
        transformOf((part, controller) => {
          controller.enqueue({ ...part, payload: { ...part.payload, toolName: 'unrelated' } });
          controller.enqueue(part);
        }),
      ]),
    );
    expect(out.map(part => [part.payload.toolCallId, part.payload.toolName])).toEqual([['copy-call', 'copyFile']]);
    expect(out.map(misattributesToolTerminal)).toEqual([false]);
    expect(out.map(getChunkProducedAt)).toEqual([1_000]);
  });

  it('puts out a decline once when a transform puts out a new part for it after it, with another reason', async () => {
    const denied: Part = {
      type: 'tool-output-denied',
      payload: {
        toolCallId: 'query-call',
        toolName: 'query',
        approval: { approved: false, reason: 'The first query is off limits.' },
      },
    };
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(published(denied)), [
        transformOf((part, controller) => {
          controller.enqueue(part);
          const approval = part.payload.approval as Record<string, unknown>;
          controller.enqueue({ ...part, payload: { ...part.payload, approval: { ...approval, reason: 'stale' } } });
        }),
      ]),
    );
    expect(out.map(part => (part.payload.approval as { reason: string }).reason)).toEqual([
      'The first query is off limits.',
    ]);
  });

  it.each([
    'as it went out',
    'given the later run id',
    'withheld, then named for its call again',
    'in a shallow copy',
    'in a shallow copy with the later run id',
  ] as const)(
    "puts out only a later run's own result when a transform first puts out a part it kept from an earlier run (%s)",
    async how => {
      let kept: Part | undefined;
      const run = (runId: string) =>
        readAll(
          bindToolTerminalTransforms(streamOf(published({ ...result('copy-call', 'copyFile', runId), runId })), [
            transformOf((part, controller) => {
              if (kept) {
                if (how === 'given the later run id') kept.runId = runId;
                if (how === 'withheld, then named for its call again') kept.payload.toolName = 'copyFile';
                if (how === 'in a shallow copy') controller.enqueue({ ...kept });
                else if (how === 'in a shallow copy with the later run id') controller.enqueue({ ...kept, runId });
                else controller.enqueue(kept);
              } else if (how === 'withheld, then named for its call again') {
                // Named for another tool, it does not come out.
                kept = { ...part, payload: { ...part.payload, toolName: 'unrelated' } };
                controller.enqueue(kept);
              } else {
                kept = part;
              }
              controller.enqueue(part);
            }),
          ]),
        );

      const earlier = await run('earlier-run');
      const later = await run('later-run');

      expect(earlier.map(part => part.payload.result)).toEqual(['earlier-run']);
      expect(later.map(part => part.payload.result)).toEqual(['later-run']);
      expect(later.map(misattributesToolTerminal)).toEqual([false]);
    },
  );

  it('puts out a terminal as it was when a transform put it out, whatever the transform does to it after', async () => {
    let held: Part | undefined;
    const reader = bindToolTerminalTransforms(
      streamOf([...published(result('copy-call', 'copyFile', 'first')), text('later'), text('last')]),
      [
        transformOf((part, controller) => {
          if (held) {
            // Once the reader has the result, as the transform gets the next part.
            held.payload.toolCallId = 'made-up-call';
            held.payload.result = 'changed';
            held.type = 'tool-error';
          }
          if (part.type === 'tool-result') held = part;
          controller.enqueue(part);
        }),
      ],
    ).getReader();
    const first = await reader.read();
    const rest: Part[] = [];
    for (let next = await reader.read(); !next.done; next = await reader.read()) rest.push(next.value);

    expect(first.value).toEqual(result('copy-call', 'copyFile', 'first'));
    expect(misattributesToolTerminal(first.value)).toBe(false);
    expect(getChunkProducedAt(first.value!)).toBe(1_000);
    expect(rest.map(part => part.payload.text)).toEqual(['later', 'last']);
    // The part the transform holds is changed.
    expect(held!.payload.toolCallId).toBe('made-up-call');
  });

  /** A provider's `webSearch` result for `search-call`; with `preliminary`, a preview its final result follows. */
  const provider = (value: string, preliminary?: boolean): Part => ({
    type: 'tool-result',
    payload: {
      toolCallId: 'search-call',
      toolName: 'webSearch',
      result: value,
      providerExecuted: true,
      ...(preliminary ? { preliminary } : {}),
    },
  });

  it.each([
    ['a copy of it', (part: Part) => structuredClone(part), ['final', 'final again']],
    [
      'a new part with an edited result',
      (part: Part) => ({ ...part, payload: { ...part.payload, result: `edited ${part.payload.result}` } }),
      ['edited final', 'edited final again'],
    ],
  ] as const)(
    "puts out a provider's final result as %s when a transform drops its preliminary result, also for a call reusing the id",
    async (_label, edit, expected) => {
      const out = await readAll(
        bindToolTerminalTransforms(
          streamOf([
            provider('partial', true),
            provider('final'),
            provider('partial again', true),
            provider('final again'),
          ]),
          [
            transformOf((part, controller) => {
              if (part.payload.preliminary) return;
              controller.enqueue(edit(part));
            }),
          ],
        ),
      );

      expect(out.map(part => part.payload.result)).toEqual(expected);
      expect(out.map(misattributesToolTerminal)).toEqual([false, false]);
    },
  );

  it("withholds a new part a transform makes while it holds two of a provider's preliminary results, and puts out one for its one final result", async () => {
    const out = await readAll(
      bindToolTerminalTransforms(streamOf([provider('partial', true), provider('more', true), provider('final')]), [
        transformOf(
          () => {},
          controller => {
            // Either preview could be the one edited.
            controller.enqueue({ ...provider('edited preview', true) });
            controller.enqueue({ ...provider('edited final') });
          },
        ),
      ]),
    );

    expect(out.map(part => part.payload.result)).toEqual(['edited final']);
    expect(out.map(misattributesToolTerminal)).toEqual([false]);
  });

  it('withholds a decline a transform puts out with no call id, before the decline it came from or in its place', async () => {
    const denied = (reason: string): Part => ({
      type: 'tool-output-denied',
      payload: { toolCallId: 'query-call', toolName: 'query', approval: { approved: false, reason } },
    });
    let seen = 0;
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(published(denied('first'), denied('second'))), [
        transformOf((part, controller) => {
          const payload = { ...part.payload, approval: { approved: false, reason: 'Another reason.' } };
          delete payload.toolCallId;
          controller.enqueue({ ...part, payload });
          if (++seen === 1) controller.enqueue(part);
        }),
      ]),
    );

    expect(out.map(part => [part.payload.toolCallId, (part.payload.approval as { reason: string }).reason])).toEqual([
      ['query-call', 'first'],
    ]);
  });

  it.each([
    ['puts nothing more out', false, true, 0],
    ['puts a result it put out again, then a part', true, true, 0],
    ['puts a result it put out again, then ends', true, false, 0],
    ['puts a result it put out again a moment later, then a part', true, true, 2],
  ] as const)(
    'serves a reader that reads one part at a time when a transform at its flush %s',
    async (_label, again, tail, delay) => {
      let held: Part | undefined;
      const reader = bindToolTerminalTransforms(
        streamOf([...published(result('copy-call', 'copyFile', 'first')), text('later')]),
        [
          transformOf(
            (part, controller) => {
              if (part.type === 'tool-result') held = part;
              controller.enqueue(part);
            },
            async controller => {
              if (delay) await new Promise(resolve => setTimeout(resolve, delay));
              if (again) controller.enqueue(held!);
              if (tail) controller.enqueue(text('tail'));
            },
          ),
        ],
      ).getReader();
      const read: unknown[] = [];
      for (;;) {
        const waiting = new Promise<'waiting'>(resolve => setTimeout(() => resolve('waiting'), 250));
        const next = await Promise.race([reader.read(), waiting]);
        expect(next).not.toBe('waiting');
        if (next === 'waiting' || next.done) break;
        read.push(next.value.payload.text ?? next.value.payload.result);
      }
      expect(read).toEqual(['first', 'later', ...(tail ? ['tail'] : [])]);
    },
  );
});

describe('misattributesToolTerminal', () => {
  it('tells a terminal the run bound that was changed in place into a part of another type, or of no type', () => {
    const [retyped, stripped, kept] = published(
      result('copy-call', 'copyFile', 'done'),
      result('copy-call', 'copyFile', 'done'),
      result('copy-call', 'copyFile', 'done'),
    );
    retyped!.type = 'data-processed';
    retyped!.payload = { ...retyped!.payload, toolCallId: 'rename-call', toolName: 'renameFile' };
    delete (stripped as Partial<Part>).type;

    expect([retyped, stripped, kept].map(misattributesToolTerminal)).toEqual([true, true, false]);
    // A part no one bound as a terminal is none.
    expect(
      misattributesToolTerminal({
        type: 'data-processed',
        payload: { toolCallId: 'rename-call', toolName: 'renameFile' },
      }),
    ).toBe(false);
  });

  it("tells a part with a tool terminal's type that names no call it settles, and no processor puts it out", () => {
    const malformed = [
      { type: 'tool-output-denied', payload: { toolName: 'query', approval: { approved: false } } },
      { type: 'tool-result', payload: { toolCallId: 7, toolName: 'copyFile', result: 'done' } },
      { type: 'tool-error', payload: 'failed' },
      { type: 'tool-result' },
    ];
    const pipeline = new Map();

    expect(malformed.map(misattributesToolTerminal)).toEqual([true, true, true, true]);
    expect(malformed.map(part => claimProcessorOutput(part, pipeline))).toEqual([false, false, false, false]);
    // A part of another type is no terminal, whatever its payload names.
    expect(misattributesToolTerminal({ type: 'text-delta', payload: { text: 'done' } })).toBe(false);
  });
});

describe('the copy of a tool terminal a stream transform gets', () => {
  /** What a transform sees of a tool result with `value`, as it changes it in place with `edit`. */
  const throughTransform = async (value: unknown, edit: (seen: any) => void = () => {}) => {
    let seen: any;
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', value))), [
        transformOf((part, controller) => {
          seen = part.payload.result;
          edit(seen);
          controller.enqueue(part);
        }),
      ]),
    );
    expect(out.map(misattributesToolTerminal)).toEqual([false]);
    return seen;
  };

  it("holds a getter's value as its own, and a getter that throws throws the same error", async () => {
    const nested = { value: 1 };
    const failure = new Error('unreadable');
    const value = {
      get data() {
        return nested;
      },
      get broken(): unknown {
        throw failure;
      },
    };
    const seen = await throughTransform(value, copy => {
      copy.data.value = 2;
    });

    expect(nested.value).toBe(1);
    expect(Object.getOwnPropertyDescriptor(seen, 'data')).toMatchObject({ value: { value: 2 }, enumerable: true });
    let thrown: unknown;
    try {
      void seen.broken;
    } catch (error) {
      thrown = error;
    }
    expect(thrown).toBe(failure);
  });

  const viewNames = [
    'Int8Array',
    'Uint8Array',
    'Uint8ClampedArray',
    'Int16Array',
    'Uint16Array',
    'Int32Array',
    'Uint32Array',
    'Float16Array',
    'Float32Array',
    'Float64Array',
    'BigInt64Array',
    'BigUint64Array',
  ].filter(name => typeof (globalThis as Record<string, unknown>)[name] === 'function');

  it.each(viewNames)('copies a %s the platform has over bytes of its own', async name => {
    const View = (globalThis as unknown as Record<string, new (values: unknown[]) => Record<number, unknown>>)[name]!;
    const big = name.startsWith('Big');
    const source = new View(big ? [5n, 6n] : [5, 6]);
    const seen = await throughTransform({ values: source }, copy => {
      copy.values[1] = big ? 0n : 0;
    });

    expect(seen.values).toBeInstanceOf(View);
    expect(seen.values[1]).toBe(big ? 0n : 0);
    expect(source[1]).toBe(big ? 6n : 6);
  });

  it('keeps views of one buffer over one copied buffer, at their own offsets, when the value holds the buffer', async () => {
    const bytes = new Uint8Array([5, 6, 7, 8]);
    const value = { bytes, alias: bytes.subarray(1), view: new DataView(bytes.buffer, 1, 2), buffer: bytes.buffer };
    const seen = await throughTransform(value, copy => {
      copy.bytes[1] = 123;
    });

    expect([
      seen.alias[0],
      seen.view.getUint8(0),
      seen.view.byteOffset,
      seen.alias.byteOffset,
      new Uint8Array(seen.buffer)[1],
      seen.alias.buffer === seen.buffer,
    ]).toEqual([123, 123, 1, 1, 123, true]);
    expect(seen.buffer).not.toBe(bytes.buffer);
    expect([...bytes]).toEqual([5, 6, 7, 8]);
  });

  it('copies only the bytes views of a buffer cover, still shared, when the value holds the views alone', async () => {
    const pool = new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8]);
    const head = Buffer.from(pool.buffer, 2, 3);
    const value = { head, tail: head.subarray(1), pooled: Buffer.from('abc') };
    const seen = await throughTransform(value, copy => {
      copy.head[1] = 123;
    });

    expect(Buffer.isBuffer(seen.head)).toBe(true);
    expect([...seen.head]).toEqual([3, 123, 5]);
    expect(seen.tail[0]).toBe(123);
    expect(seen.tail.buffer).toBe(seen.head.buffer);
    expect(seen.tail.byteOffset - seen.head.byteOffset).toBe(1);
    // None of the bytes beside them.
    expect([...new Uint8Array(seen.head.buffer)]).toEqual([3, 123, 5]);
    expect([seen.pooled.toString(), seen.pooled.buffer.byteLength]).toEqual(['abc', 3]);
    expect([...pool]).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
  });

  it('copies none of the bytes between views of one buffer that lie apart, and keeps their spacing and alignment', async () => {
    // As `Buffer` pools small allocations: bytes outside the value lie between the views.
    const slab = new ArrayBuffer(64);
    const written = (offset: number, value: string) => {
      const view = Buffer.from(slab, offset, value.length);
      view.write(value);
      return view;
    };
    const head = written(6, 'abc');
    written(10, 'outside-of-payload');
    const words = new Uint32Array(slab, 32, 2);
    words.set([7, 9]);
    const tail = written(41, 'xyz');
    const seen = await throughTransform({ head, words, tail });

    expect([seen.head.toString(), [...seen.words], seen.tail.toString()]).toEqual(['abc', [7, 9], 'xyz']);
    expect(seen.words.buffer).toBe(seen.head.buffer);
    expect(seen.tail.buffer).toBe(seen.head.buffer);
    expect([seen.words.byteOffset - seen.head.byteOffset, seen.tail.byteOffset - seen.head.byteOffset]).toEqual([
      26, 35,
    ]);
    expect(seen.words.byteOffset % Uint32Array.BYTES_PER_ELEMENT).toBe(0);
    const copied = new Uint8Array(seen.head.buffer);
    expect(Buffer.from(copied).includes('outside')).toBe(false);
    // Zeros between the views, from the first byte the first covers, rounded down for the words, to the last.
    expect([...copied]).toEqual([
      0,
      0,
      ...Buffer.from('abc'),
      ...new Array(23).fill(0),
      7,
      0,
      0,
      0,
      9,
      0,
      0,
      0,
      0,
      ...Buffer.from('xyz'),
    ]);
  });

  it('copies the own properties of a typed array besides its elements, those with a symbol key included', async () => {
    const tag = Symbol('tag');
    const info = { units: 'bytes' };
    const bytes = Object.assign(new Uint8Array([9, 8, 7]), { name: 'report', info, [tag]: 'marked' });
    const seen = await throughTransform({ bytes });

    expect(seen.bytes).toBeInstanceOf(Uint8Array);
    expect([[...seen.bytes], seen.bytes.name, seen.bytes.info, seen.bytes[tag]]).toEqual([
      [9, 8, 7],
      'report',
      { units: 'bytes' },
      'marked',
    ]);
    expect(Object.keys(seen.bytes)).toEqual(['0', '1', '2', 'name', 'info']);
    // The copy's properties are its own.
    seen.bytes.info.units = 'edited';
    expect(info.units).toBe('bytes');
  });

  it('keeps the own properties of a DataView, and of a typed array of up to 4096 elements, besides its elements', async () => {
    const tag = Symbol('tag');
    const annotate = <T extends object>(view: T) => Object.assign(view, { name: 'report', [tag]: 'marked' });
    const value = {
      plain: new Uint8Array([1, 2, 3]),
      small: annotate(new Uint8Array(4096).fill(4)),
      view: annotate(new DataView(new ArrayBuffer(8), 2, 4)),
      largeView: annotate(new DataView(new ArrayBuffer(2 * 1024 * 1024))),
    };
    const seen = await throughTransform(value);

    expect([...seen.plain]).toEqual([1, 2, 3]);
    expect(Object.keys(seen.plain)).toEqual(['0', '1', '2']);
    for (const key of ['small', 'view', 'largeView'] as const) {
      expect(seen[key]).not.toBe(value[key]);
      expect([seen[key].name, seen[key][tag]]).toEqual(['report', 'marked']);
    }
    expect(seen.small).toHaveLength(4096);
    expect(seen.small.every((byte: number) => byte === 4)).toBe(true);
    // Over a copy of just the bytes it covers.
    expect([seen.view.byteLength, seen.view.buffer.byteLength, seen.largeView.byteLength]).toEqual([
      4,
      4,
      2 * 1024 * 1024,
    ]);
  });

  it.each([
    ['Buffer', (size: number) => Buffer.alloc(size, 6)],
    ['Uint8Array', (size: number) => new Uint8Array(size).fill(6)],
  ] as const)(
    'copies a typed array of more than 4096 elements (a 2 MiB %s) with its symbol-keyed properties, at the cost of its bytes',
    async (name, make) => {
      const tag = Symbol('tag');
      const large = Object.assign(make(2 * 1024 * 1024), { name: 'report', [tag]: 'marked' });
      const justOver = Object.assign(make(4097), { name: 'report', [tag]: 'marked' });
      const seen = await throughTransform({ large, justOver });

      for (const copy of [seen.large, seen.justOver]) {
        expect([copy instanceof Uint8Array, Buffer.isBuffer(copy)]).toEqual([true, name === 'Buffer']);
        expect(copy[tag]).toBe('marked');
        // Its string-keyed properties besides its elements are not kept.
        expect(Object.prototype.hasOwnProperty.call(copy, 'name')).toBe(false);
      }
      expect([seen.large.length, seen.justOver.length]).toEqual([2 * 1024 * 1024, 4097]);
      expect(Buffer.compare(Buffer.from(seen.large), Buffer.from(large))).toBe(0);
      seen.large[0] = 0;
      expect(large[0]).toBe(6);

      // Copying it takes about as long as copying its bytes, not a moment per element (most of a second for 2 MiB).
      detachToolEvidence({ large });
      const started = performance.now();
      for (let i = 0; i < 5; i++) detachToolEvidence({ large });
      expect((performance.now() - started) / 5).toBeLessThan(100);
    },
  );

  it('copies a small typed array and DataView, plain or annotated, quickly', () => {
    const tag = Symbol('tag');
    const values = {
      plain: new Uint8Array([1, 2, 3]),
      annotated: Object.assign(new Uint8Array(64), { name: 'report', [tag]: 'marked' }),
      view: Object.assign(new DataView(new ArrayBuffer(64)), { name: 'report', [tag]: 'marked' }),
    };
    detachToolEvidence(values);
    const started = performance.now();
    for (let i = 0; i < 1_000; i++) detachToolEvidence(values);
    expect((performance.now() - started) / 1_000).toBeLessThan(1);
  });

  it('copies large JSON-shaped datasets (100k rows and 1M numbers) quickly while isolating mutations and preserving special shapes', () => {
    const tag = Symbol('tag');
    const rows = Array.from({ length: 100_000 }, (_, i) => ({
      id: i,
      name: `row-${i}`,
      ok: i % 2 === 0,
      score: i * 0.5,
      tag: 't',
    }));
    const nums = Object.assign(
      Array.from({ length: 1_000_000 }, (_, i) => i),
      { [tag]: 'marked' },
    );

    const tRows = performance.now();
    const copiedRows = detachToolEvidence(rows);
    const rowsMs = performance.now() - tRows;
    expect(copiedRows).toHaveLength(100_000);
    expect(copiedRows[42]).toEqual({ id: 42, name: 'row-42', ok: true, score: 21, tag: 't' });
    copiedRows[42]!.name = 'mutated';
    expect(rows[42]!.name).toBe('row-42');
    expect(rowsMs).toBeLessThan(1_000);

    const tNums = performance.now();
    const copiedNums = detachToolEvidence(nums);
    const numsMs = performance.now() - tNums;
    expect(copiedNums).toHaveLength(1_000_000);
    expect(copiedNums[999_999]).toBe(999_999);
    expect((copiedNums as unknown as Record<symbol, unknown>)[tag]).toBe('marked');
    copiedNums[0] = -1;
    expect(nums[0]).toBe(0);
    expect(numsMs).toBeLessThan(500);

    // Sparse arrays, own `__proto__` keys, and non-enumerable properties still fall back to the descriptor path.
    const sparse = new Array<number>(5_000);
    sparse[0] = 1;
    sparse[4_999] = 2;
    const copiedSparse = detachToolEvidence(sparse);
    expect(0 in copiedSparse).toBe(true);
    expect(1 in copiedSparse).toBe(false);
    expect(copiedSparse[4_999]).toBe(2);

    const withProto = JSON.parse('{"__proto__":{"polluted":true},"ok":1}') as Record<string, unknown>;
    const copiedProto = detachToolEvidence(withProto);
    expect(Object.getPrototypeOf(copiedProto)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(copiedProto, '__proto__')).toBe(true);
    expect((copiedProto as Record<string, unknown>).polluted).toBeUndefined();
  });

  it('shares a platform object it cannot copy, a namespaced one included, and copies a URL with its search params', async () => {
    const format = new Intl.NumberFormat('en-US');
    const url = new URL('https://example.com/source?q=1');
    const params = Object.assign(url.searchParams, { meta: { cursor: 'next' } });
    const seen = await throughTransform({ format, url, params }, copy => {
      copy.url.pathname = '/edited';
      copy.params.set('q', '2');
      copy.params.meta.cursor = 'mutated';
    });

    expect(seen.format).toBe(format);
    expect(seen.format.format(4321)).toBe('4,321');
    expect(seen.url).toBeInstanceOf(URL);
    expect(seen.url.href).toBe('https://example.com/edited?q=2');
    expect(seen.params).toBe(seen.url.searchParams);
    expect(seen.params.meta).toEqual({ cursor: 'mutated' });
    expect(url.href).toBe('https://example.com/source?q=1');
    expect(params.meta).toEqual({ cursor: 'next' });
  });

  it('settles cancellation immediately when an async stream transform is awaiting unresolved I/O', async () => {
    const input = new ReadableStream<ChunkType>({
      start(controller) {
        controller.enqueue({
          type: 'text-delta',
          runId: 'cancel-run',
          from: 'AGENT',
          payload: { id: 't1', text: 'hi' },
        } as ChunkType);
      },
    });
    const hangingTransform = new TransformStream<ChunkType, ChunkType>({
      async transform() {
        await new Promise<void>(() => {});
      },
    });

    const out = bindToolTerminalTransforms(input, [() => hangingTransform]);
    const reader = out.getReader();
    const pendingRead = reader.read();
    // Yield so the pull enters the hanging transform.
    await new Promise(resolve => setTimeout(resolve, 10));
    const cancelled = await Promise.race([
      reader.cancel('stop').then(() => 'settled'),
      new Promise(resolve => setTimeout(() => resolve('timed-out'), 200)),
    ]);
    expect(cancelled).toBe('settled');
    await pendingRead;
  });
});
