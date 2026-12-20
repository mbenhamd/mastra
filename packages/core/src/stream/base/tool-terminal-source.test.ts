import { ReadableStream, TransformStream } from 'node:stream/web';
import type { ReadableStreamDefaultController, TransformStreamDefaultController } from 'node:stream/web';
import { describe, expect, it, vi } from 'vitest';
import { getChunkProducedAt, stampChunkProducedAt } from './produced-at';
import { bindToolTerminalSource, bindToolTerminalTransforms, misattributesToolTerminal } from './tool-terminal-source';

type Part = { type: string; payload: Record<string, unknown> };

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
    const [out] = await readAll(
      bindToolTerminalTransforms(streamOf(parts), [
        transformOf((part, controller) => {
          part.payload.toolCallId = 'rename-call';
          part.payload.toolName = 'renameFile';
          (part.payload.result as { files: string[] }).files.push('b');
          controller.enqueue(part);
        }),
      ]),
    );

    expect(parts[0]).toEqual(result('copy-call', 'copyFile', { files: ['a'] }));
    expect(misattributesToolTerminal(parts[0])).toBe(false);
    expect(out).toEqual(result('rename-call', 'renameFile', { files: ['a', 'b'] }));
    expect(misattributesToolTerminal(out)).toBe(true);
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
  ])(
    'marks a terminal a transform gave %s as misattributed, in a new part or a shallow copy',
    async (_label, moved) => {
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

      expect(out.map(misattributesToolTerminal)).toEqual([true]);
      expect(shallow.map(misattributesToolTerminal)).toEqual([true]);
    },
  );

  it('marks a terminal a transform gave another type as misattributed', async () => {
    const [out] = await readAll(
      bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', 'done'))), [
        transformOf((part, controller) =>
          controller.enqueue({ type: 'tool-error', payload: { ...part.payload, error: 'failed' } }),
        ),
      ]),
    );
    expect(misattributesToolTerminal(out)).toBe(true);
  });

  it('binds terminals a transform holds back and puts out later, and marks one it moves to another held call', async () => {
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
      ['delete-call', 'copyFile', 'deleted'],
    ]);
    expect(out.map(misattributesToolTerminal)).toEqual([false, true]);
  });

  it('marks a terminal for a call no terminal entering the transform settles, and a second one for a call it settled', async () => {
    const out = await readAll(
      bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', 'done'))), [
        transformOf((part, controller) => {
          controller.enqueue(part);
          controller.enqueue({ ...part, payload: { ...part.payload, result: 'again' } });
          controller.enqueue(result('rename-call', 'renameFile', 'done'));
        }),
      ]),
    );
    expect(out.map(misattributesToolTerminal)).toEqual([false, true, true]);
  });

  it('keeps a part a first transform marked misattributed so through a later one', async () => {
    const [out] = await readAll(
      bindToolTerminalTransforms(streamOf(published(result('copy-call', 'copyFile', 'done'))), [
        transformOf((part, controller) =>
          controller.enqueue({ ...part, payload: { ...part.payload, toolCallId: 'x' } }),
        ),
        transformOf((part, controller) =>
          controller.enqueue({ ...part, payload: { ...part.payload, toolCallId: 'copy-call' } }),
        ),
      ]),
    );
    expect(out!.payload.toolCallId).toBe('copy-call');
    expect(misattributesToolTerminal(out)).toBe(true);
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

  it('binds no terminal a transform makes up while it holds more than one, and keeps each held terminal its own', async () => {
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
        ['delete-call', 'made up'],
        ['copy-call', 'copied'],
        ['delete-call', 'deleted'],
      ]);
      expect(out.map(misattributesToolTerminal)).toEqual([true, false, false]);
      expect(out.map(getChunkProducedAt)).toEqual([undefined, 1_000, 1_001]);
    }
  });

  it('binds results a transform holds and moves to another held call at its flush to none, and each kept one to its own', async () => {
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

    expect(out.map(part => [part.payload.toolCallId, part.payload.result])).toEqual([
      ['delete-call', 'copied'],
      ['delete-call', 'deleted'],
    ]);
    expect(out.map(misattributesToolTerminal)).toEqual([true, false]);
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

  it('puts out a terminal a transform puts out twice once, and binds a copy of one it put out to none', async () => {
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
    expect(copied.map(part => part.payload.toolCallId)).toEqual(['copy-call', 'copy-call']);
    expect(copied.map(misattributesToolTerminal)).toEqual([false, true]);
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
});
