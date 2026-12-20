import { ReadableStream, TransformStream } from 'node:stream/web';
import type { TransformStreamDefaultController } from 'node:stream/web';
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
