import { ReadableStream, TransformStream } from 'node:stream/web';
import type { ReadableStreamDefaultController, ReadableStreamReadResult } from 'node:stream/web';
import type { SettledToolCallTerminal } from './output';
import { getChunkProducedAt, stampChunkProducedAt } from './produced-at';

/**
 * A tool terminal occurrence as the run made it: the call it settles, the tool that call is for, and the terminal's
 * type.
 */
export type ToolTerminalSource = { toolCallId: string; toolName: string; type: SettledToolCallTerminal };

/** A part a stream transform made that no terminal entering the transform accounts for (see `bindToolTerminalTransforms`). */
const UNACCOUNTED = Symbol('unaccounted tool terminal');

/**
 * Per terminal chunk the loop publishes (a tool result, tool error or decline), the occurrence it came from. Bound
 * before the run's output processors see the chunk and carried to a part a processor returns in its place, and across
 * the run's stream transforms, so nothing they do to the part's content reaches it. Kept out of band, as `produced-at`
 * is.
 */
const toolTerminalSources = new WeakMap<object, ToolTerminalSource | typeof UNACCOUNTED>();

const toolTerminalTypes: ReadonlySet<unknown> = new Set<SettledToolCallTerminal>([
  'tool-result',
  'tool-error',
  'tool-output-denied',
]);

/** The occurrence a part names, when it is a tool terminal: its call id, tool name and type, as the part carries them. */
export function toolTerminalIdentity(part: unknown): ToolTerminalSource | undefined {
  if (!part || typeof part !== 'object') return undefined;
  const typed = part as { type?: unknown; payload?: { toolCallId?: unknown; toolName?: unknown } };
  if (!toolTerminalTypes.has(typed.type)) return undefined;
  const toolCallId = typed.payload?.toolCallId;
  const toolName = typed.payload?.toolName;
  if (typeof toolCallId !== 'string') return undefined;
  return {
    toolCallId,
    toolName: typeof toolName === 'string' ? toolName : '',
    type: typed.type as SettledToolCallTerminal,
  };
}

/** Whether two occurrences settle the same call of the same tool with the same type of terminal. */
export function sameToolTerminal(a: ToolTerminalSource, b: ToolTerminalSource): boolean {
  return a.toolCallId === b.toolCallId && a.toolName === b.toolName && a.type === b.type;
}

export function bindToolTerminalSource(chunk: object, source: ToolTerminalSource): void {
  toolTerminalSources.set(chunk, source);
}

export function getToolTerminalSource(part: unknown): ToolTerminalSource | undefined {
  const source = part && typeof part === 'object' ? toolTerminalSources.get(part) : undefined;
  return source === UNACCOUNTED ? undefined : source;
}

/** Bind `to`, a part made in place of `from`, to the occurrence `from` came from, if any (and if `to` has none yet). */
export function carryToolTerminalSource(from: unknown, to: unknown): void {
  const source = getToolTerminalSource(from);
  if (source && to !== from && to && typeof to === 'object' && !toolTerminalSources.has(to)) {
    toolTerminalSources.set(to, source);
  }
}

/**
 * Whether a tool terminal settles another call, settles it for another tool, or settles it otherwise, than the
 * occurrence it came from: a processor or stream transform gave one call's terminal another call's id, another tool's
 * name or another terminal type, or a stream transform put out a terminal no terminal it received accounts for. Such a
 * part ends no call. A part with no recorded source (not made by the loop, and not put out by a stream transform)
 * claims nothing this can check, and a part that is no tool terminal settles no call.
 */
export function misattributesToolTerminal(part: unknown): boolean {
  const source = part && typeof part === 'object' ? toolTerminalSources.get(part) : undefined;
  if (source === undefined) return false;
  const identity = toolTerminalIdentity(part);
  if (!identity) return false;
  return source === UNACCOUNTED || !sameToolTerminal(identity, source);
}

/**
 * Pipe `stream` through the run's stream transforms so that each tool terminal coming out of them is bound to the
 * occurrence it came from. Every tool terminal that goes in is first copied (see `detachToolEvidence`), so a transform
 * that edits a part in place edits its own copy and never the run's records, and the copy is bound to the terminal's
 * occurrence: the loop's, when the loop made it, else the terminal's own identity.
 *
 * The transforms are fed one part at a time: a part goes in only once everything the transform put out for the parts
 * before it has come out. What comes out while a part is in is accounted for by the terminals that went in so far and
 * did not come out yet. A terminal that comes out is:
 * - the same object, or one that shares its payload (`{ ...chunk }`): bound to that object's occurrence;
 * - a fresh object with the call id, tool name and type of a terminal that went in and did not come out yet (a
 *   content edit): bound to that terminal's occurrence;
 * (a new object also keeps when its terminal was produced);
 * - anything else (another id, name or type than any terminal the transform received, or a second terminal for an
 *   occurrence that already came out): bound to no occurrence, so it misattributes (see `misattributesToolTerminal`).
 * A part of another kind passes unchanged.
 */
export function bindToolTerminalTransforms<T>(
  stream: ReadableStream<T>,
  transforms: ReadonlyArray<() => TransformStream<T, T>>,
): ReadableStream<T> {
  let bound = stream.pipeThrough(
    new TransformStream<T, T>({
      transform(chunk, controller) {
        controller.enqueue(detachToolTerminal(chunk));
      },
    }),
  );
  for (const transform of transforms) bound = feedOneAtATime(bound, transform());
  return bound;
}

/**
 * A copy of a tool terminal (see `detachToolEvidence`), bound to its occurrence and stamped with when it was produced;
 * any other part as it is.
 */
function detachToolTerminal<T>(chunk: T): T {
  const identity = toolTerminalIdentity(chunk);
  if (!identity) return chunk;
  const copy = detachToolEvidence(chunk);
  toolTerminalSources.set(copy as object, getToolTerminalSource(chunk) ?? identity);
  const producedAt = getChunkProducedAt(chunk);
  if (producedAt !== undefined) stampChunkProducedAt(copy, producedAt);
  return copy;
}

/**
 * A copy of a part, its arrays and plain objects copied all the way down (other objects, such as class instances, are
 * shared). What a stream transform does to the copy in place does not reach the part a run keeps as evidence.
 */
export function detachToolEvidence<T>(value: T, seen = new WeakMap<object, unknown>()): T {
  if (!value || typeof value !== 'object') return value;
  const existing = seen.get(value);
  if (existing !== undefined) return existing as T;
  if (Array.isArray(value)) {
    const copy: unknown[] = [];
    seen.set(value, copy);
    for (const item of value) copy.push(detachToolEvidence(item, seen));
    return copy as T;
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) return value;
  const copy: Record<string | symbol, unknown> = Object.create(prototype);
  seen.set(value, copy);
  for (const key of Reflect.ownKeys(value)) {
    const descriptor = Object.getOwnPropertyDescriptor(value, key)!;
    if ('value' in descriptor) descriptor.value = detachToolEvidence(descriptor.value, seen);
    Object.defineProperty(copy, key, descriptor);
  }
  return copy as T;
}

/**
 * `input` through `transform`, one part at a time (see `bindToolTerminalTransforms`): the next part is written only
 * once the transform finished the previous one and everything it put out so far was read.
 */
function feedOneAtATime<T>(input: ReadableStream<T>, transform: TransformStream<T, T>): ReadableStream<T> {
  const writer = transform.writable.getWriter();
  const reader = transform.readable.getReader();
  const inputReader = input.getReader();
  let inputDone = false;
  // The terminals written and not put out yet, with the payload each was written with and its binding (a terminal an
  // earlier transform put out unaccounted for stays so).
  const inFlight: Array<{ part: object; payload: unknown; source: ToolTerminalSource | typeof UNACCOUNTED }> = [];
  // One read of the transform's output at a time, observed once; `wake` tells whoever waits that it settled.
  type Read = { result?: { value: ReadableStreamReadResult<T> } | { error: unknown } };
  let read: Read | undefined;
  let wake: (() => void) | undefined;
  const startRead = (): Read => {
    if (read) return read;
    const current: Read = {};
    read = current;
    reader.read().then(
      value => {
        current.result = { value };
        wake?.();
      },
      error => {
        current.result = { error };
        wake?.();
      },
    );
    return current;
  };
  // Whether the pending read settled; a read of a part already queued settles at once, so after one turn of the
  // microtask queue this tells a queued part from an empty queue.
  const readSettled = async () => {
    const current = startRead();
    if (!current.result) await Promise.resolve();
    return current.result !== undefined;
  };
  // Until the pending read settles or `until` does.
  const waitForRead = (until: Promise<unknown>) =>
    new Promise<void>(resolve => {
      if (startRead().result) return resolve();
      wake = resolve;
      void until.then(
        () => resolve(),
        () => resolve(),
      );
    }).finally(() => {
      wake = undefined;
    });
  const account = (part: T): void => {
    const identity = toolTerminalIdentity(part);
    if (!identity) return;
    const object = part as object;
    const payload = (part as { payload?: unknown }).payload;
    let index = inFlight.findIndex(entry => entry.part === object);
    if (index === -1 && payload !== null && typeof payload === 'object') {
      index = inFlight.findIndex(entry => entry.payload === payload);
    }
    if (index === -1 && !toolTerminalSources.has(object)) {
      index = inFlight.findIndex(entry => entry.source !== UNACCOUNTED && sameToolTerminal(entry.source, identity));
    }
    if (index === -1) {
      if (!toolTerminalSources.has(object)) toolTerminalSources.set(object, UNACCOUNTED);
      return;
    }
    const [entry] = inFlight.splice(index, 1);
    if (entry!.part === object) return;
    toolTerminalSources.set(object, entry!.source);
    const producedAt = getChunkProducedAt(entry!.part);
    if (producedAt !== undefined && getChunkProducedAt(object) === undefined) stampChunkProducedAt(object, producedAt);
  };
  // Hands on the settled read: false once the transform's output ended.
  const forward = (controller: ReadableStreamDefaultController<T>): boolean => {
    const result = read!.result!;
    read = undefined;
    if ('error' in result) throw result.error;
    if (result.value.done) {
      controller.close();
      if (!inputDone) void inputReader.cancel().catch(() => {});
      return false;
    }
    account(result.value.value);
    controller.enqueue(result.value.value);
    return true;
  };

  const pull = async (controller: ReadableStreamDefaultController<T>): Promise<void> => {
    for (;;) {
      // What the transform put out and was not read yet.
      if (await readSettled()) {
        forward(controller);
        return;
      }
      if (inputDone) {
        await waitForRead(new Promise(() => {}));
        continue;
      }
      const next = await inputReader.read();
      if (next.done) {
        inputDone = true;
        void writer.close().catch(() => {});
        continue;
      }
      const identity = toolTerminalIdentity(next.value);
      if (identity) {
        const object = next.value as object;
        inFlight.push({
          part: object,
          payload: (object as { payload?: unknown }).payload,
          source: toolTerminalSources.get(object) ?? identity,
        });
      }
      let writeFailure: { error: unknown } | undefined;
      const written = writer.write(next.value).then(
        () => undefined,
        error => {
          writeFailure = { error };
        },
      );
      // What the transform puts out while it takes the part; once it finished, only what it already put out.
      let enqueued = false;
      for (;;) {
        await waitForRead(written);
        if (!read?.result) break;
        if (!forward(controller)) return;
        enqueued = true;
      }
      while (await readSettled()) {
        if (!forward(controller)) return;
        enqueued = true;
      }
      if (writeFailure) throw writeFailure.error;
      if (enqueued) return;
    }
  };

  return new ReadableStream<T>({
    async pull(controller) {
      try {
        await pull(controller);
      } catch (error) {
        // As `pipeThrough` would: a failure on either side ends both.
        await Promise.allSettled([inputReader.cancel(error), reader.cancel(error), writer.abort(error)]);
        throw error;
      }
    },
    async cancel(reason) {
      await Promise.allSettled([inputReader.cancel(reason), reader.cancel(reason), writer.abort(reason)]);
    },
  });
}
