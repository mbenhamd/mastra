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
 * name or another terminal type, or put out a terminal no terminal it received accounts for. A terminal that names,
 * besides the call and tool in its payload, another call or tool at its top level misattributes too, whatever it came
 * from: what it says it settles depends on who reads it. Such a part ends no call. A part with no recorded source (not
 * made by the loop, and not put out by a processor or stream transform) claims nothing more this can check, and a part
 * that is no tool terminal settles no call.
 */
export function misattributesToolTerminal(part: unknown): boolean {
  const identity = toolTerminalIdentity(part);
  if (!identity) return false;
  const { toolCallId, toolName } = part as { toolCallId?: unknown; toolName?: unknown };
  if (
    (toolCallId !== undefined && toolCallId !== identity.toolCallId) ||
    (toolName !== undefined && toolName !== identity.toolName)
  ) {
    return true;
  }
  const source = toolTerminalSources.get(part as object);
  if (source === undefined) return false;
  return source === UNACCOUNTED || !sameToolTerminal(identity, source);
}

/**
 * Whether a part a run's output processors put out, for a part the run bound to its occurrence, settles nothing: it
 * misattributes (see `misattributesToolTerminal`), or it is a tool terminal bound to no occurrence at all, which a
 * processor made out of nothing the run produced (a part a processor returns or stashes for reprocessing is bound to
 * the part it was given, see `ProcessorRunner.processPart`).
 */
export function processorOutputSettlesNothing(part: unknown): boolean {
  return (
    misattributesToolTerminal(part) ||
    (toolTerminalIdentity(part) !== undefined && !toolTerminalSources.has(part as object))
  );
}

/**
 * Pipe `stream` through the run's stream transforms so that each tool terminal coming out of them is bound to the
 * occurrence it came from. Every tool terminal that goes in is first copied (see `detachToolEvidence`), so a transform
 * that edits a part in place edits its own copy and never the run's records, and the copy is bound to the terminal's
 * occurrence: the loop's, when the loop made it, else the terminal's own identity.
 *
 * The transforms are fed one part at a time: a part goes in only once everything the transform put out for the parts
 * before it has come out. What a transform puts out while it waits for the next part (from a timer, say) comes out at
 * once, and so does its failure. Each terminal that went in is put out once (see `feedOneAtATime`): a terminal that
 * comes out is bound to the terminal that went in that it is, or that it is made from, when it names that terminal's
 * call id, tool name and type; else it is bound to no occurrence, so it misattributes (see
 * `misattributesToolTerminal`). A part of another kind passes unchanged.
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
  toolTerminalSources.set(copy as object, toolTerminalSources.get(chunk as object) ?? identity);
  const producedAt = getChunkProducedAt(chunk);
  if (producedAt !== undefined) stampChunkProducedAt(copy, producedAt);
  return copy;
}

const typedArrayTag = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(Uint8Array.prototype), Symbol.toStringTag)!
  .get as (this: unknown) => string | undefined;
const typedArrayConstructors = new Map<string, new (source: never) => object>([
  ['Int8Array', Int8Array],
  ['Uint8Array', Uint8Array],
  ['Uint8ClampedArray', Uint8ClampedArray],
  ['Int16Array', Int16Array],
  ['Uint16Array', Uint16Array],
  ['Int32Array', Int32Array],
  ['Uint32Array', Uint32Array],
  ['Float32Array', Float32Array],
  ['Float64Array', Float64Array],
  ['BigInt64Array', BigInt64Array],
  ['BigUint64Array', BigUint64Array],
]);

/**
 * A copy of a part that shares nothing a stream transform can change in place with the part a run keeps as evidence,
 * with the same prototypes, cycles and shared references:
 * - arrays, plain objects and class instances: their own properties, copied;
 * - `Date`, `RegExp`, `Map`, `Set` (keys and values copied), `ArrayBuffer`, `DataView` and typed arrays (a `Buffer`
 *   included), over a copy of their bytes;
 * - errors: an error of the same class, with its message, stack, cause and other own properties copied.
 *
 * Functions and symbols are shared, as are instances of the platform's other classes (a `Promise`, a `WeakMap`, a
 * stream, a `SharedArrayBuffer`), whose state cannot be copied, and an object whose copy fails (a getter that
 * throws). A class instance's copy has no private fields (`#field`) of its own.
 */
export function detachToolEvidence<T>(value: T, seen = new WeakMap<object, unknown>()): T {
  if (!value || typeof value !== 'object') return value;
  const existing = seen.get(value);
  if (existing !== undefined) return existing as T;
  try {
    return detachObject(value, seen) as T;
  } catch {
    seen.set(value, value);
    return value;
  }
}

/** A copy of an object (see `detachToolEvidence`); the object itself when it is opaque. */
function detachObject(value: object, seen: WeakMap<object, unknown>): object {
  if (Array.isArray(value)) {
    const copy: unknown[] = [];
    seen.set(value, copy);
    for (const item of value) copy.push(detachToolEvidence(item, seen));
    return copy;
  }
  const prototype = Object.getPrototypeOf(value) as object | null;
  if (prototype === Object.prototype || prototype === null) {
    return copyOwnProperties(value, Object.create(prototype) as object, seen);
  }
  if (value instanceof Date) {
    return copyOwnProperties(value, adopt(new Date(value.getTime()), prototype, value, seen), seen);
  }
  if (value instanceof RegExp) {
    return copyOwnProperties(value, adopt(new RegExp(value), prototype, value, seen), seen);
  }
  if (value instanceof ArrayBuffer) {
    return copyOwnProperties(value, adopt(ArrayBuffer.prototype.slice.call(value, 0), prototype, value, seen), seen);
  }
  if (value instanceof DataView) {
    const bytes = new Uint8Array(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
    return copyOwnProperties(value, adopt(new DataView(bytes.buffer), prototype, value, seen), seen);
  }
  if (ArrayBuffer.isView(value)) {
    const Constructor = typedArrayConstructors.get(typedArrayTag.call(value) ?? '');
    if (!Constructor) return value;
    // A copy of the elements, over a buffer of its own (a `Buffer` keeps its prototype; its `slice` would share).
    return adopt(new Constructor(value as never), prototype, value, seen);
  }
  if (value instanceof Map) {
    const copy = adopt(new Map(), prototype, value, seen);
    for (const [key, item] of Map.prototype.entries.call(value)) {
      Map.prototype.set.call(copy, detachToolEvidence(key, seen), detachToolEvidence(item, seen));
    }
    return copyOwnProperties(value, copy, seen);
  }
  if (value instanceof Set) {
    const copy = adopt(new Set(), prototype, value, seen);
    for (const item of Set.prototype.values.call(value)) Set.prototype.add.call(copy, detachToolEvidence(item, seen));
    return copyOwnProperties(value, copy, seen);
  }
  if (Object.prototype.toString.call(value) === '[object Error]') {
    const copy = adopt(new Error(), prototype, value, seen);
    const stack = Object.prototype.hasOwnProperty.call(value, 'stack') ? (value as Error).stack : undefined;
    for (const key of Reflect.ownKeys(copy)) {
      if (!Object.prototype.hasOwnProperty.call(value, key)) Reflect.deleteProperty(copy, key);
    }
    copyOwnProperties(value, copy, seen, ['stack']);
    if (Object.prototype.hasOwnProperty.call(value, 'stack')) {
      // The stack is the original's, not the copy's (V8 reads it through an accessor for the error it is called on).
      Object.defineProperty(copy, 'stack', { value: stack, writable: true, enumerable: false, configurable: true });
    }
    return copy;
  }
  const constructor = Object.getOwnPropertyDescriptor(prototype, 'constructor')?.value as unknown;
  if (
    typeof constructor === 'function' &&
    constructor.name !== '' &&
    (globalThis as Record<string, unknown>)[constructor.name] === constructor
  ) {
    // The platform's own classes keep their state where no copy reaches it.
    return value;
  }
  return copyOwnProperties(value, adopt(Object.create(prototype) as object, prototype, value, seen), seen);
}

/** `copy`, with `prototype`, recorded as the copy of `value` (before its contents are copied, for cycles). */
function adopt<C extends object>(copy: C, prototype: object, value: object, seen: WeakMap<object, unknown>): C {
  if (Object.getPrototypeOf(copy) !== prototype) Object.setPrototypeOf(copy, prototype);
  seen.set(value, copy);
  return copy;
}

/** `copy` with `value`'s own properties (but `skip`), their values copied (see `detachToolEvidence`). */
function copyOwnProperties<C extends object>(
  value: object,
  copy: C,
  seen: WeakMap<object, unknown>,
  skip: ReadonlyArray<PropertyKey> = [],
): C {
  seen.set(value, copy);
  for (const key of Reflect.ownKeys(value)) {
    if (skip.includes(key)) continue;
    const descriptor = Object.getOwnPropertyDescriptor(value, key)!;
    if ('value' in descriptor) descriptor.value = detachToolEvidence(descriptor.value, seen);
    Object.defineProperty(copy, key, descriptor);
  }
  return copy;
}

/**
 * A terminal that went into a stream transform (see `feedOneAtATime`): the part, and the occurrence it is bound to.
 * `settled` once the transform put it out, or a part made from it, under its own call id, tool name and type.
 */
type Occurrence = { part: object; source: ToolTerminalSource | typeof UNACCOUNTED; settled: boolean };

/** An object more than one terminal that went into a transform held: it tells none of them. */
const SHARED = Symbol('shared by more than one tool terminal');

type Read<V> = { settled: Promise<void>; result?: { value: V } | { error: unknown } };

/** A read, whose result is kept on it once it settles. */
function track<V>(promise: Promise<V>): Read<V> {
  const read: Read<V> = { settled: undefined as unknown as Promise<void> };
  read.settled = promise.then(
    value => {
      read.result = { value };
    },
    error => {
      read.result = { error };
    },
  );
  return read;
}

/**
 * `input` through `transform`, one part at a time (see `bindToolTerminalTransforms`): the next part is written only
 * once the transform finished the previous one and everything it put out so far was read. While no part is in the
 * transform, at most one read of `input` waits, beside the transform's output: what the transform puts out, its end
 * and its failure come out as they happen, and the part that read brings goes in next.
 *
 * Each tool terminal that went in is put out once. A terminal that comes out is:
 * - one that went in, or a part made from one (it shares its payload, or an object of its payload, with that terminal
 *   alone), and names that terminal's call id, tool name and type: bound to that terminal's occurrence;
 * - a new part with nothing of a terminal that went in, while one terminal is in the transform, and naming it: a
 *   content edit, bound to that terminal's occurrence;
 * (a new part also keeps when its terminal was produced);
 * - the same part again: not put out a second time;
 * - anything else (a part made from a terminal that names another call, tool or type, a second one for a terminal that
 *   came out, or a new part that more than one terminal in the transform could have been made into): bound to no
 *   occurrence, so it misattributes (see `misattributesToolTerminal`), and the terminals in the transform keep theirs.
 */
function feedOneAtATime<T>(input: ReadableStream<T>, transform: TransformStream<T, T>): ReadableStream<T> {
  const writer = transform.writable.getWriter();
  const reader = transform.readable.getReader();
  const inputReader = input.getReader();
  let inputDone = false;
  let cancelled = false;
  // The terminals written and not settled yet; per part, payload and object of a payload, the terminal it came with.
  const inFlight = new Set<Occurrence>();
  const occurrences = new WeakMap<object, Occurrence | typeof SHARED>();
  // The terminals the transform put out.
  const putOut = new WeakSet<object>();
  // At most one read of each side at a time.
  let output: Read<ReadableStreamReadResult<T>> | undefined;
  let pendingInput: Read<ReadableStreamReadResult<T>> | undefined;
  const readOutput = () => (output ??= track(reader.read()));
  const readInput = () => (pendingInput ??= track(inputReader.read()));
  // Whether the transform's output read settled; a read of a part already queued settles at once, so after one turn
  // of the microtask queue this tells a queued part from an empty queue.
  const outputSettled = async () => {
    const current = readOutput();
    if (!current.result) await Promise.resolve();
    return current.result !== undefined;
  };

  // The values of an object's own data properties; none when they cannot be read.
  const ownValues = (object: object): unknown[] => {
    try {
      return Reflect.ownKeys(object).map(key => {
        const descriptor = Object.getOwnPropertyDescriptor(object, key);
        return descriptor && 'value' in descriptor ? descriptor.value : undefined;
      });
    } catch {
      return [];
    }
  };
  const note = (key: unknown, occurrence: Occurrence) => {
    if (!key || typeof key !== 'object') return;
    const known = occurrences.get(key);
    occurrences.set(key, known === undefined || known === occurrence ? occurrence : SHARED);
  };
  const register = (part: T, identity: ToolTerminalSource) => {
    const object = part as object;
    const occurrence: Occurrence = {
      part: object,
      source: toolTerminalSources.get(object) ?? identity,
      settled: false,
    };
    inFlight.add(occurrence);
    note(object, occurrence);
    const payload = (object as { payload?: unknown }).payload;
    note(payload, occurrence);
    if (payload && typeof payload === 'object') for (const value of ownValues(payload)) note(value, occurrence);
  };
  // The terminal that went in that `object` is, or is made from: undefined when it shares nothing with one, SHARED
  // when it shares with more than one.
  const madeFrom = (object: object): Occurrence | typeof SHARED | undefined => {
    const own = occurrences.get(object);
    if (own !== undefined) return own;
    const payload = (object as { payload?: unknown }).payload;
    if (!payload || typeof payload !== 'object') return undefined;
    const shared = occurrences.get(payload);
    if (shared !== undefined) return shared;
    let found: Occurrence | undefined;
    for (const value of ownValues(payload)) {
      const occurrence = value && typeof value === 'object' ? occurrences.get(value) : undefined;
      if (occurrence === undefined || occurrence === SHARED || occurrence === found) continue;
      if (found !== undefined) return SHARED;
      found = occurrence;
    }
    return found;
  };
  // Binds a terminal the transform put out; false for one it already put out, which is not put out again.
  const account = (part: T): boolean => {
    const identity = toolTerminalIdentity(part);
    if (!identity) return true;
    const object = part as object;
    if (putOut.has(object)) return false;
    putOut.add(object);
    let from = madeFrom(object);
    if (from === undefined && toolTerminalSources.has(object)) return true;
    if (from === undefined && inFlight.size === 1) {
      const [only] = inFlight;
      if (only!.source !== UNACCOUNTED && sameToolTerminal(only!.source, identity)) from = only;
    }
    if (from === undefined || from === SHARED || from.settled) {
      toolTerminalSources.set(object, UNACCOUNTED);
      return true;
    }
    from.settled = true;
    inFlight.delete(from);
    const names = from.source !== UNACCOUNTED && sameToolTerminal(from.source, identity);
    toolTerminalSources.set(object, names ? from.source : UNACCOUNTED);
    const producedAt = getChunkProducedAt(from.part);
    if (producedAt !== undefined && getChunkProducedAt(object) === undefined) stampChunkProducedAt(object, producedAt);
    return true;
  };
  // Hands on the settled output read: false once the transform's output ended.
  const forward = (controller: ReadableStreamDefaultController<T>): boolean => {
    const result = output!.result!;
    output = undefined;
    if ('error' in result) throw result.error;
    if (result.value.done) {
      controller.close();
      if (!inputDone) void inputReader.cancel().catch(() => {});
      return false;
    }
    if (account(result.value.value)) controller.enqueue(result.value.value);
    return true;
  };

  const pull = async (controller: ReadableStreamDefaultController<T>): Promise<void> => {
    for (;;) {
      // What the transform put out and was not read yet.
      if (await outputSettled()) {
        if (!cancelled) forward(controller);
        return;
      }
      if (inputDone) {
        await readOutput().settled;
        if (cancelled) return;
        continue;
      }
      // The next part, or what the transform puts out, ends or fails with while it waits for it.
      const nextInput = readInput();
      await Promise.race([nextInput.settled, readOutput().settled]);
      if (cancelled) return;
      if (output?.result) {
        forward(controller);
        return;
      }
      pendingInput = undefined;
      const read = nextInput.result!;
      if ('error' in read) throw read.error;
      if (read.value.done) {
        inputDone = true;
        void writer.close().catch(() => {});
        continue;
      }
      const identity = toolTerminalIdentity(read.value.value);
      if (identity) register(read.value.value, identity);
      let writeFailure: { error: unknown } | undefined;
      const written = writer.write(read.value.value).then(
        () => undefined,
        error => {
          writeFailure = { error };
        },
      );
      // What the transform puts out while it takes the part; once it finished, only what it already put out.
      let enqueued = false;
      for (;;) {
        await Promise.race([readOutput().settled, written]);
        if (cancelled) return;
        if (!output?.result) break;
        if (!forward(controller)) return;
        enqueued = true;
      }
      while (await outputSettled()) {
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
      cancelled = true;
      await Promise.allSettled([inputReader.cancel(reason), reader.cancel(reason), writer.abort(reason)]);
    },
  });
}
