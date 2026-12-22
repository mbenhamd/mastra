import { ReadableStream, TransformStream } from 'node:stream/web';
import type { ReadableStreamDefaultController, ReadableStreamReadResult } from 'node:stream/web';
import type { SettledToolCallTerminal } from './output';
import { getChunkProducedAt, stampChunkProducedAt } from './produced-at';

/**
 * A tool terminal occurrence as the run made it: the call it settles, the tool that call is for, and the terminal's
 * type.
 */
export type ToolTerminalSource = { toolCallId: string; toolName: string; type: SettledToolCallTerminal };

/**
 * One tool terminal occurrence: the terminal the run made, and, per output processor pipeline it entered (keyed by
 * that pipeline's processor state map), whether a part for it already went out of the pipeline. Shared by the part the
 * run made and every part a processor or stream transform made from it, so the occurrence goes out once, and only from
 * a pipeline it entered.
 */
type ToolTerminalBinding = { readonly source: ToolTerminalSource; readonly entered: WeakMap<object, boolean> };

/**
 * A part bound to an occurrence; `terminal` when the part named a tool terminal as it was bound, so a part that no
 * longer names one was changed in place since (see `misattributesToolTerminal`).
 */
type BoundPart = { readonly binding: ToolTerminalBinding; readonly terminal: boolean };

/** A part a stream transform made that no terminal entering the transform accounts for (see `bindToolTerminalTransforms`). */
const UNACCOUNTED = Symbol('unaccounted tool terminal');

/**
 * Per terminal chunk the loop publishes (a tool result, tool error or decline), the occurrence it came from. Bound
 * before the run's output processors see the chunk and carried to a part a processor returns in its place, and across
 * the run's stream transforms, so nothing they do to the part's content reaches it. Kept out of band, as `produced-at`
 * is.
 */
const toolTerminalSources = new WeakMap<object, BoundPart | typeof UNACCOUNTED>();

/**
 * Per payload object of a part bound to an occurrence, the occurrences the parts holding it were bound to, or
 * UNACCOUNTED when only withheld parts held it. A processor or stream transform that copies a part (`{ ...part }`)
 * keeps its payload, so a new part around the payload of another occurrence's part is a copy of that part, not a
 * content edit of the part the processor or transform was given: it is that occurrence's, or no one's (see
 * `payloadAllows`). A content edit holds a payload of its own.
 */
const payloadOccurrences = new WeakMap<object, Set<ToolTerminalBinding> | typeof UNACCOUNTED>();

/** The payload object of a part, if it has one. */
function payloadOf(part: object): object | undefined {
  const payload = (part as { payload?: unknown }).payload;
  return payload && typeof payload === 'object' ? payload : undefined;
}

/**
 * Record that `part`'s payload is held by a part bound to `binding`, or (UNACCOUNTED) by a withheld part. A withheld
 * part never changes what a payload another part was bound with already tells; a bound part adds its occurrence.
 */
function notePayload(part: object, binding: ToolTerminalBinding | typeof UNACCOUNTED): void {
  const payload = payloadOf(part);
  if (!payload) return;
  const known = payloadOccurrences.get(payload);
  if (binding === UNACCOUNTED) {
    if (known === undefined) payloadOccurrences.set(payload, UNACCOUNTED);
    return;
  }
  if (known === undefined || known === UNACCOUNTED) payloadOccurrences.set(payload, new Set([binding]));
  else known.add(binding);
}

/**
 * Whether `part` may stand for `binding`'s occurrence (for no occurrence, when `binding` is undefined) as far as its
 * payload tells: undefined when its payload is its own (no bound part held it before: a content edit), true when a
 * part bound to that occurrence held it, and false when only parts of other occurrences (another run's, another
 * step's), or withheld parts, did.
 */
function payloadAllows(part: object, binding: ToolTerminalBinding | undefined): boolean | undefined {
  const payload = payloadOf(part);
  const known = payload ? payloadOccurrences.get(payload) : undefined;
  if (known === undefined) return undefined;
  return binding !== undefined && known !== UNACCOUNTED && known.has(binding);
}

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

/**
 * Whether a part has a tool terminal's type (a tool result, tool error or decline) but no payload naming the call it
 * settles: no payload, a payload that is no object, or one with no call id. Such a part settles no call: wherever a
 * terminal is checked it is withheld, as a part that misattributes is (see `misattributesToolTerminal`).
 */
export function malformedToolTerminal(part: unknown): boolean {
  return (
    !!part &&
    typeof part === 'object' &&
    toolTerminalTypes.has((part as { type?: unknown }).type) &&
    toolTerminalIdentity(part) === undefined
  );
}

/** Whether two occurrences settle the same call of the same tool with the same type of terminal. */
export function sameToolTerminal(a: ToolTerminalSource, b: ToolTerminalSource): boolean {
  return a.toolCallId === b.toolCallId && a.toolName === b.toolName && a.type === b.type;
}

/**
 * Bind a chunk the run made (or the model streamed) to the occurrence it is. With `pipeline`, the processor state map
 * of the output processors the chunk enters next, a part those processors put out for it may go out once (see
 * `claimProcessorOutput`); a chunk already bound to the same occurrence enters that pipeline as well.
 */
export function bindToolTerminalSource(chunk: object, source: ToolTerminalSource, pipeline?: object): void {
  const bound = toolTerminalSources.get(chunk);
  const binding =
    bound !== undefined && bound !== UNACCOUNTED && sameToolTerminal(bound.binding.source, source)
      ? bound.binding
      : { source, entered: new WeakMap<object, boolean>() };
  if (pipeline) binding.entered.set(pipeline, false);
  toolTerminalSources.set(chunk, { binding, terminal: true });
  notePayload(chunk, binding);
}

/**
 * Bind `to`, a part made in place of `from`, to the occurrence `from` came from, if any (and if `to` has none yet). A
 * new part around the payload of a part bound to another occurrence, or of a withheld part (a copy of a part kept
 * from another run or step: see `payloadAllows`), is no part made from `from`: a tool terminal is withheld instead,
 * and the payload it holds stays bound as it was.
 */
export function carryToolTerminalSource(from: unknown, to: unknown): void {
  const bound = from && typeof from === 'object' ? toolTerminalSources.get(from) : undefined;
  if (bound && bound !== UNACCOUNTED && to !== from && to && typeof to === 'object' && !toolTerminalSources.has(to)) {
    const terminal = toolTerminalIdentity(to) !== undefined;
    if (payloadAllows(to, bound.binding) === false) {
      if (terminal) toolTerminalSources.set(to, UNACCOUNTED);
      return;
    }
    toolTerminalSources.set(to, { binding: bound.binding, terminal });
    notePayload(to, bound.binding);
  }
}

/**
 * Whether a part settles another call, settles it for another tool, or settles it otherwise, than the occurrence it
 * came from: a processor or stream transform gave one call's terminal another call's id, another tool's name or another
 * terminal type, changed a terminal in place into a part that names no terminal (another type, or no call id), or put
 * out a terminal no terminal it received accounts for. A terminal that names, besides the call and tool in its payload,
 * another call or tool at its top level misattributes too, whatever it came from: what it says it settles depends on
 * who reads it. So does a part with a terminal's type and no payload naming a call (see `malformedToolTerminal`). Such
 * a part ends no call. A part with no recorded source (not made by the loop, and not put out by a processor or stream
 * transform) claims nothing more this can check, and a part that is no tool terminal, and was none when it was bound,
 * settles no call.
 */
export function misattributesToolTerminal(part: unknown): boolean {
  if (!part || typeof part !== 'object') return false;
  const bound = toolTerminalSources.get(part);
  if (bound === UNACCOUNTED) return true;
  const identity = toolTerminalIdentity(part);
  if (!identity) return (bound?.terminal ?? false) || malformedToolTerminal(part);
  if (bound !== undefined && !sameToolTerminal(identity, bound.binding.source)) return true;
  return wrapperNamesOther(part, identity);
}

/**
 * Whether a record of a tool's run, read as a receipt, misattributes (see `misattributesToolTerminal`). A typed record
 * with no payload that the run never bound as a part is a receipt of its own, naming its call at its top level, not a
 * malformed terminal.
 */
export function misattributesToolReceipt(record: unknown): boolean {
  if (
    record &&
    typeof record === 'object' &&
    (record as { payload?: unknown }).payload === undefined &&
    !toolTerminalSources.has(record)
  ) {
    return false;
  }
  return misattributesToolTerminal(record);
}

/**
 * Whether a part the output processors of `pipeline` (the run's processor state map) put out goes out, and if so spend
 * the tool terminal occurrence it is for. A part that is no tool terminal goes out unless it misattributes (see
 * `misattributesToolTerminal`). A tool terminal goes out only when it is bound to an occurrence that entered this
 * pipeline (see `bindToolTerminalSource`; a part a processor returns, stashes for reprocessing or holds and releases is
 * bound to the part it was given, see `ProcessorRunner.processPart`) and no part for that occurrence went out of it yet.
 * So none goes out that a processor made out of nothing the run produced, kept from another run or pipeline, or put out
 * a second time for the same occurrence.
 */
export function claimProcessorOutput(part: unknown, pipeline: object): boolean {
  if (misattributesToolTerminal(part)) return false;
  if (!toolTerminalIdentity(part)) return true;
  const bound = toolTerminalSources.get(part as object);
  if (bound === undefined || bound === UNACCOUNTED) return false;
  if (bound.binding.entered.get(pipeline) !== false) return false;
  bound.binding.entered.set(pipeline, true);
  return true;
}

/**
 * Pipe `stream` through the run's stream transforms so that each tool terminal coming out of them is bound to the
 * occurrence it came from. Every tool terminal that goes in is first copied (see `detachToolTerminal`), so a transform
 * that edits a part in place edits its own copy and never the run's records; and every tool terminal that comes out of
 * a transform is copied as it comes out, so a transform that keeps a part it put out and changes it later changes
 * nothing a reader downstream receives.
 *
 * The transforms are fed one part at a time: a part goes in only once everything the transform put out for the parts
 * before it has come out. What a transform puts out while it waits for the next part (from a timer, say) comes out at
 * once, and so does its failure. Each terminal that went in comes out at most once (see `feedOneAtATime`): a terminal
 * that comes out is bound to the terminal that went in that it is, or that it is made from, when it names that
 * terminal's call id, tool name and type. Any other terminal a transform puts out, and a terminal it changed in place
 * into a part of another kind, does not come out, and settles nothing (see `misattributesToolTerminal`). A part of
 * another kind passes unchanged.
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
 * A copy of a tool terminal (see `detachToolEvidence`), bound to the occurrence the terminal is (the loop's, when the
 * loop made it, else the terminal's own identity) and stamped with when it was produced; any other part as it is. The
 * copy is evidence of the occurrence, not the occurrence: no output processor pipeline puts it out (see
 * `claimProcessorOutput`).
 */
export function detachToolTerminal<T>(chunk: T): T {
  const identity = toolTerminalIdentity(chunk);
  if (!identity) return chunk;
  const bound = toolTerminalSources.get(chunk as object);
  return snapshotToolTerminal(
    chunk,
    bound === UNACCOUNTED
      ? UNACCOUNTED
      : { binding: { source: bound?.binding.source ?? identity, entered: new WeakMap() }, terminal: true },
  );
}

/** A copy of a tool terminal (see `detachToolEvidence`) bound as `bound`, stamped with when the terminal was produced. */
function snapshotToolTerminal<T>(chunk: T, bound: BoundPart | typeof UNACCOUNTED): T {
  const copy = detachToolEvidence(chunk) as T & object;
  toolTerminalSources.set(copy, bound);
  notePayload(copy, bound === UNACCOUNTED ? UNACCOUNTED : bound.binding);
  const producedAt = getChunkProducedAt(chunk);
  if (producedAt !== undefined) stampChunkProducedAt(copy, producedAt);
  return copy;
}

const typedArrayPrototype = Object.getPrototypeOf(Uint8Array.prototype) as object;
const intrinsicGetter = (prototype: object, key: PropertyKey) =>
  Object.getOwnPropertyDescriptor(prototype, key)!.get as (this: unknown) => unknown;
const typedArrayTag = intrinsicGetter(typedArrayPrototype, Symbol.toStringTag) as (this: unknown) => string | undefined;
const viewOf = {
  typed: {
    buffer: intrinsicGetter(typedArrayPrototype, 'buffer') as (this: unknown) => ArrayBufferLike,
    byteOffset: intrinsicGetter(typedArrayPrototype, 'byteOffset') as (this: unknown) => number,
    byteLength: intrinsicGetter(typedArrayPrototype, 'byteLength') as (this: unknown) => number,
    length: intrinsicGetter(typedArrayPrototype, 'length') as (this: unknown) => number,
  },
  data: {
    buffer: intrinsicGetter(DataView.prototype, 'buffer') as (this: unknown) => ArrayBufferLike,
    byteOffset: intrinsicGetter(DataView.prototype, 'byteOffset') as (this: unknown) => number,
    byteLength: intrinsicGetter(DataView.prototype, 'byteLength') as (this: unknown) => number,
  },
};
const urlHref = intrinsicGetter(URL.prototype, 'href') as (this: unknown) => string;
const urlSearchParams = intrinsicGetter(URL.prototype, 'searchParams') as (this: unknown) => URLSearchParams;
const nativeSource = /\{\s*\[native code\]\s*\}\s*$/;

/** An own property of an object as it was read: a value (a getter's, when it has one), or the error its getter threw. */
type OwnRead = { key: PropertyKey; enumerable: boolean; configurable: boolean } & (
  | { value: unknown; writable: boolean }
  | { error: unknown }
);

type ViewConstructor = new (buffer: ArrayBufferLike, byteOffset: number, length: number) => ArrayBufferView;

/** How an object is copied (see `detachToolEvidence`), with everything of it the copy needs, read once. */
type Shape =
  | { kind: 'opaque' }
  | { kind: 'fast-array'; items: unknown[]; props?: OwnRead[] }
  | { kind: 'fast-object'; keys: string[]; values: unknown[] }
  | {
      kind: 'object' | 'array' | 'date' | 'regexp' | 'error' | 'buffer';
      prototype: object | null;
      props: OwnRead[];
    }
  | { kind: 'map'; prototype: object | null; props: OwnRead[]; entries: Array<[unknown, unknown]> }
  | { kind: 'set'; prototype: object | null; props: OwnRead[]; values: unknown[] }
  | {
      kind: 'view';
      prototype: object | null;
      props: OwnRead[];
      Constructor: ViewConstructor;
      buffer: ArrayBufferLike;
      byteOffset: number;
      length: number;
    }
  | { kind: 'url'; prototype: object | null; props: OwnRead[]; href: string; searchParams: URLSearchParams }
  | { kind: 'params'; prototype: object | null; props: OwnRead[]; query: string };

const OPAQUE: Shape = { kind: 'opaque' };

/**
 * The bytes of one buffer the copied views share: the whole buffer when the value holds the buffer itself, else the
 * byte ranges the views cover (`ranges`, each `[start, end)`), copied into one buffer from the first byte a view covers
 * to the last, aligned for the largest element of those views, with the bytes between ranges no view covers zeroed.
 */
type Store = { whole: boolean; ranges: Array<[number, number]>; align: number; copy?: ArrayBuffer; base?: number };

/**
 * The largest typed array (in elements) whose own string-keyed properties besides its elements a copy keeps (see
 * `detachToolEvidence`). The platform lists a typed array's own string keys only together with one key per element,
 * so reading them costs time and memory in proportion to its length: a 2 MiB `Buffer` would allocate two million
 * index strings, and stall the event loop for most of a second, on every copy. A longer typed array keeps its
 * symbol-keyed properties, which are listed apart from its elements, and not its string-keyed ones.
 */
export const MAX_TYPED_ARRAY_OWN_STRING_KEY_LENGTH = 4096;

/**
 * The own property keys of a value `copyOwn` copies: all of them, except a typed array's element indices, which its
 * bytes carry. For a typed array of `length` elements the indices are its first own keys; past
 * `MAX_TYPED_ARRAY_OWN_STRING_KEY_LENGTH` elements only its symbol keys are read, which takes no time per element.
 */
function ownKeysOf(value: object, typedArrayLength?: number): PropertyKey[] {
  if (typedArrayLength === undefined) return Reflect.ownKeys(value);
  if (typedArrayLength > MAX_TYPED_ARRAY_OWN_STRING_KEY_LENGTH) return Object.getOwnPropertySymbols(value);
  return Reflect.ownKeys(value).slice(typedArrayLength);
}

/**
 * The values of an object's own properties (by default all of them, see `ownKeysOf`) as `copyOwn` will install them
 * on its copy.
 */
function readOwn(value: object, keys: PropertyKey[] = Reflect.ownKeys(value)): OwnRead[] {
  const reads: OwnRead[] = [];
  for (const key of keys) {
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    if (!descriptor) continue;
    const { enumerable = false, configurable = false } = descriptor;
    if ('value' in descriptor) {
      reads.push({ key, enumerable, configurable, value: descriptor.value, writable: descriptor.writable === true });
      continue;
    }
    // A getter's value, read now: a getter closing over a value keeps reaching it, so the copy holds the value itself.
    try {
      const read = descriptor.get ? Reflect.apply(descriptor.get, value, []) : undefined;
      reads.push({ key, enumerable, configurable, value: read, writable: descriptor.set !== undefined });
    } catch (error) {
      reads.push({ key, enumerable, configurable, error });
    }
  }
  return reads;
}

/** Whether an object's class, or a class it extends, is one of the platform's (`Intl.NumberFormat`, `EventTarget`). */
function platformInstance(prototype: object | null): boolean {
  for (let current = prototype; current !== null && current !== Object.prototype;) {
    const constructor = Object.getOwnPropertyDescriptor(current, 'constructor')?.value as unknown;
    if (
      typeof constructor === 'function' &&
      (nativeSource.test(Function.prototype.toString.call(constructor)) ||
        (constructor.name !== '' && (globalThis as Record<string, unknown>)[constructor.name] === constructor))
    ) {
      return true;
    }
    current = Object.getPrototypeOf(current) as object | null;
  }
  return false;
}

/**
 * A copy of a value that shares nothing a stream transform can change in place with the value a run keeps as evidence,
 * with the same prototypes, cycles and shared references:
 * - arrays, plain objects and class instances: their own properties, copied; a getter's value is read once and the
 *   copy holds it as a value (a getter that throws throws the same error on the copy). Dense plain arrays of more than
 *   `MAX_TYPED_ARRAY_OWN_STRING_KEY_LENGTH` (4096) elements copy their elements and symbol-keyed own properties without
 *   enumerating per-index string keys (avoiding multi-second event-loop stalls on 100k–1M-element JSON datasets);
 * - `Date`, `RegExp`, `Map`, `Set` (keys and values copied), `URL` and `URLSearchParams`;
 * - `ArrayBuffer`, `DataView` and every typed array the platform has (a `Buffer` included), over a copy of their bytes:
 *   views of one buffer stay views of one buffer, at the same offsets when the value holds the buffer itself, else over
 *   a copy of just the bytes they cover (zeros between them). An `ArrayBuffer`, a `DataView` and a typed array of at
 *   most `MAX_TYPED_ARRAY_OWN_STRING_KEY_LENGTH` (4096) elements keep all their own properties besides their elements;
 *   a longer typed array keeps its symbol-keyed own properties, not its string-keyed ones (a `name` set on a large
 *   `Buffer`), so a copy of it takes no time per element beyond copying its bytes;
 * - errors: an error of the same class, with its message, stack, cause and other own properties copied.
 *
 * Functions and symbols are shared, as are instances of the platform's other classes (a `Promise`, a `WeakMap`, a
 * stream, an `Intl.NumberFormat`, a `SharedArrayBuffer`), whose state cannot be copied, and an object whose properties
 * cannot be read (a proxy whose traps throw). A class instance's copy has no private fields (`#field`) of its own.
 */
export function detachToolEvidence<T>(value: T): T {
  const shapes = new Map<object, Shape>();
  const stores = new Map<ArrayBufferLike, Store>();
  // A `URLSearchParams` that is a `URL`'s own: its copy is the copied URL's.
  const owners = new Map<object, object>();
  const copies = new Map<object, unknown>();

  const shapeOf = (object: object): Shape => {
    const prototype = Object.getPrototypeOf(object) as object | null;
    if (Array.isArray(object)) {
      if (prototype === Array.prototype) {
        const len = object.length;
        if (len > MAX_TYPED_ARRAY_OWN_STRING_KEY_LENGTH) {
          // Dense large plain arrays skip per-index string key / descriptor allocation (which blocks the event loop
          // on 100k–1M elements), keeping every element value and symbol-keyed own properties. Sparse arrays or
          // throwing element getters fall back to the full descriptor path.
          const items = new Array<unknown>(len);
          let dense = true;
          try {
            for (let i = 0; i < len; i++) {
              if (!(i in object)) {
                dense = false;
                break;
              }
              items[i] = object[i];
            }
          } catch {
            dense = false;
          }
          if (dense) {
            const symbols = Object.getOwnPropertySymbols(object);
            return {
              kind: 'fast-array',
              items,
              props: symbols.length > 0 ? readOwn(object, symbols) : undefined,
            };
          }
        } else if (Object.getOwnPropertySymbols(object).length === 0) {
          const names = Object.getOwnPropertyNames(object);
          if (names.length === len + 1) {
            const items = new Array<unknown>(len);
            let ordinary = true;
            for (let i = 0; i < len; i++) {
              const descriptor = Object.getOwnPropertyDescriptor(object, i);
              if (
                !descriptor ||
                !('value' in descriptor) ||
                !descriptor.enumerable ||
                !descriptor.writable ||
                !descriptor.configurable
              ) {
                ordinary = false;
                break;
              }
              items[i] = descriptor.value;
            }
            if (ordinary) return { kind: 'fast-array', items };
          }
        }
      }
      return { kind: 'array', prototype, props: readOwn(object) };
    }
    if (prototype === Object.prototype || prototype === null) {
      if (prototype === Object.prototype && Object.getOwnPropertySymbols(object).length === 0) {
        const names = Object.getOwnPropertyNames(object);
        const values = new Array<unknown>(names.length);
        let ordinary = true;
        for (let i = 0; i < names.length; i++) {
          const key = names[i]!;
          if (key === '__proto__') {
            ordinary = false;
            break;
          }
          const descriptor = Object.getOwnPropertyDescriptor(object, key);
          if (
            !descriptor ||
            !('value' in descriptor) ||
            !descriptor.enumerable ||
            !descriptor.writable ||
            !descriptor.configurable
          ) {
            ordinary = false;
            break;
          }
          values[i] = descriptor.value;
        }
        if (ordinary) return { kind: 'fast-object', keys: names, values };
      }
      return { kind: 'object', prototype, props: readOwn(object) };
    }
    if (ArrayBuffer.isView(object)) {
      const tag = typedArrayTag.call(object);
      const of = tag === undefined ? viewOf.data : viewOf.typed;
      const Constructor = (
        tag === undefined ? DataView : (globalThis as Record<string, unknown>)[tag]
      ) as ViewConstructor;
      if (typeof Constructor !== 'function') return OPAQUE;
      const buffer = of.buffer.call(object);
      const byteOffset = of.byteOffset.call(object);
      const end = byteOffset + of.byteLength.call(object);
      const align = (Constructor as { BYTES_PER_ELEMENT?: number }).BYTES_PER_ELEMENT ?? 1;
      const store = stores.get(buffer);
      if (store) {
        store.ranges.push([byteOffset, end]);
        store.align = Math.max(store.align, align);
      } else {
        stores.set(buffer, { whole: false, ranges: [[byteOffset, end]], align });
      }
      const length = tag === undefined ? end - byteOffset : viewOf.typed.length.call(object);
      return {
        kind: 'view',
        prototype,
        // A typed array's own keys start with its element indices, which its bytes carry; its other own properties
        // (a name, a symbol) are copied as any object's are, within the bound `ownKeysOf` sets. A `DataView` has no
        // element indices: all its own properties are copied.
        props: readOwn(object, ownKeysOf(object, tag === undefined ? undefined : length)),
        Constructor,
        buffer,
        byteOffset,
        length,
      };
    }
    if (object instanceof ArrayBuffer) {
      const store = stores.get(object);
      if (store) store.whole = true;
      else stores.set(object, { whole: true, ranges: [], align: 1 });
      return { kind: 'buffer', prototype, props: readOwn(object) };
    }
    if (object instanceof Date) return { kind: 'date', prototype, props: readOwn(object) };
    if (object instanceof RegExp) return { kind: 'regexp', prototype, props: readOwn(object) };
    if (object instanceof Map) {
      const entries = [...Map.prototype.entries.call(object)] as Array<[unknown, unknown]>;
      return { kind: 'map', prototype, props: readOwn(object), entries };
    }
    if (object instanceof Set) {
      return { kind: 'set', prototype, props: readOwn(object), values: [...Set.prototype.values.call(object)] };
    }
    if (Object.prototype.toString.call(object) === '[object Error]') {
      return { kind: 'error', prototype, props: readOwn(object) };
    }
    if (object instanceof URL) {
      const searchParams = urlSearchParams.call(object);
      owners.set(searchParams, object);
      return { kind: 'url', prototype, props: readOwn(object), href: urlHref.call(object), searchParams };
    }
    if (object instanceof URLSearchParams) {
      return {
        kind: 'params',
        prototype,
        props: readOwn(object),
        query: URLSearchParams.prototype.toString.call(object),
      };
    }
    // The platform's own classes keep their state where no copy reaches it.
    if (platformInstance(prototype)) return OPAQUE;
    return { kind: 'object', prototype, props: readOwn(object) };
  };

  // Everything the copy needs is read first, once: which buffers the value holds, and the spans its views cover.
  const scan = (item: unknown): void => {
    if (!item || typeof item !== 'object' || shapes.has(item)) return;
    shapes.set(item, OPAQUE);
    let shape: Shape;
    try {
      shape = shapeOf(item);
    } catch {
      return;
    }
    shapes.set(item, shape);
    if (shape.kind === 'opaque') return;
    if (shape.kind === 'fast-array') {
      for (let i = 0; i < shape.items.length; i++) {
        const entry = shape.items[i];
        if (entry && typeof entry === 'object') scan(entry);
      }
      if (shape.props) for (const read of shape.props) if ('value' in read) scan(read.value);
      return;
    }
    if (shape.kind === 'fast-object') {
      for (let i = 0; i < shape.values.length; i++) {
        const entry = shape.values[i];
        if (entry && typeof entry === 'object') scan(entry);
      }
      return;
    }
    for (const read of shape.props) if ('value' in read) scan(read.value);
    if (shape.kind === 'map') {
      for (const [key, entry] of shape.entries) {
        scan(key);
        scan(entry);
      }
    }
    if (shape.kind === 'set') for (const entry of shape.values) scan(entry);
    if (shape.kind === 'url') scan(shape.searchParams);
  };

  const storeOf = (buffer: ArrayBufferLike): { copy: ArrayBuffer; base: number } => {
    const store = stores.get(buffer)!;
    if (store.copy === undefined || store.base === undefined) {
      if (store.whole) {
        store.copy = ArrayBuffer.prototype.slice.call(buffer, 0) as ArrayBuffer;
        store.base = 0;
      } else {
        // Only the bytes the views cover (a pooled `Buffer`'s neighbours, and what lies between two views of it, stay
        // behind as zeros), at offsets each view's element size still divides.
        let start = Infinity;
        let end = 0;
        for (const [from, to] of store.ranges) {
          start = Math.min(start, from);
          end = Math.max(end, to);
        }
        store.base = start - (start % store.align);
        store.copy = new ArrayBuffer(end - store.base);
        const target = new Uint8Array(store.copy);
        for (const [from, to] of store.ranges) {
          if (to > from) target.set(new Uint8Array(buffer, from, to - from), from - store.base);
        }
      }
    }
    return { copy: store.copy, base: store.base };
  };

  const adopt = <C extends object>(object: object, copy: C, prototype: object | null): C => {
    if (Object.getPrototypeOf(copy) !== prototype) Object.setPrototypeOf(copy, prototype);
    copies.set(object, copy);
    return copy;
  };

  const copyOwn = <C extends object>(copy: C, props: OwnRead[]): C => {
    for (const read of props) {
      const { key, enumerable, configurable } = read;
      if ('value' in read) {
        Object.defineProperty(copy, key, {
          value: copyOf(read.value),
          writable: read.writable,
          enumerable,
          configurable,
        });
      } else {
        const { error } = read;
        Object.defineProperty(copy, key, {
          get() {
            throw error;
          },
          enumerable,
          configurable,
        });
      }
    }
    return copy;
  };

  const build = (object: object, shape: Exclude<Shape, { kind: 'opaque' }>): unknown => {
    if (shape.kind === 'fast-array') {
      const len = shape.items.length;
      const copy = new Array<unknown>(len);
      copies.set(object, copy);
      for (let i = 0; i < len; i++) {
        const entry = shape.items[i];
        copy[i] = entry && typeof entry === 'object' ? copyOf(entry) : entry;
      }
      return shape.props ? copyOwn(copy, shape.props) : copy;
    }
    if (shape.kind === 'fast-object') {
      const copy: Record<string, unknown> = {};
      copies.set(object, copy);
      for (let i = 0; i < shape.keys.length; i++) {
        const entry = shape.values[i];
        copy[shape.keys[i]!] = entry && typeof entry === 'object' ? copyOf(entry) : entry;
      }
      return copy;
    }
    const { prototype, props } = shape;
    switch (shape.kind) {
      case 'array':
        return copyOwn(adopt(object, [] as unknown[], prototype), props);
      case 'object':
        return copyOwn(adopt(object, Object.create(prototype) as object, prototype), props);
      case 'date':
        return copyOwn(adopt(object, new Date(Date.prototype.getTime.call(object)), prototype), props);
      case 'regexp':
        return copyOwn(adopt(object, new RegExp(object as RegExp), prototype), props);
      case 'buffer':
        return copyOwn(adopt(object, storeOf(object as ArrayBufferLike).copy, prototype), props);
      case 'view': {
        const { copy, base } = storeOf(shape.buffer);
        return copyOwn(
          adopt(object, new shape.Constructor(copy, shape.byteOffset - base, shape.length), prototype),
          props,
        );
      }
      case 'map': {
        const copy = adopt(object, new Map<unknown, unknown>(), prototype);
        for (const [key, entry] of shape.entries) Map.prototype.set.call(copy, copyOf(key), copyOf(entry));
        return copyOwn(copy, props);
      }
      case 'set': {
        const copy = adopt(object, new Set<unknown>(), prototype);
        for (const entry of shape.values) Set.prototype.add.call(copy, copyOf(entry));
        return copyOwn(copy, props);
      }
      case 'error': {
        // Its own properties only (its stack is the original's: V8 reads it through an accessor, read above).
        const copy = adopt(object, new Error(), prototype);
        const keys = new Set(props.map(read => read.key));
        for (const key of Reflect.ownKeys(copy)) if (!keys.has(key)) Reflect.deleteProperty(copy, key);
        return copyOwn(copy, props);
      }
      case 'url': {
        const copy = adopt(object, new URL(shape.href), prototype);
        const searchParamsCopy = urlSearchParams.call(copy);
        const paramsShape = shapes.get(shape.searchParams);
        if (paramsShape?.kind === 'params') {
          adopt(shape.searchParams, searchParamsCopy, paramsShape.prototype);
          copyOwn(searchParamsCopy, paramsShape.props);
        } else {
          copies.set(shape.searchParams, searchParamsCopy);
        }
        return copyOwn(copy, props);
      }
      case 'params': {
        const owner = owners.get(object);
        if (owner !== undefined && shapes.get(owner)?.kind === 'url') {
          copyOf(owner);
          if (copies.has(object)) return copies.get(object);
        }
        return copyOwn(adopt(object, new URLSearchParams(shape.query), prototype), props);
      }
    }
  };

  const copyOf = (item: unknown): unknown => {
    if (!item || typeof item !== 'object') return item;
    if (copies.has(item)) return copies.get(item);
    const shape = shapes.get(item);
    if (shape === undefined || shape.kind === 'opaque') return item;
    try {
      return build(item, shape);
    } catch {
      copies.set(item, item);
      return item;
    }
  };

  scan(value);
  return copyOf(value) as T;
}

/**
 * A terminal that went into a stream transform (see `feedOneAtATime`): the part, the occurrence it is bound to, and
 * whether it is a provider's preliminary result (a preview its final result follows). `settled` once the transform put
 * it out, or a part made from it, under its own call id, tool name and type.
 */
type Written = {
  producedAt: number | undefined;
  binding: ToolTerminalBinding | typeof UNACCOUNTED;
  preliminary: boolean;
  settled: boolean;
};

/** Whether a tool terminal is a provider's preliminary result: a preview its final result follows. */
const isPreliminary = (part: object): boolean =>
  (part as { payload?: { preliminary?: unknown } }).payload?.preliminary === true;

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
 * and its failure come out as they happen, and the part that read brings goes in next. A part the transform puts out
 * that does not come out takes no read: the read waits for the next one that does.
 *
 * Each tool terminal that went in comes out at most once. A terminal the transform puts out comes out, bound to the
 * occurrence of a terminal that went in and did not come out yet, when it is:
 * - that terminal, or a part made from it (it shares its payload, or an object of its payload, with that terminal
 *   alone), and names that terminal's call id, tool name and type, and no other call or tool at its top level;
 * - a new part with nothing of a terminal that went in, while one terminal of its kind (a provider's preliminary
 *   result, or a final one) is in the transform, and naming it so: a content edit. A preview the transform dropped
 *   does not make its final result's edit ambiguous;
 * (a new part also keeps when its terminal was produced). Nothing else comes out: the same part again, a part made from
 * a terminal that names another call, tool or type, a second one for a terminal that came out, a new part more than one
 * terminal in the transform could have been made into, a terminal changed in place into a part of another kind, a part
 * with a terminal's type and no call (see `misattributesToolTerminal`), a part the run already bound elsewhere and
 * that did not go into the transform as it is (kept from another run, or withheld before), or a new part around the
 * payload of such a part (`{ ...kept }`, see `payloadAllows`). Such a part leaves the terminals in the transform as they
 * were, and its own binding, and its payload's, as they were: the one it was made from can still come out.
 */
function feedOneAtATime<T>(input: ReadableStream<T>, transform: TransformStream<T, T>): ReadableStream<T> {
  const writer = transform.writable.getWriter();
  const reader = transform.readable.getReader();
  const inputReader = input.getReader();
  let inputDone = false;
  let cancelled = false;
  // The terminals written and not settled yet; per part, payload and object of a payload, the terminal it came with.
  const inFlight = new Set<Written>();
  const written = new WeakMap<object, Written | typeof SHARED>();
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
  const note = (key: unknown, entry: Written) => {
    if (!key || typeof key !== 'object') return;
    const known = written.get(key);
    written.set(key, known === undefined || known === entry ? entry : SHARED);
  };
  const register = (part: T, identity: ToolTerminalSource) => {
    const object = part as object;
    const bound = toolTerminalSources.get(object);
    const entry: Written = {
      producedAt: getChunkProducedAt(object),
      binding: bound === UNACCOUNTED ? UNACCOUNTED : (bound?.binding ?? { source: identity, entered: new WeakMap() }),
      preliminary: isPreliminary(object),
      settled: false,
    };
    inFlight.add(entry);
    if (entry.binding !== UNACCOUNTED) notePayload(object, entry.binding);
    note(object, entry);
    const payload = (object as { payload?: unknown }).payload;
    note(payload, entry);
    if (payload && typeof payload === 'object') for (const value of ownValues(payload)) note(value, entry);
  };
  // The terminal that went in that `object` is, or is made from: undefined when it shares nothing with one, SHARED
  // when it shares with more than one.
  const madeFrom = (object: object): Written | typeof SHARED | undefined => {
    const own = written.get(object);
    if (own !== undefined) return own;
    const payload = (object as { payload?: unknown }).payload;
    if (!payload || typeof payload !== 'object') return undefined;
    const shared = written.get(payload);
    if (shared !== undefined) return shared;
    let found: Written | undefined;
    for (const value of ownValues(payload)) {
      const entry = value && typeof value === 'object' ? written.get(value) : undefined;
      if (entry === undefined || entry === SHARED || entry === found) continue;
      if (found !== undefined) return SHARED;
      found = entry;
    }
    return found;
  };
  // Whether a part the transform put out comes out; a terminal that does is bound to the occurrence it settles.
  const account = (part: T): boolean => {
    const identity = toolTerminalIdentity(part);
    if (!identity) return !misattributesToolTerminal(part);
    const object = part as object;
    if (putOut.has(object)) return false;
    putOut.add(object);
    let from = madeFrom(object);
    // A part the run already bound (to an occurrence of another run or pipeline, or as withheld) is not this
    // transform's to account for unless it is a part that went in, or was made from one, under that same binding: it
    // stays as it is bound, and spends no terminal in the transform.
    const known = toolTerminalSources.get(object);
    if (known !== undefined && (known === UNACCOUNTED || typeof from !== 'object' || known.binding !== from.binding)) {
      return false;
    }
    // A new part around a payload the run bound before is a copy of the part that held it: it comes out only as that
    // part's occurrence, when that part went into this transform. One around the payload of another run's or another
    // transform's part, or of a part withheld before, is neither that part nor a content edit: it is withheld, and
    // spends no terminal in the transform.
    if (
      known === undefined &&
      payloadAllows(object, typeof from === 'object' && from.binding !== UNACCOUNTED ? from.binding : undefined) ===
        false
    ) {
      toolTerminalSources.set(object, UNACCOUNTED);
      return false;
    }
    if (from === undefined) {
      // A content edit: the one terminal of its kind in the transform.
      const preliminary = isPreliminary(object);
      const candidates = [...inFlight].filter(entry => entry.preliminary === preliminary);
      if (candidates.length === 1) [from] = candidates;
    }
    if (
      from === undefined ||
      from === SHARED ||
      from.settled ||
      from.binding === UNACCOUNTED ||
      !sameToolTerminal(from.binding.source, identity) ||
      wrapperNamesOther(object, identity)
    ) {
      // Not put out, and settles nothing wherever else it goes; the terminal it was made from, if any, stays in the
      // transform, and the payload it holds stays bound as it was.
      toolTerminalSources.set(object, UNACCOUNTED);
      notePayload(object, UNACCOUNTED);
      return false;
    }
    from.settled = true;
    inFlight.delete(from);
    toolTerminalSources.set(object, { binding: from.binding, terminal: true });
    notePayload(object, from.binding);
    if (from.producedAt !== undefined && getChunkProducedAt(object) === undefined) {
      stampChunkProducedAt(object, from.producedAt);
    }
    return true;
  };
  // Hands on the settled output read. A terminal that comes out comes out as a copy taken now, bound as the part the
  // transform put out is (see `snapshotToolTerminal`): the transform may keep that part and change it when it takes
  // a later one, and no reader downstream, however late it reads, sees the change.
  const forward = (controller: ReadableStreamDefaultController<T>): 'enqueued' | 'skipped' | 'closed' => {
    const result = output!.result!;
    output = undefined;
    if ('error' in result) throw result.error;
    if (result.value.done) {
      controller.close();
      if (!inputDone) void inputReader.cancel().catch(() => {});
      return 'closed';
    }
    const part = result.value.value;
    if (!account(part)) return 'skipped';
    const bound = toolTerminalIdentity(part) ? toolTerminalSources.get(part as object) : undefined;
    controller.enqueue(bound === undefined ? part : snapshotToolTerminal(part, bound));
    return 'enqueued';
  };

  const pull = async (controller: ReadableStreamDefaultController<T>): Promise<void> => {
    for (;;) {
      // What the transform put out and was not read yet.
      if (await outputSettled()) {
        if (cancelled) return;
        if (forward(controller) === 'skipped') continue;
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
        // The read of the next part stays pending for the next pull.
        if (forward(controller) === 'skipped') continue;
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
      const writing = writer.write(read.value.value).then(
        () => undefined,
        error => {
          writeFailure = { error };
        },
      );
      // What the transform puts out while it takes the part; once it finished, only what it already put out.
      let enqueued = false;
      for (;;) {
        await Promise.race([readOutput().settled, writing]);
        if (cancelled) return;
        if (!output?.result) break;
        const forwarded = forward(controller);
        if (forwarded === 'closed') return;
        if (forwarded === 'enqueued') enqueued = true;
      }
      while (await outputSettled()) {
        const forwarded = forward(controller);
        if (forwarded === 'closed') return;
        if (forwarded === 'enqueued') enqueued = true;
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
        // As `pipeThrough` would: a failure on either side ends both, without blocking error delivery on an
        // unresolved `transform()` promise inside `writer.abort()`.
        void inputReader.cancel(error).catch(() => {});
        void reader.cancel(error).catch(() => {});
        void writer.abort(error).catch(() => {});
        throw error;
      }
    },
    cancel(reason) {
      cancelled = true;
      // Start teardown immediately without awaiting `writer.abort()`, which stays pending while an async
      // `transform()` awaits unresolved I/O.
      void inputReader.cancel(reason).catch(() => {});
      void reader.cancel(reason).catch(() => {});
      void writer.abort(reason).catch(() => {});
    },
  });
}

/** Whether a terminal names, at its top level, another call or tool than its payload does. */
function wrapperNamesOther(part: object, identity: ToolTerminalSource): boolean {
  const { toolCallId, toolName } = part as { toolCallId?: unknown; toolName?: unknown };
  return (
    (toolCallId !== undefined && toolCallId !== identity.toolCallId) ||
    (toolName !== undefined && toolName !== identity.toolName)
  );
}
