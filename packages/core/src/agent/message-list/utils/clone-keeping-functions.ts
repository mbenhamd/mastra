/**
 * `structuredClone` that keeps functions by reference instead of throwing on them. A message may hold
 * one, such as the `onDelivered` callback in a signal's metadata, and a comparison of the clone with
 * the source must still find the two equal.
 */
export function cloneKeepingFunctions<T>(value: T): T {
  return clone(value, new Map()) as T;
}

function clone(value: unknown, seen: Map<object, unknown>): unknown {
  if (value === null || typeof value !== 'object') return typeof value === 'function' ? value : structuredClone(value);

  const known = seen.get(value);
  if (known !== undefined) return known;

  if (Array.isArray(value)) {
    const copy: unknown[] = [];
    seen.set(value, copy);
    for (const item of value) copy.push(clone(item, seen));
    return copy;
  }

  // Dates, maps, buffers and other built-ins hold no callbacks in a message, so the platform copies them.
  if (Object.prototype.toString.call(value) !== '[object Object]') return structuredClone(value);

  const copy: Record<string, unknown> = {};
  seen.set(value, copy);
  for (const [key, item] of Object.entries(value)) {
    // Defined rather than assigned, so a `__proto__` key read from JSON stays a key.
    Object.defineProperty(copy, key, {
      value: clone(item, seen),
      configurable: true,
      enumerable: true,
      writable: true,
    });
  }
  return copy;
}
