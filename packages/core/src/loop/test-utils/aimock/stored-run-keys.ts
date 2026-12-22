import type { Mastra } from '../../../mastra';

/**
 * Removes the given keys, at any depth, from every workflow record the Mastra instance's
 * in-memory store holds, as if an earlier version that never set them had written the records.
 * Returns how many of each key it removed, so a test can show the records had them.
 */
export async function removeStoredRunKeys(mastra: Mastra, keys: readonly string[]): Promise<Record<string, number>> {
  const workflows = (await mastra.getStorage()!.getStore('workflows')) as unknown as { db: object };
  const removed: Record<string, number> = Object.fromEntries(keys.map(key => [key, 0]));
  const seen = new WeakSet<object>();
  const visit = (value: unknown): unknown => {
    if (typeof value === 'string') {
      if (!keys.some(key => value.includes(`"${key}"`))) return value;
      try {
        return JSON.stringify(visit(JSON.parse(value)));
      } catch {
        return value;
      }
    }
    if (value === null || typeof value !== 'object' || seen.has(value)) return value;
    seen.add(value);
    if (value instanceof Map) {
      for (const [key, entry] of value) {
        const next = visit(entry);
        if (next !== entry) value.set(key, next);
      }
      return value;
    }
    const record = value as Record<string, unknown>;
    for (const key of Object.keys(record)) {
      if (keys.includes(key)) {
        delete record[key];
        removed[key]! += 1;
        continue;
      }
      const next = visit(record[key]);
      if (next !== record[key]) record[key] = next;
    }
    return value;
  };
  for (const table of Object.values(workflows.db)) visit(table);
  return removed;
}
