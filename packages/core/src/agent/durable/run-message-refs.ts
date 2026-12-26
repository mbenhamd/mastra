import { TTLCache } from '@isaacs/ttlcache';
import type { MastraDBMessage } from '../message-list';
import { MemoryMessageRefs } from '../message-list/memory-message-refs';

/**
 * Messages each run knows memory storage holds — recalled ones it verified and
 * ones it saved itself — shared by every step this process runs for it. Losing
 * an entry only costs a storage read (or keeps saved messages inline until the
 * next save).
 */
const runMessageRefs = new TTLCache<string, MemoryMessageRefs>({
  max: 1000,
  ttl: 10 * 60 * 1000,
  updateAgeOnGet: true,
});

function runMessageRefsKey(runId: string, runtimeBindingId: string): string {
  return `${runId}\u0000${runtimeBindingId}`;
}

export function getRunMessageRefs(runId: string | undefined, runtimeBindingId?: string): MemoryMessageRefs {
  if (!runId || runtimeBindingId === undefined) {
    // Without an authoritative execution identity (`runtimeBindingId`), never share a
    // process-wide cache entry across invocations that may target distinct memory stores.
    return new MemoryMessageRefs();
  }
  const key = runMessageRefsKey(runId, runtimeBindingId);
  let refs = runMessageRefs.get(key);
  if (!refs) {
    refs = new MemoryMessageRefs();
    runMessageRefs.set(key, refs);
  }
  return refs;
}

/**
 * The run's refs if this process holds them, without creating an entry.
 * Passing a second argument performs an exact execution-scoped lookup (returning
 * `undefined` for unbound executions); omitting it checks whether any bound entry
 * remains cached for `runId`.
 */
export function peekRunMessageRefs(
  runId: string | undefined,
  ...binding: [] | [runtimeBindingId: string | undefined]
): MemoryMessageRefs | undefined {
  if (!runId) return undefined;
  if (binding.length > 0) {
    const runtimeBindingId = binding[0];
    if (runtimeBindingId === undefined) return undefined;
    return runMessageRefs.get(runMessageRefsKey(runId, runtimeBindingId));
  }
  const prefix = `${runId}\u0000`;
  for (const key of runMessageRefs.keys()) {
    if (key.startsWith(prefix)) return runMessageRefs.get(key);
  }
  return undefined;
}

/**
 * Release cached message references for a run. Passing a second argument performs
 * an exact execution-scoped release (a no-op when `runtimeBindingId` is explicitly
 * `undefined`, so an unbound execution never evicts concurrent bound entries);
 * omitting the second argument evicts all bound entries for `runId`.
 */
export function releaseRunMessageRefs(
  runId: string | undefined,
  ...binding: [] | [runtimeBindingId: string | undefined]
): void {
  if (!runId) return;
  if (binding.length > 0) {
    const runtimeBindingId = binding[0];
    if (runtimeBindingId === undefined) return;
    runMessageRefs.delete(runMessageRefsKey(runId, runtimeBindingId));
    return;
  }
  const prefix = `${runId}\u0000`;
  for (const key of [...runMessageRefs.keys()]) {
    if (key.startsWith(prefix)) runMessageRefs.delete(key);
  }
}

/**
 * A `SaveQueueManager` `onSaved` callback that records the rows a run saved,
 * so its persisted transcript references them instead of repeating them. Only
 * runs with an authoritative `runtimeBindingId` hold a shared cache entry, so
 * legacy unbound runs or saves landing after release never pollute another run.
 */
export function recordRunSavedMessages(runId: string, runtimeBindingId?: string): (rows: MastraDBMessage[]) => void {
  if (runtimeBindingId === undefined) return () => {};
  return rows => {
    const refs = peekRunMessageRefs(runId, runtimeBindingId);
    if (!refs) return;
    const byThread = new Map<string, MastraDBMessage[]>();
    for (const row of rows) {
      if (!row.threadId) continue;
      const key = `${row.threadId}\u0000${row.resourceId ?? ''}`;
      byThread.set(key, [...(byThread.get(key) ?? []), row]);
    }
    for (const threadRows of byThread.values()) {
      const { threadId, resourceId } = threadRows[0]!;
      refs.recordSaved(threadRows, { threadId: threadId!, resourceId });
    }
  };
}
