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

function runMessageRefsKey(runId: string, runtimeBindingId: string | undefined): string {
  return runtimeBindingId !== undefined ? `${runId}\u0000${runtimeBindingId}` : runId;
}

export function getRunMessageRefs(runId: string | undefined, runtimeBindingId?: string): MemoryMessageRefs {
  const key = runId ? runMessageRefsKey(runId, runtimeBindingId) : undefined;
  let refs = key ? runMessageRefs.get(key) : undefined;
  if (!refs) {
    refs = new MemoryMessageRefs();
    if (key) runMessageRefs.set(key, refs);
  }
  return refs;
}

/**
 * The run's refs if this process holds them, without creating an entry.
 * Passing a second argument performs an exact execution-scoped lookup (isolating
 * bound executions from each other and from legacy unbound executions); omitting
 * it checks whether any entry remains cached for `runId`.
 */
export function peekRunMessageRefs(
  runId: string | undefined,
  ...binding: [] | [runtimeBindingId: string | undefined]
): MemoryMessageRefs | undefined {
  if (!runId) return undefined;
  if (binding.length > 0) {
    return runMessageRefs.get(runMessageRefsKey(runId, binding[0]));
  }
  const direct = runMessageRefs.get(runId);
  if (direct) return direct;
  const prefix = `${runId}\u0000`;
  for (const key of runMessageRefs.keys()) {
    if (key.startsWith(prefix)) return runMessageRefs.get(key);
  }
  return undefined;
}

export function releaseRunMessageRefs(runId: string | undefined, runtimeBindingId?: string): void {
  if (!runId) return;
  if (runtimeBindingId !== undefined) {
    runMessageRefs.delete(runMessageRefsKey(runId, runtimeBindingId));
    return;
  }
  runMessageRefs.delete(runId);
  const prefix = `${runId}\u0000`;
  for (const key of [...runMessageRefs.keys()]) {
    if (key.startsWith(prefix)) runMessageRefs.delete(key);
  }
}

/**
 * A `SaveQueueManager` `onSaved` callback that records the rows a run saved,
 * so its persisted transcript references them instead of repeating them. Only
 * runs that store refs hold an entry (created before the run saves its input,
 * else by the transcript store), so saves for other runs, or landing after the
 * run released its entry, are not kept.
 */
export function recordRunSavedMessages(runId: string, runtimeBindingId?: string): (rows: MastraDBMessage[]) => void {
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
