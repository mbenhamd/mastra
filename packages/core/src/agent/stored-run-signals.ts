import type { CreatedAgentSignal } from './signals';

export type PreRunSignalDisposition = 'deliver' | 'discard';

/** Tracks an in-flight remote run-scoped insert so retirement marks it without bounded LRU eviction. */
export type PendingRemoteRunScopedInsert = {
  readonly key: string;
  readonly ownerKey: string;
  retired: boolean;
};

/** A sender waiting for a reserved run to decide where the signal it queued for that run goes. */
type PreRunSignalWaiter = {
  signal: CreatedAgentSignal;
  resolve: (disposition: PreRunSignalDisposition) => void;
  reject: (error: unknown) => void;
  settled: Promise<PreRunSignalDisposition>;
};

/**
 * What a thread runtime keeps in memory about signals kept in storage: runs
 * known to store them, senders waiting on a reserved run, the last such run
 * that ended on each thread, and the per-thread chains of writes and
 * end-of-run checks. `T` is the runtime's record of an ended run.
 */
export function createStoredRunSignals<T>(maxEndedRuns = 1000) {
  /** Remote runs whose registration said they keep their signals in storage, so a sender here may store for them. */
  const remoteStoredRunIds = new Set<string>();
  /**
   * Per reserved run id, by signal id, senders whose answer waits until that
   * run takes the signal they queued for it: when it registers, or when the
   * signal reached its store.
   */
  const preRunSignalWaiters = new Map<string, Map<string, PreRunSignalWaiter>>();
  /** Per thread key, the last storage-backed run of this process that ended there, with the lease owner it held. */
  const endedRuns = new Map<string, { run: T; leaseOwner: string }>();
  /**
   * Per thread key, the last of this process's writes to stored signals
   * (inserts, cancels). Each write starts after the previous one settled, so
   * writes for a thread commit in call order.
   */
  const writes = new Map<string, Promise<void>>();
  /** Per thread key, the `createdAt` of the last pending row this process inserted, so rows order as sent. */
  const rowTimes = new Map<string, number>();
  /** Per thread key, the last end-of-run check of a storage-backed run, so checks of one thread never overlap. */
  const endOfRunChecks = new Map<string, Promise<void>>();
  /**
   * Per thread key, stored signals an end-of-run check already started a
   * follow-up with. One still unclaimed afterwards waits for the thread's next
   * run instead of starting another follow-up.
   */
  const followUpInputs = new Map<string, Set<string>>();
  /** Per thread key, stored signals that belong to one run (`ifActive.expireWithRun`), with owner and locality. */
  const runScoped = new Map<string, Map<string, { ownerKey: string; remote: boolean }>>();
  /**
   * Currently in-flight remote run-scoped inserts, tracked for their exact async lifetime rather than
   * a bounded historical LRU. Retiring a remote execution marks every matching in-flight insert as
   * retired regardless of how many other executions subsequently retire, and never poisons future
   * live resumes of the same execution binding.
   */
  const pendingRemoteInserts = new Set<PendingRemoteRunScopedInsert>();

  const settlePreRunWaiters = (runId: string): void => {
    const waiters = preRunSignalWaiters.get(runId);
    if (!waiters) return;
    preRunSignalWaiters.delete(runId);
    for (const waiter of waiters.values()) waiter.resolve('deliver');
  };

  const failPreRunWaiters = (
    runId: string,
    error: unknown,
    keeps: (signal: CreatedAgentSignal) => boolean = () => false,
  ): void => {
    const waiters = preRunSignalWaiters.get(runId);
    if (!waiters) return;
    preRunSignalWaiters.delete(runId);
    for (const waiter of waiters.values()) {
      if (keeps(waiter.signal)) waiter.resolve('deliver');
      else waiter.reject(error);
    }
  };

  return {
    /** Records whether a remote run's latest registration said it keeps its signals in storage. */
    noteRemoteRun(runId: string, signalsStored: boolean): void {
      if (signalsStored) remoteStoredRunIds.add(runId);
      else remoteStoredRunIds.delete(runId);
    },

    /** Whether the remote run announced that it keeps its signals in storage. */
    isRemoteRunStored(runId: string): boolean {
      return remoteStoredRunIds.has(runId);
    },

    /** Forgets a remote run that no longer holds its thread. */
    forgetRemoteRun(runId: string): void {
      remoteStoredRunIds.delete(runId);
    },

    /**
     * A promise for a sender that queued `signal` for the reserved run
     * `runId`, settled through the run's waiters. Rejections are handled, since
     * a sender whose reservation lost never reads it. A sender repeating an id
     * that already waits shares its promise: storage keeps one row per id, so
     * the first copy's insert answers both.
     */
    preRunInsertWaiter(runId: string, signal: CreatedAgentSignal): Promise<PreRunSignalDisposition> {
      const waiters = preRunSignalWaiters.get(runId) ?? new Map<string, PreRunSignalWaiter>();
      preRunSignalWaiters.set(runId, waiters);
      const waiting = waiters.get(signal.id);
      if (waiting) return waiting.settled;
      let resolve!: (disposition: PreRunSignalDisposition) => void;
      let reject!: (error: unknown) => void;
      const settled = new Promise<PreRunSignalDisposition>((res, rej) => {
        resolve = res;
        reject = rej;
      });
      void settled.catch(() => {});
      waiters.set(signal.id, { signal, resolve, reject, settled });
      return settled;
    },

    /**
     * Removes the run's waiters, for a move of its queued signals into its
     * store: `take` hands out the waiter of one signal, `resolveRest` releases
     * the ones whose signal was not taken.
     */
    takePreRunWaiters(runId: string) {
      const waiters = preRunSignalWaiters.get(runId);
      preRunSignalWaiters.delete(runId);
      return {
        take(signalId: string): PreRunSignalWaiter | undefined {
          const waiter = waiters?.get(signalId);
          waiters?.delete(signalId);
          return waiter;
        },
        resolveRest(): void {
          for (const waiter of waiters?.values() ?? []) waiter.resolve('deliver');
        },
      };
    },

    /** Releases the senders still waiting on `runId`: the run registered, or its input went where they were told. */
    settlePreRunWaiters,

    /**
     * Fails the senders still waiting on `runId`, a run that ended before it
     * took their signals, so each can send its signal again. A signal `keeps`
     * accepts still waits for the thread's next run, so its sender is released.
     */
    failPreRunWaiters,

    /**
     * Remembers `run` as the thread's last storage-backed run that ended here,
     * with the owner it held the lease under, as the newest entry. A follow-up
     * taking the lease or a run registering on the thread drops its entry; the
     * oldest entry is evicted past `maxEndedRuns` to bound the threads that saw
     * neither.
     */
    rememberEndedRun(key: string, run: T, leaseOwner: string): void {
      endedRuns.delete(key);
      endedRuns.set(key, { run, leaseOwner });
      if (endedRuns.size > maxEndedRuns) {
        endedRuns.delete(endedRuns.keys().next().value!);
      }
    },

    /** The thread's last storage-backed run that ended here, with its lease owner. */
    endedRun(key: string): { run: T; leaseOwner: string } | undefined {
      return endedRuns.get(key);
    },

    /** Forgets the thread's ended run: the thread has a run again. */
    forgetEndedRun(key: string): void {
      endedRuns.delete(key);
    },

    /** Forgets the thread's ended run if it is still `entry`, as read by `endedRun`. */
    forgetEndedRunIfCurrent(key: string, entry: { run: T; leaseOwner: string } | undefined): void {
      if (endedRuns.get(key) === entry) endedRuns.delete(key);
    },

    /** Runs a write to the thread's stored signals after this process's earlier ones settled. */
    runWrite<R>(key: string, write: () => Promise<R>): Promise<R> {
      const result = (writes.get(key) ?? Promise.resolve()).then(write);
      const tail = result.then(
        () => {},
        () => {},
      );
      writes.set(key, tail);
      void tail.then(() => {
        if (writes.get(key) !== tail) return;
        writes.delete(key);
        // Dropped once its time has passed: a row stamped with the current time still sorts after every row this process
        // inserted, while one sent with an earlier `createdAt` keeps that time and can sort before them.
        if ((rowTimes.get(key) ?? 0) < Date.now()) rowTimes.delete(key);
      });
      return result;
    },

    /** Settles once the thread's writes started so far settled; `undefined` when none is in flight. */
    writesSettled(key: string): Promise<void> | undefined {
      return writes.get(key);
    },

    /**
     * Stamps a new pending row of the thread after the last row this process
     * inserted there, since claims order rows by `createdAt`. Returns what
     * records the row's `createdAt` once the store accepted it.
     */
    stampNewRow(key: string, row: { createdAt: Date }): () => void {
      const previous = rowTimes.get(key);
      if (previous !== undefined && row.createdAt.getTime() <= previous) row.createdAt = new Date(previous + 1);
      return () => {
        rowTimes.set(key, Math.max(previous ?? 0, row.createdAt.getTime()));
      };
    },

    /**
     * Runs an end-of-run check of the thread after its earlier ones in this
     * process. A rejection goes to `onError`; the returned promise rejects only when `onError` throws.
     */
    runEndOfRunCheck(key: string, check: () => Promise<void>, onError: (error: unknown) => void): Promise<void> {
      const result = (endOfRunChecks.get(key) ?? Promise.resolve()).then(check);
      const tail = result.catch(onError);
      // The thread's next check waits on a link that always fulfills, so a throwing `onError` stops no later check.
      const link = tail.catch(() => {});
      endOfRunChecks.set(key, link);
      void link.then(() => {
        if (endOfRunChecks.get(key) === link) endOfRunChecks.delete(key);
      });
      return tail;
    },

    /**
     * The first of `leftovers` no follow-up started with yet, marked as used.
     * Ids no longer among the thread's pending `rows` are forgotten first. A
     * row a follow-up started with and left unclaimed waits for the thread's
     * next run.
     */
    takeFollowUpInput(
      key: string,
      leftovers: CreatedAgentSignal[],
      rows: ReadonlyArray<{ id: string }>,
    ): CreatedAgentSignal | undefined {
      const used = followUpInputs.get(key) ?? new Set<string>();
      for (const id of used) if (!rows.some(row => row.id === id)) used.delete(id);

      const signal = leftovers.find(leftover => !used.has(leftover.id));
      if (signal) used.add(signal.id);
      if (used.size) followUpInputs.set(key, used);
      else followUpInputs.delete(key);
      return signal;
    },

    /** Gives back an input whose follow-up never started, so a later check may start one with it. */
    returnFollowUpInput(key: string, signalId: string): void {
      followUpInputs.get(key)?.delete(signalId);
    },

    /** Registers an in-flight remote run-scoped insert so owner retirement marks it retired before its ack arrives. */
    beginRemoteRunScopedInsert(key: string, ownerKey: string): PendingRemoteRunScopedInsert {
      const token: PendingRemoteRunScopedInsert = { key, ownerKey, retired: false };
      pendingRemoteInserts.add(token);
      return token;
    },

    /** Completes tracking of an in-flight remote run-scoped insert. */
    endRemoteRunScopedInsert(token: PendingRemoteRunScopedInsert | undefined): void {
      if (token) pendingRemoteInserts.delete(token);
    },

    /** Notes that the stored signal expires with the execution `ownerKey`. Returns `false` if its remote insert was retired while in flight. */
    noteRunScoped(
      key: string,
      signalId: string,
      ownerKey: string,
      remote = false,
      insertToken?: PendingRemoteRunScopedInsert,
    ): boolean {
      if (remote && insertToken?.retired) {
        return false;
      }
      const ids = runScoped.get(key) ?? new Map<string, { ownerKey: string; remote: boolean }>();
      ids.set(signalId, { ownerKey, remote });
      runScoped.set(key, ids);
      return true;
    },

    /** Drops sender-side run-scoped tracking entries for an execution that terminated remotely and retires any in-flight inserts for it. */
    forgetRunScopedOwner(key: string, ownerKey: string): void {
      for (const token of pendingRemoteInserts) {
        if (token.key === key && token.ownerKey === ownerKey) {
          token.retired = true;
        }
      }
      const ids = runScoped.get(key);
      if (!ids) return;
      for (const [id, entry] of ids) {
        if (entry.ownerKey === ownerKey) ids.delete(id);
      }
      if (!ids.size && runScoped.get(key) === ids) runScoped.delete(key);
    },

    /** Forget expired rows only once storage has canceled them or confirmed they are no longer pending. */
    async cancelExpired(
      key: string,
      endedOwnerKey: string,
      activeOwnerKey: string | undefined,
      cancel: (ids: string[]) => Promise<string[]>,
    ): Promise<string[]> {
      const ids = runScoped.get(key);
      if (!ids) return [];
      // A local entry belongs to a run in this process: if it matches the ended owner or does not match
      // the thread's current active owner, it is safe to cancel. A remote entry was stored on behalf of
      // an execution in another process whose active status may be unobserved here: cancel it only when
      // that exact remote owner ended, never merely because local active ownership is absent or different.
      const expired = [...ids].filter(([, entry]) =>
        entry.remote
          ? entry.ownerKey === endedOwnerKey
          : entry.ownerKey === endedOwnerKey || entry.ownerKey !== activeOwnerKey,
      );
      if (!expired.length) return [];

      const dropped = await cancel(expired.map(([id]) => id));
      for (const [id, entry] of expired) {
        if (ids.get(id) === entry) ids.delete(id);
      }
      if (!ids.size && runScoped.get(key) === ids) runScoped.delete(key);
      return dropped;
    },

    /** Fails every waiter, then forgets everything. */
    clear(): void {
      remoteStoredRunIds.clear();
      const cleared = new Error('The thread runtime was cleared before the run took this signal');
      for (const runId of [...preRunSignalWaiters.keys()]) failPreRunWaiters(runId, cleared);
      endedRuns.clear();
      writes.clear();
      rowTimes.clear();
      endOfRunChecks.clear();
      followUpInputs.clear();
      runScoped.clear();
      pendingRemoteInserts.clear();
    },
  };
}

export type StoredRunSignals<T> = ReturnType<typeof createStoredRunSignals<T>>;
