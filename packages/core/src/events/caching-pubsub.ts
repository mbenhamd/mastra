import { isAtomicIndexedLogCache } from '../cache/base';
import type { AtomicIndexedLogCache, IndexedLogRetention, MastraServerCache } from '../cache/base';
import type { IMastraLogger } from '../logger';
import { IndexedReplayCursorError, IndexedReplayIntegrityError, isLeaseProvider, PubSub } from './pubsub';
import type {
  IndexedReplayCapability,
  IndexedReplayRange,
  IndexedReplaySubscribeOptions,
  LeaseProvider,
} from './pubsub';
import { cachedLogTtlMs, toCachedLogFrame } from './topics';
import type { CachedLogTtls } from './topics';
import type { Event, EventCallback, PublishEvent, SubscribeOptions } from './types';

export interface CachingPubSubIndexedReplayOptions {
  /** Maximum age of exact retained history. */
  retentionMs: number;
  /** Maximum exact retained events per topic. */
  maxEvents: number;
}

/**
 * Options for CachingPubSub
 */
export interface CachingPubSubOptions {
  /**
   * Optional prefix for cache keys to namespace events.
   * Defaults to 'pubsub:'.
   */
  keyPrefix?: string;
  /**
   * Optional logger for structured logging.
   * Falls back to console.error if not provided.
   */
  logger?: IMastraLogger;
  /**
   * Opt into exact indexed replay when the cache implements atomic indexed
   * append. Without this option, caching and replay keep their historical
   * best-effort behavior and are not advertised as restart-safe.
   */
  indexedReplay?: CachingPubSubIndexedReplayOptions;
  /**
   * Policy for `localOnly` publishes when exact indexed replay uses a durable
   * cache.
   *
   * Durable exact replay rejects these publishes by default because an event
   * that stays in one process cannot also be part of shared retained history.
   * Set this to `passthrough` only when local-only topics are intentionally
   * excluded from replay. The event bypasses the cache and is forwarded to the
   * inner PubSub with its locality option intact.
   */
  durableLocalOnly?: 'reject' | 'passthrough';
  /**
   * Use Redis Cluster hash tags for replay keys. Opt in only for new logs or
   * after existing logs have expired; the default preserves legacy keys.
   */
  keyFormat?: 'redis-cluster';
  /**
   * Optional per-topic caching policy. Defaults to caching every topic.
   *
   * Returning `false` takes the same path as a `localOnly` publish: no list
   * entry, no index, no counter allocation — the event is handed straight to
   * the inner PubSub and still delivered live.
   *
   * This exists because `localOnly` is not always visible here. When a caller
   * wraps a PubSub that itself decides `localOnly` (e.g. the `mastra.pubsub`
   * proxy), the cache runs *above* that decision and never sees the flag, so
   * the policy has to be supplied at construction time instead.
   */
  shouldCache?: (topic: string) => boolean;
  /**
   * Only append to topics whose log this cache already holds. A publish to a
   * topic with no log is delivered live and unnumbered.
   *
   * A process-local cache can only number a topic's frames consistently in the
   * process that started its log. Another process numbering the same topic
   * from 0 in its own cache would produce indices that observers drop as
   * duplicates.
   *
   * @internal
   */
  extendExistingLogsOnly?: boolean;
  /**
   * @deprecated No longer used. Evented steps now cache their frames when they
   * publish, so nothing needs to be copied in from another PubSub. Accepted and
   * ignored for compatibility.
   */
  source?: PubSub;
  /**
   * Retention stamped on `agent.stream.<runId>` logs with every append.
   * Defaults to {@link DEFAULT_RUN_LOG_TTL_MS}. Size it to the longest quiet
   * gap of a run that is still executing plus a reconnect window — storage is
   * the system of record, and an expired log resyncs observers instead of
   * breaking them.
   */
  runLogTtlMs?: number;
  /**
   * Retention stamped on `agent.thread-stream.<key>` logs with every append.
   * Defaults to {@link DEFAULT_THREAD_STREAM_LOG_TTL_MS}.
   */
  threadStreamLogTtlMs?: number;
}

const EMPTY_INDICES: ReadonlySet<number> = new Set();

/**
 * A PubSub decorator that adds event caching and replay capabilities.
 *
 * Wraps any PubSub implementation and uses MastraServerCache to:
 * - Cache all published events per topic
 * - Enable replay of cached events for late subscribers
 *
 * This enables resumable streams - clients can disconnect and reconnect
 * without missing events.
 *
 * ## One append path
 *
 * Without `indexedReplay`, every cached publish goes through {@link MastraServerCache.listPushIndexed},
 * which allocates the frame's index and appends it. The cache list is
 * therefore the run's log, and the transport only carries the
 * live tail of that log. Subscribers hold a single integer cursor and backfill
 * any gap they observe from the log rather than relying on transport replay.
 *
 * A list position is not necessarily its index: a cache whose append is not
 * atomic can allocate an index and then fail to push the frame, leaving a hole
 * that shifts every later frame to a lower position. Reads go through
 * `readLogFrom`, which uses the counter minus the list length to find where
 * index `from` can start, and returns entries in index order. A frame whose
 * cache write failed is not recoverable.
 *
 * Limitation: a non-atomic append (the default
 * {@link MastraServerCache.listPushIndexed}, or Redis after its CROSSSLOT
 * fallback) can also let concurrent publishes store frames out of order. An
 * entry that lands below the computed start position is then missed, e.g.
 * the log `[0, 2, 1, 3]` read from index 2 loses index 2. Removing that needs
 * an atomic append.
 *
 * If caching a frame fails, it is published without an index and delivered
 * live only.
 *
 * ## Exact indexed replay (fork, PF-2007/PF-2168)
 *
 * With `indexedReplay`, cursor allocation and retention are one atomic
 * indexed-log operation bound to a log generation; a publish that cannot be
 * retained fails, and subscribers fail closed on cursor gaps, generation
 * changes and identity mismatches instead of resynchronising.
 *
 * ## Batching
 *
 * `CachingPubSub` is transparent to `options.batch`: `subscribe()` forwards
 * the option to the inner PubSub, and `supportsNativeBatching` mirrors the
 * inner's value. Wrapping a non-native inner with `{ batch: {...} }` results
 * in unbatched delivery — use an inner that returns
 * `supportsNativeBatching === true` (e.g. `EventEmitterPubSub`) if you need
 * batched delivery.
 *
 * @example
 * ```typescript
 * import { EventEmitterPubSub, CachingPubSub } from '@mastra/core/events';
 * import { InMemoryServerCache } from '@mastra/core/cache';
 *
 * const cache = new InMemoryServerCache();
 * const pubsub = new CachingPubSub(new EventEmitterPubSub(), cache);
 *
 * // Subscribe with replay - receives cached events first, then live
 * await pubsub.subscribeWithReplay('my-topic', (event) => {
 *   console.log(event);
 * });
 * ```
 */
export class CachingPubSub extends PubSub {
  private readonly keyPrefix: string;
  private readonly keyFormat: 'legacy' | 'redis-cluster';
  private readonly logger?: IMastraLogger;
  private readonly indexedLog?: AtomicIndexedLogCache;
  private readonly indexedLogRetention?: IndexedLogRetention;
  private readonly durableLocalOnly: 'reject' | 'passthrough';
  private readonly shouldCache?: (topic: string) => boolean;
  private readonly extendExistingLogsOnly: boolean;
  private readonly logTtls: CachedLogTtls;
  /** Maps original callbacks to their wrapped versions for proper unsubscribe */
  private callbackMap = new Map<EventCallback, EventCallback>();
  private subscriptionDrains = new Map<EventCallback, () => Promise<void>>();

  /**
   * Log indices per topic that were appended to the cache but whose live
   * publish threw. The frame stays in the log (late subscribers still replay
   * it), but the transport never carried it, so readers must not wait for it
   * to arrive.
   */
  private undeliveredIndices = new Map<string, Set<number>>();

  constructor(
    private readonly inner: PubSub,
    /** Cache backing retained history. Exposed so sibling transport decorators can share one exact log. */
    readonly cache: MastraServerCache,
    options: CachingPubSubOptions = {},
  ) {
    super();
    this.keyPrefix = options.keyPrefix ?? 'pubsub:';
    this.keyFormat = options.keyFormat ?? 'legacy';
    this.logger = options.logger;
    this.durableLocalOnly = options.durableLocalOnly ?? 'reject';
    this.shouldCache = options.shouldCache;

    if (options.indexedReplay) {
      if (!Number.isSafeInteger(options.indexedReplay.retentionMs) || options.indexedReplay.retentionMs <= 0) {
        throw new TypeError('CachingPubSub indexedReplay.retentionMs must be a positive safe integer');
      }
      if (!Number.isSafeInteger(options.indexedReplay.maxEvents) || options.indexedReplay.maxEvents <= 0) {
        throw new TypeError('CachingPubSub indexedReplay.maxEvents must be a positive safe integer');
      }
      if (!isAtomicIndexedLogCache(cache)) {
        throw new TypeError('CachingPubSub exact indexed replay requires a cache with atomic indexed-log support');
      }
      this.indexedLog = cache;
      this.indexedLogRetention = {
        maxAgeMs: options.indexedReplay.retentionMs,
        maxEntries: options.indexedReplay.maxEvents,
      };
    }
    this.extendExistingLogsOnly = options.extendExistingLogsOnly ?? false;
    this.logTtls = { runLogTtlMs: options.runLogTtlMs, threadStreamLogTtlMs: options.threadStreamLogTtlMs };
  }

  /**
   * @deprecated No longer used; see {@link CachingPubSubOptions.source}. Kept as
   * a no-op for compatibility.
   */
  __setSource(_source: PubSub | undefined): void {}

  /** Unwrap to the inner transport so aliasing checks see through this decorator. */
  override __rawBus(): PubSub {
    return this.inner.__rawBus();
  }

  get supportsNativeBatching(): boolean {
    return this.inner.supportsNativeBatching;
  }

  override get indexedReplay(): IndexedReplayCapability | undefined {
    if (!this.indexedLog || !this.indexedLogRetention) return undefined;
    return {
      scope: this.indexedLog.indexedLogScope,
      retentionMs: this.indexedLogRetention.maxAgeMs,
      maxEvents: this.indexedLogRetention.maxEntries,
    };
  }

  override get supportsOffsets(): boolean {
    return true;
  }

  get deliversAcrossProcesses(): boolean {
    return this.inner.deliversAcrossProcesses;
  }

  get redeliversUnacked(): boolean {
    return this.inner.redeliversUnacked;
  }

  get maxDeliveryAttempts(): number | undefined {
    return this.inner.maxDeliveryAttempts;
  }

  /**
   * Topics `shouldCache` leaves out only reach the inner transport. With
   * `extendExistingLogsOnly`, a process that doesn't hold a run's log
   * publishes it live only; Mastra warns about that setup at startup, and its
   * replays miss those frames whatever they carry, so it still counts
   * as kept.
   */
  override __replaysTopic(topic: string): boolean {
    return this.shouldCache?.(topic) !== false || this.inner.__replaysTopic(topic);
  }

  /**
   * Log an error message using the configured logger or console.error.
   */
  private logError(message: string, error: unknown): void {
    if (this.logger) {
      this.logger.error(message, error);
    } else {
      console.error(message, error);
    }
  }

  /**
   * Log a warning using the configured logger or console.warn.
   */
  private logWarn(message: string): void {
    if (this.logger) {
      this.logger.warn(message);
    } else {
      console.warn(message);
    }
  }

  /** Restore values that JSON-backed cache adapters cannot retain by prototype. */
  private retainedEvent(value: unknown): Event {
    if (typeof value !== 'object' || value === null) {
      throw new IndexedReplayIntegrityError('malformed-retained-event', 'Retained event must be an object');
    }
    const event = value as Partial<Event> & { createdAt?: Date | string | number };
    if (
      typeof event.type !== 'string' ||
      event.type.length === 0 ||
      typeof event.id !== 'string' ||
      event.id.length === 0 ||
      typeof event.runId !== 'string' ||
      event.runId.length === 0 ||
      !('data' in event)
    ) {
      throw new IndexedReplayIntegrityError(
        'malformed-retained-event',
        'Retained event is missing a valid type, id, runId, or data field',
      );
    }
    if (event.index !== undefined && (!Number.isSafeInteger(event.index) || event.index < 0)) {
      throw new IndexedReplayIntegrityError('malformed-retained-event', 'Retained event has an invalid cursor');
    }
    if (event.logGeneration !== undefined && (typeof event.logGeneration !== 'string' || !event.logGeneration)) {
      throw new IndexedReplayIntegrityError('malformed-retained-event', 'Retained event has an invalid log generation');
    }
    if (
      event.deliveryAttempt !== undefined &&
      (!Number.isSafeInteger(event.deliveryAttempt) || event.deliveryAttempt < 1)
    ) {
      throw new IndexedReplayIntegrityError(
        'malformed-retained-event',
        'Retained event has an invalid delivery attempt',
      );
    }

    const createdAt =
      event.createdAt instanceof Date
        ? event.createdAt
        : typeof event.createdAt === 'string' || typeof event.createdAt === 'number'
          ? new Date(event.createdAt)
          : undefined;
    if (!createdAt || Number.isNaN(createdAt.getTime())) {
      throw new IndexedReplayIntegrityError('malformed-retained-event', 'Retained event has an invalid createdAt');
    }

    return event.createdAt === createdAt ? (event as Event) : ({ ...event, createdAt } as Event);
  }

  /**
   * Get the cache key for a topic's event list
   */
  private getCacheKey(topic: string): string {
    if (this.keyFormat === 'legacy') return `${this.keyPrefix}${topic}`;
    // Encode braces and percent signs so topics cannot create nested tags or collide with one another.
    const tag = encodeURIComponent(topic) || '%EMPTY';
    return `${this.keyPrefix}{${tag}}`;
  }

  /** Get the cache key for a topic's index counter in the same Redis slot. */
  private getCounterKey(topic: string): string {
    return `${this.getCacheKey(topic)}:counter`;
  }

  /**
   * Read the log entries for `topic` whose index is `from` or later.
   *
   * Each hole left by an allocated-but-unpushed index moves later entries one
   * position below their index, so slicing at `from` would skip them. The
   * counter minus the list length is the number of holes; start that many
   * positions earlier and filter by index. When either value is unavailable
   * (a failed read, or a cache whose `get` does not return counters), read
   * the whole log instead.
   *
   * Numbered entries are returned in index order, followed by unnumbered
   * ones, because a non-atomic append can store frames out of order.
   *
   * Sizing the slice from the last entry's index instead would be one read
   * cheaper, but only if list order matched index order. It does not on the
   * non-atomic composed fallback: for a list appended `[0, 1, 4, 2, 3]`, a
   * tail sized from the last index (3) spans two entries and silently loses
   * index 4, where walking back by the hole count reaches it.
   *
   * The hole count is not a complete defence either — it assumes an entry
   * numbered `from` or later sits at position `from` or later, which an
   * out-of-order append can also break for a high enough `from`. Reading from
   * position 0 whenever the cache cannot promise index-ordered appends would
   * close that, at the cost of a whole-log read per resume and per live gap;
   * it needs a capability on `MastraServerCache` to avoid paying that on the
   * atomic caches, which is tracked separately.
   */
  private async readLogFrom(topic: string, from: number): Promise<Event[]> {
    const cacheKey = this.getCacheKey(topic);
    let start = 0;
    if (from > 0) {
      // Length before counter: an append landing between the two reads can
      // only overstate the holes, which starts the slice early, never late.
      // A counter seeded past the indices in the log (an expired log that was
      // recreated) overstates them to the point of reading everything, which
      // is still correct.
      const length = await this.cache.listLength(cacheKey).catch(() => undefined);
      const counter =
        length === undefined ? undefined : await this.cache.get(this.getCounterKey(topic)).catch(() => undefined);
      if (typeof length === 'number' && typeof counter === 'number') {
        start = Math.max(0, from - Math.max(0, counter - length));
      }
    }
    const entries = (await this.cache.listFromTo(cacheKey, start)).map(entry => this.retainedEvent(entry));
    const numbered: Event[] = [];
    const unnumbered: Event[] = [];
    for (const event of entries) {
      if (typeof event.index !== 'number') unnumbered.push(event);
      else if (event.index >= from) numbered.push(event);
    }
    numbered.sort((a, b) => a.index! - b.index!);
    return [...numbered, ...unnumbered];
  }

  private getIndexedLogKey(topic: string): string {
    return `${this.keyPrefix}${topic}:indexed-log:v1`;
  }

  /**
   * Publish an event to a topic.
   * The event is cached with a sequential index before being published to the inner PubSub.
   *
   * Uses atomic increment for index assignment to prevent race conditions
   * when multiple events are published concurrently.
   *
   * `localOnly` events bypass the cache entirely — no list entry, no index, no
   * counter allocation — and are handed straight to the inner PubSub. They are
   * never relayed to other instances, so a shared replay cache can have no
   * reader for them; caching them only grows the store without bound (some
   * payloads, e.g. `workflow.events.v2.*` watch events carrying cumulative step
   * results, are multiple megabytes each). Consumers of `localOnly` topics
   * subscribe live and never replay, and every downstream `index` check is
   * guarded for absence, so dropping the index is safe.
   *
   * Topics rejected by the `shouldCache` option take the exact same path, for
   * callers whose `localOnly` decision is made below this layer.
   */
  async publish(topic: string, event: PublishEvent, options?: { localOnly?: boolean }): Promise<void> {
    // Topics the construction-time policy excludes from caching take the same
    // path as a `localOnly` publish: no retention, no cursor, straight to the
    // inner transport, still delivered live. This runs before the indexed-log
    // branches because such topics are explicitly declared non-replayable.
    if (this.shouldCache?.(topic) === false) {
      await this.inner.publish(topic, event, options);
      return;
    }

    // `localOnly` events are scoped to the publishing instance. Do not cache
    // them: a cached copy would be replayed to later subscribers (including
    // ones on other processes for shared caches), violating the locality
    // contract. Forward straight to the inner transport instead.
    if (options?.localOnly && !this.indexedLog) {
      await this.inner.publish(topic, event, options);
      return;
    }

    if (
      options?.localOnly &&
      this.indexedLog?.indexedLogScope === 'durable' &&
      this.durableLocalOnly === 'passthrough'
    ) {
      await this.inner.publish(topic, event, options);
      return;
    }

    if (options?.localOnly && this.indexedLog?.indexedLogScope === 'durable') {
      throw new Error(
        'CachingPubSub cannot provide durable exact replay for a localOnly event; use a process-scoped indexed cache, a separate topic, or explicitly configure durableLocalOnly passthrough for non-replayable topics',
      );
    }

    if (this.indexedLog && this.indexedLogRetention) {
      const { index: _callerIndex, logGeneration: _callerLogGeneration, ...eventWithoutTransportPosition } = event;
      const identifiedEvent = this.retainedEvent({
        ...eventWithoutTransportPosition,
        id: event.id ?? crypto.randomUUID(),
        createdAt: event.createdAt ?? new Date(),
      });
      // Cursor allocation and retention are one cache operation. Failure is
      // terminal for this publish: emitting live without retaining would make
      // an exact subscriber silently skip an event after restart.
      const retained = await this.indexedLog.appendIndexedLogEntry(
        this.getIndexedLogKey(topic),
        identifiedEvent,
        this.indexedLogRetention,
      );
      const fullEvent = this.retainedEvent({
        ...retained.value,
        index: retained.cursor,
        logGeneration: retained.logGeneration,
      });
      await this.inner.publish(topic, fullEvent, options);
      return;
    }


    // The cache owns the topic cursor. Preserve upstream identity, but never a
    // caller-supplied index that could collide with the atomic counter.
    const { index: _callerIndex, ...eventWithoutIndex } = event;
    const { index: _retainedIndex, ...baseEvent } = this.retainedEvent({
      ...eventWithoutIndex,
      id: event.id ?? crypto.randomUUID(),
      createdAt: event.createdAt ?? new Date(),
    });

    // Cache BEFORE live publish so late-joining observers never miss events.
    // Index allocation and the list append happen in one cache operation so
    // network-backed caches can do it in a single round-trip (issue #22477).
    if (this.extendExistingLogsOnly && !(await this.hasLog(topic))) {
      await this.inner.publish(topic, baseEvent, options);
      return;
    }

    // Cache BEFORE live publish so late-joining observers never miss events,
    // and allocate the index as part of that append so the log stays in index
    // order.
    let index: number | undefined;
    try {
      index = await this.cache.listPushIndexed(
        this.getCacheKey(topic),
        this.getCounterKey(topic),
        toCachedLogFrame(topic, baseEvent),
        cachedLogTtlMs(topic, this.logTtls),
      );
    } catch (error) {
      this.logError(`[CachingPubSub] Failed to cache event for ${topic}`, error);
    }

    // On cache failure leave `index` undefined rather than defaulting to 0:
    // downstream consumers that key off `index` (e.g. replay-from-offset)
    // would otherwise see colliding indices across failed publishes.
    const fullEvent = this.retainedEvent({
      ...baseEvent,
      ...(index !== undefined ? { index } : {}),
    });

    // Always publish to inner PubSub — cache failure must not block live delivery.
    try {
      await this.inner.publish(topic, fullEvent, options);
    } catch (error) {
      if (index !== undefined) {
        let indices = this.undeliveredIndices.get(topic);
        if (!indices) this.undeliveredIndices.set(topic, (indices = new Set()));
        indices.add(index);
      }
      throw error;
    }
  }

  private async hasLog(topic: string): Promise<boolean> {
    try {
      return (await this.cache.listLength(this.getCacheKey(topic))) > 0;
    } catch (error) {
      this.logError(`[CachingPubSub] Failed to read cached log length for ${topic}`, error);
      return false;
    }
  }

  /**
   * Log indices this instance cached for `topic` but failed to publish to the
   * inner transport. Readers exclude them when waiting for the log to reach
   * them: those frames are replayed to late subscribers, but the live
   * subscription will never deliver them.
   *
   * Only the publishing process knows these indices. A reader in another
   * process sharing the cache still waits out its pending-frame deadline for
   * a frame a remote publisher could not send.
   */
  getUndeliveredIndices(topic: string): ReadonlySet<number> {
    return this.undeliveredIndices.get(topic) ?? EMPTY_INDICES;
  }

  /**
   * Subscribe to live events on a topic (no replay).
   */
  async subscribe(topic: string, cb: EventCallback, options?: SubscribeOptions): Promise<void> {
    await this.inner.subscribe(topic, cb, options);
  }

  /**
   * Subscribe to a topic with automatic replay of cached events.
   * Delegates to {@link subscribeFromOffset} with offset 0.
   */
  async subscribeWithReplay(topic: string, cb: EventCallback): Promise<void> {
    return this.subscribeFromOffset(topic, 0, cb);
  }

  /**
   * Subscribe to a topic with replay starting from a specific index.
   * More efficient than full replay when the client knows their last position.
   *
   * With `indexedReplay` the subscription is exact and fails closed (see
   * `subscribeFromExactOffset`); otherwise it keeps one cursor and backfills
   * gaps from the cached log (see `subscribeFromBestEffortOffset`).
   *
   * @param topic - The topic to subscribe to
   * @param offset - Start replaying from this index (0-based)
   * @param cb - Callback invoked for each event
   */
  async subscribeFromOffset(
    topic: string,
    offset: number,
    cb: EventCallback,
    options?: IndexedReplaySubscribeOptions,
  ): Promise<void> {
    if (this.indexedLog && this.indexedLogRetention) {
      return this.subscribeFromExactOffset(topic, offset, cb, options);
    }
    return this.subscribeFromBestEffortOffset(topic, offset, cb);
  }

  /**
   * Best-effort replay (no `indexedReplay`), upstream #27352:
   *
   * The subscriber keeps one cursor, `next`, and every frame it receives is
   * reconciled against it:
   * - `index < next` — already delivered (transport replay, retry, or a
   *   duplicate) → dropped.
   * - `index === next` — the next frame in the log → delivered.
   * - `index > next` — frames arrived out of order. Because a frame is appended
   *   to the log before it is published, the missing frames are already in the
   *   log, so they are read back in order and delivered before this one. That
   *   holds even when the transport replays nothing at all.
   *
   * One exception to the first rule: a frame numbered `0` whose counter shows
   * the log restarted. That means the retained log expired or was cleared and
   * a new run segment began numbering at 0; the cursor resyncs and the frame is
   * delivered, instead of silently dropping the whole new segment. Nack
   * redeliveries (`deliveryAttempt > 1`) also bypass reconciliation, since a
   * retry of an already-cursor-advanced frame still has to reach the consumer.
   *
   * When the log no longer holds the missing range (no shared cache, or the
   * TTL lapsed) there is nothing to replay; the cursor resynchronises to the
   * frame in hand so live delivery continues.
   *
   * @param topic - The topic to subscribe to
   * @param offset - Start replaying from this index (0-based)
   * @param cb - Callback invoked for each event
   */
  private async subscribeFromBestEffortOffset(topic: string, offset: number, cb: EventCallback): Promise<void> {
    const cacheKey = this.getCacheKey(topic);

    let next = offset;
    // The id the log stored for its frame 0 when this subscriber attached. With
    // an offset past the log's end, the cursor sits above the counter, so the
    // counter cannot tell the transport's retained frame 0 from the first frame
    // of a new segment; a new segment writes a new entry 0 with a different id.
    const readFirstId = async () => ((await this.cache.listFromTo(cacheKey, 0, 0)) as Event[])[0]?.id;
    const logLength = offset > 0 ? await this.cache.get(this.getCounterKey(topic)).catch(() => undefined) : undefined;
    // When the attach-time id read fails on an existing log, the counter
    // fallback must compare against the log's end, not a cursor past it, or the
    // intact log's retained frame 0 reads as a restart.
    let attachLogEnd: number | undefined;
    let firstId =
      typeof logLength === 'number'
        ? await readFirstId().catch(() => {
            attachLogEnd = logLength;
            return undefined;
          })
        : undefined;
    let closed = false;
    let warnedUnnumbered = false;
    // Set only while a backfill (or the initial history read) is in flight.
    // Frames delivered meanwhile must wait, or the cursor could advance past a
    // frame that has not been handed to the consumer yet. In the common case
    // (a frame that is next) delivery stays synchronous.
    let pending: Promise<void> | null = null;
    let deferred = false;
    // True until the transport's `subscribe()` resolves (retained replay window).
    let attaching = true;

    const emit = (event: Event, ack?: () => Promise<void>, nack?: () => Promise<void>) => {
      if (typeof event.index === 'number') {
        next = event.index + 1;
      }
      return cb(event, ack, nack);
    };

    /** Deliver everything the log holds between the cursor and `target`. */
    const backfill = async (target: number) => {
      if (target <= next) return;
      const entries = await this.readLogFrom(topic, next);
      for (const entry of entries) {
        if (closed) return;
        const seq = entry.index;
        if (typeof seq !== 'number' || seq < next) continue;
        if (seq >= target) return;
        await emit(entry);
      }
    };

    const reconcile = (event: Event, ack?: () => Promise<void>, nack?: () => Promise<void>): void | Promise<void> => {
      // A nack-redelivery carries the same index but `deliveryAttempt > 1`;
      // the consumer must see it again to retry processing.
      if (event.deliveryAttempt !== undefined && event.deliveryAttempt > 1) {
        return cb(event, ack, nack);
      }

      const seq = event.index;
      if (typeof seq !== 'number') {
        // No numbering (the frame failed to cache, or the publisher has no
        // shared log): live-only delivery.
        if (offset > 0 && !warnedUnnumbered) {
          warnedUnnumbered = true;
          this.logWarn(
            `[CachingPubSub] Frames on ${topic} are not numbered, so resuming from offset ${offset} cannot ` +
              `replay or skip them by position. Either the publisher failed to append them to the server cache ` +
              `(check for cache errors), or it does not share a server cache with this process (configure one ` +
              `shared by every process, for example RedisServerCache).`,
          );
        }
        return cb(event, ack, nack);
      }

      // Already delivered (a retained transport copy of a frame the log
      // provided). Acknowledge it so it does not stay pending on the backend.
      if (seq < next) {
        // Only index 0 is worth checking. A continuous log cannot re-deliver
        // frame 0 from below the cursor, so seeing it means the log this
        // subscriber was reading is gone: it expired (or was cleared) and the
        // run resumed on a new one, restarting numbering at 0. Dropping it
        // would swallow every frame of the new segment, since all of their
        // indices sit below the stale cursor.
        //
        // Any other below-cursor index is ambiguous and is dropped. A log
        // reseeded *below* this cursor — possible when the cache's clock moves
        // backwards — therefore goes unnoticed, and the subscriber misses the
        // new segment until it reattaches. Widening the check to every index
        // is not a gate change: the counter comparison below only holds while
        // the cursor is log-derived, and a cursor that adopted a transport
        // index above the log's counter would read every legitimate duplicate
        // as a restart. Detecting it needs frame 0's id captured for every
        // subscriber, or cursor provenance tracked, both out of scope here.
        if (seq !== 0) return ack?.();

        // A clock-seeded cache usually renumbers *above* the cursor — a
        // recreated counter is seeded past the indices it issued before (see
        // MastraServerCache.listPushIndexed) — so its restarts normally land
        // on the `seq > next` gap path instead. This path covers logs written
        // by older cores and caches that number densely (Convex), plus a log
        // recreated inside the clock's resolution.
        //
        // Confirm by frame 0's id when one was captured on attach; otherwise by
        // the counter, which restarts with the log and so cannot sit below the
        // cursor in a continuous log.
        deferred = true;
        return (async () => {
          // A cache read failure must not turn a duplicate into a nack loop;
          // fall through to the drop path in that case.
          const allocated = await this.cache.get(this.getCounterKey(topic)).catch(() => undefined);
          // A failed id read is unknown, not unchanged: fall back to the
          // counter, which risks re-sending frames rather than losing them.
          let compareIds = firstId !== undefined;
          let currentFirstId: string | undefined;
          if (compareIds) {
            try {
              currentFirstId = await readFirstId();
            } catch {
              compareIds = false;
            }
          }
          if (closed) return ack?.();

          const restarted = compareIds
            ? currentFirstId !== undefined && currentFirstId !== firstId
            : typeof allocated === 'number' && allocated < Math.min(next, attachLogEnd ?? next);
          if (restarted) {
            attachLogEnd = undefined;
            firstId = compareIds ? currentFirstId : await readFirstId().catch(() => undefined);
            this.logWarn(
              `[CachingPubSub] Log for ${topic} restarted at 0 while the subscriber cursor was at ${next}; ` +
                `the retained log expired or was cleared. Resyncing from the start of the new segment.`,
            );
            // The frame in hand may be a delayed copy of the old log's frame 0,
            // so deliver the new segment from the log rather than from it.
            next = 0;
            await backfill(Number.POSITIVE_INFINITY);
            if (closed) return ack?.();
            if (next > 0) return ack?.();
            await emit(event, ack, nack);
            return;
          }

          // A late copy of this log's real first frame: nothing to resync.
          await ack?.();
        })();
      }

      if (seq > next) {
        // Frames arrived out of order. The log already holds the missing ones,
        // so this has to wait for them; queue later frames behind it.
        deferred = true;
        return (async () => {
          await backfill(seq);
          if (closed) return;
          if (seq < next) {
            // The log supplied this frame; the transport copy is a duplicate.
            await ack?.();
            return;
          }
          // Nothing left in the log for the gap; resume from this frame.
          next = seq;
          await emit(event, ack, nack);
        })();
      }

      return emit(event, ack, nack);
    };

    const failDelivery = async (error: unknown, nack?: () => Promise<void>) => {
      this.logError(`[CachingPubSub] Subscriber failed for ${topic}`, error);
      await nack?.().catch(() => {});
    };

    /**
     * Track a delivery chain so later frames queue behind it.
     *
     * The clear has to be conditional: a newer chain may already have replaced
     * `pending`, and nulling it then would let the next frame reconcile
     * concurrently with the in-flight one (two backfills racing on the same
     * range, delivering the gap twice or out of order).
     */
    const track = (run: Promise<void>, nack?: () => Promise<void>) => {
      const tracked = run.catch(error => failDelivery(error, nack));
      pending = tracked;
      void tracked.then(() => {
        if (pending === tracked) pending = null;
      });
      return tracked;
    };

    const wrappedCb: EventCallback = (event, ack, nack) => {
      if (closed) {
        // Nobody will process this delivery; acknowledge so it is not stranded.
        return ack?.();
      }

      if (pending) {
        return track(
          pending.then(() => reconcile(event, ack, nack)),
          nack,
        );
      }

      deferred = false;
      const result = reconcile(event, ack, nack);
      // While attaching, a direct delivery the transport did not await must
      // also finish before the history read starts delivering later frames.
      if (!deferred && !(attaching && result instanceof Promise)) return result;

      // A gap triggered a backfill: hold later frames until it completes.
      return track(result as Promise<void>, nack);
    };

    this.callbackMap.set(cb, wrappedCb);
    try {
      // Subscribe before reading history so no frame is missed. Live frames
      // arriving during the read queue behind it.
      await this.inner.subscribe(topic, wrappedCb);
      attaching = false;

      // A transport that replays retained frames without awaiting the callback
      // can start a delivery chain (a backfill) before `subscribe()` resolves.
      // Read history only after that chain settles, so the two never deliver
      // at the same time.
      const inFlight = pending;
      let releaseHistory!: () => void;
      const historyGate = new Promise<void>(resolve => {
        releaseHistory = resolve;
      });
      pending = historyGate;
      try {
        await inFlight;
        const entries = await this.readLogFrom(topic, next);
        for (const entry of entries) {
          if (closed) return;
          const seq = entry.index;
          if (typeof seq !== 'number' || seq < next) continue;
          await emit(entry);
        }
      } finally {
        // Only release our own gate: a live frame that arrived during the read
        // may already have queued behind it and replaced `pending`.
        if (pending === historyGate) pending = null;
        releaseHistory();
      }
    } catch (error) {
      // Rollback so the callback isn't stranded on the inner transport.
      closed = true;
      this.callbackMap.delete(cb);
      await this.inner.unsubscribe(topic, wrappedCb).catch(() => {});
      throw error;
    }
  }

  private async subscribeFromExactOffset(
    topic: string,
    offset: number,
    cb: EventCallback,
    options?: IndexedReplaySubscribeOptions,
  ): Promise<void> {
    type PendingDelivery = {
      event: Event;
      ack?: Parameters<EventCallback>[1];
      nack?: Parameters<EventCallback>[2];
    };

    let bootstrapping = true;
    let nextCursor = offset;
    let expectedLogGeneration = options?.logGeneration;
    let terminalError: Error | undefined;
    let terminalQueued = false;
    let deliveryChain = Promise.resolve();
    const pending = new Map<number, PendingDelivery[]>();

    const rangeFor = async (afterCursor: number) => {
      const result = await this.indexedLog!.readIndexedLogEntries<Event>(
        this.getIndexedLogKey(topic),
        afterCursor,
        this.indexedLogRetention!,
      );
      const capability = this.indexedReplay!;
      const range: IndexedReplayRange = {
        ...capability,
        logGeneration: result.logGeneration,
        firstCursor: result.firstCursor,
        nextCursor: result.nextCursor,
      };
      return { result, range };
    };

    const rejectUnavailableCursor = (range: IndexedReplayRange) => {
      if (expectedLogGeneration === undefined) {
        // Even a caller that starts from the current head must remain bound to
        // that retained-log generation. Otherwise a quiet topic could expire,
        // restart at cursor zero, and have its new events mistaken for old
        // duplicates by this still-live subscription.
        expectedLogGeneration = range.logGeneration;
      } else if (expectedLogGeneration !== range.logGeneration) {
        throw new IndexedReplayCursorError('generation-mismatch', nextCursor, range, expectedLogGeneration);
      }
      if (nextCursor < range.firstCursor) {
        throw new IndexedReplayCursorError('cursor-too-old', nextCursor, range);
      }
      if (nextCursor > range.nextCursor) {
        throw new IndexedReplayCursorError('cursor-ahead', nextCursor, range);
      }
    };

    const acknowledgeCommitted = async () => {
      for (const [cursor, deliveries] of pending) {
        if (cursor >= nextCursor) continue;
        pending.delete(cursor);
        await Promise.all(deliveries.map(delivery => delivery.ack?.()));
      }
    };

    const deliverCanonical = async (canonical: Event, deliveries: PendingDelivery[]) => {
      const mismatched = deliveries.find(delivery => delivery.event.id !== canonical.id);
      if (mismatched) {
        await mismatched.nack?.();
        throw new IndexedReplayIntegrityError(
          'identity-mismatch',
          `Indexed replay identity mismatch at cursor ${canonical.index}: retained ${canonical.id}, live ${mismatched.event.id}`,
        );
      }

      const selected = deliveries.shift();
      let outcome: 'ack' | 'nack' | undefined;
      const ack = selected?.ack
        ? async () => {
            await selected.ack!();
            outcome = 'ack';
          }
        : undefined;
      const nack = selected?.nack
        ? async () => {
            await selected.nack!();
            outcome = 'nack';
          }
        : undefined;
      const deliveredEvent = selected?.event.deliveryAttempt
        ? { ...canonical, deliveryAttempt: selected.event.deliveryAttempt }
        : canonical;

      await cb(deliveredEvent, ack, nack);
      if (outcome === 'nack') {
        throw new Error(`Indexed replay delivery at cursor ${canonical.index} was negatively acknowledged`);
      }
      if (selected && (selected.ack || selected.nack) && outcome !== 'ack') {
        throw new Error(`Indexed replay delivery at cursor ${canonical.index} completed without acknowledgement`);
      }

      await Promise.all(deliveries.map(delivery => delivery.ack?.()));
    };

    const drainRetained = async () => {
      if (terminalError) throw terminalError;
      // One drain catches up to one fixed retained head. Newer publishes are
      // buffered by the live subscription and schedule a later drain, so a
      // continuously written topic cannot keep bootstrap open forever.
      let targetNextCursor: number | undefined;
      while (true) {
        const { result, range } = await rangeFor(nextCursor - 1);
        rejectUnavailableCursor(range);
        targetNextCursor ??= range.nextCursor;

        const entries = [...result.entries]
          .filter(entry => entry.cursor < targetNextCursor!)
          .sort((left, right) => left.cursor - right.cursor);
        const cursorBeforePage = nextCursor;
        for (const entry of entries) {
          if (entry.cursor < nextCursor) continue;
          if (entry.cursor !== nextCursor) {
            throw new IndexedReplayIntegrityError(
              'cursor-gap',
              `Indexed replay log has a cursor gap: expected ${nextCursor}, received ${entry.cursor}`,
            );
          }

          const canonical = this.retainedEvent({
            ...entry.value,
            index: entry.cursor,
            logGeneration: range.logGeneration,
          });
          const deliveries = pending.get(entry.cursor) ?? [];
          pending.delete(entry.cursor);
          try {
            await deliverCanonical(canonical, deliveries);
          } catch (error) {
            if (deliveries.length > 0) pending.set(entry.cursor, deliveries);
            throw error;
          }
          nextCursor += 1;
          await acknowledgeCommitted();
        }

        // Live duplicates can arrive after their retained counterpart commits.
        // Validate the generation above before acknowledging them: a lower
        // cursor from a recreated log is not an old duplicate.
        await acknowledgeCommitted();

        // A backend may page retained reads to stay under transaction limits.
        // The fixed target is the first page's full log head, not merely the
        // end of that page.
        if (nextCursor < targetNextCursor) {
          if (nextCursor === cursorBeforePage) {
            throw new IndexedReplayIntegrityError(
              'cursor-gap',
              `Indexed replay log did not return retained cursor ${nextCursor} before head ${targetNextCursor}`,
            );
          }
          continue;
        }

        const lowestPending = Math.min(...pending.keys());
        if (!Number.isFinite(lowestPending) || lowestPending < nextCursor) return;

        // During initial bootstrap, the mandatory post-bootstrap drain below
        // owns live events that arrived beyond the captured head.
        if (bootstrapping) return;

        // A live publish can append while this drain is awaiting the previous
        // callback. Re-read before declaring the live cursor absent: the range
        // above is a valid but stale snapshot from before that append.
        const { range: refreshedRange } = await rangeFor(nextCursor - 1);
        rejectUnavailableCursor(refreshedRange);
        if (refreshedRange.nextCursor > nextCursor) {
          // Catch up only far enough to reconcile the lowest live delivery;
          // do not chase an independently moving retained head.
          targetNextCursor = Math.min(refreshedRange.nextCursor, lowestPending + 1);
          if (targetNextCursor > nextCursor) continue;
        }

        throw new IndexedReplayIntegrityError(
          'live-event-not-retained',
          `Live indexed event ${lowestPending} is absent from retained history at cursor ${nextCursor}`,
        );
      }
    };

    const isTerminalReplayError = (error: unknown): error is Error =>
      error instanceof IndexedReplayCursorError || error instanceof IndexedReplayIntegrityError;

    let wrappedCb: EventCallback;
    const reportTerminalError = async (error: Error) => {
      if (terminalError) return;
      terminalError = error;
      try {
        // A generation or integrity fence cannot recover within this
        // subscription. Stop broker delivery before notifying the observer so
        // a slow onError handler cannot leave a poison record redelivering.
        await this.inner.unsubscribe(topic, wrappedCb);
      } catch (unsubscribeError) {
        this.logError(
          `[CachingPubSub] Failed to stop terminal indexed replay subscription for ${topic}`,
          unsubscribeError,
        );
      }
      // The subscription is stopped. Remove its public drain handles before
      // invoking onError so an observer may safely call flush()/unwatch()
      // without waiting on the delivery chain that is currently awaiting it.
      this.callbackMap.delete(cb);
      this.subscriptionDrains.delete(cb);
      try {
        await options?.onError?.(error);
      } catch (observerError) {
        this.logError(`[CachingPubSub] Indexed replay error observer failed for ${topic}`, observerError);
      }
    };

    const enqueueDrain = (reportActiveFailure = false) => {
      const delivery = deliveryChain.then(drainRetained);
      const reportedDelivery = reportActiveFailure
        ? delivery.catch(async error => {
            if (isTerminalReplayError(error)) {
              await reportTerminalError(error);
            }
            throw error;
          })
        : delivery;
      // Flush/unsubscribe must wait through terminal broker teardown and the
      // onError observer, not merely the raw retained read.
      deliveryChain = reportedDelivery.catch(() => {});
      return reportedDelivery;
    };

    wrappedCb = (event, ack, nack) => {
      if (terminalError || terminalQueued) {
        const terminalDrain = deliveryChain;
        const failure = async () => {
          await nack?.();
          await terminalDrain;
          throw terminalError ?? new Error(`Indexed replay subscription for ${topic} is stopping`);
        };
        return failure();
      }
      if (!Number.isSafeInteger(event.index) || event.index! < 0) {
        terminalQueued = true;
        const error = new IndexedReplayIntegrityError(
          'invalid-live-cursor',
          `Exact indexed replay received an event without a valid cursor: ${event.id}`,
        );
        const negativeAck = Promise.resolve().then(() => nack?.());
        const failure = deliveryChain.then(async () => {
          await negativeAck;
          await reportTerminalError(error);
          throw error;
        });
        deliveryChain = failure.catch(() => {});
        return failure;
      }

      const deliveries = pending.get(event.index!) ?? [];
      deliveries.push({ event, ack, nack });
      pending.set(event.index!, deliveries);
      if (bootstrapping) return;
      return enqueueDrain(true);
    };

    this.callbackMap.set(cb, wrappedCb);
    this.subscriptionDrains.set(cb, () => deliveryChain);

    try {
      await this.inner.subscribe(topic, wrappedCb);
      await drainRetained();
      bootstrapping = false;
      if (pending.size > 0) await enqueueDrain();
    } catch (error) {
      this.callbackMap.delete(cb);
      this.subscriptionDrains.delete(cb);
      await this.inner.unsubscribe(topic, wrappedCb).catch(() => {});
      throw error;
    }
  }

  /**
   * Unsubscribe from a topic.
   */
  async unsubscribe(topic: string, cb: EventCallback): Promise<void> {
    const wrappedCb = this.callbackMap.get(cb) ?? cb;
    const drain = this.subscriptionDrains.get(cb);
    this.callbackMap.delete(cb);
    this.subscriptionDrains.delete(cb);
    await this.inner.unsubscribe(topic, wrappedCb);
    await drain?.();
  }

  /**
   * Get historical events for a topic from cache.
   */
  async getHistory(topic: string, offset: number = 0): Promise<Event[]> {
    if (this.indexedLog && this.indexedLogRetention) {
      const history: Event[] = [];
      let afterCursor = offset - 1;
      let logGeneration: string | undefined;
      let firstPage = true;
      let targetNextCursor: number | undefined;

      while (true) {
        const result = await this.indexedLog.readIndexedLogEntries<Event>(
          this.getIndexedLogKey(topic),
          afterCursor,
          this.indexedLogRetention,
        );
        const range: IndexedReplayRange = {
          ...this.indexedReplay!,
          logGeneration: result.logGeneration,
          firstCursor: result.firstCursor,
          nextCursor: result.nextCursor,
        };
        if (logGeneration !== undefined && logGeneration !== result.logGeneration) {
          throw new IndexedReplayCursorError('generation-mismatch', afterCursor + 1, range, logGeneration);
        }
        logGeneration ??= result.logGeneration;
        targetNextCursor ??= result.nextCursor;

        // Historical reads are best effort at their initial offset, matching
        // the legacy behavior of returning the retained suffix. Once paging
        // starts, however, retention must not skip a page under this reader.
        if (afterCursor < result.firstCursor - 1) {
          if (!firstPage) throw new IndexedReplayCursorError('cursor-too-old', afterCursor + 1, range);
          afterCursor = result.firstCursor - 1;
        }
        firstPage = false;

        const entries = [...result.entries]
          .filter(entry => entry.cursor > afterCursor && entry.cursor < targetNextCursor!)
          .sort((left, right) => left.cursor - right.cursor);
        for (const entry of entries) {
          if (entry.cursor !== afterCursor + 1) {
            throw new IndexedReplayIntegrityError(
              'cursor-gap',
              `Indexed replay log has a cursor gap: expected ${afterCursor + 1}, received ${entry.cursor}`,
            );
          }
          history.push(
            this.retainedEvent({
              ...entry.value,
              index: entry.cursor,
              logGeneration: result.logGeneration,
            }),
          );
          afterCursor = entry.cursor;
        }

        if (afterCursor + 1 >= targetNextCursor) return history;
        if (entries.length === 0) {
          throw new IndexedReplayIntegrityError(
            'cursor-gap',
            `Indexed replay log did not return retained cursor ${afterCursor + 1} before head ${targetNextCursor}`,
          );
        }
      }
    }
    return this.readLogFrom(topic, offset);
  }

  override async getIndexedReplayRange(topic: string): Promise<IndexedReplayRange | undefined> {
    if (!this.indexedLog || !this.indexedLogRetention || !this.indexedReplay) return undefined;
    const result = await this.indexedLog.readIndexedLogEntries<Event>(
      this.getIndexedLogKey(topic),
      Number.MAX_SAFE_INTEGER,
      this.indexedLogRetention,
    );
    return {
      ...this.indexedReplay,
      logGeneration: result.logGeneration,
      firstCursor: result.firstCursor,
      nextCursor: result.nextCursor,
    };
  }

  /**
   * Flush any pending operations on the inner PubSub.
   */
  async flush(): Promise<void> {
    while (true) {
      await this.inner.flush();
      const before = new Map([...this.subscriptionDrains].map(([callback, drain]) => [callback, drain()]));
      await Promise.all(before.values());

      // A callback can nack while the first inner flush is already complete.
      // Give the broker a second chance to materialize that redelivery, then
      // compare the exact subscription-chain promises to find a stable point.
      await this.inner.flush();
      const after = new Map([...this.subscriptionDrains].map(([callback, drain]) => [callback, drain()]));
      if (before.size === after.size && [...before].every(([callback, delivery]) => after.get(callback) === delivery)) {
        return;
      }
    }
  }

  /**
   * Expose the inner's {@link LeaseProvider} when it has one, otherwise
   * `undefined`. Leasing is a capability of the underlying backend
   * (e.g. Redis), not of the caching decorator itself — so rather than
   * unconditionally declaring lease methods (which would make
   * {@link isLeaseProvider} report `true` even when the inner can't
   * coordinate a lock), we surface the inner's capability directly. The
   * signals runtime unwraps this so wrapping with caching preserves real
   * distributed lease semantics without faking them.
   */
  getLeaseProvider(): LeaseProvider | undefined {
    return isLeaseProvider(this.inner) ? this.inner : undefined;
  }

  /**
   * Clear cached events for a specific topic (and the index counter), and
   * forward the clear to the inner transport.
   *
   * Call this when a stream completes to free memory. The forward matters for
   * persistent inner transports (e.g. Redis Streams): without it, wrapping a
   * pubsub in `CachingPubSub` silently turns `clearTopic` into a cache-only
   * no-op and the inner stream leaks forever.
   */
  override async clearTopicOrThrow(topic: string): Promise<void> {
    const cacheKey = this.getCacheKey(topic);
    const counterKey = this.getCounterKey(topic);
    await Promise.all([
      this.cache.delete(cacheKey),
      this.cache.delete(counterKey),
      this.indexedLog?.deleteIndexedLog(this.getIndexedLogKey(topic)),
      this.inner.clearTopicOrThrow(topic),
    ]);
  }

  override async clearTopic(topic: string): Promise<void> {
    this.undeliveredIndices.delete(topic);
    try {
      await this.clearTopicOrThrow(topic);
    } catch (error) {
      // Honor the base-class contract: clearTopic is best-effort and callers
      // invoke it fire-and-forget, so a cache failure must not become an
      // unhandled rejection. A failed delete means retained state may leak
      // until the transport-level TTL backstop, so make it visible.
      this.logError(`[CachingPubSub] Failed to clear topic ${topic}`, error);
    }
  }

  /** Forward run trims to the inner transport; the per-process cache is left to its own bounds. */
  override async trimTopic(
    topic: string,
    options: { runId: string; producedBefore?: number; retainTerminalEvents?: boolean },
  ): Promise<void> {
    try {
      await this.inner.trimTopic(topic, options);
    } catch (error) {
      this.logError(`[CachingPubSub] Failed to trim topic ${topic}`, error);
    }
  }

  /**
   * Get the inner PubSub instance.
   * Useful for accessing implementation-specific methods like close().
   */
  getInner(): PubSub {
    return this.inner;
  }

  /** The cache holding this bus's retained frames. */
  getCache(): MastraServerCache {
    return this.cache;
  }
}

/**
 * Factory function to wrap a PubSub with caching capabilities.
 *
 * @example
 * ```typescript
 * import { withCaching, EventEmitterPubSub } from '@mastra/core/events';
 * import { InMemoryServerCache } from '@mastra/core/cache';
 *
 * const cache = new InMemoryServerCache();
 * const pubsub = withCaching(new EventEmitterPubSub(), cache);
 * ```
 */
export function withCaching(pubsub: PubSub, cache: MastraServerCache, options?: CachingPubSubOptions): CachingPubSub {
  return new CachingPubSub(pubsub, cache, options);
}
