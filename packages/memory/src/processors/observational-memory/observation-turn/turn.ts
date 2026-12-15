import type { MessageList } from '@mastra/core/agent';
import type { MemoryRunState } from '@mastra/core/memory';
import type { ObservabilityContext } from '@mastra/core/observability';
import type { ProcessorContext, ProcessorStreamWriter } from '@mastra/core/processors';
import type { RequestContext } from '@mastra/core/request-context';
import type { ObservationalMemoryRecord, ObservationalMemorySourceWriteGuard } from '@mastra/core/storage';

import { omDebug } from '../debug';
import { getObservableMessages } from '../message-utils';
import type { ObservationalMemory } from '../observational-memory';
import type { MemoryContextProvider } from '../processor';
import { relaxTurnSourceWriteGuard } from '../source-write-guard';
import type { ObservationModelContext } from '../types';

import { loadMemoryContextMessages } from './load-memory-context';
import { selectSafeBufferPrefix } from './safe-buffer-prefix';
import { ObservationStep } from './step';
import type { ObservationTurnHooks, TurnContext, TurnResult } from './types';

/**
 * Represents a single turn in the agent conversation — one user message → agent response cycle.
 *
 * The turn manages record caching, context loading, and step lifecycle.
 * Create via `om.beginTurn(...)`, then call `start()` to load context,
 * `step(n)` to create steps, and `end()` to finalize.
 *
 * @example
 * ```ts
 * const turn = om.beginTurn({ threadId, resourceId, messageList });
 * await turn.start(memory);
 *
 * const step0 = turn.step(0);
 * const ctx = await step0.prepare();
 * // ... agent generates ...
 *
 * const step1 = turn.step(1);  // finalizes step 0
 * const ctx1 = await step1.prepare();
 * // ... agent generates ...
 *
 * await turn.end();  // finalizes last step, cleanup
 * ```
 */
export class ObservationTurn {
  private _record?: ObservationalMemoryRecord;
  private _context?: TurnContext;
  private _currentStep?: ObservationStep;
  private _started = false;
  private _ended = false;
  /** Source-write fence captured at turn start; never replaced by refreshRecord(). */
  private _sourceWriteGuard?: ObservationalMemorySourceWriteGuard;

  /** Generation count at turn start — used to detect if reflection happened during the turn. */
  private _generationCountAtStart = -1;

  /**
   * Fingerprints of the non-marker parts each message had when a step last drained it. A message
   * is unread step output only if it gained a part the model has not seen — including a tool result
   * merged in place into an existing tool-invocation part — not when it only gained OM markers.
   * @internal
   */
  drainedPartKeys = new Map<string, Set<string>>();

  /** Memory context provider — set via start(). Used by steps for beforeBuffer persistence. */
  memory?: MemoryContextProvider;

  /** Optional stream writer for emitting markers. */
  writer?: ProcessorStreamWriter;

  /** Optional request context for observation calls. */
  requestContext?: RequestContext;

  /** Optional observability context for nested OM spans. */
  observabilityContext?: ObservabilityContext;

  /**
   * The run's abort signal. Updated by the processor before prepare(). Step-time sync observation
   * passes it to the Observer so a caller abort cancels the call and stays fatal (fork, PF-7205).
   */
  abortSignal?: AbortSignal;

  /** Optional agent that owns this processor turn. */
  agent?: ProcessorContext['agent'];

  /** Optional signal sender for processor-originated notifications. */
  sendSignal?: (
    signal: Parameters<NonNullable<ProcessorContext['sendSignal']>>[0],
  ) => ReturnType<NonNullable<ProcessorContext['sendSignal']>>;

  /** Optional state signal sender for processor-originated snapshots. */
  sendStateSignal?: ProcessorContext['sendStateSignal'];

  /** Current actor model for this step. Updated by the processor before prepare(). */
  actorModelContext?: ObservationModelContext;

  /** The active assistant response message ID for this step. Updated by the processor before prepare(). */
  responseMessageId?: string;

  /** Processor-provided hooks for turn/step lifecycle integration. */
  readonly hooks: ObservationTurnHooks;

  constructor(opts: {
    om: ObservationalMemory;
    threadId: string;
    resourceId?: string;
    messageList: MessageList;
    agent?: ProcessorContext['agent'];
    sendSignal?: ProcessorContext['sendSignal'];
    sendStateSignal?: ProcessorContext['sendStateSignal'];
    requestContext?: RequestContext;
    observabilityContext?: ObservabilityContext;
    hooks?: ObservationTurnHooks;
  }) {
    this.om = opts.om;
    this.threadId = opts.threadId;
    this.resourceId = opts.resourceId;
    this.messageList = opts.messageList;
    this.agent = opts.agent;
    this.sendSignal = opts.sendSignal;
    this.sendStateSignal = opts.sendStateSignal;
    this.requestContext = opts.requestContext;
    this.observabilityContext = opts.observabilityContext;
    this.hooks = opts.hooks ?? {};
  }

  readonly om: ObservationalMemory;
  readonly threadId: string;
  readonly resourceId: string | undefined;
  readonly messageList: MessageList;

  /** The current cached record. Refreshed after mutations (activate/observe/reflect). */
  get record(): ObservationalMemoryRecord {
    if (!this._record) throw new Error('Turn not started — call start() first');
    return this._record;
  }

  /** Captured source-write fence for this execution. */
  get sourceWriteGuard(): ObservationalMemorySourceWriteGuard | undefined {
    if (!this._sourceWriteGuard) return undefined;
    if (this._sourceWriteGuard.requireUnobserved === true) {
      const listGuard = this.om.getObservationalMemorySourceWriteGuardFromMessageList(this.messageList);
      if (
        listGuard &&
        listGuard.recordId === this._sourceWriteGuard.recordId &&
        listGuard.threadId === this._sourceWriteGuard.threadId &&
        listGuard.resourceId === this._sourceWriteGuard.resourceId &&
        listGuard.requireUnobserved !== true
      ) {
        this._sourceWriteGuard = {
          recordId: this._sourceWriteGuard.recordId,
          threadId: this._sourceWriteGuard.threadId,
          resourceId: this._sourceWriteGuard.resourceId,
        };
      }
    }
    return this._sourceWriteGuard;
  }

  /** The context loaded during start(). */
  get context(): TurnContext {
    if (!this._context) throw new Error('Turn not started — call start() first');
    return this._context;
  }

  /** Whether the turn has been ended and can no longer accept steps. */
  get ended(): boolean {
    return this._ended;
  }

  /** The current step, if one exists. */
  get currentStep(): ObservationStep | undefined {
    return this._currentStep;
  }

  addHooks(hooks?: ObservationTurnHooks): void {
    if (!hooks) return;
    Object.assign(this.hooks, hooks);
  }

  /**
   * Load context and cache the record. Call once at the start of the turn.
   *
   * If a MemoryContextProvider is passed, loads historical messages and adds
   * them to the MessageList. Without a provider, only fetches/caches the record.
   */
  async start(memory?: MemoryContextProvider, runState?: MemoryRunState): Promise<TurnContext> {
    if (this._started) throw new Error('Turn already started');
    this._started = true;

    const capturedSourceWriteGuard = this.om.getObservationalMemorySourceWriteGuardFromMessageList(this.messageList);
    if (this.om.sourceWriteFencing === 'required') {
      this.om.assertObservationalMemorySourceWriteGuard(capturedSourceWriteGuard);
    }
    this._sourceWriteGuard = capturedSourceWriteGuard;
    this._record = await this.om.getOrCreateRecord(this.threadId, this.resourceId, this._sourceWriteGuard);
    runState?.set(`observational-memory:record:${this.threadId}:${this.resourceId ?? ''}`, this._record);
    this._generationCountAtStart = this._record.generationCount;
    this.memory = memory;

    if (memory) {
      const ctx = await loadMemoryContextMessages({
        memory,
        messageList: this.messageList,
        threadId: this.threadId,
        resourceId: this.resourceId,
        runState,
        observationalMemorySourceWriteGuard: this._sourceWriteGuard,
      });

      this._context = {
        messages: ctx.messages,
        systemMessage: ctx.systemMessage,
        continuation: ctx.continuationMessage,
        otherThreadsContext: ctx.otherThreadsContext,
        record: this._record,
      };
    } else {
      this._context = {
        messages: [],
        systemMessage: undefined,
        continuation: undefined,
        otherThreadsContext: undefined,
        record: this._record,
      };
    }

    return this._context;
  }

  /** Replace the cached turn record with a specific instance. */
  setRecord(record: ObservationalMemoryRecord): void {
    this._record = record;
    if (this._context) {
      this._context.record = record;
    }
  }

  /** Patch the cached turn record with merged fields. */
  patchRecord(patch: Partial<ObservationalMemoryRecord>): void {
    this.setRecord({ ...this.record, ...patch });
  }

  /**
   * Create a step handle. If a previous step exists, it is finalized
   * (its output messages will be saved at the start of the new step's prepare()).
   */
  step(stepNumber: number): ObservationStep {
    if (!this._started) throw new Error('Turn not started — call start() first');
    if (this._ended) throw new Error('Turn already ended');

    this._currentStep = new ObservationStep(this, stepNumber);
    return this._currentStep;
  }

  /**
   * Finalize the turn: save any remaining messages and return the current cached record.
   *
   * When async observation buffering is enabled and there are unobserved messages,
   * a background buffer operation is kicked off so that observations are computed
   * proactively while the agent is idle, rather than waiting for the next turn.
   * The returned record does not wait for that background buffering pass to finish.
   *
   * Rejects when synchronous end-of-turn observation fails under the configured failure policy
   * (any failure under `abort`; non-model failures such as storage or cancellation under `continue`).
   * Unsaved messages are persisted first. The turn stays sealed after a rejection, so do not call
   * `end()` again; start a new turn instead.
   *
   * Pass `skipObservation: true` to only save messages, with no end-of-turn observation or idle
   * buffering. The processor does this when a step's own observation failed (fork, PF-7205): running
   * the Observer again there only delays the failure.
   */
  async end(
    messageList: MessageList = this.messageList,
    options: { skipObservation?: boolean } = {},
  ): Promise<TurnResult> {
    if (this._ended) throw new Error('Turn already ended');
    this._ended = true;

    // Save any unsaved messages from the last step
    const unsavedInput = messageList.get.input.db();
    const unsavedOutput = messageList.get.response.db();
    const unsavedMessages = [...unsavedInput, ...unsavedOutput];
    if (unsavedMessages.length > 0) {
      await this.om.persistMessages(unsavedMessages, this.threadId, this.resourceId, this.sourceWriteGuard);
    }

    if (options.skipObservation) {
      return { record: this._record! };
    }

    // When the agent goes idle, start buffering any unobserved messages in the background.
    // This ensures messages accumulated during the turn are observed proactively
    // rather than waiting for the next turn's step.prepare() to trigger buffering.
    const asyncObservationEnabled = this.om.buffering.isAsyncObservationEnabled();
    const bufferOnIdle = this.om.getObservationConfig().bufferOnIdle;
    if (!asyncObservationEnabled) {
      // Synchronous mode has no other trigger on single-step turns: threshold
      // observation only runs at step > 0, so a chat surface (one LLM step per
      // turn) would drift past the threshold forever. The turn boundary is the
      // synchronous equivalent of bufferOnIdle — observe() self-gates on the
      // threshold and advances the cursor, and the await keeps the record
      // consistent before the next turn starts (the cost lands only on the
      // rare threshold-crossing turn).
      // observe() applies the configured failure policy. Preserve rejected work
      // so abort-mode model failures and fatal storage failures reach the caller.
      const observeResult = await this.om.observe({
        threadId: this.threadId,
        resourceId: this.resourceId,
        messages: messageList.get.all.db(),
        agent: this.agent,
        requestContext: this.requestContext,
        writer: this.writer,
        observabilityContext: this.observabilityContext,
        sourceWriteGuard: this.sourceWriteGuard,
      });
      if (observeResult.observed) {
        if (this.sourceWriteGuard?.requireUnobserved) {
          this._sourceWriteGuard = relaxTurnSourceWriteGuard(
            this.sourceWriteGuard,
            this.messageList,
            this.requestContext,
          );
        }
        omDebug(`[OM:turn.end] synchronous end-of-turn observation ran (gen=${observeResult.record.generationCount})`);
      }
    }
    if (asyncObservationEnabled && bufferOnIdle) {
      const allMessages = getObservableMessages(messageList);
      const record = this._record!;
      const unobservedMessages = this.om.getUnobservedMessages(allMessages, record);
      // Buffer only the safe prefix before a tool call still pending on the newest
      // message; defer when the cut before it is unsafe (see selectSafeBufferPrefix).
      const idleMessages = selectSafeBufferPrefix(unobservedMessages);
      if (idleMessages.length > 0) {
        void this.om.trackBackgroundWork(
          this.om
            .buffer({
              threadId: this.threadId,
              resourceId: this.resourceId,
              messages: idleMessages,
              record,
              writer: this.writer,
              agent: this.agent,
              sendSignal: this.sendSignal,
              sendStateSignal: this.sendStateSignal,
              requestContext: this.requestContext,
              currentModel: this.actorModelContext,
              observabilityContext: this.observabilityContext,
              sourceWriteGuard: this.sourceWriteGuard,
              skipMinimumTokenCheck: true,
            })
            .catch((err: Error) => {
              omDebug(`[OM:turn.end] idle buffer failed: ${err?.message}`);
            }),
          { threadId: this.threadId, resourceId: this.resourceId },
        );
      }
    }

    return { record: this._record! };
  }

  /**
   * Refresh the cached record from storage. Called internally after mutations.
   * @internal
   */
  async refreshRecord(): Promise<void> {
    this.om.assertObservationalMemorySourceWriteGuard(this.sourceWriteGuard);
    this.setRecord(await this.om.getOrCreateRecord(this.threadId, this.resourceId, this.sourceWriteGuard));
  }

  /**
   * Refresh cross-thread context for resource scope. Called per-step.
   * @internal
   */
  async refreshOtherThreadsContext(): Promise<string | undefined> {
    this.om.assertObservationalMemorySourceWriteGuard(this.sourceWriteGuard);
    if (this.om.scope === 'resource' && this.resourceId) {
      const otherThreadsContext = await this.om.getOtherThreadsContext(this.resourceId!, this.threadId);
      if (this._context) {
        this._context.otherThreadsContext = otherThreadsContext;
      }
      return otherThreadsContext;
    }
    return this._context?.otherThreadsContext;
  }

  /**
   * Serialize to a minimal, acyclic snapshot of the turn's identity and lifecycle.
   *
   * `ObservationTurn` is a request-scoped runtime orchestration object: it holds live
   * references (the `ObservationalMemory` engine, the `MessageList`, the stream writer, the
   * memory provider, lifecycle hooks) and a back-reference to its current `ObservationStep`,
   * which points back at the turn — a cycle. None of that is persistable state. The turn is
   * stashed in the request-local processor-state map (`state.__omTurn`) only so the input and
   * output OM processor instances can reach the *live* object within a single request. Workflow
   * snapshots deliberately exclude that map. This projection protects callers that explicitly
   * serialize the turn from the `_currentStep` <-> `turn` cycle.
   *
   * The projection is lossless: the dropped fields are live runtime objects that cannot and
   * should not round-trip through storage. OM reads the live `__omTurn` from the in-memory map
   * and re-establishes a fresh turn if it receives a projection (see the processor's turn
   * handling).
   */
  toJSON() {
    return {
      threadId: this.threadId,
      resourceId: this.resourceId,
      started: this._started,
      ended: this._ended,
      currentStepNumber: this._currentStep?.stepNumber,
    };
  }
}
