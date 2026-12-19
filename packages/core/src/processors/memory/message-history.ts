import { getLogicalMessageId, MessageList } from '../../agent/message-list';
import type { MastraDBMessage } from '../../agent/message-list';
import { isTransientSignalMessage, isUserAuthoredMessage } from '../../agent/signals';
import { noteThreadMessagesSaved } from '../../agent/thread-saves';
// Direct modules, not the memory barrel: the barrel re-exports MockMemory, whose
// `extends MastraMemory` breaks when this processor is reached mid-cycle.
import { materializeTerminalToolResult } from '../../loop/shared/terminal-tool-result';
import type { StorageThreadType } from '../../memory';
import { loadMessageHistory } from '../../memory/load-message-history';
import { getMemoryTokenBoundary, isAfterMemoryTokenBoundary } from '../../memory/message-history-config';
import { parseMemoryRequestContext } from '../../memory/types';
import {
  removeWorkingMemoryTags,
  removeWorkingMemoryToolInvocationParts,
  removeWorkingMemoryToolInvocations,
  UPDATE_WORKING_MEMORY_TOOL_NAME,
} from '../../memory/working-memory-utils';
import { SpanType } from '../../observability';
import type { ObservabilityContext, MemoryOperationAttributes } from '../../observability';
import { MASTRA_CONTINUATION_TOOL_CALL_IDS_KEY } from '../../request-context';
import type { RequestContext } from '../../request-context';
import {
  assertObservationalMemorySourceWriteGuardSupported,
  ObservationalMemorySourceWriteConflictError,
} from '../../storage';
import type {
  MemoryStorage,
  ObservationalMemorySourceWriteGuard,
  StorageListMessagesInput,
  StorageListMessagesOutput,
} from '../../storage';
import type { TerminalToolResult } from '../../tools';
import type { OutputResult, Processor, ProcessorSpanPhase } from '../index';
import {
  filterToolCallMessages,
  getSealedMessageBoundary,
  getPreservedModelOutputParts,
  normalizeToolCallFilterExclude,
  preserveSealedMessageBoundary,
} from '../tool-call-filter-utils';
import type { ToolCallFilteringOptions } from '../tool-call-filter-utils';

export const DEFAULT_PERSISTED_MODEL_OUTPUT_BYTES = 16 * 1024;
const MAX_PERSISTED_TERMINAL_TOOL_RESULT_ID_BYTES = 1024;

type PersistedTerminalToolResultPart = {
  type: 'data-terminal-tool-result';
  id: string;
  data: TerminalToolResult;
};

function projectTerminalToolResultPart(part: unknown): PersistedTerminalToolResultPart | undefined {
  if (!part || typeof part !== 'object' || Array.isArray(part)) return undefined;
  const candidate = part as Record<string, unknown>;
  if (
    candidate.type !== 'data-terminal-tool-result' ||
    typeof candidate.id !== 'string' ||
    candidate.id.length === 0 ||
    !candidate.data ||
    typeof candidate.data !== 'object' ||
    Array.isArray(candidate.data)
  ) {
    return undefined;
  }
  if (new TextEncoder().encode(candidate.id).byteLength > MAX_PERSISTED_TERMINAL_TOOL_RESULT_ID_BYTES) return undefined;
  try {
    const data = materializeTerminalToolResult(candidate.data);
    return { type: 'data-terminal-tool-result', id: candidate.id, data };
  } catch {
    return undefined;
  }
}

export type MessageHistoryToolCallFilterOptions = Pick<
  ToolCallFilteringOptions,
  'exclude' | 'preserveModelOutput' | 'preserveModelOutputFor' | 'maxModelOutputBytes'
>;

export type MessageHistoryFinalTurnPersistenceOptions = {
  mode: 'final-turn';
  /** Tool names whose compact model output may be persisted. Omitted or empty retains none. */
  preserveModelOutputFor?: string[];
  /** Maximum UTF-8 bytes retained from each approved compact model output. */
  maxModelOutputBytes?: number;
};

// Bounds the newest-first scan for continuation tool-call messages that fall outside the history window.
const CONTINUATION_SCAN_PAGE_SIZE = 100;
const CONTINUATION_SCAN_MAX_PAGES = 10;

/**
 * Options for the MessageHistory processor
 */
export interface MessageHistoryOptions {
  storage: MemoryStorage;
  lastMessages?: number | false;
  tokenLimit?: { maxTokens: number; atMaxRemoveTokens: number };
  tokenCounter?: { countMessage(message: MastraDBMessage): number | Promise<number> };
  /**
   * Opt-in filtering applied only to messages written by MessageHistory.
   * Omit this option to preserve the existing persistence behavior.
   * Preserved model output defaults to a 16 KiB UTF-8 byte limit.
   * Messages changed by this policy also drop message-level provider metadata.
   * Can't be combined with `persistence`.
   */
  toolCallFilter?: MessageHistoryToolCallFilterOptions;
  /**
   * Persist one stable user turn, approved compact outcomes, and the final assistant answer.
   * Can't be combined with `toolCallFilter`.
   */
  persistence?: MessageHistoryFinalTurnPersistenceOptions;
  /**
   * @internal Native Observational Memory keeps payload-free rows for filtered
   * messages so their IDs remain usable as history cursors.
   */
  retainFilteredMessageAnchors?: boolean;
  /**
   * @internal Require each native Observational Memory source write to carry
   * the record captured for the current execution.
   */
  requireObservationalMemorySourceWriteGuard?: boolean;
  /** @internal Memory-level reader used to preserve logical history semantics. */
  listMessages?: (input: StorageListMessagesInput) => Promise<StorageListMessagesOutput>;
  /** @internal Framework persistence hook used to preserve Memory-level mutation guarantees. */
  persistMessages?: (
    input: {
      messages: MastraDBMessage[];
      thread?: StorageThreadType;
      observationalMemorySourceWriteGuard?: ObservationalMemorySourceWriteGuard;
      skipVectors?: boolean;
      observabilityContext?: Partial<ObservabilityContext>;
    },
    generatedMessageIds: readonly string[],
  ) => Promise<{ messages: MastraDBMessage[] }>;
  /** @internal Whether the persistence hook atomically creates a supplied missing thread. */
  persistMessagesCreatesThread?: boolean;
}

/**
 * Hybrid processor that handles both retrieval and persistence of message history.
 * - On input: Fetches historical messages from storage and prepends them
 * - On output: Persists new messages to storage (excluding system messages)
 *
 * This processor retrieves threadId and resourceId from RequestContext at execution time,
 * making it decoupled from memory-specific context.
 */
/**
 * Which memory operation each pipeline phase performs. The input phase recalls
 * stored history into the context; the output phase saves the turn.
 */
const MEMORY_PHASE_OPERATION: Partial<Record<ProcessorSpanPhase, 'recall' | 'save'>> = {
  input: 'recall',
  inputStep: 'recall',
  output: 'save',
  outputStep: 'save',
};

export class MessageHistory implements Processor {
  readonly id = 'message-history';
  readonly name = 'MessageHistory';
  readonly terminalToolResultPolicy = 'pass-through' as const;
  readonly terminalToolResultPersistence = 'owner' as const;

  /**
   * Trace as a memory operation rather than an anonymous processor run: a user
   * configures `memory`, not a processor. The two phases are different memory
   * operations — the input phase recalls stored history, the output phase saves
   * the turn — so each is named for what it does.
   *
   * This replaces a MEMORY_OPERATION span the processor used to create *inside*
   * its own processor span, which meant two spans per phase describing one
   * operation.
   */
  readonly spanType = SpanType.MEMORY_OPERATION;
  readonly spanName = (phase: ProcessorSpanPhase): string => `memory: ${MEMORY_PHASE_OPERATION[phase] ?? 'recall'}`;
  readonly spanAttributes = (phase: ProcessorSpanPhase): Partial<MemoryOperationAttributes> => ({
    operationType: MEMORY_PHASE_OPERATION[phase] ?? 'recall',
  });
  private storage: MemoryStorage;
  private lastMessages?: number | false;
  private toolCallFilter?: MessageHistoryToolCallFilterOptions;
  private persistence?: MessageHistoryFinalTurnPersistenceOptions;
  private retainFilteredMessageAnchors: boolean;
  private tokenLimit?: MessageHistoryOptions['tokenLimit'];
  private tokenCounter?: MessageHistoryOptions['tokenCounter'];
  private requireObservationalMemorySourceWriteGuard: boolean;
  private listMessagesHook?: MessageHistoryOptions['listMessages'];
  private persistMessagesHook?: MessageHistoryOptions['persistMessages'];
  private persistMessagesCreatesThread: boolean;

  constructor(options: MessageHistoryOptions) {
    if (options.persistence !== undefined && options.toolCallFilter !== undefined) {
      throw new TypeError('MessageHistory options.persistence cannot be combined with options.toolCallFilter');
    }
    this.storage = options.storage;
    this.lastMessages = options.lastMessages;
    this.tokenLimit = options.tokenLimit;
    this.tokenCounter = options.tokenCounter;
    this.listMessagesHook = options.listMessages;
    this.persistMessagesHook = options.persistMessages;
    this.persistMessagesCreatesThread = options.persistMessagesCreatesThread ?? false;
    this.toolCallFilter = options.toolCallFilter;
    this.persistence = options.persistence;
    this.retainFilteredMessageAnchors = options.retainFilteredMessageAnchors ?? false;
    this.requireObservationalMemorySourceWriteGuard = options.requireObservationalMemorySourceWriteGuard ?? false;
  }

  private getSourceWriteGuard(messageList: MessageList): ObservationalMemorySourceWriteGuard | undefined {
    const value: unknown = messageList.serialize().memoryInfo?.observationalMemorySourceWriteGuard;
    if (value === undefined || value === null) return undefined;

    const parsed =
      typeof value === 'string'
        ? (() => {
            try {
              return JSON.parse(value) as unknown;
            } catch {
              return undefined;
            }
          })()
        : value;
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return undefined;

    const guard = parsed as Partial<ObservationalMemorySourceWriteGuard>;
    if (
      typeof guard.recordId !== 'string' ||
      guard.recordId.length === 0 ||
      typeof guard.resourceId !== 'string' ||
      guard.resourceId.length === 0 ||
      (guard.threadId !== null && typeof guard.threadId !== 'string')
    ) {
      return undefined;
    }

    return {
      recordId: guard.recordId,
      threadId: guard.threadId ?? null,
      resourceId: guard.resourceId,
    };
  }

  private assertSourceWriteReady(guard: ObservationalMemorySourceWriteGuard | undefined): void {
    if (guard) assertObservationalMemorySourceWriteGuardSupported(this.storage);
    if (!this.requireObservationalMemorySourceWriteGuard) return;
    if (!this.storage.supportsObservationalMemorySourceWriteGuards) {
      throw new ObservationalMemorySourceWriteConflictError(
        'Observational memory source write fencing is required but the storage adapter does not support it.',
      );
    }
    if (!guard) {
      throw new ObservationalMemorySourceWriteConflictError(
        'Observational memory source write fencing is required but no captured record guard was provided.',
      );
    }
  }

  private createFilteredMessageAnchor(message: MastraDBMessage): MastraDBMessage | undefined {
    if (typeof message.id !== 'string') return undefined;
    const isSealed =
      (message.content?.metadata as { mastra?: { sealed?: boolean } } | undefined)?.mastra?.sealed === true;
    const logicalMessageId = getLogicalMessageId(message.content?.metadata);
    const metadata = {
      ...(logicalMessageId ? { logicalMessageId } : {}),
      ...(isSealed ? { mastra: { sealed: true } } : {}),
    };

    return {
      id: message.id,
      role: message.role,
      ...(message.threadId === undefined ? {} : { threadId: message.threadId }),
      ...(message.resourceId === undefined ? {} : { resourceId: message.resourceId }),
      createdAt: message.createdAt,
      content: {
        format: 2,
        ...(Object.keys(metadata).length > 0 ? { metadata } : {}),
        parts: [],
      },
    };
  }

  private addFilteredMessageAnchors(
    sourceMessages: MastraDBMessage[],
    persistedMessages: MastraDBMessage[],
  ): MastraDBMessage[] {
    const persistedIds = new Set(
      persistedMessages.flatMap(message => (typeof message.id === 'string' ? [message.id] : [])),
    );
    const anchors = sourceMessages
      .filter(message => typeof message.id === 'string' && !persistedIds.has(message.id))
      .map(message => this.createFilteredMessageAnchor(message))
      .filter((message): message is MastraDBMessage => message !== undefined);

    return anchors.length === 0 ? persistedMessages : [...persistedMessages, ...anchors];
  }

  /**
   * Get threadId and resourceId from either RequestContext or MessageList's memoryInfo
   */
  private getMemoryContext(
    requestContext: RequestContext | undefined,
    messageList: MessageList,
  ): { threadId: string; resourceId?: string } | null {
    // First try RequestContext (set by Memory class)
    const memoryContext = parseMemoryRequestContext(requestContext);
    if (memoryContext?.thread?.id) {
      return {
        threadId: memoryContext.thread.id,
        resourceId: memoryContext.resourceId,
      };
    }

    // Fallback to MessageList's memoryInfo (set when MessageList is created with threadId)
    const serialized = messageList.serialize();
    if (serialized.memoryInfo?.threadId) {
      return {
        threadId: serialized.memoryInfo.threadId,
        resourceId: serialized.memoryInfo.resourceId,
      };
    }

    return null;
  }

  /**
   * This processor's own span, which the runner already typed as the memory
   * operation. Recording onto it rather than creating a child keeps one span
   * per memory operation. The runner owns its lifecycle, so this only ever
   * updates — it never ends or errors the span.
   */
  private memorySpan(observabilityContext?: Partial<ObservabilityContext>) {
    return observabilityContext?.tracingContext?.currentSpan;
  }

  private async loadContinuationToolCallMessages(
    requestContext: RequestContext | undefined,
    threadId: string,
    resourceId: string | undefined,
    loaded: MastraDBMessage[],
  ): Promise<MastraDBMessage[]> {
    const ids = requestContext?.get(MASTRA_CONTINUATION_TOOL_CALL_IDS_KEY);
    if (!Array.isArray(ids) || ids.length === 0) return [];

    const missing = new Set<string>(ids.filter((id): id is string => typeof id === 'string'));
    for (const msg of loaded) {
      for (const id of toolCallIdsOf(msg)) missing.delete(id);
    }
    if (missing.size === 0) return [];

    // Scan newest-first in bounded pages so a long thread is never read in full.
    const loadedIds = new Set(loaded.map(msg => msg.id));
    const found: MastraDBMessage[] = [];
    for (let page = 0; page < CONTINUATION_SCAN_MAX_PAGES && missing.size > 0; page++) {
      const { messages, hasMore } = await (this.listMessagesHook ?? (input => this.storage.listMessages(input)))({
        threadId,
        resourceId,
        page,
        perPage: CONTINUATION_SCAN_PAGE_SIZE,
        orderBy: { field: 'createdAt', direction: 'DESC' },
        includeTotal: false,
      });
      for (const msg of messages) {
        if (msg.role === 'system' || loadedIds.has(msg.id)) continue;
        const ids = toolCallIdsOf(msg).filter(id => missing.has(id));
        if (!ids.length) continue;
        found.push(msg);
        loadedIds.add(msg.id);
        for (const id of ids) missing.delete(id);
      }
      if (!hasMore || messages.length < CONTINUATION_SCAN_PAGE_SIZE) break;
    }
    return found;
  }

  /**
   * Keep pinned messages inside the token budget: drop the oldest unpinned history first,
   * and skip any pinned message that cannot fit on its own.
   */
  private async fitPinnedMessages(
    history: MastraDBMessage[],
    pinned: MastraDBMessage[],
  ): Promise<{ history: MastraDBMessage[]; pinned: MastraDBMessage[] }> {
    if (!this.tokenLimit || !this.tokenCounter || !pinned.length) return { history, pinned };
    const maxTokens = this.tokenLimit.maxTokens - this.tokenLimit.atMaxRemoveTokens;
    // Keep each pinned result that fits on its own, then give the rest of the budget to history.
    const fittedPinned: MastraDBMessage[] = [];
    let pinnedTokens = 0;
    for (const msg of pinned) {
      const tokens = await this.tokenCounter.countMessage(msg);
      if (pinnedTokens + tokens > maxTokens) continue;
      pinnedTokens += tokens;
      fittedPinned.push(msg);
    }
    if (!fittedPinned.length) return { history, pinned: [] };
    // history is newest-first; keep the newest messages that still fit next to the pinned ones.
    const kept: MastraDBMessage[] = [];
    let total = pinnedTokens;
    for (const msg of history) {
      const tokens = await this.tokenCounter.countMessage(msg);
      if (total + tokens > maxTokens) break;
      total += tokens;
      kept.push(msg);
    }
    return { history: kept, pinned: fittedPinned };
  }

  async processInput(
    args: {
      messages: MastraDBMessage[];
      messageList: MessageList;
      abort: (reason?: string) => never;
      requestContext?: RequestContext;
    } & Partial<ObservabilityContext>,
  ): Promise<MessageList | MastraDBMessage[]> {
    const { messageList, requestContext, ...observabilityContext } = args;

    // Get memory context from RequestContext or MessageList
    const context = this.getMemoryContext(requestContext, messageList);

    if (!context) {
      return messageList;
    }

    const { threadId, resourceId } = context;
    this.assertSourceWriteReady(this.getSourceWriteGuard(messageList));
    const memoryRunState = parseMemoryRequestContext(requestContext)?.runState?.();

    // The runner records failures on this span and ends it.
    const span = this.memorySpan(observabilityContext);
    span?.update({ attributes: { lastMessages: this.lastMessages } });

    // 1. Fetch historical messages from storage (as DB format)
    const storedBoundary = getMemoryTokenBoundary(parseMemoryRequestContext(requestContext)?.thread);
    const boundary =
      this.tokenLimit &&
      storedBoundary?.maxTokens === this.tokenLimit.maxTokens &&
      storedBoundary.atMaxRemoveTokens === this.tokenLimit.atMaxRemoveTokens
        ? storedBoundary
        : undefined;
    const cacheKey = `history:${threadId}:${resourceId ?? ''}:${this.lastMessages ?? 'all'}:${JSON.stringify(boundary)}`;
    const loadMessages = async () => {
      if (this.tokenLimit) {
        const result = await loadMessageHistory({
          storage: this.storage,
          threadId,
          resourceId,
          boundary,
          maxMessages: typeof this.lastMessages === 'number' ? this.lastMessages : undefined,
          maxTokens: this.tokenLimit.maxTokens,
          atMaxRemoveTokens: this.tokenLimit.atMaxRemoveTokens,
          tokenCounter: this.tokenCounter,
          includeOverflow: true,
          listMessages: this.listMessagesHook,
        });
        return [...result.overflow, ...result.messages].reverse();
      }

      const result = await (this.listMessagesHook ?? (input => this.storage.listMessages(input)))({
        threadId,
        resourceId,
        page: 0,
        perPage: this.lastMessages,
        orderBy: { field: 'createdAt', direction: 'DESC' },
        // Last-N history read only consumes `messages`; skip the COUNT(*) work.
        includeTotal: false,
      });
      return result.messages;
    };
    const messages = memoryRunState ? await memoryRunState.load(cacheKey, loadMessages) : await loadMessages();

    // 2. Filter out system messages (they should never be stored in DB)
    const filteredMessages = messages.filter((msg: MastraDBMessage) => {
      return msg.role !== 'system' && (!boundary || isAfterMemoryTokenBoundary(msg, boundary));
    });

    // A background task's result is written into its original tool-call message, which keeps
    // its dispatch-time createdAt. The continuation turn that reports the result must still see
    // it, so load those messages even when they fall outside the history window.
    const pinnedMessages = await this.loadContinuationToolCallMessages(
      requestContext,
      threadId,
      resourceId,
      filteredMessages,
    );
    if (pinnedMessages.length) {
      const fitted = await this.fitPinnedMessages(filteredMessages, pinnedMessages);
      filteredMessages.splice(0, filteredMessages.length, ...fitted.history, ...fitted.pinned);
      filteredMessages.sort((a, b) => new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime());
    }

    // 3. Add stored history in chronological order. MessageList layers any matching
    // input copy onto the stored message so memory remains the authoritative base.
    const chronologicalMessages = filteredMessages.reverse();

    messageList.add(chronologicalMessages, 'memory');

    span?.update({ attributes: { messageCount: chronologicalMessages.length } });

    return messageList;
  }

  /**
   * Filters messages before persisting to storage:
   * 1. Removes system messages - these are runtime instructions and should never be stored
   * 2. Removes transient signals (`transient: true`) - delivery-only, must never be retained
   * 3. Removes streaming tool calls (state === 'partial-call') - these are intermediate states
   * 4. Removes updateWorkingMemory tool invocations (hide args from message history)
   * 5. Strips <working_memory> tags from text content
   *
   * Note: We preserve 'call' state tool invocations because:
   * - For server-side tools, 'call' should have been converted to 'result' by the time OUTPUT is processed
   * - For client-side tools (no execute function), 'call' is the final state from the server's perspective
   */
  private filterMessagesForPersistence(messages: MastraDBMessage[]): MastraDBMessage[] {
    const normalizedToolCallFilterExclude =
      this.toolCallFilter === undefined
        ? undefined
        : normalizeToolCallFilterExclude((this.toolCallFilter as { exclude?: unknown }).exclude);
    const policyFiltersTool = (toolName: string): boolean =>
      normalizedToolCallFilterExclude === 'all' || normalizedToolCallFilterExclude?.includes(toolName) === true;

    const sourceMessages = messages.filter(m => m.role !== 'system' && !isTransientSignalMessage(m));
    const filteredMessages = sourceMessages
      .map(m => {
        const newMessage = { ...m };
        let removedToolInvocationCoveredByPolicy = false;
        // Only spread content if it's a proper V2 object
        if (m.content && typeof m.content === 'object' && !Array.isArray(m.content)) {
          newMessage.content = { ...m.content };
        }

        // Strip working memory tags from string content
        if (typeof newMessage.content?.content === 'string' && newMessage.content.content.length > 0) {
          const cleanedContent = removeWorkingMemoryTags(newMessage.content.content);
          newMessage.content.content =
            cleanedContent !== newMessage.content.content ? cleanedContent.trim() : newMessage.content.content;
        }

        if (Array.isArray(newMessage.content?.parts)) {
          if (Array.isArray(newMessage.content.toolInvocations)) {
            removedToolInvocationCoveredByPolicy ||= newMessage.content.toolInvocations.some(
              invocation =>
                invocation.toolName === UPDATE_WORKING_MEMORY_TOOL_NAME && policyFiltersTool(invocation.toolName),
            );
            newMessage.content.toolInvocations = removeWorkingMemoryToolInvocations(newMessage.content.toolInvocations);
          }
          const originalParts = newMessage.content.parts;
          const filteredParts = removeWorkingMemoryToolInvocationParts(originalParts);
          const workingMemoryFilteredParts = new Set(filteredParts);
          // Upstream #27787 replaces the first surviving tool call of a step with a copy that
          // carries Gemini's skip-validator signature. The fork keeps parts by identity (sealed
          // boundaries), so map each replacement back to the original part it stands for.
          const originalPartSet = new Set(originalParts);
          const replacementByOriginal = new Map<(typeof originalParts)[number], (typeof originalParts)[number]>();
          for (const filtered of filteredParts) {
            if (originalPartSet.has(filtered) || filtered.type !== 'tool-invocation') continue;
            const original = originalParts.find(
              part =>
                part.type === 'tool-invocation' &&
                !workingMemoryFilteredParts.has(part) &&
                part.toolInvocation.toolCallId === filtered.toolInvocation.toolCallId,
            );
            if (original) replacementByOriginal.set(original, filtered);
          }
          const sealedBoundaryPart = getSealedMessageBoundary(m)?.part;
          let retainedBoundaryPart: typeof sealedBoundaryPart;
          const persistedParts: typeof newMessage.content.parts = [];
          for (const originalPart of originalParts) {
            const part = replacementByOriginal.get(originalPart) ?? originalPart;
            if (!workingMemoryFilteredParts.has(part)) {
              if (part.type === 'tool-invocation') {
                removedToolInvocationCoveredByPolicy ||= policyFiltersTool(part.toolInvocation.toolName);
              }
              if (originalPart === sealedBoundaryPart) retainedBoundaryPart = persistedParts.at(-1);
              continue;
            }
            if (part.type === `tool-invocation`) {
              const shouldRemove = part.toolInvocation.state === `partial-call`;
              if (shouldRemove) {
                removedToolInvocationCoveredByPolicy ||= policyFiltersTool(part.toolInvocation.toolName);
                if (originalPart === sealedBoundaryPart) retainedBoundaryPart = persistedParts.at(-1);
                continue;
              }
            }

            // Strip working memory tags from text parts
            let persistedPart = part;
            if (part.type === `text`) {
              const text = typeof part.text === 'string' ? part.text : '';
              const cleaned = removeWorkingMemoryTags(text);
              persistedPart = { ...part, text: cleaned !== text ? cleaned.trim() : text };
            }
            persistedParts.push(persistedPart);
            if (originalPart === sealedBoundaryPart) retainedBoundaryPart = persistedPart;
          }
          newMessage.content.parts = persistedParts;

          if (this.toolCallFilter !== undefined) {
            newMessage.content.parts = preserveSealedMessageBoundary(m, newMessage.content.parts, retainedBoundaryPart);
          }

          if (removedToolInvocationCoveredByPolicy) {
            delete newMessage.content.providerMetadata;
          }

          // If all parts were filtered out, skip the whole message
          if (newMessage.content.parts.length === 0) {
            return null;
          }
        }

        return newMessage;
      })
      .filter((m): m is NonNullable<typeof m> => Boolean(m));

    const persistedMessages =
      this.persistence?.mode === 'final-turn'
        ? this.projectFinalTurnForPersistence(filteredMessages, this.persistence)
        : this.toolCallFilter === undefined
          ? filteredMessages
          : filterToolCallMessages(
              filteredMessages,
              {
                ...this.toolCallFilter,
                maxModelOutputBytes: this.toolCallFilter.maxModelOutputBytes ?? DEFAULT_PERSISTED_MODEL_OUTPUT_BYTES,
              },
              new Set(),
              { stripMessageProviderMetadata: true },
            );

    const transformedMessages = persistedMessages.map(MessageList.transformMessageForTranscript);
    if (!this.retainFilteredMessageAnchors || this.toolCallFilter === undefined) {
      return transformedMessages;
    }

    return this.addFilteredMessageAnchors(filteredMessages, transformedMessages);
  }

  private projectFinalTurnForPersistence(
    messages: MastraDBMessage[],
    options: MessageHistoryFinalTurnPersistenceOptions,
  ): MastraDBMessage[] {
    const stableUserIndex = messages.findLastIndex(message => isUserAuthoredMessage(message));
    const stableUser = stableUserIndex === -1 ? undefined : messages[stableUserIndex];
    const finalTurnMessages = stableUserIndex === -1 ? messages : messages.slice(stableUserIndex);
    const finalAssistant = [...finalTurnMessages].reverse().find(message => message.role === 'assistant');
    const projected: MastraDBMessage[] = [];

    if (stableUser) {
      const {
        providerMetadata: _providerMetadata,
        metadata: _metadata,
        reasoning: _reasoning,
        toolInvocations: _toolInvocations,
        ...stableUserContent
      } = stableUser.content;
      const logicalMessageId = getLogicalMessageId(stableUser.content.metadata);
      const stableUserParts = stableUser.content.parts
        .filter(part => part.type !== 'tool-invocation' && part.type !== 'step-start' && part.type !== 'reasoning')
        .map(part => {
          const { providerMetadata: _partProviderMetadata, ...stablePart } = part;
          return stablePart;
        });
      const hasStableUserContent =
        (typeof stableUserContent.content === 'string' && stableUserContent.content.length > 0) ||
        stableUserParts.length > 0 ||
        (Array.isArray(stableUserContent.experimental_attachments) &&
          stableUserContent.experimental_attachments.length > 0);

      if (hasStableUserContent) {
        const { role: _stableUserRole, type: _stableUserType, ...stableUserFields } = stableUser;
        projected.push({
          ...stableUserFields,
          role: stableUser.role === 'signal' ? 'user' : stableUser.role,
          ...(stableUser.role === 'signal' || stableUser.type === undefined ? {} : { type: stableUser.type }),
          content: {
            ...stableUserContent,
            ...(logicalMessageId ? { metadata: { logicalMessageId } } : {}),
            parts: stableUserParts,
          },
        });
      }
    }

    if (!finalAssistant) return projected;

    const approvedOutcomes = getPreservedModelOutputParts(finalTurnMessages, {
      preserveModelOutputFor: options.preserveModelOutputFor ?? [],
      maxModelOutputBytes: options.maxModelOutputBytes ?? DEFAULT_PERSISTED_MODEL_OUTPUT_BYTES,
    });
    const lastStepStartIndex = finalAssistant.content.parts.findLastIndex(part => part.type === 'step-start');
    const lastToolIndex = finalAssistant.content.parts.findLastIndex(part => part.type === 'tool-invocation');
    const finalAnswerBoundary = Math.max(lastStepStartIndex, lastToolIndex);
    const finalAnswer = finalAssistant.content.parts
      .slice(finalAnswerBoundary + 1)
      .filter((part): part is Extract<typeof part, { type: 'text' }> => part.type === 'text')
      .map(part => ({ type: 'text' as const, text: part.text }))
      .filter(part => part.text.length > 0);
    const terminalResults = finalAssistant.content.parts
      .slice(finalAnswerBoundary + 1)
      .map(projectTerminalToolResultPart)
      .filter((part): part is PersistedTerminalToolResultPart => part !== undefined);
    const assistantParts = [...approvedOutcomes, ...terminalResults, ...finalAnswer];

    if (assistantParts.length > 0) {
      projected.push({
        id: finalAssistant.id,
        role: 'assistant',
        createdAt: finalAssistant.createdAt,
        ...(finalAssistant.threadId === undefined ? {} : { threadId: finalAssistant.threadId }),
        ...(finalAssistant.resourceId === undefined ? {} : { resourceId: finalAssistant.resourceId }),
        ...(finalAssistant.type === undefined ? {} : { type: finalAssistant.type }),
        content: {
          format: 2,
          ...(getLogicalMessageId(finalAssistant.content.metadata)
            ? { metadata: { logicalMessageId: getLogicalMessageId(finalAssistant.content.metadata) } }
            : {}),
          parts: assistantParts,
        },
      });
    }

    return projected;
  }

  async processOutputResult(
    args: {
      messages: MastraDBMessage[];
      messageList: MessageList;
      abort: (reason?: string) => never;
      requestContext?: RequestContext;
      result?: OutputResult;
    } & Partial<ObservabilityContext>,
  ): Promise<MessageList> {
    const { messageList, requestContext, result, ...observabilityContext } = args;

    // Get memory context from RequestContext or MessageList
    const context = this.getMemoryContext(requestContext, messageList);

    // Check if readOnly from memoryConfig
    const memoryContext = parseMemoryRequestContext(requestContext);
    const readOnly = memoryContext?.memoryConfig?.readOnly;

    if (!context || readOnly) {
      return messageList;
    }

    const { threadId, resourceId } = context;

    const persistenceMessageList = messageList.cloneForPersistence();
    const newInput = persistenceMessageList.get.input.db();
    const newOutput = persistenceMessageList.get.response.db();
    // Apply transcript redaction before persisting: this path bypasses
    // drainUnsavedMessages(), and a background tool result may sit in the
    // list as a raw payload whose transcript transform lives only in
    // providerMetadata. Persisting it untransformed would leak the raw
    // payload to storage whenever this save lands after the redacting
    // save-queue flush (last-writer-wins on the message id).
    // Stored messages OM marked for resave (their token counts changed) go back with them.
    const resaveIds = new Set(persistenceMessageList.getMessagesToResave().map(message => message.id));
    const newIds = new Set([...newInput, ...newOutput].map(message => message.id));
    const resaved = persistenceMessageList.get.all
      .db()
      .filter(message => resaveIds.has(message.id) && !newIds.has(message.id));
    const messagesToSave = persistenceMessageList.transformMessagesForTranscript([
      ...newInput,
      ...newOutput,
      ...resaved,
    ]);

    if (messagesToSave.length === 0) {
      return messageList;
    }

    // PF-4402 user decision (adopts upstream #23867, superseding PF-3759's
    // decline-all rule): failed and aborted turns are persisted, carrying their
    // terminal error part, so thread history retains the failure. Only an
    // input-only failed turn is skipped: if the provider errored before
    // producing any output, saving the user message would orphan it in history.
    if (result?.finishReason === 'error' && newOutput.length === 0) {
      return messageList;
    }

    // The runner records failures on this span and ends it.
    const span = this.memorySpan(observabilityContext);
    span?.update({ attributes: { messageCount: messagesToSave.length } });

    await this.persistMessages({
      messages: messagesToSave,
      generatedMessageIds: newOutput.map(message => message.id),
      observabilityContext,
      threadId,
      resourceId,
      observationalMemorySourceWriteGuard: this.getSourceWriteGuard(messageList),
    });

    return messageList;
  }

  /**
   * Persist messages to storage, filtering out partial tool calls and working memory tags.
   * Also ensures the thread exists (creates if needed).
   *
   * This method can be called externally by other processors (e.g., ObservationalMemory)
   * that need to save messages incrementally.
   */
  async persistMessages(args: {
    messages: MastraDBMessage[];
    generatedMessageIds?: readonly string[];
    threadId: string;
    resourceId?: string;
    observationalMemorySourceWriteGuard?: ObservationalMemorySourceWriteGuard;
    /**
     * When `true` on adapters supporting source-write guards, update only
     * already-stored message rows in place via `storage.updateMessages` (after
     * applying persistence filters) so delayed marker writes cannot recreate an
     * erased thread or resurrect a selectively deleted message.
     */
    updateExistingOnly?: boolean;
    /**
     * @internal Invoked with the set of message IDs that actually existed and
     * were updated when `updateExistingOnly` routes through `storage.updateMessages`.
     */
    onUpdatedIds?: (updatedIds: ReadonlySet<string>) => void;
    /** Parent of the save's span, which the persistence hook opens. */
    observabilityContext?: Partial<ObservabilityContext>;
  }): Promise<void> {
    const {
      messages,
      observationalMemorySourceWriteGuard,
      updateExistingOnly,
      onUpdatedIds,
      generatedMessageIds = [],
      threadId,
      resourceId,
      observabilityContext,
    } = args;

    if (messages.length === 0) {
      return;
    }

    const filtered = this.filterMessagesForPersistence(messages);

    if (filtered.length === 0) {
      return;
    }

    this.assertSourceWriteReady(observationalMemorySourceWriteGuard);

    if (updateExistingOnly === true) {
      if (typeof this.storage.updateMessages === 'function') {
        const supportsGuards = this.storage.supportsObservationalMemorySourceWriteGuards === true;
        const updated = await this.storage.updateMessages({
          messages: filtered.map(message => ({
            id: message.id,
            content: message.content,
          })),
          ...(supportsGuards ? { replaceContent: true } : {}),
          ...(supportsGuards && observationalMemorySourceWriteGuard ? { observationalMemorySourceWriteGuard } : {}),
        });
        onUpdatedIds?.(new Set((updated ?? []).map(message => message.id)));
        return;
      }
      if (observationalMemorySourceWriteGuard || this.storage.supportsObservationalMemorySourceWriteGuards === true) {
        onUpdatedIds?.(new Set());
        return;
      }
      const thread = await this.storage.getThreadById({ threadId });
      if (!thread) {
        onUpdatedIds?.(new Set());
        return;
      }
      let existingOnly = filtered;
      if (typeof this.storage.listMessagesById === 'function') {
        const existing = await this.storage.listMessagesById({
          messageIds: filtered.map(message => message.id),
        });
        const existingIds = new Set(existing.messages.map(message => message.id));
        existingOnly = filtered.filter(message => existingIds.has(message.id));
        if (existingOnly.length === 0) {
          onUpdatedIds?.(new Set());
          return;
        }
      }
      await this.storage.saveMessages({
        messages: existingOnly,
      });
      onUpdatedIds?.(new Set(existingOnly.map(message => message.id)));
      return;
    }

    // Ensure the thread exists before saving messages. Guarded adapters bind
    // this upsert to the captured OM record under their lifecycle/resource
    // locks, so a revoked guard cannot recreate an erased thread.
    // Nothing to write when it already exists: re-writing the row we just read
    // would clobber a title generated concurrently with this save.
    const thread = await this.storage.getThreadById({ threadId });
    const threadToCreate = thread
      ? undefined
      : {
          id: threadId,
          resourceId: resourceId || threadId,
          title: '',
          metadata: {},
          createdAt: new Date(),
          updatedAt: new Date(),
        };

    const guard = observationalMemorySourceWriteGuard ? { observationalMemorySourceWriteGuard } : {};
    const persistedIds = new Set(filtered.map(message => message.id));
    const persistedGeneratedIds = generatedMessageIds.filter(messageId => persistedIds.has(messageId));
    if (this.persistMessagesHook && (persistedGeneratedIds.length > 0 || this.persistMessagesCreatesThread)) {
      await this.persistMessagesHook(
        { messages: filtered, ...guard, thread: threadToCreate, observabilityContext },
        persistedGeneratedIds,
      );
      return;
    }

    if (threadToCreate) await this.storage.saveThread({ thread: threadToCreate, ...guard });
    if (this.persistMessagesHook) {
      await this.persistMessagesHook({ messages: filtered, ...guard, observabilityContext }, persistedGeneratedIds);
      return;
    }
    // Historical marker-only updates cannot establish a saved-through cutoff for live output.
    const savedAt = Date.now();
    await this.storage.saveMessages({ messages: filtered, ...guard });
    if (persistedGeneratedIds.length > 0) noteThreadMessagesSaved({ threadId, resourceId, savedAt });
  }
}

function toolCallIdsOf(msg: MastraDBMessage): string[] {
  const parts = msg.content?.parts ?? [];
  const ids: string[] = [];
  for (const part of parts) {
    if (part.type === 'tool-invocation') ids.push(part.toolInvocation.toolCallId);
  }
  return ids;
}
