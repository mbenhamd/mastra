import { dropCrossProviderExecutedParts, MessageList } from '../agent/message-list';
import type { MastraDBMessage } from '../agent/message-list';
import { isSuppressedFeedbackMessage } from '../agent/message-list/utils/feedback';
import {
  isMaybeAnthropicWithoutAssistantPrefill,
  isMaybeGoogleWithoutTrailingModelTurn,
} from './provider-history-compat';
import type { Processor, ProcessInputStepArgs, ProcessInputStepResult } from './index';

const SETTLED_TOOL_STATES = new Set(['result', 'output-error']);

/** Metadata key that marks a request-only turn added by the trailing assistant guards. */
export const TRAILING_ASSISTANT_GUARD_CONTINUATION_KEY = 'trailingAssistantGuardContinuation';

/** Whether `message` is a request-only turn added by the trailing assistant guards. */
export function isTrailingAssistantGuardContinuation(message: MastraDBMessage): boolean {
  return message.content.metadata?.[TRAILING_ASSISTANT_GUARD_CONTINUATION_KEY] === true;
}

/**
 * Drop request-only turns once the step's prompt has been built. Leaving a continuation
 * in the list would separate the trailing assistant message from its reply (#27520).
 */
export function removeTrailingAssistantGuardContinuations(messageList: MessageList): void {
  const ids = messageList.get.all
    .db()
    .filter(isTrailingAssistantGuardContinuation)
    .map(message => message.id);
  if (ids.length > 0) messageList.removeByIds(ids);
}

/**
 * Whether a step needs `TrailingAssistantGuard` attached.
 *
 * True when the model as configured rejects a prompt ending on a model turn
 * (Anthropic 4.6+ assistant prefill, Gemini 3+), or when any input processors are
 * configured, since a processor may swap `model` mid-step. In the latter case the
 * attach is speculative: the runner asks {@link TrailingAssistantGuard.appliesTo}
 * against the final step model before running the guard, and skips it entirely
 * (no processor span) when the provider does not need it.
 *
 * Used both where the `ProcessorRunner` is created for a step and where the
 * runner assembles its processor list, so an agent with no input processors
 * still gets a runner and that runner still appends the guard.
 */
export function needsTrailingAssistantGuard(model: unknown, inputProcessors: readonly unknown[]): boolean {
  return (
    inputProcessors.length > 0 ||
    isMaybeAnthropicWithoutAssistantPrefill(model) ||
    isMaybeGoogleWithoutTrailingModelTurn(model)
  );
}

/**
 * Whether the guard can have any effect for `model`. Cheap provider/version
 * check the runner uses to skip a speculatively attached guard without
 * recording a processor span for it.
 */
export function trailingAssistantGuardAppliesTo(model: unknown): boolean {
  return isMaybeGoogleWithoutTrailingModelTurn(model) || isMaybeAnthropicWithoutAssistantPrefill(model);
}

/**
 * Whether the prompt built from this message will end on a model turn.
 *
 * Mirrors prompt conversion: a settled tool invocation becomes an assistant
 * tool-call turn followed by a tool-result turn, so the prompt already ends on a
 * non-model turn and appending a user message would inject a spurious turn into
 * every agentic-loop step after a tool call. A still-pending invocation is either
 * dropped from the prompt (default `MessageList` behaviour) — in which case the
 * preceding content decides — or paired with a placeholder result, which also
 * ends on a tool turn. `step-start` parts are loop markers, not content.
 */
function endsOnModelTurn(message: MastraDBMessage, pendingCallsDropped: boolean): boolean {
  if (message.role !== 'assistant') return false;

  for (let index = message.content.parts.length - 1; index >= 0; index--) {
    const part = message.content.parts[index]!;
    if (part.type === 'step-start') continue;
    if (part.type !== 'tool-invocation') return true;
    if (SETTLED_TOOL_STATES.has(part.toolInvocation.state) || !pendingCallsDropped) return false;
  }

  // Nothing survives conversion; the message is dropped from the prompt entirely.
  return false;
}

function continuationAfter(lastMessage: MastraDBMessage, text: string): MastraDBMessage {
  // MessageList may have nudged the previous message ahead of wall-clock time.
  const lastCreatedAt = new Date(lastMessage.createdAt).getTime();
  const createdAt = new Date(Math.max(Date.now(), (Number.isNaN(lastCreatedAt) ? 0 : lastCreatedAt) + 1));
  return {
    id: globalThis.crypto.randomUUID(),
    role: 'user',
    content: {
      format: 2,
      parts: [{ type: 'text', text }],
      metadata: { [TRAILING_ASSISTANT_GUARD_CONTINUATION_KEY]: true },
    },
    createdAt,
  };
}

/** A model that accepts assistant prefill can echo a recovery instruction as its answer. */
export function guardResponseRecoveryFeedback(messageList: MessageList, model: unknown): void {
  const messages = messageList.get.all.db();
  const last = messages.at(-1);
  if (!last || isTrailingAssistantGuardContinuation(last)) return;
  const index = messages.findLastIndex(
    message =>
      isSuppressedFeedbackMessage(message) &&
      message.role === 'assistant' &&
      message.content.parts.some(part => part.type === 'text'),
  );
  const feedback = messages[index];
  if (!feedback) return;

  // A processor can add a result to the note itself or as a later record.
  // Project both through the shared provider conversion without changing the live list.
  const provider = model && typeof model === 'object' && 'provider' in model ? model.provider : undefined;
  function promptTurns(records: MastraDBMessage[]) {
    const tail = new MessageList({ filterIncompleteToolCalls: messageList.dropsIncompleteToolCalls });
    tail.add(
      records.map(message => ({ ...message, content: { ...message.content } })),
      'memory',
      { merge: false },
    );
    return dropCrossProviderExecutedParts(
      tail.get.all.aiV5.prompt(),
      tail.get.all.db(),
      typeof provider === 'string' ? provider : undefined,
    ).filter(message => message.content.length > 0);
  }

  if (feedback !== last && promptTurns(messages.slice(index + 1)).length) return;
  // A later blank user turn is filtered itself but still closes a deferred
  // provider call on the note. Convert the complete suffix to see that effect.
  const prompt = promptTurns(messages.slice(index));
  const turn = prompt.at(-1);
  if (turn?.role !== 'assistant' || (typeof turn.content !== 'string' && turn.content.at(-1)?.type !== 'text')) return;
  const continuation = continuationAfter(last, 'Continue.');
  const suffix = [continuation];

  // The new user turn closes deferred provider calls on the note. Carry only
  // calls that survived the original projection into the final assistant turn.
  // Both context records disappear once the request is built.
  const calls = new Set<string>();
  for (const message of prompt) {
    if (message.role !== 'assistant' || typeof message.content === 'string') continue;
    for (const part of message.content) {
      if (part.type === 'tool-call' && part.providerExecuted) calls.add(part.toolCallId);
    }
  }
  const pending = feedback.content.parts.filter(
    part =>
      part.type === 'tool-invocation' &&
      part.providerExecuted &&
      part.toolInvocation.state === 'call' &&
      calls.has(part.toolInvocation.toolCallId),
  );
  if (pending.length) {
    suffix.push({
      id: globalThis.crypto.randomUUID(),
      role: 'assistant',
      createdAt: new Date(continuation.createdAt.getTime() + 1),
      content: {
        format: 2,
        metadata: {
          provider: feedback.content.metadata?.provider,
          [TRAILING_ASSISTANT_GUARD_CONTINUATION_KEY]: true,
        },
        parts: pending.map(part => ({ ...part })),
      },
    });
  }
  // An interrupted write must not leave the synthetic user turn shielding
  // a half-built suffix from the next attempt.
  try {
    messageList.add(suffix, 'context', { merge: false });
  } catch (error) {
    messageList.removeByIds(suffix.map(message => message.id));
    throw error;
  }
}

/**
 * Guards against requests that would end on an assistant message for providers
 * that reject that shape.
 *
 * - Anthropic reads a trailing assistant message as response prefill. That is a
 *   legitimate feature outside structured output, so the guard only intervenes when
 *   native structured output (`responseFormat`) is in play, where Anthropic rejects it.
 * - Gemini 3 and later return 400 "Requests ending with a model turn are not
 *   supported" for any request, structured output or not, so the guard always
 *   intervenes for those models.
 *
 * In both cases a short user message is appended so the request ends on a user turn.
 * Provider and version gating for *attaching* the processor lives at the attach
 * sites; this class only decides when the appended turn is needed.
 *
 * @see https://github.com/mastra-ai/mastra/issues/12800
 * @see https://github.com/mastra-ai/mastra/issues/23320
 */
export class TrailingAssistantGuard implements Processor<'trailing-assistant-guard'> {
  readonly id = 'trailing-assistant-guard' as const;
  readonly name = 'Trailing Assistant Guard';

  appliesTo(model: unknown): boolean {
    return trailingAssistantGuardAppliesTo(model);
  }

  processInputStep({
    messages,
    messageList,
    structuredOutput,
    model,
  }: ProcessInputStepArgs): ProcessInputStepResult | undefined {
    const willUseResponseFormat = Boolean(
      structuredOutput?.schema && !structuredOutput?.model && !structuredOutput?.jsonPromptInjection,
    );
    const rejectsTrailingModelTurn = isMaybeGoogleWithoutTrailingModelTurn(model);

    if (!rejectsTrailingModelTurn && !(willUseResponseFormat && this.appliesTo(model))) return;

    const lastMessage = messages[messages.length - 1];
    if (!lastMessage || !endsOnModelTurn(lastMessage, messageList?.dropsIncompleteToolCalls ?? true)) return;

    const continuation = continuationAfter(
      lastMessage,
      willUseResponseFormat ? 'Generate the structured response.' : 'Continue.',
    );

    // The synthetic turn exists only to satisfy the provider on this request. Adding it as
    // `context` keeps it in the prompt but out of the messages memory persists, so threads
    // do not accumulate "Continue." turns that were never said by the user.
    if (messageList) {
      messageList.add(continuation, 'context');
      return { messageList };
    }

    return { messages: [...messages, continuation] };
  }
}
