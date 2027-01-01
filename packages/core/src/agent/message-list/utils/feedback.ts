import type { MastraDBMessage } from '../state/types';

/**
 * A feedback note a loop injects so the model sees an instruction on its next
 * turn (supervisor `onIterationComplete` feedback, network completion
 * feedback). A failing completion report remains model-visible so the next
 * iteration can improve, but it is never part of the caller's answer.
 */
export function isSuppressedFeedbackMessage(message: MastraDBMessage): boolean {
  const completionResult = message.content?.metadata?.completionResult as
    | { passed?: boolean; suppressFeedback?: boolean }
    | undefined;
  return completionResult?.suppressFeedback === true || completionResult?.passed === false;
}

/** Metadata key that marks a request-only turn added by the trailing assistant guards. */
export const TRAILING_ASSISTANT_GUARD_CONTINUATION_KEY = 'trailingAssistantGuardContinuation';

/** Whether `message` is a request-only turn added by the trailing assistant guards. */
export function isTrailingAssistantGuardContinuation(message: MastraDBMessage): boolean {
  return message.content.metadata?.[TRAILING_ASSISTANT_GUARD_CONTINUATION_KEY] === true;
}
