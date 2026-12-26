import type { z } from 'zod/v4';
import type { MessageList } from '../../../agent/message-list';
import { sanitizeToolName } from '../../../agent/message-list/utils/tool-name';
import type { ProviderMetadata } from '../../../stream/types';
import type { toolCallOutputSchema } from '../schema';

/**
 * Record a declined approval in the message list as `output-denied` with the decision, so
 * history and the next model request read the call as resolved.
 */
export function persistDeniedApproval(
  messageList: MessageList,
  toolCall: z.infer<typeof toolCallOutputSchema>,
  providerMetadata: ProviderMetadata | undefined,
  generateId: () => string,
  currentMessageId?: string,
): void {
  const deniedToolCallId = toolCall.resumeTargetToolCallId ?? toolCall.toolCallId;
  const targetMessageId = toolCall.resumeTargetMessageId;
  const hasDistinctDeniedTarget =
    deniedToolCallId !== toolCall.toolCallId || (targetMessageId !== undefined && targetMessageId !== currentMessageId);
  const hasVerifiedApprovedArgs = toolCall.approvedArgs !== undefined;
  const deniedPart = {
    type: 'tool-invocation' as const,
    toolInvocation: {
      state: 'output-denied' as const,
      toolCallId: deniedToolCallId,
      toolName: sanitizeToolName(toolCall.toolName),
      args: hasVerifiedApprovedArgs ? toolCall.approvedArgs : toolCall.args,
      approval: {
        id: toolCall.approval!.id,
        approved: false,
        reason: toolCall.approval!.reason,
      },
    },
    ...(providerMetadata !== undefined ? { providerMetadata } : {}),
  };

  const deniedUpdateOptions =
    hasVerifiedApprovedArgs || targetMessageId !== undefined
      ? {
          ...(hasVerifiedApprovedArgs ? { replaceArgs: true } : {}),
          ...(targetMessageId !== undefined ? { messageId: targetMessageId } : {}),
        }
      : undefined;
  const updated = deniedUpdateOptions
    ? messageList.updateToolInvocation(deniedPart, undefined, deniedUpdateOptions)
    : messageList.updateToolInvocation(deniedPart);
  if (!updated) {
    // A recalled or provider-shaped history can be missing the original call part. Retain
    // the resolved denial as a response instead of silently dropping the user decision.
    const fallbackMessage = {
      id: generateId(),
      role: 'assistant' as const,
      content: { format: 2 as const, parts: [deniedPart] },
      createdAt: new Date(),
    };
    if (targetMessageId !== undefined) {
      messageList.add(fallbackMessage, 'response', { merge: false });
    } else {
      messageList.add(fallbackMessage, 'response');
    }
  }

  if (hasDistinctDeniedTarget) {
    // The model created a new provider call to communicate the decision. Resolve that
    // technical invocation too; otherwise the next provider request contains an orphan call.
    const syntheticResultPart = {
      type: 'tool-invocation',
      toolInvocation: {
        state: 'result' as const,
        toolCallId: toolCall.toolCallId,
        toolName: sanitizeToolName(toolCall.toolName),
        args: toolCall.args,
        result: toolCall.approval?.reason ?? 'Tool call was not approved by the user',
      },
      ...(providerMetadata !== undefined ? { providerMetadata } : {}),
    } as const;
    const currentMessageScope =
      targetMessageId !== undefined && targetMessageId !== currentMessageId ? currentMessageId : undefined;
    const updatedSynthetic =
      currentMessageScope !== undefined
        ? messageList.updateToolInvocation(syntheticResultPart, undefined, { messageId: currentMessageScope })
        : messageList.updateToolInvocation(syntheticResultPart);
    if (!updatedSynthetic) {
      // Normalized/provider-shaped history may omit the current invocation too. Store a
      // complete resolved part so the next model prompt never contains an unmatched call.
      const fallbackSynthetic = {
        id: generateId(),
        role: 'assistant' as const,
        content: { format: 2 as const, parts: [syntheticResultPart] },
        createdAt: new Date(),
      };
      if (currentMessageScope !== undefined) {
        messageList.add(fallbackSynthetic, 'response', { merge: false });
      } else {
        messageList.add(fallbackSynthetic, 'response');
      }
    }
  }
}
