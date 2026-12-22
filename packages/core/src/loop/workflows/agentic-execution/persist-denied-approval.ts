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
): void {
  const deniedToolCallId = toolCall.resumeTargetToolCallId ?? toolCall.toolCallId;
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

  const updated = hasVerifiedApprovedArgs
    ? messageList.updateToolInvocation(deniedPart, undefined, { replaceArgs: true })
    : messageList.updateToolInvocation(deniedPart);
  if (!updated) {
    // A recalled or provider-shaped history can be missing the original call part. Retain
    // the resolved denial as a response instead of silently dropping the user decision.
    messageList.add(
      {
        id: generateId(),
        role: 'assistant',
        content: { format: 2, parts: [deniedPart] },
        createdAt: new Date(),
      },
      'response',
    );
  }

  if (deniedToolCallId !== toolCall.toolCallId) {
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
    if (!messageList.updateToolInvocation(syntheticResultPart)) {
      // Normalized/provider-shaped history may omit the current invocation too. Store a
      // complete resolved part so the next model prompt never contains an unmatched call.
      messageList.add(
        {
          id: generateId(),
          role: 'assistant',
          content: { format: 2, parts: [syntheticResultPart] },
          createdAt: new Date(),
        },
        'response',
      );
    }
  }
}
