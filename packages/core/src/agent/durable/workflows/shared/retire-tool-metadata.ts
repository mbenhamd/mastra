import type { MessageList } from '../../../message-list';
import type { MastraDBMessage } from '../../../message-list/types';
import type { RetiredToolMetadataEntry } from '../../types';

/**
 * Removes matching `suspendedTools` / `pendingToolApprovals` metadata entries and marks
 * matching `data-tool-call-suspended` / `data-tool-call-approval` stream parts `resumed: true`
 * on assistant messages in `messageList`.
 *
 * Shared by the durable tool-call step (at authenticated resume/decline time) and the
 * durable LLM mapping step (after deserializing a pre-resume workflow snapshot so consumed
 * suspension metadata cannot be resurrected).
 */
export function retireToolMetadataEntries(
  messageList: MessageList,
  target: RetiredToolMetadataEntry,
): { changedMessages: MastraDBMessage[]; matchedEntry?: Record<string, any> } {
  const metadataKey = target.type === 'suspension' ? 'suspendedTools' : 'pendingToolApprovals';
  const expectedPartType = target.type === 'suspension' ? 'data-tool-call-suspended' : 'data-tool-call-approval';
  const entryMatches = (entry: any, fallbackToolCallId?: string): boolean => {
    const entryToolCallId = typeof entry?.toolCallId === 'string' ? entry.toolCallId : fallbackToolCallId;
    const entryToolName = entry?.parentToolName ?? entry?.toolName;
    const entryRunId = target.type === 'approval' ? entry?.delegatedRunId : (entry?.delegatedRunId ?? entry?.runId);
    if (target.toolCallId) {
      if (entryToolCallId !== target.toolCallId) return false;
      const entryOriginRunId = typeof entry?.originRunId === 'string' ? entry.originRunId : undefined;
      const entryRawRunId = typeof entry?.runId === 'string' ? entry.runId : undefined;
      if (target.originRunId) {
        if (entryOriginRunId) {
          if (entryOriginRunId !== target.originRunId) return false;
        } else if (entryRawRunId) {
          const matchesOuter = entryRawRunId === target.originRunId;
          const matchesDelegated = Boolean(target.delegatedRunId && entryRawRunId === target.delegatedRunId);
          if (!matchesOuter && !matchesDelegated) return false;
        }
      }
      if (
        target.identityDigest &&
        typeof entry?.identityDigest === 'string' &&
        entry.identityDigest !== target.identityDigest
      ) {
        return false;
      }
      return true;
    }
    return entryToolName === target.toolName && !!target.runId && entryRunId === target.runId;
  };

  const changedMessages: MastraDBMessage[] = [];
  let matchedEntry: Record<string, any> | undefined;
  for (const message of messageList.get.all.db()) {
    if (message.role !== 'assistant') continue;

    let messageChanged = false;
    const metadata =
      typeof message.content.metadata === 'object' && message.content.metadata !== null
        ? (message.content.metadata as Record<string, any>)
        : undefined;
    const entries = metadata?.[metadataKey] as Record<string, any> | undefined;
    if (entries) {
      for (const [key, entry] of Object.entries(entries)) {
        if (entryMatches(entry, key)) {
          matchedEntry ??= { ...entry, toolCallId: entry?.toolCallId ?? key };
          delete entries[key];
          messageChanged = true;
        }
      }
      if (Object.keys(entries).length === 0) delete metadata![metadataKey];
    }

    message.content.parts = message.content.parts?.map(part => {
      if (part.type !== expectedPartType || !entryMatches(part.data)) return part;
      matchedEntry ??= { ...(part.data as Record<string, any>) };
      if ((part.data as { resumed?: boolean }).resumed) return part;
      messageChanged = true;
      return { ...part, data: { ...(part.data as any), resumed: true } };
    });

    if (messageChanged) changedMessages.push(message);
  }

  return { changedMessages, matchedEntry };
}
