import type { MessageList } from '@mastra/core/agent';
import type { RequestContext } from '@mastra/core/request-context';
import type { ObservationalMemorySourceWriteGuard } from '@mastra/core/storage';

/**
 * Strip `requireUnobserved` from an OM source-write guard once this execution's
 * own observation has committed `lastObservedAt`, keeping the record/scope fence
 * active against authoritative retraction or deletion.
 */
export function relaxRequireUnobservedSourceWriteGuard(
  guard: ObservationalMemorySourceWriteGuard | undefined,
): ObservationalMemorySourceWriteGuard | undefined {
  if (!guard?.requireUnobserved) return guard;
  return {
    recordId: guard.recordId,
    threadId: guard.threadId,
    resourceId: guard.resourceId,
  };
}

/**
 * Relax `requireUnobserved` on the active turn's `MessageList` and
 * `RequestContext` after the turn's own observation commits `lastObservedAt`.
 */
export function relaxTurnSourceWriteGuard(
  guard: ObservationalMemorySourceWriteGuard | undefined,
  messageList?: MessageList,
  requestContext?: RequestContext,
): ObservationalMemorySourceWriteGuard | undefined {
  const relaxed = relaxRequireUnobservedSourceWriteGuard(guard);
  if (!guard || !relaxed || relaxed === guard) return guard;

  if (messageList) {
    const current = messageList.serialize().memoryInfo?.observationalMemorySourceWriteGuard;
    if (
      current &&
      typeof current === 'object' &&
      !Array.isArray(current) &&
      (current as Partial<ObservationalMemorySourceWriteGuard>).recordId === guard.recordId &&
      (current as Partial<ObservationalMemorySourceWriteGuard>).requireUnobserved === true
    ) {
      messageList.setObservationalMemorySourceWriteGuard(relaxed);
    }
  }

  if (requestContext) {
    const memoryCtx = requestContext.get('MastraMemory') as Record<string, unknown> | undefined;
    const currentCtxGuard = memoryCtx?.observationalMemorySourceWriteGuard as
      | Partial<ObservationalMemorySourceWriteGuard>
      | undefined;
    if (
      memoryCtx &&
      typeof memoryCtx === 'object' &&
      !Array.isArray(memoryCtx) &&
      currentCtxGuard &&
      typeof currentCtxGuard === 'object' &&
      currentCtxGuard.recordId === guard.recordId &&
      currentCtxGuard.requireUnobserved === true
    ) {
      requestContext.set('MastraMemory', {
        ...memoryCtx,
        observationalMemorySourceWriteGuard: relaxed,
      });
    }
  }

  return relaxed;
}
