import type { MessageList } from '../../../agent/message-list';
import type { IMastraLogger } from '../../../logger';
import type { ProviderMetadata } from '../../../stream/types';
import { getTransformedToolPayload, hasTransformedToolPayload } from '../../../tools/payload-transform';
import { getModelFacingValidationError, storedToolResult } from '../../../tools/validation';
import { normalizeModelOutput, validationErrorModelOutput } from '../normalize-model-output';
import { withToolResultStatusProviderMetadata } from './tool-result-commit-core';

/** Completion payload delivered by the background-task manager's onResult hook. */
export interface BackgroundToolResultParams {
  status: string;
  result?: unknown;
  error?: { message?: string };
  toolCallId: string;
  toolName: string;
  runId: string;
  startedAt?: Date;
  completedAt?: Date;
  taskId?: string;
}

/**
 * Shared background-task result injector: when a background
 * tool finishes, replace the "Background task started..." placeholder in the
 * transcript with the real result (or failure), recompute the model-facing
 * output, and flush to memory. Engines call this from their per-task onResult
 * hook; transport-specific chunk emission stays engine-side (onChunk).
 *
 * Unified behaviors:
 * - `toModelOutput` recompute + `mastra.modelOutput` overwrite: previously
 *   main-only. The dispatch turn stored `mastra.modelOutput` derived from the
 *   placeholder (or, on durable, no mapping at all), and `llmPrompt()` prefers
 *   that field over `toolInvocation.result` when building the tool message.
 *   Every path below overwrites `mastra.modelOutput`, including the ones that
 *   produce nothing: a tool with no `toModelOutput`, a mapping that returns
 *   nullish, and a mapping that throws. A null `modelOutput` is the
 *   established "no mapping, use the raw result" signal `MessageList` keys
 *   off by value. Deliberately not shared with tool-result-commit-core's
 *   `computeModelOutputProviderMetadata`, which omits the key on nullish
 *   (presence-keyed) and runs under a MAPPING span — the policies differ on
 *   purpose.
 * - Transcript payload transforms remain an engine-supplied hook. Main
 *   supplies `transformForTranscript` from its run scope (dispatch-time
 *   capture, valid for its request-bound lifetime); durable supplies it too,
 *   resolving the policy and tool-level transform
 *   at completion time from the live run registry because the entry may be
 *   rebuilt after a process restart. The run-level policy carries a closure
 *   and does not survive a restart on durable — only tool-level transforms
 *   do, via registry re-resolution.
 * - Idempotency/conflict scan: keyed by (toolCallId, taskId), not toolCallId
 *   alone. The scan set is the full db message list, which includes
 *   memory-loaded history on both engines, and providers reuse tool-call ids
 *   across turns — so a same-toolCallId part with a different taskId is an
 *   earlier dispatch's record and is skipped. Status conflicts only throw for
 *   the part this dispatch owns (matching taskId).
 */
export async function applyBackgroundToolResult(deps: {
  params: BackgroundToolResultParams;
  /** The run currently executing the tool-call step (not params.runId, which
   * is the run that originally dispatched the task). */
  currentRunId: string;
  /** Whether this leg of the run is itself a resume; gates the fallback
   * tool-call append so a same-run replay re-records the invocation. */
  hasResumeData: boolean;
  /** Tool args with `_background` removed. */
  args: unknown;
  messageList: MessageList;
  /** Approval decision for an approved approval-gated tool, preserved so it
   * round-trips on recall, matching the sync path. */
  approvalGrant?: Record<string, unknown>;
  baseProviderMetadata: ProviderMetadata | undefined;
  /** Optional transcript payload transforms (supplied by both engines; see docblock). */
  transformForTranscript?: (result: unknown) => Promise<{
    transcriptArgs: unknown;
    transcriptResult: unknown;
    providerMetadata: ProviderMetadata | undefined;
  }>;
  toModelOutput?: (output: unknown) => unknown;
  /** The tool's own classification of a returned output (`ToolAction.resultStatus`). */
  resultStatus?: (output: unknown) => unknown;
  generateId?: () => string;
  logger?: IMastraLogger;
  /** Optional original suspended toolCallId when this background task ran for a fresh-turn resume. */
  resumeTargetToolCallId?: string;
  /** Optional assistant message ID that holds the authenticated `resumeTargetToolCallId` invocation. */
  resumeTargetMessageId?: string;
  /** Engine-specific memory flush (save-queue wiring differs per engine). */
  flush: () => Promise<void>;
}): Promise<void> {
  const { params, messageList } = deps;
  const failed = params.status === 'failed';
  const terminalStatus = failed ? 'failed' : 'completed';
  const targetToolCallId =
    deps.resumeTargetToolCallId &&
    (deps.resumeTargetToolCallId !== params.toolCallId || deps.resumeTargetMessageId !== undefined)
      ? deps.resumeTargetToolCallId
      : undefined;

  let primaryExists = false;
  let primaryForeignSeen = false;
  let primaryAlreadyTerminal = false;
  let primaryExactMessageId: string | undefined;
  let primaryUnmarkedMessageId: string | undefined;
  let targetExists = false;
  let targetAlreadyTerminal = false;
  let targetExactMessageId: string | undefined;
  let targetFallbackMessageId: string | undefined;
  // Walk newest-first so we bind writes to the matching message without
  // touching an unrelated newer dispatch that reused the same toolCallId.
  const messages = messageList.get.all.db();
  for (let m = messages.length - 1; m >= 0; m--) {
    const message = messages[m]!;
    if (message.role !== 'assistant' || !message.content?.parts) continue;
    for (const part of message.content.parts) {
      if (part.type !== 'tool-invocation') continue;
      const partToolCallId = part.toolInvocation?.toolCallId;
      const isAuthenticatedTargetMessage =
        targetToolCallId !== undefined &&
        partToolCallId === targetToolCallId &&
        deps.resumeTargetMessageId !== undefined &&
        message.id === deps.resumeTargetMessageId;
      // When a fresh-turn resume reuses the original toolCallId on a new assistant
      // message, keep the authenticated older message reserved for the target update
      // so both invocations settle independently.
      const isPrimary =
        partToolCallId === params.toolCallId &&
        !(targetToolCallId === params.toolCallId && isAuthenticatedTargetMessage);
      const isTarget =
        targetToolCallId !== undefined &&
        partToolCallId === targetToolCallId &&
        (deps.resumeTargetMessageId === undefined || message.id === deps.resumeTargetMessageId);
      if (!isPrimary && !isTarget) continue;
      const backgroundTask = (part.providerMetadata as any)?.mastra?.backgroundTask as
        | { taskId?: string; status?: string }
        | undefined;
      const isForeignTask = Boolean(backgroundTask && backgroundTask.taskId !== params.taskId);
      const isPendingInvocation =
        part.toolInvocation?.state === 'call' || part.toolInvocation?.state === 'partial-call';
      if (isPrimary) {
        // A part whose taskId differs belongs to a DIFFERENT dispatch — typically
        // an earlier (or newer) turn's invocation loaded from memory, because
        // providers reuse tool-call ids (e.g. `call_0`) across turns and this
        // scan covers the whole thread history on both engines. Likewise, a
        // completed/errored/denied invocation with no `backgroundTask` metadata
        // belongs to an unrelated synchronous tool call, never this background task.
        if (isForeignTask || (!backgroundTask && !isPendingInvocation)) {
          primaryForeignSeen = true;
        } else {
          primaryExists = true;
          if (backgroundTask && backgroundTask.taskId === params.taskId) {
            primaryExactMessageId ??= message.id;
            if (backgroundTask.status === 'completed' || backgroundTask.status === 'failed') {
              if (backgroundTask.status !== terminalStatus) {
                throw new Error(
                  `Background task status conflict for task "${params.taskId}": expected "${terminalStatus}", found "${backgroundTask.status}"`,
                );
              }
              primaryAlreadyTerminal = true;
            }
          } else {
            primaryUnmarkedMessageId ??= message.id;
          }
        }
      }
      if (isTarget) {
        // An authenticated target message may still carry the earlier suspended
        // background task's placeholder (T1) while this fresh-turn resume runs
        // under a new taskId (T2); never skip the authenticated target as foreign.
        if (!isAuthenticatedTargetMessage && (isForeignTask || (!backgroundTask && !isPendingInvocation))) continue;
        targetExists = true;
        if (backgroundTask && backgroundTask.taskId === params.taskId) {
          targetExactMessageId ??= message.id;
          if (backgroundTask.status === 'completed' || backgroundTask.status === 'failed') {
            if (backgroundTask.status !== terminalStatus) {
              throw new Error(
                `Background task status conflict for task "${params.taskId}": expected "${terminalStatus}", found "${backgroundTask.status}"`,
              );
            }
            targetAlreadyTerminal = true;
          }
        } else {
          targetFallbackMessageId ??= message.id;
        }
      }
    }
  }
  const primaryMatchedMessageId = primaryExactMessageId ?? primaryUnmarkedMessageId;
  const targetMatchedMessageId = targetExactMessageId ?? targetFallbackMessageId;
  if (
    (primaryAlreadyTerminal || targetAlreadyTerminal) &&
    (!primaryExists || primaryAlreadyTerminal) &&
    (!targetExists || targetAlreadyTerminal)
  ) {
    return;
  }

  const result = failed ? `Background task failed: ${params.error?.message ?? 'Unknown error'}` : params.result;

  const transformed = deps.transformForTranscript
    ? await deps.transformForTranscript(result)
    : { transcriptArgs: deps.args, transcriptResult: result, providerMetadata: deps.baseProviderMetadata };

  // Recompute the model-facing output from the *real* result. Mirrors the
  // synchronous path's toModelOutput mapping, including skipping the mapper for
  // a validation error Mastra produced, so the model reads the error, not a
  // mapping of missing fields. The marker only survives when the task ran in
  // this process; a result from another process is mapped like any result.
  const validationError = failed ? undefined : getModelFacingValidationError(result);
  let modelOutput: unknown = null;
  if (deps.toModelOutput && validationError) {
    modelOutput = validationErrorModelOutput(validationError);
  } else if (!failed && deps.toModelOutput && result != null) {
    try {
      modelOutput = normalizeModelOutput(await deps.toModelOutput(result)) ?? null;
    } catch (mappingError) {
      // Non-fatal: the real result is still written to `toolInvocation.result`
      // below and the model reads that instead. Surface it loudly because the
      // tool asked for a mapping and did not get one.
      deps.logger?.warn?.(
        `toModelOutput failed for background tool "${params.toolName}" — falling back to the raw result`,
        { toolCallId: params.toolCallId, error: mappingError },
      );
      modelOutput = null;
    }
  }
  const completionMetadata = {
    ...transformed.providerMetadata,
    mastra: {
      ...(transformed.providerMetadata as any)?.mastra,
      modelOutput,
      backgroundTask: { taskId: params.taskId, status: failed ? 'failed' : 'completed' },
    },
  } as ProviderMetadata;
  const providerMetadata = (
    failed
      ? completionMetadata
      : withToolResultStatusProviderMetadata({
          tool: { resultStatus: deps.resultStatus },
          result,
          providerMetadata: completionMetadata as Record<string, unknown>,
        })
  ) as ProviderMetadata;

  const primaryPart = {
    type: 'tool-invocation' as const,
    toolInvocation: {
      // A failed background task is recorded as `output-error` with the
      // message in `errorText`; a successful one keeps `state: 'result'`.
      ...(failed
        ? { state: 'output-error' as const, errorText: result as string }
        : { state: 'result' as const, result: storedToolResult(result) }),
      toolCallId: params.toolCallId,
      toolName: params.toolName,
      args: deps.args,
      ...(deps.approvalGrant ?? {}),
    },
    providerMetadata,
  };
  const primaryMeta = {
    mode: 'stream',
    backgroundTasks: {
      [params.toolCallId]: {
        startedAt: params.startedAt,
        completedAt: params.completedAt,
        taskId: params.taskId,
      },
    },
  };
  // When only a foreign dispatch exists for params.toolCallId, never fall back
  // to an unscoped update that would overwrite the foreign task's invocation.
  const updated = primaryAlreadyTerminal
    ? true
    : primaryForeignSeen && !primaryExists
      ? false
      : primaryMatchedMessageId !== undefined
        ? messageList.updateToolInvocation(primaryPart, primaryMeta, { messageId: primaryMatchedMessageId })
        : messageList.updateToolInvocation(primaryPart, primaryMeta);

  const updatedTarget = !targetToolCallId
    ? false
    : targetAlreadyTerminal
      ? true
      : targetExists
        ? messageList.updateToolInvocation(
            {
              type: 'tool-invocation',
              toolInvocation: {
                ...(failed
                  ? { state: 'output-error' as const, errorText: result as string }
                  : { state: 'result' as const, result: storedToolResult(result) }),
                toolCallId: targetToolCallId,
                toolName: params.toolName,
                args: deps.args,
                ...(deps.approvalGrant ?? {}),
              },
              providerMetadata,
            },
            {
              mode: 'stream',
              backgroundTasks: {
                [targetToolCallId]: {
                  startedAt: params.startedAt,
                  completedAt: params.completedAt,
                  taskId: params.taskId,
                },
              },
            },
            targetMatchedMessageId !== undefined ? { messageId: targetMatchedMessageId } : undefined,
          )
        : false;

  // Fallback: no matching tool-invocation was found in the current message
  // list (can happen if the initial run's message list was cleared, e.g.
  // because the task completed after the process restarted and hooks were
  // reattached without the original call). Append a standalone message
  // so memory still records the result, even if it means a duplicate entry
  // for that toolCallId. When a foreign task already owns `params.toolCallId`
  // in `messageList`, append an unmerged assistant invocation directly so
  // `MessageList.add` cannot merge a `role: 'tool'` result into the foreign turn.
  if (!updated && !updatedTarget) {
    if (primaryForeignSeen) {
      messageList.add(
        [
          {
            id: deps.generateId?.() ?? globalThis.crypto.randomUUID(),
            role: 'assistant' as const,
            createdAt: new Date(),
            content: {
              format: 2 as const,
              parts: [primaryPart],
              metadata: primaryMeta,
            },
          },
        ],
        'response',
        { merge: false },
      );
    } else {
      if (params.runId !== deps.currentRunId || deps.hasResumeData) {
        messageList.add(
          [
            {
              role: 'tool' as const,
              type: 'tool-call',
              id: deps.generateId?.() ?? globalThis.crypto.randomUUID(),
              createdAt: new Date(),
              content: [
                {
                  type: 'tool-call' as const,
                  toolCallId: params.toolCallId,
                  toolName: params.toolName,
                  args: transformed.transcriptArgs,
                },
              ],
            },
          ],
          'response',
        );
      }
      messageList.add(
        [
          {
            role: 'tool' as const,
            content: [
              {
                type: 'tool-result' as const,
                toolCallId: params.toolCallId,
                toolName: params.toolName,
                result: storedToolResult(transformed.transcriptResult),
                isError: failed,
                providerOptions: providerMetadata,
              },
            ],
          },
        ],
        'response',
      );
    }
  }

  await deps.flush();
}

/** Lifecycle payload delivered by the background-task manager's onExecution hook. */
export interface BackgroundToolExecutionParams {
  toolCallId: string;
  toolName: string;
  runId: string;
  taskId: string;
  startedAt: Date;
  suspendedAt?: Date;
  suspendPayload?: unknown;
}

/** A `tool-call-suspended` chunk, as handed to the run's tool payload transform. */
export interface BackgroundSuspensionChunk {
  type: 'tool-call-suspended';
  runId: string;
  payload: { toolCallId: string; toolName: string; args: unknown; suspendPayload: unknown };
  metadata?: Record<string, any>;
}

/**
 * Shared background-task execution injector: records the task's lifecycle on
 * the assistant message that holds the tool call. While the task is suspended
 * the tool call carries a `suspendedTools[toolCallId]` entry (the same shape
 * as a foreground suspension, plus `taskId` and `suspendedAt`), so a client
 * that reloads the thread can still see and answer the open request. The
 * entry's args and payload go through the run's transcript transform, as a
 * foreground suspension's do. When the manager reports the task running again
 * (resume) or cancels it, the entry this task wrote is removed. Returns
 * whether that entry changed, so an engine that doesn't flush every lifecycle
 * update knows it must flush now.
 */
export async function applyBackgroundToolExecution(deps: {
  params: BackgroundToolExecutionParams;
  /** Tool args with `_background` removed. */
  args: unknown;
  messageList: MessageList;
  /** Applies the run's tool payload transform to a chunk. */
  transformChunk: (chunk: BackgroundSuspensionChunk) => Promise<BackgroundSuspensionChunk>;
}): Promise<boolean> {
  const { params, messageList } = deps;
  messageList.updateMessageMetadataByToolCallId(params.toolCallId, {
    mode: 'stream',
    backgroundTasks: {
      [params.toolCallId]: {
        startedAt: params.startedAt,
        suspendedAt: params.suspendedAt,
        taskId: params.taskId,
      },
    },
  });

  if (!params.suspendedAt) {
    return writeSuspendedToolEntry(messageList, params.toolCallId, params.taskId, undefined);
  }

  const { metadata } = await deps.transformChunk({
    type: 'tool-call-suspended',
    runId: params.runId,
    payload: {
      toolCallId: params.toolCallId,
      toolName: params.toolName,
      args: deps.args,
      suspendPayload: params.suspendPayload,
    },
  });
  const inputTransform = getTransformedToolPayload(metadata, 'transcript', 'input-available');
  const suspendTransform = getTransformedToolPayload(metadata, 'transcript', 'suspend');
  return writeSuspendedToolEntry(messageList, params.toolCallId, params.taskId, {
    toolCallId: params.toolCallId,
    toolName: params.toolName,
    args: hasTransformedToolPayload(inputTransform)
      ? inputTransform.transformed
      : hasTransformedToolPayload(suspendTransform)
        ? suspendTransform.transformed
        : deps.args,
    type: 'suspension',
    suspendPayload: hasTransformedToolPayload(suspendTransform) ? suspendTransform.transformed : params.suspendPayload,
    ...(metadata ? { metadata } : {}),
    runId: params.runId,
    taskId: params.taskId,
    suspendedAt: params.suspendedAt,
  });
}

/**
 * Sets (entry given) or removes (entry undefined) this task's
 * `suspendedTools[toolCallId]` entry on the newest assistant message holding
 * the tool call. A set merges over an existing entry so fields written by the
 * foreground suspension (e.g. `resumeSchema`) survive. A removal only drops an
 * entry owned by `taskId`: providers reuse tool-call ids across turns, so an
 * entry for another dispatch is left alone. Returns whether anything changed.
 */
function writeSuspendedToolEntry(
  messageList: MessageList,
  toolCallId: string,
  taskId: string | undefined,
  entry: Record<string, unknown> | undefined,
): boolean {
  const message = [...messageList.get.all.db()]
    .reverse()
    .find(
      m =>
        m.role === 'assistant' &&
        m.content?.parts?.some(p => p.type === 'tool-invocation' && p.toolInvocation?.toolCallId === toolCallId),
    );
  if (!message) return false;
  const existing = ((message.content.metadata as Record<string, any> | undefined)?.suspendedTools ?? {}) as Record<
    string,
    Record<string, unknown>
  >;
  const current = existing[toolCallId];

  if (entry) {
    messageList.updateMessageMetadataByToolCallId(toolCallId, {
      suspendedTools: { ...existing, [toolCallId]: { ...current, ...entry } },
    });
    return true;
  }

  if (!current || current.taskId !== taskId) return false;
  const { [toolCallId]: _removed, ...rest } = existing;
  messageList.updateMessageMetadataByToolCallId(toolCallId, {
    suspendedTools: Object.keys(rest).length > 0 ? rest : undefined,
  });
  return true;
}
