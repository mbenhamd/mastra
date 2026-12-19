import { z } from 'zod/v4';
import type { ActorSignal, MastraFGAPermissionInput } from '../../../auth/ee';
import type { BackgroundTaskManager } from '../../../background-tasks';
import type { AgentBackgroundConfig } from '../../../background-tasks/types';
import type { SystemMessage } from '../../../llm';
import { hydrateSuspendedStreamState } from '../../../loop/suspended-stream-state';
import type { AgentLoopResumeClaim, ToolCallConcurrency } from '../../../loop/types';
import { createRunScope } from '../../../mastra/run-scope';
import type { MastraMemory } from '../../../memory/memory';
import { checkThreadFGA } from '../../../memory/thread-fga';
import type { MemoryConfigInternal, StorageThreadType } from '../../../memory/types';
import type { Span, SpanType } from '../../../observability';
import { InternalSpans } from '../../../observability';
import type { RequestContext } from '../../../request-context';
import { MastraModelOutput } from '../../../stream';
import type { RequireToolApproval, ToolPayloadTransformPolicy } from '../../../tools';
import { createEventedWorkflow, createWorkflow as createDirectWorkflow } from '../../../workflows/create';
import type { Workspace } from '../../../workspace/workspace';
import type { InnerAgentExecutionOptions } from '../../agent.types';
import type { MastraDBMessage } from '../../message-list';
import type { SaveQueueManager } from '../../save-queue';
import type { PendingSignalListener, CreatedAgentSignal } from '../../signals';
import type { AgentStreamPublisher } from '../../streams/publisher';
import type { AgentMethodType } from '../../types';
import { createMapResultsStep } from './map-results-step';
import { createPrepareMemoryStep } from './prepare-memory-step';
import { createPrepareToolsStep } from './prepare-tools-step';
import { INITIAL_SIGNAL_ECHOES_KEY } from './run-scope-keys';
import type { AgentCapabilities } from './schema';
import { createStreamStep } from './stream-step';

interface CreatePrepareStreamWorkflowOptions<OUTPUT = undefined> {
  capabilities: AgentCapabilities;
  options: InnerAgentExecutionOptions<OUTPUT>;
  threadFromArgs?: (Partial<StorageThreadType> & { id: string }) | undefined;
  resourceId?: string;
  runId: string;
  requestContext: RequestContext;
  agentSpan?: Span<SpanType.AGENT_RUN>;
  methodType: AgentMethodType;
  instructions: SystemMessage;
  /** MCP server guidance to include as a separate system message. */
  mcpServerGuidance?: string;
  memoryConfig?: MemoryConfigInternal;
  memory?: MastraMemory;
  returnScorerData?: boolean;
  saveQueueManager?: SaveQueueManager;
  requireToolApproval?: RequireToolApproval;
  toolCallConcurrency?: ToolCallConcurrency;
  eagerToolExecution?: boolean;
  streamPublisher?: AgentStreamPublisher;
  resumeContext?: {
    resumeData: any;
    snapshot: any;
    claim?: AgentLoopResumeClaim;
  };
  agentId: string;
  actor?: ActorSignal;
  agentVersionId?: string;
  resolvedScopes?: string[];
  agentName?: string;
  toolCallId?: string;
  /** Persisted conversation behind the exact suspended tool call being resumed. */
  processorResumeMessages?: MastraDBMessage[];
  workspace?: Workspace;
  backgroundTaskManager?: BackgroundTaskManager;
  agentBackgroundConfig?: AgentBackgroundConfig;
  toolPayloadTransform?: ToolPayloadTransformPolicy;
  /**
   * When true, the in-loop `backgroundTaskCheckStep` skips its wait for
   * running tasks. Used when an outer caller (e.g. `agent.streamUntilIdle`)
   * drives continuation from outside the loop.
   */
  skipBgTaskWait?: boolean;
  drainPendingSignals?: (runId: string, scope?: 'pending' | 'pre-run') => CreatedAgentSignal[];
  /** Fork (PF-348): signal echoes replayed into the first LLM iteration of this run. */
  initialSignalEchoes?: CreatedAgentSignal[];
  subscribePendingSignals?: (runId: string, listener: PendingSignalListener) => () => void;
}

export function createPrepareStreamWorkflow<OUTPUT = undefined>({
  capabilities,
  options,
  threadFromArgs,
  resourceId,
  runId,
  requestContext,
  agentSpan,
  methodType,
  instructions,
  mcpServerGuidance,
  memoryConfig,
  memory,
  returnScorerData,
  saveQueueManager,
  requireToolApproval,
  toolCallConcurrency,
  eagerToolExecution,
  streamPublisher,
  resumeContext,
  agentId,
  actor,
  agentVersionId,
  resolvedScopes,
  agentName,
  toolCallId,
  processorResumeMessages,
  workspace,
  backgroundTaskManager,
  agentBackgroundConfig,
  toolPayloadTransform,
  skipBgTaskWait,
  drainPendingSignals,
  initialSignalEchoes,
  subscribePendingSignals,
}: CreatePrepareStreamWorkflowOptions<OUTPUT>) {
  // Per-run scope shared between prepare-stream steps. Class instances
  // (MessageList, Tools), Maps, and closures live here instead of step
  // outputs — see ./run-scope.ts.
  //
  // This scope is a closure local to this workflow factory and is NOT
  // registered with `Mastra.__createRunScope`. The agentic-loop workflow uses
  // a separate runId-keyed scope on the Mastra instance (created via
  // `__registerInternalWorkflow`); the bridge between them is
  // `hydrateRunScopeFromInternal` in `loop/workflows/stream.ts`, which copies
  // bootstrap state from `_internal` into the Mastra scope after the loop
  // workflow registers. Prepare-stream and the agentic loop deliberately do
  // not share runtime state — each owns its own per-run scratch space.
  const runScope = createRunScope();
  if (initialSignalEchoes?.length) {
    runScope.set(INITIAL_SIGNAL_ECHOES_KEY, initialSignalEchoes);
  }
  // Keyed by permission and thread: approval for one thread must not cover another.
  const memoryAuthorizationChecks = new Map<string, Promise<void>>();
  const authorizeMemory = (permission: MastraFGAPermissionInput, threadId: string) => {
    const key = JSON.stringify([permission, threadId]);
    const existingCheck = memoryAuthorizationChecks.get(key);
    if (existingCheck) return existingCheck;

    const check = checkThreadFGA({
      mastra: capabilities.mastra,
      user: requestContext.get('user'),
      threadId,
      resourceId,
      agentId,
      requestContext,
      permission,
      actor,
    }).catch(error => {
      memoryAuthorizationChecks.delete(key);
      throw error;
    });
    memoryAuthorizationChecks.set(key, check);
    return check;
  };

  // Hydrated once: prepare-tools-step restores processor-loaded tools from the
  // suspended transcript, and stream-step resumes the loop from it.
  let resumeSnapshot: Promise<any> | undefined;
  const getResumeSnapshot = resumeContext
    ? () =>
        (resumeSnapshot ??= hydrateSuspendedStreamState(resumeContext.snapshot, memory, {
          logger: capabilities.logger,
          runId,
        }))
    : undefined;

  const prepareToolsStep = createPrepareToolsStep({
    capabilities,
    options,
    threadFromArgs,
    resourceId,
    runId,
    requestContext,
    agentSpan,
    methodType,
    memory,
    isResume: !!resumeContext,
    backgroundTaskEnabled: backgroundTaskManager?.config?.enabled,
    ...(processorResumeMessages !== undefined ? { processorResumeMessages } : {}),
    getResumeSnapshot,
    runScope,
  });

  const prepareMemoryStep = createPrepareMemoryStep({
    capabilities,
    options,
    threadFromArgs,
    resourceId,
    runId,
    requestContext,
    methodType,
    instructions,
    mcpServerGuidance,
    memoryConfig,
    memory,
    resumeContext,
    isResume: !!resumeContext,
    authorizeMemory,
    runScope,
  });

  const streamStep = createStreamStep({
    capabilities,
    runId,
    returnScorerData,
    requireToolApproval,
    toolCallConcurrency,
    eagerToolExecution,
    streamPublisher,
    resumeContext,
    getResumeSnapshot,
    agentId,
    agentVersionId,
    resolvedScopes,
    agentName,
    toolCallId,
    methodType,
    saveQueueManager,
    memoryConfig,
    memory,
    resourceId,
    autoResumeSuspendedTools: options.autoResumeSuspendedTools,
    workspace,
    backgroundTaskManager,
    agentBackgroundConfig,
    toolPayloadTransform,
    toolHooks: capabilities.resolveToolHooks(options.hooks),
    skipBgTaskWait,
    drainPendingSignals,
    subscribePendingSignals,
    runScope,
  });

  const mapResultsStep = createMapResultsStep({
    capabilities,
    options,
    resourceId,
    threadId: threadFromArgs?.id,
    runId,
    requestContext,
    memory,
    memoryConfig,
    agentSpan,
    agentId,
    agentVersionId,
    resolvedScopes,
    methodType,
    saveQueueManager,
    authorizeMemory,
    runScope,
  });

  // Internal toggle: the default is direct (in-process) execution which avoids
  // the requestContext serialisation cycle (toJSON → reconstruct) that drops
  // non-serialisable values (functions, circular-ref objects like the controller
  // context). Set MASTRA_EVENTED_EXECUTION=true to opt in to the evented
  // workflow engine for cross-process coordination via pubsub.
  const useEventedExecution = process.env.MASTRA_EVENTED_EXECUTION === 'true';
  const factory = useEventedExecution ? createEventedWorkflow : createDirectWorkflow;

  return factory({
    id: 'execution-workflow',
    inputSchema: z.object({}),
    outputSchema: z.instanceof(MastraModelOutput<OUTPUT>),
    steps: [prepareToolsStep, prepareMemoryStep, streamStep],
    options: {
      ...(useEventedExecution ? {} : { executionMode: 'transient' as const }),
      tracingPolicy: {
        internal: InternalSpans.WORKFLOW,
      },
      // This is an internal, non-resumable workflow created per agent generate/stream call.
      // Direct execution is transient and performs no lifecycle storage I/O. Evented execution
      // must stay durable for dispatch, so it retains the no-write policy and cleanup below.
      shouldPersistSnapshot: () => false,
      // Never stored, so only the agent call that owns it can cancel it.
      localCancellationOnly: true,
      validateInputs: false,
    },
  })
    .parallel([prepareToolsStep, prepareMemoryStep])
    .map(mapResultsStep)
    .then(streamStep)
    .commit();
}
