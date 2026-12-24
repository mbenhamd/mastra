/**
 * EventedAgent - A durable agent that executes steps through event workers.
 *
 * EventedAgent extends DurableAgent and overrides the execution strategy to use
 * the evented workflow engine. stream() returns without awaiting execution,
 * while the run's completion promise is tracked for safe suspension/resume.
 * Events are streamed via pubsub as the workflow executes.
 */

import type { PubSub } from '../../events/pubsub';
import { reachesOtherProcesses } from '../../events/reach';
import { createObservabilityContext } from '../../observability';
import { isUndispatched } from '../../workflows/evented/helpers';
import type { ShouldPersistSnapshotFn, WorkflowFinishCallbackResult } from '../../workflows/types';
import { agentThreadStreamRuntime } from '../thread-stream-runtime';
import type { ToolsInput } from '../types';

import { DurableAgent } from './durable-agent';
import type { DurableAgentConfig } from './durable-agent';
import {
  DurableExecutionFenceError,
  EXECUTION_UNVERIFIED_ERROR_ID,
  getExecutionClaim,
  setExecutionClaim,
} from './execution-fence';
import { getGlobalRunRegistryEntry, pinGlobalRunRegistryEntry, unpinGlobalRunRegistryEntry } from './run-registry';
import type { DurableAgenticWorkflowInput } from './types';
import { defaultShouldPersistSnapshot } from './workflows/create-durable-agentic-workflow';

/**
 * Configuration for EventedAgent - wraps an existing Agent with fire-and-forget execution
 */
export interface EventedAgentConfig<
  TAgentId extends string = string,
  TTools extends ToolsInput = ToolsInput,
  TOutput = undefined,
> extends DurableAgentConfig<TAgentId, TTools, TOutput> {}

/**
 * EventedAgent extends DurableAgent to use fire-and-forget execution.
 *
 * This agent type uses the built-in evented workflow engine, which is useful when:
 * - You don't need an external execution engine (like Inngest)
 * - You want fire-and-forget execution with pubsub streaming
 * - You need resumable streams with event caching
 * - You need runs to survive process death: an active run can be picked up by
 *   a fresh process over the same storage via `recover(runId)` /
 *   `recoverActiveRuns()` (running step state is persisted before execution)
 *
 * The key difference from DurableAgent is the execution strategy:
 * - DurableAgent: Runs workflow steps in-process via createRun + start.
 * - EventedAgent: Steps execute via events on `mastra.pubsub`, so any worker
 *   sharing that bus can process them. The agent's stream follows
 *   `mastra.pubsub`, so streaming, suspend/resume, and finish events work even
 *   when the agent was constructed with its own pubsub. Execution is tracked
 *   in the background so resume waits for suspension persistence.
 *
 * Register the EventedAgent on a `Mastra` instance (with storage) to get
 * evented execution — the evented engine needs the host's pubsub, storage,
 * and event workers. Without a host, the agent falls back to the default
 * in-process engine (with a warning), preserving the released behavior of a
 * standalone evented agent. Recovery entry points (`recover`,
 * `listActiveRuns`, `recoverActiveRuns`) still require a host and throw
 * directly without one.
 *
 * @example
 * ```typescript
 * import { Mastra } from '@mastra/core';
 * import { Agent } from '@mastra/core/agent';
 * import { EventedAgent } from '@mastra/core/agent/durable';
 *
 * const agent = new Agent({
 *   id: 'my-agent',
 *   instructions: 'You are a helpful assistant',
 *   model: openai('gpt-4'),
 * });
 *
 * const eventedAgent = new EventedAgent({ agent });
 *
 * // Register on a Mastra host to get evented execution (a hostless agent
 * // falls back to the default in-process engine).
 * const mastra = new Mastra({
 *   agents: { myAgent: eventedAgent },
 *   storage: new LibSQLStore({ url: 'file:mastra.db' }),
 * });
 *
 * const { output, runId, cleanup } = await eventedAgent.stream('Hello!');
 * const text = await output.text;
 * cleanup();
 *
 * // After a crash/restart, a fresh process over the same storage can resume:
 * // await eventedAgent.recoverActiveRuns();
 * ```
 */
export class EventedAgent<
  TAgentId extends string = string,
  TTools extends ToolsInput = ToolsInput,
  TOutput = undefined,
> extends DurableAgent<TAgentId, TTools, TOutput> {
  /**
   * Create a new EventedAgent that wraps an existing Agent
   */
  constructor(config: EventedAgentConfig<TAgentId, TTools, TOutput>) {
    super(config);
  }

  /**
   * EventedAgent runs the durable agentic loop on the evented execution
   * engine (pubsub + WorkflowEventProcessor) instead of the default
   * in-process engine.
   * @internal
   */
  protected static override readonly executionEngine = 'evented' as const;
  protected override get workflowEngine(): 'default' | 'evented' {
    return 'evented';
  }

  /**
   * Behind a broker another worker may have ended the open step already, so the
   * worker that handles its failure ends it.
   */
  protected override endsStepOnRunError(pubsub: PubSub | undefined): boolean {
    return this.resolveWorkflowEngine() !== 'evented' || !pubsub || !reachesOtherProcesses(pubsub);
  }

  /**
   * EventedAgent owns its snapshot-persistence policy and always persists the
   * full set (`pending | paused | suspended | running`), ignoring any
   * user-supplied `shouldPersistSnapshot`.
   *
   * This is structural, not a default: the evented engine's initial `running`
   * write creates the base snapshot row that later suspend-merges build on,
   * and the fire-and-forget model coordinates workers through storage rather
   * than in-process state. Skipping `running` would break suspension and
   * multi-worker coordination.
   *
   * @internal
   */
  protected override resolveShouldPersistSnapshot(): ShouldPersistSnapshotFn {
    return defaultShouldPersistSnapshot;
  }

  /**
   * EventedAgent ignores user-supplied persistence policies (see
   * {@link EventedAgent.resolveShouldPersistSnapshot}), so instead of probing
   * the predicate, warn that it has no effect.
   *
   * @internal
   */
  protected override warnOnRiskyPersistencePolicy(): void {
    if (this.userShouldPersistSnapshot) {
      this.guardrailLogger?.warn(
        `EventedAgent '${this.id}': ignoring the shouldPersistSnapshot option. ` +
          `The evented engine requires the full snapshot set (pending|paused|suspended|running) — ` +
          `the initial 'running' write creates the base row that suspend-merges and multi-worker coordination build on.`,
      );
    }
  }

  /**
   * Execute the durable workflow against the restored evented engine.
   *
   * Awaits the native `run.start()` promise, which resolves on
   * `workflows-finish`. The caller already runs `executeWorkflow()` in the
   * background (see `DurableAgent.stream()`), so the public stream stays
   * asynchronous while this promise is the finish receipt `resume()` /
   * `generate()` wait on. Terminal writes (the failed/tripwire ERROR event and
   * terminal snapshot cleanup) go through `settleExecution`, so they happen
   * only while this segment still owns the run.
   *
   * @param runId - The unique run ID
   * @param workflowInput - The serialized workflow input
   * @internal
   */
  // The evented engine may resolve before the suspended snapshot lands, so
  // closeOnSuspend keeps closing on the SUSPENDED event. A run that fell back
  // to the default engine returns only after it is saved (upstream).
  protected override get suspendPersistedOnReturn(): boolean {
    return this.resolveWorkflowEngine() === 'default';
  }

  // Workers elsewhere run the steps when this process runs none (e.g. `workers: false`).
  // Read after the run started its local workers, if it has any.
  protected override get executesStepsLocally(): boolean {
    return (
      this.resolveWorkflowEngine() === 'default' || (this.getMastraInstance()?.__hasLocalWorkflowExecution() ?? true)
    );
  }

  #warnedUnfencedSharedExecution = false;

  protected override async executeWorkflow(
    runId: string,
    workflowInput: DurableAgenticWorkflowInput,
  ): Promise<{ status?: string } | void> {
    // Pin the active segment's entry against TTL/capacity eviction (fork) and
    // capture its execution fence now: a later resume() replaces the registry's
    // fence before this segment's background promise settles (upstream).
    const entry = pinGlobalRunRegistryEntry(runId, this.getMastraInstance());
    const executionFence = entry?.executionFence;
    const pubsub = this.getMastraInstance()?.pubsub ?? this.getPubSub();
    const sharedTransport =
      this.resolveWorkflowEngine() === 'evented' && pubsub !== undefined && reachesOtherProcesses(pubsub);
    const sharedExecution = sharedTransport && executionFence?.generation !== undefined;
    if (entry) entry.eventedExecution = sharedExecution;
    let result: { status?: string; error?: unknown } | undefined;
    let dispatched = false;
    let threadLeaseClaimed = false;
    let threadId: string | undefined;
    let resourceId: string | undefined;
    try {
      if (sharedTransport && !sharedExecution && !this.#warnedUnfencedSharedExecution) {
        this.#warnedUnfencedSharedExecution = true;
        this.guardrailLogger?.warn(
          `EventedAgent '${this.id}': shared execution without storage-backed run fencing keeps its existing ` +
            'behavior: API shutdown or loss can interrupt remote workers. Use a shared fencing-capable storage adapter ' +
            'to keep workers running independently of the API process.',
        );
      }
      const workflow = this.getWorkflow();
      // The evented engine executes via pubsub events consumed by in-process
      // workers — without them `run.start()` never resolves (it waits on the
      // `workflows-finish` topic). Idempotent; a no-op when the server has
      // already booted the workers.
      await this.ensureEngineWorkersStarted();
      // Populate the run row's resourceId column so storage-level resource
      // filters (listSuspendedRuns / listActiveRuns) can narrow the query.
      const memoryInfo = (
        workflowInput.messageListState as { memoryInfo?: { threadId?: string; resourceId?: string } } | undefined
      )?.memoryInfo;
      threadId = workflowInput.state?.threadId ?? memoryInfo?.threadId;
      resourceId = workflowInput.state?.resourceId ?? memoryInfo?.resourceId;
      if (sharedExecution && pubsub && entry?.requestContext && executionFence && threadId) {
        await agentThreadStreamRuntime.claimDurableThreadLease(
          pubsub,
          runId,
          threadId,
          resourceId,
          executionFence.generation,
          executionFence.executionId,
          true,
        );
        threadLeaseClaimed = true;
        // A takeover can supersede this execution while the thread lease is contended.
        try {
          await executionFence.verify();
        } catch (verifyError) {
          threadLeaseClaimed = false;
          await agentThreadStreamRuntime
            .abandonDurableThreadLease(
              pubsub,
              runId,
              threadId,
              resourceId,
              executionFence.generation,
              executionFence.executionId,
            )
            .catch(releaseError =>
              this.logger.warn('Failed to release thread lease after losing execution ownership', {
                runId,
                error: releaseError,
              }),
            );
          throw verifyError;
        }
        // Keep the thread stream the start recorded before dispatch, unless a later execution's claim replaced it.
        const recorded = getExecutionClaim(entry.requestContext, runId);
        setExecutionClaim(entry.requestContext, runId, {
          ...executionFence.claim,
          ...(recorded?.executionId === executionFence.executionId && recorded.threadStream
            ? { threadStream: recorded.threadStream }
            : {}),
          threadId,
          resourceId,
        });
      }
      // Note: unlike the default engine, evented `createRun` accepts no
      // `pubsub` — the engine always publishes on `mastra.pubsub` so any
      // worker in a fleet can execute a step. The agent's stream still sees
      // those events because its CachingPubSub follows `mastra.pubsub` as its
      // source (wired at registration; see #ensurePubsubInitialized).
      //
      // On the hostless fallback (default engine, see resolveWorkflowEngine)
      // there is no `mastra.pubsub`: the default engine publishes on the
      // pubsub handed to `createRun`, so pass the agent's own transport —
      // otherwise the caller's stream never sees a single event and hangs.
      // This mirrors the previously shipped standalone behavior.
      const run = await workflow.createRun({
        runId,
        resourceId,
        ...(this.resolveWorkflowEngine() === 'default'
          ? { pubsub: this.fenceRunPubSub(executionFence, entry?.abortController) }
          : {}),
      });
      // Preserve the caller's request context and parent the workflow segment
      // under the AGENT_RUN span created during durable preparation.
      dispatched = true;
      // On the default-engine fallback the suspension is announced only once it is saved (#26435).
      result = await this.withSuspensionAfterPersist(runId, () =>
        run.start({
          inputData: workflowInput,
          requestContext: entry?.requestContext,
          actor: workflowInput.options?.actor,
          ...(workflowInput.signalsStored ? { outputOptions: { includeState: true } } : {}),
          ...createObservabilityContext({ currentSpan: entry?.agentSpan }),
        }),
      );
    } catch (error) {
      unpinGlobalRunRegistryEntry(runId, workflowInput.runtimeBindingId, entry);
      if (sharedExecution && dispatched && !isUndispatched(error)) {
        executionFence?.detach();
        // A claim released with no successor leaves nobody to publish to this run's stream, so end it here
        // without touching run state. After a takeover the successor publishes on the same topic.
        if (error instanceof DurableExecutionFenceError && error.id === EXECUTION_UNVERIFIED_ERROR_ID) {
          await this.emitError(runId, error, executionFence?.generation).catch(publishError =>
            this.logger.warn(`Failed to publish error event for run ${runId}`, { runId, error: publishError }),
          );
          return;
        }
        this.getMastraInstance()
          ?.getLogger()
          ?.warn('Evented durable observer disconnected; workers retain settlement authority', {
            runId,
            error,
          });
        return;
      }
      if (threadLeaseClaimed && pubsub && executionFence && threadId) {
        await agentThreadStreamRuntime
          .abandonDurableThreadLease(
            pubsub,
            runId,
            threadId,
            resourceId,
            executionFence.generation,
            executionFence.executionId,
          )
          .catch(releaseError =>
            this.logger.warn('Failed to release thread lease after failed evented setup', {
              runId,
              error: releaseError,
            }),
          );
      }
      await this.discardRestartableStart(runId, workflowInput.agentId);
      // settleExecution never rejects: a pubsub that refuses the publish during
      // shutdown must not turn the run's own failure into a rejection (#24071).
      await this.settleExecution(runId, executionFence, {
        error: this.workflowExecutionError(error, 'Workflow execution failed'),
      });
      return;
    }
    if (sharedExecution) {
      executionFence?.detach();
      return;
    }
    // A failure the loop itself didn't catch resolves (not rejects) with
    // status 'failed' — publish an ERROR event, otherwise the caller's stream
    // never terminates (#17727's idle-start gap on the evented transport).
    // Non-suspended terminal runs also drop their snapshots so they stop being
    // re-driven by recoverActiveRuns() (#22209). If the process dies before
    // this fires, the recover path performs the same cleanup.
    await this.settleExecution(runId, executionFence, {
      status: result?.status,
      error: this.terminalWorkflowError(result, 'Workflow execution failed'),
      ...(workflowInput.signalsStored ? { state: (result as { state?: unknown } | undefined)?.state } : {}),
    });
    return result;
  }

  protected override async onDurableWorkflowFinish(result: WorkflowFinishCallbackResult): Promise<void> {
    // Capture the exact pin identity before terminal cleanup can remove the
    // registry entry. Older/custom workflow callbacks may omit getInitData().
    let runtimeBindingId = getGlobalRunRegistryEntry(result.runId, this.getMastraInstance())?.runtimeBindingId;
    if (typeof result.getInitData === 'function') {
      runtimeBindingId =
        (result.getInitData() as DurableAgenticWorkflowInput | undefined)?.runtimeBindingId ?? runtimeBindingId;
    }
    try {
      await super.onDurableWorkflowFinish(result);
    } finally {
      unpinGlobalRunRegistryEntry(result.runId, runtimeBindingId);
    }
  }
}

/**
 * Check if an object is an EventedAgent class instance
 */
export function isEventedAgentClass(obj: any): obj is EventedAgent {
  return obj instanceof EventedAgent;
}
