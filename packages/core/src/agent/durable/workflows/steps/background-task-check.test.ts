import { afterEach, describe, expect, it, vi } from 'vitest';
import { EventEmitterPubSub } from '../../../../events/event-emitter';
import { PUBSUB_SYMBOL } from '../../../../workflows/constants';
import { createWorkflow } from '../../../../workflows/create';
import { globalRunRegistry } from '../../run-registry';
import { createDurableBackgroundTaskCheckStep } from './background-task-check';

vi.mock('../../../../workflows', () => ({
  createStep: (config: unknown) => config,
}));

function makeRunningTask(id: string) {
  return {
    id,
    toolName: 'dummy',
    toolCallId: id,
    runId: 'run-1',
    agentId: 'a1',
    status: 'running' as const,
    retryCount: 0,
    maxRetries: 0,
    timeoutMs: 1000,
    createdAt: new Date(),
    args: {},
  };
}

function baseInput() {
  return {
    stepResult: { isContinued: false },
    output: { text: '', toolCalls: [], toolResults: [] },
  };
}

function setupRegistry({
  skipBgTaskWait,
  waitTimeoutMs,
  runningTasks = [makeRunningTask('t1')],
}: {
  skipBgTaskWait?: boolean;
  waitTimeoutMs?: number;
  runningTasks?: ReturnType<typeof makeRunningTask>[];
}) {
  const listTasks = vi.fn(async () => ({ tasks: runningTasks, total: runningTasks.length }));
  const waitForNextTask = vi.fn(async () => runningTasks[0]);

  const bgManager = { listTasks, waitForNextTask, config: {} } as any;

  const runId = 'run-1';
  const runtimeBindingId = 'binding-run-1';
  const agentId = 'a1';

  globalRunRegistry.set(runId, {
    runtimeBindingId,
    backgroundTaskManager: bgManager,
    backgroundTasksConfig: waitTimeoutMs ? { waitTimeoutMs } : undefined,
    tools: {},
    model: {} as any,
  } as any);

  const getInitData = () => () => ({
    runId,
    runtimeBindingId,
    agentId,
    options: skipBgTaskWait ? { skipBgTaskWait } : undefined,
    state: { threadId: 'thread-1', resourceId: 'user-1' },
  });

  return { listTasks, waitForNextTask, getInitData, runId };
}

afterEach(() => {
  globalRunRegistry.delete('run-1');
});

describe('createDurableBackgroundTaskCheckStep', () => {
  it('fails closed when a built-in durable run loses its runtime registry entry', async () => {
    const step = createDurableBackgroundTaskCheckStep();
    const runId = 'missing-runtime';
    const execute = () =>
      (step as any).execute({
        inputData: baseInput(),
        retryCount: 0,
        getInitData: () => ({
          runId,
          runtimeBindingId: 'missing-runtime-binding',
          agentId: 'a1',
          runtimeResolution: 'registry-required',
        }),
        // The remote-listener bootstrap must not seed a placeholder that
        // bypasses the built-in runtime's fail-closed registry check.
        [PUBSUB_SYMBOL]: {},
      });

    await expect(execute()).rejects.toMatchObject({ id: 'DURABLE_AGENT_RUNTIME_REGISTRY_MISSING' });

    globalRunRegistry.set(runId, {
      isPlaceholder: true,
      runtimeBindingId: 'missing-runtime-binding',
    } as any);
    await expect(execute()).rejects.toMatchObject({ id: 'DURABLE_AGENT_RUNTIME_REGISTRY_MISSING' });
    globalRunRegistry.delete(runId);
  });

  it('installs the replayed abort listener before checking background tasks', async () => {
    const { getInitData, runId } = setupRegistry({ runningTasks: [] });
    const pubsub = new EventEmitterPubSub();

    try {
      const step = createDurableBackgroundTaskCheckStep();
      await (step as any).execute({
        inputData: baseInput(),
        retryCount: 0,
        getInitData: getInitData(),
        [PUBSUB_SYMBOL]: pubsub,
      });

      expect(globalRunRegistry.get(runId)?.remoteAbortListener).toBeDefined();
    } finally {
      globalRunRegistry.delete(runId);
      await pubsub.close();
    }
  });

  it('leaves no placeholder or subscription behind for a run without a runtime binding', async () => {
    const runId = 'run-unbound';
    const pubsub = { subscribeWithReplay: vi.fn(), unsubscribe: vi.fn() };
    const input = baseInput();

    const result = await (createDurableBackgroundTaskCheckStep() as any).execute({
      inputData: input,
      retryCount: 0,
      getInitData: () => ({ runId, agentId: 'a1' }),
      [PUBSUB_SYMBOL]: pubsub,
    });

    expect(result).toBe(input);
    expect(pubsub.subscribeWithReplay).not.toHaveBeenCalled();
    expect(globalRunRegistry.has(runId)).toBe(false);
  });

  it('passes through unchanged when no manager is configured', async () => {
    const runId = 'run-no-mgr';
    const runtimeBindingId = 'binding-no-mgr';
    globalRunRegistry.set(runId, { runtimeBindingId, tools: {}, model: {} as any } as any);

    const step = createDurableBackgroundTaskCheckStep();
    const input = baseInput();
    const result = await (step as any).execute({
      inputData: input,
      retryCount: 0,
      getInitData: () => ({ runId, runtimeBindingId, agentId: 'a1' }),
    });

    expect(result).toBe(input);
    globalRunRegistry.delete(runId);
  });

  it.each(['error', 'other'])(
    'does not revive terminal %s signal-discard state when a background task completes',
    async reason => {
      const { listTasks, waitForNextTask } = setupRegistry({});
      let complete!: () => void;
      const completion = new Promise<void>(resolve => {
        complete = resolve;
      });
      waitForNextTask.mockImplementationOnce(async () => {
        queueMicrotask(complete);
        await completion;
        return makeRunningTask('t1');
      });
      const step = createDurableBackgroundTaskCheckStep();
      const workflow = createWorkflow({
        id: 'terminal-background-check',
        inputSchema: step.inputSchema,
        outputSchema: step.outputSchema,
      })
        .then(step)
        .commit();
      const run = await workflow.createRun();
      const input = {
        ...baseInput(),
        runId: 'run-1',
        agentId: 'a1',
        stepResult: { reason, isContinued: false, signalPreempted: true },
      };
      const result = await run.start({ inputData: input });
      if (result.status !== 'success') throw new Error(`Background check failed: ${result.status}`);
      expect(result.result).toEqual(input);
      expect(listTasks).not.toHaveBeenCalled();
      expect(waitForNextTask).not.toHaveBeenCalled();
    },
  );

  it('passes through unchanged when there are no running tasks', async () => {
    const { waitForNextTask, getInitData } = setupRegistry({ runningTasks: [] });
    const step = createDurableBackgroundTaskCheckStep();

    const input = baseInput();
    const result = await (step as any).execute({
      inputData: input,
      retryCount: 0,
      getInitData: getInitData(),
    });

    expect(result).toBe(input);
    expect(waitForNextTask).not.toHaveBeenCalled();
  });

  it('skips the in-loop wait when skipBgTaskWait is set and flags pending', async () => {
    const { waitForNextTask, getInitData } = setupRegistry({
      skipBgTaskWait: true,
      waitTimeoutMs: 60_000,
    });
    const step = createDurableBackgroundTaskCheckStep();

    const result = await (step as any).execute({
      inputData: baseInput(),
      retryCount: 0,
      getInitData: getInitData(),
    });

    expect(waitForNextTask).not.toHaveBeenCalled();
    expect(result.backgroundTaskPending).toBe(true);
  });

  it('returns immediately on retryCount=0 when waitTimeoutMs IS configured', async () => {
    const { waitForNextTask, getInitData } = setupRegistry({ waitTimeoutMs: 60_000 });
    const step = createDurableBackgroundTaskCheckStep();

    const result = await (step as any).execute({
      inputData: baseInput(),
      retryCount: 0,
      getInitData: getInitData(),
    });

    // When waitTimeoutMs is explicitly configured, the caller drives
    // continuation externally — match the regular agent's retryCount=0 skip.
    expect(waitForNextTask).not.toHaveBeenCalled();
    expect(result.backgroundTaskPending).toBe(true);
  });

  it('clears a foreground terminal result while durable background work is pending', async () => {
    const { getInitData } = setupRegistry({ skipBgTaskWait: true, waitTimeoutMs: 60_000 });
    const step = createDurableBackgroundTaskCheckStep();

    const result = await (step as any).execute({
      inputData: { ...baseInput(), terminalToolResult: { status: 'success', items: [] } },
      retryCount: 0,
      getInitData: getInitData(),
    });

    expect(result.backgroundTaskPending).toBe(true);
    expect(result.terminalToolResult).toBeUndefined();
  });

  it('waits with 1s default when no waitTimeoutMs is configured (retryCount=0)', async () => {
    const { waitForNextTask, getInitData } = setupRegistry({});
    const step = createDurableBackgroundTaskCheckStep();

    const result = await (step as any).execute({
      inputData: baseInput(),
      retryCount: 0,
      getInitData: getInitData(),
    });

    // No explicit waitTimeoutMs — durable agent must wait with a default
    // to keep the workflow and pubsub subscription alive.
    expect(waitForNextTask).toHaveBeenCalledTimes(1);
    expect(waitForNextTask).toHaveBeenCalledWith(['t1'], expect.objectContaining({ timeoutMs: 1000 }));
    expect(result.backgroundTaskPending).toBe(true);
    expect(result.stepResult.isContinued).toBe(true);
  });

  it('waits with configured timeout on subsequent invocations (retryCount>0)', async () => {
    const { waitForNextTask, getInitData } = setupRegistry({ waitTimeoutMs: 60_000 });
    const step = createDurableBackgroundTaskCheckStep();

    const result = await (step as any).execute({
      inputData: baseInput(),
      retryCount: 1,
      getInitData: getInitData(),
    });

    expect(waitForNextTask).toHaveBeenCalledTimes(1);
    expect(waitForNextTask).toHaveBeenCalledWith(['t1'], expect.objectContaining({ timeoutMs: 60_000 }));
    expect(result.backgroundTaskPending).toBe(true);
    expect(result.stepResult.isContinued).toBe(true);
  });

  it('keeps the pending marker when the durable wait times out', async () => {
    const { waitForNextTask, getInitData } = setupRegistry({ waitTimeoutMs: 60_000 });
    waitForNextTask.mockRejectedValueOnce(new Error('wait timeout'));
    const step = createDurableBackgroundTaskCheckStep();

    const result = await (step as any).execute({
      inputData: { ...baseInput(), terminalToolResult: { status: 'success', items: [] } },
      retryCount: 1,
      getInitData: getInitData(),
    });

    expect(result.backgroundTaskPending).toBe(true);
    expect(result.stepResult.isContinued).toBe(false);
    expect(result.terminalToolResult).toBeUndefined();
  });

  it('skips waiting and returns untouched when the run ended on an input tripwire', async () => {
    const { waitForNextTask, getInitData } = setupRegistry({});
    const step = createDurableBackgroundTaskCheckStep();
    const input = { ...baseInput(), stepResult: { reason: 'tripwire', isContinued: false } };

    const result = await (step as any).execute({
      inputData: input,
      retryCount: 0,
      getInitData: () => ({ ...getInitData()(), inputTripwire: { reason: 'Policy violation' } }),
    });

    expect(result).toBe(input);
    expect(waitForNextTask).not.toHaveBeenCalled();
    expect(result.stepResult.isContinued).toBe(false);
  });
});
