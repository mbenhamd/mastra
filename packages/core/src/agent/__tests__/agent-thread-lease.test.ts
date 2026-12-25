/**
 * Every thread-bound run registered through `registerRun` must hold the
 * cross-process thread lease while it is live. PR #19806 made lease ownership
 * authoritative for run liveness (markActiveIfLive / #waitForRemoteRunToFinish
 * treat a lease-less run as a ghost), so a plain `agent.stream()` run that
 * never acquires the lease is invisible to contending instances — they start
 * competing runs instead of serializing behind it.
 *
 * Kept in its own file (rather than agent-signals.test.ts) so the suite Tyler's
 * PR shipped stays untouched.
 */
import { describe, expect, it, vi } from 'vitest';

import { PubSub } from '../../events/pubsub';
import type { LeaseProvider } from '../../events/pubsub';
import type { EventCallback } from '../../events/types';
import { Mastra } from '../../mastra';
import type { Agent } from '../agent';
import { verifyRunLease } from '../run-lease-fence';
import { AgentThreadLeaseLostError, AgentThreadStreamRuntime } from '../thread-stream-runtime';

const AGENT_THREAD_KEY_SEPARATOR = '\u0000';

function nextTick() {
  return new Promise(resolve => setTimeout(resolve, 0));
}

async function waitForCondition(predicate: () => boolean, timeoutMs = 2_000) {
  const startedAt = Date.now();
  while (!predicate()) {
    if (Date.now() - startedAt > timeoutMs) {
      throw new Error('Timed out waiting for condition');
    }
    await nextTick();
  }
}

function stalledWorkflowAgent(stall: 'status' | 'ownership') {
  let markStarted!: () => void;
  const started = new Promise<void>(resolve => {
    markStarted = resolve;
  });
  const agent = {
    id: 'stalled-workflow-status-agent',
    getMastraInstance: () => ({
      getStorage: () => ({
        getStore: async (name: string) =>
          name === 'workflows'
            ? {
                loadWorkflowRunStatus: async () => {
                  if (stall === 'ownership') return 'suspended';
                  markStarted();
                  return new Promise<never>(() => {});
                },
                supportsRunFencing: async () => true,
                getRunOwnership: async () => {
                  markStarted();
                  return new Promise<never>(() => {});
                },
              }
            : undefined,
      }),
    }),
  } as unknown as Agent<any, any, any, any>;
  return { agent, started };
}

/**
 * Minimal in-memory pubsub that also implements LeaseProvider, mirroring
 * ControlledLeasePubSub in agent-signals.test.ts (copied, not imported, to
 * keep that file untouched).
 */
class ControlledLeasePubSub extends PubSub implements LeaseProvider {
  owners = new Map<string, string>();
  denyAcquire = false;
  failAcquire = false;
  failPublish = false;
  failPublishAfterDelivery = false;
  publishedTypes: string[] = [];
  releaseCalls: Array<{ key: string; owner: string }> = [];
  #subscribers = new Map<string, Set<EventCallback>>();
  #pending = new Set<Promise<void>>();
  #index = 0;

  async publish(topic: string, event: any): Promise<void> {
    if (this.failPublish) throw new Error('publish failed');
    this.publishedTypes.push(event.type);
    const envelope = { ...event, id: `event-${this.#index}`, createdAt: new Date(), index: this.#index++ };
    const subscribers = [...(this.#subscribers.get(topic) ?? [])];
    const pending = new Promise<void>(resolve => {
      setTimeout(() => {
        for (const subscriber of subscribers) subscriber(envelope);
        resolve();
      }, 0);
    });
    this.#pending.add(pending);
    void pending.finally(() => this.#pending.delete(pending));
    await pending;
    if (this.failPublishAfterDelivery) {
      this.failPublishAfterDelivery = false;
      throw new Error('publish acknowledgement failed');
    }
  }

  async subscribe(topic: string, cb: EventCallback): Promise<void> {
    const subscribers = this.#subscribers.get(topic) ?? new Set<EventCallback>();
    subscribers.add(cb);
    this.#subscribers.set(topic, subscribers);
  }

  async unsubscribe(topic: string, cb: EventCallback): Promise<void> {
    this.#subscribers.get(topic)?.delete(cb);
  }

  async flush(): Promise<void> {
    await Promise.all([...this.#pending]);
  }

  async acquireLease(key: string, owner: string): Promise<{ acquired: boolean; owner?: string }> {
    if (this.failAcquire) throw new Error('acquire failed');
    const current = this.owners.get(key);
    if (this.denyAcquire || (current && current !== owner)) return { acquired: false, owner: current };
    this.owners.set(key, owner);
    return { acquired: true, owner };
  }

  async getLeaseOwner(key: string): Promise<string | undefined> {
    return this.owners.get(key);
  }

  async releaseLease(key: string, owner: string): Promise<void> {
    this.releaseCalls.push({ key, owner });
    if (this.owners.get(key) === owner) this.owners.delete(key);
  }

  async renewLease(key: string, owner: string): Promise<boolean> {
    return this.owners.get(key) === owner;
  }

  async transferLease(key: string, fromOwner: string, toOwner: string): Promise<boolean> {
    if (this.owners.get(key) !== fromOwner) return false;
    this.owners.set(key, toOwner);
    return true;
  }
}

describe('registerRun thread lease', () => {
  it('acquires the thread lease for a plain thread-bound run and releases it on completion', async () => {
    const runtime = new AgentThreadStreamRuntime();
    const pubsub = new ControlledLeasePubSub();
    const agent = { id: 'plain-lease-agent' } as Agent<any, any, any, any>;
    const threadId = 'plain-lease-thread';
    const resourceId = 'plain-lease-user';
    const key = [resourceId, threadId].join(AGENT_THREAD_KEY_SEPARATOR);
    const runId = 'plain-lease-run-1';

    let finish!: () => void;
    const finished = new Promise<void>(resolve => {
      finish = resolve;
    });
    const fullStream = new ReadableStream({
      start(controller) {
        controller.enqueue({ type: 'start', runId });
        controller.enqueue({
          type: 'finish',
          runId,
          payload: { usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 }, finishReason: 'stop' },
        });
        controller.close();
      },
    });

    const registered = runtime.registerRun(
      agent,
      {
        runId,
        status: 'running',
        fullStream,
        _waitUntilFinished: () => finished,
      } as any,
      { memory: { thread: threadId, resource: resourceId } } as any,
      pubsub,
    );
    expect(registered).toBeDefined();

    // Fork contract: registerRun returns the run's completion watcher (the
    // queue-drain gate), not the registration barrier — poll for the lease
    // appearing instead of awaiting the returned promise. A plain (non-signal)
    // run must own the cross-process thread lease once registration settles —
    // otherwise remote liveness checks treat it as a ghost and contending
    // instances start competing runs. The fork holds the lease under a
    // process-attempt-unique owner token that embeds the public run id.
    await waitForCondition(() => pubsub.owners.get(key) !== undefined);
    expect(pubsub.owners.get(key)).toContain(runId);

    finish();
    await registered;
    // Release is fire-and-forget inside the completion watcher's finally —
    // poll rather than asserting immediately.
    await waitForCondition(() => pubsub.owners.get(key) === undefined);
  });

  it.each([
    ['wait', 'status'],
    ['claim', 'status'],
    ['wait', 'ownership'],
    ['claim', 'ownership'],
  ] as const)('aborts a lease %s while workflow %s storage is stalled', async (mode, stall) => {
    const runtime = new AgentThreadStreamRuntime();
    const pubsub = new ControlledLeasePubSub();
    const { agent, started } = stalledWorkflowAgent(stall);
    const threadId = `stalled-status-${mode}-thread`;
    const resourceId = `stalled-status-${mode}-user`;
    const key = [resourceId, threadId].join(AGENT_THREAD_KEY_SEPARATOR);
    pubsub.owners.set(key, 'remote-run');
    const abort = new AbortController();
    const options = {
      runId: `${mode}-run`,
      memory: { thread: threadId, resource: resourceId },
      abortSignal: abort.signal,
    };

    const waiting =
      mode === 'wait'
        ? runtime.waitForThreadLease(agent, options, pubsub)
        : runtime.claimThreadLease(agent, options, pubsub);
    await started;
    abort.abort(new Error('lease wait cancelled by caller'));

    await expect(waiting).rejects.toThrow('lease wait cancelled by caller');
  });

  it('does not release a lease taken over by a cross-instance resume when the origin suspended record expires', async () => {
    const originRuntime = new AgentThreadStreamRuntime();
    const resumeRuntime = new AgentThreadStreamRuntime();
    const pubsub = new ControlledLeasePubSub();
    const agent = { id: 'cross-instance-resume-agent' } as Agent<any, any, any, any>;
    const threadId = 'cross-instance-resume-thread';
    const resourceId = 'cross-instance-resume-user';
    const key = [resourceId, threadId].join(AGENT_THREAD_KEY_SEPARATOR);
    const runId = 'cross-instance-resume-run';
    let dateNow: ReturnType<typeof vi.spyOn> | undefined;
    const subscription = await originRuntime.subscribeToThread(agent, { threadId, resourceId }, pubsub);
    const iterator = subscription.stream[Symbol.asyncIterator]();

    try {
      let finishSuspended!: () => void;
      const suspendedFinished = new Promise<void>(resolve => {
        finishSuspended = resolve;
      });
      const suspendedOutput = {
        runId,
        status: 'running',
        fullStream: new ReadableStream({
          start(controller) {
            controller.enqueue({
              type: 'tool-call-approval',
              runId,
              payload: { toolCallId: 'approval-1', toolName: 'approveAction' },
            });
            controller.close();
          },
        }),
        _waitUntilFinished: () => suspendedFinished,
      } as any;

      setTimeout(() => {
        suspendedOutput.status = 'suspended';
        finishSuspended();
      }, 10);

      await originRuntime.registerRun(
        agent,
        suspendedOutput,
        { memory: { thread: threadId, resource: resourceId } } as any,
        pubsub,
      );
      await iterator.next();
      await waitForCondition(() => pubsub.publishedTypes.includes('run-suspended'));
      expect(originRuntime.getThreadState({ threadId, resourceId }, pubsub)).toBe('active');
      const originOwner = pubsub.owners.get(key);
      expect(originOwner).toMatch(/^mastra-thread-owner:/);
      expect(JSON.parse(originOwner!.slice('mastra-thread-owner:'.length))[0]).toBe(runId);

      let now = Date.now();
      dateNow = vi.spyOn(Date, 'now').mockImplementation(() => now);
      // A cross-instance resume gets a fresh nonce after the origin lease has
      // expired; model that expiry before the successor attempts acquisition.
      pubsub.owners.delete(key);
      const resumedFinished = new Promise<void>(() => {});
      const resumedRegistration = resumeRuntime.registerRun(
        agent,
        {
          runId,
          status: 'running',
          fullStream: new ReadableStream(),
          _waitUntilFinished: () => resumedFinished,
        } as any,
        { memory: { thread: threadId, resource: resourceId }, resumeData: { approved: true } } as any,
        pubsub,
      );
      void resumedRegistration?.catch(() => {});
      await waitForCondition(() => pubsub.owners.get(key) !== undefined);
      const resumedOwner = pubsub.owners.get(key);
      expect(resumedOwner).toMatch(/^mastra-thread-owner:/);
      expect(JSON.parse(resumedOwner!.slice('mastra-thread-owner:'.length))[0]).toBe(runId);
      expect(resumedOwner).not.toBe(originOwner);

      const publishedBeforeSweep = pubsub.publishedTypes.length;
      now += Mastra.INTERNAL_WORKFLOW_TTL_MS + 1;
      const sweepRegistration = originRuntime.registerRun(
        { id: 'sweep-trigger-agent' } as Agent<any, any, any, any>,
        {
          runId: 'sweep-trigger-run',
          status: 'running',
          fullStream: new ReadableStream(),
          _waitUntilFinished: () => new Promise<void>(() => {}),
        } as any,
        { memory: { thread: 'sweep-trigger-thread', resource: resourceId } } as any,
        pubsub,
      );
      void sweepRegistration?.catch(() => {});
      await pubsub.flush();

      expect(pubsub.releaseCalls).not.toContainEqual({ key, owner: resumedOwner });
      expect(pubsub.owners.get(key)).toBe(resumedOwner);
      expect(pubsub.publishedTypes.slice(publishedBeforeSweep)).not.toContain('run-completed');
    } finally {
      subscription.unsubscribe();
      dateNow?.mockRestore();
    }
  });

  it('fails strict registration closed without installing a ghost record', async () => {
    const runtime = new AgentThreadStreamRuntime();
    const pubsub = new ControlledLeasePubSub();
    const agent = { id: 'strict-conflict-agent' } as Agent<any, any, any, any>;
    const threadId = 'strict-conflict-thread';
    const resourceId = 'strict-conflict-resource';
    const key = [resourceId, threadId].join(AGENT_THREAD_KEY_SEPARATOR);
    pubsub.owners.set(key, 'other-run');

    const register = () =>
      runtime.registerRun(
        agent,
        {
          runId: 'strict-conflict-run',
          status: 'running',
          fullStream: new ReadableStream(),
          _waitUntilFinished: () => new Promise<void>(() => {}),
        } as any,
        { memory: { thread: threadId, resource: resourceId } } as any,
        pubsub,
        { strict: true },
      )!;

    await expect(register()).rejects.toThrow('thread lease is held');
    expect(runtime.getThreadState({ threadId, resourceId }, pubsub)).toBe('idle');
    expect(pubsub.publishedTypes).not.toContain('run-registered');

    pubsub.owners.delete(key);
    pubsub.failAcquire = true;
    await expect(register()).rejects.toThrow('acquire failed');
    expect(runtime.getThreadState({ threadId, resourceId }, pubsub)).toBe('idle');
  });

  it('strict rollback removes only its registration and permits a new run', async () => {
    const runtime = new AgentThreadStreamRuntime();
    const pubsub = new ControlledLeasePubSub();
    const agent = { id: 'strict-rollback-agent' } as Agent<any, any, any, any>;
    const threadId = 'strict-rollback-thread';
    const resourceId = 'strict-rollback-resource';
    const key = [resourceId, threadId].join(AGENT_THREAD_KEY_SEPARATOR);
    const neverFinishes = () => new Promise<void>(() => {});
    const register = (runId: string) =>
      runtime.registerRun(
        agent,
        { runId, status: 'running', fullStream: new ReadableStream(), _waitUntilFinished: neverFinishes } as any,
        { memory: { thread: threadId, resource: resourceId } } as any,
        pubsub,
        { strict: true },
      )!;

    const first = await register('strict-rollback-run-1');
    expect(runtime.getThreadState({ threadId, resourceId }, pubsub)).toBe('active');
    await first.rollback();
    expect(runtime.getThreadState({ threadId, resourceId }, pubsub)).toBe('idle');
    expect(pubsub.owners.get(key)).toBeUndefined();

    const second = await register('strict-rollback-run-2');
    const secondOwner = pubsub.owners.get(key);
    expect(secondOwner).toMatch(/^mastra-thread-owner:/);
    expect(JSON.parse(secondOwner!.slice('mastra-thread-owner:'.length))[0]).toBe('strict-rollback-run-2');
    expect(runtime.getThreadState({ threadId, resourceId }, pubsub)).toBe('active');
    await second.rollback({ releaseLease: false });
    expect(runtime.getThreadState({ threadId, resourceId }, pubsub)).toBe('idle');
    expect(pubsub.owners.get(key)).toBe(secondOwner);
    await pubsub.releaseLease(key, secondOwner!);
  });

  it('rolls strict registration back and releases its lease when publishing fails', async () => {
    const runtime = new AgentThreadStreamRuntime();
    const pubsub = new ControlledLeasePubSub();
    const agent = { id: 'strict-publish-agent' } as Agent<any, any, any, any>;
    const threadId = 'strict-publish-thread';
    const resourceId = 'strict-publish-resource';
    const key = [resourceId, threadId].join(AGENT_THREAD_KEY_SEPARATOR);
    let streamPulled = false;
    pubsub.failPublish = true;

    const registered = runtime.registerRun(
      agent,
      {
        runId: 'strict-publish-run',
        status: 'running',
        fullStream: {
          getReader() {
            streamPulled = true;
            throw new Error('strict publish failure must not start the stream');
          },
        },
        _waitUntilFinished: () => new Promise<void>(() => {}),
      } as any,
      { memory: { thread: threadId, resource: resourceId } } as any,
      pubsub,
      { strict: true },
    )!;

    await expect(registered).rejects.toThrow('publish failed');
    expect(runtime.getThreadState({ threadId, resourceId }, pubsub)).toBe('idle');
    expect(pubsub.owners.get(key)).toBeUndefined();
    expect(streamPulled).toBe(false);
  });

  it('discards a delivered registration when its publish acknowledgement fails', async () => {
    const runtime = new AgentThreadStreamRuntime();
    const observer = new AgentThreadStreamRuntime();
    const pubsub = new ControlledLeasePubSub();
    const agent = { id: 'strict-ack-agent' } as Agent<any, any, any, any>;
    const threadId = 'strict-ack-thread';
    const resourceId = 'strict-ack-resource';
    const subscription = await observer.subscribeToThread(agent, { threadId, resourceId }, pubsub);
    pubsub.failPublishAfterDelivery = true;

    try {
      await expect(
        runtime.registerRun(
          agent,
          {
            runId: 'strict-ack-run',
            status: 'running',
            fullStream: new ReadableStream(),
            _waitUntilFinished: () => new Promise<void>(() => {}),
          } as any,
          { memory: { thread: threadId, resource: resourceId } } as any,
          pubsub,
          { strict: true },
        )!,
      ).rejects.toThrow('publish acknowledgement failed');
      await pubsub.flush();
      await waitForCondition(() => observer.getThreadState({ threadId, resourceId }, pubsub) === 'idle');
      expect(pubsub.publishedTypes).toEqual(['run-registered', 'run-discarded']);
    } finally {
      subscription.unsubscribe();
    }
  });

  it.each(['durable', 'plain'] as const)(
    'allows remote parked-run lease takeover only for the same agent id (%s snapshot)',
    async kind => {
      const runtime = new AgentThreadStreamRuntime();
      const pubsub = new ControlledLeasePubSub();
      const threadId = `remote-parked-agent-id-${kind}`;
      const resourceId = 'remote-parked-user';
      const key = [resourceId, threadId].join(AGENT_THREAD_KEY_SEPARATOR);
      const parkedRunId = `parked-${kind}-run`;
      pubsub.owners.set(key, `mastra-thread-owner:${JSON.stringify([parkedRunId, 'remote-nonce'])}`);

      const snapshot =
        kind === 'durable'
          ? {
              status: 'suspended',
              context: {
                input: {
                  __workflowKind: 'durable-agent',
                  agentId: 'agent-a',
                },
              },
            }
          : {
              status: 'suspended',
              context: {
                'tool-step': {
                  status: 'suspended',
                  suspendPayload: {
                    __agentId: 'agent-a',
                    requireToolApproval: { toolCallId: 'tc-1', toolName: 'pay', args: {} },
                  },
                },
              },
            };

      const makeAgent = (id: string) =>
        ({
          id,
          getMastraInstance: () => ({
            getStorage: () => ({
              getStore: async (name: string) =>
                name === 'workflows'
                  ? {
                      loadWorkflowRunStatus: async ({ workflowName, runId }: any) => {
                        const expected = kind === 'durable' ? 'durable-agentic-loop' : 'agentic-loop';
                        return workflowName === expected && runId === parkedRunId ? 'suspended' : null;
                      },
                      getWorkflowRunById: async ({ workflowName, runId }: any) => {
                        const expected = kind === 'durable' ? 'durable-agentic-loop' : 'agentic-loop';
                        return workflowName === expected && runId === parkedRunId ? { runId, snapshot } : null;
                      },
                      supportsRunFencing: async () => true,
                      getRunOwnership: async () => null,
                    }
                  : undefined,
            }),
          }),
        }) as unknown as Agent<any, any, any, any>;

      // A different agent must wait rather than take over agent-a's remote parked run.
      const otherAbort = new AbortController();
      const otherWait = runtime.waitForThreadLease(
        makeAgent('agent-b'),
        {
          runId: `other-${kind}-run`,
          memory: { thread: threadId, resource: resourceId },
          abortSignal: otherAbort.signal,
        },
        pubsub,
      );
      await new Promise(resolve => setTimeout(resolve, 60));
      otherAbort.abort(new Error('blocked by different agent'));
      await expect(otherWait).rejects.toThrow('blocked by different agent');
      expect(pubsub.owners.get(key)).toContain(parkedRunId);

      // The same agent id recognizes its own idle remote parked run and takes over the lease.
      const sameOptions = {
        runId: `same-${kind}-run`,
        memory: { thread: threadId, resource: resourceId },
      };
      const sameAgent = makeAgent('agent-a');
      await runtime.waitForThreadLease(sameAgent, sameOptions, pubsub);
      const release = runtime.reserveRun(sameOptions, pubsub, 'agent-a');
      try {
        await runtime.claimThreadLease(sameAgent, sameOptions, pubsub);
        expect(pubsub.owners.get(key)).toContain(`same-${kind}-run`);
      } finally {
        release?.();
      }
    },
  );

  it('fails closed when an unidentified suspended plain row shares a runId with a different durable row owned by the caller', async () => {
    const runtime = new AgentThreadStreamRuntime();
    const pubsub = new ControlledLeasePubSub();
    const threadId = 'cross-row-spoof-thread';
    const resourceId = 'cross-row-spoof-user';
    const key = [resourceId, threadId].join(AGENT_THREAD_KEY_SEPARATOR);
    const parkedRunId = 'spoofed-parked-run';
    pubsub.owners.set(key, `mastra-thread-owner:${JSON.stringify([parkedRunId, 'remote-nonce'])}`);

    const agentA = {
      id: 'agent-a',
      getMastraInstance: () => ({
        getStorage: () => ({
          getStore: async (name: string) =>
            name === 'workflows'
              ? {
                  // Both workflow tables have a row for `parkedRunId`: `agentic-loop` is unidentified,
                  // while `durable-agentic-loop` carries agent-a. Must fail closed!
                  loadWorkflowRunStatus: async ({ runId }: any) => (runId === parkedRunId ? 'suspended' : null),
                  getWorkflowRunById: async ({ workflowName, runId }: any) => {
                    if (runId !== parkedRunId) return null;
                    if (workflowName === 'agentic-loop') {
                      return { runId, snapshot: { status: 'suspended', context: {} } };
                    }
                    return {
                      runId,
                      snapshot: {
                        status: 'suspended',
                        context: { input: { __workflowKind: 'durable-agent', agentId: 'agent-a' } },
                      },
                    };
                  },
                  supportsRunFencing: async () => true,
                  getRunOwnership: async () => null,
                }
              : undefined,
        }),
      }),
    } as unknown as Agent<any, any, any, any>;

    const abort = new AbortController();
    const waiting = runtime.waitForThreadLease(
      agentA,
      {
        runId: 'caller-after-spoof',
        memory: { thread: threadId, resource: resourceId },
        abortSignal: abort.signal,
      },
      pubsub,
    );
    await new Promise(resolve => setTimeout(resolve, 60));
    abort.abort(new Error('spoof blocked'));
    await expect(waiting).rejects.toThrow('spoof blocked');
    expect(pubsub.owners.get(key)).toContain(parkedRunId);
  });

  it('allows same-agent fresh starts to take over an observed remote parked run while still blocking cross-agent starts', async () => {
    const observerRuntime = new AgentThreadStreamRuntime();
    const pubsub = new ControlledLeasePubSub();
    const threadId = 'observed-remote-parked-thread';
    const resourceId = 'observed-remote-parked-user';
    const key = [resourceId, threadId].join(AGENT_THREAD_KEY_SEPARATOR);
    const topic = `agent.thread-stream.${encodeURIComponent(resourceId)}%00${encodeURIComponent(threadId)}`;
    const parkedRunId = 'observed-parked-run';
    const remoteOwner = `mastra-thread-owner:${JSON.stringify([parkedRunId, 'remote-parked-nonce'])}`;
    pubsub.owners.set(key, remoteOwner);

    const makeAgent = (id: string) =>
      ({
        id,
        getMastraInstance: () => ({
          getStorage: () => ({
            getStore: async (name: string) =>
              name === 'workflows'
                ? {
                    loadWorkflowRunStatus: async ({ workflowName, runId }: any) =>
                      workflowName === 'durable-agentic-loop' && runId === parkedRunId ? 'suspended' : null,
                    getWorkflowRunById: async ({ workflowName, runId }: any) =>
                      workflowName === 'durable-agentic-loop' && runId === parkedRunId
                        ? {
                            runId,
                            snapshot: {
                              status: 'suspended',
                              context: { input: { __workflowKind: 'durable-agent', agentId: 'agent-a' } },
                            },
                          }
                        : null,
                    supportsRunFencing: async () => true,
                    getRunOwnership: async () => null,
                  }
                : undefined,
          }),
        }),
      }) as unknown as Agent<any, any, any, any>;

    const agentA = makeAgent('agent-a');
    const agentB = makeAgent('agent-b');
    const sub = await observerRuntime.subscribeToThread(agentA, { resourceId, threadId }, pubsub);

    try {
      // Simulate observing a remote run register and park on a prompt while keeping its lease alive.
      await pubsub.publish(topic, {
        type: 'run-registered',
        runId: parkedRunId,
        data: {
          type: 'run-registered',
          runId: parkedRunId,
          streamId: 'remote-parked-stream',
          streamSeq: 1,
          sourceId: 'remote-host',
          leaseOwner: remoteOwner,
          agentId: 'agent-a',
        },
      });
      await pubsub.publish(topic, {
        type: 'run-suspended',
        runId: parkedRunId,
        data: {
          type: 'run-suspended',
          runId: parkedRunId,
          streamId: 'remote-parked-stream',
          leaseOwner: remoteOwner,
        },
      });
      await vi.waitFor(() =>
        expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId }, pubsub)).toBe(parkedRunId),
      );

      // Cross-agent contender MUST remain blocked by the observed remote parked run.
      const crossAbort = new AbortController();
      const crossWait = observerRuntime.waitForCrossAgentThreadRun(
        agentB,
        {
          runId: 'cross-agent-fresh',
          memory: { thread: threadId, resource: resourceId },
          abortSignal: crossAbort.signal,
        },
        pubsub,
        false,
      );
      await new Promise(resolve => setTimeout(resolve, 60));
      crossAbort.abort(new Error('cross-agent blocked'));
      await expect(crossWait).rejects.toThrow('cross-agent blocked');

      // Same-agent fresh start MUST take over the observed remote parked run cleanly without deadlocking.
      const freshOptions = {
        runId: 'same-agent-fresh',
        memory: { thread: threadId, resource: resourceId },
      };
      await observerRuntime.waitForThreadLease(agentA, freshOptions, pubsub);
      await observerRuntime.waitForCrossAgentThreadRun(agentA, freshOptions, pubsub, false);
      await observerRuntime.waitForThreadRunReservation(freshOptions, pubsub, 'agent-a', agentA);
      const release = observerRuntime.reserveRun(freshOptions, pubsub, 'agent-a');
      expect(release).toBeDefined();
      try {
        expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId }, pubsub)).toBe('same-agent-fresh');
        expect(pubsub.owners.get(key)).toContain('same-agent-fresh');
      } finally {
        release?.();
      }
    } finally {
      sub.unsubscribe();
    }
  });

  it('retries same-agent takeover when a remote parked run claim releases after initial check and keeps lease transfer abortable', async () => {
    const pubsub = new ControlledLeasePubSub();
    const observerRuntime = new AgentThreadStreamRuntime();
    const resourceId = 'res-remote-retry';
    const threadId = 'thread-remote-retry';
    const key = [resourceId, threadId].join(AGENT_THREAD_KEY_SEPARATOR);
    const topic = `agent.thread-stream.${encodeURIComponent(resourceId)}%00${encodeURIComponent(threadId)}`;
    const parkedRunId = 'remote-parked-live-claim';
    const remoteOwner = `mastra-thread-owner:${JSON.stringify([parkedRunId, 'remote-parked-retry-nonce'])}`;
    pubsub.owners.set(key, remoteOwner);

    // Simulate a live workflow ownership claim that releases after 100ms while the remote lease stays held.
    let claimLive = true;
    let failStatusReadOnce = false;
    const agentA = {
      id: 'agent-a',
      getMastraInstance: () => ({
        getStorage: () => ({
          getStore: async (name: string) =>
            name === 'workflows'
              ? {
                  loadWorkflowRunStatus: async ({ workflowName, runId }: any) => {
                    if (failStatusReadOnce) {
                      failStatusReadOnce = false;
                      throw new Error('transient storage read error');
                    }
                    return workflowName === 'durable-agentic-loop' && runId === parkedRunId ? 'suspended' : null;
                  },
                  getWorkflowRunById: async ({ workflowName, runId }: any) =>
                    workflowName === 'durable-agentic-loop' && runId === parkedRunId
                      ? {
                          runId,
                          snapshot: {
                            status: 'suspended',
                            context: { input: { __workflowKind: 'durable-agent', agentId: 'agent-a' } },
                          },
                        }
                      : null,
                  supportsRunFencing: async () => true,
                  getRunOwnership: async ({ runId }: any) =>
                    runId === parkedRunId && claimLive
                      ? {
                          runId: parkedRunId,
                          ownerId: 'remote-owner',
                          generation: 1,
                          live: true,
                          expiresAt: new Date(Date.now() + 60_000),
                        }
                      : null,
                }
              : undefined,
        }),
      }),
    } as unknown as Agent<any, any, any, any>;
    const sub = await observerRuntime.subscribeToThread(agentA, { resourceId, threadId }, pubsub);

    try {
      await pubsub.publish(topic, {
        type: 'run-registered',
        runId: parkedRunId,
        data: {
          type: 'run-registered',
          runId: parkedRunId,
          streamId: 'remote-parked-retry-stream',
          streamSeq: 1,
          sourceId: 'remote-host',
          leaseOwner: remoteOwner,
          agentId: 'agent-a',
        },
      });
      await pubsub.publish(topic, {
        type: 'run-suspended',
        runId: parkedRunId,
        data: {
          type: 'run-suspended',
          runId: parkedRunId,
          streamId: 'remote-parked-retry-stream',
          leaseOwner: remoteOwner,
        },
      });
      await vi.waitFor(() =>
        expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId }, pubsub)).toBe(parkedRunId),
      );

      // 1. Aborting during a pending transferLease rejects promptly and releases any late win.
      let releaseSlowTransfer!: (won: boolean) => void;
      const slowTransfer = new Promise<boolean>(resolve => {
        releaseSlowTransfer = resolve;
      });
      let transferStarted!: () => void;
      const atTransfer = new Promise<void>(resolve => {
        transferStarted = resolve;
      });
      const origTransfer = pubsub.transferLease.bind(pubsub);
      let stallTransferOnce = true;
      let capturedLateOwner: string | undefined;
      const transferSpy = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
        if (stallTransferOnce) {
          stallTransferOnce = false;
          capturedLateOwner = to;
          // Provider commits the transfer immediately, while its acknowledgement back to the caller is withheld.
          pubsub.owners.set(k, to);
          transferStarted();
          return await slowTransfer;
        }
        return origTransfer(k, from, to, ttl);
      });

      try {
        claimLive = false;
        const releasedCalls: Array<{ key: string; owner: string }> = [];
        const origRelease = pubsub.releaseLease.bind(pubsub);
        const releaseSpy = vi.spyOn(pubsub, 'releaseLease').mockImplementation(async (k, o) => {
          releasedCalls.push({ key: k, owner: o });
          return origRelease(k, o);
        });
        try {
          const abortCtrl = new AbortController();
          const abortedWait = observerRuntime.waitForThreadRunReservation(
            {
              runId: 'aborted-transfer-run',
              memory: { thread: threadId, resource: resourceId },
              abortSignal: abortCtrl.signal,
            },
            pubsub,
            'agent-a',
            agentA,
          );
          await atTransfer;
          abortCtrl.abort(new Error('abort during lease transfer'));
          await expect(abortedWait).rejects.toThrow('abort during lease transfer');
          expect(capturedLateOwner).toBeTruthy();

          // P2 #6: retry with the SAME runId before the first attempt's late acknowledgement lands.
          // The retry must acquire under its own distinct attempt token, and the first attempt's
          // late cleanup must release ONLY the first attempt's unadopted token without revoking the retry's lease.
          pubsub.owners.set(key, remoteOwner);
          await observerRuntime.waitForThreadRunReservation(
            {
              runId: 'aborted-transfer-run',
              memory: { thread: threadId, resource: resourceId },
            },
            pubsub,
            'agent-a',
            agentA,
          );
          const retryOwner = pubsub.owners.get(key);
          expect(retryOwner).toBeTruthy();
          expect(retryOwner).not.toBe(capturedLateOwner);

          // Now deliver the first attempt's late acknowledgement: it must invoke releaseLease with
          // exact (key, capturedLateOwner) and leave retryOwner's lease intact!
          releaseSlowTransfer(true);
          await vi.waitFor(() =>
            expect(releasedCalls.some(c => c.key === key && c.owner === capturedLateOwner)).toBe(true),
          );
          expect(pubsub.owners.get(key)).toBe(retryOwner);
          observerRuntime.releaseThreadRunReservation('aborted-transfer-run', pubsub);
          await vi.waitFor(() => expect(pubsub.owners.get(key)).toBeUndefined());
        } finally {
          releaseSpy.mockRestore();
        }
      } finally {
        transferSpy.mockRestore();
      }

      // 2. Transient storage error + live claim followed by claim release completes same-agent takeover without deadlock (P2 #7).
      // Re-publish remote parked run so activeThreadRunIds points to parkedRunId again.
      pubsub.owners.set(key, remoteOwner);
      await pubsub.publish(topic, {
        type: 'run-registered',
        runId: parkedRunId,
        data: {
          type: 'run-registered',
          runId: parkedRunId,
          streamId: 'remote-parked-retry-stream-2',
          streamSeq: 2,
          sourceId: 'remote-host',
          leaseOwner: remoteOwner,
          agentId: 'agent-a',
        },
      });
      await vi.waitFor(() =>
        expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId }, pubsub)).toBe(parkedRunId),
      );
      failStatusReadOnce = true;
      claimLive = true;
      setTimeout(() => {
        claimLive = false;
      }, 100);
      setTimeout(() => {
        void pubsub.publish(topic, {
          type: 'run-suspended',
          runId: parkedRunId,
          data: {
            type: 'run-suspended',
            runId: parkedRunId,
            streamId: 'remote-parked-retry-stream-2',
            leaseOwner: remoteOwner,
          },
        });
      }, 20);

      const freshOptions = {
        runId: 'same-agent-after-claim-release',
        memory: { thread: threadId, resource: resourceId },
      };
      await observerRuntime.waitForCrossAgentThreadRun(agentA, freshOptions, pubsub, false);
      await observerRuntime.waitForThreadRunReservation(freshOptions, pubsub, 'agent-a', agentA);
      const release = observerRuntime.reserveRun(freshOptions, pubsub, 'agent-a');
      expect(release).toBeDefined();
      try {
        expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId }, pubsub)).toBe(
          'same-agent-after-claim-release',
        );
      } finally {
        release?.();
      }
    } finally {
      sub.unsubscribe();
    }
  });

  it('continues same-agent takeover polling across a resume-then-resuspend cycle, rejects successful-transfer collisions on another thread without overwriting it, and preserves deferAfterPendingWrites after retargetReservedRun', async () => {
    const pubsub = new ControlledLeasePubSub();
    const observerRuntime = new AgentThreadStreamRuntime();
    const resourceId = 'res-resume-poll';
    const thread1 = 'thread-resume-poll-1';
    const thread2 = 'thread-resume-poll-2';
    const key1 = [resourceId, thread1].join(AGENT_THREAD_KEY_SEPARATOR);
    const key2 = [resourceId, thread2].join(AGENT_THREAD_KEY_SEPARATOR);
    const topic1 = `agent.thread-stream.${encodeURIComponent(resourceId)}%00${encodeURIComponent(thread1)}`;
    const parkedRunId = 'remote-resumed-then-reparked';
    const owner1 = `mastra-thread-owner:${JSON.stringify([parkedRunId, 'remote-host', 'seg-1'])}`;
    const owner2 = `mastra-thread-owner:${JSON.stringify([parkedRunId, 'remote-host', 'seg-2'])}`;
    pubsub.owners.set(key1, owner1);

    let storedWorkflowStatus: 'suspended' | 'running' = 'suspended';
    let claimLive = true;
    let statusReadCount = 0;
    let ownershipCheckCount = 0;
    const agentA = {
      id: 'agent-a',
      getMastraInstance: () => ({
        getStorage: () => ({
          getStore: async (name: string) =>
            name === 'workflows'
              ? {
                  loadWorkflowRunStatus: async ({ workflowName, runId }: any) => {
                    if (workflowName === 'durable-agentic-loop' && runId === parkedRunId) {
                      statusReadCount += 1;
                      return storedWorkflowStatus;
                    }
                    return null;
                  },
                  getWorkflowRunById: async ({ workflowName, runId }: any) =>
                    workflowName === 'durable-agentic-loop' && runId === parkedRunId
                      ? {
                          runId,
                          snapshot: {
                            status: storedWorkflowStatus,
                            context: { input: { __workflowKind: 'durable-agent', agentId: 'agent-a' } },
                          },
                        }
                      : null,
                  supportsRunFencing: async () => true,
                  getRunOwnership: async ({ runId }: any) => {
                    if (runId === parkedRunId) {
                      ownershipCheckCount += 1;
                      if (claimLive) {
                        return {
                          runId: parkedRunId,
                          ownerId: 'remote-owner',
                          generation: 1,
                          live: true,
                          expiresAt: new Date(Date.now() + 60_000),
                        };
                      }
                    }
                    return null;
                  },
                }
              : undefined,
        }),
      }),
    } as unknown as Agent<any, any, any, any>;

    const sub1 = await observerRuntime.subscribeToThread(agentA, { resourceId, threadId: thread1 }, pubsub);
    try {
      // 1. S1 parks with live claim -> S2 resumes (status = 'running') -> S2 suspends again & claim releases.
      await pubsub.publish(topic1, {
        type: 'run-registered',
        runId: parkedRunId,
        data: {
          type: 'run-registered',
          runId: parkedRunId,
          streamId: 'seg-1',
          streamSeq: 1,
          sourceId: 'remote-host',
          leaseOwner: owner1,
          agentId: 'agent-a',
        },
      });
      await pubsub.publish(topic1, {
        type: 'run-suspended',
        runId: parkedRunId,
        data: { type: 'run-suspended', runId: parkedRunId, streamId: 'seg-1', leaseOwner: owner1 },
      });
      await vi.waitFor(() =>
        expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId: thread1 }, pubsub)).toBe(parkedRunId),
      );
      // Wait for subscribeToThread's run-suspended handler to finish checking storage and marking S1 suspended.
      await vi.waitFor(() => expect(statusReadCount).toBeGreaterThanOrEqual(1));
      await nextTick();

      const waitOptions = {
        runId: 'takeover-after-resuspend',
        memory: { thread: thread1, resource: resourceId },
      };
      const takeoverPromise = observerRuntime.waitForThreadRunReservation(waitOptions, pubsub, 'agent-a', agentA);

      // Wait until takeover polling has actually checked S1's live workflow ownership claim and entered
      // `#waitForRemoteRunOrTakeover`, then resume as S2 (`running`) so the next poll observes `not-suspended`.
      await vi.waitFor(() => expect(ownershipCheckCount).toBeGreaterThanOrEqual(1));
      storedWorkflowStatus = 'running';
      pubsub.owners.set(key1, owner2);
      await pubsub.publish(topic1, {
        type: 'run-registered',
        runId: parkedRunId,
        data: {
          type: 'run-registered',
          runId: parkedRunId,
          streamId: 'seg-2',
          streamSeq: 2,
          sourceId: 'remote-host',
          leaseOwner: owner2,
          agentId: 'agent-a',
        },
      });
      const readsBeforeRunningPoll = statusReadCount;
      await vi.waitFor(() => expect(statusReadCount).toBeGreaterThan(readsBeforeRunningPoll));

      // Now S2 suspends again and releases its workflow claim while keeping its renewable thread lease.
      storedWorkflowStatus = 'suspended';
      claimLive = false;
      await pubsub.publish(topic1, {
        type: 'run-suspended',
        runId: parkedRunId,
        data: { type: 'run-suspended', runId: parkedRunId, streamId: 'seg-2', leaseOwner: owner2 },
      });

      await takeoverPromise;
      expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId: thread1 }, pubsub)).toBe(
        'takeover-after-resuspend',
      );
      observerRuntime.releaseThreadRunReservation('takeover-after-resuspend', pubsub);
      await vi.waitFor(() => expect(pubsub.owners.get(key1)).toBeUndefined());

      // 2. Successful takeover collision: T1 delays transferLease for runId R; T2 reserves & claims R meanwhile.
      // When T1's transferLease resolves, T1 must reject, release ONLY its unadopted attempt token on T1,
      // and leave T2's reservation and lease completely intact.
      const collidingRunId = 'colliding-run-id-R';
      pubsub.owners.set(key1, owner2);
      await pubsub.publish(topic1, {
        type: 'run-registered',
        runId: parkedRunId,
        data: {
          type: 'run-registered',
          runId: parkedRunId,
          streamId: 'seg-3',
          streamSeq: 3,
          sourceId: 'remote-host',
          leaseOwner: owner2,
          agentId: 'agent-a',
        },
      });
      await pubsub.publish(topic1, {
        type: 'run-suspended',
        runId: parkedRunId,
        data: { type: 'run-suspended', runId: parkedRunId, streamId: 'seg-3', leaseOwner: owner2 },
      });
      await vi.waitFor(() =>
        expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId: thread1 }, pubsub)).toBe(parkedRunId),
      );

      let atTransfer!: () => void;
      const transferPending = new Promise<void>(resolve => {
        atTransfer = resolve;
      });
      let releaseTransfer!: (won: boolean) => void;
      const transferGate = new Promise<boolean>(resolve => {
        releaseTransfer = resolve;
      });
      let capturedAttemptOwner: string | undefined;
      const releasedTokens: Array<{ key: string; owner: string }> = [];
      const origTransfer = pubsub.transferLease.bind(pubsub);
      const origRelease = pubsub.releaseLease.bind(pubsub);
      const transferSpy = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
        if (k === key1) {
          capturedAttemptOwner = to;
          pubsub.owners.set(k, to);
          atTransfer();
          return await transferGate;
        }
        return origTransfer(k, from, to, ttl);
      });
      const releaseSpy = vi.spyOn(pubsub, 'releaseLease').mockImplementation(async (k, o) => {
        releasedTokens.push({ key: k, owner: o });
        return origRelease(k, o);
      });

      let releaseT2: (() => void) | undefined;
      try {
        const t1Takeover = observerRuntime.waitForThreadRunReservation(
          { runId: collidingRunId, memory: { thread: thread1, resource: resourceId } },
          pubsub,
          'agent-a',
          agentA,
        );
        await transferPending;

        // Meanwhile T2 reserves and claims the same collidingRunId in the same runtime.
        releaseT2 = observerRuntime.reserveRun(
          { runId: collidingRunId, memory: { thread: thread2, resource: resourceId } },
          pubsub,
          'agent-a',
        );
        expect(releaseT2).toBeDefined();
        const t2LeaseOwner = `mastra-thread-owner:${JSON.stringify([collidingRunId, 'local-t2', 'tok-2'])}`;
        pubsub.owners.set(key2, t2LeaseOwner);
        await pubsub.acquireLease(key2, t2LeaseOwner, 30_000);

        // Release T1's delayed successful transfer ack.
        releaseTransfer(true);
        await expect(t1Takeover).rejects.toThrow(/already reserved for another thread/i);
        expect(capturedAttemptOwner).toBeTruthy();
        expect(releasedTokens.some(r => r.key === key1 && r.owner === capturedAttemptOwner)).toBe(true);
        expect(releasedTokens.some(r => r.key === key2)).toBe(false);
        expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId: thread2 }, pubsub)).toBe(collidingRunId);
        expect(pubsub.owners.get(key2)).toBe(t2LeaseOwner);
      } finally {
        releaseTransfer(false);
        releaseT2?.();
        transferSpy.mockRestore();
        releaseSpy.mockRestore();
      }

      // 3. retargetReservedRun updates an ALREADY in-flight preparation write so deferAfterPendingWrites
      // and releaseRunReservation follow the retargeted destination thread key through hook settlement.
      const retargetRunId = 'retarget-defer-write-run';
      const origThread = 'retarget-origin-thread';
      const destThread = 'retarget-dest-thread';
      const releaseRetarget = observerRuntime.reserveRun(
        { runId: retargetRunId, memory: { thread: origThread, resource: resourceId } },
        pubsub,
        'agent-a',
      );
      expect(releaseRetarget).toBeDefined();
      const tracker = observerRuntime.trackPreparationAbort(retargetRunId, pubsub);
      let releaseDeferredHook!: () => void;
      const deferredHookGate = new Promise<void>(resolve => {
        releaseDeferredHook = resolve;
      });
      try {
        // Begin the in-flight preparation write BEFORE retargeting.
        const finishWrite = tracker.beginWrite();
        expect(finishWrite).toBeDefined();
        expect(
          observerRuntime.retargetReservedRun(
            retargetRunId,
            { resourceId, threadId: origThread },
            { resourceId, threadId: destThread },
            pubsub,
            'agent-a',
          ),
        ).toBe(true);
        let hookStarted = false;
        let hookFinished = false;
        expect(
          tracker.deferAfterPendingWrites(async () => {
            hookStarted = true;
            await deferredHookGate;
            hookFinished = true;
          }),
        ).toBe(true);

        // Request release via the current reservation while the retargeted write is still in flight.
        expect(observerRuntime.releaseRunReservation(retargetRunId, pubsub)).toBe(true);
        // Destination thread must remain occupied while the in-flight write and deferred hook are pending.
        expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId: destThread }, pubsub)).toBe(retargetRunId);
        expect(hookStarted).toBe(false);

        finishWrite!();
        await vi.waitFor(() => expect(hookStarted).toBe(true));
        expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId: destThread }, pubsub)).toBe(retargetRunId);

        releaseDeferredHook();
        await vi.waitFor(() => expect(hookFinished).toBe(true));
        await vi.waitFor(() =>
          expect(observerRuntime.getActiveThreadRunId({ resourceId, threadId: destThread }, pubsub)).toBeUndefined(),
        );
      } finally {
        releaseDeferredHook();
        tracker.finish();
        observerRuntime.releaseRunReservation(retargetRunId, pubsub);
      }
    } finally {
      sub1.unsubscribe();
    }
  });

  it('keeps local parked-owner takeover isolated on delayed transfer collisions, retries status changes between status and full-row reads in both waiters, and lets a displaced remote parked run resume cleanly', async () => {
    const pubsub = new ControlledLeasePubSub();
    const runtime = new AgentThreadStreamRuntime();
    const resourceId = 'res-local-collision';
    const thread1 = 'thread-local-1';
    const thread2 = 'thread-local-2';
    const key1 = [resourceId, thread1].join(AGENT_THREAD_KEY_SEPARATOR);
    const key2 = [resourceId, thread2].join(AGENT_THREAD_KEY_SEPARATOR);

    // 1. Local parked-owner delayed transfer collision: T2 reserves R and calls claimThreadLease
    // while T1's local transferLease is in flight. T2 must acquire its own lease on T2, T1 must
    // reject and release ONLY its unadopted attempt token on T1, and T2's lease stays intact.
    const localAgent = { id: 'local-collision-agent' } as Agent<any, any, any, any>;
    const parkedLocalRunId = 'local-parked-owner';
    let finishLocalParked!: () => void;
    const localParkedDone = new Promise<void>(resolve => {
      finishLocalParked = resolve;
    });
    const localParkedOutput = {
      runId: parkedLocalRunId,
      status: 'running',
      fullStream: new ReadableStream({
        start(controller) {
          controller.enqueue({
            type: 'tool-call-approval',
            runId: parkedLocalRunId,
            payload: { toolCallId: 'approval-local', toolName: 'confirm' },
          });
          controller.close();
        },
      }),
      _waitUntilFinished: () => localParkedDone,
    } as any;
    const regLocal = runtime.registerRun(
      localAgent,
      localParkedOutput,
      { runId: parkedLocalRunId, memory: { thread: thread1, resource: resourceId } },
      pubsub,
    );
    await waitForCondition(() => pubsub.owners.get(key1) !== undefined);
    localParkedOutput.status = 'suspended';
    finishLocalParked();
    await regLocal;
    await waitForCondition(() => runtime.isRunParked(parkedLocalRunId, pubsub));

    const collidingRunId = 'local-colliding-run-R';
    let atLocalTransfer!: () => void;
    const localTransferEntered = new Promise<void>(resolve => {
      atLocalTransfer = resolve;
    });
    let releaseLocalTransfer!: (won: boolean) => void;
    const localTransferGate = new Promise<boolean>(resolve => {
      releaseLocalTransfer = resolve;
    });
    let capturedLocalAttemptOwner: string | undefined;
    const releasedLocalTokens: Array<{ key: string; owner: string }> = [];
    const origTransfer = pubsub.transferLease.bind(pubsub);
    const origRelease = pubsub.releaseLease.bind(pubsub);
    const transferSpy = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (k === key1) {
        capturedLocalAttemptOwner = to;
        pubsub.owners.set(k, to);
        atLocalTransfer();
        return await localTransferGate;
      }
      return origTransfer(k, from, to, ttl);
    });
    const releaseSpy = vi.spyOn(pubsub, 'releaseLease').mockImplementation(async (k, o) => {
      releasedLocalTokens.push({ key: k, owner: o });
      return origRelease(k, o);
    });
    let releaseT2: (() => void) | undefined;
    try {
      const t1LocalTakeover = runtime.waitForThreadRunReservation(
        { runId: collidingRunId, memory: { thread: thread1, resource: resourceId } },
        pubsub,
        localAgent.id,
        localAgent,
      );
      await localTransferEntered;

      // T2 reserves R and genuinely runs claimThreadLease (must NOT be skipped by a prematurely installed T1 timer).
      releaseT2 = runtime.reserveRun(
        { runId: collidingRunId, memory: { thread: thread2, resource: resourceId } },
        pubsub,
        localAgent.id,
      );
      expect(releaseT2).toBeDefined();
      await runtime.claimThreadLease(
        localAgent,
        { runId: collidingRunId, memory: { thread: thread2, resource: resourceId } },
        pubsub,
      );
      const t2AcquiredOwner = pubsub.owners.get(key2);
      expect(t2AcquiredOwner).toBeTruthy();
      expect(t2AcquiredOwner).toContain(collidingRunId);

      // Now T1's transferLease resolves: T1 rejects, releases ONLY its unadopted token on T1, T2 stays intact.
      releaseLocalTransfer(true);
      await expect(t1LocalTakeover).rejects.toThrow(/already reserved for another thread/i);
      expect(capturedLocalAttemptOwner).toBeTruthy();
      expect(releasedLocalTokens.some(r => r.key === key1 && r.owner === capturedLocalAttemptOwner)).toBe(true);
      expect(releasedLocalTokens.some(r => r.key === key2)).toBe(false);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId: thread2 }, pubsub)).toBe(collidingRunId);
      expect(pubsub.owners.get(key2)).toBe(t2AcquiredOwner);
    } finally {
      releaseLocalTransfer(false);
      releaseT2?.();
      transferSpy.mockRestore();
      releaseSpy.mockRestore();
    }

    // 2. Both waitForCrossAgentThreadRun and waitForThreadRunReservation keep polling when a run
    // transitions from `suspended` to `running` between `loadWorkflowRunStatus` and `getWorkflowRunById`,
    // then suspends again; and a displaced remote parked run R1 can explicitly resume after R2 parks.
    const thread3 = 'thread-status-change-3';
    const key3 = [resourceId, thread3].join(AGENT_THREAD_KEY_SEPARATOR);
    const topic3 = `agent.thread-stream.${encodeURIComponent(resourceId)}%00${encodeURIComponent(thread3)}`;
    const displacedRunId = 'remote-run-r1';
    const ownerR1 = `mastra-thread-owner:${JSON.stringify([displacedRunId, 'remote-host', 'r1'])}`;
    let workflowStatus: 'suspended' | 'running' = 'suspended';
    let rowReadStatus: 'suspended' | 'running' = 'suspended';
    let claimLive = false;
    let atRowRead!: () => void;
    let rowReadGate: Promise<void> | undefined;
    let releaseRowRead!: () => void;
    let gateRowReadOnce = false;

    const agentA = {
      id: 'agent-a',
      getMastraInstance: () => ({
        getStorage: () => ({
          getStore: async (name: string) =>
            name === 'workflows'
              ? {
                  loadWorkflowRunStatus: async ({ workflowName, runId }: any) =>
                    workflowName === 'durable-agentic-loop' && runId === displacedRunId ? workflowStatus : null,
                  getWorkflowRunById: async ({ workflowName, runId }: any) => {
                    if (workflowName !== 'durable-agentic-loop' || runId !== displacedRunId) return null;
                    if (gateRowReadOnce) {
                      gateRowReadOnce = false;
                      atRowRead();
                      await rowReadGate;
                    }
                    return {
                      runId,
                      snapshot: {
                        status: rowReadStatus,
                        context: { input: { __workflowKind: 'durable-agent', agentId: 'agent-a' } },
                      },
                    };
                  },
                  supportsRunFencing: async () => true,
                  getRunOwnership: async ({ runId }: any) =>
                    runId === displacedRunId && claimLive
                      ? {
                          runId: displacedRunId,
                          ownerId: 'remote-owner',
                          generation: 1,
                          live: true,
                          expiresAt: new Date(Date.now() + 60_000),
                        }
                      : null,
                }
              : undefined,
        }),
      }),
    } as unknown as Agent<any, any, any, any>;

    const sub3 = await runtime.subscribeToThread(agentA, { resourceId, threadId: thread3 }, pubsub);
    try {
      pubsub.owners.set(key3, ownerR1);
      await pubsub.publish(topic3, {
        type: 'run-registered',
        runId: displacedRunId,
        data: {
          type: 'run-registered',
          runId: displacedRunId,
          streamId: 'r1-seg-1',
          streamSeq: 1,
          sourceId: 'remote-host',
          leaseOwner: ownerR1,
          agentId: 'agent-a',
        },
      });
      await pubsub.publish(topic3, {
        type: 'run-suspended',
        runId: displacedRunId,
        data: { type: 'run-suspended', runId: displacedRunId, streamId: 'r1-seg-1', leaseOwner: ownerR1 },
      });
      await waitForCondition(
        () => runtime.getActiveThreadRunId({ resourceId, threadId: thread3 }, pubsub) === displacedRunId,
      );
      await nextTick();

      // 2a. waitForCrossAgentThreadRun with gate between loadWorkflowRunStatus (`suspended`) and getWorkflowRunById (`running`).
      const enteredCross = new Promise<void>(resolve => {
        atRowRead = resolve;
      });
      rowReadGate = new Promise<void>(resolve => {
        releaseRowRead = resolve;
      });
      gateRowReadOnce = true;
      const crossWait = runtime.waitForCrossAgentThreadRun(
        agentA,
        { runId: 'r2-after-cross', memory: { thread: thread3, resource: resourceId } },
        pubsub,
        false,
      );
      await enteredCross;
      // Run resumes between status check and full-row read, then parks again shortly afterward.
      workflowStatus = 'running';
      rowReadStatus = 'running';
      releaseRowRead();
      setTimeout(() => {
        workflowStatus = 'suspended';
        rowReadStatus = 'suspended';
      }, 150);
      await crossWait;

      // 2b. waitForThreadRunReservation with the same gate between status check and full-row read,
      // completing remote takeover of R1 by R2.
      const enteredRes = new Promise<void>(resolve => {
        atRowRead = resolve;
      });
      rowReadGate = new Promise<void>(resolve => {
        releaseRowRead = resolve;
      });
      gateRowReadOnce = true;
      const r2Options = { runId: 'r2-displacing-r1', memory: { thread: thread3, resource: resourceId } };
      const resWait = runtime.waitForThreadRunReservation(r2Options, pubsub, 'agent-a', agentA);
      await enteredRes;
      workflowStatus = 'running';
      rowReadStatus = 'running';
      releaseRowRead();
      setTimeout(() => {
        workflowStatus = 'suspended';
        rowReadStatus = 'suspended';
      }, 150);
      await resWait;
      expect(runtime.getActiveThreadRunId({ resourceId, threadId: thread3 }, pubsub)).toBe('r2-displacing-r1');

      // 3. Register R2 locally and park it, then explicitly resume the displaced remote run R1 on the SAME thread:
      // stale remote routing indexes for R1 must NOT falsely reject R1's resume takeover.
      let finishR2!: () => void;
      const r2Done = new Promise<void>(resolve => {
        finishR2 = resolve;
      });
      const r2Output = {
        runId: 'r2-displacing-r1',
        status: 'running',
        fullStream: new ReadableStream({
          start(controller) {
            controller.enqueue({
              type: 'tool-call-approval',
              runId: 'r2-displacing-r1',
              payload: { toolCallId: 'approval-r2', toolName: 'confirm' },
            });
            controller.close();
          },
        }),
        _waitUntilFinished: () => r2Done,
      } as any;
      const regR2 = runtime.registerRun(agentA, r2Output, r2Options, pubsub);
      r2Output.status = 'suspended';
      finishR2();
      await regR2;
      await waitForCondition(() => runtime.isRunParked('r2-displacing-r1', pubsub));

      const resumeR1Options = { runId: displacedRunId, memory: { thread: thread3, resource: resourceId } };
      await runtime.waitForThreadRunReservation(resumeR1Options, pubsub, 'agent-a', agentA);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId: thread3 }, pubsub)).toBe(displacedRunId);
      runtime.releaseThreadRunReservation(displacedRunId, pubsub);
      await waitForCondition(() => pubsub.owners.get(key3) === undefined);
    } finally {
      releaseRowRead?.();
      sub3.unsubscribe();
    }
  });

  it('reconciles a transferred lease when a partial resume wins mid-transfer, rejects expired takeover grants past lease TTL, and keeps polling across repeated missing workflow rows until the suspended row appears', async () => {
    const pubsub = new ControlledLeasePubSub();
    const runtime = new AgentThreadStreamRuntime();
    const resourceId = 'res-late-ttl-missing';

    // 1. Partial resume wins while local parked-owner transferLease is pending -> lease is handed
    // back to the running predecessor and the contender waits instead of rotating the thread away.
    const tPartial = 'thread-partial-race';
    const kPartial = [resourceId, tPartial].join(AGENT_THREAD_KEY_SEPARATOR);
    const agentP = { id: 'agent-partial-race' } as Agent<any, any, any, any>;
    const runP = 'partial-race-run';
    let finishP!: () => void;
    const doneP = new Promise<void>(resolve => {
      finishP = resolve;
    });
    let partsP!: ReadableStreamDefaultController<unknown>;
    const outP = {
      runId: runP,
      status: 'running',
      fullStream: new ReadableStream({
        start(controller) {
          partsP = controller;
        },
      }),
      _waitUntilFinished: () => doneP,
    } as any;
    const publishSpyP = vi.spyOn(pubsub, 'publish');
    const regP = runtime.registerRun(
      agentP,
      outP,
      { runId: runP, memory: { thread: tPartial, resource: resourceId } },
      pubsub,
      { continuation: 'across-suspension' },
    );
    partsP.enqueue({ type: 'tool-call-approval', runId: runP, payload: { toolCallId: 'c1', toolName: 'one' } });
    partsP.enqueue({ type: 'tool-call-approval', runId: runP, payload: { toolCallId: 'c2', toolName: 'two' } });
    await vi.waitFor(() =>
      expect(
        publishSpyP.mock.calls.filter(([, event]) => (event as any).data?.part?.type === 'tool-call-approval'),
      ).toHaveLength(2),
    );
    publishSpyP.mockRestore();
    await waitForCondition(() => pubsub.owners.get(kPartial) !== undefined);
    outP.status = 'suspended';
    await waitForCondition(() => runtime.isRunParked(runP, pubsub));
    const originalOwnerP = pubsub.owners.get(kPartial)!;

    let atPartialTransfer!: () => void;
    const partialTransferEntered = new Promise<void>(resolve => {
      atPartialTransfer = resolve;
    });
    let releasePartialTransfer!: (won: boolean) => void;
    const partialTransferGate = new Promise<boolean>(resolve => {
      releasePartialTransfer = resolve;
    });
    const origTransfer = pubsub.transferLease.bind(pubsub);
    let interceptPartial = true;
    const partialSpy = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (interceptPartial && k === kPartial) {
        interceptPartial = false;
        pubsub.owners.set(k, to);
        atPartialTransfer();
        return await partialTransferGate;
      }
      return origTransfer(k, from, to, ttl);
    });
    try {
      let contenderDone = false;
      const contender = runtime
        .waitForThreadRunReservation(
          { runId: 'contender-after-partial-race', memory: { thread: tPartial, resource: resourceId } },
          pubsub,
          agentP.id,
          agentP,
        )
        .then(() => {
          contenderDone = true;
        });
      await partialTransferEntered;

      // Partial resume arrives while contender's transferLease is pending.
      const resumedSeg = { runId: runP, status: 'running', consumeStream: async () => {} } as any;
      expect(
        runtime.continueRun(
          agentP,
          resumedSeg,
          { runId: runP, memory: { thread: tPartial, resource: resourceId }, toolCallId: 'c1' } as any,
          pubsub,
        ),
      ).toBe(true);

      releasePartialTransfer(true);
      await new Promise(resolve => setTimeout(resolve, 40));
      // Contender must NOT have rotated the thread away, and the lease must be handed back to originalOwnerP.
      expect(contenderDone).toBe(false);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId: tPartial }, pubsub)).toBe(runP);
      expect(pubsub.owners.get(kPartial)).toBe(originalOwnerP);

      resumedSeg.status = 'success';
      outP.status = 'success';
      partsP.close();
      finishP();
      await regP;
      await contender;
      expect(contenderDone).toBe(true);
    } finally {
      releasePartialTransfer(false);
      partialSpy.mockRestore();
    }

    // 2a. Delayed LOCAL parked-owner transfer acknowledgement arriving past lease TTL while another
    // process took the thread must NOT install renewal, adopt the lease, or touch the foreign winner.
    const tLateLocal = 'thread-late-ttl-local';
    const kLateLocal = [resourceId, tLateLocal].join(AGENT_THREAD_KEY_SEPARATOR);
    const localLateAgent = { id: 'agent-late-ttl-local' } as Agent<any, any, any, any>;
    const localParkedRun = 'local-late-ttl-run';
    const localForeignOwner = `mastra-thread-owner:${JSON.stringify(['other-local-winner', 'other-host', 'lw1'])}`;
    let finishLocalLate!: () => void;
    const doneLocalLate = new Promise<void>(resolve => {
      finishLocalLate = resolve;
    });
    const outLocalLate = {
      runId: localParkedRun,
      status: 'running',
      fullStream: new ReadableStream({
        start(controller) {
          controller.enqueue({
            type: 'tool-call-approval',
            runId: localParkedRun,
            payload: { toolCallId: 'c-late-local', toolName: 'confirm' },
          });
          controller.close();
        },
      }),
      _waitUntilFinished: () => doneLocalLate,
    } as any;
    const regLocalLate = runtime.registerRun(
      localLateAgent,
      outLocalLate,
      { runId: localParkedRun, memory: { thread: tLateLocal, resource: resourceId } },
      pubsub,
    );
    outLocalLate.status = 'suspended';
    finishLocalLate();
    await regLocalLate;
    await waitForCondition(
      () => runtime.isRunParked(localParkedRun, pubsub) && pubsub.owners.get(kLateLocal) !== undefined,
    );

    let localClockOffset = 0;
    const realDateNowLocal = Date.now;
    const localNowSpy = vi.spyOn(Date, 'now').mockImplementation(() => realDateNowLocal() + localClockOffset);
    let atLocalLateTransfer!: () => void;
    const localLateTransferEntered = new Promise<void>(resolve => {
      atLocalLateTransfer = resolve;
    });
    let releaseLocalLateTransfer!: (won: boolean) => void;
    const localLateTransferGate = new Promise<boolean>(resolve => {
      releaseLocalLateTransfer = resolve;
    });
    let holdLocalLateTransfer = true;
    const localLateTransferSpy = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (holdLocalLateTransfer && k === kLateLocal) {
        holdLocalLateTransfer = false;
        atLocalLateTransfer();
        return await localLateTransferGate;
      }
      return origTransfer(k, from, to, ttl);
    });
    try {
      const localLateAbort = new AbortController();
      let localLateTookOver = false;
      const localLateWait = runtime
        .waitForThreadRunReservation(
          {
            runId: 'expired-local-grant-contender',
            memory: { thread: tLateLocal, resource: resourceId },
            abortSignal: localLateAbort.signal,
          },
          pubsub,
          localLateAgent.id,
          localLateAgent,
        )
        .then(() => {
          localLateTookOver = true;
        });
      await localLateTransferEntered;

      localClockOffset = runtime.threadLeaseTtlMs + 5_000;
      pubsub.owners.set(kLateLocal, localForeignOwner);
      releaseLocalLateTransfer(true);

      await new Promise(resolve => setTimeout(resolve, 60));
      expect(localLateTookOver).toBe(false);
      expect(pubsub.owners.get(kLateLocal)).toBe(localForeignOwner);
      localLateAbort.abort(new Error('done-local'));
      await expect(localLateWait).rejects.toThrow('done-local');
    } finally {
      releaseLocalLateTransfer(false);
      localLateTransferSpy.mockRestore();
      localNowSpy.mockRestore();
    }

    // 2b. Delayed remote transfer acknowledgement arriving past lease TTL while another process took
    // the thread must NOT install renewal or claim the thread.
    const tLate = 'thread-late-ttl';
    const kLate = [resourceId, tLate].join(AGENT_THREAD_KEY_SEPARATOR);
    const topicLate = `agent.thread-stream.${encodeURIComponent(resourceId)}%00${encodeURIComponent(tLate)}`;
    const parkedLate = 'remote-late-ttl-run';
    const ownerLate = `mastra-thread-owner:${JSON.stringify([parkedLate, 'remote-host', 's1'])}`;
    const foreignOwner = `mastra-thread-owner:${JSON.stringify(['other-winner-run', 'other-host', 'w1'])}`;
    const lateAgent = {
      id: 'agent-late-ttl',
      getMastraInstance: () => ({
        getStorage: () => ({
          getStore: async (name: string) =>
            name === 'workflows'
              ? {
                  loadWorkflowRunStatus: async ({ workflowName, runId }: any) =>
                    workflowName === 'durable-agentic-loop' && runId === parkedLate ? 'suspended' : null,
                  getWorkflowRunById: async ({ workflowName, runId }: any) =>
                    workflowName === 'durable-agentic-loop' && runId === parkedLate
                      ? {
                          runId,
                          snapshot: {
                            status: 'suspended',
                            context: { input: { __workflowKind: 'durable-agent', agentId: 'agent-late-ttl' } },
                          },
                        }
                      : null,
                  supportsRunFencing: async () => true,
                  getRunOwnership: async () => null,
                }
              : undefined,
        }),
      }),
    } as unknown as Agent<any, any, any, any>;

    const subLate = await runtime.subscribeToThread(lateAgent, { resourceId, threadId: tLate }, pubsub);
    let clockOffset = 0;
    const realDateNow = Date.now;
    const nowSpy = vi.spyOn(Date, 'now').mockImplementation(() => realDateNow() + clockOffset);
    let atLateTransfer!: () => void;
    const lateTransferEntered = new Promise<void>(resolve => {
      atLateTransfer = resolve;
    });
    let releaseLateTransfer!: (won: boolean) => void;
    const lateTransferGate = new Promise<boolean>(resolve => {
      releaseLateTransfer = resolve;
    });
    let holdLateTransfer = true;
    const lateTransferSpy = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (holdLateTransfer && k === kLate) {
        holdLateTransfer = false;
        atLateTransfer();
        return await lateTransferGate;
      }
      return origTransfer(k, from, to, ttl);
    });
    try {
      pubsub.owners.set(kLate, ownerLate);
      await pubsub.publish(topicLate, {
        type: 'run-registered',
        runId: parkedLate,
        data: {
          type: 'run-registered',
          runId: parkedLate,
          streamId: 'late-s1',
          streamSeq: 1,
          sourceId: 'remote-host',
          leaseOwner: ownerLate,
          agentId: 'agent-late-ttl',
        },
      });
      await pubsub.publish(topicLate, {
        type: 'run-suspended',
        runId: parkedLate,
        data: { type: 'run-suspended', runId: parkedLate, streamId: 'late-s1', leaseOwner: ownerLate },
      });
      await waitForCondition(
        () => runtime.getActiveThreadRunId({ resourceId, threadId: tLate }, pubsub) === parkedLate,
      );
      await nextTick();

      const lateAbort = new AbortController();
      let lateTookOver = false;
      const lateWait = runtime
        .waitForThreadRunReservation(
          {
            runId: 'expired-grant-contender',
            memory: { thread: tLate, resource: resourceId },
            abortSignal: lateAbort.signal,
          },
          pubsub,
          lateAgent.id,
          lateAgent,
        )
        .then(() => {
          lateTookOver = true;
        });
      await lateTransferEntered;

      // Advance clock past TTL and let another process take the expired lease before the ack arrives.
      clockOffset = runtime.threadLeaseTtlMs + 5_000;
      pubsub.owners.set(kLate, foreignOwner);
      releaseLateTransfer(true);

      await new Promise(resolve => setTimeout(resolve, 60));
      // Must NOT have adopted the expired grant or touched the foreign winner's lease.
      expect(lateTookOver).toBe(false);
      expect(pubsub.owners.get(kLate)).toBe(foreignOwner);
      lateAbort.abort(new Error('done'));
      await expect(lateWait).rejects.toThrow('done');
    } finally {
      releaseLateTransfer(false);
      lateTransferSpy.mockRestore();
      nowSpy.mockRestore();
      subLate.unsubscribe();
    }

    // 3. Delayed ordinary subscriber + repeated missing workflow rows: stall the ordinary subscriber's
    // `run-suspended` storage read behind a gate so `suspendedRunIds` is guaranteed unset while the
    // private waiter wakes directly from `run-suspended`, observes 3 consecutive `missing` reads after
    // `sawSuspendedSignal` resets, and completes takeover once the 4th read finds the owned suspended row.
    const tMissing = 'thread-missing-rows';
    const kMissing = [resourceId, tMissing].join(AGENT_THREAD_KEY_SEPARATOR);
    const topicMissing = `agent.thread-stream.${encodeURIComponent(resourceId)}%00${encodeURIComponent(tMissing)}`;
    const parkedMissing = 'remote-missing-rows-run';
    const ownerMissing = `mastra-thread-owner:${JSON.stringify([parkedMissing, 'remote-host', 'm1'])}`;
    let releaseOrdinarySubRead!: () => void;
    const ordinarySubReadGate = new Promise<void>(resolve => {
      releaseOrdinarySubRead = resolve;
    });
    let stallFirstRead = true;
    let missingReadsRemaining = 3;
    let missingCalls = 0;
    const missingAgent = {
      id: 'agent-missing-rows',
      getMastraInstance: () => ({
        getStorage: () => ({
          getStore: async (name: string) =>
            name === 'workflows'
              ? {
                  loadWorkflowRunStatus: async ({ workflowName, runId }: any) => {
                    if (workflowName !== 'durable-agentic-loop' || runId !== parkedMissing) return null;
                    if (stallFirstRead) {
                      stallFirstRead = false;
                      await ordinarySubReadGate;
                      return 'suspended';
                    }
                    missingCalls += 1;
                    if (missingReadsRemaining > 0) {
                      missingReadsRemaining -= 1;
                      return null;
                    }
                    return 'suspended';
                  },
                  getWorkflowRunById: async ({ workflowName, runId }: any) =>
                    workflowName === 'durable-agentic-loop' && runId === parkedMissing && missingReadsRemaining === 0
                      ? {
                          runId,
                          snapshot: {
                            status: 'suspended',
                            context: { input: { __workflowKind: 'durable-agent', agentId: 'agent-missing-rows' } },
                          },
                        }
                      : null,
                  supportsRunFencing: async () => true,
                  getRunOwnership: async () => null,
                }
              : undefined,
        }),
      }),
    } as unknown as Agent<any, any, any, any>;

    const subMissing = await runtime.subscribeToThread(missingAgent, { resourceId, threadId: tMissing }, pubsub);
    try {
      pubsub.owners.set(kMissing, ownerMissing);
      await pubsub.publish(topicMissing, {
        type: 'run-registered',
        runId: parkedMissing,
        data: {
          type: 'run-registered',
          runId: parkedMissing,
          streamId: 'm-s1',
          streamSeq: 1,
          sourceId: 'remote-host',
          leaseOwner: ownerMissing,
          agentId: 'agent-missing-rows',
        },
      });
      await waitForCondition(
        () => runtime.getActiveThreadRunId({ resourceId, threadId: tMissing }, pubsub) === parkedMissing,
      );

      const missingTakeover = runtime.waitForThreadRunReservation(
        { runId: 'takeover-after-missing-rows', memory: { thread: tMissing, resource: resourceId } },
        pubsub,
        missingAgent.id,
        missingAgent,
      );
      await nextTick();

      // Publish run-suspended: ordinary subscriber stalls on its first read (`suspendedRunIds` stays false),
      // while the private waiter wakes, sees 3 consecutive `missing` reads, and keeps polling until read #4 succeeds.
      await pubsub.publish(topicMissing, {
        type: 'run-suspended',
        runId: parkedMissing,
        data: { type: 'run-suspended', runId: parkedMissing, streamId: 'm-s1', leaseOwner: ownerMissing },
      });
      await missingTakeover;
      expect(missingCalls).toBeGreaterThanOrEqual(4);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId: tMissing }, pubsub)).toBe(
        'takeover-after-missing-rows',
      );
      runtime.releaseThreadRunReservation('takeover-after-missing-rows', pubsub);
      await waitForCondition(() => pubsub.owners.get(kMissing) === undefined);
    } finally {
      releaseOrdinarySubRead();
      subMissing.unsubscribe();
    }
  });

  it('fences a partially resumed execution when lease handback fails or stalls after contender abort, and honors cancellation across late lease confirmation', async () => {
    const pubsub = new ControlledLeasePubSub();
    const runtime = new AgentThreadStreamRuntime();
    const resourceId = 'res-handback-fence-cancel';

    const startParkedWithTwoApprovals = async (
      threadId: string,
      runId: string,
      agentId: string,
      onAbortRunStream?: () => void,
    ) => {
      const key = [resourceId, threadId].join(AGENT_THREAD_KEY_SEPARATOR);
      const agent = {
        id: agentId,
        abortRunStream: () => {
          onAbortRunStream?.();
          return true;
        },
      } as unknown as Agent<any, any, any, any>;
      let finish!: () => void;
      const done = new Promise<void>(resolve => {
        finish = resolve;
      });
      let parts!: ReadableStreamDefaultController<unknown>;
      const output = {
        runId,
        status: 'running',
        fullStream: new ReadableStream({
          start(controller) {
            parts = controller;
          },
        }),
        _waitUntilFinished: () => done,
      } as any;
      const publishSpy = vi.spyOn(pubsub, 'publish');
      const reg = runtime.registerRun(
        agent,
        output,
        { runId, memory: { thread: threadId, resource: resourceId } },
        pubsub,
        {
          continuation: 'across-suspension',
        },
      );
      parts.enqueue({ type: 'tool-call-approval', runId, payload: { toolCallId: 'c1', toolName: 'one' } });
      parts.enqueue({ type: 'tool-call-approval', runId, payload: { toolCallId: 'c2', toolName: 'two' } });
      await vi.waitFor(() =>
        expect(
          publishSpy.mock.calls.filter(([, event]) => (event as any).data?.part?.type === 'tool-call-approval'),
        ).toHaveLength(2),
      );
      publishSpy.mockRestore();
      await waitForCondition(() => pubsub.owners.get(key) !== undefined);
      output.status = 'suspended';
      await waitForCondition(() => runtime.isRunParked(runId, pubsub));
      return {
        key,
        agent,
        output,
        reg,
        cleanup: async () => {
          output.status = 'success';
          parts.close();
          finish();
          await reg;
        },
      };
    };

    const origTransfer = pubsub.transferLease.bind(pubsub);

    // 1. Failed reverse handback after partial resume wins mid-transfer:
    // predecessor MUST be lease-loss fenced (`verifyRunLease` rejects with AgentThreadLeaseLostError),
    // and contender's unadopted token MUST be released.
    let abortedFailedHandback = false;
    const case1 = await startParkedWithTwoApprovals('t-failed-handback', 'run-failed-handback', 'agent-fh', () => {
      abortedFailedHandback = true;
    });
    let atFwd1!: () => void;
    const fwd1Entered = new Promise<void>(resolve => {
      atFwd1 = resolve;
    });
    let releaseFwd1!: (won: boolean) => void;
    const fwd1Gate = new Promise<boolean>(resolve => {
      releaseFwd1 = resolve;
    });
    let step1 = 0;
    const spy1 = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (k === case1.key) {
        step1 += 1;
        if (step1 === 1) {
          pubsub.owners.set(k, to);
          atFwd1();
          return await fwd1Gate;
        }
        if (step1 === 2) {
          // Reverse handback fails.
          return false;
        }
      }
      return origTransfer(k, from, to, ttl);
    });
    try {
      const abort1 = new AbortController();
      const contender1 = runtime.waitForThreadRunReservation(
        {
          runId: 'contender-fh',
          memory: { thread: 't-failed-handback', resource: resourceId },
          abortSignal: abort1.signal,
        },
        pubsub,
        case1.agent.id,
        case1.agent,
      );
      await fwd1Entered;

      const resumed1 = { runId: 'run-failed-handback', status: 'running', consumeStream: async () => {} } as any;
      expect(
        runtime.continueRun(
          case1.agent,
          resumed1,
          {
            runId: 'run-failed-handback',
            memory: { thread: 't-failed-handback', resource: resourceId },
            toolCallId: 'c1',
          } as any,
          pubsub,
        ),
      ).toBe(true);

      releaseFwd1(true);
      await vi.waitFor(async () => {
        await expect(verifyRunLease('run-failed-handback')).rejects.toThrow(AgentThreadLeaseLostError);
      });
      expect(abortedFailedHandback).toBe(true);
      expect(pubsub.owners.get(case1.key)).toBeUndefined();
      abort1.abort(new Error('stop-fh'));
      await expect(contender1).rejects.toThrow('stop-fh');
      resumed1.status = 'aborted';
      await case1.cleanup();
    } finally {
      releaseFwd1(false);
      spy1.mockRestore();
    }

    // 2. Contender aborts during transferLease, then transferLease resolves `true` late while
    // predecessor partially resumed and reverse handback rejects: late cleanup MUST fence
    // the resumed predecessor and release the unadopted token.
    let abortedLateWin = false;
    const case2 = await startParkedWithTwoApprovals('t-late-win-fence', 'run-late-win-fence', 'agent-lw', () => {
      abortedLateWin = true;
    });
    let atFwd2!: () => void;
    const fwd2Entered = new Promise<void>(resolve => {
      atFwd2 = resolve;
    });
    let releaseFwd2!: (won: boolean) => void;
    const fwd2Gate = new Promise<boolean>(resolve => {
      releaseFwd2 = resolve;
    });
    let step2 = 0;
    const spy2 = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (k === case2.key) {
        step2 += 1;
        if (step2 === 1) {
          pubsub.owners.set(k, to);
          atFwd2();
          return await fwd2Gate;
        }
        if (step2 === 2) {
          throw new Error('reverse transfer backend failure');
        }
      }
      return origTransfer(k, from, to, ttl);
    });
    try {
      const abort2 = new AbortController();
      const contender2 = runtime.waitForThreadRunReservation(
        {
          runId: 'contender-lw',
          memory: { thread: 't-late-win-fence', resource: resourceId },
          abortSignal: abort2.signal,
        },
        pubsub,
        case2.agent.id,
        case2.agent,
      );
      await fwd2Entered;

      const resumed2 = { runId: 'run-late-win-fence', status: 'running', consumeStream: async () => {} } as any;
      expect(
        runtime.continueRun(
          case2.agent,
          resumed2,
          {
            runId: 'run-late-win-fence',
            memory: { thread: 't-late-win-fence', resource: resourceId },
            toolCallId: 'c1',
          } as any,
          pubsub,
        ),
      ).toBe(true);

      // Contender aborts BEFORE forward transfer settles.
      abort2.abort(new Error('contender-cancelled'));
      await expect(contender2).rejects.toThrow('contender-cancelled');

      // Forward transfer resolves `true` late -> reverse handback rejects -> predecessor fenced.
      releaseFwd2(true);
      await vi.waitFor(async () => {
        await expect(verifyRunLease('run-late-win-fence')).rejects.toThrow(AgentThreadLeaseLostError);
      });
      expect(abortedLateWin).toBe(true);
      expect(pubsub.owners.get(case2.key)).toBeUndefined();
      resumed2.status = 'aborted';
      await case2.cleanup();
    } finally {
      releaseFwd2(false);
      spy2.mockRestore();
    }

    // 3. Cancellation triggered AFTER late lease confirmation finishes `#awaitWithAbort` and
    // `#confirmLateTakeoverLease`'s own abort check (so `#confirmLateTakeoverLease` returns
    // `reconfirmSentAt` and ONLY the caller's post-confirmation guard can catch it) must abort
    // cleanly and release the unadopted token on BOTH local and remote takeover.
    const case3 = await startParkedWithTwoApprovals('t-cancel-after-confirm', 'run-cancel-confirm', 'agent-cc');
    let clockOffset3 = 0;
    let renewReturned3 = false;
    let firedPostConfirm3 = false;
    const realNow3 = Date.now;
    const abort3 = new AbortController();
    const nowSpy3 = vi.spyOn(Date, 'now').mockImplementation(() => {
      if (renewReturned3 && !firedPostConfirm3) {
        firedPostConfirm3 = true;
        // Runs inside `#confirmLateTakeoverLease`'s final `Date.now() < reconfirmSentAt + TTL` check,
        // AFTER `#awaitWithAbort` and `#confirmLateTakeoverLease`'s own abort check already passed.
        abort3.abort(new Error('post-confirm-abort-local'));
      }
      return realNow3() + clockOffset3;
    });
    const origRenew = pubsub.renewLease.bind(pubsub);
    const spy3Transfer = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (k === case3.key) {
        const ok = await origTransfer(k, from, to, ttl);
        // Push clock past TTL so #confirmLateTakeoverLease runs its async renewLease path.
        clockOffset3 = runtime.threadLeaseTtlMs + 1_000;
        return ok;
      }
      return origTransfer(k, from, to, ttl);
    });
    const spy3Renew = vi.spyOn(pubsub, 'renewLease').mockImplementation(async (k, owner, ttl) => {
      if (k === case3.key) {
        const ok = await origRenew(k, owner, ttl);
        renewReturned3 = true;
        return ok;
      }
      return origRenew(k, owner, ttl);
    });
    try {
      await expect(
        runtime.waitForThreadRunReservation(
          {
            runId: 'contender-cc-local',
            memory: { thread: 't-cancel-after-confirm', resource: resourceId },
            abortSignal: abort3.signal,
          },
          pubsub,
          case3.agent.id,
          case3.agent,
        ),
      ).rejects.toThrow('post-confirm-abort-local');
      expect(firedPostConfirm3).toBe(true);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId: 't-cancel-after-confirm' }, pubsub)).toBe(
        'run-cancel-confirm',
      );
      await waitForCondition(() => pubsub.owners.get(case3.key) === undefined);
      await case3.cleanup();
    } finally {
      spy3Renew.mockRestore();
      spy3Transfer.mockRestore();
      nowSpy3.mockRestore();
    }

    // 4. Same exact post-confirmation cancellation window on remote takeover (`tryRotateRemoteParked`).
    const tRemoteCancel = 't-remote-cancel-confirm';
    const kRemoteCancel = [resourceId, tRemoteCancel].join(AGENT_THREAD_KEY_SEPARATOR);
    const topicRemoteCancel = `agent.thread-stream.${encodeURIComponent(resourceId)}%00${encodeURIComponent(tRemoteCancel)}`;
    const parkedRemoteId = 'remote-cancel-confirm-run';
    const ownerRemoteCancel = `mastra-thread-owner:${JSON.stringify([parkedRemoteId, 'remote-host', 'rc1'])}`;
    const remoteCancelAgent = {
      id: 'agent-remote-cc',
      getMastraInstance: () => ({
        getStorage: () => ({
          getStore: async (name: string) =>
            name === 'workflows'
              ? {
                  loadWorkflowRunStatus: async ({ workflowName, runId }: any) =>
                    workflowName === 'durable-agentic-loop' && runId === parkedRemoteId ? 'suspended' : null,
                  getWorkflowRunById: async ({ workflowName, runId }: any) =>
                    workflowName === 'durable-agentic-loop' && runId === parkedRemoteId
                      ? {
                          runId,
                          snapshot: {
                            status: 'suspended',
                            context: { input: { __workflowKind: 'durable-agent', agentId: 'agent-remote-cc' } },
                          },
                        }
                      : null,
                  supportsRunFencing: async () => true,
                  getRunOwnership: async () => null,
                }
              : undefined,
        }),
      }),
    } as unknown as Agent<any, any, any, any>;
    const subRC = await runtime.subscribeToThread(remoteCancelAgent, { resourceId, threadId: tRemoteCancel }, pubsub);
    let clockOffset4 = 0;
    let renewReturned4 = false;
    let firedPostConfirm4 = false;
    const realNow4 = Date.now;
    const abort4 = new AbortController();
    const nowSpy4 = vi.spyOn(Date, 'now').mockImplementation(() => {
      if (renewReturned4 && !firedPostConfirm4) {
        firedPostConfirm4 = true;
        abort4.abort(new Error('post-confirm-abort-remote'));
      }
      return realNow4() + clockOffset4;
    });
    const spy4Transfer = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (k === kRemoteCancel) {
        const ok = await origTransfer(k, from, to, ttl);
        clockOffset4 = runtime.threadLeaseTtlMs + 1_000;
        return ok;
      }
      return origTransfer(k, from, to, ttl);
    });
    const spy4Renew = vi.spyOn(pubsub, 'renewLease').mockImplementation(async (k, owner, ttl) => {
      if (k === kRemoteCancel) {
        const ok = await origRenew(k, owner, ttl);
        renewReturned4 = true;
        return ok;
      }
      return origRenew(k, owner, ttl);
    });
    try {
      pubsub.owners.set(kRemoteCancel, ownerRemoteCancel);
      await pubsub.publish(topicRemoteCancel, {
        type: 'run-registered',
        runId: parkedRemoteId,
        data: {
          type: 'run-registered',
          runId: parkedRemoteId,
          streamId: 'rc-s1',
          streamSeq: 1,
          sourceId: 'remote-host',
          leaseOwner: ownerRemoteCancel,
          agentId: 'agent-remote-cc',
        },
      });
      await pubsub.publish(topicRemoteCancel, {
        type: 'run-suspended',
        runId: parkedRemoteId,
        data: { type: 'run-suspended', runId: parkedRemoteId, streamId: 'rc-s1', leaseOwner: ownerRemoteCancel },
      });
      await waitForCondition(
        () => runtime.getActiveThreadRunId({ resourceId, threadId: tRemoteCancel }, pubsub) === parkedRemoteId,
      );
      await nextTick();

      await expect(
        runtime.waitForThreadRunReservation(
          {
            runId: 'contender-cc-remote',
            memory: { thread: tRemoteCancel, resource: resourceId },
            abortSignal: abort4.signal,
          },
          pubsub,
          remoteCancelAgent.id,
          remoteCancelAgent,
        ),
      ).rejects.toThrow('post-confirm-abort-remote');
      expect(firedPostConfirm4).toBe(true);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId: tRemoteCancel }, pubsub)).toBe(parkedRemoteId);
      await waitForCondition(() => pubsub.owners.get(kRemoteCancel) === undefined);
    } finally {
      spy4Renew.mockRestore();
      spy4Transfer.mockRestore();
      nowSpy4.mockRestore();
      subRC.unsubscribe();
    }

    // 5. Stalled reverse transfer on partial-resume race: contender abort must NOT hang waiting
    // on the stalled reverse transfer, must immediately lease-loss fence the resumed predecessor,
    // and late reverse-transfer completion must release the unadopted token cleanly.
    const case5 = await startParkedWithTwoApprovals('t-stalled-restore', 'run-stalled-restore', 'agent-sr');
    let atFwd5!: () => void;
    const fwd5Entered = new Promise<void>(resolve => {
      atFwd5 = resolve;
    });
    let releaseFwd5!: (won: boolean) => void;
    const fwd5Gate = new Promise<boolean>(resolve => {
      releaseFwd5 = resolve;
    });
    let atRev5!: () => void;
    const rev5Entered = new Promise<void>(resolve => {
      atRev5 = resolve;
    });
    let releaseRev5!: (won: boolean) => void;
    const rev5Gate = new Promise<boolean>(resolve => {
      releaseRev5 = resolve;
    });
    let step5 = 0;
    const spy5 = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (k === case5.key) {
        step5 += 1;
        if (step5 === 1) {
          pubsub.owners.set(k, to);
          atFwd5();
          return await fwd5Gate;
        }
        if (step5 === 2) {
          atRev5();
          const won = await rev5Gate;
          if (won) pubsub.owners.set(k, to);
          return won;
        }
      }
      return origTransfer(k, from, to, ttl);
    });
    try {
      const abort5 = new AbortController();
      const contender5 = runtime.waitForThreadRunReservation(
        {
          runId: 'contender-sr',
          memory: { thread: 't-stalled-restore', resource: resourceId },
          abortSignal: abort5.signal,
        },
        pubsub,
        case5.agent.id,
        case5.agent,
      );
      await fwd5Entered;

      const resumed5 = { runId: 'run-stalled-restore', status: 'running', consumeStream: async () => {} } as any;
      expect(
        runtime.continueRun(
          case5.agent,
          resumed5,
          {
            runId: 'run-stalled-restore',
            memory: { thread: 't-stalled-restore', resource: resourceId },
            toolCallId: 'c1',
          } as any,
          pubsub,
        ),
      ).toBe(true);

      releaseFwd5(true);
      await rev5Entered;

      // While the reverse handback is stalled, tool execution on the resumed predecessor MUST
      // remain synchronously blocked by the temporary fence (never succeeding without a lease).
      let midTransferLeaseSettled = false;
      const midTransferCheck = verifyRunLease('run-stalled-restore').then(
        () => {
          midTransferLeaseSettled = true;
        },
        error => {
          midTransferLeaseSettled = true;
          throw error;
        },
      );
      midTransferCheck.catch(() => {});
      await new Promise(resolve => setTimeout(resolve, 30));
      expect(midTransferLeaseSettled).toBe(false);

      // Abort contender while reverse transfer is stalled: contender must reject immediately
      // and BOTH the in-flight `verifyRunLease` call and subsequent checks reject with AgentThreadLeaseLostError.
      abort5.abort(new Error('abort-during-stalled-restore'));
      await expect(contender5).rejects.toThrow('abort-during-stalled-restore');
      await expect(midTransferCheck).rejects.toThrow(AgentThreadLeaseLostError);
      await expect(verifyRunLease('run-stalled-restore')).rejects.toThrow(AgentThreadLeaseLostError);

      // Late completion of the stalled reverse transfer releases the unadopted token cleanly.
      releaseRev5(true);
      await waitForCondition(() => pubsub.owners.get(case5.key) === undefined);
      resumed5.status = 'aborted';
      await case5.cleanup();
    } finally {
      releaseFwd5(false);
      releaseRev5(false);
      spy5.mockRestore();
    }

    // 6. When reverse handback SUCCEEDS after pausing, a tool blocked on the temporary fence
    // unblocks once verified ownership is restored.
    const case6 = await startParkedWithTwoApprovals('t-restored-fence', 'run-restored-fence', 'agent-rf');
    let atFwd6!: () => void;
    const fwd6Entered = new Promise<void>(resolve => {
      atFwd6 = resolve;
    });
    let releaseFwd6!: (won: boolean) => void;
    const fwd6Gate = new Promise<boolean>(resolve => {
      releaseFwd6 = resolve;
    });
    let atRev6!: () => void;
    const rev6Entered = new Promise<void>(resolve => {
      atRev6 = resolve;
    });
    let releaseRev6!: (won: boolean) => void;
    const rev6Gate = new Promise<boolean>(resolve => {
      releaseRev6 = resolve;
    });
    let step6 = 0;
    const spy6 = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (k === case6.key) {
        step6 += 1;
        if (step6 === 1) {
          pubsub.owners.set(k, to);
          atFwd6();
          return await fwd6Gate;
        }
        if (step6 === 2) {
          atRev6();
          const won = await rev6Gate;
          if (won) pubsub.owners.set(k, to);
          return won;
        }
      }
      return origTransfer(k, from, to, ttl);
    });
    try {
      const abort6 = new AbortController();
      const contender6 = runtime.waitForThreadRunReservation(
        {
          runId: 'contender-rf',
          memory: { thread: 't-restored-fence', resource: resourceId },
          abortSignal: abort6.signal,
        },
        pubsub,
        case6.agent.id,
        case6.agent,
      );
      await fwd6Entered;
      const resumed6 = { runId: 'run-restored-fence', status: 'running', consumeStream: async () => {} } as any;
      expect(
        runtime.continueRun(
          case6.agent,
          resumed6,
          {
            runId: 'run-restored-fence',
            memory: { thread: 't-restored-fence', resource: resourceId },
            toolCallId: 'c1',
          } as any,
          pubsub,
        ),
      ).toBe(true);

      releaseFwd6(true);
      await rev6Entered;

      let midRestoreResolved = false;
      const midRestoreCheck = verifyRunLease('run-restored-fence').then(() => {
        midRestoreResolved = true;
      });
      await new Promise(resolve => setTimeout(resolve, 30));
      expect(midRestoreResolved).toBe(false);

      releaseRev6(true);
      await midRestoreCheck;
      expect(midRestoreResolved).toBe(true);

      abort6.abort(new Error('done-rf'));
      await expect(contender6).rejects.toThrow('done-rf');
      resumed6.status = 'success';
      await case6.cleanup();
    } finally {
      releaseFwd6(false);
      releaseRev6(false);
      spy6.mockRestore();
    }

    // 7. An in-flight `verifyRunLease` call that started BEFORE forward transfer (holding a delayed
    // `getLeaseOwner` response matching the original owner) must revalidate against its OWN runtime's
    // replacement temporary fence — even when a second independent runtime registers a healthy fence
    // under the same public `runId` before the delayed read resolves.
    const case7 = await startParkedWithTwoApprovals('t-inflight-fence', 'run-inflight-fence', 'agent-if');
    const origOwner7 = pubsub.owners.get(case7.key)!;
    const otherPubsub7 = new ControlledLeasePubSub();
    const otherAgent7 = { id: 'agent-if-other', abortRunStream: () => true } as unknown as Agent<any, any, any, any>;
    let otherOutput7: { status: string; finish: () => void; closeParts: () => void } | undefined;
    const origGetOwner = pubsub.getLeaseOwner.bind(pubsub);
    let atDelayedRead7!: () => void;
    const delayedRead7Entered = new Promise<void>(resolve => {
      atDelayedRead7 = resolve;
    });
    let releaseDelayedRead7!: (owner: string | undefined) => void;
    const delayedRead7Gate = new Promise<string | undefined>(resolve => {
      releaseDelayedRead7 = resolve;
    });
    let holdRead7 = true;
    const getOwnerSpy7 = vi.spyOn(pubsub, 'getLeaseOwner').mockImplementation(async k => {
      if (holdRead7 && k === case7.key) {
        holdRead7 = false;
        atDelayedRead7();
        return await delayedRead7Gate;
      }
      return origGetOwner(k);
    });
    let atFwd7!: () => void;
    const fwd7Entered = new Promise<void>(resolve => {
      atFwd7 = resolve;
    });
    let releaseFwd7!: (won: boolean) => void;
    const fwd7Gate = new Promise<boolean>(resolve => {
      releaseFwd7 = resolve;
    });
    let atRev7!: () => void;
    const rev7Entered = new Promise<void>(resolve => {
      atRev7 = resolve;
    });
    let releaseRev7!: (won: boolean) => void;
    const rev7Gate = new Promise<boolean>(resolve => {
      releaseRev7 = resolve;
    });
    let step7 = 0;
    const transferSpy7 = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (k === case7.key) {
        step7 += 1;
        if (step7 === 1) {
          pubsub.owners.set(k, to);
          atFwd7();
          return await fwd7Gate;
        }
        if (step7 === 2) {
          atRev7();
          return await rev7Gate;
        }
      }
      return origTransfer(k, from, to, ttl);
    });
    try {
      const abort7 = new AbortController();
      const contender7 = runtime.waitForThreadRunReservation(
        {
          runId: 'contender-if',
          memory: { thread: 't-inflight-fence', resource: resourceId },
          abortSignal: abort7.signal,
        },
        pubsub,
        case7.agent.id,
        case7.agent,
      );
      await fwd7Entered;

      // Predecessor partially resumes and starts a tool verification BEFORE forward transfer resolves.
      const resumed7 = { runId: 'run-inflight-fence', status: 'running', consumeStream: async () => {} } as any;
      expect(
        runtime.continueRun(
          case7.agent,
          resumed7,
          {
            runId: 'run-inflight-fence',
            memory: { thread: 't-inflight-fence', resource: resourceId },
            toolCallId: 'c1',
          } as any,
          pubsub,
        ),
      ).toBe(true);

      let inflightSettled7 = false;
      const inflightCheck7 = verifyRunLease('run-inflight-fence', pubsub).then(
        () => {
          inflightSettled7 = true;
        },
        error => {
          inflightSettled7 = true;
          throw error;
        },
      );
      inflightCheck7.catch(() => {});
      await delayedRead7Entered;

      // Forward transfer succeeds, Runtime A's temporary fence replaces A's original fence, reverse handback stalls.
      releaseFwd7(true);
      await rev7Entered;

      // Before Runtime A's delayed read resolves, an independent Runtime B registers a healthy lease
      // under the SAME public `runId` (overwriting the process-global fence map with B's healthy fence).
      let finishOther7!: () => void;
      const otherDone7 = new Promise<void>(resolve => {
        finishOther7 = resolve;
      });
      let otherParts7!: ReadableStreamDefaultController<unknown>;
      otherOutput7 = { status: 'running', finish: finishOther7, closeParts: () => otherParts7.close() };
      const otherTarget7 = { memory: { thread: 't-other-runtime-7', resource: resourceId } };
      await runtime.waitForThreadRunReservation(
        { runId: 'run-inflight-fence', ...otherTarget7 },
        otherPubsub7,
        otherAgent7.id,
        otherAgent7,
      );
      const otherReg7 = runtime.registerRun(
        otherAgent7,
        {
          runId: 'run-inflight-fence',
          get status() {
            return otherOutput7!.status;
          },
          fullStream: new ReadableStream({
            start(controller) {
              otherParts7 = controller;
            },
          }),
          _waitUntilFinished: () => otherDone7,
        } as any,
        { runId: 'run-inflight-fence', ...otherTarget7 },
        otherPubsub7,
      );
      await waitForCondition(
        () => otherPubsub7.owners.get([resourceId, 't-other-runtime-7'].join(AGENT_THREAD_KEY_SEPARATOR)) !== undefined,
      );
      // Fresh scoped check from Runtime B succeeds immediately, while a FRESH scoped check from
      // Runtime A stays blocked on A's temporary fence (does NOT select B's healthy fence).
      await expect(verifyRunLease('run-inflight-fence', otherPubsub7)).resolves.toBeUndefined();
      let freshASettled7 = false;
      const freshCheckA7 = verifyRunLease('run-inflight-fence', pubsub).then(
        () => {
          freshASettled7 = true;
        },
        error => {
          freshASettled7 = true;
          throw error;
        },
      );
      freshCheckA7.catch(() => {});

      // Release Runtime A's stale in-flight owner read returning `origOwner7`: BOTH A's in-flight
      // check and A's fresh check MUST follow A's own temporary fence and stay blocked.
      releaseDelayedRead7(origOwner7);
      await new Promise(resolve => setTimeout(resolve, 35));
      expect(inflightSettled7).toBe(false);
      expect(freshASettled7).toBe(false);

      // Fail reverse handback -> BOTH of Runtime A's checks MUST reject with AgentThreadLeaseLostError,
      // a NEW fresh Runtime A check started AFTER lease loss MUST ALSO reject, while Runtime B's fresh
      // check STILL resolves cleanly, AND a mixed candidate list whose first registered scope has NO
      // fence (e.g. a fallback pubsub) is authoritative and does NOT fall through to A's lost fence.
      releaseRev7(false);
      await expect(inflightCheck7).rejects.toThrow(AgentThreadLeaseLostError);
      await expect(freshCheckA7).rejects.toThrow(AgentThreadLeaseLostError);
      await expect(verifyRunLease('run-inflight-fence', pubsub)).rejects.toThrow(AgentThreadLeaseLostError);
      await expect(verifyRunLease('run-inflight-fence', otherPubsub7)).resolves.toBeUndefined();
      const fallbackPubsub7 = new ControlledLeasePubSub();
      // Touch runtime state so `fallbackPubsub7` is a registered scope with no fence for `run-inflight-fence`.
      runtime.getThreadRunAgentId('run-inflight-fence', fallbackPubsub7);
      const unregisteredScope7 = {};
      await expect(
        verifyRunLease('run-inflight-fence', [unregisteredScope7, fallbackPubsub7, pubsub]),
      ).resolves.toBeUndefined();
      abort7.abort(new Error('done-if'));
      await expect(contender7).rejects.toThrow('done-if');
      resumed7.status = 'aborted';
      otherOutput7.status = 'success';
      otherOutput7.closeParts();
      finishOther7();
      await otherReg7;
      otherOutput7 = undefined;
      await case7.cleanup();
    } finally {
      releaseDelayedRead7(undefined);
      releaseFwd7(false);
      releaseRev7(false);
      if (otherOutput7) {
        otherOutput7.status = 'aborted';
        try {
          otherOutput7.closeParts();
        } catch {
          // already closed
        }
        otherOutput7.finish();
      }
      getOwnerSpy7.mockRestore();
      transferSpy7.mockRestore();
    }

    // 8. Reader failure during forward transfer (`lifecycle === 'running'`, `currentSegmentOutput.status === 'failed'`)
    // must NOT allow premature rotation after confirmation; predecessor's lease is reconciled instead.
    const case8 = await startParkedWithTwoApprovals('t-reader-fail-transfer', 'run-rft', 'agent-rft');
    const origOwner8 = pubsub.owners.get(case8.key)!;
    let atFwd8!: () => void;
    const fwd8Entered = new Promise<void>(resolve => {
      atFwd8 = resolve;
    });
    let releaseFwd8!: (won: boolean) => void;
    const fwd8Gate = new Promise<boolean>(resolve => {
      releaseFwd8 = resolve;
    });
    let holdFwd8 = true;
    const transferSpy8 = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (holdFwd8 && k === case8.key) {
        holdFwd8 = false;
        pubsub.owners.set(k, to);
        atFwd8();
        return await fwd8Gate;
      }
      return origTransfer(k, from, to, ttl);
    });
    try {
      const abort8 = new AbortController();
      let contender8Rotated = false;
      const contender8 = runtime
        .waitForThreadRunReservation(
          {
            runId: 'contender-rft',
            memory: { thread: 't-reader-fail-transfer', resource: resourceId },
            abortSignal: abort8.signal,
          },
          pubsub,
          case8.agent.id,
          case8.agent,
        )
        .then(() => {
          contender8Rotated = true;
        });
      await fwd8Entered;

      // Partial resume starts and its reader fails BEFORE forward transfer resolves.
      const resumed8 = { runId: 'run-rft', status: 'running', consumeStream: async () => {} } as any;
      expect(
        runtime.continueRun(
          case8.agent,
          resumed8,
          {
            runId: 'run-rft',
            memory: { thread: 't-reader-fail-transfer', resource: resourceId },
            toolCallId: 'c1',
          } as any,
          pubsub,
        ),
      ).toBe(true);
      resumed8.status = 'failed';

      releaseFwd8(true);
      await new Promise(resolve => setTimeout(resolve, 40));
      expect(contender8Rotated).toBe(false);
      expect(runtime.getActiveThreadRunId({ resourceId, threadId: 't-reader-fail-transfer' }, pubsub)).toBe('run-rft');
      expect(pubsub.owners.get(case8.key)).toBe(origOwner8);

      abort8.abort(new Error('done-rft'));
      await expect(contender8).rejects.toThrow('done-rft');
      await case8.cleanup();
    } finally {
      releaseFwd8(false);
      transferSpy8.mockRestore();
    }

    // 9. Hung late-confirmation `acquireLease` (without contender abort) must time out cleanly,
    // settle the temporary blocking fence with `AgentThreadLeaseLostError`, remove a token installed
    // by late-resolving reacquisition (`attachLateRelease`), AND preserve an independently adopted
    // successor token on owner-checked release.
    const case9 = await startParkedWithTwoApprovals('t-hung-confirm', 'run-hung-confirm', 'agent-hc');
    let clockOffset9 = 0;
    const realNow9 = Date.now;
    const nowSpy9 = vi.spyOn(Date, 'now').mockImplementation(() => realNow9() + clockOffset9);
    const origAcquire9 = pubsub.acquireLease.bind(pubsub);
    let atAcquire9!: () => void;
    const acquire9Entered = new Promise<void>(resolve => {
      atAcquire9 = resolve;
    });
    let releaseAcquire9!: (installLate: boolean) => void;
    const acquire9Gate = new Promise<boolean>(resolve => {
      releaseAcquire9 = resolve;
    });
    let holdTransfer9 = true;
    let holdAcquire9 = true;
    let lateAttemptOwner9: string | undefined;
    let lateInstalled9 = false;
    const transferSpy9 = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
      if (holdTransfer9 && k === case9.key) {
        holdTransfer9 = false;
        const ok = await origTransfer(k, from, to, ttl);
        // Simulate the transferred token expiring in storage before reconfirmation reads it,
        // forcing `#confirmLateTakeoverLease` down the `acquireLease` reacquisition path.
        pubsub.owners.delete(k);
        clockOffset9 = runtime.threadLeaseTtlMs + 1_000;
        return ok;
      }
      return origTransfer(k, from, to, ttl);
    });
    const acquireSpy9 = vi.spyOn(pubsub, 'acquireLease').mockImplementation(async (k, owner, ttl) => {
      if (holdAcquire9 && k === case9.key) {
        holdAcquire9 = false;
        lateAttemptOwner9 = owner;
        atAcquire9();
        const installLate = await acquire9Gate;
        if (installLate) {
          // Simulate a delayed server-side grant committing AFTER the local timeout fired.
          pubsub.owners.set(k, owner);
          lateInstalled9 = true;
          return { acquired: true, owner };
        }
        return { acquired: false, owner: pubsub.owners.get(k) };
      }
      return origAcquire9(k, owner, ttl);
    });
    try {
      const abort9 = new AbortController();
      const contender9 = runtime.waitForThreadRunReservation(
        {
          runId: 'contender-hc',
          memory: { thread: 't-hung-confirm', resource: resourceId },
          abortSignal: abort9.signal,
        },
        pubsub,
        case9.agent.id,
        case9.agent,
      );
      await acquire9Entered;
      expect(lateAttemptOwner9).toBeDefined();

      // Tool verification starts while late confirmation `acquireLease` is hung: blocked on temporary fence,
      // then rejects once confirmation times out (~2s) WITHOUT any contender abort.
      let settled9 = false;
      const check9 = verifyRunLease('run-hung-confirm').then(
        () => {
          settled9 = true;
        },
        error => {
          settled9 = true;
          throw error;
        },
      );
      check9.catch(() => {});
      await new Promise(resolve => setTimeout(resolve, 35));
      expect(settled9).toBe(false);

      await expect(check9).rejects.toThrow(AgentThreadLeaseLostError);
      // Cancel contender so its retry loop doesn't race the late-acquisition assertion.
      abort9.abort(new Error('done-hc'));
      await expect(contender9).rejects.toThrow('done-hc');
      expect(pubsub.owners.get(case9.key)).toBeUndefined();

      // Late resolution installs `lateAttemptOwner9` AFTER timeout: `attachLateRelease` MUST remove it.
      releaseAcquire9(true);
      await waitForCondition(() => lateInstalled9 && pubsub.owners.get(case9.key) === undefined);
      expect(lateInstalled9).toBe(true);
      expect(pubsub.owners.get(case9.key)).toBeUndefined();

      // Subcase 9b: when an independent successor holds the key before late confirmation resolves,
      // owner-checked `attachLateRelease` must NOT release the successor's lease.
      const case9b = await startParkedWithTwoApprovals('t-hung-confirm-succ', 'run-hung-confirm-succ', 'agent-hcs');
      let atAcquire9b!: () => void;
      const acquire9bEntered = new Promise<void>(resolve => {
        atAcquire9b = resolve;
      });
      let releaseAcquire9b!: () => void;
      const acquire9bGate = new Promise<void>(resolve => {
        releaseAcquire9b = resolve;
      });
      let holdTransfer9b = true;
      let holdAcquire9b = true;
      let attemptOwner9b: string | undefined;
      const transferSpy9b = vi.spyOn(pubsub, 'transferLease').mockImplementation(async (k, from, to, ttl) => {
        if (holdTransfer9b && k === case9b.key) {
          holdTransfer9b = false;
          const ok = await origTransfer(k, from, to, ttl);
          pubsub.owners.delete(k);
          clockOffset9 += runtime.threadLeaseTtlMs + 1_000;
          return ok;
        }
        return origTransfer(k, from, to, ttl);
      });
      const acquireSpy9b = vi.spyOn(pubsub, 'acquireLease').mockImplementation(async (k, owner, ttl) => {
        if (holdAcquire9b && k === case9b.key) {
          holdAcquire9b = false;
          attemptOwner9b = owner;
          atAcquire9b();
          await acquire9bGate;
          // Resolve `acquired: true` without clobbering the independent successor already owning `k`.
          return { acquired: true, owner };
        }
        return origAcquire9(k, owner, ttl);
      });
      try {
        const abort9b = new AbortController();
        const contender9b = runtime.waitForThreadRunReservation(
          {
            runId: 'contender-hcs',
            memory: { thread: 't-hung-confirm-succ', resource: resourceId },
            abortSignal: abort9b.signal,
          },
          pubsub,
          case9b.agent.id,
          case9b.agent,
        );
        await acquire9bEntered;
        expect(attemptOwner9b).toBeDefined();
        // Abort after confirmation entered so `attachLateRelease` is armed, then install an independent successor.
        abort9b.abort(new Error('done-hcs'));
        await expect(contender9b).rejects.toThrow('done-hcs');
        pubsub.owners.set(case9b.key, 'independent-successor-owner');
        releaseAcquire9b();
        await waitForCondition(() =>
          pubsub.releaseCalls.some(call => call.key === case9b.key && call.owner === attemptOwner9b),
        );
        expect(pubsub.releaseCalls).toContainEqual({ key: case9b.key, owner: attemptOwner9b });
        expect(pubsub.owners.get(case9b.key)).toBe('independent-successor-owner');
        await case9b.cleanup();
      } finally {
        releaseAcquire9b();
        acquireSpy9b.mockRestore();
        transferSpy9b.mockRestore();
      }

      await case9.cleanup();
    } finally {
      releaseAcquire9(false);
      acquireSpy9.mockRestore();
      transferSpy9.mockRestore();
      nowSpy9.mockRestore();
    }

    // 10. Sibling-agent ownership guard in `getThreadRunAgentId` and `abortRun`:
    // both threadless prepared runs AND queued pending idle runs must reject aborts from a sibling agent.
    const siblingAgentB = { id: 'sibling-b', abortRunStream: () => true } as unknown as Agent<any, any, any, any>;
    const threadlessPrep = runtime.prepareRunOptions({ runId: 'run-threadless-prep-b' }, pubsub, siblingAgentB);
    expect(runtime.getThreadRunAgentId('run-threadless-prep-b', pubsub)).toBe('sibling-b');
    expect(runtime.abortRun('run-threadless-prep-b', pubsub, { expectedAgentId: 'sibling-a' })).toBe(false);
    expect(threadlessPrep.abortSignal?.aborted).toBe(false);
    expect(runtime.abortRun('run-threadless-prep-b', pubsub, { expectedAgentId: 'sibling-b' })).toBe(true);
    expect(threadlessPrep.abortSignal?.aborted).toBe(true);

    // Queued pending idle run behind an active non-suspended thread run:
    const holderKey = [resourceId, 't-pending-idle-own'].join(AGENT_THREAD_KEY_SEPARATOR);
    const holderAgent = { id: 'holder-agent', abortRunStream: () => true } as unknown as Agent<any, any, any, any>;
    let finishHolder!: () => void;
    const holderDone = new Promise<void>(resolve => {
      finishHolder = resolve;
    });
    let holderParts!: ReadableStreamDefaultController<unknown>;
    const holderOutput = {
      runId: 'run-holder-idle',
      status: 'running',
      fullStream: new ReadableStream({
        start(controller) {
          holderParts = controller;
        },
      }),
      _waitUntilFinished: () => holderDone,
    } as any;
    const holderReg = runtime.registerRun(
      holderAgent,
      holderOutput,
      { runId: 'run-holder-idle', memory: { thread: 't-pending-idle-own', resource: resourceId } },
      pubsub,
    );
    await waitForCondition(() => pubsub.owners.get(holderKey) !== undefined);
    const queuedIdle = runtime.sendSignal(
      siblingAgentB,
      { type: 'user', contents: 'queued-for-b' },
      {
        resourceId,
        threadId: 't-pending-idle-own',
        waitForIdle: true,
        ifIdle: { streamOptions: { runId: 'run-pending-idle-b' } },
      },
      pubsub,
    );
    const queuedAccepted = await queuedIdle.accepted;
    expect(queuedAccepted).toMatchObject({ action: 'deliver', runId: 'run-pending-idle-b' });
    const pubSpyIdle = vi.spyOn(pubsub, 'publish');
    try {
      expect(runtime.getThreadRunAgentId('run-pending-idle-b', pubsub)).toBe('sibling-b');
      expect(runtime.abortRun('run-pending-idle-b', pubsub, { expectedAgentId: 'sibling-a' })).toBe(false);
      expect(pubSpyIdle).not.toHaveBeenCalled();
      expect(runtime.abortRun('run-pending-idle-b', pubsub, { expectedAgentId: 'sibling-b' })).toBe(true);
      expect(
        pubSpyIdle.mock.calls.some(
          ([, ev]) => (ev as any)?.data?.type === 'run-aborted' && (ev as any)?.data?.runId === 'run-pending-idle-b',
        ),
      ).toBe(true);
      expect(pubsub.owners.get(holderKey)).toBeDefined();
    } finally {
      pubSpyIdle.mockRestore();
      holderOutput.status = 'success';
      holderParts.close();
      finishHolder();
      await holderReg;
    }
  });
});
