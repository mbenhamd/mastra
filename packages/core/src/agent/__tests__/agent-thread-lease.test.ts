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
import { AgentThreadStreamRuntime } from '../thread-stream-runtime';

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

      // 3. retargetReservedRun keeps deferAfterPendingWrites synchronized with the retargeted thread key.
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
      try {
        expect(
          observerRuntime.retargetReservedRun(
            retargetRunId,
            { resourceId, threadId: origThread },
            { resourceId, threadId: destThread },
            pubsub,
            'agent-a',
          ),
        ).toBe(true);
        const finishWrite = tracker.beginWrite();
        expect(finishWrite).toBeDefined();
        let hookRan = false;
        expect(
          tracker.deferAfterPendingWrites(async () => {
            hookRan = true;
          }),
        ).toBe(true);
        expect(hookRan).toBe(false);
        finishWrite!();
        await vi.waitFor(() => expect(hookRan).toBe(true));
      } finally {
        tracker.finish();
        releaseRetarget?.();
      }
    } finally {
      sub1.unsubscribe();
    }
  });
});
