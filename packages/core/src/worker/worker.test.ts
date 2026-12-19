import { describe, it, expect, vi, beforeEach } from 'vitest';
import { currentDeliveryOwnership } from '../events/delivery-ownership';
import type { DeliveryOwnership } from '../events/delivery-ownership';
import { Mastra } from '../mastra';
import type { HarnessWakeupItem } from '../storage/domains/harness';
import { InMemoryStore } from '../storage/mock';
import { MastraWorker } from './worker';
import type { WorkerDeps } from './worker';
import { BackgroundTaskWorker } from './workers/background-task-worker';
import { HarnessChannelOutboxWorker } from './workers/harness-channel-outbox-worker';
import { HarnessWakeupWorker } from './workers/harness-wakeup-worker';
import { OrchestrationWorker } from './workers/orchestration-worker';
import { SchedulerWorker } from './workers/scheduler-worker';

// Minimal mock for PubSub
function createMockPubSub() {
  return {
    publish: vi.fn().mockResolvedValue(undefined),
    subscribe: vi.fn().mockResolvedValue(undefined),
    unsubscribe: vi.fn().mockResolvedValue(undefined),
    flush: vi.fn().mockResolvedValue(undefined),
    getHistory: vi.fn().mockResolvedValue([]),
    subscribeWithReplay: vi.fn().mockResolvedValue(undefined),
    subscribeFromOffset: vi.fn().mockResolvedValue(undefined),
  };
}

// Minimal mock for storage
function createMockStorage() {
  return {
    id: 'test-storage',
    stores: {},
    disableInit: false,
    getStore: vi.fn().mockResolvedValue(undefined),
    init: vi.fn().mockResolvedValue(undefined),
  };
}

// Minimal mock for logger
function createMockLogger() {
  return {
    debug: vi.fn(),
    info: vi.fn(),
    warn: vi.fn(),
    error: vi.fn(),
    trackException: vi.fn(),
    getTransports: vi.fn().mockReturnValue(new Map()),
    listLogs: vi.fn().mockResolvedValue({ logs: [], total: 0, page: 0, perPage: 10, hasMore: false }),
    listLogsByRunId: vi.fn().mockResolvedValue({ logs: [], total: 0, page: 0, perPage: 10, hasMore: false }),
  };
}

function createMockDeps(): WorkerDeps & { _pubsub: any; _storage: any; _logger: any } {
  const pubsub = createMockPubSub();
  const storage = createMockStorage();
  const logger = createMockLogger();
  return {
    pubsub: pubsub as any,
    storage: storage as any,
    logger: logger as any,
    _pubsub: pubsub,
    _storage: storage,
    _logger: logger,
  };
}

function sampleChannelBinding(channelId = 'support') {
  return {
    harnessName: 'default',
    channelId,
    bindingId: channelId,
    providerId: 'provider',
    platform: 'provider',
    callbackTarget: channelId,
    durableId: `default:${channelId}:${channelId}`,
  };
}

function sampleOutboxDispatchResult(claimed = 0) {
  return { claimed, sent: claimed, failed: 0, dead: 0, items: [] };
}

describe('MastraWorker (abstract)', () => {
  it('defines the expected interface', () => {
    // MastraWorker is abstract — verify it has the expected shape
    const worker = new OrchestrationWorker();
    expect(worker).toBeInstanceOf(MastraWorker);
    expect(worker.name).toBe('orchestration');
    expect(typeof worker.start).toBe('function');
    expect(typeof worker.stop).toBe('function');
    expect(typeof worker.__registerMastra).toBe('function');
  });
});

describe('OrchestrationWorker', () => {
  let worker: OrchestrationWorker;
  let deps: ReturnType<typeof createMockDeps>;

  beforeEach(() => {
    deps = createMockDeps();
  });

  const mastraStub = () =>
    ({
      getWorkflow: vi.fn(),
      getLogger: vi.fn().mockReturnValue(deps._logger),
      __shouldProcessWorkflowEvent: vi.fn().mockReturnValue(true),
      __registerWorkflowEventConsumer: vi.fn(),
      __delegateWorkflowEvent: vi.fn(),
    }) as any;

  it('requires Mastra for in-process mode', async () => {
    worker = new OrchestrationWorker();
    await expect(worker.init(deps)).rejects.toThrow('requires Mastra');
  });

  it('subscribes to PubSub in pull mode', async () => {
    worker = new OrchestrationWorker();
    const mastra = mastraStub();
    deps.mastra = mastra;
    await worker.init(deps);
    await worker.start();

    expect(worker.isRunning).toBe(true);
    expect(deps._pubsub.subscribe).toHaveBeenCalledWith('workflows', expect.any(Function), {
      group: 'mastra-orchestration',
    });
  });

  it('subscribes once when start() is called concurrently (#29085)', async () => {
    let releaseSubscribe!: () => void;
    deps._pubsub.subscribe.mockImplementationOnce(() => new Promise<void>(r => (releaseSubscribe = r)));
    const mastra = mastraStub();
    deps.mastra = mastra;
    worker = new OrchestrationWorker();
    await worker.init(deps);

    const first = worker.start();
    const second = worker.start();
    await vi.waitFor(() => expect(releaseSubscribe).toBeDefined());
    releaseSubscribe();
    await Promise.all([first, second]);

    expect(deps._pubsub.subscribe).toHaveBeenCalledTimes(1);
    expect(mastra.__registerWorkflowEventConsumer).toHaveBeenCalledTimes(1);
    expect(worker.isRunning).toBe(true);
  });

  it('can start again after a failed start', async () => {
    deps._pubsub.subscribe.mockRejectedValueOnce(new Error('broker down'));
    deps.mastra = mastraStub();
    worker = new OrchestrationWorker();
    await worker.init(deps);

    await expect(worker.start()).rejects.toThrow('broker down');
    expect(worker.isRunning).toBe(false);

    await worker.start();
    expect(worker.isRunning).toBe(true);
    expect(deps._pubsub.subscribe).toHaveBeenCalledTimes(2);
  });

  it('stop() during an in-flight start() leaves the worker stopped', async () => {
    let releaseSubscribe!: () => void;
    deps._pubsub.subscribe.mockImplementationOnce(() => new Promise<void>(r => (releaseSubscribe = r)));
    deps.mastra = mastraStub();
    worker = new OrchestrationWorker();
    await worker.init(deps);

    const starting = worker.start();
    await vi.waitFor(() => expect(releaseSubscribe).toBeDefined());
    const stopping = worker.stop();
    releaseSubscribe();
    await Promise.all([starting, stopping]);

    expect(worker.isRunning).toBe(false);
    expect(deps._pubsub.unsubscribe).toHaveBeenCalled();
  });

  it('Mastra.stopWorkers() during an explicit in-flight start leaves nothing subscribed', async () => {
    const { Mastra } = await import('../mastra');
    let releaseSubscribe!: () => void;
    const subscribers = new Set<unknown>();
    const pubsub = {
      supportedModes: ['pull'],
      publish: vi.fn().mockResolvedValue(undefined),
      subscribe: vi.fn(async (_topic: string, cb: unknown) => {
        await new Promise<void>(r => (releaseSubscribe = r));
        subscribers.add(cb);
      }),
      unsubscribe: vi.fn(async (_topic: string, cb: unknown) => {
        subscribers.delete(cb);
      }),
      flush: vi.fn().mockResolvedValue(undefined),
    };
    worker = new OrchestrationWorker();
    const mastra = new Mastra({ logger: false, pubsub: pubsub as any, workers: [worker] });

    const starting = mastra.startWorkers('orchestration');
    await vi.waitFor(() => expect(releaseSubscribe).toBeDefined());
    const stopping = mastra.stopWorkers();
    releaseSubscribe();
    await Promise.allSettled([starting, stopping]);

    expect(worker.isRunning).toBe(false);
    expect(subscribers.size).toBe(0);
  });

  it('does not report local workflow execution while start() is still subscribing', async () => {
    const { Mastra } = await import('../mastra');
    let releaseSubscribe!: () => void;
    const pubsub = {
      supportedModes: ['pull'],
      publish: vi.fn().mockResolvedValue(undefined),
      subscribe: vi.fn(async () => {
        await new Promise<void>(r => (releaseSubscribe = r));
      }),
      unsubscribe: vi.fn().mockResolvedValue(undefined),
      flush: vi.fn().mockResolvedValue(undefined),
    };
    worker = new OrchestrationWorker();
    const mastra = new Mastra({ logger: false, pubsub: pubsub as any, workers: [worker] });

    const starting = mastra.startWorkers('orchestration');
    await vi.waitFor(() => expect(releaseSubscribe).toBeDefined());
    expect(worker.isRunning).toBe(true);
    expect(mastra.__hasLocalWorkflowExecution()).toBe(false);

    releaseSubscribe();
    await starting;
    expect(mastra.__hasLocalWorkflowExecution()).toBe(true);
    await mastra.stopWorkers();
  });

  it('a second Mastra.startWorkers() waits for the in-flight start and sees its failure', async () => {
    const { Mastra } = await import('../mastra');
    let failSubscribe!: (e: Error) => void;
    const pubsub = {
      supportedModes: ['pull'],
      publish: vi.fn().mockResolvedValue(undefined),
      subscribe: vi.fn(() => new Promise<void>((_, reject) => (failSubscribe = reject))),
      unsubscribe: vi.fn().mockResolvedValue(undefined),
      flush: vi.fn().mockResolvedValue(undefined),
    };
    worker = new OrchestrationWorker();
    const mastra = new Mastra({ logger: false, pubsub: pubsub as any, workers: [worker] });

    const first = mastra.startWorkers('orchestration');
    await vi.waitFor(() => expect(failSubscribe).toBeDefined());
    const second = mastra.startWorkers('orchestration');
    let secondSettled = false;
    void second.then(
      () => (secondSettled = true),
      () => (secondSettled = true),
    );
    await new Promise(r => setTimeout(r, 10));
    expect(secondSettled).toBe(false);

    failSubscribe(new Error('broker down'));
    await expect(first).rejects.toThrow('broker down');
    await expect(second).rejects.toThrow('broker down');
    expect(pubsub.subscribe).toHaveBeenCalledTimes(1);
  });

  it('renews the delivery lease while a long event is handled, then acks', async () => {
    vi.useFakeTimers();
    try {
      const { WorkflowEventProcessor } = await import('../workflows/evented/workflow-event-processor');
      let finish!: () => void;
      const handleSpy = vi
        .spyOn(WorkflowEventProcessor.prototype, 'handle')
        .mockImplementation(() => new Promise(r => (finish = () => r({ ok: true }))));

      worker = new OrchestrationWorker({ leaseRenewIntervalMs: 100 });
      deps.mastra = mastraStub();
      await worker.init(deps);
      await worker.start();
      const cb = deps._pubsub.subscribe.mock.calls[0]![1];

      const ack = vi.fn().mockResolvedValue(undefined);
      const extend = vi.fn().mockRejectedValueOnce(new Error('boom')).mockResolvedValue(undefined);
      cb({ id: 'e1', type: 'workflow.step.run', runId: 'r1', data: {}, createdAt: new Date() }, ack, vi.fn(), extend);

      await vi.advanceTimersByTimeAsync(350);
      expect(extend).toHaveBeenCalledTimes(3);
      expect(ack).not.toHaveBeenCalled();

      finish();
      await vi.advanceTimersByTimeAsync(0);
      expect(ack).toHaveBeenCalledTimes(1);
      await vi.advanceTimersByTimeAsync(500);
      expect(extend).toHaveBeenCalledTimes(3);
      handleSpy.mockRestore();
    } finally {
      vi.useRealTimers();
    }
  });

  it('stop unsubscribes and is idempotent', async () => {
    worker = new OrchestrationWorker();
    const mastra = mastraStub();
    deps.mastra = mastra;
    await worker.init(deps);
    await worker.start();
    await worker.stop();
    expect(worker.isRunning).toBe(false);
    await worker.stop(); // idempotent
  });

  it('uses custom group', async () => {
    worker = new OrchestrationWorker({ group: 'my-group' });
    const mastra = mastraStub();
    deps.mastra = mastra;
    await worker.init(deps);
    await worker.start();

    expect(deps._pubsub.subscribe).toHaveBeenCalledWith('workflows', expect.any(Function), { group: 'my-group' });
  });

  describe('resolveMastra', () => {
    const event = (id: string) => ({ id, type: 'workflow.step.run', runId: 'r1', data: {}, createdAt: new Date() });
    const instance = () =>
      ({
        getWorkflow: vi.fn(),
        getLogger: vi.fn(),
        __shouldProcessWorkflowEvent: vi.fn().mockReturnValue(true),
        __prepareWorkflowEvent: vi.fn().mockResolvedValue(undefined),
        __delegateWorkflowEvent: vi.fn(),
      }) as any;

    type Config = NonNullable<ConstructorParameters<typeof OrchestrationWorker>[0]>;
    async function startWith(resolveMastra: Config['resolveMastra'], config: Omit<Config, 'resolveMastra'> = {}) {
      const { WorkflowEventProcessor } = await import('../workflows/evented/workflow-event-processor');
      const handled: unknown[] = [];
      const handleSpy = vi
        .spyOn(WorkflowEventProcessor.prototype, 'handle')
        .mockImplementation(async function (this: any) {
          handled.push(this);
          return { ok: true };
        });
      worker = new OrchestrationWorker({ ...config, resolveMastra });
      await worker.init(deps);
      await worker.start();
      const route = deps._pubsub.subscribe.mock.calls[0]![1];
      return { route, handled, restore: () => handleSpy.mockRestore() };
    }

    it('starts without its own Mastra', async () => {
      const { restore } = await startWith(async () => undefined);
      expect(worker.isRunning).toBe(true);
      restore();
    });

    it('runs each event on the resolved instance, keeping one processor per instance, then releases', async () => {
      const a = instance();
      const b = instance();
      const release = vi.fn();
      const { route, handled, restore } = await startWith(async e =>
        e.id === 'b' ? { mastra: b, release } : { mastra: a, release },
      );
      const ack = vi.fn().mockResolvedValue(undefined);
      await route(event('a1'), ack, vi.fn());
      await route(event('a2'), ack, vi.fn());
      await route(event('b'), ack, vi.fn());

      await vi.waitFor(() => expect(ack).toHaveBeenCalledTimes(3));
      expect(handled[0]).toBe(handled[1]);
      expect(handled[2]).not.toBe(handled[0]);
      expect(release).toHaveBeenCalledTimes(3);
      expect(ack).toHaveBeenCalledTimes(3);
      restore();
    });

    it('prepares the resolved instance before each event', async () => {
      const a = instance();
      const { route, restore } = await startWith(async () => ({ mastra: a }));
      const ack = vi.fn().mockResolvedValue(undefined);
      const e = event('a1');
      await route(e, ack, vi.fn());
      await vi.waitFor(() => expect(ack).toHaveBeenCalledTimes(1));
      expect(a.__prepareWorkflowEvent).toHaveBeenCalledWith(e);
      restore();
    });

    it('registers the experiment workflow on a fresh resolved instance', async () => {
      const { Mastra } = await import('../mastra');
      const fresh = new Mastra({ logger: false });
      const { route, handled, restore } = await startWith(async () => ({ mastra: fresh }));
      const ack = vi.fn().mockResolvedValue(undefined);
      expect(fresh.__hasInternalWorkflow('__mastra-experiment')).toBe(false);
      await route({ ...event('x'), data: { workflowId: '__mastra-experiment' } }, ack, vi.fn());
      await vi.waitFor(() => expect(ack).toHaveBeenCalledTimes(1));
      expect(fresh.__hasInternalWorkflow('__mastra-experiment')).toBe(true);
      expect(handled).toHaveLength(1);
      restore();
    });

    it('redelivers and releases once when preparing the instance throws', async () => {
      const a = instance();
      a.__prepareWorkflowEvent.mockRejectedValue(new Error('bad agent'));
      const release = vi.fn();
      const { route, handled, restore } = await startWith(async () => ({ mastra: a, release }));
      const ack = vi.fn().mockResolvedValue(undefined);
      const nack = vi.fn().mockResolvedValue(undefined);
      await route(event('x'), ack, nack);
      await vi.waitFor(() => expect(release).toHaveBeenCalledTimes(1));
      expect(nack).toHaveBeenCalledTimes(1);
      expect(ack).not.toHaveBeenCalled();
      expect(handled).toHaveLength(0);
      restore();
    });

    it('renews the lease while the instance resolves, and stops after settling', async () => {
      let finish!: (r: { mastra: any }) => void;
      const { route, restore } = await startWith(() => new Promise(r => (finish = r)), { leaseRenewIntervalMs: 5 });
      const ack = vi.fn().mockResolvedValue(undefined);
      const extend = vi.fn().mockResolvedValue(undefined);
      await route(event('x'), ack, vi.fn(), extend);
      await vi.waitFor(() => expect(extend.mock.calls.length).toBeGreaterThanOrEqual(2));
      expect(ack).not.toHaveBeenCalled();
      finish({ mastra: instance() });
      await vi.waitFor(() => expect(ack).toHaveBeenCalledTimes(1));
      const calls = extend.mock.calls.length;
      await new Promise(r => setTimeout(r, 20));
      expect(extend).toHaveBeenCalledTimes(calls);
      restore();
    });

    it('tells the running handler once the broker hands its delivery to another consumer', async () => {
      const a = instance();
      let ownership: DeliveryOwnership | undefined;
      let proceed!: () => void;
      const checks: boolean[] = [];
      a.__delegateWorkflowEvent.mockImplementation(async () => {
        ownership = currentDeliveryOwnership();
        checks.push(await ownership!.verify());
        await new Promise<void>(r => (proceed = r));
        // Past the confirmation window, as after the process was paused.
        await new Promise(r => setTimeout(r, 1_100));
        checks.push(await ownership!.verify());
        return { ok: true };
      });
      const { route, restore } = await startWith(async () => ({ mastra: a }), { leaseRenewIntervalMs: 60_000 });
      const ack = vi.fn().mockResolvedValue(undefined);
      const extend = vi.fn().mockResolvedValueOnce(true).mockResolvedValue(false);
      await route(event('x'), ack, vi.fn(), extend);
      await vi.waitFor(() => expect(checks).toEqual([true]));
      // The first check asks the broker: being handed the event is not a broker confirmation.
      expect(extend).toHaveBeenCalledTimes(1);
      proceed();
      await vi.waitFor(() => expect(ack).toHaveBeenCalledTimes(1), { timeout: 3_000 });
      expect(checks).toEqual([true, false]);
      expect(ownership!.isLost()).toBe(true);
      expect(currentDeliveryOwnership()).toBeUndefined();
      restore();
    });

    it('settles the delivery before a slow release, without renewing after', async () => {
      const order: string[] = [];
      let releaseDone!: () => void;
      const release = vi.fn(
        () =>
          new Promise<void>(r => {
            order.push('release');
            releaseDone = r;
          }),
      );
      const { route, restore } = await startWith(async () => ({ mastra: instance(), release }), {
        leaseRenewIntervalMs: 5,
      });
      const ack = vi.fn(async () => void order.push('ack'));
      const extend = vi.fn().mockResolvedValue(undefined);
      await route(event('x'), ack, vi.fn(), extend);
      await vi.waitFor(() => expect(release).toHaveBeenCalledTimes(1));
      const calls = extend.mock.calls.length;
      await new Promise(r => setTimeout(r, 20));
      expect(extend).toHaveBeenCalledTimes(calls);
      releaseDone();
      expect(order).toEqual(['ack', 'release']);
      restore();
    });

    it('drops an event no instance can run', async () => {
      const { route, handled, restore } = await startWith(async () => undefined);
      const ack = vi.fn().mockResolvedValue(undefined);
      const nack = vi.fn().mockResolvedValue(undefined);
      await route(event('x'), ack, nack);
      await vi.waitFor(() => expect(ack).toHaveBeenCalledTimes(1));
      expect(handled).toHaveLength(0);
      expect(nack).not.toHaveBeenCalled();
      restore();
    });

    it('redelivers an event whose instance fails to resolve', async () => {
      const { route, handled, restore } = await startWith(async () => {
        throw new Error('tenant store down');
      });
      const ack = vi.fn().mockResolvedValue(undefined);
      const nack = vi.fn().mockResolvedValue(undefined);
      await route(event('x'), ack, nack);
      await vi.waitFor(() => expect(nack).toHaveBeenCalledTimes(1));
      expect(handled).toHaveLength(0);
      expect(ack).not.toHaveBeenCalled();
      restore();
    });

    it('redelivers an event whose handler throws, and still releases', async () => {
      const release = vi.fn();
      const { route, restore } = await startWith(async () => ({ mastra: instance(), release }));
      const { WorkflowEventProcessor } = await import('../workflows/evented/workflow-event-processor');
      vi.spyOn(WorkflowEventProcessor.prototype, 'handle').mockRejectedValue(new Error('boom'));
      const ack = vi.fn().mockResolvedValue(undefined);
      const nack = vi.fn().mockResolvedValue(undefined);
      await route(event('x'), ack, nack);
      await vi.waitFor(() => expect(nack).toHaveBeenCalledTimes(1));
      expect(ack).not.toHaveBeenCalled();
      expect(release).toHaveBeenCalledTimes(1);
      restore();
    });
  });
});

describe('SchedulerWorker', () => {
  it('gracefully skips when no schedules store', async () => {
    const worker = new SchedulerWorker();
    const deps = createMockDeps();
    await worker.init(deps);
    await worker.start();
    expect(worker.isRunning).toBe(true);
    expect(deps._logger.warn).toHaveBeenCalledWith(expect.stringContaining('no schedules store'));
  });

  it('start/stop are idempotent', async () => {
    const worker = new SchedulerWorker();
    const deps = createMockDeps();
    await worker.init(deps);
    await worker.start();
    await worker.start(); // idempotent
    await worker.stop();
    expect(worker.isRunning).toBe(false);
    await worker.stop(); // idempotent
  });
});

describe('BackgroundTaskWorker', () => {
  it('init constructs the manager but does not subscribe; start subscribes; stop tears down', async () => {
    const worker = new BackgroundTaskWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue({});
    deps.mastra = {
      getLogger: vi.fn().mockReturnValue(deps._logger),
      __hasInternalWorkflow: vi.fn().mockReturnValue(false),
      __registerInternalWorkflow: vi.fn(),
    } as any;

    await worker.init(deps);
    expect(worker.manager).toBeDefined();
    expect(worker.isRunning).toBe(false);
    // init() must not touch pubsub — that's what start() is for.
    expect(deps._pubsub.subscribe).not.toHaveBeenCalled();

    await worker.start();
    expect(worker.isRunning).toBe(true);
    // start() owns the manager here, so init(pubsub) ran and subscribed.
    expect(deps._pubsub.subscribe).toHaveBeenCalled();

    await worker.stop();
    expect(worker.isRunning).toBe(false);
    expect(deps._pubsub.unsubscribe).toHaveBeenCalled();
  });

  it('start() before init() throws', async () => {
    const worker = new BackgroundTaskWorker();
    await expect(worker.start()).rejects.toThrow('call init() before start()');
  });

  it('creates a fresh manager when restarted after stop', async () => {
    const worker = new BackgroundTaskWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue({});
    deps.mastra = {
      getLogger: vi.fn().mockReturnValue(deps._logger),
      __hasInternalWorkflow: vi.fn().mockReturnValue(false),
      __registerInternalWorkflow: vi.fn(),
    } as any;

    await worker.init(deps);
    await worker.start();
    const firstManager = worker.manager;
    await worker.stop();
    await worker.start();

    expect(worker.isRunning).toBe(true);
    expect(worker.manager).not.toBe(firstManager);
    await worker.stop();
  });
});

describe('HarnessChannelOutboxWorker', () => {
  it('rejects invalid configuration values', () => {
    const cases: Array<[string, ConstructorParameters<typeof HarnessChannelOutboxWorker>[0]]> = [
      ['batchSize', { batchSize: 0 }],
      ['batchSize', { batchSize: 1.5 }],
      ['pollIntervalMs', { pollIntervalMs: 0 }],
      ['pollIntervalMs', { pollIntervalMs: Number.POSITIVE_INFINITY }],
    ];

    for (const [name, config] of cases) {
      expect(() => new HarnessChannelOutboxWorker(config)).toThrow(`${name} must be a positive integer`);
    }
    expect(() => new HarnessChannelOutboxWorker({ harnesses: ['default'], channels: ['support'] })).not.toThrow();
    expect(() => new HarnessChannelOutboxWorker({ harnesses: [''] })).toThrow(
      'harnesses entries must be non-empty strings',
    );
    expect(() => new HarnessChannelOutboxWorker({ enabled: 'false' as any })).toThrow('enabled must be a boolean');
  });

  it('start() before init() throws and stop() is idempotent', async () => {
    const worker = new HarnessChannelOutboxWorker();
    await expect(worker.start()).rejects.toThrow('call init() before start()');

    await worker.init(createMockDeps());
    await worker.start();
    expect(worker.isRunning).toBe(true);
    await worker.stop();
    expect(worker.isRunning).toBe(false);
    await worker.stop();
    expect(worker.isRunning).toBe(false);
  });

  it('dispatches outbox once per harness by default instead of once per channel', async () => {
    const dispatchOutbox = vi.fn().mockResolvedValue(sampleOutboxDispatchResult(2));
    const worker = new HarnessChannelOutboxWorker({ pollIntervalMs: 60_000 });
    const deps = createMockDeps();
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          listChannelBindings: () => [sampleChannelBinding('support'), sampleChannelBinding('alerts')],
          _internalGetSessionStorage: () => ({}),
          channels: { dispatchOutbox },
        },
      }),
    } as any;

    await worker.init(deps);
    await expect(worker.runOnce()).resolves.toBe(2);

    expect(dispatchOutbox).toHaveBeenCalledTimes(1);
    expect(dispatchOutbox).toHaveBeenCalledWith({});
  });

  it('dispatches only explicitly configured channels', async () => {
    const dispatchOutbox = vi
      .fn()
      .mockResolvedValueOnce(sampleOutboxDispatchResult(1))
      .mockResolvedValueOnce(sampleOutboxDispatchResult(3));
    const worker = new HarnessChannelOutboxWorker({ channels: ['support', 'alerts'], batchSize: 5 });
    const deps = createMockDeps();
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          listChannelBindings: () => [
            sampleChannelBinding('support'),
            sampleChannelBinding('support'),
            sampleChannelBinding('ignored'),
            sampleChannelBinding('alerts'),
          ],
          _internalGetSessionStorage: () => ({}),
          channels: { dispatchOutbox },
        },
      }),
    } as any;

    await worker.init(deps);
    await expect(worker.runOnce()).resolves.toBe(4);

    expect(dispatchOutbox).toHaveBeenCalledTimes(2);
    expect(dispatchOutbox).toHaveBeenNthCalledWith(1, { limit: 5, channelId: 'support' });
    expect(dispatchOutbox).toHaveBeenNthCalledWith(2, { limit: 5, channelId: 'alerts' });
  });

  it('skips concurrent runOnce calls while a tick is in flight', async () => {
    let releaseDispatch!: () => void;
    const dispatchOutbox = vi.fn(
      () =>
        new Promise(resolve => {
          releaseDispatch = () => resolve(sampleOutboxDispatchResult(1));
        }),
    );
    const worker = new HarnessChannelOutboxWorker();
    const deps = createMockDeps();
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          listChannelBindings: () => [sampleChannelBinding()],
          _internalGetSessionStorage: () => ({}),
          channels: { dispatchOutbox },
        },
      }),
    } as any;

    await worker.init(deps);
    const first = worker.runOnce();
    await expect(worker.runOnce()).resolves.toBe(0);
    releaseDispatch();
    await expect(first).resolves.toBe(1);
    expect(dispatchOutbox).toHaveBeenCalledTimes(1);
  });

  it('continues processing later harnesses when one harness dispatch fails', async () => {
    const failure = new Error('provider unavailable');
    const badDispatch = vi.fn().mockRejectedValue(failure);
    const goodDispatch = vi.fn().mockResolvedValue(sampleOutboxDispatchResult(2));
    const worker = new HarnessChannelOutboxWorker();
    const deps = createMockDeps();
    deps.mastra = {
      getHarnesses: () => ({
        bad: {
          listChannelBindings: () => [sampleChannelBinding()],
          _internalGetSessionStorage: () => ({}),
          channels: { dispatchOutbox: badDispatch },
        },
        good: {
          listChannelBindings: () => [sampleChannelBinding()],
          _internalGetSessionStorage: () => ({}),
          channels: { dispatchOutbox: goodDispatch },
        },
      }),
    } as any;

    await worker.init(deps);
    await expect(worker.runOnce()).resolves.toBe(2);

    expect(deps._logger.error).toHaveBeenCalledWith(
      'HarnessChannelOutboxWorker: failed to dispatch harness channel outbox',
      expect.objectContaining({ harnessName: 'bad', error: failure }),
    );
    expect(goodDispatch).toHaveBeenCalledTimes(1);
  });

  it('skips channel-bound harnesses without storage while dispatching storage-backed harnesses', async () => {
    const skippedDispatch = vi.fn().mockRejectedValue(new Error('should not dispatch'));
    const goodDispatch = vi.fn().mockResolvedValue(sampleOutboxDispatchResult(1));
    const worker = new HarnessChannelOutboxWorker();
    const deps = createMockDeps();
    deps.mastra = {
      getHarnesses: () => ({
        skipped: {
          listChannelBindings: () => [sampleChannelBinding()],
          _internalGetSessionStorage: () => undefined,
          channels: { dispatchOutbox: skippedDispatch },
        },
        good: {
          listChannelBindings: () => [sampleChannelBinding()],
          _internalGetSessionStorage: () => ({}),
          channels: { dispatchOutbox: goodDispatch },
        },
      }),
    } as any;

    await worker.init(deps);
    await expect(worker.runOnce()).resolves.toBe(1);

    expect(skippedDispatch).not.toHaveBeenCalled();
    expect(goodDispatch).toHaveBeenCalledTimes(1);
  });

  it('warns once when channel bindings exist but none have storage', async () => {
    const worker = new HarnessChannelOutboxWorker();
    const deps = createMockDeps();
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          listChannelBindings: () => [sampleChannelBinding()],
          _internalGetSessionStorage: () => undefined,
          channels: { dispatchOutbox: vi.fn() },
        },
      }),
    } as any;

    await worker.init(deps);
    await expect(worker.runOnce()).resolves.toBe(0);
    await expect(worker.runOnce()).resolves.toBe(0);

    expect(deps._logger.warn).toHaveBeenCalledWith(
      'HarnessChannelOutboxWorker: no storage-backed Harness channel bindings registered, worker will not dispatch outbox items',
    );
    expect(deps._logger.warn).toHaveBeenCalledTimes(1);
  });

  it('warns once when no harness channel bindings are registered', async () => {
    const worker = new HarnessChannelOutboxWorker();
    const deps = createMockDeps();
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          listChannelBindings: () => [],
          channels: { dispatchOutbox: vi.fn() },
        },
      }),
    } as any;

    await worker.init(deps);
    await expect(worker.runOnce()).resolves.toBe(0);
    await expect(worker.runOnce()).resolves.toBe(0);

    expect(deps._logger.warn).toHaveBeenCalledWith(
      'HarnessChannelOutboxWorker: no Harness channel bindings registered, worker will not dispatch outbox items',
    );
    expect(deps._logger.warn).toHaveBeenCalledTimes(1);
  });

  it('auto-registers on Mastra only when Harness channel bindings exist', () => {
    const channelBinding = sampleChannelBinding();
    const channelHarness = {
      __registerMastra: vi.fn(),
      _listRunnableAgentIds: () => [],
      _previewChannelBindings: () => [channelBinding],
      _internalGetSessionStorage: () => undefined,
      listChannelBindings: () => [channelBinding],
      channels: { dispatchOutbox: vi.fn() },
      shutdown: vi.fn(),
    };
    const mastra = new Mastra({
      logger: false,
      storage: new InMemoryStore(),
      harnesses: { default: channelHarness as any },
    });

    expect(mastra.workers.some(worker => worker.name === 'harnessChannelOutbox')).toBe(true);

    const noChannelHarness = {
      __registerMastra: vi.fn(),
      _listRunnableAgentIds: () => [],
      _previewChannelBindings: () => [],
      _internalGetSessionStorage: () => undefined,
      listChannelBindings: () => [],
      channels: { dispatchOutbox: vi.fn() },
      shutdown: vi.fn(),
    };
    const noChannelMastra = new Mastra({
      logger: false,
      storage: new InMemoryStore(),
      harnesses: { default: noChannelHarness as any },
    });
    const disabledMastra = new Mastra({
      logger: false,
      storage: new InMemoryStore(),
      harnessChannelOutbox: { enabled: false },
      harnesses: { default: channelHarness as any },
    });

    expect(noChannelMastra.workers.some(worker => worker.name === 'harnessChannelOutbox')).toBe(false);
    expect(disabledMastra.workers.some(worker => worker.name === 'harnessChannelOutbox')).toBe(false);
    expect(() => {
      new Mastra({
        logger: false,
        storage: new InMemoryStore(),
        harnessChannelOutbox: { channels: [''] },
        harnesses: { default: channelHarness as any },
      });
    }).toThrow('channels entries must be non-empty strings');
    expect(() => {
      new Mastra({
        logger: false,
        storage: new InMemoryStore(),
        harnessChannelOutbox: { harnesses: 'default' as any },
        harnesses: { default: channelHarness as any },
      });
    }).toThrow('harnesses must be an array');
  });
});

describe('HarnessWakeupWorker', () => {
  it('rejects non-positive numeric configuration values', () => {
    const cases: Array<[string, ConstructorParameters<typeof HarnessWakeupWorker>[0]]> = [
      ['maxAttempts', { maxAttempts: 0 }],
      ['claimTtlMs', { claimTtlMs: 0 }],
      ['claimRenewMs', { claimRenewMs: 0 }],
      ['batchSize', { batchSize: 0 }],
      ['pollIntervalMs', { pollIntervalMs: 0 }],
      ['pollIntervalMs', { pollIntervalMs: Number.POSITIVE_INFINITY }],
      ['batchSize', { batchSize: 1.5 }],
    ];

    for (const [name, config] of cases) {
      expect(() => new HarnessWakeupWorker(config)).toThrow(`${name} must be a positive integer`);
    }
    expect(() => new HarnessWakeupWorker({ claimTtlMs: 10, claimRenewMs: 10 })).toThrow(
      'claimRenewMs must be less than claimTtlMs',
    );
    expect(() => new HarnessWakeupWorker({ claimTtlMs: 500 })).not.toThrow();
  });

  it('rejects invalid custom retry backoff results before persisting retry metadata', async () => {
    const item = sampleWakeup({ attempts: 2 });
    const storage = createWakeupStorage([item]);
    const worker = new HarnessWakeupWorker({ retryBackoffMs: () => Number.POSITIVE_INFINITY });
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: item.threadId,
            _admitWakeupQueue: vi
              .fn()
              .mockRejectedValue(Object.assign(new Error('locked'), { name: 'HarnessSessionLockedError' })),
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        lastError: expect.objectContaining({ code: 'unknown', retryable: false }),
      }),
      { claimId: item.claimId },
    );
  });

  it('claims wakeups and marks them queued after durable queue admission', async () => {
    const item = sampleWakeup({
      failedAt: 100,
      deadAt: 101,
      nextAttemptAt: 102,
      lastError: { code: 'session_locked', message: 'locked', retryable: true },
    });
    const storage = createWakeupStorage([item]);
    const admit = vi.fn().mockResolvedValue({ accepted: true, queuedItemId: 'queued-1', duplicate: false });
    const worker = new HarnessWakeupWorker({ pollIntervalMs: 60_000 });
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: item.threadId,
            _admitWakeupQueue: admit,
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await expect(worker.runOnce()).resolves.toBe(1);

    expect(storage.claimHarnessWakeupItems).toHaveBeenCalledWith(
      expect.objectContaining({ harnessName: 'default', statuses: ['due', 'failed', 'claimed'] }),
    );
    expect(admit).toHaveBeenCalledWith(expect.objectContaining({ admissionId: item.admissionId }));
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'queued',
        queuedItemId: 'queued-1',
        failedAt: undefined,
        deadAt: undefined,
        nextAttemptAt: undefined,
        lastError: undefined,
        claimId: undefined,
        claimExpiresAt: undefined,
        claimedAt: undefined,
      }),
      { claimId: item.claimId },
    );
  });

  it('resolves wakeup sessions with both session and thread identity when available', async () => {
    const item = sampleWakeup();
    const storage = createWakeupStorage([item]);
    const session = vi.fn().mockResolvedValue({
      resourceId: item.resourceId,
      threadId: item.threadId,
      _admitWakeupQueue: vi.fn().mockResolvedValue({ accepted: true, queuedItemId: 'queued-1', duplicate: false }),
    });
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session,
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(storage.loadSessionByThread).toHaveBeenCalledWith({
      harnessName: item.harnessName,
      threadId: item.threadId,
      resourceId: item.resourceId,
    });
    expect(session).toHaveBeenCalledWith({
      sessionId: item.sessionId,
      resourceId: item.resourceId,
    });
  });

  it('does not create sessions when stale wakeups have no active thread record', async () => {
    const item = sampleWakeup({ sessionId: 'stale-session' });
    const storage = createWakeupStorage([item]);
    storage.loadSessionByThread.mockResolvedValueOnce(null);
    const session = vi.fn();
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session,
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(session).not.toHaveBeenCalled();
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        lastError: expect.objectContaining({ code: 'worker_unavailable', retryable: false }),
      }),
      { claimId: item.claimId },
    );
  });

  it('fails closed when a wakeup session resolves to a different thread', async () => {
    const item = sampleWakeup();
    const storage = createWakeupStorage([item]);
    const admit = vi.fn().mockResolvedValue({ accepted: true, queuedItemId: 'queued-1', duplicate: false });
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: 'other-thread',
            _admitWakeupQueue: admit,
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(admit).not.toHaveBeenCalled();
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        lastError: expect.objectContaining({ code: 'worker_unavailable', retryable: false }),
      }),
      { claimId: item.claimId },
    );
  });

  it('does not retry wakeups that reference missing sessions', async () => {
    const item = sampleWakeup();
    const storage = createWakeupStorage([item]);
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi
            .fn()
            .mockRejectedValue(Object.assign(new Error('missing session'), { name: 'HarnessSessionNotFoundError' })),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        lastError: expect.objectContaining({ code: 'worker_unavailable', retryable: false }),
        nextAttemptAt: undefined,
      }),
      { claimId: item.claimId },
    );
  });

  it('does not create sessions for wakeups without a session id', async () => {
    const item = sampleWakeup({ sessionId: undefined });
    const storage = createWakeupStorage([item]);
    const session = vi.fn();
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session,
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(session).not.toHaveBeenCalled();
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        lastError: expect.objectContaining({ code: 'worker_unavailable', retryable: false }),
      }),
      { claimId: item.claimId },
    );
  });

  it('does not retry invalid persisted wakeup payloads', async () => {
    const item = sampleWakeup();
    const storage = createWakeupStorage([item]);
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: item.threadId,
            _admitWakeupQueue: vi
              .fn()
              .mockRejectedValue(
                Object.assign(new Error('invalid wakeup payload'), { name: 'HarnessValidationError' }),
              ),
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        lastError: expect.objectContaining({ code: 'provider_payload_invalid', retryable: false }),
        nextAttemptAt: undefined,
      }),
      { claimId: item.claimId },
    );
  });

  it('does not retry wakeups with unavailable attachment references', async () => {
    const item = sampleWakeup();
    const storage = createWakeupStorage([item]);
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: item.threadId,
            _admitWakeupQueue: vi
              .fn()
              .mockRejectedValue(
                Object.assign(new Error('attachment missing'), { name: 'HarnessAttachmentUnavailableError' }),
              ),
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        lastError: expect.objectContaining({ code: 'provider_payload_invalid', retryable: false }),
        nextAttemptAt: undefined,
      }),
      { claimId: item.claimId },
    );
  });

  it('continues processing later harnesses when one harness claim fails', async () => {
    const item = sampleWakeup({ harnessName: 'good' });
    const badStorage = createWakeupStorage([]);
    badStorage.claimHarnessWakeupItems.mockRejectedValueOnce(new Error('bad storage unavailable'));
    const goodStorage = createWakeupStorage([item]);
    const admit = vi.fn().mockResolvedValue({ accepted: true, queuedItemId: 'queued-good', duplicate: false });
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps.mastra = {
      getHarnesses: () => ({
        bad: {
          _internalGetSessionStorage: () => badStorage,
          session: vi.fn(),
        },
        good: {
          _internalGetSessionStorage: () => goodStorage,
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: item.threadId,
            _admitWakeupQueue: admit,
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await expect(worker.runOnce()).resolves.toBe(1);

    expect(deps._logger.error).toHaveBeenCalledWith(
      'HarnessWakeupWorker: failed to process harness wakeups',
      expect.objectContaining({ harnessName: 'bad' }),
    );
    expect(goodStorage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({ id: item.id, status: 'queued', queuedItemId: 'queued-good' }),
      { claimId: item.claimId },
    );
  });

  it('fails closed when the internal wakeup admission path is unavailable', async () => {
    const item = sampleWakeup({
      attachments: [{ kind: 'url', name: 'remote.txt', mimeType: 'text/plain', url: 'https://example.test/a.txt' }],
    });
    const storage = createWakeupStorage([item]);
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi.fn().mockResolvedValue({ resourceId: item.resourceId, threadId: item.threadId }),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        deadAt: expect.any(Number),
        lastError: expect.objectContaining({ code: 'worker_unavailable', retryable: false }),
      }),
      { claimId: item.claimId },
    );
  });

  it('admits channel wakeups when the registered binding matches the persisted snapshot', async () => {
    const item = sampleWakeup({ requestContext: sampleWakeupChannelContext() });
    const storage = createWakeupStorage([item]);
    const admit = vi.fn().mockResolvedValue({ accepted: true, queuedItemId: 'queued-channel', duplicate: false });
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          getChannelBinding: vi.fn().mockReturnValue(sampleWakeupChannelBinding()),
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: item.threadId,
            _admitWakeupQueue: admit,
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(admit).toHaveBeenCalledWith(item);
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({ id: item.id, status: 'queued', queuedItemId: 'queued-channel' }),
      { claimId: item.claimId },
    );
  });

  it('fails closed when a channel wakeup binding is missing', async () => {
    const item = sampleWakeup({ requestContext: sampleWakeupChannelContext() });
    const storage = createWakeupStorage([item]);
    const session = vi.fn().mockResolvedValue({
      resourceId: item.resourceId,
      threadId: item.threadId,
      _admitWakeupQueue: vi.fn(),
    });
    const getChannelBinding = vi.fn().mockReturnValue(undefined);
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          getChannelBinding,
          session,
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(getChannelBinding).toHaveBeenCalledWith('support');
    expect(session).not.toHaveBeenCalled();
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        lastError: expect.objectContaining({ code: 'channel_binding_closed', retryable: false }),
      }),
      { claimId: item.claimId },
    );
  });

  it('fails closed when a channel wakeup lacks a binding snapshot', async () => {
    const item = sampleWakeup({
      requestContext: sampleWakeupChannelContext({
        bindingId: undefined,
      }),
    });
    const storage = createWakeupStorage([item]);
    const session = vi.fn().mockResolvedValue({
      resourceId: item.resourceId,
      threadId: item.threadId,
      _admitWakeupQueue: vi.fn(),
    });
    const getChannelBinding = vi.fn().mockReturnValue(sampleWakeupChannelBinding());
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          getChannelBinding,
          session,
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(getChannelBinding).not.toHaveBeenCalled();
    expect(session).not.toHaveBeenCalled();
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        lastError: expect.objectContaining({ code: 'channel_binding_closed', retryable: false }),
      }),
      { claimId: item.claimId },
    );
  });

  it('fails closed when a channel wakeup binding snapshot is stale', async () => {
    const item = sampleWakeup({ requestContext: sampleWakeupChannelContext() });
    const storage = createWakeupStorage([item]);
    const admit = vi.fn();
    const worker = new HarnessWakeupWorker();
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          getChannelBinding: vi.fn().mockReturnValue(sampleWakeupChannelBinding({ bindingId: 'support-binding-2' })),
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: item.threadId,
            _admitWakeupQueue: admit,
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(admit).not.toHaveBeenCalled();
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        lastError: expect.objectContaining({ code: 'channel_binding_closed', retryable: false }),
      }),
      { claimId: item.claimId },
    );
  });

  it('marks retryable failures failed with a later retry time', async () => {
    const item = sampleWakeup({ attempts: 2 });
    const storage = createWakeupStorage([item]);
    const retryBackoffMs = vi.fn(() => 1234);
    const worker = new HarnessWakeupWorker({ retryBackoffMs, maxAttempts: 5 });
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: item.threadId,
            _admitWakeupQueue: vi
              .fn()
              .mockRejectedValue(Object.assign(new Error('locked'), { name: 'HarnessSessionLockedError' })),
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'failed',
        attempts: 2,
        nextAttemptAt: expect.any(Number),
        lastError: expect.objectContaining({ code: 'session_locked', retryable: true }),
        claimId: undefined,
      }),
      { claimId: item.claimId },
    );
    // Storage increments attempts when the row is claimed; the worker must
    // persist the claimed attempt count instead of double-counting failures.
    expect(retryBackoffMs).toHaveBeenCalledWith(2);
  });

  it('renews ownership before admitting a claimed wakeup', async () => {
    const item = sampleWakeup();
    const storage = createWakeupStorage([item]);
    storage.renewHarnessWakeupClaim.mockRejectedValueOnce(new Error('expired claim'));
    const admit = vi.fn().mockResolvedValue({ accepted: true, queuedItemId: 'queued-late', duplicate: false });
    const worker = new HarnessWakeupWorker({ retryBackoffMs: () => 1234, maxAttempts: 5 });
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: item.threadId,
            _admitWakeupQueue: admit,
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(storage.renewHarnessWakeupClaim).toHaveBeenCalledWith(
      expect.objectContaining({ wakeupItemId: item.id, claimId: item.claimId }),
    );
    expect(admit).not.toHaveBeenCalled();
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'failed',
        lastError: expect.objectContaining({ code: 'unknown', retryable: true }),
      }),
      { claimId: item.claimId },
    );
  });

  it('does not mark a wakeup failed after queue admission succeeds', async () => {
    const item = sampleWakeup({ attempts: 10 });
    const storage = createWakeupStorage([item]);
    storage.updateHarnessWakeupItem.mockRejectedValueOnce(new Error('lost claim after admission'));
    const admit = vi
      .fn()
      .mockResolvedValue({ accepted: true, queuedItemId: 'queued-after-update-loss', duplicate: false });
    const worker = new HarnessWakeupWorker({ maxAttempts: 10 });
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: item.threadId,
            _admitWakeupQueue: admit,
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(admit).toHaveBeenCalledTimes(1);
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledTimes(1);
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({ id: item.id, status: 'queued', queuedItemId: 'queued-after-update-loss' }),
      { claimId: item.claimId },
    );
    expect(deps._logger.error).toHaveBeenCalledWith(
      'HarnessWakeupWorker: failed to mark admitted wakeup queued',
      expect.objectContaining({ wakeupItemId: item.id, queuedItemId: 'queued-after-update-loss' }),
    );
  });

  it('reconciles existing durable queue admission before hydrating a session', async () => {
    const item = sampleWakeup({ admissionHash: 'admission-hash-1', attempts: 2 });
    const storage = createWakeupStorage([item]);
    storage.resolveOperationAdmissionEvidence.mockResolvedValueOnce({
      status: 'duplicate',
      storedAdmissionHash: item.admissionHash,
      evidence: {
        admissionId: item.admissionId,
        admissionHash: item.admissionHash,
        queuedItemId: 'queued-existing',
      },
    });
    const session = vi.fn().mockRejectedValue(new Error('session should not be hydrated for duplicate evidence'));
    const worker = new HarnessWakeupWorker({ maxAttempts: 10 });
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session,
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(session).not.toHaveBeenCalled();
    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({ id: item.id, status: 'queued', queuedItemId: 'queued-existing' }),
      { claimId: item.claimId },
    );
  });

  it('dead-letters duplicate queue evidence that has no queued item id', async () => {
    const item = sampleWakeup({ admissionHash: 'admission-hash-1' });
    const storage = createWakeupStorage([item]);
    storage.resolveOperationAdmissionEvidence.mockResolvedValueOnce({
      status: 'duplicate',
      storedAdmissionHash: item.admissionHash,
      evidence: {
        admissionId: item.admissionId,
        admissionHash: item.admissionHash,
      },
    });
    const worker = new HarnessWakeupWorker({ maxAttempts: 10 });
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi.fn(),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        id: item.id,
        status: 'dead',
        lastError: expect.objectContaining({
          code: 'provider_payload_invalid',
          retryable: false,
        }),
      }),
      { claimId: item.claimId },
    );
    expect(storage.updateHarnessWakeupItem.mock.calls[0]?.[0].queuedItemId).toBeUndefined();
  });

  it('renews unprocessed wakeups while a claimed batch is waiting', async () => {
    vi.useFakeTimers();
    try {
      const first = sampleWakeup();
      const second = sampleWakeup({
        id: 'wakeup-2',
        sourceId: 'source-2',
        fireId: 'fire-2',
        idempotencyKey: 'wake-key-2',
        payloadHash: 'payload-hash-2',
        admissionId: 'wake-admission-2',
      });
      const storage = createWakeupStorage([first, second]);
      const admit = vi.fn().mockImplementation(async (item: HarnessWakeupItem) => {
        if (item.id === first.id) {
          await vi.advanceTimersByTimeAsync(2);
        }
        return { accepted: true, queuedItemId: `queued-${item.id}`, duplicate: false };
      });
      const worker = new HarnessWakeupWorker({ claimRenewMs: 1 });
      const deps = createMockDeps();
      deps._storage.getStore.mockResolvedValue(storage);
      deps.mastra = {
        getHarnesses: () => ({
          default: {
            _internalGetSessionStorage: () => storage,
            session: vi.fn().mockResolvedValue({
              resourceId: first.resourceId,
              threadId: first.threadId,
              _admitWakeupQueue: admit,
            }),
          },
        }),
      } as any;

      await worker.init(deps);
      await worker.runOnce();

      expect(storage.renewHarnessWakeupClaim).toHaveBeenCalledWith(
        expect.objectContaining({ wakeupItemId: second.id, claimId: second.claimId }),
      );
      expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
        expect.objectContaining({ id: second.id, status: 'queued', queuedItemId: 'queued-wakeup-2' }),
        { claimId: second.claimId },
      );
    } finally {
      vi.useRealTimers();
    }
  });

  it('logs claim renewal loss after queue admission instead of failing admitted work', async () => {
    vi.useFakeTimers();
    try {
      const item = sampleWakeup();
      const storage = createWakeupStorage([item]);
      storage.renewHarnessWakeupClaim
        .mockResolvedValueOnce({ claimExpiresAt: Date.now() + 30_000, storageNow: Date.now() })
        .mockRejectedValueOnce(new Error('lost during admission'));
      const admit = vi.fn().mockImplementation(async () => {
        await vi.advanceTimersByTimeAsync(1);
        return { accepted: true, queuedItemId: 'queued-renewal-lost', duplicate: false };
      });
      const worker = new HarnessWakeupWorker({ claimRenewMs: 1 });
      const deps = createMockDeps();
      deps._storage.getStore.mockResolvedValue(storage);
      deps.mastra = {
        getHarnesses: () => ({
          default: {
            _internalGetSessionStorage: () => storage,
            session: vi.fn().mockResolvedValue({
              resourceId: item.resourceId,
              threadId: item.threadId,
              _admitWakeupQueue: admit,
            }),
          },
        }),
      } as any;

      await worker.init(deps);
      await worker.runOnce();

      expect(admit).toHaveBeenCalledTimes(1);
      expect(deps._logger.warn).toHaveBeenCalledWith(
        'HarnessWakeupWorker: wakeup claim renewal failed after queue admission',
        expect.objectContaining({ wakeupItemId: item.id, queuedItemId: 'queued-renewal-lost' }),
      );
      expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
        expect.objectContaining({ id: item.id, status: 'queued', queuedItemId: 'queued-renewal-lost' }),
        { claimId: item.claimId },
      );
    } finally {
      vi.useRealTimers();
    }
  });

  it('marks exhausted or non-recoverable wakeups dead', async () => {
    const item = sampleWakeup({ attempts: 10 });
    const storage = createWakeupStorage([item]);
    const worker = new HarnessWakeupWorker({ maxAttempts: 10 });
    const deps = createMockDeps();
    deps._storage.getStore.mockResolvedValue(storage);
    deps.mastra = {
      getHarnesses: () => ({
        default: {
          _internalGetSessionStorage: () => storage,
          session: vi.fn().mockResolvedValue({
            resourceId: item.resourceId,
            threadId: item.threadId,
            _admitWakeupQueue: vi
              .fn()
              .mockRejectedValue(Object.assign(new Error('closed'), { name: 'HarnessSessionClosedError' })),
          }),
        },
      }),
    } as any;

    await worker.init(deps);
    await worker.runOnce();

    expect(storage.updateHarnessWakeupItem).toHaveBeenCalledWith(
      expect.objectContaining({
        status: 'dead',
        deadAt: expect.any(Number),
        lastError: expect.objectContaining({ code: 'session_closed', retryable: false }),
        nextAttemptAt: undefined,
      }),
      { claimId: item.claimId },
    );
  });

  it('start and stop manage polling without running before init', async () => {
    vi.useFakeTimers();
    try {
      const worker = new HarnessWakeupWorker({ pollIntervalMs: 10 });
      await expect(worker.start()).rejects.toThrow('call init() before start()');
      const deps = createMockDeps();
      deps.mastra = { getHarnesses: () => ({}) } as any;
      await worker.init(deps);
      await worker.start();
      expect(worker.isRunning).toBe(true);
      await worker.stop();
      expect(worker.isRunning).toBe(false);
      vi.advanceTimersByTime(20);
      expect(deps._storage.getStore).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it('does not keep an old polling loop alive across stop and restart', async () => {
    vi.useFakeTimers();
    try {
      let resolveClaim!: (items: HarnessWakeupItem[]) => void;
      const firstClaim = new Promise<HarnessWakeupItem[]>(resolve => {
        resolveClaim = resolve;
      });
      const storage = createWakeupStorage([]);
      storage.claimHarnessWakeupItems.mockReturnValueOnce(firstClaim).mockResolvedValue([]);
      const worker = new HarnessWakeupWorker({ pollIntervalMs: 1_000 });
      const deps = createMockDeps();
      deps._storage.getStore.mockResolvedValue(storage);
      deps.mastra = {
        getHarnesses: () => ({
          default: {
            _internalGetSessionStorage: () => storage,
            session: vi.fn(),
          },
        }),
      } as any;

      await worker.init(deps);
      await worker.start();
      await vi.advanceTimersByTimeAsync(0);
      expect(storage.claimHarnessWakeupItems).toHaveBeenCalledTimes(1);

      await worker.stop();
      await worker.start();
      await vi.advanceTimersByTimeAsync(0);
      expect(vi.getTimerCount()).toBe(1);

      resolveClaim([]);
      await vi.advanceTimersByTimeAsync(0);
      expect(vi.getTimerCount()).toBe(1);

      await worker.stop();
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });
});

function createWakeupStorage(items: HarnessWakeupItem[]) {
  return {
    claimHarnessWakeupItems: vi.fn().mockResolvedValue(items),
    renewHarnessWakeupClaim: vi.fn().mockResolvedValue({ claimExpiresAt: Date.now() + 30_000, storageNow: Date.now() }),
    resolveOperationAdmissionEvidence: vi.fn().mockResolvedValue({ status: 'none' }),
    loadSessionByThread: vi
      .fn()
      .mockImplementation(
        async ({ threadId, resourceId }: { harnessName?: string; threadId: string; resourceId: string }) => {
          const item = items.find(candidate => candidate.threadId === threadId && candidate.resourceId === resourceId);
          return item?.sessionId ? { id: item.sessionId, threadId, resourceId } : null;
        },
      ),
    updateHarnessWakeupItem: vi.fn().mockResolvedValue(undefined),
  };
}

function sampleWakeup(overrides: Partial<HarnessWakeupItem> = {}): HarnessWakeupItem {
  const now = Date.now();
  return {
    id: 'wakeup-1',
    harnessName: 'default',
    source: 'proactive',
    sourceId: 'source-1',
    fireId: 'fire-1',
    idempotencyKey: 'wake-key-1',
    payloadHash: 'payload-hash-1',
    admissionId: 'wake-admission-1',
    resourceId: 'resource-1',
    threadId: 'thread-1',
    sessionId: 'session-1',
    dueAt: now - 1,
    createdAt: now - 10,
    updatedAt: now,
    claimedAt: now,
    status: 'claimed',
    mode: 'default',
    attempts: 1,
    claimId: 'claim-1',
    claimExpiresAt: now + 30_000,
    requestContext: { metadata: { source: 'test' } },
    content: 'scheduled work',
    attachments: [],
    ...overrides,
  };
}

function sampleWakeupChannelContext(
  overrides: Partial<{
    origin: 'inbound' | 'scheduled' | 'proactive';
    harnessName: string;
    channelId: string;
    providerId: string;
    platform: string;
    externalThreadId: string;
    externalMessageId: string;
    bindingId: string;
  }> = {},
) {
  return {
    channel: {
      origin: 'inbound' as const,
      harnessName: 'default',
      channelId: 'support',
      providerId: 'slack-provider',
      platform: 'slack',
      externalThreadId: 'thread-ext-1',
      externalMessageId: 'message-ext-1',
      bindingId: 'support-binding',
      ...overrides,
    },
  };
}

function sampleWakeupChannelBinding(
  overrides: Partial<{
    harnessName: string;
    channelId: string;
    bindingId: string;
    providerId: string;
    platform: string;
    callbackTarget: string;
    durableId: string;
  }> = {},
) {
  return {
    harnessName: 'default',
    channelId: 'support',
    bindingId: 'support-binding',
    providerId: 'slack-provider',
    platform: 'slack',
    callbackTarget: 'https://channels.example.test/slack',
    durableId: 'default:support:support-binding',
    ...overrides,
  };
}
