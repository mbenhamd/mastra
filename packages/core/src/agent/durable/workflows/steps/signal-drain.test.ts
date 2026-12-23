import { afterEach, describe, expect, it, vi } from 'vitest';
import { EventEmitterPubSub } from '../../../../events/event-emitter';
import { Mastra } from '../../../../mastra';
import { PUBSUB_SYMBOL } from '../../../../workflows/constants';
import { globalRunRegistry } from '../../run-registry';
import { createDurableSignalDrainStep } from './signal-drain';

vi.mock('../../../../workflows', () => ({
  createStep: (config: unknown) => config,
}));

const RUN_ID = 'signal-drain-remote-abort';

afterEach(() => {
  globalRunRegistry.delete(RUN_ID);
});

describe('createDurableSignalDrainStep', () => {
  it('installs the replayed abort listener before reading the run registry', async () => {
    const pubsub = new EventEmitterPubSub();
    const input = { stepResult: { isContinued: false } };
    globalRunRegistry.set(RUN_ID, {
      isPlaceholder: true,
      runtimeBindingId: 'signal-drain-binding',
    } as any);

    try {
      const step = createDurableSignalDrainStep();
      const result = await (step as any).execute({
        inputData: input,
        getInitData: () => ({ runId: RUN_ID, runtimeBindingId: 'signal-drain-binding' }),
        [PUBSUB_SYMBOL]: pubsub,
      });

      expect(result).toBe(input);
      expect(globalRunRegistry.get(RUN_ID)?.remoteAbortListener).toBeDefined();
    } finally {
      globalRunRegistry.delete(RUN_ID);
      await pubsub.close();
    }
  });

  it('leaves no placeholder or subscription behind for a run without a runtime binding', async () => {
    const pubsub = { subscribeWithReplay: vi.fn(), unsubscribe: vi.fn() };
    const input = { stepResult: { isContinued: false } };

    const result = await (createDurableSignalDrainStep() as any).execute({
      inputData: input,
      getInitData: () => ({ runId: RUN_ID }),
      [PUBSUB_SYMBOL]: pubsub,
    });

    expect(result).toBe(input);
    expect(pubsub.subscribeWithReplay).not.toHaveBeenCalled();
    expect(globalRunRegistry.has(RUN_ID)).toBe(false);
  });

  it("drains the signals of the executing instance's own run", async () => {
    const own = new Mastra({ logger: false });
    const sibling = new Mastra({ logger: false });
    const ownDrain = vi.fn(() => []);
    const siblingDrain = vi.fn(() => []);
    const entry = (drainPendingSignals: () => unknown[]) =>
      ({ runtimeBindingId: 'shared-binding', tools: {}, model: {}, drainPendingSignals }) as any;
    globalRunRegistry.set(RUN_ID, entry(siblingDrain), sibling);
    globalRunRegistry.set(RUN_ID, entry(ownDrain), own);

    try {
      await (createDurableSignalDrainStep() as any).execute({
        inputData: { stepResult: { isContinued: false } },
        getInitData: () => ({ runId: RUN_ID, runtimeBindingId: 'shared-binding' }),
        mastra: own,
      });

      expect(ownDrain).toHaveBeenCalledOnce();
      expect(siblingDrain).not.toHaveBeenCalled();
    } finally {
      globalRunRegistry.delete(RUN_ID, own);
      globalRunRegistry.delete(RUN_ID, sibling);
    }
  });

  it('revalidates the binding after listener setup before draining signals', async () => {
    let releaseSubscription!: () => void;
    let markSubscriptionStarted!: () => void;
    const subscriptionStarted = new Promise<void>(resolve => {
      markSubscriptionStarted = resolve;
    });
    const subscriptionReleased = new Promise<void>(resolve => {
      releaseSubscription = resolve;
    });
    const pubsub = {
      subscribeWithReplay: vi.fn(async () => {
        markSubscriptionStarted();
        await subscriptionReleased;
      }),
      unsubscribe: vi.fn().mockResolvedValue(undefined),
    };
    const newDrain = vi.fn(() => []);
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: 'old-binding',
      tools: {},
      model: {} as any,
      drainPendingSignals: vi.fn(() => []),
    } as any);

    const step = createDurableSignalDrainStep();
    const execution = (step as any).execute({
      inputData: { stepResult: { isContinued: false } },
      getInitData: () => ({ runId: RUN_ID, runtimeBindingId: 'old-binding' }),
      [PUBSUB_SYMBOL]: pubsub,
    });
    await subscriptionStarted;
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: 'new-binding',
      tools: {},
      model: {} as any,
      drainPendingSignals: newDrain,
    } as any);
    releaseSubscription();

    await expect(execution).rejects.toThrow(/no longer matches its registered runtime dependencies/);
    expect(newDrain).not.toHaveBeenCalled();
  });

  it('rejects a stale runtime binding before reading the reused run entry', async () => {
    const pubsub = new EventEmitterPubSub();
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: 'new-binding',
      tools: {},
      model: {} as any,
    } as any);

    try {
      const step = createDurableSignalDrainStep();
      await expect(
        (step as any).execute({
          inputData: { stepResult: { isContinued: false } },
          getInitData: () => ({ runId: RUN_ID, runtimeBindingId: 'stale-binding' }),
          [PUBSUB_SYMBOL]: pubsub,
        }),
      ).rejects.toThrow(/no longer matches its registered runtime dependencies/);
      expect(globalRunRegistry.get(RUN_ID)?.remoteAbortListener).toBeUndefined();
    } finally {
      globalRunRegistry.delete(RUN_ID);
      await pubsub.close();
    }
  });

  it('skips draining queued signals when the run ended on an input tripwire', async () => {
    const drainPendingSignals = vi.fn(() => [{ id: 'sig-1', type: 'user-message', contents: 'follow-up' }]);
    const input = { stepResult: { reason: 'tripwire', isContinued: false } };
    globalRunRegistry.set(RUN_ID, {
      runtimeBindingId: 'tripwire-binding',
      tools: {},
      model: {} as any,
      drainPendingSignals,
    } as any);

    try {
      const step = createDurableSignalDrainStep();
      const result = await (step as any).execute({
        inputData: input,
        getInitData: () => ({
          runId: RUN_ID,
          runtimeBindingId: 'tripwire-binding',
          inputTripwire: { reason: 'Policy violation' },
        }),
      });

      expect(result).toBe(input);
      expect(drainPendingSignals).not.toHaveBeenCalled();
    } finally {
      globalRunRegistry.delete(RUN_ID);
    }
  });
});
