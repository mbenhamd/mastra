/**
 * The setup file every core test project loads (`../test-setup.ts`) clears abandoned durable preparations after each
 * test, without loading the durable module graph again once a file reset its modules. Each check needs that hook to
 * run between two tests, so the tests here run in order and read what the one before them left behind.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';

import { getGlobalRunRegistryEntry, pinGlobalRunRegistryEntry, registerGlobalRunRegistryEntry } from '../run-registry';
import type { RunRegistryEntry } from '../types';

const entry = { runtimeBindingId: 'abandoned' } as unknown as RunRegistryEntry;

/** Every evaluation of run-registry.ts publishes its own function, so a new one means the module loaded again. */
const publishedClear = () =>
  (globalThis as { [key: symbol]: unknown })[Symbol.for('mastra.agent.durable.clearGlobalRunRegistry')];
const firstLoad = publishedClear();

describe('durable test setup', () => {
  it('leaves an abandoned preparation registered while its test runs', () => {
    registerGlobalRunRegistryEntry('abandoned-run', entry);
    pinGlobalRunRegistryEntry('abandoned-run');
    expect(getGlobalRunRegistryEntry('abandoned-run')).toBe(entry);
  });

  it('cleared that preparation before the next test', () => {
    expect(getGlobalRunRegistryEntry('abandoned-run')).toBeUndefined();
  });

  describe('in a file that resets its modules after each test', () => {
    // Runs before the setup file's hook, as every hook a test file adds does.
    afterEach(() => {
      vi.resetModules();
    });

    it('starts with the modules this file imported', () => {
      registerGlobalRunRegistryEntry('reset-run', entry);
      expect(firstLoad).toBeTypeOf('function');
      expect(publishedClear()).toBe(firstLoad);
    });

    it('cleared the registry without loading the durable modules again', () => {
      expect(getGlobalRunRegistryEntry('reset-run')).toBeUndefined();
      expect(publishedClear()).toBe(firstLoad);
    });
  });
});
