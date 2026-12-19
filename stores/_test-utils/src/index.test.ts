import { coreFeatures } from '@mastra/core/features';
import { MockStore, ObservabilityStorage } from '@mastra/core/storage';
import { describe, expect, it } from 'vitest';
import { createMastraStorageCompositionTests } from './composite-tests';
import {
  createKnowledgeImporterHostTests,
  createKnowledgeHostedImporterHostTests,
  createKnowledgeImportersStorageTests,
  createKnowledgePageStoreTests,
  createKnowledgeSequenceTests,
  createKnowledgeUnicodeCaseSearchTests,
} from './domains/knowledge';
import { createObservabilityVNextTests } from './domains/observability-vnext';
import { createTestSuite } from './factory';

// Test InMemoryStore (MockStore)
createTestSuite(new MockStore(), { scopedTraceDeletion: true });

describe('Pending agent signals on InMemoryStore', () => {
  it('are supported and not shared across processes', async () => {
    const memory = await new MockStore().getStore('memory');
    expect(memory?.supportsPendingSignals).toBe(true);
    expect(memory?.pendingSignalsSharedAcrossProcesses).toBe(false);
  });
});

// Test MastraStorage composition with InMemoryStore backing
createMastraStorageCompositionTests();

// Test the shared observability vNext suite against the in-memory adapter.
// Each test gets a fresh store so delta cursors / feature-flag state don't
// leak between tests.
createObservabilityVNextTests({
  capabilities: {
    label: 'InMemoryStore',
    preferredStrategy: 'batch-with-updates',
  },
  getStorage: async () => {
    const store = new MockStore();
    return (await store.getStore('observability')) as ObservabilityStorage;
  },
});

// Optional-feature contract: a store that predates feature declarations omits
// getFeatures() (the base default), and consumers must read an omitted list as
// an empty set. The in-memory adapter declares its features explicitly, and
// declares delta polling only while its flag is on. Pinned here so
// shared-suite helpers that normalize `getFeatures() ?? []` stay exercised by
// an executable test file in this package.
describe('observability vNext optional-feature contract', () => {
  const deltaPollingFlag = 'observability-delta-polling';

  async function observabilityStorage() {
    const store = new MockStore();
    return (await store.getStore('observability')) as ObservabilityStorage;
  }

  it('reads an omitted getFeatures() result as an empty optional-feature set', async () => {
    // The base domain is what a store without feature declarations inherits.
    const legacy = new ObservabilityStorage();
    expect(legacy.getFeatures()).toBeUndefined();
    expect(legacy.getFeatures() ?? []).toEqual([]);
  });

  it('leaves delta polling out of the declared features while its flag is off', async () => {
    const storage = await observabilityStorage();
    const wasEnabled = coreFeatures.has(deltaPollingFlag);
    coreFeatures.delete(deltaPollingFlag);
    try {
      expect(storage.getFeatures() ?? []).not.toContain('delta-polling');
    } finally {
      if (wasEnabled) coreFeatures.add(deltaPollingFlag);
    }
  });

  it('reports enabled optional features explicitly', async () => {
    const storage = await observabilityStorage();
    const wasEnabled = coreFeatures.has(deltaPollingFlag);
    coreFeatures.add(deltaPollingFlag);
    try {
      expect(await storage.getFeatures()).toContain('delta-polling');
    } finally {
      if (!wasEnabled) coreFeatures.delete(deltaPollingFlag);
    }
  });
});

// The shared Knowledge schema-4 page-store contract against the in-memory reference store.
createKnowledgePageStoreTests(async () => (await new MockStore().getStore('knowledge'))!);
createKnowledgeUnicodeCaseSearchTests(async () => (await new MockStore().getStore('knowledge'))!);

// The sequence item contract (r437) against the in-memory reference store.
createKnowledgeSequenceTests(async () => (await new MockStore().getStore('knowledge'))!);

// The shared importer bookkeeping contract (r347 O2) against the in-memory reference store. One
// process, so the reader is the same store and transactions are serialized.
createKnowledgeImportersStorageTests(async () => {
  const store = (await new MockStore().getStore('knowledge'))!;
  return { store, reader: store, concurrentTransactions: false, cleanup: async () => {} };
});

// The local importer host (r347 O3) through Knowledge, on a fresh in-memory store per test.
createKnowledgeImporterHostTests(async () => ({ storage: new MockStore(), cleanup: async () => {} }));
createKnowledgeHostedImporterHostTests(async () => ({ storage: new MockStore(), cleanup: async () => {} }));
