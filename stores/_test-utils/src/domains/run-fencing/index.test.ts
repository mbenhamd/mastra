import { MockStore } from '@mastra/core/storage';
import { expect, it } from 'vitest';
import { createRunJournalTests } from '../workflows/run-journal';
import { createRunFencingTests } from './index';

const storage = new MockStore();

// The shared suites opt out on adapters without these capabilities. For the
// in-memory reference implementation, dropping either guard is a regression.
it('supports fenced signal cleanup and generation-guarded workflow deletion', async () => {
  const memory = await storage.getStore('memory');
  const workflows = await storage.getStore('workflows');
  expect(memory?.supportsPendingSignals).toBe(true);
  expect(await memory?.supportsRunFencing()).toBe(true);
  expect(workflows?.supportsExecutionGenerationDeletes()).toBe(true);
});

createRunFencingTests({ storage });
createRunJournalTests({ getStore: () => storage.stores.workflows! });
