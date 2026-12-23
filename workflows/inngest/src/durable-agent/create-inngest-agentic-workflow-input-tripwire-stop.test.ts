import { globalRunRegistry } from '@mastra/core/agent/durable';
import { MessageList } from '@mastra/core/agent/message-list';
import { Inngest } from 'inngest';
import { describe, expect, it, vi } from 'vitest';

import { createInngestDurableAgenticWorkflow } from './create-inngest-agentic-workflow';

function findEntry(steps: any[], predicate: (entry: any) => boolean): any {
  for (const entry of steps ?? []) {
    if (predicate(entry)) return entry;
    const inner = entry.step?.executionGraph ? entry.step : entry.step?.step;
    if (inner?.executionGraph) {
      const nested = findEntry(inner.executionGraph.steps, predicate);
      if (nested) return nested;
    }
    if (entry.steps) {
      const nested = findEntry(entry.steps, predicate);
      if (nested) return nested;
    }
  }
  return undefined;
}

describe('createInngestDurableAgenticWorkflow input tripwire loop stop', () => {
  it('stops the dowhile loop immediately on an input tripwire without evaluating stopWhen', async () => {
    const runId = 'inngest-input-tripwire-loop-stop';
    const stopWhen = vi.fn(() => false);
    const workflow = createInngestDurableAgenticWorkflow({ inngest: new Inngest({ id: runId }) });
    const loop = findEntry((workflow as any).executionGraph.steps, entry => entry.type === 'loop');
    globalRunRegistry.set(runId, {
      runtimeBindingId: 'binding-1',
      stopWhen,
    } as any);

    try {
      const state = {
        runId,
        iterationCount: 1,
        accumulatedSteps: [],
        lastStepResult: { reason: 'tripwire', isContinued: true },
        messageListState: new MessageList().serialize(),
        options: { maxSteps: 5 },
      };
      const shouldContinue = await loop.condition({
        inputData: state,
        getInitData: () => ({
          runId,
          agentId: 'agent-1',
          runtimeBindingId: 'binding-1',
          inputTripwire: { reason: 'rejected by gate', processorId: 'gate', retry: false },
        }),
        engine: {
          step: {
            run: vi.fn(async (_id: string, fn: () => unknown) => fn()),
          },
        },
      });

      expect(shouldContinue).toBe(false);
      expect(stopWhen).not.toHaveBeenCalled();
      expect((state as any).tracingStopCause).toBe('model_finished');
    } finally {
      globalRunRegistry.delete(runId);
    }
  });
});
