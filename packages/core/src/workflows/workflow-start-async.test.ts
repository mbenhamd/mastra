import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';

import { Mastra } from '../mastra';
import { RequestContext } from '../request-context';
import { MockStore } from '../storage/mock';
import { createWorkflow } from './create';
import { createStep } from './workflow';

describe('Workflow startAsync', () => {
  it('returns an observable promise for the background execution', async () => {
    const execute = vi.fn().mockResolvedValue({ result: 'success' });
    const step = createStep({
      id: 'step',
      execute,
      inputSchema: z.object({}),
      outputSchema: z.object({ result: z.string() }),
    });
    const workflow = createWorkflow({
      id: 'observable-start-async-workflow',
      inputSchema: z.object({}),
      outputSchema: z.object({ result: z.string() }),
      steps: [step],
    });
    workflow.then(step).commit();
    new Mastra({
      storage: new MockStore(),
      workflows: { 'observable-start-async-workflow': workflow },
    });

    const run = await workflow.createRun();
    const { runId, execution } = await run.startAsync({ inputData: {} });

    expect(runId).toBe(run.runId);
    await expect(execution).resolves.toMatchObject({ status: 'success' });
    expect(execute).toHaveBeenCalledOnce();
  });

  // Fork (PF-6182): the dispatch snapshot startAsync stores keeps only what the workflow's bound allows.
  it.each([1, 2] as const)(
    'stores the bounded request context with the dispatch on storage version %i',
    async storageVersion => {
      const seenCredentials: unknown[] = [];
      const step = createStep({
        id: 'step',
        inputSchema: z.object({}),
        outputSchema: z.object({ result: z.string() }),
        execute: async ({ requestContext }) => {
          seenCredentials.push(requestContext.get('credentials'));
          return { result: 'success' };
        },
      });
      const workflow = createWorkflow({
        id: `bounded-dispatch-workflow-v${storageVersion}`,
        inputSchema: z.object({}),
        outputSchema: z.object({ result: z.string() }),
        steps: [step],
        options: { storageVersion, persistedRequestContext: ({ tenantId }) => ({ tenantId }) },
      });
      workflow.then(step).commit();
      const storage = new MockStore();
      new Mastra({ logger: false, storage, workflows: { [workflow.id]: workflow } });

      const workflows = (await storage.getStore('workflows'))!;
      const writes: string[] = [];
      for (const name of [
        'persistWorkflowSnapshot',
        'persistWorkflowStepUpdate',
        'writeWorkflowRunCheckpoint',
        'appendWorkflowRunEntries',
        'updateWorkflowRunHeader',
      ] as const) {
        const original = (workflows[name] as (...args: any[]) => Promise<any>).bind(workflows);
        vi.spyOn(workflows, name).mockImplementation(async (...args: any[]) => {
          writes.push(JSON.stringify(args));
          return original(...args);
        });
      }

      const requestContext = new RequestContext();
      requestContext.set('tenantId', 'tenant-acme');
      requestContext.set('credentials', { accessToken: 'live-secret-token' });
      const run = await workflow.createRun();
      const { execution } = await run.startAsync({ inputData: {}, requestContext });

      await expect(execution).resolves.toMatchObject({ status: 'success' });
      expect(seenCredentials).toEqual([{ accessToken: 'live-secret-token' }]);
      expect(writes.length).toBeGreaterThan(0);
      expect(writes.filter(write => write.includes('live-secret-token'))).toEqual([]);
    },
  );
});
