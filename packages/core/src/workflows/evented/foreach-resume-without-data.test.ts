import { afterEach, describe, expect, it } from 'vitest';
import { z } from 'zod/v4';
import { EventEmitterPubSub } from '../../events/event-emitter';
import { Mastra } from '../../mastra';
import { MockStore } from '../../storage/mock';
import { createStep, createWorkflow } from './index';

// Like the default engine, `run.resume({ step })` answers a suspended foreach even when the
// caller has no data to pass. It used to leave every iteration suspended.
describe('evented foreach resumed without resume data', () => {
  let mastra: Mastra | undefined;

  afterEach(async () => {
    await mastra?.stopWorkers();
    mastra = undefined;
  });

  it('runs the suspended iterations again and leaves later suspensions for the next resume', async () => {
    const calls: number[] = [];
    const list = createStep({
      id: 'list',
      inputSchema: z.object({}),
      outputSchema: z.array(z.number()),
      execute: async () => [1, 2, 3],
    });
    const ask = createStep({
      id: 'ask',
      inputSchema: z.number(),
      outputSchema: z.number(),
      execute: async ({ inputData, suspend }) => {
        calls.push(inputData);
        const answered = calls.filter(n => n === inputData).length > 1;
        return answered ? inputData * 10 : await suspend({});
      },
    });
    const workflow = createWorkflow({
      id: 'foreach-resume-without-data',
      inputSchema: z.object({}),
      outputSchema: z.array(z.number()),
    })
      .then(list)
      .foreach(ask, { concurrency: 2 })
      .commit();
    mastra = new Mastra({
      workflows: { [workflow.id]: workflow },
      storage: new MockStore(),
      pubsub: new EventEmitterPubSub(),
      logger: false,
    });
    await mastra.startWorkers();

    const run = await workflow.createRun();
    expect((await run.start({ inputData: {} })).status).toBe('suspended');
    expect(calls.toSorted()).toEqual([1, 2]);

    // The third item only starts now, and its own suspension is not answered by this resume.
    expect((await run.resume({ step: 'ask' })).status).toBe('suspended');
    expect(calls.toSorted()).toEqual([1, 1, 2, 2, 3]);

    const finished = await run.resume({ step: 'ask' });
    expect(finished).toMatchObject({ status: 'success', result: [10, 20, 30] });
    expect(calls.toSorted()).toEqual([1, 1, 2, 2, 3, 3]);
  });
});
