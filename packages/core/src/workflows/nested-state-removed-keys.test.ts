import { describe, expect, it } from 'vitest';
import { z } from 'zod/v4';
import { EventEmitterPubSub } from '../events/event-emitter';
import { Mastra } from '../mastra';
import { MockStore } from '../storage/mock';
import { createWorkflow } from './create';
import { createStep as createEventedStep, createWorkflow as createEventedWorkflow } from './evented';
import { createStep } from './workflow';
import type { AnyWorkflow } from './workflow';

type Engine = 'default' | 'evented';
type Version = 1 | 2;

const any = z.any();

/** Steps and workflows of one engine, with state typed loosely: the cases remove keys of any schema. */
function factories(engine: Engine, storageVersion: Version) {
  const makeStep = (engine === 'default' ? createStep : createEventedStep) as (params: any) => any;
  const makeWorkflow = (engine === 'default' ? createWorkflow : createEventedWorkflow) as (params: any) => any;
  return {
    step: (id: string, execute: (args: any) => Promise<unknown>) =>
      makeStep({ id, inputSchema: any, outputSchema: any, resumeSchema: any, execute }),
    workflow: (id: string, extra: Record<string, unknown> = {}) =>
      makeWorkflow({ id, inputSchema: any, outputSchema: any, options: { storageVersion }, ...extra }),
  };
}

async function hosted<T>(engine: Engine, outer: AnyWorkflow, storage: MockStore, drive: () => Promise<T>): Promise<T> {
  const mastra = new Mastra({
    logger: false,
    storage,
    pubsub: new EventEmitterPubSub(),
    workflows: { outer },
  });
  if (engine === 'evented') await mastra.startWorkers();
  try {
    return await drive();
  } finally {
    if (engine === 'evented') await mastra.stopWorkers();
  }
}

const withState = { outputOptions: { includeState: true } };

describe.each([
  ['default', 1],
  ['default', 2],
  ['evented', 1],
  ['evented', 2],
] as [Engine, Version][])('state keys a nested run removes (%s engine, storage v%i)', (engine, storageVersion) => {
  const { step, workflow } = factories(engine, storageVersion);
  const removeDraft = (id = 'remove') =>
    step(id, async ({ updateState }) => {
      await updateState({ draft: undefined });
      return {};
    });

  it("removes them from its parent's state", async () => {
    const outer = workflow('outer')
      .then(workflow('inner').then(removeDraft()).commit())
      .then(step('read', async ({ getState }) => ({ ...(await getState()) })))
      .commit();

    const result = await hosted(engine, outer, new MockStore(), async () =>
      (await outer.createRun()).start({ inputData: {}, initialState: { draft: 'd', kept: 1 }, ...withState }),
    );

    expect(result.status).toBe('success');
    // toStrictEqual fails on a `draft: undefined` left behind instead of removed.
    expect(result.result).toStrictEqual({ kept: 1 });
    expect(result.state).toStrictEqual({ kept: 1 });
  });

  it('removes them again after the nested run was resumed', async () => {
    const inner = workflow('inner')
      .then(removeDraft('before'))
      .then(
        step('wait', async ({ resumeData, suspend, updateState }) => {
          if (!resumeData) {
            await updateState({ parked: true });
            return suspend({});
          }
          await updateState({ parked: undefined });
          return {};
        }),
      )
      .commit();
    const outer = workflow('outer').then(inner).commit();

    const { parked, result } = await hosted(engine, outer, new MockStore(), async () => {
      const run = await outer.createRun();
      const parked = await run.start({ inputData: {}, initialState: { draft: 'd', kept: 1 }, ...withState });
      return {
        parked,
        result: await run.resume({ step: ['inner', 'wait'], resumeData: { ok: true }, ...withState }),
      };
    });

    expect(parked.status).toBe('suspended');
    expect(parked.state).toStrictEqual({ kept: 1, parked: true });
    expect(result.status).toBe('success');
    expect(result.state).toStrictEqual({ kept: 1 });
  });

  it("keeps the parent's keys the nested stateSchema doesn't have", async () => {
    const inner = workflow('inner', { stateSchema: z.object({ draft: z.string().optional() }) })
      .then(removeDraft())
      .commit();
    const outer = workflow('outer').then(inner).commit();

    const result = await hosted(engine, outer, new MockStore(), async () =>
      (await outer.createRun()).start({ inputData: {}, initialState: { draft: 'd', kept: 1 }, ...withState }),
    );

    expect(result.status).toBe('success');
    expect(result.state).toStrictEqual({ kept: 1 });
  });
});

describe.each([1, 2] as const)('state keys a nested run removes (default engine, storage v%i)', storageVersion => {
  const { step, workflow } = factories('default', storageVersion);

  it('removes the key each foreach iteration removed', async () => {
    const inner = workflow('inner')
      .then(
        step('remove', async ({ inputData, updateState }) => {
          await updateState({ [inputData.key]: undefined });
          return {};
        }),
      )
      .commit();
    const outer = workflow('outer').foreach(inner).commit();

    const result = await hosted('default', outer, new MockStore(), async () =>
      (await outer.createRun()).start({
        inputData: [{ key: 'a' }, { key: 'b' }],
        initialState: { a: 1, b: 2, kept: 3 },
        ...withState,
      }),
    );

    expect(result.status).toBe('success');
    expect(result.state).toStrictEqual({ kept: 3 });
  });

  // The process dies after the resumed nested run finished, before its parent recorded that. The
  // restarted parent takes the state from the stored nested run instead of running it again.
  it('removes them when a restarted parent reads the finished nested run', async () => {
    const ran: string[] = [];
    const build = () => {
      const inner = workflow('inner', {
        stateSchema: z.object({ draft: z.string().optional(), seen: z.number().optional() }),
      })
        .then(
          step('wait', async ({ resumeData, suspend, updateState }) => {
            if (!resumeData) return suspend({});
            ran.push('wait');
            await updateState({ draft: undefined, seen: 1 });
            return {};
          }),
        )
        .commit();
      return workflow('outer').then(inner).commit();
    };
    const storage = new MockStore();
    const dying = build();
    new Mastra({ logger: false, storage, workflows: { outer: dying } });
    const run = await dying.createRun({ runId: 'run-1' });
    const parked = await run.start({ inputData: {}, initialState: { draft: 'd', kept: 1 }, ...withState });
    expect(parked.status).toBe('suspended');

    const dead = dieOnceNestedRunFinished(storage);
    void run.resume({ step: ['inner', 'wait'], resumeData: { ok: true } });
    await dead;

    const outer = build();
    new Mastra({ logger: false, storage, workflows: { outer } });
    const result = await (await outer.createRun({ runId: 'run-1' })).restart(withState);

    expect(ran).toEqual(['wait']);
    expect(result.status).toBe('success');
    expect(result.state).toStrictEqual({ kept: 1, seen: 1 });
  });
});

/** Writes of `outer` after `inner`'s success write never finish, as if the process died there. */
async function dieOnceNestedRunFinished(storage: MockStore) {
  const store = storage.stores.workflows! as unknown as Record<string, (args: any) => Promise<unknown>>;
  let finished = false;
  let died!: () => void;
  const dead = new Promise<void>(resolve => (died = resolve));
  const originals = new Map<string, (args: any) => Promise<unknown>>();
  for (const method of [
    'persistWorkflowSnapshot',
    'persistWorkflowStepUpdate',
    'writeWorkflowRunCheckpoint',
    'appendWorkflowRunEntries',
  ]) {
    const original = store[method]!;
    originals.set(method, original);
    store[method] = async args => {
      if (finished && args.workflowName === 'outer') {
        died();
        return new Promise(() => {});
      }
      // v1 stores the snapshot object itself; copy it so later in-place edits don't show up stored.
      const written = await original.call(
        store,
        args.snapshot ? { ...args, snapshot: structuredClone(args.snapshot) } : args,
      );
      if (args.workflowName === 'inner' && (args.snapshot ?? args.header)?.status === 'success') finished = true;
      return written;
    };
  }
  await dead;
  for (const [method, original] of originals) store[method] = original;
  // The run's claim lapses once its process stops renewing it.
  const workflows = storage.stores.workflows!;
  for (const runId of [...(workflows as any).db.runOwners.keys()]) {
    await workflows.claimRunOwnership({ runId, ownerId: 'lapsed', leaseMs: -1, force: true });
  }
}
