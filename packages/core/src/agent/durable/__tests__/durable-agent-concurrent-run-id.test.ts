/**
 * A run ID is reserved while its run is being prepared, before any registry entry or stored row exists.
 * The reservation covers every Mastra instance that shares the workflow store the row will live in, so two
 * instances (replicas in one process, or two apps over one database) cannot start the same run at once.
 * Instances on separate stores stay independent, as `run-id-reuse-isolation.test.ts` pins for finished runs.
 */
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { afterEach, describe, expect, it } from 'vitest';
import { EventEmitterPubSub } from '../../../events/event-emitter';
import { Mastra } from '../../../mastra';
import { InMemoryStore } from '../../../storage';
import type { ChunkType } from '../../../stream/types';
import { Agent } from '../../agent';
import type { AgentConfig } from '../../types';
import { createDurableAgent } from '../create-durable-agent';
import { createEventedAgent } from '../create-evented-agent';
import { globalRunRegistry, markResumeInFlight } from '../run-registry';

const pubsubs: EventEmitterPubSub[] = [];

afterEach(async () => {
  globalRunRegistry.clear();
  await Promise.allSettled(pubsubs.splice(0).map(pubsub => pubsub.close()));
});

function textModel(text: string) {
  return new MockLanguageModelV2({
    doStream: async () => ({
      stream: convertArrayToReadableStream([
        { type: 'stream-start', warnings: [] },
        { type: 'text-start', id: 't' },
        { type: 'text-delta', id: 't', delta: text },
        { type: 'text-end', id: 't' },
        { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 } },
      ]),
      rawCall: { rawPrompt: null, rawSettings: {} },
    }),
  });
}

describe.each([
  ['durable', createDurableAgent],
  ['evented', createEventedAgent],
] as const)('%s runs started at once with one run ID', (_engine, createAgent) => {
  function buildAgent(answer: string, instructions: AgentConfig['instructions'] = 'Answer.') {
    const model = textModel(answer);
    const pubsub = new EventEmitterPubSub();
    pubsubs.push(pubsub);
    const agent = createAgent({
      agent: new Agent({ id: 'answerer', name: 'answerer', instructions, model }),
      pubsub,
    });
    return { agent, model };
  }

  function buildInstance(storage: InMemoryStore, answer: string) {
    const built = buildAgent(answer);
    new Mastra({ agents: { answerer: built.agent }, storage, logger: false });
    return built;
  }

  async function answerOf(result: { fullStream: AsyncIterable<ChunkType>; cleanup: () => void }) {
    const text: string[] = [];
    for await (const chunk of result.fullStream) if (chunk.type === 'text-delta') text.push(chunk.payload.text);
    result.cleanup();
    return text.join('');
  }

  it('accepts one start when the instances share a workflow store', async () => {
    const storage = new InMemoryStore();
    const first = buildInstance(storage, 'first');
    const second = buildInstance(storage, 'second');

    const starts = await Promise.allSettled([
      first.agent.stream('go', { runId: 'shared-run' }),
      second.agent.stream('go', { runId: 'shared-run' }),
    ]);

    const accepted = starts.flatMap(start => (start.status === 'fulfilled' ? [start.value] : []));
    const refused = starts.flatMap(start => (start.status === 'rejected' ? [start.reason] : []));
    expect(refused).toEqual([expect.objectContaining({ id: 'DURABLE_AGENT_RUN_ID_CONFLICT' })]);
    expect(accepted).toHaveLength(1);
    expect(['first', 'second']).toContain(await answerOf(accepted[0]!));
    // The refused start never reached its model.
    expect(first.model.doStreamCalls.length + second.model.doStreamCalls.length).toBe(1);
  });

  it('accepts both starts when each instance has its own store', async () => {
    const first = buildInstance(new InMemoryStore(), 'first');
    const second = buildInstance(new InMemoryStore(), 'second');

    const [fromFirst, fromSecond] = await Promise.all([
      first.agent.stream('go', { runId: 'separate-run' }),
      second.agent.stream('go', { runId: 'separate-run' }),
    ]);

    expect(await Promise.all([answerOf(fromFirst), answerOf(fromSecond)])).toEqual(['first', 'second']);
  });

  it('frees the run ID when the agent moves to another instance during a start that fails', async () => {
    const storage = new InMemoryStore();
    let starting = false;
    const moving = buildAgent('moving', () => {
      if (!starting) return 'Answer.';
      new Mastra({ agents: { answerer: moving.agent }, storage: new InMemoryStore(), logger: false });
      throw new Error('instructions unavailable');
    });
    const staying = buildAgent('staying');
    new Mastra({ agents: { answerer: moving.agent, staying: staying.agent }, storage, logger: false });

    starting = true;
    await expect(moving.agent.stream('go', { runId: 'moved-run' })).rejects.toThrow('instructions unavailable');

    expect(await answerOf(await staying.agent.stream('go', { runId: 'moved-run' }))).toBe('staying');
  });

  it('cleans up one prepared same-ID run on a separate store without stranding its global entry or affecting the other', async () => {
    const firstStorage = new InMemoryStore();
    const secondStorage = new InMemoryStore();
    const firstMastra = new Mastra({ agents: {}, storage: firstStorage, logger: false });
    const secondMastra = new Mastra({ agents: {}, storage: secondStorage, logger: false });
    const first = buildAgent('first');
    const second = buildAgent('second');
    firstMastra.addAgent(first.agent, 'answerer');
    secondMastra.addAgent(second.agent, 'answerer');

    const preparedFirst = await first.agent.prepare('go', { runId: 'cleanup-shared-id' });
    const preparedSecond = await second.agent.prepare('go', { runId: 'cleanup-shared-id' });

    expect(globalRunRegistry.get('cleanup-shared-id', firstMastra)).toBeDefined();
    expect(globalRunRegistry.get('cleanup-shared-id', secondMastra)).toBeDefined();

    preparedFirst.cleanup();
    expect(globalRunRegistry.get('cleanup-shared-id', firstMastra)).toBeUndefined();
    expect(globalRunRegistry.get('cleanup-shared-id', secondMastra)).toBeDefined();

    // The released ID on the first instance can be prepared again immediately without DURABLE_AGENT_RUN_ID_CONFLICT.
    const preparedFirstAgain = await first.agent.prepare('go again', { runId: 'cleanup-shared-id' });
    expect(globalRunRegistry.get('cleanup-shared-id', firstMastra)).toBeDefined();
    preparedFirstAgain.cleanup();
    preparedSecond.cleanup();
  });

  it('scopes in-flight resume markers by workflow store so separate-store same-ID runs do not block each other', () => {
    const sharedStorage = new InMemoryStore();
    const otherStorage = new InMemoryStore();
    const mastraA1 = new Mastra({ agents: {}, storage: sharedStorage, logger: false });
    const mastraA2 = new Mastra({ agents: {}, storage: sharedStorage, logger: false });
    const mastraB = new Mastra({ agents: {}, storage: otherStorage, logger: false });

    const releaseA1 = markResumeInFlight('same-run', 'call-1', mastraA1);
    expect(releaseA1).toBeTypeOf('function');
    // Same store must still reject concurrent duplicate resumes.
    expect(markResumeInFlight('same-run', 'call-1', mastraA2)).toBeUndefined();
    // Separate store must stay independent.
    const releaseB = markResumeInFlight('same-run', 'call-1', mastraB);
    expect(releaseB).toBeTypeOf('function');

    releaseA1?.();
    releaseB?.();
  });
});
