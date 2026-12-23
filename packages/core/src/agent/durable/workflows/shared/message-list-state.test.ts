import { MockLanguageModelV2 } from '@internal/ai-sdk-v5/test';
import { describe, expect, it } from 'vitest';
import { Mastra } from '../../../../mastra';
import { MockMemory } from '../../../../memory/mock';
import { InMemoryStore } from '../../../../storage';
import { Agent } from '../../../agent';
import { MessageList } from '../../../message-list';
import type { MastraDBMessage } from '../../../message-list';
import {
  createStoredMessageLoader,
  isMemoryMessageRef,
  MemoryMessageRefs,
} from '../../../message-list/memory-message-refs';
import { globalRunRegistry } from '../../run-registry';
import { openMessageListState, readMessageListState, storeMessageListState } from './message-list-state';

describe('readMessageListState', () => {
  it("restores recalled messages through the agent's memory in a process without the run's registry entry", async () => {
    const storage = new InMemoryStore();
    const memory = new MockMemory({ storage });
    await memory.createThread({ threadId: 't', resourceId: 'r' });
    const rows: MastraDBMessage[] = [
      {
        id: 'h1',
        threadId: 't',
        resourceId: 'r',
        role: 'user',
        createdAt: new Date(1000),
        content: { format: 2, parts: [{ type: 'text', text: 'earlier question' }] },
      },
    ];
    await memory.saveMessages({ messages: rows });
    const agent = new Agent({ id: 'agent', name: 'agent', instructions: '', model: new MockLanguageModelV2(), memory });
    const mastra = new Mastra({ agents: { agent }, storage, logger: false });

    const load = createStoredMessageLoader(memory);
    const list = new MessageList({ threadId: 't', resourceId: 'r' });
    list.add((await load(['h1']))!, 'memory');
    list.add('new input', 'input');
    const transcript = list.serialize();
    const refs = new MemoryMessageRefs();
    await refs.verify(transcript, load);
    const stored = refs.dehydrate(transcript);
    expect(stored.messages.filter(isMemoryMessageRef)).toHaveLength(1);

    const runId = 'run-from-another-process';
    expect(globalRunRegistry.get(runId)).toBeUndefined();
    const restored = await readMessageListState(
      {
        getState: async () => ({ messageListState: stored }),
        getInitData: () => ({ runId, agentId: 'agent' }),
        mastra,
      },
      {},
    );
    expect(restored).toEqual(transcript);
  });
});

describe('a transcript whose message metadata holds a function', () => {
  const onDelivered = () => {};
  const transcript = () =>
    new MessageList({ threadId: 't', resourceId: 'r' })
      .add(
        {
          id: 'signal-1',
          threadId: 't',
          resourceId: 'r',
          role: 'user',
          createdAt: new Date(1000),
          content: {
            format: 2,
            parts: [{ type: 'text', text: 'use the updated instructions' }],
            metadata: { signal: { metadata: { task: 'revision', onDelivered }, targets: ['a', onDelivered] } },
          },
        },
        'input',
      )
      .serialize();
  const storedMetadata = { signal: { metadata: { task: 'revision' }, targets: ['a', null] } };

  it('is stored without it, as every store would keep it, and leaves the message itself alone', async () => {
    const before = transcript();
    let state: any = { messageListState: { messages: [] } };
    await storeMessageListState(
      {
        getState: async () => state,
        setState: async next => void (state = next),
        getInitData: () => ({ runId: 'run-1' }),
      },
      before,
    );

    expect(state.messageListState.messages[0].content.metadata).toEqual(storedMetadata);
    expect(before.messages[0]!.content.metadata).toMatchObject({ signal: { metadata: { onDelivered } } });
  });

  it('is stored without it when the loop predicate writes it back', async () => {
    const state: any = { messageListState: { messages: [] } };
    const open = await openMessageListState(
      { getState: async () => state, getInitData: () => ({ runId: 'run-1' }) },
      {},
    );
    open.write(transcript());

    expect(state.messageListState.messages[0].content.metadata).toEqual(storedMetadata);
  });

  it('preserves sparse array indices and leaves non-plain class instances untouched', async () => {
    class CustomPayload {
      label = 'original';
      onDelivered = onDelivered;
      toJSON() {
        return { display: this.label };
      }
    }
    const instance = new CustomPayload();
    const sparse: unknown[] = [];
    sparse[1] = onDelivered;
    sparse[2] = 'tail';

    const before = new MessageList({ threadId: 't', resourceId: 'r' })
      .add(
        {
          id: 'signal-2',
          threadId: 't',
          resourceId: 'r',
          role: 'user',
          createdAt: new Date(1000),
          content: {
            format: 2,
            parts: [{ type: 'text', text: 'check sparse and class metadata' }],
            metadata: { sparse, instance, dropMe: onDelivered },
          },
        },
        'input',
      )
      .serialize();

    let state: any = { messageListState: { messages: [] } };
    await storeMessageListState(
      {
        getState: async () => state,
        setState: async next => void (state = next),
        getInitData: () => ({ runId: 'run-2' }),
      },
      before,
    );

    const savedMetadata = state.messageListState.messages[0].content.metadata;
    expect(savedMetadata.dropMe).toBeUndefined();
    expect(savedMetadata.instance).toBe(instance);
    expect(JSON.stringify(savedMetadata.instance)).toBe('{"display":"original"}');
    expect(savedMetadata.sparse).toHaveLength(3);
    expect(0 in savedMetadata.sparse).toBe(false);
    expect(savedMetadata.sparse[1]).toBeNull();
    expect(savedMetadata.sparse[2]).toBe('tail');
  });
});
