import { describe, expect, it, vi } from 'vitest';

import { MessageList } from '../message-list';
import type { MastraDBMessage } from '../state/types';

function messageWith(metadata: Record<string, unknown>): MastraDBMessage {
  return {
    id: 'input-1',
    role: 'user',
    createdAt: new Date('2026-12-01T09:00:00Z'),
    threadId: 'thread',
    resourceId: 'resource',
    content: { format: 2, parts: [{ type: 'text', text: 'Hello' }], metadata },
  };
}

function listWith(metadata: Record<string, unknown>) {
  const list = new MessageList({ threadId: 'thread', resourceId: 'resource' });
  list.add(messageWith(metadata), 'input');
  return list;
}

describe('MessageList.snapshotUnsavedMessages', () => {
  it.each([[undefined], [{ detached: true }]])('keeps a callback in message metadata by reference (%j)', options => {
    const onDelivered = vi.fn();
    const list = listWith({ signal: { onDelivered, attempts: [1, 2] } });

    const { messages } = list.snapshotUnsavedMessages(options);

    expect(messages).toHaveLength(1);
    expect(messages[0]!.content.metadata).toMatchObject({ signal: { onDelivered, attempts: [1, 2] } });
  });

  it('commits a saved message that holds a callback', () => {
    const list = listWith({ signal: { onDelivered: () => {} } });

    list.snapshotUnsavedMessages().commit();

    expect(list.snapshotUnsavedMessages().messages).toEqual([]);
  });

  it('keeps a message that changed after the snapshot, whichever nested value changed', () => {
    const signal = { onDelivered: () => {}, status: { delivered: false } };
    const list = listWith({ signal });
    const saved = list.snapshotUnsavedMessages();
    const current = list.get.all.db()[0]!.content.metadata!.signal as typeof signal;

    current.status.delivered = true;
    saved.commit();

    const retry = list.snapshotUnsavedMessages();
    expect(retry.messages.map(message => message.id)).toEqual(['input-1']);
    expect(retry.messages[0]!.content.metadata).toMatchObject({ signal: { status: { delivered: true } } });
  });

  it('detaches the captured message from later changes to the live one', () => {
    const list = listWith({ signal: { onDelivered: () => {}, status: { delivered: false } } });
    const { messages } = list.snapshotUnsavedMessages({ detached: true });
    const current = list.get.all.db()[0]!.content.metadata!.signal as { status: { delivered: boolean } };

    current.status.delivered = true;

    expect(messages[0]!.content.metadata).toMatchObject({ signal: { status: { delivered: false } } });
  });
});
