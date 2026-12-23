import { describe, expect, it } from 'vitest';

import { MessageList } from '../message-list';
import type { MastraDBMessage } from '../state/types';

const lookup = { toolCallId: 'call-1', toolName: 'lookup', args: { city: 'Lyon' } };

function answerWith(toolInvocation: Record<string, unknown>): MastraDBMessage {
  return {
    id: 'answer-1',
    role: 'assistant',
    createdAt: new Date('2026-12-01T09:00:00Z'),
    threadId: 'thread',
    resourceId: 'resource',
    content: {
      format: 2,
      parts: [
        { type: 'tool-invocation', toolInvocation },
        { type: 'text', text: 'Sunny.' },
      ],
    },
  } as MastraDBMessage;
}

function partsAfterProcessorReturns(message: MastraDBMessage) {
  const list = new MessageList({ threadId: 'thread', resourceId: 'resource' });
  list.replaceMessagesForProcessor([message], new Set(), () => 'response');
  return list.get.all.db()[0]!.content.parts;
}

describe('MessageList.replaceMessagesForProcessor', () => {
  it.each([
    [{ ...lookup, state: 'result', result: 'sunny' }],
    [{ ...lookup, state: 'output-error', errorText: 'offline' }],
  ])('leaves a resolved tool part without the timestamp it never had (%j)', toolInvocation => {
    const [tool, text] = partsAfterProcessorReturns(answerWith(toolInvocation));

    expect(tool).toMatchObject({ type: 'tool-invocation', toolInvocation });
    expect(tool).not.toHaveProperty('createdAt');
    expect(text!.createdAt).toEqual(expect.any(Number));
  });

  it('keeps the timestamp a tool part already had', () => {
    const message = answerWith({ ...lookup, state: 'result', result: 'sunny' });
    message.content.parts[0]!.createdAt = 1_000;

    expect(partsAfterProcessorReturns(message)[0]!.createdAt).toBe(1_000);
  });

  it('stamps a tool call that is still pending', () => {
    const [tool] = partsAfterProcessorReturns(answerWith({ ...lookup, state: 'call' }));

    expect(tool!.createdAt).toEqual(expect.any(Number));
  });
});
