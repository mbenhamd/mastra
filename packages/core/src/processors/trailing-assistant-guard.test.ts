import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod/v4';

import { AGENT_RESPONSE_RECOVERY_STEP } from '../agent/merge-execution-options';
import { MessageList } from '../agent/message-list';
import type { MastraDBMessage } from '../agent/message-list';
import { noopLogger } from '../logger';
import { PrepareStepProcessor } from './processors/prepare-step';
import { ProcessorRunner } from './runner';
import {
  guardResponseRecoveryFeedback,
  removeTrailingAssistantGuardContinuations,
  TrailingAssistantGuard,
} from './trailing-assistant-guard';
import type { ProcessInputStepArgs } from './index';

const createMessage = (role: 'user' | 'assistant', text: string): MastraDBMessage => ({
  id: `${role}-${text}`,
  role,
  content: {
    format: 2,
    parts: [{ type: 'text', text }],
  },
  createdAt: new Date(),
  threadId: 'test-thread',
});

const makeArgs = (
  overrides: Pick<Partial<ProcessInputStepArgs>, 'messages' | 'structuredOutput' | 'model' | 'messageList'> = {},
): ProcessInputStepArgs =>
  ({
    messages: overrides.messages ?? [createMessage('assistant', 'draft response')],
    messageList: overrides.messageList,
    structuredOutput:
      'structuredOutput' in overrides ? overrides.structuredOutput : { schema: z.object({ answer: z.string() }) },
    model: overrides.model ?? { provider: 'anthropic.messages', modelId: 'claude-opus-4-6' },
  }) as ProcessInputStepArgs;

const gemini3 = { provider: 'google.generative-ai', modelId: 'gemini-3.5-flash-lite' } as ProcessInputStepArgs['model'];
const gemini2 = { provider: 'google.generative-ai', modelId: 'gemini-2.5-flash' } as ProcessInputStepArgs['model'];

describe('TrailingAssistantGuard', () => {
  it('has the expected id and name', () => {
    const guard = new TrailingAssistantGuard();

    expect(guard.id).toBe('trailing-assistant-guard');
    expect(guard.name).toBe('Trailing Assistant Guard');
  });

  it('appliesTo reports which final models the guard can act on', () => {
    const guard = new TrailingAssistantGuard();

    expect(guard.appliesTo({ provider: 'google', modelId: 'gemini-3.5-flash-lite' })).toBe(true);
    expect(guard.appliesTo({ provider: 'anthropic.messages', modelId: 'claude-sonnet-4-6' })).toBe(true);
    expect(guard.appliesTo({ provider: 'google', modelId: 'gemini-2.5-flash' })).toBe(false);
    expect(guard.appliesTo({ provider: 'openai.chat', modelId: 'gpt-5' })).toBe(false);
    expect(guard.appliesTo(undefined)).toBe(false);
  });

  it('appends a user continuation message when native structured output follows an assistant message', () => {
    const guard = new TrailingAssistantGuard();
    const messages = [createMessage('user', 'question'), createMessage('assistant', 'draft response')];

    const result = guard.processInputStep(makeArgs({ messages }));

    expect(result?.messages).toHaveLength(3);
    expect(result?.messages?.slice(0, 2)).toEqual(messages);
    expect(result?.messages?.[2]).toMatchObject({
      role: 'user',
      content: {
        format: 2,
        parts: [{ type: 'text', text: 'Generate the structured response.' }],
      },
    });
    expect(result?.messages?.[2]?.id).toEqual(expect.any(String));
    expect(result?.messages?.[2]?.createdAt).toBeInstanceOf(Date);
  });

  it('timestamps the appended message strictly after a trailing assistant message dated in the future', () => {
    const guard = new TrailingAssistantGuard();
    // MessageList nudges createdAt forward to keep insertion order, so the trailing
    // assistant message can sit ahead of wall-clock time. The guard must still sort after it.
    const assistant = createMessage('assistant', 'draft response');
    assistant.createdAt = new Date(Date.now() + 5_000);

    const result = guard.processInputStep(makeArgs({ messages: [assistant] }));

    const appended = result?.messages?.at(-1);
    expect(appended?.role).toBe('user');
    expect(appended!.createdAt.getTime()).toBeGreaterThan(assistant.createdAt.getTime());
  });

  it('does not append a message when structured output has no schema', () => {
    const guard = new TrailingAssistantGuard();

    const result = guard.processInputStep(
      makeArgs({ structuredOutput: {} as ProcessInputStepArgs['structuredOutput'] }),
    );

    expect(result).toBeUndefined();
  });

  it('does not append a message when structured output uses a separate model', () => {
    const guard = new TrailingAssistantGuard();

    const result = guard.processInputStep(
      makeArgs({
        structuredOutput: {
          schema: z.object({ answer: z.string() }),
          model: 'anthropic/claude-opus-4-6',
        },
      }),
    );

    expect(result).toBeUndefined();
  });

  it('does not append a message when JSON prompt injection is enabled', () => {
    const guard = new TrailingAssistantGuard();

    const result = guard.processInputStep(
      makeArgs({
        structuredOutput: {
          schema: z.object({ answer: z.string() }),
          jsonPromptInjection: true,
        },
      }),
    );

    expect(result).toBeUndefined();
  });

  it('appends a generic continuation for Gemini 3+ even without structured output', () => {
    const guard = new TrailingAssistantGuard();
    const messages = [createMessage('user', 'question'), createMessage('assistant', 'draft response')];

    const result = guard.processInputStep(makeArgs({ messages, structuredOutput: undefined, model: gemini3 }));

    expect(result?.messages).toHaveLength(3);
    expect(result?.messages?.[2]).toMatchObject({
      role: 'user',
      content: { format: 2, parts: [{ type: 'text', text: 'Continue.' }] },
    });
  });

  it('still uses the structured-output continuation text for Gemini 3+ under native structured output', () => {
    const guard = new TrailingAssistantGuard();

    const result = guard.processInputStep(makeArgs({ model: gemini3 }));

    expect(result?.messages?.at(-1)).toMatchObject({
      role: 'user',
      content: { format: 2, parts: [{ type: 'text', text: 'Generate the structured response.' }] },
    });
  });

  it('appends a generic continuation for Gemini 3+ when structured output uses a separate model', () => {
    const guard = new TrailingAssistantGuard();

    const result = guard.processInputStep(
      makeArgs({
        model: gemini3,
        structuredOutput: { schema: z.object({ answer: z.string() }), model: 'anthropic/claude-opus-4-6' },
      }),
    );

    expect(result?.messages?.at(-1)).toMatchObject({
      role: 'user',
      content: { format: 2, parts: [{ type: 'text', text: 'Continue.' }] },
    });
  });

  it('does not touch a trailing assistant message for providers that accept it, even under native structured output', () => {
    const guard = new TrailingAssistantGuard();

    const result = guard.processInputStep(
      makeArgs({ model: { provider: 'openai.chat', modelId: 'gpt-5' } as ProcessInputStepArgs['model'] }),
    );

    expect(result).toBeUndefined();
  });

  it('does not touch a trailing assistant message for Gemini 2.x without structured output', () => {
    const guard = new TrailingAssistantGuard();

    const result = guard.processInputStep(makeArgs({ structuredOutput: undefined, model: gemini2 }));

    expect(result).toBeUndefined();
  });

  it('does not touch a trailing assistant message for Anthropic without structured output (valid prefill)', () => {
    const guard = new TrailingAssistantGuard();

    const result = guard.processInputStep(makeArgs({ structuredOutput: undefined }));

    expect(result).toBeUndefined();
  });

  describe('trailing assistant message that ends on a tool result', () => {
    const toolInvocation = (state: 'result' | 'output-error' | 'call' | 'partial-call') =>
      ({
        type: 'tool-invocation',
        toolInvocation: {
          state,
          toolCallId: 'call-1',
          toolName: 'get-weather',
          args: { location: 'SF' },
          ...(state === 'result' ? { result: { temperature: 72 } } : {}),
          ...(state === 'output-error' ? { errorText: 'boom' } : {}),
        },
      }) as unknown as MastraDBMessage['content']['parts'][number];

    const assistantWith = (...parts: MastraDBMessage['content']['parts']): MastraDBMessage => ({
      ...createMessage('assistant', 'tool-turn'),
      content: { format: 2, parts },
    });

    it.each([
      ['Gemini 3+ without structured output', { structuredOutput: undefined, model: gemini3 }],
      ['Gemini 3+ under native structured output', { model: gemini3 }],
      ['Anthropic under native structured output', {}],
    ] as const)(
      'does not append after a settled tool result for %s (prompt already ends on a tool turn)',
      (_, args) => {
        const guard = new TrailingAssistantGuard();
        const messages = [createMessage('user', 'question'), assistantWith(toolInvocation('result'))];

        expect(guard.processInputStep(makeArgs({ ...args, messages }))).toBeUndefined();
      },
    );

    it('does not append after a tool error result', () => {
      const guard = new TrailingAssistantGuard();
      const messages = [createMessage('user', 'question'), assistantWith(toolInvocation('output-error'))];

      expect(
        guard.processInputStep(makeArgs({ messages, structuredOutput: undefined, model: gemini3 })),
      ).toBeUndefined();
    });

    it('ignores trailing step-start markers when locating the last content part', () => {
      const guard = new TrailingAssistantGuard();
      // Shape produced by the agentic loop between steps: results followed by a step-start marker.
      const messages = [
        createMessage('user', 'question'),
        assistantWith(toolInvocation('result'), toolInvocation('result'), {
          type: 'step-start',
        } as MastraDBMessage['content']['parts'][number]),
      ];

      expect(
        guard.processInputStep(makeArgs({ messages, structuredOutput: undefined, model: gemini3 })),
      ).toBeUndefined();
    });

    it('still appends when the assistant produced text after the tool result', () => {
      const guard = new TrailingAssistantGuard();
      const messages = [
        createMessage('user', 'question'),
        assistantWith(toolInvocation('result'), { type: 'text', text: 'It is sunny.' }),
      ];

      const result = guard.processInputStep(makeArgs({ messages, structuredOutput: undefined, model: gemini3 }));

      expect(result?.messages?.at(-1)).toMatchObject({ role: 'user' });
    });

    describe('still-pending tool call (no result yet)', () => {
      // Default MessageList behaviour drops unpaired calls from the prompt, so what precedes
      // the call decides whether the prompt ends on a model turn.
      it('appends when text precedes the pending call, because the call is dropped and the text remains', () => {
        const guard = new TrailingAssistantGuard();
        const messages = [
          createMessage('user', 'question'),
          assistantWith({ type: 'text', text: 'Let me check.' }, toolInvocation('call')),
        ];

        const result = guard.processInputStep(makeArgs({ messages, structuredOutput: undefined, model: gemini3 }));

        expect(result?.messages?.at(-1)).toMatchObject({ role: 'user' });
      });

      it('does not append when the pending call is the only content, because the whole message is dropped', () => {
        const guard = new TrailingAssistantGuard();
        const messages = [createMessage('user', 'question'), assistantWith(toolInvocation('call'))];

        expect(
          guard.processInputStep(makeArgs({ messages, structuredOutput: undefined, model: gemini3 })),
        ).toBeUndefined();
      });

      it('does not append when the list keeps incomplete calls, because they are paired with a placeholder result', () => {
        const guard = new TrailingAssistantGuard();
        const messages = [
          createMessage('user', 'question'),
          assistantWith({ type: 'text', text: 'Let me check.' }, toolInvocation('call')),
        ];
        const messageList = { dropsIncompleteToolCalls: false } as ProcessInputStepArgs['messageList'];

        expect(
          guard.processInputStep(makeArgs({ messages, structuredOutput: undefined, model: gemini3, messageList })),
        ).toBeUndefined();
      });
    });
  });

  it('adds the continuation to the message list as context so it is never persisted', () => {
    const guard = new TrailingAssistantGuard();
    const messageList = new MessageList({ threadId: 'test-thread' });
    messageList.add(createMessage('user', 'question'), 'input');
    messageList.add(createMessage('assistant', 'draft'), 'input');

    const result = guard.processInputStep(
      makeArgs({ messages: messageList.get.all.db(), messageList, structuredOutput: undefined, model: gemini3 }),
    );

    expect(result).toEqual({ messageList });
    expect(messageList.get.all.db().at(-1)).toMatchObject({
      role: 'user',
      content: { parts: [{ type: 'text', text: 'Continue.' }] },
    });
    expect(messageList.drainUnsavedMessages().map(message => message.content.parts)).toMatchObject([
      [{ type: 'text', text: 'question' }],
      [{ type: 'text', text: 'draft' }],
    ]);
  });

  it('does not append a message when the last message is not from the assistant', () => {
    const guard = new TrailingAssistantGuard();

    const result = guard.processInputStep(makeArgs({ messages: [createMessage('user', 'question')] }));

    expect(result).toBeUndefined();
  });

  it('does not append a message when there are no messages', () => {
    const guard = new TrailingAssistantGuard();

    const result = guard.processInputStep(makeArgs({ messages: [] }));

    expect(result).toBeUndefined();
  });
});

describe('Response recovery after tool work', () => {
  const note = 'Report the result of the completed action.';
  async function prepare(
    tail: MastraDBMessage,
    {
      recover = true,
      filterIncompleteToolCalls = true,
      sameRecord = false,
      blankAfter = false,
      beforeFeedback = false,
      model = gemini2,
      structuredOutput = undefined as ProcessInputStepArgs['structuredOutput'],
    } = {},
  ) {
    const messageList = new MessageList({ threadId: 'test-thread', filterIncompleteToolCalls });
    messageList.add(createMessage('user', 'Apply the change.'), 'input');
    if (beforeFeedback && !sameRecord) messageList.add(tail, 'response', { merge: false });
    const feedback = createMessage('assistant', note);
    feedback.content.metadata = { iterationFeedback: true, completionResult: { suppressFeedback: true } };
    messageList.add(feedback, 'response', { merge: false });
    const runner = new ProcessorRunner({
      agentName: 'reporter',
      logger: noopLogger,
      inputProcessors: [
        {
          id: 'step-context',
          processInputStep({ messageList, messages }) {
            if (sameRecord) {
              const note = messages.find(message => message.id === feedback.id)!;
              note.content.metadata = { ...note.content.metadata, ...tail.content.metadata };
              if (beforeFeedback) note.content.parts.unshift(...tail.content.parts);
              else note.content.parts.push(...tail.content.parts);
              if (blankAfter) {
                messageList.add(createMessage('user', ' '), 'context', { merge: false });
              }
              return { messageList };
            }
            if (!beforeFeedback)
              messageList.add({ ...tail, createdAt: new Date(Date.now() + 5000) }, 'context', { merge: false });
          },
        },
        new PrepareStepProcessor({
          prepareStep: () => (recover ? { activeTools: [], [AGENT_RESPONSE_RECOVERY_STEP]: true } : undefined),
        }),
      ],
    });
    await runner.runProcessInputStep({ messageList, stepNumber: 2, steps: [], model, structuredOutput });
    return messageList;
  }

  const abandonedCall = () => {
    const pending = createMessage('assistant', 'abandoned call');
    pending.content.parts = [
      {
        type: 'tool-invocation',
        toolInvocation: { state: 'call', toolCallId: 'call-1', toolName: 'applyChange', args: {} },
      },
    ];
    return pending;
  };

  // PF-12172: a processor can append a progress record after the recovery note.
  // The provider never receives that record, so the note would be assistant prefill.
  it.each(['aiV5', 'aiV6', 'aiV7'] as const)(
    'keeps recovery instructions out of %s prefill when context disappears',
    async version => {
      const marker = createMessage('assistant', 'boundary');
      marker.content.parts = [{ type: 'step-start' }];
      const progress = createMessage('assistant', 'progress');
      progress.content.parts = [{ type: 'data-progress', data: { step: 2 } }];
      const copiedMarker = {
        ...marker,
        content: { ...marker.content, metadata: { completionResult: { suppressFeedback: true } } },
      };
      for (const tail of [marker, copiedMarker, progress, abandonedCall(), createMessage('user', ' ')]) {
        const list = await prepare(tail);
        const prompt = await list.get.all[version].llmPrompt();
        expect(prompt.slice(-2), tail.id).toMatchObject([
          { role: 'assistant', content: [{ type: 'text', text: note }] },
          { role: 'user', content: [{ type: 'text', text: 'Continue.' }] },
        ]);
        expect(list.drainUnsavedMessages().flatMap(message => message.content.parts)).not.toContainEqual(
          expect.objectContaining({ type: 'text', text: 'Continue.' }),
        );
      }
    },
  );

  it.each([false, true])('guards a provider result only if dropped (same record %s)', async sameRecord => {
    for (const provider of ['openai.responses', 'google.generative-ai']) {
      const result = createMessage('assistant', 'search result');
      result.content.metadata = { provider };
      result.content.parts = [
        {
          type: 'tool-invocation',
          providerExecuted: true,
          toolInvocation: {
            state: 'result',
            toolCallId: 'search-1',
            toolName: 'web_search',
            args: {},
            result: { hits: 3 },
          },
        },
      ];
      const list = await prepare(result, { sameRecord });
      const prompt = await list.get.all.aiV5.llmPrompt({ targetProvider: 'google.generative-ai' });
      if (provider === 'google.generative-ai') {
        expect(prompt.at(-1)?.content).toEqual(
          expect.arrayContaining([expect.objectContaining({ type: 'tool-result', toolCallId: 'search-1' })]),
        );
      } else {
        expect(prompt.slice(-2)).toMatchObject([
          { role: 'assistant', content: [{ type: 'text', text: note }] },
          { role: 'user', content: [{ type: 'text', text: 'Continue.' }] },
        ]);
      }
    }
  });

  const deferredCall = () => {
    const pending = abandonedCall();
    pending.content.metadata = { provider: 'google.generative-ai' };
    pending.content.parts = [
      {
        type: 'tool-invocation',
        providerExecuted: true,
        toolInvocation: { state: 'call', toolCallId: 'search-1', toolName: 'web_search', args: { query: 'evidence' } },
      },
    ];
    return pending;
  };

  it.each([true, false])(
    'does not revive an orphan in a preceding record (filterIncompleteToolCalls %s)',
    async filterIncompleteToolCalls => {
      // Only a call on the last surviving assistant record can be deferred.
      const options = { beforeFeedback: true, filterIncompleteToolCalls };
      const target = { targetProvider: 'google.generative-ai' };
      const before = await prepare(deferredCall(), { ...options, recover: false });
      const list = await prepare(deferredCall(), options);
      for (const version of ['aiV5', 'aiV6', 'aiV7'] as const) {
        const previous = await before.get.all[version].llmPrompt(target);
        const expected = [
          { role: 'user', content: [{ type: 'text', text: 'Apply the change.' }] },
          { role: 'assistant', content: [{ type: 'text', text: note }] },
        ];
        expect(previous).toMatchObject(expected);
        expect(await list.get.all[version].llmPrompt(target)).toMatchObject([
          ...expected,
          { role: 'user', content: [{ type: 'text', text: 'Continue.' }] },
        ]);
      }
    },
  );

  it.each([true, false])(
    'keeps a live provider call before recovery text (filterIncompleteToolCalls %s)',
    async filterIncompleteToolCalls => {
      const options = { sameRecord: true, beforeFeedback: true, filterIncompleteToolCalls };
      const target = { targetProvider: 'google.generative-ai' };
      const before = await prepare(deferredCall(), { ...options, recover: false });
      const previous = await before.get.all.aiV5.llmPrompt(target);
      const expectedCall = {
        role: 'assistant',
        content: [
          {
            type: 'tool-call',
            toolName: 'web_search',
            toolCallId: 'search-1',
            input: { query: 'evidence' },
            providerExecuted: true,
          },
        ],
      };
      expect(previous.slice(-2)).toMatchObject([
        expectedCall,
        { role: 'assistant', content: [{ type: 'text', text: note }] },
      ]);

      const list = await prepare(deferredCall(), options);
      for (const version of ['aiV5', 'aiV6', 'aiV7'] as const) {
        const prompt = await list.get.all[version].llmPrompt(target);
        expect(prompt).toMatchObject([
          { role: 'user', content: [{ type: 'text', text: 'Apply the change.' }] },
          expectedCall,
          { role: 'assistant', content: [{ type: 'text', text: note }] },
          { role: 'user', content: [{ type: 'text', text: 'Continue.' }] },
        ]);
      }
      const ids = before.get.all.db().map(message => message.id);
      expect(list.drainUnsavedMessages().map(message => message.id)).toEqual(ids);
      removeTrailingAssistantGuardContinuations(list);
      expect(list.get.all.db().map(message => message.id)).toEqual(ids);
      expect((await list.get.all.aiV5.llmPrompt(target)).slice(-2)).toMatchObject([
        expectedCall,
        { role: 'assistant', content: [{ type: 'text', text: note }] },
      ]);
    },
  );

  it.each([
    { provider: 'google.generative-ai', model: gemini3, structuredOutput: undefined, text: 'Continue.' },
    {
      provider: 'anthropic.messages',
      model: makeArgs().model,
      structuredOutput: makeArgs().structuredOutput,
      text: 'Generate the structured response.',
    },
  ])(
    'retains the deferred call exactly once when $provider has already appended a continuation',
    async ({ provider, model, structuredOutput, text }) => {
      const pending = deferredCall();
      pending.content.metadata = { provider };
      const list = await prepare(pending, { sameRecord: true, beforeFeedback: true, model, structuredOutput });
      // The guard is retried on the same list if building the prompt fails.
      guardResponseRecoveryFeedback(list, model);
      for (const version of ['aiV5', 'aiV6', 'aiV7'] as const) {
        expect(await list.get.all[version].llmPrompt({ targetProvider: provider })).toMatchObject([
          { role: 'user', content: [{ type: 'text', text: 'Apply the change.' }] },
          {
            role: 'assistant',
            content: [
              {
                type: 'tool-call',
                toolName: 'web_search',
                toolCallId: 'search-1',
                input: { query: 'evidence' },
                providerExecuted: true,
              },
            ],
          },
          { role: 'assistant', content: [{ type: 'text', text: note }] },
          { role: 'user', content: [{ type: 'text', text }] },
        ]);
      }
      removeTrailingAssistantGuardContinuations(list);
      expect(list.get.all.db().map(message => message.role)).toEqual(['user', 'assistant']);
    },
  );

  it('treats a new user turn as authored even if it carries continuation metadata', async () => {
    const list = new MessageList({ threadId: 'test-thread', filterIncompleteToolCalls: true });
    const pending = deferredCall();
    pending.content.metadata = { provider: 'google.generative-ai' };
    const next = createMessage('user', 'Continue.');
    next.content.metadata = { trailingAssistantGuardContinuation: true };
    list.add(createMessage('user', 'Apply the change.'), 'input');
    list.add(pending, 'response', { merge: false });
    list.add(next, 'input', { merge: false });
    expect(await list.get.all.aiV5.llmPrompt({ targetProvider: 'google.generative-ai' })).toMatchObject([
      { role: 'user', content: [{ type: 'text', text: 'Apply the change.' }] },
      { role: 'user', content: [{ type: 'text', text: 'Continue.' }] },
    ]);
  });

  it('restores a pending provider call when adding recovery context fails, then allows a retry', async () => {
    const list = await prepare(deferredCall(), { recover: false, sameRecord: true, beforeFeedback: true });
    const target = { targetProvider: 'google.generative-ai' };
    const previous = await list.get.all.aiV5.llmPrompt(target);
    const add = list.add.bind(list);
    const interrupted = vi.spyOn(list, 'add').mockImplementationOnce((...args) => {
      add(...args);
      throw new Error('interrupted context insertion');
    });
    try {
      expect(() => guardResponseRecoveryFeedback(list, gemini2)).toThrow('interrupted context insertion');
    } finally {
      interrupted.mockRestore();
    }
    expect(await list.get.all.aiV5.llmPrompt(target)).toEqual(previous);
    guardResponseRecoveryFeedback(list, gemini2);
    expect(await list.get.all.aiV5.llmPrompt(target)).toMatchObject([
      ...previous,
      { role: 'user', content: [{ type: 'text', text: 'Continue.' }] },
    ]);
  });

  it('does not reintroduce a deferred call the target provider cannot consume', async () => {
    const pending = deferredCall();
    pending.content.metadata = { provider: 'anthropic.messages' };
    const list = await prepare(pending, { sameRecord: true, beforeFeedback: true });
    const prompt = await list.get.all.aiV5.llmPrompt({ targetProvider: 'google.generative-ai' });
    expect(prompt).toMatchObject([
      { role: 'user', content: [{ type: 'text', text: 'Apply the change.' }] },
      { role: 'assistant', content: [{ type: 'text', text: note }] },
      { role: 'user', content: [{ type: 'text', text: 'Continue.' }] },
    ]);
  });

  it('projects a deferred provider call and a later blank user turn together', async () => {
    const list = await prepare(deferredCall(), { sameRecord: true, blankAfter: true });
    const prompt = await list.get.all.aiV5.llmPrompt({ targetProvider: 'google.generative-ai' });
    expect(prompt.slice(-2)).toMatchObject([
      { role: 'assistant', content: [{ type: 'text', text: note }] },
      { role: 'user', content: [{ type: 'text', text: 'Continue.' }] },
    ]);
  });

  it('preserves a suspended tool turn when the caller keeps incomplete calls', async () => {
    const list = await prepare(abandonedCall(), { filterIncompleteToolCalls: false });
    expect((await list.get.all.aiV5.llmPrompt()).at(-1)?.role).toBe('tool');
  });

  it('keeps a later visible instruction and ordinary assistant prefill intact', async () => {
    for (const role of ['user', 'assistant'] as const) {
      const list = await prepare(createMessage(role, 'Later visible context.'));
      expect((await list.get.all.aiV5.llmPrompt()).at(-1)).toMatchObject({
        role,
        content: [{ type: 'text', text: 'Later visible context.' }],
      });
    }
    const tail = createMessage('assistant', 'progress');
    tail.content.parts = [{ type: 'step-start' }];
    const ordinary = await prepare(tail, { recover: false });
    expect((await ordinary.get.all.aiV5.llmPrompt()).at(-1)?.role).toBe('assistant');
  });
});
