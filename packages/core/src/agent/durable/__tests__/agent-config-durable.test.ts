import type { LanguageModelV2 } from '@ai-sdk/provider-v5';
import { MockLanguageModelV2, convertArrayToReadableStream } from '@internal/ai-sdk-v5/test';
import { describe, it, expect } from 'vitest';
import { Mastra } from '../../../mastra';
import { RequestContext } from '../../../request-context';
import { InMemoryStore } from '../../../storage';
import { Agent } from '../../agent';
import { createDurableAgent } from '../create-durable-agent';
import { createEventedAgent } from '../create-evented-agent';
import type { DurableAgent } from '../durable-agent';

function makeMockModel() {
  return new MockLanguageModelV2({
    doStream: async () =>
      ({
        stream: convertArrayToReadableStream([
          { type: 'text-start', id: 'text-1' },
          { type: 'text-delta', id: 'text-1', delta: 'hi' },
          { type: 'text-end', id: 'text-1' },
          { type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: 1 } },
        ]),
        rawCall: { rawPrompt: null, rawSettings: {} },
      }) as any,
  }) as LanguageModelV2;
}

describe('durable RequestContext configuration', () => {
  async function checkAllowlist(agent: DurableAgent) {
    const requestContext = new RequestContext();
    requestContext.set('principalRef', { id: 'principal-1' });
    requestContext.set('credentials', { accessToken: 'must-not-persist' });
    const prepared = await agent.prepare('hello', { requestContext });
    try {
      expect(prepared.workflowInput.requestContextEntries).toEqual({
        principalRef: { id: 'principal-1' },
        mastra__scopes: [],
      });
    } finally {
      prepared.cleanup();
    }
  }

  function config() {
    return {
      agent: new Agent({ id: 'context', name: 'Context', instructions: 'test', model: makeMockModel() }),
      durableRequestContextKeys: ['principalRef'],
    };
  }

  it('applies the allowlist on a standalone durable wrapper', async () => {
    await checkAllowlist(createDurableAgent(config()));
  });

  it.each(['default', 'evented'])('retains the allowlist on a registered %s wrapper and its fork', async engine => {
    const agent = engine === 'evented' ? createEventedAgent(config()) : createDurableAgent(config());
    const mastra = new Mastra({ agents: { agent }, storage: new InMemoryStore({ id: 'context-' + engine }) });
    const registered = mastra.getAgent('agent') as unknown as DurableAgent;
    await checkAllowlist(registered);
    await checkAllowlist(registered.__fork() as unknown as DurableAgent);
  });
});
