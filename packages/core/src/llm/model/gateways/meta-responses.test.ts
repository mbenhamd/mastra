import { once } from 'node:events';
import { createServer } from 'node:http';
import type { IncomingHttpHeaders } from 'node:http';
import type { AddressInfo } from 'node:net';
import { json } from 'node:stream/consumers';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { PROVIDER_REGISTRY } from '../provider-registry.js';
import { ModelRouterLanguageModel } from '../router.js';
import { ModelsDevGateway } from './models-dev.js';

describe('Meta Responses API', () => {
  const requests: { url?: string; headers: IncomingHttpHeaders; body: Record<string, unknown> }[] = [];
  const server = createServer(async (req, res) => {
    const body = (await json(req)) as Record<string, unknown>;
    requests.push({ url: req.url, headers: req.headers, body });
    const response = { id: 'resp_test', model: body.model, output: [], usage: { input_tokens: 1, output_tokens: 0 } };
    if (body.stream) {
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.end(`data: ${JSON.stringify({ type: 'response.completed', response })}\n\n`);
    } else {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(response));
    }
  });

  beforeAll(async () => {
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    vi.stubEnv('META_MODEL_API_KEY', 'test-key');
    vi.stubEnv('META_BASE_URL', `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1`);
  });

  afterAll(async () => {
    vi.unstubAllEnvs();
    server.close();
    await once(server, 'close');
  });

  beforeEach(() => {
    requests.length = 0;
  });

  const gateway = new ModelsDevGateway(PROVIDER_REGISTRY);
  const resolveModel = () =>
    gateway.resolveLanguageModel({ providerId: 'meta', modelId: 'muse-ember-1.1', apiKey: 'test-key' });
  const prompt = [{ role: 'user' as const, content: [{ type: 'text' as const, text: 'Hello' }] }];

  it('uses the Responses API and keeps sampling options when no effort is requested', async () => {
    const model = new ModelRouterLanguageModel('meta/muse-ember-1.1');
    expect(await model.resolveApiProviderId()).toBe('openai.responses');
    await model.doGenerate({ prompt, temperature: 0.4, topP: 0.9 });
    expect(requests[0]?.url).toBe('/v1/responses');
    expect(requests[0]?.body).toMatchObject({ model: 'muse-ember-1.1', temperature: 0.4, top_p: 0.9 });
    expect(requests[0]?.body).not.toHaveProperty('reasoning');
    expect(requests[0]?.body).not.toHaveProperty('include');
  });

  it.each(['minimal', 'low', 'medium', 'high'])(
    'sends %s reasoning with stateless replay and caching',
    async effort => {
      const model = await resolveModel();
      const result = await model.doGenerate({
        prompt,
        temperature: 0.4,
        topP: 0.9,
        headers: { 'X-Trace': 'keep' },
        providerOptions: {
          openai: {
            reasoningEffort: effort,
            store: false,
            promptCacheKey: 'thread-1',
            include: ['file_search_call.results'],
          },
        },
      });

      expect(requests[0]?.body).toMatchObject({
        reasoning: { effort },
        store: false,
        include: ['file_search_call.results', 'reasoning.encrypted_content'],
        prompt_cache_key: 'thread-1',
      });
      expect(requests[0]?.body).not.toHaveProperty('temperature');
      expect(requests[0]?.body).not.toHaveProperty('top_p');
      expect(requests[0]?.headers).toMatchObject({ authorization: 'Bearer test-key', 'x-trace': 'keep' });
      expect(result.warnings).not.toContainEqual(expect.objectContaining({ feature: 'reasoningEffort' }));
    },
  );

  it('preserves SDK reasoning fields alongside the requested effort on Ember 1.0', async () => {
    const model = new ModelRouterLanguageModel('meta/muse-ember-1.0');
    await model.doGenerate({
      prompt: [{ role: 'system', content: 'Respond briefly' }, ...prompt],
      providerOptions: { openai: { reasoningEffort: 'medium', reasoningSummary: 'auto' } },
    });
    expect(requests[0]?.body).toMatchObject({
      model: 'muse-ember-1.0',
      reasoning: { effort: 'medium', summary: 'auto' },
    });
    expect(requests[0]?.body.input).toContainEqual({ role: 'system', content: 'Respond briefly' });
  });

  it('preserves caller-supplied reasoning options when forceReasoning is explicitly false', async () => {
    const model = await resolveModel();
    await model.doGenerate({
      prompt,
      temperature: 0.4,
      providerOptions: { openai: { forceReasoning: false, reasoningEffort: 'high' } },
    });
    expect(requests[0]?.body).not.toHaveProperty('reasoning');
    expect(requests[0]?.body).toMatchObject({ temperature: 0.4 });
  });

  it('requests encrypted content once for stateless calls even when forceReasoning is explicitly false', async () => {
    const model = await resolveModel();
    await model.doGenerate({
      prompt,
      temperature: 0.4,
      providerOptions: {
        openai: {
          store: false,
          reasoningEffort: 'high',
          forceReasoning: false,
          include: ['file_search_call.results'],
        },
      },
    });
    expect(requests[0]?.body).not.toHaveProperty('reasoning');
    expect(requests[0]?.body).toMatchObject({
      store: false,
      temperature: 0.4,
      include: ['file_search_call.results', 'reasoning.encrypted_content'],
    });
  });

  it('requests encrypted content once for stateless calls even without an explicit effort', async () => {
    const model = await resolveModel();
    await model.doGenerate({ prompt, providerOptions: { openai: { store: false } } });
    await model.doGenerate({
      prompt,
      providerOptions: { openai: { store: false, include: ['reasoning.encrypted_content'] } },
    });
    expect(requests.map(({ body }) => body.include)).toEqual([
      ['reasoning.encrypted_content'],
      ['reasoning.encrypted_content'],
    ]);
  });

  it('keeps efforts separate for concurrent streams and generations on one model', async () => {
    const model = await resolveModel();
    const [, { stream }] = await Promise.all([
      model.doGenerate({ prompt, providerOptions: { openai: { reasoningEffort: 'low', store: true } } }),
      model.doStream({ prompt, providerOptions: { openai: { reasoningEffort: 'high', store: false } } }),
    ]);
    await stream.pipeTo(new WritableStream());
    const streamed = requests.find(({ body }) => body.stream);
    const generated = requests.find(({ body }) => !body.stream);
    expect(streamed?.body).toMatchObject({ reasoning: { effort: 'high' }, include: ['reasoning.encrypted_content'] });
    expect(generated?.body).toMatchObject({ reasoning: { effort: 'low' } });
    expect(generated?.body).not.toHaveProperty('include');
  });

  it('keeps systemMessageMode at system when caller explicitly passes forceReasoning: true', async () => {
    const model = await resolveModel();
    await model.doGenerate({
      prompt: [{ role: 'system', content: 'Respond briefly' }, ...prompt],
      providerOptions: { openai: { forceReasoning: true, reasoningEffort: 'low' } },
    });
    expect(requests[0]?.body.input).toContainEqual({ role: 'system', content: 'Respond briefly' });
  });

  it('keeps non-Ember Meta models on chat completions', async () => {
    const gateway = new ModelsDevGateway();
    const model = await gateway.resolveLanguageModel({
      providerId: 'meta',
      modelId: 'muse-spark-1.1',
      apiKey: 'test-key',
    });
    expect(model.provider).toBe('openai.chat');
  });
});
