import type { OpenAIProviderSettings } from '@ai-sdk/openai-v6';
import type { LanguageModelV3, LanguageModelV3CallOptions } from '@ai-sdk/provider-v6';

const EFFORT_HEADER = 'x-mastra-meta-reasoning-effort';
const ENCRYPTED_REASONING = 'reasoning.encrypted_content';

// The OpenAI SDK doesn't recognize Muse IDs as reasoning models. Move the effort
// out of its options before validation so it doesn't report a spurious warning.
// The router caches models, so the value must travel with each individual call.
function forwardEffort(options: LanguageModelV3CallOptions): LanguageModelV3CallOptions {
  const { reasoningEffort, ...openai } = options.providerOptions?.openai ?? {};
  // Reserve the header across both provider and per-call headers, including
  // differently cased versions. Only the provider option can request effort.
  const headers = { ...options.headers };
  for (const key of Object.keys(headers)) {
    if (key.toLowerCase() === EFFORT_HEADER) delete headers[key];
  }
  headers[EFFORT_HEADER] = typeof reasoningEffort === 'string' ? reasoningEffort : '';
  if (typeof reasoningEffort !== 'string') return { ...options, headers };

  // Let the SDK serialize other reasoning options (e.g. summary) without
  // changing Meta's system messages into OpenAI developer messages.
  if (openai.forceReasoning == null) {
    openai.forceReasoning = true;
    openai.systemMessageMode ??= 'system';
  }
  return { ...options, headers, providerOptions: { ...options.providerOptions, openai } };
}

export function withMetaReasoning(model: LanguageModelV3): LanguageModelV3 {
  return {
    specificationVersion: model.specificationVersion,
    provider: model.provider,
    modelId: model.modelId,
    supportedUrls: model.supportedUrls,
    doGenerate: options => model.doGenerate(forwardEffort(options)),
    doStream: options => model.doStream(forwardEffort(options)),
  };
}

// Only installed on Meta's Responses client. The SDK posts a JSON string here.
export const metaFetch: NonNullable<OpenAIProviderSettings['fetch']> = (input, init) => {
  const headers = new Headers(init?.headers);
  const effort = headers.get(EFFORT_HEADER);
  headers.delete(EFFORT_HEADER);

  if (typeof init?.body !== 'string') return fetch(input, { ...init, headers });

  const body: {
    reasoning?: { effort?: string };
    temperature?: number;
    top_p?: number;
    store?: boolean;
    include?: string[];
  } = JSON.parse(init.body);
  if (effort) {
    body.reasoning ??= {};
    body.reasoning.effort ??= effort;
  }
  if (body.reasoning) {
    delete body.temperature;
    delete body.top_p;
  }
  if (body.store === false && !body.include?.includes(ENCRYPTED_REASONING)) {
    body.include = [...(body.include ?? []), ENCRYPTED_REASONING];
  }

  return fetch(input, { ...init, headers, body: JSON.stringify(body) });
};
