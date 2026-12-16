import type { JSONObject, LanguageModelV3, LanguageModelV3CallOptions } from '@ai-sdk/provider-v6';
import type { LanguageModelV4, LanguageModelV4CallOptions } from '@ai-sdk/provider-v7';

const ENCRYPTED_REASONING = 'reasoning.encrypted_content';

// The OpenAI SDK allowlist does not recognize Meta Muse model IDs as reasoning
// models, so it drops reasoningEffort and skips encrypted reasoning unless
// forceReasoning is enabled per call. Keep systemMessageMode at 'system' so
// Meta's Responses endpoint receives system messages rather than developer ones.
function applyMetaReasoningOptions<T extends LanguageModelV3CallOptions | LanguageModelV4CallOptions>(options: T): T {
  const openai = options.providerOptions?.openai as JSONObject | undefined;
  if (!openai) return options;

  const hasReasoningOption =
    openai.reasoningEffort != null ||
    openai.reasoningSummary != null ||
    openai.reasoningMode != null ||
    openai.reasoningContext != null;
  const wantsEncryptedReasoning = openai.store === false;
  const callerForcedReasoning = openai.forceReasoning === true;

  if (!hasReasoningOption && !wantsEncryptedReasoning && !callerForcedReasoning) return options;

  const nextOpenai: JSONObject = { ...openai };
  if (hasReasoningOption) {
    if (nextOpenai.forceReasoning == null) {
      nextOpenai.forceReasoning = true;
    }
  }
  if (nextOpenai.forceReasoning === true) {
    nextOpenai.systemMessageMode ??= 'system';
  }
  if (wantsEncryptedReasoning) {
    const existingInclude = Array.isArray(nextOpenai.include)
      ? nextOpenai.include.filter((value): value is string => typeof value === 'string')
      : [];
    if (!existingInclude.includes(ENCRYPTED_REASONING)) {
      nextOpenai.include = [...existingInclude, ENCRYPTED_REASONING];
    }
  }

  return {
    ...options,
    providerOptions: { ...options.providerOptions, openai: nextOpenai },
  };
}

export function withMetaReasoning<T extends LanguageModelV3 | LanguageModelV4>(model: T): T {
  const wrapped = {
    specificationVersion: model.specificationVersion,
    provider: model.provider,
    modelId: model.modelId,
    get supportedUrls() {
      return model.supportedUrls;
    },
    doGenerate: (options: Parameters<T['doGenerate']>[0]) =>
      (model.doGenerate as (opts: Parameters<T['doGenerate']>[0]) => ReturnType<T['doGenerate']>)(
        applyMetaReasoningOptions(options),
      ),
    doStream: (options: Parameters<T['doStream']>[0]) =>
      (model.doStream as (opts: Parameters<T['doStream']>[0]) => ReturnType<T['doStream']>)(
        applyMetaReasoningOptions(options),
      ),
  };
  return wrapped as unknown as T;
}
