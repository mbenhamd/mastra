import type { JSONObject, LanguageModelV3, LanguageModelV3CallOptions } from '@ai-sdk/provider-v6';

const ENCRYPTED_REASONING = 'reasoning.encrypted_content';

// The OpenAI SDK allowlist does not recognize Meta Muse model IDs as reasoning
// models, so it drops reasoningEffort and skips encrypted reasoning unless
// forceReasoning is enabled per call. Keep systemMessageMode at 'system' so
// Meta's Responses endpoint receives system messages rather than developer ones.
function applyMetaReasoningOptions(options: LanguageModelV3CallOptions): LanguageModelV3CallOptions {
  const openai = options.providerOptions?.openai;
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
  if (!hasReasoningOption && wantsEncryptedReasoning) {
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

export function withMetaReasoning(model: LanguageModelV3): LanguageModelV3 {
  return {
    specificationVersion: model.specificationVersion,
    provider: model.provider,
    modelId: model.modelId,
    supportedUrls: model.supportedUrls,
    doGenerate: options => model.doGenerate(applyMetaReasoningOptions(options)),
    doStream: options => model.doStream(applyMetaReasoningOptions(options)),
  };
}
