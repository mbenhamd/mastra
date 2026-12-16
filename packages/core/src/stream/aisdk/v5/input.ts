import type { LanguageModelV2StreamPart } from '@ai-sdk/provider-v5';
import type { IdGenerator } from '@internal/ai-sdk-v5';
import { generateId as defaultGenerateId } from '@internal/ai-sdk-v5';
import { resolveResponseModelId } from '../../../llm/model/server-side-fallback';
import type { RegisteredLogger } from '../../../logger';
import { createExactJsonMeasurementSnapshot } from '../../../observability/content-free-measurement';
import { safeEnqueue, MastraModelInput } from '../../base';
import type { ChunkType } from '../../types';
import { CitationMarkupStreamSanitizer, stripCitationMarkupFromToolInput } from './citation-markup';
import { convertFullStreamChunkToMastra } from './transform';
import type { StreamPart } from './transform';

type ProviderFinishPayload = Extract<ChunkType, { type: 'finish' }>['payload'];
type ProviderResponseIdentity = { responseId?: string; responseModel?: string };

function detachedJsonRecord(value: unknown): Record<string, unknown> | undefined {
  const measurement = createExactJsonMeasurementSnapshot(value);
  if (measurement.state !== 'measured') return undefined;
  try {
    const detached = JSON.parse(JSON.stringify(measurement.snapshot));
    return detached && typeof detached === 'object' && !Array.isArray(detached)
      ? (detached as Record<string, unknown>)
      : undefined;
  } catch {
    return undefined;
  }
}

function ownStringDataProperty(value: unknown, key: string): string | undefined {
  if (!value || typeof value !== 'object') return undefined;
  try {
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    return descriptor && 'value' in descriptor && typeof descriptor.value === 'string' ? descriptor.value : undefined;
  } catch {
    return undefined;
  }
}

function providerFinishEvidence(payload: ProviderFinishPayload): ProviderFinishPayload {
  const usage = detachedJsonRecord(payload.output.usage) ?? {};
  const providerMetadata = detachedJsonRecord(payload.metadata?.providerMetadata ?? payload.providerMetadata);
  // Capture the finish-payload model here, while the payload is still pre-processor and so
  // still trustworthy. Providers that never emit a `response-metadata` chunk report the served
  // model only on this payload (upstream #21154), and tracing reads it as producer identity.
  // Downstream the same field can be written by an output processor, so a value recovered later
  // cannot be attributed to the producer - which is why the tracing merge refuses the step-side
  // `modelId`. Reading it now is what keeps the legitimate case working.
  const finishModelId = ownStringDataProperty(payload.metadata, 'modelId');
  return {
    stepResult: {
      reason: typeof payload.stepResult.reason === 'string' ? payload.stepResult.reason : 'unknown',
    },
    output: { usage },
    metadata: {
      ...(providerMetadata ? { providerMetadata } : {}),
      ...(finishModelId === undefined ? {} : { modelId: finishModelId }),
    },
  } as ProviderFinishPayload;
}

/**
 * Checks if an ID is a simple numeric string (e.g., "0", "1", "2").
 * Anthropic and Google providers use these indices which reset per LLM call,
 * while OpenAI uses UUIDs that are already unique.
 */
function isNumericId(id: string): boolean {
  return /^\d+$/.test(id);
}

function mergeProviderMetadata(held: unknown, current: unknown): unknown {
  if (!held) return current;
  if (!current) return held;
  const merged: Record<string, unknown> = { ...(held as Record<string, unknown>) };
  for (const [key, value] of Object.entries(current as Record<string, unknown>)) {
    const previous = merged[key];
    merged[key] =
      previous && typeof previous === 'object' && value && typeof value === 'object'
        ? { ...previous, ...value }
        : value;
  }
  return merged;
}

export class AISDKV5InputStream extends MastraModelInput {
  #generateId: IdGenerator;
  #onProviderFirstContent?: () => void;
  #onProviderChunk?: (chunk: ChunkType, observedAt: Date) => void;
  #onProviderFinish?: (payload: ProviderFinishPayload, endTime: Date, response: ProviderResponseIdentity) => void;
  #providerContentObserved = false;
  #providerResponseId?: string;
  #providerResponseModel?: string;
  #stripCitationMarkup: boolean;

  constructor({
    component,
    name,
    generateId,
    onProviderFirstContent,
    onProviderChunk,
    onProviderFinish,
    stripCitationMarkup = false,
  }: {
    component: RegisteredLogger;
    name: string;
    generateId?: IdGenerator;
    /** Strip OpenAI citation markers; set for models whose output can carry them. */
    stripCitationMarkup?: boolean;
    onProviderFirstContent?: () => void;
    onProviderChunk?: (chunk: ChunkType, observedAt: Date) => void;
    onProviderFinish?: (payload: ProviderFinishPayload, endTime: Date, response: ProviderResponseIdentity) => void;
  }) {
    super({ component, name });
    this.#generateId = generateId ?? defaultGenerateId;
    this.#onProviderFirstContent = onProviderFirstContent;
    this.#onProviderChunk = onProviderChunk;
    this.#onProviderFinish = onProviderFinish;
    this.#stripCitationMarkup = stripCitationMarkup;
  }

  async transform({
    runId,
    stream,
    controller,
  }: {
    runId: string;
    stream: ReadableStream<LanguageModelV2StreamPart>;
    controller: ReadableStreamDefaultController<ChunkType>;
  }) {
    // Map numeric IDs to unique IDs for uniqueness across steps.
    // Workaround for @ai-sdk/anthropic and @ai-sdk/google duplicate IDs bug:
    // These providers use numeric indices ("0", "1", etc.) that reset per LLM call.
    // See: https://github.com/mastra-ai/mastra/issues/9909
    const idMap = new Map<string, string>();

    // OpenAI citation markers (\uE200cite\uE202turn0search0\uE201) are stripped
    // from text, reasoning and tool inputs before anything downstream sees them.
    // Each delta kind gets its own sanitizer because providers reuse ids across kinds.
    const citationSanitizers = {
      'text-delta': new CitationMarkupStreamSanitizer(),
      'reasoning-delta': new CitationMarkupStreamSanitizer(),
      'tool-input-delta': new CitationMarkupStreamSanitizer({ json: true }),
    } as const;
    const endChunkDeltaTypes = {
      'text-end': 'text-delta',
      'reasoning-end': 'reasoning-delta',
      'tool-input-end': 'tool-input-delta',
    } as const;
    // Provider metadata of a tool-input delta that was held back in full, re-attached when it is released.
    const heldToolInputMetadata = new Map<string, unknown>();

    let providerObservedAt: Date;
    const emit = (rawChunk: StreamPart) => {
      const transformedChunk = convertFullStreamChunkToMastra(rawChunk, { runId });

      if (transformedChunk) {
        try {
          this.#onProviderChunk?.(transformedChunk, new Date(providerObservedAt.getTime()));
        } catch {
          // Observability must never affect provider stream conversion.
        }
        if (transformedChunk.type === 'response-metadata') {
          const { id, modelId } = transformedChunk.payload;
          this.#providerResponseId = typeof id === 'string' ? id : undefined;
          this.#providerResponseModel = typeof modelId === 'string' ? modelId : undefined;
        }
        if (transformedChunk.type === 'finish') {
          try {
            const finishPayload = providerFinishEvidence(transformedChunk.payload);
            this.#onProviderFinish?.(finishPayload, new Date(providerObservedAt.getTime()), {
              responseId: this.#providerResponseId,
              responseModel: resolveResponseModelId(
                finishPayload.metadata?.providerMetadata,
                this.#providerResponseModel,
              ),
            });
          } catch {
            // Observability must never affect provider stream conversion.
          }
        }
        if (
          !this.#providerContentObserved &&
          (transformedChunk.type === 'text-delta' ||
            transformedChunk.type === 'tool-call-delta' ||
            transformedChunk.type === 'tool-call' ||
            transformedChunk.type === 'reasoning-delta' ||
            transformedChunk.type === 'object' ||
            transformedChunk.type === 'object-result')
        ) {
          this.#providerContentObserved = true;
          try {
            this.#onProviderFirstContent?.();
          } catch {
            // Observability must never affect provider stream conversion.
          }
        }
        // Replace numeric IDs with unique IDs for text chunks
        if (
          (transformedChunk.type === 'text-start' ||
            transformedChunk.type === 'text-delta' ||
            transformedChunk.type === 'text-end') &&
          transformedChunk.payload?.id &&
          isNumericId(transformedChunk.payload.id)
        ) {
          const originalId = transformedChunk.payload.id;
          if (!idMap.has(originalId)) {
            idMap.set(originalId, this.#generateId());
          }
          transformedChunk.payload.id = idMap.get(originalId)!;
        }

        safeEnqueue(controller, transformedChunk);
      }
    };

    // Text held back by a sanitizer waiting for a marker to close is released
    // as a trailing delta before the part ends, or before the step finishes.
    const flushHeldDeltas = (type: keyof typeof citationSanitizers, id?: string) => {
      const held: Array<[string, string]> =
        id === undefined ? citationSanitizers[type].flushAll() : [[id, citationSanitizers[type].flush(id)]];
      for (const [heldId, delta] of held) {
        const providerMetadata = type === 'tool-input-delta' ? heldToolInputMetadata.get(heldId) : undefined;
        if (type === 'tool-input-delta') heldToolInputMetadata.delete(heldId);
        if (delta) emit({ type, id: heldId, delta, ...(providerMetadata ? { providerMetadata } : {}) } as StreamPart);
      }
    };
    const flushAllHeldDeltas = () => {
      for (const type of Object.keys(citationSanitizers) as Array<keyof typeof citationSanitizers>) {
        flushHeldDeltas(type);
      }
    };

    for await (const chunk of stream) {
      providerObservedAt = new Date();
      let rawChunk = chunk as StreamPart;

      // Clear ID map on new step so each step gets fresh UUIDs
      if ((rawChunk as { type: string }).type === 'stream-start') {
        idMap.clear();
        this.#providerResponseId = undefined;
        this.#providerResponseModel = undefined;
      }

      if (!this.#stripCitationMarkup) {
        emit(rawChunk);
        continue;
      }

      // Chunks that do not match the v5 shape (e.g. a missing string delta) pass through untouched.
      switch (rawChunk.type) {
        case 'text-delta':
        case 'reasoning-delta':
          if (typeof rawChunk.delta !== 'string') break;
          rawChunk = { ...rawChunk, delta: citationSanitizers[rawChunk.type].push(rawChunk.id, rawChunk.delta) };
          break;
        case 'tool-input-delta': {
          if (typeof rawChunk.delta !== 'string') break;
          const delta = citationSanitizers[rawChunk.type].push(rawChunk.id, rawChunk.delta);
          const heldMetadata = heldToolInputMetadata.get(rawChunk.id);
          if (delta && heldMetadata) heldToolInputMetadata.delete(rawChunk.id);
          rawChunk = {
            ...rawChunk,
            delta,
            providerMetadata: delta
              ? mergeProviderMetadata(heldMetadata, rawChunk.providerMetadata)
              : rawChunk.providerMetadata,
          } as StreamPart;
          break;
        }
        case 'text-end':
        case 'reasoning-end':
        case 'tool-input-end':
          flushHeldDeltas(endChunkDeltaTypes[rawChunk.type], rawChunk.id);
          break;
        case 'tool-call':
          if (typeof rawChunk.input !== 'string') break;
          rawChunk = { ...rawChunk, input: stripCitationMarkupFromToolInput(rawChunk.input) };
          break;
        case 'finish':
        case 'error':
          flushAllHeldDeltas();
          break;
      }

      // A tool-input delta held back in full is dropped and its metadata kept for
      // the release; text and reasoning deltas are left to the converter, which
      // keeps empty deltas that still carry provider metadata.
      if (rawChunk.type === 'tool-input-delta' && rawChunk.delta === '') {
        if (rawChunk.providerMetadata) {
          heldToolInputMetadata.set(
            rawChunk.id,
            mergeProviderMetadata(heldToolInputMetadata.get(rawChunk.id), rawChunk.providerMetadata),
          );
        }
        continue;
      }

      emit(rawChunk);
    }

    flushAllHeldDeltas();
  }
}
