import type { JsonSchemaType, jsonSchemaValidator } from '@modelcontextprotocol/client';

/**
 * Shared per-process probe matching `@mastra/schema-compat` (PF-10544): returns `true` when
 * dynamic string code generation works (so the SDK keeps its default `AjvJsonSchemaValidator`),
 * and `false` under `--disallow-code-generation-from-strings`, Cloudflare Workers, or a CSP
 * without `unsafe-eval` (where `@mastra/mcp` falls back to `CfWorkerJsonSchemaValidator`).
 */
const CODE_GENERATION: unique symbol = Symbol.for('mastra.schemaCompat.codeGenerationAllowed');

export function isCodeGenerationAllowed(): boolean {
  return ((globalThis as { [CODE_GENERATION]?: boolean })[CODE_GENERATION] ??= (() => {
    try {
      // eslint-disable-next-line no-new-func -- one-time probe matching @mastra/schema-compat
      return new Function('return true')() === true;
    } catch {
      return false;
    }
  })());
}

/**
 * Fallback JSON Schema validator used by `@mastra/mcp` ONLY when string code generation is
 * disallowed and no custom `jsonSchemaValidator` was supplied.
 *
 * Delegates to a lazily loaded `CfWorkerJsonSchemaValidator`, which interprets schemas instead of
 * compiling them with `new Function`. Callers await {@link ready} before handling requests. If the
 * fallback validator fails to load, validation fails closed by throwing an error rather than
 * accepting unvalidated payloads.
 */
export class DefaultJsonSchemaValidator implements jsonSchemaValidator {
  #validator?: jsonSchemaValidator;
  #loadError?: unknown;
  readonly ready: Promise<void>;

  constructor(loadValidator: () => Promise<jsonSchemaValidator>, onError?: (error: unknown) => void) {
    this.ready = loadValidator().then(
      validator => {
        this.#validator = validator;
      },
      error => {
        this.#loadError = error;
        onError?.(error);
      },
    );
  }

  getValidator<T>(schema: JsonSchemaType) {
    if (!this.#validator) {
      throw new Error('The JSON Schema validator is not available', { cause: this.#loadError });
    }
    return this.#validator.getValidator<T>(schema);
  }
}
