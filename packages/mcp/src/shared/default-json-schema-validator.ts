import type { JsonSchemaType, jsonSchemaValidator } from '@modelcontextprotocol/client';

/**
 * Default JSON Schema validator for `@mastra/mcp` client and server instances when no custom
 * validator is configured.
 *
 * Delegates to a lazily loaded `CfWorkerJsonSchemaValidator`, which interprets schemas instead of
 * compiling them with `new Function`, so tool output schemas and elicitation responses validate
 * under `--disallow-code-generation-from-strings` and in V8 isolates. Importing lazily avoids
 * evaluating `@cfworker/json-schema` at module load time (where `self.location` throws in browser
 * blob workers). Callers await {@link ready} before handling requests.
 */
export class DefaultJsonSchemaValidator implements jsonSchemaValidator {
  #validator?: jsonSchemaValidator;
  #loadError?: unknown;
  readonly ready: Promise<void>;

  constructor(loadValidator: () => Promise<jsonSchemaValidator>) {
    this.ready = loadValidator().then(
      validator => {
        this.#validator = validator;
      },
      error => {
        this.#loadError = error;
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
