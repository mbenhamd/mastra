import type { JsonSchemaType, JsonSchemaValidator, jsonSchemaValidator } from '@modelcontextprotocol/client';
import { MCPClient } from '../client/configuration.js';

// A host run in a child process (with or without `--disallow-code-generation-from-strings`) that
// calls MCP tools declaring an `outputSchema` and prints one JSON line per tool (PF-9855).
const rawArgs = process.argv.slice(2);
const useCustomValidator = rawArgs.includes('--custom-validator');
const positional = rawArgs.filter(arg => arg !== '--custom-validator');
const [url, ...toolNames] = positional;

let customValidatorCalls = 0;
const customValidator: jsonSchemaValidator | undefined = useCustomValidator
  ? {
      getValidator<T>(_schema: JsonSchemaType): JsonSchemaValidator<T> {
        return (input: unknown) => {
          customValidatorCalls += 1;
          return { valid: true, data: input as T, errorMessage: undefined };
        };
      },
    }
  : undefined;

const mcp = new MCPClient({
  id: 'no-codegen-host',
  servers: {
    stocks: {
      url: new URL(url!),
      ...(customValidator ? { jsonSchemaValidator: customValidator } : {}),
    },
  },
});

try {
  const tools = await mcp.listTools();
  for (const name of toolNames) {
    try {
      const result = await tools[name]!.execute!({ symbol: 'ACME' }, {} as never);
      console.log(JSON.stringify({ name, result, customValidatorCalls }));
    } catch (error) {
      console.log(
        JSON.stringify({
          name,
          error: error instanceof Error ? error.message : String(error),
          customValidatorCalls,
        }),
      );
    }
  }
} finally {
  await mcp.disconnect();
}
