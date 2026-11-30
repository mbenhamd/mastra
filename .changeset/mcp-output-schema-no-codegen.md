---
'@mastra/mcp': patch
---

Fixed `MCPClient` and `MCPServer` JSON Schema validation failing in runtimes started with `--disallow-code-generation-from-strings`. Without a custom `jsonSchemaValidator`, the MCP SDK client and server defaulted to Ajv (which compiles schemas with `new Function`), rejecting MCP tools declaring an `outputSchema` and server-side elicitation validation with `Code generation from strings disallowed`. When no `jsonSchemaValidator` is configured, both `MCPClient` and `MCPServer` now default to a lazily loaded `CfWorkerJsonSchemaValidator`, which interprets schemas without string code generation while staying safe in browser blob workers. Custom `jsonSchemaValidator` options continue to be used as provided.
