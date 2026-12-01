---
'@mastra/mcp': patch
---

Fixed `MCPClient` and `MCPServer` JSON Schema validation failing when dynamic string code generation is disallowed (e.g. Node `--disallow-code-generation-from-strings`, Bun `--disallow-code-generation-from-strings=strict`, CSP without `unsafe-eval`, and `MCPClient` on Cloudflare Workers). On runtimes where dynamic code generation works (detected with the same one-time probe used by `@mastra/schema-compat`), both continue to use the MCP SDK's default `AjvJsonSchemaValidator` unchanged. When string code generation is disallowed and no custom `jsonSchemaValidator` is configured, both now fall back to a lazily loaded `CfWorkerJsonSchemaValidator`, which interprets schemas without `new Function`. Custom `jsonSchemaValidator` options continue to be passed through unchanged.
