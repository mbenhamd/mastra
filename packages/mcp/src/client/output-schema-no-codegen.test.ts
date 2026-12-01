/**
 * MCP tool output schemas under `node --disallow-code-generation-from-strings` (PF-9855)
 *
 * Uses a low-level MCP `Server` (bypassing server-side `McpServer` output validation) so malformed
 * `structuredContent` actually crosses HTTP to the client's `outputSchema` validator:
 * - Under `--disallow-code-generation-from-strings`, `MCPClient` falls back to
 *   `CfWorkerJsonSchemaValidator` (accepting valid output and rejecting malformed output without
 *   `EvalError: Code generation from strings disallowed`).
 * - On normal Node hosts (codegen allowed), `MCPClient` keeps the SDK's default
 *   `AjvJsonSchemaValidator` unchanged (proven via `format: "time"` with `"10:00:00"`, which Ajv
 *   rejects while cf-worker accepts).
 * - A custom `jsonSchemaValidator` continues to override the default even without codegen.
 */

import { spawn } from 'node:child_process';
import { createServer } from 'node:http';
import type { Server as HttpServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { fileURLToPath } from 'node:url';
import { toNodeHandler } from '@modelcontextprotocol/node';
import { Server, createMcpHandler } from '@modelcontextprotocol/server';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { DefaultJsonSchemaValidator } from '../shared/default-json-schema-validator';

const hostScript = fileURLToPath(new URL('../__fixtures__/no-codegen-output-schema-host.ts', import.meta.url));
const CHILD_TIMEOUT_MS = 45_000;

let httpServer: HttpServer;
let baseUrl: URL;

function createRawTestServer(): Server {
  const server = new Server({ name: 'stock-server', version: '1.0.0' }, { capabilities: { tools: {} } });
  const quoteOutputSchema = {
    type: 'object' as const,
    properties: {
      symbol: { type: 'string' as const },
      price: { type: 'number' as const },
    },
    required: ['symbol', 'price'],
  };
  const timeOutputSchema = {
    type: 'object' as const,
    properties: {
      when: { type: 'string' as const, format: 'time' },
    },
    required: ['when'],
  };
  const inputSchema = {
    type: 'object' as const,
    properties: { symbol: { type: 'string' as const } },
    required: ['symbol'],
  };

  server.setRequestHandler('tools/list', async () => ({
    tools: [
      { name: 'quote', description: 'Returns a valid stock quote', inputSchema, outputSchema: quoteOutputSchema },
      {
        name: 'badQuote',
        description: 'Returns malformed structuredContent over the wire',
        inputSchema,
        outputSchema: quoteOutputSchema,
      },
      {
        name: 'timeQuote',
        description: 'Returns a naive time string (rejected by Ajv format:time, accepted by cf-worker)',
        inputSchema,
        outputSchema: timeOutputSchema,
      },
    ],
  }));

  server.setRequestHandler('tools/call', async request => {
    const symbol = String((request.params.arguments as { symbol?: string } | undefined)?.symbol ?? 'ACME');
    if (request.params.name === 'quote') {
      return {
        content: [{ type: 'text' as const, text: `${symbol} 12.5` }],
        structuredContent: { symbol, price: 12.5 },
      };
    }
    if (request.params.name === 'badQuote') {
      // Sent raw with isError omitted so only the CLIENT-side outputSchema validator can reject it.
      return {
        content: [{ type: 'text' as const, text: `${symbol} ?` }],
        structuredContent: { symbol, price: 'unknown' },
      };
    }
    if (request.params.name === 'timeQuote') {
      return {
        content: [{ type: 'text' as const, text: '10:00:00' }],
        structuredContent: { when: '10:00:00' },
      };
    }
    return { isError: true, content: [{ type: 'text' as const, text: `Unknown tool: ${request.params.name}` }] };
  });

  return server;
}

beforeAll(async () => {
  httpServer = createServer();
  const handler = toNodeHandler(createMcpHandler(() => createRawTestServer(), { legacy: 'reject' }));
  httpServer.on('request', (req, res) => handler(req, res));
  baseUrl = await new Promise<URL>(resolve => {
    httpServer.listen(0, '127.0.0.1', () => {
      const { port } = httpServer.address() as AddressInfo;
      resolve(new URL(`http://127.0.0.1:${port}/mcp`));
    });
  });
});

afterAll(async () => {
  await new Promise<void>(resolve => {
    httpServer.close(() => resolve());
    httpServer.closeAllConnections?.();
  });
});

type HostRecord = { name: string; result?: unknown; error?: string; customValidatorCalls?: number };

function runHost(options: {
  disallowCodeGen: boolean;
  toolNames: string[];
  customValidator?: boolean;
}): Promise<Map<string, HostRecord>> {
  const nodeFlags = options.disallowCodeGen ? ['--disallow-code-generation-from-strings'] : [];
  const scriptArgs = [...(options.customValidator ? ['--custom-validator'] : []), baseUrl.href, ...options.toolNames];
  const host = spawn(process.execPath, [...nodeFlags, '--import', 'tsx', hostScript, ...scriptArgs], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stdout = '';
  let stderr = '';
  host.stdout.on('data', chunk => (stdout += chunk));
  host.stderr.on('data', chunk => (stderr += chunk));

  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      host.kill('SIGKILL');
      reject(new Error(`host timed out after ${CHILD_TIMEOUT_MS}ms: ${stderr}`));
    }, CHILD_TIMEOUT_MS);

    host.on('error', err => {
      clearTimeout(timer);
      reject(err);
    });
    host.on('close', code => {
      clearTimeout(timer);
      if (code !== 0) return reject(new Error(`host exited with ${code}: ${stderr}`));
      const records = new Map<string, HostRecord>();
      for (const line of stdout.split('\n')) {
        if (!line.startsWith('{')) continue;
        const parsed = JSON.parse(line) as HostRecord;
        records.set(parsed.name, parsed);
      }
      resolve(records);
    });
  });
}

describe('MCP tool output schema without string code generation', () => {
  it('validates valid structured content and rejects raw malformed output on the client side without codegen', async () => {
    const results = await runHost({
      disallowCodeGen: true,
      toolNames: ['stocks_quote', 'stocks_badQuote'],
    });

    expect(results.get('stocks_quote')?.result).toEqual({ symbol: 'ACME', price: 12.5 });
    const badQuote = results.get('stocks_badQuote');
    expect(badQuote?.result).toBeUndefined();
    expect(badQuote?.error).toBeDefined();
    expect(badQuote!.error).toMatch(/price/i);
    expect(badQuote!.error).not.toMatch(/Code generation/i);
  }, 60_000);

  it('preserves Ajv as the default validator when dynamic code generation is allowed', async () => {
    const results = await runHost({
      disallowCodeGen: false,
      toolNames: ['stocks_quote', 'stocks_badQuote', 'stocks_timeQuote'],
    });

    expect(results.get('stocks_quote')?.result).toEqual({ symbol: 'ACME', price: 12.5 });
    expect(results.get('stocks_badQuote')?.error).toMatch(/price/i);
    // Ajv strictly rejects naive "10:00:00" for format:"time" (missing timezone offset),
    // whereas cf-worker accepts it — proving normal Node keeps Ajv unchanged.
    expect(results.get('stocks_timeQuote')?.error).toMatch(/format "time"/i);
  }, 60_000);

  it('passes through a custom jsonSchemaValidator even when string code generation is disallowed', async () => {
    const results = await runHost({
      disallowCodeGen: true,
      customValidator: true,
      toolNames: ['stocks_badQuote'],
    });

    const badQuote = results.get('stocks_badQuote');
    expect(badQuote?.error).toBeUndefined();
    expect(badQuote?.result).toEqual({ symbol: 'ACME', price: 'unknown' });
    expect(badQuote?.customValidatorCalls).toBeGreaterThan(0);
  }, 60_000);

  it('fails closed and invokes onError when fallback validator loading rejects', async () => {
    const loadFailure = new Error('boom');
    const observed: unknown[] = [];
    const validator = new DefaultJsonSchemaValidator(
      async () => {
        throw loadFailure;
      },
      err => observed.push(err),
    );
    await validator.ready;

    expect(observed).toEqual([loadFailure]);
    expect(() => validator.getValidator({ type: 'object' })).toThrow('The JSON Schema validator is not available');
  });
});
