/**
 * MCPServer JSON Schema validation under `node --disallow-code-generation-from-strings`
 *
 * When `MCPServer` is constructed without a custom `jsonSchemaValidator`, the underlying MCP SDK
 * `Server` would otherwise fall back to `AjvJsonSchemaValidator`, which compiles schemas with
 * `new Function` and throws `EvalError` when string code generation is disallowed. This test runs
 * `MCPServer` in a child process with the real flag and verifies both HTTP tool execution and
 * `Server.elicitInput` response validation (valid accepted, invalid rejected with a schema error).
 */

import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

const hostScript = fileURLToPath(new URL('../__fixtures__/no-codegen-server-host.ts', import.meta.url));

function runServerHost(): Promise<Array<{ check: string; result?: unknown; error?: string }>> {
  const host = spawn(process.execPath, ['--disallow-code-generation-from-strings', '--import', 'tsx', hostScript], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stdout = '';
  let stderr = '';
  host.stdout.on('data', chunk => (stdout += chunk));
  host.stderr.on('data', chunk => (stderr += chunk));
  return new Promise((resolve, reject) => {
    host.on('error', reject);
    host.on('close', code => {
      if (code !== 0) return reject(new Error(`host exited with ${code}: ${stderr}`));
      resolve(
        stdout
          .split('\n')
          .filter(line => line.startsWith('{'))
          .map(line => JSON.parse(line)),
      );
    });
  });
}

describe('MCPServer without string code generation', () => {
  it('serves HTTP tools and validates elicitation responses without Ajv codegen', async () => {
    const checks = await runServerHost();
    const byName = Object.fromEntries(checks.map(item => [item.check, item]));

    expect(byName['http-tool']?.result).toEqual({ echoed: 'hello' });
    expect(byName['elicit-valid']?.result).toEqual({
      action: 'accept',
      content: { name: 'Ada', count: 2 },
    });
    expect(byName['elicit-invalid']?.error).toMatch(/Elicitation response content does not match requested schema/);
    expect(byName['elicit-invalid']?.error).not.toMatch(/Code generation/);
  }, 60_000);
});
