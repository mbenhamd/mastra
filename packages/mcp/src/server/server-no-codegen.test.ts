/**
 * MCPServer JSON Schema validation under `node --disallow-code-generation-from-strings`
 *
 * When `MCPServer` is constructed on a no-codegen runtime without a custom `jsonSchemaValidator`,
 * the underlying MCP SDK `Server` would otherwise fall back to `AjvJsonSchemaValidator` and throw
 * `EvalError` if its validator is invoked. This test runs `MCPServer` in a child process with the
 * real flag and verifies HTTP tool execution and the SDK `Server` validator fallback.
 */

import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

const hostScript = fileURLToPath(new URL('../__fixtures__/no-codegen-server-host.ts', import.meta.url));
const CHILD_TIMEOUT_MS = 45_000;

function runServerHost(): Promise<
  Array<{ check: string; result?: unknown; error?: string; calls?: number; handlePresent?: boolean }>
> {
  const host = spawn(process.execPath, ['--disallow-code-generation-from-strings', '--import', 'tsx', hostScript], {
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
  it('serves HTTP tools and provides a working no-codegen validator on the underlying SDK Server', async () => {
    const checks = await runServerHost();
    const byName = Object.fromEntries(checks.map(item => [item.check, item]));

    expect(byName['http-tool']?.result).toEqual({ echoed: 'hello' });
    expect(byName['elicit-valid']?.result).toEqual({
      action: 'accept',
      content: { name: 'Ada', count: 2 },
    });
    expect(byName['elicit-invalid']?.error).toMatch(/Elicitation response content does not match requested schema/);
    expect(byName['elicit-invalid']?.error).not.toMatch(/Code generation/);
    expect(byName['elicit-custom']?.result).toEqual({
      action: 'accept',
      content: { name: 'Ada', count: 'not-a-number' },
    });
    expect(byName['elicit-custom']?.calls).toBeGreaterThan(0);
    expect(byName['stdio-close-during-startup']?.handlePresent).toBe(false);
  }, 60_000);
});
