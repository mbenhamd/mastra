import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execPath } from 'node:process';
import { PassThrough } from 'node:stream';
import { noopLogger } from '@mastra/core/logger';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const mocks = vi.hoisted(() => ({
  execa: vi.fn(),
}));

vi.mock('execa', () => ({
  execa: mocks.execa,
}));

import { createChildProcessLogger } from './log.js';

function successfulSubprocess() {
  return Object.assign(Promise.resolve({ exitCode: 0 }), {
    stdout: new PassThrough(),
    stderr: new PassThrough(),
  });
}

describe('createChildProcessLogger', () => {
  const logger = {
    info: vi.fn(),
    error: vi.fn(),
  };

  beforeEach(() => {
    vi.clearAllMocks();
    mocks.execa.mockReturnValue(successfulSubprocess());
  });

  it('executes one program with discrete arguments and no shell', async () => {
    const run = createChildProcessLogger({ logger: logger as never, root: '/project path' });
    const argument = 'package; $(not-a-command) & still-data';

    await expect(
      run({
        cmd: 'pnpm',
        args: ['add', argument],
        env: { PATH: '/bin' },
      }),
    ).resolves.toEqual({ success: true });

    expect(mocks.execa).toHaveBeenCalledWith('pnpm', ['add', argument], {
      cwd: '/project path',
      env: { PATH: '/bin' },
      buffer: false,
      extendEnv: false,
      shell: false,
      stdin: 'ignore',
      stdout: 'pipe',
      stderr: 'pipe',
      detached: process.platform !== 'win32',
    });
  });

  it('logs allowlisted process status and throws a credential-safe failure', async () => {
    const failure = Object.assign(new Error('process failed with https://user:SECRET@example.invalid/pkg'), {
      command: 'npm install https://user:SECRET@example.invalid/pkg',
      escapedCommand: 'npm install https://user:SECRET@example.invalid/pkg',
      exitCode: 7,
      signal: 'SIGTERM',
      timedOut: true,
      isCanceled: false,
    });
    const subprocess = Object.assign(Promise.reject(failure), {
      stdout: new PassThrough(),
      stderr: new PassThrough(),
    });
    mocks.execa.mockReturnValue(subprocess);
    const run = createChildProcessLogger({ logger: logger as never, root: '/project' });

    const result = run({ cmd: 'npm', args: ['install'], env: { PATH: '/bin' } });

    await expect(result).rejects.toMatchObject({
      name: 'ChildProcessError',
      message: 'Package manager process failed',
      exitCode: 7,
      signal: 'SIGTERM',
      timedOut: true,
      isCanceled: false,
    });
    await expect(result).rejects.not.toBe(failure);

    expect(logger.error).toHaveBeenCalledWith('Process failed', {
      error: {
        name: 'Error',
        exitCode: 7,
        signal: 'SIGTERM',
        timedOut: true,
        isCanceled: false,
      },
    });
    expect(JSON.stringify(logger.error.mock.calls)).not.toContain('SECRET');
    await expect(
      result.catch(error => JSON.stringify(error, Object.getOwnPropertyNames(error))),
    ).resolves.not.toContain('SECRET');
  });
});

describe('package manager process execution', () => {
  const dirs: string[] = [];

  beforeEach(async () => {
    const { execa } = await vi.importActual<typeof import('execa')>('execa');
    mocks.execa.mockImplementation(execa);
  });

  afterEach(async () => {
    await Promise.all(dirs.splice(0).map(dir => rm(dir, { recursive: true, force: true })));
  });

  async function tempDir() {
    const dir = await mkdtemp(join(tmpdir(), 'mastra-cp-logger-'));
    dirs.push(dir);
    return dir;
  }

  it('passes shell metacharacters and paths through to the binary verbatim without running them', async () => {
    const root = await tempDir();
    const hostile = ['out dir;touch pwned', '$(touch pwned)', '`touch pwned`', 'a && touch pwned', 'a | touch pwned'];
    const args = [...hostile, "O'Brien out\\", 'scope-utilities-%v.tgz', 'プロジェクト/out'];
    const info = vi.fn();
    const run = createChildProcessLogger({ logger: { info, error: vi.fn() } as never, root });

    await expect(
      run({
        cmd: execPath,
        args: ['-p', 'JSON.stringify(process.argv.slice(1))', ...args],
        env: { PATH: process.env.PATH! },
      }),
    ).resolves.toEqual({ success: true });
    expect(info).toHaveBeenCalledWith(JSON.stringify(args));
    expect(await readdir(root)).toEqual([]);
  });

  it('rejects with the exit code when the binary fails', async () => {
    const root = await tempDir();
    const run = createChildProcessLogger({ logger: noopLogger, root });

    await expect(
      run({ cmd: execPath, args: ['-e', 'process.exit(3)'], env: { PATH: process.env.PATH! } }),
    ).rejects.toMatchObject({ name: 'ChildProcessError', exitCode: 3 });
  });
});
