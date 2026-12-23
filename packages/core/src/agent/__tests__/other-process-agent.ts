import { AsyncLocalStorage } from 'node:async_hooks';
import { vi } from 'vitest';

import type { Agent } from '../agent';
import { AgentThreadStreamRuntime, agentThreadStreamRuntime } from '../thread-stream-runtime';

/**
 * `agent` as another process has it, for a test that stands in for that process with its own `runtime`.
 *
 * Agents run on the process-wide `agentThreadStreamRuntime`, so a run `runtime` starts on a shared agent would register
 * there, under another lease owner than the one `runtime` took the thread with, and be refused. Runs started through the
 * returned agent use `runtime` instead. Undo with `vi.restoreAllMocks()` or the returned `restore`.
 */
export function agentInOtherProcess<T extends Agent<any, any, any, any>>(agent: T, runtime: AgentThreadStreamRuntime) {
  const runningIn = new AsyncLocalStorage<AgentThreadStreamRuntime>();
  const spies = Object.entries(Object.getOwnPropertyDescriptors(AgentThreadStreamRuntime.prototype)).flatMap(
    ([name, { value: method }]) =>
      typeof method === 'function' && name !== 'constructor'
        ? vi
            .spyOn(agentThreadStreamRuntime as any, name)
            .mockImplementation((...args: unknown[]) =>
              method.apply(runningIn.getStore() ?? agentThreadStreamRuntime, args),
            )
        : [],
  );
  const forwardedMethods = new Set<PropertyKey>([
    'stream',
    'generate',
    'resumeStream',
    'approveToolCall',
    'declineToolCall',
    'resumeGenerate',
    'approveToolCallGenerate',
    'declineToolCallGenerate',
    'sendSignal',
    'queueMessage',
    'subscribeToThread',
  ]);
  const other = new Proxy(agent, {
    get(target, property) {
      const value: any = Reflect.get(target, property, target);
      if (forwardedMethods.has(property)) {
        return (...args: unknown[]) => runningIn.run(runtime, () => value.apply(target, args));
      }
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  return { agent: other, restore: () => spies.forEach(spy => spy.mockRestore()) };
}
