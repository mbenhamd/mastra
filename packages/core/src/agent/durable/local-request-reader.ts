import { LOCAL_MODEL_REQUEST_KEY } from '../../loop/run-scope-keys';
import type { Mastra } from '../../mastra';
import { createRunScope } from '../../mastra/run-scope';

import { getRunRegistryEntry } from './run-registry';
import type { RunRegistryEntry } from './types';

/**
 * Reads the model request that this process's steps last sent for the run. The request stays in the run's
 * in-process scope, so it never reaches storage or the event stream. Reads `undefined` once the run's entry is
 * replaced, another claim holds the entry, or this claim is lost.
 *
 * Call it after the claim is set on `entry`, and before a registry copies the entry.
 */
export function createLocalRequestReader(runId: string, entry: RunRegistryEntry, mastra: Mastra | undefined) {
  const scope = (entry.runScope ??= createRunScope());
  scope.delete(LOCAL_MODEL_REQUEST_KEY);
  const fence = entry.executionFence;
  return () => {
    const current = getRunRegistryEntry(runId, mastra);
    if (current?.runScope !== scope || current.executionFence !== fence || fence?.isLost()) return undefined;
    return scope.get(LOCAL_MODEL_REQUEST_KEY);
  };
}
