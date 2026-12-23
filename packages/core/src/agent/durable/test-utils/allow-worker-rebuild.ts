import { vi } from 'vitest';

/**
 * Starts the agent's runs without the `registry-required` marker. A DurableAgent run may only be executed by a
 * process that prepared or recovered it, so a worker new to the run refuses it
 * (`DURABLE_AGENT_RUNTIME_REGISTRY_MISSING`). Inputs without the marker are rebuilt on such a worker; use this
 * for cases about what that worker does.
 */
export function allowWorkerRebuild<T extends object>(agent: T): T {
  const target = agent as unknown as { executeWorkflow(runId: string, input: object): Promise<unknown> };
  const execute = target.executeWorkflow.bind(agent);
  vi.spyOn(target, 'executeWorkflow').mockImplementation((runId, input) =>
    execute(runId, Object.assign(input, { runtimeResolution: undefined })),
  );
  return agent;
}
