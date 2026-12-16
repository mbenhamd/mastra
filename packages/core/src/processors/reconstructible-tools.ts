import type { RequestContext } from '../request-context';

/**
 * Fork (PF-2586): durable runs fence their tool surface (PF-2040). An input processor may narrow the tools a
 * step shows but never add one, because the tool step can run on another worker, which only has the tools it
 * can rebuild. An input processor that has to offer a tool implements this factory instead: the durable model
 * step adds the factory's tools before the fence, and a tool step on a worker without them rebuilds them from
 * the same factory. The processor itself then only keeps or removes them.
 *
 * @internal
 */
export const RECONSTRUCTIBLE_PROCESSOR_TOOLS: unique symbol = Symbol.for('mastra.processor.reconstructibleTools');

/** What a processor's tool factory gets. */
export interface ReconstructibleProcessorToolsArgs {
  requestContext: RequestContext | undefined;
  /** The processor's own state for the run, when this process holds it. */
  state?: Record<string, unknown>;
}

/** An input processor that offers tools every durable worker can rebuild. */
export interface ReconstructibleProcessorToolsFactory {
  [RECONSTRUCTIBLE_PROCESSOR_TOOLS](
    args: ReconstructibleProcessorToolsArgs,
  ): Promise<Record<string, unknown> | undefined>;
}

/** The tools the given processors' factories offer for this run, by name. Later processors win a name. */
export async function reconstructibleProcessorTools(
  processors: readonly unknown[] | undefined,
  requestContext: RequestContext | undefined,
  stateOf?: (processorId: string) => Record<string, unknown> | undefined,
): Promise<Record<string, unknown>> {
  const tools: Record<string, unknown> = {};
  for (const processor of processors ?? []) {
    if (!processor || typeof processor !== 'object') continue;
    const factory = (processor as Partial<ReconstructibleProcessorToolsFactory>)[RECONSTRUCTIBLE_PROCESSOR_TOOLS];
    if (typeof factory !== 'function') continue;
    const id = (processor as { id?: unknown }).id;
    const offered = await factory.call(processor, {
      requestContext,
      state: typeof id === 'string' ? stateOf?.(id) : undefined,
    });
    if (offered) Object.assign(tools, offered);
  }
  return tools;
}
