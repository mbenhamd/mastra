import { MASTRA_RESOURCE_ID_KEY, MASTRA_THREAD_ID_KEY, RequestContext } from '../../request-context';

/**
 * The request context a guard processor hands to its own detection agent: the caller's, without the reserved thread and
 * resource IDs. A guard runs inside a run that holds the thread, so a detection call on that same thread would wait for
 * the run that waits for it.
 */
export function guardRequestContext(requestContext: RequestContext | undefined): RequestContext | undefined {
  if (!requestContext?.has(MASTRA_THREAD_ID_KEY) && !requestContext?.has(MASTRA_RESOURCE_ID_KEY)) {
    return requestContext;
  }
  return new RequestContext<unknown>(
    [...requestContext.entries()].filter(([key]) => key !== MASTRA_THREAD_ID_KEY && key !== MASTRA_RESOURCE_ID_KEY),
  );
}
