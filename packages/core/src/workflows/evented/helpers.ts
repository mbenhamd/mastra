/**
 * Helper functions for evented workflow execution.
 */

import { TripWire } from '../../agent/trip-wire';
import { MASTRA_AUTH_ORGANIZATION_KEY, MASTRA_AUTH_TOKEN_KEY } from '../../request-context';
import type { StepResult, WorkflowOptions } from '../types';
import type { Workflow } from '../workflow';
import type { ParentWorkflow, ProcessorArgs } from './workflow-event-processor';

/**
 * Whether this run's durable snapshot row is expected to exist — the axis
 * that makes an `{}` write result survivable. Top-level evented runs always
 * persist their initial record in `EventedRun.start`, so a missing row there
 * means deletion. A nested run's row exists only when the CHILD's own
 * `shouldPersistSnapshot` opted in at admission: `parentWorkflow.shouldPersistSnapshot`
 * describes the parent's snapshot, not this run's, so consulting it would
 * abandon transient children of durable parents (their first completed step
 * would halt without advancing, hanging the parent) and would let deleted
 * durable children of transient parents fall through as if opted out.
 *
 * Admission evaluates the predicate at two phases, so the check must mirror
 * both: the nested dispatcher evaluates it as `pending` to decide the
 * `initializeSnapshot` flag, and `processWorkflowStart` re-evaluates it as
 * `running` (`shouldInitializeSnapshot = pred('running') || initializeSnapshot`).
 * Re-evaluating only `running` misclassifies phase-dependent predicates such
 * as `({ workflowStatus }) => workflowStatus !== 'running'` — those create a
 * durable `pending` row at admission yet read as opted-out here, so a
 * subsequently deleted row would fall through as intentional.
 */
export function runExpectsPersistedRow(
  workflow: Workflow,
  parentWorkflow: ParentWorkflow | undefined,
  stepResults: Record<string, StepResult<any, any, any, any>> | undefined,
): boolean {
  if (parentWorkflow === undefined) return true;
  const shouldPersistSnapshot = workflow.options?.shouldPersistSnapshot;
  if (!shouldPersistSnapshot) return true;
  return (
    shouldPersistSnapshot({ stepResults: {}, workflowStatus: 'pending' }) ||
    shouldPersistSnapshot({ stepResults: stepResults ?? {}, workflowStatus: 'running' })
  );
}

/**
 * Keep authenticated selection live in events, but never recover it from a stored context.
 * The persisted copy also drops the framework bearer token (upstream #26638, `withoutAuthToken`),
 * keeps only what the workflow's `persistedRequestContext` bound allows (PF-6182), and
 * materializes persisted values as plain JSON — matching SQL stores and storage v2 headers so
 * live objects inside `RequestContext.toJSON()` entries (such as Harness v1's `abortSignal` and
 * callback functions) do not leak across the durable persistence / canonical-JSON boundary.
 */
export function getPersistedRequestContext(
  requestContext: Record<string, any>,
  workflow?: { options?: Pick<WorkflowOptions, 'persistedRequestContext'> },
): Record<string, any> {
  const withoutToken = withoutAuthToken(requestContext);
  const bound = workflow?.options?.persistedRequestContext;
  let persisted: Record<string, any>;
  if (!withoutToken || !Object.hasOwn(withoutToken, MASTRA_AUTH_ORGANIZATION_KEY)) {
    persisted = bound && withoutToken ? bound(withoutToken) : withoutToken;
  } else {
    const copy = { ...withoutToken };
    delete copy[MASTRA_AUTH_ORGANIZATION_KEY];
    persisted = bound ? bound(copy) : copy;
  }
  if (!persisted || typeof persisted !== 'object') {
    return persisted;
  }
  try {
    return JSON.parse(JSON.stringify(persisted));
  } catch {
    return persisted;
  }
}

/**
 * Returns a copy of a serialized request context without the framework-managed
 * bearer token. The token must never be persisted in durable snapshots (it is
 * only valid for the live request), matching DefaultExecutionEngine.serializeRequestContext.
 */
export function withoutAuthToken<T extends Record<string, any> | undefined>(requestContext: T): T {
  if (!requestContext || !(MASTRA_AUTH_TOKEN_KEY in requestContext)) {
    return requestContext;
  }
  const { [MASTRA_AUTH_TOKEN_KEY]: _authToken, ...rest } = requestContext;
  return rest as T;
}

export function restoreLiveRequestContext(
  stored: Record<string, unknown> | undefined,
  live: Record<string, unknown>,
): Record<string, unknown> {
  const restored = { ...withoutAuthToken(stored ?? live) };
  if (MASTRA_AUTH_TOKEN_KEY in live) restored[MASTRA_AUTH_TOKEN_KEY] = live[MASTRA_AUTH_TOKEN_KEY];
  // PF-6182: the authenticated organization stays live in events and is never
  // recovered from a stored context (getPersistedRequestContext drops it).
  delete restored[MASTRA_AUTH_ORGANIZATION_KEY];
  if (Object.hasOwn(live, MASTRA_AUTH_ORGANIZATION_KEY)) {
    restored[MASTRA_AUTH_ORGANIZATION_KEY] = live[MASTRA_AUTH_ORGANIZATION_KEY];
  }
  return restored;
}

const NON_REDELIVERABLE = Symbol.for('mastra.evented.nonRedeliverable');

/**
 * Marks an error as deterministic (for example a throwing user callback), so the
 * evented processor fails the workflow on the first delivery instead of having
 * the transport redeliver the event and rerun the callback.
 */
export function markNonRedeliverable<T extends Error>(error: T): T {
  Object.defineProperty(error, NON_REDELIVERABLE, { value: true });
  return error;
}

export function isNonRedeliverable(error: unknown): boolean {
  return typeof error === 'object' && error !== null && (error as any)[NON_REDELIVERABLE] === true;
}

/** Errors that rejected a run's start before its dispatch. Kept apart from the errors, so a frozen one counts too. */
const undispatchedErrors = new WeakSet<object>();

/**
 * Marks an error that rejected a run's start before its `workflow.start` event was published. No worker got the run,
 * so a caller that leaves the run's end to the workers has to end it itself. A non-object error cannot be marked.
 */
export function markUndispatched(error: unknown): void {
  if (typeof error === 'object' && error !== null) undispatchedErrors.add(error);
}

/** Whether `error` rejected a run's start before any worker got the run. See {@link markUndispatched}. */
export function isUndispatched(error: unknown): boolean {
  return typeof error === 'object' && error !== null && undispatchedErrors.has(error);
}

/**
 * Carries the run to fail when it can differ from the run of the event being handled:
 * a loop condition runs while handling its nested body's `workflow.end`.
 */
export class RunFailure extends Error {
  declare readonly run: Omit<ProcessorArgs, 'workflow'>;

  constructor(
    readonly error: Error,
    run: Omit<ProcessorArgs, 'workflow'>,
  ) {
    super(error.message, { cause: error });
    this.name = 'RunFailure';
    // Non-enumerable so loggers don't serialize the request context (auth token) and step results.
    Object.defineProperty(this, 'run', { value: run, enumerable: false });
  }
}

/**
 * Interface for tripwire chunks in the stream.
 * These chunks are emitted when a processor triggers a tripwire.
 */
export interface TripwireChunk {
  type: 'tripwire';
  payload: {
    reason: string;
    retry?: boolean;
    metadata?: unknown;
    processorId?: string;
  };
}

/**
 * Type guard to check if a chunk is a tripwire chunk.
 * @param chunk - The chunk to check
 * @returns True if the chunk is a TripwireChunk
 */
export function isTripwireChunk(chunk: unknown): chunk is TripwireChunk {
  return (
    chunk !== null && typeof chunk === 'object' && 'type' in chunk && chunk.type === 'tripwire' && 'payload' in chunk
  );
}

/**
 * Creates a TripWire error from a tripwire chunk.
 * @param chunk - The tripwire chunk from the stream
 * @returns A TripWire error instance
 */
export function createTripWireFromChunk(chunk: TripwireChunk): TripWire {
  const { payload } = chunk;
  return new TripWire(
    payload.reason || 'Agent tripwire triggered',
    {
      retry: payload.retry,
      metadata: payload.metadata,
    },
    payload.processorId,
  );
}

/**
 * Extracts text delta from a stream chunk, handling V1 vs V2 differences.
 *
 * V1 (AI SDK v4): Uses `chunk.textDelta` for raw text
 * V2 (AI SDK v5): Uses `chunk.payload.text` for normalized text
 *
 * @param chunk - The stream chunk
 * @param isV2Model - Whether this is a V2 model (uses normalized payload)
 * @returns The text delta string, or undefined if not a text-delta chunk
 */
export function getTextDeltaFromChunk(
  chunk: { type: string; textDelta?: string; payload?: { text?: string } },
  isV2Model: boolean,
): string | undefined {
  if (chunk.type !== 'text-delta') {
    return undefined;
  }
  return isV2Model ? chunk.payload?.text : chunk.textDelta;
}

/**
 * Parameters for resolving the current workflow state.
 */
export interface ResolveStateParams {
  /** State from a step result (highest priority). Uses `any` to accommodate various StepResult types. */
  stepResult?: unknown;
  /** State from all step results */
  stepResults?: { __state?: Record<string, unknown> };
  /** State passed directly */
  state?: Record<string, unknown>;
}

/**
 * Resolves the current workflow state from multiple potential sources.
 * Priority order: stepResult.__state > stepResults.__state > state > empty object
 *
 * @param params - The state sources to check
 * @returns The resolved state object
 */
export function resolveCurrentState(params: ResolveStateParams): Record<string, unknown> {
  const { stepResult, stepResults, state } = params;
  return (stepResult as any)?.__state ?? stepResults?.__state ?? state ?? {};
}
