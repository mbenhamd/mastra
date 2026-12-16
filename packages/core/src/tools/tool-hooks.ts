import { isApprovalExempt, markApprovalExempt } from './toolchecks';
import type { CoreTool, MastraToolInvocationOptions, ToolHooks } from './types';

type ToolExecute = NonNullable<CoreTool['execute']>;

type ToolHookWrapperState = {
  originalExecute: ToolExecute;
  originalReceiver: CoreTool;
  beforeToolCall: ToolHooks['beforeToolCall'];
  afterToolCall: ToolHooks['afterToolCall'];
  toolName: string;
  agentId: string;
  agentName: string;
};

const TOOL_HOOK_WRAPPER_STATE = Symbol('mastra.toolHookWrapperState');

/**
 * Non-enumerable symbol stamped onto a Mastra tool's execution context when the
 * outer tool runs inside agent tool hooks, allowing composite tools (such as
 * Code Mode) to apply the exact same active hook binding to nested tool calls.
 *
 * @internal
 */
export const NESTED_TOOL_HOOK_WRAPPER = Symbol.for('mastra.tool.nestedHookWrapper');

export type NestedToolHookWrapper = (toolName: string, tool: CoreTool) => CoreTool;

const activeNestedHookWrappers = new WeakMap<object, NestedToolHookWrapper>();

/**
 * Returns the active nested-tool hook wrapper associated with an invocation
 * options object, if any.
 *
 * @internal
 */
export function getNestedToolHookWrapper(context: unknown): NestedToolHookWrapper | undefined {
  return context !== null && typeof context === 'object' ? activeNestedHookWrappers.get(context) : undefined;
}

/** A spread drops the non-enumerable approval-exemption marker (upstream #27296); carry it over. */
function withApprovalExemption(source: CoreTool, clone: CoreTool): CoreTool {
  if (isApprovalExempt(source)) markApprovalExempt(clone);
  return clone;
}

type HookWrappedExecute = ToolExecute & {
  [TOOL_HOOK_WRAPPER_STATE]?: ToolHookWrapperState;
};

/**
 * Returns the receiver retained by a hook wrapper without invoking a tool
 * accessor. Replacement-surface fences use this to protect the executable
 * object graph hidden behind the wrapper closure.
 *
 * @internal
 */
export function getToolHookSnapshotTarget(tool: object): CoreTool | undefined {
  const executeDescriptor = Object.getOwnPropertyDescriptor(tool, 'execute');
  if (!executeDescriptor || !('value' in executeDescriptor) || typeof executeDescriptor.value !== 'function') {
    return undefined;
  }

  return (executeDescriptor.value as HookWrappedExecute)[TOOL_HOOK_WRAPPER_STATE]?.originalReceiver;
}

/**
 * Removes the agent hook layer before tools are exposed to input processors.
 * Processors can then decorate an existing executor without closing over an
 * already-hooked function that would fire again after the final surface is
 * wrapped.
 *
 * @internal
 */
export function unwrapToolsFromHooks(tools: Record<string, CoreTool>): Record<string, CoreTool> {
  let changed = false;
  const entries = Object.entries(tools).map(([toolName, tool]) => {
    const execute = tool.execute as HookWrappedExecute | undefined;
    const state = execute?.[TOOL_HOOK_WRAPPER_STATE];
    if (!state) return [toolName, tool] as const;

    changed = true;
    return [
      toolName,
      withApprovalExemption(tool, {
        ...tool,
        execute: state.originalExecute.bind(state.originalReceiver) as ToolExecute,
      }),
    ] as const;
  });

  return changed ? Object.fromEntries(entries) : tools;
}

function hasSameHookBinding(
  state: ToolHookWrapperState,
  toolName: string,
  hooks: ToolHooks,
  metadata: { agentId: string; agentName: string },
): boolean {
  return (
    state.beforeToolCall === hooks.beforeToolCall &&
    state.afterToolCall === hooks.afterToolCall &&
    state.toolName === toolName &&
    state.agentId === metadata.agentId &&
    state.agentName === metadata.agentName
  );
}

function wrapToolWithHooks(
  toolName: string,
  tool: CoreTool,
  hooks: ToolHooks,
  metadata: { agentId: string; agentName: string },
): CoreTool {
  if (typeof tool.execute !== 'function') return tool;

  const currentExecute = tool.execute as HookWrappedExecute;
  const currentState = currentExecute[TOOL_HOOK_WRAPPER_STATE];
  if (currentState && hasSameHookBinding(currentState, toolName, hooks, metadata)) {
    return tool;
  }

  // A processor may shallow-clone an existing tool. Keep the marker on the
  // execute function so that clone retains the binding, and unwrap before
  // applying a changed run-level hook instead of nesting hook invocations.
  const originalExecute = currentState?.originalExecute ?? currentExecute;
  const originalReceiver = currentState?.originalReceiver ?? tool;
  const wrapNestedTool: NestedToolHookWrapper = (nestedToolName, nestedTool) =>
    wrapToolWithHooks(nestedToolName, nestedTool, hooks, metadata);
  const wrappedExecute: HookWrappedExecute = async (input: unknown, context: MastraToolInvocationOptions) => {
    const hookContext = {
      toolName,
      input,
      context,
      metadata,
    };
    const beforeResult = await hooks.beforeToolCall?.(hookContext);
    if (beforeResult?.proceed === false) {
      return beforeResult.output;
    }

    let output: unknown;
    const hasObjectContext = context !== null && typeof context === 'object';
    const previousNestedWrapper = hasObjectContext ? activeNestedHookWrappers.get(context) : undefined;
    if (hasObjectContext) activeNestedHookWrappers.set(context, wrapNestedTool);
    try {
      output = await originalExecute.call(originalReceiver, input, context);
    } catch (error) {
      if (hasObjectContext) {
        if (previousNestedWrapper) activeNestedHookWrappers.set(context, previousNestedWrapper);
        else activeNestedHookWrappers.delete(context);
      }
      await hooks.afterToolCall?.({ ...hookContext, output, error });
      throw error;
    }
    if (hasObjectContext) {
      if (previousNestedWrapper) activeNestedHookWrappers.set(context, previousNestedWrapper);
      else activeNestedHookWrappers.delete(context);
    }

    await hooks.afterToolCall?.({ ...hookContext, output });
    return output;
  };

  Object.defineProperty(wrappedExecute, TOOL_HOOK_WRAPPER_STATE, {
    value: {
      originalExecute,
      originalReceiver,
      beforeToolCall: hooks.beforeToolCall,
      afterToolCall: hooks.afterToolCall,
      toolName,
      agentId: metadata.agentId,
      agentName: metadata.agentName,
    } satisfies ToolHookWrapperState,
  });

  return withApprovalExemption(tool, {
    ...tool,
    execute: wrappedExecute,
  });
}

/**
 * Applies agent tool hooks to the final executable tool surface.
 *
 * Reapplying the same binding is idempotent, including after a processor
 * shallow-clones a tool object. A changed executor is treated as a replacement
 * and receives the effective hook binding exactly once. An empty effective
 * binding removes any wrapper retained from an earlier execution segment.
 *
 * @internal
 */
export function wrapToolsWithHooks(
  tools: Record<string, CoreTool>,
  hooks: ToolHooks | undefined,
  metadata: { agentId: string; agentName: string },
): Record<string, CoreTool> {
  if (!hooks?.beforeToolCall && !hooks?.afterToolCall) return unwrapToolsFromHooks(tools);

  return Object.fromEntries(
    Object.entries(tools).map(([toolName, tool]) => [toolName, wrapToolWithHooks(toolName, tool, hooks, metadata)]),
  );
}

/**
 * Re-applies the hook binding an earlier execution segment wrapped `previous` with onto
 * `replacement`, or removes any binding when `previous` carried none.
 *
 * A same-process resume replaces the step tools with the resuming call's tools (upstream
 * #26686, so they close over the resume call's request context), but the suspended call
 * belongs to the segment that produced it and keeps that segment's hooks. Fresh calls of the
 * resumed segment are rebound to its own hooks when the next model step wraps its tools.
 *
 * @internal
 */
export function retainToolHookBinding(toolName: string, replacement: CoreTool, previous: CoreTool): CoreTool {
  const previousState = (previous.execute as HookWrappedExecute | undefined)?.[TOOL_HOOK_WRAPPER_STATE];
  const [unwrapped] = Object.values(unwrapToolsFromHooks({ [toolName]: replacement }));
  if (!previousState || !unwrapped) return unwrapped ?? replacement;
  return wrapToolWithHooks(
    toolName,
    unwrapped,
    { beforeToolCall: previousState.beforeToolCall, afterToolCall: previousState.afterToolCall },
    { agentId: previousState.agentId, agentName: previousState.agentName },
  );
}
