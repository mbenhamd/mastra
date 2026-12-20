import type { SettledToolCallTerminal } from './output';

/** The call a tool terminal the loop published came from, and the terminal's type, as the loop made it. */
export type ToolTerminalSource = { toolCallId: string; type: SettledToolCallTerminal };

/**
 * Per terminal chunk the loop publishes (a tool result, tool error or decline), the call it came from. Bound before
 * the run's output processors see the chunk and carried to a part a processor returns in its place, so nothing they
 * do to the part's content reaches it. Kept out of band, as `produced-at` is.
 */
const toolTerminalSources = new WeakMap<object, ToolTerminalSource>();

export function bindToolTerminalSource(chunk: object, source: ToolTerminalSource): void {
  toolTerminalSources.set(chunk, source);
}

export function getToolTerminalSource(part: unknown): ToolTerminalSource | undefined {
  return part && typeof part === 'object' ? toolTerminalSources.get(part) : undefined;
}

const toolTerminalTypes: ReadonlySet<unknown> = new Set<SettledToolCallTerminal>([
  'tool-result',
  'tool-error',
  'tool-output-denied',
]);

/**
 * Whether a tool terminal settles another call, or settles it otherwise, than the terminal it came from: a processor
 * gave one call's terminal another call's id, or another terminal type. Such a part ends no call. A part with no
 * recorded source (not made by the loop) claims nothing this can check, and a part that is no tool terminal settles
 * no call.
 */
export function misattributesToolTerminal(part: unknown): boolean {
  const source = getToolTerminalSource(part);
  if (!source) return false;
  const typed = part as { type?: unknown; payload?: { toolCallId?: unknown } };
  if (!toolTerminalTypes.has(typed.type)) return false;
  return typed.type !== source.type || typed.payload?.toolCallId !== source.toolCallId;
}
