import { expect } from 'vitest';
import type { ChunkType } from '../../../stream/types';

/**
 * PF-2040 (PF-6640 sync): durable tool surfaces must stay reconstructible from the registered agent, so
 * every durable-style engine refuses an input processor (or `prepareStep`) that adds or replaces an
 * executable tool, before the model runs with the changed surface.
 */
export function expectDurableToolSurfaceRefusal(
  chunks: readonly ChunkType[] | undefined,
  toolName: string,
  change: 'add' | 'replace',
): void {
  const messages = (chunks ?? []).flatMap(chunk =>
    chunk.type === 'error' ? [String((chunk.payload?.error as { message?: unknown } | undefined)?.message ?? '')] : [],
  );
  expect(messages).toEqual([
    expect.stringContaining(`Durable input processors cannot ${change} executable tool "${toolName}"`),
  ]);
}
