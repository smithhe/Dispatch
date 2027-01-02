const MAX_BUFFERED_INACTIVE_ROOMS = 20;
export const MAX_INACTIVE_ROOM_APPROVAL_EVENTS = 50;
export const MAX_TERMINAL_TURNS_PER_ROOM = 50;

/** Replaces one room's buffer, making it the most recent; an empty one is removed. */
export function withRoomBuffer<T>(
  buffers: Record<string, T[]>,
  roomId: string,
  buffer: T[],
): Record<string, T[]> {
  const { [roomId]: _previous, ...rest } = buffers;
  return buffer.length > 0 ? { ...rest, [roomId]: buffer } : rest;
}

/**
 * Trims every room but the open one to its newest `maxPerRoom` entries, and drops the
 * least recently updated rooms. Those rooms refetch their persisted state when opened.
 */
export function boundInactiveRoomBuffers<T>(
  buffers: Record<string, T[]>,
  activeRoomId: string | null,
  maxPerRoom: number,
): Record<string, T[]> {
  const inactiveIds = Object.keys(buffers).filter((id) => id !== activeRoomId);
  const evictedIds = new Set(inactiveIds.slice(0, -MAX_BUFFERED_INACTIVE_ROOMS));
  if (
    evictedIds.size === 0 &&
    inactiveIds.every((id) => buffers[id]!.length <= maxPerRoom)
  ) {
    return buffers;
  }
  return Object.fromEntries(
    Object.entries(buffers)
      .filter(([id]) => !evictedIds.has(id))
      .map(([id, buffer]) => [
        id,
        id === activeRoomId ? buffer : buffer.slice(-maxPerRoom),
      ]),
  );
}

/** Drops the given keys, returning the same object when none are present. */
export function omitKeys<T>(
  record: Record<string, T>,
  keys: ReadonlySet<string>,
): Record<string, T> {
  const entries = Object.entries(record);
  const kept = entries.filter(([key]) => !keys.has(key));
  return kept.length === entries.length ? record : Object.fromEntries(kept);
}
