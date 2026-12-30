/** Number of `--comms-speaker-N` palette slots in tokens.css. */
export const COMMS_SPEAKER_SLOT_COUNT = 7;

/**
 * Gives each agent in a room a color slot (1-based). Pass ids in roster order
 * first: the roster only appends, so an invite never recolors earlier agents.
 * Slots repeat only once a room has more agents than slots.
 */
export function assignSpeakerSlots(
  agentIds: Iterable<string | null | undefined>,
): Map<string, number> {
  const slots = new Map<string, number>();
  for (const id of agentIds) {
    if (id && !slots.has(id)) {
      slots.set(id, (slots.size % COMMS_SPEAKER_SLOT_COUNT) + 1);
    }
  }
  return slots;
}
