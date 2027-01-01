import type { CommsRoomSummary } from "../types";

/** The owner has to act: the room is stopped, or an agent awaits an answer or approval. */
export function roomNeedsAttention(room: CommsRoomSummary): boolean {
  switch (room.status) {
    case "needs_owner_input":
    case "paused":
      return true;
    case "active":
      return (
        (room.pending_question_count ?? 0) > 0 ||
        (room.pending_approval_count ?? 0) > 0
      );
    case "closed":
      return false;
  }
}
