import type {
  CommsParticipantItem,
  CommsRoomKind,
  CommsRoomStatus,
  CommsRoomSummary,
} from "../../types";

/** Turns the server adds when an owner continues a room that hit its limit. */
export const CONTINUE_TURN_INCREMENT = 20;

export function isRoomTurnLimitHit(room: CommsRoomSummary): boolean {
  return room.status === "paused" && room.turn_count >= room.turn_limit;
}

export function formatRoomKindLabel(kind: CommsRoomKind): string {
  return kind === "cross_team" ? "Cross-Team" : "Intra-Team";
}

export function formatRoomStatusLabel(status: CommsRoomStatus): string {
  switch (status) {
    case "active":
      return "Active";
    case "paused":
      return "Paused";
    case "needs_owner_input":
      return "Needs Owner Input";
    case "closed":
      return "Closed";
  }
}

export function roomStatusPillClass(status: CommsRoomStatus): string {
  switch (status) {
    case "active":
      return "pill pill-running";
    case "paused":
    case "needs_owner_input":
      return "pill pill-blocked";
    case "closed":
      return "pill";
  }
}

export function formatInviteProvenance(participant: CommsParticipantItem): string {
  if (participant.invited_by_owner) {
    return "Owner";
  }
  if (participant.invited_by_agent_name) {
    return `Invited by ${participant.invited_by_agent_name}`;
  }
  return "Participant";
}
