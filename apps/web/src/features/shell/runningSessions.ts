import type { OrgChatStreamEvent } from "../../types";

export function deriveRunningStateFromOrgEvent(
  event: OrgChatStreamEvent,
): boolean | null {
  if (event.kind === "turn_steered") {
    return true;
  }
  if (event.kind === "approval_requested") {
    return false;
  }
  switch (event.turn_status) {
    case "queued":
    case "running":
      return true;
    case "completed":
    case "interrupted":
    case "failed":
    case "unavailable":
      return false;
    default:
      break;
  }
  switch (event.kind) {
    case "turn_queued":
    case "turn_started":
    case "turn_running":
      return true;
    case "turn_completed":
    case "turn_interrupted":
    case "turn_failed":
      return false;
    case "session_snapshot":
      return false;
    default:
      return null;
  }
}
