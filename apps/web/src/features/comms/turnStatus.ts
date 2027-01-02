import type { CommsTurnItem } from "../../types";

export type NoticeTurnStatus = "failed" | "interrupted" | "cancelled";
export type NoticeJumpKind = NoticeTurnStatus | "approval" | "question";
export type EndedTurnStatus = NoticeTurnStatus | "completed";

/** How a turn ended, by the event that says so. */
export const TURN_END_EVENTS: Record<string, EndedTurnStatus | undefined> = {
  turn_completed: "completed",
  turn_failed: "failed",
  turn_interrupted: "interrupted",
  turn_cancelled: "cancelled",
};

export const TURN_NOTICES: Record<
  NoticeTurnStatus,
  { label: string; pillClass: string; fallbackText: string }
> = {
  failed: {
    label: "Failed",
    pillClass: "pill pill-stopped",
    fallbackText: "Agent turn failed before posting a response.",
  },
  interrupted: {
    label: "Interrupted",
    pillClass: "pill pill-blocked",
    fallbackText: "Agent turn was interrupted before it finished.",
  },
  cancelled: {
    label: "Cancelled",
    pillClass: "pill",
    fallbackText: "Agent turn was cancelled.",
  },
};

export function isTerminalTurnStatus(status: CommsTurnItem["status"]): boolean {
  return (
    status === "completed" ||
    status === "failed" ||
    status === "interrupted" ||
    status === "cancelled"
  );
}
