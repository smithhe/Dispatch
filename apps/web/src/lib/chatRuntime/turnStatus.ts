import type { ChatTurnStatus } from "../../types";

export type DerivedTurnStatus = ChatTurnStatus | "awaiting_approval";

export function isTerminalTurnStatus(status: DerivedTurnStatus | undefined): boolean {
  return (
    status === "completed" ||
    status === "interrupted" ||
    status === "failed" ||
    status === "unavailable"
  );
}
