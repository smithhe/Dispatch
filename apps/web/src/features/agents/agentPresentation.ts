import type { OwnerAgentDetail, OwnerAgentStatus } from "../../types";

export function presenceBadgeClass(
  presence: OwnerAgentDetail["presence"],
): string {
  switch (presence) {
    case "busy":
      return "pill pill-running";
    case "idle":
      return "pill pill-done";
    case "offline":
      return "pill";
  }
}

export function formatPresenceLabel(
  presence: OwnerAgentDetail["presence"],
): string {
  switch (presence) {
    case "busy":
      return "Busy";
    case "idle":
      return "Idle";
    case "offline":
      return "Offline";
  }
}

export function formatAvailabilityLabel(status: OwnerAgentStatus): string {
  switch (status) {
    case "active":
      return "Active";
    case "paused":
      return "Paused";
    case "disabled":
      return "Disabled";
  }
}

export function formatElapsedCompact(startedAt?: string | null): string | null {
  if (!startedAt) return null;
  const ts = Date.parse(startedAt);
  if (Number.isNaN(ts)) return null;
  const mins = Math.max(0, Math.floor((Date.now() - ts) / 60_000));
  if (mins < 1) return "<1m";
  if (mins < 60) return `${mins}m`;
  const hrs = Math.floor(mins / 60);
  const remMins = mins % 60;
  return remMins > 0 ? `${hrs}h ${remMins}m` : `${hrs}h`;
}
