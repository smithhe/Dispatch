import type { TicketStage } from "../../types";

export function formatElapsedShort(iso: string): string {
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) {
    return "";
  }
  const diffSecs = Math.max(0, Math.floor((Date.now() - ts) / 1000));
  if (diffSecs < 60) return "<1m";
  const diffMins = Math.floor(diffSecs / 60);
  if (diffMins < 60) return `${diffMins}m`;
  const hours = Math.floor(diffMins / 60);
  const mins = diffMins % 60;
  if (hours < 24) {
    return mins > 0 ? `${hours}h ${mins}m` : `${hours}h`;
  }
  const days = Math.floor(hours / 24);
  return `${days}d`;
}

export function agentInitials(name: string): string {
  const [first, second] = name.trim().split(/\s+/).filter(Boolean);
  if (!first) return "?";
  if (!second) return first.slice(0, 2).toUpperCase();
  return `${first.charAt(0)}${second.charAt(0)}`.toUpperCase();
}

export function stageSegmentClass(stage: TicketStage): string {
  switch (stage) {
    case "backlog":
      return "stage-seg-backlog";
    case "ready":
      return "stage-seg-ready";
    case "in_progress":
      return "stage-seg-progress";
    case "blocked":
      return "stage-seg-blocked";
    case "in_review":
      return "stage-seg-review";
    case "done":
      return "stage-seg-done";
  }
}
