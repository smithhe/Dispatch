import type { RuntimeKind, TicketStage } from "../types";

export const RUNTIME_LABELS: Record<RuntimeKind, string> = {
  codex: "Codex",
  cursor_cloud: "CursorCloud",
  antigravity: "Antigravity",
};

export function formatRuntimeLabel(runtime: string): string {
  if (runtime in RUNTIME_LABELS) {
    return RUNTIME_LABELS[runtime as RuntimeKind];
  }
  return runtime;
}

export const STAGE_LABELS: Record<TicketStage, string> = {
  backlog: "Backlog",
  ready: "Ready",
  in_progress: "In Progress",
  blocked: "Blocked",
  in_review: "In Review",
  done: "Done",
};

export function formatStageLabel(stage: TicketStage): string {
  return STAGE_LABELS[stage];
}

export function stagePillClass(stage: TicketStage): string {
  switch (stage) {
    case "in_progress":
      return "pill pill-running";
    case "blocked":
      return "pill pill-blocked";
    case "in_review":
      return "pill pill-review";
    case "done":
      return "pill pill-done";
    default:
      return "pill";
  }
}

export function outcomePillClass(outcome: string): string {
  switch (outcome) {
    case "running":
      return "pill pill-running";
    case "cancelling":
    case "unknown_hold":
      return "pill pill-blocked";
    case "completed":
      return "pill pill-done";
    case "failed":
    case "cancelled":
      return "pill pill-stopped";
    default:
      return "pill";
  }
}

export function formatRelativeTime(iso: string): string {
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) {
    return iso;
  }
  const diffSecs = Math.max(0, Math.floor((Date.now() - ts) / 1000));
  if (diffSecs < 60) return `${diffSecs}s ago`;
  const diffMins = Math.floor(diffSecs / 60);
  if (diffMins < 60) return `${diffMins}m ago`;
  const diffHours = Math.floor(diffMins / 60);
  if (diffHours < 24) return `${diffHours}h ago`;
  const diffDays = Math.floor(diffHours / 24);
  return `${diffDays}d ago`;
}
