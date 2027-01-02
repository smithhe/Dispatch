import type { ActionType } from "../../types";

export function formatActionLabel(action: ActionType): string {
  return action.replace(/_/g, " ");
}

export function gaugeTone(ratio: number): "" | "warn" | "danger" {
  if (ratio >= 0.95) return "danger";
  if (ratio >= 0.75) return "warn";
  return "";
}

export function clampPercent(current: number, limit: number): number {
  if (limit <= 0) return 0;
  return Math.min(100, Math.max(0, Math.round((current / limit) * 100)));
}

export function formatProjectStatusLabel(status: string): string {
  switch (status) {
    case "active":
      return "Active";
    case "paused":
      return "Paused";
    case "completed":
      return "Completed";
    case "cancelled":
      return "Cancelled";
    default:
      return status.charAt(0).toUpperCase() + status.slice(1);
  }
}

export function projectStatusPillClass(status: string, stopped: boolean): string {
  if (stopped) return "pill pill-stopped";
  switch (status) {
    case "active":
      return "pill pill-running";
    case "completed":
      return "pill pill-done";
    case "paused":
      return "pill pill-blocked";
    case "cancelled":
      return "pill";
    default:
      return "pill";
  }
}

export function formatEnvLabel(name: string, tier: string): string {
  if (name.trim().toLowerCase() === tier.trim().toLowerCase()) {
    return name;
  }
  return `${name} (${tier})`;
}

export function formatCeilingHoursInput(secs: number): string {
  if (!Number.isFinite(secs) || secs <= 0) {
    return "";
  }
  const exact = secs / 3600;
  const rounded2 = Number(exact.toFixed(2));
  if (rounded2 > 0 && Math.round(rounded2 * 3600) === secs) {
    return String(rounded2);
  }
  const floored4 = Math.floor(exact * 10000) / 10000;
  if (floored4 > 0 && Math.round(floored4 * 3600) <= secs) {
    return String(floored4);
  }
  return String(exact);
}
