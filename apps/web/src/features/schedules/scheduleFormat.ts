import { formatRelativeTime } from "../../lib/format";

export function formatCronSummary(cron: string): string | null {
  const parts = cron.trim().split(/\s+/);
  if (parts.length !== 5) return null;
  const [min, hour, dom, mon, dow] = parts;
  if (dom !== "*" || mon !== "*") return null;
  if (!/^\d{1,2}$/.test(min!) || !/^\d{1,2}$/.test(hour!)) return null;
  const hh = hour!.padStart(2, "0");
  const mm = min!.padStart(2, "0");
  if (dow === "*") return `Daily at ${hh}:${mm}`;
  if (dow === "1-5") return `Weekdays at ${hh}:${mm}`;
  const dayNames: Record<string, string> = {
    "0": "Sundays",
    "1": "Mondays",
    "2": "Tuesdays",
    "3": "Wednesdays",
    "4": "Thursdays",
    "5": "Fridays",
    "6": "Saturdays",
    "7": "Sundays",
  };
  if (dow && dow in dayNames) {
    return `${dayNames[dow]} at ${hh}:${mm}`;
  }
  return null;
}

export function formatFutureRelativeTime(iso: string): string {
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) return iso;
  const diffSecs = Math.floor((ts - Date.now()) / 1000);
  if (diffSecs <= 0) return formatRelativeTime(iso);
  if (diffSecs < 60) return `in ${diffSecs}s`;
  const diffMins = Math.floor(diffSecs / 60);
  if (diffMins < 60) return `in ${diffMins}m`;
  const diffHours = Math.floor(diffMins / 60);
  if (diffHours < 24) return `in ${diffHours}h`;
  const diffDays = Math.floor(diffHours / 24);
  return `in ${diffDays}d`;
}
