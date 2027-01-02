import type { InstalledRuntimesSummary } from "../../types";

export function formatRuntimeChips(
  runtimes: InstalledRuntimesSummary,
): Array<{ key: string; label: string; installed: boolean }> {
  return [
    { key: "codex", label: "Codex", installed: Boolean(runtimes.codex) },
    {
      key: "antigravity",
      label: "Antigravity",
      installed: Boolean(runtimes.antigravity),
    },
    {
      key: "cursor_cloud",
      label: "Cursor",
      installed: Boolean(runtimes.cursor_cloud),
    },
  ];
}

export function formatCountdown(expiresAtIso: string, nowMs: number): string {
  const target = Date.parse(expiresAtIso);
  if (Number.isNaN(target)) return "";
  const remainingSecs = Math.max(0, Math.floor((target - nowMs) / 1000));
  if (remainingSecs === 0) return "Expired";
  const mins = Math.floor(remainingSecs / 60);
  const secs = remainingSecs % 60;
  return `${mins}:${secs.toString().padStart(2, "0")}`;
}
