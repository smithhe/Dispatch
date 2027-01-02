import type { ChatStreamState } from "../api/client";

/** Whether the shell's event streams keep the page up to date. */
export type LiveUpdatesHealth = "live" | "reconnecting" | "stopped";

/** The worst of the given streams. One that has yet to connect is not a problem. */
export function liveUpdatesHealth(
  ...states: readonly ChatStreamState[]
): LiveUpdatesHealth {
  if (states.includes("error")) return "stopped";
  return states.includes("reconnecting") ? "reconnecting" : "live";
}
