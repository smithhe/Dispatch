import type { LiveUpdatesHealth } from "../lib/liveUpdates";

/** Says that the page may be out of date. Styled to stay hidden through a brief reconnect. */
export function LiveUpdatesNotice({ health }: { health: LiveUpdatesHealth }) {
  if (health === "live") return null;
  return (
    <p className={`live-updates-notice is-${health}`} role="status">
      <span className="status-dot" aria-hidden="true" />
      <span>
        {health === "reconnecting"
          ? "Reconnecting live updates…"
          : "Live updates stopped. Reload to reconnect."}
      </span>
    </p>
  );
}
