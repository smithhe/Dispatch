import { Link } from "@tanstack/react-router";
import { LiveUpdatesNotice } from "../../components/LiveUpdatesNotice";
import type { LiveUpdatesHealth } from "../../lib/liveUpdates";
import type { ServerMeta } from "../../types";
import { NAV_ITEMS } from "./navItems";

export function ShellSidebar({
  pathname,
  chatAttentionCount,
  commsAttentionCount,
  attentionCount,
  liveUpdates,
  serverMeta,
}: {
  pathname: string;
  chatAttentionCount: number;
  commsAttentionCount: number;
  attentionCount: number;
  liveUpdates: LiveUpdatesHealth;
  serverMeta: ServerMeta | null;
}) {
  const conversationAttentionCount = chatAttentionCount + commsAttentionCount;

  return (
    <aside className="sidebar">
      <nav className="nav-list" aria-label="Primary navigation">
        {NAV_ITEMS.map((item) => {
          const isActive =
            pathname === item.to ||
            (item.to === "/board" && pathname === "/");
          return (
            <Link
              key={item.id}
              to={item.to}
              className={`nav-item${isActive ? " active" : ""}`}
              aria-current={isActive ? "page" : undefined}
            >
              <span>{item.label}</span>
              {item.id === "chat" && conversationAttentionCount > 0 ? (
                <span
                  className="nav-badge"
                  aria-label={`${conversationAttentionCount} need attention: ${chatAttentionCount} in Direct, ${commsAttentionCount} in Rooms`}
                >
                  {conversationAttentionCount}
                </span>
              ) : null}
              {item.id === "inbox" && attentionCount > 0 ? (
                <span
                  className="nav-badge"
                  aria-label={
                    attentionCount === 1
                      ? "1 item needs attention"
                      : `${attentionCount} items need attention`
                  }
                >
                  {attentionCount}
                </span>
              ) : null}
            </Link>
          );
        })}
      </nav>

      <LiveUpdatesNotice health={liveUpdates} />

      <div className="sidebar-status">
        <div className="status-row">
          <span
            className={`status-dot${serverMeta ? " online" : ""}`}
            aria-hidden="true"
          />
          <span>
            {serverMeta
              ? `API v${serverMeta.version}`
              : "API offline (fallback)"}
          </span>
        </div>
        {serverMeta ? (
          <span>
            Store: {serverMeta.object_store_backend} · OIDC:{" "}
            {serverMeta.oidc_configured ? "configured" : "pending"}
          </span>
        ) : (
          <span>Connect dispatch-server on :8080</span>
        )}
      </div>
    </aside>
  );
}
