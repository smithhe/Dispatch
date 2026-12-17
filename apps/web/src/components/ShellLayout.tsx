import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, Outlet, useRouterState } from "@tanstack/react-router";
import { useWorkspaceApi } from "../api/workspace";
import { initialAiDrawerOpen } from "../lib/layout";
import { isServerMeta } from "../lib/meta";
import type { NavSection } from "../types";
import { AiDrawer } from "./AiDrawer";
import { GlobalSearch } from "./GlobalSearch";
import { QuickAddModal } from "./QuickAddModal";

const NAV_ITEMS: readonly {
  id: NavSection;
  label: string;
  to:
    | "/dashboard"
    | "/board"
    | "/inbox"
    | "/agents"
    | "/routines"
    | "/projects"
    | "/products"
    | "/settings";
}[] = [
  { id: "dashboard", label: "Dashboard", to: "/dashboard" },
  { id: "board", label: "Board", to: "/board" },
  { id: "inbox", label: "Inbox", to: "/inbox" },
  { id: "agents", label: "Agents & Teams", to: "/agents" },
  { id: "routines", label: "Routines", to: "/routines" },
  { id: "projects", label: "Projects", to: "/projects" },
  { id: "products", label: "Products", to: "/products" },
  { id: "settings", label: "Settings", to: "/settings" },
];

export function ShellLayout() {
  const api = useWorkspaceApi();
  const pathname = useRouterState({
    select: (state) => state.location.pathname,
  });
  const locationSearch = useRouterState({
    select: (state) => state.location.search as Record<string, unknown>,
  });

  const [aiOpen, setAiOpen] = useState(() =>
    initialAiDrawerOpen(
      typeof window === "undefined" ? undefined : window.innerWidth,
    ),
  );
  const [quickAddOpen, setQuickAddOpen] = useState(false);

  const metaQuery = useQuery({
    queryKey: ["server-meta"],
    queryFn: ({ signal }) => api.getMeta(signal),
    staleTime: 60_000,
    retry: false,
  });

  const dashboardQuery = useQuery({
    queryKey: ["dashboard"],
    queryFn: ({ signal }) => api.getDashboard(undefined, signal),
    staleTime: 15_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const serverMeta =
    metaQuery.data && isServerMeta(metaQuery.data) ? metaQuery.data : null;
  const dashboard = dashboardQuery.data;
  const attentionCount = dashboard?.attention.total_attention_count ?? 0;

  return (
    <div className="app-shell">
      <header className="topbar">
        <Link to="/dashboard" className="brand">
          <span className="brand-mark" aria-hidden="true">
            <svg width="30" height="30" viewBox="0 0 32 32" fill="none">
              <path
                d="M4.2 6.8 L6.8 4.2 H16.0 L20.0 6.2 L17.4 7.7 L15.2 6.8 H7.6 L7.1 7.3 V24.5 L7.6 25.0 H15.4 L22.8 20.8 V15.6 L25.8 11.8 V22.4 L16.2 27.8 H6.8 L4.2 25.2 Z"
                fill="#8DA4BE"
              />
              <path
                d="M28.2 4.6 L14.4 16.2 L13.7 20.3 L16.6 17.7 Z"
                fill="#3B72D9"
              />
              <path
                d="M28.2 4.6 L9.6 14.4 L14.4 16.2 Z"
                fill="#6EA8FE"
              />
              <path
                d="M28.2 4.6 L16.1 17.2 L18.4 21.3 Z"
                fill="#EEF5FF"
              />
            </svg>
          </span>
          <span className="brand-name">Dispatch</span>
          {dashboard?.org_name ? (
            <>
              <span className="brand-sep" aria-hidden="true" />
              <span className="brand-org" title={dashboard.org_name}>
                {dashboard.org_name}
              </span>
            </>
          ) : null}
        </Link>

        <GlobalSearch />

        <div className="topbar-actions">
          <button
            type="button"
            className="btn topbar-btn"
            onClick={() => setQuickAddOpen(true)}
          >
            + Quick Add
          </button>
          <button
            type="button"
            className={`btn topbar-btn btn-ai${aiOpen ? " is-active" : ""}`}
            aria-expanded={aiOpen}
            aria-controls="ai-assistant-drawer"
            onClick={() => setAiOpen((open) => !open)}
          >
            <svg
              width="13"
              height="13"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M8 2.25 9.35 6.65 13.75 8 9.35 9.35 8 13.75 6.65 9.35 2.25 8 6.65 6.65 8 2.25Z"
                stroke="currentColor"
                strokeWidth="1.35"
                strokeLinejoin="round"
              />
            </svg>
            <span>AI</span>
          </button>
        </div>
      </header>

      <div className="workspace-body">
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
                  {item.id === "inbox" && attentionCount > 0 ? (
                    <span className="nav-badge">{attentionCount}</span>
                  ) : null}
                </Link>
              );
            })}
          </nav>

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

        <main className="main-pane">
          <Outlet />
        </main>

        <AiDrawer
          open={aiOpen}
          onClose={() => setAiOpen(false)}
          serverMeta={serverMeta}
          dashboard={dashboard}
          workspaceContext={{
            route: pathname,
            ticket_id:
              typeof locationSearch?.ticket === "string"
                ? locationSearch.ticket
                : undefined,
            project_id:
              typeof locationSearch?.projectId === "string"
                ? locationSearch.projectId
                : undefined,
            product_id:
              typeof locationSearch?.productId === "string"
                ? locationSearch.productId
                : undefined,
          }}
        />
      </div>

      <QuickAddModal
        open={quickAddOpen}
        onClose={() => setQuickAddOpen(false)}
        orgId={dashboard?.org_id}
        products={dashboard?.products ?? []}
        projects={dashboard?.active_projects ?? []}
        agents={dashboard?.agents ?? []}
      />
    </div>
  );
}
