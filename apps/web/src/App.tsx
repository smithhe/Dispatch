import { useEffect, useState } from "react";
import { BOARD_COLUMNS, type NavSection, type ServerMeta } from "./types";

const NAV_ITEMS: readonly { id: NavSection; label: string }[] = [
  { id: "dashboard", label: "Dashboard" },
  { id: "board", label: "Board" },
  { id: "inbox", label: "Inbox" },
  { id: "agents", label: "Agents & Teams" },
  { id: "goals", label: "Goals" },
  { id: "projects", label: "Projects" },
  { id: "settings", label: "Settings" },
];

const MIN_AI_WIDTH = 320;
const MAX_AI_WIDTH = 560;

export function App() {
  const [activeNav, setActiveNav] = useState<NavSection>("board");
  const [searchQuery, setSearchQuery] = useState("");
  const [aiOpen, setAiOpen] = useState(true);
  const [aiWidth, setAiWidth] = useState(340);
  const [serverMeta, setServerMeta] = useState<ServerMeta | null>(null);

  useEffect(() => {
    let active = true;
    fetch("/api/v1/meta")
      .then((res) => (res.ok ? (res.json() as Promise<ServerMeta>) : null))
      .then((data) => {
        if (active && data) {
          setServerMeta(data);
        }
      })
      .catch(() => {
        // Backend server may not be running during standalone UI builds.
      });
    return () => {
      active = false;
    };
  }, []);

  function startResize(event: React.MouseEvent<HTMLDivElement>) {
    event.preventDefault();
    const startX = event.clientX;
    const startWidth = aiWidth;

    function onMove(moveEvent: MouseEvent) {
      const delta = startX - moveEvent.clientX;
      const clamped = Math.min(MAX_AI_WIDTH, Math.max(MIN_AI_WIDTH, startWidth + delta));
      setAiWidth(clamped);
    }

    function onUp() {
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    }

    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
  }

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <span className="brand-dot" aria-hidden="true" />
          <span>Dispatch</span>
        </div>

        <input
          className="search-input"
          type="search"
          value={searchQuery}
          onChange={(event) => setSearchQuery(event.target.value)}
          placeholder="Search tickets, goals, agents, projects..."
          aria-label="Global search"
        />

        <div className="topbar-actions">
          <button
            type="button"
            className="btn"
            onClick={() => setActiveNav("goals")}
          >
            + Quick Add
          </button>
          <button
            type="button"
            className="btn btn-ai"
            aria-expanded={aiOpen}
            onClick={() => setAiOpen((open) => !open)}
          >
            {aiOpen ? "AI ▾" : "AI ▸"}
          </button>
        </div>
      </header>

      <div className="workspace-body">
        <aside className="sidebar" aria-label="Primary navigation">
          <nav className="nav-list">
            {NAV_ITEMS.map((item) => (
              <button
                key={item.id}
                type="button"
                className={`nav-item${activeNav === item.id ? " active" : ""}`}
                onClick={() => setActiveNav(item.id)}
              >
                <span>{item.label}</span>
              </button>
            ))}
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
                  : "API offline (scaffold mode)"}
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
          {activeNav === "board" ? (
            <>
              <div className="view-header">
                <div>
                  <h1 className="view-title">Organization Board</h1>
                  <p className="view-subtitle">
                    Six-stage synchronized workflow with dedicated Blocked handling
                  </p>
                </div>
                <div className="pill-group">
                  <span className="pill">6 Canonical Stages</span>
                  <span className="pill">
                    {serverMeta
                      ? `${serverMeta.runtimes.length} Runtimes`
                      : "4 Runtimes"}
                  </span>
                  {searchQuery.trim() ? (
                    <span className="pill">Filter: {searchQuery.trim()}</span>
                  ) : null}
                </div>
              </div>

              <section className="kanban-grid" aria-label="Kanban board">
                {BOARD_COLUMNS.map((col) => (
                  <div
                    key={col.id}
                    className={`kanban-col${col.highlighted ? " blocked" : ""}`}
                  >
                    <div className="kanban-col-head">
                      <span>{col.label}</span>
                      <span>0</span>
                    </div>
                    <div className="kanban-empty">{col.emptyHint}</div>
                  </div>
                ))}
              </section>
            </>
          ) : (
            <section className="placeholder-card">
              <h3>{NAV_ITEMS.find((item) => item.id === activeNav)?.label}</h3>
              <p>
                Workspace scaffold initialized. Integration sync, persistence,
                Decision Inbox cards, and runtime sessions will be wired in
                upcoming phases.
              </p>
            </section>
          )}
        </main>

        {aiOpen ? (
          <>
            <div
              className="ai-resizer"
              role="separator"
              aria-orientation="vertical"
              aria-label="Resize AI panel"
              onMouseDown={startResize}
            />
            <aside
              className="ai-drawer"
              style={{ width: `${aiWidth}px` }}
              aria-label="AI Assistant panel"
            >
              <div className="ai-drawer-head">
                <span>AI Assistant</span>
                <button
                  type="button"
                  className="btn"
                  onClick={() => setAiOpen(false)}
                >
                  Close
                </button>
              </div>
              <div className="ai-note">
                Ready for goal drafting, blocker triage, and status summaries
                once the orchestration backend is connected.
              </div>
              {serverMeta ? (
                <div className="ai-note">
                  Guardrails: {serverMeta.execution_guardrails.stall_timeout_secs / 60}m
                  stall / {serverMeta.execution_guardrails.soft_checkpoint_secs / 60}m
                  soft / {serverMeta.execution_guardrails.hard_ceiling_secs / 60}m hard.
                </div>
              ) : null}
            </aside>
          </>
        ) : null}
      </div>
    </div>
  );
}
