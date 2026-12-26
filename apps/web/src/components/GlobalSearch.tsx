import { useEffect, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  formatRuntimeLabel,
  formatStageLabel,
  resolveProductName,
} from "../lib/format";
import { formatAgentRoleLabel } from "../lib/formatRole";

export function GlobalSearch() {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const [query, setQuery] = useState("");
  const [debouncedQuery, setDebouncedQuery] = useState("");
  const [open, setOpen] = useState(false);
  const inputRef = useRef<HTMLInputElement>(null);
  const containerRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setDebouncedQuery(query.trim());
    }, 180);
    return () => window.clearTimeout(timer);
  }, [query]);

  useEffect(() => {
    function onKeyDown(event: KeyboardEvent) {
      const hasModal = Boolean(
        document.querySelector('[role="dialog"][aria-modal="true"]'),
      );
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        if (hasModal) {
          return;
        }
        event.preventDefault();
        inputRef.current?.focus();
        inputRef.current?.select();
        setOpen(true);
      } else if (event.key === "Escape") {
        const searchFocused = Boolean(
          containerRef.current?.contains(document.activeElement),
        );
        const resultsMounted = Boolean(
          document.getElementById("global-search-results"),
        );
        if (!searchFocused && !resultsMounted) {
          return;
        }
        if (hasModal || event.defaultPrevented) {
          return;
        }
        event.preventDefault();
        setOpen(false);
        inputRef.current?.blur();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  useEffect(() => {
    function onPointerDown(event: MouseEvent) {
      if (
        containerRef.current &&
        !containerRef.current.contains(event.target as Node)
      ) {
        setOpen(false);
      }
    }
    document.addEventListener("mousedown", onPointerDown);
    return () => document.removeEventListener("mousedown", onPointerDown);
  }, []);

  const searchQuery = useQuery({
    queryKey: ["workspace-search", debouncedQuery],
    queryFn: ({ signal }) =>
      api.searchWorkspace({ q: debouncedQuery, limit: 8 }, signal),
    enabled: debouncedQuery.length > 0,
    staleTime: 10_000,
    retry: false,
  });

  const data = searchQuery.data;
  const hasResults =
    data !== undefined &&
    (data.tickets.length > 0 ||
      data.projects.length > 0 ||
      data.products.length > 0 ||
      data.agents.length > 0);

  function closeAndClear() {
    setOpen(false);
  }

  return (
    <div
      className="search-container"
      ref={containerRef}
      onBlur={(event) => {
        if (!containerRef.current?.contains(event.relatedTarget as Node | null)) {
          setOpen(false);
        }
      }}
    >
      <div className="search-input-wrap">
        <span className="search-icon" aria-hidden="true">
          <svg width="13" height="13" viewBox="0 0 16 16" fill="none">
            <circle
              cx="7.25"
              cy="7.25"
              r="4.75"
              stroke="currentColor"
              strokeWidth="1.4"
            />
            <path
              d="M10.8 10.8 13.75 13.75"
              stroke="currentColor"
              strokeWidth="1.4"
              strokeLinecap="round"
            />
          </svg>
        </span>
        <input
          ref={inputRef}
          className="search-input"
          type="search"
          maxLength={256}
          value={query}
          onFocus={() => setOpen(true)}
          onChange={(event) => {
            setQuery(event.target.value);
            setOpen(true);
          }}
          placeholder="Search tickets, projects, products, agents..."
          aria-label="Global search"
          aria-expanded={open && debouncedQuery.length > 0}
          aria-controls="global-search-results"
        />
        <span className="search-kbd" aria-hidden="true">
          ⌘K
        </span>
      </div>

      {open && debouncedQuery.length > 0 ? (
        <div
          id="global-search-results"
          className="search-popover"
          role="region"
          aria-label="Search results"
          onMouseDown={(event) => event.preventDefault()}
        >
          {searchQuery.isLoading ? (
            <div className="search-empty">Searching workspace...</div>
          ) : searchQuery.isError ? (
            <div className="search-empty" role="alert">
              {searchQuery.error instanceof ApiError
                ? searchQuery.error.status === 401
                  ? "Sign in as workspace owner to search the workspace."
                  : searchQuery.error.status >= 400 &&
                      searchQuery.error.status < 500
                    ? searchQuery.error.message
                    : `Search failed (${searchQuery.error.status}): ${searchQuery.error.message}`
                : "Search unavailable while dispatch-server is unreachable."}
            </div>
          ) : !hasResults ? (
            <div className="search-empty">
              No matches for “{debouncedQuery}”.
            </div>
          ) : (
            <>
              {data.tickets.length > 0 ? (
                <div>
                  <div className="search-group-title">Tickets</div>
                  {data.tickets.map((ticket) => (
                    <button
                      key={ticket.id}
                      type="button"
                      className="search-result-btn"
                      onClick={() => {
                        closeAndClear();
                        void navigate({
                          to: "/board",
                          search: { ticket: ticket.id },
                        });
                      }}
                    >
                      <span>{ticket.title}</span>
                      <span className="search-result-meta">
                        {formatStageLabel(ticket.stage)} · {ticket.id}
                      </span>
                    </button>
                  ))}
                </div>
              ) : null}

              {data.projects.length > 0 ? (
                <div>
                  <div className="search-group-title">Projects</div>
                  {data.projects.map((project) => (
                    <button
                      key={project.id}
                      type="button"
                      className="search-result-btn"
                      onClick={() => {
                        closeAndClear();
                        void navigate({
                          to: "/board",
                          search: { projectId: project.id },
                        });
                      }}
                    >
                      <span>{project.title}</span>
                      <span className="search-result-meta">
                        {project.product_name
                          ? `${project.product_name} · `
                          : ""}
                        {project.id}
                      </span>
                    </button>
                  ))}
                </div>
              ) : null}

              {data.products.length > 0 ? (
                <div>
                  <div className="search-group-title">Products</div>
                  {data.products.map((product) => (
                    <button
                      key={product.product_id}
                      type="button"
                      className="search-result-btn"
                      onClick={() => {
                        closeAndClear();
                        void navigate({
                          to: "/board",
                          search: { productId: product.product_id },
                        });
                      }}
                    >
                      <span>
                        {resolveProductName(product.product_id, product.name)}
                      </span>
                      <span className="search-result-meta">
                        {product.allowed_repositories.length} repos
                      </span>
                    </button>
                  ))}
                </div>
              ) : null}

              {data.agents.length > 0 ? (
                <div>
                  <div className="search-group-title">Agents</div>
                  {data.agents.map((agent) => (
                    <button
                      key={agent.id}
                      type="button"
                      className="search-result-btn"
                      onClick={() => {
                        closeAndClear();
                        void navigate({
                          to: "/board",
                          search: { agentId: agent.id },
                        });
                      }}
                    >
                      <span>
                        {agent.name} ({formatAgentRoleLabel(agent.role)})
                      </span>
                      <span className="search-result-meta">
                        {formatRuntimeLabel(agent.runtime)}
                      </span>
                    </button>
                  ))}
                </div>
              ) : null}
            </>
          )}
        </div>
      ) : null}
    </div>
  );
}
