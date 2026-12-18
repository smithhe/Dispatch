import { useEffect, useMemo, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  formatAgentInitials,
  formatRelativeTime,
  resolveProductName,
} from "../lib/format";

function formatCronSummary(cron: string): string | null {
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

function formatFutureRelativeTime(iso: string): string {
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

export function SchedulesView() {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const routinesQuery = useQuery({
    queryKey: ["routines"],
    queryFn: ({ signal }) => api.listRoutines(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const projectsQuery = useQuery({
    queryKey: ["projects"],
    queryFn: ({ signal }) => api.listProjects(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  const productsQuery = useQuery({
    queryKey: ["products"],
    queryFn: ({ signal }) => api.listProducts(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  const [newRoutineOpen, setNewRoutineOpen] = useState(false);
  const [routineProductId, setRoutineProductId] = useState("");
  const [routineProjectId, setRoutineProjectId] = useState("");
  const [routineAgentId, setRoutineAgentId] = useState("");
  const [routineName, setRoutineName] = useState("");
  const [routineCron, setRoutineCron] = useState("0 9 * * 1-5");
  const [routinePrompt, setRoutinePrompt] = useState("");
  const [routineError, setRoutineError] = useState<string | null>(null);
  const [statusBanner, setStatusBanner] = useState<string | null>(null);
  const [routineToggleError, setRoutineToggleError] = useState<string | null>(
    null,
  );
  const routineModalSessionRef = useRef(0);
  const toggleRoutineSeqRef = useRef(0);

  const products = useMemo(
    () => productsQuery.data?.products ?? [],
    [productsQuery.data?.products],
  );
  const activeProducts = useMemo(
    () => products.filter((p) => p.status !== "archived"),
    [products],
  );
  const allProductsArchived =
    products.length > 0 && activeProducts.length === 0;
  const projects = projectsQuery.data?.projects ?? [];
  const routines = routinesQuery.data?.routines ?? [];
  const projectsById = new Map(projects.map((p) => [p.id, p]));

  // Sync default product when `products` finishes loading while `+ New Routine` is open.
  useEffect(() => {
    if (!newRoutineOpen) return;
    const firstActive = activeProducts[0];
    if (!firstActive) {
      if (routineProductId !== "") {
        setRoutineProductId("");
        setRoutineProjectId("");
      }
      return;
    }
    if (
      !routineProductId ||
      !activeProducts.some((p) => p.product_id === routineProductId)
    ) {
      setRoutineProductId(firstActive.product_id);
      setRoutineProjectId("");
    }
  }, [newRoutineOpen, activeProducts, routineProductId]);

  function openNewRoutineModal() {
    routineModalSessionRef.current += 1;
    setRoutineProductId(activeProducts[0]?.product_id ?? "");
    setRoutineProjectId("");
    setRoutineAgentId("");
    setRoutineName("");
    setRoutineCron("0 9 * * 1-5");
    setRoutinePrompt("");
    setRoutineError(null);
    setNewRoutineOpen(true);
  }

  function closeNewRoutineModal() {
    routineModalSessionRef.current += 1;
    setNewRoutineOpen(false);
    setRoutineError(null);
  }

  useEffect(() => {
    if (!newRoutineOpen) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      event.preventDefault();
      closeNewRoutineModal();
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [newRoutineOpen]);

  const createRoutineMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      body: Parameters<typeof api.createRoutine>[0];
    }) => api.createRoutine(payload.body),
    onSuccess: (created, variables) => {
      if (routineModalSessionRef.current === variables.sessionId) {
        setNewRoutineOpen(false);
        setRoutineError(null);
        setRoutineName("");
        setRoutinePrompt("");
      }
      setStatusBanner(
        `Scheduled routine "${created.name}" (${created.schedule_cron}).`,
      );
      void queryClient.invalidateQueries({ queryKey: ["routines"] });
      void queryClient.invalidateQueries({ queryKey: ["products"] });
    },
    onError: (err, variables) => {
      if (routineModalSessionRef.current !== variables.sessionId) {
        return;
      }
      setRoutineError(
        err instanceof ApiError ? err.message : "Failed to create routine.",
      );
    },
  });

  const toggleRoutineMutation = useMutation({
    mutationFn: (payload: {
      routineId: string;
      enabled: boolean;
      seq: number;
    }) => api.updateRoutine(payload.routineId, { enabled: payload.enabled }),
    onMutate: () => {
      setRoutineToggleError(null);
    },
    onSuccess: (_res, variables) => {
      if (toggleRoutineSeqRef.current === variables.seq) {
        setRoutineToggleError(null);
      }
      void queryClient.invalidateQueries({ queryKey: ["routines"] });
      void queryClient.invalidateQueries({ queryKey: ["products"] });
    },
    onError: (err, variables) => {
      if (toggleRoutineSeqRef.current !== variables.seq) {
        return;
      }
      setRoutineToggleError(
        err instanceof ApiError
          ? err.message
          : "Failed to update recurring schedule state.",
      );
    },
  });

  function handleRoutineSubmit(event: FormEvent) {
    event.preventDefault();
    setRoutineError(null);
    if (allProductsArchived) {
      setRoutineError(
        "All products are archived. Unarchive or create a product before scheduling routines.",
      );
      return;
    }
    const effectiveProductId =
      activeProducts.find((p) => p.product_id === routineProductId)
        ?.product_id ??
      activeProducts[0]?.product_id ??
      "";
    if (!effectiveProductId) {
      setRoutineError("Select an active product first.");
      return;
    }
    if (!routineName.trim() || !routineCron.trim() || !routinePrompt.trim()) {
      setRoutineError("Name, 5-field cron schedule, and prompt are required.");
      return;
    }
    createRoutineMutation.mutate({
      sessionId: routineModalSessionRef.current,
      body: {
        org_id: routinesQuery.data?.org_id,
        product_id: effectiveProductId,
        project_id: routineProjectId || undefined,
        assigned_agent_id: routineAgentId || undefined,
        name: routineName.trim(),
        schedule_cron: routineCron.trim(),
        prompt_template: routinePrompt.trim(),
        enabled: true,
      },
    });
  }

  const enabledCount = routines.filter((r) => r.enabled).length;

  return (
    <div className="proj-page">
      <header className="proj-header">
        <div className="proj-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="proj-title-row">
            <h1 className="dash-hero-title">Routines</h1>
            {routinesQuery.data ? (
              <span className="agents-count-meta">
                {routines.length}{" "}
                {routines.length === 1 ? "routine" : "routines"}
                {routines.length > 0 ? ` · ${enabledCount} enabled` : ""}
              </span>
            ) : null}
          </div>
        </div>

        <div className="proj-header-controls">
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={openNewRoutineModal}
          >
            + New Routine
          </button>
          <button
            type="button"
            className={`dash-action-icon${routinesQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh routines"
            onClick={() => void routinesQuery.refetch()}
          >
            <svg
              width="14"
              height="14"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M13.5 8a5.5 5.5 0 1 1-1.35-3.6M13.5 2.75v2.75h-2.75"
                stroke="currentColor"
                strokeWidth="1.45"
                strokeLinecap="round"
                strokeLinejoin="round"
              />
            </svg>
          </button>
        </div>
      </header>

      {routinesQuery.isError && routinesQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh recurring schedules from dispatch-server. Showing
            last loaded data.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void routinesQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {statusBanner ? (
        <div className="success-banner" role="status">
          <span>{statusBanner}</span>
          <button
            type="button"
            className="inbox-banner-dismiss"
            aria-label="Dismiss notification"
            onClick={() => setStatusBanner(null)}
          >
            ×
          </button>
        </div>
      ) : null}

      {routinesQuery.isLoading && !routinesQuery.data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">Loading recurring schedules...</p>
        </section>
      ) : routinesQuery.isError && !routinesQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            {routinesQuery.error instanceof ApiError &&
            routinesQuery.error.status === 401
              ? "Owner sign-in is required to view Recurring Schedules."
              : "Unable to load Recurring Schedules from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void routinesQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : routines.length === 0 ? (
        <section className="inbox-empty-card">
          <h2 className="inbox-empty-title">No Routines Configured</h2>
          <p className="inbox-empty-sub">
            Create a routine with a 5-field cron expression to run recurring
            maintenance, triage, or verification prompts.
          </p>
        </section>
      ) : (
        <div className="routines-list">
          {routineToggleError ? (
            <div className="form-error" role="alert">
              {routineToggleError}
            </div>
          ) : null}
          {routines.map((routine) => {
            const linkedProject = routine.project_id
              ? projectsById.get(routine.project_id)
              : undefined;
            const cronSummary = formatCronSummary(routine.schedule_cron);

            return (
              <article
                key={routine.id}
                className={`routine-card${routine.enabled ? " is-enabled" : " is-paused"}`}
                aria-label={`Routine ${routine.name}`}
              >
                <div className="routine-card-head">
                  <div className="routine-head-copy">
                    <h2
                      className="routine-title"
                      title={`Routine ID: ${routine.id}`}
                    >
                      {routine.name}
                    </h2>
                    <div className="routine-schedule-row">
                      <code className="routine-cron-pill">
                        {routine.schedule_cron}
                      </code>
                      {cronSummary ? (
                        <span className="routine-cron-human">
                          {cronSummary}
                        </span>
                      ) : null}
                    </div>
                  </div>
                  <div className="routine-head-actions">
                    <span
                      className={
                        routine.enabled ? "pill pill-done" : "pill pill-blocked"
                      }
                    >
                      {routine.enabled ? "Enabled" : "Paused"}
                    </span>
                    <button
                      type="button"
                      className="roster-action-btn"
                      disabled={toggleRoutineMutation.isPending}
                      onClick={() => {
                        toggleRoutineSeqRef.current += 1;
                        toggleRoutineMutation.mutate({
                          routineId: routine.id,
                          enabled: !routine.enabled,
                          seq: toggleRoutineSeqRef.current,
                        });
                      }}
                    >
                      {routine.enabled ? "Pause" : "Resume"}
                    </button>
                  </div>
                </div>

                <div className="routine-prompt-box">
                  <span className="proj-subcard-label">Prompt template</span>
                  <p className="routine-prompt-text">
                    {routine.prompt_template}
                  </p>
                </div>

                <div className="routine-footer">
                  <div className="routine-meta-chips">
                    <span className="inbox-ctx-chip" title="Product">
                      <svg
                        width="12"
                        height="12"
                        viewBox="0 0 16 16"
                        fill="none"
                        aria-hidden="true"
                      >
                        <path
                          d="M8 1.8l5.5 3.1v6.2L8 14.2l-5.5-3.1V4.9L8 1.8z"
                          stroke="currentColor"
                          strokeWidth="1.35"
                          strokeLinejoin="round"
                        />
                      </svg>
                      <span>
                        {resolveProductName(
                          routine.product_id,
                          routine.product_name,
                        )}
                      </span>
                    </span>

                    {linkedProject ? (
                      <button
                        type="button"
                        className="inbox-ctx-link"
                        onClick={() =>
                          void navigate({
                            to: "/board",
                            search: { projectId: linkedProject.id },
                          })
                        }
                      >
                        <span className="inbox-ctx-key">Project</span>
                        <span className="inbox-ctx-val">
                          {linkedProject.title}
                        </span>
                        <span className="inbox-ctx-arrow" aria-hidden="true">
                          ↗
                        </span>
                      </button>
                    ) : null}

                    {routine.assigned_agent_name ? (
                      <span className="inbox-ctx-chip" title="Assigned agent">
                        <span className="inbox-monogram" aria-hidden="true">
                          {formatAgentInitials(routine.assigned_agent_name)}
                        </span>
                        <span>{routine.assigned_agent_name}</span>
                      </span>
                    ) : null}
                  </div>

                  <div className="routine-run-times">
                    {routine.last_run_at ? (
                      <span>
                        Last run {formatRelativeTime(routine.last_run_at)}
                      </span>
                    ) : null}
                    {routine.next_run_at && routine.enabled ? (
                      <span>
                        Next run {formatFutureRelativeTime(routine.next_run_at)}
                      </span>
                    ) : null}
                  </div>
                </div>
              </article>
            );
          })}
        </div>
      )}

      {/* + New Routine Modal */}
      {newRoutineOpen ? (
        <div className="modal-backdrop" role="presentation">
          <form
            className="modal-dialog"
            role="dialog"
            aria-modal="true"
            aria-labelledby="new-routine-title"
            onSubmit={handleRoutineSubmit}
          >
            <div className="modal-head">
              <h2 id="new-routine-title" className="modal-title">
                New Routine
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={closeNewRoutineModal}
              >
                Close
              </button>
            </div>
            <div className="modal-body">
              <div className="form-row-2">
                <div className="form-field">
                  <label htmlFor="routine-product">Product</label>
                  <select
                    id="routine-product"
                    className="field-select inbox-field-control"
                    value={routineProductId}
                    disabled={allProductsArchived}
                    onChange={(e) => {
                      setRoutineProductId(e.target.value);
                      setRoutineProjectId("");
                    }}
                  >
                    {allProductsArchived ? (
                      <option value="">No active products available</option>
                    ) : null}
                    {products.map((p) => (
                      <option
                        key={p.product_id}
                        value={p.product_id}
                        disabled={p.status === "archived"}
                      >
                        {resolveProductName(p.product_id, p.name)}
                        {p.status === "archived" ? " (Archived)" : ""}
                      </option>
                    ))}
                  </select>
                  {allProductsArchived ? (
                    <span className="field-hint" role="status">
                      All products are archived. Unarchive or create a product
                      to schedule routines.
                    </span>
                  ) : null}
                </div>
                <div className="form-field">
                  <label htmlFor="routine-cron">Cron (5-field)</label>
                  <input
                    id="routine-cron"
                    className="field-input inbox-field-control mono-ref"
                    value={routineCron}
                    onChange={(e) => setRoutineCron(e.target.value)}
                    placeholder="0 9 * * 1-5"
                  />
                </div>
              </div>

              <div className="form-field">
                <label htmlFor="routine-name">Routine Name</label>
                <input
                  id="routine-name"
                  className="field-input inbox-field-control"
                  value={routineName}
                  onChange={(e) => setRoutineName(e.target.value)}
                  placeholder="Weekday dependency audit"
                />
              </div>

              <div className="form-row-2">
                <div className="form-field">
                  <label htmlFor="routine-project-select">Project (optional)</label>
                  <select
                    id="routine-project-select"
                    className="field-select inbox-field-control"
                    value={routineProjectId}
                    onChange={(e) => setRoutineProjectId(e.target.value)}
                  >
                    <option value="">None</option>
                    {projects
                      .filter(
                        (p) =>
                          p.product_id === routineProductId &&
                          p.status !== "completed" &&
                          p.status !== "cancelled",
                      )
                      .map((p) => (
                        <option key={p.id} value={p.id}>
                          {p.title}
                        </option>
                      ))}
                  </select>
                </div>
                <div className="form-field">
                  <label htmlFor="routine-agent">Agent (optional)</label>
                  <select
                    id="routine-agent"
                    className="field-select inbox-field-control"
                    value={routineAgentId}
                    onChange={(e) => setRoutineAgentId(e.target.value)}
                  >
                    <option value="">Unassigned</option>
                    {(agentsQuery.data?.agents ?? []).map((a) => (
                      <option key={a.id} value={a.id}>
                        {a.name}
                      </option>
                    ))}
                  </select>
                </div>
              </div>

              <div className="form-field">
                <label htmlFor="routine-prompt">Prompt Template</label>
                <textarea
                  id="routine-prompt"
                  className="field-textarea inbox-note-input"
                  rows={3}
                  value={routinePrompt}
                  onChange={(e) => setRoutinePrompt(e.target.value)}
                  placeholder="Describe the recurring check or workflow..."
                />
              </div>

              {routineError ? (
                <div className="form-error" role="alert">
                  {routineError}
                </div>
              ) : null}
            </div>
            <div className="modal-footer">
              <button
                type="button"
                className="inbox-btn"
                onClick={closeNewRoutineModal}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="inbox-btn inbox-btn-primary"
                disabled={
                  createRoutineMutation.isPending || activeProducts.length === 0
                }
              >
                Create Routine
              </button>
            </div>
          </form>
        </div>
      ) : null}
    </div>
  );
}
