import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatRelativeTime } from "../lib/format";
import { formatElapsedOverLimit, formatGuardrailDuration } from "../lib/meta";
import type { OwnerGoalDetail } from "../types";

function gaugeTone(ratio: number): "" | "warn" | "danger" {
  if (ratio >= 0.95) return "danger";
  if (ratio >= 0.75) return "warn";
  return "";
}

function clampPercent(current: number, limit: number): number {
  if (limit <= 0) return 0;
  return Math.min(100, Math.max(0, Math.round((current / limit) * 100)));
}

export function GoalsView() {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const [activeTab, setActiveTab] = useState<"goals" | "routines">("goals");

  const goalsQuery = useQuery({
    queryKey: ["goals"],
    queryFn: ({ signal }) => api.listGoals(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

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

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  // + New Goal modal state
  const [newGoalOpen, setNewGoalOpen] = useState(false);
  const [goalProjectId, setGoalProjectId] = useState("");
  const [goalTitle, setGoalTitle] = useState("");
  const [goalDescription, setGoalDescription] = useState("");
  const [selectedRepos, setSelectedRepos] = useState<string[]>([]);
  const [narrowScope, setNarrowScope] = useState(false);
  const [goalFormError, setGoalFormError] = useState<string | null>(null);
  const goalModalSessionRef = useRef(0);

  // Stop Goal confirmation modal state
  const [stopTarget, setStopTarget] = useState<OwnerGoalDetail | null>(null);
  const [stopReason, setStopReason] = useState("");
  const [stopError, setStopError] = useState<string | null>(null);
  const [statusBanner, setStatusBanner] = useState<string | null>(null);
  const stopModalSessionRef = useRef(0);

  // + New Routine modal state
  const [newRoutineOpen, setNewRoutineOpen] = useState(false);
  const [routineProjectId, setRoutineProjectId] = useState("");
  const [routineGoalId, setRoutineGoalId] = useState("");
  const [routineAgentId, setRoutineAgentId] = useState("");
  const [routineName, setRoutineName] = useState("");
  const [routineCron, setRoutineCron] = useState("0 9 * * 1-5");
  const [routinePrompt, setRoutinePrompt] = useState("");
  const [routineError, setRoutineError] = useState<string | null>(null);
  const routineModalSessionRef = useRef(0);
  const toggleRoutineSeqRef = useRef(0);

  const projects = projectsQuery.data?.projects ?? [];
  const selectedProject =
    projects.find((p) => p.project_id === goalProjectId) ?? projects[0] ?? null;

  // Sync default project & inherited repositories when `projects` finishes loading while
  // the `+ New Goal` modal is already open.
  useEffect(() => {
    const first = projects[0];
    if (!newGoalOpen || !first) return;
    if (
      !goalProjectId ||
      !projects.some((p) => p.project_id === goalProjectId)
    ) {
      setGoalProjectId(first.project_id);
      setSelectedRepos(first.allowed_repositories);
    }
  }, [newGoalOpen, projects, goalProjectId]);

  // Sync default project when `projects` finishes loading while `+ New Routine` is open.
  useEffect(() => {
    const first = projects[0];
    if (!newRoutineOpen || !first) return;
    if (
      !routineProjectId ||
      !projects.some((p) => p.project_id === routineProjectId)
    ) {
      setRoutineProjectId(first.project_id);
      setRoutineGoalId("");
    }
  }, [newRoutineOpen, projects, routineProjectId]);

  function openNewGoalModal() {
    goalModalSessionRef.current += 1;
    const first = projects[0];
    setGoalProjectId(first?.project_id ?? "");
    setSelectedRepos(first?.allowed_repositories ?? []);
    setNarrowScope(false);
    setGoalTitle("");
    setGoalDescription("");
    setGoalFormError(null);
    setNewGoalOpen(true);
  }

  function closeNewGoalModal() {
    goalModalSessionRef.current += 1;
    setNewGoalOpen(false);
    setGoalFormError(null);
  }

  function openStopGoalModal(goal: OwnerGoalDetail) {
    stopModalSessionRef.current += 1;
    setStopTarget(goal);
    setStopReason("");
    setStopError(null);
  }

  function closeStopGoalModal() {
    stopModalSessionRef.current += 1;
    setStopTarget(null);
    setStopReason("");
    setStopError(null);
  }

  function openNewRoutineModal() {
    routineModalSessionRef.current += 1;
    setRoutineProjectId(projects[0]?.project_id ?? "");
    setRoutineGoalId("");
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

  // Allow Escape key to dismiss whichever Goals modal is open.
  useEffect(() => {
    if (!newGoalOpen && !stopTarget && !newRoutineOpen) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      event.preventDefault();
      if (stopTarget) {
        closeStopGoalModal();
      } else if (newGoalOpen) {
        closeNewGoalModal();
      } else if (newRoutineOpen) {
        closeNewRoutineModal();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [newGoalOpen, stopTarget, newRoutineOpen]);

  function handleSelectGoalProject(projectId: string) {
    setGoalProjectId(projectId);
    const proj = projects.find((p) => p.project_id === projectId);
    if (proj) {
      setSelectedRepos(proj.allowed_repositories);
    }
  }

  const createGoalMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      body: Parameters<typeof api.createGoal>[0];
    }) => api.createGoal(payload.body),
    onSuccess: (created, variables) => {
      if (goalModalSessionRef.current === variables.sessionId) {
        setNewGoalOpen(false);
        setGoalFormError(null);
      }
      setStatusBanner(`Created goal "${created.title}" (${created.id}).`);
      void queryClient.invalidateQueries({ queryKey: ["goals"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
    },
    onError: (err, variables) => {
      if (goalModalSessionRef.current !== variables.sessionId) {
        return;
      }
      setGoalFormError(
        err instanceof ApiError ? err.message : "Failed to create goal.",
      );
    },
  });

  const stopGoalMutation = useMutation({
    mutationFn: (payload: {
      goal: OwnerGoalDetail;
      sessionId: number;
      reason?: string;
    }) =>
      api.stopGoal(payload.goal.id, {
        reason: payload.reason,
      }),
    onSuccess: (res, variables) => {
      if (stopModalSessionRef.current === variables.sessionId) {
        setStopTarget(null);
        setStopReason("");
        setStopError(null);
      }
      setStatusBanner(
        `Stop Goal recorded for ${res.goal_id} (${res.affected_executions} active execution(s) cancelling).`,
      );
      void queryClient.invalidateQueries({ queryKey: ["goals"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
    },
    onError: (err, variables) => {
      if (stopModalSessionRef.current !== variables.sessionId) {
        return;
      }
      setStopError(
        err instanceof ApiError ? err.message : "Failed to stop goal.",
      );
    },
  });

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

  const [routineToggleError, setRoutineToggleError] = useState<string | null>(
    null,
  );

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

  function handleGoalSubmit(event: FormEvent) {
    event.preventDefault();
    setGoalFormError(null);
    if (!goalTitle.trim()) {
      setGoalFormError("Goal title is required.");
      return;
    }
    const effectiveProjectId = selectedProject?.project_id ?? goalProjectId;
    if (!effectiveProjectId) {
      setGoalFormError("Select a project first.");
      return;
    }
    if (narrowScope && selectedRepos.length === 0) {
      setGoalFormError(
        "Select at least one repository when narrowing goal scope.",
      );
      return;
    }
    createGoalMutation.mutate({
      sessionId: goalModalSessionRef.current,
      body: {
        org_id: goalsQuery.data?.org_id,
        project_id: effectiveProjectId,
        title: goalTitle.trim(),
        description: goalDescription.trim() || undefined,
        allowed_repositories: narrowScope ? selectedRepos : undefined,
      },
    });
  }

  function handleRoutineSubmit(event: FormEvent) {
    event.preventDefault();
    setRoutineError(null);
    const effectiveProjectId = routineProjectId || projects[0]?.project_id || "";
    if (!effectiveProjectId) {
      setRoutineError("Select a project first.");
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
        project_id: effectiveProjectId,
        goal_id: routineGoalId || undefined,
        assigned_agent_id: routineAgentId || undefined,
        name: routineName.trim(),
        schedule_cron: routineCron.trim(),
        prompt_template: routinePrompt.trim(),
        enabled: true,
      },
    });
  }

  const goals = goalsQuery.data?.goals ?? [];
  const routines = routinesQuery.data?.routines ?? [];

  return (
    <>
      <div className="view-header">
        <div>
          <h1 className="view-title">Goals &amp; Schedules</h1>
          <p className="view-subtitle">
            Manual goal budgets with inherited project scope narrowing, Stop
            Goal controls, and recurring cron schedules
          </p>
        </div>
        <div className="pill-group">
          <button
            type="button"
            className="btn btn-primary btn-sm"
            onClick={openNewGoalModal}
          >
            + New Goal
          </button>
          <button
            type="button"
            className="btn btn-sm"
            onClick={openNewRoutineModal}
          >
            + New Routine
          </button>
        </div>
      </div>

      <div className="toolbar-row" style={{ marginBottom: 12 }}>
        <div className="tab-group" role="tablist" aria-label="Goals sections">
          <button
            type="button"
            role="tab"
            aria-selected={activeTab === "goals"}
            className={`tab-btn${activeTab === "goals" ? " active" : ""}`}
            onClick={() => setActiveTab("goals")}
          >
            Manual Goals ({goals.length})
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={activeTab === "routines"}
            className={`tab-btn${activeTab === "routines" ? " active" : ""}`}
            onClick={() => setActiveTab("routines")}
          >
            Recurring Schedules ({routines.length})
          </button>
        </div>
      </div>

      {activeTab === "goals" && goalsQuery.isError && goalsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh goals from dispatch-server. Showing last loaded
            data.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void goalsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {activeTab === "routines" && routinesQuery.isError && routinesQuery.data ? (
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
          {statusBanner}
        </div>
      ) : null}

      {activeTab === "goals" ? (
        goalsQuery.isLoading && !goalsQuery.data ? (
          <section className="placeholder-card">
            <p>Loading goals and scope policies...</p>
          </section>
        ) : goalsQuery.isError && !goalsQuery.data ? (
          <div className="offline-banner" role="status">
            <span>
              {goalsQuery.error instanceof ApiError &&
              goalsQuery.error.status === 401
                ? "Owner sign-in is required to view Goals."
                : "Unable to load goals from dispatch-server."}
            </span>
            <button
              type="button"
              className="btn btn-sm"
              onClick={() => void goalsQuery.refetch()}
            >
              Retry
            </button>
          </div>
        ) : goals.length === 0 ? (
          <section className="placeholder-card">
            <h2 className="dash-card-title">No Goals Created Yet</h2>
            <p>
              Create a goal to track active time, attempt budgets, and scope
              inheritance for related tickets.
            </p>
          </section>
        ) : (
          <div className="goals-grid">
            {goals.map((goal) => {
              const timeRatio =
                goal.guardrails.max_active_secs > 0
                  ? goal.usage.active_secs / goal.guardrails.max_active_secs
                  : 0;
              const attemptsRatio =
                goal.guardrails.max_attempts > 0
                  ? goal.usage.attempts / goal.guardrails.max_attempts
                  : 0;
              const reviewsRatio =
                goal.guardrails.max_review_rounds > 0
                  ? goal.usage.review_rounds /
                    goal.guardrails.max_review_rounds
                  : 0;

              return (
                <article
                  key={goal.id}
                  className="goal-card"
                  aria-label={`Goal ${goal.title}`}
                >
                  <div className="goal-card-head">
                    <div>
                      <div className="goal-title">{goal.title}</div>
                      <div className="goal-meta">
                        {goal.project_id} · {goal.done_tickets}/
                        {goal.total_tickets} done
                        {goal.blocked_tickets > 0
                          ? ` · ${goal.blocked_tickets} blocked`
                          : ""}
                      </div>
                    </div>
                    <div className="pill-group">
                      {goal.stopped ? (
                        <span className="pill pill-stopped">Stopped</span>
                      ) : (
                        <span className="pill">{goal.status}</span>
                      )}
                      {goal.guardrail_status.status === "exceeded" ? (
                        <span className="pill pill-stopped">
                          Limit Exceeded
                        </span>
                      ) : (
                        <span className="pill pill-done">Within Guardrails</span>
                      )}
                    </div>
                  </div>

                  {goal.description ? (
                    <p className="view-subtitle" style={{ margin: 0 }}>
                      {goal.description}
                    </p>
                  ) : null}

                  {/* Scope inheritance badges */}
                  <div className="scope-preview">
                    <div className="detail-section-title">
                      Scope ({goal.scope.inherited_from_project ? "Inherited from Project" : "Narrowed"})
                    </div>
                    <div className="pill-group">
                      {goal.scope.allowed_repositories.map((repo) => (
                        <span key={repo} className="pill">
                          {repo}
                        </span>
                      ))}
                      {goal.scope.allowed_environments.map((env) => (
                        <span key={env.name} className="pill pill-review">
                          {env.name}:{env.tier}
                        </span>
                      ))}
                      <span className="pill">
                        {goal.scope.allowed_actions.length} actions
                      </span>
                    </div>
                  </div>

                  {/* Guardrail gauges */}
                  <div className="gauge-list">
                    <div className="gauge-row">
                      <div className="gauge-label-row">
                        <span>Active Time</span>
                        <span>
                          {formatElapsedOverLimit(
                            goal.usage.active_secs,
                            goal.guardrails.max_active_secs,
                          )}
                        </span>
                      </div>
                      <div className="gauge-track">
                        <div
                          className={`gauge-fill ${gaugeTone(timeRatio)}`}
                          style={{
                            width: `${clampPercent(
                              goal.usage.active_secs,
                              goal.guardrails.max_active_secs,
                            )}%`,
                          }}
                        />
                      </div>
                    </div>

                    <div className="gauge-row">
                      <div className="gauge-label-row">
                        <span>Attempts</span>
                        <span>
                          {goal.usage.attempts} / {goal.guardrails.max_attempts}
                        </span>
                      </div>
                      <div className="gauge-track">
                        <div
                          className={`gauge-fill ${gaugeTone(attemptsRatio)}`}
                          style={{
                            width: `${clampPercent(
                              goal.usage.attempts,
                              goal.guardrails.max_attempts,
                            )}%`,
                          }}
                        />
                      </div>
                    </div>

                    <div className="gauge-row">
                      <div className="gauge-label-row">
                        <span>Review Rounds</span>
                        <span>
                          {goal.usage.review_rounds} /{" "}
                          {goal.guardrails.max_review_rounds}
                        </span>
                      </div>
                      <div className="gauge-track">
                        <div
                          className={`gauge-fill ${gaugeTone(reviewsRatio)}`}
                          style={{
                            width: `${clampPercent(
                              goal.usage.review_rounds,
                              goal.guardrails.max_review_rounds,
                            )}%`,
                          }}
                        />
                      </div>
                    </div>
                  </div>

                  {goal.stopped && goal.stop_reason ? (
                    <div className="form-error">
                      Stop reason: {goal.stop_reason}
                    </div>
                  ) : null}

                  <div className="toolbar-row">
                    <span className="ticket-id">
                      Updated {formatRelativeTime(goal.updated_at)}
                    </span>
                    <div className="pill-group">
                      <button
                        type="button"
                        className="btn btn-sm"
                        onClick={() =>
                          void navigate({
                            to: "/board",
                            search: { goalId: goal.id },
                          })
                        }
                      >
                        View Tickets
                      </button>
                      {!goal.stopped ? (
                        <button
                          type="button"
                          className="btn btn-sm btn-danger"
                          onClick={() => openStopGoalModal(goal)}
                        >
                          Stop Goal
                        </button>
                      ) : null}
                    </div>
                  </div>
                </article>
              );
            })}
          </div>
        )
      ) : routinesQuery.isLoading && !routinesQuery.data ? (
        <section className="placeholder-card">
          <p>Loading recurring schedules...</p>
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
        <section className="placeholder-card">
          <h2 className="dash-card-title">No Recurring Schedules</h2>
          <p>
            Create a routine with a 5-field cron expression to run recurring
            maintenance, triage, or verification prompts.
          </p>
        </section>
      ) : (
        <div className="stack-md">
          {routineToggleError ? (
            <div className="form-error" role="alert">
              {routineToggleError}
            </div>
          ) : null}
          {routines.map((routine) => (
            <article
              key={routine.id}
              className="dash-card"
              aria-label={`Routine ${routine.name}`}
            >
              <div className="dash-card-head">
                <div>
                  <div className="goal-title">{routine.name}</div>
                  <div className="goal-meta">
                    <code className="mono-ref">{routine.schedule_cron}</code> ·{" "}
                    {routine.project_id}
                    {routine.assigned_agent_name
                      ? ` · ${routine.assigned_agent_name}`
                      : ""}
                  </div>
                </div>
                <div className="pill-group">
                  <span
                    className={
                      routine.enabled ? "pill pill-done" : "pill pill-blocked"
                    }
                  >
                    {routine.enabled ? "Enabled" : "Paused"}
                  </span>
                  <button
                    type="button"
                    className="btn btn-sm"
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
              <p className="view-subtitle" style={{ margin: 0 }}>
                {routine.prompt_template}
              </p>
            </article>
          ))}
        </div>
      )}

      {/* + New Goal Modal */}
      {newGoalOpen ? (
        <div className="modal-backdrop" role="presentation">
          <form
            className="modal-dialog"
            role="dialog"
            aria-modal="true"
            aria-labelledby="new-goal-title"
            onSubmit={handleGoalSubmit}
          >
            <div className="modal-head">
              <h2 id="new-goal-title" className="modal-title">
                New Manual Goal
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={closeNewGoalModal}
              >
                Close
              </button>
            </div>
            <div className="modal-body">
              <div className="form-field">
                <label htmlFor="goal-project">Project</label>
                <select
                  id="goal-project"
                  className="field-select"
                  value={goalProjectId}
                  onChange={(e) => handleSelectGoalProject(e.target.value)}
                >
                  {projects.map((p) => (
                    <option key={p.project_id} value={p.project_id}>
                      {p.project_id}
                    </option>
                  ))}
                </select>
              </div>

              <div className="form-field">
                <label htmlFor="goal-title-input">Title</label>
                <input
                  id="goal-title-input"
                  className="field-input"
                  value={goalTitle}
                  onChange={(e) => setGoalTitle(e.target.value)}
                  placeholder="e.g. Harden OAuth session refresh"
                />
              </div>

              <div className="form-field">
                <label htmlFor="goal-desc-input">Description</label>
                <textarea
                  id="goal-desc-input"
                  className="field-textarea"
                  rows={3}
                  value={goalDescription}
                  onChange={(e) => setGoalDescription(e.target.value)}
                  placeholder="Expected deliverables and acceptance criteria..."
                />
              </div>

              {selectedProject ? (
                <div className="scope-preview">
                  <div className="toolbar-row">
                    <strong>Inherited Project Scope &amp; Guardrails</strong>
                    <label className="checkbox-inline">
                      <input
                        type="checkbox"
                        checked={narrowScope}
                        onChange={(e) => setNarrowScope(e.target.checked)}
                      />
                      Narrow scope
                    </label>
                  </div>
                  <div className="goal-meta">
                    Ceiling:{" "}
                    {formatGuardrailDuration(
                      selectedProject.goal_guardrails.max_active_secs,
                    )}{" "}
                    / {selectedProject.goal_guardrails.max_attempts} attempts /{" "}
                    {selectedProject.goal_guardrails.max_review_rounds} review
                    rounds
                  </div>
                  {narrowScope ? (
                    <div className="stack-sm">
                      <div className="detail-section-title">Repositories</div>
                      <div className="pill-group">
                        {selectedProject.allowed_repositories.map((repo) => (
                          <label key={repo} className="checkbox-inline">
                            <input
                              type="checkbox"
                              checked={selectedRepos.includes(repo)}
                              onChange={(e) =>
                                setSelectedRepos((prev) =>
                                  e.target.checked
                                    ? [...prev, repo]
                                    : prev.filter((r) => r !== repo),
                                )
                              }
                            />
                            {repo}
                          </label>
                        ))}
                      </div>
                    </div>
                  ) : (
                    <div className="pill-group">
                      {selectedProject.allowed_repositories.map((repo) => (
                        <span key={repo} className="pill">
                          {repo}
                        </span>
                      ))}
                    </div>
                  )}
                </div>
              ) : null}

              {goalFormError ? (
                <div className="form-error" role="alert">
                  {goalFormError}
                </div>
              ) : null}
            </div>
            <div className="modal-footer">
              <button
                type="button"
                className="btn"
                onClick={closeNewGoalModal}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="btn btn-primary"
                disabled={createGoalMutation.isPending}
              >
                Create Goal
              </button>
            </div>
          </form>
        </div>
      ) : null}

      {/* Stop Goal Confirmation Modal */}
      {stopTarget ? (
        <div className="modal-backdrop" role="presentation">
          <div
            className="modal-dialog"
            role="dialog"
            aria-modal="true"
            aria-labelledby="stop-goal-title"
          >
            <div className="modal-head">
              <h2 id="stop-goal-title" className="modal-title">
                Stop Goal — {stopTarget.title}
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={closeStopGoalModal}
              >
                Close
              </button>
            </div>
            <div className="modal-body">
              <p className="view-subtitle">
                Stopping this goal immediately records a durable{" "}
                <code>StopScope::Goal</code> control and propagates cancellation
                to all active executions under <strong>{stopTarget.id}</strong>.
              </p>
              <div className="form-field">
                <label htmlFor="stop-goal-reason">Reason</label>
                <input
                  id="stop-goal-reason"
                  className="field-input"
                  value={stopReason}
                  onChange={(e) => setStopReason(e.target.value)}
                  placeholder="e.g. Pausing release window for audit"
                />
              </div>
              {stopError ? (
                <div className="form-error" role="alert">
                  {stopError}
                </div>
              ) : null}
            </div>
            <div className="modal-footer">
              <button
                type="button"
                className="btn"
                onClick={closeStopGoalModal}
              >
                Cancel
              </button>
              <button
                type="button"
                className="btn btn-danger"
                disabled={stopGoalMutation.isPending}
                onClick={() =>
                  stopGoalMutation.mutate({
                    goal: stopTarget,
                    sessionId: stopModalSessionRef.current,
                    reason: stopReason.trim() || undefined,
                  })
                }
              >
                Confirm Stop Goal
              </button>
            </div>
          </div>
        </div>
      ) : null}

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
                New Recurring Schedule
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
                  <label htmlFor="routine-project">Project</label>
                  <select
                    id="routine-project"
                    className="field-select"
                    value={routineProjectId}
                    onChange={(e) => {
                      setRoutineProjectId(e.target.value);
                      setRoutineGoalId("");
                    }}
                  >
                    {projects.map((p) => (
                      <option key={p.project_id} value={p.project_id}>
                        {p.project_id}
                      </option>
                    ))}
                  </select>
                </div>
                <div className="form-field">
                  <label htmlFor="routine-cron">Cron (5-field)</label>
                  <input
                    id="routine-cron"
                    className="field-input mono-ref"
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
                  className="field-input"
                  value={routineName}
                  onChange={(e) => setRoutineName(e.target.value)}
                  placeholder="Weekday dependency audit"
                />
              </div>

              <div className="form-row-2">
                <div className="form-field">
                  <label htmlFor="routine-goal">Goal (optional)</label>
                  <select
                    id="routine-goal"
                    className="field-select"
                    value={routineGoalId}
                    onChange={(e) => setRoutineGoalId(e.target.value)}
                  >
                    <option value="">None</option>
                    {goals
                      .filter(
                        (g) =>
                          g.project_id === routineProjectId &&
                          g.status !== "completed" &&
                          g.status !== "cancelled",
                      )
                      .map((g) => (
                        <option key={g.id} value={g.id}>
                          {g.title}
                        </option>
                      ))}
                  </select>
                </div>
                <div className="form-field">
                  <label htmlFor="routine-agent">Agent (optional)</label>
                  <select
                    id="routine-agent"
                    className="field-select"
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
                  className="field-textarea"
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
                className="btn"
                onClick={closeNewRoutineModal}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="btn btn-primary"
                disabled={createRoutineMutation.isPending}
              >
                Create Routine
              </button>
            </div>
          </form>
        </div>
      ) : null}
    </>
  );
}
