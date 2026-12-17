import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  formatProjectLabel,
  formatRelativeTime,
  summarizeAgentScope,
} from "../lib/format";
import { formatElapsedOverLimit, formatGuardrailDuration } from "../lib/meta";
import type { ActionType, OwnerGoalDetail } from "../types";

function formatActionLabel(action: ActionType): string {
  return action.replace(/_/g, " ");
}

function gaugeTone(ratio: number): "" | "warn" | "danger" {
  if (ratio >= 0.95) return "danger";
  if (ratio >= 0.75) return "warn";
  return "";
}

function clampPercent(current: number, limit: number): number {
  if (limit <= 0) return 0;
  return Math.min(100, Math.max(0, Math.round((current / limit) * 100)));
}

function formatGoalStatusLabel(status: string): string {
  switch (status) {
    case "active":
      return "Active";
    case "paused":
      return "Paused";
    case "completed":
      return "Completed";
    case "cancelled":
      return "Cancelled";
    default:
      return status.charAt(0).toUpperCase() + status.slice(1);
  }
}

function goalStatusPillClass(status: string, stopped: boolean): string {
  if (stopped) return "pill pill-stopped";
  switch (status) {
    case "active":
      return "pill pill-running";
    case "completed":
      return "pill pill-done";
    case "paused":
      return "pill pill-blocked";
    case "cancelled":
      return "pill";
    default:
      return "pill";
  }
}

function formatEnvLabel(name: string, tier: string): string {
  if (name.trim().toLowerCase() === tier.trim().toLowerCase()) {
    return name;
  }
  return `${name} (${tier})`;
}

function formatCeilingHoursInput(secs: number): string {
  if (!Number.isFinite(secs) || secs <= 0) {
    return "";
  }
  const exact = secs / 3600;
  const rounded2 = Number(exact.toFixed(2));
  if (rounded2 > 0 && Math.round(rounded2 * 3600) === secs) {
    return String(rounded2);
  }
  const floored4 = Math.floor(exact * 10000) / 10000;
  if (floored4 > 0 && Math.round(floored4 * 3600) <= secs) {
    return String(floored4);
  }
  return String(exact);
}

export function GoalsView() {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const goalsQuery = useQuery({
    queryKey: ["goals"],
    queryFn: ({ signal }) => api.listGoals(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const projectsQuery = useQuery({
    queryKey: ["projects"],
    queryFn: ({ signal }) => api.listProjects(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  // + New Project modal state
  const [newGoalOpen, setNewGoalOpen] = useState(false);
  const [goalProjectId, setGoalProjectId] = useState("");
  const [goalTitle, setGoalTitle] = useState("");
  const [goalDescription, setGoalDescription] = useState("");
  const [selectedRepos, setSelectedRepos] = useState<string[]>([]);
  const [selectedEnvNames, setSelectedEnvNames] = useState<string[]>([]);
  const [selectedActions, setSelectedActions] = useState<ActionType[]>([]);
  const [goalMaxActiveHours, setGoalMaxActiveHours] = useState("");
  const [useCeilingActiveSecs, setUseCeilingActiveSecs] = useState(false);
  const [goalMaxAttempts, setGoalMaxAttempts] = useState("");
  const [goalMaxReviewRounds, setGoalMaxReviewRounds] = useState("");
  const [goalFormError, setGoalFormError] = useState<string | null>(null);
  const goalModalSessionRef = useRef(0);

  // Halt Project confirmation modal state
  const [stopTarget, setStopTarget] = useState<OwnerGoalDetail | null>(null);
  const [stopReason, setStopReason] = useState("");
  const [stopError, setStopError] = useState<string | null>(null);
  const [resumeError, setResumeError] = useState<string | null>(null);
  const [statusBanner, setStatusBanner] = useState<string | null>(null);
  const stopModalSessionRef = useRef(0);

  const projects = projectsQuery.data?.projects ?? [];
  const selectedProject =
    projects.find((p) => p.project_id === goalProjectId) ?? projects[0] ?? null;

  // Sync default product when `projects` finishes loading while `+ New Project` is open.
  // Scope and guardrails stay explicitly unselected until the owner chooses them.
  useEffect(() => {
    const first = projects[0];
    if (!newGoalOpen || !first) return;
    if (
      !goalProjectId ||
      !projects.some((p) => p.project_id === goalProjectId)
    ) {
      setGoalProjectId(first.project_id);
      setSelectedRepos([]);
      setSelectedEnvNames([]);
      setSelectedActions([]);
      setGoalMaxActiveHours("");
      setUseCeilingActiveSecs(false);
      setGoalMaxAttempts("");
      setGoalMaxReviewRounds("");
    }
  }, [newGoalOpen, projects, goalProjectId]);

  function openNewGoalModal() {
    goalModalSessionRef.current += 1;
    const first = projects[0];
    setGoalProjectId(first?.project_id ?? "");
    setSelectedRepos([]);
    setSelectedEnvNames([]);
    setSelectedActions([]);
    setGoalMaxActiveHours("");
    setUseCeilingActiveSecs(false);
    setGoalMaxAttempts("");
    setGoalMaxReviewRounds("");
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

  // Allow Escape key to dismiss whichever Projects modal is open.
  useEffect(() => {
    if (!newGoalOpen && !stopTarget) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      event.preventDefault();
      if (stopTarget) {
        closeStopGoalModal();
      } else if (newGoalOpen) {
        closeNewGoalModal();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [newGoalOpen, stopTarget]);

  function handleSelectGoalProject(projectId: string) {
    setGoalProjectId(projectId);
    setSelectedRepos([]);
    setSelectedEnvNames([]);
    setSelectedActions([]);
    setGoalMaxActiveHours("");
    setUseCeilingActiveSecs(false);
    setGoalMaxAttempts("");
    setGoalMaxReviewRounds("");
    setGoalFormError(null);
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
      setStatusBanner(`Created project "${created.title}".`);
      void queryClient.invalidateQueries({ queryKey: ["goals"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
    },
    onError: (err, variables) => {
      if (goalModalSessionRef.current !== variables.sessionId) {
        return;
      }
      setGoalFormError(
        err instanceof ApiError ? err.message : "Failed to create project.",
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
        `Halted project "${variables.goal.title}" (${res.affected_executions} active execution(s) cancelling).`,
      );
      void queryClient.invalidateQueries({ queryKey: ["goals"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["ticket-detail"] });
    },
    onError: (err, variables) => {
      if (stopModalSessionRef.current !== variables.sessionId) {
        return;
      }
      setStopError(
        err instanceof ApiError ? err.message : "Failed to stop project.",
      );
    },
  });

  const resumeGoalMutation = useMutation({
    mutationFn: (goal: OwnerGoalDetail) => api.resumeGoal(goal.id),
    onMutate: () => {
      setResumeError(null);
    },
    onSuccess: (_res, goal) => {
      setResumeError(null);
      setStatusBanner(
        `Resumed project "${goal.title}" — new agent runs can start again.`,
      );
      void queryClient.invalidateQueries({ queryKey: ["goals"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["ticket-detail"] });
    },
    onError: (err) => {
      setStatusBanner(null);
      setResumeError(
        err instanceof ApiError ? err.message : "Failed to resume project.",
      );
    },
  });

  function handleGoalSubmit(event: FormEvent) {
    event.preventDefault();
    setGoalFormError(null);
    if (!goalTitle.trim()) {
      setGoalFormError("Project title is required.");
      return;
    }
    const effectiveProjectId = selectedProject?.project_id ?? goalProjectId;
    if (!effectiveProjectId || !selectedProject) {
      setGoalFormError("Select a product first.");
      return;
    }
    if (
      selectedProject.allowed_repositories.length > 0 &&
      selectedRepos.length === 0
    ) {
      setGoalFormError("Select at least one repository for this project.");
      return;
    }
    if (
      selectedProject.allowed_actions.length > 0 &&
      selectedActions.length === 0
    ) {
      setGoalFormError("Select at least one allowed action for this project.");
      return;
    }

    const activeHoursNum = Number(goalMaxActiveHours.trim());
    const attemptsNum = Number(goalMaxAttempts.trim());
    const reviewRoundsNum = Number(goalMaxReviewRounds.trim());
    if (
      !goalMaxActiveHours.trim() ||
      !Number.isFinite(activeHoursNum) ||
      activeHoursNum <= 0
    ) {
      setGoalFormError(
        "Enter an active time guardrail (or click Use Product ceiling).",
      );
      return;
    }
    const maxActiveSecs = useCeilingActiveSecs
      ? selectedProject.goal_guardrails.max_active_secs
      : Math.round(activeHoursNum * 3600);
    if (maxActiveSecs < 1) {
      setGoalFormError("Active time must be at least 1 second.");
      return;
    }
    if (maxActiveSecs > selectedProject.goal_guardrails.max_active_secs) {
      setGoalFormError(
        `Active time cannot exceed the product ceiling (${formatGuardrailDuration(selectedProject.goal_guardrails.max_active_secs)}).`,
      );
      return;
    }
    if (
      !goalMaxAttempts.trim() ||
      !Number.isInteger(attemptsNum) ||
      attemptsNum < 1 ||
      attemptsNum > selectedProject.goal_guardrails.max_attempts
    ) {
      setGoalFormError(
        `Max attempts must be an integer between 1 and ${selectedProject.goal_guardrails.max_attempts}.`,
      );
      return;
    }
    if (
      !goalMaxReviewRounds.trim() ||
      !Number.isInteger(reviewRoundsNum) ||
      reviewRoundsNum < 1 ||
      reviewRoundsNum > selectedProject.goal_guardrails.max_review_rounds
    ) {
      setGoalFormError(
        `Review rounds must be an integer between 1 and ${selectedProject.goal_guardrails.max_review_rounds}.`,
      );
      return;
    }

    const chosenEnvs = selectedProject.allowed_environments.filter((env) =>
      selectedEnvNames.includes(env.name),
    );

    createGoalMutation.mutate({
      sessionId: goalModalSessionRef.current,
      body: {
        org_id: goalsQuery.data?.org_id,
        project_id: effectiveProjectId,
        title: goalTitle.trim(),
        description: goalDescription.trim() || undefined,
        allowed_repositories: selectedRepos,
        allowed_environments: chosenEnvs,
        allowed_actions: selectedActions,
        guardrails: {
          max_active_secs: maxActiveSecs,
          max_attempts: attemptsNum,
          max_review_rounds: reviewRoundsNum,
        },
      },
    });
  }

  const goals = goalsQuery.data?.goals ?? [];
  const activeCount = goals.filter(
    (g) => g.status === "active" && !g.stopped,
  ).length;

  return (
    <div className="proj-page">
      <header className="proj-header">
        <div className="proj-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="proj-title-row">
            <h1 className="dash-hero-title">Projects</h1>
            {goalsQuery.data ? (
              <span className="agents-count-meta">
                {goals.length} {goals.length === 1 ? "project" : "projects"}
                {activeCount > 0 ? ` · ${activeCount} active` : ""}
              </span>
            ) : null}
          </div>
        </div>

        <div className="proj-header-controls">
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={openNewGoalModal}
          >
            + New Project
          </button>

          <button
            type="button"
            className={`dash-action-icon${goalsQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh projects"
            onClick={() => void goalsQuery.refetch()}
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

      {goalsQuery.isError && goalsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh projects from dispatch-server. Showing last loaded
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

      {resumeError ? (
        <div className="error-banner" role="alert">
          <span>{resumeError}</span>
          <button
            type="button"
            className="inbox-banner-dismiss"
            aria-label="Dismiss error"
            onClick={() => setResumeError(null)}
          >
            ×
          </button>
        </div>
      ) : null}

      {goalsQuery.isLoading && !goalsQuery.data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">
            Loading projects and scope policies...
          </p>
        </section>
      ) : goalsQuery.isError && !goalsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            {goalsQuery.error instanceof ApiError &&
            goalsQuery.error.status === 401
              ? "Owner sign-in is required to view Projects."
              : "Unable to load projects from dispatch-server."}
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
        <section className="inbox-empty-card">
          <h2 className="inbox-empty-title">No Projects Created Yet</h2>
          <p className="inbox-empty-sub">
            Create a project to track active time, attempt budgets, and scope
            policies for related tickets.
          </p>
        </section>
      ) : (
        <div className="proj-grid">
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
                ? goal.usage.review_rounds / goal.guardrails.max_review_rounds
                : 0;
            const progressPct = clampPercent(
              goal.done_tickets,
              goal.total_tickets,
            );
            const isExceeded = goal.guardrail_status.status === "exceeded";

            return (
              <article
                key={goal.id}
                className={`proj-card${
                  goal.stopped || isExceeded ? " proj-card-alert" : ""
                }`}
                aria-label={`Project ${goal.title}`}
              >
                <div className="proj-card-head">
                  <div className="proj-card-eyebrow-row">
                    <span className="proj-product-tag">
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
                      {formatProjectLabel(goal.project_id)}
                    </span>
                    <div className="proj-status-badges">
                      <span
                        className={goalStatusPillClass(
                          goal.status,
                          goal.stopped,
                        )}
                      >
                        {goal.stopped
                          ? "Stopped"
                          : formatGoalStatusLabel(goal.status)}
                      </span>
                      {isExceeded ? (
                        <span className="pill pill-stopped">
                          Limit Exceeded
                        </span>
                      ) : null}
                    </div>
                  </div>

                  <h2
                    className="proj-card-title"
                    title={`Project ID: ${goal.id}`}
                  >
                    {goal.title}
                  </h2>

                  <div className="proj-objective-box">
                    <span className="proj-subcard-label">Agent brief</span>
                    <p
                      className={`proj-objective-text${!goal.description ? " is-empty" : ""}`}
                    >
                      {goal.description ||
                        "No project objective written yet."}
                    </p>
                  </div>
                </div>

                {/* Ticket progress */}
                <div className="proj-progress-block">
                  <div className="proj-progress-top">
                    <span className="proj-progress-count">
                      <strong>{goal.done_tickets}</strong> /{" "}
                      {goal.total_tickets} tickets done
                    </span>
                    <div className="proj-progress-pills">
                      {goal.in_progress_tickets > 0 ? (
                        <span className="proj-mini-stat is-running">
                          {goal.in_progress_tickets} in progress
                        </span>
                      ) : null}
                      {goal.blocked_tickets > 0 ? (
                        <span className="proj-mini-stat is-blocked">
                          {goal.blocked_tickets} blocked
                        </span>
                      ) : null}
                    </div>
                  </div>
                  <div className="proj-progress-track">
                    <div
                      className="proj-progress-fill"
                      style={{ width: `${progressPct}%` }}
                    />
                  </div>
                </div>

                {/* Scope block */}
                <div className="proj-subcard">
                  <div className="proj-subcard-head">
                    <span className="proj-subcard-label">Scope</span>
                    <span className="proj-subcard-meta">
                      {goal.scope.inherited_from_project
                        ? "Inherited from Product"
                        : "Custom"}
                    </span>
                  </div>
                  <p className="proj-scope-summary">
                    {summarizeAgentScope({
                      repositories: goal.scope.allowed_repositories,
                      environments: goal.scope.allowed_environments,
                      actions: goal.scope.allowed_actions,
                    })}
                  </p>
                  <div className="proj-scope-chips">
                    {goal.scope.allowed_repositories.map((repo) => (
                      <span
                        key={repo}
                        className="proj-chip proj-chip-mono"
                        title="Allowed repository"
                      >
                        <svg
                          width="11"
                          height="11"
                          viewBox="0 0 16 16"
                          fill="none"
                          aria-hidden="true"
                        >
                          <circle
                            cx="5"
                            cy="3.5"
                            r="1.5"
                            stroke="currentColor"
                            strokeWidth="1.3"
                          />
                          <circle
                            cx="11"
                            cy="5.5"
                            r="1.5"
                            stroke="currentColor"
                            strokeWidth="1.3"
                          />
                          <circle
                            cx="5"
                            cy="12.5"
                            r="1.5"
                            stroke="currentColor"
                            strokeWidth="1.3"
                          />
                          <path
                            d="M5 5v6M11 7v1.5a2 2 0 0 1-2 2H5"
                            stroke="currentColor"
                            strokeWidth="1.3"
                            strokeLinecap="round"
                          />
                        </svg>
                        {repo}
                      </span>
                    ))}
                    {goal.scope.allowed_environments.map((env) => (
                      <span
                        key={env.name}
                        className={`proj-chip${
                          env.tier === "production"
                            ? " proj-chip-prod"
                            : " proj-chip-env"
                        }`}
                        title={`Target environment (${env.tier})`}
                      >
                        {formatEnvLabel(env.name, env.tier)}
                      </span>
                    ))}
                    <span
                      className="proj-chip"
                      title={goal.scope.allowed_actions.join(", ")}
                    >
                      {goal.scope.allowed_actions.length}{" "}
                      {goal.scope.allowed_actions.length === 1
                        ? "action"
                        : "actions"}
                    </span>
                  </div>
                </div>

                {/* Guardrail gauges */}
                <div className="proj-subcard">
                  <div className="proj-subcard-head">
                    <span className="proj-subcard-label">Guardrails</span>
                    <span
                      className={`proj-guardrail-pill${
                        isExceeded ? " is-exceeded" : " is-ok"
                      }`}
                    >
                      <span
                        className="proj-guardrail-dot"
                        aria-hidden="true"
                      />
                      {isExceeded ? "Limit exceeded" : "Within limits"}
                    </span>
                  </div>
                  <div className="gauge-list">
                    <div className="gauge-row">
                      <div className="gauge-label-row">
                        <span>Active Time</span>
                        <span className="proj-gauge-val">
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
                        <span className="proj-gauge-val">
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
                        <span className="proj-gauge-val">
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
                </div>

                {goal.stopped && goal.stop_reason ? (
                  <div className="form-error">
                    Stop reason: {goal.stop_reason}
                  </div>
                ) : null}

                <div className="proj-card-footer">
                  <span className="proj-updated-time">
                    Updated {formatRelativeTime(goal.updated_at)}
                  </span>
                  <div className="proj-footer-actions">
                    <button
                      type="button"
                      className="roster-action-btn"
                      onClick={() =>
                        void navigate({
                          to: "/board",
                          search: { goalId: goal.id },
                        })
                      }
                    >
                      View Tickets ↗
                    </button>
                    {goal.stopped ? (
                      <button
                        type="button"
                        className="proj-resume-btn"
                        disabled={resumeGoalMutation.isPending}
                        onClick={() => resumeGoalMutation.mutate(goal)}
                      >
                        {resumeGoalMutation.isPending
                          ? "Resuming..."
                          : "Resume Project"}
                      </button>
                    ) : (
                      <button
                        type="button"
                        className="proj-stop-btn"
                        onClick={() => openStopGoalModal(goal)}
                      >
                        Halt Project
                      </button>
                    )}
                  </div>
                </div>
              </article>
            );
          })}
        </div>
      )}

      {/* + New Project Modal */}
      {newGoalOpen ? (
        <div className="modal-backdrop" role="presentation">
          <form
            className="modal-dialog modal-dialog-wide"
            role="dialog"
            aria-modal="true"
            aria-labelledby="new-goal-title"
            onSubmit={handleGoalSubmit}
          >
            <div className="modal-head">
              <h2 id="new-goal-title" className="modal-title">
                New Project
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
                <label htmlFor="goal-project">Product</label>
                <select
                  id="goal-project"
                  className="field-select inbox-field-control"
                  value={goalProjectId}
                  onChange={(e) => handleSelectGoalProject(e.target.value)}
                >
                  {projects.map((p) => (
                    <option key={p.project_id} value={p.project_id}>
                      {formatProjectLabel(p.project_id)}
                    </option>
                  ))}
                </select>
              </div>

              <div className="form-field">
                <label htmlFor="goal-title-input">Title</label>
                <input
                  id="goal-title-input"
                  className="field-input inbox-field-control"
                  value={goalTitle}
                  onChange={(e) => setGoalTitle(e.target.value)}
                  placeholder="e.g. Harden OAuth session refresh"
                />
              </div>

              <div className="form-field">
                <label htmlFor="goal-desc-input">Description</label>
                <textarea
                  id="goal-desc-input"
                  className="field-textarea inbox-note-input"
                  rows={3}
                  value={goalDescription}
                  onChange={(e) => setGoalDescription(e.target.value)}
                  placeholder="Expected deliverables and acceptance criteria..."
                />
              </div>

              {selectedProject ? (
                <>
                  <div className="goal-scope-section">
                    <div className="goal-scope-head">
                      <div>
                        <div className="proj-subcard-label">Project Scope</div>
                        <span className="goal-scope-hint">
                          Choose what this project is allowed to access from{" "}
                          {formatProjectLabel(selectedProject.project_id)}.
                        </span>
                      </div>
                      <button
                        type="button"
                        className="roster-inline-link"
                        onClick={() => {
                          const allSelected =
                            selectedRepos.length ===
                              selectedProject.allowed_repositories.length &&
                            selectedEnvNames.length ===
                              selectedProject.allowed_environments.length &&
                            selectedActions.length ===
                              selectedProject.allowed_actions.length;
                          if (allSelected) {
                            setSelectedRepos([]);
                            setSelectedEnvNames([]);
                            setSelectedActions([]);
                          } else {
                            setSelectedRepos([
                              ...selectedProject.allowed_repositories,
                            ]);
                            setSelectedEnvNames(
                              selectedProject.allowed_environments.map(
                                (e) => e.name,
                              ),
                            );
                            setSelectedActions([
                              ...selectedProject.allowed_actions,
                            ]);
                          }
                        }}
                      >
                        {selectedRepos.length ===
                          selectedProject.allowed_repositories.length &&
                        selectedEnvNames.length ===
                          selectedProject.allowed_environments.length &&
                        selectedActions.length ===
                          selectedProject.allowed_actions.length
                          ? "Clear all"
                          : "Select all"}
                      </button>
                    </div>

                    <div className="goal-scope-group">
                      <div className="goal-scope-group-label">
                        Repositories <span className="goal-req">*</span>
                      </div>
                      <div className="goal-chip-picker">
                        {selectedProject.allowed_repositories.map((repo) => {
                          const checked = selectedRepos.includes(repo);
                          return (
                            <label
                              key={repo}
                              className={`goal-pick-chip goal-pick-mono${checked ? " is-checked" : ""}`}
                            >
                              <input
                                type="checkbox"
                                checked={checked}
                                onChange={(e) =>
                                  setSelectedRepos((prev) =>
                                    e.target.checked
                                      ? [...prev, repo]
                                      : prev.filter((r) => r !== repo),
                                  )
                                }
                              />
                              <span>{repo}</span>
                            </label>
                          );
                        })}
                      </div>
                    </div>

                    {selectedProject.allowed_environments.length > 0 ? (
                      <div className="goal-scope-group">
                        <div className="goal-scope-group-label">
                          Environments (optional)
                        </div>
                        <div className="goal-chip-picker">
                          {selectedProject.allowed_environments.map((env) => {
                            const checked = selectedEnvNames.includes(env.name);
                            return (
                              <label
                                key={env.name}
                                className={`goal-pick-chip${checked ? " is-checked" : ""}`}
                              >
                                <input
                                  type="checkbox"
                                  checked={checked}
                                  onChange={(e) =>
                                    setSelectedEnvNames((prev) =>
                                      e.target.checked
                                        ? [...prev, env.name]
                                        : prev.filter((n) => n !== env.name),
                                    )
                                  }
                                />
                                <span>{formatEnvLabel(env.name, env.tier)}</span>
                              </label>
                            );
                          })}
                        </div>
                      </div>
                    ) : null}

                    <div className="goal-scope-group">
                      <div className="goal-scope-group-label">
                        Allowed Actions <span className="goal-req">*</span>
                      </div>
                      <div className="goal-chip-picker">
                        {selectedProject.allowed_actions.map((action) => {
                          const checked = selectedActions.includes(action);
                          return (
                            <label
                              key={action}
                              className={`goal-pick-chip${checked ? " is-checked" : ""}`}
                            >
                              <input
                                type="checkbox"
                                checked={checked}
                                onChange={(e) =>
                                  setSelectedActions((prev) =>
                                    e.target.checked
                                      ? [...prev, action]
                                      : prev.filter((a) => a !== action),
                                  )
                                }
                              />
                              <span>{formatActionLabel(action)}</span>
                            </label>
                          );
                        })}
                      </div>
                    </div>
                  </div>

                  <div className="goal-scope-section">
                    <div className="goal-scope-head">
                      <div>
                        <div className="proj-subcard-label">Guardrails</div>
                        <span className="goal-scope-hint">
                          Ceiling:{" "}
                          {formatGuardrailDuration(
                            selectedProject.goal_guardrails.max_active_secs,
                          )}{" "}
                          · {selectedProject.goal_guardrails.max_attempts}{" "}
                          attempts ·{" "}
                          {selectedProject.goal_guardrails.max_review_rounds}{" "}
                          reviews
                        </span>
                      </div>
                      <button
                        type="button"
                        className="roster-inline-link"
                        onClick={() => {
                          setGoalMaxActiveHours(
                            formatCeilingHoursInput(
                              selectedProject.goal_guardrails.max_active_secs,
                            ),
                          );
                          setUseCeilingActiveSecs(true);
                          setGoalMaxAttempts(
                            String(
                              selectedProject.goal_guardrails.max_attempts,
                            ),
                          );
                          setGoalMaxReviewRounds(
                            String(
                              selectedProject.goal_guardrails.max_review_rounds,
                            ),
                          );
                        }}
                      >
                        Use Product ceiling
                      </button>
                    </div>

                    <div className="goal-guardrail-inputs">
                      <div className="form-field">
                        <label htmlFor="goal-max-active-hours">
                          Active Time (hrs)
                        </label>
                        <input
                          id="goal-max-active-hours"
                          type="number"
                          step="any"
                          min="0"
                          max={
                            selectedProject.goal_guardrails.max_active_secs /
                            3600
                          }
                          className="field-input inbox-field-control"
                          value={goalMaxActiveHours}
                          onChange={(e) => {
                            setUseCeilingActiveSecs(false);
                            setGoalMaxActiveHours(e.target.value);
                          }}
                          placeholder={`Max ${formatCeilingHoursInput(selectedProject.goal_guardrails.max_active_secs)}`}
                        />
                      </div>
                      <div className="form-field">
                        <label htmlFor="goal-max-attempts">Max Attempts</label>
                        <input
                          id="goal-max-attempts"
                          type="number"
                          min="1"
                          max={selectedProject.goal_guardrails.max_attempts}
                          className="field-input inbox-field-control"
                          value={goalMaxAttempts}
                          onChange={(e) => setGoalMaxAttempts(e.target.value)}
                          placeholder={`Max ${selectedProject.goal_guardrails.max_attempts}`}
                        />
                      </div>
                      <div className="form-field">
                        <label htmlFor="goal-max-reviews">Review Rounds</label>
                        <input
                          id="goal-max-reviews"
                          type="number"
                          min="1"
                          max={
                            selectedProject.goal_guardrails.max_review_rounds
                          }
                          className="field-input inbox-field-control"
                          value={goalMaxReviewRounds}
                          onChange={(e) =>
                            setGoalMaxReviewRounds(e.target.value)
                          }
                          placeholder={`Max ${selectedProject.goal_guardrails.max_review_rounds}`}
                        />
                      </div>
                    </div>
                  </div>
                </>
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
                className="inbox-btn"
                onClick={closeNewGoalModal}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="inbox-btn inbox-btn-primary"
                disabled={createGoalMutation.isPending}
              >
                Create Project
              </button>
            </div>
          </form>
        </div>
      ) : null}

      {/* Halt Project Confirmation Modal */}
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
                Halt Project — {stopTarget.title}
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
              <div className="halt-warning-box" role="note">
                <div className="halt-warning-title">
                  What happens if you confirm
                </div>
                <ul className="halt-warning-list">
                  <li>
                    <strong>Cancels all active runs</strong> currently executing
                    under <strong>{stopTarget.title}</strong>.
                  </li>
                  <li>
                    <strong>Blocks new runs</strong> from starting on any ticket
                    in this project.
                  </li>
                  <li>
                    <strong>Cancelled runs stay stopped:</strong> you can click{" "}
                    <strong>Resume Project</strong> later to allow new runs to
                    start.
                  </li>
                </ul>
              </div>
              <div className="form-field">
                <label htmlFor="stop-goal-reason">Reason</label>
                <input
                  id="stop-goal-reason"
                  className="field-input inbox-field-control"
                  value={stopReason}
                  onChange={(e) => setStopReason(e.target.value)}
                  placeholder="e.g. Halting release window for audit"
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
                className="inbox-btn"
                onClick={closeStopGoalModal}
              >
                Cancel
              </button>
              <button
                type="button"
                className="inbox-btn proj-btn-danger"
                disabled={stopGoalMutation.isPending}
                onClick={() =>
                  stopGoalMutation.mutate({
                    goal: stopTarget,
                    sessionId: stopModalSessionRef.current,
                    reason: stopReason.trim() || undefined,
                  })
                }
              >
                {stopGoalMutation.isPending
                  ? "Halting..."
                  : "Confirm Halt Project"}
              </button>
            </div>
          </div>
        </div>
      ) : null}
    </div>
  );
}
