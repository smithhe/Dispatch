import { useEffect, useMemo, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import {
  formatRelativeTime,
  resolveProductName,
  summarizeAgentScope,
} from "../lib/format";
import { formatElapsedOverLimit, formatGuardrailDuration } from "../lib/meta";
import type { ActionType, OwnerProjectDetail } from "../types";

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

function formatProjectStatusLabel(status: string): string {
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

function projectStatusPillClass(status: string, stopped: boolean): string {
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

export function ProjectsView({
  initialProductId,
}: {
  initialProductId?: string;
} = {}) {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const projectsQuery = useQuery({
    queryKey: ["projects", initialProductId ?? ""],
    queryFn: ({ signal }) =>
      api.listProjects(
        initialProductId ? { product_id: initialProductId } : undefined,
        signal,
      ),
    staleTime: 15_000,
    retry: false,
  });

  const productsQuery = useQuery({
    queryKey: ["products"],
    queryFn: ({ signal }) => api.listProducts(undefined, signal),
    staleTime: 30_000,
    retry: false,
  });

  // + New Project modal state
  const [newProjectOpen, setNewProjectOpen] = useState(false);
  const [projectProductId, setProjectProductId] = useState("");
  const [projectTitle, setProjectTitle] = useState("");
  const [projectDescription, setProjectDescription] = useState("");
  const [selectedRepos, setSelectedRepos] = useState<string[]>([]);
  const [selectedEnvNames, setSelectedEnvNames] = useState<string[]>([]);
  const [selectedActions, setSelectedActions] = useState<ActionType[]>([]);
  const [projectMaxActiveHours, setProjectMaxActiveHours] = useState("");
  const [useCeilingActiveSecs, setUseCeilingActiveSecs] = useState(false);
  const [projectMaxAttempts, setProjectMaxAttempts] = useState("");
  const [projectMaxReviewRounds, setProjectMaxReviewRounds] = useState("");
  const [projectFormError, setProjectFormError] = useState<string | null>(null);
  const projectModalSessionRef = useRef(0);

  // Halt Project confirmation modal state
  const [stopTarget, setStopTarget] = useState<OwnerProjectDetail | null>(null);
  const [stopReason, setStopReason] = useState("");
  const [stopError, setStopError] = useState<string | null>(null);
  const [resumeError, setResumeError] = useState<string | null>(null);
  const [statusBanner, setStatusBanner] = useState<string | null>(null);
  const stopModalSessionRef = useRef(0);

  const products = useMemo(
    () => productsQuery.data?.products ?? [],
    [productsQuery.data?.products],
  );
  const activeProducts = useMemo(
    () => products.filter((p) => p.status !== "archived"),
    [products],
  );
  const selectableProducts = activeProducts;
  const allProductsArchived =
    products.length > 0 && selectableProducts.length === 0;
  const selectedProduct =
    selectableProducts.find((p) => p.product_id === projectProductId) ??
    selectableProducts[0] ??
    null;

  // Sync default product when `products` finishes loading while `+ New Project` is open.
  // Scope and guardrails stay explicitly unselected until the owner chooses them.
  useEffect(() => {
    if (!newProjectOpen) return;
    const preferred =
      (initialProductId
        ? selectableProducts.find((p) => p.product_id === initialProductId)
        : undefined) ?? selectableProducts[0];
    if (!preferred) {
      if (projectProductId !== "") {
        setProjectProductId("");
      }
      return;
    }
    if (
      !projectProductId ||
      !selectableProducts.some((p) => p.product_id === projectProductId)
    ) {
      setProjectProductId(preferred.product_id);
      setSelectedRepos([]);
      setSelectedEnvNames([]);
      setSelectedActions([]);
      setProjectMaxActiveHours("");
      setUseCeilingActiveSecs(false);
      setProjectMaxAttempts("");
      setProjectMaxReviewRounds("");
    }
  }, [newProjectOpen, selectableProducts, projectProductId, initialProductId]);

  function openNewProjectModal() {
    projectModalSessionRef.current += 1;
    const preferred =
      (initialProductId
        ? selectableProducts.find((p) => p.product_id === initialProductId)
        : undefined) ?? selectableProducts[0];
    setProjectProductId(preferred?.product_id ?? "");
    setSelectedRepos([]);
    setSelectedEnvNames([]);
    setSelectedActions([]);
    setProjectMaxActiveHours("");
    setUseCeilingActiveSecs(false);
    setProjectMaxAttempts("");
    setProjectMaxReviewRounds("");
    setProjectTitle("");
    setProjectDescription("");
    setProjectFormError(null);
    setNewProjectOpen(true);
  }

  function closeNewProjectModal() {
    projectModalSessionRef.current += 1;
    setNewProjectOpen(false);
    setProjectFormError(null);
  }

  function openStopProjectModal(project: OwnerProjectDetail) {
    stopModalSessionRef.current += 1;
    setStopTarget(project);
    setStopReason("");
    setStopError(null);
  }

  function closeStopProjectModal() {
    stopModalSessionRef.current += 1;
    setStopTarget(null);
    setStopReason("");
    setStopError(null);
  }

  // Allow Escape key to dismiss whichever Projects modal is open.
  useEffect(() => {
    if (!newProjectOpen && !stopTarget) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) {
        return;
      }
      event.preventDefault();
      if (stopTarget) {
        closeStopProjectModal();
      } else if (newProjectOpen) {
        closeNewProjectModal();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [newProjectOpen, stopTarget]);

  function handleSelectProjectProduct(productId: string) {
    setProjectProductId(productId);
    setSelectedRepos([]);
    setSelectedEnvNames([]);
    setSelectedActions([]);
    setProjectMaxActiveHours("");
    setUseCeilingActiveSecs(false);
    setProjectMaxAttempts("");
    setProjectMaxReviewRounds("");
    setProjectFormError(null);
  }

  const createProjectMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      body: Parameters<typeof api.createProject>[0];
    }) => api.createProject(payload.body),
    onSuccess: (created, variables) => {
      if (projectModalSessionRef.current === variables.sessionId) {
        setNewProjectOpen(false);
        setProjectFormError(null);
      }
      setStatusBanner(`Created project "${created.title}".`);
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["products"] });
    },
    onError: (err, variables) => {
      if (projectModalSessionRef.current !== variables.sessionId) {
        return;
      }
      setProjectFormError(
        err instanceof ApiError ? err.message : "Failed to create project.",
      );
    },
  });

  const stopProjectMutation = useMutation({
    mutationFn: (payload: {
      project: OwnerProjectDetail;
      sessionId: number;
      reason?: string;
    }) =>
      api.stopProject(payload.project.id, {
        reason: payload.reason,
      }),
    onSuccess: (res, variables) => {
      if (stopModalSessionRef.current === variables.sessionId) {
        setStopTarget(null);
        setStopReason("");
        setStopError(null);
      }
      setStatusBanner(
        `Halted project "${variables.project.title}" (${res.affected_executions} active execution(s) cancelling).`,
      );
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["products"] });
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

  const resumeProjectMutation = useMutation({
    mutationFn: (project: OwnerProjectDetail) => api.resumeProject(project.id),
    onMutate: () => {
      setResumeError(null);
    },
    onSuccess: (_res, project) => {
      setResumeError(null);
      setStatusBanner(
        `Resumed project "${project.title}" — new agent runs can start again.`,
      );
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["products"] });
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

  function handleProjectSubmit(event: FormEvent) {
    event.preventDefault();
    setProjectFormError(null);
    if (!projectTitle.trim()) {
      setProjectFormError("Project title is required.");
      return;
    }
    const effectiveProductId = selectedProduct?.product_id ?? projectProductId;
    if (!effectiveProductId || !selectedProduct) {
      setProjectFormError("Select a product first.");
      return;
    }
    if (
      selectedProduct.allowed_repositories.length > 0 &&
      selectedRepos.length === 0
    ) {
      setProjectFormError("Select at least one repository for this project.");
      return;
    }
    if (
      selectedProduct.allowed_actions.length > 0 &&
      selectedActions.length === 0
    ) {
      setProjectFormError("Select at least one allowed action for this project.");
      return;
    }

    const activeHoursNum = Number(projectMaxActiveHours.trim());
    const attemptsNum = Number(projectMaxAttempts.trim());
    const reviewRoundsNum = Number(projectMaxReviewRounds.trim());
    if (
      !projectMaxActiveHours.trim() ||
      !Number.isFinite(activeHoursNum) ||
      activeHoursNum <= 0
    ) {
      setProjectFormError(
        "Enter an active time guardrail (or click Use Product ceiling).",
      );
      return;
    }
    const maxActiveSecs = useCeilingActiveSecs
      ? selectedProduct.project_guardrails.max_active_secs
      : Math.round(activeHoursNum * 3600);
    if (maxActiveSecs < 1) {
      setProjectFormError("Active time must be at least 1 second.");
      return;
    }
    if (maxActiveSecs > selectedProduct.project_guardrails.max_active_secs) {
      setProjectFormError(
        `Active time cannot exceed the product ceiling (${formatGuardrailDuration(selectedProduct.project_guardrails.max_active_secs)}).`,
      );
      return;
    }
    if (
      !projectMaxAttempts.trim() ||
      !Number.isInteger(attemptsNum) ||
      attemptsNum < 1 ||
      attemptsNum > selectedProduct.project_guardrails.max_attempts
    ) {
      setProjectFormError(
        `Max attempts must be an integer between 1 and ${selectedProduct.project_guardrails.max_attempts}.`,
      );
      return;
    }
    if (
      !projectMaxReviewRounds.trim() ||
      !Number.isInteger(reviewRoundsNum) ||
      reviewRoundsNum < 1 ||
      reviewRoundsNum > selectedProduct.project_guardrails.max_review_rounds
    ) {
      setProjectFormError(
        `Review rounds must be an integer between 1 and ${selectedProduct.project_guardrails.max_review_rounds}.`,
      );
      return;
    }

    const chosenEnvs = selectedProduct.allowed_environments.filter((env) =>
      selectedEnvNames.includes(env.name),
    );

    createProjectMutation.mutate({
      sessionId: projectModalSessionRef.current,
      body: {
        org_id: projectsQuery.data?.org_id,
        product_id: effectiveProductId,
        title: projectTitle.trim(),
        description: projectDescription.trim() || undefined,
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

  const projects = projectsQuery.data?.projects ?? [];
  const activeCount = projects.filter(
    (g) => g.status === "active" && !g.stopped,
  ).length;

  return (
    <div className="proj-page">
      <header className="proj-header">
        <div className="proj-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="proj-title-row">
            <h1 className="dash-hero-title">Projects</h1>
            {projectsQuery.data ? (
              <span className="agents-count-meta">
                {projects.length} {projects.length === 1 ? "project" : "projects"}
                {activeCount > 0 ? ` · ${activeCount} active` : ""}
              </span>
            ) : null}
          </div>
        </div>

        <div className="proj-header-controls">
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={openNewProjectModal}
          >
            + New Project
          </button>

          <button
            type="button"
            className={`dash-action-icon${projectsQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh projects"
            onClick={() => void projectsQuery.refetch()}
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

      {projectsQuery.isError && projectsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh projects from dispatch-server. Showing last loaded
            data.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void projectsQuery.refetch()}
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

      {initialProductId ? (
        <div className="proj-filter-chip-bar" role="status">
          <span>
            Filtered to product:{" "}
            <strong>
              {resolveProductName(
                initialProductId,
                products.find((p) => p.product_id === initialProductId)?.name,
              )}
            </strong>
          </span>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={() => void navigate({ to: "/projects", search: {} })}
          >
            Show all products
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

      {projectsQuery.isLoading && !projectsQuery.data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">
            Loading projects and scope policies...
          </p>
        </section>
      ) : projectsQuery.isError && !projectsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            {projectsQuery.error instanceof ApiError &&
            projectsQuery.error.status === 401
              ? "Owner sign-in is required to view Projects."
              : "Unable to load projects from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void projectsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : projects.length === 0 ? (
        <section className="inbox-empty-card">
          <h2 className="inbox-empty-title">No Projects Created Yet</h2>
          <p className="inbox-empty-sub">
            Create a project to track active time, attempt budgets, and scope
            policies for related tickets.
          </p>
        </section>
      ) : (
        <div className="proj-grid">
          {projects.map((project) => {
            const timeRatio =
              project.guardrails.max_active_secs > 0
                ? project.usage.active_secs / project.guardrails.max_active_secs
                : 0;
            const attemptsRatio =
              project.guardrails.max_attempts > 0
                ? project.usage.attempts / project.guardrails.max_attempts
                : 0;
            const reviewsRatio =
              project.guardrails.max_review_rounds > 0
                ? project.usage.review_rounds / project.guardrails.max_review_rounds
                : 0;
            const progressPct = clampPercent(
              project.done_tickets,
              project.total_tickets,
            );
            const isExceeded = project.guardrail_status.status === "exceeded";

            return (
              <article
                key={project.id}
                className={`proj-card${
                  project.stopped || isExceeded ? " proj-card-alert" : ""
                }`}
                aria-label={`Project ${project.title}`}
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
                      {resolveProductName(
                        project.product_id,
                        project.product_name,
                      )}
                    </span>
                    <div className="proj-status-badges">
                      <span
                        className={projectStatusPillClass(
                          project.status,
                          project.stopped,
                        )}
                      >
                        {project.stopped
                          ? "Stopped"
                          : formatProjectStatusLabel(project.status)}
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
                    title={`Project ID: ${project.id}`}
                  >
                    {project.title}
                  </h2>

                  <div className="proj-objective-box">
                    <span className="proj-subcard-label">Agent brief</span>
                    <p
                      className={`proj-objective-text${!project.description ? " is-empty" : ""}`}
                    >
                      {project.description ||
                        "No project objective written yet."}
                    </p>
                  </div>
                </div>

                {/* Ticket progress */}
                <div className="proj-progress-block">
                  <div className="proj-progress-top">
                    <span className="proj-progress-count">
                      <strong>{project.done_tickets}</strong> /{" "}
                      {project.total_tickets} tickets done
                    </span>
                    <div className="proj-progress-pills">
                      {project.in_progress_tickets > 0 ? (
                        <span className="proj-mini-stat is-running">
                          {project.in_progress_tickets} in progress
                        </span>
                      ) : null}
                      {project.blocked_tickets > 0 ? (
                        <span className="proj-mini-stat is-blocked">
                          {project.blocked_tickets} blocked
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
                      {project.scope.inherited_from_product
                        ? "Inherited from Product"
                        : "Custom"}
                    </span>
                  </div>
                  <p className="proj-scope-summary">
                    {summarizeAgentScope({
                      repositories: project.scope.allowed_repositories,
                      environments: project.scope.allowed_environments,
                      actions: project.scope.allowed_actions,
                    })}
                  </p>
                  <div className="proj-scope-chips">
                    {project.scope.allowed_repositories.map((repo) => (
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
                    {project.scope.allowed_environments.map((env) => (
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
                      title={project.scope.allowed_actions.join(", ")}
                    >
                      {project.scope.allowed_actions.length}{" "}
                      {project.scope.allowed_actions.length === 1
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
                            project.usage.active_secs,
                            project.guardrails.max_active_secs,
                          )}
                        </span>
                      </div>
                      <div className="gauge-track">
                        <div
                          className={`gauge-fill ${gaugeTone(timeRatio)}`}
                          style={{
                            width: `${clampPercent(
                              project.usage.active_secs,
                              project.guardrails.max_active_secs,
                            )}%`,
                          }}
                        />
                      </div>
                    </div>

                    <div className="gauge-row">
                      <div className="gauge-label-row">
                        <span>Attempts</span>
                        <span className="proj-gauge-val">
                          {project.usage.attempts} / {project.guardrails.max_attempts}
                        </span>
                      </div>
                      <div className="gauge-track">
                        <div
                          className={`gauge-fill ${gaugeTone(attemptsRatio)}`}
                          style={{
                            width: `${clampPercent(
                              project.usage.attempts,
                              project.guardrails.max_attempts,
                            )}%`,
                          }}
                        />
                      </div>
                    </div>

                    <div className="gauge-row">
                      <div className="gauge-label-row">
                        <span>Review Rounds</span>
                        <span className="proj-gauge-val">
                          {project.usage.review_rounds} /{" "}
                          {project.guardrails.max_review_rounds}
                        </span>
                      </div>
                      <div className="gauge-track">
                        <div
                          className={`gauge-fill ${gaugeTone(reviewsRatio)}`}
                          style={{
                            width: `${clampPercent(
                              project.usage.review_rounds,
                              project.guardrails.max_review_rounds,
                            )}%`,
                          }}
                        />
                      </div>
                    </div>
                  </div>
                </div>

                {project.stopped && project.stop_reason ? (
                  <div className="form-error">
                    Stop reason: {project.stop_reason}
                  </div>
                ) : null}

                <div className="proj-card-footer">
                  <span className="proj-updated-time">
                    Updated {formatRelativeTime(project.updated_at)}
                  </span>
                  <div className="proj-footer-actions">
                    <button
                      type="button"
                      className="roster-action-btn"
                      onClick={() =>
                        void navigate({
                          to: "/board",
                          search: { projectId: project.id },
                        })
                      }
                    >
                      View Tickets ↗
                    </button>
                    {project.stopped ? (
                      <button
                        type="button"
                        className="proj-resume-btn"
                        disabled={resumeProjectMutation.isPending}
                        onClick={() => resumeProjectMutation.mutate(project)}
                      >
                        {resumeProjectMutation.isPending
                          ? "Resuming..."
                          : "Resume Project"}
                      </button>
                    ) : (
                      <button
                        type="button"
                        className="proj-stop-btn"
                        onClick={() => openStopProjectModal(project)}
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
      {newProjectOpen ? (
        <div className="modal-backdrop" role="presentation">
          <form
            className="modal-dialog modal-dialog-wide"
            role="dialog"
            aria-modal="true"
            aria-labelledby="new-project-title"
            onSubmit={handleProjectSubmit}
          >
            <div className="modal-head">
              <h2 id="new-project-title" className="modal-title">
                New Project
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={closeNewProjectModal}
              >
                Close
              </button>
            </div>
            <div className="modal-body">
              <div className="form-field">
                <label htmlFor="project-product">Product</label>
                <select
                  id="project-product"
                  className="field-select inbox-field-control"
                  value={projectProductId}
                  disabled={selectableProducts.length === 0}
                  onChange={(e) => handleSelectProjectProduct(e.target.value)}
                >
                  {selectableProducts.length === 0 ? (
                    <option value="">No active products available</option>
                  ) : null}
                  {selectableProducts.map((p) => (
                    <option key={p.product_id} value={p.product_id}>
                      {resolveProductName(p.product_id, p.name)}
                    </option>
                  ))}
                </select>
                {allProductsArchived ? (
                  <span className="field-hint" role="status">
                    All products are archived. Unarchive or create a product to
                    start a new project.
                  </span>
                ) : null}
              </div>

              <div className="form-field">
                <label htmlFor="project-title-input">Title</label>
                <input
                  id="project-title-input"
                  className="field-input inbox-field-control"
                  value={projectTitle}
                  onChange={(e) => setProjectTitle(e.target.value)}
                  placeholder="e.g. Harden OAuth session refresh"
                />
              </div>

              <div className="form-field">
                <label htmlFor="project-desc-input">Description</label>
                <textarea
                  id="project-desc-input"
                  className="field-textarea inbox-note-input"
                  rows={3}
                  value={projectDescription}
                  onChange={(e) => setProjectDescription(e.target.value)}
                  placeholder="Expected deliverables and acceptance criteria..."
                />
              </div>

              {selectedProduct ? (
                <>
                  <div className="goal-scope-section">
                    <div className="goal-scope-head">
                      <div>
                        <div className="proj-subcard-label">Project Scope</div>
                        <span className="goal-scope-hint">
                          Choose what this project is allowed to access from{" "}
                          {resolveProductName(
                            selectedProduct.product_id,
                            selectedProduct.name,
                          )}
                          .
                        </span>
                      </div>
                      <button
                        type="button"
                        className="roster-inline-link"
                        onClick={() => {
                          const allSelected =
                            selectedRepos.length ===
                              selectedProduct.allowed_repositories.length &&
                            selectedEnvNames.length ===
                              selectedProduct.allowed_environments.length &&
                            selectedActions.length ===
                              selectedProduct.allowed_actions.length;
                          if (allSelected) {
                            setSelectedRepos([]);
                            setSelectedEnvNames([]);
                            setSelectedActions([]);
                          } else {
                            setSelectedRepos([
                              ...selectedProduct.allowed_repositories,
                            ]);
                            setSelectedEnvNames(
                              selectedProduct.allowed_environments.map(
                                (e) => e.name,
                              ),
                            );
                            setSelectedActions([
                              ...selectedProduct.allowed_actions,
                            ]);
                          }
                        }}
                      >
                        {selectedRepos.length ===
                          selectedProduct.allowed_repositories.length &&
                        selectedEnvNames.length ===
                          selectedProduct.allowed_environments.length &&
                        selectedActions.length ===
                          selectedProduct.allowed_actions.length
                          ? "Clear all"
                          : "Select all"}
                      </button>
                    </div>

                    <div className="goal-scope-group">
                      <div className="goal-scope-group-label">
                        Repositories <span className="goal-req">*</span>
                      </div>
                      <div className="goal-chip-picker">
                        {selectedProduct.allowed_repositories.map((repo) => {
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

                    {selectedProduct.allowed_environments.length > 0 ? (
                      <div className="goal-scope-group">
                        <div className="goal-scope-group-label">
                          Environments (optional)
                        </div>
                        <div className="goal-chip-picker">
                          {selectedProduct.allowed_environments.map((env) => {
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
                        {selectedProduct.allowed_actions.map((action) => {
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
                            selectedProduct.project_guardrails.max_active_secs,
                          )}{" "}
                          · {selectedProduct.project_guardrails.max_attempts}{" "}
                          attempts ·{" "}
                          {selectedProduct.project_guardrails.max_review_rounds}{" "}
                          reviews
                        </span>
                      </div>
                      <button
                        type="button"
                        className="roster-inline-link"
                        onClick={() => {
                          setProjectMaxActiveHours(
                            formatCeilingHoursInput(
                              selectedProduct.project_guardrails.max_active_secs,
                            ),
                          );
                          setUseCeilingActiveSecs(true);
                          setProjectMaxAttempts(
                            String(
                              selectedProduct.project_guardrails.max_attempts,
                            ),
                          );
                          setProjectMaxReviewRounds(
                            String(
                              selectedProduct.project_guardrails.max_review_rounds,
                            ),
                          );
                        }}
                      >
                        Use Product ceiling
                      </button>
                    </div>

                    <div className="goal-guardrail-inputs">
                      <div className="form-field">
                        <label htmlFor="project-max-active-hours">
                          Active Time (hrs)
                        </label>
                        <input
                          id="project-max-active-hours"
                          type="number"
                          step="any"
                          min="0"
                          max={
                            selectedProduct.project_guardrails.max_active_secs /
                            3600
                          }
                          className="field-input inbox-field-control"
                          value={projectMaxActiveHours}
                          onChange={(e) => {
                            setUseCeilingActiveSecs(false);
                            setProjectMaxActiveHours(e.target.value);
                          }}
                          placeholder={`Max ${formatCeilingHoursInput(selectedProduct.project_guardrails.max_active_secs)}`}
                        />
                      </div>
                      <div className="form-field">
                        <label htmlFor="project-max-attempts">Max Attempts</label>
                        <input
                          id="project-max-attempts"
                          type="number"
                          min="1"
                          max={selectedProduct.project_guardrails.max_attempts}
                          className="field-input inbox-field-control"
                          value={projectMaxAttempts}
                          onChange={(e) => setProjectMaxAttempts(e.target.value)}
                          placeholder={`Max ${selectedProduct.project_guardrails.max_attempts}`}
                        />
                      </div>
                      <div className="form-field">
                        <label htmlFor="project-max-reviews">Review Rounds</label>
                        <input
                          id="project-max-reviews"
                          type="number"
                          min="1"
                          max={
                            selectedProduct.project_guardrails.max_review_rounds
                          }
                          className="field-input inbox-field-control"
                          value={projectMaxReviewRounds}
                          onChange={(e) =>
                            setProjectMaxReviewRounds(e.target.value)
                          }
                          placeholder={`Max ${selectedProduct.project_guardrails.max_review_rounds}`}
                        />
                      </div>
                    </div>
                  </div>
                </>
              ) : null}

              {projectFormError ? (
                <div className="form-error" role="alert">
                  {projectFormError}
                </div>
              ) : null}
            </div>
            <div className="modal-footer">
              <button
                type="button"
                className="inbox-btn"
                onClick={closeNewProjectModal}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="inbox-btn inbox-btn-primary"
                disabled={
                  createProjectMutation.isPending ||
                  selectableProducts.length === 0
                }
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
            aria-labelledby="stop-project-title"
          >
            <div className="modal-head">
              <h2 id="stop-project-title" className="modal-title">
                Halt Project — {stopTarget.title}
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={closeStopProjectModal}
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
                <label htmlFor="stop-project-reason">Reason</label>
                <input
                  id="stop-project-reason"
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
                onClick={closeStopProjectModal}
              >
                Cancel
              </button>
              <button
                type="button"
                className="inbox-btn proj-btn-danger"
                disabled={stopProjectMutation.isPending}
                onClick={() =>
                  stopProjectMutation.mutate({
                    project: stopTarget,
                    sessionId: stopModalSessionRef.current,
                    reason: stopReason.trim() || undefined,
                  })
                }
              >
                {stopProjectMutation.isPending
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
