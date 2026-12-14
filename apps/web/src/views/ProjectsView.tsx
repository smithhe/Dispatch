import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatGuardrailDuration } from "../lib/meta";
import {
  ALL_ACTION_TYPES,
  type ActionType,
  type EnvironmentTier,
  type OwnerProjectDetail,
  type ProjectListResponse,
  type TargetEnvironment,
} from "../types";

function formatActionLabel(action: ActionType): string {
  return action.replace(/_/g, " ");
}

function ProjectPolicyEditorCard({
  project,
}: {
  project: OwnerProjectDetail;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [repos, setRepos] = useState<string[]>(project.allowed_repositories);
  const [autoMergeRepos, setAutoMergeRepos] = useState<string[]>(
    project.auto_merge_repositories,
  );
  const [envs, setEnvs] = useState<TargetEnvironment[]>(
    project.allowed_environments,
  );
  const [actions, setActions] = useState<ActionType[]>(project.allowed_actions);

  const [newRepoInput, setNewRepoInput] = useState("");
  const [newEnvName, setNewEnvName] = useState("");
  const [newEnvTier, setNewEnvTier] = useState<EnvironmentTier>("staging");
  const isDirtyRef = useRef(false);
  const editVersionRef = useRef(0);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [saveSuccess, setSaveSuccess] = useState<string | null>(null);

  function markDirty() {
    isDirtyRef.current = true;
    editVersionRef.current += 1;
  }

  useEffect(() => {
    if (!isDirtyRef.current) {
      setRepos(project.allowed_repositories);
      setAutoMergeRepos(project.auto_merge_repositories);
      setEnvs(project.allowed_environments);
      setActions(project.allowed_actions);
    }
  }, [project]);

  const updatePolicyMutation = useMutation({
    mutationFn: (payload: {
      submittedVersion: number;
      allowed_repositories: string[];
      auto_merge_repositories: string[];
      allowed_environments: TargetEnvironment[];
      allowed_actions: ActionType[];
    }) =>
      api.updateProjectPolicy(project.project_id, {
        allowed_repositories: payload.allowed_repositories,
        auto_merge_repositories: payload.auto_merge_repositories,
        allowed_environments: payload.allowed_environments,
        allowed_actions: payload.allowed_actions,
      }),
    onSuccess: (updated, variables) => {
      queryClient.setQueryData<ProjectListResponse>(["projects"], (prev) =>
        prev
          ? {
              ...prev,
              projects: prev.projects.map((p) =>
                p.project_id === updated.project_id ? updated : p,
              ),
            }
          : prev,
      );
      setSaveError(null);
      if (editVersionRef.current === variables.submittedVersion) {
        isDirtyRef.current = false;
        setRepos(updated.allowed_repositories);
        setAutoMergeRepos(updated.auto_merge_repositories);
        setEnvs(updated.allowed_environments);
        setActions(updated.allowed_actions);
        setSaveSuccess("Project policy saved.");
      } else {
        setSaveSuccess("Saved previous policy — unsaved edits remain.");
      }
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
      void queryClient.invalidateQueries({ queryKey: ["goals"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
    },
    onError: (err) => {
      setSaveSuccess(null);
      setSaveError(
        err instanceof ApiError
          ? err.message
          : "Failed to save project policy.",
      );
    },
  });

  function handleAddRepo() {
    const cleaned = newRepoInput.trim().toLowerCase();
    if (!cleaned) return;
    if (!repos.includes(cleaned)) {
      markDirty();
      setRepos((prev) => [...prev, cleaned]);
    }
    setNewRepoInput("");
  }

  function handleRemoveRepo(repo: string) {
    markDirty();
    setRepos((prev) => prev.filter((r) => r !== repo));
    setAutoMergeRepos((prev) => prev.filter((r) => r !== repo));
  }

  function toggleAutoMerge(repo: string, enabled: boolean) {
    markDirty();
    setAutoMergeRepos((prev) =>
      enabled
        ? prev.includes(repo)
          ? prev
          : [...prev, repo]
        : prev.filter((r) => r !== repo),
    );
  }

  function handleAddEnv() {
    const cleaned = newEnvName.trim().toLowerCase();
    if (!cleaned) return;
    markDirty();
    setEnvs((prev) => [
      ...prev.filter((e) => e.name !== cleaned),
      { name: cleaned, tier: newEnvTier },
    ]);
    setNewEnvName("");
  }

  function toggleAction(action: ActionType, enabled: boolean) {
    markDirty();
    setActions((prev) =>
      enabled
        ? prev.includes(action)
          ? prev
          : [...prev, action]
        : prev.filter((a) => a !== action),
    );
  }

  return (
    <article
      className="dash-card"
      aria-label={`Project ${project.project_id}`}
    >
      <div className="dash-card-head">
        <div>
          <h2 className="dash-card-title">{project.project_id}</h2>
          <div className="goal-meta">
            {project.goal_count} goals · {project.ticket_count} tickets ·
            Execution:{" "}
            {formatGuardrailDuration(
              project.execution_guardrails.stall_timeout_secs,
            )}
            /
            {formatGuardrailDuration(
              project.execution_guardrails.soft_checkpoint_secs,
            )}
            /
            {formatGuardrailDuration(
              project.execution_guardrails.hard_ceiling_secs,
            )}{" "}
            · Goal:{" "}
            {formatGuardrailDuration(project.goal_guardrails.max_active_secs)} /{" "}
            {project.goal_guardrails.max_attempts} attempts /{" "}
            {project.goal_guardrails.max_review_rounds} reviews
          </div>
        </div>
        <button
          type="button"
          className="btn btn-primary btn-sm"
          disabled={updatePolicyMutation.isPending}
          onClick={() => {
            setSaveError(null);
            setSaveSuccess(null);
            updatePolicyMutation.mutate({
              submittedVersion: editVersionRef.current,
              allowed_repositories: repos,
              auto_merge_repositories: autoMergeRepos.filter((r) =>
                repos.includes(r),
              ),
              allowed_environments: envs,
              allowed_actions: actions,
            });
          }}
        >
          Save Policy
        </button>
      </div>

      {saveSuccess ? (
        <div className="success-banner" role="status">
          {saveSuccess}
        </div>
      ) : null}
      {saveError ? (
        <div className="form-error" role="alert">
          {saveError}
        </div>
      ) : null}

      {/* Allowed repositories + generic per-repo auto_merge_opt_in toggle */}
      <div className="stack-sm">
        <div className="detail-section-title">
          Allowed Repositories &amp; Opt-in Auto-Merge
        </div>
        <div className="repo-list">
          {repos.length === 0 ? (
            <div className="kanban-empty">No repositories allowed yet.</div>
          ) : (
            repos.map((repo) => {
              const autoMergeEnabled = autoMergeRepos.includes(repo);
              return (
                <div key={repo} className="detail-row-card">
                  <div className="toolbar-row">
                    <code className="mono-ref">{repo}</code>
                    <div className="pill-group">
                      <label className="checkbox-inline">
                        <input
                          type="checkbox"
                          aria-label={`Auto-merge opt-in for ${repo}`}
                          checked={autoMergeEnabled}
                          onChange={(e) =>
                            toggleAutoMerge(repo, e.target.checked)
                          }
                        />
                        Auto-merge opt-in
                      </label>
                      <button
                        type="button"
                        className="btn btn-sm btn-ghost"
                        onClick={() => handleRemoveRepo(repo)}
                      >
                        Remove
                      </button>
                    </div>
                  </div>
                </div>
              );
            })
          )}
        </div>
        <div className="toolbar-row">
          <input
            className="field-input"
            aria-label={`Add repository to ${project.project_id}`}
            placeholder="owner/repository"
            value={newRepoInput}
            onChange={(e) => setNewRepoInput(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") {
                e.preventDefault();
                handleAddRepo();
              }
            }}
          />
          <button
            type="button"
            className="btn btn-sm"
            onClick={handleAddRepo}
          >
            Add Repo
          </button>
        </div>
      </div>

      {/* Allowed environments */}
      <div className="stack-sm">
        <div className="detail-section-title">Allowed Environments</div>
        <div className="pill-group">
          {envs.map((env) => (
            <span key={env.name} className="pill pill-review">
              {env.name} ({env.tier})
              <button
                type="button"
                className="pill-remove-btn"
                aria-label={`Remove environment ${env.name}`}
                onClick={() => {
                  markDirty();
                  setEnvs((prev) =>
                    prev.filter((item) => item.name !== env.name),
                  );
                }}
              >
                ×
              </button>
            </span>
          ))}
        </div>
        <div className="toolbar-row">
          <input
            className="field-input"
            aria-label={`New environment name for ${project.project_id}`}
            placeholder="environment name (e.g. staging)"
            value={newEnvName}
            onChange={(e) => setNewEnvName(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") {
                e.preventDefault();
                handleAddEnv();
              }
            }}
          />
          <select
            className="field-select"
            aria-label={`New environment tier for ${project.project_id}`}
            style={{ maxWidth: 160 }}
            value={newEnvTier}
            onChange={(e) => setNewEnvTier(e.target.value as EnvironmentTier)}
          >
            <option value="development">development</option>
            <option value="staging">staging</option>
            <option value="production">production</option>
          </select>
          <button type="button" className="btn btn-sm" onClick={handleAddEnv}>
            Add Env
          </button>
        </div>
      </div>

      {/* Allowed actions */}
      <div className="stack-sm">
        <div className="detail-section-title">Allowed Actions</div>
        <div className="action-check-grid">
          {ALL_ACTION_TYPES.map((action) => (
            <label key={action} className="checkbox-inline">
              <input
                type="checkbox"
                checked={actions.includes(action)}
                onChange={(e) => toggleAction(action, e.target.checked)}
              />
              <span>{formatActionLabel(action)}</span>
            </label>
          ))}
        </div>
      </div>
    </article>
  );
}

export function ProjectsView() {
  const api = useWorkspaceApi();

  const projectsQuery = useQuery({
    queryKey: ["projects"],
    queryFn: ({ signal }) => api.listProjects(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const projects = projectsQuery.data?.projects ?? [];

  return (
    <>
      <div className="view-header">
        <div>
          <h1 className="view-title">Projects</h1>
          <p className="view-subtitle">
            Repository scope policies, explicit environment tiers, action
            permissions, and per-repository opt-in auto-merge controls
          </p>
        </div>
        <button
          type="button"
          className="btn btn-sm"
          onClick={() => void projectsQuery.refetch()}
        >
          Refresh
        </button>
      </div>

      {projectsQuery.isError && projectsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh project policies from dispatch-server. Showing
            last loaded data.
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

      {projectsQuery.isLoading && !projectsQuery.data ? (
        <section className="placeholder-card">
          <p>Loading project policies...</p>
        </section>
      ) : projectsQuery.isError && !projectsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            {projectsQuery.error instanceof ApiError &&
            projectsQuery.error.status === 401
              ? "Owner sign-in is required to view and edit project policies."
              : "Unable to load project policies from dispatch-server."}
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
        <section className="placeholder-card">
          <h2 className="dash-card-title">No Projects Configured</h2>
          <p>No project policies exist in the active organization yet.</p>
        </section>
      ) : (
        <div className="stack-lg">
          {projects.map((project) => (
            <ProjectPolicyEditorCard key={project.project_id} project={project} />
          ))}
        </div>
      )}
    </>
  );
}
