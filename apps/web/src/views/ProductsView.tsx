import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatProductLabel, summarizeAgentScope } from "../lib/format";
import { formatGuardrailDuration } from "../lib/meta";
import {
  ALL_ACTION_TYPES,
  type ActionType,
  type EnvironmentTier,
  type OwnerProductDetail,
  type ProductListResponse,
  type TargetEnvironment,
} from "../types";

function formatActionLabel(action: ActionType): string {
  return action.replace(/_/g, " ");
}

function envTierChipClass(tier: EnvironmentTier): string {
  switch (tier) {
    case "production":
      return "prod-env-chip is-prod";
    case "staging":
      return "prod-env-chip is-staging";
    case "development":
      return "prod-env-chip is-dev";
  }
}

function ProductPolicyEditorCard({
  product,
}: {
  product: OwnerProductDetail;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [repos, setRepos] = useState<string[]>(product.allowed_repositories);
  const [autoMergeRepos, setAutoMergeRepos] = useState<string[]>(
    product.auto_merge_repositories,
  );
  const [envs, setEnvs] = useState<TargetEnvironment[]>(
    product.allowed_environments,
  );
  const [actions, setActions] = useState<ActionType[]>(product.allowed_actions);

  const [newRepoInput, setNewRepoInput] = useState("");
  const [newEnvName, setNewEnvName] = useState("");
  const [newEnvTier, setNewEnvTier] = useState<EnvironmentTier>("staging");
  const [isDirty, setIsDirty] = useState(false);
  const isDirtyRef = useRef(false);
  const editVersionRef = useRef(0);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [saveSuccess, setSaveSuccess] = useState<string | null>(null);

  function markDirty() {
    isDirtyRef.current = true;
    setIsDirty(true);
    setSaveSuccess(null);
    editVersionRef.current += 1;
  }

  useEffect(() => {
    if (!isDirtyRef.current) {
      setRepos(product.allowed_repositories);
      setAutoMergeRepos(product.auto_merge_repositories);
      setEnvs(product.allowed_environments);
      setActions(product.allowed_actions);
    }
  }, [product]);

  const updatePolicyMutation = useMutation({
    mutationFn: (payload: {
      submittedVersion: number;
      allowed_repositories: string[];
      auto_merge_repositories: string[];
      allowed_environments: TargetEnvironment[];
      allowed_actions: ActionType[];
    }) =>
      api.updateProductPolicy(product.product_id, {
        allowed_repositories: payload.allowed_repositories,
        auto_merge_repositories: payload.auto_merge_repositories,
        allowed_environments: payload.allowed_environments,
        allowed_actions: payload.allowed_actions,
      }),
    onSuccess: (updated, variables) => {
      queryClient.setQueryData<ProductListResponse>(["products"], (prev) =>
        prev
          ? {
              ...prev,
              products: prev.products.map((p) =>
                p.product_id === updated.product_id ? updated : p,
              ),
            }
          : prev,
      );
      setSaveError(null);
      if (editVersionRef.current === variables.submittedVersion) {
        isDirtyRef.current = false;
        setIsDirty(false);
        setRepos(updated.allowed_repositories);
        setAutoMergeRepos(updated.auto_merge_repositories);
        setEnvs(updated.allowed_environments);
        setActions(updated.allowed_actions);
        setSaveSuccess("Product policy saved.");
      } else {
        setSaveSuccess("Saved previous policy — unsaved edits remain.");
      }
      void queryClient.invalidateQueries({ queryKey: ["products"] });
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
    },
    onError: (err) => {
      setSaveSuccess(null);
      setSaveError(
        err instanceof ApiError
          ? err.message
          : "Failed to save product policy.",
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
      className="prod-card"
      aria-label={`Product ${product.product_id}`}
    >
      <header className="prod-card-head">
        <div className="prod-identity">
          <span className="prod-icon" aria-hidden="true">
            <svg width="16" height="16" viewBox="0 0 16 16" fill="none">
              <path
                d="M8 1.8l5.5 3.1v6.2L8 14.2l-5.5-3.1V4.9L8 1.8z"
                stroke="currentColor"
                strokeWidth="1.35"
                strokeLinejoin="round"
              />
              <path
                d="M8 8v6.2M8 8l5.5-3.1M8 8L2.5 4.9"
                stroke="currentColor"
                strokeWidth="1.15"
                strokeLinejoin="round"
                opacity="0.55"
              />
            </svg>
          </span>
          <div className="prod-identity-copy">
            <h2
              className="prod-card-title"
              title={`Product ID: ${product.product_id}`}
            >
              {formatProductLabel(product.product_id)}
            </h2>
            <span className="prod-card-counts">
              {product.project_count}{" "}
              {product.project_count === 1 ? "project" : "projects"} ·{" "}
              {product.ticket_count}{" "}
              {product.ticket_count === 1 ? "ticket" : "tickets"}
            </span>
          </div>
        </div>

        <div className="prod-head-actions">
          {isDirty ? (
            <span className="prod-dirty-pill">Unsaved changes</span>
          ) : null}
          <button
            type="button"
            className={`inbox-btn roster-btn-sm${isDirty ? " inbox-btn-primary" : ""}`}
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
      </header>

      {/* Plain-English agent capabilities summary */}
      <div className="prod-brief-bar">
        <span className="proj-subcard-label">Agent permissions summary</span>
        <p className="prod-brief-text">
          {summarizeAgentScope({
            repositories: repos,
            environments: envs,
            actions,
            autoMergeRepositories: autoMergeRepos.filter((r) =>
              repos.includes(r),
            ),
          })}
        </p>
      </div>

      {/* Guardrail defaults summary strip */}
      <div className="prod-guardrails-strip">
        <div className="prod-guardrail-cell">
          <span className="proj-subcard-label">Execution guardrails</span>
          <span className="prod-guardrail-summary">
            {formatGuardrailDuration(
              product.execution_guardrails.stall_timeout_secs,
            )}{" "}
            stall ·{" "}
            {formatGuardrailDuration(
              product.execution_guardrails.soft_checkpoint_secs,
            )}{" "}
            soft ·{" "}
            {formatGuardrailDuration(
              product.execution_guardrails.hard_ceiling_secs,
            )}{" "}
            hard
          </span>
        </div>
        <div className="prod-guardrail-cell">
          <span className="proj-subcard-label">Project ceilings</span>
          <span className="prod-guardrail-summary">
            {formatGuardrailDuration(product.project_guardrails.max_active_secs)}{" "}
            active · {product.project_guardrails.max_attempts} attempts ·{" "}
            {product.project_guardrails.max_review_rounds} reviews
          </span>
        </div>
      </div>

      {saveSuccess ? (
        <div className="success-banner" role="status">
          <span>{saveSuccess}</span>
          <button
            type="button"
            className="inbox-banner-dismiss"
            aria-label="Dismiss notification"
            onClick={() => setSaveSuccess(null)}
          >
            ×
          </button>
        </div>
      ) : null}
      {saveError ? (
        <div className="form-error" role="alert">
          {saveError}
        </div>
      ) : null}

      <div className="prod-policy-grid">
        {/* Allowed repositories + per-repo auto-merge opt-in */}
        <section className="prod-subcard">
          <div className="proj-subcard-head">
            <span className="proj-subcard-label">
              Allowed Repositories &amp; Auto-Merge
            </span>
            <span className="proj-subcard-meta">
              {repos.length} {repos.length === 1 ? "repo" : "repos"}
            </span>
          </div>

          <div className="prod-repo-list">
            {repos.length === 0 ? (
              <div className="prod-empty-inline">
                No repositories allowed yet.
              </div>
            ) : (
              repos.map((repo) => {
                const autoMergeEnabled = autoMergeRepos.includes(repo);
                return (
                  <div key={repo} className="prod-repo-row">
                    <div className="prod-repo-name">
                      <svg
                        width="12"
                        height="12"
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
                      <code className="mono-ref">{repo}</code>
                    </div>

                    <div className="prod-repo-controls">
                      <label
                        className={`prod-automerge-toggle${autoMergeEnabled ? " is-on" : ""}`}
                      >
                        <input
                          type="checkbox"
                          aria-label={`Auto-merge opt-in for ${repo}`}
                          checked={autoMergeEnabled}
                          onChange={(e) =>
                            toggleAutoMerge(repo, e.target.checked)
                          }
                        />
                        <span>Auto-merge</span>
                      </label>
                      <button
                        type="button"
                        className="prod-remove-btn"
                        onClick={() => handleRemoveRepo(repo)}
                      >
                        Remove
                      </button>
                    </div>
                  </div>
                );
              })
            )}
          </div>

          <div className="prod-add-row">
            <input
              className="field-input inbox-field-control"
              aria-label={`Add repository to ${product.product_id}`}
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
              className="inbox-btn roster-btn-sm"
              onClick={handleAddRepo}
            >
              Add Repo
            </button>
          </div>
        </section>

        {/* Allowed environments */}
        <section className="prod-subcard">
          <div className="proj-subcard-head">
            <span className="proj-subcard-label">Allowed Environments</span>
            <span className="proj-subcard-meta">
              {envs.length} {envs.length === 1 ? "env" : "envs"}
            </span>
          </div>

          {envs.length === 0 ? (
            <div className="prod-empty-inline">
              No deployment environments configured.
            </div>
          ) : (
            <div className="prod-env-list">
              {envs.map((env) => (
                <span key={env.name} className={envTierChipClass(env.tier)}>
                  <span>
                    {env.name} ({env.tier})
                  </span>
                  <button
                    type="button"
                    className="pref-role-remove"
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
          )}

          <div className="prod-add-row">
            <input
              className="field-input inbox-field-control"
              aria-label={`New environment name for ${product.product_id}`}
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
              className="field-select inbox-field-control prod-tier-select"
              aria-label={`New environment tier for ${product.product_id}`}
              value={newEnvTier}
              onChange={(e) => setNewEnvTier(e.target.value as EnvironmentTier)}
            >
              <option value="development">development</option>
              <option value="staging">staging</option>
              <option value="production">production</option>
            </select>
            <button
              type="button"
              className="inbox-btn roster-btn-sm"
              onClick={handleAddEnv}
            >
              Add Env
            </button>
          </div>
        </section>

        {/* Allowed actions */}
        <section className="prod-subcard prod-subcard-wide">
          <div className="proj-subcard-head">
            <span className="proj-subcard-label">Allowed Actions</span>
            <span className="proj-subcard-meta">
              {actions.length} of {ALL_ACTION_TYPES.length} enabled
            </span>
          </div>
          <div className="goal-chip-picker">
            {ALL_ACTION_TYPES.map((action) => {
              const checked = actions.includes(action);
              return (
                <label
                  key={action}
                  className={`goal-pick-chip${checked ? " is-checked" : ""}`}
                >
                  <input
                    type="checkbox"
                    checked={checked}
                    onChange={(e) => toggleAction(action, e.target.checked)}
                  />
                  <span>{formatActionLabel(action)}</span>
                </label>
              );
            })}
          </div>
        </section>
      </div>
    </article>
  );
}

export function ProductsView() {
  const api = useWorkspaceApi();

  const productsQuery = useQuery({
    queryKey: ["products"],
    queryFn: ({ signal }) => api.listProducts(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const products = productsQuery.data?.products ?? [];
  const totalProjects = products.reduce((sum, p) => sum + p.project_count, 0);
  const totalTickets = products.reduce((sum, p) => sum + p.ticket_count, 0);

  return (
    <div className="prod-page">
      <header className="proj-header">
        <div className="proj-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="proj-title-row">
            <h1 className="dash-hero-title">Products</h1>
            {productsQuery.data ? (
              <span className="agents-count-meta">
                {products.length}{" "}
                {products.length === 1 ? "product" : "products"} ·{" "}
                {totalProjects}{" "}
                {totalProjects === 1 ? "project" : "projects"} · {totalTickets}{" "}
                {totalTickets === 1 ? "ticket" : "tickets"}
              </span>
            ) : null}
          </div>
        </div>

        <div className="proj-header-controls">
          <button
            type="button"
            className={`dash-action-icon${productsQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh product policies"
            onClick={() => void productsQuery.refetch()}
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

      {productsQuery.isError && productsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh product policies from dispatch-server. Showing
            last loaded data.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void productsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {productsQuery.isLoading && !productsQuery.data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">Loading product policies...</p>
        </section>
      ) : productsQuery.isError && !productsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            {productsQuery.error instanceof ApiError &&
            productsQuery.error.status === 401
              ? "Owner sign-in is required to view and edit product policies."
              : "Unable to load product policies from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void productsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : products.length === 0 ? (
        <section className="inbox-empty-card">
          <h2 className="inbox-empty-title">No Products Configured</h2>
          <p className="inbox-empty-sub">
            No product policies exist in the active organization yet.
          </p>
        </section>
      ) : (
        <div className="prod-stack">
          {products.map((product) => (
            <ProductPolicyEditorCard
              key={product.product_id}
              product={product}
            />
          ))}
        </div>
      )}
    </div>
  );
}
