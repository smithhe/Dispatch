import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { AgentChatPanel } from "../components/AgentChatPanel";
import {
  formatProductStatusLabel,
  productStatusPillClass,
  resolveProductName,
  slugifyProductName,
  summarizeAgentScope,
} from "../lib/format";
import { formatGuardrailDuration } from "../lib/meta";
import {
  ALL_ACTION_TYPES,
  type ActionType,
  type EnvironmentTier,
  type OwnerProductDetail,
  type ProductListResponse,
  type ProductStatus,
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

function ProductPolicyDrawer({
  product,
  onClose,
}: {
  product: OwnerProductDetail;
  onClose: () => void;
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

  const isArchived = product.status === "archived";
  const displayName = resolveProductName(product.product_id, product.name);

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

  useEffect(() => {
    function handleKeyDown(e: KeyboardEvent) {
      if (e.key === "Escape") {
        if (e.defaultPrevented) return;
        e.preventDefault();
        onClose();
      }
    }
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [onClose]);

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
    if (isArchived) return;
    const cleaned = newRepoInput.trim().toLowerCase();
    if (!cleaned) return;
    if (!repos.includes(cleaned)) {
      markDirty();
      setRepos((prev) => [...prev, cleaned]);
    }
    setNewRepoInput("");
  }

  function handleRemoveRepo(repo: string) {
    if (isArchived) return;
    markDirty();
    setRepos((prev) => prev.filter((r) => r !== repo));
    setAutoMergeRepos((prev) => prev.filter((r) => r !== repo));
  }

  function toggleAutoMerge(repo: string, enabled: boolean) {
    if (isArchived) return;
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
    if (isArchived) return;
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
    if (isArchived) return;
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
    <div
      className="prod-drawer-backdrop"
      role="presentation"
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <aside
        className="prod-policy-drawer"
        role="dialog"
        aria-modal="true"
        aria-labelledby="policy-drawer-title"
      >
        <header className="prod-drawer-head">
          <div className="prod-drawer-title-group">
            <span className="dash-eyebrow">Policy &amp; Safety</span>
            <h2 id="policy-drawer-title" className="prod-drawer-title">
              {displayName}
            </h2>
            <span className="prod-drawer-sub">
              Attached repository boundaries, deployment tiers, allowed actions,
              and guardrail ceilings.
            </span>
          </div>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={onClose}
          >
            Close
          </button>
        </header>

        <div className="prod-drawer-body">
          {isArchived ? (
            <div className="offline-banner" role="status">
              <span>
                This product is archived. Unarchive it in Edit Product before
                changing its safety policy.
              </span>
            </div>
          ) : null}

          <div className="prod-brief-bar">
            <span className="proj-subcard-label">
              Agent permissions summary
            </span>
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
                {formatGuardrailDuration(
                  product.project_guardrails.max_active_secs,
                )}{" "}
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
                        <code className="mono-ref">{repo}</code>
                      </div>

                      <div className="prod-repo-controls">
                        <label
                          className={`prod-automerge-toggle${autoMergeEnabled ? " is-on" : ""}`}
                        >
                          <input
                            type="checkbox"
                            disabled={isArchived}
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
                          disabled={isArchived}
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
                disabled={isArchived}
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
                disabled={isArchived}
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
                      disabled={isArchived}
                      aria-label={`Remove environment ${env.name}`}
                      onClick={() => {
                        if (isArchived) return;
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
                disabled={isArchived}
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
                disabled={isArchived}
                aria-label={`New environment tier for ${product.product_id}`}
                value={newEnvTier}
                onChange={(e) =>
                  setNewEnvTier(e.target.value as EnvironmentTier)
                }
              >
                <option value="development">development</option>
                <option value="staging">staging</option>
                <option value="production">production</option>
              </select>
              <button
                type="button"
                className="inbox-btn roster-btn-sm"
                disabled={isArchived}
                onClick={handleAddEnv}
              >
                Add Env
              </button>
            </div>
          </section>

          {/* Allowed actions */}
          <section className="prod-subcard">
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
                      disabled={isArchived}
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

        <footer className="prod-drawer-foot">
          <div>
            {isDirty ? (
              <span className="prod-dirty-pill">Unsaved changes</span>
            ) : (
              <span className="prod-drawer-sub">
                Narrowing policy validates all child project scopes.
              </span>
            )}
          </div>
          <div className="prod-head-actions">
            <button type="button" className="btn btn-sm" onClick={onClose}>
              Done
            </button>
            <button
              type="button"
              className={`inbox-btn roster-btn-sm${isDirty ? " inbox-btn-primary" : ""}`}
              disabled={isArchived || updatePolicyMutation.isPending}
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
        </footer>
      </aside>
    </div>
  );
}

function ProductOverviewCard({
  product,
  chatCount,
  onOpenChats,
  onEditProduct,
  onOpenPolicy,
}: {
  product: OwnerProductDetail;
  chatCount: number;
  onOpenChats: (product: OwnerProductDetail) => void;
  onEditProduct: (product: OwnerProductDetail) => void;
  onOpenPolicy: (product: OwnerProductDetail) => void;
}) {
  const navigate = useNavigate();
  const displayName = resolveProductName(product.product_id, product.name);
  const autoMergeSet = new Set(product.auto_merge_repositories);

  return (
    <article
      className={`prod-card${product.status === "archived" ? " is-archived" : ""}`}
      aria-label={`Product ${displayName}`}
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
            <div className="prod-title-line">
              <h2
                className="prod-card-title"
                title={`Slug: ${product.slug} · ID: ${product.product_id}`}
              >
                {displayName}
              </h2>
              <span className={productStatusPillClass(product.status)}>
                {formatProductStatusLabel(product.status)}
              </span>
              {product.slug ? (
                <span className="prod-slug-tag">/{product.slug}</span>
              ) : null}
            </div>
            <p
              className={`prod-card-desc${product.description.trim() ? "" : " is-empty"}`}
            >
              {product.description.trim() || "No product description yet."}
            </p>
          </div>
        </div>

        <div className="prod-head-actions">
          <button
            type="button"
            className="inbox-btn roster-btn-sm prod-chats-btn"
            onClick={() => onOpenChats(product)}
          >
            <span>Chats</span>
            {chatCount > 0 ? (
              <span
                className="prod-chat-count-badge"
                aria-label={`${chatCount} active ${chatCount === 1 ? "chat" : "chats"}`}
              >
                {chatCount}
              </span>
            ) : null}
          </button>
          <button
            type="button"
            className="inbox-btn roster-btn-sm"
            onClick={() => onEditProduct(product)}
          >
            Edit Product
          </button>
          <button
            type="button"
            className="inbox-btn roster-btn-sm"
            onClick={() => onOpenPolicy(product)}
          >
            Policy &amp; Safety
          </button>
        </div>
      </header>

      {/* Linked repositories */}
      <div className="prod-repo-strip" aria-label="Linked repositories">
        {product.allowed_repositories.length === 0 ? (
          <span className="prod-drawer-sub">No repositories linked yet</span>
        ) : (
          product.allowed_repositories.map((repo) => (
            <span key={repo} className="prod-repo-chip">
              <span>{repo}</span>
              {autoMergeSet.has(repo) ? (
                <span className="prod-repo-automerge-badge">auto-merge</span>
              ) : null}
            </span>
          ))
        )}
      </div>

      {/* Compact work rollups */}
      <div className="prod-rollup-grid">
        <div className="prod-rollup-cell">
          <span className="prod-rollup-label">Active Projects</span>
          <div className="prod-rollup-value-row">
            <span className="prod-rollup-value">
              {product.active_project_count}
            </span>
            <span className="prod-rollup-sub">
              of {product.project_count}{" "}
              {product.project_count === 1 ? "project" : "projects"}
            </span>
          </div>
        </div>

        <div className="prod-rollup-cell">
          <span className="prod-rollup-label">Tickets</span>
          <div className="prod-rollup-value-row">
            <span className="prod-rollup-value">{product.ticket_count}</span>
            {product.blocked_tickets > 0 ? (
              <span className="prod-blocked-highlight">
                {product.blocked_tickets} blocked
              </span>
            ) : null}
            <span className="prod-rollup-sub">
              {product.in_progress_tickets} in progress · {product.done_tickets}{" "}
              done
            </span>
          </div>
        </div>

        <div className="prod-rollup-cell">
          <span className="prod-rollup-label">Routines</span>
          <div className="prod-rollup-value-row">
            <span className="prod-rollup-value">{product.routine_count}</span>
            <span className="prod-rollup-sub">scheduled</span>
          </div>
        </div>
      </div>

      {/* Footer: secondary scope summary + direct navigation */}
      <footer className="prod-card-foot">
        <span className="prod-policy-hint">
          {summarizeAgentScope({
            repositories: product.allowed_repositories,
            environments: product.allowed_environments,
            actions: product.allowed_actions,
            autoMergeRepositories: product.auto_merge_repositories,
          })}
        </span>
        <div className="prod-nav-links">
          <button
            type="button"
            className="dash-text-link"
            onClick={() =>
              void navigate({
                to: "/projects",
                search: { productId: product.product_id },
              })
            }
          >
            Projects →
          </button>
          <button
            type="button"
            className="dash-text-link"
            onClick={() =>
              void navigate({
                to: "/board",
                search: { productId: product.product_id },
              })
            }
          >
            Board →
          </button>
        </div>
      </footer>
    </article>
  );
}

export function ProductsView() {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const productsQuery = useQuery({
    queryKey: ["products"],
    queryFn: ({ signal }) => api.listProducts(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const productChatsQuery = useQuery({
    queryKey: ["chat-sessions", { scopeKind: "product", includeArchived: false }],
    queryFn: ({ signal }) =>
      api.listChatSessions({ scope_kind: "product" }, signal),
    staleTime: 15_000,
    retry: false,
  });

  // + New Product modal state
  const [newProductOpen, setNewProductOpen] = useState(false);
  const [newName, setNewName] = useState("");
  const [newSlug, setNewSlug] = useState("");
  const [slugTouched, setSlugTouched] = useState(false);
  const [newDescription, setNewDescription] = useState("");
  const [initialRepos, setInitialRepos] = useState<string[]>([]);
  const [initialRepoDraft, setInitialRepoDraft] = useState("");
  const [initialEnvs, setInitialEnvs] = useState<TargetEnvironment[]>([]);
  const [initialEnvName, setInitialEnvName] = useState("");
  const [initialEnvTier, setInitialEnvTier] =
    useState<EnvironmentTier>("staging");
  const [createError, setCreateError] = useState<string | null>(null);
  const createModalSessionRef = useRef(0);

  // Edit Product identity modal state
  const [editTarget, setEditTarget] = useState<OwnerProductDetail | null>(null);
  const [editName, setEditName] = useState("");
  const [editDescription, setEditDescription] = useState("");
  const [editStatus, setEditStatus] = useState<ProductStatus>("active");
  const [editError, setEditError] = useState<string | null>(null);
  const editModalSessionRef = useRef(0);

  // Secondary Policy & Safety drawer state (track by product_id so cache refreshes stay live)
  const [policyProductId, setPolicyProductId] = useState<string | null>(null);

  // Product-scoped Agent Chat drawer state (tracked by product_id so cache refreshes stay live)
  const [chatProductId, setChatProductId] = useState<string | null>(null);

  // Page-level status banner
  const [statusBanner, setStatusBanner] = useState<string | null>(null);

  const products = productsQuery.data?.products ?? [];
  const totalActiveProjects = products.reduce(
    (sum, p) => sum + p.active_project_count,
    0,
  );
  const totalTickets = products.reduce((sum, p) => sum + p.ticket_count, 0);
  const policyProduct =
    policyProductId !== null
      ? (products.find((p) => p.product_id === policyProductId) ?? null)
      : null;
  const chatProduct =
    chatProductId !== null
      ? (products.find((p) => p.product_id === chatProductId) ?? null)
      : null;
  const activeChatCountByProduct = new Map<string, number>();
  for (const session of productChatsQuery.data?.sessions ?? []) {
    if (session.product_id && session.status === "active") {
      activeChatCountByProduct.set(
        session.product_id,
        (activeChatCountByProduct.get(session.product_id) ?? 0) + 1,
      );
    }
  }

  function openNewProductModal() {
    createModalSessionRef.current += 1;
    setNewName("");
    setNewSlug("");
    setSlugTouched(false);
    setNewDescription("");
    setInitialRepos([]);
    setInitialRepoDraft("");
    setInitialEnvs([]);
    setInitialEnvName("");
    setInitialEnvTier("staging");
    setCreateError(null);
    setNewProductOpen(true);
  }

  function closeNewProductModal() {
    createModalSessionRef.current += 1;
    setNewProductOpen(false);
    setCreateError(null);
  }

  function openEditModal(product: OwnerProductDetail) {
    editModalSessionRef.current += 1;
    setEditTarget(product);
    setEditName(product.name);
    setEditDescription(product.description);
    setEditStatus(product.status);
    setEditError(null);
  }

  function closeEditModal() {
    editModalSessionRef.current += 1;
    setEditTarget(null);
    setEditError(null);
  }

  useEffect(() => {
    if (!newProductOpen && !editTarget) return;
    function handleKeyDown(e: KeyboardEvent) {
      if (e.key !== "Escape" || e.defaultPrevented) return;
      e.preventDefault();
      if (editTarget) {
        closeEditModal();
      } else if (newProductOpen) {
        closeNewProductModal();
      }
    }
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [newProductOpen, editTarget]);

  const createProductMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      body: Parameters<typeof api.createProduct>[0];
    }) => api.createProduct(payload.body),
    onSuccess: (created, variables) => {
      queryClient.setQueryData<ProductListResponse>(["products"], (prev) =>
        prev
          ? { ...prev, products: [...prev.products, created] }
          : { org_id: created.org_id, products: [created] },
      );
      if (createModalSessionRef.current === variables.sessionId) {
        setNewProductOpen(false);
        setCreateError(null);
      }
      setStatusBanner(`Created product "${created.name}".`);
      void queryClient.invalidateQueries({ queryKey: ["products"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
    },
    onError: (err, variables) => {
      if (createModalSessionRef.current !== variables.sessionId) return;
      setCreateError(
        err instanceof ApiError ? err.message : "Failed to create product.",
      );
    },
  });

  const updateProductMutation = useMutation({
    mutationFn: (payload: {
      sessionId: number;
      productId: string;
      name: string;
      description: string;
      status: ProductStatus;
    }) =>
      api.updateProduct(payload.productId, {
        name: payload.name,
        description: payload.description,
        status: payload.status,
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
      if (editModalSessionRef.current === variables.sessionId) {
        setEditTarget(null);
        setEditError(null);
      }
      setStatusBanner(`Updated product "${updated.name}".`);
      void queryClient.invalidateQueries({ queryKey: ["products"] });
      void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
      void queryClient.invalidateQueries({ queryKey: ["projects"] });
      void queryClient.invalidateQueries({ queryKey: ["tickets"] });
      void queryClient.invalidateQueries({ queryKey: ["ticket-detail"] });
      void queryClient.invalidateQueries({ queryKey: ["workspace-search"] });
      void queryClient.invalidateQueries({ queryKey: ["routines"] });
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
      void queryClient.invalidateQueries({ queryKey: ["chat-sessions"] });
      void queryClient.invalidateQueries({ queryKey: ["chat-session-detail"] });
    },
    onError: (err, variables) => {
      if (editModalSessionRef.current !== variables.sessionId) return;
      setEditError(
        err instanceof ApiError ? err.message : "Failed to update product.",
      );
    },
  });

  function handleCreateSubmit(e: FormEvent) {
    e.preventDefault();
    if (!newName.trim()) {
      setCreateError("Product name is required.");
      return;
    }
    setCreateError(null);
    const trimmedSlug = newSlug.trim();
    createProductMutation.mutate({
      sessionId: createModalSessionRef.current,
      body: {
        name: newName.trim(),
        slug: trimmedSlug || undefined,
        description: newDescription,
        allowed_repositories:
          initialRepos.length > 0 ? [...initialRepos] : undefined,
        allowed_environments:
          initialEnvs.length > 0 ? [...initialEnvs] : undefined,
      },
    });
  }

  function handleEditSubmit(e: FormEvent) {
    e.preventDefault();
    if (!editTarget) return;
    if (!editName.trim()) {
      setEditError("Product name is required.");
      return;
    }
    setEditError(null);
    updateProductMutation.mutate({
      sessionId: editModalSessionRef.current,
      productId: editTarget.product_id,
      name: editName.trim(),
      description: editDescription,
      status: editStatus,
    });
  }

  function handleAddInitialRepo() {
    const cleaned = initialRepoDraft.trim().toLowerCase();
    if (!cleaned) return;
    if (!initialRepos.includes(cleaned)) {
      setInitialRepos((prev) => [...prev, cleaned]);
    }
    setInitialRepoDraft("");
  }

  function handleAddInitialEnv() {
    const cleaned = initialEnvName.trim().toLowerCase();
    if (!cleaned) return;
    setInitialEnvs((prev) => [
      ...prev.filter((item) => item.name !== cleaned),
      { name: cleaned, tier: initialEnvTier },
    ]);
    setInitialEnvName("");
  }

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
                {totalActiveProjects} active{" "}
                {totalActiveProjects === 1 ? "project" : "projects"} ·{" "}
                {totalTickets} {totalTickets === 1 ? "ticket" : "tickets"}
              </span>
            ) : null}
          </div>
        </div>

        <div className="proj-header-controls">
          <button
            type="button"
            className={`dash-action-icon${productsQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh products"
            onClick={() => {
              void productsQuery.refetch();
              void productChatsQuery.refetch();
            }}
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
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={openNewProductModal}
          >
            + New Product
          </button>
        </div>
      </header>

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

      {productsQuery.isError && productsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh products from dispatch-server. Showing last loaded
            data.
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
          <p className="inbox-empty-sub">Loading products...</p>
        </section>
      ) : productsQuery.isError && !productsQuery.data ? (
        <div className="offline-banner" role="status">
          <span>
            {productsQuery.error instanceof ApiError &&
            productsQuery.error.status === 401
              ? "Owner sign-in is required to view and manage products."
              : "Unable to load products from dispatch-server."}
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
          <h2 className="inbox-empty-title">No Products Yet</h2>
          <p className="inbox-empty-sub">
            Create your first product to organize projects, tickets, routines,
            and attached repository safety policies.
          </p>
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={openNewProductModal}
          >
            + New Product
          </button>
        </section>
      ) : (
        <div className="prod-stack">
          {products.map((product) => (
            <ProductOverviewCard
              key={product.product_id}
              product={product}
              chatCount={activeChatCountByProduct.get(product.product_id) ?? 0}
              onOpenChats={(target) => setChatProductId(target.product_id)}
              onEditProduct={openEditModal}
              onOpenPolicy={(target) => setPolicyProductId(target.product_id)}
            />
          ))}
        </div>
      )}

      {/* + New Product Modal */}
      {newProductOpen ? (
        <div className="modal-backdrop" role="presentation">
          <form
            className="modal-dialog"
            role="dialog"
            aria-modal="true"
            aria-labelledby="new-product-title"
            onSubmit={handleCreateSubmit}
          >
            <div className="modal-head">
              <h2 id="new-product-title" className="modal-title">
                New Product
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={closeNewProductModal}
              >
                Close
              </button>
            </div>

            <div className="modal-body">
              <div className="form-field">
                <label htmlFor="new-product-name">Name</label>
                <input
                  id="new-product-name"
                  className="field-input inbox-field-control"
                  value={newName}
                  onChange={(e) => {
                    const next = e.target.value;
                    setNewName(next);
                    if (!slugTouched) {
                      setNewSlug(next.trim() ? slugifyProductName(next) : "");
                    }
                  }}
                  placeholder="e.g. Dispatch"
                  autoFocus
                  required
                />
              </div>

              <div className="form-field">
                <label htmlFor="new-product-slug">Slug</label>
                <input
                  id="new-product-slug"
                  className="field-input inbox-field-control mono-ref"
                  value={newSlug}
                  onChange={(e) => {
                    setSlugTouched(true);
                    setNewSlug(e.target.value);
                  }}
                  placeholder="dispatch"
                />
                <span className="field-hint">
                  Lowercase letters, numbers, and hyphens. Unique within the
                  organization.
                </span>
              </div>

              <div className="form-field">
                <label htmlFor="new-product-description">Description</label>
                <textarea
                  id="new-product-description"
                  className="field-textarea inbox-note-input"
                  rows={3}
                  value={newDescription}
                  onChange={(e) => setNewDescription(e.target.value)}
                  placeholder="What is this product or system?"
                />
              </div>

              <details className="prod-collapsible-box">
                <summary className="prod-collapsible-summary">
                  <span>Initial Repositories &amp; Environments (optional)</span>
                  <span className="prod-drawer-sub">
                    {initialRepos.length} repos · {initialEnvs.length} envs
                  </span>
                </summary>
                <div className="prod-collapsible-body">
                  <div className="form-field">
                    <label htmlFor="new-product-repo-input">
                      Allowed Repositories
                    </label>
                    {initialRepos.length > 0 ? (
                      <div className="prod-env-list">
                        {initialRepos.map((repo) => (
                          <span key={repo} className="prod-env-chip">
                            <code className="mono-ref">{repo}</code>
                            <button
                              type="button"
                              className="pref-role-remove"
                              aria-label={`Remove initial repo ${repo}`}
                              onClick={() =>
                                setInitialRepos((prev) =>
                                  prev.filter((r) => r !== repo),
                                )
                              }
                            >
                              ×
                            </button>
                          </span>
                        ))}
                      </div>
                    ) : null}
                    <div className="prod-add-row">
                      <input
                        id="new-product-repo-input"
                        className="field-input inbox-field-control"
                        placeholder="owner/repository"
                        value={initialRepoDraft}
                        onChange={(e) => setInitialRepoDraft(e.target.value)}
                        onKeyDown={(e) => {
                          if (e.key === "Enter") {
                            e.preventDefault();
                            handleAddInitialRepo();
                          }
                        }}
                      />
                      <button
                        type="button"
                        className="inbox-btn roster-btn-sm"
                        onClick={handleAddInitialRepo}
                      >
                        Add Repo
                      </button>
                    </div>
                  </div>

                  <div className="form-field">
                    <label htmlFor="new-product-env-input">
                      Allowed Environments
                    </label>
                    {initialEnvs.length > 0 ? (
                      <div className="prod-env-list">
                        {initialEnvs.map((env) => (
                          <span
                            key={env.name}
                            className={envTierChipClass(env.tier)}
                          >
                            <span>
                              {env.name} ({env.tier})
                            </span>
                            <button
                              type="button"
                              className="pref-role-remove"
                              aria-label={`Remove initial environment ${env.name}`}
                              onClick={() =>
                                setInitialEnvs((prev) =>
                                  prev.filter((item) => item.name !== env.name),
                                )
                              }
                            >
                              ×
                            </button>
                          </span>
                        ))}
                      </div>
                    ) : null}
                    <div className="prod-add-row">
                      <input
                        id="new-product-env-input"
                        className="field-input inbox-field-control"
                        placeholder="staging"
                        value={initialEnvName}
                        onChange={(e) => setInitialEnvName(e.target.value)}
                        onKeyDown={(e) => {
                          if (e.key === "Enter") {
                            e.preventDefault();
                            handleAddInitialEnv();
                          }
                        }}
                      />
                      <select
                        className="field-select inbox-field-control prod-tier-select"
                        aria-label="Initial environment tier"
                        value={initialEnvTier}
                        onChange={(e) =>
                          setInitialEnvTier(e.target.value as EnvironmentTier)
                        }
                      >
                        <option value="development">development</option>
                        <option value="staging">staging</option>
                        <option value="production">production</option>
                      </select>
                      <button
                        type="button"
                        className="inbox-btn roster-btn-sm"
                        onClick={handleAddInitialEnv}
                      >
                        Add Env
                      </button>
                    </div>
                  </div>
                </div>
              </details>

              {createError ? (
                <div className="form-error" role="alert">
                  {createError}
                </div>
              ) : null}
            </div>

            <div className="modal-footer">
              <button
                type="button"
                className="btn btn-sm"
                onClick={closeNewProductModal}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="btn btn-sm btn-primary"
                disabled={createProductMutation.isPending}
              >
                Create Product
              </button>
            </div>
          </form>
        </div>
      ) : null}

      {/* Edit Product Identity Modal */}
      {editTarget ? (
        <div className="modal-backdrop" role="presentation">
          <form
            className="modal-dialog"
            role="dialog"
            aria-modal="true"
            aria-labelledby="edit-product-title"
            onSubmit={handleEditSubmit}
          >
            <div className="modal-head">
              <h2 id="edit-product-title" className="modal-title">
                Edit Product
              </h2>
              <button
                type="button"
                className="btn btn-sm btn-ghost"
                onClick={closeEditModal}
              >
                Close
              </button>
            </div>

            <div className="modal-body">
              <div className="form-field">
                <label htmlFor="edit-product-name">Name</label>
                <input
                  id="edit-product-name"
                  className="field-input inbox-field-control"
                  value={editName}
                  onChange={(e) => setEditName(e.target.value)}
                  required
                />
              </div>

              <div className="form-field">
                <label htmlFor="edit-product-description">Description</label>
                <textarea
                  id="edit-product-description"
                  className="field-textarea inbox-note-input"
                  rows={3}
                  value={editDescription}
                  onChange={(e) => setEditDescription(e.target.value)}
                />
              </div>

              <div className="form-field">
                <label htmlFor="edit-product-status">Status</label>
                <select
                  id="edit-product-status"
                  className="field-select inbox-field-control"
                  value={editStatus}
                  onChange={(e) =>
                    setEditStatus(e.target.value as ProductStatus)
                  }
                >
                  <option value="active">Active</option>
                  <option value="paused">Paused</option>
                  <option value="archived">Archived</option>
                </select>
                {editStatus === "archived" ? (
                  <span className="field-hint">
                    Archiving is blocked while any project or ticket has an
                    active or held execution, and prevents new projects,
                    tickets, routines, or policy changes.
                  </span>
                ) : null}
              </div>

              {editError ? (
                <div className="form-error" role="alert">
                  {editError}
                </div>
              ) : null}
            </div>

            <div className="modal-footer">
              <button
                type="button"
                className="btn btn-sm"
                onClick={closeEditModal}
              >
                Cancel
              </button>
              <button
                type="submit"
                className="btn btn-sm btn-primary"
                disabled={updateProductMutation.isPending}
              >
                Save Product
              </button>
            </div>
          </form>
        </div>
      ) : null}

      {/* Secondary Policy & Safety Drawer */}
      {policyProduct ? (
        <ProductPolicyDrawer
          key={policyProduct.product_id}
          product={policyProduct}
          onClose={() => setPolicyProductId(null)}
        />
      ) : null}

      {/* Product-Scoped Interactive Agent Chat Drawer */}
      {chatProduct ? (
        <AgentChatPanel
          key={chatProduct.product_id}
          variant="drawer"
          orgId={productsQuery.data?.org_id}
          scopeKind="product"
          productId={chatProduct.product_id}
          productName={resolveProductName(
            chatProduct.product_id,
            chatProduct.name,
          )}
          defaultPinned
          isScopeArchived={chatProduct.status === "archived"}
          onNavigateAgentSettings={(agentId) =>
            void navigate({ to: "/agents", search: { configure: agentId } })
          }
          onNavigateHosts={() =>
            void navigate({ to: "/settings", search: { tab: "hosts" } })
          }
          onOpenCommsRoom={(roomId) => {
            setChatProductId(null);
            void navigate({ to: "/comms", search: { room: roomId } });
          }}
          onClose={() => setChatProductId(null)}
        />
      ) : null}
    </div>
  );
}
