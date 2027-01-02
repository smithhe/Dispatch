import { useEffect, useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import { resolveProductName, summarizeAgentScope } from "../../lib/format";
import { formatGuardrailDuration } from "../../lib/meta";
import type {
  ActionType,
  EnvironmentTier,
  OwnerProductDetail,
  ProductListResponse,
  TargetEnvironment,
} from "../../types";
import {
  PolicyActionsSection,
  PolicyEnvironmentsSection,
  PolicyRepositoriesSection,
} from "./ProductPolicySections";

export function ProductPolicyDrawer({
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

  function handleRemoveEnv(name: string) {
    if (isArchived) return;
    markDirty();
    setEnvs((prev) => prev.filter((item) => item.name !== name));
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

          <PolicyRepositoriesSection
            productId={product.product_id}
            isArchived={isArchived}
            repos={repos}
            autoMergeRepos={autoMergeRepos}
            newRepoInput={newRepoInput}
            onNewRepoInputChange={setNewRepoInput}
            onAddRepo={handleAddRepo}
            onRemoveRepo={handleRemoveRepo}
            onToggleAutoMerge={toggleAutoMerge}
          />

          <PolicyEnvironmentsSection
            productId={product.product_id}
            isArchived={isArchived}
            envs={envs}
            newEnvName={newEnvName}
            newEnvTier={newEnvTier}
            onNewEnvNameChange={setNewEnvName}
            onNewEnvTierChange={setNewEnvTier}
            onAddEnv={handleAddEnv}
            onRemoveEnv={handleRemoveEnv}
          />

          <PolicyActionsSection
            isArchived={isArchived}
            actions={actions}
            onToggleAction={toggleAction}
          />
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
