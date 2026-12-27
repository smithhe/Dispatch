import { useMemo, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatRuntimeLabel } from "../lib/format";
import {
  formatModelDisplayLabel,
  parseModelCatalog,
} from "../lib/modelOptions";
import {
  ALL_RUNTIMES,
  type OwnerAgentDetail,
  type RuntimeKind,
} from "../types";

function policyError(error: unknown) {
  if (error instanceof ApiError) {
    return error.status === 401
      ? "Sign in again to manage model policy."
      : error.message;
  }
  return "Could not reach the server. Check your connection and try again.";
}

function pickDiscoveryAgentForRuntime(
  agents: OwnerAgentDetail[],
  runtime: RuntimeKind,
): OwnerAgentDetail | null {
  const matching = agents.filter(
    (agent) => agent.runtime === runtime && agent.status !== "disabled",
  );
  if (!matching.length) return null;
  const connectedOnline = matching.find(
    (agent) =>
      agent.harness_auth_status === "connected" &&
      agent.host_status !== "offline",
  );
  if (connectedOnline) return connectedOnline;
  const online = matching.find((agent) => agent.host_status !== "offline");
  return online ?? matching[0] ?? null;
}

interface SelectableCatalogModel {
  id: string;
  displayName: string;
  isDefault: boolean;
}

function RuntimePolicy({
  orgId,
  queryOrgId,
  runtime,
  saved,
  sourceAgent,
}: {
  orgId: string;
  queryOrgId?: string;
  runtime: RuntimeKind;
  saved: string[];
  sourceAgent: OwnerAgentDetail | null;
}) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const [draft, setDraft] = useState<string[] | null>(null);
  const [search, setSearch] = useState("");
  const [customInput, setCustomInput] = useState("");
  const models = draft ?? saved;
  const selectedSet = useMemo(() => new Set(models), [models]);
  const additions = customInput.split(/[,\s]+/).filter(Boolean);
  const next = [...new Set([...models, ...additions])];
  const label =
    runtime === "cursor_cloud" ? "Cursor" : formatRuntimeLabel(runtime);

  const catalogQuery = useQuery({
    queryKey: ["model-policy-catalog", orgId, runtime, sourceAgent?.id],
    queryFn: ({ signal }) =>
      api.listAgentModels(sourceAgent!.id, orgId, signal, {
        includeDisallowed: true,
      }),
    enabled: Boolean(sourceAgent),
    retry: false,
    staleTime: 60_000,
  });

  const discoveredModels: SelectableCatalogModel[] = useMemo(() => {
    const raw = catalogQuery.data?.models ?? [];
    if (!raw.length) return [];
    const parsed = parseModelCatalog(raw);
    return parsed.baseModels.map((group) => ({
      id: group.baseId,
      displayName: group.displayName,
      isDefault: group.isDefault,
    }));
  }, [catalogQuery.data]);

  const discoveredIdSet = useMemo(
    () => new Set(discoveredModels.map((m) => m.id)),
    [discoveredModels],
  );

  // Preserve any already-configured policy entries not matching a discovered base ID
  // (e.g. exact variant rules or models from an offline host).
  const extraSelectedIds = useMemo(
    () => models.filter((id) => !discoveredIdSet.has(id)),
    [models, discoveredIdSet],
  );

  const filteredDiscovered = useMemo(() => {
    const q = search.trim().toLowerCase();
    if (!q) return discoveredModels;
    return discoveredModels.filter(
      (item) =>
        item.id.toLowerCase().includes(q) ||
        item.displayName.toLowerCase().includes(q),
    );
  }, [discoveredModels, search]);

  const update = useMutation({
    mutationFn: (allowed_models: string[]) =>
      api.updateModelPolicy(
        { runtime_kind: runtime, allowed_models },
        { orgId },
      ),
    onSuccess: async (policy) => {
      queryClient.setQueryData(["model-policy", queryOrgId], policy);
      if (policy.org_id !== queryOrgId) {
        queryClient.setQueryData(["model-policy", policy.org_id], policy);
      }
      setDraft(null);
      setCustomInput("");
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ["model-policy"] }),
        queryClient.invalidateQueries({ queryKey: ["agent-models"] }),
      ]);
    },
  });

  const toggleModel = (modelId: string) => {
    update.reset();
    if (selectedSet.has(modelId)) {
      setDraft(models.filter((item) => item !== modelId));
    } else {
      setDraft([...models, modelId]);
    }
  };

  const catalogStatus = catalogQuery.data?.status;
  const hasLiveCatalog = discoveredModels.length > 0;

  return (
    <section className="settings-card" aria-label={`${label} model policy`}>
      <div className="settings-card-head">
        <h3 className="settings-card-title">{label}</h3>
        <span className={saved.length ? "pill pill-running" : "pill"}>
          {saved.length
            ? `Restricted · ${saved.length} allowed`
            : "Unrestricted — all models allowed"}
        </span>
      </div>

      {hasLiveCatalog ? (
        <>
          <div className="policy-toolbar">
            <input
              type="search"
              className="field-input inbox-field-control policy-search"
              aria-label={`Filter ${label} models`}
              placeholder={`Filter ${discoveredModels.length} ${label} models…`}
              value={search}
              disabled={update.isPending}
              onChange={(event) => setSearch(event.target.value)}
            />
            <button
              type="button"
              className="inbox-btn roster-btn-sm"
              disabled={update.isPending}
              onClick={() => {
                update.reset();
                setDraft([
                  ...new Set([
                    ...extraSelectedIds,
                    ...discoveredModels.map((m) => m.id),
                  ]),
                ]);
              }}
            >
              Select All
            </button>
            <button
              type="button"
              className="inbox-btn roster-btn-sm"
              disabled={update.isPending || models.length === 0}
              onClick={() => {
                update.reset();
                setDraft([]);
              }}
            >
              Clear
            </button>
            <button
              type="button"
              className="inbox-btn roster-btn-sm"
              disabled={catalogQuery.isFetching || update.isPending}
              onClick={() => void catalogQuery.refetch()}
            >
              {catalogQuery.isFetching ? "Refreshing…" : "Refresh"}
            </button>
          </div>
          <div
            className="policy-model-list"
            role="group"
            aria-label={`Allowed ${label} models`}
          >
            {filteredDiscovered.length > 0 ? (
              filteredDiscovered.map((item) => {
                const checked = selectedSet.has(item.id);
                return (
                  <label
                    key={item.id}
                    className={`policy-model-item${checked ? " is-selected" : ""}`}
                  >
                    <input
                      type="checkbox"
                      checked={checked}
                      disabled={update.isPending}
                      onChange={() => toggleModel(item.id)}
                    />
                    <span className="policy-model-item-text">
                      <span className="policy-model-item-name">
                        {item.displayName}
                        {item.isDefault ? " (default)" : ""}
                      </span>
                      {item.displayName !== item.id ? (
                        <span className="policy-model-item-id">{item.id}</span>
                      ) : null}
                    </span>
                  </label>
                );
              })
            ) : (
              <span className="pref-toggle-hint">
                No models match &ldquo;{search}&rdquo;.
              </span>
            )}
          </div>
        </>
      ) : sourceAgent && catalogQuery.isPending ? (
        <p className="pref-toggle-hint" role="status">
          Discovering live {label} models from {sourceAgent.name}…
        </p>
      ) : (
        <div className="provider-card-actions">
          <span className="pref-toggle-hint">
            {!sourceAgent
              ? `Hire and authenticate a ${label} agent to load a selectable model list.`
              : catalogStatus === "auth_required"
                ? `Authenticate ${sourceAgent.name} in Agents to load the selectable ${label} model list.`
                : catalogStatus === "host_offline"
                  ? `${sourceAgent.host_name ?? "Assigned host"} is offline — bring it online to load ${label} models.`
                  : (catalogQuery.data?.error ??
                    `No live ${label} models were returned yet.`)}
          </span>
          {sourceAgent ? (
            <button
              type="button"
              className="inbox-btn roster-btn-sm"
              disabled={catalogQuery.isFetching}
              onClick={() => void catalogQuery.refetch()}
            >
              {catalogQuery.isFetching ? "Refreshing…" : "Refresh"}
            </button>
          ) : null}
        </div>
      )}

      {extraSelectedIds.length > 0 && (
        <div className="provider-cap-chips">
          {extraSelectedIds.map((id) => (
            <button
              type="button"
              className="provider-cap-chip is-supported policy-chip"
              key={id}
              disabled={update.isPending}
              aria-label={`Remove ${id}`}
              onClick={() => {
                update.reset();
                setDraft(models.filter((model) => model !== id));
              }}
            >
              {formatModelDisplayLabel(id)} <span aria-hidden="true">×</span>
            </button>
          ))}
        </div>
      )}

      <details className="policy-custom-details">
        <summary>Add custom model or variant rule</summary>
        <form
          className="provider-card-actions"
          onSubmit={(event) => {
            event.preventDefault();
            if (!additions.length || update.isPending) return;
            setDraft(next);
            setCustomInput("");
            update.reset();
          }}
        >
          <input
            className="field-input inbox-field-control policy-input"
            aria-label={`${label} model IDs`}
            placeholder="Optional custom model IDs (e.g. grok-4.6[fast=false])"
            value={customInput}
            disabled={update.isPending}
            onChange={(event) => {
              setCustomInput(event.target.value);
              update.reset();
            }}
          />
          <button
            className="inbox-btn"
            disabled={!additions.length || update.isPending}
          >
            Add
          </button>
        </form>
      </details>

      {saved.length > 0 && next.length === 0 && (
        <span className="pref-toggle-hint">
          Saving an empty selection allows all models.
        </span>
      )}
      <div className="provider-card-actions">
        <button
          type="button"
          className="inbox-btn inbox-btn-primary"
          disabled={update.isPending || (!draft && !additions.length)}
          onClick={() => update.mutate(next)}
        >
          {update.isPending ? "Saving…" : "Save Policy"}
        </button>
        <button
          type="button"
          className="inbox-btn"
          disabled={update.isPending || (!saved.length && !next.length)}
          onClick={() => update.mutate([])}
        >
          Reset to Unrestricted
        </button>
        {update.isSuccess && <span role="status">Policy saved.</span>}
      </div>
      {update.isError && (
        <div className="form-error" role="alert">
          {policyError(update.error)}
        </div>
      )}
    </section>
  );
}

export function ModelPolicyPanel({ orgId }: { orgId?: string }) {
  const api = useWorkspaceApi();
  const query = useQuery({
    queryKey: ["model-policy", orgId],
    queryFn: ({ signal }) => api.getModelPolicy(orgId, signal),
    retry: false,
  });
  const agentsQuery = useQuery({
    queryKey: ["agents-teams", orgId],
    queryFn: ({ signal }) => api.listAgentsAndTeams(orgId, signal),
    retry: false,
  });
  const allAgents = agentsQuery.data?.agents ?? [];

  return (
    <div className="settings-stack" role="tabpanel" aria-label="Models">
      <div>
        <h2 className="settings-card-title">Model Policy</h2>
        <p className="pref-toggle-hint">
          Choose which models agents (and spawned sub-agents) can use per
          harness across all hosts. Leave a harness unrestricted to allow every
          model reported by that host.
        </p>
      </div>
      {query.isPending && <p role="status">Loading model policy…</p>}
      {query.isError && (
        <div className="offline-banner" role="alert">
          {policyError(query.error)}
          <button className="inbox-btn" onClick={() => void query.refetch()}>
            Retry
          </button>
        </div>
      )}
      {query.data &&
        ALL_RUNTIMES.map((runtime) => (
          <RuntimePolicy
            key={runtime}
            orgId={query.data.org_id}
            queryOrgId={orgId}
            runtime={runtime}
            sourceAgent={pickDiscoveryAgentForRuntime(allAgents, runtime)}
            saved={
              query.data.policies.find((item) => item.runtime_kind === runtime)
                ?.allowed_models ?? []
            }
          />
        ))}
    </div>
  );
}
