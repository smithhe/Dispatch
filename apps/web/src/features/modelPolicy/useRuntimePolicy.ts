import { useMemo, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useWorkspaceApi } from "../../api/workspace";
import {
  agentModelsQueryKey,
  isRuntimeAgentModelsQuery,
} from "../../lib/agentModelsQuery";
import { formatRuntimeLabel } from "../../lib/format";
import type { OwnerAgentDetail, RuntimeKind } from "../../types";
import {
  selectableCatalogModels,
  type SelectableCatalogModel,
} from "./policyHelpers";

export interface RuntimePolicyOptions {
  orgId: string;
  queryOrgId?: string;
  runtime: RuntimeKind;
  saved: string[];
  sourceAgent: OwnerAgentDetail | null;
  runtimeAgents: OwnerAgentDetail[];
}

export function useRuntimePolicy({
  orgId,
  queryOrgId,
  runtime,
  saved,
  sourceAgent,
  runtimeAgents,
}: RuntimePolicyOptions) {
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

  const discoveredModels = useMemo(
    () => selectableCatalogModels(catalogQuery.data?.models ?? []),
    [catalogQuery.data],
  );

  const discoveredIdSet = useMemo(
    () => new Set(discoveredModels.flatMap((m) => m.policyIds)),
    [discoveredModels],
  );

  // Preserve any already-configured policy entries not matching a discovered checkbox ID
  // (e.g. exact variant rules like `grok-4.6[fast=false]` or models from an offline host).
  const extraSelectedIds = useMemo(
    () => models.filter((id) => !discoveredIdSet.has(id)),
    [models, discoveredIdSet],
  );

  const filteredDiscovered = useMemo(() => {
    const q = search.trim().toLowerCase();
    if (!q) return discoveredModels;
    return discoveredModels.filter(
      (item) =>
        item.key.toLowerCase().includes(q) ||
        item.displayName.toLowerCase().includes(q) ||
        item.policyIds.some((id) => id.toLowerCase().includes(q)),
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
      const matchesRuntime = (query: { queryKey: readonly unknown[] }) =>
        isRuntimeAgentModelsQuery(query, runtime);
      // Abort any in-flight agent-models requests for this runtime, remove inactive
      // cached entries, and reset any mounted active observers in place so Agent
      // Settings never flashes pre-policy models or orphans an active observer.
      await queryClient.cancelQueries({ predicate: matchesRuntime });
      queryClient.removeQueries({
        predicate: matchesRuntime,
        type: "inactive",
      });
      void queryClient.resetQueries({
        predicate: matchesRuntime,
        type: "active",
      });
      await queryClient.invalidateQueries({ queryKey: ["model-policy"] });

      // Warm the fresh server-filtered model catalog in the background for ready
      // agents of this runtime so switching back to Agent Settings feels instant.
      const effectiveOrgId = orgId ?? policy.org_id;
      const readyAgents = runtimeAgents
        .filter(
          (a) =>
            a.status === "active" &&
            a.harness_auth_status === "connected" &&
            a.host_status !== "offline",
        )
        .slice(0, 4);
      for (const agent of readyAgents) {
        void queryClient.prefetchQuery({
          queryKey: agentModelsQueryKey(agent),
          queryFn: ({ signal }) =>
            api.listAgentModels(agent.id, effectiveOrgId, signal),
          staleTime: 30_000,
        });
      }
    },
  });

  const toggleItem = (item: SelectableCatalogModel) => {
    update.reset();
    const allSelected = item.policyIds.every((id) => selectedSet.has(id));
    if (allSelected) {
      const removeSet = new Set(item.policyIds);
      setDraft(models.filter((id) => !removeSet.has(id)));
    } else {
      setDraft([...new Set([...models, ...item.policyIds])]);
    }
  };

  return {
    draft,
    setDraft,
    search,
    setSearch,
    customInput,
    setCustomInput,
    models,
    selectedSet,
    additions,
    next,
    label,
    catalogQuery,
    discoveredModels,
    extraSelectedIds,
    filteredDiscovered,
    update,
    toggleItem,
  };
}

export type RuntimePolicyEditor = ReturnType<typeof useRuntimePolicy>;
