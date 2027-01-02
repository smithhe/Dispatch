import { ApiError } from "../../api/client";
import {
  parseModelCatalog,
  parseParameterizedModelId,
} from "../../lib/modelOptions";
import type {
  AgentModelOption,
  OwnerAgentDetail,
  RuntimeKind,
} from "../../types";

export function policyError(error: unknown) {
  if (error instanceof ApiError) {
    return error.status === 401
      ? "Sign in again to manage model policy."
      : error.message;
  }
  return "Could not reach the server. Check your connection and try again.";
}

export function pickDiscoveryAgentForRuntime(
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

export interface SelectableCatalogModel {
  key: string;
  /** Exact allowlist ID(s) toggled by this row. Bracket/option-backed families use `[baseId]`;
   *  hyphen effort-suffixed legacy families (e.g. Antigravity) toggle all concrete variant IDs. */
  policyIds: string[];
  displayName: string;
  subtitle: string | null;
  isDefault: boolean;
}

export function selectableCatalogModels(
  raw: readonly AgentModelOption[],
): SelectableCatalogModel[] {
  if (!raw.length) return [];
  const parsed = parseModelCatalog(raw);
  return parsed.baseModels.map((group) => {
    const usesBackendBaseId =
      group.optionSpecs.length > 0 ||
      group.variants.every(
        (v) =>
          v.id === group.baseId ||
          parseParameterizedModelId(v.id).pairs.length > 0,
      );
    const policyIds = usesBackendBaseId
      ? [group.baseId]
      : [
          ...new Set(
            group.variants.map((v) =>
              parseParameterizedModelId(v.id).pairs.length > 0
                ? group.baseId
                : v.id,
            ),
          ),
        ];
    const subtitle = usesBackendBaseId
      ? group.displayName !== group.baseId
        ? group.baseId
        : null
      : policyIds.length > 1
        ? `${policyIds.length} variants (${group.baseId}-*)`
        : policyIds[0] !== group.displayName
          ? (policyIds[0] ?? null)
          : null;
    return {
      key: group.baseId,
      policyIds,
      displayName: group.displayName,
      subtitle,
      isDefault: group.isDefault,
    };
  });
}
