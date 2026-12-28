import type { OwnerAgentDetail, RuntimeKind } from "../types";

export const LOCAL_HOST_ID = "host_local";
export const AGENT_MODELS_QUERY_ROOT = "agent-models" as const;

export function agentModelsPrefixKey(agentId?: string) {
  return agentId
    ? ([AGENT_MODELS_QUERY_ROOT, agentId] as const)
    : ([AGENT_MODELS_QUERY_ROOT] as const);
}

export function agentModelsQueryKey(
  agent: Pick<
    OwnerAgentDetail,
    "id" | "runtime" | "host_id" | "harness_auth_status"
  > | null,
) {
  return [
    AGENT_MODELS_QUERY_ROOT,
    agent?.id ?? null,
    agent?.runtime ?? null,
    agent?.host_id ?? LOCAL_HOST_ID,
    agent?.harness_auth_status ?? null,
  ] as const;
}

export function isRuntimeAgentModelsQuery(
  query: { queryKey: readonly unknown[] },
  runtime: RuntimeKind,
): boolean {
  return (
    query.queryKey[0] === AGENT_MODELS_QUERY_ROOT &&
    query.queryKey[2] === runtime
  );
}
