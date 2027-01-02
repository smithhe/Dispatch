import { useQuery } from "@tanstack/react-query";
import { useWorkspaceApi } from "../api/workspace";
import { RuntimePolicy } from "../features/modelPolicy/RuntimePolicy";
import {
  pickDiscoveryAgentForRuntime,
  policyError,
} from "../features/modelPolicy/policyHelpers";
import { ALL_RUNTIMES } from "../types";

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
            runtimeAgents={allAgents.filter((a) => a.runtime === runtime)}
            agentsLoading={agentsQuery.isPending}
            agentsError={agentsQuery.isError ? agentsQuery.error : null}
            saved={
              query.data.policies.find((item) => item.runtime_kind === runtime)
                ?.allowed_models ?? []
            }
          />
        ))}
    </div>
  );
}
