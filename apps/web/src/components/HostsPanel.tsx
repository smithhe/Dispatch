import { useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { HostCard } from "../features/hosts/HostCard";
import { LinkRemoteHostModal } from "../features/hosts/LinkRemoteHostModal";

export { formatRuntimeChips } from "../features/hosts/hostPresentation";

export function HostsPanel() {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const [linkModalOpen, setLinkModalOpen] = useState(false);
  const [baselineHostIds, setBaselineHostIds] = useState<Set<string>>(
    () => new Set(),
  );
  const [highlightedHostId, setHighlightedHostId] = useState<string | null>(
    null,
  );

  const hostsQuery = useQuery({
    queryKey: ["hosts"],
    queryFn: ({ signal }) => api.listHosts(undefined, signal),
    staleTime: 4_000,
    refetchInterval: 5_000,
    retry: false,
  });

  const roster = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const refreshHosts = () => {
    void queryClient.invalidateQueries({ queryKey: ["hosts"] });
    void queryClient.invalidateQueries({ queryKey: ["agents-teams"] });
  };

  if (hostsQuery.isLoading && !hostsQuery.data) {
    return (
      <section className="inbox-empty-card">
        <p className="inbox-empty-sub">Loading linked hosts...</p>
      </section>
    );
  }

  if (hostsQuery.isError && !hostsQuery.data) {
    return (
      <div className="offline-banner" role="status">
        <span>
          {hostsQuery.error instanceof ApiError &&
          hostsQuery.error.status === 401
            ? "Owner sign-in is required to manage hosts."
            : "Unable to load hosts from dispatch-server."}
        </span>
        <button
          type="button"
          className="btn btn-sm"
          onClick={() => void hostsQuery.refetch()}
        >
          Retry
        </button>
      </div>
    );
  }

  const hosts = hostsQuery.data?.hosts ?? [];

  return (
    <div className="settings-stack" role="tabpanel" aria-label="Linked Hosts">
      <div className="providers-intro-row">
        <p className="pref-toggle-hint">
          Manage the control plane&apos;s Local Host and remote work machines
          linked via <code>dispatch-host</code>. Authenticate each agent&apos;s
          single harness inside <strong>Agents &amp; Teams → Configure</strong>—
          CLI credentials never leave their host machine.
        </p>
        <button
          type="button"
          className="inbox-btn inbox-btn-primary roster-btn-sm"
          onClick={() => {
            setBaselineHostIds(new Set(hosts.map((h) => h.id)));
            setLinkModalOpen(true);
          }}
        >
          + Link Remote Host
        </button>
      </div>

      <div className="hosts-grid">
        {hosts.map((host) => (
          <HostCard
            key={host.id}
            host={host}
            needsAuth={
              roster.data?.agents.filter(
                (agent) =>
                  (agent.host_id ?? "host_local") === host.id &&
                  agent.harness_auth_status === "auth_required",
              ) ?? []
            }
            highlighted={highlightedHostId === host.id}
            onMutated={refreshHosts}
          />
        ))}
      </div>

      {linkModalOpen ? (
        <LinkRemoteHostModal
          existingHostIds={baselineHostIds}
          hosts={hosts}
          onDetectedNewHost={(hostId) => setHighlightedHostId(hostId)}
          onClose={() => {
            setLinkModalOpen(false);
            refreshHosts();
          }}
        />
      ) : null}
    </div>
  );
}
