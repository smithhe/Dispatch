import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { AgentChatPanel } from "../components/AgentChatPanel";
import { AgentSettingsModal } from "../features/agents/AgentSettingsModal";
import { HireAgentModal } from "../features/agents/HireAgentModal";
import { TeamRosterSection } from "../features/agents/TeamRosterSection";
import { useAgentSettingsEditor } from "../features/agents/useAgentSettingsEditor";
import { useHireAgent } from "../features/agents/useHireAgent";
import { useTeamLeadUpdate } from "../features/agents/useTeamLeadUpdate";
import { formatRuntimeLabel } from "../lib/format";
import { formatAgentRoleLabel } from "../lib/formatRole";
import { agentActivity } from "../lib/liveActivity";
import { formatModelDisplayLabel } from "../lib/modelOptions";
import { useWorkspacePreferences } from "../lib/preferences";

export function AgentsTeamsView({
  initialAgentId,
}: {
  initialAgentId?: string;
} = {}) {
  const api = useWorkspaceApi();
  const navigate = useNavigate();
  const [prefs] = useWorkspacePreferences();

  const agentsQuery = useQuery({
    queryKey: ["agents-teams"],
    queryFn: ({ signal }) => api.listAgentsAndTeams(undefined, signal),
    staleTime: 15_000,
    refetchInterval: 20_000,
    refetchIntervalInBackground: false,
    retry: false,
  });

  const hostsQuery = useQuery({
    queryKey: ["hosts"],
    queryFn: ({ signal }) => api.listHosts(undefined, signal),
    staleTime: 10_000,
    retry: false,
  });

  const hosts = hostsQuery.data?.hosts ?? [];
  const hostsById = new Map(hosts.map((h) => [h.id, h]));

  const data = agentsQuery.data;
  const agents = data?.agents ?? [];
  const teams = data?.teams ?? [];
  const agentsById = new Map(agents.map((a) => [a.id, a]));

  const settingsEditor = useAgentSettingsEditor({
    data,
    agents,
    agentRoles: prefs.agentRoles,
    initialAgentId,
    navigate,
  });
  const { editingAgent, openedSettings, startEditing } = settingsEditor;

  // Interactive agent chat drawer state (tracked by agent ID so live roster refreshes stay current)
  const [chatAgentId, setChatAgentId] = useState<string | null>(null);

  const { teamLeadError, updateTeamLeadMutation } = useTeamLeadUpdate(
    data?.org_id,
  );
  const hireForm = useHireAgent({
    orgId: data?.org_id,
    teams,
    agentsById,
    agentRoles: prefs.agentRoles,
    onHired: startEditing,
  });
  const { hireModalOpen, openHireModal, hireBanner, setHireBanner } = hireForm;

  const chatAgent =
    chatAgentId !== null ? (agentsById.get(chatAgentId) ?? null) : null;
  const busyCount = agents.filter((a) => a.presence === "busy").length;
  const holdCount = agents.filter(
    (a) => agentActivity(a)?.status === "held",
  ).length;

  return (
    <div className="agents-page">
      <header className="agents-header">
        <div className="agents-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="agents-title-row">
            <h1 className="dash-hero-title">Agents &amp; Teams</h1>
            {data ? (
              <span className="agents-count-meta">
                {agents.length} {agents.length === 1 ? "agent" : "agents"} ·{" "}
                {teams.length} {teams.length === 1 ? "team" : "teams"}
                {busyCount > 0 ? ` · ${busyCount} busy` : ""}
              </span>
            ) : null}
            {holdCount > 0 ? (
              <span className="inbox-hold-flag">
                {holdCount} {holdCount === 1 ? "hold" : "holds"}
              </span>
            ) : null}
          </div>
        </div>

        <div className="agents-header-actions">
          <button
            type="button"
            className="dash-action-btn dash-action-primary"
            onClick={openHireModal}
          >
            <svg
              width="13"
              height="13"
              viewBox="0 0 16 16"
              fill="none"
              aria-hidden="true"
            >
              <path
                d="M8 3.25v9.5M3.25 8h9.5"
                stroke="currentColor"
                strokeWidth="1.5"
                strokeLinecap="round"
              />
            </svg>
            Hire Agent
          </button>
          <button
            type="button"
            className={`dash-action-icon${agentsQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh agent roster"
            onClick={() => void agentsQuery.refetch()}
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

      {agentsQuery.isError && data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh agent roster from dispatch-server. Showing last
            loaded data.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void agentsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {hireBanner ? (
        <div className="success-banner" role="status">
          <span>
            Hired <strong>{hireBanner.name}</strong> on{" "}
            <strong>{hireBanner.hostName}</strong>. Sign in to its harness below
            to activate live turns.
          </span>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={() => setHireBanner(null)}
          >
            Dismiss
          </button>
        </div>
      ) : null}

      {teamLeadError ? (
        <div className="form-error" role="alert">
          {teamLeadError}
        </div>
      ) : null}

      {agentsQuery.isLoading && !data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">
            Loading organization teams and persistent agent roster...
          </p>
        </section>
      ) : agentsQuery.isError && !data ? (
        <div className="offline-banner" role="status">
          <span>
            {agentsQuery.error instanceof ApiError &&
            agentsQuery.error.status === 401
              ? "Owner sign-in is required to view Agents & Teams."
              : "Unable to load agent roster from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void agentsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : data && teams.length === 0 && agents.length === 0 ? (
        <section className="inbox-empty-card">
          <h2 className="inbox-empty-title">No Teams or Agents Configured</h2>
          <p className="inbox-empty-sub">
            Click Hire Agent to onboard your first agent once a team is created.
          </p>
        </section>
      ) : data ? (
        <div className="agents-teams-stack">
          {teams.map((team) => (
            <TeamRosterSection
              key={team.id}
              team={team}
              agents={agents}
              agentsById={agentsById}
              updateTeamLeadMutation={updateTeamLeadMutation}
              onConfigure={startEditing}
              onChat={setChatAgentId}
              navigate={navigate}
            />
          ))}
        </div>
      ) : null}

      {editingAgent && openedSettings ? (
        <AgentSettingsModal
          key={editingAgent.id}
          agent={editingAgent}
          opened={openedSettings}
          editor={settingsEditor}
          teams={teams}
          agents={agents}
          hosts={hosts}
          hostsById={hostsById}
          agentRoles={prefs.agentRoles}
          navigate={navigate}
        />
      ) : null}

      {/* Dedicated Hire Agent Modal */}
      {hireModalOpen ? (
        <HireAgentModal
          form={hireForm}
          data={data}
          isFetching={agentsQuery.isFetching}
          teams={teams}
          agents={agents}
          agentsById={agentsById}
          hosts={hosts}
          hostsById={hostsById}
          agentRoles={prefs.agentRoles}
          navigate={navigate}
        />
      ) : null}

      {/* Interactive Agent Chat Drawer */}
      {chatAgent ? (
        <AgentChatPanel
          key={chatAgent.id}
          variant="drawer"
          orgId={data?.org_id}
          defaultAgentId={chatAgent.id}
          filterByDefaultAgent
          heading={`Chat with ${chatAgent.name}`}
          subheading={`${formatAgentRoleLabel(chatAgent.role)} · ${formatRuntimeLabel(chatAgent.runtime)}${chatAgent.model ? ` · ${formatModelDisplayLabel(chatAgent.model)}` : ""}`}
          onNavigateAgentSettings={(agentId) => {
            setChatAgentId(null);
            const target = agentsById.get(agentId);
            if (target) {
              startEditing(target);
            }
          }}
          onNavigateHosts={() => {
            setChatAgentId(null);
            void navigate({ to: "/settings", search: { tab: "hosts" } });
          }}
          onOpenCommsRoom={(roomId) => {
            setChatAgentId(null);
            void navigate({ to: "/comms", search: { room: roomId } });
          }}
          onClose={() => setChatAgentId(null)}
        />
      ) : null}
    </div>
  );
}
