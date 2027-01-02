import type { useNavigate } from "@tanstack/react-router";
import { LOCAL_HOST_ID } from "../../lib/agentModelsQuery";
import {
  getSupportedAutonomyModes,
  supportsAutoApproveForRuntime,
} from "../../lib/chatRuntime";
import { formatRuntimeLabel } from "../../lib/format";
import { formatAgentRoleLabel } from "../../lib/formatRole";
import {
  ALL_RUNTIMES,
  type AgentsTeamsResponse,
  type ChatAutonomyMode,
  type HostItem,
  type OwnerAgentDetail,
  type OwnerTeamItem,
  type RuntimeKind,
} from "../../types";
import type { HireAgentForm } from "./useHireAgent";

function isRuntimeInstalledOnHost(
  host: HostItem | undefined,
  runtime: RuntimeKind,
): boolean {
  if (!host) return true;
  switch (runtime) {
    case "codex":
      return Boolean(host.installed_runtimes.codex);
    case "antigravity":
      return Boolean(host.installed_runtimes.antigravity);
    case "cursor_cloud":
      return Boolean(host.installed_runtimes.cursor_cloud);
  }
}

export function HireAgentModal({
  form,
  data,
  isFetching,
  teams,
  agents,
  agentsById,
  hosts,
  hostsById,
  agentRoles,
  navigate,
}: {
  form: HireAgentForm;
  data: AgentsTeamsResponse | undefined;
  isFetching: boolean;
  teams: readonly OwnerTeamItem[];
  agents: readonly OwnerAgentDetail[];
  agentsById: ReadonlyMap<string, OwnerAgentDetail>;
  hosts: readonly HostItem[];
  hostsById: ReadonlyMap<string, HostItem>;
  agentRoles: readonly string[];
  navigate: ReturnType<typeof useNavigate>;
}) {
  const {
    closeHireModal,
    hireName,
    setHireName,
    hireRole,
    setHireRole,
    hireTeamId,
    setHireTeamId,
    hireReportsTo,
    setHireReportsTo,
    hireHostId,
    setHireHostId,
    hireRuntime,
    setHireRuntime,
    hireChatAutonomyMode,
    setHireChatAutonomyMode,
    hireError,
    handleHireSubmit,
    isHiring,
  } = form;
  return (
    <div className="modal-backdrop" role="presentation">
      <form
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="hire-agent-title"
        onSubmit={handleHireSubmit}
      >
        <div className="modal-head">
          <h2 id="hire-agent-title" className="modal-title">
            Hire Agent
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={closeHireModal}
          >
            Close
          </button>
        </div>
        <div className="modal-body">
          <p className="view-subtitle">
            Create a new persistent agent on your workspace roster.
          </p>

          <div className="form-row-2">
            <div className="form-field">
              <label htmlFor="hire-name">Name</label>
              <input
                id="hire-name"
                className="field-input inbox-field-control"
                value={hireName}
                onChange={(e) => setHireName(e.target.value)}
                placeholder="e.g. QA Automation Runner"
                required
              />
            </div>
            <div className="form-field">
              <label htmlFor="hire-role">Role</label>
              <select
                id="hire-role"
                className="field-select inbox-field-control"
                value={hireRole}
                onChange={(e) => setHireRole(e.target.value)}
              >
                {(agentRoles.length > 0
                  ? agentRoles
                  : ["Engineer"]
                ).map((roleOption) => (
                  <option key={roleOption} value={roleOption}>
                    {formatAgentRoleLabel(roleOption)}
                  </option>
                ))}
              </select>
            </div>
          </div>

          <div className="form-row-2">
            {teams.length > 0 ? (
              <div className="form-field">
                <label htmlFor="hire-team">Team</label>
                <select
                  id="hire-team"
                  className="field-select inbox-field-control"
                  value={hireTeamId || teams[0]?.id || ""}
                  onChange={(e) => {
                    const nextTeamId = e.target.value;
                    setHireTeamId(nextTeamId);
                    const nextTeam = teams.find(
                      (t) => t.id === nextTeamId,
                    );
                    const nextLead =
                      nextTeam?.lead_agent_id &&
                      agentsById.get(nextTeam.lead_agent_id)?.status ===
                        "active"
                        ? nextTeam.lead_agent_id
                        : "";
                    setHireReportsTo(nextLead);
                  }}
                >
                  {teams.map((t) => (
                    <option key={t.id} value={t.id}>
                      {t.name} ({t.key})
                    </option>
                  ))}
                </select>
              </div>
            ) : null}

            <div className="form-field">
              <div className="roster-label-row">
                <label htmlFor="hire-host">Host</label>
                <button
                  type="button"
                  className="roster-inline-link"
                  onClick={() => {
                    closeHireModal();
                    void navigate({
                      to: "/settings",
                      search: { tab: "hosts" },
                    });
                  }}
                >
                  Link remote host
                </button>
              </div>
              <select
                id="hire-host"
                className="field-select inbox-field-control"
                value={hireHostId}
                onChange={(e) => setHireHostId(e.target.value)}
              >
                {hosts.length > 0 ? (
                  hosts.map((h) => (
                    <option key={h.id} value={h.id}>
                      {h.name} (
                      {h.connection_status === "online"
                        ? "Online"
                        : "Offline"}
                      )
                    </option>
                  ))
                ) : (
                  <option value={LOCAL_HOST_ID}>Local Host (Online)</option>
                )}
              </select>
            </div>
          </div>

          <div className="form-field">
            <label htmlFor="hire-reports-to">Reports To (optional)</label>
            <select
              id="hire-reports-to"
              className="field-select inbox-field-control"
              value={hireReportsTo}
              onChange={(e) => setHireReportsTo(e.target.value)}
            >
              <option value="">(None — Root / Executive)</option>
              {agents
                .filter((candidate) => candidate.status === "active")
                .map((candidate) => (
                  <option key={candidate.id} value={candidate.id}>
                    {candidate.name} —{" "}
                    {formatAgentRoleLabel(candidate.role)} (
                    {candidate.team_name})
                  </option>
                ))}
            </select>
          </div>

          <div className="form-field">
            <label htmlFor="hire-runtime">Harness (1 per agent)</label>
            <select
              id="hire-runtime"
              className="field-select inbox-field-control"
              value={hireRuntime}
              onChange={(e) => {
                const nextRuntime = e.target.value as RuntimeKind;
                setHireRuntime(nextRuntime);
                if (
                  hireChatAutonomyMode === "auto_approve" &&
                  !supportsAutoApproveForRuntime(nextRuntime)
                ) {
                  setHireChatAutonomyMode("approval_required");
                }
              }}
            >
              {ALL_RUNTIMES.map((rt) => {
                const selectedHost = hostsById.get(hireHostId);
                const installed = isRuntimeInstalledOnHost(
                  selectedHost,
                  rt,
                );
                return (
                  <option key={rt} value={rt}>
                    {formatRuntimeLabel(rt)}
                    {selectedHost && !installed
                      ? " — CLI not detected on host"
                      : ""}
                  </option>
                );
              })}
            </select>
          </div>

          {(() => {
            const selectedHost = hostsById.get(hireHostId);
            if (!selectedHost) return null;
            const selectedInstalled = isRuntimeInstalledOnHost(
              selectedHost,
              hireRuntime,
            );
            const hostOffline =
              selectedHost.connection_status === "offline";
            return (
              <div className="provider-readiness-box">
                {hostOffline ? (
                  <div className="provider-readiness-callout" role="status">
                    <span>
                      <strong>{selectedHost.name}</strong> is currently
                      offline. Reconnect it in Settings → Hosts before
                      signing in this agent.
                    </span>
                    <button
                      type="button"
                      className="roster-inline-link"
                      onClick={() => {
                        closeHireModal();
                        void navigate({
                          to: "/settings",
                          search: { tab: "hosts" },
                        });
                      }}
                    >
                      Settings → Hosts
                    </button>
                  </div>
                ) : !selectedInstalled ? (
                  <div className="provider-readiness-callout" role="status">
                    <span>
                      <strong>{formatRuntimeLabel(hireRuntime)}</strong> CLI
                      was not detected on{" "}
                      <strong>{selectedHost.name}</strong>. Install the CLI
                      on that host (or configure an API key in Agent
                      Settings).
                    </span>
                  </div>
                ) : (
                  <span className="chat-hub-field-hint">
                    After hiring, Agent Settings will open immediately so
                    you can sign in to {formatRuntimeLabel(hireRuntime)} on{" "}
                    {selectedHost.name}.
                  </span>
                )}
              </div>
            );
          })()}

          <div className="form-field">
            <label htmlFor="hire-autonomy">Chat Autonomy Mode</label>
            <select
              id="hire-autonomy"
              className="field-select inbox-field-control"
              value={hireChatAutonomyMode}
              onChange={(e) =>
                setHireChatAutonomyMode(e.target.value as ChatAutonomyMode)
              }
            >
              {getSupportedAutonomyModes(hireRuntime).map((opt) => (
                <option key={opt.value} value={opt.value}>
                  {opt.label}
                </option>
              ))}
            </select>
            <span className="chat-hub-field-hint">
              Product safety policies and Review-vs-Trust settings always
              cap an agent&apos;s effective authority.
            </span>
          </div>

          {!data ? (
            <div className="form-error" role="status">
              {isFetching
                ? "Loading workspace teams..."
                : "Unable to load workspace teams. Close and refresh to try again."}
            </div>
          ) : teams.length === 0 ? (
            <div className="form-error" role="status">
              Create a team before hiring an agent.
            </div>
          ) : null}

          {hireError ? (
            <div className="form-error" role="alert">
              {hireError}
            </div>
          ) : null}
        </div>
        <div className="modal-footer">
          <button
            type="button"
            className="inbox-btn"
            onClick={closeHireModal}
          >
            Cancel
          </button>
          <button
            type="submit"
            className="inbox-btn inbox-btn-primary"
            disabled={isHiring || !data || teams.length === 0}
          >
            {isHiring ? "Hiring..." : "Hire Agent"}
          </button>
        </div>
      </form>
    </div>
  );
}
