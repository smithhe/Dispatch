import type { useNavigate } from "@tanstack/react-router";
import { AgentHarnessAuthCard } from "../../components/AgentHarnessAuthCard";
import { ModalLayer } from "../../components/ModalLayer";
import { LOCAL_HOST_ID } from "../../lib/agentModelsQuery";
import {
  getSupportedAutonomyModes,
  supportsAutoApproveForRuntime,
} from "../../lib/chatRuntime";
import { formatRuntimeLabel } from "../../lib/format";
import { formatAgentRoleLabel } from "../../lib/formatRole";
import {
  ALL_RUNTIMES,
  type ChatAutonomyMode,
  type HostItem,
  type OwnerAgentDetail,
  type OwnerAgentStatus,
  type OwnerTeamItem,
  type RuntimeKind,
} from "../../types";
import { AgentModelField } from "./AgentModelField";
import {
  collectExcludedManagerIds,
  savedAutonomyMode,
  type AgentSettingsValues,
} from "./agentSettings";
import type { AgentSettingsEditor } from "./useAgentSettingsEditor";

export function AgentSettingsModal({
  agent,
  opened,
  editor,
  teams,
  agents,
  hosts,
  hostsById,
  agentRoles,
  navigate,
}: {
  agent: OwnerAgentDetail;
  opened: AgentSettingsValues;
  editor: AgentSettingsEditor;
  teams: readonly OwnerTeamItem[];
  agents: readonly OwnerAgentDetail[];
  hosts: readonly HostItem[];
  hostsById: ReadonlyMap<string, HostItem>;
  agentRoles: readonly string[];
  navigate: ReturnType<typeof useNavigate>;
}) {
  const {
    editName,
    setEditName,
    editRole,
    setEditRole,
    editTeamId,
    setEditTeamId,
    editRuntime,
    setEditRuntime,
    editHostId,
    setEditHostId,
    editAvailability,
    setEditAvailability,
    pickedAutonomyMode,
    setPickedAutonomyMode,
    editModel,
    editReportsTo,
    setEditReportsTo,
    editError,
    setEditError,
    cancelEditing,
    submitAgentUpdate,
    isSaving,
  } = editor;
  const runtimeEdited =
    !agent.active_execution && editRuntime !== opened.runtime;
  const pendingRuntimeChange = runtimeEdited && editRuntime !== agent.runtime;
  const nextRuntime = runtimeEdited ? editRuntime : agent.runtime;
  // The server refuses any change that would leave the agent in a mode its harness cannot
  // run. Only what is shown and saved is narrowed, so switching the harness back restores it.
  const wantedAutonomyMode = pickedAutonomyMode ?? savedAutonomyMode(agent);
  const nextAutonomyMode: ChatAutonomyMode =
    wantedAutonomyMode === "auto_approve" &&
    !supportsAutoApproveForRuntime(nextRuntime)
      ? "approval_required"
      : wantedAutonomyMode;

  function saveConfig() {
    const trimmedName = editName.trim();
    if (!trimmedName) {
      setEditError("Agent name cannot be empty.");
      return;
    }
    const trimmedRole = editRole.trim();
    setEditError(null);
    const hasActiveExec = Boolean(agent.active_execution);
    const trimmedHost = editHostId.trim();
    const nextEffectiveHost = trimmedHost || LOCAL_HOST_ID;
    const hostChanged = nextEffectiveHost !== opened.hostId;
    const prevModel = opened.model.trim();
    const trimmedModel = editModel.trim();
    const modelChanged = trimmedModel !== prevModel;
    const prevReportsTo = opened.reportsTo;
    const nextReportsTo = editReportsTo.trim();
    const reportsToChanged = nextReportsTo !== prevReportsTo;
    const changes = {
      name: trimmedName !== opened.name ? trimmedName : undefined,
      role:
        trimmedRole && trimmedRole !== opened.role
          ? trimmedRole
          : undefined,
      team_id:
        !hasActiveExec && editTeamId && editTeamId !== opened.teamId
          ? editTeamId
          : undefined,
      runtime_kind: runtimeEdited ? editRuntime : undefined,
      host_id:
        !hasActiveExec && hostChanged && trimmedHost.length > 0
          ? trimmedHost
          : undefined,
      availability:
        editAvailability !== opened.availability
          ? editAvailability
          : undefined,
      chat_autonomy_mode:
        nextAutonomyMode !== savedAutonomyMode(agent)
          ? nextAutonomyMode
          : undefined,
      model:
        !pendingRuntimeChange &&
        modelChanged &&
        trimmedModel.length > 0
          ? trimmedModel
          : undefined,
      // The server clears the model when the harness really changes. Asking for it
      // would also clear one that was chosen since the harness was changed elsewhere.
      clear_model:
        !pendingRuntimeChange &&
        modelChanged &&
        trimmedModel.length === 0
          ? true
          : undefined,
      reports_to:
        reportsToChanged && nextReportsTo.length > 0
          ? nextReportsTo
          : undefined,
      clear_reports_to:
        reportsToChanged &&
        nextReportsTo.length === 0 &&
        prevReportsTo.length > 0
          ? true
          : undefined,
    };
    const clearHostId =
      !hasActiveExec &&
      hostChanged &&
      trimmedHost.length === 0 &&
      Boolean(agent.host_id);
    if (
      !clearHostId &&
      Object.values(changes).every((value) => value === undefined)
    ) {
      cancelEditing();
      return;
    }
    submitAgentUpdate({
      agent,
      ...changes,
      clear_host_id: clearHostId,
    });
  }

  return (
    <ModalLayer labelledBy="agent-settings-title" onDismiss={cancelEditing}>
      <div className="modal-dialog modal-dialog-wide">
        <div className="modal-head">
          <h2 id="agent-settings-title" className="modal-title">
            Agent Settings — {agent.name}
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={cancelEditing}
          >
            Close
          </button>
        </div>
        <div className="modal-body">
          <div className="form-row-2">
            <div className="form-field">
              <label htmlFor={`name-${agent.id}`}>Name</label>
              <input
                id={`name-${agent.id}`}
                className="field-input inbox-field-control"
                value={editName}
                onChange={(e) => setEditName(e.target.value)}
                placeholder="Agent display name"
              />
            </div>
            <div className="form-field">
              <div className="roster-label-row">
                <label htmlFor={`role-${agent.id}`}>Role</label>
                <button
                  type="button"
                  className="roster-inline-link"
                  onClick={() => void navigate({ to: "/settings" })}
                >
                  Edit list
                </button>
              </div>
              <select
                id={`role-${agent.id}`}
                className="field-select inbox-field-control"
                value={editRole}
                onChange={(e) => setEditRole(e.target.value)}
              >
                {(agentRoles.includes(editRole)
                  ? agentRoles
                  : [
                      editRole,
                      ...agentRoles.filter(
                        (r) => r.toLowerCase() !== editRole.toLowerCase(),
                      ),
                    ]
                ).map((roleOption) => (
                  <option key={roleOption} value={roleOption}>
                    {formatAgentRoleLabel(roleOption)}
                  </option>
                ))}
              </select>
            </div>
          </div>

          <div className="form-row-2">
            <div className="form-field">
              <label htmlFor={`rt-${agent.id}`}>Harness</label>
              <select
                id={`rt-${agent.id}`}
                className="field-select inbox-field-control"
                value={agent.active_execution ? agent.runtime : editRuntime}
                disabled={Boolean(agent.active_execution)}
                onChange={(e) =>
                  setEditRuntime(e.target.value as RuntimeKind)
                }
              >
                {ALL_RUNTIMES.map((rt) => (
                  <option key={rt} value={rt}>
                    {formatRuntimeLabel(rt)}
                  </option>
                ))}
              </select>
            </div>
            <div className="form-field">
              <label htmlFor={`avail-${agent.id}`}>Availability</label>
              <select
                id={`avail-${agent.id}`}
                className="field-select inbox-field-control"
                value={editAvailability}
                onChange={(e) =>
                  setEditAvailability(e.target.value as OwnerAgentStatus)
                }
              >
                <option value="active">Active</option>
                <option value="paused">Paused</option>
                <option value="disabled">Disabled</option>
              </select>
            </div>
          </div>

          <div className="form-row-2">
            {teams.length > 0 ? (
              <div className="form-field">
                <label htmlFor={`team-${agent.id}`}>Team</label>
                <select
                  id={`team-${agent.id}`}
                  className="field-select inbox-field-control"
                  value={editTeamId}
                  disabled={Boolean(agent.active_execution)}
                  onChange={(e) => setEditTeamId(e.target.value)}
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
                <label htmlFor={`host-${agent.id}`}>Assigned Host</label>
                <button
                  type="button"
                  className="roster-inline-link"
                  onClick={() =>
                    void navigate({
                      to: "/settings",
                      search: { tab: "hosts" },
                    })
                  }
                >
                  Manage hosts
                </button>
              </div>
              <select
                id={`host-${agent.id}`}
                className="field-select inbox-field-control"
                value={
                  agent.active_execution
                    ? (agent.host_id ?? LOCAL_HOST_ID)
                    : editHostId || LOCAL_HOST_ID
                }
                disabled={Boolean(agent.active_execution)}
                onChange={(e) => setEditHostId(e.target.value)}
              >
                {(() => {
                  const effectiveHostId = agent.active_execution
                    ? (agent.host_id ?? LOCAL_HOST_ID)
                    : editHostId || LOCAL_HOST_ID;
                  return effectiveHostId &&
                    effectiveHostId !== LOCAL_HOST_ID &&
                    !hostsById.has(effectiveHostId) ? (
                    <option value={effectiveHostId}>
                      {agent.host_name ?? effectiveHostId} (Offline / Revoked)
                    </option>
                  ) : null;
                })()}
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

          {agent.active_execution ? (
            <p className="roster-lock-hint">
              Team, Harness, and Assigned Host are locked while an execution
              is active or on hold. Name, availability, and model can still be
              updated.
            </p>
          ) : null}

          <AgentHarnessAuthCard
            agent={agent}
            onNavigateHosts={() =>
              void navigate({
                to: "/settings",
                search: { tab: "hosts" },
              })
            }
          />

          <div className="form-field">
            <AgentModelField
              agent={agent}
              opened={opened}
              editor={editor}
              pendingRuntimeChange={pendingRuntimeChange}
            />
          </div>

          <div className="form-field">
            <label htmlFor={`autonomy-${agent.id}`}>Chat Autonomy Mode</label>
            <select
              id={`autonomy-${agent.id}`}
              className="field-select inbox-field-control"
              value={nextAutonomyMode}
              onChange={(e) => {
                const picked = e.target.value as ChatAutonomyMode;
                // Back to the saved mode is no edit.
                setPickedAutonomyMode(
                  picked === savedAutonomyMode(agent) ? null : picked,
                );
              }}
            >
              {getSupportedAutonomyModes(nextRuntime).map((opt) => (
                <option key={opt.value} value={opt.value}>
                  {opt.label}
                </option>
              ))}
            </select>
            <span className="chat-hub-field-hint">
              Product safety policies and Review-vs-Trust settings always cap
              an agent&apos;s effective authority.
            </span>
          </div>

          {(() => {
            const excludedIds = collectExcludedManagerIds(agent.id, agents);
            const eligibleManagers = agents.filter(
              (candidate) =>
                !excludedIds.has(candidate.id) &&
                (candidate.status === "active" ||
                  candidate.id === agent.reports_to),
            );
            return (
              <div className="form-field">
                <label htmlFor={`reports-to-${agent.id}`}>Reports To</label>
                <select
                  id={`reports-to-${agent.id}`}
                  className="field-select inbox-field-control"
                  value={editReportsTo}
                  onChange={(e) => setEditReportsTo(e.target.value)}
                >
                  <option value="">(None — Root / Executive)</option>
                  {eligibleManagers.map((candidate) => (
                    <option key={candidate.id} value={candidate.id}>
                      {candidate.name} —{" "}
                      {formatAgentRoleLabel(candidate.role)} (
                      {candidate.team_name})
                    </option>
                  ))}
                </select>
              </div>
            );
          })()}

          {editError ? (
            <div className="form-error" role="alert">
              {editError}
            </div>
          ) : null}
        </div>
        <div className="modal-footer">
          <button
            type="button"
            className="inbox-btn inbox-btn-primary roster-btn-sm"
            disabled={isSaving}
            onClick={saveConfig}
          >
            Save Config
          </button>
          <button
            type="button"
            className="inbox-btn roster-btn-sm"
            onClick={cancelEditing}
          >
            Cancel
          </button>
        </div>
      </div>
    </ModalLayer>
  );
}
