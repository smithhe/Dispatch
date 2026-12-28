import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { ModelPolicyPanel } from "../components/ModelPolicyPanel";
import { HostsPanel } from "../components/HostsPanel";
import { formatStageLabel, stagePillClass } from "../lib/format";
import { formatAgentRoleLabel } from "../lib/formatRole";
import { formatGuardrailDuration } from "../lib/meta";
import {
  DEFAULT_AGENT_ROLES,
  useWorkspacePreferences,
} from "../lib/preferences";
import {
  BOARD_COLUMNS,
  type LinearStageMappingEntry,
  type OwnerSettingsResponse,
  type TeamLinearMappingsItem,
  type TicketStage,
} from "../types";

type StageDraftMap = Record<
  TicketStage,
  {
    linear_state_id: string;
    linear_state_name: string;
    linear_state_type: string;
  }
>;

function buildDraftFromTeam(team: TeamLinearMappingsItem): StageDraftMap {
  const byStage = new Map(team.mappings.map((m) => [m.stage, m]));
  const draft = {} as StageDraftMap;
  for (const col of BOARD_COLUMNS) {
    const existing = byStage.get(col.id);
    draft[col.id] = {
      linear_state_id: existing?.linear_state_id ?? "",
      linear_state_name: existing?.linear_state_name ?? "",
      linear_state_type: existing?.linear_state_type ?? "",
    };
  }
  return draft;
}

function TeamLinearMappingEditor({ team }: { team: TeamLinearMappingsItem }) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();

  const [draft, setDraft] = useState<StageDraftMap>(() =>
    buildDraftFromTeam(team),
  );
  const [isDirty, setIsDirty] = useState(false);
  const isDirtyRef = useRef(false);
  const editVersionRef = useRef(0);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [saveSuccess, setSaveSuccess] = useState<string | null>(null);

  function markDirty() {
    isDirtyRef.current = true;
    setIsDirty(true);
    setSaveSuccess(null);
    editVersionRef.current += 1;
  }

  useEffect(() => {
    if (!isDirtyRef.current) {
      setDraft(buildDraftFromTeam(team));
    }
  }, [team]);

  const updateMutation = useMutation({
    mutationFn: (payload: {
      submittedVersion: number;
      mappings: LinearStageMappingEntry[];
    }) => api.updateLinearMappings(team.team_id, { mappings: payload.mappings }),
    onSuccess: (updated, variables) => {
      queryClient.setQueryData<OwnerSettingsResponse>(["settings"], (prev) =>
        prev
          ? {
              ...prev,
              linear_team_mappings: prev.linear_team_mappings.map((t) =>
                t.team_id === updated.team_id ? updated : t,
              ),
            }
          : prev,
      );
      setSaveError(null);
      if (editVersionRef.current === variables.submittedVersion) {
        isDirtyRef.current = false;
        setIsDirty(false);
        setDraft(buildDraftFromTeam(updated));
        setSaveSuccess(`Saved Linear status mappings for ${team.team_name}.`);
      } else {
        setSaveSuccess(
          `Saved previous mappings for ${team.team_name} — unsaved edits remain.`,
        );
      }
      void queryClient.invalidateQueries({ queryKey: ["settings"] });
    },
    onError: (err) => {
      setSaveSuccess(null);
      setSaveError(
        err instanceof ApiError
          ? err.message
          : "Failed to save Linear status mappings.",
      );
    },
  });

  function handleSave() {
    setSaveError(null);
    setSaveSuccess(null);
    const entries: LinearStageMappingEntry[] = [];
    for (const col of BOARD_COLUMNS) {
      const row = draft[col.id];
      const id = row.linear_state_id.trim();
      const name = row.linear_state_name.trim();
      const type = row.linear_state_type.trim();
      if (!id && !name && !type) {
        continue;
      }
      if (!id || !name || !type) {
        setSaveError(
          `Complete state ID, name, and type for stage "${col.label}" (or clear all three fields).`,
        );
        return;
      }
      entries.push({
        stage: col.id,
        linear_state_id: id,
        linear_state_name: name,
        linear_state_type: type,
      });
    }
    updateMutation.mutate({
      submittedVersion: editVersionRef.current,
      mappings: entries,
    });
  }

  const configuredStages = BOARD_COLUMNS.filter((col) => {
    const row = draft[col.id];
    return Boolean(
      row.linear_state_id.trim() &&
        row.linear_state_name.trim() &&
        row.linear_state_type.trim(),
    );
  }).length;

  return (
    <div
      className="settings-team-block"
      aria-label={`Linear mappings for ${team.team_name}`}
    >
      <div className="settings-team-head">
        <div className="agents-team-title-group">
          <h3
            className="settings-team-name"
            title={`Team ID: ${team.team_id}`}
          >
            {team.team_name}
          </h3>
          <span className="agents-team-key">{team.team_key}</span>
          <span className="settings-team-progress">
            {configuredStages}/{BOARD_COLUMNS.length} mapped
          </span>
        </div>

        <div className="prod-head-actions">
          {isDirty ? (
            <span className="prod-dirty-pill">Unsaved changes</span>
          ) : null}
          <button
            type="button"
            className={`inbox-btn roster-btn-sm${isDirty ? " inbox-btn-primary" : ""}`}
            disabled={updateMutation.isPending}
            onClick={handleSave}
          >
            Save Mappings
          </button>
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

      <div className="mapping-table">
        <div className="mapping-row mapping-head">
          <span>Dispatch Stage</span>
          <span>Linear State ID</span>
          <span>Linear State Name</span>
          <span>State Type</span>
        </div>
        {BOARD_COLUMNS.map((col) => (
          <div key={col.id} className="mapping-row">
            <span className={stagePillClass(col.id)}>
              {formatStageLabel(col.id)}
            </span>
            <input
              className="field-input inbox-field-control mono-ref"
              aria-label={`${team.team_key} ${col.label} Linear state ID`}
              placeholder="state-uuid"
              value={draft[col.id].linear_state_id}
              onChange={(e) => {
                markDirty();
                setDraft((prev) => ({
                  ...prev,
                  [col.id]: { ...prev[col.id], linear_state_id: e.target.value },
                }));
              }}
            />
            <input
              className="field-input inbox-field-control"
              aria-label={`${team.team_key} ${col.label} Linear state name`}
              placeholder={col.label}
              value={draft[col.id].linear_state_name}
              onChange={(e) => {
                markDirty();
                setDraft((prev) => ({
                  ...prev,
                  [col.id]: {
                    ...prev[col.id],
                    linear_state_name: e.target.value,
                  },
                }));
              }}
            />
            <input
              className="field-input inbox-field-control"
              aria-label={`${team.team_key} ${col.label} Linear state type`}
              placeholder="started / unstarted / completed"
              value={draft[col.id].linear_state_type}
              onChange={(e) => {
                markDirty();
                setDraft((prev) => ({
                  ...prev,
                  [col.id]: {
                    ...prev[col.id],
                    linear_state_type: e.target.value,
                  },
                }));
              }}
            />
          </div>
        ))}
      </div>
    </div>
  );
}

export type SettingsTab = "general" | "hosts" | "models" | "linear" | "system";

export function SettingsView({ initialTab }: { initialTab?: SettingsTab }) {
  const api = useWorkspaceApi();
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const [prefs, updatePrefs] = useWorkspacePreferences();
  const [activeTab, setActiveTab] = useState<SettingsTab>(
    initialTab ?? "general",
  );
  const [newRoleDraft, setNewRoleDraft] = useState("");
  const [roleError, setRoleError] = useState<string | null>(null);

  useEffect(() => {
    setActiveTab(initialTab ?? "general");
  }, [initialTab]);

  function selectTab(tab: SettingsTab) {
    setActiveTab(tab);
    void navigate({
      to: "/settings",
      search: { tab },
      replace: true,
    });
  }

  function handleAddRole() {
    const trimmed = newRoleDraft.trim();
    if (!trimmed) {
      setRoleError("Enter a role name.");
      return;
    }
    if (
      prefs.agentRoles.some(
        (existing) => existing.toLowerCase() === trimmed.toLowerCase(),
      )
    ) {
      setRoleError(`"${trimmed}" is already in the role list.`);
      return;
    }
    setRoleError(null);
    setNewRoleDraft("");
    updatePrefs({ agentRoles: [...prefs.agentRoles, trimmed] });
  }

  function handleRemoveRole(role: string) {
    if (prefs.agentRoles.length <= 1) return;
    setRoleError(null);
    updatePrefs({
      agentRoles: prefs.agentRoles.filter((item) => item !== role),
    });
  }

  const rolesMatchDefaults =
    prefs.agentRoles.length === DEFAULT_AGENT_ROLES.length &&
    prefs.agentRoles.every((role, idx) => role === DEFAULT_AGENT_ROLES[idx]);

  const settingsQuery = useQuery({
    queryKey: ["settings"],
    queryFn: ({ signal }) => api.getSettings(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const hostsSummaryQuery = useQuery({
    queryKey: ["hosts"],
    queryFn: ({ signal }) => api.listHosts(undefined, signal),
    staleTime: 10_000,
    retry: false,
  });

  const onlineHostsCount =
    hostsSummaryQuery.data?.hosts.filter((h) => h.connection_status === "online")
      .length ?? 0;
  const totalHostsCount = hostsSummaryQuery.data?.hosts.length ?? 0;

  const data = settingsQuery.data;

  return (
    <div className="settings-page">
      <header className="proj-header">
        <div className="proj-header-copy">
          <span className="dash-eyebrow">Workspace</span>
          <div className="proj-title-row">
            <h1 className="dash-hero-title">Settings</h1>
            {data?.org_name ? (
              <span className="agents-count-meta">{data.org_name}</span>
            ) : null}
          </div>
        </div>

        <div className="proj-header-controls">
          <button
            type="button"
            className={`dash-action-icon${settingsQuery.isFetching || hostsSummaryQuery.isFetching ? " is-spinning" : ""}`}
            aria-label="Refresh"
            title="Refresh workspace settings"
            onClick={() => {
              void settingsQuery.refetch();
              void hostsSummaryQuery.refetch();
              if (activeTab === "models") {
                void queryClient.invalidateQueries({
                  queryKey: ["model-policy"],
                });
              }
            }}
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

      <nav
        className="settings-tabs"
        role="tablist"
        aria-label="Settings sections"
      >
        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "general"}
          className={`settings-tab-btn${activeTab === "general" ? " active" : ""}`}
          onClick={() => selectTab("general")}
        >
          <svg
            width="13"
            height="13"
            viewBox="0 0 16 16"
            fill="none"
            aria-hidden="true"
          >
            <circle
              cx="8"
              cy="8"
              r="2.4"
              stroke="currentColor"
              strokeWidth="1.35"
            />
            <path
              d="M8 2v1.6M8 12.4V14M2 8h1.6M12.4 8H14M3.75 3.75l1.15 1.15M11.1 11.1l1.15 1.15M12.25 3.75L11.1 4.9M4.9 11.1l-1.15 1.15"
              stroke="currentColor"
              strokeWidth="1.3"
              strokeLinecap="round"
            />
          </svg>
          <span>General</span>
        </button>

        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "hosts"}
          className={`settings-tab-btn${activeTab === "hosts" ? " active" : ""}`}
          onClick={() => selectTab("hosts")}
        >
          <svg
            width="13"
            height="13"
            viewBox="0 0 16 16"
            fill="none"
            aria-hidden="true"
          >
            <rect
              x="2.25"
              y="2.75"
              width="11.5"
              height="4.25"
              rx="1.1"
              stroke="currentColor"
              strokeWidth="1.35"
            />
            <rect
              x="2.25"
              y="9"
              width="11.5"
              height="4.25"
              rx="1.1"
              stroke="currentColor"
              strokeWidth="1.35"
            />
            <circle cx="4.75" cy="4.85" r="0.7" fill="currentColor" />
            <circle cx="4.75" cy="11.15" r="0.7" fill="currentColor" />
          </svg>
          <span>Hosts</span>
          {totalHostsCount > 0 ? (
            <span className="settings-tab-count">
              {onlineHostsCount}/{totalHostsCount}
            </span>
          ) : null}
        </button>

        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "models"}
          className={`settings-tab-btn${activeTab === "models" ? " active" : ""}`}
          onClick={() => selectTab("models")}
        >
          <svg
            width="16"
            height="16"
            viewBox="0 0 16 16"
            fill="none"
            aria-hidden="true"
          >
            <path
              d="m8 2 6 3-6 3-6-3 6-3ZM2 8l6 3 6-3M2 11l6 3 6-3"
              stroke="currentColor"
              strokeWidth="1.35"
              strokeLinejoin="round"
            />
          </svg>
          Models
        </button>

        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "linear"}
          className={`settings-tab-btn${activeTab === "linear" ? " active" : ""}`}
          onClick={() => selectTab("linear")}
        >
          <svg
            width="13"
            height="13"
            viewBox="0 0 16 16"
            fill="none"
            aria-hidden="true"
          >
            <path
              d="M3 5h10M3 8h6M3 11h8"
              stroke="currentColor"
              strokeWidth="1.4"
              strokeLinecap="round"
            />
          </svg>
          <span>Linear Sync</span>
          {data ? (
            <span className="settings-tab-count">
              {data.linear_team_mappings.length}
            </span>
          ) : null}
        </button>

        <button
          type="button"
          role="tab"
          aria-selected={activeTab === "system"}
          className={`settings-tab-btn${activeTab === "system" ? " active" : ""}`}
          onClick={() => selectTab("system")}
        >
          <svg
            width="13"
            height="13"
            viewBox="0 0 16 16"
            fill="none"
            aria-hidden="true"
          >
            <path
              d="M8 2.2l5 2.2v3.7c0 3-2.1 5.1-5 6-2.9-.9-5-3-5-6V4.4l5-2.2z"
              stroke="currentColor"
              strokeWidth="1.35"
              strokeLinejoin="round"
            />
          </svg>
          <span>System &amp; Auth</span>
        </button>
      </nav>

      {settingsQuery.isError && data ? (
        <div className="offline-banner" role="status">
          <span>
            Unable to refresh workspace settings from dispatch-server. Showing
            last loaded data.
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void settingsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {activeTab === "hosts" ? (
        <HostsPanel />
      ) : activeTab === "models" ? (
        settingsQuery.isPending ? (
          <p role="status">Loading settings…</p>
        ) : (
          <ModelPolicyPanel key={data?.org_id} orgId={data?.org_id} />
        )
      ) : activeTab === "general" ? (
        <div className="settings-stack" role="tabpanel" aria-label="General">
          {/* Workspace Preferences */}
          <section className="settings-card" aria-label="Workspace Preferences">
            <div className="settings-card-head">
              <h2 className="settings-card-title">Workspace Preferences</h2>
              <span className="roster-runtime-tag">Local browser</span>
            </div>

            <div className="pref-list">
              <div className="pref-toggle-row">
                <div className="pref-toggle-copy">
                  <strong>Theme</strong>
                  <span className="pref-toggle-hint">
                    Warm Graphite dark mode is the default; Light mode is
                    available as an optional toggle.
                  </span>
                </div>
                <div className="segmented" role="group" aria-label="Theme">
                  <button
                    type="button"
                    className={`segmented-btn${prefs.theme === "dark" ? " active" : ""}`}
                    aria-pressed={prefs.theme === "dark"}
                    onClick={() => updatePrefs({ theme: "dark" })}
                  >
                    Dark
                  </button>
                  <button
                    type="button"
                    className={`segmented-btn${prefs.theme === "light" ? " active" : ""}`}
                    aria-pressed={prefs.theme === "light"}
                    onClick={() => updatePrefs({ theme: "light" })}
                  >
                    Light
                  </button>
                </div>
              </div>

              <label className="pref-toggle-row pref-toggle-clickable">
                <div className="pref-toggle-copy">
                  <strong>Show Backlog column on Board by default</strong>
                  <span className="pref-toggle-hint">
                    Off by default so the Board focuses on active columns. You
                    can always toggle Backlog on demand from the Board toolbar.
                  </span>
                </div>
                <span
                  className={`settings-switch${prefs.showBacklogByDefault ? " is-on" : ""}`}
                >
                  <input
                    type="checkbox"
                    className="settings-switch-input"
                    checked={prefs.showBacklogByDefault}
                    onChange={(e) =>
                      updatePrefs({ showBacklogByDefault: e.target.checked })
                    }
                  />
                  <span className="board-switch-track" aria-hidden="true">
                    <span className="board-switch-thumb" />
                  </span>
                </span>
              </label>

              <div className="pref-roles-block">
                <div className="pref-roles-head">
                  <div className="pref-toggle-copy">
                    <strong>Agent roles</strong>
                    <span className="pref-toggle-hint">
                      Selectable options shown in the Role dropdown when editing
                      agents in Agents &amp; Teams.
                    </span>
                  </div>
                  {!rolesMatchDefaults ? (
                    <button
                      type="button"
                      className="roster-inline-link"
                      onClick={() => {
                        setRoleError(null);
                        updatePrefs({ agentRoles: [...DEFAULT_AGENT_ROLES] });
                      }}
                    >
                      Reset defaults
                    </button>
                  ) : null}
                </div>

                <div
                  className="pref-roles-list"
                  role="list"
                  aria-label="Configured agent roles"
                >
                  {prefs.agentRoles.map((role) => (
                    <span key={role} className="pref-role-chip" role="listitem">
                      <span>{formatAgentRoleLabel(role)}</span>
                      <button
                        type="button"
                        className="pref-role-remove"
                        aria-label={`Remove role ${role}`}
                        disabled={prefs.agentRoles.length <= 1}
                        title={
                          prefs.agentRoles.length <= 1
                            ? "Keep at least one role"
                            : `Remove ${role}`
                        }
                        onClick={() => handleRemoveRole(role)}
                      >
                        ×
                      </button>
                    </span>
                  ))}
                </div>

                <div className="pref-role-add-row">
                  <input
                    type="text"
                    className="field-input inbox-field-control"
                    aria-label="Add agent role"
                    placeholder="Add a role (e.g. Staff Engineer, SRE)..."
                    value={newRoleDraft}
                    onChange={(e) => {
                      setNewRoleDraft(e.target.value);
                      if (roleError) setRoleError(null);
                    }}
                    onKeyDown={(e) => {
                      if (e.key === "Enter") {
                        e.preventDefault();
                        handleAddRole();
                      }
                    }}
                  />
                  <button
                    type="button"
                    className="inbox-btn roster-btn-sm"
                    onClick={handleAddRole}
                  >
                    Add Role
                  </button>
                </div>

                {roleError ? (
                  <div className="form-error" role="alert">
                    {roleError}
                  </div>
                ) : null}
              </div>
            </div>
          </section>
        </div>
      ) : settingsQuery.isLoading && !data ? (
        <section className="inbox-empty-card">
          <p className="inbox-empty-sub">Loading workspace settings...</p>
        </section>
      ) : settingsQuery.isError && !data ? (
        <div className="offline-banner" role="status">
          <span>
            {settingsQuery.error instanceof ApiError &&
            settingsQuery.error.status === 401
              ? "Owner sign-in is required to view workspace settings."
              : "Unable to load settings from dispatch-server."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void settingsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : data && activeTab === "linear" ? (
        <div
          className="settings-stack"
          role="tabpanel"
          aria-label="Linear Sync"
        >
          {/* Per-Linear-Team 6-Stage Mapping editor */}
          <section
            className="settings-card"
            aria-label="Per-Linear-Team 6-Stage Mappings"
          >
            <div className="settings-card-head">
              <h2 className="settings-card-title">
                Per-Linear-Team 6-Stage Status Mappings
              </h2>
              <span className="agents-count-meta">
                {data.linear_team_mappings.length}{" "}
                {data.linear_team_mappings.length === 1 ? "team" : "teams"}
              </span>
            </div>

            {data.linear_team_mappings.length === 0 ? (
              <div className="prod-empty-inline">
                No teams registered in this organization yet.
              </div>
            ) : (
              <div className="settings-teams-stack">
                {data.linear_team_mappings.map((team) => (
                  <TeamLinearMappingEditor key={team.team_id} team={team} />
                ))}
              </div>
            )}
          </section>
        </div>
      ) : data && activeTab === "system" ? (
        <div
          className="settings-stack"
          role="tabpanel"
          aria-label="System & Auth"
        >
          {/* Server & Infrastructure Status */}
          <div className="settings-status-grid">
            {/* OIDC & Auth status card */}
            <section
              className="settings-card"
              aria-label="OIDC and Auth Status"
            >
              <div className="settings-card-head">
                <h2 className="settings-card-title">OIDC &amp; Auth Status</h2>
                <span
                  className={
                    data.oidc.configured
                      ? "pill pill-done"
                      : "pill pill-blocked"
                  }
                >
                  {data.oidc.configured ? "Configured" : "Not Configured"}
                </span>
              </div>
              <dl className="roster-props">
                <div className="roster-prop-row">
                  <dt>Issuer</dt>
                  <dd
                    className={`roster-prop-status ${data.oidc.issuer_configured ? "is-active" : "is-disabled"}`}
                  >
                    <span className="roster-prop-dot" aria-hidden="true" />
                    {data.oidc.issuer_configured ? "Configured" : "Unset"}
                  </dd>
                </div>
                <div className="roster-prop-row">
                  <dt>Desktop Redirect</dt>
                  <dd
                    className={`roster-prop-status ${data.oidc.desktop_redirect_configured ? "is-active" : "is-disabled"}`}
                  >
                    <span className="roster-prop-dot" aria-hidden="true" />
                    {data.oidc.desktop_redirect_configured
                      ? "Configured"
                      : "Unset"}
                  </dd>
                </div>
                <div className="roster-prop-row">
                  <dt>Allowed Origins</dt>
                  <dd
                    className="roster-spec-mono"
                    title={data.oidc.allowed_web_origins.join(", ")}
                  >
                    {data.oidc.allowed_web_origins.join(", ") || "None"}
                  </dd>
                </div>
              </dl>
            </section>

            {/* Guardrail defaults summary */}
            <section className="settings-card" aria-label="Guardrail Defaults">
              <div className="settings-card-head">
                <h2 className="settings-card-title">Guardrail Defaults</h2>
                <span className="roster-runtime-tag">
                  Store: {data.guardrail_defaults.object_store_backend}
                </span>
              </div>
              <dl className="roster-props">
                <div className="roster-prop-row">
                  <dt>Execution</dt>
                  <dd>
                    {formatGuardrailDuration(
                      data.guardrail_defaults.execution_guardrails
                        .stall_timeout_secs,
                    )}{" "}
                    /{" "}
                    {formatGuardrailDuration(
                      data.guardrail_defaults.execution_guardrails
                        .soft_checkpoint_secs,
                    )}{" "}
                    /{" "}
                    {formatGuardrailDuration(
                      data.guardrail_defaults.execution_guardrails
                        .hard_ceiling_secs,
                    )}
                  </dd>
                </div>
                <div className="roster-prop-row">
                  <dt>Project</dt>
                  <dd>
                    {formatGuardrailDuration(
                      data.guardrail_defaults.project_guardrails.max_active_secs,
                    )}{" "}
                    · {data.guardrail_defaults.project_guardrails.max_attempts}{" "}
                    attempts ·{" "}
                    {data.guardrail_defaults.project_guardrails.max_review_rounds}{" "}
                    reviews
                  </dd>
                </div>
                <div className="roster-prop-row">
                  <dt>Log Retention</dt>
                  <dd>{data.guardrail_defaults.log_retention_days} days</dd>
                </div>
              </dl>
            </section>

            {/* Central Writing Pipeline status */}
            <section
              className="settings-card"
              aria-label="Central Writing Pipeline"
            >
              <div className="settings-card-head">
                <h2 className="settings-card-title">
                  Central Writing Pipeline
                </h2>
                <span
                  className={
                    data.writing_pipeline.configured
                      ? "pill pill-done"
                      : data.writing_pipeline.enabled
                        ? "pill pill-blocked"
                        : "pill"
                  }
                >
                  {data.writing_pipeline.configured
                    ? "Active"
                    : data.writing_pipeline.enabled
                      ? "Fail-Open Fallback"
                      : "Disabled"}
                </span>
              </div>
              <dl className="roster-props">
                <div className="roster-prop-row">
                  <dt>Stages</dt>
                  <dd
                    className={
                      data.writing_pipeline.stages.length === 0
                        ? "is-muted"
                        : ""
                    }
                  >
                    {data.writing_pipeline.stages.length > 0
                      ? data.writing_pipeline.stages.join(" → ")
                      : "None configured"}
                  </dd>
                </div>
                <div className="roster-prop-row">
                  <dt>Fallback Tag</dt>
                  <dd className="roster-spec-mono">
                    {data.writing_pipeline.fallback_tag}
                  </dd>
                </div>
              </dl>
              {data.writing_pipeline.degraded_reason ? (
                <div className="form-error">
                  {data.writing_pipeline.degraded_reason}
                </div>
              ) : null}
            </section>
          </div>
        </div>
      ) : null}
    </div>
  );
}
