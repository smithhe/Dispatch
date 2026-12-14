import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { useWorkspaceApi } from "../api/workspace";
import { formatStageLabel } from "../lib/format";
import { formatGuardrailDuration } from "../lib/meta";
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
  const isDirtyRef = useRef(false);
  const editVersionRef = useRef(0);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [saveSuccess, setSaveSuccess] = useState<string | null>(null);

  function markDirty() {
    isDirtyRef.current = true;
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

  return (
    <div className="detail-row-card" aria-label={`Linear mappings for ${team.team_name}`}>
      <div className="toolbar-row">
        <div>
          <strong>
            {team.team_name} ({team.team_key})
          </strong>
          <div className="ticket-id">{team.team_id}</div>
        </div>
        <button
          type="button"
          className="btn btn-primary btn-sm"
          disabled={updateMutation.isPending}
          onClick={handleSave}
        >
          Save Mappings
        </button>
      </div>

      {saveSuccess ? (
        <div className="success-banner" role="status">
          {saveSuccess}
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
            <span className="pill">{formatStageLabel(col.id)}</span>
            <input
              className="field-input mono-ref"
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
              className="field-input"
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
              className="field-input"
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

export function SettingsView() {
  const api = useWorkspaceApi();

  const settingsQuery = useQuery({
    queryKey: ["settings"],
    queryFn: ({ signal }) => api.getSettings(undefined, signal),
    staleTime: 15_000,
    retry: false,
  });

  const data = settingsQuery.data;

  return (
    <>
      <div className="view-header">
        <div>
          <h1 className="view-title">Settings</h1>
          <p className="view-subtitle">
            OIDC owner authentication status, default guardrails, central
            writing pipeline status, and per-Linear-team 6-stage mappings
          </p>
        </div>
        <button
          type="button"
          className="btn btn-sm"
          onClick={() => void settingsQuery.refetch()}
        >
          Refresh
        </button>
      </div>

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

      {settingsQuery.isLoading && !data ? (
        <section className="placeholder-card">
          <p>Loading workspace settings...</p>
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
      ) : data ? (
        <div className="stack-lg">
          <div className="settings-grid">
            {/* OIDC & Auth status card */}
            <section className="dash-card" aria-label="OIDC and Auth Status">
              <div className="dash-card-head">
                <h2 className="dash-card-title">OIDC &amp; Auth Status</h2>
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
              <div className="roster-meta-list">
                <div>
                  <strong>Issuer:</strong>{" "}
                  {data.oidc.issuer_configured ? "Configured" : "Unset"}
                </div>
                <div>
                  <strong>Desktop Redirect:</strong>{" "}
                  {data.oidc.desktop_redirect_configured
                    ? "Configured"
                    : "Unset"}
                </div>
                <div>
                  <strong>Allowed Web Origins:</strong>{" "}
                  {data.oidc.allowed_web_origins.join(", ") || "None"}
                </div>
              </div>
            </section>

            {/* Guardrail defaults summary */}
            <section className="dash-card" aria-label="Guardrail Defaults">
              <div className="dash-card-head">
                <h2 className="dash-card-title">Guardrail Defaults</h2>
                <span className="pill">
                  Store: {data.guardrail_defaults.object_store_backend}
                </span>
              </div>
              <div className="roster-meta-list">
                <div>
                  <strong>Execution Guardrails:</strong>{" "}
                  {formatGuardrailDuration(
                    data.guardrail_defaults.execution_guardrails
                      .stall_timeout_secs,
                  )}{" "}
                  stall ·{" "}
                  {formatGuardrailDuration(
                    data.guardrail_defaults.execution_guardrails
                      .soft_checkpoint_secs,
                  )}{" "}
                  soft ·{" "}
                  {formatGuardrailDuration(
                    data.guardrail_defaults.execution_guardrails
                      .hard_ceiling_secs,
                  )}{" "}
                  hard
                </div>
                <div>
                  <strong>Goal Guardrails:</strong>{" "}
                  {formatGuardrailDuration(
                    data.guardrail_defaults.goal_guardrails.max_active_secs,
                  )}{" "}
                  active · {data.guardrail_defaults.goal_guardrails.max_attempts}{" "}
                  attempts ·{" "}
                  {data.guardrail_defaults.goal_guardrails.max_review_rounds}{" "}
                  review rounds
                </div>
                <div>
                  <strong>Log Retention:</strong>{" "}
                  {data.guardrail_defaults.log_retention_days} days
                </div>
              </div>
            </section>

            {/* Central Writing Pipeline status */}
            <section
              className="dash-card"
              aria-label="Central Writing Pipeline"
            >
              <div className="dash-card-head">
                <h2 className="dash-card-title">Central Writing Pipeline</h2>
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
              <div className="roster-meta-list">
                <div>
                  <strong>Stages:</strong>{" "}
                  {data.writing_pipeline.stages.length > 0
                    ? data.writing_pipeline.stages.join(" → ")
                    : "None configured"}
                </div>
                <div>
                  <strong>Fallback Tag:</strong>{" "}
                  <code className="mono-ref">
                    {data.writing_pipeline.fallback_tag}
                  </code>
                </div>
                {data.writing_pipeline.degraded_reason ? (
                  <div className="form-error">
                    {data.writing_pipeline.degraded_reason}
                  </div>
                ) : null}
              </div>
            </section>
          </div>

          {/* Per-Linear-Team 6-Stage Mapping editor */}
          <section
            className="dash-card"
            aria-label="Per-Linear-Team 6-Stage Mappings"
          >
            <div className="dash-card-head">
              <h2 className="dash-card-title">
                Per-Linear-Team 6-Stage Status Mappings
              </h2>
              <span className="pill">
                {data.linear_team_mappings.length} team(s)
              </span>
            </div>

            {data.linear_team_mappings.length === 0 ? (
              <div className="kanban-empty">
                No teams registered in this organization yet.
              </div>
            ) : (
              <div className="stack-md">
                {data.linear_team_mappings.map((team) => (
                  <TeamLinearMappingEditor key={team.team_id} team={team} />
                ))}
              </div>
            )}
          </section>
        </div>
      ) : null}
    </>
  );
}
