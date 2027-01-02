import { useEffect, useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ApiError } from "../../api/client";
import { useWorkspaceApi } from "../../api/workspace";
import { formatStageLabel, stagePillClass } from "../../lib/format";
import {
  BOARD_COLUMNS,
  type LinearStageMappingEntry,
  type OwnerSettingsResponse,
  type TeamLinearMappingsItem,
  type TicketStage,
} from "../../types";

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

export function TeamLinearMappingEditor({
  team,
}: {
  team: TeamLinearMappingsItem;
}) {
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
