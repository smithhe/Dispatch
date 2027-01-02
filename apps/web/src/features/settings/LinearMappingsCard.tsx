import type { OwnerSettingsResponse } from "../../types";
import { TeamLinearMappingEditor } from "./TeamLinearMappingEditor";

export function LinearMappingsCard({ data }: { data: OwnerSettingsResponse }) {
  return (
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
  );
}
