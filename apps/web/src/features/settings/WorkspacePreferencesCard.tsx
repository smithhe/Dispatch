import { formatAgentRoleLabel } from "../../lib/formatRole";
import {
  DEFAULT_AGENT_ROLES,
  type WorkspacePreferences,
} from "../../lib/preferences";

export function WorkspacePreferencesCard({
  prefs,
  updatePrefs,
  newRoleDraft,
  setNewRoleDraft,
  roleError,
  setRoleError,
}: {
  prefs: WorkspacePreferences;
  updatePrefs: (patch: Partial<WorkspacePreferences>) => void;
  newRoleDraft: string;
  setNewRoleDraft: (value: string) => void;
  roleError: string | null;
  setRoleError: (error: string | null) => void;
}) {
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

  return (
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
  );
}
