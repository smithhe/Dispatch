import {
  ALL_ACTION_TYPES,
  type ActionType,
  type EnvironmentTier,
  type TargetEnvironment,
} from "../../types";
import { envTierChipClass, formatActionLabel } from "./productPolicyFormat";

/** Allowed repositories + per-repo auto-merge opt-in. */
export function PolicyRepositoriesSection({
  productId,
  isArchived,
  repos,
  autoMergeRepos,
  newRepoInput,
  onNewRepoInputChange,
  onAddRepo,
  onRemoveRepo,
  onToggleAutoMerge,
}: {
  productId: string;
  isArchived: boolean;
  repos: string[];
  autoMergeRepos: string[];
  newRepoInput: string;
  onNewRepoInputChange: (value: string) => void;
  onAddRepo: () => void;
  onRemoveRepo: (repo: string) => void;
  onToggleAutoMerge: (repo: string, enabled: boolean) => void;
}) {
  return (
    <section className="prod-subcard">
      <div className="proj-subcard-head">
        <span className="proj-subcard-label">
          Allowed Repositories &amp; Auto-Merge
        </span>
        <span className="proj-subcard-meta">
          {repos.length} {repos.length === 1 ? "repo" : "repos"}
        </span>
      </div>

      <div className="prod-repo-list">
        {repos.length === 0 ? (
          <div className="prod-empty-inline">
            No repositories allowed yet.
          </div>
        ) : (
          repos.map((repo) => {
            const autoMergeEnabled = autoMergeRepos.includes(repo);
            return (
              <div key={repo} className="prod-repo-row">
                <div className="prod-repo-name">
                  <code className="mono-ref">{repo}</code>
                </div>

                <div className="prod-repo-controls">
                  <label
                    className={`prod-automerge-toggle${autoMergeEnabled ? " is-on" : ""}`}
                  >
                    <input
                      type="checkbox"
                      disabled={isArchived}
                      aria-label={`Auto-merge opt-in for ${repo}`}
                      checked={autoMergeEnabled}
                      onChange={(e) =>
                        onToggleAutoMerge(repo, e.target.checked)
                      }
                    />
                    <span>Auto-merge</span>
                  </label>
                  <button
                    type="button"
                    className="prod-remove-btn"
                    disabled={isArchived}
                    onClick={() => onRemoveRepo(repo)}
                  >
                    Remove
                  </button>
                </div>
              </div>
            );
          })
        )}
      </div>

      <div className="prod-add-row">
        <input
          className="field-input inbox-field-control"
          disabled={isArchived}
          aria-label={`Add repository to ${productId}`}
          placeholder="owner/repository"
          value={newRepoInput}
          onChange={(e) => onNewRepoInputChange(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter") {
              e.preventDefault();
              onAddRepo();
            }
          }}
        />
        <button
          type="button"
          className="inbox-btn roster-btn-sm"
          disabled={isArchived}
          onClick={onAddRepo}
        >
          Add Repo
        </button>
      </div>
    </section>
  );
}

/** Allowed deployment environments. */
export function PolicyEnvironmentsSection({
  productId,
  isArchived,
  envs,
  newEnvName,
  newEnvTier,
  onNewEnvNameChange,
  onNewEnvTierChange,
  onAddEnv,
  onRemoveEnv,
}: {
  productId: string;
  isArchived: boolean;
  envs: TargetEnvironment[];
  newEnvName: string;
  newEnvTier: EnvironmentTier;
  onNewEnvNameChange: (value: string) => void;
  onNewEnvTierChange: (tier: EnvironmentTier) => void;
  onAddEnv: () => void;
  onRemoveEnv: (name: string) => void;
}) {
  return (
    <section className="prod-subcard">
      <div className="proj-subcard-head">
        <span className="proj-subcard-label">Allowed Environments</span>
        <span className="proj-subcard-meta">
          {envs.length} {envs.length === 1 ? "env" : "envs"}
        </span>
      </div>

      {envs.length === 0 ? (
        <div className="prod-empty-inline">
          No deployment environments configured.
        </div>
      ) : (
        <div className="prod-env-list">
          {envs.map((env) => (
            <span key={env.name} className={envTierChipClass(env.tier)}>
              <span>
                {env.name} ({env.tier})
              </span>
              <button
                type="button"
                className="pref-role-remove"
                disabled={isArchived}
                aria-label={`Remove environment ${env.name}`}
                onClick={() => onRemoveEnv(env.name)}
              >
                ×
              </button>
            </span>
          ))}
        </div>
      )}

      <div className="prod-add-row">
        <input
          className="field-input inbox-field-control"
          disabled={isArchived}
          aria-label={`New environment name for ${productId}`}
          placeholder="environment name (e.g. staging)"
          value={newEnvName}
          onChange={(e) => onNewEnvNameChange(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter") {
              e.preventDefault();
              onAddEnv();
            }
          }}
        />
        <select
          className="field-select inbox-field-control prod-tier-select"
          disabled={isArchived}
          aria-label={`New environment tier for ${productId}`}
          value={newEnvTier}
          onChange={(e) =>
            onNewEnvTierChange(e.target.value as EnvironmentTier)
          }
        >
          <option value="development">development</option>
          <option value="staging">staging</option>
          <option value="production">production</option>
        </select>
        <button
          type="button"
          className="inbox-btn roster-btn-sm"
          disabled={isArchived}
          onClick={onAddEnv}
        >
          Add Env
        </button>
      </div>
    </section>
  );
}

/** Allowed agent actions. */
export function PolicyActionsSection({
  isArchived,
  actions,
  onToggleAction,
}: {
  isArchived: boolean;
  actions: ActionType[];
  onToggleAction: (action: ActionType, enabled: boolean) => void;
}) {
  return (
    <section className="prod-subcard">
      <div className="proj-subcard-head">
        <span className="proj-subcard-label">Allowed Actions</span>
        <span className="proj-subcard-meta">
          {actions.length} of {ALL_ACTION_TYPES.length} enabled
        </span>
      </div>
      <div className="goal-chip-picker">
        {ALL_ACTION_TYPES.map((action) => {
          const checked = actions.includes(action);
          return (
            <label
              key={action}
              className={`goal-pick-chip${checked ? " is-checked" : ""}`}
            >
              <input
                type="checkbox"
                disabled={isArchived}
                checked={checked}
                onChange={(e) => onToggleAction(action, e.target.checked)}
              />
              <span>{formatActionLabel(action)}</span>
            </label>
          );
        })}
      </div>
    </section>
  );
}
