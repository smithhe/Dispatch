import { resolveProductName } from "../../lib/format";
import type { OwnerProductDetail } from "../../types";
import { formatActionLabel, formatEnvLabel } from "./projectFormat";
import type { NewProjectModalState } from "./useNewProjectModal";

export function NewProjectScopeFields({
  form,
  selectedProduct,
}: {
  form: NewProjectModalState;
  selectedProduct: OwnerProductDetail;
}) {
  const {
    selectedRepos,
    setSelectedRepos,
    selectedEnvNames,
    setSelectedEnvNames,
    selectedActions,
    setSelectedActions,
  } = form;

  return (
    <div className="goal-scope-section">
      <div className="goal-scope-head">
        <div>
          <div className="proj-subcard-label">Project Scope</div>
          <span className="goal-scope-hint">
            Choose what this project is allowed to access from{" "}
            {resolveProductName(
              selectedProduct.product_id,
              selectedProduct.name,
            )}
            .
          </span>
        </div>
        <button
          type="button"
          className="roster-inline-link"
          onClick={() => {
            const allSelected =
              selectedRepos.length ===
                selectedProduct.allowed_repositories.length &&
              selectedEnvNames.length ===
                selectedProduct.allowed_environments.length &&
              selectedActions.length ===
                selectedProduct.allowed_actions.length;
            if (allSelected) {
              setSelectedRepos([]);
              setSelectedEnvNames([]);
              setSelectedActions([]);
            } else {
              setSelectedRepos([
                ...selectedProduct.allowed_repositories,
              ]);
              setSelectedEnvNames(
                selectedProduct.allowed_environments.map(
                  (e) => e.name,
                ),
              );
              setSelectedActions([
                ...selectedProduct.allowed_actions,
              ]);
            }
          }}
        >
          {selectedRepos.length ===
            selectedProduct.allowed_repositories.length &&
          selectedEnvNames.length ===
            selectedProduct.allowed_environments.length &&
          selectedActions.length ===
            selectedProduct.allowed_actions.length
            ? "Clear all"
            : "Select all"}
        </button>
      </div>

      <div className="goal-scope-group">
        <div className="goal-scope-group-label">
          Repositories <span className="goal-req">*</span>
        </div>
        <div className="goal-chip-picker">
          {selectedProduct.allowed_repositories.map((repo) => {
            const checked = selectedRepos.includes(repo);
            return (
              <label
                key={repo}
                className={`goal-pick-chip goal-pick-mono${checked ? " is-checked" : ""}`}
              >
                <input
                  type="checkbox"
                  checked={checked}
                  onChange={(e) =>
                    setSelectedRepos((prev) =>
                      e.target.checked
                        ? [...prev, repo]
                        : prev.filter((r) => r !== repo),
                    )
                  }
                />
                <span>{repo}</span>
              </label>
            );
          })}
        </div>
      </div>

      {selectedProduct.allowed_environments.length > 0 ? (
        <div className="goal-scope-group">
          <div className="goal-scope-group-label">
            Environments (optional)
          </div>
          <div className="goal-chip-picker">
            {selectedProduct.allowed_environments.map((env) => {
              const checked = selectedEnvNames.includes(env.name);
              return (
                <label
                  key={env.name}
                  className={`goal-pick-chip${checked ? " is-checked" : ""}`}
                >
                  <input
                    type="checkbox"
                    checked={checked}
                    onChange={(e) =>
                      setSelectedEnvNames((prev) =>
                        e.target.checked
                          ? [...prev, env.name]
                          : prev.filter((n) => n !== env.name),
                      )
                    }
                  />
                  <span>{formatEnvLabel(env.name, env.tier)}</span>
                </label>
              );
            })}
          </div>
        </div>
      ) : null}

      <div className="goal-scope-group">
        <div className="goal-scope-group-label">
          Allowed Actions <span className="goal-req">*</span>
        </div>
        <div className="goal-chip-picker">
          {selectedProduct.allowed_actions.map((action) => {
            const checked = selectedActions.includes(action);
            return (
              <label
                key={action}
                className={`goal-pick-chip${checked ? " is-checked" : ""}`}
              >
                <input
                  type="checkbox"
                  checked={checked}
                  onChange={(e) =>
                    setSelectedActions((prev) =>
                      e.target.checked
                        ? [...prev, action]
                        : prev.filter((a) => a !== action),
                    )
                  }
                />
                <span>{formatActionLabel(action)}</span>
              </label>
            );
          })}
        </div>
      </div>
    </div>
  );
}
