import { slugifyProductName } from "../../lib/format";
import type { EnvironmentTier } from "../../types";
import { envTierChipClass } from "./productPolicyFormat";
import type { CreateProductModalState } from "./useCreateProductModal";

export function CreateProductModal({ form }: { form: CreateProductModalState }) {
  const {
    newName,
    setNewName,
    newSlug,
    setNewSlug,
    slugTouched,
    setSlugTouched,
    newDescription,
    setNewDescription,
    initialRepos,
    setInitialRepos,
    initialRepoDraft,
    setInitialRepoDraft,
    initialEnvs,
    setInitialEnvs,
    initialEnvName,
    setInitialEnvName,
    initialEnvTier,
    setInitialEnvTier,
    createError,
    isCreating,
    closeNewProductModal,
    handleCreateSubmit,
    handleAddInitialRepo,
    handleAddInitialEnv,
  } = form;

  return (
    <div className="modal-backdrop" role="presentation">
      <form
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="new-product-title"
        onSubmit={handleCreateSubmit}
      >
        <div className="modal-head">
          <h2 id="new-product-title" className="modal-title">
            New Product
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={closeNewProductModal}
          >
            Close
          </button>
        </div>

        <div className="modal-body">
          <div className="form-field">
            <label htmlFor="new-product-name">Name</label>
            <input
              id="new-product-name"
              className="field-input inbox-field-control"
              value={newName}
              onChange={(e) => {
                const next = e.target.value;
                setNewName(next);
                if (!slugTouched) {
                  setNewSlug(next.trim() ? slugifyProductName(next) : "");
                }
              }}
              placeholder="e.g. Dispatch"
              autoFocus
              required
            />
          </div>

          <div className="form-field">
            <label htmlFor="new-product-slug">Slug</label>
            <input
              id="new-product-slug"
              className="field-input inbox-field-control mono-ref"
              value={newSlug}
              onChange={(e) => {
                setSlugTouched(true);
                setNewSlug(e.target.value);
              }}
              placeholder="dispatch"
            />
            <span className="field-hint">
              Lowercase letters, numbers, and hyphens. Unique within the
              organization.
            </span>
          </div>

          <div className="form-field">
            <label htmlFor="new-product-description">Description</label>
            <textarea
              id="new-product-description"
              className="field-textarea inbox-note-input"
              rows={3}
              value={newDescription}
              onChange={(e) => setNewDescription(e.target.value)}
              placeholder="What is this product or system?"
            />
          </div>

          <details className="prod-collapsible-box">
            <summary className="prod-collapsible-summary">
              <span>Initial Repositories &amp; Environments (optional)</span>
              <span className="prod-drawer-sub">
                {initialRepos.length} repos · {initialEnvs.length} envs
              </span>
            </summary>
            <div className="prod-collapsible-body">
              <div className="form-field">
                <label htmlFor="new-product-repo-input">
                  Allowed Repositories
                </label>
                {initialRepos.length > 0 ? (
                  <div className="prod-env-list">
                    {initialRepos.map((repo) => (
                      <span key={repo} className="prod-env-chip">
                        <code className="mono-ref">{repo}</code>
                        <button
                          type="button"
                          className="pref-role-remove"
                          aria-label={`Remove initial repo ${repo}`}
                          onClick={() =>
                            setInitialRepos((prev) =>
                              prev.filter((r) => r !== repo),
                            )
                          }
                        >
                          ×
                        </button>
                      </span>
                    ))}
                  </div>
                ) : null}
                <div className="prod-add-row">
                  <input
                    id="new-product-repo-input"
                    className="field-input inbox-field-control"
                    placeholder="owner/repository"
                    value={initialRepoDraft}
                    onChange={(e) => setInitialRepoDraft(e.target.value)}
                    onKeyDown={(e) => {
                      if (e.key === "Enter") {
                        e.preventDefault();
                        handleAddInitialRepo();
                      }
                    }}
                  />
                  <button
                    type="button"
                    className="inbox-btn roster-btn-sm"
                    onClick={handleAddInitialRepo}
                  >
                    Add Repo
                  </button>
                </div>
              </div>

              <div className="form-field">
                <label htmlFor="new-product-env-input">
                  Allowed Environments
                </label>
                {initialEnvs.length > 0 ? (
                  <div className="prod-env-list">
                    {initialEnvs.map((env) => (
                      <span
                        key={env.name}
                        className={envTierChipClass(env.tier)}
                      >
                        <span>
                          {env.name} ({env.tier})
                        </span>
                        <button
                          type="button"
                          className="pref-role-remove"
                          aria-label={`Remove initial environment ${env.name}`}
                          onClick={() =>
                            setInitialEnvs((prev) =>
                              prev.filter((item) => item.name !== env.name),
                            )
                          }
                        >
                          ×
                        </button>
                      </span>
                    ))}
                  </div>
                ) : null}
                <div className="prod-add-row">
                  <input
                    id="new-product-env-input"
                    className="field-input inbox-field-control"
                    placeholder="staging"
                    value={initialEnvName}
                    onChange={(e) => setInitialEnvName(e.target.value)}
                    onKeyDown={(e) => {
                      if (e.key === "Enter") {
                        e.preventDefault();
                        handleAddInitialEnv();
                      }
                    }}
                  />
                  <select
                    className="field-select inbox-field-control prod-tier-select"
                    aria-label="Initial environment tier"
                    value={initialEnvTier}
                    onChange={(e) =>
                      setInitialEnvTier(e.target.value as EnvironmentTier)
                    }
                  >
                    <option value="development">development</option>
                    <option value="staging">staging</option>
                    <option value="production">production</option>
                  </select>
                  <button
                    type="button"
                    className="inbox-btn roster-btn-sm"
                    onClick={handleAddInitialEnv}
                  >
                    Add Env
                  </button>
                </div>
              </div>
            </div>
          </details>

          {createError ? (
            <div className="form-error" role="alert">
              {createError}
            </div>
          ) : null}
        </div>

        <div className="modal-footer">
          <button
            type="button"
            className="btn btn-sm"
            onClick={closeNewProductModal}
          >
            Cancel
          </button>
          <button
            type="submit"
            className="btn btn-sm btn-primary"
            disabled={isCreating}
          >
            Create Product
          </button>
        </div>
      </form>
    </div>
  );
}
