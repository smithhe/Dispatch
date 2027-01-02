import { resolveProductName } from "../../lib/format";
import { NewProjectGuardrailFields } from "./NewProjectGuardrailFields";
import { NewProjectScopeFields } from "./NewProjectScopeFields";
import type { NewProjectModalState } from "./useNewProjectModal";

export function NewProjectModal({ form }: { form: NewProjectModalState }) {
  const {
    selectableProducts,
    allProductsArchived,
    selectedProduct,
    projectProductId,
    projectTitle,
    setProjectTitle,
    projectDescription,
    setProjectDescription,
    projectFormError,
    isCreating,
    closeNewProjectModal,
    handleSelectProjectProduct,
    handleProjectSubmit,
  } = form;

  return (
    <div className="modal-backdrop" role="presentation">
      <form
        className="modal-dialog modal-dialog-wide"
        role="dialog"
        aria-modal="true"
        aria-labelledby="new-project-title"
        onSubmit={handleProjectSubmit}
      >
        <div className="modal-head">
          <h2 id="new-project-title" className="modal-title">
            New Project
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={closeNewProjectModal}
          >
            Close
          </button>
        </div>
        <div className="modal-body">
          <div className="form-field">
            <label htmlFor="project-product">Product</label>
            <select
              id="project-product"
              className="field-select inbox-field-control"
              value={projectProductId}
              disabled={selectableProducts.length === 0}
              onChange={(e) => handleSelectProjectProduct(e.target.value)}
            >
              {selectableProducts.length === 0 ? (
                <option value="">No active products available</option>
              ) : null}
              {selectableProducts.map((p) => (
                <option key={p.product_id} value={p.product_id}>
                  {resolveProductName(p.product_id, p.name)}
                </option>
              ))}
            </select>
            {allProductsArchived ? (
              <span className="field-hint" role="status">
                All products are archived. Unarchive or create a product to
                start a new project.
              </span>
            ) : null}
          </div>

          <div className="form-field">
            <label htmlFor="project-title-input">Title</label>
            <input
              id="project-title-input"
              className="field-input inbox-field-control"
              value={projectTitle}
              onChange={(e) => setProjectTitle(e.target.value)}
              placeholder="e.g. Harden OAuth session refresh"
            />
          </div>

          <div className="form-field">
            <label htmlFor="project-desc-input">Description</label>
            <textarea
              id="project-desc-input"
              className="field-textarea inbox-note-input"
              rows={3}
              value={projectDescription}
              onChange={(e) => setProjectDescription(e.target.value)}
              placeholder="Expected deliverables and acceptance criteria..."
            />
          </div>

          {selectedProduct ? (
            <>
              <NewProjectScopeFields
                form={form}
                selectedProduct={selectedProduct}
              />

              <NewProjectGuardrailFields
                form={form}
                selectedProduct={selectedProduct}
              />
            </>
          ) : null}

          {projectFormError ? (
            <div className="form-error" role="alert">
              {projectFormError}
            </div>
          ) : null}
        </div>
        <div className="modal-footer">
          <button
            type="button"
            className="inbox-btn"
            onClick={closeNewProjectModal}
          >
            Cancel
          </button>
          <button
            type="submit"
            className="inbox-btn inbox-btn-primary"
            disabled={isCreating || selectableProducts.length === 0}
          >
            Create Project
          </button>
        </div>
      </form>
    </div>
  );
}
