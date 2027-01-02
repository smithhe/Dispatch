import type { ProductStatus } from "../../types";
import type { EditProductModalState } from "./useEditProductModal";

export function EditProductModal({ form }: { form: EditProductModalState }) {
  const {
    editName,
    setEditName,
    editDescription,
    setEditDescription,
    editStatus,
    setEditStatus,
    editError,
    isUpdating,
    closeEditModal,
    handleEditSubmit,
  } = form;

  return (
    <div className="modal-backdrop" role="presentation">
      <form
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="edit-product-title"
        onSubmit={handleEditSubmit}
      >
        <div className="modal-head">
          <h2 id="edit-product-title" className="modal-title">
            Edit Product
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={closeEditModal}
          >
            Close
          </button>
        </div>

        <div className="modal-body">
          <div className="form-field">
            <label htmlFor="edit-product-name">Name</label>
            <input
              id="edit-product-name"
              className="field-input inbox-field-control"
              value={editName}
              onChange={(e) => setEditName(e.target.value)}
              required
            />
          </div>

          <div className="form-field">
            <label htmlFor="edit-product-description">Description</label>
            <textarea
              id="edit-product-description"
              className="field-textarea inbox-note-input"
              rows={3}
              value={editDescription}
              onChange={(e) => setEditDescription(e.target.value)}
            />
          </div>

          <div className="form-field">
            <label htmlFor="edit-product-status">Status</label>
            <select
              id="edit-product-status"
              className="field-select inbox-field-control"
              value={editStatus}
              onChange={(e) =>
                setEditStatus(e.target.value as ProductStatus)
              }
            >
              <option value="active">Active</option>
              <option value="paused">Paused</option>
              <option value="archived">Archived</option>
            </select>
            {editStatus === "archived" ? (
              <span className="field-hint">
                Archiving is blocked while any project or ticket has an
                active or held execution, and prevents new projects,
                tickets, routines, or policy changes.
              </span>
            ) : null}
          </div>

          {editError ? (
            <div className="form-error" role="alert">
              {editError}
            </div>
          ) : null}
        </div>

        <div className="modal-footer">
          <button
            type="button"
            className="btn btn-sm"
            onClick={closeEditModal}
          >
            Cancel
          </button>
          <button
            type="submit"
            className="btn btn-sm btn-primary"
            disabled={isUpdating}
          >
            Save Product
          </button>
        </div>
      </form>
    </div>
  );
}
