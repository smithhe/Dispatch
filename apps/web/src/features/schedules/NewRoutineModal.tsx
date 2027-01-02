import type {
  OwnerAgentDetail,
  OwnerProductDetail,
  OwnerProjectDetail,
} from "../../types";
import { NewRoutineFields } from "./NewRoutineFields";
import type { NewRoutineModalState } from "./useNewRoutineModal";

export function NewRoutineModal({
  form,
  products,
  projects,
  agents,
}: {
  form: NewRoutineModalState;
  products: OwnerProductDetail[];
  projects: OwnerProjectDetail[];
  agents: OwnerAgentDetail[];
}) {
  const {
    activeProducts,
    routineError,
    isCreating,
    closeNewRoutineModal,
    handleRoutineSubmit,
  } = form;

  return (
    <div className="modal-backdrop" role="presentation">
      <form
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="new-routine-title"
        onSubmit={handleRoutineSubmit}
      >
        <div className="modal-head">
          <h2 id="new-routine-title" className="modal-title">
            New Routine
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={closeNewRoutineModal}
          >
            Close
          </button>
        </div>
        <div className="modal-body">
          <NewRoutineFields
            form={form}
            products={products}
            projects={projects}
            agents={agents}
          />

          {routineError ? (
            <div className="form-error" role="alert">
              {routineError}
            </div>
          ) : null}
        </div>
        <div className="modal-footer">
          <button
            type="button"
            className="inbox-btn"
            onClick={closeNewRoutineModal}
          >
            Cancel
          </button>
          <button
            type="submit"
            className="inbox-btn inbox-btn-primary"
            disabled={
              isCreating || activeProducts.length === 0
            }
          >
            Create Routine
          </button>
        </div>
      </form>
    </div>
  );
}
