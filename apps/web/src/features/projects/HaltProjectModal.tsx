import type { OwnerProjectDetail } from "../../types";
import type { HaltProjectModalState } from "./useHaltProjectModal";

export function HaltProjectModal({
  form,
  stopTarget,
}: {
  form: HaltProjectModalState;
  stopTarget: OwnerProjectDetail;
}) {
  const {
    stopReason,
    setStopReason,
    stopError,
    isHalting,
    closeStopProjectModal,
    confirmStopProject,
  } = form;

  return (
    <div className="modal-backdrop" role="presentation">
      <div
        className="modal-dialog"
        role="dialog"
        aria-modal="true"
        aria-labelledby="stop-project-title"
      >
        <div className="modal-head">
          <h2 id="stop-project-title" className="modal-title">
            Halt Project — {stopTarget.title}
          </h2>
          <button
            type="button"
            className="btn btn-sm btn-ghost"
            onClick={closeStopProjectModal}
          >
            Close
          </button>
        </div>
        <div className="modal-body">
          <div className="halt-warning-box" role="note">
            <div className="halt-warning-title">
              What happens if you confirm
            </div>
            <ul className="halt-warning-list">
              <li>
                <strong>Cancels all active runs</strong> currently executing
                under <strong>{stopTarget.title}</strong>.
              </li>
              <li>
                <strong>Blocks new runs</strong> from starting on any ticket
                in this project.
              </li>
              <li>
                <strong>Cancelled runs stay stopped:</strong> you can click{" "}
                <strong>Resume Project</strong> later to allow new runs to
                start.
              </li>
            </ul>
          </div>
          <div className="form-field">
            <label htmlFor="stop-project-reason">Reason</label>
            <input
              id="stop-project-reason"
              className="field-input inbox-field-control"
              value={stopReason}
              onChange={(e) => setStopReason(e.target.value)}
              placeholder="e.g. Halting release window for audit"
            />
          </div>
          {stopError ? (
            <div className="form-error" role="alert">
              {stopError}
            </div>
          ) : null}
        </div>
        <div className="modal-footer">
          <button
            type="button"
            className="inbox-btn"
            onClick={closeStopProjectModal}
          >
            Cancel
          </button>
          <button
            type="button"
            className="inbox-btn proj-btn-danger"
            disabled={isHalting}
            onClick={() => confirmStopProject(stopTarget)}
          >
            {isHalting ? "Halting..." : "Confirm Halt Project"}
          </button>
        </div>
      </div>
    </div>
  );
}
