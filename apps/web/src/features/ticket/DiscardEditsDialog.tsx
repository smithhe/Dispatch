import { ModalLayer } from "../../components/ModalLayer";

export function DiscardEditsDialog({
  displayKey,
  keepEditing,
  discardEdits,
}: {
  displayKey: string;
  keepEditing: () => void;
  discardEdits: () => void;
}) {
  return (
    <ModalLayer
      labelledBy="discard-edits-title"
      describedBy="discard-edits-description"
      onDismiss={keepEditing}
    >
      <div className="modal-dialog">
        <div className="modal-head">
          <h2 id="discard-edits-title" className="modal-title">
            Discard unsaved changes?
          </h2>
        </div>
        <div className="modal-body">
          <p id="discard-edits-description" className="view-subtitle">
            Your edits to {displayKey} have not been saved.
          </p>
        </div>
        <div className="modal-footer">
          <button type="button" className="btn" onClick={keepEditing}>
            Keep Editing
          </button>
          <button
            type="button"
            className="btn btn-danger"
            onClick={discardEdits}
          >
            Discard
          </button>
        </div>
      </div>
    </ModalLayer>
  );
}
