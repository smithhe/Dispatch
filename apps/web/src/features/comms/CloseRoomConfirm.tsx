import type { CloseConfirmState } from "./useCloseConfirm";
import type { RoomActions } from "./useRoomActions";

/** Asks in place whether `/close` was meant, as closing a room cannot be undone. */
export function CloseRoomConfirm({
  roomId,
  closeConfirm,
  dismissCloseConfirm,
  actions,
}: {
  roomId: string;
  closeConfirm: CloseConfirmState;
  dismissCloseConfirm: () => void;
  actions: RoomActions;
}) {
  const { closeConfirmId, keepOpenBtnRef, setCloseConfirmRoomId } = closeConfirm;
  const { closeMutation, isBusyAction } = actions;
  return (
    <div
      className="chat-rollback-confirm"
      role="alertdialog"
      aria-labelledby={`${closeConfirmId}-title`}
      aria-describedby={`${closeConfirmId}-text`}
      onKeyDown={(event) => {
        if (event.key !== "Escape") return;
        event.preventDefault();
        event.stopPropagation();
        dismissCloseConfirm();
      }}
    >
      <div className="chat-rollback-copy">
        <strong id={`${closeConfirmId}-title`}>
          Close this room permanently?
        </strong>
        <span id={`${closeConfirmId}-text`}>
          Its agents stop, and it takes no more messages. The
          transcript stays readable.
        </span>
      </div>
      <div className="chat-rollback-actions">
        <button
          ref={keepOpenBtnRef}
          type="button"
          className="btn btn-sm btn-ghost"
          onClick={dismissCloseConfirm}
        >
          Keep Open
        </button>
        <button
          type="button"
          className="inbox-btn inbox-btn-warning roster-btn-sm"
          disabled={isBusyAction}
          onClick={() => {
            // The composer goes with the room, so it does not get the focus.
            setCloseConfirmRoomId(null);
            closeMutation.mutate(roomId);
          }}
        >
          Close Permanently
        </button>
      </div>
    </div>
  );
}
