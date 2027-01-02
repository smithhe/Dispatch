import { useNavigate } from "@tanstack/react-router";
import type { ActionSuccess } from "./useDecisionDrafts";

export function InboxActionBanner({
  actionSuccess,
  onDismiss,
}: {
  actionSuccess: ActionSuccess;
  onDismiss: () => void;
}) {
  const navigate = useNavigate();

  return (
    <div
      className={
        actionSuccess.roomDeliveryFailed ? "error-banner" : "success-banner"
      }
      role="status"
    >
      <span>{actionSuccess.message}</span>
      <span className="inbox-banner-actions">
        {actionSuccess.roomId ? (
          <button
            type="button"
            className="decision-link"
            onClick={() =>
              void navigate({
                to: "/comms",
                search: { room: actionSuccess.roomId },
              })
            }
          >
            Open room
          </button>
        ) : null}
        <button
          type="button"
          className="inbox-banner-dismiss"
          aria-label="Dismiss notification"
          onClick={onDismiss}
        >
          ×
        </button>
      </span>
    </div>
  );
}
