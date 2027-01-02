import type { useNavigate } from "@tanstack/react-router";
import type { CommsRoomSummary } from "../../types";
import { CONTINUE_TURN_INCREMENT } from "./roomPresentation";
import type { RoomActions } from "./useRoomActions";
import type { TranscriptScroll } from "./useTranscriptScroll";

/** Pause / Escalation Banner — docked directly below transcript and above composer */
export function CommsPauseBanner({
  activeRoom,
  isTurnLimitPaused,
  pendingQuestionIds,
  jumpToNotice,
  actions,
  navigate,
}: {
  activeRoom: CommsRoomSummary;
  isTurnLimitPaused: boolean;
  pendingQuestionIds: string[];
  jumpToNotice: TranscriptScroll["jumpToNotice"];
  actions: RoomActions;
  navigate: ReturnType<typeof useNavigate>;
}) {
  const { continueMutation, isBusyAction } = actions;
  return (
    <div
      className={`comms-pause-banner${
        activeRoom.status === "needs_owner_input"
          ? " is-needs-input"
          : isTurnLimitPaused
            ? " is-limit-hit"
            : ""
      }`}
      role="status"
      aria-label="Room attention banner"
    >
      <div className="comms-pause-banner-copy">
        <div className="comms-pause-banner-title-row">
          <strong>
            {activeRoom.status === "needs_owner_input"
              ? "Owner input requested"
              : isTurnLimitPaused
                ? "Auto-paused at turn limit"
                : "Room paused"}
          </strong>
          {activeRoom.status === "needs_owner_input" ? (
            <span className="comms-pause-banner-hint">
              Posting below also resumes this room.
            </span>
          ) : null}
        </div>
        <p role="group" aria-label="Pause reason" tabIndex={0}>
          {activeRoom.pause_reason ??
            (activeRoom.status === "needs_owner_input"
              ? "An agent escalated this discussion for your input."
              : "Automated agent turns are currently paused.")}
        </p>
      </div>
      <div className="comms-pause-banner-actions">
        {pendingQuestionIds.length > 0 ? (
          <button
            type="button"
            className="header-action is-accent"
            onClick={() =>
              jumpToNotice("question", pendingQuestionIds)
            }
          >
            Answer question
          </button>
        ) : activeRoom.escalation_card_id ? (
          <button
            type="button"
            className="header-action is-accent"
            onClick={() =>
              void navigate({
                to: "/inbox",
                search: { card: activeRoom.escalation_card_id },
              })
            }
          >
            View Decision Card
          </button>
        ) : null}
        <button
          type="button"
          className="header-action"
          disabled={isBusyAction}
          onClick={() => continueMutation.mutate(activeRoom.id)}
        >
          {isTurnLimitPaused
          ? `Continue (+${CONTINUE_TURN_INCREMENT} turns)`
          : "Resume"}
        </button>
      </div>
    </div>
  );
}
