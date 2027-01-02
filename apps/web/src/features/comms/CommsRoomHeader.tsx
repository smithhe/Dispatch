import type { useNavigate } from "@tanstack/react-router";
import { ActionIcon } from "../../components/ActionIcon";
import type { CommsRoomSummary, OwnerAgentDetail } from "../../types";
import { approvalElementId } from "./roomApprovals";
import {
  CONTINUE_TURN_INCREMENT,
  formatRoomKindLabel,
  formatRoomStatusLabel,
  roomStatusPillClass,
} from "./roomPresentation";
import { TURN_NOTICES, type NoticeTurnStatus } from "./turnStatus";
import type { CloseConfirmState } from "./useCloseConfirm";
import type { InviteAgentState } from "./useInviteAgent";
import type { RoomActions } from "./useRoomActions";
import type { RoomTranscript } from "./useRoomTranscript";
import type { TranscriptScroll } from "./useTranscriptScroll";

export function CommsRoomHeader({
  activeRoom,
  isTurnLimitPaused,
  transcript,
  jumpToNotice,
  actions,
  closeConfirm,
  inviteState,
  invitableAgents,
  navigate,
}: {
  activeRoom: CommsRoomSummary;
  isTurnLimitPaused: boolean;
  transcript: RoomTranscript;
  jumpToNotice: TranscriptScroll["jumpToNotice"];
  actions: RoomActions;
  closeConfirm: CloseConfirmState;
  inviteState: InviteAgentState;
  invitableAgents: readonly OwnerAgentDetail[];
  navigate: ReturnType<typeof useNavigate>;
}) {
  const { pendingQuestionIds, pendingApprovalCards, noticeTurnIds } = transcript;
  const { pauseMutation, continueMutation, closeMutation, isBusyAction } =
    actions;
  const { setCloseConfirmRoomId } = closeConfirm;
  const { setInviteAgentId, setInviteError, setInviteOpen } = inviteState;

  return (
    <header className="comms-room-header">
      <div className="comms-room-header-copy">
        <div className="comms-room-title-row">
          <h1 className="comms-room-title">{activeRoom.title}</h1>
          <span className="pill comms-kind-pill">
            {formatRoomKindLabel(activeRoom.kind)}
          </span>
          <span className={roomStatusPillClass(activeRoom.status)}>
            {formatRoomStatusLabel(activeRoom.status)}
          </span>
          <span
            className={`pill comms-turn-budget-pill${
              isTurnLimitPaused ? " is-limit-hit" : ""
            }`}
          >
            Turn {activeRoom.turn_count} / {activeRoom.turn_limit}
          </span>
          {isTurnLimitPaused ? (
            <span className="pill comms-limit-hit-pill">
              Limit Hit
            </span>
          ) : null}
          {pendingQuestionIds.length > 0 &&
          activeRoom.status !== "needs_owner_input" ? (
            <button
              type="button"
              className="pill pill-blocked comms-turn-notice-pill"
              aria-label={`Jump to unanswered question (${pendingQuestionIds.length} pending)`}
              onClick={() =>
                jumpToNotice("question", pendingQuestionIds)
              }
            >
              {pendingQuestionIds.length === 1
                ? "1 Question Pending"
                : `${pendingQuestionIds.length} Questions Pending`}
            </button>
          ) : null}
          {pendingApprovalCards.length > 0 ? (
            <button
              type="button"
              className="pill pill-blocked comms-turn-notice-pill"
              title={`Jump to pending approval (${pendingApprovalCards.length} pending)`}
              aria-label={`Jump to pending approval (${pendingApprovalCards.length} pending)`}
              onClick={() =>
                jumpToNotice(
                  "approval",
                  pendingApprovalCards.map(approvalElementId),
                )
              }
            >
              {pendingApprovalCards.length === 1
                ? "1 Approval Pending"
                : `${pendingApprovalCards.length} Approvals Pending`}
            </button>
          ) : null}
          {(Object.keys(TURN_NOTICES) as NoticeTurnStatus[]).map(
            (status) => {
              const ids = noticeTurnIds[status];
              if (ids.length === 0) return null;
              const jumpLabel = `Jump to ${status} turn (${ids.length} ${status})`;
              return (
                <button
                  key={status}
                  type="button"
                  className={`${TURN_NOTICES[status].pillClass} comms-turn-notice-pill is-${status}`}
                  title={jumpLabel}
                  aria-label={jumpLabel}
                  onClick={() => jumpToNotice(status, ids)}
                >
                  {status === "failed"
                    ? `${ids.length} ${ids.length === 1 ? "Error" : "Errors"}`
                    : `${ids.length} ${TURN_NOTICES[status].label}`}
                </button>
              );
            },
          )}
        </div>
        {activeRoom.topic ? (
          <p
            className="comms-room-topic"
            title={activeRoom.topic}
            role="group"
            aria-label="Room topic"
            tabIndex={0}
          >
            {activeRoom.topic}
          </p>
        ) : null}
      </div>

      <div className="header-actions">
        {activeRoom.parent_chat_session_id ? (
          <button
            type="button"
            className="header-action"
            onClick={() =>
              void navigate({
                to: "/chat",
                search: { session: activeRoom.parent_chat_session_id },
              })
            }
          >
            <ActionIcon name="back" />
            Back to Chat
          </button>
        ) : null}
        {activeRoom.status === "active" ? (
          <button
            type="button"
            className="header-action"
            disabled={isBusyAction}
            onClick={() => pauseMutation.mutate(activeRoom.id)}
          >
            <ActionIcon name="pause" />
            Pause
          </button>
        ) : null}
        {activeRoom.status === "paused" ||
        activeRoom.status === "needs_owner_input" ? (
          <button
            type="button"
            className="header-action is-primary"
            disabled={isBusyAction}
            onClick={() => continueMutation.mutate(activeRoom.id)}
          >
            <ActionIcon name="play" />
            {isTurnLimitPaused
              ? `Continue (+${CONTINUE_TURN_INCREMENT} turns)`
              : "Resume"}
          </button>
        ) : null}
        {activeRoom.status !== "closed" ? (
          <>
            <button
              type="button"
              className="header-action is-accent"
              disabled={invitableAgents.length === 0}
              onClick={() => {
                setInviteAgentId(invitableAgents[0]?.id ?? "");
                setInviteError(null);
                setInviteOpen(true);
              }}
            >
              <ActionIcon name="plus" />
              Invite Agent
            </button>
            <button
              type="button"
              className="header-action is-danger"
              disabled={isBusyAction}
              onClick={() => {
                setCloseConfirmRoomId(null);
                closeMutation.mutate(activeRoom.id);
              }}
            >
              <ActionIcon name="close" />
              Close Room
            </button>
          </>
        ) : null}
      </div>
    </header>
  );
}
