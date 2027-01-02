import { useNavigate } from "@tanstack/react-router";
import { ApiError } from "../api/client";
import { ConversationBackBar } from "../components/ChatWorkspace";
import { ErrorBanner, StaleDataBanner } from "../components/ErrorBanner";
import { CloseRoomConfirm } from "../features/comms/CloseRoomConfirm";
import { CommsParticipantStrip } from "../features/comms/CommsParticipantStrip";
import { CommsPauseBanner } from "../features/comms/CommsPauseBanner";
import { CommsRoomComposer } from "../features/comms/CommsRoomComposer";
import { CommsRoomHeader } from "../features/comms/CommsRoomHeader";
import { CommsRoomSidebar } from "../features/comms/CommsRoomSidebar";
import { CommsTranscript } from "../features/comms/CommsTranscript";
import { InviteAgentModal } from "../features/comms/InviteAgentModal";
import { NewRoomModal } from "../features/comms/NewRoomModal";
import {
  createRoomComposerHandlers,
} from "../features/comms/roomComposerHandlers";
import { isRoomTurnLimitHit } from "../features/comms/roomPresentation";
import { useActiveLiveTurns } from "../features/comms/useActiveLiveTurns";
import {
  useCloseConfirm,
  useCloseConfirmState,
} from "../features/comms/useCloseConfirm";
import { useCommsAgents } from "../features/comms/useCommsAgents";
import { useCommsLiveStream } from "../features/comms/useCommsLiveStream";
import { useCommsRoomList } from "../features/comms/useCommsRoomList";
import { useCommsRoomsQuery } from "../features/comms/useCommsRoomsQuery";
import { useComposerDraft } from "../features/comms/useComposerDraft";
import {
  useInviteAgentMutation,
  useInviteAgentState,
} from "../features/comms/useInviteAgent";
import { useLiveRoomState } from "../features/comms/useLiveRoomState";
import { useMentionPalette } from "../features/comms/useMentionPalette";
import { useNewRoomModal } from "../features/comms/useNewRoomModal";
import {
  ROOM_ACTION_ERROR_TITLES,
  useRoomActions,
} from "../features/comms/useRoomActions";
import { useRoomApprovals } from "../features/comms/useRoomApprovals";
import { useRoomComposerState } from "../features/comms/useRoomComposerState";
import { useRoomDetail } from "../features/comms/useRoomDetail";
import { useRoomParticipants } from "../features/comms/useRoomParticipants";
import { useRoomSelection } from "../features/comms/useRoomSelection";
import { useRoomTranscript } from "../features/comms/useRoomTranscript";
import {
  useSlashPalette,
  useSlashPaletteOutsidePress,
} from "../features/comms/useSlashPalette";
import { useSpeakerClass } from "../features/comms/useSpeakerClass";
import {
  useTranscriptScroll,
  useTranscriptScrollRefs,
} from "../features/comms/useTranscriptScroll";
import type {
  AgentCommsSearchParams,
  CommsRoomBucket,
} from "../features/comms/commsSearch";
import { useAgentQuestionActions } from "../lib/agentQuestions";

export type { AgentCommsSearchParams, CommsRoomBucket };

export function AgentCommsView({
  initialSearch = {},
}: {
  initialSearch?: AgentCommsSearchParams;
}) {
  const navigate = useNavigate();

  const selection = useRoomSelection({ initialSearch, navigate });
  const live = useLiveRoomState();
  const roomsQuery = useCommsRoomsQuery(live.setLiveRoomSnapshots);
  const {
    orgId,
    skillsQuery,
    activeOrgAgents,
    agentsById,
    knownMentionAgents,
    sharedAgentNames,
  } = useCommsAgents(roomsQuery);
  const roomList = useCommsRoomList({
    roomsQuery,
    liveRoomSnapshots: live.liveRoomSnapshots,
    searchQuery: selection.searchQuery,
    bucket: selection.bucket,
    selectedRoomId: selection.selectedRoomId,
    setSelectedRoomId: selection.setSelectedRoomId,
  });
  const { effectiveRoomId, selectedRoomIdRef } = roomList;

  const approvals = useRoomApprovals(orgId);
  const composer = useRoomComposerState({
    selectedRoomId: selection.selectedRoomId,
    setSelectedRoomId: selection.setSelectedRoomId,
    selectedRoomIdRef,
  });
  const closeConfirm = useCloseConfirmState();
  const inviteState = useInviteAgentState();
  const scrollRefs = useTranscriptScrollRefs();

  const detailQuery = useRoomDetail({
    effectiveRoomId,
    orgId,
    live,
    approvals,
    composer,
    closeConfirm,
    inviteState,
    scrollRefs,
  });
  useCommsLiveStream({ orgId, live, closeConfirm, selectedRoomIdRef });

  const newRoom = useNewRoomModal({
    orgId,
    agentsById,
    knownMentionAgents,
    selection,
    pendingFocusRoomRef: composer.pendingFocusRoomRef,
  });
  const actions = useRoomActions({
    orgId,
    clearRoomDraft: composer.clearRoomDraft,
  });
  const inviteMutation = useInviteAgentMutation({ orgId, inviteState });

  const detail = detailQuery.data ?? null;
  const activeRoom = detail?.room ?? null;
  const {
    participants,
    participantsById,
    activeParticipants,
    knownRoomMentionAgents,
    invitableAgents,
  } = useRoomParticipants({ detail, activeOrgAgents, knownMentionAgents });
  const { endedTurnIds, activeLiveTurns } = useActiveLiveTurns({
    detail,
    effectiveRoomId,
    terminalTurnIdsByRoom: live.terminalTurnIdsByRoom,
    liveTurnEventsByRoom: live.liveTurnEventsByRoom,
  });
  const transcript = useRoomTranscript({
    detail,
    effectiveRoomId,
    endedTurnIds,
    activeLiveTurns,
    liveApprovalEventsByRoom: live.liveApprovalEventsByRoom,
    localApprovalOutcomes: approvals.localApprovalOutcomes,
  });
  const questionActions = useAgentQuestionActions(orgId);
  const linkedQuestionId =
    effectiveRoomId === initialSearch.room ? initialSearch.question : undefined;
  const scroll = useTranscriptScroll({
    scrollRefs,
    loadedRoomId: transcript.loadedRoomId,
    detail,
    activeLiveTurns,
    approvalCards: transcript.approvalCards,
    questions: transcript.questions,
    linkedQuestionId,
  });
  const speakerClass = useSpeakerClass(detail, activeLiveTurns);

  const activeActionError = activeRoom
    ? (actions.actionErrorByRoom[activeRoom.id] ?? null)
    : null;
  const isTurnLimitPaused = Boolean(activeRoom && isRoomTurnLimitHit(activeRoom));

  const draft = useComposerDraft({
    composer,
    activeRoom,
    postMessageMutation: actions.postMessageMutation,
  });
  const slash = useSlashPalette({ composer, draft, skillsQuery });
  const mention = useMentionPalette({
    composer,
    draft,
    activeRoom,
    activeParticipants,
    knownRoomMentionAgents,
    slashPaletteOpen: slash.slashPaletteOpen,
  });
  useSlashPaletteOutsidePress({
    composer,
    activeDraft: draft.activeDraft,
    slashPaletteOpen: slash.slashPaletteOpen,
  });
  const { isConfirmingClose, dismissCloseConfirm } = useCloseConfirm({
    closeConfirm,
    activeRoom,
    composerRef: composer.composerRef,
    newRoomOpen: newRoom.newRoomOpen,
    inviteOpen: inviteState.inviteOpen,
    mentionPaletteOpen: mention.mentionPaletteOpen,
    slashPaletteOpen: slash.slashPaletteOpen,
  });
  const composerHandlers = createRoomComposerHandlers({
    detail,
    effectiveRoomId,
    activeParticipants,
    knownRoomMentionAgents,
    composer,
    draft,
    slash,
    mention,
    actions,
    closeConfirm,
    scrollTranscriptToBottom: scroll.scrollTranscriptToBottom,
  });

  return (
    <div className="chat-hub-page comms-page">
      <div
        className="chat-hub-shell comms-shell"
        ref={selection.shellRef}
        data-pane={selection.pane}
      >
        <CommsRoomSidebar
          selection={selection}
          roomsQuery={roomsQuery}
          roomList={roomList}
          live={live}
          endedTurnIds={endedTurnIds}
          canCreateRoom={activeOrgAgents.length > 0}
          onNewRoom={newRoom.openNewRoomModal}
        />

        {/* Right Pane: Live Multi-Agent Room */}
        <section
          className="chat-hub-main comms-room-pane"
          aria-label="Agent communication room"
        >
          <ConversationBackBar
            section="rooms"
            onBack={selection.handleBackToRooms}
          />
          {!effectiveRoomId ? (
            <div className="comms-empty-stage">
              <h2>Agent Rooms</h2>
              <p>
                Structured multi-agent rooms for cross-team and intra-team
                coordination. Select a room or start a new one.
              </p>
              <button
                type="button"
                className="header-action is-primary"
                disabled={activeOrgAgents.length === 0}
                onClick={newRoom.openNewRoomModal}
              >
                + New Room
              </button>
            </div>
          ) : detailQuery.isLoading && !detail ? (
            <div className="comms-empty-stage">
              <p>Loading room transcript...</p>
            </div>
          ) : detailQuery.isError && !detail ? (
            <div className="comms-empty-stage" role="alert">
              <p>
                {detailQuery.error instanceof ApiError
                  ? detailQuery.error.message
                  : "Unable to load communication room."}
              </p>
              <button
                type="button"
                className="btn btn-sm"
                onClick={() => void detailQuery.refetch()}
              >
                Retry
              </button>
            </div>
          ) : activeRoom && detail ? (
            <div className="comms-room-surface">
              <CommsRoomHeader
                activeRoom={activeRoom}
                isTurnLimitPaused={isTurnLimitPaused}
                transcript={transcript}
                jumpToNotice={scroll.jumpToNotice}
                actions={actions}
                closeConfirm={closeConfirm}
                inviteState={inviteState}
                invitableAgents={invitableAgents}
                navigate={navigate}
              />

              {/* Only this region gives up height, so the composer below is never clipped */}
              <div className="comms-room-body">
                <CommsParticipantStrip
                  participants={participants}
                  speakerClass={speakerClass}
                />
                <CommsTranscript
                  roomId={effectiveRoomId}
                  transcript={transcript}
                  scroll={scroll}
                  activeLiveTurns={activeLiveTurns}
                  approvals={approvals}
                  participantsById={participantsById}
                  agentsById={agentsById}
                  speakerClass={speakerClass}
                  questionActions={questionActions}
                  linkedQuestionId={linkedQuestionId}
                />
              </div>

              {/* Pinned as one block, so the composer can never cover the banner's buttons */}
              <div className="comms-bottom-dock">
                <StaleDataBanner
                  query={detailQuery}
                  message="Unable to refresh this room"
                  className="comms-action-error"
                  roomId={activeRoom.id}
                />
                {activeActionError ? (
                  <ErrorBanner
                    className="comms-action-error"
                    details={{
                      title: ROOM_ACTION_ERROR_TITLES[activeActionError.kind],
                      message: activeActionError.message,
                      roomId: activeRoom.id,
                      timestamp: activeActionError.at,
                    }}
                    retryDisabled={actions.isBusyAction}
                    onRetry={activeActionError.retry}
                    onDismiss={() => actions.clearRoomActionError(activeRoom.id)}
                  />
                ) : null}
                {activeRoom.status === "paused" ||
                activeRoom.status === "needs_owner_input" ? (
                  <CommsPauseBanner
                    activeRoom={activeRoom}
                    isTurnLimitPaused={isTurnLimitPaused}
                    pendingQuestionIds={transcript.pendingQuestionIds}
                    jumpToNotice={scroll.jumpToNotice}
                    actions={actions}
                    navigate={navigate}
                  />
                ) : null}

                {isConfirmingClose ? (
                  <CloseRoomConfirm
                    roomId={activeRoom.id}
                    closeConfirm={closeConfirm}
                    dismissCloseConfirm={dismissCloseConfirm}
                    actions={actions}
                  />
                ) : null}

                {activeRoom.status !== "closed" ? (
                  <CommsRoomComposer
                    activeRoom={activeRoom}
                    activeParticipants={activeParticipants}
                    knownRoomMentionAgents={knownRoomMentionAgents}
                    composer={composer}
                    draft={draft}
                    slash={slash}
                    mention={mention}
                    handlers={composerHandlers}
                    isBusyAction={actions.isBusyAction}
                  />
                ) : (
                  <div className="comms-closed-footer-note">
                    This room is closed. Transcript is read-only.
                  </div>
                )}
              </div>
            </div>
          ) : null}
        </section>
      </div>

      {newRoom.newRoomOpen ? (
        <NewRoomModal
          newRoom={newRoom}
          activeOrgAgents={activeOrgAgents}
          sharedAgentNames={sharedAgentNames}
        />
      ) : null}

      {inviteState.inviteOpen && activeRoom ? (
        <InviteAgentModal
          roomId={activeRoom.id}
          inviteState={inviteState}
          inviteMutation={inviteMutation}
          invitableAgents={invitableAgents}
          sharedAgentNames={sharedAgentNames}
        />
      ) : null}
    </div>
  );
}
