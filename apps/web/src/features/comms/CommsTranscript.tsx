import { InlineQuestionCard } from "../../components/InlineQuestionCard";
import type { AgentQuestionActions } from "../../lib/agentQuestions";
import { MAX_MENTIONS } from "../../lib/mentions";
import type { CommsParticipantItem, OwnerAgentDetail } from "../../types";
import { CommsApprovalCard } from "./CommsApprovalCard";
import { CommsLiveTurnCard } from "./CommsLiveTurnCard";
import { CommsMessageCard } from "./CommsMessageCard";
import { CommsRecoveredFailures } from "./CommsRecoveredFailures";
import { CommsTurnNotice } from "./CommsTurnNotice";
import type { LiveCommsTurnOverlay } from "./liveTurnOverlay";
import type { CommsApprovalCardState } from "./roomApprovals";
import type { RoomApprovals } from "./useRoomApprovals";
import type { RoomTranscript } from "./useRoomTranscript";
import type { SpeakerClass } from "./useSpeakerClass";
import type { TranscriptScroll } from "./useTranscriptScroll";

/** Live Multi-Agent Transcript */
export function CommsTranscript({
  roomId,
  transcript,
  scroll,
  activeLiveTurns,
  approvals,
  participantsById,
  agentsById,
  speakerClass,
  questionActions,
  linkedQuestionId,
}: {
  roomId: string;
  transcript: RoomTranscript;
  scroll: TranscriptScroll;
  activeLiveTurns: LiveCommsTurnOverlay[];
  approvals: RoomApprovals;
  participantsById: ReadonlyMap<string, CommsParticipantItem>;
  agentsById: ReadonlyMap<string, OwnerAgentDetail>;
  speakerClass: SpeakerClass;
  questionActions: AgentQuestionActions;
  linkedQuestionId: string | undefined;
}) {
  const {
    roomTurnsById,
    approvalCards,
    failedToolsByTurnId,
    turnIdByMessageId,
    transcriptTimeline,
    queuedTurns,
  } = transcript;
  const {
    transcriptRef,
    transcriptContentRef,
    handleTranscriptScroll,
    endNoticeJump,
    handleTranscriptKeyDown,
  } = scroll;
  const {
    approvalErrors,
    setApprovalErrors,
    resolvingApprovalIds,
    handleResolveApproval,
    handleRefreshApproval,
  } = approvals;

  function renderApprovalCard(card: CommsApprovalCardState) {
    const agentName =
      (card.targetAgentId
        ? (participantsById.get(card.targetAgentId)?.agent_name ??
          agentsById.get(card.targetAgentId)?.name)
        : undefined) ??
      (card.turnId
        ? roomTurnsById.get(card.turnId)?.target_agent_name
        : undefined) ??
      "Agent";
    return (
      <CommsApprovalCard
        key={`approval-${card.key}`}
        card={card}
        roomId={roomId}
        agentName={agentName}
        speakerClassName={speakerClass(card.targetAgentId)}
        resolving={resolvingApprovalIds.has(card.key)}
        error={approvalErrors[card.key]}
        onApprove={(cardId) =>
          void handleResolveApproval(roomId, cardId, true)
        }
        onReject={(cardId, note) =>
          void handleResolveApproval(roomId, cardId, false, note)
        }
        onRefresh={(cardId) =>
          void handleRefreshApproval(roomId, cardId)
        }
        onDismissError={(cardId) =>
          setApprovalErrors(({ [cardId]: _dismissed, ...rest }) => rest)
        }
      />
    );
  }

  return (
    <div
      ref={transcriptRef}
      className="comms-transcript"
      role="log"
      aria-live="polite"
      aria-label="Multi-agent transcript"
      onScroll={handleTranscriptScroll}
      onWheel={endNoticeJump}
      onPointerDown={endNoticeJump}
      onTouchStart={endNoticeJump}
      onKeyDown={handleTranscriptKeyDown}
    >
      <div
        ref={transcriptContentRef}
        className="comms-transcript-inner"
      >
        {transcriptTimeline.length === 0 &&
        activeLiveTurns.length === 0 ? (
          <div className="comms-transcript-empty">
            No messages yet. Post a message below and @mention up to{" "}
            {MAX_MENTIONS} participants to kick off the conversation.
          </div>
        ) : (
          transcriptTimeline.map((entry) => {
            if (entry.kind === "approval") {
              return renderApprovalCard(entry.card);
            }
            if (entry.kind === "question") {
              const { question } = entry;
              return (
                <InlineQuestionCard
                  key={`question-${question.id}`}
                  question={question}
                  className={speakerClass(
                    question.asked_by_agent_id,
                  ).trim()}
                  highlighted={question.id === linkedQuestionId}
                  onAnswer={questionActions.answer}
                  onDismiss={questionActions.dismiss}
                />
              );
            }

            if (entry.kind === "tool_failures") {
              const { failures } = entry;
              return (
                <CommsRecoveredFailures
                  key={`tools-${failures.turn.id}`}
                  failures={failures}
                  participantsById={participantsById}
                  speakerClass={speakerClass}
                />
              );
            }

            if (entry.kind === "notice") {
              const { turn } = entry;
              return (
                <CommsTurnNotice
                  key={`turn-${turn.id}`}
                  turn={turn}
                  participantsById={participantsById}
                  failedToolsByTurnId={failedToolsByTurnId}
                  speakerClass={speakerClass}
                />
              );
            }

            const msg = entry.message;
            return (
              <CommsMessageCard
                key={msg.id}
                msg={msg}
                participantsById={participantsById}
                agentsById={agentsById}
                turnIdByMessageId={turnIdByMessageId}
                speakerClass={speakerClass}
              />
            );
          })
        )}

        {/* Live Streaming Turns, and ended ones until the room shows how they ended */}
        {activeLiveTurns.map((turn) => (
          <CommsLiveTurnCard
            key={`live-${turn.turnId}`}
            turn={turn}
            participantsById={participantsById}
            approvalCards={approvalCards}
            speakerClass={speakerClass}
            renderApprovalCard={renderApprovalCard}
          />
        ))}

        {queuedTurns.length > 0 ? (
          <div
            className="comms-queued-strip"
            aria-label="Queued agent turns"
          >
            <span>Queued next:</span>
            {queuedTurns.map((t) => (
              <span key={t.id} className="comms-mention-pill">
                @{t.target_agent_name}
              </span>
            ))}
          </div>
        ) : null}
      </div>
    </div>
  );
}
