import type { ComponentProps, RefObject } from "react";
import type { UseQueryResult } from "@tanstack/react-query";
import { ApiError } from "../../../api/client";
import { CopyErrorButton } from "../../../components/CopyErrorButton";
import { InlineQuestionCard } from "../../../components/InlineQuestionCard";
import { SafeMarkdown } from "../../../components/SafeMarkdown";
import {
  isRoomBridgeMessage,
  isTerminalTurnStatus,
  type ChatApprovalCardState,
  type ChatToolCallCardState,
  type ChatTranscriptEntry,
  type DerivedChatRuntimeState,
} from "../../../lib/chatRuntime";
import type { ReportedError } from "../../../lib/errorFormatting";
import { formatRelativeTime } from "../../../lib/format";
import { formatModelDisplayLabel } from "../../../lib/modelOptions";
import type {
  AgentChatSessionDetailResponse,
  AgentChatSessionSummary,
  AgentChatTurnItem,
} from "../../../types";
import {
  failedToolDetails,
  formatMessageStatusLabel,
  formatTurnStatusLabel,
  turnStatusPillClass,
  type TerminalBubble,
} from "./chatPanelModel";
import { ChatToolWorkGroup } from "./ChatToolCards";
import {
  ChatCheckpointBar,
  ChatTerminalBubble,
  InlineApprovalCard,
  RoomOutcomeCard,
} from "./ChatTranscriptCards";

export interface ChatTranscriptViewProps {
  activeSession: AgentChatSessionSummary;
  detailQuery: UseQueryResult<AgentChatSessionDetailResponse>;
  transcriptRef: RefObject<HTMLDivElement | null>;
  transcriptContentRef: RefObject<HTMLDivElement | null>;
  topHistorySentinelRef: RefObject<HTMLDivElement | null>;
  onTranscriptScroll: () => void;
  showJumpToBottom: boolean;
  onScrollToBottom: () => void;
  hasMoreMessages: boolean;
  loadingOlderMessages: boolean;
  olderLoadError: string | null;
  onLoadEarlierMessages: () => void;
  transcript: ChatTranscriptEntry[];
  turns: AgentChatTurnItem[];
  runtimeState: DerivedChatRuntimeState;
  activeTurn: DerivedChatRuntimeState["activeTurn"];
  activeStreamingText: string;
  isTurnBusy: boolean;
  isScopeArchived: boolean;
  isSessionArchived: boolean;
  isRollbackPendingForActive: boolean;
  linkedQuestionId: string | null;
  onAnswerQuestion: ComponentProps<typeof InlineQuestionCard>["onAnswer"];
  onDismissQuestion: ComponentProps<typeof InlineQuestionCard>["onDismiss"];
  onOpenCommsRoom?: (roomId: string) => void;
  turnByAgentMsgId: Map<string, AgentChatTurnItem>;
  turnCardAnchorByMsgId: {
    beforeAgent: Map<string, string[]>;
    afterOwner: Map<string, string[]>;
  };
  toolCallsByTurnId: Map<string, ChatToolCallCardState[]>;
  turnsById: Map<string, AgentChatTurnItem>;
  isTurnInVisibleWindow: (turnId: string | undefined) => boolean;
  isTurnAwaitingHistory: (turnId: string | undefined) => boolean;
  reconciledTerminalBubbles: TerminalBubble[];
  terminalBubblesByTurnId: Map<string, TerminalBubble>;
  effectiveApprovals: ChatApprovalCardState[];
  approvalsByTurnId: Map<string, ChatApprovalCardState[]>;
  expandedWorkGroups: Record<string, boolean>;
  onToggleWorkGroup: (groupKey: string) => void;
  resolvingCardIds: Set<string>;
  approvalErrors: Record<string, ReportedError>;
  onApproveCard: (cardId: string) => void;
  onRejectCard: (cardId: string, note: string) => void;
  onDismissApprovalError: (cardId: string) => void;
  activeDiffTurnId: string | null;
  onToggleDiff: (turnId: string) => void;
  onRequestRollback: (turnId: string) => void;
}

export function ChatTranscriptView({
  activeSession,
  detailQuery,
  transcriptRef,
  transcriptContentRef,
  topHistorySentinelRef,
  onTranscriptScroll,
  showJumpToBottom,
  onScrollToBottom,
  hasMoreMessages,
  loadingOlderMessages,
  olderLoadError,
  onLoadEarlierMessages,
  transcript,
  turns,
  runtimeState,
  activeTurn,
  activeStreamingText,
  isTurnBusy,
  isScopeArchived,
  isSessionArchived,
  isRollbackPendingForActive,
  linkedQuestionId,
  onAnswerQuestion,
  onDismissQuestion,
  onOpenCommsRoom,
  turnByAgentMsgId,
  turnCardAnchorByMsgId,
  toolCallsByTurnId,
  turnsById,
  isTurnInVisibleWindow,
  isTurnAwaitingHistory,
  reconciledTerminalBubbles,
  terminalBubblesByTurnId,
  effectiveApprovals,
  approvalsByTurnId,
  expandedWorkGroups,
  onToggleWorkGroup,
  resolvingCardIds,
  approvalErrors,
  onApproveCard,
  onRejectCard,
  onDismissApprovalError,
  activeDiffTurnId,
  onToggleDiff,
  onRequestRollback,
}: ChatTranscriptViewProps) {
  const renderedTerminalTurnIds = new Set<string>();
  const renderedCheckpointTurnIds = new Set<string>();
  const renderedToolCardKeys = new Set<string>();
  const renderedApprovalCardKeys = new Set<string>();

  const rollbackDisabled =
    isTurnBusy ||
    isScopeArchived ||
    isSessionArchived ||
    isRollbackPendingForActive;

  function renderToolWorkGroup(
    groupKey: string,
    tools: readonly ChatToolCallCardState[],
    turnId?: string,
  ) {
    if (tools.length === 0) return null;
    const turn = turnId ? turnsById.get(turnId) : undefined;
    const derivedStatus = turnId
      ? (runtimeState.turnStatuses.get(turnId) ?? turn?.status)
      : undefined;
    return (
      <ChatToolWorkGroup
        key={`work-group-${groupKey}`}
        groupKey={groupKey}
        tools={tools}
        turnId={turnId}
        turn={turn}
        derivedStatus={derivedStatus}
        activeTurnId={activeTurn?.id}
        sessionId={activeSession.id}
        isExpanded={Boolean(expandedWorkGroups[groupKey])}
        onToggleExpand={onToggleWorkGroup}
      />
    );
  }

  function renderTurnActivityCards(turnIds: readonly string[] | undefined) {
    if (!turnIds || turnIds.length === 0) return null;
    const toolGroups: {
      groupKey: string;
      turnId: string;
      tools: ChatToolCallCardState[];
    }[] = [];
    const approvals: ChatApprovalCardState[] = [];
    for (const tid of turnIds) {
      const turnTools: ChatToolCallCardState[] = [];
      for (const tc of toolCallsByTurnId.get(tid) ?? []) {
        if (!renderedToolCardKeys.has(tc.key)) {
          renderedToolCardKeys.add(tc.key);
          turnTools.push(tc);
        }
      }
      if (turnTools.length > 0) {
        toolGroups.push({ groupKey: tid, turnId: tid, tools: turnTools });
      }
      for (const ap of approvalsByTurnId.get(tid) ?? []) {
        if (!renderedApprovalCardKeys.has(ap.key)) {
          renderedApprovalCardKeys.add(ap.key);
          approvals.push(ap);
        }
      }
    }
    if (toolGroups.length === 0 && approvals.length === 0) return null;
    return (
      <>
        {toolGroups.map((group) =>
          renderToolWorkGroup(group.groupKey, group.tools, group.turnId),
        )}
        {approvals.map((approvalCard) => (
          <InlineApprovalCard
            key={approvalCard.key}
            card={approvalCard}
            resolving={
              approvalCard.decisionCardId !== undefined &&
              resolvingCardIds.has(approvalCard.decisionCardId)
            }
            error={
              approvalCard.decisionCardId
                ? approvalErrors[approvalCard.decisionCardId]
                : undefined
            }
            onApprove={onApproveCard}
            onReject={onRejectCard}
            sessionId={activeSession.id}
            onDismissError={onDismissApprovalError}
          />
        ))}
      </>
    );
  }

  function renderTerminalBubble(item: TerminalBubble) {
    renderedTerminalTurnIds.add(item.turnId);
    return (
      <ChatTerminalBubble
        key={`reconciled-${item.turnId}`}
        item={item}
        agentName={activeSession.agent_name}
        sessionId={activeSession.id}
        turnTools={toolCallsByTurnId.get(item.turnId)}
      />
    );
  }

  /** Tool work, approvals and the outcome of turns that have no saved agent message. */
  function renderUnansweredTurns(turnIds: readonly string[] | undefined) {
    return (
      <>
        {renderTurnActivityCards(turnIds)}
        {turnIds?.map((turnId) => {
          const item = terminalBubblesByTurnId.get(turnId);
          return item ? renderTerminalBubble(item) : null;
        })}
      </>
    );
  }

  return (
    <div className="agent-chat-transcript-wrap">
      <div
        ref={transcriptRef}
        className="agent-chat-transcript"
        role="log"
        aria-label={`Transcript for ${activeSession.title}`}
        onScroll={onTranscriptScroll}
      >
        <div ref={transcriptContentRef} className="agent-chat-transcript-inner">
          {detailQuery.isLoading && !detailQuery.data ? (
            <div className="agent-chat-empty-thread">Loading transcript...</div>
          ) : detailQuery.isError && !detailQuery.data ? (
            <div className="form-error" role="alert">
              {detailQuery.error instanceof ApiError
                ? detailQuery.error.message
                : "Unable to load chat transcript."}
            </div>
          ) : transcript.length === 0 &&
            reconciledTerminalBubbles.length === 0 &&
            runtimeState.commsRoomsOpened.length === 0 &&
            !runtimeState.toolCalls.some((c) =>
              isTurnInVisibleWindow(c.turnId),
            ) &&
            !effectiveApprovals.some(
              (c) =>
                c.status === "pending" || isTurnInVisibleWindow(c.turnId),
            ) &&
            !activeStreamingText ? (
            <div className="agent-chat-empty-thread">
              <strong>Start talking with {activeSession.agent_name}</strong>
              <span>
                Ask about architecture, current work, blockers, or planning
                decisions. Turns stream live and persist in this thread.
              </span>
            </div>
          ) : (
            <>
              {hasMoreMessages ? (
                <div
                  ref={topHistorySentinelRef}
                  className="chat-history-load-more"
                >
                  <button
                    type="button"
                    className="btn btn-sm btn-ghost chat-history-load-btn"
                    disabled={loadingOlderMessages}
                    onClick={onLoadEarlierMessages}
                  >
                    {loadingOlderMessages
                      ? "Loading earlier messages..."
                      : "Load earlier messages"}
                  </button>
                  {olderLoadError ? (
                    <span className="form-error" role="alert">
                      {olderLoadError}
                    </span>
                  ) : null}
                </div>
              ) : null}
              {transcript.map((entry) => {
                if (entry.kind === "question") {
                  const { question } = entry;
                  return (
                    <InlineQuestionCard
                      key={`question-${question.id}`}
                      question={question}
                      highlighted={question.id === linkedQuestionId}
                      onAnswer={onAnswerQuestion}
                      onDismiss={onDismissQuestion}
                    />
                  );
                }
                if (entry.kind === "room_closed") {
                  return (
                    <RoomOutcomeCard
                      key={`room-closed-${entry.room.roomId}`}
                      room={entry.room}
                      onOpenCommsRoom={onOpenCommsRoom}
                    />
                  );
                }
                const msg = entry.message;
                if (isRoomBridgeMessage(msg)) {
                  return (
                    <div
                      key={msg.id}
                      className="agent-chat-turn-unit is-owner-turn"
                    >
                      <details className="chat-bridge-note">
                        <summary>
                          Room outcome sent to {activeSession.agent_name}
                        </summary>
                        <SafeMarkdown content={msg.content} />
                      </details>
                      {renderUnansweredTurns(
                        turnCardAnchorByMsgId.afterOwner.get(msg.id),
                      )}
                    </div>
                  );
                }
                const statusLabel = formatMessageStatusLabel(msg.status);
                const isOwner = msg.role === "owner";
                const speaker = isOwner
                  ? "You"
                  : msg.role === "system"
                    ? "System"
                    : activeSession.agent_name;
                const isHonestDegraded =
                  msg.status === "unavailable" || msg.status === "error";
                const linkedTurn =
                  msg.role === "agent"
                    ? turnByAgentMsgId.get(msg.id)
                    : undefined;
                const linkedCheckpoint = linkedTurn
                  ? runtimeState.checkpointsByTurn.get(linkedTurn.id)
                  : undefined;
                if (linkedCheckpoint) {
                  renderedCheckpointTurnIds.add(linkedCheckpoint.turnId);
                }
                const beforeAgentTurnIds =
                  msg.role === "agent"
                    ? turnCardAnchorByMsgId.beforeAgent.get(msg.id)
                    : undefined;
                const afterOwnerTurnIds =
                  msg.role === "owner"
                    ? turnCardAnchorByMsgId.afterOwner.get(msg.id)
                    : undefined;
                return (
                  <div
                    key={msg.id}
                    className={`agent-chat-turn-unit ${isOwner ? "is-owner-turn" : "is-agent-turn"}`}
                  >
                    {renderTurnActivityCards(beforeAgentTurnIds)}
                    <article
                      aria-label={`${speaker} message`}
                      className={`agent-chat-bubble ${
                        isOwner
                          ? "is-owner"
                          : msg.role === "system"
                            ? "is-system"
                            : "is-agent"
                      }${isHonestDegraded ? ` is-${msg.status}` : ""}`}
                    >
                      <div className="agent-chat-bubble-head">
                        <strong>{speaker}</strong>
                        {statusLabel ? (
                          <span
                            className={`pill ${msg.status === "error" ? "pill-stopped" : "pill-blocked"}`}
                          >
                            {statusLabel}
                          </span>
                        ) : linkedTurn?.status === "interrupted" ? (
                          <span className={turnStatusPillClass("interrupted")}>
                            {formatTurnStatusLabel("interrupted")}
                          </span>
                        ) : null}
                        {isHonestDegraded ||
                        (linkedTurn &&
                          linkedTurn.status !== "completed" &&
                          isTerminalTurnStatus(linkedTurn.status)) ? (
                          <CopyErrorButton
                            details={{
                              title: `Turn ${
                                linkedTurn
                                  ? formatTurnStatusLabel(linkedTurn.status)
                                  : statusLabel
                              }`,
                              message:
                                linkedTurn?.error_summary ??
                                (isHonestDegraded ? msg.content : undefined),
                              failedTools: failedToolDetails(
                                linkedTurn &&
                                  toolCallsByTurnId.get(linkedTurn.id),
                              ),
                              agentName: activeSession.agent_name,
                              sessionId: activeSession.id,
                              turnId: linkedTurn?.id,
                              timestamp: msg.created_at,
                            }}
                          />
                        ) : null}
                        {msg.model ? (
                          <span className="ticket-id">
                            {formatModelDisplayLabel(msg.model)}
                          </span>
                        ) : null}
                        <span className="agent-chat-bubble-time">
                          {formatRelativeTime(msg.created_at)}
                        </span>
                      </div>
                      <div className="agent-chat-bubble-body">
                        <SafeMarkdown content={msg.content} />
                      </div>
                    </article>
                    {renderUnansweredTurns(afterOwnerTurnIds)}

                    {linkedCheckpoint && linkedTurn ? (
                      <ChatCheckpointBar
                        turnId={linkedTurn.id}
                        seqLabel={linkedTurn.turn_seq}
                        checkpointRef={linkedCheckpoint.checkpointRef}
                        isDiffOpen={activeDiffTurnId === linkedTurn.id}
                        rollbackDisabled={rollbackDisabled}
                        onToggleDiff={onToggleDiff}
                        onRequestRollback={onRequestRollback}
                      />
                    ) : null}
                  </div>
                );
              })}

              {/* Unattached / in-flight tool-call groups strictly scoped to the visible turn window */}
              {(() => {
                const unattachedByTurn = new Map<
                  string,
                  ChatToolCallCardState[]
                >();
                const unattachedOrder: string[] = [];
                for (const toolCard of runtimeState.toolCalls) {
                  if (
                    renderedToolCardKeys.has(toolCard.key) ||
                    !isTurnInVisibleWindow(toolCard.turnId) ||
                    isTurnAwaitingHistory(toolCard.turnId)
                  ) {
                    continue;
                  }
                  const tid = toolCard.turnId ?? "unattached";
                  if (!unattachedByTurn.has(tid)) {
                    unattachedOrder.push(tid);
                    unattachedByTurn.set(tid, []);
                  }
                  unattachedByTurn.get(tid)!.push(toolCard);
                }
                return unattachedOrder.map((tid) =>
                  renderToolWorkGroup(
                    `unattached:${tid}`,
                    unattachedByTurn.get(tid)!,
                    tid === "unattached" ? undefined : tid,
                  ),
                );
              })()}

              {effectiveApprovals
                .filter(
                  (approvalCard) =>
                    !renderedApprovalCardKeys.has(approvalCard.key) &&
                    (approvalCard.status === "pending" ||
                      isTurnInVisibleWindow(approvalCard.turnId)),
                )
                .map((approvalCard) => (
                  <InlineApprovalCard
                    key={approvalCard.key}
                    card={approvalCard}
                    resolving={
                      approvalCard.decisionCardId !== undefined &&
                      resolvingCardIds.has(approvalCard.decisionCardId)
                    }
                    error={
                      approvalCard.decisionCardId
                        ? approvalErrors[approvalCard.decisionCardId]
                        : undefined
                    }
                    onApprove={onApproveCard}
                    onReject={onRejectCard}
                    sessionId={activeSession.id}
                    onDismissError={onDismissApprovalError}
                  />
                ))}

              {/* Standalone checkpoints (strictly for turns in the visible window without a persisted agent reply) */}
              {Array.from(runtimeState.checkpointsByTurn.values())
                .filter(
                  (cp) =>
                    !renderedCheckpointTurnIds.has(cp.turnId) &&
                    isTurnInVisibleWindow(cp.turnId),
                )
                .map((cp) => {
                  const turnItem = turns.find((t) => t.id === cp.turnId);
                  const seqLabel = turnItem?.turn_seq ?? "?";
                  return (
                    <ChatCheckpointBar
                      key={cp.turnId}
                      turnId={cp.turnId}
                      seqLabel={seqLabel}
                      checkpointRef={cp.checkpointRef}
                      isDiffOpen={activeDiffTurnId === cp.turnId}
                      rollbackDisabled={rollbackDisabled}
                      onToggleDiff={onToggleDiff}
                      onRequestRollback={onRequestRollback}
                    />
                  );
                })}

              {/* Agent Comms room jump link chips (keeps multi-agent transcripts out of personal /chat) */}
              {runtimeState.commsRoomsOpened.length > 0 ? (
                <div
                  className="chat-comms-links"
                  aria-label="Opened Agent Comms rooms"
                >
                  {runtimeState.commsRoomsOpened.map((room) => (
                    <a
                      key={room.roomId}
                      href={`/comms?room=${encodeURIComponent(room.roomId)}`}
                      className="chat-comms-room-chip"
                      onClick={(e) => {
                        if (onOpenCommsRoom) {
                          e.preventDefault();
                          onOpenCommsRoom(room.roomId);
                        }
                      }}
                    >
                      <span className="chat-comms-room-chip-label">
                        Opened Agent Comms room: <strong>{room.title}</strong>
                      </span>
                      <span
                        className="chat-comms-room-chip-arrow"
                        aria-hidden="true"
                      >
                        →
                      </span>
                    </a>
                  ))}
                </div>
              ) : null}

              {/* Terminal turns whose owner message is not in the thread */}
              {reconciledTerminalBubbles
                .filter((item) => !renderedTerminalTurnIds.has(item.turnId))
                .map(renderTerminalBubble)}

              {/* Live streaming assistant delta bubble */}
              {activeTurn && activeStreamingText ? (
                <article
                  className="agent-chat-bubble is-agent is-streaming"
                  aria-label={`${activeSession.agent_name} message`}
                  aria-live="polite"
                >
                  <div className="agent-chat-bubble-head">
                    <strong>{activeSession.agent_name}</strong>
                    <span className={turnStatusPillClass(activeTurn.status)}>
                      {formatTurnStatusLabel(activeTurn.status)}
                    </span>
                  </div>
                  <div className="agent-chat-bubble-body">
                    <SafeMarkdown content={activeStreamingText} isStreaming />
                  </div>
                </article>
              ) : null}
            </>
          )}

          {isTurnBusy && !activeStreamingText ? (
            <div className="ai-note" role="status">
              <span>
                {activeTurn?.status === "awaiting_approval"
                  ? `${activeSession.agent_name} is paused waiting for approval...`
                  : activeTurn?.status === "queued"
                    ? `Queued turn for ${activeSession.agent_name}...`
                    : `Waiting for ${activeSession.agent_name} to reply...`}
              </span>
            </div>
          ) : null}
        </div>
      </div>

      {showJumpToBottom ? (
        <button
          type="button"
          className="chat-jump-bottom-btn"
          onClick={onScrollToBottom}
        >
          ↓ Jump to bottom
        </button>
      ) : null}
    </div>
  );
}
