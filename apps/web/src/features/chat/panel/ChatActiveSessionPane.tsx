import type { ComponentProps } from "react";
import type { InlineQuestionCard } from "../../../components/InlineQuestionCard";
import type { AgentChatSessionSummary } from "../../../types";
import {
  ChatCheckpointDiffPanel,
  ChatRollbackConfirmBar,
} from "./ChatCheckpointPanels";
import { ChatComposerDock } from "./ChatComposerDock";
import { ChatSessionHeader } from "./ChatSessionHeader";
import { ChatSubAgentsStrip } from "./ChatSubAgentsStrip";
import { ChatTranscriptView } from "./ChatTranscriptView";
import type { ChatActionError } from "./chatPanelModel";
import type { useChatPanelComposer } from "./useChatPanelComposer";
import type { useChatPanelHistory } from "./useChatPanelHistory";
import type { useChatPanelMarkRead } from "./useChatPanelMarkRead";
import type { useChatPanelQueries } from "./useChatPanelQueries";
import type { useChatPanelSessionActions } from "./useChatPanelSessionActions";
import type { useChatPanelStream } from "./useChatPanelStream";
import type { useChatPanelTranscript } from "./useChatPanelTranscript";
import type { useChatPanelTurnActions } from "./useChatPanelTurnActions";

export interface ChatActiveSessionPaneProps {
  headingId: string;
  activeSession: AgentChatSessionSummary;
  isScopeArchived: boolean;
  linkedQuestionId: string | null;
  actionError: ChatActionError | null;
  onDismissActionError: () => void;
  subAgentsExpanded: boolean;
  onToggleSubAgentsExpanded: () => void;
  inspectedId: string | null;
  onInspectSubAgent: (id: string) => void;
  onCloseSubAgentInspector: () => void;
  onNavigateHosts?: () => void;
  onNavigateAgentSettings?: (agentId: string) => void;
  onNavigateProviders?: () => void;
  onOpenCommsRoom?: (roomId: string) => void;
  onAnswerQuestion: ComponentProps<typeof InlineQuestionCard>["onAnswer"];
  onDismissQuestion: ComponentProps<typeof InlineQuestionCard>["onDismiss"];
  queries: ReturnType<typeof useChatPanelQueries>;
  history: ReturnType<typeof useChatPanelHistory>;
  stream: ReturnType<typeof useChatPanelStream>;
  sessionActions: ReturnType<typeof useChatPanelSessionActions>;
  turnActions: ReturnType<typeof useChatPanelTurnActions>;
  composer: ReturnType<typeof useChatPanelComposer>;
  markRead: ReturnType<typeof useChatPanelMarkRead>;
  transcriptState: ReturnType<typeof useChatPanelTranscript>;
}

export function ChatActiveSessionPane({
  headingId,
  activeSession,
  isScopeArchived,
  linkedQuestionId,
  actionError,
  onDismissActionError,
  subAgentsExpanded,
  onToggleSubAgentsExpanded,
  inspectedId,
  onInspectSubAgent,
  onCloseSubAgentInspector,
  onNavigateHosts,
  onNavigateAgentSettings,
  onNavigateProviders,
  onOpenCommsRoom,
  onAnswerQuestion,
  onDismissQuestion,
  queries,
  history,
  stream,
  sessionActions,
  turnActions,
  composer,
  markRead,
  transcriptState,
}: ChatActiveSessionPaneProps) {
  return (
    <>
      <ChatSessionHeader
        activeSession={activeSession}
        sessionMeta={queries.sessionMeta}
        isSnoozed={markRead.isSnoozed}
        isScopeArchived={isScopeArchived}
        renaming={sessionActions.renaming}
        renameDraft={sessionActions.renameDraft}
        renameInputRef={sessionActions.renameInputRef}
        isUpdatePendingForActive={sessionActions.isUpdatePendingForActive}
        onRenameDraftChange={sessionActions.setRenameDraft}
        onRenameSubmit={sessionActions.handleRenameSubmit}
        onCancelRename={sessionActions.cancelRename}
        streamState={stream.streamState}
        streamErrorAt={stream.streamErrorAt}
        onManualReconnect={stream.handleManualReconnect}
        onDismissStreamError={stream.dismissStreamError}
        activeSessionAgent={queries.activeSessionAgent}
        activeAgentAuthStatus={queries.activeAgentAuthStatus}
        isActiveHostOffline={queries.isActiveHostOffline}
        isProviderDisconnected={queries.isProviderDisconnected}
        disconnectedProviderStatusText={queries.disconnectedProviderStatusText}
        onNavigateHosts={onNavigateHosts}
        onNavigateAgentSettings={onNavigateAgentSettings}
        onNavigateProviders={onNavigateProviders}
        rollbackNotice={sessionActions.rollbackNotice}
        onDismissRollbackNotice={sessionActions.dismissRollbackNotice}
        compactNotice={turnActions.compactNotice}
        onDismissCompactNotice={turnActions.clearCompactNotice}
        failedSend={turnActions.failedSend}
        detailQuery={queries.detailQuery}
        turnsQuery={queries.turnsQuery}
        actionError={actionError}
        onDismissActionError={onDismissActionError}
      />

      <ChatTranscriptView
        activeSession={activeSession}
        detailQuery={queries.detailQuery}
        transcriptRef={history.transcriptRef}
        transcriptContentRef={history.transcriptContentRef}
        topHistorySentinelRef={history.topHistorySentinelRef}
        onTranscriptScroll={history.handleTranscriptScroll}
        showJumpToBottom={history.showJumpToBottom}
        onScrollToBottom={history.scrollTranscriptToBottom}
        hasMoreMessages={history.hasMoreMessages}
        loadingOlderMessages={history.loadingOlderMessages}
        olderLoadError={history.olderLoadError}
        onLoadEarlierMessages={() => void history.loadEarlierMessages()}
        transcript={stream.transcript}
        turns={history.turns}
        runtimeState={stream.runtimeState}
        activeTurn={stream.activeTurn}
        activeStreamingText={transcriptState.activeStreamingText}
        isTurnBusy={turnActions.isTurnBusy}
        isScopeArchived={isScopeArchived}
        isSessionArchived={turnActions.isSessionArchived}
        isRollbackPendingForActive={sessionActions.isRollbackPendingForActive}
        linkedQuestionId={linkedQuestionId}
        onAnswerQuestion={onAnswerQuestion}
        onDismissQuestion={onDismissQuestion}
        onOpenCommsRoom={onOpenCommsRoom}
        turnByAgentMsgId={transcriptState.turnByAgentMsgId}
        turnCardAnchorByMsgId={transcriptState.turnCardAnchorByMsgId}
        toolCallsByTurnId={transcriptState.toolCallsByTurnId}
        turnsById={transcriptState.turnsById}
        isTurnInVisibleWindow={transcriptState.isTurnInVisibleWindow}
        isTurnAwaitingHistory={transcriptState.isTurnAwaitingHistory}
        reconciledTerminalBubbles={transcriptState.reconciledTerminalBubbles}
        terminalBubblesByTurnId={transcriptState.terminalBubblesByTurnId}
        effectiveApprovals={transcriptState.effectiveApprovals}
        approvalsByTurnId={transcriptState.approvalsByTurnId}
        expandedWorkGroups={transcriptState.expandedWorkGroups}
        onToggleWorkGroup={transcriptState.toggleWorkGroup}
        resolvingCardIds={sessionActions.resolvingCardIds}
        approvalErrors={sessionActions.approvalErrors}
        onApproveCard={(cardId) =>
          void sessionActions.handleResolveApproval(cardId, true)
        }
        onRejectCard={(cardId, note) =>
          void sessionActions.handleResolveApproval(cardId, false, note)
        }
        onDismissApprovalError={sessionActions.dismissApprovalError}
        activeDiffTurnId={sessionActions.activeDiffTurnId}
        onToggleDiff={sessionActions.toggleDiffTarget}
        onRequestRollback={sessionActions.openRollbackConfirm}
      />

      {/* Rollback Confirmation Bar */}
      {sessionActions.activeRollbackConfirmTurnId ? (
        <ChatRollbackConfirmBar
          isPending={sessionActions.isRollbackPendingForActive}
          onCancel={sessionActions.cancelRollbackConfirm}
          onConfirm={sessionActions.confirmRollback}
        />
      ) : null}

      {/* Checkpoint Diff Drawer Panel */}
      {sessionActions.activeDiffTurnId ? (
        <ChatCheckpointDiffPanel
          diffQuery={sessionActions.diffQuery}
          onClose={sessionActions.closeDiff}
        />
      ) : null}

      {/* Sub-agents visibility strip & inspector modal */}
      <ChatSubAgentsStrip
        subAgents={stream.runtimeState.subAgents}
        expanded={subAgentsExpanded}
        inspectedId={inspectedId}
        activeSession={activeSession}
        mergedEvents={stream.mergedEvents}
        onToggleExpanded={onToggleSubAgentsExpanded}
        onInspect={onInspectSubAgent}
        onCloseInspector={onCloseSubAgentInspector}
      />

      <ChatComposerDock
        activeSession={activeSession}
        composerWrapRef={composer.composerWrapRef}
        composerTextareaRef={composer.composerTextareaRef}
        messageDraft={turnActions.messageDraft}
        draftBytes={turnActions.draftBytes}
        hasDraft={turnActions.hasDraft}
        isDraftTooLong={turnActions.isDraftTooLong}
        composerDisabled={turnActions.composerDisabled}
        isTranscriptReady={queries.isTranscriptReady}
        isScopeArchived={isScopeArchived}
        isSessionArchived={turnActions.isSessionArchived}
        isAgentDisabled={turnActions.isAgentDisabled}
        hasActiveTurn={stream.hasActiveTurn}
        activeTurn={stream.activeTurn}
        queuedTurnsCount={stream.runtimeState.queuedTurns.length}
        contextUsage={stream.runtimeState.contextUsage}
        canSteerNow={turnActions.canSteerNow}
        canCompactNow={turnActions.canCompactNow}
        isClientSendPending={turnActions.isClientSendPending}
        isSteerPendingForActive={turnActions.isSteerPendingForActive}
        isInterruptPendingForActive={turnActions.isInterruptPendingForActive}
        isCompactPendingForActive={turnActions.isCompactPendingForActive}
        slashPaletteOpen={composer.slashPaletteOpen}
        slashQuery={composer.slashQuery}
        filteredSlashEntries={composer.filteredSlashEntries}
        slashActiveIndex={composer.slashActiveIndex}
        onSlashActiveIndexChange={composer.setSlashActiveIndex}
        onSelectSlashEntry={composer.applySlashEntry}
        onToggleSlashPalette={composer.toggleSlashPalette}
        onDraftChange={composer.handleDraftChange}
        onComposerKeyDown={composer.handleComposerKeyDown}
        onSendSubmit={composer.handleSendSubmit}
        onRetrySend={composer.handleRetrySend}
        onSteerClick={composer.handleSteerClick}
        onInterruptClick={turnActions.interruptActiveTurn}
        onCompactClick={composer.handleCompactClick}
        failedSend={turnActions.failedSend}
        onDismissFailedSend={turnActions.dismissFailedSend}
        dockActions={{
          headingId,
          activeSession,
          isScopeArchived,
          isSessionArchived: turnActions.isSessionArchived,
          isSnoozed: markRead.isSnoozed,
          isTurnBusy: turnActions.isTurnBusy,
          isUpdatePendingForActive: sessionActions.isUpdatePendingForActive,
          snoozeMenuOpen: sessionActions.snoozeMenuOpen,
          snoozeWrapRef: sessionActions.snoozeWrapRef,
          customSnoozeDraft: sessionActions.customSnoozeDraft,
          customSnoozeError: sessionActions.customSnoozeError,
          onStartRename: sessionActions.startRename,
          onTogglePin: sessionActions.togglePin,
          onToggleSnoozeMenu: sessionActions.toggleSnoozeMenu,
          onApplySnooze: sessionActions.applySnooze,
          onCustomSnoozeDraftChange: (value) => {
            sessionActions.setCustomSnoozeDraft(value);
            sessionActions.setCustomSnoozeError(null);
          },
          onApplyCustomSnooze: sessionActions.applyCustomSnooze,
          onClearSnooze: sessionActions.clearSnooze,
          onToggleArchive: sessionActions.toggleArchive,
        }}
      />
    </>
  );
}
