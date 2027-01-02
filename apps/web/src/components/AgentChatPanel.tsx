import { useCallback, useEffect, useId, useRef, useState } from "react";
import type { ChatStreamState } from "../api/client";
import { ChatActiveSessionPane } from "../features/chat/panel/ChatActiveSessionPane";
import { ChatNewSessionForm } from "../features/chat/panel/ChatNewSessionForm";
import {
  ChatEmptyState,
  ChatPanelHeader,
} from "../features/chat/panel/ChatPanelChrome";
import { ChatSessionRail } from "../features/chat/panel/ChatSessionRail";
import type {
  AgentChatPanelProps,
  ChatActionError,
  ChatActionKind,
} from "../features/chat/panel/chatPanelModel";
import { useChatPanelComposer } from "../features/chat/panel/useChatPanelComposer";
import { useChatPanelEscape } from "../features/chat/panel/useChatPanelEscape";
import { useChatPanelHistory } from "../features/chat/panel/useChatPanelHistory";
import { useChatPanelMarkRead } from "../features/chat/panel/useChatPanelMarkRead";
import { useChatPanelNewSession } from "../features/chat/panel/useChatPanelNewSession";
import { useChatPanelQueries } from "../features/chat/panel/useChatPanelQueries";
import { useChatPanelSessionActions } from "../features/chat/panel/useChatPanelSessionActions";
import { useChatPanelStream } from "../features/chat/panel/useChatPanelStream";
import { useChatPanelTranscript } from "../features/chat/panel/useChatPanelTranscript";
import { useChatPanelTurnActions } from "../features/chat/panel/useChatPanelTurnActions";
import { useAgentQuestionActions } from "../lib/agentQuestions";
import { useGlobalChatStream } from "../lib/globalChatStream";

export type { AgentChatPanelProps } from "../features/chat/panel/chatPanelModel";

export function AgentChatPanel({
  variant = "drawer",
  hideSessionRail = false,
  controlledSessionId,
  onSessionSelect,
  focusComposerRequest = null,
  onOpenNewChat,
  onNavigateProviders,
  onNavigateAgentSettings,
  onNavigateHosts,
  onOpenCommsRoom,
  linkedQuestionId = null,
  orgId,
  scopeKind,
  productId,
  productName,
  projectId,
  ticketId,
  defaultAgentId,
  filterByDefaultAgent = false,
  defaultPinned = false,
  isScopeArchived = false,
  heading,
  subheading,
  onClose,
  autoMarkRead = true,
  onSessionRunningChange,
}: AgentChatPanelProps) {
  const { runningSessionIds, clearSessionEvent, setSessionRunning } =
    useGlobalChatStream();
  const questionActions = useAgentQuestionActions(orgId);
  const headingId = useId();
  const isControlled = controlledSessionId !== undefined;

  const [includeArchived, setIncludeArchived] = useState(false);
  const [internalSessionId, setInternalSessionId] = useState<string | null>(
    null,
  );
  const activeSessionId = isControlled
    ? controlledSessionId
    : internalSessionId;

  function setActiveSessionId(nextId: string | null) {
    if (!isControlled) {
      setInternalSessionId(nextId);
    }
    onSessionSelect?.(nextId);
  }

  const [hasInteractedWithSession, setHasInteractedWithSession] =
    useState(false);
  const [actionError, setActionError] = useState<ChatActionError | null>(null);
  const [subAgentsExpanded, setSubAgentsExpanded] = useState(false);
  const [inspectedId, setInspectedId] = useState<string | null>(null);
  const drawerRef = useRef<HTMLElement | null>(null);

  // Refs for mount lifecycle and active scope/session targeting.
  const isMountedRef = useRef(true);
  const interactionEpochRef = useRef(0);
  const activeOrgIdRef = useRef<string | null>(orgId ?? null);
  activeOrgIdRef.current = orgId ?? null;
  const activeSessionIdRef = useRef<string | null>(null);
  activeSessionIdRef.current = activeSessionId;
  const streamStateRef = useRef<ChatStreamState>("closed");

  // Stream subscriptions can report their state synchronously on mount.
  useEffect(() => {
    isMountedRef.current = true;
    return () => {
      isMountedRef.current = false;
    };
  }, []);

  const clearActionError = useCallback((kind: ChatActionKind) => {
    setActionError((prev) => (prev?.kind === kind ? null : prev));
  }, []);

  const listFilterAgentId =
    filterByDefaultAgent && defaultAgentId ? defaultAgentId : undefined;

  const scopeKey = JSON.stringify([
    isControlled,
    orgId,
    scopeKind,
    productId,
    projectId,
    ticketId,
    listFilterAgentId,
    defaultAgentId,
    defaultPinned,
  ]);

  const queries = useChatPanelQueries({
    orgId,
    scopeKind,
    productId,
    projectId,
    ticketId,
    listFilterAgentId,
    includeArchived,
    hideSessionRail,
    activeSessionId,
    isMountedRef,
  });

  const history = useChatPanelHistory({
    activeSessionId,
    orgId,
    detailData: queries.detailQuery.data,
    turnsData: queries.turnsQuery.data,
    isMountedRef,
    activeSessionIdRef,
  });

  const stream = useChatPanelStream({
    activeSessionId,
    orgId,
    detailData: queries.detailQuery.data,
    eventsData: queries.eventsQuery.data,
    eventsIsFetched: queries.eventsQuery.isFetched,
    eventsIsError: queries.eventsQuery.isError,
    messages: history.messages,
    turns: history.turns,
    hasMoreMessages: history.hasMoreMessages,
    linkedQuestionId,
    initialTelemetry: queries.initialTelemetry,
    isMountedRef,
    activeSessionIdRef,
    streamStateRef,
  });

  const sessionActions = useChatPanelSessionActions({
    activeSession: queries.activeSession,
    activeSessionId,
    orgId,
    isScopeArchived,
    isMountedRef,
    interactionEpochRef,
    activeSessionIdRef,
    streamStateRef,
    clearSessionEvent,
    setHasInteractedWithSession,
    setActionError,
    clearActionError,
  });

  const turnActions = useChatPanelTurnActions({
    activeSession: queries.activeSession,
    activeSessionId,
    orgId,
    isScopeArchived,
    isTranscriptReady: queries.isTranscriptReady,
    detailSessionId: queries.detailSessionId,
    messages: history.messages,
    lastTranscriptMessageSeq: history.lastTranscriptMessageSeq,
    activeTurn: stream.activeTurn,
    hasActiveTurn: stream.hasActiveTurn,
    supportsSteer: queries.supportsSteer,
    turnsQuerySessionId: queries.turnsQuery.data?.session_id,
    turnsQueryIsSuccess: queries.turnsQuery.isSuccess,
    turnsQueryIsFetching: queries.turnsQuery.isFetching,
    eventsQueryIsFetching: queries.eventsQuery.isFetching,
    runningSessionIds,
    setSessionRunning,
    onSessionRunningChange,
    isMountedRef,
    activeOrgIdRef,
    activeSessionIdRef,
    streamStateRef,
    setHasInteractedWithSession,
    setActionError,
    clearActionError,
    updateCompactTelemetry: queries.updateCompactTelemetry,
    scrollTranscriptToBottom: history.scrollTranscriptToBottom,
  });

  const newSession = useChatPanelNewSession({
    orgId,
    scopeKind,
    productId,
    projectId,
    ticketId,
    listFilterAgentId,
    defaultAgentId,
    defaultPinned,
    isScopeArchived,
    includeArchived,
    hideSessionRail,
    sessionsQueryKey: queries.sessionsQueryKey,
    sessionsOrgId: queries.sessionsQuery.data?.org_id,
    agentsOrgId: queries.agentsQuery.data?.org_id,
    selectableAgents: queries.selectableAgents,
    interactionEpochRef,
    onOpenNewChat,
    onBeforeOpenNewForm: () => sessionActions.setRenaming(false),
    onSessionCreated: (sessionId) => {
      resetSessionTransientState();
      setActiveSessionId(sessionId);
    },
  });

  const composer = useChatPanelComposer({
    activeSession: queries.activeSession,
    activeSessionId,
    isScopeArchived,
    isTranscriptReady: queries.isTranscriptReady,
    composerDisabled: turnActions.composerDisabled,
    isClientSendPending: turnActions.isClientSendPending,
    isSteerPendingForActive: turnActions.isSteerPendingForActive,
    isDraftTooLong: turnActions.isDraftTooLong,
    messageDraft: turnActions.messageDraft,
    setMessageDraft: turnActions.setMessageDraft,
    skillsCatalog: queries.skillsQuery.data,
    focusComposerRequest,
    internalFocusRequest: newSession.internalFocusRequest,
    onSendMessage: turnActions.sendMessage,
    onSteerTurn: turnActions.steerActiveTurn,
    onTriggerCompact: turnActions.triggerCompactSession,
  });

  const transcriptState = useChatPanelTranscript({
    activeSessionId,
    detailSessionId: queries.detailSessionId,
    isTranscriptReady: queries.isTranscriptReady,
    messages: history.messages,
    turns: history.turns,
    liveEvents: stream.liveEvents,
    runtimeState: stream.runtimeState,
    transcript: stream.transcript,
    activeTurn: stream.activeTurn,
    hasActiveTurn: stream.hasActiveTurn,
    hasMoreMessages: history.hasMoreMessages,
    loadingOlderMessages: history.loadingOlderMessages,
    olderLoadError: history.olderLoadError,
    loadEarlierMessages: history.loadEarlierMessages,
    lastTranscriptMessageSeq: history.lastTranscriptMessageSeq,
    linkedQuestionId,
    localApprovalOverrides: sessionActions.localApprovalOverrides,
    scroll: history.scroll,
  });

  // `keepStream` is for resets that leave the same session open. Its stream would report
  // neither its state nor its past events again. `skipStreamReset` is used when
  // `useChatPanelStream` has already reset the stream before opening the next session.
  function resetSessionTransientState({
    keepStream = false,
    skipStreamReset = false,
  } = {}) {
    flushPendingMarkRead();
    if (!skipStreamReset) {
      if (keepStream) {
        clearTerminalRetryTimers();
      } else {
        stream.resetStreamState();
      }
    }
    sessionActions.resetSessionActionState({ keepStream });
    setActionError(null);
    setHasInteractedWithSession(false);
    turnActions.clearCompactNotice();
    composer.resetComposerTransientState();
    setSubAgentsExpanded(false);
    setInspectedId(null);
    transcriptState.resetExpandedWorkGroups();
  }

  // Reset transient state whenever the panel's scope props change. StrictMode also runs this
  // without a change.
  const prevScopeKeyRef = useRef(scopeKey);
  useEffect(() => {
    if (prevScopeKeyRef.current === scopeKey) return;
    prevScopeKeyRef.current = scopeKey;
    interactionEpochRef.current += 1;
    if (!isControlled) {
      setInternalSessionId(null);
    }
    newSession.resetNewSessionForm();
    // If the session changes too, the effect below and `useChatPanelStream` reset the stream.
    resetSessionTransientState({ keepStream: true });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [scopeKey]);

  // Reset per-session transient view state when controlled session ID changes externally.
  const prevSessionIdRef = useRef<string | null>(activeSessionId);
  useEffect(() => {
    if (prevSessionIdRef.current !== activeSessionId) {
      prevSessionIdRef.current = activeSessionId;
      resetSessionTransientState({ skipStreamReset: true });
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeSessionId]);

  // Auto-select the top session when uncontrolled and sessions load.
  useEffect(() => {
    if (isControlled || hideSessionRail || newSession.creatingNew) {
      return;
    }
    if (
      activeSessionId !== null &&
      queries.sessions.some((session) => session.id === activeSessionId)
    ) {
      return;
    }
    if (queries.sessionsQuery.isFetching) {
      return;
    }
    const firstSession = queries.sessions[0];
    if (firstSession) {
      if (activeSessionId !== firstSession.id) {
        resetSessionTransientState();
        setInternalSessionId(firstSession.id);
      }
    } else if (activeSessionId !== null && !queries.sessionsQuery.isLoading) {
      resetSessionTransientState();
      setInternalSessionId(null);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [
    activeSessionId,
    hideSessionRail,
    isControlled,
    newSession.creatingNew,
    queries.sessions,
    queries.sessionsQuery.isFetching,
    queries.sessionsQuery.isLoading,
  ]);

  // Flush the outgoing session in the reset effects above before scheduling its successor.
  const markRead = useChatPanelMarkRead({
    activeSession: queries.activeSession,
    orgId,
    isTranscriptReady: queries.isTranscriptReady,
    creatingNew: newSession.creatingNew,
    autoMarkRead,
    hasInteractedWithSession,
    hasActiveTurn: stream.hasActiveTurn,
    latestEventSeq: stream.runtimeState.latestEventSeq,
    clearSessionEvent,
  });

  useChatPanelEscape({
    drawerRef,
    variant,
    activeDiffTurnId: sessionActions.activeDiffTurnId,
    activeRollbackConfirmTurnId: sessionActions.activeRollbackConfirmTurnId,
    snoozeMenuOpen: sessionActions.snoozeMenuOpen,
    isSlashEscapeOpen: composer.isSlashEscapeOpen,
    renaming: sessionActions.renaming,
    creatingNew: newSession.creatingNew,
    onCloseDiff: sessionActions.closeDiff,
    onCancelRollbackConfirm: sessionActions.cancelRollbackConfirm,
    onCloseSnoozeMenu: sessionActions.closeSnoozeMenu,
    onDismissSlashPalette: composer.dismissSlashPaletteForDraft,
    onCancelRename: sessionActions.cancelRename,
    onCancelNewChatForm: newSession.cancelNewChatForm,
    onCloseDrawer: onClose,
  });

  // Replacing the API client also ends the previous interaction, even while mounted.
  const { flushPendingMarkRead } = markRead;
  const { clearTerminalRetryTimers } = stream;
  const { cancelProgrammaticScroll } = history;
  useEffect(() => {
    return () => {
      flushPendingMarkRead();
      clearTerminalRetryTimers();
      cancelProgrammaticScroll();
      interactionEpochRef.current += 1;
    };
  }, [cancelProgrammaticScroll, clearTerminalRetryTimers, flushPendingMarkRead]);

  function selectSession(sessionId: string) {
    // The open session has nothing to reset, only perhaps a new chat form to step back from.
    const isOpen = sessionId === activeSessionId;
    if (!isOpen || newSession.creatingNew) {
      interactionEpochRef.current += 1;
      newSession.setCreatingNew(false);
    }
    if (!isOpen) {
      resetSessionTransientState();
    }
    setActiveSessionId(sessionId);
  }

  const resolvedHeading =
    heading ??
    (scopeKind === "product"
      ? `${productName ?? productId ?? "Product"} Chats`
      : "Agent Chat");
  const resolvedSubheading =
    subheading ??
    (scopeKind === "product"
      ? "Persistent, product-scoped conversations with attached roster agents."
      : "Direct persistent conversations with attached workspace agents.");

  const panelCanAttachWorktree = Boolean(
    scopeKind && scopeKind !== "workspace" && productId,
  );
  const { activeSession } = queries;

  const panelBody = (
    <div className="agent-chat-shell">
      {!hideSessionRail ? (
        <ChatPanelHeader
          headingId={headingId}
          scopeKind={scopeKind}
          productName={productName}
          productId={productId}
          isScopeArchived={isScopeArchived}
          resolvedHeading={resolvedHeading}
          resolvedSubheading={resolvedSubheading}
          onClose={onClose}
        />
      ) : null}

      {isScopeArchived ? (
        <div className="offline-banner agent-chat-banner" role="status">
          <span>
            This product is archived. Existing chat transcripts remain readable
            and active sessions can still be archived, but starting new chats or
            posting new messages is disabled.
          </span>
        </div>
      ) : null}

      <div
        className={`agent-chat-workspace${hideSessionRail ? " is-single-pane" : ""}`}
      >
        {/* Built-in session list rail (hidden when ChatHubView supplies the hub sidebar) */}
        {!hideSessionRail ? (
          <ChatSessionRail
            sessionsQuery={queries.sessionsQuery}
            sessions={queries.sessions}
            activeSessionId={activeSessionId}
            creatingNew={newSession.creatingNew}
            includeArchived={includeArchived}
            isScopeArchived={isScopeArchived}
            hasSelectableAgents={queries.selectableAgents.length > 0}
            onIncludeArchivedChange={setIncludeArchived}
            onOpenNewChat={newSession.openNewChatForm}
            onSelectSession={selectSession}
          />
        ) : null}

        {/* Main transcript / new-chat column */}
        <div className="agent-chat-main">
          {newSession.creatingNew ? (
            <ChatNewSessionForm
              headingId={headingId}
              isScopeArchived={isScopeArchived}
              listFilterAgentId={listFilterAgentId}
              panelCanAttachWorktree={panelCanAttachWorktree}
              scopedAgents={queries.scopedAgents}
              selectableAgentsCount={queries.selectableAgents.length}
              selectedNewAgent={newSession.selectedNewAgent}
              selectedAgentIsEligible={newSession.selectedAgentIsEligible}
              allowedStepDownOptions={newSession.allowedStepDownOptions}
              providersByRuntime={queries.providersByRuntime}
              newAgentId={newSession.newAgentId}
              newTitle={newSession.newTitle}
              newRepo={newSession.newRepo}
              newBaseRef={newSession.newBaseRef}
              newAutonomyOverride={newSession.newAutonomyOverride}
              newPinned={newSession.newPinned}
              createError={newSession.createError}
              isCreatePending={newSession.isCreatePending}
              onAgentChange={(agentId) => {
                newSession.setNewAgentId(agentId);
                newSession.setNewAutonomyOverride("");
              }}
              onTitleChange={newSession.setNewTitle}
              onRepoChange={newSession.setNewRepo}
              onBaseRefChange={newSession.setNewBaseRef}
              onAutonomyOverrideChange={newSession.setNewAutonomyOverride}
              onPinnedChange={newSession.setNewPinned}
              onCancel={newSession.cancelNewChatForm}
              onSubmit={newSession.handleCreateSubmit}
              onNavigateHosts={onNavigateHosts}
              onNavigateAgentSettings={onNavigateAgentSettings}
              onNavigateProviders={onNavigateProviders}
            />
          ) : activeSession ? (
            <ChatActiveSessionPane
              headingId={headingId}
              activeSession={activeSession}
              isScopeArchived={isScopeArchived}
              linkedQuestionId={linkedQuestionId}
              actionError={actionError}
              onDismissActionError={() => setActionError(null)}
              subAgentsExpanded={subAgentsExpanded}
              onToggleSubAgentsExpanded={() =>
                setSubAgentsExpanded((open) => !open)
              }
              inspectedId={inspectedId}
              onInspectSubAgent={setInspectedId}
              onCloseSubAgentInspector={() => setInspectedId(null)}
              onNavigateHosts={onNavigateHosts}
              onNavigateAgentSettings={onNavigateAgentSettings}
              onNavigateProviders={onNavigateProviders}
              onOpenCommsRoom={onOpenCommsRoom}
              onAnswerQuestion={(item, body) => {
                setHasInteractedWithSession(true);
                return questionActions.answer(item, body);
              }}
              onDismissQuestion={(item) => {
                setHasInteractedWithSession(true);
                return questionActions.dismiss(item);
              }}
              queries={queries}
              history={history}
              stream={stream}
              sessionActions={sessionActions}
              turnActions={turnActions}
              composer={composer}
              markRead={markRead}
              transcriptState={transcriptState}
            />
          ) : (
            <ChatEmptyState
              activeSessionId={activeSessionId}
              detailQuery={queries.detailQuery}
              isScopeArchived={isScopeArchived}
              hasSelectableAgents={queries.selectableAgents.length > 0}
              onOpenNewChat={newSession.openNewChatForm}
            />
          )}
        </div>
      </div>
    </div>
  );

  if (variant === "embedded") {
    return (
      <section
        className="agent-chat-embedded"
        aria-labelledby={hideSessionRail ? undefined : headingId}
        aria-label={hideSessionRail ? "Chat thread panel" : undefined}
      >
        {panelBody}
      </section>
    );
  }

  return (
    <div
      className="prod-drawer-backdrop"
      role="presentation"
      onClick={(e) => {
        if (e.target === e.currentTarget && onClose) {
          onClose();
        }
      }}
    >
      <aside
        ref={drawerRef}
        className="agent-chat-drawer"
        role="dialog"
        aria-modal="true"
        aria-labelledby={hideSessionRail ? undefined : headingId}
        aria-label={hideSessionRail ? "Chat thread panel" : undefined}
      >
        {panelBody}
      </aside>
    </div>
  );
}
