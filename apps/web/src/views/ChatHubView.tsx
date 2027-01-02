import { useEffect, useRef, useState } from "react";
import { useNavigate } from "@tanstack/react-router";
import { AgentChatPanel } from "../components/AgentChatPanel";
import {
  ConversationBackBar,
  GroupChatsPane,
  usePaneFocus,
} from "../components/ChatWorkspace";
import { ChatHubRowActionMenu } from "../features/chat/hub/ChatHubRowActionMenu";
import { ChatHubSidebar } from "../features/chat/hub/ChatHubSidebar";
import type { ChatHubSearchParams } from "../features/chat/hub/chatHubModel";
import { NewChatModal } from "../features/chat/hub/NewChatModal";
import { useChatHubFilters } from "../features/chat/hub/useChatHubFilters";
import { useChatHubQueries } from "../features/chat/hub/useChatHubQueries";
import { useChatHubRowActions } from "../features/chat/hub/useChatHubRowActions";
import { useNewChatModal } from "../features/chat/hub/useNewChatModal";
import { useGlobalChatStream } from "../lib/globalChatStream";

export type { ChatHubSearchParams } from "../features/chat/hub/chatHubModel";

export function ChatHubView({
  initialSearch = {},
}: {
  initialSearch?: ChatHubSearchParams;
}) {
  const navigate = useNavigate();
  const { eventsBySession, runningSessionIds, clearSessionEvent } =
    useGlobalChatStream();
  const [focusComposerRequest, setFocusComposerRequest] = useState<{
    sessionId: string;
    seq: number;
  } | null>(null);

  // Compact toolbar filter popover state
  const [filtersOpen, setFiltersOpen] = useState(false);
  const filterPopoverContainerRef = useRef<HTMLDivElement | null>(null);
  const filterToggleRef = useRef<HTMLButtonElement | null>(null);

  const {
    sessionsQueryKey,
    sessionsQuery,
    agentsQuery,
    sessions,
    agents,
    selectableAgents,
    products,
    projects,
    tickets,
    providersByRuntime,
  } = useChatHubQueries({ eventsBySession });

  const filters = useChatHubFilters({
    initialSearch,
    sessions,
    isFetchingSessions: sessionsQuery.isFetching,
  });

  const pane = filters.explicitSelection ? "conversation" : "list";
  const shellRef = useRef<HTMLDivElement | null>(null);
  usePaneFocus(shellRef, pane);

  const rowActions = useChatHubRowActions({ clearSessionEvent });
  const {
    openMenuSessionId,
    renamingSessionId,
    closeRowMenu,
    cancelRenamingSession,
  } = rowActions;

  const newChatModal = useNewChatModal({
    sessionsQueryKey,
    orgId: sessionsQuery.data?.org_id ?? agentsQuery.data?.org_id,
    selectableAgents,
    products,
    projects,
    tickets,
    providersByRuntime,
    agentFilter: filters.agentFilter,
    productFilter: filters.productFilter,
    projectFilter: filters.projectFilter,
    ticketFilter: filters.ticketFilter,
    onBeforeOpen: () => {
      setFiltersOpen(false);
      closeRowMenu(false);
    },
    onCreated: (sessionId) => {
      filters.selectSession(sessionId);
      setFocusComposerRequest((prev) => ({
        sessionId,
        seq: (prev?.seq ?? 0) + 1,
      }));
    },
  });

  // Dismiss filter popover on outside pointerdown.
  useEffect(() => {
    if (!filtersOpen) return;
    function onPointerDown(event: PointerEvent) {
      if (
        filterPopoverContainerRef.current &&
        !filterPopoverContainerRef.current.contains(event.target as Node)
      ) {
        setFiltersOpen(false);
      }
    }
    document.addEventListener("pointerdown", onPointerDown);
    return () => document.removeEventListener("pointerdown", onPointerDown);
  }, [filtersOpen]);

  // Escape closes inline rename, portaled row action menu, or filter popover.
  useEffect(() => {
    if (!openMenuSessionId && !renamingSessionId && !filtersOpen) return;
    function onKeyDown(event: KeyboardEvent) {
      if (event.key !== "Escape" || event.defaultPrevented) return;
      if (document.querySelector('[role="dialog"][aria-modal="true"]')) return;
      event.preventDefault();
      if (renamingSessionId) {
        cancelRenamingSession();
      } else if (openMenuSessionId) {
        closeRowMenu(true);
      } else if (filtersOpen) {
        setFiltersOpen(false);
        filterToggleRef.current?.focus();
      }
    }
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [
    cancelRenamingSession,
    closeRowMenu,
    filtersOpen,
    openMenuSessionId,
    renamingSessionId,
  ]);

  function startDirectChatFromGroups() {
    void navigate({ to: "/chat" });
    newChatModal.openNewChatModal();
  }

  function handleSelectSession(sessionId: string | null) {
    closeRowMenu(false);
    filters.selectSession(sessionId);
  }

  function handleNavigateAgentSettings(agentId: string) {
    void navigate({ to: "/agents", search: { configure: agentId } });
  }

  function handleNavigateHosts() {
    void navigate({ to: "/settings", search: { tab: "hosts" } });
  }

  const openMenuSession = openMenuSessionId
    ? (sessions.find((s) => s.id === openMenuSessionId) ?? null)
    : null;

  return (
    <div className="chat-hub-page">
      {initialSearch.mode === "groups" ? (
        <GroupChatsPane onStartDirectChat={startDirectChatFromGroups} />
      ) : (
        <div className="chat-hub-shell" ref={shellRef} data-pane={pane}>
          {/* Left Thread Hub Sidebar */}
          <ChatHubSidebar
            filters={filters}
            rowActions={rowActions}
            sessionsQuery={sessionsQuery}
            eventsBySession={eventsBySession}
            runningSessionIds={runningSessionIds}
            agents={agents}
            selectableAgentsCount={selectableAgents.length}
            products={products}
            projects={projects}
            tickets={tickets}
            filtersOpen={filtersOpen}
            onToggleFilters={() => setFiltersOpen((open) => !open)}
            filterPopoverContainerRef={filterPopoverContainerRef}
            filterToggleRef={filterToggleRef}
            newChatTriggerRef={newChatModal.newChatTriggerRef}
            onSelectSession={handleSelectSession}
            onOpenNewChat={newChatModal.openNewChatModal}
          />

          {/* Right Live Thread Panel */}
          <section className="chat-hub-main" aria-label="Active chat thread">
            <ConversationBackBar
              section="direct"
              onBack={() => handleSelectSession(null)}
            />
            <AgentChatPanel
              variant="embedded"
              hideSessionRail
              controlledSessionId={filters.selectedSessionId}
              focusComposerRequest={focusComposerRequest}
              autoMarkRead={filters.explicitSelection}
              onSessionSelect={handleSelectSession}
              onOpenNewChat={newChatModal.openNewChatModal}
              onNavigateAgentSettings={handleNavigateAgentSettings}
              onNavigateHosts={handleNavigateHosts}
              onOpenCommsRoom={(roomId) =>
                void navigate({ to: "/comms", search: { room: roomId } })
              }
              linkedQuestionId={
                filters.selectedSessionId === initialSearch.session
                  ? initialSearch.question
                  : null
              }
            />
          </section>
        </div>
      )}

      {/* Portaled Row Action Menu (never clipped inside scrollable lists or snoozed footer) */}
      <ChatHubRowActionMenu
        session={openMenuSession}
        nowMs={filters.nowMs}
        menuPosition={rowActions.menuPosition}
        portalMenuRef={rowActions.portalMenuRef}
        rowCustomSnoozeDraft={rowActions.rowCustomSnoozeDraft}
        rowCustomSnoozeError={rowActions.rowCustomSnoozeError}
        isUpdatingSession={rowActions.isUpdatingSession}
        onUpdateSession={rowActions.updateSession}
        onMarkSessionRead={rowActions.markSessionRead}
        onStartRenaming={rowActions.startRenamingSession}
        onCustomSnoozeDraftChange={(value) => {
          rowActions.setRowCustomSnoozeDraft(value);
          rowActions.setRowCustomSnoozeError(null);
        }}
        onCustomSnoozeSubmit={rowActions.handleRowCustomSnoozeSubmit}
      />

      {/* + New Chat Modal */}
      {newChatModal.newChatOpen ? (
        <NewChatModal
          modal={newChatModal}
          selectableAgents={selectableAgents}
          providersByRuntime={providersByRuntime}
          products={products}
          projects={projects}
          tickets={tickets}
          onNavigateHosts={handleNavigateHosts}
          onNavigateAgentSettings={handleNavigateAgentSettings}
        />
      ) : null}
    </div>
  );
}
