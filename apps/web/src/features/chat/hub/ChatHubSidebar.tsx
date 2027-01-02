import { useId, type RefObject } from "react";
import type { UseQueryResult } from "@tanstack/react-query";
import type {
  AgentChatSessionSummary,
  ChatSessionListResponse,
  OrgChatStreamEvent,
  OwnerAgentDetail,
  OwnerProductDetail,
  OwnerProjectDetail,
  OwnerTicketSummary,
} from "../../../types";
import { ChatHubCollapsibleFooter } from "./ChatHubCollapsibleFooter";
import { ChatHubThreadList } from "./ChatHubThreadList";
import { ChatHubThreadRow } from "./ChatHubThreadRow";
import { ChatHubToolbar } from "./ChatHubToolbar";
import type { ChatHubFiltersState } from "./useChatHubFilters";
import type { ChatHubRowActionsState } from "./useChatHubRowActions";

export interface ChatHubSidebarProps {
  filters: ChatHubFiltersState;
  rowActions: ChatHubRowActionsState;
  sessionsQuery: UseQueryResult<ChatSessionListResponse, Error>;
  eventsBySession: Record<string, OrgChatStreamEvent>;
  runningSessionIds: Record<string, boolean>;
  agents: readonly OwnerAgentDetail[];
  selectableAgentsCount: number;
  products: readonly OwnerProductDetail[];
  projects: readonly OwnerProjectDetail[];
  tickets: readonly OwnerTicketSummary[];
  filtersOpen: boolean;
  onToggleFilters: () => void;
  filterPopoverContainerRef: RefObject<HTMLDivElement | null>;
  filterToggleRef: RefObject<HTMLButtonElement | null>;
  newChatTriggerRef: RefObject<HTMLButtonElement | null>;
  onSelectSession: (sessionId: string) => void;
  onOpenNewChat: () => void;
}

export function ChatHubSidebar({
  filters,
  rowActions,
  sessionsQuery,
  eventsBySession,
  runningSessionIds,
  agents,
  selectableAgentsCount,
  products,
  projects,
  tickets,
  filtersOpen,
  onToggleFilters,
  filterPopoverContainerRef,
  filterToggleRef,
  newChatTriggerRef,
  onSelectSession,
  onOpenNewChat,
}: ChatHubSidebarProps) {
  const snoozedFooterListId = useId();
  const archivedFooterListId = useId();

  function renderSessionRow(session: AgentChatSessionSummary) {
    return (
      <ChatHubThreadRow
        key={session.id}
        session={session}
        isSelected={filters.selectedSessionId === session.id}
        isRunning={Boolean(runningSessionIds[session.id])}
        nowMs={filters.nowMs}
        liveEvent={eventsBySession[session.id]}
        searchQuery={filters.searchQuery}
        menuOpen={rowActions.openMenuSessionId === session.id}
        isRenaming={rowActions.renamingSessionId === session.id}
        renameDraft={rowActions.renameDraft}
        isUpdating={rowActions.isUpdatingSession}
        onSelect={onSelectSession}
        onToggleMenu={rowActions.toggleRowMenu}
        onRenameDraftChange={rowActions.setRenameDraft}
        onRenameSubmit={rowActions.handleInlineRenameSubmit}
        onRenameCancel={rowActions.cancelRenamingSession}
      />
    );
  }

  return (
    <aside className="chat-hub-sidebar" aria-label="Chat threads hub">
      <ChatHubToolbar
        filterPopoverContainerRef={filterPopoverContainerRef}
        filterToggleRef={filterToggleRef}
        newChatTriggerRef={newChatTriggerRef}
        searchQuery={filters.searchQuery}
        onSearchChange={filters.handleSearchChange}
        filtersOpen={filtersOpen}
        onToggleFilters={onToggleFilters}
        activeFilterCount={filters.activeFilterCount}
        hasAnyActiveFilter={filters.hasAnyActiveFilter}
        onClearFilters={filters.handleClearFilters}
        selectableAgentsCount={selectableAgentsCount}
        onOpenNewChat={onOpenNewChat}
        bucket={filters.bucket}
        bucketCounts={filters.bucketCounts}
        onBucketChange={filters.handleBucketChange}
        agentFilter={filters.agentFilter}
        onAgentFilterChange={filters.handleAgentFilterChange}
        productFilter={filters.productFilter}
        onProductFilterChange={filters.handleProductFilterChange}
        projectFilter={filters.projectFilter}
        onProjectFilterChange={filters.handleProjectFilterChange}
        ticketFilter={filters.ticketFilter}
        onTicketFilterChange={filters.handleTicketFilterChange}
        agents={agents}
        products={products}
        projects={projects}
        tickets={tickets}
      />

      {rowActions.hubActionError ? (
        <div className="form-error chat-hub-sidebar-error" role="alert">
          {rowActions.hubActionError}
        </div>
      ) : null}

      <ChatHubThreadList
        sessionsQuery={sessionsQuery}
        bucket={filters.bucket}
        visibleSessions={filters.visibleSessions}
        mainAllSessions={filters.mainAllSessions}
        pinnedMainSessions={filters.pinnedMainSessions}
        activeMainSessions={filters.activeMainSessions}
        snoozedSessionsCount={filters.snoozedSessions.length}
        archivedSessionsCount={filters.archivedSessions.length}
        onBucketChange={filters.handleBucketChange}
        renderSessionRow={renderSessionRow}
      />

      {/* Minimized collapsible Snoozed footer in default All view */}
      {filters.bucket === "all" && filters.snoozedSessions.length > 0 ? (
        <ChatHubCollapsibleFooter
          variant="snoozed"
          listId={snoozedFooterListId}
          label="Snoozed"
          ariaLabel="Snoozed threads"
          focusAriaLabel="Focus Snoozed threads"
          isOpen={filters.snoozedFooterOpen}
          sessions={filters.snoozedSessions}
          onToggle={filters.handleToggleSnoozedFooter}
          onFocus={() => filters.handleBucketChange("snoozed")}
          renderSessionRow={renderSessionRow}
        />
      ) : null}

      {/* Minimized collapsible Archived footer — always visible whenever archived threads exist */}
      {filters.bucket !== "archived" && filters.archivedSessions.length > 0 ? (
        <ChatHubCollapsibleFooter
          variant="archived"
          listId={archivedFooterListId}
          label="Archived"
          ariaLabel="Archived threads"
          focusAriaLabel="Focus Archived threads"
          isOpen={filters.isArchivedDrawerOpen}
          isSearchActive={filters.hasActiveSearch}
          sessions={filters.archivedSessions}
          onToggle={filters.handleToggleArchivedFooter}
          onFocus={() => filters.handleBucketChange("archived")}
          renderSessionRow={renderSessionRow}
        />
      ) : null}
    </aside>
  );
}
