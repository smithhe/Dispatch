import { type CSSProperties, useMemo, useState } from "react";
import { ApiError } from "../api/client";
import { TicketDetailPane } from "../components/TicketDetailPane";
import { BoardHeader } from "../features/board/BoardHeader";
import type { BoardSearchParams } from "../features/board/boardSearch";
import { BoardTicketModals } from "../features/board/BoardTicketModals";
import { BoardToolbar } from "../features/board/BoardToolbar";
import { KanbanColumn } from "../features/board/KanbanColumn";
import { TicketListTable } from "../features/board/TicketListTable";
import { useBoardDragAndDrop } from "../features/board/useBoardDragAndDrop";
import { useBoardNavigation } from "../features/board/useBoardNavigation";
import { useBoardQueries } from "../features/board/useBoardQueries";
import { useBoardSavedViews } from "../features/board/useBoardSavedViews";
import { useBoardTicketActions } from "../features/board/useBoardTicketActions";
import { useWorkspacePreferences } from "../lib/preferences";
import { BOARD_COLUMNS, type BoardLayoutMode } from "../types";

export type { BoardSearchParams };

export interface BoardViewProps {
  initialSearch: BoardSearchParams;
}

export function BoardView({ initialSearch }: BoardViewProps) {
  const [prefs] = useWorkspacePreferences();
  const navigation = useBoardNavigation({ initialSearch });
  const { navigate, filters, openTicketDetail } = navigation;
  const [layout, setLayout] = useState<BoardLayoutMode>("board");
  const [backlogOverride, setBacklogOverride] = useState<boolean | null>(null);
  const selectedTicketId = initialSearch.ticket ?? null;

  const { ticketsQuery, orgId, tickets, products, projects, agents, savedViews } =
    useBoardQueries(filters);

  const ticketActions = useBoardTicketActions();
  const {
    setStopPromptTicket,
    hasOpenModal,
    actionError,
    setActionError,
    stageMutation,
    resumeMutation,
    handleRequestStageChange,
  } = ticketActions;

  const savedViewsState = useBoardSavedViews({
    initialSearch,
    navigation,
    layout,
    setLayout,
    orgId,
    savedViews,
    setActionError,
  });
  const dragAndDrop = useBoardDragAndDrop({
    tickets,
    handleRequestStageChange,
  });

  const showBacklogColumn =
    filters.stage === "backlog"
      ? true
      : (backlogOverride ?? prefs.showBacklogByDefault);
  const visibleColumns = useMemo(
    () =>
      BOARD_COLUMNS.filter(
        (col) => col.id !== "backlog" || showBacklogColumn,
      ),
    [showBacklogColumn],
  );
  const backlogTicketCount = useMemo(
    () => tickets.filter((t) => t.stage === "backlog").length,
    [tickets],
  );

  return (
    <div className="board-page">
      <BoardHeader
        ticketCount={tickets.length}
        layout={layout}
        setLayout={setLayout}
        showBacklogColumn={showBacklogColumn}
        setBacklogOverride={setBacklogOverride}
        backlogTicketCount={backlogTicketCount}
      />

      {ticketsQuery.isError ? (
        <div className="offline-banner" role="status">
          <span>
            {ticketsQuery.error instanceof ApiError
              ? ticketsQuery.error.status === 401
                ? "Sign in as workspace owner to view and manage live tickets."
                : ticketsQuery.error.status >= 400 &&
                    ticketsQuery.error.status < 500
                  ? ticketsQuery.error.message
                  : `Unable to load tickets (${ticketsQuery.error.status}): ${ticketsQuery.error.message}`
              : "dispatch-server is unreachable — board is showing empty fallback columns."}
          </span>
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => void ticketsQuery.refetch()}
          >
            Retry
          </button>
        </div>
      ) : null}

      {actionError && !hasOpenModal && !selectedTicketId ? (
        <div className="form-error" role="alert">
          {actionError}
        </div>
      ) : null}

      {/* Filter Bar & Saved Views */}
      <BoardToolbar
        navigation={navigation}
        savedViewsState={savedViewsState}
        products={products}
        projects={projects}
        agents={agents}
      />

      {/* Main Board or List View */}
      {layout === "board" ? (
        <section
          className="kanban-grid"
          aria-label="Kanban board"
          style={
            { "--kanban-cols": visibleColumns.length } as CSSProperties
          }
        >
          {visibleColumns.map((col) => (
            <KanbanColumn
              key={col.id}
              col={col}
              tickets={tickets}
              selectedTicketId={selectedTicketId}
              dragAndDrop={dragAndDrop}
              onOpenTicket={openTicketDetail}
              onRequestStageChange={handleRequestStageChange}
              onUnblock={(ticketId, targetStage) =>
                stageMutation.mutate({ ticketId, targetStage })
              }
            />
          ))}
        </section>
      ) : (
        <section className="list-table-wrap" aria-label="Ticket list view">
          <TicketListTable
            tickets={tickets}
            onOpenTicket={openTicketDetail}
            onRequestStageChange={handleRequestStageChange}
            onRequestStop={setStopPromptTicket}
          />
        </section>
      )}

      {/* Split / Focus Ticket Detail Pane */}
      <TicketDetailPane
        ticketId={selectedTicketId}
        agents={agents}
        stageError={!hasOpenModal ? actionError : null}
        modalOpen={hasOpenModal}
        onClose={() => {
          setActionError(null);
          openTicketDetail(null);
        }}
        onSelectTicket={(id) => {
          setActionError(null);
          openTicketDetail(id);
        }}
        onRequestStageChange={handleRequestStageChange}
        onRequestStop={(ticket) => setStopPromptTicket(ticket)}
        onResumeTicket={(ticket) => resumeMutation.mutate(ticket.id)}
        resumePending={resumeMutation.isPending}
        onOpenInbox={() => void navigate({ to: "/inbox" })}
      />

      <BoardTicketModals actions={ticketActions} />
    </div>
  );
}
