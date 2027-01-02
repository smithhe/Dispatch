import type {
  BoardColumnSpec,
  OwnerTicketSummary,
  TicketStage,
} from "../../types";
import { KanbanTicketCard } from "./KanbanTicketCard";
import type { BoardDragAndDropState } from "./useBoardDragAndDrop";

export function KanbanColumn({
  col,
  tickets,
  selectedTicketId,
  dragAndDrop,
  onOpenTicket,
  onRequestStageChange,
  onUnblock,
}: {
  col: BoardColumnSpec;
  tickets: OwnerTicketSummary[];
  selectedTicketId: string | null;
  dragAndDrop: BoardDragAndDropState;
  onOpenTicket: (ticketId: string) => void;
  onRequestStageChange: (
    ticket: OwnerTicketSummary,
    targetStage: TicketStage,
  ) => void;
  onUnblock: (ticketId: string, priorStage: TicketStage) => void;
}) {
  const {
    draggedTicketId,
    setDraggedTicketId,
    dragOverStage,
    setDragOverStage,
    handleDragStart,
    handleColumnDrop,
  } = dragAndDrop;
  const colTickets = tickets.filter((t) => t.stage === col.id);
  const isOver = dragOverStage === col.id;

  return (
    <section
      data-stage={col.id}
      aria-label={`${col.label} column`}
      className={`kanban-col${col.highlighted ? " blocked" : ""}${isOver ? " drag-over" : ""}`}
      onDragOver={(e) => {
        e.preventDefault();
        e.dataTransfer.dropEffect = "move";
        if (dragOverStage !== col.id) {
          setDragOverStage(col.id);
        }
      }}
      onDragLeave={(e) => {
        if (
          !e.currentTarget.contains(e.relatedTarget as Node | null) &&
          dragOverStage === col.id
        ) {
          setDragOverStage(null);
        }
      }}
      onDrop={(e) => handleColumnDrop(e, col.id)}
    >
      <div className="kanban-col-head">
        <span className="kanban-col-title">
          <span
            className={`kanban-stage-dot stage-dot-${col.id}`}
            aria-hidden="true"
          />
          <span>{col.label}</span>
        </span>
        <span className="kanban-col-count">{colTickets.length}</span>
      </div>

      {colTickets.length === 0 ? (
        <div className="kanban-empty">{col.emptyHint}</div>
      ) : (
        <div className="kanban-col-cards">
          {colTickets.map((ticket) => (
            <KanbanTicketCard
              key={ticket.id}
              ticket={ticket}
              isSelected={selectedTicketId === ticket.id}
              isDragging={draggedTicketId === ticket.id}
              onDragStart={(e) => handleDragStart(e, ticket.id)}
              onDragEnd={() => {
                setDraggedTicketId(null);
                setDragOverStage(null);
              }}
              onOpenTicket={onOpenTicket}
              onRequestStageChange={onRequestStageChange}
              onUnblock={onUnblock}
            />
          ))}
        </div>
      )}
    </section>
  );
}
