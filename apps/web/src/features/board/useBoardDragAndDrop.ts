import { useState, type DragEvent } from "react";
import type { OwnerTicketSummary, TicketStage } from "../../types";

/** Dragging a ticket card onto another column asks for the same change as its stage menu. */
export function useBoardDragAndDrop({
  tickets,
  handleRequestStageChange,
}: {
  tickets: OwnerTicketSummary[];
  handleRequestStageChange: (
    ticket: OwnerTicketSummary,
    targetStage: TicketStage,
  ) => void;
}) {
  const [draggedTicketId, setDraggedTicketId] = useState<string | null>(null);
  const [dragOverStage, setDragOverStage] = useState<TicketStage | null>(null);

  function handleDragStart(event: DragEvent<HTMLElement>, ticketId: string) {
    event.dataTransfer.setData("text/plain", ticketId);
    event.dataTransfer.effectAllowed = "move";
    setDraggedTicketId(ticketId);
  }

  function handleColumnDrop(
    event: DragEvent<HTMLElement>,
    targetStage: TicketStage,
  ) {
    event.preventDefault();
    const id = event.dataTransfer.getData("text/plain") || draggedTicketId;
    setDraggedTicketId(null);
    setDragOverStage(null);
    if (!id) return;
    const ticket = tickets.find((t) => t.id === id);
    if (ticket) {
      handleRequestStageChange(ticket, targetStage);
    }
  }

  return {
    draggedTicketId,
    setDraggedTicketId,
    dragOverStage,
    setDragOverStage,
    handleDragStart,
    handleColumnDrop,
  };
}

export type BoardDragAndDropState = ReturnType<typeof useBoardDragAndDrop>;
