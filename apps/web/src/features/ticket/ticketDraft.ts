import type { OwnerTicketSummary } from "../../types";

/** The fields of a ticket that are edited here and saved together. */
export interface TicketDraft {
  title: string;
  description: string;
  assignedAgentId: string;
}

export function draftOf(ticket: OwnerTicketSummary): TicketDraft {
  return {
    title: ticket.title,
    description: ticket.description,
    assignedAgentId: ticket.assigned_agent_id ?? "",
  };
}

export function isSameDraft(a: TicketDraft, b: TicketDraft): boolean {
  return (
    a.title === b.title &&
    a.description === b.description &&
    a.assignedAgentId === b.assignedAgentId
  );
}
