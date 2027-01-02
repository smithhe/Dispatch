import type { OwnerTicketDetailResponse, OwnerTicketSummary } from "../../types";

/** Halts the ticket, resumes it, or names the halt that keeps it from being resumed here. */
export function TicketHaltControl({
  ticket,
  detail,
  resumePending,
  onRequestStop,
  onResumeTicket,
}: {
  ticket: OwnerTicketSummary;
  detail: OwnerTicketDetailResponse | undefined;
  resumePending: boolean;
  onRequestStop: (ticket: OwnerTicketSummary) => void;
  onResumeTicket?: (ticket: OwnerTicketSummary) => void;
}) {
  const directTicketStop =
    detail?.stop_controls.find(
      (stop) =>
        stop.scope === "ticket" && stop.target_id === ticket.id,
    ) ?? null;
  const inheritedStop = !directTicketStop
    ? (detail?.stop_controls.find(
        (stop) =>
          stop.scope !== "ticket" || stop.target_id !== ticket.id,
      ) ?? null)
    : null;
  if (directTicketStop && onResumeTicket) {
    return (
      <button
        type="button"
        className="proj-resume-btn"
        disabled={resumePending}
        onClick={() => onResumeTicket(ticket)}
      >
        {resumePending ? "Resuming..." : "Resume Ticket"}
      </button>
    );
  }
  if (ticket.stopped || directTicketStop || inheritedStop) {
    const label =
      inheritedStop?.scope === "project"
        ? "Halted by project"
        : inheritedStop?.scope === "ticket"
          ? "Halted by parent ticket"
          : "Ticket halted";
    return (
      <span
        className="pill pill-stopped"
        title={
          inheritedStop?.reason ??
          directTicketStop?.reason ??
          "Resume the owning project or parent ticket to clear this halt."
        }
      >
        {label}
      </span>
    );
  }
  return (
    <button
      type="button"
      className="btn btn-sm btn-danger"
      onClick={() => onRequestStop(ticket)}
    >
      Halt Ticket
    </button>
  );
}
