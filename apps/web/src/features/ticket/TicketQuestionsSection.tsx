import type { OwnerTicketDetailResponse, OwnerTicketSummary } from "../../types";
import { TicketQuestionCard } from "./TicketQuestionCard";
import type { ResolveQuestionMutation } from "./useResolveQuestionMutation";
import type { TicketQuestionAnswers } from "./useTicketQuestionAnswers";

export function TicketQuestionsSection({
  ticket,
  detail,
  answers,
  resolveQuestionMutation,
  requestLeave,
  onClose,
  onOpenInbox,
}: {
  ticket: OwnerTicketSummary;
  detail: OwnerTicketDetailResponse;
  answers: TicketQuestionAnswers;
  resolveQuestionMutation: ResolveQuestionMutation;
  requestLeave: (leave: () => void) => void;
  onClose: () => void;
  onOpenInbox?: () => void;
}) {
  return (
    <section className="detail-sub-group">
      <h3 className="detail-section-title">
        Clarification Questions (
        {detail.pending_questions.length})
      </h3>
      {detail.pending_questions.length === 0 ? (
        <div className="detail-empty-hint">
          No questions linked to this ticket.
        </div>
      ) : (
        <div className="detail-card-list">
          {detail.pending_questions.map((q) => (
            <TicketQuestionCard
              key={q.id}
              ticket={ticket}
              q={q}
              answers={answers}
              resolveQuestionMutation={resolveQuestionMutation}
              requestLeave={requestLeave}
              onClose={onClose}
              onOpenInbox={onOpenInbox}
            />
          ))}
        </div>
      )}
    </section>
  );
}
