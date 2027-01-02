import type { OwnerTicketDetailResponse, OwnerTicketSummary } from "../../types";
import { TicketQuestionAnswerForm } from "./TicketQuestionAnswerForm";
import type { ResolveQuestionMutation } from "./useResolveQuestionMutation";
import type { TicketQuestionAnswers } from "./useTicketQuestionAnswers";

export function TicketQuestionCard({
  ticket,
  q,
  answers,
  resolveQuestionMutation,
  requestLeave,
  onClose,
  onOpenInbox,
}: {
  ticket: OwnerTicketSummary;
  q: OwnerTicketDetailResponse["pending_questions"][number];
  answers: TicketQuestionAnswers;
  resolveQuestionMutation: ResolveQuestionMutation;
  requestLeave: (leave: () => void) => void;
  onClose: () => void;
  onOpenInbox?: () => void;
}) {
  const canResolveInline =
    q.status === "pending" &&
    Boolean(q.decision_card_id);

  return (
    <div className="detail-item-card">
      <div className="detail-item-top">
        <strong className="detail-item-title">
          {q.question}
        </strong>
        <span
          className={
            q.status === "pending"
              ? "pill pill-blocked"
              : "pill pill-done"
          }
        >
          {q.status === "pending"
            ? "Pending"
            : "Answered"}
        </span>
      </div>

      {canResolveInline ? (
        <TicketQuestionAnswerForm
          ticket={ticket}
          q={q}
          answers={answers}
          resolveQuestionMutation={resolveQuestionMutation}
          requestLeave={requestLeave}
          onClose={onClose}
          onOpenInbox={onOpenInbox}
        />
      ) : (
        <>
          {q.options.length > 0 ? (
            <div className="pill-group">
              {q.options.map((opt) => (
                <span key={opt} className="pill">
                  {opt}
                </span>
              ))}
            </div>
          ) : null}
          {q.answer ? (
            <div className="detail-answer-recorded">
              <span className="detail-answer-label">
                Answer:
              </span>{" "}
              <span>{q.answer}</span>
            </div>
          ) : null}
        </>
      )}
    </div>
  );
}
