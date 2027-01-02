import { isComposingKey } from "../../lib/escapeKey";
import type { OwnerTicketDetailResponse, OwnerTicketSummary } from "../../types";
import type { ResolveQuestionMutation } from "./useResolveQuestionMutation";
import {
  CUSTOM_ANSWER_OPTION,
  type TicketQuestionAnswers,
} from "./useTicketQuestionAnswers";

export function TicketQuestionAnswerForm({
  ticket,
  q,
  answers: {
    selectedOptionsByQuestion,
    setSelectedOptionsByQuestion,
    answerNotesByQuestion,
    setAnswerNotesByQuestion,
    questionErrorById,
    setQuestionErrorById,
    pendingQuestionCounts,
  },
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
  const chosenOption =
    selectedOptionsByQuestion[q.id] ?? "";
  const isCustomSelected =
    q.options.length === 0 ||
    chosenOption === CUSTOM_ANSWER_OPTION;
  const noteText =
    answerNotesByQuestion[q.id] ?? "";
  const qError = questionErrorById[q.id] ?? null;
  const isSubmittingThis =
    (pendingQuestionCounts[q.id] ?? 0) > 0;
  const canSubmitAnswer = isCustomSelected
    ? noteText.trim().length > 0
    : Boolean(chosenOption);

  return (
    <div className="detail-question-actions">
      {q.options.length > 0 ? (
        <div
          className="detail-option-list"
          role="radiogroup"
          aria-label={`Answer options for ${q.question}`}
        >
          {q.options.map((opt) => {
            const isSelected =
              chosenOption === opt;
            return (
              <button
                key={opt}
                type="button"
                role="radio"
                aria-checked={isSelected}
                className={`detail-option-btn${isSelected ? " selected" : ""}`}
                disabled={isSubmittingThis}
                onClick={() => {
                  setSelectedOptionsByQuestion(
                    (prev) => ({
                      ...prev,
                      [q.id]: opt,
                    }),
                  );
                  setQuestionErrorById(
                    (prev) => ({
                      ...prev,
                      [q.id]: null,
                    }),
                  );
                }}
              >
                <span
                  className="detail-option-radio"
                  aria-hidden="true"
                />
                <span>{opt}</span>
              </button>
            );
          })}
          <button
            type="button"
            role="radio"
            aria-checked={
              chosenOption ===
              CUSTOM_ANSWER_OPTION
            }
            className={`detail-option-btn${chosenOption === CUSTOM_ANSWER_OPTION ? " selected" : ""}`}
            disabled={isSubmittingThis}
            onClick={() => {
              setSelectedOptionsByQuestion(
                (prev) => ({
                  ...prev,
                  [q.id]: CUSTOM_ANSWER_OPTION,
                }),
              );
              setQuestionErrorById((prev) => ({
                ...prev,
                [q.id]: null,
              }));
            }}
          >
            <span
              className="detail-option-radio"
              aria-hidden="true"
            />
            <span>Custom answer...</span>
          </button>
        </div>
      ) : null}

      {q.options.length === 0 || chosenOption ? (
        <div className="detail-answer-bar">
          <input
            type="text"
            className="field-input detail-answer-note"
            aria-label={
              isCustomSelected
                ? `Custom answer for ${q.question}`
                : `Note for ${q.question}`
            }
            placeholder={
              isCustomSelected
                ? "Type your custom answer..."
                : "Optional note..."
            }
            value={noteText}
            disabled={isSubmittingThis}
            autoFocus={
              chosenOption ===
              CUSTOM_ANSWER_OPTION
            }
            onChange={(e) =>
              setAnswerNotesByQuestion(
                (prev) => ({
                  ...prev,
                  [q.id]: e.target.value,
                }),
              )
            }
            onKeyDown={(e) => {
              if (
                e.key === "Enter" &&
                !isComposingKey(e.nativeEvent)
              ) {
                e.preventDefault();
                if (
                  !isSubmittingThis &&
                  canSubmitAnswer &&
                  q.decision_card_id
                ) {
                  resolveQuestionMutation.mutate(
                    {
                      ticketId: ticket.id,
                      questionId: q.id,
                      cardId:
                        q.decision_card_id,
                      selectedOption:
                        isCustomSelected
                          ? undefined
                          : chosenOption,
                      note:
                        noteText.trim() ||
                        undefined,
                    },
                  );
                }
              }
            }}
          />
          <button
            type="button"
            className="btn btn-primary detail-answer-submit"
            disabled={
              isSubmittingThis ||
              !canSubmitAnswer
            }
            onClick={() => {
              if (!q.decision_card_id) return;
              resolveQuestionMutation.mutate({
                ticketId: ticket.id,
                questionId: q.id,
                cardId: q.decision_card_id,
                selectedOption: isCustomSelected
                  ? undefined
                  : chosenOption,
                note:
                  noteText.trim() || undefined,
              });
            }}
          >
            {isSubmittingThis
              ? "Submitting..."
              : "Submit Answer"}
          </button>
        </div>
      ) : null}

      {qError ? (
        <div
          className="form-error"
          role="alert"
        >
          {qError}
        </div>
      ) : null}

      <div className="detail-question-foot">
        <span className="detail-item-meta">
          Select an option to answer and unblock
          this ticket.
        </span>
        {onOpenInbox ? (
          <button
            type="button"
            className="dash-text-link"
            onClick={() =>
              requestLeave(() => {
                onClose();
                onOpenInbox();
              })
            }
          >
            Open in Inbox →
          </button>
        ) : null}
      </div>
    </div>
  );
}
