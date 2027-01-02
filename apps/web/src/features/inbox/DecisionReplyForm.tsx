import type { InboxCardItem } from "../../types";
import type { DecisionDraftsState } from "./useDecisionDrafts";
import type { ResolveDecisionState } from "./useResolveDecision";

/** The form for the reply being written: an alternative, a change request, or a question. */
export function DecisionReplyForm({
  card,
  drafts,
  decision,
}: {
  card: InboxCardItem;
  drafts: DecisionDraftsState;
  decision: ResolveDecisionState;
}) {
  const {
    fieldIdBase,
    selectedOption,
    setSelectedOption,
    hasValidAlternative,
    replyNote,
    setReplyNote,
    replyMode,
    replyFormRef,
    actionError,
    cancelReply,
    handleReplyKeyDown,
  } = drafts;
  const { isResolving, handleReplySubmit } = decision;

  return (
    <form
      ref={replyFormRef}
      className="decision-reply"
      aria-label={
        replyMode === "alternative"
          ? "Choose alternative"
          : replyMode === "changes"
            ? "Request changes"
            : "Ask a question"
      }
      onSubmit={handleReplySubmit}
      onKeyDown={handleReplyKeyDown}
    >
      {replyMode === "alternative" ? (
        <fieldset className="decision-choices">
          <legend>Choose a different approach</legend>
          {card.options.map((opt) => (
            <label key={opt} className="decision-choice">
              <input
                type="radio"
                name={`${fieldIdBase}-alternative`}
                value={opt}
                checked={selectedOption === opt}
                onChange={() => setSelectedOption(opt)}
              />
              <span>{opt}</span>
            </label>
          ))}
        </fieldset>
      ) : null}

      <div className="decision-field">
        <label htmlFor={`${fieldIdBase}-reply`}>
          {replyMode === "alternative"
            ? "Note (optional)"
            : replyMode === "changes"
              ? "What should change?"
              : "What do you want to know?"}
        </label>
        <textarea
          id={`${fieldIdBase}-reply`}
          className="field-textarea inbox-note-input"
          rows={replyMode === "alternative" ? 2 : 3}
          value={replyNote}
          onChange={(event) => setReplyNote(event.target.value)}
        />
        {replyMode === "question" ? (
          <p className="decision-field-hint">
            The card stays pending until you decide.
          </p>
        ) : null}
      </div>

      {actionError ? (
        <div className="form-error" role="alert">
          {actionError}
        </div>
      ) : null}

      <div className="decision-actions">
        <button
          type="submit"
          className="decision-btn is-primary"
          disabled={
            isResolving ||
            (replyMode === "alternative" && !hasValidAlternative)
          }
        >
          {replyMode === "alternative"
            ? "Submit alternative"
            : replyMode === "changes"
              ? "Send change request"
              : "Send question"}
        </button>
        <button
          type="button"
          className="decision-btn"
          onClick={cancelReply}
        >
          Cancel
        </button>
      </div>
    </form>
  );
}
