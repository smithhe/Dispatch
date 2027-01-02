import { ActionIcon } from "../../components/ActionIcon";
import type { InboxCardItem, TerminalOutcome } from "../../types";
import type { DecisionDraftsState } from "./useDecisionDrafts";
import type { ResolveDecisionState } from "./useResolveDecision";

const TERMINAL_OUTCOME_CHOICES: readonly {
  id: TerminalOutcome;
  label: string;
}[] = [
  { id: "completed", label: "Completed" },
  { id: "failed", label: "Failed" },
  { id: "cancelled", label: "Cancelled" },
];

/** The buttons that decide a card or open a reply form, with the optional note on accepting. */
export function DecisionActions({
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
    acceptNote,
    setAcceptNote,
    terminalOutcome,
    setTerminalOutcome,
    noteOpen,
    replyTriggerRefs,
    actionError,
    toggleAcceptNote,
    openReply,
  } = drafts;
  const { isResolving, submitAction } = decision;

  return (
    <>
      {card.is_unknown_outcome_hold ? (
        <fieldset className="decision-choices is-inline">
          <legend>
            Confirmed terminal outcome (required to reconcile
            hold)
          </legend>
          {TERMINAL_OUTCOME_CHOICES.map((choice) => (
            <label key={choice.id} className="decision-choice">
              <input
                type="radio"
                name={`${fieldIdBase}-outcome`}
                value={choice.id}
                checked={terminalOutcome === choice.id}
                onChange={() => setTerminalOutcome(choice.id)}
              />
              <span>{choice.label}</span>
            </label>
          ))}
        </fieldset>
      ) : null}

      {noteOpen ? (
        <div className="decision-field">
          <label htmlFor={`${fieldIdBase}-note`}>
            Note (optional)
          </label>
          <textarea
            id={`${fieldIdBase}-note`}
            className="field-textarea inbox-note-input"
            rows={2}
            autoFocus
            value={acceptNote}
            onChange={(event) =>
              setAcceptNote(event.target.value)
            }
          />
        </div>
      ) : null}

      {actionError ? (
        <div className="form-error" role="alert">
          {actionError}
        </div>
      ) : null}

      <div className="decision-actions">
        <button
          type="button"
          className="decision-btn is-primary"
          disabled={
            isResolving ||
            (card.is_unknown_outcome_hold &&
              !terminalOutcome)
          }
          onClick={() => submitAction("accept")}
        >
          <ActionIcon name="check" />
          {card.is_unknown_outcome_hold
            ? "Reconcile Hold"
            : "Accept"}
        </button>
        {!card.is_unknown_outcome_hold &&
        card.options.length > 0 ? (
          <button
            ref={(el) => {
              replyTriggerRefs.current.alternative = el;
            }}
            type="button"
            className="decision-btn"
            disabled={isResolving}
            onClick={() => openReply("alternative")}
          >
            Choose alternative
          </button>
        ) : null}
        {!card.is_unknown_outcome_hold ? (
          <button
            ref={(el) => {
              replyTriggerRefs.current.changes = el;
            }}
            type="button"
            className="decision-btn"
            disabled={isResolving}
            onClick={() => openReply("changes")}
          >
            Request changes
          </button>
        ) : null}
        <button
          ref={(el) => {
            replyTriggerRefs.current.question = el;
          }}
          type="button"
          className="decision-btn"
          disabled={isResolving}
          onClick={() => openReply("question")}
        >
          Ask a question
        </button>
        <button
          type="button"
          className="decision-note-toggle"
          aria-expanded={noteOpen}
          onClick={toggleAcceptNote}
        >
          {noteOpen ? "Remove note" : "Add a note"}
        </button>
      </div>
    </>
  );
}
