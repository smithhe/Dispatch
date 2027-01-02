import type { TicketDraftState } from "./useTicketDraft";

export function TicketDocFields({
  draft: { titleDraft, descDraft, editDraft },
}: {
  draft: TicketDraftState;
}) {
  return (
    <>
      {/* Document-Style Inline Title */}
      <div className="detail-doc-field">
        <label htmlFor="detail-title" className="sr-only">
          Title
        </label>
        <input
          id="detail-title"
          className="detail-title-input"
          type="text"
          placeholder="Ticket title"
          value={titleDraft}
          onChange={(e) => editDraft({ title: e.target.value })}
        />
      </div>

      {/* Clean Description Editor */}
      <div className="detail-doc-field">
        <label htmlFor="detail-description" className="detail-field-label">
          Description
        </label>
        <textarea
          id="detail-description"
          className="field-textarea detail-desc-input"
          placeholder="Add context, acceptance criteria, or technical notes..."
          rows={4}
          value={descDraft}
          onChange={(e) =>
            editDraft({ description: e.target.value })
          }
        />
      </div>
    </>
  );
}
