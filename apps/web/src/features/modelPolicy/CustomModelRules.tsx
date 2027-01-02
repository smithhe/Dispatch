import type { RuntimePolicyEditor } from "./useRuntimePolicy";

export function CustomModelRules({ editor }: { editor: RuntimePolicyEditor }) {
  const {
    label,
    models,
    setDraft,
    extraSelectedIds,
    additions,
    next,
    customInput,
    setCustomInput,
    update,
  } = editor;

  return (
    <>
      {extraSelectedIds.length > 0 && (
        <div className="provider-cap-chips">
          {extraSelectedIds.map((id) => (
            <button
              type="button"
              className="provider-cap-chip is-supported policy-chip"
              key={id}
              disabled={update.isPending}
              aria-label={`Remove ${id}`}
              onClick={() => {
                update.reset();
                setDraft(models.filter((model) => model !== id));
              }}
            >
              {id} <span aria-hidden="true">×</span>
            </button>
          ))}
        </div>
      )}

      <details className="policy-custom-details">
        <summary>Add custom model or variant rule</summary>
        <form
          className="provider-card-actions"
          onSubmit={(event) => {
            event.preventDefault();
            if (!additions.length || update.isPending) return;
            setDraft(next);
            setCustomInput("");
            update.reset();
          }}
        >
          <input
            className="field-input inbox-field-control policy-input"
            aria-label={`${label} model IDs`}
            placeholder="Optional custom model IDs (e.g. grok-4.6[fast=false])"
            value={customInput}
            disabled={update.isPending}
            onChange={(event) => {
              setCustomInput(event.target.value);
              update.reset();
            }}
          />
          <button
            className="inbox-btn"
            disabled={!additions.length || update.isPending}
          >
            Add
          </button>
        </form>
      </details>
    </>
  );
}
