import { formatRelativeTime, resolveProductName } from "../../lib/format";
import type { ConsolidatedAttention } from "./attention";

export function AttentionRow({
  entry,
  onOpen,
}: {
  entry: ConsolidatedAttention;
  onOpen: (entry: ConsolidatedAttention) => void;
}) {
  return (
    <button
      type="button"
      role="listitem"
      className="dash-attention-row"
      onClick={() => onOpen(entry)}
    >
      <span
        className={`dash-row-dot tone-${entry.tone}`}
        aria-hidden="true"
      />
      <div className="dash-attention-copy">
        <div className="dash-attention-title">{entry.title}</div>
        <div className="dash-attention-summary">
          {entry.primary.product_id ? (
            <span>
              {resolveProductName(
                entry.primary.product_id,
                entry.primary.product_name,
              )}{" "}
              ·{" "}
            </span>
          ) : null}
          {entry.summary}
        </div>
      </div>
      <div className="dash-attention-meta">
        {entry.secondaryHint ? (
          <span className="dash-subtle-hint">
            {entry.secondaryHint}
          </span>
        ) : null}
        {entry.createdAt ? (
          <span className="dash-time-meta">
            {formatRelativeTime(entry.createdAt)}
          </span>
        ) : null}
        <span className={`dash-tag tone-${entry.tone}`}>
          {entry.tagLabel}
        </span>
        <span className="dash-chevron" aria-hidden="true">
          ›
        </span>
      </div>
    </button>
  );
}
