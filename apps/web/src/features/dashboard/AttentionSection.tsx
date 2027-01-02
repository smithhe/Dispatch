import type { useNavigate } from "@tanstack/react-router";
import type { DashboardAttentionSummary } from "../../types";
import type { ConsolidatedAttention } from "./attention";
import { AttentionRow } from "./AttentionRow";

const MAX_VISIBLE_ATTENTION = 5;

export function AttentionSection({
  attention,
  consolidatedAttention,
  attentionBreakdown,
  navigate,
}: {
  attention: DashboardAttentionSummary;
  consolidatedAttention: ConsolidatedAttention[];
  attentionBreakdown: string[];
  navigate: ReturnType<typeof useNavigate>;
}) {
  const visibleAttention = consolidatedAttention.slice(
    0,
    MAX_VISIBLE_ATTENTION,
  );

  const extraAttentionCount = Math.max(
    0,
    consolidatedAttention.length - visibleAttention.length,
  );
  const serverTruncated =
    attention.items.length < attention.total_attention_count;

  function handleAttentionClick(entry: ConsolidatedAttention) {
    if (entry.destination === "inbox") {
      void navigate({ to: "/inbox" });
    } else if (entry.destination === "ticket" && entry.primary.ticket_id) {
      void navigate({
        to: "/board",
        search: { ticket: entry.primary.ticket_id },
      });
    } else if (entry.destination === "projects") {
      void navigate({ to: "/projects" });
    } else {
      void navigate({ to: "/inbox" });
    }
  }

  return (
    <section className="dash-surface" aria-label="Attention Required">
      <div className="dash-surface-head">
        <div className="dash-surface-title-group">
          <h2 className="dash-surface-title">Needs Attention</h2>
          {attentionBreakdown.length > 0 ? (
            <span className="dash-inline-meta">
              {attentionBreakdown.join(" · ")}
            </span>
          ) : null}
        </div>
        {consolidatedAttention.length > 0 ? (
          <button
            type="button"
            className="dash-text-link"
            onClick={() => void navigate({ to: "/inbox" })}
          >
            Open Inbox →
          </button>
        ) : null}
      </div>

      {visibleAttention.length === 0 ? (
        <div className="dash-all-clear">
          Nothing is blocked, on hold, or waiting on a decision right now.
        </div>
      ) : (
        <div className="dash-list" role="list">
          {visibleAttention.map((entry) => (
            <AttentionRow
              key={entry.id}
              entry={entry}
              onOpen={handleAttentionClick}
            />
          ))}
        </div>
      )}

      {extraAttentionCount > 0 || serverTruncated ? (
        <div className="dash-surface-foot">
          <span className="dash-muted">
            {serverTruncated
              ? `Showing ${attention.items.length} of ${attention.total_attention_count} attention items.`
              : `+${extraAttentionCount} more in Inbox`}
          </span>
          <button
            type="button"
            className="dash-text-link"
            onClick={() => void navigate({ to: "/inbox" })}
          >
            View all →
          </button>
        </div>
      ) : null}
    </section>
  );
}
