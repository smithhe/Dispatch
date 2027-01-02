import { ActionIcon } from "../../components/ActionIcon";
import { formatRelativeTime } from "../../lib/format";
import type { InboxCardItem } from "../../types";
import { DecisionActions } from "./DecisionActions";
import { DecisionReplyForm } from "./DecisionReplyForm";
import {
  formatResolutionActionLabel,
  formatTargetEnvironment,
  isInfraPlanCard,
} from "./inboxCard";
import type { DecisionDraftsState } from "./useDecisionDrafts";
import type { ResolveDecisionState } from "./useResolveDecision";

/** The recommendation, followed by its resolution, the open reply form, or the decision buttons. */
export function DecisionSlip({
  card,
  drafts,
  decision,
}: {
  card: InboxCardItem;
  drafts: DecisionDraftsState;
  decision: ResolveDecisionState;
}) {
  return (
    <div
      className={`decision-slip${
        card.is_unknown_outcome_hold ? " is-hold" : ""
      }`}
    >
      <div className="decision-recommendation">
        <h3 className="decision-recommendation-label">
          Recommended approach
        </h3>
        <p>{card.recommendation}</p>
      </div>

      {isInfraPlanCard(card) ? (
        <dl
          className="decision-facts decision-plan-target"
          aria-label="Plan being approved"
        >
          <div>
            <dt>Environment</dt>
            <dd>
              {formatTargetEnvironment(card) ?? "Not specified"}
            </dd>
          </div>
          <div>
            <dt>Plan SHA-256</dt>
            <dd>
              {card.plan_sha256 ? (
                <code className="mono-ref">
                  {card.plan_sha256}
                </code>
              ) : (
                "Not specified"
              )}
            </dd>
          </div>
        </dl>
      ) : null}

      {card.status === "resolved" && card.resolution ? (
        <div
          className="decision-resolution"
          aria-label="Resolution summary"
        >
          <div className="decision-resolution-head">
            <span className="decision-resolution-action">
              <ActionIcon name="check" />
              {formatResolutionActionLabel(
                card.resolution.action,
              )}
            </span>
            {card.resolution.resolved_by ? (
              <span className="decision-resolution-by">
                by {card.resolution.resolved_by}
                {card.resolution.resolved_at
                  ? `, ${formatRelativeTime(card.resolution.resolved_at)}`
                  : ""}
              </span>
            ) : null}
          </div>
          <p>{card.resolution.summary}</p>
        </div>
      ) : drafts.replyMode ? (
        <DecisionReplyForm card={card} drafts={drafts} decision={decision} />
      ) : (
        <div className="decision-reply">
          <DecisionActions card={card} drafts={drafts} decision={decision} />
        </div>
      )}
    </div>
  );
}
