import { useNavigate } from "@tanstack/react-router";
import { ActionIcon } from "../../components/ActionIcon";
import {
  formatRelativeTime,
  formatStageLabel,
  resolveProductName,
} from "../../lib/format";
import type { InboxCardItem } from "../../types";
import {
  describeCardDetails,
  formatTargetEnvironment,
  isInfraPlanCard,
  isMonospaceEvidence,
  isQuestionEvidence,
} from "./inboxCard";

/** The collapsed section with everything about a card that is not needed to decide it. */
export function DecisionDetails({ card }: { card: InboxCardItem }) {
  const navigate = useNavigate();
  const detailEvidence = card.evidence.filter((ev) => !isQuestionEvidence(ev));

  return (
    <details className="decision-details">
      <summary>
        <ActionIcon name="chevron" />
        <span className="decision-details-title">
          Details and context
        </span>
        <span className="decision-details-hint">
          {describeCardDetails(card, detailEvidence.length)}
        </span>
      </summary>
      <dl className="decision-facts">
        <div>
          <dt>Impact</dt>
          <dd>{card.impact}</dd>
        </div>
        <div>
          <dt>After you answer</dt>
          <dd>{card.after_your_answer}</dd>
        </div>
        {detailEvidence.length > 0 ? (
          <div>
            <dt>Evidence</dt>
            <dd>
              <ul className="decision-evidence">
                {detailEvidence.map((ev, idx) => (
                  <li key={`${ev.label}-${idx}`}>
                    <span className="decision-evidence-label">
                      {ev.label}
                    </span>
                    {isMonospaceEvidence(ev.kind) ? (
                      <code className="mono-ref">{ev.reference}</code>
                    ) : (
                      <span>{ev.reference}</span>
                    )}
                  </li>
                ))}
              </ul>
            </dd>
          </div>
        ) : null}
        {card.follow_up_questions &&
        card.follow_up_questions.length > 0 ? (
          <div>
            <dt>Questions asked</dt>
            <dd>
              <ul
                className="decision-evidence"
                aria-label="Follow-up questions"
              >
                {card.follow_up_questions.map((fq, idx) => (
                  <li key={`${fq.asked_at}-${idx}`}>
                    <span className="decision-evidence-label">
                      {fq.asked_by}, {formatRelativeTime(fq.asked_at)}
                    </span>
                    <span>{fq.question}</span>
                  </li>
                ))}
              </ul>
            </dd>
          </div>
        ) : null}
        {card.ticket_id ? (
          <div>
            <dt>Ticket</dt>
            <dd>
              <button
                type="button"
                className="decision-link"
                onClick={() =>
                  void navigate({
                    to: "/board",
                    search: { ticket: card.ticket_id },
                  })
                }
              >
                {card.ticket_title ?? card.ticket_id}
              </button>
              {card.ticket_stage ? (
                <span className="decision-fact-aside">
                  {formatStageLabel(card.ticket_stage)}
                </span>
              ) : null}
            </dd>
          </div>
        ) : null}
        {card.project_id ? (
          <div>
            <dt>Project</dt>
            <dd>
              <button
                type="button"
                className="decision-link"
                onClick={() =>
                  void navigate({
                    to: "/board",
                    search: { projectId: card.project_id },
                  })
                }
              >
                {card.project_title ?? card.project_id}
              </button>
            </dd>
          </div>
        ) : null}
        <div>
          <dt>Product</dt>
          <dd>
            {resolveProductName(
              card.product_id,
              card.product_name,
            )}
          </dd>
        </div>
        {card.repository ? (
          <div>
            <dt>Repository</dt>
            <dd>
              <code className="mono-ref">{card.repository}</code>
            </dd>
          </div>
        ) : null}
        {!isInfraPlanCard(card) &&
        card.target_environment ? (
          <div>
            <dt>Environment</dt>
            <dd>{formatTargetEnvironment(card)}</dd>
          </div>
        ) : null}
        {!isInfraPlanCard(card) && card.plan_sha256 ? (
          <div>
            <dt>Plan SHA-256</dt>
            <dd>
              <code className="mono-ref">
                {card.plan_sha256}
              </code>
            </dd>
          </div>
        ) : null}
        <div>
          <dt>Card ID</dt>
          <dd>
            <code className="mono-ref">{card.id}</code>
          </dd>
        </div>
      </dl>
    </details>
  );
}
