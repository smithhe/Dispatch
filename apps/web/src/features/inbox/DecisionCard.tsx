import type { RefObject } from "react";
import { SafeMarkdown } from "../../components/SafeMarkdown";
import { formatDecisionPacket } from "../../lib/decisionPacket";
import { formatRelativeTime } from "../../lib/format";
import { conversationTarget } from "../../lib/inboxConversation";
import type { InboxCardItem } from "../../types";
import { ConversationLink } from "./ConversationLink";
import { DecisionDetails } from "./DecisionDetails";
import { DecisionSlip } from "./DecisionSlip";
import { cardKindTone, formatCardKindLabel } from "./inboxCard";
import type { DecisionDraftsState } from "./useDecisionDrafts";
import type { ResolveDecisionState } from "./useResolveDecision";

/** Decision card: the question, the recommendation with its buttons, then everything else */
export function DecisionCard({
  card,
  questions,
  headingRef,
  drafts,
  decision,
}: {
  card: InboxCardItem;
  questions: string[];
  headingRef: RefObject<HTMLHeadingElement | null>;
  drafts: DecisionDraftsState;
  decision: ResolveDecisionState;
}) {
  const target = conversationTarget(card);

  return (
    <section
      className="inbox-viewer decision-card"
      aria-label={`Decision Card: ${card.title}`}
    >
      <header className="inbox-viewer-head">
        <div className="decision-byline">
          <span
            className={`decision-kind is-${cardKindTone(card.kind)}`}
          >
            {formatCardKindLabel(card.kind)}
          </span>
          {card.requested_by_name ? (
            <span>from {card.requested_by_name}</span>
          ) : null}
          <span>{formatRelativeTime(card.created_at)}</span>
          {card.target_environment?.tier === "production" ? (
            <span className="decision-production">
              Affects production
            </span>
          ) : null}
        </div>
        {target ? (
          <ConversationLink
            target={target}
            className="header-action"
          />
        ) : null}
      </header>

      <div className="decision-question">
        <h2
          ref={headingRef}
          tabIndex={-1}
          className="decision-title"
        >
          {card.title}
        </h2>
        {questions.map((question) => (
          <SafeMarkdown
            key={question}
            className="decision-asked"
            content={formatDecisionPacket(question)}
          />
        ))}
        <SafeMarkdown
          className="decision-summary"
          content={formatDecisionPacket(card.why_you)}
        />
      </div>

      <DecisionSlip card={card} drafts={drafts} decision={decision} />

      <DecisionDetails card={card} />
    </section>
  );
}
