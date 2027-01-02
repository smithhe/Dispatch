import type { RefObject } from "react";
import { SafeMarkdown } from "../../components/SafeMarkdown";
import { formatDecisionPacket } from "../../lib/decisionPacket";
import { formatRelativeTime } from "../../lib/format";
import {
  conversationTarget,
  type ConversationSource,
} from "../../lib/inboxConversation";
import type { InboxCardItem } from "../../types";
import { ConversationLink } from "./ConversationLink";
import { formatResolutionActionLabel } from "./inboxCard";
import { SourceBadge } from "./SourceBadge";

/** Points to the chat or room a question was asked in, where the owner has the context. */
export function ConversationCard({
  card,
  source,
  questions,
  headingRef,
}: {
  card: InboxCardItem;
  source: ConversationSource;
  questions: string[];
  headingRef: RefObject<HTMLHeadingElement | null>;
}) {
  const target = conversationTarget(card);
  const isPending = card.status === "pending";
  // The server names the room of a room question only in its impact line.
  const roomTitle = /^Room: (.+)$/.exec(card.impact)?.[1];

  return (
    <section
      className="inbox-viewer inbox-triage"
      aria-label={`Conversation card: ${card.title}`}
    >
      <div className="decision-byline">
        <SourceBadge source={source} />
        {card.requested_by_name ? (
          <span>from {card.requested_by_name}</span>
        ) : null}
        {roomTitle ? <span>in {roomTitle}</span> : null}
        <span>{formatRelativeTime(card.created_at)}</span>
      </div>

      <h2 ref={headingRef} tabIndex={-1} className="decision-title">
        {card.title}
      </h2>

      <div className="inbox-triage-preview">
        {questions.map((question) => (
          <SafeMarkdown
            key={question}
            className="inbox-triage-question"
            content={formatDecisionPacket(question)}
          />
        ))}
        <SafeMarkdown content={formatDecisionPacket(card.why_you)} />
      </div>

      {!isPending && card.resolution ? (
        <p className="inbox-triage-outcome">
          <strong>{formatResolutionActionLabel(card.resolution.action)}</strong>{" "}
          {card.resolution.summary}
        </p>
      ) : null}

      {target ? (
        <div className="inbox-triage-actions">
          <ConversationLink
            target={target}
            className="decision-btn is-primary"
          />
          {isPending ? (
            <span className="decision-field-hint">
              {target.surface === "chat"
                ? "You answer in the chat."
                : "You answer in the room."}
            </span>
          ) : null}
        </div>
      ) : null}
    </section>
  );
}
