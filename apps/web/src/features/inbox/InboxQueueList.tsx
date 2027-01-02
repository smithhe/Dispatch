import { formatRelativeTime, resolveProductName } from "../../lib/format";
import { conversationSource } from "../../lib/inboxConversation";
import type { InboxCardItem } from "../../types";
import { cardKindTone, formatCardKindLabel } from "./inboxCard";
import { SourceBadge } from "./SourceBadge";

export function InboxQueueList({
  cards,
  activeCardId,
  onSelectCard,
}: {
  cards: InboxCardItem[];
  activeCardId: string | undefined;
  onSelectCard: (cardId: string) => void;
}) {
  return (
    <div
      className="inbox-queue"
      role="listbox"
      aria-label="Decision cards queue"
    >
      {cards.map((card) => {
        const isSelected = activeCardId === card.id;
        const source = conversationSource(card);
        return (
          <button
            key={card.id}
            type="button"
            role="option"
            aria-selected={isSelected}
            className={`inbox-queue-item${isSelected ? " active" : ""}`}
            onClick={() => onSelectCard(card.id)}
          >
            <span className="inbox-queue-head">
              {source ? (
                <SourceBadge source={source} />
              ) : (
                <span
                  className={`decision-kind is-${cardKindTone(card.kind)}`}
                >
                  {formatCardKindLabel(card.kind)}
                </span>
              )}
              <span className="inbox-queue-time">
                {card.status === "resolved"
                  ? "Resolved"
                  : formatRelativeTime(card.created_at)}
              </span>
            </span>
            <span className="inbox-queue-title">{card.title}</span>
            <span className="inbox-queue-meta">
              {[
                card.requested_by_name,
                resolveProductName(card.product_id, card.product_name),
              ]
                .filter(Boolean)
                .join(", ")}
            </span>
          </button>
        );
      })}
    </div>
  );
}
