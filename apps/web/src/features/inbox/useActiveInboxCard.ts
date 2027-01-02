import { useEffect, useRef } from "react";
import type { InboxCardItem } from "../../types";
import type { CardPick, InboxQueueState } from "./useInboxQueue";

/** The rest of the queue around a card, nearest first. The later of two equally near is first. */
function neighborIds(queue: readonly string[], cardId: string): string[] {
  const index = queue.indexOf(cardId);
  if (index === -1) return [];
  return queue
    .flatMap((_, step) => [queue[index + step + 1], queue[index - step - 1]])
    .filter((id) => id !== undefined);
}

/** Which card of the queue is on screen, and where the focus goes when that card leaves. */
export function useActiveInboxCard(queue: InboxQueueState) {
  const {
    cards,
    cardsById,
    statusFilter,
    kindFilter,
    pick,
    setPick,
    awaitingLink,
    isLocatingDeepLink,
  } = queue;
  const selectedCardId = pick.cardId;
  // Id of the card that was just resolved, until focus has moved to what replaced it.
  const focusAfterCardRef = useRef<string | null>(null);
  // The card last on screen and the queue around it, with the filters and the pick it was
  // shown for.
  const shownRef = useRef<{
    filters: string;
    pick: CardPick;
    cardId: string;
    queue: string[];
  } | null>(null);
  const viewerHeadingRef = useRef<HTMLHeadingElement | null>(null);

  // A refetch can reorder the queue, add cards to it, or drop the one on screen. The owner
  // stays on their card and moves to its nearest neighbor once it leaves. Until a link
  // settles, a fallback shown after an error must give way to the linked card on Retry.
  const filters = `${statusFilter}:${kindFilter}`;
  const shown =
    shownRef.current?.filters === filters ? shownRef.current : null;
  let activeCard: InboxCardItem | null = null;
  const preferredId =
    !awaitingLink && shown?.pick === pick ? shown.cardId : null;
  if (preferredId) {
    activeCard = cardsById.get(preferredId) ?? null;
  }
  if (!activeCard && selectedCardId) {
    activeCard = cardsById.get(selectedCardId) ?? null;
  }
  if (!activeCard && shown) {
    for (const id of [
      shown.cardId,
      ...neighborIds(shown.queue, shown.cardId),
    ]) {
      const match = cardsById.get(id);
      if (match) {
        activeCard = match;
        break;
      }
    }
  }
  activeCard ??= cards[0] ?? null;
  const activeCardIdRef = useRef<string | null>(null);
  activeCardIdRef.current = activeCard?.id ?? null;

  // Runs on every render, so that it always compares with what was last on screen.
  useEffect(() => {
    // No card is on screen meanwhile, and one that was linked to may still be under All.
    if (isLocatingDeepLink) return;
    shownRef.current = activeCard
      ? { filters, pick, cardId: activeCard.id, queue: cards.map((c) => c.id) }
      : null;
    if (!shown || cardsById.has(shown.cardId)) return;
    // The card has left the queue. Its replacement takes over the pick, so that the old card
    // cannot take the view back.
    if (activeCard && selectedCardId === shown.cardId) {
      setPick({ cardId: activeCard.id, insteadOf: shown.cardId });
    }
    // The focus was lost if it was on the card or its queue entry. Anywhere else, such as on
    // another queue entry, the owner has put it there.
    if (!focusAfterCardRef.current && document.activeElement === document.body) {
      viewerHeadingRef.current?.focus({ preventScroll: true });
    }
  });

  // Runs on every render: the replacement card may already be on screen when the
  // response arrives, or may only appear once the list updates.
  useEffect(() => {
    const resolvedId = focusAfterCardRef.current;
    if (!resolvedId || activeCard?.id === resolvedId) return;
    focusAfterCardRef.current = null;
    // Never pull the owner out of a field they have since started typing in, or off the
    // queue entry they have since moved to.
    if (
      document.activeElement?.matches('input, textarea, select, [role="option"]')
    ) {
      return;
    }
    viewerHeadingRef.current?.focus();
  });

  return {
    activeCard,
    activeCardIdRef,
    focusAfterCardRef,
    viewerHeadingRef,
  };
}

export type ActiveInboxCardState = ReturnType<typeof useActiveInboxCard>;
